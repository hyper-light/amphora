//! The virtual database engine (VDBE).
//!
//! The VDBE is a register-based virtual machine that execute bytecode
//! instructions that represent SQL statements. When an application prepares
//! an SQL statement, the statement is compiled into a sequence of bytecode
//! instructions that perform the needed operations, such as reading or
//! writing to a b-tree, sorting, or aggregating data.
//!
//! The instruction set of the VDBE is similar to SQLite's instruction set,
//! but with the exception that bytecodes that perform I/O operations are
//! return execution back to the caller instead of blocking. This is because
//! Turso is designed for applications that need high concurrency such as
//! serverless runtimes. In addition, asynchronous I/O makes storage
//! disaggregation easier.
//!
//! You can find a full list of SQLite opcodes at:
//!
//! <https://www.sqlite.org/opcode.html>

use crate::alloc::{TryReserveError, TursoFromIterator};
use crate::translate::plan::BitSet;
use crate::types::IOResultOr;
use crate::types::{Extendable, Text, ValueBlob};
use crate::{turso_assert, turso_assert_ne, turso_debug_assert, NonNan};
pub mod affinity;
pub mod array;
#[cfg(test)]
mod blob_io_tests;
pub mod bloom_filter;
pub mod builder;
pub mod copy_patch;
pub mod execute;
pub mod explain;
pub mod group_table;
#[allow(dead_code)]
pub mod hash_table;
pub(crate) mod id_map;
pub mod insn;
pub mod jit_mem;
pub mod leaf_batch;
pub mod metrics;
pub mod morsel;
pub mod morsel_scan;
#[cfg(test)]
mod native_extension_tests;
pub mod row_counts;
pub mod row_header;
/// Retired bytecode-scraping module replaced by planner-IR [`crate::translate::direct::DirectPlan`].
/// Retained solely as a zero-sized stub for `vdbe/builder.rs::build_prepared_program`.
pub(crate) mod rowid_point_lookup {
    use super::builder::{CursorKey, CursorType};
    use super::insn::Insn;

    #[derive(Debug, Clone, Copy)]
    pub(crate) struct RowidPointLookupPlan;

    impl RowidPointLookupPlan {
        #[inline]
        pub(crate) fn for_program(
            _insns: &[(Insn, usize)],
            _cursor_ref: &[(Option<CursorKey>, CursorType)],
            _max_registers: usize,
        ) -> Option<Self> {
            None
        }
    }
}
pub mod rowset;
pub mod sorter;
pub(crate) mod star_order;
#[cfg(test)]
mod statement_lifecycle_tests;
pub mod vacuum;
pub mod value;
#[allow(unused_imports)] // for benchmarks
pub use crate::translate::collate::CollationSeq;
use crate::{
    alloc::{DynAllocator, TryClone},
    error::LimboError,
    function::{Func, FuncCtx, ScalarFunc},
    mvcc::{database::CommitStateMachine, MvccClock},
    numeric::Numeric,
    return_if_io,
    schema::Trigger,
    state_machine::StateMachine,
    translate::plan::TableReferences,
    types::{IOCompletions, IOResult},
    vdbe::{
        execute::{
            OpAttachState, OpClearBtreeState, OpColumnState, OpDeleteState, OpDeleteSubState,
            OpDestroyState, OpIdxInsertState, OpInitCdcVersionState, OpInsertState,
            OpInsertSubState, OpJournalModeState, OpNewRowidState, OpNoConflictState,
            OpParseSchemaState, OpProgramState, OpSeekState, OpTransactionState,
            VacuumIntoOpContext,
        },
        hash_table::HashTable,
        metrics::StatementMetrics,
        vacuum::VacuumInPlaceOpContext,
    },
    ValueRef, WalAutoActions,
};
use smallvec::SmallVec;

#[cfg(feature = "json")]
use crate::json::JsonCacheCell;
use crate::sync::RwLock;
use crate::{
    storage::pager::Pager,
    translate::plan::ResultSetColumn,
    types::{AggContext, Cursor, ImmutableRecord, RecordBuf, Value},
    vdbe::{builder::CursorType, insn::Insn},
};
use crate::{
    AtomicBool, CaptureDataChangesInfo, Connection, MvStore, Result, Statement, TransactionState,
};
use amphora_engine_parser::ast::{EqpFormat, ResolveType};
use branches::{mark_unlikely, unlikely};
use builder::{CursorKey, QueryMode};
use execute::{
    InsnFunction, InsnFunctionStepResult, OpIdxDeleteState, OpIntegrityCheckState,
    OpOpenEphemeralState,
};

use crate::io::TempFile;
use crate::storage::sqlite3_ondisk::split_varint;
use crate::vdbe::bloom_filter::BloomFilter;
use crate::vdbe::rowset::RowSet;
use explain::{
    insn_to_row_with_comment, ExplainInfo, EXPLAIN_COLUMNS, EXPLAIN_QUERY_PLAN_COLUMNS,
    EXPLAIN_QUERY_PLAN_JSON_COLUMNS,
};
use std::{
    collections::HashMap,
    num::NonZero,
    ops::Deref,
    sync::{
        atomic::{AtomicI64, AtomicIsize, Ordering},
        Arc,
    },
    task::Waker,
};
use tracing::{instrument, Level};

pub(crate) const MAX_CHECK_INTERVAL: u64 = 256;

pub(crate) type MvccCommitStateMachine = CommitStateMachine<MvccClock, DynAllocator>;

/// State machine for committing view deltas with I/O handling
#[derive(Debug, Clone)]
pub enum ViewDeltaCommitState {
    NotStarted,
    Processing {
        views: Vec<String>, // view names (all materialized views have storage)
        current_index: usize,
    },
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// Represents a target for a jump instruction.
/// Stores 32-bit ints to keep the enum word-sized.
pub enum BranchOffset {
    /// A label is a named location in the program.
    /// If there are references to it, it must always be resolved to an Offset
    /// via `ProgramBuilder::preassign_label_to_next_insn` or
    /// `ProgramBuilder::link_label_to_other_label`.
    Label(u32),
    /// An offset is a direct index into the instruction list.
    Offset(InsnReference),
    /// A placeholder is a temporary value to satisfy the compiler.
    /// It must be set later.
    Placeholder,
}

impl BranchOffset {
    /// Returns true if the branch offset is an offset.
    pub fn is_offset(&self) -> bool {
        matches!(self, BranchOffset::Offset(_))
    }

    /// Returns the offset value. Panics if the branch offset is a label or placeholder.
    pub fn as_offset_int(&self) -> InsnReference {
        return match self {
            BranchOffset::Offset(v) => *v,
            _ => unresolved(self),
        };

        #[cold]
        #[inline(never)]
        fn unresolved(offset: &BranchOffset) -> ! {
            match offset {
                BranchOffset::Label(v) => unreachable!("Unresolved label: {}", v),
                BranchOffset::Offset(_) => unreachable!("offset is resolved"),
                BranchOffset::Placeholder => unreachable!("Unresolved placeholder"),
            }
        }
    }

    /// Returns the branch offset as a signed integer.
    /// Used in explain output, where we don't want to panic in case we have an unresolved
    /// label or placeholder.
    pub fn as_debug_int(&self) -> i32 {
        match self {
            BranchOffset::Label(v) => *v as i32,
            BranchOffset::Offset(v) => *v as i32,
            BranchOffset::Placeholder => i32::MAX,
        }
    }
}

pub type CursorID = usize;

pub type PageIdx = i64;

// Index of insn in list of insns
type InsnReference = u32;

#[derive(Debug)]
pub enum StepResult {
    Done,
    IO,
    Row,
    Interrupt,
    Busy,
    /// The statement explicitly yielded control back to the caller without any pending I/O.
    /// Stepping again immediately (even in a tight loop) is fine; blocking callers should
    /// still drive the event loop (`io.step()`) between steps so progress that depends on
    /// other threads' I/O is not starved.
    Yield,
    /// The statement asks the caller to wait for `duration` before stepping again,
    /// e.g. because a busy handler decided to retry after a delay. Callers that don't
    /// track time may treat this exactly like `IO`: drive the event loop and step again.
    Sleep {
        duration: std::time::Duration,
    },
}

/// This is an optimization over `Result<StepResult, Box<LimboError>>`.
///
/// See [crate::storage::btree::CursorStep] for the rationale behind this.
#[repr(u8)]
#[derive(Debug)]
#[must_use]
pub(crate) enum ProgramStep {
    Done,
    IO,
    Row,
    Interrupt,
    Busy,
    Yield,
    Error(Box<LimboError>),
}

impl From<ProgramStep> for Result<StepResult, Box<LimboError>> {
    fn from(step: ProgramStep) -> Self {
        match step {
            ProgramStep::Done => Ok(StepResult::Done),
            ProgramStep::IO => Ok(StepResult::IO),
            ProgramStep::Row => Ok(StepResult::Row),
            ProgramStep::Interrupt => Ok(StepResult::Interrupt),
            ProgramStep::Busy => Ok(StepResult::Busy),
            ProgramStep::Yield => Ok(StepResult::Yield),
            ProgramStep::Error(err) => Err(err),
        }
    }
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
/// The commit state of the program.
/// There are two states:
/// - Ready: The program is ready to run the next instruction, or has shut down after
///   the last instruction.
/// - Committing: The program is committing a write transaction. It is waiting for the pager to finish flushing the cache to disk,
///   primarily to the WAL, but also possibly checkpointing the WAL to the database file.
enum CommitState {
    Ready,
    Committing,
    /// Committing attached database pagers after main pager commit is done.
    CommittingAttached,
    CommittingMvcc {
        state_machine: StateMachine<Box<MvccCommitStateMachine>>,
    },
    /// Committing MVCC transactions on attached databases after main MVCC commit is done.
    CommittingAttachedMvcc {
        state_machine: StateMachine<Box<MvccCommitStateMachine>>,
        db_id: usize,
        mv_store: Arc<MvStore>,
    },
}

impl CommitState {
    fn cleanup_mvcc_checkpoint_state(&mut self) {
        match self {
            CommitState::CommittingMvcc { state_machine } => {
                state_machine.inner_mut().cleanup_mvcc_checkpoint_state()
            }
            CommitState::CommittingAttachedMvcc { state_machine, .. } => {
                state_machine.inner_mut().cleanup_mvcc_checkpoint_state()
            }
            CommitState::Ready | CommitState::Committing | CommitState::CommittingAttached => {}
        }
    }

    fn cleanup_abandoned_mvcc_commit(&mut self, connection: &Connection) {
        let db_id = match self {
            CommitState::CommittingAttachedMvcc {
                state_machine,
                db_id: attached_db_id,
                ..
            } if !state_machine.is_finalized() => {
                if connection
                    .database_schemas()
                    .write()
                    .remove(attached_db_id)
                    .is_some()
                {
                    connection.bump_prepare_context_generation();
                }
                *attached_db_id
            }
            CommitState::CommittingMvcc { state_machine } if !state_machine.is_finalized() => {
                crate::MAIN_DB_ID
            }
            _ => return, // no-op for already-finalized state machines and non-MVCC commit states
        };

        // Replace the live CommitState with Ready so the abandoned state machine
        // drops here. CommitStateMachine::Drop -> cleanup_unfinished_commit ->
        // cleanup_dropped_commit ultimately calls rollback_tx_inner on a tx left
        // in Active/Preparing. Without this, the orphan tx stays Preparing
        // forever — any other transaction that took a commit dependency on it
        // (Hekaton §2.7 speculative read) deadlocks in WaitForDependencies.
        // The locks/exclusive slot the SM acquired are released by the same
        // cleanup path on drop.
        *self = CommitState::Ready;
        connection.end_abandoned_mvcc_commit(db_id);

        connection.rollback_attached_mvcc_txs(true);
        connection.rollback_attached_wal_txns();
        connection.rollback_temp_schema();
        connection.index_methods_on_transaction_rolled_back();
    }
}

#[derive(Debug, PartialEq)]
pub enum Register {
    Value(Value),
    Aggregate(AggContext),
    Record(ImmutableRecord),
}

impl TryClone for Register {
    type Error = TryReserveError;

    fn try_clone(&self) -> Result<Self, Self::Error> {
        match self {
            Register::Value(value) => Ok(Register::Value(value.try_clone()?)),
            Register::Aggregate(_) => unreachable!("aggregate accumulators cannot be copied"),
            Register::Record(record) => Ok(Register::Record(ImmutableRecord::copy_payload(
                record.get_payload(),
                RecordBuf::alloc(),
            )?)),
        }
    }

    /// Fallibly copies `source` into this register, reusing the destination's
    /// Value or record allocation when the variants match; see
    /// [Value::try_clone_from].
    #[amphora_engine_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::CloneFrom)]
    fn try_clone_from(&mut self, source: &Self) -> Result<(), Self::Error> {
        match (self, source) {
            (Register::Value(dst), Register::Value(src)) => dst.try_clone_from(src)?,
            (Register::Record(dst), Register::Record(src)) => {
                let buf = dst.as_blob_mut();
                buf.clear();
                buf.try_extend(src.get_payload().iter().copied())?;
            }
            (dst, Register::Value(src)) => {
                let mut value = Value::Null;
                value.try_clone_from(src)?;
                *dst = Register::Value(value);
            }
            (dst, Register::Record(src)) => {
                *dst = Register::Record(ImmutableRecord::copy_payload(
                    src.get_payload(),
                    RecordBuf::alloc(),
                )?);
            }
            (_, Register::Aggregate(_)) => unreachable!("aggregate accumulators cannot be copied"),
        }
        Ok(())
    }
}

impl Register {
    /// Takes the register's spent record buffer for reuse, leaving NULL.
    /// Callers about to overwrite the register use this to recycle its
    /// allocation instead of dropping it.
    #[inline]
    pub fn take_buf(&mut self) -> RecordBuf {
        match std::mem::replace(self, Register::Value(Value::Null)) {
            Register::Record(record) => record.retire(),
            _ => RecordBuf::alloc(),
        }
    }

    /// Puts `record` into a register and leaks the register's previous value. We do this, because
    /// the drop glue could not be inlined and was too costly.
    ///
    /// Precondition: The register must contain [Value::Null]. It would also be safe to use on any
    /// [Value] that doesn't own heap memory, but enforcing [Value::Null] is simpler for now.
    #[aristo::intent(
        "The function is only called on a register that contains Value::Null.",
        verify = "full",
        id = "register_previously_contained_null"
    )]
    #[inline]
    pub fn put_record_into_null_register(&mut self, record: ImmutableRecord) {
        let emptied = std::mem::replace(self, Register::Record(record));
        turso_debug_assert!(matches!(emptied, Register::Value(Value::Null)));
        std::mem::forget(emptied);
    }

    /// Fallibly sets the register to a copy of `val`, reusing the register's
    /// existing allocation when possible; see [Value::try_clone_from].
    #[inline]
    pub fn try_clone_value_from(&mut self, val: &Value) -> crate::Result<()> {
        match self {
            Register::Value(v) => v.try_clone_from(val)?,
            _ => {
                let mut value = Value::Null;
                value.try_clone_from(val)?;
                *self = Register::Value(value);
            }
        }
        Ok(())
    }

    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(self, Register::Value(Value::Null))
    }

    #[inline(always)]
    /// Sets the value of the register to an integer,
    /// reusing the existing Register::Value(Value::Numeric(Numeric::Integer(_))) if possible,
    /// which is faster than always creating a new one.
    pub fn set_int(&mut self, val: i64) {
        match self {
            Register::Value(Value::Numeric(Numeric::Integer(existing))) => {
                *existing = val;
            }
            Register::Value(Value::Numeric(float)) => {
                *float = Numeric::Integer(val);
            }
            _ => set_int_over_other(self, val),
        };

        // less frequent cases kept out of line to keep stack frames small
        #[inline(never)]
        fn set_int_over_other(register: &mut Register, val: i64) {
            match register {
                Register::Value(null @ Value::Null) => {
                    std::mem::forget(std::mem::replace(null, Value::from_i64(val)));
                }
                Register::Value(other_value_kind) => {
                    *other_value_kind = Value::from_i64(val);
                }
                _ => {
                    *register = Register::Value(Value::from_i64(val));
                }
            }
        }
    }

    /// Set the value of the register to a floating point,
    /// reusing Register::Value(Value::Numeric(Numeric::Float(_))) if possible.
    #[inline(always)]
    pub fn set_float(&mut self, val: NonNan) {
        match self {
            Register::Value(Value::Numeric(Numeric::Float(existing))) => {
                *existing = val;
            }
            Register::Value(Value::Numeric(integer)) => {
                *integer = Numeric::Float(val);
            }
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Numeric(Numeric::Float(val));
            }
            _ => {
                *self = Register::Value(Value::Numeric(Numeric::Float(val)));
            }
        }
    }

    #[inline(always)]
    pub fn set_numeric(&mut self, val: Numeric) {
        match val {
            Numeric::Integer(i) => self.set_int(i),
            Numeric::Float(f) => self.set_float(f),
        }
    }

    /// Set the value of the register to a Text,
    /// reusing Register::Value(Value::Text(_)) buffer if possible.
    #[inline]
    pub fn set_text(&mut self, val: Text) -> Result<()> {
        match self {
            Register::Value(Value::Text(existing)) => {
                existing.do_extend(&val)?;
            }
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Text(val);
            }
            _ => {
                *self = Register::Value(Value::Text(val));
            }
        }
        Ok(())
    }

    /// Move a blob into the register without copying its allocation.
    #[inline]
    pub fn set_blob(&mut self, val: ValueBlob) -> Result<()> {
        match self {
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Blob(val);
            }
            _ => {
                *self = Register::Value(Value::Blob(val));
            }
        }
        Ok(())
    }

    // Set the value of the register to NULL,
    // reusing the existing Register::Value(Value::Null) if possible.
    pub fn set_null(&mut self) {
        match self {
            Register::Value(Value::Null) => {}
            Register::Value(number @ Value::Numeric(_)) => {
                std::mem::forget(std::mem::replace(number, Value::Null));
            }
            Register::Value(other_value_kind) => {
                *other_value_kind = Value::Null;
            }
            _ => {
                *self = Register::Value(Value::Null);
            }
        }
    }

    /// Set the register to a generic Value, attempting to reuse backing allocation if compatible.
    pub fn set_value(&mut self, val: Value) {
        match self {
            Register::Value(v) => {
                *v = val;
            }
            _ => {
                *self = Register::Value(val);
            }
        }
    }
}

/// A row is a the list of registers that hold the values for a filtered row. This row is a pointer, therefore
/// after stepping again, row will be invalidated to be sure it doesn't point to somewhere unexpected.
#[derive(Debug)]
pub struct Row {
    values: *const Register,
    count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TxnCleanup {
    None,
    RollbackTxn,
    /// begin_statement was called and statement is participating in an interactive transaction.
    /// If statement is abandoned and/or dropped without an apparent error, we should rollback statement
    /// to previous savepoint.
    RollbackSavepoint,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ProgramExecutionState {
    /// No steps of the program was executed
    Init,
    /// Program started execution but didn't reach any terminal state
    Running,
    /// Interrupt requested for the program
    Interrupting,
    /// Terminal state: program interrupted
    Interrupted,
    /// Terminal state: program finished successfully
    Done,
    /// Terminal state: program failed with error
    Failed,
}

impl ProgramExecutionState {
    pub const fn is_running(&self) -> bool {
        matches!(
            self,
            ProgramExecutionState::Interrupting | ProgramExecutionState::Running
        )
    }
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            ProgramExecutionState::Interrupted
                | ProgramExecutionState::Failed
                | ProgramExecutionState::Done
        )
    }
}

/// Re-entrant state for [Insn::HashBuild].
/// Allows HashBuild to resume cleanly after async I/O without re-reading the row.
#[derive(Debug)]
pub struct OpHashBuildState {
    pub key_values: crate::alloc::Vec<Value>,
    pub key_idx: usize,
    pub payload_values: crate::alloc::Vec<Value>,
    pub payload_idx: usize,
    pub rowid: Option<i64>,
    pub cursor_id: CursorID,
    pub hash_table_id: usize,
    pub key_start_reg: usize,
    pub num_keys: usize,
}

/// Re-entrant state for [Insn::HashProbe].
/// Allows HashProbe to resume cleanly after async probe-row buffering I/O.
#[derive(Debug)]
pub struct OpHashProbeState {
    /// Cached probe key values to avoid re-reading from registers
    pub probe_keys: crate::alloc::Vec<Value>,
    /// Hash table register being probed
    pub hash_table_id: usize,
    /// Partition index being loaded (if any)
    pub partition_idx: usize,
    /// Whether the probe row was already buffered for grace processing.
    pub probe_buffered: bool,
}

// repr(u8): with the tag in its own byte, the idle test that every Column
// runs is one byte compare instead of a niche computation on a
// nested payload.
#[repr(u8)]
#[derive(Default)]
enum ActiveOpState {
    #[default]
    None,
    ClearBtree(OpClearBtreeState),
    Delete(OpDeleteState),
    Destroy(OpDestroyState),
    IdxDelete(OpIdxDeleteState),
    IntegrityCheck(OpIntegrityCheckState),
    OpenEphemeral(OpOpenEphemeralState),
    Program(OpProgramState),
    NewRowid(OpNewRowidState),
    IdxInsert(OpIdxInsertState),
    Insert(OpInsertState),
    NoConflict(OpNoConflictState),
    Column(OpColumnState),
    Transaction(OpTransactionState),
    Attach(OpAttachState),
    JournalMode(OpJournalModeState),
    ParseSchema(OpParseSchemaState),
    HashBuild(Option<OpHashBuildState>),
    HashProbe(Option<OpHashProbeState>),
    InitCdcVersion(OpInitCdcVersionState),
    BulkInsert(Option<Box<crate::storage::bulk_insert::OpBulkInsertState>>),
}

impl std::fmt::Debug for ActiveOpState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            ActiveOpState::None => "None",
            ActiveOpState::ClearBtree(_) => "ClearBtree",
            ActiveOpState::Delete(_) => "Delete",
            ActiveOpState::Destroy(_) => "Destroy",
            ActiveOpState::IdxDelete(_) => "IdxDelete",
            ActiveOpState::IntegrityCheck(_) => "IntegrityCheck",
            ActiveOpState::OpenEphemeral(_) => "OpenEphemeral",
            ActiveOpState::Program(_) => "Program",
            ActiveOpState::NewRowid(_) => "NewRowid",
            ActiveOpState::IdxInsert(_) => "IdxInsert",
            ActiveOpState::Insert(_) => "Insert",
            ActiveOpState::NoConflict(_) => "NoConflict",
            ActiveOpState::Column(_) => "Column",
            ActiveOpState::Transaction(_) => "Transaction",
            ActiveOpState::Attach(_) => "Attach",
            ActiveOpState::JournalMode(_) => "JournalMode",
            ActiveOpState::ParseSchema(_) => "ParseSchema",
            ActiveOpState::HashBuild(_) => "HashBuild",
            ActiveOpState::HashProbe(_) => "HashProbe",
            ActiveOpState::InitCdcVersion(_) => "InitCdcVersion",
            ActiveOpState::BulkInsert(_) => "BulkInsert",
        };
        f.write_str(name)
    }
}

#[derive(Debug, Default)]
struct ActiveOpStateSlot {
    state: ActiveOpState,
}

macro_rules! active_state_accessor {
    ($name:ident, $variant:ident, $ty:ty, $init:expr) => {
        fn $name(&mut self) -> &mut $ty {
            if matches!(self.state, ActiveOpState::None) {
                // None owns nothing, so skip the drop glue of the enum that
                // a plain assignment would run on the old value.
                std::mem::forget(std::mem::replace(
                    &mut self.state,
                    ActiveOpState::$variant($init),
                ));
            }
            match &mut self.state {
                ActiveOpState::$variant(state) => state,
                state => unreachable!(
                    "active opcode state mismatch: expected {}, got {:?}",
                    stringify!($variant),
                    state
                ),
            }
        }
    };
}

impl ActiveOpStateSlot {
    fn clear(&mut self) {
        if !matches!(self.state, ActiveOpState::None) {
            self.state = ActiveOpState::None;
        }
    }

    /// True when no multi-step opcode is suspended. Hot opcodes use this to
    /// bypass the slot entirely on their non-yielding fast path.
    fn is_idle(&self) -> bool {
        matches!(self.state, ActiveOpState::None)
    }

    fn cleanup_journal_mode_checkpoint(&mut self) -> Result<()> {
        match &mut self.state {
            ActiveOpState::JournalMode(state) => state.cleanup_checkpoint(),
            _ => Ok(()),
        }
    }

    fn cleanup_bulk_insert_lock(&mut self, cursors: &mut [Option<Cursor>]) {
        if let ActiveOpState::BulkInsert(Some(bulk_state)) = &mut self.state {
            bulk_state.release_mvcc_rowid_lock_from_cursors(cursors);
        }
    }

    active_state_accessor!(
        delete,
        Delete,
        OpDeleteState,
        OpDeleteState {
            sub_state: OpDeleteSubState::MaybeCaptureRecord,
            deleted_record: None,
        }
    );
    active_state_accessor!(
        clear_btree,
        ClearBtree,
        OpClearBtreeState,
        OpClearBtreeState::CreateCursor
    );
    active_state_accessor!(
        destroy,
        Destroy,
        OpDestroyState,
        OpDestroyState::CreateCursor
    );
    active_state_accessor!(
        idx_delete,
        IdxDelete,
        OpIdxDeleteState,
        OpIdxDeleteState::Seeking
    );
    active_state_accessor!(
        integrity_check,
        IntegrityCheck,
        OpIntegrityCheckState,
        OpIntegrityCheckState::Start
    );
    active_state_accessor!(
        open_ephemeral,
        OpenEphemeral,
        OpOpenEphemeralState,
        OpOpenEphemeralState::Start
    );
    active_state_accessor!(program, Program, OpProgramState, OpProgramState::Start);
    active_state_accessor!(new_rowid, NewRowid, OpNewRowidState, OpNewRowidState::Start);
    active_state_accessor!(
        idx_insert,
        IdxInsert,
        OpIdxInsertState,
        OpIdxInsertState::MaybeSeek
    );
    active_state_accessor!(
        insert,
        Insert,
        OpInsertState,
        OpInsertState {
            sub_state: OpInsertSubState::MaybeCaptureRecord,
            has_dependent_views: false,
            skip_on: false,
            skip_installs: 0,
            old_record: None,
            is_noop_update: false,
        }
    );
    active_state_accessor!(
        no_conflict,
        NoConflict,
        OpNoConflictState,
        OpNoConflictState::Start
    );
    active_state_accessor!(column, Column, OpColumnState, OpColumnState::Start);
    active_state_accessor!(
        transaction,
        Transaction,
        OpTransactionState,
        OpTransactionState::Start
    );
    active_state_accessor!(attach, Attach, OpAttachState, OpAttachState::default());
    active_state_accessor!(
        journal_mode,
        JournalMode,
        OpJournalModeState,
        OpJournalModeState::default()
    );
    active_state_accessor!(parse_schema, ParseSchema, OpParseSchemaState, None);
    active_state_accessor!(hash_build, HashBuild, Option<OpHashBuildState>, None);
    active_state_accessor!(hash_probe, HashProbe, Option<OpHashProbeState>, None);
    active_state_accessor!(
        init_cdc_version,
        InitCdcVersion,
        OpInitCdcVersionState,
        None
    );
    active_state_accessor!(
        bulk_insert,
        BulkInsert,
        Option<Box<crate::storage::bulk_insert::OpBulkInsertState>>,
        None
    );

    /// Take the ParseSchema op state if it is the active one, without
    /// touching (or panicking on) any other live op state. Used by abort
    /// cleanup, which runs regardless of which opcode was executing.
    fn take_parse_schema_if_active(&mut self) -> execute::OpParseSchemaState {
        if let ActiveOpState::ParseSchema(inner) = &mut self.state {
            let taken = inner.take();
            self.state = ActiveOpState::None;
            taken
        } else {
            None
        }
    }

    fn program_ref(&self) -> Option<&OpProgramState> {
        match &self.state {
            ActiveOpState::Program(state) => Some(state),
            _ => None,
        }
    }

    fn program_mut(&mut self) -> Option<&mut OpProgramState> {
        match &mut self.state {
            ActiveOpState::Program(state) => Some(state),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DeferredSeekState {
    pub index_cursor_id: CursorID,
    pub table_cursor_id: CursorID,
    /// The rowid that DeferredSeek saves before the index can move.
    pub rowid: i64,
}

#[derive(Default)]
pub(crate) enum VacuumOpState {
    #[default]
    None,
    IntoFile(Box<VacuumIntoOpContext>),
    InPlace(Box<VacuumInPlaceOpContext>),
}

/// The program state describes the environment in which the program executes.
/// Bookkeeping for an in-flight sequence inner-tx wrap. The
/// `SequenceBeginInnerTx` opcode populates this on the Wrapped path
/// so a subsequent reset / unwind can roll back the inner tx and
/// restore `conn.mv_tx_for_db(db)` even when the statement aborts
/// before reaching `SequenceCommitInnerTx`.
#[derive(Clone)]
pub struct SequenceInnerTxState {
    pub db: usize,
    pub inner_tx_id: crate::mvcc::database::TxID,
    pub saved_outer: Option<(
        crate::mvcc::database::TxID,
        crate::translate::emitter::TransactionMode,
    )>,
}

/// Amphora: pages an ephemeral table may hold in its pager's cache and still be kept from one run of
/// its statement to the next (64 KiB of 4 KiB pages): an IN list or a small materialized subquery
/// is a page or two, and a large one is not worth the memory between runs.
const KEPT_EPHEMERAL_PAGES: usize = 16;

pub struct ProgramState {
    /// Instructions left before the next interrupt/progress check of
    /// normal_step; reloaded with `check_interval` each time it reaches zero.
    check_countdown: u64,
    /// The interval the countdown was last reloaded with, re-derived from
    /// the progress handler's interval each time the check runs.
    check_interval: u64,
    /// `metrics.vm_steps` recorded at the last `periodic_checks` consultation,
    /// so batched fast paths never miss a crossed progress-handler multiple.
    last_checked_vm_steps: u64,
    pub io_completions: Option<IOCompletions>,
    pub(crate) extension_state: crate::native_ext::ExtensionState,
    pub pc: InsnReference,
    pub(crate) cursors: Vec<Option<Cursor>>,
    /// Immutable execution/storage context captured when each index-method
    /// cursor is first opened for this statement.
    pub(crate) index_method_contexts:
        Vec<Option<std::sync::Arc<crate::index_method::IndexMethodContext>>>,
    /// Index-method cursors explicitly closed by bytecode after their
    /// statement work was prepared (CREATE INDEX closes its backfill cursor
    /// this way). Retain them until commit/rollback decides whether prepared
    /// in-memory state may be published.
    pub(crate) closed_index_method_cursors: Vec<(
        Box<dyn crate::index_method::IndexMethodCursor>,
        std::sync::Arc<crate::index_method::IndexMethodContext>,
    )>,
    /// Resumption coordinates for statement-level index-method finalization.
    pub(crate) index_method_finalize_cursor: usize,
    pub(crate) index_method_finalize_subprogram_keys: Option<Vec<usize>>,
    pub(crate) index_method_finalize_subprogram: usize,
    pub(crate) index_methods_finalized: bool,
    cursor_seqs: Vec<i64>,
    pub(crate) registers: Box<[Register]>,
    /// Reusable serialized record buffer retained across same-statement `reset()` calls
    /// (bounded by `storage::versioned::page::PAGE_SIZE`) so repeated `MakeRecord` executions
    /// avoid per-row heap allocation/deallocation churn.
    pub(crate) recycled_record_buf: Option<crate::types::RecordBuf>,
    /// Trace state: register snapshot for diffing.
    pre_op_registers: Option<Box<[String]>>,
    pub(crate) result_row: Option<Row>,
    last_compare: Option<std::cmp::Ordering>,
    deferred_seeks: Vec<Option<DeferredSeekState>>,
    /// Indicate whether a coroutine has ended for a given yield register.
    /// If an element is present, it means the coroutine with the given register number has ended.
    ended_coroutine: Vec<u32>,
    /// Indicate whether an [Insn::Once] instruction at a given program counter position has already been executed, well, once.
    once: SmallVec<[u32; 4]>,
    pub execution_state: ProgramExecutionState,
    /// Per-execution statement deadline derived from the connection query timeout.
    /// `None` means no timeout.
    pub query_deadline: Option<crate::MonotonicInstant>,
    /// Excludes new root statements while an explicit checkpoint is suspended.
    pub(crate) explicit_checkpoint_guard: Option<crate::connection::ExplicitCheckpointGuard>,
    /// The wal_checkpoint under way was blocked, and goes on as a PASSIVE one.
    pub(crate) checkpoint_blocked: bool,
    pub parameters: Vec<Value>,
    commit_state: CommitState,
    /// In-flight commit-state-machine for an autonomous sequence
    /// inner-tx. `Insn::SequenceCommitInnerTx` constructs this on first
    /// entry and drives it one step per opcode call, yielding
    /// `InsnFunctionStepResult::IO` between steps. Cleared on terminal
    /// outcome (Done / Conflict / Err) and on statement reset.
    pub sequence_inner_commit: Option<StateMachine<Box<MvccCommitStateMachine>>>,
    /// State for a pending sequence inner-tx wrap, set by
    /// `Insn::SequenceBeginInnerTx` (Wrapped path only) and cleared
    /// by `Insn::SequenceCommitInnerTx` on any terminal outcome.
    /// Tracked here (rather than in registers) so that statement
    /// reset can roll back an orphaned inner tx and restore the
    /// connection's mv_tx — registers are wiped on reset, but the
    /// orphaned inner would otherwise linger in `mv_store.txs` and
    /// pollute the connection's mv_tx slot, breaking subsequent
    /// commits with phantom dependencies.
    pub sequence_inner_tx_pending: Option<SequenceInnerTxState>,
    /// Consecutive conflict-retry count for the in-progress sequence
    /// inner-tx wrap. Incremented on each `WriteWriteConflict` /
    /// `BusySnapshot` from `SequenceCommitInnerTx`; reset on the next
    /// successful commit. When it exceeds
    /// `SEQUENCE_INNER_TX_RETRY_BUDGET` the opcode returns
    /// `LimboError::Busy` directly instead of routing a phony
    /// `SQLITE_BUSY` halt through `op_halt`, which would mis-wrap it as
    /// a constraint error.
    pub sequence_inner_retry_count: u32,
    #[cfg(feature = "json")]
    json_cache: JsonCacheCell,
    active_op_state: ActiveOpStateSlot,
    seek_state: OpSeekState,
    /// Metrics collected for the lifetime of this prepared statement.
    pub metrics: StatementMetrics,
    /// Amphora: the rows each of the program's counters counted this run, by its slot
    /// (`row_counts.rs`); empty unless the program has counters.
    pub(crate) row_counts: Vec<u64>,
    /// Lane T18 (PL.13): with `amphora::seek_time` on at DEBUG, each cursor's seeks and their
    /// nanoseconds this run, by cursor id (`execute::seek_trace_end`); empty otherwise.
    pub(crate) seek_times: Vec<(u64, u64)>,
    /// Batch timer for runtime `Work::Row` sampling across `PAGE_KEYS` contiguous `op_next` steps
    /// (`(cursor_id, start_btree_next, reads_before, misses_before, started)`), avoiding timer
    /// tick quantization on 24 MHz clocks while keeping `Work::Row` on the same VDBE scale as
    /// `Work::Seek`.
    pub(crate) row_batch_timer: Option<(usize, u64, u64, u64, std::time::Instant)>,
    /// Lane T19: the statement's star-filter probes and rejects when `execute::star_trace_write`
    /// last wrote them, so it writes each run's alone.
    pub(crate) star_trace_base: (u64, u64),
    /// Amphora (QT.7): this run's column batches (`leaf_batch.rs`).
    pub(crate) leaf_batches: leaf_batch::LeafBatches,
    /// Amphora (G5 step 4, T-G5.4.3): the scans skipping rows by a summary, a walk a cursor.
    pub(crate) skip_walks: crate::skipping::SkipWalks,
    /// Amphora (W4-B6a): active streaming columnar scan or auto-rent walks, keyed by cursor id.
    pub(crate) columnar_walks:
        id_map::IdMap<crate::storage::versioned::columns_sql::ColumnarCursorWalk>,
    op_vacuum_state: VacuumOpState,
    /// State machine for committing view deltas with I/O handling
    view_delta_state: ViewDeltaCommitState,
    /// Marker which tells about auto transaction cleanup necessary for that connection in case of reset
    /// This is used when statement in auto-commit mode reseted after previous uncomplete execution - in which case we may need to rollback transaction started on previous attempt
    pub(crate) auto_txn_cleanup: TxnCleanup,
    pub explain_state: RwLock<ExplainState>,
    /// Scratch buffer for [Insn::HashDistinct] to avoid per-row allocations.
    distinct_key_values: Vec<Value>,
    hash_tables: id_map::IdMap<HashTable>,
    /// Amphora (PL.13): each adaptive join's switch, by switch id; None for one that cannot
    /// switch (`optimizer::adaptive::JoinSwitch`).
    join_switches: HashMap<usize, Option<crate::translate::optimizer::adaptive::JoinSwitch>>,
    /// Amphora (QT.5, T-QT.5.11): each star probe's filters in their measured order, by the
    /// instruction's address (`Insn::StarProbes`); made at its first row, dropped with the run.
    star_orders: id_map::IdMap<star_order::StarOrder>,
    /// Per-`ColumnLike` matcher slots, indexed by `matcher_slot` (bounded by the program's
    /// `ColumnLike` instruction count; kept across same-program `reset()` and cleared on
    /// re-prepare).
    pub(crate) like_matchers: Vec<value::LikeMatcherSlot>,
    /// Per-PC matcher slots for standalone `ScalarFunc::Like` calls (bounded by `program.insns.len()`,
    /// preventing multi-LIKE thrashing; kept across same-program `reset()` and cleared on
    /// re-prepare).
    pub(crate) func_like_matchers: Vec<Option<Box<value::LikeMatcherSlot>>>,
    /// Amphora (PL.13, the in-run hand-off): this run may still be handed to a second prepare.
    /// `Statement` opens it as a read-only root statement's run starts and shuts it at the run's
    /// first row, so a run that has returned a row is never started again.
    pub(crate) handoff_open: bool,
    /// Amphora (PL.13): an adaptive join's build counted past its estimate's band while the
    /// hand-off was open, and stopped the run so `Statement` starts it again on a new plan.
    pub(crate) handoff_asked: bool,
    /// Amphora: each hash-aggregated GROUP BY's groups (`group_table.rs`), by table id.
    group_tables: id_map::IdMap<group_table::GroupTable>,
    /// Amphora (QT.6): the rows [Insn::MorselAggregate] answered, read out by [Insn::MorselNext].
    morsel_rows: Option<std::vec::IntoIter<Vec<Value>>>,
    /// Amphora (QT.6): per-coroutine [Insn::MorselAggregate] rows keyed by `yield_reg` so
    /// interleaved subquery coroutines never clobber one another's row iterators.
    morsel_coroutine_rows: HashMap<usize, std::vec::IntoIter<Vec<Value>>>,
    /// Amphora (CS.5, lane R6): the serial loop a column copy handed its statement to, timed while
    /// the statement steps and charged to its table's row path when it ends.
    pub(crate) rows_timed: Option<crate::storage::versioned::columns_sql::RowsTiming>,
    /// TempFile handles for ephemeral cursors, keyed by cursor_id.
    /// Dropping removes the temp file from disk.
    ephemeral_temp_files: HashMap<usize, TempFile>,
    /// Amphora: the statement's small ephemeral tables, kept by cursor id from one run to the next
    /// (their temp files stay in `ephemeral_temp_files`), each emptied when the next run opens it:
    /// one built again each run (a temp file, a pager, a transaction, a B-tree) was a third of a
    /// ten-key IN lookup's time. At most [`KEPT_EPHEMERAL_PAGES`] pages each; dropped when the
    /// statement is prepared again or the cursor closed.
    ephemeral_kept: HashMap<usize, Cursor>,
    /// Amphora: idle recycled [`VersionedCursor`] instances retained by `cursor_id` across
    /// `Statement::reset()` (detached from any ended transaction/snapshot via `rebind_idle`) so
    /// repeated prepared statement executions rebind in place with zero heap allocations, zero
    /// `Arc` refcount churn, and a warm `Descender` inner-page cache.
    versioned_kept: Vec<Option<Cursor>>,
    /// Attached pagers that have open savepoints for statement rollback.
    attached_savepoint_pagers: Vec<Arc<Pager>>,
    /// Pending error to return after FAIL mode commit completes.
    /// When a constraint error occurs with FAIL resolve type in autocommit mode,
    /// we need to commit partial changes before returning the error.
    pub(crate) pending_fail_error: Option<LimboError>,
    /// FAIL can escape a trigger before the parent reaches its Halt opcode.
    /// Keep the error here while index-method writes from earlier rows finish
    /// through the normal resumable I/O path.
    pending_fail_prepare_error: Option<LimboError>,
    /// What the constraint that failed does to the statement: the clause of the Halt that met it, in
    /// this program or in one it runs (SQLite's `Vdbe.errorAction`). ABORT until one has.
    pub(crate) constraint_action: ResolveType,
    /// The transaction's deferred violations when this statement began to write, which it is
    /// refused back to whether or not a statement savepoint was opened for it.
    pub(crate) fk_deferred_violations_at_start: Option<isize>,
    /// The program this one, itself a statement's, hands that statement to run.
    pub(crate) called_program: Option<Box<execute::RunningProgram>>,
    /// How many programs run this one: none for a statement's own.
    pub(crate) program_depth: usize,
    /// When true, `ON CONFLICT ROLLBACK` / `RAISE(ROLLBACK)` aborts only this statement's
    /// savepoint instead of rolling back an enclosing caller transaction, allowing an API-owned
    /// savepoint guard (`Connection::bulk_insert_rows`) to roll back the batch atomically.
    pub(crate) contain_rollback_to_savepoint: bool,
    /// True once the Halt opcode has started finishing the statement. The
    /// statement's outcome is decided at that point, so an interrupt request
    /// arriving during Halt's resumable work (staging index-method writes,
    /// committing the rows FAIL keeps) must not preempt it — it would replace
    /// the promised outcome and drop staged work. The connection-level flag
    /// stays set and clears once no root statement is active.
    pub(crate) halt_in_progress: bool,
    /// Pending CDC info to apply after the program completes successfully.
    /// Set by InitCdcVersion opcode, applied at Halt/Done so that if the
    /// transaction rolls back, the connection's CDC state remains unchanged.
    ///
    /// capture_data_changes has type `Option<CaptureDataChangesInfo>` (off mode is None)
    /// so, for pending_cdc_info we wrap it in one more Option<...> layer to represent if mode changed during program execution
    pub(crate) pending_cdc_info: Option<Option<CaptureDataChangesInfo>>,
    /// Cached subprogram Statements keyed by the PC of the Program instruction.
    /// Avoids re-allocating ProgramState on each trigger/FK-action fire.
    pub(crate) subprogram_stmt_cache: HashMap<usize, Box<Statement>>,
    /// RowSet objects stored by register index
    rowsets: HashMap<usize, RowSet>,
    // Cache of unused allocated Vecs
    pub(crate) spare_agg_payloads: Vec<crate::alloc::Vec<Value>>,
    /// Bloom filters stored by cursor ID for probabilistic set membership testing
    /// Used to avoid unnecessary seeks on ephemeral indexes and hash tables
    pub(crate) bloom_filters: id_map::IdMap<BloomFilter>,
    /// Number of deferred foreign key violations when the statement started.
    /// When a statement subtransaction rolls back, the connection's deferred foreign key violations counter
    /// is reset to this value.
    fk_deferred_violations_when_stmt_started: AtomicIsize,
    /// Number of immediate foreign key violations that occurred during the active statement. If nonzero,
    /// the statement subtransactionwill roll back.
    fk_immediate_violations_during_stmt: AtomicIsize,
    uses_subjournal: bool,
    /// Amphora (G7 step 2, `AC-NS.2.1`): this write statement in an explicit transaction opened a
    /// savepoint of the versioned storage's transaction, to undo it alone.
    versioned_statement: bool,
    /// Amphora: this write statement in an explicit transaction kept no statement journal (its
    /// connection's are off): undoing it alone means rolling back the whole transaction.
    skipped_subjournal: bool,
    /// Whether this statement is an active write inside an explicit transaction.
    pub(crate) is_active_write: bool,
    /// Whether begin_statement was called (savepoint + FK bookkeeping active).
    has_stmt_transaction: bool,
    pub n_change: AtomicI64,
    pub n_total_change: AtomicI64,
    /// The connection's `total_changes()` when this statement began: what a refused commit puts
    /// it back to, its triggers' rows (counted as each of their steps ends) included (AC-NS.2.1).
    total_changes_before: i64,
    /// Whether this statement's first `RETURNING` row made durable the snapshot its rows show
    /// ([`Program::settle_shown_snapshot`]); the rest show that same snapshot, or one a READ
    /// COMMITTED renewal settled as it began, so they skip the wait (T-T1.3.1).
    full_row_settled: bool,
    /// The connection's MvStore handle, revalidated with one pointer compare
    /// per use instead of a full ArcSwap load (see `ProgramState::mv_store`).
    mv_store_cache: Option<arc_swap::Cache<MvStoreHandle, Option<Arc<MvStore>>>>,
    /// Lock-free cache of dependent materialized-view presence for this connection's
    /// main schema, validated against `(schema_generation, prepare_context_generation)`.
    pub(crate) dependent_views_cache: DependentViewsCache,
    /// Per-program analysis of which cursors are eligible for the guarded sequential
    /// `op_new_rowid` rightmost-leaf fast path.
    pub(crate) new_rowid_fast_path: NewRowidFastPath,
    /// Boxed intra-statement affected-row tracker for multi-row PostgreSQL
    /// `INSERT ... ON CONFLICT DO UPDATE` (`TM_SelfModified` -> SQLSTATE `21000`).
    pub(crate) pg_upsert_seen: Option<Box<PgUpsertSeen>>,
    /// Reusable `Insn::BulkInsert` scratch state retained across executions of the same prepared
    /// template statement and dropped on reprepare or statement drop.
    pub(crate) bulk_insert_scratch: Option<Box<crate::storage::bulk_insert::OpBulkInsertState>>,
    /// Per-`Rewind` copy-and-patch Tier-1 JIT analysis and ski-rental state retained across
    /// repeated executions of the same prepared statement and cleared on reprepare.
    pub(crate) jit_loops: HashMap<usize, copy_patch::vdbe_loop::VdbeJitLoopState>,
    /// Active streaming copy-and-patch JIT scan state (cleared on completion, bailout, or reset).
    pub(crate) jit_active: Option<Box<copy_patch::vdbe_loop::ActiveVdbeJitScan>>,
    /// True during a `step_with_waker` invocation, so a commit the step ends with `Done` may
    /// yield its durability back to `Statement` (`StepResult::IO` -> `StepResult::Done`) instead
    /// of blocking (the `async_durable` [`Program::commit_txn`] is passed).
    pub(crate) async_commit_durability: bool,
    /// Committed versioned transaction awaiting built-in group-commit `F_FULLFSYNC` before
    /// `Statement` may acknowledge `StepResult::Done`.
    pub(crate) pending_durable: Option<(
        Arc<crate::storage::versioned::switch::Switch>,
        crate::storage::versioned::switch::DurableFence,
    )>,
}

/// Intra-statement affected-row set for multi-row PostgreSQL `INSERT ... ON CONFLICT DO UPDATE`.
#[derive(Debug)]
pub(crate) enum PgUpsertSeen {
    Rowid(rustc_hash::FxHashSet<i64>),
    WithoutRowid(PgUpsertWithoutRowidTracker),
}

impl PgUpsertSeen {
    #[inline(never)]
    pub(crate) fn clear(&mut self) {
        match self {
            PgUpsertSeen::Rowid(set) => set.clear(),
            PgUpsertSeen::WithoutRowid(tracker) => tracker.clear(),
        }
    }
}

/// Affected primary-key set for a PostgreSQL `WITHOUT ROWID` `INSERT ... ON CONFLICT DO UPDATE`
/// statement (`ExecOnConflictUpdate` `TM_SelfModified` -> SQLSTATE `21000`).
/// Owns `collations` once (`Box<[_]>`, zero `Arc` refcounting) and indexes a flat key arena.
#[derive(Debug)]
pub(crate) struct PgUpsertWithoutRowidTracker {
    pub(crate) cursor_id: usize,
    collations: Box<[crate::translate::collate::CollationSeq]>,
    /// Flat arena of affected primary-key tuples (`keys.len() == count * collations.len()`).
    keys: Vec<Value>,
    /// Maps collation-normalized 64-bit key hash to tuple indices in `keys`.
    buckets: rustc_hash::FxHashMap<u64, smallvec::SmallVec<[usize; 1]>>,
    /// Reusable extraction scratch avoiding per-probe heap allocations.
    probe_scratch: Vec<Value>,
}

impl PgUpsertWithoutRowidTracker {
    pub(crate) fn new(
        cursor_id: usize,
        collations: Vec<crate::translate::collate::CollationSeq>,
    ) -> Self {
        Self {
            cursor_id,
            collations: collations.into_boxed_slice(),
            keys: Vec::new(),
            buckets: rustc_hash::FxHashMap::default(),
            probe_scratch: Vec::new(),
        }
    }

    pub(crate) fn clear(&mut self) {
        self.keys.clear();
        self.buckets.clear();
        self.probe_scratch.clear();
    }

    /// Extracts an exact `i64` from an IEEE-754 `f64` iff SQLite's `sqlite_int_float_cmp`
    /// orders it equal to that integer.
    fn exact_f64_to_i64(v: f64) -> Option<i64> {
        const MANT_MASK: u64 = (1u64 << 52) - 1;
        const IMPLICIT_BIT: u64 = 1u64 << 52;
        let bits = v.to_bits();
        let sign = bits.wrapping_shr(63);
        let exp = bits.wrapping_shr(52) & 0x7ff;
        let mant = bits & MANT_MASK;
        if exp == 0 && mant == 0 {
            return Some(0);
        }
        if exp == 1086 && mant == 0 && sign == 1 {
            return Some(i64::MIN);
        }
        if !(1023..=1085).contains(&exp) {
            return None;
        }
        let unbiased = exp.checked_sub(1023)?;
        let sig = IMPLICIT_BIT | mant;
        let mag = if unbiased >= 52 {
            let shift = u32::try_from(unbiased.checked_sub(52)?).ok()?;
            sig.checked_shl(shift)?
        } else {
            let shift = u32::try_from(52u64.checked_sub(unbiased)?).ok()?;
            let frac_mask = (1u64.checked_shl(shift)?).checked_sub(1)?;
            if sig & frac_mask != 0 {
                return None;
            }
            sig.checked_shr(shift)?
        };
        let signed = i64::try_from(mag).ok()?;
        if sign == 1 {
            signed.checked_neg()
        } else {
            Some(signed)
        }
    }

    fn hash_values(
        values: &[Value],
        collations: &[crate::translate::collate::CollationSeq],
    ) -> u64 {
        use crate::translate::collate::CollationSeq;
        use std::hash::{Hash, Hasher};

        let mut hasher = rustc_hash::FxHasher::default();
        for (val, &col) in values.iter().zip(collations.iter()) {
            match val {
                Value::Null => 0u8.hash(&mut hasher),
                Value::Numeric(crate::numeric::Numeric::Integer(i)) => {
                    1u8.hash(&mut hasher);
                    i.hash(&mut hasher);
                }
                Value::Numeric(crate::numeric::Numeric::Float(f)) => {
                    let v = f64::from(*f);
                    if let Some(i) = Self::exact_f64_to_i64(v) {
                        1u8.hash(&mut hasher);
                        i.hash(&mut hasher);
                    } else {
                        2u8.hash(&mut hasher);
                        v.to_bits().hash(&mut hasher);
                    }
                }
                Value::Text(t) => {
                    3u8.hash(&mut hasher);
                    let s = t.as_str();
                    match col {
                        CollationSeq::Unset | CollationSeq::Binary => {
                            s.as_bytes().hash(&mut hasher)
                        }
                        CollationSeq::NoCase => {
                            let prefix = s.split('\0').next().unwrap_or(s);
                            for b in prefix.bytes() {
                                b.to_ascii_lowercase().hash(&mut hasher);
                            }
                            s.len().hash(&mut hasher);
                        }
                        CollationSeq::Rtrim => {
                            s.trim_end_matches(' ').as_bytes().hash(&mut hasher);
                        }
                        CollationSeq::Locale(_) | CollationSeq::Custom(_) => {}
                    }
                }
                Value::Blob(b) => {
                    4u8.hash(&mut hasher);
                    b.as_slice().hash(&mut hasher);
                }
            }
        }
        hasher.finish()
    }

    fn tuples_equal(
        a: &[Value],
        b: &[Value],
        collations: &[crate::translate::collate::CollationSeq],
    ) -> bool {
        if a.len() != b.len() {
            return false;
        }
        for ((va, vb), &col) in a.iter().zip(b.iter()).zip(collations.iter()) {
            if crate::types::compare_immutable_single(va, vb, col) != std::cmp::Ordering::Equal {
                return false;
            }
        }
        true
    }

    fn extract_into_scratch(&mut self, record: &ImmutableRecord) -> Result<()> {
        let pk_len = self.collations.len();
        self.probe_scratch.clear();
        if self.probe_scratch.capacity() < pk_len {
            let add = pk_len.saturating_sub(self.probe_scratch.capacity());
            self.probe_scratch
                .try_reserve(add)
                .map_err(|_| LimboError::OutOfMemory)?;
        }
        for val_res in record.iter()?.take(pk_len) {
            self.probe_scratch.push(val_res?.to_owned()?);
        }
        if self.probe_scratch.len() != pk_len {
            return Err(LimboError::Corrupt(
                "WITHOUT ROWID record shorter than primary key".into(),
            ));
        }
        Ok(())
    }

    fn bucket_contains_scratch(&self, hash: u64) -> bool {
        let pk_len = self.collations.len();
        let Some(indices) = self.buckets.get(&hash) else {
            return false;
        };
        for &idx in indices {
            let Some(start) = idx.checked_mul(pk_len) else {
                continue;
            };
            let Some(end) = start.checked_add(pk_len) else {
                continue;
            };
            if let Some(existing) = self.keys.get(start..end) {
                if Self::tuples_equal(existing, &self.probe_scratch, &self.collations) {
                    return true;
                }
            }
        }
        false
    }

    pub(crate) fn record_key(&mut self, record: &ImmutableRecord) -> Result<()> {
        self.extract_into_scratch(record)?;
        let hash = Self::hash_values(&self.probe_scratch, &self.collations);
        if self.bucket_contains_scratch(hash) {
            return Ok(());
        }
        let pk_len = self.collations.len();
        let tuple_idx = if pk_len == 0 {
            0
        } else {
            self.keys.len().checked_div(pk_len).unwrap_or(0)
        };
        self.keys
            .try_reserve(pk_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.buckets
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.keys.append(&mut self.probe_scratch);
        self.buckets.entry(hash).or_default().push(tuple_idx);
        Ok(())
    }

    pub(crate) fn contains_key(&mut self, record: &ImmutableRecord) -> Result<bool> {
        self.extract_into_scratch(record)?;
        let hash = Self::hash_values(&self.probe_scratch, &self.collations);
        Ok(self.bucket_contains_scratch(hash))
    }
}

/// Cached dependent materialized-view check on [`ProgramState`].
///
/// Always validated against the connection's monotonic `schema_generation` and
/// `prepare_context_generation` before returning a cached answer, so any DDL,
/// in-transaction `CREATE MATERIALIZED VIEW` / `DROP VIEW`, `ROLLBACK`,
/// `ROLLBACK TO SAVEPOINT`, `VACUUM`, or MVCC checkpoint publish invalidates immediately.
#[derive(Clone, Debug, Default)]
pub(crate) enum DependentViewsCache {
    #[default]
    Empty,
    /// At `(schema_gen, prepare_gen)`, the main schema has no materialized views on any table.
    NoMaterializedViews { schema_gen: u64, prepare_gen: u64 },
    /// At `(schema_gen, prepare_gen)`, the main schema has materialized views; caches the
    /// result for the last queried table name (bounded to one `String` per statement).
    ForTable {
        schema_gen: u64,
        prepare_gen: u64,
        table_name: String,
        has_dependent_views: bool,
    },
}

/// Cached per-program eligibility for the guarded sequential `op_new_rowid` fast path.
#[derive(Clone, Debug, Default)]
pub(crate) enum NewRowidFastPath {
    #[default]
    Unknown,
    /// Program contains trigger/FK subprograms or failed analysis allocation; never fast-path.
    Disabled,
    /// Program has no subprograms; cursors NOT in `disallowed` may use the rightmost-leaf fast path.
    Analyzed { disallowed: BitSet<usize> },
}

fn analyze_new_rowid_fast_path(program: &Program) -> NewRowidFastPath {
    let mut disallowed = BitSet::default();
    for (insn, _) in &program.prepared.insns {
        let disallowed_cursor = match insn {
            Insn::Program { .. } => return NewRowidFastPath::Disabled,
            Insn::Insert { cursor, flag, .. }
                if flag.has(insn::InsertFlags::REQUIRE_SEEK)
                    || flag.has(insn::InsertFlags::SKIP_LAST_ROWID)
                    || flag.has(insn::InsertFlags::UPDATE_ROWID_CHANGE) =>
            {
                Some(*cursor)
            }
            Insn::Delete { cursor_id, .. } => Some(*cursor_id),
            Insn::NewRowid {
                cursor,
                prev_largest_reg,
                ..
            } if *prev_largest_reg != 0 => Some(*cursor),
            _ => None,
        };
        if let Some(cursor_id) = disallowed_cursor {
            if disallowed.set(cursor_id).is_err() {
                return NewRowidFastPath::Disabled;
            }
        }
    }
    NewRowidFastPath::Analyzed { disallowed }
}

/// Lets an `arc_swap::Cache` follow the MvStore slot of a database.
pub(crate) struct MvStoreHandle(Arc<crate::Database>);

impl std::ops::Deref for MvStoreHandle {
    type Target = arc_swap::ArcSwapOption<MvStore>;

    fn deref(&self) -> &Self::Target {
        &self.0.mv_store
    }
}

impl std::fmt::Debug for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Program").finish()
    }
}

// See: https://github.com/tursodatabase/turso/issues/1552
// SAFETY: Rust cannot derive Send + Sync automatically mainly because of `Row` struct
// as it contains a `*const Register`.
// Program + Program State upholds Rust aliasing rules with `Row` by only giving out immutable references to
// the internal `result_row` and by invalidating the result row whenever the program is stepped.
unsafe impl Send for ProgramState {}
unsafe impl Sync for ProgramState {}
crate::assert::assert_send_sync!(ProgramState);

impl ProgramState {
    /// Heap bytes held directly by this run's state (excluding cached subprogram statements,
    /// which [`ProgramState::heap_bytes`] sums iteratively without recursion).
    pub(crate) fn own_heap_bytes(&self) -> usize {
        let held = self.registers.iter().fold(0usize, |n, register| {
            n.saturating_add(match register {
                Register::Value(value) => value_heap_bytes(value),
                Register::Record(record) => record.get_payload().len(),
                Register::Aggregate(_) => 0,
            })
        });
        let params_held = self
            .parameters
            .iter()
            .fold(0usize, |n, value| n.saturating_add(value_heap_bytes(value)));
        let versioned_held = self.versioned_kept.iter().fold(0usize, |n, slot| {
            n.saturating_add(slot.as_ref().map_or(0, cursor_heap_bytes))
        });
        let ephemeral_held = self.ephemeral_kept.values().fold(0usize, |n, cursor| {
            n.saturating_add(cursor_heap_bytes(cursor))
        });
        [
            array_bytes::<Register>(self.registers.len()),
            held,
            array_bytes::<Option<Cursor>>(self.cursors.capacity()),
            array_bytes::<i64>(self.cursor_seqs.capacity()),
            array_bytes::<Value>(self.parameters.capacity()),
            params_held,
            self.recycled_record_buf
                .as_ref()
                .map_or(0, crate::types::RecordBuf::capacity),
            array_bytes::<Option<Cursor>>(self.versioned_kept.capacity()),
            versioned_held,
            array_bytes::<(usize, Cursor)>(self.ephemeral_kept.capacity()),
            ephemeral_held,
            array_bytes::<(usize, Box<Statement>)>(self.subprogram_stmt_cache.capacity()),
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }

    /// The bytes this run's state holds on the heap beside itself: its registers, bound
    /// parameters, recycled record buffer, retained versioned/ephemeral cursors, cursor slots,
    /// and cached subprogram statements, each at its allocated capacity.
    pub(crate) fn heap_bytes(&self) -> usize {
        let mut total = self.own_heap_bytes();
        if self.subprogram_stmt_cache.is_empty() {
            return total;
        }
        let mut stack: Vec<&Statement> = self
            .subprogram_stmt_cache
            .values()
            .map(Box::as_ref)
            .collect();
        while let Some(sub) = stack.pop() {
            total = total.saturating_add(sub.own_footprint_bytes());
            stack.extend(sub.cached_subprograms());
        }
        total
    }

    pub fn new(max_registers: usize, max_cursors: usize) -> Self {
        let cursors: Vec<Option<Cursor>> = (0..max_cursors).map(|_| None).collect();
        let cursor_seqs = vec![0i64; max_cursors];
        let registers = (0..max_registers)
            .map(|_| Register::Value(Value::Null))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            check_countdown: 1,
            check_interval: MAX_CHECK_INTERVAL,
            last_checked_vm_steps: 0,
            io_completions: None,
            extension_state: crate::native_ext::ExtensionState::None,
            pc: 0,
            cursors,
            index_method_contexts: vec![None; max_cursors],
            closed_index_method_cursors: Vec::new(),
            index_method_finalize_cursor: 0,
            index_method_finalize_subprogram_keys: None,
            index_method_finalize_subprogram: 0,
            index_methods_finalized: false,
            cursor_seqs,
            registers,
            recycled_record_buf: None,
            pre_op_registers: None,
            result_row: None,
            last_compare: None,
            deferred_seeks: vec![None; max_cursors],
            ended_coroutine: vec![],
            once: SmallVec::<[u32; 4]>::new(),
            execution_state: ProgramExecutionState::Init,
            query_deadline: None,
            explicit_checkpoint_guard: None,
            checkpoint_blocked: false,
            parameters: Vec::new(),
            commit_state: CommitState::Ready,
            sequence_inner_commit: None,
            sequence_inner_tx_pending: None,
            sequence_inner_retry_count: 0,
            #[cfg(feature = "json")]
            json_cache: JsonCacheCell::new(),
            active_op_state: ActiveOpStateSlot::default(),
            seek_state: OpSeekState::Start,
            metrics: StatementMetrics::new(),
            row_counts: Vec::new(),
            seek_times: Vec::new(),
            row_batch_timer: None,
            star_trace_base: (0, 0),
            leaf_batches: leaf_batch::LeafBatches::default(),
            skip_walks: crate::skipping::SkipWalks::default(),
            columnar_walks: id_map::IdMap::default(),
            distinct_key_values: Vec::new(),
            op_vacuum_state: VacuumOpState::None,
            view_delta_state: ViewDeltaCommitState::NotStarted,
            auto_txn_cleanup: TxnCleanup::None,
            fk_deferred_violations_when_stmt_started: AtomicIsize::new(0),
            fk_immediate_violations_during_stmt: AtomicIsize::new(0),
            rowsets: HashMap::default(),
            spare_agg_payloads: Vec::new(),
            bloom_filters: id_map::IdMap::default(),
            hash_tables: id_map::IdMap::default(),
            join_switches: HashMap::default(),
            star_orders: id_map::IdMap::default(),
            like_matchers: Vec::new(),
            func_like_matchers: Vec::new(),
            handoff_open: false,
            handoff_asked: false,
            group_tables: id_map::IdMap::default(),
            morsel_rows: None,
            morsel_coroutine_rows: HashMap::default(),
            rows_timed: None,
            ephemeral_temp_files: HashMap::default(),
            ephemeral_kept: HashMap::default(),
            versioned_kept: Vec::new(),
            uses_subjournal: false,
            versioned_statement: false,
            skipped_subjournal: false,
            is_active_write: false,
            has_stmt_transaction: false,
            attached_savepoint_pagers: Vec::new(),
            n_change: AtomicI64::new(0),
            n_total_change: AtomicI64::new(0),
            total_changes_before: 0,
            full_row_settled: false,
            explain_state: RwLock::new(ExplainState::default()),
            pending_fail_error: None,
            pending_fail_prepare_error: None,
            constraint_action: ResolveType::Abort,
            fk_deferred_violations_at_start: None,
            called_program: None,
            program_depth: 0,
            contain_rollback_to_savepoint: false,
            halt_in_progress: false,
            pending_cdc_info: None,
            subprogram_stmt_cache: HashMap::default(),
            mv_store_cache: None,
            dependent_views_cache: DependentViewsCache::Empty,
            new_rowid_fast_path: NewRowidFastPath::Unknown,
            pg_upsert_seen: None,
            bulk_insert_scratch: None,
            jit_loops: HashMap::default(),
            jit_active: None,
            async_commit_durability: false,
            pending_durable: None,
        }
    }

    pub fn set_register(&mut self, idx: usize, value: Register) {
        self.registers[idx] = value;
    }

    pub fn get_register(&self, idx: usize) -> &Register {
        &self.registers[idx]
    }

    pub fn column_count(&self) -> usize {
        self.registers.len()
    }

    pub fn column(&self, i: usize) -> Option<String> {
        Some(format!("{:?}", self.registers[i]))
    }

    pub fn interrupt(&mut self) {
        self.execution_state = ProgramExecutionState::Interrupting;
    }

    pub fn is_interrupted(&self) -> bool {
        matches!(self.execution_state, ProgramExecutionState::Interrupting)
    }

    pub fn bind_at(&mut self, index: NonZero<usize>, value: Value) -> Result<()> {
        let i = index.get() - 1;
        if i >= self.parameters.len() {
            self.parameters.resize(i + 1, Value::Null);
        }
        let slot = &mut self.parameters[i];
        match (slot, value) {
            (Value::Null, Value::Null) => {}
            (Value::Numeric(Numeric::Integer(existing)), Value::Numeric(Numeric::Integer(new))) => {
                *existing = new
            }
            (Value::Numeric(Numeric::Float(existing)), Value::Numeric(Numeric::Float(new))) => {
                *existing = new
            }
            (Value::Text(existing), Value::Text(new)) => existing.do_extend(&new)?,
            (Value::Blob(existing), Value::Blob(new)) => existing.do_extend(&new)?,
            (slot, value) => *slot = value,
        }
        Ok(())
    }

    pub fn clear_bindings(&mut self) {
        self.parameters.clear();
    }

    pub fn get_parameter(&self, index: NonZero<usize>) -> Value {
        let i = index.get() - 1;
        self.parameters.get(i).cloned().unwrap_or(Value::Null)
    }

    #[inline]
    pub(crate) fn get_parameter_ref(&self, index: NonZero<usize>) -> Option<&Value> {
        let i = index.get().checked_sub(1)?;
        self.parameters.get(i)
    }

    #[inline]
    pub(crate) fn registers_mut(&mut self) -> &mut [Register] {
        &mut self.registers
    }

    /// Exposes `registers[start_reg .. start_reg + count]` as the active [`Row`] without
    /// duplicating raw-pointer construction outside `vdbe`.
    #[inline]
    pub(crate) fn set_result_row(&mut self, start_reg: usize, count: usize) -> bool {
        let Some(end) = start_reg.checked_add(count) else {
            return false;
        };
        if end > self.registers.len() {
            return false;
        }
        let Some(first) = self.registers.get(start_reg) else {
            return false;
        };
        self.result_row = Some(Row {
            values: first as *const Register,
            count,
        });
        true
    }

    /// Detaches active main-database [`VersionedCursor`]s right before commit and retains them in
    /// `self.versioned_kept` (dropping `SharedTxn` refcount to `1` for `spare_txn` reuse while
    /// avoiding `SwitchState` mutex/HashMap round-trips on hot prepared statements).
    pub(crate) fn recycle_versioned_cursors_to_switch(&mut self, conn: &Connection) {
        let Some(switch) = conn.main_versioned() else {
            return;
        };
        let db = switch.db();
        for (cursor_id, slot) in self.cursors.iter_mut().enumerate() {
            let matches_main = match slot {
                Some(Cursor::Dyn(cursor, ..)) => (cursor.as_mut() as &mut dyn std::any::Any)
                    .downcast_mut::<crate::storage::versioned::cursor::VersionedCursor>()
                    .is_some_and(|vc| {
                        if vc.belongs_to(&db) {
                            vc.rebind_idle();
                            true
                        } else {
                            false
                        }
                    }),
                _ => false,
            };
            if matches_main {
                if let Some(taken) = slot.take() {
                    if self.versioned_kept.len() <= cursor_id {
                        self.versioned_kept
                            .resize_with(cursor_id.saturating_add(1), || None);
                    }
                    if let Some(kept_slot) = self.versioned_kept.get_mut(cursor_id) {
                        *kept_slot = Some(taken);
                    }
                }
            }
        }
    }

    /// Returns `true` when this [`ProgramState`] holds no open subprograms, checkpoint guards,
    /// active multi-step opcode states, aggregates, virtual table cursors, or transaction cleanup
    /// state, so resetting a cleanly completed (`Done`/`Init`) statement can skip `Program::abort`.
    #[inline]
    pub(crate) fn is_clean_for_fast_reset(&self) -> bool {
        self.called_program.is_none()
            && matches!(
                self.extension_state,
                crate::native_ext::ExtensionState::None
            )
            && self.jit_active.is_none()
            && self.explicit_checkpoint_guard.is_none()
            && !self.checkpoint_blocked
            && self.active_op_state.is_idle()
            && matches!(self.commit_state, CommitState::Ready)
            && matches!(self.op_vacuum_state, VacuumOpState::None)
            && self.sequence_inner_tx_pending.is_none()
            && !self.is_active_write
            && !self.has_stmt_transaction
            && matches!(self.auto_txn_cleanup, TxnCleanup::None)
            && !self.uses_subjournal
            && !self
                .registers
                .iter()
                .any(|r| matches!(r, Register::Aggregate(_)))
            && !self
                .cursors
                .iter()
                .any(|c| matches!(c, Some(Cursor::Virtual(..))))
    }

    pub fn reset(&mut self, max_registers: Option<usize>, max_cursors: Option<usize>) {
        self.check_countdown = 1;
        self.last_checked_vm_steps = self.metrics.vm_steps;
        if self.io_completions.is_some() {
            self.io_completions = None;
        }
        if !self.seek_times.is_empty() {
            self.seek_times.clear();
        }
        self.row_batch_timer = None;
        if !matches!(
            self.extension_state,
            crate::native_ext::ExtensionState::None
        ) {
            self.extension_state = crate::native_ext::ExtensionState::None;
        }
        self.pc = 0;

        if let Some(max_cursors) = max_cursors {
            self.cursors.resize_with(max_cursors, || None);
            self.index_method_contexts.resize_with(max_cursors, || None);
            self.cursor_seqs.resize(max_cursors, 0);
            self.deferred_seeks.resize(max_cursors, None);
        }
        if self.result_row.is_some() {
            self.result_row = None;
        }
        if let Some(max_registers) = max_registers {
            // into_vec and into_boxed_slice do not allocate
            let mut registers = std::mem::take(&mut self.registers).into_vec();
            // As we are dropping whatever is in the result row, we can be sure that no one is referencing values from `*const Register` inside `Row`.
            registers.resize_with(max_registers, || Register::Value(Value::Null));
            self.registers = registers.into_boxed_slice();
        }
        // Amphora: a statement prepared again has other cursors; the same one runs again on what
        // it kept.
        let keep_ephemeral = max_cursors.is_none();
        if !keep_ephemeral {
            self.ephemeral_kept.clear();
            self.versioned_kept.clear();
        }
        // reset cursors as they can have cached information which will be no longer relevant on next program execution
        for (cursor_id, (cursor, context)) in self
            .cursors
            .iter_mut()
            .zip(self.index_method_contexts.iter_mut())
            .enumerate()
        {
            if cursor.is_none() && context.is_none() {
                continue;
            }
            if let (Some(Cursor::IndexMethod(cursor)), Some(context)) =
                (cursor.as_mut(), context.as_ref())
            {
                cursor.close(context);
            }
            match cursor.take() {
                Some(Cursor::BTree(btree, info))
                    if keep_ephemeral
                        && self.ephemeral_temp_files.contains_key(&cursor_id)
                        && btree.pager.cached_pages() <= KEPT_EPHEMERAL_PAGES =>
                {
                    self.ephemeral_kept
                        .insert(cursor_id, Cursor::BTree(btree, info));
                }
                Some(Cursor::BTree(cursor, ..)) => {
                    crate::storage::btree::CursorTrait::recycle(cursor)
                }
                Some(Cursor::Dyn(mut cursor, info)) if keep_ephemeral => {
                    if let Some(vc) = (cursor.as_mut() as &mut dyn std::any::Any)
                        .downcast_mut::<crate::storage::versioned::cursor::VersionedCursor>(
                    ) {
                        vc.rebind_idle();
                        if self.versioned_kept.len() <= cursor_id {
                            self.versioned_kept
                                .resize_with(cursor_id.saturating_add(1), || None);
                        }
                        if let Some(slot) = self.versioned_kept.get_mut(cursor_id) {
                            *slot = Some(Cursor::Dyn(cursor, info));
                        }
                    } else {
                        cursor.recycle();
                    }
                }
                Some(Cursor::Dyn(cursor, ..)) => cursor.recycle(),
                _ => {}
            }
            if context.is_some() {
                *context = None;
            }
        }
        if !self.closed_index_method_cursors.is_empty() {
            // for performance reasons
            for (mut cursor, context) in self.closed_index_method_cursors.drain(..) {
                cursor.close(&context);
            }
        }
        self.index_method_finalize_cursor = 0;
        if self.index_method_finalize_subprogram_keys.is_some() {
            self.index_method_finalize_subprogram_keys = None;
        }
        self.index_method_finalize_subprogram = 0;
        self.index_methods_finalized = false;
        if max_registers.is_some() {
            self.recycled_record_buf = None;
        }
        for r in self.registers.iter_mut() {
            match r {
                Register::Value(Value::Null) => {}
                Register::Value(v) => *v = Value::Null,
                Register::Record(rec)
                    if max_registers.is_none()
                        && self.recycled_record_buf.is_none()
                        && rec.get_payload().len()
                            <= crate::storage::versioned::page::PAGE_SIZE =>
                {
                    self.recycled_record_buf = Some(r.take_buf());
                }
                _ => r.set_null(),
            }
        }
        self.last_compare = None;
        // Amphora: a run counts from nothing; a program prepared again may have other counters.
        if max_cursors.is_some() {
            self.row_counts.clear();
            self.like_matchers.clear();
            self.func_like_matchers.clear();
            self.dependent_views_cache = DependentViewsCache::Empty;
            self.new_rowid_fast_path = NewRowidFastPath::Unknown;
        } else if !self.row_counts.is_empty() {
            self.row_counts.fill(0);
        }
        self.leaf_batches.clear();
        self.skip_walks.clear();
        if !self.columnar_walks.is_empty() {
            self.columnar_walks.clear();
        }
        for s in self.deferred_seeks.iter_mut() {
            if s.is_some() {
                *s = None;
            }
        }
        if !self.ended_coroutine.is_empty() {
            self.ended_coroutine.clear();
        }
        if !self.once.is_empty() {
            self.once.clear();
        }
        self.execution_state = ProgramExecutionState::Init;
        self.query_deadline = None;
        if self.explicit_checkpoint_guard.is_some() {
            self.explicit_checkpoint_guard = None;
        }
        self.checkpoint_blocked = false;
        #[cfg(feature = "json")]
        self.json_cache.clear();

        // A caller can reset or drop a statement after an MVCC auto-checkpoint
        // has yielded I/O. Waiting for that I/O does not step the nested
        // CheckpointStateMachine again, so release its checkpoint lock before
        // replacing commit_state with Ready.
        if !matches!(self.commit_state, CommitState::Ready) {
            self.commit_state.cleanup_mvcc_checkpoint_state();
            self.commit_state = CommitState::Ready;
        }
        self.active_op_state.clear();
        self.seek_state = OpSeekState::Start;
        // Drop any in-flight sequence inner-tx commit-state-machine. If
        // it was mid-step the inner mv_tx has already been swapped back
        // (we handle that on every code path inside
        // `op_sequence_commit_inner_tx`) so dropping the state machine
        // here only releases its references.
        if self.sequence_inner_commit.is_some() {
            self.sequence_inner_commit = None;
        }
        if !matches!(self.op_vacuum_state, VacuumOpState::None) {
            self.op_vacuum_state = VacuumOpState::None;
        }
        if !matches!(self.view_delta_state, ViewDeltaCommitState::NotStarted) {
            self.view_delta_state = ViewDeltaCommitState::NotStarted;
        }
        self.auto_txn_cleanup = TxnCleanup::None;
        *self.fk_immediate_violations_during_stmt.get_mut() = 0;
        *self.fk_deferred_violations_when_stmt_started.get_mut() = 0;
        if !self.rowsets.is_empty() {
            self.rowsets.clear();
        }
        if !self.bloom_filters.is_empty() {
            self.bloom_filters.clear();
        }
        if !self.hash_tables.is_empty() {
            self.hash_tables.clear();
        }
        if !self.join_switches.is_empty() {
            self.join_switches.clear();
        }
        if !self.star_orders.is_empty() {
            self.star_orders.clear();
        }
        self.handoff_open = false;
        self.handoff_asked = false;
        if !self.group_tables.is_empty() {
            self.group_tables.clear();
        }
        if self.morsel_rows.is_some() {
            self.morsel_rows = None;
        }
        if !self.morsel_coroutine_rows.is_empty() {
            self.morsel_coroutine_rows.clear();
        }
        if self.rows_timed.is_some() {
            self.rows_timed = None;
        }
        if !self.ephemeral_temp_files.is_empty() {
            let kept = &self.ephemeral_kept;
            self.ephemeral_temp_files
                .retain(|cursor_id, _| kept.contains_key(cursor_id));
        }
        self.uses_subjournal = false;
        self.versioned_statement = false;
        self.skipped_subjournal = false;
        self.is_active_write = false;
        self.has_stmt_transaction = false;
        if !self.distinct_key_values.is_empty() {
            self.distinct_key_values.clear();
        }
        if !self.attached_savepoint_pagers.is_empty() {
            self.attached_savepoint_pagers.clear();
        }
        *self.n_change.get_mut() = 0;
        *self.n_total_change.get_mut() = 0;
        // reset has exclusive access, so no lock or atomic store is needed.
        self.explain_state.get_mut().clear();
        if self.pending_fail_error.is_some() {
            self.pending_fail_error = None;
        }
        if self.pending_fail_prepare_error.is_some() {
            self.pending_fail_prepare_error = None;
        }
        self.constraint_action = ResolveType::Abort;
        self.fk_deferred_violations_at_start = None;
        if self.called_program.is_some() {
            self.called_program = None;
        }
        self.halt_in_progress = false;
        if self.pending_cdc_info.is_some() {
            self.pending_cdc_info = None;
        }
        if !self.subprogram_stmt_cache.is_empty() {
            self.subprogram_stmt_cache.clear();
        }
        if self.jit_active.is_some() {
            self.jit_active = None;
        }
        self.async_commit_durability = false;
        if self.pending_durable.is_some() {
            self.pending_durable = None;
        }
        if max_cursors.is_some() {
            self.pg_upsert_seen = None;
            self.bulk_insert_scratch = None;
            self.jit_loops.clear();
        } else {
            if let Some(seen) = self.pg_upsert_seen.as_mut() {
                seen.clear();
            }
            if let Some(scratch) = self.bulk_insert_scratch.as_mut() {
                scratch.clear_for_reuse();
            }
        }
    }

    /// What `err` does to the statement where that is the error's to say: RAISE names its action, and
    /// a constraint has that of the conflict clause it was checked under. `None` for an error no
    /// clause applies to.
    fn error_action(&self, err: &LimboError) -> Option<ResolveType> {
        match err {
            LimboError::Raise(action, _) => Some(*action),
            LimboError::Constraint(_) => Some(self.constraint_action),
            _ => None,
        }
    }

    pub(crate) fn record_statement_change(&self) {
        bump_change_count(&self.n_change);
        bump_change_count(&self.n_total_change);
    }

    pub(crate) fn record_statement_changes(&self, count: i64) {
        add_to_change_count(&self.n_change, count);
        add_to_change_count(&self.n_total_change, count);
    }

    pub(crate) fn record_total_change(&self) {
        bump_change_count(&self.n_total_change);
    }

    /// Whether this statement may finish the implicit autocommit transaction
    /// now, including re-entry while its commit is in progress.
    #[inline(always)]
    /// `self_counted` is true while this statement is still included in
    /// `Connection::n_active_root_statements`. It is false when a statement
    /// that already finished (released on Done or on its step error) is being
    /// reset or dropped — then every counted statement is a *sibling*, and
    /// treating the count as "just me" would make teardown finish or roll
    /// back a transaction a suspended sibling is still using (e.g. a COMMIT
    /// parked inside its post-commit auto-checkpoint).
    pub(crate) fn can_autocommit_now(
        &mut self,
        connection: &Connection,
        self_counted: bool,
    ) -> bool {
        let is_already_committing = !matches!(self.commit_state, CommitState::Ready);
        if is_already_committing {
            return true;
        }
        let active_writers = connection.n_active_writes.load(Ordering::SeqCst);
        turso_assert!(
            active_writers <= 1,
            "n_active_writes must be 0 or 1, got {active_writers}"
        );
        if self.is_active_write {
            turso_assert!(
                active_writers == 1,
                "active writer state without an active writer count"
            );
        }
        if self.mv_store(connection).is_some() {
            // MVCC keeps one tx id on the connection. A writer waits for
            // sibling readers, and a reader waits for sibling readers/writers.
            return self.auto_txn_cleanup == TxnCleanup::RollbackTxn
                && connection.n_active_root_statements.load(Ordering::SeqCst)
                    == i32::from(self_counted)
                && (self.is_active_write || active_writers == 0);
        }
        if self.auto_txn_cleanup == TxnCleanup::RollbackTxn && self.is_active_write {
            // Pager/WAL writers can finish while sibling readers remain
            // active, like SQLite commits when the halting statement is the
            // only writer (the nVdbeWrite check in sqlite3VdbeHalt). The
            // readers keep their cursors and release them when they finish.
            return true;
        }
        // Non-main pagers keep their transaction state on the pager itself,
        // like SQLite keeps it on the Btree handle (Btree.inTrans), and the
        // transaction is shared by every statement on the connection.
        let attached_txn_open = || {
            connection.with_all_attached_pagers_with_index(|pagers| {
                pagers
                    .iter()
                    .any(|(_, pager)| pager.holds_read_lock() || pager.holds_write_lock())
            })
        };
        if connection.n_active_root_statements.load(Ordering::SeqCst) > i32::from(self_counted) {
            // Readers can finish while sibling readers remain active, but a
            // shared attached transaction may only be finished by the last
            // active statement, like SQLite's btreeEndTransaction keeps the
            // transaction open while db->nVdbeRead > 1.
            return self.auto_txn_cleanup == TxnCleanup::RollbackTxn
                && active_writers == 0
                && !attached_txn_open();
        }
        // This is the last active statement: finish its own transaction, or
        // an attached transaction a deferring sibling left behind — SQLite's
        // vdbeCommit visits every database on halt, so leftovers are closed
        // even by a statement that never started a transaction itself.
        if active_writers != 0 {
            return false;
        }
        self.auto_txn_cleanup == TxnCleanup::RollbackTxn
            || (connection.get_auto_commit() && attached_txn_open())
    }

    /// The MvStore this statement runs against: the same answer as
    /// `Connection::mv_store`, but a full ArcSwap load (thread-local debt
    /// slot, ~50 instructions) only when the slot changed since the last
    /// call. The MVCC bootstrap connection never uses the store.
    #[inline(always)]
    pub(crate) fn mv_store(&mut self, connection: &Connection) -> Option<&Arc<MvStore>> {
        if connection.is_mvcc_bootstrap_connection() {
            return None;
        }
        self.db_mv_store(connection).as_ref()
    }

    /// The MvStore of the database, whether or not this connection is the
    /// MVCC bootstrap connection: the same answer as `Database::get_mv_store`.
    #[inline(always)]
    pub(crate) fn db_mv_store(&mut self, connection: &Connection) -> &Option<Arc<MvStore>> {
        let cache = self
            .mv_store_cache
            .get_or_insert_with(|| arc_swap::Cache::new(MvStoreHandle(connection.db.clone())));
        debug_assert!(
            std::ptr::eq(cache.arc_swap(), &connection.db.mv_store),
            "statement state used with a connection on another database"
        );
        cache.load()
    }

    /// Returns `true` iff `cursor_id` in `program` is free of triggers/subprograms,
    /// `AUTOINCREMENT`, `ON CONFLICT DO UPDATE`, `REPLACE`, and cursor deletes, making it
    /// eligible for the guarded sequential `op_new_rowid` rightmost-leaf fast path.
    #[inline]
    pub(crate) fn new_rowid_fast_path_eligible(
        &mut self,
        program: &Program,
        cursor_id: CursorID,
    ) -> bool {
        if matches!(self.new_rowid_fast_path, NewRowidFastPath::Unknown) {
            self.new_rowid_fast_path = analyze_new_rowid_fast_path(program);
        }
        match &self.new_rowid_fast_path {
            NewRowidFastPath::Analyzed { disallowed } => !disallowed.get(cursor_id),
            NewRowidFastPath::Unknown | NewRowidFastPath::Disabled => false,
        }
    }

    #[inline]
    pub fn record_rows_read(&mut self, count: u64) {
        self.metrics.rows_read = self.metrics.rows_read.wrapping_add(count);
    }

    #[inline]
    pub fn record_rows_written(&mut self, count: u64) {
        self.metrics.rows_written = self.metrics.rows_written.wrapping_add(count);
    }

    /// Parks the completion an instruction waits for and answers the result
    /// the instruction returns for it. The dispatch loop takes the
    /// completion back with [`Self::take_suspended_io`] before it decides
    /// whether the statement yields to the caller.
    #[inline]
    pub(crate) fn suspend_on_io(&mut self, io: IOCompletions) -> InsnFunctionStepResult {
        turso_debug_assert!(
            self.io_completions.is_none(),
            "an instruction reported IO while a completion was already parked"
        );
        self.io_completions = Some(io);
        InsnFunctionStepResult::IO
    }

    /// The instruction result of a state machine step: `Done` when it
    /// finished, `IO` with the completion parked when it waits.
    pub(crate) fn done_or_suspend<T>(&mut self, result: IOResultOr<T>) -> execute::InsnResult {
        match result {
            Ok(IOResult::Done(_)) => Ok(InsnFunctionStepResult::Done),
            Ok(IOResult::IO(io)) => Ok(self.suspend_on_io(io)),
            Err(err) => Err(err),
        }
    }

    /// The completion the instruction that just returned `IO` parked.
    pub(crate) fn take_suspended_io(&mut self) -> IOCompletions {
        self.io_completions
            .take()
            .expect("an instruction that reports IO leaves its completion in the state")
    }

    /// Runs `f` on the metrics of this statement including its active and
    /// cached subprograms, without copying them when there is no subprogram.
    pub(crate) fn with_metrics<R>(&self, f: impl FnOnce(&StatementMetrics) -> R) -> R {
        let has_subprograms = matches!(
            self.active_op_state.program_ref(),
            Some(OpProgramState::Running(_))
        ) || !self.subprogram_stmt_cache.is_empty();
        if has_subprograms {
            f(&self.metrics())
        } else {
            f(&self.metrics)
        }
    }

    pub(crate) fn metrics(&self) -> StatementMetrics {
        let mut metrics = self.metrics.clone();
        if let Some(OpProgramState::Running(running)) = self.active_op_state.program_ref() {
            for program in running {
                metrics.merge(&program.statement.metrics());
            }
        }
        for statement in self.subprogram_stmt_cache.values() {
            metrics.merge(&statement.metrics());
        }
        metrics
    }

    pub(crate) fn reset_metrics(&mut self) {
        self.metrics.reset();
        self.check_countdown = 1;
        self.last_checked_vm_steps = 0;
        if let Some(OpProgramState::Running(running)) = self.active_op_state.program_mut() {
            for program in running {
                program.statement.reset_metrics();
            }
        }
        for statement in self.subprogram_stmt_cache.values_mut() {
            statement.reset_metrics();
        }
    }

    /// Accounts for `steps` virtual machine instructions replaced by a batched
    /// fast path (such as a copy-and-patch JIT batch). Preserves the invariant
    /// `check_countdown >= 1` (`1` triggers `periodic_checks` on the very next
    /// dispatcher iteration).
    #[inline]
    pub(crate) fn charge_batched_vm_steps(&mut self, steps: u64) {
        self.metrics.vm_steps = self.metrics.vm_steps.wrapping_add(steps);
        self.metrics.insn_executed = self.metrics.insn_executed.wrapping_add(steps);
        self.check_countdown = self.check_countdown.saturating_sub(steps).max(1);
    }

    /// Consumes `steps` from `check_countdown` without advancing `vm_steps`, so
    /// streaming pre-charged buffered rows checks interrupts and query deadlines
    /// at the same cadence as the plain VDBE loop.
    #[inline]
    pub(crate) fn consume_check_countdown(&mut self, steps: u64) {
        self.check_countdown = self.check_countdown.saturating_sub(steps).max(1);
    }

    /// Remaining probe budget before the VDBE dispatch loop runs `periodic_checks`
    /// (derived from `MAX_CHECK_INTERVAL` / `progress_ops`, zero picked constants).
    #[inline]
    pub(crate) const fn remaining_check_budget(&self) -> u64 {
        self.check_countdown
    }

    pub(crate) fn reset_stmt_status(&mut self, counter: crate::statement::StatementStatusCounter) {
        match counter {
            crate::statement::StatementStatusCounter::FullscanStep => {
                self.metrics.fullscan_steps = 0
            }
            crate::statement::StatementStatusCounter::Sort => self.metrics.sort_operations = 0,
            crate::statement::StatementStatusCounter::VmStep => self.metrics.insn_executed = 0,
            crate::statement::StatementStatusCounter::Reprepare => self.metrics.reprepares = 0,
            crate::statement::StatementStatusCounter::RowsRead => self.metrics.rows_read = 0,
            crate::statement::StatementStatusCounter::RowsWritten => self.metrics.rows_written = 0,
        }
        if let Some(OpProgramState::Running(running)) = self.active_op_state.program_mut() {
            for program in running {
                program.statement.reset_stmt_status(counter);
            }
        }
        for statement in self.subprogram_stmt_cache.values_mut() {
            statement.reset_stmt_status(counter);
        }
    }

    pub fn get_cursor(&mut self, cursor_id: CursorID) -> &mut Cursor {
        self.cursors
            .get_mut(cursor_id)
            .unwrap_or_else(|| panic!("cursor id {cursor_id} out of bounds"))
            .as_mut()
            .unwrap_or_else(|| panic!("cursor id {cursor_id} is None"))
    }

    /// Close all virtual table cursors owned by this program.
    ///
    /// A virtual table cursor can own a nested helper statement on the same
    /// connection (e.g. `PragmaVirtualTableCursor` runs `PRAGMA ...` via
    /// `Connection::prepare_internal`), and that helper holds the
    /// connection's nested-statement guard until it is dropped. Both
    /// `commit_txn` and `abort` consult `Connection::is_nested_stmt()` to
    /// decide whether the current statement owns top-level transaction
    /// finalization, so the helpers must be dropped first — otherwise a root
    /// statement that scanned a pragma virtual table misclassifies itself as
    /// nested, skips ending its implicit read transaction, and subsequent
    /// writes on the connection never auto-commit (issue #7466).
    pub(crate) fn close_virtual_table_cursors(&mut self) {
        for slot in self.cursors.iter_mut() {
            if matches!(slot, Some(Cursor::Virtual(_))) {
                *slot = None;
            }
        }
    }

    /// Begin a statement subtransaction.
    ///
    /// Creates a savepoint on the main DB's MvStore (or pager for WAL mode),
    /// and snapshots FK violation counters for potential statement rollback.
    /// Attached DB savepoints are opened per-DB in `op_transaction_inner`
    /// when each DB's Transaction opcode is executed.
    ///
    /// Pager/MVCC savepoints are only opened for write statements inside an
    /// explicit transaction. In autocommit mode, a statement abort is a
    /// transaction abort, so savepoints are unnecessary.
    pub fn begin_statement(
        &mut self,
        connection: &Connection,
        pager: &Arc<Pager>,
        write: bool,
    ) -> IOResultOr<()> {
        let in_explicit_txn = !connection.auto_commit.load(Ordering::SeqCst);
        if write && in_explicit_txn {
            if connection.versioned.is_some() {
                connection.each_versioned(|switch| switch.begin_statement())?;
                self.versioned_statement = true;
            }
            // Check if MVCC is active - if so, use MVCC savepoints instead of pager savepoints
            if let Some(mv_store) = connection.mv_store().as_ref() {
                if let Some(tx_id) = connection.get_mv_tx_id() {
                    mv_store.begin_savepoint(tx_id);
                }
            } else if !connection.statement_journals() {
                // Amphora: no journal; end_statement poisons the transaction if this statement
                // has to be undone.
                self.skipped_subjournal = true;
            } else {
                // Non-MVCC mode: use pager savepoints
                let db_size = return_if_io!(pager.with_header(|header| header.database_size.get()));
                pager.open_subjournal()?;
                pager.try_use_subjournal()?;
                let result = pager.open_savepoint(db_size);
                if result.is_err() {
                    pager.stop_use_subjournal();
                }
                result?;
                self.uses_subjournal = true;
            }
        }

        self.has_stmt_transaction = true;

        // Store the deferred foreign key violations counter at the start of the statement.
        // This is used to ensure that if an interactive transaction had deferred FK violations and a statement subtransaction rolls back,
        // the deferred FK violations are not lost.
        self.fk_deferred_violations_when_stmt_started.store(
            connection.fk_deferred_violations.load(Ordering::Acquire),
            Ordering::SeqCst,
        );
        // Reset the immediate foreign key violations counter to 0. If this is nonzero when the statement completes, the statement subtransaction will roll back.
        self.fk_immediate_violations_during_stmt
            .store(0, Ordering::Release);
        Ok(IOResult::Done(()))
    }

    /// End a statement subtransaction.
    ///
    /// Mirrors SQLite's vdbeCloseStatement (vdbeaux.c:3203-3248). Pager/MVCC
    /// savepoint management and FK violation counter restoration are independent
    /// concerns: pager savepoints may be skipped (e.g. autocommit optimization)
    /// while FK bookkeeping still needs cleanup.
    pub fn end_statement(
        &mut self,
        connection: &Connection,
        pager: &Arc<Pager>,
        end_statement: EndStatement,
    ) -> Result<()> {
        if self.is_active_write {
            let previous = connection.n_active_writes.fetch_sub(1, Ordering::SeqCst);
            turso_assert!(
                previous == 1,
                "ending a writer with {previous} active writer(s)"
            );
            self.is_active_write = false;
        }
        // If begin_statement was never called, no savepoint/FK cleanup needed.
        if !self.has_stmt_transaction {
            return Ok(());
        }
        self.has_stmt_transaction = false;

        // Drain attached pagers upfront so we can clean them up regardless of path.
        let attached_pagers: Vec<Arc<Pager>> = std::mem::take(&mut self.attached_savepoint_pagers);
        if std::mem::take(&mut self.versioned_statement) {
            let rollback = matches!(end_statement, EndStatement::RollbackSavepoint);
            connection.each_versioned(|switch| switch.end_statement(rollback))?;
        }
        let result = match end_statement {
            EndStatement::ReleaseSavepoint => {
                if let Some(mv_store) = connection.mv_store().as_ref() {
                    if let Some(tx_id) = connection.get_mv_tx_id() {
                        mv_store.release_savepoint(tx_id);
                    }
                    connection.for_each_attached_mv_tx(|db_id, tx_id| {
                        if let Some(attached_mv) = connection.mv_store_for_db(db_id) {
                            attached_mv.release_savepoint(tx_id);
                        }
                    });
                    for p in &attached_pagers {
                        p.release_savepoint()?;
                    }
                    Ok(())
                } else if self.uses_subjournal || !attached_pagers.is_empty() {
                    if self.uses_subjournal {
                        pager.release_savepoint()?;
                    }
                    for p in &attached_pagers {
                        p.release_savepoint()?;
                    }
                    Ok(())
                } else {
                    Ok(())
                }
            }
            EndStatement::RollbackSavepoint => {
                // Amphora (G5 step 4): a skipping summary that took the undone writes is stale.
                connection.db.skipping.rolled_back(connection.skipping_id());
                // Amphora: a statement kept no journal to undo it by: only rolling back the whole
                // transaction undoes it, so COMMIT must not go through.
                if self.skipped_subjournal {
                    connection.mark_tx_poisoned();
                }
                // Rollback pager/MVCC savepoint if one was opened.
                let pager_err = if let Some(mv_store) = connection.mv_store().as_ref() {
                    let mut err = None;
                    if let Some(tx_id) = connection.get_mv_tx_id() {
                        if let Err(e) = mv_store.rollback_first_savepoint(tx_id) {
                            err = Some(e);
                        }
                    }
                    connection.for_each_attached_mv_tx(|db_id, tx_id| {
                        if let Some(attached_mv) = connection.mv_store_for_db(db_id) {
                            if let Err(e) = attached_mv.rollback_first_savepoint(tx_id) {
                                if err.is_none() {
                                    err = Some(e);
                                }
                            }
                        }
                    });
                    for p in &attached_pagers {
                        if let Err(e) = p.rollback_to_newest_savepoint() {
                            if err.is_none() {
                                err = Some(e);
                            }
                        }
                    }
                    err
                } else if self.uses_subjournal {
                    match pager.rollback_to_newest_savepoint() {
                        Ok(_) => {
                            let mut err = None;
                            for p in &attached_pagers {
                                if let Err(e) = p.rollback_to_newest_savepoint() {
                                    err = Some(e);
                                    break;
                                }
                            }
                            err
                        }
                        Err(e) => Some(e),
                    }
                } else if !attached_pagers.is_empty() {
                    let mut err = None;
                    for p in &attached_pagers {
                        if let Err(e) = p.rollback_to_newest_savepoint() {
                            err = Some(e);
                        }
                    }
                    err
                } else {
                    None
                };

                // Always restore FK violation counters on statement rollback,
                // regardless of whether a pager savepoint was opened.
                // Mirrors SQLite's vdbeCloseStatement (vdbeaux.c:3243-3246).
                connection.fk_deferred_violations.store(
                    self.fk_deferred_violations_when_stmt_started
                        .load(Ordering::Acquire),
                    Ordering::SeqCst,
                );

                match pager_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                }
            }
        };
        if self.uses_subjournal {
            pager.stop_use_subjournal();
            self.uses_subjournal = false;
        }
        self.skipped_subjournal = false;
        for p in &attached_pagers {
            p.stop_use_subjournal();
        }
        result
    }

    /// Gets or creates a bloom filter for the given cursor ID.
    pub fn get_or_create_bloom_filter(&mut self, cursor_id: usize) -> &mut BloomFilter {
        self.bloom_filters.get_or_default(cursor_id)
    }

    /// Amphora (PL.5): gets or creates the cursor's bloom filter, sized when its build ends
    /// where `sizing` is given, of the default fixed size where not.
    pub fn get_or_create_bloom_filter_for(
        &mut self,
        cursor_id: usize,
        sizing: Option<crate::vdbe::bloom_filter::FilterSizing>,
    ) -> &mut BloomFilter {
        self.bloom_filters.get_or_insert_with(cursor_id, || {
            sizing.map_or_else(BloomFilter::new, BloomFilter::sized)
        })
    }

    /// Gets or creates a bloom filter with a specific capacity for the given cursor ID.
    pub fn get_or_create_bloom_filter_with_capacity(
        &mut self,
        cursor_id: usize,
        expected_items: u32,
        false_positive_rate: f32,
    ) -> &mut BloomFilter {
        self.bloom_filters.get_or_insert_with(cursor_id, || {
            BloomFilter::with_capacity(expected_items, false_positive_rate)
        })
    }

    /// Gets an existing bloom filter for the given cursor ID.
    pub fn get_bloom_filter(&self, cursor_id: usize) -> Option<&BloomFilter> {
        self.bloom_filters.get(&cursor_id)
    }

    /// Gets a mutable reference to an existing bloom filter for the given cursor ID.
    pub fn get_bloom_filter_mut(&mut self, cursor_id: usize) -> Option<&mut BloomFilter> {
        self.bloom_filters.get_mut(&cursor_id)
    }

    /// Removes and drops the bloom filter for the given cursor ID.
    pub fn remove_bloom_filter(&mut self, cursor_id: usize) {
        self.bloom_filters.remove(&cursor_id);
    }

    /// Checks if a bloom filter exists for the given cursor ID.
    pub fn has_bloom_filter(&self, cursor_id: usize) -> bool {
        self.bloom_filters.contains_key(&cursor_id)
    }

    pub fn get_fk_immediate_violations_during_stmt(&self) -> isize {
        self.fk_immediate_violations_during_stmt
            .load(Ordering::Acquire)
    }

    /// A statement counts its immediate violations across the programs it runs: each takes the
    /// count up where its caller left it and hands it back.
    pub fn set_fk_immediate_violations_during_stmt(&self, violations: isize) {
        self.fk_immediate_violations_during_stmt
            .store(violations, Ordering::Release);
    }

    pub fn increment_fk_immediate_violations_during_stmt(&self, v: isize) {
        self.fk_immediate_violations_during_stmt
            .fetch_add(v, Ordering::AcqRel);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Action to take at the end of a statement subtransaction.
pub enum EndStatement {
    /// Release (commit) the savepoint -- effectively removing the savepoint as it is no longer needed for undo purposes.
    ReleaseSavepoint,
    /// Rollback (abort) to the newest savepoint: read pages from the subjournal and restore them to the page cache.
    /// This is used to undo the changes made by the statement.
    RollbackSavepoint,
}

impl Register {
    #[inline]
    pub fn get_value(&self) -> &Value {
        match self {
            Register::Value(v) => v,
            _ => self.get_value_of_other(),
        }
    }

    /// The value of a register that holds no plain value: a record reads as
    /// its blob, anything else is a bug. Kept out of line so that
    /// `get_value` inlines as a tag check.
    #[cold]
    #[inline(never)]
    fn get_value_of_other(&self) -> &Value {
        match self {
            Register::Record(r) => {
                turso_assert!(!r.is_invalidated());
                r.as_blob_value()
            }
            _ => panic!("register holds unexpected value: {self:?}"),
        }
    }
}

#[macro_export]
macro_rules! must_be_btree_cursor {
    ($cursor_id:expr, $cursor_ref:expr, $state:expr, $insn_name:expr) => {{
        let (_, cursor_type) = $cursor_ref.get($cursor_id).unwrap();
        if matches!(
            cursor_type,
            CursorType::BTreeTable(_)
                | CursorType::BTreeIndex(_)
                | CursorType::MaterializedView(_, _)
        ) {
            $crate::get_cursor!($state, $cursor_id)
        } else {
            panic!("{} on unexpected cursor", $insn_name)
        }
    }};
}

/// Macro is necessary to help the borrow checker see we are only accessing state.cursor field
/// and nothing else
#[macro_export]
macro_rules! get_cursor {
    ($state:expr, $cursor_id:expr) => {
        $state
            .cursors
            .get_mut($cursor_id)
            .unwrap_or_else(|| panic!("cursor id {} out of bounds", $cursor_id))
            .as_mut()
            .unwrap_or_else(|| panic!("cursor id {} is None", $cursor_id))
    };
}

/// Tracks the state of explain mode execution, including which subprograms need to be processed.
#[derive(Default)]
pub struct ExplainState {
    /// Subprograms queued for explain output, processed after the parent program finishes.
    pending: std::collections::VecDeque<Arc<PreparedProgram>>,
    /// Prepared subprograms that have already been queued for explain output.
    ///
    /// Recursive foreign-key action programs can contain a `Program` instruction
    /// that calls the same prepared program again. Without this set, EXPLAIN
    /// keeps printing the same subprogram forever.
    queued_subprograms: std::collections::HashSet<usize>,
    /// The subprogram currently being explained, if any.
    current: Option<Arc<PreparedProgram>>,
}

impl ExplainState {
    /// Queue a subprogram for EXPLAIN output if this statement has not queued it before.
    fn queue_subprogram_once(&mut self, subprogram: Arc<PreparedProgram>) {
        let subprogram_id = Arc::as_ptr(&subprogram) as usize;
        if self.queued_subprograms.insert(subprogram_id) {
            self.pending.push_back(subprogram);
        }
    }

    fn clear(&mut self) {
        // optimization to skip the drop glue
        if self.pending.is_empty() && self.queued_subprograms.is_empty() && self.current.is_none() {
            return;
        }
        *self = Self::default();
    }
}

/// Precomputed leading Bloom probe specification attached to a [`ColumnarWalkPlan`].
#[derive(Debug, Clone)]
pub(crate) struct ColumnarBloomProbe {
    pub cols: Vec<usize>,
    pub affinities: Vec<affinity::Affinity>,
    pub bloom_cursor_id: CursorID,
    pub from_star_probes: bool,
}

/// Precomputed metadata for a read-only full-table `Rewind` loop eligible for
/// [`crate::storage::versioned::columns_sql::ColumnarCursorWalk`], validated once at program build
/// time against an exhaustive opcode allowlist.
#[derive(Debug, Clone)]
pub(crate) struct ColumnarWalkPlan {
    pub rewind_pc: u32,
    pub cursor_id: CursorID,
    pub root_page: i64,
    pub is_declared_columnar: bool,
    pub rowid_alias: Option<usize>,
    pub reals: Vec<usize>,
    pub wanted_cols: Vec<usize>,
    /// Groups of `StarProbes` bloom cursor IDs to seal together on loop entry.
    pub star_seal_groups: Vec<Vec<CursorID>>,
    /// Standalone `Filter` bloom cursor IDs to seal on loop entry.
    pub filter_seal_cursors: Vec<CursorID>,
    pub bloom_probes: Vec<ColumnarBloomProbe>,
}

impl ColumnarWalkPlan {
    fn heap_bytes(&self) -> usize {
        let probes = self.bloom_probes.iter().fold(0usize, |acc, p| {
            acc.saturating_add(array_bytes::<usize>(p.cols.capacity()))
                .saturating_add(array_bytes::<affinity::Affinity>(p.affinities.capacity()))
        });
        let seals = self.star_seal_groups.iter().fold(0usize, |acc, g| {
            acc.saturating_add(array_bytes::<CursorID>(g.capacity()))
        });
        [
            array_bytes::<usize>(self.reals.capacity()),
            array_bytes::<usize>(self.wanted_cols.capacity()),
            array_bytes::<Vec<CursorID>>(self.star_seal_groups.capacity()),
            seals,
            array_bytes::<CursorID>(self.filter_seal_cursors.capacity()),
            array_bytes::<ColumnarBloomProbe>(self.bloom_probes.capacity()),
            probes,
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

#[derive(Debug, Clone)]
pub struct PreparedProgram {
    pub max_registers: usize,
    /// Amphora (docs/design/executor.md, decision 8; QT.5): the hash and group tables the
    /// program builds, each held to an equal share of the statement's memory budget.
    pub memory_tables: usize,
    // we store original indices because we don't want to create new vec from
    // ProgramBuilder
    pub insns: Vec<(Insn, usize)>,
    pub cursor_ref: Vec<(Option<CursorKey>, CursorType)>,
    pub explain: ExplainInfo,
    pub parameters: crate::parameters::Parameters,
    pub change_cnt_on: bool,
    /// Flag that detect if the sqlite statement will directly manipulate the database file.\
    /// mirrors: <https://sqlite.org/c3ref/stmt_readonly.html>.
    pub readonly: bool,
    pub result_columns: Vec<ResultSetColumn>,
    pub table_references: TableReferences,
    /// The top-level statement's estimated rows (`ProgramBuilder::output_rows`).
    pub output_rows: Option<f64>,
    /// Amphora (PL.12): the top-level SELECT's estimated cost (`ProgramBuilder::plan_cost`).
    pub plan_cost: Option<f64>,
    /// Amphora (PL.12): its plan could differ with its parameters' values
    /// (`ProgramBuilder::reads_parameter_values`).
    pub reads_parameter_values: bool,
    /// Amphora (PL.9): the tables whose row counts the plan read, so a run can tell they moved.
    pub planned_tables: Vec<crate::row_changes::PlannedTable>,
    /// Amphora (PL.8, lane pl8-16): the join orders the plan chose, which the statement hands to
    /// its next plan when it plans again (`Statement::reprepare`, `join::JoinOrders`).
    pub(crate) join_orders: Option<crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>>,
    /// Amphora (PL.8, lane pl8-17): the plan is a fast one the greedy search ordered, its exact
    /// search handed off (`background_search.rs`).
    pub(crate) fast_planned: bool,
    /// Amphora (PL.13, lane replan-5): the filter shares the plan read, so a run can tell a build
    /// stored another.
    pub planned_filters: Vec<crate::filter_shares::PlannedFilter>,
    /// Amphora (PL.13, lane replan-6): the subquery rows the plan read, so a run can tell a fill
    /// stored another count.
    pub planned_subqueries: Vec<crate::subquery_rows::PlannedSubquery>,
    /// Amphora (PL.9): the table an INSERT or DELETE folds its change count into.
    pub write_target: Option<crate::row_changes::WriteTarget>,
    pub sql: String,
    /// Direct typed PostgreSQL AST attached to bridged programs for zero-parse reprepare,
    /// `choose_plan`, and adaptive `BackgroundSearch` with deterministic drop cleanup and
    /// `Use::Sessions` budget accounting.
    pub(crate) bridged_ast: Option<Arc<crate::translate::pg_bridge::BridgedAst>>,
    /// The statement is ANALYZE, so its completion refreshes the in-memory
    /// planner statistics. Decided once here instead of by scanning the SQL
    /// text on every completion.
    pub refreshes_analyze_stats: bool,
    /// Whether the statement needs to be wrapped in a statement subtransaction
    /// when run as part of an interactive (non-autocommit) transaction.
    /// See `crate::vdbe::builder::ProgramBuilder::is_multi_write` and [crate::vdbe::builder::ProgramBuilder::may_abort] for more details.
    pub needs_stmt_subtransactions: Arc<AtomicBool>,
    /// If this Program is a trigger subprogram, a ref to the trigger is stored here.
    pub trigger: Option<Arc<Trigger>>,
    /// Whether this program is a subprogram (trigger or FK action) that runs within a parent statement.
    pub is_subprogram: bool,
    pub prepare_context: PrepareContext,
    /// Set of attached database indices that need write transactions.
    pub write_databases: BitSet,
    /// Set of attached database indices that need read transactions.
    pub read_databases: BitSet,
    /// Amphora: the program's row counters, by slot (`row_counts.rs`); empty unless the
    /// connection asked for them when it prepared the program.
    pub row_count_sites: Vec<row_counts::RowCountSite>,
    /// Amphora (query speed step 7, QT.7): the scanned table cursors whose leaves are decoded
    /// into column batches, when the connection's switch was on as the program was built.
    pub leaf_batch_plan: Option<Arc<leaf_batch::BatchPlan>>,
    /// Direct compiled plan for clean single-table `MAIN_DB_ID` `SeekRowid` point-lookup `SELECT`s.
    pub(crate) rowid_point_lookup: Option<rowid_point_lookup::RowidPointLookupPlan>,
    /// Amphora (G5 step 4, T-G5.4.3): the scan cursors that may skip rows by a summary, with
    /// their filters' integer bounds (`skipping/scan.rs`).
    pub skip_hints: Vec<crate::skipping::SkipHint>,
    /// Amphora (G7 step 2, `AC-NS.2.1`): the program writes the pager's database header (a
    /// schema or user cookie, the journal mode, a vacuum). On the versioned storage the rows are
    /// the storage's, so only such a program takes the pager's write lock: other writers run
    /// beside each other and conflict only on the rows they touch (engine.md, decision 13).
    pub writes_pager_header: bool,
    /// Amphora: whether the program directly inspects pager/virtual-table state (cookies, page
    /// counts, integrity check, checkpoint, vacuum, vtables) and therefore requires an active pager
    /// read transaction even when all user tables live on versioned storage.
    pub reads_pager_directly: bool,
    /// Whether the program executes incremental blob I/O (`BlobLen`/`BlobRead`/`BlobWrite`),
    /// requiring a tracked versioned transaction (`ActiveTx::Txn`) so `VersionedCursor::blob_row`
    /// observes when another statement ends the handle's transaction.
    pub uses_blob_io: bool,
    /// Precomputed eligible read-only full-table `Rewind` loops for streaming columnar cursor
    /// walks (`W4-B6a`), avoiding per-`Rewind` bytecode scans and `HashMap` allocations.
    pub(crate) columnar_walk_plans: Vec<ColumnarWalkPlan>,
}

/// Whether `insns` write the pager's database header (`PreparedProgram::writes_pager_header`).
/// Cookies (`SetCookie`) live in versioned `HeaderMetadata` (`§1.2`) and never acquire a pager
/// write lock on versioned storage.
pub(crate) fn writes_pager_header(insns: &[(Insn, usize)]) -> bool {
    insns.iter().any(|(insn, _)| {
        matches!(
            insn,
            Insn::JournalMode {
                new_mode: Some(_),
                ..
            } | Insn::Vacuum { .. }
        )
    })
}

/// Whether `insns` directly touch pager/vtable state outside versioned row/index trees.
/// Cookie instructions (`ReadCookie`/`SetCookie`) route directly to versioned `HeaderMetadata`.
pub(crate) fn reads_pager_directly(insns: &[(Insn, usize)]) -> bool {
    insns.iter().any(|(insn, _)| {
        matches!(
            insn,
            Insn::PageCount { .. }
                | Insn::MaxPgcnt { .. }
                | Insn::IntegrityCk { .. }
                | Insn::JournalMode {
                    new_mode: Some(_),
                    ..
                }
                | Insn::Vacuum { .. }
                | Insn::VacuumInto { .. }
                | Insn::Checkpoint { .. }
                | Insn::VOpen { .. }
                | Insn::VFilter { .. }
        )
    })
}

/// Resolves a VDBE [`BranchOffset`] to its concrete non-negative instruction index (`None` if
/// unresolved or negative).
#[inline]
fn resolved_branch_pc(offset: BranchOffset) -> Option<usize> {
    match offset {
        BranchOffset::Offset(v) => usize::try_from(v).ok(),
        BranchOffset::Label(_) | BranchOffset::Placeholder => None,
    }
}

/// Whether `insns` qualify for [`Opening::AutocommitUnsealed`]: either (a) a blind insert whose
/// only read of an existing row is at most one `NotExists` probe of the key written, or (b) a
/// strictly forward-only (zero-loop), single-cursor rowid-table read-modify-write (`UPDATE` or
/// `DELETE`) that probes at most one key via `SeekRowid` / `NotExists` on that cursor and touches
/// no secondary indexes, triggers, FKs, subqueries, or functions.
///
/// Any unrecognized opcode or backward branch in the body fails closed (`false`), costing at most
/// one epoch seal at begin.
pub(crate) fn writes_unsealed_single_key(insns: &[(Insn, usize)]) -> bool {
    let is_blind_insert = {
        let mut probed = false;
        insns.iter().all(|(insn, _)| match insn {
            Insn::NotExists { .. } => !std::mem::replace(&mut probed, true),
            Insn::Init { .. }
            | Insn::Transaction { .. }
            | Insn::Goto { .. }
            | Insn::Halt { .. }
            | Insn::HaltIfNull { .. }
            | Insn::Noop
            | Insn::Integer { .. }
            | Insn::Int64 { .. }
            | Insn::Real { .. }
            | Insn::String8 { .. }
            | Insn::Blob { .. }
            | Insn::Null { .. }
            | Insn::Variable { .. }
            | Insn::Copy { .. }
            | Insn::Affinity { .. }
            | Insn::TypeCheck { .. }
            | Insn::MustBeInt { .. }
            | Insn::SoftNull { .. }
            | Insn::RealAffinity { .. }
            | Insn::Cast { .. }
            | Insn::NotNull { .. }
            | Insn::IsNull { .. }
            | Insn::MakeRecord { .. }
            | Insn::OpenWrite { .. }
            | Insn::NewRowid { .. }
            | Insn::Insert { .. }
            | Insn::IdxInsert { .. }
            | Insn::Close { .. } => true,
            _ => false,
        })
    };
    if is_blind_insert {
        return true;
    }

    // Single-cursor, zero-loop rowid-table RMW (`UPDATE` / `DELETE`):
    // - `pc == 0` must be `Init { target_pc: init_pc }` with `1 < init_pc < insns.len()`.
    // - Prologue `init_pc..` may only contain `Transaction`, constants/variables, `Noop`, `Halt`,
    //   and one `Goto { target_pc: 1 }` entering the body.
    // - Body `1..init_pc` must be strictly forward-branching (`target > pc`) so every instruction
    //   executes at most once, open strictly one main-DB write cursor (`db == 0`), perform
    //   strictly one `SeekRowid` or `NotExists` on that cursor, perform either `Insert` (without
    //   `UPDATE_ROWID_CHANGE` / `EPHEMERAL_TABLE_INSERT`) OR `Delete` (never both) on that cursor,
    //   and execute only pure scalar / comparison / column-read / halt opcodes.
    let Some((Insn::Init { target_pc }, _)) = insns.first() else {
        return false;
    };
    let Some(init_pc) = resolved_branch_pc(*target_pc) else {
        return false;
    };
    if init_pc <= 1 || init_pc >= insns.len() {
        return false;
    }

    let mut prologue_goto_seen = false;
    for (insn, _) in insns.get(init_pc..).unwrap_or(&[]) {
        match insn {
            Insn::Transaction { .. }
            | Insn::Noop
            | Insn::Halt { .. }
            | Insn::Integer { .. }
            | Insn::Int64 { .. }
            | Insn::Real { .. }
            | Insn::String8 { .. }
            | Insn::Blob { .. }
            | Insn::Null { .. }
            | Insn::Variable { .. } => {}
            Insn::Goto { target_pc }
                if !prologue_goto_seen && resolved_branch_pc(*target_pc) == Some(1) =>
            {
                prologue_goto_seen = true;
            }
            _ => return false,
        }
    }
    if !prologue_goto_seen {
        return false;
    }

    let mut target_cursor: Option<CursorID> = None;
    let mut probed = false;
    let mut has_insert = false;
    let mut has_delete = false;
    let body = insns.get(1..init_pc).unwrap_or(&[]);
    if !matches!(body.last(), Some((Insn::Halt { .. }, _))) {
        return false;
    }
    for (offset, (insn, _)) in body.iter().enumerate() {
        let pc = offset.saturating_add(1);
        let forward = |off: BranchOffset| -> bool {
            resolved_branch_pc(off).is_some_and(|dst| {
                dst > pc
                    && (dst < init_pc
                        || dst == insns.len()
                        || matches!(insns.get(dst), Some((Insn::Halt { .. }, _))))
            })
        };
        match insn {
            Insn::OpenWrite { cursor_id, db, .. } => {
                if *db != 0 || target_cursor.is_some() {
                    return false;
                }
                target_cursor = Some(*cursor_id);
            }
            Insn::SeekRowid {
                cursor_id,
                target_pc,
                ..
            } => {
                if probed || target_cursor != Some(*cursor_id) || !forward(*target_pc) {
                    return false;
                }
                probed = true;
            }
            Insn::NotExists {
                cursor, target_pc, ..
            } => {
                if probed || target_cursor != Some(*cursor) || !forward(*target_pc) {
                    return false;
                }
                probed = true;
            }
            Insn::Column { cursor_id, .. }
            | Insn::ColumnRange { cursor_id, .. }
            | Insn::RowId { cursor_id, .. }
            | Insn::Close { cursor_id } => {
                if target_cursor != Some(*cursor_id) {
                    return false;
                }
            }
            Insn::Insert { cursor, flag, .. } => {
                if target_cursor != Some(*cursor)
                    || has_insert
                    || has_delete
                    || flag.has(insn::InsertFlags::UPDATE_ROWID_CHANGE)
                    || flag.has(insn::InsertFlags::EPHEMERAL_TABLE_INSERT)
                {
                    return false;
                }
                has_insert = true;
            }
            Insn::Delete {
                cursor_id,
                is_part_of_update,
                ..
            } => {
                if target_cursor != Some(*cursor_id)
                    || has_insert
                    || has_delete
                    || *is_part_of_update
                {
                    return false;
                }
                has_delete = true;
            }
            Insn::Goto { target_pc }
            | Insn::Eq { target_pc, .. }
            | Insn::Ne { target_pc, .. }
            | Insn::Lt { target_pc, .. }
            | Insn::Le { target_pc, .. }
            | Insn::Gt { target_pc, .. }
            | Insn::Ge { target_pc, .. }
            | Insn::If { target_pc, .. }
            | Insn::IfNot { target_pc, .. }
            | Insn::IfPos { target_pc, .. }
            | Insn::IfNeg { target_pc, .. }
            | Insn::IsNull { target_pc, .. }
            | Insn::NotNull { target_pc, .. } => {
                if !forward(*target_pc) {
                    return false;
                }
            }
            Insn::MustBeInt { target_pc, .. } => {
                if let Some(dst) = *target_pc {
                    if !forward(dst) {
                        return false;
                    }
                }
            }
            Insn::Halt { .. }
            | Insn::HaltIfNull { .. }
            | Insn::Noop
            | Insn::Integer { .. }
            | Insn::Int64 { .. }
            | Insn::Real { .. }
            | Insn::String8 { .. }
            | Insn::Blob { .. }
            | Insn::Null { .. }
            | Insn::Variable { .. }
            | Insn::Copy { .. }
            | Insn::Move { .. }
            | Insn::Affinity { .. }
            | Insn::TypeCheck { .. }
            | Insn::SoftNull { .. }
            | Insn::RealAffinity { .. }
            | Insn::Cast { .. }
            | Insn::Add { .. }
            | Insn::Subtract { .. }
            | Insn::Multiply { .. }
            | Insn::Divide { .. }
            | Insn::Remainder { .. }
            | Insn::BitAnd { .. }
            | Insn::BitOr { .. }
            | Insn::BitNot { .. }
            | Insn::ShiftLeft { .. }
            | Insn::ShiftRight { .. }
            | Insn::AddImm { .. }
            | Insn::Concat { .. }
            | Insn::And { .. }
            | Insn::Or { .. }
            | Insn::Not { .. }
            | Insn::IsTrue { .. }
            | Insn::ZeroOrNull { .. }
            | Insn::MakeRecord { .. } => {}
            _ => return false,
        }
    }
    target_cursor.is_some() && probed && (has_insert ^ has_delete)
}

#[derive(Clone)]
pub struct Program {
    pub(crate) prepared: Arc<PreparedProgram>,
    pub connection: Arc<Connection>,
    /// [`writes_unsealed_single_key`] of the program's instructions, decided once as it is bound.
    writes_unsealed_single_key: bool,
    /// Unified planner-IR direct OLTP plan (`docs/design/engine.md §16.8`).
    pub(crate) direct_plan: Option<Box<crate::translate::direct::DirectPlan>>,
}

/// Captures connection settings at statement preparation time for cache invalidation.
///
/// This struct is used to detect when a cached prepared statement needs to be recompiled
/// because relevant connection settings have changed. When `matches_connection()` returns
/// false, the statement will be automatically reprepared before execution.
///
/// # Adding New Fields
///
/// If you add a new setting to `Connection` that affects statement compilation or execution,
/// When adding a new connection setting that affects query compilation, you MUST call
/// `bump_prepare_context_generation()` in its setter so that prepared statements know
/// they need to be reprepared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareContext {
    /// Identity check: the prepared statement must belong to the same database.
    database_ptr: usize,
    /// Generation counter snapshot taken at prepare time. Compared against the
    /// connection's current generation to detect setting changes (pragmas,
    /// attach/detach, extension registration, etc.) without rebuilding the full
    /// context on every step.
    generation: u64,
}

impl PrepareContext {
    pub fn from_connection(connection: &Connection) -> Self {
        Self {
            database_ptr: connection.database_ptr(),
            generation: connection.prepare_context_generation(),
        }
    }

    #[inline]
    pub fn matches_connection(&self, connection: &Connection) -> bool {
        self.database_ptr == connection.database_ptr()
            && self.generation == connection.prepare_context_generation()
    }
}

impl PreparedProgram {
    pub fn bind(self: Arc<Self>, connection: Arc<Connection>) -> Program {
        Program::from_prepared(self, connection)
    }

    pub fn is_compatible_with(&self, connection: &Connection) -> bool {
        self.prepare_context.matches_connection(connection)
    }

    #[inline]
    pub const fn is_readonly(&self) -> bool {
        self.readonly
    }

    /// Whether any rowid table cursor in this compiled program targets a tree that currently has
    /// active or quiesced escrow entries requiring per-row escrow overlays.
    #[inline]
    pub(crate) fn touches_escrowed_tree(
        &self,
        switch: &crate::storage::versioned::switch::Switch,
    ) -> bool {
        if !switch.has_active_escrow() {
            return false;
        }
        self.cursor_ref.iter().any(|(_, cursor_type)| {
            let CursorType::BTreeTable(table) = cursor_type else {
                return false;
            };
            if !table.has_rowid || table.root_page <= 0 {
                return false;
            }
            u64::try_from(table.root_page).is_ok_and(|tree| switch.tree_has_escrow(tree))
        })
    }

    /// The bytes this compiled program holds on the heap: itself, its instruction array and the
    /// literal text and blob constants its instructions load, its cursor, result-column and plan
    /// lists, and its SQL text, each at its allocated capacity. A statement charging its cache's
    /// memory budget counts it ([`crate::Statement::memory_footprint_bytes`]).
    pub fn heap_bytes(&self) -> usize {
        let constants = self.insns.iter().fold(0usize, |n, (insn, _)| {
            n.saturating_add(match insn {
                Insn::String8 { value, .. } => value.capacity(),
                Insn::Blob { value, .. } => value.capacity(),
                _ => 0,
            })
        });
        [
            size_of::<Self>(),
            array_bytes::<(Insn, usize)>(self.insns.capacity()),
            constants,
            array_bytes::<(Option<CursorKey>, CursorType)>(self.cursor_ref.capacity()),
            array_bytes::<ResultSetColumn>(self.result_columns.capacity()),
            array_bytes::<crate::row_changes::PlannedTable>(self.planned_tables.capacity()),
            array_bytes::<crate::filter_shares::PlannedFilter>(self.planned_filters.capacity()),
            array_bytes::<crate::subquery_rows::PlannedSubquery>(
                self.planned_subqueries.capacity(),
            ),
            array_bytes::<row_counts::RowCountSite>(self.row_count_sites.capacity()),
            array_bytes::<crate::skipping::SkipHint>(self.skip_hints.capacity()),
            array_bytes::<ColumnarWalkPlan>(self.columnar_walk_plans.capacity()),
            self.columnar_walk_plans
                .iter()
                .fold(0usize, |acc, p| acc.saturating_add(p.heap_bytes())),
            self.sql.capacity(),
            self.bridged_ast.as_ref().map_or(0, |bridged| {
                size_of::<crate::translate::pg_bridge::BridgedAst>()
                    .saturating_add(bridged.heap_bytes)
            }),
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

/// The bytes an array of `n` `T`s takes; saturating, as no allocation reaches `usize::MAX`.
pub(crate) fn array_bytes<T>(n: usize) -> usize {
    n.saturating_mul(size_of::<T>())
}

/// The heap bytes `value` owns: an owned text's or a blob's buffer at its capacity.
fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::Text(text) => match &text.value {
            std::borrow::Cow::Owned(s) => s.capacity(),
            std::borrow::Cow::Borrowed(_) => 0,
        },
        Value::Blob(blob) => blob.capacity(),
        Value::Null | Value::Numeric(_) => 0,
    }
}

/// Heap bytes owned by a retained cursor (`versioned_kept` or `ephemeral_kept`).
fn cursor_heap_bytes(cursor: &Cursor) -> usize {
    match cursor {
        Cursor::BTree(..) => size_of::<crate::storage::btree::BTreeCursor>(),
        Cursor::Dyn(inner, ..) => {
            if let Some(vc) = (inner.as_ref() as &dyn std::any::Any)
                .downcast_ref::<crate::storage::versioned::cursor::VersionedCursor>()
            {
                vc.heap_bytes()
            } else {
                0
            }
        }
        Cursor::Pseudo(..) => size_of::<crate::pseudo::PseudoCursor>(),
        Cursor::Sorter(..) => size_of::<crate::vdbe::sorter::Sorter>(),
        Cursor::MaterializedView(..) => {
            size_of::<crate::incremental::cursor::MaterializedViewCursor>()
        }
        Cursor::IndexMethod(..) | Cursor::Virtual(..) | Cursor::NullRow => 0,
    }
}

impl Program {
    #[inline]
    pub fn prepared(&self) -> &Arc<PreparedProgram> {
        &self.prepared
    }

    pub fn from_prepared(prepared: Arc<PreparedProgram>, connection: Arc<Connection>) -> Self {
        let writes_unsealed_single_key =
            !prepared.is_readonly() && writes_unsealed_single_key(&prepared.insns);
        Self {
            prepared,
            connection,
            writes_unsealed_single_key,
            direct_plan: None,
        }
    }

    pub(crate) fn set_direct_plan(&mut self, plan: Option<crate::translate::direct::DirectPlan>) {
        self.direct_plan = plan.map(Box::new);
    }

    #[inline]
    pub(crate) fn direct_plan(&self) -> Option<&crate::translate::direct::DirectPlan> {
        self.direct_plan.as_deref()
    }

    pub(crate) fn direct_plan_heap_bytes(&self) -> usize {
        let retired = self.prepared.rowid_point_lookup.as_ref().map_or(0, |_| 0);
        self.direct_plan.as_deref().map_or(retired, |plan| {
            size_of::<crate::translate::direct::DirectPlan>().saturating_add(plan.heap_bytes())
        })
    }

    #[inline]
    pub fn is_readonly(&self) -> bool {
        self.prepared().is_readonly()
    }

    /// How the program stands to the transaction its first versioned cursor begins.
    #[inline]
    pub(crate) fn opening(&self) -> crate::storage::versioned::switch::Opening {
        use crate::storage::versioned::switch::Opening;
        if !self.connection.get_auto_commit() || self.prepared.uses_blob_io {
            Opening::InTransaction
        } else if self.writes_unsealed_single_key {
            Opening::AutocommitUnsealed
        } else {
            Opening::Autocommit
        }
    }
}

impl Program {
    fn get_pager_from_database_index(&self, idx: &usize) -> Result<Arc<Pager>> {
        self.connection.get_pager_from_database_index(idx)
    }

    // `prev_steps` is the vm_steps value at the previous consultation, so the
    // progress handler sees every crossed multiple of its interval.
    #[inline]
    fn maybe_request_interrupt<I>(&self, state: &mut ProgramState, io: &I, prev_steps: u64) -> bool
    where
        I: crate::IO + ?Sized,
    {
        // Once Halt has started finishing the statement, its outcome is
        // decided; an interrupt (or deadline, or progress handler) must not
        // preempt the remaining resumable finalization work. A request that
        // arrived before Halt began still interrupts as usual.
        if state.halt_in_progress && !state.is_interrupted() {
            return false;
        }
        let connection_interrupt = self.connection.is_interrupted();
        let hit_query_deadline = state
            .query_deadline
            .is_some_and(|deadline| io.current_time_monotonic() >= deadline);
        let progress_interrupt = self
            .connection
            .should_interrupt_for_progress(prev_steps, state.metrics.vm_steps);
        if connection_interrupt || hit_query_deadline || progress_interrupt {
            state.interrupt();
        }
        state.is_interrupted()
    }

    #[amphora_engine_macros::trace_stack]
    #[inline(always)]
    pub fn step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
        query_mode: QueryMode,
        waker: Option<&Waker>,
    ) -> Result<StepResult, Box<LimboError>> {
        if let QueryMode::Normal = query_mode {
            return self.normal_step(state, pager, waker).into();
        }
        state.execution_state = ProgramExecutionState::Running;
        let result = self.explain_step_for_mode(state, pager, query_mode);
        match &result {
            Ok(StepResult::Done) => {
                state.execution_state = ProgramExecutionState::Done;
            }
            Ok(StepResult::Interrupt) => {
                state.execution_state = ProgramExecutionState::Interrupted;
            }
            Err(_) => {
                state.execution_state = ProgramExecutionState::Failed;
            }
            _ => {}
        }
        result
    }

    #[inline(never)]
    fn explain_step_for_mode(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
        query_mode: QueryMode,
    ) -> Result<StepResult, Box<LimboError>> {
        match query_mode {
            QueryMode::Normal => unreachable!("normal queries do not step through explain"),
            QueryMode::Explain => self.explain_step(state, pager),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Text,
            } => self.explain_query_plan_step(state, pager),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Json,
            } => self.explain_query_plan_json_step(state, pager),
        }
    }

    fn explain_step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
    ) -> Result<StepResult, Box<LimboError>> {
        turso_debug_assert!(state.column_count() == EXPLAIN_COLUMNS.len());
        if self.connection.is_closed() {
            let tx_state = self.connection.get_tx_state();
            if let TransactionState::Write { .. } = tx_state {
                let _mutation_guard = self.connection.begin_schema_mutation();
                pager.rollback_tx(&self.connection);
            }
            return Err(LimboError::InternalError("Connection closed".to_string()).into());
        }

        if self.maybe_request_interrupt(
            state,
            pager.io.as_ref(),
            state.metrics.vm_steps.saturating_sub(1),
        ) {
            return Ok(StepResult::Interrupt);
        }

        state.metrics.vm_steps = state.metrics.vm_steps.wrapping_add(1);

        let mut explain_state = state.explain_state.write();

        // Advance to the next subprogram if the current one is finished
        loop {
            if let Some(ref current) = explain_state.current {
                if (state.pc as usize) < current.insns.len() {
                    break;
                }
            } else if (state.pc as usize) < self.insns.len() {
                break;
            }
            // Current program is done, pop next subprogram from queue
            if let Some(next) = explain_state.pending.pop_front() {
                explain_state.current = Some(next);
                state.pc = 0;
            } else {
                explain_state.current = None;
                return Ok(StepResult::Done);
            }
        }

        let pc = state.pc as usize;

        // Explain the current instruction from the active program.
        // We collect subprograms separately to avoid borrow conflicts with explain_state.
        let (row, subprogram) = if let Some(ref current) = explain_state.current {
            let (insn, _) = &current.insns[pc];
            let sub = if let Insn::Program {
                program: subprogram,
                ..
            } = insn
            {
                Some(subprogram.prepared_program()?)
            } else {
                None
            };
            let comment = current.explain.comment_at(state.pc);
            (insn_to_row_with_comment(current, insn, comment), sub)
        } else {
            let (insn, _) = &self.insns[pc];
            let sub = if let Insn::Program {
                program: subprogram,
                ..
            } = insn
            {
                Some(subprogram.prepared_program()?)
            } else {
                None
            };
            let comment = self.explain.comment_at(state.pc);
            (insn_to_row_with_comment(self, insn, comment), sub)
        };
        if let Some(sub) = subprogram {
            explain_state.queue_subprogram_once(sub);
        }
        let (opcode, p1, p2, p3, p4, p5, comment) = row;

        state.registers[0].set_int(state.pc as i64);
        state.registers[1].set_value(Value::from_text(opcode));
        state.registers[2].set_int(p1);
        state.registers[3].set_int(p2);
        state.registers[4].set_int(p3);
        state.registers[5].set_value(p4);
        state.registers[6].set_int(p5);
        state.registers[7].set_value(Value::from_text(comment));
        state.result_row = Some(Row {
            values: &state.registers[0] as *const Register,
            count: EXPLAIN_COLUMNS.len(),
        });
        state.pc += 1;
        Ok(StepResult::Row)
    }

    fn explain_query_plan_step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
    ) -> Result<StepResult, Box<LimboError>> {
        turso_debug_assert!(state.column_count() == EXPLAIN_QUERY_PLAN_COLUMNS.len());
        loop {
            if self.connection.is_closed() {
                // Connection is closed for whatever reason, rollback the transaction.
                let state = self.connection.get_tx_state();
                if let TransactionState::Write { .. } = state {
                    let _mutation_guard = self.connection.begin_schema_mutation();
                    pager.rollback_tx(&self.connection);
                }
                return Err(LimboError::InternalError("Connection closed".to_string()).into());
            }

            if self.maybe_request_interrupt(
                state,
                pager.io.as_ref(),
                state.metrics.vm_steps.saturating_sub(1),
            ) {
                return Ok(StepResult::Interrupt);
            }

            // FIXME: do we need this?
            state.metrics.vm_steps = state.metrics.vm_steps.wrapping_add(1);

            if state.pc as usize >= self.insns.len() {
                return Ok(StepResult::Done);
            }

            let Insn::Explain { p1, p2, detail } = &self.insns[state.pc as usize].0 else {
                state.pc += 1;
                continue;
            };

            state.registers[0].set_int(*p1 as i64);
            state.registers[1] =
                Register::Value(Value::from_i64(p2.as_ref().map(|p| *p).unwrap_or(0) as i64));
            state.registers[2].set_int(0);
            state.registers[3].set_value(Value::from_text(detail.to_string()));
            state.result_row = Some(Row {
                values: &state.registers[0] as *const Register,
                count: EXPLAIN_QUERY_PLAN_COLUMNS.len(),
            });
            state.pc += 1;
            return Ok(StepResult::Row);
        }
    }

    /// Step function of `EXPLAIN QUERY PLAN FORMAT=JSON`: emit the whole plan
    /// as a single row holding one JSON document, then finish.
    fn explain_query_plan_json_step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
    ) -> Result<StepResult, Box<LimboError>> {
        turso_debug_assert!(state.column_count() == EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len());
        if self.connection.is_closed() {
            // Connection is closed for whatever reason, rollback the transaction.
            let tx_state = self.connection.get_tx_state();
            if let TransactionState::Write { .. } = tx_state {
                let _mutation_guard = self.connection.begin_schema_mutation();
                pager.rollback_tx(&self.connection);
            }
            return Err(LimboError::InternalError("Connection closed".to_string()).into());
        }
        if self.maybe_request_interrupt(
            state,
            pager.io.as_ref(),
            state.metrics.vm_steps.saturating_sub(1),
        ) {
            return Ok(StepResult::Interrupt);
        }
        // The single row has already been returned when pc is non-zero.
        if state.pc != 0 {
            return Ok(StepResult::Done);
        }
        state.registers[0].set_value(Value::from_text(crate::translate::eqp::program_plan_json(
            self,
        )));
        state.result_row = Some(Row {
            values: &state.registers[0] as *const Register,
            count: EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len(),
        });
        state.pc = 1;
        Ok(StepResult::Row)
    }

    /// `PRAGMA vdbe_trace`: prints the registers the previous opcode changed
    /// and the opcode about to run.
    #[inline(never)]
    fn trace_registers(&self, state: &mut ProgramState, insn: &Insn, vdbe_trace: bool) {
        if !vdbe_trace {
            return;
        }
        let snapshots: Box<[_]> = state
            .registers
            .iter()
            .map(|register| format!("{register:?}"))
            .collect();
        // Diff registers from PREVIOUS opcode
        // The last opcode (Halt) won't have its diff printed, but Halt
        // doesn't write to any registers
        if let Some(old) = state.pre_op_registers.take() {
            for (i, (old_reg, new_reg)) in old.iter().zip(snapshots.iter()).enumerate() {
                if old_reg != new_reg {
                    match &state.registers[i] {
                        Register::Value(v) => eprintln!("R[{i}] = {v}"),
                        Register::Aggregate(_) => eprintln!("R[{i}] = <aggregate>"),
                        Register::Record(_) => eprintln!("R[{i}] = <record>"),
                    }
                }
            }
        }

        // Print CURRENT opcode
        if matches!(insn, Insn::Init { .. }) {
            eprintln!("VDBE Trace:");
        }
        eprintln!(
            "{}",
            explain::insn_to_str(
                self,
                state.pc,
                insn,
                String::new(),
                self.explain.comment_at(state.pc)
            )
        );
        // Snapshot for next iteration
        state.pre_op_registers = Some(snapshots);
    }

    /// Step in [QueryMode::Normal]
    #[inline(always)]
    pub(crate) fn normal_step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
        waker: Option<&Waker>,
    ) -> ProgramStep {
        state.async_commit_durability = waker.is_some();
        if self.change_cnt_on && state.execution_state == ProgramExecutionState::Init {
            state.total_changes_before = self.connection.total_changes();
            state.full_row_settled = false;
        }
        state.execution_state = ProgramExecutionState::Running;
        let enable_tracing = tracing::enabled!(tracing::Level::TRACE);
        let vdbe_trace = self.connection.get_vdbe_trace();
        let entered = state.rows_timed.is_some().then(std::time::Instant::now);
        let result = if enable_tracing || vdbe_trace {
            dispatch_loop_traced(self, state, pager, waker, enable_tracing, vdbe_trace)
        } else {
            dispatch_loop::<false>(self, state, pager, waker, false, false)
        };
        if state.rows_timed.is_some() {
            self.time_rows(state, entered, &result);
        }
        // A write's `RETURNING` row shows its snapshot before its own commit is durable.
        let result = match result {
            ProgramStep::Row if self.change_cnt_on && !state.full_row_settled => {
                match self.settle_shown_snapshot() {
                    Ok(()) => {
                        state.full_row_settled = true;
                        ProgramStep::Row
                    }
                    Err(e) => {
                        if let Err(abort_err) = self.abort(pager, Some(&e), state, true) {
                            tracing::error!("Abort failed during error handling: {abort_err}");
                        }
                        ProgramStep::Error(Box::new(e))
                    }
                }
            }
            other => other,
        };
        match &result {
            ProgramStep::Row => {}
            ProgramStep::Done => {
                crate::native_ext::close_cursors(&mut state.cursors);
                state.execution_state = ProgramExecutionState::Done;
            }
            ProgramStep::Interrupt => {
                state.execution_state = ProgramExecutionState::Interrupted;
            }
            ProgramStep::Error(_) => {
                state.execution_state = ProgramExecutionState::Failed;
            }
            _ => {}
        }
        return result;

        #[inline(never)]
        fn dispatch_loop_traced(
            program: &Program,
            state: &mut ProgramState,
            pager: &Arc<Pager>,
            waker: Option<&Waker>,
            enable_tracing: bool,
            vdbe_trace: bool,
        ) -> ProgramStep {
            dispatch_loop::<true>(program, state, pager, waker, enable_tracing, vdbe_trace)
        }

        #[inline(always)]
        fn dispatch_loop<const TRACE: bool>(
            program: &Program,
            state: &mut ProgramState,
            pager: &Arc<Pager>,
            waker: Option<&Waker>,
            enable_tracing: bool,
            vdbe_trace: bool,
        ) -> ProgramStep {
            // Reborrow the instruction list once: reloading it through `program`
            // every iteration defeats LLVM's hoisting because the opcode call
            // below is opaque to it.
            let insns = program.insns.as_slice();
            // Invalidate the previous result row once per step call: rows are only
            // handed out between step calls, and ResultRow returns immediately
            // after setting a fresh one.
            let _ = state.result_row.take();
            // The outer loop runs once per step call and is re-entered only when an
            // instruction completed its IO inline; the inner loop dispatches
            // instructions without re-inspecting the completion slot every time.
            'io_check: loop {
                if state.io_completions.is_some() {
                    if let Some(result) = program.finish_pending_io(state, pager, waker) {
                        return result;
                    }
                }
                if state.pending_fail_prepare_error.is_some() {
                    match program.prepare_pending_fail(state, pager, waker) {
                        Some(result) => return result,
                        None => continue 'io_check,
                    }
                }
                if state.jit_active.is_some() {
                    state.check_countdown = state.check_countdown.wrapping_sub(1);
                    if state.check_countdown == 0 {
                        if let Some(result) = program.periodic_checks(state, pager) {
                            return result;
                        }
                    }
                    match copy_patch::vdbe_loop::step_active_jit(program, state, pager) {
                        Ok(InsnFunctionStepResult::Row) => return ProgramStep::Row,
                        Ok(InsnFunctionStepResult::Step) => {
                            if state.jit_active.is_some() {
                                continue 'io_check;
                            }
                        }
                        other => match dispatch_cold(program, state, pager, waker, other) {
                            Some(result) => return result,
                            None => continue 'io_check,
                        },
                    }
                }
                loop {
                    state.check_countdown = state.check_countdown.wrapping_sub(1);
                    if state.check_countdown == 0 {
                        if let Some(result) = program.periodic_checks(state, pager) {
                            return result;
                        }
                    }

                    let (insn, _) = &insns[state.pc as usize];
                    if TRACE {
                        program.trace_step(state, insn, enable_tracing, vdbe_trace);
                    }

                    // Always increment VM steps for every loop iteration
                    state.metrics.vm_steps = state.metrics.vm_steps.wrapping_add(1);

                    // The opcodes that run once per row of a scan are matched here
                    // so LLVM inlines them into the loop, and each one tests its
                    // own result right after its body, where the result is a
                    // constant: tested after a shared merge point, the constant
                    // reaches the compare through a phi and stays a runtime test.
                    // Every other opcode goes through the function table.
                    macro_rules! step_inline {
                        ($op:path) => {
                            match $op(program, state, insn, pager) {
                                Ok(InsnFunctionStepResult::Step) => {
                                    state.metrics.insn_executed =
                                        state.metrics.insn_executed.wrapping_add(1);
                                    continue;
                                }
                                Ok(InsnFunctionStepResult::Row) => {
                                    state.metrics.insn_executed =
                                        state.metrics.insn_executed.wrapping_add(1);
                                    return ProgramStep::Row;
                                }
                                other => other,
                            }
                        };
                    }
                    let result = match insn {
                        Insn::Rewind { cursor_id, .. } => {
                            if let Some(switch) = program.connection.main_versioned() {
                                if switch.has_active_escrow() {
                                    mark_escrow_rewind_ineligible_for_jit(
                                        program, state, switch, *cursor_id,
                                    );
                                }
                            }
                            execute::op_rewind(program, state, insn, pager)
                        }
                        Insn::Last { cursor_id, .. } => {
                            if let Some(switch) = program.connection.main_versioned() {
                                if switch.has_active_escrow() {
                                    mark_escrow_rewind_ineligible_for_jit(
                                        program, state, switch, *cursor_id,
                                    );
                                }
                            }
                            execute::op_last(program, state, insn, pager)
                        }
                        Insn::SeekGE { cursor_id, .. } => {
                            if let Some(switch) = program.connection.main_versioned() {
                                if switch.has_active_escrow() {
                                    mark_escrow_rewind_ineligible_for_jit(
                                        program, state, switch, *cursor_id,
                                    );
                                }
                            }
                            insn.to_function()(program, state, insn, pager)
                        }
                        Insn::RowData { cursor_id, dest } => {
                            let res = execute::op_row_data(program, state, insn, pager);
                            if let Ok(InsnFunctionStepResult::Step) = &res {
                                if let Some(switch) = program.connection.main_versioned() {
                                    if switch.has_active_escrow() {
                                        if let Err(err) = overlay_vdbe_escrow_row_data(
                                            program, state, switch, *cursor_id, *dest,
                                        ) {
                                            match dispatch_cold(
                                                program,
                                                state,
                                                pager,
                                                waker,
                                                Err(Box::new(err)),
                                            ) {
                                                Some(step) => return step,
                                                None => continue 'io_check,
                                            }
                                        }
                                    }
                                }
                                state.metrics.insn_executed =
                                    state.metrics.insn_executed.wrapping_add(1);
                                continue;
                            }
                            res
                        }
                        Insn::Next { .. } => step_inline!(execute::op_next),
                        Insn::ResultRow { .. } => step_inline!(execute::op_result_row),
                        Insn::Column {
                            cursor_id,
                            column,
                            dest,
                            ..
                        } => {
                            let res = execute::op_column(program, state, insn, pager);
                            if let Ok(InsnFunctionStepResult::Step) = &res {
                                if let Some(switch) = program.connection.main_versioned() {
                                    if switch.has_active_escrow() {
                                        if let Err(err) = overlay_vdbe_escrow_column(
                                            program, state, switch, *cursor_id, *column, *dest,
                                        ) {
                                            match dispatch_cold(
                                                program,
                                                state,
                                                pager,
                                                waker,
                                                Err(Box::new(err)),
                                            ) {
                                                Some(step) => return step,
                                                None => continue 'io_check,
                                            }
                                        }
                                    }
                                }
                                state.metrics.insn_executed =
                                    state.metrics.insn_executed.wrapping_add(1);
                                continue;
                            }
                            res
                        }
                        Insn::ColumnRange {
                            cursor_id,
                            start_column,
                            dest,
                            defaults,
                        } => {
                            let res = execute::op_column_range(program, state, insn, pager);
                            if let Ok(InsnFunctionStepResult::Step) = &res {
                                if let Some(switch) = program.connection.main_versioned() {
                                    if switch.has_active_escrow() {
                                        for offset in 0..defaults.len() {
                                            if let (Some(col), Some(dst)) = (
                                                start_column.checked_add(offset),
                                                dest.checked_add(offset),
                                            ) {
                                                if let Err(err) = overlay_vdbe_escrow_column(
                                                    program, state, switch, *cursor_id, col, dst,
                                                ) {
                                                    match dispatch_cold(
                                                        program,
                                                        state,
                                                        pager,
                                                        waker,
                                                        Err(Box::new(err)),
                                                    ) {
                                                        Some(step) => return step,
                                                        None => continue 'io_check,
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                state.metrics.insn_executed =
                                    state.metrics.insn_executed.wrapping_add(1);
                                continue;
                            }
                            res
                        }
                        Insn::RowId { .. } => step_inline!(execute::op_row_id),
                        Insn::Prev { .. } => step_inline!(execute::op_prev),
                        Insn::Eq { .. } => step_inline!(execute::op_eq),
                        Insn::Ne { .. } => step_inline!(execute::op_ne),
                        Insn::Lt { .. } => step_inline!(execute::op_lt),
                        Insn::Le { .. } => step_inline!(execute::op_le),
                        Insn::Gt { .. } => step_inline!(execute::op_gt),
                        Insn::Ge { .. } => step_inline!(execute::op_ge),
                        Insn::If { .. } => step_inline!(execute::op_if),
                        Insn::IfNot { .. } => step_inline!(execute::op_if_not),
                        Insn::Goto { .. } => step_inline!(execute::op_goto),
                        Insn::Gosub { .. } => step_inline!(execute::op_gosub),
                        Insn::Return { .. } => step_inline!(execute::op_return),
                        Insn::Integer { .. } => step_inline!(execute::op_integer),
                        _ => insn.to_function()(program, state, insn, pager),
                    };
                    // The two outcomes of every row are tested here, one compare
                    // each; the rest settles out of line.
                    if let Ok(InsnFunctionStepResult::Step) = result {
                        // Instruction completed, moving to next
                        state.metrics.insn_executed = state.metrics.insn_executed.wrapping_add(1);
                        if state.jit_active.is_some() {
                            continue 'io_check;
                        }
                        continue;
                    }
                    if let Ok(InsnFunctionStepResult::Row) = result {
                        // Instruction completed (ResultRow already incremented PC)
                        state.metrics.insn_executed = state.metrics.insn_executed.wrapping_add(1);
                        return ProgramStep::Row;
                    }
                    match dispatch_cold(program, state, pager, waker, result) {
                        Some(result) => return result,
                        None => continue 'io_check,
                    }
                }
            }

            #[cold]
            #[inline(never)]
            fn mark_escrow_rewind_ineligible_for_jit(
                program: &Program,
                state: &mut ProgramState,
                switch: &crate::storage::versioned::switch::Switch,
                cursor_id: usize,
            ) {
                let Some((_, CursorType::BTreeTable(table))) = program.cursor_ref.get(cursor_id)
                else {
                    return;
                };
                if !table.has_rowid || table.root_page <= 0 {
                    return;
                }
                let Ok(tree) = u64::try_from(table.root_page) else {
                    return;
                };
                if !switch.tree_has_escrow(tree) {
                    return;
                }
                if let Ok(rewind_pc) = usize::try_from(state.pc) {
                    state.jit_loops.insert(
                        rewind_pc,
                        copy_patch::vdbe_loop::VdbeJitLoopState::Ineligible,
                    );
                }
            }

            #[cold]
            #[inline(never)]
            fn overlay_vdbe_escrow_column(
                program: &Program,
                state: &mut ProgramState,
                switch: &crate::storage::versioned::switch::Switch,
                cursor_id: usize,
                column: usize,
                dest: usize,
            ) -> Result<()> {
                let Some((_, CursorType::BTreeTable(table))) = program.cursor_ref.get(cursor_id)
                else {
                    return Ok(());
                };
                if !table.has_rowid || table.root_page <= 0 {
                    return Ok(());
                }
                let Ok(tree) = u64::try_from(table.root_page) else {
                    return Ok(());
                };
                if !switch.tree_has_escrow(tree) {
                    return Ok(());
                }
                let Ok(col_idx) = u16::try_from(column) else {
                    return Ok(());
                };
                let Some(cursor) = state.cursors.get_mut(cursor_id).and_then(|c| c.as_mut()) else {
                    return Ok(());
                };
                let Cursor::Dyn(inner, ..) = cursor else {
                    return Ok(());
                };
                let inner_any: &dyn std::any::Any = inner.as_ref();
                if !inner_any.is::<crate::storage::versioned::cursor::VersionedCursor>() {
                    return Ok(());
                }
                let Ok(IOResult::Done(Some(rowid))) = inner.rowid() else {
                    return Ok(());
                };
                let is_postgres = program.connection.dialect().name() == "postgres";
                if let Some(val) =
                    switch.read_escrow_column_current(tree, rowid, col_idx, is_postgres)?
                {
                    if let Some(reg) = state.registers.get_mut(dest) {
                        reg.set_int(val);
                    }
                }
                Ok(())
            }

            #[cold]
            #[inline(never)]
            fn overlay_vdbe_escrow_row_data(
                program: &Program,
                state: &mut ProgramState,
                switch: &crate::storage::versioned::switch::Switch,
                cursor_id: usize,
                dest: usize,
            ) -> Result<()> {
                let Some((_, CursorType::BTreeTable(table))) = program.cursor_ref.get(cursor_id)
                else {
                    return Ok(());
                };
                if !table.has_rowid || table.root_page <= 0 {
                    return Ok(());
                }
                let Ok(tree) = u64::try_from(table.root_page) else {
                    return Ok(());
                };
                if !switch.tree_has_escrow(tree) {
                    return Ok(());
                }
                let Some(cursor) = state.cursors.get_mut(cursor_id).and_then(|c| c.as_mut()) else {
                    return Ok(());
                };
                let Cursor::Dyn(inner, ..) = cursor else {
                    return Ok(());
                };
                let inner_any: &dyn std::any::Any = inner.as_ref();
                if !inner_any.is::<crate::storage::versioned::cursor::VersionedCursor>() {
                    return Ok(());
                }
                let Ok(IOResult::Done(Some(rowid))) = inner.rowid() else {
                    return Ok(());
                };
                let is_postgres = program.connection.dialect().name() == "postgres";
                let overrides = switch.read_escrow_overrides_current(tree, rowid, is_postgres)?;
                if overrides.is_empty() {
                    return Ok(());
                }
                let Some(reg) = state.registers.get_mut(dest) else {
                    return Ok(());
                };
                let patched = match reg {
                    Register::Record(record) => {
                        let mut bytes = record.get_payload().to_vec();
                        for (col_idx, val) in overrides {
                            bytes =
                                crate::storage::versioned::escrow_bamboo::patch_record_int_column(
                                    &bytes,
                                    col_idx,
                                    |_| Ok(val),
                                )?;
                        }
                        Some(bytes)
                    }
                    _ => None,
                };
                if let Some(bytes) = patched {
                    let buf = reg.take_buf();
                    let new_record = ImmutableRecord::copy_payload(&bytes, buf)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    reg.put_record_into_null_register(new_record);
                }
                Ok(())
            }

            #[inline(never)]
            fn dispatch_cold(
                program: &Program,
                state: &mut ProgramState,
                pager: &Arc<Pager>,
                waker: Option<&Waker>,
                result: execute::InsnResult,
            ) -> Option<ProgramStep> {
                match result {
                    Ok(InsnFunctionStepResult::Done) => {
                        // Instruction completed execution
                        state.metrics.insn_executed = state.metrics.insn_executed.wrapping_add(1);
                        state.auto_txn_cleanup = TxnCleanup::None;
                        Some(ProgramStep::Done)
                    }
                    Ok(InsnFunctionStepResult::IO) => {
                        let io = state.take_suspended_io();
                        program.park_on_io(state, io, waker)
                    }
                    Err(boxed_err) => program.fail_step(state, pager, *boxed_err),
                    Ok(InsnFunctionStepResult::Step) | Ok(InsnFunctionStepResult::Row) => {
                        unreachable!("the dispatch loop settles steps and rows itself")
                    }
                }
            }
        }
    }

    /// Amphora (CS.5, lane R6): a step of a statement a column copy handed to its serial loop ran
    /// from `entered` (None: from the hand-over within it); at the statement's end its time is
    /// charged to its table's row path, and a statement that fails or is interrupted charges none.
    #[inline(never)]
    fn time_rows(
        &self,
        state: &mut ProgramState,
        entered: Option<std::time::Instant>,
        result: &ProgramStep,
    ) {
        if let Some(timing) = state.rows_timed.as_mut() {
            timing.ran(entered);
        }
        match result {
            ProgramStep::Done => {
                if let (Some(timing), Some(switch)) =
                    (state.rows_timed.take(), self.connection.versioned.as_ref())
                {
                    switch
                        .pinned_generation()
                        .copies
                        .rows_measured(timing, state.metrics.rows_read);
                }
            }
            ProgramStep::Error(_) | ProgramStep::Interrupt => state.rows_timed = None,
            _ => {}
        }
    }

    /// The IO an instruction waited for, seen at the top of the dispatch
    /// loop: still pending, failed, or finished. None means the loop goes
    /// on with the instruction that waited.
    #[inline(never)]
    fn finish_pending_io(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
        waker: Option<&Waker>,
    ) -> Option<ProgramStep> {
        let io = state
            .io_completions
            .as_ref()
            .expect("the caller checked the completion slot");
        if !io.finished() {
            io.set_waker(waker);
            return Some(ProgramStep::IO);
        }
        if let Some(err) = io.get_error() {
            if pager.is_checkpointing() {
                // Wrap IO errors that occurred during checkpointing in CheckpointFailed error,
                // so that abort() knows not to try to rollback the transaction, because the transaction
                // is already durable in the WAL and hence committed.
                // This also lets the simulator know that it should shadow the results of the query because
                // the write itself succeeded.
                let checkpoint_err = LimboError::CheckpointFailed(err.to_string());
                tracing::error!("Checkpoint failed: {checkpoint_err}");
                if let Err(abort_err) = self.abort(pager, Some(&checkpoint_err), state, true) {
                    tracing::error!(
                        "Abort also failed during checkpoint error handling: {abort_err}"
                    );
                }
                pager.cleanup_after_checkpoint_failure();
                return Some(ProgramStep::Error(checkpoint_err.into()));
            }
            let err = err.into();
            if let Err(abort_err) = self.abort(pager, Some(&err), state, true) {
                tracing::error!("Abort failed during error handling: {abort_err}");
            }
            return Some(ProgramStep::Error(err.into()));
        }
        state.io_completions = None;
        None
    }

    /// A trigger returned FAIL before the parent program reached Halt. FAIL
    /// keeps changes made by earlier rows, so their index-method writes must
    /// finish before abort() releases the statement savepoint and commits
    /// those partial changes. None means the staging finished its IO inline
    /// and the loop starts over.
    #[cold]
    #[inline(never)]
    fn prepare_pending_fail(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
        waker: Option<&Waker>,
    ) -> Option<ProgramStep> {
        let fail_error = state
            .pending_fail_prepare_error
            .take()
            .expect("the caller checked the pending error");
        match execute::index_method_stage_statement_all(state) {
            Ok(IOResult::Done(())) => match self.abort(pager, Some(&fail_error), state, true) {
                Ok(()) => Some(ProgramStep::Error(fail_error.into())),
                // The kept rows did not commit, so the FAIL error would report a commit that
                // never happened: the commit's error is the statement's.
                Err(abort_err) => {
                    tracing::error!(
                        target: "amphora.vdbe",
                        event = "fail_commit_refused",
                        %fail_error,
                        %abort_err,
                        "a FAIL statement's kept rows could not commit"
                    );
                    Some(ProgramStep::Error(abort_err.into()))
                }
            },
            Ok(IOResult::IO(io)) => {
                state.pending_fail_prepare_error = Some(fail_error);
                io.set_waker(waker);
                if io.is_explicit_yield() {
                    return Some(ProgramStep::Yield);
                }
                let finished = io.finished();
                state.io_completions = Some(io);
                if !finished {
                    return Some(ProgramStep::IO);
                }
                None
            }
            Err(prepare_error) => {
                // FAIL may keep earlier base-table rows only when every
                // matching index-method write was staged successfully.
                // Once preparation fails, committing those rows would
                // leave the table and index out of sync, so roll back the
                // whole transaction while returning the real preparation
                // error to the caller.
                let rollback_error =
                    LimboError::Raise(ResolveType::Rollback, prepare_error.to_string());
                if let Err(abort_err) = self.abort(pager, Some(&rollback_error), state, true) {
                    tracing::error!(
                        "Abort also failed after FAIL index-method preparation: \
                         {abort_err}"
                    );
                }
                Some(ProgramStep::Error(prepare_error))
            }
        }
    }

    #[inline(never)]
    fn periodic_checks(&self, state: &mut ProgramState, pager: &Arc<Pager>) -> Option<ProgramStep> {
        let progress_ops = self.connection.progress_ops();
        state.check_interval = if progress_ops == 0 || progress_ops >= MAX_CHECK_INTERVAL {
            MAX_CHECK_INTERVAL
        } else {
            progress_ops
        };
        state.check_countdown = state.check_interval;
        if self.connection.is_closed() {
            return Some(ProgramStep::Error(self.closed_during_step(pager)));
        }
        // With no interrupt requested, no deadline and no progress handler
        // there is nothing to look at; the full test stays out of this
        // function so it is a leaf.
        let quiet = !state.is_interrupted()
            && !self.connection.is_interrupted()
            && state.query_deadline.is_none()
            && progress_ops == 0;
        if quiet {
            state.last_checked_vm_steps = state.metrics.vm_steps;
            return None;
        }
        self.periodic_interrupt_checks(state, pager)
    }

    #[inline(never)]
    fn periodic_interrupt_checks(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
    ) -> Option<ProgramStep> {
        let prev_steps = state.last_checked_vm_steps.min(state.metrics.vm_steps);
        state.last_checked_vm_steps = state.metrics.vm_steps;
        if self.maybe_request_interrupt(state, pager.io.as_ref(), prev_steps) {
            return self.interrupted_during_step(state, pager);
        }
        None
    }

    #[cold]
    #[inline(never)]
    fn closed_during_step(&self, pager: &Arc<Pager>) -> Box<LimboError> {
        // Connection is closed for whatever reason, rollback the transaction.
        if let TransactionState::Write { .. } = self.connection.get_tx_state() {
            let _mutation_guard = self.connection.begin_schema_mutation();
            pager.rollback_tx(&self.connection);
        }
        LimboError::InternalError("Connection closed".to_string()).into()
    }

    #[cold]
    #[inline(never)]
    fn interrupted_during_step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
    ) -> Option<ProgramStep> {
        Some(match self.abort(pager, None, state, true) {
            Ok(()) => ProgramStep::Interrupt,
            Err(err) => ProgramStep::Error(err.into()),
        })
    }

    #[inline(never)]
    fn trace_step(
        &self,
        state: &mut ProgramState,
        insn: &Insn,
        enable_tracing: bool,
        vdbe_trace: bool,
    ) {
        if enable_tracing {
            trace_insn(self, state.pc as InsnReference, insn);
            crate::stack::trace_remaining("program_step:opcode");
        }
        self.trace_registers(state, insn, vdbe_trace);
    }

    /// An instruction that waits for IO: the statement parks on it and
    /// resumes at the same PC, unless the IO is an explicit yield. None
    /// means the IO already finished and the loop starts over to observe
    /// its outcome.
    #[inline(never)]
    fn park_on_io(
        &self,
        state: &mut ProgramState,
        io: IOCompletions,
        waker: Option<&Waker>,
    ) -> Option<ProgramStep> {
        io.set_waker(waker);
        if io.is_explicit_yield() {
            // Yield: return control to the cooperative scheduler so
            // other connections can make progress (e.g. release a
            // contended lock). Don't store in io_completions —
            // yields aren't pending I/O, so the instruction will
            // simply re-execute on the next step.
            return Some(ProgramStep::Yield);
        }
        let finished = io.finished();
        state.io_completions = Some(io);
        if !finished {
            return Some(ProgramStep::IO);
        }
        None
    }

    /// An instruction that failed: a busy error retries at the same PC, a
    /// trigger's FAIL is staged for the loop to prepare (None), and every
    /// other error aborts the statement.
    #[cold]
    #[inline(never)]
    fn fail_step(
        &self,
        state: &mut ProgramState,
        pager: &Arc<Pager>,
        err: LimboError,
    ) -> Option<ProgramStep> {
        match err {
            LimboError::Busy => Some(ProgramStep::Busy),
            LimboError::BusySnapshot
                if self.connection.transaction_state.get() == TransactionState::None =>
            {
                // For interactive transactions that are already in a read transaction, retrying BusySnapshot is pointless
                // because the snapshot will continue to be stale no matter how many times we retry.
                // However, for auto-commits or BEGIN IMMEDIATE, failing to promote to write transaction means it was rolled
                // back, so auto-retrying can be useful.
                Some(ProgramStep::Busy)
            }
            err if state.error_action(&err) == Some(ResolveType::Fail) => {
                state.pending_fail_prepare_error = Some(err);
                None
            }
            err => {
                if let Err(abort_err) = self.abort(pager, Some(&err), state, true) {
                    tracing::error!("Abort failed during error handling: {abort_err}");
                }
                Some(ProgramStep::Error(err.into()))
            }
        }
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn apply_view_deltas(
        &self,
        state: &mut ProgramState,
        rollback: bool,
        pager: &Arc<Pager>,
    ) -> IOResultOr<()> {
        use crate::types::IOResult;

        loop {
            match &state.view_delta_state {
                ViewDeltaCommitState::NotStarted => {
                    if self.connection.view_transaction_states.is_empty() {
                        return Ok(IOResult::Done(()));
                    }

                    if rollback {
                        // On rollback, just clear and done
                        self.connection.view_transaction_states.clear();
                        return Ok(IOResult::Done(()));
                    }

                    // Not a rollback - proceed with processing
                    let schema = self.connection.schema.read();

                    // Collect materialized views - they should all have storage
                    let mut views = Vec::new();
                    for view_name in self.connection.view_transaction_states.get_view_names() {
                        if let Some(view_mutex) = schema.get_materialized_view(&view_name) {
                            let view = view_mutex.lock();
                            let root_page = view.get_root_page();

                            // Materialized views should always have storage (root_page != 0)
                            turso_assert_ne!(
                                root_page, 0,
                                "Materialized view should have a root page",
                                { "view_name": view_name }
                            );

                            views.push(view_name);
                        }
                    }

                    state.view_delta_state = ViewDeltaCommitState::Processing {
                        views,
                        current_index: 0,
                    };
                }

                ViewDeltaCommitState::Processing {
                    views,
                    current_index,
                } => {
                    // At this point we know it's not a rollback
                    if *current_index >= views.len() {
                        // All done, clear the transaction states
                        self.connection.view_transaction_states.clear();
                        state.view_delta_state = ViewDeltaCommitState::Done;
                        return Ok(IOResult::Done(()));
                    }

                    let view_name = &views[*current_index];

                    let table_deltas = self
                        .connection
                        .view_transaction_states
                        .get(view_name)
                        .expect("view should have transaction state")
                        .get_table_deltas();

                    let schema = self.connection.schema.read();
                    if let Some(view_mutex) = schema.get_materialized_view(view_name) {
                        let mut view = view_mutex.lock();

                        // Create a DeltaSet from the per-table deltas
                        let mut delta_set = crate::incremental::compiler::DeltaSet::new();
                        for (table_name, delta) in table_deltas {
                            delta_set.insert(table_name, delta);
                        }

                        // Handle I/O from merge_delta - pass pager, circuit will create its own cursor
                        match view.merge_delta(delta_set, pager.clone())? {
                            IOResult::Done(_) => {
                                // Move to next view
                                state.view_delta_state = ViewDeltaCommitState::Processing {
                                    views: views.clone(),
                                    current_index: current_index + 1,
                                };
                            }
                            IOResult::IO(io) => {
                                // Return I/O, will resume at same index
                                return Ok(IOResult::IO(io));
                            }
                        }
                    }
                }

                ViewDeltaCommitState::Done => {
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Commits (or rolls back) the connection's transaction. With `async_durable`, a versioned
    /// commit hands its durability wait to the `Statement` (`ProgramState::pending_durable`),
    /// which waits for it before returning `StepResult::Done`: pass it only from a step that ends
    /// with `Done`, never from one returning an error after it commits (`FAIL`).
    pub fn commit_txn(
        &self,
        pager: Arc<Pager>,
        program_state: &mut ProgramState,
        mv_store: Option<&Arc<MvStore>>,
        rollback: bool,
        async_durable: bool,
    ) -> IOResultOr<()> {
        let ended = self.end_txn(pager, program_state, mv_store, rollback, async_durable);
        if ended.is_err() && !rollback {
            self.uncount_refused(program_state);
        }
        ended
    }

    /// A statement whose commit was refused changed no row (AC-NS.2.1): `changes()` is 0 and
    /// `total_changes()` is where it stood when the statement began, the rows its triggers' steps
    /// counted as they ended taken back with it.
    fn uncount_refused(&self, state: &ProgramState) {
        if self.change_cnt_on {
            self.connection
                .set_total_changes(state.total_changes_before);
            self.connection.set_changes(0);
        }
    }

    /// What a write statement shows of its snapshot before its own commit is durable (a
    /// `RETURNING` row, the rows `changes()` counts in an explicit transaction, a constraint's
    /// refusal) is shown only once every commit in that snapshot is (T-T1.3.1,
    /// [`Switch::settle_open_snapshot`]).
    ///
    /// [`Switch::settle_open_snapshot`]: crate::storage::versioned::switch::Switch::settle_open_snapshot
    pub(crate) fn settle_shown_snapshot(&self) -> Result<()> {
        self.connection
            .each_versioned(|switch| switch.settle_open_snapshot())
    }

    fn end_txn(
        &self,
        pager: Arc<Pager>,
        program_state: &mut ProgramState,
        mv_store: Option<&Arc<MvStore>>,
        rollback: bool,
        async_durable: bool,
    ) -> IOResultOr<()> {
        if !rollback {
            turso_assert!(
                !matches!(
                    program_state.sequence_inner_tx_pending.as_ref(),
                    Some(pending) if pending.saved_outer.is_some()
                ),
                "cannot commit while a sequence inner tx has a saved outer user tx"
            );
        }

        // Apply view deltas with I/O handling
        match self.apply_view_deltas(program_state, rollback, &pager)? {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(_) => {}
        }

        // Reset state for next use
        program_state.view_delta_state = ViewDeltaCommitState::NotStarted;
        // Drop virtual table cursors before the `is_nested_stmt()` check
        // below: a pragma virtual table cursor owns a nested helper statement
        // whose guard would otherwise make this top-level statement classify
        // itself as nested and skip transaction finalization entirely.
        program_state.close_virtual_table_cursors();
        let tx_state = self.connection.get_tx_state();
        if tx_state == TransactionState::None
            && matches!(program_state.commit_state, CommitState::Ready)
        {
            // No main transaction and no in-progress commit — check whether
            // any attached/temp database still has an active transaction before
            // bailing out. Defer these checks to here so the common case
            // (active main transaction) doesn't pay for the lock reads.
            let has_attached_mv_tx = self.connection.next_attached_mv_tx().is_some();
            let has_attached_wal_tx =
                self.connection
                    .with_all_attached_pagers_with_index(|pagers| {
                        pagers.iter().any(|(_, pager)| pager.holds_read_lock())
                    });
            let has_attached_versioned_tx =
                self.connection.has_non_main_pagers.load(Ordering::Acquire)
                    && self
                        .connection
                        .versioned_attached
                        .read()
                        .values()
                        .any(|switch| !switch.is_idle_clean());
            if !has_attached_mv_tx && !has_attached_wal_tx && !has_attached_versioned_tx {
                return Ok(IOResult::Done(()));
            }
        }
        if self.connection.is_nested_stmt() {
            // We don't want to commit on nested statements. Let parent handle it.
            return Ok(IOResult::Done(()));
        }
        let res = if let Some(mv_store) = mv_store {
            self.commit_txn_mvcc(pager, program_state, mv_store, rollback)
        } else {
            self.commit_txn_wal(pager, program_state, rollback)
        }?;
        if !res.is_io() {
            let transaction_finished = self.connection.auto_commit.load(Ordering::SeqCst)
                && self.connection.get_tx_state() == TransactionState::None;
            if transaction_finished {
                let main_schema_changed = matches!(
                    tx_state,
                    TransactionState::Write {
                        schema_did_change: true
                    }
                );
                // Amphora (G7 step 2, `AC-NS.2.1`; `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.2`):
                // the versioned storage commits rows, transactional DDL, and `HeaderDelta` cookies
                // atomically in one compound redo record with zero pager writes. When main schema
                // changed, wrap versioned commit + shared schema publish in `SchemaHeaderWriteGuard`
                // so lock-free `schema_cookie_packed` advances atomically with `Database::schema`.
                let is_speculative_main = self
                    .connection
                    .versioned
                    .as_ref()
                    .is_some_and(|main| main.is_speculative());
                let ended = if !rollback
                    && main_schema_changed
                    && self.connection.versioned.is_some()
                    && !is_speculative_main
                {
                    let main_res = if let Some(main) = self.connection.versioned.as_ref() {
                        let _header_guard = main.storage().begin_schema_header_write();
                        let res = main.finish(false);
                        if res.is_ok() {
                            let schema = self.connection.schema.read().clone();
                            self.connection
                                .db
                                .update_schema_if_newer_for_gen(schema, main.db_gen());
                        }
                        res
                    } else {
                        Ok(())
                    };
                    if main_res.is_ok() {
                        self.finish_attached_versioned(false)
                    } else {
                        let _ = self.finish_attached_versioned(true);
                        main_res
                    }
                } else if !rollback
                    && async_durable
                    && !is_speculative_main
                    && !self.connection.has_non_main_pagers.load(Ordering::Acquire)
                {
                    if let Some(main) = self.connection.versioned.as_ref() {
                        match main.finish_with_durability(false, true) {
                            Ok(Some(fence)) => {
                                program_state.pending_durable = Some((Arc::clone(main), fence));
                                Ok(())
                            }
                            Ok(None) => Ok(()),
                            Err(e) => Err(e),
                        }
                    } else {
                        Ok(())
                    }
                } else {
                    let main_res = self
                        .connection
                        .versioned
                        .as_ref()
                        .map_or(Ok(()), |switch| switch.finish(rollback));
                    let attached_res =
                        self.finish_attached_versioned(rollback || main_res.is_err());
                    main_res.and(attached_res)
                };
                // Restore connection-local main schema on rollback or refused DDL commit when no
                // pager rollback ran (versioned DDL never takes a pager write lock).
                if main_schema_changed
                    && (rollback || ended.is_err())
                    && self.connection.main_versioned().is_some()
                {
                    let _mutation_guard = self.connection.begin_schema_mutation();
                    let restored_schema = if is_speculative_main {
                        self.connection
                            .speculative_base_schema
                            .lock()
                            .clone()
                            .unwrap_or_else(|| self.connection.db.schema.lock().clone())
                    } else {
                        self.connection.db.schema.lock().clone()
                    };
                    self.connection.replace_main_schema(restored_schema);
                    self.connection.bump_prepare_context_generation();
                }
                // A skipping summary that took this writer's writes holds the newest commit once
                // it committed, and is stale if it didn't: on the versioned storage the writer's
                // end is told, not read from the positions. Read-only transactions never write
                // skipping summaries, so skip the shared database touch when `tx_state` is `Read`.
                if matches!(tx_state, TransactionState::Write { .. })
                    && !is_speculative_main
                    && self.connection.main_versioned().is_some()
                    && self.connection.db.skipping.installs() != 0
                {
                    let writer = self.connection.skipping_id();
                    if rollback || ended.is_err() {
                        self.connection.db.skipping.rolled_back(writer);
                    } else {
                        self.connection.db.skipping.committed(writer);
                    }
                }
                ended?;
                // Finalize the in-memory TEMP schema only when the outer
                // transaction actually finishes. Updating the committed temp
                // snapshot after every statement inside an explicit
                // transaction would make a later full ROLLBACK restore
                // uncommitted temp DDL.
                if self.connection.has_temp_database() {
                    if rollback {
                        self.connection.rollback_temp_schema();
                    } else {
                        self.connection.commit_temp_schema();
                    }
                }
            }
            // Counted once the storage's verdict is in: a refused commit changed no row.
            if self.change_cnt_on {
                self.connection
                    .set_changes(program_state.n_change.load(Ordering::SeqCst));
                self.connection
                    .add_total_changes(program_state.n_total_change.load(Ordering::SeqCst));
            }
        }
        Ok(res)
    }

    /// Finalizes attached versioned databases, publishing or discarding connection-local attached
    /// schemas atomically under each attached storage's [`SchemaHeaderWriteGuard`].
    fn finish_attached_versioned(&self, rollback: bool) -> Result<()> {
        if !self.connection.has_non_main_pagers.load(Ordering::Acquire) {
            return Ok(());
        }
        let attached: Vec<(usize, Arc<crate::storage::versioned::switch::Switch>)> = self
            .connection
            .versioned_attached
            .read()
            .iter()
            .map(|(&db_id, switch)| (db_id, Arc::clone(switch)))
            .collect();
        let mut first_err: Option<LimboError> = None;
        for (db_id, switch) in attached {
            let has_local_schema = self
                .connection
                .database_schemas()
                .read()
                .contains_key(&db_id);
            let res = if switch.is_read_only_snap_pinned() {
                switch.finish(rollback)
            } else if !rollback && has_local_schema {
                let _header_guard = switch.storage().begin_schema_header_write();
                let res = switch.finish(false);
                if res.is_ok() {
                    self.connection.publish_database_schema(db_id);
                } else {
                    self.connection.database_schemas().write().remove(&db_id);
                }
                res
            } else {
                if rollback && has_local_schema {
                    self.connection.database_schemas().write().remove(&db_id);
                }
                switch.finish(rollback)
            };
            if let Err(e) = res {
                first_err.get_or_insert(e);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    fn commit_txn_wal(
        &self,
        pager: Arc<Pager>,
        program_state: &mut ProgramState,
        rollback: bool,
    ) -> IOResultOr<()> {
        let connection = self.connection.clone();
        let auto_commit = connection.auto_commit.load(Ordering::SeqCst);
        let tx_state = connection.get_tx_state();
        tracing::debug!(
            "Halt auto_commit {}, commit_state={:?}, tx_state={:?}",
            auto_commit,
            program_state.commit_state,
            tx_state,
        );
        if matches!(program_state.commit_state, CommitState::Committing) {
            // Normally a resumed commit still has an open write transaction.
            // The exception is the post-commit auto-checkpoint: commit_tx has
            // already committed the WAL, released the locks and cleared the
            // transaction state, and only the checkpoint is still in flight,
            // so the state is None.
            turso_assert!(
                matches!(
                    tx_state,
                    TransactionState::Write { .. } | TransactionState::None
                ),
                "invalid state for write commit step: {tx_state:?}"
            );
            self.step_end_write_txn(&pager, &connection, program_state, rollback)
        } else if matches!(program_state.commit_state, CommitState::CommittingAttached) {
            // Re-entry after IO yield from attached pager commit.
            match self.end_attached_write_txns(&connection, rollback)? {
                IOResult::Done(_) => {
                    program_state.commit_state = CommitState::Ready;
                    if pager.holds_read_lock() {
                        pager.end_read_tx();
                    }
                    self.end_attached_read_txns(&connection);
                    Ok(IOResult::Done(()))
                }
                IOResult::IO(io) => Ok(IOResult::IO(io)),
            }
        } else if auto_commit {
            match tx_state {
                TransactionState::Write { .. } => {
                    self.step_end_write_txn(&pager, &connection, program_state, rollback)
                }
                TransactionState::Read => {
                    connection.set_tx_state(TransactionState::None);
                    // Commit any attached write transactions that were opened
                    // independently of the main connection's transaction state.
                    // (e.g., UPDATE aux0.t SET ... only needs Read on main DB
                    // but holds a write lock on the attached pager.)
                    match self.end_attached_write_txns(&connection, rollback)? {
                        IOResult::Done(_) => {}
                        IOResult::IO(io) => {
                            program_state.commit_state = CommitState::CommittingAttached;
                            return Ok(IOResult::IO(io));
                        }
                    }
                    if pager.holds_read_lock() {
                        pager.end_read_tx();
                    }
                    self.end_attached_read_txns(&connection);
                    Ok(IOResult::Done(()))
                }
                TransactionState::None => {
                    match self.end_attached_write_txns(&connection, rollback)? {
                        IOResult::Done(_) => {}
                        IOResult::IO(io) => {
                            program_state.commit_state = CommitState::CommittingAttached;
                            return Ok(IOResult::IO(io));
                        }
                    }
                    self.end_attached_read_txns(&connection);
                    Ok(IOResult::Done(()))
                }
                TransactionState::PendingUpgrade { .. } => {
                    panic!("Unexpected transaction state: {tx_state:?} during auto-commit",)
                }
            }
        } else {
            Ok(IOResult::Done(()))
        }
    }

    /// Commit MVCC transactions across all databases in a multi-phase protocol:
    ///
    /// 1. **Main DB MVCC** — commit the main database's MvStore transaction.
    /// 2. **Attached MVCC** — commit each attached database's MvStore transaction.
    /// 3. **Attached WAL** — flush dirty pages on attached databases that use WAL
    ///    (e.g. :memory: attached while main is MVCC).
    ///
    /// **IMPORTANT**: This multi-phase commit is NOT atomic across databases.
    /// A crash between phases can leave the main and attached databases in
    /// inconsistent states (main committed, some attached DBs not committed).
    /// This matches SQLite's WAL mode behavior — cross-file atomicity only
    /// exists in legacy rollback journal mode, which we do not support.
    fn commit_txn_mvcc(
        &self,
        pager: Arc<Pager>,
        program_state: &mut ProgramState,
        mv_store: &Arc<MvStore>,
        rollback: bool,
    ) -> IOResultOr<()> {
        let conn = self.connection.clone();
        let auto_commit = conn.auto_commit.load(Ordering::SeqCst);
        if !auto_commit {
            return Ok(IOResult::Done(()));
        }

        // Phase 1: Commit main DB MVCC transaction
        if matches!(program_state.commit_state, CommitState::Ready) {
            if let Some(tx_id) = conn.get_mv_tx_id() {
                let state_machine = mv_store.commit_tx(tx_id, &conn, crate::MAIN_DB_ID)?;
                program_state.commit_state = CommitState::CommittingMvcc { state_machine };
            }
            // If no main MVCC tx, commit_state stays Ready and we fall
            // through directly to phase 2 (the CommittingMvcc and
            // CommittingAttachedMvcc checks will both miss).
        }

        if matches!(
            program_state.commit_state,
            CommitState::CommittingMvcc { .. }
        ) {
            let CommitState::CommittingMvcc { state_machine } = &mut program_state.commit_state
            else {
                unreachable!()
            };
            match self.step_end_mvcc_txn(state_machine, mv_store)? {
                IOResult::Done(_) => {
                    assert!(state_machine.is_finalized());
                    conn.end_committed_main_mvcc_tx(&pager);
                    program_state.commit_state = CommitState::Ready;
                    // Fall through to attached phase
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }

        // Phase 2: Commit MVCC transactions on attached databases
        // Resume an in-progress attached MVCC commit
        if matches!(
            program_state.commit_state,
            CommitState::CommittingAttachedMvcc { .. }
        ) {
            let (step_result, db_id) = {
                let CommitState::CommittingAttachedMvcc {
                    state_machine,
                    db_id,
                    mv_store: ref attached_mv,
                } = &mut program_state.commit_state
                else {
                    unreachable!()
                };
                (state_machine.step(attached_mv)?, *db_id)
            };
            match step_result {
                IOResult::Done(_) => {
                    let attached_pager = conn
                        .get_pager_from_database_index(&db_id)
                        .expect("attached MVCC transaction should always have a pager");
                    conn.publish_database_schema(db_id);
                    conn.set_mv_tx_for_db(db_id, None);
                    attached_pager.end_read_tx();
                    // Fall through to look for more
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }

        // Start/continue committing remaining attached MVCC transactions
        while let Some((db_id, tx_id, _mode)) = conn.next_attached_mv_tx() {
            let Some(attached_mv_store) = conn.mv_store_for_db(db_id) else {
                conn.set_mv_tx_for_db(db_id, None);
                continue;
            };
            let mut state_machine = match attached_mv_store.commit_tx(tx_id, &conn, db_id) {
                Ok(sm) => sm,
                Err(e) => {
                    tracing::error!(
                        db_id,
                        "attached DB commit failed after main DB already committed; \
                         cross-database state is inconsistent: {e}"
                    );
                    // Rollback remaining uncommitted attached MVCC transactions
                    // so they don't block checkpointing until connection close.
                    conn.rollback_attached_mvcc_txs(true);
                    return Err(e.into());
                }
            };
            match state_machine.step(&attached_mv_store)? {
                IOResult::Done(_) => {
                    let attached_pager = conn
                        .get_pager_from_database_index(&db_id)
                        .expect("attached MVCC transaction should always have a pager");
                    conn.publish_database_schema(db_id);
                    conn.set_mv_tx_for_db(db_id, None);
                    attached_pager.end_read_tx();
                    continue;
                }
                IOResult::IO(io) => {
                    program_state.commit_state = CommitState::CommittingAttachedMvcc {
                        state_machine,
                        db_id,
                        mv_store: attached_mv_store,
                    };
                    return Ok(IOResult::IO(io));
                }
            }
        }

        // Phase 3: Commit WAL transactions on attached databases that don't use MVCC.
        // When the main DB uses MVCC, we route through commit_txn_mvcc, but attached
        // DBs may use WAL mode and need their dirty pages committed via the WAL path.
        if matches!(program_state.commit_state, CommitState::CommittingAttached) {
            // Re-entry after IO yield from attached WAL pager commit.
            match self.end_attached_write_txns(&conn, rollback)? {
                IOResult::Done(_) => {
                    program_state.commit_state = CommitState::Ready;
                    self.end_attached_read_txns(&conn);
                    return Ok(IOResult::Done(()));
                }
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }

        match self.end_attached_write_txns(&conn, rollback)? {
            IOResult::Done(_) => {}
            IOResult::IO(io) => {
                program_state.commit_state = CommitState::CommittingAttached;
                return Ok(IOResult::IO(io));
            }
        }
        self.end_attached_read_txns(&conn);

        program_state.commit_state = CommitState::Ready;
        Ok(IOResult::Done(()))
    }

    #[instrument(skip(self, pager, connection, program_state), level = Level::DEBUG)]
    fn step_end_write_txn(
        &self,
        pager: &Arc<Pager>,
        connection: &Connection,
        program_state: &mut ProgramState,
        rollback: bool,
    ) -> IOResultOr<()> {
        let commit_state = &mut program_state.commit_state;
        if matches!(commit_state, CommitState::CommittingAttached) {
            // Resume committing attached pagers after IO yield.
            match self.end_attached_write_txns(connection, rollback)? {
                IOResult::Done(_) => {
                    *commit_state = CommitState::Ready;
                }
                IOResult::IO(io) => {
                    return Ok(IOResult::IO(io));
                }
            }
            // Release read locks on attached pagers that only had read transactions
            // (end_attached_write_txns only handles pagers with write locks).
            self.end_attached_read_txns(connection);
            return Ok(IOResult::Done(()));
        }
        if connection.main_versioned().is_some()
            && !pager.holds_write_lock()
            && !pager.holds_read_lock()
            && !connection.has_non_main_pagers.load(Ordering::Acquire)
        {
            connection.set_tx_state(TransactionState::None);
            *commit_state = CommitState::Ready;
            return Ok(IOResult::Done(()));
        }
        let _header_guard = if !rollback && pager.holds_write_lock() {
            connection
                .main_versioned()
                .map(|switch| switch.storage().begin_schema_header_write())
        } else {
            None
        };
        let txn_finish_result = if !rollback {
            pager.commit_tx(connection, connection.get_sync_mode(), true)
        } else {
            let _mutation_guard = connection.begin_schema_mutation();
            pager.rollback_tx(connection);
            Ok(IOResult::Done(()))
        };
        tracing::debug!("txn_finish_result: {:?}", txn_finish_result);
        match txn_finish_result? {
            IOResult::Done(_) => {
                // Main pager commit done, now commit attached database pagers
                match self.end_attached_write_txns(connection, rollback)? {
                    IOResult::Done(_) => {
                        *commit_state = CommitState::Ready;
                    }
                    IOResult::IO(io) => {
                        *commit_state = CommitState::CommittingAttached;
                        return Ok(IOResult::IO(io));
                    }
                }
            }
            IOResult::IO(io) => {
                tracing::trace!("Cacheflush IO");
                *commit_state = CommitState::Committing;
                return Ok(IOResult::IO(io));
            }
        }
        // Release read locks on attached pagers that only had read transactions
        // (end_attached_write_txns only handles pagers with write locks).
        self.end_attached_read_txns(connection);
        Ok(IOResult::Done(()))
    }

    /// End write transactions on all attached databases that hold write locks.
    /// Iterates ALL attached pagers (not just the current program's write_databases)
    /// because in explicit transactions, the COMMIT statement's program may differ
    /// from the statement that acquired the attached write lock.
    /// On IO yield, already-committed pagers are skipped on re-entry via holds_write_lock().
    fn end_attached_write_txns(&self, connection: &Connection, rollback: bool) -> IOResultOr<()> {
        connection.with_all_attached_pagers_with_index(|pagers| {
            for (db_id, attached_pager) in pagers {
                let db_id = *db_id;
                // MVCC-enabled attached DBs are committed in commit_txn_mvcc phase 2
                if connection.mv_store_for_db(db_id).is_some() {
                    continue;
                }
                if !attached_pager.holds_write_lock() {
                    continue;
                }
                if !rollback {
                    // Commit dirty pages to WAL, then end write+read transactions.
                    // We disable auto-checkpoint and avoid pager.commit_tx() since
                    // the checkpoint logic can leave read locks held.
                    match attached_pager.commit_wal(
                        WalAutoActions::empty(),
                        connection.get_wal_autocheckpoint(),
                        connection.get_sync_mode_for_database(db_id)?,
                        connection.get_data_sync_retry(),
                    ) {
                        Ok(IOResult::Done(_)) => {}
                        Ok(IOResult::IO(io)) => {
                            // IO pending — return so the caller can yield and re-enter.
                            // commit_wal tracks its own internal state, so calling
                            // it again on re-entry will resume correctly.
                            return Ok(IOResult::IO(io));
                        }
                        Err(e) => return Err(e),
                    }
                    // WAL commit succeeded — publish the connection-local schema
                    // changes to the shared Database so other connections can see them.
                    connection.publish_database_schema(db_id);
                    attached_pager.end_write_tx();
                    attached_pager.end_read_tx();
                    attached_pager.commit_wal_end();
                } else {
                    // Discard any local schema changes on rollback
                    connection.database_schemas().write().remove(&db_id);
                    attached_pager.rollback_attached();
                }
            }
            Ok(IOResult::Done(()))
        })
    }

    /// End read transactions on all attached databases that had transactions started.
    fn end_attached_read_txns(&self, connection: &Connection) {
        connection.with_all_attached_pagers_with_index(|pagers| {
            pagers.iter().for_each(|(db_id, attached_pager)| {
                if connection.mv_store_for_db(*db_id).is_some() {
                    // MVCC-enabled attached DBs don't use WAL read transactions, so skip.
                    return;
                }
                if attached_pager.holds_write_lock() {
                    // Attached pager has a write lock, so its read transaction was ended by end_attached_write_txns: skip.
                    return;
                }
                if attached_pager.holds_read_lock() {
                    attached_pager.end_read_tx();
                }
            });
        })
    }

    #[instrument(skip(self, commit_state, mv_store), level = Level::DEBUG)]
    fn step_end_mvcc_txn(
        &self,
        commit_state: &mut StateMachine<Box<MvccCommitStateMachine>>,
        mv_store: &Arc<MvStore>,
    ) -> IOResultOr<()> {
        commit_state.step(mv_store)
    }

    /// Aborts the program due to various conditions (explicit error, interrupt or reset of unfinished statement) by rolling back the transaction
    /// This method is no-op if program was already finished (either aborted or executed to completion)
    /// Returns an error if cleanup operations (savepoint rollback/release) fail.
    /// `self_counted` is true while this statement is still included in
    /// `Connection::n_active_root_statements` (aborts during `step`).
    /// Statement teardown passes its actual counted state: a statement that
    /// already finished was released on Done or on its step error, so the
    /// counted statements are all siblings (see
    /// `ProgramState::can_autocommit_now`).
    pub fn abort(
        &self,
        pager: &Arc<Pager>,
        err: Option<&LimboError>,
        state: &mut ProgramState,
        self_counted: bool,
    ) -> Result<()> {
        fn capture_abort_error(
            abort_error: &mut Option<LimboError>,
            err: LimboError,
            context: &str,
        ) {
            tracing::error!("{context}: {err}");
            if abort_error.is_none() {
                *abort_error = Some(err);
            }
        }

        let mut abort_error: Option<LimboError> = None;
        if let Err(err) = execute::abort_active_subprogram(self, state, err) {
            capture_abort_error(&mut abort_error, err, "Failed to abort active subprogram");
        }
        state.extension_state = crate::native_ext::ExtensionState::None;
        state.jit_active = None;
        crate::native_ext::abort_aggregates(&mut state.registers);
        state.explicit_checkpoint_guard = None;
        state.checkpoint_blocked = false;
        // PRAGMA journal_mode owns its MVCC checkpoint in active_op_state rather
        // than commit_state. Clean it before transaction abort logic inspects
        // pager checkpoint state or reset drops the opcode state.
        if let Err(err) = state.active_op_state.cleanup_journal_mode_checkpoint() {
            capture_abort_error(
                &mut abort_error,
                err,
                "Failed to clean up journal-mode checkpoint during abort",
            );
        }
        state
            .active_op_state
            .cleanup_bulk_insert_lock(&mut state.cursors);
        // MVCC auto-checkpoint is owned by commit_state, not by normal_step().
        // If its yielded I/O fails, normal_step sees the error before
        // CommitStateMachine::Checkpoint gets another step, so the checkpoint
        // state machine cannot run its own error cleanup. abort() is the first
        // statement cleanup path that still owns that commit_state.
        state.commit_state.cleanup_mvcc_checkpoint_state();
        // If a CommitStateMachine was non-terminal when the program was
        // aborted — Statement dropped mid-IO yield, or `?` propagated a Busy
        // out of BeginCommitLogicalLog / SyncLogicalLog — release the locks
        // it acquired (`pager_commit_lock`, `exclusive_tx`) and roll back the
        // orphan tx. Without this the tx stays in `Preparing`, the next op on
        // this connection trips a `turso_assert_eq!(Active)`, and any other
        // writer parks forever on the leaked `pager_commit_lock`. The
        // following err-match's no-rollback arms (Busy / TxError / etc.)
        // would otherwise skip this cleanup.
        state
            .commit_state
            .cleanup_abandoned_mvcc_commit(&self.connection);

        // ParseSchema owns a nested helper statement on this connection and
        // stores `auto_commit=false` for its duration. If the program aborts
        // while that state is live (error mid-schema-row), release it here:
        // restore the saved auto_commit and drop the inner statement so its
        // nested guard is released BEFORE the `is_nested_stmt()` check below.
        // Otherwise this top-level statement misclassifies itself as nested,
        // skips transaction rollback, and leaks the DDL's exclusive MVCC tx
        // (and the cleared auto_commit) into subsequent statements — which
        // then appear to succeed without ever committing.
        if let Some(inner) = state.active_op_state.take_parse_schema_if_active() {
            self.connection
                .auto_commit
                .store(inner.previous_auto_commit(), Ordering::SeqCst);
            drop(inner);
        }

        // VACUUM (and VACUUM INTO) state can own internal helper statements whose drop path
        // releases nested guards. Clean it before checking whether this program
        // is itself nested; otherwise abort could skip top-level cleanup.
        if let Err(err) = execute::cleanup_vacuum_state(&self.connection, state) {
            capture_abort_error(
                &mut abort_error,
                err,
                "Failed to clean up VACUUM state during abort",
            );
        }

        // Virtual table cursors (pragma table-valued functions) also own
        // nested helper statements whose drop releases nested guards. Drop
        // them before the `is_nested_stmt()` check below for the same reason.
        state.close_virtual_table_cursors();
        // RAISE(IGNORE) rolls nothing back — halt() already staged the
        // trigger's index-method writes and the kept rows keep their index
        // entries — so it must not discard staged index-method work here.
        // FAIL-class errors likewise keep the changes made before the error:
        // their index-method writes were staged by the interception in
        // `program_step` before abort() was called (and, on the autocommit
        // path, already committed by halt()), so discarding cursor state here
        // would deliver a rollback outcome for work that commits below.
        let error_action = err.and_then(|err| state.error_action(err));
        let keeps_prior_changes =
            matches!(err, Some(LimboError::RaiseIgnore)) || error_action == Some(ResolveType::Fail);
        if (err.is_some() || state.execution_state.is_running()) && !keeps_prior_changes {
            execute::index_method_abort_statement_all(state);
        }

        // Only end trigger execution if the subprogram was actually running.
        // Cached (pooled) statements may be dropped after their trigger execution
        // was already ended by op_program; calling end again would pop the wrong
        // entry from the executing_triggers stack.
        if self.is_trigger_subprogram() && state.execution_state.is_running() {
            self.connection.end_trigger_execution();
        }
        // Roll back any in-flight autonomous sequence inner-tx and restore
        // the connection's `mv_tx` slot to the saved outer tx BEFORE the
        // statement-savepoint rollback path runs below. Without this, the
        // savepoint rollback below reads `connection.get_mv_tx_id()` and
        // gets the now-dead inner tx id — there is no savepoint on the
        // inner tx, so the outer tx's statement-level changes (rows
        // inserted before the failing nextval) never get rolled back.
        // Roll back the statement-level MVCC savepoint on the OUTER tx
        // before any downstream cleanup re-targets `connection.mv_tx`.
        // The savepoint was opened by `begin_statement` against the outer
        // tx; if a `SequenceBeginInnerTx` swap happened mid-statement the
        // connection's `mv_tx` slot now points at the (failed) inner tx,
        // and `end_statement`'s `rollback_first_savepoint` would walk the
        // wrong tx — leaving the outer tx's pre-error writes durable on
        // commit. Use `saved_outer` from the pending inner-tx record to
        // pick the right tx id, run the savepoint rollback explicitly,
        // and let the existing `Statement::cleanup_orphaned_seq_inner_tx`
        // (called from `Statement::step` after this abort returns)
        // perform the inner-tx rollback + mv_tx restoration.
        if err.is_some() && !pager.is_checkpointing() {
            if let Some(pending) = state.sequence_inner_tx_pending.as_ref() {
                if let Some((outer_tx_id, _)) = pending.saved_outer {
                    if let Some(mv_store) = self.connection.mv_store_for_db(pending.db) {
                        if let Err(e) = mv_store.rollback_first_savepoint(outer_tx_id) {
                            tracing::error!(
                                "Failed to rollback outer-tx savepoint after sequence \
                                 inner-tx aborted: {e}"
                            );
                        }
                    }
                }
            }
        }
        // Errors from nested statements are handled by the parent statement.
        if !self.connection.is_nested_stmt() && !self.is_trigger_subprogram() {
            let unfinished_statement_reset_or_drop =
                err.is_none() && state.execution_state.is_running();
            let inside_explicit_transaction = !self.connection.get_auto_commit();
            let unfinished_writer = state.is_active_write;
            let can_rollback_just_this_statement =
                state.auto_txn_cleanup == TxnCleanup::RollbackSavepoint;

            let poison_tx = unfinished_statement_reset_or_drop
                && inside_explicit_transaction
                && unfinished_writer
                && !can_rollback_just_this_statement;
            if poison_tx {
                // Example: BEGIN; UPDATE rows SET ... writes one row, then
                // returns IO before reaching Done. If the caller drops that
                // statement, we cannot pretend COMMIT is still safe: there is
                // no statement savepoint to undo only the partial UPDATE.
                self.connection.mark_tx_poisoned();
            }

            let can_autocommit_now = state.can_autocommit_now(&self.connection, self_counted);
            let is_mvcc = state.mv_store(&self.connection).is_some();
            let changed_shared_mvcc_auto_txn = !can_autocommit_now
                && state.auto_txn_cleanup == TxnCleanup::RollbackTxn
                && state.n_change.load(Ordering::SeqCst) > 0;
            if changed_shared_mvcc_auto_txn {
                turso_assert!(
                    is_mvcc,
                    "shared autocommit transaction needed full rollback outside MVCC"
                );
                // A writer changed rows in an MVCC autocommit transaction, but
                // a sibling reader is still holding that transaction open. The
                // writer had no statement savepoint, so the only safe cleanup
                // is rolling back the whole MVCC transaction.
            }
            let must_rollback_tx_if_needed = can_autocommit_now || changed_shared_mvcc_auto_txn;
            // A constraint, raise, or dialect/arithmetic refusal shows what the statement's
            // snapshot holds: at `FULL` it is returned only once that snapshot is durable
            // (T-T1.3.1).
            if matches!(
                err,
                Some(
                    LimboError::Constraint(_)
                        | LimboError::ForeignKeyConstraint(_)
                        | LimboError::Raise(..)
                        | LimboError::Postgres { .. }
                        | LimboError::IntegerOverflow
                        | LimboError::ParseError(_)
                        | LimboError::TooBig
                        | LimboError::SqlError(_)
                        | LimboError::InvalidArgument(_)
                        | LimboError::ConversionError(_)
                )
            ) {
                if let Err(e) = self.settle_shown_snapshot() {
                    capture_abort_error(
                        &mut abort_error,
                        e,
                        "Failed to make the refused statement's snapshot durable",
                    );
                }
            }
            // Amphora (T-T1.3.1): a refusal may name a commit newer than the statement's
            // snapshot, on the main database or an attached one, whether or not its transaction
            // rolls back; a clean reset or drop names none.
            if err.is_some() {
                if let Err(e) = self.connection.each_versioned(|switch| {
                    switch.refused();
                    Ok(())
                }) {
                    capture_abort_error(
                        &mut abort_error,
                        e,
                        "Failed to record a refusal's dependency during abort",
                    );
                }
            }
            if err.is_some() && !pager.is_checkpointing() {
                // For ON CONFLICT FAIL, do NOT rollback the statement savepoint —
                // changes made before the error should persist.
                // For all other resolve types (ABORT, ROLLBACK, etc.), rollback the statement.
                if error_action != Some(ResolveType::Fail) {
                    if let Some(violations) = state.fk_deferred_violations_at_start.take() {
                        self.connection
                            .fk_deferred_violations
                            .store(violations, Ordering::Release);
                    }
                    if let Err(end_stmt_err) = state.end_statement(
                        &self.connection,
                        pager,
                        EndStatement::RollbackSavepoint,
                    ) {
                        capture_abort_error(
                            &mut abort_error,
                            end_stmt_err,
                            "Failed to rollback statement savepoint during abort",
                        );
                    }
                }
            }
            match err {
                // Transaction errors, e.g. trying to start a nested transaction, do not cause a rollback.
                Some(LimboError::TxError(_)) => {}
                // Missing-savepoint errors (`RELEASE` / `ROLLBACK TO`) are SQL statement errors
                // (`SQLITE_ERROR`), never operational transaction errors, and leave any enclosing
                // explicit transaction open just as SQLite 3.54.1 does.
                Some(LimboError::SqlError(_)) if self.stopped_at_savepoint(state) => {}
                // Table locked errors, e.g. trying to checkpoint in an interactive transaction, do not cause a rollback.
                Some(LimboError::TableLocked) => {}
                // Busy errors do not cause a rollback.
                Some(LimboError::Busy) => {}
                // Amphora (docs/design/postgres.md section 8): a row another transaction changed, in a
                // session that waits for it. The caller's statement is undone (the statement's own
                // savepoint above, or the caller's), and its transaction stays for it to run the
                // statement again. A statement's own transaction (autocommit) ends.
                Some(LimboError::RowTaken(_)) => {
                    if must_rollback_tx_if_needed {
                        self.rollback_current_txn(pager);
                    }
                    self.connection.set_changes(0);
                }
                // Same-connection "SQL statements in progress" rejections do
                // not cause a rollback either: the rejected operation was
                // refused before it touched any transaction or savepoint
                // state, and the in-progress statement it collided with must
                // keep running unharmed.
                Some(LimboError::StatementsInProgress(_)) => {}
                // BusySnapshot errors do not cause a rollback either - user must rollback explicitly.
                // BusySnapshot is distinct from Busy in that a busy_timeout or handler should not be
                // used because it will not help - the snapshot is permanently stale and rollback is
                // the only way out for this poor transaction.
                Some(LimboError::BusySnapshot) => {}
                // Schema updated errors do not cause a rollback; the statement will be reprepared and retried,
                // and the caller is expected to handle transaction cleanup explicitly if needed.
                Some(LimboError::SchemaUpdated) => {}
                Some(
                    LimboError::WriteWriteConflict
                    | LimboError::SchemaConflict
                    | LimboError::SerializationFailure,
                ) => {
                    // These MVCC errors mean the current transaction cannot
                    // commit. Roll it back even if this statement opened a
                    // statement savepoint, as DDL does.
                    if let Err(err) = self.rollback_pending_sequence_outer_tx(state) {
                        capture_abort_error(
                            &mut abort_error,
                            err,
                            "Failed to rollback saved outer transaction after sequence conflict",
                        );
                    }
                    self.rollback_current_txn(pager);
                    self.connection.set_changes(0);
                }
                // Foreign key constraint errors: ON CONFLICT does NOT apply to FK violations.
                // FK errors always behave like ABORT: rollback statement,
                // rollback transaction in autocommit mode.
                Some(LimboError::ForeignKeyConstraint(_)) => {
                    if must_rollback_tx_if_needed {
                        self.rollback_current_txn(pager);
                    }
                    self.connection.set_changes(0);
                }
                // Constraint and RAISE errors: what the one that failed says
                // (`ProgramState::error_action`).
                // - ROLLBACK: rollback the entire transaction regardless of autocommit mode
                // - FAIL: don't rollback anything - changes persist, transaction stays active
                // - ABORT (default): rollback statement, rollback txn if autocommit
                Some(LimboError::Constraint(_)) | Some(LimboError::Raise(_, _)) => {
                    // FAIL reports the rows it keeps; every other action keeps none.
                    let last_change = match error_action {
                        Some(ResolveType::Rollback) if !state.contain_rollback_to_savepoint => {
                            self.rollback_current_txn(pager);
                            // All deferred FK violations are undone by the full rollback.
                            self.connection.clear_deferred_foreign_key_violations();
                            0
                        }
                        Some(ResolveType::Fail) => {
                            // FAIL: Don't rollback the transaction.
                            // Changes made before the error persist.
                            let mut committable = true;
                            if let Err(end_stmt_err) = state.end_statement(
                                &self.connection,
                                pager,
                                EndStatement::ReleaseSavepoint,
                            ) {
                                capture_abort_error(
                                    &mut abort_error,
                                    end_stmt_err,
                                    "Failed to release statement savepoint during abort",
                                );
                                committable = false;
                            }
                            if committable && can_autocommit_now {
                                if let Err(e) = execute::vtab_commit_all(&self.connection) {
                                    capture_abort_error(
                                        &mut abort_error,
                                        e,
                                        "vtab_commit_all failed during FAIL abort",
                                    );
                                    committable = false;
                                }
                            }
                            if can_autocommit_now && !committable {
                                // The statement's savepoint could not be released or its virtual
                                // tables committed: its transaction is not committed, and keeps
                                // no row, as an ABORT keeps none.
                                execute::index_method_abort_statement_all(state);
                                if let Err(e) = execute::vtab_rollback_all(&self.connection) {
                                    capture_abort_error(
                                        &mut abort_error,
                                        e,
                                        "vtab_rollback_all failed during FAIL abort",
                                    );
                                }
                                self.rollback_current_txn(pager);
                                self.uncount_refused(state);
                                0
                            } else if can_autocommit_now {
                                // Autocommit FAIL: commit partial changes.
                                // This matches halt()'s FAIL+autocommit path.
                                // Index-method writes were already staged by
                                // the FAIL interception in `program_step`
                                // (the resumable path) before abort() ran, so
                                // there is nothing left to stage here.
                                let mv_store = self.connection.mv_store();
                                // A plain FAIL constraint reaches here after halt() committed
                                // and delivered it, leaving no transaction for this commit; a
                                // trigger's FAIL (RAISE(FAIL), or an OR FAIL statement in its
                                // body) reaches here with the transaction still open.
                                let commits_here =
                                    self.connection.get_tx_state() != TransactionState::None;
                                let mut committed = false;
                                loop {
                                    match self.commit_txn(
                                        pager.clone(),
                                        state,
                                        mv_store.as_ref(),
                                        false,
                                        false,
                                    ) {
                                        Ok(IOResult::Done(_)) => {
                                            committed = true;
                                            break;
                                        }
                                        Ok(IOResult::IO(io)) => {
                                            if let Err(e) = io.wait(pager.io.as_ref()) {
                                                capture_abort_error(
                                                    &mut abort_error,
                                                    e,
                                                    "IO error during FAIL commit in abort",
                                                );
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            capture_abort_error(
                                                &mut abort_error,
                                                *e,
                                                "commit_txn failed during FAIL abort",
                                            );
                                            break;
                                        }
                                    }
                                }
                                if committed {
                                    if commits_here {
                                        execute::index_method_on_transaction_committed_all(
                                            state,
                                            &self.connection,
                                        );
                                    }
                                    state.n_change.load(Ordering::SeqCst)
                                } else {
                                    // As halt()'s FAIL commit does when it fails: the error
                                    // aborts the statement's transaction and keeps no row.
                                    execute::index_method_abort_statement_all(state);
                                    self.rollback_current_txn(pager);
                                    self.uncount_refused(state);
                                    0
                                }
                            } else {
                                // As halt() does for a statement that does not end its
                                // transaction: the transaction delivers the rows kept at its end.
                                if committable {
                                    if let Err(e) = execute::index_method_register_transaction_all(
                                        state,
                                        &self.connection,
                                    ) {
                                        capture_abort_error(
                                            &mut abort_error,
                                            e,
                                            "Failed to register index-method transaction during FAIL abort",
                                        );
                                        committable = false;
                                    }
                                }
                                if committable {
                                    if self.change_cnt_on {
                                        self.connection.add_total_changes(
                                            state.n_total_change.load(Ordering::SeqCst),
                                        );
                                    }
                                    state.n_change.load(Ordering::SeqCst)
                                } else {
                                    execute::index_method_abort_statement_all(state);
                                    0
                                }
                            }
                        }
                        _ => {
                            if must_rollback_tx_if_needed {
                                self.rollback_current_txn(pager);
                            }
                            0
                        }
                    };
                    self.connection.set_changes(last_change);
                }
                Some(LimboError::RaiseIgnore) => {
                    tracing::error!(
                        "BUG: RaiseIgnore reached abort() - should be caught by op_program"
                    );
                    debug_assert!(
                        false,
                        "RaiseIgnore should be caught by op_program, not reach abort"
                    );
                }
                // DETACH refuses `main`, `temp`, a name not attached and a database a transaction
                // holds before it changes anything (`Connection::detach_database`), as SQLite
                // 3.54.1's `detachFunc` does; `sqlite3VdbeHalt` rolls back only the statement of
                // such an `OE_Abort` error, so an explicit transaction stays open.
                Some(LimboError::InvalidArgument(_)) if self.stopped_at_detach(state) => {
                    if can_autocommit_now {
                        self.rollback_current_txn(pager);
                    }
                }
                _ => {
                    match state.auto_txn_cleanup {
                        TxnCleanup::RollbackTxn => {
                            if must_rollback_tx_if_needed {
                                self.rollback_current_txn(pager);
                            }
                        }
                        TxnCleanup::RollbackSavepoint => {
                            if can_autocommit_now {
                                self.rollback_current_txn(pager);
                            } else if err.is_none() && !pager.is_checkpointing() {
                                if let Err(end_stmt_err) = state.end_statement(
                                    &self.connection,
                                    pager,
                                    EndStatement::RollbackSavepoint,
                                ) {
                                    capture_abort_error(
                                        &mut abort_error,
                                        end_stmt_err,
                                        "Failed to rollback statement savepoint during abort",
                                    );
                                }
                            }
                        }
                        TxnCleanup::None => {
                            if can_autocommit_now
                                || (!self.connection.get_auto_commit() && err.is_some())
                            {
                                self.rollback_current_txn(pager);
                            }
                        }
                    }
                    if matches!(err, Some(LimboError::Postgres { .. })) && self.change_cnt_on {
                        self.connection.set_changes(0);
                    }
                }
            }
            if (must_rollback_tx_if_needed || inside_explicit_transaction)
                && !keeps_prior_changes
                && self.connection.get_auto_commit()
            {
                if let Err(err) = execute::vtab_rollback_all(&self.connection) {
                    capture_abort_error(
                        &mut abort_error,
                        err,
                        "Failed to rollback virtual tables during abort",
                    );
                }
            }
        }
        if state.uses_subjournal {
            pager.stop_use_subjournal();
            state.uses_subjournal = false;
        }
        state.auto_txn_cleanup = TxnCleanup::None;
        if let Some(err) = abort_error {
            return Err(err);
        }
        Ok(())
    }

    fn rollback_current_txn(&self, pager: &Arc<Pager>) {
        self.connection.rollback_current_txn_state(pager, true);
        self.connection.set_cdc_transaction_id(-1);
    }

    /// Whether the statement stopped at DETACH's call (`translate_detach`).
    fn stopped_at_detach(&self, state: &ProgramState) -> bool {
        let insn = usize::try_from(state.pc)
            .ok()
            .and_then(|pc| self.insns.get(pc));
        matches!(
            insn,
            Some((Insn::Function { func, .. }, _))
                if matches!(func.func, Func::Scalar(ScalarFunc::Detach))
        )
    }

    fn stopped_at_savepoint(&self, state: &ProgramState) -> bool {
        let insn = usize::try_from(state.pc)
            .ok()
            .and_then(|pc| self.insns.get(pc));
        matches!(insn, Some((Insn::Savepoint { .. }, _)))
    }

    /// MVCC sequence operations run in a separate inner tx, which temporarily
    /// replaces the connection's `mv_tx` slot. If a transaction-level conflict
    /// happens while that swap is active, the user transaction lives only in
    /// `saved_outer`, not in `connection.mv_tx`. Roll it back here and clear
    /// `saved_outer` so later statement cleanup cannot restore a transaction
    /// that has already been aborted.
    fn rollback_pending_sequence_outer_tx(&self, state: &mut ProgramState) -> Result<()> {
        let Some(pending) = state.sequence_inner_tx_pending.as_mut() else {
            return Ok(());
        };
        let db = pending.db;
        let (outer_tx_id, _) = pending.saved_outer.take().ok_or_else(|| {
            LimboError::InternalError(
                "sequence conflict rollback had pending inner transaction without saved outer \
                 transaction"
                    .to_string(),
            )
        })?;
        let mv_store = self.connection.mv_store_for_db(db).ok_or_else(|| {
            LimboError::InternalError(
                "sequence inner transaction has no MV store during conflict rollback".to_string(),
            )
        })?;
        let pager = self.connection.get_pager_from_database_index(&db)?;
        if !mv_store.is_tx_rollbackable(outer_tx_id) {
            return Err(LimboError::InternalError(format!(
                "saved sequence outer transaction {outer_tx_id} is not rollbackable during \
                 conflict rollback"
            )));
        }
        {
            let _mutation_guard = self.connection.begin_schema_mutation();
            mv_store.rollback_tx(outer_tx_id, pager, &self.connection, db);
        }
        // `rollback_tx` clears the connection's MVCC tx slot for this db. The caller's
        // generic rollback then has no current tx to inspect, so it will not flip
        // autocommit for us.
        self.connection.auto_commit.store(true, Ordering::SeqCst);
        Ok(())
    }

    pub fn is_trigger_subprogram(&self) -> bool {
        self.trigger.is_some() || self.is_subprogram
    }
}

impl Deref for Program {
    type Target = PreparedProgram;

    fn deref(&self) -> &PreparedProgram {
        &self.prepared
    }
}

#[inline(always)]
fn bump_change_count(count: &AtomicI64) {
    add_to_change_count(count, 1);
}

#[inline(always)]
fn add_to_change_count(count: &AtomicI64, amount: i64) {
    count.store(
        count.load(Ordering::Relaxed).wrapping_add(amount),
        Ordering::Relaxed,
    );
}

/// Split a register slice into an immutable ref and a mutable ref at two distinct indices.
pub(crate) fn split_registers(
    registers: &mut [Register],
    src: usize,
    dst: usize,
) -> (&Register, &mut Register) {
    debug_assert_ne!(src, dst, "split_registers: src and dst must differ");
    if src < dst {
        let (left, right) = registers.split_at_mut(dst);
        (&left[src], &mut right[0])
    } else {
        let (left, right) = registers.split_at_mut(src);
        (&right[0], &mut left[dst])
    }
}

pub fn registers_to_ref_values<'a>(
    registers: &'a [Register],
) -> impl ExactSizeIterator<Item = ValueRef<'a>> + Clone {
    registers.iter().map(|reg| reg.get_value().as_ref())
}

#[instrument(skip(program), level = Level::DEBUG)]
fn trace_insn(program: &Program, addr: InsnReference, insn: &Insn) {
    tracing::trace!(
        "\n{}",
        explain::insn_to_str(
            program,
            addr,
            insn,
            String::new(),
            program.explain.comment_at(addr)
        )
    );
}

pub trait FromValueRow<'a> {
    fn from_value(value: &'a Value) -> Result<Self>
    where
        Self: Sized + 'a;
}

impl<'a> FromValueRow<'a> for i64 {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Numeric(Numeric::Integer(i)) => Ok(*i),
            _ => Err(LimboError::ConversionError("Expected integer value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for f64 {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Numeric(Numeric::Float(f)) => Ok(f64::from(*f)),
            _ => Err(LimboError::ConversionError("Expected integer value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for String {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Text(s) => Ok(s.as_str().to_string()),
            _ => Err(LimboError::ConversionError("Expected text value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for &'a str {
    fn from_value(value: &'a Value) -> Result<Self> {
        match value {
            Value::Text(s) => Ok(s.as_str()),
            _ => Err(LimboError::ConversionError("Expected text value".into())),
        }
    }
}

impl<'a> FromValueRow<'a> for &'a Value {
    fn from_value(value: &'a Value) -> Result<Self> {
        Ok(value)
    }
}

impl Row {
    pub fn get<'a, T: FromValueRow<'a> + 'a>(&'a self, idx: usize) -> Result<T> {
        let value = unsafe {
            self.values
                .add(idx)
                .as_ref()
                .expect("row value pointer should be valid")
        };
        let value = match value {
            Register::Value(value) => value,
            _ => unreachable!("a row should be formed of values only"),
        };
        T::from_value(value)
    }

    pub fn get_value(&self, idx: usize) -> &Value {
        let value = unsafe {
            self.values
                .add(idx)
                .as_ref()
                .expect("row value pointer should be valid")
        };
        match value {
            Register::Value(value) => value,
            _ => unreachable!("a row should be formed of values only"),
        }
    }

    pub fn get_values(&self) -> impl Iterator<Item = &Value> {
        let values = unsafe { std::slice::from_raw_parts(self.values, self.count) };
        // This should be ownedvalues
        // TODO: add check for this
        values.iter().map(|v| v.get_value())
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// Extension trait for `ValueIterator` that allows writing directly to a `Register`
/// without allocating intermediate `ValueRef` values.
pub trait ValueIteratorExt {
    /// Skips `n` elements and writes the value directly to the register.
    /// Returns `Some(Ok(()))` on success, `Some(Err(...))` on parse error,
    /// or `None` if there are fewer than `n+1` elements.
    fn nth_into_register(&mut self, n: usize, dest: &mut Register) -> Option<Result<()>>;

    /// Skips `skip` elements, then decodes one value into each register of `dests` in order.
    /// Returns the number of registers filled, which is less than `dests.len()` when the record
    /// has fewer elements; registers past the returned count are left untouched.
    fn decode_into_registers_after(&mut self, skip: usize, dests: &mut [Register])
        -> Result<usize>;
}

impl<'a> ValueIteratorExt for crate::types::ValueIterator<'a> {
    #[inline(always)]
    fn nth_into_register(&mut self, n: usize, dest: &mut Register) -> Option<Result<()>> {
        let mut header = self.header_section_ref();
        let mut data = self.data_section_ref();

        if let Err(e) = skip_serial_types(&mut header, &mut data, n) {
            return Some(Err(e));
        }
        if header.is_empty() {
            return None;
        }

        let serial_type = match read_serial_type(&mut header) {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        // Update iterator state
        self.set_header_section(header);
        let result = decode_serial_type_into_register(serial_type, &mut data, dest);
        self.set_data_section(data);
        Some(result)
    }

    /// The header and data positions live in locals for the whole range and
    /// go back into the iterator once at the end: written back per column,
    /// they cost four stores for every value of every row.
    #[inline(always)]
    fn decode_into_registers_after(
        &mut self,
        skip: usize,
        dests: &mut [Register],
    ) -> Result<usize> {
        let mut header = self.header_section_ref();
        let mut data = self.data_section_ref();
        skip_serial_types(&mut header, &mut data, skip)?;
        let mut decoded = 0;
        for dest in dests.iter_mut() {
            if header.is_empty() {
                break;
            }
            let serial_type = read_serial_type(&mut header)?;
            decode_serial_type_into_register(serial_type, &mut data, dest)?;
            decoded += 1;
        }
        self.set_header_section(header);
        self.set_data_section(data);
        Ok(decoded)
    }
}

/// Advance `header` and `data` past `n` serial types, stopping early if the header is shorter than
/// expected.
///
/// If the header is short, returns `Ok(())` with an empty `header`.
#[inline(always)]
fn skip_serial_types(header: &mut &[u8], data: &mut &[u8], n: usize) -> Result<()> {
    use crate::types::get_serial_type_size;
    let mut data_sum = 0;
    for _ in 0..n {
        if header.is_empty() {
            break;
        }
        let serial_type = read_serial_type(header)?;
        data_sum += get_serial_type_size(serial_type)?;
    }
    if data_sum > data.len() {
        return Err(LimboError::Corrupt(
            "Data section too small for indicated serial type size".into(),
        ));
    }
    *data = &data[data_sum..];
    Ok(())
}

/// Reads the serial type at the front of `header` and moves past it.
#[inline(always)]
fn read_serial_type(header: &mut &[u8]) -> Result<u64> {
    let bytes = *header;
    if let Some((first, rest)) = bytes.split_first() {
        if *first < 0x80 {
            *header = rest;
            return Ok(u64::from(*first));
        }
    }
    let (serial_type, rest) = split_varint(bytes)?;
    *header = rest;
    Ok(serial_type)
}

/// Puts a TEXT value in a register that does not hold text yet.
#[cold]
#[inline(never)]
fn start_text_register(dest: &mut Register, text_data: &[u8]) -> Result<()> {
    use crate::types::Text;
    let text_str = crate::storage::sqlite3_ondisk::read_text(text_data)?;
    dest.set_text(Text::new(text_str.to_string()))
}

/// Puts a BLOB value in a register that does not hold a blob yet.
#[cold]
#[inline(never)]
fn start_blob_register(dest: &mut Register, blob_data: &[u8]) -> Result<()> {
    crate::with_value_blob_allocation_site!(RecordDecode, {
        let blob = crate::types::value_blob_from_slice(blob_data)?;
        dest.set_blob(blob)
    })
}

/// Decodes the value of `serial_type` at the front of `data` into `dest`
/// and moves `data` past it.
#[inline(always)]
fn decode_serial_type_into_register(
    serial_type: u64,
    data: &mut &[u8],
    dest: &mut Register,
) -> Result<()> {
    use crate::types::Extendable;
    match serial_type {
        // NULL
        0 => {
            dest.set_null();
        }
        // I8
        1 => {
            if unlikely(data.is_empty()) {
                return Err(LimboError::Corrupt("Invalid 1-byte int".into()));
            }
            dest.set_int(data[0] as i8 as i64);
            *data = &data[1..];
        }
        // I16
        2 => {
            if unlikely(data.len() < 2) {
                return Err(LimboError::Corrupt("Invalid 2-byte int".into()));
            }
            dest.set_int(i16::from_be_bytes([data[0], data[1]]) as i64);
            *data = &data[2..];
        }
        // I24
        3 => {
            if unlikely(data.len() < 3) {
                return Err(LimboError::Corrupt("Invalid 3-byte int".into()));
            }
            let sign_extension = if data[0] <= 0x7F { 0 } else { 0xFF };
            dest.set_int(i32::from_be_bytes([sign_extension, data[0], data[1], data[2]]) as i64);
            *data = &data[3..];
        }
        // I32
        4 => {
            if unlikely(data.len() < 4) {
                return Err(LimboError::Corrupt("Invalid 4-byte int".into()));
            }
            dest.set_int(i32::from_be_bytes([data[0], data[1], data[2], data[3]]) as i64);
            *data = &data[4..];
        }
        // I48
        5 => {
            if unlikely(data.len() < 6) {
                return Err(LimboError::Corrupt("Invalid 6-byte int".into()));
            }
            let sign_extension = if data[0] <= 0x7F { 0 } else { 0xFF };
            dest.set_int(i64::from_be_bytes([
                sign_extension,
                sign_extension,
                data[0],
                data[1],
                data[2],
                data[3],
                data[4],
                data[5],
            ]));
            *data = &data[6..];
        }
        // I64
        6 => {
            if unlikely(data.len() < 8) {
                return Err(LimboError::Corrupt("Invalid 8-byte int".into()));
            }
            dest.set_int(i64::from_be_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]));
            *data = &data[8..];
        }
        // F64
        7 => {
            if unlikely(data.len() < 8) {
                return Err(LimboError::Corrupt("Invalid 8-byte float".into()));
            }
            let val = f64::from_be_bytes([
                data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
            ]);
            if let Some(nn) = NonNan::new(val) {
                dest.set_float(nn);
            } else {
                dest.set_null();
            }
            *data = &data[8..];
        }
        // CONST_INT0
        8 => {
            dest.set_int(0);
        }
        // CONST_INT1
        9 => {
            dest.set_int(1);
        }
        // Reserved
        10 | 11 => {
            mark_unlikely();
            return Err(LimboError::Corrupt(format!(
                "Reserved serial type: {serial_type}"
            )));
        }
        // BLOB (n >= 12 && n & 1 == 0)
        n if n >= 12 && n & 1 == 0 => crate::with_value_blob_allocation_site!(RecordDecode, {
            let content_size = ((n - 12) / 2) as usize;
            if unlikely(data.len() < content_size) {
                return Err(LimboError::Corrupt("Invalid Blob value".into()));
            }
            let blob_data = &data[..content_size];
            match dest {
                Register::Value(Value::Blob(existing_blob)) => {
                    existing_blob.do_extend(&blob_data)?;
                }
                _ => start_blob_register(dest, blob_data)?,
            }
            *data = &data[content_size..];
        }),
        // TEXT (n >= 13 && n & 1 == 1)
        n if n >= 13 && n & 1 == 1 => {
            let content_size = ((n - 13) / 2) as usize;
            if unlikely(data.len() < content_size) {
                return Err(LimboError::Corrupt("Invalid Text value".into()));
            }
            let text_data = &data[..content_size];
            match dest {
                Register::Value(Value::Text(existing_text)) => {
                    existing_text.replace_with_bytes(text_data)?;
                }
                _ => start_text_register(dest, text_data)?,
            }
            *data = &data[content_size..];
        }
        _ => {
            mark_unlikely();
            return Err(LimboError::Corrupt(format!(
                "Invalid serial type: {serial_type}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ConnectOpts;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    #[test]
    fn w4_b1b_writes_unsealed_single_key_requires_halting_body_end() {
        let mk_program = |body_last: Insn| -> Vec<(Insn, usize)> {
            vec![
                (
                    Insn::Init {
                        target_pc: BranchOffset::Offset(6),
                    },
                    0,
                ),
                (
                    Insn::OpenWrite {
                        cursor_id: 0,
                        root_page: insn::RegisterOrLiteral::Literal(2),
                        db: 0,
                    },
                    0,
                ),
                (
                    Insn::SeekRowid {
                        cursor_id: 0,
                        src_reg: 1,
                        target_pc: BranchOffset::Offset(5),
                    },
                    0,
                ),
                (
                    Insn::Delete {
                        cursor_id: 0,
                        table_name: "t".into(),
                        is_part_of_update: false,
                    },
                    0,
                ),
                (Insn::Close { cursor_id: 0 }, 0),
                (body_last, 0),
                (
                    Insn::Transaction {
                        db: 0,
                        tx_mode: crate::TransactionMode::Write,
                        schema_cookie: 1,
                    },
                    0,
                ),
                (
                    Insn::Goto {
                        target_pc: BranchOffset::Offset(1),
                    },
                    0,
                ),
            ]
        };

        let halting = mk_program(Insn::Halt {
            err_code: 0,
            description: String::new(),
            on_error: None,
            description_reg: None,
        });
        assert!(
            writes_unsealed_single_key(&halting),
            "forward-only single-key RMW ending in Halt before init_pc must qualify"
        );

        let fallthrough_noop = mk_program(Insn::Noop);
        assert!(
            !writes_unsealed_single_key(&fallthrough_noop),
            "synthetic body ending in Noop must be rejected so it cannot fall through into init_pc -> Goto(1)"
        );

        let fallthrough_close = mk_program(Insn::Close { cursor_id: 0 });
        assert!(
            !writes_unsealed_single_key(&fallthrough_close),
            "synthetic body ending in Close must be rejected so it cannot fall through into init_pc -> Goto(1)"
        );
    }

    #[test]
    fn change_count_increment_matches_atomic_wraparound() {
        let expected = AtomicI64::new(i64::MAX);
        expected.fetch_add(1, Ordering::Relaxed);
        let expected = expected.load(Ordering::Relaxed);

        let actual = AtomicI64::new(i64::MAX);
        bump_change_count(&actual);

        assert_eq!(actual.load(Ordering::Relaxed), expected);
    }

    #[test]
    fn program_step_conversion_preserves_error_allocation() {
        let err = Box::new(LimboError::InternalError("test error".into()));
        let original = std::ptr::from_ref(err.as_ref());
        let result: Result<StepResult, Box<LimboError>> = ProgramStep::Error(err).into();
        let returned = result.unwrap_err();
        assert_eq!(std::ptr::from_ref(returned.as_ref()), original);
        assert!(matches!(*returned, LimboError::InternalError(ref msg) if msg == "test error"));
    }

    #[test]
    fn normal_step_preserves_execution_state_with_and_without_tracing() {
        for trace in [false, true] {
            let io = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            conn.set_vdbe_trace(trace);
            let mut stmt = conn.prepare("SELECT 1 UNION ALL SELECT 2").unwrap();
            assert_eq!(stmt.execution_state(), ProgramExecutionState::Init);
            assert!(matches!(stmt.step().unwrap(), StepResult::Row));
            assert_eq!(stmt.execution_state(), ProgramExecutionState::Running);
            assert!(matches!(stmt.step().unwrap(), StepResult::Row));
            assert!(matches!(stmt.step().unwrap(), StepResult::Done));
            assert_eq!(stmt.execution_state(), ProgramExecutionState::Done);

            let mut stmt = conn.prepare("SELECT abs(-9223372036854775808)").unwrap();
            assert!(matches!(stmt.step(), Err(LimboError::IntegerOverflow)));
            assert_eq!(stmt.execution_state(), ProgramExecutionState::Failed);

            conn.set_progress_handler(1, Some(Box::new(|| true)));
            let mut stmt = conn.prepare("WITH RECURSIVE t(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM t WHERE x<1000) SELECT sum(x) FROM t").unwrap();
            assert!(matches!(stmt.step().unwrap(), StepResult::Interrupt));
            assert_eq!(stmt.execution_state(), ProgramExecutionState::Interrupted);
        }
    }

    /// Amphora bug 68a308b7: every runner reports an interrupted statement as an interrupt, never
    /// as busy, which is another connection's activity (sqlite.org/rescode.html: SQLITE_INTERRUPT,
    /// SQLITE_BUSY). Do: with a progress handler that interrupts at its first check, run a long
    /// statement through each runner; then, checking every 1,000 instructions, fire a trigger whose
    /// body is long, so its subprogram is the one interrupted. Expect: LimboError::Interrupt from
    /// each.
    #[test]
    fn runners_and_triggers_report_an_interrupt_as_one() {
        const LONG: &str = "WITH RECURSIVE t(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM t WHERE x<100000) SELECT sum(x) FROM t";
        let io = Arc::new(crate::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE big(x)").unwrap();
        conn.execute("INSERT INTO big WITH RECURSIVE t(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM t WHERE x<1000) SELECT x FROM t").unwrap();
        conn.execute("CREATE TABLE fired(x)").unwrap();
        conn.execute("CREATE TABLE log(x)").unwrap();
        conn.execute("CREATE TRIGGER long_body AFTER INSERT ON fired BEGIN INSERT INTO log SELECT a.x FROM big a, big b; END").unwrap();
        let (mut ignored, mut collected) =
            (conn.prepare(LONG).unwrap(), conn.prepare(LONG).unwrap());
        let mut insert = conn.prepare("INSERT INTO fired VALUES (1)").unwrap();

        conn.set_progress_handler(1, Some(Box::new(|| true)));
        assert!(matches!(
            ignored.run_ignore_rows(),
            Err(LimboError::Interrupt)
        ));
        assert!(matches!(
            collected.run_collect_rows(),
            Err(LimboError::Interrupt)
        ));
        assert!(matches!(
            conn.prepare_execute_batch(LONG),
            Err(LimboError::Interrupt)
        ));
        assert!(matches!(
            conn.pragma("table_info", "'fired'"),
            Err(LimboError::Interrupt)
        ));

        conn.set_progress_handler(1000, Some(Box::new(|| true)));
        assert!(matches!(
            insert.run_ignore_rows(),
            Err(LimboError::Interrupt)
        ));
    }

    #[test]
    fn active_opcode_helpers_initialize_defaults() {
        let mut state = ProgramState::new(1, 0);

        assert!(matches!(state.active_op_state.state, ActiveOpState::None));
        assert!(matches!(
            state.active_op_state.column(),
            OpColumnState::Start
        ));
        state.active_op_state.clear();
        assert!(state.active_op_state.parse_schema().is_none());
    }

    /// Builds a record payload holding one TEXT value of `value`.
    fn one_text_record(value: &[u8]) -> Vec<u8> {
        use crate::storage::sqlite3_ondisk::write_varint_to_vec;
        let mut header_body = Vec::new();
        write_varint_to_vec(13 + 2 * value.len() as u64, &mut header_body);
        let mut payload = Vec::new();
        write_varint_to_vec(header_body.len() as u64 + 1, &mut payload);
        payload.extend_from_slice(&header_body);
        payload.extend_from_slice(value);
        payload
    }

    fn decode_one_text(payload: &[u8], destination: &mut Register) -> Result<()> {
        let mut iterator = crate::types::ValueIterator::new(payload)?;
        iterator
            .nth_into_register(0, destination)
            .expect("record contains one value")
    }

    fn register_text(destination: &Register) -> &str {
        match destination {
            Register::Value(Value::Text(text)) => text.as_str(),
            other => panic!("expected text, got {other:?}"),
        }
    }

    #[test]
    fn text_decode_into_a_reused_register_keeps_every_length() {
        let mut destination = Register::Value(Value::Null);
        // Grow the buffer first so later values take the reuse path.
        let long: Vec<u8> = (0..80usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&long), &mut destination).unwrap();
        assert_eq!(register_text(&destination).len(), 80);

        for len in 0..=80usize {
            let value: Vec<u8> = (0..len).map(|i| b'A' + (i % 26) as u8).collect();
            decode_one_text(&one_text_record(&value), &mut destination).unwrap();
            assert_eq!(
                register_text(&destination).as_bytes(),
                value.as_slice(),
                "length {len}"
            );
        }
    }

    #[test]
    fn text_decode_into_a_reused_register_keeps_multibyte_utf8() {
        let mut destination = Register::Value(Value::Null);
        let long: Vec<u8> = (0..80usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&long), &mut destination).unwrap();

        for value in [
            "é",
            "héllo",
            "日本語",
            "\u{1F600}",
            "aé",
            "ααααααααα",
            "ααααααααααααααααααααααααααααααααααα",
        ] {
            decode_one_text(&one_text_record(value.as_bytes()), &mut destination).unwrap();
            assert_eq!(register_text(&destination), value);
        }
    }

    #[test]
    fn text_decode_reads_a_serial_type_that_needs_two_varint_bytes() {
        let mut destination = Register::Value(Value::Null);
        let value: Vec<u8> = (0..200usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&value), &mut destination).unwrap();
        assert_eq!(register_text(&destination).as_bytes(), value.as_slice());

        decode_one_text(&one_text_record(b"short"), &mut destination).unwrap();
        assert_eq!(register_text(&destination), "short");
    }

    #[test]
    fn text_decode_rejects_invalid_utf8_and_leaves_the_register_usable() {
        let mut destination = Register::Value(Value::Null);
        let long: Vec<u8> = (0..80usize).map(|i| b'a' + (i % 26) as u8).collect();
        decode_one_text(&one_text_record(&long), &mut destination).unwrap();

        let short_invalid = [0xff, 0xfe];
        let long_invalid = [0xff; 20];
        for invalid in [&short_invalid[..], &long_invalid[..]] {
            let result = decode_one_text(&one_text_record(invalid), &mut destination);
            assert!(
                matches!(
                    result,
                    Err(LimboError::Corrupt(ref message))
                        if message == "TEXT value contains invalid UTF-8"
                ),
                "unexpected result: {result:?}"
            );
            let _ = register_text(&destination);
        }
        decode_one_text(&one_text_record(b"ok"), &mut destination).unwrap();
        assert_eq!(register_text(&destination), "ok");
    }

    #[test]
    fn nth_into_register_rejects_invalid_utf8_text() {
        let payload = [2, 15, 0xff];
        let mut iterator = crate::types::ValueIterator::new(&payload).unwrap();
        let mut destination = Register::Value(Value::Null);

        let result = iterator
            .nth_into_register(0, &mut destination)
            .expect("record contains one value");

        assert!(
            matches!(
                result,
                Err(LimboError::Corrupt(ref message))
                    if message == "TEXT value contains invalid UTF-8"
            ),
            "unexpected result: {result:?}"
        );
    }

    #[test]
    fn active_opcode_helpers_reject_mismatched_resumes() {
        let mut state = ProgramState::new(1, 0);
        *state.active_op_state.column() = OpColumnState::GetColumn;

        let panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = state.active_op_state.parse_schema();
        }));
        assert!(panic.is_err(), "mismatched opcode resume should panic");
    }

    #[test]
    fn seek_state_is_independent_from_active_opcode_slot() {
        let mut state = ProgramState::new(1, 0);

        *state.active_op_state.insert() = OpInsertState {
            sub_state: OpInsertSubState::Seek,
            has_dependent_views: false,
            skip_on: false,
            skip_installs: 0,
            old_record: None,
            is_noop_update: false,
        };
        state.seek_state = OpSeekState::MoveLast;

        assert!(matches!(
            state.active_op_state.insert().sub_state,
            OpInsertSubState::Seek
        ));
        assert!(matches!(state.seek_state, OpSeekState::MoveLast));
    }

    #[test]
    fn register_try_clone_copies_values_and_records() {
        let record_values = [Value::from_i64(1), Value::build_text("record payload")];
        let registers = [
            Register::Value(Value::build_text("value")),
            Register::Record(
                ImmutableRecord::from_values(&record_values, record_values.len()).unwrap(),
            ),
        ];

        for source in registers {
            assert_eq!(source.try_clone().unwrap(), source);
        }
    }

    #[test]
    fn register_try_clone_from_reuses_matching_allocations() {
        use crate::types::Text;

        let src = Register::Value(Value::Text(Text::new(String::from("short"))));
        let mut dst = Register::Value(Value::Text(Text::new(String::from(
            "a destination string with plenty of capacity",
        ))));
        let ptr = match &dst {
            Register::Value(Value::Text(t)) => t.as_str().as_ptr(),
            _ => unreachable!(),
        };
        dst.try_clone_from(&src).unwrap();
        assert_eq!(dst, src);
        match &dst {
            Register::Value(Value::Text(t)) => assert_eq!(t.as_str().as_ptr(), ptr),
            _ => unreachable!(),
        }

        let src_values = [Value::from_i64(1), Value::build_text("record payload")];
        let src =
            Register::Record(ImmutableRecord::from_values(&src_values, src_values.len()).unwrap());
        let large_values = [Value::build_text(
            "a much longer record payload that dwarfs the source record",
        )];
        let mut dst = Register::Record(
            ImmutableRecord::from_values(&large_values, large_values.len()).unwrap(),
        );
        let ptr = match &dst {
            Register::Record(record) => record.get_payload().as_ptr(),
            _ => unreachable!(),
        };
        dst.try_clone_from(&src).unwrap();
        assert_eq!(dst, src);
        match &dst {
            Register::Record(record) => assert_eq!(record.get_payload().as_ptr(), ptr),
            _ => unreachable!(),
        }
    }

    #[test]
    fn register_take_buf_recycles_record_allocations() {
        let values = [Value::build_text("some record payload")];
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
        let capacity = record.as_blob().capacity();
        let ptr = record.get_payload().as_ptr();

        let mut register = Register::Record(record);
        let rebuilt = ImmutableRecord::build(&values, register.take_buf()).unwrap();
        assert!(register.is_null());
        assert_eq!(rebuilt.as_blob().capacity(), capacity);
        assert_eq!(rebuilt.get_payload().as_ptr(), ptr);
    }

    #[test]
    fn register_try_clone_value_from_reuses_value_slot() {
        let value = Value::build_text(String::from("payload"));
        let mut register = Register::Value(Value::build_text(String::from(
            "existing buffer with plenty of capacity to reuse",
        )));
        let ptr = match &register {
            Register::Value(Value::Text(text)) => text.as_str().as_ptr(),
            _ => unreachable!(),
        };

        register.try_clone_value_from(&value).unwrap();
        assert_eq!(register, Register::Value(value));
        match &register {
            Register::Value(Value::Text(text)) => assert_eq!(text.as_str().as_ptr(), ptr),
            _ => unreachable!(),
        }
    }
}

/// Shuttle tests for validating the `unsafe impl Send + Sync for ProgramState` safety claims.
///
/// The safety claims are:
/// 1. `Row` contains a `*const Register` pointing into `ProgramState.registers`
/// 2. Only immutable references (`&Row`) are given out via `result_row.as_ref()`
/// 3. `result_row` is invalidated (via `.take()`) at the start of each step iteration
///
/// These tests verify that the implementation correctly upholds these invariants
/// under concurrent access patterns.

#[cfg(all(shuttle, test))]
mod shuttle_tests {
    use super::*;
    use crate::sync::Arc;
    use crate::thread;
    use crate::types::Value;

    /// Creates a minimal ProgramState for testing.
    fn create_test_state(num_registers: usize, num_cursors: usize) -> ProgramState {
        ProgramState::new(num_registers, num_cursors)
    }

    /// Test that ProgramState can be safely sent between threads.
    /// This validates the `unsafe impl Send for ProgramState` claim.
    #[test]
    fn shuttle_program_state_send() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Write some data to registers
                state.registers[0].set_int(42);
                state.registers[1].set_text(Text::new("test".to_string()));

                // Send state to another thread
                let handle = thread::spawn(move || {
                    // Verify data is intact after send
                    assert!(matches!(
                        &state.registers[0],
                        Register::Value(Value::Numeric(Numeric::Integer(42)))
                    ));
                    if let Register::Value(Value::Text(t)) = &state.registers[1] {
                        assert_eq!(t.as_str(), "test");
                    } else {
                        panic!("Expected text value");
                    }

                    // Modify in new thread
                    state.registers[2].set_int(100);
                    state
                });

                let state = handle.join().unwrap();
                assert!(matches!(
                    &state.registers[2],
                    Register::Value(Value::Numeric(Numeric::Integer(100)))
                ));
            },
            1000,
        );
    }

    /// Test that ProgramState with a set result_row can be safely sent.
    /// The Row contains a raw pointer that must remain valid after the send.
    #[test]
    fn shuttle_program_state_send_with_row() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Set up registers with test data
                state.registers[0].set_int(1);
                state.registers[1].set_int(2);
                state.registers[2].set_int(3);

                // Create a result_row pointing to registers
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 3,
                });

                // Send to another thread - the pointer must remain valid
                // because it points to memory owned by state (the registers Vec)
                let handle = thread::spawn(move || {
                    // The row pointer should still be valid because registers moved with state
                    if let Some(row) = &state.result_row {
                        assert_eq!(row.len(), 3);
                        // Read through the pointer - this validates the pointer is still valid
                        let val = row.get::<i64>(0).unwrap();
                        assert_eq!(val, 1);
                        let val = row.get::<i64>(1).unwrap();
                        assert_eq!(val, 2);
                        let val = row.get::<i64>(2).unwrap();
                        assert_eq!(val, 3);
                    } else {
                        panic!("Expected result_row to be set");
                    }
                    state
                });

                let _ = handle.join().unwrap();
            },
            1000,
        );
    }

    /// Test concurrent reads of result_row through shared reference.
    /// This validates the `unsafe impl Sync for ProgramState` claim for read access.
    #[test]
    fn shuttle_program_state_sync_concurrent_reads() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Set up registers
                state.registers[0].set_int(42);
                state.registers[1].set_int(43);

                // Create result_row
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 2,
                });

                let state = Arc::new(state);
                let state2 = Arc::clone(&state);
                let state3 = Arc::clone(&state);

                // Multiple threads reading concurrently
                let h1 = thread::spawn(move || {
                    if let Some(row) = &state.result_row {
                        let val = row.get::<i64>(0).unwrap();
                        assert_eq!(val, 42);
                    }
                });

                let h2 = thread::spawn(move || {
                    if let Some(row) = &state2.result_row {
                        let val = row.get::<i64>(1).unwrap();
                        assert_eq!(val, 43);
                    }
                });

                let h3 = thread::spawn(move || {
                    if let Some(row) = &state3.result_row {
                        assert_eq!(row.len(), 2);
                    }
                });

                h1.join().unwrap();
                h2.join().unwrap();
                h3.join().unwrap();
            },
            1000,
        );
    }

    /// Test that Row values read through the pointer are consistent.
    /// Multiple threads reading the same row values should see the same data.
    #[test]
    fn shuttle_row_pointer_consistency() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Set up registers with distinct values
                for i in 0..5 {
                    state.registers[i].set_int(i as i64 * 10);
                }

                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 5,
                });

                let state = Arc::new(state);
                let mut handles = vec![];

                for _ in 0..4 {
                    let state_clone = Arc::clone(&state);
                    let h = thread::spawn(move || {
                        if let Some(row) = &state_clone.result_row {
                            // All threads should see the same values
                            for i in 0..5 {
                                let val = row.get::<i64>(i).unwrap();
                                assert_eq!(val, i as i64 * 10);
                            }
                        }
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }

    /// Test the result_row invalidation pattern.
    /// When result_row is taken (invalidated), concurrent reads should not see stale data.
    /// This simulates the pattern used in `normal_step()` where `result_row.take()` is called.
    #[test]
    fn shuttle_result_row_invalidation() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                state.registers[0].set_int(100);
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 1,
                });

                // Simulate the invalidation pattern from normal_step
                // In real code, this requires &mut self, so there's no concurrent access
                let taken_row = state.result_row.take();

                // After take(), result_row should be None
                assert!(state.result_row.is_none());

                // The taken row still holds valid data (until dropped)
                if let Some(row) = taken_row {
                    let val = row.get::<i64>(0).unwrap();
                    assert_eq!(val, 100);
                }
            },
            1000,
        );
    }

    /// Test register modification after row invalidation.
    /// This validates that modifying registers after take() is safe.
    #[test]
    fn shuttle_register_modification_after_invalidation() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                state.registers[0].set_int(1);
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 1,
                });

                // Invalidate row (simulating what normal_step does)
                let _ = state.result_row.take();

                // Now safe to modify registers
                state.registers[0].set_int(999);

                // Create new row pointing to modified registers
                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 1,
                });

                // New row should see new value
                if let Some(row) = &state.result_row {
                    let val = row.get::<i64>(0).unwrap();
                    assert_eq!(val, 999);
                }
            },
            1000,
        );
    }

    /// Test sequential send-receive pattern (simulating async task scheduling).
    /// ProgramState is moved between threads in a producer-consumer pattern.
    #[test]
    fn shuttle_sequential_thread_transfer() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);
                state.registers[0].set_int(0);

                // Thread 1: increment
                let h1 = thread::spawn(move || {
                    if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                        &state.registers[0]
                    {
                        state.registers[0].set_int(v + 1);
                    }
                    state
                });

                let mut state = h1.join().unwrap();

                // Thread 2: increment
                let h2 = thread::spawn(move || {
                    if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                        &state.registers[0]
                    {
                        state.registers[0].set_int(v + 1);
                    }
                    state
                });

                let mut state = h2.join().unwrap();

                // Thread 3: increment
                let h3 = thread::spawn(move || {
                    if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                        &state.registers[0]
                    {
                        state.registers[0].set_int(v + 1);
                    }
                    state
                });

                let state = h3.join().unwrap();

                // Final value should be 3
                assert!(matches!(
                    &state.registers[0],
                    Register::Value(Value::Numeric(Numeric::Integer(3)))
                ));
            },
            1000,
        );
    }

    /// Test that ProgramState can be wrapped in Arc for shared ownership.
    /// This is the typical pattern for concurrent database operations.
    #[test]
    fn shuttle_arc_wrapped_state() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                // Initialize with test data
                for i in 0..5 {
                    state.registers[i].set_int(i as i64);
                }

                let state = Arc::new(state);
                let mut handles = vec![];

                // Multiple threads reading registers through Arc
                for thread_id in 0u8..4 {
                    let state_clone = Arc::clone(&state);
                    let h = thread::spawn(move || {
                        // Each thread reads all registers
                        for i in 0..5 {
                            if let Register::Value(Value::Numeric(Numeric::Integer(v))) =
                                &state_clone.registers[i]
                            {
                                assert_eq!(*v, i as i64);
                            }
                        }
                        thread_id
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }

    /// Test Row::get_values iterator under concurrent access.
    #[test]
    fn shuttle_row_get_values_concurrent() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(10, 2);

                state.registers[0].set_int(10);
                state.registers[1].set_int(20);
                state.registers[2].set_int(30);

                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 3,
                });

                let state = Arc::new(state);
                let state2 = Arc::clone(&state);

                let h1 = thread::spawn(move || {
                    if let Some(row) = &state.result_row {
                        let values: Vec<_> = row.get_values().collect();
                        assert_eq!(values.len(), 3);
                    }
                });

                let h2 = thread::spawn(move || {
                    if let Some(row) = &state2.result_row {
                        let mut sum = 0i64;
                        for val in row.get_values() {
                            if let Value::Numeric(Numeric::Integer(i)) = val {
                                sum += i;
                            }
                        }
                        assert_eq!(sum, 60); // 10 + 20 + 30
                    }
                });

                h1.join().unwrap();
                h2.join().unwrap();
            },
            1000,
        );
    }

    /// Stress test: Many threads reading from shared ProgramState.
    #[test]
    fn shuttle_stress_concurrent_reads() {
        shuttle::check_random(
            || {
                let mut state = create_test_state(20, 2);

                // Fill registers with identifiable data
                for i in 0..20 {
                    state.registers[i].set_int(i as i64 * 100);
                }

                state.result_row = Some(Row {
                    values: &state.registers[0] as *const Register,
                    count: 20,
                });

                let state = Arc::new(state);
                let mut handles = vec![];

                for thread_id in 0..6u8 {
                    let state_clone = Arc::clone(&state);
                    let h = thread::spawn(move || {
                        // Each thread reads different parts
                        let start = (thread_id as usize * 3) % 20;
                        if let Some(row) = &state_clone.result_row {
                            for i in 0..3 {
                                let idx = (start + i) % row.len();
                                let val = row.get::<i64>(idx).unwrap();
                                assert_eq!(val, idx as i64 * 100);
                            }
                        }
                        thread_id
                    });
                    handles.push(h);
                }

                for h in handles {
                    h.join().unwrap();
                }
            },
            1000,
        );
    }
}
