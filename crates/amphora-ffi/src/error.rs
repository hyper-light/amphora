//! The one error every FFI call returns: what kind of failure it is (which a binding turns into a
//! typed exception or error class), its PostgreSQL SQLSTATE, a message, and the conflicting key
//! when there is one. Nothing here panics or unwinds: every [`Refusal`] and [`LimboError`] maps to
//! a value.
//!
//! SQLSTATEs are PostgreSQL 19's (`vendor/postgres/src/backend/utils/errcodes.txt`, REL_19_0).

use std::fmt;

use amphora_api::Refusal;
use amphora_engine::{CompletionError, LimboError};

/// What a caller can do about a failure; each binding maps one kind to one exception or error
/// class.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FfiErrorKind {
    /// The handle names no open object: it was closed, reclaimed after its idle lease ran out, or
    /// never issued.
    Closed,
    /// A bounded table, queue, batch or memory budget is full.
    MemoryBudget,
    /// The transaction lost to a concurrent one; running it again can succeed.
    Serialization,
    /// A write's condition failed: the row is at another revision ([`FfiError::conflict_key`]).
    Conflict,
    /// Another holds a lock this needs.
    Busy,
    /// The deadline elapsed; a submitted transaction may still commit.
    Timeout,
    /// The statement was interrupted.
    Interrupted,
    /// Whether the commit took effect is unknown; reconcile before running it again.
    UnknownOutcome,
    /// A value or request is over a limit.
    TooLarge,
    /// The replica is not the leader.
    NotLeader,
    /// The replica is fenced.
    Fenced,
    /// The store can't be reached.
    Unavailable,
    /// The database is read-only.
    ReadOnly,
    /// The store or disk holds all it can.
    StorageFull,
    /// The revision asked for is older than the compaction horizon.
    Compacted,
    /// The revision asked for is ahead of the head.
    Ahead,
    /// The snapshot the read began on was taken back; reading again begins on a newer one.
    SnapshotTooOld,
    /// A constraint refused the change.
    Constraint,
    /// A trigger's `RAISE` refused the change.
    Raised,
    /// An argument, value or encoding is invalid.
    InvalidInput,
    /// The statement is invalid: its syntax, names or plan.
    InvalidStatement,
    /// The schema changed under a prepared statement; prepare it again.
    SchemaChanged,
    /// The transaction is in a state that refuses the operation.
    TransactionState,
    /// Stored data is corrupt.
    Corrupt,
    /// The operating system's I/O failed.
    Io,
    /// The feature is not supported.
    Unsupported,
    /// Amphora failed internally.
    Internal,
}

/// PostgreSQL 19 SQLSTATEs (errcodes.txt).
pub mod sqlstate {
    pub const CONNECTION_DOES_NOT_EXIST: [u8; 5] = *b"08003";
    pub const CONNECTION_FAILURE: [u8; 5] = *b"08006";
    pub const TRANSACTION_RESOLUTION_UNKNOWN: [u8; 5] = *b"08007";
    pub const FEATURE_NOT_SUPPORTED: [u8; 5] = *b"0A000";
    pub const DATA_EXCEPTION: [u8; 5] = *b"22000";
    pub const NUMERIC_VALUE_OUT_OF_RANGE: [u8; 5] = *b"22003";
    pub const NULL_VALUE_NOT_ALLOWED: [u8; 5] = *b"22004";
    pub const INVALID_DATETIME_FORMAT: [u8; 5] = *b"22007";
    pub const SEQUENCE_GENERATOR_LIMIT_EXCEEDED: [u8; 5] = *b"2200H";
    pub const INVALID_PARAMETER_VALUE: [u8; 5] = *b"22023";
    pub const INVALID_TEXT_REPRESENTATION: [u8; 5] = *b"22P02";
    pub const INTEGRITY_CONSTRAINT_VIOLATION: [u8; 5] = *b"23000";
    pub const NOT_NULL_VIOLATION: [u8; 5] = *b"23502";
    pub const FOREIGN_KEY_VIOLATION: [u8; 5] = *b"23503";
    pub const UNIQUE_VIOLATION: [u8; 5] = *b"23505";
    pub const CHECK_VIOLATION: [u8; 5] = *b"23514";
    pub const INVALID_TRANSACTION_STATE: [u8; 5] = *b"25000";
    pub const ACTIVE_SQL_TRANSACTION: [u8; 5] = *b"25001";
    pub const READ_ONLY_SQL_TRANSACTION: [u8; 5] = *b"25006";
    pub const IN_FAILED_SQL_TRANSACTION: [u8; 5] = *b"25P02";
    pub const EXTERNAL_ROUTINE_EXCEPTION: [u8; 5] = *b"38000";
    pub const SERIALIZATION_FAILURE: [u8; 5] = *b"40001";
    pub const SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION: [u8; 5] = *b"42000";
    pub const SYNTAX_ERROR: [u8; 5] = *b"42601";
    pub const DATATYPE_MISMATCH: [u8; 5] = *b"42804";
    pub const DISK_FULL: [u8; 5] = *b"53100";
    pub const OUT_OF_MEMORY: [u8; 5] = *b"53200";
    pub const CONFIGURATION_LIMIT_EXCEEDED: [u8; 5] = *b"53400";
    pub const PROGRAM_LIMIT_EXCEEDED: [u8; 5] = *b"54000";
    pub const OBJECT_NOT_IN_PREREQUISITE_STATE: [u8; 5] = *b"55000";
    pub const LOCK_NOT_AVAILABLE: [u8; 5] = *b"55P03";
    pub const QUERY_CANCELED: [u8; 5] = *b"57014";
    pub const SYSTEM_ERROR: [u8; 5] = *b"58000";
    pub const IO_ERROR: [u8; 5] = *b"58030";
    pub const SNAPSHOT_TOO_OLD: [u8; 5] = *b"72000";
    pub const RAISE_EXCEPTION: [u8; 5] = *b"P0001";
    pub const INTERNAL_ERROR: [u8; 5] = *b"XX000";
    pub const DATA_CORRUPTED: [u8; 5] = *b"XX001";
}

/// A failure as it crosses the FFI boundary. The message is built only on the error path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FfiError {
    pub kind: FfiErrorKind,
    pub sqlstate: [u8; 5],
    pub message: String,
    pub conflict_key: Option<Vec<u8>>,
}

impl FfiError {
    #[must_use]
    pub fn new(kind: FfiErrorKind, sqlstate: [u8; 5], message: String) -> Self {
        Self {
            kind,
            sqlstate,
            message,
            conflict_key: None,
        }
    }

    /// A handle that names no open object.
    #[must_use]
    pub fn closed(what: &str, id: u64) -> Self {
        Self::new(
            FfiErrorKind::Closed,
            sqlstate::CONNECTION_DOES_NOT_EXIST,
            format!("{what} handle {id:#018x} is closed"),
        )
    }

    /// A bounded resource that can take no more.
    #[must_use]
    pub fn memory_budget(what: &str, limit: u64) -> Self {
        Self::new(
            FfiErrorKind::MemoryBudget,
            sqlstate::OUT_OF_MEMORY,
            format!("{what} holds its most ({limit})"),
        )
    }

    /// A value over a limit.
    #[must_use]
    pub fn too_large(what: &str, size: u64, limit: u64) -> Self {
        Self::new(
            FfiErrorKind::TooLarge,
            sqlstate::PROGRAM_LIMIT_EXCEEDED,
            format!("{what} has size {size}, over {limit}"),
        )
    }

    /// An argument or encoded input that is invalid.
    #[must_use]
    pub fn invalid(what: &str, why: &str) -> Self {
        Self::new(
            FfiErrorKind::InvalidInput,
            sqlstate::INVALID_PARAMETER_VALUE,
            format!("invalid {what}: {why}"),
        )
    }

    /// Amphora failed internally.
    #[must_use]
    pub fn internal(why: &str) -> Self {
        Self::new(
            FfiErrorKind::Internal,
            sqlstate::INTERNAL_ERROR,
            why.to_owned(),
        )
    }

    /// The SQLSTATE as text.
    #[must_use]
    pub fn sqlstate_str(&self) -> &str {
        std::str::from_utf8(&self.sqlstate).unwrap_or("XX000")
    }
}

impl fmt::Display for FfiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.sqlstate_str())
    }
}

impl std::error::Error for FfiError {}

impl From<Refusal> for FfiError {
    fn from(refusal: Refusal) -> Self {
        use FfiErrorKind as K;
        let message = refusal.to_string();
        let (kind, code, conflict_key) = match refusal {
            Refusal::Conflict { key, .. } => {
                (K::Conflict, sqlstate::SERIALIZATION_FAILURE, Some(key))
            }
            Refusal::TooLarge { .. } => (K::TooLarge, sqlstate::PROGRAM_LIMIT_EXCEEDED, None),
            Refusal::Invalid { .. } => (K::InvalidInput, sqlstate::INVALID_PARAMETER_VALUE, None),
            Refusal::Full { .. } => (K::StorageFull, sqlstate::CONFIGURATION_LIMIT_EXCEEDED, None),
            Refusal::Compacted { .. } => (K::Compacted, sqlstate::SNAPSHOT_TOO_OLD, None),
            Refusal::Ahead { .. } => (K::Ahead, sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE, None),
            Refusal::Timeout => (K::Timeout, sqlstate::QUERY_CANCELED, None),
            Refusal::Unavailable(_) => (K::Unavailable, sqlstate::CONNECTION_FAILURE, None),
            Refusal::UnknownOutcome => (
                K::UnknownOutcome,
                sqlstate::TRANSACTION_RESOLUTION_UNKNOWN,
                None,
            ),
            Refusal::NotLeader { .. } => (K::NotLeader, sqlstate::READ_ONLY_SQL_TRANSACTION, None),
            Refusal::Fenced(_) => (K::Fenced, sqlstate::READ_ONLY_SQL_TRANSACTION, None),
            Refusal::Serialization { .. } => {
                (K::Serialization, sqlstate::SERIALIZATION_FAILURE, None)
            }
        };
        Self {
            kind,
            sqlstate: code,
            message,
            conflict_key,
        }
    }
}

impl From<LimboError> for FfiError {
    fn from(error: LimboError) -> Self {
        use FfiErrorKind as K;
        let (kind, code) = match &error {
            LimboError::Postgres { sqlstate, .. } => match parse_sqlstate(sqlstate) {
                Some(code) => (kind_of_sqlstate(code), code),
                None => (K::Internal, sqlstate::INTERNAL_ERROR),
            },
            LimboError::Corrupt(_) | LimboError::NotADB => (K::Corrupt, sqlstate::DATA_CORRUPTED),
            LimboError::InternalError(_)
            | LimboError::Page1NotAlloc
            | LimboError::RaiseIgnore
            | LimboError::CacheError(_) => (K::Internal, sqlstate::INTERNAL_ERROR),
            LimboError::IoBackendUnavailable(_) => (K::Io, sqlstate::SYSTEM_ERROR),
            LimboError::CheckpointFailed(_) => (K::Io, sqlstate::IO_ERROR),
            LimboError::CompletionError(completion) => completion_kind(completion),
            LimboError::SqlError(_) | LimboError::PlanningError(_) => (
                K::InvalidStatement,
                sqlstate::SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION,
            ),
            LimboError::ParseError(_) | LimboError::LexerError(_) => {
                (K::InvalidStatement, sqlstate::SYNTAX_ERROR)
            }
            LimboError::DatabaseFull => (K::StorageFull, sqlstate::DISK_FULL),
            LimboError::SequenceExhausted { .. } => {
                (K::TooLarge, sqlstate::SEQUENCE_GENERATOR_LIMIT_EXCEEDED)
            }
            LimboError::TooBig | LimboError::TransactionPageLimit { .. } => {
                (K::TooLarge, sqlstate::PROGRAM_LIMIT_EXCEEDED)
            }
            LimboError::ConversionError(_) => (K::InvalidInput, sqlstate::DATA_EXCEPTION),
            LimboError::ParseIntError(_) | LimboError::ParseFloatError(_) => {
                (K::InvalidInput, sqlstate::INVALID_TEXT_REPRESENTATION)
            }
            LimboError::InvalidDate(_) | LimboError::InvalidTime(_) => {
                (K::InvalidInput, sqlstate::INVALID_DATETIME_FORMAT)
            }
            LimboError::EnvVarError(_)
            | LimboError::InvalidModifier(_)
            | LimboError::InvalidArgument(_)
            | LimboError::InvalidFormatter(_)
            | LimboError::InvalidBlobSize(_) => {
                (K::InvalidInput, sqlstate::INVALID_PARAMETER_VALUE)
            }
            LimboError::IntegerOverflow => (K::InvalidInput, sqlstate::NUMERIC_VALUE_OUT_OF_RANGE),
            LimboError::NullValue => (K::InvalidInput, sqlstate::NULL_VALUE_NOT_ALLOWED),
            LimboError::InvalidColumnType => (K::InvalidInput, sqlstate::DATATYPE_MISMATCH),
            LimboError::Constraint(message) => (K::Constraint, constraint_sqlstate(message)),
            LimboError::ForeignKeyConstraint(_) => (K::Constraint, sqlstate::FOREIGN_KEY_VIOLATION),
            LimboError::Raise(..) => (K::Raised, sqlstate::RAISE_EXCEPTION),
            LimboError::ExtensionError(_) => (K::Internal, sqlstate::EXTERNAL_ROUTINE_EXCEPTION),
            // Another holds a lock this needs: PostgreSQL's lock_not_available, which running again
            // after the holder lets go can pass. A lost race is `SerializationFailure` (40001).
            LimboError::TableLocked | LimboError::Busy | LimboError::LockingError(_) => {
                (K::Busy, sqlstate::LOCK_NOT_AVAILABLE)
            }
            LimboError::ReadOnly => (K::ReadOnly, sqlstate::READ_ONLY_SQL_TRANSACTION),
            LimboError::StatementsInProgress(_) => {
                (K::TransactionState, sqlstate::ACTIVE_SQL_TRANSACTION)
            }
            LimboError::TxError(_) | LimboError::NoSuchTransactionID(_) => {
                (K::TransactionState, sqlstate::INVALID_TRANSACTION_STATE)
            }
            LimboError::TxTerminated => (K::TransactionState, sqlstate::IN_FAILED_SQL_TRANSACTION),
            LimboError::Interrupt => (K::Interrupted, sqlstate::QUERY_CANCELED),
            LimboError::BusySnapshot
            | LimboError::Conflict(_)
            | LimboError::SchemaConflict
            | LimboError::WriteWriteConflict
            | LimboError::RowTaken(_)
            | LimboError::SerializationFailure
            | LimboError::CommitDependencyAborted => {
                (K::Serialization, sqlstate::SERIALIZATION_FAILURE)
            }
            LimboError::SnapshotTooOld => (K::SnapshotTooOld, sqlstate::SNAPSHOT_TOO_OLD),
            LimboError::SchemaUpdated => (K::SchemaChanged, sqlstate::FEATURE_NOT_SUPPORTED),
            LimboError::BlobHandleExpired => {
                (K::Closed, sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE)
            }
            LimboError::UnsupportedEncoding(_) => (K::Unsupported, sqlstate::FEATURE_NOT_SUPPORTED),
            LimboError::OutOfMemory | LimboError::MemoryBudget(_) => {
                (K::MemoryBudget, sqlstate::OUT_OF_MEMORY)
            }
        };
        Self::new(kind, code, error.to_string())
    }
}

/// A completion's failure. Every variant is named, so a new one fails to compile until it has a
/// kind; the I/O variants differ by target and engine feature, and their arms carry the same `cfg`.
fn completion_kind(error: &CompletionError) -> (FfiErrorKind, [u8; 5]) {
    match error {
        CompletionError::Aborted => (FfiErrorKind::Interrupted, sqlstate::QUERY_CANCELED),
        CompletionError::SnapshotTooOld => {
            (FfiErrorKind::SnapshotTooOld, sqlstate::SNAPSHOT_TOO_OLD)
        }
        CompletionError::ChecksumNotEnabled => {
            (FfiErrorKind::Unsupported, sqlstate::FEATURE_NOT_SUPPORTED)
        }
        CompletionError::DecryptionError { .. }
        | CompletionError::PageCodecError { .. }
        | CompletionError::WalFramePageMismatch { .. }
        | CompletionError::ChecksumMismatch { .. }
        | CompletionError::PackedRecordCorrupt { .. } => {
            (FfiErrorKind::Corrupt, sqlstate::DATA_CORRUPTED)
        }
        CompletionError::IOError(..)
        | CompletionError::ShortWrite
        | CompletionError::ShortRead { .. }
        | CompletionError::ShortReadWalFrame { .. } => (FfiErrorKind::Io, sqlstate::IO_ERROR),
        #[cfg(target_family = "unix")]
        CompletionError::RustixIOError(_) => (FfiErrorKind::Io, sqlstate::IO_ERROR),
        #[cfg(all(target_os = "linux", feature = "io_uring"))]
        CompletionError::UringIOError(_) => (FfiErrorKind::Io, sqlstate::IO_ERROR),
    }
}

/// The SQLSTATE of an engine constraint message, by the prefixes SQLite's messages carry
/// (`sqlite3HaltConstraint`, sqlite/src/build.c).
fn constraint_sqlstate(message: &str) -> [u8; 5] {
    if message.starts_with("UNIQUE constraint failed") {
        sqlstate::UNIQUE_VIOLATION
    } else if message.starts_with("NOT NULL constraint failed") {
        sqlstate::NOT_NULL_VIOLATION
    } else if message.starts_with("CHECK constraint failed") {
        sqlstate::CHECK_VIOLATION
    } else if message.starts_with("FOREIGN KEY constraint failed") {
        sqlstate::FOREIGN_KEY_VIOLATION
    } else {
        sqlstate::INTEGRITY_CONSTRAINT_VIOLATION
    }
}

/// Five characters, each a digit or an upper-case ASCII letter (errcodes.txt's form), of an
/// error class: classes `00` (success), `01` (warning) and `02` (no data) name no failure.
fn parse_sqlstate(text: &str) -> Option<[u8; 5]> {
    let code = <[u8; 5]>::try_from(text.as_bytes()).ok()?;
    let error_class = !matches!(code, [b'0', b'0' | b'1' | b'2', ..]);
    if error_class
        && code
            .iter()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
    {
        Some(code)
    } else {
        None
    }
}

/// The kind of a SQLSTATE the PostgreSQL dialect raised: its exact code where one names a kind,
/// else its class (the first two characters, errcodes.txt). Classes no kind names are about the
/// statement (cursor, savepoint, catalog and schema names, privileges).
#[must_use]
pub fn kind_of_sqlstate(code: [u8; 5]) -> FfiErrorKind {
    use FfiErrorKind as K;
    match &code {
        b"40003" | b"08007" => K::UnknownOutcome,
        b"40002" => K::Constraint,
        b"55P03" | b"55006" => K::Busy,
        b"25006" => K::ReadOnly,
        b"25P03" | b"25P04" | b"57P05" => K::Timeout,
        b"72000" => K::SnapshotTooOld,
        b"53100" | b"53400" => K::StorageFull,
        b"57P01" | b"57P02" | b"57P03" | b"57P04" => K::Unavailable,
        b"XX001" | b"XX002" => K::Corrupt,
        b"0A000" => K::Unsupported,
        [b'4', b'0', ..] => K::Serialization,
        [b'2', b'3', ..] => K::Constraint,
        [b'2', b'2', ..] => K::InvalidInput,
        [b'2', b'5', ..] | [b'2', b'D', ..] => K::TransactionState,
        [b'5', b'3', ..] => K::MemoryBudget,
        [b'5', b'4', ..] => K::TooLarge,
        [b'5', b'7', ..] => K::Interrupted,
        [b'5', b'8', ..] => K::Io,
        [b'0', b'8', ..] => K::Unavailable,
        [b'P', b'0', ..] => K::Raised,
        [b'X', b'X', ..] | [b'3', b'8', ..] | [b'3', b'9', ..] => K::Internal,
        _ => K::InvalidStatement,
    }
}
