//! The boundary between a frontend and the concurrency engine: one `Copy` value of at most 8 bytes
//! that says how a transaction takes its snapshot, how its commit is validated, and what it does
//! when a row it wants is another transaction's (`docs/CONCURRENCY_DESIGN.md` Phase 2 Item 2.1).
//! Every dialect mode maps to one constructor; the engine asks the predicates, never the dialect,
//! so a mode that doesn't need a piece of work never pays for it.

/// When a transaction's snapshot is taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SnapshotMode {
    /// One snapshot at the transaction's first read: SQLite, PostgreSQL `REPEATABLE READ` and
    /// `SERIALIZABLE`, Records.
    PerTransaction = 0,
    /// A fresh snapshot at each statement: PostgreSQL `READ COMMITTED`.
    PerStatement = 1,
}

/// What a commit is checked against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ValidationMode {
    /// Nothing: PostgreSQL `READ COMMITTED`, whose row-lock queue and EvalPlanQual recheck are
    /// its whole protection; and read-only snapshots, which change nothing.
    None = 0,
    /// Write-write conflicts only, no read set: PostgreSQL `REPEATABLE READ`.
    SnapshotOnly = 1,
    /// The resolver's interval check of reads against later writes: SQLite (serializable by
    /// definition) and Records.
    ResolverRange = 2,
    /// PostgreSQL's serializable snapshot isolation, with SIREAD predicate locks.
    PostgresSsi = 3,
}

/// What a transaction does when a row it wants is held by another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ContentionMode {
    /// Never wait; the conflict refuses at once: SQLite `BEGIN DEFERRED` (a read transaction
    /// can't upgrade past a writer: sqlite.org/lang_transaction.html) and `BEGIN CONCURRENT`.
    OptimisticAbort = 0,
    /// Wait for the holder, then re-evaluate the statement's predicate on the row it left:
    /// PostgreSQL `READ COMMITTED` (EvalPlanQual).
    WaitAndRecheck = 1,
    /// Wait for the holder; a holder that commits fails this transaction (`40001`, SQLite
    /// `SQLITE_BUSY_SNAPSHOT`), one that aborts lets it go on: PostgreSQL `REPEATABLE READ` and
    /// `SERIALIZABLE`, SQLite `BEGIN IMMEDIATE`/`EXCLUSIVE` under `busy_timeout`.
    WaitThenFailCommit = 2,
    /// A hot row's write lock retired early (Item 2.3).
    BambooEarlyRetire = 3,
    /// Deterministic lanes: Caracal, Detock, escrow (Phase 4).
    DeterministicLane = 4,
}

/// How one transaction runs; passed by value, compared by value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxnPolicy {
    pub snapshot: SnapshotMode,
    pub validation: ValidationMode,
    pub contention: ContentionMode,
    /// A failed statement aborts the whole transaction: PostgreSQL's `25P02`. SQLite's
    /// `ON CONFLICT ABORT` undoes only the statement.
    pub abort_on_stmt_error: bool,
    pub read_only: bool,
}

impl TxnPolicy {
    /// SQLite `BEGIN` / `BEGIN DEFERRED`.
    pub const fn sqlite_deferred() -> Self {
        Self::sqlite(ContentionMode::OptimisticAbort)
    }

    /// SQLite `BEGIN IMMEDIATE`: waits out `busy_timeout` for a held row.
    pub const fn sqlite_immediate() -> Self {
        Self::sqlite(ContentionMode::WaitThenFailCommit)
    }

    /// SQLite `BEGIN EXCLUSIVE`: the same as `IMMEDIATE` in WAL mode
    /// (sqlite.org/lang_transaction.html), and Amphora's write-ahead log is never optional.
    pub const fn sqlite_exclusive() -> Self {
        Self::sqlite_immediate()
    }

    /// SQLite `BEGIN CONCURRENT`: optimistic, its conflicts found at commit.
    pub const fn sqlite_concurrent() -> Self {
        Self::sqlite(ContentionMode::OptimisticAbort)
    }

    /// PostgreSQL `READ COMMITTED`.
    pub const fn pg_read_committed() -> Self {
        Self {
            snapshot: SnapshotMode::PerStatement,
            validation: ValidationMode::None,
            contention: ContentionMode::WaitAndRecheck,
            abort_on_stmt_error: true,
            read_only: false,
        }
    }

    /// PostgreSQL `REPEATABLE READ`.
    pub const fn pg_repeatable_read() -> Self {
        Self {
            snapshot: SnapshotMode::PerTransaction,
            validation: ValidationMode::SnapshotOnly,
            contention: ContentionMode::WaitThenFailCommit,
            abort_on_stmt_error: true,
            read_only: false,
        }
    }

    /// PostgreSQL `SERIALIZABLE`.
    pub const fn pg_serializable() -> Self {
        Self {
            snapshot: SnapshotMode::PerTransaction,
            validation: ValidationMode::PostgresSsi,
            contention: ContentionMode::WaitThenFailCommit,
            abort_on_stmt_error: true,
            read_only: false,
        }
    }

    /// A Records transaction: serializable, its conditions checked by the resolver; a refused
    /// condition refuses the whole transaction.
    pub const fn records_serializable() -> Self {
        Self {
            snapshot: SnapshotMode::PerTransaction,
            validation: ValidationMode::ResolverRange,
            contention: ContentionMode::OptimisticAbort,
            abort_on_stmt_error: true,
            read_only: false,
        }
    }

    /// A read-only snapshot in any dialect outside PostgreSQL `SERIALIZABLE`: nothing to
    /// validate, nothing to track, nothing to wait for.
    pub const fn read_only_snapshot() -> Self {
        Self {
            snapshot: SnapshotMode::PerTransaction,
            validation: ValidationMode::None,
            contention: ContentionMode::OptimisticAbort,
            abort_on_stmt_error: false,
            read_only: true,
        }
    }

    const fn sqlite(contention: ContentionMode) -> Self {
        Self {
            snapshot: SnapshotMode::PerTransaction,
            validation: ValidationMode::ResolverRange,
            contention,
            abort_on_stmt_error: false,
            read_only: false,
        }
    }

    /// A row found held is re-evaluated against the statement's predicate once its holder ends.
    pub const fn needs_epq(self) -> bool {
        matches!(self.contention, ContentionMode::WaitAndRecheck)
    }

    /// The transaction records what it reads for its commit's validation.
    pub const fn needs_read_tracking(self) -> bool {
        match self.validation {
            ValidationMode::None | ValidationMode::SnapshotOnly => false,
            ValidationMode::ResolverRange => !self.read_only,
            ValidationMode::PostgresSsi => true,
        }
    }

    /// The transaction takes PostgreSQL SIREAD predicate locks; a read-only one too, since
    /// PostgreSQL's read-only anomaly needs them (Ports & Grittner, VLDB 2012, section 4).
    pub const fn needs_siread(self) -> bool {
        matches!(self.validation, ValidationMode::PostgresSsi)
    }

    /// The commit goes through the resolver.
    pub const fn needs_resolver(self) -> bool {
        match self.validation {
            ValidationMode::None | ValidationMode::SnapshotOnly => false,
            ValidationMode::ResolverRange => !self.read_only,
            ValidationMode::PostgresSsi => true,
        }
    }
}
