use crate::alloc::TryClone;
use crate::error::io_error;
#[cfg(any(test, injected_yields))]
use crate::mvcc::yield_points::{FailureInjector, YieldInjector};
use crate::state_machine::StateMachine;
use crate::statement::StatementOrigin;
use crate::storage::{
    checksum::CHECKSUM_REQUIRED_RESERVED_BYTES, journal_mode, pager::SavepointResult,
};
use crate::sync::{
    atomic::{
        AtomicBool, AtomicI32, AtomicI64, AtomicIsize, AtomicU32, AtomicU64, AtomicU8, Ordering,
    },
    Arc, Mutex, RwLock,
};
use crate::types::IOResultOr;
#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
use crate::types::{WalFrameInfo, WalState};
#[cfg(feature = "fs")]
use crate::util::{OpenMode, OpenOptions};
use crate::vdbe::MvccCommitStateMachine;
#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
use crate::Page;
use crate::{
    ast, function,
    io::{MemoryIO, IO},
    progress::{ProgressHandler, ProgressHandlerCallback},
    translate,
    translate::collate::CollationSeq,
    util::IOExt,
    vdbe, AllViewsTxState, AtomicCipherMode, AtomicSyncMode, AtomicTempStore, BusyHandler,
    BusyHandlerCallback, BusyWake, CaptureDataChangesInfo, CheckpointMode, CheckpointResult,
    CipherMode, Cmd, Completion, ConnectOpts, ConnectionMetrics, Database, DatabaseCatalog,
    DatabaseOpts, Duration, EncryptionKey, EncryptionOpts, IOResult, IndexMethod, LimboError,
    MvStore, OpenFlags, PageSize, Pager, Program, QueryMode, QueryRunner, Result, Schema,
    Statement, SyncMode, TransactionMode, Trigger, Value, VirtualTable, WalAutoActions,
};
use crate::{is_memory_like, turso_assert};
use crate::{MAIN_DB_ID, TEMP_DB_ID};
use amphora_engine_macros::{turso_assert_ne, AtomicEnum};
use arc_swap::ArcSwap;
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use smallvec::SmallVec;
use std::any::Any;
use std::cmp::Ordering as CmpOrdering;
use std::fmt::Display;
use std::ops::{Deref, DerefMut};
#[cfg(feature = "simulator")]
use std::path::Path;
#[cfg(not(target_family = "wasm"))]
use tempfile::TempDir;
use tracing::{instrument, Level};

#[cfg(feature = "simulator")]
fn db_identity_for_testing(db_path: &Path) -> Result<(u32, u32)> {
    let bytes =
        std::fs::read(db_path).map_err(|e| io_error(e, "read db header for simulator testing"))?;
    let db_header_size = crate::storage::sqlite3_ondisk::DatabaseHeader::SIZE;
    if bytes.len() < db_header_size {
        return Err(LimboError::InternalError(format!(
            "database file is smaller than the header: got {}, need at least {}",
            bytes.len(),
            db_header_size
        )));
    }
    let db_size_pages = u32::from_be_bytes(bytes[28..32].try_into().unwrap());
    let crc = crc32c::crc32c(&bytes[..db_header_size]);
    Ok((db_size_pages, crc))
}

#[derive(Clone, AtomicEnum, Copy, PartialEq, Eq, Debug)]
pub(crate) enum TransactionState {
    Write {
        schema_did_change: bool,
    },
    Read,
    /// PendingUpgrade remembers what transaction state was before upgrade to write (has_read_txn is true if before transaction were in Read state)
    /// This is important, because if we failed to initialize write transaction immediatley - we need to end implicitly started read txn (e.g. for simiple INSERT INTO operation)
    /// But for late upgrade of transaction we should keep read transaction active (e.g. BEGIN; SELECT ...; INSERT INTO ...)
    PendingUpgrade {
        has_read_txn: bool,
    },
    None,
}

pub(crate) struct TempDatabase {
    pub(crate) db: Arc<Database>,
    pub(crate) pager: Arc<Pager>,
    #[cfg(not(target_family = "wasm"))]
    _temp_dir: Option<TempDir>,
}

/// All of the connection-local state needed to manage the `TEMP` schema.
///
/// Grouped so that anything that touches the temp database (the pager,
/// the last committed schema snapshot, the dirty-schema flag) lives in
/// one place. The individual fields keep their own locks because their
/// access patterns differ: `database` is read on every temp-qualified
/// lookup while `committed_schema` is only touched at commit/rollback
/// boundaries, and `schema_did_change` is flipped from inside `SetCookie`.
/// Output tuple of [`Connection::prepare_pg_query`]: bound statement, result fields, and optional
/// row-locking update IR for `SELECT ... FOR UPDATE`.
pub type PreparedPgTuple = (
    Statement,
    Vec<amphora_pg_analysis::Field>,
    Option<Box<amphora_pg_analysis::lower::ir::IrRowLock>>,
);

/// Per-connection state for the `TEMP` schema and direct `pg_bridge` counters.
pub(crate) struct TempDbContext {
    /// Per-connection temp database (`TEMP_DB_ID`/schema `temp`).
    /// Lazily initialized on first temp DDL.
    pub(crate) database: RwLock<Option<TempDatabase>>,
    /// Last committed snapshot of `database.read().as_ref().unwrap().db.schema`.
    /// Updated on successful commit and consulted on full-txn rollback
    /// to restore the in-memory temp schema (there is no shared
    /// `Database::schema` for temp the way main has). `None` until the
    /// first temp DDL is committed; a rollback with `None` resets the
    /// temp schema to empty.
    pub(crate) committed_schema: RwLock<Option<Arc<Schema>>>,
    /// Set by `SetCookie` when a temp DDL runs; read by commit/rollback
    /// to decide whether to snapshot/restore. Cleared on transaction
    /// end. Mirrors the `schema_did_change` field inside
    /// `TransactionState::Write` for the main DB.
    pub(crate) schema_did_change: AtomicBool,
    /// Monotonic generation bumped on entry and exit of every main-schema mutation or
    /// rollback so `ProgramState` can validate dependent-view caches lock-free.
    pub(crate) main_schema_generation: AtomicU64,
    /// Active main-schema mutation count; prevents readers from caching torn state.
    pub(crate) main_schema_mutations_in_flight: AtomicU64,
    /// Statements compiled via direct typed `pg_bridge` (zero SQL-string round-trip).
    pub(crate) pg_bridge_hits: AtomicU64,
    /// PG statements that fell back from `pg_bridge` to SQL-string `lower()`.
    pub(crate) pg_bridge_fallbacks: AtomicU64,
    /// Calls to `Dialect::parse` (`amphora_engine_parser::Parser`) on this connection.
    pub(crate) sql_parse_calls: AtomicU64,
    #[cfg(test)]
    pub(crate) dependent_views_schema_reads: AtomicU64,
    #[cfg(test)]
    pub(crate) new_rowid_root_descents: AtomicU64,
    #[cfg(test)]
    pub(crate) new_rowid_fast_hits: AtomicU64,
}

impl TempDbContext {
    pub(crate) fn new() -> Self {
        Self {
            database: RwLock::new(None),
            committed_schema: RwLock::new(None),
            schema_did_change: AtomicBool::new(false),
            main_schema_generation: AtomicU64::new(0),
            main_schema_mutations_in_flight: AtomicU64::new(0),
            pg_bridge_hits: AtomicU64::new(0),
            pg_bridge_fallbacks: AtomicU64::new(0),
            sql_parse_calls: AtomicU64::new(0),
            #[cfg(test)]
            dependent_views_schema_reads: AtomicU64::new(0),
            #[cfg(test)]
            new_rowid_root_descents: AtomicU64::new(0),
            #[cfg(test)]
            new_rowid_fast_hits: AtomicU64::new(0),
        }
    }
}

/// RAII guard bracketing any main-schema mutation or rollback on a [`Connection`].
/// Bumps `main_schema_generation` both before the write starts (immediately invalidating
/// lock-free caches) and before exiting (closing any race with concurrent readers), while
/// holding `main_schema_mutations_in_flight > 0` across the entire critical section.
pub(crate) struct SchemaMutationGuard<'a> {
    conn: &'a Connection,
}

impl Drop for SchemaMutationGuard<'_> {
    fn drop(&mut self) {
        self.conn
            .temp
            .main_schema_generation
            .fetch_add(1, Ordering::Release);
        self.conn
            .temp
            .main_schema_mutations_in_flight
            .fetch_sub(1, Ordering::Release);
    }
}

#[derive(Debug, Clone)]
pub(crate) struct NamedSavepointFrame {
    pub(crate) name: String,
    pub(crate) starts_transaction: bool,
    pub(crate) deferred_fk_violations: isize,
    /// Snapshot of `conn.schema` taken at SAVEPOINT begin. Used by
    /// ROLLBACK TO to restore the in-memory main schema without re-
    /// reading sqlite_schema from disk — disk reparse from inside a
    /// vdbe opcode would block on cursor I/O (and additionally, for
    /// sequences, on `prepare_internal + run_with_row_callback`),
    /// violating the vdbe async contract. Cheap to capture: bumps
    /// the `Arc<Schema>` refcount. DDL after SAVEPOINT goes through
    /// `Connection::with_schema_mut` which uses `Arc::make_mut`, so
    /// the snapshot keeps pointing to the pre-DDL schema even when
    /// the current schema diverges.
    pub(crate) main_schema_snapshot: Arc<Schema>,
    /// Snapshot of `temp_db.db.schema` taken at SAVEPOINT begin. `None`
    /// when the temp database had not been initialized yet. Used by
    /// ROLLBACK TO to restore the in-memory temp schema after the
    /// on-disk pages have been rolled back via the mirror call.
    pub(crate) temp_schema_snapshot: Option<Arc<Schema>>,
    /// Snapshot of the connection-local `database_schemas` map at
    /// SAVEPOINT begin. Cheap — values are `Arc`. Used by ROLLBACK TO
    /// to restore staged DDL on attached databases.
    pub(crate) staged_schema_snapshot: HashMap<usize, Arc<Schema>>,
}

/// Info returned by `rollback_named_savepoint_frame` so callers can
/// restore in-memory schema state after the pager has rolled back.
pub(crate) struct RollbackFrameInfo {
    pub(crate) main_schema_snapshot: Arc<Schema>,
    pub(crate) temp_schema_snapshot: Option<Arc<Schema>>,
    pub(crate) staged_schema_snapshot: HashMap<usize, Arc<Schema>>,
}

struct SchemaReparseGuard {
    connection: Arc<Connection>,
}

impl Drop for SchemaReparseGuard {
    fn drop(&mut self) {
        self.connection
            .schema_reparse_in_progress
            .store(false, Ordering::SeqCst);
    }
}

#[derive(Debug, Default)]
pub struct PrepareOptions {
    pub unqualified_database_search_path: Option<Vec<String>>,
    /// Amphora (PL.12): a run's bound values, for a custom plan; `None` plans the generic one.
    pub(crate) plan_values: Option<Arc<crate::plan_cache::PlanValues>>,
    /// Amphora (PL.8): the runs the plan is expected to serve, which size its join search under
    /// `JoinSearchBudget::RunShareByExecutions` (`search_budget`); `None` is one run.
    pub(crate) expected_runs: Option<u64>,
    /// Amphora (PL.8, lane pl8-16): the join orders the statement's last plan chose, which the new
    /// one weighs against its search's best (`join::keep_carried`); `None` for a first plan.
    pub(crate) carried_join_orders:
        Option<crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>>,
    /// Amphora (PL.8, T-PL.8.10, lane pl8-17): plan with the fast search, the exact search only
    /// where its subsets fit the joins the greedy search tries (`SearchBudget::fast`), the exact
    /// search to follow (`background_search.rs`).
    pub(crate) fast_search: bool,
}

/// Re-entrant state for [`Connection::reparse_schema_nonblock`] and the
/// VACUUM-only [`Connection::reparse_schema_with_cookie_keeping_sequences`].
/// `Start` is the fresh state (cookie not yet read / schema build not yet
/// begun); `Building` carries the half-built schema, captured table-valued
/// functions, the held reparse guard, and the current sub-phase across IO
/// yields.
#[derive(Default)]
pub enum ReparseSchemaState {
    #[default]
    Start,
    Building(Box<ReparseSchemaInner>),
}

pub struct ReparseSchemaInner {
    /// Held for the whole reparse so a concurrent reparse on this connection
    /// trips the recursion assert. Dropped when the schema is finalized.
    _guard: SchemaReparseGuard,
    fresh: Schema,
    /// VACUUM-supplied sequence descriptors to graft onto the rebuilt schema
    /// instead of re-reading each backing table. `None` for a normal reparse,
    /// which recovers descriptors from disk in the `PopulateSequences` phase.
    preserved_sequences: Option<rustc_hash::FxHashMap<String, Arc<crate::schema::Sequence>>>,
    phase: ReparsePhase,
}

/// Amphora (QT.6, lane qs6-15): which table an outer join of two tables probes when it runs on
/// morsels (`Connection::set_parallel_outer_probe`): the two orientations of one join, both kept
/// so measurements can decide between them (qs6-14's plan for unifying the outer-join paths, steps
/// 1 and 2). A LEFT join's kept table is its left one; a FULL join keeps both, and its two
/// orientations probe its right table or its left one. A LEFT join among more tables and the
/// chain's joins have one orientation only (the kept tables probe and the padded link pads
/// during the walk), whichever this says.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum OuterJoinProbe {
    /// Probe the table the join pads with NULLs (a FULL join's right one): the kept table is the
    /// hash table, each worker marks the rows of it that matched in a bitmap of its own, and the
    /// rows no worker marked are padded once the bitmaps merge (lane qs6-12). Today's path, the
    /// default.
    Padded = 0,
    /// Probe the kept table (a FULL join's left one): the padded table is the hash table, and a
    /// kept row no match passed is padded during the walk, as the chain's LEFT link does (lane
    /// qs6-14). A FULL join's right rows still take the chain's bitmap.
    Kept = 1,
}

/// Amphora (audit 3, lane G8): how SUM, AVG and TOTAL add REALs (`Connection::set_real_sums`).
/// Read when a statement runs; new connections default to [`RealSums::Exact`] (`database.rs`).
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum RealSums {
    /// SQLite's compensated sum (Kahan-Babuska-Neumaier) in row order, on the serial loop only;
    /// a statement whose workers meet a REAL to sum goes back to it.
    Serial = 0,
    /// The default (`database.rs`): every path sums exactly and rounds once (`morsel::ExactSum`),
    /// the serial loop included, so the workers' answer is the serial loop's at any worker count.
    Exact = 1,
    /// Arm (a), lane G9: the workers keep each SUM, AVG and TOTAL input with its row's position,
    /// and the serial loop's own steps fold them in row order, so the answer is the serial loop's
    /// bit for bit at any worker count.
    RowOrder = 2,
}

/// Amphora (QT.6, lane qs6-16): how a join's table that the planner reads by a seek per row of
/// the tables before it (a rowid lookup, or a seek in one of its indexes) runs on morsels
/// (`Connection::set_parallel_searched_links`): the candidates, kept so measurements decide.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum SearchedLinks {
    /// Today's, the default: the hook declines such a join unless the planner chose a hash join
    /// somewhere in it, and the serial loop answers.
    Off = 0,
    /// The table is a hash link, read whole once and keyed by its equalities with the tables
    /// before it: pays against a large probe, loses against a small one.
    Hash = 1,
    /// Each worker seeks the table's row by its rowid per joined row, with a cursor of its own,
    /// as the serial loop does, no table built: an inner join keyed by the table's INTEGER
    /// PRIMARY KEY only; any other such link is a hash link, as with `Hash`.
    Seek = 2,
}

/// Amphora: the join methods newly prepared statements may plan (`Connection::set_join_methods`):
/// by cost, or one method only, for the tests that run every join both ways and the measurement
/// of each method's time (`bench/join_methods`; query-speed step 5, QT.5).
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum JoinMethods {
    /// The cheapest by the planner's costs.
    ByCost = 0,
    /// Index nested loops wherever a join can take them, with no automatic index or hash join.
    NestedLoopsOnly = 1,
    /// A hash join wherever the join can take one.
    HashJoinsOnly = 2,
    /// Amphora (QT.5 step 4, lane qs5-21, T-QT.5.18): a sort-merge join wherever the join can take
    /// a hash join (`HashJoinMethod::Merge`), for the tests that run every join every way.
    MergeJoinsOnly = 3,
    /// As `ByCost`, with a sort-merge join chosen where its cost (`estimate_merge_join_cost`) is
    /// below the hash join's. Off (`ByCost`) by default until the merge-versus-hash measurement
    /// says otherwise, so no plan changes.
    ByCostWithMerge = 4,
}

impl JoinMethods {
    /// Whether every join that can take a hash join takes one (as a hash or as a merge).
    pub fn hash_shaped_only(self) -> bool {
        matches!(self, Self::HashJoinsOnly | Self::MergeJoinsOnly)
    }
}

/// Amphora (PL.8, decision 19): the rule that sizes the join search's budget, the number of
/// connected subsets the exact search may build before the greedy search orders the join instead.
/// Behind this switch so the rules can be measured against each other (the coordinator's A/B);
/// the budget only picks the algorithm, so every rule plans the whole query.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum JoinSearchBudget {
    /// Neumann and Radke's 10,000 subsets (`JOIN_SEARCH_BUDGET`): the control.
    Fixed = 0,
    /// Planning may take as long as the query's estimated running time, its bound
    /// (`search_budget::SearchBudget`), divided by the measured time a candidate takes.
    RunShare = 1,
    /// `RunShare` times the runs the plan is expected to serve.
    RunShareByExecutions = 2,
}

/// Amphora (PL.8, T-PL.8.9, lane pl8-16): whether a statement planned again weighs the join
/// orders its last plan chose (`join::keep_carried`). Behind this switch for the A/B: today's
/// plans made afresh are the control and the default, until the measurements decide.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum CarriedJoinOrders {
    /// Each plan made again searches afresh: the control.
    Off = 0,
    /// The last plan's order stands unless the new best is cheaper past the weights' error.
    WithinMargin = 1,
}

/// Amphora (PL.8, T-PL.8.14, lane pl8-20): whether a bushy plan's probe may be a LEFT JOIN's right
/// table, read by an outer hash join that keeps each build row the probe pass didn't match, once for
/// each outer row (`join::bushy_pair_keeps_left_joins`). Behind this switch for the A/B: today's
/// bushy plans, with an inner probe only, are the control and the default, until the measurements
/// decide.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum BushyLeftJoinProbes {
    /// A bushy plan's probe is an inner join's table: the control.
    Off = 0,
    /// A LEFT JOIN's table may be the probe too, where the planner's costs choose it.
    ByCost = 1,
}

/// Amphora (PL.8, T-PL.8.10, lane pl8-17): where a root statement's exact join search runs when
/// it is prepared with the fast plan (`background_search.rs`). Behind this switch for the A/B:
/// today's whole search at prepare is the control and the default, until the measurements decide.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum BackgroundSearch {
    /// Each statement's join search runs in full as it is prepared: the control.
    Off = 0,
    /// The fast plan first; the exact search on the database's planner worker, woken by each
    /// request.
    Worker = 1,
    /// The fast plan first; the exact search on the connection, when its last statement in
    /// progress ends.
    Idle = 2,
}

/// Amphora (QT.5, T-QT.5.3): whether a star join's dimensions filter the fact table's scan with
/// their Bloom filters (`translate/optimizer/lip.rs`, `Connection::set_star_filters`): by the
/// planner's costs, never (the control), or wherever a filter is safe, for the tests that hold its
/// answers to the control's.
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum StarFilters {
    /// Each filter kept when it costs less than the work it saves.
    ByCost = 0,
    /// No filter: today's plans.
    Off = 1,
    /// Every filter that is safe, whatever it costs.
    Always = 2,
}

/// Amphora (QT.5, T-QT.5.11): the order a star join's fact row checks its filters in
/// (`Connection::set_star_filter_order`, `vdbe/star_order.rs`). Behind this switch so the two can
/// be measured against each other (the coordinator's A/B, `tests/star_filters.rs`).
#[derive(Debug, Default, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum StarFilterOrder {
    /// The planner's: the filter it estimates passes the fewest rows first. The control.
    #[default]
    Planned = 0,
    /// As the run measures them: the filter that has passed the smallest share of its rows first,
    /// moved as each row's checks are counted, every row the run has seen weighing alike.
    Measured = 1,
    /// As `Measured`, with each filter's counts fading to the rows that tell its share from its
    /// nearest neighbour's (lane qs5-19, `vdbe/star_order.rs`), so the order follows rows that
    /// change as the run goes.
    MeasuredFading = 2,
}

/// Amphora (QT.5, lane qs5-18): the row estimate of `col IS v` where planning doesn't know whether
/// `v` is NULL: a parameter of a generic plan, or another table's column. Behind this switch so the
/// two can be measured against each other (the coordinator's A/B, `tests/is_value_estimate.rs`).
/// A NULL value (the literal, or a parameter a custom plan binds to NULL) always takes the
/// `IS NULL` estimate, and a known non-NULL one the `=` estimate.
#[derive(Debug, Default, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum IsValueEstimate {
    /// The `=` estimate, as SQLite's `whereLoopAddBtreeIndex` gives every `IS` but `IS NULL`.
    #[default]
    Equality = 0,
    /// The worst case over the value's possible values: the larger of the `=` and the `IS NULL`
    /// estimates. The control: before it, every NULL-matching `IS` took the `IS NULL` estimate,
    /// which this equals wherever that one is the larger.
    WorstCase = 1,
}

/// Test-only control over correlated-subquery rewrites.
#[cfg(feature = "simulator")]
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryUnnestingMode {
    /// Let the cost model choose between the correlated and rewritten plans.
    Auto = 0,
    /// Keep the original correlated plan.
    Disabled = 1,
    /// Use the rewritten plan whenever the rewrite applies.
    Forced = 2,
}

enum ReparsePhase {
    /// Scanning `SELECT * FROM sqlite_schema` into `fresh`.
    ParseSchema {
        parse: Box<crate::util::ParseSchemaRowsState>,
    },
    /// Recovering sequence descriptors from each `__turso_internal_seq_*`
    /// backing table via SQL (or grafting the VACUUM-preserved map). The
    /// per-backing-table descriptor read yields IO, so the worklist and the
    /// in-flight statement are carried across re-entry here.
    PopulateSequences {
        /// `(backing_table_name, seq_name)` worklist; `None` until lazily
        /// computed. Left empty when preserved sequences are grafted.
        pending: Option<crate::alloc::Vec<(String, String)>>,
        /// Index of the backing table currently being read.
        idx: usize,
        /// In-flight descriptor `SELECT`, created lazily per backing table.
        stmt: Option<Box<Statement>>,
        /// Descriptor row `(start, inc, min, max, cycle)` captured from `stmt`.
        meta: Option<(i64, i64, i64, i64, bool)>,
        /// Sequence reconstructed from `meta`, retained while the watermark
        /// query yields IO.
        seq: Option<crate::schema::Sequence>,
        /// In-flight watermark `SELECT`, created after `seq` is known.
        watermark_stmt: Option<Box<Statement>>,
        /// Watermark row `(value, is_called)` captured from `watermark_stmt`.
        watermark_row: Option<(i64, bool)>,
    },
    /// Loading custom type definitions from the internal types table.
    LoadTypes {
        stmt: Box<Statement>,
        type_rows: Vec<String>,
    },
    /// Amphora: reading each index's online schema change state (CP-T1.12).
    LoadIndexStates {
        stmt: Box<Statement>,
        states: crate::alloc::HashMap<String, crate::schema::IndexState>,
    },
    /// Amphora: reading each column whose constraints an online schema change is validating
    /// (CP-T1.12).
    LoadConstraintStates {
        stmt: Box<Statement>,
        columns: Vec<(String, String)>,
    },
    /// Amphora: reading each column an online DROP COLUMN dropped (CP-T1.12).
    LoadDroppedColumns {
        stmt: Box<Statement>,
        columns: Vec<(String, String)>,
    },
    /// Best-effort ANALYZE-stats refresh before finalizing.
    RefreshStats {
        stats: crate::stats::RefreshAnalyzeStatsState,
    },
}

#[cfg(not(feature = "fs"))]
#[derive(Default)]
pub(crate) enum AttachDatabaseState {
    #[default]
    Start,
}

#[cfg(feature = "fs")]
#[derive(Default)]
pub(crate) enum AttachDatabaseState {
    #[default]
    Start,
    Init(Box<AttachDatabaseInitState>),
    Bootstrap(Box<AttachDatabaseBootstrapState>),
    Publish {
        alias: String,
        db: Arc<Database>,
        pager: Arc<Pager>,
    },
    Done,
}

#[cfg(feature = "fs")]
pub(crate) struct AttachDatabaseInitState {
    alias: String,
    reserved_space: Option<u8>,
    db: Arc<Database>,
    attached_is_fresh: bool,
    encryption_key: Option<EncryptionKey>,
    init_st: crate::InitState,
}

#[cfg(feature = "fs")]
pub(crate) struct AttachDatabaseBootstrapState {
    alias: String,
    db: Arc<Database>,
    pager: Arc<Pager>,
    encryption_key: Option<EncryptionKey>,
    bootstrap_conn: Option<Arc<Connection>>,
    bootstrap_st: crate::mvcc::database::BootstrapState,
}

/// Re-entrant driver state for
/// [`Connection::load_sequence_descriptors_via_sql_nonblock`]. Walks every
/// `__turso_internal_seq_*` backing table and registers its descriptor,
/// carrying the worklist and the in-flight descriptor read across IO yields.
#[derive(Default)]
pub enum LoadSequenceDescriptorsState {
    #[default]
    Start,
    Reading {
        /// `(backing_table_name, seq_name)` worklist captured from the schema.
        pending: crate::alloc::Vec<(String, String)>,
        /// Index of the backing table currently being read.
        idx: usize,
        /// In-flight descriptor `SELECT`, created lazily per backing table.
        stmt: Option<Box<Statement>>,
        /// Descriptor row `(start, inc, min, max, cycle)` captured from `stmt`.
        meta: Option<(i64, i64, i64, i64, bool)>,
        /// Sequence reconstructed from `meta`, retained while the watermark
        /// query yields IO.
        seq: Option<crate::schema::Sequence>,
        /// In-flight watermark `SELECT`, created after `seq` is known.
        watermark_stmt: Option<Box<Statement>>,
        /// Watermark row `(value, is_called)` captured from `watermark_stmt`.
        watermark_row: Option<(i64, bool)>,
    },
}

/// Re-entrant driver state for
/// [`Connection::sync_autoincrement_backing_tables_from_sqlite_sequence_nonblock`].
#[derive(Default)]
pub enum SyncAutoincrementState {
    #[default]
    Start,
    /// Reading all `(name, seq)` rows from `sqlite_sequence`.
    ReadSeqRows {
        stmt: Box<Statement>,
        rows: Vec<(String, i64)>,
    },
    /// Per table: read its sequence row, and advance it if it is behind
    /// `sqlite_sequence`.
    Process {
        rows: Vec<(String, i64)>,
        idx: usize,
        sub: SyncRowStep,
    },
    /// Committing the MVCC transaction the sync statements ran in.
    Commit {
        mv_store: Arc<MvStore>,
        state_machine: StateMachine<Box<MvccCommitStateMachine>>,
    },
}

/// Per-row sub-state of [`SyncAutoincrementState::Process`].
#[derive(Default)]
pub enum SyncRowStep {
    /// Find `rows[idx]`'s backing table and start reading its sequence row.
    #[default]
    Start,
    /// Reading `(value, is_called)` of the backing table row with the largest value.
    ReadSequenceRow {
        backing_table_name: String,
        seq: Arc<crate::schema::Sequence>,
        stmt: Option<Box<Statement>>,
        sequence_row: Option<(i64, bool)>,
    },
    /// Running the `INSERT OR REPLACE` watermark upsert.
    Upsert { stmt: Box<Statement> },
}

#[derive(Default)]
pub(crate) struct StatementActivity {
    explicit_checkpoint_active: bool,
}

/// Decrements `n_active_root_statements` when a direct root-level connection operation completes,
/// matching `Statement::release_active_root_if_counted`.
struct RootStatementGuard<'a>(&'a Connection);

impl Drop for RootStatementGuard<'_> {
    fn drop(&mut self) {
        let previous = self
            .0
            .n_active_root_statements
            .fetch_sub(1, Ordering::SeqCst);
        if previous == 1 {
            self.0.clear_interrupt_if_idle();
            self.0.went_idle();
        }
    }
}

pub(crate) struct ExplicitCheckpointGuard {
    activity: Arc<Mutex<StatementActivity>>,
    active_flag: Arc<AtomicBool>,
    pager: Arc<Pager>,
}

impl Drop for ExplicitCheckpointGuard {
    fn drop(&mut self) {
        if self.pager.is_checkpointing() {
            self.pager.cleanup_after_checkpoint_failure();
        }
        let mut activity = self.activity.lock();
        turso_assert!(
            activity.explicit_checkpoint_active,
            "dropping an inactive explicit checkpoint guard"
        );
        activity.explicit_checkpoint_active = false;
        self.active_flag.store(false, Ordering::SeqCst);
    }
}

/// Lock-free connection-level metrics accumulator replacing `RwLock<ConnectionMetrics>`.
///
/// The hot fields touched by every point read/write sit at the front on a single cache line and
/// use relaxed atomics; `record_statement` skips zero fields so point statements never touch the
/// cold counters. `read()` materializes a `ConnectionMetrics` snapshot on cold inspection paths.
///
/// A fast-path rowid point lookup adds one to exactly one of `fast_point_hits` and
/// `fast_point_misses`: one atomic add a lookup. `read()` counts each such lookup as one
/// statement, one b-tree seek and one table seek, and each hit as one row read.
#[derive(Debug, Default)]
pub struct AtomicConnectionMetrics {
    // Hot line: updated on every fast-path point lookup and statement completion.
    fast_point_hits: AtomicU64,
    fast_point_misses: AtomicU64,
    total_statements: AtomicU64,
    rows_read: AtomicU64,
    rows_written: AtomicU64,
    btree_seeks: AtomicU64,
    btree_table_seeks: AtomicU64,
    vm_steps: AtomicU64,
    insn_executed: AtomicU64,
    max_rows_read_per_statement: AtomicU64,
    max_vm_steps_per_statement: AtomicU64,
    search_count: AtomicI64,

    // Cold statement counters.
    reprepares: AtomicU64,
    custom_plans: AtomicU64,
    fullscan_steps: AtomicU64,
    index_steps: AtomicU64,
    sort_operations: AtomicU64,
    filter_operations: AtomicU64,
    star_filter_probes: AtomicU64,
    star_filter_rejects: AtomicU64,
    star_filter_bytes: AtomicU64,
    star_filter_reorders: AtomicU64,
    btree_index_seeks: AtomicU64,
    btree_deferred_seeks: AtomicU64,
    btree_next: AtomicU64,
    btree_prev: AtomicU64,
    sort_units_bits: AtomicU64,

    // Cold hash-join counters.
    hj_spill_bytes_written: AtomicU64,
    hj_spill_chunks: AtomicU64,
    hj_spill_max_chunks_per_partition: AtomicU64,
    hj_spill_max_partition_bytes: AtomicU64,
    hj_load_bytes_read: AtomicU64,
    hj_probe_calls: AtomicU64,
    hj_build_rows: AtomicU64,
    hj_probe_spill_bytes_written: AtomicU64,
    hj_probe_spill_chunks: AtomicU64,
    hj_grace_partitions_processed: AtomicU64,
    hj_grace_probe_rows_streamed: AtomicU64,
    hj_grace_probe_rows_buffered: AtomicU64,
    hj_grace_matches: AtomicU64,
    hj_merge_steps: AtomicU64,
    hj_merge_searches: AtomicU64,
    hj_merge_tables_hashed: AtomicU64,
}

/// Zero-lock mutation view returned by [`AtomicConnectionMetrics::write`] for API compatibility.
pub struct ConnectionMetricsWriter<'a>(&'a AtomicConnectionMetrics);

impl ConnectionMetricsWriter<'_> {
    #[inline]
    pub fn record_statement(&mut self, metrics: &vdbe::metrics::StatementMetrics) {
        self.0.record_statement(metrics);
    }

    #[inline]
    pub fn record_fast_rowid_point(&mut self, found: bool) {
        self.0.record_fast_rowid_point(found);
    }

    #[inline]
    pub fn record_fast_rowid_points(&mut self, runs: u64, found: u64) {
        self.0.record_fast_rowid_points(runs, found);
    }

    pub fn reset(&mut self) {
        self.0.reset();
    }
}

/// Read-only snapshot guard returned by [`AtomicConnectionMetrics::read`], dereferencing to
/// [`ConnectionMetrics`] identically to the prior `RwLockReadGuard` API with zero locking.
pub struct ConnectionMetricsSnapshot(ConnectionMetrics);

impl std::ops::Deref for ConnectionMetricsSnapshot {
    type Target = ConnectionMetrics;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AtomicConnectionMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a zero-lock write handle compatible with callers that previously used `.write()`.
    #[inline]
    pub fn write(&self) -> ConnectionMetricsWriter<'_> {
        ConnectionMetricsWriter(self)
    }

    /// Snapshots all connection metrics into a [`ConnectionMetricsSnapshot`] without taking any lock.
    pub fn read(&self) -> ConnectionMetricsSnapshot {
        let fast_hits = self.fast_point_hits.load(Ordering::Relaxed);
        let fast_runs = fast_hits.wrapping_add(self.fast_point_misses.load(Ordering::Relaxed));
        ConnectionMetricsSnapshot(ConnectionMetrics {
            total_statements: self
                .total_statements
                .load(Ordering::Relaxed)
                .wrapping_add(fast_runs),
            max_vm_steps_per_statement: self.max_vm_steps_per_statement.load(Ordering::Relaxed),
            max_rows_read_per_statement: self
                .max_rows_read_per_statement
                .load(Ordering::Relaxed)
                .max(u64::from(fast_hits != 0)),
            aggregate: vdbe::metrics::StatementMetrics {
                rows_read: self
                    .rows_read
                    .load(Ordering::Relaxed)
                    .wrapping_add(fast_hits),
                rows_written: self.rows_written.load(Ordering::Relaxed),
                vm_steps: self.vm_steps.load(Ordering::Relaxed),
                insn_executed: self.insn_executed.load(Ordering::Relaxed),
                reprepares: self.reprepares.load(Ordering::Relaxed),
                custom_plans: self.custom_plans.load(Ordering::Relaxed),
                fullscan_steps: self.fullscan_steps.load(Ordering::Relaxed),
                index_steps: self.index_steps.load(Ordering::Relaxed),
                sort_operations: self.sort_operations.load(Ordering::Relaxed),
                filter_operations: self.filter_operations.load(Ordering::Relaxed),
                star_filter_probes: self.star_filter_probes.load(Ordering::Relaxed),
                star_filter_rejects: self.star_filter_rejects.load(Ordering::Relaxed),
                star_filter_bytes: self.star_filter_bytes.load(Ordering::Relaxed),
                star_filter_reorders: self.star_filter_reorders.load(Ordering::Relaxed),
                btree_seeks: self
                    .btree_seeks
                    .load(Ordering::Relaxed)
                    .wrapping_add(fast_runs),
                btree_table_seeks: self
                    .btree_table_seeks
                    .load(Ordering::Relaxed)
                    .wrapping_add(fast_runs),
                btree_index_seeks: self.btree_index_seeks.load(Ordering::Relaxed),
                btree_deferred_seeks: self.btree_deferred_seeks.load(Ordering::Relaxed),
                btree_next: self.btree_next.load(Ordering::Relaxed),
                btree_prev: self.btree_prev.load(Ordering::Relaxed),
                search_count: self.search_count.load(Ordering::Relaxed),
                hash_join: vdbe::metrics::HashJoinMetrics {
                    spill_bytes_written: self.hj_spill_bytes_written.load(Ordering::Relaxed),
                    spill_chunks: self.hj_spill_chunks.load(Ordering::Relaxed),
                    spill_max_chunks_per_partition: self
                        .hj_spill_max_chunks_per_partition
                        .load(Ordering::Relaxed),
                    spill_max_partition_bytes: self
                        .hj_spill_max_partition_bytes
                        .load(Ordering::Relaxed),
                    load_bytes_read: self.hj_load_bytes_read.load(Ordering::Relaxed),
                    probe_calls: self.hj_probe_calls.load(Ordering::Relaxed),
                    build_rows: self.hj_build_rows.load(Ordering::Relaxed),
                    probe_spill_bytes_written: self
                        .hj_probe_spill_bytes_written
                        .load(Ordering::Relaxed),
                    probe_spill_chunks: self.hj_probe_spill_chunks.load(Ordering::Relaxed),
                    grace_partitions_processed: self
                        .hj_grace_partitions_processed
                        .load(Ordering::Relaxed),
                    grace_probe_rows_streamed: self
                        .hj_grace_probe_rows_streamed
                        .load(Ordering::Relaxed),
                    grace_probe_rows_buffered: self
                        .hj_grace_probe_rows_buffered
                        .load(Ordering::Relaxed),
                    grace_matches: self.hj_grace_matches.load(Ordering::Relaxed),
                    merge_steps: self.hj_merge_steps.load(Ordering::Relaxed),
                    merge_searches: self.hj_merge_searches.load(Ordering::Relaxed),
                    merge_tables_hashed: self.hj_merge_tables_hashed.load(Ordering::Relaxed),
                },
                sort_units: f64::from_bits(self.sort_units_bits.load(Ordering::Relaxed)),
            },
        })
    }

    /// Records one completed fast-path rowid point lookup in one atomic add.
    #[inline]
    pub fn record_fast_rowid_point(&self, found: bool) {
        if found {
            self.fast_point_hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.fast_point_misses.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records `runs` completed fast-path rowid point lookups, clamping `found` to `runs`.
    #[inline]
    pub fn record_fast_rowid_points(&self, runs: u64, found: u64) {
        if runs == 0 {
            return;
        }
        let hits = found.min(runs);
        if hits != 0 {
            self.fast_point_hits.fetch_add(hits, Ordering::Relaxed);
            if self.max_rows_read_per_statement.load(Ordering::Relaxed) == 0 {
                self.max_rows_read_per_statement
                    .fetch_max(1, Ordering::Relaxed);
            }
        }
        let misses = runs.saturating_sub(hits);
        if misses != 0 {
            self.fast_point_misses.fetch_add(misses, Ordering::Relaxed);
        }
    }

    /// Records one completed statement's metrics with zero locking, skipping zero counters.
    #[inline]
    pub fn record_statement(&self, m: &vdbe::metrics::StatementMetrics) {
        self.total_statements.fetch_add(1, Ordering::Relaxed);
        if m.rows_read != 0 {
            self.rows_read.fetch_add(m.rows_read, Ordering::Relaxed);
            if m.rows_read > self.max_rows_read_per_statement.load(Ordering::Relaxed) {
                self.max_rows_read_per_statement
                    .fetch_max(m.rows_read, Ordering::Relaxed);
            }
        }
        if m.rows_written != 0 {
            self.rows_written
                .fetch_add(m.rows_written, Ordering::Relaxed);
        }
        if m.vm_steps != 0 {
            self.vm_steps.fetch_add(m.vm_steps, Ordering::Relaxed);
            if m.vm_steps > self.max_vm_steps_per_statement.load(Ordering::Relaxed) {
                self.max_vm_steps_per_statement
                    .fetch_max(m.vm_steps, Ordering::Relaxed);
            }
        }
        if m.insn_executed != 0 {
            self.insn_executed
                .fetch_add(m.insn_executed, Ordering::Relaxed);
        }
        if m.btree_seeks != 0 {
            self.btree_seeks.fetch_add(m.btree_seeks, Ordering::Relaxed);
        }
        if m.btree_table_seeks != 0 {
            self.btree_table_seeks
                .fetch_add(m.btree_table_seeks, Ordering::Relaxed);
        }
        if m.search_count != 0 {
            self.search_count
                .fetch_add(m.search_count, Ordering::Relaxed);
        }
        // Cold statement counters — skip when all zero.
        let cold_nonzero = (m.reprepares
            | m.custom_plans
            | m.fullscan_steps
            | m.index_steps
            | m.sort_operations
            | m.filter_operations
            | m.star_filter_probes
            | m.star_filter_rejects
            | m.star_filter_bytes
            | m.star_filter_reorders
            | m.btree_index_seeks
            | m.btree_deferred_seeks
            | m.btree_next
            | m.btree_prev)
            != 0
            || m.sort_units != 0.0;
        if cold_nonzero {
            self.record_cold_statement_fields(m);
        }
        let hj = &m.hash_join;
        let hj_nonzero = (hj.spill_bytes_written
            | hj.spill_chunks
            | hj.spill_max_chunks_per_partition
            | hj.spill_max_partition_bytes
            | hj.load_bytes_read
            | hj.probe_calls
            | hj.build_rows
            | hj.probe_spill_bytes_written
            | hj.probe_spill_chunks
            | hj.grace_partitions_processed
            | hj.grace_probe_rows_streamed
            | hj.grace_probe_rows_buffered
            | hj.grace_matches
            | hj.merge_steps
            | hj.merge_searches
            | hj.merge_tables_hashed)
            != 0;
        if hj_nonzero {
            self.record_hash_join_fields(hj);
        }
    }

    #[cold]
    fn record_cold_statement_fields(&self, m: &vdbe::metrics::StatementMetrics) {
        if m.reprepares != 0 {
            self.reprepares.fetch_add(m.reprepares, Ordering::Relaxed);
        }
        if m.custom_plans != 0 {
            self.custom_plans
                .fetch_add(m.custom_plans, Ordering::Relaxed);
        }
        if m.fullscan_steps != 0 {
            self.fullscan_steps
                .fetch_add(m.fullscan_steps, Ordering::Relaxed);
        }
        if m.index_steps != 0 {
            self.index_steps.fetch_add(m.index_steps, Ordering::Relaxed);
        }
        if m.sort_operations != 0 {
            self.sort_operations
                .fetch_add(m.sort_operations, Ordering::Relaxed);
        }
        if m.filter_operations != 0 {
            self.filter_operations
                .fetch_add(m.filter_operations, Ordering::Relaxed);
        }
        if m.star_filter_probes != 0 {
            self.star_filter_probes
                .fetch_add(m.star_filter_probes, Ordering::Relaxed);
        }
        if m.star_filter_rejects != 0 {
            self.star_filter_rejects
                .fetch_add(m.star_filter_rejects, Ordering::Relaxed);
        }
        if m.star_filter_bytes != 0 {
            self.star_filter_bytes
                .fetch_max(m.star_filter_bytes, Ordering::Relaxed);
        }
        if m.star_filter_reorders != 0 {
            self.star_filter_reorders
                .fetch_add(m.star_filter_reorders, Ordering::Relaxed);
        }
        if m.btree_index_seeks != 0 {
            self.btree_index_seeks
                .fetch_add(m.btree_index_seeks, Ordering::Relaxed);
        }
        if m.btree_deferred_seeks != 0 {
            self.btree_deferred_seeks
                .fetch_add(m.btree_deferred_seeks, Ordering::Relaxed);
        }
        if m.btree_next != 0 {
            self.btree_next.fetch_add(m.btree_next, Ordering::Relaxed);
        }
        if m.btree_prev != 0 {
            self.btree_prev.fetch_add(m.btree_prev, Ordering::Relaxed);
        }
        if m.sort_units != 0.0 {
            let delta = m.sort_units;
            let _ = self
                .sort_units_bits
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |bits| {
                    Some((f64::from_bits(bits) + delta).to_bits())
                });
        }
    }

    #[cold]
    fn record_hash_join_fields(&self, hj: &vdbe::metrics::HashJoinMetrics) {
        if hj.spill_bytes_written != 0 {
            self.hj_spill_bytes_written
                .fetch_add(hj.spill_bytes_written, Ordering::Relaxed);
        }
        if hj.spill_chunks != 0 {
            self.hj_spill_chunks
                .fetch_add(hj.spill_chunks, Ordering::Relaxed);
        }
        if hj.spill_max_chunks_per_partition != 0 {
            self.hj_spill_max_chunks_per_partition
                .fetch_max(hj.spill_max_chunks_per_partition, Ordering::Relaxed);
        }
        if hj.spill_max_partition_bytes != 0 {
            self.hj_spill_max_partition_bytes
                .fetch_max(hj.spill_max_partition_bytes, Ordering::Relaxed);
        }
        if hj.load_bytes_read != 0 {
            self.hj_load_bytes_read
                .fetch_add(hj.load_bytes_read, Ordering::Relaxed);
        }
        if hj.probe_calls != 0 {
            self.hj_probe_calls
                .fetch_add(hj.probe_calls, Ordering::Relaxed);
        }
        if hj.build_rows != 0 {
            self.hj_build_rows
                .fetch_add(hj.build_rows, Ordering::Relaxed);
        }
        if hj.probe_spill_bytes_written != 0 {
            self.hj_probe_spill_bytes_written
                .fetch_add(hj.probe_spill_bytes_written, Ordering::Relaxed);
        }
        if hj.probe_spill_chunks != 0 {
            self.hj_probe_spill_chunks
                .fetch_add(hj.probe_spill_chunks, Ordering::Relaxed);
        }
        if hj.grace_partitions_processed != 0 {
            self.hj_grace_partitions_processed
                .fetch_add(hj.grace_partitions_processed, Ordering::Relaxed);
        }
        if hj.grace_probe_rows_streamed != 0 {
            self.hj_grace_probe_rows_streamed
                .fetch_add(hj.grace_probe_rows_streamed, Ordering::Relaxed);
        }
        if hj.grace_probe_rows_buffered != 0 {
            self.hj_grace_probe_rows_buffered
                .fetch_add(hj.grace_probe_rows_buffered, Ordering::Relaxed);
        }
        if hj.grace_matches != 0 {
            self.hj_grace_matches
                .fetch_add(hj.grace_matches, Ordering::Relaxed);
        }
        if hj.merge_steps != 0 {
            self.hj_merge_steps
                .fetch_add(hj.merge_steps, Ordering::Relaxed);
        }
        if hj.merge_searches != 0 {
            self.hj_merge_searches
                .fetch_add(hj.merge_searches, Ordering::Relaxed);
        }
        if hj.merge_tables_hashed != 0 {
            self.hj_merge_tables_hashed
                .fetch_add(hj.merge_tables_hashed, Ordering::Relaxed);
        }
    }

    pub fn reset(&self) {
        self.fast_point_hits.store(0, Ordering::Relaxed);
        self.fast_point_misses.store(0, Ordering::Relaxed);
        self.total_statements.store(0, Ordering::Relaxed);
        self.rows_read.store(0, Ordering::Relaxed);
        self.rows_written.store(0, Ordering::Relaxed);
        self.btree_seeks.store(0, Ordering::Relaxed);
        self.btree_table_seeks.store(0, Ordering::Relaxed);
        self.vm_steps.store(0, Ordering::Relaxed);
        self.insn_executed.store(0, Ordering::Relaxed);
        self.max_rows_read_per_statement.store(0, Ordering::Relaxed);
        self.max_vm_steps_per_statement.store(0, Ordering::Relaxed);
        self.search_count.store(0, Ordering::Relaxed);
        self.reprepares.store(0, Ordering::Relaxed);
        self.custom_plans.store(0, Ordering::Relaxed);
        self.fullscan_steps.store(0, Ordering::Relaxed);
        self.index_steps.store(0, Ordering::Relaxed);
        self.sort_operations.store(0, Ordering::Relaxed);
        self.filter_operations.store(0, Ordering::Relaxed);
        self.star_filter_probes.store(0, Ordering::Relaxed);
        self.star_filter_rejects.store(0, Ordering::Relaxed);
        self.star_filter_bytes.store(0, Ordering::Relaxed);
        self.star_filter_reorders.store(0, Ordering::Relaxed);
        self.btree_index_seeks.store(0, Ordering::Relaxed);
        self.btree_deferred_seeks.store(0, Ordering::Relaxed);
        self.btree_next.store(0, Ordering::Relaxed);
        self.btree_prev.store(0, Ordering::Relaxed);
        self.sort_units_bits.store(0, Ordering::Relaxed);
        self.hj_spill_bytes_written.store(0, Ordering::Relaxed);
        self.hj_spill_chunks.store(0, Ordering::Relaxed);
        self.hj_spill_max_chunks_per_partition
            .store(0, Ordering::Relaxed);
        self.hj_spill_max_partition_bytes
            .store(0, Ordering::Relaxed);
        self.hj_load_bytes_read.store(0, Ordering::Relaxed);
        self.hj_probe_calls.store(0, Ordering::Relaxed);
        self.hj_build_rows.store(0, Ordering::Relaxed);
        self.hj_probe_spill_bytes_written
            .store(0, Ordering::Relaxed);
        self.hj_probe_spill_chunks.store(0, Ordering::Relaxed);
        self.hj_grace_partitions_processed
            .store(0, Ordering::Relaxed);
        self.hj_grace_probe_rows_streamed
            .store(0, Ordering::Relaxed);
        self.hj_grace_probe_rows_buffered
            .store(0, Ordering::Relaxed);
        self.hj_grace_matches.store(0, Ordering::Relaxed);
        self.hj_merge_steps.store(0, Ordering::Relaxed);
        self.hj_merge_searches.store(0, Ordering::Relaxed);
        self.hj_merge_tables_hashed.store(0, Ordering::Relaxed);
    }
}

/// Database connection handle.
///
/// If you add a setting that affects SQL compilation or execution, call
/// `bump_prepare_context_generation()` in its setter so cached prepared
/// statements know they need to be reprepared.
/// Connection-local schema snapshot paired with the `Database::schema` publish epoch it was last
/// reconciled against (`0` whenever local mutations invalidate it) and an atomic copy of its
/// `schema_version` for lock-free version checks (`no-shared-writes`).
pub(crate) struct ConnSchema {
    inner: RwLock<Arc<Schema>>,
    adopted_epoch: AtomicU64,
    schema_version: AtomicU32,
    /// Strictly monotonic counter bumped whenever `inner` is locked for mutation, letting
    /// connection-local statement caches verify schema identity in one lock-free atomic load.
    generation: AtomicU64,
}

impl ConnSchema {
    #[inline]
    pub(crate) fn new(schema: Arc<Schema>, adopted_epoch: u64) -> Self {
        let version = schema.schema_version;
        Self {
            inner: RwLock::new(schema),
            adopted_epoch: AtomicU64::new(adopted_epoch),
            schema_version: AtomicU32::new(version),
            generation: AtomicU64::new(1),
        }
    }

    #[inline]
    pub(crate) fn read(&self) -> crate::sync::RwLockReadGuard<'_, Arc<Schema>> {
        self.inner.read()
    }

    #[inline]
    pub(crate) fn write(&self) -> ConnSchemaWriteGuard<'_> {
        let guard = self.inner.write();
        self.adopted_epoch.store(0, Ordering::Release);
        ConnSchemaWriteGuard {
            guard,
            schema_version: &self.schema_version,
            generation: &self.generation,
        }
    }

    #[inline]
    pub(crate) fn adopted_epoch(&self) -> u64 {
        self.adopted_epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn set_adopted_epoch(&self, epoch: u64) {
        self.adopted_epoch.store(epoch, Ordering::Release);
    }

    #[inline]
    pub(crate) fn version(&self) -> u32 {
        self.schema_version.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }
}

pub(crate) struct ConnSchemaWriteGuard<'a> {
    guard: crate::sync::RwLockWriteGuard<'a, Arc<Schema>>,
    schema_version: &'a AtomicU32,
    generation: &'a AtomicU64,
}

impl Deref for ConnSchemaWriteGuard<'_> {
    type Target = Arc<Schema>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl DerefMut for ConnSchemaWriteGuard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl Drop for ConnSchemaWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.schema_version
            .store(self.guard.schema_version, Ordering::Release);
        self.generation.fetch_add(1, Ordering::Release);
    }
}

pub struct Connection {
    /// Amphora (AUDIT 3.3): this connection's own count of its sampled seeks, hash builds and
    /// hash probes (`LearnedCosts::sampled`), so no shared counter is written on every run.
    pub(crate) cost_runs: crate::translate::optimizer::learned_costs::RunCounts,
    /// Amphora (G7 step 2, `AC-NS.2.1`): the versioned storage its B-trees are on, when switched
    /// on (`storage::versioned::switch`); else the pager's.
    pub(crate) versioned: Option<Arc<crate::storage::versioned::switch::Switch>>,
    /// Amphora (docs/design/postgres.md section 8): the open transaction the statement that last
    /// yielded waits for ([`Connection::take_row_wait`]).
    pub(crate) row_wait: crate::sync::Mutex<Option<u64>>,
    /// Amphora (G7 step 2, `AC-NS.2.1`): each attached database's own versioned storage, by its
    /// database index, when the main database's B-trees are on one: an attached database's trees
    /// are its own, never the main storage's, so the file reopened alone finds them.
    pub(crate) versioned_attached:
        RwLock<HashMap<usize, Arc<crate::storage::versioned::switch::Switch>>>,
    pub(crate) db: Arc<Database>,
    pub(super) context: Option<Arc<dyn Any + Send + Sync>>,
    pub(crate) pager: ArcSwap<Pager>,
    pub(crate) schema: ConnSchema,
    /// Per-database schema cache (database_index -> schema)
    /// Loaded lazily to avoid copying all schemas on connection open
    pub(super) database_schemas: RwLock<HashMap<usize, Arc<Schema>>>,
    /// Attached database schemas frozen for the duration of `with_read_only_snap` /
    /// `with_read_only_snap_at` so concurrent attached DDL cannot outrun pinned attached snapshots.
    pub(super) pinned_attached_schemas: RwLock<HashMap<usize, Arc<Schema>>>,
    /// Snapshot of this connection's private main `schema` captured at `begin_speculative` so
    /// speculative DDL is cleanly reverted on rollback, `abort_speculative`, or `finish_speculative`
    /// without poisoning this connection or leaking into live `Database::schema`.
    pub(crate) speculative_base_schema: crate::sync::Mutex<Option<Arc<Schema>>>,
    /// Whether to automatically commit transaction
    pub(crate) auto_commit: AtomicBool,
    pub(super) transaction_state: AtomicTransactionState,
    /// True when an unfinished write statement inside an explicit transaction
    /// was reset or dropped and there was no statement savepoint to undo only
    /// that statement. COMMIT must roll back the whole transaction.
    pub(crate) poisoned_tx: AtomicBool,
    /// Amphora: whether the statements this connection prepares now are an online schema change's
    /// own (see [`Connection::set_online_change_own`], CP-T1.12).
    pub(crate) online_change_own: AtomicBool,
    /// Amphora: whether a write statement in an explicit transaction keeps a statement journal
    /// (see [`Connection::set_statement_journals`]).
    pub(crate) statement_journals: AtomicBool,
    pub(super) last_insert_rowid: AtomicI64,
    pub(crate) changes: AtomicI64,
    pub(crate) total_changes: AtomicI64,
    pub(crate) syms: parking_lot::RwLock<SymbolTable>,
    pub(super) _shared_cache: bool,
    pub(super) cache_size: AtomicI32,
    /// Allowed automatic WAL maintenance actions for this connection.
    /// Stored as the `bits()` of a `WalAutoActions`. Default is
    /// `WalAutoActions::all_enabled()`. `wal_auto_actions_disable` clears
    /// every bit, opting out of both auto-checkpoint and WAL header
    /// restart — sync-engine consumers rely on the latter staying disabled
    /// because rotating the WAL header invalidates their published
    /// watermarks.
    pub(super) wal_auto_actions: AtomicU8,
    pub(super) wal_autocheckpoint: AtomicU32,
    /// Whether MVCC commits should include portable logical-change metadata in
    /// the logical log.
    ///
    /// This is off by default because the metadata is only useful for raw-log
    /// consumers such as sync clients.
    #[cfg(feature = "conn_raw_api")]
    pub(super) portable_logical_changes_enabled: AtomicBool,
    #[cfg(feature = "conn_raw_api")]
    pub(super) mvcc_log_metadata: RwLock<HashMap<String, String>>,
    pub(super) capture_data_changes: RwLock<Option<CaptureDataChangesInfo>>,
    /// CDC v2: transaction ID for grouping CDC records by transaction.
    /// -1 means unset (will be assigned on first CDC write in the transaction).
    pub(crate) cdc_transaction_id: AtomicI64,
    pub(super) closed: AtomicBool,
    /// Per-connection state for the `TEMP` schema (pager, last-committed
    /// snapshot, dirty-schema flag). See `TempDbContext`.
    pub(crate) temp: TempDbContext,
    /// Attached databases
    pub(super) attached_databases: RwLock<DatabaseCatalog>,
    /// Set before the first temp or attached database is installed and
    /// never cleared, so the statement paths that visit the non-main pagers
    /// can skip the catalog locks while no such pager can exist.
    pub(super) has_non_main_pagers: AtomicBool,
    pub(super) query_only: AtomicBool,
    /// SQLITE_DBCONFIG_FP_DIGITS (c3ref/c_dbconfig_defensive.html; lane G12): the significant digits
    /// this connection writes a REAL as text with (CAST, `||`, TEXT affinity, printf's text forms).
    pub(super) fp_digits: AtomicU8,
    /// Amphora: statements prepared from now on count the rows of their table accesses and
    /// joins (`vdbe/row_counts.rs`).
    pub(super) row_counters: AtomicBool,
    /// Amphora (PL.12): what prepared statements plan each run with (`plan_cache.rs`), as
    /// [crate::PlanCacheMode::to_u8] gives it.
    pub(super) plan_cache_mode: AtomicU8,
    pub(super) vdbe_trace: AtomicBool,
    /// If enabled, the UPDATE/DELETE statements must have a WHERE clause
    pub(super) dml_require_where: AtomicBool,
    /// PRAGMA count_changes: when ON, each INSERT, UPDATE and DELETE returns
    /// one row with the number of rows it changed.
    pub(super) count_changes: AtomicBool,
    /// PRAGMA fts_merge_threshold: number of visible FTS index segments a
    /// statement flush may leave behind before the write path merges them.
    /// 0 disables write-path merging.
    pub(super) fts_merge_threshold: AtomicI64,
    /// SQLite DQS misfeature: when ON (default), unresolved double-quoted identifiers
    /// in DML statements fall back to string literals instead of raising an error.
    pub(super) dqs_dml: AtomicBool,
    /// Deprecated pragma: when ON, column names include table prefix (TABLE.COLUMN)
    pub(super) full_column_names: AtomicBool,
    /// Deprecated pragma: when ON (default), column refs use just the column name
    pub(super) short_column_names: AtomicBool,
    /// Simulator-only planner control used by the differential fuzzer.
    #[cfg(feature = "simulator")]
    pub(super) subquery_unnesting_mode: AtomicSubqueryUnnestingMode,
    /// Amphora: see [`Connection::set_join_methods`].
    pub(super) join_methods: AtomicJoinMethods,
    pub(super) join_search_budget: AtomicJoinSearchBudget,
    /// Amphora (PL.8, lane pl8-16): `Connection::set_carried_join_orders`.
    pub(super) carried_join_orders: AtomicCarriedJoinOrders,
    /// Amphora (PL.8, lane pl8-20): `Connection::set_bushy_left_join_probes`.
    pub(super) bushy_left_join_probes: AtomicBushyLeftJoinProbes,
    /// Amphora (PL.8, lane pl8-17): `Connection::set_background_search`.
    pub(super) background_search: AtomicBackgroundSearch,
    /// Amphora (PL.8, lane pl8-17): the exact searches waiting for this connection to go idle
    /// (`BackgroundSearch::Idle`).
    pub(crate) idle_searches: crate::background_search::IdleSearches,
    /// Amphora: see [`Connection::set_star_filters`].
    pub(super) star_filters: AtomicStarFilters,
    /// Amphora: see [`Connection::set_is_value_estimate`].
    pub(super) is_value_estimate: AtomicIsValueEstimate,
    /// Amphora: see [`Connection::set_star_filter_order`].
    pub(super) star_filter_order: AtomicStarFilterOrder,
    /// Amphora: see [`Connection::set_sorted_fetches`].
    pub(super) sorted_fetches: AtomicBool,
    /// Amphora: see [`Connection::set_adaptive_joins`].
    pub(super) adaptive_joins: AtomicBool,
    /// Amphora (PL.13): how many joins switched from seeks to a hash table while running; see
    /// [`Connection::adaptive_join_switches`].
    pub(super) adaptive_join_switches: AtomicU64,
    /// Amphora (PL.13): how many adaptive joins' hash tables held rows past their estimate's
    /// error, so their statements are prepared again; see [`Connection::adaptive_replans`].
    pub(super) adaptive_replans: AtomicU64,
    /// Amphora (PL.13): planner-chosen hash joins' builds counted against their estimates; see
    /// [`Connection::adaptive_build_checks`].
    pub(super) adaptive_build_checks: AtomicU64,
    /// Amphora (PL.13, lane replan-5): see [`Connection::adaptive_filter_checks`].
    pub(super) adaptive_filter_checks: AtomicU64,
    /// Amphora (PL.13, lane replan-5): see [`Connection::adaptive_filter_corrections`].
    pub(super) adaptive_filter_corrections: AtomicU64,
    /// Amphora (PL.13, lane replan-5): see [`Connection::adaptive_sort_checks`].
    pub(super) adaptive_sort_checks: AtomicU64,
    /// Amphora (PL.13, lane replan-6): see [`Connection::adaptive_subquery_checks`].
    pub(super) adaptive_subquery_checks: AtomicU64,
    /// Amphora: see [`Connection::set_adaptive_handoff`].
    pub(super) adaptive_handoff: AtomicBool,
    /// Amphora (PL.13): how many runs an adaptive join's build handed to a second prepare; see
    /// [`Connection::adaptive_handoffs`].
    pub(super) adaptive_handoffs: AtomicU64,
    /// Amphora (PL.13): the seek's, hash build's and hash probe's weights a test pins in place of
    /// the learned ones (`Connection::pin_cost_weights`, the simulator's); None: the learned ones.
    pub(super) pinned_cost_weights:
        crate::sync::RwLock<Option<crate::translate::optimizer::learned_costs::LearnedWeights>>,
    /// Amphora: see [`Connection::set_automatic_indexes`].
    pub(super) automatic_indexes: AtomicBool,
    /// Amphora: see [`Connection::set_parallel_mode`].
    pub(super) parallel_mode: AtomicBool,
    /// Amphora: see [`Connection::set_parallel_limit`].
    pub(super) parallel_limit: AtomicBool,
    /// Amphora: see [`Connection::set_parallel_cores`]; 0 is the machine's every core.
    pub(super) parallel_cores: std::sync::atomic::AtomicUsize,
    /// Amphora: see [`Connection::set_parallel_join_direct`].
    pub(super) parallel_join_direct: AtomicBool,
    /// Amphora: see [`Connection::set_parallel_outer_probe`].
    pub(super) parallel_outer_probe: AtomicOuterJoinProbe,
    /// Amphora: see [`Connection::set_parallel_searched_links`].
    pub(super) parallel_searched_links: AtomicSearchedLinks,
    /// Amphora: see [`Connection::set_real_sums`].
    pub(super) real_sums: AtomicRealSums,
    /// Amphora: the machine's measured costs of a worker and a morsel (QT.6), measured by the
    /// first parallel statement and learned by every one after.
    pub(crate) morsel_costs: crate::sync::Mutex<Option<crate::vdbe::morsel::MachineCosts>>,
    /// Amphora (QT.6, lane qs6-7): the rows workers ran through a copy of a statement's loop body.
    pub(crate) morsel_body_rows: AtomicU64,
    /// Amphora (QT.6, lane qs6-10): the hash tables the hook built for joins, a chain's links each.
    pub(crate) morsel_join_links: AtomicU64,
    /// Amphora: the joined rows whose outputs were copied, no body run (lane qs6-13).
    pub(crate) morsel_join_direct_rows: AtomicU64,
    /// Amphora (QT.6, lane qs6-15): what the outer joins on morsels did in each orientation.
    pub(crate) morsel_outer: crate::vdbe::morsel_scan::OuterCounters,
    /// Amphora (QT.6, lane qs6-16): the links built from a table the planner reads by a seek,
    /// and of those, the ones read by a seek per joined row.
    pub(crate) morsel_searched_links: AtomicU64,
    pub(crate) morsel_seek_links: AtomicU64,
    /// Amphora: see [`Connection::set_vectorized_scans`].
    pub(super) vectorized_scans: AtomicBool,
    /// Per-connection runtime extension loading flag.
    pub(super) enable_load_extension: AtomicBool,
    /// Cumulative count of autonomous sequence inner-tx retries (each
    /// `WriteWriteConflict` / `BusySnapshot` / `Conflict` that
    /// `op_sequence_commit_inner_tx` absorbs via its retry budget bumps
    /// this). Lives on the connection rather than `ProgramState` because
    /// autocommit nextval/setval allocates a fresh `ProgramState` per
    /// statement — the per-state counter resets on every Step and can't
    /// witness across-statement contention. Tests use this counter to
    /// assert the hot path is conflict-free: any non-zero increment on
    /// a non-CYCLE nextval means inline backing-table compaction
    /// (or another contended write) was reintroduced.
    pub(crate) sequence_inner_retries: AtomicU64,
    pub(crate) mv_tx: RwLock<Option<(crate::mvcc::database::TxID, TransactionMode)>>,
    /// Per-attached-database MVCC transactions.
    /// Main DB uses `mv_tx` above for zero-cost hot path access.
    pub(crate) attached_mv_txs:
        RwLock<HashMap<usize, (crate::mvcc::database::TxID, TransactionMode)>>,
    #[cfg(any(test, injected_yields))]
    pub(super) yield_injector: RwLock<Option<Arc<dyn YieldInjector>>>,
    #[cfg(any(test, injected_yields))]
    pub(super) failure_injector: RwLock<Option<Arc<dyn FailureInjector>>>,
    #[cfg(any(test, injected_yields))]
    pub(super) yield_instance_id_counter: AtomicU64,

    /// Per-connection view transaction states for uncommitted changes. This represents
    /// one entry per view that was touched in the transaction.
    pub(crate) view_transaction_states: AllViewsTxState,
    /// Connection-level metrics aggregation
    pub metrics: AtomicConnectionMetrics,
    /// Greater than zero if connection executes a program within a program
    /// This is necessary in order for connection to not "finalize" transaction (commit/abort) when program ends
    /// (because parent program is still pending and it will handle "finalization" instead)
    ///
    /// The state is integer as we may want to spawn deep nested programs (e.g. Root -[run]-> S1 -[run]-> S2 -[run]-> ...)
    /// and we need to track current nestedness depth in order to properly understand when we will reach the root back again
    pub(super) nestedness: AtomicI32,
    /// Stack of currently compiling triggers to prevent recursive trigger subprogram compilation
    pub(super) compiling_triggers: RwLock<Vec<Arc<Trigger>>>,
    /// Stack of currently executing triggers to prevent recursive trigger execution
    /// Only prevents the same trigger from firing again, allowing different triggers on the same table to fire
    pub(super) executing_triggers: RwLock<Vec<Arc<Trigger>>>,
    pub(crate) encryption_key: RwLock<Option<EncryptionKey>>,
    pub(super) encryption_cipher_mode: AtomicCipherMode,
    pub(super) sync_mode: AtomicSyncMode,
    pub(super) temp_store: AtomicTempStore,
    pub(super) data_sync_retry: AtomicBool,
    /// Busy handler for lock contention
    /// Default is BusyHandler::None (return SQLITE_BUSY immediately)
    pub(super) busy_handler: RwLock<BusyHandler>,
    /// Amphora (lane constants-22): true when a busy statement waits on SQLite's schedule (the
    /// control, [`BusyWake::Schedule`]) instead of a lock's release.
    pub(super) busy_schedule: AtomicBool,
    /// Step-based progress callback for SQLite-compatible cancellation hooks.
    pub(super) progress_handler: ProgressHandler,
    /// Maximum execution time for a single statement on this connection.
    /// `Duration::ZERO` means disabled.
    pub(super) query_timeout_ms: AtomicU64,
    /// True when sqlite3_interrupt()-style cancellation is pending for active root statements.
    pub(super) interrupt_requested: AtomicBool,
    /// Whether this is an internal connection used for MVCC bootstrap
    pub(super) is_mvcc_bootstrap_connection: AtomicBool,
    /// Whether pragma foreign_keys=ON for this connection
    pub(super) fk_pragma: AtomicBool,
    /// Whether pragma recursive_triggers=ON for this connection
    pub(super) recursive_triggers: AtomicBool,
    pub(crate) fk_deferred_violations: AtomicIsize,
    /// Number of active top-level write statements on this connection.
    ///
    /// This is currently only 0 or 1. We return Busy instead of allowing a
    /// second same-connection writer to start.
    pub(crate) n_active_writes: AtomicI32,
    /// Number of active root statements currently executing on this connection.
    /// This is Turso's equivalent of SQLite's top-level active-VDBE count
    /// (`db->nVdbeActive`) for user statements, excluding internal helpers and
    /// subprogram execution.
    pub(crate) n_active_root_statements: AtomicI32,
    /// How many of `n_active_root_statements` are parked incremental blob
    /// handles. A blob handle keeps a Root statement open from `blob_open`
    /// until close, but between blob operations it just sits on its row, so
    /// explicit checkpoints subtract these instead of treating them as
    /// statements in progress (SQLite checkpoints fine with open blob
    /// handles; a handle re-positions on its next blob operation after the
    /// checkpoint's cache clear).
    pub(crate) n_active_blob_statements: AtomicI32,
    /// Prevents root statements and explicit checkpoints from overlapping on this connection.
    pub(crate) statement_activity: Arc<Mutex<StatementActivity>>,
    /// Lock-free Dekker mirror of `StatementActivity::explicit_checkpoint_active` so
    /// [`Connection::start_root_statement`] avoids acquiring `statement_activity` when no
    /// explicit checkpoint is active.
    pub(crate) explicit_checkpoint_active: Arc<AtomicBool>,
    /// Whether pragma ignore_check_constraints=ON for this connection
    pub(super) check_constraints_pragma: AtomicBool,
    /// Track when each virtual table instance is currently in transaction.
    pub(crate) vtab_txn_states: RwLock<HashSet<u64>>,
    /// One prepared cursor per index-method attachment touched by the active
    /// database transaction. Statement reset transfers cursors here so the
    /// eventual transaction outcome is delivered exactly once per attachment.
    pub(crate) index_method_tx_cursors:
        Mutex<Vec<crate::index_method::TransactionIndexMethodCursor>>,
    /// True while `index_method_tx_cursors` may be non-empty. Lets every
    /// commit/rollback skip the mutex and sort when no index method was ever
    /// touched — the overwhelmingly common case.
    pub(crate) has_index_method_tx_cursors: crate::sync::atomic::AtomicBool,
    /// Connection-level named savepoint stack used to mirror savepoint state
    /// onto temp/attached databases that start participating after SAVEPOINT.
    pub(crate) named_savepoints: RwLock<Vec<NamedSavepointFrame>>,
    /// True while this connection is rebuilding its schema from sqlite_schema.
    /// Internal helper statements used during reload must not recursively
    /// trigger another schema reparse on the same connection.
    pub(crate) schema_reparse_in_progress: AtomicBool,
    /// Generation counter bumped whenever any setting that affects PrepareContext
    /// changes. Allows prepared statements to cheaply detect when they need to be
    /// reprepared (single u64 comparison instead of rebuilding the full context).
    /// IMPORTANT: this is a bit of a regression landmine because the generation
    /// MUST be incremented whenever any setting that affects PrepareContext changes,
    /// and this is not currently centralized; each setter bumps the generation individually.
    pub(crate) prepare_context_generation: AtomicU64,
    /// Per-connection last-returned value for each sequence (for currval()).
    pub(crate) sequence_currvals: RwLock<HashMap<String, i64>>,
}

// SAFETY: This needs to be audited for thread safety.
// See: https://github.com/tursodatabase/turso/issues/1552
crate::assert::assert_send_sync!(Connection);

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.is_closed() {
            // A handle dropped mid-transaction rolls that transaction back
            // below, so parked index-method cursors must receive the same
            // rollback outcome they would get from an explicit close().
            self.index_methods_on_transaction_rolled_back();

            // Roll back any active MVCC transactions so that MvStore entries
            // don't leak and block future checkpoints.  The tx may have
            // already been committed/aborted externally (e.g. by tests that
            // manipulate MvStore directly), so only rollback if still active.
            if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                if let Some(tx_id) = self.get_mv_tx_id() {
                    let pager = self.pager.load();
                    if mv_store.is_tx_rollbackable(tx_id) {
                        mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
                    } else {
                        self.set_mv_tx(None);
                    }
                    pager.end_read_tx();
                }
            }
            self.rollback_attached_mvcc_txs(false);

            // Release any WAL locks the connection might be holding.
            // This prevents deadlocks if a connection is dropped (e.g., due to a panic)
            // while holding a read or write lock.
            let pager = self.pager.load();
            // AC-NS.2.1. A writer abandoned by its connection must release its versions and wake
            // table waiters before another connection acquires its WAL locks: every versioned
            // transaction it holds, a nested statement's or an autocommit statement's cut short
            // among them, whatever the connection's own transaction state says.
            if let Err(error) = self.each_versioned(|switch| {
                if switch.is_idle_clean() {
                    Ok(())
                } else {
                    switch.finish(true)
                }
            }) {
                tracing::error!(
                    %error,
                    "failed to roll back open versioned transaction on connection drop"
                );
            }
            if self.versioned.is_some() && self.get_tx_state() != TransactionState::None {
                pager.rollback_tx(self);
                self.rollback_attached_wal_txns();
            } else if self.versioned.is_some() && !self.get_auto_commit() {
                self.rollback_attached_wal_txns();
            }
            if let Err(error) = self.each_versioned(|switch| switch.sync()) {
                tracing::error!(%error, "failed to sync synchronous=OFF commits on connection drop");
            }
            if let Some(wal) = &pager.wal {
                if wal.holds_write_lock() {
                    wal.end_write_tx();
                }
                if wal.holds_read_lock() {
                    wal.end_read_tx();
                }
            }

            // Also release WAL locks on all attached database pagers
            self.with_all_attached_pagers_with_index(|attached_pagers| {
                for (_, attached_pager) in attached_pagers {
                    if let Some(wal) = &attached_pager.wal {
                        if wal.holds_write_lock() {
                            wal.end_write_tx();
                        }
                        if wal.holds_read_lock() {
                            wal.end_read_tx();
                        }
                    }
                }
            });

            // if connection wasn't properly closed, decrement the connection counter
            self.db
                .n_connections
                .fetch_sub(1, crate::sync::atomic::Ordering::SeqCst);
        }
        crate::storage::bulk_insert::forget_connection(self.skipping_id());
    }
}

struct ResolvedBulkTarget {
    database_id: usize,
    main_schema: Arc<Schema>,
    target_schema: Arc<Schema>,
    temp_schema: Option<Arc<Schema>>,
    resolved_table: Arc<crate::schema::Table>,
    expected_width: usize,
    has_rowid: bool,
}

struct BulkFallbackTarget<'a> {
    database_id: usize,
    table_name: &'a str,
    columns: &'a [&'a str],
    expected_width: usize,
    has_rowid: bool,
    is_btree_table: bool,
}

/// How one attempt at a bulk-insert batch ended.
enum BulkAttempt {
    Done(crate::BulkInsertOutcome),
    /// The run found its program compiled against a schema the connection no longer has, before
    /// the program took the batch's rows, which are handed back.
    Stale(crate::storage::bulk_insert::DirectRows),
}

/// Whether `schema` has a placeholder (negative) root that `mv_store` resolves to a page a
/// checkpoint has materialized.
fn has_resolvable_negative_root(schema: &Schema, mv_store: &crate::MvStore) -> bool {
    let resolves = |root_page: i64| mv_store.resolve_root_page(root_page) != root_page;
    schema
        .tables
        .values()
        .any(|table| table.btree().is_some_and(|b| resolves(b.root_page)))
        || schema
            .indexes
            .values()
            .flatten()
            .any(|index| resolves(index.root_page))
}

/// One batch for [`Connection::bulk_insert_rows`] or [`Connection::bulk_insert_flat_values`].
enum BulkBatch<'r, R> {
    /// Rows the caller keeps: the fast path copies their values.
    Rows(&'r [R]),
    /// Rows of `row_width` values laid end to end, handed over whole.
    Flat {
        row_width: std::num::NonZeroUsize,
        values: Vec<Value>,
    },
}

impl<R: AsRef<[Value]>> BulkBatch<'_, R> {
    fn is_empty(&self) -> bool {
        match self {
            BulkBatch::Rows(rows) => rows.is_empty(),
            BulkBatch::Flat { values, .. } => values.is_empty(),
        }
    }

    fn row_count(&self) -> usize {
        match self {
            BulkBatch::Rows(rows) => rows.len(),
            BulkBatch::Flat { row_width, values } => {
                values.len().checked_div(row_width.get()).unwrap_or(0)
            }
        }
    }

    /// Refuses a batch whose rows are not `expected` values wide.
    fn check_width(&self, table: &str, expected: usize) -> Result<()> {
        match self {
            BulkBatch::Rows(rows) => {
                for row in rows.iter() {
                    let supplied = row.as_ref().len();
                    if supplied != expected {
                        crate::bail_parse_error!(
                            "table {table} has {expected} columns but {supplied} values were supplied"
                        );
                    }
                }
            }
            BulkBatch::Flat { row_width, values } => {
                if row_width.get() != expected {
                    crate::bail_parse_error!(
                        "table {table} has {expected} columns but {row_width} values were supplied"
                    );
                }
                if values.len().checked_rem(row_width.get()) != Some(0) {
                    crate::bail_parse_error!(
                        "{} values do not fill whole rows of {row_width} columns",
                        values.len()
                    );
                }
            }
        }
        Ok(())
    }

    fn record_rowid_kinds(
        &self,
        idx: usize,
        kinds: &mut crate::storage::bulk_insert::BatchRowidKinds,
    ) {
        let mut record = |row: &[Value]| {
            if let Some(value) = row.get(idx) {
                kinds.record_value(value);
            }
        };
        match self {
            BulkBatch::Rows(rows) => rows.iter().for_each(|row| record(row.as_ref())),
            BulkBatch::Flat { row_width, values } => {
                values.chunks_exact(row_width.get()).for_each(record);
            }
        }
    }

    /// The batch's values end to end: rows are copied into a buffer of exactly their size; a flat
    /// batch is moved.
    fn into_flat(self, row_width: usize) -> Result<Vec<Value>> {
        match self {
            BulkBatch::Rows(rows) => {
                let cells = rows
                    .len()
                    .checked_mul(row_width)
                    .ok_or(LimboError::OutOfMemory)?;
                let mut flat = Vec::new();
                flat.try_reserve_exact(cells)
                    .map_err(|_| LimboError::OutOfMemory)?;
                for row in rows {
                    flat.extend(row.as_ref().iter().cloned());
                }
                Ok(flat)
            }
            BulkBatch::Flat { values, .. } => Ok(values),
        }
    }
}

enum BulkFallbackTxnKind {
    /// API opened its own transaction because the caller was in autocommit mode.
    OwnedTx,
    /// Caller already owned an explicit transaction; API opened a savepoint inside it.
    CallerSavepoint,
}

/// Explicit transaction/savepoint ownership for [`Connection::bulk_insert_rows`] fallback paths.
struct BulkFallbackTxnScope {
    kind: BulkFallbackTxnKind,
    total_changes_before: i64,
}

impl BulkFallbackTxnScope {
    fn begin(conn: &Arc<Connection>) -> Result<Self> {
        let total_changes_before = conn.total_changes();
        let kind = if conn.get_auto_commit() {
            conn.execute("BEGIN")?;
            BulkFallbackTxnKind::OwnedTx
        } else {
            conn.execute("SAVEPOINT __amphora_bulk_insert_sp")?;
            BulkFallbackTxnKind::CallerSavepoint
        };
        Ok(Self {
            kind,
            total_changes_before,
        })
    }

    fn commit(self, conn: &Arc<Connection>) -> Result<()> {
        let res = match self.kind {
            BulkFallbackTxnKind::OwnedTx => conn.execute("COMMIT"),
            BulkFallbackTxnKind::CallerSavepoint => {
                conn.execute("RELEASE SAVEPOINT __amphora_bulk_insert_sp")
            }
        };
        match res {
            Ok(()) => Ok(()),
            Err(err) => {
                self.rollback(conn)?;
                Err(err)
            }
        }
    }

    fn rollback(self, conn: &Arc<Connection>) -> Result<()> {
        let res = match self.kind {
            BulkFallbackTxnKind::OwnedTx => {
                if !conn.get_auto_commit() {
                    conn.execute("ROLLBACK")
                } else {
                    Ok(())
                }
            }
            BulkFallbackTxnKind::CallerSavepoint => {
                if !conn.get_auto_commit() {
                    conn.execute("ROLLBACK TO SAVEPOINT __amphora_bulk_insert_sp")
                        .and_then(|()| conn.execute("RELEASE SAVEPOINT __amphora_bulk_insert_sp"))
                } else {
                    Ok(())
                }
            }
        };
        conn.set_changes(0);
        conn.total_changes
            .store(self.total_changes_before, Ordering::SeqCst);
        res
    }
}

struct StreamingInsertOptimization {
    direct_regs: Option<Vec<usize>>,
    dead_before_make_record: Option<(usize, Vec<usize>)>,
    dead_before_insert: Option<(usize, Vec<usize>)>,
    releases_before_make_record: bool,
}

fn mark_reg_range(flags: &mut [bool], start: usize, count: usize) -> Option<()> {
    let end = start.checked_add(count)?;
    if end > flags.len() {
        return None;
    }
    let slice = flags.get_mut(start..end)?;
    slice.fill(true);
    Some(())
}

fn resolve_branch_pc(offset: crate::vdbe::BranchOffset, insns_len: usize) -> Option<usize> {
    match offset {
        crate::vdbe::BranchOffset::Offset(target) => {
            let pc = usize::try_from(target).ok()?;
            if pc < insns_len {
                Some(pc)
            } else {
                None
            }
        }
        crate::vdbe::BranchOffset::Label(_) | crate::vdbe::BranchOffset::Placeholder => None,
    }
}

/// Fail-closed register read/write and branch-target extraction for straight-line single-row
/// `INSERT` bytecode. Returns `None` for any instruction outside the audited subset (such as
/// `Program` triggers, coroutines, or loops) so callers fail closed without rewriting.
fn streaming_insn_effects(
    insn: &crate::vdbe::insn::Insn,
    insns_len: usize,
    mut on_read: impl FnMut(usize, usize) -> Option<()>,
    mut on_write: impl FnMut(usize, usize) -> Option<()>,
    mut on_branch: impl FnMut(usize) -> Option<()>,
) -> Option<bool> {
    use crate::vdbe::insn::{Insn, RegisterOrLiteral};

    match insn {
        Insn::Noop
        | Insn::Close { .. }
        | Insn::Transaction { .. }
        | Insn::FkCounter { .. }
        | Insn::FkCheck { .. }
        | Insn::CountRows { .. }
        | Insn::SeekEnd { .. }
        | Insn::OpenRead { .. } => Some(true),
        Insn::Init { target_pc } | Insn::Goto { target_pc } => {
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(false)
        }
        Insn::Halt {
            description_reg, ..
        } => {
            if let Some(reg) = *description_reg {
                on_read(reg, 1)?;
            }
            Some(false)
        }
        Insn::HaltIfNull { target_reg, .. } => {
            on_read(*target_reg, 1)?;
            Some(true)
        }
        Insn::OpenWrite { root_page, .. } => {
            if let RegisterOrLiteral::Register(reg) = *root_page {
                on_read(reg, 1)?;
            }
            Some(true)
        }
        Insn::NewRowid {
            rowid_reg,
            prev_largest_reg,
            ..
        } => {
            if *prev_largest_reg > 0 {
                on_read(*prev_largest_reg, 1)?;
            }
            on_write(*rowid_reg, 1)?;
            Some(true)
        }
        Insn::Null { dest, dest_end } => {
            let end_incl = dest_end.unwrap_or(*dest);
            let count = end_incl.checked_sub(*dest)?.checked_add(1)?;
            on_write(*dest, count)?;
            Some(true)
        }
        Insn::SoftNull { reg } => {
            on_write(*reg, 1)?;
            Some(true)
        }
        Insn::Integer { dest, .. }
        | Insn::Real { dest, .. }
        | Insn::String8 { dest, .. }
        | Insn::Blob { dest, .. }
        | Insn::RowId { dest, .. }
        | Insn::IdxRowId { dest, .. }
        | Insn::Column { dest, .. }
        | Insn::Variable { dest, .. } => {
            on_write(*dest, 1)?;
            Some(true)
        }
        Insn::Int64 { out_reg, .. } => {
            on_write(*out_reg, 1)?;
            Some(true)
        }
        Insn::Copy {
            src_reg,
            dst_reg,
            extra_amount,
        } => {
            let count = extra_amount.checked_add(1)?;
            on_read(*src_reg, count)?;
            on_write(*dst_reg, count)?;
            Some(true)
        }
        Insn::Move {
            source_reg,
            dest_reg,
            count,
        } => {
            on_read(*source_reg, *count)?;
            on_write(*source_reg, *count)?;
            on_write(*dest_reg, *count)?;
            Some(true)
        }
        Insn::Affinity {
            start_reg, count, ..
        } => {
            on_read(*start_reg, count.get())?;
            on_write(*start_reg, count.get())?;
            Some(true)
        }
        Insn::TypeCheck {
            start_reg, count, ..
        } => {
            on_read(*start_reg, *count)?;
            on_write(*start_reg, *count)?;
            Some(true)
        }
        Insn::Cast { reg, .. }
        | Insn::RealAffinity { register: reg }
        | Insn::AddImm { register: reg, .. } => {
            on_read(*reg, 1)?;
            on_write(*reg, 1)?;
            Some(true)
        }
        Insn::MustBeInt { reg, target_pc } => {
            on_read(*reg, 1)?;
            on_write(*reg, 1)?;
            if let Some(target) = *target_pc {
                on_branch(resolve_branch_pc(target, insns_len)?)?;
            }
            Some(true)
        }
        Insn::MemMax { dest_reg, src_reg } => {
            on_read(*dest_reg, 1)?;
            on_read(*src_reg, 1)?;
            on_write(*dest_reg, 1)?;
            Some(true)
        }
        Insn::MakeRecord {
            start_reg,
            count,
            dest_reg,
            affinity_str,
            ..
        } => {
            let start = usize::try_from(*start_reg).ok()?;
            let len = usize::try_from(*count).ok()?;
            let dest = usize::try_from(*dest_reg).ok()?;
            on_read(start, len)?;
            if affinity_str.is_some() {
                on_write(start, len)?;
            }
            on_write(dest, 1)?;
            Some(true)
        }
        Insn::Insert {
            key_reg,
            record_reg,
            ..
        } => {
            on_read(*key_reg, 1)?;
            on_read(*record_reg, 1)?;
            Some(true)
        }
        Insn::IdxInsert {
            record_reg,
            unpacked_start,
            unpacked_count,
            ..
        } => {
            on_read(*record_reg, 1)?;
            if let (Some(start), Some(count)) = (*unpacked_start, *unpacked_count) {
                let len = usize::try_from(count).ok()?;
                on_read(start, len)?;
            }
            Some(true)
        }
        Insn::NoConflict {
            target_pc,
            record_reg,
            num_regs,
            ..
        }
        | Insn::Found {
            target_pc,
            record_reg,
            num_regs,
            ..
        }
        | Insn::NotFound {
            target_pc,
            record_reg,
            num_regs,
            ..
        } => {
            let count = if *num_regs == 0 { 1 } else { *num_regs };
            on_read(*record_reg, count)?;
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::NotExists {
            rowid_reg,
            target_pc,
            ..
        }
        | Insn::SeekRowid {
            src_reg: rowid_reg,
            target_pc,
            ..
        } => {
            on_read(*rowid_reg, 1)?;
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::SeekGE {
            start_reg,
            num_regs,
            target_pc,
            ..
        }
        | Insn::IdxGE {
            start_reg,
            num_regs,
            target_pc,
            ..
        } => {
            let count = if *num_regs == 0 { 1 } else { *num_regs };
            on_read(*start_reg, count)?;
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::IsNull { reg, target_pc }
        | Insn::NotNull { reg, target_pc }
        | Insn::If { reg, target_pc, .. }
        | Insn::IfNot { reg, target_pc, .. } => {
            on_read(*reg, 1)?;
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::IfPos { reg, target_pc, .. } => {
            on_read(*reg, 1)?;
            on_write(*reg, 1)?;
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::Eq {
            lhs,
            rhs,
            target_pc,
            ..
        }
        | Insn::Ne {
            lhs,
            rhs,
            target_pc,
            ..
        }
        | Insn::Lt {
            lhs,
            rhs,
            target_pc,
            ..
        }
        | Insn::Le {
            lhs,
            rhs,
            target_pc,
            ..
        }
        | Insn::Gt {
            lhs,
            rhs,
            target_pc,
            ..
        }
        | Insn::Ge {
            lhs,
            rhs,
            target_pc,
            ..
        } => {
            on_read(*lhs, 1)?;
            on_read(*rhs, 1)?;
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::FkIfZero { target_pc, .. } => {
            on_branch(resolve_branch_pc(*target_pc, insns_len)?)?;
            Some(true)
        }
        Insn::Once {
            target_pc_when_reentered,
        } => {
            on_branch(resolve_branch_pc(*target_pc_when_reentered, insns_len)?)?;
            Some(true)
        }
        Insn::Function {
            start_reg,
            dest,
            func,
            ..
        } => {
            on_read(*start_reg, func.arg_count)?;
            on_write(*dest, 1)?;
            Some(true)
        }
        Insn::Add { lhs, rhs, dest }
        | Insn::Subtract { lhs, rhs, dest }
        | Insn::Multiply { lhs, rhs, dest }
        | Insn::Divide { lhs, rhs, dest }
        | Insn::Remainder { lhs, rhs, dest }
        | Insn::Concat { lhs, rhs, dest }
        | Insn::And { lhs, rhs, dest }
        | Insn::Or { lhs, rhs, dest } => {
            on_read(*lhs, 1)?;
            on_read(*rhs, 1)?;
            on_write(*dest, 1)?;
            Some(true)
        }
        Insn::ZeroOrNull { rg1, rg2, dest } => {
            on_read(*rg1, 1)?;
            on_read(*rg2, 1)?;
            on_write(*dest, 1)?;
            Some(true)
        }
        Insn::Not { reg, dest } | Insn::IsTrue { reg, dest, .. } => {
            on_read(*reg, 1)?;
            on_write(*dest, 1)?;
            Some(true)
        }
        _ => None,
    }
}

/// Iterative forward-reachability over-approximation of every register that may be read on any
/// path starting at `start_pc`. Returns `None` if any reachable instruction is unrecognized.
fn reachable_reg_reads(
    insns: &[(crate::vdbe::insn::Insn, usize)],
    max_registers: usize,
    start_pc: usize,
) -> Option<Vec<bool>> {
    if start_pc >= insns.len() {
        return None;
    }
    let mut visited = vec![false; insns.len()];
    let mut may_read = vec![false; max_registers];
    let mut worklist = Vec::new();
    worklist.push(start_pc);

    while let Some(pc) = worklist.pop() {
        let seen = visited.get_mut(pc)?;
        if *seen {
            continue;
        }
        *seen = true;
        let (insn, _) = insns.get(pc)?;
        let falls_through = streaming_insn_effects(
            insn,
            insns.len(),
            |start, count| mark_reg_range(&mut may_read, start, count),
            |_start, _count| Some(()),
            |target| {
                worklist.push(target);
                Some(())
            },
        )?;
        if falls_through {
            if let Some(next) = pc.checked_add(1).filter(|&n| n < insns.len()) {
                worklist.push(next);
            }
        }
    }
    Some(may_read)
}

/// Over-approximation of registers written before `limit_pc`; falls back to all registers if any
/// preceding instruction is outside the audited subset (always sound for nulling dead regs).
fn regs_written_before(
    insns: &[(crate::vdbe::insn::Insn, usize)],
    max_registers: usize,
    limit_pc: usize,
) -> Vec<bool> {
    let mut written = vec![false; max_registers];
    let prefix = insns.get(..limit_pc).unwrap_or(insns);
    for (insn, _) in prefix {
        if streaming_insn_effects(
            insn,
            insns.len(),
            |_start, _count| Some(()),
            |start, count| mark_reg_range(&mut written, start, count),
            |_target| Some(()),
        )
        .is_none()
        {
            written.fill(true);
            return written;
        }
    }
    written
}

fn dead_regs_for_point(
    insns: &[(crate::vdbe::insn::Insn, usize)],
    max_registers: usize,
    target_pc: usize,
) -> Option<Vec<usize>> {
    let may_read = reachable_reg_reads(insns, max_registers, target_pc)?;
    let written = regs_written_before(insns, max_registers, target_pc);
    let mut dead = Vec::new();
    for (reg, (&is_written, &is_read)) in written.iter().zip(may_read.iter()).enumerate() {
        if is_written && !is_read {
            dead.push(reg);
        }
    }
    Some(dead)
}

fn analyze_direct_register_binding(
    insns: &[(crate::vdbe::insn::Insn, usize)],
    max_registers: usize,
    expected_params: usize,
) -> Option<Vec<usize>> {
    use crate::vdbe::insn::Insn;

    if expected_params == 0 || max_registers == 0 {
        return None;
    }
    let init_pc = match insns.first() {
        Some((Insn::Init { target_pc }, _)) => {
            let pc = resolve_branch_pc(*target_pc, insns.len())?;
            if pc > 0 {
                pc
            } else {
                return None;
            }
        }
        _ => return None,
    };

    // Verify `init_pc..` prologue touches zero registers before jumping to `pc = 1`.
    let mut init_goto_pc = None;
    for pc in init_pc..insns.len() {
        let (insn, _) = insns.get(pc)?;
        match insn {
            Insn::Transaction { .. } | Insn::Noop => {}
            Insn::Goto { target_pc } if resolve_branch_pc(*target_pc, insns.len()) == Some(1) => {
                init_goto_pc = Some(pc);
                break;
            }
            _ => return None,
        }
    }
    let init_goto_pc = init_goto_pc?;

    let mut param_regs: Vec<Option<usize>> = vec![None; expected_params];
    let mut reg_var_pc: Vec<Option<usize>> = vec![None; max_registers];
    let mut max_var_pc: usize = 0;

    for (pc, (insn, _)) in insns.iter().enumerate() {
        if let Insn::Variable { index, dest } = insn {
            let slot = index.get().checked_sub(1)?;
            let reg_slot = param_regs.get_mut(slot)?;
            if reg_slot.is_some() || *dest >= max_registers {
                return None;
            }
            let dest_owner = reg_var_pc.get_mut(*dest)?;
            if dest_owner.is_some() {
                return None;
            }
            *reg_slot = Some(*dest);
            *dest_owner = Some(pc);
            max_var_pc = max_var_pc.max(pc);
        }
    }

    if max_var_pc == 0 || max_var_pc >= init_pc {
        return None;
    }
    let mut resolved_regs = Vec::new();
    resolved_regs.try_reserve_exact(expected_params).ok()?;
    for reg in param_regs {
        resolved_regs.push(reg?);
    }

    // Verify every instruction in the program has known branch targets and no branch other than
    // the Init prologue jumps into `0..=max_var_pc`, and that `1..=max_var_pc` is straight-line
    // with zero reads/writes to any direct-bound destination register prior to its `Variable`.
    for (pc, (insn, _)) in insns.iter().enumerate() {
        let in_prefix = pc >= 1 && pc <= max_var_pc;
        let is_var = matches!(insn, Insn::Variable { .. });
        let mut branch_count: usize = 0;
        let mut read_dest_early = false;
        let mut write_dest_early = false;
        let mut bad_branch = false;
        let falls_through = streaming_insn_effects(
            insn,
            insns.len(),
            |start, count| {
                if in_prefix && !is_var {
                    let end = start.checked_add(count)?;
                    for r in start..end {
                        if let Some(Some(vp)) = reg_var_pc.get(r) {
                            if pc < *vp {
                                read_dest_early = true;
                            }
                        }
                    }
                }
                Some(())
            },
            |start, count| {
                if in_prefix && !is_var {
                    let end = start.checked_add(count)?;
                    for r in start..end {
                        if let Some(Some(vp)) = reg_var_pc.get(r) {
                            if pc < *vp {
                                write_dest_early = true;
                            }
                        }
                    }
                }
                Some(())
            },
            |target| {
                branch_count = branch_count.saturating_add(1);
                if target <= max_var_pc && !(pc == init_goto_pc && target == 1) {
                    bad_branch = true;
                }
                Some(())
            },
        )?;
        if read_dest_early || write_dest_early || bad_branch {
            return None;
        }
        if in_prefix && (!falls_through || branch_count > 0) {
            return None;
        }
    }

    Some(resolved_regs)
}

fn analyze_streaming_insert_program(
    insns: &[(crate::vdbe::insn::Insn, usize)],
    max_registers: usize,
    expected_params: usize,
) -> StreamingInsertOptimization {
    use crate::vdbe::insn::{InsertFlags, Insn};

    let direct_regs = analyze_direct_register_binding(insns, max_registers, expected_params);

    // Locate the unique non-ephemeral table `Insn::Insert` and the unique preceding table
    // `Insn::MakeRecord { index_name: None, .. }`.
    let mut table_insert_pc: Option<usize> = None;
    let mut insert_count: usize = 0;
    for (pc, (insn, _)) in insns.iter().enumerate() {
        if let Insn::Insert { flag, .. } = insn {
            if !flag.has(InsertFlags::EPHEMERAL_TABLE_INSERT) {
                table_insert_pc = Some(pc);
                insert_count = insert_count.saturating_add(1);
            }
        }
    }
    let Some(pc_insert) = table_insert_pc.filter(|_| insert_count == 1) else {
        return StreamingInsertOptimization {
            direct_regs,
            dead_before_make_record: None,
            dead_before_insert: None,
            releases_before_make_record: false,
        };
    };

    let mut table_mr_pc: Option<usize> = None;
    let mut mr_count: usize = 0;
    if let Some(prefix) = insns.get(..pc_insert) {
        for (pc, (insn, _)) in prefix.iter().enumerate() {
            if let Insn::MakeRecord {
                index_name: None, ..
            } = insn
            {
                table_mr_pc = Some(pc);
                mr_count = mr_count.saturating_add(1);
            }
        }
    }

    let dead_before_make_record = table_mr_pc
        .filter(|_| mr_count == 1)
        .and_then(|pc_mr| dead_regs_for_point(insns, max_registers, pc_mr).map(|d| (pc_mr, d)));
    let releases_before_make_record = dead_before_make_record.is_some();
    let dead_before_insert =
        dead_regs_for_point(insns, max_registers, pc_insert).map(|d| (pc_insert, d));

    StreamingInsertOptimization {
        direct_regs,
        dead_before_make_record,
        dead_before_insert,
        releases_before_make_record,
    }
}

/// Redirects `insns[target_pc]` to an end-of-program trampoline that nulls every register in
/// `dead_regs` (coalesced into contiguous ranges), executes the original fall-through instruction,
/// and jumps back to `target_pc + 1`. Leaves every original PC in `0..old_len` invariant.
fn install_dead_reg_null_trampoline(
    insns: &mut Vec<(crate::vdbe::insn::Insn, usize)>,
    target_pc: usize,
    dead_regs: &[usize],
) -> bool {
    use crate::vdbe::insn::Insn;
    use crate::vdbe::BranchOffset;

    let Some(ret_pc_usize) = target_pc.checked_add(1) else {
        return false;
    };
    let (Ok(tramp_pc), Ok(ret_pc)) = (u32::try_from(insns.len()), u32::try_from(ret_pc_usize))
    else {
        return false;
    };
    let Some(slot) = insns.get_mut(target_pc) else {
        return false;
    };
    let orig_idx = slot.1;
    let orig_insn = std::mem::replace(
        slot,
        (
            Insn::Goto {
                target_pc: BranchOffset::Offset(tramp_pc),
            },
            orig_idx,
        ),
    );

    let mut iter = dead_regs.iter().copied();
    if let Some(mut run_start) = iter.next() {
        let mut run_end = run_start;
        for reg in iter {
            if reg == run_end.saturating_add(1) {
                run_end = reg;
            } else {
                insns.push((
                    Insn::Null {
                        dest: run_start,
                        dest_end: if run_end > run_start {
                            Some(run_end)
                        } else {
                            None
                        },
                    },
                    orig_idx,
                ));
                run_start = reg;
                run_end = reg;
            }
        }
        insns.push((
            Insn::Null {
                dest: run_start,
                dest_end: if run_end > run_start {
                    Some(run_end)
                } else {
                    None
                },
            },
            orig_idx,
        ));
    }
    insns.push(orig_insn);
    insns.push((
        Insn::Goto {
            target_pc: BranchOffset::Offset(ret_pc),
        },
        orig_idx,
    ));
    true
}

impl Connection {
    pub fn context<C: Any>(&self) -> Option<&C> {
        self.context.as_deref()?.downcast_ref()
    }

    fn schema_reparse_guard(self: &Arc<Connection>) -> SchemaReparseGuard {
        let was_reparsing = self.schema_reparse_in_progress.swap(true, Ordering::SeqCst);
        turso_assert!(
            !was_reparsing,
            "schema reparse must not recurse on the same connection"
        );
        SchemaReparseGuard {
            connection: self.clone(),
        }
    }

    pub(crate) fn schema_reparse_in_progress(&self) -> bool {
        self.schema_reparse_in_progress.load(Ordering::Acquire)
    }

    pub(crate) fn empty_temp_schema(&self) -> Arc<Schema> {
        // with_options only fails if built-in type SQL is malformed (programmer bug).
        let mut schema = Schema::with_options(
            self.db.experimental_custom_types_enabled(),
            self.db.dialect().as_ref(),
        )
        .expect("built-in type definitions are malformed");
        schema.generated_columns_enabled = self.db.experimental_generated_columns_enabled();
        schema.copy_table_valued_functions(&self.db.clone_schema());
        Arc::new(schema)
    }

    fn make_temp_database_opts(&self) -> DatabaseOpts {
        DatabaseOpts::new()
            .with_views(self.db.experimental_views_enabled())
            .with_custom_types(self.db.experimental_custom_types_enabled())
            .with_index_method(self.db.experimental_index_method_enabled())
            .with_vacuum(self.db.experimental_vacuum_enabled())
            .with_generated_columns(self.db.experimental_generated_columns_enabled())
            .with_without_rowid(self.db.experimental_without_rowid_enabled())
    }

    fn effective_temp_store(&self) -> crate::TempStore {
        let temp_store = self.get_temp_store();
        #[cfg(feature = "fs")]
        {
            temp_store
        }
        #[cfg(not(feature = "fs"))]
        {
            let _ = temp_store;
            crate::TempStore::Memory
        }
    }

    #[cfg(feature = "fs")]
    fn create_temp_database(&self) -> Result<TempDatabase> {
        let temp_store = self.effective_temp_store();
        let db_opts = self.make_temp_database_opts();
        let page_size = self.get_page_size();

        if matches!(temp_store, crate::TempStore::Memory) {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file_with_flags(
                io,
                crate::util::MEMORY_PATH,
                OpenFlags::Create,
                db_opts,
                None,
                self.db.dialect(),
            )?;
            let pager = Arc::new(db._init(None, None)?);
            pager.set_initial_page_size(page_size)?;
            return Ok(TempDatabase {
                db,
                pager,
                #[cfg(not(target_family = "wasm"))]
                _temp_dir: None,
            });
        }

        #[cfg(not(target_family = "wasm"))]
        {
            let temp_dir = self.create_tempdir()?;
            let temp_path = temp_dir.path().join("tursodb-temp.db");
            let temp_path_str = temp_path.to_str().ok_or_else(|| {
                LimboError::InternalError("temp db path is not valid UTF-8".into())
            })?;
            // Always create a fresh IO for the temp file. Cloning the
            // main db's IO is wrong when the main db uses a mock /
            // simulated backend (e.g. the deterministic simulator
            // with `--io-backend=memory`) that can't access real
            // filesystem paths produced by `tempfile::tempdir()`.
            let io = Database::io_for_path(temp_path_str)?;
            let db = Database::open_file_with_flags(
                io,
                temp_path_str,
                OpenFlags::Create,
                db_opts,
                None,
                self.db.dialect(),
            )?;
            let pager = Arc::new(db._init(None, None)?);
            pager.set_initial_page_size(page_size)?;
            Ok(TempDatabase {
                db,
                pager,
                _temp_dir: Some(temp_dir),
            })
        }

        #[cfg(target_family = "wasm")]
        {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file_with_flags(
                io,
                crate::util::MEMORY_PATH,
                OpenFlags::Create,
                db_opts,
                None,
                self.db.dialect(),
            )?;
            let pager = Arc::new(db._init(None, None)?);
            pager.set_initial_page_size(page_size)?;
            Ok(TempDatabase { db, pager })
        }
    }

    #[cfg(not(feature = "fs"))]
    fn create_temp_database(&self) -> Result<TempDatabase> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file_with_flags(
            io,
            crate::util::MEMORY_PATH,
            OpenFlags::Create,
            self.make_temp_database_opts(),
            None,
            self.db.dialect(),
        )?;
        let pager = Arc::new(db._init(None, None)?);
        pager.set_initial_page_size(self.get_page_size())?;
        Ok(TempDatabase {
            db,
            pager,
            #[cfg(not(target_family = "wasm"))]
            _temp_dir: None,
        })
    }

    /// Returns true once the per-connection temp database has been created.
    pub(crate) fn has_temp_database(&self) -> bool {
        self.temp.database.read().is_some()
    }

    pub(crate) fn ensure_temp_database(&self) -> Result<()> {
        if self.has_temp_database() {
            return Ok(());
        }

        let temp_db = self.create_temp_database()?;
        let mut guard = self.temp.database.write();
        if guard.is_none() {
            self.has_non_main_pagers.store(true, Ordering::Release);
            *guard = Some(temp_db);
        }
        Ok(())
    }

    /// Tear down the per-connection temp database.
    ///
    /// Drops the temp pager, clears the committed schema snapshot and
    /// the dirty-schema flag. Called by `set_temp_store` when the user
    /// changes `PRAGMA temp_store` outside of an explicit transaction.
    fn reset_temp_database(&self) {
        if let Some(temp_db) = self.temp.database.write().take() {
            temp_db.pager.rollback_attached();
        }
        *self.temp.committed_schema.write() = None;
        self.temp.schema_did_change.store(false, Ordering::Release);
    }

    /// Flag a temp-schema mutation within the current transaction so the
    /// commit/rollback path knows to snapshot or restore the in-memory
    /// temp schema. Called from `SetCookie` for `TEMP_DB_ID`.
    pub(crate) fn mark_temp_schema_did_change(&self) {
        // If we're marking the temp schema dirty, temp DDL must have
        // just run against the temp pager — which means the temp
        // database was initialized. The opposite state is unreachable.
        turso_assert!(
            self.temp.database.read().is_some(),
            "mark_temp_schema_did_change called without an initialized temp database"
        );
        self.temp.schema_did_change.store(true, Ordering::Release);
    }

    /// On successful commit, snapshot the current `temp_db.db.schema`
    /// into `committed_temp_schema` so a future full-txn rollback can
    /// restore it. No-op if no temp DDL ran in this transaction.
    pub(crate) fn commit_temp_schema(&self) {
        if !self.temp.schema_did_change.load(Ordering::Acquire) {
            return;
        }
        // `schema_did_change` is only ever set by
        // `mark_temp_schema_did_change`, which asserts temp is
        // initialized. If it's somehow clear here we have a logic
        // bug — no safe recovery, so fail loud.
        let guard = self.temp.database.read();
        turso_assert!(
            guard.is_some(),
            "commit_temp_schema: schema_did_change set but temp is uninitialized"
        );
        let snap = guard
            .as_ref()
            .expect("asserted above")
            .db
            .schema
            .lock()
            .clone();
        drop(guard);
        // save snapshot for potential future rollback.
        *self.temp.committed_schema.write() = Some(snap);
        self.temp.schema_did_change.store(false, Ordering::Release);
    }

    /// On full-txn rollback, restore `temp_db.db.schema` from the last
    /// committed snapshot. If nothing was ever committed, reset to an
    /// empty schema (matches the disk state the pager rolled back to).
    pub(crate) fn rollback_temp_schema(&self) {
        if !self.temp.schema_did_change.load(Ordering::Acquire) {
            return;
        }
        // Same invariant as `commit_temp_schema` — the flag can only
        // be set while temp is initialized.
        let committed = self.temp.committed_schema.read().clone();
        {
            let guard = self.temp.database.read();
            turso_assert!(
                guard.is_some(),
                "rollback_temp_schema: schema_did_change set but temp is uninitialized"
            );
            let temp_db = guard.as_ref().expect("asserted above");
            match committed {
                Some(snap) => *temp_db.db.schema.lock() = snap,
                None => *temp_db.db.schema.lock() = self.empty_temp_schema(),
            }
        }
        self.temp.schema_did_change.store(false, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    /// Bump the prepare context generation counter. Must be called whenever any
    /// connection setting that is tracked in `PrepareContext` changes, so that
    /// prepared statements know they need to be reprepared.
    #[inline]
    pub(crate) fn bump_prepare_context_generation(&self) {
        self.prepare_context_generation
            .fetch_add(1, Ordering::Release);
    }

    #[inline]
    pub(crate) fn prepare_context_generation(&self) -> u64 {
        self.prepare_context_generation.load(Ordering::Acquire)
    }

    /// A count of this connection's main-schema mutations, replacements and rollbacks, each
    /// bracketed by a [`SchemaMutationGuard`]: unchanged exactly while its schema is, so a cache of
    /// what the schema answers holds while this does.
    #[inline]
    pub fn schema_generation(&self) -> u64 {
        self.temp.main_schema_generation.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn schema_mutations_in_flight(&self) -> u64 {
        self.temp
            .main_schema_mutations_in_flight
            .load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn begin_schema_mutation(&self) -> SchemaMutationGuard<'_> {
        self.temp
            .main_schema_mutations_in_flight
            .fetch_add(1, Ordering::AcqRel);
        self.temp
            .main_schema_generation
            .fetch_add(1, Ordering::Release);
        SchemaMutationGuard { conn: self }
    }

    #[inline]
    pub(crate) fn replace_main_schema(&self, schema: Arc<Schema>) {
        let mut schema_ref = self.schema.write();
        let _mutation_guard = self.begin_schema_mutation();
        *schema_ref = schema;
    }

    #[inline]
    fn replace_main_schema_with_epoch(&self, schema: Arc<Schema>, adopted_epoch: u64) {
        let mut schema_ref = self.schema.write();
        let _mutation_guard = self.begin_schema_mutation();
        let version = schema.schema_version;
        *schema_ref = schema;
        self.schema.schema_version.store(version, Ordering::Release);
        self.schema.set_adopted_epoch(adopted_epoch);
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn record_dependent_views_schema_read(&self) {
        self.temp
            .dependent_views_schema_reads
            .fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn dependent_views_schema_reads(&self) -> u64 {
        self.temp
            .dependent_views_schema_reads
            .load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn reset_dependent_views_schema_reads(&self) {
        self.temp
            .dependent_views_schema_reads
            .store(0, Ordering::Relaxed);
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn record_new_rowid_root_descent(&self) {
        self.temp
            .new_rowid_root_descents
            .fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn new_rowid_root_descents(&self) -> u64 {
        self.temp.new_rowid_root_descents.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn record_new_rowid_fast_hit(&self) {
        self.temp
            .new_rowid_fast_hits
            .fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn new_rowid_fast_hits(&self) -> u64 {
        self.temp.new_rowid_fast_hits.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn reset_new_rowid_counters(&self) {
        self.temp
            .new_rowid_root_descents
            .store(0, Ordering::Relaxed);
        self.temp.new_rowid_fast_hits.store(0, Ordering::Relaxed);
    }

    /// Amphora: chooses the join methods newly prepared statements may plan.
    pub fn set_join_methods(&self, methods: JoinMethods) {
        self.join_methods.set(methods);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn join_methods(&self) -> JoinMethods {
        self.join_methods.get()
    }

    /// Amphora (QT.5, T-QT.5.3): chooses when newly prepared statements filter a star join's fact
    /// table with its dimensions' Bloom filters.
    pub fn set_star_filters(&self, rule: StarFilters) {
        self.star_filters.set(rule);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn star_filters(&self) -> StarFilters {
        self.star_filters.get()
    }

    /// Amphora (QT.5, lane qs5-18): chooses how newly prepared statements estimate the rows of an
    /// `IS` whose value planning doesn't know (`IsValueEstimate`).
    pub fn set_is_value_estimate(&self, rule: IsValueEstimate) {
        self.is_value_estimate.set(rule);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn is_value_estimate(&self) -> IsValueEstimate {
        self.is_value_estimate.get()
    }

    /// Amphora (QT.5, T-QT.5.11): chooses the order newly prepared statements' star joins check
    /// their filters in (`StarFilterOrder`).
    pub fn set_star_filter_order(&self, order: StarFilterOrder) {
        self.star_filter_order.set(order);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn star_filter_order(&self) -> StarFilterOrder {
        self.star_filter_order.get()
    }

    /// Amphora (PL.8): chooses the rule that sizes the join search for newly prepared statements.
    pub fn set_join_search_budget(&self, rule: JoinSearchBudget) {
        self.join_search_budget.set(rule);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn join_search_budget(&self) -> JoinSearchBudget {
        self.join_search_budget.get()
    }

    /// Amphora (PL.8, T-PL.8.9, lane pl8-16): chooses whether statements planned again weigh the
    /// join orders their last plans chose.
    pub fn set_carried_join_orders(&self, rule: CarriedJoinOrders) {
        self.carried_join_orders.set(rule);
    }

    pub(crate) fn carried_join_orders(&self) -> CarriedJoinOrders {
        self.carried_join_orders.get()
    }

    /// Amphora (PL.8, T-PL.8.14, lane pl8-20): chooses whether newly prepared statements' bushy
    /// plans may probe with a LEFT JOIN's table.
    pub fn set_bushy_left_join_probes(&self, rule: BushyLeftJoinProbes) {
        self.bushy_left_join_probes.set(rule);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn bushy_left_join_probes(&self) -> BushyLeftJoinProbes {
        self.bushy_left_join_probes.get()
    }

    /// Amphora (PL.8, T-PL.8.10, lane pl8-17): chooses where the exact join search of root
    /// statements prepared from now on runs: in full at prepare (`Off`, the control), or after a
    /// fast plan, on the database's planner worker or on this connection when it goes idle.
    pub fn set_background_search(&self, placement: BackgroundSearch) {
        self.background_search.set(placement);
    }

    pub(crate) fn background_search(&self) -> BackgroundSearch {
        self.background_search.get()
    }

    /// Amphora (PL.8, T-PL.8.10, lane pl8-17): what the database's exact searches after fast plans
    /// came to, both placements summed.
    pub fn background_search_stats(&self) -> crate::BackgroundSearchStats {
        self.db.planner.counters().stats()
    }

    /// Amphora (PL.8, T-PL.8.10, lane pl8-17): the exact searches waiting for this connection to go
    /// idle.
    pub fn idle_searches_pending(&self) -> usize {
        self.idle_searches.pending()
    }

    /// Amphora (PL.8, lane pl8-17): this connection's last statement in progress ended: it runs
    /// the exact searches waiting for it (`BackgroundSearch::Idle`).
    #[inline]
    pub(crate) fn went_idle(&self) {
        self.idle_searches.run(self.db.planner.counters());
    }

    /// Amphora (PL.8, T-PL.8.6, lane pl8-16): chooses the rule that moves the learned cost weights,
    /// for the coordinator's A/B (`learned_costs::WeightRule`). The weights are the database's,
    /// shared by its connections, so this moves them for every connection to it, from the rates as
    /// they stand; newly prepared statements plan on them.
    pub fn set_weight_rule(&self, rule: crate::WeightRule) {
        self.db.learned_costs.set_rule(rule);
        self.bump_prepare_context_generation();
    }

    /// Amphora (G6 step 5, a prototype behind this switch, off by default): lets newly prepared
    /// statements read a non-covering index's rowids into a sorted set and fetch the table's rows
    /// in rowid order (a bitmap-style sorted fetch), chosen by cost against the plain index read.
    /// Off until its measurement against the plain read (the coordinator's) says otherwise.
    pub fn set_sorted_fetches(&self, on: bool) {
        self.sorted_fetches.store(on, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    /// Amphora (QT.6, a prototype behind this switch, off by default): lets newly prepared
    /// statements run a qualifying scan with its filter and aggregates in morsels of leaf pages,
    /// a cursor per worker (`vdbe/morsel_scan.rs`, docs/design/executor.md section 8).
    pub fn set_parallel_mode(&self, mode: crate::vdbe::morsel::ParallelMode) {
        self.parallel_mode.store(
            mode == crate::vdbe::morsel::ParallelMode::On,
            Ordering::Release,
        );
        self.bump_prepare_context_generation();
    }

    /// Amphora (QT.6, lane qs6-8): whether a scan's rows under a LIMIT with no ORDER BY run on
    /// morsels, the workers stopping once they hold the LIMIT's rows. Off (the default, the
    /// control), the serial loop answers them. It counts only with the parallel mode on.
    pub fn set_parallel_limit(&self, on: bool) {
        self.parallel_limit.store(on, Ordering::Release);
    }

    /// Amphora (QT.6, lane qs6-12): the most cores the morsel workers may use, the machine's
    /// measured count or fewer (`None`: every core). For the scaling harness's ladder of cores
    /// (`amphora-bench --planner --cores`); the cost model still picks the workers up to it.
    pub fn set_parallel_cores(&self, cores: Option<std::num::NonZeroUsize>) {
        self.parallel_cores.store(
            cores.map_or(0, std::num::NonZeroUsize::get),
            Ordering::Release,
        );
    }

    /// Amphora (QT.6, lane qs6-13, T-QT.6.21): whether a join's workers copy the outputs of a
    /// loop body that is nothing but reads (no ON or WHERE term past the keys, every output a
    /// column or rowid) straight from the joined row instead of running the body's code. Off
    /// (the body runs on every joined row, lane qs6-12) until the A/B of T-QT.6.20 decides.
    pub fn set_parallel_join_direct(&self, on: bool) {
        self.parallel_join_direct.store(on, Ordering::Release);
    }

    /// Amphora (QT.6, lane qs6-15): which table an outer join of two tables probes on morsels,
    /// for statements prepared after ([`OuterJoinProbe`]; `Padded`, today's, by default). Both
    /// orientations answer alike; the switch is for the measurements that decide between them.
    pub fn set_parallel_outer_probe(&self, probe: OuterJoinProbe) {
        self.parallel_outer_probe.set(probe);
        // The orientation is chosen at prepare: cached statements prepare again.
        self.bump_prepare_context_generation();
    }

    pub(crate) fn parallel_outer_probe(&self) -> OuterJoinProbe {
        self.parallel_outer_probe.get()
    }

    /// Amphora (QT.6, lane qs6-16): how a join's table that the planner reads by a seek per row
    /// of the tables before it runs on morsels, for statements prepared after ([`SearchedLinks`];
    /// `Off`, today's, by default: such a join, the commonest of foreign key to primary key, runs
    /// on the serial loop unless the planner chose a hash join somewhere in it). Every setting
    /// answers alike; the switch is for the measurements that decide between them.
    pub fn set_parallel_searched_links(&self, links: SearchedLinks) {
        self.parallel_searched_links.set(links);
        // The shape is chosen at prepare: cached statements prepare again.
        self.bump_prepare_context_generation();
    }

    pub(crate) fn parallel_searched_links(&self) -> SearchedLinks {
        self.parallel_searched_links.get()
    }

    /// Amphora (audit 3, lane G8): how SUM, AVG and TOTAL add REALs from now on, in statements
    /// prepared before too ([`RealSums`]; `Serial`, today's, by default). For the A/B that decides
    /// between the designs.
    pub fn set_real_sums(&self, sums: RealSums) {
        self.real_sums.set(sums);
    }

    pub(crate) fn real_sums(&self) -> RealSums {
        self.real_sums.get()
    }

    pub(crate) fn parallel_join_direct(&self) -> bool {
        self.parallel_join_direct.load(Ordering::Acquire)
    }

    pub(crate) fn parallel_cores(&self) -> Option<std::num::NonZeroUsize> {
        std::num::NonZeroUsize::new(self.parallel_cores.load(Ordering::Acquire))
    }

    pub(crate) fn parallel_limit(&self) -> bool {
        self.parallel_limit.load(Ordering::Acquire)
    }

    pub(crate) fn parallel_mode(&self) -> crate::vdbe::morsel::ParallelMode {
        if self.parallel_mode.load(Ordering::Acquire) {
            crate::vdbe::morsel::ParallelMode::On
        } else {
            crate::vdbe::morsel::ParallelMode::Off
        }
    }

    /// Amphora (PL.7, a prototype behind this switch, off by default; `AMPHORA_FITTED_COSTS=1`
    /// turns it on at open): has the database time its statements and newly prepared statements
    /// plan with the cost weights fitted to those times (`optimizer::cost_fit`). The switch and
    /// the fit are the database's, shared by its connections. Off until the coordinator's JOB
    /// measurement of AC-PL.7.1 says otherwise.
    pub fn set_fitted_costs(&self, on: bool) {
        self.db.cost_fit.set_on(on);
        self.bump_prepare_context_generation();
    }

    /// Amphora (lane colcopy-5, AC-CB.4.2): the versioned storage the connection's B-trees are on
    /// (None: the pager's), for its column copies' switch, rebuy policy and instruments.
    pub fn versioned_storage(&self) -> Option<Arc<crate::storage::versioned::switch::Storage>> {
        self.versioned.as_ref().map(|s| s.storage().clone())
    }

    /// Enables or disables internal deferred group-commit mode on this connection's versioned
    /// storage switch (`Store` / `Db` / multi-writer flusher). Callers in deferred mode must wait
    /// for [`Storage::sync_through`](crate::storage::versioned::switch::Storage::sync_through)
    /// before acknowledging writes externally.
    pub fn set_versioned_deferred_sync(&self, deferred: bool) {
        if let Some(switch) = self.versioned.as_ref() {
            switch.set_deferred_sync(deferred);
        }
    }

    /// Commit timestamp assigned to this connection's most recent committed versioned write
    /// transaction (`0` if none has committed yet or versioned storage is disabled).
    #[inline]
    pub fn last_versioned_commit_ts(&self) -> u64 {
        self.versioned
            .as_ref()
            .map_or(0, |switch| switch.last_commit_ts())
    }

    /// Generation-bound commit fence of this connection's most recent committed versioned write
    /// transaction (`DurableFence::ZERO` if none or versioned storage is disabled).
    #[inline]
    pub fn last_versioned_commit_fence(&self) -> crate::storage::versioned::switch::DurableFence {
        self.versioned.as_ref().map_or(
            crate::storage::versioned::switch::DurableFence::ZERO,
            |switch| switch.last_commit_fence(),
        )
    }

    /// The snapshot this connection's most recent versioned read read at (`0` if none or
    /// versioned storage is disabled).
    #[inline]
    pub fn last_read_snapshot_ts(&self) -> u64 {
        self.versioned
            .as_ref()
            .map_or(0, |switch| switch.last_read_snapshot_ts())
    }

    /// Generation-bound snapshot fence of this connection's most recent versioned read.
    #[inline]
    pub fn last_read_snapshot_fence(&self) -> crate::storage::versioned::switch::DurableFence {
        self.versioned.as_ref().map_or(
            crate::storage::versioned::switch::DurableFence::ZERO,
            |switch| switch.last_read_snapshot_fence(),
        )
    }

    /// The newest commit this connection's replies and error frames depend on: nothing read,
    /// acknowledged or refused here may leave a socket before `durable_published` reaches it
    /// ([`Switch::last_dependency_ts`](crate::storage::versioned::switch::Switch::last_dependency_ts));
    /// monotonic, `0` if none or versioned storage is disabled.
    #[inline]
    pub fn last_dependency_ts(&self) -> u64 {
        self.versioned
            .as_ref()
            .map_or(0, |switch| switch.last_dependency_ts())
    }

    /// Generation-bound newest commit this connection's replies and error frames depend on.
    #[inline]
    pub fn last_dependency_fence(&self) -> crate::storage::versioned::switch::DurableFence {
        self.versioned.as_ref().map_or(
            crate::storage::versioned::switch::DurableFence::ZERO,
            |switch| switch.last_dependency_fence(),
        )
    }

    /// Begins a non-publishing speculative capture transaction layered over the current snapshot
    /// (and optional frozen `parent` overlay) on main versioned storage (`§1.2`).
    pub fn begin_speculative(
        self: &Arc<Connection>,
        parent: Option<Arc<crate::storage::versioned::version::VersionedOverlay>>,
    ) -> Result<crate::storage::versioned::version::SharedSpeculative> {
        let shared = self.open_speculative(|switch, next_oid| {
            switch.begin_speculative(parent, next_oid).map(Some)
        })?;
        shared.ok_or_else(|| {
            LimboError::InternalError("an unpinned speculative capture found no snapshot".into())
        })
    }

    /// [`Connection::begin_speculative`] over the commits published through `ts` on storage
    /// generation `gen_id`, a point the caller holds however far newer commits have gone past it
    /// ([`Switch::begin_speculative_at`](crate::storage::versioned::switch::Switch::begin_speculative_at)):
    /// `None` when that point is out of date.
    pub fn begin_speculative_at(
        self: &Arc<Connection>,
        parent: Option<Arc<crate::storage::versioned::version::VersionedOverlay>>,
        gen_id: u64,
        ts: u64,
    ) -> Result<Option<crate::storage::versioned::version::SharedSpeculative>> {
        self.open_speculative(|switch, next_oid| {
            switch.begin_speculative_at(parent, next_oid, gen_id, ts)
        })
    }

    fn open_speculative(
        self: &Arc<Connection>,
        begin: impl FnOnce(
            &crate::storage::versioned::switch::Switch,
            u32,
        )
            -> Result<Option<crate::storage::versioned::version::SharedSpeculative>>,
    ) -> Result<Option<crate::storage::versioned::version::SharedSpeculative>> {
        let switch = self.versioned.as_deref().ok_or_else(|| {
            LimboError::InternalError("speculative capture requires versioned storage".into())
        })?;
        self.sync_versioned_schema_if_idle()?;
        self.maybe_update_schema();
        let next_oid = self.db.dialect().current_next_oid();
        let base_schema = self.schema.read().clone();
        let shared = begin(switch, next_oid)?;
        if shared.is_some() {
            *self.speculative_base_schema.lock() = Some(base_schema);
        }
        Ok(shared)
    }

    /// Validates non-publishing commit-verdict invariants (poisoned tx, abandoned unfinished write
    /// statements, deferred FK constraints) against the active speculative capture (`§1.2`).
    pub fn validate_commit_verdict(&self) -> Result<()> {
        let switch = self.versioned.as_ref().ok_or_else(|| {
            LimboError::InternalError("validate_commit_verdict requires versioned storage".into())
        })?;
        switch.validate_commit_verdict(self)
    }

    /// Validates commit-verdict and extracts the proposable [`ResolvedCommit`] (including frozen
    /// chainable `Arc<VersionedOverlay>`) without publishing to live `Versioned` (`§1.2`).
    pub fn finish_speculative(&self) -> Result<crate::storage::versioned::version::ResolvedCommit> {
        let switch = self.versioned.as_ref().ok_or_else(|| {
            LimboError::InternalError("finish_speculative requires versioned storage".into())
        })?;
        let next_oid = self.db.dialect().current_next_oid();
        let commit = switch.finish_speculative(self, next_oid)?;
        if let Some(saved) = self.speculative_base_schema.lock().take() {
            let schema_changed = !Arc::ptr_eq(&saved, &*self.schema.read());
            if schema_changed {
                let _mutation_guard = self.begin_schema_mutation();
                self.replace_main_schema(saved);
                self.bump_prepare_context_generation();
            }
        }
        Ok(commit)
    }

    /// Aborts the active speculative capture, freeing 100% of overlay memory, suppressing local
    /// redo `advance_pg_next_oid`, restoring connection-local schema, and returning the highest
    /// `spent_pg_next_oid` (`§1.2`).
    pub fn abort_speculative(&self) -> Result<u32> {
        let switch = self.versioned.as_ref().ok_or_else(|| {
            LimboError::InternalError("abort_speculative requires versioned storage".into())
        })?;
        let next_oid = self.db.dialect().current_next_oid();
        let spent = switch.abort_speculative(next_oid)?;
        let saved = self
            .speculative_base_schema
            .lock()
            .take()
            .unwrap_or_else(|| self.db.clone_schema());
        let schema_changed = !Arc::ptr_eq(&saved, &*self.schema.read());
        if schema_changed {
            let _mutation_guard = self.begin_schema_mutation();
            self.replace_main_schema(saved);
            self.bump_prepare_context_generation();
        }
        Ok(spent)
    }

    /// Stages a commutative delta update as an [`EscrowSpec`] (or demotes to a plain `Put` if
    /// ineligible or previously read) inside the active speculative capture (`§1.2`).
    pub fn record_speculative_escrow(
        &self,
        spec: crate::storage::versioned::escrow_bamboo::EscrowSpec,
        resolved_record: Vec<u8>,
        eligibility: crate::storage::versioned::escrow_bamboo::EscrowEligibility,
    ) -> Result<bool> {
        let switch = self.versioned.as_ref().ok_or_else(|| {
            LimboError::InternalError("record_speculative_escrow requires versioned storage".into())
        })?;
        switch.record_speculative_escrow(spec, resolved_record, eligibility)
    }

    pub(crate) fn sorted_fetches(&self) -> bool {
        self.sorted_fetches.load(Ordering::Acquire)
    }

    /// Amphora (PL.13, `docs/design/planner.md`, "Decision (lane pl13)"): lets newly prepared
    /// statements emit an index nested-loop join with a hash join beside it, switching to the hash
    /// join at the learned costs' break-even when the outer rows outgrow the estimate. Off by
    /// default until the coordinator's measurement of it says otherwise.
    pub fn set_adaptive_joins(&self, on: bool) {
        self.adaptive_joins.store(on, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn adaptive_joins(&self) -> bool {
        self.adaptive_joins.load(Ordering::Acquire)
    }

    /// Amphora (PL.13): how many adaptive joins on this connection have switched to a hash join.
    pub fn adaptive_join_switches(&self) -> u64 {
        self.adaptive_join_switches.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_join_switch(&self) {
        self.adaptive_join_switches.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13): how many adaptive joins on this connection built a hash table whose rows
    /// were past the estimate's error, handing their statements to a second prepare.
    pub fn adaptive_replans(&self) -> u64 {
        self.adaptive_replans.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_replan(&self) {
        self.adaptive_replans.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, a materialization point): how many hash joins the planner chose on this
    /// connection had their build's rows counted against the estimate (each re-plan past its error
    /// is in [`Connection::adaptive_replans`] too).
    pub fn adaptive_build_checks(&self) -> u64 {
        self.adaptive_build_checks.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_build_check(&self) {
        self.adaptive_build_checks.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, lane replan-5): how many filtered builds of hash joins the planner chose on
    /// this connection had their rows counted against the share of the table the plan's filter
    /// estimate kept.
    pub fn adaptive_filter_checks(&self) -> u64 {
        self.adaptive_filter_checks.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_filter_check(&self) {
        self.adaptive_filter_checks.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, lane replan-5): how many of those counted past the estimate's error and
    /// stored the counted share for the planner (each is in [`Connection::adaptive_replans`] too).
    pub fn adaptive_filter_corrections(&self) -> u64 {
        self.adaptive_filter_corrections.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_filter_correction(&self) {
        self.adaptive_filter_corrections
            .fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, lane replan-5): how many ORDER BY sorters fed by one table's scan on this
    /// connection had their input rows counted against the plan's estimate of that scan (each
    /// re-plan past its error is in [`Connection::adaptive_replans`] too).
    pub fn adaptive_sort_checks(&self) -> u64 {
        self.adaptive_sort_checks.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_sort_check(&self) {
        self.adaptive_sort_checks.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, lane replan-6): how many stored results of uncorrelated FROM-clause
    /// subqueries on this connection had their rows counted against the plan's estimate once
    /// filled (each re-plan past its error is in [`Connection::adaptive_replans`] too).
    pub fn adaptive_subquery_checks(&self) -> u64 {
        self.adaptive_subquery_checks.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_subquery_check(&self) {
        self.adaptive_subquery_checks.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, the in-run hand-off; `docs/design/planner.md`, "Decision (lane pl13)"): when
    /// an adaptive join's build counts past its estimate's band in a read-only statement's run that
    /// has returned no row yet, the run stops and starts again on a plan made on the counted rows.
    /// On by default: it acts only where adaptive joins do (`set_adaptive_joins`). Off, the new plan
    /// waits for the statement's next run.
    pub fn set_adaptive_handoff(&self, on: bool) {
        self.adaptive_handoff.store(on, Ordering::Release);
    }

    pub(crate) fn adaptive_handoff(&self) -> bool {
        self.adaptive_handoff.load(Ordering::Acquire)
    }

    /// Amphora (PL.13): how many runs on this connection an adaptive join's build handed to a
    /// second prepare part way through.
    pub fn adaptive_handoffs(&self) -> u64 {
        self.adaptive_handoffs.load(Ordering::Acquire)
    }

    pub(crate) fn count_adaptive_handoff(&self) {
        self.adaptive_handoffs.fetch_add(1, Ordering::AcqRel);
    }

    /// Amphora (PL.13, T-PL.13.1; lane T9, the versioned cost snapshot): plans newly prepared
    /// statements with this whole set of weights in place of the learned ones, the page-miss ratio
    /// included, so no cost input of a test's plans moves with the machine's timings, its cache or
    /// the test's earlier runs. None: the learned ones again. Lane T17: the bench's too
    /// (`--pin-weights`), so two arms or two plans are made on identical cost inputs.
    #[cfg(any(test, feature = "simulator", feature = "bench"))]
    pub fn pin_cost_weights(
        &self,
        weights: Option<crate::translate::optimizer::learned_costs::LearnedWeights>,
    ) {
        *self.pinned_cost_weights.write() = weights;
        self.bump_prepare_context_generation();
    }

    pub(crate) fn pinned_cost_weights(
        &self,
    ) -> Option<crate::translate::optimizer::learned_costs::LearnedWeights> {
        *self.pinned_cost_weights.read()
    }

    /// Amphora (G6 step 3, learned plan hints; `optimizer::plan_hints`): lets newly prepared
    /// statements build an automatic index for a join, on by default as SQLite's planner has it.
    /// Off, the planner weighs every join without one. `JoinMethods::NestedLoopsOnly` builds none
    /// either way.
    pub fn set_automatic_indexes(&self, on: bool) {
        self.automatic_indexes.store(on, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn automatic_indexes(&self) -> bool {
        self.automatic_indexes.load(Ordering::Acquire)
    }

    /// Amphora (query speed step 7, QT.7; a prototype behind this switch, off by default): newly
    /// prepared read-only statements scan tables by decoding each leaf once into column batches
    /// (`vdbe/leaf_batch.rs`) instead of each row's columns as they are read. Off until its
    /// measurement against the row-at-a-time scan (the coordinator's) says otherwise.
    pub fn set_vectorized_scans(&self, on: bool) {
        self.vectorized_scans.store(on, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn vectorized_scans(&self) -> bool {
        self.vectorized_scans.load(Ordering::Acquire)
    }

    /// Choose how correlated subqueries are planned in newly prepared statements.
    #[cfg(feature = "simulator")]
    pub fn set_subquery_unnesting_mode(&self, mode: SubqueryUnnestingMode) {
        self.subquery_unnesting_mode.set(mode);
        self.bump_prepare_context_generation();
    }

    #[cfg(feature = "simulator")]
    pub(crate) fn subquery_unnesting_mode(&self) -> SubqueryUnnestingMode {
        self.subquery_unnesting_mode.get()
    }

    /// check if connection executes nested program (so it must not do any "finalization" work as parent program will handle it)
    pub fn is_nested_stmt(&self) -> bool {
        self.nestedness.load(Ordering::SeqCst) > 0
    }
    /// starts nested program execution
    pub fn start_nested(&self) {
        self.nestedness.fetch_add(1, Ordering::SeqCst);
    }
    /// ends nested program execution
    pub fn end_nested(&self) {
        self.nestedness.fetch_add(-1, Ordering::SeqCst);
    }

    /// Check if a specific trigger is currently compiling (for recursive trigger prevention)
    pub fn trigger_is_compiling(&self, trigger: &Arc<Trigger>) -> bool {
        let compiling = self.compiling_triggers.read();
        if let Some(trigger) = compiling.iter().find(|t| Arc::ptr_eq(t, trigger)) {
            tracing::debug!("Trigger is already compiling: {}", trigger.name);
            return true;
        }
        false
    }

    pub fn start_trigger_compilation(&self, trigger: Arc<Trigger>) {
        tracing::debug!("Starting trigger compilation: {}", trigger.name);
        self.compiling_triggers.write().push(trigger);
    }

    pub fn end_trigger_compilation(&self) {
        tracing::debug!(
            "Ending trigger compilation: {:?}",
            self.compiling_triggers.read().last().map(|t| &t.name)
        );
        self.compiling_triggers.write().pop();
    }

    /// Check if a specific trigger is currently executing (for recursive trigger prevention)
    pub fn is_trigger_executing(&self, trigger: &Arc<Trigger>) -> bool {
        let executing = self.executing_triggers.read();
        if let Some(active_trigger) = executing.iter().find(|t| Arc::ptr_eq(t, trigger)) {
            tracing::debug!("Trigger is already executing: {}", trigger.name);
            debug_assert!(Arc::ptr_eq(active_trigger, trigger));
            return true;
        }
        false
    }

    pub fn start_trigger_execution(&self, trigger: Arc<Trigger>) {
        tracing::debug!("Starting trigger execution: {}", trigger.name);
        self.executing_triggers.write().push(trigger);
    }

    pub fn end_trigger_execution(&self) {
        tracing::debug!(
            "Ending trigger execution: {:?}",
            self.executing_triggers.read().last().map(|t| &t.name)
        );
        self.executing_triggers.write().pop();
    }

    fn should_retry_cross_process_schema_lookup(
        self: &Arc<Connection>,
        err: &LimboError,
    ) -> Result<bool> {
        let LimboError::ParseError(msg) = err else {
            return Ok(false);
        };
        if !msg.contains("no such table") && !msg.contains("table not found") {
            return Ok(false);
        }
        if self.get_tx_state() != TransactionState::None {
            return Ok(false);
        }
        if let Some(switch) = self.versioned.as_ref() {
            if switch.is_speculative() {
                return Ok(false);
            }
            switch.refresh_if_needed();
            if switch.schema_gen_stale()
                || switch.storage().schema_cookie() > self.schema.read().schema_version
            {
                self.maybe_reparse_schema()?;
                return Ok(true);
            }
        }
        if self.db.shared_wal_coordination()?.is_none() {
            return Ok(false);
        }
        self.maybe_reparse_schema()?;
        Ok(true)
    }

    fn sync_versioned_schema_if_idle(self: &Arc<Connection>) -> Result<()> {
        let Some(switch) = self.versioned.as_ref() else {
            return Ok(());
        };
        if switch.is_speculative() || self.get_tx_state() != TransactionState::None {
            return Ok(());
        }
        switch.refresh_if_needed();
        if switch.schema_gen_stale() {
            return self.maybe_reparse_schema();
        }
        self.maybe_update_schema();
        if switch.storage().schema_cookie() > self.schema.read().schema_version {
            self.maybe_reparse_schema()?;
        }
        Ok(())
    }

    #[amphora_engine_macros::trace_stack]
    fn compile_cmd(
        self: &Arc<Connection>,
        cmd: Cmd,
        source: crate::translate::pg_bridge::PlanSource<'_>,
        origin: StatementOrigin,
        prepare_options: &PrepareOptions,
    ) -> Result<(Program, Arc<Pager>, QueryMode)> {
        self.sync_versioned_schema_if_idle()?;
        self.maybe_update_schema();

        let syms = self.syms.read();
        let pager = self.pager.load().clone();
        let mode = QueryMode::new(&cmd);
        let (Cmd::Stmt(stmt) | Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. }) = cmd;
        let schema = self.schema.read().clone();
        if let crate::translate::pg_bridge::PlanSource::Bridged(bridged) = source {
            if !bridged.matches_schema(&schema, self.non_main_ddl_fingerprint()) {
                return Err(LimboError::SchemaUpdated);
            }
        }
        match translate::translate(
            &schema,
            stmt,
            pager.clone(),
            self.clone(),
            &syms,
            mode,
            source,
            origin,
            prepare_options,
        ) {
            Ok(program) => Ok((program, pager, mode)),
            Err(err) if self.should_retry_cross_process_schema_lookup(&err)? => {
                // Cold path: re-parse the SQL from scratch after schema refresh rather
                // than cloning the original AST, which can overflow the stack
                // on deeply nested expression trees.
                drop(syms);
                self.sync_versioned_schema_if_idle()?;
                self.maybe_update_schema();
                let schema = self.schema.read().clone();
                let cmd = match source {
                    crate::translate::pg_bridge::PlanSource::Sql(input) => {
                        crate::stack::trace_stack!("schema_retry_parse");
                        let (cmd, _) = self.parse_sql(input)?;
                        let Some(cmd) = cmd else {
                            return Err(err);
                        };
                        cmd
                    }
                    crate::translate::pg_bridge::PlanSource::Bridged(bridged) => {
                        if !bridged.matches_schema(&schema, self.non_main_ddl_fingerprint()) {
                            return Err(LimboError::SchemaUpdated);
                        }
                        Cmd::Stmt((*bridged.stmt).clone())
                    }
                };
                let syms = self.syms.read();
                let pager = self.pager.load().clone();
                let mode = QueryMode::new(&cmd);
                let (Cmd::Stmt(stmt) | Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. }) =
                    cmd;
                translate::translate(
                    &schema,
                    stmt,
                    pager.clone(),
                    self.clone(),
                    &syms,
                    mode,
                    source,
                    origin,
                    prepare_options,
                )
                .map(|program| (program, pager, mode))
            }
            Err(err) => Err(err),
        }
    }

    pub fn prepare(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self._prepare(sql)
    }

    pub fn prepare_sqlite(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self.prepare_with_origin(sql, StatementOrigin::Root)
    }

    #[doc(hidden)]
    pub fn prepare_internal(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self.prepare_with_origin(sql, StatementOrigin::InternalHelper)
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn _prepare(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Statement> {
        self.prepare_with_origin(sql, StatementOrigin::Root)
    }

    #[amphora_engine_macros::trace_stack]
    pub(crate) fn prepare_with_origin(
        self: &Arc<Connection>,
        sql: impl AsRef<str>,
        origin: StatementOrigin,
    ) -> Result<Statement> {
        let dialect = self.db.dialect();
        self.prepare_with_parser(sql, origin, |sql| dialect.parse(sql))
    }

    /// [`Self::prepare_with_origin`], the SQL parsed by `parse`.
    fn prepare_with_parser(
        self: &Arc<Connection>,
        sql: impl AsRef<str>,
        origin: StatementOrigin,
        parse: impl Fn(&str) -> Result<(Option<Cmd>, usize)>,
    ) -> Result<Statement> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if sql.as_ref().is_empty() {
            return Err(LimboError::InvalidArgument(
                "The supplied SQL string contains no statements".to_string(),
            ));
        }

        let needs_nested_guard = origin.needs_nested_guard();
        if needs_nested_guard {
            self.start_nested();
        }
        let result = (|| {
            let sql = sql.as_ref();
            tracing::debug!("Preparing: {}", sql);

            let (cmd, byte_offset_end) = {
                crate::stack::trace_stack!("parse");
                self.temp.sql_parse_calls.fetch_add(1, Ordering::Relaxed);
                parse(sql)?
            };
            let cmd = match cmd {
                Some(cmd) => cmd,
                None => {
                    return Err(LimboError::InvalidArgument(
                        "The supplied SQL string contains no statements".to_string(),
                    ));
                }
            };
            let input = str::from_utf8(&sql.as_bytes()[..byte_offset_end])
                .unwrap()
                .trim();
            // Amphora (PL.8, lane pl8-17): a root statement takes the fast plan where a placement
            // for the exact search is chosen, and hands that search off.
            let prepare_options = PrepareOptions {
                fast_search: origin == StatementOrigin::Root
                    && self.background_search() != BackgroundSearch::Off,
                ..PrepareOptions::default()
            };
            let (program, pager, mode) = self.compile_cmd(
                cmd,
                crate::translate::pg_bridge::PlanSource::Sql(input),
                origin,
                &prepare_options,
            )?;

            let mut statement = Statement::new_with_origin(
                program,
                pager,
                mode,
                byte_offset_end,
                origin,
                needs_nested_guard,
            );
            statement.hand_off_exact_search();
            Ok(statement)
        })();
        if result.is_err() && needs_nested_guard {
            self.end_nested();
        }
        result
    }

    /// Prepare an already-translated statement while keeping the original
    /// SQL text.
    ///
    /// A frontend that already has an engine AST can call this instead of
    /// parsing through [`Dialect::parse`](crate::Dialect::parse), while the
    /// original text remains available for schema storage, diagnostics, and
    /// later re-preparation through the dialect.
    pub fn prepare_translated_stmt(
        self: &Arc<Connection>,
        stmt: ast::Stmt,
        input: &str,
    ) -> Result<Statement> {
        self.prepare_translated_cmd(ast::Cmd::Stmt(stmt), input)
    }

    pub fn prepare_translated_stmt_with_options(
        self: &Arc<Connection>,
        stmt: ast::Stmt,
        input: &str,
        prepare_options: &PrepareOptions,
    ) -> Result<Statement> {
        self.prepare_translated_cmd_with_options(ast::Cmd::Stmt(stmt), input, prepare_options)
    }

    /// Prepare an already-translated command while keeping the original SQL
    /// text.
    pub fn prepare_translated_cmd(
        self: &Arc<Connection>,
        cmd: ast::Cmd,
        input: &str,
    ) -> Result<Statement> {
        self.prepare_translated_cmd_with_options(cmd, input, &PrepareOptions::default())
    }

    pub fn prepare_translated_cmd_with_options(
        self: &Arc<Connection>,
        cmd: ast::Cmd,
        input: &str,
        prepare_options: &PrepareOptions,
    ) -> Result<Statement> {
        self.prepare_cmd_with_input_and_origin(cmd, input, StatementOrigin::Root, prepare_options)
    }

    /// Number of statements prepared via direct typed `pg_bridge` (zero SQL-string round-trip).
    pub fn pg_bridge_hits(&self) -> u64 {
        self.temp.pg_bridge_hits.load(Ordering::Relaxed)
    }

    /// Number of PG statements that fell back from `pg_bridge` to SQL-string `lower()`.
    pub fn pg_bridge_fallbacks(&self) -> u64 {
        self.temp.pg_bridge_fallbacks.load(Ordering::Relaxed)
    }

    /// Records a `pg_bridge` fallback to SQL-string `lower()` on this connection.
    pub fn record_pg_bridge_fallback(&self) {
        self.temp
            .pg_bridge_fallbacks
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Number of times `Dialect::parse` (`amphora_engine_parser::Parser`) ran on this connection.
    pub fn sql_parse_calls(&self) -> u64 {
        self.temp.sql_parse_calls.load(Ordering::Relaxed)
    }

    /// Converts a typed PostgreSQL lowered IR statement directly into an Engine [`ast::Stmt`].
    pub fn pg_ir_to_ast(stmt: &amphora_pg_analysis::lower::ir::IrStmt) -> Result<ast::Stmt> {
        crate::translate::pg_bridge::ir_stmt_to_ast(stmt)
    }

    /// Estimates owned heap bytes of an Engine [`ast::Stmt`] iteratively (`CLAUDE.md §2`).
    pub fn pg_stmt_heap_bytes(stmt: &ast::Stmt) -> usize {
        crate::translate::pg_bridge::stmt_heap_bytes(stmt)
    }

    /// Prepares a PostgreSQL [`ast::Stmt`] directly into an Engine [`Statement`] without SQL-string
    /// formatting or invoking `amphora_engine_parser::Parser`.
    pub fn prepare_pg_ast(self: &Arc<Connection>, stmt: ast::Stmt) -> Result<Statement> {
        self.prepare_pg_ast_shared(Arc::new(stmt))
    }

    /// Prepares a shared PostgreSQL [`ast::Stmt`] directly into an Engine [`Statement`], attaching
    /// the [`Arc`] directly to [`crate::vdbe::PreparedProgram`] so `Statement::reprepare`,
    /// `choose_plan`, and adaptive `BackgroundSearch` recompile with zero SQL parsing, zero AST
    /// duplication on the heap, deterministic drop cleanup, and exact `Use::Sessions` budget
    /// accounting.
    /// Returns a deterministic 128-bit fingerprint of this connection's `TEMP` and attached
    /// database DDL schemas (excluding internal `ANALYZE` stats tables), fast-pathing to `0`
    /// with zero locks when no non-main pagers exist.
    #[inline]
    pub(crate) fn non_main_ddl_fingerprint(&self) -> u128 {
        if !self.has_non_main_pagers.load(Ordering::Acquire) {
            return 0;
        }
        self.non_main_ddl_fingerprint_cold()
    }

    #[inline(never)]
    fn non_main_ddl_fingerprint_cold(&self) -> u128 {
        let temp_schema = self
            .temp
            .database
            .read()
            .as_ref()
            .map(|temp_db| temp_db.db.schema.lock().clone());

        let attached: SmallVec<[(usize, String, Arc<Database>); 4]> = {
            let catalog = self.attached_databases.read();
            let mut entries = SmallVec::with_capacity(catalog.index_to_data.len());
            for &idx in catalog.indexes_in_attach_order() {
                if let Some(entry) = catalog.index_to_data.get(&idx) {
                    let alias = catalog
                        .name_to_index
                        .iter()
                        .find_map(|(name, &id)| (id == idx).then(|| name.clone()))
                        .unwrap_or_default();
                    entries.push((idx, alias, Arc::clone(&entry.db)));
                }
            }
            entries
        };

        if temp_schema.is_none() && attached.is_empty() {
            return 0;
        }

        let mut h = crate::translate::pg_bridge::Fnv128::new();
        match temp_schema {
            Some(schema) => {
                h.bytes(b"TEMP");
                h.u128(schema.ddl_fingerprint());
            }
            None => h.bytes(b"NOTEMP"),
        }

        let snap_pinned = self
            .versioned
            .as_ref()
            .is_some_and(|s| s.is_read_only_snap_pinned());
        h.bytes(b"ATT");
        h.usize(attached.len());
        for (idx, alias, db) in attached {
            h.usize(idx);
            h.str(&alias);
            let schema = if snap_pinned {
                self.pinned_attached_schemas
                    .read()
                    .get(&idx)
                    .cloned()
                    .or_else(|| self.database_schemas.read().get(&idx).cloned())
                    .unwrap_or_else(|| db.schema.lock().clone())
            } else {
                self.database_schemas
                    .read()
                    .get(&idx)
                    .cloned()
                    .unwrap_or_else(|| db.schema.lock().clone())
            };
            h.u128(schema.ddl_fingerprint());
        }
        h.finish_u128()
    }

    pub fn prepare_pg_ast_shared(
        self: &Arc<Connection>,
        stmt: Arc<ast::Stmt>,
    ) -> Result<Statement> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if let Err(err) = crate::translate::pg_bridge::check_ast_expr_depth(&stmt) {
            if let Ok(owned) = Arc::try_unwrap(stmt) {
                crate::translate::pg_bridge::dismantle_stmt_iteratively(owned);
            }
            return Err(err);
        }
        let heap_bytes = crate::translate::pg_bridge::stmt_heap_bytes(&stmt);
        self.sync_versioned_schema_if_idle()?;
        self.maybe_update_schema();
        let compiled_schema_fingerprint = self.schema.read().ddl_fingerprint();
        let compiled_non_main_fingerprint = self.non_main_ddl_fingerprint();
        let bridged = Arc::new(crate::translate::pg_bridge::BridgedAst::new(
            stmt,
            heap_bytes,
            compiled_schema_fingerprint,
            compiled_non_main_fingerprint,
        ));
        let prepare_options = PrepareOptions {
            fast_search: self.background_search() != BackgroundSearch::Off,
            ..PrepareOptions::default()
        };
        let mut prepared = self.prepare_cmd_with_source_and_origin(
            ast::Cmd::Stmt((*bridged.stmt).clone()),
            crate::translate::pg_bridge::PlanSource::Bridged(&bridged),
            StatementOrigin::Root,
            &prepare_options,
        )?;
        prepared.hand_off_exact_search();
        self.temp.pg_bridge_hits.fetch_add(1, Ordering::Relaxed);
        Ok(prepared)
    }

    /// Prepares a typed PostgreSQL lowered IR statement directly without SQL-string round-trip.
    pub fn prepare_pg_ir(
        self: &Arc<Connection>,
        stmt: &amphora_pg_analysis::lower::ir::IrStmt,
    ) -> Result<Statement> {
        let ast = crate::translate::pg_bridge::ir_stmt_to_ast(stmt)?;
        self.prepare_pg_ast(ast)
    }

    /// Lowers and prepares an analyzed PostgreSQL 19 [`amphora_pg_analysis::Query`] directly into
    /// a bound Engine [`Statement`] without SQL-string formatting or re-parsing.
    ///
    /// Returns `Ok(None)` when the query falls back to SQL-string `lower()` (incrementing
    /// [`Self::pg_bridge_fallbacks`]).
    pub fn prepare_pg_query(
        self: &Arc<Connection>,
        query: &amphora_pg_analysis::Query,
        session: &amphora_pg_analysis::Session<'_>,
        params: &[Option<amphora_pg_analysis::Value>],
        include_fields: bool,
    ) -> Result<Option<PreparedPgTuple>> {
        match crate::translate::pg_bridge::bridge_query(query, session, params, include_fields)? {
            crate::translate::pg_bridge::BridgeOutcome::FallbackToLower => {
                self.record_pg_bridge_fallback();
                Ok(None)
            }
            crate::translate::pg_bridge::BridgeOutcome::Bridged(bridged) => {
                let mut stmt = self.prepare_pg_ast_shared(bridged.stmt)?;
                for (at, value) in bridged.binds.into_iter().enumerate() {
                    let index = at
                        .checked_add(1)
                        .and_then(std::num::NonZero::new)
                        .ok_or_else(|| {
                            LimboError::InternalError(
                                "a statement has too many parameters".to_owned(),
                            )
                        })?;
                    stmt.bind_at(index, value)?;
                }
                Ok(Some((stmt, bridged.fields, bridged.lock)))
            }
        }
    }

    #[amphora_engine_macros::trace_stack]
    fn prepare_cmd_with_input_and_origin(
        self: &Arc<Connection>,
        cmd: ast::Cmd,
        input: &str,
        origin: StatementOrigin,
        prepare_options: &PrepareOptions,
    ) -> Result<Statement> {
        self.prepare_cmd_with_source_and_origin(
            cmd,
            crate::translate::pg_bridge::PlanSource::Sql(input),
            origin,
            prepare_options,
        )
    }

    #[amphora_engine_macros::trace_stack]
    fn prepare_cmd_with_source_and_origin(
        self: &Arc<Connection>,
        cmd: ast::Cmd,
        source: crate::translate::pg_bridge::PlanSource<'_>,
        origin: StatementOrigin,
        prepare_options: &PrepareOptions,
    ) -> Result<Statement> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let needs_nested_guard = origin.needs_nested_guard();
        if needs_nested_guard {
            self.start_nested();
        }
        let result = (|| {
            let (program, pager, mode) = self.compile_cmd(cmd, source, origin, prepare_options)?;
            Ok(Statement::new_with_origin(
                program,
                pager,
                mode,
                0,
                origin,
                needs_nested_guard,
            ))
        })();
        if result.is_err() && needs_nested_guard {
            self.end_nested();
        }
        result
    }

    /// Begins a deferred transaction directly without SQL parsing or per-connection cached
    /// statement state, matching `BEGIN` (`TransactionType::Deferred`).
    pub fn begin_deferred_txn(self: &Arc<Connection>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if self.has_progress_handler() || self.is_nested_stmt() {
            let mut stmt = self.prepare_translated_stmt(
                ast::Stmt::Begin {
                    typ: None,
                    name: None,
                },
                "BEGIN",
            )?;
            return stmt.run_ignore_rows();
        }
        self.start_root_statement()?;
        let _root_guard = RootStatementGuard(self);
        if self.is_interrupted() {
            self.record_versioned_refusal();
            return Err(LimboError::Interrupt);
        }
        if !self.auto_commit.load(Ordering::SeqCst) {
            self.record_versioned_refusal();
            return Err(LimboError::TxError(
                "cannot start a transaction within a transaction".to_string(),
            ));
        }
        if self.tx_is_poisoned() {
            self.record_versioned_refusal();
            return Err(LimboError::InternalError(
                "rollback-only marker leaked outside an explicit transaction".to_string(),
            ));
        }
        self.auto_commit.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Commits the active explicit transaction directly without SQL parsing or per-connection
    /// cached statement state, matching `COMMIT`.
    pub fn commit_txn(self: &Arc<Connection>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pager = self.pager.load();
        let tx_state = self.get_tx_state();
        let cdc_commit_record = self
            .get_capture_data_changes_info()
            .as_ref()
            .is_some_and(|info| info.cdc_version().has_commit_record());
        let clean_versioned = !self.has_progress_handler()
            && !self.is_nested_stmt()
            && self.mv_store().is_none()
            && !self.has_non_main_pagers.load(Ordering::Acquire)
            && !self.has_temp_database()
            && self.view_transaction_states.is_empty()
            && !cdc_commit_record
            && !self.tx_is_poisoned()
            && !pager.holds_write_lock()
            && (!pager.holds_read_lock() || tx_state != TransactionState::None)
            && self.vtab_txn_states.read().is_empty()
            && matches!(
                tx_state,
                TransactionState::None
                    | TransactionState::Read
                    | TransactionState::Write {
                        schema_did_change: false,
                    }
            );
        let Some(main) = self
            .versioned
            .as_ref()
            .filter(|main| clean_versioned && !main.is_speculative())
        else {
            drop(pager);
            let mut stmt =
                self.prepare_translated_stmt(ast::Stmt::Commit { name: None }, "COMMIT")?;
            return stmt.run_ignore_rows();
        };
        if tx_state == TransactionState::None && !main.is_idle_clean() {
            drop(pager);
            let mut stmt =
                self.prepare_translated_stmt(ast::Stmt::Commit { name: None }, "COMMIT")?;
            return stmt.run_ignore_rows();
        }
        self.start_root_statement()?;
        let _root_guard = RootStatementGuard(self);
        if self.is_interrupted() {
            main.refused();
            return Err(LimboError::Interrupt);
        }
        if self.auto_commit.load(Ordering::SeqCst) {
            main.refused();
            return Err(LimboError::TxError(
                "cannot commit - no transaction is active".to_string(),
            ));
        }
        if self.n_active_writes.load(Ordering::SeqCst) > 0 {
            main.refused();
            return Err(LimboError::StatementsInProgress(
                "cannot commit transaction",
            ));
        }
        let fk_on = self.foreign_keys_enabled();
        if fk_on && self.get_deferred_foreign_key_violations() > 0 {
            let settled = main.settle_open_snapshot();
            main.refused();
            self.set_changes(0);
            settled?;
            return Err(LimboError::ForeignKeyConstraint(
                "FOREIGN KEY constraint failed".into(),
            ));
        }
        self.auto_commit.store(true, Ordering::SeqCst);
        let ended = if tx_state == TransactionState::None {
            Ok(())
        } else {
            // A writer that read through the pager ends there as the `COMMIT` program ends it.
            let read_ended =
                if matches!(tx_state, TransactionState::Write { .. }) && pager.holds_read_lock() {
                    pager
                        .io
                        .block(|| pager.commit_tx(self, self.get_sync_mode(), true))
                } else {
                    self.set_tx_state(TransactionState::None);
                    if pager.holds_read_lock() {
                        pager.end_read_tx();
                    }
                    Ok(())
                };
            let res = read_ended.and_then(|()| main.finish(false));
            if res.is_ok()
                && matches!(tx_state, TransactionState::Write { .. })
                && self.db.skipping.installs() != 0
            {
                self.db.skipping.committed(self.skipping_id());
            }
            res
        };
        if let Err(err) = ended {
            main.refused();
            self.rollback_current_txn_state(&pager, true);
            if matches!(
                err,
                LimboError::WriteWriteConflict
                    | LimboError::SchemaConflict
                    | LimboError::SerializationFailure
            ) {
                self.set_changes(0);
            }
            self.set_cdc_transaction_id(-1);
            return Err(err);
        }
        pager.clear_savepoints()?;
        if fk_on {
            self.clear_deferred_foreign_key_violations();
        }
        self.set_cdc_transaction_id(-1);
        self.index_methods_on_transaction_committed();
        self.clear_tx_poison();
        self.clear_named_savepoints();
        Ok(())
    }

    /// Rolls back the active explicit transaction directly without SQL parsing or per-connection
    /// cached statement state, matching `ROLLBACK`.
    pub fn rollback_txn(self: &Arc<Connection>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pager = self.pager.load();
        let tx_state = self.get_tx_state();
        let clean_versioned = !self.has_progress_handler()
            && !self.is_nested_stmt()
            && self.mv_store().is_none()
            && !self.has_non_main_pagers.load(Ordering::Acquire)
            && !self.has_temp_database()
            && self.view_transaction_states.is_empty()
            && !pager.holds_write_lock()
            && self.vtab_txn_states.read().is_empty()
            && !matches!(
                tx_state,
                TransactionState::Write {
                    schema_did_change: true,
                }
            );
        let Some(main) = self
            .versioned
            .as_ref()
            .filter(|main| clean_versioned && !main.is_speculative())
        else {
            drop(pager);
            let mut stmt = self.prepare_translated_stmt(
                ast::Stmt::Rollback {
                    tx_name: None,
                    savepoint_name: None,
                },
                "ROLLBACK",
            )?;
            return stmt.run_ignore_rows();
        };
        self.start_root_statement()?;
        let _root_guard = RootStatementGuard(self);
        if self.is_interrupted() {
            main.refused();
            return Err(LimboError::Interrupt);
        }
        if self.auto_commit.load(Ordering::SeqCst) {
            main.refused();
            return Err(LimboError::TxError(
                "cannot rollback - no transaction is active".to_string(),
            ));
        }
        if self.n_active_writes.load(Ordering::SeqCst) > 0 {
            main.refused();
            return Err(LimboError::StatementsInProgress(
                "cannot rollback transaction",
            ));
        }
        {
            let _mutation_guard = self.begin_schema_mutation();
            pager.rollback_tx(self);
        }
        self.index_methods_on_transaction_rolled_back();
        self.set_tx_state(TransactionState::None);
        self.auto_commit.store(true, Ordering::SeqCst);
        self.set_cdc_transaction_id(-1);
        pager.clear_savepoints()?;
        if self.foreign_keys_enabled() {
            self.clear_deferred_foreign_key_violations();
        }
        self.clear_tx_poison();
        self.clear_named_savepoints();
        Ok(())
    }

    /// Whether this is an internal connection used for MVCC bootstrap
    pub fn is_mvcc_bootstrap_connection(&self) -> bool {
        self.is_mvcc_bootstrap_connection.load(Ordering::SeqCst)
    }

    /// Promote MVCC bootstrap connection to a regular connection so it reads from the MV store again.
    pub fn promote_to_regular_connection(&self) {
        assert!(self.is_mvcc_bootstrap_connection.load(Ordering::SeqCst));
        self.is_mvcc_bootstrap_connection
            .store(false, Ordering::SeqCst);
    }

    /// Demote regular connection to MVCC bootstrap connection so it does not read from the MV store.
    pub fn demote_to_mvcc_connection(&self) {
        assert!(!self.is_mvcc_bootstrap_connection.load(Ordering::SeqCst));
        self.is_mvcc_bootstrap_connection
            .store(true, Ordering::SeqCst);
    }

    /// Parse schema from scratch if version of schema for the connection differs from the schema cookie in the root page.
    /// This function must be called outside of any transaction because internally it will start transaction session by itself.
    /// In multi-process mode, this is the only way to discover schema changes made by other processes.
    pub fn maybe_reparse_schema(self: &Arc<Connection>) -> Result<()> {
        let pager = self.pager.load().clone();
        let mv_store = self.mv_store();

        // maybe_reparse_schema must be called outside any explicit transaction
        // because it starts its own read transaction to load a fresh view of
        // sqlite_schema from disk.
        if self.get_tx_state() != TransactionState::None {
            return Ok(());
        }
        let had_main_mv_tx = self.get_mv_tx().is_some();

        if self.db.shared_wal_coordination()?.is_some() {
            // Cross-process schema changes can leave page 1 and sqlite_schema
            // pages cached from an earlier WAL snapshot. Drop the cache before
            // probing the cookie so reparsing observes the current committed view.
            pager.clear_page_cache(false);
            pager.set_schema_cookie(None);
        }

        if let Some(switch) = self.versioned.as_ref() {
            if switch.is_speculative() {
                return Ok(());
            }
            if switch.is_read_only_snap_pinned() {
                let snap_cookie = switch.effective_schema_cookie();
                let gen_id = switch.db_gen();
                let gen_stale = switch.schema_gen_stale();
                if !gen_stale && self.schema.read().schema_version == snap_cookie {
                    return Ok(());
                }
                if let Some(adopted) = self
                    .db
                    .schema_for_gen(gen_id)
                    .filter(|s| s.schema_version == snap_cookie)
                {
                    self.replace_main_schema(adopted);
                    self.bump_prepare_context_generation();
                    switch.mark_schema_gen_synced_to(gen_id);
                    return Ok(());
                }
                self.set_tx_state(TransactionState::Read);
                if gen_stale {
                    switch.mark_schema_gen_synced_to(gen_id);
                }
                let reparse_result = self.reparse_schema();
                if gen_stale && reparse_result.is_err() {
                    switch.mark_schema_gen_stale();
                }
                let previous = self.transaction_state.swap(TransactionState::None);
                reparse_result?;
                if !matches!(previous, TransactionState::None | TransactionState::Read) {
                    return Err(LimboError::InternalError(format!(
                        "unexpected end transaction state during pinned snapshot reparse: {previous:?}"
                    )));
                }
                self.bump_prepare_context_generation();
                switch.mark_schema_gen_synced_to(gen_id);
                if gen_stale
                    && switch.storage().storage_gen() == gen_id
                    && snap_cookie == switch.storage().schema_cookie()
                {
                    self.db
                        .replace_schema_for_gen(self.schema.read().clone(), gen_id);
                    self.db
                        .dialect()
                        .load_next_oid(switch.header_metadata().pg_next_oid);
                }
                return Ok(());
            }
        }

        let on_disk_schema_version = if let Some(switch) = self.versioned.as_ref() {
            switch.effective_schema_cookie()
        } else if mv_store.as_ref().is_some() {
            self.read_current_schema_cookie().or_else(|err| match err {
                LimboError::Page1NotAlloc => Ok(0),
                other => Err(other),
            })?
        } else {
            // first, quickly read schema_version from the root page in order to check if schema changed
            pager.begin_read_tx()?;
            let on_disk_schema_version = pager
                .io
                .block(|| pager.with_header(|header| header.schema_cookie));

            let on_disk_schema_version = match on_disk_schema_version {
                Ok(db_schema_version) => db_schema_version.get(),
                Err(LimboError::Page1NotAlloc) => {
                    // this means this is a fresh db, so return a schema version of 0
                    0
                }
                Err(err) => {
                    pager.end_read_tx();
                    return Err(err);
                }
            };
            pager.end_read_tx();
            on_disk_schema_version
        };

        let db_schema_version = self.db.schema.lock().schema_version;
        tracing::debug!(
            "path: {}, db_schema_version={} vs on_disk_schema_version={}",
            self.db.path,
            db_schema_version,
            on_disk_schema_version
        );
        let reparse_gen = self.versioned.as_ref().and_then(|switch| {
            switch.refresh_if_needed();
            switch.schema_gen_stale().then(|| switch.db_gen())
        });
        let force_gen_reparse = reparse_gen.is_some();
        // If another connection already reparsed `sqlite_schema` for this exact generation and
        // cookie, adopt that fresh schema directly without re-scanning tree 1.
        if let Some(gen_id) = reparse_gen {
            if gen_id > 0 {
                if let Some(adopted) = self
                    .db
                    .schema_for_gen(gen_id)
                    .filter(|s| s.schema_version == on_disk_schema_version)
                {
                    self.replace_main_schema(adopted);
                    self.bump_prepare_context_generation();
                    if let Some(switch) = self.versioned.as_ref() {
                        switch.mark_schema_gen_synced_to(gen_id);
                    }
                    return Ok(());
                }
            }
        }
        // if schema_versions matches and storage generation did not advance - exit early
        if !force_gen_reparse && db_schema_version == on_disk_schema_version {
            return Ok(());
        }

        // start read transaction manually, because we will read schema cookie once again and
        // we must be sure that it will consistent with schema content
        //
        // from now on we must be very careful with errors propagation
        // in order to not accidentally keep read transaction opened
        pager.begin_read_tx()?;
        self.set_tx_state(TransactionState::Read);

        // Mark synced before running the internal `SELECT ... FROM sqlite_schema` reparse query so
        // `CheckSchemaCookie` does not bounce the reparse itself with `SchemaUpdated`; restore
        // stale if reparsing fails.
        if let Some(gen_id) = reparse_gen {
            if let Some(switch) = self.versioned.as_ref() {
                switch.mark_schema_gen_synced_to(gen_id);
            }
        }
        let reparse_result = self.reparse_schema();
        if force_gen_reparse && reparse_result.is_err() {
            if let Some(switch) = self.versioned.as_ref() {
                switch.mark_schema_gen_stale();
            }
        }

        let previous = self.transaction_state.swap(TransactionState::None);
        turso_assert!(
            matches!(previous, TransactionState::None | TransactionState::Read),
            "unexpected end transaction state"
        );
        // close opened transaction if it was kept open
        // (in most cases, it will be automatically closed if stmt was executed properly)
        if previous == TransactionState::Read {
            pager.end_read_tx();
            if let Some(switch) = self.versioned.as_ref() {
                let _ = switch.finish(true);
            }
        }
        if !had_main_mv_tx {
            self.clear_internal_main_mvcc_tx(&pager);
        }

        reparse_result?;

        let schema = self.schema.read().clone();
        if let Some(gen_id) = reparse_gen {
            self.db.replace_schema_for_gen(schema, gen_id);
            if let Some(switch) = self.versioned.as_ref() {
                self.db
                    .dialect()
                    .load_next_oid(switch.header_metadata().pg_next_oid);
                switch.mark_schema_gen_synced_to(gen_id);
            }
        } else if let Some(switch) = self.versioned.as_ref() {
            self.db
                .dialect()
                .load_next_oid(switch.header_metadata().pg_next_oid);
            self.db
                .update_schema_if_newer_for_gen(schema, switch.db_gen());
        } else {
            self.db.update_schema_if_newer(schema);
        }
        Ok(())
    }

    /// Parse schema from scratch even if the schema cookie did not change.
    ///
    /// Sync replace-base can install a page snapshot outside ordinary SQL DDL.
    /// The replacement may reuse the same schema cookie while changing root
    /// pages, so cookie-based refresh would keep stale btree metadata.
    #[cfg(feature = "conn_raw_api")]
    pub fn force_reparse_schema(self: &Arc<Connection>) -> Result<()> {
        self.force_reparse_schema_inner(true)
    }

    /// Like [`Self::force_reparse_schema`], but refreshes only this connection's
    /// own schema snapshot without publishing it to the shared database cache.
    ///
    /// Use this when the caller must further mutate the schema before it becomes
    /// visible to other connections.
    pub fn force_reparse_schema_without_publish(self: &Arc<Connection>) -> Result<()> {
        self.force_reparse_schema_inner(false)
    }

    /// Amphora (G7 step 2, `AC-NS.2.1`): the versioned storage the database at `db` keeps its
    /// trees on: the main database's, or an attached database's own; none for TEMP, whose trees
    /// stay on its pager, or with the switch off.
    #[inline]
    pub(crate) fn main_versioned(&self) -> Option<&crate::storage::versioned::switch::Switch> {
        self.versioned.as_deref()
    }

    /// Pins one engine-chosen read snapshot for a burst of autocommit rowid point reads
    /// ([`crate::Statement::try_stream_point_fast_in_burst`]); `Ok(None)` when the main database
    /// isn't on versioned storage, the connection is in a transaction, closed, interrupted or on
    /// MVCC, or no burst can begin now
    /// ([`crate::storage::versioned::switch::Switch::begin_read_burst`]).
    pub fn begin_read_burst(
        &self,
    ) -> Result<Option<crate::storage::versioned::switch::ReadBurstGuard<'_>>> {
        let Some(switch) = self.main_versioned() else {
            return Ok(None);
        };
        if !self.get_auto_commit()
            || !matches!(self.get_tx_state(), TransactionState::None)
            || self.is_closed()
            || self.is_interrupted()
            || self.mv_store().is_some()
        {
            return Ok(None);
        }
        switch.begin_read_burst()
    }

    pub(crate) fn versioned_for(
        &self,
        db: usize,
    ) -> Option<Arc<crate::storage::versioned::switch::Switch>> {
        let main = self.versioned.as_ref()?;
        match db {
            MAIN_DB_ID => Some(main.clone()),
            TEMP_DB_ID => None,
            _ => self.versioned_attached.read().get(&db).cloned(),
        }
    }

    /// Amphora (T-T1.3.1): the connection's switch over the versioned storage `db`, the main
    /// database's or an attached one's. The attached map's lock is let go before it returns, so a
    /// caller may wait on durability through the switch without holding it.
    pub(crate) fn versioned_switch_for(
        &self,
        db: &Arc<crate::storage::versioned::durable::Database>,
    ) -> Option<Arc<crate::storage::versioned::switch::Switch>> {
        let main = self.versioned.as_ref()?;
        if Arc::ptr_eq(&main.db(), db) {
            return Some(main.clone());
        }
        if !self.has_non_main_pagers.load(Ordering::Acquire) {
            return None;
        }
        let attached = self.versioned_attached.read();
        attached
            .values()
            .find(|switch| Arc::ptr_eq(&switch.db(), db))
            .cloned()
    }

    /// Amphora (G7 step 2, `AC-NS.2.1`): runs `f` on every versioned storage the connection's
    /// transaction may span, the main database's first, then each attached database's; every one
    /// is run even after one fails, and the first failure is returned.
    pub(crate) fn each_versioned(
        &self,
        mut f: impl FnMut(&crate::storage::versioned::switch::Switch) -> Result<()>,
    ) -> Result<()> {
        let Some(main) = self.versioned.as_ref() else {
            return Ok(());
        };
        let mut first = f(main).err();
        if self.has_non_main_pagers.load(Ordering::Acquire) {
            for switch in self.versioned_attached.read().values() {
                if let Err(e) = f(switch) {
                    first.get_or_insert(e);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Amphora (T-T1.3.1): a refusal this connection returns for a statement it rolled back
    /// outside `Program::abort` (a wait for a row's holder refused by deadlock, lock timeout or
    /// the wait itself) depends, on every versioned storage it may span, on the newest commit
    /// made ([`Switch::refused`](crate::storage::versioned::switch::Switch::refused)).
    pub fn record_versioned_refusal(&self) {
        let _ = self.each_versioned(|switch| {
            switch.refused();
            Ok(())
        });
    }

    /// Amphora (G7 step 2, `AC-NS.2.1`): reads the schema from the versioned storage's
    /// `sqlite_schema` (its tree 1) and loads `pg_next_oid` and `schema_cookie` from
    /// [`HeaderMetadata`], making the parsed schema the database's so every connection made after
    /// sees the tables and OID floor a reopened database holds.
    pub(crate) fn load_versioned_schema(self: &Arc<Connection>) -> Result<()> {
        if let Some(switch) = self.versioned.as_ref() {
            let meta = switch.header_metadata();
            self.db.dialect().load_next_oid(meta.pg_next_oid);
        }
        let read = self.force_reparse_schema_inner(false);
        let ended = self
            .versioned
            .as_ref()
            .map_or(Ok(()), |switch| switch.finish(true));
        read?;
        ended?;
        if let Some(switch) = self.versioned.as_ref() {
            let cookie = switch.header_metadata().schema_cookie;
            let _ = self.with_schema_mut(|schema| schema.schema_version = cookie);
            let gen_id = switch.db_gen();
            switch.mark_schema_gen_synced_to(gen_id);
            self.db
                .replace_schema_for_gen(self.schema.read().clone(), gen_id);
        } else {
            self.db.replace_schema(self.schema.read().clone());
        }
        Ok(())
    }

    /// Runs `f` with a standalone wait-free sealed read-only snapshot pinned on this connection's
    /// main and attached versioned storages (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.4`).
    ///
    /// Acquires zero `publish_gate.write()` locks: general SQL queries run inside `f` share the
    /// pinned snapshots while writers hold `publish_gate.write()`, and any write, `ATTACH`, or
    /// `DETACH` attempt returns [`LimboError::ReadOnly`].
    pub fn with_read_only_snap<T>(
        self: &Arc<Connection>,
        f: impl FnOnce(&Arc<Connection>) -> Result<T>,
    ) -> Result<T> {
        self.with_read_only_snap_inner(None, f)
    }

    /// Runs `f` with a standalone wait-free sealed read-only snapshot pinned at `>= min_ts` on
    /// main and pinned wait-free on every attached versioned database, with zero
    /// `publish_gate.write()` locks.
    pub fn with_read_only_snap_at<T>(
        self: &Arc<Connection>,
        min_ts: crate::storage::versioned::version::Ts,
        f: impl FnOnce(&Arc<Connection>) -> Result<T>,
    ) -> Result<T> {
        self.with_read_only_snap_inner(Some(min_ts), f)
    }

    fn with_read_only_snap_inner<T>(
        self: &Arc<Connection>,
        min_ts: Option<crate::storage::versioned::version::Ts>,
        f: impl FnOnce(&Arc<Connection>) -> Result<T>,
    ) -> Result<T> {
        let Some(switch) = self.versioned.as_ref() else {
            return Err(LimboError::InvalidArgument(
                if min_ts.is_some() {
                    "with_read_only_snap_at requires versioned storage"
                } else {
                    "with_read_only_snap requires versioned storage"
                }
                .into(),
            ));
        };
        let _main_guard = switch.enter_read_only_snap(min_ts)?;
        let attached: Vec<(usize, Arc<crate::storage::versioned::switch::Switch>)> =
            if self.has_non_main_pagers.load(Ordering::Acquire) {
                let mut list: Vec<_> = self
                    .versioned_attached
                    .read()
                    .iter()
                    .map(|(&db_id, s)| (db_id, Arc::clone(s)))
                    .collect();
                list.sort_unstable_by_key(|(db_id, _)| *db_id);
                list
            } else {
                Vec::new()
            };
        let mut attached_guards = Vec::with_capacity(attached.len());
        let mut pinned_schemas = if !attached.is_empty() {
            self.database_schemas.read().clone()
        } else {
            HashMap::default()
        };
        if !attached.is_empty() {
            let attached_dbs: Vec<(usize, Arc<Database>, Arc<Pager>)> = {
                let catalog = self.attached_databases.read();
                attached
                    .iter()
                    .filter_map(|(db_id, _)| {
                        catalog
                            .index_to_data
                            .get(db_id)
                            .map(|entry| (*db_id, Arc::clone(&entry.db), Arc::clone(&entry.pager)))
                    })
                    .collect()
            };
            for (db_id, attached_switch) in &attached {
                attached_guards.push(attached_switch.enter_read_only_snap(None)?);
                if let Some((_, attached_db, attached_pager)) =
                    attached_dbs.iter().find(|(id, _, _)| id == db_id)
                {
                    let gen_id = attached_switch.db_gen();
                    let snap_cookie = attached_switch.effective_schema_cookie();
                    let cached = attached_db
                        .schema_for_gen(gen_id)
                        .filter(|s| s.schema_version == snap_cookie);
                    let schema = if let Some(s) = cached {
                        attached_switch.mark_schema_gen_synced_to(gen_id);
                        s
                    } else {
                        let s = attached_db.reparse_pinned_versioned_schema(
                            attached_switch,
                            Arc::clone(attached_pager),
                        )?;
                        attached_switch.mark_schema_gen_synced_to(gen_id);
                        s
                    };
                    pinned_schemas.insert(*db_id, schema);
                }
            }
        }
        struct PinnedAttachedSchemaGuard<'a> {
            conn: &'a Connection,
            active: bool,
        }
        impl Drop for PinnedAttachedSchemaGuard<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.conn.pinned_attached_schemas.write().clear();
                    self.conn.bump_prepare_context_generation();
                }
            }
        }
        let mut schema_guard = PinnedAttachedSchemaGuard {
            conn: self,
            active: false,
        };
        if !pinned_schemas.is_empty() {
            *self.pinned_attached_schemas.write() = pinned_schemas;
            self.bump_prepare_context_generation();
            schema_guard.active = true;
        }
        self.maybe_reparse_schema()?;
        let out = f(self);
        drop(schema_guard);
        drop(attached_guards);
        out
    }

    /// Amphora: rebuild this writer's schema after importing unresolved-commit page images.
    /// The caller owns an explicit write transaction. Unlike an external committed restore,
    /// this must keep that transaction and its private WAL suffix, without publishing a schema
    /// to other connections until the transaction commits.
    #[cfg(feature = "conn_raw_api")]
    pub fn reparse_unpublished_schema(self: &Arc<Connection>) -> Result<()> {
        if !matches!(self.get_tx_state(), TransactionState::Write { .. }) {
            return Err(LimboError::InvalidArgument(
                "unpublished schema refresh requires a writer transaction".into(),
            ));
        }
        self.reparse_schema()
    }

    /// Amphora: a statement that runs one batch of an online index build's backfill (CP-T1.12):
    /// the rows of `index`'s table after rowid `after` (from the first without it), at most
    /// `rows`, each given its entry. Its one row is the last rowid it visited (NULL when none
    /// was past `after`) and how many it visited. Only a write-only index is backfilled.
    pub fn prepare_index_backfill(
        self: &Arc<Connection>,
        index: &str,
        after: Option<i64>,
        rows: u64,
    ) -> Result<Statement> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        self.sync_versioned_schema_if_idle()?;
        self.maybe_update_schema();
        let syms = self.syms.read();
        let pager = self.pager.load().clone();
        let schema = self.schema.read().clone();
        let input = format!("AMPHORA BACKFILL INDEX {index}");
        let program = translate::translate_index_backfill(
            &schema,
            self.clone(),
            &syms,
            &input,
            index,
            after,
            rows,
        )?;
        Ok(Statement::new_with_origin(
            program,
            pager,
            QueryMode::Normal,
            input.len(),
            StatementOrigin::Root,
            false,
        ))
    }

    fn force_reparse_schema_inner(self: &Arc<Connection>, publish: bool) -> Result<()> {
        if self.get_tx_state() != TransactionState::None {
            return Err(LimboError::Busy);
        }
        if self.get_mv_tx().is_some() || self.next_attached_mv_tx().is_some() {
            return Err(LimboError::Busy);
        }

        let pager = self.pager.load().clone();
        pager.clear_page_cache(false);
        pager.set_schema_cookie(None);
        pager.begin_read_tx()?;
        self.set_tx_state(TransactionState::Read);

        let is_speculative = self
            .versioned
            .as_ref()
            .is_some_and(|switch| switch.is_speculative());
        let was_gen_stale = !is_speculative
            && self
                .versioned
                .as_ref()
                .is_some_and(|switch| switch.schema_gen_stale());
        if was_gen_stale {
            if let Some(switch) = self.versioned.as_ref() {
                switch.mark_schema_gen_synced();
            }
        }
        let reparse_result = self.reparse_schema();
        if was_gen_stale && reparse_result.is_err() {
            if let Some(switch) = self.versioned.as_ref() {
                switch.mark_schema_gen_stale();
            }
        }

        let previous = self.transaction_state.swap(TransactionState::None);
        turso_assert!(
            matches!(previous, TransactionState::None | TransactionState::Read),
            "unexpected end transaction state"
        );
        if previous == TransactionState::Read {
            pager.end_read_tx();
            if let Some(switch) = self.versioned.as_ref() {
                let _ = switch.finish(!is_speculative);
            }
        }
        self.clear_internal_main_mvcc_tx(&pager);

        reparse_result?;

        if publish && !is_speculative {
            let schema = self.schema.read().clone();
            if let Some(switch) = self.versioned.as_ref() {
                self.db
                    .update_schema_if_newer_for_gen(schema, switch.db_gen());
            } else {
                self.db.update_schema_if_newer(schema);
            }
        }
        Ok(())
    }

    fn clear_internal_main_mvcc_tx(&self, pager: &Arc<Pager>) {
        let Some(tx_id) = self.get_mv_tx_id() else {
            return;
        };
        if let Some(mv_store) = self.mv_store().as_ref() {
            if mv_store.is_tx_rollbackable(tx_id) {
                let _mutation_guard = self.begin_schema_mutation();
                mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
            } else {
                self.set_mv_tx(None);
            }
        } else {
            self.set_mv_tx(None);
        }
        pager.cleanup_read_tx();
    }

    /// Blocking shim: drives [`Self::reparse_schema_nonblock`] to completion.
    /// Retained for the many synchronous callers (statement reprepare, attach,
    /// extension load, vacuum). The genuinely non-blocking callers (MVCC
    /// bootstrap, the open-db state machine) drive `*_nonblock` directly.
    pub(crate) fn reparse_schema(self: &Arc<Connection>) -> Result<()> {
        let io = self.pager.load().io.clone();
        let mut state = ReparseSchemaState::default();
        io.block(|| self.reparse_schema_nonblock(&mut state))
    }

    /// VACUUM-only reparse that grafts a caller-supplied sequence-
    /// descriptor map onto the freshly parsed schema rather than re-
    /// reading the backing tables from disk. VACUUM preserves every
    /// sequence's definition (start/inc/min/max/cycle) — only physical
    /// page locations change — so the source connection's pre-VACUUM
    /// sequences map is still valid for the post-VACUUM image.
    ///
    /// Blocking shim: VACUUM runs through the VDBE stepping layer (which
    /// does not thread IO out), so it drives the non-blocking reparse to
    /// completion here, seeding the `PopulateSequences` phase with the
    /// preserved map so it grafts rather than re-reading each backing table.
    pub(crate) fn reparse_schema_with_cookie_keeping_sequences(
        self: &Arc<Connection>,
        cookie: u32,
        sequences: rustc_hash::FxHashMap<String, Arc<crate::schema::Sequence>>,
    ) -> Result<()> {
        let io = self.pager.load().io.clone();
        let mut state = ReparseSchemaState::default();
        // `init_reparse_building` consumes the preserved map exactly once, on
        // the first (Start) invocation; `io.block` re-invokes the closure on
        // every IO completion, so `take()` yields `Some` only that first time.
        let mut preserved = Some(sequences);
        io.block(|| {
            if matches!(state, ReparseSchemaState::Start) {
                state = ReparseSchemaState::Building(Box::new(
                    self.init_reparse_building(cookie, preserved.take())?,
                ));
            }
            self.drive_reparse_building(&mut state)
        })
    }

    /// Non-blocking schema reparse. Reads the current schema cookie, then drives
    /// the schema rebuild via the shared [`ReparseSchemaState`].
    pub(crate) fn reparse_schema_nonblock(
        self: &Arc<Connection>,
        state: &mut ReparseSchemaState,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        if matches!(state, ReparseSchemaState::Start) {
            // read cookie before consuming statement program - otherwise we can
            // end up reading cookie with closed transaction state
            let cookie = crate::return_if_io!(self.read_current_schema_cookie_nonblock());
            // Amphora (lane g7s2-19, `AC-NS.2.1`): on the versioned storage a schema change's
            // cookie can be read a moment before its rows are published; the rows are read only
            // once every commit the cookie's read may have seen is (`Switch::await_published`),
            // else the older rows would be kept under the newer cookie, and shared.
            if let Some(switch) = self.versioned.as_ref() {
                switch.await_published();
            }
            *state =
                ReparseSchemaState::Building(Box::new(self.init_reparse_building(cookie, None)?));
        }
        self.drive_reparse_building(state)
    }

    /// Synchronous setup shared by the reparse entry points: install the cookie,
    /// build a fresh schema, capture table-valued functions, install the empty
    /// schema (the reprepare hack), and prepare the sqlite_schema scan.
    /// `preserved_sequences` is `Some` only for VACUUM, which grafts the map in
    /// the `PopulateSequences` phase instead of re-reading the backing tables.
    fn init_reparse_building(
        self: &Arc<Connection>,
        cookie: u32,
        preserved_sequences: Option<rustc_hash::FxHashMap<String, Arc<crate::schema::Sequence>>>,
    ) -> Result<ReparseSchemaInner> {
        let guard = self.schema_reparse_guard();
        self.pager.load().set_schema_cookie(Some(cookie));
        // create fresh schema as some objects can be deleted
        let mut fresh = Schema::with_options(
            self.experimental_custom_types_enabled(),
            self.db.dialect().as_ref(),
        )?;
        fresh.generated_columns_enabled = self.db.experimental_generated_columns_enabled();
        fresh.schema_version = cookie;

        fresh.copy_table_valued_functions(&self.schema.read());

        // TODO: this is hack to avoid a cyclical problem with schema reprepare
        // The problem here is that we prepare a statement here, but when the statement tries
        // to execute it, it first checks the schema cookie to see if it needs to reprepare the statement.
        // But in this occasion it will always reprepare, and we get an error. So we trick the statement by swapping our schema
        // with a new clean schema that has the same header cookie.
        self.with_schema_mut(|schema| {
            *schema = fresh.try_clone()?;
            Ok::<_, crate::alloc::TryReserveError>(())
        })??;

        // The engine's own query, SQLite's SQL: parsed by SQLite's parser, never the database's
        // dialect, which may not read it (G7 step 2: the versioned storage reads its schema
        // this way at open, where the pager reads page 1 without SQL).
        let stmt = self.prepare_with_parser(
            "SELECT * FROM sqlite_schema",
            StatementOrigin::Root,
            crate::dialect::sqlite::parse,
        )?;

        // MVCC bootstrap connection gets the "baseline" from the DB file and ignores anything in MV store
        let mv_tx = if self.is_mvcc_bootstrap_connection() {
            None
        } else {
            self.get_mv_tx()
        };
        Ok(ReparseSchemaInner {
            _guard: guard,
            fresh,
            preserved_sequences,
            phase: ReparsePhase::ParseSchema {
                parse: Box::new(crate::util::ParseSchemaRowsState::new(stmt, mv_tx)),
            },
        })
    }

    /// Drive the schema-rebuild phases held in `state` (must be `Building`).
    /// Yields IO; on completion installs the finished schema and resets `state`.
    fn drive_reparse_building(
        self: &Arc<Connection>,
        state: &mut ReparseSchemaState,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        loop {
            let ReparseSchemaState::Building(inner) = state else {
                unreachable!("drive_reparse_building requires Building state");
            };
            match &mut inner.phase {
                ReparsePhase::ParseSchema { parse } => {
                    // Resolver so attached-db qualifiers in temp triggers can be
                    // mapped to their actual index on this connection.
                    let attached_resolver = |name: &str| -> Option<usize> {
                        self.attached_databases
                            .read()
                            .get_database_by_name(&crate::util::normalize_ident(name))
                            .map(|(idx, _)| idx)
                    };
                    crate::return_if_io!(crate::util::parse_schema_rows(
                        parse,
                        &mut inner.fresh,
                        &self.syms.read(),
                        &attached_resolver,
                        self.db.dialect().as_ref(),
                    ));

                    // Next: recover sequence descriptors (or graft the VACUUM map).
                    inner.phase = ReparsePhase::PopulateSequences {
                        pending: None,
                        idx: 0,
                        stmt: None,
                        meta: None,
                        seq: None,
                        watermark_stmt: None,
                        watermark_row: None,
                    };
                }
                ReparsePhase::PopulateSequences {
                    pending,
                    idx,
                    stmt,
                    meta,
                    seq,
                    watermark_stmt,
                    watermark_row,
                } => {
                    // Lazy init: graft the VACUUM-preserved descriptor map, or
                    // compute the worklist of backing tables to read from disk.
                    // When there is real work, install `fresh` first so the
                    // descriptor SELECTs can resolve the backing tables.
                    if pending.is_none() {
                        if let Some(sequences) = inner.preserved_sequences.take() {
                            inner.fresh.sequences = sequences;
                            *pending = Some(crate::alloc::vec![]);
                        } else {
                            let work = inner.fresh.sequence_backing_table_names();
                            if !work.is_empty() {
                                self.with_schema_mut(|schema| {
                                    *schema = inner.fresh.try_clone()?;
                                    Ok::<_, crate::alloc::TryReserveError>(())
                                })??;
                            }
                            *pending = Some(work);
                        }
                    }

                    // Read each remaining backing table's descriptor row. The
                    // backing table is internal; a missing/unreadable descriptor
                    // row is on-disk corruption (not "sequence missing"), so any
                    // failure surfaces as `Corrupt` and fails the open rather than
                    // silently dropping the sequence.
                    loop {
                        let entry = {
                            let work = pending.as_ref().expect("pending initialized above");
                            if *idx >= work.len() {
                                break;
                            }
                            work[*idx].clone()
                        };
                        let (backing_table_name, seq_name) = entry;
                        let normalized = crate::util::normalize_ident(&seq_name);
                        if inner.fresh.sequences.contains_key(&normalized) {
                            *idx = idx.saturating_add(1);
                            *stmt = None;
                            *meta = None;
                            *seq = None;
                            *watermark_stmt = None;
                            *watermark_row = None;
                            continue;
                        }
                        if seq.is_none() {
                            crate::return_if_io!(self.read_seq_descriptor_row_nonblock(
                                &backing_table_name,
                                &seq_name,
                                stmt,
                                meta,
                            ));
                            *seq = Some(Self::sequence_from_descriptor_meta(
                                &seq_name,
                                &backing_table_name,
                                *meta,
                            )?);
                            *stmt = None;
                            *meta = None;
                        }
                        let sequence = seq.as_ref().expect("sequence set above");
                        crate::return_if_io!(self.read_sequence_watermark_row_nonblock(
                            &backing_table_name,
                            sequence,
                            watermark_stmt,
                            watermark_row,
                        ));
                        let watermark = Self::sequence_watermark_from_row(
                            &backing_table_name,
                            sequence,
                            *watermark_row,
                        )?;
                        if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                            mv_store.set_sequence_watermark(&normalized, watermark);
                        }
                        let sequence = seq.take().expect("sequence set above");
                        inner.fresh.sequences.insert(normalized, Arc::new(sequence));
                        *idx = idx.saturating_add(1);
                        *stmt = None;
                        *meta = None;
                        *watermark_stmt = None;
                        *watermark_row = None;
                    }

                    // Decide whether to load custom types next.
                    if self.experimental_custom_types_enabled()
                        && inner
                            .fresh
                            .tables
                            .contains_key(crate::schema::TURSO_TYPES_TABLE_NAME)
                    {
                        // Temporarily install the schema so we can query against it.
                        self.with_schema_mut(|schema| {
                            *schema = inner.fresh.try_clone()?;
                            Ok::<_, crate::alloc::TryReserveError>(())
                        })??;
                        let stmt = self.prepare_internal(format!(
                            "SELECT name, sql FROM {}",
                            crate::schema::TURSO_TYPES_TABLE_NAME
                        ))?;
                        inner.phase = ReparsePhase::LoadTypes {
                            stmt: Box::new(stmt),
                            type_rows: Vec::new(),
                        };
                    } else {
                        inner.phase = self.index_states_phase(&inner.fresh)?;
                    }
                }
                ReparsePhase::LoadTypes { stmt, type_rows } => {
                    crate::return_if_io!(stmt.run_with_row_callback_nonblock(|row| {
                        type_rows.push(row.get::<&str>(1)?.to_string());
                        Ok(())
                    }));
                    let type_rows = std::mem::take(type_rows);
                    inner.fresh.load_type_definitions(&type_rows)?;
                    inner.phase = self.index_states_phase(&inner.fresh)?;
                }
                ReparsePhase::LoadIndexStates { stmt, states } => {
                    crate::return_if_io!(
                        stmt.run_with_row_callback_nonblock(|row| index_state_row(row, states))
                    );
                    let states = std::mem::take(states);
                    inner.fresh.set_index_states(states)?;
                    inner.phase = self.constraint_states_phase(&inner.fresh)?;
                }
                ReparsePhase::LoadConstraintStates { stmt, columns } => {
                    crate::return_if_io!(stmt
                        .run_with_row_callback_nonblock(|row| constraint_state_row(row, columns)));
                    let columns = std::mem::take(columns);
                    inner.fresh.set_constraint_states(&columns)?;
                    inner.phase = self.dropped_columns_phase(&inner.fresh)?;
                }
                ReparsePhase::LoadDroppedColumns { stmt, columns } => {
                    crate::return_if_io!(stmt
                        .run_with_row_callback_nonblock(|row| constraint_state_row(row, columns)));
                    let columns = std::mem::take(columns);
                    inner.fresh.set_dropped_columns(&columns)?;
                    inner.phase = self.refresh_stats_phase(&inner.fresh)?;
                }
                ReparsePhase::RefreshStats { stats } => {
                    // Best-effort load stats if sqlite_stat1 is present.
                    crate::return_if_io!(crate::stats::refresh_analyze_stats_nonblock(self, stats));
                    let loaded_stats = self.schema.read().analyze_stats.clone();

                    // Finalize: install the rebuilt schema with refreshed ANALYZE stats. Take
                    // ownership so the guard drops and `state` is reusable.
                    let ReparseSchemaState::Building(inner) = std::mem::take(state) else {
                        return Err(LimboError::InternalError(
                            "reparse_schema finalized from non-Building state".into(),
                        )
                        .into());
                    };
                    let mut fresh = inner.fresh;
                    fresh.analyze_stats = loaded_stats;
                    tracing::debug!(
                        "reparse_schema: schema_version={}, tables={:?}",
                        fresh.schema_version,
                        fresh.tables.keys()
                    );
                    self.with_schema_mut(|schema| {
                        *schema = fresh;
                    })?;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Amphora: the online schema change states [`crate::schema::INDEX_STATES_TABLE`] holds, for
    /// the open path, whose schema `make_from_btree` builds without them (CP-T1.12): a database
    /// reopened mid-change must see its index in the state the change left it, as a reparse does.
    /// The connection's schema must already hold the table definitions. Empty without the table.
    pub(crate) fn query_index_states(
        self: &Arc<Connection>,
    ) -> Result<crate::alloc::HashMap<String, crate::schema::IndexState>> {
        let mut states = crate::alloc::HashMap::default();
        if !self
            .schema
            .read()
            .tables
            .contains_key(crate::schema::INDEX_STATES_TABLE)
        {
            return Ok(states);
        }
        let mut stmt = self.prepare_internal(format!(
            "SELECT name, state FROM {}",
            crate::schema::INDEX_STATES_TABLE
        ))?;
        stmt.run_with_row_callback(|row| index_state_row(row, &mut states))?;
        Ok(states)
    }

    /// Amphora: the phase after the schema's rows, sequences and types: read the online schema
    /// change states if their table exists (CP-T1.12), else go on to the statistics. The
    /// statement runs against `fresh`, installed for it as the types' statement is.
    fn index_states_phase(self: &Arc<Connection>, fresh: &Schema) -> Result<ReparsePhase> {
        if !fresh.tables.contains_key(crate::schema::INDEX_STATES_TABLE) {
            return self.constraint_states_phase(fresh);
        }
        self.with_schema_mut(|schema| {
            *schema = fresh.try_clone()?;
            Ok::<_, crate::alloc::TryReserveError>(())
        })??;
        let stmt = self.prepare_internal(format!(
            "SELECT name, state FROM {}",
            crate::schema::INDEX_STATES_TABLE
        ))?;
        Ok(ReparsePhase::LoadIndexStates {
            stmt: Box::new(stmt),
            states: Default::default(),
        })
    }

    /// Amphora: the phase after the index states: read the columns whose constraints an online
    /// schema change is validating if their table exists (CP-T1.12), else go on to the
    /// statistics. The statement runs against `fresh`, installed for it as the types' is.
    fn constraint_states_phase(self: &Arc<Connection>, fresh: &Schema) -> Result<ReparsePhase> {
        if !fresh
            .tables
            .contains_key(crate::schema::CONSTRAINT_STATES_TABLE)
        {
            return self.dropped_columns_phase(fresh);
        }
        self.with_schema_mut(|schema| {
            *schema = fresh.try_clone()?;
            Ok::<_, crate::alloc::TryReserveError>(())
        })??;
        let stmt = self.prepare_internal(format!(
            "SELECT tbl, col FROM {}",
            crate::schema::CONSTRAINT_STATES_TABLE
        ))?;
        Ok(ReparsePhase::LoadConstraintStates {
            stmt: Box::new(stmt),
            columns: Vec::new(),
        })
    }

    /// Amphora: the phase after the constraint states: read the columns an online DROP COLUMN
    /// dropped if their table exists (CP-T1.12), else go on to the statistics. The statement runs
    /// against `fresh`, installed for it as the types' is.
    fn dropped_columns_phase(self: &Arc<Connection>, fresh: &Schema) -> Result<ReparsePhase> {
        if !fresh
            .tables
            .contains_key(crate::schema::DROPPED_COLUMNS_TABLE)
        {
            return self.refresh_stats_phase(fresh);
        }
        self.with_schema_mut(|schema| {
            *schema = fresh.try_clone()?;
            Ok::<_, crate::alloc::TryReserveError>(())
        })??;
        let stmt = self.prepare_internal(format!(
            "SELECT tbl, col FROM {}",
            crate::schema::DROPPED_COLUMNS_TABLE
        ))?;
        Ok(ReparsePhase::LoadDroppedColumns {
            stmt: Box::new(stmt),
            columns: Vec::new(),
        })
    }

    fn refresh_stats_phase(&self, fresh: &Schema) -> Result<ReparsePhase> {
        if fresh.tables.contains_key(crate::stats::STATS_TABLE) {
            self.with_schema_mut(|schema| {
                *schema = fresh.try_clone()?;
                Ok::<_, crate::alloc::TryReserveError>(())
            })??;
        }
        Ok(ReparsePhase::RefreshStats {
            stats: Default::default(),
        })
    }

    /// Amphora: the columns [`crate::schema::DROPPED_COLUMNS_TABLE`] names, for the open path, as
    /// [`Self::query_constraint_states`] reads its own (CP-T1.12): a database reopened after an
    /// online DROP COLUMN must keep the column hidden. Empty without the table.
    pub(crate) fn query_dropped_columns(self: &Arc<Connection>) -> Result<Vec<(String, String)>> {
        let mut columns = Vec::new();
        if !self
            .schema
            .read()
            .tables
            .contains_key(crate::schema::DROPPED_COLUMNS_TABLE)
        {
            return Ok(columns);
        }
        let mut stmt = self.prepare_internal(format!(
            "SELECT tbl, col FROM {}",
            crate::schema::DROPPED_COLUMNS_TABLE
        ))?;
        stmt.run_with_row_callback(|row| constraint_state_row(row, &mut columns))?;
        Ok(columns)
    }

    /// Amphora: the columns [`crate::schema::CONSTRAINT_STATES_TABLE`] names, for the open path,
    /// as [`Self::query_index_states`] reads the index states (CP-T1.12): a database reopened
    /// mid-change must not let the planner rely on a NOT NULL not yet validated. Empty without the
    /// table.
    pub(crate) fn query_constraint_states(self: &Arc<Connection>) -> Result<Vec<(String, String)>> {
        let mut columns = Vec::new();
        if !self
            .schema
            .read()
            .tables
            .contains_key(crate::schema::CONSTRAINT_STATES_TABLE)
        {
            return Ok(columns);
        }
        let mut stmt = self.prepare_internal(format!(
            "SELECT tbl, col FROM {}",
            crate::schema::CONSTRAINT_STATES_TABLE
        ))?;
        stmt.run_with_row_callback(|row| constraint_state_row(row, &mut columns))?;
        Ok(columns)
    }

    /// Amphora: marks the statements this connection prepares from now on as an online schema
    /// change's own, or not (CP-T1.12). Only the change's own `ALTER COLUMN` redefines a column it
    /// holds (`__amphora_constraint_states`): a person's is refused, as it would leave the change's
    /// mark on a definition the change never made.
    pub fn set_online_change_own(&self, own: bool) {
        self.online_change_own.store(own, Ordering::SeqCst);
    }

    pub(crate) fn online_change_own(&self) -> bool {
        self.online_change_own.load(Ordering::SeqCst)
    }

    pub(crate) fn read_current_schema_cookie(&self) -> Result<u32> {
        if let Some(switch) = self.versioned.as_ref() {
            return Ok(switch.effective_schema_cookie());
        }
        if let Some(mv_store) = self.mv_store().as_ref() {
            let tx_id = self.get_mv_tx_id();
            // Amphora (G7 step 2, `AC-NS.2.1`): before the store's bootstrap publishes the
            // header, page 1 holds it (`MvStore::header_published`).
            if tx_id.is_some() || mv_store.header_published() {
                return mv_store.with_header(|header| header.schema_cookie.get(), tx_id.as_ref());
            }
        }
        let pager = self.pager.load();
        pager
            .io
            .block(|| pager.with_header(|header| header.schema_cookie))
            .map(|cookie| cookie.get())
    }

    /// Non-blocking variant of [`Self::read_current_schema_cookie`]. The MVCC
    /// path reads an in-memory header (never yields); the pager path may yield
    /// while reading page 1. Idempotent across re-entry.
    pub(crate) fn read_current_schema_cookie_nonblock(&self) -> crate::types::IOResultOr<u32> {
        use crate::types::IOResult;
        if let Some(switch) = self.versioned.as_ref() {
            return Ok(IOResult::Done(switch.effective_schema_cookie()));
        }
        if let Some(mv_store) = self.mv_store().as_ref() {
            let tx_id = self.get_mv_tx_id();
            // Amphora (G7 step 2, `AC-NS.2.1`): before the store's bootstrap publishes the
            // header, page 1 holds it (`MvStore::header_published`): an open on the versioned
            // storage reads its schema first.
            if tx_id.is_some() || mv_store.header_published() {
                let cookie =
                    mv_store.with_header(|header| header.schema_cookie.get(), tx_id.as_ref())?;
                return Ok(IOResult::Done(cookie));
            }
        }
        let pager = self.pager.load();
        let cookie = crate::return_if_io!(pager.with_header(|header| header.schema_cookie));
        Ok(IOResult::Done(cookie.get()))
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn prepare_execute_batch(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if sql.as_ref().is_empty() {
            return Err(LimboError::InvalidArgument(
                "The supplied SQL string contains no statements".to_string(),
            ));
        }
        let sql = sql.as_ref();
        tracing::trace!("Preparing and executing batch: {}", sql);

        let mut remaining = sql;
        let prepare_options = PrepareOptions::default();
        while let (Some(cmd), byte_offset_end) = self.parse_sql(remaining)? {
            let input = str::from_utf8(&remaining.as_bytes()[..byte_offset_end])
                .unwrap()
                .trim();
            let (program, pager, mode) = self.compile_cmd(
                cmd,
                crate::translate::pg_bridge::PlanSource::Sql(input),
                StatementOrigin::Root,
                &prepare_options,
            )?;
            Statement::new(program, pager, mode, 0).run_ignore_rows()?;
            remaining = &remaining[byte_offset_end..];
        }
        Ok(())
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn query(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<Option<Statement>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let sql = sql.as_ref();
        tracing::trace!("Querying: {}", sql);

        let (cmd, byte_offset_end) = self.parse_sql(sql)?;
        let input = str::from_utf8(&sql.as_bytes()[..byte_offset_end])
            .unwrap()
            .trim();
        match cmd {
            Some(cmd) => self.run_cmd(cmd, input),
            None => Ok(None),
        }
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub(crate) fn run_cmd(
        self: &Arc<Connection>,
        cmd: Cmd,
        input: &str,
    ) -> Result<Option<Statement>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let prepare_options = PrepareOptions::default();
        let (program, pager, mode) = self.compile_cmd(
            cmd,
            crate::translate::pg_bridge::PlanSource::Sql(input),
            StatementOrigin::Root,
            &prepare_options,
        )?;
        let stmt = Statement::new(program, pager, mode, 0);
        Ok(Some(stmt))
    }

    pub fn query_runner<'a>(self: &'a Arc<Connection>, sql: &'a [u8]) -> QueryRunner<'a> {
        QueryRunner::new(self, sql)
    }

    /// Execute will run a query from start to finish taking ownership of I/O because it will run pending I/Os if it didn't finish.
    /// TODO: make this api async
    #[instrument(skip_all, level = Level::DEBUG)]
    #[amphora_engine_macros::trace_stack]
    pub fn execute(self: &Arc<Connection>, sql: impl AsRef<str>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let sql = sql.as_ref();
        let mut remaining = sql;
        let prepare_options = PrepareOptions::default();
        while let (Some(cmd), byte_offset_end) = self.parse_sql(remaining)? {
            let input = str::from_utf8(&remaining.as_bytes()[..byte_offset_end])
                .unwrap()
                .trim();
            let is_ddl = matches!(
                cmd,
                ast::Cmd::Stmt(
                    ast::Stmt::AlterTable { .. }
                        | ast::Stmt::CreateIndex { .. }
                        | ast::Stmt::CreateTable { .. }
                        | ast::Stmt::CreateTrigger { .. }
                        | ast::Stmt::CreateView { .. }
                        | ast::Stmt::CreateMaterializedView { .. }
                        | ast::Stmt::CreateVirtualTable(..)
                        | ast::Stmt::DropIndex { .. }
                        | ast::Stmt::DropTable { .. }
                        | ast::Stmt::DropTrigger { .. }
                        | ast::Stmt::DropView { .. }
                        | ast::Stmt::Reindex { .. }
                )
            );
            if is_ddl {
                self.validate_fully();
            }
            let compile_and_run = self
                .compile_cmd(
                    cmd,
                    crate::translate::pg_bridge::PlanSource::Sql(input),
                    StatementOrigin::Root,
                    &prepare_options,
                )
                .and_then(|(program, pager, mode)| {
                    crate::stack::trace_stack!("run");
                    Statement::new(program, pager, mode, 0).run_ignore_rows()
                });
            if is_ddl {
                self.clear_pending_validate_fully();
            }
            compile_and_run?;
            remaining = &remaining[byte_offset_end..];
        }
        Ok(())
    }

    /// Number of sorted-batch bulk-insert fast-path executions completed on this connection.
    pub fn bulk_insert_fast_path_runs(&self) -> u64 {
        crate::storage::bulk_insert::fast_path_runs(self.skipping_id())
    }

    pub(crate) fn record_bulk_insert_fast_path_run(&self) {
        crate::storage::bulk_insert::record_fast_path_run(self.skipping_id());
    }

    fn resolve_bulk_insert_target(
        &self,
        table: &str,
        col_slice: &[&str],
    ) -> Result<ResolvedBulkTarget> {
        use crate::translate::planner::ROWID_STRS;
        use crate::util::normalize_ident;

        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if self.get_query_only() {
            crate::bail_parse_error!("Cannot execute write statement in query_only mode");
        }
        self.maybe_update_schema();

        let norm_table = normalize_ident(table);
        let temp_schema: Option<Arc<Schema>> = self
            .temp
            .database
            .read()
            .as_ref()
            .map(|t| t.db.schema.lock().clone());
        let main_schema = self.schema.read().clone();

        let (database_id, target_schema, resolved_table) = if let Some(ref ts) = temp_schema {
            if let Some(tbl) = ts.get_table(&norm_table) {
                (crate::TEMP_DB_ID, Arc::clone(ts), tbl)
            } else if let Some(tbl) = main_schema.get_table(&norm_table) {
                (crate::MAIN_DB_ID, Arc::clone(&main_schema), tbl)
            } else {
                crate::bail_parse_error!("no such table: {table}");
            }
        } else if let Some(tbl) = main_schema.get_table(&norm_table) {
            (crate::MAIN_DB_ID, Arc::clone(&main_schema), tbl)
        } else {
            crate::bail_parse_error!("no such table: {table}");
        };

        if !self.is_nested_stmt()
            && !self.is_mvcc_bootstrap_connection()
            && !crate::schema::allow_user_dml(&norm_table)
        {
            crate::bail_parse_error!("table {table} may not be modified");
        }
        if target_schema.is_materialized_view(&norm_table) {
            crate::bail_parse_error!("cannot modify materialized view {table}");
        }

        let expected_width = if col_slice.is_empty() {
            resolved_table
                .columns()
                .iter()
                .filter(|c| !c.is_generated() && !c.dropped() && !c.hidden())
                .count()
        } else {
            for col_name in col_slice {
                let norm_col = normalize_ident(col_name);
                if let Some((_, col)) = resolved_table.get_column_by_name(&norm_col) {
                    col.ensure_not_generated("INSERT into", &norm_col)?;
                } else if !ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm_col)) {
                    crate::bail_parse_error!(
                        "table {} has no column named {norm_col}",
                        resolved_table.get_name()
                    );
                }
            }
            col_slice.len()
        };

        let has_rowid = resolved_table.btree().is_some_and(|bt| bt.has_rowid);
        Ok(ResolvedBulkTarget {
            database_id,
            main_schema,
            target_schema,
            temp_schema,
            resolved_table,
            expected_width,
            has_rowid,
        })
    }

    fn analyze_bulk_insert_eligibility(
        &self,
        target: &ResolvedBulkTarget,
        col_slice: &[&str],
    ) -> Result<crate::storage::bulk_insert::BulkEligibility<'_>> {
        use crate::storage::bulk_insert::{
            analyze_eligibility, BulkConflictIntent, BulkEligibility, BulkEligibilityContext,
        };

        let cdc_active = self.get_capture_data_changes_info().is_some();
        if let Some(btree_table) = target.resolved_table.btree() {
            let other_temp = if target.database_id == crate::TEMP_DB_ID {
                None
            } else {
                target.temp_schema.as_deref()
            };
            analyze_eligibility(&BulkEligibilityContext {
                table: &btree_table,
                schema: &target.target_schema,
                temp_schema: other_temp,
                database_id: target.database_id,
                connection: self,
                conflict: BulkConflictIntent::Abort,
                columns: col_slice,
                cdc_active,
                is_subprogram: false,
            })
        } else {
            Ok(BulkEligibility::Ineligible)
        }
    }

    /// Reports whether [`Connection::bulk_insert_rows`] will execute its sorted-batch fast path
    /// for `table`, `columns`, and `opts` without inspecting individual row values.
    ///
    /// Runs the exact same target resolution and [`analyze_eligibility`] checks as
    /// [`Connection::bulk_insert_rows`], and treats nullable/explicit rowid inputs on
    /// non-transactional rowid backends conservatively so callers never assume fast-path execution
    /// for a batch that could fall back mid-stream.
    pub fn can_bulk_insert_rows(
        &self,
        table: &str,
        columns: Option<&[&str]>,
        opts: crate::BulkInsertOpts,
    ) -> Result<bool> {
        use crate::storage::bulk_insert::{BatchRowidKinds, BulkEligibility};

        let col_slice: &[&str] = columns.unwrap_or(&[]);
        let target = self.resolve_bulk_insert_target(table, col_slice)?;
        let BulkEligibility::Eligible(plan) =
            self.analyze_bulk_insert_eligibility(&target, col_slice)?
        else {
            return Ok(false);
        };
        let mut rowid_kinds = BatchRowidKinds::initial_for(&plan.rowid_input);
        if plan.has_non_transactional_rowid(self) && plan.rowid_input.nullable_input_idx().is_some()
        {
            rowid_kinds.record_unknown_param();
        }
        Ok(!plan.non_transactional_rowid_requires_fallback(self, opts.fk_check_mode, rowid_kinds))
    }

    /// Inserts a typed batch of rows into `table` using the synchronous sorted-batch bulk-insert
    /// engine when the table is eligible, or fails closed atomically to prepared-statement
    /// execution inside a transaction/savepoint when ineligible (e.g., triggers, `WITHOUT ROWID`,
    /// `AUTOINCREMENT`, `GENERATED`, `STRICT`, partial/expression indexes, self-referencing FKs).
    ///
    /// The fast path's program is compiled once and kept for the connection's next batch into the
    /// same table and columns; any change to what it was compiled from compiles it again
    /// ([`Connection::bulk_insert_program_builds`]).
    #[instrument(skip_all, level = Level::DEBUG)]
    #[amphora_engine_macros::trace_stack]
    pub fn bulk_insert_rows<R: AsRef<[Value]>>(
        self: &Arc<Connection>,
        table: &str,
        columns: Option<&[&str]>,
        rows: &[R],
        opts: crate::BulkInsertOpts,
    ) -> Result<crate::BulkInsertOutcome> {
        self.bulk_insert_batch(table, columns, BulkBatch::Rows(rows), opts)
    }

    /// [`Connection::bulk_insert_rows`] for rows of `row_width` values laid end to end in
    /// `values`, which the fast path takes without copying.
    #[instrument(skip_all, level = Level::DEBUG)]
    #[amphora_engine_macros::trace_stack]
    pub fn bulk_insert_flat_values(
        self: &Arc<Connection>,
        table: &str,
        columns: Option<&[&str]>,
        row_width: usize,
        values: Vec<Value>,
        opts: crate::BulkInsertOpts,
    ) -> Result<crate::BulkInsertOutcome> {
        let Some(row_width) = std::num::NonZeroUsize::new(row_width) else {
            crate::bail_parse_error!("bulk insert rows must be at least one value wide");
        };
        self.bulk_insert_batch::<&[Value]>(
            table,
            columns,
            BulkBatch::Flat { row_width, values },
            opts,
        )
    }

    /// Number of bulk-insert fast-path programs this connection has compiled.
    pub fn bulk_insert_program_builds(&self) -> u64 {
        crate::storage::bulk_insert::program_builds(self.skipping_id())
    }

    /// Cumulative fresh trees atomically published via `FreshTreeBuilder` on main versioned storage.
    pub fn total_fresh_tree_publishes(&self) -> u64 {
        self.main_versioned().map_or(0, |s| {
            s.pinned_generation().db.v.total_fresh_tree_publishes()
        })
    }

    /// Attempts to open a streaming bottom-up [`crate::vdbe::execute::FreshCopySession`] targeting
    /// an empty versioned rowid table with no secondary indexes, FKs, or CHECK constraints (`L4`).
    /// Returns `Ok(None)` when the table is non-empty, ineligible, or non-versioned so callers
    /// fall back cleanly to wave-buffered [`Connection::bulk_insert_rows`].
    pub fn try_begin_fresh_copy(
        self: &Arc<Connection>,
        table: &str,
        columns: Option<&[&str]>,
    ) -> Result<Option<crate::storage::versioned::version::FreshCopySession>> {
        use crate::storage::bulk_insert::{
            BulkEligibility, BulkRowidInput, FreshCopyInit, FreshCopySession,
        };
        use crate::storage::versioned::switch::Reading;

        let Some(switch) = self.main_versioned() else {
            return Ok(None);
        };
        if switch.is_speculative() {
            return Ok(None);
        }
        let col_slice: &[&str] = columns.unwrap_or(&[]);
        let target = self.resolve_bulk_insert_target(table, col_slice)?;
        if target.database_id != crate::MAIN_DB_ID {
            return Ok(None);
        }
        let BulkEligibility::Eligible(plan) =
            self.analyze_bulk_insert_eligibility(&target, col_slice)?
        else {
            return Ok(None);
        };
        if !plan.indices.is_empty()
            || !plan.child_fks.is_empty()
            || !plan.checks.is_empty()
            || !matches!(plan.rowid_input, BulkRowidInput::Auto)
        {
            return Ok(None);
        }
        let root_page = plan.table.root_page;
        let Ok(tree) = u64::try_from(root_page) else {
            return Ok(None);
        };

        let gen = switch.pinned_generation();
        let db = &gen.db;
        if self.get_auto_commit() {
            return Ok(None);
        }
        // Sample `published()` before verifying the schema cookie (lane g7s2-19, `AC-NS.2.1`):
        // any catalog change committed after `published` moves `catalog.changed_at > schema_seen`,
        // and any already committed before it has already advanced `effective_schema_cookie()`.
        let published = db.v.clock.published();
        if switch.schema_gen_stale()
            || switch.effective_schema_cookie() != target.main_schema.schema_version
        {
            return Ok(None);
        }
        let schema_seen = switch.stamp_fresh_copy_schema_seen(published);
        let is_empty = match switch.reading(true)? {
            Reading::Txn(shared_txn) => {
                let guard = shared_txn.lock();
                guard
                    .as_ref()
                    .is_some_and(|txn| db.v.is_empty_for_fresh_build(txn, tree))
            }
            Reading::Own(own) => {
                let empty = db.v.is_empty_for_fresh_build_at(own.snap.start, tree);
                switch.close_reading(own)?;
                empty
            }
        };

        Ok(Some(FreshCopySession::new(
            Arc::clone(self),
            FreshCopyInit {
                table_name: plan.table.name.clone(),
                root_page,
                tree,
                columns: plan.columns,
                input_width: plan.input_width,
                initially_empty: is_empty,
                schema_seen,
                schema_gen: gen.gen_id,
            },
        )))
    }

    /// Runs `batch`. A program the run found compiled against a stale schema (it refreshed the
    /// connection's from the database's before taking the rows) is compiled once more from the
    /// refreshed schema; a batch that finds the schema changed again is refused.
    fn bulk_insert_batch<R: AsRef<[Value]>>(
        self: &Arc<Connection>,
        table: &str,
        columns: Option<&[&str]>,
        batch: BulkBatch<'_, R>,
        opts: crate::BulkInsertOpts,
    ) -> Result<crate::BulkInsertOutcome> {
        let rows = match self.bulk_insert_attempt(table, columns, batch, opts)? {
            BulkAttempt::Done(outcome) => return Ok(outcome),
            BulkAttempt::Stale(rows) => rows,
        };
        let Some(row_width) = std::num::NonZeroUsize::new(rows.row_width) else {
            return Err(LimboError::InternalError(
                "a bulk-insert program read rows of no width".into(),
            ));
        };
        let again = BulkBatch::Flat {
            row_width,
            values: rows.values,
        };
        match self.bulk_insert_attempt::<&[Value]>(table, columns, again, opts)? {
            BulkAttempt::Done(outcome) => Ok(outcome),
            BulkAttempt::Stale(_) => Err(LimboError::SchemaUpdated),
        }
    }

    fn bulk_insert_attempt<R: AsRef<[Value]>>(
        self: &Arc<Connection>,
        table: &str,
        columns: Option<&[&str]>,
        batch: BulkBatch<'_, R>,
        opts: crate::BulkInsertOpts,
    ) -> Result<BulkAttempt> {
        use crate::storage::bulk_insert::BulkEligibility;

        let col_slice: &[&str] = columns.unwrap_or(&[]);
        let program = match self.take_bulk_program(table, col_slice, opts)? {
            Some(program) => {
                if let Err(err) =
                    batch.check_width(&program.target.table_name, program.target.expected_width)
                {
                    self.keep_bulk_program(program);
                    return Err(err);
                }
                program
            }
            None => {
                let target = self.resolve_bulk_insert_target(table, col_slice)?;
                batch.check_width(target.resolved_table.get_name(), target.expected_width)?;
                if batch.is_empty() {
                    return Ok(BulkAttempt::Done(self.empty_bulk_insert()));
                }
                let compilable = match self.analyze_bulk_insert_eligibility(&target, col_slice)? {
                    BulkEligibility::Eligible(plan) => {
                        let rowid_rule = plan.abort_rowid_rule(opts.fk_check_mode);
                        (!rowid_rule.always_requires_fallback(self)).then_some((plan, rowid_rule))
                    }
                    BulkEligibility::Ineligible => None,
                };
                let Some((plan, rowid_rule)) = compilable else {
                    let fallback = BulkFallbackTarget {
                        database_id: target.database_id,
                        table_name: target.resolved_table.get_name(),
                        columns: col_slice,
                        expected_width: target.expected_width,
                        has_rowid: target.has_rowid,
                        is_btree_table: target.resolved_table.btree().is_some(),
                    };
                    return self
                        .bulk_insert_batch_fallback(&fallback, &batch, opts.fk_check_mode)
                        .map(BulkAttempt::Done);
                };
                self.compile_bulk_program(&target, table, col_slice, *plan, rowid_rule, opts)?
            }
        };
        if batch.is_empty() {
            self.keep_bulk_program(program);
            return Ok(BulkAttempt::Done(self.empty_bulk_insert()));
        }
        if program
            .rowid_rule
            .requires_fallback(self, |idx, kinds| batch.record_rowid_kinds(idx, kinds))
        {
            let fallback = BulkFallbackTarget {
                database_id: program.target.database_id,
                table_name: &program.target.table_name,
                columns: col_slice,
                expected_width: program.target.expected_width,
                has_rowid: program.target.has_rowid,
                is_btree_table: true,
            };
            let outcome = self.bulk_insert_batch_fallback(&fallback, &batch, opts.fk_check_mode);
            self.keep_bulk_program(program);
            return outcome.map(BulkAttempt::Done);
        }
        self.run_bulk_program(program, batch)
    }

    fn empty_bulk_insert(&self) -> crate::BulkInsertOutcome {
        self.set_changes(0);
        crate::BulkInsertOutcome {
            rows_inserted: 0,
            last_insert_rowid: None,
            used_fast_path: false,
        }
    }

    /// Whether a bulk insert into `table` (`col_slice`) under `opts` may run the program compiled
    /// for `key`.
    fn bulk_program_matches(
        &self,
        key: &crate::storage::bulk_insert::BulkProgramKey,
        table: &str,
        col_slice: &[&str],
        opts: crate::BulkInsertOpts,
    ) -> bool {
        key.table == table
            && key
                .columns
                .iter()
                .map(String::as_str)
                .eq(col_slice.iter().copied())
            && key.fk_check_mode == opts.fk_check_mode
            && self.bulk_program_is_current(key)
    }

    /// Whether the connection's schemas, pager and compile-time settings are the ones the program
    /// of `key` was compiled against.
    fn bulk_program_is_current(&self, key: &crate::storage::bulk_insert::BulkProgramKey) -> bool {
        let temp_schema = self
            .temp
            .database
            .read()
            .as_ref()
            .map(|t| Arc::as_ptr(&*t.db.schema.lock()));
        key.prepare_generation == self.prepare_context_generation()
            && key.skipping_installs == self.db.skipping.installs()
            && key.privileged == (self.is_nested_stmt() || self.is_mvcc_bootstrap_connection())
            && std::ptr::eq(key.main_schema.as_ptr(), Arc::as_ptr(&*self.schema.read()))
            && key.temp_schema.as_ref().map(crate::sync::Weak::as_ptr) == temp_schema
            && std::ptr::eq(
                key.pager.as_ptr(),
                std::sync::Arc::as_ptr(&*self.pager.load()),
            )
    }

    /// Takes the connection's kept bulk-insert program when it was compiled for this insert
    /// as the connection stands now.
    fn take_bulk_program(
        &self,
        table: &str,
        col_slice: &[&str],
        opts: crate::BulkInsertOpts,
    ) -> Result<Option<crate::storage::bulk_insert::CachedBulkProgram>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if self.get_query_only() {
            crate::bail_parse_error!("Cannot execute write statement in query_only mode");
        }
        self.maybe_update_schema();
        Ok(crate::storage::bulk_insert::take_program(
            self.skipping_id(),
            |key| self.bulk_program_matches(key, table, col_slice, opts),
        ))
    }

    fn keep_bulk_program(&self, program: crate::storage::bulk_insert::CachedBulkProgram) {
        crate::storage::bulk_insert::keep_program(self.skipping_id(), program);
    }

    /// Compiles the fast-path program for `plan` with its rows read from a slot each run fills.
    fn compile_bulk_program(
        self: &Arc<Connection>,
        target: &ResolvedBulkTarget,
        table: &str,
        col_slice: &[&str],
        plan: crate::storage::bulk_insert::BulkInsertPlan<'_>,
        rowid_rule: crate::storage::bulk_insert::AbortRowidRule,
        opts: crate::BulkInsertOpts,
    ) -> Result<crate::storage::bulk_insert::CachedBulkProgram> {
        use crate::storage::bulk_insert::{
            emit_bulk_insert_program_body, BulkBatchSource, BulkProgramKey, CachedBulkProgram,
            CachedBulkTarget,
        };
        use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts};

        let cached_target = CachedBulkTarget {
            database_id: target.database_id,
            table_name: target.resolved_table.get_name().to_string(),
            expected_width: target.expected_width,
            input_width: plan.input_width,
            has_rowid: target.has_rowid,
        };
        let key = BulkProgramKey {
            table: table.to_string(),
            columns: col_slice.iter().map(|c| (*c).to_string()).collect(),
            fk_check_mode: opts.fk_check_mode,
            main_schema: Arc::downgrade(&target.main_schema),
            temp_schema: target.temp_schema.as_ref().map(Arc::downgrade),
            pager: std::sync::Arc::downgrade(&*self.pager.load()),
            prepare_generation: self.prepare_context_generation(),
            skipping_installs: self.db.skipping.installs(),
            privileged: self.is_nested_stmt() || self.is_mvcc_bootstrap_connection(),
        };
        let rows = Arc::new(crate::sync::Mutex::new(None));

        let num_cursors = 1usize
            .checked_add(plan.indices.len())
            .and_then(|n| n.checked_add(plan.child_fks.len()))
            .ok_or(LimboError::OutOfMemory)?;
        let mut program = ProgramBuilder::new(
            QueryMode::Normal,
            None,
            ProgramBuilderOpts::new(num_cursors, 0, 0),
        );
        if target.database_id == crate::MAIN_DB_ID {
            program.write_target = Some(crate::row_changes::WriteTarget {
                counter: self.db.row_changes.counter(&plan.table.name),
                changes: self.db.row_changes.clone(),
                sign: 1,
            });
        }
        program.prologue();
        program.begin_write_on_database(target.database_id, target.target_schema.schema_version)?;
        emit_bulk_insert_program_body(
            &mut program,
            plan,
            BulkBatchSource::Direct(Arc::clone(&rows)),
            opts.fk_check_mode,
        )?;
        program.epilogue(&target.main_schema);
        let built = program.build(Arc::clone(self), true, "")?;
        crate::storage::bulk_insert::record_program_build(self.skipping_id());
        Ok(CachedBulkProgram {
            key,
            program: Arc::clone(built.prepared()),
            rows,
            target: cached_target,
            rowid_rule,
        })
    }

    /// Runs `program` on `batch`. The slot holds no row of the batch once the run ends, whether it
    /// succeeded or failed. The program is kept for the connection's next batch only while the
    /// connection still matches what it was compiled against; a run that failed before taking its
    /// rows on a program the connection no longer matches hands them back as `Stale`.
    fn run_bulk_program<R: AsRef<[Value]>>(
        self: &Arc<Connection>,
        program: crate::storage::bulk_insert::CachedBulkProgram,
        batch: BulkBatch<'_, R>,
    ) -> Result<BulkAttempt> {
        use crate::storage::bulk_insert::{BulkInsertOutcome, DirectRows};

        let rows_inserted = u64::try_from(batch.row_count())
            .map_err(|_| LimboError::InternalError("bulk insert row count exceeds u64".into()))?;
        let row_width = program.target.input_width;
        let values = match batch.into_flat(row_width) {
            Ok(values) => values,
            Err(err) => {
                self.keep_bulk_program(program);
                return Err(err);
            }
        };
        *program.rows.lock() = Some(DirectRows { row_width, values });
        let bound = Program::from_prepared(Arc::clone(&program.program), Arc::clone(self));
        let run = Statement::new(bound, self.pager.load().clone(), QueryMode::Normal, 0)
            .run_ignore_rows();
        let untaken = program.rows.lock().take();
        if !self.bulk_program_is_current(&program.key) {
            drop(program);
            if let (Err(_), Some(rows)) = (&run, untaken) {
                return Ok(BulkAttempt::Stale(rows));
            }
        } else {
            drop(untaken);
            self.keep_bulk_program(program);
        }
        run?;
        Ok(BulkAttempt::Done(BulkInsertOutcome {
            rows_inserted,
            last_insert_rowid: Some(self.last_insert_rowid()),
            used_fast_path: true,
        }))
    }

    fn bulk_insert_batch_fallback<R: AsRef<[Value]>>(
        self: &Arc<Connection>,
        target: &BulkFallbackTarget<'_>,
        batch: &BulkBatch<'_, R>,
        fk_check_mode: crate::FkCheckMode,
    ) -> Result<crate::BulkInsertOutcome> {
        match batch {
            BulkBatch::Rows(rows) => self.bulk_insert_rows_fallback(target, rows, fk_check_mode),
            BulkBatch::Flat { row_width, values } => {
                let mut rows: Vec<&[Value]> = Vec::new();
                rows.try_reserve_exact(batch.row_count())
                    .map_err(|_| LimboError::OutOfMemory)?;
                rows.extend(values.chunks_exact(row_width.get()));
                self.bulk_insert_rows_fallback(target, &rows, fk_check_mode)
            }
        }
    }

    fn bulk_insert_rows_fallback<R: AsRef<[Value]>>(
        self: &Arc<Connection>,
        target: &BulkFallbackTarget<'_>,
        rows: &[R],
        fk_check_mode: crate::FkCheckMode,
    ) -> Result<crate::BulkInsertOutcome> {
        use crate::storage::bulk_insert::{BulkInsertOutcome, FkCheckMode};
        use std::fmt::Write as _;

        // Parser's numbered bind-variable upper bound (`crates/engine-parser/src/parser.rs:255`,
        // `create_variable`: `?1..=?250000`).
        const PARSER_MAX_VARIABLE_NUMBER: usize = 250_000;

        fn quote_ident(name: &str) -> String {
            let mut out = String::new();
            out.push('"');
            for ch in name.chars() {
                if ch == '"' {
                    out.push('"');
                }
                out.push(ch);
            }
            out.push('"');
            out
        }

        let db_prefix = if target.database_id == crate::TEMP_DB_ID {
            "\"temp\"."
        } else {
            "\"main\"."
        };
        let mut header = String::new();
        header.push_str("INSERT INTO ");
        header.push_str(db_prefix);
        header.push_str(&quote_ident(target.table_name));
        if !target.columns.is_empty() {
            header.push('(');
            for (i, col) in target.columns.iter().enumerate() {
                if i > 0 {
                    header.push_str(", ");
                }
                header.push_str(&quote_ident(col));
            }
            header.push(')');
        }
        header.push_str(" VALUES ");

        let scope = BulkFallbackTxnScope::begin(self)?;

        let run_res: Result<i64> = match fk_check_mode {
            FkCheckMode::PostBatch => (|| {
                // Multi-row parameterized statements preserve statement-end immediate FK checks
                // (e.g. self-referencing FKs) when the batch fits under the parser's variable cap;
                // larger batches chunk under `PARSER_MAX_VARIABLE_NUMBER` inside the same `scope`
                // so atomicity holds across all chunks.
                let max_rows_per_chunk = PARSER_MAX_VARIABLE_NUMBER
                    .checked_div(target.expected_width.max(1))
                    .unwrap_or(1)
                    .max(1);
                let mut total_inserted: i64 = 0;
                let mut cached: Option<(usize, Statement)> = None;
                for chunk in rows.chunks(max_rows_per_chunk) {
                    let stmt = if matches!(cached.as_ref(), Some((len, _)) if *len == chunk.len()) {
                        let Some((_, stmt)) = cached.as_mut() else {
                            return Err(LimboError::InternalError(
                                "cached fallback statement missing".into(),
                            ));
                        };
                        stmt.reset()?;
                        stmt
                    } else {
                        // Release any prior compiled chunk statement before building the next SQL.
                        drop(cached.take());
                        let mut sql = header.clone();
                        let mut param_num: usize = 1;
                        for (row_idx, _) in chunk.iter().enumerate() {
                            if row_idx > 0 {
                                sql.push_str(", ");
                            }
                            sql.push('(');
                            for col_idx in 0..target.expected_width {
                                if col_idx > 0 {
                                    sql.push_str(", ");
                                }
                                let _ = write!(sql, "?{param_num}");
                                param_num =
                                    param_num.checked_add(1).ok_or(LimboError::OutOfMemory)?;
                            }
                            sql.push(')');
                        }
                        let mut stmt = self.prepare(&sql)?;
                        stmt.subprogram_state().contain_rollback_to_savepoint = true;
                        cached = Some((chunk.len(), stmt));
                        let Some((_, stmt)) = cached.as_mut() else {
                            return Err(LimboError::InternalError(
                                "prepared fallback statement missing".into(),
                            ));
                        };
                        stmt
                    };
                    let mut bind_idx: usize = 1;
                    for row in chunk {
                        for val in row.as_ref() {
                            let nz = std::num::NonZero::new(bind_idx).ok_or_else(|| {
                                LimboError::InternalError("zero parameter index".into())
                            })?;
                            stmt.bind_at(nz, val.clone())?;
                            bind_idx = bind_idx.checked_add(1).ok_or(LimboError::OutOfMemory)?;
                        }
                    }
                    stmt.run_ignore_rows()?;
                    total_inserted = total_inserted
                        .checked_add(self.changes().max(0))
                        .ok_or_else(|| {
                            LimboError::InternalError("bulk insert change count overflow".into())
                        })?;
                }
                Ok(total_inserted)
            })(),
            FkCheckMode::PerRow => (|| {
                // Per-row boundary execution inside the API-owned transaction or savepoint.
                let mut sql = header;
                sql.push('(');
                for col_idx in 0..target.expected_width {
                    if col_idx > 0 {
                        sql.push_str(", ");
                    }
                    let param = col_idx.checked_add(1).ok_or(LimboError::OutOfMemory)?;
                    let _ = write!(sql, "?{param}");
                }
                sql.push(')');

                let mut stmt = self.prepare(&sql)?;
                stmt.subprogram_state().contain_rollback_to_savepoint = true;
                let mut total_inserted: i64 = 0;
                for row in rows {
                    stmt.reset()?;
                    for (col_idx, val) in row.as_ref().iter().enumerate() {
                        let param = col_idx
                            .checked_add(1)
                            .and_then(std::num::NonZero::new)
                            .ok_or(LimboError::OutOfMemory)?;
                        stmt.bind_at(param, val.clone())?;
                    }
                    stmt.run_ignore_rows()?;
                    total_inserted = total_inserted
                        .checked_add(self.changes().max(0))
                        .ok_or_else(|| {
                            LimboError::InternalError("bulk insert change count overflow".into())
                        })?;
                }
                Ok(total_inserted)
            })(),
        };

        match run_res {
            Ok(total_inserted) => {
                scope.commit(self)?;
                if target.database_id == crate::MAIN_DB_ID && target.is_btree_table {
                    crate::row_changes::WriteTarget {
                        counter: self.db.row_changes.counter(target.table_name),
                        changes: self.db.row_changes.clone(),
                        sign: 1,
                    }
                    .fold(total_inserted);
                }
                self.set_changes(total_inserted);
                let inserted_u64 = u64::try_from(total_inserted.max(0)).unwrap_or(0);
                let last_rowid = if target.has_rowid && inserted_u64 > 0 {
                    Some(self.last_insert_rowid())
                } else {
                    None
                };
                Ok(BulkInsertOutcome {
                    rows_inserted: inserted_u64,
                    last_insert_rowid: last_rowid,
                    used_fast_path: false,
                })
            }
            Err(err) => {
                scope.rollback(self)?;
                Err(err)
            }
        }
    }

    /// Prepares a single-row parameterized `INSERT` statement for low-copy streaming execution.
    ///
    /// Returns `(stmt, direct_regs, releases_before_make_record)`:
    /// - When `direct_regs` is `Some`, each `Insn::Variable` is replaced with `Insn::Noop` and
    ///   [`Self::load_streaming_insert_row`] moves owned `Value`s directly into `ProgramState::registers`
    ///   without cloning through `ProgramState::parameters`.
    /// - End-of-program trampolines release dead payload-bearing registers (`Insn::Null`) before
    ///   table `Insn::MakeRecord` and `Insn::Insert` whenever forward reachability proves zero
    ///   subsequent reads; `releases_before_make_record` reports whether pre-`MakeRecord` dead
    ///   temporaries (such as `CHECK` function-argument copies) are released before record build.
    pub fn prepare_streaming_insert(
        self: &Arc<Connection>,
        sql: &str,
        expected_params: usize,
    ) -> Result<(Statement, Option<Vec<usize>>, bool)> {
        let stmt = self.prepare(sql)?;
        self.optimize_streaming_insert(stmt, expected_params)
    }

    /// Optimizes an already-prepared single-row parameterized `INSERT` statement for low-copy
    /// streaming execution without re-parsing or re-planning its SQL.
    pub fn optimize_streaming_insert(
        self: &Arc<Connection>,
        stmt: Statement,
        expected_params: usize,
    ) -> Result<(Statement, Option<Vec<usize>>, bool)> {
        self.optimize_streaming_insert_stmt(stmt, expected_params)
    }

    /// Moves `values` into a statement prepared by [`Self::prepare_streaming_insert`], refreshing
    /// from `sql` only if the connection schema/context generation moved.
    pub fn load_streaming_insert_row(
        stmt: &mut Statement,
        direct_regs: &mut Option<Vec<usize>>,
        releases_before_make_record: &mut bool,
        sql: &str,
        values: Vec<Value>,
    ) -> Result<()> {
        if stmt.program.connection.mv_store().is_some() {
            stmt.program.connection.maybe_update_schema();
        }
        if !stmt.program.is_compatible_with(&stmt.program.connection) {
            let conn = Arc::clone(&stmt.program.connection);
            let (new_stmt, new_regs, new_releases) =
                conn.prepare_streaming_insert(sql, values.len())?;
            *stmt = new_stmt;
            *direct_regs = new_regs;
            *releases_before_make_record = new_releases;
        }
        stmt.reset()?;
        if let Some(param_regs) = direct_regs.as_deref() {
            if param_regs.len() == values.len() {
                let state = stmt.subprogram_state();
                for (&dest_reg, val) in param_regs.iter().zip(values) {
                    state.set_register(dest_reg, crate::vdbe::Register::Value(val));
                }
                return Ok(());
            }
        }
        for (idx, val) in values.into_iter().enumerate() {
            let nz = idx
                .checked_add(1)
                .and_then(std::num::NonZero::new)
                .ok_or(LimboError::OutOfMemory)?;
            stmt.bind_at(nz, val)?;
        }
        Ok(())
    }

    fn optimize_streaming_insert_stmt(
        self: &Arc<Connection>,
        stmt: Statement,
        expected_params: usize,
    ) -> Result<(Statement, Option<Vec<usize>>, bool)> {
        use crate::vdbe::insn::Insn;

        let prepared = stmt.program.prepared();
        if prepared.is_subprogram
            || !prepared.planned_tables.is_empty()
            || !prepared.planned_filters.is_empty()
            || !prepared.planned_subqueries.is_empty()
            || prepared.reads_parameter_values
        {
            return Ok((stmt, None, false));
        }

        let opt = analyze_streaming_insert_program(
            &prepared.insns,
            prepared.max_registers,
            expected_params,
        );
        let has_rewrite = opt.direct_regs.is_some()
            || opt
                .dead_before_make_record
                .as_ref()
                .is_some_and(|(_, regs)| !regs.is_empty())
            || opt
                .dead_before_insert
                .as_ref()
                .is_some_and(|(_, regs)| !regs.is_empty());
        if !has_rewrite {
            return Ok((stmt, None, opt.releases_before_make_record));
        }

        let mut new_prepared = (**prepared).clone();
        if opt.direct_regs.is_some() {
            for (insn, _) in &mut new_prepared.insns {
                if matches!(insn, Insn::Variable { .. }) {
                    *insn = Insn::Noop;
                }
            }
            // Prevent Statement::reprepare from silently recompiling without bound parameters.
            new_prepared.sql.clear();
            new_prepared.bridged_ast = None;
        }

        let mut releases_before_make_record = opt.releases_before_make_record;
        if let Some((pc_make_record, dead_regs)) = opt.dead_before_make_record {
            if !dead_regs.is_empty()
                && !install_dead_reg_null_trampoline(
                    &mut new_prepared.insns,
                    pc_make_record,
                    &dead_regs,
                )
            {
                releases_before_make_record = false;
            }
        }
        if let Some((pc_insert, dead_regs)) = opt.dead_before_insert {
            if !dead_regs.is_empty() {
                let _ = install_dead_reg_null_trampoline(
                    &mut new_prepared.insns,
                    pc_insert,
                    &dead_regs,
                );
            }
        }

        let new_program = Arc::new(new_prepared).bind(Arc::clone(self));
        let new_stmt = Statement::new(
            new_program,
            Arc::clone(stmt.get_pager()),
            QueryMode::Normal,
            0,
        );
        Ok((new_stmt, opt.direct_regs, releases_before_make_record))
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    pub fn consume_stmt(
        self: &Arc<Connection>,
        sql: impl AsRef<str>,
    ) -> Result<Option<(Statement, usize)>> {
        let (cmd, byte_offset_end) = self.parse_sql(sql.as_ref())?;
        let Some(cmd) = cmd else {
            return Ok(None);
        };
        let input = str::from_utf8(&sql.as_ref().as_bytes()[..byte_offset_end])
            .unwrap()
            .trim();
        let prepare_options = PrepareOptions::default();
        let (program, pager, mode) = self.compile_cmd(
            cmd,
            crate::translate::pg_bridge::PlanSource::Sql(input),
            StatementOrigin::Root,
            &prepare_options,
        )?;
        let stmt = Statement::new(program, pager, mode, 0);
        Ok(Some((stmt, byte_offset_end)))
    }

    pub(crate) fn parse_sql(&self, sql: &str) -> Result<(Option<Cmd>, usize)> {
        self.temp.sql_parse_calls.fetch_add(1, Ordering::Relaxed);
        self.db.dialect().parse(sql)
    }

    #[cfg(feature = "fs")]
    pub fn from_uri(
        uri: &str,
        db_opts: DatabaseOpts,
        dialect: Arc<dyn crate::Dialect>,
    ) -> Result<(Arc<dyn IO>, Arc<Connection>)> {
        use crate::util::MEMORY_PATH;
        let opts = OpenOptions::parse(uri)?;
        let flags = opts.get_flags()?;
        if opts.path == MEMORY_PATH || matches!(opts.mode, OpenMode::Memory) {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file_with_flags(
                io.clone(),
                MEMORY_PATH,
                flags,
                db_opts,
                None,
                dialect,
            )?;
            let conn = db.connect(ConnectOpts::new())?;
            return Ok((io, conn));
        }
        let encryption_opts = match (opts.cipher.clone(), opts.hexkey.clone()) {
            (Some(cipher), Some(hexkey)) => Some(EncryptionOpts { cipher, hexkey }),
            (Some(_), None) => {
                return Err(LimboError::InvalidArgument(
                    "hexkey is required when cipher is provided".to_string(),
                ));
            }
            (None, Some(_)) => {
                return Err(LimboError::InvalidArgument(
                    "cipher is required when hexkey is provided".to_string(),
                ));
            }
            (None, None) => None,
        };
        let (io, db) = Database::open_new(
            &opts.path,
            opts.vfs.as_ref(),
            flags,
            db_opts,
            encryption_opts,
            dialect,
        )?;
        if let Some(modeof) = opts.modeof {
            let perms = std::fs::metadata(modeof).map_err(|e| io_error(e, "metadata"))?;
            std::fs::set_permissions(&opts.path, perms.permissions())
                .map_err(|e| io_error(e, "set_permissions"))?;
        }
        let conn = db.connect(ConnectOpts::new())?;
        if let Some(cipher) = opts.cipher {
            let _ = conn.pragma_update("cipher", format!("'{cipher}'"));
        }
        if let Some(hexkey) = opts.hexkey {
            let _ = conn.pragma_update("hexkey", format!("'{hexkey}'"));
        }
        Ok((io, conn))
    }

    #[cfg(feature = "fs")]
    fn from_uri_attached(
        uri: &str,
        mut db_opts: DatabaseOpts,
        main_db_flags: OpenFlags,
        io: Arc<dyn IO>,
        dialect: Arc<dyn crate::Dialect>,
        versioned_memory: Option<Arc<dyn crate::storage::versioned::memory::Source>>,
    ) -> Result<(Arc<Database>, Option<EncryptionOpts>)> {
        let opts = OpenOptions::parse(uri)?;
        let mut flags = opts.get_flags()?;
        if main_db_flags.contains(OpenFlags::ReadOnly) {
            flags |= OpenFlags::ReadOnly;
        }
        let encryption_opts = match (opts.cipher.clone(), opts.hexkey.clone()) {
            (Some(cipher), Some(hexkey)) => Some(EncryptionOpts { cipher, hexkey }),
            (Some(_), None) => {
                return Err(LimboError::InvalidArgument(
                    "hexkey is required when cipher is provided".to_string(),
                ));
            }
            (None, Some(_)) => {
                return Err(LimboError::InvalidArgument(
                    "cipher is required when hexkey is provided".to_string(),
                ));
            }
            (None, None) => None,
        };
        if encryption_opts.is_some() {
            db_opts = db_opts.with_encryption(true);
        }
        let io = opts.vfs.map(Database::io_for_vfs).unwrap_or(Ok(io))?;
        let mut open_opts = crate::OpenOptions::new(dialect)
            .flags(flags)
            .db_opts(db_opts)
            .encryption(encryption_opts.clone());
        if let Some(memory) = versioned_memory {
            open_opts = open_opts.with_versioned_storage().with_memory(memory);
        }
        let db = Database::open(io.clone(), &opts.path, open_opts)?;
        if let Some(modeof) = opts.modeof {
            let perms = std::fs::metadata(modeof).map_err(|e| io_error(e, "metadata"))?;
            if std::path::Path::new(&opts.path).exists() {
                std::fs::set_permissions(&opts.path, perms.permissions())
                    .map_err(|e| io_error(e, "set_permissions"))?;
            }
        }
        Ok((db, encryption_opts))
    }

    pub fn set_foreign_keys_enabled(&self, enable: bool) {
        self.fk_pragma.store(enable, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    pub fn foreign_keys_enabled(&self) -> bool {
        self.fk_pragma.load(Ordering::Acquire)
    }

    /// `PRAGMA recursive_triggers`: whether a trigger may fire itself, and REPLACE the DELETE triggers
    /// of the rows it removes.
    pub fn set_recursive_triggers(&self, enable: bool) {
        self.recursive_triggers.store(enable, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    pub fn recursive_triggers(&self) -> bool {
        self.recursive_triggers.load(Ordering::Acquire)
    }

    pub fn set_check_constraints_ignored(&self, ignore: bool) {
        self.check_constraints_pragma
            .store(ignore, Ordering::Release);
        self.bump_prepare_context_generation();
    }

    pub fn check_constraints_ignored(&self) -> bool {
        self.check_constraints_pragma.load(Ordering::Acquire)
    }

    pub(crate) fn clear_deferred_foreign_key_violations(&self) -> isize {
        self.fk_deferred_violations.swap(0, Ordering::Release)
    }

    pub(crate) fn get_deferred_foreign_key_violations(&self) -> isize {
        self.fk_deferred_violations.load(Ordering::Acquire)
    }

    pub(crate) fn increment_deferred_foreign_key_violations(&self, v: isize) {
        self.fk_deferred_violations.fetch_add(v, Ordering::AcqRel);
    }

    /// Query the CREATE TYPE SQL definitions stored in __turso_internal_types.
    /// The connection's schema must already contain the table definitions so
    /// that `prepare` can resolve the table name. Returns an empty Vec if the
    /// types table does not exist.
    pub(crate) fn query_stored_type_definitions(self: &Arc<Connection>) -> Result<Vec<String>> {
        let has_types_table = {
            let s = self.schema.read();
            s.tables.contains_key(crate::schema::TURSO_TYPES_TABLE_NAME)
        };
        if !has_types_table {
            return Ok(Vec::new());
        }
        let mut type_stmt = self.prepare_internal(format!(
            "SELECT name, sql FROM {}",
            crate::schema::TURSO_TYPES_TABLE_NAME
        ))?;
        let mut type_rows = Vec::new();
        type_stmt.run_with_row_callback(|row| {
            type_rows.push(row.get::<&str>(1)?.to_string());
            Ok(())
        })?;
        Ok(type_rows)
    }

    pub fn maybe_update_schema(&self) {
        if self.schema_reparse_in_progress() {
            return;
        }
        if self
            .versioned
            .as_ref()
            .is_some_and(|switch| switch.is_speculative())
        {
            return;
        }
        // Inside a transaction the schema cannot change under the
        // connection, so there is nothing to adopt. This runs on every step
        // of every statement in MVCC mode, and the check below takes the
        // database's shared schema lock, which every connection contends
        // for: decide without it whenever possible.
        if !self.has_no_open_transaction_state() {
            return;
        }
        self.adopt_database_schema();
    }

    /// Takes the database's schema as the connection's when it has changed since the connection's
    /// was taken. Fast-paths lock-free when this connection's adopted epoch matches the database's
    /// atomic publish epoch (`no-shared-writes`).
    #[inline]
    fn adopt_database_schema(&self) {
        let db_epoch = self.db.schema.epoch();
        if self.schema.adopted_epoch() == db_epoch {
            return;
        }
        self.adopt_database_schema_slow();
    }

    #[cold]
    #[inline(never)]
    fn adopt_database_schema_slow(&self) {
        let schema = self.db.schema.lock();
        let observed_epoch = self.db.schema.epoch();
        let current_schema = self.schema.read().clone();
        // MVCC checkpoint can publish physical btree roots into the shared
        // schema without changing SQLite's schema cookie. If this connection
        // still has the older schema snapshot, prepared statements must be
        // invalidated and recompiled with the published roots.
        if current_schema.schema_version != schema.schema_version
            || self.has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema)
        {
            let mut adopted = schema.clone();
            let mut diverged = false;
            // Resolve placeholder (negative) roots to the real pages a checkpoint has
            // materialized, so consumers that skip negative roots (integrity_check) see them.
            // Only a schema with such a root is copied: a copy is not the database's schema, so
            // every MVCC statement prepared on it is prepared again before it begins
            // (`has_mvcc_schema_snapshot_changed_with_same_version`).
            let mv_store_guard = self.db.get_mv_store();
            if let Some(mv_store) = mv_store_guard.as_ref() {
                if has_resolvable_negative_root(&adopted, mv_store) {
                    if let Ok(resolved) = Schema::try_make_mut(&mut adopted) {
                        mv_store.resolve_schema_negative_roots(resolved);
                        diverged = true;
                    }
                }
            }
            self.replace_main_schema_with_epoch(adopted, if diverged { 0 } else { observed_epoch });
            self.bump_prepare_context_generation();
        } else {
            // Hold the connection's schema read lock while recording `observed_epoch` so any
            // concurrent `self.schema.write()` either completes before this check (causing
            // `Arc::ptr_eq` to fail because `current_schema` keeps strong_count >= 2) or waits
            // until after this store and clears `adopted_epoch` back to `0`.
            let guard = self.schema.read();
            if Arc::ptr_eq(&current_schema, &guard) {
                self.schema.set_adopted_epoch(observed_epoch);
            }
        }
    }

    fn has_no_open_transaction_state(&self) -> bool {
        matches!(self.get_tx_state(), TransactionState::None)
            && self.get_mv_tx().is_none()
            && self.next_attached_mv_tx().is_none()
            && !self
                .versioned
                .as_ref()
                .is_some_and(|s| s.is_read_only_snap_pinned())
    }

    /// Whether `Program::abort()` for an already-completed (`Done`/`Init`) statement with clean
    /// `ProgramState` may be skipped: always inside an explicit transaction, which its own
    /// `COMMIT` or `ROLLBACK` settles; otherwise only with zero open transactions, WAL locks,
    /// versioned state, attached pagers, or virtual-table transactions.
    #[inline]
    pub(crate) fn is_clean_idle_for_fast_reset(&self, pager: &Pager) -> bool {
        if !self.get_auto_commit() {
            return true;
        }
        matches!(self.get_tx_state(), TransactionState::None)
            && !self.has_non_main_pagers.load(Ordering::Acquire)
            && !self.has_index_method_tx_cursors.load(Ordering::Acquire)
            && !self.poisoned_tx.load(Ordering::Acquire)
            && self.get_mv_tx().is_none()
            && self.versioned.as_ref().is_none_or(|s| s.is_idle_clean())
            && pager
                .wal
                .as_ref()
                .is_none_or(|w| !w.holds_read_lock() && !w.holds_write_lock())
            && self
                .vtab_txn_states
                .try_read()
                .is_some_and(|s| s.is_empty())
            && self.cdc_transaction_id.load(Ordering::Relaxed) == -1
    }

    fn has_mvcc_schema_snapshot_changed_with_same_version(
        &self,
        current_schema: &Arc<Schema>,
        schema: &Arc<Schema>,
    ) -> bool {
        self.mvcc_enabled()
            && current_schema.schema_version == schema.schema_version
            && !Arc::ptr_eq(current_schema, schema)
    }

    pub(crate) fn mvcc_schema_requires_reprepare_before_tx(&self) -> bool {
        if !self.has_no_open_transaction_state() {
            return false;
        }
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock();
        self.has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema)
    }

    /// Begin-tx schema gate for MVCC. Returns the `MvStore::schema_generation` this connection's
    /// prepared schema is valid as of, or `SchemaUpdated` if it is already stale (a passive
    /// checkpoint republished physical roots without a cookie change). The returned generation is
    /// re-checked inside `begin_tx`'s clock callback: a publish bumps `schema_generation` under the
    /// same clock, so if one lands between here and the begin clock the generations differ and the
    /// statement is forced to reprepare against the published roots.
    pub(crate) fn mvcc_begin_schema_generation(&self) -> Result<Option<u64>> {
        let mv_guard = self.db.get_mv_store();
        let Some(mv) = mv_guard.as_ref() else {
            return Ok(None);
        };
        // Mid-transaction (e.g. a multi-statement BEGIN): the snapshot and schema are fixed at the
        // first begin, so a later checkpoint republication must not gate or reprepare here. Mirror
        // the guard of `mvcc_schema_requires_reprepare_before_tx`.
        if !self.has_no_open_transaction_state() {
            return Ok(None);
        }
        // Read the generation before the snapshot comparison: any publish that mutates the shared
        // schema after this read is caught by the comparison below (it changes the Arc), and any
        // publish that lands during begin is caught by the clock re-check (it bumps the generation).
        let generation = mv.schema_generation();
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock();
        if self.has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema) {
            return Err(LimboError::SchemaUpdated);
        }
        Ok(Some(generation))
    }

    pub(crate) fn refresh_schema_from_shared_for_reprepare(&self) {
        if let Some(switch) = self.versioned.as_ref() {
            if switch.is_speculative() {
                return;
            }
            if switch.is_read_only_snap_pinned() {
                let snap_cookie = switch.effective_schema_cookie();
                let gen_id = switch.db_gen();
                let gen_stale = switch.schema_gen_stale();
                if let Some(schema) = self.db.schema_for_gen(gen_id) {
                    if schema.schema_version == snap_cookie
                        && (gen_stale || self.schema.read().schema_version != snap_cookie)
                    {
                        switch.mark_schema_gen_synced_to(gen_id);
                        self.replace_main_schema(schema);
                        self.bump_prepare_context_generation();
                    }
                }
                return;
            }
        }
        let current_schema = self.schema.read().clone();
        let schema = self.db.schema.lock().clone();
        if current_schema.schema_version < schema.schema_version
            || (self.has_no_open_transaction_state()
                && self
                    .has_mvcc_schema_snapshot_changed_with_same_version(&current_schema, &schema))
        {
            self.replace_main_schema(schema);
            self.bump_prepare_context_generation();
        }
    }

    /// Read schema version at current transaction
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn read_schema_version(&self) -> Result<u32> {
        if let Some(switch) = self.versioned.as_ref() {
            return Ok(switch.effective_schema_cookie());
        }
        let pager = self.pager.load();
        pager
            .io
            .block(|| pager.with_header(|header| header.schema_cookie))
            .map(|version| version.get())
    }

    /// Update schema version to the new value within opened write transaction
    ///
    /// New version of the schema must be strictly greater than previous one - otherwise it returns an error
    /// Write transaction must be opened in advance - otherwise it returns an error
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn write_schema_version(self: &Arc<Connection>, version: u32) -> Result<()> {
        let TransactionState::Write { .. } = self.get_tx_state() else {
            return Err(LimboError::InternalError(
                "write_schema_version must be called from within Write transaction".to_string(),
            ));
        };
        if let Some(switch) = self.versioned.as_ref() {
            let cookie = switch.effective_schema_cookie();
            if cookie >= version {
                return Err(LimboError::InvalidArgument(format!(
                    "cookie can't go back in time: schema version {version} is not above {cookie}"
                )));
            }
            switch.set_header_delta(
                crate::storage::versioned::txn_arena::HeaderDelta::schema_cookie(version),
            )?;
            self.with_schema_mut(|schema| schema.schema_version = version)?;
            self.set_tx_state(TransactionState::Write {
                schema_did_change: true,
            });
            self.reparse_schema()?;
            return Ok(());
        }
        let pager = self.pager.load();
        pager.io.block(|| {
            pager.with_header_mut(|header| {
                let cookie = header.schema_cookie.get();
                if cookie >= version {
                    return Err(LimboError::InvalidArgument(format!(
                        "cookie can't go back in time: schema version {version} is not above {cookie}"
                    )));
                }
                self.with_schema_mut(|schema| schema.schema_version = version)
                    .map(|()| {
                        self.set_tx_state(TransactionState::Write {
                            schema_did_change: true,
                        });
                        header.schema_cookie = version.into();
                    })
            })
        })??;
        self.reparse_schema()?;
        Ok(())
    }

    /// Try to read page with given ID with fixed WAL watermark position
    /// This method return false if page is not found (so, this is probably new page created after watermark position which wasn't checkpointed to the DB file yet)
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn try_wal_watermark_read_page(
        &self,
        page_idx: u32,
        page: &mut [u8],
        frame_watermark: Option<u64>,
    ) -> Result<bool> {
        let Some((page_ref, c)) =
            self.try_wal_watermark_read_page_begin(page_idx, frame_watermark)?
        else {
            return Ok(false);
        };
        match self.get_pager().io.wait_for_completion(c) {
            Err(LimboError::CompletionError(err))
                if Self::wal_watermark_read_error_is_absent_page(&err) =>
            {
                return Ok(false);
            }
            Err(e) => return Err(e),
            _ => {}
        }

        self.try_wal_watermark_read_page_end(page, page_ref)
    }

    /// Classify a completion error raised while reading a page at a fixed WAL
    /// watermark. On Windows under `experimental_win_iocp`, an absent /
    /// zero-length page read surfaces as `UnexpectedEof` (see
    /// `core/io/win_iocp.rs`); every watermark-read site must treat that as
    /// "page absent" (size 0) rather than a hard error. Centralized here so the
    /// platform handling cannot drift across the (now four) call sites.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_watermark_read_error_is_absent_page(err: &crate::error::CompletionError) -> bool {
        #[cfg(all(target_os = "windows", feature = "experimental_win_iocp"))]
        {
            matches!(
                err,
                crate::error::CompletionError::IOError(std::io::ErrorKind::UnexpectedEof, _)
            )
        }
        #[cfg(not(all(target_os = "windows", feature = "experimental_win_iocp")))]
        {
            let _ = err;
            false
        }
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn try_wal_watermark_read_page_begin(
        &self,
        page_idx: u32,
        frame_watermark: Option<u64>,
    ) -> Result<Option<(Arc<Page>, Completion)>> {
        let pager = self.pager.load();
        let (page_ref, c) =
            match pager.read_page_no_cache(page_idx as i64, frame_watermark, true, None) {
                Ok(result) => result,
                // on windows, zero read will trigger UnexpectedEof
                #[cfg(target_os = "windows")]
                Err(LimboError::CompletionError(crate::error::CompletionError::IOError(
                    std::io::ErrorKind::UnexpectedEof,
                    _,
                ))) => return Ok(None),
                Err(err) => return Err(err),
            };

        Ok(Some((page_ref, c)))
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn try_wal_watermark_read_page_end(
        &self,
        page: &mut [u8],
        page_ref: Arc<Page>,
    ) -> Result<bool> {
        let content = page_ref.get_contents();
        // empty read - attempt to read absent page
        if content.buffer().is_none_or(|b| b.is_empty()) {
            return Ok(false);
        }
        page.copy_from_slice(content.as_ptr());
        Ok(true)
    }

    /// Return unique set of page numbers changes after WAL watermark position in the current WAL session
    /// (so, if concurrent connection wrote something to the WAL - this method will not see this change)
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_changed_pages_after(&self, frame_watermark: u64) -> Result<Vec<u32>> {
        self.pager.load().wal_changed_pages_after(frame_watermark)
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_state(&self) -> Result<WalState> {
        self.pager.load().wal_state()
    }

    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_get_frame(&self, frame_no: u64, frame: &mut [u8]) -> Result<WalFrameInfo> {
        use crate::storage::sqlite3_ondisk::parse_wal_frame_header;

        let c = self.pager.load().wal_get_frame(frame_no, frame)?;
        self.db.io.wait_for_completion(c)?;
        let (header, _) = parse_wal_frame_header(frame);
        Ok(WalFrameInfo {
            page_no: header.page_number,
            db_size: header.db_size,
        })
    }

    /// Insert `frame` (header included) at the position `frame_no` in the WAL
    /// If WAL already has frame at that position - turso-db will compare content of the page and either report conflict or return OK
    /// If attempt to write frame at the position `frame_no` will create gap in the WAL - method will return error
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_insert_frame(&self, frame_no: u64, frame: &[u8]) -> Result<WalFrameInfo> {
        self.pager.load().wal_insert_frame(frame_no, frame)
    }

    /// Start WAL session by initiating read+write transaction for this connection
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_insert_begin(&self) -> Result<()> {
        let pager = self.pager.load();
        pager.begin_read_tx()?;
        // Sync-engine drives WAL maintenance explicitly: any auto-restart of
        // the WAL header here would invalidate the watermarks the caller has
        // already published (see `wal_changed_pages_after`), so opt out of
        // every auto action for this write transaction.
        pager
            .io
            .block(|| pager.begin_write_tx(WalAutoActions::empty()))
            .inspect_err(|_| {
                pager.end_read_tx();
            })?;

        // start write transaction and disable auto-commit mode as SQL can be executed within WAL session (at caller own risk)
        self.set_tx_state(TransactionState::Write {
            schema_did_change: false,
        });
        self.auto_commit.store(false, Ordering::SeqCst);

        Ok(())
    }

    /// Finish WAL session by ending read+write transaction taken in the [Self::wal_insert_begin] method
    /// All frames written after last commit frame (db_size > 0) within the session will be rolled back
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn wal_insert_end(self: &Arc<Connection>, force_commit: bool) -> Result<()> {
        use crate::{return_if_io, types::IOResult};

        {
            let pager = self.pager.load();

            let Some(wal) = pager.wal.as_ref() else {
                return Err(LimboError::InternalError(
                    "wal_insert_end called without a wal".to_string(),
                ));
            };

            let commit_err = if force_commit {
                pager
                    .io
                    .block(|| {
                        return_if_io!(pager.commit_wal(
                            WalAutoActions::empty(),
                            self.get_wal_autocheckpoint(),
                            self.get_sync_mode(),
                            self.get_data_sync_retry(),
                        ));
                        pager.commit_wal_end();
                        Ok(IOResult::Done(()))
                    })
                    .err()
            } else {
                None
            };

            self.auto_commit.store(true, Ordering::SeqCst);
            self.set_tx_state(TransactionState::None);
            wal.end_write_tx();
            wal.end_read_tx();

            if !force_commit {
                // remove all non-commited changes in case if WAL session left some suffix without commit frame
                let _mutation_guard = self.begin_schema_mutation();
                if let Some(mv_store) = self.mv_store().as_ref() {
                    if let Some(tx_id) = self.get_mv_tx_id() {
                        mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
                    }
                }
                pager.rollback(false, self, true);
            }
            if let Some(err) = commit_err {
                return Err(err);
            }
        }

        // let's re-parse schema from scratch if schema cookie changed compared to the our in-memory view of schema
        self.maybe_reparse_schema()?;
        Ok(())
    }

    /// Flush dirty pages to disk.
    pub fn cacheflush(&self) -> Result<Vec<Completion>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pager = self.pager.load();
        pager.io.block(|| pager.cacheflush())
    }

    pub fn checkpoint(self: &Arc<Self>, mode: CheckpointMode) -> Result<CheckpointResult> {
        use crate::mvcc::database::CheckpointStateMachine;
        use crate::state_machine::{StateTransition, TransitionResult};
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        // A read-only database's log is never checkpointed, as SQLite's `sqlite3WalCheckpoint`
        // refuses one (`SQLITE_READONLY`), nor its versioned storage, which opens its files to
        // write whatever the database's flags.
        if self.db.is_readonly() {
            return Err(LimboError::ReadOnly);
        }
        // Checkpointing invalidates this connection's cursors and page cache,
        // which breaks any statement suspended mid-execution, so refuse to run
        // while statements are active — same rule as PRAGMA wal_checkpoint.
        // The guard also rejects new statements until the checkpoint finishes
        // and cleans up pager checkpoint state if we bail out mid-flight.
        let _checkpoint_guard = self.begin_explicit_checkpoint(self.pager.load().clone(), false)?;
        let main_versioned = self.versioned_for(MAIN_DB_ID);
        if self.mv_store().is_none()
            && !matches!(mode, CheckpointMode::Passive { .. })
            && main_versioned
                .as_ref()
                .is_some_and(|switch| switch.storage().has_open_writers())
        {
            return Err(LimboError::Busy);
        }
        let (result, effective_mode, skipped) = if let Some(mv_store) = self.mv_store().as_ref() {
            let effective_mode = if self.experimental_mvcc_passive_checkpoint_enabled() {
                assert!(
                    matches!(
                        mode,
                        CheckpointMode::Passive { .. } | CheckpointMode::Truncate { .. }
                    ),
                    "MVCC checkpoint supports only Truncate or Passive when experimental_mvcc_passive_checkpoint is enabled"
                );
                mode
            } else {
                CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                }
            };
            let pager = self.pager.load().clone();
            let io = pager.io.clone();
            let mut ckpt_sm = CheckpointStateMachine::new(
                pager,
                mv_store.clone(),
                self.clone(),
                true,
                self.get_sync_mode(),
                MAIN_DB_ID,
                effective_mode,
            );
            let result = loop {
                match ckpt_sm.step(&()) {
                    Ok(TransitionResult::Continue) => {}
                    Ok(TransitionResult::Done(result)) => break result,
                    Ok(TransitionResult::Io(iocompletions)) => {
                        if let Err(err) = iocompletions.wait(io.as_ref()) {
                            ckpt_sm.cleanup_after_external_io_error(err.clone())?;
                            return Err(err);
                        }
                    }
                    Err(err) => return Err(err),
                }
            };
            (result, effective_mode, ckpt_sm.was_skipped())
        } else {
            let pager = self.pager.load();
            if pager.has_wal() {
                (
                    pager.blocking_checkpoint(mode, self.get_sync_mode())?,
                    mode,
                    false,
                )
            } else if main_versioned.is_some() {
                (CheckpointResult::default(), mode, false)
            } else {
                (
                    pager.blocking_checkpoint(mode, self.get_sync_mode())?,
                    mode,
                    false,
                )
            }
        };
        // Amphora (W3C-2c, `AC-NS.2.1`): the main database's pages on the versioned storage, once
        // the pager or MVCC checkpoint ended unskipped, so what that refuses or skips leaves the
        // storage as it was.
        if !skipped {
            if let Some(switch) = main_versioned {
                switch.storage().checkpoint(effective_mode)?;
            }
        }
        Ok(result)
    }

    /// Close a connection and checkpoint.
    pub fn close(&self) -> Result<()> {
        if self.is_closed() {
            return Ok(());
        }
        // Amphora: commits made at `PRAGMA synchronous = OFF` are durable once this returns; a
        // failure leaves the connection open, its error returned.
        self.each_versioned(|switch| switch.sync())?;
        if self.get_tx_state() == TransactionState::None {
            // AC-NS.2.1: with no main pager transaction, the connection may still hold versioned
            // transactions (an explicit transaction's, or in autocommit a nested or cut-short
            // statement's) and, in an explicit transaction, attached databases'. A closed
            // connection leaves `Drop` nothing to roll back, so they end here, before it is
            // marked closed.
            let _mutation_guard = self.begin_schema_mutation();
            let finished = self.each_versioned(|switch| {
                if switch.is_idle_clean() {
                    Ok(())
                } else {
                    switch.finish(true)
                }
            });
            if !self.get_auto_commit() {
                self.rollback_attached_mvcc_txs(false);
                self.rollback_attached_wal_txns();
                self.auto_commit.store(true, Ordering::SeqCst);
            }
            finished?;
        }
        self.closed.store(true, Ordering::SeqCst);
        let pager = self.pager.load();

        let mut versioned_finished = Ok(());
        match self.get_tx_state() {
            TransactionState::None => {
                // No active transaction
            }
            _ => {
                {
                    let _mutation_guard = self.begin_schema_mutation();
                    // AC-NS.2.1: rolled back here with their pools, not left for `Drop` to drop.
                    versioned_finished = self.each_versioned(|switch| switch.finish(true));
                    if self.mvcc_enabled() {
                        if let Some(mv_store) = self.mv_store().as_ref() {
                            if let Some(tx_id) = self.get_mv_tx_id() {
                                mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
                            }
                        }
                        pager.end_read_tx();
                    } else {
                        pager.rollback_tx(self);
                    }
                }
                // Roll back all attached DB transactions regardless of main
                // DB mode — a :memory: attached DB may use WAL even when the
                // main DB uses MVCC.
                self.rollback_attached_mvcc_txs(false);
                self.rollback_attached_wal_txns();
                self.set_tx_state(TransactionState::None);
                self.auto_commit.store(true, Ordering::SeqCst);
            }
        }
        self.index_methods_on_transaction_rolled_back();
        self.clear_mvcc_log_meta();

        let is_memory_db = is_memory_like(&self.db.path);
        let should_checkpoint_on_close = pager
            .wal
            .as_ref()
            .is_none_or(|wal| wal.should_checkpoint_on_close());
        if self.db.n_connections.fetch_sub(1, Ordering::SeqCst).eq(&1)
            && !self.db.is_readonly()
            && !is_memory_db
            && should_checkpoint_on_close
        {
            self.pager
                .load()
                .checkpoint_shutdown(self.wal_auto_actions(), self.get_sync_mode())?;
        };
        versioned_finished
    }

    /// Disable every automatic WAL maintenance action for this connection
    /// (auto-checkpoint AND WAL header restart). Sync-engine consumers call
    /// this so they own all WAL bookkeeping themselves.
    pub fn wal_auto_actions_disable(&self) {
        self.wal_auto_actions
            .store(WalAutoActions::empty().bits(), Ordering::SeqCst);
    }

    /// Amphora: turns off this connection's own restart of the log before a write, its other
    /// actions kept, for a log whose owner decides when it starts again (decision 45).
    pub fn wal_auto_restart_disable(&self) {
        self.wal_auto_actions
            .fetch_and(!WalAutoActions::Restart.bits(), Ordering::SeqCst);
    }

    /// Returns the set of automatic WAL maintenance actions this connection
    /// permits. MVCC connections always return an empty set because the
    /// MVCC checkpoint state machine drives WAL maintenance explicitly.
    pub fn wal_auto_actions(&self) -> WalAutoActions {
        if self.db.get_mv_store().is_some() {
            return WalAutoActions::empty();
        }
        WalAutoActions::from_bits_truncate(self.wal_auto_actions.load(Ordering::SeqCst))
    }

    pub(crate) fn get_wal_autocheckpoint(&self) -> u32 {
        self.wal_autocheckpoint.load(Ordering::SeqCst)
    }

    pub(crate) fn set_wal_autocheckpoint(&self, frames: u32) {
        self.wal_autocheckpoint.store(frames, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    /// Publish the connection's current schema snapshot to the shared database
    /// cache after a successful commit so other live connections can refresh.
    pub fn publish_schema_if_newer(&self) {
        if let Some(switch) = self.versioned.as_ref() {
            if switch.is_speculative() {
                return;
            }
            let schema = self.schema.read().clone();
            self.db
                .update_schema_if_newer_for_gen(schema, switch.db_gen());
            return;
        }
        let schema = self.schema.read().clone();
        self.db.update_schema_if_newer(schema);
    }

    /// Publish the connection's current schema snapshot after pages were
    /// replaced outside normal SQL commit ordering.
    ///
    /// External restore paths can move the schema cookie backwards. In that
    /// case the shared schema cache must be replaced rather than updated
    /// monotonically, otherwise new connections can re-adopt stale metadata.
    #[cfg(feature = "conn_raw_api")]
    pub fn publish_schema_after_external_restore(&self) -> Result<()> {
        if self.get_tx_state() != TransactionState::None {
            return Err(LimboError::Busy);
        }
        if self.get_mv_tx().is_some() || self.next_attached_mv_tx().is_some() {
            return Err(LimboError::Busy);
        }

        let schema = self.schema.read().clone();
        self.db.with_schema_mut(|current| {
            *current = schema.as_ref().try_clone()?;
            Ok(())
        })?;
        Ok(())
    }

    /// Roll back the main-database MVCC transaction while keeping the
    /// surrounding raw WAL-insert session open.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn reset_main_mvcc_tx_for_wal_session(&self) {
        let mv_store = self.mv_store();
        let Some(mv_store) = mv_store.as_ref() else {
            return;
        };
        let Some(tx_id) = self.get_mv_tx_id() else {
            return;
        };
        let pager = self.pager.load();
        let _mutation_guard = self.begin_schema_mutation();
        mv_store.rollback_tx(tx_id, pager.clone(), self, MAIN_DB_ID);
    }

    /// Discard the main-db MVCC transaction left by a sync raw-WAL session
    /// before reparsing state after external file replacement.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn discard_main_mvcc_tx_after_external_restore(&self) {
        let pager = self.pager.load();
        self.clear_internal_main_mvcc_tx(&pager);
    }

    /// Returns whether the main database currently has a live MVCC transaction.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn has_main_mvcc_tx_for_wal_session(&self) -> bool {
        self.get_mv_tx_id().is_some()
    }

    /// Commit the main-database MVCC transaction while keeping the surrounding
    /// raw WAL-insert session open.
    #[cfg(all(feature = "fs", feature = "conn_raw_api"))]
    pub fn commit_main_mvcc_tx_for_wal_session(self: &Arc<Self>) -> Result<()> {
        let mv_store_handle = self.mv_store();
        let Some(mv_store) = mv_store_handle.as_ref() else {
            return Ok(());
        };
        let Some(tx_id) = self.get_mv_tx_id() else {
            return Ok(());
        };

        let mut state_machine = mv_store.commit_tx(tx_id, self, MAIN_DB_ID)?;
        while let IOResult::IO(io) = state_machine.step(mv_store)? {
            io.wait(self.db.io.as_ref())?;
        }
        if !state_machine.is_finalized() {
            return Err(LimboError::InternalError(
                "main MVCC commit ended its steps without finalizing".to_string(),
            ));
        }
        self.set_mv_tx(None);
        self.publish_schema_if_newer();
        Ok(())
    }

    #[cfg(feature = "conn_raw_api")]
    pub fn reload_wal_after_external_restore(&self) -> Result<()> {
        self.db.reload_wal_after_external_restore()
    }

    /// Enable or disable writing portable logical-change metadata into MVCC
    /// logical-log frames.
    pub fn set_portable_logical_changes_enabled(&self, enabled: bool) {
        #[cfg(feature = "conn_raw_api")]
        {
            self.portable_logical_changes_enabled
                .store(enabled, Ordering::Release);
        }
        let _ = enabled;
    }

    pub fn portable_logical_changes_enabled(&self) -> bool {
        #[cfg(feature = "conn_raw_api")]
        {
            self.portable_logical_changes_enabled
                .load(Ordering::Acquire)
        }
        #[cfg(not(feature = "conn_raw_api"))]
        {
            false
        }
    }

    pub fn set_mvcc_log_meta(&self, key: String, value: Option<String>) {
        #[cfg(feature = "conn_raw_api")]
        {
            let mut metadata = self.mvcc_log_metadata.write();
            match value {
                Some(value) => {
                    metadata.insert(key, value);
                }
                None => {
                    metadata.remove(&key);
                }
            }
        }
        #[cfg(not(feature = "conn_raw_api"))]
        {
            let _ = (key, value);
        }
    }

    #[cfg(feature = "conn_raw_api")]
    pub(crate) fn mvcc_log_meta_snapshot(&self) -> HashMap<String, String> {
        self.mvcc_log_metadata.read().clone()
    }

    pub(crate) fn clear_mvcc_log_meta(&self) {
        #[cfg(feature = "conn_raw_api")]
        {
            self.mvcc_log_metadata.write().clear();
        }
    }

    pub fn mvcc_log_meta(&self, key: &str) -> Option<String> {
        #[cfg(feature = "conn_raw_api")]
        {
            return self.mvcc_log_metadata.read().get(key).cloned();
        }
        #[cfg(not(feature = "conn_raw_api"))]
        {
            let _ = key;
            None
        }
    }

    #[cfg(feature = "simulator")]
    pub fn checkpoint_for_testing(&self, mode: CheckpointMode) -> Result<CheckpointResult> {
        let pager = self.pager.load();
        pager
            .io
            .block(|| pager.checkpoint(mode, SyncMode::Full, true))
    }

    #[cfg(all(feature = "simulator", target_pointer_width = "64", host_shared_wal))]
    pub fn install_unpublished_backfill_proof_for_testing(
        &self,
        upper_bound_inclusive: u64,
    ) -> Result<()> {
        let pager = self.pager.load();
        let proof_nbackfills =
            pager.run_checkpoint_until_post_sync_gap_for_testing(CheckpointMode::Passive {
                upper_bound_inclusive: Some(upper_bound_inclusive),
            })?;
        let authority = self.db.shared_wal_coordination()?.ok_or_else(|| {
            LimboError::InternalError("shared WAL authority is unavailable".into())
        })?;
        let snapshot_before_publish = authority.snapshot();
        if snapshot_before_publish.nbackfills != 0 {
            return Err(LimboError::InternalError(
                "unpublished-proof setup requires nbackfills to remain unpublished".into(),
            ));
        }

        let (db_size_pages, db_header_crc32c) = db_identity_for_testing(Path::new(&self.db.path))?;
        authority.install_backfill_proof(
            crate::storage::shared_wal_coordination::SharedWalCoordinationHeader {
                nbackfills: proof_nbackfills,
                ..snapshot_before_publish
            },
            db_size_pages,
            db_header_crc32c,
        );
        Ok(())
    }

    pub fn last_insert_rowid(&self) -> i64 {
        self.last_insert_rowid.load(Ordering::SeqCst)
    }

    pub(crate) fn update_last_rowid(&self, rowid: i64) {
        self.last_insert_rowid.store(rowid, Ordering::SeqCst);
    }

    pub(crate) fn add_total_changes(&self, num_changes: i64) {
        self.total_changes.fetch_add(num_changes, Ordering::SeqCst);
    }

    pub(crate) fn set_total_changes(&self, total_changes: i64) {
        self.total_changes.store(total_changes, Ordering::SeqCst);
    }

    pub fn set_changes(&self, num_changes: i64) {
        self.changes.store(num_changes, Ordering::SeqCst);
    }

    pub fn changes(&self) -> i64 {
        self.changes.load(Ordering::SeqCst)
    }

    pub fn total_changes(&self) -> i64 {
        self.total_changes.load(Ordering::SeqCst)
    }

    pub fn get_cache_size(&self) -> i32 {
        self.cache_size.load(Ordering::SeqCst)
    }
    pub fn set_cache_size(&self, size: i32) {
        self.cache_size.store(size, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    pub fn get_capture_data_changes_info(
        &self,
    ) -> crate::sync::RwLockReadGuard<'_, Option<CaptureDataChangesInfo>> {
        self.capture_data_changes.read()
    }
    pub fn set_capture_data_changes_info(&self, opts: Option<CaptureDataChangesInfo>) {
        *self.capture_data_changes.write() = opts;
        self.bump_prepare_context_generation();
    }
    pub fn get_cdc_transaction_id(&self) -> i64 {
        self.cdc_transaction_id.load(Ordering::SeqCst)
    }
    pub fn set_cdc_transaction_id(&self, id: i64) {
        self.cdc_transaction_id.store(id, Ordering::SeqCst);
    }
    pub fn get_page_size(&self) -> PageSize {
        self.pager.load().get_page_size_unchecked()
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    pub fn is_query_only(&self) -> bool {
        self.query_only.load(Ordering::SeqCst)
    }

    pub fn get_database_canonical_path(&self) -> String {
        self.db.get_database_canonical_path()
    }

    /// Check if a specific attached database is read only or not, by its index
    pub fn is_readonly(&self, index: usize) -> bool {
        match index {
            crate::MAIN_DB_ID => self.db.is_readonly(),
            crate::TEMP_DB_ID => self
                .temp
                .database
                .read()
                .as_ref()
                .is_some_and(|temp_db| temp_db.db.is_readonly()),
            _ => {
                let db = self.attached_databases.read().get_database_by_index(index);
                db.expect("Should never have called this without being sure the database exists")
                    .is_readonly()
            }
        }
    }

    /// Reset the page size for the current connection.
    ///
    /// Specifying a new page size does not change the page size immediately.
    /// Instead, the new page size is remembered and is used to set the page size when the database
    /// is first created, if it does not already exist when the page_size pragma is issued,
    /// or at the next VACUUM command that is run on the same database connection while not in WAL mode.
    pub fn reset_page_size(&self, database_id: usize, size: u32) -> Result<()> {
        if let Some(switch) = self.versioned_for(database_id) {
            let Some(size) = PageSize::new(size) else {
                return Ok(());
            };
            // On versioned storage, record page_size in `HeaderMetadata` before schema creation
            // with zero pager page-1 writes (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.2`).
            if switch.storage().tree_slot_count() <= 3 && switch.effective_schema_cookie() == 0 {
                switch.set_header_delta(
                    crate::storage::versioned::txn_arena::HeaderDelta::page_size(size.get()),
                )?;
                if self.get_auto_commit() {
                    switch.finish(false)?;
                }
                self.bump_prepare_context_generation();
            }
            return Ok(());
        }
        if self.get_source_database(database_id).initialized() {
            return Ok(());
        }
        let Some(size) = PageSize::new(size) else {
            return Ok(());
        };

        let pager = self.get_pager_from_database_index(&database_id)?;
        pager.set_initial_page_size(size)?;
        // MvStore caches a copy of the database header in `global_header`, captured from the
        // pager during bootstrap (before any PRAGMA page_size can run). Propagate the new
        // page size so subsequent transactions and any header lookups see the same value the
        // pager will write to disk; otherwise paths like op_open_ephemeral allocate buffers
        // sized to the connection's page_size but compute usable_space from the stale 4 KiB
        // global header, tripping the btree_init_page assertion.
        if let Some(mv_store) = self.mv_store_for_db(database_id).as_ref() {
            mv_store.set_global_page_size(size);
        }
        self.bump_prepare_context_generation();

        Ok(())
    }

    #[cfg(feature = "fs")]
    pub fn open_new(
        &self,
        path: &str,
        vfs: &str,
        dialect: Arc<dyn crate::Dialect>,
    ) -> Result<(Arc<dyn IO>, Arc<Database>)> {
        Database::open_with_vfs(&self.db, path, vfs, dialect)
    }

    pub fn list_vfs(&self) -> Vec<String> {
        #[allow(unused_mut)]
        let mut all_vfs = vec![String::from("memory")];
        #[cfg(feature = "fs")]
        {
            #[cfg(target_family = "unix")]
            {
                all_vfs.push("syscall".to_string());
            }
            #[cfg(all(target_os = "linux", feature = "io_uring"))]
            {
                all_vfs.push("io_uring".to_string());
            }
            #[cfg(all(target_os = "windows", feature = "experimental_win_iocp"))]
            {
                all_vfs.push("experimental_win_iocp".to_string());
            }
            all_vfs.extend(crate::ext::list_vfs_modules());
        }
        all_vfs
    }

    pub fn get_auto_commit(&self) -> bool {
        self.auto_commit.load(Ordering::SeqCst)
    }

    /// Mark the active explicit transaction poisoned so COMMIT rolls it back.
    ///
    /// This is used when a write statement under BEGIN is abandoned before it
    /// reaches Halt/Done and that statement did not open a statement savepoint.
    pub(crate) fn mark_tx_poisoned(&self) {
        self.poisoned_tx.store(true, Ordering::SeqCst);
    }

    /// Return whether the active explicit transaction must roll back at COMMIT.
    pub(crate) fn tx_is_poisoned(&self) -> bool {
        self.poisoned_tx.load(Ordering::SeqCst)
    }

    /// Amphora: whether a write statement in an explicit transaction keeps a statement journal
    /// (true, the default), so that one which fails is undone alone and the transaction goes on.
    /// Off, none is kept: a write statement that fails, or is abandoned unfinished, marks the
    /// transaction poisoned and COMMIT rolls it back whole. For a caller that rolls back on any
    /// failure anyway, which then never copies a page into a journal.
    pub fn set_statement_journals(&self, on: bool) {
        self.statement_journals.store(on, Ordering::SeqCst);
    }

    /// Amphora: see [`Connection::set_statement_journals`].
    pub(crate) fn statement_journals(&self) -> bool {
        self.statement_journals.load(Ordering::SeqCst)
    }

    /// Amphora: the pages the transaction under way has written, which its commit writes into the
    /// log (Amphora's `docs/design/store.md`, decision 23).
    pub fn dirty_pages(&self) -> usize {
        self.pager.load().dirty_page_count()
    }

    /// Amphora: the pages this connection's cache holds before it spills dirty pages into the log,
    /// a transaction's pages written twice and read back (decision 23).
    pub fn pages_before_spill(&self) -> usize {
        self.pager.load().pages_before_spill()
    }

    /// Clear the poison marker after BEGIN, COMMIT, or ROLLBACK.
    pub(crate) fn clear_tx_poison(&self) {
        self.poisoned_tx.store(false, Ordering::SeqCst);
    }

    pub fn set_load_extension_enabled(&self, enabled: bool) {
        self.enable_load_extension.store(enabled, Ordering::Release);
    }

    pub(crate) fn can_load_extensions(&self) -> bool {
        self.enable_load_extension.load(Ordering::Acquire)
    }

    pub fn reparse_schema_after_extension_load(self: &Arc<Connection>) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        // Collect row data from the Statement first, then drop the Statement
        // before taking the schema write lock. This prevents a deadlock in MVCC
        // mode where Statement::drop -> abort -> rollback_tx -> schema.read()
        // would deadlock against the schema write lock.
        let mut rows_data: Vec<(String, String, String, i64, Option<String>)> = Vec::new();
        {
            let mut rows = self
                .query("SELECT * FROM sqlite_schema")?
                .expect("query must be parsed to statement");
            rows.run_with_row_callback(|row| {
                let ty = row.get::<&str>(0)?.to_string();
                let name = row.get::<&str>(1)?.to_string();
                let table_name = row.get::<&str>(2)?.to_string();
                let root_page = row.get::<i64>(3)?;
                let sql = row.get::<&str>(4).ok().map(|s| s.to_string());
                rows_data.push((ty, name, table_name, root_page, sql));
                Ok(())
            })?;
        } // Statement dropped here, before schema write lock

        let syms = self.syms.read();
        self.with_schema_mut(|schema| -> Result<()> {
            // Incremental re-parse after extension loading. The schema already has
            // tables/indices/views from initial parse. We only need to pick up
            // entries that previously failed (e.g. virtual tables whose module
            // wasn't loaded yet). "Already exists" errors are expected and skipped.
            let mut from_sql_indexes = crate::alloc::vec![];
            let mut automatic_indices = HashMap::default();
            let mut dbsp_state_roots = HashMap::default();
            let mut dbsp_state_index_roots = HashMap::default();
            let mut materialized_view_info = HashMap::default();

            let attached_resolver = |name: &str| -> Option<usize> {
                self.attached_databases
                    .read()
                    .get_database_by_name(&crate::util::normalize_ident(name))
                    .map(|(idx, _)| idx)
            };
            for (ty, name, table_name, root_page, sql) in &rows_data {
                match schema.handle_schema_row(
                    ty,
                    name,
                    table_name,
                    *root_page,
                    sql.as_deref(),
                    &syms,
                    &mut from_sql_indexes,
                    &mut automatic_indices,
                    &mut dbsp_state_roots,
                    &mut dbsp_state_index_roots,
                    &mut materialized_view_info,
                    &attached_resolver,
                    self.db.dialect().as_ref(),
                ) {
                    Ok(()) => {}
                    Err(LimboError::ParseError(msg)) if msg.contains("already exists") => {}
                    Err(LimboError::ExtensionError(msg)) => {
                        eprintln!("Warning: {msg}");
                    }
                    Err(e) => return Err(e),
                }
            }

            match schema.populate_indices(&syms, from_sql_indexes, automatic_indices, false) {
                Ok(()) => {}
                Err(LimboError::ParseError(msg)) if msg.contains("already exists") => {}
                Err(LimboError::ExtensionError(msg)) => eprintln!("Warning: {msg}"),
                Err(e) => return Err(e),
            }
            match schema.populate_materialized_views(
                materialized_view_info,
                dbsp_state_roots,
                dbsp_state_index_roots,
            ) {
                Ok(()) => {}
                Err(LimboError::ExtensionError(msg)) => eprintln!("Warning: {msg}"),
                Err(e) => return Err(e),
            }
            Ok(())
        })?
    }

    // Clearly there is something to improve here, Vec<Vec<Value>> isn't a couple of tea
    /// Query the current rows/values of `pragma_name`.
    pub fn pragma_query(self: &Arc<Connection>, pragma_name: &str) -> Result<Vec<Vec<Value>>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pragma = format!("PRAGMA {pragma_name}");
        let mut stmt = self.prepare(pragma)?;
        stmt.run_collect_rows()
    }

    /// Set a new value to `pragma_name`.
    ///
    /// Some pragmas will return the updated value which cannot be retrieved
    /// with this method.
    pub fn pragma_update<V: Display>(
        self: &Arc<Connection>,
        pragma_name: &str,
        pragma_value: V,
    ) -> Result<Vec<Vec<Value>>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pragma = format!("PRAGMA {pragma_name} = {pragma_value}");
        let mut stmt = self.prepare(pragma)?;
        stmt.run_collect_rows()
    }

    /// The SQL dialect of the database this connection belongs to.
    pub fn dialect(&self) -> Arc<dyn crate::Dialect> {
        self.db.dialect()
    }

    pub fn register_internal_vtab<T>(&self, table: T) -> Result<String>
    where
        T: crate::vtab::InternalVirtualTable + 'static,
    {
        let name = self.db.register_internal_vtab(table)?;
        self.replace_main_schema(self.db.clone_schema());
        self.bump_prepare_context_generation();
        Ok(name)
    }

    pub fn register_virtual_table(&self, table: Arc<crate::VirtualTable>) -> Result<String> {
        let name = self.db.register_virtual_table(table)?;
        self.replace_main_schema(self.db.clone_schema());
        self.bump_prepare_context_generation();
        Ok(name)
    }

    pub fn current_schema(&self) -> Arc<Schema> {
        self.schema.read().clone()
    }

    #[inline]
    pub fn schema_version(&self) -> u32 {
        self.schema.version()
    }

    /// Monotonic generation bumped on every local schema swap or in-place mutation (`>= 1`).
    #[inline]
    pub fn local_schema_generation(&self) -> u64 {
        self.schema.generation()
    }

    pub fn attached_database_names(&self) -> Vec<String> {
        self.attached_databases
            .read()
            .name_to_index
            .keys()
            .cloned()
            .collect()
    }

    pub fn experimental_views_enabled(&self) -> bool {
        self.db.experimental_views_enabled()
    }

    pub fn experimental_index_method_enabled(&self) -> bool {
        self.db.experimental_index_method_enabled()
    }

    pub fn experimental_custom_types_enabled(&self) -> bool {
        self.db.experimental_custom_types_enabled()
    }

    pub fn experimental_attach_enabled(&self) -> bool {
        self.db.experimental_attach_enabled()
    }

    pub fn experimental_vacuum_enabled(&self) -> bool {
        self.db.experimental_vacuum_enabled()
    }

    pub fn experimental_mvcc_passive_checkpoint_enabled(&self) -> bool {
        self.db.experimental_mvcc_passive_checkpoint_enabled()
    }

    pub fn experimental_multiprocess_wal_enabled(&self) -> bool {
        self.db.experimental_multiprocess_wal_enabled()
    }

    pub fn experimental_generated_columns_enabled(&self) -> bool {
        self.db.experimental_generated_columns_enabled()
    }

    pub fn experimental_without_rowid_enabled(&self) -> bool {
        self.db.experimental_without_rowid_enabled()
    }

    pub fn mvcc_enabled(&self) -> bool {
        self.db.mvcc_enabled()
    }

    /// Amphora (G5 step 4): this connection's identity in the skipping registry.
    pub(crate) fn skipping_id(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    /// Amphora (G5 step 4): this connection's snapshot and the newest commit, as WAL positions;
    /// `None` without a WAL. On the versioned storage (G7 step 2, `AC-NS.2.1`) they are commit
    /// timestamps, `(0, ts)`: the open transaction's start (with none open, the newest commit,
    /// where its next read begins) and the newest commit published.
    pub(crate) fn skipping_positions(
        &self,
    ) -> Option<(crate::skipping::WalPos, crate::skipping::WalPos)> {
        if let Some(switch) = self.versioned_for(MAIN_DB_ID) {
            if switch.is_speculative() {
                return None;
            }
            let (gen_id, start, newest) = switch.skipping_positions();
            let gen_tag = u32::try_from(gen_id & 0xffff_ffff).unwrap_or(0);
            return Some(((gen_tag, start), (gen_tag, newest)));
        }
        let pager = self.get_pager();
        let wal = pager.wal.as_ref()?;
        Some((
            wal.connection_wal_pos(),
            (wal.get_checkpoint_seq(), wal.get_max_frame_in_wal()),
        ))
    }

    /// Amphora (G7 step 2, `AC-NS.2.1`): the newest commit a write to a summarized table is taken
    /// at, and whether its end must be told (the versioned storage, [`SkipRegistry::on_write_told`]);
    /// `None` when the summary can't take it and is made stale: without a WAL, or on the versioned
    /// storage when the writer's snapshot isn't the newest commit (the summary would then hold
    /// rows it doesn't see).
    ///
    /// [`SkipRegistry::on_write_told`]: crate::skipping::SkipRegistry::on_write_told
    pub(crate) fn skipping_write_base(&self) -> Option<(crate::skipping::WalPos, bool)> {
        let (snapshot, committed) = self.skipping_positions()?;
        let told = self.versioned_for(MAIN_DB_ID).is_some();
        if told && snapshot != committed {
            return None;
        }
        Some((committed, told))
    }

    pub fn mv_store(&self) -> impl Deref<Target = Option<Arc<MvStore>>> {
        struct TransparentWrapper<T>(T);

        impl<T> Deref for TransparentWrapper<T> {
            type Target = T;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        // Never use MV store for bootstrapping - we read state directly from sqlite_schema in the DB file.
        if !self.is_mvcc_bootstrap_connection() {
            either::Left(self.db.get_mv_store())
        } else {
            either::Right(TransparentWrapper(None))
        }
    }

    #[cfg(any(test, injected_yields))]
    pub fn set_yield_injector(&self, injector: Option<Arc<dyn YieldInjector>>) {
        let mut slot = self.yield_injector.write();
        match injector {
            Some(injector) => {
                turso_assert!(
                    slot.is_none(),
                    "yield injector should be empty before installing a new one"
                );
                *slot = Some(injector);
            }
            None => {
                turso_assert!(
                    slot.is_some(),
                    "yield injector should be installed before it is cleared"
                );
                *slot = None;
            }
        }
    }

    #[cfg(any(test, injected_yields))]
    pub(crate) fn yield_injector(&self) -> Option<Arc<dyn YieldInjector>> {
        self.yield_injector.read().clone()
    }

    #[cfg(any(test, injected_yields))]
    pub fn set_failure_injector(&self, injector: Option<Arc<dyn FailureInjector>>) {
        let mut slot = self.failure_injector.write();
        match injector {
            Some(injector) => {
                turso_assert!(
                    slot.is_none(),
                    "failure injector should be empty before installing a new one"
                );
                *slot = Some(injector);
            }
            None => {
                turso_assert!(
                    slot.is_some(),
                    "failure injector should be installed before it is cleared"
                );
                *slot = None;
            }
        }
    }

    #[cfg(any(test, injected_yields))]
    pub(crate) fn failure_injector(&self) -> Option<Arc<dyn FailureInjector>> {
        self.failure_injector.read().clone()
    }

    #[cfg(any(test, injected_yields))]
    #[inline(always)]
    pub(crate) fn next_yield_instance_id(&self) -> u64 {
        self.yield_instance_id_counter
            .fetch_add(1, Ordering::Relaxed)
    }

    /// Query the current value(s) of `pragma_name` associated to
    /// `pragma_value`.
    ///
    /// This method can be used with query-only pragmas which need an argument
    /// (e.g. `table_info('one_tbl')`) or pragmas which returns value(s)
    /// (e.g. `integrity_check`).
    pub fn pragma<V: Display>(
        self: &Arc<Connection>,
        pragma_name: &str,
        pragma_value: V,
    ) -> Result<Vec<Vec<Value>>> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        let pragma = format!("PRAGMA {pragma_name}({pragma_value})");
        let mut stmt = self.prepare(pragma)?;
        let mut results = Vec::new();
        loop {
            match stmt.step()? {
                vdbe::StepResult::Row => {
                    let row: Vec<Value> = stmt.row().unwrap().get_values().cloned().collect();
                    results.push(row);
                }
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt),
                vdbe::StepResult::Busy => return Err(LimboError::Busy),
                _ => break,
            }
        }

        Ok(results)
    }

    #[inline]
    pub fn with_schema_mut<T>(&self, f: impl FnOnce(&mut Schema) -> T) -> Result<T> {
        let mut schema_ref = self.schema.write();
        let _mutation_guard = self.begin_schema_mutation();
        let schema = Schema::try_make_mut(&mut schema_ref)?;
        Ok(f(schema))
    }

    /// Mutate the schema for a specific database (main or attached).
    pub(crate) fn with_database_schema_mut<T>(
        &self,
        database_id: usize,
        f: impl FnOnce(&mut Schema) -> T,
    ) -> Result<T> {
        match database_id {
            crate::MAIN_DB_ID => self.with_schema_mut(f),
            crate::TEMP_DB_ID => {
                // The temp database is connection-local, no other connection can
                // reference its schema, so we can mutate it directly without cloning
                // into `database_schemas`.
                let temp_db_guard = self.temp.database.read();
                let temp_db = temp_db_guard
                    .as_ref()
                    .expect("temp database should be initialized before schema mutation");
                let mut schema_guard = temp_db.db.schema.lock();
                let schema = Schema::try_make_mut(&mut schema_guard)?;
                let result = f(schema);
                self.bump_prepare_context_generation();
                Ok(result)
            }
            _ => {
                // For attached databases, update a connection-local copy of the schema.
                // We don't update the shared db.schema until after the WAL commit, so
                // other connections won't see uncommitted schema changes (which would
                // cause SchemaUpdated mismatches).
                let mut schemas = self.database_schemas.write();
                let schema_arc = schemas.entry(database_id).or_insert_with(|| {
                    let attached_dbs = self.attached_databases.read();
                    let entry = attached_dbs
                        .index_to_data
                        .get(&database_id)
                        .expect("Database ID should be valid");
                    let schema = entry.db.schema.lock().clone();
                    schema
                });
                let schema = Schema::try_make_mut(schema_arc)?;
                let result = f(schema);
                self.bump_prepare_context_generation();
                Ok(result)
            }
        }
    }

    pub fn is_db_initialized(&self) -> bool {
        self.db.initialized() || self.versioned.is_some()
    }

    pub(crate) fn get_pager_from_database_index(&self, index: &usize) -> Result<Arc<Pager>> {
        match *index {
            crate::MAIN_DB_ID => Ok(self.pager.load().clone()),
            crate::TEMP_DB_ID => {
                // Lazily initialize the temp database if it hasn't been created yet.
                if self.temp.database.read().is_none() {
                    self.ensure_temp_database()?;
                }
                Ok(self
                    .temp
                    .database
                    .read()
                    .as_ref()
                    .map(|temp_db| temp_db.pager.clone())
                    .expect("temp database should be initialized after ensure_temp_database"))
            }
            _ => self
                .attached_databases
                .read()
                .get_pager_by_index(index)
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "database index {index} is missing from the attached catalog"
                    ))
                }),
        }
    }

    /// Get the database name for a given database index.
    /// Returns "main" for index 0, "temp" for index 1, and the alias for attached databases.
    pub(crate) fn get_database_name_by_index(&self, index: usize) -> Option<String> {
        match index {
            MAIN_DB_ID => Some("main".to_string()),
            TEMP_DB_ID => Some("temp".to_string()),
            _ => self.attached_databases.read().get_name_by_index(index),
        }
    }

    /// The name of the database at `index` as its dialect declares it: an attached database's
    /// as ATTACH gave it (PostgreSQL 19 keeping a quoted name's case), else `main` or `temp`.
    pub(crate) fn get_declared_database_name_by_index(&self, index: usize) -> Option<String> {
        match index {
            MAIN_DB_ID | TEMP_DB_ID => self.get_database_name_by_index(index),
            _ => self
                .attached_databases
                .read()
                .get_declared_name_by_index(index),
        }
    }

    /// Get the database id for a schema name ("main", "temp", or an attached db alias).
    pub(crate) fn get_database_id_by_name(&self, name: &str) -> Result<usize> {
        let normalized: String = crate::util::normalize_ident(name);
        match normalized.as_str() {
            "main" => Ok(MAIN_DB_ID),
            "temp" => Ok(TEMP_DB_ID),
            _ => self
                .attached_databases
                .read()
                .get_database_by_name(&normalized)
                .map(|(idx, _)| idx)
                .ok_or_else(|| LimboError::InvalidArgument(format!("no such database: {name}"))),
        }
    }

    /// Get the Database object for a given database id.
    pub(crate) fn get_source_database(&self, database_id: usize) -> Arc<Database> {
        match database_id {
            MAIN_DB_ID => self.db.clone(),
            TEMP_DB_ID => self
                .temp
                .database
                .read()
                .as_ref()
                .map(|temp_db| temp_db.db.clone())
                .unwrap_or_else(|| self.db.clone()),
            _ => self
                .attached_databases
                .read()
                .get_database_by_index(database_id)
                .expect("database index should be valid"),
        }
    }

    pub(crate) fn is_attached(&self, alias: &str) -> bool {
        self.attached_databases
            .read()
            .name_to_index
            .contains_key(&crate::util::normalize_ident(alias))
    }

    /// Returns the reserved-space value inherited from the main connection's pager.
    /// (This reads the main database pager, not the pager of db to be attached)
    fn inherited_reserved_space_for_fresh_attach(&self) -> u8 {
        let pager = self.pager.load();
        pager
            .get_reserved_space()
            .unwrap_or_else(|| pager.io_ctx.read().get_reserved_space_bytes())
    }

    /// Returns the minimum reserved space required by the attached pager's own IO context.
    /// This is used as a floor so inherited or explicit values cannot undercut the attached DB.
    fn minimum_reserved_space_for_fresh_attach(pager: &Pager) -> u8 {
        pager
            .get_reserved_space()
            .unwrap_or(0)
            .max(pager.io_ctx.read().get_reserved_space_bytes())
    }

    fn database_has_existing_wal_state(db: &Database) -> bool {
        let shared_wal = db.shared_wal.current().read();
        shared_wal.page_size() != 0 || shared_wal.last_checksum_and_max_frame().1 != 0
    }

    fn install_database_wal_on_pager(db: &Arc<Database>, pager: &mut Arc<Pager>) {
        let shared_wal = db.shared_wal.clone();
        let last_checksum_and_max_frame = shared_wal.current().read().last_checksum_and_max_frame();
        let wal = Arc::new(crate::storage::wal::WalFile::new(
            db.io.clone(),
            shared_wal,
            last_checksum_and_max_frame,
            db.buffer_pool.clone(),
        ));

        let pager = Arc::get_mut(pager)
            .expect("fresh attached pager must not be shared before bootstrap or publication");
        pager.set_wal(wal);
    }

    fn set_mvcc_journal_mode_fresh_db(pager: &Pager) -> Result<()> {
        turso_assert!(!pager.db_initialized());
        pager.set_initial_journal_version(crate::storage::sqlite3_ondisk::Version::Mvcc)
    }

    fn validate_attach_target(db: &Database, is_fresh: bool, alias: &str) -> Result<()> {
        if is_fresh && Self::database_has_existing_wal_state(db) {
            return Err(LimboError::InvalidArgument(format!(
                "cannot attach database '{alias}': main database file is uninitialized but WAL state exists"
            )));
        }

        if is_fresh && db.is_readonly() {
            return Err(LimboError::InvalidArgument(format!(
                "cannot attach database '{alias}': fresh read-only databases cannot be initialized during attach"
            )));
        }
        Ok(())
    }

    fn apply_page_layout_to_fresh_attach_db(
        &self,
        alias: &str,
        attached_db_pager: &Pager,
        reserved_space: Option<u8>,
    ) -> Result<()> {
        let target_page_size = self.get_page_size();
        let attached_min_reserved_space =
            Self::minimum_reserved_space_for_fresh_attach(attached_db_pager);
        let target_reserved_space = match reserved_space {
            Some(space) => {
                // this happens reserved_space is explicitly passed along with encryption or checksum
                if space < attached_min_reserved_space {
                    return Err(LimboError::InvalidArgument(format!(
                        "cannot attach database '{alias}': reserved space {space} is smaller than attached database minimum {attached_min_reserved_space}"
                    )));
                }
                Some(space)
            }
            None => Some(
                self.inherited_reserved_space_for_fresh_attach()
                    .max(attached_min_reserved_space),
            ),
        };

        attached_db_pager.set_initial_page_size(target_page_size)?;
        if let Some(reserved_space) = target_reserved_space {
            attached_db_pager.set_reserved_space_bytes(reserved_space);
        }
        Ok(())
    }

    fn reject_initialized_attach_mismatches(
        &self,
        alias: &str,
        db: &Database,
        pager: &Pager,
    ) -> Result<()> {
        // Reject incompatible journal modes for initialized attached databases:
        // we cannot silently convert the header (the user may have attached read-only).
        if self.mvcc_enabled() != db.mvcc_enabled() {
            let main_mode = if self.mvcc_enabled() { "MVCC" } else { "WAL" };
            let attached_mode = if db.mvcc_enabled() { "MVCC" } else { "WAL" };
            return Err(LimboError::InvalidArgument(format!(
                "cannot attach database '{alias}': main database uses {main_mode} journal mode \
                 but attached database uses {attached_mode}. Both must use the same journal mode."
            )));
        }

        // Reject mismatched page sizes: ephemeral tables and cross-database
        // operations assume a uniform page size across all attached databases.
        let main_pager = self.pager.load();
        if let (Some(main_ps), Some(attached_ps)) =
            (main_pager.get_page_size(), pager.get_page_size())
        {
            if main_ps != attached_ps {
                return Err(LimboError::InvalidArgument(format!(
                    "cannot attach database '{alias}': page size mismatch \
                     (main={main_ps:?}, attached={attached_ps:?})"
                )));
            }
        }

        Ok(())
    }

    fn reject_unsupported_fresh_mvcc_attach_durable_storage(
        &self,
        alias: &str,
        db: &Database,
        attached_is_fresh: bool,
    ) -> Result<()> {
        if attached_is_fresh
            && self.mvcc_enabled()
            && self.db.durable_storage.is_some()
            && db.durable_storage.is_none()
        {
            return Err(LimboError::InvalidArgument(format!(
                "cannot attach database '{alias}': fresh MVCC attach does not support inheriting custom durable storage"
            )));
        }

        Ok(())
    }

    /// Attach a database file with the given alias name
    #[cfg(not(feature = "fs"))]
    pub(crate) fn attach_database(
        &self,
        _path: &str,
        _alias: &str,
        _state: &mut AttachDatabaseState,
    ) -> IOResultOr<()> {
        Err(LimboError::InvalidArgument(
            "attach not available in this build (no-fs)".to_string(),
        ))
    }

    #[cfg(not(feature = "fs"))]
    pub(crate) fn attach_database_with_config(
        &self,
        _path: &str,
        _alias: &str,
        _reserved_space: Option<u8>,
        _state: &mut AttachDatabaseState,
    ) -> IOResultOr<()> {
        // File-backed ATTACH is unavailable without `fs`, so pre-initialization
        // page-layout overrides are also unsupported in this build.
        self.attach_database(_path, _alias, _state)
    }

    /// Attach a database file with the given alias name
    #[cfg(feature = "fs")]
    pub(crate) fn attach_database(
        &self,
        path: &str,
        alias: &str,
        state: &mut AttachDatabaseState,
    ) -> IOResultOr<()> {
        self.attach_database_with_config(path, alias, None, state)
    }

    /// Attach a database file with an optional pre-initialization reserved-space override.
    #[cfg(feature = "fs")]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn attach_database_with_config(
        &self,
        path: &str,
        alias: &str,
        reserved_space: Option<u8>,
        state: &mut AttachDatabaseState,
    ) -> IOResultOr<()> {
        loop {
            match state {
                AttachDatabaseState::Start => {
                    if self.is_closed() {
                        return Err(
                            LimboError::InternalError("Connection closed".to_string()).into()
                        );
                    }
                    if self
                        .versioned
                        .as_ref()
                        .is_some_and(|s| s.is_read_only_snap_pinned())
                    {
                        return Err(LimboError::ReadOnly.into());
                    }

                    if self.is_attached(alias) {
                        return Err(LimboError::InvalidArgument(format!(
                            "database {alias} is already in use"
                        ))
                        .into());
                    }

                    if alias.eq_ignore_ascii_case("main") || alias.eq_ignore_ascii_case("temp") {
                        return Err(LimboError::InvalidArgument(format!(
                            "reserved name {alias} is already in use"
                        ))
                        .into());
                    }
                    if self.pager.load().has_external_page_codec() {
                        return Err(LimboError::InvalidArgument(
                            "ATTACH is unsupported for connections using an external page codec"
                                .to_string(),
                        )
                        .into());
                    }

                    let db_opts = DatabaseOpts::new()
                        .with_views(self.db.experimental_views_enabled())
                        .with_custom_types(self.db.experimental_custom_types_enabled())
                        .with_index_method(self.db.experimental_index_method_enabled())
                        .with_vacuum(self.db.experimental_vacuum_enabled())
                        .with_generated_columns(self.db.experimental_generated_columns_enabled())
                        .with_without_rowid(self.db.experimental_without_rowid_enabled());
                    let is_memory_db = is_memory_like(path);
                    let io: Arc<dyn IO> = if is_memory_db {
                        Arc::new(MemoryIO::new())
                    } else if self.db.is_in_memory_db() {
                        Database::io_for_path(path)?
                    } else {
                        self.db.io.clone()
                    };
                    let main_db_flags = self.db.open_flags;
                    let versioned_memory =
                        self.versioned.as_ref().map(|s| s.storage().memory_source());
                    let (db, encryption_opts) = Self::from_uri_attached(
                        path,
                        db_opts,
                        main_db_flags,
                        io,
                        self.db.dialect(),
                        versioned_memory,
                    )?;
                    let attached_is_fresh = !db.initialized();
                    if !is_memory_db {
                        Self::validate_attach_target(&db, attached_is_fresh, alias)?;
                    }
                    self.reject_unsupported_fresh_mvcc_attach_durable_storage(
                        alias,
                        &db,
                        attached_is_fresh,
                    )?;

                    let encryption_key = if let Some(ref enc) = encryption_opts {
                        Some(EncryptionKey::from_hex_string(&enc.hexkey)?)
                    } else {
                        None
                    };

                    *state = AttachDatabaseState::Init(Box::new(AttachDatabaseInitState {
                        alias: alias.to_string(),
                        reserved_space,
                        db,
                        attached_is_fresh,
                        encryption_key,
                        init_st: crate::InitState::default(),
                    }));
                }
                AttachDatabaseState::Init(init) => {
                    let mut pager = Arc::new(crate::return_if_io!(init.db._init_nonblock(
                        &mut init.init_st,
                        init.encryption_key.as_ref(),
                        None,
                    )));

                    if !init.attached_is_fresh {
                        self.reject_initialized_attach_mismatches(&init.alias, &init.db, &pager)?;
                        *state = AttachDatabaseState::Publish {
                            alias: init.alias.clone(),
                            db: init.db.clone(),
                            pager,
                        };
                        continue;
                    }

                    self.apply_page_layout_to_fresh_attach_db(
                        &init.alias,
                        &pager,
                        init.reserved_space,
                    )?;

                    if self.mvcc_enabled() && !init.db.mvcc_enabled() {
                        Self::set_mvcc_journal_mode_fresh_db(&pager)?;
                        Self::install_database_wal_on_pager(&init.db, &mut pager);
                        let enc_ctx = pager.io_ctx.read().encryption_context().cloned();
                        let mv_store = journal_mode::open_mv_store(
                            init.db.io.clone(),
                            &init.db.path,
                            init.db.open_flags,
                            init.db.durable_storage.clone(),
                            enc_ctx,
                            init.db.allocators.mv_store.clone(),
                            init.db.experimental_mvcc_passive_checkpoint_enabled(),
                        )?;
                        init.db.mv_store.store(Some(mv_store));
                        *state = AttachDatabaseState::Bootstrap(Box::new(
                            AttachDatabaseBootstrapState {
                                alias: init.alias.clone(),
                                db: init.db.clone(),
                                pager,
                                encryption_key: init.encryption_key.take(),
                                bootstrap_conn: None,
                                bootstrap_st: crate::mvcc::database::BootstrapState::default(),
                            },
                        ));
                    } else {
                        *state = AttachDatabaseState::Publish {
                            alias: init.alias.clone(),
                            db: init.db.clone(),
                            pager,
                        };
                    }
                }
                AttachDatabaseState::Bootstrap(bootstrap) => {
                    if bootstrap.bootstrap_conn.is_none() {
                        let default_cache_size = match bootstrap
                            .pager
                            .with_header(|header| header.default_page_cache_size)
                        {
                            Ok(IOResult::Done(default_cache_size)) => default_cache_size.get(),
                            Ok(IOResult::IO(io)) => return Ok(IOResult::IO(io)),
                            Err(_) => 0,
                        };
                        bootstrap.bootstrap_conn =
                            Some(bootstrap.db._connect_with_pager_and_default_cache_size(
                                true,
                                bootstrap.pager.clone(),
                                bootstrap.encryption_key.take(),
                                default_cache_size,
                            )?);
                    }

                    let mv_store_guard = bootstrap.db.get_mv_store();
                    let Some(mv_store) = mv_store_guard.as_ref() else {
                        return Err(LimboError::InternalError(
                            "fresh MVCC attach missing MV store".to_string(),
                        )
                        .into());
                    };
                    crate::return_if_io!(mv_store.bootstrap_nonblock(
                        bootstrap
                            .bootstrap_conn
                            .as_ref()
                            .expect("bootstrap connection initialized above"),
                        &mut bootstrap.bootstrap_st,
                    ));

                    *state = AttachDatabaseState::Publish {
                        alias: bootstrap.alias.clone(),
                        db: bootstrap.db.clone(),
                        pager: bootstrap.pager.clone(),
                    };
                }
                AttachDatabaseState::Publish { alias, db, pager } => {
                    // Amphora (G7 step 2, `AC-NS.2.1`): with the main database's trees on the
                    // versioned storage, the attached database's go on its own (made, or
                    // recovered from beside its file with the schema it holds), before any
                    // statement reads them.
                    let switch = match self.versioned.as_ref() {
                        Some(main_switch) => db
                            .attached_versioned_storage(
                                pager.clone(),
                                Some(main_switch.storage().memory_source()),
                            )?
                            .map(|s| Arc::new(crate::storage::versioned::switch::Switch::new(s))),
                        None => None,
                    };
                    self.has_non_main_pagers.store(true, Ordering::Release);
                    self.attached_databases.write().insert(
                        alias.as_str(),
                        db.clone(),
                        pager.clone(),
                    );
                    if let Some(switch) = switch {
                        let index = self
                            .attached_databases
                            .read()
                            .name_to_index
                            .get(&crate::util::normalize_ident(alias))
                            .copied();
                        if let Some(index) = index {
                            self.versioned_attached.write().insert(index, switch);
                        }
                    }
                    self.bump_prepare_context_generation();
                    *state = AttachDatabaseState::Done;
                    return Ok(IOResult::Done(()));
                }
                AttachDatabaseState::Done => {
                    return Err(LimboError::InternalError(
                        "attach_database called after completion".to_string(),
                    )
                    .into());
                }
            }
        }
    }

    // Detach a database by alias name
    pub(crate) fn detach_database(&self, alias: &str) -> Result<()> {
        if self.is_closed() {
            return Err(LimboError::InternalError("Connection closed".to_string()));
        }
        if self
            .versioned
            .as_ref()
            .is_some_and(|s| s.is_read_only_snap_pinned())
        {
            return Err(LimboError::ReadOnly);
        }

        // SQLite 3.54.1 (`detachFunc`) looks only among the open databases, which an unused
        // `temp` is not.
        if alias.eq_ignore_ascii_case("temp") && self.temp.database.read().is_none() {
            return Err(LimboError::InvalidArgument(format!(
                "no such database: {alias}"
            )));
        }
        if alias.eq_ignore_ascii_case("main") || alias.eq_ignore_ascii_case("temp") {
            return Err(LimboError::InvalidArgument(format!(
                "cannot detach database: {alias}"
            )));
        }

        // Look up the database index first, then rollback any MVCC transaction
        // *before* removing the database from the catalog.  mv_store_for_db
        // and get_pager_from_database_index read `attached_databases`, so we
        // must not hold the write lock during the rollback.
        let database_id = {
            let attached_dbs = self.attached_databases.read();
            match attached_dbs.get_database_by_name(alias) {
                Some((id, _)) => id,
                None => {
                    return Err(LimboError::InvalidArgument(format!(
                        "no such database: {alias}"
                    )));
                }
            }
        };

        // Rollback any active transaction on this database before detaching.
        // After the Database is removed from the catalog, the MvStore / Pager
        // become unreachable and the transaction would leak forever.
        let pager = self
            .get_pager_from_database_index(&database_id)
            .expect("attached database should always have a pager");

        if pager.holds_read_lock() || pager.holds_write_lock() {
            return Err(LimboError::InvalidArgument(format!(
                "database {alias} is locked"
            )));
        }
        // Amphora (G7 step 2, `AC-NS.2.1`): its versioned storage goes with it; a transaction
        // that wrote there holds it, as the pager's write lock does. Commits made at
        // `PRAGMA <alias>.synchronous = OFF` are synced before detaching so a clean DETACH loses
        // none; a sync error keeps the database attached and returns the error.
        let versioned_switch = self.versioned_attached.read().get(&database_id).cloned();
        if let Some(switch) = versioned_switch {
            if switch.wrote() {
                return Err(LimboError::InvalidArgument(format!(
                    "database {alias} is locked"
                )));
            }
            switch.sync()?;
            let removed = self.versioned_attached.write().remove(&database_id);
            if let Some(removed) = removed {
                removed.finish(true)?;
            }
        }

        if let Some((tx_id, _mode)) = self.get_mv_tx_for_db(database_id) {
            if let Some(mv_store) = self.mv_store_for_db(database_id) {
                mv_store.rollback_tx(tx_id, pager.clone(), self, database_id);
                pager.end_read_tx();
            }
            self.set_mv_tx_for_db(database_id, None);
        } else {
            // Non-MVCC attached DB (e.g. :memory:) — rollback WAL state.
            pager.rollback_attached();
        }

        // Remove from catalog. The write lock must be released before
        // acquiring database_schemas.write() to maintain consistent lock
        // ordering (attached_databases before database_schemas).
        {
            let mut attached_dbs = self.attached_databases.write();
            attached_dbs.remove(alias);
        }

        // Invalidate the cached schema for this database index so that a future
        // ATTACH reusing the same index won't see stale schema entries.
        self.database_schemas.write().remove(&database_id);
        self.bump_prepare_context_generation();

        Ok(())
    }

    /// List all attached database aliases
    pub fn list_attached_databases(&self) -> Vec<String> {
        self.attached_databases
            .read()
            .name_to_index
            .keys()
            .cloned()
            .collect()
    }

    /// Invoke `f` with a slice of all non-main database (index, pager) pairs
    /// (temp + attached).The internal locks are released before `f` runs, which also
    /// makes it safe for `f` to call back into the connection (e.g. `mv_store_for_db`,
    /// which re-reads the attached-database catalog).
    #[inline(always)]
    pub(crate) fn with_all_attached_pagers_with_index<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&[(usize, Arc<Pager>)]) -> R,
    {
        return if !self.has_non_main_pagers.load(Ordering::Acquire) {
            f(&[])
        } else {
            attach_all_pagers_cold(self, f)
        };

        #[inline(never)]
        fn attach_all_pagers_cold<F, R>(conn: &Connection, f: F) -> R
        where
            F: FnOnce(&[(usize, Arc<Pager>)]) -> R,
        {
            let mut pagers: SmallVec<[(usize, Arc<Pager>); 8]> = SmallVec::new();
            if let Some(temp_db) = conn.temp.database.read().as_ref() {
                pagers.push((crate::TEMP_DB_ID, temp_db.pager.clone()));
            }
            {
                let catalog = conn.attached_databases.read();
                for (&idx, entry) in catalog.index_to_data.iter() {
                    pagers.push((idx, entry.pager.clone()));
                }
            }
            f(&pagers)
        }
    }

    pub(crate) fn database_schemas(&self) -> &RwLock<HashMap<usize, Arc<Schema>>> {
        &self.database_schemas
    }

    pub(crate) fn effective_database_schemas(&self) -> &RwLock<HashMap<usize, Arc<Schema>>> {
        if self
            .versioned
            .as_ref()
            .is_some_and(|s| s.is_read_only_snap_pinned())
            && self.has_non_main_pagers.load(Ordering::Acquire)
            && !self.pinned_attached_schemas.read().is_empty()
        {
            &self.pinned_attached_schemas
        } else {
            &self.database_schemas
        }
    }

    fn cached_non_main_schema(&self, database_id: usize) -> Arc<Schema> {
        turso_assert_ne!(database_id, crate::MAIN_DB_ID);
        // TEMP is the sole source-of-truth path: writes go directly to
        // `temp_db.db.schema` (see `with_database_schema_mut`), so skip
        // `database_schemas` entirely to avoid stale reads.
        if database_id == crate::TEMP_DB_ID {
            return self
                .temp
                .database
                .read()
                .as_ref()
                .map(|temp_db| temp_db.db.schema.lock().clone())
                .unwrap_or_else(|| self.empty_temp_schema());
        }
        if self
            .versioned
            .as_ref()
            .is_some_and(|s| s.is_read_only_snap_pinned())
        {
            if let Some(schema) = self
                .pinned_attached_schemas
                .read()
                .get(&database_id)
                .cloned()
            {
                return schema;
            }
        }
        if let Some(schema) = self.database_schemas.read().get(&database_id).cloned() {
            return schema;
        }

        let attached_dbs = self.attached_databases.read();
        let entry = attached_dbs
            .index_to_data
            .get(&database_id)
            .expect("Database ID should be valid after resolve_database_id");
        let schema = entry.db.schema.lock().clone();
        schema
    }

    /// Publish a connection-local non-main schema after commit.
    ///
    /// TEMP is not staged in `database_schemas` — writes go directly to
    /// `temp_db.db.schema` via `with_database_schema_mut`, so there is
    /// nothing to publish here. Attached databases still stage mutations
    /// in `database_schemas` so other connections don't see uncommitted
    /// DDL; those get published to the shared `db.schema` on commit.
    pub(crate) fn publish_database_schema(&self, database_id: usize) {
        if database_id == crate::TEMP_DB_ID {
            return;
        }
        let mut schemas = self.database_schemas.write();
        if let Some(local_schema) = schemas.remove(&database_id) {
            let attached_dbs = self.attached_databases.read();
            if let Some(entry) = attached_dbs.index_to_data.get(&database_id) {
                *entry.db.schema.lock() = local_schema;
            }
            self.bump_prepare_context_generation();
        }
    }

    pub(crate) fn attached_databases(&self) -> &RwLock<DatabaseCatalog> {
        &self.attached_databases
    }

    /// Access schema for a database using a closure pattern to avoid cloning
    pub(crate) fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
        match database_id {
            crate::MAIN_DB_ID => {
                let schema = self.schema.read();
                f(&schema)
            }
            _ => {
                let schema = self.cached_non_main_schema(database_id);
                f(&schema)
            }
        }
    }

    /// Clone the shared schema for `database_id`, bypassing the connection-local cache.
    ///
    /// Panics if `database_id` is neither main nor an attached database.
    pub(crate) fn clone_shared_schema(&self, database_id: usize) -> Arc<Schema> {
        if database_id == crate::MAIN_DB_ID {
            self.db.clone_schema()
        } else {
            let attached_databases = self.attached_databases.read();
            let entry = attached_databases
                .index_to_data
                .get(&database_id)
                .expect("shared schema requested for unknown attached database");
            entry.db.clone_schema()
        }
    }

    // Get the canonical path for a database given its Database object
    fn get_canonical_path_for_database(db: &Database) -> String {
        if db.is_in_memory_db() {
            // For in-memory databases, SQLite shows empty string
            String::new()
        } else {
            // For file databases, try to show the full absolute path if that doesn't fail
            match std::fs::canonicalize(&db.path) {
                Ok(abs_path) => abs_path.to_string_lossy().to_string(),
                Err(_) => db.path.to_string(),
            }
        }
    }

    /// Every database (main, temp once it exists, then attached ones in the order they were
    /// attached) as `(database index, name, file path)`.
    pub fn list_all_databases(&self) -> Vec<(usize, String, String)> {
        let mut databases = Vec::new();

        // Add main database (always seq=0, name="main")
        let main_path = Self::get_canonical_path_for_database(&self.db);
        databases.push((MAIN_DB_ID, "main".to_string(), main_path));

        // SQLite only exposes the temp schema in database_list after it has
        // been initialized, and reports an empty path rather than the backing
        // temp filename.
        if self.temp.database.read().is_some() {
            databases.push((crate::TEMP_DB_ID, "temp".to_string(), String::new()));
        }

        // Attached databases in attachment order, each under the name ATTACH gave it, as SQLite
        // 3.54.1 lists them.
        let attached_dbs = self.attached_databases.read();
        for &index in attached_dbs.indexes_in_attach_order() {
            let Some(entry) = attached_dbs.index_to_data.get(&index) else {
                continue;
            };
            databases.push((
                index,
                entry.name.clone(),
                Self::get_canonical_path_for_database(&entry.db),
            ));
        }
        databases
    }

    pub fn get_pager(&self) -> Arc<Pager> {
        self.pager.load().clone()
    }

    pub fn get_query_only(&self) -> bool {
        self.is_query_only()
    }

    /// `sqlite3_db_config(db, SQLITE_DBCONFIG_FP_DIGITS, n, &out)`: "The first argument is a small
    /// integer, between 3 and 23, or zero. The FP_DIGITS setting is changed to that small integer, or
    /// left unaltered if the first argument is zero or out of range." Returns the setting "after
    /// possibly being modified by the first arguments". The default is 17.
    pub fn db_config_fp_digits(&self, n: i32) -> u8 {
        if let Some(digits) = crate::numeric::fp::FpDigits::new(n) {
            self.fp_digits.store(digits.get(), Ordering::Relaxed);
        }
        self.fp_digits.load(Ordering::Relaxed)
    }

    /// The digits a statement on this connection writes a REAL as text with.
    pub(crate) fn fp_digits(&self) -> crate::numeric::fp::FpDigits {
        crate::numeric::fp::FpDigits::new(i32::from(self.fp_digits.load(Ordering::Relaxed)))
            .unwrap_or(crate::numeric::fp::FpDigits::DEFAULT)
    }

    pub fn set_query_only(&self, value: bool) {
        self.query_only.store(value, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    /// Amphora: count the rows each table access and join of a statement prepared from now on
    /// gives, read back with `Statement::row_counts` (`vdbe/row_counts.rs`). Off by default.
    pub fn set_row_counters(&self, value: bool) {
        self.row_counters.store(value, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    pub(crate) fn row_counters(&self) -> bool {
        self.row_counters.load(Ordering::SeqCst)
    }

    /// Amphora (PL.12): what this connection's prepared statements plan each run with, read as
    /// each run starts: custom plans while they pay for their planning, then the generic one
    /// ([crate::PlanCacheMode::Auto], the default), or always one of them.
    pub fn set_plan_cache_mode(&self, mode: crate::PlanCacheMode) {
        self.plan_cache_mode.store(mode.to_u8(), Ordering::Relaxed);
    }

    /// Amphora (PL.9): rows inserted less rows deleted in `table` (its schema name) since ANALYZE
    /// last counted it, as the planner's row count adds them.
    pub fn changes_since_analyze(&self, table: &str) -> i64 {
        self.db.row_changes.changed_since_analyze(table)
    }

    /// Amphora (PL.9, T-PL.9.2): how many finished writes have added their rows to a table's count
    /// since the database opened: the write path's whole overhead, one atomic add each.
    pub fn row_change_folds(&self) -> u64 {
        self.db.row_changes.folds()
    }

    pub fn plan_cache_mode(&self) -> crate::PlanCacheMode {
        crate::PlanCacheMode::from_u8(self.plan_cache_mode.load(Ordering::Relaxed))
    }

    pub fn set_vdbe_trace(&self, value: bool) {
        self.vdbe_trace.store(value, Ordering::SeqCst);
    }

    pub fn get_vdbe_trace(&self) -> bool {
        self.vdbe_trace.load(Ordering::SeqCst)
    }

    pub fn get_dml_require_where(&self) -> bool {
        self.dml_require_where.load(Ordering::SeqCst)
    }

    pub fn get_fts_merge_threshold(&self) -> i64 {
        self.fts_merge_threshold.load(Ordering::SeqCst)
    }

    pub fn set_fts_merge_threshold(&self, value: i64) {
        self.fts_merge_threshold.store(value, Ordering::SeqCst);
    }

    pub fn set_dml_require_where(&self, value: bool) {
        self.dml_require_where.store(value, Ordering::SeqCst);
    }

    pub fn get_count_changes(&self) -> bool {
        self.count_changes.load(Ordering::SeqCst)
    }

    pub fn set_count_changes(&self, value: bool) {
        self.count_changes.store(value, Ordering::SeqCst);
    }

    pub fn get_dqs_dml(&self) -> bool {
        self.dqs_dml.load(Ordering::SeqCst)
    }

    pub fn set_dqs_dml(&self, value: bool) {
        self.dqs_dml.store(value, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    pub fn get_full_column_names(&self) -> bool {
        self.full_column_names.load(Ordering::SeqCst)
    }

    pub fn set_full_column_names(&self, value: bool) {
        self.full_column_names.store(value, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    pub fn get_short_column_names(&self) -> bool {
        self.short_column_names.load(Ordering::SeqCst)
    }

    pub fn set_short_column_names(&self, value: bool) {
        self.short_column_names.store(value, Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    pub fn get_sync_mode(&self) -> SyncMode {
        self.sync_mode.get()
    }

    pub fn set_sync_mode(&self, mode: SyncMode) {
        self.sync_mode.set(mode);
        self.sync_versioned(MAIN_DB_ID, mode);
        self.bump_prepare_context_generation();
    }

    /// Amphora: the versioned storage of the database at `database_id` ends its transactions
    /// durable before they return unless the database's `PRAGMA synchronous` is OFF.
    fn sync_versioned(&self, database_id: usize, mode: SyncMode) {
        if let Some(switch) = self.versioned_for(database_id) {
            switch.set_durable(mode != SyncMode::Off);
        }
    }

    pub(crate) fn get_sync_mode_for_database(&self, database_id: usize) -> Result<SyncMode> {
        match database_id {
            MAIN_DB_ID => Ok(self.get_sync_mode()),
            TEMP_DB_ID => Ok(SyncMode::Off),
            _ => self
                .attached_databases
                .read()
                .index_to_data
                .get(&database_id)
                .map(|entry| entry.sync_mode)
                .ok_or_else(|| {
                    LimboError::InternalError(format!(
                        "database index {database_id} is missing from the attached catalog"
                    ))
                }),
        }
    }

    pub(crate) fn set_sync_mode_for_database(
        &self,
        database_id: usize,
        mode: SyncMode,
    ) -> Result<()> {
        match database_id {
            MAIN_DB_ID => self.sync_mode.set(mode),
            // SQLite fixes temp databases at synchronous=OFF.
            TEMP_DB_ID => return Ok(()),
            _ => {
                let mut attached_databases = self.attached_databases.write();
                let entry = attached_databases
                    .index_to_data
                    .get_mut(&database_id)
                    .ok_or_else(|| {
                        LimboError::InternalError(format!(
                            "database index {database_id} is missing from the attached catalog"
                        ))
                    })?;
                entry.sync_mode = mode;
            }
        }
        self.sync_versioned(database_id, mode);
        self.bump_prepare_context_generation();
        Ok(())
    }

    pub fn get_temp_store(&self) -> crate::TempStore {
        self.temp_store.get()
    }

    pub fn set_temp_store(&self, value: crate::TempStore) {
        if self.temp_store.get() == value {
            return;
        }
        self.reset_temp_database();
        self.temp_store.set(value);
        self.bump_prepare_context_generation();
    }

    /// Find a sequence by name, supporting optional schema qualification.
    ///
    /// - `"my_seq"` → searches main database only
    /// - `"aux.my_seq"` → searches the attached database named `aux`
    pub fn find_sequence(&self, name: &str) -> Result<Arc<crate::schema::Sequence>> {
        let (db_id, seq_name) = if let Some((schema, seq)) = name.split_once('.') {
            let db_id = self.get_database_id_by_name(schema)?;
            (db_id, crate::util::normalize_ident(seq))
        } else {
            (MAIN_DB_ID, crate::util::normalize_ident(name))
        };

        self.with_schema(db_id, |schema| {
            schema.get_sequence(&seq_name).map(Arc::clone)
        })
        .ok_or_else(|| LimboError::ParseError(format!("sequence \"{name}\" does not exist")))
    }

    /// Record that this connection has seen a value from the named sequence (for currval).
    pub fn set_sequence_currval(&self, name: &str, value: i64) {
        let normalized = crate::util::normalize_ident(name);
        self.sequence_currvals.write().insert(normalized, value);
    }

    /// Get the last value returned by nextval/setval for the named sequence on this connection.
    pub fn get_sequence_currval(&self, name: &str) -> Option<i64> {
        let normalized = crate::util::normalize_ident(name);
        self.sequence_currvals.read().get(&normalized).copied()
    }

    /// Drop this connection's currval entry for a sequence. Called on DROP
    /// SEQUENCE (and implicit drops via DROP TABLE on AUTOINCREMENT) so that
    /// a subsequent `CREATE SEQUENCE <same-name>` does not silently inherit
    /// the stale per-session currval from the prior sequence — `currval()`
    /// on the fresh sequence must error with "not yet defined in this
    /// session" until a nextval/setval establishes it.
    pub fn clear_sequence_currval(&self, name: &str) {
        let normalized = crate::util::normalize_ident(name);
        self.sequence_currvals.write().remove(&normalized);
    }

    /// Total times this connection's autonomous sequence inner-tx ran into
    /// a transient conflict (`WriteWriteConflict` / `BusySnapshot` /
    /// `Conflict(_)`) and was retried by `op_sequence_commit_inner_tx`.
    /// A non-CYCLE nextval on a non-contended seq must keep this at zero —
    /// the regression test for "no inline backing-table compaction"
    /// asserts the delta is 0 across the concurrent-nextval scenario.
    pub fn sequence_inner_retries(&self) -> u64 {
        self.sequence_inner_retries
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Reset the inner-tx retry counter. Test-only helper so a setup
    /// phase (priming the backing table, etc.) doesn't pollute the
    /// counter the assertion phase observes.
    #[doc(hidden)]
    pub fn reset_sequence_inner_retries(&self) {
        self.sequence_inner_retries
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Bootstrap-time sequence descriptor loader. Used by MVCC bootstrap
    /// after log recovery: walks `__turso_internal_seq_*` tables and registers
    /// a pure descriptor for each into the active schema. No atomic state is
    /// seeded — the runtime watermark is always read from disk by
    /// nextval/setval.
    ///
    /// Non-blocking: driven by the bootstrap state machine via `return_if_io!`,
    /// so the per-backing-table descriptor read yields IO rather than pumping
    /// `io.step()`. Re-entrant — the worklist and in-flight read live in
    /// `state`.
    pub(crate) fn load_sequence_descriptors_via_sql_nonblock(
        self: &Arc<Connection>,
        state: &mut LoadSequenceDescriptorsState,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        loop {
            match state {
                LoadSequenceDescriptorsState::Start => {
                    // Walk schema.tables in-memory rather than issuing a SELECT
                    // against sqlite_master — avoids the side-effects of running
                    // a fresh statement here, which can leave the connection's
                    // mv_tx in a non-exclusive state and cause the next DDL to
                    // trip the exclusive-tx guard in op_open_write.
                    let pending =
                        self.with_schema(MAIN_DB_ID, |s| s.sequence_backing_table_names());
                    *state = LoadSequenceDescriptorsState::Reading {
                        pending,
                        idx: 0,
                        stmt: None,
                        meta: None,
                        seq: None,
                        watermark_stmt: None,
                        watermark_row: None,
                    };
                }
                LoadSequenceDescriptorsState::Reading {
                    pending,
                    idx,
                    stmt,
                    meta,
                    seq,
                    watermark_stmt,
                    watermark_row,
                } => loop {
                    let entry = {
                        if *idx >= pending.len() {
                            return Ok(IOResult::Done(()));
                        }
                        pending[*idx].clone()
                    };
                    let (backing_table_name, seq_name) = entry;
                    let normalized = crate::util::normalize_ident(&seq_name);
                    let already_present =
                        self.with_schema(MAIN_DB_ID, |s| s.get_sequence(&normalized).is_some());
                    if already_present {
                        *idx = idx.saturating_add(1);
                        *stmt = None;
                        *meta = None;
                        *seq = None;
                        *watermark_stmt = None;
                        *watermark_row = None;
                        continue;
                    }
                    if seq.is_none() {
                        crate::return_if_io!(self.read_seq_descriptor_row_nonblock(
                            &backing_table_name,
                            &seq_name,
                            stmt,
                            meta,
                        ));
                        *seq = Some(Self::sequence_from_descriptor_meta(
                            &seq_name,
                            &backing_table_name,
                            *meta,
                        )?);
                        *stmt = None;
                        *meta = None;
                    }
                    let sequence = seq.as_ref().expect("sequence set above");
                    crate::return_if_io!(self.read_sequence_watermark_row_nonblock(
                        &backing_table_name,
                        sequence,
                        watermark_stmt,
                        watermark_row,
                    ));
                    let watermark = Self::sequence_watermark_from_row(
                        &backing_table_name,
                        sequence,
                        *watermark_row,
                    )?;
                    if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                        mv_store.set_sequence_watermark(&normalized, watermark);
                    }
                    let sequence = seq.take().expect("sequence set above");
                    self.with_database_schema_mut(MAIN_DB_ID, |schema| {
                        schema
                            .sequences
                            .insert(normalized.clone(), Arc::new(sequence));
                    })?;
                    *idx = idx.saturating_add(1);
                    *stmt = None;
                    *meta = None;
                    *watermark_stmt = None;
                    *watermark_row = None;
                },
            }
        }
    }

    /// Drive one backing-table descriptor read to completion (re-entrant).
    /// Lazily prepares the `SELECT` into `*stmt`, then runs it non-blocking,
    /// stashing the captured row in `*meta`. The backing table is internal
    /// (`__turso_internal_seq_*`); a prepare/read failure is on-disk
    /// corruption, not "the sequence doesn't exist", so it surfaces
    /// `LimboError::Corrupt` — silently dropping the sequence would manifest
    /// as a misleading "sequence does not exist" error on the next nextval
    /// that masks the real problem.
    fn read_seq_descriptor_row_nonblock(
        self: &Arc<Connection>,
        backing_table_name: &str,
        seq_name: &str,
        stmt: &mut Option<Box<Statement>>,
        meta: &mut Option<(i64, i64, i64, i64, bool)>,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        if stmt.is_none() {
            let escaped = backing_table_name.replace('"', "\"\"");
            let sql = format!("SELECT start, inc, min, max, cycle FROM \"{escaped}\" LIMIT 1");
            let prepared = self.prepare_internal(sql).map_err(|err| {
                LimboError::Corrupt(format!(
                    "internal sequence backing table \"{backing_table_name}\" for sequence \
                     \"{seq_name}\": cannot prepare descriptor SELECT: {err}"
                ))
            })?;
            *stmt = Some(Box::new(prepared));
            // Fresh statement → clear any descriptor captured for a prior backing
            // table, so an empty backing table is detected as missing-row
            // corruption rather than silently reusing the previous descriptor.
            *meta = None;
        }
        let s = stmt.as_mut().expect("stmt set above");
        match s.run_with_row_callback_nonblock(|row| {
            *meta = Some((
                row.get::<i64>(0)?,
                row.get::<i64>(1)?,
                row.get::<i64>(2)?,
                row.get::<i64>(3)?,
                row.get::<i64>(4)? != 0,
            ));
            Ok(())
        }) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => Ok(IOResult::Done(())),
            Err(err) => Err(LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{seq_name}\": descriptor row read failed: {err}"
            ))
            .into()),
        }
    }

    /// Build a `Sequence` from a descriptor row captured by
    /// [`Self::read_seq_descriptor_row_nonblock`]. An absent/invalid descriptor
    /// is on-disk corruption (see that method's doc).
    fn sequence_from_descriptor_meta(
        seq_name: &str,
        backing_table_name: &str,
        meta: Option<(i64, i64, i64, i64, bool)>,
    ) -> Result<crate::schema::Sequence> {
        let (start, inc, min, max, cycle) = meta.ok_or_else(|| {
            LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{seq_name}\" is empty; the descriptor metadata row must always be present"
            ))
        })?;
        crate::schema::Sequence::new(
            seq_name.to_string(),
            Some(start),
            Some(inc),
            Some(min),
            Some(max),
            cycle,
        )
        .map_err(|err| {
            LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{seq_name}\" descriptor is invalid: {err}"
            ))
        })
    }

    /// Drive one backing-table watermark read to completion (re-entrant).
    ///
    /// The returned row is converted by [`Self::sequence_watermark_from_row`]
    /// into the exclusive upper bound used by `sequence_watermark_experimental()`.
    fn read_sequence_watermark_row_nonblock(
        self: &Arc<Connection>,
        backing_table_name: &str,
        seq: &crate::schema::Sequence,
        stmt: &mut Option<Box<Statement>>,
        row: &mut Option<(i64, bool)>,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        if stmt.is_none() {
            let escaped = backing_table_name.replace('"', "\"\"");
            let direction = if seq.increment_by >= 0 { "DESC" } else { "ASC" };
            let sql = format!(
                "SELECT value, is_called FROM \"{escaped}\" ORDER BY value {direction} LIMIT 1"
            );
            let prepared = self.prepare_internal(sql).map_err(|err| {
                LimboError::Corrupt(format!(
                    "internal sequence backing table \"{backing_table_name}\" for sequence \
                     \"{}\": cannot prepare watermark SELECT: {err}",
                    seq.name
                ))
            })?;
            *stmt = Some(Box::new(prepared));
            *row = None;
        }
        let s = stmt.as_mut().expect("stmt set above");
        match s.run_with_row_callback_nonblock(|r| {
            let value = r.get::<i64>(0)?;
            let is_called = r.get::<i64>(1)? != 0;
            *row = Some((value, is_called));
            Ok(())
        }) {
            Ok(IOResult::IO(io)) => Ok(IOResult::IO(io)),
            Ok(IOResult::Done(())) => Ok(IOResult::Done(())),
            Err(err) => Err(LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{}\": watermark row read failed: {err}",
                seq.name
            ))
            .into()),
        }
    }

    fn sequence_watermark_from_row(
        backing_table_name: &str,
        seq: &crate::schema::Sequence,
        row: Option<(i64, bool)>,
    ) -> Result<i64> {
        let (value, is_called) = row.ok_or_else(|| {
            LimboError::Corrupt(format!(
                "internal sequence backing table \"{backing_table_name}\" for sequence \
                 \"{}\" is empty; cannot derive sequence watermark",
                seq.name
            ))
        })?;
        Ok(crate::mvcc::database::first_unsafe_sequence_watermark(
            seq, value, is_called,
        ))
    }

    /// Sync AUTOINCREMENT backing-table watermarks from `sqlite_sequence`.
    ///
    /// Covers the WAL→MVCC mode-switch compatibility path: a WAL-mode
    /// database with AUTOINCREMENT tables tracks the high-water mark in
    /// `sqlite_sequence` (legacy SQLite contract) and never writes to
    /// the backing table created by CREATE TABLE bytecode. The MVCC
    /// AUTOINCREMENT path reads the backing table to compute the next
    /// rowid, so without a sync step the next INSERT would regress to
    /// start_value and collide with the existing rowid.
    ///
    /// For each `name` in `sqlite_sequence`, locate the backing table
    /// `__turso_internal_seq___turso_internal_autoincrement_<name>` and,
    /// unless its next value is already past the sqlite_sequence value,
    /// INSERT OR REPLACE a watermark row to advance it, then commit the
    /// MVCC transaction the sync ran in. This is the same
    /// pattern the translator emits for `emit_disk_advance_past`,
    /// expressed as statement-level SQL so it can run at bootstrap.
    ///
    /// Tables whose backing table is missing are skipped — that
    /// indicates the table was never an AUTOINCREMENT under Turso's
    /// CREATE TABLE bytecode (i.e. it predates this engine touching
    /// the DB), and synthesising a backing table here would forge data
    /// the user did not author. Importing a foreign SQLite database is
    /// out of scope for this helper.
    ///
    /// Non-blocking: driven by the bootstrap state machine via `return_if_io!`.
    /// Each step is on the correctness path documented above — a silent failure
    /// leaves MVCC AUTOINCREMENT able to re-emit a rowid already in use after a
    /// WAL→MVCC mode switch, so errors propagate to fail the open rather than
    /// continue into a state where the next INSERT NULL collides on disk.
    pub(crate) fn sync_autoincrement_backing_tables_from_sqlite_sequence_nonblock(
        self: &Arc<Connection>,
        state: &mut SyncAutoincrementState,
    ) -> crate::types::IOResultOr<()> {
        use crate::schema::{autoincrement_sequence_name, SQLITE_SEQUENCE_TABLE_NAME};
        use crate::translate::sequence::sequence_backing_table_name;
        use crate::types::IOResult;

        loop {
            match state {
                SyncAutoincrementState::Start => {
                    let has_seq_table = self.with_schema(MAIN_DB_ID, |s| {
                        s.get_btree_table(SQLITE_SEQUENCE_TABLE_NAME).is_some()
                    });
                    if !has_seq_table {
                        return Ok(IOResult::Done(()));
                    }
                    let stmt = self.prepare_internal(format!(
                        "SELECT name, seq FROM {SQLITE_SEQUENCE_TABLE_NAME}"
                    ))?;
                    *state = SyncAutoincrementState::ReadSeqRows {
                        stmt: Box::new(stmt),
                        rows: Vec::new(),
                    };
                }
                SyncAutoincrementState::ReadSeqRows { stmt, rows } => {
                    crate::return_if_io!(stmt.run_with_row_callback_nonblock(|row| {
                        let name = row.get::<&str>(0)?.to_string();
                        let seq = row.get::<i64>(1)?;
                        rows.push((name, seq));
                        Ok(())
                    }));
                    let rows = std::mem::take(rows);
                    *state = SyncAutoincrementState::Process {
                        rows,
                        idx: 0,
                        sub: SyncRowStep::Start,
                    };
                }
                SyncAutoincrementState::Process { rows, idx, sub } => {
                    if *idx >= rows.len() {
                        // The statements above are internal helpers. Helpers never
                        // commit: they expect a parent statement to do it. At
                        // bootstrap there is no parent statement, so commit here.
                        // Without this, the watermark writes are thrown away and
                        // the next insert reuses id 1, replacing an existing row.
                        let mv_store = self
                            .db
                            .get_mv_store()
                            .clone()
                            .expect("the watermark sync runs only in MVCC mode");
                        let tx_id = self
                            .get_mv_tx_id()
                            .expect("the watermark sync statements run in an MVCC transaction");
                        let state_machine = mv_store.commit_tx(tx_id, self, MAIN_DB_ID)?;
                        *state = SyncAutoincrementState::Commit {
                            mv_store,
                            state_machine,
                        };
                        continue;
                    }
                    match sub {
                        SyncRowStep::Start => {
                            let sequence_name = autoincrement_sequence_name(&rows[*idx].0);
                            let backing_table_name = sequence_backing_table_name(&sequence_name);
                            let has_backing = self.with_schema(MAIN_DB_ID, |s| {
                                s.get_btree_table(&backing_table_name).is_some()
                            });
                            if !has_backing {
                                *idx = idx.saturating_add(1);
                                continue;
                            }
                            let seq = self
                                .with_schema(MAIN_DB_ID, |s| s.get_sequence(&sequence_name).cloned())
                                .ok_or_else(|| {
                                    LimboError::InternalError(format!(
                                        "sequence \"{sequence_name}\" is not loaded although its backing table exists"
                                    ))
                                })?;
                            *sub = SyncRowStep::ReadSequenceRow {
                                backing_table_name,
                                seq,
                                stmt: None,
                                sequence_row: None,
                            };
                        }
                        SyncRowStep::ReadSequenceRow {
                            backing_table_name,
                            seq,
                            stmt,
                            sequence_row,
                        } => {
                            crate::return_if_io!(self.read_sequence_watermark_row_nonblock(
                                backing_table_name,
                                seq,
                                stmt,
                                sequence_row,
                            ));
                            // sqlite_sequence holds the largest id the table ever used.
                            let last_used_id = rows[*idx].1;
                            // A sequence row (value, is_called) hands out `value` next
                            // when is_called is false, and `value + 1` when it is true.
                            // The sequence is up to date when its next id is above
                            // last_used_id. Skipping it then matters: every open runs
                            // this sync, and a write on each open would grow the MVCC
                            // log and fail on a read-only open.
                            // A new table's row is (1, false), whose next id is 1. With
                            // last_used_id = 1, that row must still be advanced.
                            let next_id_is_above_last_used =
                                sequence_row.is_some_and(|(value, is_called)| {
                                    value > last_used_id || (value == last_used_id && is_called)
                                });
                            if next_id_is_above_last_used {
                                *idx = idx.saturating_add(1);
                                *sub = SyncRowStep::Start;
                                continue;
                            }
                            // Write (last_used_id, is_called = 1), so the next id is
                            // last_used_id + 1. The other columns are the standard
                            // AUTOINCREMENT ones (start=1, inc=1, min=1,
                            // max=i64::MAX, cycle=0) that CREATE TABLE writes.
                            let escaped = backing_table_name.replace('"', "\"\"");
                            let insert_sql = format!(
                                "INSERT OR REPLACE INTO \"{escaped}\"\
                                 (value, is_called, start, inc, min, max, cycle) \
                                 VALUES ({last_used_id}, 1, 1, 1, 1, {}, 0)",
                                i64::MAX
                            );
                            let stmt = self.prepare_internal(insert_sql)?;
                            *sub = SyncRowStep::Upsert {
                                stmt: Box::new(stmt),
                            };
                        }
                        SyncRowStep::Upsert { stmt } => {
                            crate::return_if_io!(stmt.run_with_row_callback_nonblock(|_| Ok(())));
                            if let Some(mv_store) = self.db.get_mv_store().as_ref() {
                                let last_used_id = rows[*idx].1;
                                let first_unsafe =
                                    last_used_id.checked_add(1).unwrap_or(last_used_id);
                                mv_store.set_sequence_watermark(
                                    &autoincrement_sequence_name(&rows[*idx].0),
                                    first_unsafe,
                                );
                            }
                            *idx = idx.saturating_add(1);
                            *sub = SyncRowStep::Start;
                        }
                    }
                }
                SyncAutoincrementState::Commit {
                    mv_store,
                    state_machine,
                } => {
                    crate::return_if_io!(state_machine.step(mv_store));
                    assert!(state_machine.is_finalized());
                    self.end_committed_main_mvcc_tx(&self.pager.load());
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn db_file_path(&self) -> &str {
        &self.db.path
    }

    /// Create a `TempDir` honoring `TURSO_TMPDIR` and `SQLITE_TMPDIR`,
    /// falling back to the OS default (`env::temp_dir()`).
    ///
    /// `&self` is reserved for a future per-connection
    /// `temp_store_directory` setting (e.g. `PRAGMA temp_store_directory`)
    /// so call sites don't need to change when that lands.
    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn create_tempdir(&self) -> Result<TempDir> {
        let res = if let Some(d) = std::env::var_os("TURSO_TMPDIR") {
            tempfile::tempdir_in(d)
        } else if let Some(d) = std::env::var_os("SQLITE_TMPDIR") {
            tempfile::tempdir_in(d)
        } else {
            tempfile::tempdir()
        };
        res.map_err(|e| io_error(e, "tempdir"))
    }

    pub fn get_data_sync_retry(&self) -> bool {
        self.data_sync_retry
            .load(crate::sync::atomic::Ordering::SeqCst)
    }

    pub fn set_data_sync_retry(&self, value: bool) {
        self.data_sync_retry
            .store(value, crate::sync::atomic::Ordering::SeqCst);
        self.bump_prepare_context_generation();
    }

    /// Get the sync type setting.
    pub fn get_sync_type(&self) -> crate::io::FileSyncType {
        self.pager.load().get_sync_type()
    }

    /// Set the sync type (for PRAGMA fullfsync).
    pub fn set_sync_type(&self, value: crate::io::FileSyncType) {
        self.pager.load().set_sync_type(value);
    }

    /// Creates a HashSet of modules that have been loaded
    pub fn get_syms_vtab_mods(&self) -> HashSet<String> {
        self.syms.read().vtab_modules.keys().cloned().collect()
    }

    /// Returns external (extension) functions: (name, is_aggregate, argc, deterministic)
    pub fn get_syms_functions(&self) -> Vec<(String, bool, i32, bool)> {
        self.syms
            .read()
            .functions
            .values()
            .flat_map(|f| {
                let is_agg = f.func.is_aggregate();
                f.func.arg_counts().into_iter().map(move |argc| {
                    (
                        f.name.clone(),
                        is_agg,
                        argc,
                        function::Deterministic::is_deterministic(f.as_ref()),
                    )
                })
            })
            .collect()
    }

    pub fn register_external_collation(
        &self,
        name: String,
        context: usize,
        callback: crate::ContextCollationFunction,
        context_destructor: Option<crate::ContextDestructor>,
    ) {
        let collation = CollationSeq::custom(&name);
        let normalized_name = crate::util::normalize_ident(&name);
        self.syms.write().collations.insert(
            collation.id(),
            Arc::new(function::ExternalCollation::new(
                normalized_name,
                context,
                callback,
                context_destructor,
            )),
        );
        self.bump_prepare_context_generation();
    }

    pub fn unregister_external_collation(&self, name: &str) {
        if let Some(collation) = CollationSeq::known_custom(name) {
            if self
                .syms
                .write()
                .collations
                .remove(&collation.id())
                .is_some()
            {
                self.bump_prepare_context_generation();
            }
        }
    }

    pub(crate) fn get_external_collation(
        &self,
        collation: CollationSeq,
    ) -> Result<Arc<function::ExternalCollation>> {
        self.syms
            .read()
            .collations
            .get(&collation.id())
            .cloned()
            .ok_or_else(|| {
                LimboError::ParseError(format!("no such collation sequence: {}", collation.name()))
            })
    }

    pub(crate) fn custom_collation_compare(
        external: &function::ExternalCollation,
        left: &str,
        right: &str,
    ) -> CmpOrdering {
        let result = unsafe {
            (external.callback)(
                external.context,
                left.as_ptr(),
                left.len(),
                right.as_ptr(),
                right.len(),
            )
        };
        result.cmp(&0)
    }

    pub(crate) fn external_collation_comparator(
        external: Arc<function::ExternalCollation>,
    ) -> crate::vdbe::sorter::SortComparator {
        Arc::new(move |left, right| {
            Ok(match (left, right) {
                (crate::ValueRef::Text(left), crate::ValueRef::Text(right)) => {
                    Self::custom_collation_compare(&external, left.as_str(), right.as_str())
                }
                _ => left.partial_cmp(right).unwrap_or(CmpOrdering::Equal),
            })
        })
    }

    pub(crate) fn make_collation_comparator(
        &self,
        collation: CollationSeq,
    ) -> Result<crate::vdbe::sorter::SortComparator> {
        let external = self.get_external_collation(collation)?;
        Ok(Self::external_collation_comparator(external))
    }

    pub(crate) fn compare_external_collation(
        &self,
        collation: CollationSeq,
        left: &str,
        right: &str,
    ) -> Result<CmpOrdering> {
        let external = self.get_external_collation(collation)?;
        Ok(Self::custom_collation_compare(&external, left, right))
    }

    pub(crate) fn database_ptr(&self) -> usize {
        Arc::as_ptr(&self.db) as usize
    }

    pub fn set_encryption_key(&self, key: EncryptionKey) -> Result<()> {
        tracing::trace!("setting encryption key for connection");
        self.ensure_can_change_encryption_settings()?;
        *self.encryption_key.write() = Some(key);
        self.bump_prepare_context_generation();
        self.set_encryption_context()
    }

    pub fn set_encryption_cipher(&self, cipher_mode: CipherMode) -> Result<()> {
        tracing::trace!("setting encryption cipher for connection");
        self.ensure_can_change_encryption_settings()?;
        self.encryption_cipher_mode.set(cipher_mode);
        self.bump_prepare_context_generation();
        self.set_encryption_context()
    }

    pub fn set_reserved_bytes(&self, reserved_bytes: u8) -> Result<()> {
        let pager = self.pager.load();
        if let Some(codec) = pager.page_codec_external() {
            let required_reserved_bytes = codec.required_reserved_bytes();
            if reserved_bytes != required_reserved_bytes {
                return Err(LimboError::InvalidArgument(format!(
                    "page codec requires exactly {required_reserved_bytes} reserved bytes"
                )));
            }
        }
        pager.set_reserved_space_bytes(reserved_bytes);
        if reserved_bytes != CHECKSUM_REQUIRED_RESERVED_BYTES {
            pager.reset_checksum_context();
        }
        Ok(())
    }

    /// Get the reserved bytes value from the pager cache.
    /// Returns None if not yet set (database not initialized).
    pub fn get_reserved_bytes(&self) -> Option<u8> {
        let pager = self.pager.load();
        pager.get_reserved_space()
    }

    pub fn get_encryption_cipher_mode(&self) -> Option<CipherMode> {
        match self.encryption_cipher_mode.get() {
            CipherMode::None => None,
            mode => Some(mode),
        }
    }

    fn ensure_can_change_encryption_settings(&self) -> Result<()> {
        let pager = self.pager.load();
        if pager.is_encryption_ctx_set() {
            return Err(LimboError::InvalidArgument(
                "cannot reset encryption attributes if already set in the session".to_string(),
            ));
        }
        if pager.has_external_page_codec() {
            return Err(LimboError::InvalidArgument(
                "cannot configure built-in encryption while an external page codec is installed"
                    .to_string(),
            ));
        }
        if self.db.get_mv_store().is_some() {
            return Err(LimboError::InvalidArgument(
                "cannot enable encryption after MVCC is active; configure encryption before PRAGMA journal_mode='mvcc'"
                    .to_string(),
            ));
        }
        Ok(())
    }

    // if both key and cipher are set, set encryption context on pager
    fn set_encryption_context(&self) -> Result<()> {
        let key_guard = self.encryption_key.read();
        let Some(key) = key_guard.as_ref() else {
            return Ok(());
        };
        let cipher_mode = self.get_encryption_cipher_mode();
        let Some(cipher_mode) = cipher_mode else {
            return Ok(());
        };
        tracing::trace!("setting encryption ctx for connection");
        let pager = self.pager.load();
        pager.set_encryption_context(cipher_mode, key)
    }

    /// Sets a custom busy handler callback.
    pub fn set_busy_handler(&self, handler: Option<BusyHandlerCallback>) {
        *self.busy_handler.write() = match handler {
            Some(callback) => BusyHandler::Custom { callback },
            None => BusyHandler::None,
        };
        self.bump_prepare_context_generation();
    }

    /// Sets maximum total accumulated timeout. If the duration is Zero, we unset the busy handler.
    /// Amphora (docs/design/postgres.md section 8): the isolation level of the transactions this
    /// connection begins from now on, on the versioned storage.
    pub fn set_isolation(&self, level: crate::storage::versioned::switch::Level) {
        if let Some(switch) = &self.versioned {
            switch.isolate(level);
        }
    }

    /// Amphora (docs/design/postgres.md section 8): the snapshot of a READ COMMITTED transaction's
    /// next statement, every commit published now, and the schema those commits made, as 19 takes
    /// its catalog snapshot again for each statement (`GetCatalogSnapshot`,
    /// src/backend/utils/time/snapmgr.c). Only when a commit changed the catalog since the
    /// pager's read began (`Switch::catalog_moved`, one atomic load, made again after the snapshot
    /// is taken, as a schema change published between would be in it) is the schema taken again,
    /// in lane g7s2-19's order: the limit of the schema checks is read
    /// (`Switch::pager_read_begins`) and a held pager read begins again after it, the commits its
    /// header may have seen are awaited, the schema is adopted, and the snapshot is taken last,
    /// still under the schema hold, so it holds exactly the catalog changes the schema has: no
    /// table the snapshot lacks (`AC-PG.1.4`, REV-PG-W1B-R3). A transaction that changed the
    /// schema, or writes the header, keeps its own. If the pager's read cannot begin again, the
    /// transaction is rolled back: none is left open without the read its statements run in.
    pub fn renew_snapshot(&self) -> Result<()> {
        let Some(switch) = &self.versioned else {
            return Ok(());
        };
        use crate::storage::versioned::switch::Renewal;
        if !switch.catalog_moved() {
            switch.renew(Renewal::Snapshot)?;
            if !switch.catalog_moved() {
                return Ok(());
            }
        }
        let pager = self.pager.load();
        if !switch.renews(pager.holds_read_lock())
            || self.schema_reparse_in_progress()
            || matches!(
                self.get_tx_state(),
                TransactionState::Write {
                    schema_did_change: true
                }
            )
            || pager.holds_write_lock()
        {
            return switch.renew(Renewal::Snapshot);
        }
        let _schema = switch.storage().hold_schema();
        if pager.holds_read_lock() {
            pager.end_read_tx();
            switch.pager_read_begins();
            if let Err(e) = pager.begin_read_tx() {
                self.record_versioned_refusal();
                self.rollback_current_txn_state(&pager, true);
                return Err(e);
            }
        } else {
            // No read is held: the statement's own begins in `Insn::Transaction`, after this
            // limit, and checks its schema against it (REV-PG-W1B-R3 P1).
            switch.pager_read_begins();
        }
        switch.await_published();
        self.adopt_database_schema();
        switch.renew(Renewal::Schema)
    }

    /// Amphora (docs/design/postgres.md section 8): the connection's open or next-begun
    /// transaction is validated by precision locking from here on, and its reads kept for it, as
    /// one that changes the catalog must be.
    pub fn validate_fully(&self) {
        if let Some(switch) = &self.versioned {
            switch.validate_fully();
        }
    }

    /// Clears a pending [`Self::validate_fully`] request when no transaction was opened.
    pub fn clear_pending_validate_fully(&self) {
        if let Some(switch) = &self.versioned {
            switch.clear_pending_validate_fully();
        }
    }

    /// Amphora (docs/design/postgres.md section 8): whether the connection's transactions wait for a
    /// row another session holds, so an UPDATE takes each row before it changes it
    /// (`Insn::LockRow`).
    pub(crate) fn locks_rows(&self) -> bool {
        self.versioned
            .as_ref()
            .is_some_and(|switch| switch.locks_rows())
    }

    /// Amphora (docs/design/postgres.md section 8): the open transaction of another session that the
    /// statement which just yielded waits for, once: step it again when that has ended.
    pub fn take_row_wait(&self) -> Option<u64> {
        self.row_wait.lock().take()
    }

    pub(crate) fn set_row_wait(&self, holder: u64) {
        *self.row_wait.lock() = Some(holder);
    }

    /// Amphora (docs/design/postgres.md section 8): the connection's open transaction, as the waits
    /// name it.
    pub fn transaction_id(&self) -> Option<u64> {
        self.versioned.as_ref().and_then(|switch| switch.txn_id())
    }

    /// Amphora (docs/design/postgres.md section 8): the ring of waits this connection's wait closes,
    /// each transaction with the one it waits for, this connection's first; none when it closes none.
    pub fn deadlock(&self) -> Vec<(u64, u64)> {
        self.versioned
            .as_ref()
            .map_or_else(Vec::new, |switch| switch.deadlock())
    }

    /// Amphora (docs/design/postgres.md section 8): the connection's wait is over, its holder not
    /// ended.
    pub fn stop_waiting(&self) {
        if let Some(switch) = &self.versioned {
            switch.stop_waiting();
        }
    }

    /// Amphora (docs/design/postgres.md section 8): registers `wake` for the end of the open
    /// transaction `holder` of another session, one this connection's statement waits for
    /// ([`Connection::take_row_wait`], or `RowTaken`). `false`, registering nothing, when it has ended:
    /// the statement can run again.
    pub fn wait_for(&self, holder: u64, wake: &std::task::Waker) -> Result<bool> {
        match &self.versioned {
            Some(switch) => switch.wait_for(holder, wake),
            None => Ok(false),
        }
    }

    /// Amphora (docs/design/postgres.md section 8): a savepoint for the next write statement of the
    /// connection's explicit transaction, so it can be undone alone and run again
    /// ([`Connection::close_statement`]).
    pub fn open_statement(&self) -> Result<()> {
        self.each_versioned(|switch| switch.begin_statement())
    }

    /// Amphora (docs/design/postgres.md section 8): ends the newest [`Connection::open_statement`]'s savepoint,
    /// its statement's changes undone with `undo`.
    pub fn close_statement(&self, undo: bool) -> Result<()> {
        self.each_versioned(|switch| switch.end_statement(undo))
    }

    pub fn set_busy_timeout(&self, duration: Duration) {
        *self.busy_handler.write() = if duration.is_zero() {
            BusyHandler::None
        } else {
            BusyHandler::Timeout(duration)
        };
        self.bump_prepare_context_generation();
    }

    /// Amphora (lane constants-22): how a statement that finds the database busy waits under the
    /// busy timeout: on a lock's release (the default) or on SQLite's schedule (the control).
    pub fn set_busy_wake(&self, wake: BusyWake) {
        self.busy_schedule
            .store(wake == BusyWake::Schedule, Ordering::Relaxed);
    }

    /// [`Self::set_busy_wake`]'s choice.
    pub fn busy_wake(&self) -> BusyWake {
        if self.busy_schedule.load(Ordering::Relaxed) {
            BusyWake::Schedule
        } else {
            BusyWake::Release
        }
    }

    /// Get the busy timeout duration.
    pub fn get_busy_timeout(&self) -> Duration {
        match &*self.busy_handler.read() {
            BusyHandler::Timeout(d) => *d,
            _ => Duration::ZERO,
        }
    }

    /// Sets the maximum duration a statement is allowed to run.
    /// `Duration::ZERO` disables query timeout.
    pub fn set_query_timeout(&self, duration: Duration) {
        let millis = duration.as_millis().min(u128::from(u64::MAX)) as u64;
        self.query_timeout_ms.store(millis, Ordering::SeqCst);
    }

    /// Get the query timeout duration.
    pub fn get_query_timeout_ms(&self) -> u64 {
        self.query_timeout_ms.load(Ordering::SeqCst)
    }

    /// Get a reference to the busy handler.
    pub fn get_busy_handler(&self) -> crate::sync::RwLockReadGuard<'_, BusyHandler> {
        self.busy_handler.read()
    }

    /// Sets a progress handler invoked approximately every `ops` VM steps.
    /// Passing `ops == 0` or `None` disables the progress handler.
    pub fn set_progress_handler(&self, ops: u64, handler: Option<ProgressHandlerCallback>) {
        self.progress_handler.set(ops, handler);
    }

    /// Configured progress-handler interval in VM steps; 0 when disabled.
    pub fn progress_ops(&self) -> u64 {
        self.progress_handler.ops()
    }

    /// Returns true when the step-based progress handler requests interruption
    /// for the VM steps executed in `(prev_steps, vm_steps]`.
    pub fn should_interrupt_for_progress(&self, prev_steps: u64, vm_steps: u64) -> bool {
        self.progress_handler.should_interrupt(prev_steps, vm_steps)
    }

    #[inline]
    pub(crate) fn has_progress_handler(&self) -> bool {
        self.progress_handler.is_enabled()
    }

    /// Request interruption of currently running root statements on this connection.
    /// If no root statement is active, the request is ignored to match SQLite semantics.
    pub fn interrupt(&self) {
        if self.n_active_root_statements.load(Ordering::SeqCst) > 0 {
            self.interrupt_requested.store(true, Ordering::SeqCst);
        }
    }

    /// Returns true if an interrupt is currently pending for this connection.
    pub fn is_interrupted(&self) -> bool {
        self.interrupt_requested.load(Ordering::SeqCst)
    }

    /// Clear the connection interrupt once no root statements remain active.
    #[inline]
    pub(crate) fn clear_interrupt_if_idle(&self) {
        if !self.interrupt_requested.load(Ordering::Acquire) {
            return;
        }
        if self.n_active_root_statements.load(Ordering::SeqCst) == 0
            && self.interrupt_requested.load(Ordering::SeqCst)
        {
            self.interrupt_requested.store(false, Ordering::SeqCst);
        }
    }

    #[inline]
    pub(crate) fn start_root_statement(&self) -> Result<()> {
        self.n_active_root_statements.fetch_add(1, Ordering::SeqCst);
        if !self.explicit_checkpoint_active.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.n_active_root_statements.fetch_sub(1, Ordering::SeqCst);
        let activity = self.statement_activity.lock();
        if activity.explicit_checkpoint_active {
            return Err(LimboError::StatementsInProgress(
                "cannot start a statement while a checkpoint is active",
            ));
        }
        self.n_active_root_statements.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// `from_statement` is true when the checkpoint runs inside a root
    /// statement (PRAGMA wal_checkpoint), which itself counts as one active
    /// root statement; the direct `Connection::checkpoint` API runs outside
    /// any statement, so it requires zero.
    pub(crate) fn begin_explicit_checkpoint(
        &self,
        pager: Arc<Pager>,
        from_statement: bool,
    ) -> Result<ExplicitCheckpointGuard> {
        let statements_expected = if from_statement { 1 } else { 0 };
        let mut activity = self.statement_activity.lock();
        if activity.explicit_checkpoint_active {
            return Err(LimboError::StatementsInProgress(
                "cannot checkpoint while another statement is active",
            ));
        }
        // Publish before reading `n_active_root_statements` (Dekker pair with
        // `start_root_statement`).
        self.explicit_checkpoint_active
            .store(true, Ordering::SeqCst);
        // Parked incremental blob handles don't count: they hold a Root
        // statement open for their whole lifetime, but between blob
        // operations they just sit on their row and re-position on their
        // next blob operation after the checkpoint's cache clear. Counting
        // them would make one open blob handle block every explicit
        // checkpoint until it is closed.
        let active_non_blob = self
            .n_active_root_statements
            .load(Ordering::SeqCst)
            .saturating_sub(self.n_active_blob_statements.load(Ordering::SeqCst));
        if active_non_blob != statements_expected {
            self.explicit_checkpoint_active
                .store(false, Ordering::SeqCst);
            return Err(LimboError::StatementsInProgress(
                "cannot checkpoint while another statement is active",
            ));
        }
        activity.explicit_checkpoint_active = true;
        Ok(ExplicitCheckpointGuard {
            activity: self.statement_activity.clone(),
            active_flag: self.explicit_checkpoint_active.clone(),
            pager,
        })
    }

    pub(crate) fn set_tx_state(&self, state: TransactionState) {
        self.transaction_state.set(state);
    }

    pub(crate) fn get_tx_state(&self) -> TransactionState {
        self.transaction_state.get()
    }

    /// Finish a commit of this connection's own MVCC transaction that was
    /// abandoned before it completed. The dropped `CommitStateMachine` rolls
    /// back the MVCC transaction itself; this releases the read lock and
    /// transaction state the connection holds for it, which the state machine
    /// does not own. Nested transactions, such as the one `nextval()` opens
    /// inside a user transaction, must not call this.
    pub(crate) fn end_abandoned_mvcc_commit(&self, db_id: usize) {
        self.get_pager_from_database_index(&db_id)
            .expect("the database of an abandoned MVCC commit must still have its pager")
            .end_read_tx();
        // `transaction_state` tracks only the main database. An attached database
        // records its transaction in `attached_mv_txs` and in its pager locks, and
        // the dropped state machine has already cleared that slot.
        if db_id == MAIN_DB_ID {
            self.set_tx_state(TransactionState::None);
        }
    }

    /// Returns true if the connection is currently in a write transaction.
    /// Used by index methods to determine if it's safe to flush writes.
    pub fn is_in_write_tx(&self) -> bool {
        matches!(self.get_tx_state(), TransactionState::Write { .. })
    }

    pub(crate) fn get_mv_tx_id(&self) -> Option<u64> {
        self.mv_tx.read().map(|(tx_id, _)| tx_id)
    }

    pub(crate) fn get_mv_tx(&self) -> Option<(u64, TransactionMode)> {
        *self.mv_tx.read()
    }

    #[inline(always)]
    pub(crate) fn set_mv_tx(&self, tx_id_and_mode: Option<(u64, TransactionMode)>) {
        tracing::debug!("set_mv_tx: {:?}", tx_id_and_mode);
        *self.mv_tx.write() = tx_id_and_mode;
    }

    /// After an MVCC commit of the main database: forget the MVCC transaction,
    /// mark the connection as outside a transaction, and release the pager's
    /// read lock.
    pub(crate) fn end_committed_main_mvcc_tx(&self, pager: &Pager) {
        self.set_mv_tx(None);
        self.set_tx_state(TransactionState::None);
        pager.end_read_tx();
    }

    /// Get MVCC transaction ID for a specific database.
    /// Uses fast path for main DB, O(1) HashMap lookup for attached DBs.
    pub(crate) fn get_mv_tx_id_for_db(&self, db: usize) -> Option<u64> {
        if db == crate::MAIN_DB_ID {
            self.get_mv_tx_id()
        } else {
            self.attached_mv_txs
                .read()
                .get(&db)
                .map(|(tx_id, _)| *tx_id)
        }
    }

    /// Get MVCC transaction ID and mode for a specific database.
    pub(crate) fn get_mv_tx_for_db(&self, db: usize) -> Option<(u64, TransactionMode)> {
        if db == crate::MAIN_DB_ID {
            self.get_mv_tx()
        } else {
            self.attached_mv_txs.read().get(&db).copied()
        }
    }

    /// Set MVCC transaction for a specific database.
    pub(crate) fn set_mv_tx_for_db(&self, db: usize, val: Option<(u64, TransactionMode)>) {
        if db == crate::MAIN_DB_ID {
            self.set_mv_tx(val);
        } else {
            let mut txs = self.attached_mv_txs.write();
            match val {
                Some(v) => {
                    txs.insert(db, v);
                }
                None => {
                    txs.remove(&db);
                }
            }
        }
    }

    /// Rollback MVCC transactions on all attached databases and clear the
    /// attached transaction list.  When `clear_schemas` is true the
    /// connection-local schema cache for each attached DB is also removed so
    /// that post-rollback queries see the committed schema.
    ///
    /// This is the single source of truth for attached-MVCC rollback logic —
    /// callers in `close()`, `rollback_current_txn()`, and `op_auto_commit`
    /// should all delegate here.
    pub(crate) fn rollback_attached_mvcc_txs(&self, clear_schemas: bool) {
        let txs: HashMap<usize, _> = self.attached_mv_txs.read().clone();
        let mut cleared_any_schema = false;
        for (&db_id, &(tx_id, _mode)) in &txs {
            if let Some(attached_mv_store) = self.mv_store_for_db(db_id) {
                let attached_pager = self
                    .get_pager_from_database_index(&db_id)
                    .expect("attached MVCC transaction should always have a pager");
                if attached_mv_store.is_tx_rollbackable(tx_id) {
                    attached_mv_store.rollback_tx(tx_id, attached_pager.clone(), self, db_id);
                } else {
                    self.set_mv_tx_for_db(db_id, None);
                }
                if clear_schemas {
                    self.database_schemas().write().remove(&db_id);
                    cleared_any_schema = true;
                }
                attached_pager.end_read_tx();
            }
        }
        self.attached_mv_txs.write().clear();
        if cleared_any_schema {
            self.bump_prepare_context_generation();
        }
    }

    /// Rollback WAL-mode transactions on all attached databases and discard
    /// their connection-local schema caches.  MVCC-enabled attached databases
    /// are skipped — those are handled by `rollback_attached_mvcc_txs`.
    pub(crate) fn rollback_attached_wal_txns(&self) {
        self.with_all_attached_pagers_with_index(|pagers| {
            // Record indices of WAL-mode entries so we can batch the schema
            // removal under a single write lock and avoid calling
            // `mv_store_for_db` more than once per entry.
            let mut wal_indices: SmallVec<[usize; 4]> = SmallVec::new();
            for (i, (db_id, _)) in pagers.iter().enumerate() {
                if self.mv_store_for_db(*db_id).is_none() {
                    wal_indices.push(i);
                }
            }
            if wal_indices.is_empty() {
                return;
            }
            {
                let mut schemas = self.database_schemas().write();
                for &i in &wal_indices {
                    schemas.remove(&pagers[i].0);
                }
            }
            self.bump_prepare_context_generation();
            for &i in &wal_indices {
                pagers[i].1.rollback_attached();
            }
        });
    }

    pub(crate) fn with_named_savepoints<F, T>(&self, f: F) -> T
    where
        F: FnOnce(&[NamedSavepointFrame]) -> T,
    {
        let savepoints = self.named_savepoints.read();
        f(&savepoints)
    }

    pub(crate) fn push_named_savepoint(&self, frame: NamedSavepointFrame) {
        self.named_savepoints.write().push(frame);
    }

    /// Snapshot the in-memory schemas (main, temp, attached) for a
    /// savepoint frame so ROLLBACK TO can restore them without re-
    /// reading sqlite_schema from disk. Disk reparse from inside the
    /// vdbe ROLLBACK TO opcode would block on cursor I/O and violate
    /// the vdbe async contract.
    pub(crate) fn with_savepoint_schema_snapshot<F, T>(&self, f: F) -> T
    where
        F: FnOnce(Arc<Schema>, Option<Arc<Schema>>, HashMap<usize, Arc<Schema>>) -> T,
    {
        let main_schema_snapshot = self.schema.read().clone();
        let temp_schema_snapshot = self
            .temp
            .database
            .read()
            .as_ref()
            .map(|temp_db| temp_db.db.schema.lock().clone());
        let staged_schema_snapshot = self.database_schemas.read().clone();
        f(
            main_schema_snapshot,
            temp_schema_snapshot,
            staged_schema_snapshot,
        )
    }

    pub(crate) fn release_named_savepoint_frame(&self, name: &str) -> SavepointResult {
        let mut savepoints = self.named_savepoints.write();
        let Some(target_idx) = savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name)
        else {
            return SavepointResult::NotFound;
        };
        if savepoints[target_idx].starts_transaction && target_idx == 0 {
            return SavepointResult::Commit;
        }
        savepoints.truncate(target_idx);
        SavepointResult::Release
    }

    pub(crate) fn rollback_named_savepoint_frame(&self, name: &str) -> Option<RollbackFrameInfo> {
        // Amphora (G5 step 4): a summary that took the undone writes is stale.
        self.db.skipping.rolled_back(self.skipping_id());
        let mut savepoints = self.named_savepoints.write();
        let target_idx = savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name)?;
        let frame = &savepoints[target_idx];
        let info = RollbackFrameInfo {
            main_schema_snapshot: frame.main_schema_snapshot.clone(),
            temp_schema_snapshot: frame.temp_schema_snapshot.clone(),
            staged_schema_snapshot: frame.staged_schema_snapshot.clone(),
        };
        // ROLLBACK TO keeps the target savepoint itself on the stack;
        // only nested savepoints above it are discarded.
        savepoints.truncate(target_idx.saturating_add(1));
        Some(info)
    }

    pub(crate) fn clear_named_savepoints(&self) {
        self.named_savepoints.write().clear();
    }

    /// Park a statement's index-method cursor on the connection until the
    /// transaction's outcome is known. A cursor replaced by a later
    /// statement's cursor for the same attachment is closed immediately and
    /// receives neither `on_transaction_committed` nor `on_transaction_rolled_back`
    /// — that replacement is the third legitimate end of a cursor's life
    /// (see the `IndexMethodCursor` trait docs). Only the newest cursor per
    /// attachment gets the final outcome.
    pub(crate) fn register_index_method_transaction_cursor(
        &self,
        mut entry: crate::index_method::TransactionIndexMethodCursor,
    ) {
        entry.cursor.on_statement_committed(&entry.context);
        self.has_index_method_tx_cursors
            .store(true, Ordering::Release);
        let mut entries = self.index_method_tx_cursors.lock();
        let previous = if let Some(position) = entries
            .iter()
            .position(|existing| existing.same_attachment(&entry.context))
        {
            Some(std::mem::replace(&mut entries[position], entry))
        } else {
            entries.push(entry);
            None
        };
        drop(entries);

        if let Some(mut previous) = previous {
            previous.cursor.close(&previous.context);
        }
    }

    fn take_index_method_transaction_cursors(
        &self,
    ) -> Vec<crate::index_method::TransactionIndexMethodCursor> {
        // Fast path for the overwhelmingly common no-index-method case:
        // skip the mutex and the sort below entirely.
        if !self
            .has_index_method_tx_cursors
            .swap(false, Ordering::AcqRel)
        {
            return Vec::new();
        }
        let mut entries = std::mem::take(&mut *self.index_method_tx_cursors.lock());
        entries.sort_by(|left, right| {
            (
                left.context.database().id,
                left.context.index().method_name.as_str(),
                left.context.index().table_name.as_str(),
                left.context.index().index_name.as_str(),
                left.context.index().runtime_id,
            )
                .cmp(&(
                    right.context.database().id,
                    right.context.index().method_name.as_str(),
                    right.context.index().table_name.as_str(),
                    right.context.index().index_name.as_str(),
                    right.context.index().runtime_id,
                ))
        });
        entries
    }

    pub(crate) fn index_methods_on_transaction_committed(&self) {
        let entries = self.take_index_method_transaction_cursors();
        tracing::trace!(
            attachments = entries.len(),
            "publishing transaction-scoped index-method state"
        );
        for mut entry in entries {
            entry.cursor.on_transaction_committed(&entry.context);
            entry.cursor.close(&entry.context);
        }
    }

    pub(crate) fn index_methods_on_transaction_rolled_back(&self) {
        let entries = self.take_index_method_transaction_cursors();
        tracing::trace!(
            attachments = entries.len(),
            "invalidating transaction-scoped index-method state"
        );
        for mut entry in entries {
            entry.cursor.on_transaction_rolled_back(&entry.context);
            entry.cursor.close(&entry.context);
        }
    }

    pub(crate) fn index_methods_on_savepoint_rolled_back(&self) {
        if !self.has_index_method_tx_cursors.load(Ordering::Acquire) {
            return;
        }
        let mut entries = self.index_method_tx_cursors.lock();
        tracing::trace!(
            attachments = entries.len(),
            "invalidating index-method state after savepoint rollback"
        );
        for entry in entries.iter_mut() {
            entry.cursor.on_savepoint_rolled_back(&entry.context);
        }
    }

    /// Roll back the current main-db transaction state and any attached-db
    /// transaction state on this connection.
    pub(crate) fn rollback_current_txn_state(
        &self,
        pager: &Arc<Pager>,
        clear_attached_schemas: bool,
    ) {
        {
            let _mutation_guard = self.begin_schema_mutation();
            if let Some(mv_store) = self.mv_store().as_ref() {
                if let Some(tx_id) = self.get_mv_tx_id() {
                    self.auto_commit.store(true, Ordering::SeqCst);
                    if mv_store.is_tx_rollbackable(tx_id) {
                        mv_store.rollback_tx(tx_id, pager.clone(), self, crate::MAIN_DB_ID);
                    } else {
                        self.set_mv_tx(None);
                    }
                }
                pager.end_read_tx();
                self.rollback_attached_mvcc_txs(clear_attached_schemas);
            } else {
                pager.rollback_tx(self);
                self.auto_commit.store(true, Ordering::SeqCst);
            }
        }
        // Amphora (G7 step 2, `AC-NS.2.1`): the versioned storage's transaction rolls back with
        // the pager's, so a statement abandoned or failed mid-write leaves nothing for the next
        // statement's commit to make durable. The pager's rollback reports no error either; one
        // here is logged, and the storage refuses the ended transaction's cursors their writes.
        if let Err(e) = self.each_versioned(|switch| switch.finish(true)) {
            tracing::error!("versioned storage: rolling back the transaction: {e}");
        }
        self.rollback_attached_wal_txns();
        self.index_methods_on_transaction_rolled_back();
        self.set_tx_state(TransactionState::None);
        self.clear_tx_poison();
    }

    /// Ends an implicit autocommit transaction before a `SchemaUpdated` / adaptive-handoff
    /// reprepare while speculative capture is active, without rewinding prior speculative
    /// statements back to `root_savepoint`.
    pub(crate) fn end_autocommit_txn_state_preserving_speculative(&self, pager: &Arc<Pager>) {
        {
            let _mutation_guard = self.begin_schema_mutation();
            // Do not call `pager.rollback_tx(self)` here: it invokes `switch.finish(true)` and
            // would rewind prior speculative statements back to `root_savepoint`.
            pager.end_read_tx();
            self.auto_commit.store(true, Ordering::SeqCst);
        }
        if let Err(e) = self.each_versioned(|switch| switch.finish(!switch.is_speculative())) {
            tracing::error!("versioned storage: ending speculative autocommit read state: {e}");
        }
        self.rollback_attached_wal_txns();
        self.index_methods_on_transaction_rolled_back();
        self.set_tx_state(TransactionState::None);
        self.clear_tx_poison();
    }

    /// Roll back transaction state for helpers that start a manual `BEGIN`
    /// outside the normal Transaction opcode path.
    ///
    /// Unlike `rollback_current_txn_state`, this tolerates the attached-only
    /// case where the connection flipped `auto_commit` off but never opened a
    /// main-db read transaction.
    pub(crate) fn rollback_manual_txn_cleanup(
        &self,
        pager: &Arc<Pager>,
        clear_attached_schemas: bool,
    ) {
        let main_has_implicit_state = self.get_tx_state() != TransactionState::None
            || self.get_mv_tx().is_some()
            || pager.holds_read_lock()
            || pager.holds_write_lock();

        if main_has_implicit_state {
            self.rollback_current_txn_state(pager, clear_attached_schemas);
        } else {
            if let Err(e) = self.each_versioned(|switch| switch.finish(true)) {
                tracing::error!("versioned storage: rolling back the transaction: {e}");
            }
            if self.next_attached_mv_tx().is_some() {
                self.rollback_attached_mvcc_txs(clear_attached_schemas);
            }
            self.rollback_attached_wal_txns();
            self.index_methods_on_transaction_rolled_back();
            self.set_tx_state(TransactionState::None);
            self.auto_commit.store(true, Ordering::SeqCst);
        }

        self.rollback_temp_schema();
        self.clear_tx_poison();
        self.set_cdc_transaction_id(-1);
        self.clear_named_savepoints();
        self.clear_deferred_foreign_key_violations();
    }

    /// Iterate over all attached MVCC transactions, calling `f(db_id, tx_id)` for each.
    pub(crate) fn for_each_attached_mv_tx(&self, mut f: impl FnMut(usize, u64)) {
        let txs = self.attached_mv_txs.read();
        for (&db_id, &(tx_id, _)) in txs.iter() {
            f(db_id, tx_id);
        }
    }

    /// Get the next attached MVCC transaction.
    /// Returns an arbitrary entry from `attached_mv_txs`, or `None` if empty.
    pub(crate) fn next_attached_mv_tx(&self) -> Option<(usize, u64, TransactionMode)> {
        self.attached_mv_txs
            .read()
            .iter()
            .next()
            .map(|(&db_id, &(tx_id, mode))| (db_id, tx_id, mode))
    }

    /// Get the MvStore for a specific database.
    /// Returns None for databases without MVCC or for bootstrap connections.
    pub(crate) fn mv_store_for_db(&self, db: usize) -> Option<Arc<MvStore>> {
        if self.is_mvcc_bootstrap_connection() {
            return None;
        }
        match db {
            crate::MAIN_DB_ID => self.db.get_mv_store().as_ref().cloned(),
            crate::TEMP_DB_ID => None,
            _ => {
                let catalog = self.attached_databases.read();
                catalog
                    .index_to_data
                    .get(&db)
                    .and_then(|entry| entry.db.get_mv_store().as_ref().cloned())
            }
        }
    }

    pub(crate) fn set_mvcc_checkpoint_threshold(&self, threshold: i64) -> Result<()> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => {
                mv_store.set_checkpoint_threshold(threshold);
                self.bump_prepare_context_generation();
                Ok(())
            }
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_checkpoint_threshold(&self) -> Result<i64> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => Ok(mv_store.checkpoint_threshold()),
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn set_mvcc_gc_threshold(&self, threshold: i64) -> Result<()> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => {
                mv_store.set_gc_threshold(threshold);
                self.bump_prepare_context_generation();
                Ok(())
            }
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_gc_threshold(&self) -> Result<i64> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => Ok(mv_store.gc_threshold()),
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn set_mvcc_group_commit(&self, enabled: bool) -> Result<()> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => {
                mv_store.set_group_commit_enabled(enabled);
                self.bump_prepare_context_generation();
                Ok(())
            }
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_group_commit(&self) -> Result<bool> {
        match self.db.get_mv_store().as_ref() {
            Some(mv_store) => Ok(mv_store.group_commit_enabled()),
            None => Err(LimboError::InternalError("MVCC not enabled".into())),
        }
    }

    pub(crate) fn mvcc_tx_should_abort(&self) -> bool {
        match (self.db.get_mv_store().clone(), self.get_mv_tx_id()) {
            (Some(mv_store), Some(tx_id)) => mv_store.tx_should_abort(tx_id),
            _ => false,
        }
    }
}

pub type Row = vdbe::Row;

/// Amphora: one row of [`crate::schema::INDEX_STATES_TABLE`] (name, state) into `states`, as the
/// open path and a reparse read it alike (CP-T1.12).
fn index_state_row(
    row: &Row,
    states: &mut crate::alloc::HashMap<String, crate::schema::IndexState>,
) -> Result<()> {
    let name = crate::util::normalize_ident(row.get::<&str>(0)?);
    let stored = row.get::<i64>(1)?;
    let state = crate::schema::IndexState::from_stored(stored).ok_or_else(|| {
        LimboError::Corrupt(format!(
            "{}: index {name} has state {stored}, not 1 or 2",
            crate::schema::INDEX_STATES_TABLE
        ))
    })?;
    states.try_reserve(1)?;
    states.insert(name, state);
    Ok(())
}

/// Amphora: one row of [`crate::schema::CONSTRAINT_STATES_TABLE`]: a table and a column, as the
/// schema keys them.
fn constraint_state_row(row: &Row, columns: &mut Vec<(String, String)>) -> Result<()> {
    let table = crate::util::normalize_ident(row.get::<&str>(0)?);
    let column = crate::util::normalize_ident(row.get::<&str>(1)?);
    columns.try_reserve(1)?;
    columns.push((table, column));
    Ok(())
}

pub type StepResult = vdbe::StepResult;

#[derive(Default)]
pub struct SymbolTable {
    pub functions: HashMap<String, Arc<function::ExternalFunc>>,
    pub collations: HashMap<u32, Arc<function::ExternalCollation>>,
    pub vtabs: HashMap<String, Arc<VirtualTable>>,
    pub vtab_modules: HashMap<String, Arc<crate::ext::VTabImpl>>,
    pub index_methods: HashMap<String, Arc<dyn IndexMethod>>,
}

impl std::fmt::Debug for SymbolTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SymbolTable")
            .field("functions", &self.functions)
            .field("collations", &self.collations)
            .finish()
    }
}

fn is_shared_library(path: &std::path::Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext == "so" || ext == "dylib" || ext == "dll")
}

pub fn resolve_ext_path(extpath: &str) -> Result<std::path::PathBuf> {
    let path = std::path::Path::new(extpath);
    if !path.exists() {
        if is_shared_library(path) {
            return Err(LimboError::ExtensionError(format!(
                "Extension file not found: {extpath}"
            )));
        };
        let maybe = path.with_extension(std::env::consts::DLL_EXTENSION);
        maybe.exists().then_some(maybe).ok_or_else(|| {
            LimboError::ExtensionError(format!("Extension file not found: {extpath}"))
        })
    } else {
        Ok(path.to_path_buf())
    }
}

impl SymbolTable {
    pub fn new() -> Self {
        Self {
            functions: HashMap::default(),
            collations: HashMap::default(),
            vtabs: HashMap::default(),
            vtab_modules: HashMap::default(),
            index_methods: HashMap::default(),
        }
    }
    pub fn resolve_function(
        &self,
        name: &str,
        arg_count: usize,
    ) -> Option<Arc<function::ExternalFunc>> {
        self.functions
            .get(name)
            .cloned()
            .or_else(|| {
                self.functions
                    .get(&crate::util::normalize_ident(name))
                    .cloned()
            })
            .filter(|func| func.func.matches_arg_count(arg_count))
    }

    pub fn resolve_collation(&self, name: &str) -> Option<CollationSeq> {
        let collation = CollationSeq::known_custom(name)?;
        self.collations
            .contains_key(&collation.id())
            .then_some(collation)
    }

    pub fn extend(&mut self, other: &SymbolTable) {
        for (name, func) in &other.functions {
            self.functions.insert(name.clone(), func.clone());
        }
        for (id, collation) in &other.collations {
            self.collations.insert(*id, collation.clone());
        }
        for (name, vtab) in &other.vtabs {
            self.vtabs.insert(name.clone(), vtab.clone());
        }
        for (name, module) in &other.vtab_modules {
            self.vtab_modules.insert(name.clone(), module.clone());
        }
        for (name, module) in &other.index_methods {
            self.index_methods.insert(name.clone(), module.clone());
        }
    }
}

#[cfg(all(test, feature = "fs"))]
mod tests {
    use super::*;
    use crate::ConnectOpts;
    use crate::SqliteDialect;
    use tempfile::TempDir;

    /// CP25-FIX-1-S4 (`AC-NS.2.1`): record two single fast point lookups (a hit and a miss), a
    /// batch of five with three hits, and one VDBE statement that read 4 rows in 2 seeks, 1 of
    /// them a table seek; expect `read()` to count each lookup as one statement, seek and table
    /// seek and each hit as one row, then expect zeros after `reset()`.
    #[test]
    fn fast_point_lookups_count_as_statements_seeks_and_rows_through_reset() {
        let m = AtomicConnectionMetrics::new();
        m.record_fast_rowid_point(true);
        m.record_fast_rowid_point(false);
        m.record_fast_rowid_points(5, 3);
        let vdbe_run = vdbe::metrics::StatementMetrics {
            rows_read: 4,
            btree_seeks: 2,
            btree_table_seeks: 1,
            ..Default::default()
        };
        m.record_statement(&vdbe_run);

        let r = m.read();
        assert_eq!(r.total_statements, 8);
        assert_eq!(r.aggregate.rows_read, 8);
        assert_eq!(r.aggregate.btree_seeks, 9);
        assert_eq!(r.aggregate.btree_table_seeks, 8);
        assert_eq!(r.max_rows_read_per_statement, 4);

        m.reset();
        let r = m.read();
        assert_eq!(r.total_statements, 0);
        assert_eq!(r.aggregate.rows_read, 0);
        assert_eq!(r.aggregate.btree_seeks, 0);
        assert_eq!(r.aggregate.btree_table_seeks, 0);
        assert_eq!(r.max_rows_read_per_statement, 0);

        m.record_fast_rowid_point(false);
        assert_eq!(m.read().max_rows_read_per_statement, 0);
        m.record_fast_rowid_point(true);
        assert_eq!(m.read().max_rows_read_per_statement, 1);
    }

    /// REV-CP25-FIX-1 P4 + Codex `u64::MAX` wrap (`AC-NS.2.1`): `record_fast_rowid_points` is a
    /// no-op for `runs == 0`, clamps `found` to `runs`, and preserves
    /// `max_rows_read_per_statement == 1` even if `fast_point_hits` wraps past `u64::MAX` to `0`.
    #[test]
    fn fast_point_batch_guards_zero_runs_clamps_hits_and_survives_u64_wrap() {
        let m = AtomicConnectionMetrics::new();

        // runs == 0, found == 1 must be a complete no-op.
        m.record_fast_rowid_points(0, 1);
        let r = m.read();
        assert_eq!(r.total_statements, 0);
        assert_eq!(r.aggregate.rows_read, 0);
        assert_eq!(r.aggregate.btree_seeks, 0);
        assert_eq!(r.aggregate.btree_table_seeks, 0);
        assert_eq!(r.max_rows_read_per_statement, 0);

        // found > runs must clamp hits to runs with zero misses.
        m.record_fast_rowid_points(3, 9);
        let r = m.read();
        assert_eq!(r.total_statements, 3);
        assert_eq!(r.aggregate.rows_read, 3);
        assert_eq!(r.aggregate.btree_seeks, 3);
        assert_eq!(r.aggregate.btree_table_seeks, 3);
        assert_eq!(r.max_rows_read_per_statement, 1);

        // u64::MAX hits + 1 more hit wraps fast_point_hits to 0, yet max_rows_read_per_statement
        // must remain 1.
        m.reset();
        m.record_fast_rowid_points(u64::MAX, u64::MAX);
        m.record_fast_rowid_point(true);
        let r = m.read();
        assert_eq!(r.max_rows_read_per_statement, 1);

        // Reverse order: 1 hit + u64::MAX hits wraps fast_point_hits to 0 and keeps max == 1.
        m.reset();
        m.record_fast_rowid_point(true);
        m.record_fast_rowid_points(u64::MAX, u64::MAX);
        let r = m.read();
        assert_eq!(r.max_rows_read_per_statement, 1);
    }

    fn open_connection_with_opts(path: &std::path::Path, opts: DatabaseOpts) -> Arc<Connection> {
        let io: Arc<dyn IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            path.to_str().unwrap(),
            OpenFlags::default(),
            opts,
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        db.connect(ConnectOpts::new()).unwrap()
    }

    fn open_connection(path: &std::path::Path) -> Arc<Connection> {
        open_connection_with_opts(path, DatabaseOpts::new())
    }

    fn drive_attach(conn: &Arc<Connection>, path: &str, alias: &str) -> Result<()> {
        let mut state = AttachDatabaseState::default();
        loop {
            match conn.attach_database(path, alias, &mut state)? {
                IOResult::Done(()) => return Ok(()),
                IOResult::IO(io) => io.wait(conn.db.io.as_ref())?,
            }
        }
    }

    fn drive_attach_with_config(
        conn: &Arc<Connection>,
        path: &str,
        alias: &str,
        reserved_space: Option<u8>,
    ) -> Result<()> {
        let mut state = AttachDatabaseState::default();
        loop {
            match conn.attach_database_with_config(path, alias, reserved_space, &mut state)? {
                IOResult::Done(()) => return Ok(()),
                IOResult::IO(io) => io.wait(conn.db.io.as_ref())?,
            }
        }
    }

    fn query_single_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
        let mut stmt = conn.prepare(sql).unwrap();
        match stmt.step().unwrap() {
            StepResult::Row => stmt.row().unwrap().get::<i64>(0).unwrap(),
            other => panic!("expected a row, got {other:?}"),
        }
    }

    fn text_value(value: &Value) -> &str {
        match value {
            Value::Text(text) => text.as_str(),
            other => panic!("expected text value, got {other:?}"),
        }
    }

    // given a attached 'alias', return the Database and Pager for that attached database
    fn attached_entry(conn: &Connection, alias: &str) -> (Arc<Database>, Arc<Pager>) {
        let catalog = conn.attached_databases.read();
        let index = *catalog.name_to_index.get(alias).unwrap();
        let entry = catalog.index_to_data.get(&index).unwrap();
        (entry.db.clone(), entry.pager.clone())
    }

    #[test]
    fn test_named_memory_databases_on_same_io_are_distinct() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let draft_db =
            Database::open_file(io.clone(), ":memory:sync-draft", Arc::new(SqliteDialect)).unwrap();
        let synced_db =
            Database::open_file(io, ":memory:sync-synced", Arc::new(SqliteDialect)).unwrap();
        assert!(!Arc::ptr_eq(&draft_db, &synced_db));

        let draft = draft_db.connect(ConnectOpts::new()).unwrap();
        let synced = synced_db.connect(ConnectOpts::new()).unwrap();

        for conn in [&draft, &synced] {
            assert_eq!(conn.get_database_canonical_path(), "");
            assert_eq!(
                conn.list_all_databases(),
                vec![(MAIN_DB_ID, "main".to_string(), String::new())]
            );
        }

        draft
            .execute("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(11)")
            .unwrap();
        synced
            .execute("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(22)")
            .unwrap();

        assert_eq!(query_single_i64(&draft, "SELECT x FROM t"), 11);
        assert_eq!(query_single_i64(&synced, "SELECT x FROM t"), 22);
    }

    #[test]
    fn test_named_memory_database_reopened_on_same_io_sees_same_rows() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());

        let first_db =
            Database::open_file(io.clone(), ":memory:reopen", Arc::new(SqliteDialect)).unwrap();
        let first = first_db.connect(ConnectOpts::new()).unwrap();
        first
            .execute("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(99)")
            .unwrap();

        let second_db = Database::open_file(io, ":memory:reopen", Arc::new(SqliteDialect)).unwrap();
        let second = second_db.connect(ConnectOpts::new()).unwrap();
        assert_eq!(query_single_i64(&second, "SELECT x FROM t"), 99);
    }

    #[test]
    fn test_attach_named_memory_database_reports_empty_path() {
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let conn = open_connection_with_opts(&main_path, DatabaseOpts::new().with_attach(true));

        conn.execute("ATTACH ':memory:aux' AS aux").unwrap();
        conn.execute("CREATE TABLE aux.t(x INTEGER); INSERT INTO aux.t VALUES(5)")
            .unwrap();

        assert_eq!(query_single_i64(&conn, "SELECT x FROM aux.t"), 5);
        let database_list = conn.pragma_query("database_list").unwrap();
        let aux = database_list
            .iter()
            .find(|row| text_value(&row[1]) == "aux")
            .expect("attached aux database must be listed");
        assert_eq!(text_value(&aux[2]), "");
    }

    #[test]
    fn test_named_memory_parent_can_attach_real_file_database() {
        let temp_dir = TempDir::new().unwrap();
        let aux_path = temp_dir.path().join("aux.db");
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file_with_flags(
            io,
            ":memory:named-main",
            OpenFlags::default(),
            DatabaseOpts::new().with_attach(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute(format!("ATTACH '{}' AS aux", aux_path.to_str().unwrap()))
            .unwrap();
        conn.execute("CREATE TABLE aux.t(x INTEGER); INSERT INTO aux.t VALUES(7)")
            .unwrap();
        conn.execute("DETACH aux").unwrap();

        let reopened = open_connection(&aux_path);
        assert_eq!(query_single_i64(&reopened, "SELECT x FROM t"), 7);
    }

    #[test]
    fn test_attach_database_with_config_overrides_reserved_space_before_initialization() {
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let aux_path = temp_dir.path().join("aux.db");
        let conn = open_connection(&main_path);

        drive_attach_with_config(&conn, aux_path.to_str().unwrap(), "aux", Some(48)).unwrap();

        let (attached_db, pager) = attached_entry(&conn, "aux");
        assert!(!attached_db.initialized());
        assert!(!pager.db_initialized());
        assert_eq!(pager.get_reserved_space(), Some(48));
    }

    #[cfg(feature = "checksum")]
    #[test]
    fn test_attach_database_with_config_rejects_reserved_space_below_minimum() {
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let aux_path = temp_dir.path().join("aux.db");
        let conn = open_connection(&main_path);

        let err = drive_attach_with_config(&conn, aux_path.to_str().unwrap(), "aux", Some(0))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "cannot attach database 'aux': reserved space 0 is smaller than attached database minimum 8"
        );
    }

    #[test]
    fn test_fresh_mvcc_attach_installs_wal_before_bootstrap() {
        // this is a test to check that mvcc db on attach with a fresh db, makes the
        // attached db also mvcc
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let aux_path = temp_dir.path().join("aux.db");
        let conn = open_connection(&main_path);

        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        drive_attach(&conn, aux_path.to_str().unwrap(), "aux").unwrap();

        let (attached_db, pager) = attached_entry(&conn, "aux");
        assert!(attached_db.get_mv_store().as_ref().is_some());
        assert!(pager.has_wal());

        conn.execute("CREATE TABLE aux.t(x INTEGER)").unwrap();
        conn.execute("INSERT INTO aux.t VALUES(1)").unwrap();
        conn.execute("PRAGMA aux.wal_checkpoint(TRUNCATE)").unwrap();
    }

    #[test]
    fn test_fresh_mvcc_attach_reuses_database_shared_wal() {
        let temp_dir = TempDir::new().unwrap();
        let main_path = temp_dir.path().join("main.db");
        let aux_path = temp_dir.path().join("aux.db");
        let conn = open_connection(&main_path);

        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        drive_attach(&conn, aux_path.to_str().unwrap(), "aux").unwrap();
        conn.execute("CREATE TABLE aux.t(x INTEGER)").unwrap();
        conn.execute("INSERT INTO aux.t VALUES(1)").unwrap();

        let (attached_db, pager) = attached_entry(&conn, "aux");
        let pager_shared_ptr = pager
            .wal_shared_ptr()
            .expect("fresh MVCC attach must expose WAL shared state in tests");
        let db_shared_ptr = Arc::as_ptr(&attached_db.shared_wal) as usize;

        assert_eq!(pager_shared_ptr, db_shared_ptr);
    }

    #[test]
    fn test_temp_tables_are_connection_local_and_shadow_main() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("main.db");
        let conn1 = open_connection(&db_path);

        conn1.execute("CREATE TABLE t(x INTEGER)").unwrap();
        conn1.execute("INSERT INTO main.t VALUES(1)").unwrap();
        let conn2 = open_connection(&db_path);
        conn1.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
        conn1.execute("INSERT INTO temp.t VALUES(2)").unwrap();

        assert_eq!(query_single_i64(&conn1, "SELECT x FROM t"), 2);
        assert_eq!(query_single_i64(&conn1, "SELECT x FROM main.t"), 1);
        assert_eq!(query_single_i64(&conn2, "SELECT x FROM t"), 1);

        let err = conn2
            .prepare("SELECT x FROM temp.t")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("no such table"),
            "expected no such table error, got: {err}"
        );
    }

    #[test]
    fn test_reprepare_after_temp_store_reset_does_not_panic() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("main.db");
        let conn = open_connection(&db_path);

        conn.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
        let mut stmt = conn.prepare("SELECT x FROM t").unwrap();

        conn.execute("PRAGMA temp_store = MEMORY").unwrap();

        let err = stmt.step().unwrap_err().to_string();
        assert!(
            err.contains("no such table"),
            "expected no such table after temp reset, got: {err}"
        );
    }

    #[test]
    fn test_prepared_insert_checks_constraints_after_ignore_check_constraints_off() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("main.db");
        let conn = open_connection(&db_path);

        conn.execute("CREATE TABLE t1(a CHECK (a > 0))").unwrap();
        conn.execute("PRAGMA ignore_check_constraints = ON")
            .unwrap();
        let mut stmt = conn.prepare("INSERT INTO t1 VALUES (-1)").unwrap();
        conn.execute("PRAGMA ignore_check_constraints = OFF")
            .unwrap();

        let err = stmt.run_ignore_rows().unwrap_err().to_string();
        assert!(err.contains("CHECK constraint failed"), "got: {err}");
    }

    #[test]
    fn test_temp_trigger_abort_rolls_back_temp_writes_without_panicking() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("main.db");
        let conn = open_connection(&db_path);

        conn.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
        conn.execute("CREATE TEMP TABLE u(y INTEGER)").unwrap();
        conn.execute(
            "CREATE TRIGGER tr BEFORE INSERT ON temp.t BEGIN \
             INSERT INTO u VALUES (NEW.x); \
             SELECT RAISE(ABORT, 'boom'); \
             END;",
        )
        .unwrap();

        let err = conn.execute("INSERT INTO temp.t VALUES(1)").unwrap_err();
        assert!(
            err.to_string().contains("boom"),
            "expected trigger abort error, got: {err}"
        );
        assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.u"), 0);
        assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.t"), 0);
    }

    #[test]
    fn test_temp_trigger_abort_rolls_back_main_and_temp_writes() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("main.db");
        let conn = open_connection(&db_path);

        conn.execute("CREATE TABLE m(x INTEGER)").unwrap();
        conn.execute("CREATE TEMP TABLE t(x INTEGER)").unwrap();
        conn.execute("CREATE TEMP TABLE u(y INTEGER)").unwrap();
        conn.execute(
            "CREATE TRIGGER tr BEFORE INSERT ON temp.t BEGIN \
             INSERT INTO m VALUES (NEW.x); \
             INSERT INTO u VALUES (NEW.x); \
             SELECT RAISE(ABORT, 'boom'); \
             END;",
        )
        .unwrap();

        let err = conn.execute("INSERT INTO temp.t VALUES(1)").unwrap_err();
        assert!(
            err.to_string().contains("boom"),
            "expected trigger abort error, got: {err}"
        );
        assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM main.m"), 0);
        assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.u"), 0);
        assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM temp.t"), 0);
    }

    #[test]
    fn test_distinct_triggers_with_same_name_in_different_schemas_can_fire_nested() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("main.db");
        let conn = open_connection(&db_path);

        conn.execute("CREATE TABLE src(x INTEGER)").unwrap();
        conn.execute("CREATE TABLE dst(y INTEGER)").unwrap();
        conn.execute("CREATE TABLE audit(z INTEGER)").unwrap();
        conn.execute(
            "CREATE TRIGGER shared_name AFTER INSERT ON dst BEGIN \
             INSERT INTO audit VALUES (NEW.y); \
             END;",
        )
        .unwrap();
        conn.execute(
            "CREATE TEMP TRIGGER shared_name AFTER INSERT ON main.src BEGIN \
             INSERT INTO dst VALUES (NEW.x); \
             END;",
        )
        .unwrap();

        conn.execute("INSERT INTO src VALUES(7)").unwrap();

        assert_eq!(query_single_i64(&conn, "SELECT COUNT(*) FROM main.dst"), 1);
        assert_eq!(query_single_i64(&conn, "SELECT SUM(z) FROM main.audit"), 7);
    }

    /// A committed `setval(X, false)` stores an unconsumed sequence value.
    /// After sequence initialization reloads persisted state, the in-memory
    /// sequence must still represent that value as unconsumed, so the next
    /// `nextval()` returns `X` rather than advancing past it.
    /// Disk-only sequence design: setval(value, is_called=false) must be
    /// observable as the next nextval() result. Previously this exercised
    /// the in-memory-atomic reseeding path; that path no longer exists,
    /// but the user-visible contract still holds because every nextval
    /// reads the backing-table watermark and applies is_called semantics
    /// in op_sequence_compute_next.
    #[test]
    fn test_setval_uncalled_emits_stored_value_as_next() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("seq_init.db");
        let conn = open_connection_with_opts(&path, DatabaseOpts::new());

        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        conn.execute("CREATE SEQUENCE s START 1 INCREMENT 3")?;
        conn.execute("SELECT setval('s', 13, 0)")?;

        let next_val = query_single_i64(&conn, "SELECT nextval('s')");
        assert_eq!(
            next_val, 13,
            "setval(13, false) committed: next nextval must return 13"
        );
        Ok(())
    }
}
