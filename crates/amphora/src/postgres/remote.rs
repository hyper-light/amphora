//! Stateful single-group remote PostgreSQL execution over multiplexed peer links
//! (`MUX_PG_REMOTE`, `R48 §5.4–5.5`, `AC-T1.14.3`).
//!
//! Keeps single-group transactions (`BEGIN; UPDATE ...; SELECT ...; INSERT history; END;`) pinned
//! to one target range leader through `COMMIT` or `ROLLBACK` with zero xgroup coordinator and zero
//! 2PC holds. Carries `(txn_id, req_id)` for idempotent commit-reply handling across transient link
//! drops, bounds all queues and tables by session/budget limits (`CLAUDE.md §2`,
//! `no-picked-constants`), spawns zero idle threads until the first remote hop arrives, and wakes
//! client sessions event-driven (`Waker`, zero polling).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyper_durable::Point;
use serde::{Deserialize, Serialize};

use crate::memory::Budget;
use crate::postgres::catalog::{
    ADMIN_SHUTDOWN, CONFIGURATION_LIMIT_EXCEEDED, EscrowIntType, KeyMap, TableRangeEpoch,
};
use crate::postgres::databases::{PgDatabases, TableSeqDefault};
use crate::postgres::execute::{
    EscrowAddExecOutcome, Executor, IndexBackfillScanArgs, SessionRole, StageIntentOutcome,
};
use crate::postgres::extended::Message;
use crate::postgres::runtime::PgRuntime;
use crate::postgres::session::{Flow, Statements};
use crate::postgres::wire::{self, PgError, Severity, SqlState};
use crate::replication::{
    ActivePgIntentSummary, PG_INTENT_CONFLICT_WHAT, PG_INTENT_DECISION_MISMATCH_WHAT,
    PgAnchorStatus, PgIntentConflict, PgIntentOp, PgIntentOutcome, PgIntentParticipantState,
    PgIntentPriority, PgIntentTxnId, Prepared as ReplicatedPrepared, RangeFenceOp, RouteFence,
    SNAPSHOT_CHUNK_TARGET_BYTES, STALE_SCHEMA_WHAT, advance_hlc_ns, decode_pg_intent_conflict,
    is_stale_range_refusal, is_stale_schema_refusal,
};
use crate::reshard::{GroupId, NodeId, Pos, Span};
use crate::schema_f1::SchemaLease;
use crate::serve::MuxPeerHub;

const TARGET: &str = "amphora.postgres.remote";

/// Globally unique identity for one stateful single-group remote transaction (`safe-to-rerun`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RemoteTxnId {
    pub origin: u64,
    pub seq: u64,
}

/// Transaction isolation level forwarded to a remote single-group executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemoteIsolation {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

/// One typed operation on the lazy internal `__amphora_pg_unique_keys` registry (`W49-5b`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UniqueKeyOp {
    /// Lazily ensures `__amphora_pg_unique_keys` exists on the target group.
    EnsureTable,
    /// Claims `(index_key, ukey_hex)` for `owner_pk`, failing with SQLSTATE `23505` if another row
    /// already holds the key.
    Claim {
        index_key: String,
        constraint_name: String,
        ukey_hex: String,
        key_slot: i64,
        owner_pk: String,
    },
    /// Releases `(index_key, ukey_hex)` atomically inside the caller's transaction.
    Release { index_key: String, ukey_hex: String },
    /// Removes all global unique-key entries belonging to one dropped/reverted index.
    DropIndex { index_key: String },
    /// Removes all global unique-key entries belonging to a dropped table (`"{table}:"` prefix).
    DropTable { table_prefix: String },
    /// Probes whether `(index_key, ukey_hex)` is currently committed in `__amphora_pg_unique_keys`.
    Probe { index_key: String, ukey_hex: String },
    /// Releases `(index_key, ukey_hex)` ONLY when still owned by `owner_pk` so stale backfill
    /// cleanup can never delete a claim installed by a newer row (`W49-5c` B11, append-only).
    ReleaseIfOwner {
        index_key: String,
        ukey_hex: String,
        owner_pk: String,
    },
    /// Atomically promotes a verified backfill claim from its temporary job-tagged owner
    /// (`temp_owner_pk`) to the row's real `real_owner_pk` (`B10`, `safe-to-rerun`, append-only).
    ConfirmBackfill {
        index_key: String,
        ukey_hex: String,
        temp_owner_pk: String,
        real_owner_pk: String,
    },
    /// Sweeps any unconfirmed backfill claims left behind by a crashed/aborted online backfill
    /// job (`owner_pk LIKE owner_prefix || '%'`), leaving confirmed & foreground claims untouched
    /// (`B10`, `safe-to-rerun`, append-only).
    SweepUnconfirmedBackfill {
        index_key: String,
        owner_prefix: String,
    },
}

/// Authoritative sequence DDL / control operation routed to the database's `home` group (`W49-5b`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SequenceControlOp {
    Create {
        name: String,
        if_not_exists: bool,
        start: i64,
        increment: i64,
        min_value: i64,
        max_value: i64,
        cache_size: i64,
        cycle: bool,
    },
    Alter {
        name: String,
        if_exists: bool,
        increment: Option<i64>,
        min_value: Option<i64>,
        max_value: Option<i64>,
        start: Option<i64>,
        restart: Option<Option<i64>>,
        cache_size: Option<i64>,
        cycle: Option<bool>,
    },
    Drop {
        name: String,
        if_exists: bool,
    },
    SetVal {
        name: String,
        value: i64,
        is_called: bool,
    },
    RegisterTableDefaults {
        table_name: String,
        defaults: Vec<TableSeqDefault>,
    },
    FetchTableDefaults {
        table_name: String,
    },
    DropTableDefaults {
        table_name: String,
    },
}

/// Result of executing one [`SequenceControlOp`] on the authoritative home group (`W49-5b`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceControlOutcome {
    Done {
        value: Option<i64>,
        epoch: u64,
        invalidate_seq: Option<String>,
        notice: Option<String>,
        tag: String,
    },
    TableDefaults(Vec<TableSeqDefault>),
}

/// One PostgreSQL statement payload routed to a target group's executor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemoteStmt {
    Simple {
        sql: String,
    },
    Extended {
        sql: String,
        param_oids: Vec<u32>,
        raw_bind_bytes: Vec<u8>,
        max_rows: i32,
    },
    /// Internal `__amphora_pg_unique_keys` operations executed inside the same MVCC transaction
    /// and Parallel Commit intent as the base row's DML (`W49-5b`).
    UniqueOps {
        ops: Vec<UniqueKeyOp>,
    },
    /// Local Doppel escrow part delta applied atomically inside the target group's Raft
    /// transaction with a `CheckEscrowFence` barrier (`AC-T1.14.7`, append-only).
    EscrowAdd {
        table_oid: u32,
        pk_key: String,
        col_name: String,
        epoch: u64,
        delta: i128,
    },
}

/// Result of inspecting a candidate hot row on its `owner_group` before activating a Doppel local
/// escrow grant (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowRowInspection {
    pub eligible: bool,
    pub base_value: Option<i128>,
    pub check_min: Option<i128>,
    pub check_max: Option<i128>,
}

/// Parameters for inspecting a candidate escrowed row on `owner_group` (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowInspectRowArgs {
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub pk_key: String,
    pub col_name: String,
}

/// Parameters for installing one durable local escrow part row on a holder/owner group
/// (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowInstallPartArgs {
    pub table_oid: u32,
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub pk_key: String,
    pub col_name: String,
    pub epoch: u64,
    pub pos_remaining: i128,
    pub neg_remaining: i128,
    /// When `Some(b)` (on `owner_group`), atomically verifies the base row's current value still
    /// equals `b` and touches the row inside the same Raft txn so any in-flight direct write on
    /// `owner_group` conflicts and retries (`no-shared-writes`).
    pub expected_owner_base: Option<i128>,
}

/// Parameters for fencing `epoch` in Raft and reading committed `delta_sum` (`safe-to-rerun`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowFenceReadArgs {
    pub table_oid: u32,
    pub pk_key: String,
    pub col_name: String,
    pub epoch: u64,
    pub fence_min_epoch: u64,
}

/// Parameters for reading one committed local escrow part (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowReadPartArgs {
    pub table_oid: u32,
    pub pk_key: String,
    pub col_name: String,
    pub epoch: u64,
    pub read_ts: Option<u64>,
    pub check_folded: bool,
}

/// Parameters for idempotently folding summed holder deltas onto `owner_group` (`safe-to-rerun`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowFoldArgs {
    pub table_oid: u32,
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub pk_key: String,
    pub col_name: String,
    pub int_type: EscrowIntType,
    pub epoch: u64,
    pub total_delta: i128,
}

/// Parameters for deleting a participant's local escrow part row for `epoch` (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowDeletePartArgs {
    pub table_oid: u32,
    pub pk_key: String,
    pub col_name: String,
    pub epoch: u64,
}

/// What one bounded multi-range `WriteOnly` backfill batch executes on a shard (`AC-T1.14.5`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackfillBatchAction {
    /// Scans rows in primary-key order and fills any `NULL` column entries with `default_sql`.
    FillColumnDefault {
        column_name: String,
        default_sql: Option<String>,
    },
    /// Scans rows to verify/cover secondary index entries during `WriteOnly` (and extract
    /// `(owner_pk, indexed_col_values)` for cross-range global `UNIQUE` index population).
    VerifyIndexRange {
        index_name: String,
        columns: Vec<String>,
        #[serde(default)]
        unique: bool,
        #[serde(default)]
        nulls_not_distinct: bool,
        #[serde(default)]
        pk_columns: Vec<String>,
    },
}

/// Lossless engine-level cell value transferred during online SQL reshard copy, catch-up, and
/// `KeyMap::Local` drain (`AC-T1.14.6`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ExportCell {
    Null,
    Int(i64),
    FloatBits(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl ExportCell {
    /// Converts an `amphora_engine::Value` bit-for-bit losslessly into [`ExportCell`].
    #[must_use]
    pub fn from_engine(v: &amphora_engine::Value) -> Self {
        match v {
            amphora_engine::Value::Null => Self::Null,
            amphora_engine::Value::Numeric(amphora_engine::Numeric::Integer(i)) => Self::Int(*i),
            amphora_engine::Value::Numeric(amphora_engine::Numeric::Float(f)) => {
                Self::FloatBits(f64::from(*f).to_bits())
            }
            amphora_engine::Value::Text(t) => Self::Text(t.as_str().to_owned()),
            amphora_engine::Value::Blob(b) => Self::Blob(b.clone()),
        }
    }

    /// Reconstructs the exact `amphora_engine::Value`.
    #[must_use]
    pub fn to_engine(&self) -> amphora_engine::Value {
        match self {
            Self::Null => amphora_engine::Value::Null,
            Self::Int(i) => amphora_engine::Value::from_i64(*i),
            Self::FloatBits(bits) => amphora_engine::Value::from_f64(f64::from_bits(*bits)),
            Self::Text(s) => amphora_engine::Value::build_text(s.clone()),
            Self::Blob(b) => amphora_engine::Value::from_blob(b.clone()),
        }
    }

    /// Approximate serialized byte footprint for chunk-budget pacing (`SNAPSHOT_CHUNK_TARGET_BYTES`).
    #[must_use]
    pub fn approx_bytes(&self) -> usize {
        match self {
            Self::Null => 1,
            Self::Int(_) | Self::FloatBits(_) => 9,
            Self::Text(s) => s.len().saturating_add(5),
            Self::Blob(b) => b.len().saturating_add(5),
        }
    }
}

/// One exported SQL table row with its source `_rowid_` and lossless column cells (`AC-T1.14.6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportRow {
    pub rowid: i64,
    pub cells: Vec<ExportCell>,
}

impl ExportRow {
    #[must_use]
    pub fn approx_bytes(&self) -> usize {
        self.cells
            .iter()
            .fold(std::mem::size_of::<Self>(), |acc, c| {
                acc.saturating_add(c.approx_bytes())
            })
    }
}

/// Metadata & key-weight snapshot of one table on a source shard for online resharding (`AC-T1.14.6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReshardTableInfo {
    pub table_oid: u32,
    pub table_name: String,
    pub table_sql: String,
    pub index_sqls: Vec<String>,
    pub columns: Vec<(String, u32)>,
    pub pk_columns: Vec<String>,
    pub key_map: KeyMap,
    pub key_weights: Vec<(Pos, u64)>,
    pub row_count: u64,
    pub approx_bytes: u64,
    pub applied_index: u64,
}

/// Export metadata for one `KeyMap::Local` table discovered during `drain_local_holder_to_home`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalTableExportSpec {
    #[serde(default)]
    pub table_oid: u32,
    pub table_name: String,
    pub table_sql: String,
    pub columns: Vec<(String, u32)>,
}

/// One committed row exported from `__amphora_pg_unique_keys` for unique-owner migration across
/// `Split` / `Move` / `Merge` (`AC-T1.14.6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UniqueKeyRowRecord {
    pub index_key: String,
    pub ukey_hex: String,
    pub owner_pk: String,
}

/// Authoritative Raft-ordered fence/intent control operation executed on a source or target shard
/// during online resharding (`AC-T1.14.6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReshardFenceControlOp {
    FenceSubSpan {
        table_id: u32,
        span: Span,
        key_map: KeyMap,
    },
    UnfenceSubSpan {
        table_id: u32,
    },
    SetIncoming {
        table_id: u32,
        span: Option<Span>,
        key_map: Option<KeyMap>,
    },
    InstallRangeFence {
        table_id: u32,
        span: Option<Span>,
        epoch: TableRangeEpoch,
        key_map: Option<KeyMap>,
    },
    ClearRangeFence {
        table_id: u32,
    },
    QueryAppliedAndIntents,
    /// Queries a group's durably applied `TableRangeEpoch` for `table_id` (`AC-T1.14.6`).
    QueryTableRangeEpoch {
        table_id: u32,
    },
    /// Durably fences all `KeyMap::Local` writes on a draining local-holder group before final
    /// export and retirement (`AC-T1.14.6`).
    FenceLocalDrain,
}

/// Parameters for [`RemotePgHub::reshard_prepare_target_on_group`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReshardPrepareTargetArgs {
    pub table_oid: u32,
    pub table_name: String,
    pub table_sql: String,
    pub index_sqls: Vec<String>,
    pub schema_version: u64,
    pub lease_horizon_hlc: u64,
    pub prior_lease_horizon_hlc: u64,
    pub ensure_unique_table: bool,
}

/// Parameters for [`RemotePgHub::reshard_export_chunk_on_group`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReshardExportChunkArgs {
    pub table_name: String,
    pub columns: Vec<(String, u32)>,
    pub key_map: KeyMap,
    pub span: Span,
    pub after_rowid: Option<i64>,
    pub max_bytes: usize,
}

/// Parameters for [`RemotePgHub::reshard_import_chunk_on_group`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReshardImportChunkArgs {
    pub table_id: u32,
    pub table_name: String,
    pub columns: Vec<String>,
    pub pk_columns: Vec<String>,
    pub allowed_span: Option<Span>,
    pub rows: Vec<ExportRow>,
    pub delete_pks: Vec<Vec<ExportCell>>,
    pub local_drain_source: Option<GroupId>,
}

/// Parameters for [`RemotePgHub::reshard_sweep_chunk_on_group`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReshardSweepChunkArgs {
    pub table_id: u32,
    pub table_name: String,
    pub columns: Vec<(String, u32)>,
    pub key_map: KeyMap,
    pub garbage_span: Span,
    pub after_rowid: Option<i64>,
    pub max_rows: usize,
}

/// Outcome returned by [`RemotePgHub::reshard_export_chunk_on_group`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReshardExportedChunk {
    pub rows: Vec<ExportRow>,
    pub last_scanned_rowid: Option<i64>,
    pub exhausted: bool,
    pub applied_index: u64,
}

/// Outcome returned by [`RemotePgHub::reshard_sweep_chunk_on_group`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReshardSweptChunk {
    pub deleted: u64,
    pub last_scanned_rowid: Option<i64>,
    pub exhausted: bool,
}

/// Operation kind carried inside [`RemotePgRequest`] (`no-implicit-states`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemoteReqKind {
    /// Single-statement autocommit execution and Raft commit in one round-trip.
    Autocommit { stmt: RemoteStmt },
    /// Begin a stateful single-group explicit transaction and run its first statement in one hop.
    BeginAndExec {
        stmt: RemoteStmt,
        isolation: RemoteIsolation,
        read_only: bool,
    },
    /// Like [`Self::BeginAndExec`], carrying an optional cross-group snapshot read timestamp
    /// (`REPEATABLE READ` / `SERIALIZABLE`) so newly touched groups never leak post-snapshot writes
    /// (`AC-T1.14.5`).
    BeginAndExecAt {
        stmt: RemoteStmt,
        isolation: RemoteIsolation,
        read_only: bool,
        read_ts: Option<u64>,
    },
    /// Execute a subsequent statement inside an open stateful remote transaction.
    Exec { stmt: RemoteStmt },
    /// Commit the open stateful remote transaction in one single-group Raft proposal (zero 2PC).
    Commit,
    /// Roll back and clean up the open stateful remote transaction (idempotent).
    Rollback,
    /// Execute a read-only query against a target group for multi-group scatter-gather reads.
    ReadQuery { stmt: RemoteStmt },
    /// Like [`Self::ReadQuery`], carrying an optional cross-group snapshot read timestamp
    /// (`REPEATABLE READ` / `SERIALIZABLE`) enforced linearly before reading (`AC-T1.14.5`).
    ReadQueryAt {
        stmt: RemoteStmt,
        read_ts: Option<u64>,
    },
    /// Stage the open stateful remote transaction's speculative capture as a durable invisible
    /// PG intent (`PgIntentOp::Stage`) in ONE Raft consensus round (`Protocol::Parallel`,
    /// `AC-T1.14.4`).
    StageIntent {
        pg_txn: PgIntentTxnId,
        anchor_group: GroupId,
        priority: PgIntentPriority,
        commit_ts: u64,
        staging_participants: Option<Vec<GroupId>>,
        validate_reads: bool,
    },
    /// Linearizable read of `pg_txn`'s durable anchor record on the anchor group (`AC-T1.14.4`).
    QueryAnchor { pg_txn: PgIntentTxnId },
    /// Write-once anchor decision (`Staging -> Committed/Aborted` or `None -> Aborted`) returning
    /// the authoritative standing decision (`AC-T1.14.4`).
    PreventAnchor {
        pg_txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        commit_ts: u64,
    },
    /// Linearizable participant intent state query; when `prevent_if_absent` is `true`, durably
    /// writes an `Aborted` tombstone if absent so late `StageIntent` messages are permanently
    /// refused (`AC-T1.14.4`).
    QueryIntentState {
        pg_txn: PgIntentTxnId,
        prevent_if_absent: bool,
    },
    /// Idempotent participant/anchor intent resolution (`Commit` materializes stored invisible
    /// ops to visible tables; `Abort` drops the invisible intent cleanly; `AC-T1.14.4`).
    ResolveIntent {
        pg_txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        commit_ts: u64,
        finalize_anchor: bool,
    },
    /// Wraps any statement/transaction RPC with an F1 expected schema version and optional lease
    /// expiry HLC (`None` / unwrapped on unsplit `schema_version == 0` DBs -> 0 extra wire bytes,
    /// `AC-T1.14.5`).
    SchemaFenced {
        expected_schema_version: u64,
        lease_expiry_hlc: Option<u64>,
        inner: Box<RemoteReqKind>,
    },
    /// Installs an F1 schema phase fence (and optional atomic shard DDL) into a target range
    /// group's Raft log (`AC-T1.14.5`, `safe-to-rerun`).
    ApplySchemaPhase {
        schema_version: u64,
        lease_horizon_hlc: u64,
        prior_lease_horizon_hlc: u64,
        ddl_sql: Option<String>,
    },
    /// Pushes a coordinator-granted F1 schema lease to a peer node so it immediately adopts the
    /// new schema version without waiting for lease expiry (`AC-T1.14.5`).
    AdoptSchemaLease {
        schema_version: u64,
        lease_expiry_hlc: u64,
    },
    /// Runs one bounded, paced, idempotent `WriteOnly` backfill batch on a target range group
    /// (`AC-T1.14.5`, `schema_f1::backfill`).
    BackfillBatch {
        expected_schema_version: u64,
        table_name: String,
        pk_column: String,
        after_pk: Option<i64>,
        max_rows: usize,
        action: BackfillBatchAction,
    },
    /// Executes an autocommit control operation on `__amphora_pg_unique_keys` (`W49-5b`).
    UniqueKeyControl { op: UniqueKeyOp },
    /// Allocates a durable monotonic block of sequence values from the home group's Raft log
    /// (`W49-5b`, `AC-T1.14.5`).
    AllocateSequenceBlock {
        seq_name: String,
        requested_count: u64,
    },
    /// Executes an authoritative sequence DDL / `setval` / default metadata op on `home` (`W49-5b`).
    SequenceControl { op: SequenceControlOp },
    /// Invalidates cached per-node sequence block(s) after `setval` / `ALTER SEQUENCE` / `DROP SEQUENCE`.
    InvalidateSequenceCache {
        seq_name: Option<String>,
        epoch: u64,
    },
    /// Executes an engine-level DDL statement (`CREATE TABLE`, `CREATE INDEX`, etc.) on the
    /// database's authoritative `home` group leader (`W49-5b`).
    ExecHomeDdl { sql: String },
    /// Inspects a table's DDL, schema, and bounded key-position weights on a source shard
    /// (`AC-T1.14.6`).
    ReshardInspectTable {
        table_name: String,
        span: Span,
        key_map_hint: Option<KeyMap>,
    },
    /// Clones a table's exact DDL (preserving `pg_class.oid`), secondary indexes, F1 schema fence,
    /// and `__amphora_pg_unique_keys` table onto a target shard (`AC-T1.14.6`).
    ReshardPrepareTarget(ReshardPrepareTargetArgs),
    /// Exports one bounded chunk of rows belonging to `(table_name, span)` at a linearizable
    /// `read_index_pg` snapshot (`AC-T1.14.6`).
    ReshardExportChunk(ReshardExportChunkArgs),
    /// Idempotently upserts exported rows (and deletes removed PKs) onto a target shard or drains
    /// `KeyMap::Local` rows into `home` (`AC-T1.14.6`).
    ReshardImportChunk(ReshardImportChunkArgs),
    /// Executes an authoritative Raft-ordered range fence or active-intent inspection op on a
    /// source or target shard (`AC-T1.14.6`).
    ReshardFenceControl { op: ReshardFenceControlOp },
    /// Sweeps one bounded chunk of migrated-away (`Holding::garbage`) rows strictly inside
    /// `(table_id, garbage_span)` (`AC-T1.14.6`).
    ReshardSweepChunk(ReshardSweepChunkArgs),
    /// Lists all user `KeyMap::Local` tables residing on a non-home group for `drain_local_holder_to_home`.
    ReshardListLocalTables,
    /// Lists committed `__amphora_pg_unique_keys` rows matching `table_prefix` for unique-owner
    /// migration across reshard cutover (`AC-T1.14.6`).
    ReshardListUniqueKeys { table_prefix: String },
    /// Inspects a candidate escrowed row on `owner_group` (`AC-T1.14.7`, append-only).
    EscrowInspectRow(Box<EscrowInspectRowArgs>),
    /// Installs a durable local allowance row in `__amphora_pg_escrow_parts` (`AC-T1.14.7`).
    EscrowInstallPart(Box<EscrowInstallPartArgs>),
    /// Durably fences `epoch` in Raft and reads the committed `delta_sum` (`safe-to-rerun`).
    EscrowFenceAndReadDelta(Box<EscrowFenceReadArgs>),
    /// Reads one committed local escrow part's `delta_sum` at linearizable read index / `read_ts`.
    EscrowReadPart(Box<EscrowReadPartArgs>),
    /// Idempotently folds `total_delta` onto `owner_group`'s base row keyed by `(key, epoch)`.
    EscrowFoldOnOwner(Box<EscrowFoldArgs>),
    /// Deletes a participant's local escrow part row for `epoch` after folding (`AC-T1.14.7`).
    EscrowDeletePart(Box<EscrowDeletePartArgs>),
    /// Wraps a user SQL request with the coordinator's observed Group 1 `escrow_next_epoch` so
    /// an `owner_group` with an active escrow grant rejects stale reads/writes with `StaleRange`
    /// (`AC-T1.14.7`, append-only).
    EscrowFenced {
        caller_escrow_epoch: u64,
        inner: Box<RemoteReqKind>,
    },
}

/// Correlated request sent from a client-facing gateway node to a target range group's leader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemotePgRequest {
    pub txn_id: RemoteTxnId,
    pub req_id: u64,
    pub database: String,
    pub group: GroupId,
    pub role: String,
    pub superuser: bool,
    pub time_zone: String,
    pub route_fences: Vec<RouteFence>,
    pub kind: RemoteReqKind,
}

impl RemotePgRequest {
    /// Stamps an F1 expected schema version and optional lease expiry onto this request.
    /// No-op (`0` extra wire bytes) when `expected_schema_version` is `None`.
    #[must_use]
    pub fn with_schema_fence(
        mut self,
        expected_schema_version: Option<u64>,
        lease_expiry_hlc: Option<u64>,
    ) -> Self {
        if let Some(version) = expected_schema_version {
            let inner = match self.kind {
                RemoteReqKind::SchemaFenced { inner, .. } => *inner,
                other => other,
            };
            self.kind = RemoteReqKind::SchemaFenced {
                expected_schema_version: version,
                lease_expiry_hlc,
                inner: Box::new(inner),
            };
        }
        self
    }

    /// Stamps the coordinator's observed Group 1 `escrow_next_epoch` onto this request so an
    /// `owner_group` with an active escrow grant rejects stale reads/writes with `StaleRange`.
    /// No-op (`0` extra wire bytes) when `caller_escrow_epoch == 0` (`AC-T1.14.7`).
    #[must_use]
    pub fn with_escrow_fence(mut self, caller_escrow_epoch: u64) -> Self {
        if caller_escrow_epoch > 0 {
            let inner = match self.kind {
                RemoteReqKind::EscrowFenced { inner, .. } => *inner,
                other => other,
            };
            self.kind = RemoteReqKind::EscrowFenced {
                caller_escrow_epoch,
                inner: Box::new(inner),
            };
        }
        self
    }

    /// Returns the expected F1 schema version carried by this request, if any.
    #[must_use]
    pub fn expected_schema_version(&self) -> Option<u64> {
        let mut cur = &self.kind;
        loop {
            match cur {
                RemoteReqKind::SchemaFenced {
                    expected_schema_version,
                    ..
                }
                | RemoteReqKind::BackfillBatch {
                    expected_schema_version,
                    ..
                } => return Some(*expected_schema_version),
                RemoteReqKind::EscrowFenced { inner, .. } => {
                    cur = inner.as_ref();
                }
                _ => return None,
            }
        }
    }
}

/// Wire-serializable PostgreSQL error preserving SQLSTATE, severity, detail, and hint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WirePgError {
    pub code: String,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
    pub fatal: bool,
}

impl WirePgError {
    #[must_use]
    pub fn from_pg(err: &PgError) -> Self {
        Self {
            code: err.code.code().to_owned(),
            message: err.message.clone(),
            detail: err.detail.clone(),
            hint: err.hint.as_deref().map(str::to_owned),
            fatal: err.severity == Severity::Fatal,
        }
    }

    #[must_use]
    pub fn into_pg(self) -> PgError {
        let code = sqlstate_from_str(&self.code);
        let mut err = if self.fatal {
            PgError::fatal(code, self.message)
        } else {
            PgError::error(code, self.message)
        };
        if let Some(detail) = self.detail {
            err = err.with_detail(detail);
        }
        if let Some(hint) = self.hint {
            err = err.with_hint(hint);
        }
        err
    }
}

fn sqlstate_from_str(code: &str) -> SqlState {
    match code {
        "0A000" => SqlState::FEATURE_NOT_SUPPORTED,
        "22003" => SqlState::new("22003"),
        "23502" => SqlState::new("23502"),
        "23503" => SqlState::new("23503"),
        "23505" => SqlState::new("23505"),
        "23514" => SqlState::new("23514"),
        "25000" => SqlState::new("25000"),
        "25006" => SqlState::new("25006"),
        "25P02" => SqlState::new("25P02"),
        "3D000" => SqlState::INVALID_CATALOG_NAME,
        "40001" => SqlState::new("40001"),
        "42601" => SqlState::SYNTAX_ERROR,
        "42P01" => SqlState::new("42P01"),
        "53200" => SqlState::OUT_OF_MEMORY,
        "53300" => SqlState::TOO_MANY_CONNECTIONS,
        "53400" => CONFIGURATION_LIMIT_EXCEEDED,
        "54000" => SqlState::new("54000"),
        "57P01" => ADMIN_SHUTDOWN,
        "57P03" => crate::postgres::catalog::CANNOT_CONNECT_NOW,
        "57014" => SqlState::new("57014"),
        "08006" => SqlState::new("08006"),
        "XX000" => SqlState::INTERNAL_ERROR,
        _ => SqlState::INTERNAL_ERROR,
    }
}

/// Correlated reply returned from the range leader back to the client-facing gateway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemotePgReply {
    /// Exact PostgreSQL v3 backend wire messages produced by the remote group executor.
    Wire {
        bytes: Vec<u8>,
        leader_work_ns: u64,
        queue_wait_ns: u64,
    },
    /// Clean completion carrying no wire payload (idempotent rollback / cleanup).
    Ok {
        leader_work_ns: u64,
        queue_wait_ns: u64,
    },
    /// Target node is not currently the Raft leader for `group`.
    NotLeader { leader: Option<u64> },
    /// Raft-apply range fence rejected the proposal (`StaleRange`).
    StaleRange { message: String },
    /// Target shard's applied F1 schema version or lease rejected the statement (`StaleSchema`,
    /// PG `40001`, detail `stale_schema`; `AC-T1.14.5`).
    StaleSchema {
        expected: u64,
        found: u64,
        message: String,
    },
    /// Bounded `WriteOnly` backfill batch outcome on one range group (`AC-T1.14.5`).
    BackfillBatchResult {
        last_pk: Option<i64>,
        rows_scanned: u64,
        rows_updated: u64,
        exhausted: bool,
        elapsed_ns: u64,
        waiting_ops: u64,
        #[serde(default)]
        unique_rows: Vec<(String, Vec<Option<String>>)>,
    },
    /// Result of probing `__amphora_pg_unique_keys` (`exists` = `true` when key is committed).
    UniqueProbeResult { exists: bool },
    /// Durable monotonic sequence block persisted on the home group's Raft log (`W49-5b`).
    SequenceBlock {
        first: i64,
        end: i64,
        increment: i64,
        epoch: u64,
    },
    /// Outcome of a home-group [`SequenceControlOp`] (`W49-5b`).
    SequenceControlResult {
        value: Option<i64>,
        epoch: u64,
        notice: Option<String>,
        tag: String,
    },
    /// Cached sequence-backed table column defaults fetched from `home` (`W49-5b`).
    TableDefaults { defaults: Vec<TableSeqDefault> },
    /// Execution or admission error on the remote leader.
    PgError(WirePgError),
    /// Durable invisible PG intent staged successfully in Raft quorum (`AC-T1.14.4`).
    IntentStaged {
        applied_index: u64,
        commit_ts: u64,
        leader_work_ns: u64,
        queue_wait_ns: u64,
    },
    /// Staging collided with a live active invisible PG intent (`Wound-Wait` / anchor recovery).
    IntentConflict { conflict: PgIntentConflict },
    /// Linearizable anchor status returned by `QueryAnchor` / `PreventAnchor`.
    AnchorStatus { status: Option<PgAnchorStatus> },
    /// Linearizable participant intent status returned by `QueryIntentState`.
    IntentState { state: PgIntentParticipantState },
    /// Table schema & key-weight snapshot returned by `ReshardInspectTable` (`AC-T1.14.6`).
    ReshardTableInfo(Box<ReshardTableInfo>),
    /// Bounded exported row chunk returned by `ReshardExportChunk` (`AC-T1.14.6`).
    ReshardExportedChunk {
        rows: Vec<ExportRow>,
        last_scanned_rowid: Option<i64>,
        exhausted: bool,
        applied_index: u64,
    },
    /// Applied index and active PG intents returned by `ReshardFenceControl` (`AC-T1.14.6`).
    ReshardFenceStatus {
        applied_index: u64,
        active_intents: Vec<ActivePgIntentSummary>,
        #[serde(default)]
        applied_range_epoch: Option<TableRangeEpoch>,
    },
    /// Bounded garbage sweep outcome returned by `ReshardSweepChunk` (`AC-T1.14.6`).
    ReshardSweptChunk {
        deleted: u64,
        last_scanned_rowid: Option<i64>,
        exhausted: bool,
    },
    /// Discovered `KeyMap::Local` tables returned by `ReshardListLocalTables` (`AC-T1.14.6`).
    ReshardLocalTables { tables: Vec<LocalTableExportSpec> },
    /// Exported global unique-key rows returned by `ReshardListUniqueKeys` (`AC-T1.14.6`).
    ReshardUniqueKeys { rows: Vec<UniqueKeyRowRecord> },
    /// Holder group's local escrow allowance was insufficient for `delta` (`AC-T1.14.7`, append-only).
    EscrowAllowanceExhausted,
    /// Holder group's escrow part was missing or fenced past the caller's epoch (`AC-T1.14.7`).
    EscrowStaleEpoch { message: String },
    /// Inspection outcome returned by `EscrowInspectRow` (`AC-T1.14.7`).
    EscrowRowInspected(EscrowRowInspection),
    /// Committed local escrow delta returned by `EscrowFenceAndReadDelta` / `EscrowReadPart`.
    EscrowDeltaRead {
        delta_sum: i128,
        found: bool,
        folded: bool,
        fenced: bool,
    },
    /// Post-fold base value returned by `EscrowFoldOnOwner` (`AC-T1.14.7`).
    EscrowFolded { new_base_value: Option<i128> },
}

/// Top-level frame carried over `MUX_PG_REMOTE` (`b'X'`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemotePgFrame {
    Request {
        wire_id: u64,
        request: RemotePgRequest,
    },
    Reply {
        wire_id: u64,
        reply: RemotePgReply,
    },
}

/// One measured remote hop sample for per-hop CPU / latency auditing (`relentless-ceiling`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HopSample {
    pub rtt_ns: u64,
    pub gateway_work_ns: u64,
    pub leader_work_ns: u64,
    pub queue_wait_ns: u64,
}

/// Aggregated snapshot of remote execution telemetry (`relentless-ceiling`, `benchmarking`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteHopTelemetrySnapshot {
    pub hops_sent: u64,
    pub hops_handled: u64,
    pub gateway_work_total_ns: u64,
    pub leader_work_total_ns: u64,
    pub queue_wait_total_ns: u64,
    pub rtt_total_ns: u64,
    pub sample_count: usize,
    pub rtt_p50_ns: u64,
    pub rtt_p99_ns: u64,
    pub gateway_p50_ns: u64,
    pub gateway_p99_ns: u64,
    pub leader_p50_ns: u64,
    pub leader_p99_ns: u64,
    pub queue_wait_p50_ns: u64,
    pub queue_wait_p99_ns: u64,
    pub prepared_hits: u64,
    pub prepared_misses: u64,
    pub pool_checkouts: u64,
    pub pool_creates: u64,
}

struct HopMetrics {
    hops_sent: AtomicU64,
    hops_handled: AtomicU64,
    gateway_work_total_ns: AtomicU64,
    leader_work_total_ns: AtomicU64,
    queue_wait_total_ns: AtomicU64,
    rtt_total_ns: AtomicU64,
    prepared_hits: AtomicU64,
    prepared_misses: AtomicU64,
    pool_checkouts: AtomicU64,
    pool_creates: AtomicU64,
    samples: Mutex<VecDeque<HopSample>>,
    max_samples: usize,
}

impl HopMetrics {
    fn new() -> Self {
        // Bounded sample ring derived from `SNAPSHOT_CHUNK_TARGET_BYTES` (64 KiB LZ4 window) /
        // `size_of::<HopSample>()` (= 2,048 samples, satisfying >= 10/q for p99 without picked
        // constants).
        let sample_size = std::mem::size_of::<HopSample>().max(1);
        let max_samples = SNAPSHOT_CHUNK_TARGET_BYTES
            .checked_div(sample_size)
            .unwrap_or(1)
            .max(1);
        Self {
            hops_sent: AtomicU64::new(0),
            hops_handled: AtomicU64::new(0),
            gateway_work_total_ns: AtomicU64::new(0),
            leader_work_total_ns: AtomicU64::new(0),
            queue_wait_total_ns: AtomicU64::new(0),
            rtt_total_ns: AtomicU64::new(0),
            prepared_hits: AtomicU64::new(0),
            prepared_misses: AtomicU64::new(0),
            pool_checkouts: AtomicU64::new(0),
            pool_creates: AtomicU64::new(0),
            samples: Mutex::new(VecDeque::new()),
            max_samples,
        }
    }

    fn record_client_hop(&self, sample: HopSample) {
        self.hops_sent.fetch_add(1, Ordering::Relaxed);
        self.gateway_work_total_ns
            .fetch_add(sample.gateway_work_ns, Ordering::Relaxed);
        self.leader_work_total_ns
            .fetch_add(sample.leader_work_ns, Ordering::Relaxed);
        self.queue_wait_total_ns
            .fetch_add(sample.queue_wait_ns, Ordering::Relaxed);
        self.rtt_total_ns
            .fetch_add(sample.rtt_ns, Ordering::Relaxed);
        let mut guard = self.samples.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() >= self.max_samples {
            let _ = guard.pop_front();
        }
        guard.push_back(sample);
    }

    fn record_server_hop(&self) {
        self.hops_handled.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> RemoteHopTelemetrySnapshot {
        let samples: Vec<HopSample> = {
            let guard = self.samples.lock().unwrap_or_else(PoisonError::into_inner);
            guard.iter().copied().collect()
        };
        let mut rtt: Vec<u64> = samples.iter().map(|s| s.rtt_ns).collect();
        let mut gw: Vec<u64> = samples.iter().map(|s| s.gateway_work_ns).collect();
        let mut ld: Vec<u64> = samples.iter().map(|s| s.leader_work_ns).collect();
        let mut qw: Vec<u64> = samples.iter().map(|s| s.queue_wait_ns).collect();
        rtt.sort_unstable();
        gw.sort_unstable();
        ld.sort_unstable();
        qw.sort_unstable();
        RemoteHopTelemetrySnapshot {
            hops_sent: self.hops_sent.load(Ordering::Relaxed),
            hops_handled: self.hops_handled.load(Ordering::Relaxed),
            gateway_work_total_ns: self.gateway_work_total_ns.load(Ordering::Relaxed),
            leader_work_total_ns: self.leader_work_total_ns.load(Ordering::Relaxed),
            queue_wait_total_ns: self.queue_wait_total_ns.load(Ordering::Relaxed),
            rtt_total_ns: self.rtt_total_ns.load(Ordering::Relaxed),
            sample_count: samples.len(),
            rtt_p50_ns: percentile(&rtt, 50),
            rtt_p99_ns: percentile(&rtt, 99),
            gateway_p50_ns: percentile(&gw, 50),
            gateway_p99_ns: percentile(&gw, 99),
            leader_p50_ns: percentile(&ld, 50),
            leader_p99_ns: percentile(&ld, 99),
            queue_wait_p50_ns: percentile(&qw, 50),
            queue_wait_p99_ns: percentile(&qw, 99),
            prepared_hits: self.prepared_hits.load(Ordering::Relaxed),
            prepared_misses: self.prepared_misses.load(Ordering::Relaxed),
            pool_checkouts: self.pool_checkouts.load(Ordering::Relaxed),
            pool_creates: self.pool_creates.load(Ordering::Relaxed),
        }
    }
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let last = sorted.len().saturating_sub(1);
    let idx = last.saturating_mul(pct).checked_div(100).unwrap_or(0);
    sorted.get(idx).copied().unwrap_or(0)
}

fn duration_ns(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ObservedLeader {
    Unknown,
    Unopened,
    Known { term: u64, leader: u64 },
}

impl ObservedLeader {
    fn leader_changed(self, term: u64, leader: u64) -> bool {
        if leader == 0 {
            return false;
        }
        match self {
            Self::Unknown => false,
            Self::Unopened => true,
            Self::Known {
                term: old_term,
                leader: old_leader,
            } => term != old_term || leader != old_leader,
        }
    }
}

/// Condvar-backed `Waker` so remote worker threads park event-driven on Raft `ReadIndex` /
/// `RaftCommit` waiters without spinning or sleeping (`event-driven`).
struct CondWake {
    ready: Mutex<bool>,
    cv: Condvar,
}

impl CondWake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ready: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn wait_until(&self, until: Instant) -> bool {
        let mut guard = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        while !*guard {
            let Some(remaining) = until.checked_duration_since(Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            let (next, _) = self
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next;
        }
        *guard = false;
        true
    }
}

impl Wake for CondWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut guard = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = true;
        self.cv.notify_one();
    }
}

/// Drives an [`Executor`] step through any async Raft `ReadIndex` / `RaftCommit` / OID-floor wait
/// event-driven until it reaches a terminal [`Flow`] (`Done` / `Refused` / `Fatal`) or `until`.
/// Returns `(flow, active_work_ns)` where `active_work_ns` counts on-thread execution time
/// excluding parked Raft consensus waits.
pub(crate) fn drive_executor_flow(
    exec: &mut Executor,
    initial: Flow,
    out: &mut Vec<u8>,
    until: Instant,
) -> Result<(Flow, u64), PgError> {
    let mut flow = initial;
    let mut active_ns: u64 = 0;
    let wake = CondWake::new();
    let waker = Waker::from(Arc::clone(&wake));
    while flow == Flow::Committing {
        let mut cx = Context::from_waker(&waker);
        loop {
            if exec.poll_commit(&mut cx).is_ready() {
                break;
            }
            if !wake.wait_until(until) {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "remote single-group transaction timed out waiting for Raft consensus",
                ));
            }
        }
        let step_start = Instant::now();
        flow = exec.finish_commit(out)?;
        active_ns = active_ns.saturating_add(duration_ns(step_start.elapsed()));
    }
    Ok((flow, active_ns))
}

/// Cache key for idle pooled leader-side [`Executor`]s (`AC-T1.14.8`, `data-structures-first`).
/// Includes `db_addr` (`Arc::as_ptr(&runtime.db).addr()`) so a reopened group never reuses a
/// stale executor from a closed runtime.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ExecPoolKey {
    group: GroupId,
    db_addr: usize,
    role: String,
    superuser: bool,
    time_zone: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PreparedCacheKey {
    schema_version: u64,
    sql: String,
    param_oids: Vec<u32>,
}

/// Bounded per-executor LRU cache of named prepared statements (`AC-T1.14.8`, `no-picked-constants`):
/// capacity is derived from `PAGE_BYTES / size_of::<PreparedCacheKey>()` (one storage page of
/// metadata per pooled executor), invalidated automatically on `catalog_epoch` or F1 schema bump.
struct RemotePreparedCache {
    entries: BTreeMap<PreparedCacheKey, String>,
    lru: VecDeque<PreparedCacheKey>,
    next_id: u64,
    max_entries: usize,
    observed_catalog_epoch: u64,
    observed_schema_version: u64,
}

impl RemotePreparedCache {
    fn new(catalog_epoch: u64) -> Self {
        let entry_bytes = std::mem::size_of::<PreparedCacheKey>().max(1);
        let max_entries = crate::replication::PAGE_BYTES
            .checked_div(entry_bytes)
            .unwrap_or(1)
            .max(1);
        Self {
            entries: BTreeMap::new(),
            lru: VecDeque::new(),
            next_id: 1,
            max_entries,
            observed_catalog_epoch: catalog_epoch,
            observed_schema_version: 0,
        }
    }

    fn get(&mut self, key: &PreparedCacheKey) -> Option<String> {
        let name = self.entries.get(key)?.clone();
        if let Some(pos) = self.lru.iter().position(|k| k == key)
            && let Some(moved) = self.lru.remove(pos)
        {
            self.lru.push_back(moved);
        }
        Some(name)
    }

    fn allocate_name(&mut self) -> String {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        format!("__rp{id}")
    }

    fn insert(&mut self, key: PreparedCacheKey, name: String) -> Option<String> {
        if let Some(existing) = self.entries.insert(key.clone(), name) {
            if let Some(pos) = self.lru.iter().position(|k| k == &key)
                && let Some(moved) = self.lru.remove(pos)
            {
                self.lru.push_back(moved);
            }
            return Some(existing);
        }
        let evicted = if self.entries.len() > self.max_entries {
            self.lru
                .pop_front()
                .and_then(|victim| self.entries.remove(&victim))
        } else {
            None
        };
        self.lru.push_back(key);
        evicted
    }

    fn drain_all(&mut self) -> Vec<String> {
        self.lru.clear();
        std::mem::take(&mut self.entries).into_values().collect()
    }
}

struct PooledExecutor {
    exec: Executor,
    prepared: RemotePreparedCache,
}

/// Bounded LRU pool of idle leader-side [`Executor`]s (`0` pre-allocated at startup,
/// `max_per_key = available_parallelism()`, `max_total = max_sessions`; `AC-T1.14.8`).
struct RemoteExecutorPool {
    idle: BTreeMap<ExecPoolKey, VecDeque<PooledExecutor>>,
    lru_keys: VecDeque<ExecPoolKey>,
    total: usize,
    max_per_key: usize,
    max_total: usize,
}

impl RemoteExecutorPool {
    fn new(max_per_key: usize, max_total: usize) -> Self {
        Self {
            idle: BTreeMap::new(),
            lru_keys: VecDeque::new(),
            total: 0,
            max_per_key: max_per_key.max(1),
            max_total: max_total.max(1),
        }
    }

    fn checkout(&mut self, key: &ExecPoolKey) -> Option<PooledExecutor> {
        let queue = self.idle.get_mut(key)?;
        let item = queue.pop_back()?;
        self.total = self.total.saturating_sub(1);
        if queue.is_empty() {
            self.idle.remove(key);
        }
        if let Some(pos) = self.lru_keys.iter().position(|k| k == key) {
            let _ = self.lru_keys.remove(pos);
        }
        Some(item)
    }

    fn checkin(&mut self, key: ExecPoolKey, item: PooledExecutor) -> Vec<PooledExecutor> {
        let mut to_drop = Vec::new();
        while self.total >= self.max_total {
            let Some(victim_key) = self.lru_keys.pop_front() else {
                break;
            };
            if let Some(q) = self.idle.get_mut(&victim_key) {
                if let Some(evicted) = q.pop_front() {
                    self.total = self.total.saturating_sub(1);
                    to_drop.push(evicted);
                }
                if q.is_empty() {
                    self.idle.remove(&victim_key);
                }
            }
        }
        let queue = self.idle.entry(key.clone()).or_default();
        while queue.len() >= self.max_per_key {
            if let Some(evicted) = queue.pop_front() {
                self.total = self.total.saturating_sub(1);
                to_drop.push(evicted);
                if let Some(pos) = self.lru_keys.iter().position(|k| k == &key) {
                    let _ = self.lru_keys.remove(pos);
                }
            } else {
                break;
            }
        }
        queue.push_back(item);
        self.lru_keys.push_back(key);
        self.total = self.total.saturating_add(1);
        to_drop
    }

    fn evict_group(&mut self, group: GroupId) -> Vec<PooledExecutor> {
        let keys: Vec<ExecPoolKey> = self
            .idle
            .keys()
            .filter(|k| k.group == group)
            .cloned()
            .collect();
        let mut drained = Vec::new();
        for key in keys {
            if let Some(q) = self.idle.remove(&key) {
                self.total = self.total.saturating_sub(q.len());
                drained.extend(q);
            }
        }
        self.lru_keys.retain(|k| k.group != group);
        drained
    }

    fn drain_all(&mut self) -> Vec<PooledExecutor> {
        self.lru_keys.clear();
        self.total = 0;
        let mut drained = Vec::new();
        for (_, q) in std::mem::take(&mut self.idle) {
            drained.extend(q);
        }
        drained
    }
}

fn close_prepared_stmt_on_exec(exec: &mut Executor, name: &str, until: Instant) {
    let mut body = Vec::with_capacity(name.len().saturating_add(2));
    body.push(b'S');
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    if let Ok(msg) = Message::read(b'C', &body) {
        let mut scratch = Vec::new();
        if let Ok(flow) = exec.extended(msg, &mut scratch) {
            let _ = drive_executor_flow(exec, flow, &mut scratch, until);
        }
    }
}

/// Stateful local single-group transaction handle executed directly against one group's
/// [`PgRuntime`] (used BOTH in-process for locally led non-home groups AND inside remote workers
/// on remote leaders — one unified code path, `no-bolt-ons`).
pub(crate) struct LocalGroupTxn {
    group: GroupId,
    exec: Option<Executor>,
    prepared: Option<RemotePreparedCache>,
    pool_hub: Option<Weak<RemotePgHub>>,
    pool_key: Option<ExecPoolKey>,
    active_fences: Vec<RouteFence>,
    active_schema_version: u64,
    in_explicit_block: bool,
    poisoned: bool,
}

impl Drop for LocalGroupTxn {
    fn drop(&mut self) {
        if self.in_explicit_block || self.poisoned {
            return;
        }
        if let (Some(exec), Some(prepared), Some(hub), Some(key)) = (
            self.exec.take(),
            self.prepared.take(),
            self.pool_hub.as_ref().and_then(Weak::upgrade),
            self.pool_key.take(),
        ) {
            hub.checkin_executor(key, PooledExecutor { exec, prepared });
        }
    }
}

/// Parameters for [`LocalGroupTxn::open_at`], bundling visibility-barrier and snapshot-timestamp
/// enforcement with local shard executor open (`AC-T1.14.5`, `no-bolt-ons`).
pub(crate) struct LocalGroupOpenAtArgs<'a> {
    pub(crate) database: &'a str,
    pub(crate) group: GroupId,
    pub(crate) runtime: &'a PgRuntime,
    pub(crate) hub: Option<&'a Arc<RemotePgHub>>,
    pub(crate) budget: &'a Arc<Budget>,
    pub(crate) role: &'a str,
    pub(crate) superuser: bool,
    pub(crate) time_zone: &'a str,
    pub(crate) route_fences: Vec<RouteFence>,
    pub(crate) read_ts: Option<u64>,
    pub(crate) until: Instant,
}

struct LocalGroupOpenArgs<'a> {
    group: GroupId,
    runtime: &'a PgRuntime,
    hub: Option<&'a Arc<RemotePgHub>>,
    budget: &'a Arc<Budget>,
    role: &'a str,
    superuser: bool,
    time_zone: &'a str,
    route_fences: Vec<RouteFence>,
}

impl LocalGroupTxn {
    /// Opens an [`Executor`] directly on `runtime` for `group` with session metadata and fences.
    pub(crate) fn open(
        group: GroupId,
        runtime: &PgRuntime,
        budget: &Arc<Budget>,
        role: &str,
        superuser: bool,
        time_zone: &str,
        route_fences: Vec<RouteFence>,
    ) -> Result<Self, PgError> {
        Self::open_pooled(LocalGroupOpenArgs {
            group,
            runtime,
            hub: None,
            budget,
            role,
            superuser,
            time_zone,
            route_fences,
        })
    }

    fn open_pooled(args: LocalGroupOpenArgs<'_>) -> Result<Self, PgError> {
        let LocalGroupOpenArgs {
            group,
            runtime,
            hub,
            budget,
            role,
            superuser,
            time_zone,
            route_fences,
        } = args;
        let key = ExecPoolKey {
            group,
            db_addr: Arc::as_ptr(&runtime.db).addr(),
            role: role.to_owned(),
            superuser,
            time_zone: time_zone.to_owned(),
        };
        let (mut exec, prepared) = if let Some(h) = hub
            && let Some(pooled) = h.checkout_executor(&key)
        {
            (pooled.exec, pooled.prepared)
        } else {
            if let Some(h) = hub {
                h.metrics.pool_creates.fetch_add(1, Ordering::Relaxed);
            }
            let mut exec = runtime
                .db
                .session(
                    SessionRole {
                        name: role,
                        superuser,
                    },
                    time_zone,
                    0,
                )?
                .charged_to(Arc::clone(budget));
            if let Some(commits) = runtime.commits.clone() {
                exec = exec.with_committer(commits);
            }
            if let Some(coalescer) = runtime.coalescer.clone() {
                exec = exec.with_coalescer(coalescer);
            }
            let cat_epoch = exec.current_catalog_epoch();
            (exec, RemotePreparedCache::new(cat_epoch))
        };
        exec.set_route_fences(route_fences.clone());
        Ok(Self {
            group,
            exec: Some(exec),
            prepared: Some(prepared),
            pool_hub: hub.map(Arc::downgrade),
            pool_key: hub.map(|_| key),
            active_fences: route_fences,
            active_schema_version: 0,
            in_explicit_block: false,
            poisoned: false,
        })
    }

    fn exec_mut(&mut self) -> Result<&mut Executor, PgError> {
        self.exec.as_mut().ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "local group transaction executor already closed",
            )
        })
    }

    fn exec_ref(&self) -> Result<&Executor, PgError> {
        self.exec.as_ref().ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "local group transaction executor already closed",
            )
        })
    }

    /// Runs the fail-closed visibility barrier and optional `REPEATABLE READ`/`SERIALIZABLE`
    /// snapshot-timestamp check at `read_ts`, then opens a pooled [`LocalGroupTxn`] on `group`.
    pub(crate) fn open_at(args: LocalGroupOpenAtArgs<'_>) -> Result<Self, PgError> {
        if let Some(hub) = args.hub {
            hub.ensure_read_visibility_barrier(
                args.database,
                args.group,
                args.read_ts,
                args.until,
            )?;
        }
        check_local_read_snapshot_ts(args.runtime, args.group, args.read_ts, args.until)?;
        Self::open_pooled(LocalGroupOpenArgs {
            group: args.group,
            runtime: args.runtime,
            hub: args.hub,
            budget: args.budget,
            role: args.role,
            superuser: args.superuser,
            time_zone: args.time_zone,
            route_fences: args.route_fences,
        })
    }

    pub(crate) fn merge_fences(&mut self, fences: &[RouteFence]) {
        for fence in fences {
            if let Some(existing) = self
                .active_fences
                .iter_mut()
                .find(|f| f.table_id == fence.table_id)
            {
                *existing = fence.clone();
            } else {
                self.active_fences.push(fence.clone());
            }
        }
        if let Some(exec) = self.exec.as_mut() {
            exec.set_route_fences(self.active_fences.clone());
        }
    }

    /// Stamps the expected F1 schema version onto this local/remote executor so every Raft write
    /// proposal carries it into `replication.rs` (`AC-T1.14.5`).
    pub(crate) fn set_expected_schema_version(&mut self, version: Option<u64>) {
        self.active_schema_version = version.unwrap_or(0);
        if let Some(exec) = self.exec.as_mut() {
            exec.set_expected_schema_version(version);
        }
    }

    /// Attaches `db` as the F1 schema visibility source so non-public (`DeleteOnly`/`WriteOnly`)
    /// columns are hidden from user `SELECT *` and positional `INSERT` statements on non-home
    /// range shards (`AC-T1.14.5`).
    pub(crate) fn set_schema_source(&mut self, db: Arc<super::databases::PgDatabase>) {
        if let Some(exec) = self.exec.as_mut() {
            exec.set_schema_source(db);
        }
    }

    /// Starts an explicit transaction block on this group with `isolation` / `read_only`.
    pub(crate) fn begin_explicit(
        &mut self,
        isolation: RemoteIsolation,
        read_only: bool,
        until: Instant,
    ) -> Result<u64, PgError> {
        if self.in_explicit_block {
            return Ok(0);
        }
        let sql = match (isolation, read_only) {
            (RemoteIsolation::ReadCommitted, false) => "BEGIN ISOLATION LEVEL READ COMMITTED",
            (RemoteIsolation::ReadCommitted, true) => {
                "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"
            }
            (RemoteIsolation::RepeatableRead, false) => "BEGIN ISOLATION LEVEL REPEATABLE READ",
            (RemoteIsolation::RepeatableRead, true) => {
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
            }
            (RemoteIsolation::Serializable, false) => "BEGIN ISOLATION LEVEL SERIALIZABLE",
            (RemoteIsolation::Serializable, true) => "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY",
        };
        let mut scratch = Vec::new();
        let exec = self.exec_mut()?;
        let t0 = Instant::now();
        let flow = exec.simple_query_raw(sql, &mut scratch)?;
        let mut work_ns = duration_ns(t0.elapsed());
        let (flow, wait_work) = drive_executor_flow(exec, flow, &mut scratch, until)?;
        work_ns = work_ns.saturating_add(wait_work);
        if flow == Flow::Fatal {
            self.poisoned = true;
        }
        if let Some(err) = extract_wire_error(&scratch) {
            return Err(err);
        }
        self.in_explicit_block = true;
        Ok(work_ns)
    }

    /// Runs one [`RemoteStmt`] on this group's executor, returning exact PostgreSQL wire bytes
    /// and on-thread active work nanoseconds.
    pub(crate) fn exec_stmt(
        &mut self,
        stmt: &RemoteStmt,
        until: Instant,
    ) -> Result<(Vec<u8>, u64), PgError> {
        let mut out = Vec::new();
        match stmt {
            RemoteStmt::Simple { sql } => {
                let exec = self.exec_mut()?;
                let t0 = Instant::now();
                let flow = exec.simple_query_raw(sql, &mut out)?;
                let mut work_ns = duration_ns(t0.elapsed());
                let (flow, wait_work) = drive_executor_flow(exec, flow, &mut out, until)?;
                work_ns = work_ns.saturating_add(wait_work);
                if flow == Flow::Fatal {
                    self.poisoned = true;
                }
                Ok((out, work_ns))
            }
            RemoteStmt::Extended {
                sql,
                param_oids,
                raw_bind_bytes,
                max_rows,
            } => {
                let mut total_work = 0u64;
                let schema_ver = self.active_schema_version;
                let live_cat_epoch = self.exec_ref()?.current_catalog_epoch();
                let hub_opt = self.pool_hub.as_ref().and_then(Weak::upgrade);
                let cache_key = PreparedCacheKey {
                    schema_version: schema_ver,
                    sql: sql.clone(),
                    param_oids: param_oids.clone(),
                };
                // Invalidate cached prepared statements whenever catalog_epoch or F1 schema moves.
                let stale_names = if let Some(cache) = self.prepared.as_mut()
                    && (cache.observed_catalog_epoch != live_cat_epoch
                        || cache.observed_schema_version != schema_ver)
                {
                    cache.observed_catalog_epoch = live_cat_epoch;
                    cache.observed_schema_version = schema_ver;
                    cache.drain_all()
                } else {
                    Vec::new()
                };
                if !stale_names.is_empty() {
                    let exec = self.exec_mut()?;
                    for old_name in stale_names {
                        close_prepared_stmt_on_exec(exec, &old_name, until);
                    }
                }

                let cached_stmt_name = self.prepared.as_mut().and_then(|c| c.get(&cache_key));
                let stmt_name = if let Some(hit_name) = cached_stmt_name {
                    if let Some(h) = &hub_opt {
                        h.metrics.prepared_hits.fetch_add(1, Ordering::Relaxed);
                    }
                    hit_name
                } else {
                    if let Some(h) = &hub_opt {
                        h.metrics.prepared_misses.fetch_add(1, Ordering::Relaxed);
                    }
                    let new_name = self
                        .prepared
                        .as_mut()
                        .map_or_else(String::new, RemotePreparedCache::allocate_name);
                    let parse_body = encode_parse_body(&new_name, sql, param_oids);
                    let parse_msg = Message::read(b'P', &parse_body).map_err(|e| {
                        PgError::error(SqlState::INTERNAL_ERROR, format!("remote parse frame: {e}"))
                    })?;
                    let mut parse_out = Vec::new();
                    let exec = self.exec_mut()?;
                    let t0 = Instant::now();
                    let flow = exec.extended(parse_msg, &mut parse_out)?;
                    total_work = total_work.saturating_add(duration_ns(t0.elapsed()));
                    let (flow, w) = drive_executor_flow(exec, flow, &mut parse_out, until)?;
                    total_work = total_work.saturating_add(w);
                    if flow == Flow::Fatal {
                        self.poisoned = true;
                    }
                    if flow == Flow::Refused || flow == Flow::Fatal {
                        return Ok((filter_error_frames(&parse_out), total_work));
                    }
                    if !new_name.is_empty()
                        && let Some(cache) = self.prepared.as_mut()
                        && let Some(evicted) = cache.insert(cache_key, new_name.clone())
                    {
                        let exec = self.exec_mut()?;
                        close_prepared_stmt_on_exec(exec, &evicted, until);
                    }
                    new_name
                };

                let bind_body = encode_bind_body("", &stmt_name, raw_bind_bytes);
                let bind_msg = Message::read(b'B', &bind_body).map_err(|e| {
                    PgError::error(SqlState::INTERNAL_ERROR, format!("remote bind frame: {e}"))
                })?;
                let mut bind_out = Vec::new();
                let in_explicit = self.in_explicit_block;
                let flow = {
                    let exec = self.exec_mut()?;
                    let t1 = Instant::now();
                    let flow = exec.extended(bind_msg, &mut bind_out)?;
                    total_work = total_work.saturating_add(duration_ns(t1.elapsed()));
                    let (flow, w) = drive_executor_flow(exec, flow, &mut bind_out, until)?;
                    total_work = total_work.saturating_add(w);
                    flow
                };
                if flow == Flow::Fatal {
                    self.poisoned = true;
                }
                if flow == Flow::Refused || flow == Flow::Fatal {
                    return Ok((filter_error_frames(&bind_out), total_work));
                }

                let exec_body = encode_execute_body("", *max_rows);
                let exec_msg = Message::read(b'E', &exec_body).map_err(|e| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        format!("remote execute frame: {e}"),
                    )
                })?;
                let flow = {
                    let exec = self.exec_mut()?;
                    let t2 = Instant::now();
                    let flow = exec.extended(exec_msg, &mut out)?;
                    total_work = total_work.saturating_add(duration_ns(t2.elapsed()));
                    let (flow, w) = drive_executor_flow(exec, flow, &mut out, until)?;
                    total_work = total_work.saturating_add(w);
                    flow
                };
                if flow == Flow::Fatal {
                    self.poisoned = true;
                }

                // In autocommit (`!in_explicit`), run `Sync` so the implicit
                // replicated transaction commits through Raft quorum before returning.
                if !in_explicit && flow != Flow::Refused && flow != Flow::Fatal {
                    let flow = {
                        let exec = self.exec_mut()?;
                        let t3 = Instant::now();
                        let flow = exec.sync(&mut out)?;
                        total_work = total_work.saturating_add(duration_ns(t3.elapsed()));
                        let (flow, w) = drive_executor_flow(exec, flow, &mut out, until)?;
                        total_work = total_work.saturating_add(w);
                        flow
                    };
                    if flow == Flow::Fatal {
                        self.poisoned = true;
                    }
                }
                Ok((out, total_work))
            }
            RemoteStmt::UniqueOps { ops } => {
                let in_explicit = self.in_explicit_block;
                let exec = self.exec_mut()?;
                let t0 = Instant::now();
                let res = if in_explicit {
                    exec.exec_unique_ops_in_open_txn(ops)
                } else {
                    exec.exec_unique_ops_autocommit(ops, until)
                };
                let work_ns = duration_ns(t0.elapsed());
                match res {
                    Ok(_) => {
                        wire::message(&mut out, b'C', |buf| {
                            buf.extend_from_slice(b"UNIQUE\0");
                        })?;
                        Ok((out, work_ns))
                    }
                    Err(err) => {
                        wire::error_response(&mut out, &err)?;
                        Ok((out, work_ns))
                    }
                }
            }
            RemoteStmt::EscrowAdd {
                table_oid,
                pk_key,
                col_name,
                epoch,
                delta,
            } => {
                let in_explicit = self.in_explicit_block;
                let exec = self.exec_mut()?;
                let t0 = Instant::now();
                let res = if in_explicit {
                    exec.exec_escrow_add_in_open_txn(
                        *table_oid, pk_key, col_name, *epoch, *delta, until,
                    )
                } else {
                    exec.exec_escrow_add_autocommit(
                        *table_oid, pk_key, col_name, *epoch, *delta, until,
                    )
                };
                let work_ns = duration_ns(t0.elapsed());
                match res {
                    Ok(EscrowAddExecOutcome::Applied) => {
                        wire::message(&mut out, b'C', |buf| {
                            buf.extend_from_slice(b"UPDATE 1\0");
                        })?;
                        Ok((out, work_ns))
                    }
                    Ok(EscrowAddExecOutcome::AllowanceExhausted) => {
                        Err(escrow_allowance_exhausted_pg_error())
                    }
                    Ok(EscrowAddExecOutcome::StaleEpoch(msg)) => {
                        Err(escrow_stale_epoch_pg_error(msg))
                    }
                    Err(err) => Err(err),
                }
            }
        }
    }

    /// Commits the open explicit transaction via one single-group Raft proposal (`zero 2PC`).
    pub(crate) fn commit(mut self, until: Instant) -> Result<(Vec<u8>, u64), PgError> {
        let mut out = Vec::new();
        let exec = self.exec_mut()?;
        let t0 = Instant::now();
        let flow = exec.simple_query_raw("COMMIT", &mut out)?;
        let mut work_ns = duration_ns(t0.elapsed());
        let (flow, wait_work) = drive_executor_flow(exec, flow, &mut out, until)?;
        work_ns = work_ns.saturating_add(wait_work);
        if flow == Flow::Fatal {
            self.poisoned = true;
        }
        self.in_explicit_block = false;
        Ok((out, work_ns))
    }

    /// Rolls back the open explicit transaction cleanly.
    pub(crate) fn rollback(mut self, until: Instant) -> Result<(Vec<u8>, u64), PgError> {
        let mut out = Vec::new();
        let exec = self.exec_mut()?;
        let t0 = Instant::now();
        let flow = exec.simple_query_raw("ROLLBACK", &mut out)?;
        let mut work_ns = duration_ns(t0.elapsed());
        let (flow, wait_work) = drive_executor_flow(exec, flow, &mut out, until)?;
        work_ns = work_ns.saturating_add(wait_work);
        if flow == Flow::Fatal {
            self.poisoned = true;
        }
        self.in_explicit_block = false;
        Ok((out, work_ns))
    }

    /// Stages this open explicit transaction's speculative capture as a durable invisible PG
    /// intent without mutating visible user tables (`AC-T1.14.4`).
    pub(crate) fn stage_intent(
        &mut self,
        op: PgIntentOp,
        until: Instant,
    ) -> Result<(StageIntentOutcome, u64), PgError> {
        let fences = self.active_fences.clone();
        let exec = self.exec_mut()?;
        let t0 = Instant::now();
        exec.set_route_fences(fences);
        let outcome = exec.stage_replicated_intent(op, until)?;
        self.in_explicit_block = false;
        self.poisoned = true;
        Ok((outcome, duration_ns(t0.elapsed())))
    }

    /// Reads one committed local escrow part's `(delta_sum, found, folded)` on this group
    /// (`AC-T1.14.7`).
    pub(crate) fn escrow_read_part_local(
        &self,
        table_oid: u32,
        pk_key: &str,
        col_name: &str,
        epoch: u64,
        check_folded: bool,
        until: Instant,
    ) -> Result<(i128, bool, bool), PgError> {
        self.exec_ref()?.escrow_read_part_local(
            table_oid,
            pk_key,
            col_name,
            epoch,
            check_folded,
            until,
        )
    }
}

fn encode_parse_body(stmt_name: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let cap = stmt_name
        .len()
        .saturating_add(sql.len())
        .saturating_add(param_oids.len().saturating_mul(4))
        .saturating_add(4);
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(stmt_name.as_bytes());
    out.push(0);
    out.extend_from_slice(sql.as_bytes());
    out.push(0);
    let count = i16::try_from(param_oids.len()).unwrap_or(i16::MAX);
    out.extend_from_slice(&count.to_be_bytes());
    for &oid in param_oids.iter().take(usize::try_from(count).unwrap_or(0)) {
        out.extend_from_slice(&oid.to_be_bytes());
    }
    out
}

fn encode_bind_body(portal: &str, statement: &str, raw_bind_bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        portal
            .len()
            .saturating_add(statement.len())
            .saturating_add(raw_bind_bytes.len())
            .saturating_add(2),
    );
    out.extend_from_slice(portal.as_bytes());
    out.push(0);
    out.extend_from_slice(statement.as_bytes());
    out.push(0);
    out.extend_from_slice(raw_bind_bytes);
    out
}

fn encode_execute_body(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(portal.len().saturating_add(5));
    out.extend_from_slice(portal.as_bytes());
    out.push(0);
    out.extend_from_slice(&max_rows.to_be_bytes());
    out
}

/// Scans a backend PG wire buffer for an `ErrorResponse` (`b'E'`) and converts it to [`PgError`].
pub(crate) fn extract_wire_error(wire_bytes: &[u8]) -> Option<PgError> {
    let mut off = 0usize;
    while let Some(&tag) = wire_bytes.get(off) {
        let len_end = off.checked_add(5)?;
        let len_bytes: [u8; 4] = wire_bytes
            .get(off.checked_add(1)?..len_end)?
            .try_into()
            .ok()?;
        let frame_len = usize::try_from(u32::from_be_bytes(len_bytes)).ok()?;
        let body_len = frame_len.checked_sub(4)?;
        let frame_end = len_end.checked_add(body_len)?;
        let body = wire_bytes.get(len_end..frame_end)?;
        if tag == b'E' {
            let mut code = "XX000".to_owned();
            let mut message = String::new();
            let mut detail = None;
            let mut hint = None;
            let mut fatal = false;
            for field in body.split(|&b| b == 0) {
                let Some((&kind, val)) = field.split_first() else {
                    continue;
                };
                let text = String::from_utf8_lossy(val).into_owned();
                match kind {
                    b'V' | b'S' => {
                        if text == "FATAL" {
                            fatal = true;
                        }
                    }
                    b'C' => code = text,
                    b'M' => message = text,
                    b'D' => detail = Some(text),
                    b'H' => hint = Some(text),
                    _ => {}
                }
            }
            return Some(
                WirePgError {
                    code,
                    message,
                    detail,
                    hint,
                    fatal,
                }
                .into_pg(),
            );
        }
        off = frame_end;
    }
    None
}

fn filter_error_frames(wire_bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut off = 0usize;
    while let Some(&tag) = wire_bytes.get(off) {
        let Some(len_start) = off.checked_add(1) else {
            break;
        };
        let Some(len_end) = off.checked_add(5) else {
            break;
        };
        let Some(len_slice) = wire_bytes.get(len_start..len_end) else {
            break;
        };
        let Ok(len_bytes) = <[u8; 4]>::try_from(len_slice) else {
            break;
        };
        let Ok(frame_len) = usize::try_from(u32::from_be_bytes(len_bytes)) else {
            break;
        };
        let Some(body_len) = frame_len.checked_sub(4) else {
            break;
        };
        let Some(frame_end) = len_end.checked_add(body_len) else {
            break;
        };
        let Some(frame) = wire_bytes.get(off..frame_end) else {
            break;
        };
        if tag == b'E' || tag == b'N' {
            out.extend_from_slice(frame);
        }
        off = frame_end;
    }
    out
}

/// Event-driven waiter for an in-flight outbound remote PG RPC (`event-driven`).
///
/// Automatically removes its pending correlation slot on [`Drop`] so cancelled or disconnected
/// sessions leak zero pending entries (`fail-safely`).
pub struct RemoteRpcWaiter {
    wire_id: u64,
    started: Instant,
    gateway_encode_ns: u64,
    slot: Arc<Mutex<RpcSlot>>,
    hub: Weak<RemotePgHub>,
    completed: bool,
}

struct RpcSlot {
    reply: Option<Result<RemotePgReply, PgError>>,
    waker: Option<Waker>,
}

impl RemoteRpcWaiter {
    #[cfg(test)]
    pub(crate) fn settled_for_test() -> Self {
        Self {
            wire_id: 0,
            started: Instant::now(),
            gateway_encode_ns: 0,
            slot: Arc::new(Mutex::new(RpcSlot {
                reply: None,
                waker: None,
            })),
            hub: Weak::new(),
            completed: true,
        }
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<RemotePgReply, PgError>> {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(res) = guard.reply.take() {
            drop(guard);
            self.completed = true;
            if let Some(hub) = self.hub.upgrade() {
                let rtt_ns = duration_ns(self.started.elapsed());
                let (leader_work_ns, queue_wait_ns) = match &res {
                    Ok(
                        RemotePgReply::Wire {
                            leader_work_ns,
                            queue_wait_ns,
                            ..
                        }
                        | RemotePgReply::Ok {
                            leader_work_ns,
                            queue_wait_ns,
                        }
                        | RemotePgReply::IntentStaged {
                            leader_work_ns,
                            queue_wait_ns,
                            ..
                        },
                    ) => (*leader_work_ns, *queue_wait_ns),
                    _ => (0, 0),
                };
                hub.metrics.record_client_hop(HopSample {
                    rtt_ns,
                    gateway_work_ns: self.gateway_encode_ns,
                    leader_work_ns,
                    queue_wait_ns,
                });
            }
            return Poll::Ready(res);
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Event-driven blocking wait used by synchronous helpers (multi-group reads / tests).
    pub fn wait_until(mut self, until: Instant) -> Result<RemotePgReply, PgError> {
        let wake = CondWake::new();
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        loop {
            match self.poll(&mut cx) {
                Poll::Ready(res) => return res,
                Poll::Pending => {
                    if !wake.wait_until(until) {
                        return Err(PgError::error(
                            SqlState::new("57014"),
                            "remote PG RPC timed out waiting for peer reply",
                        ));
                    }
                }
            }
        }
    }
}

impl Drop for RemoteRpcWaiter {
    fn drop(&mut self) {
        if !self.completed
            && let Some(hub) = self.hub.upgrade()
        {
            hub.cancel_pending(self.wire_id);
        }
    }
}

struct PendingEntry {
    peer: u64,
    slot: Arc<Mutex<RpcSlot>>,
}

struct ActiveRemoteSession {
    txn: Option<LocalGroupTxn>,
    read_ts: Option<u64>,
    expires_at: Instant,
}

/// Bounded FIFO idempotency cache mapping `(txn_id, req_id)` -> committed [`RemotePgReply`] so
/// retried `Commit` requests after transient link drops return the exact committed reply without
/// re-executing (`safe-to-rerun`, `CLAUDE.md §2`).
struct CompletedCache {
    entries: BTreeMap<(RemoteTxnId, u64), RemotePgReply>,
    order: VecDeque<(RemoteTxnId, u64)>,
    max_entries: usize,
}

impl CompletedCache {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            max_entries: max_entries.max(1),
        }
    }

    fn get(&self, txn_id: RemoteTxnId, req_id: u64) -> Option<RemotePgReply> {
        self.entries.get(&(txn_id, req_id)).cloned()
    }

    fn insert(&mut self, txn_id: RemoteTxnId, req_id: u64, reply: RemotePgReply) {
        let key = (txn_id, req_id);
        if let std::collections::btree_map::Entry::Occupied(mut entry) = self.entries.entry(key) {
            entry.insert(reply);
            return;
        }
        while self.entries.len() >= self.max_entries {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
        self.order.push_back(key);
        self.entries.insert(key, reply);
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Asynchronous post-ack intent resolution task dispatched after a 1-round Parallel Commit
/// (`Protocol::Parallel`, `AC-T1.14.4`).
#[derive(Debug, Clone)]
pub struct AsyncResolveJob {
    pub database: String,
    pub group: GroupId,
    pub pg_txn: PgIntentTxnId,
    pub outcome: PgIntentOutcome,
    pub commit_ts: u64,
    pub finalize_anchor: bool,
}

/// Decision metadata for resolving a staged invisible PG intent on a target group (`AC-T1.14.4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolveIntentParams {
    pub pg_txn: PgIntentTxnId,
    pub outcome: PgIntentOutcome,
    pub commit_ts: u64,
    pub finalize_anchor: bool,
}

/// Cross-group PG Parallel Commits and anchor-recovery telemetry counters (`AC-T1.14.4`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct XGroupPgMetrics {
    pub parallel_commits_total: u64,
    pub parallel_commit_rounds_total: u64,
    pub anchor_recoveries_total: u64,
    pub async_resolves_dispatched: u64,
    pub async_resolves_sync_fallback: u64,
}

/// Explicit outcome of coordinating cleanup after a failed cross-group Parallel Commit
/// (`AC-T1.14.4`, `no-implicit-states`).
#[derive(Debug)]
pub enum MultiGroupAbortOutcome {
    /// Anchor durably decided `Committed { commit_ts }`: all participants are resolved `Committed`
    /// and the transaction MUST complete `COMMIT` cleanly (never torn, never reported failed).
    Committed { commit_ts: u64 },
    /// Anchor durably confirmed `Aborted`: staged non-anchor participants were cleanly aborted
    /// and the original failure error may be surfaced to the client.
    Aborted,
    /// Anchor outcome could not be durably confirmed (`Err`, `None`, or `Staging`): ZERO
    /// `PgIntentOp::Abort` messages were sent to staged non-anchor participants, and the client
    /// MUST receive PostgreSQL SQLSTATE `08007` (`transaction_resolution_unknown`).
    OutcomeUnknown(PgError),
}

/// Parameters for [`RemotePgHub::resolve_failed_multi_group_commit`].
pub struct FailedMultiGroupAbortArgs<'a> {
    pub database: &'a str,
    pub anchor_group: GroupId,
    pub participant_groups: &'a [GroupId],
    pub staged_groups: &'a BTreeSet<GroupId>,
    pub pg_txn: PgIntentTxnId,
    pub cause: &'a PgError,
}

/// Builds a PostgreSQL `08007` (`transaction_resolution_unknown`) error preserving the original
/// failure cause and anchor status reason (`AC-T1.14.4`, `fail-safely`).
#[must_use]
pub(crate) fn unknown_txn_outcome_pg_error(cause: &PgError, anchor_reason: &str) -> PgError {
    PgError::error(
        SqlState::new("08007"),
        "cross-group transaction outcome unknown: anchor decision could not be confirmed",
    )
    .with_detail(format!(
        "original error ({}): {}; anchor status: {anchor_reason}",
        cause.code.code(),
        cause.message
    ))
}

/// Distributed read (`postgres/gather.rs`) shard-pruning and join telemetry (`AC-T1.14.5`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GatherMetricsSnapshot {
    pub queries_total: u64,
    pub shards_queried_total: u64,
    pub last_shard_count: u64,
    pub colocated_joins_total: u64,
    pub coordinator_joins_total: u64,
}

struct ReadQueryArgs {
    database: String,
    group: GroupId,
    role: String,
    superuser: bool,
    time_zone: String,
    route_fences: Vec<RouteFence>,
    stmt: RemoteStmt,
    read_ts: Option<u64>,
    expected_schema_version: Option<u64>,
    lease_expiry_hlc: Option<u64>,
    caller_escrow_epoch: u64,
    queue_wait_ns: u64,
    until: Instant,
}

struct BeginExecArgs {
    txn_id: RemoteTxnId,
    database: String,
    group: GroupId,
    role: String,
    superuser: bool,
    time_zone: String,
    route_fences: Vec<RouteFence>,
    stmt: RemoteStmt,
    isolation: RemoteIsolation,
    read_only: bool,
    read_ts: Option<u64>,
    expected_schema_version: Option<u64>,
    lease_expiry_hlc: Option<u64>,
    caller_escrow_epoch: u64,
    queue_wait_ns: u64,
    until: Instant,
}

/// Parameters for [`RemotePgHub::apply_schema_phase_on_group`].
#[derive(Debug, Clone)]
pub struct ApplySchemaPhaseArgs {
    pub schema_version: u64,
    pub lease_horizon_hlc: u64,
    pub prior_lease_horizon_hlc: u64,
    pub ddl_sql: Option<String>,
}

/// Parameters for [`RemotePgHub::run_backfill_batch_on_group`].
#[derive(Debug, Clone)]
pub struct BackfillBatchArgs {
    pub expected_schema_version: u64,
    pub table_name: String,
    pub pk_column: String,
    pub after_pk: Option<i64>,
    pub max_rows: usize,
    pub action: BackfillBatchAction,
}

/// Outcome returned by [`RemotePgHub::run_backfill_batch_on_group`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillBatchOutcome {
    pub last_pk: Option<i64>,
    pub rows_scanned: u64,
    pub rows_updated: u64,
    pub exhausted: bool,
    pub elapsed_ns: u64,
    pub waiting_ops: u64,
    pub unique_rows: Vec<(String, Vec<Option<String>>)>,
}

/// Snapshot of online F1 schema fencing & backfill counters (`AC-T1.14.5`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchemaF1MetricsSnapshot {
    pub stale_schema_refusals_total: u64,
    pub schema_phases_applied_total: u64,
    pub backfill_rows_scanned_total: u64,
    pub backfill_rows_updated_total: u64,
}

/// Validates a statement's F1 schema fence (`expected_schema_version`, optional `lease_expiry_hlc`)
/// against `runtime`'s durably applied `SetSchemaFence` and `database_schema_version` BEFORE
/// executing any read or write (`AC-T1.14.5`, "no statement runs on two schemas").
pub(crate) fn validate_local_shard_schema_fence(
    runtime: &PgRuntime,
    group: GroupId,
    expected_schema_version: Option<u64>,
    lease_expiry_hlc: Option<u64>,
    database_schema_version: u64,
) -> Result<(), Box<(u64, u64, PgError)>> {
    let applied_v = runtime
        .replica
        .as_ref()
        .map_or(database_schema_version, |r| {
            r.published_read_point().schema_version()
        });
    if expected_schema_version.is_none() && applied_v == 0 && database_schema_version == 0 {
        return Ok(());
    }
    let exp = expected_schema_version.unwrap_or(0);
    if let Some(expiry) = lease_expiry_hlc {
        let now_hlc = advance_hlc_ns(0);
        let lease = SchemaLease {
            table_id: 0,
            version: exp,
            lease_expiry_hlc: expiry,
        };
        if let Err(refusal) = lease.validate_for_statement(exp, applied_v, now_hlc) {
            return Err(Box::new((
                exp,
                applied_v,
                stale_schema_pg_error(format!("group {}: {refusal}", group.0)),
            )));
        }
    }
    if !SchemaLease::within_two_version_window(exp, applied_v)
        || (database_schema_version > 0
            && !SchemaLease::within_two_version_window(exp, database_schema_version))
    {
        return Err(Box::new((
            exp,
            applied_v,
            stale_schema_pg_error(format!(
                "group {} schema version {} outside F1 two-version window (applied {}, catalog {})",
                group.0, exp, applied_v, database_schema_version
            )),
        )));
    }
    if exp != applied_v {
        return Err(Box::new((
            exp,
            applied_v,
            stale_schema_pg_error(format!(
                "group {} applied schema version {} disagrees with statement expected version {}",
                group.0, applied_v, exp
            )),
        )));
    }
    Ok(())
}

/// Linearizable snapshot-timestamp barrier for newly touched range groups inside a
/// `REPEATABLE READ` / `SERIALIZABLE` transaction (`AC-T1.14.5`).
///
/// Runs a Raft `ReadIndex` barrier on `runtime` and compares the group's monotonic
/// `last_data_commit_ts` against `read_ts`: if any visible data commit occurred strictly after
/// `read_ts`, fails closed with PostgreSQL SQLSTATE `40001` so a newly touched group never leaks a
/// torn post-snapshot commit.
pub(crate) fn check_local_read_snapshot_ts(
    runtime: &PgRuntime,
    group: GroupId,
    read_ts: Option<u64>,
    until: Instant,
) -> Result<(), PgError> {
    let Some(t0) = read_ts else {
        return Ok(());
    };
    let Some(replica) = runtime.replica.as_ref() else {
        return Ok(());
    };
    if let Err(refusal) = replica.read_index_pg(until) {
        return Err(match refusal {
            amphora_api::Refusal::NotLeader { .. } => {
                PgError::error(SqlState::new("25006"), "replica is not leader")
            }
            amphora_api::Refusal::Timeout => {
                PgError::error(SqlState::new("57014"), "replicated operation timed out")
            }
            other => PgError::error(SqlState::new("40001"), other.to_string()),
        });
    }
    let last_commit = replica.published_read_point().last_data_commit_ts();
    if last_commit > t0 {
        return Err(PgError::error(
            SqlState::new("40001"),
            format!(
                "could not serialize access due to concurrent write on range group {} after snapshot timestamp",
                group.0
            ),
        ));
    }
    Ok(())
}

/// Wait-free post-read snapshot guard closing the TOCTOU window between
/// [`check_local_read_snapshot_ts`] and statement execution (`0` Raft hops, `0` allocs).
pub(crate) fn check_local_read_snapshot_ts_post(
    runtime: &PgRuntime,
    group: GroupId,
    read_ts: Option<u64>,
) -> Result<(), PgError> {
    let Some(t0) = read_ts else {
        return Ok(());
    };
    let Some(replica) = runtime.replica.as_ref() else {
        return Ok(());
    };
    if replica.published_read_point().last_data_commit_ts() > t0 {
        return Err(PgError::error(
            SqlState::new("40001"),
            format!(
                "could not serialize access due to concurrent write on range group {} after snapshot timestamp",
                group.0
            ),
        ));
    }
    Ok(())
}

struct InboundJob {
    from: u64,
    wire_id: u64,
    request: RemotePgRequest,
    enqueued_at: Instant,
}

struct WorkerPoolState {
    queue: VecDeque<Box<InboundJob>>,
    stopped: bool,
    spawned: usize,
    max_workers: usize,
    max_queue: usize,
    threads: Vec<std::thread::JoinHandle<()>>,
}

struct ResolveWorkerPoolState {
    queue: VecDeque<AsyncResolveJob>,
    ordered_queue: VecDeque<(AsyncResolveJob, Vec<GroupId>)>,
    stopped: bool,
    spawned: usize,
    max_workers: usize,
    max_queue: usize,
    threads: Vec<std::thread::JoinHandle<()>>,
}

/// Node-wide remote PostgreSQL execution hub bound to [`MuxPeerHub`] and [`PgDatabases`].
///
/// - **Zero idle overhead**: spawns `0` worker threads and `0` sockets at startup until the first
///   remote hop actually executes.
/// - **Bounded everywhere**: in-flight RPCs, active remote sessions, idempotency cache, inbound
///   worker queue, and dedicated async-resolve queue are all bounded by `session_limit`
///   (`CLAUDE.md §2`, `no-picked-constants`).
pub struct RemotePgHub {
    node_id: NodeId,
    node_epoch: u64,
    deadline: Duration,
    max_sessions: usize,
    budget: Arc<Budget>,
    databases: Weak<PgDatabases>,
    peer_hub: Arc<MuxPeerHub>,
    next_txn_seq: AtomicU64,
    next_pg_intent_seq: AtomicU64,
    last_commit_ts: AtomicU64,
    next_wire_id: AtomicU64,
    pending: Mutex<BTreeMap<u64, PendingEntry>>,
    active: Mutex<BTreeMap<RemoteTxnId, Arc<Mutex<ActiveRemoteSession>>>>,
    completed: Mutex<CompletedCache>,
    executor_pool: Mutex<RemoteExecutorPool>,
    workers: Mutex<WorkerPoolState>,
    worker_cv: Condvar,
    resolve_workers: Mutex<ResolveWorkerPoolState>,
    resolve_cv: Condvar,
    stopped: AtomicBool,
    metrics: HopMetrics,
    parallel_commits_total: AtomicU64,
    parallel_commit_rounds_total: AtomicU64,
    anchor_recoveries_total: AtomicU64,
    async_resolves_dispatched: AtomicU64,
    async_resolves_sync_fallback: AtomicU64,
    gather_queries_total: AtomicU64,
    gather_shards_queried_total: AtomicU64,
    gather_last_shard_count: AtomicU64,
    gather_colocated_joins_total: AtomicU64,
    gather_coordinator_joins_total: AtomicU64,
    stale_schema_refusals_total: AtomicU64,
    schema_phases_applied_total: AtomicU64,
    backfill_rows_scanned_total: AtomicU64,
    backfill_rows_updated_total: AtomicU64,
    /// Serializes authoritative home-group sequence block allocations and control mutations
    /// without blocking unrelated data groups (`W49-5b`).
    seq_alloc_lock: Mutex<()>,
}

fn current_epoch_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .max(1)
}

impl RemotePgHub {
    /// Creates a new idle [`RemotePgHub`] (spawning 0 background threads at startup).
    #[must_use]
    pub(crate) fn new(
        node_id: NodeId,
        deadline: Duration,
        session_limit: usize,
        budget: Arc<Budget>,
        databases: Weak<PgDatabases>,
        peer_hub: Arc<MuxPeerHub>,
    ) -> Arc<Self> {
        let max_sessions = session_limit.max(1);
        let hw_cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let max_workers = hw_cores.min(max_sessions).max(1);
        let epoch_now = current_epoch_nanos();
        Arc::new(Self {
            node_id,
            node_epoch: epoch_now,
            deadline,
            max_sessions,
            budget,
            databases,
            peer_hub,
            next_txn_seq: AtomicU64::new(1),
            next_pg_intent_seq: AtomicU64::new(1),
            last_commit_ts: AtomicU64::new(epoch_now),
            next_wire_id: AtomicU64::new(1),
            pending: Mutex::new(BTreeMap::new()),
            active: Mutex::new(BTreeMap::new()),
            completed: Mutex::new(CompletedCache::new(max_sessions)),
            executor_pool: Mutex::new(RemoteExecutorPool::new(max_workers, max_sessions)),
            workers: Mutex::new(WorkerPoolState {
                queue: VecDeque::new(),
                stopped: false,
                spawned: 0,
                max_workers,
                max_queue: max_sessions,
                threads: Vec::new(),
            }),
            worker_cv: Condvar::new(),
            resolve_workers: Mutex::new(ResolveWorkerPoolState {
                queue: VecDeque::new(),
                ordered_queue: VecDeque::new(),
                stopped: false,
                spawned: 0,
                max_workers,
                max_queue: max_sessions,
                threads: Vec::new(),
            }),
            resolve_cv: Condvar::new(),
            stopped: AtomicBool::new(false),
            metrics: HopMetrics::new(),
            parallel_commits_total: AtomicU64::new(0),
            parallel_commit_rounds_total: AtomicU64::new(0),
            anchor_recoveries_total: AtomicU64::new(0),
            async_resolves_dispatched: AtomicU64::new(0),
            async_resolves_sync_fallback: AtomicU64::new(0),
            gather_queries_total: AtomicU64::new(0),
            gather_shards_queried_total: AtomicU64::new(0),
            gather_last_shard_count: AtomicU64::new(0),
            gather_colocated_joins_total: AtomicU64::new(0),
            gather_coordinator_joins_total: AtomicU64::new(0),
            stale_schema_refusals_total: AtomicU64::new(0),
            schema_phases_applied_total: AtomicU64::new(0),
            backfill_rows_scanned_total: AtomicU64::new(0),
            backfill_rows_updated_total: AtomicU64::new(0),
            seq_alloc_lock: Mutex::new(()),
        })
    }

    fn checkout_executor(&self, key: &ExecPoolKey) -> Option<PooledExecutor> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let item = self
            .executor_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .checkout(key);
        if item.is_some() {
            self.metrics.pool_checkouts.fetch_add(1, Ordering::Relaxed);
        }
        item
    }

    fn checkin_executor(&self, key: ExecPoolKey, mut pooled: PooledExecutor) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        if !pooled.exec.reset_for_remote_pool() {
            return;
        }
        let evicted = self
            .executor_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .checkin(key, pooled);
        drop(evicted);
    }

    /// Evicts and drops all idle pooled remote executors bound to `group` so `GroupHost` close
    /// releases storage handles and file leases immediately (`AC-T1.14.8`).
    pub(crate) fn evict_group_executors(&self, group: GroupId) {
        let drained = self
            .executor_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .evict_group(group);
        drop(drained);
    }

    /// Snapshot of online F1 schema fencing and backfill telemetry (`AC-T1.14.5`).
    #[must_use]
    pub fn schema_f1_metrics(&self) -> SchemaF1MetricsSnapshot {
        SchemaF1MetricsSnapshot {
            stale_schema_refusals_total: self.stale_schema_refusals_total.load(Ordering::Relaxed),
            schema_phases_applied_total: self.schema_phases_applied_total.load(Ordering::Relaxed),
            backfill_rows_scanned_total: self.backfill_rows_scanned_total.load(Ordering::Relaxed),
            backfill_rows_updated_total: self.backfill_rows_updated_total.load(Ordering::Relaxed),
        }
    }

    /// Increments the stale-schema refusal counter (`AC-T1.14.5`).
    pub fn record_stale_schema_refusal(&self) {
        self.stale_schema_refusals_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Local node ID owning this hub.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Configured bounded RPC / cleanup deadline for this hub (`no-picked-constants`).
    #[must_use]
    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    /// Configured remote peer node IDs reachable over `MUX_PG_REMOTE`.
    #[must_use]
    pub fn peer_ids(&self) -> Vec<NodeId> {
        self.peer_hub.peer_ids().into_iter().map(NodeId).collect()
    }

    /// Allocates a cluster-unique [`RemoteTxnId`] originating from this node.
    #[must_use]
    pub fn next_txn_id(&self) -> RemoteTxnId {
        let seq = self.next_txn_seq.fetch_add(1, Ordering::Relaxed);
        RemoteTxnId {
            origin: self.node_id.0,
            seq,
        }
    }

    /// Allocates a restart-unique [`PgIntentTxnId`] originating from this coordinator node.
    #[must_use]
    pub fn next_pg_intent_txn_id(&self) -> PgIntentTxnId {
        let seq = self.next_pg_intent_seq.fetch_add(1, Ordering::Relaxed);
        PgIntentTxnId {
            coordinator: self.node_id.0,
            epoch: self.node_epoch,
            seq,
        }
    }

    /// Allocates a strictly monotonic HLC timestamp (`u64` nanoseconds) synchronized with
    /// [`crate::replication::advance_hlc_ns`] (`AC-T1.14.5`).
    #[must_use]
    pub fn next_commit_ts(&self) -> u64 {
        let prev = self.last_commit_ts.load(Ordering::Acquire);
        let next = advance_hlc_ns(prev);
        self.last_commit_ts.fetch_max(next, Ordering::Release);
        next
    }

    /// Advances the local HLC watermark past a peer-observed timestamp (`AC-T1.14.5`).
    pub fn observe_ts(&self, observed: u64) {
        if observed > 0 {
            let next = advance_hlc_ns(observed);
            self.last_commit_ts.fetch_max(next, Ordering::Release);
        }
    }

    /// Records one distributed read execution and its exact shard fan-out count (`AC-T1.14.5`).
    pub fn record_gather_query(
        &self,
        shards: u64,
        is_colocated_join: bool,
        is_coordinator_join: bool,
    ) {
        self.gather_queries_total.fetch_add(1, Ordering::Relaxed);
        self.gather_shards_queried_total
            .fetch_add(shards, Ordering::Relaxed);
        self.gather_last_shard_count
            .store(shards, Ordering::Release);
        if is_colocated_join {
            self.gather_colocated_joins_total
                .fetch_add(1, Ordering::Relaxed);
        }
        if is_coordinator_join {
            self.gather_coordinator_joins_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Snapshot of distributed read shard-pruning and join telemetry (`AC-T1.14.5`).
    #[must_use]
    pub fn gather_metrics(&self) -> GatherMetricsSnapshot {
        GatherMetricsSnapshot {
            queries_total: self.gather_queries_total.load(Ordering::Relaxed),
            shards_queried_total: self.gather_shards_queried_total.load(Ordering::Relaxed),
            last_shard_count: self.gather_last_shard_count.load(Ordering::Acquire),
            colocated_joins_total: self.gather_colocated_joins_total.load(Ordering::Relaxed),
            coordinator_joins_total: self.gather_coordinator_joins_total.load(Ordering::Relaxed),
        }
    }

    /// Records one completed Parallel Commit and the number of consensus rounds taken before ack.
    pub fn record_parallel_commit(&self, consensus_rounds: u64) {
        self.parallel_commits_total.fetch_add(1, Ordering::Relaxed);
        self.parallel_commit_rounds_total
            .fetch_add(consensus_rounds, Ordering::Relaxed);
    }

    /// Records one completed dead-coordinator / conflict anchor recovery.
    pub fn record_anchor_recovery(&self) {
        self.anchor_recoveries_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Snapshot of cross-group Parallel Commits and anchor-recovery telemetry.
    #[must_use]
    pub fn xgroup_metrics(&self) -> XGroupPgMetrics {
        XGroupPgMetrics {
            parallel_commits_total: self.parallel_commits_total.load(Ordering::Relaxed),
            parallel_commit_rounds_total: self.parallel_commit_rounds_total.load(Ordering::Relaxed),
            anchor_recoveries_total: self.anchor_recoveries_total.load(Ordering::Relaxed),
            async_resolves_dispatched: self.async_resolves_dispatched.load(Ordering::Relaxed),
            async_resolves_sync_fallback: self.async_resolves_sync_fallback.load(Ordering::Relaxed),
        }
    }

    /// Enqueues an asynchronous post-ack intent resolution job onto the dedicated bounded resolve
    /// pool (`CLAUDE.md §2–3`). Never competes with inbound SQL RPC backpressure and never drops
    /// silently: if even the dedicated resolve queue is full, falls back to a bounded synchronous
    /// resolution and increments `async_resolves_sync_fallback`.
    pub fn enqueue_async_resolve(self: &Arc<Self>, job: AsyncResolveJob) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let fallback_job = {
            let mut guard = self
                .resolve_workers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if guard.stopped {
                return;
            }
            if guard.queue.len().saturating_add(guard.ordered_queue.len()) >= guard.max_queue {
                Some(job)
            } else {
                guard.queue.push_back(job);
                if self.ensure_resolve_worker_locked(&mut guard) {
                    self.async_resolves_dispatched
                        .fetch_add(1, Ordering::Relaxed);
                    self.resolve_cv.notify_one();
                    None
                } else {
                    guard.queue.pop_back()
                }
            }
        };
        if let Some(job) = fallback_job {
            self.async_resolves_dispatched
                .fetch_add(1, Ordering::Relaxed);
            self.async_resolves_sync_fallback
                .fetch_add(1, Ordering::Relaxed);
            self.execute_async_resolve(job);
        }
    }

    /// Enqueues an anchor-first post-ack resolution: finalizes `anchor` (`finalize_anchor = true`)
    /// BEFORE resolving any non-anchor `followers` so no participant enters `Done(Committed)`
    /// while the anchor is still `Staging`, and retries transient leader failures within
    /// `self.deadline` (`W49-5c` B5).
    pub fn enqueue_async_resolve_ordered(
        self: &Arc<Self>,
        anchor: AsyncResolveJob,
        followers: Vec<GroupId>,
    ) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let fallback = {
            let mut guard = self
                .resolve_workers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if guard.stopped {
                return;
            }
            if guard.queue.len().saturating_add(guard.ordered_queue.len()) >= guard.max_queue {
                Some((anchor, followers))
            } else {
                guard.ordered_queue.push_back((anchor, followers));
                if self.ensure_resolve_worker_locked(&mut guard) {
                    self.async_resolves_dispatched
                        .fetch_add(1, Ordering::Relaxed);
                    self.resolve_cv.notify_one();
                    None
                } else {
                    guard.ordered_queue.pop_back()
                }
            }
        };
        if let Some((anchor, followers)) = fallback {
            self.async_resolves_dispatched
                .fetch_add(1, Ordering::Relaxed);
            self.async_resolves_sync_fallback
                .fetch_add(1, Ordering::Relaxed);
            self.execute_async_resolve_ordered(anchor, followers);
        }
    }

    fn execute_async_resolve_ordered(
        self: &Arc<Self>,
        anchor: AsyncResolveJob,
        followers: Vec<GroupId>,
    ) {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        let mut resolved_anchor = false;
        while !self.stopped.load(Ordering::Acquire) {
            match self.resolve_intent_on_group(
                &anchor.database,
                anchor.group,
                ResolveIntentParams {
                    pg_txn: anchor.pg_txn,
                    outcome: anchor.outcome,
                    commit_ts: anchor.commit_ts,
                    finalize_anchor: anchor.finalize_anchor,
                },
                until,
            ) {
                Ok(()) => {
                    resolved_anchor = true;
                    break;
                }
                Err(err) => {
                    if Instant::now() >= until {
                        tracing::warn!(
                            target: TARGET,
                            event = "async_resolve_failed",
                            database = %anchor.database,
                            group = anchor.group.0,
                            sqlstate = %err.code.code(),
                            error = %err.message,
                            "post-ack anchor resolution deferred to reader/writer anchor barrier"
                        );
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }
        if !resolved_anchor {
            return;
        }
        for group in followers {
            if self.stopped.load(Ordering::Acquire) {
                return;
            }
            self.execute_async_resolve(AsyncResolveJob {
                database: anchor.database.clone(),
                group,
                pg_txn: anchor.pg_txn,
                outcome: anchor.outcome,
                commit_ts: anchor.commit_ts,
                finalize_anchor: false,
            });
        }
    }

    fn execute_async_resolve(self: &Arc<Self>, job: AsyncResolveJob) {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        if let Err(err) = self.resolve_intent_on_group(
            &job.database,
            job.group,
            ResolveIntentParams {
                pg_txn: job.pg_txn,
                outcome: job.outcome,
                commit_ts: job.commit_ts,
                finalize_anchor: job.finalize_anchor,
            },
            until,
        ) {
            tracing::warn!(
                target: TARGET,
                event = "async_resolve_failed",
                database = %job.database,
                group = job.group.0,
                sqlstate = %err.code.code(),
                error = %err.message,
                "post-ack intent resolution deferred to reader/writer anchor barrier"
            );
        }
    }

    /// Exact count of currently open stateful remote transactions hosted by this node.
    #[must_use]
    pub fn active_remote_txns(&self) -> usize {
        self.reap_expired_sessions();
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Exact count of in-flight outbound remote RPCs waiting on replies from peers.
    #[must_use]
    pub fn pending_client_rpcs(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Exact count of entries in the bounded commit idempotency cache.
    #[must_use]
    pub fn completed_cache_len(&self) -> usize {
        self.completed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Snapshot of per-hop remote CPU / latency telemetry (`relentless-ceiling`).
    #[must_use]
    pub fn telemetry(&self) -> RemoteHopTelemetrySnapshot {
        self.metrics.snapshot()
    }

    /// Maximum legal encoded frame byte length for `MUX_PG_REMOTE` (`check-your-boundaries`).
    #[must_use]
    pub(crate) fn max_frame_bytes(&self) -> usize {
        self.peer_hub.max_wire_bytes().max(amphora_api::REQUEST_MAX)
    }

    /// Sends one correlated [`RemotePgRequest`] to `peer` over `MUX_PG_REMOTE`, returning an
    /// event-driven [`RemoteRpcWaiter`] without blocking the caller's shard.
    pub fn send_request(
        self: &Arc<Self>,
        peer: NodeId,
        request: RemotePgRequest,
    ) -> Result<RemoteRpcWaiter, PgError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "remote PG execution hub is shutting down",
            ));
        }
        let started = Instant::now();
        let wire_id = self.next_wire_id.fetch_add(1, Ordering::Relaxed);
        let group = request.group;
        let frame = RemotePgFrame::Request { wire_id, request };
        let payload = postcard::to_allocvec(&frame).map_err(|err| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("encoding remote PG request: {err}"),
            )
        })?;
        let max_bytes = self.max_frame_bytes();
        if payload.len() > max_bytes {
            return Err(PgError::error(
                SqlState::new("54000"),
                format!(
                    "remote PG request ({} bytes) exceeds frame limit ({max_bytes} bytes)",
                    payload.len()
                ),
            ));
        }
        let slot = Arc::new(Mutex::new(RpcSlot {
            reply: None,
            waker: None,
        }));
        {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            if pending.len() >= self.max_sessions {
                return Err(PgError::error(
                    CONFIGURATION_LIMIT_EXCEEDED,
                    format!(
                        "too many in-flight remote PG requests (limit {})",
                        self.max_sessions
                    ),
                ));
            }
            pending.insert(
                wire_id,
                PendingEntry {
                    peer: peer.0,
                    slot: Arc::clone(&slot),
                },
            );
        }
        if let Err(err) = self.peer_hub.send_pg_remote(peer.0, group, payload) {
            self.cancel_pending(wire_id);
            return Err(PgError::error(
                SqlState::new("08006"),
                format!("sending remote PG request to node {}: {err}", peer.0),
            ));
        }
        let gateway_encode_ns = duration_ns(started.elapsed());
        Ok(RemoteRpcWaiter {
            wire_id,
            started,
            gateway_encode_ns,
            slot,
            hub: Arc::downgrade(self),
            completed: false,
        })
    }

    /// Sends a non-blocking fire-and-forget rollback for `txn_id` on client disconnect / `Drop`
    /// so the remote range leader releases its session, connection, and overlay immediately.
    pub fn send_abort_best_effort(
        &self,
        peer: NodeId,
        database: String,
        group: GroupId,
        txn_id: RemoteTxnId,
        req_id: u64,
    ) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let wire_id = self.next_wire_id.fetch_add(1, Ordering::Relaxed);
        let frame = RemotePgFrame::Request {
            wire_id,
            request: RemotePgRequest {
                txn_id,
                req_id,
                database,
                group,
                role: String::new(),
                superuser: false,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind: RemoteReqKind::Rollback,
            },
        };
        if let Ok(payload) = postcard::to_allocvec(&frame) {
            let _ = self.peer_hub.send_pg_remote(peer.0, group, payload);
        }
    }

    /// Retries an idempotent [`RemotePgRequest`] (such as `Commit` or `Rollback`) across a
    /// transient peer link drop up to a bounded retry count derived from `deadline` (`safe-to-rerun`).
    pub fn send_idempotent_sync(
        self: &Arc<Self>,
        peer: NodeId,
        request: RemotePgRequest,
        until: Instant,
    ) -> Result<RemotePgReply, PgError> {
        let mut last_err: Option<PgError> = None;
        let max_tries = self.peer_hub.peer_ids().len().saturating_add(1);
        for _ in 0..max_tries {
            if Instant::now() >= until {
                break;
            }
            match self.send_request(peer, request.clone()) {
                Ok(waiter) => match waiter.wait_until(until) {
                    Ok(reply) => return Ok(reply),
                    Err(err) if err.code.code() == "08006" => {
                        last_err = Some(err);
                    }
                    Err(err) => return Err(err),
                },
                Err(err) if err.code.code() == "08006" => {
                    last_err = Some(err);
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            PgError::error(
                SqlState::new("08006"),
                format!("remote peer {} unavailable before deadline", peer.0),
            )
        }))
    }

    fn cancel_pending(&self, wire_id: u64) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        pending.remove(&wire_id);
    }

    /// Fails every pending outbound RPC targeting disconnected `peer` so callers wake immediately
    /// instead of waiting for timeout (`event-driven`, `fail-safely`).
    pub(crate) fn on_peer_disconnected(&self, peer: u64) {
        let failed: Vec<Arc<Mutex<RpcSlot>>> = {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            let ids: Vec<u64> = pending
                .iter()
                .filter_map(|(&id, entry)| if entry.peer == peer { Some(id) } else { None })
                .collect();
            let mut slots = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(entry) = pending.remove(&id) {
                    slots.push(entry.slot);
                }
            }
            slots
        };
        for slot in failed {
            let waker = {
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.reply = Some(Err(PgError::error(
                    SqlState::new("08006"),
                    format!("remote PG peer {peer} link disconnected"),
                )));
                guard.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Non-blocking inbound frame dispatch invoked by `daemon.rs::run_mux_pg_remote_loop`.
    /// Never blocks the `hyper-rt` shard waiting on SQL execution or Raft consensus!
    pub(crate) fn on_inbound_frame(self: &Arc<Self>, from: u64, group: GroupId, payload: &[u8]) {
        let frame: RemotePgFrame = match postcard::from_bytes(payload) {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(
                    target: TARGET,
                    event = "remote_frame_decode_failed",
                    from,
                    group = group.0,
                    error = %err,
                    "discarded malformed MUX_PG_REMOTE frame"
                );
                return;
            }
        };
        match frame {
            RemotePgFrame::Reply { wire_id, reply } => {
                let slot = self
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&wire_id)
                    .map(|e| e.slot);
                if let Some(slot) = slot {
                    let waker = {
                        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                        guard.reply = Some(Ok(reply));
                        guard.waker.take()
                    };
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }
            }
            RemotePgFrame::Request { wire_id, request } => {
                self.dispatch_inbound_request(from, wire_id, request);
            }
        }
    }

    fn dispatch_inbound_request(
        self: &Arc<Self>,
        from: u64,
        wire_id: u64,
        request: RemotePgRequest,
    ) {
        if self.stopped.load(Ordering::Acquire) {
            self.send_reply(
                from,
                request.group,
                wire_id,
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote node is shutting down",
                ))),
            );
            return;
        }
        // Fast-path idempotency hit on `Commit` without taking a worker slot (`safe-to-rerun`).
        let is_commit = {
            let mut cur = &request.kind;
            let mut hit = false;
            loop {
                match cur {
                    RemoteReqKind::Commit => {
                        hit = true;
                        break;
                    }
                    RemoteReqKind::SchemaFenced { inner, .. }
                    | RemoteReqKind::EscrowFenced { inner, .. } => {
                        cur = inner.as_ref();
                    }
                    _ => break,
                }
            }
            hit
        };
        if is_commit
            && let Some(cached) = self
                .completed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(request.txn_id, request.req_id)
        {
            self.send_reply(from, request.group, wire_id, cached);
            return;
        }
        let job = InboundJob {
            from,
            wire_id,
            request,
            enqueued_at: Instant::now(),
        };
        let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.stopped {
            let group = job.request.group;
            drop(guard);
            self.send_reply(
                from,
                group,
                wire_id,
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote node is shutting down",
                ))),
            );
            return;
        }
        if guard.queue.len() >= guard.max_queue {
            let group = job.request.group;
            let limit = guard.max_queue;
            drop(guard);
            self.send_reply(
                from,
                group,
                wire_id,
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    SqlState::TOO_MANY_CONNECTIONS,
                    format!("remote PG worker queue full (limit {limit})"),
                ))),
            );
            return;
        }
        guard.queue.push_back(Box::new(job));
        if !self.ensure_worker_locked(&mut guard) {
            let dropped = guard.queue.pop_back();
            drop(guard);
            if let Some(job) = dropped {
                self.send_reply(
                    job.from,
                    job.request.group,
                    job.wire_id,
                    RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "spawning remote PG worker failed",
                    ))),
                );
            }
            return;
        }
        self.worker_cv.notify_one();
    }

    fn ensure_worker_locked(self: &Arc<Self>, guard: &mut WorkerPoolState) -> bool {
        if guard.spawned < guard.max_workers
            && (guard.spawned == 0 || guard.queue.len() > guard.spawned)
        {
            let hub = Arc::clone(self);
            let idx = guard.spawned;
            match std::thread::Builder::new()
                .name(format!("amphora.pg-remote-{idx}"))
                .spawn(move || hub.worker_loop())
            {
                Ok(handle) => {
                    guard.spawned = guard.spawned.saturating_add(1);
                    guard.threads.push(handle);
                    return true;
                }
                Err(err) => {
                    tracing::warn!(
                        target: TARGET,
                        event = "remote_worker_spawn_failed",
                        error = %err,
                        "failed spawning bounded remote PG worker"
                    );
                    return guard.spawned > 0;
                }
            }
        }
        guard.spawned > 0
    }

    fn ensure_resolve_worker_locked(self: &Arc<Self>, guard: &mut ResolveWorkerPoolState) -> bool {
        if guard.spawned < guard.max_workers
            && (guard.spawned == 0 || guard.queue.len() > guard.spawned)
        {
            let hub = Arc::clone(self);
            let idx = guard.spawned;
            match std::thread::Builder::new()
                .name(format!("amphora.pg-resolve-{idx}"))
                .spawn(move || hub.resolve_worker_loop())
            {
                Ok(handle) => {
                    guard.spawned = guard.spawned.saturating_add(1);
                    guard.threads.push(handle);
                    return true;
                }
                Err(err) => {
                    tracing::warn!(
                        target: TARGET,
                        event = "resolve_worker_spawn_failed",
                        error = %err,
                        "failed spawning bounded PG async-resolve worker"
                    );
                    return guard.spawned > 0;
                }
            }
        }
        guard.spawned > 0
    }

    fn worker_loop(self: Arc<Self>) {
        loop {
            let job = {
                let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
                while guard.queue.is_empty() && !guard.stopped {
                    guard = self
                        .worker_cv
                        .wait(guard)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                if guard.stopped && guard.queue.is_empty() {
                    return;
                }
                guard.queue.pop_front()
            };
            let Some(job) = job else {
                continue;
            };
            let job = *job;
            let queue_wait_ns = duration_ns(job.enqueued_at.elapsed());
            let group = job.request.group;
            let reply = self.handle_request(job.request, queue_wait_ns);
            self.metrics.record_server_hop();
            self.send_reply(job.from, group, job.wire_id, reply);
        }
    }

    fn resolve_worker_loop(self: Arc<Self>) {
        loop {
            let job = {
                let mut guard = self
                    .resolve_workers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                while guard.queue.is_empty() && guard.ordered_queue.is_empty() && !guard.stopped {
                    guard = self
                        .resolve_cv
                        .wait(guard)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                if guard.stopped && guard.queue.is_empty() && guard.ordered_queue.is_empty() {
                    return;
                }
                if let Some((anchor, followers)) = guard.ordered_queue.pop_front() {
                    Some((anchor, Some(followers)))
                } else {
                    guard.queue.pop_front().map(|j| (j, None))
                }
            };
            let Some((job, followers)) = job else {
                continue;
            };
            match followers {
                Some(fs) => self.execute_async_resolve_ordered(job, fs),
                None => self.execute_async_resolve(job),
            }
        }
    }

    fn send_reply(&self, to: u64, group: GroupId, wire_id: u64, reply: RemotePgReply) {
        let frame = RemotePgFrame::Reply { wire_id, reply };
        let Ok(payload) = postcard::to_allocvec(&frame) else {
            return;
        };
        let _ = self.peer_hub.send_pg_remote(to, group, payload);
    }

    fn reap_expired_sessions(&self) {
        let now = Instant::now();
        let expired: Vec<Arc<Mutex<ActiveRemoteSession>>> = {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            let mut dead_keys = Vec::new();
            for (&id, slot) in active.iter() {
                if let Ok(guard) = slot.try_lock()
                    && guard.expires_at <= now
                {
                    dead_keys.push(id);
                }
            }
            let mut removed = Vec::with_capacity(dead_keys.len());
            for id in dead_keys {
                if let Some(slot) = active.remove(&id) {
                    removed.push(slot);
                }
            }
            removed
        };
        for slot in expired {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = guard.txn.take();
        }
    }

    fn check_shard_schema_fence(
        &self,
        database: &str,
        group: GroupId,
        runtime: &PgRuntime,
        expected_schema_version: Option<u64>,
        lease_expiry_hlc: Option<u64>,
    ) -> Result<(), RemotePgReply> {
        let db_v = self
            .databases
            .upgrade()
            .map_or(0, |dbs| dbs.database_schema_version(database));
        if let Err(boxed) = validate_local_shard_schema_fence(
            runtime,
            group,
            expected_schema_version,
            lease_expiry_hlc,
            db_v,
        ) {
            let (expected, found, err) = *boxed;
            self.record_stale_schema_refusal();
            return Err(RemotePgReply::StaleSchema {
                expected,
                found,
                message: err.message,
            });
        }
        Ok(())
    }

    fn check_owner_escrow_fence(
        group: GroupId,
        runtime: &PgRuntime,
        stmt: &RemoteStmt,
        caller_escrow_epoch: u64,
    ) -> Result<(), RemotePgReply> {
        if matches!(stmt, RemoteStmt::EscrowAdd { .. }) {
            return Ok(());
        }
        let Some(rep) = runtime.replica.as_ref() else {
            return Ok(());
        };
        let owner_epoch = rep.published_read_point().max_active_owner_escrow_epoch();
        if owner_epoch > caller_escrow_epoch {
            return Err(RemotePgReply::StaleRange {
                message: format!(
                    "stale escrow epoch on group {}: caller {caller_escrow_epoch} < owner {owner_epoch}",
                    group.0
                ),
            });
        }
        Ok(())
    }

    fn handle_request(self: &Arc<Self>, req: RemotePgRequest, queue_wait_ns: u64) -> RemotePgReply {
        let work_start = Instant::now();
        self.reap_expired_sessions();
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);

        let mut expected_schema_version = None;
        let mut lease_expiry_hlc = None;
        let mut caller_escrow_epoch = 0u64;
        let mut kind = req.kind;
        loop {
            match kind {
                RemoteReqKind::SchemaFenced {
                    expected_schema_version: v,
                    lease_expiry_hlc: h,
                    inner,
                } => {
                    expected_schema_version = Some(v);
                    lease_expiry_hlc = h;
                    kind = *inner;
                }
                RemoteReqKind::EscrowFenced {
                    caller_escrow_epoch: ep,
                    inner,
                } => {
                    caller_escrow_epoch = caller_escrow_epoch.max(ep);
                    kind = *inner;
                }
                other => {
                    kind = other;
                    break;
                }
            }
        }

        match kind {
            RemoteReqKind::Rollback => {
                let removed = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&req.txn_id);
                if let Some(slot) = removed {
                    let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(txn) = guard.txn.take() {
                        let _ = txn.rollback(until);
                    }
                }
                RemotePgReply::Ok {
                    leader_work_ns: duration_ns(work_start.elapsed()),
                    queue_wait_ns,
                }
            }
            RemoteReqKind::Commit => {
                if let Some(cached) = self
                    .completed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(req.txn_id, req.req_id)
                {
                    return cached;
                }
                let removed = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&req.txn_id);
                let Some(slot) = removed else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction no longer exists (expired or already ended)",
                    )));
                };
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                let Some(mut txn) = guard.txn.take() else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction already ended",
                    )));
                };
                drop(guard);
                txn.merge_fences(&req.route_fences);
                if expected_schema_version.is_some() {
                    txn.set_expected_schema_version(expected_schema_version);
                }
                let reply = match txn.commit(until) {
                    Ok((bytes, exec_work_ns)) => {
                        if let Some(err) = extract_wire_error(&bytes) {
                            if let Some(conflict) = decode_pg_intent_conflict_pg_error(&err) {
                                let _ = self.resolve_pg_intent_via_anchor(
                                    &req.database,
                                    req.group,
                                    &conflict,
                                    until,
                                );
                            }
                            if is_stale_schema_pg_error(&err) {
                                self.record_stale_schema_refusal();
                                let found = self.shard_schema_version(req.group);
                                RemotePgReply::StaleSchema {
                                    expected: expected_schema_version.unwrap_or(0),
                                    found,
                                    message: err.message,
                                }
                            } else if is_stale_range_pg_error(&err) {
                                RemotePgReply::StaleRange {
                                    message: err.message,
                                }
                            } else {
                                RemotePgReply::Wire {
                                    bytes,
                                    leader_work_ns: exec_work_ns,
                                    queue_wait_ns,
                                }
                            }
                        } else {
                            RemotePgReply::Wire {
                                bytes,
                                leader_work_ns: exec_work_ns,
                                queue_wait_ns,
                            }
                        }
                    }
                    Err(err) => {
                        if let Some(conflict) = decode_pg_intent_conflict_pg_error(&err) {
                            let _ = self.resolve_pg_intent_via_anchor(
                                &req.database,
                                req.group,
                                &conflict,
                                until,
                            );
                        }
                        if is_stale_schema_pg_error(&err) {
                            self.record_stale_schema_refusal();
                            let found = self.shard_schema_version(req.group);
                            RemotePgReply::StaleSchema {
                                expected: expected_schema_version.unwrap_or(0),
                                found,
                                message: err.message,
                            }
                        } else if is_stale_range_pg_error(&err) {
                            RemotePgReply::StaleRange {
                                message: err.message,
                            }
                        } else {
                            RemotePgReply::PgError(WirePgError::from_pg(&err))
                        }
                    }
                };
                self.completed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(req.txn_id, req.req_id, reply.clone());
                reply
            }
            RemoteReqKind::Exec { stmt } => {
                let slot = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&req.txn_id)
                    .cloned();
                let Some(slot) = slot else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction no longer exists (expired or already ended)",
                    )));
                };
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.expires_at = until;
                let session_read_ts = guard.read_ts;
                let Some(txn) = guard.txn.as_mut() else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction already ended",
                    )));
                };
                if txn.group != req.group {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "cross-group transaction ({} -> {}) requires Parallel Commits",
                            txn.group.0, req.group.0
                        ),
                    )));
                }
                if let Ok(rt) = self.resolve_local_leader_runtime(req.group, false) {
                    if let Err(stale) = self.check_shard_schema_fence(
                        &req.database,
                        req.group,
                        &rt,
                        expected_schema_version,
                        lease_expiry_hlc,
                    ) {
                        return stale;
                    }
                    if let Err(stale) =
                        Self::check_owner_escrow_fence(req.group, &rt, &stmt, caller_escrow_epoch)
                    {
                        return stale;
                    }
                }
                txn.merge_fences(&req.route_fences);
                if expected_schema_version.is_some() {
                    txn.set_expected_schema_version(expected_schema_version);
                }
                if let Err(err) = self.ensure_read_visibility_barrier(
                    &req.database,
                    req.group,
                    session_read_ts,
                    until,
                ) {
                    return self.barrier_error_to_remote_reply(req.group, err);
                }
                match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, exec_work_ns)) => {
                        if let Some(err) = extract_wire_error(&bytes)
                            && is_stale_schema_pg_error(&err)
                        {
                            self.record_stale_schema_refusal();
                            let found = self.shard_schema_version(req.group);
                            return RemotePgReply::StaleSchema {
                                expected: expected_schema_version.unwrap_or(0),
                                found,
                                message: err.message,
                            };
                        }
                        RemotePgReply::Wire {
                            bytes,
                            leader_work_ns: exec_work_ns,
                            queue_wait_ns,
                        }
                    }
                    Err(err) if is_escrow_allowance_exhausted_pg_error(&err) => {
                        RemotePgReply::EscrowAllowanceExhausted
                    }
                    Err(err) if is_escrow_stale_epoch_pg_error(&err) => {
                        RemotePgReply::EscrowStaleEpoch {
                            message: err.message,
                        }
                    }
                    Err(err) if is_stale_schema_pg_error(&err) => {
                        self.record_stale_schema_refusal();
                        let found = self.shard_schema_version(req.group);
                        RemotePgReply::StaleSchema {
                            expected: expected_schema_version.unwrap_or(0),
                            found,
                            message: err.message,
                        }
                    }
                    Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
                }
            }
            RemoteReqKind::Autocommit { stmt } => {
                let runtime = match self.resolve_local_leader_runtime(req.group, true) {
                    Ok(rt) => rt,
                    Err(reply) => return reply,
                };
                if let Err(stale) = self.check_shard_schema_fence(
                    &req.database,
                    req.group,
                    &runtime,
                    expected_schema_version,
                    lease_expiry_hlc,
                ) {
                    return stale;
                }
                if let Err(err) =
                    self.ensure_read_visibility_barrier(&req.database, req.group, None, until)
                {
                    return self.barrier_error_to_remote_reply(req.group, err);
                }
                if let Err(stale) =
                    Self::check_owner_escrow_fence(req.group, &runtime, &stmt, caller_escrow_epoch)
                {
                    return stale;
                }
                if !req.route_fences.is_empty()
                    && let Some(rep) = runtime.replica.as_ref()
                    && let Err(msg) = rep
                        .published_read_point()
                        .check_read_route_fences(&req.route_fences)
                {
                    return RemotePgReply::StaleRange { message: msg };
                }
                let max_attempts = self
                    .max_sessions
                    .min(self.peer_hub.peer_ids().len().saturating_add(2))
                    .max(2);
                let mut attempts = 0usize;
                loop {
                    attempts = attempts.saturating_add(1);
                    let mut txn = match LocalGroupTxn::open_pooled(LocalGroupOpenArgs {
                        group: req.group,
                        runtime: &runtime,
                        hub: Some(self),
                        budget: &self.budget,
                        role: &req.role,
                        superuser: req.superuser,
                        time_zone: &req.time_zone,
                        route_fences: req.route_fences.clone(),
                    }) {
                        Ok(mut txn) => {
                            txn.set_expected_schema_version(expected_schema_version);
                            if expected_schema_version.is_some()
                                && let Some(db) = self
                                    .databases
                                    .upgrade()
                                    .and_then(|dbs| dbs.open_database_by_name(&req.database))
                            {
                                txn.set_schema_source(db);
                            }
                            txn
                        }
                        Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
                    };
                    match txn.exec_stmt(&stmt, until) {
                        Ok((bytes, exec_work_ns)) => {
                            if let Some(err) = extract_wire_error(&bytes) {
                                if let Some(conflict) = decode_pg_intent_conflict_pg_error(&err)
                                    && attempts < max_attempts
                                    && Instant::now() < until
                                    && self
                                        .resolve_pg_intent_via_anchor(
                                            &req.database,
                                            req.group,
                                            &conflict,
                                            until,
                                        )
                                        .is_ok()
                                {
                                    continue;
                                }
                                if is_stale_schema_pg_error(&err) {
                                    self.record_stale_schema_refusal();
                                    let found = self.shard_schema_version(req.group);
                                    return RemotePgReply::StaleSchema {
                                        expected: expected_schema_version.unwrap_or(0),
                                        found,
                                        message: err.message,
                                    };
                                } else if is_stale_range_pg_error(&err) {
                                    return RemotePgReply::StaleRange {
                                        message: err.message,
                                    };
                                } else if is_not_leader_pg_error(&err) {
                                    return RemotePgReply::NotLeader {
                                        leader: self.current_leader_hint(req.group),
                                    };
                                }
                                return RemotePgReply::Wire {
                                    bytes,
                                    leader_work_ns: exec_work_ns,
                                    queue_wait_ns,
                                };
                            }
                            return RemotePgReply::Wire {
                                bytes,
                                leader_work_ns: exec_work_ns,
                                queue_wait_ns,
                            };
                        }
                        Err(err) => {
                            if let Some(conflict) = decode_pg_intent_conflict_pg_error(&err)
                                && attempts < max_attempts
                                && Instant::now() < until
                                && self
                                    .resolve_pg_intent_via_anchor(
                                        &req.database,
                                        req.group,
                                        &conflict,
                                        until,
                                    )
                                    .is_ok()
                            {
                                continue;
                            }
                            if is_escrow_allowance_exhausted_pg_error(&err) {
                                return RemotePgReply::EscrowAllowanceExhausted;
                            } else if is_escrow_stale_epoch_pg_error(&err) {
                                return RemotePgReply::EscrowStaleEpoch {
                                    message: err.message,
                                };
                            } else if is_stale_schema_pg_error(&err) {
                                self.record_stale_schema_refusal();
                                let found = self.shard_schema_version(req.group);
                                return RemotePgReply::StaleSchema {
                                    expected: expected_schema_version.unwrap_or(0),
                                    found,
                                    message: err.message,
                                };
                            } else if is_stale_range_pg_error(&err) {
                                return RemotePgReply::StaleRange {
                                    message: err.message,
                                };
                            } else if is_not_leader_pg_error(&err) {
                                return RemotePgReply::NotLeader {
                                    leader: self.current_leader_hint(req.group),
                                };
                            } else if err.code.code() == "40001"
                                && attempts < max_attempts
                                && Instant::now() < until
                            {
                                continue;
                            }
                            return RemotePgReply::PgError(WirePgError::from_pg(&err));
                        }
                    }
                }
            }
            RemoteReqKind::ReadQuery { stmt } => self.handle_read_query(ReadQueryArgs {
                database: req.database,
                group: req.group,
                role: req.role,
                superuser: req.superuser,
                time_zone: req.time_zone,
                route_fences: req.route_fences,
                stmt,
                read_ts: None,
                expected_schema_version,
                lease_expiry_hlc,
                caller_escrow_epoch,
                queue_wait_ns,
                until,
            }),
            RemoteReqKind::ReadQueryAt { stmt, read_ts } => self.handle_read_query(ReadQueryArgs {
                database: req.database,
                group: req.group,
                role: req.role,
                superuser: req.superuser,
                time_zone: req.time_zone,
                route_fences: req.route_fences,
                stmt,
                read_ts,
                expected_schema_version,
                lease_expiry_hlc,
                caller_escrow_epoch,
                queue_wait_ns,
                until,
            }),
            RemoteReqKind::BeginAndExec {
                stmt,
                isolation,
                read_only,
            } => self.handle_begin_and_exec(BeginExecArgs {
                txn_id: req.txn_id,
                database: req.database,
                group: req.group,
                role: req.role,
                superuser: req.superuser,
                time_zone: req.time_zone,
                route_fences: req.route_fences,
                stmt,
                isolation,
                read_only,
                read_ts: None,
                expected_schema_version,
                lease_expiry_hlc,
                caller_escrow_epoch,
                queue_wait_ns,
                until,
            }),
            RemoteReqKind::BeginAndExecAt {
                stmt,
                isolation,
                read_only,
                read_ts,
            } => self.handle_begin_and_exec(BeginExecArgs {
                txn_id: req.txn_id,
                database: req.database,
                group: req.group,
                role: req.role,
                superuser: req.superuser,
                time_zone: req.time_zone,
                route_fences: req.route_fences,
                stmt,
                isolation,
                read_only,
                read_ts,
                expected_schema_version,
                lease_expiry_hlc,
                caller_escrow_epoch,
                queue_wait_ns,
                until,
            }),
            RemoteReqKind::StageIntent {
                pg_txn,
                anchor_group,
                priority,
                commit_ts,
                staging_participants,
                validate_reads,
            } => {
                if expected_schema_version.is_some()
                    && let Some(runtime) = self
                        .databases
                        .upgrade()
                        .and_then(|dbs| dbs.group_runtime(req.group))
                    && let Err(stale) = self.check_shard_schema_fence(
                        &req.database,
                        req.group,
                        &runtime,
                        expected_schema_version,
                        lease_expiry_hlc,
                    )
                {
                    return stale;
                }
                let slot = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&req.txn_id)
                    .cloned();
                let Some(slot) = slot else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction no longer exists for StageIntent",
                    )));
                };
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.expires_at = until;
                let Some(txn) = guard.txn.as_mut() else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction already ended before StageIntent",
                    )));
                };
                if let Ok(rt) = self.resolve_local_leader_runtime(req.group, true)
                    && let Err(stale) = self.check_shard_schema_fence(
                        &req.database,
                        req.group,
                        &rt,
                        expected_schema_version,
                        lease_expiry_hlc,
                    )
                {
                    let _ = guard.txn.take();
                    drop(guard);
                    self.active
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&req.txn_id);
                    return stale;
                }
                txn.merge_fences(&req.route_fences);
                if expected_schema_version.is_some() {
                    txn.set_expected_schema_version(expected_schema_version);
                }
                let op = PgIntentOp::Stage {
                    txn: pg_txn,
                    anchor_group: anchor_group.0,
                    priority,
                    commit_ts,
                    staging_participants: staging_participants
                        .map(|parts| parts.into_iter().map(|g| g.0).collect()),
                    validate_reads,
                    snapshot_index: 0,
                };
                let staged = txn.stage_intent(op, until);
                match staged {
                    Ok((
                        StageIntentOutcome::Staged {
                            applied_index,
                            commit_ts,
                        },
                        exec_work_ns,
                    )) => {
                        let _ = guard.txn.take();
                        drop(guard);
                        self.active
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove(&req.txn_id);
                        RemotePgReply::IntentStaged {
                            applied_index,
                            commit_ts,
                            leader_work_ns: exec_work_ns,
                            queue_wait_ns,
                        }
                    }
                    Ok((StageIntentOutcome::Conflict(conflict), _)) => {
                        // Keep `req.txn_id` open in `self.active` so the coordinator can resolve
                        // the holder via its anchor and retry `StageIntent` cleanly.
                        RemotePgReply::IntentConflict { conflict }
                    }
                    Err(err) => {
                        let _ = guard.txn.take();
                        drop(guard);
                        self.active
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove(&req.txn_id);
                        if is_stale_schema_pg_error(&err) {
                            self.record_stale_schema_refusal();
                            let found = self.shard_schema_version(req.group);
                            RemotePgReply::StaleSchema {
                                expected: expected_schema_version.unwrap_or(0),
                                found,
                                message: err.message,
                            }
                        } else if is_stale_range_pg_error(&err) {
                            RemotePgReply::StaleRange {
                                message: err.message,
                            }
                        } else if is_not_leader_pg_error(&err) {
                            RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(req.group),
                            }
                        } else {
                            RemotePgReply::PgError(WirePgError::from_pg(&err))
                        }
                    }
                }
            }
            RemoteReqKind::QueryAnchor { pg_txn } => {
                match self.query_anchor_local(req.group, pg_txn, until) {
                    Ok(status) => RemotePgReply::AnchorStatus { status },
                    Err(reply) => reply,
                }
            }
            RemoteReqKind::PreventAnchor {
                pg_txn,
                outcome,
                commit_ts,
            } => match self.prevent_anchor_local(req.group, pg_txn, outcome, commit_ts, until) {
                Ok(status) => RemotePgReply::AnchorStatus { status },
                Err(reply) => reply,
            },
            RemoteReqKind::QueryIntentState {
                pg_txn,
                prevent_if_absent,
            } => match self.query_intent_state_local(req.group, pg_txn, prevent_if_absent, until) {
                Ok(state) => RemotePgReply::IntentState { state },
                Err(reply) => reply,
            },
            RemoteReqKind::ResolveIntent {
                pg_txn,
                outcome,
                commit_ts,
                finalize_anchor,
            } => match self.resolve_intent_local(
                req.group,
                pg_txn,
                outcome,
                commit_ts,
                finalize_anchor,
                until,
            ) {
                Ok(leader_work_ns) => RemotePgReply::Ok {
                    leader_work_ns,
                    queue_wait_ns,
                },
                Err(reply) => reply,
            },
            RemoteReqKind::ApplySchemaPhase {
                schema_version,
                lease_horizon_hlc,
                prior_lease_horizon_hlc,
                ddl_sql,
            } => match self.apply_schema_phase_local(
                req.group,
                ApplySchemaPhaseArgs {
                    schema_version,
                    lease_horizon_hlc,
                    prior_lease_horizon_hlc,
                    ddl_sql,
                },
                until,
            ) {
                Ok(leader_work_ns) => RemotePgReply::Ok {
                    leader_work_ns,
                    queue_wait_ns,
                },
                Err(reply) => reply,
            },
            RemoteReqKind::AdoptSchemaLease {
                schema_version,
                lease_expiry_hlc,
            } => {
                if let Some(dbs) = self.databases.upgrade() {
                    dbs.adopt_schema_lease(&req.database, schema_version, lease_expiry_hlc);
                }
                RemotePgReply::Ok {
                    leader_work_ns: duration_ns(work_start.elapsed()),
                    queue_wait_ns,
                }
            }
            RemoteReqKind::BackfillBatch {
                expected_schema_version: batch_v,
                table_name,
                pk_column,
                after_pk,
                max_rows,
                action,
            } => self.handle_backfill_batch_local(
                &req.database,
                req.group,
                BackfillBatchArgs {
                    expected_schema_version: batch_v,
                    table_name,
                    pk_column,
                    after_pk,
                    max_rows,
                    action,
                },
                until,
            ),
            RemoteReqKind::UniqueKeyControl { op } => {
                self.handle_unique_key_control_local(req.group, &op, until)
            }
            RemoteReqKind::AllocateSequenceBlock {
                seq_name,
                requested_count,
            } => self.handle_allocate_sequence_block_local(
                req.group,
                &seq_name,
                requested_count,
                until,
            ),
            RemoteReqKind::SequenceControl { op } => {
                self.handle_sequence_control_local(&req.database, req.group, &op, until)
            }
            RemoteReqKind::InvalidateSequenceCache { seq_name, epoch } => {
                if let Some(dbs) = self.databases.upgrade() {
                    dbs.invalidate_sequence_cache(&req.database, seq_name.as_deref(), epoch);
                }
                RemotePgReply::Ok {
                    leader_work_ns: duration_ns(work_start.elapsed()),
                    queue_wait_ns,
                }
            }
            RemoteReqKind::ExecHomeDdl { sql } => self.handle_exec_home_ddl_local(req.group, &sql),
            RemoteReqKind::ReshardInspectTable {
                table_name,
                span,
                key_map_hint,
            } => self.handle_reshard_inspect_local(
                req.group,
                &table_name,
                span,
                key_map_hint.as_ref(),
                until,
            ),
            RemoteReqKind::ReshardPrepareTarget(args) => {
                self.handle_reshard_prepare_target_local(req.group, &args, until)
            }
            RemoteReqKind::ReshardExportChunk(args) => {
                self.handle_reshard_export_chunk_local(req.group, &args, until)
            }
            RemoteReqKind::ReshardImportChunk(args) => {
                self.handle_reshard_import_chunk_local(req.group, &args, until)
            }
            RemoteReqKind::ReshardFenceControl { op } => {
                self.handle_reshard_fence_control_local(req.group, &op, until)
            }
            RemoteReqKind::ReshardSweepChunk(args) => {
                self.handle_reshard_sweep_chunk_local(req.group, &args, until)
            }
            RemoteReqKind::ReshardListLocalTables => {
                self.handle_reshard_list_local_tables_local(req.group, until)
            }
            RemoteReqKind::ReshardListUniqueKeys { table_prefix } => {
                self.handle_reshard_list_unique_keys_local(req.group, &table_prefix, until)
            }
            RemoteReqKind::EscrowInspectRow(args) => {
                self.handle_escrow_inspect_row_local(&req.database, req.group, &args, until)
            }
            RemoteReqKind::EscrowInstallPart(args) => {
                self.handle_escrow_install_part_local(req.group, &args, until)
            }
            RemoteReqKind::EscrowFenceAndReadDelta(args) => self
                .handle_escrow_fence_and_read_delta_local(&req.database, req.group, &args, until),
            RemoteReqKind::EscrowReadPart(args) => {
                self.handle_escrow_read_part_local(&req.database, req.group, &args, until)
            }
            RemoteReqKind::EscrowFoldOnOwner(args) => {
                self.handle_escrow_fold_on_owner_local(req.group, &args, until)
            }
            RemoteReqKind::EscrowDeletePart(args) => {
                self.handle_escrow_delete_part_local(req.group, &args, until)
            }
            RemoteReqKind::SchemaFenced { .. } | RemoteReqKind::EscrowFenced { .. } => {
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "nested fenced remote request",
                )))
            }
        }
    }

    fn shard_schema_version(&self, group: GroupId) -> u64 {
        self.databases
            .upgrade()
            .and_then(|dbs| dbs.group_runtime(group))
            .and_then(|rt| {
                rt.replica
                    .as_ref()
                    .map(|r| r.published_read_point().schema_version())
            })
            .unwrap_or(0)
    }

    fn handle_read_query(self: &Arc<Self>, args: ReadQueryArgs) -> RemotePgReply {
        let ReadQueryArgs {
            database,
            group,
            role,
            superuser,
            time_zone,
            route_fences,
            stmt,
            read_ts,
            expected_schema_version,
            lease_expiry_hlc,
            caller_escrow_epoch,
            queue_wait_ns,
            until,
        } = args;
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        if let Err(stale) = self.check_shard_schema_fence(
            &database,
            group,
            &runtime,
            expected_schema_version,
            lease_expiry_hlc,
        ) {
            return stale;
        }
        if let Some(ts) = read_ts {
            self.observe_ts(ts);
        }
        let mut txn = match LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
            database: &database,
            group,
            runtime: &runtime,
            hub: Some(self),
            budget: &self.budget,
            role: &role,
            superuser,
            time_zone: &time_zone,
            route_fences: route_fences.clone(),
            read_ts,
            until,
        }) {
            Ok(mut txn) => {
                if !route_fences.is_empty()
                    && let Some(rep) = runtime.replica.as_ref()
                    && let Err(msg) = rep
                        .published_read_point()
                        .check_read_route_fences(&route_fences)
                {
                    return RemotePgReply::StaleRange { message: msg };
                }
                if let Err(stale) = self.check_shard_schema_fence(
                    &database,
                    group,
                    &runtime,
                    expected_schema_version,
                    lease_expiry_hlc,
                ) {
                    return stale;
                }
                if let Err(stale) =
                    Self::check_owner_escrow_fence(group, &runtime, &stmt, caller_escrow_epoch)
                {
                    return stale;
                }
                txn.set_expected_schema_version(expected_schema_version);
                if expected_schema_version.is_some()
                    && let Some(db) = self
                        .databases
                        .upgrade()
                        .and_then(|dbs| dbs.open_database_by_name(&database))
                {
                    txn.set_schema_source(db);
                }
                txn
            }
            Err(err) => return self.barrier_error_to_remote_reply(group, err),
        };
        match txn.exec_stmt(&stmt, until) {
            Ok((bytes, exec_work_ns)) => {
                if let Some(err) = extract_wire_error(&bytes) {
                    if is_stale_schema_pg_error(&err) {
                        self.record_stale_schema_refusal();
                        let found = self.shard_schema_version(group);
                        return RemotePgReply::StaleSchema {
                            expected: expected_schema_version.unwrap_or(0),
                            found,
                            message: err.message,
                        };
                    }
                    if is_not_leader_pg_error(&err) {
                        return RemotePgReply::NotLeader {
                            leader: self.current_leader_hint(group),
                        };
                    }
                } else if let Err(err) = check_local_read_snapshot_ts_post(&runtime, group, read_ts)
                {
                    return RemotePgReply::PgError(WirePgError::from_pg(&err));
                }
                RemotePgReply::Wire {
                    bytes,
                    leader_work_ns: exec_work_ns,
                    queue_wait_ns,
                }
            }
            Err(err) => {
                if is_stale_schema_pg_error(&err) {
                    self.record_stale_schema_refusal();
                    let found = self.shard_schema_version(group);
                    RemotePgReply::StaleSchema {
                        expected: expected_schema_version.unwrap_or(0),
                        found,
                        message: err.message,
                    }
                } else if is_not_leader_pg_error(&err) {
                    RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    }
                } else {
                    RemotePgReply::PgError(WirePgError::from_pg(&err))
                }
            }
        }
    }

    fn handle_begin_and_exec(self: &Arc<Self>, args: BeginExecArgs) -> RemotePgReply {
        let BeginExecArgs {
            txn_id,
            database,
            group,
            role,
            superuser,
            time_zone,
            route_fences,
            stmt,
            isolation,
            read_only,
            read_ts,
            expected_schema_version,
            lease_expiry_hlc,
            caller_escrow_epoch,
            queue_wait_ns,
            until,
        } = args;
        let runtime = match self.resolve_local_leader_runtime(group, !read_only) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        if let Err(stale) = self.check_shard_schema_fence(
            &database,
            group,
            &runtime,
            expected_schema_version,
            lease_expiry_hlc,
        ) {
            return stale;
        }
        if let Some(ts) = read_ts {
            self.observe_ts(ts);
        }
        let mut txn = match LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
            database: &database,
            group,
            runtime: &runtime,
            hub: Some(self),
            budget: &self.budget,
            role: &role,
            superuser,
            time_zone: &time_zone,
            route_fences,
            read_ts,
            until,
        }) {
            Ok(mut txn) => {
                if let Err(stale) = self.check_shard_schema_fence(
                    &database,
                    group,
                    &runtime,
                    expected_schema_version,
                    lease_expiry_hlc,
                ) {
                    return stale;
                }
                if let Err(stale) =
                    Self::check_owner_escrow_fence(group, &runtime, &stmt, caller_escrow_epoch)
                {
                    return stale;
                }
                txn.set_expected_schema_version(expected_schema_version);
                if expected_schema_version.is_some()
                    && let Some(db) = self
                        .databases
                        .upgrade()
                        .and_then(|dbs| dbs.open_database_by_name(&database))
                {
                    txn.set_schema_source(db);
                }
                txn
            }
            Err(err) => return self.barrier_error_to_remote_reply(group, err),
        };
        let begin_work = match txn.begin_explicit(isolation, read_only, until) {
            Ok(w) => w,
            Err(err) => {
                if is_not_leader_pg_error(&err) {
                    return RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    };
                }
                return RemotePgReply::PgError(WirePgError::from_pg(&err));
            }
        };
        if let Err(err) = check_local_read_snapshot_ts_post(&runtime, group, read_ts) {
            let _ = txn.rollback(until);
            return RemotePgReply::PgError(WirePgError::from_pg(&err));
        }
        let (bytes, exec_work) = match txn.exec_stmt(&stmt, until) {
            Ok(pair) => pair,
            Err(err) => {
                let _ = txn.rollback(until);
                if is_escrow_allowance_exhausted_pg_error(&err) {
                    return RemotePgReply::EscrowAllowanceExhausted;
                }
                if is_escrow_stale_epoch_pg_error(&err) {
                    return RemotePgReply::EscrowStaleEpoch {
                        message: err.message,
                    };
                }
                if is_stale_schema_pg_error(&err) {
                    self.record_stale_schema_refusal();
                    let found = self.shard_schema_version(group);
                    return RemotePgReply::StaleSchema {
                        expected: expected_schema_version.unwrap_or(0),
                        found,
                        message: err.message,
                    };
                }
                if is_stale_range_pg_error(&err) {
                    return RemotePgReply::StaleRange {
                        message: err.message,
                    };
                }
                if is_not_leader_pg_error(&err) {
                    return RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    };
                }
                return RemotePgReply::PgError(WirePgError::from_pg(&err));
            }
        };
        if let Some(err) = extract_wire_error(&bytes) {
            if is_stale_schema_pg_error(&err) {
                let _ = txn.rollback(until);
                self.record_stale_schema_refusal();
                let found = self.shard_schema_version(group);
                return RemotePgReply::StaleSchema {
                    expected: expected_schema_version.unwrap_or(0),
                    found,
                    message: err.message,
                };
            }
            if is_stale_range_pg_error(&err) {
                let _ = txn.rollback(until);
                return RemotePgReply::StaleRange {
                    message: err.message,
                };
            }
            if is_not_leader_pg_error(&err) {
                let _ = txn.rollback(until);
                return RemotePgReply::NotLeader {
                    leader: self.current_leader_hint(group),
                };
            }
        }
        let slot = Arc::new(Mutex::new(ActiveRemoteSession {
            txn: Some(txn),
            read_ts,
            expires_at: until,
        }));
        {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            if active.len() >= self.max_sessions && !active.contains_key(&txn_id) {
                drop(active);
                if let Some(txn) = slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .txn
                    .take()
                {
                    let _ = txn.rollback(until);
                }
                return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    SqlState::TOO_MANY_CONNECTIONS,
                    format!(
                        "too many active remote PG transactions on node {} (limit {})",
                        self.node_id.0, self.max_sessions
                    ),
                )));
            }
            active.insert(txn_id, slot);
        }
        RemotePgReply::Wire {
            bytes,
            leader_work_ns: begin_work.saturating_add(exec_work),
            queue_wait_ns,
        }
    }

    fn query_anchor_local(
        &self,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        until: Instant,
    ) -> Result<Option<PgAnchorStatus>, RemotePgReply> {
        let runtime = self.resolve_local_leader_runtime(group, true)?;
        let Some(replica) = runtime.replica.as_ref() else {
            return Ok(None);
        };
        if let Err(refusal) = replica.read_index_pg(until) {
            return Err(self.refusal_to_remote_reply(group, refusal));
        }
        Ok(replica.published_read_point().pg_anchor_status(pg_txn))
    }

    fn prevent_anchor_local(
        &self,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        commit_ts: u64,
        until: Instant,
    ) -> Result<Option<PgAnchorStatus>, RemotePgReply> {
        let runtime = self.resolve_local_leader_runtime(group, true)?;
        let Some(replica) = runtime.replica.as_ref() else {
            return Ok(Some(match outcome {
                PgIntentOutcome::Committed => PgAnchorStatus::Committed { commit_ts },
                PgIntentOutcome::Aborted => PgAnchorStatus::Aborted,
            }));
        };
        let rp = replica
            .read_index_pg(until)
            .map_err(|r| self.refusal_to_remote_reply(group, r))?;
        let prepared = ReplicatedPrepared::pg_intent_control(
            Point {
                index: rp.applied_index,
                term: rp.applied_term,
            },
            PgIntentOp::DecideAnchor {
                txn: pg_txn,
                outcome,
                commit_ts,
            },
        );
        match replica.propose_pg_prepared_sync(prepared, 0, until) {
            Ok(_) => {}
            Err(amphora_api::Refusal::Serialization { ref what, .. })
                if what == PG_INTENT_DECISION_MISMATCH_WHAT =>
            {
                replica
                    .read_index_pg(until)
                    .map_err(|r| self.refusal_to_remote_reply(group, r))?;
            }
            Err(refusal) => return Err(self.refusal_to_remote_reply(group, refusal)),
        }
        Ok(replica.published_read_point().pg_anchor_status(pg_txn))
    }

    fn query_intent_state_local(
        &self,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        prevent_if_absent: bool,
        until: Instant,
    ) -> Result<PgIntentParticipantState, RemotePgReply> {
        let runtime = self.resolve_local_leader_runtime(group, true)?;
        let Some(replica) = runtime.replica.as_ref() else {
            return Ok(PgIntentParticipantState::Absent);
        };
        let rp = replica
            .read_index_pg(until)
            .map_err(|r| self.refusal_to_remote_reply(group, r))?;
        if prevent_if_absent {
            let prepared = ReplicatedPrepared::pg_intent_control(
                Point {
                    index: rp.applied_index,
                    term: rp.applied_term,
                },
                PgIntentOp::Prevent { txn: pg_txn },
            );
            replica
                .propose_pg_prepared_sync(prepared, 0, until)
                .map_err(|r| self.refusal_to_remote_reply(group, r))?;
        }
        Ok(replica
            .published_read_point()
            .pg_intent_participant_state(pg_txn))
    }

    fn resolve_intent_local(
        &self,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        commit_ts: u64,
        finalize_anchor: bool,
        until: Instant,
    ) -> Result<u64, RemotePgReply> {
        let t0 = Instant::now();
        let runtime = self.resolve_local_leader_runtime(group, true)?;
        let Some(replica) = runtime.replica.as_ref() else {
            return Ok(duration_ns(t0.elapsed()));
        };
        let rp = replica
            .read_index_pg(until)
            .map_err(|r| self.refusal_to_remote_reply(group, r))?;
        let op = match outcome {
            PgIntentOutcome::Committed => PgIntentOp::Commit {
                txn: pg_txn,
                commit_ts,
                finalize_anchor,
            },
            PgIntentOutcome::Aborted => PgIntentOp::Abort {
                txn: pg_txn,
                finalize_anchor,
            },
        };
        let prepared = ReplicatedPrepared::pg_intent_control(
            Point {
                index: rp.applied_index,
                term: rp.applied_term,
            },
            op,
        );
        replica
            .propose_pg_prepared_sync(prepared, 0, until)
            .map_err(|r| self.refusal_to_remote_reply(group, r))?;
        Ok(duration_ns(t0.elapsed()))
    }

    fn refusal_to_remote_reply(
        &self,
        group: GroupId,
        refusal: amphora_api::Refusal,
    ) -> RemotePgReply {
        if is_stale_schema_refusal(&refusal) {
            self.record_stale_schema_refusal();
            return RemotePgReply::StaleSchema {
                expected: 0,
                found: self.shard_schema_version(group),
                message: refusal.to_string(),
            };
        }
        if is_stale_range_refusal(&refusal) {
            return RemotePgReply::StaleRange {
                message: refusal.to_string(),
            };
        }
        match refusal {
            amphora_api::Refusal::NotLeader { leader, .. } => RemotePgReply::NotLeader {
                leader: leader
                    .filter(|&id| id != 0)
                    .or_else(|| self.current_leader_hint(group)),
            },
            other => {
                let err = match other {
                    amphora_api::Refusal::Serialization { what, why } => {
                        let mut err = PgError::error(SqlState::new("40001"), why);
                        if what == PG_INTENT_CONFLICT_WHAT {
                            err = err.with_detail(what);
                        }
                        err
                    }
                    amphora_api::Refusal::Timeout => {
                        PgError::error(SqlState::new("57014"), "replicated operation timed out")
                    }
                    amphora_api::Refusal::Fenced(why) => PgError::error(ADMIN_SHUTDOWN, why),
                    amphora_api::Refusal::Unavailable(why) => {
                        PgError::error(crate::postgres::catalog::CANNOT_CONNECT_NOW, why)
                    }
                    other => PgError::error(SqlState::new("40001"), other.to_string()),
                };
                RemotePgReply::PgError(WirePgError::from_pg(&err))
            }
        }
    }

    fn live_remote_voters(&self, group: GroupId) -> Option<Vec<u64>> {
        let dbs = self.databases.upgrade()?;
        if let Some(rt) = dbs.group_runtime(group)
            && let Some(rep) = rt.replica.as_ref()
            && let Some(live) = rep.live_voters()
            && !live.is_empty()
        {
            return Some(live);
        }
        dbs.control()
            .home()
            .replica
            .as_ref()
            .and_then(crate::replication::ReplicaHandle::live_voters)
            .filter(|v| !v.is_empty())
    }

    fn control_election_timeout(&self, group: GroupId) -> Option<Duration> {
        let dbs = self.databases.upgrade()?;
        if let Some(rt) = dbs.group_runtime(group)
            && let Some(rep) = rt.replica.as_ref()
        {
            return Some(rep.election_timeout());
        }
        dbs.control()
            .home()
            .replica
            .as_ref()
            .map(crate::replication::ReplicaHandle::election_timeout)
    }

    fn is_shutting_down(&self) -> bool {
        if self.stopped.load(Ordering::Acquire) {
            return true;
        }
        self.databases
            .upgrade()
            .is_some_and(|dbs| dbs.is_db_ops_stopped())
    }

    /// Waits event-driven for a control RPC reply from `target`, aborting promptly after an
    /// `election_timeout` slice if `target` drops out of Raft's `live_voters`, `group` elects a
    /// new leader, or shutdown begins (`event-driven`, `fail-safely`, `no-picked-constants`).
    fn wait_control_reply(
        &self,
        mut waiter: RemoteRpcWaiter,
        target: NodeId,
        group: GroupId,
        until: Instant,
    ) -> Result<RemotePgReply, PgError> {
        let wake = CondWake::new();
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let check_interval = self.control_election_timeout(group);
        let initial_leader = self.current_leader_hint(group);
        loop {
            match waiter.poll(&mut cx) {
                Poll::Ready(res) => return res,
                Poll::Pending => {}
            }
            if self.is_shutting_down() {
                return Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote PG execution hub is shutting down",
                ));
            }
            let now = Instant::now();
            if now >= until {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "remote PG RPC timed out waiting for peer reply",
                ));
            }
            let slice_until = match check_interval {
                Some(d) => now.checked_add(d).map_or(until, |t| t.min(until)),
                None => until,
            };
            if wake.wait_until(slice_until) {
                continue;
            }
            if self.is_shutting_down() {
                return Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote PG execution hub is shutting down",
                ));
            }
            if let Some(live) = self.live_remote_voters(group)
                && !live.contains(&target.0)
            {
                return Err(PgError::error(
                    SqlState::new("08006"),
                    format!("remote PG peer {} no longer in live voters", target.0),
                ));
            }
            if let Some(dbs) = self.databases.upgrade()
                && let Some(rt) = dbs.group_runtime(group)
                && let Some(rep) = rt.replica.as_ref()
                && let Ok(st) = rep.status()
                && st.fenced.is_none()
                && st.leader != 0
                && st.leader != target.0
                && Some(st.leader) != initial_leader
            {
                return Ok(RemotePgReply::NotLeader {
                    leader: Some(st.leader),
                });
            }
        }
    }

    /// Refreshes remote candidate peers for `group` after a leader-move wait, ordering the live
    /// local leader hint first, then live remote voters, falling back to `fallback` if none are
    /// reported live.
    pub(crate) fn refreshed_remote_candidates(
        &self,
        group: GroupId,
        fallback: &[NodeId],
    ) -> Vec<NodeId> {
        let live_voters = self.live_remote_voters(group);
        let peer_is_live = |peer: u64| live_voters.as_ref().is_none_or(|live| live.contains(&peer));
        let mut out = Vec::new();
        if let Some(hint) = self.current_leader_hint(group)
            && hint != self.node_id.0
            && peer_is_live(hint)
        {
            out.push(NodeId(hint));
        }
        for peer in self.peer_ids() {
            if peer != self.node_id && peer_is_live(peer.0) && !out.contains(&peer) {
                out.push(peer);
            }
        }
        if out.is_empty() {
            for &peer in fallback {
                if peer != self.node_id && peer.0 != 0 && !out.contains(&peer) {
                    out.push(peer);
                }
            }
        }
        out
    }

    fn observe_group_leader(&self, group: GroupId) -> ObservedLeader {
        let Some(dbs) = self.databases.upgrade() else {
            return ObservedLeader::Unknown;
        };
        let Some(rt) = dbs.group_runtime(group) else {
            return ObservedLeader::Unopened;
        };
        let Some(rep) = rt.replica.as_ref() else {
            return ObservedLeader::Unknown;
        };
        match rep.status() {
            Ok(st) if st.fenced.is_none() => ObservedLeader::Known {
                term: st.term,
                leader: st.leader,
            },
            _ => ObservedLeader::Unknown,
        }
    }

    fn send_control_to_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        kind: RemoteReqKind,
        until: Instant,
    ) -> Result<RemotePgReply, PgError> {
        if self.is_shutting_down() {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "remote PG execution hub is shutting down",
            ));
        }
        let mut candidates = self.refreshed_remote_candidates(group, &[]);
        // A pass asks as many peers as there are candidates. Once every ask in a pass is refused
        // (a leader moving after a restart answers `NotLeader` at once), the next pass waits for
        // the group's next leader when this node holds a member to watch the election on, and
        // ends the call when it does not.
        let mut pass_len = candidates.len().max(1);
        let mut asked_this_pass = 0usize;
        let mut next_idx = 0usize;
        let mut preferred: Option<NodeId> = None;
        let mut last_err: Option<PgError> = None;
        let mut pass_observed = self.observe_group_leader(group);
        loop {
            if self.is_shutting_down() {
                return Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote PG execution hub is shutting down",
                ));
            }
            if Instant::now() >= until {
                break;
            }
            match self.try_control_local(database, group, &kind, until) {
                RemotePgReply::NotLeader { leader } => {
                    if let Some(id) = leader
                        && id != 0
                        && id != self.node_id.0
                        && preferred.is_none()
                        && asked_this_pass == 0
                        && candidates.contains(&NodeId(id))
                    {
                        preferred = Some(NodeId(id));
                    }
                }
                reply => return Ok(reply),
            }
            if asked_this_pass >= pass_len {
                if !self.wait_next_group_leader_after(group, pass_observed, until) {
                    break;
                }
                candidates = self.refreshed_remote_candidates(group, &candidates);
                pass_len = candidates.len().max(1);
                asked_this_pass = 0;
                next_idx = 0;
                preferred = None;
                pass_observed = self.observe_group_leader(group);
                continue;
            }
            let target = if let Some(p) = preferred.take()
                && candidates.contains(&p)
            {
                if candidates.get(next_idx) == Some(&p) {
                    next_idx = next_idx.saturating_add(1);
                    if next_idx >= candidates.len() {
                        next_idx = 0;
                    }
                }
                p
            } else if let Some(&p) = candidates.get(next_idx) {
                next_idx = next_idx.saturating_add(1);
                if next_idx >= candidates.len() {
                    next_idx = 0;
                }
                p
            } else {
                asked_this_pass = pass_len;
                continue;
            };
            asked_this_pass = asked_this_pass.saturating_add(1);
            let request = RemotePgRequest {
                txn_id: self.next_txn_id(),
                req_id: 1,
                database: database.to_owned(),
                group,
                role: String::new(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind: kind.clone(),
            };
            match self.send_request(target, request) {
                Ok(waiter) => match self.wait_control_reply(waiter, target, group, until) {
                    Ok(RemotePgReply::NotLeader { leader }) => {
                        if let Some(id) = leader
                            && id != 0
                        {
                            if id == self.node_id.0 {
                                match self.try_control_local(database, group, &kind, until) {
                                    RemotePgReply::NotLeader { leader: local_hint } => {
                                        if let Some(next_id) = local_hint
                                            && next_id != 0
                                            && next_id != self.node_id.0
                                            && next_id != target.0
                                            && candidates.contains(&NodeId(next_id))
                                        {
                                            preferred = Some(NodeId(next_id));
                                        }
                                    }
                                    reply => return Ok(reply),
                                }
                            } else if id != target.0 && candidates.contains(&NodeId(id)) {
                                preferred = Some(NodeId(id));
                            }
                        }
                    }
                    Ok(reply) => return Ok(reply),
                    Err(err) => {
                        last_err = Some(err);
                    }
                },
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            PgError::error(
                SqlState::new("25006"),
                format!("range group {} has no reachable leader", group.0),
            )
        }))
    }

    /// Waits for `group`'s next leader once every candidate refused a request: until this node's
    /// member of `group` names a leader in a later term (any leader when it knows none), bounded
    /// by one election timeout and `until` (`event-driven`; the caller's next pass observes the
    /// outcome). When `group` exists in `PgCatalog` but this node has not finished opening its
    /// local runtime yet (e.g. right after full cluster restart), waits up to one control-group
    /// election timeout for `GroupHost` to register it before retrying. Returns `false` when
    /// there is no election to wait for (`group` is unknown to `PgCatalog`, host is shutting
    /// down, deadline expired, or the local member ended/fenced).
    pub(crate) fn wait_next_group_leader(&self, group: GroupId, until: Instant) -> bool {
        self.wait_next_group_leader_after(group, ObservedLeader::Unknown, until)
    }

    fn wait_next_group_leader_after(
        &self,
        group: GroupId,
        observed: ObservedLeader,
        until: Instant,
    ) -> bool {
        if self.is_shutting_down() || Instant::now() >= until {
            return false;
        }
        let Some(dbs) = self.databases.upgrade() else {
            return false;
        };
        if let Some(rt) = dbs.group_runtime(group) {
            let Some(rep) = rt.replica.as_ref() else {
                return false;
            };
            let Ok(st) = rep.status() else {
                return false;
            };
            if st.fenced.is_some() {
                return false;
            }
            if observed.leader_changed(st.term, st.leader) {
                return true;
            }
            let step_cap = Instant::now()
                .checked_add(rep.election_timeout())
                .map_or(until, |t| t.min(until));
            let past = if st.leader == 0 { 0 } else { st.term };
            return match rep.wait_leader(past, step_cap) {
                Ok(_) | Err(amphora_api::Refusal::Timeout) => !self.is_shutting_down(),
                Err(_) => false,
            };
        }
        let cat = dbs.catalog();
        let known_group = cat.databases.values().any(|d| {
            d.home == group
                || d.ranges.all_groups().contains(&group)
                || d.local_holders.contains(&group)
        });
        if !known_group {
            return false;
        }
        let Some(ctrl_rep) = dbs.control().home().replica.as_ref() else {
            return false;
        };
        // Only wait for `dbs.group_runtime(group)` to register locally when this node is actually
        // a voter or learner member of the cluster; on a non-member coordinator node a local
        // replica runtime for `group` can never appear (`B11`, `event-driven`).
        let is_local_member = ctrl_rep.status().is_ok_and(|st| {
            st.voters.contains(&self.node_id.0) || st.learners.contains(&self.node_id.0)
        });
        if !is_local_member {
            return false;
        }
        let step_cap = Instant::now()
            .checked_add(ctrl_rep.election_timeout())
            .map_or(until, |t| t.min(until));
        match dbs.wait_catalog_until(step_cap, |_| dbs.group_runtime(group).map(|_| Ok(()))) {
            Ok(()) => !self.is_shutting_down(),
            Err(err) => err.code != ADMIN_SHUTDOWN && !self.is_shutting_down(),
        }
    }

    fn try_control_local(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        kind: &RemoteReqKind,
        until: Instant,
    ) -> RemotePgReply {
        match kind {
            RemoteReqKind::QueryAnchor { pg_txn } => {
                self.query_anchor_local(group, *pg_txn, until).map_or_else(
                    |reply| reply,
                    |status| RemotePgReply::AnchorStatus { status },
                )
            }
            RemoteReqKind::PreventAnchor {
                pg_txn,
                outcome,
                commit_ts,
            } => self
                .prevent_anchor_local(group, *pg_txn, *outcome, *commit_ts, until)
                .map_or_else(
                    |reply| reply,
                    |status| RemotePgReply::AnchorStatus { status },
                ),
            RemoteReqKind::QueryIntentState {
                pg_txn,
                prevent_if_absent,
            } => self
                .query_intent_state_local(group, *pg_txn, *prevent_if_absent, until)
                .map_or_else(|reply| reply, |state| RemotePgReply::IntentState { state }),
            RemoteReqKind::ResolveIntent {
                pg_txn,
                outcome,
                commit_ts,
                finalize_anchor,
            } => self
                .resolve_intent_local(
                    group,
                    *pg_txn,
                    *outcome,
                    *commit_ts,
                    *finalize_anchor,
                    until,
                )
                .map_or_else(
                    |reply| reply,
                    |leader_work_ns| RemotePgReply::Ok {
                        leader_work_ns,
                        queue_wait_ns: 0,
                    },
                ),
            RemoteReqKind::ApplySchemaPhase {
                schema_version,
                lease_horizon_hlc,
                prior_lease_horizon_hlc,
                ddl_sql,
            } => self
                .apply_schema_phase_local(
                    group,
                    ApplySchemaPhaseArgs {
                        schema_version: *schema_version,
                        lease_horizon_hlc: *lease_horizon_hlc,
                        prior_lease_horizon_hlc: *prior_lease_horizon_hlc,
                        ddl_sql: ddl_sql.clone(),
                    },
                    until,
                )
                .map_or_else(
                    |reply| reply,
                    |leader_work_ns| RemotePgReply::Ok {
                        leader_work_ns,
                        queue_wait_ns: 0,
                    },
                ),
            RemoteReqKind::BackfillBatch {
                expected_schema_version,
                table_name,
                pk_column,
                after_pk,
                max_rows,
                action,
            } => self.handle_backfill_batch_local(
                database,
                group,
                BackfillBatchArgs {
                    expected_schema_version: *expected_schema_version,
                    table_name: table_name.clone(),
                    pk_column: pk_column.clone(),
                    after_pk: *after_pk,
                    max_rows: *max_rows,
                    action: action.clone(),
                },
                until,
            ),
            RemoteReqKind::UniqueKeyControl { op } => {
                self.handle_unique_key_control_local(group, op, until)
            }
            RemoteReqKind::AllocateSequenceBlock {
                seq_name,
                requested_count,
            } => {
                self.handle_allocate_sequence_block_local(group, seq_name, *requested_count, until)
            }
            RemoteReqKind::SequenceControl { op } => {
                self.handle_sequence_control_local(database, group, op, until)
            }
            RemoteReqKind::ExecHomeDdl { sql } => self.handle_exec_home_ddl_local(group, sql),
            RemoteReqKind::ReshardInspectTable {
                table_name,
                span,
                key_map_hint,
            } => self.handle_reshard_inspect_local(
                group,
                table_name,
                *span,
                key_map_hint.as_ref(),
                until,
            ),
            RemoteReqKind::ReshardPrepareTarget(args) => {
                self.handle_reshard_prepare_target_local(group, args, until)
            }
            RemoteReqKind::ReshardExportChunk(args) => {
                self.handle_reshard_export_chunk_local(group, args, until)
            }
            RemoteReqKind::ReshardImportChunk(args) => {
                self.handle_reshard_import_chunk_local(group, args, until)
            }
            RemoteReqKind::ReshardFenceControl { op } => {
                self.handle_reshard_fence_control_local(group, op, until)
            }
            RemoteReqKind::ReshardSweepChunk(args) => {
                self.handle_reshard_sweep_chunk_local(group, args, until)
            }
            RemoteReqKind::ReshardListLocalTables => {
                self.handle_reshard_list_local_tables_local(group, until)
            }
            RemoteReqKind::ReshardListUniqueKeys { table_prefix } => {
                self.handle_reshard_list_unique_keys_local(group, table_prefix, until)
            }
            RemoteReqKind::EscrowInspectRow(args) => {
                self.handle_escrow_inspect_row_local(database, group, args, until)
            }
            RemoteReqKind::EscrowInstallPart(args) => {
                self.handle_escrow_install_part_local(group, args, until)
            }
            RemoteReqKind::EscrowFenceAndReadDelta(args) => {
                self.handle_escrow_fence_and_read_delta_local(database, group, args, until)
            }
            RemoteReqKind::EscrowReadPart(args) => {
                self.handle_escrow_read_part_local(database, group, args, until)
            }
            RemoteReqKind::EscrowFoldOnOwner(args) => {
                self.handle_escrow_fold_on_owner_local(group, args, until)
            }
            RemoteReqKind::EscrowDeletePart(args) => {
                self.handle_escrow_delete_part_local(group, args, until)
            }
            RemoteReqKind::SchemaFenced {
                expected_schema_version,
                lease_expiry_hlc,
                inner,
            } => match inner.as_ref() {
                RemoteReqKind::ReadQueryAt { stmt, read_ts } => {
                    self.handle_read_query(ReadQueryArgs {
                        database: database.to_owned(),
                        group,
                        role: String::new(),
                        superuser: true,
                        time_zone: "UTC".to_owned(),
                        route_fences: Vec::new(),
                        stmt: stmt.clone(),
                        read_ts: *read_ts,
                        expected_schema_version: Some(*expected_schema_version),
                        lease_expiry_hlc: *lease_expiry_hlc,
                        caller_escrow_epoch: 0,
                        queue_wait_ns: 0,
                        until,
                    })
                }
                _ => RemotePgReply::NotLeader { leader: None },
            },
            _ => RemotePgReply::NotLeader { leader: None },
        }
    }

    fn apply_schema_phase_local(
        &self,
        group: GroupId,
        args: ApplySchemaPhaseArgs,
        until: Instant,
    ) -> Result<u64, RemotePgReply> {
        let t0 = Instant::now();
        let runtime = self.resolve_local_leader_runtime(group, true)?;
        let fence_op = RangeFenceOp::SetSchemaFence {
            schema_version: args.schema_version,
            lease_horizon_hlc: args.lease_horizon_hlc,
            prior_lease_horizon_hlc: args.prior_lease_horizon_hlc,
        };
        if let Some(replica) = runtime.replica.as_ref() {
            if let Err(refusal) = replica.read_index_pg(until) {
                return Err(self.refusal_to_remote_reply(group, refusal));
            }
            if replica.published_read_point().schema_version() >= args.schema_version {
                return Ok(duration_ns(t0.elapsed()));
            }
        }
        match args.ddl_sql {
            None => {
                if let Some(replica) = runtime.replica.as_ref() {
                    crate::postgres::host::install_schema_fence_sync(
                        replica,
                        args.schema_version,
                        args.lease_horizon_hlc,
                        args.prior_lease_horizon_hlc,
                        until,
                    )
                    .map_err(|r| self.refusal_to_remote_reply(group, r))?;
                }
            }
            Some(ref engine_sql) => {
                let mut exec = runtime
                    .db
                    .session(
                        SessionRole {
                            name: "postgres",
                            superuser: true,
                        },
                        "UTC",
                        0,
                    )
                    .map_err(|e| RemotePgReply::PgError(WirePgError::from_pg(&e)))?
                    .charged_to(Arc::clone(&self.budget));
                if let Some(commits) = runtime.commits.clone() {
                    exec = exec.with_committer(commits);
                }
                if let Some(coalescer) = runtime.coalescer.clone() {
                    exec = exec.with_coalescer(coalescer);
                }
                exec.exec_replicated_ddl_with_schema_fence(
                    engine_sql,
                    fence_op,
                    args.schema_version,
                    until,
                )
                .map_err(|err| {
                    if is_not_leader_pg_error(&err) {
                        RemotePgReply::NotLeader {
                            leader: self.current_leader_hint(group),
                        }
                    } else {
                        RemotePgReply::PgError(WirePgError::from_pg(&err))
                    }
                })?;
            }
        }
        self.schema_phases_applied_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(duration_ns(t0.elapsed()))
    }

    fn handle_backfill_batch_local(
        &self,
        database: &str,
        group: GroupId,
        args: BackfillBatchArgs,
        until: Instant,
    ) -> RemotePgReply {
        let t0 = Instant::now();
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        if let Err(stale) = self.check_shard_schema_fence(
            database,
            group,
            &runtime,
            Some(args.expected_schema_version),
            None,
        ) {
            return stale;
        }
        let max_rows = args.max_rows.max(1);
        if let BackfillBatchAction::VerifyIndexRange {
            columns,
            unique,
            pk_columns,
            ..
        } = &args.action
        {
            let mut exec = match runtime
                .db
                .session(
                    SessionRole {
                        name: "postgres",
                        superuser: true,
                    },
                    "UTC",
                    0,
                )
                .map(|e| e.charged_to(Arc::clone(&self.budget)))
            {
                Ok(mut e) => {
                    if let Some(commits) = runtime.commits.clone() {
                        e = e.with_committer(commits);
                    }
                    if let Some(coalescer) = runtime.coalescer.clone() {
                        e = e.with_coalescer(coalescer);
                    }
                    e
                }
                Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
            };
            let res = match exec.scan_index_backfill_batch(IndexBackfillScanArgs {
                group,
                table_name: &args.table_name,
                pk_columns,
                index_columns: columns,
                unique: *unique,
                after_rowid: args.after_pk,
                max_rows,
                expected_schema_version: args.expected_schema_version,
                until,
            }) {
                Ok(r) => r,
                Err(err) => {
                    if is_stale_schema_pg_error(&err) {
                        return RemotePgReply::StaleSchema {
                            expected: args.expected_schema_version,
                            found: self.shard_schema_version(group),
                            message: err.message,
                        };
                    }
                    if is_not_leader_pg_error(&err) {
                        return RemotePgReply::NotLeader {
                            leader: self.current_leader_hint(group),
                        };
                    }
                    return RemotePgReply::PgError(WirePgError::from_pg(&err));
                }
            };
            self.backfill_rows_scanned_total
                .fetch_add(res.rows_scanned, Ordering::Relaxed);
            return RemotePgReply::BackfillBatchResult {
                last_pk: res.last_rowid,
                rows_scanned: res.rows_scanned,
                rows_updated: 0,
                exhausted: res.exhausted,
                elapsed_ns: duration_ns(t0.elapsed()).max(1),
                waiting_ops: u64::try_from(self.active_remote_txns()).unwrap_or(0),
                unique_rows: res.unique_rows,
            };
        }
        let probe_limit = max_rows.saturating_add(1);
        let q_tbl = quote_pg_ident(&args.table_name);
        let q_pk = quote_pg_ident(&args.pk_column);
        let where_clause = match args.after_pk {
            Some(prev) => format!(" WHERE {q_pk} > {prev}"),
            None => String::new(),
        };
        let scan_sql = match &args.action {
            BackfillBatchAction::FillColumnDefault { column_name, .. } => {
                let q_col = quote_pg_ident(column_name);
                format!(
                    "SELECT {q_pk}, {q_col} FROM {q_tbl}{where_clause} ORDER BY {q_pk} ASC LIMIT {probe_limit}"
                )
            }
            BackfillBatchAction::VerifyIndexRange { .. } => {
                format!(
                    "SELECT {q_pk} FROM {q_tbl}{where_clause} ORDER BY {q_pk} ASC LIMIT {probe_limit}"
                )
            }
        };
        let mut txn = match LocalGroupTxn::open(
            group,
            &runtime,
            &self.budget,
            "postgres",
            true,
            "UTC",
            Vec::new(),
        ) {
            Ok(mut txn) => {
                txn.set_expected_schema_version(Some(args.expected_schema_version));
                txn
            }
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        let wire_bytes = match txn.exec_stmt(&RemoteStmt::Simple { sql: scan_sql }, until) {
            Ok((bytes, _)) => bytes,
            Err(err) => {
                if is_stale_schema_pg_error(&err) {
                    return RemotePgReply::StaleSchema {
                        expected: args.expected_schema_version,
                        found: self.shard_schema_version(group),
                        message: err.message,
                    };
                }
                if is_not_leader_pg_error(&err) {
                    return RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    };
                }
                return RemotePgReply::PgError(WirePgError::from_pg(&err));
            }
        };
        let decoded = match decode_wire_select_result(&wire_bytes) {
            Ok(d) => d,
            Err(err) => {
                if is_stale_schema_pg_error(&err) {
                    return RemotePgReply::StaleSchema {
                        expected: args.expected_schema_version,
                        found: self.shard_schema_version(group),
                        message: err.message,
                    };
                }
                if is_not_leader_pg_error(&err) {
                    return RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    };
                }
                return RemotePgReply::PgError(WirePgError::from_pg(&err));
            }
        };
        let exhausted = decoded.rows.len() <= max_rows;
        let batch_len = decoded.rows.len().min(max_rows);
        let batch = decoded.rows.get(..batch_len).unwrap_or_default();
        let mut last_pk = args.after_pk;
        let mut null_pks: Vec<i64> = Vec::new();
        for row in batch {
            if let Some(Some(pk_str)) = row.first()
                && let Ok(pk_val) = pk_str.parse::<i64>()
            {
                last_pk = Some(pk_val);
                if matches!(
                    &args.action,
                    BackfillBatchAction::FillColumnDefault {
                        default_sql: Some(_),
                        ..
                    }
                ) && row.get(1).is_none_or(Option::is_none)
                {
                    null_pks.push(pk_val);
                }
            }
        }
        let mut rows_updated: u64 = 0;
        if let BackfillBatchAction::FillColumnDefault {
            column_name,
            default_sql: Some(def_sql),
        } = &args.action
            && !null_pks.is_empty()
        {
            let q_col = quote_pg_ident(column_name);
            let pk_list: Vec<String> = null_pks.iter().map(i64::to_string).collect();
            let upd_sql = format!(
                "UPDATE {q_tbl} SET {q_col} = {def_sql} WHERE {q_pk} IN ({}) AND {q_col} IS NULL",
                pk_list.join(", ")
            );
            let mut upd_txn = match LocalGroupTxn::open(
                group,
                &runtime,
                &self.budget,
                "postgres",
                true,
                "UTC",
                Vec::new(),
            ) {
                Ok(mut t) => {
                    t.set_expected_schema_version(Some(args.expected_schema_version));
                    t
                }
                Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
            };
            match upd_txn.exec_stmt(&RemoteStmt::Simple { sql: upd_sql }, until) {
                Ok((bytes, _)) => {
                    if let Some(err) = extract_wire_error(&bytes) {
                        if is_stale_schema_pg_error(&err) {
                            return RemotePgReply::StaleSchema {
                                expected: args.expected_schema_version,
                                found: self.shard_schema_version(group),
                                message: err.message,
                            };
                        }
                        if is_not_leader_pg_error(&err) {
                            return RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(group),
                            };
                        }
                        return RemotePgReply::PgError(WirePgError::from_pg(&err));
                    }
                    rows_updated = u64::try_from(null_pks.len()).unwrap_or(u64::MAX);
                }
                Err(err) => {
                    if is_stale_schema_pg_error(&err) {
                        return RemotePgReply::StaleSchema {
                            expected: args.expected_schema_version,
                            found: self.shard_schema_version(group),
                            message: err.message,
                        };
                    }
                    if is_not_leader_pg_error(&err) {
                        return RemotePgReply::NotLeader {
                            leader: self.current_leader_hint(group),
                        };
                    }
                    return RemotePgReply::PgError(WirePgError::from_pg(&err));
                }
            }
        }
        let rows_scanned = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        self.backfill_rows_scanned_total
            .fetch_add(rows_scanned, Ordering::Relaxed);
        self.backfill_rows_updated_total
            .fetch_add(rows_updated, Ordering::Relaxed);
        RemotePgReply::BackfillBatchResult {
            last_pk,
            rows_scanned,
            rows_updated,
            exhausted,
            elapsed_ns: duration_ns(t0.elapsed()).max(1),
            waiting_ops: u64::try_from(self.active_remote_txns()).unwrap_or(0),
            unique_rows: Vec::new(),
        }
    }

    fn handle_unique_key_control_local(
        &self,
        group: GroupId,
        op: &UniqueKeyOp,
        until: Instant,
    ) -> RemotePgReply {
        let t0 = Instant::now();
        let write = !matches!(op, UniqueKeyOp::Probe { .. });
        let runtime = match self.resolve_local_leader_runtime(group, write) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match runtime
            .db
            .session(
                SessionRole {
                    name: "postgres",
                    superuser: true,
                },
                "UTC",
                0,
            )
            .map(|e| e.charged_to(Arc::clone(&self.budget)))
        {
            Ok(mut e) => {
                if let Some(commits) = runtime.commits.clone() {
                    e = e.with_committer(commits);
                }
                if let Some(coalescer) = runtime.coalescer.clone() {
                    e = e.with_coalescer(coalescer);
                }
                e
            }
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match exec.exec_unique_ops_autocommit(std::slice::from_ref(op), until) {
            Ok(exists) => {
                if matches!(op, UniqueKeyOp::Probe { .. }) {
                    RemotePgReply::UniqueProbeResult { exists }
                } else {
                    RemotePgReply::Ok {
                        leader_work_ns: duration_ns(t0.elapsed()),
                        queue_wait_ns: 0,
                    }
                }
            }
            Err(err) => {
                if is_not_leader_pg_error(&err) {
                    RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    }
                } else {
                    RemotePgReply::PgError(WirePgError::from_pg(&err))
                }
            }
        }
    }

    fn handle_exec_home_ddl_local(&self, group: GroupId, sql: &str) -> RemotePgReply {
        let t0 = Instant::now();
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match runtime
            .db
            .session(
                SessionRole {
                    name: "postgres",
                    superuser: true,
                },
                "UTC",
                0,
            )
            .map(|e| e.charged_to(Arc::clone(&self.budget)))
        {
            Ok(mut e) => {
                if let Some(commits) = runtime.commits.clone() {
                    e = e.with_committer(commits);
                }
                if let Some(coalescer) = runtime.coalescer.clone() {
                    e = e.with_coalescer(coalescer);
                }
                e
            }
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match exec.exec_home_engine_ddl_autocommit(sql) {
            Ok(()) => RemotePgReply::Ok {
                leader_work_ns: duration_ns(t0.elapsed()),
                queue_wait_ns: 0,
            },
            Err(err) => {
                if is_not_leader_pg_error(&err) {
                    RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    }
                } else {
                    RemotePgReply::PgError(WirePgError::from_pg(&err))
                }
            }
        }
    }

    fn handle_allocate_sequence_block_local(
        &self,
        group: GroupId,
        seq_name: &str,
        requested_count: u64,
        until: Instant,
    ) -> RemotePgReply {
        let _guard = self
            .seq_alloc_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match runtime
            .db
            .session(
                SessionRole {
                    name: "postgres",
                    superuser: true,
                },
                "UTC",
                0,
            )
            .map(|e| e.charged_to(Arc::clone(&self.budget)))
        {
            Ok(mut e) => {
                if let Some(commits) = runtime.commits.clone() {
                    e = e.with_committer(commits);
                }
                e
            }
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match exec.exec_allocate_sequence_block_autocommit(seq_name, requested_count, until) {
            Ok((first, end, increment, epoch)) => RemotePgReply::SequenceBlock {
                first,
                end,
                increment,
                epoch,
            },
            Err(err) => {
                if is_not_leader_pg_error(&err) {
                    RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    }
                } else {
                    RemotePgReply::PgError(WirePgError::from_pg(&err))
                }
            }
        }
    }

    fn handle_sequence_control_local(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        op: &SequenceControlOp,
        until: Instant,
    ) -> RemotePgReply {
        let _guard = self
            .seq_alloc_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let write = !matches!(op, SequenceControlOp::FetchTableDefaults { .. });
        let runtime = match self.resolve_local_leader_runtime(group, write) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match runtime
            .db
            .session(
                SessionRole {
                    name: "postgres",
                    superuser: true,
                },
                "UTC",
                0,
            )
            .map(|e| e.charged_to(Arc::clone(&self.budget)))
        {
            Ok(mut e) => {
                if let Some(commits) = runtime.commits.clone() {
                    e = e.with_committer(commits);
                }
                e
            }
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match exec.exec_sequence_control_autocommit(op, until) {
            Ok(SequenceControlOutcome::Done {
                value,
                epoch,
                invalidate_seq,
                notice,
                tag,
            }) => {
                if let Some(ref seq_to_inv) = invalidate_seq
                    && let Err(err) = self.broadcast_invalidate_sequence_cache(
                        database,
                        group,
                        Some(seq_to_inv.as_str()),
                        epoch,
                        until,
                    )
                {
                    return RemotePgReply::PgError(WirePgError::from_pg(&err));
                }
                RemotePgReply::SequenceControlResult {
                    value,
                    epoch,
                    notice,
                    tag,
                }
            }
            Ok(SequenceControlOutcome::TableDefaults(defaults)) => {
                RemotePgReply::TableDefaults { defaults }
            }
            Err(err) => {
                if is_not_leader_pg_error(&err) {
                    RemotePgReply::NotLeader {
                        leader: self.current_leader_hint(group),
                    }
                } else {
                    RemotePgReply::PgError(WirePgError::from_pg(&err))
                }
            }
        }
    }

    /// Broadcasts sequence block cache invalidation to all live peers (plus this node) so
    /// `setval`, `ALTER SEQUENCE ... RESTART`, and `DROP SEQUENCE` take effect cluster-wide
    /// before returning to the client (`W49-5b`, `no-hidden-flow-control`).
    ///
    /// Returns an error if any peer fails to acknowledge dropping its cached sequence block.
    pub fn broadcast_invalidate_sequence_cache(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        seq_name: Option<&str>,
        epoch: u64,
        until: Instant,
    ) -> Result<(), PgError> {
        if let Some(dbs) = self.databases.upgrade() {
            dbs.invalidate_sequence_cache(database, seq_name, epoch);
        }
        let peers = self.peer_ids();
        let mut waiters = Vec::with_capacity(peers.len());
        let mut first_err: Option<PgError> = None;
        for peer in peers {
            if peer == self.node_id {
                continue;
            }
            let req = RemotePgRequest {
                txn_id: self.next_txn_id(),
                req_id: 1,
                database: database.to_owned(),
                group,
                role: String::new(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind: RemoteReqKind::InvalidateSequenceCache {
                    seq_name: seq_name.map(str::to_owned),
                    epoch,
                },
            };
            match self.send_request(peer, req) {
                Ok(w) => waiters.push((peer, w)),
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        for (peer, waiter) in waiters {
            match waiter.wait_until(until) {
                Ok(RemotePgReply::Ok { .. }) => {}
                Ok(RemotePgReply::PgError(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err.into_pg());
                    }
                }
                Ok(other) => {
                    if first_err.is_none() {
                        first_err = Some(PgError::error(
                            SqlState::INTERNAL_ERROR,
                            format!(
                                "unexpected InvalidateSequenceCache reply from node {}: {other:?}",
                                peer.0
                            ),
                        ));
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    /// Executes an autocommit [`UniqueKeyOp`] on `group`'s Raft leader (local fast path or peer RPC).
    pub fn unique_key_control_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        op: UniqueKeyOp,
        until: Instant,
    ) -> Result<bool, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::UniqueKeyControl { op },
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(false),
            RemotePgReply::UniqueProbeResult { exists } => Ok(exists),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected UniqueKeyControl reply: {other:?}"),
            )),
        }
    }

    /// Runs a linearizable `ReadQueryAt(read_ts = None)` on `group` at `expected_schema_version`
    /// to verify a backfill source row still exists with the exact scanned column values
    /// (`W49-5c` B11).
    pub fn query_rows_linearizable_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        expected_schema_version: u64,
        select_sql: String,
        until: Instant,
    ) -> Result<Vec<Vec<Option<String>>>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::SchemaFenced {
                expected_schema_version,
                lease_expiry_hlc: None,
                inner: Box::new(RemoteReqKind::ReadQueryAt {
                    stmt: RemoteStmt::Simple { sql: select_sql },
                    read_ts: None,
                }),
            },
            until,
        )? {
            RemotePgReply::Wire { bytes, .. } => {
                if let Some(err) = extract_wire_error(&bytes) {
                    return Err(err);
                }
                let dec = decode_wire_select_result(&bytes)?;
                Ok(dec.rows)
            }
            RemotePgReply::StaleSchema { message, .. } => Err(stale_schema_pg_error(message)),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected linearizable backfill verify reply: {other:?}"),
            )),
        }
    }

    /// Allocates a durable monotonic sequence block from the database's `home` group leader.
    pub fn allocate_sequence_block_on_home(
        self: &Arc<Self>,
        database: &str,
        home: GroupId,
        seq_name: &str,
        requested_count: u64,
        until: Instant,
    ) -> Result<(i64, i64, i64, u64), PgError> {
        match self.send_control_to_group(
            database,
            home,
            RemoteReqKind::AllocateSequenceBlock {
                seq_name: seq_name.to_owned(),
                requested_count,
            },
            until,
        )? {
            RemotePgReply::SequenceBlock {
                first,
                end,
                increment,
                epoch,
            } => Ok((first, end, increment, epoch)),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected AllocateSequenceBlock reply: {other:?}"),
            )),
        }
    }

    /// Executes an engine-level DDL statement on `home`'s Raft leader (local or peer-forwarded).
    pub fn exec_home_ddl_on_group(
        self: &Arc<Self>,
        database: &str,
        home: GroupId,
        sql: String,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            home,
            RemoteReqKind::ExecHomeDdl { sql },
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ExecHomeDdl reply: {other:?}"),
            )),
        }
    }

    fn open_internal_executor(&self, runtime: &PgRuntime) -> Result<Executor, PgError> {
        let mut exec = runtime
            .db
            .session(
                SessionRole {
                    name: "postgres",
                    superuser: true,
                },
                "UTC",
                0,
            )?
            .charged_to(Arc::clone(&self.budget));
        if let Some(commits) = runtime.commits.clone() {
            exec = exec.with_committer(commits);
        }
        Ok(exec)
    }

    fn map_internal_err(&self, group: GroupId, err: PgError) -> RemotePgReply {
        if is_not_leader_pg_error(&err) {
            RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            }
        } else if is_stale_range_pg_error(&err) {
            RemotePgReply::StaleRange {
                message: err.message,
            }
        } else {
            RemotePgReply::PgError(WirePgError::from_pg(&err))
        }
    }

    fn handle_reshard_inspect_local(
        self: &Arc<Self>,
        group: GroupId,
        table_name: &str,
        span: Span,
        key_map_hint: Option<&KeyMap>,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        match exec.reshard_inspect_table(table_name, span, key_map_hint, until) {
            Ok(info) => RemotePgReply::ReshardTableInfo(Box::new(info)),
            Err(err) => self.map_internal_err(group, err),
        }
    }

    fn handle_reshard_prepare_target_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &ReshardPrepareTargetArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        let t0 = Instant::now();
        match exec.reshard_prepare_target(args, until) {
            Ok(()) => RemotePgReply::Ok {
                leader_work_ns: duration_ns(t0.elapsed()),
                queue_wait_ns: 0,
            },
            Err(err) => self.map_internal_err(group, err),
        }
    }

    fn handle_reshard_export_chunk_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &ReshardExportChunkArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        match exec.reshard_export_chunk(args, until) {
            Ok(chunk) => RemotePgReply::ReshardExportedChunk {
                rows: chunk.rows,
                last_scanned_rowid: chunk.last_scanned_rowid,
                exhausted: chunk.exhausted,
                applied_index: chunk.applied_index,
            },
            Err(err) => self.map_internal_err(group, err),
        }
    }

    fn handle_reshard_import_chunk_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &ReshardImportChunkArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        let t0 = Instant::now();
        match exec.reshard_import_chunk(args, until) {
            Ok(()) => RemotePgReply::Ok {
                leader_work_ns: duration_ns(t0.elapsed()),
                queue_wait_ns: 0,
            },
            Err(err) => self.map_internal_err(group, err),
        }
    }

    fn handle_reshard_fence_control_local(
        self: &Arc<Self>,
        group: GroupId,
        op: &ReshardFenceControlOp,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let Some(replica) = runtime.replica.as_ref() else {
            return RemotePgReply::ReshardFenceStatus {
                applied_index: 0,
                active_intents: Vec::new(),
                applied_range_epoch: None,
            };
        };
        let query_table_id = match op {
            ReshardFenceControlOp::QueryTableRangeEpoch { table_id } => Some(*table_id),
            _ => None,
        };
        let res = match op {
            ReshardFenceControlOp::FenceSubSpan {
                table_id,
                span,
                key_map,
            } => crate::postgres::host::install_range_fence_sync(
                replica,
                vec![RangeFenceOp::SetSubSpanFence {
                    table_id: *table_id,
                    fenced_span: Some(*span),
                    key_map: Some(key_map.clone()),
                }],
                until,
            ),
            ReshardFenceControlOp::UnfenceSubSpan { table_id } => {
                crate::postgres::host::install_range_fence_sync(
                    replica,
                    vec![RangeFenceOp::SetSubSpanFence {
                        table_id: *table_id,
                        fenced_span: None,
                        key_map: None,
                    }],
                    until,
                )
            }
            ReshardFenceControlOp::SetIncoming {
                table_id,
                span,
                key_map,
            } => crate::postgres::host::install_range_fence_sync(
                replica,
                vec![RangeFenceOp::SetIncomingSpan {
                    table_id: *table_id,
                    incoming_span: *span,
                    key_map: key_map.clone(),
                }],
                until,
            ),
            ReshardFenceControlOp::InstallRangeFence {
                table_id,
                span,
                epoch,
                key_map,
            } => crate::postgres::host::install_range_fence_sync(
                replica,
                vec![RangeFenceOp::SetRangeFence {
                    table_id: *table_id,
                    span: *span,
                    epoch: *epoch,
                    key_map: key_map.clone(),
                }],
                until,
            ),
            ReshardFenceControlOp::ClearRangeFence { table_id } => {
                crate::postgres::host::install_range_fence_sync(
                    replica,
                    vec![RangeFenceOp::ClearRangeFence {
                        table_id: *table_id,
                    }],
                    until,
                )
            }
            ReshardFenceControlOp::QueryAppliedAndIntents
            | ReshardFenceControlOp::QueryTableRangeEpoch { .. } => replica.read_index_pg(until),
            ReshardFenceControlOp::FenceLocalDrain => {
                crate::postgres::host::install_range_fence_sync(
                    replica,
                    vec![RangeFenceOp::SetSubSpanFence {
                        table_id: 0,
                        fenced_span: Some(Span::ALL),
                        key_map: Some(KeyMap::Local),
                    }],
                    until,
                )
            }
        };
        match res {
            Ok(rp) => {
                let applied_range_epoch = query_table_id
                    .and_then(|tid| replica.published_read_point().applied_range_fence(tid))
                    .map(|(_, ep)| ep);
                RemotePgReply::ReshardFenceStatus {
                    applied_index: rp.applied_index,
                    active_intents: replica.published_read_point().pg_active_intents(),
                    applied_range_epoch,
                }
            }
            Err(amphora_api::Refusal::NotLeader { leader }) => RemotePgReply::NotLeader {
                leader: leader.or_else(|| self.current_leader_hint(group)),
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                SqlState::new("40001"),
                err.to_string(),
            ))),
        }
    }

    fn handle_reshard_sweep_chunk_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &ReshardSweepChunkArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        match exec.reshard_sweep_chunk(args, until) {
            Ok(swept) => RemotePgReply::ReshardSweptChunk {
                deleted: swept.deleted,
                last_scanned_rowid: swept.last_scanned_rowid,
                exhausted: swept.exhausted,
            },
            Err(err) => self.map_internal_err(group, err),
        }
    }

    fn handle_reshard_list_local_tables_local(
        self: &Arc<Self>,
        group: GroupId,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        match exec.reshard_list_local_tables(until) {
            Ok(tables) => RemotePgReply::ReshardLocalTables { tables },
            Err(err) => self.map_internal_err(group, err),
        }
    }

    fn handle_reshard_list_unique_keys_local(
        self: &Arc<Self>,
        group: GroupId,
        table_prefix: &str,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut exec = match self.open_internal_executor(&runtime) {
            Ok(e) => e,
            Err(err) => return self.map_internal_err(group, err),
        };
        match exec.reshard_list_unique_keys(table_prefix, until) {
            Ok(rows) => RemotePgReply::ReshardUniqueKeys { rows },
            Err(err) => self.map_internal_err(group, err),
        }
    }

    /// Inspects `table_name` on `group`'s Raft leader (schema, DDL, indexes, key weights).
    pub fn reshard_inspect_table_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        table_name: &str,
        span: Span,
        key_map_hint: Option<KeyMap>,
        until: Instant,
    ) -> Result<ReshardTableInfo, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardInspectTable {
                table_name: table_name.to_owned(),
                span,
                key_map_hint,
            },
            until,
        )? {
            RemotePgReply::ReshardTableInfo(info) => Ok(*info),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardInspectTable reply: {other:?}"),
            )),
        }
    }

    /// Clones a table's DDL, secondary indexes, F1 schema fence, and unique-key table onto `group`.
    pub fn reshard_prepare_target_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: ReshardPrepareTargetArgs,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardPrepareTarget(args),
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardPrepareTarget reply: {other:?}"),
            )),
        }
    }

    /// Exports one bounded chunk of rows belonging to `(table_name, span)` from `group`'s leader.
    pub fn reshard_export_chunk_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: ReshardExportChunkArgs,
        until: Instant,
    ) -> Result<ReshardExportedChunk, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardExportChunk(args),
            until,
        )? {
            RemotePgReply::ReshardExportedChunk {
                rows,
                last_scanned_rowid,
                exhausted,
                applied_index,
            } => Ok(ReshardExportedChunk {
                rows,
                last_scanned_rowid,
                exhausted,
                applied_index,
            }),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardExportChunk reply: {other:?}"),
            )),
        }
    }

    /// Idempotently imports one bounded chunk of rows (and PK deletions) onto `group`'s leader.
    pub fn reshard_import_chunk_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: ReshardImportChunkArgs,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardImportChunk(args),
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::StaleRange { message } => {
                Err(PgError::error(SqlState::new("40001"), message)
                    .with_detail(crate::replication::STALE_RANGE_WHAT))
            }
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardImportChunk reply: {other:?}"),
            )),
        }
    }

    /// Executes a Raft-ordered range fence or active-intent inspection op on `group`'s leader.
    pub fn reshard_fence_control_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        op: ReshardFenceControlOp,
        until: Instant,
    ) -> Result<(u64, Vec<ActivePgIntentSummary>), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardFenceControl { op },
            until,
        )? {
            RemotePgReply::ReshardFenceStatus {
                applied_index,
                active_intents,
                ..
            } => Ok((applied_index, active_intents)),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardFenceControl reply: {other:?}"),
            )),
        }
    }

    /// Queries a group leader's linearizable durably applied [`TableRangeEpoch`] for `table_id`
    /// (`AC-T1.14.6`).
    pub fn reshard_query_table_range_epoch_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        table_id: u32,
        until: Instant,
    ) -> Result<Option<TableRangeEpoch>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardFenceControl {
                op: ReshardFenceControlOp::QueryTableRangeEpoch { table_id },
            },
            until,
        )? {
            RemotePgReply::ReshardFenceStatus {
                applied_range_epoch,
                ..
            } => Ok(applied_range_epoch),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected QueryTableRangeEpoch reply: {other:?}"),
            )),
        }
    }

    /// Sweeps one bounded chunk of migrated-away (`Holding::garbage`) rows off `group`'s leader.
    pub fn reshard_sweep_chunk_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: ReshardSweepChunkArgs,
        until: Instant,
    ) -> Result<ReshardSweptChunk, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardSweepChunk(args),
            until,
        )? {
            RemotePgReply::ReshardSweptChunk {
                deleted,
                last_scanned_rowid,
                exhausted,
            } => Ok(ReshardSweptChunk {
                deleted,
                last_scanned_rowid,
                exhausted,
            }),
            RemotePgReply::StaleRange { message } => {
                Err(PgError::error(SqlState::new("40001"), message)
                    .with_detail(crate::replication::STALE_RANGE_WHAT))
            }
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardSweepChunk reply: {other:?}"),
            )),
        }
    }

    /// Lists all `KeyMap::Local` user tables present on `group`'s leader.
    pub fn reshard_list_local_tables_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        until: Instant,
    ) -> Result<Vec<LocalTableExportSpec>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardListLocalTables,
            until,
        )? {
            RemotePgReply::ReshardLocalTables { tables } => Ok(tables),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardListLocalTables reply: {other:?}"),
            )),
        }
    }

    /// Lists committed `__amphora_pg_unique_keys` entries matching `table_prefix` on `group`'s leader.
    pub fn reshard_list_unique_keys_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        table_prefix: &str,
        until: Instant,
    ) -> Result<Vec<UniqueKeyRowRecord>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ReshardListUniqueKeys {
                table_prefix: table_prefix.to_owned(),
            },
            until,
        )? {
            RemotePgReply::ReshardUniqueKeys { rows } => Ok(rows),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ReshardListUniqueKeys reply: {other:?}"),
            )),
        }
    }

    fn handle_escrow_inspect_row_local(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: &EscrowInspectRowArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        if let Err(err) = self.ensure_read_visibility_barrier(database, group, None, until) {
            return self.barrier_error_to_remote_reply(group, err);
        }
        let mut txn = match LocalGroupTxn::open(
            group,
            &runtime,
            &self.budget,
            "postgres",
            true,
            "UTC",
            Vec::new(),
        ) {
            Ok(t) => t,
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match txn
            .exec_mut()
            .and_then(|e| e.escrow_inspect_row_local(args, until))
        {
            Ok(info) => RemotePgReply::EscrowRowInspected(info),
            Err(err) if is_not_leader_pg_error(&err) => RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
        }
    }

    fn handle_escrow_install_part_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &EscrowInstallPartArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut txn = match LocalGroupTxn::open(
            group,
            &runtime,
            &self.budget,
            "postgres",
            true,
            "UTC",
            Vec::new(),
        ) {
            Ok(t) => t,
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match txn
            .exec_mut()
            .and_then(|e| e.escrow_install_part_autocommit(args, until))
        {
            Ok(()) => RemotePgReply::Ok {
                leader_work_ns: 0,
                queue_wait_ns: 0,
            },
            Err(err) if is_not_leader_pg_error(&err) => RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            },
            Err(err) if is_stale_range_pg_error(&err) => RemotePgReply::StaleRange {
                message: err.message,
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
        }
    }

    fn handle_escrow_fence_and_read_delta_local(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: &EscrowFenceReadArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        if let Some(replica) = runtime.replica.as_ref() {
            match crate::postgres::host::install_range_fence_sync(
                replica,
                vec![RangeFenceOp::SetEscrowFence {
                    table_id: args.table_oid,
                    pk_key: args.pk_key.clone(),
                    col_name: args.col_name.to_ascii_lowercase(),
                    min_epoch: args.fence_min_epoch,
                }],
                until,
            ) {
                Ok(_) => {}
                Err(amphora_api::Refusal::NotLeader { leader }) => {
                    return RemotePgReply::NotLeader {
                        leader: leader.or_else(|| self.current_leader_hint(group)),
                    };
                }
                Err(err) => {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("40001"),
                        err.to_string(),
                    )));
                }
            }
        }
        if let Err(err) = self.ensure_read_visibility_barrier(database, group, None, until) {
            return self.barrier_error_to_remote_reply(group, err);
        }
        let txn = match LocalGroupTxn::open(
            group,
            &runtime,
            &self.budget,
            "postgres",
            true,
            "UTC",
            Vec::new(),
        ) {
            Ok(t) => t,
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match txn.escrow_read_part_local(
            args.table_oid,
            &args.pk_key,
            &args.col_name,
            args.epoch,
            false,
            until,
        ) {
            Ok((delta_sum, found, folded)) => RemotePgReply::EscrowDeltaRead {
                delta_sum,
                found,
                folded,
                fenced: true,
            },
            Err(err) if is_not_leader_pg_error(&err) => RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
        }
    }

    fn handle_escrow_read_part_local(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: &EscrowReadPartArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, false) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        if let Some(ts) = args.read_ts {
            self.observe_ts(ts);
        }
        if let Err(err) = self.ensure_read_visibility_barrier(database, group, args.read_ts, until)
        {
            return self.barrier_error_to_remote_reply(group, err);
        }
        let fenced = runtime.replica.as_ref().is_some_and(|rep| {
            rep.published_read_point().escrow_fence_epoch(
                args.table_oid,
                &args.pk_key,
                &args.col_name,
            ) > args.epoch
        });
        let txn = match LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
            database,
            group,
            runtime: &runtime,
            hub: Some(self),
            budget: &self.budget,
            role: "postgres",
            superuser: true,
            time_zone: "UTC",
            route_fences: Vec::new(),
            read_ts: args.read_ts,
            until,
        }) {
            Ok(t) => t,
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match txn.escrow_read_part_local(
            args.table_oid,
            &args.pk_key,
            &args.col_name,
            args.epoch,
            args.check_folded,
            until,
        ) {
            Ok((delta_sum, found, folded)) => {
                let post_fenced = fenced
                    || runtime.replica.as_ref().is_some_and(|rep| {
                        rep.published_read_point().escrow_fence_epoch(
                            args.table_oid,
                            &args.pk_key,
                            &args.col_name,
                        ) > args.epoch
                    });
                RemotePgReply::EscrowDeltaRead {
                    delta_sum,
                    found,
                    folded,
                    fenced: post_fenced,
                }
            }
            Err(err) if is_not_leader_pg_error(&err) => RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
        }
    }

    fn handle_escrow_fold_on_owner_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &EscrowFoldArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut txn = match LocalGroupTxn::open(
            group,
            &runtime,
            &self.budget,
            "postgres",
            true,
            "UTC",
            Vec::new(),
        ) {
            Ok(t) => t,
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match txn
            .exec_mut()
            .and_then(|e| e.escrow_fold_on_owner_autocommit(args, until))
        {
            Ok(new_base_value) => RemotePgReply::EscrowFolded { new_base_value },
            Err(err) if is_not_leader_pg_error(&err) => RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
        }
    }

    fn handle_escrow_delete_part_local(
        self: &Arc<Self>,
        group: GroupId,
        args: &EscrowDeletePartArgs,
        until: Instant,
    ) -> RemotePgReply {
        let runtime = match self.resolve_local_leader_runtime(group, true) {
            Ok(rt) => rt,
            Err(reply) => return reply,
        };
        let mut txn = match LocalGroupTxn::open(
            group,
            &runtime,
            &self.budget,
            "postgres",
            true,
            "UTC",
            Vec::new(),
        ) {
            Ok(t) => t,
            Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
        };
        match txn
            .exec_mut()
            .and_then(|e| e.escrow_delete_part_autocommit(args, until))
        {
            Ok(()) => RemotePgReply::Ok {
                leader_work_ns: 0,
                queue_wait_ns: 0,
            },
            Err(err) if is_not_leader_pg_error(&err) => RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            },
            Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
        }
    }

    /// Inspects a candidate escrowed row on `owner_group` (`AC-T1.14.7`).
    pub fn escrow_inspect_row_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: EscrowInspectRowArgs,
        until: Instant,
    ) -> Result<EscrowRowInspection, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::EscrowInspectRow(Box::new(args)),
            until,
        )? {
            RemotePgReply::EscrowRowInspected(info) => Ok(info),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected EscrowInspectRow reply: {other:?}"),
            )),
        }
    }

    /// Installs a durable local allowance row in `__amphora_pg_escrow_parts` on `group`.
    pub fn escrow_install_part_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: EscrowInstallPartArgs,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::EscrowInstallPart(Box::new(args)),
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::StaleRange { message } => {
                Err(PgError::error(SqlState::new("40001"), message)
                    .with_detail(crate::replication::STALE_RANGE_WHAT))
            }
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected EscrowInstallPart reply: {other:?}"),
            )),
        }
    }

    /// Durably fences `epoch` in `group`'s Raft log and reads its committed `delta_sum`.
    pub fn escrow_fence_and_read_delta_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: EscrowFenceReadArgs,
        until: Instant,
    ) -> Result<i128, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::EscrowFenceAndReadDelta(Box::new(args)),
            until,
        )? {
            RemotePgReply::EscrowDeltaRead { delta_sum, .. } => Ok(delta_sum),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected EscrowFenceAndReadDelta reply: {other:?}"),
            )),
        }
    }

    /// Reads one committed local escrow part's `(delta_sum, found, folded, fenced)` on `group`.
    pub fn escrow_read_part_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: EscrowReadPartArgs,
        until: Instant,
    ) -> Result<(i128, bool, bool, bool), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::EscrowReadPart(Box::new(args)),
            until,
        )? {
            RemotePgReply::EscrowDeltaRead {
                delta_sum,
                found,
                folded,
                fenced,
            } => Ok((delta_sum, found, folded, fenced)),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected EscrowReadPart reply: {other:?}"),
            )),
        }
    }

    /// Idempotently folds `total_delta` onto `owner_group`'s base row keyed by `(key, epoch)`.
    pub fn escrow_fold_on_owner_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: EscrowFoldArgs,
        until: Instant,
    ) -> Result<Option<i128>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::EscrowFoldOnOwner(Box::new(args)),
            until,
        )? {
            RemotePgReply::EscrowFolded { new_base_value } => Ok(new_base_value),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected EscrowFoldOnOwner reply: {other:?}"),
            )),
        }
    }

    /// Deletes a participant's local escrow part row for `epoch` after folding.
    pub fn escrow_delete_part_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: EscrowDeletePartArgs,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::EscrowDeletePart(Box::new(args)),
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected EscrowDeletePart reply: {other:?}"),
            )),
        }
    }

    /// Runs an authoritative [`SequenceControlOp`] on the database's `home` group leader.
    pub fn sequence_control_on_home(
        self: &Arc<Self>,
        database: &str,
        home: GroupId,
        op: SequenceControlOp,
        until: Instant,
    ) -> Result<SequenceControlOutcome, PgError> {
        match self.send_control_to_group(
            database,
            home,
            RemoteReqKind::SequenceControl { op },
            until,
        )? {
            RemotePgReply::SequenceControlResult {
                value,
                epoch,
                notice,
                tag,
            } => Ok(SequenceControlOutcome::Done {
                value,
                epoch,
                invalidate_seq: None,
                notice,
                tag,
            }),
            RemotePgReply::TableDefaults { defaults } => {
                Ok(SequenceControlOutcome::TableDefaults(defaults))
            }
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected SequenceControl reply: {other:?}"),
            )),
        }
    }

    /// Applies an F1 schema phase fence (and optional atomic shard DDL) to `group`'s Raft leader
    /// (local fast path or peer-forwarded with leader redirect, `AC-T1.14.5`).
    pub fn apply_schema_phase_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: ApplySchemaPhaseArgs,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ApplySchemaPhase {
                schema_version: args.schema_version,
                lease_horizon_hlc: args.lease_horizon_hlc,
                prior_lease_horizon_hlc: args.prior_lease_horizon_hlc,
                ddl_sql: args.ddl_sql,
            },
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::StaleSchema { message, .. } => Err(stale_schema_pg_error(message)),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ApplySchemaPhase reply: {other:?}"),
            )),
        }
    }

    /// Executes one bounded, paced `WriteOnly` backfill batch on `group`'s Raft leader
    /// (`AC-T1.14.5`).
    pub fn run_backfill_batch_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        args: BackfillBatchArgs,
        until: Instant,
    ) -> Result<BackfillBatchOutcome, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::BackfillBatch {
                expected_schema_version: args.expected_schema_version,
                table_name: args.table_name,
                pk_column: args.pk_column,
                after_pk: args.after_pk,
                max_rows: args.max_rows,
                action: args.action,
            },
            until,
        )? {
            RemotePgReply::BackfillBatchResult {
                last_pk,
                rows_scanned,
                rows_updated,
                exhausted,
                elapsed_ns,
                waiting_ops,
                unique_rows,
            } => Ok(BackfillBatchOutcome {
                last_pk,
                rows_scanned,
                rows_updated,
                exhausted,
                elapsed_ns,
                waiting_ops,
                unique_rows,
            }),
            RemotePgReply::StaleSchema { message, .. } => Err(stale_schema_pg_error(message)),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected BackfillBatch reply: {other:?}"),
            )),
        }
    }

    /// Pushes a newly granted F1 [`SchemaLease`] to every peer node in `peers` (plus adopts
    /// locally), returning `true` iff every targeted peer acknowledged adoption before `until`
    /// (`AC-T1.14.5`, F1 two-version lease barrier).
    pub fn broadcast_adopt_schema_lease(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        schema_version: u64,
        lease_expiry_hlc: u64,
        peers: &[NodeId],
        until: Instant,
    ) -> bool {
        if let Some(dbs) = self.databases.upgrade() {
            dbs.adopt_schema_lease(database, schema_version, lease_expiry_hlc);
        }
        let mut waiters = Vec::new();
        for &peer in peers {
            if peer == self.node_id {
                continue;
            }
            let req = RemotePgRequest {
                txn_id: self.next_txn_id(),
                req_id: 1,
                database: database.to_owned(),
                group,
                role: String::new(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind: RemoteReqKind::AdoptSchemaLease {
                    schema_version,
                    lease_expiry_hlc,
                },
            };
            match self.send_request(peer, req) {
                Ok(w) => waiters.push(w),
                Err(_) => return false,
            }
        }
        for waiter in waiters {
            if !matches!(waiter.wait_until(until), Ok(RemotePgReply::Ok { .. })) {
                return false;
            }
        }
        true
    }

    /// Linearizable anchor status query on `group` (local fast path if locally led, else peer RPC).
    pub fn query_anchor_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        until: Instant,
    ) -> Result<Option<PgAnchorStatus>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::QueryAnchor { pg_txn },
            until,
        )? {
            RemotePgReply::AnchorStatus { status } => Ok(status),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected QueryAnchor reply: {other:?}"),
            )),
        }
    }

    /// Write-once anchor decision (`Staging -> Committed/Aborted` or `None -> Aborted`) on
    /// `group`, returning the authoritative standing decision (`safe-to-rerun`).
    pub fn prevent_anchor_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        commit_ts: u64,
        until: Instant,
    ) -> Result<Option<PgAnchorStatus>, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::PreventAnchor {
                pg_txn,
                outcome,
                commit_ts,
            },
            until,
        )? {
            RemotePgReply::AnchorStatus { status } => Ok(status),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected PreventAnchor reply: {other:?}"),
            )),
        }
    }

    /// Linearizable participant intent state query on `group`, optionally writing an `Aborted`
    /// prevention tombstone when absent (`prevent_if_absent`).
    pub fn query_intent_state_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        pg_txn: PgIntentTxnId,
        prevent_if_absent: bool,
        until: Instant,
    ) -> Result<PgIntentParticipantState, PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::QueryIntentState {
                pg_txn,
                prevent_if_absent,
            },
            until,
        )? {
            RemotePgReply::IntentState { state } => Ok(state),
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected QueryIntentState reply: {other:?}"),
            )),
        }
    }

    /// Idempotently resolves a staged invisible PG intent on `group` (`Commit` materializes writes
    /// to visible user tables; `Abort` discards the staged intent cleanly).
    pub fn resolve_intent_on_group(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        params: ResolveIntentParams,
        until: Instant,
    ) -> Result<(), PgError> {
        match self.send_control_to_group(
            database,
            group,
            RemoteReqKind::ResolveIntent {
                pg_txn: params.pg_txn,
                outcome: params.outcome,
                commit_ts: params.commit_ts,
                finalize_anchor: params.finalize_anchor,
            },
            until,
        )? {
            RemotePgReply::Ok { .. } => Ok(()),
            RemotePgReply::StaleRange { message } => {
                Err(PgError::error(SqlState::new("40001"), message))
            }
            RemotePgReply::PgError(err) => Err(err.into_pg()),
            other => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("unexpected ResolveIntent reply: {other:?}"),
            )),
        }
    }

    fn barrier_error_to_remote_reply(&self, group: GroupId, err: PgError) -> RemotePgReply {
        if is_not_leader_pg_error(&err) {
            RemotePgReply::NotLeader {
                leader: self.current_leader_hint(group),
            }
        } else {
            RemotePgReply::PgError(WirePgError::from_pg(&err))
        }
    }

    /// Coordinates anchor-first cleanup after a cross-group Parallel Commit fails (`AC-T1.14.4`).
    ///
    /// Allocates a fresh bounded cleanup deadline from `self.deadline` (never reusing a potentially
    /// expired statement deadline) and strictly obeys the anchor's durable decision:
    /// - `Committed { commit_ts }`: resolves every participant `Committed` (zero aborts).
    /// - `Aborted`: ONLY THEN aborts staged participants + anchor.
    /// - Unreachable / error / `None` / `Staging`: sends ZERO `PgIntentOp::Abort` to staged
    ///   non-anchor participants and returns `OutcomeUnknown(08007)`.
    pub fn resolve_failed_multi_group_commit(
        self: &Arc<Self>,
        args: FailedMultiGroupAbortArgs<'_>,
    ) -> MultiGroupAbortOutcome {
        let cleanup_until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        match self.prevent_anchor_on_group(
            args.database,
            args.anchor_group,
            args.pg_txn,
            PgIntentOutcome::Aborted,
            0,
            cleanup_until,
        ) {
            Ok(Some(PgAnchorStatus::Committed { commit_ts })) => {
                for &g in args.participant_groups {
                    self.enqueue_async_resolve(AsyncResolveJob {
                        database: args.database.to_owned(),
                        group: g,
                        pg_txn: args.pg_txn,
                        outcome: PgIntentOutcome::Committed,
                        commit_ts,
                        finalize_anchor: g == args.anchor_group,
                    });
                }
                MultiGroupAbortOutcome::Committed { commit_ts }
            }
            Ok(Some(PgAnchorStatus::Aborted)) => {
                for &g in args.participant_groups {
                    if args.staged_groups.contains(&g) || g == args.anchor_group {
                        let _ = self.resolve_intent_on_group(
                            args.database,
                            g,
                            ResolveIntentParams {
                                pg_txn: args.pg_txn,
                                outcome: PgIntentOutcome::Aborted,
                                commit_ts: 0,
                                finalize_anchor: g == args.anchor_group,
                            },
                            cleanup_until,
                        );
                    }
                }
                MultiGroupAbortOutcome::Aborted
            }
            Ok(other) => MultiGroupAbortOutcome::OutcomeUnknown(unknown_txn_outcome_pg_error(
                args.cause,
                &format!("undecided ({other:?})"),
            )),
            Err(anchor_err) => {
                MultiGroupAbortOutcome::OutcomeUnknown(unknown_txn_outcome_pg_error(
                    args.cause,
                    &format!("{} ({})", anchor_err.message, anchor_err.code.code()),
                ))
            }
        }
    }

    /// Resolves a conflicting or dead-coordinator invisible PG intent through its durable anchor
    /// record WITHOUT requiring the original coordinator to be alive or restarted (`AC-T1.14.4`).
    pub fn resolve_pg_intent_via_anchor(
        self: &Arc<Self>,
        database: &str,
        conflict_group: GroupId,
        conflict: &PgIntentConflict,
        until: Instant,
    ) -> Result<PgIntentOutcome, PgError> {
        let anchor_group = GroupId(conflict.anchor_group);
        let pg_txn = conflict.holder_txn;
        let anchor_status = self.query_anchor_on_group(database, anchor_group, pg_txn, until)?;
        match anchor_status {
            Some(PgAnchorStatus::Committed { commit_ts }) => {
                self.resolve_intent_on_group(
                    database,
                    conflict_group,
                    ResolveIntentParams {
                        pg_txn,
                        outcome: PgIntentOutcome::Committed,
                        commit_ts,
                        finalize_anchor: conflict_group == anchor_group,
                    },
                    until,
                )?;
                self.record_anchor_recovery();
                Ok(PgIntentOutcome::Committed)
            }
            Some(PgAnchorStatus::Aborted) => {
                self.resolve_intent_on_group(
                    database,
                    conflict_group,
                    ResolveIntentParams {
                        pg_txn,
                        outcome: PgIntentOutcome::Aborted,
                        commit_ts: 0,
                        finalize_anchor: conflict_group == anchor_group,
                    },
                    until,
                )?;
                self.record_anchor_recovery();
                Ok(PgIntentOutcome::Aborted)
            }
            Some(PgAnchorStatus::Staging {
                participants,
                commit_ts,
            }) => {
                let mut all_staged = !participants.is_empty();
                for &part_raw in &participants {
                    let state = self.query_intent_state_on_group(
                        database,
                        GroupId(part_raw),
                        pg_txn,
                        true,
                        until,
                    )?;
                    match state {
                        PgIntentParticipantState::Staged { .. }
                        | PgIntentParticipantState::Done(PgIntentOutcome::Committed) => {}
                        PgIntentParticipantState::Absent
                        | PgIntentParticipantState::Done(PgIntentOutcome::Aborted) => {
                            all_staged = false;
                        }
                    }
                }
                let proposed = if all_staged {
                    PgIntentOutcome::Committed
                } else {
                    PgIntentOutcome::Aborted
                };
                let standing = self.prevent_anchor_on_group(
                    database,
                    anchor_group,
                    pg_txn,
                    proposed,
                    commit_ts,
                    until,
                )?;
                let (final_outcome, final_ts) = decided_anchor_outcome(standing, pg_txn)?;
                let mut resolved_conflict_group = false;
                for &part_raw in &participants {
                    let part = GroupId(part_raw);
                    let res = self.resolve_intent_on_group(
                        database,
                        part,
                        ResolveIntentParams {
                            pg_txn,
                            outcome: final_outcome,
                            commit_ts: final_ts,
                            finalize_anchor: part == anchor_group,
                        },
                        until,
                    );
                    if part == conflict_group {
                        res?;
                        resolved_conflict_group = true;
                    }
                }
                if !resolved_conflict_group {
                    self.resolve_intent_on_group(
                        database,
                        conflict_group,
                        ResolveIntentParams {
                            pg_txn,
                            outcome: final_outcome,
                            commit_ts: final_ts,
                            finalize_anchor: conflict_group == anchor_group,
                        },
                        until,
                    )?;
                }
                self.record_anchor_recovery();
                Ok(final_outcome)
            }
            None => {
                let standing = self.prevent_anchor_on_group(
                    database,
                    anchor_group,
                    pg_txn,
                    PgIntentOutcome::Aborted,
                    0,
                    until,
                )?;
                let (final_outcome, final_ts) = decided_anchor_outcome(standing, pg_txn)?;
                self.resolve_intent_on_group(
                    database,
                    conflict_group,
                    ResolveIntentParams {
                        pg_txn,
                        outcome: final_outcome,
                        commit_ts: final_ts,
                        finalize_anchor: conflict_group == anchor_group,
                    },
                    until,
                )?;
                if conflict_group != anchor_group {
                    let _ = self.resolve_intent_on_group(
                        database,
                        anchor_group,
                        ResolveIntentParams {
                            pg_txn,
                            outcome: final_outcome,
                            commit_ts: final_ts,
                            finalize_anchor: true,
                        },
                        until,
                    );
                }
                self.record_anchor_recovery();
                Ok(final_outcome)
            }
        }
    }

    /// Linearizable read visibility barrier for 1-round Parallel Commits (`AC-T1.14.4–5`).
    ///
    /// Fast path: 1 wait-free `AtomicUsize::load` (`has_active_pg_intents()`); zero overhead when
    /// no PG intents are staged on `group`. Fail-closed: propagates any anchor/participant query
    /// or resolution failure instead of serving stale pre-commit rows. Under a pinned snapshot
    /// (`read_ts == Some(t0)`), deterministically decides (`prevent_if_absent = true`) any
    /// undecided write intent with `commit_ts <= t0` so `REPEATABLE READ`/`SERIALIZABLE` snapshots
    /// never fracture across shards.
    pub fn ensure_read_visibility_barrier(
        self: &Arc<Self>,
        database: &str,
        group: GroupId,
        read_ts: Option<u64>,
        until: Instant,
    ) -> Result<(), PgError> {
        let Some(dbs) = self.databases.upgrade() else {
            return Ok(());
        };
        let Some(rt) = dbs.group_runtime(group) else {
            return Ok(());
        };
        let Some(replica) = rt.replica.as_ref() else {
            return Ok(());
        };
        let published = replica.published_read_point();
        if !published.has_active_pg_intents() {
            return Ok(());
        }
        let active = published.pg_active_intents();
        for summary in active {
            if !summary.has_writes {
                continue;
            }
            let anchor_group = GroupId(summary.anchor_group);
            let anchor_status = self
                .query_anchor_on_group(database, anchor_group, summary.txn, until)
                .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
            match anchor_status {
                Some(PgAnchorStatus::Committed { commit_ts }) => {
                    self.resolve_intent_on_group(
                        database,
                        group,
                        ResolveIntentParams {
                            pg_txn: summary.txn,
                            outcome: PgIntentOutcome::Committed,
                            commit_ts,
                            finalize_anchor: group == anchor_group,
                        },
                        until,
                    )
                    .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                }
                Some(PgAnchorStatus::Aborted) => {
                    self.resolve_intent_on_group(
                        database,
                        group,
                        ResolveIntentParams {
                            pg_txn: summary.txn,
                            outcome: PgIntentOutcome::Aborted,
                            commit_ts: 0,
                            finalize_anchor: group == anchor_group,
                        },
                        until,
                    )
                    .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                }
                Some(PgAnchorStatus::Staging {
                    participants,
                    commit_ts,
                }) => {
                    let must_decide =
                        read_ts.is_some_and(|t0| commit_ts <= t0 || summary.commit_ts <= t0);
                    let mut all_staged = !participants.is_empty();
                    let mut any_aborted = false;
                    for &part_raw in &participants {
                        let state = self
                            .query_intent_state_on_group(
                                database,
                                GroupId(part_raw),
                                summary.txn,
                                must_decide,
                                until,
                            )
                            .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                        match state {
                            PgIntentParticipantState::Staged { .. }
                            | PgIntentParticipantState::Done(PgIntentOutcome::Committed) => {}
                            PgIntentParticipantState::Done(PgIntentOutcome::Aborted) => {
                                all_staged = false;
                                any_aborted = true;
                            }
                            PgIntentParticipantState::Absent => {
                                all_staged = false;
                            }
                        }
                    }
                    if all_staged {
                        let standing = self
                            .prevent_anchor_on_group(
                                database,
                                anchor_group,
                                summary.txn,
                                PgIntentOutcome::Committed,
                                commit_ts,
                                until,
                            )
                            .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                        let (final_outcome, final_ts) =
                            decided_anchor_outcome(standing, summary.txn)?;
                        self.resolve_intent_on_group(
                            database,
                            group,
                            ResolveIntentParams {
                                pg_txn: summary.txn,
                                outcome: final_outcome,
                                commit_ts: final_ts,
                                finalize_anchor: group == anchor_group,
                            },
                            until,
                        )
                        .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                    } else if any_aborted || must_decide {
                        let standing = self
                            .prevent_anchor_on_group(
                                database,
                                anchor_group,
                                summary.txn,
                                PgIntentOutcome::Aborted,
                                0,
                                until,
                            )
                            .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                        let (final_outcome, final_ts) =
                            decided_anchor_outcome(standing, summary.txn)?;
                        self.resolve_intent_on_group(
                            database,
                            group,
                            ResolveIntentParams {
                                pg_txn: summary.txn,
                                outcome: final_outcome,
                                commit_ts: final_ts,
                                finalize_anchor: group == anchor_group,
                            },
                            until,
                        )
                        .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                    }
                }
                None => {
                    if read_ts.is_some_and(|t0| summary.commit_ts <= t0) {
                        let standing = self
                            .prevent_anchor_on_group(
                                database,
                                anchor_group,
                                summary.txn,
                                PgIntentOutcome::Aborted,
                                0,
                                until,
                            )
                            .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                        let (final_outcome, final_ts) =
                            decided_anchor_outcome(standing, summary.txn)?;
                        self.resolve_intent_on_group(
                            database,
                            group,
                            ResolveIntentParams {
                                pg_txn: summary.txn,
                                outcome: final_outcome,
                                commit_ts: final_ts,
                                finalize_anchor: group == anchor_group,
                            },
                            until,
                        )
                        .map_err(|err| map_snapshot_barrier_err(read_ts, err))?;
                    }
                }
            }
        }
        Ok(())
    }

    fn current_leader_hint(&self, group: GroupId) -> Option<u64> {
        let dbs = self.databases.upgrade()?;
        let rt = dbs.group_runtime(group)?;
        let st = rt.replica.as_ref()?.status().ok()?;
        if st.leader != 0 && st.leader != self.node_id.0 {
            Some(st.leader)
        } else {
            None
        }
    }

    fn resolve_local_leader_runtime(
        &self,
        group: GroupId,
        require_leader: bool,
    ) -> Result<Arc<PgRuntime>, RemotePgReply> {
        let Some(dbs) = self.databases.upgrade() else {
            return Err(RemotePgReply::PgError(WirePgError::from_pg(
                &PgError::error(ADMIN_SHUTDOWN, "database registry closed"),
            )));
        };
        let Some(rt) = dbs.group_runtime(group) else {
            return Err(RemotePgReply::NotLeader { leader: None });
        };
        if require_leader && let Some(replica) = &rt.replica {
            match replica.status() {
                Ok(st) if st.fenced.is_none() && st.leader == self.node_id.0 => {}
                Ok(st) => {
                    return Err(RemotePgReply::NotLeader {
                        leader: if st.leader != 0 {
                            Some(st.leader)
                        } else {
                            None
                        },
                    });
                }
                Err(_) => return Err(RemotePgReply::NotLeader { leader: None }),
            }
        }
        Ok(rt)
    }

    /// Stops all remote workers cleanly, wakes every pending RPC with `57P01`, and drops all
    /// active remote transaction handles (`cleanup`, `fail-safely`).
    pub(crate) fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let threads = {
            let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.stopped = true;
            guard.queue.clear();
            self.worker_cv.notify_all();
            std::mem::take(&mut guard.threads)
        };
        for handle in threads {
            let _ = handle.join();
        }
        let resolve_threads = {
            let mut guard = self
                .resolve_workers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.stopped = true;
            guard.queue.clear();
            guard.ordered_queue.clear();
            self.resolve_cv.notify_all();
            std::mem::take(&mut guard.threads)
        };
        for handle in resolve_threads {
            let _ = handle.join();
        }
        let pending_slots: Vec<Arc<Mutex<RpcSlot>>> = {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *pending)
                .into_values()
                .map(|e| e.slot)
                .collect()
        };
        for slot in pending_slots {
            let waker = {
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.reply = Some(Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote PG execution hub stopped",
                )));
                guard.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        let active_slots: Vec<Arc<Mutex<ActiveRemoteSession>>> = {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *active).into_values().collect()
        };
        for slot in active_slots {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = guard.txn.take();
        }
        let pooled_drained = self
            .executor_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain_all();
        drop(pooled_drained);
    }
}

impl Drop for RemotePgHub {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Extracts an authoritative decided outcome from an anchor query/prevention result.
/// NEVER collapses `None` or `Some(PgAnchorStatus::Staging { .. })` into `Aborted`
/// (`no-implicit-states`, `fail-safely`).
fn decided_anchor_outcome(
    status: Option<PgAnchorStatus>,
    pg_txn: PgIntentTxnId,
) -> Result<(PgIntentOutcome, u64), PgError> {
    match status {
        Some(PgAnchorStatus::Committed { commit_ts }) => {
            Ok((PgIntentOutcome::Committed, commit_ts))
        }
        Some(PgAnchorStatus::Aborted) => Ok((PgIntentOutcome::Aborted, 0)),
        None | Some(PgAnchorStatus::Staging { .. }) => Err(PgError::error(
            SqlState::new("40001"),
            format!(
                "could not serialize access: anchor decision for transaction {pg_txn:?} remained undecided"
            ),
        )),
    }
}

fn map_snapshot_barrier_err(read_ts: Option<u64>, err: PgError) -> PgError {
    if read_ts.is_some() && err.code.code() == "57014" {
        PgError::error(
            SqlState::new("40001"),
            format!(
                "could not serialize access: snapshot visibility barrier timed out ({})",
                err.message
            ),
        )
    } else {
        err
    }
}

/// Returns `true` when a [`PgError`] represents a Raft `NotLeader` refusal.
#[must_use]
pub(crate) fn is_not_leader_pg_error(err: &PgError) -> bool {
    err.code.code() == "25006" && err.message == "replica is not leader"
}

/// Constructs a PostgreSQL `40001` (`serialization_failure`) error carrying `detail = "stale_schema"`.
#[must_use]
pub fn stale_schema_pg_error(message: impl Into<String>) -> PgError {
    PgError::error(SqlState::new("40001"), message.into()).with_detail(STALE_SCHEMA_WHAT)
}

/// Returns `true` when a [`PgError`] represents an F1 `StaleSchema` fence refusal (`40001`,
/// detail `stale_schema`; `AC-T1.14.5`).
#[must_use]
pub fn is_stale_schema_pg_error(err: &PgError) -> bool {
    err.code.code() == "40001"
        && (err
            .detail
            .as_deref()
            .is_some_and(|d| d.contains(STALE_SCHEMA_WHAT))
            || err.message.contains(STALE_SCHEMA_WHAT))
}

/// Helper checking a [`amphora_api::Refusal`] directly via `replication::is_stale_schema_refusal`.
#[must_use]
pub fn refusal_is_stale_schema(refusal: &amphora_api::Refusal) -> bool {
    is_stale_schema_refusal(refusal)
}

fn quote_pg_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Structured detail tag for Doppel local escrow allowance exhaustion (`AC-T1.14.7`).
pub(crate) const ESCROW_ALLOWANCE_EXHAUSTED_WHAT: &str = "escrow_allowance_exhausted";

/// Structured detail tag for stale/fenced Doppel local escrow epoch (`AC-T1.14.7`).
pub(crate) const ESCROW_STALE_EPOCH_WHAT: &str = "escrow_stale_epoch";

/// Constructs a typed [`PgError`] signaling local escrow allowance exhaustion.
#[must_use]
pub(crate) fn escrow_allowance_exhausted_pg_error() -> PgError {
    PgError::error(
        SqlState::new("40001"),
        "local escrow allowance exhausted; replenish required",
    )
    .with_detail(ESCROW_ALLOWANCE_EXHAUSTED_WHAT)
}

/// Constructs a typed [`PgError`] signaling a stale or revoked local escrow epoch.
#[must_use]
pub(crate) fn escrow_stale_epoch_pg_error(message: String) -> PgError {
    PgError::error(SqlState::new("40001"), message).with_detail(ESCROW_STALE_EPOCH_WHAT)
}

/// Returns `true` when `err` signals local escrow allowance exhaustion.
#[must_use]
pub(crate) fn is_escrow_allowance_exhausted_pg_error(err: &PgError) -> bool {
    err.detail
        .as_deref()
        .is_some_and(|d| d == ESCROW_ALLOWANCE_EXHAUSTED_WHAT)
}

/// Returns `true` when `err` signals a stale/revoked local escrow epoch.
#[must_use]
pub(crate) fn is_escrow_stale_epoch_pg_error(err: &PgError) -> bool {
    err.detail
        .as_deref()
        .is_some_and(|d| d == ESCROW_STALE_EPOCH_WHAT)
}

/// Returns `true` when a [`PgError`] represents a Raft-apply `StaleRange` fence refusal.
#[must_use]
pub(crate) fn is_stale_range_pg_error(err: &PgError) -> bool {
    err.code.code() == "40001"
        && (err.message.contains("stale_range")
            || err
                .detail
                .as_deref()
                .is_some_and(|d| d.contains("stale_range")))
}

/// Decodes a [`PgIntentConflict`] carried inside a PostgreSQL [`PgError`] (`detail ==
/// PG_INTENT_CONFLICT_WHAT`).
#[must_use]
pub(crate) fn decode_pg_intent_conflict_pg_error(err: &PgError) -> Option<PgIntentConflict> {
    let detail = err.detail.as_deref()?;
    if detail != PG_INTENT_CONFLICT_WHAT {
        return None;
    }
    let refusal = amphora_api::Refusal::Serialization {
        what: detail.to_owned(),
        why: err.message.clone(),
    };
    decode_pg_intent_conflict(&refusal)
}

/// Helper checking a [`amphora_api::Refusal`] directly via `replication::is_stale_range_refusal`.
#[must_use]
pub fn refusal_is_stale_range(refusal: &amphora_api::Refusal) -> bool {
    is_stale_range_refusal(refusal)
}

/// Decodes a PostgreSQL `RowDescription` + `DataRow` wire reply from one shard into column
/// metadata + text cell values for clean read-only multi-group scatter-gather (`Local` scans and
/// ungrouped `SUM`/`COUNT`/`MIN`/`MAX`).
#[derive(Debug, Clone)]
pub struct WireColumnDesc {
    pub name: String,
    pub table_oid: u32,
    pub attnum: i16,
    pub type_oid: u32,
    pub type_len: i16,
    pub type_mod: i32,
    pub format: i16,
}

#[derive(Debug, Clone)]
pub struct DecodedWireResult {
    pub columns: Vec<WireColumnDesc>,
    pub rows: Vec<Vec<Option<String>>>,
}

pub fn decode_wire_select_result(wire_bytes: &[u8]) -> Result<DecodedWireResult, PgError> {
    if let Some(err) = extract_wire_error(wire_bytes) {
        return Err(err);
    }
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    let mut off = 0usize;
    while let Some(&tag) = wire_bytes.get(off) {
        let len_start = off
            .checked_add(1)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire offset overflow"))?;
        let len_end = off
            .checked_add(5)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire offset overflow"))?;
        let len_slice = wire_bytes
            .get(len_start..len_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated wire header"))?;
        let len_bytes: [u8; 4] = len_slice
            .try_into()
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid wire length"))?;
        let frame_len = usize::try_from(u32::from_be_bytes(len_bytes))
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "wire length overflow"))?;
        let body_len = frame_len
            .checked_sub(4)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire frame below 4 bytes"))?;
        let frame_end = len_end
            .checked_add(body_len)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire frame end overflow"))?;
        let body = wire_bytes
            .get(len_end..frame_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated wire body"))?;
        match tag {
            b'T' => {
                columns = parse_row_description(body)?;
            }
            b'D' => {
                rows.push(parse_data_row(body)?);
            }
            _ => {}
        }
        off = frame_end;
    }
    Ok(DecodedWireResult { columns, rows })
}

fn parse_row_description(body: &[u8]) -> Result<Vec<WireColumnDesc>, PgError> {
    let count_slice = body
        .get(0..2)
        .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated RowDescription"))?;
    let count_bytes: [u8; 2] = count_slice
        .try_into()
        .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid RowDescription count"))?;
    let count = usize::from(u16::from_be_bytes(count_bytes));
    let mut pos = 2usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let rest = body
            .get(pos..)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated column name"))?;
        let nul = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "unterminated column name"))?;
        let name = String::from_utf8_lossy(rest.get(..nul).unwrap_or_default()).into_owned();
        pos = pos
            .checked_add(nul)
            .and_then(|p| p.checked_add(1))
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "RowDescription overflow"))?;
        let meta_end = pos
            .checked_add(18)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "RowDescription overflow"))?;
        let meta = body
            .get(pos..meta_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated column meta"))?;
        let u32_at = |o: usize| -> Result<u32, PgError> {
            let end = o
                .checked_add(4)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "meta offset overflow"))?;
            let slice = meta
                .get(o..end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated u32"))?;
            let bytes: [u8; 4] = slice
                .try_into()
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "bad u32"))?;
            Ok(u32::from_be_bytes(bytes))
        };
        let i16_at = |o: usize| -> Result<i16, PgError> {
            let end = o
                .checked_add(2)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "meta offset overflow"))?;
            let slice = meta
                .get(o..end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated i16"))?;
            let bytes: [u8; 2] = slice
                .try_into()
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "bad i16"))?;
            Ok(i16::from_be_bytes(bytes))
        };
        let i32_at = |o: usize| -> Result<i32, PgError> {
            let end = o
                .checked_add(4)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "meta offset overflow"))?;
            let slice = meta
                .get(o..end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated i32"))?;
            let bytes: [u8; 4] = slice
                .try_into()
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "bad i32"))?;
            Ok(i32::from_be_bytes(bytes))
        };
        cols.push(WireColumnDesc {
            name,
            table_oid: u32_at(0)?,
            attnum: i16_at(4)?,
            type_oid: u32_at(6)?,
            type_len: i16_at(10)?,
            type_mod: i32_at(12)?,
            format: i16_at(16)?,
        });
        pos = meta_end;
    }
    Ok(cols)
}

fn parse_data_row(body: &[u8]) -> Result<Vec<Option<String>>, PgError> {
    let count_slice = body
        .get(0..2)
        .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated DataRow"))?;
    let count_bytes: [u8; 2] = count_slice
        .try_into()
        .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid DataRow count"))?;
    let count = usize::from(u16::from_be_bytes(count_bytes));
    let mut pos = 2usize;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        let len_end = pos
            .checked_add(4)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "DataRow offset overflow"))?;
        let len_slice = body
            .get(pos..len_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated DataRow len"))?;
        let len_bytes: [u8; 4] = len_slice
            .try_into()
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid DataRow len"))?;
        let len = i32::from_be_bytes(len_bytes);
        pos = len_end;
        if len < 0 {
            row.push(None);
        } else {
            let n = usize::try_from(len)
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "negative DataRow len"))?;
            let val_end = pos
                .checked_add(n)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "DataRow end overflow"))?;
            let bytes = body
                .get(pos..val_end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated DataRow val"))?;
            row.push(Some(String::from_utf8_lossy(bytes).into_owned()));
            pos = val_end;
        }
    }
    Ok(row)
}

/// Encodes `RowDescription`, `DataRow`s, and `CommandComplete("SELECT N")` onto `out`.
/// Encodes a PostgreSQL `RowDescription` (`b'T'`) message onto `out`.
pub fn encode_wire_row_description(
    columns: &[WireColumnDesc],
    out: &mut Vec<u8>,
) -> Result<(), PgError> {
    if columns.is_empty() {
        return Ok(());
    }
    wire::message(out, b'T', |buf| {
        let count = i16::try_from(columns.len()).unwrap_or(i16::MAX);
        buf.extend_from_slice(&count.to_be_bytes());
        for col in columns.iter().take(usize::try_from(count).unwrap_or(0)) {
            buf.extend_from_slice(col.name.as_bytes());
            buf.push(0);
            buf.extend_from_slice(&col.table_oid.to_be_bytes());
            buf.extend_from_slice(&col.attnum.to_be_bytes());
            buf.extend_from_slice(&col.type_oid.to_be_bytes());
            buf.extend_from_slice(&col.type_len.to_be_bytes());
            buf.extend_from_slice(&col.type_mod.to_be_bytes());
            buf.extend_from_slice(&col.format.to_be_bytes());
        }
    })
}

/// Encodes one PostgreSQL `DataRow` (`b'D'`) message (text cells) onto `out`.
pub fn encode_wire_data_row(row: &[Option<String>], out: &mut Vec<u8>) -> Result<(), PgError> {
    wire::message(out, b'D', |buf| {
        let count = i16::try_from(row.len()).unwrap_or(i16::MAX);
        buf.extend_from_slice(&count.to_be_bytes());
        for cell in row.iter().take(usize::try_from(count).unwrap_or(0)) {
            match cell {
                None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(text) => {
                    let n = i32::try_from(text.len()).unwrap_or(i32::MAX);
                    buf.extend_from_slice(&n.to_be_bytes());
                    let take = usize::try_from(n).unwrap_or(0);
                    buf.extend_from_slice(text.as_bytes().get(..take).unwrap_or_default());
                }
            }
        }
    })
}

/// Encodes `RowDescription`, `DataRow`s, and `CommandComplete("SELECT N")` onto `out`.
pub fn encode_wire_select_result(
    columns: &[WireColumnDesc],
    rows: &[Vec<Option<String>>],
    include_row_description: bool,
    out: &mut Vec<u8>,
) -> Result<(), PgError> {
    if include_row_description {
        encode_wire_row_description(columns, out)?;
    }
    for row in rows {
        encode_wire_data_row(row, out)?;
    }
    let tag = format!("SELECT {}", rows.len());
    wire::message(out, b'C', |buf| {
        buf.extend_from_slice(tag.as_bytes());
        buf.push(0);
    })?;
    Ok(())
}

/// Encodes one Extended-protocol `Execute(portal, max_rows)` chunk matching `portal.rs::send_rows`
/// (`REL_19_0 PortalRunSelect`): emits `DataRow`s plus `PortalSuspended` (`b's'`) when
/// `max_rows > 0 && rows.len() == max_rows`, otherwise `CommandComplete("SELECT N")`.
pub fn encode_wire_portal_chunk(
    rows: &[Vec<Option<String>>],
    max_rows: i32,
    out: &mut Vec<u8>,
) -> Result<bool, PgError> {
    for row in rows {
        encode_wire_data_row(row, out)?;
    }
    let limit = usize::try_from(max_rows).ok().filter(|l| *l > 0);
    if let Some(lim) = limit
        && rows.len() == lim
    {
        out.extend_from_slice(&wire::PORTAL_SUSPENDED);
        return Ok(false);
    }
    let tag = format!("SELECT {}", rows.len());
    wire::message(out, b'C', |buf| {
        buf.extend_from_slice(tag.as_bytes());
        buf.push(0);
    })?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::catalog::TableRangeEpoch;
    use crate::reshard::Span;

    #[test]
    fn w49_2_completed_cache_deduplicates_and_evicts_bounded_fifo() {
        let mut cache = CompletedCache::new(2);
        let t1 = RemoteTxnId { origin: 1, seq: 1 };
        let t2 = RemoteTxnId { origin: 1, seq: 2 };
        let t3 = RemoteTxnId { origin: 1, seq: 3 };
        let r1 = RemotePgReply::Ok {
            leader_work_ns: 10,
            queue_wait_ns: 2,
        };
        let r2 = RemotePgReply::Ok {
            leader_work_ns: 20,
            queue_wait_ns: 3,
        };
        let r3 = RemotePgReply::Ok {
            leader_work_ns: 30,
            queue_wait_ns: 4,
        };
        cache.insert(t1, 7, r1.clone());
        cache.insert(t2, 8, r2.clone());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(t1, 7), Some(r1));
        cache.insert(t3, 9, r3.clone());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(t1, 7), None);
        assert_eq!(cache.get(t2, 8), Some(r2));
        assert_eq!(cache.get(t3, 9), Some(r3));
    }

    #[test]
    fn w49_2_remote_frame_roundtrips_with_route_fences() {
        let req = RemotePgRequest {
            txn_id: RemoteTxnId { origin: 2, seq: 42 },
            req_id: 9,
            database: "app".to_owned(),
            group: GroupId(3),
            role: "amphora".to_owned(),
            superuser: true,
            time_zone: "UTC".to_owned(),
            route_fences: vec![RouteFence {
                table_id: 16384,
                span: Span::new(100, 200).unwrap(),
                epoch: TableRangeEpoch {
                    version: 3,
                    conf_version: 1,
                },
            }],
            kind: RemoteReqKind::BeginAndExec {
                stmt: RemoteStmt::Simple {
                    sql: "UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 150"
                        .to_owned(),
                },
                isolation: RemoteIsolation::ReadCommitted,
                read_only: false,
            },
        };
        let frame = RemotePgFrame::Request {
            wire_id: 77,
            request: req.clone(),
        };
        let encoded = postcard::to_allocvec(&frame).unwrap();
        let decoded: RemotePgFrame = postcard::from_bytes(&encoded).unwrap();
        assert_eq!(decoded, frame);
    }

    #[test]
    fn w49_2_wire_select_result_roundtrips_rows_and_nulls() {
        let cols = vec![
            WireColumnDesc {
                name: "aid".to_owned(),
                table_oid: 16384,
                attnum: 1,
                type_oid: 23,
                type_len: 4,
                type_mod: -1,
                format: 0,
            },
            WireColumnDesc {
                name: "abalance".to_owned(),
                table_oid: 16384,
                attnum: 2,
                type_oid: 23,
                type_len: 4,
                type_mod: -1,
                format: 0,
            },
        ];
        let rows = vec![
            vec![Some("10".to_owned()), Some("500".to_owned())],
            vec![Some("75000".to_owned()), None],
        ];
        let mut wire = Vec::new();
        encode_wire_select_result(&cols, &rows, true, &mut wire).unwrap();
        let decoded = decode_wire_select_result(&wire).unwrap();
        assert_eq!(decoded.columns.len(), 2);
        assert_eq!(decoded.columns[0].name, "aid");
        assert_eq!(decoded.columns[1].name, "abalance");
        assert_eq!(decoded.rows, rows);
    }

    #[test]
    fn w49_4b_full_inbound_queue_never_drops_async_resolve() {
        let peer_hub = MuxPeerHub::start(
            1,
            &[],
            &crate::serve::Keys::plain(vec![0u8; 32]),
            Duration::from_secs(5),
            "w49-4b-unit",
            crate::serve::MuxHubPolicy {
                cut: None,
                log_target: TARGET,
                on_shed: None,
            },
        )
        .unwrap();
        let hub = RemotePgHub::new(
            NodeId(1),
            Duration::from_secs(5),
            2,
            crate::memory::process(),
            Weak::new(),
            peer_hub,
        );
        // Saturate the inbound worker queue to its exact `max_queue` bound (2) without spawning
        // inbound workers, simulating inbound SQL RPC backpressure saturation.
        {
            let mut guard = hub.workers.lock().unwrap();
            for seq in 0..guard.max_queue {
                guard.queue.push_back(Box::new(InboundJob {
                    from: 2,
                    wire_id: u64::try_from(seq + 1).unwrap(),
                    request: RemotePgRequest {
                        txn_id: RemoteTxnId {
                            origin: 2,
                            seq: u64::try_from(seq + 1).unwrap(),
                        },
                        req_id: 1,
                        database: "app".to_owned(),
                        group: GroupId(2),
                        role: "postgres".to_owned(),
                        superuser: true,
                        time_zone: "UTC".to_owned(),
                        route_fences: Vec::new(),
                        kind: RemoteReqKind::Rollback,
                    },
                    enqueued_at: Instant::now(),
                }));
            }
            assert_eq!(guard.queue.len(), guard.max_queue);
        }
        // Enqueueing an async resolve MUST NOT silently drop when the inbound queue is full.
        let sample_job = |seq: u64| AsyncResolveJob {
            database: "app".to_owned(),
            group: GroupId(2),
            pg_txn: PgIntentTxnId {
                coordinator: 1,
                epoch: 1,
                seq,
            },
            outcome: PgIntentOutcome::Committed,
            commit_ts: 42,
            finalize_anchor: true,
        };
        hub.enqueue_async_resolve(sample_job(1));
        assert_eq!(
            hub.xgroup_metrics().async_resolves_dispatched,
            1,
            "full inbound SQL worker queue must never silently drop enqueue_async_resolve jobs"
        );

        // Even when the dedicated resolve queue itself is saturated at `max_queue`,
        // `enqueue_async_resolve` must execute the bounded synchronous fallback instead of dropping.
        {
            let mut guard = hub.resolve_workers.lock().unwrap();
            while guard.queue.len() < guard.max_queue {
                guard.queue.push_back(sample_job(100));
            }
            assert_eq!(guard.queue.len(), guard.max_queue);
        }
        hub.enqueue_async_resolve(sample_job(2));
        let metrics = hub.xgroup_metrics();
        assert_eq!(metrics.async_resolves_dispatched, 2);
        assert_eq!(
            metrics.async_resolves_sync_fallback, 1,
            "saturated resolve queue must use bounded synchronous fallback, never drop silently"
        );

        // UNPROVEN #1: `decided_anchor_outcome` NEVER collapses `None` or `Staging` into `Aborted`.
        let txn = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 9,
        };
        assert!(decided_anchor_outcome(None, txn).is_err());
        assert!(
            decided_anchor_outcome(
                Some(PgAnchorStatus::Staging {
                    participants: vec![2, 3],
                    commit_ts: 99,
                }),
                txn,
            )
            .is_err()
        );
        assert_eq!(
            decided_anchor_outcome(Some(PgAnchorStatus::Committed { commit_ts: 99 }), txn).unwrap(),
            (PgIntentOutcome::Committed, 99)
        );
        assert_eq!(
            decided_anchor_outcome(Some(PgAnchorStatus::Aborted), txn).unwrap(),
            (PgIntentOutcome::Aborted, 0)
        );
        hub.shutdown();
    }

    #[test]
    fn w49_7_send_control_to_group_surfaces_non_not_leader_local_replies() {
        let peer_hub = MuxPeerHub::start(
            1,
            &[],
            &crate::serve::Keys::plain(vec![0u8; 32]),
            Duration::from_secs(5),
            "w49-7-r6-control-unit",
            crate::serve::MuxHubPolicy {
                cut: None,
                log_target: TARGET,
                on_shed: None,
            },
        )
        .unwrap();
        let hub = RemotePgHub::new(
            NodeId(1),
            Duration::from_secs(5),
            2,
            crate::memory::process(),
            Weak::new(),
            peer_hub,
        );
        let pg_txn = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 1,
        };
        let until = Instant::now() + Duration::from_secs(5);
        let kinds = [
            RemoteReqKind::QueryAnchor { pg_txn },
            RemoteReqKind::PreventAnchor {
                pg_txn,
                outcome: PgIntentOutcome::Aborted,
                commit_ts: 0,
            },
            RemoteReqKind::QueryIntentState {
                pg_txn,
                prevent_if_absent: false,
            },
            RemoteReqKind::ResolveIntent {
                pg_txn,
                outcome: PgIntentOutcome::Aborted,
                commit_ts: 0,
                finalize_anchor: false,
            },
            RemoteReqKind::ApplySchemaPhase {
                schema_version: 1,
                lease_horizon_hlc: 0,
                prior_lease_horizon_hlc: 0,
                ddl_sql: None,
            },
        ];
        for kind in kinds {
            let reply = hub
                .send_control_to_group("app", GroupId(2), kind, until)
                .expect("non-NotLeader local control reply must return Ok(reply), never 25006");
            match reply {
                RemotePgReply::PgError(werr) => {
                    assert_eq!(werr.code, ADMIN_SHUTDOWN.code());
                }
                other => panic!("expected PgError(57P01), got {other:?}"),
            }
        }
        assert!(!hub.wait_next_group_leader(GroupId(2), until));
        assert_eq!(
            hub.refreshed_remote_candidates(GroupId(2), &[NodeId(1), NodeId(3), NodeId(2)]),
            vec![NodeId(3), NodeId(2)]
        );
        assert!(!ObservedLeader::Unknown.leader_changed(2, 3));
        assert!(ObservedLeader::Unopened.leader_changed(2, 3));
        assert!(!ObservedLeader::Unopened.leader_changed(2, 0));
        assert!(!ObservedLeader::Known { term: 5, leader: 2 }.leader_changed(5, 2));
        assert!(ObservedLeader::Known { term: 5, leader: 2 }.leader_changed(6, 2));
        assert!(ObservedLeader::Known { term: 5, leader: 0 }.leader_changed(5, 3));
        hub.shutdown();
    }

    /// W49-8 (`AC-T1.14.8`): verifies `RemotePreparedCache` derives its bound from `PAGE_BYTES`,
    /// evicts strict LRU victims, distinguishes schema versions, and drains cleanly on bump.
    #[test]
    fn w49_8_prepared_cache_lru_and_schema_invalidation() {
        let mut cache = RemotePreparedCache::new(1);
        assert!(cache.max_entries >= 1);
        let cap = cache.max_entries;
        let mut first_name = String::new();
        for i in 0..cap {
            let key = PreparedCacheKey {
                schema_version: 1,
                sql: format!("SELECT {i}"),
                param_oids: vec![23],
            };
            let name = cache.allocate_name();
            if i == 0 {
                first_name = name.clone();
            }
            assert!(cache.insert(key, name).is_none());
        }
        // Touch entry 0 so entry 1 becomes LRU.
        let k0 = PreparedCacheKey {
            schema_version: 1,
            sql: "SELECT 0".to_owned(),
            param_oids: vec![23],
        };
        assert_eq!(cache.get(&k0).as_deref(), Some(first_name.as_str()));
        let k_extra = PreparedCacheKey {
            schema_version: 2,
            sql: "SELECT 0".to_owned(),
            param_oids: vec![23],
        };
        let extra_name = cache.allocate_name();
        let evicted = cache.insert(k_extra.clone(), extra_name.clone());
        assert!(evicted.is_some());
        assert_eq!(cache.entries.len(), cap);
        assert_eq!(cache.get(&k0).as_deref(), Some(first_name.as_str()));
        assert_eq!(cache.get(&k_extra).as_deref(), Some(extra_name.as_str()));
        let drained = cache.drain_all();
        assert_eq!(drained.len(), cap);
        assert!(cache.entries.is_empty());
    }

    #[test]
    fn w49_8b_b11_wait_next_group_leader_returns_immediately_for_non_member() {
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let rt = crate::postgres::runtime::PgRuntime::open(
            &dir.path().join("ctrl.db"),
            &budget,
            4,
            false,
        )
        .unwrap();
        let dbs = crate::postgres::databases::PgDatabases::standalone(rt, Duration::from_secs(5));
        let (next, _) = dbs
            .catalog()
            .begin_create("app", "postgres", NodeId(1), None)
            .unwrap();
        let cat = next.finish_create("app", 1).unwrap();
        let app_group = cat.databases.get("app").unwrap().home;
        dbs.set_catalog(Arc::new(cat));

        let peer_hub = MuxPeerHub::start(
            99,
            &[],
            &crate::serve::Keys::plain(vec![0u8; 32]),
            Duration::from_secs(5),
            "w49-8b-b11-unit",
            crate::serve::MuxHubPolicy {
                cut: None,
                log_target: TARGET,
                on_shed: None,
            },
        )
        .unwrap();
        let hub = RemotePgHub::new(
            NodeId(99),
            Duration::from_secs(5),
            2,
            budget,
            Arc::downgrade(&dbs),
            peer_hub,
        );
        let until = Instant::now() + Duration::from_secs(5);
        assert!(
            !hub.wait_next_group_leader_after(app_group, ObservedLeader::Unknown, until),
            "non-member node must not wait for a local runtime that can never appear"
        );
        hub.shutdown();
    }
}
