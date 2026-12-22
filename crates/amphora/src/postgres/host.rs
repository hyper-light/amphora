//! Pure sans-IO PostgreSQL database group reconciler, durable control-group catalog persistence
//! (`__amphora_pg_databases`), and dedicated event-driven [`GroupHost`] thread (`R48 §4.1–4.4`,
//! `CLAUDE.md §9`).
//!
//! All non-control database files live under `<data_dir>/pg/<group_id>/` (never database-name
//! paths), share the node's single `postgres-raft.log` (`SharedPgLog`) and single `MuxPeerHub`
//! (`ZERO` additional sender threads or sockets), and isolate failures per group (`GroupId(2+)`
//! failure refuses `57P03` only on that database without fencing the daemon).

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZero, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use amphora_api::Refusal;
use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};
use amphora_engine::{LimboError, Numeric, Value};
use anyhow::{Context as _, anyhow};

use crate::memory::Budget;
use crate::postgres::catalog::{
    ADMIN_SHUTDOWN, AbortSchemaJobArgs, ActivateEscrowGrantArgs, AdvanceSchemaJobArgs,
    BeginSqlReshardArgs, CONTROL_GROUP_ID, CatalogError, CommitSchemaStepArgs, DatabaseRow,
    DatabaseState, DropMemberReport, DropStart, EscrowGrant, EscrowGrantState, EscrowIntType,
    EscrowKey, FIRST_USER_GROUP_ID, FinishSchemaJobArgs, GlobalUniqueIndexSpec,
    GrantSchemaLeaseArgs, KeyMap, OnlineDdlSpec, PgCatalog, RangeBackfillProgress,
    RecordBackfillCursorArgs, ReshardJobPhase, SqlReshardJob, SqlReshardProgressUpdate,
    choose_initial_lead,
};
use crate::postgres::databases::{
    PgDatabase, PgDatabases, ReshardDriverGuard, ReshardHookAction, ReshardPhaseEvent,
};
use crate::postgres::execute::Database as PgExecDatabase;
use crate::postgres::ranges::{
    KeyValue, PostFoldEvaluation, encode_unique_key, evaluate_post_fold_delta, hex_encode_lower,
    key_value_from_pg_text, split_escrow_allowance, unique_index_id, unique_index_key,
    unique_key_owner_group_from_groups, unique_key_slot,
};
use crate::postgres::remote::{
    ApplySchemaPhaseArgs, BackfillBatchAction, BackfillBatchArgs, EscrowDeletePartArgs,
    EscrowFenceReadArgs, EscrowFoldArgs, EscrowInspectRowArgs, EscrowInstallPartArgs, ExportCell,
    ExportRow, RemotePgHub, ReshardExportChunkArgs, ReshardFenceControlOp, ReshardImportChunkArgs,
    ReshardPrepareTargetArgs, ReshardSweepChunkArgs, ReshardTableInfo, UniqueKeyOp,
};
use crate::postgres::runtime::{PgRuntime, ReplicatedPgGroupOpen};
use crate::postgres::wire::{PgError, SqlState};
use crate::replication::bounded_clock::{BoundedClock, TimeInterval};
use crate::replication::readsets::LogicalReadSet;
use crate::replication::{
    ActivePgIntentSummary, AppliedReadPoint, PgIntentConflict, Prepared as ReplicatedPrepared,
    RangeFenceOp, ReplicaHandle, SNAPSHOT_CHUNK_TARGET_BYTES, advance_hlc_ns,
};
use crate::reshard::directory::{Change, Proposal};
use crate::reshard::plan::cut;
use crate::reshard::{GroupId, NodeId, OpId, Pos, Span};
use crate::schema_f1::{
    BackfillContext, BackfillCursor, BackfillPaceBudget, BackfillResume, BackfillTarget,
    ForegroundPressure, InstallOutcome, JobGoal, LeaseClock, LeaseGrant, RevertReason, ScanEnd,
    SchemaCoordinator, SchemaElementKind, SchemaElementState, SchemaJob, SchemaRefusal,
    SchemaStore, SnapshotRow, StepOutcome, StorageFence, TableSchema,
};
use crate::serve::MuxPeerHub;
use hyper_durable::Point;

const TARGET: &str = "amphora.postgres.host";

/// Reserved internal table inside control group `postgres` (`GroupId(1)`) storing the authoritative
/// [`PgCatalog`] snapshot. Protected from user SQL by `refuse_reserved_amphora_names`.
pub(crate) const CATALOG_TABLE_NAME: &str = "__amphora_pg_databases";

const CREATE_CATALOG_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_pg_databases (\
    singleton INTEGER PRIMARY KEY, \
    epoch BIGINT NOT NULL, \
    next_group_id BIGINT NOT NULL, \
    next_db_oid BIGINT NOT NULL, \
    next_op BIGINT NOT NULL, \
    payload BYTEA NOT NULL\
)";

const TABLE_EXISTS_SQL: &str =
    "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_pg_databases'";

const SELECT_CATALOG_SQL: &str = "SELECT payload FROM __amphora_pg_databases WHERE singleton = 1";

const UPSERT_CATALOG_SQL: &str = "INSERT INTO __amphora_pg_databases \
    (singleton, epoch, next_group_id, next_db_oid, next_op, payload) \
    VALUES (1, ?1, ?2, ?3, ?4, ?5) \
    ON CONFLICT(singleton) DO UPDATE SET \
        epoch = excluded.epoch, \
        next_group_id = excluded.next_group_id, \
        next_db_oid = excluded.next_db_oid, \
        next_op = excluded.next_op, \
        payload = excluded.payload";

/// Desired group specification emitted by [`reconcile`] (`R48 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupSpec {
    pub group: GroupId,
    pub database: String,
    pub row: Arc<DatabaseRow>,
}

/// Explicit hand-over gating state for a group leader (`R48 §4.6`, `no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferGate {
    /// Eligible to dispatch `TransferLeader` for the desired target right now.
    Ready,
    /// A transfer attempt for `(term, target)` is currently in flight, waiting out derived
    /// backoff, or waiting for `has_pending_conf()` to apply.
    Suppressed { term: u64, target: NodeId },
    /// Derived retry budget for `(term, target)` is exhausted until term, catalog target, or
    /// `target`'s `live_voters` membership changes; `Creating` converges via `Seen::Created`.
    Exhausted { term: u64, target: NodeId },
}

/// Derived finite leader-transfer attempt budget for one `(group, term, target)` tuple
/// (`no-picked-constants`, `CLAUDE.md §2`): binary exponential backoff rooted in Raft's live
/// `election_timeout` (`election_tick * pace.period()`, Ongaro §3.10) bounded so worst-case
/// hand-over attempts plus backoff fit within half the configured operation `deadline`, leaving
/// the remaining half for quorum convergence (`Creating -> Ready` fallback or client writes).
#[must_use]
pub fn transfer_retry_budget(election_timeout: Duration, deadline: Duration) -> u32 {
    let unit = election_timeout.as_nanos();
    let budget = deadline.as_nanos().checked_div(2).unwrap_or(0);
    if unit == 0 || budget <= unit {
        return 1;
    }
    let mut attempts: u32 = 1;
    let mut backoff_units: u128 = 1;
    let mut total_units: u128 = 1;
    while attempts < u32::MAX {
        let Some(step) = backoff_units.checked_add(1) else {
            break;
        };
        let Some(next_total) = total_units.checked_add(step) else {
            break;
        };
        let Some(next_ns) = next_total.checked_mul(unit) else {
            break;
        };
        if next_ns > budget {
            break;
        }
        attempts = attempts.saturating_add(1);
        total_units = next_total;
        backoff_units = backoff_units.saturating_mul(2);
    }
    attempts
}

/// Derived write-serving backoff gap after `failed_attempts` (`>= 1`) settled without leadership
/// moving: `election_timeout * 2^(failed_attempts - 1)`, capped at `deadline / 2`
/// (`no-picked-constants`, `fail-safely`).
#[must_use]
pub fn transfer_backoff(
    election_timeout: Duration,
    deadline: Duration,
    failed_attempts: u32,
) -> Duration {
    let shift = failed_attempts.saturating_sub(1).min(31);
    let mult = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let cap = deadline.checked_div(2).unwrap_or(Duration::ZERO);
    election_timeout.saturating_mul(mult).min(cap)
}

/// Explicit leadership observation for an open non-control PostgreSQL database group (`R48 §4.6`,
/// `no-implicit-states`): transfer actions exist only while this node leads the group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupLeadership {
    Follower,
    Leader {
        node: NodeId,
        term: u64,
        /// Live voters of this group as observed by its Raft leader (`ReplicaHandle::live_voters`).
        live_voters: Vec<NodeId>,
        /// Explicit transfer-retry gate for `(term, target)`.
        transfer: TransferGate,
    },
}

/// Local node state for one non-control PostgreSQL database group (`R48 §4.2`, `no-implicit-states`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Held {
    /// Group is currently open on this node.
    Open {
        database: String,
        sessions: usize,
        leadership: GroupLeadership,
        committed: bool,
        reported_clear_op: Option<u64>,
        /// `true` while any xgroup/PG intent remains unresolved on this replica (B8 Invariant #3).
        has_active_intents: bool,
    },
    /// Group ended/fenced on this node; isolated to this database (`57P03`).
    Failed {
        database: String,
        reason: String,
        recovery_tried: bool,
        reported_clear_op: Option<u64>,
    },
    /// On-disk `<data_dir>/pg/<group>/` directory or `SharedPgLog` entry with no open replica.
    Stale {
        reported_clear_op: Option<u64>,
        /// `true` when on-disk `__amphora_pg_intents` still holds unresolved intents (S1 / B8 #3).
        has_active_intents: bool,
    },
    /// This node already reported `DropClear` for `Dropping { op, force: false }` with no open group.
    Cleared { op: u64 },
    /// This node already closed, removed files & WAL group, and reported `DropRemoved` for `op`.
    Dropped { op: u64 },
}

/// Lifecycle observation reported back to control group `postgres` (`GroupId(1)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    /// New group elected & committed its first entry (`Creating { op } -> Ready`).
    Created {
        database: String,
        group: GroupId,
        op: u64,
    },
    /// Non-`FORCE` drop observed active sessions (`Dropping -> Ready`, `55006`).
    DropInUse {
        database: String,
        group: GroupId,
        op: u64,
        sessions: usize,
    },
    /// Non-`FORCE` drop observed zero active sessions on this member (logins already blocked).
    DropClear {
        database: String,
        group: GroupId,
        op: u64,
    },
    /// Confirmed/`FORCE` drop finished closing replica and deleting files + WAL group on this member.
    DropRemoved {
        database: String,
        group: GroupId,
        op: u64,
    },
}

/// Pure host action emitted by [`reconcile`] (`R48 §4.2`, `§4.6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostAction {
    Open(GroupSpec),
    Close(GroupId),
    Remove(GroupId),
    Report(Seen),
    TransferLeader { group: GroupId, target: NodeId },
}

/// Resolves the desired Raft leader [`NodeId`] for `group` within `row`: `row.lead` for the
/// database's home group, or the first matching [`crate::postgres::catalog::TableRanges::leader_of`]
/// entry in `row.ranges`, falling back to `row.lead` for `local_holders` (`AC-T1.14.3`).
#[must_use]
pub fn desired_group_lead(row: &DatabaseRow, group: GroupId) -> NodeId {
    if group == row.home {
        return row.lead;
    }
    for table in row.ranges.tables.values() {
        if let Some(lead) = table.leader_of(group) {
            return lead;
        }
    }
    row.lead
}

/// Pure sans-IO reconciler (`R48 §4.2`, `AC-T1.14.3`, `CLAUDE.md §9`): same `(want, have)` always
/// produces the exact same ordered list of [`HostAction`]s with zero I/O or hidden state.
///
/// Reconciles ALL distinct non-control physical groups referenced by each database
/// (`{row.home} ∪ row.ranges.all_groups() ∪ row.local_holders`) while staying 100% idle/unchanged
/// when every database satisfies `is_home_only()`.
///
/// Emits `Close` / `Remove` actions (for absent and confirmed/`FORCE`-dropping groups) BEFORE any
/// `Open` actions so freed `SharedPgLog` group slots, file descriptors, and memory are reclaimed
/// before opening replacement databases (`safe-to-rerun`).
#[must_use]
pub fn reconcile(want: &PgCatalog, have: &BTreeMap<GroupId, Held>) -> Vec<HostAction> {
    let mut actions = Vec::new();
    let mut wanted: BTreeMap<GroupId, &Arc<DatabaseRow>> = BTreeMap::new();
    for row in want.databases.values() {
        if row.home != CONTROL_GROUP_ID {
            wanted.insert(row.home, row);
        }
        if !row.is_home_only() {
            for group in row.ranges.all_groups() {
                if group != CONTROL_GROUP_ID && group != row.home {
                    wanted.entry(group).or_insert(row);
                }
            }
            for &group in &row.local_holders {
                if group != CONTROL_GROUP_ID && group != row.home {
                    wanted.entry(group).or_insert(row);
                }
            }
        }
    }

    // Pass 1: any non-control group present locally on disk/WAL or open that is absent from `want`
    // (and not reserved in `want.reserved_groups`) was dropped or retired (including while this
    // member was stopped); close and remove all local traces first so its shared WAL slot and
    // descriptors are reclaimed before any `Open`.
    //
    // B8 Invariant #3 (`AC-T1.14.6`): NEVER close or remove a physical group while any xgroup/PG
    // intent remains unresolved on this replica.
    for (&group, held) in have {
        if group == CONTROL_GROUP_ID
            || wanted.contains_key(&group)
            || want.reserved_groups.contains_key(&group)
        {
            continue;
        }
        match held {
            Held::Open {
                has_active_intents: true,
                ..
            }
            | Held::Stale {
                has_active_intents: true,
                ..
            } => {}
            Held::Open {
                has_active_intents: false,
                ..
            } => {
                actions.push(HostAction::Close(group));
                actions.push(HostAction::Remove(group));
            }
            Held::Failed { .. }
            | Held::Stale {
                has_active_intents: false,
                ..
            } => {
                actions.push(HostAction::Remove(group));
            }
            Held::Cleared { .. } | Held::Dropped { .. } => {}
        }
    }

    // Pass 2: confirmed / `FORCE`-dropping groups close and remove BEFORE any `Open`.
    for (&group, row) in &wanted {
        let DatabaseState::Dropping { op, force: true } = row.state else {
            continue;
        };
        let is_home = group == row.home;
        let held = have.get(&group);
        match held {
            Some(Held::Open { .. }) => {
                actions.push(HostAction::Close(group));
                actions.push(HostAction::Remove(group));
                if is_home {
                    actions.push(HostAction::Report(Seen::DropRemoved {
                        database: row.name.clone(),
                        group,
                        op,
                    }));
                }
            }
            Some(Held::Failed { .. } | Held::Stale { .. }) => {
                actions.push(HostAction::Remove(group));
                if is_home {
                    actions.push(HostAction::Report(Seen::DropRemoved {
                        database: row.name.clone(),
                        group,
                        op,
                    }));
                }
            }
            Some(Held::Dropped { op: done }) if *done == op => {}
            None | Some(Held::Cleared { .. } | Held::Dropped { .. }) => {
                if is_home {
                    actions.push(HostAction::Report(Seen::DropRemoved {
                        database: row.name.clone(),
                        group,
                        op,
                    }));
                }
            }
        }
    }

    // Pass 3: open/reconcile `Creating`, `Ready`, and non-`FORCE` `Dropping` groups.
    for (&group, row) in &wanted {
        let is_home = group == row.home;
        let target_lead = desired_group_lead(row, group);
        let held = have.get(&group);
        match row.state {
            DatabaseState::Creating { op } => match held {
                None | Some(Held::Stale { .. } | Held::Cleared { .. } | Held::Dropped { .. }) => {
                    actions.push(HostAction::Open(GroupSpec {
                        group,
                        database: row.name.clone(),
                        row: Arc::clone(row),
                    }));
                }
                Some(Held::Failed {
                    recovery_tried: false,
                    ..
                }) => {
                    actions.push(HostAction::Open(GroupSpec {
                        group,
                        database: row.name.clone(),
                        row: Arc::clone(row),
                    }));
                }
                Some(Held::Failed {
                    recovery_tried: true,
                    ..
                }) => {}
                Some(Held::Open {
                    leadership:
                        GroupLeadership::Leader {
                            node,
                            term,
                            live_voters,
                            transfer,
                        },
                    committed: true,
                    ..
                }) => {
                    if target_lead == *node
                        || !live_voters.contains(&target_lead)
                        || *transfer
                            == (TransferGate::Exhausted {
                                term: *term,
                                target: target_lead,
                            })
                    {
                        if is_home {
                            actions.push(HostAction::Report(Seen::Created {
                                database: row.name.clone(),
                                group,
                                op,
                            }));
                        }
                    } else if *transfer
                        != (TransferGate::Suppressed {
                            term: *term,
                            target: target_lead,
                        })
                    {
                        actions.push(HostAction::TransferLeader {
                            group,
                            target: target_lead,
                        });
                    }
                }
                Some(Held::Open { .. }) => {}
            },
            DatabaseState::Ready => match held {
                None | Some(Held::Stale { .. } | Held::Cleared { .. } | Held::Dropped { .. }) => {
                    actions.push(HostAction::Open(GroupSpec {
                        group,
                        database: row.name.clone(),
                        row: Arc::clone(row),
                    }));
                }
                Some(Held::Failed {
                    recovery_tried: false,
                    ..
                }) => {
                    actions.push(HostAction::Open(GroupSpec {
                        group,
                        database: row.name.clone(),
                        row: Arc::clone(row),
                    }));
                }
                Some(Held::Open {
                    leadership:
                        GroupLeadership::Leader {
                            node,
                            term,
                            live_voters,
                            transfer,
                        },
                    ..
                }) => {
                    if target_lead != *node
                        && live_voters.contains(&target_lead)
                        && *transfer
                            != (TransferGate::Suppressed {
                                term: *term,
                                target: target_lead,
                            })
                        && *transfer
                            != (TransferGate::Exhausted {
                                term: *term,
                                target: target_lead,
                            })
                    {
                        actions.push(HostAction::TransferLeader {
                            group,
                            target: target_lead,
                        });
                    }
                }
                Some(
                    Held::Open {
                        leadership: GroupLeadership::Follower,
                        ..
                    }
                    | Held::Failed {
                        recovery_tried: true,
                        ..
                    },
                ) => {}
            },
            DatabaseState::Dropping { op, force: false } => {
                if !is_home {
                    continue;
                }
                match held {
                    Some(Held::Open {
                        sessions,
                        reported_clear_op,
                        ..
                    }) => {
                        if *sessions > 0 {
                            actions.push(HostAction::Report(Seen::DropInUse {
                                database: row.name.clone(),
                                group,
                                op,
                                sessions: *sessions,
                            }));
                        } else if *reported_clear_op != Some(op) {
                            actions.push(HostAction::Report(Seen::DropClear {
                                database: row.name.clone(),
                                group,
                                op,
                            }));
                        }
                    }
                    Some(
                        Held::Failed {
                            reported_clear_op, ..
                        }
                        | Held::Stale {
                            reported_clear_op, ..
                        },
                    ) => {
                        if *reported_clear_op != Some(op) {
                            actions.push(HostAction::Report(Seen::DropClear {
                                database: row.name.clone(),
                                group,
                                op,
                            }));
                        }
                    }
                    Some(Held::Cleared { op: done }) if *done == op => {}
                    None | Some(Held::Cleared { .. } | Held::Dropped { .. }) => {
                        actions.push(HostAction::Report(Seen::DropClear {
                            database: row.name.clone(),
                            group,
                            op,
                        }));
                    }
                }
            }
            DatabaseState::Dropping { force: true, .. } => {}
        }
    }

    actions
}

/// Group-named storage directory `<data_dir>/pg/<group_id>/` (`R48 §4.1`).
#[must_use]
pub fn group_dir(data_dir: &Path, group: GroupId) -> PathBuf {
    data_dir.join("pg").join(group.0.to_string())
}

/// Group-named database file path `<data_dir>/pg/<group_id>/db` (`R48 §4.1`).
#[must_use]
pub fn group_db_path(data_dir: &Path, group: GroupId) -> PathBuf {
    group_dir(data_dir, group).join("db")
}

/// Pure catalog transition outcome for [`mutate_persisted_catalog`].
pub(crate) enum CatalogStep<T> {
    NoOp(T),
    Write(PgCatalog, T),
}

/// Failure during a durable control-group catalog mutation.
#[derive(Debug)]
pub(crate) enum CatalogMutationError {
    Catalog(CatalogError),
    Engine(String),
    Timeout,
}

impl CatalogMutationError {
    #[must_use]
    pub(crate) fn to_pg_error(&self) -> PgError {
        match self {
            Self::Catalog(err) => err.to_pg_error(),
            Self::Engine(msg) => PgError::error(SqlState::INTERNAL_ERROR, msg.clone()),
            Self::Timeout => PgError::error(
                SqlState::new("57014"),
                "database catalog operation timed out waiting for consensus",
            ),
        }
    }
}

fn query_rows(
    conn: &Arc<amphora_engine::Connection>,
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Vec<Value>>, LimboError> {
    let mut stmt = conn.prepare(sql)?;
    for (idx, val) in binds.iter().enumerate() {
        let pos = idx
            .checked_add(1)
            .and_then(NonZero::new)
            .ok_or_else(|| LimboError::InternalError("bind index overflow".to_owned()))?;
        stmt.bind_at(pos, val.clone())?;
    }
    stmt.run_collect_rows()
}

fn read_catalog_on_conn(
    conn: &Arc<amphora_engine::Connection>,
    default_lead: NodeId,
) -> Result<(bool, PgCatalog), String> {
    let exists = query_rows(conn, TABLE_EXISTS_SQL, &[])
        .map_err(|e| format!("probing __amphora_pg_databases: {e}"))?;
    if exists.is_empty() {
        return Ok((false, PgCatalog::initial(default_lead)));
    }
    let rows = query_rows(conn, SELECT_CATALOG_SQL, &[])
        .map_err(|e| format!("reading __amphora_pg_databases: {e}"))?;
    let Some(first) = rows.first() else {
        return Ok((true, PgCatalog::initial(default_lead)));
    };
    let Some(Value::Blob(bytes)) = first.first() else {
        return Err("__amphora_pg_databases payload column is not BLOB".to_owned());
    };
    let catalog =
        PgCatalog::decode(bytes).map_err(|e| format!("decoding __amphora_pg_databases: {e}"))?;
    Ok((true, catalog))
}

fn write_catalog_on_conn(
    conn: &Arc<amphora_engine::Connection>,
    table_exists: bool,
    catalog: &PgCatalog,
) -> Result<(), String> {
    if !table_exists {
        conn.execute(CREATE_CATALOG_TABLE_SQL)
            .map_err(|e| format!("creating __amphora_pg_databases: {e}"))?;
    }
    let payload = catalog
        .encode()
        .map_err(|e| format!("encoding PgCatalog: {e}"))?;
    let binds = [
        Value::Numeric(Numeric::Integer(
            i64::try_from(catalog.epoch).map_err(|_| "catalog epoch exceeds i64".to_owned())?,
        )),
        Value::Numeric(Numeric::Integer(
            i64::try_from(catalog.next_group_id)
                .map_err(|_| "catalog next_group_id exceeds i64".to_owned())?,
        )),
        Value::Numeric(Numeric::Integer(i64::from(catalog.next_db_oid))),
        Value::Numeric(Numeric::Integer(
            i64::try_from(catalog.next_op).map_err(|_| "catalog next_op exceeds i64".to_owned())?,
        )),
        Value::Blob(payload),
    ];
    let _ = query_rows(conn, UPSERT_CATALOG_SQL, &binds)
        .map_err(|e| format!("writing __amphora_pg_databases: {e}"))?;
    Ok(())
}

/// Reads the currently committed [`PgCatalog`] from control group `postgres` (`GroupId(1)`).
pub(crate) fn load_persisted_catalog(
    db: &PgExecDatabase,
    default_lead: NodeId,
) -> anyhow::Result<PgCatalog> {
    if !db
        .has_table(CATALOG_TABLE_NAME)
        .map_err(|e| anyhow!("probing {CATALOG_TABLE_NAME} schema presence: {e}"))?
    {
        return Ok(PgCatalog::initial(default_lead));
    }
    let conn = db
        .connect()
        .map_err(|e| anyhow!("connecting to control database for catalog load: {e}"))?;
    let (_, catalog) = read_catalog_on_conn(&conn, default_lead).map_err(|e| anyhow!("{e}"))?;
    Ok(catalog)
}

/// Atomically reads, transforms, and durably commits [`PgCatalog`] to control group `postgres`
/// (`GroupId(1)`): via Raft `propose_pg_prepared_sync` (leader OR follower) in replicated mode, or
/// a serialized Versioned transaction in standalone mode (`CLAUDE.md §8`, `safe-to-rerun`).
pub(crate) fn mutate_persisted_catalog<T, F>(
    databases: &PgDatabases,
    until: Instant,
    f: F,
) -> Result<(PgCatalog, T), CatalogMutationError>
where
    F: Fn(&PgCatalog) -> Result<CatalogStep<T>, CatalogError>,
{
    let control = databases.control();
    let default_lead = databases.default_lead();
    if let Some(replica) = &control.home().replica {
        mutate_replicated_catalog(databases, replica, default_lead, until, f)
    } else {
        mutate_standalone_catalog(databases, default_lead, f)
    }
}

fn mutate_standalone_catalog<T, F>(
    databases: &PgDatabases,
    default_lead: NodeId,
    f: F,
) -> Result<(PgCatalog, T), CatalogMutationError>
where
    F: Fn(&PgCatalog) -> Result<CatalogStep<T>, CatalogError>,
{
    let _guard = databases.lock_standalone_catalog();
    let conn = databases
        .control()
        .home()
        .db
        .connect()
        .map_err(|e| CatalogMutationError::Engine(format!("control DB connect: {e}")))?;
    conn.execute("BEGIN")
        .map_err(|e| CatalogMutationError::Engine(format!("control DB BEGIN: {e}")))?;
    let outcome = (|| -> Result<(PgCatalog, T, bool), CatalogMutationError> {
        let (exists, current) =
            read_catalog_on_conn(&conn, default_lead).map_err(CatalogMutationError::Engine)?;
        match f(&current).map_err(CatalogMutationError::Catalog)? {
            CatalogStep::NoOp(val) => Ok((current, val, false)),
            CatalogStep::Write(next, val) => {
                write_catalog_on_conn(&conn, exists, &next)
                    .map_err(CatalogMutationError::Engine)?;
                Ok((next, val, true))
            }
        }
    })();
    match outcome {
        Ok((catalog, val, wrote)) => {
            if wrote {
                if let Err(err) = conn.execute("COMMIT") {
                    let _ = conn.execute("ROLLBACK");
                    return Err(CatalogMutationError::Engine(format!(
                        "control DB COMMIT: {err}"
                    )));
                }
                databases.set_catalog(Arc::new(catalog.clone()));
                databases.wake_host();
            } else {
                let _ = conn.execute("ROLLBACK");
            }
            Ok((catalog, val))
        }
        Err(err) => {
            let _ = conn.execute("ROLLBACK");
            Err(err)
        }
    }
}

fn mutate_replicated_catalog<T, F>(
    databases: &PgDatabases,
    replica: &crate::replication::ReplicaHandle,
    default_lead: NodeId,
    until: Instant,
    f: F,
) -> Result<(PgCatalog, T), CatalogMutationError>
where
    F: Fn(&PgCatalog) -> Result<CatalogStep<T>, CatalogError>,
{
    let published = replica.published_read_point();
    loop {
        if Instant::now() >= until {
            return Err(CatalogMutationError::Timeout);
        }
        match replica.read_index_pg(until) {
            Ok(_) => {}
            Err(Refusal::Timeout) => return Err(CatalogMutationError::Timeout),
            Err(Refusal::NotLeader { .. } | Refusal::Unavailable(_)) => {
                let past = replica
                    .status()
                    .map_or(0, |st| if st.leader == 0 { 0 } else { st.term });
                if replica.wait_leader(past, until).is_err() {
                    return Err(CatalogMutationError::Timeout);
                }
                continue;
            }
            Err(err) => {
                return Err(CatalogMutationError::Engine(format!(
                    "control group ReadIndex failed: {err}"
                )));
            }
        }

        let conn = databases
            .control()
            .home()
            .db
            .connect()
            .map_err(|e| CatalogMutationError::Engine(format!("control DB connect: {e}")))?;
        let Some(storage) = conn.versioned_storage() else {
            return Err(CatalogMutationError::Engine(
                "control database missing versioned storage".to_owned(),
            ));
        };

        // Pin speculative capture at the replica's current published point (same pattern as
        // `Executor::open_capture`), retrying if the published point moved underneath us.
        let mut refused_point = None;
        let (at, orig_schema_cookie, _active_overlay) = loop {
            if Instant::now() >= until {
                return Err(CatalogMutationError::Timeout);
            }
            let (at, _) = published.load();
            if refused_point == Some(at) {
                break (at, 0u32, None);
            }
            let orig_schema_cookie = storage.schema_cookie();
            match conn.begin_speculative_at(None, at.gen_id, at.mvcc_ts) {
                Ok(Some(ov)) => break (at, orig_schema_cookie, Some(ov)),
                Ok(None) => {
                    refused_point = Some(at);
                }
                Err(err) => {
                    return Err(CatalogMutationError::Engine(format!(
                        "control DB speculative pin: {err}"
                    )));
                }
            }
        };
        if _active_overlay.is_none() {
            continue;
        }

        let step = (|| -> Result<(bool, PgCatalog, CatalogStep<T>), CatalogMutationError> {
            let (exists, current) =
                read_catalog_on_conn(&conn, default_lead).map_err(CatalogMutationError::Engine)?;
            let step = f(&current).map_err(CatalogMutationError::Catalog)?;
            if let CatalogStep::Write(ref next, _) = step {
                write_catalog_on_conn(&conn, exists, next).map_err(CatalogMutationError::Engine)?;
            }
            Ok((exists, current, step))
        })();

        let (_exists, current, step) = match step {
            Ok(v) => v,
            Err(err) => {
                let _ = conn.abort_speculative();
                return Err(err);
            }
        };

        let (next, val) = match step {
            CatalogStep::NoOp(val) => {
                let _ = conn.abort_speculative();
                databases.set_catalog(Arc::new(current.clone()));
                return Ok((current, val));
            }
            CatalogStep::Write(next, val) => (next, val),
        };

        let speculative_schema = conn.current_schema();
        let mut resolved = match conn.finish_speculative() {
            Ok(resolved) => resolved,
            Err(err) => {
                let _ = conn.abort_speculative();
                return Err(CatalogMutationError::Engine(format!(
                    "control DB finish_speculative: {err}"
                )));
            }
        };
        if let Err(err) =
            crate::db::Db::append_missing_made_tree_orders(&speculative_schema, &mut resolved.ops)
        {
            return Err(CatalogMutationError::Engine(format!(
                "encoding tree orders for control catalog DDL: {err}"
            )));
        }
        let read_set = LogicalReadSet::from(&resolved.read_set);
        let prepared = ReplicatedPrepared::from_resolved_pg(
            Point {
                index: at.applied_index,
                term: at.applied_term,
            },
            orig_schema_cookie,
            Vec::new(),
            (at.applied_index, resolved, read_set),
        )
        .map_err(|e| CatalogMutationError::Engine(format!("preparing catalog proposal: {e}")))?;

        match replica.propose_pg_prepared_sync(prepared, 0, until) {
            Ok(_) => {
                databases.set_catalog(Arc::new(next.clone()));
                databases.wake_host();
                return Ok((next, val));
            }
            Err(Refusal::Conflict { .. } | Refusal::Serialization { .. }) => {
                // Concurrent catalog write or control-group commit advanced `applied_index`:
                // re-read linearizably (`read_index_pg`) and re-evaluate `f`.
                continue;
            }
            Err(Refusal::NotLeader { .. } | Refusal::Unavailable(_)) => {
                let past = replica
                    .status()
                    .map_or(0, |st| if st.leader == 0 { 0 } else { st.term });
                if replica.wait_leader(past, until).is_err() {
                    return Err(CatalogMutationError::Timeout);
                }
                continue;
            }
            Err(Refusal::Timeout) => return Err(CatalogMutationError::Timeout),
            Err(err) => {
                return Err(CatalogMutationError::Engine(format!(
                    "proposing control catalog update: {err}"
                )));
            }
        }
    }
}

/// Durably commits a [`PgCatalog`] mutation through Group 1 (`__amphora_pg_databases`) and wakes
/// [`GroupHost`] so every node reconciles immediately (`AC-T1.14.3`).
pub fn commit_catalog_update<T, F>(
    databases: &PgDatabases,
    until: Instant,
    f: F,
) -> Result<(PgCatalog, T), PgError>
where
    F: Fn(&PgCatalog) -> Result<Option<(PgCatalog, T)>, CatalogError>,
{
    mutate_persisted_catalog(databases, until, |cat| match f(cat)? {
        Some((next, val)) => Ok(CatalogStep::Write(next, Some(val))),
        None => Ok(CatalogStep::NoOp(None)),
    })
    .map_err(|e| e.to_pg_error())
    .and_then(|(cat, opt)| {
        let val = opt.ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "catalog update returned no result",
            )
        })?;
        Ok((cat, val))
    })
}

/// Durably records `group` in `database`'s `DatabaseRow::local_holders` via
/// [`PgCatalog::add_local_holder`] BEFORE acknowledging a first `KeyMap::Local` write to a
/// non-home group (`AC-T1.14.3`, `safe-to-rerun`).
pub(crate) fn ensure_local_holder_durable(
    databases: &PgDatabases,
    database: &str,
    group: GroupId,
    until: Instant,
) -> Result<(), PgError> {
    let max_groups = databases.shared_log_capacity();
    let res = mutate_persisted_catalog(databases, until, |cat| {
        if let Some(row) = cat.databases.get(database) {
            if row.ranges.draining_local_holders.contains(&group) {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "group {} is draining KeyMap::Local rows; route local writes to home",
                        group.0
                    ),
                });
            }
            if group == row.home || row.local_holders.contains(&group) {
                return Ok(CatalogStep::NoOp(()));
            }
        }
        let next = cat.add_local_holder(database, group, max_groups)?;
        Ok(CatalogStep::Write(next, ()))
    });
    match res {
        Ok(_) => Ok(()),
        Err(CatalogMutationError::Catalog(CatalogError::InvalidRange { reason }))
            if reason.contains("draining KeyMap::Local") =>
        {
            Err(PgError::error(SqlState::new("40001"), reason)
                .with_detail(crate::replication::STALE_RANGE_WHAT))
        }
        Err(e) => Err(e.to_pg_error()),
    }
}

/// Explicit ownership-claim mode for [`drive_sql_reshard_job`] (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReshardDriverClaim {
    /// Non-blocking claim for background `HostRunner` failover recovery: skip if already active.
    TryOnce,
    /// Event-driven blocking claim for explicit `resume_sql_reshard` / `trigger_range_*`: wait
    /// on `PgDatabases`'s driver `Condvar` until any stopping driver drops its guard.
    WaitUntil,
}

/// Derives the bounded post-flip / abort garbage sweep batch size strictly from
/// `SNAPSHOT_CHUNK_TARGET_BYTES` divided by `size_of::<ExportRow>()` (`no-picked-constants`).
fn reshard_sweep_batch_rows() -> usize {
    let row_bytes = std::mem::size_of::<ExportRow>().max(1);
    SNAPSHOT_CHUNK_TARGET_BYTES
        .checked_div(row_bytes)
        .unwrap_or(1)
        .max(1)
}

/// Parameters for [`run_trigger_range_split`].
pub(crate) struct TriggerRangeSplitArgs<'a> {
    pub database: &'a str,
    pub table_name: &'a str,
    pub source_group: GroupId,
    pub explicit_cut: Option<Pos>,
    pub explicit_target_group: Option<GroupId>,
    pub target_lead: Option<NodeId>,
    pub until: Instant,
}

/// Returns `true` when `err` indicates transient Raft group open/election/failover retryability
/// during online SQL resharding (`AC-T1.14.6`).
fn is_retryable_reshard_transport_error(err: &PgError) -> bool {
    matches!(err.code.code(), "25006" | "08006" | "57P03")
        || err.message.contains("not open")
        || err.message.contains("no reachable leader")
        || err.message.contains("not leader")
}

/// Event-driven wait for `group` to become open and have an elected Raft leader reachable over
/// `hub` (`event-driven`, `no-picked-constants`).
fn wait_group_ready_on_cluster(
    databases: &Arc<PgDatabases>,
    hub: &Arc<RemotePgHub>,
    database: &str,
    group: GroupId,
    until: Instant,
) -> Result<(), PgError> {
    databases.wake_host();
    loop {
        if databases.is_db_ops_stopped() {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "database operations are shutting down",
            ));
        }
        if Instant::now() >= until {
            return Err(PgError::error(
                SqlState::new("57014"),
                format!("timed out waiting for range group {} leader", group.0),
            ));
        }
        if let Some(rt) = databases.group_runtime(group)
            && let Some(rep) = rt.replica.as_ref()
            && let Ok(st) = rep.status()
            && st.leader == 0
        {
            let _ = rep.wait_leader(0, until);
        }
        match hub.reshard_fence_control_on_group(
            database,
            group,
            ReshardFenceControlOp::QueryAppliedAndIntents,
            until,
        ) {
            Ok(_) => return Ok(()),
            Err(err) if is_retryable_reshard_transport_error(&err) => {
                wait_reshard_retry_event(databases, group, until);
            }
            Err(err) => return Err(err),
        }
    }
}

/// Event-driven wait between retryable reshard RPCs on Raft leadership or catalog notification
/// (bounded by Raft's live election timeout and `until`; zero busy spinning).
fn wait_reshard_retry_event(databases: &Arc<PgDatabases>, group: GroupId, until: Instant) {
    databases.wake_host();
    if let Some(rt) = databases.group_runtime(group)
        && let Some(rep) = rt.replica.as_ref()
    {
        let past = rep
            .status()
            .map_or(0, |st| if st.leader == 0 { 0 } else { st.term });
        let step_cap = Instant::now()
            .checked_add(rep.election_timeout())
            .map_or(until, |t| t.min(until));
        let _ = rep.wait_leader(past, step_cap);
        return;
    }
    let step_cap = databases
        .control()
        .home()
        .replica
        .as_ref()
        .map(ReplicaHandle::election_timeout)
        .and_then(|d| Instant::now().checked_add(d))
        .map_or(until, |t| t.min(until));
    let _ =
        databases.wait_catalog_until(step_cap, |_| databases.group_runtime(group).map(|_| Ok(())));
}

/// Runs one reshard control RPC against `group`, retrying across transient leader failovers and
/// group-open races until `until`.
fn call_control_with_leader_wait<T, F>(
    databases: &Arc<PgDatabases>,
    group: GroupId,
    until: Instant,
    mut f: F,
) -> Result<T, PgError>
where
    F: FnMut() -> Result<T, PgError>,
{
    loop {
        if databases.is_db_ops_stopped() {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "database operations are shutting down",
            ));
        }
        if Instant::now() >= until {
            return Err(PgError::error(
                SqlState::new("57014"),
                format!("timed out running reshard control RPC on group {}", group.0),
            ));
        }
        match f() {
            Ok(v) => return Ok(v),
            Err(err) if is_retryable_reshard_transport_error(&err) => {
                wait_reshard_retry_event(databases, group, until);
            }
            Err(err) => return Err(err),
        }
    }
}

/// Resolves live cluster voters and control leader for least-loaded leader placement
/// (`choose_initial_lead`).
fn live_voters_for_placement(databases: &PgDatabases) -> (Vec<NodeId>, NodeId) {
    let default_lead = databases.default_lead();
    let Some(control_replica) = &databases.control().home().replica else {
        return (vec![default_lead], default_lead);
    };
    let control_leader = control_replica
        .status()
        .ok()
        .filter(|st| st.leader != 0)
        .map_or(default_lead, |st| NodeId(st.leader));
    let live: Vec<NodeId> = control_replica
        .live_voters()
        .map(|v| v.into_iter().map(NodeId).collect())
        .filter(|v: &Vec<NodeId>| !v.is_empty())
        .unwrap_or_else(|| vec![control_leader]);
    (live, control_leader)
}

fn pk_column_indices(info: &ReshardTableInfo) -> Vec<usize> {
    let mut out = Vec::with_capacity(info.pk_columns.len());
    for pk in &info.pk_columns {
        if let Some(pos) = info
            .columns
            .iter()
            .position(|(name, _)| name.eq_ignore_ascii_case(pk))
        {
            out.push(pos);
        }
    }
    out
}

fn extract_pk_cells(cells: &[ExportCell], pk_indices: &[usize]) -> Option<Vec<ExportCell>> {
    let mut pk = Vec::with_capacity(pk_indices.len());
    for &idx in pk_indices {
        pk.push(cells.get(idx)?.clone());
    }
    Some(pk)
}

struct PostFlipSpans {
    dst_span: Option<Span>,
    src_span: Option<Span>,
    active_groups: Vec<GroupId>,
}

/// Computes the exact post-`Flip` owned spans for `(job.to, job.from)` by applying `Change::Flip`
/// to a clone of `tbl.directory` (`no-implicit-states`).
fn preview_post_flip_spans(
    row: &DatabaseRow,
    job: &SqlReshardJob,
) -> Result<PostFlipSpans, PgError> {
    let Some(tbl) = row.ranges.tables.get(&job.table_oid) else {
        return Err(PgError::error(
            SqlState::INTERNAL_ERROR,
            format!(
                "table {} missing from RangeMap during reshard",
                job.table_oid
            ),
        ));
    };
    let mut dir_after = tbl.directory.clone();
    if dir_after.op(job.op_id).is_some()
        && let Some(op) = dir_after.op(job.op_id)
        && !matches!(
            op.phase,
            crate::reshard::directory::Phase::Flipped | crate::reshard::directory::Phase::Aborting
        )
    {
        if matches!(op.phase, crate::reshard::directory::Phase::Copying) {
            dir_after.apply(&Change::Cutover(job.op_id)).map_err(|e| {
                PgError::error(SqlState::INTERNAL_ERROR, format!("preview cutover: {e}"))
            })?;
        }
        dir_after
            .apply(&Change::Flip(job.op_id))
            .map_err(|e| PgError::error(SqlState::INTERNAL_ERROR, format!("preview flip: {e}")))?;
    }
    let dst_span = dir_after.span_of(job.to);
    let src_span = dir_after.span_of(job.from);
    let mut active_groups: Vec<GroupId> = dir_after.spans().iter().map(|&(_, g)| g).collect();
    active_groups.sort_unstable();
    active_groups.dedup();
    Ok(PostFlipSpans {
        dst_span,
        src_span,
        active_groups,
    })
}

/// Resolves every active xgroup/PG intent on `group` via its Parallel Commits anchor until zero
/// active intents remain (`AC-T1.14.6`).
fn resolve_all_active_intents(
    databases: &Arc<PgDatabases>,
    hub: &Arc<RemotePgHub>,
    database: &str,
    group: GroupId,
    initial_intents: Vec<ActivePgIntentSummary>,
    until: Instant,
) -> Result<u64, PgError> {
    let mut pending = initial_intents;
    loop {
        if databases.is_db_ops_stopped() {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "database operations are shutting down",
            ));
        }
        if Instant::now() >= until {
            return Err(PgError::error(
                SqlState::new("57014"),
                format!("timed out draining active PG intents on group {}", group.0),
            ));
        }
        for intent in pending {
            let conflict = PgIntentConflict {
                holder_txn: intent.txn,
                anchor_group: intent.anchor_group,
                holder_priority: intent.priority,
                tree: intent.written_trees.first().copied().unwrap_or(0),
                key: Vec::new(),
            };
            let _ = hub.resolve_pg_intent_via_anchor(database, group, &conflict, until);
        }
        let (applied, remaining) = call_control_with_leader_wait(databases, group, until, || {
            hub.reshard_fence_control_on_group(
                database,
                group,
                ReshardFenceControlOp::QueryAppliedAndIntents,
                until,
            )
        })?;
        if remaining.is_empty() {
            return Ok(applied);
        }
        pending = remaining;
        wait_reshard_retry_event(databases, group, until);
    }
}

/// Synchronizes ALL live rows in `job.span` from `job.from` to `job.to` in bounded
/// `SNAPSHOT_CHUNK_TARGET_BYTES` chunks AND deletes any PK present on `job.to` in `job.span` that
/// no longer exists on `job.from` (exact catch-up & final tail sync; `AC-T1.14.6`).
fn sync_span_exact(
    databases: &Arc<PgDatabases>,
    hub: &Arc<RemotePgHub>,
    database: &str,
    job: &SqlReshardJob,
    info: &ReshardTableInfo,
    until: Instant,
) -> Result<(u64, u64), PgError> {
    let col_names: Vec<String> = info.columns.iter().map(|(n, _)| n.clone()).collect();
    let pk_indices = pk_column_indices(info);
    let mut src_live_pks: BTreeSet<Vec<ExportCell>> = BTreeSet::new();
    let mut after_rowid = None;
    let mut latest_seq = job.last_synced_seq;
    let mut total_touched = 0u64;

    loop {
        if Instant::now() >= until {
            return Err(PgError::error(
                SqlState::new("57014"),
                "timed out exporting reshard catch-up chunk",
            ));
        }
        let chunk = call_control_with_leader_wait(databases, job.from, until, || {
            hub.reshard_export_chunk_on_group(
                database,
                job.from,
                ReshardExportChunkArgs {
                    table_name: info.table_name.clone(),
                    columns: info.columns.clone(),
                    key_map: info.key_map.clone(),
                    span: job.span,
                    after_rowid,
                    max_bytes: SNAPSHOT_CHUNK_TARGET_BYTES,
                },
                until,
            )
        })?;
        latest_seq = latest_seq.max(chunk.applied_index);
        for row in &chunk.rows {
            if let Some(pk) = extract_pk_cells(&row.cells, &pk_indices) {
                src_live_pks.insert(pk);
            }
        }
        if !chunk.rows.is_empty() {
            let count = u64::try_from(chunk.rows.len()).unwrap_or(u64::MAX);
            call_control_with_leader_wait(databases, job.to, until, || {
                hub.reshard_import_chunk_on_group(
                    database,
                    job.to,
                    ReshardImportChunkArgs {
                        table_id: job.table_oid,
                        table_name: info.table_name.clone(),
                        columns: col_names.clone(),
                        pk_columns: info.pk_columns.clone(),
                        allowed_span: Some(job.span),
                        rows: chunk.rows.clone(),
                        delete_pks: Vec::new(),
                        local_drain_source: None,
                    },
                    until,
                )
            })?;
            total_touched = total_touched.saturating_add(count);
        }
        after_rowid = chunk.last_scanned_rowid;
        if chunk.exhausted {
            break;
        }
    }

    if !pk_indices.is_empty() {
        let mut dst_after = None;
        loop {
            if Instant::now() >= until {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out reconciling deleted rows on reshard target",
                ));
            }
            let dst_chunk = call_control_with_leader_wait(databases, job.to, until, || {
                hub.reshard_export_chunk_on_group(
                    database,
                    job.to,
                    ReshardExportChunkArgs {
                        table_name: info.table_name.clone(),
                        columns: info.columns.clone(),
                        key_map: info.key_map.clone(),
                        span: job.span,
                        after_rowid: dst_after,
                        max_bytes: SNAPSHOT_CHUNK_TARGET_BYTES,
                    },
                    until,
                )
            })?;
            let mut to_delete = Vec::new();
            for row in &dst_chunk.rows {
                if let Some(pk) = extract_pk_cells(&row.cells, &pk_indices)
                    && !src_live_pks.contains(&pk)
                {
                    to_delete.push(pk);
                }
            }
            if !to_delete.is_empty() {
                let count = u64::try_from(to_delete.len()).unwrap_or(u64::MAX);
                call_control_with_leader_wait(databases, job.to, until, || {
                    hub.reshard_import_chunk_on_group(
                        database,
                        job.to,
                        ReshardImportChunkArgs {
                            table_id: job.table_oid,
                            table_name: info.table_name.clone(),
                            columns: col_names.clone(),
                            pk_columns: info.pk_columns.clone(),
                            allowed_span: Some(job.span),
                            rows: Vec::new(),
                            delete_pks: to_delete.clone(),
                            local_drain_source: None,
                        },
                        until,
                    )
                })?;
                total_touched = total_touched.saturating_add(count);
            }
            dst_after = dst_chunk.last_scanned_rowid;
            if dst_chunk.exhausted {
                break;
            }
        }
    }

    Ok((latest_seq, total_touched))
}

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    let (pairs, rem) = hex.as_bytes().as_chunks::<2>();
    if !rem.is_empty() {
        return None;
    }
    let nibble = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b.saturating_sub(b'0')),
            b'a'..=b'f' => Some(b.saturating_sub(b'a').saturating_add(10)),
            b'A'..=b'F' => Some(b.saturating_sub(b'A').saturating_add(10)),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(pairs.len());
    for &[hi_b, lo_b] in pairs {
        let hi = nibble(hi_b)?;
        let lo = nibble(lo_b)?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn unique_record_owner_group(
    groups: &[GroupId],
    index_key: &str,
    ukey_hex: &str,
) -> Option<GroupId> {
    let (table_name, idx_name) = index_key.split_once(':')?;
    let norm_bytes = decode_hex_bytes(ukey_hex)?;
    let idx_id = unique_index_id(table_name, idx_name);
    unique_key_owner_group_from_groups(groups, idx_id, &norm_bytes)
}

/// Copies affected global `__amphora_pg_unique_keys` entries onto their post-flip owner groups
/// before `Flip` commits so concurrent post-flip inserts never miss existing unique keys
/// (`AC-T1.14.6`).
fn migrate_unique_keys_pre_flip(
    databases: &Arc<PgDatabases>,
    hub: &Arc<RemotePgHub>,
    database: &str,
    row: &DatabaseRow,
    job: &SqlReshardJob,
    post_flip_groups: &[GroupId],
    until: Instant,
) -> Result<(), PgError> {
    if row.ranges.schema_f1.unique_indexes.is_empty() || post_flip_groups.is_empty() {
        return Ok(());
    }
    let Some(tbl) = row.ranges.tables.get(&job.table_oid) else {
        return Ok(());
    };
    let mut old_groups: Vec<GroupId> = tbl.directory.spans().iter().map(|&(_, g)| g).collect();
    old_groups.sort_unstable();
    old_groups.dedup();
    if old_groups == post_flip_groups {
        return Ok(());
    }
    let prefix = format!("{}:", job.table_name);
    let mut by_target: BTreeMap<GroupId, Vec<UniqueKeyOp>> = BTreeMap::new();
    for &old_g in &old_groups {
        let rows = call_control_with_leader_wait(databases, old_g, until, || {
            hub.reshard_list_unique_keys_on_group(database, old_g, &prefix, until)
        })?;
        for rec in rows {
            let Some(new_owner) =
                unique_record_owner_group(post_flip_groups, &rec.index_key, &rec.ukey_hex)
            else {
                continue;
            };
            if new_owner == old_g {
                continue;
            }
            let slot = unique_key_slot(&rec.index_key, &rec.ukey_hex);
            by_target
                .entry(new_owner)
                .or_default()
                .push(UniqueKeyOp::Claim {
                    index_key: rec.index_key,
                    constraint_name: "reshard_unique_migration".to_owned(),
                    ukey_hex: rec.ukey_hex,
                    key_slot: slot,
                    owner_pk: rec.owner_pk,
                });
        }
    }
    for (target_group, ops) in by_target {
        if ops.is_empty() {
            continue;
        }
        let mut batch = Vec::with_capacity(ops.len().saturating_add(1));
        batch.push(UniqueKeyOp::EnsureTable);
        batch.extend(ops);
        call_control_with_leader_wait(databases, target_group, until, || {
            for op in &batch {
                let _ =
                    hub.unique_key_control_on_group(database, target_group, op.clone(), until)?;
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Removes obsolete `__amphora_pg_unique_keys` entries from old owners after `Flip` commits.
fn cleanup_stale_unique_keys_post_flip(
    databases: &Arc<PgDatabases>,
    hub: &Arc<RemotePgHub>,
    database: &str,
    row: &DatabaseRow,
    job: &SqlReshardJob,
    until: Instant,
) -> Result<(), PgError> {
    if row.ranges.schema_f1.unique_indexes.is_empty() {
        return Ok(());
    }
    let Some(tbl) = row.ranges.tables.get(&job.table_oid) else {
        return Ok(());
    };
    let mut active_groups: Vec<GroupId> = tbl.directory.spans().iter().map(|&(_, g)| g).collect();
    active_groups.sort_unstable();
    active_groups.dedup();
    if active_groups.is_empty() {
        return Ok(());
    }
    let mut scan_groups = active_groups.clone();
    if !scan_groups.contains(&job.from) {
        scan_groups.push(job.from);
    }
    let prefix = format!("{}:", job.table_name);
    for g in scan_groups {
        let rows = call_control_with_leader_wait(databases, g, until, || {
            hub.reshard_list_unique_keys_on_group(database, g, &prefix, until)
        })?;
        let mut releases = Vec::new();
        for rec in rows {
            let owner = unique_record_owner_group(&active_groups, &rec.index_key, &rec.ukey_hex);
            if owner != Some(g) {
                releases.push(UniqueKeyOp::Release {
                    index_key: rec.index_key,
                    ukey_hex: rec.ukey_hex,
                });
            }
        }
        if !releases.is_empty() {
            call_control_with_leader_wait(databases, g, until, || {
                for op in &releases {
                    let _ = hub.unique_key_control_on_group(database, g, op.clone(), until)?;
                }
                Ok(())
            })?;
        }
    }
    Ok(())
}

/// Starts and drives an online SQL range `Split` (`Prepare -> Copy -> CatchUp -> Fence -> Final
/// Tail -> Flip -> Garbage Sweep -> Retire`; `AC-T1.14.6`).
pub(crate) fn run_trigger_range_split(
    databases: &Arc<PgDatabases>,
    args: TriggerRangeSplitArgs<'_>,
) -> Result<SqlReshardJob, PgError> {
    let TriggerRangeSplitArgs {
        database,
        table_name,
        source_group,
        explicit_cut,
        explicit_target_group,
        target_lead,
        until,
    } = args;
    let hub = databases.remote_hub().cloned().ok_or_else(|| {
        PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            "online range split requires a replicated remote PG hub",
        )
    })?;
    let cat = databases.catalog();
    let row = cat.databases.get(database).ok_or_else(|| {
        CatalogError::DoesNotExist {
            name: database.to_owned(),
        }
        .to_pg_error()
    })?;
    let existing_span_and_km = row.ranges.tables.values().find_map(|tbl| {
        tbl.directory
            .span_of(source_group)
            .map(|sp| (sp, tbl.key.clone()))
    });
    let inspect_span = existing_span_and_km.as_ref().map_or(Span::ALL, |(s, _)| *s);
    let info = call_control_with_leader_wait(databases, source_group, until, || {
        hub.reshard_inspect_table_on_group(
            database,
            source_group,
            table_name,
            inspect_span,
            None,
            until,
        )
    })?;
    if matches!(info.key_map, KeyMap::Local) {
        return Err(PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            format!("table \"{table_name}\" has no primary key (KeyMap::Local) and cannot split"),
        ));
    }
    let source_span = row
        .ranges
        .tables
        .get(&info.table_oid)
        .and_then(|t| t.directory.span_of(source_group))
        .unwrap_or(Span::ALL);
    let cut_pos = if let Some(pos) = explicit_cut {
        pos
    } else {
        let live_cut = databases
            .open_database_by_name(database)
            .and_then(|db| db.range_weight_cut(info.table_oid, source_group));
        if let Some(c) = live_cut
            && source_span.contains(c.0.at)
            && c.0.at > source_span.lo()
            && c.0.at < source_span.hi()
        {
            c.0.at
        } else {
            let filtered: Vec<(Pos, u64)> = info
                .key_weights
                .iter()
                .copied()
                .filter(|&(pos, _)| source_span.contains(pos))
                .collect();
            let c = cut(&filtered).ok_or_else(|| {
                PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    format!(
                        "table \"{table_name}\" has insufficient key spread on group {} to derive a split point",
                        source_group.0
                    ),
                )
            })?;
            c.at
        }
    };

    let driver_guard = databases.claim_reshard_driver_wait(database, info.table_oid, until)?;
    let (live_voters, control_leader) = live_voters_for_placement(databases);
    let max_groups = databases.shared_log_capacity();
    let (_, job) = mutate_persisted_catalog(databases, until, |cur| {
        let chosen_lead =
            target_lead.unwrap_or_else(|| choose_initial_lead(cur, &live_voters, control_leader));
        let (next, job) = cur.begin_sql_reshard(BeginSqlReshardArgs {
            database: database.to_owned(),
            table_oid: info.table_oid,
            table_name: info.table_name.clone(),
            key_map: info.key_map.clone(),
            proposal: Proposal::Split {
                group: source_group,
                at: cut_pos,
            },
            explicit_target_group,
            target_lead: Some(chosen_lead),
            max_groups,
        })?;
        Ok(CatalogStep::Write(next, job))
    })
    .map_err(|e| e.to_pg_error())?;

    drive_sql_reshard_job_with_guard(
        databases,
        driver_guard,
        database,
        job.table_oid,
        job.op_id,
        Some(info),
        until,
    )
}

/// Starts and drives an online SQL range `Move` off `from_group` onto a fresh or explicit target
/// group (`AC-T1.14.6`).
pub(crate) fn run_trigger_range_move(
    databases: &Arc<PgDatabases>,
    database: &str,
    table_name: &str,
    from_group: GroupId,
    target_lead: Option<NodeId>,
    target_group: Option<GroupId>,
    until: Instant,
) -> Result<SqlReshardJob, PgError> {
    let hub = databases.remote_hub().cloned().ok_or_else(|| {
        PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            "online range move requires a replicated remote PG hub",
        )
    })?;
    let cat = databases.catalog();
    let row = cat.databases.get(database).ok_or_else(|| {
        CatalogError::DoesNotExist {
            name: database.to_owned(),
        }
        .to_pg_error()
    })?;
    let inspect_span = row
        .ranges
        .tables
        .values()
        .find_map(|tbl| tbl.directory.span_of(from_group))
        .unwrap_or(Span::ALL);
    let info = call_control_with_leader_wait(databases, from_group, until, || {
        hub.reshard_inspect_table_on_group(
            database,
            from_group,
            table_name,
            inspect_span,
            None,
            until,
        )
    })?;
    if matches!(info.key_map, KeyMap::Local) {
        return Err(PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            format!("table \"{table_name}\" has KeyMap::Local; use drain_local_holder_to_home"),
        ));
    }

    let driver_guard = databases.claim_reshard_driver_wait(database, info.table_oid, until)?;
    let (live_voters, control_leader) = live_voters_for_placement(databases);
    let max_groups = databases.shared_log_capacity();
    let (_, job) = mutate_persisted_catalog(databases, until, |cur| {
        let chosen_lead =
            target_lead.unwrap_or_else(|| choose_initial_lead(cur, &live_voters, control_leader));
        let (next, job) = cur.begin_sql_reshard(BeginSqlReshardArgs {
            database: database.to_owned(),
            table_oid: info.table_oid,
            table_name: info.table_name.clone(),
            key_map: info.key_map.clone(),
            proposal: Proposal::Move {
                group: from_group,
                to: chosen_lead,
            },
            explicit_target_group: target_group,
            target_lead: Some(chosen_lead),
            max_groups,
        })?;
        Ok(CatalogStep::Write(next, job))
    })
    .map_err(|e| e.to_pg_error())?;

    drive_sql_reshard_job_with_guard(
        databases,
        driver_guard,
        database,
        job.table_oid,
        job.op_id,
        Some(info),
        until,
    )
}

/// Starts and drives an online SQL range `Merge` of `table_name`'s span on `from_group` into
/// adjacent survivor `into_group` (`AC-T1.14.6`).
pub(crate) fn run_trigger_range_merge(
    databases: &Arc<PgDatabases>,
    database: &str,
    table_name: &str,
    from_group: GroupId,
    into_group: GroupId,
    until: Instant,
) -> Result<SqlReshardJob, PgError> {
    let hub = databases.remote_hub().cloned().ok_or_else(|| {
        PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            "online range merge requires a replicated remote PG hub",
        )
    })?;
    let cat = databases.catalog();
    let row = cat.databases.get(database).ok_or_else(|| {
        CatalogError::DoesNotExist {
            name: database.to_owned(),
        }
        .to_pg_error()
    })?;
    let inspect_span = row
        .ranges
        .tables
        .values()
        .find_map(|tbl| tbl.directory.span_of(from_group))
        .unwrap_or(Span::ALL);
    let info = call_control_with_leader_wait(databases, from_group, until, || {
        hub.reshard_inspect_table_on_group(
            database,
            from_group,
            table_name,
            inspect_span,
            None,
            until,
        )
    })?;
    let driver_guard = databases.claim_reshard_driver_wait(database, info.table_oid, until)?;
    let max_groups = databases.shared_log_capacity();
    let (_, job) = mutate_persisted_catalog(databases, until, |cur| {
        let (next, job) = cur.begin_sql_reshard(BeginSqlReshardArgs {
            database: database.to_owned(),
            table_oid: info.table_oid,
            table_name: info.table_name.clone(),
            key_map: info.key_map.clone(),
            proposal: Proposal::Merge {
                from: from_group,
                into: into_group,
            },
            explicit_target_group: None,
            target_lead: None,
            max_groups,
        })?;
        Ok(CatalogStep::Write(next, job))
    })
    .map_err(|e| e.to_pg_error())?;

    drive_sql_reshard_job_with_guard(
        databases,
        driver_guard,
        database,
        job.table_oid,
        job.op_id,
        Some(info),
        until,
    )
}

/// Crash-resumable, idempotent online SQL reshard state machine (`Preparing -> Copying ->
/// CatchingUp -> Fenced -> Flipped -> Done` plus `Aborting`; `AC-T1.14.6`).
pub(crate) fn drive_sql_reshard_job(
    databases: &Arc<PgDatabases>,
    database: &str,
    table_oid: u32,
    op_id: OpId,
    cached_info: Option<ReshardTableInfo>,
    claim_mode: ReshardDriverClaim,
    until: Instant,
) -> Result<SqlReshardJob, PgError> {
    let driver_guard = match claim_mode {
        ReshardDriverClaim::TryOnce => {
            let Some(guard) = databases.try_claim_reshard_driver(database, table_oid) else {
                let cat = databases.catalog();
                if let Some(job) = cat
                    .databases
                    .get(database)
                    .and_then(|r| r.ranges.active_reshard_jobs.get(&table_oid))
                    .cloned()
                {
                    return Ok(job);
                }
                return Err(PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "reshard driver already active and job not visible",
                ));
            };
            guard
        }
        ReshardDriverClaim::WaitUntil => {
            databases.claim_reshard_driver_wait(database, table_oid, until)?
        }
    };
    drive_sql_reshard_job_with_guard(
        databases,
        driver_guard,
        database,
        table_oid,
        op_id,
        cached_info,
        until,
    )
}

fn drive_sql_reshard_job_with_guard(
    databases: &Arc<PgDatabases>,
    driver_guard: ReshardDriverGuard,
    database: &str,
    table_oid: u32,
    op_id: OpId,
    mut cached_info: Option<ReshardTableInfo>,
    until: Instant,
) -> Result<SqlReshardJob, PgError> {
    let hub = databases.remote_hub().cloned().ok_or_else(|| {
        PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            "online SQL reshard driver requires a replicated remote PG hub",
        )
    })?;

    let mut last_job: Option<SqlReshardJob> = None;
    let mut copy_chunk_idx = 0u64;
    let mut catchup_round = 0u64;
    let mut prev_lag: Option<u64> = None;

    loop {
        if databases.is_db_ops_stopped() {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "database operations are shutting down",
            ));
        }
        if Instant::now() >= until {
            return Err(PgError::error(
                SqlState::new("57014"),
                format!("timed out driving SQL reshard op {}", op_id.0),
            ));
        }
        let cat = databases.catalog();
        let Some(row) = cat.databases.get(database).cloned() else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            }
            .to_pg_error());
        };
        let Some(job) = row.ranges.active_reshard_jobs.get(&table_oid).cloned() else {
            if let Some(prev) = last_job {
                return Ok(prev);
            }
            return Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("SQL reshard job {} already finished", op_id.0),
            ));
        };
        if job.op_id != op_id {
            return Ok(last_job.unwrap_or(job));
        }
        last_job = Some(job.clone());

        let info = if let Some(ref existing) = cached_info {
            existing.clone()
        } else {
            let key_map_hint = row.ranges.tables.get(&table_oid).map(|t| t.key.clone());
            let fetched = call_control_with_leader_wait(databases, job.from, until, || {
                hub.reshard_inspect_table_on_group(
                    database,
                    job.from,
                    &job.table_name,
                    job.span,
                    key_map_hint.clone(),
                    until,
                )
            })?;
            cached_info = Some(fetched.clone());
            fetched
        };

        match job.phase {
            ReshardJobPhase::Preparing => {
                wait_group_ready_on_cluster(databases, &hub, database, job.to, until)?;
                let f1 = &row.ranges.schema_f1;
                let prepare_args = ReshardPrepareTargetArgs {
                    table_oid: info.table_oid,
                    table_name: info.table_name.clone(),
                    table_sql: info.table_sql.clone(),
                    index_sqls: info.index_sqls.clone(),
                    schema_version: row.ranges.schema_version,
                    lease_horizon_hlc: f1.lease_horizon_hlc,
                    prior_lease_horizon_hlc: f1.prior_lease_horizon_hlc,
                    ensure_unique_table: !f1.unique_indexes.is_empty(),
                };
                call_control_with_leader_wait(databases, job.to, until, || {
                    hub.reshard_prepare_target_on_group(
                        database,
                        job.to,
                        prepare_args.clone(),
                        until,
                    )
                })?;
                // Ensure every `KeyMap::Local` (keyless) table in this database (such as
                // `pgbench_history`) also has its empty schema cloned onto `job.to` so
                // multi-group local scans and group-pinned local inserts never hit `42P01`.
                let local_tables =
                    call_control_with_leader_wait(databases, row.home, until, || {
                        hub.reshard_list_local_tables_on_group(database, row.home, until)
                    })?;
                for local_tbl in local_tables {
                    if local_tbl.table_oid == 0 {
                        continue;
                    }
                    let local_args = ReshardPrepareTargetArgs {
                        table_oid: local_tbl.table_oid,
                        table_name: local_tbl.table_name,
                        table_sql: local_tbl.table_sql,
                        index_sqls: Vec::new(),
                        schema_version: row.ranges.schema_version,
                        lease_horizon_hlc: f1.lease_horizon_hlc,
                        prior_lease_horizon_hlc: f1.prior_lease_horizon_hlc,
                        ensure_unique_table: false,
                    };
                    call_control_with_leader_wait(databases, job.to, until, || {
                        hub.reshard_prepare_target_on_group(
                            database,
                            job.to,
                            local_args.clone(),
                            until,
                        )
                    })?;
                }
                call_control_with_leader_wait(databases, job.to, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.to,
                        ReshardFenceControlOp::SetIncoming {
                            table_id: job.table_oid,
                            span: Some(job.span),
                            key_map: Some(info.key_map.clone()),
                        },
                        until,
                    )
                })?;

                match databases.invoke_reshard_phase_hook(ReshardPhaseEvent::Preparing {
                    database: database.to_owned(),
                    table_oid,
                    op_id,
                    kind: job.kind,
                    from: job.from,
                    to: job.to,
                }) {
                    ReshardHookAction::Continue => {}
                    ReshardHookAction::StopDriver => {
                        driver_guard.mark_paused(op_id);
                        return Ok(job);
                    }
                    ReshardHookAction::Fail(reason) => {
                        let _ = mutate_persisted_catalog(databases, until, |cur| {
                            let (next, j) =
                                cur.abort_sql_reshard(database, table_oid, op_id, reason.clone())?;
                            Ok(CatalogStep::Write(next, j))
                        })
                        .map_err(|e| e.to_pg_error())?;
                        continue;
                    }
                }

                let (_, updated_job) = mutate_persisted_catalog(databases, until, |cur| {
                    let (next, j) = cur.update_sql_reshard_progress(
                        database,
                        table_oid,
                        op_id,
                        SqlReshardProgressUpdate {
                            phase: Some(ReshardJobPhase::Copying),
                            target_schema_version: Some(row.ranges.schema_version),
                            ..SqlReshardProgressUpdate::default()
                        },
                    )?;
                    Ok(CatalogStep::Write(next, j))
                })
                .map_err(|e| e.to_pg_error())?;
                last_job = Some(updated_job);
            }
            ReshardJobPhase::Copying => {
                let col_names: Vec<String> = info.columns.iter().map(|(n, _)| n.clone()).collect();
                let chunk = call_control_with_leader_wait(databases, job.from, until, || {
                    hub.reshard_export_chunk_on_group(
                        database,
                        job.from,
                        ReshardExportChunkArgs {
                            table_name: info.table_name.clone(),
                            columns: info.columns.clone(),
                            key_map: info.key_map.clone(),
                            span: job.span,
                            after_rowid: job.copy_last_rowid,
                            max_bytes: SNAPSHOT_CHUNK_TARGET_BYTES,
                        },
                        until,
                    )
                })?;
                let rows_copied = u64::try_from(chunk.rows.len()).unwrap_or(u64::MAX);
                if !chunk.rows.is_empty() {
                    call_control_with_leader_wait(databases, job.to, until, || {
                        hub.reshard_import_chunk_on_group(
                            database,
                            job.to,
                            ReshardImportChunkArgs {
                                table_id: job.table_oid,
                                table_name: info.table_name.clone(),
                                columns: col_names.clone(),
                                pk_columns: info.pk_columns.clone(),
                                allowed_span: Some(job.span),
                                rows: chunk.rows.clone(),
                                delete_pks: Vec::new(),
                                local_drain_source: None,
                            },
                            until,
                        )
                    })?;
                }
                let next_phase = if chunk.exhausted {
                    Some(ReshardJobPhase::CatchingUp)
                } else {
                    None
                };
                let (_, updated_job) = mutate_persisted_catalog(databases, until, |cur| {
                    let (next, j) = cur.update_sql_reshard_progress(
                        database,
                        table_oid,
                        op_id,
                        SqlReshardProgressUpdate {
                            phase: next_phase,
                            copy_seq: if job.copy_seq.is_none() {
                                Some(chunk.applied_index)
                            } else {
                                None
                            },
                            copy_last_rowid: Some(chunk.last_scanned_rowid),
                            last_synced_seq: Some(chunk.applied_index),
                            ..SqlReshardProgressUpdate::default()
                        },
                    )?;
                    Ok(CatalogStep::Write(next, j))
                })
                .map_err(|e| e.to_pg_error())?;
                last_job = Some(updated_job.clone());
                copy_chunk_idx = copy_chunk_idx.saturating_add(1);

                match databases.invoke_reshard_phase_hook(ReshardPhaseEvent::CopyChunk {
                    database: database.to_owned(),
                    table_oid,
                    op_id,
                    kind: job.kind,
                    chunk_index: copy_chunk_idx,
                    rows_copied,
                }) {
                    ReshardHookAction::Continue => {}
                    ReshardHookAction::StopDriver => {
                        driver_guard.mark_paused(op_id);
                        return Ok(updated_job);
                    }
                    ReshardHookAction::Fail(reason) => {
                        let _ = mutate_persisted_catalog(databases, until, |cur| {
                            let (next, j) =
                                cur.abort_sql_reshard(database, table_oid, op_id, reason.clone())?;
                            Ok(CatalogStep::Write(next, j))
                        })
                        .map_err(|e| e.to_pg_error())?;
                    }
                }
            }
            ReshardJobPhase::CatchingUp => {
                let (before_seq, _) =
                    call_control_with_leader_wait(databases, job.from, until, || {
                        hub.reshard_fence_control_on_group(
                            database,
                            job.from,
                            ReshardFenceControlOp::QueryAppliedAndIntents,
                            until,
                        )
                    })?;
                let (after_seq, _) =
                    sync_span_exact(databases, &hub, database, &job, &info, until)?;
                let lag = after_seq.saturating_sub(before_seq);
                catchup_round = catchup_round.saturating_add(1);
                let (_, updated_job) = mutate_persisted_catalog(databases, until, |cur| {
                    let (next, j) = cur.update_sql_reshard_progress(
                        database,
                        table_oid,
                        op_id,
                        SqlReshardProgressUpdate {
                            last_synced_seq: Some(after_seq),
                            ..SqlReshardProgressUpdate::default()
                        },
                    )?;
                    Ok(CatalogStep::Write(next, j))
                })
                .map_err(|e| e.to_pg_error())?;
                last_job = Some(updated_job.clone());

                match databases.invoke_reshard_phase_hook(ReshardPhaseEvent::CatchUp {
                    database: database.to_owned(),
                    table_oid,
                    op_id,
                    kind: job.kind,
                    round: catchup_round,
                }) {
                    ReshardHookAction::Continue => {}
                    ReshardHookAction::StopDriver => {
                        driver_guard.mark_paused(op_id);
                        return Ok(updated_job);
                    }
                    ReshardHookAction::Fail(reason) => {
                        let _ = mutate_persisted_catalog(databases, until, |cur| {
                            let (next, j) =
                                cur.abort_sql_reshard(database, table_oid, op_id, reason.clone())?;
                            Ok(CatalogStep::Write(next, j))
                        })
                        .map_err(|e| e.to_pg_error())?;
                        continue;
                    }
                }

                let converged = lag == 0 || prev_lag.is_some_and(|p| lag >= p);
                prev_lag = Some(lag);
                if converged {
                    revoke_escrow_grants_for_groups(
                        databases,
                        database,
                        &[job.from, job.to],
                        Some(job.table_oid),
                        until,
                    )?;
                    let (fence_seq, _) =
                        call_control_with_leader_wait(databases, job.from, until, || {
                            hub.reshard_fence_control_on_group(
                                database,
                                job.from,
                                ReshardFenceControlOp::FenceSubSpan {
                                    table_id: job.table_oid,
                                    span: job.span,
                                    key_map: info.key_map.clone(),
                                },
                                until,
                            )
                        })?;
                    let (_, fenced_job) = mutate_persisted_catalog(databases, until, |cur| {
                        let (next, j) =
                            cur.enter_sql_reshard_cutover(database, table_oid, op_id, fence_seq)?;
                        Ok(CatalogStep::Write(next, j))
                    })
                    .map_err(|e| e.to_pg_error())?;
                    last_job = Some(fenced_job);
                }
            }
            ReshardJobPhase::Fenced => {
                let PostFlipSpans {
                    dst_span: dst_new_span,
                    src_span: src_new_span,
                    active_groups: post_flip_groups,
                } = preview_post_flip_spans(&row, &job)?;
                // Crash-recovery idempotency (`B4`, `safe-to-rerun`): if a prior driver already
                // applied `InstallRangeFence(dst_new_span, post_flip_epoch)` on `job.to` before
                // crashing prior to `flip_sql_reshard`, `job.to` already owns `job.span` and
                // cleared `incoming_span`. Re-running `sync_span_exact` would permanently fail
                // `validate_reshard_maintenance_ops`; skip straight to idempotent fence + flip!
                let to_applied_epoch =
                    call_control_with_leader_wait(databases, job.to, until, || {
                        hub.reshard_query_table_range_epoch_on_group(
                            database,
                            job.to,
                            job.table_oid,
                            until,
                        )
                    })?;
                let pre_flip_fences_already_started =
                    to_applied_epoch.is_some_and(|ep| ep >= job.post_flip_epoch);

                if !pre_flip_fences_already_started {
                    let (fence_seq, active_intents) =
                        call_control_with_leader_wait(databases, job.from, until, || {
                            hub.reshard_fence_control_on_group(
                                database,
                                job.from,
                                ReshardFenceControlOp::FenceSubSpan {
                                    table_id: job.table_oid,
                                    span: job.span,
                                    key_map: info.key_map.clone(),
                                },
                                until,
                            )
                        })?;
                    let drained_seq = if active_intents.is_empty() {
                        fence_seq
                    } else {
                        resolve_all_active_intents(
                            databases,
                            &hub,
                            database,
                            job.from,
                            active_intents,
                            until,
                        )?
                    };
                    // Re-revoke any escrow grants AFTER `FenceSubSpan` (while `active_reshard_jobs`
                    // already blocks new activations!) and BEFORE `sync_span_exact`, so zero escrow
                    // deltas activated right before `FenceSubSpan` survive across `Flip` (`B4`).
                    revoke_escrow_grants_for_groups(
                        databases,
                        database,
                        &[job.from, job.to],
                        Some(job.table_oid),
                        until,
                    )?;
                    let (tail_seq, _) =
                        sync_span_exact(databases, &hub, database, &job, &info, until)?;
                    if !job.unique_keys_migrated {
                        migrate_unique_keys_pre_flip(
                            databases,
                            &hub,
                            database,
                            &row,
                            &job,
                            &post_flip_groups,
                            until,
                        )?;
                        let _ = mutate_persisted_catalog(databases, until, |cur| {
                            let (next, j) = cur.update_sql_reshard_progress(
                                database,
                                table_oid,
                                op_id,
                                SqlReshardProgressUpdate {
                                    last_synced_seq: Some(tail_seq.max(drained_seq)),
                                    unique_keys_migrated: Some(true),
                                    ..SqlReshardProgressUpdate::default()
                                },
                            )?;
                            Ok(CatalogStep::Write(next, j))
                        })
                        .map_err(|e| e.to_pg_error())?;
                    }

                    match databases.invoke_reshard_phase_hook(ReshardPhaseEvent::PostFencePreFlip {
                        database: database.to_owned(),
                        table_oid,
                        op_id,
                        kind: job.kind,
                        fence_seq: drained_seq,
                    }) {
                        ReshardHookAction::Continue => {}
                        ReshardHookAction::StopDriver => {
                            driver_guard.mark_paused(op_id);
                            return Ok(job);
                        }
                        ReshardHookAction::Fail(reason) => {
                            let _ = mutate_persisted_catalog(databases, until, |cur| {
                                let (next, j) = cur.abort_sql_reshard(
                                    database,
                                    table_oid,
                                    op_id,
                                    reason.clone(),
                                )?;
                                Ok(CatalogStep::Write(next, j))
                            })
                            .map_err(|e| e.to_pg_error())?;
                            continue;
                        }
                    }
                }

                call_control_with_leader_wait(databases, job.to, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.to,
                        ReshardFenceControlOp::InstallRangeFence {
                            table_id: job.table_oid,
                            span: dst_new_span,
                            epoch: job.post_flip_epoch,
                            key_map: Some(info.key_map.clone()),
                        },
                        until,
                    )
                })?;
                if matches!(
                    databases.invoke_reshard_phase_hook(ReshardPhaseEvent::PostInstallToPreFlip {
                        database: database.to_owned(),
                        table_oid,
                        op_id,
                        kind: job.kind,
                    }),
                    ReshardHookAction::StopDriver
                ) {
                    driver_guard.mark_paused(op_id);
                    return Ok(job);
                }
                call_control_with_leader_wait(databases, job.from, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.from,
                        ReshardFenceControlOp::InstallRangeFence {
                            table_id: job.table_oid,
                            span: src_new_span,
                            epoch: job.post_flip_epoch,
                            key_map: Some(info.key_map.clone()),
                        },
                        until,
                    )
                })?;
                if matches!(
                    databases.invoke_reshard_phase_hook(
                        ReshardPhaseEvent::PostInstallFromPreFlip {
                            database: database.to_owned(),
                            table_oid,
                            op_id,
                            kind: job.kind,
                        }
                    ),
                    ReshardHookAction::StopDriver
                ) {
                    driver_guard.mark_paused(op_id);
                    return Ok(job);
                }
                let (_, flipped_job) = mutate_persisted_catalog(databases, until, |cur| {
                    let (next, j) = cur.flip_sql_reshard(database, table_oid, op_id)?;
                    Ok(CatalogStep::Write(next, j))
                })
                .map_err(|e| e.to_pg_error())?;
                last_job = Some(flipped_job);
                databases.wake_host();
            }
            ReshardJobPhase::Flipped => {
                match databases.invoke_reshard_phase_hook(ReshardPhaseEvent::PostFlipPreRetire {
                    database: database.to_owned(),
                    table_oid,
                    op_id,
                    kind: job.kind,
                    from: job.from,
                    to: job.to,
                }) {
                    ReshardHookAction::Continue | ReshardHookAction::Fail(_) => {}
                    ReshardHookAction::StopDriver => {
                        driver_guard.mark_paused(op_id);
                        return Ok(job);
                    }
                }

                let PostFlipSpans {
                    dst_span, src_span, ..
                } = preview_post_flip_spans(&row, &job)?;
                revoke_escrow_grants_for_groups(
                    databases,
                    database,
                    &[job.from, job.to],
                    Some(job.table_oid),
                    until,
                )?;
                call_control_with_leader_wait(databases, job.to, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.to,
                        ReshardFenceControlOp::InstallRangeFence {
                            table_id: job.table_oid,
                            span: dst_span,
                            epoch: job.post_flip_epoch,
                            key_map: Some(info.key_map.clone()),
                        },
                        until,
                    )
                })?;
                call_control_with_leader_wait(databases, job.from, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.from,
                        ReshardFenceControlOp::InstallRangeFence {
                            table_id: job.table_oid,
                            span: src_span,
                            epoch: job.post_flip_epoch,
                            key_map: Some(info.key_map.clone()),
                        },
                        until,
                    )
                })?;

                let max_rows = reshard_sweep_batch_rows();
                let mut sweep_after = job.sweep_last_rowid;
                loop {
                    if Instant::now() >= until {
                        return Err(PgError::error(
                            SqlState::new("57014"),
                            "timed out sweeping post-flip garbage rows",
                        ));
                    }
                    let swept = call_control_with_leader_wait(databases, job.from, until, || {
                        hub.reshard_sweep_chunk_on_group(
                            database,
                            job.from,
                            ReshardSweepChunkArgs {
                                table_id: job.table_oid,
                                table_name: info.table_name.clone(),
                                columns: info.columns.clone(),
                                key_map: info.key_map.clone(),
                                garbage_span: job.span,
                                after_rowid: sweep_after,
                                max_rows,
                            },
                            until,
                        )
                    })?;
                    sweep_after = swept.last_scanned_rowid;
                    if !swept.exhausted {
                        let _ = mutate_persisted_catalog(databases, until, |cur| {
                            let (next, j) = cur.update_sql_reshard_progress(
                                database,
                                table_oid,
                                op_id,
                                SqlReshardProgressUpdate {
                                    sweep_last_rowid: Some(sweep_after),
                                    ..SqlReshardProgressUpdate::default()
                                },
                            )?;
                            Ok(CatalogStep::Write(next, j))
                        });
                    } else {
                        break;
                    }
                }

                cleanup_stale_unique_keys_post_flip(databases, &hub, database, &row, &job, until)?;

                if let Some(tbl) = row.ranges.tables.get(&table_oid)
                    && tbl.directory.spans().len() == 1
                    && tbl.directory.span_of(row.home) == Some(Span::ALL)
                {
                    call_control_with_leader_wait(databases, row.home, until, || {
                        hub.reshard_fence_control_on_group(
                            database,
                            row.home,
                            ReshardFenceControlOp::ClearRangeFence {
                                table_id: job.table_oid,
                            },
                            until,
                        )
                    })?;
                }

                let _ = mutate_persisted_catalog(databases, until, |cur| {
                    let next = cur.finish_sql_reshard(database, table_oid, op_id, true)?;
                    Ok(CatalogStep::Write(next, ()))
                })
                .map_err(|e| e.to_pg_error())?;
                if let Some(db) = databases.open_database_by_name(database) {
                    db.clear_range_weights(table_oid, job.from);
                }
                databases.wake_host();
                return Ok(job);
            }
            ReshardJobPhase::Aborting => {
                let _ = call_control_with_leader_wait(databases, job.from, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.from,
                        ReshardFenceControlOp::UnfenceSubSpan {
                            table_id: job.table_oid,
                        },
                        until,
                    )
                });
                let _ = call_control_with_leader_wait(databases, job.to, until, || {
                    hub.reshard_fence_control_on_group(
                        database,
                        job.to,
                        ReshardFenceControlOp::SetIncoming {
                            table_id: job.table_oid,
                            span: None,
                            key_map: None,
                        },
                        until,
                    )
                });
                if job.target_was_existing {
                    let max_rows = reshard_sweep_batch_rows();
                    let mut sweep_after = job.sweep_last_rowid;
                    loop {
                        if Instant::now() >= until {
                            break;
                        }
                        match call_control_with_leader_wait(databases, job.to, until, || {
                            hub.reshard_sweep_chunk_on_group(
                                database,
                                job.to,
                                ReshardSweepChunkArgs {
                                    table_id: job.table_oid,
                                    table_name: info.table_name.clone(),
                                    columns: info.columns.clone(),
                                    key_map: info.key_map.clone(),
                                    garbage_span: job.span,
                                    after_rowid: sweep_after,
                                    max_rows,
                                },
                                until,
                            )
                        }) {
                            Ok(swept) => {
                                sweep_after = swept.last_scanned_rowid;
                                if swept.exhausted {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
                let _ = mutate_persisted_catalog(databases, until, |cur| {
                    let next = cur.finish_sql_reshard(database, table_oid, op_id, true)?;
                    Ok(CatalogStep::Write(next, ()))
                })
                .map_err(|e| e.to_pg_error())?;
                databases.wake_host();
                return Ok(job);
            }
        }
    }
}

/// Atomically and idempotently drains all committed `KeyMap::Local` rows (such as
/// `pgbench_history`) from non-home `source_group` into `database`'s `home` group, removes
/// `source_group` from `DatabaseRow::local_holders` in Group 1, and triggers physical retirement
/// once all 4 B8 invariants hold (`AC-T1.14.6`, `safe-to-rerun`).
pub(crate) fn run_drain_local_holder_to_home(
    databases: &Arc<PgDatabases>,
    database: &str,
    source_group: GroupId,
    until: Instant,
) -> Result<u64, PgError> {
    let hub = databases.remote_hub().cloned().ok_or_else(|| {
        PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            "local-holder drain requires a replicated remote PG hub",
        )
    })?;
    let cat = databases.catalog();
    let row = cat.databases.get(database).ok_or_else(|| {
        CatalogError::DoesNotExist {
            name: database.to_owned(),
        }
        .to_pg_error()
    })?;
    if source_group == row.home {
        return Err(CatalogError::InvalidRange {
            reason: "cannot drain a database's home group into itself".to_owned(),
        }
        .to_pg_error());
    }
    if !row.local_holders.contains(&source_group) {
        return Ok(0);
    }
    let home = row.home;
    // Step 1 (`B4`, `safe-to-rerun`): mark `source_group` as draining in Group 1 so routers stop
    // routing new `KeyMap::Local` writes to `source_group` while readers keep scanning it.
    let _ = mutate_persisted_catalog(databases, until, |cur| {
        match cur.begin_drain_local_holder(database, source_group)? {
            Some(next) => Ok(CatalogStep::Write(next, ())),
            None => Ok(CatalogStep::NoOp(())),
        }
    })
    .map_err(|e| e.to_pg_error())?;
    // Step 2: install a durable Raft fence blocking any late `KeyMap::Local` user writes on
    // `source_group` and resolve any in-flight PG intents before the final export.
    let (_, active_intents) =
        call_control_with_leader_wait(databases, source_group, until, || {
            hub.reshard_fence_control_on_group(
                database,
                source_group,
                ReshardFenceControlOp::FenceLocalDrain,
                until,
            )
        })?;
    if !active_intents.is_empty() {
        let _ = resolve_all_active_intents(
            databases,
            &hub,
            database,
            source_group,
            active_intents,
            until,
        )?;
    }
    let local_tables = call_control_with_leader_wait(databases, source_group, until, || {
        hub.reshard_list_local_tables_on_group(database, source_group, until)
    })?;
    let mut total_drained = 0u64;
    for tbl in local_tables {
        let col_names: Vec<String> = tbl.columns.iter().map(|(n, _)| n.clone()).collect();
        let mut after_rowid = None;
        loop {
            if Instant::now() >= until {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out draining KeyMap::Local table to home group",
                ));
            }
            let chunk = call_control_with_leader_wait(databases, source_group, until, || {
                hub.reshard_export_chunk_on_group(
                    database,
                    source_group,
                    ReshardExportChunkArgs {
                        table_name: tbl.table_name.clone(),
                        columns: tbl.columns.clone(),
                        key_map: KeyMap::Local,
                        span: Span::ALL,
                        after_rowid,
                        max_bytes: SNAPSHOT_CHUNK_TARGET_BYTES,
                    },
                    until,
                )
            })?;
            if !chunk.rows.is_empty() {
                let count = u64::try_from(chunk.rows.len()).unwrap_or(u64::MAX);
                call_control_with_leader_wait(databases, home, until, || {
                    hub.reshard_import_chunk_on_group(
                        database,
                        home,
                        ReshardImportChunkArgs {
                            table_id: 0,
                            table_name: tbl.table_name.clone(),
                            columns: col_names.clone(),
                            pk_columns: Vec::new(),
                            allowed_span: None,
                            rows: chunk.rows.clone(),
                            delete_pks: Vec::new(),
                            local_drain_source: Some(source_group),
                        },
                        until,
                    )
                })?;
                total_drained = total_drained.saturating_add(count);
            }
            after_rowid = chunk.last_scanned_rowid;
            if chunk.exhausted {
                break;
            }
        }
    }

    let _ = mutate_persisted_catalog(databases, until, |cur| {
        match cur.remove_local_holder(database, source_group) {
            Some(next) => Ok(CatalogStep::Write(next, ())),
            None => Ok(CatalogStep::NoOp(())),
        }
    })
    .map_err(|e| e.to_pg_error())?;
    databases.wake_host();
    Ok(total_drained)
}

/// Durably replicates one or more `SetRangeFence` barrier ops inside `replica`'s Raft log
/// (`AC-T1.14.3`, `safe-to-rerun`). Retries across concurrent writes or leadership changes until
/// `until`.
pub fn install_range_fence_sync(
    replica: &ReplicaHandle,
    fences: Vec<RangeFenceOp>,
    until: Instant,
) -> Result<AppliedReadPoint, Refusal> {
    let published = replica.published_read_point();
    loop {
        if Instant::now() >= until {
            return Err(Refusal::Timeout);
        }
        match replica.read_index_pg(until) {
            Ok(_) => {}
            Err(Refusal::NotLeader { .. } | Refusal::Unavailable(_)) => {
                let past = replica
                    .status()
                    .map_or(0, |st| if st.leader == 0 { 0 } else { st.term });
                replica.wait_leader(past, until)?;
                continue;
            }
            Err(err) => return Err(err),
        }
        let (at, _) = published.load();
        let prepared = ReplicatedPrepared::set_range_fence(
            Point {
                index: at.applied_index,
                term: at.applied_term,
            },
            fences.clone(),
        );
        match replica.propose_pg_prepared_sync(prepared, 0, until) {
            Ok(rp) => return Ok(rp),
            Err(Refusal::Serialization { .. } | Refusal::Conflict { .. }) => continue,
            Err(Refusal::NotLeader { .. } | Refusal::Unavailable(_)) => {
                let past = replica
                    .status()
                    .map_or(0, |st| if st.leader == 0 { 0 } else { st.term });
                replica.wait_leader(past, until)?;
                continue;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Durably replicates a `SetSchemaFence` barrier op inside `replica`'s Raft log (`AC-T1.14.5`,
/// `safe-to-rerun`). Retries across concurrent writes or leadership changes until `until`.
pub fn install_schema_fence_sync(
    replica: &ReplicaHandle,
    schema_version: u64,
    lease_horizon_hlc: u64,
    prior_lease_horizon_hlc: u64,
    until: Instant,
) -> Result<AppliedReadPoint, Refusal> {
    install_range_fence_sync(
        replica,
        vec![RangeFenceOp::SetSchemaFence {
            schema_version,
            lease_horizon_hlc,
            prior_lease_horizon_hlc,
        }],
        until,
    )
}

/// Proposes a Raft `PgIntentOp::Stage` write stamped with `expected_schema_version` directly onto
/// `replica`, returning the raw `Refusal` so integration tests verify Raft-apply fencing fail-closed
/// (`AC-T1.14.5`).
pub fn propose_schema_fenced_write_sync(
    replica: &ReplicaHandle,
    group: GroupId,
    expected_schema_version: Option<u64>,
    until: Instant,
) -> Result<(), Refusal> {
    let rp = replica.read_index_pg(until)?;
    let txn = crate::replication::PgIntentTxnId {
        coordinator: 1,
        epoch: 1,
        seq: 888,
    };
    let prepared = ReplicatedPrepared::pg_intent_control(
        Point {
            index: rp.applied_index,
            term: rp.applied_term,
        },
        crate::replication::PgIntentOp::Stage {
            txn,
            anchor_group: group.0,
            priority: crate::replication::PgIntentPriority {
                begin_hlc: 100,
                txn,
            },
            commit_ts: 200,
            staging_participants: None,
            validate_reads: false,
            snapshot_index: rp.applied_index,
        },
    )
    .with_expected_schema_version(expected_schema_version);
    replica
        .propose_pg_prepared_sync(prepared, 0, until)
        .map(|_| ())
}

/// Linearizably refreshes `PgDatabases`'s cached [`PgCatalog`] from Group 1 (`safe-to-rerun`).
pub(crate) fn refresh_linearizable_catalog(
    databases: &Arc<PgDatabases>,
    until: Instant,
) -> PgCatalog {
    sync_linearizable_catalog(databases, until)
}

fn sync_linearizable_catalog(databases: &Arc<PgDatabases>, until: Instant) -> PgCatalog {
    let control = databases.control();
    if let Some(replica) = &control.home().replica
        && replica.read_index_pg(until).is_ok()
        && let Ok(fresh) = load_persisted_catalog(&control.home().db, databases.default_lead())
    {
        databases.set_catalog(Arc::new(fresh.clone()));
        return fresh;
    }
    (*databases.catalog()).clone()
}

/// Request parameters for [`activate_escrow_grant`] (`AC-T1.14.7`).
#[derive(Debug, Clone)]
pub struct ActivateEscrowRequest {
    pub database: String,
    pub key: EscrowKey,
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub int_type: EscrowIntType,
    pub owner_group: GroupId,
    pub holders: BTreeSet<GroupId>,
    pub preferred_requester: Option<(GroupId, i128)>,
}

/// Outcome of [`replenish_or_check_escrow`] after local allowance exhaustion (`AC-T1.14.7`).
#[derive(Debug, Clone)]
pub enum EscrowReplenishOutcome {
    /// Fresh (or concurrently replenished) grant is ready; caller retries local add at `grant.epoch`.
    RetryGrant(Box<EscrowGrant>),
    /// Row was concurrently deleted; caller should fall back to normal owner execution (`UPDATE 0`).
    RowMissing,
    /// Row became ineligible for escrow; caller should fall back to normal owner execution.
    FallbackToOwner,
}

/// Activates a standing Doppel local escrow grant for one hot integer column cell across
/// `holders ∪ {owner_group}` (`AC-T1.14.7`, `no-shared-writes`, `never-trade-functionality`).
pub fn activate_escrow_grant(
    databases: &Arc<PgDatabases>,
    req: ActivateEscrowRequest,
    until: Instant,
) -> Result<Option<EscrowGrant>, PgError> {
    let _ctrl = databases.lock_escrow_control();
    activate_escrow_grant_locked(databases, req, until)
}

fn escrow_blocked_by_active_reshard(
    row: &DatabaseRow,
    table_oid: u32,
    owner_group: GroupId,
    holders: &BTreeSet<GroupId>,
) -> bool {
    row.ranges.active_reshard_jobs.values().any(|job| {
        job.table_oid == table_oid
            || job.from == owner_group
            || job.to == owner_group
            || holders.contains(&job.from)
            || holders.contains(&job.to)
    })
}

fn activate_escrow_grant_locked(
    databases: &Arc<PgDatabases>,
    req: ActivateEscrowRequest,
    until: Instant,
) -> Result<Option<EscrowGrant>, PgError> {
    let Some(hub) = databases.remote_hub().cloned() else {
        return Ok(None);
    };
    if req.holders.is_empty() || req.holders.contains(&req.owner_group) {
        return Ok(None);
    }

    // Check existing catalog state linearizably; skip activation during an active online reshard
    // touching this table or any participant group, and resume any interrupted revocation cleanly.
    let fresh_cat = sync_linearizable_catalog(databases, until);
    if let Some(row) = fresh_cat.databases.get(&req.database)
        && escrow_blocked_by_active_reshard(row, req.key.table_oid, req.owner_group, &req.holders)
    {
        return Ok(None);
    }
    let existing = fresh_cat
        .databases
        .get(&req.database)
        .and_then(|row| row.ranges.escrow_grants.get(&req.key).cloned());
    if let Some(grant) = existing {
        match grant.state {
            EscrowGrantState::Active => return Ok(Some(grant)),
            EscrowGrantState::Preparing => return Ok(None),
            EscrowGrantState::Revoking => {
                let _ = revoke_escrow_grant_locked(databases, &req.database, &req.key, until)?;
            }
        }
    }

    // Inspect target row on `owner_group` (triggers, secondary indexes, CHECK bounds, base value).
    let inspect = call_control_with_leader_wait(databases, req.owner_group, until, || {
        hub.escrow_inspect_row_on_group(
            &req.database,
            req.owner_group,
            EscrowInspectRowArgs {
                table_name: req.table_name.clone(),
                pk_column: req.pk_column.clone(),
                pk_type_oid: req.pk_type_oid,
                pk_key: req.key.pk_key.clone(),
                col_name: req.key.col_name.clone(),
            },
            until,
        )
    })?;
    if !inspect.eligible {
        return Ok(None);
    }
    let Some(base_value) = inspect.base_value else {
        return Ok(None);
    };
    let (type_min, type_max) = req.int_type.type_bounds();
    let eff_min = inspect.check_min.map_or(type_min, |c| type_min.max(c));
    let eff_max = inspect.check_max.map_or(type_max, |c| type_max.min(c));
    if eff_min > eff_max || base_value < eff_min || base_value > eff_max {
        return Ok(None);
    }

    let Some(allowances) = split_escrow_allowance(
        base_value,
        eff_min,
        eff_max,
        req.owner_group,
        &req.holders,
        req.preferred_requester,
    ) else {
        return Ok(None);
    };

    // Step 0 (`B3`, `no-shared-writes`): atomically reserve a cluster-wide unique monotonic
    // `epoch` and record `EscrowGrantState::Preparing` in Group 1 BEFORE installing any parts so
    // two nodes can never pick the same `epoch` or race cleanup on the same `EscrowKey`.
    enum PrepareOutcome {
        Reserved(u64),
        AlreadyActive(Box<EscrowGrant>),
        Skip,
    }
    let (_, prep_outcome) = mutate_persisted_catalog(databases, until, |cur| {
        if let Some(existing) = cur
            .databases
            .get(&req.database)
            .and_then(|r| r.ranges.escrow_grants.get(&req.key))
        {
            return Ok(CatalogStep::NoOp(
                if existing.state == EscrowGrantState::Active {
                    PrepareOutcome::AlreadyActive(Box::new(existing.clone()))
                } else {
                    PrepareOutcome::Skip
                },
            ));
        }
        if cur.databases.get(&req.database).is_some_and(|r| {
            escrow_blocked_by_active_reshard(r, req.key.table_oid, req.owner_group, &req.holders)
        }) {
            return Ok(CatalogStep::NoOp(PrepareOutcome::Skip));
        }
        let (next, prepared) = cur.begin_prepare_escrow_grant(ActivateEscrowGrantArgs {
            database: req.database.clone(),
            key: req.key.clone(),
            table_name: req.table_name.clone(),
            pk_column: req.pk_column.clone(),
            pk_type_oid: req.pk_type_oid,
            int_type: req.int_type,
            epoch: 0,
            owner_group: req.owner_group,
            holders: req.holders.clone(),
            eff_min,
            eff_max,
            base_value,
        })?;
        Ok(CatalogStep::Write(
            next,
            PrepareOutcome::Reserved(prepared.epoch),
        ))
    })
    .map_err(|e| e.to_pg_error())?;

    let epoch = match prep_outcome {
        PrepareOutcome::Reserved(ep) => ep,
        PrepareOutcome::AlreadyActive(grant) => return Ok(Some(*grant)),
        PrepareOutcome::Skip => return Ok(None),
    };

    let cleanup_prepared = |groups: &[GroupId]| {
        for &g in groups {
            let _ = hub.escrow_delete_part_on_group(
                &req.database,
                g,
                EscrowDeletePartArgs {
                    table_oid: req.key.table_oid,
                    pk_key: req.key.pk_key.clone(),
                    col_name: req.key.col_name.clone(),
                    epoch,
                },
                until,
            );
        }
        let _ = mutate_persisted_catalog(databases, until, |cur| {
            match cur.abort_prepare_escrow_grant(&req.database, &req.key, epoch)? {
                Some(next) => Ok(CatalogStep::Write(next, ())),
                None => Ok(CatalogStep::NoOp(())),
            }
        });
    };

    // 1. Install local parts on all non-owner holder groups FIRST (exclusively for our reserved `epoch`).
    let mut installed_holders = Vec::with_capacity(req.holders.len());
    for &holder in &req.holders {
        let Some(allow) = allowances.get(&holder) else {
            cleanup_prepared(&installed_holders);
            return Ok(None);
        };
        if let Err(err) = call_control_with_leader_wait(databases, holder, until, || {
            hub.escrow_install_part_on_group(
                &req.database,
                holder,
                EscrowInstallPartArgs {
                    table_oid: req.key.table_oid,
                    table_name: req.table_name.clone(),
                    pk_column: req.pk_column.clone(),
                    pk_type_oid: req.pk_type_oid,
                    pk_key: req.key.pk_key.clone(),
                    col_name: req.key.col_name.clone(),
                    epoch,
                    pos_remaining: allow.pos_remaining,
                    neg_remaining: allow.neg_remaining,
                    expected_owner_base: None,
                },
                until,
            )
        }) {
            cleanup_prepared(&installed_holders);
            if crate::postgres::remote::is_stale_range_pg_error(&err) {
                return Ok(None);
            }
            return Err(err);
        }
        installed_holders.push(holder);
    }

    // 2. Install local part on `owner_group` verifying `base_value` atomically inside the same
    //    Raft transaction so any concurrent direct write to `owner_group` causes clean retry.
    let Some(owner_allow) = allowances.get(&req.owner_group) else {
        cleanup_prepared(&installed_holders);
        return Ok(None);
    };
    let owner_res = call_control_with_leader_wait(databases, req.owner_group, until, || {
        hub.escrow_install_part_on_group(
            &req.database,
            req.owner_group,
            EscrowInstallPartArgs {
                table_oid: req.key.table_oid,
                table_name: req.table_name.clone(),
                pk_column: req.pk_column.clone(),
                pk_type_oid: req.pk_type_oid,
                pk_key: req.key.pk_key.clone(),
                col_name: req.key.col_name.clone(),
                epoch,
                pos_remaining: owner_allow.pos_remaining,
                neg_remaining: owner_allow.neg_remaining,
                expected_owner_base: Some(base_value),
            },
            until,
        )
    });
    if let Err(err) = owner_res {
        cleanup_prepared(&installed_holders);
        if crate::postgres::remote::is_stale_range_pg_error(&err) {
            return Ok(None);
        }
        return Err(err);
    }
    installed_holders.push(req.owner_group);

    // 3. Publish `Preparing(epoch) -> Active(epoch)` atomically in Group 1 Raft log.
    let (_, published) = mutate_persisted_catalog(databases, until, |cur| {
        if cur.databases.get(&req.database).is_some_and(|r| {
            escrow_blocked_by_active_reshard(r, req.key.table_oid, req.owner_group, &req.holders)
        }) {
            return Ok(CatalogStep::NoOp(None));
        }
        match cur.publish_active_escrow_grant(&req.database, &req.key, epoch)? {
            Some((next, grant)) => Ok(CatalogStep::Write(next, Some(grant))),
            None => Ok(CatalogStep::NoOp(None)),
        }
    })
    .map_err(|e| e.to_pg_error())?;

    if published.is_none() {
        cleanup_prepared(&installed_holders);
    }
    Ok(published)
}

/// Crash-safe, idempotent revocation of one Doppel local escrow grant (`AC-T1.14.7`,
/// `safe-to-rerun`):
/// 1. Transition `Active(epoch) -> Revoking(epoch)` in control catalog (idempotent if already `Revoking`).
/// 2. Replicate `SetEscrowFence(epoch + 1)` on every participant and read each committed `delta_sum`.
/// 3. Fold `total_delta = sum(delta_sum_g)` onto `owner_group` idempotently via `__amphora_pg_escrow_folded`.
/// 4. Delete holder rows for `epoch` on all participants.
/// 5. Remove grant from control catalog.
///
/// Returns `Ok(Some(new_base_value))` when folded onto an existing row, or `Ok(None)` when absent.
pub fn revoke_escrow_grant(
    databases: &Arc<PgDatabases>,
    database: &str,
    key: &EscrowKey,
    until: Instant,
) -> Result<Option<i128>, PgError> {
    let _ctrl = databases.lock_escrow_control();
    revoke_escrow_grant_locked(databases, database, key, until)
}

fn revoke_escrow_grant_locked(
    databases: &Arc<PgDatabases>,
    database: &str,
    key: &EscrowKey,
    until: Instant,
) -> Result<Option<i128>, PgError> {
    let Some(hub) = databases.remote_hub().cloned() else {
        return Ok(None);
    };

    // Step 1: Transition `Active(epoch) -> Revoking(epoch)` in Group 1 catalog.
    let (_, grant_opt) = mutate_persisted_catalog(databases, until, |cur| {
        match cur.begin_revoke_escrow_grant(database, key)? {
            None => Ok(CatalogStep::NoOp(None)),
            Some((next, grant)) => {
                if next.epoch == cur.epoch {
                    Ok(CatalogStep::NoOp(Some(grant)))
                } else {
                    Ok(CatalogStep::Write(next, Some(grant)))
                }
            }
        }
    })
    .map_err(|e| e.to_pg_error())?;

    let Some(grant) = grant_opt else {
        return Ok(None);
    };

    // Step 2: Durably fence `epoch` (`SetEscrowFence(epoch + 1)`) and read committed `delta_sum`
    // from every participant (`holders ∪ {owner_group}`).
    let fence_min_epoch = grant.epoch.saturating_add(1);
    let participants = grant.all_participants();
    let mut total_delta: i128 = 0;
    for &g in &participants {
        let part_delta = call_control_with_leader_wait(databases, g, until, || {
            hub.escrow_fence_and_read_delta_on_group(
                database,
                g,
                EscrowFenceReadArgs {
                    table_oid: grant.key.table_oid,
                    pk_key: grant.key.pk_key.clone(),
                    col_name: grant.key.col_name.clone(),
                    epoch: grant.epoch,
                    fence_min_epoch,
                },
                until,
            )
        })?;
        total_delta = total_delta.checked_add(part_delta).ok_or_else(|| {
            PgError::error(SqlState::new("22003"), grant.int_type.overflow_message())
        })?;
    }

    // Step 3: Idempotently fold `total_delta` onto `owner_group` keyed by `(key, epoch)`.
    let new_base_value =
        call_control_with_leader_wait(databases, grant.owner_group, until, || {
            hub.escrow_fold_on_owner_group(
                database,
                grant.owner_group,
                EscrowFoldArgs {
                    table_oid: grant.key.table_oid,
                    table_name: grant.table_name.clone(),
                    pk_column: grant.pk_column.clone(),
                    pk_type_oid: grant.pk_type_oid,
                    pk_key: grant.key.pk_key.clone(),
                    col_name: grant.key.col_name.clone(),
                    int_type: grant.int_type,
                    epoch: grant.epoch,
                    total_delta,
                },
                until,
            )
        })?;

    // Step 4: Delete holder part rows for `epoch` on all participants (ONLY AFTER Step 3).
    for &g in &participants {
        call_control_with_leader_wait(databases, g, until, || {
            hub.escrow_delete_part_on_group(
                database,
                g,
                EscrowDeletePartArgs {
                    table_oid: grant.key.table_oid,
                    pk_key: grant.key.pk_key.clone(),
                    col_name: grant.key.col_name.clone(),
                    epoch: grant.epoch,
                },
                until,
            )
        })?;
    }

    // Step 5: Remove grant from Group 1 control catalog.
    let _ = mutate_persisted_catalog(databases, until, |cur| {
        match cur.finish_revoke_escrow_grant(database, key, grant.epoch)? {
            Some(next) => Ok(CatalogStep::Write(next, ())),
            None => Ok(CatalogStep::NoOp(())),
        }
    })
    .map_err(|e| e.to_pg_error())?;

    databases.record_escrow_revocation();
    if let Some(db) = databases.open_database_by_name(database) {
        db.reset_escrow_traffic_key(key);
    }
    Ok(new_base_value)
}

/// Revokes all active or revoking escrow grants on `table_oid` (optionally narrowed to one
/// `pk_filter`; `AC-T1.14.7`).
pub fn revoke_escrow_grants_for_table(
    databases: &Arc<PgDatabases>,
    database: &str,
    table_oid: u32,
    pk_filter: Option<&str>,
    until: Instant,
) -> Result<(), PgError> {
    let keys: Vec<EscrowKey> = sync_linearizable_catalog(databases, until)
        .databases
        .get(database)
        .map(|row| {
            row.ranges
                .escrow_grants
                .keys()
                .filter(|k| k.table_oid == table_oid && pk_filter.is_none_or(|pk| k.pk_key == pk))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    if keys.is_empty() {
        return Ok(());
    }
    let _ctrl = databases.lock_escrow_control();
    for key in &keys {
        let _ = revoke_escrow_grant_locked(databases, database, key, until)?;
    }
    if pk_filter.is_none()
        && let Some(db) = databases.open_database_by_name(database)
    {
        db.reset_escrow_traffic_table(table_oid);
    }
    Ok(())
}

/// Revokes every escrow grant referencing any group in `groups` or `table_oid` (used by online
/// SQL reshard pre-cutover & retirement so physical groups with uncollected parts are NEVER
/// cut over or retired before folding; `AC-T1.14.7`).
pub fn revoke_escrow_grants_for_groups(
    databases: &Arc<PgDatabases>,
    database: &str,
    groups: &[GroupId],
    table_oid: Option<u32>,
    until: Instant,
) -> Result<(), PgError> {
    let keys: Vec<EscrowKey> = sync_linearizable_catalog(databases, until)
        .databases
        .get(database)
        .map(|row| {
            row.ranges
                .escrow_grants
                .values()
                .filter(|grant| {
                    table_oid.is_some_and(|oid| grant.key.table_oid == oid)
                        || groups.iter().any(|&g| grant.includes_group(g))
                })
                .map(|grant| grant.key.clone())
                .collect()
        })
        .unwrap_or_default();
    if keys.is_empty() {
        return Ok(());
    }
    let _ctrl = databases.lock_escrow_control();
    for key in &keys {
        let _ = revoke_escrow_grant_locked(databases, database, key, until)?;
    }
    Ok(())
}

/// Handles local allowance exhaustion on `requester` for `key` at `observed_epoch`:
/// 1. If another writer already replenished past `observed_epoch`, returns that newer grant.
/// 2. Otherwise revokes & folds `observed_epoch` onto `owner_group` to obtain exact global `B_new`.
/// 3. Evaluates `B_new + delta`:
///    - Out of `[type_min, type_max]` -> returns exact PostgreSQL 19 SQLSTATE `22003`.
///    - Out of `[eff_min, eff_max]` -> returns exact PostgreSQL 19 SQLSTATE `23514`.
///    - Valid globally -> re-grants with `requester` guaranteed `>= |delta|` allowance so global
///      headroom NEVER causes a false rejection (`AC-T1.14.7`).
pub fn replenish_or_check_escrow(
    databases: &Arc<PgDatabases>,
    database: &str,
    key: &EscrowKey,
    requester: GroupId,
    delta: i128,
    observed_epoch: u64,
    until: Instant,
) -> Result<EscrowReplenishOutcome, PgError> {
    let _ctrl = databases.lock_escrow_control();
    let current = sync_linearizable_catalog(databases, until)
        .databases
        .get(database)
        .and_then(|row| row.ranges.escrow_grants.get(key).cloned());
    let Some(grant) = current else {
        return Ok(EscrowReplenishOutcome::FallbackToOwner);
    };
    if grant.state == EscrowGrantState::Active
        && grant.epoch > observed_epoch
        && grant.includes_group(requester)
    {
        return Ok(EscrowReplenishOutcome::RetryGrant(Box::new(grant)));
    }

    let Some(new_base) = revoke_escrow_grant_locked(databases, database, key, until)? else {
        return Ok(EscrowReplenishOutcome::RowMissing);
    };
    match evaluate_post_fold_delta(
        new_base,
        delta,
        grant.type_min,
        grant.type_max,
        grant.eff_min,
        grant.eff_max,
    ) {
        PostFoldEvaluation::TypeOverflow => Err(PgError::error(
            SqlState::new("22003"),
            grant.int_type.overflow_message(),
        )),
        PostFoldEvaluation::CheckViolation => Err(PgError::error(
            SqlState::new("23514"),
            format!(
                "new row for relation \"{}\" violates check constraint",
                grant.table_name
            ),
        )),
        PostFoldEvaluation::Valid(_) => {
            let mut holders = grant.holders.clone();
            if requester != grant.owner_group {
                holders.insert(requester);
            }
            let regranted = activate_escrow_grant_locked(
                databases,
                ActivateEscrowRequest {
                    database: database.to_owned(),
                    key: grant.key.clone(),
                    table_name: grant.table_name.clone(),
                    pk_column: grant.pk_column.clone(),
                    pk_type_oid: grant.pk_type_oid,
                    int_type: grant.int_type,
                    owner_group: grant.owner_group,
                    holders,
                    preferred_requester: Some((requester, delta)),
                },
                until,
            )?;
            databases.record_escrow_replenish();
            match regranted {
                Some(new_grant) => Ok(EscrowReplenishOutcome::RetryGrant(Box::new(new_grant))),
                None => Ok(EscrowReplenishOutcome::FallbackToOwner),
            }
        }
    }
}

/// High-level result of executing `CREATE DATABASE`, `DROP DATABASE`, or online multi-range F1
/// DDL (`execute.rs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DatabaseOpDone {
    Created,
    Dropped {
        notice: Option<String>,
    },
    OnlineDdl {
        tag: &'static str,
        notice: Option<String>,
    },
}

/// Request payload driving [`run_online_ddl`] across all ranges of a split database (`AC-T1.14.5`).
#[derive(Debug, Clone)]
pub struct OnlineDdlRequest {
    pub database: String,
    pub table_oid: u32,
    pub pk_column: Option<String>,
    pub pk_columns: Vec<String>,
    pub pk_column_types: Vec<u32>,
    pub index_column_types: Vec<u32>,
    pub spec: OnlineDdlSpec,
    pub goal: JobGoal,
    pub target_groups: Vec<GroupId>,
    pub command_tag: &'static str,
}

fn quote_ddl_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn build_phase_ddl_sql(
    spec: &OnlineDdlSpec,
    goal: JobGoal,
    to: SchemaElementState,
) -> Option<String> {
    match (goal, to, spec) {
        (
            JobGoal::Add,
            SchemaElementState::WriteOnly,
            OnlineDdlSpec::AddColumn {
                table_name,
                column_name,
                column_type_sql,
                default_sql,
                not_null,
            },
        ) => {
            let mut sql = format!(
                "ALTER TABLE {} ADD COLUMN {} {column_type_sql}",
                quote_ddl_ident(table_name),
                quote_ddl_ident(column_name),
            );
            if *not_null {
                sql.push_str(" NOT NULL");
            }
            if let Some(def) = default_sql {
                sql.push_str(" DEFAULT ");
                sql.push_str(def);
            }
            Some(sql)
        }
        (
            JobGoal::Add,
            SchemaElementState::WriteOnly,
            OnlineDdlSpec::CreateIndex {
                table_name,
                index_name,
                columns_sql,
                unique,
                ..
            },
        ) => {
            let uniq = if *unique { "UNIQUE " } else { "" };
            let cols = columns_sql
                .iter()
                .map(|c| quote_ddl_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            Some(format!(
                "CREATE {uniq}INDEX IF NOT EXISTS {} ON {}({cols})",
                quote_ddl_ident(index_name),
                quote_ddl_ident(table_name),
            ))
        }
        (
            JobGoal::Drop | JobGoal::Revert(_),
            SchemaElementState::Absent,
            OnlineDdlSpec::DropColumn {
                table_name,
                column_name,
            }
            | OnlineDdlSpec::AddColumn {
                table_name,
                column_name,
                ..
            },
        ) => Some(format!(
            "ALTER TABLE {} DROP COLUMN {}",
            quote_ddl_ident(table_name),
            quote_ddl_ident(column_name),
        )),
        (
            JobGoal::Drop | JobGoal::Revert(_),
            SchemaElementState::Absent,
            OnlineDdlSpec::DropIndex { index_name, .. }
            | OnlineDdlSpec::CreateIndex { index_name, .. },
        ) => Some(format!(
            "DROP INDEX IF EXISTS {}",
            quote_ddl_ident(index_name)
        )),
        _ => None,
    }
}

/// Real bounded clock backing [`SchemaCoordinator`] during online multi-range DDL (`AC-T1.14.5`).
///
/// Tracks an active-adoption floor: once every live cluster voter has explicitly adopted version
/// `v + 1` (via `AdoptSchemaLease`), no live node holds an earlier lease so `earliest_ns` advances
/// past `prior_lease_horizon_hlc`; when any peer is unreachable, `earliest_ns` tracks wall HLC
/// strictly so passive F1 lease expiry preserves `|v_a - v_b| <= 1`.
struct HostLeaseClock {
    adopted_floor_hlc: std::sync::atomic::AtomicU64,
}

impl HostLeaseClock {
    fn new() -> Self {
        Self {
            adopted_floor_hlc: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn mark_all_live_adopted(&self, past_horizon: u64) {
        let next = past_horizon.saturating_add(1);
        self.adopted_floor_hlc.fetch_max(next, Ordering::Release);
    }
}

impl BoundedClock for HostLeaseClock {
    fn now_bounds(&self) -> TimeInterval {
        let hlc = advance_hlc_ns(0);
        let floor = self.adopted_floor_hlc.load(Ordering::Acquire);
        let t = hlc.max(floor);
        TimeInterval {
            earliest_ns: t,
            latest_ns: t,
        }
    }
}

impl LeaseClock for HostLeaseClock {
    fn reading(&self) -> Result<TimeInterval, SchemaRefusal> {
        Ok(self.now_bounds())
    }
}

/// Durable [`SchemaStore`] backed by control group 1's [`PgCatalog`] (`AC-T1.14.5`).
struct PgCatalogSchemaStore<'a> {
    databases: &'a Arc<PgDatabases>,
    database: String,
    spec: OnlineDdlSpec,
    target_groups: Vec<GroupId>,
    until: Instant,
}

impl PgCatalogSchemaStore<'_> {
    fn table_schema_from_cat(
        &self,
        cat: &PgCatalog,
        table_id: u64,
    ) -> Result<TableSchema, SchemaRefusal> {
        let row = cat
            .databases
            .get(&self.database)
            .ok_or(SchemaRefusal::UnknownTable { table_id })?;
        if let Some(table) = row.schema_f1().tables.get(&table_id) {
            return Ok(table.clone());
        }
        Ok(TableSchema {
            table_id,
            version: row.schema_version(),
            elements: Vec::new(),
            lease_horizon_hlc: row.schema_f1().lease_horizon_hlc,
            prior_lease_horizon_hlc: row.schema_f1().prior_lease_horizon_hlc,
        })
    }

    fn save_range_progress(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        group: GroupId,
        progress: RangeBackfillProgress,
    ) -> Result<(), SchemaRefusal> {
        let _ = commit_catalog_update(self.databases, self.until, |cat| {
            let row =
                cat.databases
                    .get(&self.database)
                    .ok_or_else(|| CatalogError::DoesNotExist {
                        name: self.database.clone(),
                    })?;
            let existing_cursor = row
                .schema_f1()
                .active_jobs
                .get(&(table_id, element_id))
                .and_then(|a| a.job.cursor);
            let next_cursor = existing_cursor.unwrap_or(progress.cursor);
            let next = cat.record_backfill_cursor(RecordBackfillCursorArgs {
                database: self.database.clone(),
                table_id,
                element_id,
                job_id,
                expected_version,
                expected_cursor: existing_cursor,
                next_cursor,
                range_progress: Some((group, progress)),
            })?;
            Ok(Some((next, ())))
        })
        .map_err(|_| SchemaRefusal::StoreUnavailable)?;
        Ok(())
    }
}

impl SchemaStore for PgCatalogSchemaStore<'_> {
    fn load(&self, table_id: u64) -> Result<TableSchema, SchemaRefusal> {
        let cat = self.databases.catalog();
        self.table_schema_from_cat(&cat, table_id)
    }

    fn load_with_job(
        &self,
        table_id: u64,
        element_id: u64,
    ) -> Result<(TableSchema, Option<SchemaJob>), SchemaRefusal> {
        let cat = self.databases.catalog();
        let table = self.table_schema_from_cat(&cat, table_id)?;
        let job = cat
            .databases
            .get(&self.database)
            .and_then(|r| r.schema_f1().active_jobs.get(&(table_id, element_id)))
            .map(|a| a.job);
        Ok((table, job))
    }

    fn grant_lease(
        &self,
        table_id: u64,
        now_latest_hlc: u64,
        term_ns: u64,
    ) -> Result<LeaseGrant, SchemaRefusal> {
        let (_, grant) = commit_catalog_update(self.databases, self.until, |cat| {
            let (next, grant) = cat.grant_schema_lease(GrantSchemaLeaseArgs {
                database: self.database.clone(),
                table_id,
                now_latest_hlc,
                term_ns,
            })?;
            Ok(Some((next, grant)))
        })
        .map_err(|_| SchemaRefusal::StoreUnavailable)?;
        Ok(grant)
    }

    fn compare_and_advance(
        &self,
        table_id: u64,
        expected_version: u64,
        element_id: u64,
        job_id: u64,
        from: SchemaElementState,
        to: SchemaElementState,
    ) -> Result<TableSchema, SchemaRefusal> {
        let (_, table) = commit_catalog_update(self.databases, self.until, |cat| {
            let (next, table, _) = cat.commit_schema_step(CommitSchemaStepArgs {
                database: self.database.clone(),
                table_id,
                expected_version,
                element_id,
                job_id,
                from,
                to,
            })?;
            Ok(Some((next, table)))
        })
        .map_err(|_| SchemaRefusal::VersionConflict {
            table_id,
            expected: expected_version,
            found: expected_version,
        })?;
        Ok(table)
    }

    fn begin_job(
        &self,
        table_id: u64,
        element_id: u64,
        kind: SchemaElementKind,
        goal: JobGoal,
    ) -> Result<SchemaJob, SchemaRefusal> {
        let (_, active) = commit_catalog_update(self.databases, self.until, |cat| {
            let (next, active) = cat.advance_schema_job(AdvanceSchemaJobArgs {
                database: self.database.clone(),
                table_id,
                element_id: if element_id == 0 {
                    None
                } else {
                    Some(element_id)
                },
                kind,
                goal,
                spec: self.spec.clone(),
                target_groups: self.target_groups.clone(),
            })?;
            Ok(Some((next, active)))
        })
        .map_err(|_| SchemaRefusal::TransitionInFlight {
            table_id,
            element_id,
        })?;
        Ok(active.job)
    }

    fn job(&self, table_id: u64, element_id: u64) -> Result<Option<SchemaJob>, SchemaRefusal> {
        let cat = self.databases.catalog();
        Ok(cat
            .databases
            .get(&self.database)
            .and_then(|r| r.schema_f1().active_jobs.get(&(table_id, element_id)))
            .map(|a| a.job))
    }

    fn save_cursor(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        expected: Option<BackfillCursor>,
        next: BackfillCursor,
    ) -> Result<(), SchemaRefusal> {
        let _ = commit_catalog_update(self.databases, self.until, |cat| {
            let updated = cat.record_backfill_cursor(RecordBackfillCursorArgs {
                database: self.database.clone(),
                table_id,
                element_id,
                job_id,
                expected_version,
                expected_cursor: expected,
                next_cursor: next,
                range_progress: None,
            })?;
            Ok(Some((updated, ())))
        })
        .map_err(|_| SchemaRefusal::CursorConflict {
            table_id,
            element_id,
        })?;
        Ok(())
    }

    fn revert_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        reason: RevertReason,
    ) -> Result<SchemaJob, SchemaRefusal> {
        let (_, job) = commit_catalog_update(self.databases, self.until, |cat| {
            let (next, job) = cat.abort_schema_job(AbortSchemaJobArgs {
                database: self.database.clone(),
                table_id,
                element_id,
                job_id,
                reason,
            })?;
            Ok(Some((next, job)))
        })
        .map_err(|_| SchemaRefusal::StoreUnavailable)?;
        Ok(job)
    }

    fn finish_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        state: SchemaElementState,
    ) -> Result<(), SchemaRefusal> {
        let _ = commit_catalog_update(self.databases, self.until, |cat| {
            let next = cat.finish_schema_job(FinishSchemaJobArgs {
                database: self.database.clone(),
                table_id,
                element_id,
                job_id,
                expected_version,
                state,
            })?;
            Ok(Some((next, ())))
        })
        .map_err(|_| SchemaRefusal::StoreUnavailable)?;
        Ok(())
    }
}

type PendingUniqueRow = (GroupId, String, Vec<Option<String>>);

/// Multi-range [`BackfillTarget`] driving bounded, paced, idempotent `WriteOnly` backfill across
/// every range group of a split table via [`RemotePgHub`] (`AC-T1.14.5`).
struct MultiRangeBackfillTarget<'a> {
    store: &'a PgCatalogSchemaStore<'a>,
    hub: Option<Arc<RemotePgHub>>,
    database: String,
    table_id: u64,
    element_id: u64,
    job_id: u64,
    write_only_version: u64,
    pk_column: Option<String>,
    pk_columns: Vec<String>,
    pk_column_types: Vec<u32>,
    index_column_types: Vec<u32>,
    spec: OnlineDdlSpec,
    target_groups: Vec<GroupId>,
    unique_owner_groups: Vec<GroupId>,
    until: Instant,
    fence: Option<StorageFence>,
    next_group_idx: usize,
    per_group_after_pk: BTreeMap<GroupId, Option<i64>>,
    per_group_rows: BTreeMap<GroupId, u64>,
    progress_seq: u64,
    last_batch_elapsed_ns: u64,
    last_error: Mutex<Option<PgError>>,
    pending_unique_rows: Mutex<Vec<PendingUniqueRow>>,
}

impl MultiRangeBackfillTarget<'_> {
    fn verify_source_row_matches(
        &self,
        hub: &Arc<RemotePgHub>,
        source_group: GroupId,
        table_name: &str,
        columns_sql: &[String],
        owner_pk: &str,
        expected_cells: &[Option<String>],
    ) -> Result<bool, PgError> {
        if self.pk_columns.is_empty() {
            // Keyless table: `owner_pk` is `"g<group>:<rowid>"`.
            let Some((_, rid_str)) = owner_pk.split_once(':') else {
                return Ok(true);
            };
            let Ok(rid) = rid_str.parse::<i64>() else {
                return Ok(true);
            };
            let outcome = hub.run_backfill_batch_on_group(
                &self.database,
                source_group,
                BackfillBatchArgs {
                    expected_schema_version: self.write_only_version,
                    table_name: table_name.to_owned(),
                    pk_column: "rowid".to_owned(),
                    after_pk: Some(rid.saturating_sub(1)),
                    max_rows: 1,
                    action: BackfillBatchAction::VerifyIndexRange {
                        index_name: String::new(),
                        columns: columns_sql.to_vec(),
                        unique: true,
                        nulls_not_distinct: true,
                        pk_columns: Vec::new(),
                    },
                },
                self.until,
            )?;
            return Ok(outcome
                .unique_rows
                .iter()
                .any(|(pk, cells)| pk == owner_pk && cells == expected_cells));
        }
        let pk_parts: Vec<&str> = owner_pk.split('\0').collect();
        if pk_parts.len() != self.pk_columns.len() {
            return Ok(false);
        }
        let mut predicates = Vec::with_capacity(self.pk_columns.len());
        for (idx, pk_col) in self.pk_columns.iter().enumerate() {
            let oid = self
                .pk_column_types
                .get(idx)
                .copied()
                .unwrap_or(amphora_pg_catalog::data::type_oid::TEXT);
            let lit = crate::postgres::copy::pg_text_to_sql_literal(
                oid,
                pk_parts.get(idx).copied().unwrap_or(""),
            );
            predicates.push(format!("{} = {lit}", quote_ddl_ident(pk_col)));
        }
        let sel_cols = columns_sql
            .iter()
            .map(|c| quote_ddl_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let select_sql = format!(
            "SELECT {sel_cols} FROM {} WHERE {}",
            quote_ddl_ident(table_name),
            predicates.join(" AND ")
        );
        let rows = hub.query_rows_linearizable_on_group(
            &self.database,
            source_group,
            self.write_only_version,
            select_sql,
            self.until,
        )?;
        Ok(rows.len() == 1 && rows.first().is_some_and(|row| row == expected_cells))
    }
    fn record_error(&self, err: PgError) {
        let mut slot = self
            .last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *slot = Some(err);
    }

    fn take_last_error(&self) -> Option<PgError> {
        self.last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    fn admit_fence(&mut self, incoming: StorageFence) -> Result<(), SchemaRefusal> {
        if let Some(current) = self.fence
            && incoming < current
        {
            return Err(SchemaRefusal::StorageFenced {
                fence: incoming,
                current,
            });
        }
        self.fence = Some(incoming);
        Ok(())
    }

    fn backfill_action(&self) -> Option<BackfillBatchAction> {
        match &self.spec {
            OnlineDdlSpec::AddColumn {
                column_name,
                default_sql,
                ..
            } => Some(BackfillBatchAction::FillColumnDefault {
                column_name: column_name.clone(),
                default_sql: default_sql.clone(),
            }),
            OnlineDdlSpec::CreateIndex {
                index_name,
                columns_sql,
                unique,
                nulls_not_distinct,
                ..
            } => Some(BackfillBatchAction::VerifyIndexRange {
                index_name: index_name.clone(),
                columns: columns_sql.clone(),
                unique: *unique,
                nulls_not_distinct: *nulls_not_distinct,
                pk_columns: self.pk_columns.clone(),
            }),
            OnlineDdlSpec::DropColumn { .. } | OnlineDdlSpec::DropIndex { .. } => None,
        }
    }
}

impl BackfillTarget for MultiRangeBackfillTarget<'_> {
    fn fence(&mut self, fence: StorageFence) -> Result<(), SchemaRefusal> {
        self.admit_fence(fence)
    }

    fn close_snapshot(
        &mut self,
        at_least_hlc: u64,
        fence: StorageFence,
    ) -> Result<u64, SchemaRefusal> {
        self.admit_fence(fence)?;
        Ok(advance_hlc_ns(at_least_hlc))
    }

    fn scan_visible(
        &self,
        resume: BackfillResume,
        snapshot_hlc: u64,
        limit: usize,
        out: &mut Vec<SnapshotRow>,
    ) -> Result<ScanEnd, SchemaRefusal> {
        let Some(action) = self.backfill_action() else {
            return Ok(ScanEnd::Exhausted);
        };
        let pk_column = match &action {
            BackfillBatchAction::VerifyIndexRange { unique: true, .. } => {
                self.pk_column.clone().unwrap_or_else(|| "rowid".to_owned())
            }
            _ => match self.pk_column.as_ref() {
                Some(c) => c.clone(),
                None => return Ok(ScanEnd::Exhausted),
            },
        };
        let Some(&group) = self.target_groups.get(self.next_group_idx) else {
            return Ok(ScanEnd::Exhausted);
        };
        let Some(hub) = self.hub.as_ref() else {
            return Ok(ScanEnd::Exhausted);
        };
        let after_pk = self.per_group_after_pk.get(&group).copied().flatten();
        let outcome = hub
            .run_backfill_batch_on_group(
                &self.database,
                group,
                BackfillBatchArgs {
                    expected_schema_version: self.write_only_version,
                    table_name: self.spec.table_name().to_owned(),
                    pk_column,
                    after_pk,
                    max_rows: limit.max(1),
                    action,
                },
                self.until,
            )
            .map_err(|err| {
                self.record_error(err);
                SchemaRefusal::StoreUnavailable
            })?;
        if !outcome.unique_rows.is_empty() {
            let mut pending = self
                .pending_unique_rows
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pending.extend(
                outcome
                    .unique_rows
                    .into_iter()
                    .map(|(pk, cells)| (group, pk, cells)),
            );
        }

        let min_key = match resume {
            BackfillResume::Start => 1,
            BackfillResume::After(prev) => prev.checked_add(1).ok_or(SchemaRefusal::Overflow)?,
            BackfillResume::Done => return Ok(ScanEnd::Exhausted),
        };
        let emitted = outcome.rows_scanned.max(1);
        let end_key = min_key
            .checked_add(emitted.saturating_sub(1))
            .ok_or(SchemaRefusal::Overflow)?;
        // Record progress marker row carrying `(group, last_pk, exhausted, elapsed_ns)` via
        // deterministic SnapshotRow key so `run_batch` advances the durable cursor monotonically.
        out.push(SnapshotRow {
            primary_key: end_key,
            value: outcome.rows_scanned,
            row_hlc: snapshot_hlc,
        });
        let next_group_done = outcome.exhausted;
        let is_last_group = self.next_group_idx.saturating_add(1) >= self.target_groups.len();
        let range_resume = if next_group_done {
            BackfillResume::Done
        } else {
            let next_after = outcome
                .last_pk
                .map(|pk| u64::from_le_bytes(pk.to_le_bytes()))
                .unwrap_or(end_key);
            BackfillResume::After(next_after)
        };
        let prev_rows = self.per_group_rows.get(&group).copied().unwrap_or(0);
        let _ = self.store.save_range_progress(
            self.table_id,
            self.element_id,
            self.job_id,
            self.write_only_version,
            group,
            RangeBackfillProgress {
                cursor: BackfillCursor {
                    snapshot_hlc,
                    resume: range_resume,
                },
                rows_backfilled: prev_rows.saturating_add(outcome.rows_scanned),
            },
        );
        // Stash latest outcome into interior-safe fields via `install_unless_newer`? Since
        // `scan_visible` takes `&self`, we advance `per_group_after_pk` cleanly on the caller loop
        // right after `step()` by reading back durable `active_jobs.range_cursors` from `PgCatalog`!
        let _ = (
            outcome.elapsed_ns,
            outcome.waiting_ops,
            self.progress_seq,
            &self.last_error,
        );
        if next_group_done && is_last_group {
            Ok(ScanEnd::Exhausted)
        } else {
            Ok(ScanEnd::More)
        }
    }

    fn install_unless_newer(
        &mut self,
        _row: SnapshotRow,
        guard_hlc: u64,
        fence: StorageFence,
    ) -> Result<InstallOutcome, SchemaRefusal> {
        self.admit_fence(fence)?;
        let _ = advance_hlc_ns(guard_hlc);
        let rows = {
            let mut guard = self
                .pending_unique_rows
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        if rows.is_empty() {
            return Ok(InstallOutcome::Installed);
        }
        let OnlineDdlSpec::CreateIndex {
            table_name,
            index_name,
            columns_sql,
            unique: true,
            nulls_not_distinct,
        } = self.spec.clone()
        else {
            return Ok(InstallOutcome::Installed);
        };
        let Some(hub) = self.hub.clone() else {
            return Ok(InstallOutcome::Installed);
        };
        let idx_key = unique_index_key(&table_name, &index_name);
        let idx_id = unique_index_id(&table_name, &index_name);
        for (source_group, owner_pk, cells) in rows {
            let mut parsed: Vec<Option<KeyValue>> = Vec::with_capacity(cells.len());
            for (pos, cell) in cells.iter().enumerate() {
                let oid = self
                    .index_column_types
                    .get(pos)
                    .copied()
                    .unwrap_or(amphora_pg_catalog::data::type_oid::TEXT);
                match cell {
                    None => parsed.push(None),
                    Some(text) => {
                        let kv = key_value_from_pg_text(oid, text)
                            .unwrap_or_else(|_| KeyValue::Text(text.clone()));
                        parsed.push(Some(kv));
                    }
                }
            }
            let typed_refs: Vec<(u32, Option<&KeyValue>)> = parsed
                .iter()
                .enumerate()
                .map(|(pos, opt)| {
                    let oid = self
                        .index_column_types
                        .get(pos)
                        .copied()
                        .unwrap_or(amphora_pg_catalog::data::type_oid::TEXT);
                    (oid, opt.as_ref())
                })
                .collect();
            let norm = match encode_unique_key(&typed_refs, nulls_not_distinct) {
                Ok(Some(bytes)) => bytes,
                Ok(None) => continue,
                Err(_) => return Err(SchemaRefusal::StoreUnavailable),
            };
            let Some(owner_group) =
                unique_key_owner_group_from_groups(&self.unique_owner_groups, idx_id, &norm)
            else {
                continue;
            };
            let ukey_hex = hex_encode_lower(&norm);
            let key_slot = unique_key_slot(&idx_key, &ukey_hex);
            let temp_owner = format!("__bf:{}:{owner_pk}", self.job_id);
            let op = UniqueKeyOp::Claim {
                index_key: idx_key.clone(),
                constraint_name: index_name.clone(),
                ukey_hex: ukey_hex.clone(),
                key_slot,
                owner_pk: temp_owner.clone(),
            };
            match hub.unique_key_control_on_group(&self.database, owner_group, op, self.until) {
                Ok(_) => {
                    // Claim-then-verify (`B10`, `safe-to-rerun`): claim under temporary job-tagged
                    // owner `__bf:{job_id}:{owner_pk}`, perform linearizable re-read on
                    // `source_group`, then atomically promote to `owner_pk` (`ConfirmBackfill`) or
                    // delete (`ReleaseIfOwner`). If the driver crashes mid-flight before verify /
                    // release, restart/abort sweeps all `__bf:{job_id}:*` entries cleanly!
                    let still_matches = match self.verify_source_row_matches(
                        &hub,
                        source_group,
                        &table_name,
                        &columns_sql,
                        &owner_pk,
                        &cells,
                    ) {
                        Ok(matched) => matched,
                        Err(err) => {
                            let _ = hub.unique_key_control_on_group(
                                &self.database,
                                owner_group,
                                UniqueKeyOp::ReleaseIfOwner {
                                    index_key: idx_key.clone(),
                                    ukey_hex: ukey_hex.clone(),
                                    owner_pk: temp_owner.clone(),
                                },
                                self.until,
                            );
                            self.record_error(err);
                            return Err(SchemaRefusal::StoreUnavailable);
                        }
                    };
                    if still_matches {
                        if let Err(err) = hub.unique_key_control_on_group(
                            &self.database,
                            owner_group,
                            UniqueKeyOp::ConfirmBackfill {
                                index_key: idx_key.clone(),
                                ukey_hex: ukey_hex.clone(),
                                temp_owner_pk: temp_owner,
                                real_owner_pk: owner_pk,
                            },
                            self.until,
                        ) {
                            self.record_error(err);
                            return Err(SchemaRefusal::StoreUnavailable);
                        }
                    } else if let Err(err) = hub.unique_key_control_on_group(
                        &self.database,
                        owner_group,
                        UniqueKeyOp::ReleaseIfOwner {
                            index_key: idx_key.clone(),
                            ukey_hex: ukey_hex.clone(),
                            owner_pk: temp_owner,
                        },
                        self.until,
                    ) {
                        self.record_error(err);
                        return Err(SchemaRefusal::StoreUnavailable);
                    }
                }
                Err(err) if err.code == SqlState::new("23505") => {
                    // Only treat `23505` as a real unique violation if `owner_pk` still exists on
                    // `source_group` with the scanned key (if it was concurrently deleted and a
                    // new row reused the key, this scan entry is stale, `W49-5c` B11).
                    match self.verify_source_row_matches(
                        &hub,
                        source_group,
                        &table_name,
                        &columns_sql,
                        &owner_pk,
                        &cells,
                    ) {
                        Ok(true) => {
                            self.record_error(err);
                            return Ok(InstallOutcome::Violates);
                        }
                        Ok(false) => {}
                        Err(verify_err) => {
                            self.record_error(verify_err);
                            return Err(SchemaRefusal::StoreUnavailable);
                        }
                    }
                }
                Err(err) => {
                    self.record_error(err);
                    return Err(SchemaRefusal::StoreUnavailable);
                }
            }
        }
        Ok(InstallOutcome::Installed)
    }

    fn purge(&mut self, fence: StorageFence) -> Result<u64, SchemaRefusal> {
        self.admit_fence(fence)?;
        if let OnlineDdlSpec::CreateIndex {
            table_name,
            index_name,
            unique: true,
            ..
        }
        | OnlineDdlSpec::DropIndex {
            table_name,
            index_name,
        } = &self.spec
            && let Some(hub) = self.hub.as_ref()
        {
            let idx_key = unique_index_key(table_name, index_name);
            let mut drop_groups: BTreeSet<GroupId> = self.target_groups.iter().copied().collect();
            drop_groups.extend(self.unique_owner_groups.iter().copied());
            for g in drop_groups {
                let _ = hub.unique_key_control_on_group(
                    &self.database,
                    g,
                    UniqueKeyOp::DropIndex {
                        index_key: idx_key.clone(),
                    },
                    self.until,
                );
            }
        }
        Ok(0)
    }
}

/// Derives the cluster's schema lease term strictly from `databases.deadline()` and the control
/// group's voter count (`no-picked-constants`).
fn derive_schema_lease_term_ns(databases: &PgDatabases) -> u64 {
    let deadline = databases.deadline();
    let max_term = deadline.checked_div(4).unwrap_or(deadline);
    let voter_count = databases
        .control()
        .home()
        .replica
        .as_ref()
        .and_then(|r| r.status().ok())
        .map_or(1u32, |st| {
            u32::try_from(st.voters.len().max(1)).unwrap_or(1)
        });
    let slice = deadline
        .checked_div(voter_count.saturating_mul(10).max(1))
        .unwrap_or(max_term);
    let base = slice.min(max_term);
    u64::try_from(base.as_nanos()).unwrap_or(u64::MAX).max(1)
}

/// Derives the bounded backfill scratch capacity strictly from `SNAPSHOT_CHUNK_TARGET_BYTES`
/// (64 KiB LZ4 window) divided by `size_of::<SnapshotRow>()` (`no-picked-constants`).
fn derive_backfill_max_rows() -> NonZeroUsize {
    let row_bytes = std::mem::size_of::<SnapshotRow>().max(1);
    let rows = SNAPSHOT_CHUNK_TARGET_BYTES
        .checked_div(row_bytes)
        .unwrap_or(1)
        .max(1);
    NonZeroUsize::new(rows).unwrap_or(NonZeroUsize::MIN)
}

fn live_cluster_voters(databases: &PgDatabases) -> Vec<NodeId> {
    let Some(control) = databases.control().home().replica.as_ref() else {
        return vec![databases.node_id()];
    };
    if let Some(live) = control.live_voters()
        && !live.is_empty()
    {
        return live.into_iter().map(NodeId).collect();
    }
    if let Ok(st) = control.status()
        && !st.voters.is_empty()
    {
        return st.voters.into_iter().map(NodeId).collect();
    }
    vec![databases.node_id()]
}

fn wait_local_catalog_schema_version(
    databases: &PgDatabases,
    database: &str,
    want_version: u64,
    until: Instant,
) -> Result<(), PgError> {
    databases.wait_catalog_until(until, |cat| {
        if cat
            .databases
            .get(database)
            .is_some_and(|r| r.schema_version() >= want_version)
        {
            Some(Ok(()))
        } else {
            None
        }
    })
}

fn propagate_schema_phase_to_groups(
    databases: &Arc<PgDatabases>,
    hub: Option<&Arc<RemotePgHub>>,
    database: &str,
    target_groups: &[GroupId],
    args: &ApplySchemaPhaseArgs,
    until: Instant,
) -> Result<(), PgError> {
    for &group in target_groups {
        if let Some(hub) = hub {
            hub.apply_schema_phase_on_group(database, group, args.clone(), until)?;
        } else if let Some(rt) = databases.group_runtime(group) {
            if let Some(ref sql) = args.ddl_sql {
                let mut exec = rt
                    .db
                    .session(
                        crate::postgres::execute::SessionRole {
                            name: "postgres",
                            superuser: true,
                        },
                        "UTC",
                        0,
                    )?
                    .charged_to(crate::memory::process());
                exec.exec_replicated_ddl_with_schema_fence(
                    sql,
                    RangeFenceOp::SetSchemaFence {
                        schema_version: args.schema_version,
                        lease_horizon_hlc: args.lease_horizon_hlc,
                        prior_lease_horizon_hlc: args.prior_lease_horizon_hlc,
                    },
                    args.schema_version,
                    until,
                )?;
            } else if let Some(replica) = rt.replica.as_ref() {
                install_schema_fence_sync(
                    replica,
                    args.schema_version,
                    args.lease_horizon_hlc,
                    args.prior_lease_horizon_hlc,
                    until,
                )
                .map_err(|r| PgError::error(SqlState::new("40001"), r.to_string()))?;
            }
        }
    }
    Ok(())
}

/// Drives an online multi-range F1 DDL operation (`ALTER TABLE ADD/DROP COLUMN`, `CREATE/DROP
/// INDEX`) through [`SchemaCoordinator`]'s exact 4-phase protocol across ALL target range groups,
/// propagating `SetSchemaFence` + `SchemaLease` adoption at every phase, running bounded paced
/// backfill during `WriteOnly`, and safely reverting through reverse F1 phases on error
/// (`AC-T1.14.5`, `safe-to-deploy`, `safe-to-rerun`).
pub(crate) fn run_online_ddl(
    databases: &Arc<PgDatabases>,
    req: OnlineDdlRequest,
    until: Instant,
) -> Result<DatabaseOpDone, PgError> {
    let table_id = u64::from(req.table_oid);
    let mut target_groups = req.target_groups.clone();
    target_groups.sort_unstable();
    target_groups.dedup();
    if target_groups.is_empty() {
        return Err(PgError::error(
            SqlState::INTERNAL_ERROR,
            "online DDL has no target range groups",
        ));
    }

    let store = PgCatalogSchemaStore {
        databases,
        database: req.database.clone(),
        spec: req.spec.clone(),
        target_groups: target_groups.clone(),
        until,
    };
    let coordinator = SchemaCoordinator::new(&store);
    let kind = req.spec.element_kind();
    // Serialize overlapping online DDL jobs on the same database event-driven via
    // `wait_catalog_until` so a second job waits cleanly for the active job to finish (`W49-5c` B10).
    let job = loop {
        let db_wait = req.database.clone();
        let _ = databases.wait_catalog_until(until, |cat| match cat.databases.get(&db_wait) {
            Some(row) if row.schema_f1().active_jobs.is_empty() => Some(Ok(())),
            None => Some(Ok(())),
            _ => None,
        });
        let attempt = match req.goal {
            JobGoal::Add => coordinator.add(table_id, 0, kind),
            JobGoal::Drop => {
                let existing_id = databases
                    .catalog()
                    .databases
                    .get(&req.database)
                    .and_then(|r| {
                        r.schema_f1()
                            .find_element_id(table_id, kind, req.spec.element_name())
                    })
                    .unwrap_or(0);
                store.begin_job(table_id, existing_id, kind, JobGoal::Drop)
            }
            JobGoal::Revert(_) => {
                return Err(PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "cannot start online DDL directly in Revert goal",
                ));
            }
        };
        match attempt {
            Ok(j) => break j,
            Err(SchemaRefusal::TransitionInFlight { .. })
                if Instant::now() < until
                    && databases
                        .catalog()
                        .databases
                        .get(&req.database)
                        .is_some_and(|r| !r.schema_f1().active_jobs.is_empty()) =>
            {
                continue;
            }
            Err(err) => {
                return Err(PgError::error(SqlState::new("40001"), err.to_string()));
            }
        }
    };

    drive_schema_job_to_completion(
        databases,
        &store,
        DriveSchemaJobArgs {
            database: req.database,
            table_id,
            element_id: job.element_id,
            job_id: job.job_id,
            pk_column: req.pk_column,
            pk_columns: req.pk_columns,
            pk_column_types: req.pk_column_types,
            index_column_types: req.index_column_types,
            spec: req.spec,
            target_groups,
            command_tag: req.command_tag,
            until,
        },
    )
}

/// Cancels an active in-flight `Add` online schema job before `Public` and drives it cleanly
/// through F1's reverse phases (`WriteOnly -> DeleteOnly -> Absent` + purge on all ranges)
/// (`AC-T1.14.5`, `safe-to-deploy`).
pub fn abort_and_revert_schema_job(
    databases: &Arc<PgDatabases>,
    database: &str,
    table_id: u64,
    element_id: u64,
    reason: RevertReason,
    until: Instant,
) -> Result<(), PgError> {
    let active = databases
        .catalog()
        .databases
        .get(database)
        .and_then(|r| r.schema_f1().active_jobs.get(&(table_id, element_id)))
        .cloned()
        .ok_or_else(|| {
            PgError::error(
                SqlState::new("40001"),
                format!("no active schema job on ({table_id}, {element_id})"),
            )
        })?;
    let store = PgCatalogSchemaStore {
        databases,
        database: database.to_owned(),
        spec: active.spec.clone(),
        target_groups: active.target_groups.clone(),
        until,
    };
    store
        .revert_job(table_id, element_id, active.job.job_id, reason)
        .map_err(|err| PgError::error(SqlState::new("40001"), err.to_string()))?;
    let _ = drive_schema_job_to_completion(
        databases,
        &store,
        DriveSchemaJobArgs {
            database: database.to_owned(),
            table_id,
            element_id,
            job_id: active.job.job_id,
            pk_column: None,
            pk_columns: Vec::new(),
            pk_column_types: Vec::new(),
            index_column_types: Vec::new(),
            spec: active.spec,
            target_groups: active.target_groups,
            command_tag: "ALTER TABLE",
            until,
        },
    )?;
    Ok(())
}

struct DriveSchemaJobArgs {
    database: String,
    table_id: u64,
    element_id: u64,
    job_id: u64,
    pk_column: Option<String>,
    pk_columns: Vec<String>,
    pk_column_types: Vec<u32>,
    index_column_types: Vec<u32>,
    spec: OnlineDdlSpec,
    target_groups: Vec<GroupId>,
    command_tag: &'static str,
    until: Instant,
}

fn drive_schema_job_to_completion(
    databases: &Arc<PgDatabases>,
    store: &PgCatalogSchemaStore<'_>,
    args: DriveSchemaJobArgs,
) -> Result<DatabaseOpDone, PgError> {
    let coordinator = SchemaCoordinator::new(store);
    let clock = HostLeaseClock::new();
    let hub = databases.remote_hub().cloned();
    let lease_term_ns = derive_schema_lease_term_ns(databases);
    let max_rows = derive_backfill_max_rows();
    let mut pace = BackfillPaceBudget::new(max_rows);
    let mut scratch = Vec::with_capacity(max_rows.get().min(64));
    let unique_owner_groups: Vec<GroupId> = databases
        .catalog()
        .databases
        .get(&args.database)
        .and_then(|row| {
            u32::try_from(args.table_id)
                .ok()
                .and_then(|oid| row.ranges.tables.get(&oid))
                .map(|tbl| tbl.active_span_groups().into_iter().collect())
        })
        .unwrap_or_else(|| args.target_groups.clone());
    let mut target = MultiRangeBackfillTarget {
        store,
        hub: hub.clone(),
        database: args.database.clone(),
        table_id: args.table_id,
        element_id: args.element_id,
        job_id: args.job_id,
        write_only_version: databases.database_schema_version(&args.database),
        pk_column: args.pk_column,
        pk_columns: args.pk_columns,
        pk_column_types: args.pk_column_types,
        index_column_types: args.index_column_types.clone(),
        spec: args.spec.clone(),
        target_groups: args.target_groups.clone(),
        unique_owner_groups,
        until: args.until,
        fence: None,
        next_group_idx: 0,
        per_group_after_pk: BTreeMap::new(),
        per_group_rows: BTreeMap::new(),
        progress_seq: 0,
        last_batch_elapsed_ns: 1,
        last_error: Mutex::new(None),
        pending_unique_rows: Mutex::new(Vec::new()),
    };

    let mut revert_error: Option<PgError> = None;
    let mut last_applied_version = databases.database_schema_version(&args.database);
    let mut last_idle_ns = lease_term_ns.max(1);
    let home_group = databases
        .catalog()
        .databases
        .get(&args.database)
        .map(|r| r.home);

    let sweep_unique_owner_groups = target.unique_owner_groups.clone();
    let sweep_unconfirmed_backfill = |deadline: Instant| {
        if let (
            Some(hub),
            OnlineDdlSpec::CreateIndex {
                table_name,
                index_name,
                unique: true,
                ..
            },
        ) = (&hub, &args.spec)
        {
            let idx_key = unique_index_key(table_name, index_name);
            let owner_prefix = format!("__bf:{}:", args.job_id);
            for &g in &sweep_unique_owner_groups {
                let _ = hub.unique_key_control_on_group(
                    &args.database,
                    g,
                    UniqueKeyOp::SweepUnconfirmedBackfill {
                        index_key: idx_key.clone(),
                        owner_prefix: owner_prefix.clone(),
                    },
                    deadline,
                );
            }
        }
    };
    // Sweep any unconfirmed backfill claims left by a crashed prior driver before resuming (`B10`).
    sweep_unconfirmed_backfill(args.until);

    let cleanup_failed_job = |restore_state: Option<SchemaElementState>, fallback_version: u64| {
        let cleanup_until = Instant::now()
            .checked_add(Duration::from_nanos(lease_term_ns.max(1)))
            .map_or(args.until, |d| args.until.max(d));
        sweep_unconfirmed_backfill(cleanup_until);
        let db_for_cat = args.database.clone();
        let table_id = args.table_id;
        let element_id = args.element_id;
        let job_id = args.job_id;
        let cleared = commit_catalog_update(databases, cleanup_until, move |cat| {
            let (next, sv, lh, plh) = cat.abort_failed_schema_job(
                &db_for_cat,
                table_id,
                element_id,
                job_id,
                restore_state,
            )?;
            Ok(Some((next, (sv, lh, plh))))
        });
        let (sv, lh, plh) = match cleared {
            Ok((_, triple)) => triple,
            Err(_) => {
                let cat = databases.catalog();
                cat.databases
                    .get(&args.database)
                    .map_or((fallback_version, 0, 0), |r| {
                        let f1 = r.schema_f1();
                        (
                            r.schema_version(),
                            f1.lease_horizon_hlc,
                            f1.prior_lease_horizon_hlc,
                        )
                    })
            }
        };
        let cat = databases.catalog();
        let mut all_groups: Vec<GroupId> = Vec::new();
        if let Some(row) = cat.databases.get(&args.database) {
            let mut set = BTreeSet::new();
            set.insert(row.home);
            set.extend(args.target_groups.iter().copied());
            set.extend(row.ranges.active_span_groups());
            set.extend(row.local_holders.iter().copied());
            all_groups.extend(set);
        } else {
            all_groups.extend(args.target_groups.iter().copied());
        }
        let fence_only = ApplySchemaPhaseArgs {
            schema_version: sv,
            lease_horizon_hlc: lh,
            prior_lease_horizon_hlc: plh,
            ddl_sql: None,
        };
        let _ = propagate_schema_phase_to_groups(
            databases,
            hub.as_ref(),
            &args.database,
            &all_groups,
            &fence_only,
            cleanup_until,
        );
        let now_hlc = advance_hlc_ns(0);
        let expiry_hlc = now_hlc.saturating_add(lease_term_ns).min(u64::MAX - 1);
        let voters = live_cluster_voters(databases);
        if let Some(ref hub) = hub {
            let lease_group = home_group.unwrap_or(CONTROL_GROUP_ID);
            let _ = hub.broadcast_adopt_schema_lease(
                &args.database,
                lease_group,
                sv,
                expiry_hlc,
                &voters,
                cleanup_until,
            );
        } else {
            databases.adopt_schema_lease(&args.database, sv, expiry_hlc);
        }
        let _ = wait_local_catalog_schema_version(databases, &args.database, sv, cleanup_until);
    };

    loop {
        if Instant::now() >= args.until {
            cleanup_failed_job(None, last_applied_version);
            return Err(PgError::error(
                SqlState::new("57014"),
                "online schema change timed out",
            ));
        }
        let step_t0 = Instant::now();
        let pressure = ForegroundPressure {
            waiting_ops: 0,
            idle_ns: last_idle_ns.max(1),
        };
        let outcome = coordinator.step(
            args.table_id,
            args.element_id,
            &clock,
            BackfillContext {
                target: &mut target,
                pace: &pace,
                pressure,
                scratch: &mut scratch,
            },
        );
        match outcome {
            Ok(StepOutcome::Advanced { version, to, .. }) => {
                last_applied_version = version;
                let cat = databases.catalog();
                let current_goal = cat
                    .databases
                    .get(&args.database)
                    .and_then(|r| {
                        r.schema_f1()
                            .active_jobs
                            .get(&(args.table_id, args.element_id))
                    })
                    .map_or(JobGoal::Add, |a| a.job.goal);
                let (lease_horizon_hlc, prior_lease_horizon_hlc) =
                    cat.databases.get(&args.database).map_or((0, 0), |r| {
                        let f1 = r.schema_f1();
                        (f1.lease_horizon_hlc, f1.prior_lease_horizon_hlc)
                    });
                let ddl_sql = build_phase_ddl_sql(&args.spec, current_goal, to);
                let phase_args = ApplySchemaPhaseArgs {
                    schema_version: version,
                    lease_horizon_hlc,
                    prior_lease_horizon_hlc,
                    ddl_sql,
                };
                let phase_res = propagate_schema_phase_to_groups(
                    databases,
                    hub.as_ref(),
                    &args.database,
                    &args.target_groups,
                    &phase_args,
                    args.until,
                )
                .and_then(|()| {
                    // Advance `SetSchemaFence` (with `ddl_sql: None`) on ALL remaining active
                    // sibling groups of this database (`ranges ∪ local_holders ∪ {home}`) so
                    // sibling tables hosted on non-overlapping groups never hit permanent `40001`
                    // `StaleSchema` after DDL on this table (`W49-5c` B4).
                    let mut sibling_groups: Vec<GroupId> = Vec::new();
                    if let Some(row) = cat.databases.get(&args.database) {
                        let mut all_groups = BTreeSet::new();
                        all_groups.insert(row.home);
                        all_groups.extend(row.ranges.active_span_groups());
                        all_groups.extend(row.local_holders.iter().copied());
                        for g in all_groups {
                            if !args.target_groups.contains(&g) {
                                sibling_groups.push(g);
                            }
                        }
                    }
                    if sibling_groups.is_empty() {
                        return Ok(());
                    }
                    let fence_only_args = ApplySchemaPhaseArgs {
                        schema_version: version,
                        lease_horizon_hlc,
                        prior_lease_horizon_hlc,
                        ddl_sql: None,
                    };
                    propagate_schema_phase_to_groups(
                        databases,
                        hub.as_ref(),
                        &args.database,
                        &sibling_groups,
                        &fence_only_args,
                        args.until,
                    )
                });
                if let Err(err) = phase_res {
                    if current_goal == JobGoal::Add && to != SchemaElementState::Public {
                        revert_error = Some(err);
                        let _ = coordinator.cancel(args.table_id, args.element_id);
                        continue;
                    }
                    let restore = if current_goal == JobGoal::Drop {
                        Some(SchemaElementState::Public)
                    } else {
                        None
                    };
                    cleanup_failed_job(restore, last_applied_version);
                    return Err(err);
                }
                if to == SchemaElementState::WriteOnly {
                    target.write_only_version = version;
                    if let OnlineDdlSpec::CreateIndex {
                        table_name,
                        index_name,
                        columns_sql,
                        unique: true,
                        nulls_not_distinct,
                    } = &args.spec
                        && current_goal == JobGoal::Add
                    {
                        if let Some(ref hub) = hub {
                            let mut ensure_err: Option<PgError> = None;
                            for &g in &target.unique_owner_groups {
                                if let Err(err) = hub.unique_key_control_on_group(
                                    &args.database,
                                    g,
                                    UniqueKeyOp::EnsureTable,
                                    args.until,
                                ) {
                                    ensure_err = Some(err);
                                    break;
                                }
                            }
                            if let Some(err) = ensure_err {
                                revert_error = Some(err);
                                let _ = coordinator.cancel(args.table_id, args.element_id);
                                continue;
                            }
                        }
                        let typed_cols: Vec<(String, u32)> = columns_sql
                            .iter()
                            .enumerate()
                            .map(|(i, col)| {
                                let oid = args
                                    .index_column_types
                                    .get(i)
                                    .copied()
                                    .unwrap_or(amphora_pg_catalog::data::type_oid::TEXT);
                                (col.clone(), oid)
                            })
                            .collect();
                        let unique_spec = GlobalUniqueIndexSpec {
                            table_name: table_name.clone(),
                            index_name: index_name.clone(),
                            columns: typed_cols,
                            nulls_not_distinct: *nulls_not_distinct,
                        };
                        let db_for_cat = args.database.clone();
                        if let Err(err) = commit_catalog_update(databases, args.until, move |cat| {
                            let next =
                                cat.register_unique_index(&db_for_cat, unique_spec.clone())?;
                            Ok(Some((next, ())))
                        }) {
                            revert_error = Some(err);
                            let _ = coordinator.cancel(args.table_id, args.element_id);
                            continue;
                        }
                    }
                }
                let now_hlc = advance_hlc_ns(0);
                let expiry_hlc = now_hlc.saturating_add(lease_term_ns).min(u64::MAX - 1);
                let _ = store.grant_lease(args.table_id, now_hlc, lease_term_ns);
                let voters = live_cluster_voters(databases);
                let all_adopted = if let Some(ref hub) = hub {
                    let lease_group = home_group.unwrap_or(CONTROL_GROUP_ID);
                    hub.broadcast_adopt_schema_lease(
                        &args.database,
                        lease_group,
                        version,
                        expiry_hlc,
                        &voters,
                        args.until,
                    )
                } else {
                    databases.adopt_schema_lease(&args.database, version, expiry_hlc);
                    true
                };
                let _ = wait_local_catalog_schema_version(
                    databases,
                    &args.database,
                    version,
                    args.until,
                );
                if all_adopted {
                    clock.mark_all_live_adopted(prior_lease_horizon_hlc);
                }
            }
            Ok(StepOutcome::WaitForLeases { earliest_after_hlc }) => {
                let now_hlc = advance_hlc_ns(0);
                let wait_ns = earliest_after_hlc.saturating_sub(now_hlc);
                if wait_ns == 0 {
                    clock.mark_all_live_adopted(earliest_after_hlc);
                } else {
                    let rem = args
                        .until
                        .checked_duration_since(Instant::now())
                        .unwrap_or(Duration::ZERO);
                    let sleep_dur = Duration::from_nanos(wait_ns).min(rem);
                    if !sleep_dur.is_zero() {
                        std::thread::park_timeout(sleep_dur);
                    }
                }
            }
            Ok(StepOutcome::BackfillStarted { .. }) => {}
            Ok(StepOutcome::Backfilled { rows, .. }) => {
                let elapsed_ns = u64::try_from(step_t0.elapsed().as_nanos())
                    .unwrap_or(u64::MAX)
                    .max(1);
                target.last_batch_elapsed_ns = elapsed_ns;
                pace.observe(rows.max(1), elapsed_ns);
                // Sync per-group cursor progress from durable PgCatalog so next batch resumes
                // after the exact PK / advances cleanly to the next range group!
                let cat = databases.catalog();
                if let Some(active) = cat.databases.get(&args.database).and_then(|r| {
                    r.schema_f1()
                        .active_jobs
                        .get(&(args.table_id, args.element_id))
                }) && let Some(&cur_group) = args.target_groups.get(target.next_group_idx)
                    && let Some(prog) = active.range_cursors.get(&cur_group)
                {
                    target
                        .per_group_rows
                        .insert(cur_group, prog.rows_backfilled);
                    match prog.cursor.resume {
                        BackfillResume::Done => {
                            target.next_group_idx = target.next_group_idx.saturating_add(1);
                        }
                        BackfillResume::After(pk_raw) => {
                            target
                                .per_group_after_pk
                                .insert(cur_group, Some(i64::from_le_bytes(pk_raw.to_le_bytes())));
                        }
                        BackfillResume::Start => {}
                    }
                }
                last_idle_ns = elapsed_ns.saturating_mul(2).max(1);
                std::thread::yield_now();
            }
            Ok(StepOutcome::Paused) => {
                std::thread::yield_now();
                last_idle_ns = lease_term_ns.max(1);
            }
            Ok(StepOutcome::Reverting { primary_key }) => {
                revert_error = Some(target.take_last_error().unwrap_or_else(|| {
                    PgError::error(
                        SqlState::new("23505"),
                        format!(
                            "online backfill constraint violation at primary key {primary_key}"
                        ),
                    )
                }));
            }
            Ok(StepOutcome::Finished { state, .. }) => {
                sweep_unconfirmed_backfill(args.until);
                if state == SchemaElementState::Absent
                    && let OnlineDdlSpec::CreateIndex {
                        table_name,
                        index_name,
                        unique: true,
                        ..
                    }
                    | OnlineDdlSpec::DropIndex {
                        table_name,
                        index_name,
                    } = &args.spec
                {
                    if let Some(ref hub) = hub {
                        let idx_key = unique_index_key(table_name, index_name);
                        let mut drop_groups: BTreeSet<GroupId> =
                            args.target_groups.iter().copied().collect();
                        drop_groups.extend(target.unique_owner_groups.iter().copied());
                        for g in drop_groups {
                            let _ = hub.unique_key_control_on_group(
                                &args.database,
                                g,
                                UniqueKeyOp::DropIndex {
                                    index_key: idx_key.clone(),
                                },
                                args.until,
                            );
                        }
                    }
                    let db_for_cat = args.database.clone();
                    let tbl = table_name.clone();
                    let idx = index_name.clone();
                    let _ = commit_catalog_update(databases, args.until, move |cat| {
                        let next = cat.unregister_unique_index(&db_for_cat, &tbl, &idx)?;
                        Ok(Some((next, ())))
                    });
                }
                // Ensure the local home replica has applied the final schema fence so the caller's
                // very next statement on this node sees the updated schema immediately!
                if let Some(home) = home_group
                    && let Some(rt) = databases.group_runtime(home)
                    && let Some(replica) = rt.replica.as_ref()
                {
                    let _ = replica.read_index_pg(args.until);
                    while replica.published_read_point().schema_version() < last_applied_version
                        && Instant::now() < args.until
                    {
                        std::thread::yield_now();
                    }
                }
                if let Some(err) = revert_error {
                    return Err(err);
                }
                return Ok(DatabaseOpDone::OnlineDdl {
                    tag: args.command_tag,
                    notice: None,
                });
            }
            Err(err) => {
                cleanup_failed_job(None, last_applied_version);
                if let Some(pg_err) = target.take_last_error() {
                    return Err(pg_err);
                }
                return Err(PgError::error(
                    SqlState::new("40001"),
                    format!("online schema coordinator refused step: {err}"),
                ));
            }
        }
    }
}

/// Executes `CREATE DATABASE` end-to-end (standalone OR replicated), committing `Creating` to
/// Group 1 and waiting event-driven on [`PgDatabases`] until the new group elects, commits its
/// first entry, transitions to `Ready`, and is registered open on this node (`R48 §4.3`).
pub(crate) fn run_create_database(
    databases: &Arc<PgDatabases>,
    name: &str,
    owner: &str,
    until: Instant,
) -> Result<DatabaseOpDone, PgError> {
    let default_lead = databases.default_lead();
    let max_groups = databases.shared_log_capacity();
    let control_replica = databases.control().home().replica.clone();
    let (_, created_row) = mutate_persisted_catalog(databases, until, |cat| {
        let (candidates, control_leader) = match &control_replica {
            Some(replica) => {
                let status = replica.status().ok();
                let control_leader = status
                    .as_ref()
                    .filter(|st| st.leader != 0)
                    .map_or(default_lead, |st| NodeId(st.leader));
                let candidates: Vec<NodeId> = replica
                    .live_voters()
                    .filter(|live| !live.is_empty())
                    .or_else(|| {
                        status
                            .as_ref()
                            .filter(|st| !st.voters.is_empty())
                            .map(|st| st.voters.clone())
                    })
                    .map_or_else(
                        || vec![control_leader],
                        |ids| ids.into_iter().map(NodeId).collect(),
                    );
                (candidates, control_leader)
            }
            None => (vec![default_lead], default_lead),
        };
        let lead = choose_initial_lead(cat, &candidates, control_leader);
        let (next, row) = cat.begin_create(name, owner, lead, max_groups)?;
        Ok(CatalogStep::Write(next, row))
    })
    .map_err(|e| e.to_pg_error())?;

    let target_group = created_row.home;
    let created_op = match created_row.state {
        DatabaseState::Creating { op } => op,
        _ => 0,
    };
    let is_standalone = control_replica.is_none();
    databases.wake_host();

    let wait_res = databases.wait_catalog_until(until, |cat| match cat.databases.get(name) {
        Some(row) if row.home == target_group && row.state == DatabaseState::Ready => {
            if databases.is_group_open(target_group) {
                Some(Ok(DatabaseOpDone::Created))
            } else {
                None
            }
        }
        Some(row) if row.home == target_group => {
            if matches!(row.state, DatabaseState::Dropping { .. }) {
                return Some(Err(PgError::error(
                    crate::postgres::catalog::OBJECT_IN_USE,
                    format!("database \"{name}\" was dropped while being created"),
                )));
            }
            if is_standalone && let Some(reason) = databases.group_open_failure(target_group) {
                return Some(Err(PgError::error(
                    SqlState::INTERNAL_ERROR,
                    format!("creating database \"{name}\" failed: {reason}"),
                )));
            }
            None
        }
        _ => Some(Err(PgError::error(
            SqlState::INTERNAL_ERROR,
            format!("database \"{name}\" disappeared while being created"),
        ))),
    });

    let wait_err = match wait_res {
        Ok(done) => return Ok(done),
        Err(err) => err,
    };
    if wait_err.code == crate::postgres::catalog::ADMIN_SHUTDOWN {
        return Err(wait_err);
    }

    // Roll back any still-`Creating` row for this exact `op` so failed opens (storage fault,
    // EMFILE, capacity) never leave an undeletable zombie `Creating` row behind (`safe-to-rerun`).
    if created_op != 0 {
        let cleanup_until = Instant::now()
            .checked_add(databases.deadline())
            .unwrap_or_else(Instant::now);
        match mutate_persisted_catalog(databases, cleanup_until, |cat| {
            match cat.abort_create(name, created_op) {
                Some(next) => Ok(CatalogStep::Write(next, true)),
                None => Ok(CatalogStep::NoOp(false)),
            }
        }) {
            Ok((_, true)) => {
                databases.wake_host();
                if let Some(reason) = databases.take_group_open_failure(target_group) {
                    return Err(PgError::error(
                        SqlState::INTERNAL_ERROR,
                        format!("creating database \"{name}\" failed: {reason}"),
                    ));
                }
            }
            Ok((cat, false)) => {
                if cat.databases.get(name).is_some_and(|row| {
                    row.home == target_group && row.state == DatabaseState::Ready
                }) && databases.is_group_open(target_group)
                {
                    return Ok(DatabaseOpDone::Created);
                }
            }
            Err(_) => {}
        }
    }
    Err(wait_err)
}

/// Executes `DROP DATABASE` end-to-end (standalone OR replicated), enforcing every SQLSTATE
/// (`3D000`, `55006`, `IF EXISTS` NOTICE, `WITH (FORCE)`), coordinating session checks across all
/// live voters, cleaning up `<data_dir>/pg/<group>/` and `SharedPgLog`, and deleting the catalog
/// row (`R48 §4.3`).
pub(crate) fn run_drop_database(
    databases: &Arc<PgDatabases>,
    name: &str,
    session_db: &str,
    missing_ok: bool,
    force: bool,
    until: Instant,
) -> Result<DatabaseOpDone, PgError> {
    let (_, started) = mutate_persisted_catalog(databases, until, |cat| {
        match cat.begin_drop(name, session_db, missing_ok, force)? {
            DropStart::MissingNotice { name } => {
                Ok(CatalogStep::NoOp(DropStart::MissingNotice { name }))
            }
            DropStart::Started { next, row, op } => Ok(CatalogStep::Write(
                next.clone(),
                DropStart::Started { next, row, op },
            )),
        }
    })
    .map_err(|e| e.to_pg_error())?;

    let (target_group, target_op) = match started {
        DropStart::MissingNotice { name } => {
            return Ok(DatabaseOpDone::Dropped {
                notice: Some(format!("database \"{name}\" does not exist, skipping")),
            });
        }
        DropStart::Started { row, op, .. } => (row.home, op),
    };

    databases.wake_host();

    databases.wait_catalog_until(until, |cat| match cat.databases.get(name) {
        None => {
            if !databases.is_group_open(target_group) {
                Some(Ok(DatabaseOpDone::Dropped { notice: None }))
            } else {
                None
            }
        }
        Some(row) if row.home != target_group => Some(Ok(DatabaseOpDone::Dropped { notice: None })),
        Some(row) => match row.state {
            DatabaseState::Ready => Some(Err(PgError::error(
                crate::postgres::catalog::OBJECT_IN_USE,
                format!("database \"{name}\" is being accessed by other users"),
            ))),
            DatabaseState::Dropping { op, .. } if op != target_op => Some(Err(PgError::error(
                crate::postgres::catalog::OBJECT_IN_USE,
                format!("database \"{name}\" is being accessed by other users"),
            ))),
            DatabaseState::Dropping { .. } | DatabaseState::Creating { .. } => None,
        },
    })
}

/// Event-driven wakeup bell for the dedicated [`GroupHost`] thread (`ZERO` polling loops).
struct HostWake {
    seq: Mutex<u64>,
    cv: Condvar,
    stopped: AtomicBool,
}

impl HostWake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seq: Mutex::new(0),
            cv: Condvar::new(),
            stopped: AtomicBool::new(false),
        })
    }

    fn ring(&self) {
        let mut seq = self.seq.lock().unwrap_or_else(PoisonError::into_inner);
        *seq = seq.wrapping_add(1);
        self.cv.notify_all();
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.ring();
    }

    fn wait_next_until(&self, seen: u64, deadline: Option<Instant>) -> Option<u64> {
        let mut seq = self.seq.lock().unwrap_or_else(PoisonError::into_inner);
        while *seq == seen {
            if self.stopped.load(Ordering::Acquire) {
                return None;
            }
            match deadline {
                None => {
                    seq = self.cv.wait(seq).unwrap_or_else(PoisonError::into_inner);
                }
                Some(until) => {
                    let Some(remaining) = until.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    if remaining.is_zero() {
                        break;
                    }
                    let (next_seq, _) = self
                        .cv
                        .wait_timeout(seq, remaining)
                        .unwrap_or_else(PoisonError::into_inner);
                    seq = next_seq;
                }
            }
        }
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        Some(*seq)
    }

    fn current(&self) -> u64 {
        *self.seq.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Configuration for starting [`GroupHost`] on a standalone or replicated daemon.
pub(crate) struct GroupHostConfig {
    pub data_dir: PathBuf,
    pub databases: Arc<PgDatabases>,
    pub budget: Arc<Budget>,
    pub session_limit: usize,
    pub require_tls: bool,
    pub deadline: Duration,
    pub replicated: Option<ReplicatedHostConfig>,
}

/// Replicated cluster parameters used by [`GroupHost`] to open `GroupId(2+)` on the shared WAL
/// and shared [`MuxPeerHub`] (`ZERO` new sender threads or sockets).
pub(crate) struct ReplicatedHostConfig {
    pub node_id: u64,
    pub voters: Vec<u64>,
    pub durability: Durability,
    pub policy: QuorumPolicy,
    pub peer_hub: Arc<MuxPeerHub>,
}

/// Explicit per-group leader-transfer retry state (`R48 §4.6`, `no-implicit-states`, `fail-safely`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TransferTracker {
    Idle,
    InFlight {
        term: u64,
        target: NodeId,
        observed_gen: u64,
        attempts: u32,
    },
    BackingOff {
        term: u64,
        target: NodeId,
        failed_attempts: u32,
        retry_at: Instant,
    },
    Exhausted {
        term: u64,
        target: NodeId,
    },
}

struct TransferAdvance {
    node: NodeId,
    term: u64,
    target: NodeId,
    completed: u64,
    has_pending_conf: bool,
    election_timeout: Duration,
    deadline: Duration,
    now: Instant,
}

impl TransferTracker {
    fn advance(
        &mut self,
        ctx: TransferAdvance,
        live_voters: &[NodeId],
    ) -> (TransferGate, Option<Instant>, bool) {
        if ctx.target == ctx.node || !live_voters.contains(&ctx.target) {
            *self = Self::Idle;
            return (TransferGate::Ready, None, false);
        }
        let stale_context = match *self {
            Self::Idle => false,
            Self::InFlight { term, target, .. }
            | Self::BackingOff { term, target, .. }
            | Self::Exhausted { term, target } => term != ctx.term || target != ctx.target,
        };
        if stale_context {
            *self = Self::Idle;
        }
        let mut newly_exhausted = false;
        if let Self::InFlight {
            term,
            target,
            observed_gen,
            attempts,
        } = *self
            && ctx.completed != observed_gen
        {
            let budget = transfer_retry_budget(ctx.election_timeout, ctx.deadline);
            if attempts >= budget {
                *self = Self::Exhausted { term, target };
                newly_exhausted = true;
            } else {
                let backoff = transfer_backoff(ctx.election_timeout, ctx.deadline, attempts);
                let retry_at = ctx.now.checked_add(backoff).unwrap_or(ctx.now);
                *self = Self::BackingOff {
                    term,
                    target,
                    failed_attempts: attempts,
                    retry_at,
                };
            }
        }
        let (gate, wake_at) = match *self {
            Self::Idle => {
                if ctx.has_pending_conf {
                    (
                        TransferGate::Suppressed {
                            term: ctx.term,
                            target: ctx.target,
                        },
                        None,
                    )
                } else {
                    (TransferGate::Ready, None)
                }
            }
            Self::InFlight { term, target, .. } => {
                (TransferGate::Suppressed { term, target }, None)
            }
            Self::BackingOff {
                term,
                target,
                retry_at,
                ..
            } => {
                if ctx.now < retry_at {
                    (TransferGate::Suppressed { term, target }, Some(retry_at))
                } else if ctx.has_pending_conf {
                    (TransferGate::Suppressed { term, target }, None)
                } else {
                    (TransferGate::Ready, None)
                }
            }
            Self::Exhausted { term, target } => (TransferGate::Exhausted { term, target }, None),
        };
        (gate, wake_at, newly_exhausted)
    }

    fn record_dispatched(&mut self, term: u64, target: NodeId, observed_gen: u64) -> u32 {
        let prev = match *self {
            Self::BackingOff {
                term: t,
                target: tgt,
                failed_attempts,
                ..
            } if t == term && tgt == target => failed_attempts,
            _ => 0,
        };
        let attempts = prev.saturating_add(1);
        *self = Self::InFlight {
            term,
            target,
            observed_gen,
            attempts,
        };
        attempts
    }
}

/// Whether an open non-control group is a database's primary home group or a non-home range /
/// `KeyMap::Local` holder group (`AC-T1.14.3`, `no-implicit-states`).
enum OpenGroupRuntime {
    Home(Arc<PgDatabase>),
    Range(Arc<PgRuntime>),
}

impl OpenGroupRuntime {
    fn replica(&self) -> Option<&ReplicaHandle> {
        match self {
            Self::Home(db) => db.home().replica.as_ref(),
            Self::Range(rt) => rt.replica.as_ref(),
        }
    }

    fn sessions(&self) -> usize {
        match self {
            Self::Home(db) => db.sessions(),
            Self::Range(_) => 0,
        }
    }

    fn evict(&self) {
        if let Self::Home(db) = self {
            db.evict();
        }
    }
}

struct OpenGroupEntry {
    instance_id: u64,
    database: String,
    runtime: OpenGroupRuntime,
    join: Option<crate::database::replicated::ReplicaJoin>,
    reported_clear_op: Option<u64>,
    /// Explicit bounded retry & backoff state for leader hand-over (`R48 §4.6`).
    transfer: TransferTracker,
}

struct FailedGroupEntry {
    database: String,
    reason: String,
    recovery_tried: bool,
    /// `true` only for terminal quarantine/fencing (`SharedPgLog::is_group_damaged` or
    /// `is_terminal_group_end`), which must never spin-reopen automatically; `false` for
    /// transient/capacity open failures that should retry once slots/resources free or catalog
    /// state changes.
    terminal: bool,
    reported_clear_op: Option<u64>,
}

enum LocalGroup {
    Open(OpenGroupEntry),
    Failed(FailedGroupEntry),
    Stale {
        reported_clear_op: Option<u64>,
        has_active_intents: bool,
    },
    Cleared {
        op: u64,
    },
    Dropped {
        op: u64,
    },
}

/// Checks whether a stale (not currently open) on-disk group directory still holds unresolved
/// cross-group intents in `__amphora_pg_intents` so restart recovery never deletes an un-drained
/// group (`S1`, B8 Invariant #3, `safe-to-rerun`).
fn stale_group_dir_has_active_intents(group_dir: &Path) -> bool {
    let db_path = group_dir.join("db");
    if !db_path.exists() {
        return false;
    }
    let Ok(db) = crate::db::Db::open_postgres_sharing(&db_path, &crate::db::Sharing::Off) else {
        return false;
    };
    let mut has_table = false;
    if db
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_pg_intents' LIMIT 1",
            [],
            |_| {
                has_table = true;
                Ok(false)
            },
        )
        .is_err()
        || !has_table
    {
        return false;
    }
    let mut has_rows = false;
    let _ = db.query("SELECT 1 FROM __amphora_pg_intents LIMIT 1", [], |_| {
        has_rows = true;
        Ok(false)
    });
    has_rows
}

/// Explicit lifecycle state of the `amphora.pg-host` background thread (`no-implicit-states`).
enum HostThreadState {
    Parked(Box<HostRunner>),
    Running(std::thread::JoinHandle<()>),
    Stopped,
}

fn host_has_work(databases: &PgDatabases) -> bool {
    let cat = databases.catalog();
    if cat.databases.len() > 1 || cat.databases.values().any(|r| !r.is_home_only()) {
        return true;
    }
    databases
        .control()
        .home()
        .db
        .has_table(CATALOG_TABLE_NAME)
        .unwrap_or(true)
}

fn spawn_host_thread(
    runner: Box<HostRunner>,
) -> Result<std::thread::JoinHandle<()>, (Option<Box<HostRunner>>, std::io::Error)> {
    let handoff = Arc::new(Mutex::new(Some(runner)));
    let thread_handoff = Arc::clone(&handoff);
    match std::thread::Builder::new()
        .name("amphora.pg-host".into())
        .spawn(move || {
            let taken = thread_handoff
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(runner) = taken {
                runner.run();
            }
        }) {
        Ok(handle) => Ok(handle),
        Err(err) => {
            let runner = handoff
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            Err((runner, err))
        }
    }
}

fn wake_host_state(state: &Mutex<HostThreadState>, wake: &HostWake, databases: &PgDatabases) {
    if wake.stopped.load(Ordering::Acquire) {
        return;
    }
    let parked = {
        let guard = state.lock().unwrap_or_else(PoisonError::into_inner);
        match &*guard {
            HostThreadState::Stopped => return,
            HostThreadState::Running(_) => {
                drop(guard);
                wake.ring();
                return;
            }
            HostThreadState::Parked(_) => true,
        }
    };
    if !parked || !host_has_work(databases) {
        return;
    }
    let mut guard = state.lock().unwrap_or_else(PoisonError::into_inner);
    if wake.stopped.load(Ordering::Acquire) {
        return;
    }
    match &*guard {
        HostThreadState::Stopped => return,
        HostThreadState::Running(_) => {
            drop(guard);
            wake.ring();
            return;
        }
        HostThreadState::Parked(_) => {}
    }
    let prev = std::mem::replace(&mut *guard, HostThreadState::Stopped);
    let HostThreadState::Parked(runner) = prev else {
        *guard = prev;
        return;
    };
    match spawn_host_thread(runner) {
        Ok(handle) => {
            *guard = HostThreadState::Running(handle);
            drop(guard);
            wake.ring();
        }
        Err((runner, err)) => {
            if let Some(runner) = runner {
                *guard = HostThreadState::Parked(runner);
            }
            tracing::error!(
                target: TARGET,
                event = "host.spawn_failed",
                error = %err,
                "failed lazily spawning amphora.pg-host thread"
            );
        }
    }
}

/// Dedicated background host managing non-control PostgreSQL database groups (`GroupId(2+)`)
/// without ever running file/WAL opens or closes on a Raft owner thread (`R48 §4.2–4.3`).
pub(crate) struct GroupHost {
    wake: Arc<HostWake>,
    databases: Arc<PgDatabases>,
    state: Arc<Mutex<HostThreadState>>,
}

impl GroupHost {
    /// Probes `__amphora_pg_databases` via the control database's in-memory schema (zero SQL on
    /// clean single-database startup), seeds stale group detection from `<data_dir>/pg/` and
    /// `SharedPgLog::groups()`, wires unified event-driven wakeups, and starts `amphora.pg-host`
    /// immediately when multi-database work exists or parks it until triggered.
    pub(crate) fn start(cfg: GroupHostConfig) -> anyhow::Result<Self> {
        let has_catalog_table = cfg
            .databases
            .control()
            .home()
            .db
            .has_table(CATALOG_TABLE_NAME)
            .context("probing __amphora_pg_databases schema presence")?;
        let has_user_databases = if has_catalog_table {
            let initial_catalog = load_persisted_catalog(
                cfg.databases.control().home().db.as_ref(),
                cfg.databases.default_lead(),
            )
            .context("loading persisted __amphora_pg_databases catalog")?;
            let multi = initial_catalog.databases.len() > 1
                || initial_catalog
                    .databases
                    .values()
                    .any(|r| !r.is_home_only());
            cfg.databases.set_catalog(Arc::new(initial_catalog));
            multi
        } else {
            let cat = cfg.databases.catalog();
            cat.databases.len() > 1 || cat.databases.values().any(|r| !r.is_home_only())
        };

        let wake = HostWake::new();
        let fenced_inbox: Arc<Mutex<Vec<(GroupId, u64, Refusal)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let mut runner = HostRunner::new(cfg, Arc::clone(&wake), Arc::clone(&fenced_inbox));
        runner.seed_existing_local_groups();

        let databases = Arc::clone(&runner.databases);
        let control_replica = databases.control().home().replica.clone();
        let needs_host = has_user_databases || !runner.local.is_empty();

        let initial_state = if needs_host {
            // In standalone mode, open any persisted `Ready` databases synchronously before marking
            // the daemon ready so clients can connect immediately on restart.
            if runner.replicated.is_none() {
                runner.reconcile_once();
            }
            let thread = std::thread::Builder::new()
                .name("amphora.pg-host".into())
                .spawn(move || runner.run())
                .context("spawning amphora.pg-host thread")?;
            HostThreadState::Running(thread)
        } else {
            HostThreadState::Parked(Box::new(runner))
        };

        let state = Arc::new(Mutex::new(initial_state));
        let wake_fn: Arc<dyn Fn() + Send + Sync> = {
            let state = Arc::clone(&state);
            let wake = Arc::clone(&wake);
            let weak_dbs = Arc::downgrade(&databases);
            Arc::new(move || {
                if let Some(dbs) = weak_dbs.upgrade() {
                    wake_host_state(&state, &wake, &dbs);
                }
            })
        };

        databases.set_host_wake(Arc::clone(&wake_fn));
        if let Some(control_replica) = &control_replica {
            control_replica.set_on_change(Arc::clone(&wake_fn));
        }

        if needs_host {
            wake.ring();
        } else if control_replica.is_some() {
            // Close any lost-wakeup window between the initial schema probe and `set_on_change`.
            wake_fn();
        }

        Ok(Self {
            wake,
            databases,
            state,
        })
    }

    /// Stops the `GroupHost` thread cleanly, clears control-group wake callbacks, and joins.
    pub(crate) fn stop_and_join(&mut self) {
        self.databases.stop_db_ops();
        if let Some(control_replica) = &self.databases.control().home().replica {
            control_replica.clear_on_change();
        }
        self.databases.clear_host_wake();
        self.wake.stop();
        let prev = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::replace(&mut *guard, HostThreadState::Stopped)
        };
        match prev {
            HostThreadState::Running(thread) => {
                let _ = thread.join();
            }
            HostThreadState::Parked(mut runner) => {
                if !runner.local.is_empty() {
                    runner.shutdown_all_groups();
                }
            }
            HostThreadState::Stopped => {}
        }
        self.databases.join_db_ops();
    }

    #[cfg(test)]
    fn is_parked(&self) -> bool {
        matches!(
            *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            HostThreadState::Parked(_)
        )
    }

    #[cfg(test)]
    fn is_running(&self) -> bool {
        matches!(
            *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            HostThreadState::Running(_)
        )
    }

    #[cfg(test)]
    fn is_stopped(&self) -> bool {
        matches!(
            *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            HostThreadState::Stopped
        )
    }
}

impl Drop for GroupHost {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

struct HostRunner {
    data_dir: PathBuf,
    databases: Arc<PgDatabases>,
    budget: Arc<Budget>,
    session_limit: usize,
    require_tls: bool,
    deadline: Duration,
    replicated: Option<ReplicatedHostConfig>,
    wake: Arc<HostWake>,
    fenced_inbox: Arc<Mutex<Vec<(GroupId, u64, Refusal)>>>,
    local: BTreeMap<GroupId, LocalGroup>,
    next_instance_id: u64,
    last_catalog_epoch: u64,
    last_loaded_control_changes: Option<u64>,
    /// Last `(op_id, control_term)` at which each `(database, table_oid)` active reshard job was
    /// dispatched for crash recovery on this Group 1 leader.
    reshard_recovery_dispatched: BTreeMap<(String, u32), (OpId, u64)>,
    /// Active reshard jobs whose background recovery returned a retryable error and need re-dispatch.
    reshard_retry_needed: Arc<Mutex<BTreeSet<(String, u32)>>>,
}

/// Builds the per-database `MuxGroupSink::on_ended` callback for non-control groups (`GroupId(2+)`,
/// `R48 §4.2`): marks ONLY `group` unavailable (`57P03`), queues the typed refusal for
/// [`HostRunner::drain_fenced_events`], and wakes `GroupHost` without ever tripping
/// `DaemonContext::fence`.
fn isolated_on_ended(
    group: GroupId,
    instance_id: u64,
    databases: std::sync::Weak<PgDatabases>,
    fenced_inbox: Arc<Mutex<Vec<(GroupId, u64, Refusal)>>>,
    wake: Arc<HostWake>,
) -> impl Fn(&Refusal) + Send + Sync + 'static {
    move |why: &Refusal| {
        if let Some(dbs) = databases.upgrade() {
            dbs.mark_group_unavailable(group);
        }
        if let Ok(mut inbox) = fenced_inbox.lock() {
            inbox.push((group, instance_id, why.clone()));
        }
        wake.ring();
    }
}

/// Returns `true` when a replica-end [`Refusal`] is terminal (fenced, superseded, or damaged) so
/// `GroupHost` keeps the group isolated at `57P03` instead of spin-loop reopening it.
fn is_terminal_group_end(reason: &Refusal) -> bool {
    match reason {
        Refusal::Fenced(_) => true,
        Refusal::Unavailable(msg) => {
            msg.contains("reopened log") || msg.contains("superseded") || msg.contains("damaged")
        }
        _ => false,
    }
}

impl HostRunner {
    fn new(
        cfg: GroupHostConfig,
        wake: Arc<HostWake>,
        fenced_inbox: Arc<Mutex<Vec<(GroupId, u64, Refusal)>>>,
    ) -> Self {
        Self {
            data_dir: cfg.data_dir,
            databases: cfg.databases,
            budget: cfg.budget,
            session_limit: cfg.session_limit,
            require_tls: cfg.require_tls,
            deadline: cfg.deadline,
            replicated: cfg.replicated,
            wake,
            fenced_inbox,
            local: BTreeMap::new(),
            next_instance_id: 0,
            last_catalog_epoch: 0,
            last_loaded_control_changes: None,
            reshard_recovery_dispatched: BTreeMap::new(),
            reshard_retry_needed: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    fn seed_existing_local_groups(&mut self) {
        // 1. Scan `<data_dir>/pg/<group_id>/` directories on disk, probing on-disk
        //    `__amphora_pg_intents` so stale groups with unresolved intents are never deleted
        //    on restart (`S1`, B8 Invariant #3).
        let pg_root = self.data_dir.join("pg");
        if let Ok(entries) = std::fs::read_dir(&pg_root) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && let Ok(id) = name.parse::<u64>()
                    && id >= FIRST_USER_GROUP_ID
                {
                    let has_active_intents = stale_group_dir_has_active_intents(&entry.path());
                    self.local.entry(GroupId(id)).or_insert(LocalGroup::Stale {
                        reported_clear_op: None,
                        has_active_intents,
                    });
                }
            }
        }
        // 2. Scan groups persisted in `SharedPgLog` (`postgres-raft.log`).
        if let Ok(groups) = self.databases.shared_log_groups() {
            for group in groups {
                if group.0 >= FIRST_USER_GROUP_ID {
                    let group_dir = pg_root.join(group.0.to_string());
                    let has_active_intents = stale_group_dir_has_active_intents(&group_dir);
                    self.local.entry(group).or_insert(LocalGroup::Stale {
                        reported_clear_op: None,
                        has_active_intents,
                    });
                }
            }
        }
    }

    fn run(mut self) {
        let mut seen = self.wake.current();
        loop {
            if self.wake.stopped.load(Ordering::Acquire) {
                break;
            }
            let next_wake = self.reconcile_once();
            match self.wake.wait_next_until(seen, next_wake) {
                Some(next) => seen = next,
                None => break,
            }
        }
        self.shutdown_all_groups();
    }

    fn shutdown_all_groups(&mut self) {
        let groups: Vec<GroupId> = self.local.keys().copied().collect();
        for group in groups {
            if let Some(LocalGroup::Open(entry)) = self.local.remove(&group) {
                if let Some(replica) = entry.runtime.replica() {
                    replica.clear_on_change();
                    replica.supersede();
                }
                if let Some(rep) = &self.replicated {
                    rep.peer_hub.unregister_group(group);
                }
                if let Some(hub) = self.databases.remote_hub() {
                    hub.evict_group_executors(group);
                }
                self.databases.unregister_open(group);
                drop(entry.runtime);
                if let Some(join) = entry.join {
                    join.join();
                }
            }
        }
    }

    fn drain_fenced_events(&mut self) {
        let events: Vec<(GroupId, u64, Refusal)> = {
            let mut inbox = self
                .fenced_inbox
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *inbox)
        };
        for (group, instance_id, reason) in events {
            let matches_open = matches!(
                self.local.get(&group),
                Some(LocalGroup::Open(entry)) if entry.instance_id == instance_id
            );
            if !matches_open {
                continue;
            }
            let Some(LocalGroup::Open(entry)) = self.local.remove(&group) else {
                continue;
            };
            if let Some(replica) = entry.runtime.replica() {
                replica.clear_on_change();
                replica.supersede();
            }
            if let Some(rep) = &self.replicated {
                rep.peer_hub.unregister_group(group);
            }
            entry.runtime.evict();
            if let Some(hub) = self.databases.remote_hub() {
                hub.evict_group_executors(group);
            }
            self.databases.unregister_open(group);
            let database = entry.database;
            let reported_clear_op = entry.reported_clear_op;
            drop(entry.runtime);
            if let Some(join) = entry.join {
                join.join();
            }
            let hard_fail = is_terminal_group_end(&reason);
            let reason_text = reason.to_string();
            let isolated_failures = self.databases.record_isolated_failure_drained();
            tracing::warn!(
                target: TARGET,
                event = "group.isolated_failure",
                group = group.0,
                database = %database,
                reason = %reason_text,
                isolated_failures,
                "isolated non-control PostgreSQL database group failure (57P03); other databases unaffected"
            );
            self.local.insert(
                group,
                LocalGroup::Failed(FailedGroupEntry {
                    database,
                    reason: reason_text,
                    recovery_tried: hard_fail,
                    terminal: hard_fail,
                    reported_clear_op,
                }),
            );
        }
    }

    fn reset_retryable_open_failures(&mut self) {
        for entry in self.local.values_mut() {
            if let LocalGroup::Failed(failed) = entry
                && !failed.terminal
            {
                failed.recovery_tried = false;
            }
        }
    }

    fn reload_control_catalog(&mut self) -> Arc<PgCatalog> {
        let control_changes = self
            .databases
            .control()
            .home()
            .replica
            .as_ref()
            .map(crate::replication::ReplicaHandle::catalog_changes);
        if let Some(changes) = control_changes
            && self.last_loaded_control_changes == Some(changes)
        {
            return self.databases.catalog();
        }
        match load_persisted_catalog(
            self.databases.control().home().db.as_ref(),
            self.databases.default_lead(),
        ) {
            Ok(persisted) => {
                if let Some(changes) = control_changes {
                    self.last_loaded_control_changes = Some(changes);
                }
                let current = self.databases.catalog();
                if persisted.epoch > current.epoch
                    || (persisted.epoch == current.epoch && persisted != *current)
                {
                    let next = Arc::new(persisted);
                    self.databases.set_catalog(Arc::clone(&next));
                    next
                } else {
                    current
                }
            }
            Err(err) => {
                tracing::warn!(
                    target: TARGET,
                    event = "catalog.reload_failed",
                    error = %err,
                    "failed reloading __amphora_pg_databases; keeping cached snapshot"
                );
                self.databases.catalog()
            }
        }
    }

    fn current_live_voters_and_quorum(&self) -> (Vec<NodeId>, usize) {
        if let Some(rep) = &self.replicated {
            let total = rep.voters.len().max(1);
            let quorum = total.checked_div(2).unwrap_or(0).saturating_add(1);
            if let Some(control_replica) = &self.databases.control().home().replica
                && let Some(live) = control_replica.live_voters()
            {
                return (live.into_iter().map(NodeId).collect(), quorum);
            }
            (rep.voters.iter().copied().map(NodeId).collect(), quorum)
        } else {
            (vec![self.databases.node_id()], 1)
        }
    }

    fn maybe_advance_drops_on_leader(&self, want: &PgCatalog) {
        let Some(control_replica) = &self.databases.control().home().replica else {
            return;
        };
        let Some(live_raw) = control_replica.live_voters() else {
            return;
        };
        let (live, quorum) = {
            let total = self
                .replicated
                .as_ref()
                .map_or(1, |r| r.voters.len().max(1));
            let quorum = total.checked_div(2).unwrap_or(0).saturating_add(1);
            (live_raw.into_iter().map(NodeId).collect::<Vec<_>>(), quorum)
        };
        if want.advance_drops_for_live_voters(&live, quorum).is_none() {
            return;
        }
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        let _ = mutate_persisted_catalog(&self.databases, until, |cat| {
            match cat.advance_drops_for_live_voters(&live, quorum) {
                Some(next) => Ok(CatalogStep::Write(next, ())),
                None => Ok(CatalogStep::NoOp(())),
            }
        });
    }

    fn maybe_rebalance_leaders_on_leader(&self, want: &PgCatalog) {
        if want.databases.len() <= 1 {
            return;
        }
        let Some(rep) = &self.replicated else {
            return;
        };
        let Some(control_replica) = &self.databases.control().home().replica else {
            return;
        };
        let Ok(st) = control_replica.status() else {
            return;
        };
        if st.fenced.is_some() || st.leader != self.databases.node_id().0 {
            return;
        }
        let Some(live_raw) = control_replica.live_voters() else {
            return;
        };
        let total = rep.voters.len().max(1);
        let quorum = total.checked_div(2).unwrap_or(0).saturating_add(1);
        if live_raw.len() < quorum {
            return;
        }
        let all_voters: Vec<NodeId> = rep.voters.iter().copied().map(NodeId).collect();
        let live: Vec<NodeId> = live_raw.into_iter().map(NodeId).collect();
        let control_leader = NodeId(st.leader);
        if want
            .rebalance_leaders(&all_voters, &live, control_leader)
            .is_none()
        {
            return;
        }
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        let res = mutate_persisted_catalog(&self.databases, until, |cat| {
            match cat.rebalance_leaders(&all_voters, &live, control_leader) {
                Some(next) => Ok(CatalogStep::Write(next, true)),
                None => Ok(CatalogStep::NoOp(false)),
            }
        });
        if let Ok((_, true)) = res {
            tracing::info!(
                target: TARGET,
                event = "catalog.leaders_rebalanced",
                control_leader = control_leader.0,
                live_voters = live.len(),
                "rebalanced PostgreSQL database preferred leaders across live voters"
            );
        }
    }

    /// On the Group 1 leader, spawns off-loop crash-recovery drivers for any durably persisted
    /// `Revoking` Doppel escrow grants in `want` (`AC-T1.14.7`, `safe-to-rerun`).
    fn maybe_resume_revoking_escrows_on_leader(&self, want: &PgCatalog) {
        let revoking = want.revoking_escrow_grants();
        if revoking.is_empty() {
            return;
        }
        let Some(control_replica) = &self.databases.control().home().replica else {
            return;
        };
        let Ok(st) = control_replica.status() else {
            return;
        };
        if st.fenced.is_some() || st.leader != self.databases.node_id().0 {
            return;
        }
        for (db_name, grant) in revoking {
            let dbs = Arc::clone(&self.databases);
            let until = Instant::now()
                .checked_add(self.deadline)
                .unwrap_or_else(Instant::now);
            let key = grant.key.clone();
            let _ = self.databases.spawn_online_ddl(move || {
                let _ = revoke_escrow_grant(&dbs, &db_name, &key, until);
                Ok(DatabaseOpDone::OnlineDdl {
                    tag: "ESCROW REVOKE",
                    notice: None,
                })
            });
        }
    }

    /// On the Group 1 leader, spawns off-loop crash-recovery drivers for any durably persisted
    /// [`SqlReshardJob`]s in `want` (`AC-T1.14.6`). Runs asynchronously on `db_ops` so
    /// `HostRunner::reconcile_once` NEVER blocks opening newly allocated target groups.
    /// Returns a bounded wakeup derived from `control_replica.election_timeout()` whenever active
    /// reshard jobs await leader election or retry (`no-picked-constants`, `event-driven`).
    fn maybe_drive_active_reshards_on_leader(&mut self, want: &PgCatalog) -> Option<Instant> {
        let Some(control_replica) = &self.databases.control().home().replica else {
            return None;
        };
        let active = want.active_sql_reshard_jobs();
        let active_ops: BTreeMap<(String, u32), OpId> = active
            .iter()
            .map(|(db, oid, job)| ((db.clone(), *oid), job.op_id))
            .collect();
        self.databases.prune_paused_reshard_drivers(&active_ops);

        if active.is_empty() {
            self.reshard_recovery_dispatched.clear();
            self.reshard_retry_needed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
            return None;
        }
        let Ok(st) = control_replica.status() else {
            self.reshard_recovery_dispatched.clear();
            return Instant::now().checked_add(control_replica.election_timeout());
        };
        if st.fenced.is_some() || st.leader != self.databases.node_id().0 {
            self.reshard_recovery_dispatched.clear();
            return Instant::now().checked_add(control_replica.election_timeout());
        }
        self.databases.remote_hub()?;

        let retries: BTreeSet<(String, u32)> = {
            let mut guard = self
                .reshard_retry_needed
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for retry_key in &retries {
            self.reshard_recovery_dispatched.remove(retry_key);
        }
        self.reshard_recovery_dispatched
            .retain(|k, _| active_ops.contains_key(k));

        let mut needs_bounded_wake = !retries.is_empty();
        for (db_name, table_oid, job) in active {
            let key = (db_name.clone(), table_oid);
            if self.databases.is_reshard_driver_active(&db_name, table_oid)
                || self
                    .databases
                    .is_reshard_driver_paused(&db_name, table_oid, job.op_id)
            {
                continue;
            }
            if self.reshard_recovery_dispatched.get(&key) == Some(&(job.op_id, st.term)) {
                continue;
            }
            let databases = Arc::clone(&self.databases);
            let retry_set = Arc::clone(&self.reshard_retry_needed);
            let deadline = self.deadline;
            let op_id = job.op_id;
            let retry_key = key.clone();
            let spawned = self.databases.spawn_online_ddl(move || {
                let until = Instant::now()
                    .checked_add(deadline)
                    .unwrap_or_else(Instant::now);
                match drive_sql_reshard_job(
                    &databases,
                    &db_name,
                    table_oid,
                    op_id,
                    None,
                    ReshardDriverClaim::TryOnce,
                    until,
                ) {
                    Ok(_) => {}
                    Err(err) => {
                        if !databases.is_db_ops_stopped() {
                            tracing::warn!(
                                target: TARGET,
                                event = "reshard.recovery_retry",
                                database = %db_name,
                                table_oid,
                                op_id = op_id.0,
                                error = %err.message,
                                "background SQL reshard recovery failed; scheduling retry"
                            );
                            retry_set
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .insert(retry_key);
                            databases.wake_host();
                        }
                    }
                }
                Ok(DatabaseOpDone::OnlineDdl {
                    tag: "RESHARD",
                    notice: None,
                })
            });
            if spawned.is_ok() {
                self.reshard_recovery_dispatched
                    .insert(key, (job.op_id, st.term));
            } else {
                needs_bounded_wake = true;
            }
        }
        if needs_bounded_wake {
            Instant::now().checked_add(control_replica.election_timeout())
        } else {
            None
        }
    }

    /// On the Group 1 leader, evaluates derived automatic split thresholds (`auto_split_range_bytes`
    /// and `auto_split_admission_headroom`; zero picked constants) for tracked split tables and
    /// spawns an off-loop online `Split` when eligible (`AC-T1.14.6`).
    fn maybe_auto_split_on_leader(&self, want: &PgCatalog) {
        let Some(rep) = &self.replicated else {
            return;
        };
        let Some(control_replica) = &self.databases.control().home().replica else {
            return;
        };
        let Ok(st) = control_replica.status() else {
            return;
        };
        if st.fenced.is_some() || st.leader != self.databases.node_id().0 {
            return;
        }
        if self.databases.remote_hub().is_none() {
            return;
        }
        let distinct_groups = want.distinct_physical_groups().len();
        let max_groups = self.databases.shared_log_capacity();
        let voter_count = rep.voters.len().max(1);
        for (db_name, row) in &want.databases {
            if row.state != DatabaseState::Ready
                || row.home == CONTROL_GROUP_ID
                || !row.ranges.active_reshard_jobs.is_empty()
            {
                continue;
            }
            let Some(db) = self.databases.open_database_by_name(db_name) else {
                continue;
            };
            let Some((table_oid, source_group, cut_at)) =
                db.next_auto_split_candidate(voter_count, distinct_groups, max_groups)
            else {
                continue;
            };
            let databases = Arc::clone(&self.databases);
            let db_owned = db_name.clone();
            let deadline = self.deadline;
            let _ = self.databases.spawn_online_ddl(move || {
                let until = Instant::now()
                    .checked_add(deadline)
                    .unwrap_or_else(Instant::now);
                let Some(open_db) = databases.open_database_by_name(&db_owned) else {
                    return Ok(DatabaseOpDone::OnlineDdl {
                        tag: "RESHARD",
                        notice: None,
                    });
                };
                let Ok(conn) = open_db.home().db.connect() else {
                    return Ok(DatabaseOpDone::OnlineDdl {
                        tag: "RESHARD",
                        notice: None,
                    });
                };
                let Ok(rows) = query_rows(
                    &conn,
                    "SELECT relname FROM pg_class WHERE oid = ?1 LIMIT 1",
                    &[Value::from_i64(i64::from(table_oid))],
                ) else {
                    return Ok(DatabaseOpDone::OnlineDdl {
                        tag: "RESHARD",
                        notice: None,
                    });
                };
                let Some(Value::Text(name)) = rows.first().and_then(|r| r.first()) else {
                    return Ok(DatabaseOpDone::OnlineDdl {
                        tag: "RESHARD",
                        notice: None,
                    });
                };
                let _ = run_trigger_range_split(
                    &databases,
                    TriggerRangeSplitArgs {
                        database: &db_owned,
                        table_name: name.as_str(),
                        source_group,
                        explicit_cut: Some(cut_at.at),
                        explicit_target_group: None,
                        target_lead: None,
                        until,
                    },
                );
                Ok(DatabaseOpDone::OnlineDdl {
                    tag: "RESHARD",
                    notice: None,
                })
            });
            break;
        }
    }

    fn snapshot_have(&mut self, want: &PgCatalog) -> (BTreeMap<GroupId, Held>, Option<Instant>) {
        let node_id = self.databases.node_id().0;
        let now = Instant::now();
        let deadline = self.deadline;
        let mut desired_leads: BTreeMap<GroupId, NodeId> = BTreeMap::new();
        for row in want.databases.values() {
            desired_leads.insert(row.home, row.lead);
            if !row.is_home_only() {
                for g in row.ranges.all_groups() {
                    if g != row.home {
                        desired_leads.insert(g, desired_group_lead(row, g));
                    }
                }
                for &g in &row.local_holders {
                    if g != row.home {
                        desired_leads
                            .entry(g)
                            .or_insert_with(|| desired_group_lead(row, g));
                    }
                }
            }
        }
        let mut have = BTreeMap::new();
        let mut next_wake: Option<Instant> = None;
        for (&group, entry) in &mut self.local {
            let held = match entry {
                LocalGroup::Open(open) => {
                    let (leadership, committed) = match open.runtime.replica() {
                        Some(replica) => match replica.status() {
                            Ok(st) if st.leader == node_id && st.fenced.is_none() => {
                                let completed = replica.transfer_completed();
                                let live_voters: Vec<NodeId> = replica
                                    .live_voters()
                                    .unwrap_or_default()
                                    .into_iter()
                                    .map(NodeId)
                                    .collect();
                                let target = desired_leads
                                    .get(&group)
                                    .copied()
                                    .unwrap_or(NodeId(node_id));
                                let (transfer, wake_at, newly_exhausted) = open.transfer.advance(
                                    TransferAdvance {
                                        node: NodeId(node_id),
                                        term: st.term,
                                        target,
                                        completed,
                                        has_pending_conf: replica.has_pending_conf(),
                                        election_timeout: replica.election_timeout(),
                                        deadline,
                                        now,
                                    },
                                    &live_voters,
                                );
                                if let Some(at) = wake_at {
                                    next_wake = Some(match next_wake {
                                        Some(prev) => prev.min(at),
                                        None => at,
                                    });
                                }
                                if newly_exhausted {
                                    tracing::warn!(
                                        target: TARGET,
                                        event = "group.transfer_exhausted",
                                        group = group.0,
                                        term = st.term,
                                        target = target.0,
                                        "leader hand-over retry budget exhausted for (term, target); pausing retries to avoid starving writes"
                                    );
                                }
                                (
                                    GroupLeadership::Leader {
                                        node: NodeId(node_id),
                                        term: st.term,
                                        live_voters,
                                        transfer,
                                    },
                                    st.applied >= 1,
                                )
                            }
                            Ok(st) => {
                                open.transfer = TransferTracker::Idle;
                                (GroupLeadership::Follower, st.applied >= 1)
                            }
                            Err(_) => {
                                open.transfer = TransferTracker::Idle;
                                (GroupLeadership::Follower, false)
                            }
                        },
                        None => (
                            GroupLeadership::Leader {
                                node: NodeId(node_id),
                                term: 1,
                                live_voters: vec![NodeId(node_id)],
                                transfer: TransferGate::Ready,
                            },
                            true,
                        ),
                    };
                    // Dekker ordering against `PgDatabases::bind_login`: `set_catalog` published
                    // `Dropping` before this fence, so reading `sessions()` here observes any
                    // racing login that did not see `Dropping`.
                    std::sync::atomic::fence(Ordering::SeqCst);
                    let has_active_intents = open
                        .runtime
                        .replica()
                        .is_some_and(|r| r.published_read_point().has_active_pg_intents());
                    Held::Open {
                        database: open.database.clone(),
                        sessions: open.runtime.sessions(),
                        leadership,
                        committed,
                        reported_clear_op: open.reported_clear_op,
                        has_active_intents,
                    }
                }
                LocalGroup::Failed(f) => Held::Failed {
                    database: f.database.clone(),
                    reason: f.reason.clone(),
                    recovery_tried: f.recovery_tried,
                    reported_clear_op: f.reported_clear_op,
                },
                LocalGroup::Stale {
                    reported_clear_op,
                    has_active_intents,
                } => Held::Stale {
                    reported_clear_op: *reported_clear_op,
                    has_active_intents: *has_active_intents,
                },
                LocalGroup::Cleared { op } => Held::Cleared { op: *op },
                LocalGroup::Dropped { op } => Held::Dropped { op: *op },
            };
            have.insert(group, held);
        }
        (have, next_wake)
    }

    fn reconcile_once(&mut self) -> Option<Instant> {
        // Bound iterative follow-up passes per wakeup by the catalog size so chained local
        // transitions (e.g. standalone Open -> Created -> Ready) settle in one wakeup without an
        // arbitrary loop constant.
        let max_passes = self.databases.catalog().databases.len().saturating_add(3);
        let mut next_wake = None;
        for _ in 0..max_passes {
            if self.wake.stopped.load(Ordering::Acquire) {
                return None;
            }
            self.drain_fenced_events();
            let want = self.reload_control_catalog();
            if want.epoch != self.last_catalog_epoch {
                self.last_catalog_epoch = want.epoch;
                self.reset_retryable_open_failures();
            }
            self.maybe_advance_drops_on_leader(&want);
            let want = self.databases.catalog();
            self.maybe_rebalance_leaders_on_leader(&want);
            let want = self.databases.catalog();
            let reshard_wake = self.maybe_drive_active_reshards_on_leader(&want);
            self.maybe_resume_revoking_escrows_on_leader(&want);
            self.maybe_auto_split_on_leader(&want);
            let (have, wake_at) = self.snapshot_have(&want);
            next_wake = match (wake_at, reshard_wake) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let actions = reconcile(&want, &have);
            if actions.is_empty() {
                // Prune completed tracking entries for groups absent from `want`.
                let mut active_groups: BTreeSet<GroupId> = BTreeSet::new();
                for r in want.databases.values() {
                    active_groups.insert(r.home);
                    if !r.is_home_only() {
                        active_groups.extend(r.ranges.all_groups());
                        active_groups.extend(r.local_holders.iter().copied());
                    }
                }
                self.local.retain(|group, entry| {
                    active_groups.contains(group)
                        || !matches!(
                            entry,
                            LocalGroup::Cleared { .. } | LocalGroup::Dropped { .. }
                        )
                });
                return next_wake;
            }
            let mut progressed = false;
            for action in actions {
                if self.execute_action(action) {
                    progressed = true;
                }
            }
            if !progressed {
                return next_wake;
            }
        }
        next_wake
    }

    fn execute_action(&mut self, action: HostAction) -> bool {
        match action {
            HostAction::Open(spec) => self.exec_open(spec),
            HostAction::Close(group) => self.exec_close(group),
            HostAction::Remove(group) => self.exec_remove(group),
            HostAction::Report(seen) => self.exec_report(seen),
            HostAction::TransferLeader { group, target } => {
                self.exec_transfer_leader(group, target)
            }
        }
    }

    fn exec_transfer_leader(&mut self, group: GroupId, target: NodeId) -> bool {
        let Some(LocalGroup::Open(open)) = self.local.get_mut(&group) else {
            return false;
        };
        let Some(replica) = open.runtime.replica().cloned() else {
            return false;
        };
        let Ok(st) = replica.status() else {
            return false;
        };
        if st.fenced.is_some() || st.leader != self.databases.node_id().0 || target.0 == st.node_id
        {
            return false;
        }
        let completed = replica.transfer_completed();
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        match replica.try_transfer_leader(target.0, until) {
            Ok(true) => {
                let attempt = open.transfer.record_dispatched(st.term, target, completed);
                tracing::info!(
                    target: TARGET,
                    event = "group.transfer_leader",
                    group = group.0,
                    term = st.term,
                    target = target.0,
                    attempt,
                    "dispatched targeted leader hand-over for PostgreSQL database group"
                );
                true
            }
            Ok(false) => false,
            Err(err) => {
                tracing::warn!(
                    target: TARGET,
                    event = "group.transfer_leader_failed",
                    group = group.0,
                    target = target.0,
                    error = %err,
                    "targeted leader hand-over refused"
                );
                false
            }
        }
    }

    fn exec_open(&mut self, spec: GroupSpec) -> bool {
        let group = spec.group;
        let db_path = group_db_path(&self.data_dir, group);
        let dir_existed = db_path.parent().is_some_and(Path::exists);
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);

        let opened = if let Some(rep) = &self.replicated {
            let Some(shared_log) = self.databases.shared_log() else {
                tracing::error!(
                    target: TARGET,
                    event = "group.open_failed",
                    group = group.0,
                    "replicated GroupHost missing SharedPgLog"
                );
                return false;
            };
            let learners = if rep.voters.contains(&rep.node_id) {
                Vec::new()
            } else {
                vec![rep.node_id]
            };
            let config = ReplicaConfig {
                node_id: rep.node_id,
                voters: rep.voters.clone(),
                learners,
                bootstrap: None,
            };
            PgRuntime::open_replicated_group(ReplicatedPgGroupOpen {
                group,
                db_path: &db_path,
                shared_log,
                config,
                durability: rep.durability.clone(),
                policy: rep.policy,
                budget: &self.budget,
                require_tls: self.require_tls,
                deadline: self.deadline,
                until,
            })
            .map(|(rt, join)| (rt, Some(join)))
        } else {
            if let Some(parent) = db_path.parent()
                && let Err(err) = std::fs::create_dir_all(parent)
            {
                self.record_open_failure(
                    group,
                    &spec.database,
                    format!("mkdir failed: {err}"),
                    false,
                );
                return false;
            }
            PgRuntime::open(&db_path, &self.budget, self.session_limit, self.require_tls)
                .map(|rt| (rt, None))
        };

        let (runtime, join) = match opened {
            Ok(pair) => pair,
            Err(err) => {
                if !dir_existed && let Some(parent) = db_path.parent() {
                    let _ = std::fs::remove_dir(parent);
                }
                let terminal = self
                    .databases
                    .shared_log()
                    .is_some_and(|log| log.is_group_damaged(group));
                self.record_open_failure(group, &spec.database, err.to_string(), terminal);
                return false;
            }
        };

        self.next_instance_id = self.next_instance_id.wrapping_add(1);
        let instance_id = self.next_instance_id;

        if let (Some(rep), Some(replica)) = (&self.replicated, runtime.replica.clone()) {
            let sink = rep.peer_hub.register_group(
                group,
                replica.clone(),
                isolated_on_ended(
                    group,
                    instance_id,
                    Arc::downgrade(&self.databases),
                    Arc::clone(&self.fenced_inbox),
                    Arc::clone(&self.wake),
                ),
            );
            if let Err(err) = replica.attach_outbound(sink) {
                rep.peer_hub.unregister_group(group);
                replica.supersede();
                drop(runtime);
                if let Some(join) = join {
                    join.join();
                }
                self.record_open_failure(
                    group,
                    &spec.database,
                    format!("attaching mux sink: {err}"),
                    false,
                );
                return false;
            }
            let wake_cb = Arc::clone(&self.wake);
            replica.set_on_change(Arc::new(move || wake_cb.ring()));
        }

        let is_home = group == spec.row.home;
        let open_runtime = if is_home {
            let pg_db = PgDatabase::new(Arc::clone(&spec.row), runtime);
            self.databases.register_open(Arc::clone(&pg_db));
            OpenGroupRuntime::Home(pg_db)
        } else {
            let rt = Arc::new(runtime);
            self.databases.register_range_group(group, Arc::clone(&rt));
            OpenGroupRuntime::Range(rt)
        };
        self.local.insert(
            group,
            LocalGroup::Open(OpenGroupEntry {
                instance_id,
                database: spec.database,
                runtime: open_runtime,
                join,
                reported_clear_op: None,
                transfer: TransferTracker::Idle,
            }),
        );
        tracing::info!(
            target: TARGET,
            event = "group.opened",
            group = group.0,
            is_home,
            "opened PostgreSQL database group"
        );
        true
    }

    fn record_open_failure(
        &mut self,
        group: GroupId,
        database: &str,
        reason: String,
        terminal: bool,
    ) {
        self.databases.mark_group_unavailable(group);
        self.databases
            .record_group_open_failure(group, reason.clone());
        tracing::warn!(
            target: TARGET,
            event = "group.open_failed",
            group = group.0,
            database = %database,
            reason = %reason,
            terminal,
            "refusing unavailable PostgreSQL database group (57P03); other databases unaffected"
        );
        self.local.insert(
            group,
            LocalGroup::Failed(FailedGroupEntry {
                database: database.to_owned(),
                reason,
                recovery_tried: true,
                terminal,
                reported_clear_op: None,
            }),
        );
    }

    fn exec_close(&mut self, group: GroupId) -> bool {
        let Some(existing) = self.local.remove(&group) else {
            return false;
        };
        if let LocalGroup::Open(entry) = existing {
            entry.runtime.evict();
            if let Some(replica) = entry.runtime.replica() {
                replica.clear_on_change();
                replica.supersede();
            }
            if let Some(rep) = &self.replicated {
                rep.peer_hub.unregister_group(group);
            }
            if let Some(hub) = self.databases.remote_hub() {
                hub.evict_group_executors(group);
            }
            self.databases.unregister_open(group);
            drop(entry.runtime);
            if let Some(join) = entry.join {
                join.join();
            }
            self.local.insert(
                group,
                LocalGroup::Stale {
                    reported_clear_op: None,
                    has_active_intents: false,
                },
            );
            self.reset_retryable_open_failures();
            tracing::info!(
                target: TARGET,
                event = "group.closed",
                group = group.0,
                "closed PostgreSQL database group"
            );
            return true;
        }
        self.local.insert(group, existing);
        false
    }

    fn exec_remove(&mut self, group: GroupId) -> bool {
        if let Some(rep) = &self.replicated {
            rep.peer_hub.unregister_group(group);
        }
        self.databases.unregister_open(group);

        let mut ok = true;
        let dir = group_dir(&self.data_dir, group);
        if dir.exists()
            && let Err(err) = std::fs::remove_dir_all(&dir)
        {
            ok = false;
            tracing::warn!(
                target: TARGET,
                event = "group.remove_dir_failed",
                group = group.0,
                path = %dir.display(),
                error = %err,
                "failed removing dropped database group directory; keeping group stale for retry"
            );
        }
        if let Some(shared_log) = self.databases.shared_log()
            && let Err(err) = shared_log.remove_group(group)
        {
            ok = false;
            tracing::warn!(
                target: TARGET,
                event = "group.remove_log_failed",
                group = group.0,
                error = %err,
                "failed removing dropped database group from shared WAL; keeping group stale for retry"
            );
        }
        if !ok {
            self.local.insert(
                group,
                LocalGroup::Stale {
                    reported_clear_op: None,
                    has_active_intents: false,
                },
            );
            return false;
        }
        self.databases.clear_group_open_failure(group);
        self.local.remove(&group);
        self.reset_retryable_open_failures();
        tracing::info!(
            target: TARGET,
            event = "group.removed",
            group = group.0,
            "removed dropped PostgreSQL database group files and shared WAL entry"
        );
        true
    }

    fn exec_report(&mut self, seen: Seen) -> bool {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        let node = self.databases.node_id();
        let (live, quorum) = self.current_live_voters_and_quorum();

        match seen {
            Seen::Created {
                database,
                group,
                op,
            } => {
                let res = mutate_persisted_catalog(&self.databases, until, |cat| {
                    match cat.finish_create(&database, op) {
                        Some(next) => Ok(CatalogStep::Write(next, true)),
                        None => Ok(CatalogStep::NoOp(false)),
                    }
                });
                match res {
                    Ok((_, wrote)) => {
                        if wrote {
                            tracing::info!(
                                target: TARGET,
                                event = "database.ready",
                                group = group.0,
                                "database transitioned Creating -> Ready"
                            );
                        }
                        wrote
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: TARGET,
                            event = "database.ready_failed",
                            group = group.0,
                            error = ?err,
                            "failed committing Creating -> Ready transition"
                        );
                        false
                    }
                }
            }
            Seen::DropInUse {
                database,
                group: _,
                op,
                sessions,
            } => {
                let res = mutate_persisted_catalog(&self.databases, until, |cat| {
                    match cat.record_drop_report(
                        &database,
                        op,
                        node,
                        DropMemberReport::InUse { sessions },
                        &live,
                        quorum,
                    ) {
                        Some(next) => Ok(CatalogStep::Write(next, true)),
                        None => Ok(CatalogStep::NoOp(false)),
                    }
                });
                matches!(res, Ok((_, true)))
            }
            Seen::DropClear {
                database,
                group,
                op,
            } => {
                let res = mutate_persisted_catalog(&self.databases, until, |cat| {
                    match cat.record_drop_report(
                        &database,
                        op,
                        node,
                        DropMemberReport::Clear,
                        &live,
                        quorum,
                    ) {
                        Some(next) => Ok(CatalogStep::Write(next, true)),
                        None => Ok(CatalogStep::NoOp(false)),
                    }
                });
                match res {
                    Ok(_) => {
                        match self.local.get_mut(&group) {
                            Some(LocalGroup::Open(open)) => open.reported_clear_op = Some(op),
                            Some(LocalGroup::Failed(f)) => f.reported_clear_op = Some(op),
                            Some(LocalGroup::Stale {
                                reported_clear_op, ..
                            }) => {
                                *reported_clear_op = Some(op);
                            }
                            _ => {
                                self.local.insert(group, LocalGroup::Cleared { op });
                            }
                        }
                        true
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: TARGET,
                            event = "database.drop_clear_failed",
                            group = group.0,
                            error = ?err,
                            "failed committing DropClear report"
                        );
                        false
                    }
                }
            }
            Seen::DropRemoved {
                database,
                group,
                op,
            } => {
                if matches!(
                    self.local.get(&group),
                    Some(LocalGroup::Open(_) | LocalGroup::Failed(_) | LocalGroup::Stale { .. })
                ) {
                    return false;
                }
                let res = mutate_persisted_catalog(&self.databases, until, |cat| {
                    match cat.record_drop_report(
                        &database,
                        op,
                        node,
                        DropMemberReport::Removed,
                        &live,
                        quorum,
                    ) {
                        Some(next) => Ok(CatalogStep::Write(next, true)),
                        None => Ok(CatalogStep::NoOp(false)),
                    }
                });
                match res {
                    Ok(_) => {
                        self.local.insert(group, LocalGroup::Dropped { op });
                        true
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: TARGET,
                            event = "database.drop_removed_failed",
                            group = group.0,
                            error = ?err,
                            "failed committing DropRemoved report"
                        );
                        false
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::catalog::RangeMap;

    fn row(oid: u32, name: &str, state: DatabaseState, group: u64) -> Arc<DatabaseRow> {
        Arc::new(DatabaseRow {
            oid,
            name: name.to_owned(),
            owner: "alice".to_owned(),
            state,
            home: GroupId(group),
            lead: NodeId(1),
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        })
    }

    #[test]
    fn w48a_3_reconcile_pure_creating_ready_dropping_and_stale_cleanup() {
        // 1. Control-only catalog -> zero actions even when control is absent from `have`.
        let mut cat = PgCatalog::initial(NodeId(1));
        let mut have = BTreeMap::new();
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 2. Creating row not yet open -> Open(GroupSpec).
        let app_creating = row(16384, "app", DatabaseState::Creating { op: 1 }, 2);
        cat.databases
            .insert("app".to_owned(), Arc::clone(&app_creating));
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Open(GroupSpec {
                group: GroupId(2),
                database: "app".to_owned(),
                row: Arc::clone(&app_creating),
            })]
        );

        // 3. Creating row open on follower or leader without first commit -> wait (no action).
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Follower,
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        let leader_on_1 = || GroupLeadership::Leader {
            node: NodeId(1),
            term: 1,
            live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            transfer: TransferGate::Ready,
        };

        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: leader_on_1(),
                committed: false,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 4. Creating row open on leader with first entry committed -> Report(Created).
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: leader_on_1(),
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Report(Seen::Created {
                database: "app".to_owned(),
                group: GroupId(2),
                op: 1,
            })]
        );

        // 5. Ready row already open -> no action; Failed with recovery_tried=false -> Open once;
        //    Failed with recovery_tried=true -> no spin loop!
        cat.databases
            .insert("app".to_owned(), row(16384, "app", DatabaseState::Ready, 2));
        assert_eq!(reconcile(&cat, &have), Vec::new());
        have.insert(
            GroupId(2),
            Held::Failed {
                database: "app".to_owned(),
                reason: "fenced".to_owned(),
                recovery_tried: false,
                reported_clear_op: None,
            },
        );
        assert!(matches!(
            reconcile(&cat, &have).as_slice(),
            [HostAction::Open(GroupSpec {
                group: GroupId(2),
                ..
            })]
        ));
        have.insert(
            GroupId(2),
            Held::Failed {
                database: "app".to_owned(),
                reason: "damaged".to_owned(),
                recovery_tried: true,
                reported_clear_op: None,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 6. Dropping { force: false } with live sessions -> DropInUse (never closes/removes!).
        cat.databases.insert(
            "app".to_owned(),
            row(
                16384,
                "app",
                DatabaseState::Dropping {
                    op: 2,
                    force: false,
                },
                2,
            ),
        );
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 2,
                leadership: leader_on_1(),
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Report(Seen::DropInUse {
                database: "app".to_owned(),
                group: GroupId(2),
                op: 2,
                sessions: 2,
            })]
        );

        // 7. Dropping { force: false } with 0 sessions -> DropClear once, then idle until promoted.
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: leader_on_1(),
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Report(Seen::DropClear {
                database: "app".to_owned(),
                group: GroupId(2),
                op: 2,
            })]
        );
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: leader_on_1(),
                committed: true,
                reported_clear_op: Some(2),
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 8. Dropping { force: true } -> Close + Remove + Report(DropRemoved), then idempotent.
        cat.databases.insert(
            "app".to_owned(),
            row(
                16384,
                "app",
                DatabaseState::Dropping { op: 2, force: true },
                2,
            ),
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![
                HostAction::Close(GroupId(2)),
                HostAction::Remove(GroupId(2)),
                HostAction::Report(Seen::DropRemoved {
                    database: "app".to_owned(),
                    group: GroupId(2),
                    op: 2,
                }),
            ]
        );
        have.insert(GroupId(2), Held::Dropped { op: 2 });
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 9. Absent from catalog (stopped follower restart) -> Remove stale group & Close+Remove open group.
        cat.databases.remove("app");
        have.insert(
            GroupId(2),
            Held::Stale {
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        have.insert(
            GroupId(3),
            Held::Open {
                database: "old".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Follower,
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![
                HostAction::Remove(GroupId(2)),
                HostAction::Close(GroupId(3)),
                HostAction::Remove(GroupId(3)),
            ]
        );
    }

    /// W48A-3 (`R48 §4.3, §4.7`): deterministic crash at every intermediate step of `Creating`
    /// (Cut 1: right after `Creating` committed to `__amphora_pg_databases` before group directory
    /// exists; Cut 2: after `<data_dir>/pg/<group>/` already opened on disk while row is still
    /// `Creating`) converges automatically to `Ready` on `GroupHost` restart.
    #[test]
    fn w48a_a_create_cut_at_every_step_ends_ready_in_process() {
        let dir = tempfile::tempdir().unwrap();
        let pg_path = dir.path().join("postgres.db");
        let budget = crate::memory::process();
        let until = Instant::now() + Duration::from_secs(10);

        // Cut 1: commit `Creating { op: 1 }` for `cut1` (GroupId(2)) with no GroupHost running,
        // then drop everything (crash before group dir or runtime exists).
        {
            let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            mutate_persisted_catalog(&dbs, until, |cat| {
                let (next, row) = cat.begin_create("cut1", "alice", NodeId(1), None)?;
                Ok(CatalogStep::Write(next, row))
            })
            .unwrap();
        }
        assert!(!group_dir(dir.path(), GroupId(2)).exists());

        // Restart with GroupHost -> Cut 1 recovers cleanly to Ready and creates `<data_dir>/pg/2/`.
        {
            let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            let mut host = GroupHost::start(GroupHostConfig {
                data_dir: dir.path().to_path_buf(),
                databases: Arc::clone(&dbs),
                budget: Arc::clone(&budget),
                session_limit: 4,
                require_tls: false,
                deadline: Duration::from_secs(10),
                replicated: None,
            })
            .unwrap();
            let snap = dbs.catalog();
            assert_eq!(snap.databases["cut1"].state, DatabaseState::Ready);
            assert!(group_dir(dir.path(), GroupId(2)).exists());
            let target = dbs.bind_login("cut1", "alice").unwrap();
            assert_eq!(target.name(), "cut1");
            drop(target);
            host.stop_and_join();
        }

        // Cut 2: commit `Creating` for `cut2` (GroupId(3)) AND pre-open `<data_dir>/pg/3/db` on
        // disk while row stays `Creating`, then crash before `Creating -> Ready` commits.
        {
            let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            mutate_persisted_catalog(&dbs, until, |cat| {
                let (next, row) = cat.begin_create("cut2", "bob", NodeId(1), None)?;
                Ok(CatalogStep::Write(next, row))
            })
            .unwrap();
            let g3_db = group_db_path(dir.path(), GroupId(3));
            std::fs::create_dir_all(g3_db.parent().unwrap()).unwrap();
            let _pre = PgRuntime::open(&g3_db, &budget, 4, false).unwrap();
        }
        assert!(group_dir(dir.path(), GroupId(3)).exists());

        // Restart with GroupHost -> Cut 2 reopens existing Group 3 and converges cleanly to Ready.
        {
            let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            let mut host = GroupHost::start(GroupHostConfig {
                data_dir: dir.path().to_path_buf(),
                databases: Arc::clone(&dbs),
                budget: Arc::clone(&budget),
                session_limit: 4,
                require_tls: false,
                deadline: Duration::from_secs(10),
                replicated: None,
            })
            .unwrap();
            let snap = dbs.catalog();
            assert_eq!(snap.databases["cut1"].state, DatabaseState::Ready);
            assert_eq!(snap.databases["cut2"].state, DatabaseState::Ready);
            let t2 = dbs.bind_login("cut2", "bob").unwrap();
            assert_eq!(t2.name(), "cut2");
            drop(t2);
            host.stop_and_join();
        }
    }

    fn commit_replicated_sql(
        target: &crate::postgres::databases::DatabaseTarget,
        sql: &str,
        until: Instant,
    ) {
        let replica = target.home().replica.as_ref().unwrap();
        let published = replica.published_read_point();
        loop {
            replica.read_index_pg(until).unwrap();
            let conn = target.home().db.connect().unwrap();
            let storage = conn.versioned_storage().unwrap();
            let (at, _) = published.load();
            let orig_schema_cookie = storage.schema_cookie();
            let Some(_ov) = conn
                .begin_speculative_at(None, at.gen_id, at.mvcc_ts)
                .unwrap()
            else {
                continue;
            };
            conn.execute(sql).unwrap();
            let speculative_schema = conn.current_schema();
            let mut resolved = conn.finish_speculative().unwrap();
            crate::db::Db::append_missing_made_tree_orders(&speculative_schema, &mut resolved.ops)
                .unwrap();
            let read_set = LogicalReadSet::from(&resolved.read_set);
            let prepared = ReplicatedPrepared::from_resolved_pg(
                Point {
                    index: at.applied_index,
                    term: at.applied_term,
                },
                orig_schema_cookie,
                Vec::new(),
                (at.applied_index, resolved, read_set),
            )
            .unwrap();
            match replica.propose_pg_prepared_sync(prepared, 0, until) {
                Ok(_) => return,
                Err(Refusal::Conflict { .. } | Refusal::Serialization { .. }) => continue,
                Err(err) => panic!("propose_pg_prepared_sync `{sql}` failed: {err}"),
            }
        }
    }

    fn read_replicated_kv(
        target: &crate::postgres::databases::DatabaseTarget,
        until: Instant,
    ) -> Vec<(i64, String)> {
        let replica = target.home().replica.as_ref().unwrap();
        replica.read_index_pg(until).unwrap();
        let conn = target.home().db.connect().unwrap();
        let rows = query_rows(&conn, "SELECT k, v FROM kv ORDER BY k", &[]).unwrap();
        rows.into_iter()
            .map(|r| match (r.first(), r.get(1)) {
                (Some(Value::Numeric(Numeric::Integer(k))), Some(Value::Text(t))) => {
                    (*k, t.as_str().to_owned())
                }
                other => panic!("unexpected kv row: {other:?}"),
            })
            .collect()
    }

    /// W48A-3 white-box isolation test (`R48 §4.2, §4.7`): triggers a real
    /// [`crate::replication::ReplicaHandle::supersede`] on Group 2 (`db_two`) and proves end-to-end
    /// `MuxGroupSink::on_ended -> isolated_on_ended -> GroupHost::drain_fenced_events -> 57P03` on
    /// Group 2 while Group 1 (`postgres`) and Group 3 (`db_three`) stay live serving replicated R/W
    /// and `DaemonContext::fence` is NOT tripped (then contrasts by superseding Group 1 to prove
    /// `DaemonContext::fence` IS wired for the control group).
    #[test]
    fn w48a_3_supersede_triggers_isolated_on_ended_drain_and_57p03_without_daemon_fence() {
        use std::net::{Ipv4Addr, SocketAddr, TcpListener};

        use crate::daemon::{ClusterMode, Daemon, PgTlsMode, ServerSpec};
        use crate::postgres::catalog::CANNOT_CONNECT_NOW;
        use crate::postgres::listener::StoredRoles;
        use crate::postgres::wire::Severity;
        use crate::serve;

        let dir = tempfile::tempdir().unwrap();
        let native_port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut spec = ServerSpec::local(dir.path().join("node-1"));
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, native_port)));
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.install_signals = false;
        spec.cores = Some(2);
        spec.pg_roles = Some(StoredRoles::single_user("amphora", "secret-19", true).unwrap());
        spec.pg_tls_mode = PgTlsMode::Optional;
        spec.cluster_secret = Some(b"w48a-3-whitebox-isolation-secret01".to_vec());
        spec.deadline = Duration::from_secs(15);
        spec.cluster = ClusterMode::Replicated {
            node_id: 1,
            voters: vec![1],
            peers: vec![serve::Member {
                node: 1,
                addr: format!("127.0.0.1:{native_port}"),
            }],
            region: None,
            durability: Durability::Persisted,
            quorum_guard: false,
        };

        let daemon = Daemon::start(spec).unwrap();
        let dbs = Arc::clone(daemon.pg_databases().unwrap());
        let until = Instant::now() + Duration::from_secs(15);
        dbs.control()
            .home()
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(0, until)
            .unwrap();

        assert_eq!(
            run_create_database(&dbs, "db_two", "amphora", until).unwrap(),
            DatabaseOpDone::Created
        );
        assert_eq!(
            run_create_database(&dbs, "db_three", "amphora", until).unwrap(),
            DatabaseOpDone::Created
        );
        assert!(dbs.is_group_open(GroupId(2)));
        assert!(dbs.is_group_open(GroupId(3)));
        assert!(daemon.lifecycle().is_ready());

        // Seed replicated tables in `postgres` (Group 1) and `db_three` (Group 3).
        let pg_target = dbs.bind_login("postgres", "amphora").unwrap();
        let g3_target = dbs.bind_login("db_three", "amphora").unwrap();
        for target in [&pg_target, &g3_target] {
            commit_replicated_sql(
                target,
                "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)",
                until,
            );
            commit_replicated_sql(target, "INSERT INTO kv VALUES (1, 'init')", until);
        }

        // Hold an active session on Group 2 (`db_two`) and trigger real `ReplicaHandle::supersede()`.
        let active_g2 = dbs.bind_login("db_two", "amphora").unwrap();
        let g2_replica = active_g2.home().replica.clone().unwrap();
        assert_eq!(dbs.isolated_failures_drained(), 0);
        assert!(!active_g2.database().is_evicted());

        g2_replica.supersede();

        // Wait event-driven for `MuxGroupSink::on_ended -> isolated_on_ended ->
        // GroupHost::drain_fenced_events` to drain and isolate Group 2.
        dbs.wait_catalog_until(until, |_| {
            if dbs.isolated_failures_drained() >= 1 && !dbs.is_group_open(GroupId(2)) {
                Some(Ok(()))
            } else {
                None
            }
        })
        .unwrap();

        assert_eq!(dbs.isolated_failures_drained(), 1);
        assert!(
            active_g2.database().is_evicted(),
            "already-bound Group 2 sessions must be evicted (57P01)"
        );
        drop(active_g2);

        let g2_login_err = dbs.bind_login("db_two", "amphora").err().unwrap();
        assert_eq!(g2_login_err.severity, Severity::Fatal);
        assert_eq!(g2_login_err.code, CANNOT_CONNECT_NOW);

        // DaemonContext::fence must NOT have tripped; Group 1 and Group 3 continue serving R/W.
        assert!(
            daemon.lifecycle().is_ready(),
            "GroupId(2+) supersede must NEVER trip DaemonContext::fence"
        );
        commit_replicated_sql(
            &pg_target,
            "INSERT INTO kv VALUES (2, 'after-g2-pg')",
            until,
        );
        commit_replicated_sql(
            &g3_target,
            "INSERT INTO kv VALUES (2, 'after-g2-g3')",
            until,
        );
        assert_eq!(
            read_replicated_kv(&pg_target, until),
            vec![(1, "init".to_owned()), (2, "after-g2-pg".to_owned())]
        );
        assert_eq!(
            read_replicated_kv(&g3_target, until),
            vec![(1, "init".to_owned()), (2, "after-g2-g3".to_owned())]
        );

        // GroupHost remains healthy and does NOT spin-reopen isolated Group 2 on later reconciles.
        assert_eq!(
            run_create_database(&dbs, "db_four", "amphora", until).unwrap(),
            DatabaseOpDone::Created
        );
        assert!(dbs.is_group_open(GroupId(4)));
        assert_eq!(
            dbs.bind_login("db_two", "amphora").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );
        assert_eq!(dbs.isolated_failures_drained(), 1);
        assert!(daemon.lifecycle().is_ready());

        drop(pg_target);
        drop(g3_target);

        // Contrast check (non-vacuity): superseding control group `postgres` (Group 1) DOES trip
        // `DaemonContext::fence`!
        dbs.control().home().replica.as_ref().unwrap().supersede();
        daemon.wait_until_stopping();
        assert!(
            !daemon.lifecycle().is_ready(),
            "control group supersede must trip DaemonContext::fence"
        );

        let _ = daemon.shutdown();
    }

    /// Verifies `GroupHost` lazy spawn (`Parked -> Running` on catalog creation and replicated
    /// schema arrival) and clean `Parked -> Stopped` shutdown without ever spawning a thread.
    #[test]
    fn w48a_3_group_host_lazy_spawn_parked_stop_and_catalog_wake() {
        let dir = tempfile::tempdir().unwrap();
        let pg_path = dir.path().join("postgres.db");
        let budget = crate::memory::process();
        let until = Instant::now() + Duration::from_secs(10);

        // 1. Clean single-database startup stays `Parked`; spurious wake with no catalog table
        //    keeps it `Parked`; `stop_and_join()` exits cleanly without spawning a thread.
        {
            let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            assert!(
                !dbs.control()
                    .home()
                    .db
                    .has_table(CATALOG_TABLE_NAME)
                    .unwrap()
            );
            let mut host = GroupHost::start(GroupHostConfig {
                data_dir: dir.path().to_path_buf(),
                databases: Arc::clone(&dbs),
                budget: Arc::clone(&budget),
                session_limit: 4,
                require_tls: false,
                deadline: Duration::from_secs(10),
                replicated: None,
            })
            .unwrap();
            assert!(host.is_parked());
            dbs.wake_host();
            assert!(
                host.is_parked(),
                "ordinary wake with no user databases or catalog table must stay Parked"
            );
            host.stop_and_join();
            assert!(host.is_stopped());
            dbs.wake_host();
            assert!(
                host.is_stopped(),
                "wake after stop_and_join must never spawn a thread"
            );
        }

        // 2. Follower-style DDL arrival: `__amphora_pg_databases` created directly in storage while
        //    cached `PgDatabases::catalog()` still holds only `postgres` -> `has_table` invalidates
        //    via `schema_cookie`, and a single wake transitions `Parked -> Running` and converges.
        {
            let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            let mut host = GroupHost::start(GroupHostConfig {
                data_dir: dir.path().to_path_buf(),
                databases: Arc::clone(&dbs),
                budget: Arc::clone(&budget),
                session_limit: 4,
                require_tls: false,
                deadline: Duration::from_secs(10),
                replicated: None,
            })
            .unwrap();
            assert!(host.is_parked());

            let (next_cat, row) = PgCatalog::initial(NodeId(1))
                .begin_create("replicated_like_db", "alice", NodeId(1), None)
                .unwrap();
            let conn = dbs.control().home().db.connect().unwrap();
            conn.execute("BEGIN").unwrap();
            write_catalog_on_conn(&conn, false, &next_cat).unwrap();
            conn.execute("COMMIT").unwrap();
            drop(conn);

            assert_eq!(dbs.catalog().databases.len(), 1);
            assert!(
                dbs.control()
                    .home()
                    .db
                    .has_table(CATALOG_TABLE_NAME)
                    .unwrap()
            );
            dbs.wake_host();

            dbs.wait_catalog_until(until, |cat| match cat.databases.get("replicated_like_db") {
                Some(r)
                    if r.home == row.home
                        && r.state == DatabaseState::Ready
                        && dbs.is_group_open(row.home) =>
                {
                    Some(Ok(()))
                }
                _ => None,
            })
            .unwrap();
            assert!(host.is_running());
            host.stop_and_join();
            assert!(host.is_stopped());
        }

        // 3. `Parked -> Running` via `run_create_database` on a fresh data dir, then restart with
        //    persisted user DB spawns immediately (`Running`) and opens synchronously.
        let dir2 = tempfile::tempdir().unwrap();
        let pg_path2 = dir2.path().join("postgres.db");
        {
            let rt = PgRuntime::open(&pg_path2, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            let mut host = GroupHost::start(GroupHostConfig {
                data_dir: dir2.path().to_path_buf(),
                databases: Arc::clone(&dbs),
                budget: Arc::clone(&budget),
                session_limit: 4,
                require_tls: false,
                deadline: Duration::from_secs(10),
                replicated: None,
            })
            .unwrap();
            assert!(host.is_parked());
            assert_eq!(
                run_create_database(&dbs, "lazy_db", "alice", until).unwrap(),
                DatabaseOpDone::Created
            );
            assert!(host.is_running());
            assert!(dbs.is_group_open(GroupId(2)));
            let target = dbs.bind_login("lazy_db", "alice").unwrap();
            assert_eq!(target.name(), "lazy_db");
            drop(target);
            host.stop_and_join();
            assert!(host.is_stopped());
        }

        {
            let rt = PgRuntime::open(&pg_path2, &budget, 4, false).unwrap();
            let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
            assert!(
                dbs.control()
                    .home()
                    .db
                    .has_table(CATALOG_TABLE_NAME)
                    .unwrap()
            );
            let mut host = GroupHost::start(GroupHostConfig {
                data_dir: dir2.path().to_path_buf(),
                databases: Arc::clone(&dbs),
                budget: Arc::clone(&budget),
                session_limit: 4,
                require_tls: false,
                deadline: Duration::from_secs(10),
                replicated: None,
            })
            .unwrap();
            assert!(
                host.is_running(),
                "persisted user database must start GroupHost immediately"
            );
            assert!(dbs.is_group_open(GroupId(2)));
            let target = dbs.bind_login("lazy_db", "alice").unwrap();
            assert_eq!(target.name(), "lazy_db");
            drop(target);
            host.stop_and_join();
            assert!(host.is_stopped());
        }
    }

    /// W48A-4 (`R48 §4.6`): pure sans-IO `reconcile` emits `HostAction::TransferLeader` ONLY when
    /// the database is `Ready`, this node is its current Raft leader, `row.lead != self`, `target`
    /// is currently a live voter of the group, and no transfer for `(group, term, target)` was
    /// already dispatched — suppressing spam within a term while allowing transfer on new terms or
    /// target reassignments.
    #[test]
    fn w48a_4_reconcile_emits_transfer_leader_only_for_live_target_once_per_term() {
        let mut cat = PgCatalog::initial(NodeId(1));
        let db1_row = Arc::new(DatabaseRow {
            oid: 16384,
            name: "db1".to_owned(),
            owner: "alice".to_owned(),
            state: DatabaseState::Ready,
            home: GroupId(2),
            lead: NodeId(2),
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        });
        cat.databases.insert("db1".to_owned(), Arc::clone(&db1_row));

        let mut have = BTreeMap::new();

        // 1. Follower never initiates TransferLeader.
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Follower,
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 2. Leader when target Node 2 is NOT in live_voters -> waits (no doomed transfer).
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 3,
                    live_voters: vec![NodeId(1), NodeId(3)],
                    transfer: TransferGate::Ready,
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 3. Leader when target Node 2 IS live and not yet attempted in term 3 -> emits once.
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 3,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Ready,
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::TransferLeader {
                group: GroupId(2),
                target: NodeId(2),
            }]
        );

        // 4. Same (term=3, target=2) already attempted -> suppressed (zero spam!).
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 3,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Suppressed {
                        term: 3,
                        target: NodeId(2),
                    },
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 5. Term advances (term=4) -> previous attempt no longer blocks retry.
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 4,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Suppressed {
                        term: 3,
                        target: NodeId(2),
                    },
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::TransferLeader {
                group: GroupId(2),
                target: NodeId(2),
            }]
        );

        // 6. Target reassigned to Node 3 within the same term -> emits TransferLeader to Node 3.
        let mut reassigned = (*db1_row).clone();
        reassigned.lead = NodeId(3);
        cat.databases.insert("db1".to_owned(), Arc::new(reassigned));
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 3,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Suppressed {
                        term: 3,
                        target: NodeId(2),
                    },
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::TransferLeader {
                group: GroupId(2),
                target: NodeId(3),
            }]
        );

        // 7. Already led by desired target (self == Node 3) -> zero actions.
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(3),
                    term: 5,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Ready,
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        // 8. `Creating` row whose initial leader differs from live `row.lead` hands over to
        //    `row.lead` BEFORE reporting `Created` -> `Ready` so the client's first post-create
        //    write never races with a post-`Ready` leader transfer.
        let mut creating = (*db1_row).clone();
        creating.state = DatabaseState::Creating { op: 7 };
        cat.databases.insert("db1".to_owned(), Arc::new(creating));
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 1,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Ready,
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::TransferLeader {
                group: GroupId(2),
                target: NodeId(2),
            }]
        );
        have.insert(
            GroupId(2),
            Held::Open {
                database: "db1".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(2),
                    term: 2,
                    live_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                    transfer: TransferGate::Ready,
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Report(Seen::Created {
                database: "db1".to_owned(),
                group: GroupId(2),
                op: 7,
            })]
        );
    }

    #[test]
    fn w48a_4b_reconcile_emits_close_and_remove_before_open() {
        let mut cat = PgCatalog::initial(NodeId(1));
        let dropping_row = row(
            16385,
            "old_drop",
            DatabaseState::Dropping { op: 2, force: true },
            3,
        );
        let new_ready = row(16386, "c_new", DatabaseState::Ready, 42);
        let new_creating = row(16387, "c_making", DatabaseState::Creating { op: 3 }, 43);
        cat.databases
            .insert("old_drop".to_owned(), Arc::clone(&dropping_row));
        cat.databases
            .insert("c_new".to_owned(), Arc::clone(&new_ready));
        cat.databases
            .insert("c_making".to_owned(), Arc::clone(&new_creating));

        let mut have = BTreeMap::new();
        have.insert(
            GroupId(2),
            Held::Stale {
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        have.insert(
            GroupId(3),
            Held::Open {
                database: "old_drop".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Follower,
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );

        let actions = reconcile(&cat, &have);
        let first_open = actions
            .iter()
            .position(|a| matches!(a, HostAction::Open(_)))
            .expect("expected Open actions");
        let last_cleanup = actions
            .iter()
            .rposition(|a| matches!(a, HostAction::Close(_) | HostAction::Remove(_)))
            .expect("expected Close/Remove actions");
        assert!(
            last_cleanup < first_open,
            "every Close/Remove must precede every Open so WAL/FD slots are freed first: {actions:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn w48a_4b_standalone_failed_create_rolls_back_promptly_without_zombie() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let pg_root = dir.path().join("pg");
        std::fs::create_dir_all(&pg_root).unwrap();
        let pg_path = dir.path().join("postgres.db");
        let budget = crate::memory::process();
        let rt = PgRuntime::open(&pg_path, &budget, 4, false).unwrap();
        let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
        let mut host = GroupHost::start(GroupHostConfig {
            data_dir: dir.path().to_path_buf(),
            databases: Arc::clone(&dbs),
            budget: Arc::clone(&budget),
            session_limit: 4,
            require_tls: false,
            deadline: Duration::from_secs(10),
            replicated: None,
        })
        .unwrap();

        // Make `<data_dir>/pg` read-only so opening Group 2 fails immediately.
        std::fs::set_permissions(&pg_root, std::fs::Permissions::from_mode(0o555)).unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        let err = run_create_database(&dbs, "doomed_db", "alice", until)
            .expect_err("failed storage open must return an error");
        assert_ne!(
            err.code.code(),
            "57014",
            "standalone failed open must abort immediately instead of timing out"
        );
        assert!(
            !dbs.catalog().databases.contains_key("doomed_db"),
            "failed CREATE DATABASE must roll back its Creating row completely"
        );

        // Once permissions recover, creating the same database name succeeds cleanly.
        std::fs::set_permissions(&pg_root, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            run_create_database(&dbs, "doomed_db", "alice", until).unwrap(),
            DatabaseOpDone::Created
        );
        assert_eq!(
            dbs.catalog().databases["doomed_db"].state,
            DatabaseState::Ready
        );

        host.stop_and_join();
    }

    /// REV-MAIN-L155-L157 P1 #1 + P2 #5: leader-transfer retries use Raft-derived attempt budgets
    /// and exponential backoff, pause completely once exhausted so writes are never starved, reset
    /// on term/target/liveness transitions, and `Creating` converges via `Seen::Created` when
    /// preferred `row.lead` is absent from Group 2+ `live_voters` or retries are exhausted.
    #[test]
    fn w48a_5b_transfer_retries_are_bounded_with_backoff_and_do_not_starve_writes() {
        let election = Duration::from_millis(200);
        let deadline = Duration::from_secs(5);
        // Derived from (election=200ms, deadline/2=2500ms): n=4 -> (4 + 8 - 1)*200ms = 2200ms <= 2500ms;
        // n=5 -> 4000ms > 2500ms.
        let budget = transfer_retry_budget(election, deadline);
        assert_eq!(budget, 4);
        assert_eq!(
            transfer_retry_budget(election, Duration::from_millis(300)),
            1
        );
        assert_eq!(
            transfer_backoff(election, deadline, 1),
            Duration::from_millis(200)
        );
        assert_eq!(
            transfer_backoff(election, deadline, 2),
            Duration::from_millis(400)
        );
        assert_eq!(
            transfer_backoff(election, deadline, 3),
            Duration::from_millis(800)
        );

        let mut tracker = TransferTracker::Idle;
        let voters = [NodeId(1), NodeId(2), NodeId(3)];
        let t0 = Instant::now();

        // While `has_pending_conf` is true, no transfer is dispatched and no budget is consumed.
        let (gate, wake, exhausted) = tracker.advance(
            TransferAdvance {
                node: NodeId(1),
                term: 3,
                target: NodeId(2),
                completed: 0,
                has_pending_conf: true,
                election_timeout: election,
                deadline,
                now: t0,
            },
            &voters,
        );
        assert_eq!(
            gate,
            TransferGate::Suppressed {
                term: 3,
                target: NodeId(2),
            }
        );
        assert!(wake.is_none());
        assert!(!exhausted);
        assert_eq!(tracker, TransferTracker::Idle);

        // Drive all `budget` failed attempts with strict backoff spacing until Exhausted.
        let mut now = t0;
        let mut completed = 0u64;
        for expected_attempt in 1..=budget {
            let (gate, wake, exhausted) = tracker.advance(
                TransferAdvance {
                    node: NodeId(1),
                    term: 3,
                    target: NodeId(2),
                    completed,
                    has_pending_conf: false,
                    election_timeout: election,
                    deadline,
                    now,
                },
                &voters,
            );
            assert_eq!(gate, TransferGate::Ready, "attempt {expected_attempt}");
            assert!(wake.is_none());
            assert!(!exhausted);
            assert_eq!(
                tracker.record_dispatched(3, NodeId(2), completed),
                expected_attempt
            );

            // While in-flight (`completed` unchanged), suppressed with zero polling timer.
            let (gate, wake, _) = tracker.advance(
                TransferAdvance {
                    node: NodeId(1),
                    term: 3,
                    target: NodeId(2),
                    completed,
                    has_pending_conf: false,
                    election_timeout: election,
                    deadline,
                    now,
                },
                &voters,
            );
            assert_eq!(
                gate,
                TransferGate::Suppressed {
                    term: 3,
                    target: NodeId(2),
                }
            );
            assert!(wake.is_none());

            // Simulate Raft transfer timeout settlement (`completed` advances).
            completed += 1;
            let (gate, wake, exhausted) = tracker.advance(
                TransferAdvance {
                    node: NodeId(1),
                    term: 3,
                    target: NodeId(2),
                    completed,
                    has_pending_conf: false,
                    election_timeout: election,
                    deadline,
                    now,
                },
                &voters,
            );
            if expected_attempt < budget {
                assert_eq!(
                    gate,
                    TransferGate::Suppressed {
                        term: 3,
                        target: NodeId(2),
                    }
                );
                let expected_wake = now + transfer_backoff(election, deadline, expected_attempt);
                assert_eq!(wake, Some(expected_wake));
                assert!(!exhausted);
                now = expected_wake;
            } else {
                assert_eq!(
                    gate,
                    TransferGate::Exhausted {
                        term: 3,
                        target: NodeId(2),
                    }
                );
                assert!(wake.is_none());
                assert!(exhausted);
            }
        }

        // Once Exhausted in (term=3, target=2), `Ready` emits zero TransferLeader (no write starvation),
        // while `Creating` falls back to `Seen::Created`!
        let mut cat = PgCatalog::initial(NodeId(1));
        let mut db_row = (*row(16384, "app", DatabaseState::Ready, 2)).clone();
        db_row.lead = NodeId(2);
        cat.databases
            .insert("app".to_owned(), Arc::new(db_row.clone()));
        let mut have = BTreeMap::new();
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 3,
                    live_voters: voters.to_vec(),
                    transfer: TransferGate::Exhausted {
                        term: 3,
                        target: NodeId(2),
                    },
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(reconcile(&cat, &have), Vec::new());

        let mut creating_row = db_row;
        creating_row.state = DatabaseState::Creating { op: 9 };
        cat.databases
            .insert("app".to_owned(), Arc::new(creating_row));
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Report(Seen::Created {
                database: "app".to_owned(),
                group: GroupId(2),
                op: 9,
            })],
            "exhausted Creating transfer must fall back to Seen::Created"
        );

        // P2 #5: Creating with preferred `row.lead` absent from Group 2+ `live_voters` emits
        // `Seen::Created` immediately so healthy 2/3 quorum never deadlocks.
        have.insert(
            GroupId(2),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Leader {
                    node: NodeId(1),
                    term: 1,
                    live_voters: vec![NodeId(1), NodeId(3)],
                    transfer: TransferGate::Ready,
                },
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Report(Seen::Created {
                database: "app".to_owned(),
                group: GroupId(2),
                op: 9,
            })],
            "Creating with absent preferred lead in Group 2+ must emit Seen::Created"
        );

        // Target leaving `live_voters` resets Exhausted -> Idle so a subsequent rejoin retries cleanly.
        let (gate_absent, _, _) = tracker.advance(
            TransferAdvance {
                node: NodeId(1),
                term: 3,
                target: NodeId(2),
                completed,
                has_pending_conf: false,
                election_timeout: election,
                deadline,
                now,
            },
            &[NodeId(1), NodeId(3)],
        );
        assert_eq!(gate_absent, TransferGate::Ready);
        let (gate_rejoined, _, _) = tracker.advance(
            TransferAdvance {
                node: NodeId(1),
                term: 3,
                target: NodeId(2),
                completed,
                has_pending_conf: false,
                election_timeout: election,
                deadline,
                now,
            },
            &voters,
        );
        assert_eq!(gate_rejoined, TransferGate::Ready);
    }

    #[test]
    fn reconcile_holds_group_with_active_intents_until_resolved() {
        let cat = PgCatalog::initial(NodeId(1));
        let mut have = BTreeMap::new();
        have.insert(
            GroupId(9),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Follower,
                committed: true,
                reported_clear_op: None,
                has_active_intents: true,
            },
        );
        assert!(
            reconcile(&cat, &have).is_empty(),
            "reconcile must refuse Close/Remove while has_active_intents is true"
        );
        have.insert(
            GroupId(9),
            Held::Open {
                database: "app".to_owned(),
                sessions: 0,
                leadership: GroupLeadership::Follower,
                committed: true,
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![
                HostAction::Close(GroupId(9)),
                HostAction::Remove(GroupId(9))
            ],
            "reconcile must close & remove retired group once active intents drain to zero"
        );
    }

    #[test]
    fn w49_8b_s1_reconcile_refuses_removing_stale_group_with_active_intents() {
        let cat = PgCatalog::initial(NodeId(1));
        let mut have = BTreeMap::new();
        have.insert(
            GroupId(10),
            Held::Stale {
                reported_clear_op: None,
                has_active_intents: true,
            },
        );
        assert!(
            reconcile(&cat, &have).is_empty(),
            "S1: reconcile must NOT emit Remove for Held::Stale while unresolved intents exist"
        );
        have.insert(
            GroupId(10),
            Held::Stale {
                reported_clear_op: None,
                has_active_intents: false,
            },
        );
        assert_eq!(
            reconcile(&cat, &have),
            vec![HostAction::Remove(GroupId(10))],
            "S1: reconcile emits Remove once stale group has zero active intents"
        );
    }
}
