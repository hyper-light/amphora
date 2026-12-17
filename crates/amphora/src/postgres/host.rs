//! Pure sans-IO PostgreSQL database group reconciler, durable control-group catalog persistence
//! (`__amphora_pg_databases`), and dedicated event-driven [`GroupHost`] thread (`R48 §4.1–4.4`,
//! `CLAUDE.md §9`).
//!
//! All non-control database files live under `<data_dir>/pg/<group_id>/` (never database-name
//! paths), share the node's single `postgres-raft.log` (`SharedPgLog`) and single `MuxPeerHub`
//! (`ZERO` additional sender threads or sockets), and isolate failures per group (`GroupId(2+)`
//! failure refuses `57P03` only on that database without fencing the daemon).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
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
    CONTROL_GROUP_ID, CatalogError, DatabaseRow, DatabaseState, DropMemberReport, DropStart,
    FIRST_USER_GROUP_ID, PgCatalog, choose_initial_lead,
};
use crate::postgres::databases::{PgDatabase, PgDatabases};
use crate::postgres::execute::Database as PgExecDatabase;
use crate::postgres::runtime::{PgRuntime, ReplicatedPgGroupOpen};
use crate::postgres::wire::{PgError, SqlState};
use crate::replication::readsets::LogicalReadSet;
use crate::replication::{
    AppliedReadPoint, Prepared as ReplicatedPrepared, RangeFenceOp, ReplicaHandle,
};
use crate::reshard::{GroupId, NodeId};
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
    },
    /// Group ended/fenced on this node; isolated to this database (`57P03`).
    Failed {
        database: String,
        reason: String,
        recovery_tried: bool,
        reported_clear_op: Option<u64>,
    },
    /// On-disk `<data_dir>/pg/<group>/` directory or `SharedPgLog` entry with no open replica.
    Stale { reported_clear_op: Option<u64> },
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
    // was dropped or retired (including while this member was stopped); close and remove all local
    // traces first so its shared WAL slot and descriptors are reclaimed before any `Open`.
    for (&group, held) in have {
        if group == CONTROL_GROUP_ID || wanted.contains_key(&group) {
            continue;
        }
        match held {
            Held::Open { .. } => {
                actions.push(HostAction::Close(group));
                actions.push(HostAction::Remove(group));
            }
            Held::Failed { .. } | Held::Stale { .. } => {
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
                        | Held::Stale { reported_clear_op },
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
    let _ = mutate_persisted_catalog(databases, until, |cat| {
        if let Some(row) = cat.databases.get(database)
            && (group == row.home || row.local_holders.contains(&group))
        {
            return Ok(CatalogStep::NoOp(()));
        }
        let next = cat.add_local_holder(database, group, max_groups)?;
        Ok(CatalogStep::Write(next, ()))
    })
    .map_err(|e| e.to_pg_error())?;
    Ok(())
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

/// High-level result of executing `CREATE DATABASE` or `DROP DATABASE` (`execute.rs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DatabaseOpDone {
    Created,
    Dropped { notice: Option<String> },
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
    join: Option<std::thread::JoinHandle<()>>,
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
    Stale { reported_clear_op: Option<u64> },
    Cleared { op: u64 },
    Dropped { op: u64 },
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
        }
    }

    fn seed_existing_local_groups(&mut self) {
        // 1. Scan `<data_dir>/pg/<group_id>/` directories on disk.
        let pg_root = self.data_dir.join("pg");
        if let Ok(entries) = std::fs::read_dir(&pg_root) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str()
                    && let Ok(id) = name.parse::<u64>()
                    && id >= FIRST_USER_GROUP_ID
                {
                    self.local.entry(GroupId(id)).or_insert(LocalGroup::Stale {
                        reported_clear_op: None,
                    });
                }
            }
        }
        // 2. Scan groups persisted in `SharedPgLog` (`postgres-raft.log`).
        if let Ok(groups) = self.databases.shared_log_groups() {
            for group in groups {
                if group.0 >= FIRST_USER_GROUP_ID {
                    self.local.entry(group).or_insert(LocalGroup::Stale {
                        reported_clear_op: None,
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
                self.databases.unregister_open(group);
                drop(entry.runtime);
                if let Some(join) = entry.join {
                    let _ = join.join();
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
            self.databases.unregister_open(group);
            let database = entry.database;
            let reported_clear_op = entry.reported_clear_op;
            drop(entry.runtime);
            if let Some(join) = entry.join {
                let _ = join.join();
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
                    Held::Open {
                        database: open.database.clone(),
                        sessions: open.runtime.sessions(),
                        leadership,
                        committed,
                        reported_clear_op: open.reported_clear_op,
                    }
                }
                LocalGroup::Failed(f) => Held::Failed {
                    database: f.database.clone(),
                    reason: f.reason.clone(),
                    recovery_tried: f.recovery_tried,
                    reported_clear_op: f.reported_clear_op,
                },
                LocalGroup::Stale { reported_clear_op } => Held::Stale {
                    reported_clear_op: *reported_clear_op,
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
            let (have, wake_at) = self.snapshot_have(&want);
            next_wake = wake_at;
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
                    let _ = join.join();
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
            self.databases.unregister_open(group);
            drop(entry.runtime);
            if let Some(join) = entry.join {
                let _ = join.join();
            }
            self.local.insert(
                group,
                LocalGroup::Stale {
                    reported_clear_op: None,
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
                            Some(LocalGroup::Stale { reported_clear_op }) => {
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
}
