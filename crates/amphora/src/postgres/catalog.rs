//! Pure sans-IO PostgreSQL database catalog (`R48 §4.1–4.2`, `CLAUDE.md §9`).
//!
//! `PgCatalog` captures the control group's committed database metadata as one immutable value per
//! change. Each [`DatabaseRow`] pairs its PostgreSQL catalog OID with its home Raft [`GroupId`]
//! (never conflated with the OID so a database can span multiple groups in Option B), its preferred
//! leader [`NodeId`], its lifecycle [`DatabaseState`], and an Option-B-ready [`RangeMap`] (empty
//! in Option A, meaning every table resides at `home`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::tree::{
    FuncCall, Node, NodeId as ParseNodeId, SelectStmt, Tree, TreeFault, Val,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::meta::RangeEpoch;
use crate::placement::copyset::{DomainKind, FailureDomain};
use crate::placement::shard_manager::{
    Capacity, GroupState, NodeState, Policy as PlacementPolicy, RebalanceAction, Usage,
    rebalance as shard_rebalance,
};
use crate::postgres::wire::{PgError, SqlState};
use crate::reshard::directory::{Change, Directory, Kind, Phase, Proposal};
use crate::reshard::{GroupId, NodeId, OpId, Span};
use crate::schema_f1::{
    BackfillCursor, ElementSchema, JobGoal, LeaseGrant, RevertReason, SchemaDialect,
    SchemaElementKind, SchemaElementState, SchemaJob, SchemaJobPhase, SchemaLease, TableSchema,
    next_phase, read_plan,
};

/// Built-in default database name created in every PostgreSQL cluster.
pub const POSTGRES_DB_NAME: &str = "postgres";

/// `PostgresDbOid` (`REL_19_0 src/include/catalog/pg_database.h:116`).
pub const POSTGRES_DB_OID: u32 = 5;

/// `DatabaseRelationId` (`REL_19_0 src/include/catalog/pg_database.h:31`).
pub const PG_DATABASE_OID: u32 = 1262;

/// Raft group ID of the `postgres` control group (`R48 §4.2`).
pub const CONTROL_GROUP_ID: GroupId = GroupId(1);

/// `BOOTSTRAP_SUPERUSERID` (`REL_19_0 src/include/catalog/pg_authid_d.h`).
pub const BOOTSTRAP_SUPERUSER_OID: u32 = 10;

/// `DEFAULTTABLESPACE_OID` (`REL_19_0 src/include/catalog/pg_tablespace_d.h`).
pub const PG_DEFAULT_TABLESPACE_OID: u32 = 1663;

/// `PG_UTF8` encoding code (`REL_19_0 src/include/mb/pg_wchar.h`).
pub const PG_UTF8_ENCODING: i32 = 6;

/// `DATCONNLIMIT_UNLIMITED` (`REL_19_0 src/include/catalog/pg_database.h:121`).
pub const DATCONNLIMIT_UNLIMITED: i32 = -1;

/// `DATCONNLIMIT_INVALID_DB` (`REL_19_0 src/include/catalog/pg_database.h:128`).
pub const DATCONNLIMIT_INVALID_DB: i32 = -2;

/// `FirstNormalTransactionId` (`REL_19_0 src/include/access/transam.h`).
pub const FIRST_NORMAL_XID: u32 = 3;

/// `FirstMultiXactId` (`REL_19_0 src/include/access/transam.h`).
pub const FIRST_MULTI_XACT_ID: u32 = 1;

/// `_aclitem` (`aclitem[]`) type OID (`REL_19_0 src/include/catalog/pg_type.dat`).
pub const ACLITEM_ARRAY_OID: u32 = 1034;

/// `SQLSTATE 57P03` (`cannot_connect_now`, `REL_19_0 src/backend/utils/errcodes.txt`).
pub const CANNOT_CONNECT_NOW: SqlState = SqlState::new("57P03");

/// `SQLSTATE 57P01` (`admin_shutdown`, `REL_19_0 src/backend/utils/errcodes.txt`).
pub const ADMIN_SHUTDOWN: SqlState = SqlState::new("57P01");

/// `SQLSTATE 25001` (`active_sql_transaction`, `REL_19_0 src/backend/utils/errcodes.txt`).
pub const ACTIVE_SQL_TRANSACTION: SqlState = SqlState::new("25001");

/// `SQLSTATE 42P04` (`duplicate_database`, `REL_19_0 src/backend/utils/errcodes.txt`).
pub const DUPLICATE_DATABASE: SqlState = SqlState::new("42P04");

/// `SQLSTATE 55006` (`object_in_use`, `REL_19_0 src/backend/utils/errcodes.txt`).
pub const OBJECT_IN_USE: SqlState = SqlState::new("55006");

/// `SQLSTATE 53400` (`configuration_limit_exceeded`, `REL_19_0 src/backend/utils/errcodes.txt`).
pub const CONFIGURATION_LIMIT_EXCEEDED: SqlState = SqlState::new("53400");

/// First allocatable non-control Raft group ID (`CONTROL_GROUP_ID` is `1`, never reused; `R48 §4.1`).
pub const FIRST_USER_GROUP_ID: u64 = 2;

/// Column definition of `pg_catalog.pg_database` (`FormData_pg_database`,
/// `REL_19_0 src/include/catalog/pg_database.h:31-90`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgDatabaseColumn {
    pub name: &'static str,
    pub type_oid: u32,
    pub not_null: bool,
}

/// Exact PostgreSQL 19 `pg_catalog.pg_database` columns in `attnum` order (`1..=18`).
pub const PG_DATABASE_COLUMNS: [PgDatabaseColumn; 18] = [
    PgDatabaseColumn {
        name: "oid",
        type_oid: type_oid::OID,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datname",
        type_oid: type_oid::NAME,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datdba",
        type_oid: type_oid::OID,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "encoding",
        type_oid: type_oid::INT4,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datlocprovider",
        type_oid: type_oid::CHAR,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datistemplate",
        type_oid: type_oid::BOOL,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datallowconn",
        type_oid: type_oid::BOOL,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "dathasloginevt",
        type_oid: type_oid::BOOL,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datconnlimit",
        type_oid: type_oid::INT4,
        not_null: true,
    },
    // PostgreSQL 19 declares `datfrozenxid` and `datminmxid` as `xid` (OID 28); Amphora emits
    // both as unsigned 32-bit `oid` (OID 26) until `pg-analysis` lowers native `xid` I/O.
    PgDatabaseColumn {
        name: "datfrozenxid",
        type_oid: type_oid::OID,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datminmxid",
        type_oid: type_oid::OID,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "dattablespace",
        type_oid: type_oid::OID,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datcollate",
        type_oid: type_oid::TEXT,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datctype",
        type_oid: type_oid::TEXT,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datlocale",
        type_oid: type_oid::TEXT,
        not_null: false,
    },
    PgDatabaseColumn {
        name: "daticurules",
        type_oid: type_oid::TEXT,
        not_null: false,
    },
    PgDatabaseColumn {
        name: "datcollversion",
        type_oid: type_oid::TEXT,
        not_null: false,
    },
    PgDatabaseColumn {
        name: "datacl",
        type_oid: ACLITEM_ARRAY_OID,
        not_null: false,
    },
];

/// Primary key column type for order-preserving 64-bit range placement (`R48 §5.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyType {
    Int2,
    Int4,
    Int8,
    Oid,
    Date,
    Timestamp,
    Timestamptz,
}

/// One primary-key column descriptor inside [`KeyMap::Hashed`] in exact PK key order
/// (`AC-T1.14.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HashedColumn {
    /// 1-based PostgreSQL `attnum`.
    pub attnum: u16,
    /// PostgreSQL `pg_type.oid` governing btree-equality normalization.
    pub type_oid: u32,
}

/// How a split table maps row keys to 64-bit directory positions (`R48 §5.2`, `AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyMap {
    /// First key column in its native order where it fits 8 bytes.
    Ordered { column: u16, ty: KeyType },
    /// Hash of the key's columns in exact PK key order, each normalized under PostgreSQL btree
    /// equality (`a =_pg b => pos(a) == pos(b)`).
    Hashed { columns: Vec<HashedColumn> },
    /// No primary key: rows stay in the group that inserted them.
    Local,
}

/// Serializable range epoch matching [`crate::meta::RangeEpoch`] (`R48 §5.2`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TableRangeEpoch {
    pub version: u64,
    pub conf_version: u64,
}

impl From<RangeEpoch> for TableRangeEpoch {
    fn from(epoch: RangeEpoch) -> Self {
        Self {
            version: epoch.version,
            conf_version: epoch.conf_version,
        }
    }
}

impl From<TableRangeEpoch> for RangeEpoch {
    fn from(epoch: TableRangeEpoch) -> Self {
        Self {
            version: epoch.version,
            conf_version: epoch.conf_version,
        }
    }
}

/// Range placement of one split PostgreSQL table (`R48 §5.2`, `AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRanges {
    pub key: KeyMap,
    pub directory: Directory,
    /// Authoritative per-range leader placement synced with `directory`.
    #[serde(default)]
    pub leads: BTreeMap<GroupId, NodeId>,
    /// Single authoritative monotonic staleness counter synced on every directory flip / placement
    /// transition.
    pub epoch: TableRangeEpoch,
}

impl TableRanges {
    /// Constructs a validated [`TableRanges`] with `leads` initialized from `directory` and
    /// `epoch` initialized monotonically from `directory.generation()`.
    pub fn new(key: KeyMap, directory: Directory) -> Result<Self, CatalogError> {
        validate_key_map(&key)?;
        directory
            .check()
            .map_err(|err| CatalogError::InvalidRange {
                reason: format!("invalid range directory: {err}"),
            })?;
        let leads: BTreeMap<GroupId, NodeId> = directory.groups().collect();
        let epoch = TableRangeEpoch {
            version: directory.generation(),
            conf_version: 0,
        };
        Ok(Self {
            key,
            directory,
            leads,
            epoch,
        })
    }

    /// Applies one directory [`Change`], keeping `leads` and authoritative `epoch` synced on
    /// every flip and group lifecycle transition (`AC-T1.14.2`).
    pub fn apply_change(&mut self, change: &Change) -> Result<(), CatalogError> {
        let mut next_dir = self.directory.clone();
        next_dir
            .apply(change)
            .map_err(|err| CatalogError::InvalidRange {
                reason: format!("applying range change: {err}"),
            })?;
        next_dir.check().map_err(|err| CatalogError::InvalidRange {
            reason: format!("post-change directory invariant violated: {err}"),
        })?;
        let mut next_leads = self.leads.clone();
        let mut next_epoch = self.epoch;
        match change {
            Change::Begin { op, place } => {
                if op.kind.makes()
                    && let Some(node) = *place
                {
                    next_leads.insert(op.to, node);
                }
            }
            Change::Flip(_) => {
                next_epoch.version =
                    next_epoch
                        .version
                        .checked_add(1)
                        .ok_or(CatalogError::Overflow {
                            what: "table_range_epoch.version",
                        })?;
            }
            Change::End(_) => {
                let active: BTreeSet<GroupId> = next_dir.groups().map(|(g, _)| g).collect();
                next_leads.retain(|g, _| active.contains(g));
            }
            Change::Cutover(_) | Change::Abort(_) => {}
        }
        for (group, node) in next_dir.groups() {
            next_leads.entry(group).or_insert(node);
        }
        self.directory = next_dir;
        self.leads = next_leads;
        self.epoch = next_epoch;
        Ok(())
    }

    /// Updates the leader placement for `group` and bumps `epoch.conf_version` monotonically.
    pub fn set_lead(&mut self, group: GroupId, lead: NodeId) -> Result<(), CatalogError> {
        if self.directory.node_of(group).is_none() {
            return Err(CatalogError::InvalidRange {
                reason: format!("group {} is not placed in table directory", group.0),
            });
        }
        if self.leads.get(&group) == Some(&lead) {
            return Ok(());
        }
        let next_conf = self
            .epoch
            .conf_version
            .checked_add(1)
            .ok_or(CatalogError::Overflow {
                what: "table_range_epoch.conf_version",
            })?;
        self.leads.insert(group, lead);
        self.epoch.conf_version = next_conf;
        Ok(())
    }

    /// Authoritative leader for `group`, falling back to `directory.node_of(group)`.
    #[must_use]
    pub fn leader_of(&self, group: GroupId) -> Option<NodeId> {
        self.leads
            .get(&group)
            .copied()
            .or_else(|| self.directory.node_of(group))
    }

    /// Every physical group referenced by this table (active spans, placed groups, in-flight
    /// split/move targets, and `leads`).
    #[must_use]
    pub fn all_groups(&self) -> BTreeSet<GroupId> {
        let mut groups = BTreeSet::new();
        for (_, group) in self.directory.spans() {
            groups.insert(*group);
        }
        for (group, _) in self.directory.groups() {
            groups.insert(group);
        }
        groups.extend(self.leads.keys().copied());
        groups
    }

    /// Every physical group currently owning at least one span in `self.directory`.
    #[must_use]
    pub fn active_span_groups(&self) -> BTreeSet<GroupId> {
        self.directory.spans().iter().map(|(_, g)| *g).collect()
    }
}

fn validate_key_map(key: &KeyMap) -> Result<(), CatalogError> {
    match key {
        KeyMap::Ordered { column, .. } => {
            if *column == 0 {
                return Err(CatalogError::InvalidRange {
                    reason: "ordered KeyMap column attnum must be >= 1".to_owned(),
                });
            }
            Ok(())
        }
        KeyMap::Hashed { columns } => {
            if columns.is_empty() {
                return Err(CatalogError::InvalidRange {
                    reason: "hashed KeyMap must list at least one column".to_owned(),
                });
            }
            let mut seen = BTreeSet::new();
            for col in columns {
                if col.attnum == 0 {
                    return Err(CatalogError::InvalidRange {
                        reason: "hashed KeyMap column attnum must be >= 1".to_owned(),
                    });
                }
                if !seen.insert(col.attnum) {
                    return Err(CatalogError::InvalidRange {
                        reason: format!("duplicate attnum {} in hashed KeyMap", col.attnum),
                    });
                }
            }
            Ok(())
        }
        KeyMap::Local => Ok(()),
    }
}

fn validate_table_ranges_entry(
    home: GroupId,
    table_oid: u32,
    ranges: &TableRanges,
) -> Result<(), CatalogError> {
    validate_key_map(&ranges.key)?;
    ranges
        .directory
        .check()
        .map_err(|err| CatalogError::InvalidRange {
            reason: format!("table {table_oid} directory check failed: {err}"),
        })?;
    for &group in ranges.leads.keys() {
        if ranges.directory.node_of(group).is_none() {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "table {table_oid} lead entry references unplaced group {}",
                    group.0
                ),
            });
        }
    }
    for group in ranges.all_groups() {
        if group != home && group == CONTROL_GROUP_ID {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "table {table_oid} range group {} collides with CONTROL_GROUP_ID",
                    group.0
                ),
            });
        }
    }
    Ok(())
}

/// Durable descriptor of a non-PK global `UNIQUE` secondary index (`AC-T1.14.5`, `W49-5b`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalUniqueIndexSpec {
    pub table_name: String,
    pub index_name: String,
    /// Ordered indexed columns `(column_name, pg_type_oid)` in exact index key order.
    pub columns: Vec<(String, u32)>,
    pub nulls_not_distinct: bool,
}

/// Online DDL specification persisted inside [`SchemaF1State`] (`AC-T1.14.5`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OnlineDdlSpec {
    AddColumn {
        table_name: String,
        column_name: String,
        column_type_sql: String,
        default_sql: Option<String>,
        not_null: bool,
    },
    DropColumn {
        table_name: String,
        column_name: String,
    },
    CreateIndex {
        table_name: String,
        index_name: String,
        columns_sql: Vec<String>,
        unique: bool,
        #[serde(default)]
        nulls_not_distinct: bool,
    },
    DropIndex {
        table_name: String,
        index_name: String,
    },
}

impl OnlineDdlSpec {
    /// Element kind represented by this online DDL specification.
    #[must_use]
    pub const fn element_kind(&self) -> SchemaElementKind {
        match self {
            Self::AddColumn { .. } | Self::DropColumn { .. } => SchemaElementKind::Column,
            Self::CreateIndex { unique: true, .. } => SchemaElementKind::UniqueIndex,
            Self::CreateIndex { unique: false, .. } | Self::DropIndex { .. } => {
                SchemaElementKind::Index
            }
        }
    }

    /// Logical element name (`column_name` or `index_name`).
    #[must_use]
    pub fn element_name(&self) -> &str {
        match self {
            Self::AddColumn { column_name, .. } | Self::DropColumn { column_name, .. } => {
                column_name
            }
            Self::CreateIndex { index_name, .. } | Self::DropIndex { index_name, .. } => index_name,
        }
    }

    /// Target table name.
    #[must_use]
    pub fn table_name(&self) -> &str {
        match self {
            Self::AddColumn { table_name, .. }
            | Self::DropColumn { table_name, .. }
            | Self::CreateIndex { table_name, .. }
            | Self::DropIndex { table_name, .. } => table_name,
        }
    }
}

/// Durable per-range backfill cursor persisted for an active F1 schema job (`AC-T1.14.5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeBackfillProgress {
    pub cursor: BackfillCursor,
    pub rows_backfilled: u64,
}

/// Active multi-range F1 online DDL job persisted in [`PgCatalog`] (`safe-to-rerun`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveSchemaJob {
    pub job: SchemaJob,
    pub spec: OnlineDdlSpec,
    pub target_groups: Vec<GroupId>,
    #[serde(default)]
    pub range_cursors: BTreeMap<GroupId, RangeBackfillProgress>,
}

/// Durable per-database F1 schema state (`Absent`/`DeleteOnly`/`WriteOnly`/`Public`, active jobs,
/// per-range backfill cursors, and lease horizons). Empty with zero heap allocations on unsplit /
/// no-F1-DDL databases (`AC-T1.14.5`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaF1State {
    #[serde(default)]
    pub tables: BTreeMap<u64, TableSchema>,
    #[serde(default)]
    pub element_specs: BTreeMap<(u64, u64), OnlineDdlSpec>,
    #[serde(default)]
    pub active_jobs: BTreeMap<(u64, u64), ActiveSchemaJob>,
    #[serde(default)]
    pub next_element_id: u64,
    #[serde(default)]
    pub next_job_id: u64,
    #[serde(default)]
    pub lease_horizon_hlc: u64,
    #[serde(default)]
    pub prior_lease_horizon_hlc: u64,
    #[serde(default)]
    pub cluster_epoch: u64,
    /// Durable metadata for non-PK global `UNIQUE` secondary indexes (keyed by
    /// `"{table_name}:{index_name}"`, empty with `0` heap allocations on unsplit/non-unique DBs).
    #[serde(default)]
    pub unique_indexes: BTreeMap<String, GlobalUniqueIndexSpec>,
}

impl SchemaF1State {
    /// Returns `true` when no F1 schema tables, elements, jobs, or global unique indexes exist.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
            && self.active_jobs.is_empty()
            && self.element_specs.is_empty()
            && self.unique_indexes.is_empty()
    }

    /// Returns `true` when `column_name` on `table_oid` is readable under PostgreSQL F1 read
    /// visibility rules (columns not tracked by an in-flight/hidden F1 element are readable).
    #[must_use]
    pub fn is_column_readable(&self, table_oid: u32, column_name: &str) -> bool {
        if self.tables.is_empty() {
            return true;
        }
        let table_id = u64::from(table_oid);
        let Some(table) = self.tables.get(&table_id) else {
            return true;
        };
        for elem in &table.elements {
            if elem.kind != SchemaElementKind::Column {
                continue;
            }
            if let Some(spec) = self.element_specs.get(&(table_id, elem.element_id))
                && spec.element_name().eq_ignore_ascii_case(column_name)
            {
                return read_plan(SchemaDialect::Postgres, elem.kind, elem.state).readable;
            }
        }
        true
    }

    /// Returns `true` when `index_name` on `table_oid` is valid/readable under F1 rules.
    #[must_use]
    pub fn is_index_readable(&self, table_oid: u32, index_name: &str) -> bool {
        if self.tables.is_empty() {
            return true;
        }
        let table_id = u64::from(table_oid);
        let Some(table) = self.tables.get(&table_id) else {
            return true;
        };
        for elem in &table.elements {
            if !matches!(
                elem.kind,
                SchemaElementKind::Index | SchemaElementKind::UniqueIndex
            ) {
                continue;
            }
            if let Some(spec) = self.element_specs.get(&(table_id, elem.element_id))
                && spec.element_name().eq_ignore_ascii_case(index_name)
            {
                return read_plan(SchemaDialect::Postgres, elem.kind, elem.state).readable;
            }
        }
        true
    }

    /// Looks up a tracked element's ID by `(table_id, kind, name)`.
    #[must_use]
    pub fn find_element_id(
        &self,
        table_id: u64,
        kind: SchemaElementKind,
        name: &str,
    ) -> Option<u64> {
        let table = self.tables.get(&table_id)?;
        for elem in &table.elements {
            let kind_matches = elem.kind == kind
                || (matches!(
                    kind,
                    SchemaElementKind::Index | SchemaElementKind::UniqueIndex
                ) && matches!(
                    elem.kind,
                    SchemaElementKind::Index | SchemaElementKind::UniqueIndex
                ));
            if kind_matches
                && let Some(spec) = self.element_specs.get(&(table_id, elem.element_id))
                && spec.element_name().eq_ignore_ascii_case(name)
            {
                return Some(elem.element_id);
            }
        }
        None
    }

    /// Validates all internal F1 state invariants at decode/mutation boundaries
    /// (`check-your-boundaries`).
    pub fn validate(&self, db_schema_version: u64) -> Result<(), CatalogError> {
        for (&table_id, table) in &self.tables {
            if table.table_id != table_id {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "schema_f1 table key {table_id} disagrees with TableSchema.table_id {}",
                        table.table_id
                    ),
                });
            }
            if table.version > db_schema_version && db_schema_version > 0 {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "table {table_id} schema version {} exceeds database schema_version {db_schema_version}",
                        table.version
                    ),
                });
            }
            let mut seen = BTreeSet::new();
            for elem in &table.elements {
                if !seen.insert(elem.element_id) {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "duplicate schema_f1 element_id {} on table {table_id}",
                            elem.element_id
                        ),
                    });
                }
            }
        }
        for (&(table_id, element_id), active) in &self.active_jobs {
            if active.job.table_id != table_id || active.job.element_id != element_id {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "active schema job key ({table_id}, {element_id}) disagrees with job ({}, {})",
                        active.job.table_id, active.job.element_id
                    ),
                });
            }
            if active.job.job_id == 0 || active.job.job_id > self.next_job_id {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "active schema job {} exceeds next_job_id {}",
                        active.job.job_id, self.next_job_id
                    ),
                });
            }
            let Some(table) = self.tables.get(&table_id) else {
                return Err(CatalogError::InvalidRange {
                    reason: format!("active schema job references unknown table {table_id}"),
                });
            };
            if table.element(element_id).is_none() {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "active schema job references unknown element {element_id} on table {table_id}"
                    ),
                });
            }
            for group in active.range_cursors.keys() {
                if !active.target_groups.contains(group) {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "backfill cursor group {} is not in job target_groups",
                            group.0
                        ),
                    });
                }
            }
        }
        Ok(())
    }
}

/// Parameters for [`PgCatalog::advance_schema_job`].
pub struct AdvanceSchemaJobArgs {
    pub database: String,
    pub table_id: u64,
    pub element_id: Option<u64>,
    pub kind: SchemaElementKind,
    pub goal: JobGoal,
    pub spec: OnlineDdlSpec,
    pub target_groups: Vec<GroupId>,
}

/// Parameters for [`PgCatalog::commit_schema_step`].
pub struct CommitSchemaStepArgs {
    pub database: String,
    pub table_id: u64,
    pub expected_version: u64,
    pub element_id: u64,
    pub job_id: u64,
    pub from: SchemaElementState,
    pub to: SchemaElementState,
}

/// Parameters for [`PgCatalog::record_backfill_cursor`].
pub struct RecordBackfillCursorArgs {
    pub database: String,
    pub table_id: u64,
    pub element_id: u64,
    pub job_id: u64,
    pub expected_version: u64,
    pub expected_cursor: Option<BackfillCursor>,
    pub next_cursor: BackfillCursor,
    pub range_progress: Option<(GroupId, RangeBackfillProgress)>,
}

/// Parameters for [`PgCatalog::abort_schema_job`].
pub struct AbortSchemaJobArgs {
    pub database: String,
    pub table_id: u64,
    pub element_id: u64,
    pub job_id: u64,
    pub reason: RevertReason,
}

/// Parameters for [`PgCatalog::finish_schema_job`].
pub struct FinishSchemaJobArgs {
    pub database: String,
    pub table_id: u64,
    pub element_id: u64,
    pub job_id: u64,
    pub expected_version: u64,
    pub state: SchemaElementState,
}

/// Parameters for [`PgCatalog::grant_schema_lease`].
pub struct GrantSchemaLeaseArgs {
    pub database: String,
    pub table_id: u64,
    pub now_latest_hlc: u64,
    pub term_ns: u64,
}

/// Explicit durable phase of an active online SQL range reshard job (`AC-T1.14.6`,
/// `no-implicit-states`, `safe-to-rerun`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReshardJobPhase {
    /// Target group is opening/electing, DDL + unique-key table are being cloned, and
    /// `Holding::receive` (`SetIncomingSpan`) is being installed on `to`.
    Preparing,
    /// Bounded-chunk snapshot row copy from `from` to `to` at `copy_seq` (`copy_last_rowid`).
    Copying,
    /// Incremental catch-up rounds advancing `last_synced_seq` toward `from`'s head.
    CatchingUp,
    /// `from` fenced on `span` at `fence_seq`; draining active intents, final tail sync, and
    /// migrating affected global unique-key entries before atomic `Flip`.
    Fenced,
    /// Atomic `Change::Flip` committed in Group 1; sweeping migrated rows off `from` and ending.
    Flipped,
    /// Pre-flip abort: unfencing `from`, clearing `to`'s incoming span & copied rows, and ending.
    Aborting,
}

/// Durable multi-phase SQL reshard job state persisted inside Group 1's [`PgCatalog`] so every
/// phase transition is crash-recoverable and idempotent across leader failover and full cluster
/// restarts (`AC-T1.14.6`, `safe-to-rerun`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlReshardJob {
    pub op_id: OpId,
    pub kind: Kind,
    pub table_oid: u32,
    pub table_name: String,
    pub span: Span,
    pub from: GroupId,
    pub to: GroupId,
    pub to_lead: NodeId,
    pub phase: ReshardJobPhase,
    /// Source Raft `applied_index` at initial copy start.
    pub copy_seq: Option<u64>,
    /// Last copied `_rowid_` cursor on `from` for crash-resumable chunked copy.
    pub copy_last_rowid: Option<i64>,
    /// Highest source Raft `applied_index` synced into `to`.
    pub last_synced_seq: u64,
    /// Source Raft `applied_index` of the durable `SetSubSpanFence` barrier.
    pub fence_seq: Option<u64>,
    /// Database F1 schema version installed on `to` during `Preparing`.
    pub target_schema_version: u64,
    /// Whether global `UNIQUE` index entries affected by this op have been migrated.
    pub unique_keys_migrated: bool,
    /// Last swept `_rowid_` cursor on `from` (or `to` on `Aborting`).
    pub sweep_last_rowid: Option<i64>,
    /// Table epoch prior to `Flip` (used on clean `Abort` restoration).
    pub pre_flip_epoch: TableRangeEpoch,
    /// Authoritative post-`Flip` table epoch (`pre_flip_epoch.version + 1`).
    pub post_flip_epoch: TableRangeEpoch,
    /// `true` if `to` already existed in this database before this op began (e.g., `Merge` or
    /// `Move` onto a shared group), so `Aborting` never removes `to` from other tables.
    pub target_was_existing: bool,
    /// Optional diagnostic reason recorded when entering `Aborting`.
    pub abort_reason: Option<String>,
}

/// Parameters for [`PgCatalog::begin_sql_reshard`].
#[derive(Debug, Clone)]
pub struct BeginSqlReshardArgs {
    pub database: String,
    pub table_oid: u32,
    pub table_name: String,
    pub key_map: KeyMap,
    pub proposal: Proposal,
    /// Optional existing or pre-chosen target group (`None` allocates a fresh group for
    /// `Split`/`Move`; `None` for `Merge`).
    pub explicit_target_group: Option<GroupId>,
    /// Preferred leader node for `to` (`Split`/`Move`); ignored for `Merge`.
    pub target_lead: Option<NodeId>,
    /// Physical WAL admission cap (`SharedPgLog::max_groups`).
    pub max_groups: Option<usize>,
}

/// Progress fields updated durably by [`PgCatalog::update_sql_reshard_progress`].
#[derive(Debug, Clone, Default)]
pub struct SqlReshardProgressUpdate {
    pub phase: Option<ReshardJobPhase>,
    pub copy_seq: Option<u64>,
    pub copy_last_rowid: Option<Option<i64>>,
    pub last_synced_seq: Option<u64>,
    pub target_schema_version: Option<u64>,
    pub unique_keys_migrated: Option<bool>,
    pub sweep_last_rowid: Option<Option<i64>>,
}

/// Canonical identifier of one escrowed integer column cell (`AC-T1.14.7`, `data-structures-first`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EscrowKey {
    pub table_oid: u32,
    /// Canonical primary-key value string (single integer PK: base-10 string; non-integer PK:
    /// canonical normalized representation).
    pub pk_key: String,
    /// Lowercased canonical column name.
    pub col_name: String,
}

/// Exact PostgreSQL 19 integer storage domain for an escrowed column (`AC-T1.14.7`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EscrowIntType {
    Int2,
    Int4,
    Int8,
}

impl EscrowIntType {
    /// Exact inclusive `[type_min, type_max]` bounds in `i128` per PostgreSQL 19 specification.
    #[must_use]
    pub const fn type_bounds(self) -> (i128, i128) {
        match self {
            Self::Int2 => (i16::MIN as i128, i16::MAX as i128),
            Self::Int4 => (i32::MIN as i128, i32::MAX as i128),
            Self::Int8 => (i64::MIN as i128, i64::MAX as i128),
        }
    }

    /// Exact PostgreSQL 19 SQLSTATE `22003` overflow diagnostic message for this integer type.
    #[must_use]
    pub const fn overflow_message(self) -> &'static str {
        match self {
            Self::Int2 => "smallint out of range",
            Self::Int4 => "integer out of range",
            Self::Int8 => "bigint out of range",
        }
    }

    /// Maps a PostgreSQL `pg_type.oid` to an escrowed integer domain (`INT2`/`INT4`/`INT8`).
    #[must_use]
    pub const fn from_type_oid(oid: u32) -> Option<Self> {
        match oid {
            type_oid::INT2 => Some(Self::Int2),
            type_oid::INT4 => Some(Self::Int4),
            type_oid::INT8 => Some(Self::Int8),
            _ => None,
        }
    }
}

/// Explicit lifecycle state of a standing Doppel local escrow grant (`AC-T1.14.7`,
/// `no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EscrowGrantState {
    /// Epoch reserved exclusively in Group 1 while parts are installed on participants; not yet
    /// readable/writable as an active grant (`safe-to-rerun`, `no-shared-writes`).
    Preparing,
    /// Standing rights active: each group in `holders ∪ {owner_group}` holds a durable row in
    /// `__amphora_pg_escrow_parts` fenced at `epoch`.
    Active,
    /// Revocation in progress: participants are fenced at `epoch + 1` while committed deltas are
    /// read and folded idempotently onto `owner_group` keyed by `epoch`.
    Revoking,
}

/// Durable control-catalog record of one Doppel local escrow grant (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscrowGrant {
    pub key: EscrowKey,
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub int_type: EscrowIntType,
    pub epoch: u64,
    pub owner_group: GroupId,
    /// Non-owner groups holding standing local escrow add parts (disjoint from `owner_group`).
    pub holders: BTreeSet<GroupId>,
    pub type_min: i128,
    pub type_max: i128,
    pub eff_min: i128,
    pub eff_max: i128,
    pub base_value: i128,
    pub state: EscrowGrantState,
}

impl EscrowGrant {
    /// Returns every participant group (`holders ∪ {owner_group}`) holding a local part row.
    #[must_use]
    pub fn all_participants(&self) -> BTreeSet<GroupId> {
        let mut all = self.holders.clone();
        all.insert(self.owner_group);
        all
    }

    /// Whether `group` holds a local escrow part under this grant (`holders ∪ {owner_group}`).
    #[must_use]
    pub fn includes_group(&self, group: GroupId) -> bool {
        group == self.owner_group || self.holders.contains(&group)
    }
}

/// Parameters for [`PgCatalog::activate_escrow_grant`].
#[derive(Debug, Clone)]
pub struct ActivateEscrowGrantArgs {
    pub database: String,
    pub key: EscrowKey,
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub int_type: EscrowIntType,
    pub epoch: u64,
    pub owner_group: GroupId,
    pub holders: BTreeSet<GroupId>,
    pub eff_min: i128,
    pub eff_max: i128,
    pub base_value: i128,
}

/// Where a database's rows live (`R48 §4.1`, `§5.2`, `AC-T1.14.2`, `AC-T1.14.5`, `AC-T1.14.6`).
///
/// Empty in Option A, meaning every table resides at the database's `home` group with
/// `schema_version == 0` and empty `schema_f1` / `active_reshard_jobs` / `shared_groups` /
/// `escrow_grants` (exact `0` heap allocations).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeMap {
    pub tables: BTreeMap<u32, TableRanges>,
    /// Monotonic F1 online schema version (`0` on unsplit / no-F1-DDL databases).
    #[serde(default)]
    pub schema_version: u64,
    /// Durable F1 schema descriptors, active jobs, backfill cursors, and lease horizons.
    #[serde(default)]
    pub schema_f1: SchemaF1State,
    /// Active multi-phase online SQL reshard jobs keyed by `table_oid` (`AC-T1.14.6`).
    #[serde(default)]
    pub active_reshard_jobs: BTreeMap<u32, SqlReshardJob>,
    /// Non-home physical groups explicitly authorized to be shared by multiple tables within
    /// this same database (never `CONTROL_GROUP_ID`, never cross-DB; `AC-T1.14.6`).
    #[serde(default)]
    pub shared_groups: BTreeSet<GroupId>,
    /// Active and revoking Doppel local escrow grants (`AC-T1.14.7`, empty = `0` heap allocs).
    #[serde(default)]
    pub escrow_grants: BTreeMap<EscrowKey, EscrowGrant>,
    /// Strictly monotonic per-database escrow epoch allocator (`>= 1` once any grant activates).
    #[serde(default)]
    pub escrow_next_epoch: u64,
    /// Non-home `local_holders` currently draining `KeyMap::Local` rows to `home`; routers stop
    /// sending new local writes here before the final fenced drain (`AC-T1.14.6`).
    #[serde(default)]
    pub draining_local_holders: BTreeSet<GroupId>,
}

impl RangeMap {
    /// Returns `true` when no table is split out of the database's home group, no reshard job
    /// is in flight, and no local escrow grants are active.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
            && self.active_reshard_jobs.is_empty()
            && self.escrow_grants.is_empty()
            && self.draining_local_holders.is_empty()
    }

    /// Every physical group referenced by any table or escrow grant in this map.
    #[must_use]
    pub fn all_groups(&self) -> BTreeSet<GroupId> {
        let mut groups = BTreeSet::new();
        for table in self.tables.values() {
            groups.extend(table.all_groups());
        }
        for grant in self.escrow_grants.values() {
            groups.insert(grant.owner_group);
            groups.extend(grant.holders.iter().copied());
        }
        groups
    }

    /// Every physical group currently owning a live span across any table in this map.
    #[must_use]
    pub fn active_span_groups(&self) -> BTreeSet<GroupId> {
        let mut groups = BTreeSet::new();
        for table in self.tables.values() {
            groups.extend(table.active_span_groups());
        }
        groups
    }

    /// Validates and installs `ranges` for `table_oid` in a database rooted at `home`
    /// (`check-your-boundaries`, `AC-T1.14.2`, `AC-T1.14.6`).
    ///
    /// Collisions on non-home groups are refused UNLESS the group is explicitly listed in
    /// `self.shared_groups`.
    pub fn set_table(
        &mut self,
        home: GroupId,
        table_oid: u32,
        ranges: TableRanges,
    ) -> Result<(), CatalogError> {
        validate_table_ranges_entry(home, table_oid, &ranges)?;
        let new_groups = ranges.all_groups();
        for (&other_oid, other) in &self.tables {
            if other_oid == table_oid {
                continue;
            }
            for group in other.all_groups() {
                if group != home
                    && new_groups.contains(&group)
                    && !self.shared_groups.contains(&group)
                {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "table {table_oid} non-home group {} collides with table {other_oid}",
                            group.0
                        ),
                    });
                }
            }
        }
        self.tables.insert(table_oid, ranges);
        Ok(())
    }

    /// Removes `table_oid` from the range map (returning it if present).
    pub fn remove_table(&mut self, table_oid: u32) -> Option<TableRanges> {
        self.tables.remove(&table_oid)
    }

    /// Prunes any group in `shared_groups` that is no longer referenced by `>= 2` tables.
    pub fn prune_shared_groups(&mut self) {
        if self.shared_groups.is_empty() {
            return;
        }
        let mut ref_counts: BTreeMap<GroupId, usize> = BTreeMap::new();
        for tbl in self.tables.values() {
            for g in tbl.all_groups() {
                let c = ref_counts.entry(g).or_insert(0);
                *c = c.saturating_add(1);
            }
        }
        self.shared_groups
            .retain(|g| ref_counts.get(g).copied().unwrap_or(0) >= 2);
    }
}

/// Explicit lifecycle state of a database in [`PgCatalog`] (`R48 §4.2–4.3`, `no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatabaseState {
    Creating { op: u64 },
    Ready,
    Dropping { op: u64, force: bool },
}

/// One database entry committed in the control group's [`PgCatalog`] (`R48 §4.2`, `AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseRow {
    pub oid: u32,
    pub name: String,
    pub owner: String,
    pub state: DatabaseState,
    pub home: GroupId,
    pub lead: NodeId,
    pub ranges: RangeMap,
    /// Non-home physical groups that hold committed `KeyMap::Local` rows for this database
    /// (retained even if keyed ranges later move/merge away until drained).
    #[serde(default)]
    pub local_holders: BTreeSet<GroupId>,
}

impl DatabaseRow {
    /// Returns the built-in `postgres` control database row (`OID 5`, `GroupId(1)`, `Ready`).
    #[must_use]
    pub fn control(lead: NodeId) -> Self {
        Self {
            oid: POSTGRES_DB_OID,
            name: POSTGRES_DB_NAME.to_owned(),
            owner: POSTGRES_DB_NAME.to_owned(),
            state: DatabaseState::Ready,
            home: CONTROL_GROUP_ID,
            lead,
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        }
    }

    /// Whether this database has any split table or non-home `KeyMap::Local` holder groups.
    #[must_use]
    pub fn is_home_only(&self) -> bool {
        self.ranges.is_empty() && self.local_holders.is_empty()
    }

    /// Monotonic F1 online schema version (`0` on unsplit / no-F1-DDL databases).
    #[must_use]
    pub fn schema_version(&self) -> u64 {
        self.ranges.schema_version
    }

    /// Durable F1 online schema state for this database.
    #[must_use]
    pub fn schema_f1(&self) -> &SchemaF1State {
        &self.ranges.schema_f1
    }

    /// Whether new sessions may connect to this database (`pg_database.datallowconn`).
    #[must_use]
    pub fn allow_connections(&self) -> bool {
        matches!(self.state, DatabaseState::Ready)
    }

    /// `pg_database.datconnlimit` (`-1` unlimited when ready, `-2` invalid while dropping).
    #[must_use]
    pub fn conn_limit(&self) -> i32 {
        match self.state {
            DatabaseState::Ready | DatabaseState::Creating { .. } => DATCONNLIMIT_UNLIMITED,
            DatabaseState::Dropping { .. } => DATCONNLIMIT_INVALID_DB,
        }
    }

    /// Deterministic PostgreSQL role OID for `pg_database.datdba`.
    #[must_use]
    pub fn owner_oid(&self) -> u32 {
        role_oid(&self.owner)
    }
}

/// Deterministic role OID matching `BOOTSTRAP_SUPERUSER_OID` (`10`) for `"postgres"` and a
/// stable normal-range OID (`>= FirstNormalObjectId`) for any other role name.
#[must_use]
pub fn role_oid(role: &str) -> u32 {
    if role == POSTGRES_DB_NAME {
        return BOOTSTRAP_SUPERUSER_OID;
    }
    let mut hash: u32 = 2_166_136_261;
    for byte in role.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(16_777_619);
    }
    let span = u32::MAX.saturating_sub(amphora_pg_catalog::FIRST_NORMAL_OBJECT_ID);
    amphora_pg_catalog::FIRST_NORMAL_OBJECT_ID.saturating_add(hash.checked_rem(span).unwrap_or(0))
}

/// Why a login database resolution failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginRefusal {
    /// `3D000` (`invalid_catalog_name`): no matching database exists.
    DoesNotExist { database: String },
    /// `57P03` (`cannot_connect_now`): database exists but is `Creating` or `Dropping`.
    CannotConnectNow {
        database: String,
        state: DatabaseState,
    },
}

impl LoginRefusal {
    /// Converts this refusal into its fatal PostgreSQL wire error (`InitPostgres`).
    #[must_use]
    pub fn to_pg_error(&self) -> PgError {
        match self {
            Self::DoesNotExist { database } => PgError::fatal(
                SqlState::INVALID_CATALOG_NAME,
                format!("database \"{database}\" does not exist"),
            ),
            Self::CannotConnectNow { database, .. } => PgError::fatal(
                CANNOT_CONNECT_NOW,
                format!("database \"{database}\" is not currently accepting connections"),
            ),
        }
    }
}

/// Per-member report recorded in [`PgCatalog::drop_reports`] while a database is `Dropping`
/// (`R48 §4.3`, `no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DropMemberReport {
    /// Zero live sessions on this member while `force == false` (new logins blocked `57P03`).
    Clear,
    /// At least one live session was open on this member while `force == false`.
    InUse { sessions: usize },
    /// Replica closed, detached from `MuxPeerHub`, and files + WAL group removed on this member.
    Removed,
}

/// Typed refusal from a pure [`PgCatalog`] mutation (`R48 §4.3`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// `42P04` (`duplicate_database`): database already exists.
    DuplicateDatabase { name: String },
    /// `3D000` (`invalid_catalog_name`): database does not exist.
    DoesNotExist { name: String },
    /// `55006` (`object_in_use`): built-in `postgres`, current session DB, busy transition, or
    /// active sessions without `WITH (FORCE)`.
    ObjectInUse { message: String },
    /// `53400` (`configuration_limit_exceeded`): shared Raft log group capacity reached.
    TooManyGroups { name: String, limit: usize },
    /// `42939` (`reserved_name`): empty or reserved `__amphora_*` database name.
    ReservedName { name: String },
    /// `XX000`: monotonic ID allocator overflow.
    Overflow { what: &'static str },
    /// `XX000`: range map or physical group boundary invariant violated.
    InvalidRange { reason: String },
    /// `40001`: F1 schema version / state-machine refusal (`AC-T1.14.5`).
    SchemaConflict { reason: String },
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_pg_error().message)
    }
}

impl CatalogError {
    /// Converts this catalog refusal into its exact PostgreSQL 19 `ErrorResponse`.
    #[must_use]
    pub fn to_pg_error(&self) -> PgError {
        match self {
            Self::DuplicateDatabase { name } => PgError::error(
                DUPLICATE_DATABASE,
                format!("database \"{name}\" already exists"),
            ),
            Self::DoesNotExist { name } => PgError::error(
                SqlState::INVALID_CATALOG_NAME,
                format!("database \"{name}\" does not exist"),
            ),
            Self::ObjectInUse { message } => PgError::error(OBJECT_IN_USE, message.clone()),
            Self::TooManyGroups { name, limit } => PgError::error(
                CONFIGURATION_LIMIT_EXCEEDED,
                format!(
                    "cannot allocate group for database \"{name}\": shared replication log group capacity ({limit}) reached"
                ),
            ),
            Self::ReservedName { name } => PgError::error(
                SqlState::new("42939"),
                format!("unacceptable database name \"{name}\""),
            ),
            Self::Overflow { what } => PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("database catalog {what} allocator overflow"),
            ),
            Self::InvalidRange { reason } => PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("invalid range map: {reason}"),
            ),
            Self::SchemaConflict { reason } => {
                PgError::error(SqlState::new("40001"), reason.clone())
                    .with_detail(crate::replication::STALE_SCHEMA_WHAT)
            }
        }
    }
}

/// Outcome of [`PgCatalog::begin_drop`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DropStart {
    /// `DROP DATABASE IF EXISTS` matched no database: emit a NOTICE and complete cleanly.
    MissingNotice { name: String },
    /// Transitioned `Ready -> Dropping { op, force }`.
    Started {
        next: PgCatalog,
        row: Arc<DatabaseRow>,
        op: u64,
    },
}

/// Physical Raft group reserved for an in-flight table split or move (`AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservedGroup {
    pub database: String,
    pub table_oid: u32,
    pub lead: NodeId,
}

/// Immutable snapshot of all PostgreSQL databases committed by the control group (`R48 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgCatalog {
    pub epoch: u64,
    /// Next Raft group ID to allocate (starts at `2`, monotonic, NEVER reused; `R48 §4.1`).
    pub next_group_id: u64,
    /// Next PostgreSQL database OID to allocate (starts at `FIRST_NORMAL_OBJECT_ID`).
    pub next_db_oid: u32,
    /// Next lifecycle operation ID for `Creating { op }` / `Dropping { op, .. }`.
    pub next_op: u64,
    pub databases: BTreeMap<String, Arc<DatabaseRow>>,
    /// Per-op member reports for currently `Dropping` databases (removed when drop ends/aborts).
    pub drop_reports: BTreeMap<u64, BTreeMap<NodeId, DropMemberReport>>,
    /// Reserved physical group IDs allocated by [`PgCatalog::allocate_range_group`] before they
    /// are installed into a table's [`TableRanges`].
    pub reserved_groups: BTreeMap<GroupId, ReservedGroup>,
}

#[derive(Serialize)]
struct PgCatalogWireRef<'a> {
    epoch: u64,
    next_group_id: u64,
    next_db_oid: u32,
    next_op: u64,
    databases: BTreeMap<&'a str, &'a DatabaseRow>,
    drop_reports: &'a BTreeMap<u64, BTreeMap<NodeId, DropMemberReport>>,
    reserved_groups: &'a BTreeMap<GroupId, ReservedGroup>,
}

#[derive(Deserialize)]
struct PgCatalogWireOwned {
    epoch: u64,
    next_group_id: u64,
    next_db_oid: u32,
    next_op: u64,
    databases: BTreeMap<String, DatabaseRow>,
    drop_reports: BTreeMap<u64, BTreeMap<NodeId, DropMemberReport>>,
    #[serde(default)]
    reserved_groups: BTreeMap<GroupId, ReservedGroup>,
}

impl Serialize for PgCatalog {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let databases = self
            .databases
            .iter()
            .map(|(name, row)| (name.as_str(), row.as_ref()))
            .collect();
        PgCatalogWireRef {
            epoch: self.epoch,
            next_group_id: self.next_group_id,
            next_db_oid: self.next_db_oid,
            next_op: self.next_op,
            databases,
            drop_reports: &self.drop_reports,
            reserved_groups: &self.reserved_groups,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PgCatalog {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = PgCatalogWireOwned::deserialize(deserializer)?;
        let databases = wire
            .databases
            .into_iter()
            .map(|(name, row)| (name, Arc::new(row)))
            .collect();
        let catalog = Self {
            epoch: wire.epoch,
            next_group_id: wire.next_group_id,
            next_db_oid: wire.next_db_oid,
            next_op: wire.next_op,
            databases,
            drop_reports: wire.drop_reports,
            reserved_groups: wire.reserved_groups,
        };
        catalog
            .validate_ranges()
            .map_err(serde::de::Error::custom)?;
        Ok(catalog)
    }
}

impl PgCatalog {
    /// Initial catalog containing only the `Ready` `postgres` control database (`OID 5`,
    /// `GroupId(1)`).
    #[must_use]
    pub fn initial(lead: NodeId) -> Self {
        let mut databases = BTreeMap::new();
        databases.insert(
            POSTGRES_DB_NAME.to_owned(),
            Arc::new(DatabaseRow::control(lead)),
        );
        Self {
            epoch: 0,
            next_group_id: FIRST_USER_GROUP_ID,
            next_db_oid: amphora_pg_catalog::FIRST_NORMAL_OBJECT_ID,
            next_op: 1,
            databases,
            drop_reports: BTreeMap::new(),
            reserved_groups: BTreeMap::new(),
        }
    }

    /// Deduplicated set of every distinct physical Raft group currently consuming a slot in the
    /// shared WAL (`AC-T1.14.2`): `CONTROL_GROUP_ID`, every non-dropped database's `home`
    /// (including `Creating` and `Dropping`), every `TableRanges` group, every
    /// `DatabaseRow::local_holders` group, and every reserved split/move target group.
    #[must_use]
    pub fn distinct_physical_groups(&self) -> BTreeSet<GroupId> {
        let mut groups = BTreeSet::new();
        groups.insert(CONTROL_GROUP_ID);
        for row in self.databases.values() {
            groups.insert(row.home);
            groups.extend(row.ranges.all_groups());
            groups.extend(row.local_holders.iter().copied());
        }
        groups.extend(self.reserved_groups.keys().copied());
        groups
    }

    /// Number of distinct physical Raft groups referenced by the catalog (`>= 1` for `postgres`).
    #[must_use]
    pub fn group_count(&self) -> usize {
        self.distinct_physical_groups().len()
    }

    /// Strict boundary validator enforced on [`PgCatalog::decode`] and range mutations
    /// (`check-your-boundaries`, `AC-T1.14.2`):
    /// - Every `TableRanges` passes [`Directory::check`] and key-map / leader validation.
    /// - Every non-home physical `GroupId` is distinct from `CONTROL_GROUP_ID`, and no non-control
    ///   database uses `CONTROL_GROUP_ID` as `home`, range group, `local_holders`, or reserved target.
    /// - No two databases share any physical group, and no two tables inside one database share a
    ///   non-home range group.
    pub fn validate_ranges(&self) -> Result<(), CatalogError> {
        let mut group_owner: BTreeMap<GroupId, &str> = BTreeMap::new();
        for (name, row) in &self.databases {
            if name != POSTGRES_DB_NAME && row.home == CONTROL_GROUP_ID {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "non-control database \"{name}\" cannot use CONTROL_GROUP_ID as home"
                    ),
                });
            }
            if let Some(other) = group_owner.insert(row.home, name.as_str())
                && other != name.as_str()
            {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "database \"{name}\" home group {} collides with database \"{other}\"",
                        row.home.0
                    ),
                });
            }
            for &holder in &row.local_holders {
                if holder == CONTROL_GROUP_ID {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" local_holders cannot contain CONTROL_GROUP_ID"
                        ),
                    });
                }
                if holder == row.home {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" local_holders cannot duplicate home group {}",
                            row.home.0
                        ),
                    });
                }
                if let Some(other) = group_owner.insert(holder, name.as_str())
                    && other != name.as_str()
                {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" local_holder {} collides with database \"{other}\"",
                            holder.0
                        ),
                    });
                }
            }
            for &shared_g in &row.ranges.shared_groups {
                if shared_g == CONTROL_GROUP_ID || shared_g == row.home {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" shared_groups cannot contain CONTROL_GROUP_ID or home {}",
                            shared_g.0
                        ),
                    });
                }
            }
            let mut non_home_table_owner: BTreeMap<GroupId, u32> = BTreeMap::new();
            for (&table_oid, ranges) in &row.ranges.tables {
                validate_table_ranges_entry(row.home, table_oid, ranges)?;
                for group in ranges.all_groups() {
                    if group != row.home {
                        if let Some(other_table) = non_home_table_owner.insert(group, table_oid)
                            && !row.ranges.shared_groups.contains(&group)
                        {
                            return Err(CatalogError::InvalidRange {
                                reason: format!(
                                    "database \"{name}\" table {table_oid} non-home group {} collides with table {other_table}",
                                    group.0
                                ),
                            });
                        }
                        if let Some(other_db) = group_owner.insert(group, name.as_str())
                            && other_db != name.as_str()
                        {
                            return Err(CatalogError::InvalidRange {
                                reason: format!(
                                    "database \"{name}\" table {table_oid} group {} collides with database \"{other_db}\"",
                                    group.0
                                ),
                            });
                        }
                    }
                }
            }
            for (&table_oid, job) in &row.ranges.active_reshard_jobs {
                if job.table_oid != table_oid {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" reshard job key {table_oid} disagrees with job.table_oid {}",
                            job.table_oid
                        ),
                    });
                }
                let Some(tbl) = row.ranges.tables.get(&table_oid) else {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" active reshard job references unknown table {table_oid}"
                        ),
                    });
                };
                let Some(dir_op) = tbl.directory.op(job.op_id) else {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" table {table_oid} active reshard op {} missing from directory",
                            job.op_id.0
                        ),
                    });
                };
                if dir_op.kind != job.kind
                    || dir_op.from != job.from
                    || dir_op.to != job.to
                    || dir_op.span != job.span
                {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "database \"{name}\" table {table_oid} active reshard job disagrees with directory op {}",
                            job.op_id.0
                        ),
                    });
                }
            }
            row.ranges.schema_f1.validate(row.ranges.schema_version)?;
        }
        for (&group, reserved) in &self.reserved_groups {
            if group == CONTROL_GROUP_ID {
                return Err(CatalogError::InvalidRange {
                    reason: "reserved range group cannot be CONTROL_GROUP_ID".to_owned(),
                });
            }
            let Some(row) = self.databases.get(&reserved.database) else {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "reserved group {} references unknown database \"{}\"",
                        group.0, reserved.database
                    ),
                });
            };
            if group == row.home {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "reserved group {} collides with database \"{}\" home group",
                        group.0, reserved.database
                    ),
                });
            }
            if let Some(other_db) = group_owner.get(&group)
                && *other_db != reserved.database.as_str()
            {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "reserved group {} for \"{}\" collides with database \"{other_db}\"",
                        group.0, reserved.database
                    ),
                });
            }
            for (&other_oid, other_ranges) in &row.ranges.tables {
                if other_oid != reserved.table_oid && other_ranges.all_groups().contains(&group) {
                    return Err(CatalogError::InvalidRange {
                        reason: format!(
                            "reserved group {} for table {} collides with table {other_oid}",
                            group.0, reserved.table_oid
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    /// Looks up a database row by its home [`GroupId`].
    #[must_use]
    pub fn row_by_group(&self, group: GroupId) -> Option<&Arc<DatabaseRow>> {
        self.databases.values().find(|row| row.home == group)
    }

    /// Whether `node` has already recorded `report` for `Dropping { op, .. }`.
    #[must_use]
    pub fn has_drop_report(&self, op: u64, node: NodeId, report: DropMemberReport) -> bool {
        self.drop_reports
            .get(&op)
            .and_then(|map| map.get(&node))
            .is_some_and(|recorded| *recorded == report)
    }

    /// Pure transition: `[*] -> Creating { op }` allocating monotonic, never-reused `GroupId` and
    /// OID while enforcing duplicate (`42P04`), reserved-name (`42939`), and shared-log group
    /// capacity (`53400`) contracts (`R48 §4.3`).
    pub fn begin_create(
        &self,
        name: &str,
        owner: &str,
        lead: NodeId,
        max_groups: Option<usize>,
    ) -> Result<(Self, Arc<DatabaseRow>), CatalogError> {
        if name.is_empty() || name.starts_with("__amphora_") {
            return Err(CatalogError::ReservedName {
                name: name.to_owned(),
            });
        }
        if self.databases.contains_key(name) {
            return Err(CatalogError::DuplicateDatabase {
                name: name.to_owned(),
            });
        }
        if let Some(limit) = max_groups
            && self.group_count() >= limit
        {
            return Err(CatalogError::TooManyGroups {
                name: name.to_owned(),
                limit,
            });
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let next_group_id = self
            .next_group_id
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "group_id" })?;
        let next_db_oid = self
            .next_db_oid
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "db_oid" })?;
        let next_op = self
            .next_op
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "op" })?;
        let row = Arc::new(DatabaseRow {
            oid: self.next_db_oid,
            name: name.to_owned(),
            owner: owner.to_owned(),
            state: DatabaseState::Creating { op: self.next_op },
            home: GroupId(self.next_group_id),
            lead,
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        });
        let mut next = self.clone();
        next.epoch = epoch;
        next.next_group_id = next_group_id;
        next.next_db_oid = next_db_oid;
        next.next_op = next_op;
        next.databases.insert(name.to_owned(), Arc::clone(&row));
        Ok((next, row))
    }

    /// Pure atomic allocation of a cluster-wide physical [`GroupId`] for a table split/move
    /// (`AC-T1.14.2`): enforces `max_groups` against [`Self::distinct_physical_groups`] BEFORE
    /// mutating anything, advances `next_group_id` monotonically inside the same transition, and
    /// records the group in `reserved_groups` until installed in `TableRanges` or released.
    pub fn allocate_range_group(
        &self,
        database: &str,
        table_oid: u32,
        lead: NodeId,
        max_groups: Option<usize>,
    ) -> Result<(Self, GroupId), CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        if row.state != DatabaseState::Ready {
            return Err(CatalogError::ObjectInUse {
                message: format!("database \"{database}\" is not ready for range allocation"),
            });
        }
        if let Some(limit) = max_groups
            && self.distinct_physical_groups().len() >= limit
        {
            return Err(CatalogError::TooManyGroups {
                name: database.to_owned(),
                limit,
            });
        }
        let allocated = GroupId(self.next_group_id);
        let next_group_id = self
            .next_group_id
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "group_id" })?;
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.next_group_id = next_group_id;
        next.reserved_groups.insert(
            allocated,
            ReservedGroup {
                database: database.to_owned(),
                table_oid,
                lead,
            },
        );
        next.validate_ranges()?;
        Ok((next, allocated))
    }

    /// Releases a previously reserved range group (e.g. on aborted split/move) without ever
    /// reusing `next_group_id`.
    #[must_use]
    pub fn release_reserved_range_group(&self, group: GroupId) -> Option<Self> {
        if !self.reserved_groups.contains_key(&group) {
            return None;
        }
        let epoch = self.epoch.checked_add(1)?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.reserved_groups.remove(&group);
        Some(next)
    }

    /// Validates and commits updated [`TableRanges`] for `(database, table_oid)` (`AC-T1.14.2`).
    pub fn set_table_ranges(
        &self,
        database: &str,
        table_oid: u32,
        ranges: TableRanges,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let placed_groups = ranges.all_groups();
        updated.ranges.set_table(updated.home, table_oid, ranges)?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.reserved_groups.retain(|group, res| {
            !(res.database == database
                && res.table_oid == table_oid
                && placed_groups.contains(group))
        });
        next.validate_ranges()?;
        Ok(next)
    }

    /// Durably records a non-home physical group as holding committed `KeyMap::Local` rows for
    /// `database` (`AC-T1.14.2`), enforcing `max_groups` if `group` is newly consuming a WAL slot.
    pub fn add_local_holder(
        &self,
        database: &str,
        group: GroupId,
        max_groups: Option<usize>,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        if group == CONTROL_GROUP_ID {
            return Err(CatalogError::InvalidRange {
                reason: "CONTROL_GROUP_ID cannot be recorded in local_holders".to_owned(),
            });
        }
        if row.ranges.draining_local_holders.contains(&group) {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "group {} is draining KeyMap::Local rows and cannot accept new local writes",
                    group.0
                ),
            });
        }
        if group == row.home || row.local_holders.contains(&group) {
            return Ok(self.clone());
        }
        if let Some(limit) = max_groups {
            let existing = self.distinct_physical_groups();
            if !existing.contains(&group) && existing.len() >= limit {
                return Err(CatalogError::TooManyGroups {
                    name: database.to_owned(),
                    limit,
                });
            }
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated.local_holders.insert(group);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Marks `group` as draining `KeyMap::Local` rows to `home` so routers stop assigning new
    /// `KeyMap::Local` writes to `group` while readers keep scanning it until drained (`AC-T1.14.6`).
    pub fn begin_drain_local_holder(
        &self,
        database: &str,
        group: GroupId,
    ) -> Result<Option<Self>, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        if !row.local_holders.contains(&group) {
            return Ok(None);
        }
        if row.ranges.draining_local_holders.contains(&group) {
            return Ok(None);
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated.ranges.draining_local_holders.insert(group);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        Ok(Some(next))
    }

    /// Removes `group` from `database`'s durable `local_holders` once drained (`AC-T1.14.2`).
    #[must_use]
    pub fn remove_local_holder(&self, database: &str, group: GroupId) -> Option<Self> {
        let row = self.databases.get(database)?;
        if !row.local_holders.contains(&group)
            && !row.ranges.draining_local_holders.contains(&group)
        {
            return None;
        }
        let epoch = self.epoch.checked_add(1)?;
        let mut updated = (**row).clone();
        updated.local_holders.remove(&group);
        updated.ranges.draining_local_holders.remove(&group);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        Some(next)
    }

    /// Strict B8 physical-group retirement predicate (`AC-T1.14.6`):
    /// returns `true` ONLY when ALL FOUR hold:
    /// 1. `group != row.home` and `group != CONTROL_GROUP_ID`,
    /// 2. ZERO keyed table spans/placed groups across ALL tables in `row.ranges` reference `group`,
    /// 3. ZERO unresolved `xgroup` / PG intents remain on `group` (`!has_unresolved_intents`), AND
    /// 4. ZERO `DatabaseRow::local_holders` (and `reserved_groups`) references remain on `group`!
    #[must_use]
    pub fn physical_group_retire_eligible(
        &self,
        database: &str,
        group: GroupId,
        has_unresolved_intents: bool,
    ) -> bool {
        if group == CONTROL_GROUP_ID || has_unresolved_intents {
            return false;
        }
        if self.reserved_groups.contains_key(&group) {
            return false;
        }
        let Some(row) = self.databases.get(database) else {
            return !self.distinct_physical_groups().contains(&group);
        };
        if group == row.home {
            return false;
        }
        if row.local_holders.contains(&group) {
            return false;
        }
        if row.ranges.all_groups().contains(&group) {
            return false;
        }
        if row
            .ranges
            .escrow_grants
            .values()
            .any(|g| g.includes_group(group))
        {
            return false;
        }
        true
    }

    /// Returns the next monotonic escrow epoch (`>= 1`) for `database` without mutating state.
    #[must_use]
    pub fn next_escrow_epoch(&self, database: &str) -> u64 {
        self.databases.get(database).map_or(1, |row| {
            row.ranges.escrow_next_epoch.saturating_add(1).max(1)
        })
    }

    /// Durably records a validated `Active` Doppel local escrow grant (`AC-T1.14.7`).
    ///
    /// Refuses if a grant for `args.key` is already active or revoking, if `args.holders` is
    /// empty or contains `owner_group`, or if `args.base_value` violates `[eff_min, eff_max]` /
    /// `[type_min, type_max]`.
    pub fn activate_escrow_grant(
        &self,
        args: ActivateEscrowGrantArgs,
    ) -> Result<(Self, EscrowGrant), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        if row.state != DatabaseState::Ready {
            return Err(CatalogError::ObjectInUse {
                message: format!(
                    "database \"{}\" is not ready for escrow grant",
                    args.database
                ),
            });
        }
        if row.ranges.escrow_grants.contains_key(&args.key) {
            return Err(CatalogError::ObjectInUse {
                message: format!(
                    "escrow grant already exists for ({}, {}, {})",
                    args.key.table_oid, args.key.pk_key, args.key.col_name
                ),
            });
        }
        if args.holders.is_empty() || args.holders.contains(&args.owner_group) {
            return Err(CatalogError::InvalidRange {
                reason: "escrow grant requires at least one non-owner holder group".to_owned(),
            });
        }
        let (type_min, type_max) = args.int_type.type_bounds();
        if args.eff_min < type_min
            || args.eff_max > type_max
            || args.eff_min > args.eff_max
            || args.base_value < args.eff_min
            || args.base_value > args.eff_max
        {
            return Err(CatalogError::InvalidRange {
                reason: "escrow grant bounds violate SQL integer or CHECK invariants".to_owned(),
            });
        }
        let min_next_epoch =
            row.ranges
                .escrow_next_epoch
                .checked_add(1)
                .ok_or(CatalogError::Overflow {
                    what: "escrow_next_epoch",
                })?;
        if args.epoch < min_next_epoch {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "escrow grant epoch {} is stale (expected >= {min_next_epoch})",
                    args.epoch
                ),
            });
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let grant = EscrowGrant {
            key: args.key.clone(),
            table_name: args.table_name,
            pk_column: args.pk_column,
            pk_type_oid: args.pk_type_oid,
            int_type: args.int_type,
            epoch: args.epoch,
            owner_group: args.owner_group,
            holders: args.holders,
            type_min,
            type_max,
            eff_min: args.eff_min,
            eff_max: args.eff_max,
            base_value: args.base_value,
            state: EscrowGrantState::Active,
        };
        let mut updated = (**row).clone();
        updated.ranges.escrow_next_epoch = args.epoch;
        updated.ranges.escrow_grants.insert(args.key, grant.clone());
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        Ok((next, grant))
    }

    /// Atomically reserves a globally unique monotonic escrow `epoch` and records
    /// `EscrowGrantState::Preparing` in Group 1 so two nodes can NEVER concurrently allocate the
    /// same `epoch` or race part installation/cleanup on the same `EscrowKey` (`AC-T1.14.7`,
    /// `no-shared-writes`).
    pub fn begin_prepare_escrow_grant(
        &self,
        args: ActivateEscrowGrantArgs,
    ) -> Result<(Self, EscrowGrant), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        if row.state != DatabaseState::Ready {
            return Err(CatalogError::ObjectInUse {
                message: format!(
                    "database \"{}\" is not ready for escrow grant",
                    args.database
                ),
            });
        }
        if row.ranges.escrow_grants.contains_key(&args.key) {
            return Err(CatalogError::ObjectInUse {
                message: format!(
                    "escrow grant already exists for ({}, {}, {})",
                    args.key.table_oid, args.key.pk_key, args.key.col_name
                ),
            });
        }
        if args.holders.is_empty() || args.holders.contains(&args.owner_group) {
            return Err(CatalogError::InvalidRange {
                reason: "escrow grant requires at least one non-owner holder group".to_owned(),
            });
        }
        let (type_min, type_max) = args.int_type.type_bounds();
        if args.eff_min < type_min
            || args.eff_max > type_max
            || args.eff_min > args.eff_max
            || args.base_value < args.eff_min
            || args.base_value > args.eff_max
        {
            return Err(CatalogError::InvalidRange {
                reason: "escrow grant bounds violate SQL integer or CHECK invariants".to_owned(),
            });
        }
        let allocated_epoch = row
            .ranges
            .escrow_next_epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow {
                what: "escrow_next_epoch",
            })?
            .max(1);
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let grant = EscrowGrant {
            key: args.key.clone(),
            table_name: args.table_name,
            pk_column: args.pk_column,
            pk_type_oid: args.pk_type_oid,
            int_type: args.int_type,
            epoch: allocated_epoch,
            owner_group: args.owner_group,
            holders: args.holders,
            type_min,
            type_max,
            eff_min: args.eff_min,
            eff_max: args.eff_max,
            base_value: args.base_value,
            state: EscrowGrantState::Preparing,
        };
        let mut updated = (**row).clone();
        updated.ranges.escrow_next_epoch = allocated_epoch;
        updated.ranges.escrow_grants.insert(args.key, grant.clone());
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        Ok((next, grant))
    }

    /// Atomically publishes `Preparing(expected_epoch) -> Active(expected_epoch)` once every
    /// participant has installed its local part (`AC-T1.14.7`, `no-shared-writes`).
    pub fn publish_active_escrow_grant(
        &self,
        database: &str,
        key: &EscrowKey,
        expected_epoch: u64,
    ) -> Result<Option<(Self, EscrowGrant)>, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let Some(existing) = row.ranges.escrow_grants.get(key) else {
            return Ok(None);
        };
        if existing.epoch != expected_epoch || existing.state != EscrowGrantState::Preparing {
            return Ok(None);
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let mut active = existing.clone();
        active.state = EscrowGrantState::Active;
        updated
            .ranges
            .escrow_grants
            .insert(key.clone(), active.clone());
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        Ok(Some((next, active)))
    }

    /// Aborts a `Preparing(expected_epoch)` reservation that was never published `Active`
    /// (`safe-to-rerun`, `AC-T1.14.7`).
    pub fn abort_prepare_escrow_grant(
        &self,
        database: &str,
        key: &EscrowKey,
        expected_epoch: u64,
    ) -> Result<Option<Self>, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let Some(existing) = row.ranges.escrow_grants.get(key) else {
            return Ok(None);
        };
        if existing.epoch != expected_epoch || existing.state != EscrowGrantState::Preparing {
            return Ok(None);
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated.ranges.escrow_grants.remove(key);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        Ok(Some(next))
    }

    /// Transitions an escrow grant `Active(epoch) -> Revoking(epoch)` (or returns the existing
    /// `Revoking(epoch)` grant idempotently for crash recovery; `safe-to-rerun`, `AC-T1.14.7`).
    pub fn begin_revoke_escrow_grant(
        &self,
        database: &str,
        key: &EscrowKey,
    ) -> Result<Option<(Self, EscrowGrant)>, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let Some(existing) = row.ranges.escrow_grants.get(key) else {
            return Ok(None);
        };
        if existing.state == EscrowGrantState::Revoking {
            return Ok(Some((self.clone(), existing.clone())));
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let mut revoking = existing.clone();
        revoking.state = EscrowGrantState::Revoking;
        updated
            .ranges
            .escrow_grants
            .insert(key.clone(), revoking.clone());
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        Ok(Some((next, revoking)))
    }

    /// Removes a `Revoking(expected_epoch)` escrow grant from `database` after all holder parts
    /// have been fenced, folded idempotently onto `owner_group`, and deleted (`AC-T1.14.7`).
    pub fn finish_revoke_escrow_grant(
        &self,
        database: &str,
        key: &EscrowKey,
        expected_epoch: u64,
    ) -> Result<Option<Self>, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let Some(existing) = row.ranges.escrow_grants.get(key) else {
            return Ok(None);
        };
        if existing.epoch != expected_epoch {
            return Ok(None);
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated.ranges.escrow_grants.remove(key);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        Ok(Some(next))
    }

    /// Lists all escrow grants currently in [`EscrowGrantState::Revoking`] across all `Ready`
    /// databases for crash-safe background completion (`safe-to-rerun`, `AC-T1.14.7`).
    #[must_use]
    pub fn revoking_escrow_grants(&self) -> Vec<(String, EscrowGrant)> {
        let mut out = Vec::new();
        for (db_name, row) in &self.databases {
            if row.state != DatabaseState::Ready {
                continue;
            }
            for grant in row.ranges.escrow_grants.values() {
                if grant.state == EscrowGrantState::Revoking {
                    out.push((db_name.clone(), grant.clone()));
                }
            }
        }
        out
    }

    /// Lists all active in-flight SQL reshard jobs across all `Ready` databases for leader crash
    /// recovery (`safe-to-rerun`, `AC-T1.14.6`).
    #[must_use]
    pub fn active_sql_reshard_jobs(&self) -> Vec<(String, u32, SqlReshardJob)> {
        let mut out = Vec::new();
        for (db_name, row) in &self.databases {
            if row.state != DatabaseState::Ready {
                continue;
            }
            for (&table_oid, job) in &row.ranges.active_reshard_jobs {
                out.push((db_name.clone(), table_oid, job.clone()));
            }
        }
        out
    }

    /// Pure atomic start of an online SQL `Split`, `Move`, or `Merge` job (`AC-T1.14.6`):
    /// enforces `max_groups` admission before allocating a new physical group, initializes
    /// `TableRanges` on first split via `Directory::with_external_root`, proposes and commits
    /// `Change::Begin`, authorizes shared group colocation when targeting an existing same-DB
    /// non-home group, and stores [`SqlReshardJob`] in [`ReshardJobPhase::Preparing`].
    pub fn begin_sql_reshard(
        &self,
        args: BeginSqlReshardArgs,
    ) -> Result<(Self, SqlReshardJob), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        if row.state != DatabaseState::Ready {
            return Err(CatalogError::ObjectInUse {
                message: format!("database \"{}\" is not ready for resharding", args.database),
            });
        }
        if row.ranges.active_reshard_jobs.contains_key(&args.table_oid) {
            return Err(CatalogError::ObjectInUse {
                message: format!(
                    "table {} in database \"{}\" already has a reshard job in flight",
                    args.table_name, args.database
                ),
            });
        }
        let mut next = self.clone();
        let mut updated = (**row).clone();

        // Ensure `TableRanges` exists for `table_oid` (first split starts at `home` spanning ALL).
        let mut table_ranges = match updated.ranges.tables.get(&args.table_oid).cloned() {
            Some(existing) => existing,
            None => {
                let first_next_group = updated
                    .home
                    .0
                    .checked_add(1)
                    .ok_or(CatalogError::Overflow { what: "group_id" })?;
                let dir =
                    Directory::with_external_root(updated.home, first_next_group, updated.lead)
                        .map_err(|err| CatalogError::InvalidRange {
                            reason: format!("initializing table directory: {err}"),
                        })?;
                TableRanges::new(args.key_map.clone(), dir)?
            }
        };

        let existing_db_groups: BTreeSet<GroupId> = {
            let mut g = updated.ranges.all_groups();
            g.insert(updated.home);
            g.extend(updated.local_holders.iter().copied());
            g
        };

        let (made_group, target_was_existing, chosen_lead) = match args.proposal {
            Proposal::Split { .. } | Proposal::Move { .. } => {
                if let Some(explicit) = args.explicit_target_group {
                    if explicit == CONTROL_GROUP_ID {
                        return Err(CatalogError::InvalidRange {
                            reason: "target range group cannot be CONTROL_GROUP_ID".to_owned(),
                        });
                    }
                    // Verify `explicit` does not belong to another database.
                    for (other_name, other_row) in &next.databases {
                        if other_name == &args.database {
                            continue;
                        }
                        if other_row.home == explicit
                            || other_row.local_holders.contains(&explicit)
                            || other_row.ranges.all_groups().contains(&explicit)
                        {
                            return Err(CatalogError::InvalidRange {
                                reason: format!(
                                    "target range group {} belongs to database \"{other_name}\"",
                                    explicit.0
                                ),
                            });
                        }
                    }
                    let already_in_db = existing_db_groups.contains(&explicit);
                    if !already_in_db {
                        if let Some(limit) = args.max_groups
                            && next.distinct_physical_groups().len() >= limit
                        {
                            return Err(CatalogError::TooManyGroups {
                                name: args.database.clone(),
                                limit,
                            });
                        }
                        if explicit.0 >= next.next_group_id {
                            next.next_group_id = explicit
                                .0
                                .checked_add(1)
                                .ok_or(CatalogError::Overflow { what: "group_id" })?;
                        }
                    }
                    let existing_lead = updated
                        .ranges
                        .tables
                        .values()
                        .find_map(|t| t.leader_of(explicit))
                        .or(args.target_lead)
                        .unwrap_or(updated.lead);
                    (Some(explicit), already_in_db, existing_lead)
                } else {
                    if let Some(limit) = args.max_groups
                        && next.distinct_physical_groups().len() >= limit
                    {
                        return Err(CatalogError::TooManyGroups {
                            name: args.database.clone(),
                            limit,
                        });
                    }
                    let allocated = GroupId(next.next_group_id);
                    next.next_group_id = next
                        .next_group_id
                        .checked_add(1)
                        .ok_or(CatalogError::Overflow { what: "group_id" })?;
                    let lead = args.target_lead.unwrap_or(updated.lead);
                    (Some(allocated), false, lead)
                }
            }
            Proposal::Merge { into, .. } => {
                let lead = table_ranges.leader_of(into).unwrap_or(updated.lead);
                (None, true, lead)
            }
        };

        let proposal = match args.proposal {
            Proposal::Move { group, .. } => Proposal::Move {
                group,
                to: chosen_lead,
            },
            other => other,
        };

        let change = table_ranges
            .directory
            .propose_with_group(&proposal, made_group)
            .map_err(|err| CatalogError::InvalidRange {
                reason: format!("proposing sql reshard: {err}"),
            })?;
        let Change::Begin { op, place } = &change else {
            return Err(CatalogError::InvalidRange {
                reason: "reshard proposal did not produce Change::Begin".to_owned(),
            });
        };
        let op_clone = op.clone();
        let actual_change = if matches!(args.proposal, Proposal::Split { .. }) {
            // Place newly split target group onto `chosen_lead` (least-loaded voter!) instead of
            // forcing it onto `from`'s node.
            Change::Begin {
                op: op_clone.clone(),
                place: Some(chosen_lead),
            }
        } else {
            Change::Begin {
                op: op_clone.clone(),
                place: *place,
            }
        };

        let pre_flip_epoch = table_ranges.epoch;
        let post_flip_epoch = TableRangeEpoch {
            version: pre_flip_epoch
                .version
                .checked_add(1)
                .ok_or(CatalogError::Overflow {
                    what: "table_range_epoch.version",
                })?,
            conf_version: pre_flip_epoch.conf_version,
        };
        table_ranges.apply_change(&actual_change)?;
        if op_clone.to != updated.home
            && updated
                .ranges
                .tables
                .iter()
                .any(|(&oid, t)| oid != args.table_oid && t.all_groups().contains(&op_clone.to))
        {
            updated.ranges.shared_groups.insert(op_clone.to);
        }
        updated
            .ranges
            .set_table(updated.home, args.table_oid, table_ranges)?;

        let job = SqlReshardJob {
            op_id: op_clone.id,
            kind: op_clone.kind,
            table_oid: args.table_oid,
            table_name: args.table_name,
            span: op_clone.span,
            from: op_clone.from,
            to: op_clone.to,
            to_lead: chosen_lead,
            phase: ReshardJobPhase::Preparing,
            copy_seq: None,
            copy_last_rowid: None,
            last_synced_seq: 0,
            fence_seq: None,
            target_schema_version: updated.ranges.schema_version,
            unique_keys_migrated: false,
            sweep_last_rowid: None,
            pre_flip_epoch,
            post_flip_epoch,
            target_was_existing,
            abort_reason: None,
        };
        updated
            .ranges
            .active_reshard_jobs
            .insert(args.table_oid, job.clone());

        next.epoch = next
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, job))
    }

    /// Durably updates an active SQL reshard job's progress metadata (`copy_seq`, cursors,
    /// phase `Preparing -> Copying -> CatchingUp`, `unique_keys_migrated`, `sweep_last_rowid`;
    /// `safe-to-rerun`, `AC-T1.14.6`).
    pub fn update_sql_reshard_progress(
        &self,
        database: &str,
        table_oid: u32,
        op_id: OpId,
        update: SqlReshardProgressUpdate,
    ) -> Result<(Self, SqlReshardJob), CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let mut updated = (**row).clone();
        let Some(job) = updated.ranges.active_reshard_jobs.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("no active reshard job for table {table_oid}"),
            });
        };
        if job.op_id != op_id {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "reshard op {} does not match active op {}",
                    op_id.0, job.op_id.0
                ),
            });
        }
        if let Some(phase) = update.phase {
            job.phase = phase;
        }
        if let Some(seq) = update.copy_seq {
            job.copy_seq = Some(seq);
        }
        if let Some(cursor) = update.copy_last_rowid {
            job.copy_last_rowid = cursor;
        }
        if let Some(seq) = update.last_synced_seq {
            job.last_synced_seq = job.last_synced_seq.max(seq);
        }
        if let Some(sv) = update.target_schema_version {
            job.target_schema_version = sv;
        }
        if let Some(migrated) = update.unique_keys_migrated {
            job.unique_keys_migrated = migrated;
        }
        if let Some(sweep) = update.sweep_last_rowid {
            job.sweep_last_rowid = sweep;
        }
        let job_snap = job.clone();
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, job_snap))
    }

    /// Transitions an active SQL reshard job into `Phase::Cutover` / `ReshardJobPhase::Fenced`
    /// with durable `fence_seq` (idempotent when already `Fenced`; `AC-T1.14.6`).
    pub fn enter_sql_reshard_cutover(
        &self,
        database: &str,
        table_oid: u32,
        op_id: OpId,
        fence_seq: u64,
    ) -> Result<(Self, SqlReshardJob), CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let mut updated = (**row).clone();
        let Some(tbl) = updated.ranges.tables.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("table {table_oid} missing from RangeMap"),
            });
        };
        let Some(dir_op) = tbl.directory.op(op_id) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("reshard op {} missing from table directory", op_id.0),
            });
        };
        if dir_op.phase == Phase::Copying {
            tbl.apply_change(&Change::Cutover(op_id))?;
        } else if dir_op.phase != Phase::Cutover {
            return Err(CatalogError::InvalidRange {
                reason: format!("cannot enter cutover from phase {:?}", dir_op.phase),
            });
        }
        let Some(job) = updated.ranges.active_reshard_jobs.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("no active reshard job for table {table_oid}"),
            });
        };
        if job.op_id != op_id {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "reshard op {} does not match active op {}",
                    op_id.0, job.op_id.0
                ),
            });
        }
        job.phase = ReshardJobPhase::Fenced;
        job.fence_seq = Some(job.fence_seq.map_or(fence_seq, |prev| prev.max(fence_seq)));
        let job_snap = job.clone();
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, job_snap))
    }

    /// Commits the atomic `Change::Flip(op_id)` in Group 1 (`Directory::apply(Flip)` advances
    /// spans, `leads`, and `TableRanges.epoch.version`; idempotent if already `Flipped`;
    /// `AC-T1.14.6`).
    pub fn flip_sql_reshard(
        &self,
        database: &str,
        table_oid: u32,
        op_id: OpId,
    ) -> Result<(Self, SqlReshardJob), CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let mut updated = (**row).clone();
        let Some(tbl) = updated.ranges.tables.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("table {table_oid} missing from RangeMap"),
            });
        };
        let Some(dir_op) = tbl.directory.op(op_id) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("reshard op {} missing from table directory", op_id.0),
            });
        };
        if dir_op.phase == Phase::Cutover {
            tbl.apply_change(&Change::Flip(op_id))?;
        } else if dir_op.phase != Phase::Flipped {
            return Err(CatalogError::InvalidRange {
                reason: format!("cannot flip reshard op from phase {:?}", dir_op.phase),
            });
        }
        let Some(job) = updated.ranges.active_reshard_jobs.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("no active reshard job for table {table_oid}"),
            });
        };
        if job.op_id != op_id {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "reshard op {} does not match active op {}",
                    op_id.0, job.op_id.0
                ),
            });
        }
        job.phase = ReshardJobPhase::Flipped;
        let job_snap = job.clone();
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, job_snap))
    }

    /// Aborts a pre-flip SQL reshard job (`Change::Abort(op_id)` -> `ReshardJobPhase::Aborting`;
    /// refused after `Flip`; `AC-T1.14.6`).
    pub fn abort_sql_reshard(
        &self,
        database: &str,
        table_oid: u32,
        op_id: OpId,
        reason: String,
    ) -> Result<(Self, SqlReshardJob), CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let mut updated = (**row).clone();
        let Some(tbl) = updated.ranges.tables.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("table {table_oid} missing from RangeMap"),
            });
        };
        let Some(dir_op) = tbl.directory.op(op_id) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("reshard op {} missing from table directory", op_id.0),
            });
        };
        if matches!(dir_op.phase, Phase::Copying | Phase::Cutover) {
            tbl.apply_change(&Change::Abort(op_id))?;
        } else if dir_op.phase != Phase::Aborting {
            return Err(CatalogError::InvalidRange {
                reason: format!("cannot abort reshard op in phase {:?}", dir_op.phase),
            });
        }
        let Some(job) = updated.ranges.active_reshard_jobs.get_mut(&table_oid) else {
            return Err(CatalogError::InvalidRange {
                reason: format!("no active reshard job for table {table_oid}"),
            });
        };
        if job.op_id != op_id {
            return Err(CatalogError::InvalidRange {
                reason: format!(
                    "reshard op {} does not match active op {}",
                    op_id.0, job.op_id.0
                ),
            });
        }
        job.phase = ReshardJobPhase::Aborting;
        job.abort_reason = Some(reason);
        let job_snap = job.clone();
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, job_snap))
    }

    /// Ends a `Flipped` or `Aborting` SQL reshard job (`Change::End(op_id)`), clearing
    /// `active_reshard_jobs`, pruning `shared_groups`, and optionally collapsing `table_oid` out
    /// of `row.ranges.tables` when its only remaining span is `(Span::ALL, row.home)` (`AC-T1.14.6`).
    pub fn finish_sql_reshard(
        &self,
        database: &str,
        table_oid: u32,
        op_id: OpId,
        collapse_if_home_only: bool,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let mut updated = (**row).clone();
        if let Some(tbl) = updated.ranges.tables.get_mut(&table_oid)
            && tbl.directory.op(op_id).is_some()
        {
            tbl.apply_change(&Change::End(op_id))?;
        }
        if updated
            .ranges
            .active_reshard_jobs
            .get(&table_oid)
            .is_some_and(|j| j.op_id == op_id)
        {
            updated.ranges.active_reshard_jobs.remove(&table_oid);
        }
        if collapse_if_home_only
            && let Some(tbl) = updated.ranges.tables.get(&table_oid)
            && tbl.directory.spans() == [(Span::ALL, updated.home)]
            && tbl.directory.ops().next().is_none()
        {
            updated.ranges.tables.remove(&table_oid);
        }
        updated.ranges.prune_shared_groups();
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Opens an online F1 schema job on `(database, table_id)` (`AC-T1.14.5`, `check-your-boundaries`).
    ///
    /// Lazily initializes `TableSchema` on first F1 DDL for `table_id` (and seeds pre-existing
    /// elements as `Public` for `JobGoal::Drop`), allocates monotonic `(element_id, job_id)`, and
    /// refuses overlapping jobs on the same element.
    pub fn advance_schema_job(
        &self,
        args: AdvanceSchemaJobArgs,
    ) -> Result<(Self, ActiveSchemaJob), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        if row.state != DatabaseState::Ready {
            return Err(CatalogError::ObjectInUse {
                message: format!("database \"{}\" is not ready for online DDL", args.database),
            });
        }
        if args.target_groups.is_empty() {
            return Err(CatalogError::InvalidRange {
                reason: "online schema job requires at least one target range group".to_owned(),
            });
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let f1 = &mut updated.ranges.schema_f1;
        let db_version = updated.ranges.schema_version;
        let element_id = match args.element_id {
            Some(id) => {
                if id > f1.next_element_id {
                    f1.next_element_id = id;
                }
                id
            }
            None => {
                if args.goal == JobGoal::Drop {
                    if let Some(existing) =
                        f1.find_element_id(args.table_id, args.kind, args.spec.element_name())
                    {
                        existing
                    } else {
                        let allocated = f1
                            .next_element_id
                            .checked_add(1)
                            .ok_or(CatalogError::Overflow { what: "element_id" })?;
                        f1.next_element_id = allocated;
                        allocated
                    }
                } else {
                    let allocated = f1
                        .next_element_id
                        .checked_add(1)
                        .ok_or(CatalogError::Overflow { what: "element_id" })?;
                    f1.next_element_id = allocated;
                    allocated
                }
            }
        };
        let table_entry = f1
            .tables
            .entry(args.table_id)
            .or_insert_with(|| TableSchema {
                table_id: args.table_id,
                version: db_version,
                elements: Vec::new(),
                lease_horizon_hlc: f1.lease_horizon_hlc,
                prior_lease_horizon_hlc: f1.prior_lease_horizon_hlc,
            });

        // Serialize at most ONE active F1 online DDL job per database so a newer schema_version
        // fence from a second job can never skip applying an earlier job's DDL on a shared group
        // (`W49-5c` B10, `safe-to-rerun`).
        if !f1.active_jobs.is_empty() {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "database \"{}\" already has an online schema job in flight",
                    args.database
                ),
            });
        }

        let job_id = f1
            .next_job_id
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "job_id" })?;
        let listed = table_entry.element(element_id).copied();
        match (args.goal, listed) {
            (JobGoal::Add, None) => {
                table_entry.elements.push(ElementSchema {
                    element_id,
                    kind: args.kind,
                    state: SchemaElementState::Absent,
                });
            }
            (JobGoal::Drop, None) => {
                // Pre-existing column/index created before F1 tracking starts as Public.
                table_entry.elements.push(ElementSchema {
                    element_id,
                    kind: args.kind,
                    state: SchemaElementState::Public,
                });
            }
            (JobGoal::Drop, Some(e)) if e.state == SchemaElementState::Public => {}
            (goal, Some(e)) => {
                return Err(CatalogError::SchemaConflict {
                    reason: format!(
                        "cannot begin {goal:?} on element {element_id} in state {:?}",
                        e.state
                    ),
                });
            }
            (JobGoal::Revert(_), None) => {
                return Err(CatalogError::SchemaConflict {
                    reason: format!("cannot begin Revert on absent element {element_id}"),
                });
            }
        }

        let job = SchemaJob {
            job_id,
            table_id: args.table_id,
            element_id,
            kind: args.kind,
            goal: args.goal,
            cursor: None,
        };
        let active = ActiveSchemaJob {
            job,
            spec: args.spec.clone(),
            target_groups: args.target_groups,
            range_cursors: BTreeMap::new(),
        };
        f1.next_job_id = job_id;
        f1.element_specs
            .insert((args.table_id, element_id), args.spec);
        f1.active_jobs
            .insert((args.table_id, element_id), active.clone());
        f1.cluster_epoch = f1
            .cluster_epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow {
                what: "cluster_epoch",
            })?;

        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, active))
    }

    /// Commits one F1 state transition (`from -> to`) via compare-and-swap on `expected_version`,
    /// bumping the database's monotonic `schema_version`, updating `TableSchema.version`, and
    /// shifting `prior_lease_horizon_hlc = max(prior_lease_horizon_hlc, lease_horizon_hlc)`
    /// (`AC-T1.14.5`).
    pub fn commit_schema_step(
        &self,
        args: CommitSchemaStepArgs,
    ) -> Result<(Self, TableSchema, u64), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let f1 = &mut updated.ranges.schema_f1;
        let table =
            f1.tables
                .get_mut(&args.table_id)
                .ok_or_else(|| CatalogError::SchemaConflict {
                    reason: format!("table {} is unknown in schema_f1", args.table_id),
                })?;
        if table.version != args.expected_version {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "table {} is at version {}, expected {}",
                    args.table_id, table.version, args.expected_version
                ),
            });
        }
        let active = f1
            .active_jobs
            .get(&(args.table_id, args.element_id))
            .ok_or_else(|| CatalogError::SchemaConflict {
                reason: format!(
                    "no active schema job on ({}, {})",
                    args.table_id, args.element_id
                ),
            })?;
        if active.job.job_id != args.job_id {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "schema job {} is fenced off by {}",
                    args.job_id, active.job.job_id
                ),
            });
        }
        let elem = table
            .elements
            .iter_mut()
            .find(|e| e.element_id == args.element_id)
            .ok_or_else(|| CatalogError::SchemaConflict {
                reason: format!(
                    "element {} of table {} is unknown",
                    args.element_id, args.table_id
                ),
            })?;
        let expected_phase =
            next_phase(active.job.goal, elem.state, active.job.cursor).map_err(|err| {
                CatalogError::SchemaConflict {
                    reason: err.to_string(),
                }
            })?;
        if expected_phase
            != (SchemaJobPhase::Advance {
                from: args.from,
                to: args.to,
            })
        {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "illegal F1 transition {:?} -> {:?} (expected {:?})",
                    args.from, args.to, expected_phase
                ),
            });
        }
        let next_db_version =
            updated
                .ranges
                .schema_version
                .checked_add(1)
                .ok_or(CatalogError::Overflow {
                    what: "schema_version",
                })?;
        elem.state = args.to;
        table.version = next_db_version;
        table.prior_lease_horizon_hlc = table.prior_lease_horizon_hlc.max(table.lease_horizon_hlc);
        table.lease_horizon_hlc = 0;
        let table_snap = table.clone();

        f1.prior_lease_horizon_hlc = f1
            .prior_lease_horizon_hlc
            .max(f1.lease_horizon_hlc)
            .max(table_snap.prior_lease_horizon_hlc);
        f1.lease_horizon_hlc = 0;
        f1.cluster_epoch = f1
            .cluster_epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow {
                what: "cluster_epoch",
            })?;
        updated.ranges.schema_version = next_db_version;

        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, table_snap, next_db_version))
    }

    /// Durably records backfill progress (both overall [`BackfillCursor`] and per-range
    /// [`RangeBackfillProgress`]) while the element is `WriteOnly` (`AC-T1.14.5`, `safe-to-rerun`).
    pub fn record_backfill_cursor(
        &self,
        args: RecordBackfillCursorArgs,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let f1 = &mut updated.ranges.schema_f1;
        let table = f1
            .tables
            .get(&args.table_id)
            .ok_or_else(|| CatalogError::SchemaConflict {
                reason: format!("table {} is unknown in schema_f1", args.table_id),
            })?;
        if table.version != args.expected_version {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "table {} version {} != expected {}",
                    args.table_id, table.version, args.expected_version
                ),
            });
        }
        if table.state_of(args.element_id) != SchemaElementState::WriteOnly {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "element {} of table {} is {:?}, not WriteOnly",
                    args.element_id,
                    args.table_id,
                    table.state_of(args.element_id)
                ),
            });
        }
        let active = f1
            .active_jobs
            .get_mut(&(args.table_id, args.element_id))
            .ok_or_else(|| CatalogError::SchemaConflict {
                reason: format!(
                    "no active schema job on ({}, {})",
                    args.table_id, args.element_id
                ),
            })?;
        if active.job.job_id != args.job_id {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "schema job {} is fenced off by {}",
                    args.job_id, active.job.job_id
                ),
            });
        }
        if active.job.cursor != args.expected_cursor || active.job.goal != JobGoal::Add {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "backfill cursor conflict on ({}, {})",
                    args.table_id, args.element_id
                ),
            });
        }
        active.job.cursor = Some(args.next_cursor);
        if let Some((group, progress)) = args.range_progress {
            if !active.target_groups.contains(&group) {
                return Err(CatalogError::InvalidRange {
                    reason: format!(
                        "backfill cursor group {} is not in job target_groups",
                        group.0
                    ),
                });
            }
            active.range_cursors.insert(group, progress);
        }

        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Clears a failed/timed-out F1 online schema job from `active_jobs` (optionally restoring the
    /// element's F1 state to `restore_state`, e.g. `Public` when a `Drop` physical phase fails)
    /// and returns `(next_catalog, schema_version, lease_horizon_hlc, prior_lease_horizon_hlc)` so
    /// callers can propagate a fence-only `SetSchemaFence` to every group before returning `Err`
    /// (`safe-to-rerun`, `fail-safely`, `AC-T1.14.5`).
    pub fn abort_failed_schema_job(
        &self,
        database: &str,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        restore_state: Option<SchemaElementState>,
    ) -> Result<(Self, u64, u64, u64), CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let f1 = &mut updated.ranges.schema_f1;
        if let Some(active) = f1.active_jobs.get(&(table_id, element_id))
            && active.job.job_id == job_id
        {
            f1.active_jobs.remove(&(table_id, element_id));
            if let Some(table) = f1.tables.get_mut(&table_id) {
                match restore_state {
                    Some(SchemaElementState::Absent) => {
                        table.elements.retain(|e| e.element_id != element_id);
                        f1.element_specs.remove(&(table_id, element_id));
                    }
                    Some(state) => {
                        if let Some(elem) = table
                            .elements
                            .iter_mut()
                            .find(|e| e.element_id == element_id)
                        {
                            elem.state = state;
                        }
                    }
                    None => {}
                }
            }
        }
        let schema_version = updated.ranges.schema_version;
        let lease_horizon_hlc = updated.ranges.schema_f1.lease_horizon_hlc;
        let prior_lease_horizon_hlc = updated.ranges.schema_f1.prior_lease_horizon_hlc;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok((
            next,
            schema_version,
            lease_horizon_hlc,
            prior_lease_horizon_hlc,
        ))
    }

    /// Reverts an in-flight `Add` schema job (before `Public`) to `JobGoal::Revert(reason)` so
    /// F1 walks cleanly back through `DeleteOnly -> Absent` (`AC-T1.14.5`).
    pub fn abort_schema_job(
        &self,
        args: AbortSchemaJobArgs,
    ) -> Result<(Self, SchemaJob), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let f1 = &mut updated.ranges.schema_f1;
        let current = f1
            .tables
            .get(&args.table_id)
            .map_or(SchemaElementState::Absent, |t| t.state_of(args.element_id));
        let active = f1
            .active_jobs
            .get_mut(&(args.table_id, args.element_id))
            .ok_or_else(|| CatalogError::SchemaConflict {
                reason: format!(
                    "no active schema job on ({}, {})",
                    args.table_id, args.element_id
                ),
            })?;
        if active.job.job_id != args.job_id {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "schema job {} is fenced off by {}",
                    args.job_id, active.job.job_id
                ),
            });
        }
        match active.job.goal {
            JobGoal::Add if current != SchemaElementState::Public => {
                active.job.goal = JobGoal::Revert(args.reason);
            }
            JobGoal::Revert(_) => {}
            JobGoal::Add | JobGoal::Drop => {
                return Err(CatalogError::SchemaConflict {
                    reason: format!("cannot abort schema job in state {current:?}"),
                });
            }
        }
        let job = active.job;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, job))
    }

    /// Finishes an active F1 schema job once its element reaches `Public` or `Absent`
    /// (`AC-T1.14.5`), removing `Absent` elements cleanly.
    pub fn finish_schema_job(&self, args: FinishSchemaJobArgs) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let f1 = &mut updated.ranges.schema_f1;
        let table =
            f1.tables
                .get_mut(&args.table_id)
                .ok_or_else(|| CatalogError::SchemaConflict {
                    reason: format!("table {} is unknown in schema_f1", args.table_id),
                })?;
        if table.version != args.expected_version {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "table {} version {} != expected {}",
                    args.table_id, table.version, args.expected_version
                ),
            });
        }
        let active = f1
            .active_jobs
            .get(&(args.table_id, args.element_id))
            .ok_or_else(|| CatalogError::SchemaConflict {
                reason: format!(
                    "no active schema job on ({}, {})",
                    args.table_id, args.element_id
                ),
            })?;
        if active.job.job_id != args.job_id {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "schema job {} is fenced off by {}",
                    args.job_id, active.job.job_id
                ),
            });
        }
        let current = table.state_of(args.element_id);
        let expected_phase =
            next_phase(active.job.goal, current, active.job.cursor).map_err(|err| {
                CatalogError::SchemaConflict {
                    reason: err.to_string(),
                }
            })?;
        if current != args.state || expected_phase != SchemaJobPhase::Finish(args.state) {
            return Err(CatalogError::SchemaConflict {
                reason: format!(
                    "cannot finish schema job in state {current:?} (expected {:?})",
                    args.state
                ),
            });
        }
        f1.active_jobs.remove(&(args.table_id, args.element_id));
        if current == SchemaElementState::Absent {
            table.elements.retain(|e| e.element_id != args.element_id);
            f1.element_specs.remove(&(args.table_id, args.element_id));
        }

        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Registers durable metadata for a non-PK global `UNIQUE` secondary index (`W49-5b`)
    /// without bumping `schema_version` on unsplit databases.
    pub fn register_unique_index(
        &self,
        database: &str,
        spec: GlobalUniqueIndexSpec,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let key = format!("{}:{}", spec.table_name, spec.index_name);
        if row.ranges.schema_f1.unique_indexes.get(&key) == Some(&spec) {
            return Ok(self.clone());
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated.ranges.schema_f1.unique_indexes.insert(key, spec);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Removes durable metadata for one non-PK global `UNIQUE` secondary index (`W49-5b`).
    pub fn unregister_unique_index(
        &self,
        database: &str,
        table_name: &str,
        index_name: &str,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let key = format!("{table_name}:{index_name}");
        if !row.ranges.schema_f1.unique_indexes.contains_key(&key) {
            return Ok(self.clone());
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated.ranges.schema_f1.unique_indexes.remove(&key);
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Removes durable metadata for all global `UNIQUE` secondary indexes owned by `table_name`.
    pub fn unregister_table_unique_indexes(
        &self,
        database: &str,
        table_name: &str,
    ) -> Result<Self, CatalogError> {
        let Some(row) = self.databases.get(database) else {
            return Err(CatalogError::DoesNotExist {
                name: database.to_owned(),
            });
        };
        let has_any = row
            .ranges
            .schema_f1
            .unique_indexes
            .values()
            .any(|spec| spec.table_name.eq_ignore_ascii_case(table_name));
        if !has_any {
            return Ok(self.clone());
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        updated
            .ranges
            .schema_f1
            .unique_indexes
            .retain(|_, spec| !spec.table_name.eq_ignore_ascii_case(table_name));
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases
            .insert(database.to_owned(), Arc::new(updated));
        next.validate_ranges()?;
        Ok(next)
    }

    /// Grants an F1 schema lease on `(database, table_id)` expiring at `now_latest_hlc + term_ns`
    /// and raises the durable `lease_horizon_hlc` watermark (`AC-T1.14.5`).
    pub fn grant_schema_lease(
        &self,
        args: GrantSchemaLeaseArgs,
    ) -> Result<(Self, LeaseGrant), CatalogError> {
        let Some(row) = self.databases.get(&args.database) else {
            return Err(CatalogError::DoesNotExist {
                name: args.database,
            });
        };
        let expiry = args
            .now_latest_hlc
            .checked_add(args.term_ns)
            .filter(|e| *e != u64::MAX)
            .ok_or(CatalogError::Overflow {
                what: "lease_expiry_hlc",
            })?;
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let mut updated = (**row).clone();
        let db_version = updated.ranges.schema_version;
        let f1 = &mut updated.ranges.schema_f1;
        let table = f1
            .tables
            .entry(args.table_id)
            .or_insert_with(|| TableSchema {
                table_id: args.table_id,
                version: db_version,
                elements: Vec::new(),
                lease_horizon_hlc: f1.lease_horizon_hlc,
                prior_lease_horizon_hlc: f1.prior_lease_horizon_hlc,
            });
        table.lease_horizon_hlc = table.lease_horizon_hlc.max(expiry);
        let schema_snap = table.clone();
        f1.lease_horizon_hlc = f1.lease_horizon_hlc.max(expiry);
        let grant = LeaseGrant {
            lease: SchemaLease {
                table_id: args.table_id,
                version: schema_snap.version,
                lease_expiry_hlc: expiry,
            },
            schema: schema_snap,
        };

        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(args.database, Arc::new(updated));
        next.validate_ranges()?;
        Ok((next, grant))
    }

    /// Pure idempotent transition: `Creating { op } -> Ready` once the new group has elected and
    /// committed its first entry (`R48 §4.3`). Returns `None` if already `Ready` or superseded.
    #[must_use]
    pub fn finish_create(&self, name: &str, op: u64) -> Option<Self> {
        let row = self.databases.get(name)?;
        if row.state != (DatabaseState::Creating { op }) {
            return None;
        }
        let epoch = self.epoch.checked_add(1)?;
        let mut updated = (**row).clone();
        updated.state = DatabaseState::Ready;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.insert(name.to_owned(), Arc::new(updated));
        Some(next)
    }

    /// Pure idempotent rollback: `Creating { op } -> [*]` when opening a newly created group fails
    /// or times out without reaching `Ready`, preserving monotonic `next_group_id` / `next_db_oid`
    /// / `next_op` (`R48 §4.3`, `safe-to-rerun`).
    #[must_use]
    pub fn abort_create(&self, name: &str, op: u64) -> Option<Self> {
        let row = self.databases.get(name)?;
        if row.state != (DatabaseState::Creating { op }) {
            return None;
        }
        let epoch = self.epoch.checked_add(1)?;
        let mut next = self.clone();
        next.epoch = epoch;
        next.databases.remove(name);
        next.reserved_groups.retain(|_, res| res.database != name);
        Some(next)
    }

    /// Pure transition: `Ready -> Dropping { op, force }` (and `Creating -> Dropping { op, force: true }`
    /// when `WITH (FORCE)` is requested to clean up a stuck creation), enforcing `55006` (built-in
    /// `postgres`, session's current DB, or non-`Ready` DB without `FORCE`) and `3D000` /
    /// `IF EXISTS` notice (`R48 §4.3`).
    pub fn begin_drop(
        &self,
        name: &str,
        session_db: &str,
        missing_ok: bool,
        force: bool,
    ) -> Result<DropStart, CatalogError> {
        if name == POSTGRES_DB_NAME {
            return Err(CatalogError::ObjectInUse {
                message: format!("cannot drop the built-in \"{POSTGRES_DB_NAME}\" database"),
            });
        }
        if name == session_db {
            return Err(CatalogError::ObjectInUse {
                message: "cannot drop the currently open database".to_owned(),
            });
        }
        let Some(row) = self.databases.get(name) else {
            return if missing_ok {
                Ok(DropStart::MissingNotice {
                    name: name.to_owned(),
                })
            } else {
                Err(CatalogError::DoesNotExist {
                    name: name.to_owned(),
                })
            };
        };
        match row.state {
            DatabaseState::Ready => {}
            DatabaseState::Creating { .. } if force => {}
            DatabaseState::Creating { .. } | DatabaseState::Dropping { .. } => {
                return Err(CatalogError::ObjectInUse {
                    message: format!("database \"{name}\" is being accessed by other users"),
                });
            }
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "epoch" })?;
        let next_op = self
            .next_op
            .checked_add(1)
            .ok_or(CatalogError::Overflow { what: "op" })?;
        let op = self.next_op;
        let mut updated = (**row).clone();
        updated.state = DatabaseState::Dropping { op, force };
        let updated = Arc::new(updated);
        let mut next = self.clone();
        next.epoch = epoch;
        next.next_op = next_op;
        next.databases.insert(name.to_owned(), Arc::clone(&updated));
        next.drop_reports.insert(op, BTreeMap::new());
        Ok(DropStart::Started {
            next,
            row: updated,
            op,
        })
    }

    /// Records one member's [`DropMemberReport`] for `Dropping { op, .. }` and immediately advances
    /// the drop state machine whenever quorum + all currently live voters agree (`R48 §4.3`):
    /// - `InUse` while `force == false` -> reverts row to `Ready` (`55006`) and clears `op` reports;
    /// - All `live_voters` (`>= quorum`) reported `Clear` while `force == false` -> promotes to
    ///   `Dropping { op, force: true }` (drop confirmed; members now close & remove files/WAL);
    /// - All `live_voters` (`>= quorum`) reported `Removed` while `force == true` -> deletes row
    ///   (`Dropping -> [*]`) and clears `op` reports (never reusing `GroupId`!).
    #[must_use]
    pub fn record_drop_report(
        &self,
        name: &str,
        op: u64,
        node: NodeId,
        report: DropMemberReport,
        live_voters: &[NodeId],
        quorum: usize,
    ) -> Option<Self> {
        let row = self.databases.get(name)?;
        let DatabaseState::Dropping { op: row_op, force } = row.state else {
            return None;
        };
        if row_op != op {
            return None;
        }
        let mut next = self.clone();
        let mut changed = false;
        match (force, report) {
            (false, DropMemberReport::InUse { .. }) => {
                let mut reverted = (**row).clone();
                reverted.state = DatabaseState::Ready;
                next.databases.insert(name.to_owned(), Arc::new(reverted));
                next.drop_reports.remove(&op);
                next.epoch = next.epoch.checked_add(1)?;
                return Some(next);
            }
            (false, DropMemberReport::Clear) => {
                let entry = next.drop_reports.entry(op).or_default();
                if entry.get(&node) != Some(&DropMemberReport::Clear) {
                    entry.insert(node, DropMemberReport::Clear);
                    changed = true;
                }
            }
            (true, DropMemberReport::Removed) => {
                let entry = next.drop_reports.entry(op).or_default();
                if entry.get(&node) != Some(&DropMemberReport::Removed) {
                    entry.insert(node, DropMemberReport::Removed);
                    changed = true;
                }
            }
            // Stale report for an earlier/later stage: ignore cleanly.
            (false, DropMemberReport::Removed)
            | (true, DropMemberReport::Clear | DropMemberReport::InUse { .. }) => return None,
        }
        if next.try_advance_drop_in_place(name, op, force, live_voters, quorum) {
            changed = true;
        }
        if !changed {
            return None;
        }
        next.epoch = next.epoch.checked_add(1)?;
        Some(next)
    }

    /// Re-evaluates every in-flight `Dropping` database against an updated `live_voters` set
    /// (called by Group 1's leader when a peer disconnects so a downed member never stalls `DROP`).
    #[must_use]
    pub fn advance_drops_for_live_voters(
        &self,
        live_voters: &[NodeId],
        quorum: usize,
    ) -> Option<Self> {
        let dropping: Vec<(String, u64, bool)> = self
            .databases
            .iter()
            .filter_map(|(name, row)| match row.state {
                DatabaseState::Dropping { op, force } => Some((name.clone(), op, force)),
                DatabaseState::Creating { .. } | DatabaseState::Ready => None,
            })
            .collect();
        if dropping.is_empty() {
            return None;
        }
        let mut next = self.clone();
        let mut changed = false;
        for (name, op, force) in dropping {
            if next.try_advance_drop_in_place(&name, op, force, live_voters, quorum) {
                changed = true;
            }
        }
        if !changed {
            return None;
        }
        next.epoch = next.epoch.checked_add(1)?;
        Some(next)
    }

    fn try_advance_drop_in_place(
        &mut self,
        name: &str,
        op: u64,
        force: bool,
        live_voters: &[NodeId],
        quorum: usize,
    ) -> bool {
        if live_voters.len() < quorum || quorum == 0 {
            return false;
        }
        let expected = if force {
            DropMemberReport::Removed
        } else {
            DropMemberReport::Clear
        };
        let all_reported = self.drop_reports.get(&op).is_some_and(|reports| {
            live_voters
                .iter()
                .all(|voter| reports.get(voter) == Some(&expected))
        });
        if !all_reported {
            return false;
        }
        if !force {
            let Some(row) = self.databases.get(name) else {
                return false;
            };
            let mut promoted = (**row).clone();
            promoted.state = DatabaseState::Dropping { op, force: true };
            self.databases.insert(name.to_owned(), Arc::new(promoted));
            self.drop_reports.insert(op, BTreeMap::new());
        } else {
            self.databases.remove(name);
            self.drop_reports.remove(&op);
            self.reserved_groups.retain(|_, res| res.database != name);
        }
        true
    }

    /// Pure leader rebalancing transition updating `DatabaseRow::lead` across active databases
    /// using [`rebalance_database_leaders`] (`R48 §4.6`). Returns `None` when already balanced.
    #[must_use]
    pub fn rebalance_leaders(
        &self,
        all_voters: &[NodeId],
        live_voters: &[NodeId],
        control_leader: NodeId,
    ) -> Option<Self> {
        let changes = rebalance_database_leaders(self, all_voters, live_voters, control_leader);
        if changes.is_empty() {
            return None;
        }
        let epoch = self.epoch.checked_add(1)?;
        let mut next = self.clone();
        next.epoch = epoch;
        for row_arc in next.databases.values_mut() {
            if let Some(&new_lead) = changes.get(&row_arc.home)
                && row_arc.lead != new_lead
            {
                let mut updated = (**row_arc).clone();
                updated.lead = new_lead;
                *row_arc = Arc::new(updated);
            }
        }
        Some(next)
    }

    /// Resolves a client startup `(database, user)` pair (`R48 §4.2`):
    /// 1. Exact database-name match first;
    /// 2. Otherwise, if `database == user` (the libpq/protocol default when a client omits
    ///    `dbname`), fall back to `"postgres"`;
    /// 3. Otherwise refuse with `3D000` (`DoesNotExist`).
    ///
    /// A matched database in [`DatabaseState::Creating`] or [`DatabaseState::Dropping`] is refused
    /// with `57P03` (`CannotConnectNow`).
    pub fn resolve_login(
        &self,
        database: &str,
        user: &str,
    ) -> Result<Arc<DatabaseRow>, LoginRefusal> {
        let matched = self.databases.get(database).or_else(|| {
            if database == user {
                self.databases.get(POSTGRES_DB_NAME)
            } else {
                None
            }
        });
        let Some(row) = matched else {
            return Err(LoginRefusal::DoesNotExist {
                database: database.to_owned(),
            });
        };
        match row.state {
            DatabaseState::Ready => Ok(Arc::clone(row)),
            state @ (DatabaseState::Creating { .. } | DatabaseState::Dropping { .. }) => {
                Err(LoginRefusal::CannotConnectNow {
                    database: row.name.clone(),
                    state,
                })
            }
        }
    }

    /// Encodes this catalog snapshot with `postcard` for replicated storage or wire transport.
    pub fn encode(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_allocvec(self)
    }

    /// Decodes a `postcard`-encoded catalog snapshot.
    pub fn decode(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// Selects the initial preferred leader [`NodeId`] for a newly created database (`R48 §4.6`).
///
/// Accounts for `postgres` (`CONTROL_GROUP_ID`) at `control_leader` and every non-`Dropping` user
/// database at its current `row.lead`, returning the least-loaded live voter (lowest `NodeId` on
/// ties) so sequentially created databases spread evenly across all live voters immediately.
#[must_use]
pub fn choose_initial_lead(
    catalog: &PgCatalog,
    live_voters: &[NodeId],
    control_leader: NodeId,
) -> NodeId {
    let live_set: BTreeSet<NodeId> = live_voters.iter().copied().collect();
    if live_set.is_empty() {
        return control_leader;
    }
    let mut counts: BTreeMap<NodeId, usize> = live_set.iter().map(|&n| (n, 0usize)).collect();
    if let Some(slot) = counts.get_mut(&control_leader) {
        *slot = slot.saturating_add(1);
    }
    for row in catalog.databases.values() {
        if row.home == CONTROL_GROUP_ID || matches!(row.state, DatabaseState::Dropping { .. }) {
            continue;
        }
        if let Some(slot) = counts.get_mut(&row.lead) {
            *slot = slot.saturating_add(1);
        }
        if !row.is_home_only() {
            let mut counted_range_groups = BTreeSet::new();
            for tbl in row.ranges.tables.values() {
                for (group, _) in tbl.directory.groups() {
                    if group != row.home
                        && counted_range_groups.insert(group)
                        && let Some(lead) = tbl.leader_of(group)
                        && let Some(slot) = counts.get_mut(&lead)
                    {
                        *slot = slot.saturating_add(1);
                    }
                }
            }
        }
    }
    counts
        .into_iter()
        .min_by_key(|&(node, count)| (count, node))
        .map_or(control_leader, |(node, _)| node)
}

/// Pure sans-IO database leader rebalancer built directly on
/// [`crate::placement::shard_manager::rebalance`] (`R48 §4.6`, `CLAUDE.md §9`).
///
/// - Accounts for `postgres` (`CONTROL_GROUP_ID`) pinned at its actual current `control_leader`.
/// - Reassigns any non-`Dropping` user database whose `row.lead` is not in `live_voters` to the
///   least-loaded live voter.
/// - Runs [`crate::placement::shard_manager::rebalance`] with [`Capacity::unit_counts`] so leaders
///   spread evenly across all live voters (`2/2/2` for 6 DBs, `3/3/2` for 8 DBs), converge in
///   `<= N` moves, and never overshoot or oscillate.
///
/// Returns ONLY the `(GroupId -> new NodeId)` assignments that differ from each row's current
/// `lead` (empty when already balanced).
#[must_use]
pub fn rebalance_database_leaders(
    catalog: &PgCatalog,
    all_voters: &[NodeId],
    live_voters: &[NodeId],
    control_leader: NodeId,
) -> BTreeMap<GroupId, NodeId> {
    let live_set: BTreeSet<NodeId> = live_voters.iter().copied().collect();
    if live_set.is_empty() {
        return BTreeMap::new();
    }
    let live_sorted: Vec<NodeId> = live_set.iter().copied().collect();

    let mut all_nodes: BTreeSet<NodeId> = all_voters.iter().copied().collect();
    all_nodes.extend(live_set.iter().copied());
    all_nodes.insert(control_leader);

    let mut active_user: BTreeMap<GroupId, &DatabaseRow> = BTreeMap::new();
    for row in catalog.databases.values() {
        if row.home == CONTROL_GROUP_ID || matches!(row.state, DatabaseState::Dropping { .. }) {
            continue;
        }
        all_nodes.insert(row.lead);
        active_user.insert(row.home, row.as_ref());
    }

    let mut counts: BTreeMap<NodeId, usize> = live_set.iter().map(|&n| (n, 0usize)).collect();
    if let Some(slot) = counts.get_mut(&control_leader) {
        *slot = slot.saturating_add(1);
    }
    let mut assigned: BTreeMap<GroupId, NodeId> = BTreeMap::new();
    let mut dead_groups: Vec<GroupId> = Vec::new();
    for (&group, row) in &active_user {
        if live_set.contains(&row.lead) {
            assigned.insert(group, row.lead);
            if let Some(slot) = counts.get_mut(&row.lead) {
                *slot = slot.saturating_add(1);
            }
        } else {
            dead_groups.push(group);
        }
    }

    for group in dead_groups {
        let pick = counts
            .iter()
            .min_by_key(|&(&node, &count)| (count, node))
            .map_or(control_leader, |(&node, _)| node);
        assigned.insert(group, pick);
        if let Some(slot) = counts.get_mut(&pick) {
            *slot = slot.saturating_add(1);
        }
    }

    let unit_capacity = Capacity::unit_counts();
    let leader_usage = Usage {
        cpu_ns_per_s: 1,
        ..Usage::default()
    };
    let node_states: Vec<NodeState> = all_nodes
        .iter()
        .copied()
        .map(|node| NodeState {
            node,
            capacity: unit_capacity,
            domain: FailureDomain {
                region: 0,
                az: 0,
                rack: 0,
                host: node.0,
                switch_fate_id: 0,
            },
            live: live_set.contains(&node),
        })
        .collect();

    let mut group_states: Vec<GroupState> = Vec::with_capacity(assigned.len().saturating_add(1));
    if live_set.contains(&control_leader) {
        group_states.push(GroupState {
            group: CONTROL_GROUP_ID,
            leader: control_leader,
            voters: vec![control_leader],
            as_leader: leader_usage,
            as_follower: Usage::default(),
            bytes: 0,
            by_load: None,
        });
    }
    for (&group, &leader) in &assigned {
        group_states.push(GroupState {
            group,
            leader,
            voters: live_sorted.clone(),
            as_leader: leader_usage,
            as_follower: Usage::default(),
            bytes: 0,
            by_load: None,
        });
    }

    let policy = PlacementPolicy {
        level: DomainKind::Host,
        window: std::time::Duration::ZERO,
    };
    if let Ok(plan) = shard_rebalance(&node_states, &group_states, policy) {
        for action in plan.actions {
            if let RebalanceAction::TransferLeader { group, to, .. } = action
                && group != CONTROL_GROUP_ID
                && live_set.contains(&to)
            {
                assigned.insert(group, to);
            }
        }
    }

    let mut changes = BTreeMap::new();
    if live_set.contains(&control_leader)
        && let Some(ctrl_row) = catalog.row_by_group(CONTROL_GROUP_ID)
        && ctrl_row.lead != control_leader
    {
        changes.insert(CONTROL_GROUP_ID, control_leader);
    }
    for (&group, &target) in &assigned {
        if active_user
            .get(&group)
            .is_some_and(|row| row.lead != target)
        {
            changes.insert(group, target);
        }
    }
    changes
}

/// Internal CTE name injected after `refuse_reserved_amphora_names` when a query scans
/// `pg_catalog.pg_database`. Reserved under `__amphora_*` so user tables/CTEs cannot collide.
const PG_DATABASE_CTE: &str = "__amphora_pg_database";

/// Fast case-insensitive ASCII needle check so queries unrelated to `pg_database` /
/// `current_database()` skip AST rewriting in O(sql.len()) with zero allocations.
fn contains_ascii_ci(haystack: &str, needle_lower: &[u8]) -> bool {
    let h = haystack.as_bytes();
    let nlen = needle_lower.len();
    if nlen == 0 || h.len() < nlen {
        return false;
    }
    let last_start = h.len().saturating_sub(nlen);
    for start in 0..=last_start {
        if let Some(window) = h.get(start..start.saturating_add(nlen))
            && window
                .iter()
                .zip(needle_lower.iter())
                .all(|(a, b)| a.to_ascii_lowercase() == *b)
        {
            return true;
        }
    }
    false
}

/// Returns whether `sql` may reference `current_database()`, `pg_database`, or `psql \l` helpers
/// (including PostgreSQL `U&"..."` Unicode-escaped identifiers).
#[must_use]
pub fn may_need_catalog_rewrite(sql: &str) -> bool {
    contains_ascii_ci(sql, b"database")
        || contains_ascii_ci(sql, b"pg_get_userbyid")
        || contains_ascii_ci(sql, b"pg_encoding_to_char")
        || contains_ascii_ci(sql, b"u&")
}

/// Matches a 1-part (`name`) or 2-part (`pg_catalog.name`) function name in `FuncCall::funcname`.
fn pg_catalog_func_name<'a>(tree: &'a Tree, funcname: &[ParseNodeId]) -> Option<&'a str> {
    match funcname {
        [only] => match tree.get(*only).ok()? {
            Node::String(name) => Some(name.as_str()),
            _ => None,
        },
        [schema, name] => {
            let Node::String(schema_name) = tree.get(*schema).ok()? else {
                return None;
            };
            if schema_name != "pg_catalog" {
                return None;
            }
            match tree.get(*name).ok()? {
                Node::String(name) => Some(name.as_str()),
                _ => None,
            }
        }
        _ => None,
    }
}

fn is_plain_func(fc: &FuncCall, expected_args: usize) -> bool {
    fc.args.len() == expected_args
        && fc.agg_order.is_empty()
        && fc.agg_filter.is_none()
        && fc.over.is_none()
        && !fc.agg_within_group
        && !fc.agg_star
        && !fc.agg_distinct
        && !fc.func_variadic
}

struct QueryScope {
    parent: Option<usize>,
    pg_database_cte_in_scope: bool,
    pg_db_aliases: Vec<String>,
    other_aliases: Vec<String>,
    has_other_relations: bool,
}

impl QueryScope {
    fn root() -> Self {
        Self {
            parent: None,
            pg_database_cte_in_scope: false,
            pg_db_aliases: Vec::new(),
            other_aliases: Vec::new(),
            has_other_relations: false,
        }
    }

    fn child(parent: Option<usize>, pg_database_cte_in_scope: bool) -> Self {
        Self {
            parent,
            pg_database_cte_in_scope,
            pg_db_aliases: Vec::new(),
            other_aliases: Vec::new(),
            has_other_relations: false,
        }
    }
}

fn node_string(tree: &Tree, id: ParseNodeId) -> Option<&str> {
    match tree.get(id).ok()? {
        Node::String(s) => Some(s.as_str()),
        _ => None,
    }
}

/// Returns whether `col_id` is a `ColumnRef` naming `want_col` that resolves to a rewritten
/// `pg_catalog.pg_database` relation in `scopes[scope_idx]` (or an unshadowed outer scope).
fn column_ref_targets_pg_database(
    tree: &Tree,
    col_id: ParseNodeId,
    scopes: &[QueryScope],
    scope_idx: usize,
    want_col: &str,
) -> bool {
    let Ok(Node::ColumnRef { fields, .. }) = tree.get(col_id) else {
        return false;
    };
    match fields.as_slice() {
        [col] => {
            if node_string(tree, *col) != Some(want_col) {
                return false;
            }
            let mut cur = Some(scope_idx);
            while let Some(idx) = cur {
                let Some(scope) = scopes.get(idx) else {
                    return false;
                };
                if !scope.pg_db_aliases.is_empty() && !scope.has_other_relations {
                    return true;
                }
                if scope.has_other_relations || !scope.pg_db_aliases.is_empty() {
                    return false;
                }
                cur = scope.parent;
            }
            false
        }
        [rel, col] => {
            let (Some(rel), Some(col)) = (node_string(tree, *rel), node_string(tree, *col)) else {
                return false;
            };
            if col != want_col {
                return false;
            }
            let mut cur = Some(scope_idx);
            while let Some(idx) = cur {
                let Some(scope) = scopes.get(idx) else {
                    return false;
                };
                if scope.other_aliases.iter().any(|a| a == rel) {
                    return false;
                }
                if scope.pg_db_aliases.iter().any(|a| a == rel) {
                    return true;
                }
                cur = scope.parent;
            }
            false
        }
        [schema, rel, col] => {
            let (Some(schema), Some(rel), Some(col)) = (
                node_string(tree, *schema),
                node_string(tree, *rel),
                node_string(tree, *col),
            ) else {
                return false;
            };
            if schema != "pg_catalog" || rel != "pg_database" || col != want_col {
                return false;
            }
            let mut cur = Some(scope_idx);
            while let Some(idx) = cur {
                let Some(scope) = scopes.get(idx) else {
                    return false;
                };
                if scope.other_aliases.iter().any(|a| a == "pg_database") {
                    return false;
                }
                if scope.pg_db_aliases.iter().any(|a| a == "pg_database") {
                    return true;
                }
                cur = scope.parent;
            }
            false
        }
        _ => false,
    }
}

/// Returns whether `col_id` is a 3-part `ColumnRef` (`pg_catalog.pg_database.<col_or_star>`)
/// resolving to a rewritten unaliased `pg_catalog.pg_database` CTE alias in `scopes[scope_idx]`.
fn three_part_targets_pg_database(
    tree: &Tree,
    col_id: ParseNodeId,
    scopes: &[QueryScope],
    scope_idx: usize,
) -> bool {
    let Ok(Node::ColumnRef { fields, .. }) = tree.get(col_id) else {
        return false;
    };
    let [schema, rel, _] = fields.as_slice() else {
        return false;
    };
    if node_string(tree, *schema) != Some("pg_catalog")
        || node_string(tree, *rel) != Some("pg_database")
    {
        return false;
    }
    let mut cur = Some(scope_idx);
    while let Some(idx) = cur {
        let Some(scope) = scopes.get(idx) else {
            return false;
        };
        if scope.other_aliases.iter().any(|a| a == "pg_database") {
            return false;
        }
        if scope.pg_db_aliases.iter().any(|a| a == "pg_database") {
            return true;
        }
        cur = scope.parent;
    }
    false
}

fn push_cast_expr(
    tree: &mut Tree,
    arg: ParseNodeId,
    pg_type: &str,
) -> Result<ParseNodeId, TreeFault> {
    let type_name = push_type_name(tree, pg_type, false)?;
    tree.push(Node::TypeCast {
        arg: Some(arg),
        type_name: Some(type_name),
        location: -1,
    })
}

/// Evaluates `arg` strictly ONCE via `COALESCE((arg::<input_type>)::int8, <sentinel>::int8)` where
/// `sentinel` lies strictly outside the valid range of `input_type` (`-1` for `oid`, `2147483648`
/// for `int4`) so simple `CASE` preserves PostgreSQL 19 `STRICT` (`NULL -> NULL`) without
/// duplicating `arg` in the AST.
fn push_single_eval_int8_coalesce(
    tree: &mut Tree,
    arg: ParseNodeId,
    input_type: &str,
    null_sentinel: &str,
) -> Result<(ParseNodeId, ParseNodeId), TreeFault> {
    let typed_arg = push_cast_expr(tree, arg, input_type)?;
    let widened = push_cast_expr(tree, typed_arg, "int8")?;
    let sentinel = push_cast_const(
        tree,
        Some(Val::String(null_sentinel.to_owned())),
        "int8",
        false,
    )?;
    let coalesced = tree.push(Node::CoalesceExpr {
        args: vec![widened, sentinel],
        location: -1,
    })?;
    let sentinel_when_val = push_cast_const(
        tree,
        Some(Val::String(null_sentinel.to_owned())),
        "int8",
        false,
    )?;
    Ok((coalesced, sentinel_when_val))
}

fn push_type_name(
    tree: &mut Tree,
    pg_type: &str,
    is_array: bool,
) -> Result<ParseNodeId, TreeFault> {
    let ns = tree.push(Node::String("pg_catalog".to_owned()))?;
    let ty = tree.push(Node::String(pg_type.to_owned()))?;
    let array_bounds = if is_array {
        vec![tree.push(Node::Integer(-1))?]
    } else {
        Vec::new()
    };
    tree.push(Node::TypeName {
        names: vec![ns, ty],
        type_oid: 0,
        setof: false,
        pct_type: false,
        typmods: Vec::new(),
        typemod: -1,
        array_bounds,
        location: -1,
    })
}

fn push_cast_const(
    tree: &mut Tree,
    val: Option<Val>,
    pg_type: &str,
    is_array: bool,
) -> Result<ParseNodeId, TreeFault> {
    let arg = match val {
        Some(v) => tree.push(Node::AConst {
            val: v,
            location: -1,
        })?,
        None => tree.push(Node::NullConst { location: -1 })?,
    };
    let type_name = push_type_name(tree, pg_type, is_array)?;
    tree.push(Node::TypeCast {
        arg: Some(arg),
        type_name: Some(type_name),
        location: -1,
    })
}

fn push_col_ref(tree: &mut Tree, name: &str) -> Result<ParseNodeId, TreeFault> {
    let s = tree.push(Node::String(name.to_owned()))?;
    tree.push(Node::ColumnRef {
        fields: vec![s],
        location: -1,
    })
}

fn push_case_for_rows<F>(
    tree: &mut Tree,
    rows: &[&DatabaseRow],
    pg_type: &str,
    mut value_for: F,
) -> Result<ParseNodeId, TreeFault>
where
    F: FnMut(&DatabaseRow) -> Option<Val>,
{
    if rows.is_empty() {
        return push_cast_const(tree, None, pg_type, false);
    }
    if let [only] = rows {
        return push_cast_const(tree, value_for(only), pg_type, false);
    }
    let idx_col = push_col_ref(tree, "__i")?;
    let mut whens = Vec::with_capacity(rows.len());
    for (pos, row) in rows.iter().enumerate() {
        let ordinal = i32::try_from(pos.saturating_add(1)).unwrap_or(i32::MAX);
        let when_expr = tree.push(Node::AConst {
            val: Val::Integer(ordinal),
            location: -1,
        })?;
        let result = push_cast_const(tree, value_for(row), pg_type, false)?;
        whens.push(tree.push(Node::CaseWhen {
            expr: Some(when_expr),
            result: Some(result),
            location: -1,
        })?);
    }
    let defresult = push_cast_const(tree, None, pg_type, false)?;
    tree.push(Node::CaseExpr {
        arg: Some(idx_col),
        args: whens,
        defresult: Some(defresult),
        location: -1,
    })
}

fn push_target(
    tree: &mut Tree,
    col_name: &str,
    val: ParseNodeId,
) -> Result<ParseNodeId, TreeFault> {
    tree.push(Node::ResTarget {
        name: Some(col_name.to_owned()),
        indirection: Vec::new(),
        val: Some(val),
        location: -1,
    })
}

/// Builds the `__amphora_pg_database` CTE exposing PostgreSQL 19's 18 `pg_catalog.pg_database`
/// columns from `catalog`'s live snapshot (`R48 §4.6`).
fn build_pg_database_cte(tree: &mut Tree, catalog: &PgCatalog) -> Result<ParseNodeId, TreeFault> {
    let mut rows: Vec<&DatabaseRow> = catalog.databases.values().map(Arc::as_ref).collect();
    rows.sort_by_key(|row| row.oid);

    let oid_expr =
        push_case_for_rows(tree, &rows, "oid", |r| Some(Val::String(r.oid.to_string())))?;
    let datname_expr =
        push_case_for_rows(tree, &rows, "name", |r| Some(Val::String(r.name.clone())))?;
    let datdba_expr = push_case_for_rows(tree, &rows, "oid", |r| {
        Some(Val::String(r.owner_oid().to_string()))
    })?;
    let encoding_expr = push_cast_const(tree, Some(Val::Integer(PG_UTF8_ENCODING)), "int4", false)?;
    let datlocprovider_expr =
        push_cast_const(tree, Some(Val::String("c".to_owned())), "char", false)?;
    let datistemplate_expr = push_cast_const(tree, Some(Val::Boolean(false)), "bool", false)?;
    let datallowconn_expr = push_case_for_rows(tree, &rows, "bool", |r| {
        Some(Val::Boolean(r.allow_connections()))
    })?;
    let dathasloginevt_expr = push_cast_const(tree, Some(Val::Boolean(false)), "bool", false)?;
    let datconnlimit_expr =
        push_case_for_rows(tree, &rows, "int4", |r| Some(Val::Integer(r.conn_limit())))?;
    // `oid` is unsigned 32-bit like `xid` and natively formatted by `pg-analysis`/`engine`.
    let datfrozenxid_expr = push_cast_const(
        tree,
        Some(Val::String(FIRST_NORMAL_XID.to_string())),
        "oid",
        false,
    )?;
    let datminmxid_expr = push_cast_const(
        tree,
        Some(Val::String(FIRST_MULTI_XACT_ID.to_string())),
        "oid",
        false,
    )?;
    let dattablespace_expr = push_cast_const(
        tree,
        Some(Val::String(PG_DEFAULT_TABLESPACE_OID.to_string())),
        "oid",
        false,
    )?;
    let datcollate_expr = push_cast_const(tree, Some(Val::String("C".to_owned())), "text", false)?;
    let datctype_expr = push_cast_const(tree, Some(Val::String("C".to_owned())), "text", false)?;
    let datlocale_expr = push_cast_const(tree, None, "text", false)?;
    let daticurules_expr = push_cast_const(tree, None, "text", false)?;
    let datcollversion_expr = push_cast_const(tree, None, "text", false)?;
    let datacl_expr = push_cast_const(tree, None, "aclitem", true)?;

    let exprs = [
        oid_expr,
        datname_expr,
        datdba_expr,
        encoding_expr,
        datlocprovider_expr,
        datistemplate_expr,
        datallowconn_expr,
        dathasloginevt_expr,
        datconnlimit_expr,
        datfrozenxid_expr,
        datminmxid_expr,
        dattablespace_expr,
        datcollate_expr,
        datctype_expr,
        datlocale_expr,
        daticurules_expr,
        datcollversion_expr,
        datacl_expr,
    ];
    let mut target_list = Vec::with_capacity(PG_DATABASE_COLUMNS.len());
    for (col, expr) in PG_DATABASE_COLUMNS.iter().zip(exprs) {
        target_list.push(push_target(tree, col.name, expr)?);
    }

    let count = i32::try_from(rows.len()).unwrap_or(i32::MAX);
    let from_clause = if count == 1 {
        Vec::new()
    } else {
        let gs_ns = tree.push(Node::String("pg_catalog".to_owned()))?;
        let gs_name = tree.push(Node::String("generate_series".to_owned()))?;
        let start = tree.push(Node::AConst {
            val: Val::Integer(1),
            location: -1,
        })?;
        let stop = tree.push(Node::AConst {
            val: Val::Integer(count),
            location: -1,
        })?;
        let gs_call = tree.push(Node::FuncCall(Box::new(FuncCall {
            funcname: vec![gs_ns, gs_name],
            args: vec![start, stop],
            location: -1,
            ..FuncCall::default()
        })))?;
        let fn_pair = tree.push(Node::List(vec![Some(gs_call), None]))?;
        let col_i = tree.push(Node::String("__i".to_owned()))?;
        let alias = tree.push(Node::Alias {
            aliasname: "__s".to_owned(),
            colnames: vec![col_i],
        })?;
        let range_fn = tree.push(Node::RangeFunction {
            lateral: false,
            ordinality: false,
            is_rowsfrom: false,
            functions: vec![fn_pair],
            alias: Some(alias),
            coldeflist: Vec::new(),
        })?;
        vec![range_fn]
    };

    let cte_query = tree.push(Node::SelectStmt(Box::new(SelectStmt {
        target_list,
        from_clause,
        ..SelectStmt::default()
    })))?;
    tree.push(Node::CommonTableExpr {
        ctename: PG_DATABASE_CTE.to_owned(),
        aliascolnames: Vec::new(),
        ctematerialized: 0,
        ctequery: Some(cte_query),
        location: -1,
    })
}

fn build_owner_case(
    tree: &mut Tree,
    arg: ParseNodeId,
    catalog: &PgCatalog,
) -> Result<Node, TreeFault> {
    // Every `oid` widens to `0..=4294967295` in `int8` (`oidtoi8`), so `-1` is disjoint and
    // uniquely identifies `NULL` while evaluating `arg` strictly once.
    let (case_arg, null_sentinel) = push_single_eval_int8_coalesce(tree, arg, "oid", "-1")?;
    let mut owners: BTreeMap<u32, &str> = BTreeMap::new();
    owners.insert(BOOTSTRAP_SUPERUSER_OID, POSTGRES_DB_NAME);
    for row in catalog.databases.values() {
        owners.insert(row.owner_oid(), row.owner.as_str());
    }
    let mut whens = Vec::with_capacity(owners.len().saturating_add(1));
    let null_name = push_cast_const(tree, None, "name", false)?;
    whens.push(tree.push(Node::CaseWhen {
        expr: Some(null_sentinel),
        result: Some(null_name),
        location: -1,
    })?);
    for (oid, owner) in owners {
        let when_expr = push_cast_const(tree, Some(Val::String(oid.to_string())), "int8", false)?;
        let result = push_cast_const(tree, Some(Val::String(owner.to_owned())), "name", false)?;
        whens.push(tree.push(Node::CaseWhen {
            expr: Some(when_expr),
            result: Some(result),
            location: -1,
        })?);
    }
    let defresult = push_cast_const(tree, Some(Val::String("unknown".to_owned())), "name", false)?;
    Ok(Node::CaseExpr {
        arg: Some(case_arg),
        args: whens,
        defresult: Some(defresult),
        location: -1,
    })
}

fn build_encoding_case(tree: &mut Tree, arg: ParseNodeId) -> Result<Node, TreeFault> {
    // Every `int4` widens to `-2147483648..=2147483647` in `int8` (`int48`), so `2147483648`
    // (`i64::from(i32::MAX) + 1`) is disjoint and uniquely identifies `NULL` while evaluating
    // `arg` strictly once.
    let (case_arg, null_sentinel) =
        push_single_eval_int8_coalesce(tree, arg, "int4", "2147483648")?;
    let null_name = push_cast_const(tree, None, "name", false)?;
    let w_null = tree.push(Node::CaseWhen {
        expr: Some(null_sentinel),
        result: Some(null_name),
        location: -1,
    })?;
    let utf8_code = push_cast_const(
        tree,
        Some(Val::String(PG_UTF8_ENCODING.to_string())),
        "int8",
        false,
    )?;
    let utf8_name = push_cast_const(tree, Some(Val::String("UTF8".to_owned())), "name", false)?;
    let w1 = tree.push(Node::CaseWhen {
        expr: Some(utf8_code),
        result: Some(utf8_name),
        location: -1,
    })?;
    let ascii_code = push_cast_const(tree, Some(Val::String("0".to_owned())), "int8", false)?;
    let ascii_name = push_cast_const(
        tree,
        Some(Val::String("SQL_ASCII".to_owned())),
        "name",
        false,
    )?;
    let w2 = tree.push(Node::CaseWhen {
        expr: Some(ascii_code),
        result: Some(ascii_name),
        location: -1,
    })?;
    // PostgreSQL 19 `pg_encoding_to_char` returns `''` for unknown encoding IDs
    // (`vendor/postgres/src/test/regress/sql/opr_sanity.sql:528`) and `NULL` for `NULL` (`strict`).
    let defresult = push_cast_const(tree, Some(Val::String(String::new())), "name", false)?;
    Ok(Node::CaseExpr {
        arg: Some(case_arg),
        args: vec![w_null, w1, w2],
        defresult: Some(defresult),
        location: -1,
    })
}

/// Pushes direct non-query child `NodeId`s of `node` onto `stack` with `scope_idx` for flat
/// iterative traversal (`CLAUDE.md §11`).
fn push_expr_children(node: &Node, scope_idx: usize, stack: &mut Vec<(ParseNodeId, usize)>) {
    let mut push = |id: ParseNodeId| stack.push((id, scope_idx));
    match node {
        Node::RawStmt { stmt: Some(s), .. } => {
            push(*s);
        }
        Node::ReturningClause { options, exprs } => {
            for id in options {
                push(*id);
            }
            for id in exprs {
                push(*id);
            }
        }
        Node::List(items) => {
            for item in items.iter().flatten() {
                push(*item);
            }
        }
        Node::ResTarget {
            indirection, val, ..
        } => {
            for id in indirection {
                push(*id);
            }
            if let Some(v) = val {
                push(*v);
            }
        }
        Node::AExprOp { lexpr, rexpr, .. } | Node::AExpr { lexpr, rexpr, .. } => {
            if let Some(l) = lexpr {
                push(*l);
            }
            if let Some(r) = rexpr {
                push(*r);
            }
        }
        Node::WindowDef {
            partition_clause,
            order_clause,
            start_offset,
            end_offset,
            ..
        } => {
            for id in partition_clause {
                push(*id);
            }
            for id in order_clause {
                push(*id);
            }
            if let Some(s) = start_offset {
                push(*s);
            }
            if let Some(e) = end_offset {
                push(*e);
            }
        }
        Node::OnConflictClause {
            infer,
            target_list,
            where_clause,
            ..
        } => {
            if let Some(i) = infer {
                push(*i);
            }
            for id in target_list {
                push(*id);
            }
            if let Some(w) = where_clause {
                push(*w);
            }
        }
        Node::InferClause {
            index_elems,
            where_clause,
            ..
        } => {
            for id in index_elems {
                push(*id);
            }
            if let Some(w) = where_clause {
                push(*w);
            }
        }
        Node::BooleanTest { arg, .. } | Node::NullTest { arg, .. } | Node::TypeCast { arg, .. } => {
            if let Some(a) = arg {
                push(*a);
            }
        }
        Node::CaseExpr {
            arg,
            args,
            defresult,
            ..
        } => {
            if let Some(a) = arg {
                push(*a);
            }
            for id in args {
                push(*id);
            }
            if let Some(d) = defresult {
                push(*d);
            }
        }
        Node::CaseWhen { expr, result, .. } => {
            if let Some(e) = expr {
                push(*e);
            }
            if let Some(r) = result {
                push(*r);
            }
        }
        Node::CoalesceExpr { args, .. }
        | Node::MinMaxExpr { args, .. }
        | Node::RowExpr { args, .. }
        | Node::BoolExpr { args, .. } => {
            for id in args {
                push(*id);
            }
        }
        Node::AArrayExpr { elements, .. } => {
            for id in elements {
                push(*id);
            }
        }
        Node::SubLink {
            testexpr,
            subselect,
            ..
        } => {
            if let Some(t) = testexpr {
                push(*t);
            }
            if let Some(s) = subselect {
                push(*s);
            }
        }
        Node::FuncCall(fc) => {
            for id in &fc.args {
                push(*id);
            }
            for id in &fc.agg_order {
                push(*id);
            }
            if let Some(f) = fc.agg_filter {
                push(f);
            }
            if let Some(o) = fc.over {
                push(o);
            }
        }
        Node::JoinExpr {
            larg, rarg, quals, ..
        } => {
            if let Some(l) = larg {
                push(*l);
            }
            if let Some(r) = rarg {
                push(*r);
            }
            if let Some(q) = quals {
                push(*q);
            }
        }
        Node::RangeSubselect {
            subquery: Some(s), ..
        } => {
            push(*s);
        }
        Node::RangeFunction { functions, .. } => {
            for id in functions {
                push(*id);
            }
        }
        Node::SortBy { node: Some(n), .. } => {
            push(*n);
        }
        Node::CopyStmt {
            query,
            where_clause,
            ..
        } => {
            if let Some(q) = query {
                push(*q);
            }
            if let Some(w) = where_clause {
                push(*w);
            }
        }
        _ => {}
    }
}

fn alias_name_of(tree: &Tree, alias: Option<ParseNodeId>) -> Result<Option<String>, TreeFault> {
    let Some(alias_id) = alias else {
        return Ok(None);
    };
    match tree.get(alias_id)? {
        Node::Alias { aliasname, .. } => Ok(Some(aliasname.clone())),
        _ => Ok(None),
    }
}

fn record_target_relation(
    tree: &Tree,
    relation: Option<ParseNodeId>,
    scope: &mut QueryScope,
) -> Result<(), TreeFault> {
    let Some(rel_id) = relation else {
        return Ok(());
    };
    if let Node::RangeVar { relname, alias, .. } = tree.get(rel_id)? {
        let name = alias_name_of(tree, *alias)?.unwrap_or_else(|| relname.clone());
        scope.has_other_relations = true;
        scope.other_aliases.push(name);
    }
    Ok(())
}

/// Schedules CTE bodies in `with_clause` onto `stack` with exact PostgreSQL lexical CTE scoping,
/// returning whether `"pg_database"` is in scope as a CTE for the enclosing query body.
fn schedule_with_clause(
    tree: &Tree,
    with_clause: Option<ParseNodeId>,
    parent_cte_in_scope: bool,
    scopes: &mut Vec<QueryScope>,
    stack: &mut Vec<(ParseNodeId, usize)>,
) -> Result<bool, TreeFault> {
    let Some(with_id) = with_clause else {
        return Ok(parent_cte_in_scope);
    };
    let Node::WithClause {
        ctes, recursive, ..
    } = tree.get(with_id)?
    else {
        return Ok(parent_cte_in_scope);
    };
    let ctes = ctes.clone();
    let recursive = *recursive;
    let mut entries: Vec<(bool, Option<ParseNodeId>)> = Vec::with_capacity(ctes.len());
    let mut any_pg_db = false;
    for cte_id in ctes {
        if let Node::CommonTableExpr {
            ctename, ctequery, ..
        } = tree.get(cte_id)?
        {
            let is_pg_db = ctename == "pg_database";
            if is_pg_db {
                any_pg_db = true;
            }
            entries.push((is_pg_db, *ctequery));
        }
    }
    if recursive {
        let in_scope = parent_cte_in_scope || any_pg_db;
        for (_, ctequery) in entries {
            if let Some(q) = ctequery {
                let cte_scope_idx = scopes.len();
                scopes.push(QueryScope::child(None, in_scope));
                stack.push((q, cte_scope_idx));
            }
        }
        return Ok(in_scope);
    }
    let mut cur_in_scope = parent_cte_in_scope;
    for (is_pg_db, ctequery) in entries {
        if let Some(q) = ctequery {
            let cte_scope_idx = scopes.len();
            scopes.push(QueryScope::child(None, cur_in_scope));
            stack.push((q, cte_scope_idx));
        }
        if is_pg_db {
            cur_in_scope = true;
        }
    }
    Ok(cur_in_scope)
}

/// Scans immediate `FROM`/`USING` items of one query block, rewriting eligible `pg_database`
/// `RangeVar`s to `PG_DATABASE_CTE`, populating `scopes[body_scope_idx]`, and scheduling nested
/// join quals / subqueries / table functions onto `stack` once all relations in the block are known.
fn process_from_items(
    tree: &mut Tree,
    from_items: &[ParseNodeId],
    body_scope_idx: usize,
    scopes: &mut [QueryScope],
    shadows_pg_database: &impl Fn() -> bool,
    stack: &mut Vec<(ParseNodeId, usize)>,
    rewrote_pg_database: &mut bool,
) -> Result<(), TreeFault> {
    let body_cte_in_scope = scopes
        .get(body_scope_idx)
        .is_some_and(|s| s.pg_database_cte_in_scope);
    let mut from_stack: Vec<ParseNodeId> = from_items.iter().copied().rev().collect();
    let mut deferred_exprs: Vec<ParseNodeId> = Vec::new();

    while let Some(from_id) = from_stack.pop() {
        enum FromKind {
            RewritePgDb {
                effective_alias: String,
                needs_alias: bool,
            },
            OtherRel {
                alias_name: Option<String>,
            },
            Join {
                larg: Option<ParseNodeId>,
                rarg: Option<ParseNodeId>,
                quals: Option<ParseNodeId>,
            },
            Subselect {
                subquery: Option<ParseNodeId>,
                alias_name: Option<String>,
            },
            Function {
                functions: Vec<ParseNodeId>,
                alias_name: Option<String>,
            },
            OtherExpr,
        }
        let kind = match tree.get(from_id)? {
            Node::RangeVar {
                catalogname,
                schemaname,
                relname,
                alias,
                ..
            } => {
                let explicit_alias = alias_name_of(tree, *alias)?;
                let qualifies = catalogname.is_none()
                    && relname == "pg_database"
                    && match schemaname.as_deref() {
                        Some("pg_catalog") => true,
                        None => !body_cte_in_scope && !shadows_pg_database(),
                        Some(_) => false,
                    };
                if qualifies {
                    let needs_alias = explicit_alias.is_none();
                    let effective_alias =
                        explicit_alias.unwrap_or_else(|| "pg_database".to_owned());
                    FromKind::RewritePgDb {
                        effective_alias,
                        needs_alias,
                    }
                } else {
                    let alias_name = Some(explicit_alias.unwrap_or_else(|| relname.clone()));
                    FromKind::OtherRel { alias_name }
                }
            }
            Node::JoinExpr {
                larg, rarg, quals, ..
            } => FromKind::Join {
                larg: *larg,
                rarg: *rarg,
                quals: *quals,
            },
            Node::RangeSubselect {
                subquery, alias, ..
            } => {
                let subquery = *subquery;
                let alias_name = alias_name_of(tree, *alias)?;
                FromKind::Subselect {
                    subquery,
                    alias_name,
                }
            }
            Node::RangeFunction {
                functions, alias, ..
            } => {
                let functions = functions.clone();
                let alias_name = alias_name_of(tree, *alias)?;
                FromKind::Function {
                    functions,
                    alias_name,
                }
            }
            _ => FromKind::OtherExpr,
        };

        match kind {
            FromKind::RewritePgDb {
                effective_alias,
                needs_alias,
            } => {
                let new_alias = if needs_alias {
                    Some(tree.push(Node::Alias {
                        aliasname: "pg_database".to_owned(),
                        colnames: Vec::new(),
                    })?)
                } else {
                    None
                };
                if let Node::RangeVar {
                    schemaname,
                    relname,
                    alias,
                    ..
                } = tree.get_mut(from_id)?
                {
                    *schemaname = None;
                    *relname = PG_DATABASE_CTE.to_owned();
                    if let Some(a) = new_alias {
                        *alias = Some(a);
                    }
                }
                if let Some(scope) = scopes.get_mut(body_scope_idx) {
                    scope.pg_db_aliases.push(effective_alias);
                }
                *rewrote_pg_database = true;
            }
            FromKind::OtherRel { alias_name } => {
                if let Some(scope) = scopes.get_mut(body_scope_idx) {
                    scope.has_other_relations = true;
                    if let Some(name) = alias_name {
                        scope.other_aliases.push(name);
                    }
                }
            }
            FromKind::Join { larg, rarg, quals } => {
                if let Some(q) = quals {
                    deferred_exprs.push(q);
                }
                if let Some(r) = rarg {
                    from_stack.push(r);
                }
                if let Some(l) = larg {
                    from_stack.push(l);
                }
            }
            FromKind::Subselect {
                subquery,
                alias_name,
            } => {
                if let Some(scope) = scopes.get_mut(body_scope_idx) {
                    scope.has_other_relations = true;
                    if let Some(name) = alias_name {
                        scope.other_aliases.push(name);
                    }
                }
                if let Some(q) = subquery {
                    deferred_exprs.push(q);
                }
            }
            FromKind::Function {
                functions,
                alias_name,
            } => {
                if let Some(scope) = scopes.get_mut(body_scope_idx) {
                    scope.has_other_relations = true;
                    if let Some(name) = alias_name {
                        scope.other_aliases.push(name);
                    }
                }
                deferred_exprs.extend(functions);
            }
            FromKind::OtherExpr => {
                deferred_exprs.push(from_id);
            }
        }
    }

    for id in deferred_exprs {
        stack.push((id, body_scope_idx));
    }
    Ok(())
}

/// Rewrites `current_database()`, `pg_catalog.pg_database` scans, and `psql \l` helpers
/// (`pg_get_userbyid`, `pg_encoding_to_char`, `array_to_string(datacl, ...)`, legacy
/// `daticulocale`) in `tree` for statement `raw_stmt_id` against the session's bound database name
/// and the live [`PgCatalog`] snapshot (`R48 §4.6`).
///
/// Must run AFTER `refuse_reserved_amphora_names` so user queries cannot spoof `__amphora_*`.
pub fn rewrite_catalog_queries(
    sql: &str,
    tree: &mut Tree,
    raw_stmt_id: ParseNodeId,
    session_db: &str,
    catalog: &PgCatalog,
    shadows_pg_database: impl Fn() -> bool,
) -> Result<(), TreeFault> {
    if !may_need_catalog_rewrite(sql) {
        return Ok(());
    }
    let mut scopes = vec![QueryScope::root()];
    let mut stack = vec![(raw_stmt_id, 0usize)];
    let mut rewrote_pg_database = false;

    while let Some((id, scope_idx)) = stack.pop() {
        let parent_cte_in_scope = scopes
            .get(scope_idx)
            .is_some_and(|s| s.pg_database_cte_in_scope);

        // Handle query blocks with their own `WITH` / `FROM` / `USING` scopes first so CTE
        // shadowing and `pg_database` alias bindings are exact before inspecting expressions.
        enum QueryBlock {
            Select {
                with_clause: Option<ParseNodeId>,
                from_clause: Vec<ParseNodeId>,
                rest: Vec<ParseNodeId>,
            },
            Insert {
                with_clause: Option<ParseNodeId>,
                relation: Option<ParseNodeId>,
                rest: Vec<ParseNodeId>,
            },
            Update {
                with_clause: Option<ParseNodeId>,
                relation: Option<ParseNodeId>,
                from_clause: Vec<ParseNodeId>,
                rest: Vec<ParseNodeId>,
            },
            Delete {
                with_clause: Option<ParseNodeId>,
                relation: Option<ParseNodeId>,
                using_clause: Vec<ParseNodeId>,
                rest: Vec<ParseNodeId>,
            },
            Other,
        }
        let query_block = match tree.get(id)? {
            Node::SelectStmt(s) => {
                let mut rest = Vec::new();
                rest.extend(&s.distinct_clause);
                rest.extend(s.into_clause);
                rest.extend(&s.target_list);
                rest.extend(s.where_clause);
                rest.extend(&s.group_clause);
                rest.extend(s.having_clause);
                rest.extend(&s.window_clause);
                rest.extend(&s.values_lists);
                rest.extend(&s.sort_clause);
                rest.extend(s.limit_offset);
                rest.extend(s.limit_count);
                rest.extend(&s.locking_clause);
                rest.extend(s.larg);
                rest.extend(s.rarg);
                QueryBlock::Select {
                    with_clause: s.with_clause,
                    from_clause: s.from_clause.clone(),
                    rest,
                }
            }
            Node::InsertStmt {
                relation,
                cols,
                select_stmt,
                on_conflict_clause,
                returning_clause,
                with_clause,
                ..
            } => {
                let mut rest = Vec::new();
                rest.extend(cols);
                rest.extend(*select_stmt);
                rest.extend(*on_conflict_clause);
                rest.extend(*returning_clause);
                QueryBlock::Insert {
                    with_clause: *with_clause,
                    relation: *relation,
                    rest,
                }
            }
            Node::UpdateStmt {
                relation,
                target_list,
                where_clause,
                from_clause,
                returning_clause,
                with_clause,
            } => {
                let mut rest = Vec::new();
                rest.extend(target_list);
                rest.extend(*where_clause);
                rest.extend(*returning_clause);
                QueryBlock::Update {
                    with_clause: *with_clause,
                    relation: *relation,
                    from_clause: from_clause.clone(),
                    rest,
                }
            }
            Node::DeleteStmt {
                relation,
                using_clause,
                where_clause,
                returning_clause,
                with_clause,
            } => {
                let mut rest = Vec::new();
                rest.extend(*where_clause);
                rest.extend(*returning_clause);
                QueryBlock::Delete {
                    with_clause: *with_clause,
                    relation: *relation,
                    using_clause: using_clause.clone(),
                    rest,
                }
            }
            _ => QueryBlock::Other,
        };
        match query_block {
            QueryBlock::Select {
                with_clause,
                from_clause,
                rest,
            } => {
                let body_cte_in_scope = schedule_with_clause(
                    tree,
                    with_clause,
                    parent_cte_in_scope,
                    &mut scopes,
                    &mut stack,
                )?;
                let body_scope_idx = scopes.len();
                scopes.push(QueryScope::child(Some(scope_idx), body_cte_in_scope));
                process_from_items(
                    tree,
                    &from_clause,
                    body_scope_idx,
                    &mut scopes,
                    &shadows_pg_database,
                    &mut stack,
                    &mut rewrote_pg_database,
                )?;
                for child in rest {
                    stack.push((child, body_scope_idx));
                }
                continue;
            }
            QueryBlock::Insert {
                with_clause,
                relation,
                rest,
            } => {
                let body_cte_in_scope = schedule_with_clause(
                    tree,
                    with_clause,
                    parent_cte_in_scope,
                    &mut scopes,
                    &mut stack,
                )?;
                let body_scope_idx = scopes.len();
                let mut scope = QueryScope::child(Some(scope_idx), body_cte_in_scope);
                record_target_relation(tree, relation, &mut scope)?;
                scopes.push(scope);
                for child in rest {
                    stack.push((child, body_scope_idx));
                }
                continue;
            }
            QueryBlock::Update {
                with_clause,
                relation,
                from_clause,
                rest,
            } => {
                let body_cte_in_scope = schedule_with_clause(
                    tree,
                    with_clause,
                    parent_cte_in_scope,
                    &mut scopes,
                    &mut stack,
                )?;
                let body_scope_idx = scopes.len();
                let mut scope = QueryScope::child(Some(scope_idx), body_cte_in_scope);
                record_target_relation(tree, relation, &mut scope)?;
                scopes.push(scope);
                process_from_items(
                    tree,
                    &from_clause,
                    body_scope_idx,
                    &mut scopes,
                    &shadows_pg_database,
                    &mut stack,
                    &mut rewrote_pg_database,
                )?;
                for child in rest {
                    stack.push((child, body_scope_idx));
                }
                continue;
            }
            QueryBlock::Delete {
                with_clause,
                relation,
                using_clause,
                rest,
            } => {
                let body_cte_in_scope = schedule_with_clause(
                    tree,
                    with_clause,
                    parent_cte_in_scope,
                    &mut scopes,
                    &mut stack,
                )?;
                let body_scope_idx = scopes.len();
                let mut scope = QueryScope::child(Some(scope_idx), body_cte_in_scope);
                record_target_relation(tree, relation, &mut scope)?;
                scopes.push(scope);
                process_from_items(
                    tree,
                    &using_clause,
                    body_scope_idx,
                    &mut scopes,
                    &shadows_pg_database,
                    &mut stack,
                    &mut rewrote_pg_database,
                )?;
                for child in rest {
                    stack.push((child, body_scope_idx));
                }
                continue;
            }
            QueryBlock::Other => {}
        }

        // Preserve PostgreSQL default output column names on bare targets we rewrite.
        if let Node::ResTarget {
            name: None,
            val: Some(val_id),
            ..
        } = tree.get(id)?
        {
            let val_id = *val_id;
            let default_alias = match tree.get(val_id)? {
                Node::FuncCall(fc) => match pg_catalog_func_name(tree, &fc.funcname) {
                    Some("current_database") if is_plain_func(fc, 0) => Some("current_database"),
                    Some("pg_get_userbyid") if is_plain_func(fc, 1) => Some("pg_get_userbyid"),
                    Some("pg_encoding_to_char") if is_plain_func(fc, 1) => {
                        Some("pg_encoding_to_char")
                    }
                    Some("array_to_string")
                        if is_plain_func(fc, 2)
                            && fc.args.first().is_some_and(|a| {
                                column_ref_targets_pg_database(
                                    tree, *a, &scopes, scope_idx, "datacl",
                                )
                            }) =>
                    {
                        Some("array_to_string")
                    }
                    Some("array_length")
                        if is_plain_func(fc, 2)
                            && fc.args.first().is_some_and(|a| {
                                column_ref_targets_pg_database(
                                    tree, *a, &scopes, scope_idx, "datacl",
                                )
                            }) =>
                    {
                        Some("array_length")
                    }
                    _ => None,
                },
                Node::ColumnRef { .. }
                    if column_ref_targets_pg_database(
                        tree,
                        val_id,
                        &scopes,
                        scope_idx,
                        "daticulocale",
                    ) =>
                {
                    Some("daticulocale")
                }
                _ => None,
            };
            if let Some(alias) = default_alias
                && let Node::ResTarget { name, .. } = tree.get_mut(id)?
            {
                *name = Some(alias.to_owned());
            }
        }

        // Rewrite legacy psql 16 `daticulocale` strictly when referencing a rewritten `pg_database`.
        if column_ref_targets_pg_database(tree, id, &scopes, scope_idx, "daticulocale")
            && let Node::ColumnRef { fields, .. } = tree.get(id)?
            && let Some(&last_id) = fields.last()
            && let Node::String(col) = tree.get_mut(last_id)?
        {
            *col = "datlocale".to_owned();
        }

        // `process_from_items` rewrites `FROM pg_catalog.pg_database` into the unqualified CTE
        // alias `pg_database`; strip the leading `"pg_catalog"` qualifier from 3-part ColumnRefs
        // targeting that rewritten relation (`pg_catalog.pg_database.<col>` or `.*`).
        if three_part_targets_pg_database(tree, id, &scopes, scope_idx)
            && let Node::ColumnRef { fields, .. } = tree.get_mut(id)?
            && fields.len() == 3
        {
            fields.remove(0);
        }

        // Rewrite `current_database()` and `psql \l` catalog helper calls.
        let func_action = match tree.get(id)? {
            Node::FuncCall(fc) => match pg_catalog_func_name(tree, &fc.funcname) {
                Some("current_database") if is_plain_func(fc, 0) => Some((0u8, None)),
                Some("pg_get_userbyid") if is_plain_func(fc, 1) => {
                    Some((1u8, fc.args.first().copied()))
                }
                Some("pg_encoding_to_char") if is_plain_func(fc, 1) => {
                    Some((2u8, fc.args.first().copied()))
                }
                Some("array_to_string")
                    if is_plain_func(fc, 2)
                        && fc.args.first().is_some_and(|a| {
                            column_ref_targets_pg_database(tree, *a, &scopes, scope_idx, "datacl")
                        }) =>
                {
                    Some((3u8, None))
                }
                Some("array_length")
                    if is_plain_func(fc, 2)
                        && fc.args.first().is_some_and(|a| {
                            column_ref_targets_pg_database(tree, *a, &scopes, scope_idx, "datacl")
                        }) =>
                {
                    Some((4u8, None))
                }
                _ => None,
            },
            _ => None,
        };
        if let Some((kind, arg)) = func_action {
            match kind {
                0 => {
                    let arg_node = tree.push(Node::AConst {
                        val: Val::String(session_db.to_owned()),
                        location: -1,
                    })?;
                    let type_name = push_type_name(tree, "name", false)?;
                    *tree.get_mut(id)? = Node::TypeCast {
                        arg: Some(arg_node),
                        type_name: Some(type_name),
                        location: -1,
                    };
                }
                1 => {
                    if let Some(arg_id) = arg {
                        let case_node = build_owner_case(tree, arg_id, catalog)?;
                        *tree.get_mut(id)? = case_node;
                        stack.push((arg_id, scope_idx));
                    }
                }
                2 => {
                    if let Some(arg_id) = arg {
                        let case_node = build_encoding_case(tree, arg_id)?;
                        *tree.get_mut(id)? = case_node;
                        stack.push((arg_id, scope_idx));
                    }
                }
                3 => {
                    let null_node = tree.push(Node::NullConst { location: -1 })?;
                    let type_name = push_type_name(tree, "text", false)?;
                    *tree.get_mut(id)? = Node::TypeCast {
                        arg: Some(null_node),
                        type_name: Some(type_name),
                        location: -1,
                    };
                }
                4 => {
                    let null_node = tree.push(Node::NullConst { location: -1 })?;
                    let type_name = push_type_name(tree, "int4", false)?;
                    *tree.get_mut(id)? = Node::TypeCast {
                        arg: Some(null_node),
                        type_name: Some(type_name),
                        location: -1,
                    };
                }
                _ => {}
            }
            continue;
        }

        push_expr_children(tree.get(id)?, scope_idx, &mut stack);
    }

    if rewrote_pg_database {
        let cte_id = build_pg_database_cte(tree, catalog)?;
        let raw_top = match tree.get(raw_stmt_id)? {
            Node::RawStmt { stmt: Some(s), .. } => *s,
            _ => return Ok(()),
        };
        let target_stmt_id = match tree.get(raw_top)? {
            Node::CopyStmt { query: Some(q), .. } => *q,
            _ => raw_top,
        };
        let existing_with = match tree.get(target_stmt_id)? {
            Node::SelectStmt(s) => s.with_clause,
            Node::InsertStmt { with_clause, .. }
            | Node::UpdateStmt { with_clause, .. }
            | Node::DeleteStmt { with_clause, .. } => *with_clause,
            _ => None,
        };
        match existing_with {
            Some(with_id) => {
                if let Node::WithClause { ctes, .. } = tree.get_mut(with_id)? {
                    ctes.insert(0, cte_id);
                }
            }
            None => {
                let with_id = tree.push(Node::WithClause {
                    ctes: vec![cte_id],
                    recursive: false,
                    location: -1,
                })?;
                match tree.get_mut(target_stmt_id)? {
                    Node::SelectStmt(s) => s.with_clause = Some(with_id),
                    Node::InsertStmt { with_clause, .. }
                    | Node::UpdateStmt { with_clause, .. }
                    | Node::DeleteStmt { with_clause, .. } => *with_clause = Some(with_id),
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::wire::Severity;

    fn sample_row(
        oid: u32,
        name: &str,
        owner: &str,
        state: DatabaseState,
        group: u64,
    ) -> DatabaseRow {
        DatabaseRow {
            oid,
            name: name.to_owned(),
            owner: owner.to_owned(),
            state,
            home: GroupId(group),
            lead: NodeId(1),
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        }
    }

    #[test]
    fn w48a_1_catalog_resolve_login_exact_and_role_fallback() {
        let mut catalog = PgCatalog::initial(NodeId(1));
        catalog.databases.insert(
            "app".to_owned(),
            Arc::new(sample_row(16384, "app", "alice", DatabaseState::Ready, 2)),
        );

        let pg = catalog.resolve_login("postgres", "alice").unwrap();
        assert_eq!(pg.oid, POSTGRES_DB_OID);
        assert_eq!(pg.home, CONTROL_GROUP_ID);

        let app = catalog.resolve_login("app", "alice").unwrap();
        assert_eq!(app.oid, 16384);
        assert_eq!(app.home, GroupId(2));

        // Role-name default resolves to `postgres` when no database has the role's name.
        let fallback = catalog.resolve_login("alice", "alice").unwrap();
        assert_eq!(fallback.name, POSTGRES_DB_NAME);
        assert_eq!(fallback.home, CONTROL_GROUP_ID);

        // Creating a database matching the role's name moves default connections to it (`R48 §4.2`).
        catalog.databases.insert(
            "alice".to_owned(),
            Arc::new(sample_row(16385, "alice", "alice", DatabaseState::Ready, 3)),
        );
        let exact_role_db = catalog.resolve_login("alice", "alice").unwrap();
        assert_eq!(exact_role_db.name, "alice");
        assert_eq!(exact_role_db.oid, 16385);
        assert_eq!(exact_role_db.home, GroupId(3));
    }

    #[test]
    fn w48a_1_catalog_resolve_login_refuses_unknown_3d000_and_non_ready_57p03() {
        let mut catalog = PgCatalog::initial(NodeId(1));
        catalog.databases.insert(
            "making".to_owned(),
            Arc::new(sample_row(
                16384,
                "making",
                "alice",
                DatabaseState::Creating { op: 7 },
                2,
            )),
        );
        catalog.databases.insert(
            "leaving".to_owned(),
            Arc::new(sample_row(
                16385,
                "leaving",
                "alice",
                DatabaseState::Dropping { op: 8, force: true },
                3,
            )),
        );

        let unknown = catalog.resolve_login("no_such_db", "alice").unwrap_err();
        assert_eq!(
            unknown,
            LoginRefusal::DoesNotExist {
                database: "no_such_db".to_owned()
            }
        );
        let pg_err = unknown.to_pg_error();
        assert_eq!(pg_err.severity, Severity::Fatal);
        assert_eq!(pg_err.code, SqlState::INVALID_CATALOG_NAME);

        let creating = catalog.resolve_login("making", "alice").unwrap_err();
        assert_eq!(
            creating,
            LoginRefusal::CannotConnectNow {
                database: "making".to_owned(),
                state: DatabaseState::Creating { op: 7 },
            }
        );
        assert_eq!(creating.to_pg_error().severity, Severity::Fatal);
        assert_eq!(creating.to_pg_error().code, CANNOT_CONNECT_NOW);

        let dropping = catalog.resolve_login("leaving", "alice").unwrap_err();
        assert_eq!(
            dropping,
            LoginRefusal::CannotConnectNow {
                database: "leaving".to_owned(),
                state: DatabaseState::Dropping { op: 8, force: true },
            }
        );
        assert_eq!(dropping.to_pg_error().severity, Severity::Fatal);
        assert_eq!(dropping.to_pg_error().code, CANNOT_CONNECT_NOW);
    }

    #[test]
    fn w48a_1_catalog_and_range_map_round_trip_serialization() {
        let mut catalog = PgCatalog::initial(NodeId(2));
        catalog.epoch = 42;
        let mut split_ranges = RangeMap::default();
        split_ranges.tables.insert(
            16384,
            TableRanges {
                key: KeyMap::Ordered {
                    column: 1,
                    ty: KeyType::Int4,
                },
                directory: Directory::new(NodeId(2)),
                leads: BTreeMap::from([(GroupId(0), NodeId(2))]),
                epoch: TableRangeEpoch {
                    version: 3,
                    conf_version: 1,
                },
            },
        );
        catalog.databases.insert(
            "shop".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16384,
                name: "shop".to_owned(),
                owner: "alice".to_owned(),
                state: DatabaseState::Ready,
                home: GroupId(2),
                lead: NodeId(3),
                ranges: split_ranges,
                local_holders: BTreeSet::new(),
            }),
        );

        let bytes = catalog.encode().unwrap();
        let decoded = PgCatalog::decode(&bytes).unwrap();
        assert_eq!(decoded, catalog);
        assert!(decoded.databases["postgres"].ranges.is_empty());
        assert!(!decoded.databases["shop"].ranges.is_empty());
    }

    #[test]
    fn w48a_3_catalog_lifecycle_transitions_and_monotonic_group_ids() {
        let c0 = PgCatalog::initial(NodeId(1));
        assert_eq!(c0.group_count(), 1);
        assert_eq!(c0.next_group_id, FIRST_USER_GROUP_ID);

        // Create `app` -> allocates GroupId(2) in Creating state.
        let (c1, app) = c0
            .begin_create("app", "alice", NodeId(1), Some(41))
            .unwrap();
        assert_eq!(app.home, GroupId(2));
        assert_eq!(app.state, DatabaseState::Creating { op: 1 });
        assert_eq!(c1.next_group_id, 3);
        assert_eq!(c1.group_count(), 2);

        // Duplicate name -> 42P04.
        let dup = c1
            .begin_create("app", "alice", NodeId(1), Some(41))
            .unwrap_err();
        assert_eq!(dup.to_pg_error().code, DUPLICATE_DATABASE);

        // Capacity limit reached -> 53400.
        let full = c1
            .begin_create("cap", "alice", NodeId(1), Some(2))
            .unwrap_err();
        assert_eq!(full.to_pg_error().code, CONFIGURATION_LIMIT_EXCEEDED);

        // Finish create -> Ready (and idempotent on repeat).
        let c2 = c1.finish_create("app", 1).unwrap();
        assert_eq!(c2.databases["app"].state, DatabaseState::Ready);
        assert!(c2.finish_create("app", 1).is_none());

        // Drop guards: postgres, current session DB -> 55006; missing -> 3D000 or IF EXISTS notice.
        assert_eq!(
            c2.begin_drop("postgres", "postgres", false, false)
                .unwrap_err()
                .to_pg_error()
                .code,
            OBJECT_IN_USE
        );
        assert_eq!(
            c2.begin_drop("app", "app", false, false)
                .unwrap_err()
                .to_pg_error()
                .code,
            OBJECT_IN_USE
        );
        assert_eq!(
            c2.begin_drop("missing", "postgres", false, false)
                .unwrap_err()
                .to_pg_error()
                .code,
            SqlState::INVALID_CATALOG_NAME
        );
        assert_eq!(
            c2.begin_drop("missing", "postgres", true, false).unwrap(),
            DropStart::MissingNotice {
                name: "missing".to_owned()
            }
        );

        // Non-FORCE drop aborted by active session on node 2 -> reverts to Ready without deleting.
        let DropStart::Started { next: c3, op, .. } =
            c2.begin_drop("app", "postgres", false, false).unwrap()
        else {
            panic!("expected drop start");
        };
        let voters = [NodeId(1), NodeId(2), NodeId(3)];
        let c3a = c3
            .record_drop_report("app", op, NodeId(1), DropMemberReport::Clear, &voters, 2)
            .unwrap();
        let c3b = c3a
            .record_drop_report(
                "app",
                op,
                NodeId(2),
                DropMemberReport::InUse { sessions: 1 },
                &voters,
                2,
            )
            .unwrap();
        assert_eq!(c3b.databases["app"].state, DatabaseState::Ready);
        assert!(c3b.drop_reports.is_empty());

        // Drop succeeds with node 3 down (live voters [1, 2], quorum 2).
        let DropStart::Started { next: c4, op, .. } =
            c3b.begin_drop("app", "postgres", false, false).unwrap()
        else {
            panic!("expected drop start");
        };
        let live = [NodeId(1), NodeId(2)];
        let c4a = c4
            .record_drop_report("app", op, NodeId(1), DropMemberReport::Clear, &live, 2)
            .unwrap();
        let c4b = c4a
            .record_drop_report("app", op, NodeId(2), DropMemberReport::Clear, &live, 2)
            .unwrap();
        assert_eq!(
            c4b.databases["app"].state,
            DatabaseState::Dropping { op, force: true }
        );
        let c4c = c4b
            .record_drop_report("app", op, NodeId(1), DropMemberReport::Removed, &live, 2)
            .unwrap();
        let c4d = c4c
            .record_drop_report("app", op, NodeId(2), DropMemberReport::Removed, &live, 2)
            .unwrap();
        assert!(!c4d.databases.contains_key("app"));
        assert!(c4d.drop_reports.is_empty());

        // Recreating `app` NEVER reuses GroupId(2) -> allocates GroupId(3)!
        let (c5, app2) = c4d.begin_create("app", "bob", NodeId(1), Some(41)).unwrap();
        assert_eq!(app2.home, GroupId(3));
        assert_ne!(app2.oid, app.oid);
        assert_eq!(c5.next_group_id, 4);
    }

    fn count_leads_by_node(cat: &PgCatalog, voters: &[NodeId]) -> Vec<usize> {
        voters
            .iter()
            .map(|&n| {
                cat.databases
                    .values()
                    .filter(|r| !matches!(r.state, DatabaseState::Dropping { .. }) && r.lead == n)
                    .count()
            })
            .collect()
    }

    /// W48A-4 (`R48 §4.6`): pure sans-IO rebalancing across 1..=8 databases spreads leaders
    /// evenly across 3 voters (`2/2/2` at 6 DBs, `3/3/2` at 8 DBs), matches `choose_initial_lead`,
    /// converges in at most `N` changes from a skewed all-on-node-1 state, and never oscillates.
    #[test]
    fn w48a_4_rebalance_spreads_1_to_8_databases_evenly_and_never_oscillates() {
        let voters = [NodeId(1), NodeId(2), NodeId(3)];

        // 1. Sequential `choose_initial_lead` for 1..=8 databases keeps max - min <= 1 at every
        //    step and requires zero follow-up rebalance moves.
        let mut seq = PgCatalog::initial(NodeId(1));
        for total in 1..=8usize {
            if total > 1 {
                let name = format!("db{}", total - 1);
                let lead = choose_initial_lead(&seq, &voters, NodeId(1));
                let (created, row) = seq.begin_create(&name, "alice", lead, Some(41)).unwrap();
                let op = match row.state {
                    DatabaseState::Creating { op } => op,
                    _ => panic!("expected Creating"),
                };
                seq = created.finish_create(&name, op).unwrap();
            }
            let counts = count_leads_by_node(&seq, &voters);
            let max_c = *counts.iter().max().unwrap();
            let min_c = *counts.iter().min().unwrap();
            assert_eq!(counts.iter().sum::<usize>(), total);
            assert!(
                max_c - min_c <= 1,
                "sequential create unbalanced at {total} DBs: {counts:?}"
            );
            assert!(
                seq.rebalance_leaders(&voters, &voters, NodeId(1)).is_none(),
                "already-balanced {total} DBs must emit zero rebalance moves (no oscillation)"
            );
            if total == 6 {
                assert_eq!(counts, vec![2, 2, 2]);
            }
            if total == 8 {
                assert_eq!(counts, vec![3, 3, 2]);
            }
        }

        // 2. Skewed starting state (all 1..=8 DBs piled onto Node 1): one rebalance call
        //    converges in <= N changes and a second call emits zero changes (zero oscillation).
        for total in 1..=8usize {
            let mut skewed = PgCatalog::initial(NodeId(1));
            for i in 1..total {
                let name = format!("skew{i}");
                let (created, row) = skewed
                    .begin_create(&name, "alice", NodeId(1), Some(41))
                    .unwrap();
                let op = match row.state {
                    DatabaseState::Creating { op } => op,
                    _ => panic!("expected Creating"),
                };
                skewed = created.finish_create(&name, op).unwrap();
            }
            let changes = rebalance_database_leaders(&skewed, &voters, &voters, NodeId(1));
            assert!(
                changes.len() <= total,
                "must converge in <= {total} moves, got {}",
                changes.len()
            );
            let balanced = skewed
                .rebalance_leaders(&voters, &voters, NodeId(1))
                .unwrap_or(skewed);
            let counts = count_leads_by_node(&balanced, &voters);
            let max_c = *counts.iter().max().unwrap();
            let min_c = *counts.iter().min().unwrap();
            assert_eq!(counts.iter().sum::<usize>(), total);
            assert!(
                max_c - min_c <= 1,
                "skewed rebalance unbalanced at {total} DBs: {counts:?}"
            );
            if total == 6 {
                assert_eq!(counts, vec![2, 2, 2]);
            }
            if total == 8 {
                assert_eq!(counts, vec![3, 3, 2]);
            }
            assert!(
                balanced
                    .rebalance_leaders(&voters, &voters, NodeId(1))
                    .is_none(),
                "second rebalance at {total} DBs must be a strict no-op (zero oscillation)"
            );
        }
    }

    /// W48A-4 (`R48 §4.6`): killing a node reassigns its led databases cleanly to live voters
    /// (`[2, 2, 2] -> [0, 3, 3]` when Node 1 dies and Node 2 leads `postgres`), ignores `Dropping`
    /// rows, and rebalances back to `[2, 2, 2]` with zero oscillation when Node 1 rejoins.
    #[test]
    fn w48a_4_rebalance_reassigns_dead_leader_and_rebalances_on_rejoin() {
        let all = [NodeId(1), NodeId(2), NodeId(3)];
        let mut cat = PgCatalog::initial(NodeId(1));
        for i in 1..=5usize {
            let name = format!("db{i}");
            let lead = choose_initial_lead(&cat, &all, NodeId(1));
            let (created, row) = cat.begin_create(&name, "alice", lead, Some(41)).unwrap();
            let op = match row.state {
                DatabaseState::Creating { op } => op,
                _ => panic!("expected Creating"),
            };
            cat = created.finish_create(&name, op).unwrap();
        }
        assert_eq!(count_leads_by_node(&cat, &all), vec![2, 2, 2]);

        // Node 1 fails; `postgres` fails over to Node 2; live voters are `[2, 3]`.
        let degraded = cat
            .rebalance_leaders(&all, &[NodeId(2), NodeId(3)], NodeId(2))
            .expect("dead Node 1 leaders must be reassigned");
        assert_eq!(degraded.databases["postgres"].lead, NodeId(2));
        assert_eq!(count_leads_by_node(&degraded, &all), vec![0, 3, 3]);
        assert!(
            degraded
                .rebalance_leaders(&all, &[NodeId(2), NodeId(3)], NodeId(2))
                .is_none(),
            "degraded steady state must not oscillate"
        );

        // Node 1 rejoins (`live = [1, 2, 3]`, `postgres` still led by Node 2): rebalances back
        // to `[2, 2, 2]` in one pass while keeping `postgres` pinned at Node 2!
        let rejoined = degraded
            .rebalance_leaders(&all, &all, NodeId(2))
            .expect("rejoining Node 1 must trigger rebalance");
        assert_eq!(rejoined.databases["postgres"].lead, NodeId(2));
        assert_eq!(count_leads_by_node(&rejoined, &all), vec![2, 2, 2]);
        assert!(
            rejoined.rebalance_leaders(&all, &all, NodeId(2)).is_none(),
            "post-rejoin balanced state must not oscillate"
        );

        // `Dropping` databases are excluded from leader counts and never reassigned.
        let DropStart::Started { next: dropping, .. } = rejoined
            .begin_drop("db5", "postgres", false, false)
            .unwrap()
        else {
            panic!("expected drop start");
        };
        let dropping_lead_before = dropping.databases["db5"].lead;
        let after_drop_rebal = dropping
            .rebalance_leaders(&all, &[NodeId(2), NodeId(3)], NodeId(2))
            .unwrap_or(dropping.clone());
        assert_eq!(
            after_drop_rebal.databases["db5"].lead, dropping_lead_before,
            "Dropping database must not have its lead mutated"
        );
    }

    #[test]
    fn w48a_4b_abort_create_and_force_drop_on_creating_are_idempotent_and_monotonic() {
        let base = PgCatalog::initial(NodeId(1));
        let (creating, row) = base
            .begin_create("doomed", "alice", NodeId(1), None)
            .unwrap();
        let DatabaseState::Creating { op } = row.state else {
            panic!("expected Creating state");
        };

        // Non-FORCE drop of Creating refuses 55006; FORCE drop transitions Creating -> Dropping(force=true).
        assert!(matches!(
            creating.begin_drop("doomed", "postgres", false, false),
            Err(CatalogError::ObjectInUse { .. })
        ));
        let DropStart::Started {
            next: force_dropping,
            row: force_row,
            ..
        } = creating
            .begin_drop("doomed", "postgres", false, true)
            .unwrap()
        else {
            panic!("expected FORCE drop to start on Creating row");
        };
        assert!(matches!(
            force_row.state,
            DatabaseState::Dropping { force: true, .. }
        ));
        assert!(force_dropping.abort_create("doomed", op).is_none());

        // `abort_create` deletes the Creating row, advances epoch, preserves monotonic allocators,
        // and is idempotent on repeat or mismatched op.
        assert!(creating.abort_create("doomed", op + 1).is_none());
        let aborted = creating.abort_create("doomed", op).unwrap();
        assert!(!aborted.databases.contains_key("doomed"));
        assert_eq!(aborted.epoch, creating.epoch + 1);
        assert_eq!(aborted.next_group_id, creating.next_group_id);
        assert_eq!(aborted.next_db_oid, creating.next_db_oid);
        assert_eq!(aborted.next_op, creating.next_op);
        assert!(aborted.abort_create("doomed", op).is_none());

        // Re-creating the same name allocates a fresh monotonic GroupId and OID.
        let (_, recreated) = aborted
            .begin_create("doomed", "alice", NodeId(1), None)
            .unwrap();
        assert_eq!(recreated.home.0, row.home.0 + 1);
        assert_eq!(recreated.oid, row.oid + 1);
    }

    #[test]
    fn w48a_4b_three_part_pg_database_colref_and_single_eval_helpers() {
        let catalog = PgCatalog::initial(NodeId(1));

        // 3-part `pg_catalog.pg_database.<col>` and `.*` strip leading `"pg_catalog"`.
        let sql = "SELECT pg_catalog.pg_database.datname, pg_catalog.pg_database.daticulocale, pg_catalog.pg_database.* FROM pg_catalog.pg_database";
        let (mut tree, stmts) = amphora_pg_parser::gram::parse(sql.as_bytes()).unwrap();
        let raw_id = stmts[0];
        rewrite_catalog_queries(sql, &mut tree, raw_id, "postgres", &catalog, || false).unwrap();
        let rendered = tree.to_text(&[raw_id]).unwrap();
        assert!(
            !rendered.contains(":fields (\"pg_catalog\" \"pg_database\""),
            "3-part pg_catalog.pg_database ColumnRef must strip leading pg_catalog: {rendered}"
        );
        assert!(rendered.contains(":fields (\"pg_database\" \"datname\")"));
        assert!(rendered.contains(":fields (\"pg_database\" \"datlocale\")"));
        assert!(rendered.contains(":fields (\"pg_database\" {A_STAR})"));

        // Aliased `FROM pg_catalog.pg_database AS d` must NOT rewrite `pg_catalog.pg_database.datname`.
        let aliased_sql = "SELECT pg_catalog.pg_database.datname FROM pg_catalog.pg_database AS d";
        let (mut aliased_tree, aliased_stmts) =
            amphora_pg_parser::gram::parse(aliased_sql.as_bytes()).unwrap();
        let aliased_raw = aliased_stmts[0];
        rewrite_catalog_queries(
            aliased_sql,
            &mut aliased_tree,
            aliased_raw,
            "postgres",
            &catalog,
            || false,
        )
        .unwrap();
        let aliased_rendered = aliased_tree.to_text(&[aliased_raw]).unwrap();
        assert!(
            aliased_rendered.contains(":fields (\"pg_catalog\" \"pg_database\" \"datname\")"),
            "aliased pg_database must not rewrite invalid pg_catalog.pg_database.datname: {aliased_rendered}"
        );

        // `build_owner_case` and `build_encoding_case` must reference their argument expression
        // strictly ONCE in the rewritten AST (zero double-evaluation of volatile/expensive args).
        for helper_sql in [
            "SELECT pg_get_userbyid(volatile_probe_fn())",
            "SELECT pg_encoding_to_char(volatile_probe_fn())",
        ] {
            let (mut htree, hstmts) =
                amphora_pg_parser::gram::parse(helper_sql.as_bytes()).unwrap();
            let hraw = hstmts[0];
            rewrite_catalog_queries(helper_sql, &mut htree, hraw, "postgres", &catalog, || false)
                .unwrap();
            let hrendered = htree.to_text(&[hraw]).unwrap();
            assert_eq!(
                hrendered.matches("volatile_probe_fn").count(),
                1,
                "helper rewrite must evaluate argument strictly once: {hrendered}"
            );
        }
    }

    #[test]
    fn w48a_5b_unicode_escaped_catalog_identifier_is_rewritten() {
        let mut catalog = PgCatalog::initial(NodeId(1));
        let (next, _) = catalog
            .begin_create("unicode_app", "postgres", NodeId(1), None)
            .unwrap();
        catalog = next.finish_create("unicode_app", 1).unwrap();

        let pgdb_sql = r#"SELECT datname FROM U&"pg_d\0061tabase""#;
        assert!(
            may_need_catalog_rewrite(pgdb_sql),
            "U& Unicode-escaped pg_database identifier must pass pre-filter"
        );
        let (mut tree, stmts) = amphora_pg_parser::gram::parse(pgdb_sql.as_bytes()).unwrap();
        rewrite_catalog_queries(pgdb_sql, &mut tree, stmts[0], "postgres", &catalog, || {
            false
        })
        .unwrap();
        let rendered = tree.to_text(&stmts).unwrap();
        assert!(
            rendered.contains(PG_DATABASE_CTE),
            "U&\"pg_d\\0061tabase\" must rewrite to {PG_DATABASE_CTE}: {rendered}"
        );

        let curdb_sql = r#"SELECT u&"current_d\0061tabase"()"#;
        assert!(
            may_need_catalog_rewrite(curdb_sql),
            "lowercase u& Unicode-escaped current_database() must pass pre-filter"
        );
        let (mut ctree, cstmts) = amphora_pg_parser::gram::parse(curdb_sql.as_bytes()).unwrap();
        rewrite_catalog_queries(
            curdb_sql,
            &mut ctree,
            cstmts[0],
            "unicode_app",
            &catalog,
            || false,
        )
        .unwrap();
        let crendered = ctree.to_text(&cstmts).unwrap();
        assert!(
            crendered.contains("unicode_app"),
            "u&\"current_d\\0061tabase\"() must rewrite to session DB literal: {crendered}"
        );

        // Normal OLTP SQL without catalog names or Unicode escapes stays zero-overhead false.
        assert!(!may_need_catalog_rewrite("SELECT v FROM kv WHERE k = $1"));
    }

    #[test]
    fn w49_8b_b1_abort_failed_schema_job_clears_active_jobs_and_restores_public() {
        let mut cat = PgCatalog::initial(NodeId(1));
        let (next, _) = cat
            .begin_create("f1db", "postgres", NodeId(1), None)
            .unwrap();
        cat = next.finish_create("f1db", 1).unwrap();
        let spec = OnlineDdlSpec::DropColumn {
            table_name: "t_drop".to_owned(),
            column_name: "x".to_owned(),
        };
        let (cat, active) = cat
            .advance_schema_job(AdvanceSchemaJobArgs {
                database: "f1db".to_owned(),
                table_id: 16384,
                element_id: Some(1),
                kind: crate::schema_f1::SchemaElementKind::Column,
                goal: crate::schema_f1::JobGoal::Drop,
                spec,
                target_groups: vec![GroupId(2)],
            })
            .unwrap();
        let job = active.job;
        assert!(
            !cat.databases
                .get("f1db")
                .unwrap()
                .schema_f1()
                .active_jobs
                .is_empty()
        );
        let (cleaned, sv, _, _) = cat
            .abort_failed_schema_job(
                "f1db",
                16384,
                job.element_id,
                job.job_id,
                Some(SchemaElementState::Public),
            )
            .unwrap();
        let row = cleaned.databases.get("f1db").unwrap();
        assert!(row.schema_f1().active_jobs.is_empty());
        assert_eq!(row.schema_version(), sv);
        assert_eq!(
            row.schema_f1()
                .tables
                .get(&16384)
                .unwrap()
                .state_of(job.element_id),
            SchemaElementState::Public
        );
    }

    #[test]
    fn w49_8b_b3_escrow_prepare_reserves_unique_monotonic_epochs_and_blocks_races() {
        let mut cat = PgCatalog::initial(NodeId(1));
        let (next, _) = cat
            .begin_create("escdb", "postgres", NodeId(1), None)
            .unwrap();
        cat = next.finish_create("escdb", 1).unwrap();
        let key = EscrowKey {
            table_oid: 16384,
            pk_key: "1".to_owned(),
            col_name: "bal".to_owned(),
        };
        let mut holders = BTreeSet::new();
        holders.insert(GroupId(3));
        let mk_args = || ActivateEscrowGrantArgs {
            database: "escdb".to_owned(),
            key: key.clone(),
            table_name: "accts".to_owned(),
            pk_column: "id".to_owned(),
            pk_type_oid: 23,
            int_type: EscrowIntType::Int4,
            epoch: 0,
            owner_group: GroupId(2),
            holders: holders.clone(),
            eff_min: 0,
            eff_max: 1000,
            base_value: 500,
        };
        let (cat1, g1) = cat.begin_prepare_escrow_grant(mk_args()).unwrap();
        assert_eq!(g1.state, EscrowGrantState::Preparing);
        assert_eq!(g1.epoch, 1);
        // Second concurrent activator on the same key is rejected cleanly.
        assert!(cat1.begin_prepare_escrow_grant(mk_args()).is_err());
        // Aborting the preparation frees the key while keeping `escrow_next_epoch` monotonic!
        let cat2 = cat1
            .abort_prepare_escrow_grant("escdb", &key, g1.epoch)
            .unwrap()
            .unwrap();
        let (cat3, g2) = cat2.begin_prepare_escrow_grant(mk_args()).unwrap();
        assert_eq!(
            g2.epoch, 2,
            "next activation must receive strictly higher epoch"
        );
        let (cat4, active) = cat3
            .publish_active_escrow_grant("escdb", &key, g2.epoch)
            .unwrap()
            .unwrap();
        assert_eq!(active.state, EscrowGrantState::Active);
        assert_eq!(active.epoch, 2);
        // Stale abort of old epoch 1 cannot disturb Active(2).
        assert!(
            cat4.abort_prepare_escrow_grant("escdb", &key, 1)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn w49_8b_b4_draining_local_holder_blocks_new_writes_and_clears_on_remove() {
        let mut cat = PgCatalog::initial(NodeId(1));
        let (next, _) = cat
            .begin_create("locdb", "postgres", NodeId(1), None)
            .unwrap();
        cat = next.finish_create("locdb", 1).unwrap();
        let cat = cat.add_local_holder("locdb", GroupId(3), None).unwrap();
        let cat = cat
            .begin_drain_local_holder("locdb", GroupId(3))
            .unwrap()
            .unwrap();
        assert!(
            cat.databases
                .get("locdb")
                .unwrap()
                .ranges
                .draining_local_holders
                .contains(&GroupId(3))
        );
        assert!(cat.add_local_holder("locdb", GroupId(3), None).is_err());
        let cat = cat.remove_local_holder("locdb", GroupId(3)).unwrap();
        assert!(cat.databases.get("locdb").unwrap().is_home_only());
    }
}
