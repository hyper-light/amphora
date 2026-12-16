//! Pure sans-IO PostgreSQL database catalog (`R48 §4.1–4.2`, `CLAUDE.md §9`).
//!
//! `PgCatalog` captures the control group's committed database metadata as one immutable value per
//! change. Each [`DatabaseRow`] pairs its PostgreSQL catalog OID with its home Raft [`GroupId`]
//! (never conflated with the OID so a database can span multiple groups in Option B), its preferred
//! leader [`NodeId`], its lifecycle [`DatabaseState`], and an Option-B-ready [`RangeMap`] (empty
//! in Option A, meaning every table resides at `home`).

use std::collections::BTreeMap;
use std::sync::Arc;

use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::tree::{
    FuncCall, Node, NodeId as ParseNodeId, SelectStmt, Tree, TreeFault, Val,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::meta::RangeEpoch;
use crate::postgres::wire::{PgError, SqlState};
use crate::reshard::directory::Directory;
use crate::reshard::{GroupId, NodeId};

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

/// How a split table maps row keys to 64-bit directory positions (`R48 §5.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyMap {
    /// First key column in its native order where it fits 8 bytes.
    Ordered { column: u16, ty: KeyType },
    /// Hash of the key's columns (text, uuid, numeric, composite keys).
    Hashed { columns: Vec<u16> },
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

/// Range placement of one split PostgreSQL table (`R48 §5.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRanges {
    pub key: KeyMap,
    pub directory: Directory,
    pub epoch: TableRangeEpoch,
}

/// Where a database's rows live (`R48 §4.1`, `§5.2`).
///
/// Empty in Option A, meaning every table resides at the database's `home` group.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeMap {
    pub tables: BTreeMap<u32, TableRanges>,
}

impl RangeMap {
    /// Returns `true` when no table is split out of the database's home group.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

/// Explicit lifecycle state of a database in [`PgCatalog`] (`R48 §4.2–4.3`, `no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatabaseState {
    Creating { op: u64 },
    Ready,
    Dropping { op: u64, force: bool },
}

/// One database entry committed in the control group's [`PgCatalog`] (`R48 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseRow {
    pub oid: u32,
    pub name: String,
    pub owner: String,
    pub state: DatabaseState,
    pub home: GroupId,
    pub lead: NodeId,
    pub ranges: RangeMap,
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
        }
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

/// Immutable snapshot of all PostgreSQL databases committed by the control group (`R48 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgCatalog {
    pub epoch: u64,
    pub databases: BTreeMap<String, Arc<DatabaseRow>>,
}

#[derive(Serialize)]
struct PgCatalogWireRef<'a> {
    epoch: u64,
    databases: BTreeMap<&'a str, &'a DatabaseRow>,
}

#[derive(Deserialize)]
struct PgCatalogWireOwned {
    epoch: u64,
    databases: BTreeMap<String, DatabaseRow>,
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
            databases,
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
        Ok(Self {
            epoch: wire.epoch,
            databases,
        })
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
            databases,
        }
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

/// Returns whether `sql` may reference `current_database()`, `pg_database`, or `psql \l` helpers.
#[must_use]
pub fn may_need_catalog_rewrite(sql: &str) -> bool {
    contains_ascii_ci(sql, b"database")
        || contains_ascii_ci(sql, b"pg_get_userbyid")
        || contains_ascii_ci(sql, b"pg_encoding_to_char")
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

fn node_string<'a>(tree: &'a Tree, id: ParseNodeId) -> Option<&'a str> {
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

/// Builds `CASE WHEN <cast_arg> IS NULL THEN NULL::name ELSE <fallback>::name END` so
/// `pg_encoding_to_char` and `pg_get_userbyid` obey PostgreSQL 19 `STRICT` (`NULL -> NULL`).
fn push_strict_else(
    tree: &mut Tree,
    cast_arg: ParseNodeId,
    fallback: &str,
) -> Result<ParseNodeId, TreeFault> {
    let is_null = tree.push(Node::NullTest {
        arg: Some(cast_arg),
        nulltesttype: 0,
        argisrow: false,
        location: -1,
    })?;
    let null_name = push_cast_const(tree, None, "name", false)?;
    let null_when = tree.push(Node::CaseWhen {
        expr: Some(is_null),
        result: Some(null_name),
        location: -1,
    })?;
    let fallback_name =
        push_cast_const(tree, Some(Val::String(fallback.to_owned())), "name", false)?;
    tree.push(Node::CaseExpr {
        arg: None,
        args: vec![null_when],
        defresult: Some(fallback_name),
        location: -1,
    })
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
    let cast_arg = push_cast_expr(tree, arg, "oid")?;
    let mut owners: BTreeMap<u32, &str> = BTreeMap::new();
    owners.insert(BOOTSTRAP_SUPERUSER_OID, POSTGRES_DB_NAME);
    for row in catalog.databases.values() {
        owners.insert(row.owner_oid(), row.owner.as_str());
    }
    let mut whens = Vec::with_capacity(owners.len());
    for (oid, owner) in owners {
        let when_expr = push_cast_const(tree, Some(Val::String(oid.to_string())), "oid", false)?;
        let result = push_cast_const(tree, Some(Val::String(owner.to_owned())), "name", false)?;
        whens.push(tree.push(Node::CaseWhen {
            expr: Some(when_expr),
            result: Some(result),
            location: -1,
        })?);
    }
    let defresult = push_strict_else(tree, cast_arg, "unknown")?;
    Ok(Node::CaseExpr {
        arg: Some(cast_arg),
        args: whens,
        defresult: Some(defresult),
        location: -1,
    })
}

fn build_encoding_case(tree: &mut Tree, arg: ParseNodeId) -> Result<Node, TreeFault> {
    let cast_arg = push_cast_expr(tree, arg, "int4")?;
    let utf8_code = tree.push(Node::AConst {
        val: Val::Integer(PG_UTF8_ENCODING),
        location: -1,
    })?;
    let utf8_name = push_cast_const(tree, Some(Val::String("UTF8".to_owned())), "name", false)?;
    let w1 = tree.push(Node::CaseWhen {
        expr: Some(utf8_code),
        result: Some(utf8_name),
        location: -1,
    })?;
    let ascii_code = tree.push(Node::AConst {
        val: Val::Integer(0),
        location: -1,
    })?;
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
    let defresult = push_strict_else(tree, cast_arg, "")?;
    Ok(Node::CaseExpr {
        arg: Some(cast_arg),
        args: vec![w1, w2],
        defresult: Some(defresult),
        location: -1,
    })
}

/// Pushes direct non-query child `NodeId`s of `node` onto `stack` with `scope_idx` for flat
/// iterative traversal (`CLAUDE.md §11`).
fn push_expr_children(node: &Node, scope_idx: usize, stack: &mut Vec<(ParseNodeId, usize)>) {
    let mut push = |id: ParseNodeId| stack.push((id, scope_idx));
    match node {
        Node::RawStmt { stmt, .. } => {
            if let Some(s) = stmt {
                push(*s);
            }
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
        Node::RangeSubselect { subquery, .. } => {
            if let Some(s) = subquery {
                push(*s);
            }
        }
        Node::RangeFunction { functions, .. } => {
            for id in functions {
                push(*id);
            }
        }
        Node::SortBy { node, .. } => {
            if let Some(n) = node {
                push(*n);
            }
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
            }),
        );

        let bytes = catalog.encode().unwrap();
        let decoded = PgCatalog::decode(&bytes).unwrap();
        assert_eq!(decoded, catalog);
        assert!(decoded.databases["postgres"].ranges.is_empty());
        assert!(!decoded.databases["shop"].ranges.is_empty());
    }
}
