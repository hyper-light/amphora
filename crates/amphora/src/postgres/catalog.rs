//! Pure sans-IO PostgreSQL database catalog (`R48 §4.1–4.2`, `CLAUDE.md §9`).
//!
//! `PgCatalog` captures the control group's committed database metadata as one immutable value per
//! change. Each [`DatabaseRow`] pairs its PostgreSQL catalog OID with its home Raft [`GroupId`]
//! (never conflated with the OID so a database can span multiple groups in Option B), its preferred
//! leader [`NodeId`], its lifecycle [`DatabaseState`], and an Option-B-ready [`RangeMap`] (empty
//! in Option A, meaning every table resides at `home`).

use std::borrow::Cow;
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
    PgDatabaseColumn {
        name: "datfrozenxid",
        type_oid: type_oid::XID,
        not_null: true,
    },
    PgDatabaseColumn {
        name: "datminmxid",
        type_oid: type_oid::XID,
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
/// `pg_catalog.pg_database`.
const PG_DATABASE_CTE: &str = "__pg_cat_database";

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

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn is_clause_keyword(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "AS" | "WHERE"
            | "ORDER"
            | "GROUP"
            | "HAVING"
            | "LIMIT"
            | "OFFSET"
            | "JOIN"
            | "LEFT"
            | "RIGHT"
            | "INNER"
            | "OUTER"
            | "CROSS"
            | "FULL"
            | "NATURAL"
            | "ON"
            | "USING"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "FOR"
            | "FETCH"
            | "WINDOW"
            | "SET"
            | "VALUES"
    )
}

/// Inserts explicit `AS` before a bare table alias on `pg_database` (e.g. `psql \l`'s
/// `FROM pg_catalog.pg_database d` -> `FROM pg_catalog.pg_database AS d`), since
/// `amphora-pg-parser` currently ports `alias_clause: AS ColId` and not bare `ColId`.
///
/// Returns [`Cow::Borrowed`] with zero allocations for any query that does not mention
/// `pg_database`.
#[must_use]
pub fn normalize_pg_database_alias(sql: &str) -> Cow<'_, str> {
    if !contains_ascii_ci(sql, b"pg_database") {
        return Cow::Borrowed(sql);
    }
    let bytes = sql.as_bytes();
    let needle = b"pg_database";
    let nlen = needle.len();
    let mut out = String::new();
    let mut copied = 0usize;
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i = i.saturating_add(1);
            continue;
        }
        if in_double {
            if b == b'"' {
                in_double = false;
            }
            i = i.saturating_add(1);
            continue;
        }
        if b == b'\'' {
            in_single = true;
            i = i.saturating_add(1);
            continue;
        }
        if b == b'"' {
            in_double = true;
            i = i.saturating_add(1);
            continue;
        }
        let end = i.saturating_add(nlen);
        let prev_ok = i == 0
            || bytes
                .get(i.saturating_sub(1))
                .is_none_or(|p| !is_ident_cont(*p));
        let next_ok = bytes.get(end).is_none_or(|n| !is_ident_cont(*n));
        if prev_ok
            && next_ok
            && let Some(slice) = bytes.get(i..end)
            && slice
                .iter()
                .zip(needle.iter())
                .all(|(a, b)| a.to_ascii_lowercase() == *b)
        {
            let mut ws = end;
            while let Some(&c) = bytes.get(ws) {
                if c.is_ascii_whitespace() {
                    ws = ws.saturating_add(1);
                } else {
                    break;
                }
            }
            if ws > end
                && let Some(&first) = bytes.get(ws)
                && is_ident_start(first)
            {
                let mut wend = ws.saturating_add(1);
                while let Some(&c) = bytes.get(wend) {
                    if is_ident_cont(c) {
                        wend = wend.saturating_add(1);
                    } else {
                        break;
                    }
                }
                if let Some(word) = sql.get(ws..wend)
                    && !is_clause_keyword(word)
                {
                    if let Some(prefix) = sql.get(copied..ws) {
                        out.push_str(prefix);
                    }
                    out.push_str("AS ");
                    copied = ws;
                    i = wend;
                    continue;
                }
            }
            i = end;
            continue;
        }
        i = i.saturating_add(1);
    }
    if copied == 0 {
        Cow::Borrowed(sql)
    } else {
        if let Some(tail) = sql.get(copied..) {
            out.push_str(tail);
        }
        Cow::Owned(out)
    }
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

fn column_ref_last_name(tree: &Tree, id: ParseNodeId) -> Option<&str> {
    let Node::ColumnRef { fields, .. } = tree.get(id).ok()? else {
        return None;
    };
    let last = *fields.last()?;
    match tree.get(last).ok()? {
        Node::String(s) => Some(s.as_str()),
        _ => None,
    }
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

    let target_list = vec![
        push_target(tree, "oid", oid_expr)?,
        push_target(tree, "datname", datname_expr)?,
        push_target(tree, "datdba", datdba_expr)?,
        push_target(tree, "encoding", encoding_expr)?,
        push_target(tree, "datlocprovider", datlocprovider_expr)?,
        push_target(tree, "datistemplate", datistemplate_expr)?,
        push_target(tree, "datallowconn", datallowconn_expr)?,
        push_target(tree, "dathasloginevt", dathasloginevt_expr)?,
        push_target(tree, "datconnlimit", datconnlimit_expr)?,
        push_target(tree, "datfrozenxid", datfrozenxid_expr)?,
        push_target(tree, "datminmxid", datminmxid_expr)?,
        push_target(tree, "dattablespace", dattablespace_expr)?,
        push_target(tree, "datcollate", datcollate_expr)?,
        push_target(tree, "datctype", datctype_expr)?,
        push_target(tree, "datlocale", datlocale_expr)?,
        push_target(tree, "daticurules", daticurules_expr)?,
        push_target(tree, "datcollversion", datcollversion_expr)?,
        push_target(tree, "datacl", datacl_expr)?,
    ];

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
    let defresult = push_cast_const(tree, Some(Val::String("unknown".to_owned())), "name", false)?;
    Ok(Node::CaseExpr {
        arg: Some(arg),
        args: whens,
        defresult: Some(defresult),
        location: -1,
    })
}

fn build_encoding_case(tree: &mut Tree, arg: ParseNodeId) -> Result<Node, TreeFault> {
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
    let defresult = push_cast_const(tree, Some(Val::String("UTF8".to_owned())), "name", false)?;
    Ok(Node::CaseExpr {
        arg: Some(arg),
        args: vec![w1, w2],
        defresult: Some(defresult),
        location: -1,
    })
}

/// Pushes all direct child `NodeId`s of `node` onto `stack` for flat iterative traversal
/// (`CLAUDE.md §11`).
fn push_children(node: &Node, stack: &mut Vec<ParseNodeId>) {
    match node {
        Node::RawStmt { stmt, .. } => stack.extend(*stmt),
        Node::SelectStmt(s) => {
            stack.extend(&s.distinct_clause);
            stack.extend(s.into_clause);
            stack.extend(&s.target_list);
            stack.extend(&s.from_clause);
            stack.extend(s.where_clause);
            stack.extend(&s.group_clause);
            stack.extend(s.having_clause);
            stack.extend(&s.window_clause);
            stack.extend(&s.values_lists);
            stack.extend(&s.sort_clause);
            stack.extend(s.limit_offset);
            stack.extend(s.limit_count);
            stack.extend(&s.locking_clause);
            stack.extend(s.with_clause);
            stack.extend(s.larg);
            stack.extend(s.rarg);
        }
        Node::InsertStmt {
            cols,
            select_stmt,
            on_conflict_clause,
            returning_clause,
            with_clause,
            ..
        } => {
            stack.extend(cols);
            stack.extend(*select_stmt);
            stack.extend(*on_conflict_clause);
            stack.extend(*returning_clause);
            stack.extend(*with_clause);
        }
        Node::UpdateStmt {
            target_list,
            where_clause,
            from_clause,
            returning_clause,
            with_clause,
            ..
        } => {
            stack.extend(target_list);
            stack.extend(*where_clause);
            stack.extend(from_clause);
            stack.extend(*returning_clause);
            stack.extend(*with_clause);
        }
        Node::DeleteStmt {
            using_clause,
            where_clause,
            returning_clause,
            with_clause,
            ..
        } => {
            stack.extend(using_clause);
            stack.extend(*where_clause);
            stack.extend(*returning_clause);
            stack.extend(*with_clause);
        }
        Node::ReturningClause { options, exprs } => {
            stack.extend(options);
            stack.extend(exprs);
        }
        Node::List(items) => {
            for item in items.iter().flatten() {
                stack.push(*item);
            }
        }
        Node::ResTarget {
            indirection, val, ..
        } => {
            stack.extend(indirection);
            stack.extend(*val);
        }
        Node::AExprOp { lexpr, rexpr, .. } | Node::AExpr { lexpr, rexpr, .. } => {
            stack.extend(*lexpr);
            stack.extend(*rexpr);
        }
        Node::WithClause { ctes, .. } => stack.extend(ctes),
        Node::CommonTableExpr { ctequery, .. } => stack.extend(*ctequery),
        Node::WindowDef {
            partition_clause,
            order_clause,
            start_offset,
            end_offset,
            ..
        } => {
            stack.extend(partition_clause);
            stack.extend(order_clause);
            stack.extend(*start_offset);
            stack.extend(*end_offset);
        }
        Node::OnConflictClause {
            infer,
            target_list,
            where_clause,
            ..
        } => {
            stack.extend(*infer);
            stack.extend(target_list);
            stack.extend(*where_clause);
        }
        Node::InferClause {
            index_elems,
            where_clause,
            ..
        } => {
            stack.extend(index_elems);
            stack.extend(*where_clause);
        }
        Node::BooleanTest { arg, .. } | Node::NullTest { arg, .. } | Node::TypeCast { arg, .. } => {
            stack.extend(*arg)
        }
        Node::CaseExpr {
            arg,
            args,
            defresult,
            ..
        } => {
            stack.extend(*arg);
            stack.extend(args);
            stack.extend(*defresult);
        }
        Node::CaseWhen { expr, result, .. } => {
            stack.extend(*expr);
            stack.extend(*result);
        }
        Node::CoalesceExpr { args, .. }
        | Node::MinMaxExpr { args, .. }
        | Node::RowExpr { args, .. }
        | Node::BoolExpr { args, .. } => stack.extend(args),
        Node::AArrayExpr { elements, .. } => stack.extend(elements),
        Node::SubLink {
            testexpr,
            subselect,
            ..
        } => {
            stack.extend(*testexpr);
            stack.extend(*subselect);
        }
        Node::FuncCall(fc) => {
            stack.extend(&fc.args);
            stack.extend(&fc.agg_order);
            stack.extend(fc.agg_filter);
            stack.extend(fc.over);
        }
        Node::JoinExpr {
            larg, rarg, quals, ..
        } => {
            stack.extend(*larg);
            stack.extend(*rarg);
            stack.extend(*quals);
        }
        Node::RangeSubselect { subquery, .. } => stack.extend(*subquery),
        Node::RangeFunction { functions, .. } => stack.extend(functions),
        Node::SortBy { node, .. } => stack.extend(*node),
        Node::CopyStmt {
            query,
            where_clause,
            ..
        } => {
            stack.extend(*query);
            stack.extend(*where_clause);
        }
        _ => {}
    }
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
    let mentions_pg_database = contains_ascii_ci(sql, b"pg_database");
    let mut stack = vec![raw_stmt_id];
    let mut rewrote_pg_database = false;

    while let Some(id) = stack.pop() {
        // First preserve PostgreSQL default output column names on bare targets we rewrite.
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
                        if mentions_pg_database
                            && is_plain_func(fc, 2)
                            && fc.args.first().and_then(|a| column_ref_last_name(tree, *a))
                                == Some("datacl") =>
                    {
                        Some("array_to_string")
                    }
                    Some("array_length")
                        if mentions_pg_database
                            && is_plain_func(fc, 2)
                            && fc.args.first().and_then(|a| column_ref_last_name(tree, *a))
                                == Some("datacl") =>
                    {
                        Some("array_length")
                    }
                    _ => None,
                },
                Node::ColumnRef { .. }
                    if mentions_pg_database
                        && column_ref_last_name(tree, val_id) == Some("daticulocale") =>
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

        // Rewrite `RangeVar` targeting `pg_catalog.pg_database` (or unshadowed `pg_database`).
        let rewrite_range_var = match tree.get(id)? {
            Node::RangeVar {
                catalogname: None,
                schemaname,
                relname,
                alias,
                ..
            } if relname == "pg_database" => {
                let qualifies = match schemaname.as_deref() {
                    Some("pg_catalog") => true,
                    None => !shadows_pg_database(),
                    Some(_) => false,
                };
                if qualifies {
                    Some(alias.is_none())
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(needs_alias) = rewrite_range_var {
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
            } = tree.get_mut(id)?
            {
                *schemaname = None;
                *relname = PG_DATABASE_CTE.to_owned();
                if let Some(a) = new_alias {
                    *alias = Some(a);
                }
            }
            rewrote_pg_database = true;
            continue;
        }

        // Rewrite legacy psql 16 `daticulocale` column reference on `pg_database` queries.
        if mentions_pg_database
            && let Node::ColumnRef { fields, .. } = tree.get(id)?
            && let Some(&last_id) = fields.last()
            && matches!(tree.get(last_id)?, Node::String(s) if s == "daticulocale")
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
                    if mentions_pg_database
                        && is_plain_func(fc, 2)
                        && fc.args.first().and_then(|a| column_ref_last_name(tree, *a))
                            == Some("datacl") =>
                {
                    Some((3u8, None))
                }
                Some("array_length")
                    if mentions_pg_database
                        && is_plain_func(fc, 2)
                        && fc.args.first().and_then(|a| column_ref_last_name(tree, *a))
                            == Some("datacl") =>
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
                        stack.push(arg_id);
                    }
                }
                2 => {
                    if let Some(arg_id) = arg {
                        let case_node = build_encoding_case(tree, arg_id)?;
                        *tree.get_mut(id)? = case_node;
                        stack.push(arg_id);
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

        push_children(tree.get(id)?, &mut stack);
    }

    if rewrote_pg_database {
        let cte_id = build_pg_database_cte(tree, catalog)?;
        let top_stmt_id = match tree.get(raw_stmt_id)? {
            Node::RawStmt { stmt: Some(s), .. } => *s,
            _ => return Ok(()),
        };
        let existing_with = match tree.get(top_stmt_id)? {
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
                match tree.get_mut(top_stmt_id)? {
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
