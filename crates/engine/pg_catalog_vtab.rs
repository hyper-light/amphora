//! `pg_catalog`'s relations as the PostgreSQL dialect serves them (Amphora's
//! docs/design/postgres.md section 9): PostgreSQL 19's built-in rows (`amphora-pg-catalog`), and
//! rows derived at each scan from the tables' stored definitions, never copied.
//!
//! A user table's rows are PostgreSQL's own rows for its catalogs, as bootstrap wrote them, with the
//! table's facts in place of the catalog's: its OID, name, schema and columns.

use crate::dialect::postgres::{split_stored, type_modifier};
use crate::schema::BTreeTable;
use crate::sync::Arc;
use crate::sync::RwLock;
use crate::translate::collate::CollationSeq;
use crate::vtab::{InternalVirtualTable, InternalVirtualTableCursor};
use crate::{Connection, LimboError, Result, Value};
use amphora_engine_ext::{
    ConstraintInfo, ConstraintOp, ConstraintUsage, IndexInfo, OrderByInfo, ResultCode,
};
use amphora_pg_catalog::data::{
    PG_ATTRIBUTE, PG_CLASS, PG_INHERITS, PG_NAMESPACE, PG_PARTITIONED_TABLE, PG_TYPE,
};
use amphora_pg_catalog::{Catalog, Datum};
use std::cmp::Ordering;

/// The `pg_catalog` relations served so far.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgCatalog {
    Namespace,
    Type,
    Class,
    Attribute,
    /// Empty: there are no partitions yet, nor inheritance.
    PartitionedTable,
    Inherits,
}

impl PgCatalog {
    pub const ALL: [Self; 6] = [
        Self::Namespace,
        Self::Type,
        Self::Class,
        Self::Attribute,
        Self::PartitionedTable,
        Self::Inherits,
    ];

    fn catalog(self) -> &'static Catalog {
        match self {
            Self::Namespace => &PG_NAMESPACE,
            Self::Type => &PG_TYPE,
            Self::Class => &PG_CLASS,
            Self::Attribute => &PG_ATTRIBUTE,
            Self::PartitionedTable => &PG_PARTITIONED_TABLE,
            Self::Inherits => &PG_INHERITS,
        }
    }

    /// The columns an equality is looked up by, each with the rows one value can match: the keys
    /// of PostgreSQL's unique catalog indexes (src/include/catalog/pg_namespace.h, pg_type.h,
    /// pg_class.h). `oid` is unique; `relname` is unique within a namespace, so it matches at most
    /// one row per namespace.
    fn lookup_columns(self) -> impl Iterator<Item = (usize, usize)> {
        let catalog = self.catalog();
        let unique = |name: &str| catalog.column(name).map(|at| (at, 1));
        let oid = match self {
            Self::Namespace | Self::Type | Self::Class => unique("oid"),
            Self::Attribute | Self::PartitionedTable | Self::Inherits => None,
        };
        let name = match self {
            Self::Namespace => unique("nspname"),
            Self::Class => catalog
                .column("relname")
                .map(|at| (at, PG_NAMESPACE.rows.len())),
            Self::Type | Self::Attribute | Self::PartitionedTable | Self::Inherits => None,
        };
        oid.into_iter().chain(name)
    }
}

/// How a scan finds its rows, as `best_index` chose and `filter` is told (`idx_num`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probe {
    /// Every row.
    Scan,
    /// The rows whose column `column` may equal the scan's one argument.
    Equal { column: usize },
}

impl Probe {
    fn idx_num(self) -> std::result::Result<i32, ResultCode> {
        match self {
            Self::Scan => Ok(0),
            Self::Equal { column } => column
                .checked_add(1)
                .and_then(|n| i32::try_from(n).ok())
                .ok_or(ResultCode::Error),
        }
    }

    fn from_idx_num(idx_num: i32) -> Result<Self> {
        match usize::try_from(idx_num) {
            Ok(0) => Ok(Self::Scan),
            Ok(n) => Ok(Self::Equal {
                column: n.checked_sub(1).ok_or(LimboError::IntegerOverflow)?,
            }),
            Err(_) => Err(LimboError::InternalError(format!(
                "pg_catalog: no scan numbered {idx_num}"
            ))),
        }
    }
}

/// The value an equality looks up, as far as a row can be passed over without comparing it the
/// way the statement does. The planner only marks a `pg_catalog` equality usable when the
/// comparison uses the column's `BINARY` collation, and the statement still tests every row the
/// scan returns (`omit: false`). As defense-in-depth, text filtering keeps any row that could
/// match under `BINARY`, `RTRIM`, or NUL-terminated ASCII `NOCASE` (`CollationSeq::NoCase`), and
/// passes over rows only where none of those comparisons could keep them.
#[derive(Debug)]
enum Key<'a> {
    Integer(i64),
    Text(&'a str),
}

impl<'a> Key<'a> {
    fn of(value: &'a Value) -> Option<Self> {
        match value {
            Value::Numeric(crate::Numeric::Integer(i)) => Some(Self::Integer(*i)),
            Value::Text(t) => Some(Self::Text(t.as_str())),
            _ => None,
        }
    }

    fn texts_may_match(a: &str, b: &str) -> bool {
        CollationSeq::NoCase.compare_strings(a, b) == Ordering::Equal
            || CollationSeq::Rtrim.compare_strings(a, b) == Ordering::Equal
            || a.trim_end_matches(' ')
                .eq_ignore_ascii_case(b.trim_end_matches(' '))
    }

    /// Whether a built-in row's `datum` may equal the key: what is not compared is kept.
    fn may_match_datum(&self, datum: &Datum) -> bool {
        match (self, *datum) {
            (Self::Integer(k), Datum::Oid(v) | Datum::Xid(v)) => *k == i64::from(v),
            (Self::Integer(k), Datum::Int2(v)) => *k == i64::from(v),
            (Self::Integer(k), Datum::Int4(v)) => *k == i64::from(v),
            (Self::Integer(k), Datum::Bool(v)) => *k == i64::from(v),
            (Self::Text(k), Datum::Name(v) | Datum::Text(v)) => Self::texts_may_match(k, v),
            _ => true,
        }
    }

    /// Whether a derived row's `value` may equal the key: what is not compared is kept.
    fn may_match_value(&self, value: Option<&Value>) -> bool {
        match (self, value) {
            (Self::Integer(k), Some(Value::Numeric(crate::Numeric::Integer(v)))) => k == v,
            (Self::Text(k), Some(Value::Text(v))) => Self::texts_may_match(k, v.as_str()),
            _ => true,
        }
    }
}

#[derive(Debug)]
pub struct PgCatalogTable(PgCatalog);

impl PgCatalogTable {
    pub fn new(catalog: PgCatalog) -> Self {
        Self(catalog)
    }
}

/// The storage class a column of PostgreSQL type `oid` takes (section 5); none for the types no
/// built-in row holds a value of (arrays, `pg_node_tree`), so nothing converts them.
fn storage_class(oid: u32) -> &'static str {
    match oid {
        // bool, int8, int2, int4, regproc, oid, xid, cid
        16 | 20 | 21 | 23 | 24 | 26 | 28 | 29 => " INTEGER",
        // float4, float8
        700 | 701 => " REAL",
        // "char", name, text
        18 | 19 | 25 => " TEXT",
        _ => "",
    }
}

impl InternalVirtualTable for PgCatalogTable {
    fn name(&self) -> String {
        self.0.catalog().name.to_string()
    }

    fn sql(&self) -> String {
        let catalog = self.0.catalog();
        let columns: Vec<String> = catalog
            .columns
            .iter()
            .map(|c| format!("{}{}", c.name, storage_class(c.type_oid)))
            .collect();
        format!("CREATE TABLE {}({})", catalog.name, columns.join(", "))
    }

    fn open(&self, conn: Arc<Connection>) -> Result<Arc<RwLock<dyn InternalVirtualTableCursor>>> {
        Ok(Arc::new(RwLock::new(PgCatalogCursor {
            conn,
            catalog: self.0,
            rows: Vec::new(),
            index: 0,
        })))
    }

    /// An equality on a column of a unique catalog index ([`PgCatalog::lookup_columns`]) is handed
    /// to the scan, which returns only the rows that may hold its value; the statement still tests
    /// each (`omit: false`). Anything else scans every row.
    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> std::result::Result<IndexInfo, ResultCode> {
        let lookup = constraints
            .iter()
            .enumerate()
            .filter(|(_, c)| c.usable && c.op == ConstraintOp::Eq)
            .filter_map(|(i, c)| {
                let column = usize::try_from(c.column_index).ok()?;
                self.0
                    .lookup_columns()
                    .find(|&(at, _)| at == column)
                    .map(|(_, rows)| (i, column, rows))
            })
            .min_by_key(|&(_, _, rows)| rows);
        let (probe, rows) = match lookup {
            Some((_, column, rows)) => (Probe::Equal { column }, rows),
            None => (Probe::Scan, self.0.catalog().rows.len()),
        };
        let estimated_rows = u32::try_from(rows).unwrap_or(u32::MAX);
        Ok(IndexInfo {
            idx_num: probe.idx_num()?,
            idx_str: None,
            order_by_consumed: false,
            estimated_cost: f64::from(estimated_rows),
            estimated_rows,
            constraint_usages: constraints
                .iter()
                .enumerate()
                .map(|(i, _)| ConstraintUsage {
                    argv_index: lookup.filter(|&(at, _, _)| at == i).map(|_| 1),
                    omit: false,
                })
                .collect(),
        })
    }
}

pub struct PgCatalogCursor {
    conn: Arc<Connection>,
    catalog: PgCatalog,
    /// The rows of this scan, read when it starts.
    rows: Vec<Vec<Value>>,
    index: usize,
}

impl InternalVirtualTableCursor for PgCatalogCursor {
    fn filter(&mut self, args: &[Value], _idx_str: Option<String>, idx_num: i32) -> Result<bool> {
        let lookup = match Probe::from_idx_num(idx_num)? {
            Probe::Scan => None,
            Probe::Equal { column } => {
                let arg = args.first().ok_or_else(|| {
                    LimboError::InternalError("pg_catalog: a lookup without its value".into())
                })?;
                Key::of(arg).map(|key| (column, key))
            }
        };
        self.rows = rows(self.catalog, &self.conn, lookup.as_ref())?;
        self.index = 0;
        Ok(!self.rows.is_empty())
    }

    fn next(&mut self) -> Result<bool> {
        // Past the end stays past the end.
        self.index = self.index.saturating_add(1);
        Ok(self.index < self.rows.len())
    }

    fn column(&self, column: usize) -> Result<Value> {
        Ok(self
            .rows
            .get(self.index)
            .and_then(|row| row.get(column))
            .cloned()
            .unwrap_or(Value::Null))
    }

    fn rowid(&self) -> i64 {
        i64::try_from(self.index).map_or(i64::MAX, |i| i.saturating_add(1))
    }
}

/// A value as the engine stores its PostgreSQL type (section 5).
pub(crate) fn value(datum: &Datum) -> Value {
    match *datum {
        Datum::Null => Value::Null,
        Datum::Bool(b) => Value::from_i64(i64::from(b)),
        Datum::Char(byte) => Value::from_text(char_text(byte)),
        Datum::Int2(v) => Value::from_i64(i64::from(v)),
        Datum::Int4(v) => Value::from_i64(i64::from(v)),
        Datum::Float4(v) => Value::from_f64(f64::from(v)),
        Datum::Oid(v) | Datum::Xid(v) => Value::from_i64(i64::from(v)),
        Datum::Name(s) | Datum::Text(s) => Value::from_text(s.to_string()),
    }
}

/// `"char"` as `charout` prints it (src/backend/utils/adt/char.c): nothing for a zero byte, an
/// ASCII byte as itself, any other as a backslash and three octal digits.
fn char_text(byte: u8) -> String {
    match byte {
        0 => String::new(),
        b if b.is_ascii() => char::from(b).to_string(),
        b => format!("\\{b:03o}"),
    }
}

/// The rows of `catalog`, or with `lookup` (a column and the value it is looked up by) only those
/// whose column may hold the value: a built-in row is compared before it is converted.
fn rows(
    catalog: PgCatalog,
    conn: &Arc<Connection>,
    lookup: Option<&(usize, Key<'_>)>,
) -> Result<Vec<Vec<Value>>> {
    let built_in_kept = |row: &&[Datum<'static>]| {
        lookup.is_none_or(|(column, key)| row.get(*column).is_none_or(|d| key.may_match_datum(d)))
    };
    let derived_kept =
        |row: &Vec<Value>| lookup.is_none_or(|(column, key)| key.may_match_value(row.get(*column)));
    let mut rows: Vec<Vec<Value>> = catalog
        .catalog()
        .rows
        .iter()
        .copied()
        .filter(built_in_kept)
        .map(|row| row.iter().map(value).collect())
        .collect();
    match catalog {
        PgCatalog::Namespace
        | PgCatalog::Type
        | PgCatalog::PartitionedTable
        | PgCatalog::Inherits => {}
        PgCatalog::Class => {
            for table in user_tables(conn)? {
                let row = class_row(&table)?;
                if derived_kept(&row) {
                    rows.push(row);
                }
            }
        }
        PgCatalog::Attribute => {
            for table in user_tables(conn)? {
                rows.extend(attribute_rows(&table)?.into_iter().filter(derived_kept));
            }
        }
    }
    Ok(rows)
}

/// A table of the connection's main schema with a `pg_class` OID.
struct UserTable {
    oid: u32,
    table: BTreeTable,
    has_index: bool,
    has_trigger: bool,
}

/// The connection's tables, read from `sqlite_schema` as its transaction sees it.
fn user_tables(conn: &Arc<Connection>) -> Result<Vec<UserTable>> {
    let mut stmt =
        conn.prepare_internal("SELECT type, tbl_name, rootpage, sql FROM sqlite_schema")?;
    let entries = stmt.run_collect_rows()?;
    let text = |v: Option<&Value>| match v {
        Some(Value::Text(t)) => Some(t.as_str().to_string()),
        _ => None,
    };
    let owns = |kind: &str, name: &str| {
        entries.iter().any(|e| {
            text(e.first()).as_deref() == Some(kind)
                && text(e.get(1)).is_some_and(|owner| owner.eq_ignore_ascii_case(name))
        })
    };
    let mut tables = Vec::new();
    for entry in &entries {
        if text(entry.first()).as_deref() != Some("table") {
            continue;
        }
        let Some(sql) = text(entry.get(3)) else {
            continue;
        };
        let Some((oid, definition)) = split_stored(&sql)? else {
            continue;
        };
        let root_page = match entry.get(2) {
            Some(Value::Numeric(crate::Numeric::Integer(page))) => *page,
            _ => 0,
        };
        let table = BTreeTable::from_sql(definition, root_page)?;
        // PostgreSQL indexes every primary key, and implements foreign keys as triggers.
        let has_index = owns("index", &table.name) || !table.primary_key_columns.is_empty();
        let has_trigger = owns("trigger", &table.name) || !table.foreign_keys.is_empty();
        tables.push(UserTable {
            oid,
            table,
            has_index,
            has_trigger,
        });
    }
    Ok(tables)
}

/// A built-in row of `catalog` whose `column` holds `key`: the template a user row starts from.
fn template(
    catalog: &'static Catalog,
    column: &str,
    key: Datum<'static>,
    also: impl Fn(&[Datum<'static>]) -> bool,
) -> Result<&'static [Datum<'static>]> {
    let at = catalog.column(column);
    catalog
        .rows
        .iter()
        .copied()
        .find(|row| at.and_then(|i| row.get(i)) == Some(&key) && also(row))
        .ok_or_else(|| LimboError::InternalError(format!("{} has no template row", catalog.name)))
}

/// `template` with the values `own` gives in place of its own.
fn derived<'a>(
    catalog: &Catalog,
    template: &[Datum<'static>],
    own: impl Fn(&str) -> Option<Datum<'a>>,
) -> Vec<Value> {
    catalog
        .columns
        .iter()
        .zip(template)
        .map(|(column, built_in)| value(&own(column.name).unwrap_or(*built_in)))
        .collect()
}

/// `public`'s OID (src/include/catalog/pg_namespace.dat), where the main schema's tables live.
fn public_namespace() -> Result<u32> {
    let row = template(&PG_NAMESPACE, "nspname", Datum::Name("public"), |_| true)?;
    match PG_NAMESPACE.column("oid").and_then(|i| row.get(i)) {
        Some(Datum::Oid(oid)) => Ok(*oid),
        _ => Err(LimboError::InternalError(
            "pg_namespace has no public".into(),
        )),
    }
}

/// The columns PostgreSQL shows: hidden companion columns (section 5) are the engine's own.
fn visible_columns(table: &BTreeTable) -> impl Iterator<Item = &crate::schema::Column> {
    table.columns().iter().filter(|c| !c.hidden())
}

fn class_row(t: &UserTable) -> Result<Vec<Value>> {
    let as_int2 = |n: usize| {
        i16::try_from(n)
            .map_err(|_| LimboError::SqlError("tables can have at most 1600 columns".into()))
    };
    let natts = as_int2(visible_columns(&t.table).count())?;
    let checks = as_int2(t.table.check_constraints.len())?;
    let namespace = public_namespace()?;
    // pg_class's own row is the plain heap table bootstrap wrote: owner, access method, empty
    // statistics, permanent, ordinary.
    let base = template(&PG_CLASS, "oid", Datum::Oid(PG_CLASS.oid), |_| true)?;
    Ok(derived(&PG_CLASS, base, |column| match column {
        "oid" | "relfilenode" => Some(Datum::Oid(t.oid)),
        "relname" => Some(Datum::Name(&t.table.name)),
        "relnamespace" => Some(Datum::Oid(namespace)),
        // The table's row type is not made yet.
        "reltype" => Some(Datum::Oid(0)),
        "relhasindex" => Some(Datum::Bool(t.has_index)),
        "relnatts" => Some(Datum::Int2(natts)),
        "relchecks" => Some(Datum::Int2(checks)),
        "relhastriggers" => Some(Datum::Bool(t.has_trigger)),
        // REPLICA_IDENTITY_DEFAULT (src/include/catalog/pg_class.h); catalogs have 'n'.
        "relreplident" => Some(Datum::Char(b'd')),
        _ => None,
    }))
}

fn attribute_rows(t: &UserTable) -> Result<Vec<Vec<Value>>> {
    let attrelid = PG_ATTRIBUTE.column("attrelid");
    let attnum = PG_ATTRIBUTE.column("attnum");
    let of_pg_class = |row: &&&[Datum<'static>]| {
        attrelid.and_then(|i| row.get(i)) == Some(&Datum::Oid(PG_CLASS.oid))
    };
    let negative = |row: &[Datum<'static>]| matches!(attnum.and_then(|i| row.get(i)), Some(Datum::Int2(n)) if *n < 0);
    // Every table has the system columns pg_class has (ctid, xmin, cmin, xmax, cmax, tableoid).
    let mut rows: Vec<Vec<Value>> = PG_ATTRIBUTE
        .rows
        .iter()
        .filter(of_pg_class)
        .filter(|row| negative(row))
        .map(|row| {
            derived(&PG_ATTRIBUTE, row, |c| {
                if c == "attrelid" {
                    Some(Datum::Oid(t.oid))
                } else {
                    None
                }
            })
        })
        .collect();
    // pg_class's `relname` is a plain, local, undropped column: the template for a user column.
    let base = template(&PG_ATTRIBUTE, "attname", Datum::Name("relname"), |row| {
        attrelid.and_then(|i| row.get(i)) == Some(&Datum::Oid(PG_CLASS.oid))
    })?;
    for (number, column) in visible_columns(&t.table).enumerate() {
        let name = column.name.as_deref().unwrap_or_default();
        let modifiers = column
            .ty_params
            .iter()
            .map(|p| type_modifier(p))
            .collect::<Result<Vec<i64>>>()?;
        let ty = amphora_pg_catalog::column_type(&column.ty_str, &modifiers)
            .map_err(|e| LimboError::SqlError(e.to_string()))?;
        let type_row = template(&PG_TYPE, "oid", Datum::Oid(ty.oid), |_| true)?;
        let of_type = |field: &str| PG_TYPE.column(field).and_then(|i| type_row.get(i)).copied();
        let attnum = number
            .checked_add(1)
            .and_then(|n| i16::try_from(n).ok())
            .ok_or_else(|| LimboError::SqlError("tables can have at most 1600 columns".into()))?;
        let generated = if column.is_virtual_generated() {
            b'v'
        } else if column.is_generated() {
            b's'
        } else {
            0
        };
        rows.push(derived(&PG_ATTRIBUTE, base, |field| match field {
            "attrelid" => Some(Datum::Oid(t.oid)),
            "attname" => Some(Datum::Name(name)),
            "atttypid" => Some(Datum::Oid(ty.oid)),
            "attlen" => of_type("typlen"),
            "attnum" => Some(Datum::Int2(attnum)),
            "atttypmod" => Some(Datum::Int4(ty.typmod)),
            "attbyval" => of_type("typbyval"),
            "attalign" => of_type("typalign"),
            "attstorage" => of_type("typstorage"),
            "attcollation" => of_type("typcollation"),
            // A primary key's columns are NOT NULL in PostgreSQL.
            "attnotnull" => Some(Datum::Bool(column.notnull() || column.primary_key())),
            "atthasdef" => Some(Datum::Bool(column.default.is_some())),
            "attgenerated" => Some(Datum::Char(generated)),
            _ => None,
        }));
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::{PgCatalog, PgCatalogCursor, PgCatalogTable, Probe};
    use crate::dialect::postgres::PostgresDialect;
    use crate::sync::Arc;
    use crate::vdbe::insn::Insn;
    use crate::vtab::{InternalVirtualTable, InternalVirtualTableCursor};
    use crate::{ConnectOpts, Connection, Database, PlatformIO, Value, IO};
    use amphora_engine_ext::{ConstraintInfo, ConstraintOp};
    use amphora_pg_catalog::data::{PG_ATTRIBUTE, PG_CLASS, PG_NAMESPACE};

    fn open(dir: &tempfile::TempDir) -> Arc<Connection> {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let path = dir.path().join("catalog.db");
        let db = Database::open_file(io, path.to_str().unwrap(), Arc::new(PostgresDialect::new()))
            .unwrap();
        db.connect(ConnectOpts::new()).unwrap()
    }

    fn eq(column: &str, catalog: &amphora_pg_catalog::Catalog, usable: bool) -> ConstraintInfo {
        ConstraintInfo {
            column_index: u32::try_from(catalog.column(column).unwrap()).unwrap(),
            op: ConstraintOp::Eq,
            usable,
            index: 0,
        }
    }

    fn query(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
        conn.prepare(sql).unwrap().run_collect_rows().unwrap()
    }

    /// The `idx_num` the statement for `sql` hands its one `pg_catalog` scan.
    fn scan_of(conn: &Arc<Connection>, sql: &str) -> Probe {
        let stmt = conn.prepare(sql).unwrap();
        let nums: Vec<usize> = stmt
            .program
            .prepared
            .insns
            .iter()
            .filter_map(|(insn, _)| match insn {
                Insn::VFilter { idx_num, .. } => Some(*idx_num),
                _ => None,
            })
            .collect();
        assert_eq!(nums.len(), 1, "{sql}: one catalog scan, got {nums:?}");
        Probe::from_idx_num(i32::try_from(nums[0]).unwrap()).unwrap()
    }

    /// Do: plan equalities and other constraints on `pg_class`, `pg_namespace` and
    /// `pg_attribute`. Expect: only a usable `=` on `oid`, `relname` or `nspname` is handed to
    /// the scan (argument 1, still tested by the statement), estimated at the rows the unique
    /// catalog index allows; anything else scans every row (goal PG, docs/design/postgres.md section 9).
    #[test]
    fn pg_catalog_best_index_hands_unique_key_equalities_to_the_scan() {
        let class = PgCatalogTable::new(PgCatalog::Class);
        let relname = PG_CLASS.column("relname").unwrap();
        let constraints = [
            ConstraintInfo {
                op: ConstraintOp::Gt,
                ..eq("oid", &PG_CLASS, true)
            },
            eq("relkind", &PG_CLASS, true),
            eq("relname", &PG_CLASS, false),
            eq("relname", &PG_CLASS, true),
        ];
        let info = class.best_index(&constraints, &[]).unwrap();
        let handed: Vec<_> = info
            .constraint_usages
            .iter()
            .map(|u| (u.argv_index, u.omit))
            .collect();
        assert_eq!(
            handed,
            vec![
                (None, false),
                (None, false),
                (None, false),
                (Some(1), false)
            ]
        );
        assert_eq!(
            Probe::from_idx_num(info.idx_num).unwrap(),
            Probe::Equal { column: relname }
        );
        assert_eq!(
            usize::try_from(info.estimated_rows).unwrap(),
            PG_NAMESPACE.rows.len()
        );
        assert!(PG_NAMESPACE.rows.len() < PG_CLASS.rows.len());

        let namespace = PgCatalogTable::new(PgCatalog::Namespace);
        for column in ["oid", "nspname"] {
            let info = namespace
                .best_index(&[eq(column, &PG_NAMESPACE, true)], &[])
                .unwrap();
            assert_eq!(
                Probe::from_idx_num(info.idx_num).unwrap(),
                Probe::Equal {
                    column: PG_NAMESPACE.column(column).unwrap()
                },
                "{column}"
            );
            assert_eq!(info.estimated_rows, 1, "{column}");
            assert_eq!(info.constraint_usages[0].argv_index, Some(1), "{column}");
        }

        let attribute = PgCatalogTable::new(PgCatalog::Attribute);
        let info = attribute
            .best_index(&[eq("attrelid", &PG_ATTRIBUTE, true)], &[])
            .unwrap();
        assert_eq!(Probe::from_idx_num(info.idx_num).unwrap(), Probe::Scan);
        assert_eq!(info.constraint_usages[0].argv_index, None);
        assert_eq!(
            usize::try_from(info.estimated_rows).unwrap(),
            PG_ATTRIBUTE.rows.len()
        );
    }

    /// Do: look `pg_class` up by `relname` and `oid` through the scan, and through SQL. Expect:
    /// the scan reads only the rows that may match (one, not every built-in row and the user's),
    /// keeps every row where its comparison could differ from the statement's (an integer
    /// against a name, text against an `oid`, case and trailing spaces), and SQL returns
    /// PostgreSQL's own rows: `pg_class` 1259 in `pg_catalog` (11), `public` 2200, `int4` 23
    /// (src/include/catalog/pg_class.h, pg_namespace.dat, pg_type.dat) (goal PG, docs/design/postgres.md section 9).
    #[test]
    fn pg_catalog_equality_lookups_read_only_matching_rows_and_return_postgres_rows() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir);
        conn.execute("CREATE TABLE accounts (aid int4 PRIMARY KEY, abalance int4)")
            .unwrap();
        let relname = PG_CLASS.column("relname").unwrap();
        let oid = PG_CLASS.column("oid").unwrap();
        let scan = |column: Option<usize>, arg: Option<Value>| {
            let mut cursor = PgCatalogCursor {
                conn: conn.clone(),
                catalog: PgCatalog::Class,
                rows: Vec::new(),
                index: 0,
            };
            let probe = column.map_or(Probe::Scan, |column| Probe::Equal { column });
            let args: Vec<Value> = arg.into_iter().collect();
            cursor
                .filter(&args, None, probe.idx_num().unwrap())
                .unwrap();
            cursor.rows
        };
        let every = PG_CLASS.rows.len() + 1;
        assert_eq!(scan(None, None).len(), every);
        let found = scan(Some(relname), Some(Value::build_text("pg_class")));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0][oid], Value::from_i64(1259));
        let user = scan(Some(relname), Some(Value::build_text("accounts")));
        assert_eq!(user.len(), 1);
        assert_eq!(user[0][relname], Value::build_text("accounts"));
        assert_eq!(scan(Some(oid), Some(Value::from_i64(1259))).len(), 1);
        assert_eq!(
            scan(Some(relname), Some(Value::build_text("PG_CLASS  "))).len(),
            1
        );
        assert_eq!(
            scan(Some(relname), Some(Value::from_i64(1259))).len(),
            every
        );
        assert_eq!(
            scan(Some(oid), Some(Value::build_text("1259"))).len(),
            every
        );
        assert!(scan(Some(relname), Some(Value::build_text("no_such_table"))).is_empty());

        let pushed =
            "SELECT oid, relname, relnamespace, relkind FROM pg_class WHERE relname = 'pg_class'";
        assert_eq!(scan_of(&conn, pushed), Probe::Equal { column: relname });
        assert_eq!(
            query(&conn, pushed),
            vec![vec![
                Value::from_i64(1259),
                Value::build_text("pg_class"),
                Value::from_i64(11),
                Value::build_text("r"),
            ]]
        );
        assert_eq!(
            query(
                &conn,
                "SELECT oid, nspname FROM pg_namespace WHERE nspname = 'public'"
            ),
            vec![vec![Value::from_i64(2200), Value::build_text("public")]]
        );
        assert_eq!(
            query(&conn, "SELECT nspname FROM pg_namespace WHERE oid = 11"),
            vec![vec![Value::build_text("pg_catalog")]]
        );
        assert_eq!(
            query(&conn, "SELECT typname FROM pg_type WHERE oid = 23"),
            vec![vec![Value::build_text("int4")]]
        );
        assert!(query(
            &conn,
            "SELECT relname FROM pg_class WHERE relname = 'PG_CLASS'"
        )
        .is_empty());
        let by_name = query(
            &conn,
            "SELECT oid, relnatts FROM pg_class WHERE relname = 'accounts'",
        );
        let unpushed = "SELECT oid, relnatts FROM pg_class WHERE relname || '' = 'accounts'";
        assert_eq!(scan_of(&conn, unpushed), Probe::Scan);
        assert_eq!(by_name, query(&conn, unpushed));
        assert_eq!(by_name.len(), 1);
        assert_eq!(by_name[0][1], Value::from_i64(2));
        let by_oid = format!("SELECT relname FROM pg_class WHERE oid = {}", {
            match &by_name[0][0] {
                Value::Numeric(crate::Numeric::Integer(i)) => *i,
                other => panic!("an oid {other:?}"),
            }
        });
        assert_eq!(scan_of(&conn, &by_oid), Probe::Equal { column: oid });
        assert_eq!(
            query(&conn, &by_oid),
            vec![vec![Value::build_text("accounts")]]
        );
    }

    /// REV-W2-1A P3 #2: when `best_index` sees both `relname = ?` and `oid = ?`, it chooses the
    /// unique `oid` (`1` row) regardless of constraint order.
    #[test]
    fn pg_catalog_best_index_prefers_unique_oid_over_relname() {
        let class = PgCatalogTable::new(PgCatalog::Class);
        let oid = PG_CLASS.column("oid").unwrap();
        let constraints = [eq("relname", &PG_CLASS, true), eq("oid", &PG_CLASS, true)];
        let info = class.best_index(&constraints, &[]).unwrap();
        assert_eq!(
            Probe::from_idx_num(info.idx_num).unwrap(),
            Probe::Equal { column: oid }
        );
        assert_eq!(info.estimated_rows, 1);
        assert_eq!(info.estimated_cost, 1.0);
        assert_eq!(info.constraint_usages[0].argv_index, None);
        assert_eq!(info.constraint_usages[1].argv_index, Some(1));
    }

    /// REV-W2-1A P1 #2: non-`BINARY` collations (ICU `Locale`, `Custom`, and `NOCASE` with NUL
    /// bytes) must never be falsely pushed into `PgCatalogTable::best_index`, and `texts_may_match`
    /// must stay consistent with `NOCASE`'s NUL-terminated comparison.
    #[test]
    fn pg_catalog_non_binary_collations_are_not_pushed_down_and_match_correctly() {
        unsafe extern "C" fn by_len(
            _ctx: usize,
            _left_ptr: *const u8,
            left_len: usize,
            _right_ptr: *const u8,
            right_len: usize,
        ) -> i32 {
            match left_len.cmp(&right_len) {
                std::cmp::Ordering::Less => -1,
                std::cmp::Ordering::Equal => 0,
                std::cmp::Ordering::Greater => 1,
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir);
        conn.register_external_collation("by_len".to_string(), 0, by_len, None);
        conn.execute("CREATE TABLE t01 (id int4)").unwrap();

        // 1. ICU Locale collation: numeric ordering (`en-u-kn-true`) matches 't1' to 't01', and
        // default-ignorable code points in `en-US` match 'pg_class\u{200B}' to 'pg_class'.
        // Putting COLLATE on the RHS keeps `relname` as a bare column constraint so the optimizer
        // extracts it and marks `constraint.usable = false` due to collation mismatch.
        let locale_num_sql =
            "SELECT relname FROM pg_class WHERE relname = 't1' COLLATE \"en-u-kn-true\"";
        assert_eq!(scan_of(&conn, locale_num_sql), Probe::Scan);
        assert_eq!(
            query(&conn, locale_num_sql),
            vec![vec![Value::build_text("t01")]]
        );
        let locale_ign_sql =
            "SELECT relname FROM pg_class WHERE relname = 'pg_class\u{200B}' COLLATE \"en-US\"";
        assert_eq!(scan_of(&conn, locale_ign_sql), Probe::Scan);
        assert_eq!(
            query(&conn, locale_ign_sql),
            vec![vec![Value::build_text("pg_class")]]
        );

        // 2. Custom collation: matches any 8-byte relname including 'pg_class'.
        let custom_sql = "SELECT relname FROM pg_class WHERE relname = 'XXXXXXXX' COLLATE by_len";
        assert_eq!(scan_of(&conn, custom_sql), Probe::Scan);
        let custom_rows = query(&conn, custom_sql);
        assert!(
            custom_rows.contains(&vec![Value::build_text("pg_class")]),
            "custom collation must find pg_class, got {custom_rows:?}"
        );

        // 3. NOCASE collation (including NUL bytes): must not push down, and `texts_may_match`
        // must stay consistent with SQLite's NUL-terminated `nocase_cmp`.
        let nocase_sql = "SELECT relname FROM pg_class WHERE relname = 'PG_CLASS' COLLATE NOCASE";
        assert_eq!(scan_of(&conn, nocase_sql), Probe::Scan);
        assert_eq!(
            query(&conn, nocase_sql),
            vec![vec![Value::build_text("pg_class")]]
        );
        assert!(super::Key::texts_may_match("pg_class\0a", "PG_CLASS\0b"));
        assert!(super::Key::texts_may_match("a\0 ", "A\0x"));
    }
}
