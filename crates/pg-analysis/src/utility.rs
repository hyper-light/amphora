//! Utility statements as the engine runs them: CREATE TABLE of plain columns (`transformCreateStmt`,
//! REL_19_0 src/backend/parser/parse_utilcmd.c; `DefineRelation`, src/backend/commands/tablecmds.c),
//! ALTER TABLE ADD PRIMARY KEY (`transformIndexConstraint`, parse_utilcmd.c), ALTER TABLE ADD FOREIGN
//! KEY (`ATAddForeignKeyConstraint`, tablecmds.c), DROP TABLE IF EXISTS (`RemoveRelations`,
//! tablecmds.c), TRUNCATE (`ExecuteTruncate`, tablecmds.c) and VACUUM (`ExecVacuum`,
//! src/backend/commands/vacuum.c). Every other clause of them refuses `0A000`.

use amphora_pg_catalog::data::type_oid;
use amphora_pg_catalog::{TypeError, column_type};
use amphora_pg_parser::tree::{
    ColumnDef, Constraint, CreateStmt, IndexStmt, Node, NodeId, Tree, Val,
};

use crate::lower::quoted;
use crate::reloptions;
use crate::{Error, Session, sqlstate};

/// `DropBehavior`'s `DROP_CASCADE` (src/include/nodes/parsenodes.h): `opt_drop_behavior`'s CASCADE.
const DROP_CASCADE: i32 = 1;

/// parsenodes.h's CONSTR_NOTNULL, CONSTR_PRIMARY and CONSTR_FOREIGN, AT_AddConstraint and
/// OBJECT_TABLE, as the grammar numbers them.
const NOT_NULL: i32 = 1;
const PRIMARY: i32 = 6;
const FOREIGN: i32 = 9;
const ADD_CONSTRAINT: i32 = 16;
const TABLE: i32 = 42;

/// parsenodes.h's FKCONSTR_MATCH_SIMPLE and FKCONSTR_ACTION_*: a foreign key's match type and
/// referential actions.
const MATCH_SIMPLE: char = 's';
const ACTION_NO_ACTION: char = 'a';
const ACTION_RESTRICT: char = 'r';
const ACTION_CASCADE: char = 'c';
const ACTION_SET_NULL: char = 'n';
const ACTION_SET_DEFAULT: char = 'd';

/// The longest name, in bytes: `NAMEDATALEN - 1` (src/include/pg_config_manual.h:39).
const NAME_MAX: usize = 63;

/// `INDEX_MAX_KEYS` (`REL_19_0 src/include/pg_config_manual.h:79`).
const INDEX_MAX_KEYS: usize = 32;

/// What a utility statement leaves of the tables it is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    None,
    /// A table made in `public`: its name.
    Created(String),
    /// Tables emptied, by OID.
    Emptied(Vec<u32>),
    /// A unique index built: its name.
    Keyed(String),
}

/// A PostgreSQL NOTICE emitted by a utility statement, with its PG 19 SQLSTATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub sqlstate: &'static str,
    pub message: String,
}

/// A utility statement as the engine runs it, and its command tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Utility {
    /// The engine's statements, in order, all of them or none.
    pub sql: Vec<String>,
    /// What the client is told before the tag, each a NOTICE with its PG 19 SQLSTATE.
    pub notices: Vec<Notice>,
    pub tag: &'static str,
    pub effect: Effect,
}

impl Utility {
    /// The engine's one statement of it.
    fn of(sql: String, tag: &'static str, effect: Effect) -> Self {
        Self {
            sql: vec![sql],
            notices: Vec::new(),
            tag,
            effect,
        }
    }
}

/// The engine's statement of a raw utility statement: `None` for a statement [`crate::analyze`] types.
pub fn utility(
    tree: &Tree,
    statement: NodeId,
    session: &Session<'_>,
) -> Result<Option<Utility>, Error> {
    let Node::RawStmt {
        stmt: Some(stmt), ..
    } = tree.get(statement)?
    else {
        return Ok(None);
    };
    match tree.get(*stmt)? {
        Node::CreateStmt(create) => create_table(tree, create, session).map(Some),
        Node::IndexStmt(index) => create_index(tree, index, session).map(Some),
        Node::AlterTableStmt {
            relation,
            cmds,
            objtype: TABLE,
            missing_ok: false,
        } => add_constraint(tree, *relation, cmds, session).map(Some),
        Node::DropStmt {
            objects,
            remove_type: TABLE,
            behavior: _,
            missing_ok: true,
            concurrent: false,
        } => drop_tables(tree, objects, session).map(Some),
        Node::DropStmt { .. } => Err(Error::unsupported("this DROP")),
        Node::TruncateStmt {
            relations,
            behavior,
            ..
        } => truncate(tree, relations, *behavior, session).map(Some),
        Node::VacuumStmt {
            options,
            rels,
            is_vacuumcmd,
        } => vacuum(tree, options, rels, *is_vacuumcmd, session).map(Some),
        _ => Ok(None),
    }
}

/// The name a RangeVar gives a table, in no schema: the parser's ported rules read no other.
pub(crate) fn table_name(tree: &Tree, relation: Option<NodeId>) -> Result<&str, Error> {
    match relation.map(|id| tree.get(id)).transpose()? {
        Some(Node::RangeVar {
            catalogname: None,
            schemaname: None,
            relname,
            inh: true,
            relpersistence: 'p',
            alias: None,
            ..
        }) => Ok(relname),
        _ => Err(Error::unsupported("this table's name")),
    }
}

fn create_table(tree: &Tree, s: &CreateStmt, session: &Session<'_>) -> Result<Utility, Error> {
    let plain = CreateStmt {
        relation: s.relation,
        table_elts: s.table_elts.clone(),
        options: s.options.clone(),
        ..CreateStmt::default()
    };
    if plain != *s {
        return Err(Error::unsupported("a clause of this CREATE TABLE"));
    }
    reloptions::heap(tree, &s.options)?;
    let table = table_name(tree, s.relation)?;
    // RangeVarGetCreationNamespace: the path's first schema but pg_catalog, which is `public` where no
    // schema can be made (section 7).
    let public = session
        .relations
        .namespace("public")
        .ok_or_else(|| Error::unsupported("a database with no public schema"))?;
    let mut columns: Vec<(&str, String, bool)> = Vec::with_capacity(s.table_elts.len());
    let mut primary_key: Option<&Constraint> = None;
    for element in &s.table_elts {
        match tree.get(*element)? {
            Node::ColumnDef(column) => columns.push(self::column(tree, column)?),
            Node::Constraint(constraint) if constraint.contype == PRIMARY => {
                if primary_key.is_some() {
                    return Err(Error::new(
                        sqlstate::INVALID_TABLE_DEFINITION,
                        format!("multiple primary keys for table \"{table}\" are not allowed"),
                    )
                    .at(constraint.location));
                }
                primary_key = Some(constraint);
            }
            _ => return Err(Error::unsupported("a table constraint")),
        }
    }
    if columns.is_empty() {
        return Err(Error::unsupported("a table of no columns"));
    }
    for (at, (name, _, _)) in columns.iter().enumerate() {
        if columns
            .iter()
            .take(at)
            .any(|(earlier, _, _)| earlier == name)
        {
            return Err(Error::new(
                sqlstate::DUPLICATE_COLUMN,
                format!("column \"{name}\" specified more than once"),
            ));
        }
    }
    if session.relations.try_relation(public, table)?.is_some() {
        return Err(Error::new(
            sqlstate::DUPLICATE_TABLE,
            format!("relation \"{table}\" already exists"),
        ));
    }
    let pk_index_sql = if let Some(pk) = primary_key {
        let (index, key_names) = extract_primary_key_columns(tree, table, pk)?;
        for key in &key_names {
            let Some(col) = columns.iter_mut().find(|(name, _, _)| name == key) else {
                return Err(Error::new(
                    sqlstate::UNDEFINED_COLUMN,
                    format!("column \"{key}\" named in key does not exist"),
                )
                .at(pk.location));
            };
            col.2 = true;
        }
        let quoted_keys: Vec<String> = key_names.iter().map(|k| quoted(k)).collect();
        Some(format!(
            "CREATE UNIQUE INDEX {} ON {}({})",
            quoted(&index),
            quoted(table),
            quoted_keys.join(", ")
        ))
    } else {
        None
    };
    let definitions: Vec<String> = columns
        .iter()
        .map(|(name, ty_sql, not_null)| {
            if *not_null {
                format!("{} {ty_sql} NOT NULL", quoted(name))
            } else {
                format!("{} {ty_sql}", quoted(name))
            }
        })
        .collect();
    let create_sql = format!("CREATE TABLE {}({})", quoted(table), definitions.join(", "));
    let mut sql = vec![create_sql];
    if let Some(index_sql) = pk_index_sql {
        sql.push(index_sql);
    }
    Ok(Utility {
        sql,
        notices: Vec::new(),
        tag: "CREATE TABLE",
        effect: Effect::Created(table.to_owned()),
    })
}

/// A column's name, its engine type SQL, and whether `NOT NULL` was declared.
fn column<'a>(tree: &'a Tree, c: &'a ColumnDef) -> Result<(&'a str, String, bool), Error> {
    let plain = ColumnDef {
        colname: c.colname.clone(),
        type_name: c.type_name,
        is_local: true,
        constraints: c.constraints.clone(),
        location: c.location,
        ..ColumnDef::default()
    };
    let (Some(name), Some(type_name)) = (&c.colname, c.type_name) else {
        return Err(Error::unsupported("this column").at(c.location));
    };
    if plain != *c {
        return Err(Error::unsupported("a clause of this column").at(c.location));
    }
    let ty_sql = type_text(tree, type_name)?;
    let mut not_null = false;
    for id in &c.constraints {
        let is_not_null = match tree.get(*id)? {
            Node::Constraint(k) => {
                **k == Constraint {
                    contype: NOT_NULL,
                    is_enforced: true,
                    initially_valid: true,
                    location: k.location,
                    ..Constraint::default()
                }
            }
            _ => false,
        };
        if !is_not_null {
            return Err(Error::unsupported("this column constraint").at(c.location));
        }
        not_null = true;
    }
    Ok((name, ty_sql, not_null))
}

/// A column type's name in `pg_catalog` with its modifiers, which the engine's dialect reads as 19's
/// type of that name: one of the unit's types, which section 5 stores.
fn type_text(tree: &Tree, id: NodeId) -> Result<String, Error> {
    let Node::TypeName {
        names,
        type_oid: 0,
        setof: false,
        pct_type: false,
        typmods,
        typemod: -1,
        array_bounds,
        location,
    } = tree.get(id)?
    else {
        return Err(Error::unsupported("this type"));
    };
    let mut words = Vec::with_capacity(names.len());
    for name in names {
        match tree.get(*name)? {
            Node::String(word) => words.push(word.as_str()),
            _ => return Err(Error::unsupported("this type").at(*location)),
        }
    }
    let name = match words.as_slice() {
        ["pg_catalog", name] | [name] if array_bounds.is_empty() => *name,
        _ => return Err(Error::unsupported("this type").at(*location)),
    };
    // transformColumnDefinition: a type of no row in pg_type, its column an integer with a sequence.
    if matches!(
        name,
        "smallserial" | "serial2" | "serial" | "serial4" | "bigserial" | "serial8"
    ) {
        return Err(Error::unsupported(&format!("a column of type {name}")).at(*location));
    }
    let mut modifiers = Vec::with_capacity(typmods.len());
    for typmod in typmods {
        match tree.get(*typmod)? {
            Node::AConst {
                val: Val::Integer(n),
                ..
            } => modifiers.push(i64::from(*n)),
            _ => return Err(Error::unsupported("this type modifier").at(*location)),
        }
    }
    let found = column_type(&format!("\"{name}\""), &modifiers).map_err(|refused| {
        let (code, message) = match refused {
            TypeError::Undefined(message) => (sqlstate::UNDEFINED_OBJECT, message),
            TypeError::Modifier(message) => (sqlstate::INVALID_PARAMETER_VALUE, message),
        };
        Error::new(code, message).at(*location)
    })?;
    match (found.oid, modifiers.as_slice()) {
        (
            type_oid::BOOL
            | type_oid::INT4
            | type_oid::INT8
            | type_oid::TEXT
            | type_oid::VARCHAR
            | type_oid::BPCHAR
            | type_oid::TIMESTAMP
            | type_oid::TIMESTAMPTZ,
            [],
        ) => Ok(name.to_owned()),
        (type_oid::BPCHAR | type_oid::VARCHAR, [width]) => Ok(format!("{name}({width})")),
        _ => Err(Error::unsupported(&format!(
            "a column of type {}",
            crate::format_type(found.oid)
        ))
        .at(*location)),
    }
}

/// `ALTER TABLE <table> ADD [CONSTRAINT <name>] PRIMARY KEY | FOREIGN KEY ...`, one command of it.
fn add_constraint(
    tree: &Tree,
    relation: Option<NodeId>,
    cmds: &[NodeId],
    session: &Session<'_>,
) -> Result<Utility, Error> {
    let [cmd] = cmds else {
        return Err(Error::unsupported("an ALTER TABLE of several commands"));
    };
    let Node::AlterTableCmd {
        subtype: ADD_CONSTRAINT,
        name: None,
        num: 0,
        newowner: None,
        def: Some(def),
        behavior: 0,
        missing_ok: false,
        ..
    } = tree.get(*cmd)?
    else {
        return Err(Error::unsupported("this ALTER TABLE"));
    };
    let Node::Constraint(constraint) = tree.get(*def)? else {
        return Err(Error::unsupported("this ALTER TABLE"));
    };
    let table = table_name(tree, relation)?;
    // RangeVarGetRelidExtended (src/backend/catalog/namespace.c), and RangeVarCallbackForAlterRelation
    // for a system catalog (tablecmds.c), refuse with no position.
    let oid = user_table(session, None, table)?.ok_or_else(|| undefined_relation(table))?;
    match constraint.contype {
        PRIMARY => add_primary_key(tree, table, oid, constraint, session),
        FOREIGN => add_foreign_key(tree, table, oid, constraint, session),
        _ => Err(Error::unsupported("this constraint").at(constraint.location)),
    }
}

/// Validates a `PRIMARY KEY (...)` constraint for `CREATE TABLE` or `ALTER TABLE ADD PRIMARY KEY`
/// and returns `(index_name, ordered_column_names)` in exact PK key order (`AC-T1.14.2`).
fn extract_primary_key_columns<'a>(
    tree: &'a Tree,
    table: &str,
    constraint: &Constraint,
) -> Result<(String, Vec<&'a str>), Error> {
    let plain = Constraint {
        contype: PRIMARY,
        conname: constraint.conname.clone(),
        keys: constraint.keys.clone(),
        location: constraint.location,
        ..Constraint::default()
    };
    if plain != *constraint {
        return Err(Error::unsupported("this constraint").at(constraint.location));
    }
    // ChooseIndexName: `<table>_pkey`, which 19 shortens or numbers where it doesn't fit or is taken.
    // A named key's index takes the key's name (index_create); the engine knows a table's key by
    // its index's name, so a key is named the default or not at all.
    let index = format!("{table}_pkey");
    if constraint
        .conname
        .as_ref()
        .is_some_and(|name| *name != index)
    {
        return Err(
            Error::unsupported("a primary key named other than its table's \"_pkey\"")
                .at(constraint.location),
        );
    }
    if constraint.keys.is_empty() {
        return Err(Error::unsupported("a primary key with no columns").at(constraint.location));
    }
    if constraint.keys.len() > INDEX_MAX_KEYS {
        return Err(Error::new(
            sqlstate::TOO_MANY_COLUMNS,
            format!("cannot use more than {INDEX_MAX_KEYS} columns in an index"),
        )
        .at(constraint.location));
    }
    let mut key_names = Vec::with_capacity(constraint.keys.len());
    for key_id in &constraint.keys {
        let Node::String(key) = tree.get(*key_id)? else {
            return Err(Error::unsupported("this key").at(constraint.location));
        };
        if key_names.contains(&key.as_str()) {
            return Err(Error::new(
                sqlstate::DUPLICATE_COLUMN,
                format!("column \"{key}\" appears twice in primary key constraint"),
            )
            .at(constraint.location));
        }
        key_names.push(key.as_str());
    }
    if index.len() > NAME_MAX {
        return Err(Error::unsupported("a primary key's name this long"));
    }
    Ok((index, key_names))
}

fn add_primary_key(
    tree: &Tree,
    table: &str,
    oid: u32,
    constraint: &Constraint,
    session: &Session<'_>,
) -> Result<Utility, Error> {
    let (index, key_names) = extract_primary_key_columns(tree, table, constraint)?;
    let columns = session.relations.columns(oid);
    // ATPrepAddPrimaryKey, before the key's own checks (src/backend/commands/tablecmds.c).
    let mut resolved = Vec::with_capacity(key_names.len());
    for key in &key_names {
        let Some(column) = columns.iter().find(|c| c.name == *key) else {
            return Err(Error::new(
                sqlstate::UNDEFINED_COLUMN,
                format!("column \"{key}\" of relation \"{table}\" does not exist"),
            ));
        };
        resolved.push((*key, column));
    }
    // index_check_primary_key (src/backend/catalog/index.c): a key's index is the one the key named.
    if session.relations.index(oid, &index) {
        return Err(Error::new(
            sqlstate::INVALID_TABLE_DEFINITION,
            format!("multiple primary keys for table \"{table}\" are not allowed"),
        ));
    }
    let mut sql = Vec::with_capacity(resolved.len().saturating_add(1));
    let mut quoted_keys = Vec::with_capacity(resolved.len());
    for (key, column) in resolved {
        if !column.not_null {
            let col_type = stored_column_type(column.type_oid, column.typmod)?;
            sql.push(format!(
                "ALTER TABLE {} ALTER COLUMN {} TO {} {col_type} NOT NULL",
                quoted(table),
                quoted(key),
                quoted(key),
            ));
        }
        quoted_keys.push(quoted(key));
    }
    sql.push(format!(
        "CREATE UNIQUE INDEX {} ON {}({})",
        quoted(&index),
        quoted(table),
        quoted_keys.join(", ")
    ));
    Ok(Utility {
        sql,
        notices: Vec::new(),
        tag: "ALTER TABLE",
        effect: Effect::Keyed(index),
    })
}

/// The engine type spelling for an existing stored column when rewriting its definition via
/// `ALTER TABLE ... ALTER COLUMN ... NOT NULL`.
fn stored_column_type(type_oid: u32, typmod: i32) -> Result<String, Error> {
    let width = |name: &str| match typmod.checked_sub(4).filter(|n| *n > 0) {
        Some(n) => format!("{name}({n})"),
        None => name.to_owned(),
    };
    Ok(match type_oid {
        type_oid::BOOL => "bool".to_owned(),
        type_oid::INT4 => "int4".to_owned(),
        type_oid::INT8 => "int8".to_owned(),
        type_oid::TEXT => "text".to_owned(),
        type_oid::BPCHAR => width("bpchar"),
        type_oid::VARCHAR => width("varchar"),
        type_oid::TIMESTAMP => "timestamp".to_owned(),
        type_oid::TIMESTAMPTZ => "timestamptz".to_owned(),
        other => {
            return Err(Error::unsupported(&format!(
                "adding NOT NULL for a primary key on column of type {}",
                crate::format_type(other)
            )));
        }
    })
}

/// `DefineIndex` (REL_19_0 src/backend/commands/indexcmds.c): `CREATE [UNIQUE] INDEX [IF NOT EXISTS]`.
fn create_index(tree: &Tree, s: &IndexStmt, session: &Session<'_>) -> Result<Utility, Error> {
    let table = table_name(tree, s.relation)?;
    let oid = user_table(session, None, table)?.ok_or_else(|| undefined_relation(table))?;
    if let Some(am) = &s.access_method
        && am != "btree"
    {
        return Err(Error::unsupported(&format!("index access method \"{am}\"")));
    }
    if s.concurrent {
        return Err(Error::unsupported("CREATE INDEX CONCURRENTLY"));
    }
    if s.nulls_not_distinct {
        return Err(Error::unsupported("NULLS NOT DISTINCT on an index"));
    }
    if !s.index_including_params.is_empty() {
        return Err(Error::unsupported("CREATE INDEX ... INCLUDE"));
    }
    if !s.options.is_empty() {
        return Err(Error::unsupported("CREATE INDEX ... WITH (...)"));
    }
    if s.table_space.is_some() {
        return Err(Error::unsupported("CREATE INDEX ... TABLESPACE"));
    }
    if s.where_clause.is_some() {
        return Err(Error::unsupported("a partial index (WHERE clause)"));
    }
    if s.index_params.is_empty() {
        return Err(Error::unsupported("an index with no columns"));
    }
    // `src/backend/commands/indexcmds.c:691` (`DefineIndex`).
    if s.index_params.len() > INDEX_MAX_KEYS {
        return Err(Error::new(
            sqlstate::TOO_MANY_COLUMNS,
            format!("cannot use more than {INDEX_MAX_KEYS} columns in an index"),
        ));
    }
    let columns = session.relations.columns(oid);
    let mut key_names: Vec<&str> = Vec::with_capacity(s.index_params.len());
    let mut key_sql: Vec<String> = Vec::with_capacity(s.index_params.len());
    for param in &s.index_params {
        let Node::IndexElem {
            name,
            expr,
            collation,
            opclass,
            opclassopts,
            ordering,
            nulls_ordering,
            location,
            ..
        } = tree.get(*param)?
        else {
            return Err(Error::unsupported("this index element"));
        };
        if expr.is_some() {
            return Err(Error::unsupported("an expression index").at(*location));
        }
        if !collation.is_empty() || !opclass.is_empty() || !opclassopts.is_empty() {
            return Err(Error::unsupported("index collation or operator class").at(*location));
        }
        if *nulls_ordering != 0 {
            return Err(Error::unsupported("NULLS FIRST / NULLS LAST on an index").at(*location));
        }
        let Some(col) = name.as_deref() else {
            return Err(Error::unsupported("this index element").at(*location));
        };
        if !columns.iter().any(|c| c.name == col) {
            return Err(Error::new(
                sqlstate::UNDEFINED_COLUMN,
                format!("column \"{col}\" does not exist"),
            )
            .at(*location));
        }
        key_names.push(col);
        let dir = match *ordering {
            2 => " DESC",
            0 | 1 => "",
            _ => return Err(Error::unsupported("this index ordering").at(*location)),
        };
        key_sql.push(format!("{}{dir}", quoted(col)));
    }
    let public = session
        .relations
        .namespace("public")
        .ok_or_else(|| Error::unsupported("a database with no public schema"))?;
    let name = match &s.idxname {
        Some(given) => {
            if given.to_ascii_lowercase().ends_with("_pkey") {
                return Err(Error::new(
                    sqlstate::FEATURE_NOT_SUPPORTED,
                    "an index name ending in \"_pkey\" is reserved for primary keys".to_owned(),
                ));
            }
            given.clone()
        }
        None => {
            let mut chosen = None;
            for counter in 0u32..u32::MAX {
                let candidate = choose_index_name(table, &key_names, counter);
                if candidate.len() > NAME_MAX {
                    return Err(Error::unsupported("an index name this long"));
                }
                let taken = session.relations.index_in_namespace(public, &candidate)
                    || session.relations.index(oid, &candidate)
                    || session
                        .relations
                        .try_relation(public, &candidate)?
                        .is_some();
                if !taken {
                    chosen = Some(candidate);
                    break;
                }
            }
            chosen.ok_or_else(|| Error::unsupported("an index name this long"))?
        }
    };
    if name.len() > NAME_MAX {
        return Err(Error::unsupported("an index name this long"));
    }
    let exists = session.relations.index_in_namespace(public, &name)
        || session.relations.index(oid, &name)
        || session.relations.try_relation(public, &name)?.is_some();
    if exists {
        if s.if_not_exists {
            return Ok(Utility {
                sql: Vec::new(),
                notices: vec![Notice {
                    sqlstate: sqlstate::DUPLICATE_TABLE,
                    message: format!("relation \"{name}\" already exists, skipping"),
                }],
                tag: "CREATE INDEX",
                effect: Effect::None,
            });
        }
        return Err(Error::new(
            sqlstate::DUPLICATE_TABLE,
            format!("relation \"{name}\" already exists"),
        ));
    }
    let unique = if s.unique { "UNIQUE " } else { "" };
    let if_not_exists = if s.if_not_exists {
        "IF NOT EXISTS "
    } else {
        ""
    };
    let sql = format!(
        "CREATE {unique}INDEX {if_not_exists}{} ON {}({})",
        quoted(&name),
        quoted(table),
        key_sql.join(", "),
    );
    let effect = if s.unique {
        Effect::Keyed(name)
    } else {
        Effect::None
    };
    Ok(Utility::of(sql, "CREATE INDEX", effect))
}

/// Truncate `s` to the longest valid UTF-8 prefix of at most `max_bytes` bytes (`pg_mbcliplen`).
fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = 0usize;
    for (idx, ch) in s.char_indices() {
        let next = idx.saturating_add(ch.len_utf8());
        if next > max_bytes {
            break;
        }
        end = next;
    }
    s.get(..end).unwrap_or("")
}

/// `ChooseIndexName` / `ChooseIndexColumnNames` / `makeObjectName` (REL_19_0
/// `src/backend/commands/indexcmds.c`): disambiguate duplicate index column names (`k`, `k1`, ...),
/// join them into `name2`, then truncate `(table, name2)` on UTF-8 boundaries to fit `NAME_MAX`
/// bytes while preserving `_idx[counter]`.
fn choose_index_name(table: &str, key_names: &[&str], counter: u32) -> String {
    let mut col_names: Vec<String> = Vec::with_capacity(key_names.len());
    for &col in key_names {
        if !col_names.iter().any(|existing| existing == col) {
            col_names.push(col.to_owned());
            continue;
        }
        for suffix_num in 1u32..u32::MAX {
            let suffix = suffix_num.to_string();
            let prefix = truncate_utf8_bytes(col, NAME_MAX.saturating_sub(suffix.len()));
            let candidate = format!("{prefix}{suffix}");
            if !col_names.iter().any(|existing| existing == &candidate) {
                col_names.push(candidate);
                break;
            }
        }
    }
    let name2 = col_names.join("_");
    let label = if counter == 0 {
        "idx".to_owned()
    } else {
        format!("idx{counter}")
    };
    let overhead = label
        .len()
        .saturating_add(if name2.is_empty() { 1 } else { 2 });
    let avail = NAME_MAX.saturating_sub(overhead);
    let mut n1 = table.len();
    let mut n2 = name2.len();
    while n1.saturating_add(n2) > avail {
        if n1 > n2 {
            n1 = n1.saturating_sub(1);
        } else {
            n2 = n2.saturating_sub(1);
        }
    }
    let part1 = truncate_utf8_bytes(table, n1);
    if name2.is_empty() {
        format!("{part1}_{label}")
    } else {
        let part2 = truncate_utf8_bytes(&name2, n2);
        format!("{part1}_{part2}_{label}")
    }
}

/// `ATAddForeignKeyConstraint`'s checks (REL_19_0 src/backend/commands/tablecmds.c) that need
/// neither an operator family nor the constraint catalog, in its order: the referenced table (42P01;
/// 42501 for a system catalog), the referencing columns (`transformColumnNameList`, 42703), ON DELETE
/// SET's columns, every one the table's (42703) and then each one of the key's
/// (`validateFkOnDeleteSetColumns`, 42P10), the referenced columns (42703) or else the referenced
/// table's primary key (`transformFkeyGetPrimaryKey`, 42704), a unique key of exactly the referenced
/// columns (`transformFkeyCheckAttrs`, 42830; the only unique key a table here has is its primary
/// key), and as many referencing as referenced columns (42830). A key with PERIOD is refused 0A000
/// once its tables are found: a period is a column of a range type, which no table here has.
///
/// A key that passes them all lowers to the engine's `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN
/// KEY`, which checks every row the table holds (23503) and keeps the key in the table's schema,
/// naming the referenced columns: a key added by ADD PRIMARY KEY is a unique index, which the
/// engine finds by its columns. What the engine's key can't be is refused 0A000 after 19's checks:
/// MATCH FULL or PARTIAL (the engine matches SIMPLE), ON DELETE SET of some of the key's columns,
/// DEFERRABLE (SET CONSTRAINTS can't move it), NOT VALID (the engine checks every row) and NOT
/// ENFORCED. 19's check of the key's columns' types against their operator families (42804) needs
/// the casts' catalog: a key of columns of one type, or of two integer types, passes it, and any
/// other is refused 0A000. The engine writes `CONSTRAINT <name>` into the table's stored SQL, but
/// the keys it holds in memory carry no name, so 19's check of the name against the table's
/// constraints (42710) is not made.
fn add_foreign_key(
    tree: &Tree,
    table: &str,
    oid: u32,
    constraint: &Constraint,
    session: &Session<'_>,
) -> Result<Utility, Error> {
    let referenced = table_name(tree, constraint.pktable)?;
    let parent =
        user_table(session, None, referenced)?.ok_or_else(|| undefined_relation(referenced))?;
    if constraint.fk_with_period || constraint.pk_with_period {
        return Err(Error::unsupported("a foreign key with PERIOD").at(constraint.location));
    }
    let columns = session.relations.columns(oid);
    let referencing = attnums(&names(tree, &constraint.fk_attrs)?, &columns)?;
    let set = names(tree, &constraint.fk_del_set_cols)?;
    let set_attnums = attnums(&set, &columns)?;
    if let Some((name, _)) = set
        .iter()
        .zip(&set_attnums)
        .find(|(_, attnum)| !referencing.contains(attnum))
    {
        return Err(Error::new(
            sqlstate::INVALID_COLUMN_REFERENCE,
            format!(
                "column \"{name}\" referenced in ON DELETE SET action must be part of foreign key"
            ),
        ));
    }
    let key = session.relations.primary_key(parent);
    let referenced_keys = if constraint.pk_attrs.is_empty() {
        if key.is_empty() {
            return Err(Error::new(
                sqlstate::UNDEFINED_OBJECT,
                format!("there is no primary key for referenced table \"{referenced}\""),
            ));
        }
        key
    } else {
        let named = attnums(
            &names(tree, &constraint.pk_attrs)?,
            &session.relations.columns(parent),
        )?;
        let mut sorted = named.clone();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() != named.len() {
            return Err(Error::new(
                sqlstate::INVALID_FOREIGN_KEY,
                "foreign key referenced-columns list must not contain duplicates".to_owned(),
            ));
        }
        let mut unique = key;
        unique.sort_unstable();
        if sorted != unique {
            return Err(Error::new(
                sqlstate::INVALID_FOREIGN_KEY,
                format!(
                    "there is no unique constraint matching given keys for referenced table \"{referenced}\""
                ),
            ));
        }
        named
    };
    if referencing.len() != referenced_keys.len() {
        return Err(Error::new(
            sqlstate::INVALID_FOREIGN_KEY,
            "number of referencing and referenced columns for foreign key disagree".to_owned(),
        ));
    }
    let refuse = |what: &str| Err(Error::unsupported(what).at(constraint.location));
    if constraint.fk_matchtype != MATCH_SIMPLE {
        return refuse("a foreign key with MATCH FULL or MATCH PARTIAL");
    }
    if !set.is_empty() {
        return refuse("ON DELETE SET NULL or SET DEFAULT of some of a foreign key's columns");
    }
    if constraint.deferrable {
        return refuse("a DEFERRABLE foreign key");
    }
    if !constraint.is_enforced {
        return refuse("a NOT ENFORCED foreign key");
    }
    if constraint.skip_validation {
        return refuse("a NOT VALID foreign key");
    }
    // The key as the lowering below states it: any other field set (one this lowering doesn't
    // read, as INITIALLY DEFERRED without DEFERRABLE) is refused rather than dropped.
    let plain = Constraint {
        contype: FOREIGN,
        conname: constraint.conname.clone(),
        is_enforced: true,
        initially_valid: true,
        pktable: constraint.pktable,
        fk_attrs: constraint.fk_attrs.clone(),
        pk_attrs: constraint.pk_attrs.clone(),
        fk_matchtype: MATCH_SIMPLE,
        fk_upd_action: constraint.fk_upd_action,
        fk_del_action: constraint.fk_del_action,
        location: constraint.location,
        ..Constraint::default()
    };
    if plain != *constraint {
        return refuse("this foreign key");
    }
    let parent_columns = session.relations.columns(parent);
    let mut child_names = Vec::with_capacity(referencing.len());
    let mut parent_names = Vec::with_capacity(referenced_keys.len());
    for (child_at, parent_at) in referencing.iter().zip(&referenced_keys) {
        let (Some(child), Some(parent)) = (
            column_at(&columns, *child_at),
            column_at(&parent_columns, *parent_at),
        ) else {
            return refuse("a foreign key on a column the table doesn't have");
        };
        let integer = |oid| matches!(oid, type_oid::INT2 | type_oid::INT4 | type_oid::INT8);
        if child.type_oid != parent.type_oid
            && !(integer(child.type_oid) && integer(parent.type_oid))
        {
            return refuse("a foreign key between columns of different types");
        }
        child_names.push(quoted(&child.name));
        parent_names.push(quoted(&parent.name));
    }
    let mut sql = format!("ALTER TABLE {} ADD ", quoted(table));
    if let Some(name) = &constraint.conname {
        sql.push_str(&format!("CONSTRAINT {} ", quoted(name)));
    }
    sql.push_str(&format!(
        "FOREIGN KEY ({}) REFERENCES {}({})",
        child_names.join(", "),
        quoted(referenced),
        parent_names.join(", ")
    ));
    for (event, action) in [
        ("DELETE", constraint.fk_del_action),
        ("UPDATE", constraint.fk_upd_action),
    ] {
        let action = match action {
            ACTION_NO_ACTION => continue,
            ACTION_RESTRICT => "RESTRICT",
            ACTION_CASCADE => "CASCADE",
            ACTION_SET_NULL => "SET NULL",
            ACTION_SET_DEFAULT => "SET DEFAULT",
            _ => return refuse("this foreign key action"),
        };
        sql.push_str(&format!(" ON {event} {action}"));
    }
    Ok(Utility::of(sql, "ALTER TABLE", Effect::None))
}

/// The column at a 1-based attribute number.
fn column_at(columns: &[crate::Column], attnum: usize) -> Option<&crate::Column> {
    columns.get(attnum.checked_sub(1)?)
}

/// The column names a foreign key's list gives.
fn names<'a>(tree: &'a Tree, ids: &[NodeId]) -> Result<Vec<&'a str>, Error> {
    ids.iter()
        .map(|id| match tree.get(*id)? {
            Node::String(name) => Ok(name.as_str()),
            _ => Err(Error::unsupported("this foreign key's column")),
        })
        .collect()
}

/// `transformColumnNameList` for a foreign key: each named column's `attnum`, refused 42703 at the
/// first a table doesn't have.
fn attnums(names: &[&str], columns: &[crate::Column]) -> Result<Vec<usize>, Error> {
    names
        .iter()
        .map(|name| {
            columns
                .iter()
                .position(|c| c.name == *name)
                .and_then(|at| at.checked_add(1))
                .ok_or_else(|| {
                    Error::new(
                        sqlstate::UNDEFINED_COLUMN,
                        format!(
                            "column \"{name}\" referenced in foreign key constraint does not exist"
                        ),
                    )
                })
        })
        .collect()
}

/// A relation a statement names: the OID it resolves to, none where there is none. A catalog's refuses as 19's
/// (`RangeVarCallbackForTruncate`, `RangeVarCallbackForAlterRelation` and `ATAddForeignKeyConstraint`'s
/// check of the table a key references, tablecmds.c; `CheckDropPermissions`).
pub(crate) fn user_table(
    session: &Session<'_>,
    schema: Option<&str>,
    name: &str,
) -> Result<Option<u32>, Error> {
    let relations = session.relations;
    let found = session.relation(schema, name)?;
    if let Some(oid) = found
        && let Some((namespace, _)) = relations.name(oid)
        && relations.namespace("public") != Some(namespace)
    {
        return Err(Error::new(
            sqlstate::INSUFFICIENT_PRIVILEGE,
            format!("permission denied: \"{name}\" is a system catalog"),
        ));
    }
    Ok(found)
}

pub(crate) fn undefined_relation(name: &str) -> Error {
    Error::new(
        sqlstate::UNDEFINED_TABLE,
        format!("relation \"{name}\" does not exist"),
    )
}

/// `RemoveRelations` (tablecmds.c) of an IF EXISTS list: the tables there are, and a notice of each there isn't
/// (`DropErrorMsgNonExistent`).
fn drop_tables(tree: &Tree, objects: &[NodeId], session: &Session<'_>) -> Result<Utility, Error> {
    let mut sql = Vec::with_capacity(objects.len());
    let mut notices = Vec::new();
    let mut dropped: Vec<u32> = Vec::with_capacity(objects.len());
    for object in objects {
        let Node::List(parts) = tree.get(*object)? else {
            return Err(Error::unsupported("this DROP"));
        };
        let mut names = Vec::with_capacity(parts.len());
        for part in parts.iter().flatten() {
            match tree.get(*part)? {
                Node::String(name) => names.push(name.as_str()),
                _ => return Err(Error::unsupported("this DROP")),
            }
        }
        let (schema, table) = match names.as_slice() {
            [table] => (None, *table),
            [schema, table] => (Some(*schema), *table),
            _ => return Err(Error::unsupported("a name of this many parts")),
        };
        if let Some(schema) = schema
            && session.relations.namespace(schema).is_none()
        {
            notices.push(Notice {
                sqlstate: "00000",
                message: format!("schema \"{schema}\" does not exist, skipping"),
            });
            continue;
        }
        match user_table(session, schema, table)? {
            None => notices.push(Notice {
                sqlstate: "00000",
                message: format!("table \"{table}\" does not exist, skipping"),
            }),
            Some(oid) if dropped.contains(&oid) => {}
            Some(oid) => {
                dropped.push(oid);
                sql.push(format!("DROP TABLE {}", quoted(table)));
            }
        }
    }
    Ok(Utility {
        sql,
        notices,
        tag: "DROP TABLE",
        effect: Effect::None,
    })
}

/// `ExecuteTruncate` (tablecmds.c): every row of the tables deleted. RESTART IDENTITY changes nothing here: no column
/// has a sequence. CASCADE is refused 0A000: it truncates the tables whose foreign keys reference these, and
/// [`crate::Relations`] does not say which tables those are. Without CASCADE, 19 refuses 0A000 a table a key of a
/// table outside the list references (`heap_truncate_check_FKs`); that check, which needs the same catalog, is not
/// made here, and the rows go as a DELETE's do: where the session's engine checks keys, it refuses a DELETE that
/// would leave a referencing row without its parent (23503).
fn truncate(
    tree: &Tree,
    relations: &[NodeId],
    behavior: i32,
    session: &Session<'_>,
) -> Result<Utility, Error> {
    if behavior == DROP_CASCADE {
        return Err(Error::unsupported("TRUNCATE ... CASCADE"));
    }
    let mut sql = Vec::with_capacity(relations.len());
    let mut emptied: Vec<u32> = Vec::with_capacity(relations.len());
    for relation in relations {
        let table = table_name(tree, Some(*relation))?;
        let oid = user_table(session, None, table)?.ok_or_else(|| undefined_relation(table))?;
        if !emptied.contains(&oid) {
            emptied.push(oid);
            sql.push(format!("DELETE FROM {}", quoted(table)));
        }
    }
    Ok(Utility {
        sql,
        notices: Vec::new(),
        tag: "TRUNCATE TABLE",
        effect: Effect::Emptied(emptied),
    })
}

/// VACUUM (`vacuumcmd`) or ANALYZE of tables (`ExecVacuum`, src/backend/commands/vacuum.c), every table's
/// where none is named: the tables are looked up, VACUUM's dead versions are left to the versioned storage,
/// which reclaims its own, and ANALYZE, alone or VACUUM's option, is the engine's of each table, whose
/// statistics (`sqlite_stat1`) its planner chooses indexes by. Its tag is VACUUM's or ANALYZE's
/// (`CreateCommandTag`, src/backend/tcop/utility.c).
fn vacuum(
    tree: &Tree,
    options: &[NodeId],
    rels: &[NodeId],
    vacuumcmd: bool,
    session: &Session<'_>,
) -> Result<Utility, Error> {
    let mut analyze = !vacuumcmd;
    let tag = if vacuumcmd { "VACUUM" } else { "ANALYZE" };
    for option in options {
        match tree.get(*option)? {
            Node::DefElem {
                defnamespace: None,
                defname,
                arg: None,
                defaction: 0,
                ..
            } if vacuumcmd && defname == "analyze" => analyze = true,
            _ => return Err(Error::unsupported(&format!("this {tag} option"))),
        }
    }
    if rels.is_empty() {
        if !analyze {
            return Err(Error::unsupported("VACUUM of every table"));
        }
        return Ok(Utility {
            sql: vec!["ANALYZE".to_owned()],
            notices: Vec::new(),
            tag,
            effect: Effect::None,
        });
    }
    let mut sql = Vec::new();
    let mut analyzed: Vec<u32> = Vec::with_capacity(rels.len());
    for rel in rels {
        let Node::VacuumRelation {
            relation,
            oid: 0,
            va_cols,
        } = tree.get(*rel)?
        else {
            return Err(Error::unsupported(&format!("this {tag}")));
        };
        if !va_cols.is_empty() {
            return Err(Error::unsupported(&format!("{tag} of a list of columns")));
        }
        let table = table_name(tree, *relation)?;
        let oid = user_table(session, None, table)?.ok_or_else(|| undefined_relation(table))?;
        if analyze && !analyzed.contains(&oid) {
            analyzed.push(oid);
            sql.push(format!("ANALYZE {}", quoted(table)));
        }
    }
    Ok(Utility {
        sql,
        notices: Vec::new(),
        tag,
        effect: Effect::None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, Relations};
    use amphora_pg_catalog::{PG_CATALOG_NAMESPACE, SearchPath};
    use amphora_pg_parser::gram;

    struct Public;

    impl Relations for Public {
        fn namespace(&self, name: &str) -> Option<u32> {
            match name {
                "pg_catalog" => Some(PG_CATALOG_NAMESPACE),
                "public" => Some(2200),
                _ => None,
            }
        }

        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            match (namespace, name) {
                (PG_CATALOG_NAMESPACE, "pg_class") => Some(1259),
                (2200, "t") => Some(16384),
                (2200, "p") => Some(16385),
                _ => None,
            }
        }

        fn name(&self, oid: u32) -> Option<(u32, String)> {
            match oid {
                1259 => Some((PG_CATALOG_NAMESPACE, "pg_class".to_owned())),
                16384 => Some((2200, "t".to_owned())),
                16385 => Some((2200, "p".to_owned())),
                _ => None,
            }
        }

        fn namespace_name(&self, oid: u32) -> Option<String> {
            match oid {
                PG_CATALOG_NAMESPACE => Some("pg_catalog".to_owned()),
                2200 => Some("public".to_owned()),
                _ => None,
            }
        }

        fn columns(&self, oid: u32) -> Vec<Column> {
            let columns: &[(&str, bool, u32)] = match oid {
                1259 => &[
                    ("oid", true, type_oid::INT4),
                    ("relname", true, type_oid::INT4),
                ],
                16385 => &[
                    ("pid", true, type_oid::INT4),
                    ("other", false, type_oid::INT4),
                ],
                _ => &[
                    ("aid", true, type_oid::INT4),
                    ("bid", false, type_oid::INT4),
                    ("big", false, type_oid::INT8),
                    ("note", false, type_oid::TEXT),
                ],
            };
            columns
                .iter()
                .map(|(name, not_null, type_oid)| Column {
                    name: (*name).to_owned(),
                    type_oid: *type_oid,
                    typmod: -1,
                    not_null: *not_null,
                })
                .collect()
        }

        /// `p`'s key is `pid`, and `pg_class`'s its `oid` (`pg_class_oid_index`); `t` has none.
        fn primary_key(&self, relation: u32) -> Vec<usize> {
            match relation {
                1259 | 16385 => vec![1],
                _ => Vec::new(),
            }
        }
    }

    fn lowered(sql: &str) -> Result<Option<Utility>, Error> {
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| Public.namespace(name));
        let session = Session {
            path: &path,
            relations: &Public,
            time_zone: &zone,
            now: None,
        };
        let (tree, statements) = gram::parse(sql.as_bytes()).expect(sql);
        utility(&tree, statements[0], &session)
    }

    /// T-PG.9.3: pgbench's table and its primary key lower to the engine's, each type by its name in
    /// `pg_type`, and a statement analysis types is not a utility statement.
    #[test]
    fn t_pg_9_3_pgbench_tables_and_keys_lower_to_the_engines() {
        assert_eq!(
            lowered("create table pgbench_tellers(tid int not null,bid int,mtime timestamp,filler char(84)) with (fillfactor=100)").unwrap(),
            Some(Utility::of(
                "CREATE TABLE \"pgbench_tellers\"(\"tid\" int4 NOT NULL, \"bid\" int4, \"mtime\" timestamp, \"filler\" bpchar(84))".to_owned(),
                "CREATE TABLE",
                Effect::Created("pgbench_tellers".to_owned()),
            ))
        );
        assert_eq!(
            lowered("alter table t add primary key (aid)").unwrap(),
            Some(Utility::of(
                "CREATE UNIQUE INDEX \"t_pkey\" ON \"t\"(\"aid\")".to_owned(),
                "ALTER TABLE",
                Effect::Keyed("t_pkey".to_owned()),
            ))
        );
        assert_eq!(lowered("SELECT 1").unwrap(), None);
    }

    /// T-PG.9.3: what isn't built refuses `0A000`, and what 19 refuses carries its SQLSTATE.
    #[test]
    fn t_pg_9_3_other_tables_and_keys_are_refused() {
        for (sql, sqlstate) in [
            ("create table t(a int)", sqlstate::DUPLICATE_TABLE),
            ("create table u(a int, a int)", sqlstate::DUPLICATE_COLUMN),
            ("create table u(a nosuch)", sqlstate::UNDEFINED_OBJECT),
            (
                "create table u(a char(0))",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            ("create table u(a serial)", sqlstate::FEATURE_NOT_SUPPORTED),
            ("create table u(a uuid)", sqlstate::FEATURE_NOT_SUPPORTED),
            (
                "create table u(a int) with (fillfactor=5)",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "create table u(a int) with (fillfactor=100, fillfactor=90)",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            (
                "create table u(a int) with (nosuch=1)",
                sqlstate::INVALID_PARAMETER_VALUE,
            ),
            ("vacuum analyze u", sqlstate::UNDEFINED_TABLE),
            ("truncate table t, u", sqlstate::UNDEFINED_TABLE),
            (
                "alter table u add primary key (aid)",
                sqlstate::UNDEFINED_TABLE,
            ),
            (
                "alter table t add primary key (nope)",
                sqlstate::UNDEFINED_COLUMN,
            ),
            ("create index i1 on u(aid)", sqlstate::UNDEFINED_TABLE),
            ("create index i1 on t(nope)", sqlstate::UNDEFINED_COLUMN),
            ("create index t on t(aid)", sqlstate::DUPLICATE_TABLE),
            (
                "create index i1 on t using hash (aid)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "create index concurrently i1 on t(aid)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "create index i1 on t(aid) where aid > 0",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate), "{sql}");
        }
        // Nullable column ADD PRIMARY KEY adds NOT NULL before creating the unique index.
        assert_eq!(
            lowered("alter table t add primary key (bid)").unwrap(),
            Some(Utility {
                sql: vec![
                    "ALTER TABLE \"t\" ALTER COLUMN \"bid\" TO \"bid\" int4 NOT NULL".to_owned(),
                    "CREATE UNIQUE INDEX \"t_pkey\" ON \"t\"(\"bid\")".to_owned(),
                ],
                notices: Vec::new(),
                tag: "ALTER TABLE",
                effect: Effect::Keyed("t_pkey".to_owned()),
            })
        );
        // Multi-column composite ADD PRIMARY KEY preserves exact PK column order (`AC-T1.14.2`).
        assert_eq!(
            lowered("alter table t add primary key (aid, bid)").unwrap(),
            Some(Utility {
                sql: vec![
                    "ALTER TABLE \"t\" ALTER COLUMN \"bid\" TO \"bid\" int4 NOT NULL".to_owned(),
                    "CREATE UNIQUE INDEX \"t_pkey\" ON \"t\"(\"aid\", \"bid\")".to_owned(),
                ],
                notices: Vec::new(),
                tag: "ALTER TABLE",
                effect: Effect::Keyed("t_pkey".to_owned()),
            })
        );
        // CREATE [UNIQUE] INDEX [IF NOT EXISTS] lowers cleanly.
        assert_eq!(
            lowered("create index on t(aid, bid desc)").unwrap(),
            Some(Utility::of(
                "CREATE INDEX \"t_aid_bid_idx\" ON \"t\"(\"aid\", \"bid\" DESC)".to_owned(),
                "CREATE INDEX",
                Effect::None,
            ))
        );
        assert_eq!(
            lowered("create unique index idx_u on t(aid)").unwrap(),
            Some(Utility::of(
                "CREATE UNIQUE INDEX \"idx_u\" ON \"t\"(\"aid\")".to_owned(),
                "CREATE INDEX",
                Effect::Keyed("idx_u".to_owned()),
            ))
        );
        assert_eq!(
            lowered("create index if not exists t on t(aid)").unwrap(),
            Some(Utility {
                sql: Vec::new(),
                notices: vec![Notice {
                    sqlstate: sqlstate::DUPLICATE_TABLE,
                    message: "relation \"t\" already exists, skipping".to_owned(),
                }],
                tag: "CREATE INDEX",
                effect: Effect::None,
            })
        );
        // Reserved `_pkey` index names fail closed 0A000 so user indexes never spoof PKs.
        for sql in [
            "create index t_pkey on t(aid)",
            "create unique index if not exists custom_pkey on t(aid)",
        ] {
            assert_eq!(
                lowered(sql).map_err(|e| e.sqlstate),
                Err(sqlstate::FEATURE_NOT_SUPPORTED),
                "{sql}"
            );
        }
        // `IF NOT EXISTS` emits `IF NOT EXISTS` in lowered SQL so cross-table name collisions are no-ops.
        assert_eq!(
            lowered("create index if not exists ix_cross on t(aid)").unwrap(),
            Some(Utility::of(
                "CREATE INDEX IF NOT EXISTS \"ix_cross\" ON \"t\"(\"aid\")".to_owned(),
                "CREATE INDEX",
                Effect::None,
            ))
        );
        // Anonymous index auto-naming picks `<table>_<cols>_idx1` when `<table>_<cols>_idx` exists.
        struct WithExistingIndex;
        impl Relations for WithExistingIndex {
            fn namespace(&self, name: &str) -> Option<u32> {
                Public.namespace(name)
            }
            fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
                Public.relation(namespace, name)
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                Public.name(oid)
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                Public.namespace_name(oid)
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                Public.columns(oid)
            }
            fn index(&self, relation: u32, name: &str) -> bool {
                relation == 16384 && name == "t_aid_idx"
            }
        }
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |n| {
            WithExistingIndex.namespace(n)
        });
        let session = Session {
            path: &path,
            relations: &WithExistingIndex,
            time_zone: &zone,
            now: None,
        };
        let (tree, stmts) = gram::parse(b"create index on t(aid)").unwrap();
        assert_eq!(
            utility(&tree, stmts[0], &session).unwrap(),
            Some(Utility::of(
                "CREATE INDEX \"t_aid_idx1\" ON \"t\"(\"aid\")".to_owned(),
                "CREATE INDEX",
                Effect::None,
            ))
        );
    }

    /// T-PG.9.3: a primary key named as 19 names it by default lowers as the unnamed one does, and
    /// one named otherwise, or DEFERRABLE, refuses 0A000 after its table is found.
    #[test]
    fn t_pg_9_3_named_primary_keys() {
        assert_eq!(
            lowered("alter table t add constraint t_pkey primary key (aid)").unwrap(),
            lowered("alter table t add primary key (aid)").unwrap(),
        );
        for (sql, sqlstate) in [
            (
                "alter table t add constraint other primary key (aid)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "alter table t add primary key (aid) deferrable",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "alter table u add constraint k primary key (aid) deferrable",
                sqlstate::UNDEFINED_TABLE,
            ),
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate), "{sql}");
        }
    }

    /// T-PG.9.3: ALTER TABLE ADD FOREIGN KEY refuses a statement that fails one of
    /// ATAddForeignKeyConstraint's checks `add_foreign_key` makes (the tables, the referencing and
    /// referenced columns, the referenced key, the column counts) with the SQLSTATE a 19.0 server
    /// answered, in 19's order.
    #[test]
    fn t_pg_9_3_foreign_keys_are_checked_as_19_checks_them() {
        for (sql, sqlstate) in [
            (
                "alter table u add constraint k foreign key (bid) references p",
                sqlstate::UNDEFINED_TABLE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references nosuch",
                sqlstate::UNDEFINED_TABLE,
            ),
            (
                "alter table t add constraint k foreign key (nope) references p",
                sqlstate::UNDEFINED_COLUMN,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p (nope)",
                sqlstate::UNDEFINED_COLUMN,
            ),
            (
                "alter table t add constraint k foreign key (bid) references t",
                sqlstate::UNDEFINED_OBJECT,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p (other)",
                sqlstate::INVALID_FOREIGN_KEY,
            ),
            (
                "alter table t add constraint k foreign key (aid, bid) references p (pid, pid)",
                sqlstate::INVALID_FOREIGN_KEY,
            ),
            (
                "alter table t add constraint k foreign key (aid, bid) references p",
                sqlstate::INVALID_FOREIGN_KEY,
            ),
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate), "{sql}");
        }
    }

    /// T-PG.9.3: a foreign key that passes 19's checks lowers to the engine's ADD CONSTRAINT ...
    /// FOREIGN KEY, naming the referenced key's columns (pgbench's `references pgbench_branches`
    /// names none) and each action but NO ACTION, as 19 keeps it.
    #[test]
    fn t_pg_9_3_foreign_keys_lower_to_the_engines() {
        for (sql, engine) in [
            (
                "alter table t add constraint t_bid_fkey foreign key (bid) references p",
                "ALTER TABLE \"t\" ADD CONSTRAINT \"t_bid_fkey\" FOREIGN KEY (\"bid\") REFERENCES \"p\"(\"pid\")",
            ),
            (
                "alter table t add constraint k foreign key (bid) references p (pid)",
                "ALTER TABLE \"t\" ADD CONSTRAINT \"k\" FOREIGN KEY (\"bid\") REFERENCES \"p\"(\"pid\")",
            ),
            (
                "alter table t add foreign key (bid) references p on delete cascade",
                "ALTER TABLE \"t\" ADD FOREIGN KEY (\"bid\") REFERENCES \"p\"(\"pid\") ON DELETE CASCADE",
            ),
            (
                "alter table t add foreign key (bid) references p on delete set null on update restrict",
                "ALTER TABLE \"t\" ADD FOREIGN KEY (\"bid\") REFERENCES \"p\"(\"pid\") ON DELETE SET NULL ON UPDATE RESTRICT",
            ),
            (
                "alter table t add foreign key (bid) references p on delete set default on update cascade",
                "ALTER TABLE \"t\" ADD FOREIGN KEY (\"bid\") REFERENCES \"p\"(\"pid\") ON DELETE SET DEFAULT ON UPDATE CASCADE",
            ),
            (
                "alter table t add foreign key (bid) references p match simple on delete no action on update no action",
                "ALTER TABLE \"t\" ADD FOREIGN KEY (\"bid\") REFERENCES \"p\"(\"pid\")",
            ),
            (
                "alter table t add foreign key (big) references p",
                "ALTER TABLE \"t\" ADD FOREIGN KEY (\"big\") REFERENCES \"p\"(\"pid\")",
            ),
        ] {
            assert_eq!(
                lowered(sql).unwrap(),
                Some(Utility::of(engine.to_owned(), "ALTER TABLE", Effect::None)),
                "{sql}"
            );
        }
    }

    /// T-PG.9.3: a foreign key the engine's can't be is refused 0A000 after all of 19's checks: MATCH
    /// FULL or PARTIAL, DEFERRABLE, NOT VALID, NOT ENFORCED, and columns of different types other
    /// than two integer types (19 takes text referencing int4 to 42804).
    #[test]
    fn t_pg_9_3_foreign_keys_the_engine_cant_keep_are_refused_0a000() {
        for sql in [
            "alter table t add foreign key (bid) references p match full",
            "alter table t add foreign key (bid) references p deferrable",
            "alter table t add foreign key (bid) references p deferrable initially deferred",
            "alter table t add foreign key (bid) references p not valid",
            "alter table t add foreign key (bid) references p not enforced",
            "alter table t add foreign key (note) references p",
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate::FEATURE_NOT_SUPPORTED), "{sql}");
        }
    }

    /// The statement `sql` parses to, under its RawStmt.
    fn parsed_statement(sql: &str) -> (Tree, NodeId) {
        let (tree, statements) = gram::parse(sql.as_bytes()).expect(sql);
        let Node::RawStmt {
            stmt: Some(stmt), ..
        } = tree.get(statements[0]).unwrap()
        else {
            panic!("expected a statement: {sql}");
        };
        let stmt = *stmt;
        (tree, stmt)
    }

    fn with_session<T>(f: impl FnOnce(&Session<'_>) -> T) -> T {
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| Public.namespace(name));
        f(&Session {
            path: &path,
            relations: &Public,
            time_zone: &zone,
            now: None,
        })
    }

    /// T-PG.9.3 (REV-PG-W3A-ENGINE-FK P2): do TRUNCATE with CASCADE (`DROP_CASCADE`, which the
    /// grammar's port doesn't build yet), expect 0A000, since the tables whose keys reference these
    /// are not known here to truncate with them; do it plain, expect each table's rows deleted once.
    #[test]
    fn t_pg_9_3_truncate_cascade_is_refused_0a000() {
        let (tree, stmt) = parsed_statement("truncate table t, p, t");
        let Node::TruncateStmt { relations, .. } = tree.get(stmt).unwrap() else {
            panic!("expected TRUNCATE");
        };
        with_session(|session| {
            let refused = truncate(&tree, relations, DROP_CASCADE, session).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate::FEATURE_NOT_SUPPORTED));
            let lowered = truncate(&tree, relations, 0, session).unwrap();
            assert_eq!(
                lowered.sql,
                vec![
                    "DELETE FROM \"t\"".to_owned(),
                    "DELETE FROM \"p\"".to_owned()
                ]
            );
            assert_eq!(lowered.effect, Effect::Emptied(vec![16384, 16385]));
        });
        assert_eq!(
            lowered("truncate table t, p, t").unwrap().unwrap().sql,
            vec![
                "DELETE FROM \"t\"".to_owned(),
                "DELETE FROM \"p\"".to_owned()
            ]
        );
    }

    /// T-PG.9.3 (REV-PG-W3A-ENGINE-FK P2): do add a foreign key whose parse sets a field the
    /// lowering doesn't read, expect 0A000 rather than a key lowered without it; the same key with
    /// the field unset lowers.
    #[test]
    fn t_pg_9_3_a_foreign_key_field_the_lowering_doesnt_read_is_refused_0a000() {
        let (tree, stmt) = parsed_statement("alter table t add foreign key (bid) references p");
        let Node::AlterTableStmt { cmds, .. } = tree.get(stmt).unwrap() else {
            panic!("expected ALTER TABLE");
        };
        let Node::AlterTableCmd { def: Some(def), .. } = tree.get(cmds[0]).unwrap() else {
            panic!("expected one command");
        };
        let Node::Constraint(parsed) = tree.get(*def).unwrap() else {
            panic!("expected a constraint");
        };
        with_session(|session| {
            assert!(add_foreign_key(&tree, "t", 16384, parsed, session).is_ok());
            let unread: [fn(&mut Constraint); 3] = [
                |c| c.initdeferred = true,
                |c| c.nulls_not_distinct = true,
                |c| c.indexname = Some("i".to_owned()),
            ];
            for set in unread {
                let mut constraint = (**parsed).clone();
                set(&mut constraint);
                let refused = add_foreign_key(&tree, "t", 16384, &constraint, session)
                    .map_err(|e| e.sqlstate);
                assert_eq!(
                    refused,
                    Err(sqlstate::FEATURE_NOT_SUPPORTED),
                    "{constraint:?}"
                );
            }
        });
    }

    /// T-PG.9.3: a system catalog, as the table altered (`RangeVarCallbackForAlterRelation`) or the
    /// table a foreign key references (`ATAddForeignKeyConstraint`), refuses 42501 before any of its
    /// columns or keys is looked at, the table altered first; each SQLSTATE a 19.0 server's.
    #[test]
    fn t_pg_9_3_system_catalogs_are_refused_before_their_columns() {
        for (sql, sqlstate) in [
            (
                "alter table pg_class add primary key (oid)",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table pg_class add primary key (nope)",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table pg_class add constraint k foreign key (nope) references p",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table pg_class add constraint k foreign key (bid) references nosuch",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table nosuch add constraint k foreign key (bid) references pg_class",
                sqlstate::UNDEFINED_TABLE,
            ),
            (
                "alter table t add constraint k foreign key (nope) references pg_class",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references pg_class (relname)",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references pg_class",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references pg_class on delete set null (nope)",
                sqlstate::INSUFFICIENT_PRIVILEGE,
            ),
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate), "{sql}");
        }
    }

    /// T-PG.9.3: ON DELETE SET NULL and SET DEFAULT's columns are checked where 19 checks them, after
    /// the referencing columns and before the referenced key: every one the table's (42703), then
    /// each one of the foreign key's (`validateFkOnDeleteSetColumns`, 42P10); each SQLSTATE a 19.0
    /// server's.
    #[test]
    fn t_pg_9_3_on_delete_set_columns_are_checked_as_19_checks_them() {
        for (sql, sqlstate) in [
            (
                "alter table t add constraint k foreign key (bid) references p on delete set null (nope)",
                sqlstate::UNDEFINED_COLUMN,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p on delete set null (aid)",
                sqlstate::INVALID_COLUMN_REFERENCE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p on delete set default (aid)",
                sqlstate::INVALID_COLUMN_REFERENCE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p on delete set null (aid, nope)",
                sqlstate::UNDEFINED_COLUMN,
            ),
            (
                "alter table t add constraint k foreign key (bid) references t on delete set null (nope)",
                sqlstate::UNDEFINED_COLUMN,
            ),
            (
                "alter table t add constraint k foreign key (bid) references t on delete set null (aid)",
                sqlstate::INVALID_COLUMN_REFERENCE,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p (nope) on delete set null (aid)",
                sqlstate::INVALID_COLUMN_REFERENCE,
            ),
            (
                "alter table t add constraint k foreign key (aid, bid) references p on delete set null (nope)",
                sqlstate::UNDEFINED_COLUMN,
            ),
            (
                "alter table t add constraint k foreign key (aid, bid) references p on delete set null (aid)",
                sqlstate::INVALID_FOREIGN_KEY,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p on delete set null (bid)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "alter table t add constraint k foreign key (bid) references p on delete set null (bid, bid)",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate), "{sql}");
        }
    }

    /// T-PG.9.3: what isn't built is refused 0A000 whole, before any of it lowers: an ALTER TABLE of
    /// several commands (19 runs the first; it refuses the second 42P16, for its second key) and a
    /// foreign key with PERIOD (19 refuses this one 42830, its two columns against `p`'s one).
    #[test]
    fn t_pg_9_3_several_commands_and_period_keys_are_refused_0a000() {
        for sql in [
            "alter table t add primary key (aid), add foreign key (bid) references p",
            "alter table t add primary key (aid), add primary key (bid)",
            "alter table t add foreign key (aid, period bid) references p",
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate::FEATURE_NOT_SUPPORTED), "{sql}");
        }
    }
    /// T-PG.9.3: ANALYZE, alone or VACUUM's option, is the engine's ANALYZE of each table named once,
    /// or of every table where none is: tagged ANALYZE alone and VACUUM as VACUUM's option
    /// (`CreateCommandTag`); a plain VACUUM looks its tables up and runs nothing; a table that isn't
    /// there is 42P01, and a column list or another option 0A000.
    #[test]
    fn t_pg_9_3_analyze_and_vacuum_analyze_lower_to_the_engines_analyze() {
        let got = |sql: &str| {
            let utility = lowered(sql).expect(sql).expect(sql);
            (utility.sql, utility.tag)
        };
        let analyze = |tables: &[&str]| -> Vec<String> {
            tables.iter().map(|t| format!("ANALYZE \"{t}\"")).collect()
        };
        assert_eq!(got("analyze t"), (analyze(&["t"]), "ANALYZE"));
        assert_eq!(got("ANALYZE t, p, t"), (analyze(&["t", "p"]), "ANALYZE"));
        assert_eq!(got("analyze"), (vec!["ANALYZE".to_owned()], "ANALYZE"));
        assert_eq!(got("vacuum analyze t"), (analyze(&["t"]), "VACUUM"));
        assert_eq!(
            got("vacuum analyze"),
            (vec!["ANALYZE".to_owned()], "VACUUM")
        );
        assert_eq!(got("vacuum t"), (Vec::<String>::new(), "VACUUM"));
        for (sql, state) in [
            ("analyze u", sqlstate::UNDEFINED_TABLE),
            ("vacuum analyze u", sqlstate::UNDEFINED_TABLE),
            ("analyze t (a)", sqlstate::FEATURE_NOT_SUPPORTED),
            ("vacuum", sqlstate::FEATURE_NOT_SUPPORTED),
        ] {
            let refused = lowered(sql).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(state), "{sql}");
        }
        for (sql, message) in [
            (
                "analyze t (a)",
                "ANALYZE of a list of columns is not supported yet",
            ),
            (
                "vacuum analyze t (a)",
                "VACUUM of a list of columns is not supported yet",
            ),
        ] {
            let refused = lowered(sql).map(|_| ()).map_err(|e| e.message);
            assert_eq!(refused, Err(message.to_owned()), "{sql}");
        }
    }

    /// T-PG.9.3: index names share the schema namespace across tables (`Relations::index_in_namespace`)
    /// and anonymous names longer than `NAME_MAX` (63 bytes) truncate components to keep `_idx[N]`.
    #[test]
    fn t_pg_9_3_index_namespace_and_long_generated_names() {
        struct NsRelations {
            long_table: String,
        }
        impl Relations for NsRelations {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
                if namespace != 2200 {
                    return None;
                }
                if name == "az" {
                    Some(20001)
                } else if name == "bz" {
                    Some(20002)
                } else if name == self.long_table {
                    Some(20003)
                } else {
                    None
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                match oid {
                    20001 => Some((2200, "az".to_owned())),
                    20002 => Some((2200, "bz".to_owned())),
                    20003 => Some((2200, self.long_table.clone())),
                    _ => None,
                }
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, _oid: u32) -> Vec<Column> {
                vec![Column {
                    name: "k".to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                }]
            }
            fn index(&self, relation: u32, name: &str) -> bool {
                relation == 20001 && matches!(name, "bz_k_idx" | "foo_a")
            }
            fn index_in_namespace(&self, namespace: u32, name: &str) -> bool {
                namespace == 2200 && matches!(name, "bz_k_idx" | "foo_a")
            }
        }
        let rels = NsRelations {
            long_table: "a".repeat(60),
        };
        let run = |sql: &str| -> Result<Option<Utility>, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "postgres", None, |n| rels.namespace(n));
            let session = Session {
                path: &path,
                relations: &rels,
                time_zone: &zone,
                now: None,
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
            utility(&tree, stmts[0], &session)
        };

        // Cross-table collision on `bz_k_idx` (owned by `az`) advances anonymous index to `bz_k_idx1`.
        assert_eq!(
            run("CREATE UNIQUE INDEX ON bz(k)").unwrap(),
            Some(Utility::of(
                "CREATE UNIQUE INDEX \"bz_k_idx1\" ON \"bz\"(\"k\")".to_owned(),
                "CREATE INDEX",
                Effect::Keyed("bz_k_idx1".to_owned()),
            ))
        );
        // Explicit duplicate index name across tables refuses with 42P07; IF NOT EXISTS emits notice + no-op.
        assert_eq!(
            run("CREATE INDEX foo_a ON bz(k)").unwrap_err().sqlstate,
            sqlstate::DUPLICATE_TABLE
        );
        let ine = run("CREATE INDEX IF NOT EXISTS foo_a ON bz(k)")
            .unwrap()
            .unwrap();
        assert!(ine.sql.is_empty());
        assert_eq!(
            ine.notices,
            [Notice {
                sqlstate: sqlstate::DUPLICATE_TABLE,
                message: "relation \"foo_a\" already exists, skipping".to_owned(),
            }]
        );
        // Column validation still runs before IF NOT EXISTS skip.
        assert_eq!(
            run("CREATE INDEX IF NOT EXISTS foo_a ON bz(no_such_col)")
                .unwrap_err()
                .sqlstate,
            sqlstate::UNDEFINED_COLUMN
        );

        // 60-byte table name truncates component instead of slicing off `_idx`, fitting within 63 bytes.
        let long_sql = format!("CREATE UNIQUE INDEX ON {}(k)", rels.long_table);
        let long_out = run(&long_sql).unwrap().unwrap();
        let expected_name = format!("{}_k_idx", "a".repeat(57));
        assert_eq!(expected_name.len(), 63);
        assert_eq!(
            long_out.sql,
            [format!(
                "CREATE UNIQUE INDEX \"{expected_name}\" ON \"{}\"(\"k\")",
                rels.long_table
            )]
        );
    }

    /// W4-B4a2-FIX-3 (`T-PG.9.3`): case-insensitive `_pkey` reserved-name guard and PG 19
    /// `ChooseIndexName` / `makeObjectName` disambiguation for repeated columns and 63-byte
    /// multi-column / UTF-8 truncation.
    #[test]
    fn t_pg_9_3_w4_b4a2_fix3_index_naming_and_pkey_guard() {
        struct MultiIdxRelations {
            long_table: String,
            long_c1: String,
            long_c2: String,
            utf8_table: String,
            utf8_c1: String,
        }
        impl Relations for MultiIdxRelations {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
                if namespace != 2200 {
                    return None;
                }
                if name == "indexlist" {
                    Some(21001)
                } else if name == self.long_table {
                    Some(21002)
                } else if name == self.utf8_table {
                    Some(21003)
                } else {
                    None
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                match oid {
                    21001 => Some((2200, "indexlist".to_owned())),
                    21002 => Some((2200, self.long_table.clone())),
                    21003 => Some((2200, self.utf8_table.clone())),
                    _ => None,
                }
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                let col = |name: &str| Column {
                    name: name.to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                };
                match oid {
                    21001 => vec![col("k"), col("v")],
                    21002 => vec![col(&self.long_c1), col(&self.long_c2)],
                    21003 => vec![col(&self.utf8_c1), col("c")],
                    _ => Vec::new(),
                }
            }
        }
        let rels = MultiIdxRelations {
            long_table: "x".repeat(45),
            long_c1: "y".repeat(34),
            long_c2: "z".repeat(35),
            utf8_table: format!("a{}", "é".repeat(26)),
            utf8_c1: format!("b{}", "é".repeat(26)),
        };
        let run = |sql: &str| -> Result<Option<Utility>, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "postgres", None, |n| rels.namespace(n));
            let session = Session {
                path: &path,
                relations: &rels,
                time_zone: &zone,
                now: None,
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
            utility(&tree, stmts[0], &session)
        };

        // Case-insensitive `_pkey` reserved-name refusal.
        assert_eq!(
            run("CREATE UNIQUE INDEX \"indexlist_PKEY\" ON indexlist(k)")
                .unwrap_err()
                .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            run("CREATE INDEX \"IndexList_PKey\" ON indexlist(k)")
                .unwrap_err()
                .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // Repeated columns disambiguate `k, k` -> `indexlist_k_k1_idx` and `k, k, k` -> `indexlist_k_k1_k2_idx`.
        let dup2 = run("CREATE INDEX ON indexlist(k, k)").unwrap().unwrap();
        assert_eq!(
            dup2.sql,
            ["CREATE INDEX \"indexlist_k_k1_idx\" ON \"indexlist\"(\"k\", \"k\")"]
        );
        let dup3 = run("CREATE INDEX ON indexlist(k, k, k)").unwrap().unwrap();
        assert_eq!(
            dup3.sql,
            ["CREATE INDEX \"indexlist_k_k1_k2_idx\" ON \"indexlist\"(\"k\", \"k\", \"k\")"]
        );

        // Long 2-column anonymous index truncates `(table, joined_cols)` to 29 + 1 + 29 + 4 = 63 bytes.
        let long_sql = format!(
            "CREATE INDEX ON {}({}, {})",
            rels.long_table, rels.long_c1, rels.long_c2
        );
        let long_out = run(&long_sql).unwrap().unwrap();
        let expected_long = format!("{}_{}_idx", "x".repeat(29), "y".repeat(29));
        assert_eq!(expected_long.len(), 63);
        assert!(long_out.sql[0].contains(&format!("\"{expected_long}\"")));

        // UTF-8 multi-byte truncation stays on valid char boundaries within 63 bytes.
        let utf8_sql = format!(
            "CREATE INDEX ON \"{}\"(\"{}\", c)",
            rels.utf8_table, rels.utf8_c1
        );
        let utf8_out = run(&utf8_sql).unwrap().unwrap();
        let expected_utf8 = format!("a{}_b{}_idx", "é".repeat(14), "é".repeat(14));
        assert_eq!(expected_utf8.len(), 63);
        assert!(utf8_out.sql[0].contains(&format!("\"{expected_utf8}\"")));
    }

    /// W4-B4a2-FIX-4 (`T-PG.9.3`): PG 19 `INDEX_MAX_KEYS` (32) enforcement raises `54011`
    /// (`too_many_columns`) before per-column validation and after table lookup (`42P01`).
    #[test]
    fn t_pg_9_3_w4_b4a2_fix4_index_max_keys() {
        struct DimRel;
        impl Relations for DimRel {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, ns: u32, name: &str) -> Option<u32> {
                if ns == 2200 && name == "dim" {
                    Some(22001)
                } else {
                    None
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                (oid == 22001).then(|| (2200, "dim".to_owned()))
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                if oid == 22001 {
                    vec![Column {
                        name: "k".to_owned(),
                        type_oid: type_oid::INT4,
                        typmod: -1,
                        not_null: false,
                    }]
                } else {
                    Vec::new()
                }
            }
        }
        let run = |sql: &str| -> Result<Option<Utility>, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "postgres", None, |n| DimRel.namespace(n));
            let session = Session {
                path: &path,
                relations: &DimRel,
                time_zone: &zone,
                now: None,
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
            utility(&tree, stmts[0], &session)
        };
        let cols32 = vec!["k"; 32].join(",");
        let cols33 = vec!["k"; 33].join(",");
        let bad33 = vec!["missing"; 33].join(",");
        assert!(run(&format!("CREATE INDEX keys32 ON dim({cols32})")).is_ok());
        assert_eq!(
            run(&format!("CREATE INDEX keys33 ON dim({cols33})"))
                .unwrap_err()
                .sqlstate,
            sqlstate::TOO_MANY_COLUMNS
        );
        assert_eq!(
            run(&format!("CREATE INDEX bad33 ON dim({bad33})"))
                .unwrap_err()
                .sqlstate,
            sqlstate::TOO_MANY_COLUMNS
        );
        assert_eq!(
            run(&format!("CREATE INDEX dup33 ON nonexistent({cols33})"))
                .unwrap_err()
                .sqlstate,
            sqlstate::UNDEFINED_TABLE
        );
    }

    /// AC-T1.14.2 / T-T1.14.2: CREATE TABLE ... PRIMARY KEY (b, a) and ALTER TABLE ... ADD PRIMARY
    /// KEY (b, a) accept multi-column composite PKs in exact PK column order (even when PK order
    /// differs from table column order) and refuse duplicate key columns or multiple PKs.
    #[test]
    fn w49_1_composite_pk_ddl_create_and_alter_accept_multi_column_keys() {
        let created = lowered(
            "CREATE TABLE comp (a int NOT NULL, b text NOT NULL, v int, PRIMARY KEY (b, a))",
        )
        .unwrap()
        .unwrap();
        assert_eq!(created.tag, "CREATE TABLE");
        assert_eq!(created.effect, Effect::Created("comp".to_owned()));
        assert_eq!(
            created.sql,
            vec![
                "CREATE TABLE \"comp\"(\"a\" int4 NOT NULL, \"b\" text NOT NULL, \"v\" int4)"
                    .to_owned(),
                "CREATE UNIQUE INDEX \"comp_pkey\" ON \"comp\"(\"b\", \"a\")".to_owned(),
            ]
        );

        let altered = lowered("ALTER TABLE t ADD PRIMARY KEY (bid, aid)")
            .unwrap()
            .unwrap();
        assert_eq!(altered.tag, "ALTER TABLE");
        assert_eq!(altered.effect, Effect::Keyed("t_pkey".to_owned()));
        assert_eq!(
            altered.sql,
            vec![
                "ALTER TABLE \"t\" ALTER COLUMN \"bid\" TO \"bid\" int4 NOT NULL".to_owned(),
                "CREATE UNIQUE INDEX \"t_pkey\" ON \"t\"(\"bid\", \"aid\")".to_owned(),
            ]
        );

        assert_eq!(
            lowered("CREATE TABLE bad_dup (a int NOT NULL, b int NOT NULL, PRIMARY KEY (a, a))")
                .unwrap_err()
                .sqlstate,
            sqlstate::DUPLICATE_COLUMN
        );
        assert_eq!(
            lowered("CREATE TABLE bad_two (a int NOT NULL, b int NOT NULL, PRIMARY KEY (a), PRIMARY KEY (b))")
                .unwrap_err()
                .sqlstate,
            sqlstate::INVALID_TABLE_DEFINITION
        );
        assert_eq!(
            lowered("ALTER TABLE t ADD PRIMARY KEY (aid, aid)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DUPLICATE_COLUMN
        );
    }
}
