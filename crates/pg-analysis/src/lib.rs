//! PostgreSQL 19's analysis (docs/design/postgres.md section 4, section 11's unit 8): a raw parse tree
//! becomes a typed one, its names, operators, functions and casts resolved as 19's `parse_*.c` resolve
//! them, over 19's own `pg_type`, `pg_operator`, `pg_proc` and `pg_cast` rows (amphora-pg-catalog). The
//! values and functions are those of int4, int8, text, char(n), "char", timestamp, timestamptz and
//! regclass, name's input, output and comparisons, and those of arrays of them; a statement that needs another refuses with `0A000` naming
//! it. Pure: no I/O, no clock. Source lines are REL_19_0's.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

pub mod array;
pub mod binary;
pub mod coerce;
pub mod copy;
pub mod datetime;
pub mod expr;
pub mod func;
pub mod lower;
pub(crate) mod reloptions;
pub mod resolve;
pub mod stmt;
pub mod tz;
pub mod utility;

pub use array::Array;
pub use expr::{Expr, ExprId, ExprKind, Exprs, Form};
pub use func::{Value, call, eval, input, output};
pub use lower::{Field, Lowered, fields, lower, lower_without_fields};
pub use stmt::{Query, Target, analyze};
pub use utility::{Notice, Utility, utility};

use amphora_pg_catalog::{Kind, SearchPath, data::type_oid, type_by_oid};

/// SQLSTATEs (src/backend/utils/errcodes.txt).
pub mod sqlstate {
    pub const FEATURE_NOT_SUPPORTED: &str = "0A000";
    pub const NUMERIC_VALUE_OUT_OF_RANGE: &str = "22003";
    pub const INVALID_DATETIME_FORMAT: &str = "22007";
    pub const DATETIME_FIELD_OVERFLOW: &str = "22008";
    pub const CHARACTER_NOT_IN_REPERTOIRE: &str = "22021";
    pub const PROTOCOL_VIOLATION: &str = "08P01";
    pub const NAME_TOO_LONG: &str = "42622";
    pub const INVALID_TIME_ZONE_DISPLACEMENT: &str = "22009";
    pub const DIVISION_BY_ZERO: &str = "22012";
    pub const STRING_DATA_RIGHT_TRUNCATION: &str = "22001";
    pub const INVALID_PARAMETER_VALUE: &str = "22023";
    pub const INVALID_ESCAPE_SEQUENCE: &str = "22025";
    pub const CARDINALITY_VIOLATION: &str = "21000";
    pub const INVALID_TEXT_REPRESENTATION: &str = "22P02";
    pub const INVALID_SCHEMA_NAME: &str = "3F000";
    pub const INVALID_NAME: &str = "42602";
    pub const SYNTAX_ERROR: &str = "42601";
    pub const DUPLICATE_COLUMN: &str = "42701";
    pub const UNDEFINED_COLUMN: &str = "42703";
    pub const UNDEFINED_OBJECT: &str = "42704";
    pub const AMBIGUOUS_FUNCTION: &str = "42725";
    pub const DATATYPE_MISMATCH: &str = "42804";
    pub const INVALID_FOREIGN_KEY: &str = "42830";
    pub const WRONG_OBJECT_TYPE: &str = "42809";
    pub const CANNOT_COERCE: &str = "42846";
    pub const UNDEFINED_FUNCTION: &str = "42883";
    pub const UNDEFINED_TABLE: &str = "42P01";
    pub const DUPLICATE_TABLE: &str = "42P07";
    pub const INVALID_TABLE_DEFINITION: &str = "42P16";
    pub const INSUFFICIENT_PRIVILEGE: &str = "42501";
    pub const BAD_COPY_FILE_FORMAT: &str = "22P04";
    pub const NOT_NULL_VIOLATION: &str = "23502";
    pub const UNDEFINED_PARAMETER: &str = "42P02";
    pub const AMBIGUOUS_PARAMETER: &str = "42P08";
    pub const INDETERMINATE_DATATYPE: &str = "42P18";
    pub const INVALID_BINARY_REPRESENTATION: &str = "22P03";
    pub const NULL_VALUE_NOT_ALLOWED: &str = "22004";
    pub const ARRAY_SUBSCRIPT_ERROR: &str = "2202E";
    pub const INVALID_ROW_COUNT_IN_LIMIT_CLAUSE: &str = "2201W";
    pub const PROGRAM_LIMIT_EXCEEDED: &str = "54000";
    pub const TOO_MANY_COLUMNS: &str = "54011";
    pub const AMBIGUOUS_COLUMN: &str = "42702";
    pub const DUPLICATE_ALIAS: &str = "42712";
    pub const GROUPING_ERROR: &str = "42803";
    pub const AMBIGUOUS_ALIAS: &str = "42P09";
    pub const INVALID_COLUMN_REFERENCE: &str = "42P10";
    pub const INTERNAL_ERROR: &str = "XX000";
    pub const IO_ERROR: &str = "58030";
}

/// 19's refusal: its SQLSTATE and message, and the byte of the statement it points at (-1 for none).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub sqlstate: &'static str,
    pub message: String,
    pub location: i32,
    /// Whether 19 raises it as the statement runs: the planner, which folds what is immutable, doesn't
    /// compute what this is of.
    pub runs: bool,
}

impl Error {
    pub fn new(sqlstate: &'static str, message: String) -> Self {
        Self {
            sqlstate,
            message,
            location: -1,
            runs: false,
        }
    }

    /// This refusal, raised as the statement runs.
    fn of_its_run(self) -> Self {
        Self { runs: true, ..self }
    }

    /// This refusal, pointing at `location` unless it points somewhere already.
    pub fn at(mut self, location: i32) -> Self {
        if self.location < 0 {
            self.location = location;
        }
        self
    }

    /// What this front end doesn't have yet.
    pub fn unsupported(what: &str) -> Self {
        Self::new(
            sqlstate::FEATURE_NOT_SUPPORTED,
            format!("{what} is not supported yet"),
        )
    }

    fn internal(message: &str) -> Self {
        Self::new(sqlstate::INTERNAL_ERROR, message.to_owned())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl From<amphora_pg_parser::tree::TreeFault> for Error {
    fn from(_: amphora_pg_parser::tree::TreeFault) -> Self {
        Self::internal("a parse tree node is missing")
    }
}

/// A table or catalog column, as `pg_attribute` has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    pub typmod: i32,
    pub not_null: bool,
}

/// What analysis asks of the schema.
pub trait Relations {
    /// `get_namespace_oid`: the schema of that name.
    fn namespace(&self, name: &str) -> Option<u32>;
    /// `get_relname_relid`: the relation of that name in that schema.
    fn relation(&self, namespace: u32, name: &str) -> Option<u32>;
    /// [`Relations::relation`] where reading the schema can fail: a storage or I/O failure is its
    /// own refusal ([`sqlstate::IO_ERROR`] or whatever the store says), never a missing relation's
    /// 42P01. Analysis looks relations up through this.
    fn try_relation(&self, namespace: u32, name: &str) -> Result<Option<u32>, Error> {
        Ok(self.relation(namespace, name))
    }
    /// A relation's schema and name.
    fn name(&self, oid: u32) -> Option<(u32, String)>;
    /// `get_namespace_name`: a schema's name.
    fn namespace_name(&self, oid: u32) -> Option<String>;
    /// A relation's user columns, in `attnum` order.
    fn columns(&self, oid: u32) -> Vec<Column>;
    /// Whether a relation has an index of that name.
    fn index(&self, _relation: u32, _name: &str) -> bool {
        false
    }
    /// Whether any relation in `namespace` owns an index of that name (PostgreSQL shares one
    /// relation namespace across tables and indexes).
    fn index_in_namespace(&self, _namespace: u32, _name: &str) -> bool {
        false
    }
    /// A relation's primary key's columns, as `attnum`s: none where it has none.
    fn primary_key(&self, _relation: u32) -> Vec<usize> {
        Vec::new()
    }
    /// `RecoveryInProgress` (REL_19_0 src/backend/access/transam/xlog.c): whether the database
    /// these relations are read from replays a log another server leads, what
    /// `pg_is_in_recovery()` answers. A database no other server writes never is.
    fn in_recovery(&self) -> bool {
        false
    }
}

/// What a session brings to its statements' analysis.
pub struct Session<'a> {
    pub path: &'a SearchPath,
    pub relations: &'a dyn Relations,
    /// The `TimeZone` setting.
    pub time_zone: &'a datetime::TimeZone,
    /// When the statement's transaction began, as microseconds from 2000-01-01 UTC
    /// (`GetCurrentTransactionStartTimestamp`, CURRENT_TIMESTAMP's value): none where no transaction runs.
    pub now: Option<i64>,
}

impl Session<'_> {
    /// `RangeVarGetRelid` without its lock: the relation `schema.name` names, or the first on the
    /// search path that `name` names; none where there is no such schema or relation.
    pub(crate) fn relation(&self, schema: Option<&str>, name: &str) -> Result<Option<u32>, Error> {
        let relations = self.relations;
        let Some(schema) = schema else {
            for namespace in self.path.namespaces(Kind::Relation) {
                if let Some(oid) = relations.try_relation(namespace, name)? {
                    return Ok(Some(oid));
                }
            }
            return Ok(None);
        };
        match relations.namespace(schema) {
            Some(namespace) => relations.try_relation(namespace, name),
            None => Ok(None),
        }
    }
}

/// `format_type_be` (src/backend/utils/adt/format_type.c): a type's name as messages show it.
pub fn format_type(oid: u32) -> String {
    let element = coerce::element_type(oid);
    let name = |oid: u32| {
        let system = match oid {
            type_oid::BIT => "bit",
            type_oid::BOOL => "boolean",
            type_oid::BPCHAR => "character",
            type_oid::FLOAT4 => "real",
            type_oid::FLOAT8 => "double precision",
            type_oid::INT2 => "smallint",
            type_oid::INT4 => "integer",
            type_oid::INT8 => "bigint",
            type_oid::NUMERIC => "numeric",
            type_oid::INTERVAL => "interval",
            type_oid::TIME => "time without time zone",
            type_oid::TIMETZ => "time with time zone",
            type_oid::TIMESTAMP => "timestamp without time zone",
            type_oid::TIMESTAMPTZ => "timestamp with time zone",
            type_oid::VARBIT => "bit varying",
            type_oid::VARCHAR => "character varying",
            type_oid::CHAR => "\"char\"",
            type_oid::ANY => "\"any\"",
            0 => "-",
            _ => return type_by_oid(oid).map_or_else(|| "???".to_owned(), |t| t.name.to_owned()),
        };
        system.to_owned()
    };
    if element == 0 {
        name(oid)
    } else {
        format!("{}[]", name(element))
    }
}

#[cfg(test)]
mod tests {
    use amphora_pg_catalog::SearchPath;
    use amphora_pg_catalog::data::type_oid;
    use amphora_pg_parser::gram;

    use crate::{Column, Error, Relations, Session, analyze, copy, func, sqlstate, utility};

    /// public.accounts (aid int4, abalance int4), read from a store whose reads fail where
    /// `failing` says.
    struct Store {
        failing: bool,
    }

    const PUBLIC: u32 = 2200;
    const ACCOUNTS: u32 = 16384;

    impl Relations for Store {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" { Some(PUBLIC) } else { None }
        }

        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            if namespace == PUBLIC && name == "accounts" {
                Some(ACCOUNTS)
            } else {
                None
            }
        }

        fn try_relation(&self, namespace: u32, name: &str) -> Result<Option<u32>, Error> {
            if self.failing {
                return Err(Error::new(
                    sqlstate::IO_ERROR,
                    "could not read block 0 in file \"pg_class\"".to_owned(),
                ));
            }
            Ok(self.relation(namespace, name))
        }

        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == ACCOUNTS).then(|| (PUBLIC, "accounts".to_owned()))
        }

        fn namespace_name(&self, oid: u32) -> Option<String> {
            (oid == PUBLIC).then(|| "public".to_owned())
        }

        fn columns(&self, oid: u32) -> Vec<Column> {
            if oid != ACCOUNTS {
                return Vec::new();
            }
            ["aid", "abalance"]
                .map(|name| Column {
                    name: name.to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: name == "aid",
                })
                .to_vec()
        }
    }

    /// `run` in a UTC session whose search path is `public`, its relations read from `store`.
    fn in_session<T>(store: &Store, run: impl FnOnce(&Session<'_>) -> T) -> T {
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| store.namespace(name));
        run(&Session {
            path: &path,
            relations: store,
            time_zone: &zone,
            now: Some(7),
        })
    }

    /// What COPY's setup, a utility statement's lowering or analysis refuses the statement with.
    fn refusal(store: &Store, sql: &str) -> Result<(), Error> {
        let (tree, statements) = gram::parse(sql.as_bytes()).unwrap();
        in_session(store, |session| {
            if copy::copy_in(&tree, statements[0], session)?.is_some()
                || utility(&tree, statements[0], session)?.is_some()
            {
                return Ok(());
            }
            analyze(&tree, statements[0], session, &[]).map(|_| ())
        })
    }

    /// The SQLSTATE of [`refusal`].
    fn answer(store: &Store, sql: &str) -> Result<(), &'static str> {
        refusal(store, sql).map_err(|e| e.sqlstate)
    }

    /// CLAUDE.md section 3, T-PG.8.2: a store that fails to read the schema is refused with its
    /// own SQLSTATE (58030), never as a missing relation (42P01), qualified or found on the
    /// search path, by every statement that looks a relation up: SELECT (its FROM, a qualified
    /// column, a `regclass` constant), INSERT, UPDATE, DELETE, COPY FROM STDIN, CREATE TABLE's existence
    /// check, ALTER TABLE ADD PRIMARY KEY and ADD FOREIGN KEY, DROP TABLE IF EXISTS, TRUNCATE and
    /// VACUUM.
    #[test]
    fn t_pg_8_2_a_failed_relation_lookup_is_its_own_error_never_42p01() {
        let store = Store { failing: true };
        for sql in [
            "SELECT aid FROM accounts",
            "SELECT aid FROM public.accounts",
            "SELECT aid FROM missing",
            "SELECT public.accounts.aid FROM accounts",
            "SELECT 'accounts'::regclass",
            "INSERT INTO accounts (aid, abalance) VALUES (1, 0)",
            "UPDATE accounts SET abalance = 1 WHERE aid = 1",
            "DELETE FROM accounts WHERE aid = 1",
            "DELETE FROM public.accounts",
            "COPY accounts FROM STDIN",
            "CREATE TABLE accounts2 (aid int4)",
            "ALTER TABLE accounts ADD PRIMARY KEY (aid)",
            "ALTER TABLE accounts ADD FOREIGN KEY (abalance) REFERENCES accounts (aid)",
            "DROP TABLE IF EXISTS accounts",
            "TRUNCATE accounts",
            "VACUUM accounts",
        ] {
            assert_eq!(answer(&store, sql), Err(sqlstate::IO_ERROR), "{sql}");
        }
    }

    /// CLAUDE.md section 3, T-PG.8.2: a schema-qualified column whose relation can't be read is
    /// refused 58030 at the column's place in the text, as 19's cursor shows it. Do: select
    /// `public.accounts.aid` (byte 7) with no FROM, so the column is the first to read the store.
    /// Expect: 58030 at 7.
    #[test]
    fn t_pg_8_2_a_failed_qualified_column_lookup_is_refused_at_its_place() {
        let store = Store { failing: true };
        let refused =
            refusal(&store, "SELECT public.accounts.aid").map_err(|e| (e.sqlstate, e.location));
        assert_eq!(refused, Err((sqlstate::IO_ERROR, 7)));
    }

    /// CLAUDE.md section 3, T-PG.8.2: `regclassout`, which `SELECT 16384::regclass::text` runs,
    /// asks the search path whether the relation's bare name finds it. Do: output OID 16384 as
    /// regclass from a store whose reads fail, then from one that reads. Expect: 58030, never the
    /// name as if the path had found it; then `accounts`.
    #[test]
    fn t_pg_8_2_a_failed_lookup_in_regclass_output_is_its_own_error() {
        let shown = |failing| {
            in_session(&Store { failing }, |session| {
                func::output(type_oid::REGCLASS, &func::Value::Oid(ACCOUNTS), session)
                    .map_err(|e| e.sqlstate)
            })
        };
        assert_eq!(shown(true), Err(sqlstate::IO_ERROR));
        assert_eq!(shown(false), Ok("accounts".to_owned()));
    }

    /// T-PG.8.2: with the store well, a relation that isn't there is 42P01, a column that isn't
    /// there 42703, and one that is resolves.
    #[test]
    fn t_pg_8_2_a_missing_relation_is_42p01_and_a_missing_column_42703() {
        let store = Store { failing: false };
        assert_eq!(answer(&store, "SELECT aid FROM accounts"), Ok(()));
        assert_eq!(answer(&store, "SELECT aid FROM public.accounts"), Ok(()));
        assert_eq!(
            answer(&store, "SELECT aid FROM missing"),
            Err(sqlstate::UNDEFINED_TABLE)
        );
        assert_eq!(
            answer(&store, "SELECT aid FROM public.missing"),
            Err(sqlstate::UNDEFINED_TABLE)
        );
        assert_eq!(
            answer(&store, "SELECT aid FROM nowhere.accounts"),
            Err(sqlstate::UNDEFINED_TABLE)
        );
        assert_eq!(
            answer(&store, "SELECT nope FROM accounts"),
            Err(sqlstate::UNDEFINED_COLUMN)
        );
        assert_eq!(
            answer(&store, "UPDATE missing SET abalance = 1"),
            Err(sqlstate::UNDEFINED_TABLE)
        );
    }

    /// T-PG.9.2: the grammar's DeleteStmt is analyzed as a DELETE of one table with or without a
    /// WHERE; a missing relation is 42P01 and a missing column 42703, and the forms analysis has
    /// no DELETE of (USING, RETURNING) are refused 0A000, never run as another statement.
    #[test]
    fn a_delete_is_analyzed_and_its_unsupported_forms_refused_0a000() {
        let store = Store { failing: false };
        for sql in [
            "DELETE FROM accounts",
            "DELETE FROM accounts WHERE aid = 1",
            "DELETE FROM public.accounts WHERE aid = 1",
        ] {
            assert_eq!(answer(&store, sql), Ok(()), "{sql}");
        }
        assert_eq!(
            answer(&store, "DELETE FROM missing"),
            Err(sqlstate::UNDEFINED_TABLE)
        );
        assert_eq!(
            answer(&store, "DELETE FROM accounts WHERE nope = 1"),
            Err(sqlstate::UNDEFINED_COLUMN)
        );
        for sql in [
            "DELETE FROM accounts a USING accounts AS b WHERE a.aid = b.aid",
            "DELETE FROM accounts RETURNING aid",
        ] {
            assert_eq!(
                answer(&store, sql),
                Err(sqlstate::FEATURE_NOT_SUPPORTED),
                "{sql}"
            );
        }
    }
}
