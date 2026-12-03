//! Schema-qualified column references (`schema.table.column`) under both dialects (T-PG.9.3,
//! AC-T1.8.6).
//!
//! PostgreSQL 19.0 names the main database `public` and the session's temporary one `pg_temp`,
//! folding an unquoted qualifier to lower case and keeping a quoted one's case; a qualifier
//! reaches a table only through its own name, never an alias (`refnameNamespaceItem` looks the
//! relation up and `scanNameSpaceForRelid` skips aliased entries), searching the statement's
//! scopes from the innermost out. SQLite 3.54.1 knows neither name, and qualifies an alias with
//! its table's database. Every expected value was read from PostgreSQL 19.0 (which refuses each
//! refusal here `42P01`) or the `sqlite3` 3.54.1 shell, but STRUCT field access, the engine's
//! own, pinned as it answered before; every refusal sits beside the statement one token away
//! that answers.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, MemoryIO, OpenOptions,
    PostgresDialect, SqliteDialect, Value,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn open(dialect: Arc<dyn Dialect>) -> Arc<Connection> {
    static N: AtomicUsize = AtomicUsize::new(0);
    let name = format!(
        "pg_schema_qualified_cols_{}.db",
        N.fetch_add(1, Ordering::Relaxed)
    );
    let options = OpenOptions::new(dialect).db_opts(
        DatabaseOpts::new()
            .with_custom_types(true)
            .with_attach(true),
    );
    let db = Database::open(Arc::new(MemoryIO::new()), &name, options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn pg() -> Arc<Connection> {
    open(Arc::new(PostgresDialect::new()))
}

fn sqlite() -> Arc<Connection> {
    open(Arc::new(SqliteDialect))
}

fn exec(conn: &Arc<Connection>, sql: &str) {
    conn.execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: refused {e:?}"));
}

fn run(conn: &Arc<Connection>, sql: &str) -> amphora_engine::Result<Vec<Vec<Value>>> {
    conn.prepare(sql)?.run_collect_rows()
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().copied().map(Value::from_i64).collect())
        .collect()
}

/// Asserts `sql` answers `expected`.
fn answers(conn: &Arc<Connection>, sql: &str, expected: &[&[i64]]) {
    let got = run(conn, sql).unwrap_or_else(|e| panic!("{sql}: refused {e:?}"));
    assert_eq!(got, ints(expected), "{sql}");
}

/// Asserts `sql` is refused at its column reference while `control`, the same statement with
/// that reference written as it resolves, answers `expected`.
fn refused_beside(conn: &Arc<Connection>, sql: &str, control: &str, expected: &[&[i64]]) {
    match run(conn, sql) {
        Ok(rows) => panic!("{sql}: answered {rows:?}, expected a refusal"),
        Err(e) => assert!(
            matches!(e, LimboError::ParseError(_)),
            "{sql}: expected a parse error, got {e:?}"
        ),
    }
    answers(conn, control, expected);
}

/// `t` in the main database, rows (1, 10) and (2, 55).
fn with_main_t(conn: &Arc<Connection>) {
    exec(conn, "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)");
    exec(conn, "INSERT INTO t VALUES (1, 10), (2, 55)");
}

/// PostgreSQL's `public` qualifies a column wherever an expression can stand: the select list,
/// WHERE, ORDER BY, a scalar subquery over its own FROM, and a correlated subquery reading the
/// outer row; and qualifies the table an INSERT writes (T-PG.9.3).
#[test]
fn pg_public_qualifies_columns_in_every_clause_and_subquery() {
    let conn = pg();
    with_main_t(&conn);
    answers(&conn, "SELECT public.t.v FROM t WHERE id = 2", &[&[55]]);
    answers(
        &conn,
        "SELECT public.t.v FROM public.t WHERE id = 2",
        &[&[55]],
    );
    answers(&conn, "SELECT id FROM t WHERE public.t.v = 55", &[&[2]]);
    answers(
        &conn,
        "SELECT id FROM t ORDER BY public.t.v DESC",
        &[&[2], &[1]],
    );
    answers(
        &conn,
        "SELECT (SELECT public.t.v FROM t WHERE id = 2)",
        &[&[55]],
    );
    answers(
        &conn,
        "SELECT id, (SELECT public.t.v + 1) FROM t ORDER BY id",
        &[&[1, 11], &[2, 56]],
    );
    answers(
        &conn,
        "SELECT id FROM t WHERE EXISTS (SELECT 1 WHERE public.t.v = 55)",
        &[&[2]],
    );
    exec(&conn, "INSERT INTO public.t VALUES (3, 7)");
    answers(&conn, "SELECT public.t.v FROM t WHERE id = 3", &[&[7]]);
}

/// An unquoted qualifier folds to lower case; a quoted one keeps its case, so `"PUBLIC"` and
/// `"PG_TEMP"` name no schema unless a database is called that (T-PG.9.3).
#[test]
fn pg_unquoted_schema_names_fold_and_quoted_ones_keep_their_case() {
    let conn = pg();
    with_main_t(&conn);
    exec(
        &conn,
        "CREATE TEMP TABLE tt(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO tt VALUES (2, 93)");
    answers(&conn, "SELECT PUBLIC.t.v FROM t WHERE id = 2", &[&[55]]);
    answers(&conn, "SELECT \"public\".t.v FROM t WHERE id = 2", &[&[55]]);
    answers(&conn, "SELECT Public.t.v FROM t WHERE id = 2", &[&[55]]);
    answers(&conn, "SELECT PG_TEMP.tt.v FROM tt WHERE id = 2", &[&[93]]);
    answers(
        &conn,
        "SELECT \"pg_temp\".tt.v FROM tt WHERE id = 2",
        &[&[93]],
    );
    refused_beside(
        &conn,
        "SELECT \"PUBLIC\".t.v FROM t WHERE id = 2",
        "SELECT \"public\".t.v FROM t WHERE id = 2",
        &[&[55]],
    );
    refused_beside(
        &conn,
        "SELECT \"Public\".t.v FROM t WHERE id = 2",
        "SELECT Public.t.v FROM t WHERE id = 2",
        &[&[55]],
    );
    refused_beside(
        &conn,
        "SELECT \"PG_TEMP\".tt.v FROM tt WHERE id = 2",
        "SELECT PG_TEMP.tt.v FROM tt WHERE id = 2",
        &[&[93]],
    );

    exec(&conn, "ATTACH ':memory:' AS \"PUBLIC\"");
    exec(
        &conn,
        "CREATE TABLE \"PUBLIC\".t(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO \"PUBLIC\".t VALUES (2, 7)");
    answers(
        &conn,
        "SELECT \"PUBLIC\".t.v FROM \"PUBLIC\".t WHERE id = 2",
        &[&[7]],
    );
    answers(
        &conn,
        "SELECT PUBLIC.t.v FROM public.t WHERE id = 2",
        &[&[55]],
    );
}

/// `pg_temp` reaches the temporary table a bare name finds first; `public` reaches the main
/// table it shadows only through a FROM entry that names that table, at any depth (T-PG.9.3).
#[test]
fn pg_temp_table_shadowing_a_public_one_answers_only_to_its_own_schema() {
    let conn = pg();
    with_main_t(&conn);
    exec(
        &conn,
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO t VALUES (2, 93)");
    answers(&conn, "SELECT pg_temp.t.v FROM t WHERE id = 2", &[&[93]]);
    answers(
        &conn,
        "SELECT public.t.v FROM public.t WHERE id = 2",
        &[&[55]],
    );
    answers(
        &conn,
        "SELECT pg_temp.t.v FROM pg_temp.t WHERE id = 2",
        &[&[93]],
    );
    refused_beside(
        &conn,
        "SELECT public.t.v FROM t WHERE id = 2",
        "SELECT pg_temp.t.v FROM t WHERE id = 2",
        &[&[93]],
    );
    refused_beside(
        &conn,
        "SELECT pg_temp.t.v FROM public.t WHERE id = 2",
        "SELECT public.t.v FROM public.t WHERE id = 2",
        &[&[55]],
    );
    refused_beside(
        &conn,
        "SELECT (SELECT public.t.v) FROM t WHERE id = 2",
        "SELECT (SELECT pg_temp.t.v) FROM t WHERE id = 2",
        &[&[93]],
    );
    answers(
        &conn,
        "SELECT (SELECT public.t.v) FROM public.t WHERE id = 2",
        &[&[55]],
    );
    answers(
        &conn,
        "SELECT public.t.v, pg_temp.t.v FROM public.t JOIN pg_temp.t ON public.t.id = pg_temp.t.id",
        &[&[55, 93]],
    );
}

/// A schema qualifies a table's own name, never an alias: `public.u.v` and `public.t.v` over
/// `FROM t AS u` are both refused, and a subquery's aliased entry is passed over for the outer
/// table the qualifier names. The engine's own `main` reaches the alias, as before (T-PG.9.3).
#[test]
fn pg_schema_never_qualifies_an_alias() {
    let conn = pg();
    with_main_t(&conn);
    answers(&conn, "SELECT main.u.v FROM t AS u WHERE id = 2", &[&[55]]);
    refused_beside(
        &conn,
        "SELECT public.u.v FROM t AS u WHERE id = 2",
        "SELECT u.v FROM t AS u WHERE id = 2",
        &[&[55]],
    );
    refused_beside(
        &conn,
        "SELECT public.t.v FROM t AS u WHERE id = 2",
        "SELECT public.t.v FROM t WHERE id = 2",
        &[&[55]],
    );
    exec(&conn, "CREATE TABLE src(v INTEGER)");
    exec(&conn, "INSERT INTO src VALUES (77)");
    answers(
        &conn,
        "SELECT (SELECT public.t.v FROM src AS t) FROM t WHERE id = 2",
        &[&[55]],
    );
}

/// The subqueries of an upsert's DO UPDATE read `public` and `pg_temp` columns of their own FROM,
/// and of the conflicting row where nothing nearer is that table (T-PG.9.3).
#[test]
fn pg_do_update_subqueries_resolve_schema_qualified_columns() {
    let upsert = "INSERT INTO t VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET v = ";

    let conn = pg();
    with_main_t(&conn);
    exec(
        &conn,
        &format!("{upsert}(SELECT public.t.v FROM t WHERE id = 2)"),
    );
    answers(&conn, "SELECT v FROM t WHERE id = 1", &[&[55]]);
    exec(&conn, &format!("{upsert}(SELECT public.t.v + 1)"));
    answers(&conn, "SELECT v FROM t WHERE id = 1", &[&[56]]);
    exec(&conn, "CREATE TABLE src(v INTEGER)");
    exec(&conn, "INSERT INTO src VALUES (77)");
    exec(&conn, &format!("{upsert}(SELECT public.t.v FROM src AS t)"));
    answers(&conn, "SELECT v FROM t WHERE id = 1", &[&[56]]);

    let conn = pg();
    exec(
        &conn,
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO t VALUES (1, 10), (2, 93)");
    exec(
        &conn,
        &format!("{upsert}(SELECT pg_temp.t.v FROM t WHERE id = 2)"),
    );
    answers(&conn, "SELECT v FROM t WHERE id = 1", &[&[93]]);

    let conn = pg();
    with_main_t(&conn);
    exec(
        &conn,
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO t VALUES (2, 93)");
    let upsert_public = "INSERT INTO public.t VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET v = ";
    exec(
        &conn,
        &format!("{upsert_public}(SELECT pg_temp.t.v FROM t WHERE id = 2)"),
    );
    answers(&conn, "SELECT v FROM public.t WHERE id = 1", &[&[93]]);
    exec(&conn, "UPDATE public.t SET v = 10 WHERE id = 1");
    exec(
        &conn,
        &format!("{upsert_public}(SELECT public.t.v FROM t WHERE id = 2)"),
    );
    answers(&conn, "SELECT v FROM public.t WHERE id = 1", &[&[10]]);
}

/// `a.b.c` is a column's field when `a.b` names no table of a schema: a table called `public`
/// with a struct column still reads its fields under PostgreSQL, as any table does under
/// SQLite (T-PG.9.3, AC-T1.8.6).
#[test]
fn struct_fields_read_through_a_table_named_like_a_schema() {
    for (conn, table) in [(pg(), "public"), (sqlite(), "public"), (pg(), "p")] {
        exec(&conn, "CREATE TYPE point AS STRUCT(x INTEGER, y INTEGER)");
        exec(
            &conn,
            &format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, s point) STRICT"),
        );
        exec(
            &conn,
            &format!("INSERT INTO {table} VALUES (1, struct_pack(3, 4))"),
        );
        answers(&conn, &format!("SELECT {table}.s.y FROM {table}"), &[&[4]]);
        answers(
            &conn,
            &format!("SELECT id FROM {table} WHERE {table}.s.x = 3"),
            &[&[1]],
        );
    }
}

/// SQLite reads neither `public` nor `pg_temp` as a schema; an attached database of that name is
/// the only thing they reach (AC-T1.8.6).
#[test]
fn sqlite_reads_public_and_pg_temp_only_as_attached_names() {
    let conn = sqlite();
    with_main_t(&conn);
    exec(
        &conn,
        "CREATE TEMP TABLE tt(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO tt VALUES (2, 93)");
    refused_beside(
        &conn,
        "SELECT public.t.v FROM t WHERE id = 2",
        "SELECT main.t.v FROM t WHERE id = 2",
        &[&[55]],
    );
    refused_beside(
        &conn,
        "SELECT pg_temp.tt.v FROM tt WHERE id = 2",
        "SELECT temp.tt.v FROM tt WHERE id = 2",
        &[&[93]],
    );
    assert!(run(&conn, "SELECT v FROM public.t").is_err());

    exec(&conn, "ATTACH ':memory:' AS public");
    exec(
        &conn,
        "CREATE TABLE public.t(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO public.t VALUES (2, 7)");
    answers(
        &conn,
        "SELECT public.t.v FROM public.t WHERE id = 2",
        &[&[7]],
    );
    answers(&conn, "SELECT main.t.v FROM main.t WHERE id = 2", &[&[55]]);
}

/// SQLite qualifies an alias with its table's database, and reaches a column only through the
/// FROM entry of that very table: not a temporary table shadowing it, a CTE or a subquery of the
/// same name (AC-T1.8.6).
#[test]
fn sqlite_schema_qualified_columns_bind_to_the_named_databases_table() {
    let conn = sqlite();
    with_main_t(&conn);
    answers(&conn, "SELECT main.u.v FROM t AS u WHERE id = 2", &[&[55]]);
    answers(&conn, "SELECT main.t.v FROM t AS t WHERE id = 2", &[&[55]]);
    refused_beside(
        &conn,
        "SELECT main.t.v FROM t AS u WHERE id = 2",
        "SELECT main.u.v FROM t AS u WHERE id = 2",
        &[&[55]],
    );
    refused_beside(
        &conn,
        "WITH t AS (SELECT 2 AS id, 81 AS w, 7 AS v) SELECT main.t.v FROM t",
        "WITH t AS (SELECT 2 AS id, 81 AS w, 7 AS v) SELECT t.v FROM t",
        &[&[7]],
    );
    refused_beside(
        &conn,
        "SELECT main.t.v FROM (SELECT 2 AS id, 81 AS w, 7 AS v) AS t",
        "SELECT t.v FROM (SELECT 2 AS id, 81 AS w, 7 AS v) AS t",
        &[&[7]],
    );
    answers(
        &conn,
        "SELECT (SELECT main.t.v) FROM t WHERE id = 2",
        &[&[55]],
    );

    exec(&conn, "CREATE TABLE src(v INTEGER)");
    exec(&conn, "INSERT INTO src VALUES (77)");
    let upsert = "INSERT INTO t VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET v = ";
    exec(&conn, &format!("{upsert}(SELECT main.t.v FROM src AS t)"));
    answers(&conn, "SELECT v FROM t WHERE id = 1", &[&[77]]);
    exec(&conn, &format!("{upsert}(SELECT main.t.v + 1)"));
    answers(&conn, "SELECT v FROM t WHERE id = 1", &[&[78]]);

    exec(
        &conn,
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec(&conn, "INSERT INTO temp.t VALUES (2, 93)");
    refused_beside(
        &conn,
        "SELECT main.t.v FROM t WHERE id = 2",
        "SELECT temp.t.v FROM t WHERE id = 2",
        &[&[93]],
    );
    refused_beside(
        &conn,
        "SELECT (SELECT main.t.v) FROM t WHERE id = 2",
        "SELECT (SELECT temp.t.v) FROM t WHERE id = 2",
        &[&[93]],
    );
}

/// A partial index's WHERE may name its table's schema: `public` under PostgreSQL, and `main`
/// under SQLite, whose DROP COLUMN re-reads it against the table as it will be. The engine's
/// `main` keeps reaching the table through an UPDATE's or DELETE's alias under PostgreSQL, as it
/// did before PostgreSQL's schema names were read (T-PG.9.3, AC-T1.8.6).
#[test]
fn partial_index_where_names_its_tables_schema() {
    let conn = pg();
    exec(&conn, "CREATE TABLE t(a INTEGER, b INTEGER)");
    exec(&conn, "CREATE INDEX i ON t(a) WHERE public.t.b > 0");
    exec(&conn, "INSERT INTO t VALUES (1, 2), (3, -1)");
    answers(&conn, "SELECT a FROM t WHERE b > 0", &[&[1]]);

    let conn = pg();
    exec(&conn, "CREATE TABLE t(a INTEGER, b INTEGER)");
    exec(&conn, "CREATE INDEX i ON t(a) WHERE main.t.b > 0");
    exec(&conn, "INSERT INTO t VALUES (1, 2), (3, -1)");
    exec(&conn, "UPDATE t AS x SET b = 5 WHERE a = 3");
    exec(&conn, "DELETE FROM t AS x WHERE a = 1");
    answers(&conn, "SELECT a FROM t WHERE b > 0", &[&[3]]);

    let conn = sqlite();
    exec(&conn, "CREATE TABLE t(a INTEGER, b INTEGER, c INTEGER)");
    exec(&conn, "CREATE INDEX i ON t(a) WHERE main.t.b > 0");
    exec(&conn, "ALTER TABLE t DROP COLUMN c");
    exec(&conn, "INSERT INTO t VALUES (1, 2), (3, -1)");
    answers(&conn, "SELECT a FROM t WHERE b > 0", &[&[1]]);
}
