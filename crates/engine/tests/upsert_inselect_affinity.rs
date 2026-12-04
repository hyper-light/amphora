//! A DO UPDATE's `x IN (SELECT y)` compares as `x = y` does (datatype3.html §4.2, §7.1): a column
//! of the conflicting row on the left lends the comparison its affinity and its collation however
//! it is named (bare, by the table's name, alias or schema, as the rowid), in SET and in WHERE, in a
//! row value, nested, for one row or many. `excluded.*` is a register in SQLite 3.54.1
//! (resolve.c lookupName) and lends neither. Every answer below is SQLite 3.54.1's, recorded live on
//! a fresh database per case (T-T1.7.1, AC-T1.8.6).

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, MemoryIO, Numeric, OpenOptions, SqliteDialect,
    Value,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// `k` is NOCASE text and `n` an INTEGER; the row `(1, 'abc', 42)` stands in the way of the
/// insert.
const T: &str =
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, n INTEGER, v INTEGER);
    INSERT INTO t VALUES (1, 'abc', 42, 0);";
const T2: &str =
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, n INTEGER, v INTEGER);
    INSERT INTO t VALUES (1, 'abc', 42, 0), (2, 'xyz', 7, 0);";
const W: &str =
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, n INTEGER, v INTEGER)
    WITHOUT ROWID; INSERT INTO t VALUES (1, 'abc', 42, 0);";

struct Case {
    name: &'static str,
    setup: &'static str,
    upsert: &'static str,
    table: &'static str,
    want: &'static [(i64, i64)],
}

fn open() -> Arc<Connection> {
    static N: AtomicUsize = AtomicUsize::new(0);
    let options = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_without_rowid(true));
    let name = format!(
        "upsert_inselect_affinity_{}.db",
        N.fetch_add(1, Ordering::Relaxed)
    );
    let db = Database::open(Arc::new(MemoryIO::new()), &name, options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn ids_and_values(conn: &Arc<Connection>, table: &str) -> Result<Vec<(i64, i64)>, String> {
    let mut stmt = conn
        .prepare(format!("SELECT id, v FROM {table} ORDER BY id"))
        .map_err(|error| error.to_string())?;
    stmt.run_collect_rows()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| match row.as_slice() {
            [Value::Numeric(Numeric::Integer(id)), Value::Numeric(Numeric::Integer(v))] => {
                Ok((*id, *v))
            }
            other => Err(format!("not two integers: {other:?}")),
        })
        .collect()
}

/// Runs each case on a fresh database and asserts every answer is SQLite's.
fn assert_sqlite_answers(cases: &[Case]) {
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|case| {
            let conn = open();
            conn.execute(case.setup).unwrap();
            let got = conn
                .execute(case.upsert)
                .map_err(|error| format!("refused: {error}"))
                .and_then(|()| ids_and_values(&conn, case.table));
            (got.as_deref() != Ok(case.want))
                .then(|| format!("{}: SQLite {:?}, Amphora {got:?}", case.name, case.want))
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "{} of {} cases differ from SQLite 3.54.1:\n{}",
        wrong.len(),
        cases.len(),
        wrong.join("\n")
    );
}

/// Do a DO UPDATE SET with `col IN (SELECT ..)` over the conflicting row's NOCASE text and INTEGER
/// columns however named; expect each to compare by that column's collation and affinity.
#[test]
fn a_target_column_on_the_left_of_in_lends_its_affinity_and_collation() {
    assert_sqlite_answers(&[
        Case {
            name: "unqualified text",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (k IN (SELECT 'ABC'))",
            table: "t",
            want: &[(1, 1)],
        },
        Case {
            name: "unqualified integer",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (n IN (SELECT '42'))",
            table: "t",
            want: &[(1, 1)],
        },
        Case {
            name: "qualified by the table",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (t.k IN (SELECT 'ABC')) + 10 * (t.n IN (SELECT '42'))",
            table: "t",
            want: &[(1, 11)],
        },
        Case {
            name: "qualified by schema and table",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (main.t.k IN (SELECT 'ABC')) + 10 * (main.t.n IN (SELECT '42'))",
            table: "t",
            want: &[(1, 11)],
        },
        Case {
            name: "qualified by the alias",
            setup: T,
            upsert: "INSERT INTO t AS a VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (a.k IN (SELECT 'ABC')) + 10 * (a.n IN (SELECT '42'))",
            table: "t",
            want: &[(1, 11)],
        },
        Case {
            name: "rowid alias and rowid",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (id IN (SELECT '1')) + 10 * (rowid IN (SELECT '1'))
                    + 100 * (t._rowid_ IN (SELECT '1'))",
            table: "t",
            want: &[(1, 111)],
        },
        Case {
            name: "NOT IN",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (k NOT IN (SELECT 'ABC')) + 10 * (n NOT IN (SELECT '42'))",
            table: "t",
            want: &[(1, 0)],
        },
        Case {
            name: "explicit COLLATE on either side first",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (k IN (SELECT 'ABC' COLLATE BINARY))
                    + 10 * (k COLLATE BINARY IN (SELECT 'ABC'))
                    + 100 * (k IN (SELECT 'ABC' COLLATE NOCASE))",
            table: "t",
            want: &[(1, 100)],
        },
        Case {
            name: "the left's column before the subquery's",
            setup: "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, n INTEGER,
                v INTEGER); INSERT INTO t VALUES (1, 'abc', 42, 0);
                CREATE TABLE r(c TEXT COLLATE RTRIM, m TEXT); INSERT INTO r VALUES ('ABC', '42');",
            upsert: "INSERT INTO t VALUES (1, 'ABC   ', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (k IN (SELECT c FROM r)) + 10 * (n IN (SELECT m FROM r))
                    + 100 * (excluded.k IN (SELECT c FROM r))
                    + 1000 * (excluded.k IN (SELECT 'abc'))",
            table: "t",
            want: &[(1, 111)],
        },
    ]);
}

/// Do a DO UPDATE WHERE, a row value, and an IN nested on another IN's left over the conflicting
/// row's columns; expect each to compare by those columns' collation and affinity.
#[test]
fn where_row_values_and_nested_ins_compare_by_the_target_column() {
    assert_sqlite_answers(&[
        Case {
            name: "WHERE over text",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = 7 WHERE k IN (SELECT 'ABC')",
            table: "t",
            want: &[(1, 7)],
        },
        Case {
            name: "WHERE over an integer",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = 8 WHERE n IN (SELECT '42')",
            table: "t",
            want: &[(1, 8)],
        },
        Case {
            name: "row value",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = ((k, n) IN (SELECT 'ABC', '42'))",
            table: "t",
            want: &[(1, 1)],
        },
        Case {
            name: "IN nested on an IN's left",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = ((k IN (SELECT 'ABC')) IN (SELECT 1))",
            table: "t",
            want: &[(1, 1)],
        },
    ]);
}

/// Do a DO UPDATE whose IN reads `excluded.*` on its left; expect no affinity and BINARY, as
/// SQLite compares a register, though the target's column has both.
#[test]
fn excluded_on_the_left_of_in_lends_no_affinity_and_no_collation() {
    assert_sqlite_answers(&[
        Case {
            name: "excluded text, integer and rowid alias",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'abc', 42, 0) ON CONFLICT(id) DO UPDATE
                SET v = (excluded.k IN (SELECT 'ABC')) + 10 * (excluded.n IN (SELECT '42'))
                    + 100 * (excluded.id IN (SELECT '1'))",
            table: "t",
            want: &[(1, 0)],
        },
        Case {
            name: "excluded equal values still match",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'ABC', 42, 0) ON CONFLICT(id) DO UPDATE
                SET v = (excluded.k IN (SELECT 'ABC')) + 10 * (excluded.n IN (SELECT 42))",
            table: "t",
            want: &[(1, 11)],
        },
        Case {
            name: "excluded in WHERE",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'abc', 42, 0) ON CONFLICT(id) DO UPDATE
                SET v = 9 WHERE excluded.k IN (SELECT 'ABC') OR excluded.n IN (SELECT '42')",
            table: "t",
            want: &[(1, 0)],
        },
        Case {
            name: "row value of a target column and an excluded one",
            setup: T,
            upsert: "INSERT INTO t VALUES (1, 'def', 42, 0) ON CONFLICT(id) DO UPDATE
                SET v = ((k, excluded.n) IN (SELECT 'ABC', '42'))",
            table: "t",
            want: &[(1, 0)],
        },
        Case {
            name: "a target named excluded hides the row to insert",
            setup: "CREATE TABLE excluded(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE,
                n INTEGER, v INTEGER); INSERT INTO excluded VALUES (1, 'abc', 42, 0);",
            upsert: "INSERT INTO excluded VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (excluded.k IN (SELECT 'ABC')) + 10 * (excluded.n IN (SELECT '42'))",
            table: "excluded",
            want: &[(1, 11)],
        },
    ]);
}

/// Do a multi-row upsert, then the same over a WITHOUT ROWID table; expect each conflicting row
/// compared by its own columns' collation and affinity, and `excluded.*` by neither.
#[test]
fn many_rows_and_without_rowid_tables_compare_by_the_target_column() {
    assert_sqlite_answers(&[
        Case {
            name: "many rows, SET",
            setup: T2,
            upsert: "INSERT INTO t VALUES (1, 'q', 0, 0), (2, 'q', 0, 0), (3, 'Q', 0, 0)
                ON CONFLICT(id) DO UPDATE
                SET v = (k IN (SELECT 'ABC')) + 10 * (n IN (SELECT '7'))",
            table: "t",
            want: &[(1, 1), (2, 10), (3, 0)],
        },
        Case {
            name: "many rows, WHERE",
            setup: T2,
            upsert: "INSERT INTO t VALUES (1, 'q', 0, 0), (2, 'q', 0, 0), (3, 'Q', 0, 0)
                ON CONFLICT(id) DO UPDATE
                SET v = 5 WHERE k IN (SELECT 'ABC') OR n IN (SELECT '7')",
            table: "t",
            want: &[(1, 5), (2, 5), (3, 0)],
        },
        Case {
            name: "many rows, excluded",
            setup: T2,
            upsert: "INSERT INTO t VALUES (1, 'ABC', 7, 0), (2, 'abc', 7, 0)
                ON CONFLICT(id) DO UPDATE
                SET v = (excluded.k IN (SELECT 'abc')) + 10 * (excluded.n IN (SELECT '7'))",
            table: "t",
            want: &[(1, 0), (2, 1)],
        },
        Case {
            name: "WITHOUT ROWID",
            setup: W,
            upsert: "INSERT INTO t VALUES (1, 'def', 99, 0) ON CONFLICT(id) DO UPDATE
                SET v = (k IN (SELECT 'ABC')) + 10 * (n IN (SELECT '42'))
                    + 100 * (id IN (SELECT '1'))",
            table: "t",
            want: &[(1, 111)],
        },
        Case {
            name: "WITHOUT ROWID, excluded",
            setup: W,
            upsert: "INSERT INTO t VALUES (1, 'abc', 42, 0) ON CONFLICT(id) DO UPDATE
                SET v = (excluded.k IN (SELECT 'ABC')) + 10 * (excluded.n IN (SELECT '42'))",
            table: "t",
            want: &[(1, 0)],
        },
    ]);
}
