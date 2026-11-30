//! An ORDER BY whose reader takes only some rows (a LIMIT, with any OFFSET) keeps only those rows in
//! its sorter, every other row dropped as it arrives, where every row was sorted
//! (`docs/design/executor.md`, decision 5). Every answer is the first rows of the whole sort, ties
//! in the order the whole sort gives them (AC-T1.1.1: reads as committed; AC-T1.13.4: reads at their
//! latency).

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, Value,
};
use std::num::NonZero;
use std::sync::Arc;

fn open(dir: &std::path::Path) -> Arc<Connection> {
    let io = Arc::new(PlatformIO::new().unwrap());
    let options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new());
    let db = Database::open(io, dir.join("t.db").to_str().unwrap(), options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_collect_rows().unwrap()
}

/// 3,000 rows: g in 0..40, v in 0..60 or NULL one row in 15, h a word in either case, w a real.
fn table(conn: &Arc<Connection>) {
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, h TEXT, w REAL)")
        .unwrap();
    let words = ["ant", "Ant", "bee", "BEE", "cat", "dog", "Dog", "eel"];
    let mut x = 11u64;
    let mut next = || {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        x >> 33
    };
    conn.execute("BEGIN").unwrap();
    for id in 1..=3_000 {
        let g = next() % 40;
        let v = if next() % 15 == 0 {
            "NULL".to_string()
        } else {
            (next() % 60).to_string()
        };
        let h = words[(next() % words.len() as u64) as usize];
        let w = (next() % 1000) as f64 / 4.0;
        conn.execute(format!("INSERT INTO t VALUES ({id}, {g}, {v}, '{h}', {w})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

/// Do: for ORDER BYs ascending and descending, NULLs first and last, under NOCASE, on two keys and
/// on an expression, with DISTINCT and over a GROUP BY, each with LIMITs and OFFSETs from 1 row to
/// all of them (and past every row): ask for the rows with the LIMIT, and for the
/// whole ordering. Expect: the limited answer is the whole ordering's rows from the OFFSET on, as
/// many as the LIMIT, ties in the same order.
#[test]
fn rows_ordered_with_a_limit_are_the_first_rows_of_the_whole_ordering() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open(dir.path());
    table(&conn);
    let orderings = [
        "SELECT id, v FROM t ORDER BY v",
        "SELECT id, v FROM t ORDER BY v DESC",
        "SELECT id, v FROM t ORDER BY v NULLS LAST",
        "SELECT id, v FROM t ORDER BY v DESC NULLS FIRST",
        "SELECT id, h FROM t ORDER BY h COLLATE NOCASE",
        "SELECT id, g, v FROM t ORDER BY g, v DESC",
        "SELECT id FROM t ORDER BY (v * 7) % 13, w DESC",
        "SELECT DISTINCT g FROM t ORDER BY g DESC",
        "SELECT g, COUNT(*) c FROM t GROUP BY g ORDER BY c DESC",
        "SELECT g, SUM(w) s FROM t GROUP BY g ORDER BY s",
    ];
    for whole_sql in orderings {
        let whole = rows(&conn, whole_sql);
        for (limit, offset) in [
            (1, 0),
            (5, 0),
            (7, 3),
            (20, 15),
            (100, 0),
            (1_000, 2_500),
            (70_000, 0),
            (-1, 10),
        ] {
            let got = rows(&conn, &format!("{whole_sql} LIMIT {limit} OFFSET {offset}"));
            let from = offset.min(whole.len());
            let to = if limit < 0 {
                whole.len()
            } else {
                (from + limit as usize).min(whole.len())
            };
            assert_eq!(
                got,
                whole[from..to],
                "{whole_sql} LIMIT {limit} OFFSET {offset}"
            );
        }
        assert!(
            rows(&conn, &format!("{whole_sql} LIMIT 0")).is_empty(),
            "{whole_sql} LIMIT 0"
        );
    }
}

/// Do: under the SQLite and the PostgreSQL dialect, shrink the sorter's buffer to 1 KiB
/// (`PRAGMA cache_size = -1`), so the rows a LIMIT of 200 or 1,000 keeps (some 15 bytes each)
/// outgrow it, and ask for total orderings (ties broken by `id`) with LIMITs and OFFSETs from 1 row
/// to past every row, and for the whole ordering. Expect: each limited answer is the whole
/// ordering's rows from the OFFSET on, as many as the LIMIT: a bound the buffer can't hold sorts
/// every row, spilling, and loses none (docs/design/executor.md, decision 5).
#[test]
fn a_limit_past_the_sorters_buffer_still_answers_the_first_rows_of_the_whole_ordering() {
    for dialect in ["sqlite", "postgres"] {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_with(dir.path(), dialect);
        table(&conn);
        conn.execute("PRAGMA cache_size = -1").unwrap();
        for whole_sql in [
            "SELECT id, w, h FROM t ORDER BY w DESC, h, id",
            "SELECT id, v FROM t ORDER BY v DESC NULLS FIRST, id",
            "SELECT id, h FROM t ORDER BY h COLLATE NOCASE, id DESC",
        ] {
            let whole = rows(&conn, whole_sql);
            for (limit, offset) in [(1, 0), (50, 0), (200, 15), (1_000, 0), (1_000, 2_500)] {
                let got = rows(&conn, &format!("{whole_sql} LIMIT {limit} OFFSET {offset}"));
                let from = offset.min(whole.len());
                let to = (from + limit).min(whole.len());
                assert_eq!(
                    got,
                    whole[from..to],
                    "{dialect}: {whole_sql} LIMIT {limit} OFFSET {offset}"
                );
            }
        }
    }
}

/// The opcodes of `sql`'s program, in order, with each one's p2.
fn opcodes(conn: &Arc<Connection>, sql: &str) -> Vec<(String, i64)> {
    rows(conn, &format!("EXPLAIN {sql}"))
        .iter()
        .map(|r| {
            let name = match &r[1] {
                Value::Text(t) => t.as_str().to_string(),
                other => panic!("opcode {other:?}"),
            };
            let p2 = match &r[3] {
                Value::Numeric(amphora_engine::Numeric::Integer(n)) => *n,
                other => panic!("p2 {other:?}"),
            };
            (name, p2)
        })
        .collect()
}

/// 2,000 items: price in 0..25 with ties (and NULL one row in 40), name a word in either case,
/// body 200 bytes.
fn items(conn: &Arc<Connection>) {
    conn.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, name TEXT, body TEXT)",
    )
    .unwrap();
    let words = ["ant", "Ant", "bee", "BEE", "cat"];
    conn.execute("BEGIN").unwrap();
    for id in 1..=2_000i64 {
        let price = if id % 40 == 0 {
            "NULL".to_string()
        } else {
            ((id * 7919) % 25).to_string()
        };
        let name = words[(id % 5) as usize];
        let body = format!("{id:0>200}");
        conn.execute(format!(
            "INSERT INTO items VALUES ({id}, {}, {price}, '{name}', '{body}')",
            id % 10
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

/// Do: under the SQLite and the PostgreSQL dialect, explain the suite's `sort_wide_unindexed`
/// shape, an ORDER BY of three keys with a LIMIT whose other column is a wide `body`, and ask for
/// it, with its ties on price and on (price, name), NULLs first and last and NOCASE, against the
/// whole ordering. Expect: the program asks the sorter whether the row's key can be kept
/// (`SorterRejects`) before it reads `body` (the table's column 4), jumping past `body`, the
/// record and the insert; and every answer is the whole ordering's rows at its OFFSET.
#[test]
fn a_row_whose_key_cant_be_kept_is_dropped_before_its_other_columns_are_read() {
    for dialect in ["sqlite", "postgres"] {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_with(dir.path(), dialect);
        items(&conn);
        let sql = "SELECT id, price, name, body FROM items ORDER BY price DESC, name, id LIMIT 50";
        let program = opcodes(&conn, sql);
        let rejects = program
            .iter()
            .position(|(op, _)| op == "SorterRejects")
            .unwrap_or_else(|| panic!("{dialect}: no SorterRejects in {program:?}"));
        let body = program
            .iter()
            .position(|(op, p2)| op == "Column" && *p2 == 4)
            .unwrap_or_else(|| panic!("{dialect}: no read of body in {program:?}"));
        assert!(rejects < body, "{dialect}: {program:?}");
        let insert = program
            .iter()
            .position(|(op, _)| op == "SorterInsert")
            .unwrap();
        assert!(
            usize::try_from(program[rejects].1).unwrap() > insert,
            "{dialect}: SorterRejects jumps past the insert: {program:?}"
        );
        for whole_sql in [
            "SELECT id, price, name, body FROM items ORDER BY price DESC, name, id",
            "SELECT id, price, body FROM items ORDER BY price DESC NULLS FIRST, id",
            "SELECT id, name, body FROM items ORDER BY price NULLS LAST, name COLLATE NOCASE, id DESC",
            "SELECT body, id FROM items WHERE grp = 3 ORDER BY price DESC, id",
        ] {
            let whole = rows(&conn, whole_sql);
            for (limit, offset) in [(1, 0), (20, 0), (50, 7), (300, 1_900), (5_000, 0)] {
                let got = rows(&conn, &format!("{whole_sql} LIMIT {limit} OFFSET {offset}"));
                let from = offset.min(whole.len());
                let to = (from + limit).min(whole.len());
                assert_eq!(
                    got,
                    whole[from..to],
                    "{dialect}: {whole_sql} LIMIT {limit} OFFSET {offset}"
                );
            }
        }
    }
}

/// Do: explain ORDER BYs whose other columns call a function (one that changes between calls, one
/// that can fail) or read a virtual table's column (its module's code), one with DISTINCT and one
/// with no LIMIT. Expect: none asks the sorter to drop a row before its columns are computed, so
/// every row computes them as it would without the LIMIT.
#[test]
fn a_row_computing_more_than_column_reads_computes_them_before_the_sorter_decides() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open(dir.path());
    items(&conn);
    for sql in [
        "SELECT id, random() FROM items ORDER BY price LIMIT 5",
        "SELECT id, abs(grp - 3) FROM items ORDER BY price LIMIT 5",
        "SELECT id, length(body) FROM items ORDER BY price LIMIT 5",
        "SELECT DISTINCT grp, name FROM items ORDER BY grp LIMIT 5",
        "SELECT id, body FROM items ORDER BY price",
        "SELECT s.value, i.body FROM generate_series(1, 9) s JOIN items i ON i.id = s.value \
         ORDER BY i.price LIMIT 3",
    ] {
        let program = opcodes(&conn, sql);
        assert!(
            !program.iter().any(|(op, _)| op == "SorterRejects"),
            "{sql}: {program:?}"
        );
    }
}

fn open_with(dir: &std::path::Path, dialect: &str) -> Arc<Connection> {
    let io = Arc::new(PlatformIO::new().unwrap());
    let dialect: Arc<dyn Dialect> = match dialect {
        "postgres" => Arc::new(PostgresDialect::new()),
        _ => Arc::new(SqliteDialect),
    };
    let options = OpenOptions::new(dialect).db_opts(DatabaseOpts::new());
    let db = Database::open(io, dir.join("t.db").to_str().unwrap(), options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

/// Do: a LIMIT and an OFFSET bound as parameters. Expect: the whole ordering's rows they name.
#[test]
fn a_limit_bound_as_a_parameter_keeps_the_rows_it_names() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open(dir.path());
    table(&conn);
    let whole = rows(&conn, "SELECT id, w FROM t ORDER BY w DESC, id");
    let mut stmt = conn
        .prepare("SELECT id, w FROM t ORDER BY w DESC, id LIMIT ? OFFSET ?")
        .unwrap();
    stmt.bind_at(NonZero::new(1).unwrap(), Value::from_i64(9))
        .unwrap();
    stmt.bind_at(NonZero::new(2).unwrap(), Value::from_i64(4))
        .unwrap();
    let got = stmt.run_collect_rows().unwrap();
    assert_eq!(got, whole[4..13]);
}

/// Do: explain an ORDER BY with a LIMIT and one without. Expect: the limited one's sorter is told
/// the register the LIMIT (and OFFSET) is in, the other's isn't.
#[test]
fn only_an_ordering_with_a_limit_tells_its_sorter_how_many_rows() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open(dir.path());
    table(&conn);
    let told = |sql: &str| {
        rows(&conn, &format!("EXPLAIN {sql}")).iter().any(|r| {
            r.iter()
                .any(|v| matches!(v, Value::Text(t) if t.as_str().contains("keep=r[")))
        })
    };
    assert!(told("SELECT id FROM t ORDER BY w LIMIT 5"));
    assert!(told(
        "SELECT g, COUNT(*) c FROM t GROUP BY g ORDER BY c DESC LIMIT 3 OFFSET 2"
    ));
    assert!(!told("SELECT id FROM t ORDER BY w"));
}

/// A SQLite-dialect connection with custom types and generated columns enabled.
fn open_typed(dir: &std::path::Path) -> Arc<Connection> {
    let io = Arc::new(PlatformIO::new().unwrap());
    let options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(
        DatabaseOpts::new()
            .with_custom_types(true)
            .with_generated_columns(true),
    );
    let db = Database::open(io, dir.join("t.db").to_str().unwrap(), options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

/// What `sql` answers, or the error it stops with.
fn outcome(conn: &Arc<Connection>, sql: &str) -> Result<Vec<Vec<Value>>, LimboError> {
    conn.prepare(sql)?.run_collect_rows()
}

/// Expects `whole_sql` with `LIMIT 1` never to ask the sorter to drop a row before its other
/// columns are computed, and both it and `whole_sql` itself to stop with an error `expected`
/// accepts: the error a row the LIMIT drops raises when every row is sorted.
fn a_dropped_row_fails_as_in_the_whole_ordering(
    conn: &Arc<Connection>,
    whole_sql: &str,
    expected: fn(&LimboError) -> bool,
) {
    let limited = format!("{whole_sql} LIMIT 1");
    for sql in [whole_sql, limited.as_str()] {
        match outcome(conn, sql) {
            Err(e) if expected(&e) => {}
            other => panic!("{sql}: {other:?}"),
        }
    }
    let program = opcodes(conn, &limited);
    assert!(
        !program.iter().any(|(op, _)| op == "SorterRejects"),
        "{limited}: {program:?}"
    );
}

/// Do: order a table by `p` with LIMIT 1, so its second row's key can't be kept, where that row's
/// VIRTUAL generated column `bad = abs(k)` overflows (k is i64::MIN; the column added by ALTER
/// TABLE after the rows, as an INSERT computes it); explain it, ask for it and for the whole
/// ordering. Expect: no `SorterRejects` (each row computes `bad` before the sorter sees it), and
/// both stop with IntegerOverflow, as the whole sort does (AC-T1.1.1).
#[test]
fn a_dropped_rows_virtual_generated_column_still_raises_its_error() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_typed(dir.path());
    conn.execute("CREATE TABLE g (p INTEGER, k INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO g VALUES (1, 1), (2, -9223372036854775807 - 1)")
        .unwrap();
    conn.execute("ALTER TABLE g ADD COLUMN bad INTEGER GENERATED ALWAYS AS (abs(k)) VIRTUAL")
        .unwrap();
    a_dropped_row_fails_as_in_the_whole_ordering(&conn, "SELECT p, bad FROM g ORDER BY p", |e| {
        matches!(e, LimboError::IntegerOverflow)
    });
}

/// Do: the same with the column of a custom type whose DECODE (`abs(value)`) overflows on the
/// second row (the first row's is NULL, which isn't decoded), declared directly and through a
/// DOMAIN over that type. Expect: no `SorterRejects`, and both stop with IntegerOverflow
/// (AC-T1.1.1).
#[test]
fn a_dropped_rows_custom_type_decode_still_raises_its_error() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_typed(dir.path());
    conn.execute("CREATE TYPE boom(value integer) BASE integer ENCODE value DECODE abs(value)")
        .unwrap();
    conn.execute("CREATE DOMAIN dboom AS boom").unwrap();
    for ty in ["boom", "dboom"] {
        conn.execute(format!("CREATE TABLE c_{ty} (p INTEGER, b {ty}) STRICT"))
            .unwrap();
        conn.execute(format!("INSERT INTO c_{ty} VALUES (1, NULL)"))
            .unwrap();
        conn.execute(format!(
            "INSERT INTO c_{ty} VALUES (2, -9223372036854775807 - 1)"
        ))
        .unwrap();
        a_dropped_row_fails_as_in_the_whole_ordering(
            &conn,
            &format!("SELECT p, b FROM c_{ty} ORDER BY p"),
            |e| matches!(e, LimboError::IntegerOverflow),
        );
    }
}

/// Do: add a column (ALTER TABLE ADD COLUMN) of a custom type with an ENCODE (`abs(value)`) and no
/// DECODE, whose DEFAULT is i64::MIN, to a table holding one row, so reading that row's short record
/// encodes the DEFAULT; then add a row whose key orders first; order by the key with LIMIT 1.
/// Expect: no `SorterRejects`, and both stop with IntegerOverflow (AC-T1.1.1).
#[test]
fn a_dropped_rows_encoded_default_still_raises_its_error() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open_typed(dir.path());
    conn.execute("CREATE TYPE absenc(value integer) BASE integer ENCODE abs(value)")
        .unwrap();
    conn.execute("CREATE TABLE e (p INTEGER) STRICT").unwrap();
    conn.execute("INSERT INTO e(rowid, p) VALUES (10, 2)")
        .unwrap();
    conn.execute("ALTER TABLE e ADD COLUMN x absenc DEFAULT -9223372036854775808")
        .unwrap();
    conn.execute("INSERT INTO e(rowid, p, x) VALUES (1, 1, 5)")
        .unwrap();
    a_dropped_row_fails_as_in_the_whole_ordering(&conn, "SELECT p, x FROM e ORDER BY p", |e| {
        matches!(e, LimboError::IntegerOverflow)
    });
}

/// 120 rows: k in 0..17 with ties, body 40 bytes except row 60's, 2,000 bytes.
fn wide_row(conn: &Arc<Connection>) {
    conn.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, body TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 1..=120i64 {
        let body = if id == 60 {
            "x".repeat(2_000)
        } else {
            format!("{id:0>40}")
        };
        conn.execute(format!(
            "INSERT INTO b VALUES ({id}, {}, '{body}')",
            (id * 37) % 17
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

/// Do: under a sorter buffer of no bytes (`PRAGMA cache_size = 0`), which holds no row, and of
/// 1 KiB (`PRAGMA cache_size = -1`), which one 2,000-byte row passes alone, ask for orderings with
/// LIMITs and OFFSETs (one ordering puts the wide row first) and for each whole ordering. Expect:
/// each limited answer is the whole ordering's rows at its OFFSET: a row the buffer can't hold ends
/// the keeping and every row is sorted (docs/design/executor.md, decision 5; AC-T1.1.1).
#[test]
fn a_buffer_no_row_fits_still_answers_the_first_rows_of_the_whole_ordering() {
    for cache_size in [0, -1] {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(dir.path());
        wide_row(&conn);
        conn.execute(format!("PRAGMA cache_size = {cache_size}"))
            .unwrap();
        for whole_sql in [
            "SELECT id, k, body FROM b ORDER BY k, id",
            "SELECT id, body FROM b ORDER BY length(body) DESC, id",
            "SELECT body, id FROM b ORDER BY k DESC, id DESC",
        ] {
            let whole = rows(&conn, whole_sql);
            assert_eq!(whole.len(), 120, "{whole_sql}");
            for (limit, offset) in [(1, 0), (3, 0), (10, 5), (60, 0), (5, 100), (200, 0)] {
                let got = rows(&conn, &format!("{whole_sql} LIMIT {limit} OFFSET {offset}"));
                let from = offset.min(whole.len());
                let to = (from + limit).min(whole.len());
                assert_eq!(
                    got,
                    whole[from..to],
                    "cache_size {cache_size}: {whole_sql} LIMIT {limit} OFFSET {offset}"
                );
            }
        }
    }
}

/// Do: a LIMIT of i64::MAX with an OFFSET of 10, whose sum passes i64::MAX, and the same LIMIT
/// alone. Expect: every row of the whole ordering from the OFFSET on (AC-T1.1.1).
#[test]
fn a_limit_and_offset_past_i64_max_answer_every_row_from_the_offset() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open(dir.path());
    table(&conn);
    let whole_sql = "SELECT id, w FROM t ORDER BY w DESC, id";
    let whole = rows(&conn, whole_sql);
    assert_eq!(
        rows(
            &conn,
            &format!("{whole_sql} LIMIT 9223372036854775807 OFFSET 10")
        ),
        whole[10..]
    );
    assert_eq!(
        rows(&conn, &format!("{whole_sql} LIMIT 9223372036854775807")),
        whole
    );
}

/// Do: prepare one ORDER BY with `LIMIT ?` under a 1 KiB sorter buffer and run it bound to 2,500
/// rows (whose keeping outgrows the buffer), then 3, then 2,000, then 3, resetting between runs.
/// Expect: each run answers the whole ordering's first rows, as many as bound: no run's bound or
/// kept rows carry into the next (AC-T1.1.1).
#[test]
fn a_reused_statement_keeps_the_rows_each_bound_limit_names() {
    let dir = tempfile::tempdir().unwrap();
    let conn = open(dir.path());
    table(&conn);
    conn.execute("PRAGMA cache_size = -1").unwrap();
    let whole = rows(&conn, "SELECT id, w FROM t ORDER BY w DESC, id");
    let mut stmt = conn
        .prepare("SELECT id, w FROM t ORDER BY w DESC, id LIMIT ?")
        .unwrap();
    for limit in [2_500usize, 3, 2_000, 3] {
        stmt.reset().unwrap();
        stmt.bind_at(
            NonZero::new(1).unwrap(),
            Value::from_i64(i64::try_from(limit).unwrap()),
        )
        .unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap(), whole[..limit], "{limit}");
    }
}
