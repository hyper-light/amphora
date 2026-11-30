//! An ORDER BY whose reader takes only some rows (a LIMIT, with any OFFSET) keeps only those rows in
//! its sorter, every other row dropped as it arrives, where every row was sorted
//! (`docs/design/executor.md`, decision 5). Every answer is the first rows of the whole sort, ties
//! in the order the whole sort gives them (AC-T1.1.1: reads as committed; AC-T1.13.4: reads at their
//! latency).

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, OpenOptions, PlatformIO,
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
