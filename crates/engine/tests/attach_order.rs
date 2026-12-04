//! Attachment order across `ATTACH` -> `DETACH` -> `ATTACH`, where the second `ATTACH` reuses the
//! slot the `DETACH` freed. SQLite searches unqualified names temp, main, then attached databases in
//! the order they were attached, and lists them in that order, numbered by their `aDb[]` slot (main
//! 0, temp 1, attached from 2), because `DETACH` compacts its `aDb[]`. Every expected value here is
//! what `sqlite3` 3.54.1 (2026-10-16) answered to the same script on file databases. Each case runs
//! on the WAL, pager-MVCC and versioned storages (`AC-NS.2.1`); the registry names no requirement
//! for attachment order yet.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, OpenOptions, PlatformIO, SqliteDialect, Value,
    IO,
};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Debug, Clone, Copy)]
enum StorageMode {
    Wal,
    PagerMvcc,
    Versioned,
}

const STORAGE_MODES: [StorageMode; 3] = [
    StorageMode::Wal,
    StorageMode::PagerMvcc,
    StorageMode::Versioned,
];

fn open(dir: &Path, mode: StorageMode) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let options =
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_attach(true));
    let db = Database::open(io, dir.join("main.db").to_str().unwrap(), options).unwrap();
    let connect = match mode {
        StorageMode::Wal | StorageMode::PagerMvcc => ConnectOpts::new(),
        StorageMode::Versioned => ConnectOpts::new().with_versioned_storage(),
    };
    let conn = db.connect(connect).unwrap();
    if matches!(mode, StorageMode::PagerMvcc) {
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
    }
    (db, conn)
}

fn attach(conn: &Arc<Connection>, dir: &Path, alias: &str) {
    let path = dir.join(format!("{alias}.db"));
    conn.execute(format!("ATTACH '{}' AS {alias}", path.to_str().unwrap()))
        .unwrap();
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn ints(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    rows(conn, sql)
        .into_iter()
        .map(|row| match row.as_slice() {
            [value] => value
                .as_int()
                .unwrap_or_else(|| panic!("`{sql}` returned {value:?}")),
            other => panic!("`{sql}` returned row {other:?}"),
        })
        .collect()
}

fn texts(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    rows(conn, sql)
        .into_iter()
        .map(|row| match row.as_slice() {
            [Value::Text(text)] => text.as_str().to_string(),
            other => panic!("`{sql}` returned row {other:?}"),
        })
        .collect()
}

/// `(seq, name, file)` of each `PRAGMA database_list` row, in the order the pragma returns them.
fn database_list(conn: &Arc<Connection>) -> Vec<(i64, String, String)> {
    rows(conn, "PRAGMA database_list")
        .into_iter()
        .map(|row| match row.as_slice() {
            [seq, Value::Text(name), Value::Text(file)] => (
                seq.as_int()
                    .unwrap_or_else(|| panic!("PRAGMA database_list returned seq {seq:?}")),
                name.as_str().to_string(),
                file.as_str().to_string(),
            ),
            other => panic!("PRAGMA database_list returned row {other:?}"),
        })
        .collect()
}

fn file_of(dir: &Path, alias: &str) -> String {
    std::fs::canonicalize(dir.join(format!("{alias}.db")))
        .unwrap()
        .to_str()
        .unwrap()
        .to_string()
}

/// `ATTACH firstdb; ATTACH seconddb; DETACH firstdb; ATTACH thirddb`, then a `feed` table in
/// `seconddb` holding 22 and one in `thirddb` holding 33: `thirddb` takes the slot `firstdb` left.
fn reuse_the_detached_slot(dir: &Path, mode: StorageMode) -> (Arc<Database>, Arc<Connection>) {
    let (db, conn) = open(dir, mode);
    attach(&conn, dir, "firstdb");
    attach(&conn, dir, "seconddb");
    conn.execute("DETACH firstdb").unwrap();
    attach(&conn, dir, "thirddb");
    conn.execute("CREATE TABLE seconddb.feed(v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO seconddb.feed VALUES (22)")
        .unwrap();
    conn.execute("CREATE TABLE thirddb.feed(v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO thirddb.feed VALUES (33)")
        .unwrap();
    (db, conn)
}

#[test]
fn an_unqualified_select_reads_the_database_attached_first_after_its_slot_is_reused() {
    for mode in STORAGE_MODES {
        let dir = TempDir::new().unwrap();
        let (_db, conn) = reuse_the_detached_slot(dir.path(), mode);
        assert_eq!(ints(&conn, "SELECT v FROM feed"), [22], "{mode:?}");
    }
}

#[test]
fn unqualified_writes_and_upsert_subqueries_take_the_database_attached_first() {
    for mode in STORAGE_MODES {
        let dir = TempDir::new().unwrap();
        let (_db, conn) = reuse_the_detached_slot(dir.path(), mode);

        conn.execute("UPDATE feed SET v = v + 1").unwrap();
        assert_eq!(ints(&conn, "SELECT v FROM seconddb.feed"), [23], "{mode:?}");
        assert_eq!(ints(&conn, "SELECT v FROM thirddb.feed"), [33], "{mode:?}");

        conn.execute("INSERT INTO feed VALUES (44)").unwrap();
        assert_eq!(
            ints(&conn, "SELECT v FROM seconddb.feed ORDER BY v"),
            [23, 44],
            "{mode:?}"
        );
        assert_eq!(ints(&conn, "SELECT v FROM thirddb.feed"), [33], "{mode:?}");

        conn.execute("DELETE FROM feed WHERE v IN (33, 44)")
            .unwrap();
        assert_eq!(ints(&conn, "SELECT v FROM seconddb.feed"), [23], "{mode:?}");
        assert_eq!(ints(&conn, "SELECT v FROM thirddb.feed"), [33], "{mode:?}");

        conn.execute("CREATE TABLE main.u(k INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO u VALUES (1, 0)").unwrap();
        conn.execute(
            "INSERT INTO u VALUES (1, 0) ON CONFLICT(k) DO UPDATE SET v = (SELECT v FROM feed)",
        )
        .unwrap();
        assert_eq!(ints(&conn, "SELECT v FROM u WHERE k = 1"), [23], "{mode:?}");
    }
}

#[test]
fn database_list_names_attached_databases_in_the_order_they_were_attached() {
    for mode in STORAGE_MODES {
        let dir = TempDir::new().unwrap();
        let (_db, conn) = reuse_the_detached_slot(dir.path(), mode);
        let main = file_of(dir.path(), "main");
        let second = file_of(dir.path(), "seconddb");
        let third = file_of(dir.path(), "thirddb");
        assert_eq!(
            database_list(&conn),
            [
                (0, "main".to_string(), main.clone()),
                (2, "seconddb".to_string(), second.clone()),
                (3, "thirddb".to_string(), third.clone()),
            ],
            "{mode:?}"
        );

        conn.execute("CREATE TEMP TABLE feed(v INTEGER)").unwrap();
        conn.execute("INSERT INTO temp.feed VALUES (11)").unwrap();
        assert_eq!(ints(&conn, "SELECT v FROM feed"), [11], "{mode:?}");
        assert_eq!(
            database_list(&conn),
            [
                (0, "main".to_string(), main),
                (1, "temp".to_string(), String::new()),
                (2, "seconddb".to_string(), second),
                (3, "thirddb".to_string(), third),
            ],
            "{mode:?}"
        );

        conn.execute("DROP TABLE temp.feed").unwrap();
        assert_eq!(ints(&conn, "SELECT v FROM feed"), [22], "{mode:?}");
    }
}

#[test]
fn attachment_order_holds_across_repeated_detach_and_reattach() {
    for mode in STORAGE_MODES {
        let dir = TempDir::new().unwrap();
        let (_db, conn) = open(dir.path(), mode);
        for alias in ["a", "b", "c"] {
            attach(&conn, dir.path(), alias);
        }
        conn.execute("DETACH b").unwrap();
        attach(&conn, dir.path(), "d");
        conn.execute("DETACH a").unwrap();
        attach(&conn, dir.path(), "e");
        attach(&conn, dir.path(), "b2");

        let listed: Vec<(i64, String, String)> =
            [(0, "main"), (2, "c"), (3, "d"), (4, "e"), (5, "b2")]
                .into_iter()
                .map(|(seq, alias)| (seq, alias.to_string(), file_of(dir.path(), alias)))
                .collect();
        assert_eq!(database_list(&conn), listed, "{mode:?}");

        for alias in ["c", "d", "e"] {
            conn.execute(format!("CREATE TABLE {alias}.t(v TEXT)"))
                .unwrap();
            conn.execute(format!("INSERT INTO {alias}.t VALUES ('{alias}')"))
                .unwrap();
        }
        assert_eq!(texts(&conn, "SELECT v FROM t"), ["c"], "{mode:?}");
        conn.execute("DROP TABLE c.t").unwrap();
        assert_eq!(texts(&conn, "SELECT v FROM t"), ["d"], "{mode:?}");
    }
}
