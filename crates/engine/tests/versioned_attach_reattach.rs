//! Attaching a database whose B-trees are on its own versioned storage (`AC-NS.2.1`, G7 step 2).
//!
//! An attached database's schema is its storage's `sqlite_schema` (tree 1), not its pager's
//! page 1, which holds none of its tables. An ATTACH of a file whose storage is recovered from
//! beside it sees every table, index, view and trigger committed there, and their rows, at
//! once: after a DETACH and an ATTACH of the same file under another name, from a database
//! opened fresh, and for a file first made as a main database.

use amphora_engine::storage::versioned::switch;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
    SqliteDialect, Value, IO,
};
use std::path::Path;
use std::sync::Arc;

/// A file database on the versioned storage, ATTACH enabled.
fn open(path: &Path) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io,
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_attach(true)),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn run(conn: &Arc<Connection>, sql: &str) {
    conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .run_collect_rows()
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|&v| Value::from_i64(v)).collect())
        .collect()
}

fn names(names: &[&'static str]) -> Vec<Vec<Value>> {
    names
        .iter()
        .map(|&name| vec![Value::from_text(name)])
        .collect()
}

/// Makes, in the database named `schema` (`main` or an attached one), a table `t` with an index
/// `tv` on `v`, a view `big` of its rows with `v >= 20`, and a trigger `logged` copying each id
/// inserted into `t` into the table `log`; then inserts `(1, 10), (2, 20), (3, 30)`.
fn seed(conn: &Arc<Connection>, schema: &str) {
    run(
        conn,
        &format!("CREATE TABLE {schema}.t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)"),
    );
    run(conn, &format!("CREATE INDEX {schema}.tv ON t (v)"));
    run(conn, &format!("CREATE TABLE {schema}.log (id INTEGER)"));
    run(
        conn,
        &format!("CREATE VIEW {schema}.big AS SELECT id FROM t WHERE v >= 20"),
    );
    run(
        conn,
        &format!(
            "CREATE TRIGGER {schema}.logged AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); END"
        ),
    );
    run(
        conn,
        &format!("INSERT INTO {schema}.t VALUES (1, 10), (2, 20), (3, 30)"),
    );
}

/// Every object [`seed`] makes, by name, as `sqlite_schema` lists them.
const SEEDED: [&str; 5] = ["big", "log", "logged", "t", "tv"];

/// Expects the database named `schema` to hold exactly what [`seed`] committed, through every
/// object it made: the schema rows, a full scan, the index, the view and the trigger's rows.
fn assert_seeded(conn: &Arc<Connection>, schema: &str) {
    assert_eq!(
        rows(
            conn,
            &format!("SELECT name FROM {schema}.sqlite_schema ORDER BY name")
        ),
        names(&SEEDED),
        "{schema}'s schema rows"
    );
    assert_eq!(
        rows(
            conn,
            &format!("SELECT id, v FROM {schema}.t NOT INDEXED ORDER BY id")
        ),
        ints(&[&[1, 10], &[2, 20], &[3, 30]]),
        "{schema}.t, a full scan"
    );
    assert_eq!(
        rows(
            conn,
            &format!("SELECT id FROM {schema}.t INDEXED BY tv WHERE v = 20")
        ),
        ints(&[&[2]]),
        "{schema}.t through its index"
    );
    assert_eq!(
        rows(conn, &format!("SELECT id FROM {schema}.big ORDER BY id")),
        ints(&[&[2], &[3]]),
        "{schema}.big, the view"
    );
    assert_eq!(
        rows(conn, &format!("SELECT id FROM {schema}.log ORDER BY id")),
        ints(&[&[1], &[2], &[3]]),
        "{schema}.log, the trigger's rows"
    );
}

/// Changes the database named `schema`, seeded by [`seed`], through every kind of DML: inserts
/// `(4, 40)` (its trigger logs 4), moves row 1 to `v = 25` and deletes row 2.
fn change(conn: &Arc<Connection>, schema: &str) {
    run(conn, &format!("INSERT INTO {schema}.t VALUES (4, 40)"));
    run(conn, &format!("UPDATE {schema}.t SET v = 25 WHERE id = 1"));
    run(conn, &format!("DELETE FROM {schema}.t WHERE id = 2"));
}

/// Expects the database named `schema` to hold what [`seed`] then [`change`] committed, through
/// a full scan, the index (the moved and the deleted rows' old entries gone), the view and the
/// trigger's rows.
fn assert_changed(conn: &Arc<Connection>, schema: &str) {
    assert_eq!(
        rows(
            conn,
            &format!("SELECT id, v FROM {schema}.t NOT INDEXED ORDER BY id")
        ),
        ints(&[&[1, 25], &[3, 30], &[4, 40]]),
        "{schema}.t, a full scan"
    );
    for (v, ids) in [
        (10, ints(&[])),
        (20, ints(&[])),
        (25, ints(&[&[1]])),
        (40, ints(&[&[4]])),
    ] {
        assert_eq!(
            rows(
                conn,
                &format!("SELECT id FROM {schema}.t INDEXED BY tv WHERE v = {v}")
            ),
            ids,
            "{schema}.t through its index at v = {v}"
        );
    }
    assert_eq!(
        rows(conn, &format!("SELECT id FROM {schema}.big ORDER BY id")),
        ints(&[&[1], &[3], &[4]]),
        "{schema}.big, the view"
    );
    assert_eq!(
        rows(conn, &format!("SELECT id FROM {schema}.log ORDER BY id")),
        ints(&[&[1], &[2], &[3], &[4]]),
        "{schema}.log, the trigger's rows"
    );
}

fn attach(conn: &Arc<Connection>, file: &Path, schema: &str) {
    run(
        conn,
        &format!("ATTACH '{}' AS {schema}", file.to_str().unwrap()),
    );
}

/// AC-NS.2.1: do attach `side.db` as `side`, make a table, an index, a view and a trigger there
/// and insert rows, DETACH it and attach the same file as `other`; expect `other` to hold every
/// object and row at once (a full scan, the index, the view, the trigger's rows), and its
/// INSERT, UPDATE and DELETE to work and fire its trigger. Detached and attached once more as
/// `third`, expect the changed rows; opened as a main database, expect the same rows.
#[test]
fn ac_ns_2_1_a_reattached_versioned_database_holds_its_schema_and_rows() {
    let dir = tempfile::TempDir::new().unwrap();
    let side = dir.path().join("side.db");
    {
        let (_db, conn) = open(&dir.path().join("main.db"));
        attach(&conn, &side, "side");
        seed(&conn, "side");
        assert_seeded(&conn, "side");
        run(&conn, "DETACH side");

        attach(&conn, &side, "other");
        assert_seeded(&conn, "other");
        change(&conn, "other");
        assert_changed(&conn, "other");
        run(&conn, "DETACH other");

        attach(&conn, &side, "third");
        assert_changed(&conn, "third");
        run(&conn, "DETACH third");
    }
    let (_db, conn) = open(&side);
    assert_changed(&conn, "main");
}

/// AC-NS.2.1: do attach `side.db` to one database, seed it, DETACH it and close every
/// connection and database, then open another database fresh and attach `side.db` to it;
/// expect every object and row at once, and its DML to work.
#[test]
fn ac_ns_2_1_a_fresh_database_attaching_a_versioned_file_holds_its_schema_and_rows() {
    let dir = tempfile::TempDir::new().unwrap();
    let side = dir.path().join("side.db");
    {
        let (_db, conn) = open(&dir.path().join("first.db"));
        attach(&conn, &side, "side");
        seed(&conn, "side");
        run(&conn, "DETACH side");
    }
    let (_db, conn) = open(&dir.path().join("second.db"));
    attach(&conn, &side, "other");
    assert_seeded(&conn, "other");
    change(&conn, "other");
    assert_changed(&conn, "other");
}

/// AC-NS.2.1: do make `side.db` as a main database on the versioned storage and seed it, close
/// it, then attach it to another database opened fresh; expect every object and row at once.
#[test]
fn ac_ns_2_1_attaching_a_versioned_main_database_file_holds_its_schema_and_rows() {
    let dir = tempfile::TempDir::new().unwrap();
    let side = dir.path().join("side.db");
    {
        let (_db, conn) = open(&side);
        seed(&conn, "main");
        assert_seeded(&conn, "main");
    }
    let (_db, conn) = open(&dir.path().join("main.db"));
    attach(&conn, &side, "other");
    assert_seeded(&conn, "other");
}

/// AC-NS.2.1: do attach a file that doesn't exist; expect an empty schema that takes a table and
/// its rows, which a reattach of the same file under another name holds.
#[test]
fn ac_ns_2_1_attaching_a_new_file_gives_an_empty_schema_that_takes_tables() {
    let dir = tempfile::TempDir::new().unwrap();
    let fresh = dir.path().join("fresh.db");
    let (_db, conn) = open(&dir.path().join("main.db"));
    attach(&conn, &fresh, "fresh");
    assert_eq!(
        rows(&conn, "SELECT count(*) FROM fresh.sqlite_schema"),
        ints(&[&[0]])
    );
    run(&conn, "CREATE TABLE fresh.t (v INTEGER)");
    run(&conn, "INSERT INTO fresh.t VALUES (7)");
    run(&conn, "DETACH fresh");
    attach(&conn, &fresh, "again");
    assert_eq!(rows(&conn, "SELECT v FROM again.t"), ints(&[&[7]]));
}

/// AC-NS.2.1: do attach `:memory:` to a database on the versioned storage, make a table there and
/// DETACH it; expect the table's rows while attached, its name refused as no database once
/// detached, and an ATTACH of `:memory:` after to be a new, empty database under the same name,
/// the DETACH having let the first go.
#[test]
fn ac_ns_2_1_a_memory_attachment_is_empty_again_after_detach() {
    let dir = tempfile::TempDir::new().unwrap();
    let (_db, conn) = open(&dir.path().join("main.db"));
    run(&conn, "ATTACH ':memory:' AS mem");
    run(&conn, "CREATE TABLE mem.t (v INTEGER)");
    run(&conn, "INSERT INTO mem.t VALUES (5)");
    assert_eq!(rows(&conn, "SELECT v FROM mem.t"), ints(&[&[5]]));
    run(&conn, "DETACH mem");
    let detached = conn.prepare("SELECT v FROM mem.t");
    assert!(
        matches!(detached, Err(LimboError::InvalidArgument(_))),
        "a detached database's table: {:?}",
        detached.err()
    );
    run(&conn, "ATTACH ':memory:' AS mem");
    assert_eq!(
        rows(&conn, "SELECT count(*) FROM mem.sqlite_schema"),
        ints(&[&[0]])
    );
}

/// AC-NS.2.1 and CLAUDE.md §3: do make `wal.db` on its pager (no versioned storage beside it)
/// with a table of one row, then attach it to a database on the versioned storage; expect the
/// attachment's schema to be its new versioned storage's, empty, so a read and a write of the
/// pager's table are refused as of a table it doesn't have, never answered from an empty tree,
/// and the pager's row still there once the file is opened on its pager again. With the
/// environment putting every connection on the versioned storage no file is made on its pager,
/// so the test says so and checks nothing.
#[test]
fn ac_ns_2_1_a_pager_file_attached_on_the_versioned_storage_never_answers_from_an_empty_tree() {
    if switch::asked() {
        eprintln!("pager-only: this test makes a file on its pager, which the switch keeps off");
        return;
    }
    let dir = tempfile::TempDir::new().unwrap();
    let wal = dir.path().join("wal.db");
    let on_pager = || {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            wal.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        (db, conn)
    };
    {
        let (_db, conn) = on_pager();
        run(&conn, "CREATE TABLE t (v INTEGER)");
        run(&conn, "INSERT INTO t VALUES (9)");
        conn.close().unwrap();
    }
    {
        let (_db, conn) = open(&dir.path().join("main.db"));
        attach(&conn, &wal, "w");
        assert_eq!(
            rows(&conn, "SELECT count(*) FROM w.sqlite_schema"),
            ints(&[&[0]])
        );
        let read = conn
            .prepare("SELECT v FROM w.t")
            .and_then(|mut s| s.run_collect_rows());
        assert!(
            matches!(read, Err(LimboError::ParseError(_))),
            "a read of the pager's table: {read:?}"
        );
        let write = conn.execute("INSERT INTO w.t VALUES (10)");
        assert!(
            matches!(write, Err(LimboError::ParseError(_))),
            "a write of the pager's table: {write:?}"
        );
        run(&conn, "DETACH w");
    }
    let (_db, conn) = on_pager();
    assert_eq!(rows(&conn, "SELECT v FROM t"), ints(&[&[9]]));
}
