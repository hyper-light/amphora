//! ALTER TABLE ... ADD [CONSTRAINT name] FOREIGN KEY: a key added to a table that holds rows checks
//! every row first (MATCH SIMPLE), is kept in the table's schema across reopen, and is enforced on
//! writes exactly as the same key declared by CREATE TABLE is — on WAL, Pager MVCC and Versioned
//! storage (T-PG.9.3: pgbench -i's step `f`).

use amphora_engine::dialect::POSTGRES_TABLE_SQL_PREFIX;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, Value, IO,
};
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Debug, Clone, Copy)]
enum Storage {
    Wal,
    PagerMvcc,
    Versioned,
}

const STORAGES: [Storage; 3] = [Storage::Wal, Storage::PagerMvcc, Storage::Versioned];

/// The SQL a session speaks: the engine's own, or PostgreSQL's through its frontend.
#[derive(Debug, Clone, Copy)]
enum Frontend {
    Sqlite,
    Postgres,
}

struct TestDb {
    dir: TempDir,
    storage: Storage,
    frontend: Frontend,
    open: Option<(Arc<Database>, Arc<Connection>)>,
}

fn connect(
    path: &str,
    storage: Storage,
    frontend: Frontend,
    create: bool,
) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let dialect: Arc<dyn Dialect> = match frontend {
        Frontend::Sqlite => Arc::new(SqliteDialect),
        Frontend::Postgres => Arc::new(PostgresDialect::new()),
    };
    let opts = OpenOptions::new(dialect).db_opts(
        DatabaseOpts::new()
            .with_without_rowid(true)
            .with_generated_columns(true),
    );
    let db = Database::open(io, path, opts).unwrap();
    let connect_opts = match storage {
        Storage::Wal | Storage::PagerMvcc => ConnectOpts::new(),
        Storage::Versioned => ConnectOpts::new().with_versioned_storage(),
    };
    let conn = db.connect(connect_opts).unwrap();
    if let Storage::PagerMvcc = storage {
        if create {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        assert_eq!(
            conn.prepare("PRAGMA journal_mode")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_text("mvcc".to_owned())]]
        );
    }
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    (db, conn)
}

impl TestDb {
    fn new(storage: Storage) -> Self {
        Self::speaking(storage, Frontend::Sqlite)
    }

    fn speaking(storage: Storage, frontend: Frontend) -> Self {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fk.db");
        let open = connect(path.to_str().unwrap(), storage, frontend, true);
        Self {
            dir,
            storage,
            frontend,
            open: Some(open),
        }
    }

    /// Closes the process's last handles on the file before opening it again, so the schema is
    /// read from the file rather than from a database still held open.
    fn reopen(&mut self) {
        self.open = None;
        let path = self.dir.path().join("fk.db");
        self.open = Some(connect(
            path.to_str().unwrap(),
            self.storage,
            self.frontend,
            false,
        ));
    }

    fn conn(&self) -> &Arc<Connection> {
        &self.open.as_ref().unwrap().1
    }

    fn ok(&self, sql: &str) {
        if let Err(e) = self.conn().execute(sql) {
            panic!("{:?}: `{sql}` failed: {e:?}", self.storage);
        }
    }

    fn err(&self, sql: &str) -> LimboError {
        match self.conn().execute(sql) {
            Ok(()) => panic!("{:?}: `{sql}` succeeded", self.storage),
            Err(e) => e,
        }
    }

    /// `sql` fails as a broken foreign key fails, with SQLite's message for it.
    fn fk_violation(&self, sql: &str) {
        match self.err(sql) {
            LimboError::ForeignKeyConstraint(message) => {
                assert_eq!(message, "FOREIGN KEY constraint failed", "{sql}")
            }
            other => panic!(
                "{:?}: `{sql}`: expected a foreign key violation, got {other:?}",
                self.storage
            ),
        }
    }

    fn rows(&self, sql: &str) -> Vec<Vec<Value>> {
        self.conn()
            .prepare(sql)
            .unwrap()
            .run_collect_rows()
            .unwrap()
    }

    fn table_sql(&self, table: &str) -> Vec<Vec<Value>> {
        self.rows(&format!(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = '{table}'"
        ))
    }

    /// `PRAGMA foreign_key_list`'s (table, from, to, on_update, on_delete) for each key column.
    fn keys(&self, table: &str) -> Vec<Vec<Value>> {
        self.rows(&format!(
            "SELECT \"table\", \"from\", \"to\", on_update, on_delete FROM pragma_foreign_key_list('{table}') ORDER BY id, seq"
        ))
    }
}

fn int(v: i64) -> Value {
    Value::from_i64(v)
}

fn text(s: &str) -> Value {
    Value::from_text(s.to_owned())
}

fn key(parent: &str, from: &str, to: &str, on_update: &str, on_delete: &str) -> Vec<Value> {
    vec![
        text(parent),
        text(from),
        text(to),
        text(on_update),
        text(on_delete),
    ]
}

/// pgbench -i's tables as the PostgreSQL frontend lowers them: each key a unique index, built by
/// step `p` before step `f` adds the foreign keys, with rows loaded by step `g` before both.
fn load_pgbench(db: &TestDb) {
    for sql in [
        "CREATE TABLE pgbench_branches(bid INT NOT NULL, bbalance INT, filler TEXT)",
        "CREATE TABLE pgbench_tellers(tid INT NOT NULL, bid INT, tbalance INT, filler TEXT)",
        "CREATE TABLE pgbench_accounts(aid INT NOT NULL, bid INT, abalance INT, filler TEXT)",
        "CREATE TABLE pgbench_history(tid INT, bid INT, aid INT, delta INT, mtime TEXT, filler TEXT)",
        "INSERT INTO pgbench_branches VALUES (1, 0, NULL), (2, 0, NULL)",
        "INSERT INTO pgbench_tellers VALUES (1, 1, 0, NULL), (2, 1, 0, NULL), (3, 2, 0, NULL)",
        "INSERT INTO pgbench_accounts VALUES (1, 1, 0, ''), (2, 1, 0, ''), (3, 2, 0, '')",
        "INSERT INTO pgbench_history VALUES (1, 1, 1, 5, 'now', NULL), (3, 2, 3, -5, 'now', NULL)",
        "CREATE UNIQUE INDEX pgbench_branches_pkey ON pgbench_branches(bid)",
        "CREATE UNIQUE INDEX pgbench_tellers_pkey ON pgbench_tellers(tid)",
        "CREATE UNIQUE INDEX pgbench_accounts_pkey ON pgbench_accounts(aid)",
    ] {
        db.ok(sql);
    }
}

const PGBENCH_KEYS: [&str; 5] = [
    "ALTER TABLE pgbench_tellers ADD CONSTRAINT pgbench_tellers_bid_fkey FOREIGN KEY (bid) REFERENCES pgbench_branches(bid)",
    "ALTER TABLE pgbench_accounts ADD CONSTRAINT pgbench_accounts_bid_fkey FOREIGN KEY (bid) REFERENCES pgbench_branches(bid)",
    "ALTER TABLE pgbench_history ADD CONSTRAINT pgbench_history_bid_fkey FOREIGN KEY (bid) REFERENCES pgbench_branches(bid)",
    "ALTER TABLE pgbench_history ADD CONSTRAINT pgbench_history_tid_fkey FOREIGN KEY (tid) REFERENCES pgbench_tellers(tid)",
    "ALTER TABLE pgbench_history ADD CONSTRAINT pgbench_history_aid_fkey FOREIGN KEY (aid) REFERENCES pgbench_accounts(aid)",
];

/// Do: load pgbench's tables, add its five foreign keys, write through them before and after a
/// reopen. Expect: every key added, listed and enforced on child INSERT/UPDATE and parent
/// DELETE/UPDATE in the session that added it and after reopen.
#[test]
fn pgbench_keys_added_to_loaded_tables_persist_and_are_enforced() {
    for storage in STORAGES {
        let mut db = TestDb::new(storage);
        load_pgbench(&db);
        for sql in PGBENCH_KEYS {
            db.ok(sql);
        }
        for pass in ["same session", "reopened"] {
            assert_eq!(
                db.keys("pgbench_history"),
                vec![
                    key("pgbench_branches", "bid", "bid", "NO ACTION", "NO ACTION"),
                    key("pgbench_tellers", "tid", "tid", "NO ACTION", "NO ACTION"),
                    key("pgbench_accounts", "aid", "aid", "NO ACTION", "NO ACTION"),
                ]
                .into_iter()
                .rev()
                .collect::<Vec<_>>(),
                "{storage:?} {pass}"
            );
            assert_eq!(
                db.keys("pgbench_tellers"),
                vec![key(
                    "pgbench_branches",
                    "bid",
                    "bid",
                    "NO ACTION",
                    "NO ACTION"
                )],
                "{storage:?} {pass}"
            );
            db.fk_violation("INSERT INTO pgbench_tellers VALUES (9, 7, 0, NULL)");
            db.fk_violation("UPDATE pgbench_accounts SET bid = 7 WHERE aid = 1");
            db.fk_violation("INSERT INTO pgbench_history VALUES (1, 1, 99, 0, 'now', NULL)");
            db.fk_violation("DELETE FROM pgbench_branches WHERE bid = 2");
            db.fk_violation("UPDATE pgbench_tellers SET tid = 30 WHERE tid = 3");
            db.ok("INSERT INTO pgbench_history VALUES (2, 1, 2, 1, 'now', NULL)");
            db.ok("DELETE FROM pgbench_history WHERE tid = 2");
            assert_eq!(
                db.rows("SELECT count(*) FROM pgbench_branches"),
                vec![vec![int(2)]],
                "{storage:?} {pass}"
            );
            db.reopen();
        }
    }
}

/// Do: add a key to a table one of whose rows has no parent. Expect: `FOREIGN KEY constraint
/// failed`, the table's schema row, its keys and its writes as before, in the session and after
/// reopen; once the row has a parent the same key is added.
#[test]
fn a_row_without_a_parent_refuses_the_key_and_leaves_the_schema_unchanged() {
    for storage in STORAGES {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT)");
        db.ok("CREATE TABLE child(id INTEGER PRIMARY KEY, pid INT)");
        db.ok("INSERT INTO parent VALUES (1, 'a'), (2, 'b')");
        db.ok("INSERT INTO child VALUES (10, 1), (11, 3), (12, 2)");
        let before = db.table_sql("child");
        db.fk_violation("ALTER TABLE child ADD CONSTRAINT child_pid_fkey FOREIGN KEY (pid) REFERENCES parent(id)");
        for pass in ["same session", "reopened"] {
            assert_eq!(db.table_sql("child"), before, "{storage:?} {pass}");
            assert_eq!(
                db.keys("child"),
                Vec::<Vec<Value>>::new(),
                "{storage:?} {pass}"
            );
            db.reopen();
        }
        db.ok("INSERT INTO child VALUES (13, 42)");
        db.ok("DELETE FROM child WHERE pid IN (3, 42)");
        db.ok("ALTER TABLE child ADD CONSTRAINT child_pid_fkey FOREIGN KEY (pid) REFERENCES parent(id)");
        db.fk_violation("INSERT INTO child VALUES (14, 42)");
    }
}

/// Do: add keys to tables whose rows hold NULL in a key column, one column and two. Expect: MATCH
/// SIMPLE: a key with any NULL column has nothing to match, so the keys are added, and such rows
/// are written after; a key of all non-NULL columns without a parent is still refused.
#[test]
fn rows_with_a_null_key_column_pass_match_simple() {
    for storage in STORAGES {
        let db = TestDb::new(storage);
        db.ok("CREATE TABLE p(a INT, b INT, UNIQUE (a, b))");
        db.ok("CREATE TABLE q(a INT UNIQUE)");
        db.ok("CREATE TABLE one(id INTEGER PRIMARY KEY, a INT)");
        db.ok("CREATE TABLE two(id INTEGER PRIMARY KEY, x INT, y INT)");
        db.ok("INSERT INTO p VALUES (1, 1)");
        db.ok("INSERT INTO q VALUES (1)");
        db.ok("INSERT INTO one VALUES (1, NULL), (2, 1)");
        db.ok("INSERT INTO two VALUES (1, NULL, 5), (2, 9, NULL), (3, NULL, NULL), (4, 1, 1)");
        db.ok("ALTER TABLE one ADD FOREIGN KEY (a) REFERENCES q(a)");
        db.ok("ALTER TABLE two ADD FOREIGN KEY (x, y) REFERENCES p(a, b)");
        db.ok("INSERT INTO two VALUES (5, 7, NULL)");
        db.fk_violation("INSERT INTO two VALUES (6, 7, 8)");
        db.fk_violation("INSERT INTO one VALUES (3, 2)");
    }
}

/// Do: add a two-column key with ON DELETE CASCADE and ON UPDATE SET NULL, reopen, then write.
/// Expect: the key listed column by column after reopen, a child without a parent refused, a
/// parent's DELETE taking its children and its UPDATE setting theirs NULL.
#[test]
fn a_composite_key_persists_and_acts() {
    for storage in STORAGES {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE p(a INT, b INT, note TEXT, UNIQUE (a, b))");
        db.ok("CREATE TABLE c(id INTEGER PRIMARY KEY, x INT, y INT)");
        db.ok("INSERT INTO p VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 2, 'z')");
        db.ok("INSERT INTO c VALUES (1, 1, 1), (2, 1, 2), (3, 1, 2), (4, 2, 2)");
        db.ok("ALTER TABLE c ADD CONSTRAINT c_xy_fkey FOREIGN KEY (x, y) REFERENCES p(a, b) ON DELETE CASCADE ON UPDATE SET NULL");
        db.reopen();
        assert_eq!(
            db.keys("c"),
            vec![
                key("p", "x", "a", "SET NULL", "CASCADE"),
                key("p", "y", "b", "SET NULL", "CASCADE"),
            ],
            "{storage:?}"
        );
        db.fk_violation("INSERT INTO c VALUES (5, 2, 1)");
        db.ok("DELETE FROM p WHERE a = 1 AND b = 2");
        db.ok("UPDATE p SET b = 3 WHERE a = 2");
        assert_eq!(
            db.rows("SELECT id, x, y FROM c ORDER BY id"),
            vec![
                vec![int(1), int(1), int(1)],
                vec![int(4), Value::Null, Value::Null],
            ],
            "{storage:?}"
        );
    }
}

/// Do: DROP COLUMN a column of an added key. Expect: refused, the column and the key kept.
#[test]
fn drop_column_of_an_added_key_is_refused() {
    for storage in STORAGES {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
        db.ok("CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT, other INT)");
        db.ok("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)");
        assert!(
            matches!(
                db.err("ALTER TABLE c DROP COLUMN pid"),
                LimboError::ParseError(_)
            ),
            "{storage:?}"
        );
        db.ok("ALTER TABLE c DROP COLUMN other");
        db.reopen();
        assert_eq!(
            db.keys("c"),
            vec![key("p", "pid", "id", "NO ACTION", "NO ACTION")]
        );
        db.fk_violation("INSERT INTO c VALUES (1, 5)");
    }
}

/// Do: add a key to a WITHOUT ROWID table whose key columns sit after its primary key in storage,
/// first with a row without a parent, then without it. Expect: the row is found and the key
/// refused; then the key is added and enforced after reopen (Pager MVCC has no WITHOUT ROWID).
#[test]
fn a_without_rowid_child_is_checked_by_its_columns() {
    for storage in [Storage::Wal, Storage::Versioned] {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
        db.ok("CREATE TABLE c(note TEXT, pid INT, k INT, PRIMARY KEY (k)) WITHOUT ROWID");
        db.ok("INSERT INTO p VALUES (1), (2)");
        db.ok("INSERT INTO c VALUES ('a', 1, 10), ('b', 5, 11), ('c', NULL, 12)");
        db.fk_violation("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)");
        assert_eq!(db.keys("c"), Vec::<Vec<Value>>::new(), "{storage:?}");
        db.ok("UPDATE c SET pid = 2 WHERE k = 11");
        db.ok("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)");
        db.reopen();
        db.fk_violation("INSERT INTO c VALUES ('d', 7, 13)");
        db.fk_violation("DELETE FROM p WHERE id = 2");
        db.ok("INSERT INTO c VALUES ('d', 1, 13)");
    }
}

/// Do: add keys naming what isn't there or isn't a key. Expect: each refused before anything is
/// written, the child's schema row unchanged.
#[test]
fn keys_naming_what_is_not_a_key_are_refused() {
    for storage in STORAGES {
        let db = TestDb::new(storage);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, b INT, UNIQUE (a, b))");
        db.ok("CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT, q INT)");
        db.ok("CREATE VIEW v AS SELECT * FROM p");
        let before = db.table_sql("c");
        for sql in [
            "ALTER TABLE c ADD FOREIGN KEY (nope) REFERENCES p(id)",
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES nosuch(id)",
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(nope)",
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(a)",
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(a, b)",
            "ALTER TABLE c ADD FOREIGN KEY (pid, q) REFERENCES p",
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES v(id)",
            "ALTER TABLE v ADD FOREIGN KEY (id) REFERENCES p(id)",
            "ALTER TABLE nosuch ADD FOREIGN KEY (id) REFERENCES p(id)",
        ] {
            db.err(sql);
        }
        assert_eq!(db.table_sql("c"), before, "{storage:?}");
        assert_eq!(db.keys("c"), Vec::<Vec<Value>>::new(), "{storage:?}");
    }
}

/// One table pair's statements and what each answers: `Ok`, or the error's kind.
fn outcomes(db: &TestDb, statements: &[&str]) -> Vec<String> {
    statements
        .iter()
        .map(|sql| match db.conn().execute(sql) {
            Ok(()) => "ok".to_owned(),
            Err(LimboError::ForeignKeyConstraint(message)) => format!("fk: {message}"),
            Err(e) => format!("error: {e}"),
        })
        .collect()
}

/// Do: run one script of writes, DROP TABLE and RENAME against a key declared by CREATE TABLE and
/// against the same key added by ALTER TABLE, for each ON DELETE / ON UPDATE action. Expect: the
/// same answer to every statement and the same rows after each script (the CREATE TABLE key is the
/// oracle), and the key added by ALTER TABLE kept across reopen.
#[test]
fn an_added_key_acts_as_the_same_key_declared_by_create_table() {
    let script = [
        "INSERT INTO c VALUES (10, 9)",
        "INSERT INTO c VALUES (10, 1)",
        "UPDATE c SET pid = 8 WHERE id = 10",
        "UPDATE p SET id = 5 WHERE id = 1",
        "DELETE FROM p WHERE id = 2",
        "ALTER TABLE p RENAME TO parent",
        "INSERT INTO c VALUES (11, 7)",
        "INSERT INTO c VALUES (12, 3)",
        "DELETE FROM parent WHERE id = 3",
        "DROP TABLE parent",
    ];
    for action in [
        "NO ACTION",
        "RESTRICT",
        "CASCADE",
        "SET NULL",
        "SET DEFAULT",
    ] {
        for storage in STORAGES {
            let declared = TestDb::new(storage);
            let added = TestDb::new(storage);
            let clause = format!("REFERENCES p(id) ON DELETE {action} ON UPDATE {action}");
            for (db, child) in [
                (
                    &declared,
                    format!("CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT DEFAULT 3, FOREIGN KEY (pid) {clause})"),
                ),
                (
                    &added,
                    "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT DEFAULT 3)".to_owned(),
                ),
            ] {
                db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
                db.ok("INSERT INTO p VALUES (1), (2), (3)");
                db.ok(&child);
                db.ok("INSERT INTO c VALUES (1, 1), (2, 2), (3, 2), (4, NULL)");
            }
            let mut added = added;
            added.ok(&format!("ALTER TABLE c ADD FOREIGN KEY (pid) {clause}"));
            added.reopen();
            assert_eq!(
                outcomes(&added, &script),
                outcomes(&declared, &script),
                "{storage:?} {action}"
            );
            assert_eq!(
                added.rows("SELECT id, pid FROM c ORDER BY id"),
                declared.rows("SELECT id, pid FROM c ORDER BY id"),
                "{storage:?} {action}"
            );
        }
    }
}

/// The one TEXT value `rows` holds.
fn only_text(rows: Vec<Vec<Value>>) -> String {
    match rows.as_slice() {
        [row] => match row.as_slice() {
            [Value::Text(t)] => t.as_str().to_string(),
            other => panic!("expected one TEXT value, got {other:?}"),
        },
        other => panic!("expected one row, got {other:?}"),
    }
}

/// A stored PostgreSQL table row's header: its frontend marker and `/* pg_class.oid .. */`.
fn pg_header(sql: &str) -> String {
    let rest = sql
        .strip_prefix(POSTGRES_TABLE_SQL_PREFIX)
        .unwrap_or_else(|| panic!("not a PostgreSQL table row: {sql}"));
    let (header, _) = rest
        .split_once(" */ ")
        .unwrap_or_else(|| panic!("no pg_class header: {sql}"));
    format!("{POSTGRES_TABLE_SQL_PREFIX}{header} */ ")
}

/// Do: under the PostgreSQL frontend, add a named key to a child table that has a primary key, on
/// WAL, Pager MVCC and Versioned storage. Expect: the ALTER succeeds; the child's stored row keeps
/// its `pg_class` OID and `pk=pg` header unchanged, and keeps the key's name (`CONSTRAINT fk`);
/// `pg_class` gives the same OID; all of it after reopen too; and a key one of whose rows has no
/// parent is refused with the table's row unchanged. (T-PG.9.3; REV-PG-W3A-ENGINE-FK P0, P3)
#[test]
fn a_postgres_table_keeps_its_oid_layout_and_key_name_when_a_key_is_added() {
    for storage in STORAGES {
        let mut db = TestDb::speaking(storage, Frontend::Postgres);
        db.ok("CREATE TABLE p (id INT PRIMARY KEY)");
        db.ok("CREATE TABLE c (id INT PRIMARY KEY, pid INT)");
        db.ok("CREATE TABLE orphans (id INT PRIMARY KEY, pid INT)");
        db.ok("INSERT INTO p VALUES (1)");
        db.ok("INSERT INTO c VALUES (10, 1), (11, NULL)");
        db.ok("INSERT INTO orphans VALUES (20, 2)");
        let before = only_text(db.table_sql("c"));
        let header = pg_header(&before);
        assert!(header.ends_with("; pk=pg */ "), "{storage:?}: {before}");
        let oid = db.rows("SELECT oid FROM pg_class WHERE relname = 'c'");
        let orphans_before = db.table_sql("orphans");

        db.ok("ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p(id)");
        db.fk_violation(
            "ALTER TABLE orphans ADD CONSTRAINT ofk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        for pass in ["same session", "reopened"] {
            let after = only_text(db.table_sql("c"));
            assert_eq!(pg_header(&after), header, "{storage:?} {pass}: {after}");
            assert!(
                after.contains("CONSTRAINT fk FOREIGN KEY (pid) REFERENCES p (id)"),
                "{storage:?} {pass}: {after}"
            );
            assert_eq!(
                db.rows("SELECT oid FROM pg_class WHERE relname = 'c'"),
                oid,
                "{storage:?} {pass}"
            );
            assert_eq!(
                db.table_sql("orphans"),
                orphans_before,
                "{storage:?} {pass}"
            );
            assert_eq!(
                db.rows("SELECT id, pid FROM c ORDER BY id"),
                vec![vec![int(10), int(1)], vec![int(11), Value::Null]],
                "{storage:?} {pass}"
            );
            db.reopen();
        }
    }
}

/// Do: add a key on a VIRTUAL generated column to a table that holds rows. Expect: no panic; the
/// column's computed value is what is checked: every row's value has a parent, so the key is added
/// and then enforced on writes; a table whose computed value has no parent refuses the key.
/// (T-PG.9.3; REV-PG-W3A-ENGINE-FK P1 #1)
#[test]
fn a_virtual_generated_key_column_is_checked_by_its_computed_value() {
    let mut db = TestDb::new(Storage::Wal);
    db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
    db.ok("CREATE TABLE c(a INT, v INT AS (a + 1) VIRTUAL)");
    db.ok("CREATE TABLE orphans(a INT, v INT AS (a + 1) VIRTUAL)");
    db.ok("INSERT INTO p VALUES (2), (3)");
    db.ok("INSERT INTO c(a) VALUES (1), (2), (NULL)");
    db.ok("INSERT INTO orphans(a) VALUES (1), (5)");
    db.ok("ALTER TABLE c ADD FOREIGN KEY (v) REFERENCES p(id)");
    db.fk_violation("ALTER TABLE orphans ADD FOREIGN KEY (v) REFERENCES p(id)");
    for pass in ["same session", "reopened"] {
        assert_eq!(
            db.keys("c"),
            vec![key("p", "v", "id", "NO ACTION", "NO ACTION")],
            "{pass}"
        );
        assert_eq!(db.keys("orphans"), Vec::<Vec<Value>>::new(), "{pass}");
        db.fk_violation("INSERT INTO c(a) VALUES (9)");
        db.ok("INSERT INTO c(a) VALUES (1)");
        db.ok("DELETE FROM c WHERE a = 1 AND rowid > 3");
        db.reopen();
    }
}

/// The online DROP COLUMN's record (crates/amphora/src/database/online.rs): column `col` of table
/// `tbl` is dropped and hidden.
fn drop_online(db: &mut TestDb, table: &str, column: &str) {
    db.ok("CREATE TABLE IF NOT EXISTS __amphora_dropped_columns (tbl TEXT NOT NULL, col TEXT NOT NULL, PRIMARY KEY (tbl, col))");
    db.ok(&format!(
        "INSERT INTO __amphora_dropped_columns(tbl, col) VALUES ('{table}', '{column}')"
    ));
    db.reopen();
}

/// Do: drop column `b` online, then add a key to the table; roll the ALTER back in a transaction
/// and to a savepoint, then commit it; reread the schema as extension loading does. Expect: `*`
/// never shows `b` again (in the session, after the extension reparse and after reopen), a
/// rolled-back key is gone, and the committed key is listed. Pager MVCC's open path does not hide
/// an online-dropped column at all, so it has no such column to keep hidden.
/// (T-PG.9.3; REV-PG-W3A-ENGINE-FK P1 #2)
#[test]
fn an_online_dropped_column_stays_dropped_when_a_key_is_added() {
    for storage in [Storage::Wal, Storage::Versioned] {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
        db.ok("CREATE TABLE c(a INT, b INT, d INT)");
        db.ok("INSERT INTO p VALUES (1)");
        db.ok("INSERT INTO c VALUES (1, 7, 8)");
        drop_online(&mut db, "c", "b");
        let visible = vec![vec![int(1), int(8)]];
        assert_eq!(db.rows("SELECT * FROM c"), visible, "{storage:?}");

        db.ok("BEGIN");
        db.ok("ALTER TABLE c ADD FOREIGN KEY (a) REFERENCES p(id)");
        db.ok("ROLLBACK");
        assert_eq!(
            db.keys("c"),
            Vec::<Vec<Value>>::new(),
            "{storage:?} rollback"
        );
        assert_eq!(db.rows("SELECT * FROM c"), visible, "{storage:?} rollback");

        db.ok("BEGIN");
        db.ok("SAVEPOINT s");
        db.ok("ALTER TABLE c ADD FOREIGN KEY (a) REFERENCES p(id)");
        db.ok("ROLLBACK TO s");
        db.ok("RELEASE s");
        db.ok("COMMIT");
        assert_eq!(
            db.keys("c"),
            Vec::<Vec<Value>>::new(),
            "{storage:?} savepoint"
        );

        db.ok("ALTER TABLE c ADD FOREIGN KEY (a) REFERENCES p(id)");
        let added = vec![key("p", "a", "id", "NO ACTION", "NO ACTION")];
        assert_eq!(db.rows("SELECT * FROM c"), visible, "{storage:?} added");
        assert_eq!(db.keys("c"), added, "{storage:?} added");
        db.conn().reparse_schema_after_extension_load().unwrap();
        assert_eq!(db.rows("SELECT * FROM c"), visible, "{storage:?} reparsed");
        db.fk_violation("INSERT INTO c(a, d) VALUES (5, 0)");
        db.reopen();
        assert_eq!(db.rows("SELECT * FROM c"), visible, "{storage:?} reopened");
        assert_eq!(db.keys("c"), added, "{storage:?} reopened");
    }
}

/// Do: reference `p(a, b)` where the only unique index of `p` is `UNIQUE(a, a)`, and reference a
/// key that names a column twice. Expect: both refused as a mismatch: no unique index has each of
/// the key's columns once, so `b` would go unchecked. (T-PG.9.3; REV-PG-W3A-ENGINE-FK P1 #3)
#[test]
fn a_unique_index_naming_a_column_twice_is_no_key_for_two_columns() {
    for storage in STORAGES {
        let db = TestDb::new(storage);
        db.ok("CREATE TABLE p(a INT, b INT)");
        db.ok("CREATE UNIQUE INDEX u ON p(a, a)");
        db.ok("INSERT INTO p VALUES (1, 10)");
        db.ok("CREATE TABLE c(x INT, y INT)");
        db.ok("INSERT INTO c VALUES (1, 999)");
        let before = db.table_sql("c");
        for sql in [
            "ALTER TABLE c ADD FOREIGN KEY (x, y) REFERENCES p(a, b)",
            "ALTER TABLE c ADD FOREIGN KEY (x, y) REFERENCES p(a, a)",
        ] {
            assert!(
                matches!(db.err(sql), LimboError::ForeignKeyConstraint(m) if m.contains("mismatch")),
                "{storage:?}: {sql}"
            );
        }
        assert_eq!(db.table_sql("c"), before, "{storage:?}");
        assert_eq!(db.keys("c"), Vec::<Vec<Value>>::new(), "{storage:?}");
    }
}

/// Do: reference a parent key column named `oid`, `rowid` or `_rowid_` that the parent declares as
/// a TEXT PRIMARY KEY, in a rowid table and a WITHOUT ROWID one. Expect: the declared column is the
/// key: a child row `'abc'` whose parent exists is accepted, a child row `1` (the parent row's
/// rowid, but no parent's key) refuses the key, and writes are checked by the column; a name the
/// parent does not declare is a mismatch. Pager MVCC has no WITHOUT ROWID tables.
/// (T-PG.9.3; REV-PG-W3A-ENGINE-FK P1 #4)
#[test]
fn a_parent_column_named_like_the_rowid_is_that_column() {
    for storage in STORAGES {
        let layouts: &[&str] = match storage {
            Storage::PagerMvcc => &[""],
            Storage::Wal | Storage::Versioned => &["", " WITHOUT ROWID"],
        };
        for name in ["oid", "rowid", "_rowid_"] {
            for without_rowid in layouts {
                let db = TestDb::new(storage);
                let case = format!("{storage:?} {name}{without_rowid}");
                db.ok(&format!(
                    "CREATE TABLE p({name} TEXT PRIMARY KEY){without_rowid}"
                ));
                db.ok("CREATE TABLE c(k TEXT)");
                db.ok("CREATE TABLE orphans(k)");
                db.ok("INSERT INTO p VALUES ('abc')");
                db.ok("INSERT INTO c VALUES ('abc')");
                db.ok("INSERT INTO orphans VALUES (1)");
                db.ok(&format!(
                    "ALTER TABLE c ADD FOREIGN KEY (k) REFERENCES p({name})"
                ));
                db.fk_violation(&format!(
                    "ALTER TABLE orphans ADD FOREIGN KEY (k) REFERENCES p({name})"
                ));
                assert_eq!(
                    db.keys("c"),
                    vec![key("p", "k", name, "NO ACTION", "NO ACTION")],
                    "{case}"
                );
                db.fk_violation("INSERT INTO c VALUES ('1')");
                db.ok("INSERT INTO c VALUES ('abc')");
            }
        }
        let db = TestDb::new(storage);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT)");
        db.ok("CREATE TABLE c(k INT)");
        assert!(
            matches!(
                db.err("ALTER TABLE c ADD FOREIGN KEY (k) REFERENCES p(rowid)"),
                LimboError::ForeignKeyConstraint(m) if m.contains("mismatch")
            ),
            "{storage:?}"
        );
    }
}

/// Do: add a key to a table referencing itself, keys between quoted names with spaces and quotes,
/// a key on a `COLLATE NOCASE` column's unique index, a key on a `DESC` unique index, and a key
/// naming ON DELETE twice. Expect: each checks existing rows as writes would (a self reference by
/// the row itself passes; `'ABC'` finds `'abc'` under NOCASE), persists across reopen, and the
/// repeated action takes the last one, as SQLite does. (T-PG.9.3; REV-PG-W3A-ENGINE-FK P4)
#[test]
fn self_quoted_collated_descending_and_repeated_action_keys() {
    for storage in STORAGES {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE tree(id INTEGER PRIMARY KEY, up INT)");
        db.ok("INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 3)");
        db.ok("ALTER TABLE tree ADD CONSTRAINT up_fk FOREIGN KEY (up) REFERENCES tree(id)");

        db.ok(r#"CREATE TABLE "the ""p""" ("k e y" INTEGER PRIMARY KEY)"#);
        db.ok(r#"CREATE TABLE "the c" ("p id" INT)"#);
        db.ok(r#"INSERT INTO "the ""p""" VALUES (4)"#);
        db.ok(r#"INSERT INTO "the c" VALUES (4)"#);
        db.ok(r#"ALTER TABLE "the c" ADD CONSTRAINT "a ""k""" FOREIGN KEY ("p id") REFERENCES "the ""p"""("k e y")"#);

        db.ok("CREATE TABLE names(n TEXT COLLATE NOCASE UNIQUE)");
        db.ok("CREATE TABLE uses(n TEXT)");
        db.ok("INSERT INTO names VALUES ('abc')");
        db.ok("INSERT INTO uses VALUES ('ABC')");
        db.ok("ALTER TABLE uses ADD FOREIGN KEY (n) REFERENCES names(n)");

        db.ok("CREATE TABLE ranked(r INT)");
        db.ok("CREATE UNIQUE INDEX ranked_desc ON ranked(r DESC)");
        db.ok("CREATE TABLE picks(r INT)");
        db.ok("INSERT INTO ranked VALUES (5), (6)");
        db.ok("INSERT INTO picks VALUES (6)");
        db.ok("ALTER TABLE picks ADD FOREIGN KEY (r) REFERENCES ranked(r) ON DELETE CASCADE ON DELETE RESTRICT");

        for pass in ["same session", "reopened"] {
            assert_eq!(
                db.keys("tree"),
                vec![key("tree", "up", "id", "NO ACTION", "NO ACTION")],
                "{storage:?} {pass}"
            );
            assert_eq!(
                db.keys("the c"),
                vec![key("the \"p\"", "p id", "k e y", "NO ACTION", "NO ACTION")],
                "{storage:?} {pass}"
            );
            assert_eq!(
                db.keys("picks"),
                vec![key("ranked", "r", "r", "NO ACTION", "RESTRICT")],
                "{storage:?} {pass}"
            );
            db.fk_violation("INSERT INTO tree VALUES (4, 9)");
            db.fk_violation(r#"INSERT INTO "the c" VALUES (5)"#);
            db.fk_violation("INSERT INTO uses VALUES ('zzz')");
            db.ok("INSERT INTO uses VALUES ('Abc')");
            db.fk_violation("DELETE FROM ranked WHERE r = 6");
            db.reopen();
        }
    }
}

/// Do: add a key inside a transaction and roll it back, add one after a savepoint and roll back to
/// it, then add it and commit, on WAL, Pager MVCC and Versioned storage. Expect: a rolled-back key
/// leaves the table's row and keys as before and is not enforced; the committed key is listed and
/// enforced in the session and after reopen. (T-PG.9.3; REV-PG-W3A-ENGINE-FK P4)
#[test]
fn a_key_added_in_a_rolled_back_transaction_or_savepoint_is_gone() {
    for storage in STORAGES {
        let mut db = TestDb::new(storage);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
        db.ok("CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT)");
        db.ok("INSERT INTO p VALUES (1)");
        db.ok("INSERT INTO c VALUES (1, 1)");
        let before = db.table_sql("c");
        let none = Vec::<Vec<Value>>::new();

        db.ok("BEGIN");
        db.ok("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p(id)");
        db.ok("ROLLBACK");
        assert_eq!(db.table_sql("c"), before, "{storage:?} rollback");
        assert_eq!(db.keys("c"), none, "{storage:?} rollback");
        db.ok("INSERT INTO c VALUES (2, 9)");
        db.ok("DELETE FROM c WHERE id = 2");

        db.ok("BEGIN");
        db.ok("SAVEPOINT s");
        db.ok("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p(id)");
        db.ok("ROLLBACK TO s");
        db.ok("RELEASE s");
        db.ok("COMMIT");
        assert_eq!(db.table_sql("c"), before, "{storage:?} savepoint");
        assert_eq!(db.keys("c"), none, "{storage:?} savepoint");

        db.ok("BEGIN");
        db.ok("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p(id)");
        db.ok("COMMIT");
        for pass in ["same session", "reopened"] {
            assert_eq!(
                db.keys("c"),
                vec![key("p", "pid", "id", "NO ACTION", "NO ACTION")],
                "{storage:?} {pass}"
            );
            db.fk_violation("INSERT INTO c VALUES (3, 9)");
            db.reopen();
        }
    }
}

/// Do: name ON DELETE and ON UPDATE twice each in a column's REFERENCES (CREATE TABLE and ALTER
/// TABLE ADD COLUMN) and in a table's FOREIGN KEY (ALTER TABLE ADD CONSTRAINT). Expect: every form
/// takes the last of each, as SQLite's grammar (parse.y `refargs`) does. (T-PG.9.3;
/// REV-PG-W3A-ENGINE-FK P3)
#[test]
fn every_references_clause_takes_its_last_action() {
    let actions = "ON DELETE CASCADE ON DELETE RESTRICT ON UPDATE SET NULL ON UPDATE CASCADE";
    let db = TestDb::new(Storage::Wal);
    db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
    db.ok(&format!("CREATE TABLE a(x INT REFERENCES p(id) {actions})"));
    db.ok("CREATE TABLE b(y INT)");
    db.ok(&format!(
        "ALTER TABLE b ADD COLUMN x INT REFERENCES p(id) {actions}"
    ));
    db.ok("CREATE TABLE c(x INT)");
    db.ok(&format!(
        "ALTER TABLE c ADD FOREIGN KEY (x) REFERENCES p(id) {actions}"
    ));
    for table in ["a", "b", "c"] {
        assert_eq!(
            db.keys(table),
            vec![key("p", "x", "id", "CASCADE", "RESTRICT")],
            "{table}"
        );
    }
}

/// Do: add keys naming one VIRTUAL generated column twice, `(v, v)`, and a stored column on both
/// sides of it, `(x, v, x)`, to tables that hold rows. Expect: no panic; each place of the key is
/// checked with the column's computed value: rows whose key has a parent let the key in and it is
/// then enforced on writes, a table holding a row whose key has none refuses it.
/// (T-PG.9.3; REV-PG-W3A-R2 P1 #1)
#[test]
fn a_key_naming_a_virtual_column_twice_is_checked_at_every_place() {
    let db = TestDb::new(Storage::Wal);
    db.ok("CREATE TABLE p(a INT, b INT, PRIMARY KEY(a, b))");
    db.ok("CREATE TABLE q(a INT, b INT, c INT, PRIMARY KEY(a, b, c))");
    for table in ["c", "orphans", "c3", "orphans3"] {
        db.ok(&format!(
            "CREATE TABLE {table}(x INT, v INT GENERATED ALWAYS AS (x + 1) VIRTUAL)"
        ));
    }
    db.ok("INSERT INTO p VALUES (2, 2), (2, 3)");
    db.ok("INSERT INTO q VALUES (1, 2, 1), (1, 2, 2)");
    db.ok("INSERT INTO c(x) VALUES (1), (NULL)");
    db.ok("INSERT INTO orphans(x) VALUES (1), (2)");
    db.ok("INSERT INTO c3(x) VALUES (1)");
    db.ok("INSERT INTO orphans3(x) VALUES (1), (3)");

    db.ok("ALTER TABLE c ADD FOREIGN KEY (v, v) REFERENCES p(a, b)");
    db.fk_violation("ALTER TABLE orphans ADD FOREIGN KEY (v, v) REFERENCES p(a, b)");
    db.ok("ALTER TABLE c3 ADD FOREIGN KEY (x, v, x) REFERENCES q(a, b, c)");
    db.fk_violation("ALTER TABLE orphans3 ADD FOREIGN KEY (x, v, x) REFERENCES q(a, b, c)");

    assert_eq!(
        db.keys("c"),
        vec![
            key("p", "v", "a", "NO ACTION", "NO ACTION"),
            key("p", "v", "b", "NO ACTION", "NO ACTION"),
        ]
    );
    assert_eq!(db.keys("orphans"), Vec::<Vec<Value>>::new());
    assert_eq!(db.keys("orphans3"), Vec::<Vec<Value>>::new());
    db.fk_violation("INSERT INTO c(x) VALUES (2)");
    db.ok("INSERT INTO c(x) VALUES (1)");
    db.fk_violation("INSERT INTO c3(x) VALUES (2)");
    db.ok("INSERT INTO c3(x) VALUES (1)");
}

/// Do: add a key on a VIRTUAL column computed from two other VIRTUAL columns, `v3 = v1 + v2`, of a
/// table that also has a VIRTUAL column the key does not read, to a table whose row computes
/// `v3 = 102`: first against a parent holding only 200, then against one holding 102. Expect: the
/// key checks 102: it is refused against 200 and added against 102, then enforced on writes.
/// (T-PG.9.3; REV-PG-W3A-R2 P1 #2)
#[test]
fn a_key_on_a_virtual_column_of_virtual_columns_checks_its_computed_value() {
    for (other, parent) in [("b + 999", 200), ("b + 100", 200), ("v1 + v1", 200)] {
        let db = TestDb::new(Storage::Wal);
        db.ok("CREATE TABLE p(id INTEGER PRIMARY KEY)");
        db.ok(&format!(
            "CREATE TABLE c(a INT, b INT, v1 INT AS (a + 1) VIRTUAL, v2 INT AS (b + 100) VIRTUAL, \
             v3 INT AS (v1 + v2) VIRTUAL, v_other INT AS ({other}) VIRTUAL)"
        ));
        db.ok("INSERT INTO c(a, b) VALUES (1, 0)");
        assert_eq!(
            db.rows("SELECT v1, v2, v3 FROM c"),
            vec![vec![int(2), int(100), int(102)]],
            "{other}"
        );
        db.ok(&format!("INSERT INTO p VALUES ({parent})"));
        db.fk_violation("ALTER TABLE c ADD FOREIGN KEY (v3) REFERENCES p(id)");
        assert_eq!(db.keys("c"), Vec::<Vec<Value>>::new(), "{other}");

        db.ok("INSERT INTO p VALUES (102)");
        db.ok("ALTER TABLE c ADD FOREIGN KEY (v3) REFERENCES p(id)");
        assert_eq!(
            db.keys("c"),
            vec![key("p", "v3", "id", "NO ACTION", "NO ACTION")],
            "{other}"
        );
        db.fk_violation("INSERT INTO c(a, b) VALUES (5, 5)");
        db.ok("INSERT INTO c(a, b) VALUES (0, 1)");
    }
}

/// Do: interrupt `ALTER TABLE c ADD FOREIGN KEY` at each VM step in turn, on main tables inside
/// BEGIN and in autocommit and on TEMP tables inside BEGIN, on WAL, Pager MVCC and Versioned
/// storage, then roll back what is left and turn foreign keys on. Expect: every interrupted ALTER
/// leaves no key: the table's row and its keys are as before and a row whose parent does not exist
/// goes in. The sweep ends at the first step past the statement's end, where the ALTER succeeds and
/// its key holds. (TEMP in autocommit is left out: an autocommit TEMP schema change interrupted
/// after its SetCookie leaves every later TEMP statement refused SchemaUpdated, ADD COLUMN alike.)
/// (T-PG.9.3; REV-PG-W3A-R2 P1 #3)
#[test]
fn an_interrupted_add_leaves_no_key_behind() {
    use std::sync::atomic::{AtomicU64, Ordering};
    for storage in STORAGES {
        for (explicit, temp) in [(true, ""), (false, ""), (true, "TEMP ")] {
            let db = TestDb::new(storage);
            db.ok(&format!("CREATE {temp}TABLE p(id INTEGER PRIMARY KEY)"));
            db.ok(&format!(
                "CREATE {temp}TABLE c(id INTEGER PRIMARY KEY, pid INT)"
            ));
            db.ok("INSERT INTO p VALUES (1)");
            db.ok("INSERT INTO c VALUES (1, 1)");
            let schema = if temp.is_empty() { "main" } else { "temp" };
            let table_sql = || {
                db.rows(&format!(
                    "SELECT sql FROM {schema}.sqlite_schema WHERE type = 'table' AND name = 'c'"
                ))
            };
            let before = table_sql();
            assert_eq!(before.len(), 1, "{storage:?} {schema}: c's row");
            let mut interrupted = 0u64;
            loop {
                if explicit {
                    db.ok("BEGIN");
                }
                let steps = Arc::new(AtomicU64::new(0));
                let counted = Arc::clone(&steps);
                db.conn().set_progress_handler(
                    1,
                    Some(Box::new(move || {
                        counted.fetch_add(1, Ordering::SeqCst) >= interrupted
                    })),
                );
                let outcome = db
                    .conn()
                    .execute("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)");
                db.conn().set_progress_handler(0, None);
                match outcome {
                    Ok(()) => break,
                    Err(LimboError::Interrupt) => {}
                    Err(other) => panic!("{storage:?} step {interrupted}: {other:?}"),
                }
                if !db.conn().get_auto_commit() {
                    db.ok("ROLLBACK");
                }
                db.ok("PRAGMA foreign_keys = ON");
                let at = format!("{storage:?} {schema} explicit={explicit} step {interrupted}");
                assert_eq!(table_sql(), before, "{at}");
                assert_eq!(db.keys("c"), Vec::<Vec<Value>>::new(), "{at}");
                if let Err(e) = db.conn().execute("INSERT INTO c VALUES (2, 999)") {
                    panic!("{at}: a phantom key refused a row: {e:?}");
                }
                db.ok("DELETE FROM c WHERE id = 2");
                interrupted += 1;
            }
            assert!(
                interrupted > 0,
                "{storage:?} {schema}: no step was interrupted"
            );
            if explicit {
                db.ok("COMMIT");
            }
            assert_ne!(table_sql(), before, "{storage:?} {schema}: c's row");
            assert_eq!(
                db.keys("c"),
                vec![key("p", "pid", "id", "NO ACTION", "NO ACTION")],
                "{storage:?} {schema} explicit={explicit}"
            );
            db.fk_violation("INSERT INTO c VALUES (3, 999)");
        }
    }
}
