//! ALTER TABLE ... ADD [CONSTRAINT name] FOREIGN KEY: a key added to a table that holds rows checks
//! every row first (MATCH SIMPLE), is kept in the table's schema across reopen, and is enforced on
//! writes exactly as the same key declared by CREATE TABLE is — on WAL, Pager MVCC and Versioned
//! storage (T-PG.9.3: pgbench -i's step `f`).

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
    SqliteDialect, Value, IO,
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

struct TestDb {
    dir: TempDir,
    storage: Storage,
    open: Option<(Arc<Database>, Arc<Connection>)>,
}

fn connect(path: &str, storage: Storage, create: bool) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new().with_without_rowid(true));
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
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fk.db");
        let open = connect(path.to_str().unwrap(), storage, true);
        Self {
            dir,
            storage,
            open: Some(open),
        }
    }

    /// Closes the process's last handles on the file before opening it again, so the schema is
    /// read from the file rather than from a database still held open.
    fn reopen(&mut self) {
        self.open = None;
        let path = self.dir.path().join("fk.db");
        self.open = Some(connect(path.to_str().unwrap(), self.storage, false));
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
