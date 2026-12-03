//! A refused DETACH inside a transaction refuses that statement alone (CLAUDE.md §3: a typed
//! refusal, never a silent drop of the transaction's writes; `AC-NS.2.1`). SQLite 3.54.1's
//! `detachFunc` refuses `main`, `temp`, an unknown name and a database the transaction holds with
//! `SQLITE_ERROR` before it changes anything, and `sqlite3VdbeHalt` rolls back only the statement
//! for an `OE_Abort` error, so the transaction stays open, COMMIT succeeds and its rows persist.
//! Every case runs on the pager's WAL, its MVCC journal and the versioned storage.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, Numeric, OpenOptions,
    PlatformIO, PostgresDialect, SqliteDialect, Value, IO,
};
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Debug, Clone, Copy)]
enum Storage {
    Wal,
    Mvcc,
    Versioned,
}

const STORAGES: [Storage; 3] = [Storage::Wal, Storage::Mvcc, Storage::Versioned];

struct Lab {
    dir: TempDir,
    _db: Arc<Database>,
    conn: Arc<Connection>,
}

impl Lab {
    fn open(storage: Storage, dialect: Arc<dyn Dialect>) -> Self {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("main.db");
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let opts = OpenOptions::new(dialect).db_opts(DatabaseOpts::new().with_attach(true));
        let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
        let connect = match storage {
            Storage::Wal | Storage::Mvcc => ConnectOpts::new(),
            Storage::Versioned => ConnectOpts::new().with_versioned_storage(),
        };
        let conn = db.connect(connect).unwrap();
        if matches!(storage, Storage::Mvcc) {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        Self { dir, _db: db, conn }
    }

    fn sqlite(storage: Storage) -> Self {
        let lab = Self::open(storage, Arc::new(SqliteDialect));
        lab.run("CREATE TABLE t(v INTEGER)");
        lab
    }

    fn attach_aux(&self) {
        let aux = self.dir.path().join("aux.db");
        self.run(&format!("ATTACH '{}' AS aux", aux.to_str().unwrap()));
        self.run("CREATE TABLE aux.a(w INTEGER)");
    }

    fn run(&self, sql: &str) {
        if let Err(error) = self.conn.execute(sql) {
            panic!("`{sql}` failed: {error:?}");
        }
    }

    fn refused(&self, sql: &str, storage: Storage) {
        match self.conn.execute(sql) {
            Err(LimboError::InvalidArgument(_)) => {}
            other => panic!("{storage:?}: `{sql}` must be refused InvalidArgument, got {other:?}"),
        }
    }

    fn ints(&self, sql: &str) -> Vec<i64> {
        let rows = self.conn.prepare(sql).unwrap().run_collect_rows().unwrap();
        rows.iter()
            .map(|row| match row.as_slice() {
                [Value::Numeric(Numeric::Integer(v))] => *v,
                other => panic!("`{sql}`: expected one integer column, got {other:?}"),
            })
            .collect()
    }

    fn in_transaction(&self) -> bool {
        !self.conn.get_auto_commit()
    }
}

/// Do: BEGIN, insert 7, DETACH `main` / `MAIN` / `temp` / an unknown name, COMMIT.
/// Expect: the DETACH refused InvalidArgument, the transaction still open, COMMIT Ok, 7 kept.
#[test]
fn refused_detach_of_main_temp_or_an_unknown_name_keeps_the_transaction() {
    for storage in STORAGES {
        for target in ["'main'", "'MAIN'", "main", "'temp'", "temp", "'no_such'"] {
            let lab = Lab::sqlite(storage);
            lab.run("BEGIN");
            lab.run("INSERT INTO t VALUES (7)");
            lab.refused(&format!("DETACH {target}"), storage);
            assert!(
                lab.in_transaction(),
                "{storage:?}: DETACH {target} refused must leave the transaction open"
            );
            lab.run("COMMIT");
            assert_eq!(
                lab.ints("SELECT v FROM t"),
                vec![7],
                "{storage:?}: DETACH {target}"
            );
        }
    }
}

/// Do: BEGIN, write main and an attached database (or only read the attached one), DETACH it,
/// COMMIT. Expect: the DETACH refused InvalidArgument (the transaction holds it), the transaction
/// still open, COMMIT Ok, both databases' rows kept.
#[test]
fn refused_detach_of_an_attached_database_the_transaction_holds_keeps_the_transaction() {
    for storage in STORAGES {
        for (touch, aux_rows) in [
            ("INSERT INTO aux.a VALUES (70)", vec![70]),
            ("SELECT count(*) FROM aux.a", vec![]),
        ] {
            let lab = Lab::sqlite(storage);
            lab.attach_aux();
            lab.run("BEGIN");
            lab.run("INSERT INTO t VALUES (7)");
            lab.run(touch);
            lab.refused("DETACH aux", storage);
            assert!(
                lab.in_transaction(),
                "{storage:?}: DETACH aux after `{touch}` refused must leave the transaction open"
            );
            lab.run("COMMIT");
            assert_eq!(
                lab.ints("SELECT v FROM t"),
                vec![7],
                "{storage:?}: `{touch}`"
            );
            assert_eq!(
                lab.ints("SELECT w FROM aux.a"),
                aux_rows,
                "{storage:?}: `{touch}`"
            );
        }
    }
}

/// Do: BEGIN, insert 7, SAVEPOINT sp, insert 8, DETACH 'main', RELEASE sp, COMMIT.
/// Expect: the DETACH refused, the savepoint and the transaction kept, both rows committed.
#[test]
fn refused_detach_inside_a_savepoint_keeps_the_savepoint_and_the_transaction() {
    for storage in STORAGES {
        let lab = Lab::sqlite(storage);
        lab.run("BEGIN");
        lab.run("INSERT INTO t VALUES (7)");
        lab.run("SAVEPOINT sp");
        lab.run("INSERT INTO t VALUES (8)");
        lab.refused("DETACH 'main'", storage);
        assert!(
            lab.in_transaction(),
            "{storage:?}: transaction must stay open"
        );
        lab.run("RELEASE sp");
        lab.run("COMMIT");
        assert_eq!(
            lab.ints("SELECT v FROM t ORDER BY v"),
            vec![7, 8],
            "{storage:?}"
        );
    }
}

/// Do: SAVEPOINT sp outside BEGIN, insert 8, DETACH 'main' and DETACH an unknown name,
/// RELEASE sp. Expect: both refused, the savepoint's transaction kept, RELEASE commits 8.
#[test]
fn refused_detach_inside_an_outermost_savepoint_keeps_its_transaction() {
    for storage in STORAGES {
        let lab = Lab::sqlite(storage);
        lab.run("SAVEPOINT sp");
        lab.run("INSERT INTO t VALUES (8)");
        lab.refused("DETACH 'main'", storage);
        lab.refused("DETACH no_such", storage);
        assert!(
            lab.in_transaction(),
            "{storage:?}: savepoint transaction must stay open"
        );
        lab.run("RELEASE sp");
        assert!(
            !lab.in_transaction(),
            "{storage:?}: RELEASE of the outermost savepoint commits"
        );
        assert_eq!(lab.ints("SELECT v FROM t"), vec![8], "{storage:?}");
    }
}

/// Do: BEGIN, insert 7, DETACH an attached database the transaction never touched, COMMIT.
/// Expect: as SQLite 3.54.1, the DETACH succeeds, the transaction stays open and COMMIT keeps 7.
#[test]
fn detach_of_an_attached_database_the_transaction_never_touched_succeeds_inside_it() {
    for storage in STORAGES {
        let lab = Lab::sqlite(storage);
        lab.attach_aux();
        lab.run("BEGIN");
        lab.run("INSERT INTO t VALUES (7)");
        lab.run("DETACH aux");
        assert!(
            lab.in_transaction(),
            "{storage:?}: transaction must stay open"
        );
        lab.run("COMMIT");
        assert_eq!(lab.ints("SELECT v FROM t"), vec![7], "{storage:?}");
        assert!(
            lab.conn.prepare("SELECT w FROM aux.a").is_err(),
            "{storage:?}: aux must be detached"
        );
    }
}

/// Do, under the PostgreSQL dialect: BEGIN, insert 7, violate a primary key, DETACH 'main', then
/// ROLLBACK. Expect: both refused, the engine's transaction left open for its session to end (the
/// session answers `25P02` and rolls it back, `postgres/execute.rs` `refused`), ROLLBACK Ok and 7
/// gone.
#[test]
fn postgres_refused_detach_leaves_the_transaction_for_its_session_to_roll_back() {
    for storage in STORAGES {
        let lab = Lab::open(storage, Arc::new(PostgresDialect::new()));
        lab.run("CREATE TABLE t(v INTEGER)");
        lab.run("CREATE TABLE u(k INTEGER PRIMARY KEY)");
        lab.run("BEGIN");
        lab.run("INSERT INTO t VALUES (7)");
        lab.run("INSERT INTO u VALUES (1)");
        assert!(
            matches!(
                lab.conn.execute("INSERT INTO u VALUES (1)"),
                Err(LimboError::Constraint(_))
            ),
            "{storage:?}: the duplicate key must be refused"
        );
        assert!(lab.in_transaction(), "{storage:?}: after the duplicate key");
        lab.refused("DETACH 'main'", storage);
        assert!(
            lab.in_transaction(),
            "{storage:?}: after the refused DETACH"
        );
        lab.run("ROLLBACK");
        assert!(!lab.in_transaction(), "{storage:?}: ROLLBACK ends it");
        assert_eq!(
            lab.ints("SELECT v FROM t"),
            Vec::<i64>::new(),
            "{storage:?}"
        );
    }
}
