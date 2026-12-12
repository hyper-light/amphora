//! SQLITE-W2: a standalone `amphora start` serves `state.db` on the versioned engine, each `Q`
//! connection a session on its shard (T-T1.3.1 for every acknowledged write surviving a kill;
//! AC-NS.2.1 for the versioned storage). Each test drives a real server and real connections.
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

#[path = "../examples/sqlite_wire_bench.rs"]
pub mod wire;

use std::collections::BTreeMap;
use std::io::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use amphora::daemon::{ClusterMode, Daemon, LocalEndpoint, PgTlsMode, ServerSpec};
use amphora::serve::{Keys, SqlAnswer, SqlClient, SqlRequest};
use amphora::sqlite_wire::SqliteVersionedDb;
use amphora_api::{Refusal, Statement, Value};
use wire::{Client, Server, Transport};

const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef-sqlite-w2-secret";

fn amphora_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_amphora"))
}

fn st(sql: &str, params: Vec<Value>) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params,
    }
}

fn spec(dir: &Path) -> ServerSpec {
    ServerSpec {
        data_dir: dir.to_path_buf(),
        pg_listen: None,
        native_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        local_owner: Some(LocalEndpoint {
            path: dir.join("amphora.sock"),
        }),
        metrics_listen: None,
        cluster: ClusterMode::SingleVoterLocal,
        tls: None,
        pg_tls_mode: PgTlsMode::Require,
        pg_roles: None,
        session_budget_override: None,
        cluster_secret: Some(SECRET.to_vec()),
        deadline: Duration::from_secs(10),
        cores: Some(4),
        install_signals: false,
        budget: None,
    }
}

fn tcp_only_spec(dir: &Path) -> ServerSpec {
    ServerSpec {
        local_owner: None,
        ..spec(dir)
    }
}

fn tcp(daemon: &Daemon<std::sync::Arc<SqliteVersionedDb>>) -> SqlClient {
    SqlClient::connect(
        &daemon.native_addr().unwrap().to_string(),
        &Keys::plain(SECRET.to_vec()),
        Duration::from_secs(10),
    )
    .unwrap()
}

/// T-T1.3.1: a folder whose `state.db` is on the versioned storage, served by a real
/// `amphora start` (which serves such a folder on the versioned engine); 8 TCP and 8 local-socket
/// clients each insert 25 rows of their own and read each back while the others write; then the
/// server is killed (`SIGKILL` on Unix) and restarted. Expect every acknowledged row, with exactly
/// its value, before and after the kill, and no row that was not acknowledged.
#[test]
fn sixteen_tcp_and_uds_clients_keep_every_acknowledged_write_across_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    drop(SqliteVersionedDb::open(&data.join("state.db"), amphora::memory::process()).unwrap());
    let server = Server::start(&amphora_bin(), &data).unwrap();
    let mut setup = server.connect(Transport::Tcp).unwrap();
    setup
        .write(vec![st(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, client INTEGER NOT NULL, v TEXT NOT NULL)",
            vec![],
        )])
        .unwrap();
    assert!(
        data.join("state.db-versioned").is_dir(),
        "a fresh standalone state.db is on the versioned storage"
    );

    const CLIENTS: i64 = 16;
    const ROWS: i64 = 25;
    let acknowledged: BTreeMap<i64, String> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let transport = if client % 2 == 0 {
                    Transport::Tcp
                } else {
                    Transport::Uds
                };
                let server = &server;
                scope.spawn(move || {
                    let mut conn: Client = server.connect(transport).unwrap();
                    let mut mine = BTreeMap::new();
                    for row in 0..ROWS {
                        let id = client * ROWS + row + 1;
                        let v = format!("c{client}-r{row}");
                        let tables = conn
                            .write(vec![st(
                                "INSERT INTO ledger (id, client, v) VALUES (?1, ?2, ?3)",
                                vec![
                                    Value::Integer(id),
                                    Value::Integer(client),
                                    Value::Text(v.clone()),
                                ],
                            )])
                            .unwrap();
                        assert_eq!(tables[0].affected, 1);
                        let seen = conn
                            .read(st(
                                "SELECT v FROM ledger WHERE id = ?1",
                                vec![Value::Integer(id)],
                            ))
                            .unwrap();
                        assert_eq!(seen.rows, vec![vec![Value::Text(v.clone())]]);
                        mine.insert(id, v);
                    }
                    mine
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    assert_eq!(acknowledged.len(), usize::try_from(CLIENTS * ROWS).unwrap());

    let check = |client: &mut Client| {
        let table = client
            .read(st("SELECT id, v FROM ledger ORDER BY id", vec![]))
            .unwrap();
        let held: BTreeMap<i64, String> = table
            .rows
            .iter()
            .map(|row| match &row[..] {
                [Value::Integer(id), Value::Text(v)] => (*id, v.clone()),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(
            held, acknowledged,
            "the database holds exactly the acknowledged rows"
        );
    };
    check(&mut setup);
    drop(setup);
    let server = server.kill_and_restart().unwrap();
    let mut after = server.connect(Transport::Uds).unwrap();
    check(&mut after);
}

/// A session keeps `SELECT *` compiled across requests; an `ALTER TABLE ... ADD COLUMN` from the
/// same connection and from another one between two runs of it. Expect each run's columns and rows
/// to be the schema's at that run, never the compiled shape of an earlier one.
#[test]
fn a_kept_select_answers_with_the_schema_after_each_change() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut a = tcp(&daemon);
    let mut b = tcp(&daemon);
    a.write(vec![
        st("CREATE TABLE t (x INTEGER)", vec![]),
        st("INSERT INTO t VALUES (1)", vec![]),
    ])
    .unwrap();
    let first = a.read(st("SELECT * FROM t", vec![])).unwrap();
    assert_eq!(first.columns, vec!["x".to_owned()]);
    assert_eq!(first.rows, vec![vec![Value::Integer(1)]]);

    a.write(vec![st(
        "ALTER TABLE t ADD COLUMN y INTEGER DEFAULT 7",
        vec![],
    )])
    .unwrap();
    let second = a.read(st("SELECT * FROM t", vec![])).unwrap();
    assert_eq!(second.columns, vec!["x".to_owned(), "y".to_owned()]);
    assert_eq!(
        second.rows,
        vec![vec![Value::Integer(1), Value::Integer(7)]]
    );

    b.write(vec![st(
        "ALTER TABLE t ADD COLUMN z TEXT DEFAULT 'z'",
        vec![],
    )])
    .unwrap();
    let third = a.read(st("SELECT * FROM t", vec![])).unwrap();
    assert_eq!(
        third.columns,
        vec!["x".to_owned(), "y".to_owned(), "z".to_owned()]
    );
    assert_eq!(
        third.rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(7),
            Value::Text("z".into())
        ]]
    );
}

/// AC-T1.8.R2, AC-NS.2.1: write skew over the wire. Two balances; 8 TCP clients on 4 shards each
/// send 40 two-statement writes that read one balance and add 1 to the other, so two overlapping
/// writes skew and the versioned engine's serializable validation refuses one of them at `COMMIT`.
/// Expect every write acknowledged (a write refused at `COMMIT` for another's commit is run again
/// on the newer state, as one refused at a statement is) and the balances to sum to exactly the
/// writes sent.
#[test]
fn a_write_refused_at_commit_for_skew_is_run_again_until_it_commits() {
    const CLIENTS: i64 = 8;
    const WRITES: i64 = 40;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut setup = tcp(&daemon);
    setup
        .write(vec![
            st(
                "CREATE TABLE balance (k INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
                vec![],
            ),
            st("INSERT INTO balance VALUES (1, 0), (2, 0)", vec![]),
        ])
        .unwrap();
    let refusals: Vec<String> = std::thread::scope(|scope| {
        let clients: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let mut conn = tcp(&daemon);
                scope.spawn(move || {
                    let (read, add) = if client % 2 == 0 { (1, 2) } else { (2, 1) };
                    (0..WRITES)
                        .filter_map(|_| {
                            conn.write(vec![
                                st(
                                    "SELECT v FROM balance WHERE k = ?1",
                                    vec![Value::Integer(read)],
                                ),
                                st(
                                    "UPDATE balance SET v = v + 1 WHERE k = ?1",
                                    vec![Value::Integer(add)],
                                ),
                            ])
                            .err()
                            .map(|error| format!("{error:#}"))
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        clients
            .into_iter()
            .flat_map(|client| client.join().unwrap())
            .collect()
    });
    assert!(
        refusals.is_empty(),
        "{} of {} writes refused, first: {:?}",
        refusals.len(),
        CLIENTS * WRITES,
        refusals.first()
    );
    let sum = setup
        .read(st("SELECT sum(v) FROM balance", vec![]))
        .unwrap();
    assert_eq!(sum.rows, vec![vec![Value::Integer(CLIENTS * WRITES)]]);
}

/// AC-NS.2.1: a connection's multi-statement writes (its transaction control compiled once for the
/// connection) on either side of schema changes, its own and another connection's. Expect each
/// write acknowledged and every row written, with the new columns' values.
#[test]
fn multi_statement_writes_go_on_across_schema_changes() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut a = tcp(&daemon);
    let mut b = tcp(&daemon);
    a.write(vec![
        st("CREATE TABLE t (x INTEGER PRIMARY KEY)", vec![]),
        st("INSERT INTO t VALUES (1)", vec![]),
    ])
    .unwrap();
    b.write(vec![
        st("ALTER TABLE t ADD COLUMN y INTEGER DEFAULT 0", vec![]),
        st("INSERT INTO t VALUES (2, 2)", vec![]),
    ])
    .unwrap();
    a.write(vec![
        st("INSERT INTO t VALUES (3, 3)", vec![]),
        st("UPDATE t SET y = 10 WHERE x = 1", vec![]),
    ])
    .unwrap();
    a.write(vec![
        st("ALTER TABLE t ADD COLUMN z TEXT DEFAULT 'z'", vec![]),
        st("INSERT INTO t VALUES (4, 4, 'four')", vec![]),
    ])
    .unwrap();
    b.write(vec![
        st("INSERT INTO t VALUES (5, 5, 'five')", vec![]),
        st("UPDATE t SET z = 'two' WHERE x = 2", vec![]),
    ])
    .unwrap();
    let all = a
        .read(st("SELECT x, y, z FROM t ORDER BY x", vec![]))
        .unwrap();
    let row = |x: i64, y: i64, z: &str| {
        vec![
            Value::Integer(x),
            Value::Integer(y),
            Value::Text(z.to_owned()),
        ]
    };
    assert_eq!(
        all.rows,
        vec![
            row(1, 10, "z"),
            row(2, 2, "two"),
            row(3, 3, "z"),
            row(4, 4, "four"),
            row(5, 5, "five"),
        ]
    );
}

fn refused(result: anyhow::Result<impl std::fmt::Debug>) -> Refusal {
    let error = result.expect_err("the statement is refused");
    error
        .downcast_ref::<Refusal>()
        .cloned()
        .unwrap_or_else(|| panic!("not a typed refusal: {error:#}"))
}

/// The wire's SQL boundary (`sql::validate`): `VACUUM`, `ATTACH`, `PRAGMA`, and bare
/// `BEGIN`/`COMMIT`/`ROLLBACK`, read or written. Expect each refused `Invalid`, the connection
/// going on, and a refused multi-statement write leaving none of its statements written.
#[test]
fn connection_control_stays_refused_typed_and_a_refused_write_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut c = tcp(&daemon);
    c.write(vec![st("CREATE TABLE t (x INTEGER PRIMARY KEY)", vec![])])
        .unwrap();
    for sql in [
        "VACUUM",
        "ATTACH DATABASE 'other.db' AS other",
        "PRAGMA journal_mode = DELETE",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
    ] {
        assert!(
            matches!(refused(c.read(st(sql, vec![]))), Refusal::Invalid { .. }),
            "read {sql}"
        );
        assert!(
            matches!(
                refused(c.write(vec![st(sql, vec![])])),
                Refusal::Invalid { .. }
            ),
            "write {sql}"
        );
    }
    assert!(matches!(
        refused(c.write(vec![
            st("INSERT INTO t VALUES (1)", vec![]),
            st("VACUUM", vec![]),
        ])),
        Refusal::Invalid { .. }
    ));
    assert!(matches!(
        refused(c.write(vec![
            st("INSERT INTO t VALUES (2)", vec![]),
            st("INSERT INTO t VALUES (2)", vec![]),
        ])),
        Refusal::Invalid { .. }
    ));
    let count = c.read(st("SELECT count(*) FROM t", vec![])).unwrap();
    assert_eq!(count.rows, vec![vec![Value::Integer(0)]]);
}

/// B1: `amphora sql FILE` reading statements from stdin, `FILE` on the versioned storage (one
/// session, one connection). A `TEMP` table lives only as long as the connection that made it, so
/// expect the temp table made on one line to be read on a later one (one database opened for the
/// whole command), and the persistent rows to be there on a later command.
#[test]
fn cli_sql_runs_every_stdin_line_on_one_opened_database() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cli.db");
    drop(SqliteVersionedDb::open(&db, amphora::memory::process()).unwrap());
    let mut child = Command::new(amphora_bin())
        .args(["sql", db.to_str().unwrap(), "--dialect", "sqlite"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"CREATE TABLE kept (x INTEGER);\n\
              INSERT INTO kept VALUES (41);\n\
              CREATE TEMP TABLE scratch (y INTEGER);\n\
              INSERT INTO scratch VALUES (5);\n\
              SELECT y + 1000 FROM scratch;\n",
        )
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("1005"), "{stdout}");

    let again = Command::new(amphora_bin())
        .args([
            "sql",
            db.to_str().unwrap(),
            "--dialect",
            "sqlite",
            "SELECT x + 1000 FROM kept",
        ])
        .output()
        .unwrap();
    assert_eq!(
        again.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert!(String::from_utf8(again.stdout).unwrap().contains("1041"));
}

/// `amphora start --sqlite-engine`: `versioned` on a new folder serves it on the versioned storage
/// (`state.db-versioned/` made); `versioned` on a folder whose `state.db` the store wrote, and an
/// unknown engine, are refused before anything is served, the store's file left as it was.
#[test]
fn sqlite_engine_versioned_serves_a_new_folder_and_refuses_a_store_folder() {
    let dir = tempfile::tempdir().unwrap();
    let start = |data: &Path, engine: &str| {
        Command::new(amphora_bin())
            .arg("start")
            .arg("--data")
            .arg(data)
            .args(["--pg", "off", "--listen", "127.0.0.1:0", "--local", "off"])
            .args(["--sqlite-engine", engine])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };

    let fresh = dir.path().join("fresh");
    let mut child = start(&fresh, "versioned");
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(child.stderr.take().unwrap()),
        &mut line,
    )
    .unwrap();
    assert!(line.contains("amphora: serving"), "{line}");
    assert!(fresh.join("state.db-versioned").is_dir());
    child.kill().unwrap();
    child.wait().unwrap();

    let store = dir.path().join("store");
    std::fs::create_dir_all(&store).unwrap();
    let until = std::time::Instant::now() + Duration::from_secs(30);
    drop(amphora::database::Database::open(&store.join("state.db"), until).unwrap());
    for engine in ["versioned", "bogus"] {
        let out = start(&store, engine).wait_with_output().unwrap();
        assert_ne!(out.status.code(), Some(0), "{engine}");
        assert!(!store.join("state.db-versioned").exists(), "{engine}");
    }
}

/// BUG-CP25-2a: fresh standalone `amphora start` without `--sqlite-engine` serves `Versioned`
/// (`state.db-versioned/` created), while explicit `--sqlite-engine store` on a fresh folder opens
/// the legacy store (`state.db` without `state.db-versioned/`).
#[test]
fn amphora_start_defaults_fresh_standalone_folder_to_versioned() {
    let dir = tempfile::tempdir().unwrap();
    let default_fresh = dir.path().join("default-fresh");
    let mut child = Command::new(amphora_bin())
        .arg("start")
        .arg("--data")
        .arg(&default_fresh)
        .args(["--pg", "off", "--listen", "127.0.0.1:0", "--local", "off"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(child.stderr.take().unwrap()),
        &mut line,
    )
    .unwrap();
    assert!(line.contains("amphora: serving"), "{line}");
    assert!(
        default_fresh.join("state.db-versioned").is_dir(),
        "fresh standalone amphora start must default to Versioned"
    );
    child.kill().unwrap();
    child.wait().unwrap();

    let explicit_store = dir.path().join("explicit-store");
    let mut store_child = Command::new(amphora_bin())
        .arg("start")
        .arg("--data")
        .arg(&explicit_store)
        .args([
            "--pg",
            "off",
            "--listen",
            "127.0.0.1:0",
            "--local",
            "off",
            "--sqlite-engine",
            "store",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut store_line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(store_child.stderr.take().unwrap()),
        &mut store_line,
    )
    .unwrap();
    assert!(store_line.contains("amphora: serving"), "{store_line}");
    assert!(explicit_store.join("state.db").is_file());
    assert!(!explicit_store.join("state.db-versioned").exists());
    store_child.kill().unwrap();
    store_child.wait().unwrap();
}

/// SQLite's `WITHOUT ROWID` tables, as speedtest1 makes them, over the versioned engine's wire: do
/// create one, write two rows and read them back by key; expect the rows in key order, as on the
/// store's engine.
#[test]
fn without_rowid_tables_work_over_the_versioned_wire() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut c = tcp(&daemon);
    c.write(vec![
        st(
            "CREATE TABLE w (k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID",
            vec![],
        ),
        st("INSERT INTO w VALUES ('b', 2), ('a', 1)", vec![]),
    ])
    .unwrap();
    let rows = c.read(st("SELECT k, v FROM w ORDER BY k", vec![])).unwrap();
    assert_eq!(
        rows.rows,
        vec![
            vec![Value::Text("a".into()), Value::Integer(1)],
            vec![Value::Text("b".into()), Value::Integer(2)],
        ]
    );
}

/// A server on a fresh folder whose `state.db` is on the versioned storage, with `t (id INTEGER
/// PRIMARY KEY, v INTEGER NOT NULL)` made.
fn versioned_server(data: &Path) -> Server {
    std::fs::create_dir_all(data).unwrap();
    drop(SqliteVersionedDb::open(&data.join("state.db"), amphora::memory::process()).unwrap());
    let server = Server::start(&amphora_bin(), data).unwrap();
    server
        .connect(Transport::Tcp)
        .unwrap()
        .write(vec![st(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
            vec![],
        )])
        .unwrap();
    server
}

/// The one table an answer holds.
fn table_of(answer: SqlAnswer) -> amphora::serve::Table {
    answer.into_table().unwrap()
}

/// Protocol 4 (SQLITE-W3B, T-T1.3.1): 64 prepared reads and 2 reads by SQL sent in one write over
/// TCP and over the local socket, before any answer is read, keys in a scattered order. Expect 66
/// answers, each in the order asked and each with exactly its key's row.
#[test]
fn pipelined_reads_over_tcp_and_uds_answer_each_in_the_order_asked() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let server = versioned_server(&data);
    let mut setup = server.connect(Transport::Tcp).unwrap();
    let rows: Vec<Statement> = (1..=200)
        .map(|id| {
            st(
                "INSERT INTO t (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Integer(id * 7)],
            )
        })
        .collect();
    for chunk in rows.chunks(50) {
        setup.write(chunk.to_vec()).unwrap();
    }
    for transport in [Transport::Tcp, Transport::Uds] {
        let mut conn = server.connect(transport).unwrap();
        let (select, columns) = conn
            .pipe()
            .prepare("SELECT id, v FROM t WHERE id = ?1")
            .unwrap();
        assert_eq!(columns, ["id", "v"]);
        let keys: Vec<i64> = (0..64).map(|i| (i * 37) % 200 + 1).collect();
        let mut requests: Vec<SqlRequest> = keys
            .iter()
            .map(|&id| SqlRequest::ExecRead {
                id: select,
                params: vec![Value::Integer(id)],
            })
            .collect();
        requests.insert(
            10,
            SqlRequest::Read(st("SELECT v FROM t WHERE id = ?1", vec![Value::Integer(3)])),
        );
        requests.push(SqlRequest::Read(st("SELECT count(*) FROM t", vec![])));
        let answers = conn.pipe().pipeline(&requests).unwrap();
        assert_eq!(answers.len(), 66, "{transport:?}");
        let mut answers = answers.into_iter();
        for (i, id) in keys.iter().enumerate() {
            if i == 10 {
                let by_sql = table_of(answers.next().unwrap());
                assert_eq!(by_sql.rows, [[Value::Integer(21)]], "{transport:?}");
            }
            let table = table_of(answers.next().unwrap());
            assert_eq!(table.columns, ["id", "v"]);
            assert_eq!(
                table.rows,
                [[Value::Integer(*id), Value::Integer(id * 7)]],
                "{transport:?}: answer {i} is key {id}'s"
            );
        }
        let count = table_of(answers.next().unwrap());
        assert_eq!(count.rows, [[Value::Integer(200)]]);
        conn.pipe().close_prepared(select).unwrap();
    }
}

/// Protocol 4 (SQLITE-W3B, T-T1.3.1): 8 clients (4 TCP, 4 local socket) each send 4 pipelines of
/// 64 prepared inserts (`P = 64`), each pipeline in one write, then the server is killed
/// (`SIGKILL`) the moment the last answer is read, and restarted. Expect every insert answered
/// with one row changed, and after the restart exactly the acknowledged rows, each with its value:
/// no acknowledged write lost, no row mismatched.
#[test]
fn pipelined_writes_from_tcp_and_uds_clients_keep_every_acknowledged_row_across_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let server = versioned_server(&data);
    const CLIENTS: i64 = 8;
    const PIPELINES: i64 = 4;
    const DEPTH: i64 = 64;
    let acknowledged: BTreeMap<i64, i64> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let server = &server;
                scope.spawn(move || {
                    let transport = if client % 2 == 0 {
                        Transport::Tcp
                    } else {
                        Transport::Uds
                    };
                    let mut conn = server.connect(transport).unwrap();
                    let (insert, _) = conn
                        .pipe()
                        .prepare("INSERT INTO t (id, v) VALUES (?1, ?2)")
                        .unwrap();
                    let mut mine = BTreeMap::new();
                    for pipeline in 0..PIPELINES {
                        let ids: Vec<i64> = (0..DEPTH)
                            .map(|k| (client * PIPELINES + pipeline) * DEPTH + k + 1)
                            .collect();
                        let requests: Vec<SqlRequest> = ids
                            .iter()
                            .map(|&id| SqlRequest::ExecWrite {
                                id: insert,
                                params: vec![Value::Integer(id), Value::Integer(id * 3 + client)],
                            })
                            .collect();
                        let answers = conn.pipe().pipeline(&requests).unwrap();
                        assert_eq!(answers.len(), ids.len());
                        for (id, answer) in ids.iter().zip(answers) {
                            assert_eq!(table_of(answer).affected, 1, "{transport:?} id {id}");
                            mine.insert(*id, id * 3 + client);
                        }
                    }
                    mine
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    assert_eq!(
        acknowledged.len(),
        usize::try_from(CLIENTS * PIPELINES * DEPTH).unwrap()
    );
    let server = server.kill_and_restart().unwrap();
    let mut check = server.connect(Transport::Tcp).unwrap();
    let all = check
        .read(st("SELECT id, v FROM t ORDER BY id", vec![]))
        .unwrap();
    let after: BTreeMap<i64, i64> = all
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [Value::Integer(id), Value::Integer(v)] => (*id, *v),
            other => panic!("a row of other shape: {other:?}"),
        })
        .collect();
    let lost = acknowledged
        .keys()
        .filter(|id| !after.contains_key(id))
        .count();
    let mismatched = acknowledged
        .iter()
        .filter(|(id, v)| after.get(id).is_some_and(|got| got != *v))
        .count();
    assert_eq!(
        (lost, mismatched),
        (0, 0),
        "lost and mismatched acknowledged rows"
    );
    assert_eq!(
        after.len(),
        acknowledged.len(),
        "no row that was not acknowledged"
    );
}

/// V2 P1 #3 (protocol 4, T-T1.3.1): 256 prepared reads over the local socket, each sent with a
/// 256-byte text parameter and answered with a 256-byte text row, sent in one pipeline: about
/// 70 KiB each way, several times what an `AF_UNIX` socket buffers either way (8 KiB on macOS), so
/// a client that writes every request before reading any answer waits on a server that waits on
/// it. Expect all 256 answers in order, each with exactly its key's row; the 60 s receive only
/// guards the test against that hang.
#[test]
fn a_local_pipeline_larger_than_the_socket_buffers_is_answered_whole() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let server = versioned_server(&data);
    let pad = |id: i64| format!("{id:0>256}");
    let mut setup = server.connect(Transport::Tcp).unwrap();
    setup
        .write(vec![st(
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
            vec![],
        )])
        .unwrap();
    let rows: Vec<Statement> = (1..=64)
        .map(|id| {
            st(
                "INSERT INTO wide (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Text(pad(id))],
            )
        })
        .collect();
    setup.write(rows).unwrap();
    let socket = data.join("amphora.sock");
    let (sent, answered) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let run = || -> anyhow::Result<Vec<SqlAnswer>> {
            let mut conn =
                amphora::daemon::LocalOwnerClient::connect(&socket, Duration::from_secs(30))?;
            let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
            let (select, _) = pipe.prepare("SELECT v FROM wide WHERE id = ?1 AND v = ?2")?;
            let requests: Vec<SqlRequest> = (0..256)
                .map(|i| SqlRequest::ExecRead {
                    id: select,
                    params: vec![Value::Integer(i % 64 + 1), Value::Text(pad(i % 64 + 1))],
                })
                .collect();
            pipe.pipeline(&requests)
        };
        let _ = sent.send(run());
    });
    let answers = answered
        .recv_timeout(Duration::from_secs(60))
        .expect("the pipeline was never answered")
        .unwrap();
    assert_eq!(answers.len(), 256);
    for (i, answer) in (0..256).zip(answers) {
        let id = i % 64 + 1;
        assert_eq!(
            table_of(answer).rows,
            [[Value::Text(pad(id))]],
            "answer {i} is key {id}'s row"
        );
    }
}

/// V2 P1 #3 over TCP (protocol 4, T-T1.3.1): 256 prepared reads, each sent with a 128 KiB text
/// parameter and answered with a 128 KiB text row, in one pipeline over loopback TCP: 32 MiB each
/// way, past what loopback TCP buffers either way even once the kernel grows them (macOS
/// `net.inet.tcp.autorcvbufmax`, 4 MiB; Linux's `tcp_rmem` and `tcp_wmem` maxima, 6 and 4 MiB by
/// default; 512 KiB each way fits them on macOS), so a client that writes every request before
/// reading any answer waits on a server that waits on it. Expect all 256 answers in order, each
/// with exactly its key's row; the 60 s receive only guards the test against that hang.
#[test]
fn a_tcp_pipeline_larger_than_the_socket_buffers_is_answered_whole() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let server = versioned_server(&data);
    let pad = |id: i64| format!("{id:0>8}").repeat(16 << 10);
    let mut setup = server.connect(Transport::Tcp).unwrap();
    setup
        .write(vec![st(
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
            vec![],
        )])
        .unwrap();
    let rows: Vec<Statement> = (1..=64)
        .map(|id| {
            st(
                "INSERT INTO wide (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Text(pad(id))],
            )
        })
        .collect();
    setup.write(rows).unwrap();
    let Client::Tcp(mut conn) = server.connect(Transport::Tcp).unwrap() else {
        panic!("a TCP connection")
    };
    let (sent, answered) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut run = || -> anyhow::Result<Vec<SqlAnswer>> {
            let pipe: &mut dyn amphora::serve::SqlPipe = conn.as_mut();
            let (select, _) = pipe.prepare("SELECT v FROM wide WHERE id = ?1 AND v = ?2")?;
            let requests: Vec<SqlRequest> = (0..256)
                .map(|i| SqlRequest::ExecRead {
                    id: select,
                    params: vec![Value::Integer(i % 64 + 1), Value::Text(pad(i % 64 + 1))],
                })
                .collect();
            pipe.pipeline(&requests)
        };
        let _ = sent.send(run());
    });
    let answers = answered
        .recv_timeout(Duration::from_secs(60))
        .expect("the pipeline was never answered")
        .unwrap();
    assert_eq!(answers.len(), 256);
    for (i, answer) in (0..256).zip(answers) {
        let id = i % 64 + 1;
        assert_eq!(
            table_of(answer).rows,
            [[Value::Text(pad(id))]],
            "answer {i} is key {id}'s row"
        );
    }
}

/// A budget's readings: the limit the test sets as it goes, nothing resident beyond what is charged.
struct Limit(std::sync::Arc<std::sync::atomic::AtomicU64>);

impl amphora::memory::Readings for Limit {
    fn read(&self) -> amphora::memory::Reading {
        amphora::memory::Reading {
            limit: Some(self.0.load(std::sync::atomic::Ordering::SeqCst)),
            resident: None,
        }
    }
}

/// CLAUDE.md §2/§3 (AC-MB.1.1, T-T1.3.1): a request's decoded memory is charged before it runs.
/// A daemon on a budget whose limit is then set 8 MiB past every charge held; one pipeline of
/// three requests: a read, a write of 1000 statements each with 1000 NULL parameters (about 1 MB
/// on the wire, tens of MB once decoded, each NULL a whole `Value`), and a read. Expect three
/// answers in order: both reads' rows, and between them the write refused `TooLarge` for memory,
/// nothing dropped and the connection still serving.
#[test]
fn a_request_past_the_memory_budget_once_decoded_is_refused_between_answered_reads() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let mut conn = tcp(&daemon);
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    assert_eq!(
        table_of(pipe.ask(&SqlRequest::Read(st("SELECT 0", vec![]))).unwrap()).rows,
        [[Value::Integer(0)]]
    );
    let held = [
        amphora::memory::Use::Queues,
        amphora::memory::Use::Images,
        amphora::memory::Use::Caches,
        amphora::memory::Use::Chunks,
        amphora::memory::Use::Sessions,
    ]
    .into_iter()
    .map(|used| budget.held(used))
    .sum::<u64>();
    limit.store(held + (8 << 20), std::sync::atomic::Ordering::SeqCst);
    let wide: Vec<Statement> = (0..1000)
        .map(|_| st("SELECT 1", vec![Value::Null; 1000]))
        .collect();
    let answers = pipe
        .pipeline(&[
            SqlRequest::Read(st("SELECT 1", vec![])),
            SqlRequest::Write(wide),
            SqlRequest::Read(st("SELECT 2", vec![])),
        ])
        .unwrap();
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    let [first, refused, last]: [SqlAnswer; 3] = answers.try_into().unwrap();
    assert_eq!(table_of(first).rows, [[Value::Integer(1)]]);
    assert!(
        matches!(refused, SqlAnswer::Refused(Refusal::TooLarge { .. })),
        "{refused:?}"
    );
    assert_eq!(table_of(last).rows, [[Value::Integer(2)]]);
    assert_eq!(
        table_of(pipe.ask(&SqlRequest::Read(st("SELECT 3", vec![]))).unwrap()).rows,
        [[Value::Integer(3)]]
    );
}

/// R2 P2 #7 (T-T1.3.1, CLAUDE.md §3): a local client's pipeline of a read and an 8 MiB write,
/// to a daemon whose budget is then set 1 MiB past every charge held: the daemon answers the
/// read, refuses the write's frame for memory before it is read whole, and ends the connection
/// while the client is still sending it. Expect both answers (the read's rows, the write refused
/// `TooLarge`), and the client's next request, the budget restored, answered on a new connection
/// rather than written to the one left part written.
#[test]
fn a_local_client_answered_before_it_sent_everything_asks_again_on_a_new_connection() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let mut conn = amphora::daemon::LocalOwnerClient::connect(
        daemon.local_path().unwrap(),
        Duration::from_secs(30),
    )
    .unwrap();
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    let held = [
        amphora::memory::Use::Queues,
        amphora::memory::Use::Images,
        amphora::memory::Use::Caches,
        amphora::memory::Use::Chunks,
        amphora::memory::Use::Sessions,
    ]
    .into_iter()
    .map(|used| budget.held(used))
    .sum::<u64>();
    limit.store(held + (1 << 20), std::sync::atomic::Ordering::SeqCst);
    let answers = pipe
        .pipeline(&[
            SqlRequest::Read(st("SELECT 1", vec![])),
            SqlRequest::Write(vec![st(
                "SELECT ?1",
                vec![Value::Text("x".repeat(8 << 20))],
            )]),
        ])
        .unwrap();
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    let [first, refused]: [SqlAnswer; 2] = answers.try_into().unwrap();
    assert_eq!(table_of(first).rows, [[Value::Integer(1)]]);
    assert!(
        matches!(refused, SqlAnswer::Refused(Refusal::TooLarge { .. })),
        "{refused:?}"
    );
    let again = pipe.ask(&SqlRequest::Read(st("SELECT 3", vec![])));
    assert!(again.is_ok(), "{again:?}");
    assert_eq!(table_of(again.unwrap()).rows, [[Value::Integer(3)]]);
}

/// Protocol 4 (SQLITE-W3B, T-T1.3.1): over TCP and the local socket, one pipeline of 32 pairs, a
/// prepared insert then a prepared read of the row it inserts, sent in one write; the server is
/// killed the moment the last answer is read and restarted. Expect each read answered after its
/// insert with exactly the inserted row (the read runs behind the undurable write, its answer
/// held behind the write's), and every row a read showed still there after the kill.
#[test]
fn a_pipelined_read_behind_a_write_is_answered_only_once_the_write_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let mut server = versioned_server(&data);
    let mut shown = BTreeMap::new();
    for (round, transport) in [Transport::Tcp, Transport::Uds].into_iter().enumerate() {
        let mut conn = server.connect(transport).unwrap();
        let (insert, _) = conn
            .pipe()
            .prepare("INSERT INTO t (id, v) VALUES (?1, ?2)")
            .unwrap();
        let (select, _) = conn
            .pipe()
            .prepare("SELECT v FROM t WHERE id = ?1")
            .unwrap();
        let base = i64::try_from(round).unwrap() * 1000;
        let requests: Vec<SqlRequest> = (1..=32)
            .flat_map(|k| {
                let id = base + k;
                [
                    SqlRequest::ExecWrite {
                        id: insert,
                        params: vec![Value::Integer(id), Value::Integer(id * 11)],
                    },
                    SqlRequest::ExecRead {
                        id: select,
                        params: vec![Value::Integer(id)],
                    },
                ]
            })
            .collect();
        let answers = conn.pipe().pipeline(&requests).unwrap();
        assert_eq!(answers.len(), 64);
        let mut answers = answers.into_iter();
        for k in 1..=32 {
            let id = base + k;
            assert_eq!(
                table_of(answers.next().unwrap()).affected,
                1,
                "{transport:?}"
            );
            let read = table_of(answers.next().unwrap());
            assert_eq!(
                read.rows,
                [[Value::Integer(id * 11)]],
                "{transport:?}: read {id} after its write"
            );
            shown.insert(id, id * 11);
        }
        drop(conn);
        server = server.kill_and_restart().unwrap();
        let mut check = server.connect(Transport::Tcp).unwrap();
        for (id, v) in &shown {
            let got = check
                .read(st(
                    "SELECT v FROM t WHERE id = ?1",
                    vec![Value::Integer(*id)],
                ))
                .unwrap();
            assert_eq!(
                got.rows,
                [[Value::Integer(*v)]],
                "row {id} a read showed survives the kill"
            );
        }
    }
}

/// `requests` as `Q` frames behind the local socket's `Q` tag, as a client sends them.
#[cfg(unix)]
fn local_frames(requests: &[SqlRequest]) -> Vec<u8> {
    let mut bytes = vec![b'Q'];
    for request in requests {
        let payload = postcard::to_allocvec(request).unwrap();
        bytes.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        bytes.extend_from_slice(&payload);
    }
    bytes
}

/// Every answer frame `raw` receives until the server ends the connection (or the guard expires).
#[cfg(unix)]
fn answers_until_closed(raw: &mut std::os::unix::net::UnixStream) -> Vec<SqlAnswer> {
    use std::io::Read as _;
    let mut answers = Vec::new();
    loop {
        let mut head = [0u8; 4];
        if raw.read_exact(&mut head).is_err() {
            return answers;
        }
        let mut payload = vec![0u8; u32::from_le_bytes(head) as usize];
        raw.read_exact(&mut payload).unwrap();
        answers.push(postcard::from_bytes::<SqlAnswer>(&payload).unwrap());
    }
}

/// R2 P2 #3 (T-T1.3.1, CLAUDE.md §2): a daemon whose request deadline is 500 ms; a local
/// client agrees its version, then sends a `Read` frame one byte at a time, each after waiting up
/// to 200 ms on the server's answers or its end of the connection: each byte well inside the
/// deadline, the frame whole only seconds later. Expect the connection ended with only the
/// `Hello` answered: the deadline bounds the whole frame, not each read, so a client can't hold a
/// frame's buffer by trickling it. The 500 ms and 200 ms are inputs; every read waits at most
/// 200 ms, so a server that never ends the connection fails the test rather than hangs it.
#[cfg(unix)]
#[test]
fn a_frame_trickled_past_the_request_deadline_ends_its_connection() {
    use std::io::Read as _;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(ServerSpec {
        deadline: Duration::from_millis(500),
        ..spec(dir.path())
    })
    .unwrap();
    let mut raw = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    raw.write_all(&local_frames(&[SqlRequest::Hello {
        oldest: 1,
        newest: 4,
    }]))
    .unwrap();
    raw.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let frame = local_frames(&[SqlRequest::Read(st("SELECT 7", vec![]))]);
    let waited = |e: &std::io::Error| {
        matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        )
    };
    let mut received = Vec::new();
    let mut buf = [0u8; 256];
    let mut closed = false;
    for byte in &frame[1..] {
        if raw.write_all(std::slice::from_ref(byte)).is_err() {
            closed = true;
            break;
        }
        match raw.read(&mut buf) {
            Ok(0) => {
                closed = true;
                break;
            }
            Ok(read) => received.extend_from_slice(&buf[..read]),
            Err(e) if waited(&e) => {}
            Err(_) => {
                closed = true;
                break;
            }
        }
    }
    if !closed {
        closed = match raw.read_to_end(&mut received) {
            Ok(_) => true,
            Err(e) => !waited(&e),
        };
    }
    assert!(
        closed,
        "the server must end the connection once the frame's deadline passes"
    );
    let answers = decode_answers(&received);
    assert!(
        matches!(answers.as_slice(), [SqlAnswer::Agreed(4)]),
        "{answers:?}"
    );
}

/// The whole answer frames in `bytes`, in order.
#[cfg(unix)]
fn decode_answers(mut bytes: &[u8]) -> Vec<SqlAnswer> {
    let mut answers = Vec::new();
    while bytes.len() >= 4 {
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let Some(payload) = bytes.get(4..4 + len) else {
            break;
        };
        answers.push(postcard::from_bytes::<SqlAnswer>(payload).unwrap());
        bytes = &bytes[4 + len..];
    }
    answers
}

/// V1 P2 #9 / V2 P1 #6 (T-T1.3.1): with the daemon's one session taken, a second local
/// connection sends only a frame's 4-byte length naming `REQUEST_MAX` bytes and nothing more.
/// Expect its admission refused (`Full`) at once, the server reading no frame that size; the 30 s
/// receive only guards the test against a server waiting on 32 MiB that never come.
#[cfg(unix)]
#[test]
fn a_refused_connection_is_answered_without_reading_a_whole_request_bound() {
    let dir = tempfile::tempdir().unwrap();
    let mut spec = spec(dir.path());
    spec.cores = Some(1);
    spec.session_budget_override = Some(1);
    let daemon = Daemon::start_versioned(spec).unwrap();
    let _taken = tcp(&daemon);
    let mut raw = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut bytes = local_frames(&[]);
    bytes.extend_from_slice(
        &u32::try_from(amphora_api::REQUEST_MAX)
            .unwrap()
            .to_le_bytes(),
    );
    raw.write_all(&bytes).unwrap();
    let answers = answers_until_closed(&mut raw);
    assert!(
        matches!(
            answers.as_slice(),
            [SqlAnswer::Refused(Refusal::Full { .. })]
        ),
        "{answers:?}"
    );
}

/// V1 P3 (T-T1.3.1): one pipeline of a Hello, a read, then a frame's length past `REQUEST_MAX`.
/// Expect the Hello and the read answered, in order, then the bad frame refused `TooLarge`, before
/// the connection ends: answers already made are never dropped with the connection.
#[cfg(unix)]
#[test]
fn answers_before_a_frame_past_the_request_bound_leave_before_the_connection_ends() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut raw = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut bytes = local_frames(&[
        SqlRequest::Hello {
            oldest: 1,
            newest: 4,
        },
        SqlRequest::Read(st("SELECT 7", vec![])),
    ]);
    bytes.extend_from_slice(
        &u32::try_from(amphora_api::REQUEST_MAX + 1)
            .unwrap()
            .to_le_bytes(),
    );
    raw.write_all(&bytes).unwrap();
    let mut answers = answers_until_closed(&mut raw).into_iter();
    assert!(matches!(answers.next(), Some(SqlAnswer::Agreed(4))));
    assert_eq!(
        table_of(answers.next().unwrap()).rows,
        [[Value::Integer(7)]]
    );
    assert!(matches!(
        answers.next(),
        Some(SqlAnswer::Refused(Refusal::TooLarge { .. }))
    ));
    assert!(answers.next().is_none());
}

/// P3 (protocol 4, T-T1.3.1): a second Hello on a connection that agreed version 4 and prepared a
/// statement. Expect it refused `Invalid`, and the connection still on version 4: its prepared
/// statement still runs.
#[test]
fn a_second_hello_is_refused_and_the_agreed_version_kept() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut conn = tcp(&daemon);
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    let (id, _) = pipe.prepare("SELECT 5").unwrap();
    let again = pipe
        .ask(&SqlRequest::Hello {
            oldest: 1,
            newest: 1,
        })
        .unwrap();
    assert!(
        matches!(again, SqlAnswer::Refused(Refusal::Invalid { .. })),
        "{again:?}"
    );
    assert_eq!(
        pipe.exec_read(id, vec![]).unwrap().rows,
        [[Value::Integer(5)]]
    );
}

/// Every charge `budget` holds, summed across its uses.
fn held_total(budget: &amphora::memory::Budget) -> u64 {
    [
        amphora::memory::Use::Queues,
        amphora::memory::Use::Images,
        amphora::memory::Use::Caches,
        amphora::memory::Use::Chunks,
        amphora::memory::Use::Sessions,
    ]
    .into_iter()
    .map(|used| budget.held(used))
    .sum::<u64>()
}

/// REV-SQLITE-W3B-R3 P1 #1 (T-T1.3.1, CLAUDE.md §3): a daemon whose memory budget's limit is then
/// set to one byte, leaving no room for a session or a frame's buffer; a local client sends `Q`
/// and its Hello. Expect its admission refused typed (`Unavailable`: the memory budget), not the
/// connection ended unanswered; the 30 s receive only guards the test against a server that never
/// ends the connection.
#[cfg(unix)]
#[test]
fn a_connection_refused_for_memory_is_answered_typed_with_no_room_left() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    limit.store(1, std::sync::atomic::Ordering::SeqCst);
    let mut raw = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    raw.write_all(&local_frames(&[SqlRequest::Hello {
        oldest: 1,
        newest: 4,
    }]))
    .unwrap();
    let answers = answers_until_closed(&mut raw);
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(
            answers.as_slice(),
            [SqlAnswer::Refused(Refusal::Unavailable(_))]
        ),
        "{answers:?}"
    );
    // REV-SQLITE-W3B-R4 P2 #3: the same over TCP, where a refusal sent before the client's
    // Hello is read could be lost to the reset that closing on unread bytes sends.
    limit.store(1, std::sync::atomic::Ordering::SeqCst);
    let over_tcp = SqlClient::connect(
        &daemon.native_addr().unwrap().to_string(),
        &Keys::plain(SECRET.to_vec()),
        Duration::from_secs(30),
    );
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    let Err(error) = over_tcp else {
        panic!("a TCP connection admitted with no room left");
    };
    assert!(
        matches!(
            error.downcast_ref::<Refusal>(),
            Some(Refusal::Unavailable(_))
        ),
        "{error:#}"
    );
    // The Hello sent in two parts: nothing is answered before its last byte is read, so the
    // connection never ends on bytes the server left unread. The 200 ms wait can only let an
    // early answer go unseen, never fail a server that waits.
    use std::io::Read as _;
    limit.store(1, std::sync::atomic::Ordering::SeqCst);
    let mut raw = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    let hello = local_frames(&[SqlRequest::Hello {
        oldest: 1,
        newest: 4,
    }]);
    let (part, last) = hello.split_at(hello.len() - 1);
    raw.write_all(part).unwrap();
    raw.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let early = raw.read(&mut [0u8; 64]);
    assert!(
        matches!(&early, Err(e) if matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        )),
        "answered before the Hello was whole: {early:?}"
    );
    raw.write_all(last).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let answers = answers_until_closed(&mut raw);
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(
            answers.as_slice(),
            [SqlAnswer::Refused(Refusal::Unavailable(_))]
        ),
        "{answers:?}"
    );
}

/// REV-SQLITE-W3B-R4 P1 #1 (T-T1.3.1, CLAUDE.md §3): a table whose 64 columns' names take 4 KiB
/// each; then a daemon whose budget is set 64 KiB past every charge held, and one TCP pipeline
/// of a read and a `Prepare` of `SELECT *` on that table, whose answer (its columns' names, about
/// 256 KiB) is past that room. Expect both answered in order, the read's rows then the prepare
/// refused `TooLarge`, rather than the connection ended with neither; and, the budget restored,
/// the connection still serving.
#[test]
fn a_prepare_whose_answer_is_past_the_memory_budget_is_refused_behind_the_answers_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let mut conn = tcp(&daemon);
    let columns: Vec<String> = (0..64)
        .map(|i| format!("c{i}_{}", "x".repeat(4 << 10)))
        .collect();
    conn.write(vec![st(
        &format!("CREATE TABLE wide ({})", columns.join(", ")),
        vec![],
    )])
    .unwrap();
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    limit.store(
        held_total(&budget) + (64 << 10),
        std::sync::atomic::Ordering::SeqCst,
    );
    let answers = pipe.pipeline(&[
        SqlRequest::Read(st("SELECT 1", vec![])),
        SqlRequest::Prepare {
            sql: "SELECT * FROM wide".to_owned(),
        },
    ]);
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    let answers = answers.unwrap_or_else(|e| panic!("{e:#}"));
    let [first, refused]: [SqlAnswer; 2] = answers.try_into().unwrap();
    assert_eq!(table_of(first).rows, [[Value::Integer(1)]]);
    assert!(
        matches!(refused, SqlAnswer::Refused(Refusal::TooLarge { .. })),
        "{refused:?}"
    );
    assert_eq!(
        table_of(pipe.ask(&SqlRequest::Read(st("SELECT 3", vec![]))).unwrap()).rows,
        [[Value::Integer(3)]]
    );
}

/// REV-SQLITE-W3B-R5 P2 (T-T1.3.1, CLAUDE.md §3): a store daemon (`Daemon::start`) with a table
/// `t` and a table `wide` of one 256 KiB row; then its budget set 64 KiB past every charge held,
/// and one write that inserts into `t` and selects `wide`'s row, whose answer is past that room.
/// Expect the write refused `UnknownOutcome`, since it committed though its answer can't be held,
/// never `TooLarge`, which says nothing was written; and, the budget restored, its row read back.
#[test]
fn a_committed_store_write_whose_answer_is_past_the_memory_budget_is_refused_unknown_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let mut conn = SqlClient::connect(
        &daemon.native_addr().unwrap().to_string(),
        &Keys::plain(SECRET.to_vec()),
        Duration::from_secs(10),
    )
    .unwrap();
    conn.write(vec![
        st("CREATE TABLE t (id INTEGER PRIMARY KEY)", vec![]),
        st("CREATE TABLE wide (v TEXT)", vec![]),
        st(
            "INSERT INTO wide VALUES (?)",
            vec![Value::Text("x".repeat(256 << 10))],
        ),
    ])
    .unwrap();
    limit.store(
        held_total(&budget) + (64 << 10),
        std::sync::atomic::Ordering::SeqCst,
    );
    let written = conn.write(vec![
        st("INSERT INTO t VALUES (1)", vec![]),
        st("SELECT v FROM wide", vec![]),
    ]);
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    let refusal = refused(written);
    assert_eq!(
        conn.read(st("SELECT count(*) FROM t", vec![]))
            .unwrap()
            .rows,
        [[Value::Integer(1)]]
    );
    assert!(matches!(refusal, Refusal::UnknownOutcome), "{refusal:?}");
}

/// REV-SQLITE-W3B-R4 P2 #2 (T-T1.3.1, CLAUDE.md §3): three TCP clients in turn, each sending one
/// 8 MiB write to a daemon whose budget is then set 1 MiB past every charge held: the daemon
/// refuses the write's frame for memory from its length alone and ends the connection while the
/// client is still sending it. Expect every client its one answer, the write refused `TooLarge`,
/// read though its send failed, rather than the send's failure (a broken pipe or a reset).
#[test]
fn a_tcp_client_refused_before_it_sent_its_one_request_reads_the_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    for round in 0..3 {
        let mut conn = tcp(&daemon);
        let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
        limit.store(
            held_total(&budget) + (1 << 20),
            std::sync::atomic::Ordering::SeqCst,
        );
        let answers = pipe.pipeline(&[SqlRequest::Write(vec![st(
            "SELECT ?1",
            vec![Value::Text("x".repeat(8 << 20))],
        )])]);
        limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
        let answers = answers.unwrap_or_else(|e| panic!("round {round}: {e:#}"));
        assert!(
            matches!(
                answers.as_slice(),
                [SqlAnswer::Refused(Refusal::TooLarge { .. })]
            ),
            "round {round}: {answers:?}"
        );
    }
}

/// REV-SQLITE-W3B-R3 P2 #2 (T-T1.3.1, CLAUDE.md §2): a daemon whose request deadline is 500 ms,
/// its one session taken; a second local connection sends only its `Q` tag, then nothing. Expect
/// its admission refused (`Full`) and the connection ended at the deadline rather than held open
/// on a Hello that never comes; the 30 s receive only guards the test against a server that never
/// ends it.
#[cfg(unix)]
#[test]
fn a_refused_connection_that_sends_nothing_is_answered_by_the_request_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let mut spec = spec(dir.path());
    spec.cores = Some(1);
    spec.session_budget_override = Some(1);
    spec.deadline = Duration::from_millis(500);
    let daemon = Daemon::start_versioned(spec).unwrap();
    let _taken = tcp(&daemon);
    let mut raw = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    raw.write_all(&local_frames(&[])).unwrap();
    let answers = answers_until_closed(&mut raw);
    assert!(
        matches!(
            answers.as_slice(),
            [SqlAnswer::Refused(Refusal::Full { .. })]
        ),
        "{answers:?}"
    );
}

/// REV-SQLITE-W3B-R3 P2 #3 (T-T1.3.1): three TCP clients in turn, each pipelining a read and an
/// 8 MiB write to a daemon whose budget is then set 1 MiB past every charge held: the daemon
/// answers the read, refuses the write's frame for memory before it is read whole, and ends the
/// connection while the client is still sending it. Expect every client both answers, the read's
/// rows then the write refused `TooLarge` (its failed send never discards answers already sent),
/// and its next request refused rather than written to a connection left part written.
#[test]
fn a_tcp_client_answered_before_it_sent_everything_keeps_its_answers() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    for round in 0..3 {
        let mut conn = tcp(&daemon);
        let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
        limit.store(
            held_total(&budget) + (1 << 20),
            std::sync::atomic::Ordering::SeqCst,
        );
        let answers = pipe.pipeline(&[
            SqlRequest::Read(st("SELECT 1", vec![])),
            SqlRequest::Write(vec![st(
                "SELECT ?1",
                vec![Value::Text("x".repeat(8 << 20))],
            )]),
        ]);
        limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
        let answers = answers.unwrap_or_else(|e| panic!("round {round}: {e:#}"));
        let [first, refused]: [SqlAnswer; 2] = answers.try_into().unwrap();
        assert_eq!(table_of(first).rows, [[Value::Integer(1)]], "round {round}");
        assert!(
            matches!(refused, SqlAnswer::Refused(Refusal::TooLarge { .. })),
            "round {round}: {refused:?}"
        );
        let again = pipe.ask(&SqlRequest::Read(st("SELECT 3", vec![])));
        assert!(again.is_err(), "round {round}: {again:?}");
    }
}

/// REV-SQLITE-W3B-R3 P2 #4 (T-T1.3.1): a local client prepares `SELECT 1`, then its pipeline of an
/// 8 MiB write is refused early and the owner ends the connection. Expect the client's next
/// `prepare` and its run of the first statement's id both refused: on a new connection `SELECT 2`
/// would take the same id, and that id would silently run it.
#[test]
fn a_local_client_that_prepared_opens_no_new_connection_once_its_own_ends() {
    let dir = tempfile::tempdir().unwrap();
    let limit = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(std::sync::Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(std::sync::Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let mut conn = amphora::daemon::LocalOwnerClient::connect(
        daemon.local_path().unwrap(),
        Duration::from_secs(30),
    )
    .unwrap();
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    let (one, _) = pipe.prepare("SELECT 1").unwrap();
    limit.store(
        held_total(&budget) + (1 << 20),
        std::sync::atomic::Ordering::SeqCst,
    );
    let _ = pipe.pipeline(&[SqlRequest::Write(vec![st(
        "SELECT ?1",
        vec![Value::Text("x".repeat(8 << 20))],
    )])]);
    limit.store(1 << 40, std::sync::atomic::Ordering::SeqCst);
    let two = pipe.prepare("SELECT 2");
    assert!(two.is_err(), "{two:?}");
    let aliased = pipe.exec_read(one, vec![]);
    assert!(aliased.is_err(), "{aliased:?}");
}

/// REV-SQLITE-W3B-R3 P2 #5 (T-T1.3.1): a control `exec` of two inserts of one key, the second
/// refused for the key's uniqueness when it runs. Expect the exec refused and the first insert's
/// row not there: the statements run as one transaction, as they do on the store.
#[test]
fn a_control_exec_whose_second_statement_fails_leaves_nothing_of_the_first() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let path = daemon.local_path().unwrap();
    let ask = |line: &str| {
        amphora::daemon::LocalOwnerClient::ask_control(path, line, Duration::from_secs(10))
    };
    ask("exec CREATE TABLE r5 (id INTEGER PRIMARY KEY)").unwrap();
    let refused = ask("exec INSERT INTO r5 (id) VALUES (1); INSERT INTO r5 (id) VALUES (1)");
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(ask("count SELECT count(*) FROM r5").unwrap(), "0");
    ask("exec INSERT INTO r5 (id) VALUES (1); INSERT INTO r5 (id) VALUES (2)").unwrap();
    assert_eq!(ask("count SELECT count(*) FROM r5").unwrap(), "2");
}

/// W2-5 (T-T1.3.1, AC-NS.2.1): pure read-only point queries while a concurrent writer holds an
/// unflushed parallel-epoch commit answer immediately at the durable snapshot with 0 flushes; a
/// read that observes the newer parallel-epoch commit waits until it is durable; and an external
/// `PRAGMA synchronous = OFF` write imposes an undurable read floor so even point lookups observe
/// it and wait until it is durable.
#[test]
fn pure_read_answers_immediately_with_zero_flushes_while_writer_commit_is_undurable() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut setup = tcp(&daemon);
    setup
        .write(vec![
            st(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
                vec![],
            ),
            st("INSERT INTO t (id, v) VALUES (1, 100)", vec![]),
        ])
        .unwrap();

    let mut tcp_reader = tcp(&daemon);
    let mut uds_reader = amphora::daemon::LocalOwnerClient::connect(
        daemon.local_path().unwrap(),
        Duration::from_secs(10),
    )
    .unwrap();
    let (tcp_sel, _) =
        amphora::serve::SqlPipe::prepare(&mut tcp_reader, "SELECT v FROM t WHERE id = ?1").unwrap();
    let (uds_sel, _) =
        amphora::serve::SqlPipe::prepare(&mut uds_reader, "SELECT v FROM t WHERE id = ?1").unwrap();
    assert_eq!(
        amphora::serve::SqlPipe::exec_read(&mut tcp_reader, tcp_sel, vec![Value::Integer(1)])
            .unwrap()
            .rows,
        [[Value::Integer(100)]]
    );
    assert_eq!(
        amphora::serve::SqlPipe::exec_read(&mut uds_reader, uds_sel, vec![Value::Integer(1)])
            .unwrap()
            .rows,
        [[Value::Integer(100)]]
    );

    let raw = daemon.sqlite().connect().unwrap();
    let storage = raw.versioned_storage().unwrap();
    let durable_before = storage.durable_published();
    let flushes_before = storage.durable_flusher_stats().flushes;

    raw.set_versioned_deferred_sync(true);
    raw.execute("UPDATE t SET v = 200 WHERE id = 1").unwrap();
    let deferred_ts = raw.last_versioned_commit_ts();
    assert!(
        deferred_ts > durable_before,
        "non-vacuity: deferred commit {deferred_ts} is past durable {durable_before}"
    );
    assert_eq!(
        storage.durable_published(),
        durable_before,
        "non-vacuity: deferred commit is unflushed"
    );

    let tcp_batch: Vec<SqlRequest> = (0..16)
        .map(|_| SqlRequest::ExecRead {
            id: tcp_sel,
            params: vec![Value::Integer(1)],
        })
        .collect();
    let uds_batch: Vec<SqlRequest> = (0..16)
        .map(|_| SqlRequest::ExecRead {
            id: uds_sel,
            params: vec![Value::Integer(1)],
        })
        .collect();
    let tcp_answers = amphora::serve::SqlPipe::pipeline(&mut tcp_reader, &tcp_batch).unwrap();
    let uds_answers = amphora::serve::SqlPipe::pipeline(&mut uds_reader, &uds_batch).unwrap();
    for answer in tcp_answers.into_iter().chain(uds_answers) {
        assert_eq!(
            table_of(answer).rows,
            [[Value::Integer(100)]],
            "pure read observes durable state without blocking on unacknowledged writer"
        );
    }
    assert_eq!(
        storage.durable_published(),
        durable_before,
        "pure reads must not force a flush of an unacknowledged concurrent commit"
    );
    assert_eq!(
        storage.durable_flusher_stats().flushes,
        flushes_before,
        "pure reads must trigger 0 flusher wakes while a concurrent commit is unflushed"
    );

    let mut vdbe_reader = tcp(&daemon);
    let saw_deferred = vdbe_reader
        .read(st("SELECT count(*) FROM t WHERE v = 200", vec![]))
        .unwrap();
    assert_eq!(saw_deferred.rows, [[Value::Integer(1)]]);
    assert!(
        storage.durable_published() >= deferred_ts,
        "a read that observed parallel-epoch commit {deferred_ts} must wait until it is durable (got {})",
        storage.durable_published()
    );

    let raw_off = daemon.sqlite().connect().unwrap();
    raw_off.set_sync_mode(amphora_engine::SyncMode::Off);
    raw_off
        .execute("UPDATE t SET v = 300 WHERE id = 1")
        .unwrap();
    let off_ts = raw_off.last_versioned_commit_ts();
    assert!(
        off_ts > storage.durable_published(),
        "non-vacuity: synchronous=OFF commit {off_ts} is unflushed"
    );
    let after_off =
        amphora::serve::SqlPipe::exec_read(&mut tcp_reader, tcp_sel, vec![Value::Integer(1)])
            .unwrap();
    assert_eq!(
        after_off.rows,
        [[Value::Integer(300)]],
        "point read must observe acknowledged synchronous=OFF write via engine floor"
    );
    assert!(
        storage.durable_published() >= off_ts,
        "point read observing synchronous=OFF commit {off_ts} must fence until durable (got {})",
        storage.durable_published()
    );
}

/// Replaces the unopened redo lane 0 files with directories so the next redo flush deterministically
/// fails with an OS I/O error (`EISDIR` / permission error) across macOS, Linux, and Windows.
fn poison_unopened_redo_lane_zero(data_dir: &Path) -> Vec<PathBuf> {
    let versioned = data_dir.join("state.db-versioned");
    let mut created = Vec::new();
    for turn in 0..2 {
        let p = versioned.join(format!("redo-0-{turn}"));
        if p.exists() {
            let _ = std::fs::remove_file(&p);
        }
        std::fs::create_dir(&p).unwrap();
        created.push(p);
    }
    created
}

/// W2-5 (T-T1.3.1): reading an unflushed parallel-epoch commit (and an external `synchronous=OFF`
/// write) when the redo flush fails must never leak uncommitted-to-disk data; the wire returns
/// `Refusal::UnknownOutcome`.
#[test]
fn reading_a_held_commit_refuses_unknown_outcome_on_flush_poison() {
    for off_mode in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        {
            let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
            let mut setup = tcp(&daemon);
            setup
                .write(vec![
                    st(
                        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
                        vec![],
                    ),
                    st("INSERT INTO t (id, v) VALUES (1, 100)", vec![]),
                ])
                .unwrap();
            let ckpt_conn = daemon.sqlite().connect().unwrap();
            ckpt_conn
                .versioned_storage()
                .unwrap()
                .checkpoint(amphora_engine::CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                })
                .unwrap();
            drop(ckpt_conn);
            daemon.shutdown().unwrap();
        }
        let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
        let mut reader = tcp(&daemon);
        let (sel, _) =
            amphora::serve::SqlPipe::prepare(&mut reader, "SELECT v FROM t WHERE id = ?1").unwrap();
        assert_eq!(
            amphora::serve::SqlPipe::exec_read(&mut reader, sel, vec![Value::Integer(1)])
                .unwrap()
                .rows,
            [[Value::Integer(100)]]
        );

        let poison_dirs = poison_unopened_redo_lane_zero(dir.path());
        let raw = daemon.sqlite().connect().unwrap();
        if off_mode {
            raw.set_sync_mode(amphora_engine::SyncMode::Off);
        } else {
            raw.set_versioned_deferred_sync(true);
        }
        raw.execute("UPDATE t SET v = 999 WHERE id = 1").unwrap();

        let outcome = if off_mode {
            amphora::serve::SqlPipe::exec_read(&mut reader, sel, vec![Value::Integer(1)])
        } else {
            reader.read(st("SELECT count(*) FROM t WHERE v = 999", vec![]))
        };
        let err = refused(outcome);
        assert!(
            matches!(err, Refusal::UnknownOutcome),
            "off_mode={off_mode}: flush poison must return UnknownOutcome, got {err:?}"
        );

        drop(reader);
        drop(raw);
        let _ = daemon.shutdown();
        for p in poison_dirs {
            let _ = std::fs::remove_dir(p);
        }
    }
}

/// W2-5 (T-T1.3.1): burst-snapshot linearizability: a pinned read burst only covers frames
/// already buffered from one socket read, so an external acknowledged write between two socket
/// reads is always observed on the second read over both TCP and UDS.
#[test]
fn burst_snapshot_linearizability_observes_external_write_between_socket_reads() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut writer = tcp(&daemon);
    writer
        .write(vec![
            st(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
                vec![],
            ),
            st("INSERT INTO t (id, v) VALUES (1, 10), (2, 20)", vec![]),
        ])
        .unwrap();

    for use_uds in [false, true] {
        let mut reader_tcp;
        let mut reader_uds;
        let pipe: &mut dyn amphora::serve::SqlPipe = if use_uds {
            reader_uds = amphora::daemon::LocalOwnerClient::connect(
                daemon.local_path().unwrap(),
                Duration::from_secs(10),
            )
            .unwrap();
            &mut reader_uds
        } else {
            reader_tcp = tcp(&daemon);
            &mut reader_tcp
        };
        let (sel, _) = pipe.prepare("SELECT v FROM t WHERE id = ?1").unwrap();
        let mut expected = if use_uds { 110 } else { 10 };
        if use_uds {
            writer
                .write(vec![st(
                    "UPDATE t SET v = ?1 WHERE id = 1",
                    vec![Value::Integer(expected)],
                )])
                .unwrap();
        }
        for round in 1..=10i64 {
            let batch: Vec<SqlRequest> = (0..16)
                .map(|i| SqlRequest::ExecRead {
                    id: sel,
                    params: vec![Value::Integer(if i % 2 == 0 { 1 } else { 2 })],
                })
                .collect();
            let first = pipe.pipeline(&batch).unwrap();
            for (i, ans) in first.into_iter().enumerate() {
                let want = if i % 2 == 0 { expected } else { 20 };
                assert_eq!(table_of(ans).rows, [[Value::Integer(want)]]);
            }
            let next_val = expected + round;
            writer
                .write(vec![st(
                    "UPDATE t SET v = ?1 WHERE id = 1",
                    vec![Value::Integer(next_val)],
                )])
                .unwrap();
            expected = next_val;
            let second = pipe.pipeline(&batch).unwrap();
            for (i, ans) in second.into_iter().enumerate() {
                let want = if i % 2 == 0 { expected } else { 20 };
                assert_eq!(
                    table_of(ans).rows,
                    [[Value::Integer(want)]],
                    "uds={use_uds} round={round} idx={i}: must see external acknowledged write"
                );
            }
        }
    }
}

/// W2-5 (T-T1.3.1): multi-shard UDS distributes local connections across all `hyper-rt` shards
/// (matching TCP) and completes `P=256` pipelined reads and writes (including TEXT and BLOB
/// bindings) with 0 mismatches.
#[test]
fn multi_shard_uds_distributes_connections_and_completes_p256_pipelines() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    assert_eq!(daemon.shard_count(), 4);
    let mut setup = tcp(&daemon);
    setup
        .write(vec![st(
            "CREATE TABLE kv (id INTEGER PRIMARY KEY, txt TEXT NOT NULL, raw BLOB NOT NULL)",
            vec![],
        )])
        .unwrap();
    drop(setup);

    const CONNS: usize = 16;
    const DEPTH: i64 = 256;
    let local_path = daemon.local_path().unwrap().to_path_buf();
    let connected = std::sync::Barrier::new(CONNS + 1);
    let checked = std::sync::Barrier::new(CONNS + 1);
    let mut per_shard = Vec::new();
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(CONNS);
        for cid in 0..CONNS {
            let cid_i64 = i64::try_from(cid).unwrap();
            let path = &local_path;
            let connected = &connected;
            let checked = &checked;
            handles.push(scope.spawn(move || {
                let mut conn =
                    amphora::daemon::LocalOwnerClient::connect(path, Duration::from_secs(30))
                        .unwrap();
                connected.wait();
                checked.wait();
                let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
                let (ins, _) = pipe
                    .prepare("INSERT INTO kv (id, txt, raw) VALUES (?1, ?2, ?3)")
                    .unwrap();
                let (sel, _) = pipe
                    .prepare("SELECT txt, raw FROM kv WHERE id = ?1")
                    .unwrap();
                let writes: Vec<SqlRequest> = (0..DEPTH)
                    .map(|k| {
                        let id = cid_i64 * DEPTH + k + 1;
                        let txt = format!("c{cid}-k{k}-λ");
                        let raw = vec![
                            u8::try_from(cid).unwrap(),
                            u8::try_from(k & 0xff).unwrap(),
                            0,
                            255,
                        ];
                        SqlRequest::ExecWrite {
                            id: ins,
                            params: vec![Value::Integer(id), Value::Text(txt), Value::Blob(raw)],
                        }
                    })
                    .collect();
                let w_ans = pipe.pipeline(&writes).unwrap();
                assert_eq!(w_ans.len(), usize::try_from(DEPTH).unwrap());
                for ans in w_ans {
                    assert_eq!(table_of(ans).affected, 1);
                }
                let reads: Vec<SqlRequest> = (0..DEPTH)
                    .map(|k| {
                        let id = cid_i64 * DEPTH + k + 1;
                        SqlRequest::ExecRead {
                            id: sel,
                            params: vec![Value::Integer(id)],
                        }
                    })
                    .collect();
                let r_ans = pipe.pipeline(&reads).unwrap();
                assert_eq!(r_ans.len(), usize::try_from(DEPTH).unwrap());
                for (k, ans) in (0..DEPTH).zip(r_ans) {
                    let want_txt = format!("c{cid}-k{k}-λ");
                    let want_raw = vec![
                        u8::try_from(cid).unwrap(),
                        u8::try_from(k & 0xff).unwrap(),
                        0,
                        255,
                    ];
                    assert_eq!(
                        table_of(ans).rows,
                        [[Value::Text(want_txt), Value::Blob(want_raw)]],
                        "cid={cid} k={k}"
                    );
                }
            }));
        }
        connected.wait();
        per_shard = daemon
            .ingress()
            .iter()
            .map(|core| core.active_sessions())
            .collect();
        checked.wait();
        for h in handles {
            h.join().unwrap();
        }
    });
    let active_shards = per_shard.iter().filter(|&&n| n > 0).count();
    let per_shard_share = u32::try_from(CONNS / 4).unwrap();
    // Under parallel test execution in one process, `hyper_rt::registry` allocates non-contiguous
    // global `ShardId`s and `daemon.rs` indexes `ingress()` by `shard_id % cores.len()`, so two
    // distinct shards can alias one ingress bucket (e.g. `[4, 4, 0, 8]`). Exact `[4, 4, 4, 4]`
    // per-`ShardId` equality is also proven directly in
    // `sqlite_wire::server::tests::local_listener_distributes_connections_evenly_across_all_shards`.
    assert!(
        active_shards >= 2,
        "UDS connections must not pin to one shard (baseline was 1 shard), got {per_shard:?}"
    );
    assert!(
        per_shard.iter().all(|&n| n % per_shard_share == 0),
        "each shard must receive an even {per_shard_share}-connection share, got {per_shard:?}"
    );
    assert_eq!(per_shard.iter().sum::<u32>(), u32::try_from(CONNS).unwrap());
}

/// W2-5 (T-T1.3.1): `SIGKILL` crash test over TCP and UDS with `P=64` and `P=256` pipelines
/// (including TEXT and BLOB values) verifies 0 live and 0 post-`SIGKILL` mismatches.
#[test]
fn pipelined_tcp_and_uds_p64_and_p256_survive_sigkill_with_zero_mismatches() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let server = versioned_server(&data);
    let mut setup = server.connect(Transport::Tcp).unwrap();
    setup
        .write(vec![st(
            "CREATE TABLE payload (id INTEGER PRIMARY KEY, s TEXT NOT NULL, b BLOB NOT NULL)",
            vec![],
        )])
        .unwrap();
    drop(setup);

    let configs = [
        (0i64, Transport::Tcp, 64i64),
        (1, Transport::Uds, 64),
        (2, Transport::Tcp, 256),
        (3, Transport::Uds, 256),
    ];
    let acknowledged: BTreeMap<i64, (String, Vec<u8>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = configs
            .into_iter()
            .map(|(cid, transport, depth)| {
                let server = &server;
                scope.spawn(move || {
                    let mut conn = server.connect(transport).unwrap();
                    let (ins, _) = conn
                        .pipe()
                        .prepare("INSERT INTO payload (id, s, b) VALUES (?1, ?2, ?3)")
                        .unwrap();
                    let (sel, _) = conn
                        .pipe()
                        .prepare("SELECT s, b FROM payload WHERE id = ?1")
                        .unwrap();
                    let mut mine = BTreeMap::new();
                    let base = cid * 10_000;
                    let writes: Vec<SqlRequest> = (1..=depth)
                        .map(|k| {
                            let id = base + k;
                            let s = format!("t{cid}-{k}-é");
                            let b = vec![0u8, u8::try_from(k & 0xff).unwrap(), 0xff];
                            SqlRequest::ExecWrite {
                                id: ins,
                                params: vec![Value::Integer(id), Value::Text(s), Value::Blob(b)],
                            }
                        })
                        .collect();
                    let answers = conn.pipe().pipeline(&writes).unwrap();
                    assert_eq!(answers.len(), usize::try_from(depth).unwrap());
                    for (k, ans) in (1..=depth).zip(answers) {
                        assert_eq!(table_of(ans).affected, 1);
                        let id = base + k;
                        mine.insert(
                            id,
                            (
                                format!("t{cid}-{k}-é"),
                                vec![0u8, u8::try_from(k & 0xff).unwrap(), 0xff],
                            ),
                        );
                    }
                    let reads: Vec<SqlRequest> = (1..=depth)
                        .map(|k| SqlRequest::ExecRead {
                            id: sel,
                            params: vec![Value::Integer(base + k)],
                        })
                        .collect();
                    let r_ans = conn.pipe().pipeline(&reads).unwrap();
                    for (k, ans) in (1..=depth).zip(r_ans) {
                        let id = base + k;
                        let (s, b) = &mine[&id];
                        assert_eq!(
                            table_of(ans).rows,
                            [[Value::Text(s.clone()), Value::Blob(b.clone())]],
                            "live read mismatch for id={id}"
                        );
                    }
                    mine
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    assert_eq!(acknowledged.len(), 64 + 64 + 256 + 256);

    let check = |client: &mut Client, phase: &str| {
        let all = client
            .read(st("SELECT id, s, b FROM payload ORDER BY id", vec![]))
            .unwrap();
        let found: BTreeMap<i64, (String, Vec<u8>)> = all
            .rows
            .into_iter()
            .map(|row| match row.as_slice() {
                [Value::Integer(id), Value::Text(s), Value::Blob(b)] => {
                    (*id, (s.clone(), b.clone()))
                }
                other => panic!("{phase}: unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(found, acknowledged, "{phase}: 0 mismatches");
    };
    let mut live_client = server.connect(Transport::Tcp).unwrap();
    check(&mut live_client, "live");
    drop(live_client);

    let server = server.kill_and_restart().unwrap();
    let mut post_client = server.connect(Transport::Uds).unwrap();
    check(&mut post_client, "post-SIGKILL");
}

/// Budget readings that count every `Readings::read()` call from foreground and request-serving
/// threads while serving a mutable limit. Excludes `amphora-vckpt`
/// (`crates/engine/storage/versioned/durable.rs`), the asynchronous background GC/checkpoint
/// thread that takes `Use::Caches` during undo-slab compaction independently of the wire loop.
struct CountingLimit {
    limit: std::sync::Arc<std::sync::atomic::AtomicU64>,
    reads: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl amphora::memory::Readings for CountingLimit {
    fn read(&self) -> amphora::memory::Reading {
        if std::thread::current().name() != Some("amphora-vckpt") {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        amphora::memory::Reading {
            limit: Some(self.limit.load(std::sync::atomic::Ordering::SeqCst)),
            resident: None,
        }
    }
}

/// W2C (`AC-MB.1.1`, `AC-MB.1.2`, `T-T1.3.1`): a warm 64-frame pipelined `ExecRead` burst over
/// both TCP and UDS calls `Readings::read()` at most once (burst high-water `Use::Queues` charge
/// reuse), drops `Use::Queues` back to 0 immediately after the burst ends, and still refuses a
/// later oversized frame in a burst cleanly with `Refusal::TooLarge` while answering every frame
/// before and after it.
#[test]
fn pipelined_exec_read_burst_reads_budget_once_and_refuses_oversized_tail() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let reads = Arc::new(AtomicU64::new(0));
    let budget = amphora::memory::Budget::new(Box::new(CountingLimit {
        limit: Arc::clone(&limit),
        reads: Arc::clone(&reads),
    }));
    assert_eq!(budget.held(amphora::memory::Use::Sessions), 0);
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();

    let mut setup = tcp(&daemon);
    setup
        .write(vec![st(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
            vec![],
        )])
        .unwrap();
    let seed: Vec<Statement> = (1..=64)
        .map(|id| {
            st(
                "INSERT INTO t (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Integer(id * 7)],
            )
        })
        .collect();
    setup.write(seed).unwrap();
    drop(setup);

    for use_uds in [false, true] {
        let mut tcp_conn;
        let mut uds_conn;
        let pipe: &mut dyn amphora::serve::SqlPipe = if use_uds {
            uds_conn = amphora::daemon::LocalOwnerClient::connect(
                daemon.local_path().unwrap(),
                Duration::from_secs(10),
            )
            .unwrap();
            &mut uds_conn
        } else {
            tcp_conn = tcp(&daemon);
            &mut tcp_conn
        };
        let (sel, _) = pipe.prepare("SELECT v FROM t WHERE id = ?1").unwrap();
        let batch: Vec<SqlRequest> = (1..=64)
            .map(|id| SqlRequest::ExecRead {
                id: sel,
                params: vec![Value::Integer(id)],
            })
            .collect();

        // Warm FrameReader (2 bursts) and FrameWriter (2 full-burst rounds) Peaks plus statement
        // fast-path caches so steady-state pipelining does zero buffer growth.
        for _ in 0..4 {
            let warmup = pipe.pipeline(&batch).unwrap();
            assert_eq!(warmup.len(), 64);
        }

        assert_eq!(
            budget.held(amphora::memory::Use::Queues),
            0,
            "uds={use_uds}: idle connection must hold 0 Use::Queues bytes before burst"
        );
        reads.store(0, Ordering::SeqCst);
        let answers = pipe.pipeline(&batch).unwrap();
        let read_calls = reads.load(Ordering::SeqCst);
        assert_eq!(answers.len(), 64, "uds={use_uds}");
        for (i, ans) in answers.into_iter().enumerate() {
            let id = i64::try_from(i).unwrap() + 1;
            assert_eq!(
                table_of(ans).rows,
                [[Value::Integer(id * 7)]],
                "uds={use_uds} key={id}"
            );
        }
        assert!(
            read_calls <= 1,
            "uds={use_uds}: 64-frame warm ExecRead burst must call Readings::read() at most once, got {read_calls}"
        );
        assert_eq!(
            budget.held(amphora::memory::Use::Queues),
            0,
            "uds={use_uds}: Use::Queues must drop to 0 immediately after burst"
        );

        // Oversized later frame in the same burst (1000 NULLs = ~1 KiB on wire, >= 32 KiB decoded)
        // under a 16 KiB headroom limit must be refused TooLarge while surrounding frames succeed.
        let mut tight_batch: Vec<SqlRequest> = (1..=63)
            .map(|id| SqlRequest::ExecRead {
                id: sel,
                params: vec![Value::Integer(id)],
            })
            .collect();
        tight_batch.push(SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Null; 1000],
        });
        tight_batch.push(SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Integer(64)],
        });
        limit.store(held_total(&budget) + (16 << 10), Ordering::SeqCst);
        let tight_answers = pipe.pipeline(&tight_batch).unwrap();
        limit.store(1 << 40, Ordering::SeqCst);
        assert_eq!(tight_answers.len(), 65, "uds={use_uds}");
        let mut tight_iter = tight_answers.into_iter();
        for i in 0..63 {
            let id = i64::from(i) + 1;
            let ans = tight_iter.next().unwrap();
            assert_eq!(
                table_of(ans).rows,
                [[Value::Integer(id * 7)]],
                "uds={use_uds} prefix key={id}"
            );
        }
        let oversized_ans = tight_iter.next().unwrap();
        assert!(
            matches!(oversized_ans, SqlAnswer::Refused(Refusal::TooLarge { .. })),
            "uds={use_uds}: oversized frame 64 must be refused TooLarge, got {oversized_ans:?}"
        );
        let trailing_ans = tight_iter.next().unwrap();
        assert_eq!(
            table_of(trailing_ans).rows,
            [[Value::Integer(64 * 7)]],
            "uds={use_uds}: trailing frame 65 after refusal must still succeed"
        );
        assert_eq!(
            budget.held(amphora::memory::Use::Queues),
            0,
            "uds={use_uds}: Use::Queues must be 0 after tight burst with refusal"
        );
    }
}

/// W2C (`AC-MB.1.1`, `AC-MB.1.2`, `T-T1.3.1`): a warm 64-frame pipelined `ExecWrite` burst calls
/// `Readings::read()` at most once for request charging, drops `Use::Queues` back to 0 immediately
/// after the drain, refuses a later oversized frame cleanly with `Refusal::TooLarge`, and preserves
/// exact durability fencing across daemon restart.
#[test]
fn pipelined_exec_write_burst_reads_budget_once_and_preserves_durability() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let reads = Arc::new(AtomicU64::new(0));
    let budget = amphora::memory::Budget::new(Box::new(CountingLimit {
        limit: Arc::clone(&limit),
        reads: Arc::clone(&reads),
    }));
    assert_eq!(budget.held(amphora::memory::Use::Sessions), 0);
    {
        let daemon = Daemon::start_versioned(ServerSpec {
            budget: Some(Arc::clone(&budget)),
            ..spec(dir.path())
        })
        .unwrap();

        let mut conn = tcp(&daemon);
        let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
        let _ = pipe
            .ask(&SqlRequest::Write(vec![st(
                "CREATE TABLE w (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
                vec![],
            )]))
            .unwrap();
        let seed: Vec<Statement> = (1..=64)
            .map(|id| {
                st(
                    "INSERT INTO w (id, v) VALUES (?1, ?2)",
                    vec![Value::Integer(id), Value::Integer(0)],
                )
            })
            .collect();
        let _ = pipe.ask(&SqlRequest::Write(seed)).unwrap();

        let (upd, _) = pipe.prepare("UPDATE w SET v = ?2 WHERE id = ?1").unwrap();

        let raw = daemon.sqlite().connect().unwrap();
        let storage = raw.versioned_storage().unwrap();

        // Warm FrameReader (2 bursts), FrameWriter (2 full-burst rounds), and versioned storage
        // shard credits using the exact same varint width as the measured batch so steady-state
        // pipelining does zero buffer growth. Pin a read snapshot before the final warmup round so
        // async `amphora-vckpt` cannot evict the 64 warm `VTree` heads and drain
        // `HierarchicalBudget::pooled_idle` between warmup and measurement.
        for round in 1..=4i64 {
            if round == 4 {
                raw.execute("BEGIN").unwrap();
                let _ = raw
                    .prepare("SELECT count(*) FROM w")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
            }
            let warmup: Vec<SqlRequest> = (1..=64)
                .map(|id| SqlRequest::ExecWrite {
                    id: upd,
                    params: vec![Value::Integer(id), Value::Integer(id * 100 + round)],
                })
                .collect();
            let ans = pipe.pipeline(&warmup).unwrap();
            assert_eq!(ans.len(), 64);
            for a in ans {
                assert_eq!(table_of(a).affected, 1);
            }
        }

        let durable_before = storage.durable_published();

        assert_eq!(
            budget.held(amphora::memory::Use::Queues),
            0,
            "idle connection must hold 0 Use::Queues bytes before write burst"
        );
        let batch: Vec<SqlRequest> = (1..=64)
            .map(|id| SqlRequest::ExecWrite {
                id: upd,
                params: vec![Value::Integer(id), Value::Integer(id * 100 + 7)],
            })
            .collect();
        reads.store(0, Ordering::SeqCst);
        let answers = pipe.pipeline(&batch).unwrap();
        let read_calls = reads.load(Ordering::SeqCst);
        raw.execute("ROLLBACK").unwrap();
        assert_eq!(answers.len(), 64);
        for a in answers {
            assert_eq!(table_of(a).affected, 1);
        }
        assert!(
            read_calls <= 1,
            "64-frame warm ExecWrite burst must call Readings::read() at most once, got {read_calls}"
        );
        assert_eq!(
            budget.held(amphora::memory::Use::Queues),
            0,
            "Use::Queues must drop to 0 immediately after write drain"
        );
        assert!(
            storage.durable_published() > durable_before,
            "acknowledged pipelined writes must advance durable_published (before={durable_before}, after={})",
            storage.durable_published()
        );

        // Oversized later ExecWrite frame in a tight burst must be refused TooLarge while
        // surrounding writes commit cleanly and Use::Queues returns to 0.
        let tight_writes = vec![
            SqlRequest::ExecWrite {
                id: upd,
                params: vec![Value::Integer(1), Value::Integer(9001)],
            },
            SqlRequest::ExecWrite {
                id: upd,
                params: vec![Value::Null; 1000],
            },
            SqlRequest::ExecWrite {
                id: upd,
                params: vec![Value::Integer(2), Value::Integer(9002)],
            },
        ];
        limit.store(held_total(&budget) + (16 << 10), Ordering::SeqCst);
        let tight_ans = pipe.pipeline(&tight_writes).unwrap();
        limit.store(1 << 40, Ordering::SeqCst);
        let [w0, w1, w2]: [SqlAnswer; 3] = tight_ans.try_into().unwrap();
        assert_eq!(table_of(w0).affected, 1);
        assert!(
            matches!(w1, SqlAnswer::Refused(Refusal::TooLarge { .. })),
            "oversized ExecWrite must be refused TooLarge, got {w1:?}"
        );
        assert_eq!(table_of(w2).affected, 1);
        assert_eq!(budget.held(amphora::memory::Use::Queues), 0);

        drop(storage);
        drop(raw);
        drop(conn);
        daemon.shutdown().unwrap();
    }

    // Reopen on the same data directory and confirm every acknowledged write survived durability.
    let reopened = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut check = tcp(&reopened);
    let rows = check
        .read(st("SELECT id, v FROM w ORDER BY id", vec![]))
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 64);
    for (idx, row) in rows.into_iter().enumerate() {
        let id = i64::try_from(idx).unwrap() + 1;
        let expected = match id {
            1 => 9001,
            2 => 9002,
            other => other * 100 + 7,
        };
        assert_eq!(
            row,
            vec![Value::Integer(id), Value::Integer(expected)],
            "durable row id={id}"
        );
    }
}

/// W2C (`AC-MB.1.2`, `CLAUDE.md §2`, `T-T1.3.1`): `Session` prepared-statement and SQL caches
/// charge `Statement::memory_footprint_bytes()` (+ SQL key capacity / column metadata), refuse
/// cleanly with `Refusal::TooLarge` when a tight budget sits between the old static estimate and
/// the real statement footprint, and refund `Use::Sessions` to exact 0 when closed and dropped.
#[test]
fn prepared_cache_charges_memory_footprint_refuses_tight_budget_and_refunds_zero() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let reads = Arc::new(AtomicU64::new(0));
    let budget = amphora::memory::Budget::new(Box::new(CountingLimit {
        limit: Arc::clone(&limit),
        reads: Arc::clone(&reads),
    }));
    assert_eq!(budget.held(amphora::memory::Use::Sessions), 0);
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();

    let mut setup = tcp(&daemon);
    setup
        .write(vec![
            st(
                "CREATE TABLE p (id INTEGER PRIMARY KEY, a TEXT, b INTEGER, c BLOB)",
                vec![],
            ),
            st("INSERT INTO p VALUES (1, 'alpha', 10, x'0102')", vec![]),
        ])
        .unwrap();
    drop(setup);

    // Wait for setup connection's FrameReader/FrameWriter/Session to drop so Use::Sessions is 0.
    let wait_sessions_zero = |budget: &Arc<amphora::memory::Budget>, label: &str| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while budget.held(amphora::memory::Use::Sessions) != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "{label}: Use::Sessions never returned to 0 (still {})",
                budget.held(amphora::memory::Use::Sessions)
            );
            std::thread::yield_now();
        }
    };
    wait_sessions_zero(&budget, "after setup drop");

    let sql1 = "SELECT id, a, b, c FROM p WHERE id = ?1";
    let sql2 = "SELECT id, a, b, c FROM p WHERE id = ?1 AND b >= 0";
    let raw = daemon.sqlite().connect().unwrap();
    let oracle1 = raw.prepare(sql1).unwrap().memory_footprint_bytes();
    let oracle2 = raw.prepare(sql2).unwrap().memory_footprint_bytes();
    drop(raw);
    assert!(
        oracle1 > sql1.len() + 2048,
        "non-vacuity: compiled Statement::memory_footprint_bytes ({oracle1}) must exceed old static estimate"
    );
    assert!(
        oracle2 > sql2.len() + 2048,
        "non-vacuity: second Statement::memory_footprint_bytes ({oracle2}) must exceed old static estimate"
    );

    let mut conn = tcp(&daemon);
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    let sessions_before = budget.held(amphora::memory::Use::Sessions);
    let (id1, cols1) = pipe.prepare(sql1).unwrap();
    assert_eq!(cols1, ["id", "a", "b", "c"]);
    let sessions_after = budget.held(amphora::memory::Use::Sessions);
    let delta = sessions_after.saturating_sub(sessions_before);
    assert!(
        delta >= u64::try_from(oracle1).unwrap(),
        "prepared statement charge delta ({delta}) must cover Statement::memory_footprint_bytes() ({oracle1})"
    );

    // Tight budget: strictly more headroom than the old static estimate (~600 B) yet strictly less
    // than `oracle2` so Prepare MUST refuse TooLarge with exact footprint charging.
    let tight_headroom = u64::try_from(oracle2 / 2).unwrap();
    assert!(
        tight_headroom > 1024,
        "non-vacuity: tight headroom {tight_headroom} > 1 KiB"
    );
    limit.store(held_total(&budget) + tight_headroom, Ordering::SeqCst);
    let refused_prepare = pipe.ask(&SqlRequest::Prepare {
        sql: sql2.to_owned(),
    });
    limit.store(1 << 40, Ordering::SeqCst);
    let refused_ans = refused_prepare.unwrap();
    assert!(
        matches!(refused_ans, SqlAnswer::Refused(Refusal::TooLarge { .. })),
        "Prepare exceeding tight budget must refuse TooLarge, got {refused_ans:?}"
    );
    // Refused prepare must leave zero leaked charge and keep existing statement working.
    assert_eq!(
        pipe.exec_read(id1, vec![Value::Integer(1)]).unwrap().rows,
        [[
            Value::Integer(1),
            Value::Text("alpha".into()),
            Value::Integer(10),
            Value::Blob(vec![1, 2]),
        ]]
    );

    // Close prepared statement and drop connection -> Use::Sessions must refund to exact 0.
    pipe.close_prepared(id1).unwrap();
    drop(conn);
    wait_sessions_zero(&budget, "after close and disconnect");
}

/// REV-CP25-FIX-2-R2-CLAUDE P2: `open_sqlite` creates `state.db-versioned/` durably BEFORE
/// `SqliteVersionedDb::open` can create `state.db`, so `state.db` never exists without
/// `state.db-versioned/`, and an interrupted-first-start folder always resumes on `Versioned`.
#[test]
fn versioned_dir_created_before_state_db_and_interrupted_first_start_resumes_versioned() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Deterministic ordering check: block `state.db-versioned` with a regular file. Because
    //    `open_sqlite` creates `state.db-versioned/` BEFORE opening `state.db`, startup must fail
    //    without ever creating `state.db` on disk.
    let blocked = dir.path().join("blocked");
    std::fs::create_dir_all(&blocked).unwrap();
    std::fs::write(blocked.join("state.db-versioned"), b"not-a-dir").unwrap();
    let open_err = Daemon::start_versioned(spec(&blocked));
    assert!(
        open_err.is_err(),
        "non-directory state.db-versioned must refuse startup"
    );
    assert!(
        !blocked.join("state.db").exists(),
        "state.db must NEVER be created before state.db-versioned/ exists"
    );

    // 2. Interrupted-first-start resume for both post-marker crash layouts:
    //    (a) empty `state.db-versioned/`, no `state.db` yet
    //    (b) empty `state.db-versioned/` plus 0-byte `state.db`
    for (name, create_empty_state_db, row_id) in [
        ("crash-before-state-db", false, 41i64),
        ("crash-after-empty-state-db", true, 42i64),
    ] {
        let data = dir.path().join(name);
        std::fs::create_dir_all(data.join("state.db-versioned")).unwrap();
        if create_empty_state_db {
            std::fs::write(data.join("state.db"), b"").unwrap();
        }
        let server = Server::start(&amphora_bin(), &data).unwrap();
        let mut client = server.connect(Transport::Tcp).unwrap();
        client
            .write(vec![
                st("CREATE TABLE resume_check (id INTEGER PRIMARY KEY)", vec![]),
                st(
                    "INSERT INTO resume_check VALUES (?1)",
                    vec![Value::Integer(row_id)],
                ),
            ])
            .unwrap();
        let rows = client
            .read(st("SELECT id FROM resume_check", vec![]))
            .unwrap()
            .rows;
        assert_eq!(rows, vec![vec![Value::Integer(row_id)]], "{name}");
        assert!(
            data.join("state.db-versioned").join("data").is_file(),
            "{name}: resumed server must run on Versioned storage"
        );
        assert!(
            !data.join("state.db.client").exists(),
            "{name}: resumed server must not create legacy Store artifacts"
        );
    }
}

/// REV-CP25-FIX-2-R2-CODEX P1: `Database::open` refuses a `Versioned`-owned `state.db` with a
/// typed `Refusal::Invalid` instead of silently opening a second Store schema or mutating files.
#[test]
fn database_open_refuses_versioned_owned_state_db_without_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("versioned-node");
    {
        let daemon = Daemon::start_versioned(tcp_only_spec(&data)).unwrap();
        let mut client = tcp(&daemon);
        client
            .write(vec![
                st("CREATE TABLE owned (id INTEGER PRIMARY KEY)", vec![]),
                st("INSERT INTO owned VALUES (17)", vec![]),
            ])
            .unwrap();
        drop(client);
        daemon.shutdown().unwrap();
    }

    let snapshot = |folder: &Path| -> BTreeMap<String, Option<Vec<u8>>> {
        let mut entries = BTreeMap::new();
        for entry in std::fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let content = if entry.file_type().unwrap().is_dir() {
                None
            } else {
                Some(std::fs::read(&path).unwrap())
            };
            entries.insert(entry.file_name().to_string_lossy().into_owned(), content);
        }
        entries
    };
    let before_root = snapshot(&data);
    let before_ver = snapshot(&data.join("state.db-versioned"));
    assert!(!before_root.contains_key("state.db.client"));

    let state_db = data.join("state.db");
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let err = amphora::database::Database::open(&state_db, until)
        .err()
        .expect("Database::open must refuse a Versioned-owned state.db");
    match &err {
        Refusal::Invalid { what, why } => {
            assert!(
                why.to_lowercase().contains("versioned"),
                "refusal reason must mention versioned storage: what={what:?} why={why:?}"
            );
        }
        other => panic!("expected Refusal::Invalid for Versioned-owned state.db, got {other:?}"),
    }

    assert_eq!(
        snapshot(&data),
        before_root,
        "refused Database::open must not mutate any file or create Store sidecars in data folder"
    );
    assert_eq!(
        snapshot(&data.join("state.db-versioned")),
        before_ver,
        "refused Database::open must not mutate state.db-versioned/"
    );

    // Also verify a Versioned-marked folder with no `state.db-wal` yet is refused without creating
    // `state.db-wal` or `state.db.client`.
    let no_wal = dir.path().join("versioned-no-wal");
    std::fs::create_dir_all(no_wal.join("state.db-versioned")).unwrap();
    let no_wal_db = no_wal.join("state.db");
    std::fs::write(&no_wal_db, b"").unwrap();
    let no_wal_err = amphora::database::Database::open(&no_wal_db, until)
        .err()
        .expect("Database::open must refuse when state.db-versioned/ exists");
    assert!(
        matches!(no_wal_err, Refusal::Invalid { .. }),
        "expected Refusal::Invalid, got {no_wal_err:?}"
    );
    assert!(
        !no_wal.join("state.db-wal").exists(),
        "refused Database::open must not create state.db-wal"
    );
    assert!(
        !no_wal.join("state.db.client").exists(),
        "refused Database::open must not create state.db.client"
    );

    // Reopen on Versioned and verify committed row is untouched.
    let reopened = Daemon::start_versioned(tcp_only_spec(&data)).unwrap();
    let mut client = tcp(&reopened);
    let rows = client
        .read(st("SELECT id FROM owned", vec![]))
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Value::Integer(17)]]);
    drop(client);
    reopened.shutdown().unwrap();
}

fn folder_snapshot(folder: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let ft = entry.file_type().unwrap();
        let content = if ft.is_dir() {
            None
        } else if ft.is_symlink() {
            Some(
                std::fs::read_link(&path)
                    .unwrap()
                    .as_os_str()
                    .as_encoded_bytes()
                    .to_vec(),
            )
        } else {
            Some(std::fs::read(&path).unwrap())
        };
        entries.insert(entry.file_name().to_string_lossy().into_owned(), content);
    }
    entries
}

/// REV-CP25-FIX-2-R3-CLAUDE P2: every `Database::open_replicated*` entry point shares the single
/// `<path>-versioned/` guard in `Database::owner`, returning `Refusal::Invalid` on a daemon-created
/// versioned folder while leaving the folder byte-unchanged with no `raft.log`, `raft.log.client`,
/// or `state.db.client`.
#[test]
fn database_open_replicated_refuses_versioned_owned_state_db_without_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("versioned-replicated-guard");
    {
        let daemon = Daemon::start_versioned(tcp_only_spec(&data)).unwrap();
        let mut client = tcp(&daemon);
        client
            .write(vec![
                st("CREATE TABLE owned (id INTEGER PRIMARY KEY)", vec![]),
                st("INSERT INTO owned VALUES (17)", vec![]),
            ])
            .unwrap();
        drop(client);
        daemon.shutdown().unwrap();
    }

    let before_root = folder_snapshot(&data);
    let before_ver = folder_snapshot(&data.join("state.db-versioned"));
    assert!(!before_root.contains_key("raft.log"));
    assert!(!before_root.contains_key("raft.log.client"));
    assert!(!before_root.contains_key("state.db.client"));

    let state_db = data.join("state.db");
    let raft_log = data.join("raft.log");
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let config = amphora_api::replication::ReplicaConfig {
        node_id: 1,
        voters: vec![1],
        learners: vec![],
        bootstrap: None,
    };

    let check_refused = |name: &str, result: Result<amphora::database::Database, Refusal>| {
        let err = result
            .err()
            .unwrap_or_else(|| panic!("{name} must refuse a Versioned-owned state.db"));
        match &err {
            Refusal::Invalid { what, why } => {
                assert_eq!(what, "database storage", "{name}: unexpected what={what:?}");
                assert!(
                    why.to_lowercase().contains("versioned"),
                    "{name}: refusal reason must mention versioned storage: why={why:?}"
                );
            }
            other => panic!("{name}: expected Refusal::Invalid, got {other:?}"),
        }
    };

    check_refused(
        "open_replicated",
        amphora::database::Database::open_replicated(&state_db, &raft_log, config.clone(), until),
    );
    check_refused(
        "open_replicated_guarded",
        amphora::database::Database::open_replicated_guarded(
            &state_db,
            &raft_log,
            config.clone(),
            amphora::database::Guards::new([7u8; 32], std::sync::Arc::new(())),
            until,
        ),
    );
    check_refused(
        "open_replicated_with",
        amphora::database::Database::open_replicated_with(
            &state_db,
            &raft_log,
            config.clone(),
            amphora_api::replication::Durability::Persisted,
            until,
        ),
    );
    check_refused(
        "open_replicated_with_policy",
        amphora::database::Database::open_replicated_with_policy(
            &state_db,
            &raft_log,
            config,
            amphora_api::replication::Durability::Persisted,
            amphora_api::replication::QuorumPolicy::default(),
            until,
        ),
    );

    assert!(
        !data.join("raft.log").exists(),
        "refused open_replicated* must not create raft.log"
    );
    assert!(
        !data.join("raft.log.client").exists(),
        "refused open_replicated* must not create raft.log.client"
    );
    assert!(
        !data.join("state.db.client").exists(),
        "refused open_replicated* must not create state.db.client"
    );
    assert_eq!(
        folder_snapshot(&data),
        before_root,
        "refused open_replicated* must leave data folder byte-unchanged"
    );
    assert_eq!(
        folder_snapshot(&data.join("state.db-versioned")),
        before_ver,
        "refused open_replicated* must leave state.db-versioned/ byte-unchanged"
    );

    let reopened = Daemon::start_versioned(tcp_only_spec(&data)).unwrap();
    let mut client = tcp(&reopened);
    let rows = client
        .read(st("SELECT id FROM owned", vec![]))
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Value::Integer(17)]]);
    drop(client);
    reopened.shutdown().unwrap();
}

/// REV-CP25-FIX-2-R4-CODEX P2: `EACCES` while probing `<path>-versioned` must fail closed across
/// `Database::open`, `Database::open_replicated*`, `Daemon::start_versioned`, and `amphora sql`
/// for both canonical and raw path spellings without mutating the data folder or creating Store
/// sidecars (`raft.log`, `raft.log.client`, `state.db.client`).
#[cfg(unix)]
#[test]
fn database_open_and_replicated_fail_closed_on_versioned_metadata_eacces_without_mutation() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    struct RestoreMode(PathBuf, u32);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(self.1));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("node");
    let volume = dir.path().join("volume");
    let payload = volume.join("payload");
    std::fs::create_dir_all(&payload).unwrap();
    std::fs::create_dir_all(&data).unwrap();
    let marker = data.join("state.db-versioned");
    symlink(&payload, &marker).unwrap();

    {
        let daemon = Daemon::start_versioned(tcp_only_spec(&data)).unwrap();
        let mut client = tcp(&daemon);
        client
            .write(vec![
                st("CREATE TABLE owned (id INTEGER PRIMARY KEY)", vec![]),
                st("INSERT INTO owned VALUES (17)", vec![]),
            ])
            .unwrap();
        drop(client);
        daemon.shutdown().unwrap();
    }

    let before_root = folder_snapshot(&data);
    let before_payload = folder_snapshot(&payload);
    assert!(!before_root.contains_key("raft.log"));
    assert!(!before_root.contains_key("raft.log.client"));
    assert!(!before_root.contains_key("state.db.client"));

    // Separate folder with a symlinked DB name pointing to a readable plain DB while the raw
    // `<alias>-versioned` marker hits `EACCES`, covering the raw-path check independently.
    let raw_dir = dir.path().join("raw-check");
    std::fs::create_dir_all(&raw_dir).unwrap();
    let target_db = raw_dir.join("target.db");
    std::fs::write(&target_db, b"").unwrap();
    let raw_alias_db = raw_dir.join("alias.db");
    symlink(&target_db, &raw_alias_db).unwrap();
    symlink(&payload, raw_dir.join("alias.db-versioned")).unwrap();
    let before_raw = folder_snapshot(&raw_dir);

    let state_db = data.join("state.db");
    let raft_log = data.join("raft.log");
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let config = amphora_api::replication::ReplicaConfig {
        node_id: 1,
        voters: vec![1],
        learners: vec![],
        bootstrap: None,
    };

    {
        let _restore = RestoreMode(volume.clone(), 0o700);
        std::fs::set_permissions(&volume, std::fs::Permissions::from_mode(0o000)).unwrap();
        let meta_err = std::fs::metadata(&marker)
            .expect_err("chmod 000 on symlink target parent must produce EACCES");
        assert_eq!(meta_err.kind(), std::io::ErrorKind::PermissionDenied);

        let check_unavailable =
            |name: &str, result: Result<amphora::database::Database, Refusal>| {
                let err = result
                    .err()
                    .unwrap_or_else(|| panic!("{name} must refuse on EACCES metadata error"));
                assert!(
                    matches!(err, Refusal::Unavailable(_)),
                    "{name}: expected Refusal::Unavailable on metadata EACCES, got {err:?}"
                );
            };

        check_unavailable(
            "Database::open",
            amphora::database::Database::open(&state_db, until),
        );
        check_unavailable(
            "Database::open (raw spelling)",
            amphora::database::Database::open(&raw_alias_db, until),
        );
        check_unavailable(
            "Database::open_replicated",
            amphora::database::Database::open_replicated(
                &state_db,
                &raft_log,
                config.clone(),
                until,
            ),
        );
        check_unavailable(
            "Database::open_replicated_guarded",
            amphora::database::Database::open_replicated_guarded(
                &state_db,
                &raft_log,
                config.clone(),
                amphora::database::Guards::new([7u8; 32], std::sync::Arc::new(())),
                until,
            ),
        );
        check_unavailable(
            "Database::open_replicated_with",
            amphora::database::Database::open_replicated_with(
                &state_db,
                &raft_log,
                config.clone(),
                amphora_api::replication::Durability::Persisted,
                until,
            ),
        );
        check_unavailable(
            "Database::open_replicated_with_policy",
            amphora::database::Database::open_replicated_with_policy(
                &state_db,
                &raft_log,
                config,
                amphora_api::replication::Durability::Persisted,
                amphora_api::replication::QuorumPolicy::default(),
                until,
            ),
        );

        assert!(
            Daemon::start_versioned(tcp_only_spec(&data)).is_err(),
            "Daemon::start_versioned must fail closed on EACCES metadata error"
        );

        let sql_out = Command::new(amphora_bin())
            .args([
                "sql",
                state_db.to_str().unwrap(),
                "-c",
                "SELECT id FROM owned",
            ])
            .output()
            .unwrap();
        assert!(
            !sql_out.status.success(),
            "amphora sql must fail closed on EACCES metadata error"
        );
        let sql_text = format!(
            "{}{}",
            String::from_utf8_lossy(&sql_out.stdout),
            String::from_utf8_lossy(&sql_out.stderr),
        );
        assert!(
            !sql_text.contains("no such table"),
            "amphora sql must refuse on storage metadata error, not fall through to legacy Store: {sql_text}"
        );
    }

    assert!(!data.join("raft.log").exists());
    assert!(!data.join("raft.log.client").exists());
    assert!(!data.join("state.db.client").exists());
    assert_eq!(
        folder_snapshot(&data),
        before_root,
        "refused opens under EACCES must leave data folder byte-unchanged"
    );
    assert_eq!(
        folder_snapshot(&payload),
        before_payload,
        "refused opens under EACCES must leave versioned payload byte-unchanged"
    );
    assert_eq!(
        folder_snapshot(&raw_dir),
        before_raw,
        "refused raw-spelling open under EACCES must leave folder byte-unchanged"
    );

    let reopened = Daemon::start_versioned(tcp_only_spec(&data)).unwrap();
    let mut client = tcp(&reopened);
    let rows = client
        .read(st("SELECT id FROM owned", vec![]))
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Value::Integer(17)]]);
    drop(client);
    reopened.shutdown().unwrap();
}

/// W4-B3 (`T-T1.3.1`): sparse `?2` and multi-param `ExecRead` pipelines over TCP and UDS guard
/// `Param(1)` strictly — never misbinding a single `?1` integer into `?2` or fabricating rows —
/// while adjacent `Param(1)` lookups still answer cleanly in pipeline order.
#[test]
fn sparse_param2_and_multi_param_exec_read_pipeline_never_misbinds_or_fabricates_rows() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();

    let mut setup = tcp(&daemon);
    setup
        .write(vec![st(
            "CREATE TABLE sp (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, v INTEGER NOT NULL)",
            vec![],
        )])
        .unwrap();
    let seed: Vec<Statement> = (1..=64)
        .map(|id| {
            let tag = if id % 2 == 0 { "even" } else { "odd" };
            st(
                "INSERT INTO sp (id, tag, v) VALUES (?1, ?2, ?3)",
                vec![
                    Value::Integer(id),
                    Value::Text(tag.to_owned()),
                    Value::Integer(id * 10),
                ],
            )
        })
        .collect();
    setup.write(seed).unwrap();
    drop(setup);

    for use_uds in [false, true] {
        let mut tcp_conn;
        let mut uds_conn;
        let pipe: &mut dyn amphora::serve::SqlPipe = if use_uds {
            uds_conn = amphora::daemon::LocalOwnerClient::connect(
                daemon.local_path().unwrap(),
                Duration::from_secs(10),
            )
            .unwrap();
            &mut uds_conn
        } else {
            tcp_conn = tcp(&daemon);
            &mut tcp_conn
        };

        let (sparse2, _) = pipe.prepare("SELECT v FROM sp WHERE id = ?2").unwrap();
        let (multi, _) = pipe
            .prepare("SELECT v FROM sp WHERE id = ?1 AND tag = ?2")
            .unwrap();
        let (point1, _) = pipe.prepare("SELECT v FROM sp WHERE id = ?1").unwrap();

        // 1) Sparse `?2` given only 1 integer param: `?2` is NULL -> MUST return 0 rows, never
        //    misbind param 1 as `?2` via the single-i64 AMAC fast path.
        let single_arg_sparse: Vec<SqlRequest> = (1..=32)
            .map(|id| SqlRequest::ExecRead {
                id: sparse2,
                params: vec![Value::Integer(id)],
            })
            .collect();
        let sparse_single_ans = pipe.pipeline(&single_arg_sparse).unwrap();
        assert_eq!(sparse_single_ans.len(), 32, "uds={use_uds}");
        for (idx, ans) in sparse_single_ans.into_iter().enumerate() {
            assert!(
                table_of(ans).rows.is_empty(),
                "uds={use_uds} idx={idx}: sparse ?2 with 1 param must return 0 rows, never misbind ?1"
            );
        }

        // 2) Sparse `?2` given `[Null, Integer(id)]`: MUST return exact matching rows.
        let valid_sparse: Vec<SqlRequest> = (1..=32)
            .map(|id| SqlRequest::ExecRead {
                id: sparse2,
                params: vec![Value::Null, Value::Integer(id)],
            })
            .collect();
        let sparse_ans = pipe.pipeline(&valid_sparse).unwrap();
        assert_eq!(sparse_ans.len(), 32, "uds={use_uds}");
        for (idx, ans) in sparse_ans.into_iter().enumerate() {
            let id = i64::try_from(idx).unwrap() + 1;
            assert_eq!(
                table_of(ans).rows,
                [[Value::Integer(id * 10)]],
                "uds={use_uds} sparse ?2 id={id}"
            );
        }

        // 3) Multi-param pipeline with matching and non-matching tag predicates + interleaved
        //    normal `Param(1)` single-i64 AMAC waves and non-i64 parameter values.
        let mut mixed = Vec::new();
        for id in 1..=16i64 {
            mixed.push(SqlRequest::ExecRead {
                id: point1,
                params: vec![Value::Integer(id)],
            });
        }
        for id in 1..=16i64 {
            mixed.push(SqlRequest::ExecRead {
                id: multi,
                params: vec![Value::Integer(id), Value::Text("even".to_owned())],
            });
        }
        mixed.push(SqlRequest::ExecRead {
            id: sparse2,
            params: vec![Value::Integer(999)],
        });
        mixed.push(SqlRequest::ExecRead {
            id: sparse2,
            params: vec![Value::Null, Value::Integer(42)],
        });
        mixed.push(SqlRequest::ExecRead {
            id: point1,
            params: vec![Value::Text("not-an-int".to_owned())],
        });
        for id in 17..=32i64 {
            mixed.push(SqlRequest::ExecRead {
                id: point1,
                params: vec![Value::Integer(id)],
            });
        }

        let answers = pipe.pipeline(&mixed).unwrap();
        assert_eq!(answers.len(), mixed.len(), "uds={use_uds}");
        let mut it = answers.into_iter();
        for id in 1..=16i64 {
            assert_eq!(
                table_of(it.next().unwrap()).rows,
                [[Value::Integer(id * 10)]],
                "uds={use_uds} prefix AMAC id={id}"
            );
        }
        for id in 1..=16i64 {
            let expected = if id % 2 == 0 {
                vec![vec![Value::Integer(id * 10)]]
            } else {
                vec![]
            };
            assert_eq!(
                table_of(it.next().unwrap()).rows,
                expected,
                "uds={use_uds} multi-param id={id}"
            );
        }
        assert!(
            table_of(it.next().unwrap()).rows.is_empty(),
            "uds={use_uds}: sparse ?2 single param mid-burst must return 0 rows"
        );
        assert_eq!(
            table_of(it.next().unwrap()).rows,
            [[Value::Integer(420)]],
            "uds={use_uds}: sparse ?2 valid mid-burst must return row 42"
        );
        assert!(
            table_of(it.next().unwrap()).rows.is_empty(),
            "uds={use_uds}: non-i64 param on integer PK must return 0 rows"
        );
        for id in 17..=32i64 {
            assert_eq!(
                table_of(it.next().unwrap()).rows,
                [[Value::Integer(id * 10)]],
                "uds={use_uds} suffix AMAC id={id}"
            );
        }
        assert!(it.next().is_none());
    }
}

/// W4-B3 (`AC-MB.1.2`, `T-T1.3.1`): while a concurrent writer holds an undurable commit, a
/// pipelined `P=64` `ExecRead` AMAC batch (and a 64-key `ExecReadBatch`) answers immediately on
/// the pinned durable snapshot with ZERO flush stalls, observes the write once durable, and
/// cleanly emits earlier admitted replies before returning a typed `Refusal::TooLarge` on an
/// oversized mid-batch row under tight `Use::Sessions` budget with 0 leaked bytes.
#[test]
fn concurrent_undurable_writer_never_stalls_pipelined_amac_read_and_mid_batch_budget_refuses_cleanly()
 {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let reads = Arc::new(AtomicU64::new(0));
    let budget = amphora::memory::Budget::new(Box::new(CountingLimit {
        limit: Arc::clone(&limit),
        reads: Arc::clone(&reads),
    }));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();

    let mut setup = tcp(&daemon);
    setup
        .write(vec![st(
            "CREATE TABLE amac_t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
            vec![],
        )])
        .unwrap();
    let mut seed: Vec<Statement> = (1..=64)
        .map(|id| {
            st(
                "INSERT INTO amac_t (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Text(format!("val-{id}"))],
            )
        })
        .collect();
    let big_payload = "X".repeat(64 << 10);
    seed.push(st(
        "INSERT INTO amac_t (id, v) VALUES (65, ?1)",
        vec![Value::Text(big_payload)],
    ));
    setup.write(seed).unwrap();
    drop(setup);

    let raw_writer = daemon.sqlite().connect().unwrap();
    let storage = raw_writer.versioned_storage().unwrap();
    // Hold an undurable commit on a concurrent connection.
    raw_writer.set_versioned_deferred_sync(true);
    raw_writer
        .execute("UPDATE amac_t SET v = 'undurable-v2' WHERE id = 1")
        .unwrap();
    let deferred_fence = raw_writer.last_versioned_commit_fence();
    let durable_before = storage.durable_published();
    assert!(
        deferred_fence.ts > durable_before,
        "non-vacuity: concurrent writer must hold an undurable commit ({deferred_fence:?} > {durable_before:?})"
    );

    let mut conn = tcp(&daemon);
    let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
    let (sel, _) = pipe.prepare("SELECT v FROM amac_t WHERE id = ?1").unwrap();

    // 1) Pipelined P=64 ExecRead AMAC wave MUST answer immediately without stalling or triggering
    //    any flush of the concurrent undurable commit.
    let wave: Vec<SqlRequest> = (1..=64)
        .map(|id| SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Integer(id)],
        })
        .collect();
    let answers = pipe.pipeline(&wave).unwrap();
    assert_eq!(answers.len(), 64);
    for (idx, ans) in answers.into_iter().enumerate() {
        let id = i64::try_from(idx).unwrap() + 1;
        assert_eq!(
            table_of(ans).rows,
            [[Value::Text(format!("val-{id}"))]],
            "pipelined AMAC read while writer undurable must observe durable snapshot at id={id}"
        );
    }
    assert!(
        storage.durable_published() < deferred_fence.ts,
        "pipelined AMAC ExecRead wave must not flush or stall on concurrent undurable writer"
    );

    // 2) Native 64-key ExecReadBatch MUST also answer immediately without flushing.
    let batch_keys: Vec<Vec<Value>> = (1..=64).map(|id| vec![Value::Integer(id)]).collect();
    let batch_res = pipe.exec_read_batch(sel, batch_keys).unwrap();
    assert_eq!(batch_res.len(), 64);
    for (idx, item) in batch_res.into_iter().enumerate() {
        let id = i64::try_from(idx).unwrap() + 1;
        assert_eq!(item.unwrap().rows, [[Value::Text(format!("val-{id}"))]]);
    }
    assert!(
        storage.durable_published() < deferred_fence.ts,
        "ExecReadBatch AMAC fast path must not flush or stall on concurrent undurable writer"
    );

    // 3) Once the concurrent writer's commit becomes durable, the next burst observes it.
    storage.kick_durable_flusher();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while storage.durable_published() < deferred_fence.ts {
        assert!(
            std::time::Instant::now() < deadline,
            "concurrent writer commit never became durable"
        );
        std::thread::yield_now();
    }
    let after = pipe.pipeline(&wave[..4]).unwrap();
    assert_eq!(
        table_of(after.into_iter().next().unwrap()).rows,
        [[Value::Text("undurable-v2".to_owned())]],
        "burst after commit durability must observe the updated row"
    );

    // 4) Mid-batch Use::Sessions budget refusal: 16 small rows, then id=65 (64 KiB payload),
    //    then 16 more small rows under an 8 KiB headroom limit -> prefix emitted cleanly, id=65
    //    refused TooLarge, suffix emitted cleanly, 0 leaked budget bytes on drop.
    let mut mid_refuse = Vec::new();
    for id in 2..=17i64 {
        mid_refuse.push(SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Integer(id)],
        });
    }
    mid_refuse.push(SqlRequest::ExecRead {
        id: sel,
        params: vec![Value::Integer(65)],
    });
    for id in 18..=33i64 {
        mid_refuse.push(SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Integer(id)],
        });
    }
    limit.store(held_total(&budget) + (8 << 10), Ordering::SeqCst);
    let mid_answers = pipe.pipeline(&mid_refuse).unwrap();
    limit.store(1 << 40, Ordering::SeqCst);
    assert_eq!(mid_answers.len(), 33);
    let mut it = mid_answers.into_iter();
    for id in 2..=17i64 {
        assert_eq!(
            table_of(it.next().unwrap()).rows,
            [[Value::Text(format!("val-{id}"))]],
            "prefix frame id={id} before mid-batch refusal must succeed"
        );
    }
    let big_ans = it.next().unwrap();
    assert!(
        matches!(big_ans, SqlAnswer::Refused(Refusal::TooLarge { .. })),
        "mid-batch 64 KiB row under 8 KiB headroom must refuse TooLarge, got {big_ans:?}"
    );
    for id in 18..=33i64 {
        assert_eq!(
            table_of(it.next().unwrap()).rows,
            [[Value::Text(format!("val-{id}"))]],
            "suffix frame id={id} after mid-batch refusal must succeed"
        );
    }
    assert_eq!(budget.held(amphora::memory::Use::Queues), 0);
    drop(conn);
    drop(raw_writer);

    let zero_deadline = std::time::Instant::now() + Duration::from_secs(10);
    while budget.held(amphora::memory::Use::Sessions) != 0 {
        assert!(
            std::time::Instant::now() < zero_deadline,
            "Use::Sessions leaked after mid-batch refusal: {}",
            budget.held(amphora::memory::Use::Sessions)
        );
        std::thread::yield_now();
    }
}

/// W4-B3 (`T-T1.3.1`): a `P=128` homogeneous `ExecWrite` wave with a mid-batch constraint error
/// isolates the failing write without disturbing prior or subsequent writes, fences every
/// committed reply on `durable_published() >= fence_ts`, and survives `SIGKILL` against a real
/// `amphora start` process (`P=256`).
#[test]
fn exec_write_homogeneous_wave_isolates_mid_batch_error_and_survives_sigkill() {
    // Part 1: in-process verification of `durable_published() >= fence_ts` + mid-batch constraint
    // isolation on a P=128 homogeneous wave.
    {
        let dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
        let mut conn = tcp(&daemon);
        let pipe: &mut dyn amphora::serve::SqlPipe = &mut conn;
        pipe.ask(&SqlRequest::Write(vec![st(
            "CREATE TABLE ww (id INTEGER PRIMARY KEY, v INTEGER NOT NULL CHECK (v >= 0))",
            vec![],
        )]))
        .unwrap();
        let (ins, _) = pipe
            .prepare("INSERT INTO ww (id, v) VALUES (?1, ?2)")
            .unwrap();
        let raw = daemon.sqlite().connect().unwrap();
        let storage = raw.versioned_storage().unwrap();
        let durable_before = storage.durable_published();

        let mut reqs = Vec::with_capacity(128);
        for i in 1..=128i64 {
            let val = if i == 64 { -1 } else { i * 3 };
            reqs.push(SqlRequest::ExecWrite {
                id: ins,
                params: vec![Value::Integer(i), Value::Integer(val)],
            });
        }
        let answers = pipe.pipeline(&reqs).unwrap();
        let durable_after = storage.durable_published();
        assert!(
            durable_after > durable_before,
            "homogeneous ExecWrite wave must advance durable_published ({durable_after:?} > {durable_before:?})"
        );
        assert_eq!(answers.len(), 128);
        for (idx, ans) in answers.into_iter().enumerate() {
            let id = i64::try_from(idx).unwrap() + 1;
            if id == 64 {
                assert!(
                    matches!(ans, SqlAnswer::Refused(Refusal::Invalid { .. })),
                    "mid-wave CHECK violation at id=64 must return Invalid, got {ans:?}"
                );
            } else {
                assert_eq!(
                    table_of(ans).affected,
                    1,
                    "write at id={id} must commit cleanly"
                );
            }
        }
        let rows = conn
            .read(st("SELECT id, v FROM ww ORDER BY id", vec![]))
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 127);
        assert!(rows.iter().all(|r| r[0] != Value::Integer(64)));
    }

    // Part 2: real subprocess `amphora start` with P=256 homogeneous ExecWrite wave + mid-batch
    // UNIQUE violation -> immediate SIGKILL + restart -> exact survival of all 255 committed rows.
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let server = Server::start(&amphora_bin(), &data).unwrap();
    let mut client = server.connect(Transport::Tcp).unwrap();
    client
        .write(vec![st(
            "CREATE TABLE kw (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
            vec![],
        )])
        .unwrap();
    let (ins, _) = client
        .pipe()
        .prepare("INSERT INTO kw (id, v) VALUES (?1, ?2)")
        .unwrap();

    let mut reqs = Vec::with_capacity(256);
    for i in 1..=256i64 {
        // Duplicate key id=10 at slot 128 triggers a UNIQUE constraint error mid-wave.
        let key = if i == 128 { 10 } else { i };
        reqs.push(SqlRequest::ExecWrite {
            id: ins,
            params: vec![Value::Integer(key), Value::Integer(i * 11)],
        });
    }
    let answers = client.pipe().pipeline(&reqs).unwrap();
    assert_eq!(answers.len(), 256);
    for (idx, ans) in answers.into_iter().enumerate() {
        let slot = i64::try_from(idx).unwrap() + 1;
        if slot == 128 {
            assert!(
                matches!(ans, SqlAnswer::Refused(Refusal::Invalid { .. })),
                "slot 128 duplicate key must fail with Invalid, got {ans:?}"
            );
        } else {
            assert_eq!(table_of(ans).affected, 1, "slot {slot} must commit");
        }
    }
    drop(client);

    // SIGKILL + restart and verify every single acknowledged write survived intact.
    let restarted = server.kill_and_restart().unwrap();
    let mut verify = restarted.connect(Transport::Tcp).unwrap();
    let rows = verify
        .read(st("SELECT id, v FROM kw ORDER BY id", vec![]))
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 255);
    let mut expected_rows = Vec::with_capacity(255);
    for i in 1..=256i64 {
        if i != 128 {
            expected_rows.push(vec![Value::Integer(i), Value::Integer(i * 11)]);
        }
    }
    assert_eq!(
        rows, expected_rows,
        "all 255 committed writes from P=256 homogeneous wave must survive SIGKILL"
    );
}

/// W4-B3 (`CLAUDE.md §2`, `AC-MB.1.2`, `T-T1.3.1`): end-to-end verification of native
/// `SqlRequest::ExecReadBatch` and `SqlRequest::ExecWriteBatch` over TCP & UDS: valid 64/256
/// batches, empty batch, mid-batch error isolation + SIGKILL durability, schema-change
/// invalidation, tight memory budget refusal with 0 leaked bytes, hostile huge varint count DoS
/// refusal before allocation, backwards-compatible postcard variant discriminants + v4 refusal,
/// and counting-budget single-read lease amortization.
#[test]
fn exec_read_batch_and_exec_write_batch_roundtrip_bounds_schema_sigkill_and_compat() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    // 1) Backwards-compatible postcard variant discriminant indices: existing 0..=7 unchanged,
    //    new ExecReadBatch = 8, ExecWriteBatch = 9; SqlAnswer existing 0..=5 unchanged, Batch = 6.
    let req_cases: &[(u8, SqlRequest)] = &[
        (
            0,
            SqlRequest::Hello {
                oldest: 1,
                newest: 5,
            },
        ),
        (1, SqlRequest::Write(vec![])),
        (2, SqlRequest::Read(st("SELECT 1", vec![]))),
        (
            3,
            SqlRequest::Prepare {
                sql: "SELECT 1".into(),
            },
        ),
        (
            4,
            SqlRequest::ExecRead {
                id: 0,
                params: vec![],
            },
        ),
        (
            5,
            SqlRequest::ExecWrite {
                id: 0,
                params: vec![],
            },
        ),
        (6, SqlRequest::ExecWriteTx { ops: vec![] }),
        (7, SqlRequest::ClosePrepared { id: 0 }),
        (
            8,
            SqlRequest::ExecReadBatch {
                id: 0,
                batch: vec![],
            },
        ),
        (
            9,
            SqlRequest::ExecWriteBatch {
                id: 0,
                batch: vec![],
            },
        ),
    ];
    for (tag, req) in req_cases {
        let bytes = postcard::to_allocvec(req).unwrap();
        assert_eq!(
            bytes[0], *tag,
            "SqlRequest discriminant mismatch for {req:?}"
        );
    }
    let ans_cases: &[(u8, SqlAnswer)] = &[
        (0, SqlAnswer::Agreed(5)),
        (1, SqlAnswer::Tables(vec![])),
        (2, SqlAnswer::Refused(Refusal::Timeout)),
        (
            3,
            SqlAnswer::Rows {
                statement: 0,
                rows: vec![],
            },
        ),
        (
            4,
            SqlAnswer::Prepared {
                id: 0,
                columns: vec![],
            },
        ),
        (5, SqlAnswer::Closed),
        (6, SqlAnswer::Batch(vec![])),
    ];
    for (tag, ans) in ans_cases {
        let bytes = postcard::to_allocvec(ans).unwrap();
        assert_eq!(
            bytes[0], *tag,
            "SqlAnswer discriminant mismatch for {ans:?}"
        );
    }

    // 2) Full in-process daemon with CountingLimit budget covering TCP & UDS.
    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let reads = Arc::new(AtomicU64::new(0));
    let budget = amphora::memory::Budget::new(Box::new(CountingLimit {
        limit: Arc::clone(&limit),
        reads: Arc::clone(&reads),
    }));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();

    let mut setup = tcp(&daemon);
    setup
        .write(vec![st(
            "CREATE TABLE bt (id INTEGER PRIMARY KEY, v INTEGER NOT NULL CHECK (v >= 0))",
            vec![],
        )])
        .unwrap();
    drop(setup);

    for use_uds in [false, true] {
        let mut tcp_conn;
        let mut uds_conn;
        let pipe: &mut dyn amphora::serve::SqlPipe = if use_uds {
            uds_conn = amphora::daemon::LocalOwnerClient::connect(
                daemon.local_path().unwrap(),
                Duration::from_secs(10),
            )
            .unwrap();
            &mut uds_conn
        } else {
            tcp_conn = tcp(&daemon);
            &mut tcp_conn
        };

        let base = if use_uds { 1000i64 } else { 0i64 };
        let (ins, _) = pipe
            .prepare("INSERT INTO bt (id, v) VALUES (?1, ?2)")
            .unwrap();
        let (sel, _) = pipe.prepare("SELECT v FROM bt WHERE id = ?1").unwrap();
        let (sel_star, _) = pipe.prepare("SELECT * FROM bt WHERE id = ?1").unwrap();
        let (sel_sparse2, _) = pipe.prepare("SELECT v FROM bt WHERE id = ?2").unwrap();

        // Empty batch returns empty Vec for both read & write.
        assert!(pipe.exec_read_batch(sel, vec![]).unwrap().is_empty());
        assert!(pipe.exec_write_batch(ins, vec![]).unwrap().is_empty());
        // Write statement rejected by ExecReadBatch.
        assert!(matches!(
            pipe.ask(&SqlRequest::ExecReadBatch {
                id: ins,
                batch: vec![vec![Value::Integer(1), Value::Integer(1)]],
            })
            .unwrap(),
            SqlAnswer::Refused(Refusal::Invalid { .. })
        ));

        // 256-item ExecWriteBatch with mid-batch CHECK violation at index 100.
        let mut write_items = Vec::with_capacity(256);
        for i in 1..=256i64 {
            let v = if i == 101 { -5 } else { i * 13 };
            write_items.push(vec![Value::Integer(base + i), Value::Integer(v)]);
        }
        let w_res = pipe.exec_write_batch(ins, write_items).unwrap();
        assert_eq!(w_res.len(), 256, "uds={use_uds}");
        for (idx, item) in w_res.into_iter().enumerate() {
            if idx == 100 {
                assert!(
                    matches!(item, Err(Refusal::Invalid { .. })),
                    "uds={use_uds}: index 100 CHECK violation must return Err(Invalid), got {item:?}"
                );
            } else {
                assert_eq!(item.unwrap().affected, 1, "uds={use_uds} idx={idx}");
            }
        }

        // 256-item ExecReadBatch (AMAC single-i64 path) covering 255 hits + 1 miss (id=base+101).
        let read_items: Vec<Vec<Value>> = (1..=256i64)
            .map(|i| vec![Value::Integer(base + i)])
            .collect();
        let r_res = pipe.exec_read_batch(sel, read_items).unwrap();
        assert_eq!(r_res.len(), 256, "uds={use_uds}");
        for (idx, item) in r_res.into_iter().enumerate() {
            let i = i64::try_from(idx).unwrap() + 1;
            let tbl = item.unwrap();
            if idx == 100 {
                assert!(
                    tbl.rows.is_empty(),
                    "uds={use_uds}: failed write id must be miss"
                );
            } else {
                assert_eq!(tbl.rows, [[Value::Integer(i * 13)]], "uds={use_uds} i={i}");
            }
        }

        // Sparse ?2 ExecReadBatch (both 1-param miss and 2-param hit) proves Param(1) guard.
        let sparse_miss = pipe
            .exec_read_batch(
                sel_sparse2,
                vec![
                    vec![Value::Integer(base + 1)],
                    vec![Value::Integer(base + 2)],
                ],
            )
            .unwrap();
        assert_eq!(sparse_miss.len(), 2);
        assert!(sparse_miss[0].as_ref().unwrap().rows.is_empty());
        assert!(sparse_miss[1].as_ref().unwrap().rows.is_empty());
        let sparse_hit = pipe
            .exec_read_batch(
                sel_sparse2,
                vec![
                    vec![Value::Null, Value::Integer(base + 1)],
                    vec![Value::Null, Value::Integer(base + 2)],
                ],
            )
            .unwrap();
        assert_eq!(sparse_hit[0].as_ref().unwrap().rows, [[Value::Integer(13)]]);
        assert_eq!(sparse_hit[1].as_ref().unwrap().rows, [[Value::Integer(26)]]);

        // Counting-budget check on warm 64-key ExecReadBatch: <= 1 budget read, 0 Use::Queues.
        let warm_keys: Vec<Vec<Value>> = (1..=64i64)
            .map(|i| vec![Value::Integer(base + i)])
            .collect();
        for _ in 0..4 {
            assert_eq!(
                pipe.exec_read_batch(sel, warm_keys.clone()).unwrap().len(),
                64
            );
        }
        assert_eq!(budget.held(amphora::memory::Use::Queues), 0);
        reads.store(0, Ordering::SeqCst);
        let measured = pipe.exec_read_batch(sel, warm_keys).unwrap();
        let read_calls = reads.load(Ordering::SeqCst);
        assert_eq!(measured.len(), 64);
        assert!(
            read_calls <= 1,
            "uds={use_uds}: warm 64-key ExecReadBatch must read budget at most once, got {read_calls}"
        );
        assert_eq!(budget.held(amphora::memory::Use::Queues), 0);

        // Tight MemoryBudget refusal on oversized ExecWriteBatch (> 16 KiB headroom) leaves 0
        // leaked Use::Queues bytes and keeps the connection healthy: 64 x 32 Value::Null is
        // ~2.1 KiB on the wire (< 16 KiB so FrameReader admits it) and ~65.5 KiB decoded (> 16 KiB
        // so decode_prepared_batch refuses TooLarge on Use::Queues without closing the connection).
        let huge_batch: Vec<Vec<Value>> = (0..64).map(|_| vec![Value::Null; 32]).collect();
        limit.store(held_total(&budget) + (16 << 10), Ordering::SeqCst);
        let refused_batch = pipe
            .ask(&SqlRequest::ExecWriteBatch {
                id: ins,
                batch: huge_batch,
            })
            .unwrap();
        limit.store(1 << 40, Ordering::SeqCst);
        assert!(
            matches!(refused_batch, SqlAnswer::Refused(Refusal::TooLarge { .. })),
            "uds={use_uds}: oversized ExecWriteBatch under 16 KiB headroom must refuse TooLarge, got {refused_batch:?}"
        );
        assert_eq!(budget.held(amphora::memory::Use::Queues), 0);
        assert_eq!(
            pipe.exec_read(sel, vec![Value::Integer(base + 1)])
                .unwrap()
                .rows,
            [[Value::Integer(13)]]
        );

        // Schema-change invalidation on SELECT * ExecReadBatch (only on first pass so column isn't
        // added twice).
        if !use_uds {
            let before_ddl = pipe
                .exec_read_batch(sel_star, vec![vec![Value::Integer(1)]])
                .unwrap();
            assert_eq!(before_ddl[0].as_ref().unwrap().columns, ["id", "v"]);
            pipe.ask(&SqlRequest::Write(vec![st(
                "ALTER TABLE bt ADD COLUMN note TEXT NOT NULL DEFAULT 'v2'",
                vec![],
            )]))
            .unwrap();
            let after_ddl = pipe
                .exec_read_batch(sel_star, vec![vec![Value::Integer(1)]])
                .unwrap();
            let tbl = after_ddl[0].as_ref().unwrap();
            assert_eq!(tbl.columns, ["id", "v", "note"]);
            assert_eq!(
                tbl.rows,
                [[
                    Value::Integer(1),
                    Value::Integer(13),
                    Value::Text("v2".to_owned())
                ]]
            );
        }
    }

    // 3) Raw wire tests on UDS: hostile huge varint count DoS refusal before allocation AND v4
    //    client refused v5 ExecReadBatch / ExecWriteBatch cleanly.
    #[cfg(unix)]
    {
        let mut raw =
            std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut wire_bytes = local_frames(&[SqlRequest::Hello {
            oldest: 1,
            newest: 5,
        }]);
        // Craft raw ExecReadBatch (tag 8, id=0, count=u64::MAX varint = 10 bytes) with NO items.
        let mut hostile_read = vec![8u8, 0u8];
        hostile_read
            .extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]);
        wire_bytes.extend_from_slice(&u32::try_from(hostile_read.len()).unwrap().to_le_bytes());
        wire_bytes.extend_from_slice(&hostile_read);
        // Craft raw ExecWriteBatch (tag 9, id=0, count=TX_MAX + 1).
        let mut hostile_write = vec![9u8, 0u8];
        let mut n = u64::try_from(amphora_api::TX_MAX + 1).unwrap();
        while n >= 0x80 {
            hostile_write.push(u8::try_from((n & 0x7f) | 0x80).unwrap());
            n >>= 7;
        }
        hostile_write.push(u8::try_from(n).unwrap());
        wire_bytes.extend_from_slice(&u32::try_from(hostile_write.len()).unwrap().to_le_bytes());
        wire_bytes.extend_from_slice(&hostile_write);
        // Trailing normal read proves connection stays healthy.
        let ok_payload = postcard::to_allocvec(&SqlRequest::Read(st("SELECT 42", vec![]))).unwrap();
        wire_bytes.extend_from_slice(&u32::try_from(ok_payload.len()).unwrap().to_le_bytes());
        wire_bytes.extend_from_slice(&ok_payload);

        raw.write_all(&wire_bytes).unwrap();
        raw.shutdown(std::net::Shutdown::Write).unwrap();
        let mut answers = answers_until_closed(&mut raw).into_iter();
        assert!(matches!(answers.next(), Some(SqlAnswer::Agreed(5))));
        assert!(matches!(
            answers.next(),
            Some(SqlAnswer::Refused(Refusal::Invalid { .. }))
        ));
        assert!(matches!(
            answers.next(),
            Some(SqlAnswer::Refused(Refusal::Invalid { .. }))
        ));
        assert_eq!(
            table_of(answers.next().unwrap()).rows,
            [[Value::Integer(42)]]
        );
        assert!(answers.next().is_none());
        assert_eq!(budget.held(amphora::memory::Use::Queues), 0);

        // v4 client sending ExecReadBatch / ExecWriteBatch MUST be refused cleanly as unagreed.
        let mut v4 = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
        v4.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let v4_bytes = local_frames(&[
            SqlRequest::Hello {
                oldest: 1,
                newest: 4,
            },
            SqlRequest::ExecReadBatch {
                id: 0,
                batch: vec![],
            },
            SqlRequest::ExecWriteBatch {
                id: 0,
                batch: vec![],
            },
        ]);
        v4.write_all(&v4_bytes).unwrap();
        v4.shutdown(std::net::Shutdown::Write).unwrap();
        let mut v4_ans = answers_until_closed(&mut v4).into_iter();
        assert!(matches!(v4_ans.next(), Some(SqlAnswer::Agreed(4))));
        assert!(matches!(
            v4_ans.next(),
            Some(SqlAnswer::Refused(Refusal::Invalid { .. }))
        ));
        assert!(matches!(
            v4_ans.next(),
            Some(SqlAnswer::Refused(Refusal::Invalid { .. }))
        ));
        assert!(v4_ans.next().is_none());
    }

    let zero_deadline = std::time::Instant::now() + Duration::from_secs(10);
    while budget.held(amphora::memory::Use::Sessions) != 0 {
        assert!(
            std::time::Instant::now() < zero_deadline,
            "Use::Sessions leaked after batch tests: {}",
            budget.held(amphora::memory::Use::Sessions)
        );
        std::thread::yield_now();
    }

    // 4) Real subprocess `amphora start`: ExecWriteBatch 128 items -> immediate SIGKILL + restart
    //    -> every acknowledged item durable.
    let kill_dir = tempfile::tempdir().unwrap();
    let kill_data = kill_dir.path().join("data");
    std::fs::create_dir_all(&kill_data).unwrap();
    let server = Server::start(&amphora_bin(), &kill_data).unwrap();
    let mut c = server.connect(Transport::Tcp).unwrap();
    c.write(vec![st(
        "CREATE TABLE kbatch (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        vec![],
    )])
    .unwrap();
    let (ins, _) = c
        .pipe()
        .prepare("INSERT INTO kbatch (id, v) VALUES (?1, ?2)")
        .unwrap();
    let items: Vec<Vec<Value>> = (1..=128i64)
        .map(|i| vec![Value::Integer(i), Value::Integer(i * 17)])
        .collect();
    let w_res = c.pipe().exec_write_batch(ins, items).unwrap();
    assert_eq!(w_res.len(), 128);
    assert!(
        w_res
            .iter()
            .all(|r| r.as_ref().is_ok_and(|t| t.affected == 1))
    );
    drop(c);

    let restarted = server.kill_and_restart().unwrap();
    let mut verify = restarted.connect(Transport::Tcp).unwrap();
    let (sel, _) = verify
        .pipe()
        .prepare("SELECT v FROM kbatch WHERE id = ?1")
        .unwrap();
    let read_back = verify
        .pipe()
        .exec_read_batch(sel, (1..=128i64).map(|i| vec![Value::Integer(i)]).collect())
        .unwrap();
    assert_eq!(read_back.len(), 128);
    for (idx, item) in read_back.into_iter().enumerate() {
        let i = i64::try_from(idx).unwrap() + 1;
        assert_eq!(item.unwrap().rows, [[Value::Integer(i * 17)]]);
    }
}

/// W4-B3 regression (V1 #1/#4 + V2 #1, `T-T1.3.1`, `CLAUDE.md §3`/`§10`): when an
/// `ExecWriteBatch` commits one or more items and a later item overflows `RESULT_MAX`, BOTH
/// `SqlEngine::Sqlite` and `SqlEngine::Records` MUST answer `Refusal::UnknownOutcome` (never
/// `Refusal::TooLarge`, which contracts full rollback) and increment `outcome="error"` in
/// `DaemonMetrics`.
#[test]
fn exec_write_batch_partial_commit_refusal_returns_unknown_outcome_and_records_metrics_error() {
    use std::io::Read as _;
    use std::net::{Ipv4Addr, SocketAddr, TcpStream};

    use amphora::serve::SqlPipe as _;

    let scrape_native_errors = |addr: SocketAddr| -> u64 {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut body = String::new();
        s.read_to_string(&mut body).unwrap();
        body.lines()
            .find_map(|line| {
                line.strip_prefix(
                    "amphora_daemon_queries_total{protocol=\"native\",outcome=\"error\"} ",
                )
                .map(|v| v.trim().parse::<u64>().unwrap())
            })
            .unwrap_or(0)
    };

    let check_case = |label: &str, addr: SocketAddr, metrics_addr: SocketAddr| {
        let mut conn = amphora::serve::SqlClient::connect(
            &addr.to_string(),
            &amphora::serve::Keys::plain(SECRET.to_vec()),
            Duration::from_secs(30),
        )
        .unwrap();
        conn.write(vec![st(
            "CREATE TABLE pb (id INTEGER PRIMARY KEY, payload BLOB NOT NULL)",
            vec![],
        )])
        .unwrap();
        let (ins, _) = conn
            .prepare(
                "INSERT INTO pb (id, payload) VALUES (?1, zeroblob(4194304)) RETURNING payload",
            )
            .unwrap();
        let err_before = scrape_native_errors(metrics_addr);
        let items: Vec<Vec<Value>> = (1..=9i64).map(|i| vec![Value::Integer(i)]).collect();
        let ans = conn
            .ask(&SqlRequest::ExecWriteBatch {
                id: ins,
                batch: items,
            })
            .unwrap();
        let err_after = scrape_native_errors(metrics_addr);
        let committed_rows = conn
            .read(st("SELECT COUNT(*) FROM pb", vec![]))
            .unwrap()
            .rows;
        assert!(
            matches!(committed_rows.as_slice(), [row] if matches!(row.as_slice(), [Value::Integer(n)] if *n > 0)),
            "{label}: expected committed prefix rows, got {committed_rows:?}"
        );
        assert!(
            matches!(ans, SqlAnswer::Refused(Refusal::UnknownOutcome)),
            "{label}: partially committed ExecWriteBatch must refuse UnknownOutcome, got {ans:?}"
        );
        assert!(
            err_after > err_before,
            "{label}: refused ExecWriteBatch must increment native error metric (before={err_before}, after={err_after})"
        );
    };

    let dir_v = tempfile::tempdir().unwrap();
    let daemon_v = Daemon::start_versioned(ServerSpec {
        metrics_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        ..spec(dir_v.path())
    })
    .unwrap();
    check_case(
        "versioned",
        daemon_v.native_addr().unwrap(),
        daemon_v.metrics_addr().unwrap(),
    );
    daemon_v.shutdown().unwrap();

    let dir_r = tempfile::tempdir().unwrap();
    let daemon_r = Daemon::start(ServerSpec {
        metrics_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        ..spec(dir_r.path())
    })
    .unwrap();
    check_case(
        "records",
        daemon_r.native_addr().unwrap(),
        daemon_r.metrics_addr().unwrap(),
    );
    daemon_r.shutdown().unwrap();
}

/// W4-B3 regression (V1 #2, `T-T1.3.1`): an `ExecReadBatch` refusal triggered by observing an
/// undurable commit must fence behind `durable_published() >= deferred_fence.ts` before leaving
/// the socket.
#[test]
fn exec_read_batch_refusal_fences_undurable_commit_before_reply() {
    use amphora::serve::SqlPipe as _;

    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let mut setup = tcp(&daemon);
    setup
        .write(vec![st(
            "CREATE TABLE fb (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, v BLOB NOT NULL)",
            vec![],
        )])
        .unwrap();
    drop(setup);

    let blob_len: usize = 1 << 20;
    let count = (amphora_api::RESULT_MAX / blob_len) + 3;
    let raw_writer = daemon.sqlite().connect().unwrap();
    let storage = raw_writer.versioned_storage().unwrap();
    raw_writer.set_versioned_deferred_sync(true);
    raw_writer
        .execute(format!(
            "INSERT INTO fb (id, tag, v) VALUES (1, 'u', zeroblob({blob_len}))"
        ))
        .unwrap();
    let deferred_fence = raw_writer.last_versioned_commit_fence();
    assert!(deferred_fence.ts > storage.durable_published());

    let mut client = tcp(&daemon);
    let (sel, _) = client
        .prepare("SELECT v FROM fb WHERE id = ?1 AND tag = ?2")
        .unwrap();
    let batch: Vec<Vec<Value>> = (0..count)
        .map(|_| vec![Value::Integer(1), Value::Text("u".to_owned())])
        .collect();
    let ans = client
        .ask(&SqlRequest::ExecReadBatch { id: sel, batch })
        .unwrap();
    let durable_after = storage.durable_published();
    assert!(
        matches!(ans, SqlAnswer::Refused(Refusal::TooLarge { .. })),
        "expected Refusal::TooLarge from observing undurable rows, got {ans:?}"
    );
    assert!(
        durable_after >= deferred_fence.ts,
        "ExecReadBatch refusal left socket before durability (durable={durable_after} < fence={})",
        deferred_fence.ts
    );
}

/// W4-B3 regression (V2 #2, `AC-MB.1.2`): shrinking `FrameWriter` after a ~1.1 MiB reply with
/// additional frames already buffered (`!drained`) must release shrunk bytes immediately so
/// subsequent `Prepare` calls (`SessionCharge::cover` -> `Budget::hold`) are never starved.
#[cfg(unix)]
#[test]
fn frame_writer_spike_shrink_across_pipelined_turn_never_starves_prepare() {
    use std::io::Read as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let budget = amphora::memory::Budget::new(Box::new(Limit(Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();

    {
        let mut setup = tcp(&daemon);
        let mut seed = vec![st(
            "CREATE TABLE spk (id INTEGER PRIMARY KEY, v BLOB NOT NULL)",
            vec![],
        )];
        for id in 1..=17i64 {
            seed.push(st(
                "INSERT INTO spk (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Blob(vec![7u8; 64 << 10])],
            ));
        }
        setup.write(seed).unwrap();
    }
    let zero_deadline = std::time::Instant::now() + Duration::from_secs(10);
    while budget.held(amphora::memory::Use::Sessions) != 0 {
        assert!(std::time::Instant::now() < zero_deadline);
        std::thread::yield_now();
    }

    let mut s = std::os::unix::net::UnixStream::connect(daemon.local_path().unwrap()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let send_one = |s: &mut std::os::unix::net::UnixStream, req: &SqlRequest| {
        let b = postcard::to_allocvec(req).unwrap();
        s.write_all(&u32::try_from(b.len()).unwrap().to_le_bytes())
            .unwrap();
        s.write_all(&b).unwrap();
    };
    let read_one = |s: &mut std::os::unix::net::UnixStream| -> SqlAnswer {
        let mut lb = [0u8; 4];
        s.read_exact(&mut lb).unwrap();
        let mut body = vec![0u8; u32::from_le_bytes(lb) as usize];
        s.read_exact(&mut body).unwrap();
        postcard::from_bytes(&body).unwrap()
    };

    s.write_all(b"Q").unwrap();
    send_one(
        &mut s,
        &SqlRequest::Hello {
            oldest: 1,
            newest: 5,
        },
    );
    assert!(matches!(read_one(&mut s), SqlAnswer::Agreed(5)));
    send_one(
        &mut s,
        &SqlRequest::Prepare {
            sql: "SELECT v FROM spk ORDER BY id".into(),
        },
    );
    let sel = match read_one(&mut s) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare sel: {other:?}"),
    };
    for _ in 0..3 {
        let mut burst = Vec::new();
        for _ in 0..256 {
            let b = postcard::to_allocvec(&SqlRequest::ClosePrepared { id: 9999 }).unwrap();
            burst.extend_from_slice(&u32::try_from(b.len()).unwrap().to_le_bytes());
            burst.extend_from_slice(&b);
        }
        s.write_all(&burst).unwrap();
        for _ in 0..256 {
            let _ = read_one(&mut s);
        }
    }

    const PREPARES: usize = 64;
    let baseline = held_total(&budget);
    limit.store(baseline + (1_250 << 10), Ordering::SeqCst);

    let mut pipe_bytes = Vec::new();
    let req1 = postcard::to_allocvec(&SqlRequest::ExecRead {
        id: sel,
        params: vec![],
    })
    .unwrap();
    pipe_bytes.extend_from_slice(&u32::try_from(req1.len()).unwrap().to_le_bytes());
    pipe_bytes.extend_from_slice(&req1);
    for i in 1..=PREPARES {
        let req = postcard::to_allocvec(&SqlRequest::Prepare {
            sql: format!("SELECT {i}"),
        })
        .unwrap();
        pipe_bytes.extend_from_slice(&u32::try_from(req.len()).unwrap().to_le_bytes());
        pipe_bytes.extend_from_slice(&req);
    }
    s.write_all(&pipe_bytes).unwrap();

    let a1 = read_one(&mut s);
    assert!(
        matches!(&a1, SqlAnswer::Tables(ts) if ts.len() == 1 && ts[0].rows.len() == 17),
        "spike reply failed: {a1:?}"
    );
    for i in 0..PREPARES {
        let ans = read_one(&mut s);
        assert!(
            matches!(ans, SqlAnswer::Prepared { .. }),
            "Prepare {i} after spike shrink was starved: {ans:?}"
        );
    }
    limit.store(1 << 40, Ordering::SeqCst);
}

/// W4-B3 regression (V2 #3 + #4, `CLAUDE.md §2`/`§3`): overlong LEB128 varint tags
/// (`[0x88, 0x00]` / `[0x89, 0x00]`) on v5, v5 batch tags on v4, and trailing garbage bytes on
/// `ExecWriteBatch` / `ExecReadBatch` / `ExecRead` all refuse `Refusal::Invalid` cleanly without
/// executing or committing writes.
#[cfg(unix)]
#[test]
fn batch_wire_rejects_overlong_varint_v4_and_trailing_garbage_bytes() {
    use std::io::Read as _;

    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(spec(dir.path())).unwrap();
    let sock = daemon.local_path().unwrap().to_path_buf();

    let send_raw = |s: &mut std::os::unix::net::UnixStream, payload: &[u8]| {
        s.write_all(&u32::try_from(payload.len()).unwrap().to_le_bytes())
            .unwrap();
        s.write_all(payload).unwrap();
    };
    let read_one = |s: &mut std::os::unix::net::UnixStream| -> SqlAnswer {
        let mut lb = [0u8; 4];
        s.read_exact(&mut lb).unwrap();
        let mut body = vec![0u8; u32::from_le_bytes(lb) as usize];
        s.read_exact(&mut body).unwrap();
        postcard::from_bytes(&body).unwrap()
    };

    let mut s = std::os::unix::net::UnixStream::connect(&sock).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(b"Q").unwrap();
    let hello = postcard::to_allocvec(&SqlRequest::Hello {
        oldest: 1,
        newest: 5,
    })
    .unwrap();
    send_raw(&mut s, &hello);
    assert!(matches!(read_one(&mut s), SqlAnswer::Agreed(5)));

    let create = postcard::to_allocvec(&SqlRequest::Write(vec![st(
        "CREATE TABLE tb (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        vec![],
    )]))
    .unwrap();
    send_raw(&mut s, &create);
    assert!(matches!(read_one(&mut s), SqlAnswer::Tables(_)));

    let prep_ins = postcard::to_allocvec(&SqlRequest::Prepare {
        sql: "INSERT INTO tb (id, v) VALUES (?1, ?2)".into(),
    })
    .unwrap();
    send_raw(&mut s, &prep_ins);
    let ins = match read_one(&mut s) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare ins: {other:?}"),
    };
    let prep_sel = postcard::to_allocvec(&SqlRequest::Prepare {
        sql: "SELECT v FROM tb WHERE id = ?1".into(),
    })
    .unwrap();
    send_raw(&mut s, &prep_sel);
    let sel = match read_one(&mut s) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare sel: {other:?}"),
    };

    // Overlong varint tags [0x88, 0x00] and [0x89, 0x00] must refuse Invalid.
    for tag in [[0x88u8, 0x00], [0x89u8, 0x00]] {
        let mut payload = tag.to_vec();
        payload.extend_from_slice(&[0u8, 0u8]);
        send_raw(&mut s, &payload);
        let ans = read_one(&mut s);
        assert!(
            matches!(ans, SqlAnswer::Refused(Refusal::Invalid { .. })),
            "overlong tag {tag:?} must refuse Invalid, got {ans:?}"
        );
    }

    // Trailing garbage bytes on ExecWriteBatch, ExecReadBatch (single-i64 & empty), and ExecRead.
    let garbage = [0xdeu8, 0xad, 0xbe, 0xef];
    for req in [
        SqlRequest::ExecWriteBatch {
            id: ins,
            batch: vec![vec![Value::Integer(1), Value::Integer(100)]],
        },
        SqlRequest::ExecReadBatch {
            id: sel,
            batch: vec![vec![Value::Integer(1)]],
        },
        SqlRequest::ExecReadBatch {
            id: sel,
            batch: vec![],
        },
        SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Integer(1)],
        },
    ] {
        let mut bytes = postcard::to_allocvec(&req).unwrap();
        bytes.extend_from_slice(&garbage);
        send_raw(&mut s, &bytes);
        let ans = read_one(&mut s);
        assert!(
            matches!(ans, SqlAnswer::Refused(Refusal::Invalid { .. })),
            "trailing bytes on {req:?} must refuse Invalid, got {ans:?}"
        );
    }

    // Verify the refused ExecWriteBatch committed 0 rows.
    let count_req =
        postcard::to_allocvec(&SqlRequest::Read(st("SELECT COUNT(*) FROM tb", vec![]))).unwrap();
    send_raw(&mut s, &count_req);
    assert_eq!(table_of(read_one(&mut s)).rows, [[Value::Integer(0)]]);
}

/// W4-B3 regression (V1 #3 + V2 P3, `CLAUDE.md §2`): homogeneous `ExecWrite` waves and
/// `ExecWriteBatch` recompute remaining request deadline per item instead of reusing a stale
/// wave-start duration across every item.
#[test]
fn exec_write_wave_and_exec_write_batch_enforce_shared_request_deadline() {
    use amphora::serve::SqlPipe as _;

    const DEADLINE: Duration = Duration::from_millis(120);
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(ServerSpec {
        deadline: DEADLINE,
        ..spec(dir.path())
    })
    .unwrap();
    let mut client = tcp(&daemon);
    client
        .write(vec![st(
            "CREATE TABLE dl (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
            vec![],
        )])
        .unwrap();
    let (ins, _) = client
        .prepare(
            "INSERT INTO dl (id, n) SELECT ?1, count(*) FROM (\
             WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?2) \
             SELECT x FROM c)",
        )
        .unwrap();

    // Calibrate K with two consecutive in-range timings so 1 write reliably takes ~45..80 ms
    // (< 120 ms deadline) without being fooled by a single scheduling blip.
    let mut k: i64 = 10_000;
    let mut next_id: i64 = 1;
    let mut stable_hits = 0u8;
    loop {
        let t0 = std::time::Instant::now();
        let res = client
            .ask(&SqlRequest::ExecWrite {
                id: ins,
                params: vec![Value::Integer(next_id), Value::Integer(k)],
            })
            .unwrap();
        let dt = t0.elapsed();
        next_id += 1;
        match res {
            SqlAnswer::Tables(_)
                if dt >= Duration::from_millis(45) && dt <= Duration::from_millis(85) =>
            {
                stable_hits += 1;
                if stable_hits >= 2 {
                    break;
                }
            }
            SqlAnswer::Tables(_) if dt < Duration::from_millis(45) => {
                stable_hits = 0;
                k = k.saturating_mul(2);
            }
            SqlAnswer::Tables(_) => {
                stable_hits = 0;
                k = (k * 2) / 3;
            }
            _ => {
                stable_hits = 0;
                k /= 2;
                assert!(k >= 100, "calibration failed");
            }
        }
    }

    // Warm FrameReader's burst buffer so the 8-item homogeneous ExecWrite pipeline arrives in one
    // socket read and executes inside a single write wave sharing one `batch_until`.
    for round in 0..3i64 {
        let warm: Vec<SqlRequest> = (0..16i64)
            .map(|i| SqlRequest::ExecWrite {
                id: ins,
                params: vec![Value::Integer(500 + round * 16 + i), Value::Integer(1)],
            })
            .collect();
        let _ = client.pipeline(&warm).unwrap();
    }

    let wave_reqs: Vec<SqlRequest> = (0..8i64)
        .map(|i| SqlRequest::ExecWrite {
            id: ins,
            params: vec![Value::Integer(1000 + i), Value::Integer(k)],
        })
        .collect();
    let wave_ans = client.pipeline(&wave_reqs).unwrap();
    let wave_timeouts = wave_ans
        .iter()
        .filter(|a| matches!(a, SqlAnswer::Refused(Refusal::Timeout)))
        .count();
    assert!(
        wave_timeouts >= 1,
        "homogeneous ExecWrite wave must enforce shared deadline with Timeout refusals, got {wave_ans:?}"
    );

    let batch_items: Vec<Vec<Value>> = (0..8i64)
        .map(|i| vec![Value::Integer(2000 + i), Value::Integer(k)])
        .collect();
    let batch_ans = client.exec_write_batch(ins, batch_items).unwrap();
    let batch_timeouts = batch_ans
        .iter()
        .filter(|r| matches!(r, Err(Refusal::Timeout)))
        .count();
    assert!(
        batch_timeouts >= 1,
        "ExecWriteBatch must enforce shared deadline with Timeout refusals, got {batch_ans:?}"
    );
}

fn r2_open_raw_q_tcp(addr: SocketAddr, secret: &[u8]) -> std::net::TcpStream {
    use hmac::{Hmac, Mac as _};
    use sha2::Sha256;
    use std::io::Read as _;

    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_nodelay(true).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(15))).unwrap();
    s.write_all(b"Q").unwrap();
    let mut nonce = [0u8; 32];
    s.read_exact(&mut nonce).unwrap();
    let mut mac = <Hmac<Sha256> as hmac::Mac>::new_from_slice(secret).unwrap();
    mac.update(&nonce);
    mac.update(b"Q");
    s.write_all(&mac.finalize().into_bytes()).unwrap();
    s.flush().unwrap();
    s
}

fn r2_push_varint(out: &mut Vec<u8>, mut n: u64) {
    loop {
        let low = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

fn r2_send_raw(s: &mut std::net::TcpStream, payload: &[u8]) {
    s.write_all(&u32::try_from(payload.len()).unwrap().to_le_bytes())
        .unwrap();
    s.write_all(payload).unwrap();
    s.flush().unwrap();
}

fn r2_read_answer(s: &mut std::net::TcpStream) -> SqlAnswer {
    use std::io::Read as _;

    let mut lb = [0u8; 4];
    s.read_exact(&mut lb).unwrap();
    let mut body = vec![0u8; u32::from_le_bytes(lb) as usize];
    s.read_exact(&mut body).unwrap();
    postcard::from_bytes(&body).unwrap()
}

fn r2_build_null_batch(
    tag: u8,
    id: u32,
    items: usize,
    nulls_per_item: usize,
    trailing: &[u8],
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(items * (nulls_per_item + 3) + 16);
    payload.push(tag);
    r2_push_varint(&mut payload, u64::from(id));
    r2_push_varint(&mut payload, items as u64);
    for _ in 0..items {
        r2_push_varint(&mut payload, nulls_per_item as u64);
        payload.extend(std::iter::repeat_n(0u8, nulls_per_item));
    }
    payload.extend_from_slice(trailing);
    payload
}

/// W4-B3 R2 regression (V2 #1, `CLAUDE.md §2`/`§3`): `serve::serve` rejects trailing garbage,
/// overlong variant tags (`[0x89, 0x00]`), and pre-`Hello` / v4 `ExecReadBatch` frames upfront
/// without committing rows.
#[test]
fn r2_v2_serve_rejects_hostile_batch_wire_and_pre_hello_v4() {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("secret");
    std::fs::write(
        &secret_file,
        format!("{}\n", std::str::from_utf8(SECRET).unwrap()),
    )
    .unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr_str = format!("127.0.0.1:{port}");
    let addr: SocketAddr = addr_str.parse().unwrap();
    let cfg_text = format!(
        "node = 1\nmembers = 1@{addr_str}\ndata = {}\nclass = persisted\nsecret_file = {}\ndeadline_ms = 5000\n",
        dir.path().join("m1").display(),
        secret_file.display()
    );
    let cfg = amphora::serve::Config::parse(&cfg_text).unwrap();
    let (up_tx, up_rx) = std::sync::mpsc::channel();
    let cfg_bg = cfg.clone();
    std::thread::spawn(move || {
        let _ = amphora::serve::serve(&cfg_bg, move |_| {
            let _ = up_tx.send(());
        });
    });
    up_rx.recv_timeout(Duration::from_secs(15)).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !amphora::serve::health(&cfg)
        .map(|(_, ok)| ok)
        .unwrap_or(false)
    {
        assert!(std::time::Instant::now() < deadline, "serve never healthy");
        std::thread::yield_now();
    }

    let mut client = SqlClient::connect(
        &addr_str,
        &Keys::plain(SECRET.to_vec()),
        Duration::from_secs(10),
    )
    .unwrap();
    client
        .write(vec![st(
            "CREATE TABLE sv_r2 (id INTEGER PRIMARY KEY, tag TEXT NOT NULL)",
            vec![],
        )])
        .unwrap();

    let mut s = r2_open_raw_q_tcp(addr, SECRET);
    r2_send_raw(
        &mut s,
        &postcard::to_allocvec(&SqlRequest::Hello {
            oldest: 1,
            newest: amphora::serve::SQL_VERSION,
        })
        .unwrap(),
    );
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
    ));
    r2_send_raw(
        &mut s,
        &postcard::to_allocvec(&SqlRequest::Prepare {
            sql: "INSERT INTO sv_r2 (id, tag) VALUES (?1, ?2)".into(),
        })
        .unwrap(),
    );
    let ins_id = match r2_read_answer(&mut s) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare: {other:?}"),
    };

    // Trailing garbage on ExecWriteBatch + overlong tag [0x89, 0x00] + trailing on ExecWrite.
    let mut trailing_batch = postcard::to_allocvec(&SqlRequest::ExecWriteBatch {
        id: ins_id,
        batch: vec![vec![Value::Integer(1), Value::Text("trailing".into())]],
    })
    .unwrap();
    trailing_batch.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    r2_send_raw(&mut s, &trailing_batch);
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Refused(Refusal::Invalid { .. })
    ));

    let canonical = postcard::to_allocvec(&SqlRequest::ExecWriteBatch {
        id: ins_id,
        batch: vec![vec![Value::Integer(2), Value::Text("overlong".into())]],
    })
    .unwrap();
    let mut overlong = vec![0x89u8, 0x00u8];
    overlong.extend_from_slice(&canonical[1..]);
    r2_send_raw(&mut s, &overlong);
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Refused(Refusal::Invalid { .. })
    ));

    let mut trailing_exec = postcard::to_allocvec(&SqlRequest::ExecWrite {
        id: ins_id,
        params: vec![Value::Integer(3), Value::Text("exec-trailing".into())],
    })
    .unwrap();
    trailing_exec.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    r2_send_raw(&mut s, &trailing_exec);
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Refused(Refusal::Invalid { .. })
    ));
    drop(s);

    // Pre-Hello and v4 connections refuse ExecReadBatch upfront.
    let bomb = r2_build_null_batch(8, 0, 128, 1000, &[]);
    let mut s_v4 = r2_open_raw_q_tcp(addr, SECRET);
    r2_send_raw(
        &mut s_v4,
        &postcard::to_allocvec(&SqlRequest::Hello {
            oldest: 1,
            newest: 4,
        })
        .unwrap(),
    );
    assert!(matches!(r2_read_answer(&mut s_v4), SqlAnswer::Agreed(4)));
    r2_send_raw(&mut s_v4, &bomb);
    assert!(matches!(
        r2_read_answer(&mut s_v4),
        SqlAnswer::Refused(Refusal::Invalid { .. })
    ));
    drop(s_v4);

    let mut s_pre = r2_open_raw_q_tcp(addr, SECRET);
    r2_send_raw(&mut s_pre, &bomb);
    assert!(matches!(
        r2_read_answer(&mut s_pre),
        SqlAnswer::Refused(Refusal::Invalid { .. })
    ));
    drop(s_pre);

    let rows = client
        .read(st("SELECT id, tag FROM sv_r2 ORDER BY id", vec![]))
        .unwrap()
        .rows;
    assert!(
        rows.is_empty(),
        "hostile frames must commit 0 rows, got {rows:?}"
    );
}

/// W4-B3 R2 regression (V2 #2, `CLAUDE.md §2`): `BurstCharge::release_to` releases `Use::Queues`
/// bytes from completed and rejected `ExecReadBatch` frames immediately so subsequent pipelined
/// frames in the same burst succeed inside tight headroom.
#[test]
fn r2_v2_burst_charge_releases_dropped_batch_bytes_across_burst() {
    use amphora::memory::{Budget, Reading, Readings, Use};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct FedLimit(Arc<AtomicU64>);
    impl Readings for FedLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::SeqCst)),
                resident: Some(0),
            }
        }
    }
    let held_total = |b: &Budget| -> u64 {
        [
            Use::Queues,
            Use::Images,
            Use::Caches,
            Use::Chunks,
            Use::Sessions,
        ]
        .into_iter()
        .map(|u| b.held(u))
        .sum()
    };

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let budget = Budget::new(Box::new(FedLimit(Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let addr = daemon.native_addr().unwrap();

    {
        let mut setup = tcp(&daemon);
        let mut stmts = vec![st(
            "CREATE TABLE big_bc (id INTEGER PRIMARY KEY, v BLOB NOT NULL)",
            vec![],
        )];
        for id in 1..=20i64 {
            stmts.push(st(
                "INSERT INTO big_bc (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Blob(vec![7u8; 64 << 10])],
            ));
        }
        setup.write(stmts).unwrap();
    }
    let zero_deadline = std::time::Instant::now() + Duration::from_secs(10);
    while budget.held(Use::Sessions) != 0 {
        assert!(std::time::Instant::now() < zero_deadline);
        std::thread::yield_now();
    }

    let warm_req = SqlRequest::Read(st("SELECT 1", vec![Value::Blob(vec![0u8; 130 << 10])]));
    let headroom: u64 = 4 << 20;

    // Case A (malformed trailing-byte batch dropped) & Case B (valid batch completed & dropped).
    for (label, trailing) in [
        ("malformed", &[0xdeu8, 0xad, 0xbe, 0xef][..]),
        ("valid", &[][..]),
    ] {
        limit.store(1 << 40, Ordering::SeqCst);
        let mut s = r2_open_raw_q_tcp(addr, SECRET);
        r2_send_raw(
            &mut s,
            &postcard::to_allocvec(&SqlRequest::Hello {
                oldest: 1,
                newest: amphora::serve::SQL_VERSION,
            })
            .unwrap(),
        );
        assert!(matches!(
            r2_read_answer(&mut s),
            SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
        ));
        r2_send_raw(
            &mut s,
            &postcard::to_allocvec(&SqlRequest::Prepare {
                sql: "SELECT v FROM big_bc ORDER BY id".into(),
            })
            .unwrap(),
        );
        let sel_big = match r2_read_answer(&mut s) {
            SqlAnswer::Prepared { id, .. } => id,
            other => panic!("{label} prepare sel_big: {other:?}"),
        };
        r2_send_raw(
            &mut s,
            &postcard::to_allocvec(&SqlRequest::Prepare {
                sql: "SELECT 1".into(),
            })
            .unwrap(),
        );
        let sel_one = match r2_read_answer(&mut s) {
            SqlAnswer::Prepared { id, .. } => id,
            other => panic!("{label} prepare sel_one: {other:?}"),
        };
        for _ in 0..2 {
            r2_send_raw(&mut s, &postcard::to_allocvec(&warm_req).unwrap());
            assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        }

        limit.store(held_total(&budget) + headroom, Ordering::SeqCst);
        let f1 = r2_build_null_batch(8, sel_one, 96, 1000, trailing);
        let f2 = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: sel_big,
            params: vec![],
        })
        .unwrap();
        let mut pipe = Vec::with_capacity(f1.len() + f2.len() + 8);
        pipe.extend_from_slice(&u32::try_from(f1.len()).unwrap().to_le_bytes());
        pipe.extend_from_slice(&f1);
        pipe.extend_from_slice(&u32::try_from(f2.len()).unwrap().to_le_bytes());
        pipe.extend_from_slice(&f2);
        s.write_all(&pipe).unwrap();
        s.flush().unwrap();

        let a1 = r2_read_answer(&mut s);
        let a2 = r2_read_answer(&mut s);
        if trailing.is_empty() {
            assert!(
                matches!(&a1, SqlAnswer::Batch(v) if v.len() == 96),
                "{label}: expected Batch(96), got {a1:?}"
            );
        } else {
            assert!(
                matches!(a1, SqlAnswer::Refused(Refusal::Invalid { .. })),
                "{label}: expected Invalid, got {a1:?}"
            );
        }
        assert!(
            matches!(&a2, SqlAnswer::Tables(ts) if ts.len() == 1 && ts[0].rows.len() == 20),
            "{label}: Frame 2 (1.28 MiB inside 4 MiB headroom) must succeed after Frame 1 dropped, got {a2:?}"
        );
        limit.store(1 << 40, Ordering::SeqCst);
        drop(s);
        let wait = std::time::Instant::now() + Duration::from_secs(10);
        while budget.held(Use::Sessions) != 0 {
            assert!(std::time::Instant::now() < wait);
            std::thread::yield_now();
        }
    }
    let _ = daemon.shutdown();
}

/// W4-B3 R2 regression (V2 #3 + P3 `Records` trailing-byte sweep): 513-element parameter lists
/// reserve exact `Vec` capacity inside live `MemoryBudget` without 2x doubling overshoot, and
/// `SqlEngine::Records` rejects trailing garbage bytes across `ExecRead`/`ExecWrite`/batch frames.
#[test]
fn r2_v2_budget_params_513_exact_and_records_trailing_bytes() {
    use amphora::memory::{Budget, Reading, Readings, Use};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct FedLimit(Arc<AtomicU64>);
    impl Readings for FedLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::SeqCst)),
                resident: Some(0),
            }
        }
    }
    let held_total = |b: &Budget| -> u64 {
        [
            Use::Queues,
            Use::Images,
            Use::Caches,
            Use::Chunks,
            Use::Sessions,
        ]
        .into_iter()
        .map(|u| b.held(u))
        .sum()
    };

    // Part A: 235 x 513 Value::Nulls fits 4.0 MiB budget (exact capacity ~3.68 MiB) and refuses
    // cleanly under 2.0 MiB with Use::Queues refunded to 0.
    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let budget = Budget::new(Box::new(FedLimit(Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        ..spec(dir.path())
    })
    .unwrap();
    let mut s = r2_open_raw_q_tcp(daemon.native_addr().unwrap(), SECRET);
    r2_send_raw(
        &mut s,
        &postcard::to_allocvec(&SqlRequest::Hello {
            oldest: 1,
            newest: amphora::serve::SQL_VERSION,
        })
        .unwrap(),
    );
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
    ));
    r2_send_raw(
        &mut s,
        &postcard::to_allocvec(&SqlRequest::Prepare {
            sql: "SELECT 1".into(),
        })
        .unwrap(),
    );
    let sel = match r2_read_answer(&mut s) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare: {other:?}"),
    };
    let batch_513 = r2_build_null_batch(8, sel, 235, 513, &[]);
    limit.store(held_total(&budget) + (4 << 20), Ordering::SeqCst);
    r2_send_raw(&mut s, &batch_513);
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Batch(ref v) if v.len() == 235
    ));
    limit.store(held_total(&budget) + (2 << 20), Ordering::SeqCst);
    r2_send_raw(&mut s, &batch_513);
    assert!(matches!(
        r2_read_answer(&mut s),
        SqlAnswer::Refused(Refusal::TooLarge { .. })
    ));
    assert_eq!(budget.held(Use::Queues), 0);
    limit.store(1 << 40, Ordering::SeqCst);
    drop(s);
    let _ = daemon.shutdown();

    // Part B: SqlEngine::Records rejects trailing garbage on ExecRead / ExecWrite / batches.
    let dir_r = tempfile::tempdir().unwrap();
    let dr = Daemon::start(spec(dir_r.path())).unwrap();
    let mut sr = r2_open_raw_q_tcp(dr.native_addr().unwrap(), SECRET);
    r2_send_raw(
        &mut sr,
        &postcard::to_allocvec(&SqlRequest::Hello {
            oldest: 1,
            newest: amphora::serve::SQL_VERSION,
        })
        .unwrap(),
    );
    assert!(matches!(
        r2_read_answer(&mut sr),
        SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
    ));
    r2_send_raw(
        &mut sr,
        &postcard::to_allocvec(&SqlRequest::Write(vec![st(
            "CREATE TABLE rec_sw (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
            vec![],
        )]))
        .unwrap(),
    );
    assert!(matches!(r2_read_answer(&mut sr), SqlAnswer::Tables(_)));
    r2_send_raw(
        &mut sr,
        &postcard::to_allocvec(&SqlRequest::Prepare {
            sql: "SELECT v FROM rec_sw WHERE id = ?1".into(),
        })
        .unwrap(),
    );
    let r_sel = match r2_read_answer(&mut sr) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare r_sel: {other:?}"),
    };
    r2_send_raw(
        &mut sr,
        &postcard::to_allocvec(&SqlRequest::Prepare {
            sql: "INSERT INTO rec_sw (id, v) VALUES (?1, ?2)".into(),
        })
        .unwrap(),
    );
    let r_ins = match r2_read_answer(&mut sr) {
        SqlAnswer::Prepared { id, .. } => id,
        other => panic!("prepare r_ins: {other:?}"),
    };
    let garbage = [0xdeu8, 0xad, 0xbe, 0xef];
    for req in [
        SqlRequest::ExecRead {
            id: r_sel,
            params: vec![Value::Integer(1)],
        },
        SqlRequest::ExecWrite {
            id: r_ins,
            params: vec![Value::Integer(10), Value::Integer(10)],
        },
        SqlRequest::ExecReadBatch {
            id: r_sel,
            batch: vec![vec![Value::Integer(1)]],
        },
        SqlRequest::ExecWriteBatch {
            id: r_ins,
            batch: vec![vec![Value::Integer(11), Value::Integer(11)]],
        },
    ] {
        let mut bytes = postcard::to_allocvec(&req).unwrap();
        bytes.extend_from_slice(&garbage);
        r2_send_raw(&mut sr, &bytes);
        let ans = r2_read_answer(&mut sr);
        assert!(
            matches!(ans, SqlAnswer::Refused(Refusal::Invalid { .. })),
            "Records trailing bytes on {req:?} must refuse Invalid, got {ans:?}"
        );
    }
    r2_send_raw(
        &mut sr,
        &postcard::to_allocvec(&SqlRequest::Read(st("SELECT COUNT(*) FROM rec_sw", vec![])))
            .unwrap(),
    );
    assert_eq!(
        table_of(r2_read_answer(&mut sr)).rows,
        [[Value::Integer(0)]]
    );
    drop(sr);
    let _ = dr.shutdown();
}

/// W4-B3 R2 regression (V1 #1, `CLAUDE.md §2`): pipelined `ExecRead` bursts (`run_read_burst`
/// AMAC + alternating prepared statements) and `SqlEngine::Records` `ExecRead` pipelines enforce
/// the shared `batch_until` deadline with `Refusal::Timeout`.
#[test]
fn r2_v1_pipelined_exec_read_burst_and_records_enforce_shared_deadline() {
    use amphora::serve::SqlPipe as _;

    // Part 1: SqlEngine::Sqlite run_read_burst (AMAC + alternating ExecRead).
    // Uses <= 8192 pre-encoded frames (~98 KiB, single TCP read) on a raw socket with a tight
    // 15ms deadline so wire timing excludes client postcard serde and never TCP-splits in debug.
    {
        use std::io::Read as _;

        const DEADLINE: Duration = Duration::from_millis(15);
        let dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::start_versioned(ServerSpec {
            deadline: DEADLINE,
            cores: Some(2),
            ..spec(dir.path())
        })
        .unwrap();
        {
            let raw = daemon.sqlite().connect().unwrap();
            raw.execute("CREATE TABLE big_dl (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
                .unwrap();
            raw.execute("BEGIN").unwrap();
            for i in 1..=256i64 {
                raw.execute(format!(
                    "INSERT INTO big_dl (id, v) VALUES ({i}, 'val-{i:060}')"
                ))
                .unwrap();
            }
            raw.execute("COMMIT").unwrap();
        }
        let mut s = r2_open_raw_q_tcp(daemon.native_addr().unwrap(), SECRET);
        r2_send_raw(
            &mut s,
            &postcard::to_allocvec(&SqlRequest::Hello {
                oldest: 1,
                newest: amphora::serve::SQL_VERSION,
            })
            .unwrap(),
        );
        assert!(matches!(
            r2_read_answer(&mut s),
            SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
        ));
        let prepare_raw = |s: &mut std::net::TcpStream, sql: &str| -> u32 {
            r2_send_raw(
                s,
                &postcard::to_allocvec(&SqlRequest::Prepare {
                    sql: sql.to_owned(),
                })
                .unwrap(),
            );
            match r2_read_answer(s) {
                SqlAnswer::Prepared { id, .. } => id,
                other => panic!("prepare {sql}: {other:?}"),
            }
        };
        let sel = prepare_raw(&mut s, "SELECT v FROM big_dl WHERE id = ?1");
        let sel2 = prepare_raw(&mut s, "SELECT id, v FROM big_dl WHERE id = ?1");
        // Pure read-only recursive CTE avoids disk F_FULLFSYNC timeouts under the 15ms deadline.
        let slow_sel = prepare_raw(
            &mut s,
            "SELECT count(*) FROM (\
             WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?1) \
             SELECT x FROM c)",
        );

        let read_raw_frame = |s: &mut std::net::TcpStream| -> Vec<u8> {
            let mut lb = [0u8; 4];
            s.read_exact(&mut lb).unwrap();
            let mut body = vec![0u8; u32::from_le_bytes(lb) as usize];
            s.read_exact(&mut body).unwrap();
            body
        };

        let mut k: i64 = 500;
        for _ in 0..64 {
            let payload = postcard::to_allocvec(&SqlRequest::ExecRead {
                id: slow_sel,
                params: vec![Value::Integer(k)],
            })
            .unwrap();
            let t0 = std::time::Instant::now();
            r2_send_raw(&mut s, &payload);
            let ans = r2_read_answer(&mut s);
            let dt = t0.elapsed();
            match ans {
                SqlAnswer::Tables(_)
                    if dt >= Duration::from_millis(8) && dt <= Duration::from_millis(12) =>
                {
                    break;
                }
                SqlAnswer::Tables(_) if dt < Duration::from_millis(8) => k = (k * 3) / 2 + 100,
                SqlAnswer::Tables(_) => k = (k * 3) / 4,
                _ => {
                    k /= 2;
                    assert!(k >= 20, "calibration failed");
                }
            }
        }

        // Warm FrameReader to >= 100 KiB so <= 8192 frames (~98 KiB) arrive in one TCP read.
        const BURST_FRAMES: usize = 8192;
        let warm_one = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: sel,
            params: vec![Value::Integer(999_999)],
        })
        .unwrap();
        let mut warm_pipe = Vec::with_capacity(BURST_FRAMES * (warm_one.len() + 4));
        for _ in 0..BURST_FRAMES {
            warm_pipe.extend_from_slice(&u32::try_from(warm_one.len()).unwrap().to_le_bytes());
            warm_pipe.extend_from_slice(&warm_one);
        }
        for _ in 0..4 {
            s.write_all(&warm_pipe).unwrap();
            s.flush().unwrap();
            for _ in 0..BURST_FRAMES {
                let _ = read_raw_frame(&mut s);
            }
        }

        // Case 1A: 1 calibrated slow read + 8191 homogeneous AMAC ExecRead (~98 KiB, 1 TCP read).
        let mut pipe_a = Vec::with_capacity(BURST_FRAMES * 16);
        let slow_frame = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: slow_sel,
            params: vec![Value::Integer(k)],
        })
        .unwrap();
        pipe_a.extend_from_slice(&u32::try_from(slow_frame.len()).unwrap().to_le_bytes());
        pipe_a.extend_from_slice(&slow_frame);
        for i in 0..(BURST_FRAMES - 1) {
            let f = postcard::to_allocvec(&SqlRequest::ExecRead {
                id: sel,
                params: vec![Value::Integer((i64::try_from(i).unwrap() % 256) + 1)],
            })
            .unwrap();
            pipe_a.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            pipe_a.extend_from_slice(&f);
        }
        let t0 = std::time::Instant::now();
        s.write_all(&pipe_a).unwrap();
        s.flush().unwrap();
        let mut raw_replies = Vec::with_capacity(BURST_FRAMES);
        for _ in 0..BURST_FRAMES {
            raw_replies.push(read_raw_frame(&mut s));
        }
        let dt = t0.elapsed();
        let timeouts = raw_replies
            .iter()
            .filter(|body| {
                matches!(
                    postcard::from_bytes::<SqlAnswer>(body).unwrap(),
                    SqlAnswer::Refused(Refusal::Timeout)
                )
            })
            .count();
        assert!(
            timeouts >= 1 || dt <= DEADLINE.saturating_mul(2),
            "AMAC ExecRead burst bypassed deadline: elapsed={}ms, timeouts={timeouts}",
            dt.as_millis()
        );

        // Case 1B: 1 calibrated slow read + 8191 alternating ExecRead (~98 KiB, 1 TCP read).
        let mut pipe_b = Vec::with_capacity(BURST_FRAMES * 16);
        pipe_b.extend_from_slice(&u32::try_from(slow_frame.len()).unwrap().to_le_bytes());
        pipe_b.extend_from_slice(&slow_frame);
        for i in 0..(BURST_FRAMES - 1) {
            let f = postcard::to_allocvec(&SqlRequest::ExecRead {
                id: if i % 2 == 0 { sel } else { sel2 },
                params: vec![Value::Integer((i64::try_from(i).unwrap() % 256) + 1)],
            })
            .unwrap();
            pipe_b.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            pipe_b.extend_from_slice(&f);
        }
        let t0 = std::time::Instant::now();
        s.write_all(&pipe_b).unwrap();
        s.flush().unwrap();
        raw_replies.clear();
        for _ in 0..BURST_FRAMES {
            raw_replies.push(read_raw_frame(&mut s));
        }
        let dt = t0.elapsed();
        let timeouts = raw_replies
            .iter()
            .filter(|body| {
                matches!(
                    postcard::from_bytes::<SqlAnswer>(body).unwrap(),
                    SqlAnswer::Refused(Refusal::Timeout)
                )
            })
            .count();
        assert!(
            timeouts >= 1 || dt <= DEADLINE.saturating_mul(2),
            "alternating ExecRead burst bypassed deadline: elapsed={}ms, timeouts={timeouts}",
            dt.as_millis()
        );
    }

    // Part 2: SqlEngine::Records ExecRead pipeline shares batch_until.
    {
        const DEADLINE: Duration = Duration::from_millis(120);
        let dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::start(ServerSpec {
            deadline: DEADLINE,
            cores: Some(2),
            ..spec(dir.path())
        })
        .unwrap();
        let mut c = SqlClient::connect(
            &daemon.native_addr().unwrap().to_string(),
            &Keys::plain(SECRET.to_vec()),
            Duration::from_secs(30),
        )
        .unwrap();
        let (sel, _) = c
            .prepare(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?1) \
                 SELECT count(*) FROM c",
            )
            .unwrap();
        let mut k: i64 = 10_000;
        let mut hits = 0u8;
        loop {
            let t0 = std::time::Instant::now();
            let ans = c
                .ask(&SqlRequest::ExecRead {
                    id: sel,
                    params: vec![Value::Integer(k)],
                })
                .unwrap();
            let dt = t0.elapsed();
            match ans {
                SqlAnswer::Tables(_)
                    if dt >= Duration::from_millis(45) && dt <= Duration::from_millis(85) =>
                {
                    hits += 1;
                    if hits >= 2 {
                        break;
                    }
                }
                SqlAnswer::Tables(_) if dt < Duration::from_millis(45) => {
                    hits = 0;
                    k *= 2;
                }
                SqlAnswer::Tables(_) => {
                    hits = 0;
                    k = (k * 2) / 3;
                }
                _ => {
                    hits = 0;
                    k /= 2;
                    assert!(k >= 100);
                }
            }
        }
        for _ in 0..3 {
            let warm: Vec<SqlRequest> = (0..16)
                .map(|_| SqlRequest::ExecRead {
                    id: sel,
                    params: vec![Value::Integer(1)],
                })
                .collect();
            let _ = c.pipeline(&warm).unwrap();
        }
        let reqs: Vec<SqlRequest> = (0..8)
            .map(|_| SqlRequest::ExecRead {
                id: sel,
                params: vec![Value::Integer(k)],
            })
            .collect();
        let ans = c.pipeline(&reqs).unwrap();
        let timeouts = ans
            .iter()
            .filter(|a| matches!(a, SqlAnswer::Refused(Refusal::Timeout)))
            .count();
        assert!(
            timeouts >= 1,
            "Records ExecRead pipeline must enforce shared batch_until, got timeouts={timeouts}"
        );
    }
}

/// W4-B3 R2 regression (V1 #2, `CLAUDE.md §2`): hoisted fast-read decline state keeps active-escrow
/// `ExecRead` pipelines linear O(N) instead of O(N^2) rescanning on every frame.
#[test]
fn r2_v1_active_escrow_exec_read_pipeline_scales_linearly() {
    use amphora::serve::SqlPipe as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start_versioned(ServerSpec {
        deadline: Duration::from_secs(30),
        cores: Some(2),
        ..spec(dir.path())
    })
    .unwrap();
    let raw0 = daemon.sqlite().connect().unwrap();
    let storage = raw0.versioned_storage().unwrap();
    raw0.execute("CREATE TABLE esc_r2 (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
        .unwrap();
    raw0.execute(
        "INSERT INTO esc_r2 (id, bal) VALUES (1, 1000000), (2, 1000000), (3, 1000000), (4, 1000000)",
    )
    .unwrap();
    drop(raw0);

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let conn = daemon.sqlite().connect().unwrap();
        let stop = Arc::clone(&stop);
        let st_ref = Arc::clone(&storage);
        handles.push(std::thread::spawn(move || {
            let mut stmt = conn
                .prepare("UPDATE esc_r2 SET bal = bal + 1 WHERE id = 1")
                .unwrap();
            while !stop.load(Ordering::Relaxed) {
                let _ = stmt.reset();
                let _ = stmt.step();
                if st_ref.escrow_direct_hits() >= 5 {
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
            }
        }));
    }
    let wait_until = std::time::Instant::now() + Duration::from_secs(10);
    while storage.escrow_direct_hits() < 5 && std::time::Instant::now() < wait_until {
        std::thread::yield_now();
    }
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    assert!(
        storage.escrow_direct_hits() > 0,
        "non-vacuity: escrow must be active on esc_r2"
    );

    let mut c = SqlClient::connect(
        &daemon.native_addr().unwrap().to_string(),
        &Keys::plain(SECRET.to_vec()),
        Duration::from_secs(30),
    )
    .unwrap();
    let (q_esc, _) = c.prepare("SELECT bal FROM esc_r2 WHERE id = ?1").unwrap();
    for _ in 0..10 {
        let warm: Vec<SqlRequest> = (0..4096i64)
            .map(|i| SqlRequest::ExecRead {
                id: q_esc,
                params: vec![Value::Integer((i % 4) + 1)],
            })
            .collect();
        let _ = c.pipeline(&warm).unwrap();
    }

    let run_n = |c: &mut SqlClient, n: usize| -> (f64, f64) {
        let reqs: Vec<SqlRequest> = (0..n)
            .map(|i| SqlRequest::ExecRead {
                id: q_esc,
                params: vec![Value::Integer((i64::try_from(i).unwrap() % 4) + 1)],
            })
            .collect();
        let t0 = std::time::Instant::now();
        let ans = c.pipeline(&reqs).unwrap();
        let dt = t0.elapsed();
        assert_eq!(ans.len(), n);
        for a in ans {
            assert_eq!(table_of(a).rows.len(), 1);
        }
        let ms = dt.as_secs_f64() * 1000.0;
        (ms, ms * 1000.0 / (n as f64))
    };

    let (_, us_500) = run_n(&mut c, 500);
    let (ms_4000, us_4000) = run_n(&mut c, 4000);
    let ratio = us_4000 / us_500.max(0.1);
    assert!(
        !(ratio > 2.5 && ms_4000 > 300.0),
        "active-escrow ExecRead pipeline scaled quadratically: ratio={ratio:.2}x, ms_4000={ms_4000:.1}ms"
    );
}

/// W4-B3 R3 regressions (`CLAUDE.md §2`, `AC-MB.1.2`):
/// 1) `run_read_burst` / `next_burst_read` release each completed `ReadReq::Sql` frame before the
///    next decode and before `finish_burst_fallback` (no O(N) `Use::Queues` accumulation across
///    48x32 KiB pipelined reads followed by a 1.28 MiB read).
/// 2) `params_scratch` releases drained or cleared `Value::Blob`/`Value::Text` payload charges
///    immediately across `ExecRead`, early-error `ExecRead`, and `ExecWrite` before subsequent
///    `ExecReadBatch` frames in the same burst.
/// 3) `decode_prepared_batch` charges exact `Value::Blob` / `Value::Text` payload bytes before
///    allocating (refusing `4 MiB + 1 B` under `6 MiB` headroom with `size <= 4 MiB + 256 B`,
///    zero 2x `Vec<u8>` doubling overshoot, and exact `0` `Use::Queues` held afterward).
#[test]
fn r3_burst_charge_releases_sql_and_params_blobs_and_batch_charges_blobs_pre_alloc() {
    use amphora::memory::{Budget, Reading, Readings, Use};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    struct FedLimit(Arc<AtomicU64>);
    impl Readings for FedLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::SeqCst)),
                resident: Some(0),
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(AtomicU64::new(1 << 40));
    let budget = Budget::new(Box::new(FedLimit(Arc::clone(&limit))));
    let daemon = Daemon::start_versioned(ServerSpec {
        budget: Some(Arc::clone(&budget)),
        cores: Some(2),
        ..spec(dir.path())
    })
    .unwrap();
    let addr = daemon.native_addr().unwrap();

    {
        let mut setup = tcp(&daemon);
        let mut stmts = vec![
            st(
                "CREATE TABLE pt_r3 (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
                vec![],
            ),
            st("INSERT INTO pt_r3 (id, v) VALUES (1, 'ok')", vec![]),
            st(
                "CREATE TABLE big_r3 (id INTEGER PRIMARY KEY, v BLOB NOT NULL)",
                vec![],
            ),
            st(
                "CREATE TABLE wr_r3 (id INTEGER PRIMARY KEY, v BLOB NOT NULL)",
                vec![],
            ),
        ];
        for id in 1..=20i64 {
            stmts.push(st(
                "INSERT INTO big_r3 (id, v) VALUES (?1, ?2)",
                vec![Value::Integer(id), Value::Blob(vec![7u8; 64 << 10])],
            ));
        }
        setup.write(stmts).unwrap();
    }
    let wait_idle = |budget: &Budget| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while budget.held(Use::Sessions) != 0 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
    };
    wait_idle(&budget);

    // 1) Case A: 48x32 KiB SqlRequest::Read + 1.28 MiB fallback Read under 1.75 MiB headroom.
    {
        limit.store(1 << 40, Ordering::SeqCst);
        let mut s = r2_open_raw_q_tcp(addr, SECRET);
        r2_send_raw(
            &mut s,
            &postcard::to_allocvec(&SqlRequest::Hello {
                oldest: 1,
                newest: amphora::serve::SQL_VERSION,
            })
            .unwrap(),
        );
        assert!(matches!(
            r2_read_answer(&mut s),
            SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
        ));
        let warm_big = postcard::to_allocvec(&SqlRequest::Read(st(
            "SELECT 1",
            vec![Value::Blob(vec![0u8; 130 << 10])],
        )))
        .unwrap();
        for _ in 0..2 {
            r2_send_raw(&mut s, &warm_big);
            assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        }
        let mut pt_params = Vec::with_capacity(1000);
        pt_params.push(Value::Integer(1));
        pt_params.extend(std::iter::repeat_n(Value::Null, 999));
        let pt_frame = postcard::to_allocvec(&SqlRequest::Read(st(
            "SELECT v FROM pt_r3 WHERE id = ?1",
            pt_params,
        )))
        .unwrap();
        let big_frame = postcard::to_allocvec(&SqlRequest::Read(st(
            "SELECT v FROM big_r3 ORDER BY id",
            vec![],
        )))
        .unwrap();
        r2_send_raw(&mut s, &pt_frame);
        assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));

        let n = 48usize;
        let mut pipe = Vec::with_capacity(n * (pt_frame.len() + 4) + big_frame.len() + 4);
        for _ in 0..n {
            pipe.extend_from_slice(&u32::try_from(pt_frame.len()).unwrap().to_le_bytes());
            pipe.extend_from_slice(&pt_frame);
        }
        pipe.extend_from_slice(&u32::try_from(big_frame.len()).unwrap().to_le_bytes());
        pipe.extend_from_slice(&big_frame);

        let peak_q = Arc::new(AtomicU64::new(0));
        let stop_poll = Arc::new(AtomicBool::new(false));
        let b_poll = Arc::clone(&budget);
        let pq = Arc::clone(&peak_q);
        let sp = Arc::clone(&stop_poll);
        let poller = std::thread::spawn(move || {
            while !sp.load(Ordering::Relaxed) {
                pq.fetch_max(b_poll.held(Use::Queues), Ordering::Relaxed);
                std::hint::spin_loop();
            }
        });

        let headroom: u64 = 1_750_000;
        limit.store(held_total(&budget) + headroom, Ordering::SeqCst);
        s.write_all(&pipe).unwrap();
        s.flush().unwrap();
        for i in 0..n {
            let ans = r2_read_answer(&mut s);
            assert!(
                matches!(ans, SqlAnswer::Tables(_)),
                "Case A frame {i} failed: {ans:?}"
            );
        }
        let big_ans = r2_read_answer(&mut s);
        stop_poll.store(true, Ordering::Relaxed);
        poller.join().unwrap();
        assert!(
            matches!(&big_ans, SqlAnswer::Tables(ts) if ts.len() == 1 && ts[0].rows.len() == 20),
            "Case A Frame 49 must succeed inside 1.75 MiB headroom, got {big_ans:?}"
        );
        let peak = peak_q.load(Ordering::Relaxed);
        assert!(
            peak <= 128 * 1024,
            "Case A peak Use::Queues must stay <= 128 KiB (single live ReadReq::Sql), got {peak}"
        );
        limit.store(1 << 40, Ordering::SeqCst);
        drop(s);
        wait_idle(&budget);
    }

    // 2) Case B: ExecRead(64 KiB blob) -> ExecRead([]) -> ExecReadBatch(32x1000), plus
    //    early-error ExecRead(unknown_id, 64 KiB blob) and ExecWrite(64 KiB blob).
    {
        limit.store(1 << 40, Ordering::SeqCst);
        let mut s = r2_open_raw_q_tcp(addr, SECRET);
        r2_send_raw(
            &mut s,
            &postcard::to_allocvec(&SqlRequest::Hello {
                oldest: 1,
                newest: amphora::serve::SQL_VERSION,
            })
            .unwrap(),
        );
        assert!(matches!(
            r2_read_answer(&mut s),
            SqlAnswer::Agreed(amphora::serve::SQL_VERSION)
        ));
        let prepare_raw = |s: &mut std::net::TcpStream, sql: &str| -> u32 {
            r2_send_raw(
                s,
                &postcard::to_allocvec(&SqlRequest::Prepare {
                    sql: sql.to_owned(),
                })
                .unwrap(),
            );
            match r2_read_answer(s) {
                SqlAnswer::Prepared { id, .. } => id,
                other => panic!("prepare {sql}: {other:?}"),
            }
        };
        let sel_one = prepare_raw(&mut s, "SELECT 1");
        let upd_wr = prepare_raw(&mut s, "UPDATE wr_r3 SET v = ?2 WHERE id = ?1");
        let ins_wr = prepare_raw(&mut s, "INSERT INTO wr_r3 (id, v) VALUES (?1, ?2)");

        let warm_req = postcard::to_allocvec(&SqlRequest::Read(st(
            "SELECT 1",
            vec![Value::Blob(vec![0u8; 130 << 10])],
        )))
        .unwrap();
        for _ in 0..2 {
            r2_send_raw(&mut s, &warm_req);
            assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        }

        let f_blob_read = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: sel_one,
            params: vec![Value::Blob(vec![1u8; 64 << 10])],
        })
        .unwrap();
        let f_empty_read = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: sel_one,
            params: vec![],
        })
        .unwrap();
        let f_bad_id_blob = postcard::to_allocvec(&SqlRequest::ExecRead {
            id: u32::MAX,
            params: vec![Value::Blob(vec![2u8; 64 << 10])],
        })
        .unwrap();
        let f_blob_write = postcard::to_allocvec(&SqlRequest::ExecWrite {
            id: upd_wr,
            params: vec![Value::Integer(-1), Value::Blob(vec![3u8; 64 << 10])],
        })
        .unwrap();
        let f_batch = r2_build_null_batch(8, sel_one, 32, 1000, &[]);
        let headroom: u64 = 1_060_000;

        // 2a: ExecRead(64 KiB blob) -> ExecRead([]) -> ExecReadBatch(32x1000).
        let mut pipe = Vec::new();
        for f in [&f_blob_read, &f_empty_read, &f_batch] {
            pipe.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            pipe.extend_from_slice(f);
        }
        limit.store(held_total(&budget) + headroom, Ordering::SeqCst);
        s.write_all(&pipe).unwrap();
        s.flush().unwrap();
        assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        let a3 = r2_read_answer(&mut s);
        assert!(
            matches!(&a3, SqlAnswer::Batch(v) if v.len() == 32),
            "Case B2a ExecReadBatch must succeed after dropped ExecRead blob, got {a3:?}"
        );

        // 2b: Early-error ExecRead(unknown_id, 64 KiB blob) -> ExecReadBatch(32x1000).
        limit.store(1 << 40, Ordering::SeqCst);
        for _ in 0..2 {
            r2_send_raw(&mut s, &warm_req);
            assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        }
        pipe.clear();
        for f in [&f_bad_id_blob, &f_batch] {
            pipe.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            pipe.extend_from_slice(f);
        }
        limit.store(held_total(&budget) + headroom, Ordering::SeqCst);
        s.write_all(&pipe).unwrap();
        s.flush().unwrap();
        assert!(matches!(
            r2_read_answer(&mut s),
            SqlAnswer::Refused(Refusal::Invalid { .. })
        ));
        let b2 = r2_read_answer(&mut s);
        assert!(
            matches!(&b2, SqlAnswer::Batch(v) if v.len() == 32),
            "Case B2b ExecReadBatch must succeed after early-error ExecRead blob, got {b2:?}"
        );

        // 2c: ExecWrite(64 KiB blob) -> ExecReadBatch(32x1000).
        limit.store(1 << 40, Ordering::SeqCst);
        for _ in 0..2 {
            r2_send_raw(&mut s, &warm_req);
            assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        }
        pipe.clear();
        for f in [&f_blob_write, &f_batch] {
            pipe.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            pipe.extend_from_slice(f);
        }
        limit.store(held_total(&budget) + headroom, Ordering::SeqCst);
        s.write_all(&pipe).unwrap();
        s.flush().unwrap();
        assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
        let c2 = r2_read_answer(&mut s);
        assert!(
            matches!(&c2, SqlAnswer::Batch(v) if v.len() == 32),
            "Case B2c ExecReadBatch must succeed after ExecWrite blob, got {c2:?}"
        );
        limit.store(1 << 40, Ordering::SeqCst);

        // 3) Blocker 2: 4 MiB + 1 B Value::Blob and Value::Text refused pre-alloc under 6 MiB.
        let blob_len = (4 << 20) + 1;
        for (label, req) in [
            (
                "ExecReadBatch Blob",
                SqlRequest::ExecReadBatch {
                    id: sel_one,
                    batch: vec![vec![Value::Blob(vec![0xab; blob_len])]],
                },
            ),
            (
                "ExecReadBatch Text",
                SqlRequest::ExecReadBatch {
                    id: sel_one,
                    batch: vec![vec![Value::Text("x".repeat(blob_len))]],
                },
            ),
            (
                "ExecWriteBatch Blob",
                SqlRequest::ExecWriteBatch {
                    id: ins_wr,
                    batch: vec![vec![Value::Integer(2), Value::Blob(vec![0xcd; blob_len])]],
                },
            ),
        ] {
            // Settle FrameReader back down to tiny idle capacity before each 4 MiB test so 6 MiB
            // headroom covers the 4 MiB wire frame (~2 MiB free) and refuses pre-allocation.
            limit.store(1 << 40, Ordering::SeqCst);
            for _ in 0..2 {
                r2_send_raw(&mut s, &f_empty_read);
                assert!(matches!(r2_read_answer(&mut s), SqlAnswer::Tables(_)));
            }
            let payload = postcard::to_allocvec(&req).unwrap();
            limit.store(held_total(&budget) + (6 << 20), Ordering::SeqCst);
            r2_send_raw(&mut s, &payload);
            let ans = r2_read_answer(&mut s);
            match ans {
                SqlAnswer::Refused(Refusal::TooLarge { size, limit, .. }) => {
                    assert!(
                        size <= blob_len + 256,
                        "{label}: expected exact pre-alloc charge <= {}, got size={size} (limit={limit})",
                        blob_len + 256
                    );
                }
                other => panic!("{label}: expected TooLarge, got {other:?}"),
            }
            assert_eq!(
                budget.held(Use::Queues),
                0,
                "{label}: Use::Queues must refund to 0 after refusal"
            );
            limit.store(1 << 40, Ordering::SeqCst);
        }

        drop(s);
        wait_idle(&budget);
    }
    assert_eq!(budget.held(Use::Queues), 0);
}
