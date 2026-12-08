//! S1b generation-bound `DurableFence { gen_id, ts }` adapter integration suite
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.4, §2 S1b):
//! Verifies BOTH wire + daemon adapters (`postgres::execute::Executor` wrapped by
//! `daemon.rs::ObservedStatements`, AND `sqlite_wire::SqliteVersionedDb` wrapped by
//! `daemon.rs::SqlEngine`) settle pending fenced replies cleanly across `Storage::install_snapshot()`
//! even when the replacement generation has BOTH an **equal `schema_cookie`** AND a **lower
//! replacement clock** (`ts_new < ts_old`), while pre-install snapshots finish undisturbed.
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

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use amphora::daemon::{ClusterMode, Daemon, LocalEndpoint, PgTlsMode, ServerSpec};
use amphora::postgres::execute::{self, Executor};
use amphora::postgres::session::Statements;
use amphora::postgres::wire::PgError;
use amphora::serve::{Keys, SqlClient};
use amphora::sqlite_wire::SqliteVersionedDb;
use amphora_api::{Statement, Value as WireValue};
use amphora_engine::storage::versioned::switch::DurableFence;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, IO, OpenOptions, PlatformIO, PostgresDialect,
    SqliteDialect,
};

struct FlagWaker(std::sync::atomic::AtomicBool);

impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

fn build_sqlite_snapshot(dir: &std::path::Path, name: &str, val: &str) -> (Vec<u8>, u32) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new())
        .with_versioned_storage();
    let db = Database::open(io, dir.join(name).to_str().unwrap(), opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute(format!("INSERT INTO kv VALUES (1, '{val}')"))
        .unwrap();
    let storage = conn.versioned_storage().unwrap();
    let cookie = storage.schema_cookie();
    let mut out = Vec::new();
    storage.write_snapshot(&mut out).unwrap();
    (out, cookie)
}

fn build_postgres_snapshot(dir: &std::path::Path, name: &str, val: &str) -> (Vec<u8>, u32) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
        .db_opts(DatabaseOpts::new())
        .with_versioned_storage();
    let db = Database::open(io, dir.join(name).to_str().unwrap(), opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute(format!("INSERT INTO kv VALUES (1, '{val}')"))
        .unwrap();
    let storage = conn.versioned_storage().unwrap();
    let cookie = storage.schema_cookie();
    let mut out = Vec::new();
    storage.write_snapshot(&mut out).unwrap();
    (out, cookie)
}

fn query_text(conn: &Arc<Connection>, sql: &str) -> String {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|r| {
        rows.push(r.get_values().cloned().collect::<Vec<_>>());
        Ok(())
    })
    .unwrap();
    match rows[0][0] {
        amphora_engine::Value::Text(ref t) => t.as_str().to_owned(),
        ref other => panic!("expected text, got {other:?}"),
    }
}

#[test]
fn sqlite_wire_durable_fence_settles_across_install_snapshot_with_equal_cookie_and_lower_clock() {
    let dir = tempfile::tempdir().unwrap();
    let budget = amphora::memory::process();
    let (snap1, cookie1) = build_sqlite_snapshot(dir.path(), "snap1.db", "gen1-sqlite");
    let (snap2, cookie2) = build_sqlite_snapshot(dir.path(), "snap2.db", "gen2-sqlite");
    assert_eq!(cookie1, cookie2, "snapshots must share equal schema_cookie");

    let db = SqliteVersionedDb::open(&dir.path().join("live_sqlite.db"), budget).unwrap();
    let writer = db.connect().unwrap();
    let idle = db.connect().unwrap();
    let reader = db.connect().unwrap();
    let storage = writer.versioned_storage().unwrap();

    // Install gen-1 and push its clock high (> 50 deferred commits without flushing).
    storage.install_snapshot(&snap1[..], None, None).unwrap();
    assert_eq!(
        query_text(&idle, "SELECT v FROM kv WHERE k = 1"),
        "gen1-sqlite"
    );

    writer.set_versioned_deferred_sync(true);
    for i in 2..=60 {
        writer
            .execute(format!("INSERT INTO kv VALUES ({i}, 'row-{i}')"))
            .unwrap();
    }
    let old_fence = writer.last_versioned_commit_fence();
    assert_eq!(old_fence.gen_id, 1);
    assert!(old_fence.ts >= 50);
    assert!(
        storage.durable_fence() < old_fence,
        "deferred writes must still be pending durability"
    );

    let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let already = storage
        .register_durable_waker_fence(old_fence, &waker)
        .unwrap();
    assert!(
        !already,
        "old_fence must be pending before install_snapshot"
    );

    // Pin a pre-install snapshot on gen-1, install gen-2 with equal schema_cookie & lower clock.
    let pre_install_val = reader
        .with_read_only_snap(|rc| {
            let (gen2, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
            assert_eq!(gen2, 2);
            let new_durable = storage.durable_fence();
            assert_eq!(new_durable.gen_id, 2);
            assert!(
                new_durable.ts < old_fence.ts,
                "replacement clock ({}) must be strictly lower than old_fence.ts ({})",
                new_durable.ts,
                old_fence.ts
            );
            assert!(
                new_durable >= old_fence,
                "DurableFence lexicographic order must satisfy (2, low) > (1, high)"
            );
            Ok(query_text(rc, "SELECT v FROM kv WHERE k = 1"))
        })
        .unwrap();
    assert_eq!(
        pre_install_val, "gen1-sqlite",
        "pre-install snapshot must finish reading gen-1 undisturbed"
    );

    assert!(
        flag.0.load(std::sync::atomic::Ordering::SeqCst),
        "install_snapshot must wake durability wakers parked on superseded gen-1"
    );
    assert!(
        storage
            .register_durable_waker_fence(old_fence, &waker)
            .unwrap(),
        "superseded gen-1 fence must resolve immediately as durable"
    );
    storage.wait_durable_fence(old_fence).unwrap();

    assert_eq!(
        query_text(&idle, "SELECT v FROM kv WHERE k = 1"),
        "gen2-sqlite"
    );
}

#[test]
fn pg_wire_executor_fence_settles_across_install_with_equal_cookie_and_lower_clock() {
    let dir = tempfile::tempdir().unwrap();
    let (snap1, cookie1) = build_postgres_snapshot(dir.path(), "pg_snap1.db", "gen1-pg");
    let (snap2, cookie2) = build_postgres_snapshot(dir.path(), "pg_snap2.db", "gen2-pg");
    assert_eq!(
        cookie1, cookie2,
        "PG snapshots must share equal schema_cookie"
    );

    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
        .db_opts(DatabaseOpts::new())
        .with_versioned_storage();
    let db = Database::open(io, dir.path().join("live_pg.db").to_str().unwrap(), opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    let pre_reader = db.connect(ConnectOpts::new()).unwrap();
    let storage = conn.versioned_storage().unwrap();

    storage.install_snapshot(&snap1[..], None, None).unwrap();

    // Construct the real PostgreSQL wire Executor (wrapped by daemon.rs::ObservedStatements).
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let mut exec = Executor::new(
        Arc::clone(&conn),
        "ada",
        zone,
        Box::new(execute::system_clock),
    );
    let mut out = Vec::new();
    exec.simple_query("SELECT v FROM kv WHERE k = 1", &mut out)
        .unwrap();
    assert!(
        out.windows(b"gen1-pg".len()).any(|w| w == b"gen1-pg"),
        "initial PG query must see gen1-pg"
    );

    // Push 60 deferred commits on gen-1 so gen-1 ts >> gen-2 ts and flusher lags behind.
    let mark = exec.mark();
    let deferred_conn = db.connect(ConnectOpts::new()).unwrap();
    deferred_conn.set_versioned_deferred_sync(true);
    for i in 2..=60 {
        deferred_conn
            .execute(format!("INSERT INTO kv VALUES ({i}, 'pg-{i}')"))
            .unwrap();
    }
    let old_fence: DurableFence = deferred_conn.last_versioned_commit_fence();
    assert_eq!(old_fence.gen_id, 1);
    assert!(old_fence.ts >= 50);
    assert!(exec.durable() < old_fence);
    assert!(mark < old_fence);

    // Park a pending `exec.poll_durable(old_fence, cx)` waker on the superseded generation.
    let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    assert!(
        matches!(exec.poll_durable(old_fence, &mut cx), Poll::Pending),
        "poll_durable must park while gen-1 flush is pending"
    );

    // Pin a pre-install snapshot on gen-1 and install gen-2 with equal schema_cookie & lower clock.
    let pre_val = pre_reader
        .with_read_only_snap(|rc| {
            let (gen2, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
            assert_eq!(gen2, 2);
            assert!(storage.durable_fence().ts < old_fence.ts);
            assert!(exec.durable() >= old_fence);
            Ok(query_text(rc, "SELECT v FROM kv WHERE k = 1"))
        })
        .unwrap();
    assert_eq!(pre_val, "gen1-pg");

    assert!(
        flag.0.load(std::sync::atomic::Ordering::SeqCst),
        "install_snapshot must wake parked PG poll_durable waker"
    );
    let settled: Poll<Result<(), PgError>> = exec.poll_durable(old_fence, &mut cx);
    assert!(
        matches!(settled, Poll::Ready(Ok(()))),
        "superseded gen-1 PG fence must resolve Ready(Ok(())), got {settled:?}"
    );

    // Idle PG Executor seamlessly refreshes across equal schema_cookie and sees gen2-pg.
    out.clear();
    exec.simple_query("SELECT v FROM kv WHERE k = 1", &mut out)
        .unwrap();
    assert!(
        out.windows(b"gen2-pg".len()).any(|w| w == b"gen2-pg"),
        "post-install PG query on existing idle Executor must refresh and see gen2-pg"
    );
}

#[test]
fn daemon_native_sqlite_sqlengine_adapter_serves_generation_fenced_writes() {
    let dir = tempfile::tempdir().unwrap();
    let secret = b"0123456789abcdef0123456789abcdef-s1b-fence-secret";
    let spec = ServerSpec {
        data_dir: dir.path().to_path_buf(),
        pg_listen: None,
        native_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        local_owner: Some(LocalEndpoint {
            path: dir.path().join("amphora.sock"),
        }),
        metrics_listen: None,
        cluster: ClusterMode::SingleVoterLocal,
        tls: None,
        pg_tls_mode: PgTlsMode::Require,
        pg_roles: None,
        session_budget_override: None,
        cluster_secret: Some(secret.to_vec()),
        deadline: Duration::from_secs(10),
        cores: Some(2),
        install_signals: false,
        budget: None,
    };
    let daemon = Daemon::start_versioned(spec).unwrap();
    let addr = daemon.native_addr().unwrap().to_string();
    let keys = Keys::plain(secret.to_vec());
    let mut client = SqlClient::connect(&addr, &keys, Duration::from_secs(10)).unwrap();
    client
        .write(vec![
            Statement {
                sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)".to_owned(),
                params: vec![],
            },
            Statement {
                sql: "INSERT INTO t VALUES (1, 'ok')".to_owned(),
                params: vec![],
            },
        ])
        .unwrap();
    let table = client
        .read(Statement {
            sql: "SELECT v FROM t WHERE id = 1".to_owned(),
            params: vec![],
        })
        .unwrap();
    assert_eq!(table.rows, vec![vec![WireValue::Text("ok".to_owned())]]);

    // Exercise live `Storage::install_snapshot()` with equal `schema_cookie` and strictly lower
    // replacement clock on the running daemon's `SqlEngine` + `FrameWriter` wire server.
    let (snap1, cookie1) = build_sqlite_snapshot(dir.path(), "daemon_s1.db", "gen1-daemon");
    let (snap2, cookie2) = build_sqlite_snapshot(dir.path(), "daemon_s2.db", "gen2-daemon");
    assert_eq!(cookie1, cookie2);
    let storage = daemon
        .sqlite()
        .connect()
        .unwrap()
        .versioned_storage()
        .unwrap();
    let (gen1, _) = storage.install_snapshot(&snap1[..], None, None).unwrap();
    assert_eq!(gen1, 1);
    let t1 = client
        .read(Statement {
            sql: "SELECT v FROM kv WHERE k = 1".to_owned(),
            params: vec![],
        })
        .unwrap();
    assert_eq!(
        t1.rows,
        vec![vec![WireValue::Text("gen1-daemon".to_owned())]]
    );

    // Advance gen-1's clock past 50 deferred commits, then swap to lower-clock gen-2 with equal
    // `schema_cookie`; verify `SqlClient` through `SqlEngine` + `FrameWriter` refreshes cleanly.
    let writer = daemon.sqlite().connect().unwrap();
    writer.set_versioned_deferred_sync(true);
    for i in 2..=60 {
        writer
            .execute(format!("INSERT INTO kv VALUES ({i}, 'd-{i}')"))
            .unwrap();
    }
    let old_fence = writer.last_versioned_commit_fence();
    assert!(old_fence.gen_id == 1 && old_fence.ts >= 50);
    let (gen2, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
    assert_eq!(gen2, 2);
    assert!(storage.durable_fence().ts < old_fence.ts);

    let t2 = client
        .read(Statement {
            sql: "SELECT v FROM kv WHERE k = 1".to_owned(),
            params: vec![],
        })
        .unwrap();
    assert_eq!(
        t2.rows,
        vec![vec![WireValue::Text("gen2-daemon".to_owned())]]
    );
    assert_eq!(daemon.lifecycle().in_flight(), 0);
    drop(client);
    daemon.shutdown().unwrap();
}
