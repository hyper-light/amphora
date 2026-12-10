//! Red-first behavioral verification for PG-BIG-3:
//! 1. First-class PostgreSQL 19 Unix domain socket transport (`.s.PGSQL.<port>` via
//!    `amphora::postgres::unix` and `Daemon::start_versioned_with_pg_unix`), real `psql` and
//!    prepared extended-protocol `SELECT`/`INSERT`/`UPDATE` + 64-op pipelining, clean shutdown
//!    unlinking, refusal to overwrite non-socket files, stale socket recovery, and live collision
//!    refusal (`#[cfg(unix)]`).
//! 2. Single-integer unique-index / PG `PRIMARY KEY` lookup exactness across sequential, offset,
//!    shuffled, negative, `i64::MIN`/`i64::MAX`, `NULL` keys, `INSERT`/`UPDATE` (including PK
//!    mutation)/`DELETE`/re-`INSERT`, concurrent writers, and DDL (`DROP INDEX`/`ALTER TABLE`)
//!    invalidation against an independent oracle (`AC-NS.2.1`, `T-PG.10.1`).
//! 3. 128B cache-line-aligned sharded `DaemonMetrics` & `Lifecycle::in_flight` concurrency and
//!    graceful drain wakeup exactness (`CLAUDE.md §10`).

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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use amphora::lifecycle::{Lifecycle, LifecycleState, Refused};
use amphora::memory::{Budget, Reading, Readings};
use amphora::metrics_http::{DaemonMetrics, MetricsContext, Protocol, render_metrics};
use amphora_engine::{
    ConnectOpts, Database as EngineDb, DatabaseOpts, IO, Numeric, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, Value, ValueRef,
};

#[cfg(unix)]
mod unix_pg_tests {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr};
    use std::os::unix::fs::FileTypeExt;
    use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::time::Duration;

    use amphora::daemon::{Daemon, ServerSpec};
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::scram;
    use amphora::postgres::unix::{pg_unix_socket_path, prepare_pg_unix_socket_path};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "uds-test-pass";

    fn pg_hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
        mac.update(data);
        mac.finalize().into_bytes().into()
    }

    fn pg_salted_password(password: &str, salt: &[u8], iterations: u32) -> [u8; 32] {
        let mut block = salt.to_vec();
        block.extend_from_slice(&1u32.to_be_bytes());
        let mut u = pg_hmac(password.as_bytes(), &block);
        let mut out = u;
        for _ in 1..iterations {
            u = pg_hmac(password.as_bytes(), &u);
            for (o, x) in out.iter_mut().zip(u) {
                *o ^= x;
            }
        }
        out
    }

    fn frontend(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut m = vec![tag];
        m.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
        m.extend_from_slice(body);
        m
    }

    fn startup_packet(user: &str) -> Vec<u8> {
        let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
        body.extend_from_slice(b"user\0");
        body.extend_from_slice(user.as_bytes());
        body.extend_from_slice(b"\0database\0");
        body.extend_from_slice(user.as_bytes());
        body.extend_from_slice(b"\0\0");
        let mut p = u32::try_from(body.len() + 4)
            .unwrap()
            .to_be_bytes()
            .to_vec();
        p.extend_from_slice(&body);
        p
    }

    fn parse_frame(name: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&i16::try_from(param_oids.len()).unwrap().to_be_bytes());
        for &oid in param_oids {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        frontend(b'P', &body)
    }

    fn bind_text_frame(portal: &str, stmt: &str, params: &[Option<&str>]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        // 0 parameter format codes (all text)
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
        for p in params {
            match p {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    body.extend_from_slice(&i32::try_from(s.len()).unwrap().to_be_bytes());
                    body.extend_from_slice(s.as_bytes());
                }
            }
        }
        // 0 result format codes (all text)
        body.extend_from_slice(&0i16.to_be_bytes());
        frontend(b'B', &body)
    }

    fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(&max_rows.to_be_bytes());
        frontend(b'E', &body)
    }

    fn sync_frame() -> Vec<u8> {
        frontend(b'S', &[])
    }

    fn decode_data_row(body: &[u8]) -> Vec<Option<String>> {
        let cols = usize::try_from(i16::from_be_bytes([body[0], body[1]])).unwrap();
        let mut at = 2usize;
        let mut out = Vec::with_capacity(cols);
        for _ in 0..cols {
            let len = i32::from_be_bytes([body[at], body[at + 1], body[at + 2], body[at + 3]]);
            at += 4;
            if len < 0 {
                out.push(None);
            } else {
                let n = usize::try_from(len).unwrap();
                out.push(Some(String::from_utf8(body[at..at + n].to_vec()).unwrap()));
                at += n;
            }
        }
        out
    }

    struct UnixPgClient {
        stream: StdUnixStream,
        buf: Vec<u8>,
    }

    impl UnixPgClient {
        fn connect(sock: &Path) -> Self {
            let stream = StdUnixStream::connect(sock).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            Self {
                stream,
                buf: Vec::new(),
            }
        }

        fn send(&mut self, bytes: &[u8]) {
            self.stream.write_all(bytes).unwrap();
            self.stream.flush().unwrap();
        }

        fn recv(&mut self) -> (u8, Vec<u8>) {
            let mut chunk = [0u8; 4096];
            loop {
                if self.buf.len() >= 5 {
                    let len = usize::try_from(u32::from_be_bytes([
                        self.buf[1],
                        self.buf[2],
                        self.buf[3],
                        self.buf[4],
                    ]))
                    .unwrap();
                    let total = 1 + len;
                    if self.buf.len() >= total {
                        let tag = self.buf[0];
                        let body = self.buf[5..total].to_vec();
                        self.buf.drain(..total);
                        return (tag, body);
                    }
                }
                let n = self.stream.read(&mut chunk).unwrap();
                assert!(n > 0, "unexpected EOF reading PG message over UDS");
                self.buf.extend_from_slice(&chunk[..n]);
            }
        }

        fn login(&mut self, user: &str, password: &str) {
            self.send(&startup_packet(user));
            let (tag, body) = self.recv();
            assert_eq!(
                tag, b'R',
                "expected AuthenticationSASL, got {}",
                tag as char
            );
            let auth_code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
            assert_eq!(auth_code, 10, "expected SASL auth (10)");

            let c_nonce = "uds-client-nonce-0123456789";
            let client_first_bare = format!("n={user},r={c_nonce}");
            let client_first = format!("n,,{client_first_bare}");
            let mut sasl_init = b"SCRAM-SHA-256\0".to_vec();
            sasl_init.extend_from_slice(&i32::try_from(client_first.len()).unwrap().to_be_bytes());
            sasl_init.extend_from_slice(client_first.as_bytes());
            self.send(&frontend(b'p', &sasl_init));

            let (tag, body) = self.recv();
            assert_eq!(tag, b'R');
            assert_eq!(i32::from_be_bytes([body[0], body[1], body[2], body[3]]), 11);
            let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
            let mut s_nonce = String::new();
            let mut salt_b64 = String::new();
            let mut iters = 0u32;
            for part in server_first.split(',') {
                if let Some(v) = part.strip_prefix("r=") {
                    s_nonce = v.to_owned();
                } else if let Some(v) = part.strip_prefix("s=") {
                    salt_b64 = v.to_owned();
                } else if let Some(v) = part.strip_prefix("i=") {
                    iters = v.parse().unwrap();
                }
            }
            let salt = scram::base64_decode(salt_b64.as_bytes()).unwrap();
            let salted = pg_salted_password(password, &salt, iters);
            let client_key = pg_hmac(&salted, b"Client Key");
            let stored_key = <sha2::Sha256 as sha2::Digest>::digest(client_key);
            let without_proof = format!("c=biws,r={s_nonce}");
            let auth_msg = format!("{client_first_bare},{server_first},{without_proof}");
            let client_sig = pg_hmac(&stored_key, auth_msg.as_bytes());
            let mut proof = [0u8; 32];
            for i in 0..32 {
                proof[i] = client_key[i] ^ client_sig[i];
            }
            let proof_b64 = scram::base64_encode(&proof);
            let client_final = format!("{without_proof},p={proof_b64}");
            self.send(&frontend(b'p', client_final.as_bytes()));

            loop {
                let (tag, body) = self.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "login error: {:?}",
                    String::from_utf8_lossy(&body)
                );
                if tag == b'Z' {
                    break;
                }
            }
        }

        fn simple_query(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            self.send(&frontend(b'Q', &body));
            let mut rows = Vec::new();
            loop {
                let (tag, body) = self.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "query `{sql}` failed: {}",
                    String::from_utf8_lossy(&body)
                );
                if tag == b'D' {
                    rows.push(decode_data_row(&body));
                } else if tag == b'Z' {
                    break;
                }
            }
            rows
        }
    }

    fn uds_spec(data_dir: &Path) -> ServerSpec {
        let mut spec = ServerSpec::local(data_dir.to_path_buf());
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = None;
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.pg_roles = Some(StoredRoles::single_user(PG_USER, PG_PASS, true).unwrap());
        spec.install_signals = false;
        spec.cores = Some(4);
        spec
    }

    fn find_psql() -> Option<PathBuf> {
        for candidate in [
            "/opt/homebrew/opt/postgresql@19/bin/psql",
            "/opt/homebrew/bin/psql",
            "psql",
        ] {
            if Command::new(candidate)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
            {
                return Some(PathBuf::from(candidate));
            }
        }
        None
    }

    #[test]
    fn t_pg_uds_psql_extended_protocol_and_pipeline_and_clean_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let unix_dir = dir.path().join("run");

        let daemon =
            Daemon::start_versioned_with_pg_unix(uds_spec(&data_dir), Some(unix_dir.clone()))
                .unwrap();
        let port = daemon.pg_addr().unwrap().port();
        let expected_sock = pg_unix_socket_path(&unix_dir, port);
        assert_eq!(daemon.pg_unix_path(), Some(expected_sock.as_path()));
        let meta = std::fs::symlink_metadata(&expected_sock).unwrap();
        assert!(meta.file_type().is_socket(), "PG UDS path must be a socket");

        // 1. Real `psql -h <unix_dir> -p <port>` verification (if psql is available).
        if let Some(psql) = find_psql() {
            let out = Command::new(&psql)
                .args([
                    "-h",
                    unix_dir.to_str().unwrap(),
                    "-p",
                    &port.to_string(),
                    "-U",
                    PG_USER,
                    "-d",
                    PG_USER,
                    "-q",
                    "-t",
                    "-A",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-c",
                    "CREATE TABLE uds_accts (aid INT NOT NULL, abalance INT NOT NULL, tag TEXT); \
                     ALTER TABLE uds_accts ADD PRIMARY KEY (aid); \
                     INSERT INTO uds_accts VALUES (1, 100, 'a'), (2, 200, 'b'); \
                     SELECT aid, abalance, tag FROM uds_accts ORDER BY aid;",
                ])
                .env("PGPASSWORD", PG_PASS)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "psql over UDS failed: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            let text = String::from_utf8(out.stdout).unwrap();
            let lines: Vec<&str> = text.lines().filter(|l| !l.is_empty()).collect();
            assert_eq!(lines, vec!["1|100|a", "2|200|b"]);
        } else {
            let mut setup = UnixPgClient::connect(&expected_sock);
            setup.login(PG_USER, PG_PASS);
            setup.simple_query(
                "CREATE TABLE uds_accts (aid INT NOT NULL, abalance INT NOT NULL, tag TEXT)",
            );
            setup.simple_query("ALTER TABLE uds_accts ADD PRIMARY KEY (aid)");
            setup.simple_query("INSERT INTO uds_accts VALUES (1, 100, 'a'), (2, 200, 'b')");
        }

        // 2. Prepared extended-protocol SELECT / INSERT / UPDATE + 64-query pipeline over UDS.
        let mut client = UnixPgClient::connect(&expected_sock);
        client.login(PG_USER, PG_PASS);

        let mut prep = Vec::new();
        prep.extend_from_slice(&parse_frame(
            "ins",
            "INSERT INTO uds_accts (aid, abalance, tag) VALUES ($1, $2, $3)",
            &[23, 23, 25],
        ));
        prep.extend_from_slice(&parse_frame(
            "upd",
            "UPDATE uds_accts SET abalance = abalance + $1 WHERE aid = $2",
            &[23, 23],
        ));
        prep.extend_from_slice(&parse_frame(
            "sel",
            "SELECT abalance FROM uds_accts WHERE aid = $1",
            &[23],
        ));
        prep.extend_from_slice(&sync_frame());
        client.send(&prep);
        let mut parses = 0usize;
        loop {
            let (tag, body) = client.recv();
            assert_ne!(tag, b'E', "parse error: {}", String::from_utf8_lossy(&body));
            if tag == b'1' {
                parses += 1;
            } else if tag == b'Z' {
                break;
            }
        }
        assert_eq!(parses, 3);

        // Insert rows 3..=64 via prepared INSERT over UDS.
        for aid in 3..=64 {
            let mut msg = Vec::new();
            let aid_s = aid.to_string();
            let bal_s = (aid * 100).to_string();
            let tag_s = format!("row-{aid}");
            msg.extend_from_slice(&bind_text_frame(
                "",
                "ins",
                &[Some(&aid_s), Some(&bal_s), Some(&tag_s)],
            ));
            msg.extend_from_slice(&execute_frame("", 0));
            msg.extend_from_slice(&sync_frame());
            client.send(&msg);
            loop {
                let (tag, body) = client.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "insert error: {}",
                    String::from_utf8_lossy(&body)
                );
                if tag == b'Z' {
                    break;
                }
            }
        }

        // Prepared UPDATE on aid=10 (+55 -> 1055).
        {
            let mut msg = Vec::new();
            msg.extend_from_slice(&bind_text_frame("", "upd", &[Some("55"), Some("10")]));
            msg.extend_from_slice(&execute_frame("", 0));
            msg.extend_from_slice(&sync_frame());
            client.send(&msg);
            loop {
                let (tag, body) = client.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "update error: {}",
                    String::from_utf8_lossy(&body)
                );
                if tag == b'Z' {
                    break;
                }
            }
        }

        // Single prepared SELECT over UDS.
        {
            let mut msg = Vec::new();
            msg.extend_from_slice(&bind_text_frame("", "sel", &[Some("10")]));
            msg.extend_from_slice(&execute_frame("", 0));
            msg.extend_from_slice(&sync_frame());
            client.send(&msg);
            let mut got = Vec::new();
            loop {
                let (tag, body) = client.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "select error: {}",
                    String::from_utf8_lossy(&body)
                );
                if tag == b'D' {
                    got.push(decode_data_row(&body));
                } else if tag == b'Z' {
                    break;
                }
            }
            assert_eq!(got, vec![vec![Some("1055".to_owned())]]);
        }

        // 64-query pipelined prepared SELECT burst in one write over UDS.
        {
            let mut burst = Vec::new();
            for aid in 1..=64 {
                let aid_s = aid.to_string();
                burst.extend_from_slice(&bind_text_frame("", "sel", &[Some(&aid_s)]));
                burst.extend_from_slice(&execute_frame("", 0));
            }
            burst.extend_from_slice(&sync_frame());
            client.send(&burst);

            let mut rows = Vec::new();
            loop {
                let (tag, body) = client.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "pipeline error: {}",
                    String::from_utf8_lossy(&body)
                );
                if tag == b'D' {
                    rows.push(decode_data_row(&body));
                } else if tag == b'Z' {
                    break;
                }
            }
            assert_eq!(rows.len(), 64);
            for (idx, row) in rows.iter().enumerate() {
                let aid = idx + 1;
                let expected = if aid == 10 { 1055 } else { aid * 100 };
                assert_eq!(row, &vec![Some(expected.to_string())], "aid={aid}");
            }
        }

        drop(client);
        let report = daemon.shutdown().unwrap();
        assert!(report.drained);
        assert!(
            !expected_sock.exists(),
            "PG UDS socket file must be removed cleanly on shutdown"
        );
    }

    #[test]
    fn t_pg_uds_refuses_regular_file_and_recovers_stale_socket_and_rejects_live_collision() {
        let dir = tempfile::tempdir().unwrap();
        let unix_dir = dir.path().join("run");
        std::fs::create_dir_all(&unix_dir).unwrap();

        // 1. Regular non-socket file must NEVER be removed or overwritten.
        let regular_port = 54321u16;
        let regular_path = pg_unix_socket_path(&unix_dir, regular_port);
        std::fs::write(&regular_path, b"do-not-delete").unwrap();
        let err = prepare_pg_unix_socket_path(&unix_dir, regular_port).unwrap_err();
        assert!(
            err.to_string().contains("non-socket") || err.to_string().contains("socket"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            std::fs::read(&regular_path).unwrap(),
            b"do-not-delete",
            "regular file at .s.PGSQL.<port> must remain untouched"
        );

        // 2. Stale unbound Unix socket must be cleaned and bound cleanly.
        let data_dir = dir.path().join("data");
        let mut spec = uds_spec(&data_dir);
        spec.pg_listen = None; // UDS-only mode defaults to port 5432
        let stale_path = pg_unix_socket_path(&unix_dir, 5432);
        {
            let _stale_listener = StdUnixListener::bind(&stale_path).unwrap();
        }
        assert!(
            std::fs::symlink_metadata(&stale_path)
                .unwrap()
                .file_type()
                .is_socket()
        );
        let daemon = Daemon::start_versioned_with_pg_unix(spec, Some(unix_dir.clone())).unwrap();
        assert_eq!(daemon.pg_unix_path(), Some(stale_path.as_path()));

        // 3. Live listener collision must fail closed without harming daemon #1.
        let collision = prepare_pg_unix_socket_path(&unix_dir, 5432);
        assert!(collision.is_err(), "live socket collision must be refused");

        // Daemon #1 still serves queries over UDS cleanly.
        let mut client = UnixPgClient::connect(&stale_path);
        client.login(PG_USER, PG_PASS);
        assert_eq!(
            client.simple_query("SELECT 42"),
            vec![vec![Some("42".to_owned())]]
        );
        drop(client);
        daemon.shutdown().unwrap();
        assert!(!stale_path.exists());
    }
}

fn open_pg_engine(dir: &std::path::Path) -> (Arc<EngineDb>, Arc<amphora_engine::Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
        .db_opts(DatabaseOpts::new())
        .with_versioned_storage();
    let db = EngineDb::open(io, dir.join("pg.db").to_str().unwrap(), opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_engine(dir: &std::path::Path) -> (Arc<EngineDb>, Arc<amphora_engine::Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .db_opts(DatabaseOpts::new())
        .with_versioned_storage();
    let db = EngineDb::open(io, dir.join("sq.db").to_str().unwrap(), opts).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

#[test]
fn t_unique_int_pk_parity_dml_extremes_nulls_and_ddl() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(dir.path());
    conn.execute("CREATE TABLE accts (aid BIGINT NOT NULL, bal BIGINT NOT NULL, note TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX accts_pkey ON accts (aid)")
        .unwrap();

    // Seed sequential rows 1..=64 so affine delta=0 is learned, plus extremes & negatives.
    let mut oracle: BTreeMap<i64, (i64, String)> = BTreeMap::new();
    for aid in 1i64..=64 {
        let bal = aid * 10;
        let note = format!("seq-{aid}");
        conn.execute(format!("INSERT INTO accts VALUES ({aid}, {bal}, '{note}')"))
            .unwrap();
        oracle.insert(aid, (bal, note));
    }

    let mut stmt = conn
        .prepare("SELECT bal, note FROM accts WHERE aid = ?1")
        .unwrap();

    let check_lookup = |stmt: &mut amphora_engine::Statement,
                        key: Option<i64>,
                        oracle: &BTreeMap<i64, (i64, String)>| {
        stmt.reset().unwrap();
        match key {
            Some(k) => stmt
                .bind_at(1.try_into().unwrap(), Value::from_i64(k))
                .unwrap(),
            None => stmt.bind_at(1.try_into().unwrap(), Value::Null).unwrap(),
        }
        let mut streamed: Option<(i64, String)> = None;
        let fast = stmt
            .try_stream_point_fast(|col, val| {
                match (col, val) {
                    (0, ValueRef::Numeric(Numeric::Integer(b))) => {
                        streamed = Some((b, String::new()));
                    }
                    (1, ValueRef::Text(t)) => {
                        if let Some((_, s)) = streamed.as_mut() {
                            *s = t.as_str().to_owned();
                        }
                    }
                    other => panic!("unexpected column value: {other:?}"),
                }
                Ok(())
            })
            .unwrap();

        let expected = key.and_then(|k| oracle.get(&k).cloned());
        if let Some(found) = fast {
            assert_eq!(found, expected.is_some(), "key={key:?}");
            assert_eq!(
                streamed, expected,
                "stream_point_fast mismatch for key={key:?}"
            );
        } else {
            let rows = stmt.run_collect_rows().unwrap();
            let got = rows.first().map(|r| {
                let b = match &r[0] {
                    Value::Numeric(Numeric::Integer(i)) => *i,
                    other => panic!("unexpected bal: {other:?}"),
                };
                let s = match &r[1] {
                    Value::Text(t) => t.as_str().to_owned(),
                    other => panic!("unexpected note: {other:?}"),
                };
                (b, s)
            });
            assert_eq!(got, expected, "step mismatch for key={key:?}");
        }
    };

    // Exercise sequential hits (learns delta=0 and hits single-descent fast path).
    for aid in 1..=64 {
        check_lookup(&mut stmt, Some(aid), &oracle);
    }
    // Missing key & NULL key.
    check_lookup(&mut stmt, Some(999_999), &oracle);
    check_lookup(&mut stmt, None, &oracle);

    // Insert extreme keys (i64::MIN, i64::MAX, -42, 0).
    for (aid, bal, note) in [
        (i64::MIN, -1, "min"),
        (i64::MAX, 1, "max"),
        (-42, 420, "neg"),
        (0, 0, "zero"),
    ] {
        conn.execute(format!("INSERT INTO accts VALUES ({aid}, {bal}, '{note}')"))
            .unwrap();
        oracle.insert(aid, (bal, note.to_owned()));
    }
    for aid in [i64::MIN, i64::MAX, -42, 0, 1, 32, 64] {
        check_lookup(&mut stmt, Some(aid), &oracle);
    }

    // UPDATE value on existing row & UPDATE PK column itself (moving aid=5 -> 5000).
    conn.execute("UPDATE accts SET bal = 7777, note = 'updated' WHERE aid = 10")
        .unwrap();
    oracle.insert(10, (7777, "updated".to_owned()));
    conn.execute("UPDATE accts SET aid = 5000, note = 'moved' WHERE aid = 5")
        .unwrap();
    let (old_bal, _) = oracle.remove(&5).unwrap();
    oracle.insert(5000, (old_bal, "moved".to_owned()));

    // DELETE aid=20 and re-INSERT aid=20 at a brand-new rowid!
    conn.execute("DELETE FROM accts WHERE aid = 20").unwrap();
    oracle.remove(&20);
    check_lookup(&mut stmt, Some(20), &oracle);
    conn.execute("INSERT INTO accts VALUES (20, 2020, 'reinserted')")
        .unwrap();
    oracle.insert(20, (2020, "reinserted".to_owned()));

    for aid in [5, 10, 20, 5000, 1, 64, i64::MIN, i64::MAX, -42, 0] {
        check_lookup(&mut stmt, Some(aid), &oracle);
    }

    // DDL invalidation: DROP INDEX while `stmt` is already prepared & cached!
    conn.execute("DROP INDEX accts_pkey").unwrap();
    conn.execute("UPDATE accts SET bal = 9999 WHERE aid = 1")
        .unwrap();
    oracle.insert(1, (9999, "seq-1".to_owned()));
    check_lookup(&mut stmt, Some(1), &oracle);
    check_lookup(&mut stmt, Some(20), &oracle);
    check_lookup(&mut stmt, Some(5000), &oracle);

    // Also test SQLite STRICT table with non-rowid-alias UNIQUE INTEGER column + offset keys.
    let (_sq_db, sq) = open_sqlite_engine(dir.path());
    sq.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code INT NOT NULL UNIQUE, v INT) STRICT",
    )
    .unwrap();
    let mut sq_oracle = BTreeMap::new();
    for i in 1i64..=40 {
        let code = i + 10_000;
        sq.execute(format!("INSERT INTO items VALUES ({i}, {code}, {})", i * 3))
            .unwrap();
        sq_oracle.insert(code, i * 3);
    }
    let mut sq_stmt = sq.prepare("SELECT v FROM items WHERE code = ?1").unwrap();
    for code in [10_001, 10_002, 10_020, 10_040, 99_999] {
        sq_stmt.reset().unwrap();
        sq_stmt
            .bind_at(1.try_into().unwrap(), Value::from_i64(code))
            .unwrap();
        let rows = sq_stmt.run_collect_rows().unwrap();
        let got = rows.first().map(|r| match &r[0] {
            Value::Numeric(Numeric::Integer(v)) => *v,
            other => panic!("unexpected v: {other:?}"),
        });
        assert_eq!(got, sq_oracle.get(&code).copied(), "code={code}");
    }
    // ALTER TABLE DDL invalidation on live prepared statement.
    sq.execute("ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'ok'")
        .unwrap();
    sq.execute("UPDATE items SET v = 888 WHERE code = 10020")
        .unwrap();
    sq_stmt.reset().unwrap();
    sq_stmt
        .bind_at(1.try_into().unwrap(), Value::from_i64(10_020))
        .unwrap();
    let rows = sq_stmt.run_collect_rows().unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(888)]]);
}

#[test]
fn t_unique_int_pk_concurrent_writers_snapshot_exactness() {
    let dir = tempfile::tempdir().unwrap();
    let (db, setup) = open_pg_engine(dir.path());
    setup
        .execute(
            "CREATE TABLE kv (aid BIGINT NOT NULL, echo_aid BIGINT NOT NULL, gen BIGINT NOT NULL)",
        )
        .unwrap();
    setup
        .execute("CREATE UNIQUE INDEX kv_pkey ON kv (aid)")
        .unwrap();
    for aid in 1i64..=64 {
        setup
            .execute(format!("INSERT INTO kv VALUES ({aid}, {aid}, 0)"))
            .unwrap();
    }
    drop(setup);

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // 2 writers mutating values, deleting & reinserting keys at fresh rowids.
    for w in 0..2i64 {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let conn = db.connect(ConnectOpts::new()).unwrap();
            let mut step = 1i64;
            while !stop.load(Ordering::Relaxed) {
                let aid = ((step + w * 17) % 64) + 1;
                let _ = conn.execute(format!("UPDATE kv SET gen = {step} WHERE aid = {aid}"));
                if step % 7 == 0 {
                    let _ = conn.execute(format!("DELETE FROM kv WHERE aid = {aid}"));
                    let _ = conn.execute(format!("INSERT INTO kv VALUES ({aid}, {aid}, {step})"));
                }
                step += 1;
                if step > 200 {
                    break;
                }
            }
        }));
    }

    // 4 readers running prepared point lookups asserting echo_aid == aid on EVERY hit.
    for r in 0..4i64 {
        let db = Arc::clone(&db);
        handles.push(std::thread::spawn(move || {
            let conn = db.connect(ConnectOpts::new()).unwrap();
            let mut stmt = conn
                .prepare("SELECT echo_aid, gen FROM kv WHERE aid = ?1")
                .unwrap();
            for iter in 0..600i64 {
                let aid = ((iter + r * 13) % 64) + 1;
                stmt.reset().unwrap();
                stmt.bind_at(1.try_into().unwrap(), Value::from_i64(aid))
                    .unwrap();
                let mut seen: Option<(i64, i64)> = None;
                let fast = stmt
                    .try_stream_point_fast(|col, val| {
                        match (col, val) {
                            (0, ValueRef::Numeric(Numeric::Integer(e))) => seen = Some((e, 0)),
                            (1, ValueRef::Numeric(Numeric::Integer(g))) => {
                                if let Some((_, gen_v)) = seen.as_mut() {
                                    *gen_v = g;
                                }
                            }
                            other => panic!("unexpected col {other:?}"),
                        }
                        Ok(())
                    })
                    .unwrap();
                if let Some(true) = fast {
                    let (echo, gen_v) = seen.expect("found row must populate both columns");
                    assert_eq!(
                        echo, aid,
                        "stale or cross-key row returned under concurrency"
                    );
                    assert!(gen_v >= 0);
                } else if fast.is_none() {
                    let rows = stmt.run_collect_rows().unwrap();
                    if let Some(row) = rows.first() {
                        assert_eq!(row[0], Value::from_i64(aid));
                    }
                }
            }
        }));
    }

    for h in handles.drain(..2) {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
}

struct FixedMem(u64);
impl Readings for FixedMem {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: None,
        }
    }
}

#[test]
fn t_sharded_metrics_and_lifecycle_drain_under_concurrency() {
    let metrics = Arc::new(DaemonMetrics::new());
    let threads = 8usize;
    let per_thread = 1_000u64;
    let mut handles = Vec::new();
    for t in 0..threads {
        let m = Arc::clone(&metrics);
        handles.push(std::thread::spawn(move || {
            for i in 0..per_thread {
                m.query_finished(
                    Protocol::Pg,
                    (i + u64::try_from(t).unwrap()) % 4 != 0,
                    Duration::from_nanos(100),
                );
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let ctx = MetricsContext {
        lifecycle: Arc::new(Lifecycle::new()),
        metrics: Arc::clone(&metrics),
        budget: Budget::new(Box::new(FixedMem(1 << 30))),
        replica: None,
    };
    let rendered = render_metrics(&ctx);
    let total_ok = (threads as u64) * per_thread * 3 / 4;
    let total_err = (threads as u64) * per_thread / 4;
    assert!(
        rendered.contains(&format!(
            "amphora_daemon_queries_total{{protocol=\"pg\",outcome=\"ok\"}} {total_ok}\n"
        )),
        "missing ok count {total_ok} in:\n{rendered}"
    );
    assert!(
        rendered.contains(&format!(
            "amphora_daemon_queries_total{{protocol=\"pg\",outcome=\"error\"}} {total_err}\n"
        )),
        "missing err count {total_err} in:\n{rendered}"
    );

    // Concurrent sharded `in_flight` enter/leave + `begin_shutdown` drain must never lose a wakeup.
    for _round in 0..64 {
        let lc = Arc::new(Lifecycle::new());
        assert!(lc.mark_ready());
        let mut workers = Vec::new();
        for _ in 0..6 {
            let lc = Arc::clone(&lc);
            workers.push(std::thread::spawn(move || {
                for _ in 0..200 {
                    match lc.enter_in_flight_token() {
                        Ok(tok) => {
                            std::hint::black_box(&tok);
                            lc.leave_in_flight_token(tok);
                        }
                        Err(Refused::ShuttingDown) => break,
                        Err(other) => panic!("unexpected refusal: {other:?}"),
                    }
                }
            }));
        }
        std::thread::yield_now();
        assert!(lc.begin_shutdown());
        assert_eq!(lc.state(), LifecycleState::Draining);
        assert!(
            lc.wait_drained(Instant::now() + Duration::from_secs(5)),
            "sharded in_flight drain timed out (lost wakeup)"
        );
        assert_eq!(lc.in_flight(), 0);
        for w in workers {
            w.join().unwrap();
        }
    }
}
