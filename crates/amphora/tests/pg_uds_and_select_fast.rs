//! Red-first behavioral verification for PG-BIG-3:
//! 1. First-class PostgreSQL 19 Unix domain socket transport (`.s.PGSQL.<port>` via
//!    `amphora::postgres::unix` and `Daemon::start_versioned_with_pg_local`), real `psql` and
//!    prepared extended-protocol `SELECT`/`INSERT`/`UPDATE` + 64-op pipelining, clean shutdown
//!    unlinking, refusal to overwrite non-socket files, stale socket recovery, and live collision
//!    refusal (`#[cfg(unix)]`). The same protocol over shared-memory rings (`amphora::postgres::shm`):
//!    SCRAM, prepared statements, pipelines, frames past a ring's room, `max_connections` and the
//!    memory budget.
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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use amphora::daemon::{Daemon, PgLocal, ServerSpec};
    use amphora::memory::{Budget, Reading, Readings, Use};
    use amphora::postgres::listener::{Listener, StoredRoles};
    use amphora::postgres::scram;
    use amphora::postgres::unix::{pg_unix_socket_path, prepare_pg_unix_socket_path};
    use amphora::sqlite_wire::SqliteVersionedDb;
    use hmac::{Hmac, Mac};
    use hyper_rt::runtime::{Runtime, RuntimeConfig, WakeTracking};
    use hyper_rt::shm::{ShmChannel, ShmError};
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
        startup_packet_naming(user, Some(user))
    }

    /// `user`'s startup packet, naming `database` if any.
    fn startup_packet_naming(user: &str, database: Option<&str>) -> Vec<u8> {
        let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
        for (name, value) in [("user", Some(user)), ("database", database)] {
            if let Some(value) = value {
                body.extend_from_slice(format!("{name}\0{value}\0").as_bytes());
            }
        }
        body.push(0);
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

    /// A PostgreSQL client over any stream of bytes.
    struct PgClient<S> {
        stream: S,
        buf: Vec<u8>,
    }

    type UnixPgClient = PgClient<StdUnixStream>;
    type ShmPgClient = PgClient<Ring>;

    /// Shape: a hang guard, far past any answer these tests wait for.
    const HANG: Duration = Duration::from_secs(10);

    /// A shared-memory channel read and written as a stream of bytes.
    struct Ring {
        channel: ShmChannel,
        frame: Vec<u8>,
        at: usize,
    }

    impl Read for Ring {
        fn read(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
            if self.at == self.frame.len() {
                self.at = 0;
                self.frame.resize(self.channel.max_message_bytes(), 0);
                let got = match self.channel.recv_blocking(&mut self.frame, Some(HANG)) {
                    Ok(got) => got,
                    Err(ShmError::PeerDisconnected) => 0,
                    Err(error) => return Err(std::io::Error::other(error)),
                };
                self.frame.truncate(got);
            }
            let n = dst.len().min(self.frame.len() - self.at);
            dst[..n].copy_from_slice(&self.frame[self.at..self.at + n]);
            self.at += n;
            Ok(n)
        }
    }

    impl Write for Ring {
        fn write(&mut self, src: &[u8]) -> std::io::Result<usize> {
            let n = src.len().min(self.channel.max_message_bytes());
            self.channel
                .send_blocking(&src[..n], Some(HANG))
                .map_err(std::io::Error::other)?;
            Ok(n)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl ShmPgClient {
        fn attach(path: &Path) -> Self {
            Self {
                stream: Ring {
                    channel: ShmChannel::connect_blocking(path).unwrap(),
                    frame: Vec::new(),
                    at: 0,
                },
                buf: Vec::new(),
            }
        }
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
    }

    impl<S: Read + Write> PgClient<S> {
        /// Sends `bytes`, then everything answered up to ReadyForQuery: the rows, or the error's SQLSTATE.
        fn ask(&mut self, bytes: &[u8]) -> Result<Vec<Vec<Option<String>>>, String> {
            self.send(bytes);
            let (mut rows, mut refused) = (Vec::new(), None);
            loop {
                match self.recv() {
                    (b'D', body) => rows.push(decode_data_row(&body)),
                    (b'E', body) => refused = refused.or(Some(sqlstate(&body))),
                    (b'Z', _) => return refused.map_or(Ok(rows), Err),
                    _ => {}
                }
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
            self.authenticate(&startup_packet(user), user, password);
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

        /// Sends `startup` and proves `user`'s `password`: what the server says of that is next.
        fn authenticate(&mut self, startup: &[u8], user: &str, password: &str) {
            self.send(startup);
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

    /// What a client of `connect` gets that proves its password and names `database`: the rows of
    /// `SELECT 7`, or the SQLSTATE and message that ended its connection.
    fn served<S: Read + Write>(
        connect: impl Fn() -> PgClient<S>,
        database: Option<&str>,
    ) -> Result<Vec<Vec<Option<String>>>, String> {
        let mut client = connect();
        let startup = startup_packet_naming(PG_USER, database);
        client.authenticate(&startup, PG_USER, PG_PASS);
        let mut proved = false;
        loop {
            match client.recv() {
                (b'R', body) => proved = proved || body == 0i32.to_be_bytes(),
                (b'E', body) => {
                    assert!(proved, "refused before its password was proved");
                    assert_eq!(client.stream.read(&mut [0u8; 1]).unwrap(), 0, "then closed");
                    let message = body
                        .split(|byte| *byte == 0)
                        .find_map(|field| field.strip_prefix(b"M"))
                        .unwrap();
                    let message = String::from_utf8_lossy(message);
                    return Err(format!("{} {message}", sqlstate(&body)));
                }
                (b'Z', _) => return client.ask(&query("SELECT 7")),
                _ => {}
            }
        }
    }

    /// CP-T1.8 (docs/design/postgres.md, section 2): a session is given the database it names, or
    /// refused. Do: over TCP, the Unix socket and shared memory, log in with the right password
    /// naming `no_such_database`, then `postgres`, the role's name, the empty name and none.
    /// Expect: the first refused `3D000` after its password is proved, and closed; the others
    /// served.
    #[test]
    fn w47b_unknown_pg_database_refused_3d000() {
        let dir = tempfile::tempdir().unwrap();
        let ring = dir.path().join("pg.ring");
        let local = PgLocal {
            unix_dir: Some(dir.path().join("run")),
            shm: Some(ring.clone()),
        };
        let spec = uds_spec(&dir.path().join("data"));
        let daemon = Daemon::start_versioned_with_pg_local(spec, local).unwrap();
        let addr = daemon.pg_addr().unwrap();
        let tcp = || {
            let stream = std::net::TcpStream::connect(addr).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            PgClient {
                stream,
                buf: Vec::new(),
            }
        };
        let socket = daemon.pg_unix_path().unwrap().to_path_buf();
        let unix = || UnixPgClient::connect(&socket);
        let shared = || ShmPgClient::attach(&ring);
        let lost = Err("3D000 database \"no_such_database\" does not exist".to_owned());
        let seven = Ok(vec![vec![Some("7".to_owned())]]);
        for (database, answer) in [
            (Some("no_such_database"), &lost),
            (Some("postgres"), &seven),
            (Some(PG_USER), &seven),
            (Some(""), &seven),
            (None, &seven),
        ] {
            assert_eq!(&served(tcp, database), answer, "TCP: {database:?}");
            assert_eq!(&served(unix, database), answer, "Unix: {database:?}");
            assert_eq!(&served(shared, database), answer, "rings: {database:?}");
        }
        daemon.shutdown().unwrap();
    }

    /// The SQLSTATE of an ErrorResponse's body.
    fn sqlstate(body: &[u8]) -> String {
        body.split(|byte| *byte == 0)
            .find_map(|field| field.strip_prefix(b"C"))
            .map(|code| String::from_utf8(code.to_vec()).unwrap())
            .unwrap()
    }

    fn query(sql: &str) -> Vec<u8> {
        frontend(b'Q', &[sql.as_bytes(), b"\0"].concat())
    }

    fn shm_only(path: &Path) -> PgLocal {
        PgLocal {
            unix_dir: None,
            shm: Some(path.to_path_buf()),
        }
    }

    /// A daemon serving PostgreSQL at `dir`'s shared-memory path alone, and that path.
    fn shm_daemon(
        dir: &Path,
        edit: impl FnOnce(&mut ServerSpec),
    ) -> (Daemon<Arc<SqliteVersionedDb>>, PathBuf) {
        let path = dir.join("pg.ring");
        let mut spec = uds_spec(&dir.join("data"));
        spec.pg_listen = None;
        edit(&mut spec);
        let daemon = Daemon::start_versioned_with_pg_local(spec, shm_only(&path)).unwrap();
        assert_eq!(daemon.pg_shm_path(), Some(path.as_path()));
        (daemon, path)
    }

    /// T-PG.10.1 over shared memory. Do: log in with SCRAM through the rings, and with a wrong password;
    /// prepare a SELECT and an UPDATE, run each alone, then 64 in one burst, then a value longer than a
    /// ring both ways; terminate, and shut the daemon down. Expect: the password refused `28P01`, every
    /// answer PostgreSQL's, the long value whole in each direction, and the path gone with the daemon,
    /// which a client still connected hears as its stream's end.
    #[test]
    fn t_pg_shm_serves_scram_prepared_statements_pipelines_and_frames_past_a_rings_room() {
        let dir = tempfile::tempdir().unwrap();
        let (daemon, path) = shm_daemon(dir.path(), |_| {});

        let mut stranger = ShmPgClient::attach(&path);
        stranger.send(&startup_packet(PG_USER));
        assert_eq!(stranger.recv().0, b'R');
        let first = "n,,n=amphora,r=uds-client-nonce-0123456789";
        let mut sasl = b"SCRAM-SHA-256\0".to_vec();
        sasl.extend_from_slice(&i32::try_from(first.len()).unwrap().to_be_bytes());
        sasl.extend_from_slice(first.as_bytes());
        stranger.send(&frontend(b'p', &sasl));
        let (tag, body) = stranger.recv();
        assert_eq!(tag, b'R');
        let nonce = String::from_utf8(body[4..].to_vec()).unwrap();
        let nonce = nonce.split(',').next().unwrap().to_owned();
        let proof = scram::base64_encode(&[0u8; 32]);
        stranger.send(&frontend(
            b'p',
            format!("c=biws,{nonce},p={proof}").as_bytes(),
        ));
        let (tag, body) = stranger.recv();
        assert_eq!((tag, sqlstate(&body).as_str()), (b'E', "28P01"));
        assert_eq!(
            stranger.stream.read(&mut [0u8; 1]).unwrap(),
            0,
            "then closed"
        );

        let mut client = ShmPgClient::attach(&path);
        client.login(PG_USER, PG_PASS);
        for sql in [
            "CREATE TABLE rings (id INT NOT NULL, n INT NOT NULL, long TEXT)",
            "ALTER TABLE rings ADD PRIMARY KEY (id)",
            "INSERT INTO rings SELECT g, g * 100, NULL FROM generate_series(1, 64) AS g",
        ] {
            assert_eq!(client.ask(&query(sql)), Ok(vec![]), "{sql}");
        }
        let prepared = [
            parse_frame("sel", "SELECT n FROM rings WHERE id = $1", &[23]),
            parse_frame(
                "upd",
                "UPDATE rings SET n = n + $1 WHERE id = $2",
                &[23, 23],
            ),
            parse_frame("put", "UPDATE rings SET long = $1 WHERE id = $2", &[25, 23]),
            parse_frame("get", "SELECT long FROM rings WHERE id = $1", &[23]),
            sync_frame(),
        ];
        assert_eq!(client.ask(&prepared.concat()), Ok(vec![]));
        let run = |statement: &str, params: &[Option<&str>]| {
            [bind_text_frame("", statement, params), execute_frame("", 0)].concat()
        };
        let one = |frames: Vec<u8>| [frames, sync_frame()].concat();

        assert_eq!(
            client.ask(&one(run("upd", &[Some("55"), Some("10")]))),
            Ok(vec![])
        );
        let tenth = client.ask(&one(run("sel", &[Some("10")])));
        assert_eq!(tenth, Ok(vec![vec![Some("1055".to_owned())]]));

        let ids: Vec<String> = (1..=64).map(|id: i32| id.to_string()).collect();
        let burst: Vec<u8> = ids.iter().flat_map(|id| run("sel", &[Some(id)])).collect();
        let expected: Vec<_> = (1..=64)
            .map(|id: i32| vec![Some(if id == 10 { 1055 } else { id * 100 }.to_string())])
            .collect();
        assert_eq!(client.ask(&one(burst)), Ok(expected));

        // Past a ring whole, so each side waits for the other to make room, several times over.
        let ring = client.stream.channel.capacity();
        let long: String = ('a'..='z').cycle().take(5 * ring + 7).collect();
        assert_eq!(
            client.ask(&one(run("put", &[Some(&long), Some("3")]))),
            Ok(vec![])
        );
        assert_eq!(
            client.ask(&one(run("get", &[Some("3")]))),
            Ok(vec![vec![Some(long)]])
        );

        client.send(&frontend(b'X', &[]));
        assert_eq!(
            client.stream.read(&mut [0u8; 1]).unwrap(),
            0,
            "Terminate ends it"
        );
        let mut idle = ShmPgClient::attach(&path);
        idle.login(PG_USER, PG_PASS);
        assert!(daemon.shutdown().unwrap().drained);
        assert!(!path.exists(), "the path goes with its listener");
        while idle.stream.read(&mut [0u8; 4096]).unwrap() > 0 {}
    }

    /// A memory limit the test moves while sessions run.
    struct Movable(Arc<AtomicU64>);

    impl Readings for Movable {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::Acquire)),
                resident: None,
            }
        }
    }

    /// Waits until what the sessions hold of `budget` is as `wanted` says: the fact the server's shards
    /// reach.
    fn until_held(budget: &Budget, wanted: impl Fn(u64) -> bool) {
        let guard = Instant::now() + HANG;
        while !wanted(budget.held(Use::Sessions)) {
            assert!(
                Instant::now() < guard,
                "{} held",
                budget.held(Use::Sessions)
            );
            std::thread::yield_now();
        }
    }

    /// `max_connections` (T-PG.2.2) and AC-MB.1.1 over shared memory. Do: serve two connections at most on
    /// three shards; log two clients in and have a third send its startup packet; let one leave and log
    /// another in. Then leave the sessions less room than one client's rings take, connect once more, let a
    /// client leave and log one in. Expect: the third told `53300`; the one after a place came free served;
    /// the one there is no room for closed with nothing answered, and the next served; and once every client
    /// left the sessions hold nothing.
    #[test]
    fn t_pg_shm_holds_max_connections_and_the_memory_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pg.ring");
        let limit = Arc::new(AtomicU64::new(u64::MAX));
        let budget = Budget::new(Box::new(Movable(Arc::clone(&limit))));
        let database = amphora::postgres::execute::Database::open(
            dir.path().join("postgres.db").to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let roles = StoredRoles::single_user(PG_USER, PG_PASS, true).unwrap();
        let listener = Listener::new(roles, database, Arc::clone(&budget), 2).unwrap();
        let runtime = Runtime::start(&RuntimeConfig {
            shards: 3,
            tasks_per_shard: 64,
            timers_per_shard: 64,
            interests_per_shard: 64,
            ring_entries: 64,
            step_budget_ns: 1_000_000,
            timer_tick_ns: 100_000,
            batch: 64,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        })
        .unwrap();
        let serving = Arc::new(listener).serve_shm(&runtime, &path).unwrap();
        assert_eq!(serving.path(), path);
        let login = || {
            let mut client = ShmPgClient::attach(&path);
            client.login(PG_USER, PG_PASS);
            client
        };
        let leave = |mut client: ShmPgClient| {
            client.send(&frontend(b'X', &[]));
            assert_eq!(client.stream.read(&mut [0u8; 1]).unwrap(), 0);
        };
        let seven = Ok(vec![vec![Some("7".to_owned())]]);

        let first = login();
        let one = budget.held(Use::Sessions);
        let mut second = login();
        let mut third = ShmPgClient::attach(&path);
        third.send(&startup_packet(PG_USER));
        let (tag, body) = third.recv();
        assert_eq!((tag, sqlstate(&body).as_str()), (b'E', "53300"));
        drop(third);
        leave(first);
        until_held(&budget, |held| held < 2 * one);
        let fourth = login();
        assert_eq!(second.ask(&query("SELECT 7")), seven);
        leave(fourth);
        until_held(&budget, |held| held < 2 * one);

        // Room for what a session takes while it logs in (PostgreSQL's 8 KiB read), not for two rings.
        let rings = 2 * u64::try_from(second.stream.channel.capacity()).unwrap();
        limit.store(budget.held(Use::Sessions) + rings, Ordering::Release);
        let mut crowded = ShmPgClient::attach(&path);
        assert_eq!(crowded.stream.read(&mut [0u8; 1]).unwrap(), 0, "unanswered");
        leave(second);
        until_held(&budget, |held| held == 0);
        let mut last = login();
        assert_eq!(last.ask(&query("SELECT 7")), seven);
        leave(last);
        until_held(&budget, |held| held == 0);
        drop(serving);
        assert!(!path.exists());
        runtime.shutdown().unwrap();
    }

    /// Do: start a daemon whose shared-memory path names a file. Expect: refused, the file untouched.
    #[test]
    fn t_pg_shm_refuses_a_path_that_holds_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pg.ring");
        std::fs::write(&path, b"do-not-delete").unwrap();
        let spec = uds_spec(&dir.path().join("data"));
        assert!(Daemon::start_versioned_with_pg_local(spec, shm_only(&path)).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"do-not-delete");
    }

    /// PG-BIG-10C (`AC-MB.1.1`, `AC-MB.1.2`): pipelined UDS batches (`p=8`, frame `> 128 B`)
    /// across multiple clients on a multi-shard runtime incur zero steady-state `Readings::read()`
    /// calls after warmup, return `Budget::held(Use::Sessions)` to exact idle baseline when
    /// parked and `0` on disconnect, and still refuse `53200` deterministically on a tight limit
    /// after reclaiming every shard's credit.
    #[test]
    fn t_pg_10c_pipelined_uds_batches_take_zero_steady_os_memory_readings_and_enforce_refusal() {
        struct CountedMovable {
            limit: Arc<AtomicU64>,
            reads: Arc<AtomicU64>,
        }
        impl Readings for CountedMovable {
            fn read(&self) -> Reading {
                self.reads.fetch_add(1, Ordering::Relaxed);
                Reading {
                    limit: Some(self.limit.load(Ordering::Acquire)),
                    resident: Some(0),
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let unix_dir = dir.path().join("run");
        let limit = Arc::new(AtomicU64::new(64 << 20));
        let reads = Arc::new(AtomicU64::new(0));
        let budget = Budget::new(Box::new(CountedMovable {
            limit: Arc::clone(&limit),
            reads: Arc::clone(&reads),
        }));
        let database = amphora::postgres::execute::Database::open(
            dir.path().join("pg10c.db").to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let roles = StoredRoles::single_user(PG_USER, PG_PASS, true).unwrap();
        let listener = Listener::new(roles, database, Arc::clone(&budget), 16).unwrap();
        let runtime = Runtime::start(&RuntimeConfig {
            shards: 4,
            tasks_per_shard: 64,
            timers_per_shard: 64,
            interests_per_shard: 64,
            ring_entries: 64,
            step_budget_ns: 1_000_000,
            timer_tick_ns: 100_000,
            batch: 64,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        })
        .unwrap();
        let serving = Arc::new(listener)
            .serve_unix(&runtime, &unix_dir, 15432, 64)
            .unwrap();
        let sock = serving.socket_path().to_path_buf();

        // Seed table via first client.
        let mut setup = UnixPgClient::connect(&sock);
        setup.login(PG_USER, PG_PASS);
        assert_eq!(
            setup.ask(&query(
                "CREATE TABLE kv10c (k INT NOT NULL, v INT NOT NULL)"
            )),
            Ok(vec![])
        );
        assert_eq!(
            setup.ask(&query("ALTER TABLE kv10c ADD PRIMARY KEY (k)")),
            Ok(vec![])
        );
        for k in 1..=16 {
            assert_eq!(
                setup.ask(&query(&format!(
                    "INSERT INTO kv10c VALUES ({k}, {})",
                    k * 10
                ))),
                Ok(vec![])
            );
        }
        setup.send(&frontend(b'X', &[]));
        drop(setup);
        until_held(&budget, |held| held == 0);

        // Open 4 pipelined clients spread across shards, prepare point SELECT, warm 2 batches.
        let mut clients: Vec<UnixPgClient> = (0..4)
            .map(|_| {
                let mut c = UnixPgClient::connect(&sock);
                c.login(PG_USER, PG_PASS);
                let mut prep = parse_frame("s", "SELECT v FROM kv10c WHERE k = $1", &[23]);
                prep.extend_from_slice(&sync_frame());
                assert_eq!(c.ask(&prep), Ok(vec![]));
                c
            })
            .collect();

        let make_batch = |offset: usize| -> Vec<u8> {
            let mut batch = Vec::new();
            for i in 0..8 {
                let key = ((offset + i) % 16 + 1).to_string();
                batch.extend_from_slice(&bind_text_frame("", "s", &[Some(&key)]));
                batch.extend_from_slice(&execute_frame("", 0));
                batch.extend_from_slice(&sync_frame());
            }
            batch
        };
        let run_batch = |c: &mut UnixPgClient, offset: usize| {
            let batch = make_batch(offset);
            assert!(batch.len() > 128, "p=8 batch must exceed WAKE_PEEK_BYTES");
            c.send(&batch);
            for i in 0..8 {
                let expected = (((offset + i) % 16 + 1) * 10).to_string();
                let mut rows = Vec::new();
                loop {
                    match c.recv() {
                        (b'D', body) => rows.push(decode_data_row(&body)),
                        (b'E', body) => panic!("unexpected PG error: {}", sqlstate(&body)),
                        (b'Z', _) => break,
                        _ => {}
                    }
                }
                assert_eq!(rows, vec![vec![Some(expected)]]);
            }
        };

        // Warmup: 2 pipelined batches per client fill each active shard's credit.
        for round in 0..2 {
            for (idx, c) in clients.iter_mut().enumerate() {
                run_batch(c, round * 8 + idx);
            }
        }
        let idle_held = budget.held(Use::Sessions);
        let reads_before = reads.load(Ordering::Relaxed);

        // Steady state: 200 pipelined p=8 batches (1,600 queries) must invoke 0 OS readings!
        for round in 0..50 {
            for (idx, c) in clients.iter_mut().enumerate() {
                run_batch(c, round * 8 + idx);
            }
        }
        let steady_reads = reads.load(Ordering::Relaxed) - reads_before;
        assert_eq!(
            steady_reads, 0,
            "200 steady-state p=8 UDS batches must invoke 0 Readings::read() calls, got {steady_reads}"
        );
        until_held(&budget, |held| held == idle_held);

        // AC-MB.1.1: tighten limit to 64 KiB and send a 128 KiB Query header -> refused 53200.
        limit.store(64 * 1024, Ordering::Release);
        let mut big = vec![b'Q'];
        big.extend_from_slice(&(128u32 * 1024).to_be_bytes());
        let mut offender = clients.pop().unwrap();
        offender.send(&big);
        let (tag, body) = offender.recv();
        assert_eq!((tag, sqlstate(&body).as_str()), (b'E', "53200"));
        drop(offender);

        for mut c in clients {
            c.send(&frontend(b'X', &[]));
        }
        until_held(&budget, |held| held == 0);
        drop(serving);
        runtime.shutdown().unwrap();
    }

    /// Shape: the shards a listener is served on here, each with tasks for every client of a test; they learn what
    /// a sleep costs them, and so look before one, where they are `tracking`.
    fn served_on(shards: u16, tracking: Option<WakeTracking>) -> Runtime {
        Runtime::start(&RuntimeConfig {
            shards,
            tasks_per_shard: 64,
            timers_per_shard: 64,
            interests_per_shard: 64,
            ring_entries: 64,
            step_budget_ns: 1_000_000,
            timer_tick_ns: 100_000,
            batch: 64,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: tracking,
            latency_objective_ns: None,
        })
        .unwrap()
    }

    fn listener_in(dir: &Path, budget: &Arc<Budget>) -> Arc<Listener> {
        let database = amphora::postgres::execute::Database::open(
            dir.join("postgres.db").to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let roles = StoredRoles::single_user(PG_USER, PG_PASS, true).unwrap();
        Arc::new(Listener::new(roles, database, Arc::clone(budget), 16).unwrap())
    }

    /// What one client asks a round, and what it must hear: a point SELECT of its own row's number and, where the
    /// round `counts`, an UPDATE that raises the row's count, each its own Bind, Execute and Sync of a statement
    /// prepared once, all sent at once.
    fn round_of(client: &mut UnixPgClient, id: usize, counts: bool) {
        let id = id.to_string();
        let mut burst = Vec::new();
        for statement in ["read", "read", "count"] {
            if statement == "count" && !counts {
                continue;
            }
            burst.extend(bind_text_frame("", statement, &[Some(&id)]));
            burst.extend(execute_frame("", 0));
            burst.extend(sync_frame());
        }
        client.send(&burst);
        let mut heard = Vec::new();
        for _ in 0..2 + usize::from(counts) {
            loop {
                match client.recv() {
                    (b'D', body) => heard.push(decode_data_row(&body)[0].clone().unwrap()),
                    (b'C', body) if body.starts_with(b"UPDATE") => {
                        heard.push(String::from_utf8(body[..body.len() - 1].to_vec()).unwrap());
                    }
                    (b'E', body) => panic!("client {id} was refused {}", sqlstate(&body)),
                    (b'Z', _) => break,
                    _ => {}
                }
            }
        }
        let mut expected = vec![format!("{id}0"), format!("{id}0")];
        if counts {
            expected.push("UPDATE 1".to_owned());
        }
        assert_eq!(heard, expected, "client {id}");
    }

    /// PG-BIG-10 (docs/design/daemon.md section 1; `AC-MB.1.2`, `AC-T1.1.1`): a session that waits for its client
    /// goes where sockets are served, whole. Do: serve a Unix domain socket on four shards and log eight clients
    /// in, each with two prepared statements and the first in an open transaction. From one shard tell the
    /// placement of requests that fewer shards answer sooner, while every client goes on asking; commit the first
    /// client's transaction; then tell it of requests more shards answer sooner. Expect: the sessions come
    /// together on one shard, all but the one in its transaction before it ends and it too after, and spread over
    /// all four again; every answer right and in order throughout, from the statements prepared at the start;
    /// every UPDATE counted once; and nothing held or open once the clients left.
    #[test]
    fn t_pg_10_live_unix_sessions_follow_the_shards_that_serve_and_lose_nothing() {
        const CLIENTS: usize = 8;
        let dir = tempfile::tempdir().unwrap();
        let limit = Arc::new(AtomicU64::new(256 << 20));
        let budget = Budget::new(Box::new(Movable(limit)));
        let runtime = served_on(4, None);
        let serving = listener_in(dir.path(), &budget)
            .serve_unix(&runtime, &dir.path().join("run"), 15433, 64)
            .unwrap();
        let sock = serving.socket_path().to_path_buf();
        let login = || {
            let mut client = UnixPgClient::connect(&sock);
            client.login(PG_USER, PG_PASS);
            client
        };

        let mut setup = login();
        for table in [
            "CREATE TABLE moved (id INT NOT NULL, v INT NOT NULL, counted INT NOT NULL)",
            "ALTER TABLE moved ADD PRIMARY KEY (id)",
        ] {
            assert_eq!(setup.ask(&query(table)), Ok(vec![]));
        }
        for id in 1..=CLIENTS {
            let row = format!("INSERT INTO moved VALUES ({id}, {id}0, 0)");
            assert_eq!(setup.ask(&query(&row)), Ok(vec![]));
        }
        let mut clients: Vec<UnixPgClient> = (0..CLIENTS).map(|_| login()).collect();
        for client in &mut clients {
            let read = "SELECT v FROM moved WHERE id = $1";
            let count = "UPDATE moved SET counted = counted + 1 WHERE id = $1";
            let mut prepare = parse_frame("read", read, &[23]);
            prepare.extend(parse_frame("count", count, &[23]));
            prepare.extend(sync_frame());
            assert_eq!(client.ask(&prepare), Ok(vec![]));
        }
        assert_eq!(clients[0].ask(&query("BEGIN")), Ok(vec![]));

        let placement = serving.serving().placement();
        let (fewer, telling) = (
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
        );
        let (fewer_answer, goes_on) = (Arc::clone(&fewer), Arc::clone(&telling));
        let (done, told) = std::sync::mpsc::channel();
        // Far longer than any request the clients make, so theirs weigh next to nothing beside these.
        runtime
            .spawn_on(runtime.shard_ids()[0], async move {
                while goes_on.load(Ordering::Acquire) {
                    for _ in 0..64 {
                        let count = u64::try_from(placement.active_shards()).unwrap();
                        let took = if fewer_answer.load(Ordering::Acquire) {
                            1_000 + 1_000 * count
                        } else {
                            20_000 / count
                        };
                        placement.record_request(Duration::from_millis(took));
                    }
                    hyper_rt::futures::yield_now().await;
                }
                done.send(()).unwrap();
            })
            .unwrap();

        let open = || -> Vec<u64> {
            let open = serving.serving().open();
            open.into_iter().map(|(_, count)| count).collect()
        };
        let mut counted = 0usize;
        let mut asked_until = |clients: &mut Vec<UnixPgClient>,
                               settled: &dyn Fn(&[u64]) -> bool| {
            let guard = Instant::now() + HANG;
            let mut round = 0usize;
            while !settled(&open()) {
                assert!(Instant::now() < guard, "open by shard: {:?}", open());
                let counts = round.is_multiple_of(16);
                for (at, client) in clients.iter_mut().enumerate() {
                    round_of(client, at + 1, counts);
                }
                counted += usize::from(counts);
                round += 1;
            }
        };
        drop(setup);
        let most = |open: &[u64]| open.iter().copied().max().unwrap();
        asked_until(&mut clients, &|open| most(open) >= 7);
        assert_eq!(clients[0].ask(&query("COMMIT")), Ok(vec![]));
        asked_until(&mut clients, &|open| most(open) == 8);
        fewer.store(false, Ordering::Release);
        asked_until(&mut clients, &|open| open.iter().all(|count| *count > 0));
        telling.store(false, Ordering::Release);
        told.recv_timeout(HANG).unwrap();

        let counts = clients[0]
            .ask(&query("SELECT counted FROM moved ORDER BY id"))
            .unwrap();
        assert_eq!(counts, vec![vec![Some(counted.to_string())]; CLIENTS]);
        assert!(counted > 0);
        for mut client in clients {
            client.send(&frontend(b'X', &[]));
        }
        until_held(&budget, |held| held == 0);
        let guard = Instant::now() + HANG;
        while open() != [0; 4] {
            assert!(Instant::now() < guard, "open by shard: {:?}", open());
            std::thread::yield_now();
        }
        drop(serving);
        runtime.shutdown().unwrap();
    }

    /// The environment variable that tells a child of this binary it runs one test alone: on macOS a shard looks for
    /// its client's next request only while no other shard of the process is awake.
    const ALONE: &str = "AMPHORA_TEST_ALONE";

    /// docs/design/postgres.md section 2, "How a socket waits" (`AC-T1.1.1`, `AC-MB.1.2`): a session whose client is
    /// the only one its shard serves reads that client's next request itself, and nothing else changes. Do: serve a
    /// Unix domain socket on one shard that learns what a sleep costs, and ask it 2,000 rounds of one client alone;
    /// then of two by turns, one of them in a transaction; COPY a row in; send a CancelRequest; leave in the middle of
    /// a frame; and send a query and shut the client's side at once. Expect: the shard looked; every answer right and
    /// in order; every UPDATE counted once; the row copied there; the cancel's socket and the last client's closed,
    /// the latter after its whole answer; and nothing held or open at the end.
    #[test]
    fn t_pg_12_a_session_reads_its_lone_clients_next_request_itself_and_loses_nothing() {
        if std::env::var_os(ALONE).is_none() {
            let name = "unix_pg_tests::t_pg_12_a_session_reads_its_lone_clients_next_request_itself_and_loses_nothing";
            let run = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name, "--test-threads=1", "--nocapture"])
                .env(ALONE, "1")
                .output()
                .unwrap();
            let told = String::from_utf8_lossy(&run.stdout);
            let erred = String::from_utf8_lossy(&run.stderr);
            assert!(
                run.status.success() && told.contains("1 passed"),
                "{told}{erred}"
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let limit = Arc::new(AtomicU64::new(256 << 20));
        let budget = Budget::new(Box::new(Movable(limit)));
        let runtime = served_on(
            1,
            Some(WakeTracking {
                prior_ns: 10_000,
                shift: 4,
                idle_ratio: 1,
            }),
        );
        let serving = listener_in(dir.path(), &budget)
            .serve_unix(&runtime, &dir.path().join("run"), 15434, 64)
            .unwrap();
        let sock = serving.socket_path().to_path_buf();
        let login = || {
            let mut client = UnixPgClient::connect(&sock);
            client.login(PG_USER, PG_PASS);
            client
        };
        let prepared = || {
            let mut client = login();
            let read = "SELECT v FROM asked WHERE id = $1";
            let count = "UPDATE asked SET counted = counted + 1 WHERE id = $1";
            let mut prepare = parse_frame("read", read, &[23]);
            prepare.extend(parse_frame("count", count, &[23]));
            prepare.extend(sync_frame());
            assert_eq!(client.ask(&prepare), Ok(vec![]));
            client
        };
        let mut setup = login();
        for statement in [
            "CREATE TABLE asked (id INT NOT NULL, v INT NOT NULL, counted INT NOT NULL)",
            "ALTER TABLE asked ADD PRIMARY KEY (id)",
            "INSERT INTO asked VALUES (1, 10, 0), (2, 20, 0)",
        ] {
            assert_eq!(setup.ask(&query(statement)), Ok(vec![]));
        }
        drop(setup);

        let mut one = prepared();
        for round in 0..2_000usize {
            round_of(&mut one, 1, round.is_multiple_of(16));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        runtime
            .spawn_on(runtime.shard_ids()[0], async move {
                let counters = hyper_rt::registry::with_current(|shard| shard.counters());
                tx.send(counters.unwrap()).unwrap();
            })
            .unwrap();
        let counters = rx.recv_timeout(HANG).unwrap();
        assert!(
            counters.spin_hits + counters.spin_misses > 0,
            "it never looked: {counters:?}"
        );

        let mut other = prepared();
        assert_eq!(other.ask(&query("BEGIN")), Ok(vec![]));
        for round in 0..200usize {
            round_of(&mut one, 1, round.is_multiple_of(16));
            round_of(&mut other, 2, round.is_multiple_of(16));
        }
        assert_eq!(other.ask(&query("COMMIT")), Ok(vec![]));

        one.send(&query("COPY asked FROM STDIN"));
        while one.recv().0 != b'G' {}
        one.send(&frontend(b'd', b"3\t30\t7\n"));
        assert_eq!(one.ask(&frontend(b'c', &[])), Ok(vec![]));

        let mut cancel = StdUnixStream::connect(&sock).unwrap();
        cancel.set_read_timeout(Some(HANG)).unwrap();
        // CancelRequest: its length, the code 80877102, a process and a key (protocol-message-formats).
        cancel
            .write_all(&[0, 0, 0, 16, 4, 210, 22, 46, 0, 0, 0, 1, 0, 0, 0, 1])
            .unwrap();
        assert_eq!(cancel.read(&mut [0u8; 1]).unwrap(), 0, "answered a cancel");

        let mut gone = prepared();
        round_of(&mut gone, 2, false);
        gone.send(&query("SELECT 1")[..3]);
        drop(gone);

        let rows = |ids: [[i32; 2]; 3]| -> Vec<Vec<Option<String>>> {
            ids.iter()
                .map(|row| row.iter().map(|cell| Some(cell.to_string())).collect())
                .collect()
        };
        other.send(&query("SELECT id, counted FROM asked ORDER BY id"));
        other.stream.shutdown(std::net::Shutdown::Write).unwrap();
        let mut heard = Vec::new();
        loop {
            match other.recv() {
                (b'D', body) => heard.push(decode_data_row(&body)),
                (b'Z', _) => break,
                _ => {}
            }
        }
        assert_eq!(heard, rows([[1, 125 + 13], [2, 13], [3, 7]]));
        assert_eq!(other.stream.read(&mut [0u8; 1]).unwrap(), 0, "left open");

        one.send(&frontend(b'X', &[]));
        until_held(&budget, |held| held == 0);
        let guard = Instant::now() + HANG;
        while serving.serving().open().iter().any(|(_, open)| *open > 0) {
            assert!(Instant::now() < guard, "{:?}", serving.serving().open());
            std::thread::yield_now();
        }
        drop(serving);
        runtime.shutdown().unwrap();
    }

    /// The environment variable naming the directory a child of this binary runs a test of few descriptors in: the
    /// limit is the process's, and so would hold for every test beside it.
    const FEW_DESCRIPTORS: &str = "AMPHORA_TEST_FEW_DESCRIPTORS";

    /// Sends a word for every event that says an accept failed.
    #[derive(Clone)]
    struct Accepts(std::sync::mpsc::Sender<()>);

    impl Write for Accepts {
        fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
            if line.windows(13).any(|word| word == b"accept_failed") {
                let _ = self.0.send(());
            }
            Ok(line.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// PG-BIG-10 (CLAUDE.md section 2; REV-MAIN-L92-L97 B2): running out of descriptors does not end a
    /// shared-memory listener. Do: in a process of its own, serve one on two shards with no client; use every
    /// descriptor the process may have but the one a client connects with, twice over; then let them all go and
    /// connect once more. Expect: each failed accept told, and the last client logged in and answered.
    #[test]
    fn t_pg_shm_accepts_again_once_the_process_has_descriptors() {
        let name = "unix_pg_tests::t_pg_shm_accepts_again_once_the_process_has_descriptors";
        let Some(dir) = std::env::var_os(FEW_DESCRIPTORS).map(PathBuf::from) else {
            let dir = tempfile::tempdir().unwrap();
            let ran = Command::new(std::env::current_exe().unwrap())
                .args([name, "--exact", "--nocapture", "--test-threads=1"])
                .env(FEW_DESCRIPTORS, dir.path())
                .output()
                .unwrap();
            let (said, told) = (
                String::from_utf8_lossy(&ran.stdout),
                String::from_utf8_lossy(&ran.stderr),
            );
            assert!(
                ran.status.success() && said.contains("1 passed"),
                "{said}\n{told}"
            );
            assert!(
                told.contains("could not accept a PostgreSQL shared-memory client"),
                "{told}"
            );
            return;
        };
        let (tell, failed) = std::sync::mpsc::channel();
        let events = tracing_subscriber::fmt().with_writer(std::sync::Mutex::new(Accepts(tell)));
        tracing::subscriber::set_global_default(events.finish()).unwrap();

        let path = dir.join("pg.ring");
        let budget = Budget::new(Box::new(Movable(Arc::new(AtomicU64::new(u64::MAX)))));
        let runtime = served_on(2, None);
        let serving = listener_in(&dir, &budget)
            .serve_shm(&runtime, &path)
            .unwrap();

        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
        let most = getrlimit(Resource::Nofile).maximum;
        let few = Rlimit {
            current: Some(256),
            maximum: most,
        };
        setrlimit(Resource::Nofile, few).unwrap();
        let null = || std::fs::File::open("/dev/null");
        let mut held: Vec<std::fs::File> = std::iter::from_fn(|| null().ok()).collect();
        let mut waiting = Vec::new();
        for _ in 0..2 {
            held.pop().unwrap();
            let path = path.clone();
            // Told that it was let go, or served once there is room: which, is the system's to choose.
            waiting.push(std::thread::spawn(move || {
                drop(ShmChannel::connect_blocking(&path));
            }));
            failed.recv_timeout(HANG).unwrap();
            held.extend(std::iter::from_fn(|| null().ok()));
        }
        drop(held);
        for client in waiting {
            client.join().unwrap();
        }
        let mut client = ShmPgClient::attach(&path);
        client.login(PG_USER, PG_PASS);
        assert_eq!(
            client.ask(&query("SELECT 7")),
            Ok(vec![vec![Some("7".to_owned())]])
        );
        drop(client);
        drop(serving);
        runtime.shutdown().unwrap();
    }

    fn unix_only(dir: &Path) -> PgLocal {
        PgLocal {
            unix_dir: Some(dir.to_path_buf()),
            shm: None,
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
            Daemon::start_versioned_with_pg_local(uds_spec(&data_dir), unix_only(&unix_dir))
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
        let daemon = Daemon::start_versioned_with_pg_local(spec, unix_only(&unix_dir)).unwrap();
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
