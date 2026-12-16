//! W48A-1 end-to-end integration tests: live `psql` (TCP + UDS) and `--pg-shm` queries for
//! `current_database()`, `pg_catalog.pg_database`, `\l`, `3D000`/`57P03`, RAII session
//! refcounting, and shared multi-group `postgres-raft.log` across standalone and 3-node
//! replicated daemons (`R48 §4.1–4.6`).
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

#[cfg(unix)]
mod w48a_pg_databases_tests {
    use std::net::{Ipv4Addr, SocketAddr, TcpListener};
    use std::path::Path;
    use std::process::Command;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::postgres::catalog::{DatabaseRow, DatabaseState, RangeMap};
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::scram;
    use amphora::reshard::{GroupId, NodeId};
    use amphora::serve;
    use amphora_api::replication::Durability;
    use hmac::{Hmac, Mac};
    use hyper_rt::shm::{ShmChannel, ShmError};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w48a-live-secret-19";

    fn free_port() -> u16 {
        TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn test_roles() -> StoredRoles {
        StoredRoles::single_user(PG_USER, PG_PASS, true).unwrap()
    }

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

    fn startup_packet(user: &str, database: &str) -> Vec<u8> {
        let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
        body.extend_from_slice(format!("user\0{user}\0database\0{database}\0\0").as_bytes());
        let mut p = u32::try_from(body.len() + 4)
            .unwrap()
            .to_be_bytes()
            .to_vec();
        p.extend_from_slice(&body);
        p
    }

    fn decode_data_row(body: &[u8]) -> Vec<Option<String>> {
        let cols = u16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
        let mut p = 2usize;
        let mut row = Vec::with_capacity(cols);
        for _ in 0..cols {
            let len = i32::from_be_bytes(body[p..p + 4].try_into().unwrap());
            p += 4;
            if len < 0 {
                row.push(None);
            } else {
                let n = usize::try_from(len).unwrap();
                row.push(Some(String::from_utf8(body[p..p + n].to_vec()).unwrap()));
                p += n;
            }
        }
        row
    }

    fn sqlstate(body: &[u8]) -> String {
        body.split(|&b| b == 0)
            .find_map(|f| f.strip_prefix(b"C"))
            .map(|c| String::from_utf8_lossy(c).into_owned())
            .unwrap_or_default()
    }

    struct ShmWire {
        ch: ShmChannel,
        buf: Vec<u8>,
    }

    impl ShmWire {
        fn attach(path: &Path) -> Self {
            Self {
                ch: ShmChannel::connect_blocking(path).unwrap(),
                buf: Vec::new(),
            }
        }

        fn send(&mut self, bytes: &[u8]) {
            let max = self.ch.max_message_bytes();
            let mut off = 0;
            while off < bytes.len() {
                let end = (off + max).min(bytes.len());
                self.ch
                    .send_blocking(&bytes[off..end], Some(Duration::from_secs(10)))
                    .unwrap();
                off = end;
            }
        }

        fn recv(&mut self) -> (u8, Vec<u8>) {
            loop {
                if self.buf.len() >= 5 {
                    let len = u32::from_be_bytes(self.buf[1..5].try_into().unwrap()) as usize;
                    if self.buf.len() > len {
                        let tag = self.buf[0];
                        let body = self.buf[5..1 + len].to_vec();
                        self.buf.drain(..1 + len);
                        return (tag, body);
                    }
                }
                let mut chunk = vec![0u8; self.ch.max_message_bytes()];
                let n = match self
                    .ch
                    .recv_blocking(&mut chunk, Some(Duration::from_secs(10)))
                {
                    Ok(n) => n,
                    Err(ShmError::PeerDisconnected) => 0,
                    Err(err) => panic!("shm recv error: {err}"),
                };
                assert!(n > 0, "unexpected EOF on --pg-shm channel");
                self.buf.extend_from_slice(&chunk[..n]);
            }
        }

        fn connect_scram(
            path: &Path,
            user: &str,
            pass: &str,
            database: &str,
        ) -> Result<Self, String> {
            let mut c = Self::attach(path);
            c.send(&startup_packet(user, database));
            let (tag, _) = c.recv();
            assert_eq!(tag, b'R');
            let client_nonce = "w48ashmnonce0123456789";
            let client_first_bare = format!("n={user},r={client_nonce}");
            let client_first = format!("n,,{client_first_bare}");
            let mut sasl = b"SCRAM-SHA-256\0".to_vec();
            sasl.extend_from_slice(&i32::try_from(client_first.len()).unwrap().to_be_bytes());
            sasl.extend_from_slice(client_first.as_bytes());
            c.send(&frontend(b'p', &sasl));
            let (tag, body) = c.recv();
            assert_eq!(tag, b'R');
            let server_first = std::str::from_utf8(&body[4..]).unwrap().to_owned();
            let (mut s_nonce, mut salt_b64, mut iters) = (String::new(), String::new(), 4096u32);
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
            let salted = pg_salted_password(pass, &salt, iters);
            let client_key = pg_hmac(&salted, b"Client Key");
            let stored_key: [u8; 32] = Sha256::digest(client_key).into();
            let without_proof = format!("c=biws,r={s_nonce}");
            let auth_msg = format!("{client_first_bare},{server_first},{without_proof}");
            let client_sig = pg_hmac(&stored_key, auth_msg.as_bytes());
            let mut proof = [0u8; 32];
            for i in 0..32 {
                proof[i] = client_key[i] ^ client_sig[i];
            }
            let client_final = format!("{without_proof},p={}", scram::base64_encode(&proof));
            c.send(&frontend(b'p', client_final.as_bytes()));
            loop {
                match c.recv() {
                    (b'Z', _) => return Ok(c),
                    (b'E', body) => return Err(sqlstate(&body)),
                    _ => {}
                }
            }
        }

        fn query(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            self.send(&frontend(b'Q', &body));
            let mut rows = Vec::new();
            loop {
                let (tag, body) = self.recv();
                assert_ne!(
                    tag,
                    b'E',
                    "shm query `{sql}` failed: {}",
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

    fn find_psql() -> Option<&'static str> {
        ["/opt/homebrew/bin/psql", "/usr/local/bin/psql", "psql"]
            .into_iter()
            .find(|&candidate| {
                Command::new(candidate)
                    .arg("--version")
                    .output()
                    .is_ok_and(|o| o.status.success())
            })
    }

    fn run_psql(
        psql: &str,
        host: &str,
        port: u16,
        database: &str,
        args: &[&str],
    ) -> std::process::Output {
        Command::new(psql)
            .env("PGPASSWORD", PG_PASS)
            .env("PGCONNECT_TIMEOUT", "10")
            .args([
                "-X",
                "-h",
                host,
                "-p",
                &port.to_string(),
                "-U",
                PG_USER,
                "-d",
                database,
            ])
            .args(args)
            .output()
            .unwrap()
    }

    fn assert_live_pg_surface(psql: &str, tcp_port: u16, unix_dir: &Path, shm_path: &Path) {
        // 1. Real `psql` over TCP: current_database(), pg_database, \l, role fallback, 3D000.
        let out = run_psql(
            psql,
            "127.0.0.1",
            tcp_port,
            "postgres",
            &["-At", "-c", "SELECT current_database();"],
        );
        assert!(
            out.status.success(),
            "TCP current_database failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "postgres");

        let out = run_psql(
            psql,
            "127.0.0.1",
            tcp_port,
            PG_USER,
            &["-At", "-c", "SELECT current_database();"],
        );
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "postgres");

        let out = run_psql(
            psql,
            "127.0.0.1",
            tcp_port,
            "postgres",
            &["-At", "-c", "SELECT oid, datname FROM pg_database;"],
        );
        assert!(
            out.status.success(),
            "TCP pg_database failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "5|postgres");

        let out = run_psql(psql, "127.0.0.1", tcp_port, "postgres", &["-c", "\\l"]);
        let l_stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "TCP psql \\l failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            l_stdout.contains("postgres") && l_stdout.contains("UTF8"),
            "unexpected TCP \\l output:\n{l_stdout}"
        );

        let bad = run_psql(
            psql,
            "127.0.0.1",
            tcp_port,
            "missing_db",
            &["-At", "-c", "SELECT 1;"],
        );
        assert!(!bad.status.success());
        assert!(
            String::from_utf8_lossy(&bad.stderr).contains("database \"missing_db\" does not exist"),
            "unexpected stderr: {}",
            String::from_utf8_lossy(&bad.stderr)
        );

        // 2. Real `psql` over UDS: current_database(), pg_database, \l.
        let unix_host = unix_dir.to_str().unwrap();
        let out = run_psql(
            psql,
            unix_host,
            tcp_port,
            "postgres",
            &["-At", "-c", "SELECT current_database();"],
        );
        assert!(
            out.status.success(),
            "UDS current_database failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "postgres");

        let out = run_psql(
            psql,
            unix_host,
            tcp_port,
            "postgres",
            &["-At", "-c", "SELECT oid, datname FROM pg_database;"],
        );
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "5|postgres");

        let out = run_psql(psql, unix_host, tcp_port, "postgres", &["-c", "\\l"]);
        assert!(
            out.status.success(),
            "UDS psql \\l failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("postgres"));

        // 3. Real `--pg-shm` client: current_database(), pg_database, and 3D000 refusal.
        let mut shm = ShmWire::connect_scram(shm_path, PG_USER, PG_PASS, "postgres").unwrap();
        assert_eq!(
            shm.query("SELECT current_database()"),
            vec![vec![Some("postgres".to_owned())]]
        );
        assert_eq!(
            shm.query("SELECT oid, datname FROM pg_database"),
            vec![vec![Some("5".to_owned()), Some("postgres".to_owned())]]
        );
        assert_eq!(
            ShmWire::connect_scram(shm_path, PG_USER, PG_PASS, "missing_db")
                .err()
                .as_deref(),
            Some("3D000")
        );
        drop(shm);
    }

    #[test]
    fn w48a_1_live_standalone_psql_tcp_uds_and_shm() {
        let psql = find_psql().expect("psql must be installed on host for live W48A-1 proof");
        let dir = tempfile::tempdir().unwrap();
        let unix_dir = dir.path().join("run");
        let shm_path = dir.path().join("pg.ring");
        let mut spec = ServerSpec::local(dir.path().join("data"));
        spec.native_listen = None;
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.install_signals = false;
        spec.cores = Some(2);
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.pg_roles = Some(test_roles());
        spec.pg_tls_mode = PgTlsMode::Optional;
        spec.deadline = Duration::from_secs(10);

        let daemon = Daemon::start_versioned_with_pg_local(
            spec,
            PgLocal {
                unix_dir: Some(unix_dir.clone()),
                shm: Some(shm_path.clone()),
            },
        )
        .unwrap();
        let tcp_port = daemon.pg_addr().unwrap().port();
        assert_live_pg_surface(psql, tcp_port, &unix_dir, &shm_path);

        // Verify 57P03 refusal on a `Creating` catalog entry via live TCP & --pg-shm.
        let dbs = daemon.pg_databases().unwrap();
        let mut next = (*dbs.catalog()).clone();
        next.epoch = 1;
        next.databases.insert(
            "creating_db".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16384,
                name: "creating_db".to_owned(),
                owner: PG_USER.to_owned(),
                state: DatabaseState::Creating { op: 1 },
                home: GroupId(2),
                lead: NodeId(1),
                ranges: RangeMap::default(),
            }),
        );
        dbs.set_catalog(Arc::new(next));

        assert_eq!(
            ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, "creating_db")
                .err()
                .as_deref(),
            Some("57P03")
        );
        // Live `pg_database` immediately shows the new row via real `psql`.
        let out = run_psql(
            psql,
            "127.0.0.1",
            tcp_port,
            "postgres",
            &[
                "-At",
                "-c",
                "SELECT oid, datname, datallowconn FROM pg_database ORDER BY oid;",
            ],
        );
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            "5|postgres|t\n16384|creating_db|f"
        );

        // Wait briefly for detached session drop to settle and verify zero session leak.
        let until = Instant::now() + Duration::from_secs(5);
        while dbs.control().sessions() > 0 && Instant::now() < until {
            std::thread::park_timeout(Duration::from_millis(10));
        }
        assert_eq!(dbs.control().sessions(), 0);
        daemon.shutdown().unwrap();
    }

    #[test]
    fn w48a_1_live_3node_replicated_psql_tcp_uds_and_shm() {
        let psql = find_psql().expect("psql must be installed on host for live W48A-1 proof");
        let dir = tempfile::tempdir().unwrap();
        let secret = b"w48a-3node-cluster-secret-0123456789".to_vec();
        let native_ports: [u16; 3] = [free_port(), free_port(), free_port()];
        let members: Vec<serve::Member> = (1..=3u64)
            .map(|id| serve::Member {
                node: id,
                addr: format!(
                    "127.0.0.1:{}",
                    native_ports[usize::try_from(id - 1).unwrap()]
                ),
            })
            .collect();

        let mut daemons = Vec::new();
        let mut unix_dirs = Vec::new();
        let mut shm_paths = Vec::new();
        for id in 1..=3u64 {
            let idx = usize::try_from(id - 1).unwrap();
            let node_dir = dir.path().join(format!("node-{id}"));
            let unix_dir = dir.path().join(format!("run-{id}"));
            let shm_path = dir.path().join(format!("pg-{id}.ring"));
            let mut spec = ServerSpec::local(node_dir);
            spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
            spec.native_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, native_ports[idx])));
            spec.local_owner = None;
            spec.metrics_listen = None;
            spec.install_signals = false;
            spec.cores = Some(2);
            spec.pg_roles = Some(test_roles());
            spec.pg_tls_mode = PgTlsMode::Optional;
            spec.cluster_secret = Some(secret.clone());
            spec.deadline = Duration::from_secs(15);
            spec.cluster = ClusterMode::Replicated {
                node_id: id,
                voters: vec![1, 2, 3],
                peers: members.clone(),
                region: None,
                durability: Durability::Persisted,
                quorum_guard: false,
            };
            let daemon = Daemon::start_with_pg_local(
                spec,
                PgLocal {
                    unix_dir: Some(unix_dir.clone()),
                    shm: Some(shm_path.clone()),
                },
            )
            .unwrap();
            let cap = daemon
                .pg_shared_log_capacity()
                .expect("replicated daemon must open shared multi-group postgres-raft.log");
            assert!(
                cap >= 41,
                "expected block-derived shared log capacity >= 41 on node {id}, got {cap}"
            );
            daemons.push(daemon);
            unix_dirs.push(unix_dir);
            shm_paths.push(shm_path);
        }

        // Wait until a leader is elected for the PG control group (`wait_leader` is event-driven).
        let deadline = Instant::now() + Duration::from_secs(20);
        let leader_node = daemons[0]
            .pg_databases()
            .unwrap()
            .control()
            .home()
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(0, deadline)
            .expect("PG control group failed to elect leader");
        let leader_idx = usize::try_from(leader_node.leader.checked_sub(1).unwrap()).unwrap();

        let leader_port = daemons[leader_idx].pg_addr().unwrap().port();
        assert_live_pg_surface(
            psql,
            leader_port,
            &unix_dirs[leader_idx],
            &shm_paths[leader_idx],
        );

        // Commit a real replicated table via psql on the leader and verify readback on a follower.
        let ddl = run_psql(
            psql,
            "127.0.0.1",
            leader_port,
            "postgres",
            &[
                "-At",
                "-c",
                "CREATE TABLE w48a_live (id integer NOT NULL, tag text); ALTER TABLE w48a_live ADD PRIMARY KEY (id); INSERT INTO w48a_live VALUES (1, current_database());",
            ],
        );
        assert!(
            ddl.status.success(),
            "replicated INSERT current_database() failed: {}",
            String::from_utf8_lossy(&ddl.stderr)
        );
        let follower_idx = (leader_idx + 1) % 3;
        let follower_port = daemons[follower_idx].pg_addr().unwrap().port();
        let read = run_psql(
            psql,
            "127.0.0.1",
            follower_port,
            "postgres",
            &["-At", "-c", "SELECT id, tag FROM w48a_live;"],
        );
        assert!(
            read.status.success(),
            "follower read failed: {}",
            String::from_utf8_lossy(&read.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&read.stdout).trim(), "1|postgres");

        for d in daemons {
            let dbs = d.pg_databases().unwrap();
            let until = Instant::now() + Duration::from_secs(5);
            while dbs.control().sessions() > 0 && Instant::now() < until {
                std::thread::park_timeout(Duration::from_millis(10));
            }
            assert_eq!(dbs.control().sessions(), 0);
            d.shutdown().unwrap();
        }
    }
}
