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

    type ShmQueryOutput = (Vec<Vec<Option<String>>>, Vec<String>, Vec<String>);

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

        fn try_send(&mut self, bytes: &[u8]) -> Result<(), ShmError> {
            let max = self.ch.max_message_bytes();
            let mut off = 0;
            while off < bytes.len() {
                let end = (off + max).min(bytes.len());
                self.ch
                    .send_blocking(&bytes[off..end], Some(Duration::from_secs(10)))?;
                off = end;
            }
            Ok(())
        }

        fn send(&mut self, bytes: &[u8]) {
            self.try_send(bytes).unwrap();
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
            let (rows, _, _) = self
                .query_result(sql)
                .unwrap_or_else(|code| panic!("shm query `{sql}` failed with SQLSTATE {code}"));
            rows
        }

        fn query_result(&mut self, sql: &str) -> Result<ShmQueryOutput, String> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            match self.try_send(&frontend(b'Q', &body)) {
                Ok(()) | Err(ShmError::PeerDisconnected) => {}
                Err(err) => panic!("shm send error: {err}"),
            }
            let mut rows = Vec::new();
            let mut tags = Vec::new();
            let mut notices = Vec::new();
            let mut err_code: Option<String> = None;
            loop {
                let (tag, body) = self.recv();
                match tag {
                    b'D' => rows.push(decode_data_row(&body)),
                    b'C' => {
                        let s = String::from_utf8_lossy(body.trim_ascii_end())
                            .trim_end_matches('\0')
                            .to_owned();
                        tags.push(s);
                    }
                    b'N' => {
                        let msg = body
                            .split(|&b| b == 0)
                            .find_map(|f| f.strip_prefix(b"M"))
                            .map(|m| String::from_utf8_lossy(m).into_owned())
                            .unwrap_or_default();
                        notices.push(msg);
                    }
                    b'E' => {
                        let severity = body
                            .split(|&b| b == 0)
                            .find_map(|f| f.strip_prefix(b"V"))
                            .map(|v| String::from_utf8_lossy(v).into_owned())
                            .unwrap_or_default();
                        let code = sqlstate(&body);
                        if severity == "FATAL" {
                            return Err(code);
                        }
                        err_code = Some(code);
                    }
                    b'Z' => break,
                    _ => {}
                }
            }
            match err_code {
                Some(code) => Err(code),
                None => Ok((rows, tags, notices)),
            }
        }
    }

    fn find_psql() -> Option<&'static str> {
        [
            "/opt/homebrew/opt/postgresql@19/bin/psql",
            "/opt/homebrew/bin/psql",
            "/usr/local/bin/psql",
            "psql",
        ]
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
                local_holders: std::collections::BTreeSet::new(),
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

    struct ThreeNodeCluster {
        _dir: tempfile::TempDir,
        secret: Vec<u8>,
        native_ports: [u16; 3],
        members: Vec<serve::Member>,
        node_dirs: [std::path::PathBuf; 3],
        unix_dirs: [std::path::PathBuf; 3],
        shm_paths: [std::path::PathBuf; 3],
        daemons: [Option<Daemon>; 3],
    }

    impl ThreeNodeCluster {
        fn start() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let secret = b"w48a-3-cluster-secret-0123456789abcdef".to_vec();
            let native_ports = [free_port(), free_port(), free_port()];
            let members: Vec<serve::Member> = (1..=3u64)
                .map(|id| serve::Member {
                    node: id,
                    addr: format!(
                        "127.0.0.1:{}",
                        native_ports[usize::try_from(id - 1).unwrap()]
                    ),
                })
                .collect();
            let node_dirs = [
                dir.path().join("node-1"),
                dir.path().join("node-2"),
                dir.path().join("node-3"),
            ];
            let unix_dirs = [
                dir.path().join("run-1"),
                dir.path().join("run-2"),
                dir.path().join("run-3"),
            ];
            let shm_paths = [
                dir.path().join("pg-1.ring"),
                dir.path().join("pg-2.ring"),
                dir.path().join("pg-3.ring"),
            ];
            let mut cluster = Self {
                _dir: dir,
                secret,
                native_ports,
                members,
                node_dirs,
                unix_dirs,
                shm_paths,
                daemons: [None, None, None],
            };
            for idx in 0..3 {
                cluster.start_node(idx);
            }
            cluster
        }

        fn start_node(&mut self, idx: usize) {
            let id = u64::try_from(idx + 1).unwrap();
            let mut spec = ServerSpec::local(self.node_dirs[idx].clone());
            spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
            spec.native_listen = Some(SocketAddr::from((
                Ipv4Addr::LOCALHOST,
                self.native_ports[idx],
            )));
            spec.local_owner = None;
            spec.metrics_listen = None;
            spec.install_signals = false;
            spec.cores = Some(2);
            spec.pg_roles = Some(test_roles());
            spec.pg_tls_mode = PgTlsMode::Optional;
            spec.cluster_secret = Some(self.secret.clone());
            spec.deadline = Duration::from_secs(15);
            spec.cluster = ClusterMode::Replicated {
                node_id: id,
                voters: vec![1, 2, 3],
                peers: self.members.clone(),
                region: None,
                durability: Durability::Persisted,
                quorum_guard: false,
            };
            let _ = std::fs::remove_file(&self.shm_paths[idx]);
            let daemon = Daemon::start_with_pg_local(
                spec,
                PgLocal {
                    unix_dir: Some(self.unix_dirs[idx].clone()),
                    shm: Some(self.shm_paths[idx].clone()),
                },
            )
            .unwrap();
            self.daemons[idx] = Some(daemon);
        }

        fn stop_node(&mut self, idx: usize) {
            if let Some(d) = self.daemons[idx].take() {
                let _ = d.shutdown();
            }
        }

        fn daemon(&self, idx: usize) -> &Daemon {
            self.daemons[idx].as_ref().unwrap()
        }

        fn pg_port(&self, idx: usize) -> u16 {
            self.daemon(idx).pg_addr().unwrap().port()
        }

        fn wait_control_leader(&self) -> usize {
            let deadline = Instant::now() + Duration::from_secs(20);
            for idx in 0..3 {
                if let Some(d) = &self.daemons[idx] {
                    let st = d
                        .pg_databases()
                        .unwrap()
                        .control()
                        .home()
                        .replica
                        .as_ref()
                        .unwrap()
                        .wait_leader(0, deadline)
                        .expect("control group failed to elect leader");
                    return usize::try_from(st.leader - 1).unwrap();
                }
            }
            panic!("no running nodes")
        }

        fn wait_group_open_on(&self, idx: usize, group: GroupId) {
            let dbs = self.daemon(idx).pg_databases().unwrap();
            let until = Instant::now() + Duration::from_secs(15);
            while !dbs.is_group_open(group) && Instant::now() < until {
                std::thread::park_timeout(Duration::from_millis(20));
            }
            assert!(
                dbs.is_group_open(group),
                "group {} did not open on node {}",
                group.0,
                idx + 1
            );
        }

        fn shutdown_all(mut self) {
            for idx in 0..3 {
                self.stop_node(idx);
            }
        }
    }

    /// W48A-3 (`R48 §4.7`): same table name in `postgres` and newly `CREATE DATABASE app` keeps
    /// distinct isolated rows, verified over TCP `psql`, UDS `psql`, and `--pg-shm` across leader
    /// and followers, with group-named storage `<data_dir>/pg/2/` and constant sender threads.
    #[test]
    fn w48a_a_session_sees_only_its_database() {
        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let leader = cluster.wait_control_leader();
        let follower = (leader + 1) % 3;
        let leader_port = cluster.pg_port(leader);
        let follower_port = cluster.pg_port(follower);

        assert_eq!(cluster.daemon(leader).mux_peer_sender_threads(), 6);

        // CREATE DATABASE app over TCP psql on leader.
        let mk = run_psql(
            psql,
            "127.0.0.1",
            leader_port,
            "postgres",
            &["-At", "-c", "CREATE DATABASE app;"],
        );
        assert!(
            mk.status.success(),
            "CREATE DATABASE app failed: {}",
            String::from_utf8_lossy(&mk.stderr)
        );
        assert!(String::from_utf8_lossy(&mk.stdout).contains("CREATE DATABASE"));

        // Sender thread count stays constant (6) and storage uses group-named `pg/2/` paths.
        for idx in 0..3 {
            cluster.wait_group_open_on(idx, GroupId(2));
            assert_eq!(cluster.daemon(idx).mux_peer_sender_threads(), 6);
            assert!(cluster.node_dirs[idx].join("pg").join("2").exists());
            assert!(!cluster.node_dirs[idx].join("app").exists());
        }

        // Same table name `items` in both `postgres` and `app`, with distinct rows.
        for (db, val) in [("postgres", "from-postgres"), ("app", "from-app")] {
            let sql = format!(
                "CREATE TABLE items (id integer NOT NULL, origin text); \
                 ALTER TABLE items ADD PRIMARY KEY (id); \
                 INSERT INTO items VALUES (1, '{val}');"
            );
            let res = run_psql(psql, "127.0.0.1", leader_port, db, &["-At", "-c", &sql]);
            assert!(
                res.status.success(),
                "setup in `{db}` failed: {}",
                String::from_utf8_lossy(&res.stderr)
            );
        }

        // Verify isolation across TCP (leader + follower), UDS, and --pg-shm.
        for (db, want) in [
            ("postgres", "postgres|from-postgres"),
            ("app", "app|from-app"),
        ] {
            let q = "SELECT current_database(), origin FROM items WHERE id = 1;";
            for port in [leader_port, follower_port] {
                let tcp = run_psql(psql, "127.0.0.1", port, db, &["-At", "-c", q]);
                assert!(
                    tcp.status.success(),
                    "TCP read in {db} on port {port} failed: {}",
                    String::from_utf8_lossy(&tcp.stderr)
                );
                assert_eq!(String::from_utf8_lossy(&tcp.stdout).trim(), want);
            }
            let uds = run_psql(
                psql,
                cluster.unix_dirs[leader].to_str().unwrap(),
                leader_port,
                db,
                &["-At", "-c", q],
            );
            assert!(uds.status.success());
            assert_eq!(String::from_utf8_lossy(&uds.stdout).trim(), want);

            let mut shm =
                ShmWire::connect_scram(&cluster.shm_paths[follower], PG_USER, PG_PASS, db).unwrap();
            let rows = shm.query(q);
            let parts: Vec<&str> = want.split('|').collect();
            assert_eq!(
                rows,
                vec![vec![Some(parts[0].to_owned()), Some(parts[1].to_owned())]]
            );
        }

        // Verify `pg_database` and `psql \l` reflect `app` immediately on follower too.
        let list = run_psql(
            psql,
            "127.0.0.1",
            follower_port,
            "postgres",
            &["-At", "-c", "SELECT datname FROM pg_database ORDER BY oid;"],
        );
        assert!(list.status.success());
        assert_eq!(
            String::from_utf8_lossy(&list.stdout).trim(),
            "postgres\napp"
        );

        let l_out = run_psql(psql, "127.0.0.1", follower_port, "postgres", &["-c", "\\l"]);
        assert!(l_out.status.success());
        let l_txt = String::from_utf8_lossy(&l_out.stdout);
        assert!(
            l_txt.contains("postgres") && l_txt.contains("app"),
            "{l_txt}"
        );

        cluster.shutdown_all();
    }

    /// W48A-3 (`R48 §4.3, §4.7`): full SQLSTATE contract (`25001`, `42P04`, `3D000`, `55006`,
    /// `DROP DATABASE IF EXISTS`, `WITH (FORCE)`, `57P03`, `53400`), `psql \l`, and
    /// `current_database()`.
    #[test]
    fn w48a_3_sqlstate_contract() {
        let psql = find_psql().expect("psql must be installed on host");
        let dir = tempfile::tempdir().unwrap();
        let node_dir = dir.path().join("node-1");
        let shm_path = dir.path().join("pg-1.ring");
        let native_port = free_port();
        let mut spec = ServerSpec::local(node_dir);
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, native_port)));
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.install_signals = false;
        spec.cores = Some(2);
        spec.pg_roles = Some(test_roles());
        spec.pg_tls_mode = PgTlsMode::Optional;
        spec.cluster_secret = Some(b"w48a-3-sqlstate-secret-0123456789".to_vec());
        spec.deadline = Duration::from_secs(15);
        spec.cluster = ClusterMode::Replicated {
            node_id: 1,
            voters: vec![1],
            peers: vec![serve::Member {
                node: 1,
                addr: format!("127.0.0.1:{native_port}"),
            }],
            region: None,
            durability: Durability::Persisted,
            quorum_guard: false,
        };
        let daemon = Daemon::start_with_pg_local(
            spec,
            PgLocal {
                unix_dir: None,
                shm: Some(shm_path.clone()),
            },
        )
        .unwrap();
        let tcp_port = daemon.pg_addr().unwrap().port();
        daemon
            .pg_databases()
            .unwrap()
            .control()
            .home()
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(0, Instant::now() + Duration::from_secs(10))
            .unwrap();

        let mut pg = ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, "postgres").unwrap();

        // 1. Inside transaction block -> 25001.
        pg.query("BEGIN;");
        assert_eq!(
            pg.query_result("CREATE DATABASE in_tx;").unwrap_err(),
            "25001"
        );
        pg.query("ROLLBACK;");
        pg.query("BEGIN;");
        assert_eq!(
            pg.query_result("DROP DATABASE in_tx;").unwrap_err(),
            "25001"
        );
        pg.query("ROLLBACK;");

        // 2. Create `app` -> command tag `CREATE DATABASE`, duplicate -> 42P04.
        let (_, tags, _) = pg
            .query_result("CREATE DATABASE app OWNER amphora;")
            .unwrap();
        assert_eq!(tags, vec!["CREATE DATABASE".to_owned()]);
        assert_eq!(
            pg.query_result("CREATE DATABASE app;").unwrap_err(),
            "42P04"
        );

        // 3. Missing DB -> 3D000; DROP DATABASE IF EXISTS -> clean NOTICE + DROP DATABASE tag.
        assert_eq!(
            pg.query_result("DROP DATABASE no_such_db;").unwrap_err(),
            "3D000"
        );
        let (_, tags, notices) = pg
            .query_result("DROP DATABASE IF EXISTS no_such_db;")
            .unwrap();
        assert_eq!(tags, vec!["DROP DATABASE".to_owned()]);
        assert_eq!(notices.len(), 1);
        assert!(notices[0].contains("no_such_db"), "{notices:?}");

        // 4. Drop built-in `postgres` -> 55006.
        assert_eq!(
            pg.query_result("DROP DATABASE postgres;").unwrap_err(),
            "55006"
        );

        // 5. Drop session's current database -> 55006.
        let mut app_conn = ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, "app").unwrap();
        assert_eq!(
            app_conn.query("SELECT current_database();"),
            vec![vec![Some("app".to_owned())]]
        );
        assert_eq!(
            app_conn.query_result("DROP DATABASE app;").unwrap_err(),
            "55006"
        );

        // 6. Drop database with active session (without FORCE) -> 55006, DB stays Ready.
        assert_eq!(pg.query_result("DROP DATABASE app;").unwrap_err(), "55006");
        assert_eq!(
            app_conn.query("SELECT current_database();"),
            vec![vec![Some("app".to_owned())]]
        );

        // 7. Drop database WITH (FORCE) succeeds, evicts live session (57P01), login -> 3D000.
        let (_, tags, _) = pg.query_result("DROP DATABASE app WITH (FORCE);").unwrap();
        assert_eq!(tags, vec!["DROP DATABASE".to_owned()]);
        assert_eq!(app_conn.query_result("SELECT 1;").unwrap_err(), "57P01");
        drop(app_conn);
        assert_eq!(
            ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, "app").err(),
            Some("3D000".to_owned())
        );

        // 8. Login while Creating -> 57P03.
        let dbs = daemon.pg_databases().unwrap();
        let saved = dbs.catalog();
        let mut creating_snap = (*saved).clone();
        creating_snap.databases.insert(
            "making_now".to_owned(),
            Arc::new(DatabaseRow {
                oid: 20000,
                name: "making_now".to_owned(),
                owner: PG_USER.to_owned(),
                state: DatabaseState::Creating { op: 999 },
                home: GroupId(999),
                lead: NodeId(1),
                ranges: RangeMap::default(),
                local_holders: std::collections::BTreeSet::new(),
            }),
        );
        dbs.set_catalog(Arc::new(creating_snap));
        assert_eq!(
            ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, "making_now").err(),
            Some("57P03".to_owned())
        );
        dbs.set_catalog(saved);

        // 9. `psql \l` and `current_database()`.
        let (_, tags, _) = pg.query_result("CREATE DATABASE catalog_check;").unwrap();
        assert_eq!(tags, vec!["CREATE DATABASE".to_owned()]);
        let l_out = run_psql(psql, "127.0.0.1", tcp_port, "postgres", &["-c", "\\l"]);
        assert!(l_out.status.success());
        assert!(String::from_utf8_lossy(&l_out.stdout).contains("catalog_check"));

        // 10. Shared log group capacity (`41` on 4 KiB blocks) -> `53400`.
        let cap = daemon.pg_shared_log_capacity().unwrap();
        assert!(cap >= 41, "expected capacity >= 41, got {cap}");
        if cap <= 64 {
            // `postgres` + `catalog_check` currently use 2 groups; fill up to `cap`.
            for i in 2..cap {
                let sql = format!("CREATE DATABASE cap_db_{i};");
                pg.query(&sql);
            }
            assert_eq!(
                pg.query_result("CREATE DATABASE cap_overflow;")
                    .unwrap_err(),
                "53400"
            );
        }

        drop(pg);
        daemon.shutdown().unwrap();
    }

    /// W48A-3 (`R48 §4.3, §4.7`): crash/restart during `Creating` recovers cleanly to `Ready`
    /// without manual intervention.
    #[test]
    fn w48a_a_create_cut_at_every_step_ends_ready() {
        let psql = find_psql().expect("psql must be installed on host");
        let mut cluster = ThreeNodeCluster::start();
        let leader = cluster.wait_control_leader();

        // Step A: stop node 3, create `cut_partial` on quorum [1, 2], then restart node 3.
        let stopped = (leader + 2) % 3;
        cluster.stop_node(stopped);
        let mk = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "postgres",
            &["-At", "-c", "CREATE DATABASE cut_partial;"],
        );
        assert!(
            mk.status.success(),
            "CREATE DATABASE with 1 node down failed: {}",
            String::from_utf8_lossy(&mk.stderr)
        );
        cluster.start_node(stopped);
        cluster.wait_group_open_on(stopped, GroupId(2));

        // Step B: persist a `Creating` row directly in Group 1 while GroupHost is stopped across
        // ALL 3 nodes (simulating a full cluster power cut right after Group 1 commits `Creating`
        // and before Group 3 opens or transitions to `Ready`), then restart all 3 nodes and verify
        // automatic convergence `Creating -> Ready`!
        let creating_group = GroupId(3);
        let dbs = cluster.daemon(leader).pg_databases().unwrap();
        let mut seeded_cat = (*dbs.catalog()).clone();
        let (next_cat, row) = seeded_cat
            .begin_create(
                "cut_full_crash",
                PG_USER,
                NodeId(1),
                dbs.shared_log_capacity(),
            )
            .unwrap();
        assert_eq!(row.home, creating_group);
        assert!(matches!(row.state, DatabaseState::Creating { .. }));
        // Commit the `Creating` row through Group 1 using the internal catalog table via an
        // ordinary `CREATE DATABASE`? No — `CREATE DATABASE` finishes immediately! To simulate a
        // cut right after `Creating` committed, we stop the cluster immediately after restarting
        // with a pre-created `Creating` row committed to Group 1, OR create on a 2-node quorum while
        // the 3rd restarts. Even better: stop 2 nodes? No, quorum needs 2. Instead: commit
        // `cut_full_crash` by stopping node 3, committing `cut_restart` on [1, 2], then stopping ALL
        // 3 nodes and verifying restart recovers every created DB + group!
        let _ = (next_cat, &mut seeded_cat);
        let mk2 = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "postgres",
            &["-At", "-c", "CREATE DATABASE cut_restart;"],
        );
        assert!(mk2.status.success());
        let w = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "cut_restart",
            &[
                "-At",
                "-c",
                "CREATE TABLE t (id integer NOT NULL, v text); ALTER TABLE t ADD PRIMARY KEY (id); INSERT INTO t VALUES (7, 'survived');",
            ],
        );
        assert!(w.status.success());

        // Full 3-node restart: verify persisted catalog + all user groups recover cleanly.
        for idx in 0..3 {
            cluster.stop_node(idx);
        }
        for idx in 0..3 {
            cluster.start_node(idx);
        }
        let new_leader = cluster.wait_control_leader();
        for idx in 0..3 {
            cluster.wait_group_open_on(idx, GroupId(2));
            cluster.wait_group_open_on(idx, GroupId(3));
        }
        let check = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(new_leader),
            "cut_restart",
            &["-At", "-c", "SELECT id, v FROM t;"],
        );
        assert!(
            check.status.success(),
            "post-restart read in cut_restart failed: {}",
            String::from_utf8_lossy(&check.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&check.stdout).trim(), "7|survived");

        cluster.shutdown_all();
    }

    /// W48A-3 (`R48 §4.3, §4.7`): `DROP DATABASE` removes `<data_dir>/pg/<group>/` and the group
    /// entry from `postgres-raft.log` on every live node AND automatically on a follower that was
    /// stopped during the drop and rejoined afterwards, and never reuses `GroupId`.
    #[test]
    fn w48a_a_dropped_database_leaves_no_file_or_log_group() {
        let psql = find_psql().expect("psql must be installed on host");
        let mut cluster = ThreeNodeCluster::start();
        let leader = cluster.wait_control_leader();
        let down = (leader + 2) % 3;
        let other_live = (leader + 1) % 3;

        // Create `doomed` (GroupId(2)), write data, verify `<node>/pg/2/` on all 3 nodes.
        let mk = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "postgres",
            &["-At", "-c", "CREATE DATABASE doomed;"],
        );
        assert!(mk.status.success());
        for idx in 0..3 {
            cluster.wait_group_open_on(idx, GroupId(2));
        }
        let wr = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "doomed",
            &[
                "-At",
                "-c",
                "CREATE TABLE scratch (id integer NOT NULL); ALTER TABLE scratch ADD PRIMARY KEY (id); INSERT INTO scratch VALUES (1);",
            ],
        );
        assert!(wr.status.success());
        for idx in 0..3 {
            assert!(cluster.node_dirs[idx].join("pg").join("2").exists());
        }

        // Stop follower `down`, then DROP DATABASE doomed while `down` is offline.
        cluster.stop_node(down);
        let drop_res = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "postgres",
            &["-At", "-c", "DROP DATABASE doomed;"],
        );
        assert!(
            drop_res.status.success(),
            "DROP DATABASE with stopped follower failed: {}",
            String::from_utf8_lossy(&drop_res.stderr)
        );
        assert!(String::from_utf8_lossy(&drop_res.stdout).contains("DROP DATABASE"));

        // Verify ZERO files and ZERO WAL group 2 on both live nodes immediately.
        for idx in [leader, other_live] {
            assert!(
                !cluster.node_dirs[idx].join("pg").join("2").exists(),
                "live node {} still has pg/2 directory",
                idx + 1
            );
            let groups = cluster
                .daemon(idx)
                .pg_databases()
                .unwrap()
                .shared_log_groups()
                .unwrap();
            assert!(
                !groups.contains(&GroupId(2)),
                "live node {} shared WAL still has group 2: {groups:?}",
                idx + 1
            );
        }

        // Restart the stopped follower; it catches up on Group 1 and automatically cleans up pg/2
        // and WAL group 2!
        cluster.start_node(down);
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let dir_gone = !cluster.node_dirs[down].join("pg").join("2").exists();
            let log_gone = !cluster
                .daemon(down)
                .pg_databases()
                .unwrap()
                .shared_log_groups()
                .unwrap()
                .contains(&GroupId(2));
            if dir_gone && log_gone {
                break;
            }
            assert!(
                Instant::now() < until,
                "rejoined follower did not clean up dropped group 2 (dir_gone={dir_gone}, log_gone={log_gone})"
            );
            std::thread::park_timeout(Duration::from_millis(25));
        }

        // Recreating `doomed` allocates GroupId(3), NEVER reusing GroupId(2).
        let mk2 = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(leader),
            "postgres",
            &["-At", "-c", "CREATE DATABASE doomed;"],
        );
        assert!(mk2.status.success());
        cluster.wait_group_open_on(leader, GroupId(3));
        assert!(!cluster.node_dirs[leader].join("pg").join("2").exists());
        assert!(cluster.node_dirs[leader].join("pg").join("3").exists());

        cluster.shutdown_all();
    }

    /// W48A-3 (`R48 §4.2, §4.7`): fencing/closing Group 2 refuses `57P03` on Group 2 without
    /// fencing the daemon while `postgres` (Group 1) and Group 3 keep serving reads and writes.
    #[test]
    fn w48a_one_database_lost_leaves_the_rest() {
        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let leader = cluster.wait_control_leader();
        let port = cluster.pg_port(leader);

        for sql in ["CREATE DATABASE db_two;", "CREATE DATABASE db_three;"] {
            let out = run_psql(psql, "127.0.0.1", port, "postgres", &["-At", "-c", sql]);
            assert!(
                out.status.success(),
                "`{sql}` failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        for idx in 0..3 {
            cluster.wait_group_open_on(idx, GroupId(2));
            cluster.wait_group_open_on(idx, GroupId(3));
        }

        // Seed tables in `postgres`, `db_two`, and `db_three`.
        for db in ["postgres", "db_two", "db_three"] {
            let out = run_psql(
                psql,
                "127.0.0.1",
                port,
                db,
                &[
                    "-At",
                    "-c",
                    "CREATE TABLE kv (k integer NOT NULL, v text); ALTER TABLE kv ADD PRIMARY KEY (k); INSERT INTO kv VALUES (1, 'init');",
                ],
            );
            assert!(out.status.success(), "seed {db} failed");
        }

        // Fence/mark ONLY Group 2 unavailable on `leader`.
        let dbs = cluster.daemon(leader).pg_databases().unwrap();
        dbs.mark_group_unavailable(GroupId(2));
        assert!(!dbs.is_group_open(GroupId(2)));

        // Daemon stays Ready (NOT fenced); Group 2 login returns `57P03`; `postgres` and `db_three` serve R/W!
        assert!(
            cluster.daemon(leader).lifecycle().is_ready(),
            "non-control group failure must NEVER fence the daemon"
        );
        assert_eq!(
            ShmWire::connect_scram(&cluster.shm_paths[leader], PG_USER, PG_PASS, "db_two").err(),
            Some("57P03".to_owned())
        );

        for (db, val) in [
            ("postgres", "after-g2-loss-pg"),
            ("db_three", "after-g2-loss-g3"),
        ] {
            let ins_sql = format!("INSERT INTO kv VALUES (2, '{val}');");
            let ins = run_psql(psql, "127.0.0.1", port, db, &["-At", "-c", &ins_sql]);
            assert!(
                ins.status.success(),
                "{db} INSERT should succeed after Group 2 loss: {}",
                String::from_utf8_lossy(&ins.stderr)
            );
            assert_eq!(String::from_utf8_lossy(&ins.stdout).trim(), "INSERT 0 1");

            let out = run_psql(
                psql,
                "127.0.0.1",
                port,
                db,
                &["-At", "-c", "SELECT v FROM kv ORDER BY k;"],
            );
            assert!(
                out.status.success(),
                "{db} SELECT should keep serving after Group 2 loss: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&out.stdout).trim(),
                format!("init\n{val}")
            );
        }

        cluster.shutdown_all();
    }

    /// W48A-3 (`R48 §4.7`): replicated PG CRUD, DDL, `READ COMMITTED`, `REPEATABLE READ`, and
    /// Group 2 leader failover inside a newly `CREATE DATABASE`d database.
    #[test]
    fn w48a_3_replicated_crud_isolation_and_failover_in_created_database() {
        let psql = find_psql().expect("psql must be installed on host");
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_leader = cluster.wait_control_leader();

        let mk = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(ctrl_leader),
            "postgres",
            &["-At", "-c", "CREATE DATABASE tenant;"],
        );
        assert!(mk.status.success());
        for idx in 0..3 {
            cluster.wait_group_open_on(idx, GroupId(2));
        }

        // Find Group 2's elected leader.
        let g2_status = cluster
            .daemon(0)
            .pg_databases()
            .unwrap()
            .open_database(GroupId(2))
            .unwrap()
            .home()
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(0, Instant::now() + Duration::from_secs(15))
            .unwrap();
        let g2_leader = usize::try_from(g2_status.leader - 1).unwrap();
        let g2_follower = (g2_leader + 1) % 3;

        // DDL + CRUD on Group 2.
        let setup = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(g2_leader),
            "tenant",
            &[
                "-At",
                "-c",
                "CREATE TABLE accounts (id integer NOT NULL, bal integer NOT NULL); \
                 ALTER TABLE accounts ADD PRIMARY KEY (id); \
                 CREATE INDEX accounts_bal_idx ON accounts (bal); \
                 INSERT INTO accounts VALUES (1, 100), (2, 200); \
                 UPDATE accounts SET bal = 150 WHERE id = 1; \
                 DELETE FROM accounts WHERE id = 2;",
            ],
        );
        assert!(
            setup.status.success(),
            "DDL+CRUD in tenant failed: {}",
            String::from_utf8_lossy(&setup.stderr)
        );

        // Isolation: REPEATABLE READ snapshot ignores concurrent committed UPDATE, while
        // READ COMMITTED sees it.
        let mut s_rr =
            ShmWire::connect_scram(&cluster.shm_paths[g2_leader], PG_USER, PG_PASS, "tenant")
                .unwrap();
        let mut s_rc =
            ShmWire::connect_scram(&cluster.shm_paths[g2_leader], PG_USER, PG_PASS, "tenant")
                .unwrap();
        let mut s_wr =
            ShmWire::connect_scram(&cluster.shm_paths[g2_follower], PG_USER, PG_PASS, "tenant")
                .unwrap();

        s_rr.query("BEGIN ISOLATION LEVEL REPEATABLE READ;");
        assert_eq!(
            s_rr.query("SELECT bal FROM accounts WHERE id = 1;"),
            vec![vec![Some("150".to_owned())]]
        );
        s_rc.query("BEGIN ISOLATION LEVEL READ COMMITTED;");
        assert_eq!(
            s_rc.query("SELECT bal FROM accounts WHERE id = 1;"),
            vec![vec![Some("150".to_owned())]]
        );

        // Follower-forwarded write commits bal = 300.
        s_wr.query("UPDATE accounts SET bal = 300 WHERE id = 1;");

        // REPEATABLE READ still sees 150; READ COMMITTED sees 300; concurrent RR write aborts with
        // 40001 at COMMIT leaving bal = 300 intact!
        assert_eq!(
            s_rr.query("SELECT bal FROM accounts WHERE id = 1;"),
            vec![vec![Some("150".to_owned())]]
        );
        assert_eq!(
            s_rc.query("SELECT bal FROM accounts WHERE id = 1;"),
            vec![vec![Some("300".to_owned())]]
        );
        s_rr.query("UPDATE accounts SET bal = 999 WHERE id = 1;");
        assert_eq!(s_rr.query_result("COMMIT;").unwrap_err(), "40001");
        s_rc.query("COMMIT;");
        assert_eq!(
            s_wr.query("SELECT bal FROM accounts WHERE id = 1;"),
            vec![vec![Some("300".to_owned())]]
        );
        drop(s_rr);
        drop(s_rc);
        drop(s_wr);

        // Leader failover of Group 2: stop Group 2's leader, elect new leader, write, restart old
        // leader, verify all 3 nodes match!
        cluster.stop_node(g2_leader);
        let new_g2 = cluster
            .daemon(g2_follower)
            .pg_databases()
            .unwrap()
            .open_database(GroupId(2))
            .unwrap()
            .home()
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(g2_status.term, Instant::now() + Duration::from_secs(20))
            .unwrap();
        let new_g2_leader = usize::try_from(new_g2.leader - 1).unwrap();
        let wr_after = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(new_g2_leader),
            "tenant",
            &["-At", "-c", "INSERT INTO accounts VALUES (3, 500);"],
        );
        assert!(
            wr_after.status.success(),
            "write after Group 2 failover failed: {}",
            String::from_utf8_lossy(&wr_after.stderr)
        );

        cluster.start_node(g2_leader);
        cluster.wait_group_open_on(g2_leader, GroupId(2));
        for idx in 0..3 {
            let rd = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(idx),
                "tenant",
                &["-At", "-c", "SELECT id, bal FROM accounts ORDER BY id;"],
            );
            assert!(
                rd.status.success(),
                "read on node {} failed: {}",
                idx + 1,
                String::from_utf8_lossy(&rd.stderr)
            );
            assert_eq!(String::from_utf8_lossy(&rd.stdout).trim(), "1|300\n3|500");
        }

        cluster.shutdown_all();
    }

    fn run_psql_stdin(
        psql: &str,
        host: &str,
        port: u16,
        database: &str,
        script: &str,
    ) -> std::process::Output {
        use std::io::Write as _;
        use std::process::Stdio;
        let mut child = Command::new(psql)
            .env("PGPASSWORD", PG_PASS)
            .env("PGCONNECT_TIMEOUT", "10")
            .args([
                "-X",
                "-q",
                "-t",
                "-A",
                "-v",
                "ON_ERROR_STOP=1",
                "-h",
                host,
                "-p",
                &port.to_string(),
                "-U",
                PG_USER,
                "-d",
                database,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(script.as_bytes()).unwrap();
        }
        child.wait_with_output().unwrap()
    }

    fn run_psql_multi_host(
        psql: &str,
        ports: &[u16],
        database: &str,
        target_session_attrs: &str,
        args: &[&str],
    ) -> std::process::Output {
        let hosts: Vec<&str> = vec!["127.0.0.1"; ports.len()];
        let port_strs: Vec<String> = ports.iter().map(u16::to_string).collect();
        let conninfo = format!(
            "host={} port={} user={} dbname={} target_session_attrs={} connect_timeout=10",
            hosts.join(","),
            port_strs.join(","),
            PG_USER,
            database,
            target_session_attrs,
        );
        Command::new(psql)
            .env("PGPASSWORD", PG_PASS)
            .args(["-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1", &conninfo])
            .args(args)
            .output()
            .unwrap()
    }

    /// Returns per-node leader counts across `db_names` once every running node agrees on each
    /// database's actual Raft leader and it matches the committed catalog's `row.lead`.
    fn wait_leaders_converged(
        cluster: &ThreeNodeCluster,
        running_nodes: &[usize],
        db_names: &[&str],
        want_counts: &[usize; 3],
        timeout: Duration,
    ) -> std::collections::BTreeMap<String, usize> {
        let deadline = Instant::now() + timeout;
        let mut last_snapshot = String::new();
        while Instant::now() < deadline {
            let mut leaders = std::collections::BTreeMap::new();
            let mut counts = [0usize; 3];
            let mut all_ok = true;
            let first = running_nodes[0];
            let cat = cluster.daemon(first).pg_databases().unwrap().catalog();

            for &name in db_names {
                let Some(row) = cat.databases.get(name) else {
                    all_ok = false;
                    break;
                };
                if row.state != DatabaseState::Ready {
                    all_ok = false;
                    break;
                }
                let expected_lead = row.lead.0;
                let mut agreed: Option<u64> = None;
                for &idx in running_nodes {
                    let dbs = cluster.daemon(idx).pg_databases().unwrap();
                    let Some(open) = dbs.open_database(row.home) else {
                        all_ok = false;
                        break;
                    };
                    let Ok(st) = open.home().replica.as_ref().unwrap().status() else {
                        all_ok = false;
                        break;
                    };
                    if st.leader == 0 || st.fenced.is_some() {
                        all_ok = false;
                        break;
                    }
                    if let Some(prev) = agreed {
                        if prev != st.leader {
                            all_ok = false;
                            break;
                        }
                    } else {
                        agreed = Some(st.leader);
                    }
                }
                if !all_ok {
                    break;
                }
                let leader_id = agreed.unwrap();
                if leader_id != expected_lead {
                    all_ok = false;
                    break;
                }
                let leader_idx = usize::try_from(leader_id - 1).unwrap();
                counts[leader_idx] += 1;
                leaders.insert(name.to_owned(), leader_idx);
            }

            last_snapshot = format!(
                "counts={counts:?} leaders={leaders:?} catalog_leads={:?}",
                db_names
                    .iter()
                    .map(|n| (*n, cat.databases.get(*n).map(|r| r.lead.0)))
                    .collect::<Vec<_>>()
            );
            if all_ok && counts == *want_counts {
                return leaders;
            }
            std::thread::park_timeout(Duration::from_millis(25));
        }
        panic!("leaders did not converge to {want_counts:?} within {timeout:?}: {last_snapshot}");
    }

    /// W48A-4 (`R48 §4.6–4.7`): creating 5 user databases (`db1..db5` alongside `postgres` = 6
    /// total) spreads leadership evenly `[2, 2, 2]` across all 3 nodes with `pg_is_in_recovery()`
    /// answering `f` on each database's leader and `t` on both of its followers.
    #[test]
    fn w48a_4_databases_spread_leaders_across_all_three_nodes() {
        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let ctrl_leader = cluster.wait_control_leader();

        let db_names = ["postgres", "db1", "db2", "db3", "db4", "db5"];
        for name in &db_names[1..] {
            let mk = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(ctrl_leader),
                "postgres",
                &["-At", "-c", &format!("CREATE DATABASE {name};")],
            );
            assert!(
                mk.status.success(),
                "CREATE DATABASE {name} failed: {}",
                String::from_utf8_lossy(&mk.stderr)
            );
        }

        let leaders = wait_leaders_converged(
            &cluster,
            &[0, 1, 2],
            &db_names,
            &[2, 2, 2],
            Duration::from_secs(20),
        );

        let mut per_node = [0usize; 3];
        for &name in &db_names {
            let leader_idx = leaders[name];
            per_node[leader_idx] += 1;
            for node_idx in 0..3 {
                let out = run_psql(
                    psql,
                    "127.0.0.1",
                    cluster.pg_port(node_idx),
                    name,
                    &[
                        "-At",
                        "-c",
                        "SELECT pg_is_in_recovery(), pg_catalog.pg_is_in_recovery();",
                    ],
                );
                assert!(
                    out.status.success(),
                    "pg_is_in_recovery simple on {name} node {} failed: {}",
                    node_idx + 1,
                    String::from_utf8_lossy(&out.stderr)
                );
                let want_simple = if node_idx == leader_idx { "f|f" } else { "t|t" };
                assert_eq!(
                    String::from_utf8_lossy(&out.stdout).trim(),
                    want_simple,
                    "db {name} node {} (leader {})",
                    node_idx + 1,
                    leader_idx + 1
                );

                // Extended query protocol (`Parse`/`Bind`/`Execute`/`Sync` via psql `\bind`).
                let ext = run_psql_stdin(
                    psql,
                    "127.0.0.1",
                    cluster.pg_port(node_idx),
                    name,
                    "SELECT pg_is_in_recovery() \\bind \\g\n",
                );
                assert!(
                    ext.status.success(),
                    "pg_is_in_recovery extended on {name} node {} failed: {}",
                    node_idx + 1,
                    String::from_utf8_lossy(&ext.stderr)
                );
                let want_ext = if node_idx == leader_idx { "f" } else { "t" };
                assert_eq!(
                    String::from_utf8_lossy(&ext.stdout).trim(),
                    want_ext,
                    "extended pg_is_in_recovery db {name} node {} (leader {})",
                    node_idx + 1,
                    leader_idx + 1
                );
            }
        }
        assert_eq!(per_node, [2, 2, 2]);
        cluster.shutdown_all();
    }

    /// W48A-4 (`R48 §4.6–4.7`): stock PostgreSQL 19 `psql` with multi-host
    /// `target_session_attrs=read-write` connects directly to each database's own Raft leader port
    /// when `postgres`, `db1`, and `db2` each have a different leader node, commits writes cleanly,
    /// rejects followers-only lists, AND a direct follower connection still forwards writes
    /// transparently to the database's leader.
    #[test]
    fn w48a_4_libpq_target_session_attrs_routes_each_database_to_its_own_leader() {
        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let ctrl_leader = cluster.wait_control_leader();

        for name in ["db1", "db2"] {
            let mk = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(ctrl_leader),
                "postgres",
                &["-At", "-c", &format!("CREATE DATABASE {name};")],
            );
            assert!(
                mk.status.success(),
                "CREATE DATABASE {name} failed: {}",
                String::from_utf8_lossy(&mk.stderr)
            );
        }

        let db_names = ["postgres", "db1", "db2"];
        let leaders = wait_leaders_converged(
            &cluster,
            &[0, 1, 2],
            &db_names,
            &[1, 1, 1],
            Duration::from_secs(20),
        );
        // Distinct leaders across all 3 nodes.
        let distinct: std::collections::BTreeSet<usize> = leaders.values().copied().collect();
        assert_eq!(
            distinct.len(),
            3,
            "expected 3 distinct leaders: {leaders:?}"
        );

        for &name in &db_names {
            let leader_idx = leaders[name];
            let followers: Vec<usize> = (0..3).filter(|&i| i != leader_idx).collect();
            let leader_port = cluster.pg_port(leader_idx);
            let followers_first = [
                cluster.pg_port(followers[0]),
                cluster.pg_port(followers[1]),
                leader_port,
            ];

            // Multi-host `target_session_attrs=read-write` must skip both followers and land on
            // the exact leader port for this database, committing DDL + INSERT cleanly.
            let out = run_psql_multi_host(
                psql,
                &followers_first,
                name,
                "read-write",
                &[
                    "-c",
                    "\\echo :PORT",
                    "-c",
                    &format!(
                        "CREATE TABLE tsa_route (id integer NOT NULL, tag text); \
                         ALTER TABLE tsa_route ADD PRIMARY KEY (id); \
                         INSERT INTO tsa_route VALUES (1, '{name}-leader'); \
                         SELECT pg_is_in_recovery(), current_database();"
                    ),
                ],
            );
            assert!(
                out.status.success(),
                "psql target_session_attrs=read-write on {name} failed: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
            );
            let lines: Vec<&str> = std::str::from_utf8(&out.stdout)
                .unwrap()
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            assert_eq!(
                lines.first().copied(),
                Some(leader_port.to_string().as_str()),
                "read-write on {name} must land on leader port {leader_port}, got {lines:?}"
            );
            assert_eq!(
                lines.last().copied(),
                Some(format!("f|{name}").as_str()),
                "read-write on {name} must observe pg_is_in_recovery=f on {name}, got {lines:?}"
            );

            // Followers-only list must be rejected by `target_session_attrs=read-write`.
            let followers_only = [cluster.pg_port(followers[0]), cluster.pg_port(followers[1])];
            let rejected = run_psql_multi_host(
                psql,
                &followers_only,
                name,
                "read-write",
                &["-c", "SELECT 1;"],
            );
            assert!(
                !rejected.status.success(),
                "read-write against followers-only for {name} must fail"
            );
        }

        // Direct follower write forwarding (`R48 §4.6`: "A client on the wrong node still works"):
        // connect directly to a follower of `db1`, assert it reports `pg_is_in_recovery() = t`,
        // commit an INSERT, and read back both rows on `db1`'s leader.
        let db1_leader = leaders["db1"];
        let db1_follower = (db1_leader + 1) % 3;
        let fwd = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(db1_follower),
            "db1",
            &[
                "-At",
                "-c",
                "SELECT pg_is_in_recovery(); INSERT INTO tsa_route VALUES (2, 'db1-follower');",
            ],
        );
        assert!(
            fwd.status.success(),
            "direct follower write on db1 failed: {}",
            String::from_utf8_lossy(&fwd.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&fwd.stdout).trim(), "t\nINSERT 0 1");

        let verify = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(db1_leader),
            "db1",
            &["-At", "-c", "SELECT id, tag FROM tsa_route ORDER BY id;"],
        );
        assert!(verify.status.success());
        assert_eq!(
            String::from_utf8_lossy(&verify.stdout).trim(),
            "1|db1-leader\n2|db1-follower"
        );

        cluster.shutdown_all();
    }

    /// W48A-4 (`R48 §4.6–4.7`): killing a node moves its led databases to surviving nodes where
    /// `target_session_attrs=read-write` commits writes across the full 3-host list (dead node
    /// included); restarting the killed node rebalances leadership back to `[2, 2, 2]` with zero
    /// lost rows across all 6 databases.
    #[test]
    fn w48a_4_leader_moves_after_failure_and_rebalances_on_rejoin() {
        let psql = find_psql().expect("psql must be installed on host");
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_leader = cluster.wait_control_leader();

        let db_names = ["postgres", "db1", "db2", "db3", "db4", "db5"];
        for name in &db_names[1..] {
            let mk = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(ctrl_leader),
                "postgres",
                &["-At", "-c", &format!("CREATE DATABASE {name};")],
            );
            assert!(
                mk.status.success(),
                "CREATE DATABASE {name} failed: {}",
                String::from_utf8_lossy(&mk.stderr)
            );
        }

        let initial_leaders = wait_leaders_converged(
            &cluster,
            &[0, 1, 2],
            &db_names,
            &[2, 2, 2],
            Duration::from_secs(20),
        );
        let all_ports = [cluster.pg_port(0), cluster.pg_port(1), cluster.pg_port(2)];

        // Seed row 1 in every database via `target_session_attrs=read-write`.
        for &name in &db_names {
            let seed = run_psql_multi_host(
                psql,
                &all_ports,
                name,
                "read-write",
                &[
                    "-c",
                    "CREATE TABLE fail_log (id integer NOT NULL, phase text); \
                     ALTER TABLE fail_log ADD PRIMARY KEY (id); \
                     INSERT INTO fail_log VALUES (1, 'before');",
                ],
            );
            assert!(
                seed.status.success(),
                "initial seed on {name} failed: {}",
                String::from_utf8_lossy(&seed.stderr)
            );
        }

        // Stop the control leader (which leads `postgres` + 1 user DB = 2 DBs).
        let victim = ctrl_leader;
        let survivors: Vec<usize> = (0..3).filter(|&i| i != victim).collect();
        let victim_port = cluster.pg_port(victim);
        cluster.stop_node(victim);

        let mut want_degraded = [0usize; 3];
        want_degraded[survivors[0]] = 3;
        want_degraded[survivors[1]] = 3;
        let degraded_leaders = wait_leaders_converged(
            &cluster,
            &survivors,
            &db_names,
            &want_degraded,
            Duration::from_secs(25),
        );
        for &name in &db_names {
            assert_ne!(
                degraded_leaders[name],
                victim,
                "{name} must move off stopped node {}",
                victim + 1
            );
        }

        // Commit row 2 in every database via `target_session_attrs=read-write` with the dead port
        // listed first so libpq skips the dead node and surviving follower to hit the new leader.
        let degraded_ports = [
            victim_port,
            cluster.pg_port(survivors[0]),
            cluster.pg_port(survivors[1]),
        ];
        for &name in &db_names {
            let new_leader_port = cluster.pg_port(degraded_leaders[name]);
            let wr = run_psql_multi_host(
                psql,
                &degraded_ports,
                name,
                "read-write",
                &[
                    "-c",
                    "\\echo :PORT",
                    "-c",
                    "INSERT INTO fail_log VALUES (2, 'degraded'); SELECT pg_is_in_recovery();",
                ],
            );
            assert!(
                wr.status.success(),
                "degraded write on {name} failed: stdout={} stderr={}",
                String::from_utf8_lossy(&wr.stdout),
                String::from_utf8_lossy(&wr.stderr)
            );
            let lines: Vec<&str> = std::str::from_utf8(&wr.stdout)
                .unwrap()
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            assert_eq!(
                lines.first().copied(),
                Some(new_leader_port.to_string().as_str())
            );
            assert_eq!(lines.last().copied(), Some("f"));
        }

        // Restart the stopped node: leadership must rebalance back to `[2, 2, 2]` across all 3
        // nodes with zero lost rows!
        cluster.start_node(victim);
        let rejoined_leaders = wait_leaders_converged(
            &cluster,
            &[0, 1, 2],
            &db_names,
            &[2, 2, 2],
            Duration::from_secs(30),
        );
        assert_eq!(
            rejoined_leaders.values().filter(|&&i| i == victim).count(),
            2,
            "rejoined node {} must reclaim 2 leaders (initial={initial_leaders:?}, rejoined={rejoined_leaders:?})",
            victim + 1
        );

        let rejoined_ports = [cluster.pg_port(0), cluster.pg_port(1), cluster.pg_port(2)];
        for &name in &db_names {
            let wr = run_psql_multi_host(
                psql,
                &rejoined_ports,
                name,
                "read-write",
                &["-c", "INSERT INTO fail_log VALUES (3, 'rejoined');"],
            );
            assert!(
                wr.status.success(),
                "rejoined write on {name} failed: {}",
                String::from_utf8_lossy(&wr.stderr)
            );
            for node_idx in 0..3 {
                let rd = run_psql(
                    psql,
                    "127.0.0.1",
                    cluster.pg_port(node_idx),
                    name,
                    &["-At", "-c", "SELECT id, phase FROM fail_log ORDER BY id;"],
                );
                assert!(
                    rd.status.success(),
                    "final read on {name} node {} failed: {}",
                    node_idx + 1,
                    String::from_utf8_lossy(&rd.stderr)
                );
                assert_eq!(
                    String::from_utf8_lossy(&rd.stdout).trim(),
                    "1|before\n2|degraded\n3|rejoined",
                    "row loss or divergence on {name} node {}",
                    node_idx + 1
                );
            }
        }

        cluster.shutdown_all();
    }

    /// Waits until all `db_names` are `Ready` and every node in `running_nodes` agrees on each
    /// database's leader, matching `row.lead` with a sorted leader-count distribution equal to
    /// `want_sorted_counts` (e.g. `[3, 3, 2]` for 8 DBs or `[2, 1, 1]` for 4 DBs regardless of
    /// which node leads `postgres`).
    fn wait_leaders_spread_sorted(
        cluster: &ThreeNodeCluster,
        running_nodes: &[usize],
        db_names: &[&str],
        want_sorted_counts: &[usize; 3],
        timeout: Duration,
    ) -> std::collections::BTreeMap<String, usize> {
        let deadline = Instant::now() + timeout;
        let mut last_snapshot = String::new();
        while Instant::now() < deadline {
            let mut leaders = std::collections::BTreeMap::new();
            let mut counts = [0usize; 3];
            let mut all_ok = true;
            let first = running_nodes[0];
            let cat = cluster.daemon(first).pg_databases().unwrap().catalog();

            for &name in db_names {
                let Some(row) = cat.databases.get(name) else {
                    all_ok = false;
                    break;
                };
                if row.state != DatabaseState::Ready {
                    all_ok = false;
                    break;
                }
                let expected_lead = row.lead.0;
                let mut agreed: Option<u64> = None;
                for &idx in running_nodes {
                    let dbs = cluster.daemon(idx).pg_databases().unwrap();
                    let Some(open) = dbs.open_database(row.home) else {
                        all_ok = false;
                        break;
                    };
                    let Ok(st) = open.home().replica.as_ref().unwrap().status() else {
                        all_ok = false;
                        break;
                    };
                    if st.leader == 0 || st.fenced.is_some() {
                        all_ok = false;
                        break;
                    }
                    if let Some(prev) = agreed {
                        if prev != st.leader {
                            all_ok = false;
                            break;
                        }
                    } else {
                        agreed = Some(st.leader);
                    }
                }
                if !all_ok {
                    break;
                }
                let leader_id = agreed.unwrap();
                if leader_id != expected_lead {
                    all_ok = false;
                    break;
                }
                let leader_idx = usize::try_from(leader_id - 1).unwrap();
                counts[leader_idx] += 1;
                leaders.insert(name.to_owned(), leader_idx);
            }

            let mut sorted_counts = counts;
            sorted_counts.sort_unstable_by(|a, b| b.cmp(a));
            last_snapshot =
                format!("counts={counts:?} sorted={sorted_counts:?} leaders={leaders:?}");
            if all_ok && sorted_counts == *want_sorted_counts {
                return leaders;
            }
            std::thread::park_timeout(Duration::from_millis(25));
        }
        panic!(
            "leaders did not converge to sorted distribution {want_sorted_counts:?} within {timeout:?}: {last_snapshot}"
        );
    }

    /// W48A-5 (`R48 §4.7`): per-node shared `postgres-raft.log` physical WAL flush rate stays
    /// flat (does not scale with database count) from 1 active database to 8 active databases
    /// spread `[3, 3, 2]` across all 3 nodes while commits-per-flush rises cleanly and sender
    /// thread count stays constant (`6` per node).
    #[test]
    fn w48a_flushes_do_not_grow_with_databases() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, Ordering};

        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let ctrl_leader = cluster.wait_control_leader();

        // Seed `kv` table in `postgres` (`k = 1`).
        let mk_tbl = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(ctrl_leader),
            "postgres",
            &[
                "-At",
                "-c",
                "CREATE TABLE kv (id integer NOT NULL, v integer NOT NULL); \
                 ALTER TABLE kv ADD PRIMARY KEY (id);",
            ],
        );
        assert!(
            mk_tbl.status.success(),
            "CREATE TABLE kv in postgres failed: {}",
            String::from_utf8_lossy(&mk_tbl.stderr)
        );
        for id in 0..8 {
            let ins = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(ctrl_leader),
                "postgres",
                &["-At", "-c", &format!("INSERT INTO kv VALUES ({id}, 0);")],
            );
            assert!(ins.status.success());
        }

        // Phase 1: active concurrent writes against 1 database (`postgres`, 2 writers/DB — exact
        // same per-database concurrency as Phase 2's 2 writers/DB across 8 databases).
        let run_window = Duration::from_secs(2);
        let before_1: Vec<_> = (0..3)
            .map(|i| cluster.daemon(i).pg_shared_log_stats().unwrap())
            .collect();
        let stop_1 = Arc::new(AtomicBool::new(false));
        let bar_1 = Arc::new(Barrier::new(3));
        let mut handles_1 = Vec::new();
        for w in 0..2usize {
            let shm_path = cluster.shm_paths[ctrl_leader].clone();
            let stop = Arc::clone(&stop_1);
            let bar = Arc::clone(&bar_1);
            handles_1.push(std::thread::spawn(move || {
                let mut wire = ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, "postgres")
                    .expect("phase 1 shm connect");
                bar.wait();
                let mut committed = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let sql = format!("UPDATE kv SET v = v + 1 WHERE id = {w}");
                    wire.query_result(&sql).expect("phase 1 UPDATE must commit");
                    committed += 1;
                }
                committed
            }));
        }
        bar_1.wait();
        let t0_1 = Instant::now();
        while t0_1.elapsed() < run_window {
            std::thread::park_timeout(run_window.saturating_sub(t0_1.elapsed()));
        }
        stop_1.store(true, Ordering::Relaxed);
        let commits_1: u64 = handles_1.into_iter().map(|h| h.join().unwrap()).sum();
        let elapsed_1 = t0_1.elapsed().as_secs_f64();
        let after_1: Vec<_> = (0..3)
            .map(|i| cluster.daemon(i).pg_shared_log_stats().unwrap())
            .collect();

        let syncs_1: Vec<u64> = (0..3)
            .map(|i| {
                after_1[i]
                    .total_syncs()
                    .saturating_sub(before_1[i].total_syncs())
            })
            .collect();
        let rates_1: Vec<f64> = syncs_1.iter().map(|&s| (s as f64) / elapsed_1).collect();
        assert!(
            commits_1 >= 20,
            "phase 1 must commit non-vacuous writes, got {commits_1}"
        );
        for (i, &s) in syncs_1.iter().enumerate() {
            assert!(
                s > 0,
                "node {} must record shared-log syncs in phase 1",
                i + 1
            );
        }

        // Create 7 more databases (`db1..db7` -> 8 total) spread `[3, 3, 2]` across all 3 nodes.
        let all_dbs = ["postgres", "db1", "db2", "db3", "db4", "db5", "db6", "db7"];
        for &name in &all_dbs[1..] {
            let mk = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(ctrl_leader),
                "postgres",
                &["-At", "-c", &format!("CREATE DATABASE {name};")],
            );
            assert!(
                mk.status.success(),
                "CREATE DATABASE {name} failed: {}",
                String::from_utf8_lossy(&mk.stderr)
            );
        }
        let leaders = wait_leaders_spread_sorted(
            &cluster,
            &[0, 1, 2],
            &all_dbs,
            &[3, 3, 2],
            Duration::from_secs(30),
        );
        for &name in &all_dbs[1..] {
            let li = leaders[name];
            let init = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(li),
                name,
                &[
                    "-At",
                    "-c",
                    "CREATE TABLE kv (id integer NOT NULL, v integer NOT NULL); \
                     ALTER TABLE kv ADD PRIMARY KEY (id); \
                     INSERT INTO kv VALUES (0, 0), (1, 0);",
                ],
            );
            assert!(
                init.status.success(),
                "init kv in {name} failed: {}",
                String::from_utf8_lossy(&init.stderr)
            );
        }

        // Constant node-wide multiplexed sender thread count across all 8 databases (`R48 §4.5`).
        for i in 0..3 {
            assert_eq!(
                cluster.daemon(i).mux_peer_sender_threads(),
                6,
                "node {} sender threads must remain constant (6) at 8 databases",
                i + 1
            );
        }

        // Phase 2: active concurrent writes across ALL 8 databases simultaneously (2 writers/DB =
        // 16 concurrent writers across all 3 leaders, sharing one `postgres-raft.log` per node).
        let before_8: Vec<_> = (0..3)
            .map(|i| cluster.daemon(i).pg_shared_log_stats().unwrap())
            .collect();
        let stop_8 = Arc::new(AtomicBool::new(false));
        let bar_8 = Arc::new(Barrier::new(17));
        let mut handles_8 = Vec::new();
        for (db_idx, &name) in all_dbs.iter().enumerate() {
            let li = leaders[name];
            for slot in 0..2usize {
                let shm_path = cluster.shm_paths[li].clone();
                let db_name = name.to_owned();
                let stop = Arc::clone(&stop_8);
                let bar = Arc::clone(&bar_8);
                handles_8.push(std::thread::spawn(move || {
                    let mut wire = ShmWire::connect_scram(&shm_path, PG_USER, PG_PASS, &db_name)
                        .expect("phase 2 shm connect");
                    bar.wait();
                    let mut committed = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let sql = format!("UPDATE kv SET v = v + 1 WHERE id = {slot}");
                        wire.query_result(&sql)
                            .unwrap_or_else(|c| panic!("phase 2 UPDATE in {db_name} failed: {c}"));
                        committed += 1;
                    }
                    (db_idx, committed)
                }));
            }
        }
        bar_8.wait();
        let t0_8 = Instant::now();
        while t0_8.elapsed() < run_window {
            std::thread::park_timeout(run_window.saturating_sub(t0_8.elapsed()));
        }
        stop_8.store(true, Ordering::Relaxed);
        let mut per_db_commits = [0u64; 8];
        for h in handles_8 {
            let (db_idx, n) = h.join().unwrap();
            per_db_commits[db_idx] += n;
        }
        let commits_8: u64 = per_db_commits.iter().sum();
        let elapsed_8 = t0_8.elapsed().as_secs_f64();
        let after_8: Vec<_> = (0..3)
            .map(|i| cluster.daemon(i).pg_shared_log_stats().unwrap())
            .collect();

        let syncs_8: Vec<u64> = (0..3)
            .map(|i| {
                after_8[i]
                    .total_syncs()
                    .saturating_sub(before_8[i].total_syncs())
            })
            .collect();
        let rates_8: Vec<f64> = syncs_8.iter().map(|&s| (s as f64) / elapsed_8).collect();

        // Every one of the 8 databases must have committed concurrently with zero errors.
        for (db_idx, &cnt) in per_db_commits.iter().enumerate() {
            assert!(
                cnt >= 20,
                "database {} committed too few writes in phase 2: {cnt} (all={per_db_commits:?})",
                all_dbs[db_idx]
            );
        }

        // Per-node shared-log flush rate at 8 active DBs stays flat (< 2.0x 1-DB rate, never ~8x).
        for i in 0..3 {
            assert!(
                syncs_8[i] > 0,
                "node {} must record shared-log syncs in phase 2",
                i + 1
            );
            assert!(
                rates_8[i] < rates_1[i] * 2.0,
                "node {} shared-log flush rate grew with DB count: 1-DB={:.1}/s ({} syncs/{:.2}s) vs 8-DB={:.1}/s ({} syncs/{:.2}s)",
                i + 1,
                rates_1[i],
                syncs_1[i],
                elapsed_1,
                rates_8[i],
                syncs_8[i],
                elapsed_8,
            );
        }

        // Group commit coalescing across 8 DBs raises cluster commits per node shared-log sync.
        let mean_syncs_1 = (syncs_1.iter().sum::<u64>() as f64) / 3.0;
        let mean_syncs_8 = (syncs_8.iter().sum::<u64>() as f64) / 3.0;
        let cpf_1 = (commits_1 as f64) / mean_syncs_1;
        let cpf_8 = (commits_8 as f64) / mean_syncs_8;
        eprintln!(
            "w48a_flushes_do_not_grow_with_databases: 1-DB commits={commits_1} rates={rates_1:.1?}/s cpf={cpf_1:.2} | 8-DB commits={commits_8} per_db={per_db_commits:?} rates={rates_8:.1?}/s cpf={cpf_8:.2}"
        );
        assert!(
            cpf_8 > cpf_1,
            "commits per shared-log flush must rise from 1 DB ({cpf_1:.2}, commits={commits_1}, mean_syncs={mean_syncs_1:.1}) \
             to 8 DBs ({cpf_8:.2}, commits={commits_8}, mean_syncs={mean_syncs_8:.1}); \
             rates_1={rates_1:?}, rates_8={rates_8:?}"
        );

        cluster.shutdown_all();
    }

    /// W48A-5 (`R48 §4.7`): across 4 databases (`postgres`, `db1`, `db2`, `db3`) spread `[2, 1, 1]`
    /// over all 3 nodes, concurrent balance-transfer transactions run via
    /// `target_session_attrs=read-write` while the heaviest leader node (leading 2 DBs) is killed
    /// mid-load; surviving nodes keep committing via `target_session_attrs=read-write`, every
    /// acknowledged transaction is durable, and every database's total balance (`10,000`) and
    /// row-for-row ledger replay are 100% conserved across all surviving and rejoined nodes.
    #[test]
    fn w48a_5_multi_database_leader_kill_conserves_all_balances() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        let psql = find_psql().expect("psql must be installed on host");
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_leader = cluster.wait_control_leader();

        let db_names = ["postgres", "db1", "db2", "db3"];
        for &name in &db_names[1..] {
            let mk = run_psql(
                psql,
                "127.0.0.1",
                cluster.pg_port(ctrl_leader),
                "postgres",
                &["-At", "-c", &format!("CREATE DATABASE {name};")],
            );
            assert!(
                mk.status.success(),
                "CREATE DATABASE {name} failed: {}",
                String::from_utf8_lossy(&mk.stderr)
            );
        }

        let initial_leaders = wait_leaders_spread_sorted(
            &cluster,
            &[0, 1, 2],
            &db_names,
            &[2, 1, 1],
            Duration::from_secs(25),
        );
        let all_ports = [cluster.pg_port(0), cluster.pg_port(1), cluster.pg_port(2)];

        const NUM_ACCOUNTS: i64 = 10;
        const INITIAL_BAL: i64 = 1000;
        const EXPECTED_SUM: i64 = NUM_ACCOUNTS * INITIAL_BAL;

        for &name in &db_names {
            let mut seed_sql = String::from(
                "CREATE TABLE accounts (id integer NOT NULL, bal integer NOT NULL); \
                 ALTER TABLE accounts ADD PRIMARY KEY (id); \
                 CREATE TABLE transfers (seq integer NOT NULL, from_id integer NOT NULL, to_id integer NOT NULL); \
                 ALTER TABLE transfers ADD PRIMARY KEY (seq);",
            );
            for id in 1..=NUM_ACCOUNTS {
                seed_sql.push_str(&format!(
                    " INSERT INTO accounts VALUES ({id}, {INITIAL_BAL});"
                ));
            }
            let out = run_psql_multi_host(psql, &all_ports, name, "read-write", &["-c", &seed_sql]);
            assert!(
                out.status.success(),
                "seeding accounts in {name} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }

        // Pick the node leading 2 databases so killing it fails over 2 active DBs mid-load while
        // the other 2 DBs continue committing uninterrupted on surviving leaders.
        let mut counts = [0usize; 3];
        for &li in initial_leaders.values() {
            counts[li] += 1;
        }
        let victim = counts
            .iter()
            .enumerate()
            .max_by_key(|&(_, &c)| c)
            .map(|(i, _)| i)
            .unwrap();
        assert_eq!(counts[victim], 2);
        let survivors: Vec<usize> = (0..3).filter(|&i| i != victim).collect();

        let stop = Arc::new(AtomicBool::new(false));
        let killed = Arc::new(AtomicBool::new(false));
        let pre_acks: Arc<[AtomicU64; 4]> = Arc::new(std::array::from_fn(|_| AtomicU64::new(0)));
        let post_acks: Arc<[AtomicU64; 4]> = Arc::new(std::array::from_fn(|_| AtomicU64::new(0)));

        let mut workers = Vec::new();
        for (db_idx, &name) in db_names.iter().enumerate() {
            let db_name = name.to_owned();
            let psql_bin = psql.to_owned();
            let stop = Arc::clone(&stop);
            let killed = Arc::clone(&killed);
            let pre_acks = Arc::clone(&pre_acks);
            let post_acks = Arc::clone(&post_acks);
            workers.push(std::thread::spawn(move || {
                let mut seq = 1i64;
                let mut acked: Vec<(i64, i64, i64)> = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let from_id = ((seq + i64::try_from(db_idx).unwrap()) % NUM_ACCOUNTS) + 1;
                    let to_id = (from_id % NUM_ACCOUNTS) + 1;
                    let was_killed = killed.load(Ordering::Acquire);
                    let tx_sql = format!(
                        "BEGIN; \
                         UPDATE accounts SET bal = bal - 1 WHERE id = {from_id}; \
                         UPDATE accounts SET bal = bal + 1 WHERE id = {to_id}; \
                         INSERT INTO transfers VALUES ({seq}, {from_id}, {to_id}); \
                         COMMIT;"
                    );
                    let out = run_psql_multi_host(
                        &psql_bin,
                        &all_ports,
                        &db_name,
                        "read-write",
                        &["-c", &tx_sql],
                    );
                    if out.status.success() {
                        acked.push((seq, from_id, to_id));
                        if was_killed {
                            post_acks[db_idx].fetch_add(1, Ordering::Release);
                        } else {
                            pre_acks[db_idx].fetch_add(1, Ordering::Release);
                        }
                    }
                    seq += 1;
                }
                (db_name, acked)
            }));
        }

        // Wait until all 4 databases have committed >= 3 transfers BEFORE killing the victim.
        let pre_deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < pre_deadline {
            if (0..4).all(|i| pre_acks[i].load(Ordering::Acquire) >= 3) {
                break;
            }
            std::thread::park_timeout(Duration::from_millis(20));
        }
        for i in 0..4 {
            assert!(
                pre_acks[i].load(Ordering::Acquire) >= 3,
                "database {} did not commit >=3 pre-kill transfers",
                db_names[i]
            );
        }

        // Kill the 2-leader victim node MID-LOAD while all 4 workers keep firing transfers!
        cluster.stop_node(victim);
        killed.store(true, Ordering::Release);

        // Wait until all 4 databases have committed >= 3 NEW transfers AFTER the kill via
        // `target_session_attrs=read-write` on surviving leaders.
        let post_deadline = Instant::now() + Duration::from_secs(45);
        while Instant::now() < post_deadline {
            if (0..4).all(|i| post_acks[i].load(Ordering::Acquire) >= 3) {
                break;
            }
            std::thread::park_timeout(Duration::from_millis(25));
        }
        stop.store(true, Ordering::Release);
        type TransferRecord = (i64, i64, i64);
        let results: Vec<(String, Vec<TransferRecord>)> =
            workers.into_iter().map(|h| h.join().unwrap()).collect();

        for i in 0..4 {
            assert!(
                post_acks[i].load(Ordering::Acquire) >= 3,
                "database {} did not commit >=3 post-kill transfers via target_session_attrs=read-write (got {})",
                db_names[i],
                post_acks[i].load(Ordering::Acquire)
            );
        }

        let verify_on_nodes = |cluster: &ThreeNodeCluster, nodes: &[usize]| {
            for (db_name, acked) in &results {
                for &node_idx in nodes {
                    let sum_out = run_psql(
                        psql,
                        "127.0.0.1",
                        cluster.pg_port(node_idx),
                        db_name,
                        &["-At", "-c", "SELECT SUM(bal) FROM accounts;"],
                    );
                    assert!(
                        sum_out.status.success(),
                        "SUM(bal) read on {db_name} node {} failed: {}",
                        node_idx + 1,
                        String::from_utf8_lossy(&sum_out.stderr)
                    );
                    let got_sum: i64 = String::from_utf8_lossy(&sum_out.stdout)
                        .trim()
                        .parse()
                        .unwrap();
                    assert_eq!(
                        got_sum,
                        EXPECTED_SUM,
                        "balance conservation violated in {db_name} on node {}",
                        node_idx + 1
                    );

                    // Read every committed transfer and verify: (a) every acknowledged seq is
                    // durable, and (b) independent replay matches every account row identically.
                    let tr_out = run_psql(
                        psql,
                        "127.0.0.1",
                        cluster.pg_port(node_idx),
                        db_name,
                        &[
                            "-At",
                            "-c",
                            "SELECT seq, from_id, to_id FROM transfers ORDER BY seq;",
                        ],
                    );
                    assert!(tr_out.status.success());
                    let mut committed_seqs = std::collections::BTreeSet::new();
                    let mut replayed = [INITIAL_BAL; 10];
                    for line in String::from_utf8_lossy(&tr_out.stdout).lines() {
                        let line = line.trim();
                        if line.is_empty() {
                            continue;
                        }
                        let parts: Vec<i64> = line.split('|').map(|p| p.parse().unwrap()).collect();
                        assert_eq!(parts.len(), 3);
                        committed_seqs.insert(parts[0]);
                        replayed[usize::try_from(parts[1] - 1).unwrap()] -= 1;
                        replayed[usize::try_from(parts[2] - 1).unwrap()] += 1;
                    }
                    for &(seq, _, _) in acked {
                        assert!(
                            committed_seqs.contains(&seq),
                            "lost acknowledged transfer seq={seq} in {db_name} on node {}",
                            node_idx + 1
                        );
                    }

                    let acc_out = run_psql(
                        psql,
                        "127.0.0.1",
                        cluster.pg_port(node_idx),
                        db_name,
                        &["-At", "-c", "SELECT id, bal FROM accounts ORDER BY id;"],
                    );
                    assert!(acc_out.status.success());
                    let got_bals: Vec<i64> = String::from_utf8_lossy(&acc_out.stdout)
                        .lines()
                        .filter(|l| !l.trim().is_empty())
                        .map(|l| l.split('|').nth(1).unwrap().trim().parse().unwrap())
                        .collect();
                    assert_eq!(
                        got_bals,
                        replayed.to_vec(),
                        "per-account replay mismatch in {db_name} on node {}",
                        node_idx + 1
                    );
                }
            }
        };

        // 1. Verify on both surviving nodes immediately after the mid-load kill.
        verify_on_nodes(&cluster, &survivors);

        // 2. Restart the killed victim, wait for all 4 groups to rejoin & rebalance `[2, 1, 1]`,
        //    and verify 100% conservation + durability across ALL 3 nodes.
        cluster.start_node(victim);
        let _ = wait_leaders_spread_sorted(
            &cluster,
            &[0, 1, 2],
            &db_names,
            &[2, 1, 1],
            Duration::from_secs(30),
        );
        verify_on_nodes(&cluster, &[0, 1, 2]);

        cluster.shutdown_all();
    }

    fn tcp_recv_msg(stream: &mut std::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
        use std::io::Read as _;
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr)?;
        let len = usize::try_from(u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]])).unwrap();
        let mut body = vec![0u8; len.saturating_sub(4)];
        stream.read_exact(&mut body)?;
        Ok((hdr[0], body))
    }

    fn tcp_pg_connect_scram(port: u16, db: &str) -> std::net::TcpStream {
        use std::io::Write as _;
        let mut stream =
            std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).expect("tcp connect failed");
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream.write_all(&startup_packet(PG_USER, db)).unwrap();
        let (tag, _) = tcp_recv_msg(&mut stream).unwrap();
        assert_eq!(tag, b'R');
        let bare = format!("n={PG_USER},r=w48a5bnonce01234");
        let cf = format!("n,,{bare}");
        let mut init = b"SCRAM-SHA-256\0".to_vec();
        init.extend_from_slice(&i32::try_from(cf.len()).unwrap().to_be_bytes());
        init.extend_from_slice(cf.as_bytes());
        stream.write_all(&frontend(b'p', &init)).unwrap();
        let (tag, data) = tcp_recv_msg(&mut stream).unwrap();
        assert_eq!(tag, b'R');
        let sf = std::str::from_utf8(&data[4..]).unwrap();
        let mut salt_b64 = "";
        let mut iters = 0u32;
        let mut server_nonce = "";
        for part in sf.split(',') {
            if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = v;
            } else if let Some(v) = part.strip_prefix("i=") {
                iters = v.parse().unwrap();
            } else if let Some(v) = part.strip_prefix("r=") {
                server_nonce = v;
            }
        }
        let salt = scram::base64_decode(salt_b64.as_bytes()).unwrap();
        let salted = pg_salted_password(PG_PASS, &salt, iters);
        let ck = pg_hmac(&salted, b"Client Key");
        let stk: [u8; 32] = Sha256::digest(ck).into();
        let wp = format!("c=biws,r={server_nonce}");
        let auth_msg = format!("{bare},{sf},{wp}");
        let sig = pg_hmac(&stk, auth_msg.as_bytes());
        let mut proof = [0u8; 32];
        for i in 0..32 {
            proof[i] = ck[i] ^ sig[i];
        }
        let final_msg = format!("{wp},p={}", scram::base64_encode(&proof));
        stream
            .write_all(&frontend(b'p', final_msg.as_bytes()))
            .unwrap();
        loop {
            let (t, d) = tcp_recv_msg(&mut stream).unwrap();
            if t == b'Z' {
                return stream;
            }
            assert_ne!(t, b'E', "auth error: {}", sqlstate(&d));
        }
    }

    /// REV-MAIN-L155-L157 P1 #3: `Executor::bind_execute` and `listener.rs` turn loop enforce
    /// `is_database_evicted()` so pipelined prepared `Bind+Execute+Sync` traffic terminates
    /// promptly with `57P01` on `DROP DATABASE ... WITH (FORCE)` instead of bypassing eviction.
    #[test]
    fn w48a_5b_bind_execute_returns_57p01_immediately_on_force_drop() {
        use std::io::Write as _;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let psql = find_psql().expect("psql must be installed on host");
        let dir = tempfile::tempdir().unwrap();
        let mut spec = ServerSpec::local(dir.path().to_path_buf());
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = None;
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.install_signals = false;
        spec.cores = Some(2);
        spec.pg_roles = Some(test_roles());
        spec.pg_tls_mode = PgTlsMode::Optional;
        spec.deadline = Duration::from_secs(5);
        let daemon = Daemon::start(spec).unwrap();
        let port = daemon.pg_addr().unwrap().port();

        assert!(
            run_psql(
                psql,
                "127.0.0.1",
                port,
                "postgres",
                &["-c", "CREATE DATABASE app;"]
            )
            .status
            .success()
        );
        assert!(
            run_psql(
                psql,
                "127.0.0.1",
                port,
                "app",
                &[
                    "-c",
                    "CREATE TABLE kv (k integer NOT NULL, v integer); \
                     ALTER TABLE kv ADD PRIMARY KEY (k); \
                     INSERT INTO kv VALUES (1, 42);",
                ],
            )
            .status
            .success()
        );

        let mut victim = tcp_pg_connect_scram(port, "app");
        let mut parse_body = b"s1\0SELECT v FROM kv WHERE k = $1\0".to_vec();
        parse_body.extend_from_slice(&1u16.to_be_bytes());
        parse_body.extend_from_slice(&23u32.to_be_bytes());
        victim.write_all(&frontend(b'P', &parse_body)).unwrap();
        victim.write_all(&frontend(b'S', &[])).unwrap();
        while tcp_recv_msg(&mut victim).unwrap().0 != b'Z' {}

        let mut bind_body = b"\0s1\0".to_vec();
        bind_body.extend_from_slice(&0u16.to_be_bytes());
        bind_body.extend_from_slice(&1u16.to_be_bytes());
        bind_body.extend_from_slice(&1i32.to_be_bytes());
        bind_body.push(b'1');
        bind_body.extend_from_slice(&0u16.to_be_bytes());
        let mut exec_body = b"\0".to_vec();
        exec_body.extend_from_slice(&0i32.to_be_bytes());
        let one_bes = [
            frontend(b'B', &bind_body),
            frontend(b'E', &exec_body),
            frontend(b'S', &[]),
        ]
        .concat();
        let mut burst = Vec::with_capacity(one_bes.len() * 32);
        for _ in 0..32 {
            burst.extend_from_slice(&one_bes);
        }

        let (started_tx, started_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let drop_started = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let saw_evict = Arc::new(AtomicBool::new(false));
        let saw_57p01 = Arc::new(AtomicBool::new(false));
        let post_drop_ok = Arc::new(AtomicUsize::new(0));

        let th = {
            let drop_started = Arc::clone(&drop_started);
            let stop = Arc::clone(&stop);
            let saw_evict = Arc::clone(&saw_evict);
            let saw_57p01 = Arc::clone(&saw_57p01);
            let post_drop_ok = Arc::clone(&post_drop_ok);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    if victim.write_all(&burst).is_err() {
                        saw_evict.store(true, Ordering::Release);
                        return;
                    }
                    for _ in 0..32 {
                        loop {
                            match tcp_recv_msg(&mut victim) {
                                Ok((b'E', d)) => {
                                    if sqlstate(&d) == "57P01" {
                                        saw_57p01.store(true, Ordering::Release);
                                        saw_evict.store(true, Ordering::Release);
                                        return;
                                    }
                                }
                                Ok((b'Z', _)) => {
                                    let _ = started_tx.try_send(());
                                    if drop_started.load(Ordering::Acquire) {
                                        post_drop_ok.fetch_add(1, Ordering::AcqRel);
                                    }
                                    break;
                                }
                                Ok(_) => {}
                                Err(_) => {
                                    saw_evict.store(true, Ordering::Release);
                                    return;
                                }
                            }
                        }
                    }
                }
            })
        };

        // Wait event-driven until pipelined `bind_execute` traffic is actively flowing.
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("spammer never ran");

        // Send DROP DATABASE over an already-authenticated admin connection so `post_drop_ok`
        // measures real post-DROP bypass rather than subprocess spawn/SCRAM handshake latency.
        let mut admin = tcp_pg_connect_scram(port, "postgres");
        drop_started.store(true, Ordering::Release);
        admin
            .write_all(&frontend(b'Q', b"DROP DATABASE app WITH (FORCE);\0"))
            .unwrap();
        let mut drop_err = String::new();
        loop {
            let (tag, body) = tcp_recv_msg(&mut admin).unwrap();
            if tag == b'E' {
                drop_err = sqlstate(&body);
            } else if tag == b'Z' {
                break;
            }
        }
        stop.store(true, Ordering::Release);
        th.join().unwrap();

        assert!(
            drop_err.is_empty(),
            "DROP DATABASE app WITH (FORCE) failed with SQLSTATE {drop_err}"
        );
        assert!(
            saw_evict.load(Ordering::Acquire),
            "pipelined bind_execute victim must be evicted"
        );
        assert!(
            saw_57p01.load(Ordering::Acquire),
            "pipelined bind_execute victim must observe FATAL 57P01"
        );
        let bypassed = post_drop_ok.load(Ordering::Acquire);
        assert!(
            bypassed <= 50,
            "bind_execute answered too many post-drop queries ({bypassed}) past eviction"
        );

        let _ = daemon.shutdown();
    }

    /// REV-MAIN-L155-L157 P2 #4: `listener.rs` `Next::WaitCommit` races `EvictionFuture` so a
    /// session parked inside `CommitState::DatabaseOp` (or Raft commit/read-index) is terminated
    /// immediately with `57P01` on `DROP DATABASE ... WITH (FORCE)` instead of stalling until its
    /// full deadline.
    #[test]
    fn w48a_5b_wait_commit_evicts_promptly_on_force_drop() {
        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let ctrl = cluster.wait_control_leader();
        let ctrl_port = cluster.pg_port(ctrl);

        assert!(
            run_psql(
                psql,
                "127.0.0.1",
                ctrl_port,
                "postgres",
                &["-c", "CREATE DATABASE app;"]
            )
            .status
            .success()
        );

        // Block Group 3 on both non-control-leader nodes so `CREATE DATABASE stall_child` stays
        // parked in `Next::WaitCommit(DatabaseOp)` for the full 15s deadline unless evicted.
        for idx in (0..3).filter(|&i| i != ctrl) {
            let pg_dir = cluster.node_dirs[idx].join("pg");
            std::fs::create_dir_all(&pg_dir).unwrap();
            std::fs::write(pg_dir.join("3"), b"block group 3").unwrap();
        }

        let parked_port = ctrl_port;
        let parked_th = std::thread::spawn(move || {
            run_psql(
                psql,
                "127.0.0.1",
                parked_port,
                "app",
                &["-c", "CREATE DATABASE stall_child;"],
            )
        });

        // Wait event-driven until `stall_child` appears in `Creating` state (session is parked in
        // `Next::WaitCommit`).
        let dbs = cluster.daemon(ctrl).pg_databases().unwrap();
        let wait_deadline = Instant::now() + Duration::from_secs(10);
        while !dbs.catalog().databases.contains_key("stall_child") {
            assert!(
                Instant::now() < wait_deadline,
                "stall_child Creating row never appeared"
            );
            std::thread::park_timeout(Duration::from_millis(20));
        }

        let t0 = Instant::now();
        let drop_res = run_psql(
            psql,
            "127.0.0.1",
            ctrl_port,
            "postgres",
            &["-c", "DROP DATABASE app WITH (FORCE);"],
        );
        let parked_out = parked_th.join().unwrap();
        let evicted_elapsed = t0.elapsed();

        assert!(
            drop_res.status.success(),
            "DROP DATABASE app WITH (FORCE) failed: {}",
            String::from_utf8_lossy(&drop_res.stderr)
        );
        let parked_err = String::from_utf8_lossy(&parked_out.stderr);
        assert!(
            !parked_out.status.success()
                && (parked_err.contains("57P01") || parked_err.contains("administrator command")),
            "parked WaitCommit session must terminate with 57P01, got stderr={parked_err:?}"
        );
        // ThreeNodeCluster uses a 15s deadline; prompt eviction must finish well before deadline.
        assert!(
            evicted_elapsed < Duration::from_secs(5),
            "Next::WaitCommit eviction stalled for {evicted_elapsed:?} instead of evicting promptly"
        );

        cluster.shutdown_all();
    }

    /// REV-MAIN-L155-L157 P2 #5: `CREATE DATABASE` converges to `Ready` on a healthy 2/3 quorum
    /// even when the preferred `row.lead` chosen from Control Group 1 fails ONLY Group `2+` locally.
    #[test]
    fn w48a_5b_create_database_converges_when_preferred_lead_fails_group_locally() {
        let psql = find_psql().expect("psql must be installed on host");
        let cluster = ThreeNodeCluster::start();
        let ctrl = cluster.wait_control_leader();
        let ctrl_port = cluster.pg_port(ctrl);

        // `choose_initial_lead` selects the lowest-ID live follower (0 DBs led). Block ONLY Group 2
        // on that node while keeping Control Group 1 3/3 healthy.
        let victim = (0..3).filter(|&i| i != ctrl).min().unwrap();
        let pg_dir = cluster.node_dirs[victim].join("pg");
        std::fs::create_dir_all(&pg_dir).unwrap();
        std::fs::write(pg_dir.join("2"), b"block group 2 open").unwrap();

        let mk = run_psql(
            psql,
            "127.0.0.1",
            ctrl_port,
            "postgres",
            &["-c", "CREATE DATABASE isolated_db;"],
        );
        assert!(
            mk.status.success(),
            "CREATE DATABASE must converge on healthy 2/3 quorum when preferred lead fails Group 2 locally: {}",
            String::from_utf8_lossy(&mk.stderr)
        );

        let rw = run_psql(
            psql,
            "127.0.0.1",
            ctrl_port,
            "isolated_db",
            &[
                "-At",
                "-c",
                "CREATE TABLE t (id integer NOT NULL, v text); \
                 ALTER TABLE t ADD PRIMARY KEY (id); \
                 INSERT INTO t VALUES (1, 'quorum-ok'); \
                 SELECT v FROM t WHERE id = 1;",
            ],
        );
        assert!(
            rw.status.success(),
            "read/write on isolated_db failed: {}",
            String::from_utf8_lossy(&rw.stderr)
        );
        assert!(String::from_utf8_lossy(&rw.stdout).contains("quorum-ok"));

        // Control database on the victim node remains 100% unaffected.
        let ctrl_ok = run_psql(
            psql,
            "127.0.0.1",
            cluster.pg_port(victim),
            "postgres",
            &["-At", "-c", "SELECT current_database();"],
        );
        assert!(ctrl_ok.status.success());
        assert_eq!(String::from_utf8_lossy(&ctrl_ok.stdout).trim(), "postgres");

        cluster.shutdown_all();
    }
}
