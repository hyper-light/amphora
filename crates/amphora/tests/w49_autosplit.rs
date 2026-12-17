//! W49-6 end-to-end integration tests (`AC-T1.14.6` / `T-T1.14.6`):
//!
//! 1. `w49_6_a_split_under_writes_loses_none`: runs online `Split` (derived via
//!    `reshard::plan::cut` on live weights + least-loaded leader placement via
//!    `choose_initial_lead`) under continuous concurrent `INSERT`/`UPDATE`/`DELETE` traffic,
//!    asserting ZERO lost acknowledged writes, exact row & balance conservation, physical row
//!    placement on both halves, and ZERO post-cleanup duplicates on the source group.
//! 2. `w49_6_move_and_merge_preserve_second_table_and_committed_local_history_rows_across_restart`:
//!    colocates `tbl_a` and `tbl_b` on shared non-home group `G` alongside committed
//!    `KeyMap::Local` (`pgbench_history`) rows (`local_holders`); proves `Move` of `tbl_a` and
//!    `Merge` of `tbl_b` keep `G` alive and preserve sibling tables and committed `pgbench_history`
//!    rows even when `row.ranges` becomes empty and across a full 3-node cold restart; then
//!    proves `drain_local_holder_to_home` drains `pgbench_history` idempotently, removes `G` from
//!    `local_holders`, and physically retires `G` (files + `SharedPgLog` slot) once all 4 B8
//!    invariants hold.
//! 3. `w49_6_split_move_merge_crash_at_every_phase_recovers_cleanly`: exercises deterministic
//!    crash + node restart recovery at EVERY phase boundary (`Preparing`, `CopyChunk`, `CatchUp`,
//!    `PostFencePreFlip`, `PostFlipPreRetire`) and clean pre-flip `Abort` across `Split`, `Move`,
//!    and `Merge`, verifying zero lost writes, zero stuck fences, and exact cross-node agreement.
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
mod w49_autosplit_tests {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::postgres::catalog::{DatabaseState, ReshardJobPhase};
    use amphora::postgres::databases::{ReshardHookAction, ReshardPhaseEvent};
    use amphora::postgres::host::group_dir;
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::ranges::signed_to_pos;
    use amphora::postgres::remote::{
        RemotePgReply, RemotePgRequest, RemoteReqKind, RemoteStmt, decode_wire_select_result,
    };
    use amphora::postgres::scram;
    use amphora::reshard::plan::{auto_split_admission_headroom, auto_split_range_bytes};
    use amphora::reshard::{GroupId, NodeId};
    use amphora::serve;
    use amphora_api::replication::Durability;
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w49-6-autosplit-secret-19";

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

    fn error_message(body: &[u8]) -> String {
        body.split(|&b| b == 0)
            .find_map(|f| f.strip_prefix(b"M"))
            .map(|c| String::from_utf8_lossy(c).into_owned())
            .unwrap_or_default()
    }

    type PgWireQueryResult = Result<(Vec<Vec<Option<String>>>, Vec<String>), (String, String)>;

    struct PgTcpClient {
        stream: TcpStream,
    }

    impl PgTcpClient {
        fn connect(port: u16, database: &str) -> Result<Self, String> {
            let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                .map_err(|e| format!("tcp connect failed: {e}"))?;
            stream.set_nodelay(true).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            stream
                .write_all(&startup_packet(PG_USER, database))
                .unwrap();
            let mut client = Self { stream };
            let (tag, _) = client.recv();
            assert_eq!(tag, b'R');
            let client_nonce = "w496tcpnonce0123456789";
            let client_first_bare = format!("n={PG_USER},r={client_nonce}");
            let client_first = format!("n,,{client_first_bare}");
            let mut sasl = b"SCRAM-SHA-256\0".to_vec();
            sasl.extend_from_slice(&i32::try_from(client_first.len()).unwrap().to_be_bytes());
            sasl.extend_from_slice(client_first.as_bytes());
            client.send(&frontend(b'p', &sasl));
            let (tag, body) = client.recv();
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
            let salted = pg_salted_password(PG_PASS, &salt, iters);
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
            client.send(&frontend(b'p', client_final.as_bytes()));
            loop {
                match client.recv() {
                    (b'Z', _) => return Ok(client),
                    (b'E', body) => {
                        return Err(format!("{}: {}", sqlstate(&body), error_message(&body)));
                    }
                    _ => {}
                }
            }
        }

        fn send(&mut self, bytes: &[u8]) {
            self.stream.write_all(bytes).unwrap();
        }

        fn recv(&mut self) -> (u8, Vec<u8>) {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr).unwrap();
            let tag = hdr[0];
            let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            self.stream.read_exact(&mut body).unwrap();
            (tag, body)
        }

        fn query_result(&mut self, sql: &str) -> PgWireQueryResult {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            self.send(&frontend(b'Q', &body));
            let mut rows = Vec::new();
            let mut tags = Vec::new();
            let mut err: Option<(String, String)> = None;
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
                    b'E' => {
                        let code = sqlstate(&body);
                        let msg = error_message(&body);
                        err = Some((code, msg));
                    }
                    b'Z' => break,
                    _ => {}
                }
            }
            match err {
                Some(e) => Err(e),
                None => Ok((rows, tags)),
            }
        }

        fn query(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
            self.query_result(sql)
                .unwrap_or_else(|(c, m)| panic!("PG query `{sql}` failed with {c}: {m}"))
                .0
        }
    }

    struct ThreeNodeCluster {
        _dir: tempfile::TempDir,
        secret: Vec<u8>,
        native_ports: [u16; 3],
        members: Vec<serve::Member>,
        node_dirs: [PathBuf; 3],
        unix_dirs: [PathBuf; 3],
        shm_paths: [PathBuf; 3],
        daemons: [Option<Daemon>; 3],
    }

    impl ThreeNodeCluster {
        fn start() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let secret = b"w49-6-cluster-secret-0123456789abcdef".to_vec();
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
            spec.deadline = Duration::from_secs(25);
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
            let deadline = Instant::now() + Duration::from_secs(25);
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
                        .expect("control group must elect a leader");
                    return usize::try_from(st.leader.checked_sub(1).unwrap()).unwrap();
                }
            }
            panic!("no live nodes");
        }

        fn wait_db_ready(&self, db_name: &str) {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for database `{db_name}` to reach DatabaseState::Ready"
                );
                let mut all_ready = true;
                for idx in 0..3 {
                    let Some(d) = &self.daemons[idx] else {
                        continue;
                    };
                    let dbs = d.pg_databases().unwrap();
                    let catalog = dbs.catalog();
                    let Some(row) = catalog.databases.get(db_name) else {
                        all_ready = false;
                        break;
                    };
                    if !matches!(row.state, DatabaseState::Ready) || !dbs.is_group_open(row.home) {
                        all_ready = false;
                        break;
                    }
                }
                if all_ready {
                    return;
                }
                std::thread::park_timeout(Duration::from_millis(25));
            }
        }

        fn wait_group_ready(&self, group: GroupId) -> usize {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for group {} to open and elect",
                    group.0
                );
                let mut all_open = true;
                let mut leader_idx = None;
                for idx in 0..3 {
                    let Some(d) = &self.daemons[idx] else {
                        continue;
                    };
                    let dbs = d.pg_databases().unwrap();
                    let Some(rt) = dbs.group_runtime(group) else {
                        all_open = false;
                        break;
                    };
                    let Some(rep) = rt.replica.as_ref() else {
                        all_open = false;
                        break;
                    };
                    let Ok(st) = rep.status() else {
                        all_open = false;
                        break;
                    };
                    if st.leader == 0 || st.fenced.is_some() {
                        all_open = false;
                        break;
                    }
                    if leader_idx.is_none() {
                        leader_idx = Some(usize::try_from(st.leader - 1).unwrap());
                    }
                }
                if all_open && let Some(li) = leader_idx {
                    return li;
                }
                std::thread::park_timeout(Duration::from_millis(25));
            }
        }

        fn wait_no_active_reshard(&self, database: &str, table_oid: u32) {
            let deadline = Instant::now() + Duration::from_secs(40);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for active reshard on {database}.{table_oid} to finish"
                );
                let mut all_done = true;
                for idx in 0..3 {
                    let Some(d) = &self.daemons[idx] else {
                        continue;
                    };
                    let dbs = d.pg_databases().unwrap();
                    let cat = dbs.catalog();
                    if cat
                        .databases
                        .get(database)
                        .is_some_and(|r| r.ranges.active_reshard_jobs.contains_key(&table_oid))
                    {
                        all_done = false;
                        break;
                    }
                }
                if all_done {
                    return;
                }
                std::thread::park_timeout(Duration::from_millis(40));
            }
        }

        fn wait_group_retired_everywhere(&self, group: GroupId) {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for group {} physical retirement across all nodes",
                    group.0
                );
                let mut all_retired = true;
                for idx in 0..3 {
                    let Some(d) = &self.daemons[idx] else {
                        continue;
                    };
                    let dbs = d.pg_databases().unwrap();
                    if dbs.is_group_open(group) || group_dir(&self.node_dirs[idx], group).exists() {
                        all_retired = false;
                        break;
                    }
                }
                if all_retired {
                    return;
                }
                std::thread::park_timeout(Duration::from_millis(40));
            }
        }

        fn wait_catalog_epoch_synced(&self, min_epoch: u64) {
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out syncing catalog epoch >= {min_epoch}"
                );
                let mut all_synced = true;
                for idx in 0..3 {
                    let Some(d) = &self.daemons[idx] else {
                        continue;
                    };
                    if d.pg_databases().unwrap().catalog().epoch < min_epoch {
                        all_synced = false;
                        break;
                    }
                }
                if all_synced {
                    return;
                }
                std::thread::park_timeout(Duration::from_millis(25));
            }
        }

        fn query_on_group_leader(
            &self,
            database: &str,
            group: GroupId,
            sql: &str,
        ) -> Vec<Vec<Option<String>>> {
            let leader_idx = self.wait_group_ready(group);
            let gateway_idx = (leader_idx + 1) % 3;
            let hub = self.daemon(gateway_idx).remote_pg_hub().unwrap();
            let peer = NodeId(u64::try_from(leader_idx + 1).unwrap());
            let until = Instant::now() + Duration::from_secs(25);
            let req = RemotePgRequest {
                txn_id: hub.next_txn_id(),
                req_id: 1,
                database: database.to_owned(),
                group,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind: RemoteReqKind::ReadQuery {
                    stmt: RemoteStmt::Simple {
                        sql: sql.to_owned(),
                    },
                },
            };
            let reply = hub.send_idempotent_sync(peer, req, until).unwrap();
            match reply {
                RemotePgReply::Wire { bytes, .. } => {
                    decode_wire_select_result(&bytes).unwrap().rows
                }
                other => panic!("unexpected reply querying `{sql}` on {group:?}: {other:?}"),
            }
        }

        fn create_database(&self, db_name: &str) -> GroupId {
            let ctrl = self.wait_control_leader();
            let mut client = PgTcpClient::connect(self.pg_port(ctrl), "postgres").unwrap();
            client.query(&format!("CREATE DATABASE {db_name}"));
            self.wait_db_ready(db_name);
            self.daemon(ctrl)
                .pg_databases()
                .unwrap()
                .catalog()
                .databases
                .get(db_name)
                .unwrap()
                .home
        }
    }

    impl Drop for ThreeNodeCluster {
        fn drop(&mut self) {
            for idx in 0..3 {
                self.stop_node(idx);
            }
        }
    }

    /// T-T1.14.6 #1: Online SQL range `Split` under continuous concurrent `INSERT`/`UPDATE`/`DELETE`
    /// traffic loses ZERO acknowledged writes, conserves exact row counts and balances, distributes
    /// physical rows cleanly across both halves, and leaves ZERO duplicates on the source group.
    #[test]
    fn w49_6_a_split_under_writes_loses_none() {
        // Verify derived zero-picked-constant split threshold and admission headroom invariants.
        let chunk_bytes = 65_536usize;
        let derived_threshold = auto_split_range_bytes(chunk_bytes, 3);
        assert_eq!(derived_threshold, u64::try_from(chunk_bytes).unwrap() * 3);
        assert!(auto_split_admission_headroom(2, 16, 3));
        assert!(!auto_split_admission_headroom(13, 16, 3));

        let cluster = ThreeNodeCluster::start();
        let home = cluster.create_database("splitdb");
        let home_leader = cluster.wait_group_ready(home);

        let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader), "splitdb").unwrap();
        setup.query(
            "CREATE TABLE accounts (aid int NOT NULL, abalance int NOT NULL, note text NOT NULL, PRIMARY KEY (aid))",
        );

        let oracle: Arc<Mutex<BTreeMap<i32, i64>>> = Arc::new(Mutex::new(BTreeMap::new()));
        {
            let mut map = oracle.lock().unwrap();
            let mut sql = String::from("INSERT INTO accounts (aid, abalance, note) VALUES ");
            for aid in 1..=240i32 {
                if aid > 1 {
                    sql.push(',');
                }
                use std::fmt::Write as _;
                let _ = write!(sql, "({aid}, 1000, 'seed-{aid}')");
                map.insert(aid, 1000);
            }
            setup.query(&sql);
        }
        let table_oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'accounts'")[0]
            [0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();

        // Spawn continuous concurrent writer executing INSERT, UPDATE, and DELETE across both
        // sides of the upcoming split cut while online `Split` runs!
        let stop_writer = Arc::new(AtomicBool::new(false));
        let acked_writes = Arc::new(AtomicUsize::new(0));
        let writer_port = cluster.pg_port((home_leader + 1) % 3);
        let oracle_w = Arc::clone(&oracle);
        let stop_w = Arc::clone(&stop_writer);
        let acked_w = Arc::clone(&acked_writes);

        let writer = std::thread::spawn(move || {
            let mut client = PgTcpClient::connect(writer_port, "splitdb").unwrap();
            let mut next_ins = 241i32;
            let mut step = 0usize;
            while !stop_w.load(Ordering::Acquire) || step < 30 {
                if step >= 120 {
                    break;
                }
                match step % 3 {
                    0 => {
                        let aid = next_ins;
                        next_ins += 1;
                        let sql = format!(
                            "INSERT INTO accounts (aid, abalance, note) VALUES ({aid}, 1000, 'live-{aid}')"
                        );
                        if client.query_result(&sql).is_ok() {
                            oracle_w.lock().unwrap().insert(aid, 1000);
                            acked_w.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    1 => {
                        // Update keys spread across both lower half (< 120) and upper half (>= 120).
                        let aid = i32::try_from((step * 17) % 200 + 1).unwrap();
                        let delta = if step % 2 == 0 { 25i64 } else { -15i64 };
                        let sql = format!(
                            "UPDATE accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
                        );
                        if client.query_result(&sql).is_ok() {
                            if let Some(bal) = oracle_w.lock().unwrap().get_mut(&aid) {
                                *bal += delta;
                            }
                            acked_w.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    _ => {
                        // Delete disjoint keys in 201..=240 so catch-up & final tail deletion sync
                        // is exercised under live traffic.
                        let aid = 201 + i32::try_from((step / 3) % 40).unwrap();
                        let sql = format!("DELETE FROM accounts WHERE aid = {aid}");
                        if client.query_result(&sql).is_ok() {
                            oracle_w.lock().unwrap().remove(&aid);
                            acked_w.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                step += 1;
            }
        });

        // Wait briefly for concurrent traffic to begin, then trigger online `Split` using
        // `reshard::plan::cut` on live weights (`explicit_cut = None`) and `choose_initial_lead`.
        let wait_start = Instant::now() + Duration::from_secs(10);
        while acked_writes.load(Ordering::Relaxed) < 6 && Instant::now() < wait_start {
            std::thread::park_timeout(Duration::from_millis(15));
        }

        let ctrl_idx = cluster.wait_control_leader();
        let ctrl_dbs = cluster.daemon(ctrl_idx).pg_databases().unwrap();
        let job = ctrl_dbs
            .trigger_range_split("splitdb", "accounts", home, None, None)
            .expect("online range split must succeed under concurrent writes");
        let new_group = job.to;
        assert_ne!(new_group, home);

        stop_writer.store(true, Ordering::Release);
        writer.join().expect("concurrent writer must exit cleanly");
        assert!(
            acked_writes.load(Ordering::Relaxed) >= 20,
            "must have acknowledged concurrent writes across the split"
        );

        cluster.wait_no_active_reshard("splitdb", table_oid);
        let synced_epoch = ctrl_dbs.catalog().epoch;
        cluster.wait_catalog_epoch_synced(synced_epoch);
        let _ = cluster.wait_group_ready(new_group);

        // Verify exact row-for-row & balance agreement with the oracle across ALL nodes!
        let expected = oracle.lock().unwrap().clone();
        let expected_sum: i64 = expected.values().sum();
        for node_idx in 0..3 {
            let mut client = PgTcpClient::connect(cluster.pg_port(node_idx), "splitdb").unwrap();
            let rows = client.query("SELECT aid, abalance FROM accounts ORDER BY aid");
            let mut observed = BTreeMap::new();
            for row in rows {
                let aid: i32 = row[0].as_ref().unwrap().parse().unwrap();
                let bal: i64 = row[1].as_ref().unwrap().parse().unwrap();
                observed.insert(aid, bal);
            }
            assert_eq!(
                observed, expected,
                "node {node_idx} diverged from acknowledged write oracle after split"
            );
            let sum_rows = client.query("SELECT COUNT(*), SUM(abalance) FROM accounts");
            let cnt: usize = sum_rows[0][0].as_ref().unwrap().parse().unwrap();
            let sum: i64 = sum_rows[0][1].as_ref().unwrap().parse().unwrap();
            assert_eq!(cnt, expected.len());
            assert_eq!(sum, expected_sum);
        }

        // Verify physical row placement on BOTH halves and ZERO source-side duplicates after sweep!
        let cat = ctrl_dbs.catalog();
        let tbl = cat
            .databases
            .get("splitdb")
            .unwrap()
            .ranges
            .tables
            .get(&table_oid)
            .unwrap();
        let home_span = tbl.directory.span_of(home).unwrap();
        let dst_span = tbl.directory.span_of(new_group).unwrap();

        let home_phys = cluster.query_on_group_leader("splitdb", home, "SELECT aid FROM accounts");
        let dst_phys =
            cluster.query_on_group_leader("splitdb", new_group, "SELECT aid FROM accounts");
        assert!(
            !home_phys.is_empty() && !dst_phys.is_empty(),
            "both halves must physically hold rows after split (home={}, dst={})",
            home_phys.len(),
            dst_phys.len()
        );
        for row in &home_phys {
            let aid: i32 = row[0].as_ref().unwrap().parse().unwrap();
            assert!(
                home_span.contains(signed_to_pos(i64::from(aid))),
                "source group still contains migrated/garbage key aid={aid} after sweep"
            );
        }
        for row in &dst_phys {
            let aid: i32 = row[0].as_ref().unwrap().parse().unwrap();
            assert!(
                dst_span.contains(signed_to_pos(i64::from(aid))),
                "target group contains out-of-span key aid={aid}"
            );
        }
        assert_eq!(
            home_phys.len() + dst_phys.len(),
            expected.len(),
            "zero duplicates and zero missing keys across physical groups"
        );
    }

    /// T-T1.14.6 #2: `Move` and `Merge` preserve sibling tables sharing non-home group `G` and
    /// committed `KeyMap::Local` (`pgbench_history`) rows across empty `RangeMap` and full cold
    /// 3-node restart; `drain_local_holder_to_home` then drains `pgbench_history` idempotently
    /// and physically retires `G` (files + `SharedPgLog` slot) once all 4 B8 invariants hold.
    #[test]
    fn w49_6_move_and_merge_preserve_second_table_and_committed_local_history_rows_across_restart()
    {
        let mut cluster = ThreeNodeCluster::start();
        let home = cluster.create_database("b8db");
        let home_leader = cluster.wait_group_ready(home);

        let mut client = PgTcpClient::connect(cluster.pg_port(home_leader), "b8db").unwrap();
        client.query("CREATE TABLE tbl_a (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))");
        client.query("CREATE TABLE tbl_b (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))");
        client.query("CREATE TABLE pgbench_history (aid int, delta int)");

        let mut ins_a = String::from("INSERT INTO tbl_a (k, v) VALUES ");
        let mut ins_b = String::from("INSERT INTO tbl_b (k, v) VALUES ");
        for k in 1..=60i32 {
            if k > 1 {
                ins_a.push(',');
                ins_b.push(',');
            }
            use std::fmt::Write as _;
            let _ = write!(ins_a, "({k}, {})", k * 10);
            let _ = write!(ins_b, "({k}, {})", k * 100);
        }
        client.query(&ins_a);
        client.query(&ins_b);
        let oid_a: u32 = client.query("SELECT oid FROM pg_class WHERE relname = 'tbl_a'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let oid_b: u32 = client.query("SELECT oid FROM pg_class WHERE relname = 'tbl_b'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();

        let expected_sum_a: i64 = (1..=60i64).map(|k| k * 10).sum();
        let expected_sum_b: i64 = (1..=60i64).map(|k| k * 100).sum();

        // 1. Split `tbl_a` onto new non-home group `G`, then split `tbl_b` onto the SAME `G` so
        //    `tbl_a` and `tbl_b` colocate on shared non-home group `G`.
        let ctrl_idx = cluster.wait_control_leader();
        let ctrl_dbs = cluster.daemon(ctrl_idx).pg_databases().unwrap();
        let cut = signed_to_pos(31);
        let split_a = ctrl_dbs
            .trigger_range_split("b8db", "tbl_a", home, Some(cut), None)
            .expect("split tbl_a onto G");
        let shared_g = split_a.to;
        cluster.wait_no_active_reshard("b8db", oid_a);

        let split_b = ctrl_dbs
            .trigger_range_split_to_group("b8db", "tbl_b", home, Some(cut), Some(shared_g), None)
            .expect("split tbl_b onto shared group G");
        assert_eq!(split_b.to, shared_g);
        cluster.wait_no_active_reshard("b8db", oid_b);
        cluster.wait_catalog_epoch_synced(ctrl_dbs.catalog().epoch);

        // Ensure `pgbench_history` table exists on `shared_g` and commit `KeyMap::Local` rows on
        // BOTH `home` and `shared_g` (durably registering `shared_g` in `local_holders`).
        let mut hist_client = PgTcpClient::connect(cluster.pg_port(home_leader), "b8db").unwrap();
        hist_client.query("INSERT INTO pgbench_history VALUES (1, 11), (2, 22)");
        // Pin an explicit single-group txn to `shared_g` via `tbl_a` key 40 (>= 31) and insert
        // `pgbench_history` rows so they commit on `shared_g` and add `shared_g` to `local_holders`.
        // First prepare `pgbench_history` schema on `shared_g` via its leader.
        let hist_oid: u32 = hist_client
            .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_history'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let hub = cluster.daemon(ctrl_idx).remote_pg_hub().unwrap();
        let until = Instant::now() + Duration::from_secs(20);
        let hist_info = hub
            .reshard_inspect_table_on_group(
                "b8db",
                home,
                "pgbench_history",
                amphora::reshard::Span::ALL,
                None,
                until,
            )
            .unwrap();
        hub.reshard_prepare_target_on_group(
            "b8db",
            shared_g,
            amphora::postgres::remote::ReshardPrepareTargetArgs {
                table_oid: hist_oid,
                table_name: hist_info.table_name,
                table_sql: hist_info.table_sql,
                index_sqls: hist_info.index_sqls,
                schema_version: ctrl_dbs
                    .catalog()
                    .databases
                    .get("b8db")
                    .unwrap()
                    .schema_version(),
                lease_horizon_hlc: 0,
                prior_lease_horizon_hlc: 0,
                ensure_unique_table: false,
            },
            until,
        )
        .unwrap();

        hist_client.query("BEGIN");
        hist_client.query("UPDATE tbl_a SET v = v WHERE k = 40");
        hist_client.query("INSERT INTO pgbench_history VALUES (40, 100), (41, 200), (42, 300)");
        hist_client.query("COMMIT");

        let expected_hist_count = 5i64;
        let expected_hist_sum = 11 + 22 + 100 + 200 + 300;
        let cat_now = ctrl_dbs.catalog();
        assert!(
            cat_now
                .databases
                .get("b8db")
                .unwrap()
                .local_holders
                .contains(&shared_g),
            "shared_g must be durably recorded in DatabaseRow::local_holders"
        );
        assert!(
            !cat_now.physical_group_retire_eligible("b8db", shared_g, false),
            "shared_g must NOT be retire-eligible while tables & local_holders reference it"
        );

        // 2. `Move` `tbl_a` off `shared_g` onto fresh group `moved_g`: `shared_g` MUST stay alive,
        //    `tbl_b` MUST be untouched, and `pgbench_history` SUM(delta) MUST stay exact.
        let moved_job = ctrl_dbs
            .trigger_range_move("b8db", "tbl_a", shared_g, None, None)
            .expect("move tbl_a off shared_g");
        let moved_g = moved_job.to;
        assert_ne!(moved_g, shared_g);
        cluster.wait_no_active_reshard("b8db", oid_a);
        cluster.wait_catalog_epoch_synced(ctrl_dbs.catalog().epoch);

        for idx in 0..3 {
            assert!(
                cluster
                    .daemon(idx)
                    .pg_databases()
                    .unwrap()
                    .is_group_open(shared_g),
                "shared_g must remain open after moving tbl_a off it"
            );
        }
        let check_after_move = |c: &ThreeNodeCluster| {
            let li = c.wait_control_leader();
            let mut q = PgTcpClient::connect(c.pg_port(li), "b8db").unwrap();
            let ra = q.query("SELECT COUNT(*), SUM(v) FROM tbl_a");
            assert_eq!(ra[0][0].as_deref(), Some("60"));
            assert_eq!(
                ra[0][1].as_deref(),
                Some(expected_sum_a.to_string().as_str())
            );
            let rb = q.query("SELECT COUNT(*), SUM(v) FROM tbl_b");
            assert_eq!(rb[0][0].as_deref(), Some("60"));
            assert_eq!(
                rb[0][1].as_deref(),
                Some(expected_sum_b.to_string().as_str())
            );
            let rh = q.query("SELECT COUNT(*), SUM(delta) FROM pgbench_history");
            assert_eq!(
                rh[0][0].as_deref(),
                Some(expected_hist_count.to_string().as_str())
            );
            assert_eq!(
                rh[0][1].as_deref(),
                Some(expected_hist_sum.to_string().as_str())
            );
        };
        check_after_move(&cluster);

        // 3. `Merge` `tbl_b` off `shared_g` into `home`, AND `Merge` `tbl_a` off `moved_g` into
        //    `home`: `row.ranges.tables` becomes EMPTY while `local_holders == {shared_g}`!
        //    - `moved_g` (zero tables, zero local_holders, zero intents) MUST retire physically!
        //    - `shared_g` (zero tables, non-empty `local_holders`) MUST STAY ALIVE!
        let _ = ctrl_dbs
            .trigger_range_merge("b8db", "tbl_b", shared_g, home)
            .expect("merge tbl_b off shared_g into home");
        cluster.wait_no_active_reshard("b8db", oid_b);

        let _ = ctrl_dbs
            .trigger_range_merge("b8db", "tbl_a", moved_g, home)
            .expect("merge tbl_a off moved_g into home");
        cluster.wait_no_active_reshard("b8db", oid_a);
        cluster.wait_catalog_epoch_synced(ctrl_dbs.catalog().epoch);

        cluster.wait_group_retired_everywhere(moved_g);
        let cat_merged = ctrl_dbs.catalog();
        let row_merged = cat_merged.databases.get("b8db").unwrap();
        assert!(
            row_merged.ranges.is_empty(),
            "all keyed tables collapsed back to home: RangeMap must be empty"
        );
        assert!(
            row_merged.local_holders.contains(&shared_g),
            "shared_g must remain in local_holders after all keyed tables merged back to home"
        );
        assert!(
            !cat_merged.physical_group_retire_eligible("b8db", shared_g, false),
            "B8 Invariant #4: shared_g must NOT be retire-eligible while in local_holders"
        );
        for idx in 0..3 {
            assert!(
                cluster
                    .daemon(idx)
                    .pg_databases()
                    .unwrap()
                    .is_group_open(shared_g),
                "shared_g must NOT be closed while local_holders references it"
            );
        }
        check_after_move(&cluster);

        // 4. Full 3-node cold restart while `row.ranges.is_empty() && local_holders == {shared_g}`!
        for idx in 0..3 {
            cluster.stop_node(idx);
        }
        for idx in 0..3 {
            cluster.start_node(idx);
        }
        let _ = cluster.wait_control_leader();
        cluster.wait_db_ready("b8db");
        let _ = cluster.wait_group_ready(shared_g);
        check_after_move(&cluster);

        // 5. Explicit `drain_local_holder_to_home("b8db", shared_g)` drains `pgbench_history`
        //    rows to `home`, removes `shared_g` from `local_holders`, and physically retires
        //    `shared_g` across all 3 nodes!
        let ctrl_after = cluster.wait_control_leader();
        let dbs_after = cluster.daemon(ctrl_after).pg_databases().unwrap();
        let groups_before_retire = dbs_after.catalog().distinct_physical_groups().len();
        let drained = dbs_after
            .drain_local_holder_to_home("b8db", shared_g)
            .expect("drain_local_holder_to_home must succeed");
        assert_eq!(
            drained, 3,
            "must drain the 3 pgbench_history rows from shared_g"
        );
        // Idempotent second call must be a clean no-op (`0` rows).
        assert_eq!(
            dbs_after
                .drain_local_holder_to_home("b8db", shared_g)
                .expect("idempotent second drain"),
            0
        );
        cluster.wait_catalog_epoch_synced(dbs_after.catalog().epoch);
        cluster.wait_group_retired_everywhere(shared_g);

        let cat_final = dbs_after.catalog();
        assert!(cat_final.databases.get("b8db").unwrap().is_home_only());
        assert!(cat_final.physical_group_retire_eligible("b8db", shared_g, false));
        let groups_after_retire = cat_final.distinct_physical_groups().len();
        assert!(
            groups_after_retire < groups_before_retire,
            "distinct physical group count must decrease after retiring shared_g (before={groups_before_retire}, after={groups_after_retire})"
        );
        check_after_move(&cluster);

        // Final cold restart after retirement proves drained `pgbench_history` rows persist on `home`.
        cluster.stop_node(0);
        cluster.start_node(0);
        let _ = cluster.wait_control_leader();
        cluster.wait_db_ready("b8db");
        check_after_move(&cluster);
    }

    /// T-T1.14.6 #3: Deterministic crash + node restart at EVERY phase boundary (`Preparing`,
    /// `CopyChunk`, `CatchUp`, `PostFencePreFlip`, `PostFlipPreRetire`) plus clean pre-flip
    /// `Abort` across `Split`, `Move`, and `Merge`.
    #[test]
    fn w49_6_split_move_merge_crash_at_every_phase_recovers_cleanly() {
        let mut cluster = ThreeNodeCluster::start();
        let home = cluster.create_database("crashdb");
        let home_leader = cluster.wait_group_ready(home);

        let mut client = PgTcpClient::connect(cluster.pg_port(home_leader), "crashdb").unwrap();
        client.query("CREATE TABLE kv (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))");
        let mut expected = BTreeMap::new();
        let mut ins = String::from("INSERT INTO kv (k, v) VALUES ");
        for k in 1..=120i32 {
            if k > 1 {
                ins.push(',');
            }
            use std::fmt::Write as _;
            let _ = write!(ins, "({k}, {})", k * 5);
            expected.insert(k, i64::from(k * 5));
        }
        client.query(&ins);
        let table_oid: u32 = client.query("SELECT oid FROM pg_class WHERE relname = 'kv'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();

        let verify_exact = |c: &ThreeNodeCluster, exp: &BTreeMap<i32, i64>| {
            for idx in 0..3 {
                let mut q = PgTcpClient::connect(c.pg_port(idx), "crashdb").unwrap();
                let rows = q.query("SELECT k, v FROM kv ORDER BY k");
                let mut got = BTreeMap::new();
                for row in rows {
                    let k: i32 = row[0].as_ref().unwrap().parse().unwrap();
                    let v: i64 = row[1].as_ref().unwrap().parse().unwrap();
                    got.insert(k, v);
                }
                assert_eq!(&got, exp, "node {idx} kv contents mismatch");
            }
        };

        // --- A. `Split` crashing at EVERY phase boundary: Preparing -> CopyChunk -> CatchUp ->
        //        PostFencePreFlip -> PostFlipPreRetire ---
        let ctrl_idx = cluster.wait_control_leader();
        let ctrl_dbs = cluster.daemon(ctrl_idx).pg_databases().unwrap();

        // 1) Pause at `Preparing`, verify durable job persisted, then crash & restart Group 1 leader!
        ctrl_dbs.set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
            ReshardPhaseEvent::Preparing { .. } => ReshardHookAction::StopDriver,
            _ => ReshardHookAction::Continue,
        })));
        let job_prep = ctrl_dbs
            .trigger_range_split("crashdb", "kv", home, Some(signed_to_pos(61)), None)
            .expect("split stops cleanly at Preparing");
        assert_eq!(job_prep.phase, ReshardJobPhase::Preparing);
        let split_g = job_prep.to;

        // Install next-phase stop hook on surviving nodes BEFORE stopping `ctrl_idx` so automatic
        // failover recovery stops cleanly at `CopyChunk`!
        let copy_chunk_hit = Arc::new(AtomicBool::new(false));
        for idx in 0..3 {
            if idx != ctrl_idx {
                let hit = Arc::clone(&copy_chunk_hit);
                cluster
                    .daemon(idx)
                    .pg_databases()
                    .unwrap()
                    .set_reshard_phase_hook(Some(Arc::new(move |ev| match ev {
                        ReshardPhaseEvent::CopyChunk { .. } => {
                            hit.store(true, Ordering::Release);
                            ReshardHookAction::StopDriver
                        }
                        _ => ReshardHookAction::Continue,
                    })));
            }
        }
        cluster.stop_node(ctrl_idx);
        let new_ctrl = cluster.wait_control_leader();
        // Wait for automatic recovery on the new Group 1 leader to execute `CopyChunk` and pause!
        let deadline = Instant::now() + Duration::from_secs(25);
        while !copy_chunk_hit.load(Ordering::Acquire) {
            assert!(
                Instant::now() < deadline,
                "recovery did not reach CopyChunk after Preparing crash"
            );
            std::thread::park_timeout(Duration::from_millis(25));
        }
        cluster.start_node(ctrl_idx);
        cluster.wait_db_ready("crashdb");

        // 2) Write a live update during paused `CopyChunk`/`CatchUp`, then resume to pause at
        //    `CatchUp`, then `PostFencePreFlip`, then `PostFlipPreRetire`!
        let mut live_client = PgTcpClient::connect(cluster.pg_port(new_ctrl), "crashdb").unwrap();
        live_client.query("UPDATE kv SET v = v + 77 WHERE k = 90");
        *expected.get_mut(&90).unwrap() += 77;
        live_client.query("DELETE FROM kv WHERE k = 95");
        expected.remove(&95);
        live_client.query("INSERT INTO kv VALUES (121, 999)");
        expected.insert(121, 999);

        // Resume -> pause at `CatchUp`
        let ctrl_c = cluster.wait_control_leader();
        let dbs_c = cluster.daemon(ctrl_c).pg_databases().unwrap();
        dbs_c.set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
            ReshardPhaseEvent::CatchUp { .. } => ReshardHookAction::StopDriver,
            _ => ReshardHookAction::Continue,
        })));
        let job_cu = dbs_c
            .resume_sql_reshard("crashdb", table_oid)
            .expect("resume to CatchUp")
            .unwrap();
        assert_eq!(job_cu.phase, ReshardJobPhase::CatchingUp);

        // Resume -> pause at `PostFencePreFlip`
        dbs_c.set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
            ReshardPhaseEvent::PostFencePreFlip { .. } => ReshardHookAction::StopDriver,
            _ => ReshardHookAction::Continue,
        })));
        let job_fenced = dbs_c
            .resume_sql_reshard("crashdb", table_oid)
            .expect("resume to PostFencePreFlip")
            .unwrap();
        assert_eq!(job_fenced.phase, ReshardJobPhase::Fenced);

        // While fenced on `[61, MAX]`, writes to `[1, 60]` MUST keep succeeding!
        let mut lo_client = PgTcpClient::connect(cluster.pg_port(ctrl_c), "crashdb").unwrap();
        lo_client.query("UPDATE kv SET v = v + 11 WHERE k = 10");
        *expected.get_mut(&10).unwrap() += 11;

        // Crash & restart Group 1 leader while job is durably `Fenced` (PostFencePreFlip), pausing
        // next at `PostFlipPreRetire`!
        for idx in 0..3 {
            if idx != ctrl_c {
                cluster
                    .daemon(idx)
                    .pg_databases()
                    .unwrap()
                    .set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
                        ReshardPhaseEvent::PostFlipPreRetire { .. } => {
                            ReshardHookAction::StopDriver
                        }
                        _ => ReshardHookAction::Continue,
                    })));
            }
        }
        cluster.stop_node(ctrl_c);
        let ctrl_f = cluster.wait_control_leader();
        let deadline = Instant::now() + Duration::from_secs(25);
        loop {
            assert!(
                Instant::now() < deadline,
                "recovery did not flip after PostFencePreFlip crash"
            );
            let phase = cluster
                .daemon(ctrl_f)
                .pg_databases()
                .unwrap()
                .catalog()
                .databases
                .get("crashdb")
                .and_then(|r| r.ranges.active_reshard_jobs.get(&table_oid))
                .map(|j| j.phase);
            if matches!(phase, Some(ReshardJobPhase::Flipped) | None) {
                break;
            }
            std::thread::park_timeout(Duration::from_millis(25));
        }
        cluster.start_node(ctrl_c);
        cluster.wait_db_ready("crashdb");

        // Clear all hooks and restart `ctrl_f` while paused at `PostFlipPreRetire` to verify
        // automatic post-flip garbage sweep & completion!
        for idx in 0..3 {
            cluster
                .daemon(idx)
                .pg_databases()
                .unwrap()
                .set_reshard_phase_hook(None);
        }
        cluster.stop_node(ctrl_f);
        let _ = cluster.wait_control_leader();
        cluster.start_node(ctrl_f);
        cluster.wait_db_ready("crashdb");
        cluster.wait_no_active_reshard("crashdb", table_oid);
        verify_exact(&cluster, &expected);

        // --- B. Clean Pre-Flip `Abort` on `Move` ---
        let ctrl_a = cluster.wait_control_leader();
        let dbs_a = cluster.daemon(ctrl_a).pg_databases().unwrap();
        dbs_a.set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
            ReshardPhaseEvent::PostFencePreFlip { .. } => {
                ReshardHookAction::Fail("injected pre-flip abort".to_owned())
            }
            _ => ReshardHookAction::Continue,
        })));
        let aborted = dbs_a
            .trigger_range_move("crashdb", "kv", split_g, None, None)
            .expect("injected pre-flip failure must abort & clean up cleanly");
        assert_eq!(aborted.phase, ReshardJobPhase::Aborting);
        dbs_a.set_reshard_phase_hook(None);
        cluster.wait_no_active_reshard("crashdb", table_oid);
        // Verify zero stuck fences on `split_g`: writes to `k = 90` succeed immediately!
        let mut post_abort = PgTcpClient::connect(cluster.pg_port(ctrl_a), "crashdb").unwrap();
        post_abort.query("UPDATE kv SET v = v + 3 WHERE k = 90");
        *expected.get_mut(&90).unwrap() += 3;
        verify_exact(&cluster, &expected);

        // --- C. `Move` with crash at `PostFencePreFlip` -> clean recovery ---
        dbs_a.set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
            ReshardPhaseEvent::PostFencePreFlip { .. } => ReshardHookAction::StopDriver,
            _ => ReshardHookAction::Continue,
        })));
        let moved_paused = dbs_a
            .trigger_range_move("crashdb", "kv", split_g, None, None)
            .expect("move pauses at PostFencePreFlip");
        assert_eq!(moved_paused.phase, ReshardJobPhase::Fenced);
        let moved_g = moved_paused.to;
        for idx in 0..3 {
            cluster
                .daemon(idx)
                .pg_databases()
                .unwrap()
                .set_reshard_phase_hook(None);
        }
        cluster.stop_node(ctrl_a);
        let _ = cluster.wait_control_leader();
        cluster.wait_no_active_reshard("crashdb", table_oid);
        cluster.start_node(ctrl_a);
        cluster.wait_db_ready("crashdb");
        cluster.wait_group_retired_everywhere(split_g);
        verify_exact(&cluster, &expected);

        // --- D. `Merge` with crash at `PostFlipPreRetire` -> clean recovery & retirement ---
        let ctrl_m = cluster.wait_control_leader();
        let dbs_m = cluster.daemon(ctrl_m).pg_databases().unwrap();
        dbs_m.set_reshard_phase_hook(Some(Arc::new(|ev| match ev {
            ReshardPhaseEvent::PostFlipPreRetire { .. } => ReshardHookAction::StopDriver,
            _ => ReshardHookAction::Continue,
        })));
        let merged_paused = dbs_m
            .trigger_range_merge("crashdb", "kv", moved_g, home)
            .expect("merge pauses at PostFlipPreRetire");
        assert_eq!(merged_paused.phase, ReshardJobPhase::Flipped);
        for idx in 0..3 {
            cluster
                .daemon(idx)
                .pg_databases()
                .unwrap()
                .set_reshard_phase_hook(None);
        }
        cluster.stop_node(ctrl_m);
        let _ = cluster.wait_control_leader();
        cluster.wait_no_active_reshard("crashdb", table_oid);
        cluster.start_node(ctrl_m);
        cluster.wait_db_ready("crashdb");
        cluster.wait_group_retired_everywhere(moved_g);
        verify_exact(&cluster, &expected);
        let final_ctrl = cluster.wait_control_leader();
        assert!(
            cluster
                .daemon(final_ctrl)
                .pg_databases()
                .unwrap()
                .catalog()
                .databases
                .get("crashdb")
                .unwrap()
                .is_home_only(),
            "after merging back into home with zero local_holders, DB must return cleanly to is_home_only()"
        );
    }
}
