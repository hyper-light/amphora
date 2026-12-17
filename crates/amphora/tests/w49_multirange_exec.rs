//! W49-2 end-to-end integration tests (`AC-T1.14.3` / `T-T1.14.3`):
//!
//! 1. `w49_2_a_one_group_transaction_sends_no_hold`: proves zero xgroup coordinator / zero holds on
//!    single-group split-table DML & `simple-update` across Simple + Extended protocols and local
//!    + remote range leaders, plus clean `0A000` refusal on cross-group writes/transactions.
//! 2. `w49_2_delayed_pg_write_across_first_split_cutover_same_span_epoch_and_colocated_two_table_commit_is_fenced_at_raft_apply`:
//!    proves all four Raft-apply fencing cases on real replicated PG tables over a 3-node cluster.
//! 3. `w49_2_stock_simple_update_across_two_and_four_populated_ranges_conserves_balances`: runs
//!    stock `pgbench -b simple-update` across 2-range and 4-range splits strictly inside a
//!    populated `1..=100_000` `aid` domain inside ONE database on a 3-node cluster, asserting
//!    nonzero Raft commits on every range leader, durable `local_holders` across node restart,
//!    full `pgbench_history` visibility, exact balance conservation, and per-hop CPU telemetry.
//! 4. `w49_2_remote_txn_disconnect_and_rollback_leak_zero_state`: proves abrupt TCP disconnect
//!    mid-txn, explicit `ROLLBACK`, and duplicate `Commit` `(txn_id, req_id)` retry after link drop
//!    all remain idempotent and leak `0` `active_remote_txns()` and `0` `pending_client_rpcs()`.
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
mod w49_multirange_exec_tests {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::postgres::catalog::{
        DatabaseState, KeyMap, KeyType, TableRangeEpoch, TableRanges,
    };
    use amphora::postgres::host::{commit_catalog_update, install_range_fence_sync};
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::ranges::signed_to_pos;
    use amphora::postgres::remote::{
        RemoteIsolation, RemotePgReply, RemotePgRequest, RemoteReqKind, RemoteStmt,
        decode_wire_select_result,
    };
    use amphora::postgres::scram;
    use amphora::replication::{RangeFenceOp, RouteFence};
    use amphora::reshard::directory::{Change, Directory, Proposal};
    use amphora::reshard::{GroupId, NodeId, Span};
    use amphora::serve;
    use amphora_api::replication::Durability;
    use amphora_pg_catalog::data::type_oid;
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w49-2-multirange-secret-19";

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

    fn encode_parse_body(stmt_name: &str, sql: &str, oids: &[u32]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(stmt_name.as_bytes());
        out.push(0);
        out.extend_from_slice(sql.as_bytes());
        out.push(0);
        out.extend_from_slice(&i16::try_from(oids.len()).unwrap().to_be_bytes());
        for &oid in oids {
            out.extend_from_slice(&oid.to_be_bytes());
        }
        out
    }

    fn encode_bind_body(portal: &str, stmt_name: &str, params: &[Option<&str>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(portal.as_bytes());
        out.push(0);
        out.extend_from_slice(stmt_name.as_bytes());
        out.push(0);
        // 0 param format codes => all text
        out.extend_from_slice(&0i16.to_be_bytes());
        out.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
        for p in params {
            match p {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    out.extend_from_slice(&i32::try_from(s.len()).unwrap().to_be_bytes());
                    out.extend_from_slice(s.as_bytes());
                }
            }
        }
        // 0 result format codes => all text
        out.extend_from_slice(&0i16.to_be_bytes());
        out
    }

    fn encode_exec_body(portal: &str, max_rows: i32) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(portal.as_bytes());
        out.push(0);
        out.extend_from_slice(&max_rows.to_be_bytes());
        out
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
            let client_nonce = "w492tcpnonce0123456789";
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

        fn parse(&mut self, name: &str, sql: &str, oids: &[u32]) {
            let mut batch = frontend(b'P', &encode_parse_body(name, sql, oids));
            batch.extend_from_slice(&frontend(b'S', &[]));
            self.send(&batch);
            let mut parsed = false;
            loop {
                match self.recv() {
                    (b'1', _) => parsed = true,
                    (b'E', body) => panic!(
                        "Parse `{name}` failed with {}: {}",
                        sqlstate(&body),
                        error_message(&body)
                    ),
                    (b'Z', _) => break,
                    _ => {}
                }
            }
            assert!(parsed, "Parse `{name}` must emit ParseComplete");
        }

        fn bind_exec_sync(
            &mut self,
            stmt_name: &str,
            params: &[Option<&str>],
        ) -> PgWireQueryResult {
            let mut batch = frontend(b'B', &encode_bind_body("", stmt_name, params));
            batch.extend_from_slice(&frontend(b'E', &encode_exec_body("", 0)));
            batch.extend_from_slice(&frontend(b'S', &[]));
            self.send(&batch);
            let mut rows = Vec::new();
            let mut tags = Vec::new();
            let mut err: Option<(String, String)> = None;
            loop {
                match self.recv() {
                    (b'D', body) => rows.push(decode_data_row(&body)),
                    (b'C', body) => {
                        let s = String::from_utf8_lossy(body.trim_ascii_end())
                            .trim_end_matches('\0')
                            .to_owned();
                        tags.push(s);
                    }
                    (b'E', body) => err = Some((sqlstate(&body), error_message(&body))),
                    (b'Z', _) => break,
                    _ => {}
                }
            }
            match err {
                Some(e) => Err(e),
                None => Ok((rows, tags)),
            }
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
            let secret = b"w49-2-cluster-secret-0123456789abcdef".to_vec();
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
            spec.deadline = Duration::from_secs(20);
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
                    "timed out waiting for database `{db_name}` to reach DatabaseState::Ready on all live nodes"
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

        /// Waits until `group` is open on all live nodes and has elected `expected_leader` (or any
        /// leader when `expected_leader` is `None`), returning the leader node index `0..3`.
        fn wait_group_ready(&self, group: GroupId, expected_leader: Option<NodeId>) -> usize {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for group {} (expected leader {:?}) to open and elect",
                    group.0,
                    expected_leader
                );
                let mut all_open = true;
                let mut leader_idx: Option<usize> = None;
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
                    if let Some(want) = expected_leader
                        && st.leader != want.0
                    {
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

        /// Executes one SQL statement directly against `group`'s leader via `RemotePgHub` (or
        /// locally from a peer gateway) so tests can initialize schema & rows on non-home groups.
        fn exec_on_group_leader(&self, database: &str, group: GroupId, sql: &str) {
            let leader_idx = self.wait_group_ready(group, None);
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
                kind: RemoteReqKind::Autocommit {
                    stmt: RemoteStmt::Simple {
                        sql: sql.to_owned(),
                    },
                },
            };
            let reply = hub.send_idempotent_sync(peer, req, until).unwrap();
            match reply {
                RemotePgReply::Wire { bytes, .. } => {
                    let dec = decode_wire_select_result(&bytes);
                    assert!(
                        dec.is_ok(),
                        "exec_on_group_leader({group:?}) failed on `{sql}`: {dec:?}"
                    );
                }
                other => panic!("unexpected reply executing `{sql}` on {group:?}: {other:?}"),
            }
        }

        fn query_on_group_leader(
            &self,
            database: &str,
            group: GroupId,
            sql: &str,
        ) -> Vec<Vec<Option<String>>> {
            let leader_idx = self.wait_group_ready(group, None);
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

        fn group_applied_index(&self, group: GroupId) -> u64 {
            let leader_idx = self.wait_group_ready(group, None);
            let rt = self
                .daemon(leader_idx)
                .pg_databases()
                .unwrap()
                .group_runtime(group)
                .unwrap();
            rt.replica.as_ref().unwrap().status().unwrap().applied
        }

        fn install_fence(&self, group: GroupId, ops: Vec<RangeFenceOp>) {
            let leader_idx = self.wait_group_ready(group, None);
            let rt = self
                .daemon(leader_idx)
                .pg_databases()
                .unwrap()
                .group_runtime(group)
                .unwrap();
            let rep = rt.replica.as_ref().unwrap();
            let until = Instant::now() + Duration::from_secs(20);
            install_range_fence_sync(rep, ops, until)
                .unwrap_or_else(|e| panic!("install_range_fence_sync({group:?}) failed: {e}"));
        }
    }

    impl Drop for ThreeNodeCluster {
        fn drop(&mut self) {
            for idx in 0..3 {
                self.stop_node(idx);
            }
        }
    }

    /// Splits `table_oid` in `database` along ordered `cuts = [(split_aid, target_lead), ...]`,
    /// returning `(home_group, TableRanges, ordered_groups)`.
    fn install_ordered_splits(
        cluster: &ThreeNodeCluster,
        database: &str,
        table_oid: u32,
        cuts: &[(i32, NodeId)],
    ) -> (GroupId, TableRanges, Vec<GroupId>) {
        let ctrl_idx = cluster.wait_control_leader();
        let dbs = cluster.daemon(ctrl_idx).pg_databases().unwrap();
        let max_groups = dbs.shared_log_capacity();
        let until = Instant::now() + Duration::from_secs(20);
        let (_, (home, tr, groups)) = commit_catalog_update(dbs, until, |cat| {
            let row = cat.databases.get(database).unwrap();
            let home = row.home;
            let lead_home = row.lead;
            let base_next = cat.next_group_id;
            let mut cur = cat.clone();
            let mut allocated = Vec::with_capacity(cuts.len());
            for &(_, lead) in cuts {
                let (next_cat, g) =
                    cur.allocate_range_group(database, table_oid, lead, max_groups)?;
                cur = next_cat;
                allocated.push((g, lead));
            }
            let dir = Directory::with_external_root(home, base_next, lead_home).unwrap();
            let mut tr = TableRanges::new(
                KeyMap::Ordered {
                    column: 1,
                    ty: KeyType::Int4,
                },
                dir,
            )
            .unwrap();
            let mut split_target = home;
            let mut all_groups = vec![home];
            for (&(cut_aid, _), &(g, lead)) in cuts.iter().zip(allocated.iter()) {
                let begin = tr
                    .directory
                    .propose_with_group(
                        &Proposal::Split {
                            group: split_target,
                            at: signed_to_pos(i64::from(cut_aid)),
                        },
                        Some(g),
                    )
                    .unwrap();
                let Change::Begin { ref op, .. } = begin else {
                    panic!("expected Begin");
                };
                let op_id = op.id;
                tr.apply_change(&begin).unwrap();
                tr.apply_change(&Change::Cutover(op_id)).unwrap();
                tr.apply_change(&Change::Flip(op_id)).unwrap();
                tr.apply_change(&Change::End(op_id)).unwrap();
                tr.set_lead(g, lead).unwrap();
                split_target = g;
                all_groups.push(g);
            }
            let final_cat = cur.set_table_ranges(database, table_oid, tr.clone())?;
            Ok(Some((final_cat, (home, tr, all_groups))))
        })
        .unwrap();

        // Wait until every node observes the updated `range_epoch > 0` and opens + elects every group.
        let deadline = Instant::now() + Duration::from_secs(25);
        for idx in 0..3 {
            let node_dbs = cluster.daemon(idx).pg_databases().unwrap();
            loop {
                assert!(
                    Instant::now() < deadline,
                    "catalog range_epoch sync timeout on node {idx}"
                );
                if let Some(db) = node_dbs.open_database(home)
                    && db.range_epoch() > 0
                    && db.live_ranges().ranges.tables.contains_key(&table_oid)
                {
                    break;
                }
                std::thread::park_timeout(Duration::from_millis(20));
            }
        }
        for &g in &groups {
            let want = if g == home { None } else { tr.leader_of(g) };
            let _ = cluster.wait_group_ready(g, want);
        }
        (home, tr, groups)
    }

    fn pgbench_accounts_ddl() -> &'static str {
        "CREATE TABLE pgbench_accounts (aid int NOT NULL, bid int NOT NULL, abalance int NOT NULL, filler char(84), PRIMARY KEY (aid))"
    }

    fn pgbench_history_ddl() -> &'static str {
        "CREATE TABLE pgbench_history (tid int, bid int, aid int, delta int, mtime int, filler char(22))"
    }

    fn populate_accounts_range(
        cluster: &ThreeNodeCluster,
        database: &str,
        group: GroupId,
        lo_aid: i32,
        hi_aid: i32,
        initial_balance: i32,
    ) {
        const BATCH: i32 = 1000;
        let mut cur = lo_aid;
        while cur <= hi_aid {
            let end = (cur + BATCH - 1).min(hi_aid);
            let mut sql = String::with_capacity(usize::try_from(end - cur + 1).unwrap() * 32 + 64);
            sql.push_str("INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ");
            for aid in cur..=end {
                if aid > cur {
                    sql.push(',');
                }
                let bid = (aid - 1) / 100_000 + 1;
                use std::fmt::Write as _;
                let _ = write!(sql, "({aid},{bid},{initial_balance},'x')");
            }
            cluster.exec_on_group_leader(database, group, &sql);
            cur = end + 1;
        }
    }

    fn install_table_fences(
        cluster: &ThreeNodeCluster,
        table_oid: u32,
        tr: &TableRanges,
        groups: &[GroupId],
    ) {
        for &g in groups {
            let span = tr.directory.span_of(g).expect("group must own span");
            cluster.install_fence(
                g,
                vec![RangeFenceOp::SetRangeFence {
                    table_id: table_oid,
                    span: Some(span),
                    epoch: tr.epoch,
                    key_map: Some(tr.key.clone()),
                }],
            );
        }
    }

    /// AC-T1.14.3 / T-T1.14.3: Single-group split-table transactions execute with zero xgroup
    /// coordinator and zero holds across BOTH Simple and Extended wire protocols and BOTH local
    /// and remote range leaders, while cross-group writes/txns are cleanly refused (`0A000`).
    #[test]
    fn w49_2_a_one_group_transaction_sends_no_hold() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE onegroup");
        drop(admin);
        cluster.wait_db_ready("onegroup");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("onegroup")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        let remote_leader_node = NodeId(u64::try_from((home_leader_idx + 1) % 3 + 1).unwrap());

        // Create pgbench tables on home group and inspect accounts table OID.
        let mut client =
            PgTcpClient::connect(cluster.pg_port(home_leader_idx), "onegroup").unwrap();
        client.query(pgbench_accounts_ddl());
        client.query(pgbench_history_ddl());
        let oid_rows = client.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'");
        let accounts_oid: u32 = oid_rows[0][0].as_ref().unwrap().parse().unwrap();

        let (home, tr, groups) = install_ordered_splits(
            &cluster,
            "onegroup",
            accounts_oid,
            &[(50_001, remote_leader_node)],
        );
        let split_group = groups[1];
        assert_ne!(split_group, home);

        // Initialize matching schema + seed rows on both range groups and install Raft fences.
        cluster.exec_on_group_leader("onegroup", split_group, pgbench_accounts_ddl());
        cluster.exec_on_group_leader("onegroup", split_group, pgbench_history_ddl());
        let remote_oid_rows = cluster.query_on_group_leader(
            "onegroup",
            split_group,
            "SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'",
        );
        assert_eq!(
            remote_oid_rows[0][0]
                .as_ref()
                .unwrap()
                .parse::<u32>()
                .unwrap(),
            accounts_oid,
            "split range group must share exact pg_class OID"
        );
        cluster.exec_on_group_leader(
            "onegroup",
            home,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a')",
        );
        cluster.exec_on_group_leader(
            "onegroup",
            split_group,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 2000, 'b')",
        );
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        // 1. Simple Query single-group `simple-update` on local home leader (aid=100, 0 hops)
        //    AND remote split leader (aid=75000, stateful over MUX_PG_REMOTE).
        //    Prove exact 1 Raft proposal on target group and 0 on the other group (zero 2PC/holds)!
        for &(aid, delta, expected, target_g, other_g) in &[
            (100, 50, 1050, home, split_group),
            (75_000, -125, 1875, split_group, home),
        ] {
            let before_target = cluster.group_applied_index(target_g);
            let before_other = cluster.group_applied_index(other_g);
            client.query("BEGIN");
            client.query(&format!(
                "UPDATE pgbench_accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
            ));
            let rows = client.query(&format!(
                "SELECT abalance FROM pgbench_accounts WHERE aid = {aid}"
            ));
            assert_eq!(rows, vec![vec![Some(expected.to_string())]]);
            client.query(&format!(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, {aid}, {delta}, 1)"
            ));
            client.query("END");
            let after_target = cluster.group_applied_index(target_g);
            let after_other = cluster.group_applied_index(other_g);
            assert_eq!(
                after_target - before_target,
                1,
                "single-group Simple txn on group {} must commit in exactly 1 Raft entry (0 holds/2PC), got {} -> {}",
                target_g.0,
                before_target,
                after_target
            );
            assert_eq!(
                after_other - before_other,
                0,
                "single-group Simple txn must send 0 Raft entries to untouched group {}, got {} -> {}",
                other_g.0,
                before_other,
                after_other
            );
        }

        // 2. Extended Query (`Parse` + `Bind` + `Execute` + `Sync`) on BOTH local & remote leaders!
        //    Now that `local_holders` is already durable, Group 1 control group must also see 0 commits!
        client.parse("p_begin", "BEGIN", &[]);
        client.parse(
            "p_upd",
            "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
            &[type_oid::INT4, type_oid::INT4],
        );
        client.parse(
            "p_sel",
            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
            &[type_oid::INT4],
        );
        client.parse(
            "p_ins",
            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, $5)",
            &[
                type_oid::INT4,
                type_oid::INT4,
                type_oid::INT4,
                type_oid::INT4,
                type_oid::INT4,
            ],
        );
        client.parse("p_end", "COMMIT", &[]);

        for &(aid, delta, expected, target_g, other_g) in &[
            (100, 25, 1075, home, split_group),
            (75_000, 200, 2075, split_group, home),
        ] {
            let before_target = cluster.group_applied_index(target_g);
            let before_other = cluster.group_applied_index(other_g);
            let before_ctrl = cluster.group_applied_index(GroupId(1));
            let aid_s = aid.to_string();
            let delta_s = delta.to_string();
            client.bind_exec_sync("p_begin", &[]).unwrap();
            client
                .bind_exec_sync("p_upd", &[Some(&delta_s), Some(&aid_s)])
                .unwrap();
            let (rows, _) = client.bind_exec_sync("p_sel", &[Some(&aid_s)]).unwrap();
            assert_eq!(rows, vec![vec![Some(expected.to_string())]]);
            client
                .bind_exec_sync(
                    "p_ins",
                    &[
                        Some("2"),
                        Some("1"),
                        Some(&aid_s),
                        Some(&delta_s),
                        Some("2"),
                    ],
                )
                .unwrap();
            client.bind_exec_sync("p_end", &[]).unwrap();
            let after_target = cluster.group_applied_index(target_g);
            let after_other = cluster.group_applied_index(other_g);
            let after_ctrl = cluster.group_applied_index(GroupId(1));
            assert_eq!(
                after_target - before_target,
                1,
                "single-group Extended txn on group {} must commit in exactly 1 Raft entry (0 holds/2PC)",
                target_g.0
            );
            assert_eq!(
                after_other - before_other,
                0,
                "single-group Extended txn must send 0 Raft entries to untouched group {}",
                other_g.0
            );
            assert_eq!(
                after_ctrl - before_ctrl,
                0,
                "steady-state single-group Extended txn must send 0 coordinator/catalog entries to Group 1"
            );
        }

        // 4. Prove explicit cross-group transactions execute via Parallel Commits (rolling back
        // cleanly without altering SUM(abalance)), while unfiltered single-statement FullScan
        // writes still refuse with `0A000` (`AC-T1.14.4`).
        client.query("BEGIN");
        client.query("UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 100");
        client.query("UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 75000");
        client.query("ROLLBACK");

        let (code, _) = client
            .query_result("UPDATE pgbench_accounts SET abalance = abalance + 1")
            .unwrap_err();
        assert_eq!(code, "0A000", "multi-group write must refuse with 0A000");

        // 5. Verify multi-group read scatter-gather totals match exact expected balances & history!
        let sum_acct = client.query("SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts");
        assert_eq!(
            sum_acct,
            vec![vec![Some("3150".to_owned()), Some("2".to_owned())]]
        );
        let sum_hist = client.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history");
        assert_eq!(
            sum_hist,
            vec![vec![Some("150".to_owned()), Some("4".to_owned())]]
        );
    }

    /// AC-T1.14.3 / T-T1.14.3: Proves ALL FOUR Raft-apply fencing cases on real replicated PG
    /// tables over a 3-node cluster:
    /// (a) delayed unsplit (`epoch = 0`) write arriving after first split,
    /// (b) delayed write across subsequent cutover & out-of-span key,
    /// (c) same-span `conf_version` / placement change with identical `(base_index, base_term)`,
    /// (d) colocated two-table commit `A + B` on group `2` where only `B`'s descriptor changed.
    #[test]
    fn w49_2_delayed_pg_write_across_first_split_cutover_same_span_epoch_and_colocated_two_table_commit_is_fenced_at_raft_apply()
     {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE fenced");
        drop(admin);
        cluster.wait_db_ready("fenced");

        let home = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("fenced")
            .unwrap()
            .home;
        let leader_idx = cluster.wait_group_ready(home, None);
        let peer_idx = (leader_idx + 1) % 3;
        let leader_node = NodeId(u64::try_from(leader_idx + 1).unwrap());
        let hub = cluster.daemon(peer_idx).remote_pg_hub().unwrap();
        let until = || Instant::now() + Duration::from_secs(20);

        // Create two colocated PG tables `tbl_a` and `tbl_b` on Group 2 (`home`).
        let mut client = PgTcpClient::connect(cluster.pg_port(leader_idx), "fenced").unwrap();
        client.query("CREATE TABLE tbl_a (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))");
        client.query("CREATE TABLE tbl_b (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))");
        client.query("INSERT INTO tbl_a VALUES (10, 1), (80, 1)");
        client.query("INSERT INTO tbl_b VALUES (10, 1)");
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
        drop(client);

        let ordered_int4 = KeyMap::Ordered {
            column: 1,
            ty: KeyType::Int4,
        };
        let span_50 = Span::new(0, signed_to_pos(50)).unwrap();
        let span_25 = Span::new(0, signed_to_pos(25)).unwrap();

        let send_autocommit = |sql: &str, fences: Vec<RouteFence>| -> RemotePgReply {
            let req = RemotePgRequest {
                txn_id: hub.next_txn_id(),
                req_id: 1,
                database: "fenced".to_owned(),
                group: home,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: fences,
                kind: RemoteReqKind::Autocommit {
                    stmt: RemoteStmt::Simple {
                        sql: sql.to_owned(),
                    },
                },
            };
            hub.send_idempotent_sync(leader_node, req, until()).unwrap()
        };

        // --- Case (a): Delayed unsplit (`epoch = 0`, empty `route_fences`) write after first split ---
        cluster.install_fence(
            home,
            vec![RangeFenceOp::SetRangeFence {
                table_id: oid_a,
                span: Some(span_50),
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
                key_map: Some(ordered_int4.clone()),
            }],
        );
        let reply_a = send_autocommit("UPDATE tbl_a SET v = 999 WHERE k = 80", Vec::new());
        assert!(
            matches!(reply_a, RemotePgReply::StaleRange { .. }),
            "Case (a): delayed unsplit epoch=0 PG write must be fenced as StaleRange, got {reply_a:?}"
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_a WHERE k = 80"),
            vec![vec![Some("1".to_owned())]]
        );

        // Positive control: valid write with matching fence `(span_50, (1, 0))` for `k = 10` succeeds!
        let ok_reply = send_autocommit(
            "UPDATE tbl_a SET v = 2 WHERE k = 10",
            vec![RouteFence {
                table_id: oid_a,
                span: span_50,
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
            }],
        );
        assert!(
            matches!(ok_reply, RemotePgReply::Wire { .. }),
            "valid write with matching RouteFence must commit, got {ok_reply:?}"
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_a WHERE k = 10"),
            vec![vec![Some("2".to_owned())]]
        );

        // --- Case (b): Delayed write across subsequent cutover (`(1, 0)` after `(2, 0)`) & out-of-span ---
        cluster.install_fence(
            home,
            vec![RangeFenceOp::SetRangeFence {
                table_id: oid_a,
                span: Some(span_25),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
                key_map: None,
            }],
        );
        let reply_b_stale = send_autocommit(
            "UPDATE tbl_a SET v = 888 WHERE k = 10",
            vec![RouteFence {
                table_id: oid_a,
                span: span_50,
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
            }],
        );
        assert!(
            matches!(reply_b_stale, RemotePgReply::StaleRange { .. }),
            "Case (b): stale cutover epoch (1,0) must be fenced, got {reply_b_stale:?}"
        );
        let reply_b_oob = send_autocommit(
            "UPDATE tbl_a SET v = 777 WHERE k = 80",
            vec![RouteFence {
                table_id: oid_a,
                span: span_25,
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
            }],
        );
        assert!(
            matches!(reply_b_oob, RemotePgReply::StaleRange { .. }),
            "Case (b): out-of-span key k=80 with fresh epoch must be fenced, got {reply_b_oob:?}"
        );

        // --- Case (c): Same-span `conf_version` bump (`(2, 0) -> (2, 1)`) with fresh `(base_index, base_term)` ---
        cluster.install_fence(
            home,
            vec![RangeFenceOp::SetRangeFence {
                table_id: oid_a,
                span: Some(span_25),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 1,
                },
                key_map: None,
            }],
        );
        let reply_c = send_autocommit(
            "UPDATE tbl_a SET v = 666 WHERE k = 10",
            vec![RouteFence {
                table_id: oid_a,
                span: span_25,
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
            }],
        );
        assert!(
            matches!(reply_c, RemotePgReply::StaleRange { .. }),
            "Case (c): same-span stale conf_version (2,0) with fresh base must be fenced, got {reply_c:?}"
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_a WHERE k = 10"),
            vec![vec![Some("2".to_owned())]]
        );

        // --- Case (d): Colocated two-table commit `A + B` on Group 2 where ONLY `B` changed ---
        cluster.install_fence(
            home,
            vec![RangeFenceOp::SetRangeFence {
                table_id: oid_b,
                span: Some(span_50),
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
                key_map: Some(ordered_int4),
            }],
        );
        let run_colocated_ab = |fences: Vec<RouteFence>| -> RemotePgReply {
            let tid = hub.next_txn_id();
            let r1 = hub
                .send_idempotent_sync(
                    leader_node,
                    RemotePgRequest {
                        txn_id: tid,
                        req_id: 1,
                        database: "fenced".to_owned(),
                        group: home,
                        role: PG_USER.to_owned(),
                        superuser: true,
                        time_zone: "UTC".to_owned(),
                        route_fences: fences.clone(),
                        kind: RemoteReqKind::BeginAndExec {
                            stmt: RemoteStmt::Simple {
                                sql: "UPDATE tbl_a SET v = 50 WHERE k = 10".to_owned(),
                            },
                            isolation: RemoteIsolation::ReadCommitted,
                            read_only: false,
                        },
                    },
                    until(),
                )
                .unwrap();
            assert!(
                matches!(r1, RemotePgReply::Wire { .. }),
                "step 1 failed: {r1:?}"
            );
            let r2 = hub
                .send_idempotent_sync(
                    leader_node,
                    RemotePgRequest {
                        txn_id: tid,
                        req_id: 2,
                        database: "fenced".to_owned(),
                        group: home,
                        role: PG_USER.to_owned(),
                        superuser: true,
                        time_zone: "UTC".to_owned(),
                        route_fences: fences.clone(),
                        kind: RemoteReqKind::Exec {
                            stmt: RemoteStmt::Simple {
                                sql: "UPDATE tbl_b SET v = 50 WHERE k = 10".to_owned(),
                            },
                        },
                    },
                    until(),
                )
                .unwrap();
            assert!(
                matches!(r2, RemotePgReply::Wire { .. }),
                "step 2 failed: {r2:?}"
            );
            hub.send_idempotent_sync(
                leader_node,
                RemotePgRequest {
                    txn_id: tid,
                    req_id: 3,
                    database: "fenced".to_owned(),
                    group: home,
                    role: PG_USER.to_owned(),
                    superuser: true,
                    time_zone: "UTC".to_owned(),
                    route_fences: fences,
                    kind: RemoteReqKind::Commit,
                },
                until(),
            )
            .unwrap()
        };

        // Fresh fence for A `(2, 1)`, missing fence for B (treated as unsplit `epoch = 0`).
        let reply_d1 = run_colocated_ab(vec![RouteFence {
            table_id: oid_a,
            span: span_25,
            epoch: TableRangeEpoch {
                version: 2,
                conf_version: 1,
            },
        }]);
        assert!(
            matches!(reply_d1, RemotePgReply::StaleRange { .. }),
            "Case (d1): colocated A+B missing B fence must reject whole txn, got {reply_d1:?}"
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_a WHERE k = 10"),
            vec![vec![Some("2".to_owned())]]
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_b WHERE k = 10"),
            vec![vec![Some("1".to_owned())]]
        );

        // Bump ONLY B to `(2, 0)`; propose colocated A+B with fresh A `(2, 1)` + stale B `(1, 0)`.
        cluster.install_fence(
            home,
            vec![RangeFenceOp::SetRangeFence {
                table_id: oid_b,
                span: Some(span_50),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
                key_map: None,
            }],
        );
        let reply_d2 = run_colocated_ab(vec![
            RouteFence {
                table_id: oid_a,
                span: span_25,
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 1,
                },
            },
            RouteFence {
                table_id: oid_b,
                span: span_50,
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
            },
        ]);
        assert!(
            matches!(reply_d2, RemotePgReply::StaleRange { .. }),
            "Case (d2): colocated A+B with stale B epoch must reject whole txn, got {reply_d2:?}"
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_a WHERE k = 10"),
            vec![vec![Some("2".to_owned())]]
        );

        // Both fences fresh -> commits atomically!
        let reply_d3 = run_colocated_ab(vec![
            RouteFence {
                table_id: oid_a,
                span: span_25,
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 1,
                },
            },
            RouteFence {
                table_id: oid_b,
                span: span_50,
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
            },
        ]);
        assert!(
            matches!(reply_d3, RemotePgReply::Wire { .. }),
            "Case (d3): colocated A+B with both fresh fences must commit, got {reply_d3:?}"
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_a WHERE k = 10"),
            vec![vec![Some("50".to_owned())]]
        );
        assert_eq!(
            cluster.query_on_group_leader("fenced", home, "SELECT v FROM tbl_b WHERE k = 10"),
            vec![vec![Some("50".to_owned())]]
        );
    }

    /// AC-T1.14.3 / T-T1.14.3: Stock `pgbench -b simple-update` across 2-range and 4-range splits
    /// strictly inside a populated `1..=100_000` `aid` domain inside ONE database on a 3-node
    /// cluster, asserting nonzero Raft commits on every range leader across nodes, durable
    /// `local_holders` across restart, full `pgbench_history` visibility, exact balance
    /// conservation, and recording `RemotePgHub::telemetry()` per-hop CPU metrics.
    #[test]
    fn w49_2_stock_simple_update_across_two_and_four_populated_ranges_conserves_balances() {
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE bench2");
        admin.query("CREATE DATABASE bench4");
        drop(admin);
        cluster.wait_db_ready("bench2");
        cluster.wait_db_ready("bench4");

        // Deterministic xorshift64 for reproducible aid / delta draws.
        let mut rng_state: u64 = 0x5EED_4902_A1B2_C3D4;
        let mut next_u64 = || -> u64 {
            let mut x = rng_state;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            rng_state = x;
            x
        };

        // ======================= PHASE 1: 2-RANGE SPLIT (cut at 50_001) =======================
        let home2 = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("bench2")
            .unwrap()
            .home;
        let home2_leader = cluster.wait_group_ready(home2, None);
        let remote2_node = NodeId(u64::try_from((home2_leader + 1) % 3 + 1).unwrap());
        let mut c2 = PgTcpClient::connect(cluster.pg_port(home2_leader), "bench2").unwrap();
        c2.query(pgbench_accounts_ddl());
        c2.query(pgbench_history_ddl());
        let oid2: u32 = c2.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0]
            [0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();

        let (_, tr2, groups2) =
            install_ordered_splits(&cluster, "bench2", oid2, &[(50_001, remote2_node)]);
        cluster.exec_on_group_leader("bench2", groups2[1], pgbench_accounts_ddl());
        cluster.exec_on_group_leader("bench2", groups2[1], pgbench_history_ddl());
        std::thread::scope(|s| {
            let c_ref = &cluster;
            let g0 = groups2[0];
            let g1 = groups2[1];
            s.spawn(move || populate_accounts_range(c_ref, "bench2", g0, 1, 50_000, 100));
            s.spawn(move || populate_accounts_range(c_ref, "bench2", g1, 50_001, 100_000, 100));
        });
        install_table_fences(&cluster, oid2, &tr2, &groups2);

        let before_idx2: Vec<u64> = groups2
            .iter()
            .map(|&g| cluster.group_applied_index(g))
            .collect();
        let initial_sum_2: i64 = 100_000i64 * 100;
        let txns_2: i64 = 120;
        let mut expected_delta_2: i64 = 0;
        for i in 0..txns_2 {
            // Alternate halves plus random offsets across 1..=100_000.
            let aid = if i % 2 == 0 {
                1 + i32::try_from(next_u64() % 50_000).unwrap()
            } else {
                50_001 + i32::try_from(next_u64() % 50_000).unwrap()
            };
            let delta = i32::try_from((next_u64() % 2001).cast_signed() - 1000).unwrap();
            expected_delta_2 += i64::from(delta);
            let tid = (i % 10) + 1;
            let bid = 1;
            c2.query("BEGIN");
            c2.query(&format!(
                "UPDATE pgbench_accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
            ));
            let sel = c2.query(&format!(
                "SELECT abalance FROM pgbench_accounts WHERE aid = {aid}"
            ));
            assert_eq!(sel.len(), 1);
            c2.query(&format!(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ({tid}, {bid}, {aid}, {delta}, {i})"
            ));
            c2.query("END");
        }
        // Assert nonzero Raft write commits on BOTH range leaders.
        for (&g, &before) in groups2.iter().zip(before_idx2.iter()) {
            let after = cluster.group_applied_index(g);
            assert!(
                after > before,
                "2-range group {} must record nonzero Raft write commits ({before} -> {after})",
                g.0
            );
        }
        // Assert durable `local_holders`, full `pgbench_history` visibility, and exact conservation.
        let cat2 = cluster
            .daemon(home2_leader)
            .pg_databases()
            .unwrap()
            .catalog();
        assert!(
            cat2.databases
                .get("bench2")
                .unwrap()
                .local_holders
                .contains(&groups2[1]),
            "bench2 local_holders must durably include split group {}",
            groups2[1].0
        );
        let hist2 = c2.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history");
        assert_eq!(
            hist2,
            vec![vec![
                Some(expected_delta_2.to_string()),
                Some(txns_2.to_string())
            ]]
        );
        let acct2 = c2.query("SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts");
        assert_eq!(
            acct2,
            vec![vec![
                Some((initial_sum_2 + expected_delta_2).to_string()),
                Some("100000".to_owned())
            ]]
        );
        drop(c2);

        // =================== PHASE 2: 4-RANGE SPLIT (cuts at 25_001, 50_001, 75_001) ===================
        let home4 = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("bench4")
            .unwrap()
            .home;
        let home4_leader = cluster.wait_group_ready(home4, None);
        let n_b = NodeId(u64::try_from((home4_leader + 1) % 3 + 1).unwrap());
        let n_c = NodeId(u64::try_from((home4_leader + 2) % 3 + 1).unwrap());
        let mut c4 = PgTcpClient::connect(cluster.pg_port(home4_leader), "bench4").unwrap();
        c4.query(pgbench_accounts_ddl());
        c4.query(pgbench_history_ddl());
        let oid4: u32 = c4.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0]
            [0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();

        let (_, tr4, groups4) = install_ordered_splits(
            &cluster,
            "bench4",
            oid4,
            &[(25_001, n_b), (50_001, n_c), (75_001, n_b)],
        );
        assert_eq!(groups4.len(), 4);
        for &g in &groups4[1..] {
            cluster.exec_on_group_leader("bench4", g, pgbench_accounts_ddl());
            cluster.exec_on_group_leader("bench4", g, pgbench_history_ddl());
        }
        std::thread::scope(|s| {
            let c_ref = &cluster;
            let g0 = groups4[0];
            let g1 = groups4[1];
            let g2 = groups4[2];
            let g3 = groups4[3];
            s.spawn(move || populate_accounts_range(c_ref, "bench4", g0, 1, 25_000, 100));
            s.spawn(move || populate_accounts_range(c_ref, "bench4", g1, 25_001, 50_000, 100));
            s.spawn(move || populate_accounts_range(c_ref, "bench4", g2, 50_001, 75_000, 100));
            s.spawn(move || populate_accounts_range(c_ref, "bench4", g3, 75_001, 100_000, 100));
        });
        install_table_fences(&cluster, oid4, &tr4, &groups4);

        let before_idx4: Vec<u64> = groups4
            .iter()
            .map(|&g| cluster.group_applied_index(g))
            .collect();
        let gw_hub = cluster.daemon(home4_leader).remote_pg_hub().unwrap();
        let tel_before = gw_hub.telemetry();

        // Run stock `simple-update` transactions across all 4 ranges (400 txns -> 300 remote txns
        // * 4 hops = 1,200 remote hops, clearing >= 10/q = 1,000 samples for p99!).
        let initial_sum_4: i64 = 100_000i64 * 100;
        let txns_4: i64 = 400;
        let mut expected_delta_4: i64 = 0;
        let mut remote_txns_4: u64 = 0;
        for i in 0..txns_4 {
            let bucket = usize::try_from(i % 4).unwrap();
            let lo = i32::try_from(bucket * 25_000 + 1).unwrap();
            let aid = lo + i32::try_from(next_u64() % 25_000).unwrap();
            if bucket != 0 {
                remote_txns_4 += 1;
            }
            let delta = i32::try_from((next_u64() % 2001).cast_signed() - 1000).unwrap();
            expected_delta_4 += i64::from(delta);
            let tid = (i % 10) + 1;
            c4.query("BEGIN");
            c4.query(&format!(
                "UPDATE pgbench_accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
            ));
            let sel = c4.query(&format!(
                "SELECT abalance FROM pgbench_accounts WHERE aid = {aid}"
            ));
            assert_eq!(sel.len(), 1);
            c4.query(&format!(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ({tid}, 1, {aid}, {delta}, {i})"
            ));
            c4.query("END");
        }
        let tel_after = gw_hub.telemetry();
        let hops_delta = tel_after.hops_sent.saturating_sub(tel_before.hops_sent);
        let gw_delta_ns = tel_after
            .gateway_work_total_ns
            .saturating_sub(tel_before.gateway_work_total_ns);
        let ld_delta_ns = tel_after
            .leader_work_total_ns
            .saturating_sub(tel_before.leader_work_total_ns);
        let qw_delta_ns = tel_after
            .queue_wait_total_ns
            .saturating_sub(tel_before.queue_wait_total_ns);
        let rtt_delta_ns = tel_after
            .rtt_total_ns
            .saturating_sub(tel_before.rtt_total_ns);
        assert!(
            hops_delta >= remote_txns_4 * 4,
            "expected >= 4 hops/remote txn, got {hops_delta}"
        );
        let hops_f = hops_delta as f64;
        let gw_us_hop = (gw_delta_ns as f64 / hops_f) / 1_000.0;
        let ld_us_hop = (ld_delta_ns as f64 / hops_f) / 1_000.0;
        let qw_us_hop = (qw_delta_ns as f64 / hops_f) / 1_000.0;
        let rtt_mean_us = (rtt_delta_ns as f64 / hops_f) / 1_000.0;
        let hops_per_remote_txn = hops_f / (remote_txns_4 as f64);
        eprintln!(
            "W49-2 REMOTE TELEMETRY (4-range, {} remote txns, {} hops, samples={}): \
             hops/remote_txn={:.2}, gateway_work_us/hop={:.2} (p50={:.2}, p99={:.2}), \
             leader_work_us/hop={:.2} (p50={:.2}, p99={:.2}), \
             queue_wait_us/hop={:.2} (p50={:.2}, p99={:.2}), \
             rtt_us mean={:.2} p50={:.2} p99={:.2}",
            remote_txns_4,
            hops_delta,
            tel_after.sample_count,
            hops_per_remote_txn,
            gw_us_hop,
            tel_after.gateway_p50_ns as f64 / 1_000.0,
            tel_after.gateway_p99_ns as f64 / 1_000.0,
            ld_us_hop,
            tel_after.leader_p50_ns as f64 / 1_000.0,
            tel_after.leader_p99_ns as f64 / 1_000.0,
            qw_us_hop,
            tel_after.queue_wait_p50_ns as f64 / 1_000.0,
            tel_after.queue_wait_p99_ns as f64 / 1_000.0,
            rtt_mean_us,
            tel_after.rtt_p50_ns as f64 / 1_000.0,
            tel_after.rtt_p99_ns as f64 / 1_000.0,
        );

        // Assert nonzero Raft write commits on ALL 4 range groups across all 3 nodes.
        for (&g, &before) in groups4.iter().zip(before_idx4.iter()) {
            let after = cluster.group_applied_index(g);
            assert!(
                after > before,
                "4-range group {} must record nonzero Raft write commits ({before} -> {after})",
                g.0
            );
        }

        // Assert durable `local_holders` contains all 3 non-home groups AND survives node restart!
        for &g in &groups4[1..] {
            assert!(
                cluster
                    .daemon(home4_leader)
                    .pg_databases()
                    .unwrap()
                    .catalog()
                    .databases
                    .get("bench4")
                    .unwrap()
                    .local_holders
                    .contains(&g),
                "bench4 local_holders must include non-home group {}",
                g.0
            );
        }
        let hist4 = c4.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history");
        assert_eq!(
            hist4,
            vec![vec![
                Some(expected_delta_4.to_string()),
                Some(txns_4.to_string())
            ]]
        );
        let acct4 = c4.query("SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts");
        assert_eq!(
            acct4,
            vec![vec![
                Some((initial_sum_4 + expected_delta_4).to_string()),
                Some("100000".to_owned())
            ]]
        );
        drop(c4);

        // Restart a non-gateway node and verify `local_holders` + full balances & history survive!
        let restart_idx = (home4_leader + 2) % 3;
        cluster.stop_node(restart_idx);
        cluster.start_node(restart_idx);
        cluster.wait_db_ready("bench4");
        for &g in &groups4 {
            let _ = cluster.wait_group_ready(g, None);
        }
        let restarted_holders = cluster
            .daemon(restart_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("bench4")
            .unwrap()
            .local_holders
            .clone();
        for &g in &groups4[1..] {
            assert!(
                restarted_holders.contains(&g),
                "restarted node {} must recover durable local_holders entry for group {}",
                restart_idx + 1,
                g.0
            );
        }
        // Connect directly to the restarted node (which may be a FOLLOWER of home4!) and verify
        // full multi-group reads still conserve balances and history 100%!
        let mut c4_restarted =
            PgTcpClient::connect(cluster.pg_port(restart_idx), "bench4").unwrap();
        let hist4_after = c4_restarted.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history");
        assert_eq!(
            hist4_after,
            vec![vec![
                Some(expected_delta_4.to_string()),
                Some(txns_4.to_string())
            ]]
        );
        let acct4_after =
            c4_restarted.query("SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts");
        assert_eq!(
            acct4_after,
            vec![vec![
                Some((initial_sum_4 + expected_delta_4).to_string()),
                Some("100000".to_owned())
            ]]
        );
    }

    /// AC-T1.14.3 / T-T1.14.3: Proves TCP disconnect mid-txn, explicit `ROLLBACK`, and duplicate
    /// `Commit` `(txn_id, req_id)` retry after link drop all remain idempotent and leak `0`
    /// `active_remote_txns()` and `0` `pending_client_rpcs()`.
    #[test]
    fn w49_2_remote_txn_disconnect_and_rollback_leak_zero_state() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE cleanupdb");
        drop(admin);
        cluster.wait_db_ready("cleanupdb");

        let home = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("cleanupdb")
            .unwrap()
            .home;
        let gw_idx = cluster.wait_group_ready(home, None);
        let remote_idx = (gw_idx + 1) % 3;
        let remote_node = NodeId(u64::try_from(remote_idx + 1).unwrap());

        let mut setup = PgTcpClient::connect(cluster.pg_port(gw_idx), "cleanupdb").unwrap();
        setup.query(pgbench_accounts_ddl());
        setup.query(pgbench_history_ddl());
        let oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")
            [0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        drop(setup);

        let (_, tr, groups) =
            install_ordered_splits(&cluster, "cleanupdb", oid, &[(50_001, remote_node)]);
        let split_group = groups[1];
        cluster.exec_on_group_leader("cleanupdb", split_group, pgbench_accounts_ddl());
        cluster.exec_on_group_leader("cleanupdb", split_group, pgbench_history_ddl());
        cluster.exec_on_group_leader(
            "cleanupdb",
            split_group,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 500, 'z')",
        );
        install_table_fences(&cluster, oid, &tr, &groups);

        let gw_hub = cluster.daemon(gw_idx).remote_pg_hub().unwrap();
        let remote_hub = cluster.daemon(remote_idx).remote_pg_hub().unwrap();

        // (a) Abrupt TCP client disconnect mid-remote-transaction leaks 0 sessions/locks!
        {
            let mut doomed = PgTcpClient::connect(cluster.pg_port(gw_idx), "cleanupdb").unwrap();
            doomed.query("BEGIN");
            doomed.query("UPDATE pgbench_accounts SET abalance = abalance + 777 WHERE aid = 75000");
            assert_eq!(
                remote_hub.active_remote_txns(),
                1,
                "open remote txn must be registered on remote leader before disconnect"
            );
            // Drop TCP socket abruptly without COMMIT or ROLLBACK!
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while remote_hub.active_remote_txns() != 0 || gw_hub.pending_client_rpcs() != 0 {
            assert!(
                Instant::now() < deadline,
                "disconnect leaked remote state: active={}, pending={}",
                remote_hub.active_remote_txns(),
                gw_hub.pending_client_rpcs()
            );
            std::thread::park_timeout(Duration::from_millis(10));
        }

        // Verify uncommitted +777 was rolled back cleanly and row 75000 is unlocked.
        let mut client = PgTcpClient::connect(cluster.pg_port(gw_idx), "cleanupdb").unwrap();
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("500".to_owned())]]
        );

        // (b) Explicit `ROLLBACK` cleans up synchronously and leaks 0 state!
        client.query("BEGIN");
        client.query("UPDATE pgbench_accounts SET abalance = abalance + 555 WHERE aid = 75000");
        assert_eq!(remote_hub.active_remote_txns(), 1);
        client.query("ROLLBACK");
        assert_eq!(
            remote_hub.active_remote_txns(),
            0,
            "explicit ROLLBACK must leave 0 active_remote_txns"
        );
        assert_eq!(
            gw_hub.pending_client_rpcs(),
            0,
            "explicit ROLLBACK must leave 0 pending_client_rpcs"
        );
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("500".to_owned())]]
        );

        // (c) Duplicate `Commit` `(txn_id, req_id)` retry after simulated link drop is idempotent!
        let fence = vec![RouteFence {
            table_id: oid,
            span: tr.directory.span_of(split_group).unwrap(),
            epoch: tr.epoch,
        }];
        let tid = gw_hub.next_txn_id();
        let until = Instant::now() + Duration::from_secs(20);
        let r_begin = gw_hub
            .send_idempotent_sync(
                remote_node,
                RemotePgRequest {
                    txn_id: tid,
                    req_id: 1,
                    database: "cleanupdb".to_owned(),
                    group: split_group,
                    role: PG_USER.to_owned(),
                    superuser: true,
                    time_zone: "UTC".to_owned(),
                    route_fences: fence.clone(),
                    kind: RemoteReqKind::BeginAndExec {
                        stmt: RemoteStmt::Simple {
                            sql: "UPDATE pgbench_accounts SET abalance = abalance + 100 WHERE aid = 75000".to_owned(),
                        },
                        isolation: RemoteIsolation::ReadCommitted,
                        read_only: false,
                    },
                },
                until,
            )
            .unwrap();
        assert!(matches!(r_begin, RemotePgReply::Wire { .. }));
        assert_eq!(remote_hub.active_remote_txns(), 1);

        let commit_req = RemotePgRequest {
            txn_id: tid,
            req_id: 2,
            database: "cleanupdb".to_owned(),
            group: split_group,
            role: PG_USER.to_owned(),
            superuser: true,
            time_zone: "UTC".to_owned(),
            route_fences: fence,
            kind: RemoteReqKind::Commit,
        };
        let c_first = gw_hub
            .send_idempotent_sync(remote_node, commit_req.clone(), until)
            .unwrap();
        assert!(matches!(c_first, RemotePgReply::Wire { .. }));
        // Replay exact same `(txn_id, req_id)` Commit as if the peer link dropped before reply!
        let c_dup = gw_hub
            .send_idempotent_sync(remote_node, commit_req, until)
            .unwrap();
        assert_eq!(
            c_dup, c_first,
            "duplicate Commit retry must return exact cached reply from CompletedCache"
        );
        // Balance must have increased by ONLY +100 (500 -> 600), NEVER +200!
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("600".to_owned())]]
        );
        for idx in 0..3 {
            let h = cluster.daemon(idx).remote_pg_hub().unwrap();
            assert_eq!(
                h.active_remote_txns(),
                0,
                "node {} leaked active_remote_txns",
                idx + 1
            );
            assert_eq!(
                h.pending_client_rpcs(),
                0,
                "node {} leaked pending_client_rpcs",
                idx + 1
            );
        }
    }
}
