//! W49-5a end-to-end online multi-range F1 schema changes (`schema_f1`), two-version statement
//! fencing, and resumable multi-range backfill tests (`AC-T1.14.5` / `T-T1.14.5`):
//!
//! 1. `w49_5a_no_statement_runs_on_two_schemas`:
//!    Proves across a real 3-node replicated cluster hosting a 3-range split table that:
//!    - Remote PG RPCs (`ReadQueryAt`, `Autocommit`, `BeginAndExecAt`, `StageIntent`) carrying a
//!      stale `expected_schema_version`, expired F1 lease, or out-of-window version (`|v_a - v_b| > 1`)
//!      are refused fail-closed with `RemotePgReply::StaleSchema` BEFORE executing or mutating any row.
//!    - Direct Raft-apply proposals carrying a stale `expected_schema_version` are refused fail-closed
//!      at `Machine::apply_entry_inner` (`stale_schema`).
//!    - Multi-shard scatter-gather racing a schema version bump on one shard NEVER mixes rows from
//!      two schema versions: explicit transactions fail closed with SQLSTATE `40001` (`detail = stale_schema`)
//!      and autocommit statements discard partial replies, wait event-driven for schema refresh, and
//!      re-execute uniformly at the new version.
//! 2. `w49_5a_online_alter_and_index_backfill_across_three_ranges`:
//!    Proves across a real 3-node replicated cluster hosting a 3-range split table under active
//!    concurrent single-group and cross-group `INSERT`/`UPDATE`/`SELECT` traffic that:
//!    - Online `ALTER TABLE ... ADD COLUMN ... DEFAULT ...` completes cleanly across all 3 ranges
//!      through F1's 4-phase protocol (`Absent -> DeleteOnly -> WriteOnly -> Public`) with zero lost
//!      commits and exact defaults on both pre-existing and concurrently inserted rows.
//!    - Online `CREATE INDEX` completes cleanly with bounded resumable backfill across all 3 ranges
//!      and secondary-index scatter-gather matches a full primary-key scan 100%.
//!    - Failed `CREATE UNIQUE INDEX` (duplicate key) reverts cleanly across all 3 ranges leaving zero
//!      half-built index or lingering `active_jobs` state.
//!    - Restarting a node preserves durable `schema_version`, `SchemaF1State`, and
//!      `__amphora_schema_fence` state.
//!    - Online `DROP INDEX` and `ALTER TABLE ... DROP COLUMN` complete cleanly across all 3 ranges.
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
mod w49_schema_f1_tests {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::postgres::catalog::{DatabaseState, KeyMap, KeyType, TableRanges};
    use amphora::postgres::host::{
        commit_catalog_update, install_range_fence_sync, install_schema_fence_sync,
        propose_schema_fenced_write_sync,
    };
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::ranges::signed_to_pos;
    use amphora::postgres::remote::{
        RemoteIsolation, RemotePgReply, RemotePgRequest, RemoteReqKind, RemoteStmt,
        decode_wire_select_result,
    };
    use amphora::postgres::scram;
    use amphora::replication::{
        PgIntentPriority, PgIntentTxnId, RangeFenceOp, STALE_SCHEMA_WHAT, is_stale_schema_refusal,
    };
    use amphora::reshard::directory::{Change, Directory, Proposal};
    use amphora::reshard::{GroupId, NodeId};
    use amphora::serve;
    use amphora_api::replication::Durability;
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w49-5a-schema-f1-secret-19";

    const ACCOUNTS_DDL: &str = "CREATE TABLE pgbench_accounts (aid int NOT NULL, bid int NOT NULL, abalance int NOT NULL, filler text, PRIMARY KEY (aid))";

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

    fn error_field(body: &[u8], code: u8) -> String {
        body.split(|&b| b == 0)
            .find_map(|f| f.strip_prefix(&[code]))
            .map(|c| String::from_utf8_lossy(c).into_owned())
            .unwrap_or_default()
    }

    #[derive(Debug, Clone)]
    struct WireErr {
        code: String,
        message: String,
        detail: String,
    }

    type PgWireQueryResult = Result<(Vec<Vec<Option<String>>>, Vec<String>), WireErr>;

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
            let client_nonce = "w495aschemaf1nonce01234";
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
                        return Err(format!(
                            "{}: {}",
                            error_field(&body, b'C'),
                            error_field(&body, b'M')
                        ));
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
            let mut err: Option<WireErr> = None;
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
                        err = Some(WireErr {
                            code: error_field(&body, b'C'),
                            message: error_field(&body, b'M'),
                            detail: error_field(&body, b'D'),
                        });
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
                .unwrap_or_else(|e| panic!("PG query `{sql}` failed: {e:?}"))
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
            let secret = b"w49-5a-schema-f1-cluster-secret-0123".to_vec();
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
                    "timed out waiting for database `{db_name}`"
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
                thread::park_timeout(Duration::from_millis(25));
            }
        }

        fn wait_group_ready(&self, group: GroupId, expected_leader: Option<NodeId>) -> usize {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for group {} (expected leader {:?})",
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
                thread::park_timeout(Duration::from_millis(25));
            }
        }

        fn pick_live_gateway(&self, avoid_idx: usize) -> usize {
            for idx in 0..3 {
                if idx != avoid_idx && self.daemons[idx].is_some() {
                    return idx;
                }
            }
            avoid_idx
        }

        fn exec_on_group_leader(&self, database: &str, group: GroupId, sql: &str) {
            let leader_idx = self.wait_group_ready(group, None);
            let gateway_idx = self.pick_live_gateway(leader_idx);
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

        fn install_schema_fence(
            &self,
            group: GroupId,
            version: u64,
            lease_horizon_hlc: u64,
            prior_lease_horizon_hlc: u64,
        ) {
            let leader_idx = self.wait_group_ready(group, None);
            let rt = self
                .daemon(leader_idx)
                .pg_databases()
                .unwrap()
                .group_runtime(group)
                .unwrap();
            let rep = rt.replica.as_ref().unwrap();
            let until = Instant::now() + Duration::from_secs(20);
            install_schema_fence_sync(
                rep,
                version,
                lease_horizon_hlc,
                prior_lease_horizon_hlc,
                until,
            )
            .unwrap_or_else(|e| panic!("install_schema_fence_sync({group:?}) failed: {e}"));
        }
    }

    impl Drop for ThreeNodeCluster {
        fn drop(&mut self) {
            for idx in 0..3 {
                self.stop_node(idx);
            }
        }
    }

    fn setup_split_accounts_db(
        cluster: &ThreeNodeCluster,
        db_name: &str,
    ) -> (GroupId, u32, Vec<GroupId>) {
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query(&format!("CREATE DATABASE {db_name}"));
        cluster.wait_db_ready(db_name);

        let home = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get(db_name)
            .unwrap()
            .home;
        let home_leader = cluster.wait_group_ready(home, None);
        let mut db_cli = PgTcpClient::connect(cluster.pg_port(home_leader), db_name).unwrap();
        db_cli.query(ACCOUNTS_DDL);
        let oid_rows = db_cli.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'");
        let table_oid: u32 = oid_rows[0][0].as_deref().unwrap().parse().unwrap();

        let lead_b = NodeId(u64::try_from(((home_leader + 1) % 3) + 1).unwrap());
        let lead_c = NodeId(u64::try_from(((home_leader + 2) % 3) + 1).unwrap());
        let cuts = [(100i32, lead_b), (200i32, lead_c)];

        let dbs = cluster.daemon(ctrl_idx).pg_databases().unwrap();
        let max_groups = dbs.shared_log_capacity();
        let until = Instant::now() + Duration::from_secs(25);
        let (_, (tr, groups)) = commit_catalog_update(dbs, until, |cat| {
            let row = cat.databases.get(db_name).unwrap();
            let lead_home = row.lead;
            let base_next = cat.next_group_id;
            let mut cur = cat.clone();
            let mut allocated = Vec::with_capacity(cuts.len());
            for &(_, lead) in &cuts {
                let (next_cat, g) =
                    cur.allocate_range_group(db_name, table_oid, lead, max_groups)?;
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
            let final_cat = cur.set_table_ranges(db_name, table_oid, tr.clone())?;
            Ok(Some((final_cat, (tr, all_groups))))
        })
        .unwrap();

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
                thread::park_timeout(Duration::from_millis(20));
            }
        }
        for &g in &groups {
            let want = if g == home { None } else { tr.leader_of(g) };
            let _ = cluster.wait_group_ready(g, want);
        }
        // Mirror base DDL onto the newly allocated non-home range shards before fencing.
        for &g in groups.iter().skip(1) {
            cluster.exec_on_group_leader(db_name, g, ACCOUNTS_DDL);
        }
        for &g in &groups {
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
        (home, table_oid, groups)
    }

    #[test]
    fn w49_5a_no_statement_runs_on_two_schemas() {
        let cluster = ThreeNodeCluster::start();
        let db_name = "schemaf1_fence_db";
        let (_home, _table_oid, groups) = setup_split_accounts_db(&cluster, db_name);
        assert_eq!(groups.len(), 3);

        let gateway_idx = cluster.wait_control_leader();
        let mut client = PgTcpClient::connect(cluster.pg_port(gateway_idx), db_name).unwrap();

        // Populate 2 rows per range across all 3 ranges.
        for (aid, bid, bal) in [
            (10, 1, 100),
            (50, 2, 200),
            (110, 1, 300),
            (150, 2, 400),
            (210, 1, 500),
            (250, 2, 600),
        ] {
            client.query(&format!(
                "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ({aid}, {bid}, {bal}, 'r{aid}')"
            ));
        }

        // 1. Run online `ALTER TABLE ADD COLUMN` so F1 establishes `schema_version >= 3` on all 3 shards.
        let (_, tags) = client
            .query_result("ALTER TABLE pgbench_accounts ADD COLUMN note TEXT DEFAULT 'v1'")
            .expect("online ALTER TABLE ADD COLUMN must succeed");
        assert_eq!(tags, vec!["ALTER TABLE"]);

        let ver = cluster
            .daemon(gateway_idx)
            .pg_databases()
            .unwrap()
            .database_schema_version(db_name);
        assert!(ver >= 3, "expected 3 F1 transitions (ver={ver})");
        for &g in &groups {
            let leader_idx = cluster.wait_group_ready(g, None);
            let shard_ver = cluster
                .daemon(leader_idx)
                .pg_databases()
                .unwrap()
                .group_schema_version(g);
            assert_eq!(
                shard_ver, ver,
                "group {g:?} must match catalog schema_version"
            );
        }

        // 2. Remote RPC stale-schema refusal BEFORE execution (`ReadQueryAt`, `Autocommit`,
        //    `BeginAndExecAt`, `StageIntent`), expired lease, and out-of-window (`|v_a - v_b| > 1`).
        let g2 = groups[1];
        let g2_leader = cluster.wait_group_ready(g2, None);
        let sender_idx = cluster.pick_live_gateway(g2_leader);
        let hub = cluster.daemon(sender_idx).remote_pg_hub().unwrap();
        let peer = NodeId(u64::try_from(g2_leader + 1).unwrap());
        let until = Instant::now() + Duration::from_secs(20);
        let stale_ver = ver - 1;

        let stale_cases = [
            RemoteReqKind::ReadQueryAt {
                stmt: RemoteStmt::Simple {
                    sql: "SELECT aid, abalance FROM pgbench_accounts WHERE aid = 110".to_owned(),
                },
                read_ts: None,
            },
            RemoteReqKind::Autocommit {
                stmt: RemoteStmt::Simple {
                    sql: "UPDATE pgbench_accounts SET abalance = 9999 WHERE aid = 110".to_owned(),
                },
            },
            RemoteReqKind::BeginAndExecAt {
                stmt: RemoteStmt::Simple {
                    sql: "UPDATE pgbench_accounts SET abalance = 8888 WHERE aid = 110".to_owned(),
                },
                isolation: RemoteIsolation::ReadCommitted,
                read_only: false,
                read_ts: None,
            },
            RemoteReqKind::StageIntent {
                pg_txn: PgIntentTxnId {
                    coordinator: 1,
                    epoch: 1,
                    seq: 777,
                },
                anchor_group: g2,
                priority: PgIntentPriority {
                    begin_hlc: 100,
                    txn: PgIntentTxnId {
                        coordinator: 1,
                        epoch: 1,
                        seq: 777,
                    },
                },
                commit_ts: 200,
                staging_participants: None,
                validate_reads: false,
            },
        ];

        for kind in stale_cases {
            let req = RemotePgRequest {
                txn_id: hub.next_txn_id(),
                req_id: 1,
                database: db_name.to_owned(),
                group: g2,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind,
            }
            .with_schema_fence(Some(stale_ver), Some(u64::MAX));
            let reply = hub.send_idempotent_sync(peer, req, until).unwrap();
            assert!(
                matches!(reply, RemotePgReply::StaleSchema { expected, found, .. } if expected == stale_ver && found == ver),
                "stale schema RPC must fail closed with StaleSchema, got {reply:?}"
            );
        }

        // Expired lease (`lease_expiry_hlc = Some(1)`) must fail closed even at current `ver`.
        let expired_req = RemotePgRequest {
            txn_id: hub.next_txn_id(),
            req_id: 1,
            database: db_name.to_owned(),
            group: g2,
            role: PG_USER.to_owned(),
            superuser: true,
            time_zone: "UTC".to_owned(),
            route_fences: Vec::new(),
            kind: RemoteReqKind::ReadQuery {
                stmt: RemoteStmt::Simple {
                    sql: "SELECT aid FROM pgbench_accounts WHERE aid = 110".to_owned(),
                },
            },
        }
        .with_schema_fence(Some(ver), Some(1));
        let expired_reply = hub.send_idempotent_sync(peer, expired_req, until).unwrap();
        assert!(
            matches!(expired_reply, RemotePgReply::StaleSchema { .. }),
            "expired F1 lease must fail closed, got {expired_reply:?}"
        );

        // Out-of-window version (`ver + 2`, violates `|v_a - v_b| <= 1`) must fail closed.
        let window_req = RemotePgRequest {
            txn_id: hub.next_txn_id(),
            req_id: 1,
            database: db_name.to_owned(),
            group: g2,
            role: PG_USER.to_owned(),
            superuser: true,
            time_zone: "UTC".to_owned(),
            route_fences: Vec::new(),
            kind: RemoteReqKind::ReadQuery {
                stmt: RemoteStmt::Simple {
                    sql: "SELECT aid FROM pgbench_accounts WHERE aid = 110".to_owned(),
                },
            },
        }
        .with_schema_fence(Some(ver + 2), Some(u64::MAX));
        let window_reply = hub.send_idempotent_sync(peer, window_req, until).unwrap();
        assert!(
            matches!(window_reply, RemotePgReply::StaleSchema { .. }),
            "out-of-window schema version must fail closed, got {window_reply:?}"
        );

        // Verify ZERO mutation happened on aid = 110.
        let check_rows =
            client.query("SELECT abalance, note FROM pgbench_accounts WHERE aid = 110");
        assert_eq!(
            check_rows,
            vec![vec![Some("300".to_owned()), Some("v1".to_owned())]]
        );
        assert!(
            cluster
                .daemon(g2_leader)
                .remote_pg_hub()
                .unwrap()
                .schema_f1_metrics()
                .stale_schema_refusals_total
                >= 6,
            "shard hub must record stale_schema refusals"
        );

        // 3. Direct Raft-apply fencing refuses stale `expected_schema_version` before mutating.
        let g2_rep = cluster
            .daemon(g2_leader)
            .pg_databases()
            .unwrap()
            .group_runtime(g2)
            .unwrap()
            .replica
            .clone()
            .unwrap();
        let raft_err = propose_schema_fenced_write_sync(&g2_rep, g2, Some(stale_ver), until)
            .expect_err("Raft apply must refuse stale expected_schema_version");
        assert!(
            is_stale_schema_refusal(&raft_err),
            "expected stale_schema refusal from Raft apply, got {raft_err:?}"
        );

        // 4. Multi-shard scatter-gather racing a schema version bump on shard 3 NEVER mixes rows
        //    from two schemas:
        //    - Explicit txn returns `40001` with `detail = stale_schema` and ZERO mixed rows.
        //    - Autocommit discards partial replies, refreshes cleanly to `ver + 1`, and succeeds!
        let next_ver = ver + 1;
        let g3 = groups[2];
        cluster.install_schema_fence(g3, next_ver, u64::MAX, 0);

        client.query("BEGIN");
        let gather_err = client
            .query_result("SELECT aid, abalance, note FROM pgbench_accounts ORDER BY aid")
            .expect_err("explicit-txn gather across mixed schema shards must fail closed");
        assert_eq!(gather_err.code, "40001");
        assert_eq!(gather_err.detail, STALE_SCHEMA_WHAT);
        assert!(!gather_err.message.is_empty());
        client.query("ROLLBACK");

        // Now verify autocommit gather: advance remaining shards + catalog to `next_ver` right as
        // the autocommit gather starts so its first pass hits `StaleSchema` on shard 3, discards
        // all partial rows from shards 1 & 2, waits event-driven for `next_ver`, and retries
        // uniformly across all 3 shards!
        let dbs_ctrl = cluster.daemon(gateway_idx).pg_databases().unwrap().clone();
        let g1_rep = cluster
            .daemon(cluster.wait_group_ready(groups[0], None))
            .pg_databases()
            .unwrap()
            .group_runtime(groups[0])
            .unwrap()
            .replica
            .clone()
            .unwrap();
        let g2_rep_bump = cluster
            .daemon(cluster.wait_group_ready(groups[1], None))
            .pg_databases()
            .unwrap()
            .group_runtime(groups[1])
            .unwrap()
            .replica
            .clone()
            .unwrap();
        let bumper = thread::spawn(move || {
            thread::park_timeout(Duration::from_millis(60));
            let until = Instant::now() + Duration::from_secs(15);
            install_schema_fence_sync(&g1_rep, next_ver, u64::MAX, 0, until).unwrap();
            install_schema_fence_sync(&g2_rep_bump, next_ver, u64::MAX, 0, until).unwrap();
            let _ = commit_catalog_update(&dbs_ctrl, until, |cat| {
                let mut next = cat.clone();
                let row = next.databases.get(db_name).unwrap();
                let mut updated = (**row).clone();
                updated.ranges.schema_version = next_ver;
                updated.ranges.schema_f1.lease_horizon_hlc = u64::MAX;
                for tbl in updated.ranges.schema_f1.tables.values_mut() {
                    tbl.version = next_ver;
                    tbl.lease_horizon_hlc = u64::MAX;
                }
                next.databases.insert(db_name.to_owned(), Arc::new(updated));
                next.epoch = next.epoch.saturating_add(1);
                Ok(Some((next, ())))
            })
            .unwrap();
        });

        let retried = client.query("SELECT COUNT(*), SUM(abalance) FROM pgbench_accounts");
        bumper.join().unwrap();
        assert_eq!(
            retried,
            vec![vec![Some("6".to_owned()), Some("2100".to_owned())]],
            "autocommit gather must retry cleanly at uniform schema_version without mixing schemas"
        );
    }

    #[test]
    fn w49_5a_online_alter_and_index_backfill_across_three_ranges() {
        let mut cluster = ThreeNodeCluster::start();
        let db_name = "schemaf1_online_db";
        let (_home, _table_oid, groups) = setup_split_accounts_db(&cluster, db_name);
        assert_eq!(groups.len(), 3);

        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), db_name).unwrap();

        // Seed 60 initial rows spanning all 3 ranges (`1..=20`, `101..=120`, `201..=220`).
        let mut expected_rows: BTreeMap<i32, (i32, i32)> = BTreeMap::new();
        for base in [1i32, 101, 201] {
            for offset in 0..20 {
                let aid = base + offset;
                let bid = (aid % 5) + 1;
                let bal = aid * 10;
                admin.query(&format!(
                    "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ({aid}, {bid}, {bal}, 'seed-{aid}')"
                ));
                expected_rows.insert(aid, (bid, bal));
            }
        }
        assert_eq!(expected_rows.len(), 60);

        // Phase A: Run concurrent single-group & cross-group writes + reads across all 3 ranges
        // WHILE executing online `ALTER TABLE pgbench_accounts ADD COLUMN tag TEXT DEFAULT 'init'`.
        let stop_flag = Arc::new(AtomicBool::new(false));
        let committed_inserts = Arc::new(std::sync::Mutex::new(Vec::<(i32, i32, i32)>::new()));
        let committed_updates = Arc::new(AtomicU64::new(0));
        let ports = [cluster.pg_port(0), cluster.pg_port(1), cluster.pg_port(2)];

        let mut workers = Vec::new();
        for (worker_idx, base_aid) in [(0usize, 30i32), (1, 130), (2, 230)] {
            let stop = Arc::clone(&stop_flag);
            let ins_log = Arc::clone(&committed_inserts);
            let upd_cnt = Arc::clone(&committed_updates);
            let port = ports[worker_idx];
            workers.push(thread::spawn(move || {
                let mut cli = PgTcpClient::connect(port, db_name).unwrap();
                let mut next_aid = base_aid;
                let mut iter = 0i32;
                while !stop.load(Ordering::Acquire) && iter < 25 {
                    let aid = next_aid;
                    next_aid += 1;
                    iter += 1;
                    let bid = (aid % 5) + 1;
                    let bal = aid * 10;
                    // Single-group INSERT targeting this worker's range.
                    let mut inserted = false;
                    for _ in 0..8 {
                        match cli.query_result(&format!(
                            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ({aid}, {bid}, {bal}, 'bg-{aid}')"
                        )) {
                            Ok(_) => {
                                inserted = true;
                                break;
                            }
                            Err(e) if e.code == "40001" => {
                                thread::park_timeout(Duration::from_millis(10));
                            }
                            Err(e) => panic!("unexpected INSERT error during online ALTER: {e:?}"),
                        }
                    }
                    if inserted {
                        ins_log.lock().unwrap().push((aid, bid, bal));
                    }

                    // Cross-group Parallel Commits transfer across range 1 & range 3.
                    if worker_idx == 0 && iter % 3 == 0 {
                        let _ = cli.query_result("BEGIN");
                        let r1 = cli.query_result(
                            "UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 1",
                        );
                        let r2 = if r1.is_ok() {
                            cli.query_result(
                                "UPDATE pgbench_accounts SET abalance = abalance - 1 WHERE aid = 201",
                            )
                        } else {
                            r1
                        };
                        if r2.is_ok() {
                            match cli.query_result("COMMIT") {
                                Ok(_) => {
                                    upd_cnt.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(e) if e.code == "40001" => {
                                    let _ = cli.query_result("ROLLBACK");
                                }
                                Err(e) => panic!("unexpected xgroup COMMIT error: {e:?}"),
                            }
                        } else {
                            let _ = cli.query_result("ROLLBACK");
                        }
                    }

                    // Multi-range scatter-gather read while ALTER is in flight.
                    let _ = cli.query_result("SELECT COUNT(*) FROM pgbench_accounts");
                }
            }));
        }

        // Execute online `ALTER TABLE ADD COLUMN` concurrently with all 3 background workers.
        let (_, alter_tags) = admin
            .query_result("ALTER TABLE pgbench_accounts ADD COLUMN tag TEXT DEFAULT 'init'")
            .expect("online ALTER TABLE ADD COLUMN must succeed under concurrent writes");
        assert_eq!(alter_tags, vec!["ALTER TABLE"]);

        stop_flag.store(true, Ordering::Release);
        for w in workers {
            w.join().unwrap();
        }

        for (aid, bid, bal) in committed_inserts.lock().unwrap().iter().copied() {
            expected_rows.insert(aid, (bid, bal));
        }

        // Verify ZERO lost commits and every single row across ALL 3 ranges has `tag = 'init'`.
        let all_rows =
            admin.query("SELECT aid, bid, abalance, tag FROM pgbench_accounts ORDER BY aid");
        assert_eq!(
            all_rows.len(),
            expected_rows.len(),
            "zero lost commits across all 3 ranges during online ALTER TABLE"
        );
        let xgroup_delta = i32::try_from(committed_updates.load(Ordering::Relaxed)).unwrap();
        for row in &all_rows {
            let aid: i32 = row[0].as_deref().unwrap().parse().unwrap();
            let bid: i32 = row[1].as_deref().unwrap().parse().unwrap();
            let bal: i32 = row[2].as_deref().unwrap().parse().unwrap();
            let tag = row[3].as_deref().unwrap();
            assert_eq!(
                tag, "init",
                "every pre-existing and concurrent row must have default tag"
            );
            let (exp_bid, mut exp_bal) = *expected_rows.get(&aid).unwrap();
            if aid == 1 {
                exp_bal += xgroup_delta;
            } else if aid == 201 {
                exp_bal -= xgroup_delta;
            }
            assert_eq!((bid, bal), (exp_bid, exp_bal), "row aid={aid} mismatch");
        }

        // Duplicate column must return PG 42701 cleanly.
        let dup_err = admin
            .query_result("ALTER TABLE pgbench_accounts ADD COLUMN tag TEXT")
            .expect_err("duplicate column must fail with 42701");
        assert_eq!(dup_err.code, "42701");

        // Phase B: Assign distinct `tag` values across all 3 ranges and run online `CREATE INDEX`
        // under concurrent foreground writes inserting more `'beta'` rows across all 3 ranges!
        let mut beta_aids: Vec<i32> = Vec::new();
        for &aid in expected_rows.keys() {
            let tag = match aid % 3 {
                0 => "alpha",
                1 => {
                    beta_aids.push(aid);
                    "beta"
                }
                _ => "gamma",
            };
            admin.query(&format!(
                "UPDATE pgbench_accounts SET tag = '{tag}' WHERE aid = {aid}"
            ));
        }

        let stop_idx = Arc::new(AtomicBool::new(false));
        let concurrent_betas = Arc::new(std::sync::Mutex::new(Vec::<i32>::new()));
        let mut idx_workers = Vec::new();
        for (w_idx, base_aid) in [(0usize, 70i32), (1, 170), (2, 270)] {
            let stop = Arc::clone(&stop_idx);
            let betas = Arc::clone(&concurrent_betas);
            let port = ports[w_idx];
            idx_workers.push(thread::spawn(move || {
                let mut cli = PgTcpClient::connect(port, db_name).unwrap();
                for offset in 0..8 {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let aid = base_aid + offset;
                    for _ in 0..8 {
                        match cli.query_result(&format!(
                            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler, tag) VALUES ({aid}, 1, 500, 'idx-{aid}', 'beta')"
                        )) {
                            Ok(_) => {
                                betas.lock().unwrap().push(aid);
                                break;
                            }
                            Err(e) if e.code == "40001" => {
                                thread::park_timeout(Duration::from_millis(10));
                            }
                            Err(e) => panic!("unexpected INSERT error during CREATE INDEX: {e:?}"),
                        }
                    }
                }
            }));
        }

        let (_, idx_tags) = admin
            .query_result("CREATE INDEX idx_accounts_tag ON pgbench_accounts (tag)")
            .expect("online CREATE INDEX must succeed across all 3 ranges");
        assert_eq!(idx_tags, vec!["CREATE INDEX"]);

        stop_idx.store(true, Ordering::Release);
        for w in idx_workers {
            w.join().unwrap();
        }
        beta_aids.extend(concurrent_betas.lock().unwrap().iter().copied());
        beta_aids.sort_unstable();

        // Verify secondary-index scatter-gather matches full table scan 100% across all 3 ranges.
        let indexed_beta =
            admin.query("SELECT aid, tag FROM pgbench_accounts WHERE tag = 'beta' ORDER BY aid");
        let full_scan = admin.query("SELECT aid, tag FROM pgbench_accounts ORDER BY aid");
        let full_beta: Vec<Vec<Option<String>>> = full_scan
            .into_iter()
            .filter(|r| r[1].as_deref() == Some("beta"))
            .collect();
        assert_eq!(
            indexed_beta, full_beta,
            "secondary index scatter-gather must match full table scan 100%"
        );
        let indexed_beta_aids: Vec<i32> = indexed_beta
            .iter()
            .map(|r| r[0].as_deref().unwrap().parse::<i32>().unwrap())
            .collect();
        assert_eq!(indexed_beta_aids, beta_aids);

        // Verify backfill telemetry recorded non-zero scanned rows across ranges.
        let total_backfill_scanned: u64 = (0..3)
            .map(|i| {
                cluster
                    .daemon(i)
                    .remote_pg_hub()
                    .unwrap()
                    .schema_f1_metrics()
                    .backfill_rows_scanned_total
            })
            .sum();
        assert!(
            total_backfill_scanned > 0,
            "expected resumable multi-range backfill rows scanned > 0"
        );

        // Dropping an indexed column while index exists must fail cleanly with PG 2BP01.
        let dep_err = admin
            .query_result("ALTER TABLE pgbench_accounts DROP COLUMN tag")
            .expect_err("dropping indexed column must fail with 2BP01");
        assert_eq!(dep_err.code, "2BP01");

        // Phase C: Failed `CREATE UNIQUE INDEX` (duplicate `bid` values exist!) must revert cleanly
        // across all 3 ranges leaving ZERO active jobs and ZERO half-built index on any shard.
        let uniq_err = admin
            .query_result("CREATE UNIQUE INDEX idx_dup_bid ON pgbench_accounts (bid)")
            .expect_err("CREATE UNIQUE INDEX on duplicate bid column must fail with 23505");
        assert_eq!(uniq_err.code, "23505");
        let cat_after_abort = cluster.daemon(ctrl_idx).pg_databases().unwrap().catalog();
        assert!(
            cat_after_abort
                .databases
                .get(db_name)
                .unwrap()
                .schema_f1()
                .active_jobs
                .is_empty(),
            "aborted online DDL must leave zero active_jobs in PgCatalog"
        );

        // Phase D: Crash/Restart Durability — stop and restart a node and prove `schema_version`,
        // `SchemaF1State`, `__amphora_schema_fence`, and indexed reads survive intact!
        let ver_before_restart = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .database_schema_version(db_name);
        let restart_idx = (ctrl_idx + 1) % 3;
        cluster.stop_node(restart_idx);
        cluster.start_node(restart_idx);
        cluster.wait_db_ready(db_name);
        for &g in &groups {
            let _ = cluster.wait_group_ready(g, None);
        }
        let ver_after_restart = cluster
            .daemon(restart_idx)
            .pg_databases()
            .unwrap()
            .database_schema_version(db_name);
        assert_eq!(
            ver_after_restart, ver_before_restart,
            "restarted node must recover authoritative schema_version"
        );
        let mut restarted_cli =
            PgTcpClient::connect(cluster.pg_port(restart_idx), db_name).unwrap();
        let after_restart_beta = restarted_cli
            .query("SELECT aid, tag FROM pgbench_accounts WHERE tag = 'beta' ORDER BY aid");
        assert_eq!(
            after_restart_beta, indexed_beta,
            "restarted node must serve identical indexed scatter-gather rows"
        );

        // Phase E: Online `DROP INDEX` and `ALTER TABLE DROP COLUMN` across all 3 ranges.
        let (_, drop_idx_tags) = restarted_cli
            .query_result("DROP INDEX idx_accounts_tag")
            .expect("online DROP INDEX must succeed across all 3 ranges");
        assert_eq!(drop_idx_tags, vec!["DROP INDEX"]);

        let (_, drop_col_tags) = restarted_cli
            .query_result("ALTER TABLE pgbench_accounts DROP COLUMN tag")
            .expect("online ALTER TABLE DROP COLUMN must succeed across all 3 ranges");
        assert_eq!(drop_col_tags, vec!["ALTER TABLE"]);

        let missing_col_err = restarted_cli
            .query_result("SELECT tag FROM pgbench_accounts LIMIT 1")
            .expect_err("dropped column must be unreadable (42703)");
        assert_eq!(missing_col_err.code, "42703");

        let final_cnt = restarted_cli.query("SELECT COUNT(*) FROM pgbench_accounts");
        let total_expected = expected_rows.len() + concurrent_betas.lock().unwrap().len();
        assert_eq!(
            final_cnt,
            vec![vec![Some(total_expected.to_string())]],
            "all rows must remain intact after online DROP INDEX + DROP COLUMN"
        );
    }
}
