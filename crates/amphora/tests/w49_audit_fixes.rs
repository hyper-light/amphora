//! W49-5c regression suite for every finding in `REV-MAIN-L163-L165`:
//!
//! - `w49_5c_single_node_and_embedded_audit_fixes`:
//!   Covers `B1`, `B2`, `B3`, `B6`, `B7`, `B8` (standalone), `B9`, `S3`, `S4`, `S5`, `N1`, `N2`
//!   over both TCP wire against a local standalone `Daemon` AND embedded `Database::open`.
//! - `w49_5c_replicated_multirange_audit_fixes`:
//!   Covers `B3` (split), `B4`, `B8` (multi-range), `B10`, `B11`, `B12`, `S2`, `S6` over a live
//!   3-node replicated multi-range cluster with sibling tables spanning disjoint shard groups.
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
mod w49_audit_fixes_tests {
    use std::collections::BTreeSet;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::postgres::catalog::{
        AdvanceSchemaJobArgs, CatalogError, DatabaseState, KeyMap, KeyType, OnlineDdlSpec,
        PgCatalog, TableRanges,
    };
    use amphora::postgres::execute::{Database as PgDatabase, SessionRole};
    use amphora::postgres::host::{commit_catalog_update, install_range_fence_sync};
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::ranges::signed_to_pos;
    use amphora::postgres::remote::{
        RemotePgReply, RemotePgRequest, RemoteReqKind, RemoteStmt, UniqueKeyOp,
        decode_wire_select_result,
    };
    use amphora::postgres::scram;
    use amphora::postgres::session::Statements;
    use amphora::replication::RangeFenceOp;
    use amphora::reshard::directory::{Change, Directory, Proposal};
    use amphora::reshard::{GroupId, NodeId, Pos};
    use amphora::schema_f1::{JobGoal, SchemaElementKind};
    use amphora::serve;
    use amphora_api::replication::Durability;
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w49-5c-audit-secret-2026";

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

    fn err_field(body: &[u8], code: u8) -> String {
        body.split(|&b| b == 0)
            .find_map(|f| {
                if f.first() == Some(&code) {
                    Some(String::from_utf8_lossy(&f[1..]).into_owned())
                } else {
                    None
                }
            })
            .unwrap_or_default()
    }

    type QueryOutput = (Vec<Vec<Option<String>>>, Vec<String>);

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct WireErr {
        code: String,
        message: String,
        context: String,
    }

    struct PgTcpClient {
        stream: TcpStream,
    }

    impl PgTcpClient {
        fn connect(port: u16, database: &str) -> Result<Self, String> {
            let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                .map_err(|e| format!("tcp connect failed: {e}"))?;
            stream.set_nodelay(true).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(20)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(20)))
                .unwrap();
            stream
                .write_all(&startup_packet(PG_USER, database))
                .unwrap();
            let mut client = Self { stream };
            let (tag, _) = client.recv();
            assert_eq!(tag, b'R');
            let client_nonce = "w495cauditnonce012345";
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
                            err_field(&body, b'C'),
                            err_field(&body, b'M')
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

        fn query_result(&mut self, sql: &str) -> Result<QueryOutput, WireErr> {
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
                            code: err_field(&body, b'C'),
                            message: err_field(&body, b'M'),
                            context: err_field(&body, b'W'),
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

        fn extended_exec(
            &mut self,
            sql: &str,
            param_oids: &[u32],
            params: &[Option<&str>],
        ) -> Result<QueryOutput, WireErr> {
            let mut wire = Vec::new();
            let mut parse = Vec::new();
            parse.push(0); // unnamed stmt
            parse.extend_from_slice(sql.as_bytes());
            parse.push(0);
            parse.extend_from_slice(&u16::try_from(param_oids.len()).unwrap().to_be_bytes());
            for &oid in param_oids {
                parse.extend_from_slice(&oid.to_be_bytes());
            }
            wire.extend_from_slice(&frontend(b'P', &parse));

            let mut bind = Vec::new();
            bind.push(0); // unnamed portal
            bind.push(0); // unnamed stmt
            bind.extend_from_slice(&0u16.to_be_bytes());
            bind.extend_from_slice(&u16::try_from(params.len()).unwrap().to_be_bytes());
            for param in params {
                match param {
                    None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(text) => {
                        let bytes = text.as_bytes();
                        bind.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                        bind.extend_from_slice(bytes);
                    }
                }
            }
            bind.extend_from_slice(&0u16.to_be_bytes());
            wire.extend_from_slice(&frontend(b'B', &bind));

            let mut exec = Vec::new();
            exec.push(0); // unnamed portal
            exec.extend_from_slice(&0i32.to_be_bytes()); // unlimited rows
            wire.extend_from_slice(&frontend(b'E', &exec));
            wire.extend_from_slice(&frontend(b'S', &[])); // Sync
            self.send(&wire);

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
                            code: err_field(&body, b'C'),
                            message: err_field(&body, b'M'),
                            context: err_field(&body, b'W'),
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

        fn copy_from_stdin(
            &mut self,
            sql: &str,
            chunks: &[&[u8]],
            send_fail: Option<&str>,
        ) -> Result<String, WireErr> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            self.send(&frontend(b'Q', &body));
            loop {
                let (tag, body) = self.recv();
                match tag {
                    b'G' => break,
                    b'E' => {
                        let err = WireErr {
                            code: err_field(&body, b'C'),
                            message: err_field(&body, b'M'),
                            context: err_field(&body, b'W'),
                        };
                        loop {
                            if self.recv().0 == b'Z' {
                                return Err(err);
                            }
                        }
                    }
                    b'Z' => {
                        return Err(WireErr {
                            code: "XX000".to_owned(),
                            message: "unexpected ReadyForQuery before CopyInResponse".to_owned(),
                            context: String::new(),
                        });
                    }
                    _ => {}
                }
            }
            for chunk in chunks {
                self.send(&frontend(b'd', chunk));
            }
            if let Some(reason) = send_fail {
                let mut fbody = reason.as_bytes().to_vec();
                fbody.push(0);
                self.send(&frontend(b'f', &fbody));
            } else {
                self.send(&frontend(b'c', &[]));
            }
            let mut cmd_tag = String::new();
            let mut err: Option<WireErr> = None;
            loop {
                let (tag, body) = self.recv();
                match tag {
                    b'C' => {
                        cmd_tag = String::from_utf8_lossy(body.trim_ascii_end())
                            .trim_end_matches('\0')
                            .to_owned();
                    }
                    b'E' => {
                        err = Some(WireErr {
                            code: err_field(&body, b'C'),
                            message: err_field(&body, b'M'),
                            context: err_field(&body, b'W'),
                        });
                    }
                    b'Z' => break,
                    _ => {}
                }
            }
            match err {
                Some(e) => Err(e),
                None => Ok(cmd_tag),
            }
        }

        fn copy_to_stdout(&mut self, sql: &str) -> Result<(Vec<String>, String), WireErr> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            self.send(&frontend(b'Q', &body));
            let mut saw_copy_out = false;
            let mut lines = Vec::new();
            let mut cmd_tag = String::new();
            let mut err: Option<WireErr> = None;
            loop {
                let (tag, body) = self.recv();
                match tag {
                    b'H' => saw_copy_out = true,
                    b'd' => lines.push(String::from_utf8(body).unwrap()),
                    b'c' => {}
                    b'C' => {
                        cmd_tag = String::from_utf8_lossy(body.trim_ascii_end())
                            .trim_end_matches('\0')
                            .to_owned();
                    }
                    b'E' => {
                        err = Some(WireErr {
                            code: err_field(&body, b'C'),
                            message: err_field(&body, b'M'),
                            context: err_field(&body, b'W'),
                        });
                    }
                    b'Z' => break,
                    _ => {}
                }
            }
            if let Some(e) = err {
                return Err(e);
            }
            assert!(saw_copy_out, "expected CopyOutResponse ('H') for `{sql}`");
            Ok((lines, cmd_tag))
        }
    }

    struct ThreeNodeCluster {
        _dir: tempfile::TempDir,
        secret: String,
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
            let secret = "w49-5c-audit-cluster-secret-2026-ok".to_owned();
            let native_ports = [free_port(), free_port(), free_port()];
            let members: Vec<serve::Member> = (0..3)
                .map(|idx| serve::Member {
                    node: u64::try_from(idx + 1).unwrap(),
                    addr: SocketAddr::from((Ipv4Addr::LOCALHOST, native_ports[idx])).to_string(),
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
            spec.cluster_secret = Some(self.secret.as_bytes().to_vec());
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

        fn exec_on_group_leader(
            &self,
            database: &str,
            group: GroupId,
            sql: &str,
        ) -> Vec<Vec<Option<String>>> {
            let leader_idx = self.wait_group_ready(group, None);
            let gateway_idx = self.pick_live_gateway(leader_idx);
            let hub = self.daemon(gateway_idx).remote_pg_hub().unwrap();
            let schema_ver = self
                .daemon(leader_idx)
                .pg_databases()
                .unwrap()
                .database_schema_version(database);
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
            }
            .with_schema_fence(
                if schema_ver > 0 {
                    Some(schema_ver)
                } else {
                    None
                },
                None,
            );
            let reply = hub.send_idempotent_sync(peer, req, until).unwrap();
            match reply {
                RemotePgReply::Wire { bytes, .. } => {
                    decode_wire_select_result(&bytes)
                        .unwrap_or_else(|e| {
                            panic!("exec_on_group_leader({group:?}) failed on `{sql}`: {e:?}")
                        })
                        .rows
                }
                other => panic!("unexpected reply executing `{sql}` on {group:?}: {other:?}"),
            }
        }

        fn physical_row_count(&self, database: &str, group: GroupId, table: &str) -> u64 {
            let rows = self.exec_on_group_leader(
                database,
                group,
                &format!("SELECT COUNT(*) FROM \"{table}\""),
            );
            rows[0][0].as_deref().unwrap().parse().unwrap()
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

        fn create_database(&self, db_name: &str) -> GroupId {
            let ctrl_idx = self.wait_control_leader();
            let mut admin = PgTcpClient::connect(self.pg_port(ctrl_idx), "postgres").unwrap();
            admin.query(&format!("CREATE DATABASE {db_name}"));
            self.wait_db_ready(db_name);
            let home = self
                .daemon(ctrl_idx)
                .pg_databases()
                .unwrap()
                .catalog()
                .databases
                .get(db_name)
                .unwrap()
                .home;
            let _ = self.wait_group_ready(home, None);
            home
        }

        fn split_table_into_three_ranges(
            &self,
            db_name: &str,
            home: GroupId,
            table_name: &str,
            shard_ddl: &[&str],
            key_map: KeyMap,
            cut_positions: [Pos; 2],
        ) -> (u32, Vec<GroupId>) {
            let ctrl_idx = self.wait_control_leader();
            let home_leader = self.wait_group_ready(home, None);
            let mut db_cli = PgTcpClient::connect(self.pg_port(home_leader), db_name).unwrap();
            let oid_rows = db_cli.query(&format!(
                "SELECT oid FROM pg_class WHERE relname = '{table_name}'"
            ));
            let table_oid: u32 = oid_rows[0][0].as_deref().unwrap().parse().unwrap();

            let lead_b = NodeId(u64::try_from(((home_leader + 1) % 3) + 1).unwrap());
            let lead_c = NodeId(u64::try_from(((home_leader + 2) % 3) + 1).unwrap());
            let cuts = [(cut_positions[0], lead_b), (cut_positions[1], lead_c)];

            let dbs = self.daemon(ctrl_idx).pg_databases().unwrap();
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
                let mut tr = TableRanges::new(key_map.clone(), dir).unwrap();
                let mut split_target = home;
                let mut all_groups = vec![home];
                for (&(cut_pos, _), &(g, lead)) in cuts.iter().zip(allocated.iter()) {
                    let begin = tr
                        .directory
                        .propose_with_group(
                            &Proposal::Split {
                                group: split_target,
                                at: cut_pos,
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
                let node_dbs = self.daemon(idx).pg_databases().unwrap();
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
                let _ = self.wait_group_ready(g, want);
            }
            let ranges = self
                .daemon(ctrl_idx)
                .pg_databases()
                .unwrap()
                .catalog()
                .databases
                .get(db_name)
                .unwrap()
                .ranges
                .clone();
            if ranges.schema_version > 0 {
                for &g in groups.iter().skip(1) {
                    self.install_fence(
                        g,
                        vec![RangeFenceOp::SetSchemaFence {
                            schema_version: ranges.schema_version,
                            lease_horizon_hlc: ranges.schema_f1.lease_horizon_hlc,
                            prior_lease_horizon_hlc: ranges.schema_f1.prior_lease_horizon_hlc,
                        }],
                    );
                }
            }
            for &g in groups.iter().skip(1) {
                for ddl in shard_ddl {
                    self.exec_on_group_leader(db_name, g, ddl);
                }
            }
            for &g in &groups {
                let span = tr.directory.span_of(g).unwrap();
                self.install_fence(
                    g,
                    vec![RangeFenceOp::SetRangeFence {
                        table_id: table_oid,
                        span: Some(span),
                        epoch: tr.epoch,
                        key_map: Some(tr.key.clone()),
                    }],
                );
            }
            (table_oid, groups)
        }
    }

    impl Drop for ThreeNodeCluster {
        fn drop(&mut self) {
            for idx in 0..3 {
                self.stop_node(idx);
            }
        }
    }

    /// Decode a wire buffer emitted by `Executor::simple_query` into `(rows, err_code)`.
    fn decode_embedded_wire(wire: &[u8]) -> (Vec<Vec<Option<String>>>, Option<String>) {
        let mut p = 0usize;
        let mut rows = Vec::new();
        let mut err = None;
        while p + 5 <= wire.len() {
            let tag = wire[p];
            let len = u32::from_be_bytes(wire[p + 1..p + 5].try_into().unwrap()) as usize;
            let body = &wire[p + 5..p + 1 + len];
            p += 1 + len;
            match tag {
                b'D' => rows.push(decode_data_row(body)),
                b'E' => err = Some(err_field(body, b'C')),
                _ => {}
            }
        }
        (rows, err)
    }

    #[test]
    fn w49_5c_single_node_and_embedded_audit_fixes() {
        let dir = tempfile::tempdir().unwrap();
        let mut spec = ServerSpec::local(dir.path().join("standalone"));
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = None;
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.install_signals = false;
        spec.cores = Some(2);
        spec.pg_roles = Some(test_roles());
        spec.pg_tls_mode = PgTlsMode::Optional;
        let daemon = Daemon::start_with_pg_local(
            spec,
            PgLocal {
                unix_dir: Some(dir.path().join("run")),
                shm: Some(dir.path().join("pg.ring")),
            },
        )
        .unwrap();
        let port = daemon.pg_addr().unwrap().port();
        let mut cli = PgTcpClient::connect(port, "postgres").unwrap();

        // B1: Standalone server SERIAL / nextval / setval / ALTER SEQUENCE never hang.
        cli.query("CREATE TABLE b1_t (id SERIAL PRIMARY KEY, v int)");
        let r = cli.query("INSERT INTO b1_t(v) VALUES (10) RETURNING id, v");
        assert_eq!(r, vec![vec![Some("1".into()), Some("10".into())]]);
        cli.query("CREATE SEQUENCE b1_s");
        assert_eq!(
            cli.query("SELECT nextval('b1_s')"),
            vec![vec![Some("1".into())]]
        );
        cli.query("SELECT setval('b1_s', 40)");
        assert_eq!(
            cli.query("SELECT nextval('b1_s')"),
            vec![vec![Some("41".into())]]
        );
        cli.query("ALTER SEQUENCE b1_s RESTART WITH 100");
        assert_eq!(
            cli.query("SELECT nextval('b1_s')"),
            vec![vec![Some("100".into())]]
        );

        // B2: Rollback does not reissue allocated sequence values, while rolled-back sequence DDL
        // is still undone; concurrent autocommit inserts yield strictly distinct sequence values.
        cli.query("CREATE SEQUENCE b2_s");
        cli.query("BEGIN");
        assert_eq!(
            cli.query("SELECT nextval('b2_s')"),
            vec![vec![Some("1".into())]]
        );
        cli.query("ROLLBACK");
        assert_eq!(
            cli.query("SELECT nextval('b2_s')"),
            vec![vec![Some("2".into())]]
        );

        cli.query("BEGIN");
        cli.query("CREATE SEQUENCE b2_tx_seq");
        cli.query("ROLLBACK");
        let tx_seq_err = cli.query_result("SELECT nextval('b2_tx_seq')").unwrap_err();
        assert_eq!(tx_seq_err.code, "42P01");

        cli.query("CREATE TABLE b2_conc (id SERIAL PRIMARY KEY, w int)");
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for worker in 0..4 {
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let mut c = PgTcpClient::connect(port, "postgres").unwrap();
                b.wait();
                let mut ids = Vec::new();
                for iter in 0..15 {
                    let rows = c.query(&format!(
                        "INSERT INTO b2_conc(w) VALUES ({}) RETURNING id",
                        worker * 100 + iter
                    ));
                    ids.push(rows[0][0].as_deref().unwrap().parse::<i64>().unwrap());
                }
                ids
            }));
        }
        let mut all_ids = BTreeSet::new();
        for h in handles {
            for id in h.join().unwrap() {
                assert!(all_ids.insert(id), "duplicate SERIAL id allocated: {id}");
            }
        }
        assert_eq!(all_ids.len(), 60);

        // B3: Reordered COPY column list maps fields by table col_idx, not input position.
        cli.query("CREATE TABLE b3_t (a int NOT NULL, b text, PRIMARY KEY (a))");
        let tag = cli
            .copy_from_stdin(
                "COPY b3_t (b, a) FROM STDIN",
                &[b"hello\t1\nworld\t2\n"],
                None,
            )
            .unwrap();
        assert_eq!(tag, "COPY 2");
        assert_eq!(
            cli.query("SELECT a, b FROM b3_t ORDER BY a"),
            vec![
                vec![Some("1".into()), Some("hello".into())],
                vec![Some("2".into()), Some("world".into())],
            ]
        );

        // B6: SQL errors in sequence/returning/COPY/DML keep TCP alive and abort active txn.
        assert_eq!(
            cli.query_result("SELECT nextval('does_not_exist')")
                .unwrap_err()
                .code,
            "42P01"
        );
        assert_eq!(cli.query("SELECT 1"), vec![vec![Some("1".into())]]);

        // B7: Ordinary SQL DEFAULTs in INSERT RETURNING + UPDATE RETURNING mutating WHERE column.
        cli.query(
            "CREATE TABLE b7_def (id SERIAL PRIMARY KEY, tag text DEFAULT 'alpha', n int DEFAULT 7)",
        );
        assert_eq!(
            cli.query("INSERT INTO b7_def(id) VALUES (1) RETURNING id, tag, n"),
            vec![vec![
                Some("1".into()),
                Some("alpha".into()),
                Some("7".into()),
            ]]
        );
        cli.query("CREATE TABLE b7_upd (id int NOT NULL, v int, PRIMARY KEY (id))");
        cli.query("INSERT INTO b7_upd VALUES (1, 10), (2, 10), (3, 99)");
        assert_eq!(
            cli.query("UPDATE b7_upd SET v = 20 WHERE v = 10 RETURNING id, v"),
            vec![
                vec![Some("1".into()), Some("20".into())],
                vec![Some("2".into()), Some("20".into())],
            ]
        );
        cli.query("CREATE TABLE b7_keyless (v int, label text)");
        cli.query("INSERT INTO b7_keyless VALUES (10, 'x'), (10, 'y')");
        assert_eq!(
            cli.query("UPDATE b7_keyless SET v = 20 WHERE v = 10 RETURNING v, label"),
            vec![
                vec![Some("20".into()), Some("x".into())],
                vec![Some("20".into()), Some("y".into())],
            ]
        );

        // B8 (standalone): Extended protocol honors SERIAL defaults and UNIQUE NULLS NOT DISTINCT.
        cli.query("CREATE TABLE b8_s (id SERIAL PRIMARY KEY, v text)");
        cli.extended_exec("INSERT INTO b8_s(v) VALUES ($1)", &[25], &[Some("ext_row")])
            .unwrap();
        assert_eq!(
            cli.query("SELECT id, v FROM b8_s"),
            vec![vec![Some("1".into()), Some("ext_row".into())]]
        );
        cli.query("CREATE TABLE b8_u (id int NOT NULL, k text UNIQUE NULLS NOT DISTINCT, PRIMARY KEY (id))");
        cli.extended_exec(
            "INSERT INTO b8_u VALUES ($1, $2)",
            &[23, 25],
            &[Some("1"), None],
        )
        .unwrap();
        let dup_ext = cli
            .extended_exec(
                "INSERT INTO b8_u VALUES ($1, $2)",
                &[23, 25],
                &[Some("2"), None],
            )
            .unwrap_err();
        assert_eq!(dup_ext.code, "23505");

        // B9: Aborted transaction (`Block::Failed`) rejects sequence, returning, and COPY with 25P02.
        cli.query("CREATE SEQUENCE b9_s");
        cli.query("BEGIN");
        let _ = cli.query_result("SELECT 1 / 0").unwrap_err();
        for stmt in [
            "SELECT nextval('b9_s')",
            "SELECT setval('b9_s', 99)",
            "CREATE SEQUENCE b9_bad",
            "ALTER SEQUENCE b9_s RESTART WITH 99",
            "DROP SEQUENCE b9_s",
            "INSERT INTO b7_upd VALUES (9, 9) RETURNING id",
            "COPY b7_upd TO STDOUT",
        ] {
            let e = cli.query_result(stmt).unwrap_err();
            assert_eq!(e.code, "25P02", "expected 25P02 for `{stmt}`, got {e:?}");
        }
        let copy_err = cli
            .copy_from_stdin("COPY b7_upd FROM STDIN", &[b"9\t9\n"], None)
            .unwrap_err();
        assert_eq!(copy_err.code, "25P02");
        cli.query("ROLLBACK");
        assert_eq!(
            cli.query("SELECT nextval('b9_s')"),
            vec![vec![Some("1".into())]]
        );

        // S3: setval on sequence `z` does not disable caching on sequence `q`.
        cli.query("CREATE SEQUENCE s3_q CACHE 5");
        cli.query("CREATE SEQUENCE s3_z");
        assert_eq!(
            cli.query("SELECT nextval('s3_q')"),
            vec![vec![Some("1".into())]]
        );
        cli.query("SELECT setval('s3_z', 50)");
        assert_eq!(
            cli.query("SELECT nextval('s3_q')"),
            vec![vec![Some("2".into())]]
        );
        assert_eq!(
            cli.query("SELECT nextval('s3_q')"),
            vec![vec![Some("3".into())]]
        );

        // S4: String literal 'returning' does not trigger RETURNING rewrite or break ON CONFLICT.
        cli.query("CREATE TABLE s4_t (id int NOT NULL, note text, PRIMARY KEY (id))");
        cli.query("INSERT INTO s4_t VALUES (1, 'returning') ON CONFLICT DO NOTHING");
        cli.query("INSERT INTO s4_t VALUES (1, 'returning') ON CONFLICT DO NOTHING");
        assert_eq!(
            cli.query("SELECT id, note FROM s4_t"),
            vec![vec![Some("1".into()), Some("returning".into())]]
        );

        // S5: CREATE UNIQUE INDEX ... NULLS NOT DISTINCT on keyless table enforces 23505.
        cli.query("CREATE TABLE s5_keyless (v text)");
        cli.query("CREATE UNIQUE INDEX s5_keyless_u ON s5_keyless (v) NULLS NOT DISTINCT");
        cli.query("INSERT INTO s5_keyless VALUES (NULL)");
        assert_eq!(
            cli.query_result("INSERT INTO s5_keyless VALUES (NULL)")
                .unwrap_err()
                .code,
            "23505"
        );

        // N1: setval(..., false) does not set currval/lastval; setval(..., true) does.
        cli.query("CREATE SEQUENCE n1_s");
        cli.query("SELECT setval('n1_s', 42, false)");
        assert_eq!(
            cli.query_result("SELECT currval('n1_s')").unwrap_err().code,
            "55000"
        );
        cli.query("SELECT setval('n1_s', 42, true)");
        assert_eq!(
            cli.query("SELECT currval('n1_s')"),
            vec![vec![Some("42".into())]]
        );

        // N2: Exhausted NO CYCLE sequence raises SQLSTATE 2200H.
        cli.query("CREATE SEQUENCE n2_s MAXVALUE 2 NO CYCLE");
        assert_eq!(
            cli.query("SELECT nextval('n2_s')"),
            vec![vec![Some("1".into())]]
        );
        assert_eq!(
            cli.query("SELECT nextval('n2_s')"),
            vec![vec![Some("2".into())]]
        );
        assert_eq!(
            cli.query_result("SELECT nextval('n2_s')").unwrap_err().code,
            "2200H"
        );

        let _ = daemon.shutdown();

        // Embedded `Database::open` parity for S3 (CACHE N block caching) and S5 (NULLS NOT DISTINCT).
        let emb_path = dir.path().join("embedded.db");
        let emb_db = PgDatabase::open(
            emb_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let mut exec = emb_db
            .session(
                SessionRole {
                    name: PG_USER,
                    superuser: true,
                },
                "UTC",
                1,
            )
            .unwrap();
        let run_emb = |exec: &mut amphora::postgres::execute::Executor, sql: &str| {
            let mut out = Vec::new();
            let res = exec.simple_query(sql, &mut out);
            let (rows, err) = decode_embedded_wire(&out);
            (res, rows, err)
        };
        assert!(run_emb(&mut exec, "CREATE SEQUENCE ec CACHE 5").0.is_ok());
        assert_eq!(
            run_emb(&mut exec, "SELECT nextval('ec')").1,
            vec![vec![Some("1".into())]]
        );
        assert_eq!(
            run_emb(&mut exec, "SELECT nextval('ec')").1,
            vec![vec![Some("2".into())]]
        );
        assert!(run_emb(&mut exec, "CREATE TABLE eu (v text)").0.is_ok());
        assert!(
            run_emb(
                &mut exec,
                "CREATE UNIQUE INDEX eu_i ON eu (v) NULLS NOT DISTINCT"
            )
            .0
            .is_ok()
        );
        assert!(run_emb(&mut exec, "INSERT INTO eu VALUES (NULL)").0.is_ok());
        let (dup_res, _, dup_wire_err) = run_emb(&mut exec, "INSERT INTO eu VALUES (NULL)");
        let dup_code = dup_wire_err.or_else(|| dup_res.err().map(|e| e.code.code().to_owned()));
        assert_eq!(dup_code.as_deref(), Some("23505"));
    }

    #[test]
    fn w49_5c_replicated_multirange_audit_fixes() {
        // B10 catalog-level invariant: starting a second active F1 SchemaJob returns SchemaConflict.
        let cat = PgCatalog::initial(NodeId(1));
        let home_g = cat.databases.get("postgres").unwrap().home;
        let (cat_with_job, _job1) = cat
            .advance_schema_job(AdvanceSchemaJobArgs {
                database: "postgres".to_owned(),
                table_id: 1001,
                element_id: None,
                kind: SchemaElementKind::Column,
                goal: JobGoal::Add,
                spec: OnlineDdlSpec::AddColumn {
                    table_name: "t1".to_owned(),
                    column_name: "c1".to_owned(),
                    column_type_sql: "int".to_owned(),
                    default_sql: None,
                    not_null: false,
                },
                target_groups: vec![home_g],
            })
            .unwrap();
        let conflict = cat_with_job.advance_schema_job(AdvanceSchemaJobArgs {
            database: "postgres".to_owned(),
            table_id: 1002,
            element_id: None,
            kind: SchemaElementKind::Column,
            goal: JobGoal::Add,
            spec: OnlineDdlSpec::AddColumn {
                table_name: "t2".to_owned(),
                column_name: "c2".to_owned(),
                column_type_sql: "int".to_owned(),
                default_sql: None,
                not_null: false,
            },
            target_groups: vec![home_g],
        });
        assert!(
            matches!(conflict, Err(CatalogError::SchemaConflict { .. })),
            "second overlapping F1 job must fail with SchemaConflict, got {conflict:?}"
        );

        let mut cluster = ThreeNodeCluster::start();
        let db_name = "w49_5c_multi";
        let home = cluster.create_database(db_name);
        let home_leader = cluster.wait_group_ready(home, None);
        let gateway_idx = cluster.pick_live_gateway(home_leader);
        let port = cluster.pg_port(gateway_idx);
        let mut cli = PgTcpClient::connect(port, db_name).unwrap();

        // Create two sibling tables split across DISJOINT non-home range groups (`B4` & `B10`).
        let tab_a_ddl = "CREATE TABLE tab_a (id int NOT NULL, v text, PRIMARY KEY (id))";
        let tab_b_ddl = "CREATE TABLE tab_b (id int NOT NULL, v text, PRIMARY KEY (id))";
        cli.query(tab_a_ddl);
        cli.query(tab_b_ddl);
        let (_a_oid, a_groups) = cluster.split_table_into_three_ranges(
            db_name,
            home,
            "tab_a",
            &[tab_a_ddl],
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            [signed_to_pos(100), signed_to_pos(200)],
        );
        let (_b_oid, b_groups) = cluster.split_table_into_three_ranges(
            db_name,
            home,
            "tab_b",
            &[tab_b_ddl],
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            [signed_to_pos(100), signed_to_pos(200)],
        );
        assert_ne!(a_groups[1], b_groups[1]);
        assert_ne!(a_groups[2], b_groups[2]);

        cli.query("INSERT INTO tab_a VALUES (10, 'a1'), (150, 'a2'), (250, 'a3')");
        cli.query("INSERT INTO tab_b VALUES (10, 'b1'), (150, 'b2'), (250, 'b3')");
        for &g in &b_groups {
            assert_eq!(cluster.physical_row_count(db_name, g, "tab_b"), 1);
        }

        // B4: Online DDL on `tab_a` advances schema fences on sibling groups of `tab_b`.
        cli.query("ALTER TABLE tab_a ADD COLUMN extra text DEFAULT 'ok'");
        let b_rows = cli.query("SELECT id, v FROM tab_b ORDER BY id");
        assert_eq!(
            b_rows,
            vec![
                vec![Some("10".into()), Some("b1".into())],
                vec![Some("150".into()), Some("b2".into())],
                vec![Some("250".into()), Some("b3".into())],
            ]
        );
        let a_rows = cli.query("SELECT id, extra FROM tab_a ORDER BY id");
        assert_eq!(a_rows.len(), 3);

        // B10: Concurrent online DDL on sibling tables sharing `home` serializes cleanly.
        let ddl_barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&ddl_barrier);
        let t1 = thread::spawn(move || {
            let mut c = PgTcpClient::connect(port, db_name).unwrap();
            b1.wait();
            c.query("ALTER TABLE tab_a ADD COLUMN c1 int");
        });
        let b2 = Arc::clone(&ddl_barrier);
        let t2 = thread::spawn(move || {
            let mut c = PgTcpClient::connect(port, db_name).unwrap();
            b2.wait();
            c.query("ALTER TABLE tab_b ADD COLUMN c2 int");
        });
        t1.join().unwrap();
        t2.join().unwrap();
        let ctrl_idx = cluster.wait_control_leader();
        let final_cat = cluster.daemon(ctrl_idx).pg_databases().unwrap().catalog();
        assert!(
            final_cat
                .databases
                .get(db_name)
                .unwrap()
                .ranges
                .schema_f1
                .active_jobs
                .is_empty(),
            "active_jobs must drain completely after concurrent online DDL"
        );

        // B12 + B3 + S6 on split 3-range table:
        // 1) COPY (SELECT count(*) FROM tab_b) TO STDOUT gathers all 3 ranges (`3`, not `1`).
        let (out_lines, out_tag) = cli
            .copy_to_stdout("COPY (SELECT count(*) FROM tab_b) TO STDOUT")
            .unwrap();
        assert_eq!(out_tag, "COPY 1");
        assert_eq!(out_lines.concat(), "3\n");

        // 2) Split COPY FROM with reversed columns (`B3`) and omitted ordinary DEFAULT (`B12`).
        let def_ddl = "CREATE TABLE tab_def (id int NOT NULL, label text, code text DEFAULT 'same' UNIQUE, PRIMARY KEY (id))";
        let def_shard_ddl =
            "CREATE TABLE tab_def (id int NOT NULL, label text, code text, PRIMARY KEY (id))";
        cli.query(def_ddl);
        let (_def_oid, def_groups) = cluster.split_table_into_three_ranges(
            db_name,
            home,
            "tab_def",
            &[def_shard_ddl],
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            [signed_to_pos(100), signed_to_pos(200)],
        );
        // Reversed column order (label, id) with omitted `code` defaulting to `'same'`:
        // 2 rows across 2 distinct range groups MUST collide on global UNIQUE `code = 'same'`.
        let copy_dup = cli
            .copy_from_stdin(
                "COPY tab_def (label, id) FROM STDIN",
                &[b"first\t10\nsecond\t250\n"],
                None,
            )
            .unwrap_err();
        assert_eq!(copy_dup.code, "23505");
        for &g in &def_groups {
            assert_eq!(cluster.physical_row_count(db_name, g, "tab_def"), 0);
        }
        // Single row with omitted `code` lands on non-home shard with default `'same'`.
        let copy_ok = cli
            .copy_from_stdin(
                "COPY tab_def (label, id) FROM STDIN",
                &[b"only\t250\n"],
                None,
            )
            .unwrap();
        assert_eq!(copy_ok, "COPY 1");
        assert_eq!(
            cli.query("SELECT id, label, code FROM tab_def"),
            vec![vec![
                Some("250".into()),
                Some("only".into()),
                Some("same".into()),
            ]]
        );

        // B8 (multi-range): Extended protocol global UNIQUE enforcement across range groups.
        let ext_dup = cli
            .extended_exec(
                "INSERT INTO tab_def (id, label, code) VALUES ($1, $2, $3)",
                &[23, 25, 25],
                &[Some("10"), Some("other"), Some("same")],
            )
            .unwrap_err();
        assert_eq!(ext_dup.code, "23505");

        // B11: UniqueKeyOp::ReleaseIfOwner releases only matching owner + online CREATE UNIQUE INDEX
        // during concurrent DELETE leaves zero phantom keys.
        let u_ddl = "CREATE TABLE tab_u (id int NOT NULL, email text, PRIMARY KEY (id))";
        cli.query(u_ddl);
        let (_u_oid, u_groups) = cluster.split_table_into_three_ranges(
            db_name,
            home,
            "tab_u",
            &[u_ddl],
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            [signed_to_pos(100), signed_to_pos(200)],
        );
        cli.query("INSERT INTO tab_u VALUES (10, 'e1@x'), (150, 'e2@x'), (250, 'e3@x')");
        for &g in &u_groups {
            assert_eq!(cluster.physical_row_count(db_name, g, "tab_u"), 1);
        }
        let u_barrier = Arc::new(Barrier::new(2));
        let ub1 = Arc::clone(&u_barrier);
        let del_thread = thread::spawn(move || {
            let mut c = PgTcpClient::connect(port, db_name).unwrap();
            ub1.wait();
            c.query("DELETE FROM tab_u WHERE id = 150");
        });
        u_barrier.wait();
        cli.query("CREATE UNIQUE INDEX tab_u_email_idx ON tab_u (email)");
        del_thread.join().unwrap();
        // After deleting id=150, 'e2@x' must be free to insert on another shard with zero phantom claim!
        cli.query("INSERT INTO tab_u VALUES (260, 'e2@x')");
        assert_eq!(
            cli.query("SELECT id, email FROM tab_u ORDER BY id"),
            vec![
                vec![Some("10".into()), Some("e1@x".into())],
                vec![Some("250".into()), Some("e3@x".into())],
                vec![Some("260".into()), Some("e2@x".into())],
            ]
        );

        // Direct check of `UniqueKeyOp::ReleaseIfOwner` owner guard.
        let hub = Arc::clone(cluster.daemon(gateway_idx).remote_pg_hub().unwrap());
        let home_lead_node = NodeId(u64::try_from(home_leader + 1).unwrap());
        let until = Instant::now() + Duration::from_secs(10);
        let send_uk = |op: UniqueKeyOp| {
            hub.send_idempotent_sync(
                home_lead_node,
                RemotePgRequest {
                    txn_id: hub.next_txn_id(),
                    req_id: 1,
                    database: db_name.to_owned(),
                    group: home,
                    role: PG_USER.to_owned(),
                    superuser: true,
                    time_zone: "UTC".to_owned(),
                    route_fences: Vec::new(),
                    kind: RemoteReqKind::UniqueKeyControl { op },
                },
                until,
            )
            .unwrap()
        };
        let _ = send_uk(UniqueKeyOp::EnsureTable);
        let _ = send_uk(UniqueKeyOp::Claim {
            index_key: "b11_guard:idx".to_owned(),
            constraint_name: "idx".to_owned(),
            ukey_hex: "deadbeef".to_owned(),
            key_slot: 0,
            owner_pk: "pk-owner-A".to_owned(),
        });
        // Wrong owner must NOT delete the claim.
        let _ = send_uk(UniqueKeyOp::ReleaseIfOwner {
            index_key: "b11_guard:idx".to_owned(),
            ukey_hex: "deadbeef".to_owned(),
            owner_pk: "pk-owner-WRONG".to_owned(),
        });
        assert!(matches!(
            send_uk(UniqueKeyOp::Probe {
                index_key: "b11_guard:idx".to_owned(),
                ukey_hex: "deadbeef".to_owned(),
            }),
            RemotePgReply::UniqueProbeResult { exists: true }
        ));
        // Matching owner MUST delete the claim.
        let _ = send_uk(UniqueKeyOp::ReleaseIfOwner {
            index_key: "b11_guard:idx".to_owned(),
            ukey_hex: "deadbeef".to_owned(),
            owner_pk: "pk-owner-A".to_owned(),
        });
        assert!(matches!(
            send_uk(UniqueKeyOp::Probe {
                index_key: "b11_guard:idx".to_owned(),
                ukey_hex: "deadbeef".to_owned(),
            }),
            RemotePgReply::UniqueProbeResult { exists: false }
        ));

        // S2: Sequence cache invalidation broadcast propagates peer failure (never silently drops).
        let victim = (gateway_idx + 1) % 3;
        cluster.stop_node(victim);
        let err = hub.broadcast_invalidate_sequence_cache(
            db_name,
            home,
            Some("s2_seq"),
            1,
            Instant::now() + Duration::from_millis(600),
        );
        assert!(
            err.is_err(),
            "broadcast_invalidate_sequence_cache must fail when a peer cannot acknowledge"
        );
    }
}
