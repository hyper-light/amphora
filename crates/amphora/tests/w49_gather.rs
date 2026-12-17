//! W49-4 end-to-end distributed read & differential split-vs-unsplit wire oracle tests
//! (`AC-T1.14.5` / `T-T1.14.5`):
//!
//! 1. `w49_4_split_and_unsplit_answer_alike`:
//!    Runs identical SQL queries over real TCP SCRAM-SHA-256 PostgreSQL wire against BOTH an
//!    unsplit 1-range database and a 3-range split database hosted on the same 3-node replicated
//!    cluster with skewed shard row counts (`1 / 40 / 5`), proving exact parity for:
//!    - Targeted `IN (...)` & `= ANY(ARRAY[...])` & Extended `= ANY($1)` pruning (`last_shard_count < 3`)
//!    - Exact partial/final aggregates: `COUNT(*)`, `COUNT(col)`, `SUM`, `MIN`, `MAX`, and exact
//!      PG 19 `NUMERIC` `AVG` via `(SUM, COUNT)` pairs (proving skew divergence from avg-of-avgs!)
//!    - Global `COUNT(DISTINCT)` & `SELECT DISTINCT` across shards with cross-shard duplicates & NULLs
//!    - `GROUP BY` + `HAVING` (including predicates false per shard and true globally)
//!    - `ORDER BY` (multi-column, `ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`, positional `ORDER BY 1`,
//!      alias ordering) + `LIMIT` + `OFFSET`
//!    - Extended-protocol portal suspend/resume (`Parse` + `Bind` + `Describe` + repeated
//!      `Execute(portal, max_rows = k)` with `PortalSuspended` `b's'` frames and clean `Close`)
//!    - Secondary-index predicate scatter-gather (`WHERE bid = ...`, `WHERE bid BETWEEN ...`)
//!    - `KeyMap::Local` table scans (`pgbench_history` across home + `local_holders`)
//!    - Distributed `INNER JOIN` & `LEFT JOIN`: BOTH colocated pushdown (`colocated_joins_total`)
//!      and coordinator hash/lookup join (`coordinator_joins_total`) with NULL padding
//!    - Fail-closed PG SQLSTATE `0A000` on unsupported multi-group shapes (`FOR UPDATE`, window
//!      functions, `UNION ALL`, `WITH` CTEs, subqueries).
//! 2. `w49_4_mid_transaction_newly_touched_group_snapshot_is_consistent`:
//!    Proves `REPEATABLE READ` and `SERIALIZABLE` cross-group read snapshot timestamp enforcement
//!    (`40001` on concurrent commits `t1 > t0` to untouched groups across both single-group and
//!    gather reads, positive control when untouched groups are unmodified, plus W49-3 paused
//!    staged-intent invisibility preserved during gather reads).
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
mod w49_gather_tests {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::postgres::catalog::{DatabaseState, KeyMap, KeyType, TableRanges};
    use amphora::postgres::gather::div_i128_pg_numeric;
    use amphora::postgres::host::{commit_catalog_update, install_range_fence_sync};
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::ranges::signed_to_pos;
    use amphora::postgres::remote::{
        GatherMetricsSnapshot, RemoteIsolation, RemotePgReply, RemotePgRequest, RemoteReqKind,
        RemoteStmt, decode_wire_select_result,
    };
    use amphora::postgres::scram;
    use amphora::replication::{
        PgAnchorStatus, PgIntentOutcome, PgIntentParticipantState, PgIntentPriority, PgIntentTxnId,
        RangeFenceOp, RouteFence,
    };
    use amphora::reshard::directory::{Change, Directory, Proposal};
    use amphora::reshard::{GroupId, NodeId};
    use amphora::serve;
    use amphora_api::replication::Durability;
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w49-4-gather-secret-19";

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

    #[derive(Debug, PartialEq, Eq)]
    struct PortalChunk {
        rows: Vec<Vec<Option<String>>>,
        suspended: bool,
        command_tag: Option<String>,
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
            let client_nonce = "w494gathernonce0123456";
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

        fn extended_query(
            &mut self,
            sql: &str,
            param_oids: &[u32],
            params: &[Option<&str>],
        ) -> Result<Vec<Vec<Option<String>>>, (String, String)> {
            let mut wire = Vec::new();
            // Parse unnamed statement
            let mut parse = Vec::new();
            parse.push(0);
            parse.extend_from_slice(sql.as_bytes());
            parse.push(0);
            parse.extend_from_slice(&u16::try_from(param_oids.len()).unwrap().to_be_bytes());
            for &oid in param_oids {
                parse.extend_from_slice(&oid.to_be_bytes());
            }
            wire.extend_from_slice(&frontend(b'P', &parse));

            // Bind unnamed portal
            let mut bind = Vec::new();
            bind.push(0);
            bind.push(0);
            bind.extend_from_slice(&0u16.to_be_bytes()); // text param formats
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
            bind.extend_from_slice(&0u16.to_be_bytes()); // text result formats
            wire.extend_from_slice(&frontend(b'B', &bind));

            // Execute all rows
            let mut exec = Vec::new();
            exec.push(0);
            exec.extend_from_slice(&0i32.to_be_bytes());
            wire.extend_from_slice(&frontend(b'E', &exec));

            // Sync
            wire.extend_from_slice(&frontend(b'S', &[]));
            self.send(&wire);

            let mut rows = Vec::new();
            let mut err: Option<(String, String)> = None;
            loop {
                let (tag, body) = self.recv();
                match tag {
                    b'D' => rows.push(decode_data_row(&body)),
                    b'E' => err = Some((sqlstate(&body), error_message(&body))),
                    b'Z' => break,
                    _ => {}
                }
            }
            match err {
                Some(e) => Err(e),
                None => Ok(rows),
            }
        }

        /// Runs `Parse` + `Bind` + `Describe(Portal)` + repeated `Execute(portal, max_rows)` with
        /// `Flush` between chunks inside the caller's open transaction, returning every chunk and
        /// closing the portal cleanly before `Sync`.
        fn extended_portal_stream(
            &mut self,
            stmt_name: &str,
            portal_name: &str,
            sql: &str,
            param_oids: &[u32],
            params: &[Option<&str>],
            max_rows: i32,
        ) -> Vec<PortalChunk> {
            let mut wire = Vec::new();
            let mut parse = Vec::new();
            parse.extend_from_slice(stmt_name.as_bytes());
            parse.push(0);
            parse.extend_from_slice(sql.as_bytes());
            parse.push(0);
            parse.extend_from_slice(&u16::try_from(param_oids.len()).unwrap().to_be_bytes());
            for &oid in param_oids {
                parse.extend_from_slice(&oid.to_be_bytes());
            }
            wire.extend_from_slice(&frontend(b'P', &parse));

            let mut bind = Vec::new();
            bind.extend_from_slice(portal_name.as_bytes());
            bind.push(0);
            bind.extend_from_slice(stmt_name.as_bytes());
            bind.push(0);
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

            let mut desc = vec![b'P'];
            desc.extend_from_slice(portal_name.as_bytes());
            desc.push(0);
            wire.extend_from_slice(&frontend(b'D', &desc));
            wire.extend_from_slice(&frontend(b'H', &[]));
            self.send(&wire);

            // Read ParseComplete + BindComplete + RowDescription (or NoData).
            let (t1, _) = self.recv();
            assert_eq!(t1, b'1', "expected ParseComplete");
            let (t2, _) = self.recv();
            assert_eq!(t2, b'2', "expected BindComplete");
            let (t3, _) = self.recv();
            assert!(
                t3 == b'T' || t3 == b'n',
                "expected RowDescription or NoData, got {t3}"
            );

            let mut chunks = Vec::new();
            loop {
                let mut exec = Vec::new();
                exec.extend_from_slice(portal_name.as_bytes());
                exec.push(0);
                exec.extend_from_slice(&max_rows.to_be_bytes());
                let mut batch = frontend(b'E', &exec);
                batch.extend_from_slice(&frontend(b'H', &[]));
                self.send(&batch);

                let mut rows = Vec::new();
                loop {
                    let (tag, body) = self.recv();
                    match tag {
                        b'D' => rows.push(decode_data_row(&body)),
                        b's' => {
                            chunks.push(PortalChunk {
                                rows,
                                suspended: true,
                                command_tag: None,
                            });
                            break;
                        }
                        b'C' => {
                            let s = String::from_utf8_lossy(body.trim_ascii_end())
                                .trim_end_matches('\0')
                                .to_owned();
                            chunks.push(PortalChunk {
                                rows,
                                suspended: false,
                                command_tag: Some(s),
                            });
                            // Close portal + statement + Sync cleanly.
                            let mut close_p = vec![b'P'];
                            close_p.extend_from_slice(portal_name.as_bytes());
                            close_p.push(0);
                            let mut close_s = vec![b'S'];
                            close_s.extend_from_slice(stmt_name.as_bytes());
                            close_s.push(0);
                            let mut fin = frontend(b'C', &close_p);
                            fin.extend_from_slice(&frontend(b'C', &close_s));
                            fin.extend_from_slice(&frontend(b'S', &[]));
                            self.send(&fin);
                            loop {
                                let (ft, _) = self.recv();
                                if ft == b'Z' {
                                    return chunks;
                                }
                            }
                        }
                        b'E' => {
                            let code = sqlstate(&body);
                            let msg = error_message(&body);
                            panic!("portal Execute failed with {code}: {msg}");
                        }
                        other => panic!("unexpected wire tag during portal Execute: {other}"),
                    }
                }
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
            let secret = b"w49-4-gather-cluster-secret-01234567".to_vec();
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

        fn gather_metrics(&self, idx: usize) -> GatherMetricsSnapshot {
            self.daemon(idx).remote_pg_hub().unwrap().gather_metrics()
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
                std::thread::park_timeout(Duration::from_millis(25));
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
                std::thread::park_timeout(Duration::from_millis(25));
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

        fn stage_invisible_intent(
            &self,
            database: &str,
            group: GroupId,
            sql: &str,
            route_fences: Vec<RouteFence>,
            pg_txn: PgIntentTxnId,
            anchor_group: GroupId,
        ) {
            let leader_idx = self.wait_group_ready(group, None);
            let gateway_idx = self.pick_live_gateway(leader_idx);
            let hub = self.daemon(gateway_idx).remote_pg_hub().unwrap();
            let peer = NodeId(u64::try_from(leader_idx + 1).unwrap());
            let until = Instant::now() + Duration::from_secs(25);
            let txn_id = hub.next_txn_id();
            let begin_req = RemotePgRequest {
                txn_id,
                req_id: 1,
                database: database.to_owned(),
                group,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: route_fences.clone(),
                kind: RemoteReqKind::BeginAndExec {
                    stmt: RemoteStmt::Simple {
                        sql: sql.to_owned(),
                    },
                    isolation: RemoteIsolation::ReadCommitted,
                    read_only: false,
                },
            };
            let begin_reply = hub.send_idempotent_sync(peer, begin_req, until).unwrap();
            assert!(
                matches!(begin_reply, RemotePgReply::Wire { ref bytes, .. } if decode_wire_select_result(bytes).is_ok()),
                "BeginAndExec failed: {begin_reply:?}"
            );
            let stage_req = RemotePgRequest {
                txn_id,
                req_id: 2,
                database: database.to_owned(),
                group,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences,
                kind: RemoteReqKind::StageIntent {
                    pg_txn,
                    anchor_group,
                    priority: PgIntentPriority {
                        begin_hlc: hub.next_commit_ts(),
                        txn: pg_txn,
                    },
                    commit_ts: hub.next_commit_ts(),
                    staging_participants: None,
                    validate_reads: false,
                },
            };
            let stage_reply = hub.send_idempotent_sync(peer, stage_req, until).unwrap();
            assert!(
                matches!(stage_reply, RemotePgReply::IntentStaged { .. }),
                "StageIntent failed: {stage_reply:?}"
            );
        }
    }

    impl Drop for ThreeNodeCluster {
        fn drop(&mut self) {
            for idx in 0..3 {
                self.stop_node(idx);
            }
        }
    }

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

    const ACCOUNTS_DDL: &str = "CREATE TABLE pgbench_accounts (aid int NOT NULL, bid int NOT NULL, abalance int NOT NULL, filler text, PRIMARY KEY (aid))";
    const ACCOUNTS_IDX_DDL: &str = "CREATE INDEX idx_accounts_bid ON pgbench_accounts (bid)";
    const META_DDL: &str =
        "CREATE TABLE account_meta (aid int NOT NULL, tag text, score int, PRIMARY KEY (aid))";
    const BRANCHES_DDL: &str = "CREATE TABLE pgbench_branches (bid int NOT NULL, bbalance int NOT NULL, bname text NOT NULL, PRIMARY KEY (bid))";
    const HISTORY_DDL: &str =
        "CREATE TABLE pgbench_history (tid int, bid int, aid int, delta int, filler text)";

    fn table_oid(client: &mut PgTcpClient, relname: &str) -> u32 {
        let rows = client.query(&format!(
            "SELECT oid FROM pg_class WHERE relname = '{relname}'"
        ));
        rows[0][0].as_ref().unwrap().parse().unwrap()
    }

    /// Populates identical skewed data into a database (`unsplit_db` or `split_db`):
    /// - Shard 1 (`aid < 1000`): 1 account (`aid = 10`, `bid = 1`, `abalance = 1000`)
    /// - Shard 2 (`1000 <= aid < 50000`): 40 accounts (`aid = 1001..=1040`), skewed balances,
    ///   cross-shard duplicates, NULL `filler`s
    /// - Shard 3 (`aid >= 50000`): 5 accounts (`aid = 50001..=50005`), including `bid = 4`
    ///   (unmatched in `pgbench_branches`) and cross-shard duplicate `abalance` values
    /// - `account_meta` colocated across all 3 shards with partial match coverage (for `LEFT JOIN`)
    /// - `pgbench_branches` unsplit with `bid = 1, 2, 3`
    /// - `pgbench_history` (`KeyMap::Local`) written inside transactions targeting each of the 3
    ///   shards so rows physically live on home + both `local_holders` in `split_db`.
    fn populate_fixture(client: &mut PgTcpClient) {
        // Branches (unsplit, bid = 1..=3; bid = 4 intentionally absent for LEFT JOIN NULL-padding).
        client.query("INSERT INTO pgbench_branches (bid, bbalance, bname) VALUES (1, 100, 'west')");
        client.query("INSERT INTO pgbench_branches (bid, bbalance, bname) VALUES (2, 200, 'east')");
        client
            .query("INSERT INTO pgbench_branches (bid, bbalance, bname) VALUES (3, 300, 'north')");

        // Shard 1 (1 row: aid = 10) -> high balance so shard-1 mean is 1000!
        client.query(
            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES (10, 1, 1000, 'alpha')",
        );
        client.query("INSERT INTO account_meta (aid, tag, score) VALUES (10, 'vip', 90)");

        // Shard 2 (40 rows: aid = 1001..=1040) -> small balances (5..45) creating strong skew!
        for i in 1..=40i32 {
            let aid = 1000 + i;
            let bid = (i % 3) + 1; // 1, 2, 3
            // Deterministic balances with cross-shard duplicates (10, 20, 30, 1000 on aid=1040).
            let abalance = if i == 40 { 1000 } else { (i % 5) * 10 - 5 };
            let filler_sql = match i % 4 {
                0 => "NULL".to_owned(),
                1 => "'alpha'".to_owned(),
                2 => "'beta'".to_owned(),
                _ => "'gamma'".to_owned(),
            };
            client.query(&format!(
                "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ({aid}, {bid}, {abalance}, {filler_sql})"
            ));
            if i % 3 == 1 {
                let tag = if i % 2 == 0 { "'std'" } else { "'pro'" };
                let score = i * 2;
                client.query(&format!(
                    "INSERT INTO account_meta (aid, tag, score) VALUES ({aid}, {tag}, {score})"
                ));
            }
        }

        // Shard 3 (5 rows: aid = 50001..=50005) -> moderate balances & bid = 4 unmatched branch.
        let shard3 = [
            (50001, 1, 15, "'alpha'"),
            (50002, 2, 25, "NULL"),
            (50003, 4, 35, "'delta'"),
            (50004, 4, 1000, "'beta'"), // duplicates abalance = 1000 across all 3 shards!
            (50005, 1, -5, "'gamma'"),  // duplicates abalance = -5 from shard 2!
        ];
        for (aid, bid, abalance, filler) in shard3 {
            client.query(&format!(
                "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ({aid}, {bid}, {abalance}, {filler})"
            ));
        }
        client.query("INSERT INTO account_meta (aid, tag, score) VALUES (50001, 'vip', 75)");
        client.query("INSERT INTO account_meta (aid, tag, score) VALUES (50003, 'edge', 50)");

        // `KeyMap::Local` history rows written inside transactions pinned to Shard 1, Shard 2, Shard 3!
        let history_batches = [
            (10, 1, 101, 50, "'h1'"),
            (10, 1, 102, 20, "'h2'"),
            (1001, 2, 201, 50, "'h3'"), // duplicates delta = 50 across shards!
            (1002, 2, 202, -10, "NULL"),
            (50001, 1, 301, 75, "'h4'"),
            (50003, 3, 302, 50, "'h5'"), // duplicates delta = 50 across all 3 shards!
        ];
        for (pin_aid, bid, tid, delta, filler) in history_batches {
            client.query("BEGIN");
            // Touch `pin_aid` so the txn pins to that shard's range group before `KeyMap::Local` INSERT.
            let _ = client.query(&format!(
                "SELECT aid FROM pgbench_accounts WHERE aid = {pin_aid}"
            ));
            client.query(&format!(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, filler) VALUES ({tid}, {bid}, {pin_aid}, {delta}, {filler})"
            ));
            client.query("COMMIT");
        }
    }

    fn assert_same_query(unsplit: &mut PgTcpClient, split: &mut PgTcpClient, sql: &str) {
        let u = unsplit.query(sql);
        let s = split.query(sql);
        assert_eq!(
            s, u,
            "split vs unsplit divergence on SQL:\n  {sql}\nsplit  = {s:?}\nunsplit = {u:?}"
        );
    }

    fn assert_same_offset_query(
        unsplit: &mut PgTcpClient,
        split: &mut PgTcpClient,
        unsplit_full_sql: &str,
        split_offset_sql: &str,
        offset: usize,
        limit: Option<usize>,
    ) {
        let full = unsplit.query(unsplit_full_sql);
        let expected: Vec<Vec<Option<String>>> = match limit {
            Some(lim) => full.into_iter().skip(offset).take(lim).collect(),
            None => full.into_iter().skip(offset).collect(),
        };
        let actual = split.query(split_offset_sql);
        assert_eq!(
            actual, expected,
            "split OFFSET divergence on SQL:\n  {split_offset_sql}\nactual   = {actual:?}\nexpected = {expected:?}"
        );
    }

    #[test]
    fn w49_4_split_and_unsplit_answer_alike() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE split_db");
        cluster.wait_db_ready("split_db");

        // Setup unsplit oracle on the cluster's 1-range `postgres` database (`range_epoch == 0`).
        let mut u_client = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        u_client.query(ACCOUNTS_DDL);
        u_client.query(ACCOUNTS_IDX_DDL);
        u_client.query(META_DDL);
        u_client.query(BRANCHES_DDL);
        u_client.query(HISTORY_DDL);
        populate_fixture(&mut u_client);

        // Setup split_db (3 ranges across all 3 nodes with colocated `pgbench_accounts` & `account_meta`).
        let split_home = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("split_db")
            .unwrap()
            .home;
        let split_home_leader = cluster.wait_group_ready(split_home, None);
        let mut s_setup =
            PgTcpClient::connect(cluster.pg_port(split_home_leader), "split_db").unwrap();
        s_setup.query(ACCOUNTS_DDL);
        s_setup.query(ACCOUNTS_IDX_DDL);
        s_setup.query(META_DDL);
        s_setup.query(BRANCHES_DDL);
        s_setup.query(HISTORY_DDL);
        let accounts_oid = table_oid(&mut s_setup, "pgbench_accounts");
        let meta_oid = table_oid(&mut s_setup, "account_meta");

        let home_node_id = NodeId(u64::try_from(split_home_leader + 1).unwrap());
        let other_nodes: Vec<NodeId> = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .filter(|&n| n != home_node_id)
            .collect();
        let (_home, acct_tr, acct_groups) = install_ordered_splits(
            &cluster,
            "split_db",
            accounts_oid,
            &[(1000, other_nodes[0]), (50000, other_nodes[1])],
        );
        let (_home2, meta_tr, meta_groups) = install_ordered_splits(
            &cluster,
            "split_db",
            meta_oid,
            &[(1015, other_nodes[1]), (40000, other_nodes[0])],
        );
        // Replicate table & index DDL onto the non-home range groups before installing fences.
        for &g in &acct_groups[1..] {
            cluster.exec_on_group_leader("split_db", g, ACCOUNTS_DDL);
            cluster.exec_on_group_leader("split_db", g, ACCOUNTS_IDX_DDL);
            cluster.exec_on_group_leader("split_db", g, HISTORY_DDL);
        }
        for &g in &meta_groups[1..] {
            cluster.exec_on_group_leader("split_db", g, META_DDL);
            cluster.exec_on_group_leader("split_db", g, HISTORY_DDL);
        }
        install_table_fences(&cluster, accounts_oid, &acct_tr, &acct_groups);
        install_table_fences(&cluster, meta_oid, &meta_tr, &meta_groups);

        // Connect split client through a non-home follower gateway to exercise cross-node gather!
        let split_gw = cluster.pick_live_gateway(split_home_leader);
        let mut s_client = PgTcpClient::connect(cluster.pg_port(split_gw), "split_db").unwrap();
        populate_fixture(&mut s_client);

        // 1. Targeted `IN (...)` & `= ANY(...)` pruning (Simple + Extended `= ANY($1)`).
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, abalance FROM pgbench_accounts WHERE aid IN (10, 50001) ORDER BY aid",
        );
        let m1 = cluster.gather_metrics(split_gw);
        assert_eq!(
            m1.last_shard_count, 2,
            "IN (10, 50001) must prune to 2 of 3 shards, got {m1:?}"
        );

        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, abalance FROM pgbench_accounts WHERE aid = ANY(ARRAY[10, 50002]) ORDER BY aid",
        );
        let m2 = cluster.gather_metrics(split_gw);
        assert_eq!(
            m2.last_shard_count, 2,
            "= ANY(ARRAY[10, 50002]) must prune to 2 of 3 shards, got {m2:?}"
        );

        // Extended protocol `= ANY($1)` with int4[] (OID 1007).
        let ext_sql = "SELECT aid, abalance FROM pgbench_accounts WHERE aid = ANY($1) ORDER BY aid";
        let ext_u = u_client
            .extended_query(ext_sql, &[1007], &[Some("{10,50003}")])
            .unwrap();
        let ext_s = s_client
            .extended_query(ext_sql, &[1007], &[Some("{10,50003}")])
            .unwrap();
        assert_eq!(ext_s, ext_u, "Extended = ANY($1) must match unsplit");
        let m3 = cluster.gather_metrics(split_gw);
        assert_eq!(
            m3.last_shard_count, 2,
            "Extended = ANY($1) must prune to 2 of 3 shards, got {m3:?}"
        );

        // Single-group `IN (1001, 1002)` must stay on single-group path (0 gather increment).
        let before_single = cluster.gather_metrics(split_gw).queries_total;
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, abalance FROM pgbench_accounts WHERE aid IN (1001, 1002) ORDER BY aid",
        );
        assert_eq!(
            cluster.gather_metrics(split_gw).queries_total,
            before_single,
            "single-shard IN must stay on single-group path without gather fan-out"
        );

        // 2. Partial/final aggregates including skewed `AVG` (`1 / 40 / 5` shards).
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT COUNT(*), COUNT(filler), SUM(abalance), MIN(abalance), MAX(abalance) FROM pgbench_accounts",
        );

        // Exact PG 19 `AVG` verified against unsplit's exact `(SUM, COUNT)` decimal division!
        let sum_cnt_u =
            u_client.query("SELECT SUM(abalance), COUNT(abalance) FROM pgbench_accounts");
        let total_sum: i128 = sum_cnt_u[0][0].as_ref().unwrap().parse().unwrap();
        let total_cnt: i128 = sum_cnt_u[0][1].as_ref().unwrap().parse().unwrap();
        let expected_avg = div_i128_pg_numeric(total_sum, total_cnt).unwrap();
        let split_avg_rows = s_client.query("SELECT AVG(abalance) FROM pgbench_accounts");
        assert_eq!(
            split_avg_rows[0][0].as_deref(),
            Some(expected_avg.as_str()),
            "skewed AVG must compute exact (SUM/COUNT) PG NUMERIC"
        );
        // Explicitly prove exact AVG diverges dramatically from naive average-of-averages (~420 vs ~99)!
        let exact_f: f64 = expected_avg.parse().unwrap();
        assert!(
            exact_f < 150.0,
            "exact weighted AVG on skewed 1/40/5 shards should be < 150, got {exact_f}"
        );

        // Grouped `AVG` + `COUNT` + `SUM` + `MIN` + `MAX` across all 4 `bid` groups.
        let grp_u = u_client.query(
            "SELECT bid, COUNT(*), SUM(abalance), COUNT(abalance), MIN(abalance), MAX(abalance) FROM pgbench_accounts GROUP BY bid ORDER BY bid",
        );
        let grp_s = s_client.query(
            "SELECT bid, COUNT(*), SUM(abalance), AVG(abalance), MIN(abalance), MAX(abalance) FROM pgbench_accounts GROUP BY bid ORDER BY bid",
        );
        assert_eq!(grp_s.len(), grp_u.len());
        for (sr, ur) in grp_s.iter().zip(grp_u.iter()) {
            assert_eq!(sr[0], ur[0], "GROUP BY bid mismatch");
            assert_eq!(sr[1], ur[1], "GROUP BY COUNT(*) mismatch");
            assert_eq!(sr[2], ur[2], "GROUP BY SUM mismatch");
            let g_sum: i128 = ur[2].as_ref().unwrap().parse().unwrap();
            let g_cnt: i128 = ur[3].as_ref().unwrap().parse().unwrap();
            let g_avg = div_i128_pg_numeric(g_sum, g_cnt).unwrap();
            assert_eq!(
                sr[3].as_deref(),
                Some(g_avg.as_str()),
                "GROUP BY AVG mismatch"
            );
            assert_eq!(sr[4], ur[4], "GROUP BY MIN mismatch");
            assert_eq!(sr[5], ur[5], "GROUP BY MAX mismatch");
        }

        // 3. Global `COUNT(DISTINCT)` & `SELECT DISTINCT` (with cross-shard duplicates & NULLs).
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT COUNT(DISTINCT abalance), COUNT(DISTINCT filler) FROM pgbench_accounts",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT bid, COUNT(DISTINCT abalance) FROM pgbench_accounts GROUP BY bid ORDER BY bid",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT DISTINCT bid FROM pgbench_accounts ORDER BY bid",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT DISTINCT filler FROM pgbench_accounts ORDER BY filler ASC",
        );

        // 4. `GROUP BY` + `HAVING` (evaluated on FINAL merged group aggregates!).
        // For bid = 2, Shard 1 has 0, Shard 2 has sum ~195, Shard 3 has 25 -> combined ~220 > 200!
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT bid, COUNT(*), SUM(abalance) FROM pgbench_accounts GROUP BY bid HAVING SUM(abalance) > 200 ORDER BY bid",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT bid, COUNT(*) FROM pgbench_accounts GROUP BY bid HAVING COUNT(*) >= 14 ORDER BY bid",
        );

        // 5. `ORDER BY` + `LIMIT` + `OFFSET` (ASC/DESC, NULL ordering, positional, alias).
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, bid, abalance FROM pgbench_accounts ORDER BY aid DESC LIMIT 9",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT DISTINCT filler FROM pgbench_accounts ORDER BY filler DESC",
        );
        assert_same_offset_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, abalance FROM pgbench_accounts ORDER BY 1 DESC",
            "SELECT aid, abalance FROM pgbench_accounts ORDER BY 1 DESC LIMIT 6 OFFSET 5",
            5,
            Some(6),
        );
        assert_same_offset_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid AS acct_id, abalance FROM pgbench_accounts ORDER BY acct_id ASC",
            "SELECT aid AS acct_id, abalance FROM pgbench_accounts ORDER BY acct_id ASC LIMIT 7 OFFSET 4",
            4,
            Some(7),
        );

        // 6. Extended-protocol portal resume (`Bind` + repeated `Execute(portal, max_rows = 4)`).
        let portal_sql =
            "SELECT aid, bid, abalance FROM pgbench_accounts ORDER BY aid DESC LIMIT 11";
        u_client.query("BEGIN");
        let u_chunks = u_client.extended_portal_stream("s_u", "p_u", portal_sql, &[], &[], 4);
        u_client.query("COMMIT");

        s_client.query("BEGIN");
        let s_chunks = s_client.extended_portal_stream("s_s", "p_s", portal_sql, &[], &[], 4);
        s_client.query("COMMIT");

        assert_eq!(
            s_chunks.len(),
            3,
            "11 rows / max_rows=4 must yield 3 chunks"
        );
        assert!(s_chunks[0].suspended && s_chunks[0].rows.len() == 4);
        assert!(s_chunks[1].suspended && s_chunks[1].rows.len() == 4);
        assert!(!s_chunks[2].suspended && s_chunks[2].rows.len() == 3);
        assert_eq!(s_chunks[2].command_tag.as_deref(), Some("SELECT 3"));
        assert_eq!(
            s_chunks, u_chunks,
            "Extended portal resume chunks must match unsplit chunk-for-chunk"
        );

        // 7. Secondary-index predicate scatter-gather (`idx_accounts_bid`).
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, bid, abalance FROM pgbench_accounts WHERE bid = 1 ORDER BY aid",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT aid, bid, abalance FROM pgbench_accounts WHERE bid BETWEEN 2 AND 4 ORDER BY aid",
        );

        // 8. `KeyMap::Local` table scans (`pgbench_history` across home + `local_holders`).
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT COUNT(*), SUM(delta), MIN(delta), MAX(delta) FROM pgbench_history",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT bid, COUNT(*), SUM(delta), COUNT(DISTINCT delta) FROM pgbench_history GROUP BY bid ORDER BY bid",
        );
        assert_same_offset_query(
            &mut u_client,
            &mut s_client,
            "SELECT tid, aid, delta FROM pgbench_history ORDER BY tid DESC",
            "SELECT tid, aid, delta FROM pgbench_history ORDER BY tid DESC LIMIT 4 OFFSET 1",
            1,
            Some(4),
        );

        // 9. Distributed JOINs: colocated pushdown + batched PK lookup + broadcast-small JOINs!
        // 9a. Colocated equi-join pushdown (identical spans on `pgbench_accounts` self-join on PK).
        let before_coloc = cluster.gather_metrics(split_gw).colocated_joins_total;
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT a1.aid, a1.abalance, a2.filler FROM pgbench_accounts a1 JOIN pgbench_accounts a2 ON a1.aid = a2.aid WHERE a1.aid IN (10, 1001, 50001) ORDER BY a1.aid",
        );
        assert_eq!(
            cluster.gather_metrics(split_gw).colocated_joins_total,
            before_coloc + 1,
            "colocated equi-join on identical split spans must push down as colocated join"
        );

        // 9b. Independently split two-table join (batched PK lookup CoordinatorJoin, INNER & LEFT).
        let before_coord = cluster.gather_metrics(split_gw).coordinator_joins_total;
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT a.aid, a.abalance, m.tag, m.score FROM pgbench_accounts a JOIN account_meta m ON a.aid = m.aid ORDER BY a.aid",
        );
        assert_eq!(
            cluster.gather_metrics(split_gw).coordinator_joins_total,
            before_coord + 1,
            "differently-split join must execute through coordinator join"
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT a.aid, m.tag FROM pgbench_accounts a LEFT JOIN account_meta m ON a.aid = m.aid WHERE a.aid IN (10, 1001, 1002, 50001, 50005) ORDER BY a.aid",
        );

        // 9c. Split x unsplit broadcast-small CoordinatorJoin (INNER, LEFT with unmatched bid=4, GROUP BY).
        let before_coord2 = cluster.gather_metrics(split_gw).coordinator_joins_total;
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT a.aid, a.bid, a.abalance, b.bbalance, b.bname FROM pgbench_accounts a JOIN pgbench_branches b ON a.bid = b.bid ORDER BY a.aid",
        );
        assert_eq!(
            cluster.gather_metrics(split_gw).coordinator_joins_total,
            before_coord2 + 1,
            "split x unsplit join must execute through coordinator join"
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT a.aid, a.bid, b.bname FROM pgbench_accounts a LEFT JOIN pgbench_branches b ON a.bid = b.bid ORDER BY a.aid",
        );
        assert_same_query(
            &mut u_client,
            &mut s_client,
            "SELECT b.bname, COUNT(*), SUM(a.abalance) FROM pgbench_accounts a JOIN pgbench_branches b ON a.bid = b.bid GROUP BY b.bname ORDER BY b.bname",
        );

        // 10. Clean `0A000` refusal on unsupported multi-group shapes.
        let unsupported_queries = [
            "SELECT aid FROM pgbench_accounts FOR UPDATE",
            "SELECT aid, ROW_NUMBER() OVER (ORDER BY aid) FROM pgbench_accounts",
            "SELECT aid FROM pgbench_accounts UNION ALL SELECT aid FROM pgbench_accounts",
            "WITH cte AS (SELECT aid FROM pgbench_accounts) SELECT aid FROM cte",
            "SELECT aid FROM pgbench_accounts WHERE bid IN (SELECT bid FROM pgbench_branches)",
        ];
        for sql in unsupported_queries {
            let err = s_client
                .query_result(sql)
                .expect_err(&format!("expected 0A000 on unsupported `{sql}`"));
            assert_eq!(
                err.0, "0A000",
                "expected SQLSTATE 0A000 on `{sql}`, got {err:?}"
            );
        }
    }

    #[test]
    fn w49_4_mid_transaction_newly_touched_group_snapshot_is_consistent() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE snap_db");
        cluster.wait_db_ready("snap_db");

        let home = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("snap_db")
            .unwrap()
            .home;
        let home_leader = cluster.wait_group_ready(home, None);
        let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader), "snap_db").unwrap();
        setup.query(ACCOUNTS_DDL);
        let accounts_oid = table_oid(&mut setup, "pgbench_accounts");

        let home_node = NodeId(u64::try_from(home_leader + 1).unwrap());
        let others: Vec<NodeId> = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .filter(|&n| n != home_node)
            .collect();
        let (_home, tr, groups) = install_ordered_splits(
            &cluster,
            "snap_db",
            accounts_oid,
            &[(1000, others[0]), (50000, others[1])],
        );
        for &g in &groups[1..] {
            cluster.exec_on_group_leader("snap_db", g, ACCOUNTS_DDL);
        }
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        let gw = cluster.pick_live_gateway(home_leader);
        let mut s1 = PgTcpClient::connect(cluster.pg_port(gw), "snap_db").unwrap();
        let mut s2 = PgTcpClient::connect(cluster.pg_port(home_leader), "snap_db").unwrap();

        s1.query(
            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES (10, 1, 100, 'g1')",
        );
        s1.query(
            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES (1001, 2, 200, 'g2')",
        );
        s1.query("INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES (50001, 3, 300, 'g3')");

        // Case 1: REPEATABLE READ starts on Group 1 (t0); concurrent s2 commits on untouched Group 3
        // (t1 > t0); s1 reads Group 3 single-group -> MUST fail closed with 40001 (NEVER leak 9999!).
        s1.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 10"),
            vec![vec![Some("100".to_owned())]]
        );
        s2.query("UPDATE pgbench_accounts SET abalance = 9999 WHERE aid = 50001");
        let err1 = s1
            .query_result("SELECT abalance FROM pgbench_accounts WHERE aid = 50001")
            .expect_err("newly touched group committed after t0 MUST refuse 40001");
        assert_eq!(
            err1.0, "40001",
            "expected 40001 on mid-txn single-group read after concurrent commit, got {err1:?}"
        );
        s1.query("ROLLBACK");

        // Case 2: REPEATABLE READ starts on Group 1 (t0); concurrent s2 commits on untouched Group 3
        // (t1 > t0); s1 runs multi-group gather SUM(abalance) -> MUST fail closed with 40001!
        s1.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 10"),
            vec![vec![Some("100".to_owned())]]
        );
        s2.query("UPDATE pgbench_accounts SET abalance = 8888 WHERE aid = 50001");
        let err2 = s1
            .query_result("SELECT SUM(abalance) FROM pgbench_accounts")
            .expect_err("gather read touching group committed after t0 MUST refuse 40001");
        assert_eq!(
            err2.0, "40001",
            "expected 40001 on mid-txn gather read after concurrent commit, got {err2:?}"
        );
        s1.query("ROLLBACK");

        // Case 3: SERIALIZABLE starts with a gather read (t0); concurrent s2 commits on Group 3;
        // s1 then runs a single-group read on Group 3 -> MUST fail closed with 40001!
        s1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(
            s1.query("SELECT COUNT(*) FROM pgbench_accounts"),
            vec![vec![Some("3".to_owned())]]
        );
        s2.query("UPDATE pgbench_accounts SET abalance = 7777 WHERE aid = 50001");
        let err3 = s1
            .query_result("SELECT abalance FROM pgbench_accounts WHERE aid = 50001")
            .expect_err("SERIALIZABLE read after concurrent commit MUST refuse 40001");
        assert_eq!(
            err3.0, "40001",
            "expected 40001 on SERIALIZABLE single-group read after concurrent commit, got {err3:?}"
        );
        s1.query("ROLLBACK");

        // Case 4: Positive control — when no concurrent commit modifies untouched Group 3,
        // REPEATABLE READ reads Group 1, untouched Group 3, and full gather SUM cleanly!
        s1.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 10"),
            vec![vec![Some("100".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 50001"),
            vec![vec![Some("7777".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT SUM(abalance) FROM pgbench_accounts"),
            vec![vec![Some("8077".to_owned())]]
        );
        s1.query("COMMIT");

        // Case 5: W49-3 active-intent visibility barrier preserved during distributed gather reads!
        let g3 = groups[2];
        let g3_fence = vec![RouteFence {
            table_id: accounts_oid,
            span: tr.directory.span_of(g3).unwrap(),
            epoch: tr.epoch,
        }];
        cluster.stage_invisible_intent(
            "snap_db",
            g3,
            "UPDATE pgbench_accounts SET abalance = 424242 WHERE aid = 50001",
            g3_fence,
            PgIntentTxnId {
                coordinator: 99,
                epoch: 1,
                seq: 1,
            },
            groups[0],
        );
        let visible = s1.query("SELECT SUM(abalance), MAX(abalance) FROM pgbench_accounts");
        assert_eq!(
            visible,
            vec![vec![Some("8077".to_owned()), Some("7777".to_owned())]],
            "paused W49-3 staged intent MUST stay invisible to distributed gather reads"
        );
    }

    /// B2 + UNPROVEN #2 (`AC-T1.14.5`): a `REPEATABLE READ` / `SERIALIZABLE` snapshot at `t0`
    /// encountering an undecided cross-group intent with `commit_ts <= t0` across 2 ranges NEVER
    /// fractures (either prevents it below `t0`, materializes uniformly across both ranges, or
    /// refuses `40001`), AND consecutive multi-shard gather reads inside one `REPEATABLE READ` /
    /// `SERIALIZABLE` transaction stay pinned to `t0`.
    #[test]
    fn w49_4b_repeatable_read_snapshot_never_fractures_on_undecided_intent_below_t0() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE b2snap");
        cluster.wait_db_ready("b2snap");

        let home = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("b2snap")
            .unwrap()
            .home;
        let home_leader = cluster.wait_group_ready(home, None);
        let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader), "b2snap").unwrap();
        setup.query(ACCOUNTS_DDL);
        let accounts_oid = table_oid(&mut setup, "pgbench_accounts");

        let home_node = NodeId(u64::try_from(home_leader + 1).unwrap());
        let split_lead = [NodeId(1), NodeId(2), NodeId(3)]
            .into_iter()
            .find(|&n| n != home_node)
            .unwrap();
        let (_home, tr, groups) =
            install_ordered_splits(&cluster, "b2snap", accounts_oid, &[(50_001, split_lead)]);
        let g0 = groups[0];
        let g1 = groups[1];
        cluster.exec_on_group_leader("b2snap", g1, ACCOUNTS_DDL);
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        let gw = cluster.pick_live_gateway(home_leader);
        let mut s1 = PgTcpClient::connect(cluster.pg_port(gw), "b2snap").unwrap();
        let mut s2 = PgTcpClient::connect(cluster.pg_port(home_leader), "b2snap").unwrap();
        s1.query(
            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES (100, 1, 1000, 'a')",
        );
        s1.query(
            "INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES (75000, 2, 2000, 'b')",
        );

        // Stage ONLY the anchor leg on `g0` (`Staging { [g0, g1], commit_ts }`) BEFORE the
        // `REPEATABLE READ` reader starts, so `commit_ts < t0` while `g1` is still unstaged.
        let hub = cluster.daemon(gw).remote_pg_hub().unwrap().clone();
        let pg_txn = hub.next_pg_intent_txn_id();
        let commit_ts = hub.next_commit_ts();
        let priority = PgIntentPriority {
            begin_hlc: commit_ts,
            txn: pg_txn,
        };
        let stage_leg = |group: GroupId, sql: &str, participants: Option<Vec<GroupId>>| {
            let leader_idx = cluster.wait_group_ready(group, None);
            let send_gw = cluster.pick_live_gateway(leader_idx);
            let send_hub = cluster.daemon(send_gw).remote_pg_hub().unwrap();
            let peer = NodeId(u64::try_from(leader_idx + 1).unwrap());
            let until = Instant::now() + Duration::from_secs(20);
            let txn_id = send_hub.next_txn_id();
            let fence = vec![RouteFence {
                table_id: accounts_oid,
                span: tr.directory.span_of(group).unwrap(),
                epoch: tr.epoch,
            }];
            let begin_req = RemotePgRequest {
                txn_id,
                req_id: 1,
                database: "b2snap".to_owned(),
                group,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: fence.clone(),
                kind: RemoteReqKind::BeginAndExec {
                    stmt: RemoteStmt::Simple {
                        sql: sql.to_owned(),
                    },
                    isolation: RemoteIsolation::ReadCommitted,
                    read_only: false,
                },
            };
            let begin_reply = send_hub
                .send_idempotent_sync(peer, begin_req, until)
                .unwrap();
            assert!(
                matches!(begin_reply, RemotePgReply::Wire { ref bytes, .. } if decode_wire_select_result(bytes).is_ok()),
                "BeginAndExec failed: {begin_reply:?}"
            );
            let stage_req = RemotePgRequest {
                txn_id,
                req_id: 2,
                database: "b2snap".to_owned(),
                group,
                role: PG_USER.to_owned(),
                superuser: true,
                time_zone: "UTC".to_owned(),
                route_fences: fence,
                kind: RemoteReqKind::StageIntent {
                    pg_txn,
                    anchor_group: g0,
                    priority,
                    commit_ts,
                    staging_participants: participants,
                    validate_reads: false,
                },
            };
            send_hub
                .send_idempotent_sync(peer, stage_req, until)
                .unwrap()
        };

        let staged_g0 = stage_leg(
            g0,
            "UPDATE pgbench_accounts SET abalance = 500 WHERE aid = 100",
            Some(vec![g0, g1]),
        );
        assert!(matches!(staged_g0, RemotePgReply::IntentStaged { .. }));

        // Reader begins `REPEATABLE READ` at `t0 > commit_ts` and reads `g0`:
        // Because `commit_ts <= t0`, the snapshot barrier MUST either prevent `g1` and abort the
        // anchor (so the writer can NEVER commit at `<= t0`), OR refuse the reader with `40001`.
        s1.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        let r0 = s1.query_result("SELECT abalance FROM pgbench_accounts WHERE aid = 100");
        match r0 {
            Ok((rows, _)) => {
                assert_eq!(rows, vec![vec![Some("1000".to_owned())]]);
                // The undecided writer at `commit_ts <= t0` MUST now be prevented on `g1` AND
                // aborted on anchor `g0` so it can NEVER commit below `t0`!
                let until = Instant::now() + Duration::from_secs(15);
                let g1_state = hub
                    .query_intent_state_on_group("b2snap", g1, pg_txn, false, until)
                    .unwrap();
                assert_eq!(
                    g1_state,
                    PgIntentParticipantState::Done(PgIntentOutcome::Aborted),
                    "REPEATABLE READ barrier at t0 >= commit_ts must prevent unstaged participant g1, got {g1_state:?}"
                );
                let anchor_status = hub
                    .query_anchor_on_group("b2snap", g0, pg_txn, until)
                    .unwrap();
                assert_eq!(
                    anchor_status,
                    Some(PgAnchorStatus::Aborted),
                    "anchor must be durably Aborted so writer cannot commit below t0, got {anchor_status:?}"
                );
                // Late writer attempting to stage `g1` MUST be rejected!
                let late_g1 = stage_leg(
                    g1,
                    "UPDATE pgbench_accounts SET abalance = 2500 WHERE aid = 75000",
                    None,
                );
                assert!(
                    !matches!(late_g1, RemotePgReply::IntentStaged { .. }),
                    "late StageIntent on prevented g1 must be refused, got {late_g1:?}"
                );
                // Reader reads `g1` in the same snapshot and sees consistent `2000` (sum `3000`).
                assert_eq!(
                    s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
                    vec![vec![Some("2000".to_owned())]]
                );
                s1.query("COMMIT");
            }
            Err((code, msg)) => {
                assert_eq!(
                    code, "40001",
                    "snapshot barrier failure must be 40001, got {code}: {msg}"
                );
                s1.query("ROLLBACK");
            }
        }

        // UNPROVEN #2: consecutive multi-shard gather reads in one `REPEATABLE READ` transaction
        // (with no open write txn) stay pinned to `t0`: stable when idle, `40001` after concurrent
        // commit on any shard (never serving non-repeatable post-`t0` rows!).
        for iso in ["REPEATABLE READ", "SERIALIZABLE"] {
            s1.query(&format!("BEGIN ISOLATION LEVEL {iso}"));
            assert_eq!(
                s1.query("SELECT SUM(abalance) FROM pgbench_accounts"),
                vec![vec![Some("3000".to_owned())]]
            );
            assert_eq!(
                s1.query("SELECT SUM(abalance) FROM pgbench_accounts"),
                vec![vec![Some("3000".to_owned())]],
                "second consecutive gather read under {iso} with no concurrent write must stay stable"
            );
            s2.query("UPDATE pgbench_accounts SET abalance = abalance + 100 WHERE aid = 75000");
            let err = s1
                .query_result("SELECT SUM(abalance) FROM pgbench_accounts")
                .expect_err("consecutive gather read after concurrent commit must refuse 40001");
            assert_eq!(
                err.0, "40001",
                "consecutive gather read under {iso} after concurrent write must refuse 40001, got {err:?}"
            );
            s1.query("ROLLBACK");
            s2.query("UPDATE pgbench_accounts SET abalance = abalance - 100 WHERE aid = 75000");
        }
    }
}
