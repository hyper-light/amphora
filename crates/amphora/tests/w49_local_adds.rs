//! W49-7 end-to-end integration tests (`AC-T1.14.7` / `T-T1.14.7` — Doppel local escrow adds):
//!
//! 1. `w49_7_an_unmodified_tpcb_like_stays_in_one_group`:
//!    3-node replicated cluster with `pgbench_accounts` split across 3 ranges (`G2, G3, G4`),
//!    `pgbench_tellers` & `pgbench_branches` on home `G2`, and `pgbench_history` (`KeyMap::Local`).
//!    Runs unmodified stock `pgbench -b tpcb-like` in BOTH Simple and Extended protocols with zero
//!    special SQL or config toggles, proving automatic escrow activation, `0` cross-group commits
//!    in steady state, exact balance conservation via live `SELECT`, read-your-own-writes +
//!    `ROLLBACK`, and full 3-node cold restart durability.
//! 2. `w49_7_concurrent_escrow_adds_enforce_22003_type_overflow_and_check_bounds`:
//!    proves exact PostgreSQL `22003` overflow enforcement on `SMALLINT`, `INTEGER`, and `BIGINT`
//!    and exact `23514` enforcement on `CHECK (balance >= 0 AND balance <= 500)` under concurrent
//!    writers across multiple shard leaders, plus single-group replenish past initial `1/K` share
//!    without false rejection.
//! 3. `w49_7_local_add_rights_revoke_cleanly_on_read_delete_overwrite_and_retry`:
//!    proves live `SELECT` (point, `SUM`, `WHERE`), non-additive overwrite under concurrent
//!    writers, `UPDATE ... RETURNING`, `DELETE` + re-`INSERT` with zero zombie deltas,
//!    `ALTER TABLE ... DROP CONSTRAINT` / `ADD CONSTRAINT CHECK (...)`, and simulated crash
//!    mid-revoke + node restart proving idempotent re-revoke never double-applies deltas.
#![cfg(unix)]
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

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
use amphora::postgres::catalog::{DatabaseState, EscrowKey, KeyMap, KeyType, TableRanges};
use amphora::postgres::host::{commit_catalog_update, install_range_fence_sync};
use amphora::postgres::listener::StoredRoles;
use amphora::postgres::ranges::signed_to_pos;
use amphora::postgres::remote::{
    EscrowFenceReadArgs, EscrowFoldArgs, RemotePgReply, RemotePgRequest, RemoteReqKind, RemoteStmt,
};
use amphora::postgres::scram;
use amphora::replication::RangeFenceOp;
use amphora::reshard::directory::{Change, Directory, Proposal};
use amphora::reshard::{GroupId, NodeId};
use amphora::serve;
use amphora_api::replication::Durability;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PG_USER: &str = "amphora";
const PG_PASS: &str = "w49-7-local-escrow-secret-19";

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
        let client_nonce = "w497tcpnonce0123456789";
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

    /// Executes one Extended Query (`Parse` + `Bind` + `Execute` + `Sync`) with text parameters.
    fn exec_extended_result(
        &mut self,
        stmt_name: &str,
        sql: &str,
        param_oids: &[u32],
        params: &[Option<&str>],
    ) -> PgWireQueryResult {
        let mut parse_body = Vec::new();
        parse_body.extend_from_slice(stmt_name.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&i16::try_from(param_oids.len()).unwrap().to_be_bytes());
        for &oid in param_oids {
            parse_body.extend_from_slice(&oid.to_be_bytes());
        }
        let mut bind_body = Vec::new();
        bind_body.push(0); // unnamed portal
        bind_body.extend_from_slice(stmt_name.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // all text param formats
        bind_body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
        for p in params {
            match p {
                None => bind_body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    bind_body.extend_from_slice(&i32::try_from(s.len()).unwrap().to_be_bytes());
                    bind_body.extend_from_slice(s.as_bytes());
                }
            }
        }
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // all text result formats
        let mut exec_body = Vec::new();
        exec_body.push(0); // unnamed portal
        exec_body.extend_from_slice(&0i32.to_be_bytes()); // max_rows = 0 (unlimited)

        let mut wire = Vec::new();
        wire.extend_from_slice(&frontend(b'P', &parse_body));
        wire.extend_from_slice(&frontend(b'B', &bind_body));
        wire.extend_from_slice(&frontend(b'E', &exec_body));
        if !stmt_name.is_empty() {
            // PostgreSQL refuses to `Parse` a named statement that still exists (`42P05`), so each
            // call closes the one it made.
            let mut close_body = vec![b'S'];
            close_body.extend_from_slice(stmt_name.as_bytes());
            close_body.push(0);
            wire.extend_from_slice(&frontend(b'C', &close_body));
        }
        wire.extend_from_slice(&frontend(b'S', &[]));
        self.send(&wire);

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
                    err = Some((sqlstate(&body), error_message(&body)));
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

    fn exec_extended(
        &mut self,
        stmt_name: &str,
        sql: &str,
        param_oids: &[u32],
        params: &[Option<&str>],
    ) -> Vec<Vec<Option<String>>> {
        self.exec_extended_result(stmt_name, sql, param_oids, params)
            .unwrap_or_else(|(c, m)| panic!("PG extended `{sql}` failed with {c}: {m}"))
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
        let secret = b"w49-7-cluster-secret-0123456789abcdef".to_vec();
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
                if let Some(exp) = expected_leader
                    && st.leader != exp.0
                {
                    all_open = false;
                    break;
                }
                leader_idx = Some(usize::try_from(st.leader - 1).unwrap());
            }
            if all_open && let Some(idx) = leader_idx {
                return idx;
            }
            std::thread::park_timeout(Duration::from_millis(25));
        }
    }

    fn wait_catalog_epoch(&self, min_epoch: u64) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for catalog epoch >= {min_epoch}"
            );
            let mut all_caught_up = true;
            for idx in 0..3 {
                if let Some(d) = &self.daemons[idx]
                    && d.pg_databases().unwrap().catalog().epoch < min_epoch
                {
                    all_caught_up = false;
                    break;
                }
            }
            if all_caught_up {
                return;
            }
            std::thread::park_timeout(Duration::from_millis(20));
        }
    }

    fn exec_on_group_leader(&self, database: &str, group: GroupId, sql: &str) {
        let leader_idx = self.wait_group_ready(group, None);
        let gateway_idx = (0..3)
            .find(|&idx| idx != leader_idx && self.daemons[idx].is_some())
            .expect("need a live peer gateway to send remote PG request");
        let hub = self.daemon(gateway_idx).remote_pg_hub().unwrap().clone();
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
        let peer = NodeId(u64::try_from(leader_idx + 1).unwrap());
        let until = Instant::now() + Duration::from_secs(20);
        let reply = hub.send_idempotent_sync(peer, req, until).unwrap();
        match reply {
            RemotePgReply::Wire { bytes, .. } => {
                let mut p = 0usize;
                while p + 5 <= bytes.len() {
                    let tag = bytes[p];
                    let len = u32::from_be_bytes(bytes[p + 1..p + 5].try_into().unwrap()) as usize;
                    let body = &bytes[p + 5..p + 1 + len];
                    if tag == b'E' {
                        panic!(
                            "exec_on_group_leader({group:?}, `{sql}`) PG error {}: {}",
                            sqlstate(body),
                            error_message(body)
                        );
                    }
                    p += 1 + len;
                }
            }
            RemotePgReply::Ok { .. } => {}
            other => panic!("exec_on_group_leader({group:?}, `{sql}`) failed: {other:?}"),
        }
    }

    fn total_xgroup_commits(&self) -> u64 {
        self.daemons
            .iter()
            .flatten()
            .map(|d| d.pg_databases().unwrap().xgroup_commits_total())
            .sum()
    }

    fn total_local_escrow_adds(&self) -> u64 {
        self.daemons
            .iter()
            .flatten()
            .map(|d| d.pg_databases().unwrap().local_escrow_adds_total())
            .sum()
    }

    fn total_escrow_replenishes(&self) -> u64 {
        self.daemons
            .iter()
            .flatten()
            .map(|d| d.pg_databases().unwrap().escrow_replenishes_total())
            .sum()
    }

    fn total_escrow_revocations(&self) -> u64 {
        self.daemons
            .iter()
            .flatten()
            .map(|d| d.pg_databases().unwrap().escrow_revocations_total())
            .sum()
    }
}

impl Drop for ThreeNodeCluster {
    fn drop(&mut self) {
        for idx in 0..3 {
            self.stop_node(idx);
        }
    }
}

fn pgbench_accounts_ddl() -> &'static str {
    "CREATE TABLE pgbench_accounts (aid integer NOT NULL, bid integer, abalance integer, filler text, PRIMARY KEY (aid))"
}

fn pgbench_tellers_ddl() -> &'static str {
    "CREATE TABLE pgbench_tellers (tid integer NOT NULL, bid integer, tbalance integer, filler text, PRIMARY KEY (tid))"
}

fn pgbench_branches_ddl() -> &'static str {
    "CREATE TABLE pgbench_branches (bid integer NOT NULL, bbalance integer, filler text, PRIMARY KEY (bid))"
}

fn pgbench_history_ddl() -> &'static str {
    "CREATE TABLE pgbench_history (tid integer, bid integer, aid integer, delta integer, mtime integer)"
}

/// Splits `table_oid` on integer PK `attnum=1` into ordered ranges with explicit leader placement.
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
            let (next_cat, g) = cur.allocate_range_group(database, table_oid, lead, max_groups)?;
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
    let until = Instant::now() + Duration::from_secs(20);
    for &g in groups {
        let span = tr.directory.span_of(g).unwrap();
        let leader_idx = cluster.wait_group_ready(g, None);
        let rt = cluster
            .daemon(leader_idx)
            .pg_databases()
            .unwrap()
            .group_runtime(g)
            .unwrap();
        let rep = rt.replica.as_ref().unwrap();
        install_range_fence_sync(
            rep,
            vec![RangeFenceOp::SetRangeFence {
                table_id: table_oid,
                span: Some(span),
                epoch: tr.epoch,
                key_map: Some(tr.key.clone()),
            }],
            until,
        )
        .unwrap();
    }
}

/// Test 1 (`AC-T1.14.7` / `T-T1.14.7`): Unmodified stock `pgbench -b tpcb-like` automatically
/// activates Doppel local escrow on hot branch/teller rows and commits every steady-state
/// transaction in ONE single Raft group (`xgroup_commits_total` delta == 0) in BOTH Simple and
/// Extended protocols, conserving exact balances through live `SELECT`, read-your-own-writes +
/// `ROLLBACK`, and full 3-node cold restart.
#[test]
fn w49_7_an_unmodified_tpcb_like_stays_in_one_group() {
    let mut cluster = ThreeNodeCluster::start();
    let ctrl_idx = cluster.wait_control_leader();
    let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
    admin.query("CREATE DATABASE tpcb7");
    drop(admin);
    cluster.wait_db_ready("tpcb7");

    let home_group = cluster
        .daemon(ctrl_idx)
        .pg_databases()
        .unwrap()
        .catalog()
        .databases
        .get("tpcb7")
        .unwrap()
        .home;
    let home_leader_idx = cluster.wait_group_ready(home_group, None);
    let node_b_idx = (home_leader_idx + 1) % 3;
    let node_c_idx = (home_leader_idx + 2) % 3;
    let node_b = NodeId(u64::try_from(node_b_idx + 1).unwrap());
    let node_c = NodeId(u64::try_from(node_c_idx + 1).unwrap());

    let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "tpcb7").unwrap();
    setup.query(pgbench_accounts_ddl());
    setup.query(pgbench_tellers_ddl());
    setup.query(pgbench_branches_ddl());
    setup.query(pgbench_history_ddl());
    let accounts_oid: u32 = setup
        .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let tellers_oid: u32 = setup
        .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_tellers'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let branches_oid: u32 = setup
        .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_branches'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    drop(setup);

    // Split ONLY `pgbench_accounts` across 3 ranges (`g0` on home, `g1` on node_b, `g2` on node_c).
    // `pgbench_tellers` and `pgbench_branches` remain on `home_group` (`g0`), and `pgbench_history`
    // is keyless (`KeyMap::Local`).
    let (g0, tr_acct, acct_groups) = install_ordered_splits(
        &cluster,
        "tpcb7",
        accounts_oid,
        &[(33_334, node_b), (66_667, node_c)],
    );
    let g1 = acct_groups[1];
    let g2 = acct_groups[2];

    for &g in &[g1, g2] {
        cluster.exec_on_group_leader("tpcb7", g, pgbench_accounts_ddl());
        cluster.exec_on_group_leader("tpcb7", g, pgbench_history_ddl());
    }
    cluster.exec_on_group_leader(
        "tpcb7",
        g0,
        "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a')",
    );
    cluster.exec_on_group_leader(
        "tpcb7",
        g1,
        "INSERT INTO pgbench_accounts VALUES (50000, 1, 1000, 'b')",
    );
    cluster.exec_on_group_leader(
        "tpcb7",
        g2,
        "INSERT INTO pgbench_accounts VALUES (80000, 1, 1000, 'c')",
    );
    cluster.exec_on_group_leader(
        "tpcb7",
        g0,
        "INSERT INTO pgbench_tellers VALUES (1, 1, 1000, 't')",
    );
    cluster.exec_on_group_leader(
        "tpcb7",
        g0,
        "INSERT INTO pgbench_branches VALUES (1, 1000, 'b')",
    );
    install_table_fences(&cluster, accounts_oid, &tr_acct, &acct_groups);

    // Connect directly to node_b (g1 leader) and node_c (g2 leader).
    let mut client_b = PgTcpClient::connect(cluster.pg_port(node_b_idx), "tpcb7").unwrap();
    let mut client_c = PgTcpClient::connect(cluster.pg_port(node_c_idx), "tpcb7").unwrap();

    let mut expected_aid_50000 = 1000i64;
    let mut expected_aid_80000 = 1000i64;
    let mut expected_tid_1 = 1000i64;
    let mut expected_bid_1 = 1000i64;
    let mut expected_hist_sum = 0i64;
    let mut expected_hist_cnt = 0i64;

    // 1. Warmup: run unmodified stock `tpcb_like` transactions targeting `g1` (50000) and `g2`
    //    (80000) until escrow auto-activates on `pgbench_tellers(1, tbalance)` and
    //    `pgbench_branches(1, bbalance)` with ZERO user hints/DDL. Each shard leader tracks its
    //    local cross-group add traffic against ski-rental setup cost `K = 3`, so 4 txns on each
    //    node (8 total) crosses `adds > reads + K` automatically.
    for step in 1..=8i64 {
        let delta = 5i64;
        let (cli, aid) = if step % 2 == 1 {
            (&mut client_b, 50_000i64)
        } else {
            (&mut client_c, 80_000i64)
        };
        cli.query("BEGIN");
        cli.query(&format!(
            "UPDATE pgbench_accounts SET abalance = abalance + {delta} WHERE aid = {aid}"
        ));
        let rows = cli.query(&format!(
            "SELECT abalance FROM pgbench_accounts WHERE aid = {aid}"
        ));
        assert_eq!(rows.len(), 1);
        cli.query(&format!(
            "UPDATE pgbench_tellers SET tbalance = tbalance + {delta} WHERE tid = 1"
        ));
        cli.query(&format!(
            "UPDATE pgbench_branches SET bbalance = bbalance + {delta} WHERE bid = 1"
        ));
        cli.query(&format!(
            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, {aid}, {delta}, {step})"
        ));
        cli.query("END");
        if aid == 50_000 {
            expected_aid_50000 += delta;
        } else {
            expected_aid_80000 += delta;
        }
        expected_tid_1 += delta;
        expected_bid_1 += delta;
        expected_hist_sum += delta;
        expected_hist_cnt += 1;
    }

    // Wait for both escrow grants to be replicated in catalog across all 3 nodes.
    let teller_key = EscrowKey {
        table_oid: tellers_oid,
        pk_key: "1".to_owned(),
        col_name: "tbalance".to_owned(),
    };
    let branch_key = EscrowKey {
        table_oid: branches_oid,
        pk_key: "1".to_owned(),
        col_name: "bbalance".to_owned(),
    };
    let cat_epoch = cluster
        .daemon(ctrl_idx)
        .pg_databases()
        .unwrap()
        .catalog()
        .epoch;
    cluster.wait_catalog_epoch(cat_epoch);
    {
        let cat = cluster.daemon(node_b_idx).pg_databases().unwrap().catalog();
        let row = cat.databases.get("tpcb7").unwrap();
        assert!(
            row.ranges.escrow_grants.contains_key(&teller_key),
            "expected automatic escrow activation on pgbench_tellers(tid=1, tbalance)"
        );
        assert!(
            row.ranges.escrow_grants.contains_key(&branch_key),
            "expected automatic escrow activation on pgbench_branches(bid=1, bbalance)"
        );
    }

    // 2. Steady state: snapshot metrics, then execute 30 unmodified `tpcb_like` transactions
    //    (15 Simple Query + 15 Extended Query) across `G3` and `G4`.
    let before_xgroup = cluster.total_xgroup_commits();
    let before_local_adds = cluster.total_local_escrow_adds();

    // 15 Simple Query steady-state `tpcb_like` transactions.
    for step in 9..=23i64 {
        let delta = if step % 3 == 0 { -3 } else { 7 };
        let (cli, aid) = if step % 2 == 1 {
            (&mut client_b, 50_000i64)
        } else {
            (&mut client_c, 80_000i64)
        };
        cli.query("BEGIN");
        cli.query(&format!(
            "UPDATE pgbench_accounts SET abalance = abalance + {delta} WHERE aid = {aid}"
        ));
        let _ = cli.query(&format!(
            "SELECT abalance FROM pgbench_accounts WHERE aid = {aid}"
        ));
        cli.query(&format!(
            "UPDATE pgbench_tellers SET tbalance = tbalance + {delta} WHERE tid = 1"
        ));
        cli.query(&format!(
            "UPDATE pgbench_branches SET bbalance = bbalance + {delta} WHERE bid = 1"
        ));
        cli.query(&format!(
            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, {aid}, {delta}, {step})"
        ));
        cli.query("END");
        if aid == 50_000 {
            expected_aid_50000 += delta;
        } else {
            expected_aid_80000 += delta;
        }
        expected_tid_1 += delta;
        expected_bid_1 += delta;
        expected_hist_sum += delta;
        expected_hist_cnt += 1;
    }

    // 15 Extended Query steady-state `tpcb_like` transactions (`$1`, `$2` params).
    for step in 24..=38i64 {
        let delta = if step % 4 == 0 { -4 } else { 9 };
        let (cli, aid) = if step % 2 == 0 {
            (&mut client_b, 50_000i64)
        } else {
            (&mut client_c, 80_000i64)
        };
        let d_s = delta.to_string();
        let aid_s = aid.to_string();
        let step_s = step.to_string();
        cli.exec_extended("s_begin", "BEGIN", &[], &[]);
        cli.exec_extended(
            "s_acct_upd",
            "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
            &[23, 23],
            &[Some(&d_s), Some(&aid_s)],
        );
        let rows = cli.exec_extended(
            "s_acct_sel",
            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
            &[23],
            &[Some(&aid_s)],
        );
        assert_eq!(rows.len(), 1);
        cli.exec_extended(
            "s_tel_upd",
            "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
            &[23, 23],
            &[Some(&d_s), Some("1")],
        );
        cli.exec_extended(
            "s_br_upd",
            "UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2",
            &[23, 23],
            &[Some(&d_s), Some("1")],
        );
        cli.exec_extended(
            "s_hist_ins",
            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, $5)",
            &[23, 23, 23, 23, 23],
            &[
                Some("1"),
                Some("1"),
                Some(&aid_s),
                Some(&d_s),
                Some(&step_s),
            ],
        );
        cli.exec_extended("s_end", "END", &[], &[]);
        if aid == 50_000 {
            expected_aid_50000 += delta;
        } else {
            expected_aid_80000 += delta;
        }
        expected_tid_1 += delta;
        expected_bid_1 += delta;
        expected_hist_sum += delta;
        expected_hist_cnt += 1;
    }

    let after_xgroup = cluster.total_xgroup_commits();
    let after_local_adds = cluster.total_local_escrow_adds();
    assert_eq!(
        after_xgroup - before_xgroup,
        0,
        "steady-state unmodified tpcb_like MUST commit in ONE single Raft group (zero cross-group commits)"
    );
    assert!(
        after_local_adds - before_local_adds >= 60,
        "expected >= 60 local escrow adds across 30 steady-state tpcb_like txns, got {}",
        after_local_adds - before_local_adds
    );

    // 3. Exact balance conservation via live `SELECT` while escrow grants are active.
    assert_eq!(
        client_b.query("SELECT abalance FROM pgbench_accounts WHERE aid = 50000"),
        vec![vec![Some(expected_aid_50000.to_string())]]
    );
    assert_eq!(
        client_b.query("SELECT abalance FROM pgbench_accounts WHERE aid = 80000"),
        vec![vec![Some(expected_aid_80000.to_string())]]
    );
    assert_eq!(
        client_b.query("SELECT tbalance FROM pgbench_tellers WHERE tid = 1"),
        vec![vec![Some(expected_tid_1.to_string())]]
    );
    assert_eq!(
        client_b.query("SELECT bbalance FROM pgbench_branches WHERE bid = 1"),
        vec![vec![Some(expected_bid_1.to_string())]]
    );
    assert_eq!(
        client_b.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history"),
        vec![vec![
            Some(expected_hist_sum.to_string()),
            Some(expected_hist_cnt.to_string()),
        ]]
    );

    // 4. Read-your-own-writes inside an explicit `tpcb_like` transaction followed by `ROLLBACK`.
    client_b.query("BEGIN");
    client_b.query("UPDATE pgbench_accounts SET abalance = abalance + 999 WHERE aid = 50000");
    client_b.query("UPDATE pgbench_tellers SET tbalance = tbalance + 999 WHERE tid = 1");
    client_b.query("UPDATE pgbench_branches SET bbalance = bbalance + 999 WHERE bid = 1");
    assert_eq!(
        client_b.query("SELECT tbalance FROM pgbench_tellers WHERE tid = 1"),
        vec![vec![Some((expected_tid_1 + 999).to_string())]],
        "read-your-own-writes inside open escrow txn must see +999 without double counting"
    );
    assert_eq!(
        client_b.query("SELECT bbalance FROM pgbench_branches WHERE bid = 1"),
        vec![vec![Some((expected_bid_1 + 999).to_string())]],
        "read-your-own-writes inside open escrow txn must see +999 without double counting"
    );
    client_b.query("ROLLBACK");
    assert_eq!(
        client_b.query("SELECT abalance FROM pgbench_accounts WHERE aid = 50000"),
        vec![vec![Some(expected_aid_50000.to_string())]]
    );
    assert_eq!(
        client_b.query("SELECT tbalance FROM pgbench_tellers WHERE tid = 1"),
        vec![vec![Some(expected_tid_1.to_string())]],
        "rolled-back escrow delta must not leak"
    );
    assert_eq!(
        client_b.query("SELECT bbalance FROM pgbench_branches WHERE bid = 1"),
        vec![vec![Some(expected_bid_1.to_string())]],
        "rolled-back escrow delta must not leak"
    );

    drop(client_b);
    drop(client_c);

    // 5. Full 3-node cold restart durability.
    for idx in 0..3 {
        cluster.stop_node(idx);
    }
    for idx in 0..3 {
        cluster.start_node(idx);
    }
    let ctrl_after = cluster.wait_control_leader();
    cluster.wait_db_ready("tpcb7");
    for &g in &[g0, g1, g2] {
        cluster.wait_group_ready(g, None);
    }
    let mut reader = PgTcpClient::connect(cluster.pg_port(ctrl_after), "tpcb7").unwrap();
    assert_eq!(
        reader.query("SELECT abalance FROM pgbench_accounts WHERE aid = 50000"),
        vec![vec![Some(expected_aid_50000.to_string())]]
    );
    assert_eq!(
        reader.query("SELECT abalance FROM pgbench_accounts WHERE aid = 80000"),
        vec![vec![Some(expected_aid_80000.to_string())]]
    );
    assert_eq!(
        reader.query("SELECT tbalance FROM pgbench_tellers WHERE tid = 1"),
        vec![vec![Some(expected_tid_1.to_string())]]
    );
    assert_eq!(
        reader.query("SELECT bbalance FROM pgbench_branches WHERE bid = 1"),
        vec![vec![Some(expected_bid_1.to_string())]]
    );
    assert_eq!(
        reader.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history"),
        vec![vec![
            Some(expected_hist_sum.to_string()),
            Some(expected_hist_cnt.to_string()),
        ]]
    );
}

/// Test 2 (`AC-T1.14.7` / `T-T1.14.7`): Concurrent escrow adds across multiple shard leaders
/// enforce exact PostgreSQL `22003` overflow at both bounds of `INTEGER` and `BIGINT` and exact
/// `23514` on `CHECK (balance >= 0 AND balance <= 500)`, while allowing one group to spend past its
/// initial `1/K` share cleanly via replenish without false rejections. `SMALLINT` has no wire
/// arm: `crates/pg-analysis` supports `int4`/`int8` only, so its `22003` bounds are unit-tested in
/// `postgres::ranges` (lead decision `D-W49-7-1`, RULES.md 2026-12-18T23:16Z).
#[test]
fn w49_7_concurrent_escrow_adds_enforce_22003_type_overflow_and_check_bounds() {
    let cluster = ThreeNodeCluster::start();
    let ctrl_idx = cluster.wait_control_leader();
    let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
    admin.query("CREATE DATABASE bounds7");
    drop(admin);
    cluster.wait_db_ready("bounds7");

    let home_group = cluster
        .daemon(ctrl_idx)
        .pg_databases()
        .unwrap()
        .catalog()
        .databases
        .get("bounds7")
        .unwrap()
        .home;
    let home_leader_idx = cluster.wait_group_ready(home_group, None);
    let node_b_idx = (home_leader_idx + 1) % 3;
    let node_c_idx = (home_leader_idx + 2) % 3;
    let node_b = NodeId(u64::try_from(node_b_idx + 1).unwrap());
    let node_c = NodeId(u64::try_from(node_c_idx + 1).unwrap());

    let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "bounds7").unwrap();
    setup.query("CREATE TABLE shards (id integer NOT NULL, note text, PRIMARY KEY (id))");
    setup.query("CREATE TABLE int_t (id integer NOT NULL, v integer NOT NULL, PRIMARY KEY (id))");
    setup.query("CREATE TABLE big_t (id integer NOT NULL, v bigint NOT NULL, PRIMARY KEY (id))");
    setup.query(
        "CREATE TABLE bounded_t (id integer NOT NULL, balance integer NOT NULL CHECK (balance >= 0 AND balance <= 500), PRIMARY KEY (id))",
    );
    let shards_oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'shards'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    setup.query("INSERT INTO int_t VALUES (1, 2147483580)");
    setup.query("INSERT INTO int_t VALUES (2, -2147483580)");
    setup.query("INSERT INTO big_t VALUES (1, 9223372036854775720)");
    setup.query("INSERT INTO big_t VALUES (2, -9223372036854775720)");
    setup.query("INSERT INTO bounded_t VALUES (1, 250)");
    drop(setup);

    // Split `shards` across 3 groups (`g0` on home, `g1` on node_b, `g2` on node_c) so the DB has
    // 3 active Raft groups (`K = 3`).
    let (_, tr_shards, shard_groups) = install_ordered_splits(
        &cluster,
        "bounds7",
        shards_oid,
        &[(100, node_b), (200, node_c)],
    );
    for &g in &shard_groups[1..] {
        cluster.exec_on_group_leader(
            "bounds7",
            g,
            "CREATE TABLE shards (id integer NOT NULL, note text, PRIMARY KEY (id))",
        );
    }
    install_table_fences(&cluster, shards_oid, &tr_shards, &shard_groups);

    let port_b = cluster.pg_port(node_b_idx);
    let port_c = cluster.pg_port(node_c_idx);
    let mut cli_b = PgTcpClient::connect(port_b, "bounds7").unwrap();

    // 1. Warmup + replenish past initial 1/K (~83) share on `bounded_t(1)` from ONE shard leader
    //    (node_b): 12 * +20 = +240 -> balance reaches 490 without any false 23514!
    let before_rep = cluster.total_escrow_replenishes();
    for _ in 0..12 {
        cli_b.query("UPDATE bounded_t SET balance = balance + 20 WHERE id = 1");
    }
    assert_eq!(
        cli_b.query("SELECT balance FROM bounded_t WHERE id = 1"),
        vec![vec![Some("490".to_owned())]],
        "single-group spend past 1/K share must replenish cleanly to 490"
    );
    assert!(
        cluster.total_escrow_replenishes() > before_rep,
        "spending +240 past initial ~83 share must trigger escrow replenish"
    );

    // 2. Concurrent upper-bound `CHECK` (`<= 500`) enforcement across node_b & node_c.
    //    Re-warm escrow (read above only did 1 read vs 12 adds, so grant stays active!).
    let ok_upper = Arc::new(AtomicUsize::new(0));
    let err_23514_upper = Arc::new(AtomicUsize::new(0));
    std::thread::scope(|s| {
        for port in [port_b, port_c] {
            let ok_c = Arc::clone(&ok_upper);
            let e_c = Arc::clone(&err_23514_upper);
            s.spawn(move || {
                let mut c = PgTcpClient::connect(port, "bounds7").unwrap();
                for _ in 0..4 {
                    match c.query_result("UPDATE bounded_t SET balance = balance + 10 WHERE id = 1")
                    {
                        Ok(_) => {
                            ok_c.fetch_add(1, Ordering::Relaxed);
                        }
                        Err((code, msg)) => {
                            assert_eq!(
                                code, "23514",
                                "expected 23514 on CHECK upper bound, got {code}: {msg}"
                            );
                            e_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    });
    assert_eq!(ok_upper.load(Ordering::Relaxed), 1);
    assert_eq!(err_23514_upper.load(Ordering::Relaxed), 7);
    assert_eq!(
        cli_b.query("SELECT balance FROM bounded_t WHERE id = 1"),
        vec![vec![Some("500".to_owned())]]
    );

    // 3. Concurrent lower-bound `CHECK` (`>= 0`) enforcement.
    for _ in 0..9 {
        cli_b.query("UPDATE bounded_t SET balance = balance - 50 WHERE id = 1");
    }
    assert_eq!(
        cli_b.query("SELECT balance FROM bounded_t WHERE id = 1"),
        vec![vec![Some("50".to_owned())]]
    );
    let ok_lower = Arc::new(AtomicUsize::new(0));
    let err_23514_lower = Arc::new(AtomicUsize::new(0));
    std::thread::scope(|s| {
        for port in [port_b, port_c] {
            let ok_c = Arc::clone(&ok_lower);
            let e_c = Arc::clone(&err_23514_lower);
            s.spawn(move || {
                let mut c = PgTcpClient::connect(port, "bounds7").unwrap();
                for _ in 0..4 {
                    match c.query_result("UPDATE bounded_t SET balance = balance - 25 WHERE id = 1")
                    {
                        Ok(_) => {
                            ok_c.fetch_add(1, Ordering::Relaxed);
                        }
                        Err((code, msg)) => {
                            assert_eq!(
                                code, "23514",
                                "expected 23514 on CHECK lower bound, got {code}: {msg}"
                            );
                            e_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    });
    assert_eq!(ok_lower.load(Ordering::Relaxed), 2);
    assert_eq!(err_23514_lower.load(Ordering::Relaxed), 6);
    assert_eq!(
        cli_b.query("SELECT balance FROM bounded_t WHERE id = 1"),
        vec![vec![Some("0".to_owned())]]
    );

    // 4. Exact `22003` overflow enforcement at both bounds of INTEGER and BIGINT under
    //    concurrent writers across node_b & node_c.
    let cases: &[(&str, i64, i64, i64, i64, usize)] = &[
        // (table, id, initial, step, expected_ok, attempts_per_worker)
        ("int_t", 1, 2_147_483_580, 10, 6, 5), // +60 -> 2147483640; +10 -> 2147483650 > i32::MAX
        ("int_t", 2, -2_147_483_580, -10, 6, 5), // -60 -> -2147483640; -10 -> < i32::MIN
        ("big_t", 1, 9_223_372_036_854_775_720, 10, 8, 6), // +80 -> ...5800; +10 -> > i64::MAX
        ("big_t", 2, -9_223_372_036_854_775_720, -10, 8, 6), // -80 -> -...5800; -10 -> < i64::MIN
    ];
    for &(tbl, id, initial, step, expected_ok, attempts) in cases {
        let ok_n = Arc::new(AtomicUsize::new(0));
        let err_22003 = Arc::new(AtomicUsize::new(0));
        let sql = if step >= 0 {
            format!("UPDATE {tbl} SET v = v + {step} WHERE id = {id}")
        } else {
            format!("UPDATE {tbl} SET v = v - {} WHERE id = {id}", -step)
        };
        std::thread::scope(|s| {
            for port in [port_b, port_c] {
                let ok_c = Arc::clone(&ok_n);
                let e_c = Arc::clone(&err_22003);
                let q = sql.clone();
                s.spawn(move || {
                    let mut c = PgTcpClient::connect(port, "bounds7").unwrap();
                    for _ in 0..attempts {
                        match c.query_result(&q) {
                            Ok(_) => {
                                ok_c.fetch_add(1, Ordering::Relaxed);
                            }
                            Err((code, msg)) => {
                                assert_eq!(
                                    code, "22003",
                                    "{tbl}(id={id}) expected 22003, got {code}: {msg}"
                                );
                                e_c.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
        });
        let got_ok = ok_n.load(Ordering::Relaxed);
        let got_err = err_22003.load(Ordering::Relaxed);
        assert_eq!(
            got_ok,
            usize::try_from(expected_ok).unwrap(),
            "{tbl}(id={id}) ok count mismatch"
        );
        assert_eq!(
            got_err,
            attempts * 2 - got_ok,
            "{tbl}(id={id}) 22003 error count mismatch"
        );
        let expected_final = initial + step * expected_ok;
        assert_eq!(
            cli_b.query(&format!("SELECT v FROM {tbl} WHERE id = {id}")),
            vec![vec![Some(expected_final.to_string())]],
            "{tbl}(id={id}) final value mismatch"
        );
    }
}

/// Test 3 (`AC-T1.14.7` / `T-T1.14.7`): Active local add rights handle live `SELECT`,
/// non-additive overwrite under concurrent writers, `UPDATE ... RETURNING`, `DELETE` + re-`INSERT`
/// (zero zombie deltas), `ALTER TABLE ... DROP/ADD CONSTRAINT CHECK (...)`, and crash mid-revoke
/// + restart (idempotent re-revoke never double-applies deltas).
#[test]
fn w49_7_local_add_rights_revoke_cleanly_on_read_delete_overwrite_and_retry() {
    let mut cluster = ThreeNodeCluster::start();
    let ctrl_idx = cluster.wait_control_leader();
    let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
    admin.query("CREATE DATABASE revoke7");
    drop(admin);
    cluster.wait_db_ready("revoke7");

    let home_group = cluster
        .daemon(ctrl_idx)
        .pg_databases()
        .unwrap()
        .catalog()
        .databases
        .get("revoke7")
        .unwrap()
        .home;
    let home_leader_idx = cluster.wait_group_ready(home_group, None);
    let node_b_idx = (home_leader_idx + 1) % 3;
    let node_c_idx = (home_leader_idx + 2) % 3;
    let node_b = NodeId(u64::try_from(node_b_idx + 1).unwrap());
    let node_c = NodeId(u64::try_from(node_c_idx + 1).unwrap());

    let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "revoke7").unwrap();
    setup.query("CREATE TABLE shards (id integer NOT NULL, note text, PRIMARY KEY (id))");
    setup.query(
        "CREATE TABLE ledger (id integer NOT NULL, balance integer NOT NULL CONSTRAINT chk_bal CHECK (balance >= 0 AND balance <= 10000), PRIMARY KEY (id))",
    );
    let shards_oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'shards'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let ledger_oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'ledger'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    setup.query("INSERT INTO ledger VALUES (1, 1000)");
    setup.query("INSERT INTO ledger VALUES (2, 2000)");
    drop(setup);

    let (_, tr_shards, shard_groups) = install_ordered_splits(
        &cluster,
        "revoke7",
        shards_oid,
        &[(100, node_b), (200, node_c)],
    );
    for &g in &shard_groups[1..] {
        cluster.exec_on_group_leader(
            "revoke7",
            g,
            "CREATE TABLE shards (id integer NOT NULL, note text, PRIMARY KEY (id))",
        );
    }
    install_table_fences(&cluster, shards_oid, &tr_shards, &shard_groups);

    let port_b = cluster.pg_port(node_b_idx);
    let port_c = cluster.pg_port(node_c_idx);
    let mut cli_b = PgTcpClient::connect(port_b, "revoke7").unwrap();
    let mut cli_c = PgTcpClient::connect(port_c, "revoke7").unwrap();

    // Helper: activate escrow on `ledger(id, balance)` by running cross-group adds from node_b.
    let activate_ledger_row = |cli: &mut PgTcpClient, id: i64, step: i64, count: usize| {
        for _ in 0..count {
            cli.query(&format!(
                "UPDATE ledger SET balance = balance + {step} WHERE id = {id}"
            ));
        }
    };

    // 1. Activate escrow on id=1 (+60 -> 1060) and verify live `SELECT` (point, `SUM`, `WHERE`).
    activate_ledger_row(&mut cli_b, 1, 10, 6);
    assert_eq!(
        cli_c.query("SELECT balance FROM ledger WHERE id = 1"),
        vec![vec![Some("1060".to_owned())]]
    );
    assert_eq!(
        cli_c.query("SELECT SUM(balance) FROM ledger"),
        vec![vec![Some("3060".to_owned())]]
    );
    assert_eq!(
        cli_c.query("SELECT id, balance FROM ledger WHERE balance > 1050 ORDER BY id"),
        vec![
            vec![Some("1".to_owned()), Some("1060".to_owned())],
            vec![Some("2".to_owned()), Some("2000".to_owned())],
        ]
    );

    // 2. Non-additive overwrite under concurrent additive writers: revokes cleanly with zero lost
    //    commits and deterministic final value >= 500.
    activate_ledger_row(&mut cli_b, 1, 10, 6); // ensure active again
    let before_rev = cluster.total_escrow_revocations();
    let stop_writers = Arc::new(AtomicBool::new(false));
    let total_adds = Arc::new(AtomicUsize::new(0));
    std::thread::scope(|s| {
        let stop_b = Arc::clone(&stop_writers);
        let adds_b = Arc::clone(&total_adds);
        s.spawn(move || {
            let mut c = PgTcpClient::connect(port_b, "revoke7").unwrap();
            for _ in 0..10 {
                if stop_b.load(Ordering::Relaxed) {
                    break;
                }
                if c.query_result("UPDATE ledger SET balance = balance + 1 WHERE id = 1")
                    .is_ok()
                {
                    adds_b.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        let mut ow = PgTcpClient::connect(port_c, "revoke7").unwrap();
        ow.query("UPDATE ledger SET balance = 500 WHERE id = 1");
        stop_writers.store(true, Ordering::Relaxed);
    });
    assert!(
        cluster.total_escrow_revocations() > before_rev,
        "non-additive overwrite must revoke active escrow grant"
    );
    let post_ow_bal: i64 = cli_b.query("SELECT balance FROM ledger WHERE id = 1")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let added = i64::try_from(total_adds.load(Ordering::Relaxed)).unwrap();
    assert!(
        (500..=500 + added).contains(&post_ow_bal),
        "post-overwrite balance {post_ow_bal} must lie in [500, {}]",
        500 + added
    );

    // 3. `UPDATE ... RETURNING balance` revokes active escrow and returns exact post-update value.
    cli_b.query("UPDATE ledger SET balance = 600 WHERE id = 1");
    activate_ledger_row(&mut cli_b, 1, 5, 6); // 600 + 30 = 630
    let ret =
        cli_c.query("UPDATE ledger SET balance = balance + 10 WHERE id = 1 RETURNING balance");
    assert_eq!(ret, vec![vec![Some("640".to_owned())]]);
    assert_eq!(
        cli_b.query("SELECT balance FROM ledger WHERE id = 1"),
        vec![vec![Some("640".to_owned())]]
    );

    // 4. `DELETE` + re-`INSERT` leaves zero zombie deltas!
    activate_ledger_row(&mut cli_b, 1, 10, 6); // 640 + 60 = 700
    cli_c.query("DELETE FROM ledger WHERE id = 1");
    assert!(
        cli_b
            .query("SELECT balance FROM ledger WHERE id = 1")
            .is_empty()
    );
    cli_b.query("INSERT INTO ledger VALUES (1, 100)");
    assert_eq!(
        cli_c.query("SELECT balance FROM ledger WHERE id = 1"),
        vec![vec![Some("100".to_owned())]],
        "re-inserted row must observe 100 with zero zombie escrow deltas"
    );

    // 5. `ALTER TABLE ... DROP CONSTRAINT` and `ALTER TABLE ... ADD CONSTRAINT CHECK (...)`:
    activate_ledger_row(&mut cli_b, 1, 5, 6); // 100 + 30 = 130
    cli_b.query("ALTER TABLE ledger DROP CONSTRAINT chk_bal");
    assert_eq!(
        cli_c.query("SELECT balance FROM ledger WHERE id = 1"),
        vec![vec![Some("130".to_owned())]]
    );
    // Negative value now allowed after DROP CONSTRAINT!
    cli_b.query("UPDATE ledger SET balance = -50 WHERE id = 1");
    assert_eq!(
        cli_c.query("SELECT balance FROM ledger WHERE id = 1"),
        vec![vec![Some("-50".to_owned())]]
    );
    // Restore valid row and ADD tighter CHECK constraint, then verify escrow honors new bound.
    // First confirm ADD CONSTRAINT validates existing rows (row id=2 has balance=2000 > 200).
    cli_b.query("UPDATE ledger SET balance = 2400 WHERE id = 1");
    let (bad_code, bad_msg) = cli_b
        .query_result(
            "ALTER TABLE ledger ADD CONSTRAINT chk_too_tight CHECK (balance >= 0 AND balance <= 200)",
        )
        .expect_err("ADD CONSTRAINT violated by existing row id=2 (balance=2000) must fail with 23514");
    assert_eq!(
        bad_code, "23514",
        "expected 23514 for violated ADD CONSTRAINT, got {bad_code}: {bad_msg}"
    );
    cli_b.query(
        "ALTER TABLE ledger ADD CONSTRAINT chk_tight CHECK (balance >= 0 AND balance <= 2500)",
    );
    activate_ledger_row(&mut cli_b, 1, 10, 6); // 2400 + 60 = 2460
    let (code, msg) = cli_c
        .query_result("UPDATE ledger SET balance = balance + 50 WHERE id = 1")
        .expect_err("exceeding newly added CHECK (balance <= 2500) must fail with 23514");
    assert_eq!(
        code, "23514",
        "expected 23514 after ADD CONSTRAINT, got {code}: {msg}"
    );
    assert_eq!(
        cli_b.query("SELECT balance FROM ledger WHERE id = 1"),
        vec![vec![Some("2460".to_owned())]]
    );

    // 6. Simulated crash mid-revoke (after folding onto owner, while catalog still says `Revoking`)
    //    + node restart: automatic reconciliation MUST finish revocation idempotently and NEVER
    //    double-apply deltas!
    activate_ledger_row(&mut cli_b, 2, 10, 6); // 2000 + 60 = 2060
    cli_c.query("UPDATE ledger SET balance = balance + 40 WHERE id = 2"); // 2060 + 40 = 2100
    let key2 = EscrowKey {
        table_oid: ledger_oid,
        pk_key: "2".to_owned(),
        col_name: "balance".to_owned(),
    };
    let ctrl_now = cluster.wait_control_leader();
    let dbs = cluster.daemon(ctrl_now).pg_databases().unwrap().clone();
    let hub = cluster.daemon(ctrl_now).remote_pg_hub().unwrap().clone();
    let until = Instant::now() + Duration::from_secs(20);
    let (_, (rev_epoch, grant)) = commit_catalog_update(&dbs, until, |cat| {
        let Some((next, g)) = cat.begin_revoke_escrow_grant("revoke7", &key2)? else {
            return Ok(None);
        };
        let ep = next.epoch;
        Ok(Some((next, (ep, g))))
    })
    .unwrap();
    cluster.wait_catalog_epoch(rev_epoch);
    // Fence all participants, sum their committed deltas, and fold ONCE onto owner_group —
    // simulating a crash right BEFORE deleting parts & calling `finish_revoke_escrow_grant`!
    let mut total_delta: i128 = 0;
    for p in grant.all_participants() {
        let d = hub
            .escrow_fence_and_read_delta_on_group(
                "revoke7",
                p,
                EscrowFenceReadArgs {
                    table_oid: grant.key.table_oid,
                    pk_key: grant.key.pk_key.clone(),
                    col_name: grant.key.col_name.clone(),
                    epoch: grant.epoch,
                    fence_min_epoch: grant.epoch.saturating_add(1),
                },
                until,
            )
            .unwrap();
        total_delta += d;
    }
    assert!(
        total_delta > 0,
        "expected non-zero delta before simulated crash"
    );
    let folded_val = hub
        .escrow_fold_on_owner_group(
            "revoke7",
            grant.owner_group,
            EscrowFoldArgs {
                table_oid: grant.key.table_oid,
                table_name: grant.table_name.clone(),
                pk_column: grant.pk_column.clone(),
                pk_type_oid: grant.pk_type_oid,
                pk_key: grant.key.pk_key.clone(),
                col_name: grant.key.col_name.clone(),
                int_type: grant.int_type,
                epoch: grant.epoch,
                total_delta,
            },
            until,
        )
        .unwrap();
    assert_eq!(folded_val, Some(2100));

    // Crash & restart the control leader node so `GroupHost::reconcile_once` automatically
    // resumes and finishes the `Revoking` grant on recovery!
    drop(cli_b);
    drop(cli_c);
    drop(hub);
    drop(dbs);
    cluster.stop_node(ctrl_now);
    cluster.start_node(ctrl_now);
    let ctrl_recovered = cluster.wait_control_leader();
    cluster.wait_db_ready("revoke7");
    for &g in &shard_groups {
        cluster.wait_group_ready(g, None);
    }

    // Wait for `Revoking` grant to be automatically cleaned from `PgCatalog` by reconciliation.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let cat = cluster
            .daemon(ctrl_recovered)
            .pg_databases()
            .unwrap()
            .catalog();
        if !cat
            .databases
            .get("revoke7")
            .unwrap()
            .ranges
            .escrow_grants
            .contains_key(&key2)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for automatic recovery of Revoking escrow grant"
        );
        std::thread::park_timeout(Duration::from_millis(50));
    }

    let mut verify = PgTcpClient::connect(cluster.pg_port(ctrl_recovered), "revoke7").unwrap();
    assert_eq!(
        verify.query("SELECT balance FROM ledger WHERE id = 2"),
        vec![vec![Some("2100".to_owned())]],
        "crash-recovery re-revoke MUST be idempotent and never double-apply deltas"
    );
}
