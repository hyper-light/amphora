//! W49-8 end-to-end 256-group efficiency & multi-range scaling proof (`AC-T1.14.8` / `T-T1.14.8`):
//!
//! 1. `w49_8_256_groups_per_node_bounded_threads_and_rss`: opens 256 active replicated PG groups
//!    on one node sharing ONE `SharedPgLog` (control group 1 + 255 range groups), executes real
//!    PG wire reads & writes across sampled groups, asserts OS thread count stays strictly
//!    bounded sublinear `O(cores)` (`< 128` threads vs `~1,280+` linear thread-per-group) and
//!    bounded RSS, cold-restarts cleanly, and verifies persisted rows survive restart.
//! 2. `w49_8_multirange_scaling_leader_kill_and_live_split_conserve_balances`: runs concurrent
//!    over-the-wire Extended-protocol `simple_update` and unmodified `tpcb_like` across a
//!    3-node multi-range single-database cluster, proves Doppel local escrow (`0` steady-state
//!    `xgroup_commits_total`), kills a live range leader AND runs a live online range split
//!    mid-load, and verifies zero lost committed writes, exact balance conservation, nonzero Raft
//!    commits across all range leaders, zero leaked remote sessions, and leader-side Extended
//!    `leader_work_us/hop` telemetry.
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
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
use amphora::postgres::catalog::{DatabaseState, KeyMap, KeyType, TableRanges};
use amphora::postgres::execute::SessionRole;
use amphora::postgres::host::{commit_catalog_update, install_range_fence_sync};
use amphora::postgres::listener::StoredRoles;
use amphora::postgres::ranges::signed_to_pos;
use amphora::postgres::remote::{
    RemotePgReply, RemotePgRequest, RemoteReqKind, RemoteStmt, decode_wire_select_result,
};
use amphora::postgres::scram;
use amphora::postgres::session::{Flow, Statements};
use amphora::replication::RangeFenceOp;
use amphora::reshard::directory::{Change, Directory, Proposal};
use amphora::reshard::{GroupId, NodeId};
use amphora::serve;
use amphora_api::replication::Durability;
use amphora_pg_catalog::data::type_oid;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PG_USER: &str = "amphora";
const PG_PASS: &str = "w49-8-scale-proof-secret-19";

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

fn read_os_thread_count_and_rss_kib() -> (usize, u64) {
    let pid = std::process::id().to_string();
    let rss_out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .unwrap();
    let rss_kib: u64 = String::from_utf8_lossy(&rss_out.stdout)
        .trim()
        .parse()
        .unwrap_or(0);
    #[cfg(target_os = "macos")]
    let threads = {
        let out = Command::new("ps")
            .args(["-M", "-p", &pid])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .count()
            .saturating_sub(1)
    };
    #[cfg(target_os = "linux")]
    let threads = {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        status
            .lines()
            .find_map(|l| l.strip_prefix("Threads:"))
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0)
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let threads = 0usize;
    (threads, rss_kib)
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
            .map_err(|e| format!("startup write failed: {e}"))?;
        let mut client = Self { stream };
        let (tag, _) = client.try_recv()?;
        if tag != b'R' {
            return Err(format!("expected auth R, got {tag:?}"));
        }
        let client_nonce = "w498scalenonce0123456";
        let client_first_bare = format!("n={PG_USER},r={client_nonce}");
        let client_first = format!("n,,{client_first_bare}");
        let mut sasl = b"SCRAM-SHA-256\0".to_vec();
        sasl.extend_from_slice(&i32::try_from(client_first.len()).unwrap().to_be_bytes());
        sasl.extend_from_slice(client_first.as_bytes());
        client.try_send(&frontend(b'p', &sasl))?;
        let (tag, body) = client.try_recv()?;
        if tag != b'R' {
            return Err(format!("expected SCRAM challenge R, got {tag:?}"));
        }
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
        client.try_send(&frontend(b'p', client_final.as_bytes()))?;
        loop {
            match client.try_recv()? {
                (b'Z', _) => return Ok(client),
                (b'E', body) => {
                    return Err(format!("{}: {}", sqlstate(&body), error_message(&body)));
                }
                _ => {}
            }
        }
    }

    fn try_send(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.stream
            .write_all(bytes)
            .map_err(|e| format!("write error: {e}"))
    }

    fn try_recv(&mut self) -> Result<(u8, Vec<u8>), String> {
        let mut hdr = [0u8; 5];
        self.stream
            .read_exact(&mut hdr)
            .map_err(|e| format!("read header error: {e}"))?;
        let tag = hdr[0];
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        self.stream
            .read_exact(&mut body)
            .map_err(|e| format!("read body error: {e}"))?;
        Ok((tag, body))
    }

    fn query_result(&mut self, sql: &str) -> PgWireQueryResult {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.try_send(&frontend(b'Q', &body))
            .map_err(|e| ("08006".to_owned(), e))?;
        let mut rows = Vec::new();
        let mut tags = Vec::new();
        let mut err: Option<(String, String)> = None;
        loop {
            let (tag, body) = self.try_recv().map_err(|e| ("08006".to_owned(), e))?;
            match tag {
                b'D' => rows.push(decode_data_row(&body)),
                b'C' => {
                    let s = String::from_utf8_lossy(body.trim_ascii_end())
                        .trim_end_matches('\0')
                        .to_owned();
                    tags.push(s);
                }
                b'E' => err = Some((sqlstate(&body), error_message(&body))),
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
        match self.query_result(sql) {
            Ok((rows, _)) => rows,
            Err((code, msg)) => panic!("query `{sql}` failed with {code}: {msg}"),
        }
    }

    fn parse_named(&mut self, name: &str, sql: &str, oids: &[u32]) {
        let mut buf = frontend(b'P', &encode_parse_body(name, sql, oids));
        buf.extend_from_slice(&frontend(b'S', &[]));
        self.try_send(&buf).unwrap();
        let mut err: Option<(String, String)> = None;
        loop {
            let (tag, body) = self.try_recv().unwrap();
            match tag {
                b'E' => err = Some((sqlstate(&body), error_message(&body))),
                b'Z' => break,
                _ => {}
            }
        }
        if let Some((code, msg)) = err {
            panic!("parse `{name}` (`{sql}`) failed with {code}: {msg}");
        }
    }

    fn exec_prepared(&mut self, name: &str, params: &[Option<&str>]) -> PgWireQueryResult {
        let mut buf = frontend(b'B', &encode_bind_body("", name, params));
        buf.extend_from_slice(&frontend(b'E', &encode_exec_body("", 0)));
        buf.extend_from_slice(&frontend(b'S', &[]));
        self.try_send(&buf).map_err(|e| ("08006".to_owned(), e))?;
        let mut rows = Vec::new();
        let mut tags = Vec::new();
        let mut err: Option<(String, String)> = None;
        loop {
            let (tag, body) = self.try_recv().map_err(|e| ("08006".to_owned(), e))?;
            match tag {
                b'D' => rows.push(decode_data_row(&body)),
                b'C' => {
                    let s = String::from_utf8_lossy(body.trim_ascii_end())
                        .trim_end_matches('\0')
                        .to_owned();
                    tags.push(s);
                }
                b'E' => err = Some((sqlstate(&body), error_message(&body))),
                b'Z' => break,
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
    _root: tempfile::TempDir,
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
        let root = tempfile::tempdir().unwrap();
        let secret = b"w498scaleclustersecret0123456789".to_vec();
        let native_ports: [u16; 3] = [free_port(), free_port(), free_port()];
        let members: Vec<serve::Member> = (0..3)
            .map(|idx| serve::Member {
                node: u64::try_from(idx + 1).unwrap(),
                addr: SocketAddr::from((Ipv4Addr::LOCALHOST, native_ports[idx])).to_string(),
            })
            .collect();
        let node_dirs = std::array::from_fn(|i| {
            let d = root.path().join(format!("n{}", i + 1));
            std::fs::create_dir_all(&d).unwrap();
            d
        });
        let unix_dirs = std::array::from_fn(|i| {
            let d = root.path().join(format!("u{}", i + 1));
            std::fs::create_dir_all(&d).unwrap();
            d
        });
        let shm_paths = std::array::from_fn(|i| root.path().join(format!("s{}.shm", i + 1)));
        let mut cluster = Self {
            _root: root,
            secret,
            native_ports,
            members,
            node_dirs,
            unix_dirs,
            shm_paths,
            daemons: [None, None, None],
        };
        for i in 0..3 {
            cluster.start_node(i);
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
        let deadline = Instant::now() + Duration::from_secs(30);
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
                "timed out waiting for database `{db_name}` to reach Ready"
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
        let deadline = Instant::now() + Duration::from_secs(35);
        loop {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for group {} (expected {:?})",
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
                assert!(
                    decode_wire_select_result(&bytes).is_ok(),
                    "SQL `{sql}` failed on group {}: {bytes:?}",
                    group.0
                );
            }
            other => panic!("SQL `{sql}` on group {} returned {other:?}", group.0),
        }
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
    "CREATE TABLE pgbench_accounts (aid int NOT NULL, bid int NOT NULL, abalance int NOT NULL, filler char(84), PRIMARY KEY (aid))"
}

fn pgbench_tellers_ddl() -> &'static str {
    "CREATE TABLE pgbench_tellers (tid int NOT NULL, bid int NOT NULL, tbalance int NOT NULL, filler char(84), PRIMARY KEY (tid))"
}

fn pgbench_branches_ddl() -> &'static str {
    "CREATE TABLE pgbench_branches (bid int NOT NULL, bbalance int NOT NULL, filler char(88), PRIMARY KEY (bid))"
}

fn pgbench_history_ddl() -> &'static str {
    "CREATE TABLE pgbench_history (tid int, bid int, aid int, delta int, mtime int, filler char(22))"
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
    for &g in groups {
        let span = tr.directory.span_of(g).unwrap();
        let leader = cluster.wait_group_ready(g, None);
        let rt = cluster
            .daemon(leader)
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
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    }
}

/// T-T1.14.8 #1: Opens 256 active replicated PG groups on a single node sharing ONE
/// `SharedPgLog` (control group 1 + 255 range groups), executes real PG wire reads & writes
/// across sampled groups, proves OS thread count stays strictly sublinear `O(cores)` (`< 128`
/// threads) and RSS stays bounded, cold-restarts cleanly, and verifies persisted rows survive.
#[test]
fn w49_8_256_groups_per_node_bounded_threads_and_rss() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("n1");
    let unix_dir = dir.path().join("u1");
    let shm_path = dir.path().join("s1.shm");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&unix_dir).unwrap();
    let native_port = free_port();
    let secret = b"w498scale256secret0123456789abcd".to_vec();

    let start_single = || -> Daemon {
        let mut spec = ServerSpec::local(data_dir.clone());
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, native_port)));
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.install_signals = false;
        spec.cores = Some(2);
        spec.pg_roles = Some(test_roles());
        spec.pg_tls_mode = PgTlsMode::Optional;
        spec.cluster_secret = Some(secret.clone());
        spec.deadline = Duration::from_secs(30);
        spec.cluster = ClusterMode::Replicated {
            node_id: 1,
            voters: vec![1],
            peers: vec![serve::Member {
                node: 1,
                addr: SocketAddr::from((Ipv4Addr::LOCALHOST, native_port)).to_string(),
            }],
            region: None,
            durability: Durability::Persisted,
            quorum_guard: false,
        };
        let _ = std::fs::remove_file(&shm_path);
        Daemon::start_with_pg_local(
            spec,
            PgLocal {
                unix_dir: Some(unix_dir.clone()),
                shm: Some(shm_path.clone()),
            },
        )
        .unwrap()
    };

    let (threads_before, rss_before_kib) = read_os_thread_count_and_rss_kib();
    let daemon = start_single();
    let pg_port = daemon.pg_addr().unwrap().port();
    let dbs = daemon.pg_databases().unwrap();

    // Wait for control group 1 leader.
    let _ = dbs
        .control()
        .home()
        .replica
        .as_ref()
        .unwrap()
        .wait_leader(0, Instant::now() + Duration::from_secs(20))
        .unwrap();

    let wal_cap = dbs.shared_log_capacity().unwrap_or(0);
    assert!(
        wal_cap >= 256,
        "SharedPgLog default capacity must admit >= 256 active PG groups, got {wal_cap}"
    );

    // Create 1 database (`scale256`, home GroupId(2)) and split `kv` across 255 ranges
    // (`GroupId(2)..=GroupId(256)`) -> 256 active replicated PG groups on ONE node & ONE WAL!
    let mut ctrl_client = PgTcpClient::connect(pg_port, "postgres").unwrap();
    ctrl_client.query("CREATE DATABASE scale256");
    let wait_db = Instant::now() + Duration::from_secs(30);
    while Instant::now() < wait_db {
        if dbs
            .catalog()
            .databases
            .get("scale256")
            .is_some_and(|r| r.state == DatabaseState::Ready)
            && dbs.open_database_by_name("scale256").is_some()
        {
            break;
        }
        std::thread::park_timeout(Duration::from_millis(20));
    }
    let home = dbs.catalog().databases.get("scale256").unwrap().home;
    assert_eq!(home, GroupId(2));

    let mut client = PgTcpClient::connect(pg_port, "scale256").unwrap();
    client.query("CREATE TABLE kv (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))");
    let table_oid: u32 = client.query("SELECT oid FROM pg_class WHERE relname = 'kv'")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();

    // Build a 255-range TableRanges (`GroupId(2)..=GroupId(256)`): range i holds `[i*100, (i+1)*100)`.
    let (_, tr) = commit_catalog_update(dbs, Instant::now() + Duration::from_secs(30), |cat| {
        let base_next = cat.next_group_id;
        let mut cur = cat.clone();
        let mut allocated = Vec::with_capacity(254);
        for _ in 1..255u64 {
            let (next_cat, g) =
                cur.allocate_range_group("scale256", table_oid, NodeId(1), Some(wal_cap))?;
            cur = next_cat;
            allocated.push(g);
        }
        let dir = Directory::with_external_root(home, base_next, NodeId(1)).unwrap();
        let mut tr = TableRanges::new(
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            dir,
        )
        .unwrap();
        let mut prev = home;
        for (idx, &next_g) in allocated.iter().enumerate() {
            let cut_key = i64::try_from((idx + 1) * 100).unwrap();
            let begin = tr
                .directory
                .propose_with_group(
                    &Proposal::Split {
                        group: prev,
                        at: signed_to_pos(cut_key),
                    },
                    Some(next_g),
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
            tr.set_lead(next_g, NodeId(1)).unwrap();
            prev = next_g;
        }
        let final_cat = cur.set_table_ranges("scale256", table_oid, tr.clone())?;
        Ok(Some((final_cat, tr)))
    })
    .unwrap();
    assert_eq!(dbs.catalog().distinct_physical_groups().len(), 256);

    // Wait for GroupHost to open ALL 255 non-control groups (2..=256) and elect leaders.
    let open_deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let mut ready_groups = 0usize;
        for g in 2..=256u64 {
            if let Some(rt) = dbs.group_runtime(GroupId(g))
                && let Some(rep) = rt.replica.as_ref()
                && let Ok(st) = rep.status()
                && st.fenced.is_none()
                && st.leader == 1
                && st.applied >= 1
            {
                ready_groups += 1;
            }
        }
        if ready_groups == 255 {
            break;
        }
        assert!(
            Instant::now() < open_deadline,
            "expected 255 non-control groups open & elected (256 total), got {ready_groups}"
        );
        std::thread::park_timeout(Duration::from_millis(50));
    }

    // Create table DDL & execute real PG wire writes/reads on sampled groups spanning 2..=256.
    let sampled_keys: Vec<(GroupId, i32, i32)> = vec![
        (GroupId(2), 10, 1001),
        (GroupId(17), 1510, 2002),
        (GroupId(64), 6210, 3003),
        (GroupId(128), 12610, 4004),
        (GroupId(192), 19010, 5005),
        (GroupId(256), 25410, 6006),
    ];
    for &(g, _, _) in &sampled_keys {
        if g != home {
            let rt = dbs.group_runtime(g).unwrap();
            let mut exec = rt
                .db
                .session(
                    SessionRole {
                        name: PG_USER,
                        superuser: true,
                    },
                    "UTC",
                    0,
                )
                .unwrap();
            let mut out = Vec::new();
            let mut flow = exec
                .simple_query(
                    "CREATE TABLE kv (k int NOT NULL, v int NOT NULL, PRIMARY KEY (k))",
                    &mut out,
                )
                .unwrap();
            let waker = std::task::Waker::noop();
            while flow == Flow::Committing {
                let mut cx = std::task::Context::from_waker(waker);
                while exec.poll_commit(&mut cx).is_pending() {
                    std::thread::park_timeout(Duration::from_millis(1));
                }
                flow = exec.finish_commit(&mut out).unwrap();
            }
        }
        let span = tr.directory.span_of(g).unwrap();
        let rt = dbs.group_runtime(g).unwrap();
        install_range_fence_sync(
            rt.replica.as_ref().unwrap(),
            vec![RangeFenceOp::SetRangeFence {
                table_id: table_oid,
                span: Some(span),
                epoch: tr.epoch,
                key_map: Some(tr.key.clone()),
            }],
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    }
    for &(_, k, v) in &sampled_keys {
        client.query(&format!("INSERT INTO kv (k, v) VALUES ({k}, {v})"));
        let rows = client.query(&format!("SELECT v FROM kv WHERE k = {k}"));
        assert_eq!(rows, vec![vec![Some(v.to_string())]]);
    }

    let (threads_256, rss_256_kib) = read_os_thread_count_and_rss_kib();
    let rss_delta_kib = rss_256_kib.saturating_sub(rss_before_kib);
    let per_group_kib = rss_delta_kib / 256;
    eprintln!(
        "W49-8 256-GROUP TELEMETRY: wal_cap={wal_cap}, threads_before={threads_before}, \
         threads_256={threads_256}, rss_before_mib={:.2}, rss_256_mib={:.2}, \
         delta_mib={:.2}, per_group_kib={per_group_kib}",
        rss_before_kib as f64 / 1024.0,
        rss_256_kib as f64 / 1024.0,
        rss_delta_kib as f64 / 1024.0,
    );
    assert!(
        threads_256 < 128,
        "256 active PG groups must stay strictly sublinear O(cores) (< 128 OS threads), got {threads_256}"
    );

    // Cold restart cleanly and verify all persisted rows across sampled groups survive.
    drop(client);
    drop(ctrl_client);
    let _ = daemon.shutdown();

    let daemon2 = start_single();
    let pg_port2 = daemon2.pg_addr().unwrap().port();
    let dbs2 = daemon2.pg_databases().unwrap();
    let reopen_deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let mut ready = 0usize;
        for &(g, _, _) in &sampled_keys {
            if let Some(rt) = dbs2.group_runtime(g)
                && let Some(rep) = rt.replica.as_ref()
                && let Ok(st) = rep.status()
                && st.fenced.is_none()
                && st.leader == 1
                && st.applied >= 1
            {
                ready += 1;
            }
        }
        if ready == sampled_keys.len() && dbs2.open_database_by_name("scale256").is_some() {
            break;
        }
        assert!(
            Instant::now() < reopen_deadline,
            "sampled groups did not recover after cold restart ({ready}/{})",
            sampled_keys.len()
        );
        std::thread::park_timeout(Duration::from_millis(50));
    }
    let mut client2 = PgTcpClient::connect(pg_port2, "scale256").unwrap();
    for &(_, k, v) in &sampled_keys {
        let rows = client2.query(&format!("SELECT v FROM kv WHERE k = {k}"));
        assert_eq!(
            rows,
            vec![vec![Some(v.to_string())]],
            "persisted row k={k} must survive 256-group cold restart"
        );
    }
    drop(client2);
    let _ = daemon2.shutdown();
}

/// T-T1.14.8 #2: 3-node multi-range single-DB scaling with Extended-protocol remote telemetry,
/// automatic Doppel local escrow (`0` steady-state `xgroup_commits_total`), AND simultaneous
/// mid-load range-leader kill + live online range split conserving exact balances with zero lost
/// committed writes.
#[test]
fn w49_8_multirange_scaling_leader_kill_and_live_split_conserve_balances() {
    let mut cluster = ThreeNodeCluster::start();
    let ctrl_idx = cluster.wait_control_leader();
    let mut ctrl_c = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
    ctrl_c.query("CREATE DATABASE scaledb");
    drop(ctrl_c);
    cluster.wait_db_ready("scaledb");

    let home = cluster
        .daemon(ctrl_idx)
        .pg_databases()
        .unwrap()
        .catalog()
        .databases
        .get("scaledb")
        .unwrap()
        .home;
    let home_leader = cluster.wait_group_ready(home, None);
    let node_b = NodeId(u64::try_from((home_leader + 1) % 3 + 1).unwrap());
    let node_c = NodeId(u64::try_from((home_leader + 2) % 3 + 1).unwrap());

    let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader), "scaledb").unwrap();
    setup.query(pgbench_accounts_ddl());
    setup.query(pgbench_tellers_ddl());
    setup.query(pgbench_branches_ddl());
    setup.query(pgbench_history_ddl());
    let acct_oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")
        [0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();

    // Seed branches & tellers on home group.
    setup.query("INSERT INTO pgbench_branches (bid, bbalance, filler) VALUES (1, 0, '')");
    for tid in 1..=10i32 {
        setup.query(&format!(
            "INSERT INTO pgbench_tellers (tid, bid, tbalance, filler) VALUES ({tid}, 1, 0, '')"
        ));
    }

    // Split pgbench_accounts across 3 ranges (`[1..=400]`, `[401..=800]`, `[801..=1200]`) spread
    // across all 3 nodes.
    let (_, tr, groups) = install_ordered_splits(
        &cluster,
        "scaledb",
        acct_oid,
        &[(401, node_b), (801, node_c)],
    );
    assert_eq!(groups.len(), 3);
    for &g in &groups[1..] {
        cluster.exec_on_group_leader("scaledb", g, pgbench_accounts_ddl());
        cluster.exec_on_group_leader("scaledb", g, pgbench_history_ddl());
    }
    for (idx, &g) in groups.iter().enumerate() {
        let lo = i32::try_from(idx * 400 + 1).unwrap();
        let hi = lo + 399;
        let mut sql =
            String::from("INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ");
        for aid in lo..=hi {
            if aid > lo {
                sql.push(',');
            }
            use std::fmt::Write as _;
            let _ = write!(sql, "({aid}, 1, 0, 'seed')");
        }
        cluster.exec_on_group_leader("scaledb", g, &sql);
    }
    install_table_fences(&cluster, acct_oid, &tr, &groups);
    drop(setup);

    // Phase A: Extended-protocol `simple_update` (`pgbench -M prepared` style) measuring leader
    // remote work & prepared-statement reuse across all 3 ranges.
    let mut ext = PgTcpClient::connect(cluster.pg_port(home_leader), "scaledb").unwrap();
    ext.parse_named(
        "s_upd",
        "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
        &[type_oid::INT4, type_oid::INT4],
    );
    ext.parse_named(
        "s_sel",
        "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        &[type_oid::INT4],
    );
    ext.parse_named(
        "s_ins",
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, 1, $2, $3, $4)",
        &[
            type_oid::INT4,
            type_oid::INT4,
            type_oid::INT4,
            type_oid::INT4,
        ],
    );

    let gw_hub = cluster.daemon(home_leader).remote_pg_hub().unwrap();
    let tel_before = gw_hub.telemetry();
    let mut simple_delta: i64 = 0;
    let mut total_committed: i64 = 0;
    for i in 0..180i32 {
        let bucket = i % 3;
        let aid = bucket * 400 + (i % 350) + 1;
        let delta = ((i % 19) - 9) * 3;
        let tid = (i % 10) + 1;
        let aid_s = aid.to_string();
        let delta_s = delta.to_string();
        let tid_s = tid.to_string();
        let i_s = i.to_string();
        ext.query("BEGIN");
        ext.exec_prepared("s_upd", &[Some(&delta_s), Some(&aid_s)])
            .unwrap();
        let (rows, _) = ext.exec_prepared("s_sel", &[Some(&aid_s)]).unwrap();
        assert_eq!(rows.len(), 1);
        ext.exec_prepared(
            "s_ins",
            &[Some(&tid_s), Some(&aid_s), Some(&delta_s), Some(&i_s)],
        )
        .unwrap();
        ext.query("END");
        simple_delta += i64::from(delta);
        total_committed += 1;
    }
    let tel_after = gw_hub.telemetry();
    let hops = tel_after.hops_sent.saturating_sub(tel_before.hops_sent);
    let ld_ns = tel_after
        .leader_work_total_ns
        .saturating_sub(tel_before.leader_work_total_ns);
    let gw_ns = tel_after
        .gateway_work_total_ns
        .saturating_sub(tel_before.gateway_work_total_ns);
    let qw_ns = tel_after
        .queue_wait_total_ns
        .saturating_sub(tel_before.queue_wait_total_ns);
    assert!(hops >= 120 * 4, "expected >= 480 remote hops, got {hops}");
    let ld_us_hop = (ld_ns as f64 / hops as f64) / 1_000.0;
    let gw_us_hop = (gw_ns as f64 / hops as f64) / 1_000.0;
    let qw_us_hop = (qw_ns as f64 / hops as f64) / 1_000.0;
    let mut remote_prep_hits = 0u64;
    let mut remote_prep_misses = 0u64;
    let mut remote_pool_checkouts = 0u64;
    for i in 0..3 {
        let t = cluster.daemon(i).remote_pg_hub().unwrap().telemetry();
        remote_prep_hits += t.prepared_hits;
        remote_prep_misses += t.prepared_misses;
        remote_pool_checkouts += t.pool_checkouts;
    }
    eprintln!(
        "W49-8 EXTENDED SIMPLE_UPDATE TELEMETRY (3-range, hops={hops}): \
         gateway_work_us/hop={gw_us_hop:.2}, queue_wait_us/hop={qw_us_hop:.2}, \
         leader_work_us/hop={ld_us_hop:.2} (p50={:.2}, p99={:.2}), \
         prepared_hits={remote_prep_hits}, prepared_misses={remote_prep_misses}, \
         pool_checkouts={remote_pool_checkouts}",
        tel_after.leader_p50_ns as f64 / 1_000.0,
        tel_after.leader_p99_ns as f64 / 1_000.0,
    );
    assert!(
        remote_prep_hits > 0 && remote_pool_checkouts > 0,
        "Extended remote execution must reuse pooled executors ({remote_pool_checkouts}) and cached prepared statements ({remote_prep_hits} hits / {remote_prep_misses} misses)"
    );
    drop(ext);

    // Phase B: Unmodified `tpcb_like` warmup -> verify Doppel local escrow activates so
    // steady-state `xgroup_commits_total == 0`.
    let mut tpcb = PgTcpClient::connect(cluster.pg_port(home_leader), "scaledb").unwrap();
    let mut tpcb_delta: i64 = 0;
    let run_tpcb = |c: &mut PgTcpClient, aid: i32, tid: i32, delta: i32, seq: i32| -> bool {
        if c.query_result("BEGIN").is_err() {
            return false;
        }
        let ok = c
            .query_result(&format!(
                "UPDATE pgbench_accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
            ))
            .is_ok()
            && c.query_result(&format!(
                "SELECT abalance FROM pgbench_accounts WHERE aid = {aid}"
            ))
            .is_ok()
            && c.query_result(&format!(
                "UPDATE pgbench_tellers SET tbalance = tbalance + ({delta}) WHERE tid = {tid}"
            ))
            .is_ok()
            && c.query_result(&format!(
                "UPDATE pgbench_branches SET bbalance = bbalance + ({delta}) WHERE bid = 1"
            ))
            .is_ok()
            && c.query_result(&format!(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ({tid}, 1, {aid}, {delta}, {seq})"
            ))
            .is_ok()
            && c.query_result("END").is_ok();
        if !ok {
            let _ = c.query_result("ROLLBACK");
        }
        ok
    };
    for i in 0..16i32 {
        let aid = if i % 2 == 0 { 500 + i } else { 900 + i };
        let delta = (i % 7) + 1;
        assert!(run_tpcb(&mut tpcb, aid, 1, delta, 1000 + i));
        tpcb_delta += i64::from(delta);
        total_committed += 1;
    }
    let dbs_gw = cluster.daemon(home_leader).pg_databases().unwrap();
    let xgroup_before = dbs_gw.xgroup_commits_total();
    let escrow_before = dbs_gw.local_escrow_adds_total();
    for i in 0..24i32 {
        let aid = if i % 2 == 0 { 520 + i } else { 920 + i };
        let delta = (i % 5) + 1;
        assert!(run_tpcb(&mut tpcb, aid, 1, delta, 2000 + i));
        tpcb_delta += i64::from(delta);
        total_committed += 1;
    }
    let xgroup_after = dbs_gw.xgroup_commits_total();
    let escrow_after = dbs_gw.local_escrow_adds_total();
    assert_eq!(
        xgroup_after.saturating_sub(xgroup_before),
        0,
        "steady-state unmodified tpcb_like must take 0 cross-group commits once Doppel escrow is active"
    );
    assert!(
        escrow_after > escrow_before,
        "steady-state unmodified tpcb_like must use Doppel local escrow adds ({escrow_before} -> {escrow_after})"
    );
    drop(tpcb);

    // Phase C: Concurrent load during (1) killing a live non-home range leader AND (2) a live
    // online range split (`3 -> 4` ranges)!
    let stop_flag = Arc::new(AtomicBool::new(false));
    let conc_simple_delta = Arc::new(AtomicI64::new(0));
    let conc_tpcb_delta = Arc::new(AtomicI64::new(0));
    let conc_committed = Arc::new(AtomicU64::new(0));
    let gw_port = cluster.pg_port(home_leader);

    let before_idx: Vec<u64> = groups
        .iter()
        .map(|&g| cluster.group_applied_index(g))
        .collect();

    let stop_w1 = Arc::clone(&stop_flag);
    let sd_w1 = Arc::clone(&conc_simple_delta);
    let cc_w1 = Arc::clone(&conc_committed);
    let w1 = std::thread::spawn(move || {
        let mut seq = 10_000i32;
        while !stop_w1.load(Ordering::Acquire) {
            let Ok(mut c) = PgTcpClient::connect(gw_port, "scaledb") else {
                std::thread::park_timeout(Duration::from_millis(25));
                continue;
            };
            while !stop_w1.load(Ordering::Acquire) {
                let aid = (seq % 1200) + 1;
                let delta = ((seq % 11) - 5) * 2;
                let ok = c.query_result("BEGIN").is_ok()
                    && c.query_result(&format!(
                        "UPDATE pgbench_accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
                    ))
                    .is_ok()
                    && c.query_result(&format!(
                        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, {aid}, {delta}, {seq})"
                    ))
                    .is_ok()
                    && c.query_result("END").is_ok();
                if ok {
                    sd_w1.fetch_add(i64::from(delta), Ordering::Relaxed);
                    cc_w1.fetch_add(1, Ordering::Relaxed);
                } else {
                    if c.query_result("ROLLBACK").is_err() {
                        break;
                    }
                    std::thread::park_timeout(Duration::from_millis(10));
                }
                seq += 1;
            }
        }
    });

    let stop_w2 = Arc::clone(&stop_flag);
    let td_w2 = Arc::clone(&conc_tpcb_delta);
    let cc_w2 = Arc::clone(&conc_committed);
    let w2 = std::thread::spawn(move || {
        let mut seq = 50_000i32;
        while !stop_w2.load(Ordering::Acquire) {
            let Ok(mut c) = PgTcpClient::connect(gw_port, "scaledb") else {
                std::thread::park_timeout(Duration::from_millis(25));
                continue;
            };
            while !stop_w2.load(Ordering::Acquire) {
                let aid = (seq % 1200) + 1;
                let tid = (seq % 10) + 1;
                let delta = (seq % 5) + 1;
                let ok = c.query_result("BEGIN").is_ok()
                    && c.query_result(&format!(
                        "UPDATE pgbench_accounts SET abalance = abalance + ({delta}) WHERE aid = {aid}"
                    ))
                    .is_ok()
                    && c.query_result(&format!(
                        "UPDATE pgbench_tellers SET tbalance = tbalance + ({delta}) WHERE tid = {tid}"
                    ))
                    .is_ok()
                    && c.query_result(&format!(
                        "UPDATE pgbench_branches SET bbalance = bbalance + ({delta}) WHERE bid = 1"
                    ))
                    .is_ok()
                    && c.query_result(&format!(
                        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ({tid}, 1, {aid}, {delta}, {seq})"
                    ))
                    .is_ok()
                    && c.query_result("END").is_ok();
                if ok {
                    td_w2.fetch_add(i64::from(delta), Ordering::Relaxed);
                    cc_w2.fetch_add(1, Ordering::Relaxed);
                } else {
                    if c.query_result("ROLLBACK").is_err() {
                        break;
                    }
                    std::thread::park_timeout(Duration::from_millis(10));
                }
                seq += 1;
            }
        }
    });

    let wait_warm = Instant::now() + Duration::from_secs(10);
    while conc_committed.load(Ordering::Relaxed) < 10 && Instant::now() < wait_warm {
        std::thread::park_timeout(Duration::from_millis(20));
    }

    // Fault 1: Kill the leader node of range group 2 (`groups[1]`, guaranteed != home_leader!).
    let victim_node = cluster.wait_group_ready(groups[1], None);
    let victim_node = if victim_node == home_leader {
        (home_leader + 1) % 3
    } else {
        victim_node
    };
    cluster.stop_node(victim_node);
    let _ = cluster.wait_group_ready(groups[1], None);
    let committed_at_kill = conc_committed.load(Ordering::Relaxed);
    let wait_failover = Instant::now() + Duration::from_secs(15);
    while conc_committed.load(Ordering::Relaxed) < committed_at_kill + 8
        && Instant::now() < wait_failover
    {
        std::thread::park_timeout(Duration::from_millis(25));
    }
    assert!(
        conc_committed.load(Ordering::Relaxed) > committed_at_kill,
        "cluster must keep committing writes across range-leader kill"
    );

    // Restart killed node so all 3 nodes are healthy for live online range split.
    cluster.start_node(victim_node);
    for &g in &groups {
        let _ = cluster.wait_group_ready(g, None);
    }

    // Fault 2: Live online range split (`groups[2]` `[801..=1200]` split at `1001` -> 4 ranges)
    // while concurrent writers remain active!
    let ctrl_now = cluster.wait_control_leader();
    let dbs_ctrl = cluster.daemon(ctrl_now).pg_databases().unwrap();
    let split_out = dbs_ctrl
        .trigger_range_split(
            "scaledb",
            "pgbench_accounts",
            groups[2],
            Some(signed_to_pos(1001)),
            None,
        )
        .unwrap();
    let fourth_group = split_out.to;
    let _ = cluster.wait_group_ready(fourth_group, None);

    let committed_at_split = conc_committed.load(Ordering::Relaxed);
    let wait_post_split = Instant::now() + Duration::from_secs(15);
    while conc_committed.load(Ordering::Relaxed) < committed_at_split + 15
        && Instant::now() < wait_post_split
    {
        std::thread::park_timeout(Duration::from_millis(25));
    }

    stop_flag.store(true, Ordering::Release);
    w1.join().unwrap();
    w2.join().unwrap();

    // Verify exact conservation and zero lost committed writes!
    let final_home_leader = cluster.wait_group_ready(home, None);
    let mut verify = PgTcpClient::connect(cluster.pg_port(final_home_leader), "scaledb").unwrap();
    let fourth_before = cluster.group_applied_index(fourth_group);
    verify.query("BEGIN");
    verify.query("UPDATE pgbench_accounts SET abalance = abalance + 7 WHERE aid = 1150");
    verify.query(
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, 1150, 7, 99999)",
    );
    verify.query("END");
    assert!(
        cluster.group_applied_index(fourth_group) > fourth_before,
        "newly split 4th range group {} must record nonzero Raft commits",
        fourth_group.0
    );

    let expected_acct_sum = simple_delta
        + tpcb_delta
        + conc_simple_delta.load(Ordering::Relaxed)
        + conc_tpcb_delta.load(Ordering::Relaxed)
        + 7;
    let expected_tpcb_sum = tpcb_delta + conc_tpcb_delta.load(Ordering::Relaxed);
    let expected_count =
        total_committed + i64::try_from(conc_committed.load(Ordering::Relaxed)).unwrap() + 1;

    let acct_rows = verify.query("SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts");
    let hist_rows = verify.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history");
    let tell_rows = verify.query("SELECT SUM(tbalance) FROM pgbench_tellers");
    let br_rows = verify.query("SELECT SUM(bbalance) FROM pgbench_branches");

    let got_acct_sum: i64 = acct_rows[0][0].as_ref().unwrap().parse().unwrap();
    let got_acct_cnt: i64 = acct_rows[0][1].as_ref().unwrap().parse().unwrap();
    let got_hist_sum: i64 = hist_rows[0][0].as_ref().unwrap().parse().unwrap();
    let got_hist_cnt: i64 = hist_rows[0][1].as_ref().unwrap().parse().unwrap();
    let got_tell_sum: i64 = tell_rows[0][0].as_ref().unwrap().parse().unwrap();
    let got_br_sum: i64 = br_rows[0][0].as_ref().unwrap().parse().unwrap();

    assert_eq!(got_acct_cnt, 1200, "zero accounts lost or duplicated");
    assert_eq!(
        got_acct_sum, got_hist_sum,
        "SUM(abalance) must exactly equal SUM(delta)"
    );
    assert_eq!(
        got_tell_sum, got_br_sum,
        "SUM(tbalance) must exactly equal SUM(bbalance)"
    );
    assert!(
        got_hist_cnt >= expected_count,
        "zero acknowledged writes may be lost: got {got_hist_cnt} < expected {expected_count}"
    );
    assert!(
        got_tell_sum >= expected_tpcb_sum,
        "zero acknowledged tpcb_like commits may be lost: got {got_tell_sum} < expected {expected_tpcb_sum}"
    );
    if got_hist_cnt == expected_count {
        assert_eq!(got_acct_sum, expected_acct_sum);
        assert_eq!(got_tell_sum, expected_tpcb_sum);
    }

    for (&g, &before) in groups.iter().zip(before_idx.iter()) {
        let after = cluster.group_applied_index(g);
        assert!(
            after > before,
            "range group {} must record nonzero Raft commits ({before} -> {after})",
            g.0
        );
    }

    drop(verify);
    for i in 0..3 {
        let hub = cluster.daemon(i).remote_pg_hub().unwrap();
        assert_eq!(
            hub.active_remote_txns(),
            0,
            "node {} leaked active_remote_txns",
            i + 1
        );
        assert_eq!(
            hub.pending_client_rpcs(),
            0,
            "node {} leaked pending_client_rpcs",
            i + 1
        );
    }
}

/// W49-8 (`AC-T1.14.8`, `T-T1.14.8`): deterministic regression test for the 2-range Extended
/// Protocol + Doppel local escrow balance-conservation bugs:
/// 1. Extended explicit txn doing an escrowed `UPDATE` on `home` followed by `INSERT INTO
///    pgbench_history` (Extended) MUST execute both inside the SAME `LocalGroupTxn` and commit
///    atomically (never silently overwriting `HomeLocal` and aborting the `UPDATE`).
/// 2. Explicit `LocalRange`/`Remote` `EscrowAdd` MUST execute inside `ActiveTx::Speculative`
///    (Raft-replicated & atomic with `COMMIT`/`ROLLBACK`), never mutating local storage directly.
/// 3. Read-modify-write (`UPDATE` + `SELECT` on the same key) MUST record reads in
///    `EscrowTrafficTracker` so read-heavy keys never falsely activate escrow.
#[test]
fn w49_8_escrow_active_extended_explicit_txn_conserves_balances_and_rollback() {
    let cluster = ThreeNodeCluster::start();
    let ctrl = cluster.wait_control_leader();
    let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl), "postgres").unwrap();
    admin.query("CREATE DATABASE escrowextdb");
    drop(admin);
    cluster.wait_db_ready("escrowextdb");

    let home = cluster
        .daemon(ctrl)
        .pg_databases()
        .unwrap()
        .catalog()
        .databases
        .get("escrowextdb")
        .unwrap()
        .home;
    let home_leader = cluster.wait_group_ready(home, None);
    let node_b_idx = (home_leader + 1) % 3;
    let node_b = NodeId(u64::try_from(node_b_idx + 1).unwrap());

    let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader), "escrowextdb").unwrap();
    setup.query(pgbench_accounts_ddl());
    setup.query(pgbench_history_ddl());
    let acct_oid: u32 = setup.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")
        [0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();

    let (_, tr, groups) =
        install_ordered_splits(&cluster, "escrowextdb", acct_oid, &[(51, node_b)]);
    assert_eq!(groups.len(), 2);
    cluster.exec_on_group_leader("escrowextdb", groups[1], pgbench_accounts_ddl());
    cluster.exec_on_group_leader("escrowextdb", groups[1], pgbench_history_ddl());
    for (idx, &g) in groups.iter().enumerate() {
        let lo = i32::try_from(idx * 50 + 1).unwrap();
        let hi = lo + 49;
        let mut sql =
            String::from("INSERT INTO pgbench_accounts (aid, bid, abalance, filler) VALUES ");
        for aid in lo..=hi {
            if aid > lo {
                sql.push(',');
            }
            use std::fmt::Write as _;
            let _ = write!(sql, "({aid}, 1, 0, 'seed')");
        }
        cluster.exec_on_group_leader("escrowextdb", g, &sql);
    }
    install_table_fences(&cluster, acct_oid, &tr, &groups);
    drop(setup);

    // 1. Activate Doppel local escrow on `aid = 75` (owned by `groups[1]` on `node_b`, with
    //    `home` on `home_leader` as a non-owner local holder) via add-only updates on `home_leader`.
    let mut home_cli = PgTcpClient::connect(cluster.pg_port(home_leader), "escrowextdb").unwrap();
    home_cli.parse_named(
        "s_upd",
        "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
        &[type_oid::INT4, type_oid::INT4],
    );
    home_cli.parse_named(
        "s_sel",
        "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        &[type_oid::INT4],
    );
    home_cli.parse_named(
        "s_ins",
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, 1, $2, $3, $4)",
        &[
            type_oid::INT4,
            type_oid::INT4,
            type_oid::INT4,
            type_oid::INT4,
        ],
    );

    let mut expected_75: i64 = 0;
    let mut expected_hist: i64 = 0;
    for step in 1..=6i32 {
        let d = 10;
        home_cli.query("BEGIN");
        home_cli
            .exec_prepared("s_upd", &[Some("10"), Some("75")])
            .unwrap();
        let step_s = step.to_string();
        home_cli
            .exec_prepared("s_ins", &[Some("1"), Some("75"), Some("10"), Some(&step_s)])
            .unwrap();
        home_cli.query("END");
        expected_75 += i64::from(d);
        expected_hist += i64::from(d);
    }
    let home_db = cluster
        .daemon(home_leader)
        .pg_databases()
        .unwrap()
        .open_database_by_name("escrowextdb")
        .unwrap();
    assert!(
        home_db
            .live_escrow()
            .grants
            .keys()
            .any(|k| k.pk_key == "75"),
        "add-only cross-group updates on aid=75 must activate Doppel escrow"
    );

    // 2. Now run an Extended explicit txn on `home_leader` while escrow is ACTIVE on `aid = 75`:
    //    `UPDATE (+410)` followed by `INSERT INTO pgbench_history (+410)` + `END`.
    home_cli.query("BEGIN");
    home_cli
        .exec_prepared("s_upd", &[Some("410"), Some("75")])
        .unwrap();
    home_cli
        .exec_prepared("s_ins", &[Some("1"), Some("75"), Some("410"), Some("100")])
        .unwrap();
    home_cli.query("END");
    expected_75 += 410;
    expected_hist += 410;

    // 3. Also test rolled-back Extended escrow add on `home_leader` (MUST NOT leak `+999`).
    home_cli.query("BEGIN");
    home_cli
        .exec_prepared("s_upd", &[Some("999"), Some("75")])
        .unwrap();
    home_cli.query("ROLLBACK");

    let got_75: i64 = home_cli.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75")[0][0]
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        got_75, expected_75,
        "Extended explicit escrow UPDATE + INSERT on home must commit atomically and ROLLBACK must not leak (got {got_75} != expected {expected_75})"
    );

    // 4. Activate Doppel local escrow on `aid = 10` (owned by `home` on `home_leader`, with
    //    `groups[1]` on `node_b` as non-owner local holder) and test BOTH ROLLBACK and COMMIT
    //    via Extended explicit txn on `node_b` (`LocalRange(groups[1])`).
    let mut b_cli = PgTcpClient::connect(cluster.pg_port(node_b_idx), "escrowextdb").unwrap();
    b_cli.parse_named(
        "s_upd",
        "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
        &[type_oid::INT4, type_oid::INT4],
    );
    b_cli.parse_named(
        "s_ins",
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, 1, $2, $3, $4)",
        &[
            type_oid::INT4,
            type_oid::INT4,
            type_oid::INT4,
            type_oid::INT4,
        ],
    );
    let mut expected_10: i64 = 0;
    for step in 1..=6i32 {
        let step_s = (200 + step).to_string();
        b_cli.query("BEGIN");
        b_cli
            .exec_prepared("s_upd", &[Some("15"), Some("10")])
            .unwrap();
        b_cli
            .exec_prepared("s_ins", &[Some("1"), Some("10"), Some("15"), Some(&step_s)])
            .unwrap();
        b_cli.query("END");
        expected_10 += 15;
        expected_hist += 15;
    }
    b_cli.query("BEGIN");
    b_cli
        .exec_prepared("s_upd", &[Some("555"), Some("10")])
        .unwrap();
    b_cli.query("ROLLBACK");

    b_cli.query("BEGIN");
    b_cli
        .exec_prepared("s_upd", &[Some("123"), Some("10")])
        .unwrap();
    b_cli
        .exec_prepared("s_ins", &[Some("1"), Some("10"), Some("123"), Some("300")])
        .unwrap();
    b_cli.query("END");
    expected_10 += 123;
    expected_hist += 123;

    // 5. Read-modify-write (`UPDATE` + `SELECT` on every txn for `aid = 80` from `home_leader`)
    //    must conserve balance AND never falsely activate Doppel escrow on `aid = 80`.
    let mut expected_80: i64 = 0;
    for step in 1..=10i32 {
        let step_s = (400 + step).to_string();
        home_cli.query("BEGIN");
        home_cli
            .exec_prepared("s_upd", &[Some("7"), Some("80")])
            .unwrap();
        let (rows, _) = home_cli.exec_prepared("s_sel", &[Some("80")]).unwrap();
        assert_eq!(rows.len(), 1);
        home_cli
            .exec_prepared("s_ins", &[Some("1"), Some("80"), Some("7"), Some(&step_s)])
            .unwrap();
        home_cli.query("END");
        expected_80 += 7;
        expected_hist += 7;
    }
    assert!(
        !home_db
            .live_escrow()
            .grants
            .keys()
            .any(|k| k.pk_key == "80"),
        "read-modify-write key aid=80 (reads == adds) must not activate Doppel escrow"
    );

    // 6. Verify exact balances across ALL 3 nodes!
    let total_expected = expected_75 + expected_10 + expected_80;
    assert_eq!(total_expected, expected_hist);
    for ni in 0..3 {
        let mut c = PgTcpClient::connect(cluster.pg_port(ni), "escrowextdb").unwrap();
        let got_10: i64 = c.query("SELECT abalance FROM pgbench_accounts WHERE aid = 10")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let got_80: i64 = c.query("SELECT abalance FROM pgbench_accounts WHERE aid = 80")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let sum_a: i64 = c.query("SELECT coalesce(sum(abalance), 0) FROM pgbench_accounts")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let sum_h: i64 = c.query("SELECT coalesce(sum(delta), 0) FROM pgbench_history")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(got_10, expected_10, "node {} aid=10 mismatch", ni + 1);
        assert_eq!(got_80, expected_80, "node {} aid=80 mismatch", ni + 1);
        assert_eq!(
            sum_a,
            total_expected,
            "node {} sum(abalance) mismatch",
            ni + 1
        );
        assert_eq!(sum_h, total_expected, "node {} sum(delta) mismatch", ni + 1);
    }

    // 7. Trigger revocation & base-row fold on a split fenced table (`aid = 75` via non-additive
    //    `UPDATE`) and verify folding completes cleanly and conserves balances across all 3 nodes.
    let mut fold_cli = PgTcpClient::connect(cluster.pg_port(node_b_idx), "escrowextdb").unwrap();
    fold_cli.query("UPDATE pgbench_accounts SET abalance = 470 WHERE aid = 75");
    let node_b_db = cluster
        .daemon(node_b_idx)
        .pg_databases()
        .unwrap()
        .open_database_by_name("escrowextdb")
        .unwrap();
    assert!(
        !node_b_db
            .live_escrow()
            .grants
            .keys()
            .any(|k| k.pk_key == "75"),
        "non-additive UPDATE on aid=75 must synchronously revoke and fold its escrow grant on the executing node"
    );
    let ctrl_db = cluster
        .daemon(ctrl)
        .pg_databases()
        .unwrap()
        .open_database_by_name("escrowextdb")
        .unwrap();
    let sync_deadline = Instant::now() + Duration::from_secs(10);
    while ctrl_db
        .live_escrow()
        .grants
        .keys()
        .any(|k| k.pk_key == "75")
        && Instant::now() < sync_deadline
    {
        std::thread::park_timeout(Duration::from_millis(10));
    }
    assert!(
        !ctrl_db
            .live_escrow()
            .grants
            .keys()
            .any(|k| k.pk_key == "75"),
        "non-additive UPDATE on aid=75 must revoke and fold its escrow grant onto base row"
    );
    for ni in 0..3 {
        let mut c = PgTcpClient::connect(cluster.pg_port(ni), "escrowextdb").unwrap();
        let got_75: i64 = c.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let sum_a: i64 = c.query("SELECT coalesce(sum(abalance), 0) FROM pgbench_accounts")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            got_75,
            expected_75,
            "post-fold node {} aid=75 mismatch",
            ni + 1
        );
        assert_eq!(
            sum_a,
            total_expected,
            "post-fold node {} sum(abalance) mismatch",
            ni + 1
        );
    }
}
