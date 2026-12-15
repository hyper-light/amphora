//! Red-first liveness & isolation tests for W44B (`CP-T1.8`, `CP-T1.13`, `R43B` §4.2 #4 / §7):
//! 1. Holding client sessions busy on EVERY client session shard for `>= 10` election timeouts on a
//!    live 3-node replicated cluster must NEVER starve Raft heartbeats or inbound peer links: both
//!    `postgres.db` and `state.db` must retain their exact initial leader AND exact initial Raft
//!    term throughout, and commit subsequent writes cleanly.
//! 2. Native `Q`/`C` connections on `--listen` still authenticate, hand off to client session
//!    shards, and serve SQL/control requests alongside isolated Raft peer links.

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
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use amphora::daemon::{ClusterMode, DEFAULT_PG_PASSWORD, DEFAULT_PG_USER, Daemon, ServerSpec};
use amphora::postgres::scram;
use amphora::serve::{self, Keys, Member};
use amphora_api::replication::Durability;
use hmac::{Hmac, Mac};
use sha2::Sha256;

const SECRET: &[u8] = b"w44b-replicated-liveness-cluster-secret-0123456789";

fn until(secs: u64) -> Instant {
    Instant::now() + Duration::from_secs(secs)
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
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

fn startup_packet(user: &str) -> Vec<u8> {
    let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(b"\0database\0postgres\0\0");
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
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

fn error_message(body: &[u8]) -> String {
    let mut at = 0usize;
    let mut parts = Vec::new();
    while at < body.len() && body[at] != 0 {
        let field = body[at] as char;
        at += 1;
        let end = body[at..]
            .iter()
            .position(|&b| b == 0)
            .map_or(body.len(), |p| at + p);
        let text = String::from_utf8_lossy(&body[at..end]);
        if matches!(field, 'C' | 'M') {
            parts.push(format!("{field}:{text}"));
        }
        at = (end + 1).min(body.len());
    }
    parts.join(" ")
}

struct TcpPgClient {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl TcpPgClient {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut client = Self {
            stream,
            buf: Vec::new(),
        };
        client.login(DEFAULT_PG_USER, DEFAULT_PG_PASSWORD);
        client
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
            assert!(n > 0, "unexpected EOF reading PG wire message");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    fn login(&mut self, user: &str, password: &str) {
        self.send(&startup_packet(user));
        let (tag, body) = self.recv();
        assert_eq!(
            tag, b'R',
            "expected AuthenticationSASL, got {}",
            tag as char
        );
        let auth_code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        assert_eq!(auth_code, 10, "expected SASL auth (10)");

        let c_nonce = "w44b-liveness-nonce-0123456789";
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

        loop {
            let (tag, body) = self.recv();
            assert_ne!(tag, b'E', "PG login error: {}", error_message(&body));
            if tag == b'Z' {
                break;
            }
        }
    }

    fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(&frontend(b'Q', &body));
        let mut rows = Vec::new();
        let mut err = None;
        loop {
            match self.recv() {
                (b'D', b) => rows.push(decode_data_row(&b)),
                (b'E', b) => err = err.or_else(|| Some(error_message(&b))),
                (b'Z', _) => return err.map_or(Ok(rows), Err),
                _ => {}
            }
        }
    }
}

fn start_three_node_cluster(root: &Path, cores: usize) -> (Vec<Daemon>, Vec<Member>) {
    let members: Vec<Member> = (1..=3)
        .map(|node| Member {
            node,
            addr: free_addr().to_string(),
        })
        .collect();
    let mut nodes = Vec::with_capacity(3);
    for m in &members {
        let dir = root.join(format!("n{}", m.node));
        std::fs::create_dir_all(&dir).unwrap();
        let mut spec = ServerSpec::local(dir);
        spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
        spec.native_listen = Some(m.addr.parse().unwrap());
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.cluster_secret = Some(SECRET.to_vec());
        spec.install_signals = false;
        spec.cores = Some(cores);
        spec.deadline = Duration::from_secs(10);
        spec.cluster = ClusterMode::Replicated {
            node_id: m.node,
            voters: vec![1, 2, 3],
            peers: members.clone(),
            region: None,
            durability: Durability::Persisted,
            quorum_guard: false,
        };
        nodes.push(Daemon::start(spec).unwrap());
    }
    (nodes, members)
}

/// W44B red-first liveness test (`CP-T1.8`, `CP-T1.13`, `R43B` §4.2 #4):
/// Do: start a 3-node replicated cluster with 2 client session shards per node, wait for both
/// `postgres.db` and `state.db` leaders, then hold EVERY client session shard on the leader AND
/// a follower synchronously busy executing CPU-heavy PostgreSQL queries continuously for >= 10
/// election timeouts (~3 seconds, well above the ~100-250ms election timeout).
/// Expect: both `postgres.db` and `state.db` keep their EXACT initial leader AND EXACT initial
/// Raft term with zero leadership transfers or fences, and subsequent replicated writes commit and
/// replicate cleanly to all 3 members.
#[test]
fn w44b_replicated_cluster_keeps_leader_and_term_while_all_session_shards_are_saturated() {
    let dir = tempfile::tempdir().unwrap();
    let cores = 2usize;
    let (nodes, _members) = start_three_node_cluster(dir.path(), cores);

    // Wait for every member to agree on both leaders and settle in a single term.
    let pg_initial = nodes[0]
        .pg_replica()
        .unwrap()
        .wait_leader(0, until(20))
        .unwrap();
    let state_initial = nodes[0]
        .database()
        .replica()
        .unwrap()
        .wait_leader(0, until(20))
        .unwrap();
    assert_ne!(pg_initial.leader, 0);
    assert_ne!(state_initial.leader, 0);

    // Wait event-driven until every member observes both leaders cleanly (zero sleep polling).
    let deadline = until(20);
    for node in &nodes {
        let pg_s = node.pg_replica().unwrap().wait_leader(0, deadline).unwrap();
        assert_eq!(
            (pg_s.leader, pg_s.term, pg_s.fenced.is_none()),
            (pg_initial.leader, pg_initial.term, true)
        );
        let st_s = node
            .database()
            .replica()
            .unwrap()
            .wait_leader(0, deadline)
            .unwrap();
        assert_eq!(
            (st_s.leader, st_s.term, st_s.fenced.is_none()),
            (state_initial.leader, state_initial.term, true)
        );
    }

    let pg_leader_idx = usize::try_from(pg_initial.leader - 1).unwrap();
    let pg_follower_idx = (pg_leader_idx + 1) % nodes.len();
    let state_leader_idx = usize::try_from(state_initial.leader - 1).unwrap();

    // Commit a baseline table + row on the PG leader before saturation.
    let mut setup_client = TcpPgClient::connect(nodes[pg_leader_idx].pg_addr().unwrap());
    setup_client
        .query("CREATE TABLE w44b_liveness (id int, v int)")
        .unwrap();
    setup_client
        .query("ALTER TABLE w44b_liveness ADD PRIMARY KEY (id)")
        .unwrap();
    setup_client
        .query("INSERT INTO w44b_liveness VALUES (1, 100)")
        .unwrap();
    drop(setup_client);

    // Re-capture exact settled (leader, term) right before saturating every session shard.
    let pg_before = nodes[pg_leader_idx].pg_replica().unwrap().status().unwrap();
    let state_before = nodes[state_leader_idx]
        .database()
        .replica()
        .unwrap()
        .status()
        .unwrap();
    assert_eq!(pg_before.leader, pg_initial.leader);
    assert_eq!(state_before.leader, state_initial.leader);

    // Saturate EVERY client session shard on the PG leader, state leader (if distinct), and one
    // follower simultaneously for >= 10 election timeouts (3.5s against ~100-250ms election timeout).
    // Each connection executes a single long-running synchronous PG query holding its shard thread
    // continuously busy so a shard-bound Raft relay or shard-bound inbound peer link cannot poll.
    let hold_duration = Duration::from_millis(3500);
    let mut target_addrs = vec![
        nodes[pg_leader_idx].pg_addr().unwrap(),
        nodes[pg_follower_idx].pg_addr().unwrap(),
    ];
    let state_leader_pg = nodes[state_leader_idx].pg_addr().unwrap();
    if !target_addrs.contains(&state_leader_pg) {
        target_addrs.push(state_leader_pg);
    }

    // Open `cores * 2` connections per targeted node so EVERY client session shard is occupied.
    let clients_per_node = cores * 2;
    let total_clients = target_addrs.len() * clients_per_node;
    let barrier = Arc::new(std::sync::Barrier::new(total_clients + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let completed_queries = Arc::new(AtomicUsize::new(0));

    // Heavy pure-CPU single statement that runs synchronously inside the PG executor on the shard
    // thread (~2s each in release mode), repeated continuously until `stop` is set.
    let heavy_sql = "SELECT count(*) FROM generate_series(1, 5000000) AS n";

    let mut workers = Vec::with_capacity(total_clients);
    for addr in target_addrs {
        for _ in 0..clients_per_node {
            let b = Arc::clone(&barrier);
            let s = Arc::clone(&stop);
            let done = Arc::clone(&completed_queries);
            workers.push(std::thread::spawn(move || {
                let mut client = TcpPgClient::connect(addr);
                // Warm up authentication before synchronizing all shard-hogging workers together.
                let warm = client.query("SELECT 1").unwrap();
                assert_eq!(warm, vec![vec![Some("1".to_owned())]]);
                b.wait();
                while !s.load(Ordering::Acquire) {
                    let rows = client.query(heavy_sql).unwrap();
                    assert_eq!(rows, vec![vec![Some("5000000".to_owned())]]);
                    done.fetch_add(1, Ordering::AcqRel);
                }
            }));
        }
    }

    // Release all shard-hogging workers simultaneously and hold for >= 10 election timeouts.
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    barrier.wait();
    let sat_start = Instant::now();
    while sat_start.elapsed() < hold_duration {
        let _ = done_rx.recv_timeout(Duration::from_millis(100));
        for (idx, node) in nodes.iter().enumerate() {
            let pg_now = node.pg_replica().unwrap().status().unwrap();
            assert_eq!(
                (pg_now.leader, pg_now.term, pg_now.fenced.is_none()),
                (pg_before.leader, pg_before.term, true),
                "postgres.db lost leadership or bumped term on node {} during shard saturation at {:?}: before={pg_before:?} now={pg_now:?}",
                idx + 1,
                sat_start.elapsed()
            );
            let st_now = node.database().replica().unwrap().status().unwrap();
            assert_eq!(
                (st_now.leader, st_now.term, st_now.fenced.is_none()),
                (state_before.leader, state_before.term, true),
                "state.db lost leadership or bumped term on node {} during shard saturation at {:?}: before={state_before:?} now={st_now:?}",
                idx + 1,
                sat_start.elapsed()
            );
        }
    }
    drop(done_tx);
    stop.store(true, Ordering::Release);
    for w in workers {
        w.join().unwrap();
    }
    assert!(
        completed_queries.load(Ordering::Acquire) >= total_clients,
        "every shard-hogging PG worker must have executed at least one heavy query"
    );

    // Final check after saturation ends: exact same leader & term on every node, and new writes commit!
    for (idx, node) in nodes.iter().enumerate() {
        let pg_after = node.pg_replica().unwrap().status().unwrap();
        assert_eq!(
            (pg_after.leader, pg_after.term, pg_after.fenced.is_none()),
            (pg_before.leader, pg_before.term, true),
            "postgres.db drifted on node {} after saturation: before={pg_before:?} after={pg_after:?}",
            idx + 1
        );
        let st_after = node.database().replica().unwrap().status().unwrap();
        assert_eq!(
            (st_after.leader, st_after.term, st_after.fenced.is_none()),
            (state_before.leader, state_before.term, true),
            "state.db drifted on node {} after saturation: before={state_before:?} after={st_after:?}",
            idx + 1
        );
    }

    let mut verify_client = TcpPgClient::connect(nodes[pg_leader_idx].pg_addr().unwrap());
    verify_client
        .query("INSERT INTO w44b_liveness VALUES (2, 200)")
        .unwrap();
    for node in &nodes {
        let mut reader = TcpPgClient::connect(node.pg_addr().unwrap());
        let rows = reader
            .query("SELECT count(*), sum(v) FROM w44b_liveness")
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![Some("2".to_owned()), Some("300".to_owned())]]
        );
    }

    for node in nodes {
        node.shutdown().unwrap();
    }
}

/// Verifies that native `Q` (`SqlClient`) and `C` (`Client`) connections on `--listen` still work
/// on a replicated cluster when `--listen` is isolated on the dedicated peer runtime and hands off
/// client connections to client session shards.
#[test]
fn w44b_replicated_native_sql_and_control_handoff_work_alongside_isolated_peer_links() {
    let dir = tempfile::tempdir().unwrap();
    let (nodes, members) = start_three_node_cluster(dir.path(), 2);

    let state_leader = nodes[0]
        .database()
        .replica()
        .unwrap()
        .wait_leader(0, until(20))
        .unwrap();
    let leader_idx = usize::try_from(state_leader.leader - 1).unwrap();
    let keys = Keys::plain(SECRET.to_vec());

    // Control (`C`) connection on `--listen` answers leader & status cleanly.
    let mut ctrl =
        serve::Client::connect(&members[leader_idx].addr, &keys, Duration::from_secs(5)).unwrap();
    let (reported_leader, _) = ctrl.leader(Duration::from_secs(5)).unwrap();
    assert_eq!(reported_leader, state_leader.leader);

    // Native SQL (`Q`) connection on `--listen` commits and reads back cleanly across all members.
    let mut sql =
        serve::SqlClient::connect(&members[leader_idx].addr, &keys, Duration::from_secs(5))
            .unwrap();
    sql.write(vec![
        amphora_api::Statement {
            sql: "CREATE TABLE w44b_native (id INTEGER PRIMARY KEY, label TEXT)".to_owned(),
            params: vec![],
        },
        amphora_api::Statement {
            sql: "INSERT INTO w44b_native VALUES (1, 'ok')".to_owned(),
            params: vec![],
        },
    ])
    .unwrap();
    let table = sql
        .read(amphora_api::Statement {
            sql: "SELECT id, label FROM w44b_native".to_owned(),
            params: vec![],
        })
        .unwrap();
    assert_eq!(table.rows.len(), 1);

    for node in nodes {
        node.shutdown().unwrap();
    }
}
