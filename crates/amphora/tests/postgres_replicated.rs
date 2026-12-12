//! End-to-end integration tests for Replicated PostgreSQL 19 on Amphora's unified `Versioned`
//! Raft engine (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §S2b).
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

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use amphora::daemon::{ClusterMode, Daemon, PgTlsMode, ServerSpec};
use amphora::postgres::listener::StoredRoles;
use amphora::postgres::scram;
use amphora::serve;
use amphora_api::replication::Durability;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const USER_ALICE: &str = "alice";
const PASS_ALICE: &str = "alice-quorum-secret-19";
const USER_BOB: &str = "bob";
const PASS_BOB: &str = "bob-quorum-secret-19";

fn free_port() -> u16 {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn format_scram_verifier(password: &str, salt: &[u8], iterations: u32) -> String {
    let salted = pg_salted_password(password, salt, iterations);
    let client_key = pg_hmac(&salted, b"Client Key");
    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let server_key = pg_hmac(&salted, b"Server Key");
    format!(
        "SCRAM-SHA-256${iterations}:{}${}:{}",
        scram::base64_encode(salt),
        scram::base64_encode(&stored_key),
        scram::base64_encode(&server_key),
    )
}

fn test_roles() -> StoredRoles {
    let salt = [0x37u8; 16];
    let alice_v = format_scram_verifier(PASS_ALICE, &salt, 4096);
    let bob_v = format_scram_verifier(PASS_BOB, &salt, 4096);
    let text = format!("{USER_ALICE} {alice_v} superuser\n{USER_BOB} {bob_v}\n");
    StoredRoles::parse(&text).unwrap()
}

// =============================================================================
// Minimal synchronous PostgreSQL v3 wire client (Simple, Extended, COPY, SCRAM)
// =============================================================================

struct PgClient {
    stream: TcpStream,
    held: Vec<u8>,
    startup_params: BTreeMap<String, String>,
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

fn pg_frontend(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn pg_startup_packet(user: &str) -> Vec<u8> {
    let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(b"\0database\0");
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(b"\0\0");
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
}

fn pg_error_fields(body: &[u8]) -> Vec<(u8, String)> {
    body.split(|&b| b == 0)
        .filter(|f| !f.is_empty())
        .map(|f| (f[0], String::from_utf8_lossy(&f[1..]).into_owned()))
        .collect()
}

fn pg_parameter_status(body: &[u8]) -> Option<(String, String)> {
    let split = body.iter().position(|&b| b == 0)?;
    let name = std::str::from_utf8(&body[..split]).ok()?.to_owned();
    let rest = &body[split + 1..];
    let val_end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
    let value = std::str::from_utf8(&rest[..val_end]).ok()?.to_owned();
    Some((name, value))
}

fn error_sqlstate(fields: &[(u8, String)]) -> Option<&str> {
    fields
        .iter()
        .find(|(k, _)| *k == b'C')
        .map(|(_, v)| v.as_str())
}

#[derive(Debug, Default)]
struct QueryResult {
    columns: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
    tags: Vec<String>,
    errors: Vec<Vec<(u8, String)>>,
    params: Vec<(String, String)>,
    tx_status: u8,
    /// The type byte of every message, in the order they came.
    order: String,
}

impl QueryResult {
    fn first_sqlstate(&self) -> Option<&str> {
        self.errors.first().and_then(|e| error_sqlstate(e))
    }

    fn assert_ok(&self, ctx: &str) {
        assert!(
            self.errors.is_empty(),
            "{ctx}: expected no PG errors, got {:?}",
            self.errors
        );
    }
}

fn decode_messages(msgs: Vec<(u8, Vec<u8>)>) -> QueryResult {
    let mut res = QueryResult::default();
    for (tag, body) in msgs {
        res.order.push(char::from(tag));
        match tag {
            b'T' => {
                let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                res.columns.clear();
                for _ in 0..count {
                    let end = pos + body[pos..].iter().position(|&b| b == 0).unwrap();
                    res.columns
                        .push(String::from_utf8(body[pos..end].to_vec()).unwrap());
                    pos = end + 1 + 18;
                }
            }
            b'D' => {
                let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut row = Vec::with_capacity(count);
                for _ in 0..count {
                    let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
                    pos += 4;
                    if len < 0 {
                        row.push(None);
                    } else {
                        let len = usize::try_from(len).unwrap();
                        row.push(Some(
                            String::from_utf8(body[pos..pos + len].to_vec()).unwrap(),
                        ));
                        pos += len;
                    }
                }
                res.rows.push(row);
            }
            b'C' => {
                let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                res.tags
                    .push(String::from_utf8(body[..end].to_vec()).unwrap());
            }
            b'E' => {
                res.errors.push(pg_error_fields(&body));
            }
            b'S' => {
                if let Some(pair) = pg_parameter_status(&body) {
                    res.params.push(pair);
                }
            }
            b'Z' => {
                if let Some(&st) = body.first() {
                    res.tx_status = st;
                }
            }
            _ => {}
        }
    }
    res
}

impl PgClient {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        Self {
            stream,
            held: Vec::new(),
            startup_params: BTreeMap::new(),
        }
    }

    fn startup_param(&self, name: &str) -> Option<&str> {
        self.startup_params.get(name).map(String::as_str)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
        self.stream.flush().unwrap();
    }

    fn try_send(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(bytes)?;
        self.stream.flush()
    }

    fn recv(&mut self) -> Option<(u8, Vec<u8>)> {
        loop {
            if self.held.len() >= 5 {
                let len = usize::try_from(u32::from_be_bytes(self.held[1..5].try_into().unwrap()))
                    .unwrap();
                if self.held.len() > len {
                    let msg: Vec<u8> = self.held.drain(..=len).collect();
                    return Some((msg[0], msg[5..].to_vec()));
                }
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk).ok()?;
            if n == 0 {
                return None;
            }
            self.held.extend_from_slice(&chunk[..n]);
        }
    }

    fn try_log_in(&mut self, user: &str, pass: &str) -> Result<(), Vec<(u8, String)>> {
        self.send(&pg_startup_packet(user));
        let (tag, body) = self.recv().expect("server replied to startup");
        if tag == b'E' {
            return Err(pg_error_fields(&body));
        }
        assert_eq!((tag, &body[..4]), (b'R', &10i32.to_be_bytes()[..]));
        let client_first_bare = "n=,r=s2bReplNonce0001";
        let data = format!("n,,{client_first_bare}");
        let mut initial = scram::MECHANISM.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(data.as_bytes());
        self.send(&pg_frontend(b'p', &initial));

        let (tag, body) = self.recv().unwrap();
        if tag == b'E' {
            return Err(pg_error_fields(&body));
        }
        assert_eq!((tag, &body[..4]), (b'R', &11i32.to_be_bytes()[..]));
        let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
        let attr = |name: &str| {
            server_first
                .split(',')
                .find_map(|a| a.strip_prefix(name))
                .unwrap()
                .to_owned()
        };
        let salted = pg_salted_password(
            pass,
            &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
            attr("i=").parse().unwrap(),
        );
        let client_key = pg_hmac(&salted, b"Client Key");
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let without_proof = format!("c={},r={}", scram::base64_encode(b"n,,"), attr("r="));
        let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
        let signature = pg_hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature)
            .map(|(k, s)| k ^ s)
            .collect();
        self.send(&pg_frontend(
            b'p',
            format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
        ));

        let (tag, body) = self.recv().unwrap();
        if tag == b'E' {
            return Err(pg_error_fields(&body));
        }
        assert_eq!((tag, &body[..4]), (b'R', &12i32.to_be_bytes()[..]));
        let (tag, body) = self.recv().unwrap();
        assert_eq!((tag, body), (b'R', 0i32.to_be_bytes().to_vec()));
        let mut in_hot_standby_count = 0usize;
        loop {
            match self.recv().unwrap() {
                (b'S', body) => {
                    let (name, value) =
                        pg_parameter_status(&body).expect("valid ParameterStatus frame");
                    if name == "in_hot_standby" {
                        assert!(
                            matches!(value.as_str(), "on" | "off"),
                            "startup in_hot_standby must be on or off, got {value:?}"
                        );
                        in_hot_standby_count += 1;
                    }
                    self.startup_params.insert(name, value);
                }
                (b'K', _) => {}
                (b'Z', _) => break,
                (b'E', err) => return Err(pg_error_fields(&err)),
                other => panic!("unexpected before ReadyForQuery: {other:?}"),
            }
        }
        assert_eq!(
            in_hot_standby_count, 1,
            "startup must report ParameterStatus in_hot_standby exactly once"
        );
        Ok(())
    }

    fn log_in_alice(addr: SocketAddr) -> Self {
        let mut c = Self::connect(addr);
        c.try_log_in(USER_ALICE, PASS_ALICE).unwrap();
        c
    }

    fn simple(&mut self, sql: &str) -> QueryResult {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(&pg_frontend(b'Q', &body));
        self.read_until_rfq()
    }

    fn try_simple(&mut self, sql: &str) -> Option<QueryResult> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.try_send(&pg_frontend(b'Q', &body)).ok()?;
        let mut msgs = Vec::new();
        loop {
            let msg = self.recv()?;
            let done = msg.0 == b'Z';
            msgs.push(msg);
            if done {
                return Some(decode_messages(msgs));
            }
        }
    }

    fn read_until_rfq(&mut self) -> QueryResult {
        let mut msgs = Vec::new();
        loop {
            let msg = self.recv().expect("server answered before closing");
            let done = msg.0 == b'Z';
            msgs.push(msg);
            if done {
                return decode_messages(msgs);
            }
        }
    }

    fn parse_sync(&mut self, name: &str, sql: &str) -> QueryResult {
        let mut parse_body = Vec::new();
        parse_body.extend_from_slice(name.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&0i16.to_be_bytes());
        let mut wire = pg_frontend(b'P', &parse_body);
        wire.extend_from_slice(&pg_frontend(b'S', &[]));
        self.send(&wire);
        self.read_until_rfq()
    }

    fn bind_describe_execute_sync(
        &mut self,
        portal: &str,
        stmt: &str,
        params: &[Option<&str>],
    ) -> QueryResult {
        let mut bind_body = Vec::new();
        bind_body.extend_from_slice(portal.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(stmt.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // param format count (all text)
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
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // result format count (all text)

        let mut desc_body = vec![b'P'];
        desc_body.extend_from_slice(portal.as_bytes());
        desc_body.push(0);

        let mut exec_body = Vec::new();
        exec_body.extend_from_slice(portal.as_bytes());
        exec_body.push(0);
        exec_body.extend_from_slice(&0i32.to_be_bytes()); // max_rows = 0 (all)

        let mut wire = pg_frontend(b'B', &bind_body);
        wire.extend_from_slice(&pg_frontend(b'D', &desc_body));
        wire.extend_from_slice(&pg_frontend(b'E', &exec_body));
        wire.extend_from_slice(&pg_frontend(b'S', &[]));
        self.send(&wire);
        self.read_until_rfq()
    }

    fn copy_from_stdin(&mut self, copy_sql: &str, chunks: &[&[u8]]) -> QueryResult {
        let mut body = copy_sql.as_bytes().to_vec();
        body.push(0);
        self.send(&pg_frontend(b'Q', &body));
        loop {
            let (tag, body) = self.recv().expect("server answered COPY");
            match tag {
                b'G' => break,
                b'E' => {
                    let mut msgs = vec![(tag, body)];
                    loop {
                        let m = self.recv().unwrap();
                        let done = m.0 == b'Z';
                        msgs.push(m);
                        if done {
                            return decode_messages(msgs);
                        }
                    }
                }
                _ => {}
            }
        }
        for chunk in chunks {
            self.send(&pg_frontend(b'd', chunk));
        }
        self.send(&pg_frontend(b'c', &[]));
        self.read_until_rfq()
    }
}

// =============================================================================
// 3-Node Replicated PostgreSQL 19 Cluster Harness
// =============================================================================

struct PgCluster {
    _dir: tempfile::TempDir,
    node_dirs: [PathBuf; 3],
    native_ports: [u16; 3],
    members: Vec<serve::Member>,
    secret: Vec<u8>,
    daemons: [Option<Daemon>; 3],
}

impl PgCluster {
    fn start() -> Self {
        if std::env::var_os("RUST_LOG").is_some() {
            let _ = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_test_writer()
                .try_init();
        }
        let dir = tempfile::tempdir().unwrap();
        let native_ports = [free_port(), free_port(), free_port()];
        let members: Vec<serve::Member> = (0..3)
            .map(|i| serve::Member {
                node: (i as u64) + 1,
                addr: format!("127.0.0.1:{}", native_ports[i]),
            })
            .collect();
        let secret = vec![0xA5u8; 32];
        let node_dirs = [
            dir.path().join("node1"),
            dir.path().join("node2"),
            dir.path().join("node3"),
        ];
        let mut cluster = Self {
            _dir: dir,
            node_dirs,
            native_ports,
            members,
            secret,
            daemons: [None, None, None],
        };
        for i in 0..3 {
            cluster.start_node(i);
        }
        cluster.wait_pg_leader(Duration::from_secs(20));
        cluster
    }

    fn node_spec(&self, idx: usize) -> ServerSpec {
        let node_id = (idx as u64) + 1;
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
        spec.deadline = Duration::from_secs(10);
        spec.cluster = ClusterMode::Replicated {
            node_id,
            voters: vec![1, 2, 3],
            peers: self.members.clone(),
            region: None,
            durability: Durability::Persisted,
            quorum_guard: false,
        };
        spec
    }

    fn start_node(&mut self, idx: usize) {
        let spec = self.node_spec(idx);
        let d = Daemon::start(spec).unwrap_or_else(|e| panic!("starting node {}: {e:#}", idx + 1));
        self.daemons[idx] = Some(d);
    }

    /// Abruptly kills a node by dropping its `Daemon` without graceful leadership transfer.
    fn kill_node(&mut self, idx: usize) {
        let _ = self.daemons[idx].take();
    }

    fn pg_addr(&self, idx: usize) -> SocketAddr {
        self.daemons[idx].as_ref().unwrap().pg_addr().unwrap()
    }

    fn pg_replica(&self, idx: usize) -> amphora::replication::ReplicaHandle {
        self.daemons[idx].as_ref().unwrap().pg_replica().unwrap()
    }

    /// Whether live member `idx` names `leader` in `term`. `ReplicaHandle::wait_leader` is woken
    /// by the member's owner on each leader, term or fence change (no timer), and refuses a
    /// fenced member.
    fn names_leader(&self, idx: usize, leader: u64, term: u64, until: Instant) -> bool {
        self.daemons[idx]
            .as_ref()
            .and_then(|d| d.pg_replica())
            .and_then(|rep| rep.wait_leader(term - 1, until).ok())
            .is_some_and(|st| st.leader == leader && st.term == term)
    }

    /// The first word of a leader in a term past `past`, from the first live member not `skip`;
    /// panics with the member's refusal (a fence, or the deadline).
    fn leader_word(&self, skip: Option<usize>, past: u64, until: Instant) -> (usize, u64) {
        let word = (0..3)
            .filter(|&idx| Some(idx) != skip)
            .find_map(|idx| self.daemons[idx].as_ref().and_then(|d| d.pg_replica()))
            .expect("a live PG member to ask")
            .wait_leader(past, until)
            .unwrap_or_else(|e| panic!("no PG Raft leader past term {past}: {e}"));
        (usize::try_from(word.leader - 1).unwrap(), word.term)
    }

    /// A leader whose own replica names it, with at least one other member agreeing on its term.
    fn wait_pg_leader(&self, timeout: Duration) -> (usize, u64) {
        let until = Instant::now() + timeout;
        let mut past = 0;
        loop {
            let (leader, term) = self.leader_word(None, past, until);
            let id = (leader as u64) + 1;
            if self.names_leader(leader, id, term, until)
                && (0..3).any(|idx| idx != leader && self.names_leader(idx, id, term, until))
            {
                return (leader, term);
            }
            past = term;
        }
    }

    /// A leader other than `old_leader`, in a term past `old_term`, whose own replica names it.
    fn wait_new_pg_leader(
        &self,
        old_leader: usize,
        old_term: u64,
        timeout: Duration,
    ) -> (usize, u64) {
        let until = Instant::now() + timeout;
        let mut past = old_term;
        loop {
            let (leader, term) = self.leader_word(Some(old_leader), past, until);
            if leader != old_leader && self.names_leader(leader, (leader as u64) + 1, term, until) {
                return (leader, term);
            }
            past = term;
        }
    }

    fn followers_of(&self, leader: usize) -> Vec<usize> {
        (0..3)
            .filter(|&i| i != leader && self.daemons[i].is_some())
            .collect()
    }

    fn shutdown_all(mut self) {
        for slot in &mut self.daemons {
            if let Some(d) = slot.take() {
                let _ = d.shutdown();
            }
        }
    }
}

fn query_pg_class_oid(client: &mut PgClient, table_name: &str) -> u32 {
    let res = client.simple(&format!(
        "SELECT oid FROM pg_class WHERE relname = '{table_name}'"
    ));
    res.assert_ok("query pg_class oid");
    assert_eq!(
        res.rows.len(),
        1,
        "expected exactly 1 pg_class row for {table_name}, got {:?}",
        res.rows
    );
    res.rows[0][0].as_deref().unwrap().parse::<u32>().unwrap()
}

// =============================================================================
// 1. Simple, Extended, Explicit BEGIN..COMMIT / ROLLBACK / 25P02, and COPY FROM
//    STDIN from BOTH Leader AND Follower PG Clients
// =============================================================================

#[test]
fn replicated_pg_simple_extended_txn_and_copy_from_leader_and_follower() {
    let cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let followers = cluster.followers_of(leader);
    let follower_a = followers[0];
    let follower_b = followers[1];

    let mut c_leader = PgClient::log_in_alice(cluster.pg_addr(leader));
    let mut c_fa = PgClient::log_in_alice(cluster.pg_addr(follower_a));
    let mut c_fb = PgClient::log_in_alice(cluster.pg_addr(follower_b));

    // (1) Simple query DDL + DML from BOTH leader and follower
    c_leader
        .simple("CREATE TABLE items (id integer NOT NULL, src text NOT NULL, val integer NOT NULL); ALTER TABLE items ADD PRIMARY KEY (id)")
        .assert_ok("leader CREATE TABLE");
    c_fa.simple("CREATE INDEX items_val_idx ON items (val)")
        .assert_ok("follower CREATE INDEX");
    c_leader
        .simple("INSERT INTO items VALUES (1, 'leader-simple', 10)")
        .assert_ok("leader simple INSERT");
    c_fa.simple("INSERT INTO items VALUES (2, 'follower-simple', 20)")
        .assert_ok("follower simple INSERT");
    c_fb.simple("UPDATE items SET val = 25 WHERE id = 2")
        .assert_ok("follower simple UPDATE");

    // (2) Extended query (Parse/Bind/Describe/Execute/Sync) from BOTH leader and follower
    c_leader
        .parse_sync(
            "ins_l",
            "INSERT INTO items (id, src, val) VALUES ($1, $2, $3)",
        )
        .assert_ok("leader Parse");
    c_fa.parse_sync(
        "ins_f",
        "INSERT INTO items (id, src, val) VALUES ($1, $2, $3)",
    )
    .assert_ok("follower Parse");
    c_leader
        .bind_describe_execute_sync("", "ins_l", &[Some("3"), Some("leader-ext"), Some("30")])
        .assert_ok("leader extended INSERT #1");
    c_leader
        .bind_describe_execute_sync("", "ins_l", &[Some("4"), Some("leader-ext-2"), Some("40")])
        .assert_ok("leader extended INSERT #2");
    c_fa.bind_describe_execute_sync("", "ins_f", &[Some("5"), Some("follower-ext"), Some("50")])
        .assert_ok("follower extended INSERT #1");
    c_fa.bind_describe_execute_sync(
        "",
        "ins_f",
        &[Some("6"), Some("follower-ext-2"), Some("60")],
    )
    .assert_ok("follower extended INSERT #2");

    // (3) Explicit BEGIN..COMMIT, ROLLBACK, and 25P02 aborted-txn from BOTH leader and follower
    for (label, client, base_id) in [("leader", &mut c_leader, 100), ("follower", &mut c_fa, 200)] {
        // Explicit BEGIN..COMMIT with own-write read before COMMIT
        client.simple("BEGIN").assert_ok(label);
        client
            .simple(&format!(
                "INSERT INTO items VALUES ({base_id}, '{label}-tx', {base_id})"
            ))
            .assert_ok(label);
        client
            .simple(&format!(
                "INSERT INTO items VALUES ({}, '{label}-tx-2', {})",
                base_id + 1,
                base_id + 1
            ))
            .assert_ok(label);
        let own = client.simple(&format!(
            "SELECT count(*) FROM items WHERE id IN ({base_id}, {})",
            base_id + 1
        ));
        own.assert_ok(label);
        assert_eq!(own.rows, vec![vec![Some("2".to_owned())]]);
        let committed = client.simple("COMMIT");
        committed.assert_ok(label);
        assert_eq!(committed.tags, vec!["COMMIT"]);

        // Explicit ROLLBACK leaves zero rows
        client.simple("BEGIN").assert_ok(label);
        client
            .simple(&format!(
                "INSERT INTO items VALUES ({}, '{label}-rb', 999)",
                base_id + 50
            ))
            .assert_ok(label);
        let rb = client.simple("ROLLBACK");
        rb.assert_ok(label);
        assert_eq!(rb.tags, vec!["ROLLBACK"]);

        // 25P02 aborted transaction semantics
        client.simple("BEGIN").assert_ok(label);
        client
            .simple(&format!(
                "INSERT INTO items VALUES ({}, '{label}-abort', 888)",
                base_id + 60
            ))
            .assert_ok(label);
        let dup = client.simple("INSERT INTO items VALUES (1, 'dup-pk', 0)");
        assert_eq!(
            dup.first_sqlstate(),
            Some("23505"),
            "{label}: duplicate PK must fail with 23505"
        );
        assert_eq!(dup.tx_status, b'E', "{label}: tx_status must enter 'E'");
        let ignored = client.simple("SELECT 1");
        assert_eq!(
            ignored.first_sqlstate(),
            Some("25P02"),
            "{label}: command in aborted block must return 25P02"
        );
        let recover = client.simple("ROLLBACK");
        recover.assert_ok(label);
        assert_eq!(
            recover.tx_status, b'I',
            "{label}: ROLLBACK must restore idle"
        );
    }

    // (4) COPY FROM STDIN from BOTH leader and follower
    let copy_l = c_leader.copy_from_stdin(
        "COPY items (id, src, val) FROM STDIN",
        &[b"300\tleader-copy-1\t300\n301\tleader-copy-2\t301\n"],
    );
    copy_l.assert_ok("leader COPY FROM STDIN");
    assert_eq!(copy_l.tags, vec!["COPY 2"]);

    let copy_f = c_fb.copy_from_stdin(
        "COPY items (id, src, val) FROM STDIN WITH (FORMAT csv)",
        &[b"400,follower-copy-1,400\n", b"401,follower-copy-2,401\n"],
    );
    copy_f.assert_ok("follower COPY FROM STDIN");
    assert_eq!(copy_f.tags, vec!["COPY 2"]);

    // Verify exact linearizable equality on ALL 3 nodes with 0 mismatches!
    let expected: Vec<Vec<Option<String>>> = vec![
        vec![
            Some("1".into()),
            Some("leader-simple".into()),
            Some("10".into()),
        ],
        vec![
            Some("2".into()),
            Some("follower-simple".into()),
            Some("25".into()),
        ],
        vec![
            Some("3".into()),
            Some("leader-ext".into()),
            Some("30".into()),
        ],
        vec![
            Some("4".into()),
            Some("leader-ext-2".into()),
            Some("40".into()),
        ],
        vec![
            Some("5".into()),
            Some("follower-ext".into()),
            Some("50".into()),
        ],
        vec![
            Some("6".into()),
            Some("follower-ext-2".into()),
            Some("60".into()),
        ],
        vec![
            Some("100".into()),
            Some("leader-tx".into()),
            Some("100".into()),
        ],
        vec![
            Some("101".into()),
            Some("leader-tx-2".into()),
            Some("101".into()),
        ],
        vec![
            Some("200".into()),
            Some("follower-tx".into()),
            Some("200".into()),
        ],
        vec![
            Some("201".into()),
            Some("follower-tx-2".into()),
            Some("201".into()),
        ],
        vec![
            Some("300".into()),
            Some("leader-copy-1".into()),
            Some("300".into()),
        ],
        vec![
            Some("301".into()),
            Some("leader-copy-2".into()),
            Some("301".into()),
        ],
        vec![
            Some("400".into()),
            Some("follower-copy-1".into()),
            Some("400".into()),
        ],
        vec![
            Some("401".into()),
            Some("follower-copy-2".into()),
            Some("401".into()),
        ],
    ];
    for (name, client) in [
        ("leader", &mut c_leader),
        ("follower_a", &mut c_fa),
        ("follower_b", &mut c_fb),
    ] {
        let got = client.simple("SELECT id, src, val FROM items ORDER BY id");
        got.assert_ok(name);
        assert_eq!(got.rows, expected, "{name} diverged from expected rows");
    }

    cluster.shutdown_all();
}

// =============================================================================
// 2. Wait-Free Linearizable `ReadIndex` MVCC Reads on Leader & Followers
// =============================================================================

#[test]
fn replicated_pg_wait_free_read_index_linearizability() {
    let cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let followers = cluster.followers_of(leader);

    let mut clients: Vec<PgClient> = (0..3)
        .map(|i| PgClient::log_in_alice(cluster.pg_addr(i)))
        .collect();
    clients[leader]
        .simple("CREATE TABLE seq_log (k integer NOT NULL, v integer NOT NULL); ALTER TABLE seq_log ADD PRIMARY KEY (k)")
        .assert_ok("CREATE TABLE");
    for c in &mut clients {
        c.parse_sync("sel_v", "SELECT v FROM seq_log WHERE k = $1")
            .assert_ok("Parse SELECT");
    }

    // Alternate writes across leader and both followers; IMMEDIATELY assert every node reads the
    // exact committed value via both Simple and Extended ReadIndex queries (0 stale reads).
    let writers = [leader, followers[0], followers[1]];
    for step in 1..=24i32 {
        let w = writers[usize::try_from(step).unwrap() % writers.len()];
        clients[w]
            .simple(&format!(
                "INSERT INTO seq_log VALUES ({step}, {})",
                step * 10
            ))
            .assert_ok("sequential INSERT");

        for (node_idx, reader) in clients.iter_mut().enumerate() {
            let simple_r = reader.simple(&format!("SELECT v FROM seq_log WHERE k = {step}"));
            simple_r.assert_ok("linearizable simple SELECT");
            assert_eq!(
                simple_r.rows,
                vec![vec![Some((step * 10).to_string())]],
                "stale simple read on node {} right after step {step}",
                node_idx + 1
            );

            let ext_r = reader.bind_describe_execute_sync("", "sel_v", &[Some(&step.to_string())]);
            ext_r.assert_ok("linearizable extended SELECT");
            assert_eq!(
                ext_r.rows,
                vec![vec![Some((step * 10).to_string())]],
                "stale extended read on node {} right after step {step}",
                node_idx + 1
            );
        }
    }

    cluster.shutdown_all();
}

/// CP-T1.8 (C4, W16A-3, W16A-4): a prepared autocommit SELECT on a 3-node leader, sent as
/// Bind/Describe/Execute/Sync with one integer key (the single-statement fast path's shape), reads
/// under its lease the value of every write acknowledged before it, as each follower's
/// round-tripped read does (zero stale reads); a prepared UPDATE and an explicit block's statements
/// go through Raft, so followers read each write once it is acknowledged and a block's write only
/// once COMMIT is; after the leader is killed, the new leader and the follower left read the last
/// acknowledged value.
#[test]
fn replicated_pg_c4_a_leased_leaders_prepared_select_reads_every_acknowledged_write() {
    let mut cluster = PgCluster::start();
    let (leader, term) = cluster.wait_pg_leader(Duration::from_secs(15));
    let followers = cluster.followers_of(leader);
    let mut clients: Vec<PgClient> = (0..3)
        .map(|i| PgClient::log_in_alice(cluster.pg_addr(i)))
        .collect();
    clients[leader]
        .simple("CREATE TABLE c4_kv (k integer NOT NULL, v integer NOT NULL); ALTER TABLE c4_kv ADD PRIMARY KEY (k)")
        .assert_ok("CREATE TABLE");
    clients[leader]
        .simple("INSERT INTO c4_kv VALUES (1, 0)")
        .assert_ok("INSERT");
    for client in &mut clients {
        client
            .parse_sync("c4_sel", "SELECT v FROM c4_kv WHERE k = $1")
            .assert_ok("Parse SELECT");
        client
            .parse_sync("c4_upd", "UPDATE c4_kv SET v = $1 WHERE k = 1")
            .assert_ok("Parse UPDATE");
    }
    let read_on = |client: &mut PgClient| {
        let read = client.bind_describe_execute_sync("", "c4_sel", &[Some("1")]);
        read.assert_ok("prepared SELECT");
        read.rows
    };
    let value = |v: i32| vec![vec![Some(v.to_string())]];

    let leader_replica = cluster.pg_replica(leader);
    let mut leased_reads = 0u32;
    for step in 1..=32i32 {
        clients[leader]
            .bind_describe_execute_sync("", "c4_upd", &[Some(&step.to_string())])
            .assert_ok("prepared UPDATE");
        for (node, reader) in clients.iter_mut().enumerate() {
            let leased = node == leader && leader_replica.leased_read_ready();
            assert_eq!(
                read_on(reader),
                value(step),
                "stale read on node {} after write {step}",
                node + 1
            );
            leased_reads += u32::from(leased);
        }
    }
    assert!(
        leased_reads > 0,
        "the leader's lease never held as it read: the leased path went unexercised"
    );

    clients[leader].simple("BEGIN").assert_ok("BEGIN");
    clients[leader]
        .bind_describe_execute_sync("", "c4_upd", &[Some("100")])
        .assert_ok("prepared UPDATE in a block");
    assert_eq!(
        read_on(&mut clients[leader]),
        value(100),
        "a block reads its write"
    );
    for &follower in &followers {
        assert_eq!(
            read_on(&mut clients[follower]),
            value(32),
            "node {} read a block's write before COMMIT",
            follower + 1
        );
    }
    clients[leader].simple("COMMIT").assert_ok("COMMIT");
    for (node, reader) in clients.iter_mut().enumerate() {
        assert_eq!(
            read_on(reader),
            value(100),
            "stale read on node {} after COMMIT",
            node + 1
        );
    }

    cluster.kill_node(leader);
    let (next, _) = cluster.wait_new_pg_leader(leader, term, Duration::from_secs(15));
    for &node in &followers {
        assert_eq!(
            read_on(&mut clients[node]),
            value(100),
            "node {} (the new leader is node {}) lost a write",
            node + 1,
            next + 1
        );
    }
    cluster.shutdown_all();
}

/// A Bind of the unnamed portal to `stmt` with text parameters, then an Execute of all its rows.
fn pg_msg_bind_execute(stmt: &str, params: &[&str]) -> Vec<u8> {
    let mut bind_body = vec![0];
    bind_body.extend_from_slice(stmt.as_bytes());
    bind_body.push(0);
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    bind_body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for p in params {
        bind_body.extend_from_slice(&i32::try_from(p.len()).unwrap().to_be_bytes());
        bind_body.extend_from_slice(p.as_bytes());
    }
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    let mut wire = pg_frontend(b'B', &bind_body);
    wire.extend_from_slice(&pg_msg_execute("", 0));
    wire
}

/// CP-T1.8 (C4, replication.md "Decision (W16A-3)"): on a leased leader, two prepared SELECTs no
/// Sync ends, under REPEATABLE READ (an implicit block the second joins), answer on one path: a
/// Flush releases neither's rows before the Sync commits the block, as it releases no reply of an
/// uncommitted implicit block (the suite's Flush contract above), and the Sync then sends both in
/// the order a standalone server does. Before, the first ran on the leased fast path and sent its
/// rows at once while the second was held: a client waiting on the Flush for both hung.
#[test]
fn replicated_pg_c4_an_unsynced_repeatable_read_pipeline_answers_on_one_path() {
    let cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let mut c = PgClient::log_in_alice(cluster.pg_addr(leader));
    c.simple("CREATE TABLE rr_pipe (id integer NOT NULL, v integer NOT NULL); ALTER TABLE rr_pipe ADD PRIMARY KEY (id)")
        .assert_ok("CREATE TABLE");
    c.simple("INSERT INTO rr_pipe VALUES (1, 10), (2, 20)")
        .assert_ok("INSERT");
    c.parse_sync("rr_sel", "SELECT v FROM rr_pipe WHERE id = $1")
        .assert_ok("Parse SELECT");
    let replica = cluster.pg_replica(leader);
    let until = Instant::now() + Duration::from_secs(15);
    while !replica.leased_read_ready() {
        assert!(Instant::now() < until, "the leader's lease never held");
        c.bind_describe_execute_sync("", "rr_sel", &[Some("1")])
            .assert_ok("warm SELECT");
    }
    c.simple("SET default_transaction_isolation = 'repeatable read'")
        .assert_ok("SET");
    assert!(
        replica.leased_read_ready(),
        "the lease lapsed before the pipeline"
    );

    let mut pipeline = pg_msg_bind_execute("rr_sel", &["1"]);
    pipeline.extend_from_slice(&pg_msg_bind_execute("rr_sel", &["2"]));
    pipeline.extend_from_slice(&pg_frontend(b'H', &[]));
    c.send(&pipeline);
    c.stream
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut before_sync = Vec::new();
    while let Some(message) = c.recv() {
        before_sync.push(message);
    }
    c.stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let early: String = before_sync
        .iter()
        .map(|(tag, _)| char::from(*tag))
        .collect();
    assert!(
        !early.contains('D') && !early.contains('C'),
        "a Flush released rows of an uncommitted implicit block on one path only: {early:?}"
    );
    c.send(&pg_frontend(b'S', &[]));
    let mut all = before_sync;
    loop {
        let message = c.recv().expect("server answered before closing");
        let done = message.0 == b'Z';
        all.push(message);
        if done {
            break;
        }
    }
    let answered = decode_messages(all);
    answered.assert_ok("pipeline");
    assert_eq!(
        answered.rows,
        vec![vec![Some("10".to_owned())], vec![Some("20".to_owned())]]
    );
    assert_eq!(answered.order, "2DC2DCZ");
    cluster.shutdown_all();
}

// =============================================================================
// 3. PgCatalog, Prepared/WireTemplate & Portal Invalidation Across DDL,
//    Streaming Snapshot `install()`, and Leader Failover
// =============================================================================

#[test]
fn replicated_pg_catalog_and_portal_invalidation_across_ddl_snapshot_and_failover() {
    let mut cluster = PgCluster::start();
    let (leader, term1) = cluster.wait_pg_leader(Duration::from_secs(15));
    let followers = cluster.followers_of(leader);
    let f1 = followers[0];
    let f2 = followers[1];

    let mut c_leader = PgClient::log_in_alice(cluster.pg_addr(leader));
    let mut c_f1 = PgClient::log_in_alice(cluster.pg_addr(f1));
    let mut c_f2 = PgClient::log_in_alice(cluster.pg_addr(f2));

    c_leader
        .simple("CREATE TABLE evolve (id integer NOT NULL, a text); ALTER TABLE evolve ADD PRIMARY KEY (id)")
        .assert_ok("CREATE TABLE evolve");
    c_leader
        .simple("INSERT INTO evolve VALUES (1, 'v1')")
        .assert_ok("INSERT v1");

    // Warm PgCatalog, Prepared::analyzed (WireTemplatePlan), and Prepared::compiled (BridgedAst)
    // on ALL 3 long-lived sessions with BOTH a `SELECT *` (result type changes on DDL -> PG 19
    // `0A000` cached plan must not change result type) AND a fixed-projection `SELECT id, a`
    // (same result type -> transparent recompile onto the new table OID & root page).
    for c in [&mut c_leader, &mut c_f1, &mut c_f2] {
        c.parse_sync("q_all", "SELECT * FROM evolve ORDER BY id")
            .assert_ok("Parse q_all");
        let warm = c.bind_describe_execute_sync("", "q_all", &[]);
        warm.assert_ok("warm SELECT *");
        assert_eq!(warm.columns, vec!["id", "a"]);
        assert_eq!(warm.rows, vec![vec![Some("1".into()), Some("v1".into())]]);

        c.parse_sync("q_proj", "SELECT id, a FROM evolve ORDER BY id")
            .assert_ok("Parse q_proj");
        let warm_proj = c.bind_describe_execute_sync("", "q_proj", &[]);
        warm_proj.assert_ok("warm SELECT id, a");
        assert_eq!(warm_proj.columns, vec!["id", "a"]);
        assert_eq!(
            warm_proj.rows,
            vec![vec![Some("1".into()), Some("v1".into())]]
        );
    }

    // (a) DDL invalidation on existing sessions across leader + followers (replace table with a
    //     wider 3-column schema using supported pg-analysis DDL so OID, columns, and root page all
    //     change under existing prepared statements and cached catalogs).
    c_f1.simple("DROP TABLE IF EXISTS evolve; CREATE TABLE evolve (id integer NOT NULL, a text, b integer); ALTER TABLE evolve ADD PRIMARY KEY (id)")
        .assert_ok("follower recreate evolve with column b");
    c_leader
        .simple("INSERT INTO evolve (id, a, b) VALUES (1, 'v1', NULL); INSERT INTO evolve (id, a, b) VALUES (2, 'v2', 42)")
        .assert_ok("INSERT into recreated table with column b");

    for (name, c) in [
        ("leader", &mut c_leader),
        ("f1", &mut c_f1),
        ("f2", &mut c_f2),
    ] {
        let after = c.simple("SELECT id, a, b FROM evolve ORDER BY id");
        after.assert_ok(name);
        assert_eq!(
            after.rows,
            vec![
                vec![Some("1".into()), Some("v1".into()), None],
                vec![Some("2".into()), Some("v2".into()), Some("42".into())],
            ],
            "{name} must observe recreated 3-column table immediately"
        );
        // Existing `SELECT *` prepared statement must invalidate and reject the changed result
        // type with PostgreSQL 19 SQLSTATE `0A000` (`plancache.c:RevalidateCachedQuery`).
        let re_star = c.bind_describe_execute_sync("", "q_all", &[]);
        assert_eq!(
            re_star.first_sqlstate(),
            Some("0A000"),
            "{name} stale SELECT * prepared plan must fail with 0A000 on result-type change, got {:?}",
            re_star.errors
        );
        // Existing same-result-type prepared statement must seamlessly re-plan against the new
        // table OID and root page without stale `WireTemplatePlan` or `BridgedAst`.
        let re_proj = c.bind_describe_execute_sync("", "q_proj", &[]);
        re_proj.assert_ok(name);
        assert_eq!(re_proj.columns, vec!["id", "a"]);
        assert_eq!(
            re_proj.rows,
            vec![
                vec![Some("1".into()), Some("v1".into())],
                vec![Some("2".into()), Some("v2".into())],
            ],
            "{name} same-shape prepared statement must return rows from recreated table"
        );
        // Fresh Parse of `SELECT *` immediately sees all 3 columns.
        c.parse_sync("q_all_v2", "SELECT * FROM evolve ORDER BY id")
            .assert_ok(name);
        let fresh_star = c.bind_describe_execute_sync("", "q_all_v2", &[]);
        fresh_star.assert_ok(name);
        assert_eq!(fresh_star.columns, vec!["id", "a", "b"]);
        assert_eq!(
            fresh_star.rows,
            vec![
                vec![Some("1".into()), Some("v1".into()), None],
                vec![Some("2".into()), Some("v2".into()), Some("42".into())],
            ]
        );
    }

    // (b) Streaming snapshot `install()` invalidation: stop f2, advance + compact leader log,
    //     restart f2 so it catches up via streaming snapshot!
    drop(c_f2);
    cluster.kill_node(f2);
    for i in 10..35i32 {
        c_leader
            .simple(&format!(
                "INSERT INTO evolve (id, a, b) VALUES ({i}, 'snap-{i}', {i})"
            ))
            .assert_ok("post-stop INSERT");
    }
    c_leader
        .simple("CREATE TABLE post_snap (k integer NOT NULL, label text); ALTER TABLE post_snap ADD PRIMARY KEY (k)")
        .assert_ok("CREATE TABLE post_snap");
    c_leader
        .simple("INSERT INTO post_snap VALUES (99, 'via-snapshot')")
        .assert_ok("INSERT post_snap");

    // Compact leader's PG Raft log so restarted f2 MUST install a streaming snapshot.
    let compacted = cluster
        .pg_replica(leader)
        .compact_log(0, Instant::now() + Duration::from_secs(10))
        .expect("leader compact_log");
    assert!(
        compacted,
        "leader PG Raft log must compact before restarting f2"
    );

    cluster.start_node(f2);
    // f2's reads wait (`ReadIndex`) until it applied through the leader's commit. The leader's
    // log was compacted past every entry f2 missed, so the rows below reach f2 only through an
    // installed snapshot.
    let mut c_f2 = PgClient::log_in_alice(cluster.pg_addr(f2));
    let snap_check = c_f2.simple("SELECT k, label FROM post_snap");
    snap_check.assert_ok("f2 post-snapshot SELECT");
    assert_eq!(
        snap_check.rows,
        vec![vec![Some("99".into()), Some("via-snapshot".into())]]
    );
    let evolve_cnt = c_f2.simple("SELECT count(*) FROM evolve");
    evolve_cnt.assert_ok("f2 evolve count");
    assert_eq!(evolve_cnt.rows, vec![vec![Some("27".into())]]);

    // (c) Leader failover catalog invalidation on existing surviving follower session
    drop(c_leader);
    cluster.kill_node(leader);
    let (new_leader, _) = cluster.wait_new_pg_leader(leader, term1, Duration::from_secs(20));
    let other_survivor = if new_leader == f1 { f2 } else { f1 };
    let mut c_new_leader = PgClient::log_in_alice(cluster.pg_addr(new_leader));
    let mut c_surv = if other_survivor == f1 { c_f1 } else { c_f2 };

    c_new_leader
        .simple("CREATE TABLE after_failover (id integer NOT NULL)")
        .assert_ok("new leader CREATE TABLE");
    c_new_leader
        .simple("INSERT INTO after_failover VALUES (777)")
        .assert_ok("new leader INSERT");

    let seen = c_surv.simple("SELECT id FROM after_failover");
    seen.assert_ok("surviving session after leader failover");
    assert_eq!(seen.rows, vec![vec![Some("777".into())]]);

    cluster.shutdown_all();
}

// =============================================================================
// 4. Aborted-DDL `spent_pg_next_oid` Durability Across Immediate Leader Kill
// =============================================================================

#[test]
fn replicated_pg_aborted_ddl_spent_oid_survives_immediate_leader_kill() {
    let mut cluster = PgCluster::start();
    let (leader1, term1) = cluster.wait_pg_leader(Duration::from_secs(15));

    let mut c1 = PgClient::log_in_alice(cluster.pg_addr(leader1));
    c1.simple("CREATE TABLE anchor_0 (id integer NOT NULL)")
        .assert_ok("CREATE anchor_0");
    let anchor0_oid = query_pg_class_oid(&mut c1, "anchor_0");

    // Path A: Explicit `BEGIN; CREATE TABLE doomed_rb; ROLLBACK;` then IMMEDIATE leader kill!
    c1.simple("BEGIN").assert_ok("BEGIN A");
    c1.simple("CREATE TABLE doomed_rb (id integer NOT NULL)")
        .assert_ok("CREATE doomed_rb");
    let doomed_rb_oid = query_pg_class_oid(&mut c1, "doomed_rb");
    assert!(
        doomed_rb_oid > anchor0_oid,
        "doomed_rb OID ({doomed_rb_oid}) must exceed anchor_0 OID ({anchor0_oid})"
    );
    let rb = c1.simple("ROLLBACK");
    rb.assert_ok("ROLLBACK A");
    assert_eq!(rb.tags, vec!["ROLLBACK"]);

    // Kill leader1 IMMEDIATELY after client received ROLLBACK (no graceful transfer!).
    drop(c1);
    cluster.kill_node(leader1);
    let (leader2, term2) = cluster.wait_new_pg_leader(leader1, term1, Duration::from_secs(20));

    let mut c2 = PgClient::log_in_alice(cluster.pg_addr(leader2));
    c2.simple("CREATE TABLE survivor_a (id integer NOT NULL)")
        .assert_ok("CREATE survivor_a on new leader");
    let survivor_a_oid = query_pg_class_oid(&mut c2, "survivor_a");
    assert!(
        survivor_a_oid > doomed_rb_oid,
        "new leader reused aborted ROLLBACK DDL OID! doomed_rb={doomed_rb_oid}, survivor_a={survivor_a_oid}"
    );

    // Bring leader1 back so all 3 nodes are healthy before testing Path B.
    cluster.start_node(leader1);
    assert!(
        cluster.names_leader(
            leader1,
            (leader2 as u64) + 1,
            term2,
            Instant::now() + Duration::from_secs(15)
        ),
        "restarted node {} must follow leader {} in term {term2}",
        leader1 + 1,
        leader2 + 1
    );
    // Its read waits (`ReadIndex`) until it applied everything leader2 committed.
    let mut c_rejoined = PgClient::log_in_alice(cluster.pg_addr(leader1));
    let rejoined = c_rejoined.simple("SELECT id FROM survivor_a");
    rejoined.assert_ok("rejoined node reads survivor_a");
    assert!(rejoined.rows.is_empty());
    drop(c_rejoined);

    // Path B: `BEGIN; CREATE TABLE doomed_err; SELECT 1/0;` -> abort error enters 25P02
    //         and replicates spent_pg_next_oid BEFORE client receives ErrorResponse ->
    //         IMMEDIATE leader kill BEFORE client ever sends ROLLBACK!
    c2.simple("BEGIN").assert_ok("BEGIN B");
    c2.simple("CREATE TABLE doomed_err (id integer NOT NULL)")
        .assert_ok("CREATE doomed_err");
    let doomed_err_oid = query_pg_class_oid(&mut c2, "doomed_err");
    assert!(doomed_err_oid > survivor_a_oid);

    let err_res = c2.simple("SELECT 1 / 0");
    assert_eq!(
        err_res.first_sqlstate(),
        Some("22012"),
        "expected division by zero error"
    );
    assert_eq!(err_res.tx_status, b'E');

    // Kill leader2 IMMEDIATELY after client received ErrorResponse (without sending ROLLBACK!).
    drop(c2);
    cluster.kill_node(leader2);
    let (leader3, _) = cluster.wait_new_pg_leader(leader2, term2, Duration::from_secs(20));

    let mut c3 = PgClient::log_in_alice(cluster.pg_addr(leader3));
    c3.simple("CREATE TABLE survivor_b (id integer NOT NULL)")
        .assert_ok("CREATE survivor_b on leader3");
    let survivor_b_oid = query_pg_class_oid(&mut c3, "survivor_b");
    assert!(
        survivor_b_oid > doomed_err_oid,
        "new leader reused aborted-error DDL OID! doomed_err={doomed_err_oid}, survivor_b={survivor_b_oid}"
    );

    cluster.shutdown_all();
}

// =============================================================================
// 5. Configured PG Role Auth Across Leader & Follower Nodes (`28P01` on Deny)
// =============================================================================

#[test]
fn replicated_pg_role_auth_across_leader_and_follower() {
    let cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let follower = cluster.followers_of(leader)[0];

    for (label, idx) in [("leader", leader), ("follower", follower)] {
        let addr = cluster.pg_addr(idx);

        // Valid superuser & non-superuser credentials succeed
        let mut alice = PgClient::connect(addr);
        alice
            .try_log_in(USER_ALICE, PASS_ALICE)
            .unwrap_or_else(|e| panic!("{label}: valid alice login failed: {e:?}"));
        let mut bob = PgClient::connect(addr);
        bob.try_log_in(USER_BOB, PASS_BOB)
            .unwrap_or_else(|e| panic!("{label}: valid bob login failed: {e:?}"));

        // Wrong password rejected with 28P01
        let mut bad_pass = PgClient::connect(addr);
        let err = bad_pass
            .try_log_in(USER_ALICE, "wrong-password")
            .expect_err("wrong password must be denied");
        assert_eq!(
            error_sqlstate(&err),
            Some("28P01"),
            "{label}: wrong password must return 28P01, got {err:?}"
        );

        // Unknown role rejected with 28P01
        let mut bad_user = PgClient::connect(addr);
        let err = bad_user
            .try_log_in("mallory", "anything")
            .expect_err("unknown user must be denied");
        assert_eq!(
            error_sqlstate(&err),
            Some("28P01"),
            "{label}: unknown user must return 28P01, got {err:?}"
        );
    }

    // Verify bob (authenticated on follower) can write & alice (authenticated on leader) reads it
    let mut bob_f = PgClient::connect(cluster.pg_addr(follower));
    bob_f.try_log_in(USER_BOB, PASS_BOB).unwrap();
    let mut alice_l = PgClient::log_in_alice(cluster.pg_addr(leader));
    alice_l
        .simple("CREATE TABLE auth_check (id integer NOT NULL, who text); ALTER TABLE auth_check ADD PRIMARY KEY (id)")
        .assert_ok("CREATE TABLE auth_check");
    bob_f
        .simple("INSERT INTO auth_check VALUES (1, 'bob-via-follower')")
        .assert_ok("bob follower INSERT");
    let got = alice_l.simple("SELECT who FROM auth_check WHERE id = 1");
    got.assert_ok("alice leader SELECT");
    assert_eq!(got.rows, vec![vec![Some("bob-via-follower".into())]]);

    cluster.shutdown_all();
}

// =============================================================================
// 6. Leader Crash / Failover Mid-Workload: 0 Acknowledged-Write Loss, 0 Dupes
// =============================================================================

#[test]
fn replicated_pg_leader_crash_failover_zero_loss_zero_duplicates() {
    let mut cluster = PgCluster::start();
    let (leader1, term1) = cluster.wait_pg_leader(Duration::from_secs(15));
    let followers = cluster.followers_of(leader1);
    let f1 = followers[0];
    let f2 = followers[1];

    let mut c_leader = PgClient::log_in_alice(cluster.pg_addr(leader1));
    let mut c_f1 = PgClient::log_in_alice(cluster.pg_addr(f1));

    c_leader
        .simple("CREATE TABLE ledger (id integer NOT NULL, phase text NOT NULL); ALTER TABLE ledger ADD PRIMARY KEY (id)")
        .assert_ok("CREATE TABLE ledger");
    c_f1.parse_sync(
        "ins_ledger",
        "INSERT INTO ledger (id, phase) VALUES ($1, $2)",
    )
    .assert_ok("Parse ins_ledger");

    let mut acknowledged: BTreeSet<i32> = BTreeSet::new();

    // Phase 1: interleaved acknowledged writes across leader (simple & explicit tx) + follower (extended)
    for id in 1..=20i32 {
        if id % 3 == 0 {
            c_leader.simple("BEGIN").assert_ok("tx BEGIN");
            c_leader
                .simple(&format!("INSERT INTO ledger VALUES ({id}, 'pre-crash-tx')"))
                .assert_ok("tx INSERT");
            c_leader.simple("COMMIT").assert_ok("tx COMMIT");
            acknowledged.insert(id);
        } else if id % 2 == 0 {
            let r = c_f1.bind_describe_execute_sync(
                "",
                "ins_ledger",
                &[Some(&id.to_string()), Some("pre-crash-follower-ext")],
            );
            r.assert_ok("follower extended INSERT");
            acknowledged.insert(id);
        } else {
            c_leader
                .simple(&format!(
                    "INSERT INTO ledger VALUES ({id}, 'pre-crash-leader')"
                ))
                .assert_ok("leader simple INSERT");
            acknowledged.insert(id);
        }
    }

    // Crash leader1 abruptly mid-workload!
    drop(c_leader);
    cluster.kill_node(leader1);

    // Wait for new leader among surviving 2 nodes.
    let (leader2, _) = cluster.wait_new_pg_leader(leader1, term1, Duration::from_secs(20));
    let surv_follower = if leader2 == f1 { f2 } else { f1 };

    let mut c_l2 = PgClient::log_in_alice(cluster.pg_addr(leader2));
    let mut c_sf = PgClient::log_in_alice(cluster.pg_addr(surv_follower));

    // Phase 2: continue writes across new leader + surviving follower while leader1 is dead.
    for id in 21..=40i32 {
        let client = if id % 2 == 0 { &mut c_l2 } else { &mut c_sf };
        if let Some(res) =
            client.try_simple(&format!("INSERT INTO ledger VALUES ({id}, 'post-crash')"))
            && res.errors.is_empty()
        {
            acknowledged.insert(id);
        }
    }
    assert!(
        acknowledged.len() == 40,
        "all 40 pre+post-crash writes must succeed cleanly across failover, got {}",
        acknowledged.len()
    );

    // Restart crashed leader1 and verify ALL 3 nodes converge with 0 loss & 0 duplicates.
    cluster.start_node(leader1);
    let mut c_rejoined = PgClient::log_in_alice(cluster.pg_addr(leader1));
    let mut all_sets: Vec<Vec<i32>> = Vec::new();
    for (label, client) in [
        ("leader2", &mut c_l2),
        ("surv_follower", &mut c_sf),
        ("rejoined_leader1", &mut c_rejoined),
    ] {
        let res = client.simple("SELECT id FROM ledger ORDER BY id");
        res.assert_ok(label);
        let ids: Vec<i32> = res
            .rows
            .iter()
            .map(|r| r[0].as_deref().unwrap().parse::<i32>().unwrap())
            .collect();
        let unique: BTreeSet<i32> = ids.iter().copied().collect();
        assert_eq!(
            ids.len(),
            unique.len(),
            "{label}: duplicate rows detected: {ids:?}"
        );
        for &ack_id in &acknowledged {
            assert!(
                unique.contains(&ack_id),
                "{label}: acknowledged write {ack_id} was LOST across failover!"
            );
        }
        all_sets.push(ids);
    }
    assert_eq!(
        all_sets[0], all_sets[1],
        "leader2 vs surv_follower mismatch"
    );
    assert_eq!(
        all_sets[0], all_sets[2],
        "leader2 vs rejoined_leader1 mismatch"
    );

    cluster.shutdown_all();
}

// =============================================================================
// 7. V1+V2 Regression Coverage: 16 Concurrent Follower Writers, Isolation
//    (RR / SERIALIZABLE / RC in-block & Parse+Flush), Extended Flush/Pipeline,
//    Aborted DDL Parse-Error OID, UnknownOutcome `08007`, Reserved `__amphora_*`
//    `42939`, & Deterministic Snapshot-Install `refresh_schema_from_versioned`
// =============================================================================

fn pg_msg_parse(name: &str, sql: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&0i16.to_be_bytes());
    pg_frontend(b'P', &body)
}

fn pg_msg_bind(portal: &str, stmt: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(stmt.as_bytes());
    body.push(0);
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&0i16.to_be_bytes());
    pg_frontend(b'B', &body)
}

fn pg_msg_execute(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(&max_rows.to_be_bytes());
    pg_frontend(b'E', &body)
}

struct TcpRelay {
    port: u16,
    gate: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl TcpRelay {
    fn set_held(&self, held: bool) {
        let mut guard = self.gate.0.lock().unwrap();
        *guard = held;
        if !held {
            self.gate.1.notify_all();
        }
    }
}

fn wait_unheld(gate: &(std::sync::Mutex<bool>, std::sync::Condvar)) {
    let mut guard = gate.0.lock().unwrap();
    while *guard {
        guard = gate.1.wait(guard).unwrap();
    }
}

fn spawn_tcp_relay(to: u16) -> TcpRelay {
    let gate = std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let gate_accept = std::sync::Arc::clone(&gate);
    std::thread::spawn(move || {
        for inbound in listener.incoming() {
            let Ok(inbound) = inbound else { break };
            let gate = std::sync::Arc::clone(&gate_accept);
            std::thread::spawn(move || {
                wait_unheld(&gate);
                let Ok(outbound) = TcpStream::connect((Ipv4Addr::LOCALHOST, to)) else {
                    return;
                };
                let _ = inbound.set_nodelay(true);
                let _ = outbound.set_nodelay(true);
                let pump = |mut from: TcpStream,
                            mut to: TcpStream,
                            gate: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>| {
                    std::thread::spawn(move || {
                        let mut buf = vec![0u8; 64 * 1024];
                        while let Ok(n) = from.read(&mut buf) {
                            if n == 0 {
                                break;
                            }
                            wait_unheld(&gate);
                            if to.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                        let _ = to.shutdown(std::net::Shutdown::Both);
                        let _ = from.shutdown(std::net::Shutdown::Both);
                    })
                };
                pump(
                    inbound.try_clone().unwrap(),
                    outbound.try_clone().unwrap(),
                    std::sync::Arc::clone(&gate),
                );
                pump(outbound, inbound, gate);
            });
        }
    });
    TcpRelay { port, gate }
}

fn start_relayed_cluster() -> (PgCluster, Vec<TcpRelay>) {
    let dir = tempfile::tempdir().unwrap();
    let native_ports = [free_port(), free_port(), free_port()];
    let relays: Vec<TcpRelay> = native_ports.iter().map(|p| spawn_tcp_relay(*p)).collect();
    let members: Vec<serve::Member> = (0..3)
        .map(|i| serve::Member {
            node: (i as u64) + 1,
            addr: format!("127.0.0.1:{}", relays[i].port),
        })
        .collect();
    let node_dirs = [
        dir.path().join("node1"),
        dir.path().join("node2"),
        dir.path().join("node3"),
    ];
    let mut cluster = PgCluster {
        _dir: dir,
        node_dirs,
        native_ports,
        members,
        secret: vec![0xA5u8; 32],
        daemons: [None, None, None],
    };
    for i in 0..3 {
        cluster.start_node(i);
    }
    cluster.wait_pg_leader(Duration::from_secs(30));
    (cluster, relays)
}

#[test]
fn replicated_pg_16_concurrent_follower_writers_and_graceful_shutdown() {
    use std::sync::atomic::{AtomicI32, Ordering};
    let mut cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let follower = cluster.followers_of(leader)[0];

    let mut setup = PgClient::log_in_alice(cluster.pg_addr(leader));
    setup
        .simple("CREATE TABLE cw (k integer NOT NULL, v integer NOT NULL); ALTER TABLE cw ADD PRIMARY KEY (k)")
        .assert_ok("CREATE TABLE cw");
    let follower_addr = cluster.pg_addr(follower);
    PgClient::log_in_alice(follower_addr)
        .simple("SELECT v FROM cw")
        .assert_ok("warm follower");

    let next = std::sync::Arc::new(AtomicI32::new(1));
    let start = std::sync::Arc::new(std::sync::Barrier::new(16));
    let writers: Vec<_> = (0..16)
        .map(|_| {
            let next = std::sync::Arc::clone(&next);
            let start = std::sync::Arc::clone(&start);
            std::thread::spawn(move || {
                let mut c = PgClient::log_in_alice(follower_addr);
                let mut acked = 0usize;
                let mut refused = Vec::new();
                let mut slowest = Duration::ZERO;
                start.wait();
                for _ in 0..8 {
                    let k = next.fetch_add(1, Ordering::AcqRel);
                    let at = Instant::now();
                    let Some(res) = c.try_simple(&format!("INSERT INTO cw VALUES ({k}, {k})"))
                    else {
                        break;
                    };
                    slowest = slowest.max(at.elapsed());
                    match res.first_sqlstate() {
                        None => acked += 1,
                        Some(code) => refused.push(code.to_owned()),
                    }
                }
                (acked, refused, slowest)
            })
        })
        .collect();

    let mut total_acked = 0usize;
    let mut total_refused = Vec::new();
    let mut slowest = Duration::ZERO;
    for w in writers {
        let (a, r, s) = w.join().unwrap();
        total_acked += a;
        total_refused.extend(r);
        slowest = slowest.max(s);
    }
    assert!(
        total_acked == 128 && total_refused.is_empty() && slowest < Duration::from_secs(5),
        "16 concurrent follower writers must settle with 0 refusals and <5s tail: acked={total_acked} refused={total_refused:?} slowest={slowest:?}"
    );

    // Verify graceful shutdown refuses & drains BEFORE transferring leadership.
    let report = cluster.daemons[leader].take().unwrap().shutdown().unwrap();
    assert!(
        report.drained && report.remaining_in_flight == 0,
        "graceful shutdown must drain cleanly: {report:?}"
    );
    cluster.shutdown_all();
}

#[test]
fn replicated_pg_isolation_rr_serializable_rc_in_block_and_parse_flush() {
    let (cluster, relays) = start_relayed_cluster();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let follower = cluster.followers_of(leader)[0];

    let mut s1 = PgClient::log_in_alice(cluster.pg_addr(leader));
    let mut s2 = PgClient::log_in_alice(cluster.pg_addr(leader));
    s1.simple("CREATE TABLE iso (id integer NOT NULL, val integer NOT NULL); ALTER TABLE iso ADD PRIMARY KEY (id)")
        .assert_ok("create iso");
    s1.simple("CREATE TABLE audit (id integer NOT NULL, observed integer NOT NULL); ALTER TABLE audit ADD PRIMARY KEY (id)")
        .assert_ok("create audit");
    s1.simple("INSERT INTO iso VALUES (1, 10); INSERT INTO iso VALUES (2, 10)")
        .assert_ok("seed iso");

    // 1. Pure read-only REPEATABLE READ pins its snapshot across concurrent updates.
    s1.simple("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .assert_ok("BEGIN RR");
    let r1 = s1.simple("SELECT val FROM iso WHERE id = 1");
    r1.assert_ok("RR select 1");
    s2.simple("UPDATE iso SET val = 20 WHERE id = 1")
        .assert_ok("concurrent update");
    let r2 = s1.simple("SELECT val FROM iso WHERE id = 1");
    r2.assert_ok("RR select 2");
    s1.simple("COMMIT").assert_ok("RR commit");
    assert_eq!(r1.rows, vec![vec![Some("10".into())]]);
    assert_eq!(r2.rows, r1.rows, "pure read-only REPEATABLE READ drifted");

    // 2. REPEATABLE READ read -> write -> re-read keeps pinned snapshot (no jump on first write).
    s1.simple("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .assert_ok("BEGIN RR 2");
    let rr1 = s1.simple("SELECT val FROM iso WHERE id = 1");
    rr1.assert_ok("RR2 select 1");
    s2.simple("UPDATE iso SET val = 30 WHERE id = 1")
        .assert_ok("concurrent update 2");
    s1.simple("INSERT INTO audit VALUES (1, 20)")
        .assert_ok("RR2 insert audit");
    let rr2 = s1.simple("SELECT val FROM iso WHERE id = 1");
    rr2.assert_ok("RR2 select 2");
    let _ = s1.simple("COMMIT");
    assert_eq!(
        rr2.rows, rr1.rows,
        "REPEATABLE READ jumped snapshot on write"
    );

    // 3. SERIALIZABLE write-skew must abort one transaction with 40001.
    s1.simple("UPDATE iso SET val = 10 WHERE id IN (1, 2)")
        .assert_ok("reset iso");
    s1.simple("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .assert_ok("T1 BEGIN");
    s2.simple("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .assert_ok("T2 BEGIN");
    s1.simple("SELECT val FROM iso WHERE id = 1")
        .assert_ok("T1 read");
    s2.simple("SELECT val FROM iso WHERE id = 2")
        .assert_ok("T2 read");
    s1.simple("UPDATE iso SET val = 0 WHERE id = 2")
        .assert_ok("T1 write");
    s2.simple("UPDATE iso SET val = 0 WHERE id = 1")
        .assert_ok("T2 write");
    let c1 = s1.simple("COMMIT");
    let c2 = s2.simple("COMMIT");
    c1.assert_ok("T1 commit");
    assert_eq!(
        c2.first_sqlstate(),
        Some("40001"),
        "SERIALIZABLE write-skew must fail with 40001, got {:?}",
        c2.errors
    );

    // 4. Healthy follower READ COMMITTED block sees every acknowledged write (0/20 stale).
    let mut f_block = PgClient::log_in_alice(cluster.pg_addr(follower));
    let mut f_ext = PgClient::log_in_alice(cluster.pg_addr(follower));
    f_block.simple("BEGIN").assert_ok("follower BEGIN");
    for k in 100..120i32 {
        s1.simple(&format!("INSERT INTO iso VALUES ({k}, {k})"))
            .assert_ok("leader insert");
        let got = f_block.simple(&format!("SELECT val FROM iso WHERE id = {k}"));
        got.assert_ok("follower in-block RC read");
        assert_eq!(
            got.rows,
            vec![vec![Some(k.to_string())]],
            "stale READ COMMITTED in-block read on healthy follower at k={k}"
        );
    }

    // 5. Cut-off follower refuses both in-block RC SELECT and Execute after Parse+Flush (`57014`).
    let mut parse_flush = pg_msg_parse("s_cut", "SELECT val FROM iso WHERE id = 999");
    parse_flush.extend_from_slice(&pg_frontend(b'H', &[]));
    f_ext.send(&parse_flush);
    let (tag, _) = f_ext.recv().expect("ParseComplete after Flush");
    assert_eq!(tag, b'1');

    relays[follower].set_held(true);
    s1.simple("INSERT INTO iso VALUES (999, 999)")
        .assert_ok("quorum write while follower cut off");
    let cut_block = f_block.simple("SELECT val FROM iso WHERE id = 999");
    let cut_ext = f_ext.bind_describe_execute_sync("", "s_cut", &[]);
    relays[follower].set_held(false);
    assert!(
        !cut_block.errors.is_empty(),
        "cut-off follower must refuse in-block RC SELECT instead of returning stale rows"
    );
    assert!(
        !cut_ext.errors.is_empty(),
        "cut-off follower must refuse Execute after Parse+Flush instead of returning stale rows"
    );

    cluster.shutdown_all();
}

#[test]
fn replicated_pg_extended_flush_pipeline_begin_and_reserved_amphora_names() {
    let cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let follower = cluster.followers_of(leader)[0];

    let mut c0 = PgClient::log_in_alice(cluster.pg_addr(leader));
    let mut c1 = PgClient::log_in_alice(cluster.pg_addr(follower));
    c0.simple(
        "CREATE TABLE t_ext (id integer NOT NULL, v text); ALTER TABLE t_ext ADD PRIMARY KEY (id)",
    )
    .assert_ok("setup t_ext");

    // 1. Extended Flush must NOT emit CommandComplete for uncommitted implicit replicated write.
    let mut pre_wire = pg_msg_parse("", "INSERT INTO t_ext VALUES (1, 'uncommitted')");
    pre_wire.extend_from_slice(&pg_msg_bind("", ""));
    pre_wire.extend_from_slice(&pg_msg_execute("", 0));
    pre_wire.extend_from_slice(&pg_frontend(b'H', &[]));
    c0.send(&pre_wire);
    let (t1, _) = c0.recv().expect("ParseComplete");
    let (t2, _) = c0.recv().expect("BindComplete");
    assert_eq!((t1, t2), (b'1', b'2'));
    c0.stream
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    assert!(
        c0.recv().is_none(),
        "Flush must not emit CommandComplete before Sync commits to Raft quorum"
    );
    c0.stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();

    // Abort implicit cycle before Sync; verify 0 rows persisted.
    let mut abort_wire = pg_msg_parse("", "SELECT 1 / 0");
    abort_wire.extend_from_slice(&pg_msg_bind("", ""));
    abort_wire.extend_from_slice(&pg_msg_execute("", 0));
    abort_wire.extend_from_slice(&pg_frontend(b'S', &[]));
    c0.send(&abort_wire);
    let aborted = c0.read_until_rfq();
    assert_eq!(aborted.first_sqlstate(), Some("22012"));
    assert_eq!(
        aborted.order, "C1EZ",
        "the held INSERT's reply, then the failing Parse and Bind's, as a standalone server sends them"
    );
    let rows = c1.simple("SELECT id FROM t_ext");
    rows.assert_ok("verify empty");
    assert!(rows.rows.is_empty(), "aborted implicit write leaked rows");

    // 2. Extended pipeline Execute(INSERT) + Execute(BEGIN) + Sync must preserve both CommandComplete tags.
    let mut pipe = pg_msg_parse("p1", "INSERT INTO t_ext VALUES (2, 'pipe')");
    pipe.extend_from_slice(&pg_msg_bind("", "p1"));
    pipe.extend_from_slice(&pg_msg_execute("", 0));
    pipe.extend_from_slice(&pg_msg_parse("p2", "BEGIN"));
    pipe.extend_from_slice(&pg_msg_bind("", "p2"));
    pipe.extend_from_slice(&pg_msg_execute("", 0));
    pipe.extend_from_slice(&pg_frontend(b'S', &[]));
    c0.send(&pipe);
    let piped = c0.read_until_rfq();
    piped.assert_ok("extended INSERT + BEGIN + Sync");
    assert_eq!(piped.tags, vec!["INSERT 0 1", "BEGIN"]);
    assert_eq!(piped.order, "12C12CZ");
    assert_eq!(piped.tx_status, b'T');
    c0.simple("ROLLBACK").assert_ok("rollback piped tx");

    // 3. User PG DDL/DML naming `__amphora_*` must be rejected with 42939 (`reserved_name`).
    for sql in [
        "CREATE TABLE __amphora_ghost (id integer)",
        "CREATE TABLE \"__AMPHORA_GHOST2\" (id integer)",
        "SELECT * FROM __amphora_replica",
    ] {
        let res = c0.simple(sql);
        assert_eq!(
            res.first_sqlstate(),
            Some("42939"),
            "simple `{sql}` must fail with 42939, got {:?}",
            res.errors
        );
        let ext = c0.parse_sync("bad_res", sql);
        assert_eq!(
            ext.first_sqlstate(),
            Some("42939"),
            "extended Parse `{sql}` must fail with 42939, got {:?}",
            ext.errors
        );
    }

    cluster.shutdown_all();
}

#[test]
fn replicated_pg_parse_error_oid_durability_and_unknown_outcome_08007() {
    let (mut cluster, relays) = start_relayed_cluster();
    let (leader1, term1) = cluster.wait_pg_leader(Duration::from_secs(15));
    let follower = cluster.followers_of(leader1)[0];

    // 1. UnknownOutcome on cut-off follower COMMIT reports `08007` (NEVER `40000`).
    let mut l = PgClient::log_in_alice(cluster.pg_addr(leader1));
    l.simple("CREATE TABLE acct (k integer NOT NULL, v integer NOT NULL); ALTER TABLE acct ADD PRIMARY KEY (k)")
        .assert_ok("ddl");
    l.simple("INSERT INTO acct VALUES (1, 100)")
        .assert_ok("seed");
    let mut fc = PgClient::log_in_alice(cluster.pg_addr(follower));
    fc.simple("BEGIN").assert_ok("begin");
    fc.simple("UPDATE acct SET v = v + 10 WHERE k = 1")
        .assert_ok("update");
    relays[follower].set_held(true);
    let commit_res = fc.simple("COMMIT");
    relays[follower].set_held(false);
    assert_eq!(
        commit_res.first_sqlstate(),
        Some("08007"),
        "UnknownOutcome must report 08007 (transaction_resolution_unknown), got {:?}",
        commit_res.errors
    );
    drop(fc);

    // 2. Aborted DDL on SQL parse error (`42601`) replicates `spent_pg_next_oid` BEFORE replying.
    l.simple("CREATE TABLE anchor_parse (id integer NOT NULL)")
        .assert_ok("anchor");
    let anchor_oid = query_pg_class_oid(&mut l, "anchor_parse");
    l.simple("BEGIN").assert_ok("begin parse");
    l.simple("CREATE TABLE doomed_parse (id integer NOT NULL)")
        .assert_ok("doomed parse");
    let doomed_oid = query_pg_class_oid(&mut l, "doomed_parse");
    assert!(doomed_oid > anchor_oid);
    let parse_err = l.simple("SELECT * FROM (");
    assert_eq!(parse_err.first_sqlstate(), Some("42601"));
    assert_eq!(parse_err.tx_status, b'E');

    drop(l);
    cluster.kill_node(leader1);
    let (leader2, _) = cluster.wait_new_pg_leader(leader1, term1, Duration::from_secs(20));
    let mut l2 = PgClient::log_in_alice(cluster.pg_addr(leader2));
    l2.simple("CREATE TABLE survivor_parse (id integer NOT NULL)")
        .assert_ok("survivor parse");
    let survivor_oid = query_pg_class_oid(&mut l2, "survivor_parse");
    assert!(
        survivor_oid > doomed_oid,
        "aborted parse-error DDL OID {doomed_oid} was reused by {survivor_oid}"
    );

    cluster.shutdown_all();
}

/// AC-T1.1.1. Do: from a follower's session at `synchronous_commit = off`, commit once with the
/// cluster whole and read the row on the leader, then commit with the follower cut off from it.
/// Expect: the setting shown; the first commit there once acknowledged; the second never
/// acknowledged but refused `08007`, as at `on`: no value skips the quorum that decides a commit.
#[test]
fn replicated_pg_a_commit_at_synchronous_commit_off_waits_for_its_quorum() {
    let (cluster, relays) = start_relayed_cluster();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let follower = cluster.followers_of(leader)[0];
    let mut l = PgClient::log_in_alice(cluster.pg_addr(leader));
    l.simple("CREATE TABLE acct (k integer NOT NULL, v integer NOT NULL); ALTER TABLE acct ADD PRIMARY KEY (k)")
        .assert_ok("ddl");
    l.simple("INSERT INTO acct VALUES (1, 100)")
        .assert_ok("seed");

    let mut f = PgClient::log_in_alice(cluster.pg_addr(follower));
    f.simple("SET synchronous_commit = off").assert_ok("set");
    assert_eq!(one_value(&mut f, "SHOW synchronous_commit"), "off");
    f.simple("UPDATE acct SET v = v + 1 WHERE k = 1")
        .assert_ok("commit with a quorum");
    assert_eq!(one_value(&mut l, "SELECT v FROM acct WHERE k = 1"), "101");

    f.simple("BEGIN").assert_ok("begin");
    f.simple("UPDATE acct SET v = v + 1 WHERE k = 1")
        .assert_ok("update");
    relays[follower].set_held(true);
    let cut_off = f.simple("COMMIT");
    relays[follower].set_held(false);
    assert_eq!(
        cut_off.first_sqlstate(),
        Some("08007"),
        "{:?}",
        cut_off.errors
    );
    cluster.shutdown_all();
}

#[test]
fn replicated_pg_snapshot_install_refreshes_schema_and_prunes_rowids() {
    let mut cluster = PgCluster::start();
    let (leader, _) = cluster.wait_pg_leader(Duration::from_secs(15));
    let f2 = cluster.followers_of(leader)[1];

    let mut c_leader = PgClient::log_in_alice(cluster.pg_addr(leader));
    c_leader
        .simple("CREATE TABLE temp_drop (val text); INSERT INTO temp_drop VALUES ('before-drop')")
        .assert_ok("create + insert temp_drop");
    c_leader
        .simple("CREATE TABLE nopk (val text); INSERT INTO nopk VALUES ('row1')")
        .assert_ok("create + insert nopk");

    // Stop f2, drop temp_drop, create post_snap + insert more rows, compact leader log to 0.
    cluster.kill_node(f2);
    c_leader
        .simple("DROP TABLE IF EXISTS temp_drop")
        .assert_ok("drop temp_drop");
    c_leader
        .simple("CREATE TABLE snap_live (id integer NOT NULL, msg text); ALTER TABLE snap_live ADD PRIMARY KEY (id)")
        .assert_ok("create snap_live");
    for i in 1..=20i32 {
        c_leader
            .simple(&format!("INSERT INTO snap_live VALUES ({i}, 's-{i}')"))
            .assert_ok("insert snap_live");
    }
    c_leader
        .simple("INSERT INTO nopk VALUES ('row2')")
        .assert_ok("insert nopk row2");
    assert!(
        cluster
            .pg_replica(leader)
            .compact_log(0, Instant::now() + Duration::from_secs(10))
            .expect("compact leader"),
        "leader log must compact before f2 restarts"
    );

    // Restart f2: must install streaming snapshot, call refresh_schema_from_versioned without
    // fencing, reflect dropped/created tables, and allocate non-colliding rowids on nopk!
    cluster.start_node(f2);
    let mut c_f2 = PgClient::log_in_alice(cluster.pg_addr(f2));
    let cnt = c_f2.simple("SELECT count(*) FROM snap_live");
    cnt.assert_ok("f2 post-snapshot snap_live count");
    assert_eq!(cnt.rows, vec![vec![Some("20".into())]]);
    let gone = c_f2.simple("SELECT * FROM temp_drop");
    assert_eq!(
        gone.first_sqlstate(),
        Some("42P01"),
        "dropped table must be absent after snapshot install"
    );
    c_f2.simple("INSERT INTO nopk VALUES ('row3-from-f2')")
        .assert_ok("f2 insert into PK-less table after snapshot install");
    let all_nopk = c_leader.simple("SELECT val FROM nopk ORDER BY val");
    all_nopk.assert_ok("leader reads nopk");
    assert_eq!(
        all_nopk.rows,
        vec![
            vec![Some("row1".into())],
            vec![Some("row2".into())],
            vec![Some("row3-from-f2".into())],
        ]
    );

    cluster.shutdown_all();
}

// =============================================================================
// READ COMMITTED on every node, constraints between nodes, pipelined reply order
// =============================================================================

fn pg_msg_describe_portal() -> Vec<u8> {
    pg_frontend(b'D', b"P\0")
}

/// Runs `statement(writer, turn)` for `turns` turns on each of `writers` sessions, spread over every
/// node, all started together: how many were answered, and the SQLSTATEs of those refused.
fn on_every_node(
    cluster: &PgCluster,
    writers: usize,
    turns: usize,
    statement: impl Fn(usize, usize) -> String + Send + Sync + 'static,
) -> (usize, Vec<String>) {
    let statement = std::sync::Arc::new(statement);
    let start = std::sync::Arc::new(std::sync::Barrier::new(writers));
    let sessions: Vec<_> = (0..writers)
        .map(|writer| {
            let addr = cluster.pg_addr(writer % 3);
            let (statement, start) = (statement.clone(), start.clone());
            std::thread::spawn(move || {
                let mut session = PgClient::log_in_alice(addr);
                start.wait();
                (0..turns)
                    .map(|turn| {
                        let answer = session.simple(&statement(writer, turn));
                        answer.first_sqlstate().map(str::to_owned)
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let answers: Vec<_> = sessions
        .into_iter()
        .flat_map(|session| session.join().unwrap())
        .collect();
    let refused: Vec<String> = answers.iter().flatten().cloned().collect();
    (answers.len() - refused.len(), refused)
}

fn one_value(session: &mut PgClient, sql: &str) -> String {
    let answer = session.simple(sql);
    answer.assert_ok(sql);
    answer.rows[0][0].clone().unwrap()
}

/// What `pg_is_in_recovery()` answers on a session, bare and schema-qualified (libpq's
/// `target_session_attrs` asks the qualified form, fe-connect.c:4476-4486), by Simple Query and by
/// the prepared `in_recovery` statement each session parsed at login.
fn in_recovery_answers(session: &mut PgClient) -> [String; 3] {
    let prepared = session.bind_describe_execute_sync("", "in_recovery", &[]);
    prepared.assert_ok("EXECUTE in_recovery");
    [
        one_value(session, "SELECT pg_is_in_recovery()"),
        one_value(session, "SELECT pg_catalog.pg_is_in_recovery()"),
        prepared.rows[0][0].clone().unwrap(),
    ]
}

/// AC-PG.1.3, AC-T1.8.4 (PostgreSQL 19's `pg_is_in_recovery()`, xlogfuncs.c:662, is how a client
/// tells a primary from a standby). Do: on a three-node group, ask every member, by Simple Query
/// and by a statement prepared before any failover; kill the leader and ask the survivors again on
/// the sessions they had. Expect: `f` on the leader and `t` on both followers; after the failover,
/// `f` on the new leader and `t` on the surviving follower, the prepared statement included.
#[test]
fn replicated_pg_is_in_recovery_names_the_leader_and_moves_with_a_failover() {
    let mut cluster = PgCluster::start();
    let (leader1, term1) = cluster.wait_pg_leader(Duration::from_secs(15));
    let until = Instant::now() + Duration::from_secs(15);
    for idx in 0..3 {
        assert!(cluster.names_leader(idx, (leader1 as u64) + 1, term1, until));
    }
    let mut sessions: Vec<PgClient> = (0..3)
        .map(|idx| {
            let mut session = PgClient::log_in_alice(cluster.pg_addr(idx));
            session
                .parse_sync("in_recovery", "SELECT pg_is_in_recovery()")
                .assert_ok("PARSE in_recovery");
            session
        })
        .collect();
    for (idx, session) in sessions.iter_mut().enumerate() {
        let want_hot_standby = if idx == leader1 { "off" } else { "on" };
        assert_eq!(
            session.startup_param("in_hot_standby"),
            Some(want_hot_standby),
            "startup in_hot_standby on member {idx}, leader {leader1}"
        );
        let expected = if idx == leader1 { "f" } else { "t" };
        assert_eq!(
            in_recovery_answers(session),
            [expected; 3].map(str::to_owned),
            "member {idx}, leader {leader1}"
        );
    }

    drop(sessions.remove(leader1));
    cluster.kill_node(leader1);
    let (leader2, term2) = cluster.wait_new_pg_leader(leader1, term1, Duration::from_secs(20));
    let until = Instant::now() + Duration::from_secs(15);
    for idx in cluster.followers_of(leader2).into_iter().chain([leader2]) {
        assert!(cluster.names_leader(idx, (leader2 as u64) + 1, term2, until));
    }
    let survivors: Vec<usize> = (0..3).filter(|&idx| idx != leader1).collect();
    for (session, idx) in sessions.iter_mut().zip(survivors) {
        let promoted_first = session.simple("SELECT pg_is_in_recovery()");
        promoted_first.assert_ok("post-failover pg_is_in_recovery");
        let expected_updates: Vec<(String, String)> = if idx == leader2 {
            vec![("in_hot_standby".to_owned(), "off".to_owned())]
        } else {
            Vec::new()
        };
        assert_eq!(
            promoted_first.params, expected_updates,
            "post-failover ParameterStatus update on member {idx}, leader {leader2}"
        );
        let expected = if idx == leader2 { "f" } else { "t" };
        assert_eq!(
            promoted_first.rows[0][0].as_deref(),
            Some(expected),
            "post-failover simple query on member {idx}, leader {leader2}"
        );
        let second = session.simple("SELECT pg_is_in_recovery()");
        second.assert_ok("second post-failover pg_is_in_recovery");
        assert!(
            second.params.is_empty(),
            "unchanged in_hot_standby must not be reported again on member {idx}: {:?}",
            second.params
        );
        assert_eq!(
            in_recovery_answers(session),
            [expected; 3].map(str::to_owned),
            "member {idx} after the failover, leader {leader2}"
        );
    }
    drop(sessions);
    cluster.shutdown_all();
}

fn find_psql() -> Option<PathBuf> {
    for candidate in [
        "/opt/homebrew/opt/postgresql@19/bin/psql",
        "/opt/homebrew/bin/psql",
        "psql",
    ] {
        if Command::new(candidate)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            return Some(PathBuf::from(candidate));
        }
    }
    None
}

fn psql_multi_host_conninfo(addrs: &[SocketAddr], target_session_attrs: &str) -> String {
    let hosts: Vec<&str> = vec!["127.0.0.1"; addrs.len()];
    let ports: Vec<String> = addrs.iter().map(|a| a.port().to_string()).collect();
    format!(
        "host={} port={} user={} dbname={} target_session_attrs={} connect_timeout=10",
        hosts.join(","),
        ports.join(","),
        USER_ALICE,
        USER_ALICE,
        target_session_attrs,
    )
}

fn run_psql(
    psql: &PathBuf,
    addrs: &[SocketAddr],
    target_session_attrs: &str,
    sql: &str,
) -> std::process::Output {
    let conninfo = psql_multi_host_conninfo(addrs, target_session_attrs);
    Command::new(psql)
        .args([
            "-X",
            "-q",
            "-t",
            "-A",
            "-v",
            "ON_ERROR_STOP=1",
            &conninfo,
            "-c",
            sql,
        ])
        .env("PGPASSWORD", PASS_ALICE)
        .output()
        .expect("spawn psql")
}

/// AC-PG.1.3, AC-T1.8.4 (PostgreSQL 19 libpq `target_session_attrs=primary|standby` reads the
/// startup `in_hot_standby` ParameterStatus, `fe-connect.c:4466-4496`). Do: on a 3-node daemon
/// cluster, connect with stock PostgreSQL 19 `psql` passing followers first for `primary` and the
/// leader first for `standby`, plus negative follower-only/leader-only lists; then kill the leader
/// and repeat against the full 3-host list (dead leader first). Expect: `primary` lands on the
/// leader (`pg_is_in_recovery() = f`), `standby` lands on a follower (`t`), negative lists fail,
/// and both re-route cleanly after failover.
#[test]
fn replicated_pg_libpq_target_session_attrs_routes_primary_and_standby_across_failover() {
    let mut cluster = PgCluster::start();
    let (leader1, term1) = cluster.wait_pg_leader(Duration::from_secs(15));
    let until = Instant::now() + Duration::from_secs(15);
    for idx in 0..3 {
        assert!(cluster.names_leader(idx, (leader1 as u64) + 1, term1, until));
    }

    let addrs: [SocketAddr; 3] = [cluster.pg_addr(0), cluster.pg_addr(1), cluster.pg_addr(2)];
    for (idx, &addr) in addrs.iter().enumerate() {
        let client = PgClient::log_in_alice(addr);
        let want = if idx == leader1 { "off" } else { "on" };
        assert_eq!(
            client.startup_param("in_hot_standby"),
            Some(want),
            "startup in_hot_standby on member {idx}, leader {leader1}"
        );
    }

    let followers1 = cluster.followers_of(leader1);
    assert_eq!(followers1.len(), 2);
    let psql = find_psql();

    if let Some(ref psql) = psql {
        let followers_first = [addrs[followers1[0]], addrs[followers1[1]], addrs[leader1]];
        let primary_out = run_psql(
            psql,
            &followers_first,
            "primary",
            "SELECT pg_is_in_recovery()",
        );
        assert!(
            primary_out.status.success(),
            "psql primary failed: stdout={} stderr={}",
            String::from_utf8_lossy(&primary_out.stdout),
            String::from_utf8_lossy(&primary_out.stderr),
        );
        assert_eq!(
            String::from_utf8_lossy(&primary_out.stdout).trim(),
            "f",
            "target_session_attrs=primary must land on leader"
        );

        let leader_first = [addrs[leader1], addrs[followers1[0]], addrs[followers1[1]]];
        let standby_out = run_psql(psql, &leader_first, "standby", "SELECT pg_is_in_recovery()");
        assert!(
            standby_out.status.success(),
            "psql standby failed: stdout={} stderr={}",
            String::from_utf8_lossy(&standby_out.stdout),
            String::from_utf8_lossy(&standby_out.stderr),
        );
        assert_eq!(
            String::from_utf8_lossy(&standby_out.stdout).trim(),
            "t",
            "target_session_attrs=standby must land on follower"
        );

        let write_out = run_psql(
            psql,
            &followers_first,
            "primary",
            "CREATE TABLE tsa_route (id bigint NOT NULL); \
             ALTER TABLE tsa_route ADD PRIMARY KEY (id); \
             INSERT INTO tsa_route VALUES (1);",
        );
        assert!(
            write_out.status.success(),
            "psql primary write failed: stdout={} stderr={}",
            String::from_utf8_lossy(&write_out.stdout),
            String::from_utf8_lossy(&write_out.stderr),
        );

        let read_standby = run_psql(
            psql,
            &leader_first,
            "standby",
            "SELECT count(*) FROM tsa_route",
        );
        assert!(
            read_standby.status.success(),
            "psql standby read failed: stdout={} stderr={}",
            String::from_utf8_lossy(&read_standby.stdout),
            String::from_utf8_lossy(&read_standby.stderr),
        );
        assert_eq!(String::from_utf8_lossy(&read_standby.stdout).trim(), "1");

        let no_primary = run_psql(
            psql,
            &[addrs[followers1[0]], addrs[followers1[1]]],
            "primary",
            "SELECT pg_is_in_recovery()",
        );
        assert!(
            !no_primary.status.success(),
            "target_session_attrs=primary against followers-only must fail"
        );

        let no_standby = run_psql(
            psql,
            &[addrs[leader1]],
            "standby",
            "SELECT pg_is_in_recovery()",
        );
        assert!(
            !no_standby.status.success(),
            "target_session_attrs=standby against leader-only must fail"
        );
    }

    cluster.kill_node(leader1);
    let (leader2, term2) = cluster.wait_new_pg_leader(leader1, term1, Duration::from_secs(20));
    let until = Instant::now() + Duration::from_secs(15);
    let followers2 = cluster.followers_of(leader2);
    assert_eq!(followers2.len(), 1);
    let survivor_follower = followers2[0];
    for idx in [leader2, survivor_follower] {
        assert!(cluster.names_leader(idx, (leader2 as u64) + 1, term2, until));
        let client = PgClient::log_in_alice(addrs[idx]);
        let want = if idx == leader2 { "off" } else { "on" };
        assert_eq!(
            client.startup_param("in_hot_standby"),
            Some(want),
            "post-failover startup in_hot_standby on member {idx}, leader {leader2}"
        );
    }

    if let Some(ref psql) = psql {
        let post_primary_list = [addrs[leader1], addrs[survivor_follower], addrs[leader2]];
        let post_primary = run_psql(
            psql,
            &post_primary_list,
            "primary",
            "INSERT INTO tsa_route VALUES (2); SELECT pg_is_in_recovery();",
        );
        assert!(
            post_primary.status.success(),
            "post-failover psql primary failed: stdout={} stderr={}",
            String::from_utf8_lossy(&post_primary.stdout),
            String::from_utf8_lossy(&post_primary.stderr),
        );
        assert_eq!(
            String::from_utf8_lossy(&post_primary.stdout).trim(),
            "f",
            "post-failover target_session_attrs=primary must land on new leader"
        );

        let post_standby_list = [addrs[leader1], addrs[leader2], addrs[survivor_follower]];
        let post_standby = run_psql(
            psql,
            &post_standby_list,
            "standby",
            "SELECT pg_is_in_recovery(), count(*) FROM tsa_route",
        );
        assert!(
            post_standby.status.success(),
            "post-failover psql standby failed: stdout={} stderr={}",
            String::from_utf8_lossy(&post_standby.stdout),
            String::from_utf8_lossy(&post_standby.stderr),
        );
        assert_eq!(
            String::from_utf8_lossy(&post_standby.stdout).trim(),
            "t|2",
            "post-failover target_session_attrs=standby must land on surviving follower with replicated rows"
        );

        let post_no_primary = run_psql(
            psql,
            &[addrs[leader1], addrs[survivor_follower]],
            "primary",
            "SELECT pg_is_in_recovery()",
        );
        assert!(
            !post_no_primary.status.success(),
            "post-failover primary against dead+follower must fail"
        );

        let post_no_standby = run_psql(
            psql,
            &[addrs[leader1], addrs[leader2]],
            "standby",
            "SELECT pg_is_in_recovery()",
        );
        assert!(
            !post_no_standby.status.success(),
            "post-failover standby against dead+leader must fail"
        );
    }

    cluster.shutdown_all();
}

/// Do: at READ COMMITTED, from sessions on the leader and both followers at once, insert distinct
/// rows, update keyed rows beside inserts into the same table, and add one to a single row. Expect:
/// none refused (19 never answers 40001 at this level), every row there, and the single row up by
/// the number of statements answered. Two SERIALIZABLE transactions on two nodes that skew a write
/// are still refused one.
#[test]
fn replicated_pg_read_committed_statements_on_every_node_are_never_refused() {
    let cluster = PgCluster::start();
    let mut first = PgClient::log_in_alice(cluster.pg_addr(0));
    first
        .simple(
            "CREATE TABLE rc (id bigint NOT NULL, v bigint); ALTER TABLE rc ADD PRIMARY KEY (id)",
        )
        .assert_ok("create rc");

    let inserted = on_every_node(&cluster, 16, 8, |writer, turn| {
        format!("INSERT INTO rc VALUES ({}, 0)", writer * 8 + turn)
    });
    assert_eq!(inserted, (128, Vec::new()), "distinct rows, every node");
    assert_eq!(one_value(&mut first, "SELECT count(*) FROM rc"), "128");

    let mixed = on_every_node(&cluster, 6, 12, |writer, turn| {
        if writer < 3 {
            format!("UPDATE rc SET v = v + 1 WHERE id = {}", writer * 12 + turn)
        } else {
            format!("INSERT INTO rc VALUES ({}, 0)", 1000 + writer * 12 + turn)
        }
    });
    assert_eq!(mixed, (72, Vec::new()), "keyed updates beside inserts");
    assert_eq!(
        one_value(&mut first, "SELECT count(*) FROM rc WHERE v = 1"),
        "36"
    );

    let counted = on_every_node(&cluster, 3, 20, |_, _| {
        "UPDATE rc SET v = v + 1 WHERE id = 127".to_owned()
    });
    assert_eq!(counted, (60, Vec::new()), "one row from every node");
    assert_eq!(
        one_value(&mut first, "SELECT v FROM rc WHERE id = 127"),
        "60",
        "every answered update counts once"
    );

    let mut second = PgClient::log_in_alice(cluster.pg_addr(1));
    for session in [&mut first, &mut second] {
        session
            .simple("BEGIN ISOLATION LEVEL SERIALIZABLE")
            .assert_ok("begin");
        session
            .simple("SELECT count(*) FROM rc WHERE v = 0")
            .assert_ok("read");
    }
    first
        .simple("UPDATE rc SET v = 9 WHERE id = 100")
        .assert_ok("skew 1");
    second
        .simple("UPDATE rc SET v = 9 WHERE id = 101")
        .assert_ok("skew 2");
    first.simple("COMMIT").assert_ok("first commit");
    assert_eq!(second.simple("COMMIT").first_sqlstate(), Some("40001"));
    cluster.shutdown_all();
}

/// Do: run one extended-protocol `UPDATE v = v + 1` a cycle on one row from every node, then race
/// `INSERT`s of the same keys. Expect: every update answered whole and counted once, though some ran
/// again, and each key inserted once, the others refused 23505, what they meet when run again.
#[test]
fn replicated_pg_a_refused_autocommit_execute_runs_again_whole() {
    let cluster = PgCluster::start();
    let mut setup = PgClient::log_in_alice(cluster.pg_addr(0));
    setup
        .simple("CREATE TABLE n (id bigint NOT NULL, v bigint); ALTER TABLE n ADD PRIMARY KEY (id)")
        .assert_ok("create n");
    setup
        .simple("INSERT INTO n VALUES (1, 0)")
        .assert_ok("seed n");
    let start = std::sync::Arc::new(std::sync::Barrier::new(3));
    let sessions: Vec<_> = (0..3)
        .map(|node| {
            let addr = cluster.pg_addr(node);
            let start = start.clone();
            std::thread::spawn(move || {
                let mut session = PgClient::log_in_alice(addr);
                session
                    .parse_sync("add", "UPDATE n SET v = v + 1 WHERE id = 1 ")
                    .assert_ok("parse add");
                session
                    .parse_sync("put", "INSERT INTO n VALUES ($1, 0)")
                    .assert_ok("parse put");
                start.wait();
                for _ in 0..20 {
                    let answer = session.bind_describe_execute_sync("", "add", &[]);
                    answer.assert_ok("add");
                    assert_eq!(
                        (answer.order.as_str(), &answer.tags[..]),
                        ("2nCZ", &["UPDATE 1".to_owned()][..])
                    );
                }
                (100..110)
                    .map(|key| {
                        start.wait();
                        let key = format!("{key}");
                        let answer = session.bind_describe_execute_sync("", "put", &[Some(&key)]);
                        answer.first_sqlstate().map(str::to_owned)
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let puts: Vec<_> = sessions
        .into_iter()
        .flat_map(|session| session.join().unwrap())
        .collect();
    let count = |want: Option<&str>| puts.iter().filter(|put| put.as_deref() == want).count();
    assert_eq!(
        (count(None), count(Some("23505"))),
        (10, 20),
        "one of three wins each key: {puts:?}"
    );
    assert_eq!(one_value(&mut setup, "SELECT v FROM n WHERE id = 1"), "60");
    cluster.shutdown_all();
}

/// Do: at READ COMMITTED on two nodes, write what only a constraint keeps apart: one text key twice,
/// a child of a parent being deleted, an index of a table being written, and a row beside one held
/// FOR UPDATE. Expect: whichever commits second is refused, and no duplicate, orphan or short index
/// is left. A NULL key is never another's, and a parent's other columns are no child's concern.
#[test]
fn replicated_pg_constraints_hold_between_nodes_at_read_committed() {
    let cluster = PgCluster::start();
    let mut a = PgClient::log_in_alice(cluster.pg_addr(0));
    let mut b = PgClient::log_in_alice(cluster.pg_addr(1));
    for ddl in [
        "CREATE TABLE named (k text NOT NULL, v bigint)",
        "ALTER TABLE named ADD PRIMARY KEY (k)",
        "CREATE TABLE loose (k text, v bigint)",
        "CREATE UNIQUE INDEX loose_k ON loose (k)",
        "CREATE TABLE parent (id bigint NOT NULL, v bigint)",
        "ALTER TABLE parent ADD PRIMARY KEY (id)",
        "CREATE TABLE child (id bigint NOT NULL, parent bigint)",
        "ALTER TABLE child ADD PRIMARY KEY (id)",
        "ALTER TABLE child ADD FOREIGN KEY (parent) REFERENCES parent",
        "INSERT INTO parent VALUES (1, 0), (2, 0), (3, 0)",
    ] {
        a.simple(ddl).assert_ok(ddl);
    }
    // Both write in a block of their own; `a` commits first. What each COMMIT answers.
    let mut both = |one: &str, other: &str| {
        for (session, sql) in [(&mut a, one), (&mut b, other)] {
            session.simple("BEGIN").assert_ok("begin");
            session.simple(sql).assert_ok(sql);
        }
        let first = a.simple("COMMIT").first_sqlstate().map(str::to_owned);
        let second = b.simple("COMMIT").first_sqlstate().map(str::to_owned);
        (first, second)
    };
    let refused = (None, Some("40001".to_owned()));

    assert_eq!(
        both(
            "INSERT INTO named VALUES ('same', 1)",
            "INSERT INTO named VALUES ('same', 2)"
        ),
        refused,
        "one text key"
    );
    assert_eq!(
        both(
            "INSERT INTO named VALUES ('left', 1)",
            "INSERT INTO named VALUES ('right', 2)"
        ),
        (None, None),
        "two text keys"
    );
    assert_eq!(
        both(
            "INSERT INTO loose VALUES (NULL, 1)",
            "INSERT INTO loose VALUES (NULL, 2)"
        ),
        (None, None),
        "two NULL keys"
    );
    assert_eq!(
        both(
            "DELETE FROM parent WHERE id = 1",
            "INSERT INTO child VALUES (10, 1)"
        ),
        refused,
        "a child of a deleted parent"
    );
    assert_eq!(
        both(
            "INSERT INTO child VALUES (20, 2)",
            "DELETE FROM parent WHERE id = 2"
        ),
        refused,
        "the parent of a new child"
    );
    assert_eq!(
        both(
            "UPDATE parent SET v = 1 WHERE id = 3",
            "INSERT INTO child VALUES (30, 3)"
        ),
        (None, None),
        "a child of a parent whose other column changed"
    );
    assert_eq!(
        both(
            "INSERT INTO parent VALUES (7, 700)",
            "CREATE INDEX parent_v ON parent (v)"
        ),
        refused,
        "an index built beside a write"
    );
    assert_eq!(
        one_value(&mut a, "SELECT count(*) FROM named WHERE k = 'same'"),
        "1"
    );
    assert_eq!(
        one_value(&mut a, "SELECT count(*) FROM child WHERE parent = 1"),
        "0"
    );

    a.simple("BEGIN").assert_ok("begin lock");
    a.simple("SELECT v FROM parent WHERE id = 3 FOR UPDATE")
        .assert_ok("lock");
    b.simple("UPDATE parent SET v = 2 WHERE id = 3")
        .assert_ok("change the locked row");
    a.simple("INSERT INTO named VALUES ('under lock', 1)")
        .assert_ok("write under lock");
    assert_eq!(a.simple("COMMIT").first_sqlstate(), Some("40001"));
    cluster.shutdown_all();
}

/// Do: in a READ COMMITTED block that has written, on one node, read and write again after another
/// node's commits, by both protocols. Expect: each statement sees those commits and the block's own
/// uncommitted writes, its write to a row changed before it lands on the new version, and the block
/// commits; a row it wrote before another changed it is refused at COMMIT. REPEATABLE READ keeps its
/// first snapshot throughout.
#[test]
fn replicated_pg_read_committed_block_reads_later_commits_after_its_own_write() {
    let cluster = PgCluster::start();
    let mut block = PgClient::log_in_alice(cluster.pg_addr(0));
    let mut other = PgClient::log_in_alice(cluster.pg_addr(1));
    block
        .simple("CREATE TABLE seen (id bigint NOT NULL, v bigint); ALTER TABLE seen ADD PRIMARY KEY (id)")
        .assert_ok("create seen");
    block
        .simple("INSERT INTO seen VALUES (1, 10), (2, 20), (3, 30)")
        .assert_ok("seed seen");
    let row = |id: &str, v: &str| vec![Some(id.to_owned()), Some(v.to_owned())];

    block.simple("BEGIN").assert_ok("begin");
    block
        .simple("UPDATE seen SET v = 11 WHERE id = 1")
        .assert_ok("own write");
    other
        .simple("INSERT INTO seen VALUES (4, 40)")
        .assert_ok("other insert");
    let simple = block.simple("SELECT id, v FROM seen ORDER BY id");
    simple.assert_ok("simple read");
    assert_eq!(
        simple.rows,
        [
            row("1", "11"),
            row("2", "20"),
            row("3", "30"),
            row("4", "40")
        ]
    );
    other
        .simple("UPDATE seen SET v = 21 WHERE id = 2")
        .assert_ok("other update");
    block
        .parse_sync("by_id", "SELECT id, v FROM seen WHERE id = 2")
        .assert_ok("parse read");
    let extended = block.bind_describe_execute_sync("", "by_id", &[]);
    extended.assert_ok("extended read");
    assert_eq!(extended.rows, [row("2", "21")]);
    block
        .parse_sync("bump", "UPDATE seen SET v = v + 1 WHERE id = 2")
        .assert_ok("parse write");
    block
        .bind_describe_execute_sync("", "bump", &[])
        .assert_ok("extended write");
    block
        .simple("UPDATE seen SET v = v + 1 WHERE id = 1")
        .assert_ok("own row again");
    block.simple("COMMIT").assert_ok("commit");
    let after = other.simple("SELECT id, v FROM seen ORDER BY id");
    assert_eq!(
        after.rows,
        [
            row("1", "12"),
            row("2", "22"),
            row("3", "30"),
            row("4", "40")
        ]
    );

    block.simple("BEGIN").assert_ok("begin 2");
    block
        .simple("UPDATE seen SET v = v + 100 WHERE id = 3")
        .assert_ok("own write 2");
    other
        .simple("UPDATE seen SET v = v + 1 WHERE id = 3")
        .assert_ok("other write 2");
    block
        .simple("SELECT count(*) FROM seen")
        .assert_ok("read past the change");
    assert_eq!(block.simple("COMMIT").first_sqlstate(), Some("40001"));
    assert_eq!(
        one_value(&mut other, "SELECT v FROM seen WHERE id = 3"),
        "31",
        "neither write lost nor doubled"
    );

    block
        .simple("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .assert_ok("begin rr");
    block
        .simple("UPDATE seen SET v = 0 WHERE id = 1")
        .assert_ok("rr write");
    other
        .simple("INSERT INTO seen VALUES (5, 50)")
        .assert_ok("other insert 2");
    assert_eq!(one_value(&mut block, "SELECT count(*) FROM seen"), "4");
    block.simple("ROLLBACK").assert_ok("rollback rr");
    cluster.shutdown_all();
}

/// Do: on a table of 20,000 rows, from two sessions on each node at once, run READ COMMITTED blocks
/// as pgbench's tpcb-like does: one account's balance up by a delta, read back, its teller's, the one
/// branch's, and a row of history; a block refused 40001 is counted and left. Expect: no other refusal;
/// each node then holds the sums of the blocks that committed and of no other, in the accounts, the
/// tellers, the branch and the history alike (W12B-1, `AC-T1.9.1`).
#[test]
fn replicated_pg_blocks_of_several_statements_leave_the_balances_of_those_that_committed() {
    const WRITERS: usize = 6;
    const BLOCKS: usize = 12;
    let cluster = PgCluster::start();
    let mut setup = PgClient::log_in_alice(cluster.pg_addr(0));
    for (table, balance, rows) in [
        ("accounts", "ab", 20_000),
        ("tellers", "tb", 3),
        ("branches", "bb", 1),
    ] {
        setup
            .simple(&format!(
                "CREATE TABLE {table} (id int NOT NULL, {balance} int NOT NULL)"
            ))
            .assert_ok(table);
        let rows: String = (1..=rows).map(|id| format!("{id}\t0\n")).collect();
        setup
            .copy_from_stdin(&format!("COPY {table} FROM STDIN"), &[rows.as_bytes()])
            .assert_ok(table);
        setup
            .simple(&format!("ALTER TABLE {table} ADD PRIMARY KEY (id)"))
            .assert_ok(table);
    }
    setup
        .simple("CREATE TABLE history (tid int, aid int, delta int)")
        .assert_ok("history");

    let sessions: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let addr = cluster.pg_addr(writer % 3);
            std::thread::spawn(move || {
                let mut session = PgClient::log_in_alice(addr);
                let (mut sum, mut committed, mut refused) = (0i64, 0usize, 0usize);
                for block in 0..BLOCKS {
                    let delta = i64::try_from(writer * 1_000 + block).unwrap() - 2_500;
                    let aid = 1 + (writer * 7_919 + block * 104_729) % 20_000;
                    let tid = 1 + (writer + block) % 3;
                    let mut answers = vec![session.simple("BEGIN")];
                    for statement in [
                        format!("UPDATE accounts SET ab = ab + {delta} WHERE id = {aid}"),
                        format!("SELECT ab FROM accounts WHERE id = {aid}"),
                        format!("UPDATE tellers SET tb = tb + {delta} WHERE id = {tid}"),
                        format!("UPDATE branches SET bb = bb + {delta} WHERE id = 1"),
                        format!("INSERT INTO history VALUES ({tid}, {aid}, {delta})"),
                        "COMMIT".to_owned(),
                    ] {
                        answers.push(session.simple(&statement));
                    }
                    match answers.iter().find_map(QueryResult::first_sqlstate) {
                        None => {
                            sum += delta;
                            committed += 1;
                        }
                        Some("40001") => refused += 1,
                        Some(other) => panic!("writer {writer} block {block} refused {other}"),
                    }
                }
                (sum, committed, refused)
            })
        })
        .collect();
    let (mut sum, mut committed, mut refused) = (0, 0, 0);
    for session in sessions {
        let (each, done, lost) = session.join().unwrap();
        (sum, committed, refused) = (sum + each, committed + done, refused + lost);
    }
    assert!(committed > 0, "no block committed, {refused} refused");
    assert_eq!(committed + refused, WRITERS * BLOCKS);
    for node in 0..3 {
        let mut session = PgClient::log_in_alice(cluster.pg_addr(node));
        for total in [
            "SELECT sum(ab) FROM accounts",
            "SELECT sum(tb) FROM tellers",
            "SELECT bb FROM branches",
            "SELECT sum(delta) FROM history",
        ] {
            assert_eq!(one_value(&mut session, total), sum.to_string(), "{total}");
        }
        assert_eq!(
            one_value(&mut session, "SELECT count(*) FROM history"),
            committed.to_string()
        );
    }
    cluster.shutdown_all();
}

/// Do: pipeline INSERT, SELECT and SELECT before one Sync, then three INSERTs whose second is a
/// duplicate, on every node. Expect: each request's replies in its turn, the RowDescription before
/// its rows, and the ErrorResponse after the replies of the statement before it, with nothing of the
/// refused pipeline kept (protocol.sgml, "Pipelining").
#[test]
fn replicated_pg_pipelined_replies_keep_the_order_of_their_requests() {
    let cluster = PgCluster::start();
    let mut setup = PgClient::log_in_alice(cluster.pg_addr(0));
    setup
        .simple("CREATE TABLE piped (id bigint NOT NULL, v text); ALTER TABLE piped ADD PRIMARY KEY (id)")
        .assert_ok("create piped");
    for node in 0..3usize {
        let mut session = PgClient::log_in_alice(cluster.pg_addr(node));
        let id = 10 * (node + 1);
        let mut wire = Vec::new();
        for sql in [
            format!("INSERT INTO piped VALUES ({id}, 'one')"),
            format!("SELECT id, v FROM piped WHERE id = {id}"),
            "SELECT count(*) AS n FROM piped".to_owned(),
        ] {
            wire.extend(pg_msg_parse("", &sql));
            wire.extend(pg_msg_bind("", ""));
            wire.extend(pg_msg_describe_portal());
            wire.extend(pg_msg_execute("", 0));
        }
        wire.extend(pg_frontend(b'S', &[]));
        session.send(&wire);
        let answer = session.read_until_rfq();
        assert_eq!(answer.order, "12nC12TDC12TDCZ", "node {}", node + 1);
        assert_eq!(
            answer.rows,
            [
                vec![Some(id.to_string()), Some("one".to_owned())],
                vec![Some((node + 1).to_string())],
            ]
        );

        let mut wire = Vec::new();
        for key in [id + 1, id, id + 2] {
            wire.extend(pg_msg_parse(
                "",
                &format!("INSERT INTO piped VALUES ({key}, 'two')"),
            ));
            wire.extend(pg_msg_bind("", ""));
            wire.extend(pg_msg_execute("", 0));
        }
        wire.extend(pg_frontend(b'S', &[]));
        session.send(&wire);
        let refused = session.read_until_rfq();
        assert_eq!(refused.order, "12C12EZ", "node {}", node + 1);
        assert_eq!(refused.first_sqlstate(), Some("23505"));

        let query = session.simple(&format!(
            "INSERT INTO piped VALUES ({}, 'three'); SELECT 1; INSERT INTO piped VALUES ({id}, 'three'); SELECT 2",
            id + 3
        ));
        assert_eq!(query.order, "CTDCEZ", "node {}", node + 1);
        assert_eq!(
            one_value(&mut session, "SELECT count(*) FROM piped"),
            (node + 1).to_string(),
            "nothing of a refused transaction is kept"
        );
    }
    cluster.shutdown_all();
}

/// Do: in a READ COMMITTED block on node 0 after its own write, prepare one `SELECT` once and
/// re-bind it repeatedly across commits made on nodes 1 and 2, interleaving `SimpleQuery`,
/// `Parse+Sync`, `Parse+Flush`, and a two-statement `SimpleQuery`; then run the same prepared
/// `SELECT` inside `REPEATABLE READ` and `SERIALIZABLE` blocks. Expect: under READ COMMITTED every
/// `Bind` acquires a fresh `ReadIndex` barrier and sees the latest cross-node commit plus the
/// block's own writes; under REPEATABLE READ and SERIALIZABLE the first snapshot stays pinned.
#[test]
fn replicated_pg_read_committed_prepared_select_renews_across_remote_commits_and_flush() {
    let cluster = PgCluster::start();
    let mut block = PgClient::log_in_alice(cluster.pg_addr(0));
    let mut peer_a = PgClient::log_in_alice(cluster.pg_addr(1));
    let mut peer_b = PgClient::log_in_alice(cluster.pg_addr(2));
    block
        .simple(
            "CREATE TABLE fresh (id bigint NOT NULL, v bigint); ALTER TABLE fresh ADD PRIMARY KEY (id)",
        )
        .assert_ok("create fresh");
    block
        .simple("INSERT INTO fresh VALUES (1, 10), (2, 20), (3, 30)")
        .assert_ok("seed fresh");
    let row = |id: &str, v: &str| vec![Some(id.to_owned()), Some(v.to_owned())];

    block.simple("BEGIN").assert_ok("begin rc");
    block
        .simple("UPDATE fresh SET v = 11 WHERE id = 1")
        .assert_ok("own write");
    let first = block.simple("SELECT id, v FROM fresh ORDER BY id");
    first.assert_ok("simple after own write");
    assert_eq!(first.rows, [row("1", "11"), row("2", "20"), row("3", "30")]);

    // Prepare once, then re-bind repeatedly across commits from both peers.
    block
        .parse_sync("get_row", "SELECT id, v FROM fresh WHERE id = $1")
        .assert_ok("parse get_row");

    for (round, expected) in [(1usize, "21"), (2, "22"), (3, "23"), (4, "24")] {
        let writer = if round % 2 == 1 {
            &mut peer_a
        } else {
            &mut peer_b
        };
        writer
            .simple(&format!("UPDATE fresh SET v = {expected} WHERE id = 2"))
            .assert_ok("peer update");
        if round == 2 {
            // Exercise SimpleQuery -> Parse+Flush -> Bind+Execute+Sync.
            block
                .simple("SELECT id, v FROM fresh WHERE id = 1")
                .assert_ok("interleaved simple");
            let mut parse_flush = pg_msg_parse("noop", "SELECT 1");
            parse_flush.extend(pg_frontend(b'H', &[]));
            block.send(&parse_flush);
            let (tag, _) = block.recv().expect("ParseComplete after Flush");
            assert_eq!(tag, b'1');
        } else if round == 3 {
            // Exercise a two-statement SimpleQuery inside the READ COMMITTED block.
            let two = block.simple(
                "SELECT id, v FROM fresh WHERE id = 2; UPDATE fresh SET v = v + 1 WHERE id = 1",
            );
            two.assert_ok("two-statement simple");
            assert_eq!(two.rows, [row("2", expected)]);
        }
        let seen = block.bind_describe_execute_sync("", "get_row", &[Some("2")]);
        seen.assert_ok("re-bound prepared select");
        assert_eq!(seen.rows, [row("2", expected)], "round {round}");
    }

    // Own uncommitted writes (10 -> 11 -> 12) remain visible alongside peer commits.
    let own = block.bind_describe_execute_sync("", "get_row", &[Some("1")]);
    own.assert_ok("own row via prepared select");
    assert_eq!(own.rows, [row("1", "12")]);
    block.simple("COMMIT").assert_ok("commit rc");

    let final_rows = peer_b.simple("SELECT id, v FROM fresh ORDER BY id");
    final_rows.assert_ok("verify committed state");
    assert_eq!(
        final_rows.rows,
        [row("1", "12"), row("2", "24"), row("3", "30")]
    );

    // REPEATABLE READ and SERIALIZABLE must still keep their pinned snapshot across Simple and Bind.
    for (iso, next_v) in [("REPEATABLE READ", "25"), ("SERIALIZABLE", "26")] {
        let before = one_value(&mut peer_a, "SELECT v FROM fresh WHERE id = 2");
        block
            .simple(&format!("BEGIN ISOLATION LEVEL {iso}"))
            .assert_ok("begin strict");
        block
            .simple("UPDATE fresh SET v = 0 WHERE id = 1")
            .assert_ok("strict write");
        peer_a
            .simple(&format!("UPDATE fresh SET v = {next_v} WHERE id = 2"))
            .assert_ok("peer update during strict block");
        assert_eq!(
            one_value(&mut block, "SELECT v FROM fresh WHERE id = 2"),
            before,
            "{iso} SimpleQuery must hold snapshot"
        );
        let pinned = block.bind_describe_execute_sync("", "get_row", &[Some("2")]);
        pinned.assert_ok("strict prepared select");
        assert_eq!(
            pinned.rows,
            [row("2", &before)],
            "{iso} prepared Bind must hold snapshot"
        );
        block.simple("ROLLBACK").assert_ok("rollback strict");
    }
    cluster.shutdown_all();
}

/// W12B-1 Fix 2 (`AC-T1.10`, `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2): concurrent 3-node PG
/// `tpcb_like` transactions updating the same hot `pgbench_branches` row (`bid = 1`) stage
/// commutative `Op::EscrowAdd` deltas and rebase cleanly with near-zero `40001` aborts while
/// preserving exact conservation across all nodes, `CHECK` (`23514`), `WHERE` (`UPDATE 0`),
/// `INT4` overflow (`22003`), and read-after-write veto semantics.
#[test]
fn w12b1_replicated_pg_tpcb_like_concurrent_branch_escrow_commits_without_aborts() {
    let cluster = PgCluster::start();
    let leader_addr = cluster.pg_addr(0);
    let mut setup = PgClient::log_in_alice(leader_addr);
    setup
        .simple(
            "CREATE TABLE pgbench_branches (bid integer NOT NULL, bbalance integer NOT NULL, filler character(88)); \
             ALTER TABLE pgbench_branches ADD PRIMARY KEY (bid); \
             CREATE TABLE pgbench_tellers (tid integer NOT NULL, bid integer NOT NULL, tbalance integer NOT NULL, filler character(84)); \
             ALTER TABLE pgbench_tellers ADD PRIMARY KEY (tid); \
             CREATE TABLE pgbench_accounts (aid integer NOT NULL, bid integer NOT NULL, abalance integer NOT NULL, filler character(84)); \
             ALTER TABLE pgbench_accounts ADD PRIMARY KEY (aid); \
             CREATE TABLE pgbench_history (tid integer, bid integer, aid integer, delta integer);",
        )
        .assert_ok("create pgbench tables");
    setup
        .simple("INSERT INTO pgbench_branches VALUES (1, 0, 'b1')")
        .assert_ok("seed branch");
    for tid in 1..=4 {
        setup
            .simple(&format!(
                "INSERT INTO pgbench_tellers VALUES ({tid}, 1, 0, 't{tid}')"
            ))
            .assert_ok("seed teller");
    }
    for aid in 1..=64 {
        setup
            .simple(&format!(
                "INSERT INTO pgbench_accounts VALUES ({aid}, 1, 0, 'a{aid}')"
            ))
            .assert_ok("seed account");
    }

    // Also verify WHERE guard (UPDATE 0) and INT4 overflow (22003) on replicated
    // commutative updates before launching concurrent contention.
    setup
        .simple("CREATE TABLE guarded_bal (id integer NOT NULL, bal integer NOT NULL)")
        .assert_ok("create guarded_bal");
    setup
        .simple("ALTER TABLE guarded_bal ADD PRIMARY KEY (id)")
        .assert_ok("pk guarded_bal");
    setup
        .simple("INSERT INTO guarded_bal VALUES (1, 100)")
        .assert_ok("seed guarded_bal");
    let where_zero =
        setup.simple("UPDATE guarded_bal SET bal = bal - 30 WHERE id = 1 AND bal >= 200");
    where_zero.assert_ok("unmatched WHERE guard");
    assert_eq!(where_zero.tags, vec!["UPDATE 0"]);
    let overflow_err = setup.simple("UPDATE guarded_bal SET bal = bal + 2147483647 WHERE id = 1");
    assert_eq!(
        overflow_err.first_sqlstate(),
        Some("22003"),
        "INT4 overflow must still raise 22003: {:?}",
        overflow_err.errors
    );
    assert_eq!(
        one_value(&mut setup, "SELECT bal FROM guarded_bal WHERE id = 1"),
        "100"
    );

    const WORKERS: usize = 8;
    const ROUNDS: usize = 6;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(WORKERS));
    let mut handles = Vec::with_capacity(WORKERS);
    for worker in 0..WORKERS {
        let barrier = std::sync::Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut client = PgClient::log_in_alice(leader_addr);
            client
                .parse_sync(
                    "upd_acct",
                    "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
                )
                .assert_ok("parse upd_acct");
            client
                .parse_sync(
                    "sel_acct",
                    "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
                )
                .assert_ok("parse sel_acct");
            client
                .parse_sync(
                    "upd_tel",
                    "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                )
                .assert_ok("parse upd_tel");
            client
                .parse_sync(
                    "upd_br",
                    "UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2",
                )
                .assert_ok("parse upd_br");
            client
                .parse_sync(
                    "ins_hist",
                    "INSERT INTO pgbench_history (tid, bid, aid, delta) VALUES ($1, $2, $3, $4)",
                )
                .assert_ok("parse ins_hist");

            let mut committed = 0usize;
            let mut aborted = 0usize;
            let mut committed_sum = 0i64;
            for round in 0..ROUNDS {
                barrier.wait();
                let aid = i64::try_from(worker * ROUNDS + round + 1).unwrap();
                let tid = i64::try_from((worker % 4) + 1).unwrap();
                let delta =
                    (i64::try_from(worker).unwrap() + 1) * 10 + i64::try_from(round).unwrap();
                let delta_s = delta.to_string();
                let aid_s = aid.to_string();
                let tid_s = tid.to_string();

                client.simple("BEGIN").assert_ok("begin tpcb");
                let r1 = client.bind_describe_execute_sync(
                    "",
                    "upd_acct",
                    &[Some(&delta_s), Some(&aid_s)],
                );
                let r2 = client.bind_describe_execute_sync("", "sel_acct", &[Some(&aid_s)]);
                let r3 = client.bind_describe_execute_sync(
                    "",
                    "upd_tel",
                    &[Some(&delta_s), Some(&tid_s)],
                );
                let r4 =
                    client.bind_describe_execute_sync("", "upd_br", &[Some(&delta_s), Some("1")]);
                let r5 = client.bind_describe_execute_sync(
                    "",
                    "ins_hist",
                    &[Some(&tid_s), Some("1"), Some(&aid_s), Some(&delta_s)],
                );
                let all_ok = r1.errors.is_empty()
                    && r2.errors.is_empty()
                    && r3.errors.is_empty()
                    && r4.errors.is_empty()
                    && r5.errors.is_empty();
                if all_ok {
                    assert_eq!(r2.rows, vec![vec![Some(delta_s.clone())]]);
                    let commit = client.simple("COMMIT");
                    if commit.errors.is_empty() {
                        committed += 1;
                        committed_sum += delta;
                    } else {
                        assert_eq!(
                            commit.first_sqlstate(),
                            Some("40001"),
                            "unexpected commit error: {:?}",
                            commit.errors
                        );
                        aborted += 1;
                    }
                } else {
                    client.simple("ROLLBACK").assert_ok("rollback on error");
                    aborted += 1;
                }
            }
            (committed, aborted, committed_sum)
        }));
    }

    let mut total_committed = 0usize;
    let mut total_aborted = 0usize;
    let mut expected_sum = 0i64;
    for handle in handles {
        let (c, a, s) = handle.join().expect("worker thread panicked");
        total_committed += c;
        total_aborted += a;
        expected_sum += s;
    }

    let total = WORKERS * ROUNDS;
    assert_eq!(total_committed + total_aborted, total);
    let abort_pct = (total_aborted * 100) / total;
    assert!(
        abort_pct <= 10,
        "concurrent tpcb_like hot-branch escrow must keep abort rate <= 10%, got {total_aborted}/{total} ({abort_pct}%)"
    );

    // Every member of the 3-node cluster must converge to exact conservation.
    for node in 0..3 {
        let mut reader = PgClient::log_in_alice(cluster.pg_addr(node));
        assert_eq!(
            one_value(
                &mut reader,
                "SELECT bbalance FROM pgbench_branches WHERE bid = 1"
            ),
            expected_sum.to_string(),
            "node {node}: branch sum mismatch"
        );
        assert_eq!(
            one_value(&mut reader, "SELECT SUM(tbalance) FROM pgbench_tellers"),
            expected_sum.to_string(),
            "node {node}: teller sum mismatch"
        );
        assert_eq!(
            one_value(&mut reader, "SELECT SUM(abalance) FROM pgbench_accounts"),
            expected_sum.to_string(),
            "node {node}: account sum mismatch"
        );
        assert_eq!(
            one_value(&mut reader, "SELECT COUNT(*) FROM pgbench_history"),
            total_committed.to_string(),
            "node {node}: history row count mismatch"
        );
    }
    cluster.shutdown_all();
}
