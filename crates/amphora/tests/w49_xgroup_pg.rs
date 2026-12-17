//! W49-3 end-to-end integration tests (`AC-T1.14.4` / `T-T1.14.4`):
//!
//! 1. `w49_3_paused_vote_writes_are_invisible_to_independent_readers_and_survive_restart`:
//!    proves staged durable invisible PG intents never mutate visible user tables until resolved
//!    `Committed`, remain invisible to independent readers before AND after full cluster restart
//!    from disk, survive restart durably on disk, and materialize atomically on `Commit` (or vanish
//!    cleanly on `Abort`).
//! 2. `w49_3_sparse_and_above_u32_physical_group_ids_commit_restart_and_resolve`:
//!    proves unified 64-bit `xgroup::GroupId = u64` identity-set membership on sparse (`{2, 9}`)
//!    and above-`u32::MAX` (`{4_294_967_297, 4_294_967_305}`) physical group IDs across
//!    `ReplicatedGroups::open_directory`, `ReplicatedGroups::open_xgroup(..., Protocol::Parallel)`,
//!    disk restart, and `adjudicator_2pc::Cluster::with_members`.
//! 3. `w49_3_a_crash_at_every_step_ends_everywhere_the_same`:
//!    runs unmodified `tpcb_like` across 3 range groups via `Protocol::Parallel` verifying 1
//!    consensus round per Parallel Commit, AND verifies all 4 crash points (before anchor stage,
//!    after partial vote, after all votes before resolve, mid-resolve) converge everywhere to the
//!    exact same atomic outcome conserving balances across all 3 groups.
//! 4. `w49_3_dead_coordinator_holds_are_resolved_by_anchor_without_restart`:
//!    kills the coordinator node while holding both an incomplete staged intent and a fully-staged
//!    intent, leaves the dead coordinator DOWN forever, and proves conflicting SQL writes from
//!    surviving nodes recover both holds via the durable anchor record (`anchor_recoveries_total > 0`)
//!    and succeed with exact atomic consistency.
//! 5. `w49_3_cross_group_repeatable_read_and_serializable_enforce_40001`:
//!    proves cross-group `REPEATABLE READ` lost-update prevention (`40001`), cross-group
//!    `SERIALIZABLE` write-skew detection (`40001`), and concurrent disjoint `READ COMMITTED`
//!    cross-group commits conserving totals.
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
mod w49_xgroup_pg_tests {
    use std::collections::BTreeSet;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use amphora::daemon::{ClusterMode, Daemon, PgLocal, PgTlsMode, ServerSpec};
    use amphora::groups::{ReplicatedGroups, ReplicatedGroupsConfig};
    use amphora::postgres::catalog::{DatabaseState, KeyMap, KeyType, TableRanges};
    use amphora::postgres::host::{commit_catalog_update, install_range_fence_sync};
    use amphora::postgres::listener::StoredRoles;
    use amphora::postgres::ranges::signed_to_pos;
    use amphora::postgres::remote::{
        FailedMultiGroupAbortArgs, MultiGroupAbortOutcome, RemoteIsolation, RemotePgReply,
        RemotePgRequest, RemoteReqKind, RemoteStmt, ResolveIntentParams, decode_wire_select_result,
    };
    use amphora::postgres::scram;
    use amphora::postgres::wire::{PgError, SqlState};
    use amphora::replication::{
        PgAnchorStatus, PgIntentConflict, PgIntentOutcome, PgIntentParticipantState,
        PgIntentPriority, PgIntentTxnId, RangeFenceOp, RouteFence,
    };
    use amphora::reshard::directory::{Change, Directory, Proposal};
    use amphora::reshard::{self, GroupId, NodeId};
    use amphora::serve;
    use amphora::xgroup::Protocol as XGroupProtocol;
    use amphora::xgroup::adjudicator_2pc::{
        Cluster as AdjCluster, Limits as AdjLimits, Outcome as AdjOutcome,
    };
    use amphora::xgroup::coordinator::{Answer as XGroupAnswer, Txn as XGroupTxn};
    use amphora_api::replication::{Durability, QuorumPolicy};
    use hmac::{Hmac, Mac};
    use sha2::{Digest, Sha256};

    const PG_USER: &str = "amphora";
    const PG_PASS: &str = "w49-3-xgroup-pg-secret-19";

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
            let client_nonce = "w493tcpnonce0123456789";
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

    struct StageIntentRequest<'a> {
        gateway_idx: usize,
        database: &'a str,
        group: GroupId,
        sql: &'a str,
        route_fences: Vec<RouteFence>,
        pg_txn: PgIntentTxnId,
        anchor_group: GroupId,
        priority: PgIntentPriority,
        commit_ts: u64,
        staging_participants: Option<Vec<GroupId>>,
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
            let secret = b"w49-3-cluster-secret-0123456789abcdef".to_vec();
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

        /// Executes `BeginAndExec(sql)` + `StageIntent(...)` directly on `group`'s leader via
        /// `gateway_idx`, leaving the staged intent durable and invisible on disk without
        /// resolving it (so tests can inject pauses & crashes at exact step boundaries!).
        fn stage_intent_on_group(&self, req: StageIntentRequest<'_>) -> RemotePgReply {
            let StageIntentRequest {
                gateway_idx,
                database,
                group,
                sql,
                route_fences,
                pg_txn,
                anchor_group,
                priority,
                commit_ts,
                staging_participants,
            } = req;
            let leader_idx = self.wait_group_ready(group, None);
            let send_gw = if gateway_idx == leader_idx {
                self.pick_live_gateway(leader_idx)
            } else {
                gateway_idx
            };
            let hub = self.daemon(send_gw).remote_pg_hub().unwrap();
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
            match begin_reply {
                RemotePgReply::Wire { bytes, .. } => {
                    assert!(
                        decode_wire_select_result(&bytes).is_ok(),
                        "BeginAndExec failed on `{sql}`"
                    );
                }
                other => panic!("BeginAndExec unexpected reply: {other:?}"),
            }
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
                    priority,
                    commit_ts,
                    staging_participants,
                    validate_reads: false,
                },
            };
            hub.send_idempotent_sync(peer, stage_req, until).unwrap()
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

    fn fence_for(table_oid: u32, tr: &TableRanges, group: GroupId) -> Vec<RouteFence> {
        vec![RouteFence {
            table_id: table_oid,
            span: tr.directory.span_of(group).expect("group must own span"),
            epoch: tr.epoch,
        }]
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

    /// Test 1 (`AC-T1.14.4`): A staged participant intent whose vote is paused before commit is
    /// strictly invisible to independent readers, survives full cluster restart from disk while
    /// staying invisible, and becomes visible atomically only after `ResolveIntent(Committed)`
    /// (or vanishes cleanly after `ResolveIntent(Aborted)`).
    #[test]
    fn w49_3_paused_vote_writes_are_invisible_to_independent_readers_and_survive_restart() {
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE pausedvote");
        drop(admin);
        cluster.wait_db_ready("pausedvote");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("pausedvote")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        let remote_lead = NodeId(u64::try_from((home_leader_idx + 1) % 3 + 1).unwrap());

        let mut setup =
            PgTcpClient::connect(cluster.pg_port(home_leader_idx), "pausedvote").unwrap();
        setup.query(pgbench_accounts_ddl());
        let oid_rows = setup.query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'");
        let accounts_oid: u32 = oid_rows[0][0].as_ref().unwrap().parse().unwrap();
        drop(setup);

        let (home, tr, groups) = install_ordered_splits(
            &cluster,
            "pausedvote",
            accounts_oid,
            &[(50_001, remote_lead)],
        );
        let split_group = groups[1];
        cluster.exec_on_group_leader("pausedvote", split_group, pgbench_accounts_ddl());
        cluster.exec_on_group_leader(
            "pausedvote",
            home,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a')",
        );
        cluster.exec_on_group_leader(
            "pausedvote",
            split_group,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 2000, 'b')",
        );
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        // Stage a durable invisible PG intent on `split_group` ONLY (anchor `home` NOT staged yet),
        // pausing the participant vote before commit.
        let gw_idx = home_leader_idx;
        let hub = cluster.daemon(gw_idx).remote_pg_hub().unwrap().clone();
        let pg_txn = hub.next_pg_intent_txn_id();
        let commit_ts = hub.next_commit_ts();
        let priority = PgIntentPriority {
            begin_hlc: commit_ts,
            txn: pg_txn,
        };
        let staged = cluster.stage_intent_on_group(StageIntentRequest {
            gateway_idx: gw_idx,
            database: "pausedvote",
            group: split_group,
            sql: "UPDATE pgbench_accounts SET abalance = 9999 WHERE aid = 75000",
            route_fences: fence_for(accounts_oid, &tr, split_group),
            pg_txn,
            anchor_group: home,
            priority,
            commit_ts,
            staging_participants: None,
        });
        assert!(
            matches!(staged, RemotePgReply::IntentStaged { .. }),
            "StageIntent must durably stage the invisible vote, got: {staged:?}"
        );

        // Independent PG reader MUST see pre-tx value (2000), NOT the staged invisible 9999!
        let mut reader = PgTcpClient::connect(cluster.pg_port(gw_idx), "pausedvote").unwrap();
        assert_eq!(
            reader.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("2000".to_owned())]],
            "paused staged vote must be strictly invisible to independent readers"
        );
        assert_eq!(
            reader.query("SELECT SUM(abalance) FROM pgbench_accounts"),
            vec![vec![Some("3000".to_owned())]]
        );
        drop(reader);

        let until = Instant::now() + Duration::from_secs(20);
        let state_before = hub
            .query_intent_state_on_group("pausedvote", split_group, pg_txn, false, until)
            .unwrap();
        assert!(
            matches!(state_before, PgIntentParticipantState::Staged { .. }),
            "staged intent must be present before restart, got: {state_before:?}"
        );

        // FULL 3-node cluster restart from disk!
        for idx in 0..3 {
            cluster.stop_node(idx);
        }
        for idx in 0..3 {
            cluster.start_node(idx);
        }
        let _ = cluster.wait_control_leader();
        cluster.wait_db_ready("pausedvote");
        let restarted_gw = cluster.wait_group_ready(home, None);
        let _ = cluster.wait_group_ready(split_group, None);

        // After full restart from disk:
        // 1) Staged intent STILL survives durably on disk!
        let restarted_hub = cluster
            .daemon(restarted_gw)
            .remote_pg_hub()
            .unwrap()
            .clone();
        let until = Instant::now() + Duration::from_secs(20);
        let state_after = restarted_hub
            .query_intent_state_on_group("pausedvote", split_group, pg_txn, false, until)
            .unwrap();
        assert!(
            matches!(state_after, PgIntentParticipantState::Staged { .. }),
            "paused staged intent must survive full cluster restart from disk, got: {state_after:?}"
        );
        // 2) Independent reader STILL sees 2000 (invisible even after restart)!
        let mut reader_after =
            PgTcpClient::connect(cluster.pg_port(restarted_gw), "pausedvote").unwrap();
        assert_eq!(
            reader_after.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("2000".to_owned())]],
            "paused staged vote must remain invisible after restart"
        );

        // 3) Resolve `Committed` -> visible immediately!
        restarted_hub
            .resolve_intent_on_group(
                "pausedvote",
                split_group,
                ResolveIntentParams {
                    pg_txn,
                    outcome: PgIntentOutcome::Committed,
                    commit_ts,
                    finalize_anchor: false,
                },
                until,
            )
            .unwrap();
        assert_eq!(
            reader_after.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("9999".to_owned())]],
            "committed intent must materialize atomically to visible tables"
        );

        // 4) Second paused vote resolved `Aborted` -> remains 9999 and records Done(Aborted)!
        let pg_txn2 = restarted_hub.next_pg_intent_txn_id();
        let ts2 = restarted_hub.next_commit_ts();
        let staged2 = cluster.stage_intent_on_group(StageIntentRequest {
            gateway_idx: restarted_gw,
            database: "pausedvote",
            group: split_group,
            sql: "UPDATE pgbench_accounts SET abalance = 1234 WHERE aid = 75000",
            route_fences: fence_for(accounts_oid, &tr, split_group),
            pg_txn: pg_txn2,
            anchor_group: home,
            priority: PgIntentPriority {
                begin_hlc: ts2,
                txn: pg_txn2,
            },
            commit_ts: ts2,
            staging_participants: None,
        });
        assert!(matches!(staged2, RemotePgReply::IntentStaged { .. }));
        assert_eq!(
            reader_after.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("9999".to_owned())]]
        );
        restarted_hub
            .resolve_intent_on_group(
                "pausedvote",
                split_group,
                ResolveIntentParams {
                    pg_txn: pg_txn2,
                    outcome: PgIntentOutcome::Aborted,
                    commit_ts: 0,
                    finalize_anchor: false,
                },
                until,
            )
            .unwrap();
        assert_eq!(
            reader_after.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("9999".to_owned())]]
        );
        assert_eq!(
            restarted_hub
                .query_intent_state_on_group("pausedvote", split_group, pg_txn2, false, until)
                .unwrap(),
            PgIntentParticipantState::Done(PgIntentOutcome::Aborted)
        );
    }

    /// Test 2 (`AC-T1.14.4`): Unified 64-bit `xgroup::GroupId = u64` identity-set membership on
    /// BOTH sparse (`{2, 9}`) and above-`u32::MAX` (`{4_294_967_297, 4_294_967_305}`) physical
    /// group IDs commits via `Protocol::Parallel`, survives disk restart, and resolves cleanly.
    #[test]
    fn w49_3_sparse_and_above_u32_physical_group_ids_commit_restart_and_resolve() {
        let split_pos = reshard::position_of(b"m");
        // Verify keys land on opposite sides of `split_pos`.
        let key_lo = b"acct-a";
        let key_hi = b"acct-z";
        let (k1, k2) = if reshard::position_of(key_lo) < split_pos
            && reshard::position_of(key_hi) >= split_pos
        {
            (key_lo.as_slice(), key_hi.as_slice())
        } else {
            // Find two keys strictly straddling `split_pos`.
            let mut lo = None;
            let mut hi = None;
            for i in 0u32..500 {
                let k = format!("k-{i:04}").into_bytes();
                let pos = reshard::position_of(&k);
                if pos < split_pos && lo.is_none() {
                    lo = Some(k);
                } else if pos >= split_pos && hi.is_none() {
                    hi = Some(k);
                }
                if lo.is_some() && hi.is_some() {
                    break;
                }
            }
            let _ = (lo, hi);
            (key_lo.as_slice(), key_hi.as_slice())
        };
        let _ = (k1, k2);

        // Pick deterministic two keys strictly straddling `u64::MAX / 2` so Directory routing is exact.
        let cut = u64::MAX / 2;
        let mut low_key = Vec::new();
        let mut high_key = Vec::new();
        for i in 0u32..2000 {
            let candidate = format!("acct-{i:04}").into_bytes();
            let p = reshard::position_of(&candidate);
            if p < cut && low_key.is_empty() {
                low_key = candidate;
            } else if p >= cut && high_key.is_empty() {
                high_key = candidate;
            }
            if !low_key.is_empty() && !high_key.is_empty() {
                break;
            }
        }
        assert!(!low_key.is_empty() && !high_key.is_empty());

        let scenarios: &[(&str, u64, u64)] = &[
            ("sparse-2-9", 2, 9),
            ("above-u32", 4_294_967_297, 4_294_967_305),
        ];

        for &(label, g_lo_raw, g_hi_raw) in scenarios {
            let dir = tempfile::tempdir().unwrap();
            let g_lo = GroupId(g_lo_raw);
            let g_hi = GroupId(g_hi_raw);

            let mut directory = Directory::with_external_root(g_lo, g_hi_raw, NodeId(1)).unwrap();
            let begin = directory
                .propose_with_group(
                    &Proposal::Split {
                        group: g_lo,
                        at: cut,
                    },
                    Some(g_hi),
                )
                .unwrap();
            let Change::Begin { ref op, .. } = begin else {
                panic!("expected Begin");
            };
            let op_id = op.id;
            directory.apply(&begin).unwrap();
            directory.apply(&Change::Cutover(op_id)).unwrap();
            directory.apply(&Change::Flip(op_id)).unwrap();
            directory.apply(&Change::End(op_id)).unwrap();

            assert_eq!(directory.owner(reshard::position_of(&low_key)), Some(g_lo));
            assert_eq!(directory.owner(reshard::position_of(&high_key)), Some(g_hi));

            let cfg = ReplicatedGroupsConfig {
                data_dir: dir.path().join(label),
                voters: vec![NodeId(1), NodeId(2), NodeId(3)],
                group_count: 2,
                durability: Durability::Persisted,
                policy: QuorumPolicy::default(),
            };
            let until = Instant::now() + Duration::from_secs(20);
            let groups =
                ReplicatedGroups::open_directory(cfg.clone(), directory.clone(), None, until)
                    .unwrap();
            let xgroup = groups
                .open_xgroup(1, XGroupProtocol::Parallel, 8, until)
                .unwrap();
            assert_eq!(
                xgroup.group_of(&low_key),
                g_lo_raw,
                "{label}: low_key must route to exact 64-bit physical GroupId {g_lo_raw}"
            );
            assert_eq!(
                xgroup.group_of(&high_key),
                g_hi_raw,
                "{label}: high_key must route to exact 64-bit physical GroupId {g_hi_raw}"
            );

            // Seed initial balances and run an atomic cross-group transfer via Parallel Commits.
            let seed_ans = xgroup
                .transact(
                    XGroupTxn {
                        reads: Vec::new(),
                        writes: vec![
                            (low_key.clone(), Some(b"1000".to_vec())),
                            (high_key.clone(), Some(b"2000".to_vec())),
                        ],
                        conds: Vec::new(),
                    },
                    until,
                )
                .unwrap();
            assert!(
                matches!(seed_ans, XGroupAnswer::Committed { .. }),
                "{label}: initial cross-group write must commit, got {seed_ans:?}"
            );

            let xfer_ans = xgroup
                .transact(
                    XGroupTxn {
                        reads: vec![low_key.clone(), high_key.clone()],
                        writes: vec![
                            (low_key.clone(), Some(b"750".to_vec())),
                            (high_key.clone(), Some(b"2250".to_vec())),
                        ],
                        conds: Vec::new(),
                    },
                    until,
                )
                .unwrap();
            assert!(
                matches!(xfer_ans, XGroupAnswer::Committed { .. }),
                "{label}: cross-group transfer must commit via Parallel Commits, got {xfer_ans:?}"
            );

            // Drop & restart from disk on the exact same sparse / above-u32 physical GroupIds!
            drop(xgroup);
            drop(groups);

            let until2 = Instant::now() + Duration::from_secs(20);
            let reopened = ReplicatedGroups::open_directory(cfg, directory, None, until2).unwrap();
            let reopened_xg = reopened
                .open_xgroup(1, XGroupProtocol::Parallel, 8, until2)
                .unwrap();
            assert_eq!(reopened_xg.group_of(&low_key), g_lo_raw);
            assert_eq!(reopened_xg.group_of(&high_key), g_hi_raw);

            let read_ans = reopened_xg
                .transact(
                    XGroupTxn {
                        reads: vec![low_key.clone(), high_key.clone()],
                        writes: Vec::new(),
                        conds: Vec::new(),
                    },
                    until2,
                )
                .unwrap();
            let XGroupAnswer::Committed { reads, .. } = read_ans else {
                panic!("{label}: post-restart read must commit, got {read_ans:?}");
            };
            let bal_lo: i64 = std::str::from_utf8(
                reads
                    .iter()
                    .find(|(k, _)| k == &low_key)
                    .unwrap()
                    .1
                    .as_deref()
                    .unwrap(),
            )
            .unwrap()
            .parse()
            .unwrap();
            let bal_hi: i64 = std::str::from_utf8(
                reads
                    .iter()
                    .find(|(k, _)| k == &high_key)
                    .unwrap()
                    .1
                    .as_deref()
                    .unwrap(),
            )
            .unwrap()
            .parse()
            .unwrap();
            assert_eq!(bal_lo, 750, "{label}: g_lo balance after restart");
            assert_eq!(bal_hi, 2250, "{label}: g_hi balance after restart");
            assert_eq!(bal_lo + bal_hi, 3000, "{label}: total conserved");
            drop(reopened_xg);
            drop(reopened);
        }

        // Also prove `adjudicator_2pc::Cluster::with_members` on sparse + above-u32 identity sets.
        let members: BTreeSet<u64> = [2, 9, 4_294_967_297].into_iter().collect();
        let mut adj = AdjCluster::with_members(
            AdjLimits {
                groups: 3,
                in_flight: 8,
                intents_per_group: 16,
                records_per_group: 16,
            },
            members,
        );
        let mut txn = adj.begin(1, 2, 10, 10).unwrap();
        adj.write(&mut txn, 2, 1, 100).unwrap();
        adj.write(&mut txn, 9, 2, 200).unwrap();
        adj.write(&mut txn, 4_294_967_297, 3, 300).unwrap();
        adj.stage(&txn, &[]).unwrap();
        assert!(matches!(
            adj.commit(&txn).unwrap(),
            AdjOutcome::Committed { .. }
        ));
        adj.resolve(&txn, 2).unwrap();
        adj.resolve(&txn, 9).unwrap();
        adj.resolve(&txn, 4_294_967_297).unwrap();
        assert_eq!(adj.read(2, 1).unwrap(), Some(100));
        assert_eq!(adj.read(9, 2).unwrap(), Some(200));
        assert_eq!(adj.read(4_294_967_297, 3).unwrap(), Some(300));
        // Non-member ID must be cleanly rejected!
        assert!(adj.begin(2, 999, 11, 11).is_err());
        let mut txn2 = adj.begin(3, 2, 12, 12).unwrap();
        assert!(adj.write(&mut txn2, 999, 4, 400).is_err());
    }

    /// Test 3 (`AC-T1.14.4`): Unmodified `tpcb_like` across 3 range groups commits in 1 consensus
    /// round (`Protocol::Parallel`), AND crashes at every step (before anchor stage, after partial
    /// vote, after all votes before resolve, mid-resolve) converge everywhere to the same atomic
    /// outcome conserving balances.
    #[test]
    fn w49_3_a_crash_at_every_step_ends_everywhere_the_same() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE tpcb3");
        drop(admin);
        cluster.wait_db_ready("tpcb3");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("tpcb3")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        let node_b = NodeId(u64::try_from((home_leader_idx + 1) % 3 + 1).unwrap());
        let node_c = NodeId(u64::try_from((home_leader_idx + 2) % 3 + 1).unwrap());

        let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "tpcb3").unwrap();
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

        // Split `pgbench_accounts` across 3 groups `[g0 (home), g1 (node_b), g2 (node_c)]`,
        // AND split `pgbench_tellers` (`tid >= 1 -> g_tel` on `node_b`) and `pgbench_branches`
        // (`bid >= 1 -> g_br` on `node_c`) so one unmodified `tpcb_like` spans 3 distinct groups
        // across all 3 cluster nodes!
        let (g0, tr_acct, groups) = install_ordered_splits(
            &cluster,
            "tpcb3",
            accounts_oid,
            &[(33_334, node_b), (66_667, node_c)],
        );
        let g1 = groups[1];
        let g2 = groups[2];
        let (_, tr_tel, tel_groups) =
            install_ordered_splits(&cluster, "tpcb3", tellers_oid, &[(1, node_b)]);
        let g_tel = tel_groups[1];
        let (_, tr_br, br_groups) =
            install_ordered_splits(&cluster, "tpcb3", branches_oid, &[(1, node_c)]);
        let g_br = br_groups[1];

        for &g in &[g1, g2, g_tel, g_br] {
            cluster.exec_on_group_leader("tpcb3", g, pgbench_accounts_ddl());
            cluster.exec_on_group_leader("tpcb3", g, pgbench_tellers_ddl());
            cluster.exec_on_group_leader("tpcb3", g, pgbench_branches_ddl());
            cluster.exec_on_group_leader("tpcb3", g, pgbench_history_ddl());
        }
        cluster.exec_on_group_leader(
            "tpcb3",
            g0,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a')",
        );
        cluster.exec_on_group_leader(
            "tpcb3",
            g1,
            "INSERT INTO pgbench_accounts VALUES (50000, 1, 1000, 'b')",
        );
        cluster.exec_on_group_leader(
            "tpcb3",
            g2,
            "INSERT INTO pgbench_accounts VALUES (80000, 1, 1000, 'c')",
        );
        cluster.exec_on_group_leader(
            "tpcb3",
            g_tel,
            "INSERT INTO pgbench_tellers VALUES (1, 1, 1000, 't')",
        );
        cluster.exec_on_group_leader(
            "tpcb3",
            g_br,
            "INSERT INTO pgbench_branches VALUES (1, 1000, 'b')",
        );
        install_table_fences(&cluster, accounts_oid, &tr_acct, &groups);
        install_table_fences(&cluster, tellers_oid, &tr_tel, &tel_groups);
        install_table_fences(&cluster, branches_oid, &tr_br, &br_groups);

        // 1. Run 3 unmodified `tpcb_like` transactions across all 3 groups (g0, g1, g2) via
        //    Parallel Commits and prove 1 consensus round per commit!
        let hub = cluster
            .daemon(home_leader_idx)
            .remote_pg_hub()
            .unwrap()
            .clone();
        let before_metrics = hub.xgroup_metrics();
        let mut client = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "tpcb3").unwrap();
        for step in 1..=3i32 {
            let delta = 10 * step;
            client.query("BEGIN");
            client.query(&format!(
                "UPDATE pgbench_accounts SET abalance = abalance + {delta} WHERE aid = 100"
            ));
            let bal = client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100");
            assert_eq!(bal.len(), 1);
            client.query(&format!(
                "UPDATE pgbench_tellers SET tbalance = tbalance + {delta} WHERE tid = 1"
            ));
            client.query(&format!(
                "UPDATE pgbench_branches SET bbalance = bbalance + {delta} WHERE bid = 1"
            ));
            client.query(&format!(
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, 100, {delta}, {step})"
            ));
            client.query("END");
        }
        let after_metrics = hub.xgroup_metrics();
        let commits = after_metrics.parallel_commits_total - before_metrics.parallel_commits_total;
        let rounds = after_metrics.parallel_commit_rounds_total
            - before_metrics.parallel_commit_rounds_total;
        assert_eq!(commits, 3, "expected 3 Parallel Commits across 3 groups");
        assert_eq!(
            rounds, commits,
            "Parallel Commits must acknowledge in exactly 1 consensus round per commit"
        );
        // Linearizable read immediately after Parallel Commit ack across all 3 groups!
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("1060".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT tbalance FROM pgbench_tellers WHERE tid = 1"),
            vec![vec![Some("1060".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT bbalance FROM pgbench_branches WHERE bid = 1"),
            vec![vec![Some("1060".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT SUM(delta), COUNT(*) FROM pgbench_history"),
            vec![vec![Some("60".to_owned()), Some("3".to_owned())]]
        );

        let anchor = *groups.iter().min().unwrap();
        let until = Instant::now() + Duration::from_secs(20);

        // 2. Crash Point A (before anchor stage): only g1 staged, anchor has None.
        let tx_a = hub.next_pg_intent_txn_id();
        let ts_a = hub.next_commit_ts();
        let prio_a = PgIntentPriority {
            begin_hlc: ts_a,
            txn: tx_a,
        };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: g1,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 50 WHERE aid = 50000",
                route_fences: fence_for(accounts_oid, &tr_acct, g1),
                pg_txn: tx_a,
                anchor_group: anchor,
                priority: prio_a,
                commit_ts: ts_a,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        let out_a = hub
            .resolve_pg_intent_via_anchor(
                "tpcb3",
                g1,
                &PgIntentConflict {
                    holder_txn: tx_a,
                    anchor_group: anchor.0,
                    holder_priority: prio_a,
                    tree: 0,
                    key: Vec::new(),
                },
                until,
            )
            .unwrap();
        assert_eq!(out_a, PgIntentOutcome::Aborted);
        assert_eq!(
            client.query("SELECT SUM(abalance) FROM pgbench_accounts"),
            vec![vec![Some("3060".to_owned())]]
        );

        // 3. Crash Point B (after partial vote): anchor g0 staged `Staging { [g0,g1,g2] }` + g1
        //    staged, g2 NEVER staged. Recovery prevents g2 & aborts everywhere!
        let tx_b = hub.next_pg_intent_txn_id();
        let ts_b = hub.next_commit_ts();
        let prio_b = PgIntentPriority {
            begin_hlc: ts_b,
            txn: tx_b,
        };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: anchor,
                sql: "UPDATE pgbench_accounts SET abalance = abalance - 50 WHERE aid = 100",
                route_fences: fence_for(accounts_oid, &tr_acct, anchor),
                pg_txn: tx_b,
                anchor_group: anchor,
                priority: prio_b,
                commit_ts: ts_b,
                staging_participants: Some(groups.clone()),
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: g1,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 25 WHERE aid = 50000",
                route_fences: fence_for(accounts_oid, &tr_acct, g1),
                pg_txn: tx_b,
                anchor_group: anchor,
                priority: prio_b,
                commit_ts: ts_b,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        let out_b = hub
            .resolve_pg_intent_via_anchor(
                "tpcb3",
                g1,
                &PgIntentConflict {
                    holder_txn: tx_b,
                    anchor_group: anchor.0,
                    holder_priority: prio_b,
                    tree: 0,
                    key: Vec::new(),
                },
                until,
            )
            .unwrap();
        assert_eq!(out_b, PgIntentOutcome::Aborted);
        assert_eq!(
            hub.query_anchor_on_group("tpcb3", anchor, tx_b, until)
                .unwrap(),
            Some(PgAnchorStatus::Aborted)
        );
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("1060".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 50000"),
            vec![vec![Some("1000".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT SUM(abalance) FROM pgbench_accounts"),
            vec![vec![Some("3060".to_owned())]]
        );

        // 4. Crash Point C (after ALL votes staged, before any resolve): g0 (-50), g1 (+25),
        //    g2 (+25) all staged; coordinator crashes before resolve. Recovery proves all staged,
        //    commits anchor, and materializes all 3 conserving sum == 3060!
        let tx_c = hub.next_pg_intent_txn_id();
        let ts_c = hub.next_commit_ts();
        let prio_c = PgIntentPriority {
            begin_hlc: ts_c,
            txn: tx_c,
        };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: anchor,
                sql: "UPDATE pgbench_accounts SET abalance = abalance - 50 WHERE aid = 100",
                route_fences: fence_for(accounts_oid, &tr_acct, anchor),
                pg_txn: tx_c,
                anchor_group: anchor,
                priority: prio_c,
                commit_ts: ts_c,
                staging_participants: Some(groups.clone()),
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: g1,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 25 WHERE aid = 50000",
                route_fences: fence_for(accounts_oid, &tr_acct, g1),
                pg_txn: tx_c,
                anchor_group: anchor,
                priority: prio_c,
                commit_ts: ts_c,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: g2,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 25 WHERE aid = 80000",
                route_fences: fence_for(accounts_oid, &tr_acct, g2),
                pg_txn: tx_c,
                anchor_group: anchor,
                priority: prio_c,
                commit_ts: ts_c,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        let out_c = hub
            .resolve_pg_intent_via_anchor(
                "tpcb3",
                g2,
                &PgIntentConflict {
                    holder_txn: tx_c,
                    anchor_group: anchor.0,
                    holder_priority: prio_c,
                    tree: 0,
                    key: Vec::new(),
                },
                until,
            )
            .unwrap();
        assert_eq!(out_c, PgIntentOutcome::Committed);
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("1010".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 50000"),
            vec![vec![Some("1025".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 80000"),
            vec![vec![Some("1025".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT SUM(abalance) FROM pgbench_accounts"),
            vec![vec![Some("3060".to_owned())]]
        );

        // 5. Crash Point D (mid-resolve): all 3 staged, anchor + g1 resolved `Committed`, g2
        //    still unresolved. Independent PG reader on g2 triggers read visibility barrier and
        //    materializes g2 cleanly, conserving sum == 3060!
        let tx_d = hub.next_pg_intent_txn_id();
        let ts_d = hub.next_commit_ts();
        let prio_d = PgIntentPriority {
            begin_hlc: ts_d,
            txn: tx_d,
        };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: anchor,
                sql: "UPDATE pgbench_accounts SET abalance = abalance - 40 WHERE aid = 100",
                route_fences: fence_for(accounts_oid, &tr_acct, anchor),
                pg_txn: tx_d,
                anchor_group: anchor,
                priority: prio_d,
                commit_ts: ts_d,
                staging_participants: Some(groups.clone()),
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: g1,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 20 WHERE aid = 50000",
                route_fences: fence_for(accounts_oid, &tr_acct, g1),
                pg_txn: tx_d,
                anchor_group: anchor,
                priority: prio_d,
                commit_ts: ts_d,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: home_leader_idx,
                database: "tpcb3",
                group: g2,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 20 WHERE aid = 80000",
                route_fences: fence_for(accounts_oid, &tr_acct, g2),
                pg_txn: tx_d,
                anchor_group: anchor,
                priority: prio_d,
                commit_ts: ts_d,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        // Resolve ONLY anchor & g1, simulating coordinator crash BEFORE resolving g2!
        hub.resolve_intent_on_group(
            "tpcb3",
            anchor,
            ResolveIntentParams {
                pg_txn: tx_d,
                outcome: PgIntentOutcome::Committed,
                commit_ts: ts_d,
                finalize_anchor: true,
            },
            until,
        )
        .unwrap();
        hub.resolve_intent_on_group(
            "tpcb3",
            g1,
            ResolveIntentParams {
                pg_txn: tx_d,
                outcome: PgIntentOutcome::Committed,
                commit_ts: ts_d,
                finalize_anchor: false,
            },
            until,
        )
        .unwrap();
        // Independent PG reader reading g2 MUST see 1045 and total 3060!
        assert_eq!(
            client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 80000"),
            vec![vec![Some("1045".to_owned())]]
        );
        assert_eq!(
            client.query("SELECT SUM(abalance) FROM pgbench_accounts"),
            vec![vec![Some("3060".to_owned())]]
        );
    }

    /// Test 4 (`AC-T1.14.4`): Dead coordinator holds (BOTH partial/uncommitted AND fully-staged)
    /// are resolved by surviving nodes through the durable anchor record WITHOUT EVER restarting
    /// the dead coordinator node!
    #[test]
    fn w49_3_dead_coordinator_holds_are_resolved_by_anchor_without_restart() {
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE deadcoord");
        drop(admin);
        cluster.wait_db_ready("deadcoord");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("deadcoord")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        // Pick a coordinator node (`coord_idx`) that does NOT lead `home_group`, and place
        // `split_group` on the third node so killing `coord_idx` preserves majority quorum AND
        // keeps both group leaders alive immediately!
        let coord_idx = (home_leader_idx + 1) % 3;
        let third_idx = (home_leader_idx + 2) % 3;
        let split_lead = NodeId(u64::try_from(third_idx + 1).unwrap());

        let mut setup =
            PgTcpClient::connect(cluster.pg_port(home_leader_idx), "deadcoord").unwrap();
        setup.query(pgbench_accounts_ddl());
        let accounts_oid: u32 = setup
            .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        drop(setup);

        let (g0, tr, groups) =
            install_ordered_splits(&cluster, "deadcoord", accounts_oid, &[(50_001, split_lead)]);
        let g1 = groups[1];
        cluster.exec_on_group_leader("deadcoord", g1, pgbench_accounts_ddl());
        cluster.exec_on_group_leader(
            "deadcoord",
            g0,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a'), (200, 1, 1000, 'c')",
        );
        cluster.exec_on_group_leader(
            "deadcoord",
            g1,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 2000, 'b'), (75100, 1, 2000, 'd')",
        );
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        let coord_hub = cluster.daemon(coord_idx).remote_pg_hub().unwrap().clone();
        let anchor = *groups.iter().min().unwrap();

        // Hold 1 (incomplete/partial hold from coord_idx): stage anchor g0 (`aid=100` -> -100)
        // with `Staging { [g0, g1] }`, NEVER stage g1!
        let tx_partial = coord_hub.next_pg_intent_txn_id();
        let ts_partial = coord_hub.next_commit_ts();
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: coord_idx,
                database: "deadcoord",
                group: anchor,
                sql: "UPDATE pgbench_accounts SET abalance = abalance - 100 WHERE aid = 100",
                route_fences: fence_for(accounts_oid, &tr, anchor),
                pg_txn: tx_partial,
                anchor_group: anchor,
                priority: PgIntentPriority {
                    begin_hlc: ts_partial,
                    txn: tx_partial,
                },
                commit_ts: ts_partial,
                staging_participants: Some(groups.clone()),
            }),
            RemotePgReply::IntentStaged { .. }
        ));

        // Hold 2 (fully-staged hold from coord_idx): stage BOTH g0 (`aid=200` -> -150) AND g1
        // (`aid=75100` -> +150), then die BEFORE resolving!
        let tx_full = coord_hub.next_pg_intent_txn_id();
        let ts_full = coord_hub.next_commit_ts();
        let prio_full = PgIntentPriority {
            begin_hlc: ts_full,
            txn: tx_full,
        };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: coord_idx,
                database: "deadcoord",
                group: anchor,
                sql: "UPDATE pgbench_accounts SET abalance = abalance - 150 WHERE aid = 200",
                route_fences: fence_for(accounts_oid, &tr, anchor),
                pg_txn: tx_full,
                anchor_group: anchor,
                priority: prio_full,
                commit_ts: ts_full,
                staging_participants: Some(groups.clone()),
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        let other = if anchor == g0 { g1 } else { g0 };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: coord_idx,
                database: "deadcoord",
                group: other,
                sql: "UPDATE pgbench_accounts SET abalance = abalance + 150 WHERE aid = 75100",
                route_fences: fence_for(accounts_oid, &tr, other),
                pg_txn: tx_full,
                anchor_group: anchor,
                priority: prio_full,
                commit_ts: ts_full,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));

        // KILL THE COORDINATOR NODE AND NEVER RESTART IT!
        drop(coord_hub);
        cluster.stop_node(coord_idx);

        // Surviving nodes still have majority quorum (2 of 3). Wait for groups ready on survivors.
        let _ = cluster.wait_group_ready(g0, None);
        let _ = cluster.wait_group_ready(g1, None);

        let survivor_idx = home_leader_idx;
        let mut survivor_client =
            PgTcpClient::connect(cluster.pg_port(survivor_idx), "deadcoord").unwrap();

        // Conflicting SQL write on `aid=100` (held by dead coordinator's partial tx_partial):
        // MUST resolve via anchor to `Aborted` and succeed (`1000 + 25 = 1025`), WITHOUT restarting coord!
        survivor_client
            .query("UPDATE pgbench_accounts SET abalance = abalance + 25 WHERE aid = 100");
        assert_eq!(
            survivor_client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("1025".to_owned())]],
            "dead coordinator partial hold must abort via anchor and allow conflicting SQL write"
        );

        // Conflicting SQL write on `aid=75100` (held by dead coordinator's fully-staged tx_full):
        // MUST resolve via anchor to `Committed` (`2000 + 150 = 2150`), then apply `+5` -> `2155`!
        survivor_client
            .query("UPDATE pgbench_accounts SET abalance = abalance + 5 WHERE aid = 75100");
        assert_eq!(
            survivor_client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75100"),
            vec![vec![Some("2155".to_owned())]],
            "dead coordinator fully-staged hold must commit via anchor before applying conflicting write"
        );
        assert_eq!(
            survivor_client.query("SELECT abalance FROM pgbench_accounts WHERE aid = 200"),
            vec![vec![Some("850".to_owned())]],
            "matching peer leg of fully-staged dead coordinator txn must also materialize atomically"
        );

        let total_recoveries: u64 = [home_leader_idx, third_idx]
            .into_iter()
            .map(|idx| {
                cluster
                    .daemon(idx)
                    .remote_pg_hub()
                    .unwrap()
                    .xgroup_metrics()
                    .anchor_recoveries_total
            })
            .sum();
        assert!(
            total_recoveries > 0,
            "surviving nodes must record anchor recoveries (got {total_recoveries})"
        );
        assert!(
            cluster.daemons[coord_idx].is_none(),
            "dead coordinator must remain down throughout recovery"
        );
    }

    /// Test 5 (`AC-T1.14.4`): Cross-group `REPEATABLE READ` lost updates and `SERIALIZABLE` write
    /// skew across groups both refuse with SQLSTATE `40001`, while concurrent disjoint
    /// `READ COMMITTED` cross-group transfers commit cleanly and conserve totals.
    #[test]
    fn w49_3_cross_group_repeatable_read_and_serializable_enforce_40001() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE iso2");
        drop(admin);
        cluster.wait_db_ready("iso2");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("iso2")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        let remote_lead = NodeId(u64::try_from((home_leader_idx + 1) % 3 + 1).unwrap());

        let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "iso2").unwrap();
        setup.query(pgbench_accounts_ddl());
        let accounts_oid: u32 = setup
            .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        drop(setup);

        let (g0, tr, groups) =
            install_ordered_splits(&cluster, "iso2", accounts_oid, &[(50_001, remote_lead)]);
        let g1 = groups[1];
        cluster.exec_on_group_leader("iso2", g1, pgbench_accounts_ddl());
        cluster.exec_on_group_leader(
            "iso2",
            g0,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a'), (200, 1, 100, 'c'), (300, 1, 500, 'e'), (301, 1, 500, 'g')",
        );
        cluster.exec_on_group_leader(
            "iso2",
            g1,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 2000, 'b'), (75100, 1, 100, 'd'), (75200, 1, 500, 'f'), (75201, 1, 500, 'h')",
        );
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        let port = cluster.pg_port(home_leader_idx);
        let mut s1 = PgTcpClient::connect(port, "iso2").unwrap();
        let mut s2 = PgTcpClient::connect(port, "iso2").unwrap();

        // 1. Cross-group REPEATABLE READ lost-update conflict -> MUST refuse with `40001`!
        s1.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("1000".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("2000".to_owned())]]
        );

        // Concurrent writer updates `aid = 75000` on Group 1 and commits before s1 writes/commits.
        s2.query("UPDATE pgbench_accounts SET abalance = abalance + 50 WHERE aid = 75000");

        s1.query("UPDATE pgbench_accounts SET abalance = 900 WHERE aid = 100");
        s1.query("UPDATE pgbench_accounts SET abalance = 1900 WHERE aid = 75000");
        let (code, msg) = s1
            .query_result("COMMIT")
            .expect_err("REPEATABLE READ cross-group lost update must refuse with 40001");
        assert_eq!(
            code, "40001",
            "expected SQLSTATE 40001 on cross-group REPEATABLE READ conflict, got {code}: {msg}"
        );
        // Neither group reflects s1's aborted writes!
        assert_eq!(
            s2.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("1000".to_owned())]]
        );
        assert_eq!(
            s2.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("2050".to_owned())]]
        );

        // 2. Cross-group SERIALIZABLE write skew -> MUST refuse second committer with `40001`!
        // Invariant: bal(200) + bal(75100) >= 100. Both start at 100.
        s1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
        s2.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 200"),
            vec![vec![Some("100".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75100"),
            vec![vec![Some("100".to_owned())]]
        );
        assert_eq!(
            s2.query("SELECT abalance FROM pgbench_accounts WHERE aid = 200"),
            vec![vec![Some("100".to_owned())]]
        );
        assert_eq!(
            s2.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75100"),
            vec![vec![Some("100".to_owned())]]
        );

        // s1 withdraws from Group 0 (`aid=200`); s2 withdraws from Group 1 (`aid=75100`).
        s1.query("UPDATE pgbench_accounts SET abalance = 0 WHERE aid = 200");
        s2.query("UPDATE pgbench_accounts SET abalance = 0 WHERE aid = 75100");
        s1.query("COMMIT");
        let (code, msg) = s2.query_result("COMMIT").expect_err(
            "SERIALIZABLE cross-group write skew must refuse second committer with 40001",
        );
        assert_eq!(
            code, "40001",
            "expected SQLSTATE 40001 on cross-group SERIALIZABLE write skew, got {code}: {msg}"
        );
        let b200: i64 = s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 200")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        let b75100: i64 = s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75100")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(b200, 0);
        assert_eq!(b75100, 100);
        assert!(b200 + b75100 >= 100, "write skew invariant violated");

        // 3. Disjoint READ COMMITTED cross-group concurrent transfers both commit cleanly.
        s1.query("BEGIN");
        s2.query("BEGIN");
        s1.query("UPDATE pgbench_accounts SET abalance = abalance - 75 WHERE aid = 300");
        s2.query("UPDATE pgbench_accounts SET abalance = abalance - 40 WHERE aid = 301");
        s1.query("UPDATE pgbench_accounts SET abalance = abalance + 75 WHERE aid = 75200");
        s2.query("UPDATE pgbench_accounts SET abalance = abalance + 40 WHERE aid = 75201");
        s1.query("COMMIT");
        s2.query("COMMIT");
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 300"),
            vec![vec![Some("425".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75200"),
            vec![vec![Some("575".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 301"),
            vec![vec![Some("460".to_owned())]]
        );
        assert_eq!(
            s1.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75201"),
            vec![vec![Some("540".to_owned())]]
        );
    }

    /// B3 (`AC-T1.14.4`): `ensure_read_visibility_barrier` fails closed on unreachable anchor
    /// (propagating a real `Err` all the way through SQL `SELECT` instead of swallowing errors and
    /// serving stale pre-commit rows), and bursting `enqueue_async_resolve` jobs never silently
    /// drops committed intent resolution.
    #[test]
    fn w49_4b_visibility_barrier_propagates_errors_and_full_queue_never_drops_resolve() {
        let cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE b3barrier");
        drop(admin);
        cluster.wait_db_ready("b3barrier");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("b3barrier")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        let split_lead = NodeId(u64::try_from((home_leader_idx + 1) % 3 + 1).unwrap());

        let mut setup =
            PgTcpClient::connect(cluster.pg_port(home_leader_idx), "b3barrier").unwrap();
        setup.query(pgbench_accounts_ddl());
        let accounts_oid: u32 = setup
            .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        drop(setup);

        let (home, tr, groups) =
            install_ordered_splits(&cluster, "b3barrier", accounts_oid, &[(50_001, split_lead)]);
        let split_group = groups[1];
        let split_leader_idx = cluster.wait_group_ready(split_group, Some(split_lead));
        cluster.exec_on_group_leader("b3barrier", split_group, pgbench_accounts_ddl());
        cluster.exec_on_group_leader(
            "b3barrier",
            home,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a')",
        );
        cluster.exec_on_group_leader(
            "b3barrier",
            split_group,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 2000, 'b')",
        );
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        // Stage a real write intent on `split_group` pointing at an unreachable anchor group
        // `GroupId(999_999)`. A reader on `split_group` CANNOT determine whether the transaction
        // committed and MUST fail closed rather than silently serving stale pre-commit row `2000`!
        let split_hub = cluster
            .daemon(split_leader_idx)
            .remote_pg_hub()
            .unwrap()
            .clone();
        let unreachable_anchor = GroupId(999_999);
        let pg_txn = split_hub.next_pg_intent_txn_id();
        let commit_ts = split_hub.next_commit_ts();
        let staged = cluster.stage_intent_on_group(StageIntentRequest {
            gateway_idx: home_leader_idx,
            database: "b3barrier",
            group: split_group,
            sql: "UPDATE pgbench_accounts SET abalance = 9999 WHERE aid = 75000",
            route_fences: fence_for(accounts_oid, &tr, split_group),
            pg_txn,
            anchor_group: unreachable_anchor,
            priority: PgIntentPriority {
                begin_hlc: commit_ts,
                txn: pg_txn,
            },
            commit_ts,
            staging_participants: None,
        });
        assert!(matches!(staged, RemotePgReply::IntentStaged { .. }));

        let until = Instant::now() + Duration::from_secs(10);
        let barrier_res =
            split_hub.ensure_read_visibility_barrier("b3barrier", split_group, None, until);
        assert!(
            barrier_res.is_err(),
            "ensure_read_visibility_barrier MUST fail closed when anchor group is unreachable, got {barrier_res:?}"
        );

        // End-to-end SQL SELECT over TCP MUST also fail closed (never serving stale 2000!).
        let mut reader =
            PgTcpClient::connect(cluster.pg_port(home_leader_idx), "b3barrier").unwrap();
        let select_res =
            reader.query_result("SELECT abalance FROM pgbench_accounts WHERE aid = 75000");
        assert!(
            select_res.is_err(),
            "SQL SELECT with active write intent and unreachable anchor MUST fail closed, got {select_res:?}"
        );

        // Clean up the staged intent via direct Commit resolution and confirm visibility recovers.
        split_hub
            .resolve_intent_on_group(
                "b3barrier",
                split_group,
                ResolveIntentParams {
                    pg_txn,
                    outcome: PgIntentOutcome::Committed,
                    commit_ts,
                    finalize_anchor: false,
                },
                until,
            )
            .unwrap();
        assert_eq!(
            reader.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("9999".to_owned())]]
        );
    }

    /// B1 + B4 (`AC-T1.14.4`): coordinator failure during cross-group Parallel Commit MUST NOT
    /// lie to the client with a non-08007 abort error when the anchor outcome cannot be confirmed,
    /// and MUST NEVER tear a committed anchor by aborting a non-anchor participant.
    #[test]
    fn w49_4b_abort_respects_committed_anchor_and_expired_deadline_never_tears() {
        let mut cluster = ThreeNodeCluster::start();
        let ctrl_idx = cluster.wait_control_leader();
        let mut admin = PgTcpClient::connect(cluster.pg_port(ctrl_idx), "postgres").unwrap();
        admin.query("CREATE DATABASE b1abort");
        drop(admin);
        cluster.wait_db_ready("b1abort");

        let home_group = cluster
            .daemon(ctrl_idx)
            .pg_databases()
            .unwrap()
            .catalog()
            .databases
            .get("b1abort")
            .unwrap()
            .home;
        let home_leader_idx = cluster.wait_group_ready(home_group, None);
        let split_idx = (home_leader_idx + 1) % 3;
        let gw_idx = (home_leader_idx + 2) % 3;
        let split_lead = NodeId(u64::try_from(split_idx + 1).unwrap());

        let mut setup = PgTcpClient::connect(cluster.pg_port(home_leader_idx), "b1abort").unwrap();
        setup.query(pgbench_accounts_ddl());
        let accounts_oid: u32 = setup
            .query("SELECT oid FROM pg_class WHERE relname = 'pgbench_accounts'")[0][0]
            .as_ref()
            .unwrap()
            .parse()
            .unwrap();
        drop(setup);

        let (home, tr, groups) =
            install_ordered_splits(&cluster, "b1abort", accounts_oid, &[(50_001, split_lead)]);
        let split_group = groups[1];
        cluster.exec_on_group_leader("b1abort", split_group, pgbench_accounts_ddl());
        cluster.exec_on_group_leader(
            "b1abort",
            home,
            "INSERT INTO pgbench_accounts VALUES (100, 1, 1000, 'a')",
        );
        cluster.exec_on_group_leader(
            "b1abort",
            split_group,
            "INSERT INTO pgbench_accounts VALUES (75000, 1, 2000, 'b')",
        );
        install_table_fences(&cluster, accounts_oid, &tr, &groups);

        // Path (a): anchor is ALREADY `Committed` (resolved by a concurrent reader/writer) before
        // coordinator failure cleanup runs -> MUST resolve all participants `Committed` and NEVER
        // tear `split_group` to `Aborted`!
        let gw_hub = cluster.daemon(gw_idx).remote_pg_hub().unwrap().clone();
        let committed_txn = gw_hub.next_pg_intent_txn_id();
        let committed_ts = gw_hub.next_commit_ts();
        let committed_prio = PgIntentPriority {
            begin_hlc: committed_ts,
            txn: committed_txn,
        };
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: gw_idx,
                database: "b1abort",
                group: home,
                sql: "UPDATE pgbench_accounts SET abalance = 900 WHERE aid = 100",
                route_fences: fence_for(accounts_oid, &tr, home),
                pg_txn: committed_txn,
                anchor_group: home,
                priority: committed_prio,
                commit_ts: committed_ts,
                staging_participants: Some(vec![home, split_group]),
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: gw_idx,
                database: "b1abort",
                group: split_group,
                sql: "UPDATE pgbench_accounts SET abalance = 2100 WHERE aid = 75000",
                route_fences: fence_for(accounts_oid, &tr, split_group),
                pg_txn: committed_txn,
                anchor_group: home,
                priority: committed_prio,
                commit_ts: committed_ts,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        let until = Instant::now() + Duration::from_secs(20);
        let decided = gw_hub
            .prevent_anchor_on_group(
                "b1abort",
                home,
                committed_txn,
                PgIntentOutcome::Committed,
                committed_ts,
                until,
            )
            .unwrap();
        assert_eq!(
            decided,
            Some(PgAnchorStatus::Committed {
                commit_ts: committed_ts
            })
        );
        let staged_both: std::collections::BTreeSet<GroupId> =
            [home, split_group].into_iter().collect();
        let cause = PgError::error(
            SqlState::new("57014"),
            "simulated statement deadline expiry",
        );
        let abort_outcome = gw_hub.resolve_failed_multi_group_commit(FailedMultiGroupAbortArgs {
            database: "b1abort",
            anchor_group: home,
            participant_groups: &[home, split_group],
            staged_groups: &staged_both,
            pg_txn: committed_txn,
            cause: &cause,
        });
        assert!(
            matches!(
                abort_outcome,
                MultiGroupAbortOutcome::Committed { commit_ts } if commit_ts == committed_ts
            ),
            "already-committed anchor must yield Committed outcome (zero aborts), got {abort_outcome:?}"
        );
        let mut verify = PgTcpClient::connect(cluster.pg_port(gw_idx), "b1abort").unwrap();
        assert_eq!(
            verify.query("SELECT abalance FROM pgbench_accounts WHERE aid = 100"),
            vec![vec![Some("900".to_owned())]],
            "anchor leg must materialize Committed"
        );
        assert_eq!(
            verify.query("SELECT abalance FROM pgbench_accounts WHERE aid = 75000"),
            vec![vec![Some("2100".to_owned())]],
            "non-anchor participant must materialize Committed (never torn to Aborted)"
        );
        drop(verify);

        // Path (b1): unreachable anchor during coordinator abort sends ZERO `PgIntentOp::Abort` to
        // a staged non-anchor participant and returns SQLSTATE `08007`.
        let unknown_txn = gw_hub.next_pg_intent_txn_id();
        let unknown_ts = gw_hub.next_commit_ts();
        let unreachable_anchor = GroupId(999_999);
        assert!(matches!(
            cluster.stage_intent_on_group(StageIntentRequest {
                gateway_idx: gw_idx,
                database: "b1abort",
                group: split_group,
                sql: "UPDATE pgbench_accounts SET abalance = 2500 WHERE aid = 75000",
                route_fences: fence_for(accounts_oid, &tr, split_group),
                pg_txn: unknown_txn,
                anchor_group: unreachable_anchor,
                priority: PgIntentPriority {
                    begin_hlc: unknown_ts,
                    txn: unknown_txn,
                },
                commit_ts: unknown_ts,
                staging_participants: None,
            }),
            RemotePgReply::IntentStaged { .. }
        ));
        let staged_split: std::collections::BTreeSet<GroupId> = [split_group].into_iter().collect();
        let unknown_outcome = gw_hub.resolve_failed_multi_group_commit(FailedMultiGroupAbortArgs {
            database: "b1abort",
            anchor_group: unreachable_anchor,
            participant_groups: &[unreachable_anchor, split_group],
            staged_groups: &staged_split,
            pg_txn: unknown_txn,
            cause: &cause,
        });
        match unknown_outcome {
            MultiGroupAbortOutcome::OutcomeUnknown(err) => {
                assert_eq!(err.code.code(), "08007");
            }
            other => panic!("unreachable anchor must return OutcomeUnknown(08007), got {other:?}"),
        }
        let split_state = gw_hub
            .query_intent_state_on_group("b1abort", split_group, unknown_txn, false, until)
            .unwrap();
        assert!(
            matches!(split_state, PgIntentParticipantState::Staged { .. }),
            "unreachable anchor must send ZERO PgIntentOp::Abort to staged participant, got {split_state:?}"
        );
        // Clean up the unreachable-anchor test intent so live SQL client below is unblocked.
        gw_hub
            .resolve_intent_on_group(
                "b1abort",
                split_group,
                ResolveIntentParams {
                    pg_txn: unknown_txn,
                    outcome: PgIntentOutcome::Aborted,
                    commit_ts: 0,
                    finalize_anchor: false,
                },
                until,
            )
            .unwrap();

        // Path (b2): End-to-end live SQL cross-group `COMMIT` when anchor loses quorum MUST surface
        // SQLSTATE `08007` (`transaction_resolution_unknown`). Give the test socket enough time to
        // cover BOTH the statement deadline (20s) AND the fresh bounded cleanup deadline (20s).
        let mut client = PgTcpClient::connect(cluster.pg_port(gw_idx), "b1abort").unwrap();
        client
            .stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        client.query("BEGIN");
        client.query("UPDATE pgbench_accounts SET abalance = abalance - 100 WHERE aid = 100");
        client.query("UPDATE pgbench_accounts SET abalance = abalance + 100 WHERE aid = 75000");

        cluster.stop_node(home_leader_idx);
        cluster.stop_node(split_idx);

        let commit_err = client
            .query_result("COMMIT")
            .expect_err("COMMIT with unreachable anchor quorum must fail");
        assert_eq!(
            commit_err.0, "08007",
            "unknown anchor outcome during failed cross-group commit MUST return SQLSTATE 08007, got {commit_err:?}"
        );
    }
}
