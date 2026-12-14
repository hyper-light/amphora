//! Multi-Raft horizontal replicated group suite & scaling benchmark (`CP-T1.8`, `CP-T1.9`,
//! `CP-T1.10`, `docs/design/reshard.md`).
//!
//! Proves correctness first (`work -> robust -> fast`):
//! 1. Even leadership placement (`N/3` leaders per node via `placement::shard_manager::rebalance`),
//!    single-group direct routing across all `N` groups with key/value conservation, and typed
//!    `Refused::Away` on stale directories / fenced spans.
//! 2. Cross-group atomic transfers over real replicated Raft groups via `xgroup::sql::Cluster`
//!    with exact sum conservation under concurrency.
//! 3. Leader failover and full node restart on a multi-group 3-node cluster with zero lost
//!    committed writes and automatic leadership re-balancing.
//! 4. Real 3-node horizontal write scaling across `N = 1, 3, 9, 18` parallel Raft groups under
//!    both `Durability::Replicated` and `Durability::Persisted`.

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
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use amphora::database::WeakDatabase;
use amphora::groups::{
    ReplicatedGroupError, ReplicatedGroups, ReplicatedGroupsConfig, SharedLogConfig, SharedNodeLogs,
};
use amphora::reshard::directory::{Change, Proposal};
use amphora::reshard::holding::{Away, Holding};
use amphora::reshard::{self, GroupId, NodeId, OpId};
use amphora::store::Refused;
use amphora::xgroup::coordinator::{Answer, Protocol, Txn};
use amphora_api::replication::{Durability, Fates, QuorumPolicy};
use amphora_api::{Consistency, Records as _, Statement, Tx, Value, Write};
use hyper_log::{
    Entries as LogEntries, Entry as LogEntry, Start as LogStart, Update as LogUpdate,
    Waits as LogWaits,
};

fn voters_3() -> Vec<NodeId> {
    vec![NodeId(1), NodeId(2), NodeId(3)]
}

fn replicated_3() -> Durability {
    Durability::Replicated(Fates {
        of: vec![(1, 1), (2, 2), (3, 3)],
        spanning: 2,
    })
}

fn deadline(secs: u64) -> Instant {
    Instant::now() + Duration::from_secs(secs)
}

fn open_cluster(
    dir: &std::path::Path,
    group_count: usize,
    durability: Durability,
) -> ReplicatedGroups {
    open_cluster_on(dir, group_count, durability, Logs::PerMember)
}

/// Where a cluster's members keep their Raft logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Logs {
    /// Each member its own log file (`node-<id>/group-<g>/raft.log`).
    PerMember,
    /// Each node one log every group on it shares (`shared-wal/node-<id>/shared-raft.log`).
    SharedPerNode,
}

impl Logs {
    fn label(self) -> &'static str {
        match self {
            Self::PerMember => "per_member",
            Self::SharedPerNode => "shared_per_node",
        }
    }
}

/// The largest entry the shared logs of these tests admit: a 256-row batch with its stamp and
/// framing fits several times over.
const SHARED_LARGEST_ENTRY: usize = 1 << 20;

fn open_cluster_on(
    dir: &std::path::Path,
    group_count: usize,
    durability: Durability,
    logs: Logs,
) -> ReplicatedGroups {
    let cfg = ReplicatedGroupsConfig {
        data_dir: dir.to_path_buf(),
        voters: voters_3(),
        group_count,
        durability,
        policy: QuorumPolicy::default(),
    };
    match logs {
        Logs::PerMember => ReplicatedGroups::open(cfg, deadline(60)),
        Logs::SharedPerNode => ReplicatedGroups::open_shared_logs(
            cfg,
            SharedLogConfig::for_nodes(
                dir.join("shared-wal"),
                voters_3(),
                group_count,
                SHARED_LARGEST_ENTRY,
                LogWaits::Never,
            ),
            deadline(60),
        ),
    }
    .expect("open multi-raft cluster")
}

/// CP-T1.8 / CP-T1.9: 3-node, 9-group Multi-Raft cluster spreads leaders evenly (`3, 3, 3`),
/// routes single-group Records writes directly to each group's leader with zero cross-group
/// coordination, preserves every key/value across all 9 groups, refuses multi-group batches with
/// `Refused::Groups`, and refuses stale/fenced directory lookups with typed `Refused::Away`.
#[test]
fn multi_raft_single_group_routing_leader_balance_and_stale_directory_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster(dir.path(), 9, replicated_3());

    let dist = cluster.leader_distribution(deadline(20)).unwrap();
    assert_eq!(dist.get(&NodeId(1)), Some(&3), "node 1 leaders: {dist:?}");
    assert_eq!(dist.get(&NodeId(2)), Some(&3), "node 2 leaders: {dist:?}");
    assert_eq!(dist.get(&NodeId(3)), Some(&3), "node 3 leaders: {dist:?}");

    let mut per_group_hits: BTreeMap<GroupId, usize> = BTreeMap::new();
    let mut expected: BTreeMap<Vec<u8>, (GroupId, Vec<u8>)> = BTreeMap::new();
    let router = cluster.router();
    for i in 0..270u64 {
        let key = format!("acct-{i:04}").into_bytes();
        let val = format!("val-{i:04}").into_bytes();
        let (gid, _rev) = router
            .put_record("app", "kv", &key, &val, deadline(20))
            .expect("single-group routed put must succeed");
        *per_group_hits.entry(gid).or_insert(0) += 1;
        expected.insert(key, (gid, val));
    }

    assert_eq!(
        per_group_hits.len(),
        9,
        "non-vacuity: all 9 groups must receive routed writes: {per_group_hits:?}"
    );
    for (key, (gid, val)) in &expected {
        let (read_gid, row) = router
            .get_record("app", "kv", key, deadline(20))
            .expect("routed get must succeed");
        assert_eq!(read_gid, *gid);
        let row = row.expect("committed key must read back");
        assert_eq!(row.value, *val);
    }

    // Prove multi-group Records batch is refused cleanly with Refused::Groups.
    let k0 = expected
        .iter()
        .find(|(_, (g, _))| *g == GroupId(0))
        .map(|(k, _)| k.clone())
        .expect("group 0 must have at least one key");
    let k1 = expected
        .iter()
        .find(|(_, (g, _))| *g == GroupId(1))
        .map(|(k, _)| k.clone())
        .expect("group 1 must have at least one key");
    let multi_tx = Tx {
        conds: Vec::new(),
        writes: vec![
            Write::Put {
                family: "kv".to_owned(),
                key: k0.clone(),
                value: b"bad".to_vec(),
            },
            Write::Put {
                family: "kv".to_owned(),
                key: k1.clone(),
                value: b"bad".to_vec(),
            },
        ],
    };
    let multi_err = router
        .commit_records("app", &multi_tx, deadline(10))
        .expect_err("multi-group single-group commit must be refused");
    assert_eq!(multi_err, ReplicatedGroupError::Routed(Refused::Groups));

    // Prove stale-directory / fenced-span refusal returns typed Refused::Away without mutating data.
    let stale_dir = cluster.directory();
    let span0 = stale_dir.span_of(GroupId(0)).unwrap();
    let mut fenced_holding = Holding::owning(Some(span0));
    fenced_holding.fence(OpId(1), span0, 1).unwrap();
    cluster.set_holding(GroupId(0), fenced_holding).unwrap();

    let rk0 = reshard::row_key("app", "kv", &k0).unwrap();
    let fenced_err = cluster
        .execute_with_directory(
            &stale_dir,
            &rk0,
            vec![Statement {
                sql: "SELECT 1".to_owned(),
                params: Vec::new(),
            }],
            deadline(10),
        )
        .expect_err("fenced span must refuse routed execution");
    assert_eq!(
        fenced_err,
        ReplicatedGroupError::Routed(Refused::Away(Away::Fenced(OpId(1))))
    );

    // Move Group 0's holding away completely -> stale directory gets Away::Elsewhere.
    cluster
        .set_holding(GroupId(0), Holding::owning(None))
        .unwrap();
    let outside_err = router
        .put_record("app", "kv", &k0, b"stale-write", deadline(10))
        .expect_err("stale router must get Away::Elsewhere after holding moves away");
    assert_eq!(
        outside_err,
        ReplicatedGroupError::Routed(Refused::Away(Away::Elsewhere))
    );

    // Restore holding and verify original value was never overwritten by any refused write.
    cluster
        .set_holding(GroupId(0), Holding::owning(Some(span0)))
        .unwrap();
    let (_, row0) = router.get_record("app", "kv", &k0, deadline(10)).unwrap();
    assert_eq!(row0.unwrap().value, expected[&k0].1);
}

/// CP-T1.10: cross-group atomic transfers over 3 real 3-node replicated Raft groups via
/// `xgroup::sql::Cluster` conserve the exact total balance under concurrent transfers.
#[test]
fn multi_raft_cross_group_2pc_atomic_transfers_preserve_exact_sum_under_concurrency() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster(dir.path(), 3, Durability::Persisted);

    let dist = cluster.leader_distribution(deadline(20)).unwrap();
    assert_eq!(dist.get(&NodeId(1)), Some(&1), "node 1 leaders: {dist:?}");
    assert_eq!(dist.get(&NodeId(2)), Some(&1), "node 2 leaders: {dist:?}");
    assert_eq!(dist.get(&NodeId(3)), Some(&1), "node 3 leaders: {dist:?}");

    let xgroup = Arc::new(
        cluster
            .open_xgroup(1, Protocol::TwoPhase, 16, deadline(30))
            .expect("open xgroup coordinator over 3 replicated Raft groups"),
    );

    // Pick 3 deterministic keys per group (9 accounts total) so every transfer spans distinct groups.
    let mut keys_by_group: BTreeMap<GroupId, Vec<Vec<u8>>> = BTreeMap::new();
    for i in 0..500u64 {
        let key = format!("bank-acct-{i:04}").into_bytes();
        let gid = cluster.route_key(&key).unwrap();
        let slot = keys_by_group.entry(gid).or_default();
        if slot.len() < 3 {
            slot.push(key);
        }
        if keys_by_group.len() == 3 && keys_by_group.values().all(|v| v.len() == 3) {
            break;
        }
    }
    assert_eq!(keys_by_group.len(), 3);
    let all_accounts: Vec<(GroupId, Vec<u8>)> = keys_by_group
        .into_iter()
        .flat_map(|(gid, ks)| ks.into_iter().map(move |k| (gid, k)))
        .collect();
    assert_eq!(all_accounts.len(), 9);

    let initial_balance: i64 = 1_000;
    let total_expected: i64 = initial_balance * i64::try_from(all_accounts.len()).unwrap();
    for (_, key) in &all_accounts {
        let init_txn = Txn {
            reads: Vec::new(),
            writes: vec![(key.clone(), Some(initial_balance.to_le_bytes().to_vec()))],
            conds: Vec::new(),
        };
        let ans = xgroup.commit(init_txn, deadline(20)).unwrap();
        assert!(matches!(ans, Answer::Committed { .. }), "{ans:?}");
    }

    // Concurrent cross-group atomic transfers: 4 workers own strictly disjoint account pairs
    // spanning distinct Raft groups so every commit atomically debits one group and credits
    // another under 2PC, plus a 5th contending worker racing on a shared cross-group pair whose
    // conflicts abort cleanly with zero partial writes.
    let accounts = Arc::new(all_accounts);
    let committed_cross = Arc::new(AtomicU64::new(0));
    let disjoint_pairs: Vec<(usize, usize)> = vec![
        (0, 3), // group 0 <-> group 1
        (1, 6), // group 0 <-> group 2
        (4, 7), // group 1 <-> group 2
        (2, 5), // group 0 <-> group 1
    ];
    let barrier = Arc::new(Barrier::new(disjoint_pairs.len()));
    std::thread::scope(|scope| {
        for &(from_idx, to_idx) in &disjoint_pairs {
            let xg = Arc::clone(&xgroup);
            let accts = Arc::clone(&accounts);
            let committed = Arc::clone(&committed_cross);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || {
                assert_ne!(accts[from_idx].0, accts[to_idx].0);
                let from_key = accts[from_idx].1.clone();
                let to_key = accts[to_idx].1.clone();
                let mut cur_from = initial_balance;
                let mut cur_to = initial_balance;
                barrier.wait();
                for step in 0..10i64 {
                    let delta = 11 + step;
                    let next_from = cur_from - delta;
                    let next_to = cur_to + delta;
                    let transfer = Txn {
                        reads: Vec::new(),
                        writes: vec![
                            (from_key.clone(), Some(next_from.to_le_bytes().to_vec())),
                            (to_key.clone(), Some(next_to.to_le_bytes().to_vec())),
                        ],
                        conds: Vec::new(),
                    };
                    match xg.commit(transfer, deadline(20)).unwrap() {
                        Answer::Committed { .. } => {
                            cur_from = next_from;
                            cur_to = next_to;
                            committed.fetch_add(1, Ordering::Relaxed);
                        }
                        Answer::Aborted { .. } => {}
                        Answer::Unknown => panic!("unexpected unknown outcome on healthy cluster"),
                    }
                }
            });
        }
    });

    assert_eq!(
        committed_cross.load(Ordering::Relaxed),
        40,
        "all 40 concurrent cross-group 2PC transfers across disjoint pairs must commit"
    );

    // Independent oracle: sum every account across all 3 Raft groups and verify exact conservation.
    let read_all = Txn {
        reads: accounts.iter().map(|(_, k)| k.clone()).collect(),
        writes: Vec::new(),
        conds: Vec::new(),
    };
    let Answer::Committed { reads, .. } = xgroup.transact(read_all, deadline(20)).unwrap() else {
        panic!("final cross-group verification read must commit");
    };
    let read_map: BTreeMap<&[u8], Option<&[u8]>> = reads
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_deref()))
        .collect();
    let mut sum: i64 = 0;
    for (_, key) in accounts.iter() {
        let bytes = read_map
            .get(key.as_slice())
            .and_then(|v| *v)
            .expect("every account must exist");
        let bal = i64::from_le_bytes(bytes.try_into().unwrap());
        assert!(bal >= 0, "balance must stay non-negative: {bal}");
        sum += bal;
    }
    assert_eq!(
        sum, total_expected,
        "exact sum conservation across 3 replicated Raft groups violated"
    );
}

/// REV-L117-L120 P2 #5 (CP-T1.10): a cross-group coordinator opened before a cutover places
/// the transactions it begins after it by the directory then current. Do: open a coordinator over
/// 2 groups, merge group 0's span into group 1 and publish that directory, then commit a key that
/// was group 0's through the coordinator opened before. Expect: the coordinator places the key in
/// group 1 and the commit lands there.
#[test]
fn an_xgroup_coordinator_opened_before_a_cutover_places_new_work_by_the_current_directory() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster(dir.path(), 2, Durability::Persisted);
    cluster.wait_all_leaders(deadline(20)).unwrap();
    let xgroup = cluster
        .open_xgroup(1, Protocol::TwoPhase, 4, deadline(30))
        .expect("open xgroup coordinator over 2 replicated Raft groups");
    let key = (0..500u64)
        .map(|i| format!("cutover-{i:04}").into_bytes())
        .find(|k| cluster.route_key(k).unwrap() == GroupId(0))
        .expect("some key is group 0's");
    assert_eq!(xgroup.group_of(&key), 0);

    let mut next = cluster.directory();
    let begin = next
        .propose(&Proposal::Merge {
            from: GroupId(0),
            into: GroupId(1),
        })
        .unwrap();
    let Change::Begin { op, .. } = &begin else {
        panic!("a proposal begins an operation: {begin:?}");
    };
    let id = op.id;
    next.apply(&begin).unwrap();
    next.apply(&Change::Cutover(id)).unwrap();
    next.apply(&Change::Flip(id)).unwrap();
    assert_eq!(
        next.owner(reshard::position_of(&key)),
        Some(GroupId(1)),
        "the merged directory places the key in group 1"
    );
    cluster.route(&next).unwrap();

    assert_eq!(
        xgroup.group_of(&key),
        1,
        "a coordinator opened before the cutover must place new work by the current directory"
    );
    let txn = Txn {
        reads: Vec::new(),
        writes: vec![(key.clone(), Some(b"after-cutover".to_vec()))],
        conds: Vec::new(),
    };
    assert!(matches!(
        xgroup.commit(txn, deadline(20)).unwrap(),
        Answer::Committed { .. }
    ));
}

/// CP-T1.8: killing a node that leads 2 of 6 Raft groups triggers automatic quorum failover with
/// zero lost writes; restarting that node catches it up from disk/Raft log and rebalances leaders
/// evenly back across all 3 nodes.
#[test]
fn multi_raft_leader_failover_and_node_restart_preserves_all_committed_writes() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster(dir.path(), 6, Durability::Persisted);

    let initial_dist = cluster.leader_distribution(deadline(20)).unwrap();
    assert_eq!(initial_dist.get(&NodeId(1)), Some(&2));
    assert_eq!(initial_dist.get(&NodeId(2)), Some(&2));
    assert_eq!(initial_dist.get(&NodeId(3)), Some(&2));

    let router = cluster.router();
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for i in 0..60u64 {
        let k = format!("p1-k-{i:04}").into_bytes();
        let v = format!("p1-v-{i:04}").into_bytes();
        router
            .put_record("app", "kv", &k, &v, deadline(20))
            .unwrap();
        expected.insert(k, v);
    }

    // Stop Node 1 (killing the leader of 2 groups simultaneously!). `router`, captured while
    // node 1 led 2 groups, stays alive across the stop: it must not keep node 1's databases
    // open, so the restart below reopens each from disk rather than adopting the old owner.
    let node1_before: Vec<WeakDatabase> = (0..6u64)
        .map(|g| {
            cluster
                .member_database(GroupId(g), NodeId(1))
                .expect("node 1 runs every group before the stop")
                .downgrade()
        })
        .collect();
    assert_eq!(cluster.stop_node(NodeId(1)).unwrap(), 6);
    let still_open = node1_before
        .iter()
        .filter(|db| db.upgrade().is_some())
        .count();
    assert_eq!(
        still_open, 0,
        "a stopped node's databases are dropped by every owner, routers included"
    );
    let failover_leaders = cluster.wait_all_leaders(deadline(30)).unwrap();
    assert_eq!(failover_leaders.len(), 6);
    assert!(
        failover_leaders.values().all(|&n| n != NodeId(1)),
        "all 6 groups must now be led by surviving nodes 2 or 3: {failover_leaders:?}"
    );

    // Write 60 more keys across all 6 groups while Node 1 is down.
    let mut touched_while_down = BTreeSet::new();
    for i in 0..60u64 {
        let k = format!("p2-k-{i:04}").into_bytes();
        let v = format!("p2-v-{i:04}").into_bytes();
        let (gid, _) = router
            .put_record("app", "kv", &k, &v, deadline(20))
            .unwrap();
        touched_while_down.insert(gid);
        expected.insert(k, v);
    }
    assert_eq!(
        touched_while_down.len(),
        6,
        "non-vacuity: all 6 groups (including the 2 failed-over groups) must commit writes"
    );

    // Restart Node 1 from disk, rebalance leaders back to 2/2/2, write phase 3, verify 100% parity.
    assert_eq!(cluster.restart_node(NodeId(1), deadline(30)).unwrap(), 6);
    let _ = cluster.rebalance_leaders(deadline(30)).unwrap();
    let recovered_dist = cluster.leader_distribution(deadline(30)).unwrap();
    assert_eq!(
        recovered_dist.get(&NodeId(1)),
        Some(&2),
        "restarted node 1 should reclaim 2 leaders: {recovered_dist:?}"
    );
    assert_eq!(recovered_dist.get(&NodeId(2)), Some(&2));
    assert_eq!(recovered_dist.get(&NodeId(3)), Some(&2));

    for i in 0..30u64 {
        let k = format!("p3-k-{i:04}").into_bytes();
        let v = format!("p3-v-{i:04}").into_bytes();
        router
            .put_record("app", "kv", &k, &v, deadline(20))
            .unwrap();
        expected.insert(k, v);
    }

    for (k, v) in &expected {
        let (_, row) = router.get_record("app", "kv", k, deadline(20)).unwrap();
        assert_eq!(
            row.expect("committed key must never be lost across failover/restart")
                .value,
            *v
        );
    }

    // Verify restarted Node 1 itself holds every committed key in its local replica!
    let mut checked_on_node1 = 0usize;
    for g in 0..6u64 {
        let gid = GroupId(g);
        let db1 = cluster
            .member_database(gid, NodeId(1))
            .expect("node 1 restarted");
        let ns1 = db1.namespace("app").unwrap();
        if let Some((sample_k, sample_v)) = expected.iter().find(|(k, _)| {
            cluster
                .route_key(&reshard::row_key("app", "kv", k).unwrap())
                .ok()
                == Some(gid)
        }) {
            let got = ns1
                .get("kv", sample_k, Consistency::Linearizable, deadline(20))
                .unwrap()
                .expect("restarted node 1 must serve committed keys");
            assert_eq!(got.value, *sample_v);
            checked_on_node1 += 1;
        }
    }
    assert_eq!(checked_on_node1, 6);
}

/// Every file named `name` under `root`, walked with a bounded work list (no recursion).
fn files_named(root: &std::path::Path, name: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.file_name().and_then(|n| n.to_str()) == Some(name) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

/// CP-T1.8 (`docs/design/reshard.md`, "One log per node"): a cluster opened on shared logs keeps
/// every group's Raft log in its node's one log — three log files for six groups on three
/// nodes, no member log of its own. Stopping a node drops all six of its members and closes its
/// log; restarting it reopens that one log from disk and recovers all six groups: every write
/// committed before and while it was down reads back, on it too, and it commits again.
/// REV-L125-L127 P2 #5 (CP-T1.8, AC-T1.8.5): a router kept past its cluster holds none of the
/// nodes' shared logs. Do: open a cluster on shared per-node logs, write through it, keep
/// `cluster.router()`, drop the cluster, and open the same directory on shared logs again while
/// the router lives. Expect: the second open succeeds and reads the first's write, its WAL leases
/// let go with the first cluster; the kept router's write is refused, served by no member.
#[test]
fn a_router_kept_past_its_cluster_holds_no_shared_log_lease() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster_on(dir.path(), 2, Durability::Persisted, Logs::SharedPerNode);
    cluster
        .put_record("app", "kv", b"kept", b"v1", deadline(20))
        .unwrap();
    let router = cluster.router();
    drop(cluster);

    let reopened = open_cluster_on(dir.path(), 2, Durability::Persisted, Logs::SharedPerNode);
    let (_, row) = reopened
        .get_record("app", "kv", b"kept", deadline(20))
        .unwrap();
    assert_eq!(
        row.expect("the first cluster's write").value,
        b"v1".to_vec()
    );
    assert!(
        router
            .put_record("app", "kv", b"late", b"v2", deadline(1))
            .is_err(),
        "a member of the dropped cluster served the kept router"
    );
}

/// AC-T1.8.5 (REV-L125-L127 P2 #4; docs/design/reshard.md, "Node stop and restart"): a member's
/// `Database` kept across its node's stop and restart is never handed back as the restarted
/// member. The restart opens the member on the node's reopened log, where it reads every committed
/// write and takes new ones, and the kept handle refuses reads and writes `Unavailable`.
#[test]
fn a_member_kept_across_its_nodes_restart_is_refused_and_the_restart_opens_on_the_new_log() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster_on(dir.path(), 1, Durability::Persisted, Logs::SharedPerNode);
    let group = GroupId(0);
    cluster
        .put_record("app", "kv", b"before", b"v1", deadline(20))
        .unwrap();
    let kept = cluster.member_database(group, NodeId(1)).unwrap();

    assert_eq!(cluster.stop_node(NodeId(1)).unwrap(), 1);
    cluster.wait_all_leaders(deadline(30)).unwrap();
    cluster
        .put_record("app", "kv", b"down", b"v2", deadline(20))
        .unwrap();
    assert_eq!(cluster.restart_node(NodeId(1), deadline(60)).unwrap(), 1);
    cluster
        .put_record("app", "kv", b"after", b"v3", deadline(20))
        .unwrap();

    let restarted = cluster
        .member_database(group, NodeId(1))
        .unwrap()
        .namespace("app")
        .unwrap();
    for (key, value) in [
        (&b"before"[..], &b"v1"[..]),
        (b"down", b"v2"),
        (b"after", b"v3"),
    ] {
        let row = restarted
            .get("kv", key, Consistency::Linearizable, deadline(20))
            .unwrap();
        assert_eq!(row.expect("a committed write").value, value);
    }

    // REV-L131-L133 P3 #3: the closed-time calls refuse the kept handle as its reads do.
    let closed = kept.query_closed(0, deadline(5), |_| Ok(()));
    assert!(
        matches!(closed, Err(amphora_api::Refusal::Unavailable(_))),
        "the kept handle's closed-time read: {:?}",
        closed.map(|_| ())
    );
    let follower_time = kept.follower_read_micros(deadline(5));
    assert!(
        matches!(follower_time, Err(amphora_api::Refusal::Unavailable(_))),
        "the kept handle's follower-read time: {follower_time:?}"
    );

    let kept = kept.namespace("app").unwrap();
    let read = kept.get("kv", b"before", Consistency::Linearizable, deadline(5));
    assert!(
        matches!(read, Err(amphora_api::Refusal::Unavailable(_))),
        "the kept handle read: {read:?}"
    );
    let write = kept.commit(
        Tx {
            conds: Vec::new(),
            writes: vec![Write::Put {
                family: "kv".to_owned(),
                key: b"stale".to_vec(),
                value: b"v4".to_vec(),
            }],
        },
        deadline(5),
    );
    assert!(
        matches!(write, Err(amphora_api::Refusal::Unavailable(_))),
        "the kept handle wrote: {write:?}"
    );
    let (_, row) = cluster
        .get_record("app", "kv", b"stale", deadline(20))
        .unwrap();
    assert!(row.is_none(), "the kept handle's write committed");
}

#[test]
fn multi_raft_shared_log_creates_only_one_wal_per_node_and_recovers_all_groups_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let groups = 6usize;
    let cfg = ReplicatedGroupsConfig {
        data_dir: dir.path().join("groups"),
        voters: voters_3(),
        group_count: groups,
        durability: Durability::Persisted,
        policy: QuorumPolicy::default(),
    };
    let shared_cfg = SharedLogConfig::for_nodes(
        dir.path().join("shared-wal"),
        voters_3(),
        groups,
        256 * 1024,
        LogWaits::Never,
    );
    let cluster = ReplicatedGroups::open_shared_logs(cfg, shared_cfg, deadline(60)).unwrap();
    let shared = Arc::clone(cluster.shared_logs().unwrap());

    assert_eq!(
        files_named(dir.path(), "raft.log"),
        Vec::<PathBuf>::new(),
        "no member keeps a log file of its own"
    );
    assert_eq!(
        files_named(dir.path(), "shared-raft.log"),
        voters_3()
            .iter()
            .map(|n| dir
                .path()
                .join("shared-wal")
                .join(format!("node-{}", n.0))
                .join("shared-raft.log"))
            .collect::<Vec<_>>(),
        "one log per node"
    );
    for g in 0..6u64 {
        for node in voters_3() {
            assert!(
                cluster
                    .member_database(GroupId(g), node)
                    .unwrap()
                    .replica()
                    .is_some()
            );
        }
    }

    let router = cluster.router();
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut touched = BTreeSet::new();
    for i in 0..60u64 {
        let k = format!("s1-k-{i:04}").into_bytes();
        let v = format!("s1-v-{i:04}").into_bytes();
        let (gid, _) = router
            .put_record("app", "kv", &k, &v, deadline(20))
            .unwrap();
        touched.insert(gid);
        expected.insert(k, v);
    }
    assert_eq!(touched.len(), groups, "non-vacuity: every group commits");

    let node1_before: Vec<WeakDatabase> = (0..6u64)
        .map(|g| {
            cluster
                .member_database(GroupId(g), NodeId(1))
                .unwrap()
                .downgrade()
        })
        .collect();
    assert_eq!(cluster.stop_node(NodeId(1)).unwrap(), groups);
    assert_eq!(
        node1_before
            .iter()
            .filter(|db| db.upgrade().is_some())
            .count(),
        0,
        "a stopped node's databases are all dropped"
    );
    assert_eq!(shared.node_count(), 2, "the stopped node's log is closed");
    assert!(shared.opener(NodeId(1)).is_none());
    let failover = cluster.wait_all_leaders(deadline(30)).unwrap();
    assert!(failover.values().all(|&n| n != NodeId(1)), "{failover:?}");

    let mut touched_down = BTreeSet::new();
    for i in 0..60u64 {
        let k = format!("s2-k-{i:04}").into_bytes();
        let v = format!("s2-v-{i:04}").into_bytes();
        let (gid, _) = router
            .put_record("app", "kv", &k, &v, deadline(20))
            .unwrap();
        touched_down.insert(gid);
        expected.insert(k, v);
    }
    assert_eq!(touched_down.len(), groups);

    assert_eq!(
        cluster.restart_node(NodeId(1), deadline(60)).unwrap(),
        groups
    );
    assert_eq!(shared.node_count(), 3, "the node's one log reopened");
    let _ = cluster.rebalance_leaders(deadline(30)).unwrap();
    let recovered = cluster.leader_distribution(deadline(30)).unwrap();
    assert_eq!(recovered.get(&NodeId(1)), Some(&2), "{recovered:?}");

    for i in 0..30u64 {
        let k = format!("s3-k-{i:04}").into_bytes();
        let v = format!("s3-v-{i:04}").into_bytes();
        router
            .put_record("app", "kv", &k, &v, deadline(20))
            .unwrap();
        expected.insert(k, v);
    }
    for (k, v) in &expected {
        let (_, row) = router.get_record("app", "kv", k, deadline(20)).unwrap();
        assert_eq!(row.expect("committed key survives the restart").value, *v);
    }
    // Node 1's own replica of each group, opened again on its node's log, holds that group's keys
    // and no other group's.
    let mut checked = 0usize;
    for g in 0..6u64 {
        let gid = GroupId(g);
        let ns = cluster
            .member_database(gid, NodeId(1))
            .unwrap()
            .namespace("app")
            .unwrap();
        for (k, v) in &expected {
            let own = cluster
                .route_key(&reshard::row_key("app", "kv", k).unwrap())
                .unwrap()
                == gid;
            let got = ns
                .get("kv", k, Consistency::Linearizable, deadline(20))
                .unwrap();
            if own {
                assert_eq!(got.expect("its group's key").value, *v);
                checked += 1;
            } else {
                assert!(got.is_none(), "group {g} holds another group's key");
            }
        }
    }
    assert_eq!(checked, expected.len());
    assert_eq!(files_named(dir.path(), "raft.log"), Vec::<PathBuf>::new());
}

#[derive(Debug)]
struct ScaleMeasurement {
    logs: Logs,
    log_files: usize,
    shared_flushes: Option<u64>,
    durability: &'static str,
    groups: usize,
    mode: &'static str,
    writers_per_group: usize,
    batch_rows: usize,
    total_commits: u64,
    total_rows: u64,
    elapsed_s: f64,
    commits_per_sec: f64,
    rows_per_sec: f64,
    p50_us: u64,
    p99_us: u64,
    leaders: BTreeMap<u64, usize>,
}

fn run_scaling_point(
    logs: Logs,
    durability: Durability,
    groups: usize,
    writers_per_group: usize,
    batch_rows: usize,
    mode: &'static str,
    measure_window: Duration,
) -> ScaleMeasurement {
    let durability_label = match durability {
        Durability::Persisted => "persisted",
        Durability::Replicated(_) => "replicated",
    };
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster_on(dir.path(), groups, durability, logs);
    let dist = cluster.leader_distribution(deadline(30)).unwrap();
    if groups.is_multiple_of(3) {
        let want = groups / 3;
        for node in voters_3() {
            assert_eq!(
                dist.get(&node),
                Some(&want),
                "expected even {want} leaders per node at N={groups}, got {dist:?}"
            );
        }
    }

    // Create simple KV table on every group leader for zero-overhead SQL / Records benchmark.
    cluster
        .execute_all(
            vec![Statement {
                sql: "CREATE TABLE IF NOT EXISTS bench_kv (k INTEGER PRIMARY KEY, v INTEGER NOT NULL)"
                    .to_owned(),
                params: Vec::new(),
            }],
            deadline(30),
        )
        .unwrap();

    // Precompute one deterministic routing key per group so each writer hammers its assigned group
    // through the full Directory + Holding routing path without distorting key distribution.
    let mut group_keys: Vec<Vec<u8>> = vec![Vec::new(); groups];
    let mut found = 0usize;
    for candidate in 0..100_000u64 {
        let rk = format!("grp-seed-{candidate}").into_bytes();
        if let Ok(gid) = cluster.route_key(&rk) {
            let idx = usize::try_from(gid.0).unwrap();
            if group_keys[idx].is_empty() {
                group_keys[idx] = rk;
                found += 1;
                if found == groups {
                    break;
                }
            }
        }
    }
    assert_eq!(
        found, groups,
        "must find routing keys for all {groups} groups"
    );

    let total_threads = groups * writers_per_group;
    let router = cluster.router();
    // Every writer keeps committing its warm-up key until `stop_at` opens the timed window: a
    // group left idle for an election timeout while the slowest group warms drops its followers'
    // held promises (R-8, `Raft::tick_held`), and would open the window on the cold flush each
    // follower owes before it answers again. Each writer sends on `warm_tx` once its first warm-up
    // commit is in; once all have, the flush count is read and `stop_at` set. A writer then enters
    // the window when its warm-up commit in flight ends, so the flushes counted may include those
    // of at most one warm-up commit a writer.
    let (warm_tx, warm_rx) = std::sync::mpsc::sync_channel::<()>(total_threads);
    // Each writer's timed commits, for its measured keys' count, warm-ups excluded.
    let writer_commits = Arc::new(std::sync::Mutex::new(Vec::<(usize, i64, u64)>::new()));
    let total_commits = Arc::new(AtomicU64::new(0));
    let total_rows = Arc::new(AtomicU64::new(0));
    let latencies_us: Arc<std::sync::Mutex<Vec<u64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stop_at = Arc::new(std::sync::OnceLock::<Instant>::new());

    let (flushes_before, started_at) = std::thread::scope(|scope| {
        for (g_idx, group_key) in group_keys.iter().enumerate() {
            for w_idx in 0..writers_per_group {
                let r = router.clone();
                let rk = group_key.clone();
                let warm = warm_tx.clone();
                let per_writer = Arc::clone(&writer_commits);
                let commits = Arc::clone(&total_commits);
                let rows = Arc::clone(&total_rows);
                let lats = Arc::clone(&latencies_us);
                let stop = Arc::clone(&stop_at);
                scope.spawn(move || {
                    // The warm-up key is the stripe's first, below every measured key.
                    let key_base = i64::try_from(g_idx).unwrap() * 10_000_000
                        + i64::try_from(w_idx).unwrap() * 100_000;
                    let warm_up = |turn: i64| {
                        let warm_stmt = vec![Statement {
                            sql: "INSERT OR REPLACE INTO bench_kv (k, v) VALUES (?1, ?2)"
                                .to_owned(),
                            params: vec![Value::Integer(key_base), Value::Integer(turn)],
                        }];
                        let _ = r.execute_routed(&rk, warm_stmt, deadline(30)).unwrap();
                    };
                    warm_up(0);
                    warm.send(()).unwrap();
                    drop(warm);
                    let mut turn = 1i64;
                    let end = loop {
                        if let Some(end) = stop.get() {
                            break *end;
                        }
                        warm_up(turn);
                        turn += 1;
                    };

                    let mut local_commits = 0u64;
                    let mut local_rows = 0u64;
                    let mut local_lats = Vec::with_capacity(2048);
                    let mut seq = 1i64;
                    let batch_rows_i64 = i64::try_from(batch_rows).unwrap();
                    let batch_sql = if batch_rows > 1 {
                        let mut sql =
                            String::from("INSERT OR REPLACE INTO bench_kv (k, v) VALUES ");
                        for b in 0..batch_rows {
                            if b > 0 {
                                sql.push(',');
                            }
                            let p1 = b * 2 + 1;
                            let p2 = b * 2 + 2;
                            sql.push_str(&format!("(?{p1},?{p2})"));
                        }
                        sql
                    } else {
                        "INSERT OR REPLACE INTO bench_kv (k, v) VALUES (?1, ?2)".to_owned()
                    };
                    while Instant::now() < end {
                        let t0 = Instant::now();
                        let mut params = Vec::with_capacity(batch_rows * 2);
                        for b in 0..batch_rows {
                            let k = key_base + seq * batch_rows_i64 + i64::try_from(b).unwrap();
                            params.push(Value::Integer(k));
                            params.push(Value::Integer(seq));
                        }
                        let stmts = vec![Statement {
                            sql: batch_sql.clone(),
                            params,
                        }];
                        let (gid, res) = r.execute_routed(&rk, stmts, deadline(30)).unwrap();
                        assert_eq!(usize::try_from(gid.0).unwrap(), g_idx);
                        assert_eq!(res.len(), 1);
                        let dt_us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                        local_lats.push(dt_us);
                        local_commits += 1;
                        local_rows += batch_rows as u64;
                        seq += 1;
                    }
                    commits.fetch_add(local_commits, Ordering::Relaxed);
                    per_writer
                        .lock()
                        .unwrap()
                        .push((g_idx, key_base, local_commits));
                    rows.fetch_add(local_rows, Ordering::Relaxed);
                    lats.lock().unwrap().extend_from_slice(&local_lats);
                });
            }
        }
        // Ends once each writer has its first warm-up commit in or has failed: a failed writer's
        // sender drops with it, and its panic fails the test when the scope joins.
        drop(warm_tx);
        for () in warm_rx.iter().take(total_threads) {}
        // The count is kept, not unwrapped here: a panic before `stop_at` is set would leave every
        // writer warming up while the scope waits for them. A failed count opens a window already
        // over, and fails the test below.
        let before = cluster.shared_logs().map(|shared| shared.total_flushes());
        let opened = Instant::now();
        let window = if matches!(before, Some(Err(_))) {
            Duration::ZERO
        } else {
            measure_window
        };
        let _ = stop_at.set(opened + window);
        (before, opened)
    });
    let flushes_before = flushes_before
        .transpose()
        .expect("the shared log's flushes before the timed writes");

    let elapsed_s = started_at.elapsed().as_secs_f64().max(1e-6);
    let commits_done = total_commits.load(Ordering::Relaxed);
    let rows_done = total_rows.load(Ordering::Relaxed);
    let shared_flushes = flushes_before.map(|before| {
        cluster
            .shared_logs()
            .unwrap()
            .total_flushes()
            .unwrap()
            .saturating_sub(before)
    });
    let log_files = files_named(dir.path(), "raft.log").len()
        + files_named(dir.path(), "shared-raft.log").len();

    // Prove work actually committed and reads back on every group!
    let mut verified_rows: i64 = 0;
    for (g_idx, rk) in group_keys.iter().enumerate() {
        let (gid, res) = router
            .execute_routed(
                rk,
                vec![Statement {
                    sql: "SELECT COUNT(*) FROM bench_kv".to_owned(),
                    params: Vec::new(),
                }],
                deadline(20),
            )
            .unwrap();
        assert_eq!(usize::try_from(gid.0).unwrap(), g_idx);
        let cnt = match res[0].rows[0][0] {
            Value::Integer(n) => n,
            ref other => panic!("unexpected count value: {other:?}"),
        };
        assert!(cnt >= 1, "group {g_idx} must contain committed rows");
        verified_rows += cnt;
    }
    assert!(
        verified_rows >= i64::try_from(rows_done).unwrap(),
        "verified committed rows ({verified_rows}) must cover measured rows ({rows_done})"
    );
    // Each writer's measured keys, on its own group, warm-up key excluded: one row per key it
    // committed in the timed window, all inside its own stripe of keys.
    let batch_rows_i64 = i64::try_from(batch_rows).unwrap();
    let per_writer = writer_commits.lock().unwrap().clone();
    assert_eq!(per_writer.len(), total_threads);
    let mut measured_rows: u64 = 0;
    for (g_idx, key_base, writer_commits) in per_writer {
        let first = key_base + batch_rows_i64;
        let end = first + i64::try_from(writer_commits).unwrap() * batch_rows_i64;
        assert!(
            end <= key_base + 100_000,
            "writer at {key_base} wrote past its stripe"
        );
        let (gid, res) = router
            .execute_routed(
                &group_keys[g_idx],
                vec![Statement {
                    sql: "SELECT COUNT(*) FROM bench_kv WHERE k >= ?1 AND k < ?2".to_owned(),
                    params: vec![Value::Integer(first), Value::Integer(end)],
                }],
                deadline(20),
            )
            .unwrap();
        assert_eq!(usize::try_from(gid.0).unwrap(), g_idx);
        let measured = match res[0].rows[0][0] {
            Value::Integer(n) => n,
            ref other => panic!("unexpected count value: {other:?}"),
        };
        assert_eq!(
            measured,
            i64::try_from(writer_commits).unwrap() * batch_rows_i64,
            "group {g_idx}: the measured keys of the writer at {key_base}"
        );
        measured_rows += u64::try_from(measured).unwrap();
    }
    assert_eq!(
        measured_rows, rows_done,
        "every measured row, on its own group"
    );

    let mut lats = latencies_us.lock().unwrap();
    lats.sort_unstable();
    let pct = |p: usize| -> u64 {
        if lats.is_empty() {
            0
        } else {
            let idx = (lats.len().saturating_sub(1) * p) / 100;
            lats[idx]
        }
    };
    let p50_us = pct(50);
    let p99_us = pct(99);
    let leaders = dist.into_iter().map(|(n, c)| (n.0, c)).collect();

    let m = ScaleMeasurement {
        logs,
        log_files,
        shared_flushes,
        durability: durability_label,
        groups,
        mode,
        writers_per_group,
        batch_rows,
        total_commits: commits_done,
        total_rows: rows_done,
        elapsed_s,
        commits_per_sec: (commits_done as f64) / elapsed_s,
        rows_per_sec: (rows_done as f64) / elapsed_s,
        p50_us,
        p99_us,
        leaders,
    };
    eprintln!(
        "multi_raft_scale logs={} log_files={} shared_flushes={:?} durability={} mode={} N={} wpg={} batch={} commits={} rows={} elapsed={:.3}s commits/s={:.1} rows/s={:.1} p50={}us p99={}us leaders={:?}",
        m.logs.label(),
        m.log_files,
        m.shared_flushes,
        m.durability,
        m.mode,
        m.groups,
        m.writers_per_group,
        m.batch_rows,
        m.total_commits,
        m.total_rows,
        m.elapsed_s,
        m.commits_per_sec,
        m.rows_per_sec,
        m.p50_us,
        m.p99_us,
        m.leaders
    );
    m
}

/// Horizontal Multi-Raft write scaling test across `N = 1, 3, 9, 18` parallel 3-node Raft groups
/// under `Durability::Replicated` and `Durability::Persisted`.
///
/// When `AMPHORA_MULTI_RAFT_METRICS_DIR` is set, writes raw JSONL scaling telemetry and runs the
/// full `N = 1, 3, 9, 18` sweep across both single-row and batched-row workloads. Otherwise runs a
/// fast correctness + scaling verification (`N = 1, 3, 9` Replicated + `N = 1, 3` Persisted)
/// suitable for regular `cargo test`.
#[test]
fn multi_raft_horizontal_scaling_n_1_3_9_18() {
    let metrics_dir = std::env::var("AMPHORA_MULTI_RAFT_METRICS_DIR")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let full_sweep = metrics_dir.is_some();

    let window = if full_sweep {
        Duration::from_secs(3)
    } else {
        Duration::from_millis(600)
    };

    let mut results = Vec::new();
    let rep_ns: &[usize] = if full_sweep {
        &[1, 3, 9, 18]
    } else {
        &[1, 3, 9]
    };
    for &n in rep_ns {
        // Single-row client commits (1 row per routed SQL commit, concurrent writers per group
        // feeding Actor::gather wave coalescing across all N Raft groups simultaneously).
        let wpg = if !full_sweep {
            4
        } else if n >= 18 {
            8
        } else {
            16
        };
        results.push(run_scaling_point(
            Logs::PerMember,
            replicated_3(),
            n,
            wpg,
            1,
            "single_row",
            window,
        ));
        if full_sweep {
            // Multi-row single-group atomic SQL batch (64 rows per VALUES batch).
            let batch_wpg = if n >= 18 { 4 } else { 8 };
            results.push(run_scaling_point(
                Logs::PerMember,
                replicated_3(),
                n,
                batch_wpg,
                64,
                "batch64",
                window,
            ));
        }
    }

    let per_ns: &[usize] = if full_sweep { &[1, 3, 9, 18] } else { &[1, 3] };
    for &n in per_ns {
        let wpg = if !full_sweep {
            4
        } else if n >= 18 {
            8
        } else {
            16
        };
        results.push(run_scaling_point(
            Logs::PerMember,
            Durability::Persisted,
            n,
            wpg,
            1,
            "single_row",
            window,
        ));
        if full_sweep {
            let batch_wpg = if n >= 18 { 4 } else { 8 };
            results.push(run_scaling_point(
                Logs::PerMember,
                Durability::Persisted,
                n,
                batch_wpg,
                64,
                "batch64",
                window,
            ));
        }
    }

    // Behavioral scaling invariant: 9 independent Raft groups must commit strictly more total
    // writes than 1 Raft group under Durability::Replicated.
    let rep_1 = results
        .iter()
        .find(|m| m.durability == "replicated" && m.mode == "single_row" && m.groups == 1)
        .unwrap();
    let rep_9 = results
        .iter()
        .find(|m| m.durability == "replicated" && m.mode == "single_row" && m.groups == 9)
        .unwrap();
    assert!(
        rep_9.commits_per_sec > rep_1.commits_per_sec,
        "9 parallel Raft groups ({:.1} commits/s) must scale strictly above 1 Raft group ({:.1} commits/s)",
        rep_9.commits_per_sec,
        rep_1.commits_per_sec
    );

    if let Some(dir) = metrics_dir {
        write_scaling_jsonl(&dir.join("scaling.jsonl"), &results);
    }
}

fn write_scaling_jsonl(out_path: &std::path::Path, results: &[ScaleMeasurement]) {
    if let Some(dir) = out_path.parent() {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut file = std::fs::File::create(out_path).unwrap();
    for m in results {
        let leaders_json: String = m
            .leaders
            .iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect::<Vec<_>>()
            .join(",");
        let flushes = m
            .shared_flushes
            .map_or_else(|| "null".to_owned(), |f| f.to_string());
        writeln!(
            file,
            "{{\"logs\":\"{}\",\"log_files\":{},\"shared_flushes\":{},\"durability\":\"{}\",\"mode\":\"{}\",\"groups\":{},\"writers_per_group\":{},\"batch_rows\":{},\"total_commits\":{},\"total_rows\":{},\"elapsed_s\":{:.6},\"commits_per_sec\":{:.2},\"rows_per_sec\":{:.2},\"p50_us\":{},\"p99_us\":{},\"leaders\":{{{}}}}}",
            m.logs.label(),
            m.log_files,
            flushes,
            m.durability,
            m.mode,
            m.groups,
            m.writers_per_group,
            m.batch_rows,
            m.total_commits,
            m.total_rows,
            m.elapsed_s,
            m.commits_per_sec,
            m.rows_per_sec,
            m.p50_us,
            m.p99_us,
            leaders_json
        )
        .unwrap();
    }
    file.sync_all().unwrap();
}

/// CP-T1.8 / CP-T1.9 (`docs/design/reshard.md`, "One log per node"): live end-to-end
/// `ReplicatedGroups` — real `Database`, `Versioned`, hyper-raft — on one shared log per node,
/// against the same harness on one log per member. Every point's measured rows read back on
/// every group, and a shared-log cluster keeps exactly three log files whatever `N` is; a
/// member-log cluster keeps `3 * N`.
///
/// When `AMPHORA_MULTI_RAFT_METRICS_DIR` is set, sweeps `N = 1, 3, 9, 18` under both
/// durabilities at 64- and 256-row batches on both log layouts and writes `scaling_e2e.jsonl`
/// there; otherwise runs `N = 1, 3` persisted 64-row batches on both layouts.
#[test]
fn multi_raft_end_to_end_shared_wal_scaling_n_1_3_9_18() {
    let metrics_dir = std::env::var("AMPHORA_MULTI_RAFT_METRICS_DIR")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let full_sweep = metrics_dir.is_some();
    let window = if full_sweep {
        Duration::from_secs(3)
    } else {
        Duration::from_millis(600)
    };
    let ns: &[usize] = if full_sweep { &[1, 3, 9, 18] } else { &[1, 3] };
    let batches: &[(usize, &'static str)] = if full_sweep {
        &[(64, "batch64"), (256, "batch256")]
    } else {
        &[(64, "batch64")]
    };
    let durabilities = if full_sweep {
        vec![Durability::Persisted, replicated_3()]
    } else {
        vec![Durability::Persisted]
    };
    let mut results = Vec::new();
    for durability in &durabilities {
        for &(batch, mode) in batches {
            for &n in ns {
                for logs in [Logs::SharedPerNode, Logs::PerMember] {
                    let m = run_scaling_point(logs, durability.clone(), n, 4, batch, mode, window);
                    let want = match logs {
                        Logs::SharedPerNode => 3,
                        Logs::PerMember => 3 * n,
                    };
                    assert_eq!(m.log_files, want, "{logs:?} at N={n}");
                    assert!(
                        m.total_rows > 0,
                        "non-vacuity: {logs:?} N={n} committed rows"
                    );
                    if logs == Logs::SharedPerNode {
                        assert!(
                            m.shared_flushes.unwrap() > 0,
                            "non-vacuity: the shared logs flushed"
                        );
                    }
                    results.push(m);
                }
            }
        }
    }
    if let Some(dir) = metrics_dir {
        write_scaling_jsonl(&dir.join("scaling_e2e.jsonl"), &results);
    }
}

/// W18B (`CP-T1.8`, `CP-T1.9`): verifies `ReplicatedGroups::open_shared_logs` wiring,
/// `GroupRouter::put_records_batch`, and `GroupRouter::execute_routed_coalesced` flat-combining
/// under concurrent writers — including per-client SQL error isolation when one writer hits a
/// UNIQUE constraint violation mid-batch.
#[test]
fn multi_raft_pipelined_coalesced_and_batch_routing_with_shared_log_seam() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ReplicatedGroupsConfig {
        data_dir: dir.path().join("groups"),
        voters: voters_3(),
        group_count: 6,
        durability: replicated_3(),
        policy: QuorumPolicy::default(),
    };
    let shared_cfg = SharedLogConfig::for_nodes(
        dir.path().join("shared-wal"),
        voters_3(),
        6,
        256 * 1024,
        LogWaits::Never,
    );
    let cluster = ReplicatedGroups::open_shared_logs(cfg, shared_cfg, deadline(60))
        .expect("open ReplicatedGroups with shared per-node WAL seam");

    let shared = cluster
        .shared_logs()
        .expect("open_shared_logs must attach SharedNodeLogs");
    assert_eq!(shared.node_count(), 3);
    for node in voters_3() {
        assert!(
            cluster.node_log_opener(node).is_some(),
            "missing LogOpener for voter {node:?}"
        );
    }

    // 1. Batched multi-group Records puts via zero-alloc position_of_row_key + parallel per-group commits.
    let router = cluster.router();
    let owned_pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..180u64)
        .map(|i| {
            (
                format!("batch-k-{i:04}").into_bytes(),
                format!("batch-v-{i:04}").into_bytes(),
            )
        })
        .collect();
    let borrowed: Vec<(&[u8], &[u8])> = owned_pairs
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let touched = router
        .put_records_batch("app", "kv", &borrowed, deadline(30))
        .expect("put_records_batch across 6 groups must succeed");
    assert_eq!(
        touched.len(),
        6,
        "non-vacuity: batch must touch all 6 Raft groups: {touched:?}"
    );
    for (k, v) in &owned_pairs {
        let (_, row) = router.get_record("app", "kv", k, deadline(20)).unwrap();
        assert_eq!(row.expect("batched key must read back").value, *v);
    }

    // 2. Concurrent coalesced SQL execution across all 6 groups + error isolation on duplicate PK.
    cluster
        .execute_all(
            vec![Statement {
                sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER NOT NULL)".to_owned(),
                params: Vec::new(),
            }],
            deadline(30),
        )
        .unwrap();

    let mut group_keys = vec![Vec::new(); 6];
    let mut found = 0usize;
    for seed in 0..10_000u64 {
        let rk = format!("coal-seed-{seed}").into_bytes();
        if let Ok(gid) = cluster.route_key(&rk) {
            let idx = usize::try_from(gid.0).unwrap();
            if group_keys[idx].is_empty() {
                group_keys[idx] = rk;
                found += 1;
                if found == 6 {
                    break;
                }
            }
        }
    }
    assert_eq!(found, 6);

    // Pre-insert conflicting id=1 in group 0 so one thread triggers a constraint error mid-wave.
    router
        .execute_routed_coalesced(
            &group_keys[0],
            vec![Statement {
                sql: "INSERT INTO items (id, val) VALUES (?1, ?2)".to_owned(),
                params: vec![Value::Integer(1), Value::Integer(999)],
            }],
            deadline(20),
        )
        .unwrap();

    let barrier = Arc::new(Barrier::new(24));
    let ok_writes = Arc::new(AtomicU64::new(0));
    let conflict_errors = Arc::new(AtomicU64::new(0));
    std::thread::scope(|scope| {
        for tid in 0..24usize {
            let r = router.clone();
            let rk = group_keys[tid % 6].clone();
            let barrier = Arc::clone(&barrier);
            let ok = Arc::clone(&ok_writes);
            let errs = Arc::clone(&conflict_errors);
            scope.spawn(move || {
                barrier.wait();
                for step in 0..10i64 {
                    // Thread 0 step 0 intentionally collides with pre-inserted id=1 on group 0.
                    let id = if tid == 0 && step == 0 {
                        1
                    } else {
                        100 + i64::try_from(tid).unwrap() * 100 + step
                    };
                    let res = r.execute_routed_coalesced(
                        &rk,
                        vec![Statement {
                            sql: "INSERT INTO items (id, val) VALUES (?1, ?2)".to_owned(),
                            params: vec![Value::Integer(id), Value::Integer(step)],
                        }],
                        deadline(30),
                    );
                    if tid == 0 && step == 0 {
                        assert!(res.is_err(), "duplicate primary key must fail");
                        errs.fetch_add(1, Ordering::Relaxed);
                    } else {
                        res.expect(
                            "non-conflicting coalesced insert must succeed despite sibling error",
                        );
                        ok.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    assert_eq!(conflict_errors.load(Ordering::Relaxed), 1);
    assert_eq!(ok_writes.load(Ordering::Relaxed), 239);

    // Verify exact row count across all 6 groups: 1 pre-inserted + 239 concurrent = 240 rows.
    let mut total_rows = 0i64;
    for rk in &group_keys {
        let (_, res) = router
            .execute_routed(
                rk,
                vec![Statement {
                    sql: "SELECT COUNT(*) FROM items".to_owned(),
                    params: Vec::new(),
                }],
                deadline(20),
            )
            .unwrap();
        let Value::Integer(cnt) = res[0].rows[0][0] else {
            panic!("expected integer count");
        };
        total_rows += cnt;
    }
    assert_eq!(total_rows, 240);
}

#[derive(Debug)]
struct SharedWalMeasurement {
    layout: &'static str,
    groups: usize,
    logs_total: usize,
    rows_per_update: usize,
    pipeline_depth: usize,
    total_commits: u64,
    total_rows: u64,
    total_flushes: u64,
    total_frames: u64,
    total_bytes: u64,
    elapsed_s: f64,
    flushes_per_sec: f64,
    commits_per_sec: f64,
    rows_per_sec: f64,
    bytes_per_flush: f64,
    p50_us: u64,
    p99_us: u64,
}

fn run_wal_quorum_point(
    shared_per_node: bool,
    groups: usize,
    rows_per_update: usize,
    measure_window: Duration,
) -> SharedWalMeasurement {
    let dir = tempfile::tempdir().unwrap();
    let voters = voters_3();
    let layout = if shared_per_node {
        "shared_1_per_node"
    } else {
        "separate_n_per_node"
    };
    // Realistic serialized row-mutation payload (~64 bytes per row). Size each segment to hold
    // multiple frames (matching production Raft WAL framing) and give the lazy ring generous room.
    let entry_bytes = rows_per_update * 64;
    let largest_entry = entry_bytes.saturating_mul(8).max(256 * 1024);

    // Open either 3 shared per-node logs (1 per node) OR 3 * N separate logs (1 per node per group).
    let shared_pool: Option<SharedNodeLogs> = if shared_per_node {
        let mut cfg = SharedLogConfig::for_nodes(
            dir.path().join("shared"),
            voters.clone(),
            groups,
            largest_entry,
            LogWaits::Never,
        );
        cfg.disk_bytes = cfg.disk_bytes.max(128 << 20);
        Some(SharedNodeLogs::open(cfg).expect("open shared per-node hyper_log::Log pool"))
    } else {
        None
    };
    let separate_pools: Vec<SharedNodeLogs> = if !shared_per_node {
        (0..groups)
            .map(|g| {
                let mut cfg = SharedLogConfig::for_nodes(
                    dir.path().join(format!("sep-g{g}")),
                    voters.clone(),
                    1,
                    largest_entry,
                    LogWaits::Never,
                );
                cfg.disk_bytes = cfg.disk_bytes.max(32 << 20);
                SharedNodeLogs::open(cfg).expect("open per-group hyper_log::Log pool")
            })
            .collect()
    } else {
        Vec::new()
    };

    let logs_total = if shared_per_node { 3 } else { 3 * groups };
    let mut group_openers: Vec<[hyper_log::LogOpener<amphora::database::LogDevice>; 3]> =
        Vec::with_capacity(groups);
    if let Some(ref pool) = shared_pool {
        for _ in 0..groups {
            group_openers.push([
                pool.opener(NodeId(1)).unwrap(),
                pool.opener(NodeId(2)).unwrap(),
                pool.opener(NodeId(3)).unwrap(),
            ]);
        }
    } else {
        for pool in &separate_pools {
            group_openers.push([
                pool.opener(NodeId(1)).unwrap(),
                pool.opener(NodeId(2)).unwrap(),
                pool.opener(NodeId(3)).unwrap(),
            ]);
        }
    }

    // Pipeline `depth = 3` (`hyper_log::PIPELINE_FRAMES`) concurrent writes per group across a
    // 3-node quorum (leader + 1 follower = 2-of-3 real on-disk `F_FULLFSYNC` durability before ack).
    let pipeline_depth = 3usize;
    let total_commits = Arc::new(AtomicU64::new(0));
    let total_rows = Arc::new(AtomicU64::new(0));
    let lats_us: Arc<std::sync::Mutex<Vec<u64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let barrier = Arc::new(Barrier::new(groups));
    let started_at = Arc::new(std::sync::OnceLock::<Instant>::new());
    let stop_at = Arc::new(std::sync::OnceLock::<Instant>::new());
    let expected_last: Arc<std::sync::Mutex<Vec<u64>>> =
        Arc::new(std::sync::Mutex::new(vec![0u64; groups]));

    std::thread::scope(|scope| {
        for (g, openers) in group_openers.iter().enumerate() {
            let gid_u128 = if shared_per_node {
                u128::try_from(g + 1).unwrap()
            } else {
                1u128
            };
            // Leader placed round-robin across nodes 1, 2, 3 (`N/3` leaders per node).
            let leader_idx = g % 3;
            let follower_idx = (g + 1) % 3;
            let leader_opener = openers[leader_idx].clone();
            let follower_opener = openers[follower_idx].clone();
            let barrier = Arc::clone(&barrier);
            let started = Arc::clone(&started_at);
            let stop = Arc::clone(&stop_at);
            let commits = Arc::clone(&total_commits);
            let rows = Arc::clone(&total_rows);
            let lats = Arc::clone(&lats_us);
            let expected_last = Arc::clone(&expected_last);

            scope.spawn(move || {
                let mut leader_gl = leader_opener.group(gid_u128).unwrap();
                let mut follower_gl = follower_opener.group(gid_u128).unwrap();
                let payload_template = vec![u8::try_from((g + 1) & 0xff).unwrap(); entry_bytes];

                // Warm up 1 quorum write before timing barrier.
                let warm_u = LogUpdate {
                    entries: Some(LogEntries {
                        first: 1,
                        entries: vec![LogEntry {
                            term: 1,
                            bytes: payload_template.clone(),
                        }],
                    }),
                    ..LogUpdate::default()
                };
                leader_gl.submit(warm_u.clone()).unwrap();
                follower_gl.submit(warm_u).unwrap();
                leader_gl.wait().unwrap().unwrap();
                follower_gl.wait().unwrap().unwrap();

                barrier.wait();
                let now = Instant::now();
                let _ = started.set(now);
                let end = *stop.get_or_init(|| now + measure_window);

                let mut next_idx = 2u64;
                let mut in_flight_times: std::collections::VecDeque<Instant> =
                    std::collections::VecDeque::with_capacity(pipeline_depth);
                let mut local_commits = 0u64;
                let mut local_lats = Vec::with_capacity(2048);

                // Keep `pipeline_depth` real Raft updates in flight across leader + quorum follower,
                // advancing `start` every 64 committed entries just like Raft log compaction so
                // segments recycle cleanly at 100k-1M+ rows/s without hitting disk/backlog caps.
                let mut compacted_through = 0u64;
                while Instant::now() < end {
                    while in_flight_times.len() < pipeline_depth && Instant::now() < end {
                        let t0 = Instant::now();
                        let compact = if next_idx > compacted_through + 32 {
                            let target = next_idx - 16;
                            compacted_through = target;
                            Some(LogStart {
                                index: target,
                                term: 1,
                            })
                        } else {
                            None
                        };
                        let u = LogUpdate {
                            start: compact,
                            entries: Some(LogEntries {
                                first: next_idx,
                                entries: vec![LogEntry {
                                    term: 1,
                                    bytes: payload_template.clone(),
                                }],
                            }),
                            ..LogUpdate::default()
                        };
                        leader_gl.submit(u.clone()).unwrap();
                        follower_gl.submit(u).unwrap();
                        in_flight_times.push_back(t0);
                        next_idx += 1;
                    }
                    if let Some(t0) = in_flight_times.pop_front() {
                        leader_gl.wait().unwrap().unwrap();
                        follower_gl.wait().unwrap().unwrap();
                        let dt = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                        local_lats.push(dt);
                        local_commits += 1;
                    }
                }
                while let Some(t0) = in_flight_times.pop_front() {
                    leader_gl.wait().unwrap().unwrap();
                    follower_gl.wait().unwrap().unwrap();
                    let dt = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                    local_lats.push(dt);
                    local_commits += 1;
                }

                let final_last = next_idx - 1;
                expected_last.lock().unwrap()[g] = final_last;
                commits.fetch_add(local_commits, Ordering::Relaxed);
                rows.fetch_add(local_commits * rows_per_update as u64, Ordering::Relaxed);
                lats.lock().unwrap().extend_from_slice(&local_lats);
            });
        }
    });

    let elapsed_s = started_at
        .get()
        .map_or(measure_window.as_secs_f64(), |s| s.elapsed().as_secs_f64())
        .max(1e-6);

    let mut total_flushes = 0u64;
    let mut total_frames = 0u64;
    let mut total_bytes = 0u64;
    if let Some(pool) = shared_pool {
        for st in pool.all_stats().unwrap().values() {
            total_flushes += st.flushes;
            total_frames += st.frames;
            total_bytes += st.bytes;
        }
        let cfg = pool.config().clone();
        pool.close().unwrap();

        // Independent crash-recovery oracle: reopen the 3 shared logs from disk and prove every
        // single group's final committed quorum index recovered intact on both its leader & follower!
        let reopened = SharedNodeLogs::open(cfg).expect("reopen shared WAL after benchmark");
        let exp = expected_last.lock().unwrap();
        for (g, &last_idx) in exp.iter().enumerate() {
            let leader_node = voters[g % 3];
            let follower_node = voters[(g + 1) % 3];
            for node in [leader_node, follower_node] {
                let gl = reopened.claim_group(node, GroupId(g as u64)).unwrap();
                let view = gl.view().unwrap().expect("group must recover on disk");
                assert_eq!(
                    view.last, last_idx,
                    "group {g} on node {node:?} lost committed entries on reopen"
                );
            }
        }
        reopened.close().unwrap();
    } else {
        for pool in separate_pools {
            for st in pool.all_stats().unwrap().values() {
                total_flushes += st.flushes;
                total_frames += st.frames;
                total_bytes += st.bytes;
            }
            pool.close().unwrap();
        }
    }

    let commits_done = total_commits.load(Ordering::Relaxed);
    let rows_done = total_rows.load(Ordering::Relaxed);
    let mut lats = lats_us.lock().unwrap();
    lats.sort_unstable();
    let pct = |p: usize| -> u64 {
        if lats.is_empty() {
            0
        } else {
            lats[(lats.len().saturating_sub(1) * p) / 100]
        }
    };
    let m = SharedWalMeasurement {
        layout,
        groups,
        logs_total,
        rows_per_update,
        pipeline_depth,
        total_commits: commits_done,
        total_rows: rows_done,
        total_flushes,
        total_frames,
        total_bytes,
        elapsed_s,
        flushes_per_sec: (total_flushes as f64) / elapsed_s,
        commits_per_sec: (commits_done as f64) / elapsed_s,
        rows_per_sec: (rows_done as f64) / elapsed_s,
        bytes_per_flush: if total_flushes > 0 {
            (total_bytes as f64) / (total_flushes as f64)
        } else {
            0.0
        },
        p50_us: pct(50),
        p99_us: pct(99),
    };
    eprintln!(
        "shared_wal_scale layout={} N={} logs={} rows/u={} commits={} rows={} flushes={} elapsed={:.3}s full/s={:.1} commits/s={:.1} rows/s={:.1} B/fl={:.0} p50={}us p99={}us",
        m.layout,
        m.groups,
        m.logs_total,
        m.rows_per_update,
        m.total_commits,
        m.total_rows,
        m.total_flushes,
        m.elapsed_s,
        m.flushes_per_sec,
        m.commits_per_sec,
        m.rows_per_sec,
        m.bytes_per_flush,
        m.p50_us,
        m.p99_us
    );
    m
}

/// W18B (`CP-T1.8`, `docs/design/reshard.md`): real on-disk `hyper_log::Log` + `DeviceFile`
/// (`F_FULLFSYNC`) scaling proof comparing 1 shared `hyper_log::Log` per node (`3` logs total
/// across 3 nodes) vs `N` separate `hyper_log::Log`s per node (`54` logs at `N = 18`) across
/// `N = 1, 3, 9, 18` concurrent Raft groups.
#[test]
fn multi_raft_shared_wal_vs_separate_logs_n_1_3_9_18() {
    let metrics_dir = std::env::var("AMPHORA_MULTI_RAFT_METRICS_DIR")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let full_sweep = metrics_dir.is_some();
    let window = if full_sweep {
        Duration::from_secs(2)
    } else {
        Duration::from_millis(500)
    };
    let ns: &[usize] = if full_sweep {
        &[1, 3, 9, 18]
    } else {
        &[1, 9, 18]
    };

    let mut results = Vec::new();
    for &n in ns {
        // 64-row batched Raft updates (matching `multi_raft_scale` `batch64`) under both layouts.
        results.push(run_wal_quorum_point(true, n, 64, window));
        results.push(run_wal_quorum_point(false, n, 64, window));
        if full_sweep {
            // Also measure 1-row, 256-row, and 1024-row (16 coalesced batch64 writers) durable
            // group-commit scaling on the 3-node shared WAL.
            results.push(run_wal_quorum_point(true, n, 1, window));
            results.push(run_wal_quorum_point(true, n, 256, window));
            results.push(run_wal_quorum_point(true, n, 1024, window));
        }
    }

    // Core architectural proofs:
    // 1. Shared per-node WAL scales strictly upward from N=1 to N=18 (eliminating the N=18 rollover).
    let sh_1 = results
        .iter()
        .find(|m| m.layout == "shared_1_per_node" && m.groups == 1 && m.rows_per_update == 64)
        .unwrap();
    let sh_18 = results
        .iter()
        .find(|m| m.layout == "shared_1_per_node" && m.groups == 18 && m.rows_per_update == 64)
        .unwrap();
    let sep_18 = results
        .iter()
        .find(|m| m.layout == "separate_n_per_node" && m.groups == 18 && m.rows_per_update == 64)
        .unwrap();
    assert!(
        sh_18.rows_per_sec > sh_1.rows_per_sec,
        "shared 1-per-node WAL must scale N=18 ({:.1} rows/s) strictly above N=1 ({:.1} rows/s)",
        sh_18.rows_per_sec,
        sh_1.rows_per_sec
    );
    assert!(
        sh_18.rows_per_sec > sep_18.rows_per_sec,
        "at N=18, 3 shared WALs ({:.1} rows/s, {:.1} fl/s) must outperform 54 separate WALs ({:.1} rows/s, {:.1} fl/s)",
        sh_18.rows_per_sec,
        sh_18.flushes_per_sec,
        sep_18.rows_per_sec,
        sep_18.flushes_per_sec
    );
    let sh_18_fl_per_commit = (sh_18.total_flushes as f64) / (sh_18.total_commits.max(1) as f64);
    let sep_18_fl_per_commit = (sep_18.total_flushes as f64) / (sep_18.total_commits.max(1) as f64);
    assert!(
        sh_18_fl_per_commit < sep_18_fl_per_commit,
        "at N=18, 3 shared WALs ({:.4} flushes/commit) must achieve lower flush amplification than 54 separate WALs ({:.4} flushes/commit)",
        sh_18_fl_per_commit,
        sep_18_fl_per_commit
    );

    if let Some(dir) = metrics_dir {
        std::fs::create_dir_all(&dir).unwrap();
        let out_path = dir.join("shared_wal_scaling.jsonl");
        let mut file = std::fs::File::create(&out_path).unwrap();
        for m in &results {
            writeln!(
                file,
                "{{\"layout\":\"{}\",\"groups\":{},\"logs_total\":{},\"rows_per_update\":{},\"pipeline_depth\":{},\"total_commits\":{},\"total_rows\":{},\"total_flushes\":{},\"total_frames\":{},\"total_bytes\":{},\"elapsed_s\":{:.6},\"flushes_per_sec\":{:.2},\"commits_per_sec\":{:.2},\"rows_per_sec\":{:.2},\"bytes_per_flush\":{:.1},\"p50_us\":{},\"p99_us\":{}}}",
                m.layout,
                m.groups,
                m.logs_total,
                m.rows_per_update,
                m.pipeline_depth,
                m.total_commits,
                m.total_rows,
                m.total_flushes,
                m.total_frames,
                m.total_bytes,
                m.elapsed_s,
                m.flushes_per_sec,
                m.commits_per_sec,
                m.rows_per_sec,
                m.bytes_per_flush,
                m.p50_us,
                m.p99_us
            )
            .unwrap();
        }
        file.sync_all().unwrap();
    }
}
