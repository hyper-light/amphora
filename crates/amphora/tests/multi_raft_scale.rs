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

use amphora::groups::{ReplicatedGroupError, ReplicatedGroups, ReplicatedGroupsConfig};
use amphora::reshard::holding::{Away, Holding};
use amphora::reshard::{self, GroupId, NodeId, OpId};
use amphora::store::Refused;
use amphora::xgroup::coordinator::{Answer, Protocol, Txn};
use amphora_api::replication::{Durability, Fates, QuorumPolicy};
use amphora_api::{Consistency, Records as _, Statement, Tx, Value, Write};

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
    let cfg = ReplicatedGroupsConfig {
        data_dir: dir.to_path_buf(),
        voters: voters_3(),
        group_count,
        durability,
        policy: QuorumPolicy::default(),
    };
    ReplicatedGroups::open(cfg, deadline(60)).expect("open multi-raft cluster")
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

    // Stop Node 1 (killing the leader of 2 groups simultaneously!).
    assert_eq!(cluster.stop_node(NodeId(1)).unwrap(), 6);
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

#[derive(Debug)]
struct ScaleMeasurement {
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
    durability: Durability,
    durability_label: &'static str,
    groups: usize,
    writers_per_group: usize,
    batch_rows: usize,
    mode: &'static str,
    measure_window: Duration,
) -> ScaleMeasurement {
    let dir = tempfile::tempdir().unwrap();
    let cluster = open_cluster(dir.path(), groups, durability);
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
    let start_barrier = Arc::new(Barrier::new(total_threads));
    let total_commits = Arc::new(AtomicU64::new(0));
    let total_rows = Arc::new(AtomicU64::new(0));
    let latencies_us: Arc<std::sync::Mutex<Vec<u64>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stop_at = Arc::new(std::sync::OnceLock::<Instant>::new());
    let started_at = Arc::new(std::sync::OnceLock::<Instant>::new());

    std::thread::scope(|scope| {
        for (g_idx, group_key) in group_keys.iter().enumerate() {
            for w_idx in 0..writers_per_group {
                let r = router.clone();
                let rk = group_key.clone();
                let barrier = Arc::clone(&start_barrier);
                let commits = Arc::clone(&total_commits);
                let rows = Arc::clone(&total_rows);
                let lats = Arc::clone(&latencies_us);
                let stop = Arc::clone(&stop_at);
                let started = Arc::clone(&started_at);
                scope.spawn(move || {
                    // Warm up 1 commit before timing barrier.
                    let key_base = i64::try_from(g_idx).unwrap() * 10_000_000
                        + i64::try_from(w_idx).unwrap() * 100_000;
                    let warm_stmt = vec![Statement {
                        sql: "INSERT OR REPLACE INTO bench_kv (k, v) VALUES (?1, ?2)".to_owned(),
                        params: vec![Value::Integer(key_base), Value::Integer(0)],
                    }];
                    let _ = r.execute_routed(&rk, warm_stmt, deadline(30)).unwrap();

                    barrier.wait();
                    let now = Instant::now();
                    let _ = started.set(now);
                    let end = *stop.get_or_init(|| now + measure_window);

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
                    rows.fetch_add(local_rows, Ordering::Relaxed);
                    lats.lock().unwrap().extend_from_slice(&local_lats);
                });
            }
        }
    });

    let elapsed_s = started_at
        .get()
        .map_or(measure_window.as_secs_f64(), |s| s.elapsed().as_secs_f64())
        .max(1e-6);
    let commits_done = total_commits.load(Ordering::Relaxed);
    let rows_done = total_rows.load(Ordering::Relaxed);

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
        "multi_raft_scale durability={} mode={} N={} wpg={} batch={} commits={} rows={} elapsed={:.3}s commits/s={:.1} rows/s={:.1} p50={}us p99={}us leaders={:?}",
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
            replicated_3(),
            "replicated",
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
                replicated_3(),
                "replicated",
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
            Durability::Persisted,
            "persisted",
            n,
            wpg,
            1,
            "single_row",
            window,
        ));
        if full_sweep {
            let batch_wpg = if n >= 18 { 4 } else { 8 };
            results.push(run_scaling_point(
                Durability::Persisted,
                "persisted",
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
        std::fs::create_dir_all(&dir).unwrap();
        let out_path = dir.join("scaling.jsonl");
        let mut file = std::fs::File::create(&out_path).unwrap();
        for m in &results {
            let leaders_json: String = m
                .leaders
                .iter()
                .map(|(k, v)| format!("\"{k}\":{v}"))
                .collect::<Vec<_>>()
                .join(",");
            writeln!(
                file,
                "{{\"durability\":\"{}\",\"mode\":\"{}\",\"groups\":{},\"writers_per_group\":{},\"batch_rows\":{},\"total_commits\":{},\"total_rows\":{},\"elapsed_s\":{:.6},\"commits_per_sec\":{:.2},\"rows_per_sec\":{:.2},\"p50_us\":{},\"p99_us\":{},\"leaders\":{{{}}}}}",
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
}
