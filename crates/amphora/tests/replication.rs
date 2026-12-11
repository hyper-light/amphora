//! U15, CP-T1.8: resolved SQL output, durable apply fencing and snapshot behavior.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora::replication::Machine;
use hyper_durable::{EntryRef, Point, StateMachine};
use hyper_raft::proto::{ConfState, EntryType};

fn configuration() -> ConfState {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::ERROR)
        .try_init();
    ConfState {
        voters: vec![1, 2, 3],
        ..ConfState::default()
    }
}
fn value(machine: &mut Machine) -> Vec<u8> {
    machine
        .read(|c| {
            Ok(
                c.query_row("SELECT value FROM items WHERE id = 1", [], |r| {
                    r.get::<_, Vec<u8>>(0usize)
                })?,
            )
        })
        .unwrap()
}
fn apply(machine: &mut Machine, index: u64, data: &[u8]) -> Vec<amphora::replication::Applied> {
    let mut answers = Vec::new();
    machine
        .apply(
            &EntryRef {
                index,
                term: 1,
                kind: EntryType::EntryNormal,
                context: b"request",
                data,
            },
            &mut answers,
        )
        .unwrap();
    answers
}

#[test]
fn prepared_sql_is_not_visible_until_commit_and_random_defaults_replicate_as_chosen() {
    let dir = tempfile::tempdir().unwrap();
    let mut leader = Machine::open(&dir.path().join("leader.db"), configuration()).unwrap();
    let mut follower = Machine::open(&dir.path().join("follower.db"), configuration()).unwrap();
    let (prepared, chosen) = leader.prepare(|c| {
        c.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB DEFAULT(randomblob(32))); INSERT INTO items(id) VALUES (1)")?;
        Ok(c.query_row("SELECT value FROM items WHERE id = 1", [], |r| r.get::<_, Vec<u8>>(0usize))?)
    }).unwrap();
    let bytes = prepared.encode().unwrap();
    assert!(
        leader
            .read(|c| Ok(c.query_row("SELECT value FROM items", [], |r| r
                .get::<_, Vec<u8>>(0usize))?))
            .is_err()
    );
    assert!(apply(&mut leader, 1, &bytes)[0].result.is_ok());
    assert!(apply(&mut follower, 1, &bytes)[0].result.is_ok());
    assert_eq!(value(&mut leader), chosen);
    assert_eq!(value(&mut follower), chosen);
    drop(leader);
    let mut reopened = Machine::open(&dir.path().join("leader.db"), configuration()).unwrap();
    assert_eq!(reopened.durable(), Point { index: 1, term: 1 });
    assert_eq!(value(&mut reopened), chosen);
}

#[test]
fn stale_preparations_are_refused_and_snapshots_restore_rows_and_membership_together() {
    let dir = tempfile::tempdir().unwrap();
    let mut source = Machine::open(&dir.path().join("source.db"), configuration()).unwrap();
    let (first, _) = source.prepare(|c| { c.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB); INSERT INTO items VALUES (1, x'01')")?; Ok(()) }).unwrap();
    let (stale, _) = source
        .prepare(|c| {
            c.execute_batch("CREATE TABLE discarded(x)")?;
            Ok(())
        })
        .unwrap();
    assert!(
        apply(&mut source, 1, &first.encode().unwrap())[0]
            .result
            .is_ok()
    );
    assert!(
        apply(&mut source, 2, &stale.encode().unwrap())[0]
            .result
            .is_err()
    );
    // An applied entry is durable once its owner's flushing thread flushes it (replication.md,
    // "A replica's database log"). This test has no owner, and a compaction's ask flushes
    // nothing (T-T1.8.L1; replication.md, "The raft log as the WAL"): nothing is durable yet, so
    // no compaction may pass any of it.
    assert_eq!(source.durable(), Point::default());
    source.persist().unwrap();
    assert_eq!(source.durable(), Point::default());
    assert_eq!(value(&mut source), vec![1]);
    let mut image = Vec::new();
    let (at, membership) = source.image(&mut image).unwrap();
    assert!(
        image.starts_with(b"amphora.snapshot.v2\0"),
        "snapshot must carry the amphora.snapshot.v2 outer magic"
    );
    let path = dir.path().join("restored.db");
    let mut restored = Machine::open(&path, configuration()).unwrap();
    restored.install(&image, at, &membership).unwrap();
    assert_eq!(value(&mut restored), vec![1], "installed image");
    drop(restored);
    let mut reopened = Machine::open(&path, ConfState::default()).unwrap();
    assert_eq!(reopened.durable(), at);
    assert_eq!(reopened.configuration(), &membership);
    assert_eq!(value(&mut reopened), vec![1], "reopened image");
}

// Exercise the existing durable shell and real device log, with transport delivery under this
// test's control. Each turn waits for the actual oldest disk write, never a timer guess.
type Replica = hyper_durable::Replica<
    hyper_durable::GroupStore<hyper_block::file::DeviceFile>,
    Machine,
    hyper_durable::Bytes,
>;
struct Node {
    now: u64,
    replica: Option<Replica>,
    log: hyper_log::Log<hyper_block::file::DeviceFile>,
}
fn settings(id: u64) -> hyper_durable::Settings {
    let limits = hyper_raft::Limits::derive(hyper_raft::Stated {
        message: 64 << 10,
        members: 3,
        memory: 64 << 20,
        depth: 1,
    })
    .unwrap();
    hyper_durable::Settings {
        core: hyper_raft::Config {
            check_quorum: true,
            pre_vote: true,
            ..hyper_raft::Config::new(id, limits)
        },
        // CP-T2.2: preserve flush-proved group durability during API reconciliation.
        disk: hyper_durable::Disk::Flushed,
        elections: hyper_raft::Elections::Suspicion,
        quiet: std::time::Duration::from_millis(50),
    }
}
fn node(dir: &std::path::Path, id: u64) -> Node {
    let file = hyper_block::file::DeviceFile::open(
        &dir.join(format!("raft-{id}.log")),
        true,
        hyper_block::file::CachingRequest::Buffered,
        hyper_block::buf::Alignment::new(4096).unwrap(),
    )
    .unwrap();
    let log = hyper_log::Log::create(
        file,
        hyper_log::Config {
            segment_bytes: 1 << 20,
            max_segments: 8,
            max_groups: 1,
            group_entries: 1024,
            group_bytes: 4 << 20,
            group_cache: 1 << 20,
            queue_submissions: 16,
            waits: hyper_log::Waits::Never,
        },
        u128::from(id),
    )
    .unwrap();
    let group = hyper_durable::GroupStore::claim(&log, 1).unwrap();
    let machine = Machine::open(&dir.join(format!("state-{id}.db")), configuration()).unwrap();
    let replica = hyper_durable::Replica::open(
        &settings(id),
        group,
        machine,
        hyper_durable::Bytes::new(64 << 20),
    )
    .unwrap();
    Node {
        now: 0,
        replica: Some(replica),
        log,
    }
}
fn turns(
    nodes: &mut [Node],
    rounds: u64,
    connected: bool,
) -> Vec<(u64, amphora::replication::Applied)> {
    let mut answers = Vec::new();
    for _ in 0..rounds {
        let mut messages = Vec::new();
        for node in nodes.iter_mut() {
            let Some(replica) = &mut node.replica else {
                continue;
            };
            node.now += 1_000_000;
            replica.log_mut().wait();
            let mut output = hyper_durable::Output::default();
            replica
                .drive(node.now, std::task::Waker::noop(), &mut output)
                .unwrap();
            messages.extend(output.messages);
            answers.extend(output.answers.into_iter().map(|a| (replica.id(), a)));
        }
        for message in messages {
            if !connected && (message.from == 1 || message.to == 1) {
                continue;
            }
            if let Some(replica) = nodes
                .get_mut(usize::try_from(message.to - 1).unwrap())
                .and_then(|n| n.replica.as_mut())
            {
                replica.step(message).unwrap();
            }
        }
    }
    answers
}

#[test]
fn real_raft_log_requires_a_quorum_and_reopens_the_applied_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes: Vec<_> = (1..=3).map(|id| node(dir.path(), id)).collect();
    nodes[0].replica.as_mut().unwrap().campaign().unwrap();
    for _ in 0..100 {
        turns(&mut nodes, 1, true);
        if nodes
            .iter()
            .all(|n| n.replica.as_ref().unwrap().applied().index >= 1)
        {
            break;
        }
    }
    assert!(nodes[0].replica.as_ref().unwrap().is_leader());
    assert!(
        nodes
            .iter()
            .all(|n| n.replica.as_ref().unwrap().applied().index >= 1)
    );
    let (prepared, chosen) = nodes[0].replica.as_mut().unwrap().machine_mut().prepare(|c| {
        c.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, value BLOB DEFAULT(randomblob(32))); INSERT INTO items(id) VALUES (1)")?;
        Ok(c.query_row("SELECT value FROM items WHERE id = 1", [], |r| r.get::<_, Vec<u8>>(0usize))?)
    }).unwrap();
    nodes[0]
        .replica
        .as_mut()
        .unwrap()
        .propose(b"client".to_vec(), prepared.encode().unwrap())
        .unwrap();
    assert!(
        turns(&mut nodes, 20, false).is_empty(),
        "a minority must not acknowledge a write"
    );
    nodes[0].replica.as_mut().unwrap().beat().unwrap();
    for _ in 0..100 {
        turns(&mut nodes, 1, true);
        if nodes
            .iter()
            .all(|n| n.replica.as_ref().unwrap().applied().index >= 2)
        {
            break;
        }
    }
    assert!(
        nodes
            .iter()
            .all(|n| n.replica.as_ref().unwrap().applied().index >= 2)
    );
    for node in &mut nodes {
        assert_eq!(value(node.replica.as_mut().unwrap().machine_mut()), chosen);
    }
    let mut first = nodes.remove(0);
    let at = first.replica.as_ref().unwrap().applied();
    drop(first.replica.take());
    let group = hyper_durable::GroupStore::claim(&first.log, 1).unwrap();
    let machine = Machine::open(&dir.path().join("state-1.db"), ConfState::default()).unwrap();
    let mut reopened = hyper_durable::Replica::open(
        &settings(1),
        group,
        machine,
        hyper_durable::Bytes::new(64 << 20),
    )
    .unwrap();
    assert_eq!(reopened.applied(), at);
    assert_eq!(value(reopened.machine_mut()), chosen);
}

#[test]
fn open_replicated_reopens_its_own_versioned_storage_after_restart() {
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("node1.db");
    let log_path = dir.path().join("node1.raft.log");
    let cfg = || amphora_api::replication::ReplicaConfig {
        node_id: 1,
        voters: vec![1],
        learners: Vec::new(),
        bootstrap: None,
    };
    let until = || Instant::now() + Duration::from_secs(15);

    {
        let db = amphora::database::Database::open_replicated(&db_path, &log_path, cfg(), until())
            .expect("fresh Database::open_replicated must succeed");
        let handle = db.replica().unwrap();
        handle.wait_leader(0, until()).unwrap();
        db.call(until(), amphora::database::AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE restarted(id INTEGER PRIMARY KEY, label TEXT); \
                 INSERT INTO restarted VALUES (1, 'survived-restart')",
            )?;
            Ok(())
        })
        .unwrap();
        assert!(dir.path().join("node1.db-versioned").exists());
    }

    let reopened =
        amphora::database::Database::open_replicated(&db_path, &log_path, cfg(), until())
            .expect("Database::open_replicated must reopen its own versioned storage cleanly");
    let handle = reopened.replica().unwrap();
    handle.wait_leader(0, until()).unwrap();
    reopened
        .query(until(), amphora::database::AnswerMax::fixed(), |c| {
            let label: String =
                c.query_row("SELECT label FROM restarted WHERE id = 1", [], |r| {
                    r.get(0usize)
                })?;
            assert_eq!(label, "survived-restart");
            Ok(())
        })
        .unwrap();
}

/// R2 Blocker #1a (`RAFT-V7-S2A`, Blueprint V7 §1.3): `Machine::install` validates on disk-backed
/// `gen-<N+1>/` (`Storage::install_snapshot_validated`, `O(page_size)` RAM) so valid compressible
/// `.v2` snapshots whose uncompressed B-tree exceeds `image_room()` never OOM-fence followers.
#[test]
fn s2a_r2_install_validated_accepts_compressible_snapshot_under_tight_image_room() {
    let dir = tempfile::tempdir().unwrap();
    let conf = configuration();
    let mut leader = Machine::open(&dir.path().join("leader.db"), conf.clone()).unwrap();
    let (delta, ()) = leader
        .prepare(|c| {
            c.execute_batch("CREATE TABLE blobs(id INTEGER PRIMARY KEY, payload BLOB NOT NULL)")?;
            for i in 1..=1000i64 {
                c.execute(
                    "INSERT INTO blobs(id, payload) VALUES (?1, zeroblob(4096))",
                    [i],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let applied = apply(&mut leader, 1, &delta.encode().unwrap());
    assert_eq!(applied.len(), 1);
    assert!(applied[0].result.is_ok());

    let budget = amphora::memory::process();
    let target_room: u64 = 2 * 1024 * 1024;
    let mut charges = Vec::new();
    for _ in 0..8 {
        let cur = budget.room(amphora::memory::Use::Images).unwrap();
        if cur <= target_room + 65_536 {
            break;
        }
        if let Ok(charge) = budget.take(amphora::memory::Use::Queues, cur - target_room) {
            charges.push(charge);
        } else {
            break;
        }
    }
    let observed_room = budget.image_room().unwrap();
    let mut snap = Vec::new();
    let (at, snap_conf) = leader.image(&mut snap).unwrap();
    assert!(
        snap.len() * 10 < observed_room,
        "compressed snapshot ({} B) must be << image_room ({observed_room} B)",
        snap.len()
    );

    let mut follower = Machine::open(&dir.path().join("follower.db"), conf).unwrap();
    follower
        .install(&snap, at, &snap_conf)
        .expect("disk-backed validated install must accept valid compressible snapshot");
    drop(charges);

    let count: i64 = follower
        .read(|c| Ok(c.query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0usize))?))
        .unwrap();
    assert_eq!(count, 1000);
}

/// R2 Blocker #1b (`RAFT-V7-S2A`, Blueprint V7 §0 D1): `Machine::install` validates ALL replicated
/// system catalogs (`__amphora_pitr`, `__amphora_pitr_state`, `__amphora_closed`,
/// `__amphora_member_bound`, `__amphora_replica`) BEFORE swapping `CURRENT`, leaving healthy
/// replicas untouched on hostile/corrupt snapshots.
#[test]
fn s2a_r2_install_validated_rejects_corrupt_metadata_without_swapping_current() {
    #[derive(serde::Serialize)]
    struct SnapshotMeta {
        declaration: Option<amphora_api::replication::Bootstrap>,
        class: Option<amphora_api::replication::Durability>,
        unproven_floor: bool,
        closed_micros: Option<u64>,
    }

    let dir = tempfile::tempdir().unwrap();
    let victim_path = dir.path().join("victim.db");
    let conf = configuration();
    let mut victim = Machine::open(&victim_path, conf.clone()).unwrap();
    let (delta, ()) = victim
        .prepare(|c| {
            c.execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT); \
                 INSERT INTO items VALUES (1, 'healthy')",
            )?;
            Ok(())
        })
        .unwrap();
    apply(&mut victim, 1, &delta.encode().unwrap());

    let cases = [
        (
            "corrupt_pitr",
            "CREATE TABLE __amphora_pitr(closed_sec INTEGER PRIMARY KEY, up_to_index INTEGER NOT NULL, unknown_from INTEGER); \
             INSERT INTO __amphora_pitr VALUES (-1, 1, NULL)",
        ),
        (
            "corrupt_closed",
            "CREATE TABLE __amphora_closed(id INTEGER PRIMARY KEY CHECK(id = 1), micros INTEGER NOT NULL); \
             INSERT INTO __amphora_closed VALUES (1, -5)",
        ),
        (
            "corrupt_members",
            "CREATE TABLE __amphora_member_bound(id INTEGER PRIMARY KEY CHECK(id = 1), bound BLOB NOT NULL); \
             INSERT INTO __amphora_member_bound VALUES (1, x'dead')",
        ),
        (
            "corrupt_pitr_state",
            "CREATE TABLE __amphora_pitr_state(id INTEGER PRIMARY KEY CHECK(id = 1), closed_index INTEGER NOT NULL, closed_sec INTEGER, observed_causal_sec INTEGER NOT NULL, last_data_index INTEGER NOT NULL); \
             INSERT INTO __amphora_pitr_state VALUES (1, -1, NULL, 0, 0)",
        ),
        (
            "corrupt_replica_schema",
            "CREATE TABLE __amphora_replica(bogus INTEGER PRIMARY KEY)",
        ),
    ];

    let vdir = dir.path().join("victim.db-versioned");
    for (idx, (name, sql)) in cases.iter().enumerate() {
        let src = dir.path().join(format!("hostile-{name}.db"));
        let mut inner = Vec::new();
        {
            let db = amphora::db::Db::open_versioned(&src).unwrap();
            db.exec(sql).unwrap();
            db.flusher()().unwrap();
            let storage = amphora_engine::storage::versioned::switch::open(
                src.to_str().unwrap(),
                false,
                None,
            )
            .unwrap();
            storage.write_snapshot(&mut inner).unwrap();
        }
        let meta = postcard::to_allocvec(&SnapshotMeta {
            declaration: None,
            class: None,
            unproven_floor: false,
            closed_micros: None,
        })
        .unwrap();
        let mut hostile_snap = Vec::new();
        hostile_snap
            .extend_from_slice(amphora_engine::storage::versioned::durable::SNAPSHOT_V2_MAGIC);
        hostile_snap.extend_from_slice(&u32::try_from(meta.len()).unwrap().to_le_bytes());
        hostile_snap.extend_from_slice(&meta);
        hostile_snap.extend_from_slice(&inner);

        assert!(
            victim
                .install(
                    &hostile_snap,
                    Point {
                        index: u64::try_from(5 + idx).unwrap(),
                        term: 2,
                    },
                    &conf,
                )
                .is_err(),
            "hostile snapshot case `{name}` must be rejected before swapping CURRENT"
        );
        assert!(
            !vdir.join("CURRENT").exists(),
            "CURRENT must remain untouched after rejecting `{name}`"
        );
    }
    drop(victim);

    let mut reopened = Machine::open(&victim_path, conf).unwrap();
    let label: String = reopened
        .read(|c| {
            Ok(
                c.query_row("SELECT label FROM items WHERE id = 1", [], |r| {
                    r.get(0usize)
                })?,
            )
        })
        .unwrap();
    assert_eq!(label, "healthy");
}

/// R2 Blocker #2 + V1 P3 #1 (`RAFT-V7-S2A`): `Database::open_replicated` fails closed without
/// mutating disk over an existing populated legacy `Store` DB, and retries cleanly after a
/// pre-log crash once `<path>-versioned/` already holds replica metadata.
#[test]
fn s2a_r2_open_replicated_refuses_legacy_store_db_and_recovers_pre_log_replica() {
    use amphora::database::{AnswerMax, Database};
    use amphora_api::{Refusal, replication::ReplicaConfig};
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let until = || Instant::now() + Duration::from_secs(15);
    let cfg = || ReplicaConfig {
        node_id: 1,
        voters: vec![1],
        learners: Vec::new(),
        bootstrap: None,
    };

    // Part A: populated legacy `Database::open` DB must be refused fail-closed without mutation.
    let legacy_db = dir.path().join("legacy.db");
    let legacy_log = dir.path().join("legacy.raft.log");
    {
        let db = Database::open(&legacy_db, until()).unwrap();
        db.call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE important(id INTEGER PRIMARY KEY, secret TEXT); \
                 INSERT INTO important VALUES (1, 'do-not-lose')",
            )?;
            Ok(())
        })
        .unwrap();
    }
    let refused = Database::open_replicated(&legacy_db, &legacy_log, cfg(), until());
    assert!(
        matches!(refused, Err(Refusal::Invalid { ref what, .. }) if what == "database storage"),
        "expected Refusal::Invalid(database storage), got {:?}",
        refused.as_ref().map(|_| "Ok")
    );
    assert!(!dir.path().join("legacy.db-versioned").exists());
    assert!(!legacy_log.exists());
    {
        let db = Database::open(&legacy_db, until()).unwrap();
        db.query(until(), AnswerMax::fixed(), |c| {
            let secret: String =
                c.query_row("SELECT secret FROM important WHERE id = 1", [], |r| {
                    r.get(0usize)
                })?;
            assert_eq!(secret, "do-not-lose");
            Ok(())
        })
        .unwrap();
    }

    // Part B: crash between `Machine::open_with_owner` (applied=0) and creating `log_path`.
    let crashed_db = dir.path().join("pre_log_crash.db");
    let crashed_log = dir.path().join("pre_log_crash.raft.log");
    {
        let m = Machine::open(
            &crashed_db,
            ConfState {
                voters: vec![1],
                ..ConfState::default()
            },
        )
        .unwrap();
        drop(m);
    }
    assert!(dir.path().join("pre_log_crash.db-versioned").exists());
    assert!(!crashed_log.exists());
    let recovered = Database::open_replicated(&crashed_db, &crashed_log, cfg(), until())
        .expect("retrying open_replicated on existing applied=0 replica must succeed");
    recovered
        .replica()
        .unwrap()
        .wait_leader(0, until())
        .unwrap();
    recovered
        .call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch("CREATE TABLE ok(v INT); INSERT INTO ok VALUES (7)")?;
            Ok(())
        })
        .unwrap();
}

/// CP-T1.8 (E2; replication.md, "Decision (`W16A`)"): a member stopped anywhere in its first open
/// opens again. Its log is made, empty and durable, before its machine's versioned folder, so a
/// stop leaves a log alone, or a log beside a versioned folder whose replica marker was never
/// written; a folder with neither a log nor a marker is a standalone database the open refuses.
/// Do: open a member on each of those two states, write, and open it again. Expect: each opens,
/// leads, and keeps its write across the restart; the first open on a fresh path leaves its log.
#[test]
fn a_member_stopped_in_its_first_open_opens_again() {
    use amphora::database::{AnswerMax, Database};
    use amphora_api::replication::ReplicaConfig;
    use std::time::{Duration, Instant};

    let until = || Instant::now() + Duration::from_secs(30);
    let cfg = || ReplicaConfig {
        node_id: 1,
        voters: vec![1],
        learners: Vec::new(),
        bootstrap: None,
    };
    let dir = tempfile::tempdir().unwrap();
    let write_and_reopen = |db_path: &std::path::Path, log_path: &std::path::Path| {
        {
            let db = Database::open_replicated(db_path, log_path, cfg(), until())
                .expect("a member stopped in its first open must open again");
            db.replica().unwrap().wait_leader(0, until()).unwrap();
            db.call(until(), AnswerMax::fixed(), |c| {
                c.execute_batch("CREATE TABLE kept(v INT); INSERT INTO kept VALUES (11)")?;
                Ok(())
            })
            .unwrap();
        }
        let db = Database::open_replicated(db_path, log_path, cfg(), until())
            .expect("the member must open again after its write");
        db.replica().unwrap().wait_leader(0, until()).unwrap();
        db.query(until(), AnswerMax::fixed(), |c| {
            let v: i64 = c.query_row("SELECT v FROM kept", [], |r| r.get(0usize))?;
            assert_eq!(v, 11);
            Ok(())
        })
        .unwrap();
    };

    let log_alone_db = dir.path().join("log_alone.db");
    let log_alone_log = dir.path().join("log_alone.raft.log");
    std::fs::write(&log_alone_log, b"").unwrap();
    write_and_reopen(&log_alone_db, &log_alone_log);

    let unmarked_db = dir.path().join("unmarked.db");
    let unmarked_log = dir.path().join("unmarked.raft.log");
    std::fs::write(&unmarked_log, b"").unwrap();
    drop(amphora::db::Db::open_versioned(&unmarked_db).unwrap());
    assert!(dir.path().join("unmarked.db-versioned").exists());
    write_and_reopen(&unmarked_db, &unmarked_log);

    let fresh_db = dir.path().join("fresh.db");
    let fresh_log = dir.path().join("fresh.raft.log");
    drop(Database::open_replicated(&fresh_db, &fresh_log, cfg(), until()).unwrap());
    assert!(fresh_log.exists() && dir.path().join("fresh.db-versioned").exists());
}

/// CP-T1.8 (card C1 of the W16 research; replication.md, "Approved, not built: leases a follower
/// grants"): a replicated database's linearizable reads run on their callers' threads, side by
/// side, and none waits for the session worker. Do: hold a write's closure on the session worker,
/// then run two reads whose closures each wait inside for the other to arrive. Expect: both reads
/// meet and answer the committed row while the write is held; the write then commits.
#[test]
fn replicated_reads_run_side_by_side_past_a_held_session() {
    use amphora::database::{AnswerMax, Database};
    use amphora_api::replication::ReplicaConfig;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let until = || Instant::now() + Duration::from_secs(30);
    let hang_guard = Duration::from_secs(30);
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_replicated(
        &dir.path().join("reads.db"),
        &dir.path().join("reads.raft.log"),
        ReplicaConfig {
            node_id: 1,
            voters: vec![1],
            learners: Vec::new(),
            bootstrap: None,
        },
        until(),
    )
    .unwrap();
    db.replica().unwrap().wait_leader(0, until()).unwrap();
    db.call(until(), AnswerMax::fixed(), |c| {
        c.execute_batch("CREATE TABLE seen(v INT); INSERT INTO seen VALUES (5)")?;
        Ok(())
    })
    .unwrap();

    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || {
            db.call(until(), AnswerMax::fixed(), move |c| {
                entered_tx.send(())?;
                release_rx.recv_timeout(hang_guard)?;
                c.execute_batch("INSERT INTO seen VALUES (6)")?;
                Ok(())
            })
        })
    };
    entered_rx
        .recv_timeout(hang_guard)
        .expect("the write's closure never ran on the session worker");

    let reader = |arrived: mpsc::Sender<()>, partner: mpsc::Receiver<()>| {
        let db = db.clone();
        std::thread::spawn(move || {
            db.query(until(), AnswerMax::fixed(), move |c| {
                arrived.send(())?;
                partner.recv_timeout(hang_guard)?;
                let v: i64 = c.query_row("SELECT max(v) FROM seen", [], |r| r.get(0usize))?;
                anyhow::ensure!(v == 5, "a read saw {v}, not the committed 5");
                Ok(())
            })
        })
    };
    let (a_tx, a_rx) = mpsc::channel::<()>();
    let (b_tx, b_rx) = mpsc::channel::<()>();
    let first = reader(a_tx, b_rx);
    let second = reader(b_tx, a_rx);
    first
        .join()
        .unwrap()
        .expect("the first read waited on the second or on the held write");
    second
        .join()
        .unwrap()
        .expect("the second read waited on the first or on the held write");

    release_tx.send(()).unwrap();
    writer.join().unwrap().unwrap();
    db.query(until(), AnswerMax::fixed(), |c| {
        let v: i64 = c.query_row("SELECT max(v) FROM seen", [], |r| r.get(0usize))?;
        assert_eq!(v, 6);
        Ok(())
    })
    .unwrap();
}

/// R2 Blocker #4 (`RAFT-V7-S2A`): `bootstrap::is_replica` and `bootstrap::inspect_source`
/// recognize durable `gen-N/__amphora_replica` after a post-`install_snapshot`, pre-flush crash.
#[test]
fn s2a_r2_bootstrap_is_replica_and_inspect_source_honor_durable_marker_file() {
    use amphora::db::Db;
    use amphora::replication::bootstrap;
    use amphora_api::Refusal;
    use amphora_engine::storage::versioned::switch::AppliedReadPoint;
    use amphora_engine::{
        ConnectOpts, Database as EngineDatabase, DatabaseOpts, OpenOptions, PlatformIO,
        SqliteDialect,
    };
    use hyper_raft::wire::Record;
    use std::io::Cursor;
    use std::sync::Arc;

    #[derive(serde::Serialize)]
    struct ReplicaMarkerFile {
        applied_index: u64,
        applied_term: u64,
        #[serde(with = "serde_bytes_wire")]
        configuration: Vec<u8>,
        closed_micros: Option<u64>,
    }
    mod serde_bytes_wire {
        pub fn serialize<S: serde::Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
            s.serialize_bytes(bytes)
        }
    }
    #[derive(serde::Serialize)]
    struct ReplicaMarkerBaseline {
        declaration: Option<amphora_api::replication::Bootstrap>,
        baseline_complete: bool,
    }

    let open_storage = |p: &std::path::Path| {
        let io: Arc<dyn amphora_engine::IO> = Arc::new(PlatformIO::new().unwrap());
        let opts = OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(
                DatabaseOpts::new()
                    .with_without_rowid(true)
                    .with_views(true),
            )
            .with_versioned_storage();
        let db = EngineDatabase::do_open(io, p.to_str().unwrap(), opts).unwrap();
        db.connect(ConnectOpts::new().with_versioned_storage())
            .unwrap()
            .versioned_storage()
            .unwrap()
    };

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.db");
    {
        let db = Db::open_versioned(&src).unwrap();
        db.exec("CREATE TABLE retained(id INTEGER PRIMARY KEY, label TEXT); INSERT INTO retained VALUES (1, 'seeded')").unwrap();
        db.flusher()().unwrap();
    }
    let decl = bootstrap::inspect_source(&src, 1).unwrap();
    let mut snap = Vec::new();
    open_storage(&src).write_snapshot(&mut snap).unwrap();

    let mut conf_bytes = Vec::new();
    configuration().encode(&mut conf_bytes);
    let make_marker = |declaration: Option<amphora_api::replication::Bootstrap>| {
        let base = postcard::to_allocvec(&ReplicaMarkerFile {
            applied_index: 3,
            applied_term: 1,
            configuration: conf_bytes.clone(),
            closed_micros: Some(1_000_000),
        })
        .unwrap();
        postcard::to_extend(
            &ReplicaMarkerBaseline {
                declaration,
                baseline_complete: true,
            },
            base,
        )
        .unwrap()
    };
    let ap = AppliedReadPoint {
        applied_index: 3,
        applied_term: 1,
        closed_micros: 1_000_000,
        mvcc_ts: 0,
        gen_id: 1,
    };

    // Case A: marker carries durable baseline declaration for source_node=1.
    let declared_db = dir.path().join("crashed_declared.db");
    open_storage(&declared_db)
        .install_snapshot(
            Cursor::new(&snap),
            Some(ap),
            Some(&make_marker(Some(decl.clone()))),
        )
        .unwrap();
    assert!(bootstrap::is_replica(&declared_db).unwrap());
    assert_eq!(bootstrap::inspect_source(&declared_db, 1).unwrap(), decl);
    assert!(matches!(
        bootstrap::inspect_source(&declared_db, 2),
        Err(Refusal::Fenced(_))
    ));

    // Case B: marker carries declaration=None (non-bootstrap replica snapshot install).
    let plain_db = dir.path().join("crashed_plain.db");
    open_storage(&plain_db)
        .install_snapshot(Cursor::new(&snap), Some(ap), Some(&make_marker(None)))
        .unwrap();
    assert!(bootstrap::is_replica(&plain_db).unwrap());
    assert!(matches!(
        bootstrap::inspect_source(&plain_db, 1),
        Err(Refusal::Fenced(_))
    ));
}

/// R2 Blocker #3 (`RAFT-V7-S2A`, `AC-T1.12.4`): a forwarded `MsgPropose` carrying a causally-jumped
/// write (`W@s0+40`) arriving at a newly elected leader before its term-N no-op applies is deferred
/// until `pitr_ready()`, then sealed by a pre-jump `PitrClose(s0+39)` before `W` appends so
/// `resolve_pitr_cut(s0+37)` returns `PitrCut::Exact { up_to_index < w_index }`.
#[test]
fn s2a_r2_post_election_step_forward_seals_pre_jump_pitr_cut() {
    use amphora::database::{AnswerMax, Database};
    use amphora::replication::{PitrCut, resolve_pitr_cut};
    use amphora_api::replication::ReplicaConfig;
    use hyper_raft::proto::{Message, MessageType};
    use hyper_raft::wire::Record;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    let until = || Instant::now() + Duration::from_secs(30);
    let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let dir = tempfile::tempdir().unwrap();
    let mut dbs = Vec::new();
    for node_id in 1..=3u64 {
        dbs.push(
            Database::open_replicated(
                &dir.path().join(format!("c-{node_id}.db")),
                &dir.path().join(format!("c-{node_id}.log")),
                ReplicaConfig {
                    node_id,
                    voters: vec![1, 2, 3],
                    learners: Vec::new(),
                    bootstrap: None,
                },
                until(),
            )
            .unwrap(),
        );
    }
    let handles: Vec<_> = dbs.iter().map(|d| d.replica().unwrap()).collect();
    let isolate_node = Arc::new(AtomicU64::new(0));
    let pause_from = Arc::new(AtomicU64::new(0));
    let capture_propose_from = Arc::new(AtomicU64::new(0));
    let captured_propose = Arc::new(std::sync::Mutex::new(None::<(u64, Vec<u8>)>));
    let stop = Arc::new(AtomicBool::new(false));
    let relay = {
        let handles = handles.clone();
        let isolate_node = Arc::clone(&isolate_node);
        let pause_from = Arc::clone(&pause_from);
        let capture_propose_from = Arc::clone(&capture_propose_from);
        let captured_propose = Arc::clone(&captured_propose);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut held: Vec<(u64, u64, Vec<u8>)> = Vec::new();
            while !stop.load(Ordering::Acquire) {
                let mut moved = false;
                let isolated = isolate_node.load(Ordering::Acquire);
                let paused = pause_from.load(Ordering::Acquire);
                let cap_from = capture_propose_from.load(Ordering::Acquire);
                if paused == 0 && !held.is_empty() {
                    for (from, to, payload) in std::mem::take(&mut held) {
                        if from != isolated && to != isolated {
                            let _ = handles[usize::try_from(to - 1).unwrap()].receive(
                                from,
                                payload,
                                until(),
                            );
                            moved = true;
                        }
                    }
                }
                for (idx, h) in handles.iter().enumerate() {
                    let from = u64::try_from(idx + 1).unwrap();
                    if from == isolated {
                        let _ = h.drain(64);
                        continue;
                    }
                    if let Ok(msgs) = h.drain(64) {
                        for msg in msgs {
                            moved = true;
                            if cap_from == from
                                && let Ok(decoded) = Message::decode(&msg.bytes)
                                && decoded.msg_type == MessageType::MsgPropose
                            {
                                *captured_propose.lock().unwrap() = Some((from, msg.bytes));
                                continue;
                            }
                            if msg.to == isolated {
                                continue;
                            }
                            if from == paused {
                                held.push((from, msg.to, msg.bytes));
                                continue;
                            }
                            let _ = handles[usize::try_from(msg.to - 1).unwrap()].receive(
                                from,
                                msg.bytes,
                                until(),
                            );
                        }
                    }
                }
                if !moved {
                    std::thread::park_timeout(Duration::from_millis(1));
                }
            }
        })
    };

    let leader_id = handles[0].wait_leader(0, until()).unwrap().leader;
    let leader = usize::try_from(leader_id - 1).unwrap();
    let follower = (leader + 1) % 3;
    let follower_id = u64::try_from(follower + 1).unwrap();

    dbs[leader]
        .call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT)")?;
            Ok(())
        })
        .unwrap();
    let s0 = now_sec;
    let _c0 = handles[leader].close_pitr_second(s0, until()).unwrap();
    let s0_applied = handles[leader].status().unwrap().applied;
    let deadline = until();
    while !handles
        .iter()
        .all(|h| h.status().is_ok_and(|s| s.applied >= s0_applied))
    {
        assert!(Instant::now() < deadline, "followers failed to apply s0");
        std::thread::park_timeout(Duration::from_millis(5));
    }

    let jump_sec = s0 + 40;
    capture_propose_from.store(follower_id, Ordering::Release);
    let db_f = dbs[follower].clone();
    let f_thread = std::thread::spawn(move || {
        db_f.call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch("INSERT INTO items VALUES (1, 'decision-at-s0+40')")?;
            Ok(())
        })
    });
    let (propose_from, raw_propose) = loop {
        if let Some(cap) = captured_propose.lock().unwrap().take() {
            break cap;
        }
        assert!(
            Instant::now() < deadline,
            "follower did not emit MsgPropose"
        );
        std::thread::park_timeout(Duration::from_millis(2));
    };
    capture_propose_from.store(0, Ordering::Release);

    let old_leader_id = u64::try_from(leader + 1).unwrap();
    let old_term = handles[leader].status().unwrap().term;
    isolate_node.store(old_leader_id, Ordering::Release);

    let (nl_idx, nl_status) = loop {
        if let Some(found) = handles.iter().enumerate().find_map(|(idx, h)| {
            if idx == leader {
                return None;
            }
            let s = h.status().ok()?;
            if s.term > old_term && s.leader == s.node_id {
                Some((idx, s))
            } else {
                None
            }
        }) {
            pause_from.store(found.1.node_id, Ordering::Release);
            break found;
        }
        assert!(Instant::now() < deadline, "survivor did not win election");
        std::thread::park_timeout(Duration::from_millis(2));
    };
    let nl_id = nl_status.node_id;
    let sender_id = if propose_from == nl_id {
        (1..=3u64)
            .find(|&id| id != old_leader_id && id != nl_id)
            .unwrap()
    } else {
        propose_from
    };
    let mut msg = Message::decode(&raw_propose).unwrap();
    msg.from = sender_id;
    msg.to = nl_id;
    msg.term = nl_status.term;
    for entry in &mut msg.entries {
        if entry.context.len() >= 8 {
            entry.context[..8].copy_from_slice(&sender_id.to_le_bytes());
        }
        const TIME_MAGIC: &[u8] = b"amphora.time.v1\0";
        if entry.data.starts_with(TIME_MAGIC) && entry.data.len() >= TIME_MAGIC.len() + 8 {
            let stamp_micros = jump_sec * 1_000_000;
            entry.data[TIME_MAGIC.len()..TIME_MAGIC.len() + 8]
                .copy_from_slice(&stamp_micros.to_le_bytes());
        }
    }
    let mut forwarded_bytes = Vec::new();
    msg.encode(&mut forwarded_bytes);
    handles[nl_idx]
        .receive(sender_id, forwarded_bytes, until())
        .unwrap();
    pause_from.store(0, Ordering::Release);

    while dbs[nl_idx]
        .query(until(), AnswerMax::fixed(), |c| {
            Ok(c.query_row("SELECT COUNT(*) FROM items", [], |r| {
                r.get::<_, i64>(0usize)
            })?)
        })
        .unwrap_or(0)
        != 1
    {
        assert!(
            Instant::now() < deadline,
            "forwarded write W@s0+40 did not apply"
        );
        std::thread::park_timeout(Duration::from_millis(5));
    }
    let w_index = handles[nl_idx].status().unwrap().applied;
    let _ = handles[nl_idx].close_pitr_second(s0 + 39, until());
    let history = handles[nl_idx].pitr_history().unwrap();
    let cut_37 = resolve_pitr_cut(&history, s0 + 37);

    stop.store(true, Ordering::Release);
    let _ = f_thread.join();
    relay.join().unwrap();

    assert!(
        matches!(cut_37, PitrCut::Exact { up_to_index, .. } if up_to_index < w_index),
        "expected Exact cut excluding W@s0+40 (w_index={w_index}), got {cut_37:?}; history={history:?}"
    );
}

/// R3 V1 #1 (`RAFT-V7-S2A`, `CP-T1.8` / `U15`): `Machine::install` rejects forged views,
/// triggers, reserved index collisions, missing-PK / failing-CHECK system tables, and unexpected
/// `__amphora_baseline` tables strictly BEFORE swapping `CURRENT`, leaving committed data intact
/// and allowing subsequent valid snapshot installs.
#[test]
fn s2a_r3_install_rejects_forged_views_constraints_and_unexpected_baseline_before_swap() {
    #[derive(serde::Serialize)]
    struct SnapshotMeta {
        declaration: Option<amphora_api::replication::Bootstrap>,
        class: Option<amphora_api::replication::Durability>,
        unproven_floor: bool,
        closed_micros: Option<u64>,
    }

    let dir = tempfile::tempdir().unwrap();
    let victim_path = dir.path().join("victim.db");
    let vdir = dir.path().join("victim.db-versioned");
    let conf = configuration();
    let mut victim = Machine::open(&victim_path, conf.clone()).unwrap();
    let (delta, ()) = victim
        .prepare(|c| {
            c.execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT); \
                 INSERT INTO items VALUES (1, 'healthy');",
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        apply(&mut victim, 1, &delta.encode().unwrap())[0]
            .result
            .is_ok()
    );

    let cases = [
        (
            "replica_missing_pk",
            "CREATE TABLE __amphora_replica(id INTEGER, applied TEXT, term TEXT, configuration BLOB);",
        ),
        (
            "replica_is_view",
            "CREATE VIEW __amphora_replica AS SELECT 1 AS id, '0' AS applied, '0' AS term, x'' AS configuration;",
        ),
        (
            "replica_check_id_2",
            "CREATE TABLE __amphora_replica(id INTEGER PRIMARY KEY CHECK(id = 2), applied TEXT NOT NULL, term TEXT NOT NULL, configuration BLOB NOT NULL);",
        ),
        (
            "closed_is_view",
            "CREATE VIEW __amphora_closed AS SELECT 1 AS id, 0 AS micros;",
        ),
        (
            "closed_missing_pk",
            "CREATE TABLE __amphora_closed(id INTEGER, micros INTEGER);",
        ),
        (
            "restore_is_view_incomplete",
            "CREATE VIEW __amphora_restore AS SELECT 0 AS done;",
        ),
        (
            "unexpected_baseline_when_none",
            "CREATE TABLE __amphora_baseline (id INTEGER PRIMARY KEY CHECK(id = 1), source TEXT NOT NULL, identity BLOB NOT NULL, complete INTEGER NOT NULL, received TEXT NOT NULL, total TEXT NOT NULL, image BLOB NOT NULL); \
             INSERT INTO __amphora_baseline VALUES (1, '1', zeroblob(32), 1, '10', '10', x'');",
        ),
        (
            "empty_baseline_when_none",
            "CREATE TABLE __amphora_baseline (id INTEGER PRIMARY KEY CHECK(id = 1), source TEXT NOT NULL, identity BLOB NOT NULL, complete INTEGER NOT NULL, received TEXT NOT NULL, total TEXT NOT NULL, image BLOB NOT NULL);",
        ),
        (
            "reserved_trigger_on_replica",
            "CREATE TABLE __amphora_replica(id INTEGER PRIMARY KEY CHECK(id = 1), applied TEXT NOT NULL, term TEXT NOT NULL, configuration BLOB NOT NULL); \
             CREATE TRIGGER evil BEFORE INSERT ON __amphora_replica BEGIN SELECT 1; END;",
        ),
        (
            "reserved_index_collision",
            "CREATE TABLE t(x INT); CREATE INDEX __amphora_restore ON t(x);",
        ),
    ];

    for (idx, (name, sql)) in cases.iter().enumerate() {
        let src = dir.path().join(format!("hostile-{name}.db"));
        let mut inner = Vec::new();
        {
            let db = amphora::db::Db::open_versioned(&src).unwrap();
            db.exec(sql).unwrap();
            db.flusher()().unwrap();
            let storage = amphora_engine::storage::versioned::switch::open(
                src.to_str().unwrap(),
                false,
                None,
            )
            .unwrap();
            storage.write_snapshot(&mut inner).unwrap();
        }
        let meta = postcard::to_allocvec(&SnapshotMeta {
            declaration: None,
            class: None,
            unproven_floor: false,
            closed_micros: None,
        })
        .unwrap();
        let mut hostile_snap = Vec::new();
        hostile_snap
            .extend_from_slice(amphora_engine::storage::versioned::durable::SNAPSHOT_V2_MAGIC);
        hostile_snap.extend_from_slice(&u32::try_from(meta.len()).unwrap().to_le_bytes());
        hostile_snap.extend_from_slice(&meta);
        hostile_snap.extend_from_slice(&inner);

        assert!(
            victim
                .install(
                    &hostile_snap,
                    Point {
                        index: u64::try_from(5 + idx).unwrap(),
                        term: 2,
                    },
                    &conf,
                )
                .is_err(),
            "hostile snapshot `{name}` must fail before CURRENT swap"
        );
        assert!(
            !vdir.join("CURRENT").exists(),
            "CURRENT must not exist after rejecting `{name}`"
        );
        let leaked_gens: Vec<_> = std::fs::read_dir(&vdir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("gen-"))
            .collect();
        assert!(
            leaked_gens.is_empty(),
            "rejected `{name}` leaked staged generation dirs: {leaked_gens:?}"
        );
    }
    drop(victim);

    let mut reopened = Machine::open(&victim_path, conf.clone()).unwrap();
    let label: String = reopened
        .read(|c| {
            Ok(
                c.query_row("SELECT label FROM items WHERE id = 1", [], |r| {
                    r.get(0usize)
                })?,
            )
        })
        .unwrap();
    assert_eq!(label, "healthy");

    // Positive control: a valid snapshot installs cleanly after rejections and survives reopen.
    let mut source = Machine::open(&dir.path().join("valid-source.db"), conf.clone()).unwrap();
    let (valid_delta, ()) = source
        .prepare(|c| {
            c.execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT); \
                 INSERT INTO items VALUES (1, 'from-valid-snap');",
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        apply(&mut source, 1, &valid_delta.encode().unwrap())[0]
            .result
            .is_ok()
    );
    let mut valid_snap = Vec::new();
    let (at, snap_conf) = source.image(&mut valid_snap).unwrap();
    reopened.install(&valid_snap, at, &snap_conf).unwrap();
    assert!(vdir.join("CURRENT").exists());
    let installed_label: String = reopened
        .read(|c| {
            Ok(
                c.query_row("SELECT label FROM items WHERE id = 1", [], |r| {
                    r.get(0usize)
                })?,
            )
        })
        .unwrap();
    assert_eq!(installed_label, "from-valid-snap");
    drop(reopened);
    let mut reopened_after = Machine::open(&victim_path, conf).unwrap();
    assert_eq!(reopened_after.durable(), at);
    let persisted_label: String = reopened_after
        .read(|c| {
            Ok(
                c.query_row("SELECT label FROM items WHERE id = 1", [], |r| {
                    r.get(0usize)
                })?,
            )
        })
        .unwrap();
    assert_eq!(persisted_label, "from-valid-snap");
}

/// R3 V1 #2 (`RAFT-V7-S2A`, `CP-T1.8` / `U15`): `bootstrap::inspect_source` validates durable
/// `gen-N/__amphora_replica` BEFORE returning from `__amphora_baseline`, failing closed on both
/// corrupt marker files and marker/baseline declaration mismatches.
#[test]
fn s2a_r3_inspect_source_fails_closed_on_corrupt_or_conflicting_marker_with_baseline_table() {
    use amphora::db::Db;
    use amphora::replication::bootstrap;
    use amphora_api::Refusal;
    use amphora_engine::storage::versioned::switch::AppliedReadPoint;
    use amphora_engine::{
        ConnectOpts, Database as EngineDatabase, DatabaseOpts, OpenOptions, PlatformIO,
        SqliteDialect,
    };
    use hyper_raft::wire::Record;
    use std::io::Cursor;
    use std::sync::Arc;

    #[derive(serde::Serialize)]
    struct ReplicaMarkerFile {
        applied_index: u64,
        applied_term: u64,
        #[serde(with = "serde_bytes_wire")]
        configuration: Vec<u8>,
        closed_micros: Option<u64>,
    }
    mod serde_bytes_wire {
        pub fn serialize<S: serde::Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
            s.serialize_bytes(bytes)
        }
    }
    #[derive(serde::Serialize)]
    struct ReplicaMarkerBaseline {
        declaration: Option<amphora_api::replication::Bootstrap>,
        baseline_complete: bool,
    }

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.db");
    {
        let db = Db::open_versioned(&src).unwrap();
        db.exec(
            "CREATE TABLE retained(id INTEGER PRIMARY KEY, label TEXT); \
             INSERT INTO retained VALUES (1, 'seeded');",
        )
        .unwrap();
        db.flusher()().unwrap();
    }
    let decl = bootstrap::inspect_source(&src, 1).unwrap();

    let src_bl = dir.path().join("src_bl.db");
    {
        let db = Db::open_versioned(&src_bl).unwrap();
        db.exec(
            "CREATE TABLE __amphora_baseline (id INTEGER PRIMARY KEY CHECK(id = 1), source TEXT NOT NULL, identity BLOB NOT NULL, complete INTEGER NOT NULL, received TEXT NOT NULL, total TEXT NOT NULL, image BLOB NOT NULL)",
        )
        .unwrap();
        db.query(
            "INSERT INTO __amphora_baseline VALUES (1, '1', ?1, 1, '10', '10', x'')",
            [amphora_engine::Value::from_slice(&decl.source_id).unwrap()],
            |_| Ok(true),
        )
        .unwrap();
        db.flusher()().unwrap();
    }
    let mut inner_snap = Vec::new();
    amphora_engine::storage::versioned::switch::open(src_bl.to_str().unwrap(), false, None)
        .unwrap()
        .write_snapshot(&mut inner_snap)
        .unwrap();

    let conf = ConfState {
        voters: vec![1],
        ..ConfState::default()
    };
    let mut conf_bytes = Vec::new();
    conf.encode(&mut conf_bytes);
    let make_marker = |declaration: Option<amphora_api::replication::Bootstrap>| {
        postcard::to_extend(
            &ReplicaMarkerBaseline {
                declaration,
                baseline_complete: true,
            },
            postcard::to_allocvec(&ReplicaMarkerFile {
                applied_index: 3,
                applied_term: 1,
                configuration: conf_bytes.clone(),
                closed_micros: None,
            })
            .unwrap(),
        )
        .unwrap()
    };
    let ap = AppliedReadPoint {
        applied_index: 3,
        applied_term: 1,
        closed_micros: 0,
        mvcc_ts: 0,
        gen_id: 1,
    };

    let install_node = |node_path: &std::path::Path, marker: &[u8]| {
        let io: Arc<dyn amphora_engine::IO> = Arc::new(PlatformIO::new().unwrap());
        let opts = OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(
                DatabaseOpts::new()
                    .with_without_rowid(true)
                    .with_views(true),
            )
            .with_versioned_storage();
        let edb = EngineDatabase::do_open(io, node_path.to_str().unwrap(), opts).unwrap();
        let storage = edb
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap()
            .versioned_storage()
            .unwrap();
        storage
            .install_snapshot(Cursor::new(&inner_snap), Some(ap), Some(marker))
            .unwrap();
    };

    // Part A: Matching marker + baseline table succeeds, then corrupting `gen-1/__amphora_replica`
    // fails closed across `is_replica`, `inspect_source`, and `Machine::open`.
    let corrupt_path = dir.path().join("corrupt.db");
    install_node(&corrupt_path, &make_marker(Some(decl.clone())));
    assert_eq!(bootstrap::inspect_source(&corrupt_path, 1).unwrap(), decl);

    let marker_file = dir
        .path()
        .join("corrupt.db-versioned")
        .join("gen-1")
        .join("__amphora_replica");
    assert!(marker_file.exists());
    std::fs::write(&marker_file, b"\xff\xff\xffcorrupt_marker").unwrap();

    assert!(matches!(
        bootstrap::is_replica(&corrupt_path),
        Err(Refusal::Fenced(_))
    ));
    assert!(matches!(
        bootstrap::inspect_source(&corrupt_path, 1),
        Err(Refusal::Fenced(_))
    ));
    assert!(matches!(
        Machine::open(&corrupt_path, conf.clone()),
        Err(Refusal::Fenced(_))
    ));

    // Part B: Marker file declaring `None` contradicting `__amphora_baseline` fails closed.
    let mismatch_path = dir.path().join("mismatch.db");
    install_node(&mismatch_path, &make_marker(None));
    assert!(matches!(
        bootstrap::inspect_source(&mismatch_path, 1),
        Err(Refusal::Fenced(_))
    ));
    assert!(matches!(
        Machine::open(&mismatch_path, conf),
        Err(Refusal::Fenced(_))
    ));
}

/// R3 V1 P3 #1 (`RAFT-V7-S2A`, `CP-T1.8`): `Database::open_replicated` refuses populated legacy
/// Store `-wal2` segments and dangling `-wal2` symlinks without creating `-versioned` storage.
#[test]
fn s2a_r3_open_replicated_refuses_legacy_wal2_segment() {
    use amphora::database::Database;
    use amphora_api::{Refusal, replication::ReplicaConfig};
    use std::time::{Duration, Instant};

    let until = || Instant::now() + Duration::from_secs(30);
    let cfg = || ReplicaConfig {
        node_id: 1,
        voters: vec![1],
        learners: Vec::new(),
        bootstrap: None,
    };

    let dir = tempfile::tempdir().unwrap();
    let wal2_db = dir.path().join("wal2only.db");
    let wal2_log = dir.path().join("wal2only.raft.log");
    std::fs::write(dir.path().join("wal2only.db-wal2"), b"legacy-wal2-bytes").unwrap();

    let refused = Database::open_replicated(&wal2_db, &wal2_log, cfg(), until());
    assert!(
        matches!(refused, Err(Refusal::Invalid { ref what, .. }) if what == "database storage"),
        "expected Refusal::Invalid(database storage) for -wal2 segment, got {:?}",
        refused.as_ref().map(|_| "Ok")
    );
    assert!(!dir.path().join("wal2only.db-versioned").exists());
    assert!(!wal2_log.exists());

    #[cfg(unix)]
    {
        let dangling_db = dir.path().join("dangling.db");
        let dangling_log = dir.path().join("dangling.raft.log");
        std::os::unix::fs::symlink(
            dir.path().join("missing-target-wal2"),
            dir.path().join("dangling.db-wal2"),
        )
        .unwrap();
        let refused_sym = Database::open_replicated(&dangling_db, &dangling_log, cfg(), until());
        assert!(
            matches!(refused_sym, Err(Refusal::Invalid { ref what, .. }) if what == "database storage"),
            "expected Refusal::Invalid(database storage) for dangling -wal2 symlink, got {:?}",
            refused_sym.as_ref().map(|_| "Ok")
        );
        assert!(!dir.path().join("dangling.db-versioned").exists());
        assert!(!dangling_log.exists());
    }
}
