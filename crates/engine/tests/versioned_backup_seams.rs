//! Integration tests for `RAFT-V7-S1C` engine online backup & PITR seams
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; `AC-T1.12.1`, `AC-T1.12.4`, `T-T1.12.C8`,
//! `T-T1.12.X2`, `T-T1.3.1`, `AC-NS.2.1`).

#![cfg(not(shuttle))]

use amphora_engine::storage::versioned::blink::{Comparator, Descender};
use amphora_engine::storage::versioned::disk::{Disk, File, Simulated};
use amphora_engine::storage::versioned::durable::{
    CommitDurability, Database as VDatabase, RecoveryPaceHook, SnapshotReader, SNAPSHOT_V2_MAGIC,
};
use amphora_engine::storage::versioned::memory::{Capped, Source};
use amphora_engine::storage::versioned::pool::Room;
use amphora_engine::storage::versioned::redo::{
    self, CommitMeta, EpochMembers, Op, RecoveryCut, Tally, FLAG_HAS_COMMIT_SEC,
    FLAG_HAS_RAFT_INDEX, HEAD_V2,
};
use amphora_engine::storage::versioned::switch::{self, AppliedReadPoint, Storage, Switch};
use amphora_engine::{
    CheckpointMode, ConnectOpts, Database, LimboError, OpenOptions, PlatformIO, SqliteDialect,
    Value, IO,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

fn read_all_rows(db: &VDatabase, tree: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let snap = db.snapshot().unwrap();
    let mut d = Descender::new();
    let rows = db.scan(&mut d, &snap, tree, None, usize::MAX).unwrap();
    db.close_snapshot(snap);
    rows.into_iter().collect()
}

fn read_all_rows_via_export(storage: &Storage, tree: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut bytes = Vec::new();
    let _ = storage.export_consistent_base(&mut bytes).unwrap();
    let tmp_disk = Arc::new(Simulated::new(0, 1).unwrap());
    let reader = SnapshotReader::open(std::io::Cursor::new(bytes.as_slice())).unwrap();
    let _ = reader.install_to_disk(&*tmp_disk, None).unwrap();
    let vdb = VDatabase::open(tmp_disk, 128, 2, cmp).unwrap();
    read_all_rows(&vdb, tree)
}

fn exec_sql(
    conn: &Arc<amphora_engine::Connection>,
    sql: &str,
) -> Result<Vec<Vec<Value>>, LimboError> {
    let mut stmt = conn.prepare(sql)?;
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    })?;
    Ok(rows)
}

fn exec_sql_retry(conn: &Arc<amphora_engine::Connection>, sql: &str) -> Vec<Vec<Value>> {
    for _ in 0..256 {
        match exec_sql(conn, sql) {
            Ok(rows) => return rows,
            Err(
                LimboError::Busy
                | LimboError::BusySnapshot
                | LimboError::WriteWriteConflict
                | LimboError::SchemaUpdated
                | LimboError::SchemaConflict,
            ) => {
                let _ = exec_sql(conn, "ROLLBACK");
                std::thread::yield_now();
            }
            Err(other) => panic!("unexpected SQL error for `{sql}`: {other:?}"),
        }
    }
    panic!("exceeded retries for `{sql}`");
}

fn clone_sim_disk(src: &Simulated, lanes: usize) -> Arc<Simulated> {
    let dst = Arc::new(Simulated::new(0, lanes).unwrap());
    let mut files = vec![File::Data, File::Journal, File::JournalNext, File::Spill];
    for lane in 0..lanes {
        files.push(File::Redo { lane, turn: 0 });
        files.push(File::Redo { lane, turn: 1 });
    }
    for file in files {
        let len = src.len(file).unwrap();
        if len > 0 {
            let mut buf = vec![0u8; usize::try_from(len).unwrap()];
            let n = src.read_at(file, 0, &mut buf).unwrap();
            buf.truncate(n);
            dst.write_sync(file, 0, &buf).unwrap();
        }
    }
    dst
}

/// Piece 1 (`AC-T1.12.4`, `T-T1.3.1`):
/// Logical MVCC `export_consistent_base` is 100% tear-free under concurrent multi-row transactions
/// AND concurrent checkpoints, and acquires ZERO `publish_gate.write()` locks.
#[test]
fn s1c_tear_free_logical_mvcc_base_export_under_concurrent_txns_and_checkpoints() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("bank.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io.clone(),
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
    )
    .unwrap();
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    exec_sql_retry(
        &setup,
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)",
    );
    exec_sql_retry(&setup, "INSERT INTO accounts VALUES (1, 1000), (2, 1000)");
    let storage = setup.versioned_storage().expect("versioned storage active");

    // 1. Verify zero `publish_gate.write()` locks on `export_consistent_base`.
    let gate_writes_before = storage.publish_gate_write_count();
    let mut probe_buf = Vec::new();
    let probe_export = storage.export_consistent_base(&mut probe_buf).unwrap();
    let gate_writes_after = storage.publish_gate_write_count();
    assert_eq!(
        gate_writes_after, gate_writes_before,
        "export_consistent_base must pin snap_ts wait-free with ZERO publish_gate.write() locks"
    );
    assert!(probe_buf.starts_with(SNAPSHOT_V2_MAGIC));
    assert_eq!(probe_export.gen_id, 0);
    assert!(probe_export.snap_ts > 0);
    assert_eq!(probe_export.snap_raft_index, None);
    assert!(probe_export.header.schema_cookie > 0);
    assert!(probe_export.summary.total_rows >= 2);

    // 2. Concurrent multi-row atomic transfers + concurrent checkpoints while exporting bases.
    let stop = Arc::new(AtomicBool::new(false));
    let transfers_committed = Arc::new(AtomicUsize::new(0));
    let checkpoints_completed = Arc::new(AtomicUsize::new(0));
    let start_barrier = Arc::new(Barrier::new(6));

    let mut handles = Vec::new();
    for worker_id in 0..4usize {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let committed = Arc::clone(&transfers_committed);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            barrier.wait();
            let delta: i64 = if worker_id % 2 == 0 { 1 } else { -1 };
            while !stop.load(Ordering::Acquire) {
                let res = (|| -> Result<(), LimboError> {
                    exec_sql(&conn, "BEGIN")?;
                    exec_sql(
                        &conn,
                        &format!("UPDATE accounts SET bal = bal - ({delta}) WHERE id = 1"),
                    )?;
                    exec_sql(
                        &conn,
                        &format!("UPDATE accounts SET bal = bal + ({delta}) WHERE id = 2"),
                    )?;
                    exec_sql(&conn, "COMMIT")?;
                    Ok(())
                })();
                match res {
                    Ok(()) => {
                        committed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(
                        LimboError::Busy
                        | LimboError::BusySnapshot
                        | LimboError::WriteWriteConflict,
                    ) => {
                        let _ = exec_sql(&conn, "ROLLBACK");
                    }
                    Err(e) => panic!("unexpected concurrent transfer error: {e:?}"),
                }
            }
        }));
    }

    // Concurrent checkpointer hammering `checkpoint(Passive)` while bases export.
    {
        let storage = Arc::clone(&storage);
        let stop = Arc::clone(&stop);
        let ckpts = Arc::clone(&checkpoints_completed);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            while !stop.load(Ordering::Acquire) {
                if storage
                    .checkpoint(CheckpointMode::Passive {
                        upper_bound_inclusive: None,
                    })
                    .is_ok()
                {
                    ckpts.fetch_add(1, Ordering::Relaxed);
                }
                std::thread::yield_now();
            }
        }));
    }

    start_barrier.wait();

    let mut exported_bases: Vec<(Vec<u8>, u64)> = Vec::new();
    while exported_bases.len() < 12 {
        // Wait until writers have made progress before capturing the next base.
        if transfers_committed.load(Ordering::Relaxed) < exported_bases.len().saturating_mul(2) {
            std::thread::yield_now();
            continue;
        }
        let mut buf = Vec::new();
        let meta = storage.export_consistent_base(&mut buf).unwrap();
        assert!(buf.starts_with(SNAPSHOT_V2_MAGIC));
        assert_eq!(meta.gen_id, 0);
        exported_bases.push((buf, meta.snap_ts));
    }

    stop.store(true, Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }

    assert!(
        transfers_committed.load(Ordering::Relaxed) >= 20,
        "non-vacuity: concurrent 2-row writers must commit transactions during base exports"
    );
    assert!(
        checkpoints_completed.load(Ordering::Relaxed) > 0,
        "non-vacuity: concurrent checkpoints must execute during base exports"
    );

    // Restore EVERY exported base into a fresh DB and verify the atomic 2-row sum == 2000.
    let mut observed_bal1 = Vec::new();
    for (idx, (bytes, snap_ts)) in exported_bases.iter().enumerate() {
        let restore_dir = tempfile::tempdir().unwrap();
        let restore_path = restore_dir.path().join(format!("restored-{idx}.db"));
        let restore_db = Database::open(
            io.clone(),
            restore_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let conn = restore_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let restore_storage = conn.versioned_storage().unwrap();
        let (_, restored_meta) = restore_storage
            .install_snapshot(std::io::Cursor::new(bytes.as_slice()), None, None)
            .unwrap();
        assert_eq!(restored_meta.snap_ts, *snap_ts);
        let rows = exec_sql_retry(&conn, "SELECT id, bal FROM accounts ORDER BY id");
        assert_eq!(rows.len(), 2, "restored base {idx} must have both rows");
        let bal1 = match rows[0][1] {
            Value::Numeric(amphora_engine::Numeric::Integer(v)) => v,
            ref other => panic!("expected integer bal1, got {other:?}"),
        };
        let bal2 = match rows[1][1] {
            Value::Numeric(amphora_engine::Numeric::Integer(v)) => v,
            ref other => panic!("expected integer bal2, got {other:?}"),
        };
        assert_eq!(
            bal1 + bal2,
            2000,
            "base {idx} (snap_ts={snap_ts}) tore an atomic 2-row transfer: bal1={bal1}, bal2={bal2}"
        );
        observed_bal1.push(bal1);
    }
    assert!(
        observed_bal1.len() == 12,
        "all 12 concurrent bases restored and verified tear-free"
    );
}

/// Piece 2A (`AC-T1.12.1`, `AC-T1.12.4`, `T-T1.12.X2`):
/// Standalone causal `commit_sec` captured lock-free at commit publication survives delayed
/// `F_FULLFSYNC` and backward wall-clock skew (`second 1037` control), and legacy 41-byte v2
/// records remain readable.
#[test]
fn s1c_standalone_causal_commit_sec_survives_delayed_flush_and_clock_skew() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let fake_clock = Arc::new(AtomicU64::new(1036));

    let db = VDatabase::open(disk.clone(), 128, 1, cmp).unwrap();
    let clock_ref = Arc::clone(&fake_clock);
    db.set_commit_sec_clock(Arc::new(move || clock_ref.load(Ordering::Acquire)));

    let mut d = Descender::new();
    let l0 = db.lane();
    let l1 = db.lane();

    // Commit W1 at causal second 1036 WITHOUT flushing yet (simulates delayed F_FULLFSYNC).
    let mut tx1 = db.begin().unwrap();
    db.put(&mut d, &mut tx1, 0, b"k1", b"at-1036").unwrap();
    let ts1 = db.commit(tx1, &mut d, l0, false).unwrap();

    // Advance wall clock to 1037 and commit W2 WITHOUT flushing yet.
    fake_clock.store(1037, Ordering::Release);
    let mut tx2 = db.begin().unwrap();
    db.put(&mut d, &mut tx2, 0, b"k2", b"at-1037").unwrap();
    let ts2 = db.commit(tx2, &mut d, l1, false).unwrap();

    // Wall clock jumps to 1040 BEFORE delayed flush lands on disk.
    fake_clock.store(1040, Ordering::Release);
    db.sync().unwrap();

    // Now observe causal jump to 1040, then skew the local wall clock BACKWARD to 1035!
    assert_eq!(db.observe_causal_sec(1040), 1040);
    fake_clock.store(1035, Ordering::Release);

    // Commit W3 under backward-skewed clock 1035 -> MUST stamp causal commit_sec = 1040.
    let mut tx3 = db.begin().unwrap();
    db.put(&mut d, &mut tx3, 0, b"k3", b"after-jump-1040")
        .unwrap();
    let ts3 = db.commit(tx3, &mut d, l0, true).unwrap();

    // Inspect committed redo records read-only and verify exact header metadata.
    let shipped = db.read_committed_redo_records(0, None).unwrap();
    assert_eq!(shipped.len(), 3);
    assert_eq!(shipped[0].record.ts, ts1);
    assert_eq!(shipped[0].meta.commit_sec, Some(1036));
    assert_eq!(shipped[0].meta.raft_index, None);
    assert_ne!(shipped[0].flags & FLAG_HAS_COMMIT_SEC, 0);

    assert_eq!(shipped[1].record.ts, ts2);
    assert_eq!(shipped[1].meta.commit_sec, Some(1037));

    assert_eq!(shipped[2].record.ts, ts3);
    assert_eq!(shipped[2].meta.commit_sec, Some(1040));

    let segs = db.inspect_redo_segments().unwrap();
    let total_records: usize = segs.iter().map(|s| s.record_count).sum();
    assert_eq!(total_records, 3);
    let min_sec = segs.iter().filter_map(|s| s.min_commit_sec).min();
    let max_sec = segs.iter().filter_map(|s| s.max_commit_sec).max();
    assert_eq!(min_sec, Some(1036));
    assert_eq!(max_sec, Some(1040));

    drop(db);

    // Second 1037 control: W1 (1036) & W2 (1037) included even though flushed at 1040;
    // W3 (1040, committed under skewed wall clock 1035) MUST be excluded!
    let cut_1037_disk = clone_sim_disk(&disk, 2);
    {
        let recovered = VDatabase::open_recovering_through(
            cut_1037_disk.clone(),
            Room::Frames(128),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected order".into())),
            RecoveryCut::CommitSec(1037),
            None,
        )
        .unwrap();
        let rows = read_all_rows(&recovered, 0);
        assert_eq!(
            rows,
            BTreeMap::from([
                (b"k1".to_vec(), b"at-1036".to_vec()),
                (b"k2".to_vec(), b"at-1037".to_vec()),
            ])
        );
        assert_eq!(recovered.latest_commit_sec(), 1037);
    }
    // Reopen the cut-recovered disk normally: excluded W3 MUST NOT resurrect!
    cut_1037_disk.power_cut().unwrap();
    let reopened_1037 = VDatabase::open(cut_1037_disk, 128, 1, cmp).unwrap();
    assert_eq!(
        read_all_rows(&reopened_1037, 0),
        BTreeMap::from([
            (b"k1".to_vec(), b"at-1036".to_vec()),
            (b"k2".to_vec(), b"at-1037".to_vec()),
        ])
    );

    // Cut at 1036 -> only W1.
    let cut_1036_disk = clone_sim_disk(&disk, 2);
    let recovered_1036 = VDatabase::open_recovering_through(
        cut_1036_disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitSec(1036),
        None,
    )
    .unwrap();
    assert_eq!(
        read_all_rows(&recovered_1036, 0),
        BTreeMap::from([(b"k1".to_vec(), b"at-1036".to_vec())])
    );

    // Cut at 1040 -> all three writes present.
    let cut_1040_disk = clone_sim_disk(&disk, 2);
    let recovered_1040 = VDatabase::open_recovering_through(
        cut_1040_disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitSec(1040),
        None,
    )
    .unwrap();
    assert_eq!(read_all_rows(&recovered_1040, 0).len(), 3);

    // Backward compatibility: legacy 41-byte v2 redo records (no CommitMeta) open & cut by
    // CommitTs cleanly, while CommitSec fails closed with InvalidArgument instead of guessing.
    let legacy_disk = Arc::new(Simulated::new(0, 1).unwrap());
    {
        let ldb = VDatabase::open(legacy_disk.clone(), 64, 1, cmp).unwrap();
        let mut ld = Descender::new();
        let mut ltx = ldb.begin().unwrap();
        ldb.put(&mut ld, &mut ltx, 0, b"old", b"v2-41b").unwrap();
        ldb.commit(ltx, &mut ld, ldb.lane(), true).unwrap();
    }
    let raw_legacy = redo::read_raw_segment(&*legacy_disk, 0, 0).unwrap();
    assert!(raw_legacy.len() >= HEAD_V2);
    assert_eq!(
        raw_legacy[4] & (FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX),
        0
    );
    let legacy_entries = redo::read_committed_records(&*legacy_disk, 0, None).unwrap();
    assert_eq!(legacy_entries.len(), 1);
    assert_eq!(legacy_entries[0].meta, CommitMeta::default());
    let legacy_open = VDatabase::open_recovering_through(
        clone_sim_disk(&legacy_disk, 1),
        Room::Frames(64),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitTs(1),
        None,
    )
    .unwrap();
    assert_eq!(
        read_all_rows(&legacy_open, 0),
        BTreeMap::from([(b"old".to_vec(), b"v2-41b".to_vec())])
    );
    let legacy_sec_err = VDatabase::open_recovering_through(
        legacy_disk,
        Room::Frames(64),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitSec(1037),
        None,
    );
    assert!(
        matches!(legacy_sec_err, Err(LimboError::InvalidArgument(_))),
        "CommitSec cut over unstamped legacy v2 redo must fail closed InvalidArgument"
    );
}

/// Piece 2B (`AC-T1.12.4`, `T-T1.3.1`):
/// Replicated `apply_resolved_with_raft_index` persists deterministic `raft_index` identically
/// across leader and lagging follower regardless of local clocks, aligns `snap_raft_index` on
/// `export_consistent_base` & `install_snapshot`, and cuts deterministically by `RaftIndex`.
#[test]
fn s1c_replicated_apply_resolved_persists_deterministic_raft_index_across_replicas() {
    let leader_disk = Arc::new(Simulated::new(0, 2).unwrap());
    let follower_disk = Arc::new(Simulated::new(0, 2).unwrap());

    let leader = switch::open_with_disk("leader", false, None, Some(leader_disk)).unwrap();
    let follower =
        switch::open_with_disk("follower", false, None, Some(follower_disk.clone())).unwrap();

    // Divergent local clocks (2000 vs 9000): replicated redo headers must remain identical.
    leader.set_commit_sec_clock(Arc::new(|| 2000));
    follower.set_commit_sec_clock(Arc::new(|| 9000));

    let batches: Vec<(u64, Vec<Op>)> = vec![
        (
            10,
            vec![Op::Put {
                tree: 1,
                key: b"r10".to_vec(),
                value: b"val10".to_vec(),
            }],
        ),
        (
            11,
            vec![Op::Put {
                tree: 1,
                key: b"r11".to_vec(),
                value: b"val11".to_vec(),
            }],
        ),
        (
            12,
            vec![Op::Put {
                tree: 1,
                key: b"r12".to_vec(),
                value: b"val12".to_vec(),
            }],
        ),
        (
            13,
            vec![Op::Put {
                tree: 1,
                key: b"r13".to_vec(),
                value: b"val13".to_vec(),
            }],
        ),
    ];

    let mut ts_by_index = BTreeMap::new();
    let reader_switch = Switch::new(Arc::clone(&leader));
    let mut first_snap_pin = None;
    for (idx, ops) in &batches {
        let out_l = leader
            .apply_resolved_with_raft_index(ops, CommitDurability::SyncInline, Some(*idx))
            .unwrap();
        if first_snap_pin.is_none() {
            // Pin an MVCC read snapshot right after the first batch so historical `raft_index`
            // entries at `ts_10..=ts_13` remain live for MVCC readers while pinned.
            first_snap_pin = Some(reader_switch.enter_read_only_snap(None).unwrap());
        }
        let out_f = follower
            .apply_resolved_with_raft_index(ops, CommitDurability::SyncInline, Some(*idx))
            .unwrap();
        assert_eq!(out_l.raft_index, Some(*idx));
        assert_eq!(out_f.raft_index, Some(*idx));
        ts_by_index.insert(*idx, out_l.ts);
    }

    // Verify MVCC raft_index alignment at historical timestamps!
    for (&idx, &ts) in &ts_by_index {
        assert_eq!(leader.raft_index_at(ts), Some(idx));
    }
    drop(first_snap_pin);

    // Inspect committed redo records on both leader & lagging follower: identical raft_index,
    // zero wall-clock divergence (`commit_sec == None`, `FLAG_HAS_RAFT_INDEX` set).
    let leader_recs = leader.read_committed_redo_records(0, None).unwrap();
    let follower_recs = follower.read_committed_redo_records(0, None).unwrap();
    assert_eq!(leader_recs.len(), 4);
    assert_eq!(follower_recs.len(), 4);
    for (l, f) in leader_recs.iter().zip(follower_recs.iter()) {
        assert_eq!(l.meta.raft_index, f.meta.raft_index);
        assert_eq!(l.meta.commit_sec, None);
        assert_eq!(f.meta.commit_sec, None);
        assert_ne!(l.flags & FLAG_HAS_RAFT_INDEX, 0);
        assert_eq!(l.record.ops, f.record.ops);
    }
    let idxs: Vec<Option<u64>> = leader_recs.iter().map(|r| r.meta.raft_index).collect();
    assert_eq!(idxs, vec![Some(10), Some(11), Some(12), Some(13)]);

    // Export consistent base from leader -> snap_raft_index == Some(13), install onto fresh node.
    let mut base_bytes = Vec::new();
    let exported = leader.export_consistent_base(&mut base_bytes).unwrap();
    assert_eq!(exported.snap_raft_index, Some(13));
    assert_eq!(exported.gen_id, 0);

    let fresh_disk = Arc::new(Simulated::new(0, 2).unwrap());
    let fresh = switch::open_with_disk("fresh", false, None, Some(fresh_disk)).unwrap();
    let (new_gen, _) = fresh
        .install_snapshot(
            std::io::Cursor::new(base_bytes.as_slice()),
            Some(AppliedReadPoint {
                applied_index: 13,
                applied_term: 2,
                closed_micros: 0,
                mvcc_ts: exported.snap_ts,
                gen_id: 1,
            }),
            None,
        )
        .unwrap();
    assert_eq!(new_gen, 1);
    let mut reexport = Vec::new();
    let reexported = fresh.export_consistent_base(&mut reexport).unwrap();
    assert_eq!(reexported.gen_id, 1);
    assert_eq!(reexported.snap_raft_index, Some(13));

    // Cut-recover a clone of follower's disk at RaftIndex(11) -> keeps {r10, r11}, drops {r12, r13}.
    drop(follower);
    let cut_disk = clone_sim_disk(&follower_disk, 2);
    {
        let recovered = Storage::open_recovering_through(
            "follower-cut",
            false,
            None,
            Some(cut_disk.clone()),
            RecoveryCut::RaftIndex(11),
            None,
        )
        .unwrap();
        assert_eq!(recovered.latest_raft_index(), Some(11));
        let rows = read_all_rows_via_export(&recovered, 1);
        assert_eq!(
            rows,
            BTreeMap::from([
                (b"r10".to_vec(), b"val10".to_vec()),
                (b"r11".to_vec(), b"val11".to_vec()),
            ])
        );
    }
    // Reopen normally: r12 and r13 must never resurrect, and raft_index 11 persists via Journal.
    cut_disk.power_cut().unwrap();
    let reopened =
        switch::open_with_disk("follower-cut", false, None, Some(cut_disk.clone())).unwrap();
    assert_eq!(reopened.latest_raft_index(), Some(11));
    assert_eq!(read_all_rows_via_export(&reopened, 1).len(), 2);
    drop(reopened);

    // Asking for RaftIndex(10) when checkpoint already folded RaftIndex(11) fails closed!
    let past_ckpt = Storage::open_recovering_through(
        "follower-cut-past",
        false,
        None,
        Some(cut_disk),
        RecoveryCut::RaftIndex(10),
        None,
    );
    assert!(
        matches!(past_ckpt, Err(LimboError::InvalidArgument(_))),
        "RaftIndex cut preceding checkpoint raft_index must fail closed"
    );
}

/// Piece 3 (`AC-T1.12.1`, `T-T1.3.1`):
/// Lock-free `pin_redo_floor` prevents `redo.cut` from truncating pinned redo turns across
/// multiple checkpoints, supports `advance()`, handles >64 concurrent pins (inline + overflow),
/// and releasing all pins immediately allows the next checkpoint to reclaim redo segments to 0B.
#[test]
fn s1c_lock_free_pin_redo_floor_prevents_cut_and_reclaims_on_drop() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let db = VDatabase::open(disk, 128, 1, cmp).unwrap();
    db.enable_commit_sec_clock();
    let mut d = Descender::new();
    let lane = db.lane();

    // Commit batch 1 (ts 1..=10) onto turn 0.
    let mut first_ts = 0u64;
    let mut ts10 = 0u64;
    for i in 1..=10u64 {
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &i.to_be_bytes(), &[b'A'; 64])
            .unwrap();
        let ts = db.commit(tx, &mut d, lane, true).unwrap();
        if i == 1 {
            first_ts = ts;
        }
        ts10 = ts;
    }

    let bytes_before_pin: u64 = db
        .inspect_redo_segments()
        .unwrap()
        .iter()
        .map(|s| s.byte_len)
        .sum();
    assert!(bytes_before_pin > 0);

    // Pin redo floor at first_ts -> checkpoint MUST NOT truncate turn 0.
    let mut pin = db.pin_redo_floor(first_ts);
    assert_eq!(db.active_redo_pins(), 1);
    assert_eq!(db.min_pinned_redo_floor(), Some(first_ts));

    db.checkpoint().unwrap();
    let segs_after_ckpt1 = db.inspect_redo_segments().unwrap();
    let turn0_bytes: u64 = segs_after_ckpt1
        .iter()
        .filter(|s| s.turn == 0)
        .map(|s| s.byte_len)
        .sum();
    assert_eq!(
        turn0_bytes, bytes_before_pin,
        "pinned turn 0 MUST NOT be truncated by checkpoint"
    );
    assert_eq!(db.read_committed_redo_records(0, None).unwrap().len(), 10);

    // Commit batch 2 (11..=20) onto turn 1 and run another checkpoint while pin still holds turn 0.
    let mut ts11 = 0u64;
    for i in 11..=20u64 {
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &i.to_be_bytes(), &[b'B'; 64])
            .unwrap();
        let ts = db.commit(tx, &mut d, lane, true).unwrap();
        if i == 11 {
            ts11 = ts;
        }
    }
    db.checkpoint().unwrap();

    // Both turns preserved and all 20 records readable!
    assert_eq!(db.read_committed_redo_records(0, None).unwrap().len(), 20);

    // Advance pin past turn 0 (`ts11 > ts10`): next checkpoint MUST immediately reclaim turn 0
    // while keeping turn 1 (`11..=20`) intact!
    pin.advance(ts11);
    assert_eq!(pin.floor_ts(), ts11);
    assert_eq!(db.min_pinned_redo_floor(), Some(ts11));
    db.checkpoint().unwrap();

    let segs_after_advance = db.inspect_redo_segments().unwrap();
    let turn0_after_advance: u64 = segs_after_advance
        .iter()
        .filter(|s| s.turn == 0)
        .map(|s| s.byte_len)
        .sum();
    let turn1_after_advance: u64 = segs_after_advance
        .iter()
        .filter(|s| s.turn == 1)
        .map(|s| s.byte_len)
        .sum();
    assert_eq!(
        turn0_after_advance, 0,
        "advancing pin past turn 0 must allow checkpoint to reclaim turn 0 immediately"
    );
    assert!(
        turn1_after_advance > 0,
        "turn 1 still holds commits >= ts11 and must remain pinned"
    );
    assert_eq!(
        db.read_committed_redo_records(ts10, None).unwrap().len(),
        10
    );

    // Stress >64 simultaneous pins (exercising inline slots AND overflow list) with zero leaks.
    {
        let mut extra_pins = Vec::new();
        for k in 0..80u64 {
            extra_pins.push(db.pin_redo_floor(ts11 + k));
        }
        assert_eq!(db.active_redo_pins(), 81);
        assert_eq!(db.min_pinned_redo_floor(), Some(ts11));
        drop(extra_pins);
    }
    assert_eq!(db.active_redo_pins(), 1);
    assert_eq!(db.min_pinned_redo_floor(), Some(ts11));

    // Drop the last pin -> active_redo_pins == 0, next checkpoint (with zero new writes!) reclaims
    // turn 1 completely to 0 bytes.
    drop(pin);
    assert_eq!(db.active_redo_pins(), 0);
    assert_eq!(db.min_pinned_redo_floor(), None);

    db.checkpoint().unwrap();
    let final_redo_bytes: u64 = db
        .inspect_redo_segments()
        .unwrap()
        .iter()
        .map(|s| s.byte_len)
        .sum();
    assert_eq!(
        final_redo_bytes, 0,
        "dropping last redo floor pin must allow immediate full reclamation on next checkpoint"
    );
}

/// Piece 4 (`AC-T1.12.4`, `T-T1.12.C8`, `T-T1.3.1`):
/// Seal-aware exact-cut recovery validates complete multi-lane epoch seals (`9, 12, 13` / seal `14`)
/// BEFORE selecting the logical cut (`CommitTs` / `CommitSec`), rejects partially-sealed and
/// unsealed epochs, authenticates every bit of 49B/57B headers, and drives `pace_hook` step-by-step.
#[test]
fn s1c_seal_aware_exact_cut_recovery_9_12_13_seal_14_and_paced_restore() {
    // 1. Seed a durable checkpoint at ts = 7 (commit_sec = 1035) with keys k1..=k7.
    let base_disk = Arc::new(Simulated::new(0, 2).unwrap());
    let mut base_expected = BTreeMap::new();
    {
        let db = VDatabase::open(base_disk.clone(), 128, 1, cmp).unwrap();
        db.set_commit_sec_clock(Arc::new(|| 1035));
        let mut d = Descender::new();
        let lane = db.lane();
        for i in 1..=7u64 {
            let k = format!("k{i}").into_bytes();
            let v = format!("v{i}").into_bytes();
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, &k, &v).unwrap();
            let ts = db.commit(tx, &mut d, lane, true).unwrap();
            assert_eq!(ts, i);
            base_expected.insert(k, v);
        }
        assert_eq!(db.checkpoint().unwrap(), 7);
    }

    let put_op = |n: u64| {
        vec![Op::Put {
            tree: 0,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };
    let m9 = redo::encode_epoch_member_with_meta(
        9,
        &put_op(9),
        CommitMeta {
            commit_sec: Some(1036),
            raft_index: None,
        },
    )
    .unwrap();
    let m12 = redo::encode_epoch_member_with_meta(
        12,
        &put_op(12),
        CommitMeta {
            commit_sec: Some(1037),
            raft_index: None,
        },
    )
    .unwrap();
    let m13 = redo::encode_epoch_member_with_meta(
        13,
        &put_op(13),
        CommitMeta {
            commit_sec: Some(1040),
            raft_index: None,
        },
    )
    .unwrap();
    let seal14 = redo::encode(
        14,
        &[Op::EpochSeal {
            from_ts: 7,
            members: EpochMembers {
                floor: 7,
                split_ts: 7,
                below: Tally::default(),
                above: redo::tally([m9.as_slice(), m12.as_slice(), m13.as_slice()]).unwrap(),
            },
        }],
    )
    .unwrap();
    let s15 = redo::encode_with_meta(
        15,
        &put_op(15),
        CommitMeta {
            commit_sec: Some(1041),
            raft_index: None,
        },
    )
    .unwrap();

    // Exhaustive single-bit flip check across extended 57-byte header (`commit_sec` + `raft_index`).
    let rec57 = redo::encode_with_meta(
        21,
        &put_op(21),
        CommitMeta {
            commit_sec: Some(1037),
            raft_index: Some(99),
        },
    )
    .unwrap();
    assert_eq!(rec57[4], FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX);
    for byte_idx in 0..57usize {
        for bit in 0..8u8 {
            let mut flipped = rec57.clone();
            flipped[byte_idx] ^= 1u8 << bit;
            assert!(
                matches!(redo::decode_sealed(&flipped), Err(LimboError::Corrupt(_))),
                "decode_sealed must reject bit flip at byte {byte_idx} bit {bit} of 57B header"
            );
        }
    }

    // Subtest A: Intact 9, 12, 13 / seal 14 + serial 15 -> cut at CommitTs(12) with paced hook!
    let intact_disk = clone_sim_disk(&base_disk, 2);
    let lane0_bytes = [m9.clone(), m13.clone(), seal14.clone(), s15].concat();
    intact_disk
        .write_sync(File::Redo { lane: 0, turn: 1 }, 0, &lane0_bytes)
        .unwrap();
    intact_disk
        .write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
        .unwrap();

    // Deterministic mid-replay pacing check (T-T1.12.C8): pause on step 1, verify step 2 waits,
    // then release with zero timers.
    let pace_state = Arc::new((Mutex::new((0usize, 0u64, false, false)), Condvar::new()));
    let hook_state = Arc::clone(&pace_state);
    let pace_hook: RecoveryPaceHook = Arc::new(move |bytes| {
        let (lock, cv) = &*hook_state;
        let mut st = lock.lock().unwrap();
        st.0 += 1;
        st.1 += bytes;
        if st.0 == 1 {
            st.2 = true; // paused at step 1
            cv.notify_all();
            while !st.3 {
                st = cv.wait(st).unwrap();
            }
        }
    });

    let cut12_disk = clone_sim_disk(&intact_disk, 2);
    let cut12_for_thread = cut12_disk.clone();
    let restore_thread = std::thread::spawn(move || {
        VDatabase::open_recovering_through(
            cut12_for_thread,
            Room::Frames(128),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected order".into())),
            RecoveryCut::CommitTs(12),
            Some(pace_hook),
        )
    });

    // Wait on fact: step 1 entered and paused before step 2.
    {
        let (lock, cv) = &*pace_state;
        let mut st = lock.lock().unwrap();
        while !st.2 {
            st = cv.wait(st).unwrap();
        }
        assert_eq!(st.0, 1, "pace hook must pause cleanly after step 1");
        assert_eq!(st.1, u64::try_from(m9.len()).unwrap());
        st.3 = true;
        cv.notify_all();
    }

    let db12 = restore_thread.join().unwrap().unwrap();
    {
        let (lock, _) = &*pace_state;
        let st = lock.lock().unwrap();
        assert_eq!(st.0, 2, "must pace exactly 2 kept records (m9 and m12)");
        assert_eq!(
            st.1,
            u64::try_from(m9.len() + m12.len()).unwrap(),
            "paced bytes must equal exact on-disk byte width of m9 + m12"
        );
    }
    let mut want_12 = base_expected.clone();
    want_12.insert(b"k9".to_vec(), b"v9".to_vec());
    want_12.insert(b"k12".to_vec(), b"v12".to_vec());
    assert_eq!(read_all_rows(&db12, 0), want_12);
    assert_eq!(db12.newest(), 12);
    drop(db12);

    // Power-cut + normal reopen MUST keep {k1..k7, k9, k12} and NEVER lose m9/m12 or resurrect 13/15!
    cut12_disk.power_cut().unwrap();
    let reopened12 = VDatabase::open(cut12_disk, 128, 1, cmp).unwrap();
    assert_eq!(read_all_rows(&reopened12, 0), want_12);
    assert_eq!(reopened12.newest(), 12);

    // Subtest B: Intact 9, 12, 13 / seal 14 -> cut at CommitSec(1037) keeps {9, 12}, excludes {13, 15}.
    let sec_disk = clone_sim_disk(&intact_disk, 2);
    let db_sec = VDatabase::open_recovering_through(
        sec_disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitSec(1037),
        None,
    )
    .unwrap();
    assert_eq!(read_all_rows(&db_sec, 0), want_12);

    // Subtest C: Partially-sealed epoch (member 13 dropped by power cut, leaving m9 + seal14 on
    // lane 0 and m12 on lane 1) -> cut at CommitTs(12) MUST NOT admit m9 or m12!
    let partial_disk = clone_sim_disk(&base_disk, 2);
    let partial_lane0 = [m9.clone(), seal14].concat();
    partial_disk
        .write_sync(File::Redo { lane: 0, turn: 1 }, 0, &partial_lane0)
        .unwrap();
    partial_disk
        .write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
        .unwrap();
    let db_partial = VDatabase::open_recovering_through(
        partial_disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitTs(12),
        None,
    )
    .unwrap();
    assert_eq!(
        read_all_rows(&db_partial, 0),
        base_expected,
        "partially-sealed epoch missing m13 must NEVER admit m9 or m12 at cut 12"
    );
    assert_eq!(db_partial.newest(), 7);

    // Subtest D: Unsealed epoch (m9, m12, m13 present with NO seal 14) -> cut at CommitTs(13)
    // MUST NOT admit any unsealed member!
    let unsealed_disk = clone_sim_disk(&base_disk, 2);
    let unsealed_lane0 = [m9, m13].concat();
    unsealed_disk
        .write_sync(File::Redo { lane: 0, turn: 1 }, 0, &unsealed_lane0)
        .unwrap();
    unsealed_disk
        .write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
        .unwrap();
    let db_unsealed = VDatabase::open_recovering_through(
        unsealed_disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitTs(13),
        None,
    )
    .unwrap();
    assert_eq!(
        read_all_rows(&db_unsealed, 0),
        base_expected,
        "unsealed multi-lane epoch must NEVER admit any member even when ts <= cut"
    );
    assert_eq!(db_unsealed.newest(), 7);

    // Subtest E: Cut below checkpoint ts (6 < 7) fails closed with InvalidArgument.
    let err_below = VDatabase::open_recovering_through(
        intact_disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected order".into())),
        RecoveryCut::CommitTs(6),
        None,
    );
    assert!(matches!(err_below, Err(LimboError::InvalidArgument(_))));
}

/// Piece 5 (`AC-NS.2.1`, `AC-T1.12.1`):
/// Verifies SQL commits on unified `GroupFlusher` stamp `commit_sec` into redo record headers
/// through `Storage` out of the box and support full SQL PITR recovery via `open_recovering_through`.
#[test]
fn s1c_sql_unified_group_flusher_stamps_commit_sec_and_supports_pitr_cut() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("sql_pitr.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let fake_clock = Arc::new(AtomicU64::new(1036));

    {
        let db = Database::open(
            io.clone(),
            db_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        let c = Arc::clone(&fake_clock);
        storage.set_commit_sec_clock(Arc::new(move || c.load(Ordering::Acquire)));

        exec_sql_retry(&conn, "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)");
        exec_sql_retry(&conn, "INSERT INTO kv VALUES (1, 'at-1036')");

        fake_clock.store(1037, Ordering::Release);
        exec_sql_retry(&conn, "INSERT INTO kv VALUES (2, 'at-1037')");

        fake_clock.store(1040, Ordering::Release);
        exec_sql_retry(&conn, "INSERT INTO kv VALUES (3, 'at-1040')");

        let stats = storage.durable_flusher_stats();
        assert!(
            stats.flushes > 0,
            "SQL Full commits must flow through unified GroupFlusher"
        );
        let recs = storage.read_committed_redo_records(0, None).unwrap();
        assert!(
            recs.iter().all(|r| r.meta.commit_sec.is_some()),
            "every standalone SQL commit must carry causal commit_sec in its redo header"
        );
    }

    // Cut-recover through second 1037 via Storage::open_recovering_through, then open via SQL.
    {
        let cut_storage = Storage::open_recovering_through(
            db_path.to_str().unwrap(),
            false,
            None,
            None,
            RecoveryCut::CommitSec(1037),
            None,
        )
        .unwrap();
        assert_eq!(cut_storage.latest_commit_sec(), 1037);
    }

    let reopened = Database::open(
        io,
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
    )
    .unwrap();
    let conn = reopened
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let rows = exec_sql_retry(&conn, "SELECT k, v FROM kv ORDER BY k");
    assert_eq!(
        rows.len(),
        2,
        "cut at 1037 must keep keys 1 and 2 and drop key 3"
    );
    assert_eq!(rows[0][1], Value::from_text("at-1036".to_string()));
    assert_eq!(rows[1][1], Value::from_text("at-1037".to_string()));
}

/// Regression (`V1 #1`, `V1 #4`, `AC-T1.12.1`):
/// Hand-over-hand `RedoFloorPin` transfer (`pin_b` acquired before `pin_a` dropped) must remain
/// strictly linearizable so `min_pinned_redo_floor` NEVER rises above `1` and `Redo::cut` NEVER
/// truncates the pinned turn; and `Storage::pin_redo_floor` / `pin_redo_floor_on_gen` must keep
/// `gen-<old>/` alive on disk across `Storage::install_snapshot` until the pin drops.
#[test]
fn s1c_fix_linearizable_redo_floor_pin_handover_and_gen_retention() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let db = Arc::new(VDatabase::open(disk, 128, 1, cmp).unwrap());
    let mut d = Descender::new();
    let lane = db.lane();
    for i in 1..=10u64 {
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &i.to_be_bytes(), &[b'A'; 64])
            .unwrap();
        db.commit(tx, &mut d, lane, true).unwrap();
    }
    let pin_a = db.pin_redo_floor(1);
    assert_eq!(db.checkpoint().unwrap(), 10);

    let turn0_before: u64 = db
        .inspect_redo_segments()
        .unwrap()
        .iter()
        .filter(|s| s.turn == 0)
        .map(|s| s.byte_len)
        .sum();
    assert!(turn0_before > 0);

    let dummies: Vec<_> = (0..70).map(|_| db.pin_redo_floor(1000)).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let db_t = Arc::clone(&db);
    let stop_t = Arc::clone(&stop);
    let pinner = std::thread::spawn(move || {
        let mut cur = pin_a;
        while !stop_t.load(Ordering::Acquire) {
            let next = db_t.pin_redo_floor(1);
            drop(cur);
            cur = next;
        }
        drop(cur);
    });

    for iter in 0..1000u64 {
        assert_eq!(
            db.min_pinned_redo_floor(),
            Some(1),
            "hand-over-hand pin lost floor=1 at iter {iter}"
        );
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &(100 + iter).to_be_bytes(), b"x")
            .unwrap();
        db.commit(tx, &mut d, lane, false).unwrap();
        let _ = db.checkpoint();
    }
    stop.store(true, Ordering::Release);
    pinner.join().unwrap();
    drop(dummies);

    let turn0_after: u64 = db
        .inspect_redo_segments()
        .unwrap()
        .iter()
        .filter(|s| s.turn == 0)
        .map(|s| s.byte_len)
        .sum();
    assert_eq!(turn0_after, turn0_before);
    assert_eq!(db.read_committed_redo_records(0, None).unwrap().len(), 10);

    // Generation retention across `Storage::install_snapshot` swap `gen-1 -> gen-2`.
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("gen_pin.db");
    let db_str = db_path.to_str().unwrap();
    let storage = switch::open(db_str, false, None).unwrap();
    storage
        .apply_resolved(
            &[Op::Put {
                tree: 1,
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            }],
            CommitDurability::SyncInline,
        )
        .unwrap();
    let mut snap1 = Vec::new();
    let _ = storage.export_consistent_base(&mut snap1).unwrap();
    let (g1, _) = storage
        .install_snapshot(std::io::Cursor::new(snap1.as_slice()), None, None)
        .unwrap();
    assert_eq!(g1, 1);
    storage
        .apply_resolved(
            &[Op::Put {
                tree: 1,
                key: b"b".to_vec(),
                value: b"2".to_vec(),
            }],
            CommitDurability::SyncInline,
        )
        .unwrap();
    assert!(storage.pin_redo_floor_on_gen(0, 1).is_none());
    let pin = storage.pin_redo_floor_on_gen(1, 1).unwrap();
    assert_eq!(pin.gen_id(), 1);
    let gen1_dir = std::path::PathBuf::from(format!("{db_str}-versioned")).join("gen-1");
    assert!(gen1_dir.exists());

    let mut snap2 = Vec::new();
    let _ = storage.export_consistent_base(&mut snap2).unwrap();
    let (g2, _) = storage
        .install_snapshot(std::io::Cursor::new(snap2.as_slice()), None, None)
        .unwrap();
    assert_eq!(g2, 2);
    assert!(
        gen1_dir.exists(),
        "gen-1 must remain on disk while RedoFloorPin(gen_id=1) is held"
    );
    assert!(storage.pin_redo_floor_on_gen(1, 1).is_none());
    drop(pin);
    assert!(
        !gen1_dir.exists(),
        "gen-1 must be unlinked once the final RedoFloorPin on gen-1 drops"
    );
}

/// Regression (`V1 #2`, `AC-T1.12.1`):
/// Holding a `RedoFloorPin` over a turn `>= checkpoint_threshold` must NOT trigger a checkpoint on
/// every subsequent tiny commit.
#[test]
fn s1c_fix_redo_floor_pin_no_checkpoint_storm() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let db = VDatabase::open(disk.clone(), 128, 1, cmp).unwrap();
    let mut d = Descender::new();
    let lane = db.lane();

    let _pin = db.pin_redo_floor(1);
    for i in 1..=200u64 {
        let mut tx = db.begin().unwrap();
        let mut val = [b'X'; 128];
        val[..8].copy_from_slice(&i.to_le_bytes());
        db.put(&mut d, &mut tx, 0, b"hot-key", &val).unwrap();
        db.commit(tx, &mut d, lane, false).unwrap();
    }
    db.checkpoint().unwrap();

    let syncs_before = disk.sync_count();
    for i in 100..120u64 {
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, b"hot-key", &i.to_le_bytes())
            .unwrap();
        db.commit(tx, &mut d, lane, false).unwrap();
    }
    assert_eq!(
        disk.sync_count().saturating_sub(syncs_before),
        0,
        "20 tiny Unflushed commits under RedoFloorPin must trigger 0 checkpoints"
    );
}

/// Regression (`V2 #1`, `AC-T1.12.1`, `AC-T1.12.4`):
/// `read_committed_records` / `read_committed_redo_records` must validate `Op::EpochSeal` from the
/// durable checkpoint floor BEFORE filtering `ts > after_ts`, and return a typed gap error when
/// pre-checkpoint redo turns covering `(after_ts..=checkpoint_ts]` were already truncated.
#[test]
fn s1c_fix_read_committed_records_mid_epoch_cursor_and_gap_error() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    {
        let db = VDatabase::open(disk.clone(), 128, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();
        for i in 1..=7u64 {
            let mut tx = db.begin().unwrap();
            db.put(
                &mut d,
                &mut tx,
                0,
                format!("k{i}").as_bytes(),
                format!("v{i}").as_bytes(),
            )
            .unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
        assert_eq!(db.checkpoint().unwrap(), 7);
    }
    let put_op = |n: u64| {
        vec![Op::Put {
            tree: 0,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };
    let m9 = redo::encode_epoch_member(9, &put_op(9)).unwrap();
    let m12 = redo::encode_epoch_member(12, &put_op(12)).unwrap();
    let m13 = redo::encode_epoch_member(13, &put_op(13)).unwrap();
    let seal14 = redo::encode(
        14,
        &[Op::EpochSeal {
            from_ts: 7,
            members: EpochMembers {
                floor: 7,
                split_ts: 7,
                below: Tally::default(),
                above: redo::tally([m9.as_slice(), m12.as_slice(), m13.as_slice()]).unwrap(),
            },
        }],
    )
    .unwrap();
    let s15 = redo::encode(15, &put_op(15)).unwrap();

    let l0_phase1 = [m9, m13, seal14].concat();
    disk.write_sync(File::Redo { lane: 0, turn: 1 }, 0, &l0_phase1)
        .unwrap();
    disk.write_sync(File::Redo { lane: 1, turn: 1 }, 0, &m12)
        .unwrap();

    let poll1: Vec<u64> = redo::read_committed_records(&*disk, 7, None)
        .unwrap()
        .into_iter()
        .map(|e| e.record.ts)
        .collect();
    assert_eq!(poll1, vec![9, 12, 13]);

    disk.write_sync(
        File::Redo { lane: 0, turn: 1 },
        u64::try_from(l0_phase1.len()).unwrap(),
        &s15,
    )
    .unwrap();

    for (after_ts, want) in [
        (7u64, vec![9u64, 12, 13, 15]),
        (9, vec![12, 13, 15]),
        (12, vec![13, 15]),
        (13, vec![15]),
    ] {
        let raw_got: Vec<u64> = redo::read_committed_records(&*disk, after_ts, None)
            .unwrap()
            .into_iter()
            .map(|e| e.record.ts)
            .collect();
        assert_eq!(raw_got, want, "raw read_committed_records({after_ts})");
    }

    let live_db = VDatabase::open(disk, 128, 1, cmp).unwrap();
    for (after_ts, want) in [
        (9u64, vec![12u64, 13, 15]),
        (12, vec![13, 15]),
        (13, vec![15]),
    ] {
        let got: Vec<u64> = live_db
            .read_committed_redo_records(after_ts, None)
            .unwrap()
            .into_iter()
            .map(|e| e.record.ts)
            .collect();
        assert_eq!(got, want, "live read_committed_redo_records({after_ts})");
    }

    // Truncated pre-checkpoint history (`checkpoint@5`, turn 0 cut, commits 6..=8 on turn 1):
    // cursor `after_ts=0` MUST return typed InvalidArgument gap error; `after_ts=5` returns [6,7,8].
    let disk2 = Arc::new(Simulated::new(0, 2).unwrap());
    let db2 = VDatabase::open(disk2, 128, 1, cmp).unwrap();
    let mut d = Descender::new();
    let l0 = db2.lane();
    for i in 1..=5u64 {
        let mut tx = db2.begin().unwrap();
        db2.put(&mut d, &mut tx, 0, format!("a{i}").as_bytes(), b"v")
            .unwrap();
        db2.commit(tx, &mut d, l0, true).unwrap();
    }
    assert_eq!(db2.checkpoint().unwrap(), 5);
    for i in 6..=8u64 {
        let mut tx = db2.begin().unwrap();
        db2.put(&mut d, &mut tx, 0, format!("a{i}").as_bytes(), b"v")
            .unwrap();
        db2.commit(tx, &mut d, l0, true).unwrap();
    }
    assert!(matches!(
        db2.read_committed_redo_records(0, None),
        Err(LimboError::InvalidArgument(_))
    ));
    let from_ckpt: Vec<u64> = db2
        .read_committed_redo_records(5, None)
        .unwrap()
        .into_iter()
        .map(|e| e.record.ts)
        .collect();
    assert_eq!(from_ckpt, vec![6, 7, 8]);
}

/// Regression (`V2 #2`, `AC-T1.12.4`, `safe-to-rerun`):
/// Power cut at ANY sync boundary during `open_recovering_through` (after Step 1a Journal sync,
/// after Step 1b File::Data sync, after partial redo lane sync, or on an empty-records cut back to
/// checkpoint `ts`) must NEVER resurrect excluded post-cut transactions on subsequent normal open,
/// and subsequent new writes after recovery must survive reopen cleanly.
#[test]
fn s1c_fix_exact_cut_crash_safe_across_all_sync_boundaries() {
    struct FailOnNthSync {
        inner: Arc<Simulated>,
        fail_on_sync: usize,
        syncs: AtomicUsize,
        failed: AtomicBool,
    }
    impl Disk for FailOnNthSync {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(
            &self,
            file: File,
            offset: u64,
            buf: &mut [u8],
        ) -> amphora_engine::Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> amphora_engine::Result<()> {
            let n = self.syncs.fetch_add(1, Ordering::AcqRel) + 1;
            if n == self.fail_on_sync {
                self.failed.store(true, Ordering::Release);
                return Err(LimboError::InternalError("injected power cut".into()));
            }
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> amphora_engine::Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> amphora_engine::Result<()> {
            self.inner.truncate(file, len)
        }
    }

    // Build source with k1@1036, k2@1037, k3@1040.
    let base_sim = Arc::new(Simulated::new(0, 2).unwrap());
    {
        let fake_clock = Arc::new(AtomicU64::new(1036));
        let db = VDatabase::open(base_sim.clone(), 128, 1, cmp).unwrap();
        let c = Arc::clone(&fake_clock);
        db.set_commit_sec_clock(Arc::new(move || c.load(Ordering::Acquire)));
        let mut d = Descender::new();
        let l0 = db.lane();
        for (k, sec) in [(b"k1".as_slice(), 1036u64), (b"k2", 1037), (b"k3", 1040)] {
            fake_clock.store(sec, Ordering::Release);
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, k, b"v").unwrap();
            db.commit(tx, &mut d, l0, true).unwrap();
        }
    }

    // Fault EVERY sync point 1..=12 during CommitSec(1037).
    let mut saw_cut_completed = false;
    for fail_at in 1..=12usize {
        let sim = clone_sim_disk(&base_sim, 2);
        let fault = Arc::new(FailOnNthSync {
            inner: sim.clone(),
            fail_on_sync: fail_at,
            syncs: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
        });
        let res = VDatabase::open_recovering_through(
            fault.clone(),
            Room::Frames(128),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
            RecoveryCut::CommitSec(1037),
            None,
        );
        if !fault.failed.load(Ordering::Acquire) {
            assert!(res.is_ok());
            saw_cut_completed = true;
            break;
        }
        assert!(res.is_err());
        sim.power_cut().unwrap();
        let reopened = VDatabase::open(sim.clone(), 128, 1, cmp).unwrap();
        let rows = read_all_rows(&reopened, 0);
        // Either cut had not committed yet (pre-cut: all 3 rows, retryable) OR cut committed
        // durably (`k1, k2` ONLY — `k3` MUST NEVER resurrect on top of a cut checkpoint!).
        if reopened.newest() == 2 {
            assert!(!rows.contains_key(b"k3".as_slice()));
            assert_eq!(rows.len(), 2);
            // Verify new writes after recovery from `cut_pending` survive power cut + reopen.
            let mut d = Descender::new();
            let lane = reopened.lane();
            let mut tx = reopened.begin().unwrap();
            reopened
                .put(&mut d, &mut tx, 0, b"k4", b"after-cut")
                .unwrap();
            reopened.commit(tx, &mut d, lane, true).unwrap();
            drop(reopened);
            sim.power_cut().unwrap();
            let final_db = VDatabase::open(sim, 128, 1, cmp).unwrap();
            let final_rows = read_all_rows(&final_db, 0);
            assert_eq!(
                final_rows.get(b"k4".as_slice()),
                Some(&b"after-cut".to_vec())
            );
            assert!(!final_rows.contains_key(b"k3".as_slice()));
        } else {
            assert_eq!(reopened.newest(), 3);
        }
    }
    assert!(saw_cut_completed);

    // Also verify empty-records cut back to checkpoint `ts=1` (where `replay.records.is_empty()`).
    let ckpt_sim = Arc::new(Simulated::new(0, 2).unwrap());
    {
        let fake_clock = Arc::new(AtomicU64::new(1036));
        let db = VDatabase::open(ckpt_sim.clone(), 128, 1, cmp).unwrap();
        let c = Arc::clone(&fake_clock);
        db.set_commit_sec_clock(Arc::new(move || c.load(Ordering::Acquire)));
        let mut d = Descender::new();
        let l0 = db.lane();
        let mut tx1 = db.begin().unwrap();
        db.put(&mut d, &mut tx1, 0, b"k1", b"1036").unwrap();
        db.commit(tx1, &mut d, l0, true).unwrap();
        assert_eq!(db.checkpoint().unwrap(), 1);
        fake_clock.store(1040, Ordering::Release);
        let mut tx2 = db.begin().unwrap();
        db.put(&mut d, &mut tx2, 0, b"k2", b"1040-excluded")
            .unwrap();
        db.commit(tx2, &mut d, l0, true).unwrap();
    }
    for fail_at in 2..=8usize {
        let sim = clone_sim_disk(&ckpt_sim, 2);
        let fault = Arc::new(FailOnNthSync {
            inner: sim.clone(),
            fail_on_sync: fail_at,
            syncs: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
        });
        let res = VDatabase::open_recovering_through(
            fault.clone(),
            Room::Frames(128),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
            RecoveryCut::CommitSec(1037),
            None,
        );
        if !fault.failed.load(Ordering::Acquire) {
            assert!(res.is_ok());
            break;
        }
        sim.power_cut().unwrap();
        let reopened = VDatabase::open(sim, 128, 1, cmp).unwrap();
        let rows = read_all_rows(&reopened, 0);
        if reopened.newest() == 1 {
            assert!(!rows.contains_key(b"k2".as_slice()));
            assert_eq!(rows.len(), 1);
        }
    }
}

/// Regression (`V1 #3`, `V2 #3`, `AC-T1.12.4`):
/// `Storage::install_snapshot` must durably persist `commit_sec` and `raft_index` in the new
/// generation's sealed `Journal` so both survive power cut + reopen and enforce fail-closed cuts.
#[test]
fn s1c_fix_install_snapshot_persists_commit_meta_across_reopen() {
    let leader_disk = Arc::new(Simulated::new(0, 2).unwrap());
    let leader = switch::open_with_disk("leader", false, None, Some(leader_disk)).unwrap();
    for idx in 10..=13u64 {
        leader
            .apply_resolved_with_raft_index(
                &[Op::Put {
                    tree: 1,
                    key: format!("r{idx}").into_bytes(),
                    value: format!("v{idx}").into_bytes(),
                }],
                CommitDurability::SyncInline,
                Some(idx),
            )
            .unwrap();
    }
    let mut base_bytes = Vec::new();
    let exported = leader.export_consistent_base(&mut base_bytes).unwrap();
    assert_eq!(exported.snap_raft_index, Some(13));

    let follower_disk = Arc::new(Simulated::new(0, 2).unwrap());
    {
        let follower =
            switch::open_with_disk("follower", false, None, Some(follower_disk.clone())).unwrap();
        follower.set_commit_sec_clock(Arc::new(|| 1035));
        assert_eq!(follower.observe_causal_sec(5000), 5000);
        let (gen_id, _) = follower
            .install_snapshot(
                std::io::Cursor::new(base_bytes.as_slice()),
                Some(AppliedReadPoint {
                    applied_index: 13,
                    applied_term: 2,
                    closed_micros: 0,
                    mvcc_ts: exported.snap_ts,
                    gen_id: 1,
                }),
                None,
            )
            .unwrap();
        assert_eq!(gen_id, 1);
        assert_eq!(follower.latest_raft_index(), Some(13));
        assert_eq!(follower.latest_commit_sec(), 5000);
        follower
            .checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
    }
    follower_disk.power_cut().unwrap();
    {
        let reopened =
            switch::open_with_disk("follower", false, None, Some(follower_disk.clone())).unwrap();
        assert_eq!(reopened.latest_raft_index(), Some(13));
        assert_eq!(reopened.latest_commit_sec(), 5000);
        let mut reexport = Vec::new();
        let reexported = reopened.export_consistent_base(&mut reexport).unwrap();
        assert_eq!(reexported.snap_raft_index, Some(13));
    }
    let cut_res = Storage::open_recovering_through(
        "follower-cut",
        false,
        None,
        Some(follower_disk),
        RecoveryCut::RaftIndex(10),
        None,
    );
    assert!(matches!(cut_res, Err(LimboError::InvalidArgument(_))));
}

/// Regression (`V2 #4`, `AC-T1.12.4`):
/// Concurrent flat-combiner and parallel SQL writes straddling clock advances or
/// `observe_causal_sec` must maintain strict `ts_a < ts_b => commit_sec(ts_a) <= commit_sec(ts_b)`.
#[test]
fn s1c_fix_commit_sec_strictly_monotonic_under_concurrent_writers() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let db = Arc::new(VDatabase::open(disk, 128, 1, cmp).unwrap());
    let clock_val = Arc::new(AtomicU64::new(1036));
    let c = Arc::clone(&clock_val);
    db.set_commit_sec_clock(Arc::new(move || c.fetch_add(1, Ordering::AcqRel)));
    let _pin = db.pin_redo_floor(1);

    let start = Arc::new(Barrier::new(4));
    let handles: Vec<_> = (0..4u64)
        .map(|tid| {
            let db_t = Arc::clone(&db);
            let b = Arc::clone(&start);
            std::thread::spawn(move || {
                let mut d = Descender::new();
                let lane = db_t.lane();
                b.wait();
                for i in 0..64u64 {
                    let mut tx = db_t.begin().unwrap();
                    let k = (tid * 1000 + i).to_be_bytes();
                    db_t.put(&mut d, &mut tx, 0, &k, b"v").unwrap();
                    db_t.commit(tx, &mut d, lane, false).unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    db.sync().unwrap();

    let recs = db.read_committed_redo_records(0, None).unwrap();
    assert_eq!(recs.len(), 256);
    for w in recs.windows(2) {
        assert!(w[0].record.ts < w[1].record.ts);
        assert!(
            w[0].meta.commit_sec.unwrap() <= w[1].meta.commit_sec.unwrap(),
            "commit_sec inverted: ts={}@{:?} > ts={}@{:?}",
            w[0].record.ts,
            w[0].meta.commit_sec,
            w[1].record.ts,
            w[1].meta.commit_sec
        );
    }
}

/// Regression (`V1 #5`, `V2 P3 #2`, `AC-T1.12.4`):
/// Empty and no-write `apply_resolved_with_raft_index` calls persist a lightweight 0-op `MAGIC_V2`
/// record carrying `FLAG_HAS_RAFT_INDEX`, preserving `raft_index_at(prev_ts)` and surviving BOTH
/// crash-before-checkpoint AND checkpoint+reopen.
#[test]
fn s1c_fix_empty_and_no_write_apply_resolved_persists_raft_index() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let ts10;
    {
        let s = switch::open_with_disk("empty-raft", false, None, Some(disk.clone())).unwrap();
        let out10 = s
            .apply_resolved_with_raft_index(
                &[Op::Put {
                    tree: 1,
                    key: b"k10".to_vec(),
                    value: b"v10".to_vec(),
                }],
                CommitDurability::SyncInline,
                Some(10),
            )
            .unwrap();
        ts10 = out10.ts;
        let sw = Switch::new(Arc::clone(&s));
        let _pin = sw.enter_read_only_snap(None).unwrap();
        s.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();

        // Empty ops batch (e.g., leader no-op barrier at Raft index 11).
        let out11 = s
            .apply_resolved_with_raft_index(&[], CommitDurability::SyncInline, Some(11))
            .unwrap();
        assert!(out11.ts > ts10);
        assert_eq!(out11.raft_index, Some(11));
        assert_eq!(s.raft_index_at(ts10), Some(10));
        assert_eq!(s.latest_raft_index(), Some(11));

        // No-write ops batch (removing non-existent key at Raft index 12).
        let out12 = s
            .apply_resolved_with_raft_index(
                &[Op::Remove {
                    tree: 1,
                    key: b"missing".to_vec(),
                }],
                CommitDurability::SyncInline,
                Some(12),
            )
            .unwrap();
        assert!(out12.ts > out11.ts);
        assert_eq!(s.raft_index_at(ts10), Some(10));
        assert_eq!(s.raft_index_at(out11.ts), Some(11));
        assert_eq!(s.latest_raft_index(), Some(12));
    }
    // Crash before checkpoint: 0-op redo records recover Raft index 12.
    let pre_ckpt_disk = clone_sim_disk(&disk, 2);
    pre_ckpt_disk.power_cut().unwrap();
    {
        let reopened =
            switch::open_with_disk("empty-raft", false, None, Some(pre_ckpt_disk)).unwrap();
        assert_eq!(reopened.latest_raft_index(), Some(12));
        // Checkpoint + power cut + reopen also preserves Raft index 12 in Journal.
        reopened
            .checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
    }
    disk.power_cut().unwrap();
    let s2 = switch::open_with_disk("empty-raft", false, None, Some(disk.clone())).unwrap();
    assert_eq!(s2.latest_raft_index(), Some(12));
    s2.checkpoint(CheckpointMode::Truncate {
        upper_bound_inclusive: None,
    })
    .unwrap();
    drop(s2);
    disk.power_cut().unwrap();
    let s3 = switch::open_with_disk("empty-raft", false, None, Some(disk)).unwrap();
    assert_eq!(s3.latest_raft_index(), Some(12));
}

/// Regression (`V1 #6`, `V2 P3 #3`, `AC-T1.12.4`):
/// Uncommitted `observe_causal_sec(1040)` raises `latest_commit_sec()` for future commits without
/// poisoning `Journal.list_meta.commit_sec` on checkpoint, so `RecoveryCut::CommitSec(1037)` still
/// succeeds when all committed rows have `commit_sec <= 1036`.
#[test]
fn s1c_fix_observe_causal_sec_does_not_poison_checkpoint_meta() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    {
        let db = VDatabase::open(disk.clone(), 128, 1, cmp).unwrap();
        db.set_commit_sec_clock(Arc::new(|| 1036));
        let mut d = Descender::new();
        let lane = db.lane();
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, b"k1", b"at-1036").unwrap();
        db.commit(tx, &mut d, lane, true).unwrap();
        assert_eq!(db.observe_causal_sec(1040), 1040);
        assert_eq!(db.checkpoint().unwrap(), 1);
    }
    disk.power_cut().unwrap();
    let recovered = VDatabase::open_recovering_through(
        disk,
        Room::Frames(128),
        1,
        cmp,
        |_, _| Err(LimboError::Corrupt("unexpected".into())),
        RecoveryCut::CommitSec(1037),
        None,
    )
    .unwrap();
    assert_eq!(
        read_all_rows(&recovered, 0).get(b"k1".as_slice()),
        Some(&b"at-1036".to_vec())
    );
}

/// Regression (`V1 #7`, `CLAUDE.md §2`):
/// `RaftIndexHistory` charges capacity growth to `MemoryBudget` before redo logging, refuses with
/// typed `MemoryBudget` when exhausted, prunes obsolete entries via `low_watermark()`, and refunds
/// credit when drained.
#[test]
fn s1c_fix_raft_index_history_budgeted_pruned_and_refunded() {
    let budget = Arc::new(Capped::new(8 * 1024 * 1024));
    let disk = Arc::new(Simulated::new(0, 1).unwrap());
    let db = VDatabase::open_in(disk, Room::Shared(budget.clone()), 1, cmp, |_, _| {
        Err(LimboError::Corrupt("unexpected".into()))
    })
    .unwrap();
    let mut d = Descender::new();

    // Pin a snapshot at ts=1 so historical raft_index entries MUST be retained & charged.
    let first = db
        .apply_resolved(
            &mut d,
            &[Op::Put {
                tree: 0,
                key: b"k".to_vec(),
                value: b"0".to_vec(),
            }],
            CommitDurability::SyncInline,
            Some(1),
            || (cmp(), true),
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
        )
        .unwrap();
    let snap = db.snapshot().unwrap();
    let held_before = budget.held();
    for i in 2..=4096u64 {
        db.apply_resolved(
            &mut d,
            &[Op::Put {
                tree: 0,
                key: b"k".to_vec(),
                value: i.to_le_bytes().to_vec(),
            }],
            CommitDurability::SyncInline,
            Some(i),
            || (cmp(), true),
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
        )
        .unwrap();
    }
    assert_eq!(db.raft_index_at(first.ts), Some(1));
    assert_eq!(db.latest_raft_index(), Some(4096));
    let held_while_pinned = budget.held();
    assert!(
        held_while_pinned.saturating_sub(held_before) >= 4096 * 16,
        "retained RaftIndexHistory entries must be charged to MemoryBudget"
    );

    // Release snapshot, apply one more commit + collect -> credit must shrink and drop.
    db.close_snapshot(snap);
    db.apply_resolved(
        &mut d,
        &[Op::Put {
            tree: 0,
            key: b"k".to_vec(),
            value: b"done".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(4097),
        || (cmp(), true),
        |_, _| Err(LimboError::Corrupt("unexpected".into())),
    )
    .unwrap();
    let _ = db.collect(&mut d);
    assert!(
        budget.held() < held_while_pinned,
        "pruning drained RaftIndexHistory must refund MemoryBudget credit"
    );
    assert_eq!(db.latest_raft_index(), Some(4097));
    drop(db);
    assert_eq!(budget.held(), 0, "dropping Database must refund all credit");
}

/// Regression (`V2 #5`, `AC-T1.12.4`):
/// Unstamped non-empty checkpoints (`stamp.ts > 0`, `list_meta == None`) must fail closed on
/// `CommitSec` and `RaftIndex` cuts, and `merge_through` must not truncate kept out-of-order
/// `FLAG_EPOCH_MEMBER` records in `Replay::ends`.
#[test]
fn s1c_fix_unstamped_checkpoint_fails_closed_and_ooo_epoch_ends() {
    let disk = Arc::new(Simulated::new(0, 1).unwrap());
    {
        let db = VDatabase::open(disk.clone(), 64, 1, cmp).unwrap();
        let mut d = Descender::new();
        let lane = db.lane();
        for i in 1..=5u64 {
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, format!("k{i}").as_bytes(), b"u")
                .unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
        assert_eq!(db.checkpoint().unwrap(), 5);
    }
    assert!(matches!(
        VDatabase::open_recovering_through(
            disk.clone(),
            Room::Frames(64),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
            RecoveryCut::CommitSec(1),
            None,
        ),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        VDatabase::open_recovering_through(
            disk,
            Room::Frames(64),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
            RecoveryCut::RaftIndex(1),
            None,
        ),
        Err(LimboError::InvalidArgument(_))
    ));

    // Out-of-order [m13, m9, seal14] in one lane file: cut at CommitTs(12) keeps m9 and preserves
    // `ends[0][1] >= m13.len() + m9.len()`.
    let put_op = |n: u64| {
        vec![Op::Put {
            tree: 0,
            key: format!("k{n}").into_bytes(),
            value: format!("v{n}").into_bytes(),
        }]
    };
    let m9 = redo::encode_epoch_member(9, &put_op(9)).unwrap();
    let m13 = redo::encode_epoch_member(13, &put_op(13)).unwrap();
    let seal14 = redo::encode(
        14,
        &[Op::EpochSeal {
            from_ts: 7,
            members: EpochMembers {
                floor: 7,
                split_ts: 7,
                below: Tally::default(),
                above: redo::tally([m9.as_slice(), m13.as_slice()]).unwrap(),
            },
        }],
    )
    .unwrap();
    let ooo_disk = Arc::new(Simulated::new(0, 1).unwrap());
    let stream = [m13.clone(), m9.clone(), seal14].concat();
    ooo_disk
        .write_sync(File::Redo { lane: 0, turn: 1 }, 0, &stream)
        .unwrap();
    let replay = redo::merge_through(
        redo::read(&*ooo_disk).unwrap(),
        1,
        7,
        RecoveryCut::CommitTs(12),
    )
    .unwrap();
    assert_eq!(replay.newest, 9);
    assert_eq!(replay.records.len(), 1);
    assert!(replay.ends[0][1] >= u64::try_from(m13.len() + m9.len()).unwrap());
}

/// Regression (`R2 V1 #1`, `R2 V2 #1`, `AC-T1.12.4`):
/// Stock wall-clock `Storage` (`GroupFlusher`) and `SyncMode::Deferred` / `apply_resolved(...,
/// Deferred)` commits must refresh `parallel_epoch_sec` across wall-clock second boundaries BEFORE
/// stamping redo headers so PITR `RecoveryCut::CommitSec` never includes post-cut mutations.
#[test]
fn s1c_r2_1_parallel_commit_sec_refreshes_across_wall_second_tick() {
    let unix_now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    };
    let wait_until = |target: u64| {
        while unix_now() < target {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    };

    // Part A: Stock standalone SQL `Storage` (`GroupFlusher`, default wall clock).
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("r2_1_stock.db");
    let db_str = db_path.to_str().unwrap();
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let (t0_sec, t1_sec, row2_ts);
    {
        let db = Database::open(
            Arc::clone(&io),
            db_str,
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        exec_sql(&conn, "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        exec_sql(&conn, "INSERT INTO kv VALUES (1, 'before')").unwrap();
        t0_sec = storage.latest_commit_sec();
        assert!(t0_sec > 0);

        wait_until(t0_sec.max(unix_now()) + 2);
        t1_sec = unix_now();
        exec_sql(&conn, "INSERT INTO kv VALUES (2, 'after')").unwrap();

        let recs = storage.read_committed_redo_records(0, None).unwrap();
        let last = recs.last().unwrap();
        row2_ts = last.record.ts;
        assert!(
            last.meta.commit_sec.unwrap_or(0) >= t1_sec,
            "parallel commit stamped stale commit_sec={:?} < wall={t1_sec}",
            last.meta.commit_sec
        );

        // Part B: Deferred SQL parallel commit across another wall-second tick.
        let def_conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        def_conn.set_versioned_deferred_sync(true);
        wait_until(t1_sec.max(unix_now()) + 2);
        let t2_sec = unix_now();
        exec_sql(&def_conn, "INSERT INTO kv VALUES (3, 'deferred')").unwrap();
        storage.sync_through(storage.newest()).unwrap();
        let recs2 = storage.read_committed_redo_records(0, None).unwrap();
        let last2 = recs2.last().unwrap();
        assert!(
            last2.meta.commit_sec.unwrap_or(0) >= t2_sec,
            "deferred parallel commit stamped stale commit_sec={:?} < wall={t2_sec}",
            last2.meta.commit_sec
        );
    }

    let cut_sec = t0_sec + 1;
    assert!(cut_sec < t1_sec);
    let cut_storage = Storage::open_recovering_through(
        db_str,
        false,
        None,
        None,
        RecoveryCut::CommitSec(cut_sec),
        None,
    )
    .unwrap();
    assert!(
        cut_storage.newest() < row2_ts,
        "CommitSec({cut_sec}) must exclude row 2 (ts={row2_ts}) committed at wall={t1_sec}"
    );
    drop(cut_storage);

    let rdb = Database::open(
        io,
        db_str,
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
    )
    .unwrap();
    let rconn = rdb
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let rows = exec_sql(&rconn, "SELECT id FROM kv ORDER BY id").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int(), Some(1));
}

/// Regression (`R2 V1 #2`, `AC-T1.12.1`, `AC-T1.12.4`):
/// Replicated `apply_resolved_with_raft_index(..., CommitDurability::Deferred, Some(idx))` (and
/// `None`) on user tables must advance `clock.visible` to `out.ts` before returning so wait-free
/// `Switch::enter_read_only_snap(Some(out.ts))` and `export_consistent_base` immediately see it.
#[test]
fn s1c_r2_2_deferred_apply_resolved_immediately_visible_to_read_index_and_export() {
    let disk = Arc::new(Simulated::new(0, 2).unwrap());
    let storage = switch::open_with_disk("deferred-raft-vis", false, None, Some(disk)).unwrap();

    let out1 = storage
        .apply_resolved_with_raft_index(
            &[
                Op::Made { tree: 3 },
                Op::Put {
                    tree: 3,
                    key: b"k1".to_vec(),
                    value: b"v1".to_vec(),
                },
            ],
            CommitDurability::SyncInline,
            Some(10),
        )
        .unwrap();
    assert!(out1.ts >= 1);

    let out2 = storage
        .apply_resolved_with_raft_index(
            &[Op::Put {
                tree: 3,
                key: b"k2".to_vec(),
                value: b"v2".to_vec(),
            }],
            CommitDurability::Deferred,
            Some(11),
        )
        .unwrap();
    assert!(out2.ts > out1.ts);

    let sw = Switch::new(Arc::clone(&storage));
    let _pin2 = sw
        .enter_read_only_snap(Some(out2.ts))
        .expect("Deferred apply_resolved_with_raft_index must advance clock.visible immediately");
    drop(_pin2);

    let mut base = Vec::new();
    let exported = storage.export_consistent_base(&mut base).unwrap();
    assert!(exported.snap_ts >= out2.ts);
    assert_eq!(exported.snap_raft_index, Some(11));

    let out3 = storage
        .apply_resolved_with_raft_index(
            &[Op::Put {
                tree: 3,
                key: b"k3".to_vec(),
                value: b"v3".to_vec(),
            }],
            CommitDurability::Deferred,
            None,
        )
        .unwrap();
    let _pin3 = sw
        .enter_read_only_snap(Some(out3.ts))
        .expect("Deferred apply_resolved (raft_index=None) must advance clock.visible immediately");
}

/// Regression (`R2 V1 #3`, `CLAUDE.md §2`):
/// `RaftIndexHistory::prepare_push` must preserve `charged == capacity_bytes(capacity())` on
/// `MemoryBudget` refusal (zero leaked credit, zero uncharged `VecDeque` bypass on immediate retry).
#[test]
fn s1c_r2_3_raft_index_history_budget_refusal_has_zero_leak_and_no_bypass() {
    struct TightBudget {
        inner: Capped,
        cap_override: AtomicU64,
        fail_raft_calls_remaining: AtomicUsize,
    }
    impl Source for TightBudget {
        fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
            if what == "raft index history"
                && self
                    .fail_raft_calls_remaining
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            {
                return Capped::new(0).take(what, bytes);
            }
            let cap = self.cap_override.load(Ordering::SeqCst);
            if self.inner.held().saturating_add(bytes) > cap {
                return Capped::new(0).take(what, bytes);
            }
            self.inner.take(what, bytes)
        }
        fn give(&self, bytes: u64) {
            self.inner.give(bytes);
        }
        fn room(&self) -> amphora_engine::Result<u64> {
            let cap = self.cap_override.load(Ordering::SeqCst);
            Ok(cap.saturating_sub(self.inner.held()))
        }
    }

    let budget = Arc::new(TightBudget {
        inner: Capped::new(8 * 1024 * 1024),
        cap_override: AtomicU64::new(8 * 1024 * 1024),
        fail_raft_calls_remaining: AtomicUsize::new(0),
    });
    let disk = Arc::new(Simulated::new(0, 1).unwrap());
    let db = VDatabase::open_in(disk, Room::Shared(budget.clone()), 1, cmp, |_, _| {
        Err(LimboError::Corrupt("unexpected".into()))
    })
    .unwrap();
    let mut d = Descender::new();
    db.apply_resolved(
        &mut d,
        &[Op::Put {
            tree: 0,
            key: b"k".to_vec(),
            value: b"v1".to_vec(),
        }],
        CommitDurability::SyncInline,
        Some(1),
        || (cmp(), true),
        |_, _| Err(LimboError::Corrupt("unexpected".into())),
    )
    .unwrap();
    let snap = db.snapshot().unwrap();
    let before = budget.inner.held();

    // Tighten budget to `before + 32` (< 64B minimum VecDeque initial power-of-2 allocation).
    budget.cap_override.store(before + 32, Ordering::SeqCst);
    let res1 = db.apply_resolved(
        &mut d,
        &[],
        CommitDurability::SyncInline,
        Some(2),
        || (cmp(), true),
        |_, _| Err(LimboError::Corrupt("unexpected".into())),
    );
    assert!(matches!(res1, Err(LimboError::MemoryBudget(_))));
    assert_eq!(
        budget.inner.held(),
        before,
        "MemoryBudget refusal must leak 0 bytes"
    );

    // Immediate retry with identical tight cap (0 bytes freed) MUST still fail closed!
    let res2 = db.apply_resolved(
        &mut d,
        &[],
        CommitDurability::SyncInline,
        Some(2),
        || (cmp(), true),
        |_, _| Err(LimboError::Corrupt("unexpected".into())),
    );
    assert!(
        matches!(res2, Err(LimboError::MemoryBudget(_))),
        "immediate retry under identical exhausted budget must not bypass MemoryBudget: {res2:?}"
    );
    assert_eq!(budget.inner.held(), before);

    // Restore budget: commit now succeeds and properly charges capacity, then refunds to 0 on drop.
    budget.cap_override.store(8 * 1024 * 1024, Ordering::SeqCst);
    db.apply_resolved(
        &mut d,
        &[],
        CommitDurability::SyncInline,
        Some(2),
        || (cmp(), true),
        |_, _| Err(LimboError::Corrupt("unexpected".into())),
    )
    .unwrap();
    assert_eq!(db.raft_index_at(1), Some(1));
    assert_eq!(db.latest_raft_index(), Some(2));
    db.close_snapshot(snap);
    drop(db);
    assert_eq!(budget.inner.held(), 0);
}

/// Regression (`R2 V1 #4`, `R2 V1 P3 #1`, `AC-T1.12.4`):
/// `Storage::install_snapshot` keeps `Journal.list_meta.commit_sec` strictly equal to
/// `committed_commit_sec()` while persisting uncommitted `causal_floor_sec` in its own trailer
/// and seeding `new_gen` BEFORE `current_gen.swap` (zero post-swap causal regression).
#[test]
fn s1c_r2_4_install_snapshot_separates_committed_sec_and_causal_floor_no_swap_regression() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("r2_4_install.db");
    let db_str = db_path.to_str().unwrap();

    let mut snap_bytes = Vec::new();
    {
        let s = switch::open(db_str, false, None).unwrap();
        s.set_commit_sec_clock(Arc::new(|| 1036));
        s.apply_resolved(
            &[Op::Put {
                tree: 1,
                key: b"k1".to_vec(),
                value: b"at-1036".to_vec(),
            }],
            CommitDurability::SyncInline,
        )
        .unwrap();
        let _ = s.export_consistent_base(&mut snap_bytes).unwrap();
        assert_eq!(s.observe_causal_sec(5000), 5000);
        let _ = s
            .install_snapshot(std::io::Cursor::new(snap_bytes.as_slice()), None, None)
            .unwrap();
        assert_eq!(s.latest_commit_sec(), 5000);
    }

    // Valid cut strictly after committed 1036 succeeds AND restores causal floor 5000!
    let recovered = Storage::open_recovering_through(
        db_str,
        false,
        None,
        None,
        RecoveryCut::CommitSec(2000),
        None,
    )
    .unwrap();
    assert_eq!(recovered.latest_commit_sec(), 5000);
    assert_eq!(
        read_all_rows_via_export(&recovered, 1).get(b"k1".as_slice()),
        Some(&b"at-1036".to_vec())
    );
    drop(recovered);

    // Cut strictly before committed 1036 still fails closed.
    let too_early = Storage::open_recovering_through(
        db_str,
        false,
        None,
        None,
        RecoveryCut::CommitSec(1000),
        None,
    );
    assert!(matches!(too_early, Err(LimboError::InvalidArgument(_))));

    // Concurrent swap race: `latest_commit_sec()` must NEVER regress below a prior `observe_causal_sec`.
    let storage = switch::open(db_str, false, None).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let observed_floor = Arc::new(AtomicU64::new(5000));
    let regressions = Arc::new(AtomicUsize::new(0));

    let s1 = Arc::clone(&storage);
    let stop1 = Arc::clone(&stop);
    let floor1 = Arc::clone(&observed_floor);
    let t_causal = std::thread::spawn(move || {
        let mut sec = 5010u64;
        while !stop1.load(Ordering::Acquire) {
            let got = s1.observe_causal_sec(sec);
            floor1.fetch_max(got, Ordering::Release);
            sec += 10;
            std::thread::yield_now();
        }
    });

    let s2 = Arc::clone(&storage);
    let stop2 = Arc::clone(&stop);
    let floor2 = Arc::clone(&observed_floor);
    let reg2 = Arc::clone(&regressions);
    let t_reader = std::thread::spawn(move || {
        while !stop2.load(Ordering::Acquire) {
            let floor = floor2.load(Ordering::Acquire);
            if s2.latest_commit_sec() < floor {
                reg2.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    for _ in 0..8 {
        let _ = storage
            .install_snapshot(std::io::Cursor::new(snap_bytes.as_slice()), None, None)
            .unwrap();
    }
    stop.store(true, Ordering::Release);
    t_causal.join().unwrap();
    t_reader.join().unwrap();
    assert_eq!(
        regressions.load(Ordering::Relaxed),
        0,
        "new_gen must seed causal_floor_sec BEFORE current_gen.swap"
    );
}

/// Regression (`R2 V2 #2`, `AC-T1.12.4`, `safe-to-rerun`):
/// After a power cut between Step 1 (`cut_pending` durable) and Step 2 (redo wipe + sync) of
/// `open_recovering_through`, `redo::read_committed_records` must honor `cut_pending` and never
/// leak excluded post-cut redo records.
#[test]
fn s1c_r2_5_read_committed_records_honors_cut_pending_after_crash() {
    struct FailOnNthSync {
        inner: Arc<Simulated>,
        fail_on: usize,
        syncs: AtomicUsize,
        failed: AtomicBool,
    }
    impl Disk for FailOnNthSync {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(
            &self,
            file: File,
            offset: u64,
            buf: &mut [u8],
        ) -> amphora_engine::Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> amphora_engine::Result<()> {
            let n = self.syncs.fetch_add(1, Ordering::AcqRel) + 1;
            if n == self.fail_on {
                self.failed.store(true, Ordering::Release);
                return Err(LimboError::InternalError(format!("power cut at sync #{n}")));
            }
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> amphora_engine::Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> amphora_engine::Result<()> {
            self.inner.truncate(file, len)
        }
    }

    let base_sim = Arc::new(Simulated::new(0, 2).unwrap());
    {
        let clock = Arc::new(AtomicU64::new(1036));
        let db = VDatabase::open(base_sim.clone(), 128, 1, cmp).unwrap();
        let c = Arc::clone(&clock);
        db.set_commit_sec_clock(Arc::new(move || c.load(Ordering::Acquire)));
        let _pin = db.pin_redo_floor(1);
        let mut d = Descender::new();
        let (l0, l1) = (db.lane(), db.lane());
        for (k, sec, lane) in [(b"k1".as_slice(), 1036u64, l0), (b"k2", 1037, l1)] {
            clock.store(sec, Ordering::Release);
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, k, b"base").unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
        assert_eq!(db.checkpoint().unwrap(), 2);
        for (k, sec, lane) in [
            (b"k3".as_slice(), 1038u64, l0),
            (b"k4", 1039, l1),
            (b"k5", 1040, l0),
            (b"k6", 1041, l1),
        ] {
            clock.store(sec, Ordering::Release);
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, k, b"post").unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
    }

    let mut cut_pending_states = 0usize;
    for fail_at in 1..=10usize {
        let sim = clone_sim_disk(&base_sim, 2);
        let fault = Arc::new(FailOnNthSync {
            inner: Arc::clone(&sim),
            fail_on: fail_at,
            syncs: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
        });
        let _ = VDatabase::open_recovering_through(
            fault.clone(),
            Room::Frames(128),
            1,
            cmp,
            |_, _| Err(LimboError::Corrupt("unexpected".into())),
            RecoveryCut::CommitSec(1038),
            None,
        );
        if !fault.failed.load(Ordering::Acquire) {
            break;
        }
        sim.power_cut().unwrap();
        let redo_nonempty = (0..2)
            .flat_map(|l| (0..2).map(move |t| File::Redo { lane: l, turn: t }))
            .any(|f| sim.len(f).unwrap_or(0) > 0);
        if !redo_nonempty {
            continue;
        }
        let check_sim = clone_sim_disk(&sim, 2);
        if VDatabase::open(check_sim, 128, 1, cmp).unwrap().newest() != 3 {
            continue;
        }
        cut_pending_states += 1;
        assert!(
            redo::read_committed_records(&*sim, 3, None)
                .unwrap()
                .is_empty(),
            "fail_at={fail_at}: cut_pending must return [] for after_ts >= checkpoint_ts"
        );
        assert!(
            matches!(
                redo::read_committed_records(&*sim, 0, None),
                Err(LimboError::InvalidArgument(_))
            ),
            "fail_at={fail_at}: cut_pending must return gap error for after_ts < checkpoint_ts"
        );
    }
    assert!(
        cut_pending_states > 0,
        "must cover at least one post-Step-1 cut_pending crash state"
    );
}

/// Regression (`R2 V2 #3`, `AC-T1.12.4`, `no-shared-writes`):
/// Concurrent `FusedParallelCommit` writers racing `enable_commit_sec_clock` and
/// `observe_causal_sec` must NEVER stamp `commit_sec = Some(0)` or invert monotonicity.
#[test]
fn s1c_r2_6_fused_parallel_commit_never_stamps_zero_commit_sec() {
    for round in 0..32usize {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("r2_6_zero.db");
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            db_path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let setup = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        exec_sql(&setup, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        let storage = setup.versioned_storage().unwrap();
        let _pin = storage.pin_redo_floor(1);
        drop(setup);

        let stop = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(5));
        let mut handles = Vec::new();
        for tid in 0..4u64 {
            let db_t = Arc::clone(&db);
            let stop_t = Arc::clone(&stop);
            let b_t = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let conn = db_t
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                conn.set_versioned_deferred_sync(true);
                b_t.wait();
                for i in 0..16u64 {
                    if stop_t.load(Ordering::Relaxed) {
                        break;
                    }
                    let id = tid * 1000 + i + 1;
                    let _ = exec_sql(&conn, &format!("INSERT INTO t VALUES ({id}, 'v')"));
                }
            }));
        }
        let st_obs = Arc::clone(&storage);
        let b_obs = Arc::clone(&barrier);
        let h_obs = std::thread::spawn(move || {
            b_obs.wait();
            if round % 2 == 0 {
                let _ = st_obs.observe_causal_sec(1_900_000_000 + u64::try_from(round).unwrap());
            } else {
                st_obs.set_commit_sec_clock(Arc::new(|| 1_900_000_500));
            }
        });
        h_obs.join().unwrap();
        stop.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
        storage.sync_through(storage.newest()).unwrap();

        let recs = storage.read_committed_redo_records(0, None).unwrap();
        let mut prev_sec = 0u64;
        for r in &recs {
            assert_ne!(
                r.meta.commit_sec,
                Some(0),
                "round {round} ts={} stamped invalid commit_sec=Some(0)",
                r.record.ts
            );
            if let Some(sec) = r.meta.commit_sec {
                assert!(
                    sec >= prev_sec,
                    "round {round} inverted commit_sec: {sec} < {prev_sec} at ts={}",
                    r.record.ts
                );
                prev_sec = sec;
            }
        }
    }
}

fn read_disk_file(disk: &dyn Disk, file: File) -> Vec<u8> {
    let len = disk.len(file).unwrap();
    let mut buf = vec![0u8; usize::try_from(len).unwrap()];
    if len > 0 {
        let n = disk.read_at(file, 0, &mut buf).unwrap();
        buf.truncate(n);
    }
    buf
}

fn write_disk_file(disk: &dyn Disk, file: File, bytes: &[u8]) {
    disk.truncate(file, 0).unwrap();
    if !bytes.is_empty() {
        disk.write_at(file, 0, bytes).unwrap();
    }
    disk.sync(file).unwrap();
}

fn active_journal_file(disk: &dyn Disk) -> File {
    let mut best = (0u64, File::Journal);
    for file in [File::Journal, File::JournalNext] {
        let bytes = read_disk_file(disk, file);
        if bytes.len() >= 32 {
            let seq = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
            if seq >= best.0 {
                best = (seq, file);
            }
        }
    }
    best.1
}

/// Regression (`R3 P2`, `R3 P4`, `AC-T1.12.4`, `check-your-boundaries`, `safe-to-rerun`):
/// `durable::durable_checkpoint_state` (used by `redo::read_committed_records`) must fail closed
/// with `Err(LimboError::Corrupt)` whenever `File::Data` exists (`header.is_some() || n > 0`) and
/// no valid current checkpoint journal exists (Cases A, B, C), while still accepting an empty raw
/// redo disk (Case D), and `Journal::read` must reject a checksum-sealed `JOURNAL_CAUSAL_TRAILER`
/// whose `floor_sec == 0`.
#[test]
fn s1c_r3_1_corrupt_journal_and_zero_causal_trailer_fail_closed() {
    use std::hash::Hasher;

    const CAUSAL_TRAILER_MAGIC: u64 = 0x5343_524a_4f52_5041;

    // Case D (sanity): empty raw redo disk (no File::Data, no journals) returns Ok([]).
    let raw = Arc::new(Simulated::new(0, 1).unwrap());
    assert!(redo::read_committed_records(&*raw, 0, None)
        .unwrap()
        .is_empty());

    // Build a checkpointed disk with a 16-byte causal trailer (`causal_floor_sec = 5000`).
    let sim_a = Arc::new(Simulated::new(0, 1).unwrap());
    {
        let db = VDatabase::open(sim_a.clone(), 128, 1, cmp).unwrap();
        db.set_commit_sec_clock(Arc::new(|| 1036));
        let mut d = Descender::new();
        let lane = db.lane();
        for key in [b"k1".as_slice(), b"k2"] {
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, key, b"base").unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
        assert_eq!(db.observe_causal_sec(5000), 5000);
        assert_eq!(db.checkpoint().unwrap(), 2);
        for key in [b"k3".as_slice(), b"k4"] {
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, key, b"post").unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
    }

    // P4: Checksum-sealed crafted causal trailer with `floor_sec == 0` must fail closed.
    {
        let sim_zero = clone_sim_disk(&sim_a, 1);
        let jf = active_journal_file(&*sim_zero);
        let mut jb = read_disk_file(&*sim_zero, jf);
        let n = jb.len();
        assert!(n >= 24 + 16);
        assert_eq!(
            &jb[n - 16..n - 8],
            &CAUSAL_TRAILER_MAGIC.to_le_bytes(),
            "expected causal trailer magic at end of journal"
        );
        assert_eq!(&jb[n - 8..n], &5000u64.to_le_bytes());
        jb[n - 8..n].copy_from_slice(&0u64.to_le_bytes());
        let mut hash = twox_hash::XxHash3_64::with_seed(0);
        hash.write(&jb[24..]);
        jb[16..24].copy_from_slice(&hash.finish().to_le_bytes());
        write_disk_file(&*sim_zero, jf, &jb);

        assert!(
            matches!(
                VDatabase::open(clone_sim_disk(&sim_zero, 1), 128, 1, cmp),
                Err(LimboError::Corrupt(_))
            ),
            "VDatabase::open must reject crafted floor_sec == 0 causal trailer"
        );
        assert!(
            matches!(
                redo::read_committed_records(&*sim_zero, 0, None),
                Err(LimboError::Corrupt(_))
            ),
            "read_committed_records must reject crafted floor_sec == 0 causal trailer"
        );
    }

    // Case A: 1-bit flip in active journal's causal trailer after checkpoint@2 truncated turn 0.
    {
        let sim_flip = clone_sim_disk(&sim_a, 1);
        let jf = active_journal_file(&*sim_flip);
        let mut jb = read_disk_file(&*sim_flip, jf);
        let last = jb.len() - 1;
        jb[last] ^= 0x01;
        write_disk_file(&*sim_flip, jf, &jb);

        assert!(matches!(
            VDatabase::open(clone_sim_disk(&sim_flip, 1), 128, 1, cmp),
            Err(LimboError::Corrupt(_))
        ));
        assert!(
            matches!(
                redo::read_committed_records(&*sim_flip, 0, None),
                Err(LimboError::Corrupt(_))
            ),
            "Case A: corrupt causal trailer must fail closed in read_committed_records"
        );
    }

    // Case B: Corrupt active journal when File::Data header already records `cut_pending = true`
    // (ts=3) and unwiped post-cut redo `[4, 5, 6]` remains on disk.
    {
        struct FailOnNthSync {
            inner: Arc<Simulated>,
            fail_on: usize,
            syncs: AtomicUsize,
            failed: AtomicBool,
        }
        impl Disk for FailOnNthSync {
            fn lanes(&self) -> usize {
                self.inner.lanes()
            }
            fn read_at(
                &self,
                file: File,
                offset: u64,
                buf: &mut [u8],
            ) -> amphora_engine::Result<usize> {
                self.inner.read_at(file, offset, buf)
            }
            fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
                self.inner.write_at(file, offset, data)
            }
            fn sync(&self, file: File) -> amphora_engine::Result<()> {
                let n = self.syncs.fetch_add(1, Ordering::AcqRel) + 1;
                if n == self.fail_on {
                    self.failed.store(true, Ordering::Release);
                    return Err(LimboError::InternalError(format!("power cut at sync #{n}")));
                }
                self.inner.sync(file)
            }
            fn len(&self, file: File) -> amphora_engine::Result<u64> {
                self.inner.len(file)
            }
            fn truncate(&self, file: File, len: u64) -> amphora_engine::Result<()> {
                self.inner.truncate(file, len)
            }
        }

        let base_sim = Arc::new(Simulated::new(0, 2).unwrap());
        {
            let clock = Arc::new(AtomicU64::new(1036));
            let db = VDatabase::open(base_sim.clone(), 128, 1, cmp).unwrap();
            let c = Arc::clone(&clock);
            db.set_commit_sec_clock(Arc::new(move || c.load(Ordering::Acquire)));
            let _pin = db.pin_redo_floor(1);
            let mut d = Descender::new();
            let (l0, l1) = (db.lane(), db.lane());
            for (key, sec, lane) in [(b"k1".as_slice(), 1036u64, l0), (b"k2", 1037, l1)] {
                clock.store(sec, Ordering::Release);
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, key, b"base").unwrap();
                db.commit(tx, &mut d, lane, true).unwrap();
            }
            assert_eq!(db.checkpoint().unwrap(), 2);
            for (key, sec, lane) in [
                (b"k3".as_slice(), 1038u64, l0),
                (b"k4", 1039, l1),
                (b"k5", 1040, l0),
                (b"k6", 1041, l1),
            ] {
                clock.store(sec, Ordering::Release);
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, key, b"post").unwrap();
                db.commit(tx, &mut d, lane, true).unwrap();
            }
        }
        let mut tested_b = false;
        for fail_at in 1..=10usize {
            let s = clone_sim_disk(&base_sim, 2);
            let fault = Arc::new(FailOnNthSync {
                inner: Arc::clone(&s),
                fail_on: fail_at,
                syncs: AtomicUsize::new(0),
                failed: AtomicBool::new(false),
            });
            let _ = VDatabase::open_recovering_through(
                fault.clone(),
                Room::Frames(128),
                1,
                cmp,
                |_, _| Err(LimboError::Corrupt("unexpected".into())),
                RecoveryCut::CommitSec(1038),
                None,
            );
            if !fault.failed.load(Ordering::Acquire) {
                break;
            }
            s.power_cut().unwrap();
            let redo_nonempty = (0..2)
                .flat_map(|l| (0..2).map(move |t| File::Redo { lane: l, turn: t }))
                .any(|f| s.len(f).unwrap_or(0) > 0);
            if !redo_nonempty {
                continue;
            }
            if VDatabase::open(clone_sim_disk(&s, 2), 128, 1, cmp)
                .unwrap()
                .newest()
                != 3
            {
                continue;
            }
            let jf = active_journal_file(&*s);
            let mut jb = read_disk_file(&*s, jf);
            jb[16] ^= 0xFF;
            write_disk_file(&*s, jf, &jb);
            if matches!(
                VDatabase::open(clone_sim_disk(&s, 2), 128, 1, cmp),
                Err(LimboError::Corrupt(_))
            ) {
                tested_b = true;
                assert!(
                    matches!(
                        redo::read_committed_records(&*s, 3, None),
                        Err(LimboError::Corrupt(_))
                    ),
                    "Case B (fail_at={fail_at}): corrupt journal with cut_pending header must \
                     fail closed instead of leaking post-cut redo records"
                );
                break;
            }
        }
        assert!(tested_b, "must isolate header-synced cut_pending state");
    }

    // Case C: Torn/corrupt File::Data page 0 (`n > 0`) with missing journals.
    {
        let sim_c = Arc::new(Simulated::new(0, 1).unwrap());
        {
            let db = VDatabase::open(sim_c.clone(), 128, 1, cmp).unwrap();
            let mut d = Descender::new();
            let lane = db.lane();
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, b"k1", b"v1").unwrap();
            db.commit(tx, &mut d, lane, true).unwrap();
        }
        write_disk_file(&*sim_c, File::Data, &[0xDE; 4096]);
        write_disk_file(&*sim_c, File::Journal, &[]);
        write_disk_file(&*sim_c, File::JournalNext, &[]);

        assert!(matches!(
            VDatabase::open(clone_sim_disk(&sim_c, 1), 128, 1, cmp),
            Err(LimboError::Corrupt(_))
        ));
        assert!(
            matches!(
                redo::read_committed_records(&*sim_c, 0, None),
                Err(LimboError::Corrupt(_))
            ),
            "Case C: torn File::Data page 0 must fail closed in read_committed_records"
        );
    }
}

/// Regression (`S1C-PERF-FIX`, `AC-T1.12.4`, `AC-NS.2.1`):
/// 1. Parallel commits after reopen + `observe_causal_sec(future)` keep `commit_sec` monotonic,
///    non-zero, and >= causal floor without calling `SystemTime::now()` per commit.
/// 2. Collapsing the duplicate `SeqCst` fence in `Clock::forget_with` preserves both Dekker
///    wakeups (`when_unwritten` on `writing_idle_waiters` and `wait_for` on `waiting`).
#[test]
fn s1c_perf_fix_reopen_causal_parallel_commit_sec_and_dekker_wakeups() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("s1c_perf_fix.db");
    let db_str = db_path.to_str().unwrap();
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());

    let future_sec = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1_900_000_000, |d| d.as_secs().saturating_add(3_600));

    // Phase 1: commit under stock wall clock, then reopen to exercise recovered_commit_sec seeding.
    {
        let db = Database::open(
            Arc::clone(&io),
            db_str,
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        exec_sql(&conn, "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        exec_sql(&conn, "INSERT INTO kv VALUES (1, 'seed')").unwrap();
    }

    // Phase 2: reopen, run parallel deferred commits, raise causal floor ahead of wall clock,
    // and verify every subsequent parallel commit stamps >= future_sec monotonically.
    {
        let db = Database::open(
            Arc::clone(&io),
            db_str,
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let setup = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let storage = setup.versioned_storage().unwrap();
        let _pin = storage.pin_redo_floor(1);
        assert!(storage.latest_commit_sec() > 0);
        exec_sql(&setup, "INSERT INTO kv VALUES (2, 'after-reopen')").unwrap();
        assert_eq!(storage.observe_causal_sec(future_sec), future_sec);
        drop(setup);

        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for tid in 0..4u64 {
            let db_t = Arc::clone(&db);
            let b_t = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let conn = db_t
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                conn.set_versioned_deferred_sync(true);
                b_t.wait();
                for i in 0..16u64 {
                    let id = 100 + tid * 100 + i;
                    exec_sql(&conn, &format!("INSERT INTO kv VALUES ({id}, 'p')")).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        storage.sync_through(storage.newest()).unwrap();

        let recs = storage.read_committed_redo_records(0, None).unwrap();
        let mut prev_sec = 0u64;
        let mut seen_future = 0usize;
        for r in &recs {
            let sec = r.meta.commit_sec.expect("commit_sec must be stamped");
            assert!(sec > 0, "ts={} stamped commit_sec=0", r.record.ts);
            assert!(sec >= prev_sec, "monotonicity broken: {sec} < {prev_sec}");
            if sec >= future_sec {
                seen_future += 1;
            }
            prev_sec = sec;
        }
        assert_eq!(
            seen_future, 64,
            "all 64 parallel commits after observe_causal_sec must stamp >= {future_sec}"
        );
    }

    // Phase 3: stress Clock::forget_with single-SeqCst-fence Dekker wakeups for BOTH
    // `when_unwritten` (`writing_idle_waiters`) and `wait_for` (`waiting`) across commit
    // (`had_trees == true`), abort (`had_trees == true`), and empty commit (`had_trees == false`),
    // with non-vacuity counters proving real waits & wakeups occurred on every path.
    struct NotifyWaker(Arc<(Mutex<bool>, Condvar)>);
    impl std::task::Wake for NotifyWaker {
        fn wake(self: Arc<Self>) {
            let mut woken = self.0 .0.lock().unwrap();
            *woken = true;
            self.0 .1.notify_all();
        }
    }

    let v = Arc::new(
        amphora_engine::storage::versioned::version::Versioned::new(128, 1, |_| cmp()).unwrap(),
    );
    let tree = v.tree(0).unwrap();
    let woken_unwritten = Arc::new(AtomicUsize::new(0));
    let woken_waitfor_commit = Arc::new(AtomicUsize::new(0));
    let woken_waitfor_abort = Arc::new(AtomicUsize::new(0));
    let woken_waitfor_notrees = Arc::new(AtomicUsize::new(0));

    // Sub-case A & B: `had_trees == true` with alternating commit / abort; even iterations sync
    // waiters before ending the writer (deterministic non-vacuity) and odd iterations race via
    // Barrier (Dekker race window).
    for iter in 0..64u64 {
        let do_abort = iter % 3 == 1;
        let sync_first = iter % 2 == 0;
        let mut d = Descender::new();
        let mut tx = v.clock.begin().unwrap();
        let tx_id = tx.id;
        let key = iter.to_be_bytes();
        tree.put(&v.pool, &mut d, &v.clock, &mut tx, &key, b"w")
            .unwrap();

        let v_unwritten = Arc::clone(&v);
        let v_waitfor = Arc::clone(&v);
        let wu_cnt = Arc::clone(&woken_unwritten);
        let wf_cnt = if do_abort {
            Arc::clone(&woken_waitfor_abort)
        } else {
            Arc::clone(&woken_waitfor_commit)
        };
        let gate = Arc::new(Barrier::new(3));
        let g1 = Arc::clone(&gate);
        let g2 = Arc::clone(&gate);

        let h_unwritten = std::thread::spawn(move || {
            if !sync_first {
                g1.wait();
            }
            let maybe = v_unwritten
                .clock
                .when_unwritten(0, std::thread::current().id())
                .unwrap();
            if sync_first {
                g1.wait();
            }
            if let Some(unwritten) = maybe {
                unwritten
                    .told
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .expect("when_unwritten must wake on writer commit/abort");
                wu_cnt.fetch_add(1, Ordering::Relaxed);
            }
        });
        let h_waitfor = std::thread::spawn(move || {
            let state = Arc::new((Mutex::new(false), Condvar::new()));
            let waker = std::task::Waker::from(Arc::new(NotifyWaker(Arc::clone(&state))));
            if !sync_first {
                g2.wait();
            }
            let registered = v_waitfor.clock.wait_for(None, tx_id, &waker).unwrap();
            if sync_first {
                g2.wait();
            }
            if registered {
                let mut guard = state.0.lock().unwrap();
                let res = state
                    .1
                    .wait_timeout_while(guard, std::time::Duration::from_secs(5), |done| !*done)
                    .unwrap();
                guard = res.0;
                assert!(*guard, "wait_for waker must fire on writer commit/abort");
                wf_cnt.fetch_add(1, Ordering::Relaxed);
            }
        });

        gate.wait();
        if do_abort {
            v.abort(tx, &mut d).unwrap();
        } else {
            v.commit(tx, &mut d).unwrap();
        }
        h_unwritten.join().unwrap();
        h_waitfor.join().unwrap();
    }

    // Sub-case C: `had_trees == false` commit must still execute the Dekker fence and wake `wait_for`.
    for iter in 0..32u64 {
        let sync_first = iter % 2 == 0;
        let mut d = Descender::new();
        let tx = v.clock.begin().unwrap();
        let tx_id = tx.id;
        let v_waitfor = Arc::clone(&v);
        let wf_cnt = Arc::clone(&woken_waitfor_notrees);
        let gate = Arc::new(Barrier::new(2));
        let g1 = Arc::clone(&gate);

        let h_waitfor = std::thread::spawn(move || {
            let state = Arc::new((Mutex::new(false), Condvar::new()));
            let waker = std::task::Waker::from(Arc::new(NotifyWaker(Arc::clone(&state))));
            if !sync_first {
                g1.wait();
            }
            let registered = v_waitfor.clock.wait_for(None, tx_id, &waker).unwrap();
            if sync_first {
                g1.wait();
            }
            if registered {
                let mut guard = state.0.lock().unwrap();
                let res = state
                    .1
                    .wait_timeout_while(guard, std::time::Duration::from_secs(5), |done| !*done)
                    .unwrap();
                guard = res.0;
                assert!(
                    *guard,
                    "wait_for waker must fire when had_trees == false transaction commits"
                );
                wf_cnt.fetch_add(1, Ordering::Relaxed);
            }
        });

        gate.wait();
        v.commit(tx, &mut d).unwrap();
        h_waitfor.join().unwrap();
    }

    assert!(
        woken_unwritten.load(Ordering::Relaxed) >= 32,
        "expected >= 32 real when_unwritten wakeups, got {}",
        woken_unwritten.load(Ordering::Relaxed)
    );
    assert!(
        woken_waitfor_commit.load(Ordering::Relaxed) >= 20,
        "expected >= 20 real wait_for commit wakeups, got {}",
        woken_waitfor_commit.load(Ordering::Relaxed)
    );
    assert!(
        woken_waitfor_abort.load(Ordering::Relaxed) >= 10,
        "expected >= 10 real wait_for abort wakeups, got {}",
        woken_waitfor_abort.load(Ordering::Relaxed)
    );
    assert!(
        woken_waitfor_notrees.load(Ordering::Relaxed) >= 16,
        "expected >= 16 real had_trees==false wait_for wakeups, got {}",
        woken_waitfor_notrees.load(Ordering::Relaxed)
    );
}

/// Regression test for `REV-S1C-PERF-FIX` P1 (`AC-T1.12.4`):
/// Do: arm `parallel_epoch_sec` with a deferred parallel commit inside the final sub-millisecond
/// guardband before a real wall-clock second boundary `T -> T + 1`, execute 32 deferred parallel
/// commits strictly after `SystemTime::now() >= T + 1`, then run real PITR recovery to
/// `RecoveryCut::CommitSec(T)`.
/// Expect: 0 post-rollover commits receive a stale `commit_sec < wall_sec_before`, and PITR
/// recovery through `T` contains only the pre-cut row (0 leaked post-cut rows) across 3 rounds.
#[test]
fn s1c_perf_fix_wall_rollover_never_stamps_stale_commit_sec_or_leaks_pitr() {
    fn unix_now_sec_subsec() -> (u64, u64) {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or((0, 0), |d| (d.as_secs(), u64::from(d.subsec_nanos())))
    }

    let mut completed_rounds = 0usize;
    for round in 0..12usize {
        if completed_rounds == 3 {
            break;
        }
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join(format!("pitr_rollover_{round}.db"));
        let db_str = db_path.to_str().unwrap();
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());

        let cut_sec: u64;
        let mut post_records: Vec<(i64, u64)> = Vec::new();

        {
            let db = Database::open(
                Arc::clone(&io),
                db_str,
                OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
            )
            .unwrap();
            let setup = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            exec_sql(&setup, "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
            let storage = setup.versioned_storage().unwrap();
            let _pin = storage.pin_redo_floor(1);

            let def = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            def.set_versioned_deferred_sync(true);
            let mut ins = def.prepare("INSERT INTO kv VALUES (?1, 'p')").unwrap();

            let ddl_sec = storage.latest_commit_sec();
            let target_sec = loop {
                let (s, ns) = unix_now_sec_subsec();
                if s > ddl_sec && (999_500_000..999_900_000).contains(&ns) {
                    break s;
                }
                if ns < 985_000_000 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            };

            ins.bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(1))
                .unwrap();
            ins.run_ignore_rows().unwrap();
            ins.reset().unwrap();
            if storage.latest_commit_sec() != target_sec {
                // Warm insert itself crossed the wall-second boundary; retry cleanly in next round.
                continue;
            }
            cut_sec = target_sec;

            loop {
                let (s, ns) = unix_now_sec_subsec();
                if s > cut_sec {
                    for id in 2i64..=33 {
                        let (ws, _) = unix_now_sec_subsec();
                        ins.bind_at(std::num::NonZero::new(1).unwrap(), Value::from_i64(id))
                            .unwrap();
                        ins.run_ignore_rows().unwrap();
                        ins.reset().unwrap();
                        post_records.push((id, ws));
                    }
                    break;
                }
                if ns < 985_000_000 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }

            storage.sync_through(storage.newest()).unwrap();
            let recs = storage.read_committed_redo_records(0, None).unwrap();
            let tail_start = recs.len().saturating_sub(post_records.len());
            for (rec, &(id, ws)) in recs[tail_start..].iter().zip(post_records.iter()) {
                let stamped = rec.meta.commit_sec.expect("commit_sec must be stamped");
                assert!(
                    stamped >= ws,
                    "round {round} id={id} ts={} stamped stale commit_sec={stamped} < wall_before={ws}",
                    rec.record.ts
                );
            }
        }

        let cut_storage = Storage::open_recovering_through(
            db_str,
            false,
            None,
            None,
            RecoveryCut::CommitSec(cut_sec),
            None,
        )
        .unwrap();
        drop(cut_storage);

        let rdb = Database::open(
            io,
            db_str,
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
        )
        .unwrap();
        let rconn = rdb
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let rows = exec_sql(&rconn, "SELECT id FROM kv ORDER BY id").unwrap();
        let ids: Vec<i64> = rows
            .into_iter()
            .filter_map(|r| match r.first() {
                Some(Value::Numeric(amphora_engine::Numeric::Integer(v))) => Some(*v),
                _ => None,
            })
            .collect();
        assert_eq!(
            ids,
            vec![1],
            "round {round}: PITR RecoveryCut::CommitSec({cut_sec}) leaked post-cut rows: {ids:?}"
        );
        completed_rounds += 1;
    }
    assert_eq!(
        completed_rounds, 3,
        "must complete 3 real wall-second rollover PITR verification rounds"
    );
}

/// Regression test for `REV-S4A-R3-V2` `R3-B1b`: while an active `RedoFloorPin` holds `floor_ts`,
/// 2+ consecutive checkpoint turn rotations under concurrent multi-thread SQLite writes MUST retain
/// all redo history past `after_ts` and NEVER cause `read_committed_redo_records` to return
/// `Err(LimboError::InvalidArgument(_))`.
#[test]
fn s1c_redo_floor_pin_survives_multi_checkpoint_rotations_under_concurrent_writers() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("r3_b1b_pin_rotations.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        Arc::clone(&io),
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
    )
    .unwrap();
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    exec_sql_retry(&setup, "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
    let storage = setup.versioned_storage().unwrap();
    let mut base_buf = Vec::new();
    let base = storage.export_consistent_base(&mut base_buf).unwrap();
    let _pin = storage
        .pin_redo_floor_on_gen(base.gen_id, base.snap_ts.saturating_add(1))
        .expect("pin on active generation");
    let after_ts = base.snap_ts;

    let barrier = Arc::new(Barrier::new(9));
    let mut handles = Vec::new();
    for tid in 0..8u64 {
        let db_ref = Arc::clone(&db);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let c = db_ref
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let pad = "p".repeat(120);
            b.wait();
            for j in 0..50u64 {
                let id = tid * 1000 + j + 1;
                exec_sql_retry(&c, &format!("INSERT INTO t VALUES ({id}, '{pad}')"));
            }
        }));
    }
    barrier.wait();
    for h in handles {
        h.join().unwrap();
    }

    // Force an extra explicit checkpoint rotation on top of any background auto-checkpoints.
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    let durable = storage.durable_published();
    let recs = storage
        .read_committed_redo_records(after_ts, Some(durable))
        .expect(
            "read_committed_redo_records must never return spurious InvalidArgument under an active RedoFloorPin across 2+ checkpoint rotations",
        );
    assert_eq!(
        recs.len(),
        400,
        "expected all 400 committed insert records after_ts={after_ts}, got {}",
        recs.len()
    );

    // Part 2: advance pin past turn 0's max_ts, force another checkpoint rotation so turn 0 is
    // legally truncated, and verify `read_committed_redo_records(turn0_max, Some(durable))` still
    // succeeds across a cross-turn checkpoint-split `Op::EpochSeal` without lowering into truncated
    // turn 0.
    let segs_before_adv = storage.inspect_redo_segments().unwrap();
    let turn0_max = segs_before_adv
        .iter()
        .filter(|s| s.turn == 0)
        .filter_map(|s| s.max_ts)
        .max()
        .expect("turn 0 must be populated before advance");
    let turn0_count: usize = segs_before_adv
        .iter()
        .filter(|s| s.turn == 0)
        .map(|s| s.record_count)
        .sum();
    let mut pin = _pin;
    pin.advance(turn0_max.saturating_add(1));
    exec_sql_retry(
        &setup,
        &format!("INSERT INTO t VALUES (99999, '{}')", "q".repeat(120)),
    );
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    let durable2 = storage.durable_published();
    let recs_after_turn0 = storage
        .read_committed_redo_records(turn0_max, Some(durable2))
        .expect(
            "advancing RedoFloorPin past turn 0 must still allow reading turn 1 cleanly across split EpochSeal",
        );
    assert_eq!(
        recs_after_turn0.len(),
        401usize.saturating_sub(turn0_count).saturating_add(1),
        "expected exact remaining post-turn0 records plus final insert"
    );
}

/// Regression test for `REV-W4-B1A` Blocker 1 (`AC-T1.12.1`, `T-T1.3.1`):
/// 1. A checkpoint completing inside an open parallel epoch while `RedoFloorPin` is held must
///    settle the spanning epoch before `held_by_checkpoint` drops `below`, so
///    `read_committed_redo_records(after_ts, Some(durable))` returns every post-base commit with
///    zero spurious truncation gap.
/// 2. Advancing the pin past turn 0 and running a second checkpoint inside a new open parallel
///    epoch legally truncates turn 0: `read_committed_redo_records(turn0_max, Some(durable2))`
///    succeeds across the new seals while `read_committed_redo_records(after_ts, Some(durable2))`
///    fails closed with `InvalidArgument` (never admitting an unvouched gap).
/// 3. Dropping the pin and checkpointing again reclaims old turns cleanly and survives reopen with
///    every acknowledged row intact.
#[test]
fn w4_b1a_pinned_checkpoint_in_open_parallel_epoch_preserves_pitr_across_pin_lifecycle() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("w4_b1a_pinned_open_epoch.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        Arc::clone(&io),
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
    )
    .unwrap();
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    exec_sql_retry(&setup, "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)");
    exec_sql_retry(&setup, "INSERT INTO kv VALUES (1, 'base')");

    let storage = setup.versioned_storage().unwrap();
    let mut base_buf = Vec::new();
    let base = storage.export_consistent_base(&mut base_buf).unwrap();
    let mut pin = storage
        .pin_redo_floor_on_gen(base.gen_id, base.snap_ts.saturating_add(1))
        .expect("pin on active generation");
    let after_ts = base.snap_ts;

    // Phase 1: open parallel epoch -> checkpoint -> more parallel writes -> durable flush.
    let writer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    writer.set_versioned_deferred_sync(true);
    exec_sql_retry(&writer, "INSERT INTO kv VALUES (2, 'p2')");
    exec_sql_retry(&writer, "INSERT INTO kv VALUES (3, 'p3')");
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    exec_sql_retry(&writer, "INSERT INTO kv VALUES (4, 'p4')");
    let flusher = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    exec_sql_retry(&flusher, "INSERT INTO kv VALUES (5, 'p5')");
    let durable1 = storage.durable_published();

    let recs1 = storage
        .read_committed_redo_records(after_ts, Some(durable1))
        .expect("pinned checkpoint inside open parallel epoch must preserve all post-base records");
    assert_eq!(
        recs1.len(),
        4,
        "expected exact 4 post-base committed inserts [2..=5], got {:?}",
        recs1.iter().map(|e| e.record.ts).collect::<Vec<_>>()
    );

    // Phase 2: advance pin past turn 0, open another parallel epoch, run a second checkpoint
    // (truncating turn 0 while keeping turn 1 pinned), then finish the epoch durably.
    let segs1 = storage.inspect_redo_segments().unwrap();
    let turn0_max = segs1
        .iter()
        .filter(|s| s.turn == 0)
        .filter_map(|s| s.max_ts)
        .max()
        .expect("turn 0 must hold pre-checkpoint commits while pinned");
    let expected_after_turn0 = recs1
        .iter()
        .filter(|e| e.record.ts > turn0_max)
        .count()
        .saturating_add(4);
    pin.advance(turn0_max.saturating_add(1));

    exec_sql_retry(&writer, "INSERT INTO kv VALUES (6, 'p6')");
    exec_sql_retry(&writer, "INSERT INTO kv VALUES (7, 'p7')");
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    exec_sql_retry(&writer, "INSERT INTO kv VALUES (8, 'p8')");
    exec_sql_retry(&flusher, "INSERT INTO kv VALUES (9, 'p9')");
    let durable2 = storage.durable_published();

    let recs2 = storage
        .read_committed_redo_records(turn0_max, Some(durable2))
        .expect("reading from advanced RedoFloorPin after turn-0 truncation must succeed");
    assert_eq!(
        recs2.len(),
        expected_after_turn0,
        "expected exact post-turn0 committed records after pin.advance"
    );
    let truncated_err = storage.read_committed_redo_records(after_ts, Some(durable2));
    assert!(
        matches!(truncated_err, Err(LimboError::InvalidArgument(_))),
        "reading before legally truncated turn 0 must still fail closed InvalidArgument, got {truncated_err:?}"
    );

    // Phase 3: drop pin, run another open-epoch checkpoint + durable flush + idle reclaim, then
    // reopen from disk and verify every committed row [1..=11] survives cleanly.
    drop(pin);
    exec_sql_retry(&writer, "INSERT INTO kv VALUES (10, 'p10')");
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    exec_sql_retry(&flusher, "INSERT INTO kv VALUES (11, 'p11')");
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    drop(flusher);
    drop(writer);
    drop(storage);
    drop(setup);
    drop(db);

    let reopened = Database::open(
        io,
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_storage(),
    )
    .unwrap();
    let check = reopened
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut ids = Vec::new();
    let mut stmt = check.prepare("SELECT id FROM kv ORDER BY id").unwrap();
    stmt.run_with_row_callback(|row| {
        if let Value::Numeric(amphora_engine::Numeric::Integer(id)) = row.get_value(0) {
            ids.push(*id);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(ids, (1..=11).collect::<Vec<i64>>());
}

/// Regression test for `REV-W4-B1A` Blocker 2 (`AC-T1.12.1`, `T-T1.3.1`):
/// After `pin.advance(2)` leaves turn 0 (`frozen_max = 1`) unpinned while protecting `ts >= 2` in
/// active turn 1, Checkpoint 2's `Redo::cut(0, 2)` must truncate turn 0 without evicting un-flushed
/// commit `t2 = 2` from turn 1 — for BOTH routed (`commit_routed(..., false)`) and pure serial
/// (`commit(..., false)`) commits.
#[test]
fn w4_b1a_cut_preserves_pinned_other_turn_commits_for_routed_and_serial() {
    for routed in [true, false] {
        let seed = if routed { 242 } else { 243 };
        let disk: Arc<dyn Disk> = Arc::new(Simulated::new(seed, 2).unwrap());
        let db = Arc::new(VDatabase::open(Arc::clone(&disk), 2_000, 1, cmp).unwrap());
        let l0 = db.lane();
        let mut d = Descender::new();

        let mut pin = db.pin_redo_floor(1);
        let mut tx1 = db.begin().unwrap();
        db.put(&mut d, &mut tx1, 0, b"k1", b"v1").unwrap();
        let t1 = db.commit(tx1, &mut d, l0, true).unwrap();
        assert_eq!(t1, 1);

        let ckpt1 = db.checkpoint().unwrap();
        assert_eq!(ckpt1, t1);

        pin.advance(t1 + 1);
        assert_eq!(pin.floor_ts(), 2);

        let mut tx2 = db.begin().unwrap();
        db.put(&mut d, &mut tx2, 0, b"k2", b"v2").unwrap();
        let t2 = if routed {
            db.commit_routed(tx2, &mut d, false).unwrap().0
        } else {
            db.commit(tx2, &mut d, l0, false).unwrap()
        };
        assert_eq!(t2, 2);

        let ckpt2 = db.checkpoint().unwrap();
        assert_eq!(ckpt2, t2);

        let mut tx3 = db.begin().unwrap();
        db.put(&mut d, &mut tx3, 0, b"k3", b"v3").unwrap();
        let t3 = db.commit(tx3, &mut d, l0, true).unwrap();
        assert!(t3 > t2);
        db.sync_through(t3).unwrap();

        let entries = db
            .read_committed_redo_records(t1, None)
            .expect("pinned commit t2 in active turn must not be evicted by Redo::cut");
        let got_ts: Vec<u64> = entries.iter().map(|e| e.record.ts).collect();
        assert_eq!(
            got_ts,
            vec![t2, t3],
            "routed={routed}: expected exact pinned commits [{t2}, {t3}], got {got_ts:?}"
        );
    }
}

/// Regression test for `REV-W4-B1A-R2` Blocker 1 (`T-T1.3.1`, `AC-T1.12.1`):
/// 1. Two writer threads on distinct thread-local `AppendStripe`s sharing lane 0 append
///    pre-checkpoint (`3, 4`) and post-checkpoint (`5, 6`) `FLAG_EPOCH_MEMBER` commits into active
///    turn 1 across a paused pinned Checkpoint 2 (`held(0) > 0`, `split_ts = ts(4)`).
///    Expect: `flush_through_with_seal` detects the `split_ts` straddle and writes `L0T1` sorted
///    across `split_ts` so (a) continuous PITR `read_committed_redo_records` succeeds after
///    `pin.advance` + Checkpoint 3, AND (b) `power_cut` immediately after Checkpoint 2 reopens
///    with all acknowledged durable rows `[1, 2, 3, 4, 5, 6]` intact.
/// 2. In a steady-state multi-stripe epoch with NO checkpoint inside it (`split_ts == from_ts`),
///    mid-epoch `after_ts` reads via `read_committed_redo_records` return exact post-`after_ts`
///    records both before and after a subsequent checkpoint advances `settled_ts`.
#[test]
fn w4_b1a_multilane_pinned_checkpoint_split_ts_preserves_pitr_and_crash_recovery() {
    struct PauseJournalDisk {
        inner: Arc<dyn Disk>,
        sim_root: Option<Arc<Simulated>>,
        gate: Arc<PauseGate>,
    }

    struct PauseGate {
        arm: AtomicBool,
        state: Mutex<(bool, bool)>,
        cv: Condvar,
    }

    impl PauseJournalDisk {
        fn new(seed: u64, lanes: usize) -> Self {
            let sim = Arc::new(Simulated::new(seed, lanes).unwrap());
            let inner: Arc<dyn Disk> = Arc::clone(&sim) as Arc<dyn Disk>;
            Self {
                inner,
                sim_root: Some(sim),
                gate: Arc::new(PauseGate {
                    arm: AtomicBool::new(false),
                    state: Mutex::new((false, false)),
                    cv: Condvar::new(),
                }),
            }
        }

        fn arm_pause_next_journal(&self) {
            let mut s = self.gate.state.lock().unwrap();
            *s = (false, false);
            self.gate.arm.store(true, Ordering::Release);
        }

        fn wait_until_in_journal(&self) {
            let mut s = self.gate.state.lock().unwrap();
            while !s.0 {
                s = self.gate.cv.wait(s).unwrap();
            }
        }

        fn release_journal(&self) {
            let mut s = self.gate.state.lock().unwrap();
            s.1 = true;
            self.gate.cv.notify_all();
        }

        fn maybe_pause(&self, file: File) {
            if matches!(file, File::Journal | File::JournalNext)
                && self
                    .gate
                    .arm
                    .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                let mut s = self.gate.state.lock().unwrap();
                s.0 = true;
                self.gate.cv.notify_all();
                while !s.1 {
                    s = self.gate.cv.wait(s).unwrap();
                }
            }
        }

        fn power_cut(&self) {
            self.sim_root.as_ref().unwrap().power_cut().unwrap();
        }
    }

    impl Disk for PauseJournalDisk {
        fn lanes(&self) -> usize {
            self.inner.lanes()
        }
        fn read_at(
            &self,
            file: File,
            offset: u64,
            buf: &mut [u8],
        ) -> amphora_engine::Result<usize> {
            self.inner.read_at(file, offset, buf)
        }
        fn write_at(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
            self.maybe_pause(file);
            self.inner.write_at(file, offset, data)
        }
        fn sync(&self, file: File) -> amphora_engine::Result<()> {
            self.inner.sync(file)
        }
        fn len(&self, file: File) -> amphora_engine::Result<u64> {
            self.inner.len(file)
        }
        fn truncate(&self, file: File, len: u64) -> amphora_engine::Result<()> {
            self.inner.truncate(file, len)
        }
        fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> amphora_engine::Result<()> {
            self.maybe_pause(file);
            self.inner.write_sync(file, offset, data)
        }
        fn write_vectored_sync(
            &self,
            file: File,
            offset: u64,
            slices: &[&[u8]],
        ) -> amphora_engine::Result<()> {
            self.maybe_pause(file);
            self.inner.write_vectored_sync(file, offset, slices)
        }
        fn create_dir(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.create_dir(name)
        }
        fn open_subdir(&self, name: &str, lanes: usize) -> amphora_engine::Result<Arc<dyn Disk>> {
            let child = self.inner.open_subdir(name, lanes)?;
            Ok(Arc::new(PauseJournalDisk {
                inner: child,
                sim_root: None,
                gate: Arc::clone(&self.gate),
            }))
        }
        fn write_file(&self, name: &str, data: &[u8]) -> amphora_engine::Result<()> {
            self.inner.write_file(name, data)
        }
        fn read_file(&self, name: &str) -> amphora_engine::Result<Option<Vec<u8>>> {
            self.inner.read_file(name)
        }
        fn sync_file(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.sync_file(name)
        }
        fn rename_file(&self, from: &str, to: &str) -> amphora_engine::Result<()> {
            self.inner.rename_file(from, to)
        }
        fn remove_file(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.remove_file(name)
        }
        fn remove_dir_all(&self, name: &str) -> amphora_engine::Result<()> {
            self.inner.remove_dir_all(name)
        }
        fn list_entries(&self) -> amphora_engine::Result<Vec<String>> {
            self.inner.list_entries()
        }
        fn sync_dir(&self) -> amphora_engine::Result<()> {
            self.inner.sync_dir()
        }
    }

    let query_ids = |conn: &Arc<amphora_engine::Connection>| -> Vec<i64> {
        let mut stmt = conn.prepare("SELECT id FROM kv ORDER BY id").unwrap();
        let mut ids = Vec::new();
        stmt.run_with_row_callback(|row| {
            if let Value::Numeric(amphora_engine::Numeric::Integer(id)) = row.get_value(0) {
                ids.push(*id);
            }
            Ok(())
        })
        .unwrap();
        ids
    };

    // Part 1: PITR continuity + on-disk `split_ts` partitioning across a 2-stripe pinned checkpoint.
    let p_disk = Arc::new(PauseJournalDisk::new(777, 1));
    let disk: Arc<dyn Disk> = p_disk.clone();
    let io: Arc<dyn IO> = Arc::new(amphora_engine::MemoryIO::new());
    let sql_db = Arc::new(
        Database::open(
            Arc::clone(&io),
            ":memory:",
            OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(Arc::clone(&disk)),
        )
        .unwrap(),
    );
    let setup = sql_db.connect(ConnectOpts::new()).unwrap();
    exec_sql_retry(&setup, "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)");
    exec_sql_retry(&setup, "INSERT INTO kv VALUES (1, 'base')");
    let storage = setup.versioned_storage().unwrap();
    let mut base_buf = Vec::new();
    let base = storage.export_consistent_base(&mut base_buf).unwrap();
    let mut pin = storage
        .pin_redo_floor_on_gen(base.gen_id, base.snap_ts + 1)
        .unwrap();

    exec_sql_retry(&setup, "INSERT INTO kv VALUES (2, 'turn0_pinned')");
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();

    let spawn_deferred = |db: Arc<Database>| {
        let (tx, rx) = std::sync::mpsc::channel::<Option<i64>>();
        let (tx_done, rx_done) = std::sync::mpsc::channel::<()>();
        let handle = std::thread::spawn(move || {
            let c = db.connect(ConnectOpts::new()).unwrap();
            c.set_versioned_deferred_sync(true);
            while let Ok(Some(id)) = rx.recv() {
                exec_sql_retry(&c, &format!("INSERT INTO kv VALUES ({id}, 'r-{id}')"));
                tx_done.send(()).unwrap();
            }
        });
        (tx, rx_done, handle)
    };
    let (tx_a, rx_a, th_a) = spawn_deferred(Arc::clone(&sql_db));
    let (tx_b, rx_b, th_b) = spawn_deferred(Arc::clone(&sql_db));

    tx_a.send(Some(3)).unwrap();
    rx_a.recv().unwrap();
    tx_b.send(Some(4)).unwrap();
    rx_b.recv().unwrap();

    p_disk.arm_pause_next_journal();
    let st_ckpt = Arc::clone(&storage);
    let th_ckpt = std::thread::spawn(move || {
        st_ckpt
            .checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .unwrap();
    });
    p_disk.wait_until_in_journal();

    tx_a.send(Some(5)).unwrap();
    rx_a.recv().unwrap();
    tx_b.send(Some(6)).unwrap();
    rx_b.recv().unwrap();

    p_disk.release_journal();
    th_ckpt.join().unwrap();

    // Verify `L0T1` has zero `ts <= split_ts` appearing after any `ts > split_ts`.
    let gen_disk = storage.disk_on_gen(base.gen_id).unwrap();
    let raw_t1 = redo::read_raw_segment(&*gen_disk, 0, 1).unwrap();
    let spans_t1 = redo::decode_spans(&raw_t1).unwrap();
    let split_ts = spans_t1
        .iter()
        .find_map(|(r, _)| match r.ops.first() {
            Some(Op::EpochSeal { members, .. }) if members.below.count > 0 => {
                Some(members.split_ts)
            }
            _ => None,
        })
        .expect("L0T1 must contain spanning Op::EpochSeal with below.count > 0");
    let mut saw_above_split = false;
    for (rec, _) in &spans_t1 {
        if rec.ts > split_ts {
            saw_above_split = true;
        } else {
            assert!(
                !saw_above_split,
                "record ts={} <= split_ts={split_ts} must not appear after post-split records in L0T1",
                rec.ts
            );
        }
    }
    assert!(saw_above_split);

    let dur1 = storage.durable_published();
    let recs_all = storage
        .read_committed_redo_records(base.snap_ts, Some(dur1))
        .unwrap();
    assert_eq!(recs_all.len(), 5, "expected rows 2..=6");
    let last_data_ts = recs_all.last().unwrap().record.ts;
    pin.advance(last_data_ts + 1);

    exec_sql_retry(&setup, "INSERT INTO kv VALUES (7, 'after')");
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    let dur2 = storage.durable_published();
    let recs_after = storage
        .read_committed_redo_records(last_data_ts, Some(dur2))
        .expect("PITR read after pin.advance across split_ts epoch must succeed");
    assert_eq!(recs_after.len(), 1);

    // Part 2: Mid-epoch `after_ts` online backup read over a steady-state multi-stripe epoch
    // (NO checkpoint inside the epoch -> `split_ts == from_ts`), both before and after a later
    // checkpoint advances `settled_ts`.
    let pre_steady_ts = dur2;
    pin.advance(pre_steady_ts + 1);
    tx_a.send(Some(8)).unwrap();
    rx_a.recv().unwrap();
    tx_b.send(Some(9)).unwrap();
    rx_b.recv().unwrap();
    tx_a.send(Some(10)).unwrap();
    rx_a.recv().unwrap();
    tx_b.send(Some(11)).unwrap();
    rx_b.recv().unwrap();
    tx_a.send(None).unwrap();
    tx_b.send(None).unwrap();
    th_a.join().unwrap();
    th_b.join().unwrap();

    // Flush the steady-state epoch durably with a sync commit (no checkpoint yet).
    exec_sql_retry(&setup, "INSERT INTO kv VALUES (12, 'seal-steady')");
    let dur_steady = storage.durable_published();
    let steady_recs = storage
        .read_committed_redo_records(pre_steady_ts, Some(dur_steady))
        .unwrap();
    assert_eq!(steady_recs.len(), 5, "expected rows 8..=12");
    let mid_epoch_ts = steady_recs[1].record.ts;
    let mid_before_ckpt = storage
        .read_committed_redo_records(mid_epoch_ts, Some(dur_steady))
        .expect("mid-epoch after_ts read before checkpoint must return exact suffix");
    assert_eq!(mid_before_ckpt.len(), 3);

    // Advance checkpoint past the steady-state epoch while pin protects `pre_steady_ts + 1`.
    storage
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();
    exec_sql_retry(&setup, "INSERT INTO kv VALUES (13, 'post-steady-ckpt')");
    let dur_post_steady = storage.durable_published();
    let mid_after_ckpt = storage
        .read_committed_redo_records(mid_epoch_ts, Some(dur_post_steady))
        .expect("mid-epoch after_ts < checkpoint_ts read must lower validate_from and return exact suffix");
    assert_eq!(mid_after_ckpt.len(), 4);

    // Part 3: Power-cut crash recovery directly after Checkpoint 2's durable EpochSeal.
    let p_disk2 = Arc::new(PauseJournalDisk::new(778, 1));
    let disk2: Arc<dyn Disk> = p_disk2.clone();
    {
        let io2: Arc<dyn IO> = Arc::new(amphora_engine::MemoryIO::new());
        let sql_db2 = Arc::new(
            Database::open(
                Arc::clone(&io2),
                ":memory:",
                OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(Arc::clone(&disk2)),
            )
            .unwrap(),
        );
        let setup2 = sql_db2.connect(ConnectOpts::new()).unwrap();
        exec_sql_retry(&setup2, "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)");
        exec_sql_retry(&setup2, "INSERT INTO kv VALUES (1, 'base')");
        let st2 = setup2.versioned_storage().unwrap();
        let _pin2 = st2.pin_redo_floor(1);
        exec_sql_retry(&setup2, "INSERT INTO kv VALUES (2, 't0')");
        st2.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .unwrap();

        let (ta, ra, ha) = spawn_deferred(Arc::clone(&sql_db2));
        let (tb, rb, hb) = spawn_deferred(Arc::clone(&sql_db2));
        ta.send(Some(3)).unwrap();
        ra.recv().unwrap();
        tb.send(Some(4)).unwrap();
        rb.recv().unwrap();

        p_disk2.arm_pause_next_journal();
        let st2_c = Arc::clone(&st2);
        let hc = std::thread::spawn(move || {
            st2_c
                .checkpoint(CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                })
                .unwrap();
        });
        p_disk2.wait_until_in_journal();
        ta.send(Some(5)).unwrap();
        ra.recv().unwrap();
        tb.send(Some(6)).unwrap();
        rb.recv().unwrap();
        p_disk2.release_journal();
        hc.join().unwrap();

        ta.send(None).unwrap();
        tb.send(None).unwrap();
        ha.join().unwrap();
        hb.join().unwrap();

        assert_eq!(query_ids(&setup2), vec![1, 2, 3, 4, 5, 6]);
        p_disk2.power_cut();
        std::mem::forget(setup2);
        std::mem::forget(st2);
        std::mem::forget(_pin2);
        std::mem::forget(sql_db2);
    }

    let io3: Arc<dyn IO> = Arc::new(amphora_engine::MemoryIO::new());
    let reopened = Database::open(
        io3,
        ":memory:",
        OpenOptions::new(Arc::new(SqliteDialect)).with_versioned_disk(Arc::clone(&disk2)),
    )
    .expect("reopen after power_cut");
    let conn3 = reopened.connect(ConnectOpts::new()).unwrap();
    assert_eq!(
        query_ids(&conn3),
        vec![1, 2, 3, 4, 5, 6],
        "crash recovery after 2-stripe pinned checkpoint EpochSeal must preserve all acknowledged commits"
    );
}
