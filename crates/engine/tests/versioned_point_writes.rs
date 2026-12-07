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

//! End-to-end behavior tests for the unified single-row (`b = 1`) durable `F_FULLFSYNC`
//! SQL point-write pipeline (`Statement::step` / `Statement::step_with_waker` +
//! `Versioned::commit_logged_inner` + built-in group-commit flusher).
//!
//! Requirements covered: `AC-NS.2.1` (strict serializability, duplicate-key & G2 write-skew
//! rejection), `T-T1.3.1` (power-cut durability across close + reopen, zero acknowledgement
//! before `F_FULLFSYNC`).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::task::{Wake, Waker};
use std::time::Duration;

use amphora_engine::{
    ConnectOpts, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO, SqliteDialect,
    StepResult, Value, IO,
};

const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fold_row(id: i64, val: &str) -> u64 {
    let mut h = FNV1A_OFFSET_BASIS;
    h ^= id as u64;
    h = h.wrapping_mul(FNV1A_PRIME);
    for &b in val.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV1A_PRIME);
    }
    h
}

#[derive(Default)]
struct SignalWaker {
    wakes: AtomicUsize,
    notified: Mutex<bool>,
    cv: Condvar,
}

impl SignalWaker {
    fn reset(&self) {
        *self.notified.lock().unwrap() = false;
    }

    fn wait(&self, timeout: Duration) -> bool {
        let mut guard = self.notified.lock().unwrap();
        if *guard {
            *guard = false;
            return true;
        }
        let (mut guard, res) = self.cv.wait_timeout(guard, timeout).unwrap();
        let fired = *guard || !res.timed_out();
        *guard = false;
        fired
    }
}

impl Wake for SignalWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::AcqRel);
        let mut guard = self.notified.lock().unwrap();
        *guard = true;
        self.cv.notify_all();
    }
}

fn open_kv_db(dir: &std::path::Path) -> (Arc<PlatformIO>, Arc<Database>, String) {
    let path = dir.join("kv.db");
    let name = path.to_str().unwrap().to_owned();
    let io = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io.clone(),
        &name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    setup
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    let storage = setup.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();
    drop(setup);
    (io, db, name)
}

fn verify_reopen_count_and_checksum(
    io: &Arc<PlatformIO>,
    name: &str,
    expected_count: usize,
    expected_checksum: u64,
) {
    let reopen_db = Database::open(
        io.clone(),
        name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let conn = reopen_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut stmt = conn.prepare("SELECT id, val FROM kv").unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows.len(), expected_count, "row count mismatch on reopen");
    let mut checksum = 0u64;
    for row in &rows {
        let id = row[0].as_int().unwrap();
        let val = row[1].to_text().unwrap();
        checksum = checksum.wrapping_add(fold_row(id, val));
    }
    assert_eq!(
        checksum, expected_checksum,
        "FNV-1a checksum mismatch on reopen"
    );
}

/// T-T1.3.1: `Statement::step_with_waker` under `PRAGMA synchronous = FULL` returns
/// `StepResult::IO` while `F_FULLFSYNC` is pending, wakes via the registered `Waker`,
/// returns `StepResult::Done` only after durability completes, and survives reopen.
#[test]
fn t_t1_3_1_step_with_waker_yields_io_then_wakes_to_done_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = conn.versioned_storage().unwrap();
    let mut stmt = conn
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let sig = Arc::new(SignalWaker::default());
    let waker = Waker::from(Arc::clone(&sig));
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    stmt.bind_at(p1, Value::from_i64(101)).unwrap();
    stmt.bind_at(p2, Value::from_text("async-durable-row"))
        .unwrap();

    let flushes_before = storage.log_counters().flushes;
    sig.reset();
    let first = stmt.step_with_waker(&waker).unwrap();
    assert!(
        matches!(first, StepResult::IO),
        "expected StepResult::IO while F_FULLFSYNC is pending, got {first:?}"
    );
    let mut steps = 0usize;
    loop {
        assert!(
            sig.wait(Duration::from_secs(10)),
            "waker did not fire within 10s"
        );
        steps += 1;
        match stmt.step_with_waker(&waker).unwrap() {
            StepResult::Done => break,
            StepResult::IO => {
                assert!(steps < 100, "too many IO loops without finishing");
            }
            other => panic!("unexpected step result after wake: {other:?}"),
        }
    }
    assert!(sig.wakes.load(Ordering::Acquire) >= 1);
    assert!(
        storage.log_counters().flushes > flushes_before,
        "Done returned without a real redo flush"
    );
    drop(stmt);
    drop(conn);
    drop(storage);
    drop(db);

    verify_reopen_count_and_checksum(&io, &name, 1, fold_row(101, "async-durable-row"));
}

/// T-T1.3.1: Explicit `BEGIN; INSERT; COMMIT` via `step_with_waker` yields `StepResult::IO`
/// on `COMMIT`, wakes to `StepResult::Done`, and survives close + reopen.
#[test]
fn t_t1_3_1_explicit_commit_step_with_waker_yields_io_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv(id, val) VALUES (7, 'explicit-tx')")
        .unwrap();
    let mut commit_stmt = conn.prepare("COMMIT").unwrap();
    let sig = Arc::new(SignalWaker::default());
    let waker = Waker::from(Arc::clone(&sig));
    sig.reset();
    let first = commit_stmt.step_with_waker(&waker).unwrap();
    assert!(
        matches!(first, StepResult::IO),
        "expected explicit COMMIT to yield StepResult::IO, got {first:?}"
    );
    loop {
        assert!(sig.wait(Duration::from_secs(10)), "COMMIT waker timed out");
        match commit_stmt.step_with_waker(&waker).unwrap() {
            StepResult::Done => break,
            StepResult::IO => {}
            other => panic!("unexpected COMMIT result: {other:?}"),
        }
    }
    drop(commit_stmt);
    drop(conn);
    drop(db);

    verify_reopen_count_and_checksum(&io, &name, 1, fold_row(7, "explicit-tx"));
}

/// T-T1.3.1 & AC-NS.2.1: Resetting a statement mid-`StepResult::IO` clears pending wait state
/// cleanly and preserves same-connection read-your-own-writes + durability on close.
#[test]
fn t_t1_3_1_reset_while_pending_durable_clears_state_and_preserves_ryow() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut stmt = conn
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let sig = Arc::new(SignalWaker::default());
    let waker = Waker::from(Arc::clone(&sig));
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    stmt.bind_at(p1, Value::from_i64(55)).unwrap();
    stmt.bind_at(p2, Value::from_text("reset-mid-io")).unwrap();
    let first = stmt.step_with_waker(&waker).unwrap();
    assert!(
        matches!(first, StepResult::IO),
        "expected StepResult::IO before reset, got {first:?}"
    );
    // Reset before durability finishes.
    stmt.reset().unwrap();

    // Same connection must still see its own committed row.
    let mut sel = conn.prepare("SELECT val FROM kv WHERE id = 55").unwrap();
    let rows = sel.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_text(), Some("reset-mid-io"));

    // Clean close must flush owed writes so reopen sees the row.
    drop(sel);
    drop(stmt);
    conn.close().unwrap();
    drop(conn);
    drop(db);

    verify_reopen_count_and_checksum(&io, &name, 1, fold_row(55, "reset-mid-io"));
}

/// AC-NS.2.1: Concurrent `b = 1` inserts on the exact same primary key collide deterministically
/// (exactly one commits; every loser receives a typed constraint/conflict error).
#[test]
fn ac_ns_2_1_concurrent_b1_duplicate_key_exactly_one_commits() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let threads = 8usize;
    let rounds = 32usize;
    let expected_checksum = Arc::new(AtomicU64::new(0));

    for round in 0..rounds {
        let key = i64::try_from(round + 1).unwrap();
        let barrier = Arc::new(Barrier::new(threads));
        let winners = Arc::new(AtomicUsize::new(0));
        let losers = Arc::new(AtomicUsize::new(0));
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let db = Arc::clone(&db);
                let barrier = Arc::clone(&barrier);
                let winners = Arc::clone(&winners);
                let losers = Arc::clone(&losers);
                let expected_checksum = Arc::clone(&expected_checksum);
                std::thread::spawn(move || {
                    let conn = db
                        .connect(ConnectOpts::new().with_versioned_storage())
                        .unwrap();
                    let mut stmt = conn
                        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
                        .unwrap();
                    let val = format!("winner-{round}-{tid}");
                    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(key))
                        .unwrap();
                    stmt.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_text(val.clone()))
                        .unwrap();
                    barrier.wait();
                    match stmt.run_ignore_rows() {
                        Ok(()) => {
                            winners.fetch_add(1, Ordering::AcqRel);
                            expected_checksum.fetch_add(fold_row(key, &val), Ordering::Relaxed);
                        }
                        Err(
                            LimboError::Constraint(_)
                            | LimboError::WriteWriteConflict
                            | LimboError::SerializationFailure,
                        ) => {
                            losers.fetch_add(1, Ordering::AcqRel);
                        }
                        Err(other) => panic!("unexpected error on duplicate key: {other:?}"),
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(
            winners.load(Ordering::Acquire),
            1,
            "round {round}: must have exactly 1 winner"
        );
        assert_eq!(
            losers.load(Ordering::Acquire),
            threads - 1,
            "round {round}: all other writers must fail cleanly"
        );
    }
    drop(db);

    verify_reopen_count_and_checksum(
        &io,
        &name,
        rounds,
        expected_checksum.load(Ordering::Relaxed),
    );
}

/// AC-NS.2.1: G2 write-skew across two barrier-synchronized writers entering the flat combiner
/// simultaneously is blocked deterministically in every round.
#[test]
fn ac_ns_2_1_g2_write_skew_blocked_across_flat_combiner() {
    let dir = tempfile::tempdir().unwrap();
    let (_io, db, _name) = open_kv_db(dir.path());
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    setup
        .execute("INSERT INTO kv(id, val) VALUES (1, 'on'), (2, 'on')")
        .unwrap();
    drop(setup);

    let rounds = 48usize;
    for round in 0..rounds {
        let reset = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        reset
            .execute("UPDATE kv SET val = 'on' WHERE id IN (1, 2)")
            .unwrap();
        drop(reset);

        let read_barrier = Arc::new(Barrier::new(2));
        let commit_barrier = Arc::new(Barrier::new(2));
        let committed = Arc::new(AtomicUsize::new(0));
        let aborted = Arc::new(AtomicUsize::new(0));

        let spawn_side = |read_id: i64, write_id: i64| {
            let db = Arc::clone(&db);
            let read_barrier = Arc::clone(&read_barrier);
            let commit_barrier = Arc::clone(&commit_barrier);
            let committed = Arc::clone(&committed);
            let aborted = Arc::clone(&aborted);
            std::thread::spawn(move || {
                let conn = db
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                conn.execute("BEGIN").unwrap();
                let mut sel = conn.prepare("SELECT val FROM kv WHERE id = ?").unwrap();
                sel.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(read_id))
                    .unwrap();
                let rows = sel.run_collect_rows().unwrap();
                assert_eq!(rows[0][0].to_text(), Some("on"));
                drop(sel);
                // Ensure both sides have taken snapshots and read before either writes.
                read_barrier.wait();
                let mut upd = conn
                    .prepare("UPDATE kv SET val = 'off' WHERE id = ?")
                    .unwrap();
                upd.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(write_id))
                    .unwrap();
                let upd_res = upd.run_ignore_rows();
                drop(upd);
                commit_barrier.wait();
                let res = upd_res.and_then(|()| conn.execute("COMMIT").map(|_| ()));
                match res {
                    Ok(()) => {
                        committed.fetch_add(1, Ordering::AcqRel);
                    }
                    Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict) => {
                        let _ = conn.execute("ROLLBACK");
                        aborted.fetch_add(1, Ordering::AcqRel);
                    }
                    Err(other) => panic!("round {round}: unexpected G2 error: {other:?}"),
                }
            })
        };

        let h1 = spawn_side(1, 2);
        let h2 = spawn_side(2, 1);
        h1.join().unwrap();
        h2.join().unwrap();
        assert_eq!(
            committed.load(Ordering::Acquire),
            1,
            "round {round}: G2 write-skew must commit at most one writer"
        );
        assert_eq!(
            aborted.load(Ordering::Acquire),
            1,
            "round {round}: G2 write-skew must abort the conflicting writer"
        );
    }
}

/// T-T1.3.1: Pipelined concurrent `step_with_waker` `b = 1` point writes across 4 threads
/// survive full close + reopen with exact count and FNV-1a checksum.
#[test]
fn t_t1_3_1_pipelined_step_with_waker_point_writes_reopen_verified() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let threads = 4usize;
    let per_thread = 64usize;
    let inflight = 16usize;
    let expected_checksum = Arc::new(AtomicU64::new(0));
    let total_io = Arc::new(AtomicUsize::new(0));

    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let db = Arc::clone(&db);
            let io = Arc::clone(&io);
            let expected_checksum = Arc::clone(&expected_checksum);
            let total_io = Arc::clone(&total_io);
            std::thread::spawn(move || {
                let conn = db
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                let mut stmts: Vec<_> = (0..inflight)
                    .map(|_| {
                        conn.prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
                            .unwrap()
                    })
                    .collect();
                let mut active: Vec<Option<(i64, String)>> = vec![None; inflight];
                let sig = Arc::new(SignalWaker::default());
                let waker = Waker::from(Arc::clone(&sig));
                let p1 = NonZeroUsize::new(1).unwrap();
                let p2 = NonZeroUsize::new(2).unwrap();

                let mut submitted = 0usize;
                let mut completed = 0usize;
                let mut local_checksum = 0u64;
                let mut local_io = 0usize;

                while completed < per_thread {
                    sig.reset();
                    let mut made_progress = false;
                    for i in 0..inflight {
                        if active[i].is_none() && submitted < per_thread {
                            let id = i64::try_from(tid * 10_000 + submitted + 1).unwrap();
                            let val = format!("pw-{tid}-{submitted}");
                            stmts[i].reset().unwrap();
                            stmts[i].bind_at(p1, Value::from_i64(id)).unwrap();
                            stmts[i].bind_at(p2, Value::from_text(val.clone())).unwrap();
                            active[i] = Some((id, val));
                            submitted += 1;
                            made_progress = true;
                        }
                        if active[i].is_some() {
                            match stmts[i].step_with_waker(&waker).unwrap() {
                                StepResult::Done => {
                                    let (id, val) = active[i].take().unwrap();
                                    local_checksum =
                                        local_checksum.wrapping_add(fold_row(id, &val));
                                    completed += 1;
                                    made_progress = true;
                                }
                                StepResult::IO => {
                                    local_io += 1;
                                    io.step().unwrap();
                                }
                                other => panic!("unexpected step result: {other:?}"),
                            }
                        }
                    }
                    if !made_progress && completed < per_thread {
                        assert!(
                            sig.wait(Duration::from_secs(10)),
                            "pipelined waker timed out (completed={completed}/{per_thread})"
                        );
                    }
                }
                expected_checksum.fetch_add(local_checksum, Ordering::Relaxed);
                total_io.fetch_add(local_io, Ordering::Relaxed);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(
        total_io.load(Ordering::Acquire) > 0,
        "pipelined step_with_waker must yield StepResult::IO while F_FULLFSYNC is pending"
    );
    drop(db);

    verify_reopen_count_and_checksum(
        &io,
        &name,
        threads * per_thread,
        expected_checksum.load(Ordering::Relaxed),
    );
}

/// T-T1.3.1: Synchronous blocking `Statement::step()` callers under `PRAGMA synchronous = FULL`
/// automatically coalesce through the built-in group-commit flusher and survive close + reopen.
#[test]
fn t_t1_3_1_blocking_step_group_commits_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let probe_conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = probe_conn.versioned_storage().unwrap();
    drop(probe_conn);

    let flushes_before = storage.log_counters().flushes;
    let threads = 16usize;
    let per_thread = 12usize;
    let barrier = Arc::new(Barrier::new(threads));
    let expected_checksum = Arc::new(AtomicU64::new(0));
    let any_err = Arc::new(AtomicBool::new(false));

    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let expected_checksum = Arc::clone(&expected_checksum);
            let any_err = Arc::clone(&any_err);
            std::thread::spawn(move || {
                let conn = db
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                let mut stmt = conn
                    .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
                    .unwrap();
                let p1 = NonZeroUsize::new(1).unwrap();
                let p2 = NonZeroUsize::new(2).unwrap();
                let mut local_checksum = 0u64;
                barrier.wait();
                for seq in 0..per_thread {
                    let id = i64::try_from(tid * 10_000 + seq + 1).unwrap();
                    let val = format!("sync-{tid}-{seq}");
                    stmt.reset().unwrap();
                    stmt.bind_at(p1, Value::from_i64(id)).unwrap();
                    stmt.bind_at(p2, Value::from_text(val.clone())).unwrap();
                    if stmt.run_ignore_rows().is_err() {
                        any_err.store(true, Ordering::Release);
                        return;
                    }
                    local_checksum = local_checksum.wrapping_add(fold_row(id, &val));
                }
                expected_checksum.fetch_add(local_checksum, Ordering::Relaxed);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(!any_err.load(Ordering::Acquire));
    let flushes_during = storage.log_counters().flushes - flushes_before;
    let total_commits = (threads * per_thread) as u64;
    assert!(flushes_during >= 1, "must perform real F_FULLFSYNC flushes");
    assert!(
        flushes_during < total_commits,
        "16 concurrent blocking threads should coalesce flushes: flushes={flushes_during} total={total_commits}"
    );
    drop(storage);
    drop(db);

    verify_reopen_count_and_checksum(
        &io,
        &name,
        threads * per_thread,
        expected_checksum.load(Ordering::Relaxed),
    );
}

/// AC-NS.2.1 + T-T1.3.1: Parallel lock-free b=1 point writers running concurrently with explicit
/// SSI G2 write-skew transactions and `PRAGMA synchronous = FULL` readers never miss a G2 cycle,
/// never observe a snapshot prefix hole, and recover exact count + checksum after reopen.
#[test]
fn ac_ns_2_1_parallel_writes_with_concurrent_ssi_write_skew_and_readers() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    setup
        .execute("CREATE TABLE skew (k INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    setup
        .execute("INSERT INTO skew(k, v) VALUES (1, 1), (2, 1)")
        .unwrap();
    let storage = setup.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();
    drop(setup);

    let writers = 6usize;
    let per_writer = 200usize;
    let barrier = Arc::new(Barrier::new(writers + 3));
    let done = Arc::new(AtomicBool::new(false));
    let expected_checksum = Arc::new(AtomicU64::new(0));
    let ssi_rounds_completed = Arc::new(AtomicUsize::new(0));
    let ssi_conflicts_caught = Arc::new(AtomicUsize::new(0));
    let reader_scans = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::new();
    for tid in 0..writers {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        let expected_checksum = Arc::clone(&expected_checksum);
        handles.push(std::thread::spawn(move || {
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            conn.set_versioned_deferred_sync(true);
            let mut stmt = conn
                .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
                .unwrap();
            let p1 = NonZeroUsize::new(1).unwrap();
            let p2 = NonZeroUsize::new(2).unwrap();
            let mut local_checksum = 0u64;
            barrier.wait();
            for seq in 0..per_writer {
                let id = i64::try_from(tid * 100_000 + seq + 1).unwrap();
                let val = format!("par-{tid}-{seq}");
                loop {
                    stmt.reset().unwrap();
                    stmt.bind_at(p1, Value::from_i64(id)).unwrap();
                    stmt.bind_at(p2, Value::from_text(val.clone())).unwrap();
                    match stmt.run_ignore_rows() {
                        Ok(()) => break,
                        Err(
                            LimboError::SerializationFailure
                            | LimboError::WriteWriteConflict
                            | LimboError::Busy
                            | LimboError::BusySnapshot,
                        ) => continue,
                        Err(e) => panic!("parallel writer {tid} failed: {e}"),
                    }
                }
                local_checksum = local_checksum.wrapping_add(fold_row(id, &val));
            }
            let last_ts = conn.last_versioned_commit_ts();
            if last_ts > 0 {
                let st = conn.versioned_storage().unwrap();
                st.wait_durable(last_ts).unwrap();
            }
            expected_checksum.fetch_add(local_checksum, Ordering::Relaxed);
        }));
    }

    let db_a = Arc::clone(&db);
    let db_b = Arc::clone(&db);
    let barrier_a = Arc::clone(&barrier);
    let barrier_b = Arc::clone(&barrier);
    let done_a = Arc::clone(&done);
    let done_b = Arc::clone(&done);
    let round_barrier = Arc::new(Barrier::new(2));
    let rb_a = Arc::clone(&round_barrier);
    let rb_b = Arc::clone(&round_barrier);
    let rounds_ctr = Arc::clone(&ssi_rounds_completed);
    let conflicts_ctr = Arc::clone(&ssi_conflicts_caught);

    let ssi_a = std::thread::spawn(move || {
        let conn = db_a
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        barrier_a.wait();
        for round in 0..25usize {
            let _ = done_a.load(Ordering::Acquire);
            conn.execute("UPDATE skew SET v = 1 WHERE k IN (1, 2)")
                .unwrap();
            rb_a.wait();
            conn.execute("BEGIN").unwrap();
            let mut sum_stmt = conn.prepare("SELECT sum(v) FROM skew").unwrap();
            let sum = sum_stmt.run_collect_rows().unwrap()[0][0].as_int().unwrap();
            drop(sum_stmt);
            rb_a.wait();
            let committed = if sum >= 2 {
                match conn.execute("UPDATE skew SET v = 0 WHERE k = 1") {
                    Ok(()) => match conn.execute("COMMIT") {
                        Ok(()) => true,
                        Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict) => {
                            let _ = conn.execute("ROLLBACK");
                            conflicts_ctr.fetch_add(1, Ordering::Relaxed);
                            false
                        }
                        Err(e) => panic!("ssi_a commit round {round}: {e}"),
                    },
                    Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict) => {
                        let _ = conn.execute("ROLLBACK");
                        conflicts_ctr.fetch_add(1, Ordering::Relaxed);
                        false
                    }
                    Err(e) => panic!("ssi_a update round {round}: {e}"),
                }
            } else {
                conn.execute("ROLLBACK").unwrap();
                false
            };
            rb_a.wait();
            let mut check = conn.prepare("SELECT sum(v) FROM skew").unwrap();
            let after = check.run_collect_rows().unwrap()[0][0].as_int().unwrap();
            drop(check);
            assert!(
                after >= 1,
                "G2 write skew violation on round {round}: sum(v)={after} (a_committed={committed})"
            );
            rounds_ctr.fetch_add(1, Ordering::Relaxed);
        }
    });

    let conflicts_ctr_b = Arc::clone(&ssi_conflicts_caught);
    let ssi_b = std::thread::spawn(move || {
        let conn = db_b
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        barrier_b.wait();
        for round in 0..25usize {
            let _ = done_b.load(Ordering::Acquire);
            rb_b.wait();
            conn.execute("BEGIN").unwrap();
            let mut sum_stmt = conn.prepare("SELECT sum(v) FROM skew").unwrap();
            let sum = sum_stmt.run_collect_rows().unwrap()[0][0].as_int().unwrap();
            drop(sum_stmt);
            rb_b.wait();
            if sum >= 2 {
                match conn.execute("UPDATE skew SET v = 0 WHERE k = 2") {
                    Ok(()) => match conn.execute("COMMIT") {
                        Ok(()) => {}
                        Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict) => {
                            let _ = conn.execute("ROLLBACK");
                            conflicts_ctr_b.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => panic!("ssi_b commit round {round}: {e}"),
                    },
                    Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict) => {
                        let _ = conn.execute("ROLLBACK");
                        conflicts_ctr_b.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => panic!("ssi_b update round {round}: {e}"),
                }
            } else {
                conn.execute("ROLLBACK").unwrap();
            }
            rb_b.wait();
        }
    });

    let db_r = Arc::clone(&db);
    let barrier_r = Arc::clone(&barrier);
    let done_r = Arc::clone(&done);
    let scans_r = Arc::clone(&reader_scans);
    let reader = std::thread::spawn(move || {
        let conn = db_r
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let mut stmt = conn.prepare("SELECT count(*) FROM kv").unwrap();
        let mut prev_count = 0i64;
        barrier_r.wait();
        while !done_r.load(Ordering::Acquire) {
            stmt.reset().unwrap();
            let rows = stmt.run_collect_rows().unwrap();
            let cnt = rows[0][0].as_int().unwrap();
            assert!(
                cnt >= prev_count,
                "monotonic durable snapshot violated: {cnt} < {prev_count}"
            );
            prev_count = cnt;
            scans_r.fetch_add(1, Ordering::Relaxed);
        }
    });

    for h in handles {
        h.join().unwrap();
    }
    ssi_a.join().unwrap();
    ssi_b.join().unwrap();
    done.store(true, Ordering::Release);
    reader.join().unwrap();

    assert_eq!(ssi_rounds_completed.load(Ordering::Relaxed), 25);
    assert!(
        ssi_conflicts_caught.load(Ordering::Relaxed) >= 25,
        "at least one writer per G2 round must abort with SerializationFailure"
    );
    assert!(reader_scans.load(Ordering::Relaxed) > 0);

    storage.sync_through(storage.newest()).unwrap();
    drop(storage);
    drop(db);

    verify_reopen_count_and_checksum(
        &io,
        &name,
        writers * per_writer,
        expected_checksum.load(Ordering::Relaxed),
    );
}

/// AC-NS.2.1: Concurrent parallel b=1 point writers racing with live DDL (`CREATE TABLE` /
/// `DROP TABLE`) observe clean `SchemaConflict` retryability with zero lost writes or corruption.
#[test]
fn ac_ns_2_1_parallel_writes_with_concurrent_ddl_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let writers = 4usize;
    let per_writer = 250usize;
    let barrier = Arc::new(Barrier::new(writers + 1));
    let expected_checksum = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::new();
    for tid in 0..writers {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        let expected_checksum = Arc::clone(&expected_checksum);
        handles.push(std::thread::spawn(move || {
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            conn.set_versioned_deferred_sync(true);
            let p1 = NonZeroUsize::new(1).unwrap();
            let p2 = NonZeroUsize::new(2).unwrap();
            let mut local_checksum = 0u64;
            barrier.wait();
            for seq in 0..per_writer {
                let id = i64::try_from(tid * 100_000 + seq + 1).unwrap();
                let val = format!("ddl-{tid}-{seq}");
                loop {
                    let mut stmt = match conn.prepare("INSERT INTO kv(id, val) VALUES (?, ?)") {
                        Ok(s) => s,
                        Err(LimboError::SchemaUpdated | LimboError::SchemaConflict) => continue,
                        Err(e) => panic!("prepare failed: {e}"),
                    };
                    stmt.bind_at(p1, Value::from_i64(id)).unwrap();
                    stmt.bind_at(p2, Value::from_text(val.clone())).unwrap();
                    match stmt.run_ignore_rows() {
                        Ok(()) => break,
                        Err(
                            LimboError::SchemaConflict
                            | LimboError::SchemaUpdated
                            | LimboError::SerializationFailure
                            | LimboError::WriteWriteConflict
                            | LimboError::Busy
                            | LimboError::BusySnapshot,
                        ) => continue,
                        Err(e) => panic!("write during DDL failed: {e}"),
                    }
                }
                local_checksum = local_checksum.wrapping_add(fold_row(id, &val));
            }
            let last_ts = conn.last_versioned_commit_ts();
            if last_ts > 0 {
                let st = conn.versioned_storage().unwrap();
                st.wait_durable(last_ts).unwrap();
            }
            expected_checksum.fetch_add(local_checksum, Ordering::Relaxed);
        }));
    }

    let db_ddl = Arc::clone(&db);
    let barrier_ddl = Arc::clone(&barrier);
    let ddl_thread = std::thread::spawn(move || {
        let conn = db_ddl
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        barrier_ddl.wait();
        for i in 0..8usize {
            let create_sql = format!("CREATE TABLE aux_{i} (x INTEGER PRIMARY KEY)");
            loop {
                match conn.execute(&create_sql) {
                    Ok(()) => break,
                    Err(
                        LimboError::SchemaConflict
                        | LimboError::SchemaUpdated
                        | LimboError::SerializationFailure
                        | LimboError::WriteWriteConflict
                        | LimboError::Busy,
                    ) => continue,
                    Err(e) => panic!("CREATE TABLE aux_{i}: {e}"),
                }
            }
            let drop_sql = format!("DROP TABLE aux_{i}");
            loop {
                match conn.execute(&drop_sql) {
                    Ok(()) => break,
                    Err(
                        LimboError::SchemaConflict
                        | LimboError::SchemaUpdated
                        | LimboError::SerializationFailure
                        | LimboError::WriteWriteConflict
                        | LimboError::Busy,
                    ) => continue,
                    Err(e) => panic!("DROP TABLE aux_{i}: {e}"),
                }
            }
        }
    });

    for h in handles {
        h.join().unwrap();
    }
    ddl_thread.join().unwrap();

    let probe = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = probe.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();
    drop(probe);
    drop(storage);
    drop(db);

    verify_reopen_count_and_checksum(
        &io,
        &name,
        writers * per_writer,
        expected_checksum.load(Ordering::Relaxed),
    );
}

/// AC-NS.2.1 + CLAUDE.md §2: Inline head pruning bounds retained `HeadShard` entries during
/// sustained b=1 point inserts while preserving exact snapshot isolation for any pinned older
/// reader and 100% durability across close + reopen.
#[test]
fn ac_ns_2_1_inline_head_pruning_bounds_heads_and_preserves_pinned_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let writer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    writer.set_versioned_deferred_sync(true);
    let storage = writer.versioned_storage().unwrap();

    let mut stmt = writer
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut expected_checksum = 0u64;
    for id in 1..=10i64 {
        let val = format!("seed-{id}");
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(id)).unwrap();
        stmt.bind_at(p2, Value::from_text(val.clone())).unwrap();
        stmt.run_ignore_rows().unwrap();
        expected_checksum = expected_checksum.wrapping_add(fold_row(id, &val));
    }
    storage.sync_through(storage.newest()).unwrap();

    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    reader.execute("BEGIN").unwrap();
    let mut cnt_stmt = reader.prepare("SELECT count(*) FROM kv").unwrap();
    assert_eq!(
        cnt_stmt.run_collect_rows().unwrap()[0][0].as_int(),
        Some(10)
    );

    for id in 11..=4_010i64 {
        let val = format!("pinned-{id}");
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(id)).unwrap();
        stmt.bind_at(p2, Value::from_text(val.clone())).unwrap();
        stmt.run_ignore_rows().unwrap();
        expected_checksum = expected_checksum.wrapping_add(fold_row(id, &val));
    }
    cnt_stmt.reset().unwrap();
    assert_eq!(
        cnt_stmt.run_collect_rows().unwrap()[0][0].as_int(),
        Some(10),
        "pinned reader must never see rows inserted after its snapshot"
    );
    drop(cnt_stmt);
    reader.execute("COMMIT").unwrap();
    drop(reader);

    storage.sync_through(storage.newest()).unwrap();
    for id in 4_011..=20_010i64 {
        let val = format!("pruned-{id}");
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(id)).unwrap();
        stmt.bind_at(p2, Value::from_text(val.clone())).unwrap();
        stmt.run_ignore_rows().unwrap();
        expected_checksum = expected_checksum.wrapping_add(fold_row(id, &val));
        if id % 2_000 == 0 {
            storage.sync_through(storage.newest()).unwrap();
        }
    }
    let retained_heads = storage.meter().versioned_rows;
    assert!(
        retained_heads < 10_000,
        "inline head pruning must bound HeadShard growth: retained_heads={retained_heads} after 20010 inserts"
    );

    storage.sync_through(storage.newest()).unwrap();
    drop(stmt);
    drop(writer);
    drop(storage);
    drop(db);

    verify_reopen_count_and_checksum(&io, &name, 20_010, expected_checksum);
}

/// AC-NS.2.1: Deferred-visible parallel writes preserve exact read-your-writes across duplicate
/// primary-key inserts, point updates, range updates, and immediate reads without sealing on
/// disjoint inserts, and survive close + reopen.
#[test]
fn ac_ns_2_1_deferred_unsealed_ryow_duplicate_pk_update_and_select() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.set_versioned_deferred_sync(true);
    let storage = conn.versioned_storage().unwrap();

    let mut ins = conn
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();

    // Insert id=1 (stays unsealed in deferred mode), then immediately re-insert id=1.
    ins.reset().unwrap();
    ins.bind_at(p1, Value::from_i64(1)).unwrap();
    ins.bind_at(p2, Value::from_text("v1")).unwrap();
    ins.run_ignore_rows().unwrap();

    ins.reset().unwrap();
    ins.bind_at(p1, Value::from_i64(1)).unwrap();
    ins.bind_at(p2, Value::from_text("dup")).unwrap();
    let dup = ins.run_ignore_rows();
    assert!(
        matches!(dup, Err(LimboError::Constraint(_))),
        "same-connection duplicate PK after unsealed write must raise Constraint, got {dup:?}"
    );

    // Point UPDATE on unsealed row must see and mutate it.
    conn.execute("UPDATE kv SET val = 'v2' WHERE id = 1")
        .unwrap();
    let mut sel = conn.prepare("SELECT val FROM kv WHERE id = 1").unwrap();
    let rows = sel.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_text(), Some("v2"));

    // Insert id=2 (unsealed) then range UPDATE `WHERE id > 1` (scans via first_after).
    ins.reset().unwrap();
    ins.bind_at(p1, Value::from_i64(2)).unwrap();
    ins.bind_at(p2, Value::from_text("a")).unwrap();
    ins.run_ignore_rows().unwrap();
    conn.execute("UPDATE kv SET val = 'b' WHERE id > 1")
        .unwrap();

    let mut sel2 = conn.prepare("SELECT val FROM kv WHERE id = 2").unwrap();
    let rows2 = sel2.run_collect_rows().unwrap();
    assert_eq!(rows2.len(), 1);
    assert_eq!(rows2[0][0].to_text(), Some("b"));

    storage.sync_through(storage.newest()).unwrap();
    drop(sel2);
    drop(sel);
    drop(ins);
    drop(conn);
    drop(storage);
    drop(db);

    let expected_checksum = fold_row(1, "v2").wrapping_add(fold_row(2, "b"));
    verify_reopen_count_and_checksum(&io, &name, 2, expected_checksum);
}

/// CLAUDE.md §2: Explicit `sync_through(newest())` sweeps ripe live heads down to zero so
/// subsequent point reads hit the lock-free zero-head fast path (`HEAD_ANY_BIT == 0`) even when
/// background collection ran earlier while `durable_visible` lagged.
#[test]
fn sync_through_clears_versioned_heads_for_zero_head_reads() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.set_versioned_deferred_sync(true);
    let storage = conn.versioned_storage().unwrap();

    let mut ins = conn
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut expected_checksum = 0u64;
    for batch in 0..10i64 {
        conn.execute("BEGIN").unwrap();
        for j in 1..=1_000i64 {
            let id = batch * 1_000 + j;
            let val = format!("row-{id:08}");
            ins.reset().unwrap();
            ins.bind_at(p1, Value::from_i64(id)).unwrap();
            ins.bind_at(p2, Value::from_text(val.clone())).unwrap();
            ins.run_ignore_rows().unwrap();
            expected_checksum = expected_checksum.wrapping_add(fold_row(id, &val));
        }
        conn.execute("COMMIT").unwrap();
    }

    storage.sync_through(storage.newest()).unwrap();
    assert_eq!(
        storage.meter().versioned_rows,
        0,
        "sync_through(newest()) must reclaim all ripe live heads so point reads bypass HeadShard"
    );

    drop(ins);
    drop(conn);
    drop(storage);
    drop(db);

    verify_reopen_count_and_checksum(&io, &name, 10_000, expected_checksum);
}

/// AC-NS.2.1 (Inline MVCC Edge Case 1): Fresh unique-key inserts stay inline in leaf cells with
/// zero `HeadShard` entries (`versioned_rows == 0`) while older open snapshots strictly hide them.
#[test]
fn inline_mvcc_edge1_zero_head_alloc_and_older_snapshot_hides_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let old_conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let writer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = writer.versioned_storage().unwrap();

    // Pin an older snapshot before any rows exist.
    old_conn.execute("BEGIN").unwrap();
    let mut old_cnt = old_conn.prepare("SELECT count(*) FROM kv").unwrap();
    assert_eq!(old_cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(0));

    let mut ins = writer
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut checksum = 0u64;
    for id in 1..=500i64 {
        let val = format!("inline-{id:04}");
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(id)).unwrap();
        ins.bind_at(p2, Value::from_text(val.clone())).unwrap();
        ins.run_ignore_rows().unwrap();
        checksum = checksum.wrapping_add(fold_row(id, &val));
    }

    assert_eq!(
        storage.meter().versioned_rows,
        0,
        "fresh unique-key inserts must stay inline in leaf cells with zero HeadShard entries"
    );

    // Older snapshot must see 0 rows on both scan and point lookup.
    old_cnt.reset().unwrap();
    assert_eq!(old_cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(0));
    let mut old_pt = old_conn.prepare("SELECT val FROM kv WHERE id = ?").unwrap();
    for probe in [1i64, 250, 500] {
        old_pt.reset().unwrap();
        old_pt.bind_at(p1, Value::from_i64(probe)).unwrap();
        assert!(
            old_pt.run_collect_rows().unwrap().is_empty(),
            "older snapshot must not see inline insert id={probe}"
        );
    }

    // Fresh reader sees all 500 rows.
    let fresh = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut fresh_cnt = fresh.prepare("SELECT count(*) FROM kv").unwrap();
    assert_eq!(
        fresh_cnt.run_collect_rows().unwrap()[0][0].as_int(),
        Some(500)
    );
    let mut fresh_pt = fresh.prepare("SELECT val FROM kv WHERE id = ?").unwrap();
    fresh_pt.bind_at(p1, Value::from_i64(250)).unwrap();
    assert_eq!(
        fresh_pt.run_collect_rows().unwrap()[0][0].to_text(),
        Some("inline-0250")
    );

    old_conn.execute("COMMIT").unwrap();
    storage.sync_through(storage.newest()).unwrap();
    drop((
        old_cnt, old_pt, old_conn, ins, writer, fresh_cnt, fresh_pt, fresh, storage, db,
    ));
    verify_reopen_count_and_checksum(&io, &name, 500, checksum);
}

/// AC-NS.2.1 (Inline MVCC Edge Case 2): Concurrent writers colliding on an open or
/// committed-after-start inline-writer cell observe exact First-Writer-Wins conflicts.
#[test]
fn inline_mvcc_edge2_concurrent_fww_conflict_open_and_committed() {
    let dir = tempfile::tempdir().unwrap();
    let (_io, db, _name) = open_kv_db(dir.path());
    let t1 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let t2 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let t3 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let t4 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    // T1 opens an uncommitted inline insert of id = 42.
    t1.execute("BEGIN").unwrap();
    t1.execute("INSERT INTO kv(id, val) VALUES (42, 'from-t1')")
        .unwrap();

    // T2, T3, T4 pin snapshots before T1 commits.
    for c in [&t2, &t3, &t4] {
        c.execute("BEGIN").unwrap();
        let mut s = c.prepare("SELECT count(*) FROM kv").unwrap();
        assert_eq!(s.run_collect_rows().unwrap()[0][0].as_int(), Some(0));
    }

    // T2 colliding with T1's open inline cell must get FWW conflict.
    let err_open = t2
        .execute("INSERT INTO kv(id, val) VALUES (42, 'from-t2')")
        .unwrap_err();
    assert!(
        matches!(
            err_open,
            LimboError::WriteWriteConflict
                | LimboError::SerializationFailure
                | LimboError::Busy
                | LimboError::BusySnapshot
        ),
        "expected FWW conflict against open inline insert, got {err_open:?}"
    );
    let _ = t2.execute("ROLLBACK");

    // T1 commits; T3 (started before T1 committed) inserting same key must get FWW conflict.
    t1.execute("COMMIT").unwrap();
    let err_committed_ins = t3
        .execute("INSERT INTO kv(id, val) VALUES (42, 'from-t3')")
        .unwrap_err();
    assert!(
        matches!(
            err_committed_ins,
            LimboError::WriteWriteConflict
                | LimboError::SerializationFailure
                | LimboError::Busy
                | LimboError::BusySnapshot
        ),
        "expected FWW conflict against newer committed inline insert, got {err_committed_ins:?}"
    );
    let _ = t3.execute("ROLLBACK");

    // T4 (started before T1 committed) reading/deleting id = 42 AND writing another key (99)
    // must NOT commit cleanly — Precision/SSI must detect the rw-conflict against T1's inline row.
    let err_committed_del = t4
        .execute("DELETE FROM kv WHERE id = 42")
        .and_then(|()| t4.execute("INSERT INTO kv(id, val) VALUES (99, 'from-t4')"));
    let t4_final = match err_committed_del {
        Ok(()) => t4.execute("COMMIT"),
        Err(e) => Err(e),
    };
    assert!(
        matches!(
            t4_final,
            Err(LimboError::WriteWriteConflict
                | LimboError::SerializationFailure
                | LimboError::Busy
                | LimboError::BusySnapshot)
        ),
        "expected FWW/SSI conflict deleting newer committed inline insert, got {t4_final:?}"
    );
    let _ = t4.execute("ROLLBACK");

    let storage = t1.versioned_storage().unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    // Verify T1's committed row is intact.
    let mut check = t1.prepare("SELECT val FROM kv WHERE id = 42").unwrap();
    assert_eq!(
        check.run_collect_rows().unwrap()[0][0].to_text(),
        Some("from-t1")
    );
}

/// AC-NS.2.1 (Inline MVCC Edge Case 3): Full `ROLLBACK` and `ROLLBACK TO SAVEPOINT` remove
/// rolled-back inline cells cleanly and restore pre-savepoint inline values.
#[test]
fn inline_mvcc_edge3_abort_and_savepoint_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = conn.versioned_storage().unwrap();

    // Full rollback of fresh inline inserts leaves table empty and reusable.
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv(id, val) VALUES (10, 'abort-me')")
        .unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);
    let mut cnt = conn.prepare("SELECT count(*) FROM kv").unwrap();
    assert_eq!(cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(0));

    // Re-inserting rolled-back key plus savepoint rollback of fresh insert and in-txn update.
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv(id, val) VALUES (10, 'kept-v1')")
        .unwrap();
    conn.execute("SAVEPOINT sp1").unwrap();
    conn.execute("INSERT INTO kv(id, val) VALUES (20, 'sp-drop')")
        .unwrap();
    conn.execute("UPDATE kv SET val = 'kept-v2' WHERE id = 10")
        .unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);
    conn.execute("ROLLBACK TO sp1").unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    // Also test inline insert -> savepoint -> delete -> rollback to savepoint.
    conn.execute("SAVEPOINT sp2").unwrap();
    conn.execute("DELETE FROM kv WHERE id = 10").unwrap();
    conn.execute("INSERT INTO kv(id, val) VALUES (30, 'sp2-drop')")
        .unwrap();
    conn.execute("ROLLBACK TO sp2").unwrap();
    conn.execute("COMMIT").unwrap();

    let mut sel = conn.prepare("SELECT id, val FROM kv ORDER BY id").unwrap();
    let rows = sel.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int(), Some(10));
    assert_eq!(rows[0][1].to_text(), Some("kept-v1"));

    storage.sync_through(storage.newest()).unwrap();
    drop((cnt, sel, conn, storage, db));
    verify_reopen_count_and_checksum(&io, &name, 1, fold_row(10, "kept-v1"));
}

/// AC-NS.2.1 (Inline MVCC): a savepoint rollback that rewrites the transaction's own inline insert
/// past the room its cell has left moves the cell; commit stamps the moved, live cell and never
/// the dead copy left behind, so the row reads back after 512 later commits, a checkpoint, and a
/// reopen.
#[test]
fn inline_savepoint_rewrite_that_moves_the_cell_commits_the_live_cell() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = conn.versioned_storage().unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv(id, val) VALUES (10, 'kept-version-one')")
        .unwrap();
    conn.execute("SAVEPOINT sp1").unwrap();
    conn.execute("UPDATE kv SET val = 'x' WHERE id = 10")
        .unwrap();
    conn.execute("ROLLBACK TO sp1").unwrap();
    conn.execute("COMMIT").unwrap();

    let mut ins = conn
        .prepare("INSERT INTO kv(id, val) VALUES (?1, ?2)")
        .unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut checksum = fold_row(10, "kept-version-one");
    for id in 1_000..1_512i64 {
        let val = format!("tiny-{id}");
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(id)).unwrap();
        ins.bind_at(p2, Value::from_text(val.clone())).unwrap();
        ins.run_ignore_rows().unwrap();
        checksum = checksum.wrapping_add(fold_row(id, &val));
    }
    let mut pt = conn.prepare("SELECT val FROM kv WHERE id = 10").unwrap();
    assert_eq!(
        pt.run_collect_rows().unwrap()[0][0].to_text(),
        Some("kept-version-one")
    );
    storage
        .checkpoint(amphora_engine::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })
        .unwrap();
    drop((ins, pt, conn, storage, db));

    verify_reopen_count_and_checksum(&io, &name, 513, checksum);
    let reopen = Database::open(
        io,
        &name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let c = reopen
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut pt = c.prepare("SELECT val FROM kv WHERE id = 10").unwrap();
    assert_eq!(
        pt.run_collect_rows().unwrap()[0][0].to_text(),
        Some("kept-version-one")
    );
}

/// AC-NS.2.1: closing a connection inside an explicit transaction that wrote only an attached
/// database ends that transaction: another connection sees none of its rows and writes the table
/// without waiting on it.
#[test]
fn close_inside_explicit_txn_rolls_back_its_attached_writes() {
    let dir = tempfile::tempdir().unwrap();
    let main = dir.path().join("main.db");
    let db = Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        main.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_attach(true)),
    )
    .unwrap();
    let aux = dir.path().join("aux.db");
    let attach = format!("ATTACH '{}' AS aux", aux.to_str().unwrap());

    let c1 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    c1.execute(&attach).unwrap();
    c1.execute("CREATE TABLE aux.t (x INTEGER)").unwrap();
    c1.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
        .unwrap();
    c1.execute("BEGIN").unwrap();
    c1.execute("INSERT INTO aux.t VALUES (1)").unwrap();
    c1.execute("INSERT INTO kv(id, val) VALUES (7, 'c1')")
        .unwrap();
    c1.close().unwrap();

    let c2 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    c2.execute(&attach).unwrap();
    let mut cnt = c2.prepare("SELECT count(*) FROM aux.t").unwrap();
    assert_eq!(cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(0));
    c2.execute("INSERT INTO aux.t VALUES (2)").unwrap();
    let mut all = c2.prepare("SELECT x FROM aux.t").unwrap();
    let rows = all.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_int(), Some(2));
    c2.execute("INSERT INTO kv(id, val) VALUES (7, 'c2')")
        .unwrap();
    let mut kv = c2.prepare("SELECT val FROM kv").unwrap();
    let rows = kv.run_collect_rows().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].to_text(), Some("c2"));
    assert!(c1.get_auto_commit());
}

/// AC-NS.2.1 (Inline MVCC Edge Case 4): Second transaction updating or deleting a committed
/// inline cell while `ts_1 > lwm` promotes cleanly to `UndoSlabBank + HeadShard` preserving both
/// pre-insert (`absent`) and post-insert (`v1`) snapshot visibility; aborting preserves them too;
/// once `ts_1 <= lwm`, subsequent updates strip `INLINE_WRITER` cleanly.
#[test]
fn inline_mvcc_edge4_second_tx_update_and_delete_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let s_before = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let s_mid = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let w = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = w.versioned_storage().unwrap();

    // Pin S_before before rows 1 and 2 exist.
    s_before.execute("BEGIN").unwrap();
    let mut b_sel = s_before
        .prepare("SELECT id, val FROM kv ORDER BY id")
        .unwrap();
    assert!(b_sel.run_collect_rows().unwrap().is_empty());

    // T1 inserts rows 1 and 2 inline and commits (ts_1 > lwm because S_before is open).
    w.execute("INSERT INTO kv(id, val) VALUES (1, 'v1')")
        .unwrap();
    w.execute("INSERT INTO kv(id, val) VALUES (2, 'd1')")
        .unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    // Pin S_mid seeing (1, 'v1') and (2, 'd1').
    s_mid.execute("BEGIN").unwrap();
    let mut m_sel = s_mid.prepare("SELECT id, val FROM kv ORDER BY id").unwrap();
    assert_eq!(m_sel.run_collect_rows().unwrap().len(), 2);

    // T_abort updates id=1 then rolls back: S_before must still see absent, S_mid 'v1'.
    w.execute("BEGIN").unwrap();
    w.execute("UPDATE kv SET val = 'aborted' WHERE id = 1")
        .unwrap();
    w.execute("ROLLBACK").unwrap();
    b_sel.reset().unwrap();
    assert!(b_sel.run_collect_rows().unwrap().is_empty());
    m_sel.reset().unwrap();
    let mid_rows = m_sel.run_collect_rows().unwrap();
    assert_eq!(mid_rows.len(), 2);
    assert_eq!(mid_rows[0][1].to_text(), Some("v1"));

    // T2 updates id=1 -> 'v2' and deletes id=2 while S_before and S_mid are open.
    w.execute("UPDATE kv SET val = 'v2' WHERE id = 1").unwrap();
    w.execute("DELETE FROM kv WHERE id = 2").unwrap();

    // S_before must STILL see 0 rows (both point and scan)!
    b_sel.reset().unwrap();
    assert!(
        b_sel.run_collect_rows().unwrap().is_empty(),
        "S_before must still hide promoted inline rows"
    );
    let mut b_pt = s_before.prepare("SELECT val FROM kv WHERE id = 1").unwrap();
    assert!(b_pt.run_collect_rows().unwrap().is_empty());

    // S_mid must STILL see (1, 'v1') and (2, 'd1')!
    m_sel.reset().unwrap();
    let mid_after = m_sel.run_collect_rows().unwrap();
    assert_eq!(mid_after.len(), 2);
    assert_eq!(mid_after[0][1].to_text(), Some("v1"));
    assert_eq!(mid_after[1][1].to_text(), Some("d1"));

    // Fresh reader sees (1, 'v2') only.
    let mut w_sel = w.prepare("SELECT id, val FROM kv ORDER BY id").unwrap();
    let w_rows = w_sel.run_collect_rows().unwrap();
    assert_eq!(w_rows.len(), 1);
    assert_eq!(w_rows[0][0].as_int(), Some(1));
    assert_eq!(w_rows[0][1].to_text(), Some("v2"));

    // Release older snapshots so ts_1 <= lwm, then update an inline row (id=3) -> strips cleanly.
    s_before.execute("COMMIT").unwrap();
    s_mid.execute("COMMIT").unwrap();
    w.execute("INSERT INTO kv(id, val) VALUES (3, 'ripe-v1')")
        .unwrap();
    w.execute("UPDATE kv SET val = 'ripe-v2' WHERE id = 3")
        .unwrap();

    storage.sync_through(storage.newest()).unwrap();
    drop((b_sel, b_pt, s_before, m_sel, s_mid, w_sel, w, storage, db));
    verify_reopen_count_and_checksum(
        &io,
        &name,
        2,
        fold_row(1, "v2").wrapping_add(fold_row(3, "ripe-v2")),
    );
}

/// AC-NS.2.4 + AC-NS.2.1 (Inline MVCC Edge Case 5): Leaf splits and compactions preserve
/// `INLINE_WRITER` for `writer > lwm` (hiding rows from an open older snapshot) and strip
/// committed `writer <= lwm` cells back to plain cells cleanly.
#[test]
fn inline_mvcc_edge5_split_and_strip_preserves_visibility() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let old = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let w = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = w.versioned_storage().unwrap();

    old.execute("BEGIN").unwrap();
    let mut old_cnt = old.prepare("SELECT count(*) FROM kv").unwrap();
    assert_eq!(old_cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(0));

    let mut ins = w.prepare("INSERT INTO kv(id, val) VALUES (?, ?)").unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut checksum = 0u64;
    // 150 rows × ~80B payload forces multiple leaf splits while `old` pins `lwm == 0`.
    let pad = "x".repeat(64);
    for id in 1..=150i64 {
        let val = format!("{pad}-{id:04}");
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(id)).unwrap();
        ins.bind_at(p2, Value::from_text(val.clone())).unwrap();
        ins.run_ignore_rows().unwrap();
        checksum = checksum.wrapping_add(fold_row(id, &val));
    }
    assert_eq!(storage.meter().versioned_rows, 0);

    // Even after multiple leaf splits, `old` must still see 0 rows.
    old_cnt.reset().unwrap();
    assert_eq!(old_cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(0));
    old.execute("COMMIT").unwrap();

    // Now `lwm` has advanced past rows 1..=150: insert 150 more rows interleaved/appended to
    // trigger splits/compactions that strip `writer <= lwm` inline cells.
    for id in 151..=300i64 {
        let val = format!("{pad}-{id:04}");
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(id)).unwrap();
        ins.bind_at(p2, Value::from_text(val.clone())).unwrap();
        ins.run_ignore_rows().unwrap();
        checksum = checksum.wrapping_add(fold_row(id, &val));
    }
    let mut w_cnt = w.prepare("SELECT count(*) FROM kv").unwrap();
    assert_eq!(w_cnt.run_collect_rows().unwrap()[0][0].as_int(), Some(300));

    storage.sync_through(storage.newest()).unwrap();
    drop((old_cnt, old, ins, w_cnt, w, storage, db));
    verify_reopen_count_and_checksum(&io, &name, 300, checksum);
}

/// T-T1.3.1 (Inline MVCC Edge Case 6 & 7): Checkpoint `corrections()` excludes uncommitted open
/// inline writes while keeping committed inline writes visible across reopen with zero lost rows.
#[test]
fn inline_mvcc_edge6_and_7_checkpoint_corrections_and_reopen_visibility() {
    let dir = tempfile::tempdir().unwrap();
    let (io, db, name) = open_kv_db(dir.path());
    let open_tx = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let committed_tx = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = committed_tx.versioned_storage().unwrap();

    let mut ins = committed_tx
        .prepare("INSERT INTO kv(id, val) VALUES (?, ?)")
        .unwrap();
    let p1 = NonZeroUsize::new(1).unwrap();
    let p2 = NonZeroUsize::new(2).unwrap();
    let mut checksum = 0u64;
    for id in 1..=200i64 {
        let val = format!("ckpt-ok-{id:04}");
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(id)).unwrap();
        ins.bind_at(p2, Value::from_text(val.clone())).unwrap();
        ins.run_ignore_rows().unwrap();
        checksum = checksum.wrapping_add(fold_row(id, &val));
    }
    assert_eq!(storage.meter().versioned_rows, 0);

    // Open transaction writes an uncommitted inline cell right before checkpoint.
    open_tx.execute("BEGIN").unwrap();
    open_tx
        .execute("INSERT INTO kv(id, val) VALUES (9999, 'must-not-survive')")
        .unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    // Force checkpoint while `open_tx` is still open.
    storage
        .checkpoint(amphora_engine::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })
        .unwrap();

    // Roll back open_tx and close DB cleanly, then reopen from disk.
    open_tx.execute("ROLLBACK").unwrap();
    drop((ins, open_tx, committed_tx, storage, db));

    verify_reopen_count_and_checksum(&io, &name, 200, checksum);

    // Reopen again and verify post-reopen point lookup, update, and delete on surviving inline rows.
    let reopen = Database::open(
        io,
        &name,
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let c = reopen
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut pt = c.prepare("SELECT val FROM kv WHERE id = 100").unwrap();
    assert_eq!(
        pt.run_collect_rows().unwrap()[0][0].to_text(),
        Some("ckpt-ok-0100")
    );
    let mut missing = c.prepare("SELECT val FROM kv WHERE id = 9999").unwrap();
    assert!(missing.run_collect_rows().unwrap().is_empty());
    c.execute("UPDATE kv SET val = 'after-reopen' WHERE id = 100")
        .unwrap();
    pt.reset().unwrap();
    assert_eq!(
        pt.run_collect_rows().unwrap()[0][0].to_text(),
        Some("after-reopen")
    );
}

/// AC-NS.2.1 (Inline MVCC Edge Case 8): SSI / Precision G2 write-skew detection over fresh inline
/// inserts (both point-read probes and range-scan probes, including parallel epoch commits).
#[test]
fn inline_mvcc_edge8_ssi_g2_write_skew_over_fresh_inline_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let (_io, db, _name) = open_kv_db(dir.path());
    let c1 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let c2 = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = c1.versioned_storage().unwrap();

    // Part A: Point-read G2 write skew over fresh inline inserts.
    // T1 reads id=200 (absent), T2 reads id=100 (absent); T1 inserts 100 and commits;
    // T2 inserts 200 and MUST fail serialization on commit.
    c1.execute("BEGIN").unwrap();
    c2.execute("BEGIN").unwrap();
    let mut s1 = c1.prepare("SELECT val FROM kv WHERE id = 200").unwrap();
    assert!(s1.run_collect_rows().unwrap().is_empty());
    let mut s2 = c2.prepare("SELECT val FROM kv WHERE id = 100").unwrap();
    assert!(s2.run_collect_rows().unwrap().is_empty());

    c1.execute("INSERT INTO kv(id, val) VALUES (100, 't1')")
        .unwrap();
    c1.execute("COMMIT").unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    c2.execute("INSERT INTO kv(id, val) VALUES (200, 't2')")
        .unwrap();
    let point_skew = c2.execute("COMMIT");
    assert!(
        matches!(point_skew, Err(LimboError::SerializationFailure)),
        "expected SerializationFailure for point-read G2 write skew over inline insert, got {point_skew:?}"
    );
    let _ = c2.execute("ROLLBACK");

    // Part B: Range-scan G2 write skew over fresh inline inserts under parallel commit path
    // (`set_versioned_deferred_sync(true)` on a blind writer committing an inline insert).
    let blind = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    blind.set_versioned_deferred_sync(true);

    c2.execute("BEGIN").unwrap();
    let mut range_q = c2
        .prepare("SELECT count(*) FROM kv WHERE id BETWEEN 1000 AND 1999")
        .unwrap();
    assert_eq!(range_q.run_collect_rows().unwrap()[0][0].as_int(), Some(0));

    // Blind writer inserts 1001 inline via the parallel lock-free epoch path!
    blind
        .execute("INSERT INTO kv(id, val) VALUES (1001, 'blind-par')")
        .unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    // c2 writes a disjoint key (2001) and attempts COMMIT -> MUST detect the phantom inline
    // insert inside its [1000, 1999] scan via `validate_reads_against_tree`!
    c2.execute("INSERT INTO kv(id, val) VALUES (2001, 'skew-range')")
        .unwrap();
    let range_skew = c2.execute("COMMIT");
    assert!(
        matches!(range_skew, Err(LimboError::SerializationFailure)),
        "expected SerializationFailure for range-scan G2 write skew over parallel inline insert, got {range_skew:?}"
    );
    let _ = c2.execute("ROLLBACK");

    // Part C: Point-read phantom detection against parallel blind inline insert!
    c2.execute("BEGIN").unwrap();
    let mut pt_q = c2.prepare("SELECT val FROM kv WHERE id = 3001").unwrap();
    assert!(pt_q.run_collect_rows().unwrap().is_empty());

    blind
        .execute("INSERT INTO kv(id, val) VALUES (3001, 'blind-pt')")
        .unwrap();
    assert_eq!(storage.meter().versioned_rows, 0);

    c2.execute("INSERT INTO kv(id, val) VALUES (3002, 'skew-pt')")
        .unwrap();
    let pt_par_skew = c2.execute("COMMIT");
    assert!(
        matches!(pt_par_skew, Err(LimboError::SerializationFailure)),
        "expected SerializationFailure for point-read phantom over parallel inline insert, got {pt_par_skew:?}"
    );
    let _ = c2.execute("ROLLBACK");
}

struct NamedWake(&'static str, std::sync::mpsc::Sender<&'static str>);

impl Wake for NamedWake {
    fn wake(self: Arc<Self>) {
        let _ = self.1.send(self.0);
    }
}

/// T-T1.3.1 (Rust `Future::poll` contract): a statement pending on its durability barrier and
/// polled again from another task wakes that task, the one that polled last.
#[test]
fn a_durable_wait_repolled_by_another_waker_wakes_the_newest_poller() {
    let dir = tempfile::tempdir().unwrap();
    let (_io, db, _) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let mut stmt = conn.prepare("INSERT INTO kv VALUES (1, 'one')").unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let old = Waker::from(Arc::new(NamedWake("old", tx.clone())));
    let current = Waker::from(Arc::new(NamedWake("current", tx)));
    if matches!(stmt.step_with_waker(&old).unwrap(), StepResult::Done) {
        return;
    }
    if matches!(stmt.step_with_waker(&current).unwrap(), StepResult::Done) {
        return;
    }
    let mut woken = Vec::new();
    while !woken.contains(&"current") {
        woken.push(
            rx.recv_timeout(Duration::from_secs(30))
                .expect("the newest poller was never woken"),
        );
    }
    assert!(matches!(stmt.step().unwrap(), StepResult::Done));
}

/// Amphora PL.9: a statement reset while it waits on its durability barrier has committed, so
/// its row counts toward the table's changes since ANALYZE exactly once.
#[test]
fn a_statement_reset_during_its_durable_wait_counts_its_row_once() {
    let dir = tempfile::tempdir().unwrap();
    let (_io, db, _) = open_kv_db(dir.path());
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let (tx, _rx) = std::sync::mpsc::channel();
    let waker = Waker::from(Arc::new(NamedWake("writer", tx)));
    let mut stmt = conn.prepare("INSERT INTO kv VALUES (1, 'one')").unwrap();
    let first = stmt.step_with_waker(&waker).unwrap();
    assert!(matches!(first, StepResult::Done | StepResult::IO));
    stmt.reset().unwrap();
    let ids: Vec<i64> = conn
        .prepare("SELECT id FROM kv")
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|r| r[0].as_int().unwrap())
        .collect();
    assert_eq!(ids, [1]);
    assert_eq!(conn.changes_since_analyze("kv"), 1);
}

fn open_dialect_db(path: &std::path::Path, pg: bool) -> Arc<Database> {
    let dialect: Arc<dyn amphora_engine::Dialect> = if pg {
        Arc::new(amphora_engine::PostgresDialect::new())
    } else {
        Arc::new(SqliteDialect)
    };
    Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(dialect).db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap()
}

fn int_column(conn: &Arc<amphora_engine::Connection>, sql: &str) -> Vec<i64> {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|r| r[0].as_int().unwrap())
        .collect()
}

/// AC-NS.2.1 (REPEATABLE READ): a transaction's later reads see its first snapshot even after
/// another connection commits a row through the deferred (unsealed parallel epoch) path.
fn repeatable_read_keeps_its_first_snapshot(pg: bool, sql: &str, before: &[i64]) {
    use amphora_engine::storage::versioned::switch::Level;
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("rr.db"), pg);
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let writer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    writer
        .execute("CREATE TABLE inventory (id INTEGER PRIMARY KEY, qty INTEGER)")
        .unwrap();
    writer
        .execute("INSERT INTO inventory VALUES (1, 100)")
        .unwrap();
    reader.set_isolation(Level::RepeatableRead);
    reader.execute("BEGIN").unwrap();
    assert_eq!(int_column(&reader, sql), before);
    writer
        .execute("INSERT INTO inventory VALUES (2, 200)")
        .unwrap();
    writer.set_versioned_deferred_sync(true);
    writer
        .execute("INSERT INTO inventory VALUES (3, 300)")
        .unwrap();
    assert_eq!(
        int_column(&reader, sql),
        before,
        "REPEATABLE READ moved its established snapshot"
    );
    reader.execute("ROLLBACK").unwrap();
    writer.set_versioned_deferred_sync(false);
    assert_eq!(
        int_column(&writer, "SELECT id FROM inventory ORDER BY id"),
        [1, 2, 3]
    );
}

#[test]
fn repeatable_read_scan_keeps_its_snapshot_sqlite() {
    repeatable_read_keeps_its_first_snapshot(false, "SELECT count(*) FROM inventory", &[1]);
}

#[test]
fn repeatable_read_point_keeps_its_snapshot_sqlite() {
    repeatable_read_keeps_its_first_snapshot(
        false,
        "SELECT count(*) FROM inventory WHERE id = 2",
        &[0],
    );
}

#[test]
fn repeatable_read_scan_keeps_its_snapshot_postgres() {
    repeatable_read_keeps_its_first_snapshot(true, "SELECT id FROM inventory ORDER BY id", &[1]);
}

#[test]
fn repeatable_read_point_keeps_its_snapshot_postgres() {
    repeatable_read_keeps_its_first_snapshot(true, "SELECT id FROM inventory WHERE id = 2", &[]);
}

/// AC-NS.2.1: one connection commits `kv` row 2 through the deferred (unsealed parallel epoch)
/// path, then runs `statement`, which reads row 1 or writes it before it reaches row 2; expect it
/// to succeed and `check` to read `expected`, as if row 2 had been sealed before it began.
fn a_reading_statement_sees_its_connections_deferred_commit(
    statement: &str,
    check: &str,
    expected: i64,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("multi.db"), false);
    let writer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let _other = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    writer
        .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, v INT)")
        .unwrap();
    writer
        .execute("CREATE TABLE dst (id INTEGER PRIMARY KEY, v INT)")
        .unwrap();
    writer.execute("INSERT INTO kv VALUES (1, 10)").unwrap();
    let store = writer.versioned_storage().unwrap();
    store.sync_through(store.newest()).unwrap();
    writer.set_versioned_deferred_sync(true);
    writer.execute("INSERT INTO kv VALUES (2, 20)").unwrap();
    writer.execute(statement).unwrap();
    assert_eq!(int_column(&writer, check), [expected], "{statement}");
}

#[test]
fn an_insert_reading_two_rows_sees_a_deferred_commit() {
    a_reading_statement_sees_its_connections_deferred_commit(
        "INSERT INTO dst VALUES (1, (SELECT v FROM kv WHERE id = 1) \
         + COALESCE((SELECT v FROM kv WHERE id = 2), 0))",
        "SELECT coalesce(sum(v), 0) FROM dst",
        10 + 20,
    );
}

#[test]
fn an_update_writing_before_it_reads_a_deferred_commit_sees_it() {
    a_reading_statement_sees_its_connections_deferred_commit(
        "UPDATE kv SET v = v + 1 WHERE id IN (1, 2)",
        "SELECT sum(v) FROM kv",
        11 + 21,
    );
}

#[test]
fn a_join_reaching_a_deferred_commit_after_another_row_sees_it() {
    a_reading_statement_sees_its_connections_deferred_commit(
        "INSERT INTO dst SELECT a.id, b.v FROM kv a CROSS JOIN kv b WHERE a.id = 1 AND b.id = 2",
        "SELECT coalesce(sum(v), 0) FROM dst",
        20,
    );
}

/// AC-NS.2.1 (read-your-writes): a connection's autocommit blind writes after its own deferred
/// commit see that commit even when another connection seals the parallel epoch between the
/// blind write's snapshot and its key probe. Do: insert key k deferred, then `INSERT OR IGNORE`
/// k and a plain duplicate `INSERT` of k while a second thread keeps sealing. Expect: the first
/// is ignored (k keeps its value), the second refused as a constraint violation, never a
/// write-write conflict.
#[test]
fn ac_ns_2_1_blind_writes_see_their_deferred_commit_across_a_concurrent_seal() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("toctou.db"), false);
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    setup
        .execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, v INT)")
        .unwrap();
    drop(setup);
    let stop = Arc::new(AtomicBool::new(false));
    let sealer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let store = conn.versioned_storage().unwrap();
            while !stop.load(Ordering::Relaxed) {
                let _ = store.newest();
            }
        })
    };
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.set_versioned_deferred_sync(true);
    let mut ins = conn.prepare("INSERT INTO kv VALUES (?, ?)").unwrap();
    let mut ign = conn
        .prepare("INSERT OR IGNORE INTO kv VALUES (?, ?)")
        .unwrap();
    let (p1, p2) = (NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(2).unwrap());
    let mut failure = None;
    for k in 1..=2_000i64 {
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(k)).unwrap();
        ins.bind_at(p2, Value::from_i64(k)).unwrap();
        ins.run_ignore_rows().unwrap();
        ign.reset().unwrap();
        ign.bind_at(p1, Value::from_i64(k)).unwrap();
        ign.bind_at(p2, Value::from_i64(-1)).unwrap();
        if let Err(e) = ign.run_ignore_rows() {
            failure = Some(format!("INSERT OR IGNORE of key {k}: {e:?}"));
            break;
        }
        ins.reset().unwrap();
        ins.bind_at(p1, Value::from_i64(k)).unwrap();
        ins.bind_at(p2, Value::from_i64(-2)).unwrap();
        match ins.run_ignore_rows() {
            Err(LimboError::Constraint(_)) => {}
            other => {
                failure = Some(format!("duplicate INSERT of key {k}: {other:?}"));
                break;
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    sealer.join().unwrap();
    assert_eq!(failure, None);
    assert_eq!(
        int_column(&conn, "SELECT count(*) FROM kv WHERE v < 0"),
        [0],
        "an ignored or refused write changed a row"
    );
}

/// AC-NS.2.1: a PostgreSQL insert that takes the next rowid (`NewRowid`) after the connection's
/// own deferred commits allocates past them, never over one. Do: under deferred sync, insert
/// rowid 2 explicitly and one row by `NewRowid`, make them durable, then insert another by
/// `NewRowid`. Expect: three rows, every value kept, and the secondary index answering as the
/// table does.
#[test]
fn ac_ns_2_1_pg_new_rowid_after_deferred_commits_overwrites_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("pg_rowid.db"), true);
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("CREATE TABLE t (v TEXT NOT NULL)").unwrap();
    conn.execute("CREATE INDEX t_v ON t(v)").unwrap();
    let store = conn.versioned_storage().unwrap();
    store.sync_through(store.newest()).unwrap();
    conn.set_versioned_deferred_sync(true);
    conn.execute("INSERT INTO t(rowid, v) VALUES (2, 'precious_data')")
        .unwrap();
    conn.execute("INSERT INTO t(v) VALUES ('row1')").unwrap();
    store.sync_through(store.newest()).unwrap();
    conn.execute("INSERT INTO t(v) VALUES ('row2')").unwrap();
    let rows = conn
        .prepare("SELECT rowid, v FROM t ORDER BY rowid")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let values: Vec<String> = rows
        .iter()
        .map(|r| r[1].to_text().unwrap().to_owned())
        .collect();
    assert_eq!(values, ["precious_data", "row1", "row2"], "{rows:?}");
    for v in ["precious_data", "row1", "row2"] {
        assert_eq!(
            int_column(&conn, &format!("SELECT count(*) FROM t WHERE v = '{v}'")),
            [1],
            "index lookup of {v}"
        );
    }
}

/// T-T1.3.1 (rev2-v3-codex `flusher_window.rs`): twelve one-row inserts, each waited durable on
/// its own. Expect: the flusher's stats count twelve flushes carrying twelve commits, so a
/// commits-per-flush reading gives one, never the flushes' microseconds.
#[test]
fn t_t1_3_1_flusher_stats_count_the_commits_its_flushes_carried() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("stats.db"), false);
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let storage = conn.versioned_storage().unwrap();
    conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY)")
        .unwrap();
    storage.sync_through(storage.newest()).unwrap();
    let start = storage.durable_flusher_stats();
    for id in 1..=12 {
        conn.execute(format!("INSERT INTO items VALUES ({id})"))
            .unwrap();
        storage
            .wait_durable(conn.last_versioned_commit_ts())
            .unwrap();
    }
    let end = storage.durable_flusher_stats();
    assert_eq!(int_column(&conn, "SELECT count(*) FROM items"), [12]);
    assert_eq!(
        (
            end.flushes - start.flushes,
            end.commits_flushed - start.commits_flushed
        ),
        (12, 12),
        "{start:?} -> {end:?}"
    );
}

/// T-T1.3.1 (rev2-v3-codex `returning_reset.rs`): under `SyncMode::Full`, an `INSERT ...
/// RETURNING` stepped to its row, synchronously or with a waker, then reset, dropped, or stepped
/// to its end. Expect: when the call returns, the row is committed and durable
/// (`durable_published() >= last_versioned_commit_ts()`), and the redo log holds a record more.
#[test]
fn t_t1_3_1_returning_insert_is_durable_when_reset_drop_or_finish_returns() {
    for mode in ["async-reset", "async-drop", "sync-reset", "async-finish"] {
        let dir = tempfile::tempdir().unwrap();
        let db = open_dialect_db(&dir.path().join("returning.db"), false);
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        let before = storage.log_counters();
        let mut stmt = conn
            .prepare("INSERT INTO items VALUES (1, 20) RETURNING id")
            .unwrap();
        let first = if mode == "sync-reset" {
            stmt.step()
        } else {
            stmt.step_with_waker(Waker::noop())
        }
        .unwrap();
        assert!(matches!(first, StepResult::Row), "{mode}: {first:?}");
        match mode {
            "async-reset" | "sync-reset" => stmt.reset().unwrap(),
            "async-drop" => {}
            _ => assert!(matches!(stmt.step().unwrap(), StepResult::Done), "{mode}"),
        }
        drop(stmt);
        let (committed, durable) = (conn.last_versioned_commit_ts(), storage.durable_published());
        assert!(committed > 0, "{mode}: nothing committed");
        assert!(
            durable >= committed,
            "{mode}: returned with commit {committed} not durable ({durable})"
        );
        assert!(
            storage.log_counters().records > before.records,
            "{mode}: no redo record flushed"
        );
        assert_eq!(
            int_column(&conn, "SELECT qty FROM items WHERE id = 1"),
            [20]
        );
    }
}

/// Copies the files of a live database's directory, as a power cut at this instant leaves them:
/// only what was written survives.
fn crash_copy(src: &std::path::Path, dst: &std::path::Path) {
    let mut dirs = vec![(src.to_path_buf(), dst.to_path_buf())];
    while let Some((from, to)) = dirs.pop() {
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(&from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                dirs.push((entry.path(), target));
            } else if kind.is_file() {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }
}

fn int_pairs(conn: &Arc<amphora_engine::Connection>, sql: &str) -> Vec<(i64, i64)> {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|r| (r[0].as_int().unwrap(), r[1].as_int().unwrap()))
        .collect()
}

/// One statement's run under `SyncMode::Full` and what a power cut right after it keeps.
struct DurableRun {
    committed: u64,
    durable: u64,
    records_before: u64,
    records_after: u64,
    live: Vec<(i64, i64)>,
    after_cut: Vec<(i64, i64)>,
}

/// Runs `setup`, then `drive`s a statement on `sql` (given its connection), then reads `check`
/// live and from a copy of the files taken before anything closes.
fn run_and_cut(
    setup: &[&str],
    sql: &str,
    check: &str,
    drive: impl FnOnce(&mut amphora_engine::Statement, &Arc<amphora_engine::Connection>),
) -> DurableRun {
    let dir = tempfile::tempdir().unwrap();
    let live_dir = dir.path().join("live");
    std::fs::create_dir_all(&live_dir).unwrap();
    let db = open_dialect_db(&live_dir.join("t.db"), false);
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    for each in setup {
        conn.execute(*each).unwrap();
    }
    let storage = conn.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();
    let records_before = storage.log_counters().records;
    let mut stmt = conn.prepare(sql).unwrap();
    drive(&mut stmt, &conn);
    drop(stmt);
    let (committed, durable) = (conn.last_versioned_commit_ts(), storage.durable_published());
    let records_after = storage.log_counters().records;
    let cut_dir = dir.path().join("cut");
    crash_copy(&live_dir, &cut_dir);
    let live = int_pairs(&conn, check);
    let cut_db = open_dialect_db(&cut_dir.join("t.db"), false);
    let cut_conn = cut_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let after_cut = int_pairs(&cut_conn, check);
    DurableRun {
        committed,
        durable,
        records_before,
        records_after,
        live,
        after_cut,
    }
}

fn assert_durable_run(name: &str, run: &DurableRun, expected: &[(i64, i64)]) {
    assert_eq!(run.live, expected, "{name}: non-vacuity: the live rows");
    assert!(run.committed > 0, "{name}: nothing committed");
    assert!(
        run.durable >= run.committed,
        "{name}: returned with commit {} not durable ({})",
        run.committed,
        run.durable
    );
    assert!(
        run.records_after > run.records_before,
        "{name}: no redo record flushed"
    );
    assert_eq!(run.after_cut, expected, "{name}: rows lost to a power cut");
}

/// A statement [`run_and_cut`] runs: its tables, its SQL, the query reading what it changed, and
/// the rows that query returns live and after a power cut.
struct DurableCase {
    name: &'static str,
    setup: &'static [&'static str],
    sql: &'static str,
    check: &'static str,
    expected: &'static [(i64, i64)],
}

/// T-T1.3.1, AC-NS.2.1 (rev3-v3-agy `run_repro1_fail_undurable.sh`): under `SyncMode::Full`, a
/// statement whose `FAIL` (`OR FAIL` conflict or a trigger's `RAISE(FAIL)`) commits the rows it
/// changed before the failure, stepped with a waker. Expect: when the error returns, those rows
/// are committed and durable, and a power cut right after keeps them.
#[test]
fn t_t1_3_1_fail_statements_stepped_with_a_waker_are_durable_when_the_error_returns() {
    let cases = [
        DurableCase {
            name: "insert-or-fail",
            setup: &[
                "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)",
                "INSERT INTO items VALUES (2, 99)",
            ],
            sql: "INSERT OR FAIL INTO items VALUES (1, 10), (2, 20)",
            check: "SELECT id, qty FROM items ORDER BY id",
            expected: &[(1, 10), (2, 99)],
        },
        DurableCase {
            name: "update-or-fail",
            setup: &[
                "CREATE TABLE u(id INTEGER PRIMARY KEY, k INTEGER UNIQUE)",
                "INSERT INTO u VALUES (1, 10), (2, 20)",
            ],
            sql: "UPDATE OR FAIL u SET k = 15",
            check: "SELECT id, k FROM u ORDER BY id",
            expected: &[(1, 15), (2, 20)],
        },
        DurableCase {
            name: "trigger-raise-fail",
            setup: &[
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t1 WHEN NEW.id = 2 \
                     BEGIN SELECT RAISE(FAIL, 'boom'); END",
            ],
            sql: "INSERT INTO t1 VALUES (1, 10), (2, 20)",
            check: "SELECT id, v FROM t1 ORDER BY id",
            expected: &[(1, 10)],
        },
        DurableCase {
            name: "insert-or-fail-returning",
            setup: &[
                "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)",
                "INSERT INTO items VALUES (2, 99)",
            ],
            sql: "INSERT OR FAIL INTO items VALUES (1, 10), (2, 20) RETURNING id",
            check: "SELECT id, qty FROM items ORDER BY id",
            expected: &[(1, 10), (2, 99)],
        },
    ];
    for DurableCase {
        name,
        setup,
        sql,
        check,
        expected,
    } in cases
    {
        let run = run_and_cut(setup, sql, check, |stmt, _| {
            let sig = Arc::new(SignalWaker::default());
            let waker = Waker::from(Arc::clone(&sig));
            let err = loop {
                sig.reset();
                match stmt.step_with_waker(&waker) {
                    Ok(StepResult::IO) => {
                        // Hang guard only: the flusher wakes the waker once durable.
                        assert!(sig.wait(Duration::from_secs(30)), "{name}: never woken");
                    }
                    Ok(StepResult::Row) => {}
                    Ok(other) => panic!("{name}: expected the FAIL error, got {other:?}"),
                    Err(err) => break err,
                }
            };
            assert!(
                matches!(err, LimboError::Constraint(_) | LimboError::Raise(..)),
                "{name}: {err:?}"
            );
        });
        assert_durable_run(name, &run, expected);
    }
}

/// T-T1.3.1 (rev3-v3-agy `run_repro2_returning_io_reset.sh`): under `SyncMode::Full`, an `INSERT`,
/// `UPDATE` or `DELETE ... RETURNING` stepped with a waker past its row to the durable wait
/// (`StepResult::IO`, returned only while its commit is not yet durable), then reset or dropped.
/// Expect: when the call returns, the change its row reported is durable (a reset's before the
/// statement drops), and a power cut right after keeps it.
#[test]
fn t_t1_3_1_returning_statements_reset_or_dropped_in_their_durable_wait_are_durable() {
    let cases = [
        DurableCase {
            name: "insert-returning",
            setup: &["CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)"],
            sql: "INSERT INTO items VALUES (1, 20) RETURNING id",
            check: "SELECT id, qty FROM items ORDER BY id",
            expected: &[(1, 20)],
        },
        DurableCase {
            name: "update-returning",
            setup: &[
                "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)",
                "INSERT INTO items VALUES (1, 20)",
            ],
            sql: "UPDATE items SET qty = 99 WHERE id = 1 RETURNING id, qty",
            check: "SELECT id, qty FROM items ORDER BY id",
            expected: &[(1, 99)],
        },
        DurableCase {
            name: "delete-returning",
            setup: &[
                "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)",
                "INSERT INTO items VALUES (1, 20), (2, 30)",
            ],
            sql: "DELETE FROM items WHERE id = 1 RETURNING id",
            check: "SELECT id, qty FROM items ORDER BY id",
            expected: &[(2, 30)],
        },
    ];
    for reset in [true, false] {
        for DurableCase {
            name,
            setup,
            sql,
            check,
            expected,
        } in &cases
        {
            let run = run_and_cut(setup, sql, check, |stmt, conn| {
                let storage = conn.versioned_storage().unwrap();
                let setup_commit = conn.last_versioned_commit_ts();
                let waker = Waker::noop();
                let first = stmt.step_with_waker(waker).unwrap();
                assert!(matches!(first, StepResult::Row), "{name}: {first:?}");
                let waited = loop {
                    match stmt.step_with_waker(waker).unwrap() {
                        StepResult::Row => {}
                        StepResult::IO => break true,
                        StepResult::Done => break false,
                        other => panic!("{name}: {other:?}"),
                    }
                };
                assert!(waited, "{name}: non-vacuity: the durable wait was reached");
                let committed = conn.last_versioned_commit_ts();
                assert!(
                    committed > setup_commit,
                    "{name}: non-vacuity: the statement committed before its durable wait"
                );
                if reset {
                    stmt.reset().unwrap();
                    let durable = storage.durable_published();
                    assert!(
                        durable >= committed,
                        "{name}: reset returned with commit {committed} not durable ({durable})"
                    );
                }
            });
            assert_durable_run(&format!("{name} reset={reset}"), &run, expected);
        }
    }
}

/// Steps `stmt` to its end, plainly or with a waker, returning its error if it fails.
fn drive_to_end(stmt: &mut amphora_engine::Statement, with_waker: bool) -> Result<(), LimboError> {
    if !with_waker {
        return stmt.run_ignore_rows();
    }
    let sig = Arc::new(SignalWaker::default());
    let waker = Waker::from(Arc::clone(&sig));
    loop {
        sig.reset();
        match stmt.step_with_waker(&waker)? {
            StepResult::IO => {
                // Hang guard only: the flusher wakes the waker once durable.
                assert!(sig.wait(Duration::from_secs(30)), "never woken");
            }
            StepResult::Row | StepResult::Yield => {}
            StepResult::Done => return Ok(()),
            other => panic!("unexpected {other:?}"),
        }
    }
}

/// A statement whose trigger fails with FAIL after it changed a row, and what another connection
/// does while it runs so that the commit of the row FAIL keeps is refused.
struct RefusedFailCase {
    name: &'static str,
    setup: &'static [&'static str],
    /// Read by the other connection in a transaction begun before the statement runs.
    reader: Option<&'static str>,
    /// Run by the other connection once the statement has run `at_tick` instructions.
    interfere: &'static [&'static str],
    at_tick: usize,
    sql: &'static str,
    refusal: fn(&LimboError) -> bool,
    check: &'static str,
    /// The rows `check` returns once `follow_up` committed after the refused statement.
    after_follow_up: &'static [(i64, i64)],
    follow_up: &'static str,
}

/// T-T1.3.1, AC-NS.2.1 (rev4-v2-agy `run_repro_trigger_fail_swallows_commit_error.sh`): a statement
/// whose trigger fails with FAIL (`RAISE(FAIL)`, or an `INSERT OR FAIL` in its body) after the
/// statement inserted a row, while another connection's schema change (or, under SSI, its write
/// skew) refuses the commit of the row FAIL keeps; stepped plainly and with a waker. Expect: the
/// statement returns the refusal (`SchemaConflict`, `SerializationFailure`), not the trigger's
/// error, `changes()` is 0, no row of it is kept, and the connection's next statement commits.
#[test]
fn t_t1_3_1_a_trigger_fail_whose_commit_is_refused_returns_the_refusal() {
    let cases = [
        RefusedFailCase {
            name: "trigger-raise-fail-schema-conflict",
            setup: &[
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t1 WHEN NEW.id = 2 \
                     BEGIN SELECT RAISE(FAIL, 'boom'); END",
            ],
            reader: None,
            interfere: &["CREATE TABLE unrelated(x INTEGER)"],
            at_tick: 30,
            sql: "INSERT INTO t1 VALUES (1, 10), (2, 20)",
            refusal: |e| matches!(e, LimboError::SchemaConflict),
            check: "SELECT id, v FROM t1 ORDER BY id",
            follow_up: "INSERT INTO t1 VALUES (3, 30)",
            after_follow_up: &[(3, 30)],
        },
        RefusedFailCase {
            name: "trigger-insert-or-fail-schema-conflict",
            setup: &[
                "CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO c VALUES (2, 99)",
                "CREATE TRIGGER tr AFTER INSERT ON p \
                     BEGIN INSERT OR FAIL INTO c VALUES (NEW.id, NEW.v); END",
            ],
            reader: None,
            interfere: &["CREATE TABLE unrelated(x INTEGER)"],
            at_tick: 30,
            sql: "INSERT INTO p VALUES (1, 10), (2, 20)",
            refusal: |e| matches!(e, LimboError::SchemaConflict),
            check: "SELECT id, v FROM p ORDER BY id",
            follow_up: "INSERT INTO p VALUES (3, 30)",
            after_follow_up: &[(3, 30)],
        },
        RefusedFailCase {
            name: "trigger-raise-fail-ssi-write-skew",
            setup: &[
                "CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO a VALUES (1, 10)",
                "INSERT INTO b VALUES (1, 10)",
                "CREATE TRIGGER tr BEFORE INSERT ON b WHEN NEW.id = 2 \
                     BEGIN SELECT RAISE(FAIL, 'boom'); END",
            ],
            reader: Some("SELECT v FROM b WHERE id = 1"),
            interfere: &["UPDATE a SET v = 999 WHERE id = 1", "COMMIT"],
            at_tick: 25,
            sql: "INSERT INTO b SELECT 100, v FROM a UNION ALL SELECT 2, 20",
            refusal: |e| matches!(e, LimboError::SerializationFailure),
            check: "SELECT id, v FROM b ORDER BY id",
            follow_up: "INSERT INTO b VALUES (3, 30)",
            after_follow_up: &[(1, 10), (3, 30)],
        },
    ];
    for with_waker in [false, true] {
        for case in &cases {
            let name = format!("{} with_waker={with_waker}", case.name);
            let dir = tempfile::tempdir().unwrap();
            let db = open_dialect_db(&dir.path().join("t.db"), false);
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let other = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            for each in case.setup {
                conn.execute(*each).unwrap();
            }
            let storage = conn.versioned_storage().unwrap();
            storage.sync_through(storage.newest()).unwrap();
            let before = int_pairs(&other, case.check);
            if let Some(reader) = case.reader {
                other.execute("BEGIN").unwrap();
                other.prepare(reader).unwrap().run_collect_rows().unwrap();
            }

            let fired = Arc::new(AtomicBool::new(false));
            let ticks = Arc::new(AtomicUsize::new(0));
            let (fired_in, ticks_in, other_in) =
                (Arc::clone(&fired), Arc::clone(&ticks), Arc::clone(&other));
            let (interfere, at_tick) = (case.interfere, case.at_tick);
            conn.set_progress_handler(
                1,
                Some(Box::new(move || {
                    let n = ticks_in.fetch_add(1, Ordering::SeqCst);
                    if n >= at_tick && !fired_in.swap(true, Ordering::SeqCst) {
                        for each in interfere {
                            other_in.execute(*each).unwrap();
                        }
                    }
                    false
                })),
            );
            let mut stmt = conn.prepare(case.sql).unwrap();
            let res = drive_to_end(&mut stmt, with_waker);
            drop(stmt);
            conn.set_progress_handler(0, None);

            assert!(
                fired.load(Ordering::SeqCst),
                "{name}: non-vacuity: the other connection ran inside the statement"
            );
            let err = res.expect_err(&name);
            assert!((case.refusal)(&err), "{name}: returned {err:?}");
            assert_eq!(conn.changes(), 0, "{name}: changes() counts a row not kept");
            assert_eq!(
                int_pairs(&other, case.check),
                before,
                "{name}: a row was kept"
            );
            conn.execute(case.follow_up).unwrap();
            assert_eq!(
                int_pairs(&other, case.check),
                case.after_follow_up,
                "{name}: the connection's next statement"
            );
        }
    }
}

/// T-T1.3.1, AC-NS.2.1 (rev4-v2-agy `run_repro_ryow_select_reset_undurable.sh`): under
/// `SyncMode::Full`, an `INSERT` stepped with a waker into its durable wait and reset there, then a
/// `SELECT` on the same connection stepped to the row the `INSERT` wrote and reset or dropped at
/// that row. Expect: the row is durable when the `SELECT` returns it, and a power cut right after
/// the reset or drop keeps it.
#[test]
fn t_t1_3_1_a_read_stopped_at_its_connections_owed_row_leaves_it_durable() {
    for reset in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let live_dir = dir.path().join("live");
        std::fs::create_dir_all(&live_dir).unwrap();
        let db = open_dialect_db(&live_dir.join("t.db"), false);
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        let records_before = storage.log_counters().records;

        let mut ins = conn.prepare("INSERT INTO items VALUES (55, 550)").unwrap();
        let first = ins.step_with_waker(Waker::noop()).unwrap();
        assert!(
            matches!(first, StepResult::IO),
            "reset={reset}: non-vacuity: the INSERT reached its durable wait: {first:?}"
        );
        ins.reset().unwrap();
        drop(ins);

        let mut sel = conn
            .prepare("SELECT id, qty FROM items WHERE id = 55")
            .unwrap();
        assert!(matches!(sel.step().unwrap(), StepResult::Row));
        let row = sel.row().unwrap();
        assert_eq!(
            (row.get_value(0).as_int(), row.get_value(1).as_int()),
            (Some(55), Some(550)),
            "reset={reset}: the read sees its connection's commit"
        );
        let committed = conn.last_versioned_commit_ts();
        let durable = storage.durable_published();
        assert!(
            durable >= committed,
            "reset={reset}: a row of commit {committed} returned before it was durable ({durable})"
        );
        if reset {
            sel.reset().unwrap();
        }
        drop(sel);
        assert!(
            storage.log_counters().records > records_before,
            "reset={reset}: no redo record flushed"
        );

        let cut_dir = dir.path().join("cut");
        crash_copy(&live_dir, &cut_dir);
        let cut_db = open_dialect_db(&cut_dir.join("t.db"), false);
        let cut_conn = cut_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(
            int_pairs(&cut_conn, "SELECT id, qty FROM items ORDER BY id"),
            [(55, 550)],
            "reset={reset}: the row returned was lost to a power cut"
        );
    }
}

/// A `FULL` read that returned a row of commit `committed`, and what a power cut right after the
/// read keeps.
struct FullRead {
    seen: Vec<(i64, i64)>,
    committed: u64,
    durable_at_read: u64,
    after_cut: Vec<(i64, i64)>,
}

fn reopen_pairs(
    live: &std::path::Path,
    cut: &std::path::Path,
    pg: bool,
    sql: &str,
) -> Vec<(i64, i64)> {
    crash_copy(live, cut);
    let db = open_dialect_db(&cut.join("t.db"), pg);
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    int_pairs(&conn, sql)
}

/// Runs one `FULL` reader scenario on a fresh database: `scenario` gets the reader's connection,
/// another connection, and the live directory, and returns its `FullRead`.
fn full_read(
    pg: bool,
    setup: &[&str],
    scenario: impl FnOnce(
        &Arc<amphora_engine::Connection>,
        &Arc<amphora_engine::Connection>,
        &std::path::Path,
        &std::path::Path,
    ) -> FullRead,
) -> FullRead {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    std::fs::create_dir_all(&live).unwrap();
    let db = open_dialect_db(&live.join("t.db"), pg);
    let reader = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let other = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    for each in setup {
        reader.execute(*each).unwrap();
    }
    let storage = reader.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();
    scenario(&reader, &other, &live, &dir.path().join("cut"))
}

fn first_pair(stmt: &mut amphora_engine::Statement) -> Vec<(i64, i64)> {
    assert!(matches!(stmt.step().unwrap(), StepResult::Row));
    let row = stmt.row().unwrap();
    vec![(
        row.get_value(0).as_int().unwrap(),
        row.get_value(1).as_int().unwrap(),
    )]
}

/// T-T1.3.1, AC-NS.2.1 (rev5 v1-agy `run_repro_full_read_undurable_gaps.sh`, v1-claude
/// `run_repro_write_txn_owed_read.sh`): under `SyncMode::Full`, a read returns a row of a commit
/// acknowledged undurable (the connection's own made at `OFF` or reset in its durable wait,
/// another connection's made at `OFF`) from a transaction begun by a write, from a savepoint,
/// stopped at its row, and from a READ COMMITTED statement's renewed snapshot. Expect: the row is
/// durable when the read returns it, and a power cut right after the read keeps it.
#[test]
fn t_t1_3_1_full_reads_return_only_durable_rows_however_their_snapshot_begins() {
    const ITEMS: &str = "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)";
    const OTHER: &str = "CREATE TABLE other(id INTEGER PRIMARY KEY)";
    const READ: &str = "SELECT id, qty FROM items WHERE id = 55";
    let own_off = |conn: &Arc<amphora_engine::Connection>| {
        conn.execute("PRAGMA synchronous = OFF").unwrap();
        conn.execute("INSERT INTO items VALUES (55, 550)").unwrap();
        conn.execute("PRAGMA synchronous = FULL").unwrap();
        conn.last_versioned_commit_ts()
    };
    let own_reset = |conn: &Arc<amphora_engine::Connection>| {
        let mut ins = conn.prepare("INSERT INTO items VALUES (55, 550)").unwrap();
        let first = ins.step_with_waker(Waker::noop()).unwrap();
        assert!(matches!(first, StepResult::IO), "non-vacuity: {first:?}");
        ins.reset().unwrap();
        conn.last_versioned_commit_ts()
    };
    type Owe<'a> = &'a dyn Fn(&Arc<amphora_engine::Connection>) -> u64;
    let mut runs: Vec<(String, FullRead)> = Vec::new();
    for (name, owe) in [
        ("own-off", &own_off as Owe),
        ("own-reset", &own_reset as Owe),
    ] {
        runs.push((
            format!("{name} begin-write-select-rollback"),
            full_read(false, &[ITEMS, OTHER], |r, _, live, cut| {
                let committed = owe(r);
                r.execute("BEGIN").unwrap();
                r.execute("INSERT INTO other VALUES (1)").unwrap();
                let seen = int_pairs(r, READ);
                let durable_at_read = r.versioned_storage().unwrap().durable_published();
                let after_cut = reopen_pairs(live, cut, false, READ);
                r.execute("ROLLBACK").unwrap();
                FullRead {
                    seen,
                    committed,
                    durable_at_read,
                    after_cut,
                }
            }),
        ));
    }
    runs.push((
        "own-off savepoint-select".to_string(),
        full_read(false, &[ITEMS], |r, _, live, cut| {
            let committed = own_off(r);
            r.execute("SAVEPOINT s").unwrap();
            let seen = int_pairs(r, READ);
            let durable_at_read = r.versioned_storage().unwrap().durable_published();
            let after_cut = reopen_pairs(live, cut, false, READ);
            r.execute("RELEASE s").unwrap();
            FullRead {
                seen,
                committed,
                durable_at_read,
                after_cut,
            }
        }),
    ));
    runs.push((
        "other-off row-reset".to_string(),
        full_read(false, &[ITEMS], |r, w, live, cut| {
            let committed = own_off_other(w);
            let mut sel = r.prepare(READ).unwrap();
            let seen = first_pair(&mut sel);
            let durable_at_read = r.versioned_storage().unwrap().durable_published();
            sel.reset().unwrap();
            let after_cut = reopen_pairs(live, cut, false, READ);
            FullRead {
                seen,
                committed,
                durable_at_read,
                after_cut,
            }
        }),
    ));
    runs.push((
        "other-off begin-select-rollback".to_string(),
        full_read(false, &[ITEMS], |r, w, live, cut| {
            let committed = own_off_other(w);
            r.execute("BEGIN").unwrap();
            let seen = int_pairs(r, READ);
            let durable_at_read = r.versioned_storage().unwrap().durable_published();
            let after_cut = reopen_pairs(live, cut, false, READ);
            r.execute("ROLLBACK").unwrap();
            FullRead {
                seen,
                committed,
                durable_at_read,
                after_cut,
            }
        }),
    ));
    runs.push((
        "other-off postgres-read-committed-renew".to_string(),
        full_read(
            true,
            &["CREATE TABLE items(id BIGINT PRIMARY KEY, qty BIGINT)"],
            |r, w, live, cut| {
                r.set_isolation(amphora_engine::storage::versioned::switch::Level::ReadCommitted);
                r.execute("BEGIN").unwrap();
                assert_eq!(int_column(r, "SELECT COUNT(*) FROM items"), [0]);
                w.set_sync_mode(amphora_engine::SyncMode::Off);
                w.execute("INSERT INTO items VALUES (55, 550)").unwrap();
                let committed = w.last_versioned_commit_ts();
                r.renew_snapshot().unwrap();
                let seen = int_pairs(r, READ);
                let durable_at_read = r.versioned_storage().unwrap().durable_published();
                let after_cut = reopen_pairs(live, cut, true, READ);
                r.execute("ROLLBACK").unwrap();
                FullRead {
                    seen,
                    committed,
                    durable_at_read,
                    after_cut,
                }
            },
        ),
    ));
    for (name, run) in &runs {
        assert_eq!(
            run.seen,
            [(55, 550)],
            "{name}: the read sees the acknowledged commit"
        );
        assert!(
            run.durable_at_read >= run.committed,
            "{name}: a row of commit {} returned before it was durable ({})",
            run.committed,
            run.durable_at_read
        );
        assert_eq!(
            run.after_cut, run.seen,
            "{name}: the row returned was lost to a power cut"
        );
    }
}

fn own_off_other(w: &Arc<amphora_engine::Connection>) -> u64 {
    w.execute("PRAGMA synchronous = OFF").unwrap();
    w.execute("INSERT INTO items VALUES (55, 550)").unwrap();
    w.last_versioned_commit_ts()
}

/// T-T1.3.1, AC-NS.2.1, AC-CB.4.7 (rev5 v1-agy `run_repro_columnar_copy_bypasses_full_durability.sh`):
/// under `SyncMode::Full`, an autocommit aggregate a `COLUMNAR` table's column copy answers, after
/// a commit acknowledged undurable (the reader's own at `OFF` or reset in its durable wait,
/// another connection's at `OFF`) or one not yet acknowledged (another connection's deferred
/// group commit). Expect: the acknowledged commit is counted and durable when the aggregate
/// returns, a power cut keeps it; the unacknowledged one is not counted.
#[test]
fn t_t1_3_1_a_full_column_copy_aggregate_counts_durable_commits_and_no_unacknowledged_one() {
    for case in ["own-off", "own-reset", "other-off", "other-deferred"] {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        std::fs::create_dir_all(&live).unwrap();
        let db = open_dialect_db(&live.join("t.db"), false);
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER) COLUMNAR")
            .unwrap();
        w.execute("INSERT INTO items SELECT value, 1 FROM generate_series(1, 3000)")
            .unwrap();
        let storage = w.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        const AGG: &str = "SELECT SUM(qty), COUNT(*) FROM items";
        for _ in 0..10 {
            r.prepare(AGG).unwrap().run_collect_rows().unwrap();
            if storage.copy_counts().copy > 0 {
                break;
            }
        }
        let copied = storage.copy_counts().copy;
        assert!(copied > 0, "{case}: non-vacuity: the column copy answers");
        let committed = match case {
            "own-off" => {
                r.execute("PRAGMA synchronous = OFF").unwrap();
                r.execute("INSERT INTO items VALUES (99999, 550)").unwrap();
                r.execute("PRAGMA synchronous = FULL").unwrap();
                r.last_versioned_commit_ts()
            }
            "own-reset" => {
                let mut ins = r.prepare("INSERT INTO items VALUES (99999, 550)").unwrap();
                let first = ins.step_with_waker(Waker::noop()).unwrap();
                assert!(
                    matches!(first, StepResult::IO),
                    "{case}: non-vacuity: {first:?}"
                );
                ins.reset().unwrap();
                r.last_versioned_commit_ts()
            }
            "other-off" => {
                w.execute("PRAGMA synchronous = OFF").unwrap();
                w.execute("INSERT INTO items VALUES (99999, 550)").unwrap();
                w.last_versioned_commit_ts()
            }
            _ => {
                w.set_versioned_deferred_sync(true);
                w.execute("INSERT INTO items VALUES (99999, 550)").unwrap();
                w.last_versioned_commit_ts()
            }
        };
        let seen = int_pairs(&r, AGG);
        let durable = storage.durable_published();
        assert!(
            storage.copy_counts().copy > copied,
            "{case}: non-vacuity: the column copy answered the aggregate"
        );
        let after_cut = reopen_pairs(&live, &dir.path().join("cut"), false, AGG);
        if case == "other-deferred" {
            assert_eq!(
                seen,
                [(3000, 3000)],
                "{case}: an unacknowledged commit was counted"
            );
        } else {
            assert_eq!(
                seen,
                [(3550, 3001)],
                "{case}: the acknowledged commit is counted"
            );
            assert!(
                durable >= committed,
                "{case}: commit {committed} counted before it was durable ({durable})"
            );
            assert_eq!(
                after_cut, seen,
                "{case}: the rows counted were lost to a power cut"
            );
        }
    }
}

/// AC-NS.2.1 (rev5 v1-agy `run_repro_fail_refusal_changes_corruption.sh`): a FAIL statement whose
/// commit the storage refuses (`SchemaConflict` after a trigger's `RAISE(FAIL)`; SSI's
/// `SerializationFailure` after a plain `INSERT OR FAIL`). Expect: `changes()` is 0 and
/// `total_changes()` is unchanged: a refused commit changed no row.
#[test]
fn ac_ns_2_1_a_refused_fail_commit_counts_no_change() {
    let cases = [
        RefusedFailCase {
            name: "trigger-raise-fail-schema-conflict",
            setup: &[
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t1 WHEN NEW.id = 2 \
                     BEGIN SELECT RAISE(FAIL, 'boom'); END",
            ],
            reader: None,
            interfere: &["CREATE TABLE unrelated(x INTEGER)"],
            at_tick: 30,
            sql: "INSERT INTO t1 VALUES (1, 10), (2, 20)",
            refusal: |e| matches!(e, LimboError::SchemaConflict),
            check: "SELECT id, v FROM t1 ORDER BY id",
            follow_up: "",
            after_follow_up: &[],
        },
        RefusedFailCase {
            name: "trigger-insert-or-fail-schema-conflict",
            setup: &[
                "CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO c VALUES (2, 99)",
                "CREATE TRIGGER tr AFTER INSERT ON p \
                     BEGIN INSERT OR FAIL INTO c VALUES (NEW.id, NEW.v); END",
            ],
            reader: None,
            interfere: &["CREATE TABLE unrelated(x INTEGER)"],
            at_tick: 30,
            sql: "INSERT INTO p VALUES (1, 10), (2, 20)",
            refusal: |e| matches!(e, LimboError::SchemaConflict),
            check: "SELECT id, v FROM p UNION ALL SELECT 100 + id, v FROM c ORDER BY 1",
            follow_up: "",
            after_follow_up: &[],
        },
        RefusedFailCase {
            name: "plain-insert-or-fail-ssi",
            setup: &[
                "CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE dummy(id INTEGER PRIMARY KEY)",
                "INSERT INTO a VALUES (1, 10)",
                "INSERT INTO b VALUES (1, 10), (2, 20)",
                "INSERT INTO dummy VALUES (1), (2), (3), (4), (5)",
            ],
            reader: Some("SELECT v FROM b WHERE id = 1"),
            interfere: &["UPDATE a SET v = 999 WHERE id = 1", "COMMIT"],
            at_tick: 25,
            sql: "INSERT OR FAIL INTO b SELECT 100, v FROM a UNION ALL SELECT 2, 999",
            refusal: |e| matches!(e, LimboError::SerializationFailure),
            check: "SELECT id, v FROM b ORDER BY id",
            follow_up: "",
            after_follow_up: &[],
        },
    ];
    for case in &cases {
        let name = case.name;
        let dir = tempfile::tempdir().unwrap();
        let db = open_dialect_db(&dir.path().join("t.db"), false);
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let other = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        for each in case.setup {
            conn.execute(*each).unwrap();
        }
        let before = int_pairs(&other, case.check);
        let total_before = conn.total_changes();
        if let Some(reader) = case.reader {
            other.execute("BEGIN").unwrap();
            other.prepare(reader).unwrap().run_collect_rows().unwrap();
        }
        let fired = Arc::new(AtomicBool::new(false));
        let ticks = Arc::new(AtomicUsize::new(0));
        let (fired_in, ticks_in, other_in) =
            (Arc::clone(&fired), Arc::clone(&ticks), Arc::clone(&other));
        let (interfere, at_tick) = (case.interfere, case.at_tick);
        conn.set_progress_handler(
            1,
            Some(Box::new(move || {
                let n = ticks_in.fetch_add(1, Ordering::SeqCst);
                if n >= at_tick && !fired_in.swap(true, Ordering::SeqCst) {
                    for each in interfere {
                        other_in.execute(*each).unwrap();
                    }
                }
                false
            })),
        );
        let res = conn.execute(case.sql);
        conn.set_progress_handler(0, None);
        assert!(
            fired.load(Ordering::SeqCst),
            "{name}: non-vacuity: the other connection ran inside the statement"
        );
        let err = res.expect_err(name);
        assert!((case.refusal)(&err), "{name}: returned {err:?}");
        assert_eq!(
            int_pairs(&other, case.check),
            before,
            "{name}: a row was kept"
        );
        assert_eq!(conn.changes(), 0, "{name}: changes() counts a row not kept");
        assert_eq!(
            conn.total_changes(),
            total_before,
            "{name}: total_changes() counts a row not kept"
        );
    }
}

/// AC-NS.2.1: in an explicit transaction, a `FAIL` statement (`INSERT OR FAIL` with or without
/// an `AFTER INSERT` trigger, a trigger's `INSERT OR FAIL`, or a trigger's `RAISE(FAIL)`) keeps
/// rows written before the failure and adds both kept parent and trigger rows to `total_changes()`,
/// matching SQLite 3.54.1.
#[test]
fn ac_ns_2_1_explicit_txn_fail_counts_kept_parent_and_trigger_rows_in_total_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("explicit_fail_changes.db"), false);
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();

    // Case 1: explicit-txn INSERT OR FAIL with AFTER INSERT trigger (SQLite 3.54.1: (1, 2) -> (1, 4)).
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE log(x INTEGER)").unwrap();
    conn.execute("CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.id); END")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(
        int_pairs(&conn, "SELECT changes(), total_changes()"),
        [(1, 2)]
    );
    conn.execute("BEGIN").unwrap();
    let err = conn
        .execute("INSERT OR FAIL INTO t VALUES (2), (1)")
        .expect_err("duplicate id 1 must fail");
    assert!(matches!(err, LimboError::Constraint(_)), "{err:?}");
    assert_eq!(
        (conn.changes(), conn.total_changes()),
        (1, 4),
        "explicit-txn INSERT OR FAIL with trigger must count both kept parent and trigger rows"
    );
    assert_eq!(
        int_pairs(&conn, "SELECT changes(), total_changes()"),
        [(1, 4)]
    );
    assert_eq!(int_column(&conn, "SELECT id FROM t ORDER BY id"), [1, 2]);
    assert_eq!(int_column(&conn, "SELECT x FROM log ORDER BY x"), [1, 2]);
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        int_pairs(&conn, "SELECT changes(), total_changes()"),
        [(1, 4)]
    );

    // Case 2: explicit-txn INSERT OR FAIL without trigger (SQLite 3.54.1: +1 -> total 6).
    conn.execute("CREATE TABLE t2(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO t2 VALUES (1)").unwrap();
    assert_eq!((conn.changes(), conn.total_changes()), (1, 5));
    conn.execute("BEGIN").unwrap();
    let err = conn
        .execute("INSERT OR FAIL INTO t2 VALUES (2), (1)")
        .expect_err("duplicate id 1 must fail");
    assert!(matches!(err, LimboError::Constraint(_)), "{err:?}");
    assert_eq!(
        (conn.changes(), conn.total_changes()),
        (1, 6),
        "explicit-txn INSERT OR FAIL without trigger must count kept row"
    );
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(int_column(&conn, "SELECT id FROM t2 ORDER BY id"), [1]);

    // Case 3: explicit-txn trigger INSERT OR FAIL (SQLite 3.54.1: p inserts 1,2 + c inserts 1 -> +3).
    conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE c(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO c VALUES (2)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr_p AFTER INSERT ON p BEGIN INSERT OR FAIL INTO c VALUES (NEW.id); END",
    )
    .unwrap();
    assert_eq!((conn.changes(), conn.total_changes()), (1, 7));
    conn.execute("BEGIN").unwrap();
    let err = conn
        .execute("INSERT INTO p VALUES (1), (2)")
        .expect_err("trigger INSERT OR FAIL must fail on c.id=2");
    assert!(matches!(err, LimboError::Constraint(_)), "{err:?}");
    assert_eq!(
        (conn.changes(), conn.total_changes()),
        (2, 10),
        "explicit-txn trigger INSERT OR FAIL must count kept parent and trigger rows"
    );
    conn.execute("ROLLBACK").unwrap();

    // Case 4: explicit-txn trigger RAISE(FAIL) (SQLite 3.54.1: row 1 kept -> +1 -> total 11).
    conn.execute("CREATE TABLE t3(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr3 BEFORE INSERT ON t3 WHEN NEW.id = 2 \
         BEGIN SELECT RAISE(FAIL, 'boom'); END",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    let err = conn
        .execute("INSERT INTO t3 VALUES (1), (2)")
        .expect_err("trigger RAISE(FAIL) must fail on id=2");
    assert!(matches!(err, LimboError::Raise(_, _)), "{err:?}");
    assert_eq!(
        (conn.changes(), conn.total_changes()),
        (1, 11),
        "explicit-txn trigger RAISE(FAIL) must count kept row"
    );
    conn.execute("ROLLBACK").unwrap();
}

/// T-T1.3.1, AC-NS.2.1, AC-CB.4.7: under `SyncMode::Full`, every read entry point (`txn_locked`
/// brand-new read, `own_snapshot` autocommit `COLUMNAR` fallback, `Switch::reading` open write
/// txn and explicit-txn first read, and `READ COMMITTED` `Switch::renew`) must settle any
/// unacknowledged peer deferred commit visible in its snapshot before exposing it, so no returned
/// row can vanish across a power cut.
#[test]
fn t_t1_3_1_full_reads_settle_unacknowledged_peer_deferred_commits_across_all_entry_points() {
    const AGG: &str = "SELECT SUM(qty), COUNT(*) FROM items";
    let setup_columnar = |live: &std::path::Path| {
        std::fs::create_dir_all(live).unwrap();
        let db = open_dialect_db(&live.join("t.db"), false);
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let other = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER) COLUMNAR")
            .unwrap();
        w.execute("CREATE TABLE side(id INTEGER PRIMARY KEY)")
            .unwrap();
        w.execute("INSERT INTO items SELECT value, 1 FROM generate_series(1, 3000)")
            .unwrap();
        let storage = w.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        for _ in 0..10 {
            r.prepare(AGG).unwrap().run_collect_rows().unwrap();
            if storage.copy_counts().copy > 0 {
                break;
            }
        }
        assert!(storage.copy_counts().copy > 0, "column copy must be built");
        (db, w, r, other, storage)
    };

    // (a) Brand-new FULL read txn (fresh and warm rebegin_in_place) after own OFF (ts1) + peer
    // Deferred (ts2 > ts1): must settle through ts2 and survive crash copy.
    for warm in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        std::fs::create_dir_all(&live).unwrap();
        let db = open_dialect_db(&live.join("t.db"), false);
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let w_def = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        r.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)")
            .unwrap();
        let storage = r.versioned_storage().unwrap();
        if warm {
            r.execute("INSERT INTO items VALUES (0, 0)").unwrap();
        }
        storage.sync_through(storage.newest()).unwrap();

        r.execute("PRAGMA synchronous = OFF").unwrap();
        r.execute("INSERT INTO items VALUES (1, 10)").unwrap();
        let ts_off = r.last_versioned_commit_ts();
        r.execute("PRAGMA synchronous = FULL").unwrap();

        w_def.set_versioned_deferred_sync(true);
        w_def.execute("INSERT INTO items VALUES (2, 20)").unwrap();
        let ts_def = w_def.last_versioned_commit_ts();
        assert!(ts_def > ts_off);
        assert!(
            storage.durable_published() < ts_def,
            "warm={warm}: non-vacuity: deferred peer commit starts undurable"
        );

        r.execute("BEGIN").unwrap();
        let seen = int_pairs(
            &r,
            "SELECT id, qty FROM items WHERE id IN (1, 2) ORDER BY id",
        );
        let durable_at_read = storage.durable_published();
        let after_cut = reopen_pairs(
            &live,
            &dir.path().join("cut"),
            false,
            "SELECT id, qty FROM items WHERE id IN (1, 2) ORDER BY id",
        );
        r.execute("ROLLBACK").unwrap();
        assert_eq!(seen, [(1, 10), (2, 20)], "warm={warm}: brand-new read");
        assert!(
            durable_at_read >= ts_def,
            "warm={warm}: brand-new read exposed commit {ts_def} before durable ({durable_at_read})"
        );
        assert_eq!(after_cut, seen, "warm={warm}: brand-new read lost on cut");
    }

    // (b) Switch::reading(false) reusing an open txn begun for write at visible (SAVEPOINT opens
    // a txn with for_write=true while switch.wrote() stays false, so the column copy answers).
    {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        let (_db, w_def, r, _other, storage) = setup_columnar(&live);
        let copied = storage.copy_counts().copy;

        w_def.set_versioned_deferred_sync(true);
        w_def
            .execute("INSERT INTO items VALUES (99999, 550)")
            .unwrap();
        let ts_def = w_def.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts_def,
            "open-write-columnar: non-vacuity: deferred commit starts undurable"
        );

        r.execute("SAVEPOINT s").unwrap();
        let seen = int_pairs(&r, AGG);
        let durable_at_read = storage.durable_published();
        assert!(
            storage.copy_counts().copy > copied,
            "open-write-columnar: non-vacuity: column copy answered"
        );
        let after_cut = reopen_pairs(&live, &dir.path().join("cut"), false, AGG);
        r.execute("RELEASE s").unwrap();

        assert_eq!(seen, [(3550, 3001)], "open-write-columnar: saw peer row");
        assert!(
            durable_at_read >= ts_def,
            "open-write-columnar: exposed commit {ts_def} before durable ({durable_at_read})"
        );
        assert_eq!(after_cut, seen, "open-write-columnar: lost on power cut");
    }

    // (c) own_snapshot autocommit COLUMNAR fallback when pin_safe_durable returns None under SSI.
    {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        let (_db, w_def, r, other, storage) = setup_columnar(&live);
        let copied = storage.copy_counts().copy;

        // An open transaction strictly older than durable_published makes pin_safe_durable return
        // None under SSI so own_snapshot falls back to visible with zero OFF/catalog watermarks.
        r.set_isolation(amphora_engine::storage::versioned::switch::Level::Serializable);
        other.execute("BEGIN").unwrap();
        assert_eq!(int_column(&other, "SELECT COUNT(*) FROM side"), [0]);
        r.execute("INSERT INTO side VALUES (0)").unwrap();

        w_def.set_versioned_deferred_sync(true);
        w_def
            .execute("INSERT INTO items VALUES (99999, 550)")
            .unwrap();
        let ts_def = w_def.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts_def,
            "own-snapshot-ssi-fallback: non-vacuity: deferred commit starts undurable"
        );

        let seen = int_pairs(&r, AGG);
        let durable_at_read = storage.durable_published();
        assert!(
            storage.copy_counts().copy > copied,
            "own-snapshot-ssi-fallback: non-vacuity: column copy answered"
        );
        let after_cut = reopen_pairs(&live, &dir.path().join("cut"), false, AGG);
        other.execute("ROLLBACK").unwrap();

        assert_eq!(
            seen,
            [(3550, 3001)],
            "own-snapshot-ssi-fallback: saw peer row"
        );
        assert!(
            durable_at_read >= ts_def,
            "own-snapshot-ssi-fallback: exposed commit {ts_def} before durable ({durable_at_read})"
        );
        assert_eq!(
            after_cut, seen,
            "own-snapshot-ssi-fallback: lost on power cut"
        );
    }

    // (c2) Switch::reading(false) as first statement in an explicit txn (None -> txn_locked(false)).
    {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        let (_db, w_def, r, _other, storage) = setup_columnar(&live);
        let copied = storage.copy_counts().copy;

        w_def.set_versioned_deferred_sync(true);
        w_def
            .execute("INSERT INTO items VALUES (99999, 550)")
            .unwrap();
        let ts_def = w_def.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts_def,
            "explicit-first-columnar: non-vacuity: deferred commit starts undurable"
        );

        r.execute("BEGIN").unwrap();
        let seen = int_pairs(&r, AGG);
        let durable_at_read = storage.durable_published();
        assert!(
            storage.copy_counts().copy > copied,
            "explicit-first-columnar: non-vacuity: column copy answered"
        );
        let after_cut = reopen_pairs(&live, &dir.path().join("cut"), false, AGG);
        r.execute("ROLLBACK").unwrap();

        if seen == [(3550, 3001)] {
            assert!(
                durable_at_read >= ts_def,
                "explicit-first-columnar: exposed commit {ts_def} before durable ({durable_at_read})"
            );
        }
        assert_eq!(
            after_cut, seen,
            "explicit-first-columnar: returned rows must survive power cut"
        );
    }

    // (c3) As (c2), after the reader's own OFF commit (ts1) and the peer's deferred one (ts2 >
    // ts1): the explicit transaction's first read must begin past durable_published and see ts2,
    // so the settle in Switch::reading(false) -> txn_locked(false) is what makes it durable.
    {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        let (_db, w_def, r, _other, storage) = setup_columnar(&live);
        let copied = storage.copy_counts().copy;

        r.execute("PRAGMA synchronous = OFF").unwrap();
        r.execute("INSERT INTO side VALUES (1)").unwrap();
        let ts_off = r.last_versioned_commit_ts();
        r.execute("PRAGMA synchronous = FULL").unwrap();
        w_def.set_versioned_deferred_sync(true);
        w_def
            .execute("INSERT INTO items VALUES (99999, 550)")
            .unwrap();
        let ts_def = w_def.last_versioned_commit_ts();
        assert!(ts_def > ts_off);
        assert!(
            storage.durable_published() < ts_off,
            "explicit-first-columnar-owed: non-vacuity: both commits start undurable"
        );

        r.execute("BEGIN").unwrap();
        let seen = int_pairs(&r, AGG);
        let durable_at_read = storage.durable_published();
        assert!(
            storage.copy_counts().copy > copied,
            "explicit-first-columnar-owed: non-vacuity: column copy answered"
        );
        let after_cut = reopen_pairs(&live, &dir.path().join("cut"), false, AGG);
        r.execute("ROLLBACK").unwrap();

        assert_eq!(
            seen,
            [(3550, 3001)],
            "explicit-first-columnar-owed: the read begins past its owed commit and sees the peer's"
        );
        assert!(
            durable_at_read >= ts_def,
            "explicit-first-columnar-owed: exposed commit {ts_def} before durable ({durable_at_read})"
        );
        assert_eq!(
            after_cut, seen,
            "explicit-first-columnar-owed: lost on power cut"
        );
    }

    // (d) Switch::renew() in READ COMMITTED renewing past durable_published onto an unacknowledged
    // peer Deferred commit: r's explicit write settles its own snapshot as it halts, so a third
    // connection's later commit at `synchronous = OFF` (unflushed_external_ts > durable_published)
    // is what sends the renewal to `visible`, where the Deferred commit made after it waits.
    {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        std::fs::create_dir_all(&live).unwrap();
        let db = open_dialect_db(&live.join("t.db"), true);
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let w_def = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let w_off = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        r.execute("CREATE TABLE items(id BIGINT PRIMARY KEY, qty BIGINT)")
            .unwrap();
        r.execute("CREATE TABLE side(id BIGINT PRIMARY KEY)")
            .unwrap();
        let storage = r.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();

        w_def.set_versioned_deferred_sync(true);
        w_def.execute("INSERT INTO items VALUES (1, 10)").unwrap();
        let ts_def1 = w_def.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts_def1,
            "rc-renew: non-vacuity: first deferred commit starts undurable"
        );

        r.set_isolation(amphora_engine::storage::versioned::switch::Level::ReadCommitted);
        r.execute("BEGIN").unwrap();
        r.execute("INSERT INTO side VALUES (1)").unwrap();

        w_off.execute("PRAGMA synchronous = OFF").unwrap();
        w_off.execute("INSERT INTO items VALUES (2, 20)").unwrap();
        let ts_off = w_off.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts_off,
            "rc-renew: non-vacuity: the OFF commit starts unflushed"
        );

        w_def.execute("INSERT INTO items VALUES (55, 550)").unwrap();
        let ts_def2 = w_def.last_versioned_commit_ts();
        assert!(ts_def2 > ts_def1);
        assert!(ts_def2 > ts_off);
        assert!(
            storage.durable_published() < ts_def2,
            "rc-renew: non-vacuity: second deferred commit starts undurable"
        );

        r.renew_snapshot().unwrap();
        let durable_after_renew = storage.durable_published();
        let after_cut_at_renew = reopen_pairs(
            &live,
            &dir.path().join("cut_renew"),
            true,
            "SELECT id, qty FROM items WHERE id = 55",
        );
        let seen = int_pairs(&r, "SELECT id, qty FROM items WHERE id = 55");
        r.execute("ROLLBACK").unwrap();

        assert_eq!(seen, [(55, 550)], "rc-renew: saw peer commit");
        assert!(
            durable_after_renew >= ts_def2,
            "rc-renew: renew() returned with commit {ts_def2} undurable ({durable_after_renew})"
        );
        assert_eq!(
            after_cut_at_renew, seen,
            "rc-renew: commit exposed by renew() lost on power cut"
        );
    }
}

/// The commit a `FULL` write statement showed, how durable the storage was when it showed it,
/// and what a power cut right then kept.
struct WriteShown {
    committed: u64,
    durable_at_show: u64,
    after_cut: Vec<(i64, i64)>,
}

/// T-T1.3.1, AC-NS.2.1 (rev6 v1-agy `run_repro1_full_write_undurable.sh`): under
/// `SyncMode::Full`, a write statement begins at `visible`, so its snapshot may hold another
/// connection's commit not yet acknowledged, and it shows that snapshot before its own commit
/// makes anything durable: a `RETURNING` row (in an explicit transaction, or an autocommit
/// statement's first), the rows `changes()` counts in an explicit transaction, a `UNIQUE`
/// refusal. Expect: what it shows is durable when it returns, and a power cut right after keeps it.
#[test]
fn t_t1_3_1_full_write_statements_show_only_durable_commits() {
    const ITEMS: &str = "SELECT id, qty FROM items";
    for case in [
        "begin-update-returning",
        "begin-delete-returning",
        "begin-update-changes",
        "autocommit-delete-returning-first-row",
        "autocommit-insert-unique",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live");
        let cut = dir.path().join("cut");
        std::fs::create_dir_all(&live).unwrap();
        let db = open_dialect_db(&live.join("t.db"), false);
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        r.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)")
            .unwrap();
        let storage = r.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        w.set_versioned_deferred_sync(true);
        w.execute("INSERT INTO items VALUES (55, 550)").unwrap();
        let committed = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < committed,
            "{case}: non-vacuity: the peer's commit starts undurable"
        );
        let run = match case {
            "begin-update-returning" | "begin-delete-returning" => {
                let (sql, want) = if case == "begin-update-returning" {
                    (
                        "UPDATE items SET qty = qty + 1 WHERE id = 55 RETURNING id, qty",
                        (55, 551),
                    )
                } else {
                    (
                        "DELETE FROM items WHERE id = 55 RETURNING id, qty",
                        (55, 550),
                    )
                };
                r.execute("BEGIN").unwrap();
                let mut stmt = r.prepare(sql).unwrap();
                let seen = first_pair(&mut stmt);
                let durable_at_show = storage.durable_published();
                let after_cut = reopen_pairs(&live, &cut, false, ITEMS);
                drop(stmt);
                r.execute("ROLLBACK").unwrap();
                assert_eq!(seen, [want], "{case}: the row it returned");
                WriteShown {
                    committed,
                    durable_at_show,
                    after_cut,
                }
            }
            "begin-update-changes" => {
                r.execute("BEGIN").unwrap();
                r.execute("UPDATE items SET qty = 999 WHERE id = 55")
                    .unwrap();
                let durable_at_show = storage.durable_published();
                let after_cut = reopen_pairs(&live, &cut, false, ITEMS);
                assert_eq!(int_column(&r, "SELECT changes()"), [1], "{case}");
                r.execute("ROLLBACK").unwrap();
                WriteShown {
                    committed,
                    durable_at_show,
                    after_cut,
                }
            }
            "autocommit-delete-returning-first-row" => {
                let mut stmt = r
                    .prepare("DELETE FROM items WHERE id = 55 RETURNING id, qty")
                    .unwrap();
                let seen = first_pair(&mut stmt);
                let durable_at_show = storage.durable_published();
                let after_cut = reopen_pairs(&live, &cut, false, ITEMS);
                stmt.reset().unwrap();
                assert_eq!(seen, [(55, 550)], "{case}: the row it returned");
                WriteShown {
                    committed,
                    durable_at_show,
                    after_cut,
                }
            }
            _ => {
                let refused = r.execute("INSERT INTO items VALUES (55, 999)");
                let durable_at_show = storage.durable_published();
                let after_cut = reopen_pairs(&live, &cut, false, ITEMS);
                assert!(
                    matches!(refused, Err(LimboError::Constraint(_))),
                    "{case}: the peer's row refuses the insert: {refused:?}"
                );
                WriteShown {
                    committed,
                    durable_at_show,
                    after_cut,
                }
            }
        };
        assert!(
            run.durable_at_show >= run.committed,
            "{case}: showed commit {} before it was durable ({})",
            run.committed,
            run.durable_at_show
        );
        assert_eq!(
            run.after_cut,
            [(55, 550)],
            "{case}: what it showed was lost on a power cut"
        );
    }
}

/// T-T1.3.1, AC-NS.2.1 (rev6 v1-agy `run_repro1_full_write_undurable.sh`, pure `FULL`): one
/// `FULL` connection's autocommit insert, stepped with a waker, has published its commit and
/// returned `IO` before its `F_FULLFSYNC`; another `FULL` connection inserts the same key. Expect:
/// the `UNIQUE` refusal returns only once the commit it reveals is durable.
#[test]
fn t_t1_3_1_a_full_unique_refusal_waits_for_the_commit_it_reveals() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("t.db"), false);
    let w = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let r = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    w.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)")
        .unwrap();
    let storage = w.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();
    let mut first = w.prepare("INSERT INTO items VALUES (55, 550)").unwrap();
    let step = first.step_with_waker(Waker::noop()).unwrap();
    assert!(
        matches!(step, StepResult::IO),
        "non-vacuity: the first insert waits for its F_FULLFSYNC: {step:?}"
    );
    let committed = w.last_versioned_commit_ts();
    let refused = r.execute("INSERT INTO items VALUES (55, 999)");
    let durable_at_refusal = storage.durable_published();
    assert!(
        matches!(refused, Err(LimboError::Constraint(_))),
        "the published row refuses the second insert: {refused:?}"
    );
    assert!(
        durable_at_refusal >= committed,
        "the refusal revealed commit {committed} before it was durable ({durable_at_refusal})"
    );
    drive_to_end(&mut first, true).unwrap();
}

fn versioned_sqlite() -> (
    tempfile::TempDir,
    Arc<Database>,
    Arc<amphora_engine::Connection>,
) {
    let dir = tempfile::tempdir().unwrap();
    let db = open_dialect_db(&dir.path().join("t.db"), false);
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (dir, db, conn)
}

/// AC-NS.2.1 (rev6 v1-agy `run_repro2_trigger_total_changes_stale.sh`, v1-claude
/// `run_repro_total_changes_aborted_trigger_rows.sh`): `total_changes()` counts a trigger step's
/// rows when the step ends (SQLite 3.54.1 `OP_ResetCount`), so a trigger body reads the live count,
/// a statement aborted after its triggers ran keeps their rows counted, and a trigger step a
/// `FAIL` interrupted counts none. Expect: SQLite 3.54.1's counts on the same scripts (`sqlite3
/// :memory:`, recorded in each case).
#[test]
fn ac_ns_2_1_total_changes_counts_trigger_steps_as_sqlite_does() {
    // One trigger reading (changes(), total_changes()) after its own insert: SQLite audit
    // [(1, 1), (1, 3)], then (2, 6).
    {
        let (_dir, _db, conn) = versioned_sqlite();
        for sql in [
            "CREATE TABLE a(x INTEGER)",
            "CREATE TABLE b(x INTEGER)",
            "CREATE TABLE audit(c INTEGER, tc INTEGER)",
            "CREATE TRIGGER tr AFTER INSERT ON a BEGIN INSERT INTO b VALUES (NEW.x); \
             INSERT INTO audit VALUES (changes(), total_changes()); END",
            "INSERT INTO a VALUES (1), (2)",
        ] {
            conn.execute(sql).unwrap();
        }
        assert_eq!(
            int_pairs(&conn, "SELECT c, tc FROM audit ORDER BY rowid"),
            [(1, 1), (1, 3)],
            "single trigger: counts read inside the trigger"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(2, 6)],
            "single trigger: counts after the statement"
        );
    }
    // Nested triggers a -> tr1 -> b -> tr2 -> c: SQLite log [(2, 1, 1), (1, 1, 3)], then (1, 5).
    {
        let (_dir, _db, conn) = versioned_sqlite();
        for sql in [
            "CREATE TABLE a(x INTEGER PRIMARY KEY)",
            "CREATE TABLE b(x INTEGER PRIMARY KEY)",
            "CREATE TABLE c(x INTEGER PRIMARY KEY)",
            "CREATE TABLE log(who INTEGER, ch INTEGER, tc INTEGER)",
            "CREATE TRIGGER tr1 AFTER INSERT ON a BEGIN INSERT INTO b VALUES (NEW.x); \
             INSERT INTO log VALUES (1, changes(), total_changes()); END",
            "CREATE TRIGGER tr2 AFTER INSERT ON b BEGIN INSERT INTO c VALUES (NEW.x); \
             INSERT INTO log VALUES (2, changes(), total_changes()); END",
            "INSERT INTO a VALUES (1)",
        ] {
            conn.execute(sql).unwrap();
        }
        let log: Vec<(i64, i64, i64)> = conn
            .prepare("SELECT who, ch, tc FROM log ORDER BY rowid")
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r[0].as_int().unwrap(),
                    r[1].as_int().unwrap(),
                    r[2].as_int().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            log,
            [(2, 1, 1), (1, 1, 3)],
            "nested triggers: counts read inside"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(1, 5)],
            "nested triggers: counts after the statement"
        );
    }
    // s8: an autocommit insert aborted by UNIQUE after its trigger logged two rows: SQLite (0, 4).
    {
        let (_dir, _db, conn) = versioned_sqlite();
        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY)",
            "CREATE TABLE log(x)",
            "CREATE TRIGGER tl AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); END",
            "INSERT INTO t VALUES (3)",
        ] {
            conn.execute(sql).unwrap();
        }
        let refused = conn.execute("INSERT INTO t VALUES (5),(6),(3),(7)");
        assert!(
            matches!(refused, Err(LimboError::Constraint(_))),
            "s8: {refused:?}"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(0, 4)],
            "s8: the aborted statement's trigger rows stay counted"
        );
        assert_eq!(int_column(&conn, "SELECT count(*) FROM log"), [1], "s8");
    }
    // s5: a trigger FAIL in autocommit (SQLite (3, 6)), then an explicit transaction's insert
    // aborted by UNIQUE after its trigger logged two rows (SQLite (0, 8), and (0, 8) after COMMIT).
    {
        let (_dir, _db, conn) = versioned_sqlite();
        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY)",
            "CREATE TABLE log(x UNIQUE)",
            "INSERT INTO log VALUES (3)",
            "CREATE TRIGGER tl AFTER INSERT ON t BEGIN \
             INSERT OR FAIL INTO log VALUES (new.id); END",
        ] {
            conn.execute(sql).unwrap();
        }
        let failed = conn.execute("INSERT INTO t VALUES (1),(2),(3),(4)");
        assert!(
            matches!(failed, Err(LimboError::Constraint(_))),
            "s5: {failed:?}"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(3, 6)],
            "s5: a trigger FAIL keeps the rows before it"
        );
        conn.execute("BEGIN").unwrap();
        let refused = conn.execute("INSERT INTO t VALUES (5),(6),(3),(7)");
        assert!(
            matches!(refused, Err(LimboError::Constraint(_))),
            "s5: {refused:?}"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(0, 8)],
            "s5: the aborted statement's trigger rows stay counted"
        );
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(0, 8)],
            "s5: after COMMIT"
        );
        assert_eq!(int_column(&conn, "SELECT count(*) FROM t"), [3], "s5");
        assert_eq!(int_column(&conn, "SELECT count(*) FROM log"), [3], "s5");
    }
    // A nested trigger's RAISE(FAIL) on the third row: the interrupted step's rows are not
    // counted. SQLite (3, 8), with three rows in each of a, b and c.
    {
        let (_dir, _db, conn) = versioned_sqlite();
        for sql in [
            "CREATE TABLE a(x INTEGER PRIMARY KEY)",
            "CREATE TABLE b(x)",
            "CREATE TABLE c(x)",
            "CREATE TRIGGER ta AFTER INSERT ON a BEGIN INSERT INTO b VALUES (new.x); END",
            "CREATE TRIGGER tb AFTER INSERT ON b BEGIN INSERT INTO c VALUES (new.x); \
             SELECT RAISE(FAIL, 'stop') WHERE new.x = 3; END",
        ] {
            conn.execute(sql).unwrap();
        }
        let failed = conn.execute("INSERT INTO a VALUES (1),(2),(3),(4)");
        assert!(
            matches!(failed, Err(LimboError::Raise(..))),
            "raise-fail: {failed:?}"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(3, 8)],
            "raise-fail: counts"
        );
        for table in ["a", "b", "c"] {
            assert_eq!(
                int_column(&conn, &format!("SELECT count(*) FROM {table}")),
                [3],
                "raise-fail: rows kept in {table}"
            );
        }
    }
    // An explicit transaction's INSERT OR FAIL whose trigger logged the row before the failing
    // one: SQLite (1, 4), counted once.
    {
        let (_dir, _db, conn) = versioned_sqlite();
        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY)",
            "CREATE TABLE log(x)",
            "CREATE TRIGGER tl AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); END",
            "INSERT INTO t VALUES (9)",
            "BEGIN",
        ] {
            conn.execute(sql).unwrap();
        }
        let failed = conn.execute("INSERT OR FAIL INTO t VALUES (1),(9),(2)");
        assert!(
            matches!(failed, Err(LimboError::Constraint(_))),
            "explicit-fail: {failed:?}"
        );
        assert_eq!(
            int_pairs(&conn, "SELECT changes(), total_changes()"),
            [(1, 4)],
            "explicit-fail: counts"
        );
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            int_column(&conn, "SELECT count(*) FROM log"),
            [2],
            "explicit-fail"
        );
    }
}

/// T-T1.3.1 (REV-S1A-PERF-FIX-GEMINI P1): under `SyncMode::Full`, a PostgreSQL `22003` integer
/// overflow refusal from direct delta update, direct point update, or VDBE update reveals the
/// conflicting peer row; that peer commit must be durable before the error returns so a power cut
/// right after cannot lose it.
#[test]
fn t_t1_3_1_pg_direct_write_overflow_refusal_is_durable_before_returning_error() {
    let cases = [
        (
            "pg-delta-int4-overflow",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, qty INT)",
            "INSERT INTO items VALUES (55, 2147483647)",
            "UPDATE items SET qty = qty + 1 WHERE id = 55",
            vec![(55i64, 2_147_483_647i64)],
        ),
        (
            "pg-delta-int8-overflow",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, qty BIGINT)",
            "INSERT INTO items VALUES (55, 9223372036854775807)",
            "UPDATE items SET qty = qty + 1 WHERE id = 55",
            vec![(55i64, i64::MAX)],
        ),
        (
            "pg-point-update-int4-cast",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, qty INT)",
            "INSERT INTO items VALUES (55, 2147483647)",
            "UPDATE items SET qty = 2147483648 WHERE id = 55",
            vec![(55i64, 2_147_483_647i64)],
        ),
    ];

    for (label, ddl, seed_sql, refuse_sql, expected_rows) in cases {
        let dir = tempfile::tempdir().unwrap();
        let live_dir = dir.path().join("live");
        let cut_dir = dir.path().join("cut");
        std::fs::create_dir_all(&live_dir).unwrap();
        let db = open_dialect_db(&live_dir.join("t.db"), true);
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute(ddl).unwrap();
        let storage = w.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();

        w.set_versioned_deferred_sync(true);
        w.execute(seed_sql).unwrap();
        let committed = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < committed,
            "{label}: non-vacuity: peer insert starts undurable"
        );

        let err = r
            .execute(refuse_sql)
            .expect_err("PG integer overflow must refuse");
        assert!(
            matches!(
                err,
                LimboError::Postgres {
                    sqlstate: "22003",
                    ..
                }
            ),
            "{label}: expected PG 22003 overflow, got {err:?}"
        );
        let durable_at_refusal = storage.durable_published();
        assert!(
            durable_at_refusal >= committed,
            "{label}: refusal exposed undurable commit {committed} (durable={durable_at_refusal})"
        );

        crash_copy(&live_dir, &cut_dir);
        let cut_db = open_dialect_db(&cut_dir.join("t.db"), true);
        let cut_conn = cut_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        assert_eq!(
            int_pairs(&cut_conn, "SELECT id, qty FROM items ORDER BY id"),
            expected_rows,
            "{label}: power cut lost row revealed by PG overflow refusal"
        );
    }

    // Pure `SyncMode::Full` peer stepped with a waker yielding `StepResult::IO` before flush:
    // sibling `SyncMode::Full` direct delta overflow must still settle the open snapshot.
    {
        let dir = tempfile::tempdir().unwrap();
        let db = open_dialect_db(&dir.path().join("pure_full.db"), true);
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INT)")
            .unwrap();
        let storage = w.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();

        let mut first = w
            .prepare("INSERT INTO items VALUES (55, 2147483647)")
            .unwrap();
        let step = first.step_with_waker(Waker::noop()).unwrap();
        assert!(
            matches!(step, StepResult::IO),
            "pure FULL insert must pause on IO before F_FULLFSYNC: {step:?}"
        );
        let committed = w.last_versioned_commit_ts();
        let err = r
            .execute("UPDATE items SET qty = qty + 1 WHERE id = 55")
            .expect_err("INT4 overflow must refuse");
        assert!(
            matches!(
                err,
                LimboError::Postgres {
                    sqlstate: "22003",
                    ..
                }
            ),
            "pure-full: expected PG 22003 overflow, got {err:?}"
        );
        let durable_at_refusal = storage.durable_published();
        assert!(
            durable_at_refusal >= committed,
            "pure-full: refusal exposed undurable commit {committed} (durable={durable_at_refusal})"
        );
        while matches!(
            first.step_with_waker(Waker::noop()).unwrap(),
            StepResult::IO
        ) {
            std::thread::yield_now();
        }
    }
}
