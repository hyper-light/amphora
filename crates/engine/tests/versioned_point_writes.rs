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
        io.clone(),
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
