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
