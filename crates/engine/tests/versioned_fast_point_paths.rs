//! Rowid point lookups on versioned storage run without the VDBE (`AC-NS.2.1`, `T-NS.2.6`)
//! under deferred group commit, `synchronous = OFF` and a query timeout as they do at `FULL`:
//! the same rows as the VDBE, nothing allocated once warm, and every commit the connection
//! made or saw published read. `Storage::latest_published` follows `Storage::newest` without
//! the publish gate.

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

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
    SqliteDialect, Statement, StepResult, SyncMode, Value,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

/// Counts the allocations made on a thread while it has counting on.
struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: every call is passed to `System` unchanged; the counter is a const-initialized
// thread-local without a destructor, so touching it never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: the caller's contract for `alloc` is `System.alloc`'s.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System.alloc` with `layout` (above).
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: the caller's contract for `realloc` is `System.realloc`'s.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Allocations `work` makes on this thread.
fn allocations_in(work: impl FnOnce()) -> u64 {
    COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    COUNT.with(Cell::get)
}

/// Rows of every storage class, an empty text and blob, both integer extremes and a negative
/// zero; id 9 is never written.
const ROWS: &str = "INSERT INTO t VALUES \
    (1, 7, 2.5, 'seven', x'0102'), \
    (2, NULL, NULL, NULL, NULL), \
    (3, -9223372036854775808, -0.0, '', x''), \
    (4, 9223372036854775807, 1e308, 'four', x'ff'), \
    (5, 0, -1.25, 'five', x'00')";

const POINT: &str = "SELECT id, i, r, s, b FROM t WHERE id = ?";

const IDS: [i64; 6] = [1, 2, 3, 4, 5, 9];

fn open(dir: &tempfile::TempDir) -> (Arc<Database>, Arc<Connection>) {
    let path = dir.path().join("point.db");
    let io = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io,
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let conn = connect(&db);
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, b BLOB)")
        .unwrap();
    conn.execute(ROWS).unwrap();
    (db, conn)
}

fn connect(db: &Arc<Database>) -> Arc<Connection> {
    db.connect(ConnectOpts::new().with_versioned_storage())
        .unwrap()
}

fn bind_id(stmt: &mut Statement, id: i64) {
    stmt.reset().unwrap();
    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
        .unwrap();
}

/// The rows `POINT` returns for `id`, each value as its `Debug` text (which tells `-0.0` from
/// `0.0`), and the VDBE instructions the run executed.
fn run_point(stmt: &mut Statement, id: i64) -> (Vec<Vec<String>>, u64) {
    bind_id(stmt, id);
    run_bound(stmt)
}

/// [`run_point`] for a statement already bound, with `timeout` as its run's override (which
/// `reset` clears).
fn run_point_timed(
    stmt: &mut Statement,
    id: i64,
    timeout: Option<Duration>,
) -> (Vec<Vec<String>>, u64) {
    bind_id(stmt, id);
    stmt.set_query_timeout_override(Some(timeout));
    run_bound(stmt)
}

fn run_bound(stmt: &mut Statement) -> (Vec<Vec<String>>, u64) {
    let before = stmt.metrics().insn_executed;
    let rows = stmt
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row.iter().map(|v| format!("{v:?}")).collect())
        .collect();
    (rows, stmt.metrics().insn_executed - before)
}

/// What the VDBE answers for `id`: the same statement inside an explicit transaction, which
/// the fast path never serves.
fn vdbe_point(conn: &Arc<Connection>, id: i64) -> Vec<Vec<String>> {
    conn.execute("BEGIN").unwrap();
    let mut stmt = conn.prepare(POINT).unwrap();
    let (rows, executed) = run_point(&mut stmt, id);
    assert!(executed > 0, "the oracle ran on the VDBE");
    drop(stmt);
    conn.execute("ROLLBACK").unwrap();
    rows
}

/// Prepares `POINT` and runs it once, which caches the schema the fast path checks.
fn warm(conn: &Arc<Connection>) -> Statement {
    let mut stmt = conn.prepare(POINT).unwrap();
    let _ = run_point(&mut stmt, 1);
    stmt
}

/// Every id answered without a VDBE instruction, with the VDBE's rows.
fn assert_fast_and_exact(conn: &Arc<Connection>, stmt: &mut Statement) {
    for id in IDS {
        let want = vdbe_point(conn, id);
        let (got, executed) = run_point(stmt, id);
        assert_eq!(got, want, "id {id} answers as the VDBE does");
        assert_eq!(executed, 0, "id {id} ran no VDBE instruction");
    }
}

/// Do: point lookups at `FULL`, deferred group commit and `synchronous = OFF`. Expect: each
/// mode answers every id (NULL, integer extremes, float with negative zero, text, blob, empty
/// text and blob, a miss) with the VDBE's rows and no VDBE instruction (`AC-NS.2.1`).
#[test]
fn point_lookups_skip_the_vdbe_in_every_sync_mode_and_answer_as_it_does() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open(&dir);
    let mut stmt = warm(&conn);

    // Hand-worked spot checks, beside the VDBE oracle.
    let (one, _) = run_point(&mut stmt, 1);
    assert_eq!(
        one,
        vec![vec![
            format!("{:?}", Value::from_i64(1)),
            format!("{:?}", Value::from_i64(7)),
            format!("{:?}", Value::from_f64(2.5)),
            format!("{:?}", Value::from_text("seven")),
            format!("{:?}", Value::Blob(vec![1, 2])),
        ]]
    );
    let (nulls, _) = run_point(&mut stmt, 2);
    assert_eq!(
        nulls,
        vec![vec![
            format!("{:?}", Value::from_i64(2)),
            format!("{:?}", Value::Null),
            format!("{:?}", Value::Null),
            format!("{:?}", Value::Null),
            format!("{:?}", Value::Null),
        ]]
    );
    assert!(run_point(&mut stmt, 9).0.is_empty(), "id 9 is a miss");

    assert_fast_and_exact(&conn, &mut stmt);

    conn.set_versioned_deferred_sync(true);
    let mut stmt = warm(&conn);
    assert_fast_and_exact(&conn, &mut stmt);
    conn.set_versioned_deferred_sync(false);

    conn.set_sync_mode(SyncMode::Off);
    let mut stmt = warm(&conn);
    assert_fast_and_exact(&conn, &mut stmt);
}

/// Do: under deferred group commit, write a row on this connection and on another, unsynced,
/// then look both up. Expect: the fast path reads both, as the VDBE does, with no VDBE
/// instruction: a deferred commit is published when it returns (`AC-NS.2.1`).
#[test]
fn deferred_point_lookups_read_their_own_and_other_connections_unsynced_commits() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open(&dir);
    let other = connect(&db);
    conn.set_versioned_deferred_sync(true);
    other.set_versioned_deferred_sync(true);
    let mut stmt = warm(&conn);

    conn.execute("INSERT INTO t VALUES (20, 20, 20.5, 'mine', x'20')")
        .unwrap();
    other
        .execute("INSERT INTO t VALUES (21, 21, 21.5, 'theirs', x'21')")
        .unwrap();
    conn.execute("UPDATE t SET s = 'changed' WHERE id = 1")
        .unwrap();
    other.execute("DELETE FROM t WHERE id = 5").unwrap();

    for (id, s) in [
        (20, Some("mine")),
        (21, Some("theirs")),
        (1, Some("changed")),
        (5, None),
    ] {
        let want = vdbe_point(&conn, id);
        let (got, executed) = run_point(&mut stmt, id);
        assert_eq!(got, want, "id {id} answers as the VDBE does");
        assert_eq!(executed, 0, "id {id} ran no VDBE instruction");
        match s {
            Some(s) => assert_eq!(got[0][3], format!("{:?}", Value::from_text(s))),
            None => assert!(got.is_empty(), "id {id} was deleted"),
        }
    }
}

/// Each step's outcome until the run ends: rows as their values' `Debug` text, then how it ended.
fn outcomes(stmt: &mut Statement) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => {
                let row = stmt.row().unwrap();
                let values: Vec<String> = row.get_values().map(|v| format!("{v:?}")).collect();
                seen.push(format!("Row({})", values.join(",")));
            }
            Ok(StepResult::IO) => stmt._io().step().unwrap(),
            Ok(other) => {
                seen.push(format!("{other:?}"));
                return seen;
            }
            Err(LimboError::Interrupt) => {
                seen.push("Err(Interrupt)".into());
                return seen;
            }
            Err(err) => panic!("unexpected error {err:?}"),
        }
    }
}

/// Looks row 1 up: the counter its `s` names (`v<n>`), checked against its `i`, and the VDBE
/// instructions the run executed.
fn read_pair(stmt: &mut Statement) -> (i64, u64) {
    bind_id(stmt, 1);
    let before = stmt.metrics().insn_executed;
    let mut seen = None;
    loop {
        match stmt.step().unwrap() {
            StepResult::Row => {
                let row = stmt.row().unwrap();
                let s = row.get_value(3).to_text().unwrap().to_owned();
                let n: i64 = s.strip_prefix('v').unwrap().parse().unwrap();
                assert_eq!(
                    format!("{:?}", row.get_value(1)),
                    format!("{:?}", Value::from_i64(n)),
                    "one commit's pair"
                );
                seen = Some(n);
            }
            StepResult::Done => break,
            StepResult::IO => stmt._io().step().unwrap(),
            other => panic!("unexpected step {other:?}"),
        }
    }
    (
        seen.expect("row 1 is there"),
        stmt.metrics().insn_executed - before,
    )
}

/// Do: a deferred writer keeps changing one row's two columns together while a deferred reader
/// looks the row up on the fast path. Expect: every read sees one commit's pair (`s` names `i`),
/// never a commit older than the read before it, and the read after the writer stops sees its
/// last commit (`AC-NS.2.1`).
#[test]
fn deferred_point_lookups_see_whole_commits_beside_a_writer() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open(&dir);
    conn.execute("UPDATE t SET i = 0, s = 'v0' WHERE id = 1")
        .unwrap();
    conn.set_versioned_deferred_sync(true);
    let mut stmt = warm(&conn);
    let commits = 300i64;
    let start = Arc::new(Barrier::new(2));
    let writer = {
        let start = start.clone();
        std::thread::spawn(move || {
            let w = connect(&db);
            w.set_versioned_deferred_sync(true);
            start.wait();
            for _ in 0..commits {
                w.execute("UPDATE t SET i = i + 1, s = 'v' || (i + 1) WHERE id = 1")
                    .unwrap();
            }
        })
    };
    start.wait();
    let mut last = 0;
    while !writer.is_finished() {
        let (n, _) = read_pair(&mut stmt);
        assert!(n >= last, "read {n} after {last}");
        last = n;
    }
    writer.join().unwrap();
    let (n, executed) = read_pair(&mut stmt);
    assert_eq!(n, commits, "the read after the writer sees its last commit");
    assert_eq!(executed, 0, "that read ran no VDBE instruction");
}

/// Do: point lookups with a connection query timeout, with a run's timeout override, and with a
/// run whose deadline is already reached. Expect: a deadline not yet reached lets the fast path
/// answer with the VDBE's rows and no VDBE instruction; a reached one ends the lookup exactly as
/// the VDBE ends it.
#[test]
fn point_lookups_under_a_query_timeout_skip_the_vdbe_until_the_deadline_passes() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open(&dir);

    conn.set_query_timeout(Duration::from_secs(3600));
    let mut stmt = warm(&conn);
    assert_fast_and_exact(&conn, &mut stmt);
    conn.set_query_timeout(Duration::ZERO);

    let mut stmt = warm(&conn);
    for id in IDS {
        let want = vdbe_point(&conn, id);
        for timeout in [Some(Duration::from_secs(3600)), None] {
            let (got, executed) = run_point_timed(&mut stmt, id, timeout);
            assert_eq!(got, want, "id {id}, {timeout:?}: answers as the VDBE does");
            assert_eq!(executed, 0, "id {id}, {timeout:?}: ran no VDBE instruction");
        }
    }

    for id in IDS {
        conn.execute("BEGIN").unwrap();
        let mut oracle = conn.prepare(POINT).unwrap();
        bind_id(&mut oracle, id);
        oracle.set_query_timeout_override(Some(Some(Duration::ZERO)));
        let want = outcomes(&mut oracle);
        drop(oracle);
        if !conn.get_auto_commit() {
            conn.execute("ROLLBACK").unwrap();
        }

        bind_id(&mut stmt, id);
        stmt.set_query_timeout_override(Some(Some(Duration::ZERO)));
        assert_eq!(
            outcomes(&mut stmt),
            want,
            "id {id}: a reached deadline ends the lookup as it ends the VDBE's"
        );
    }
}

/// Do: warm point lookups at `FULL`, deferred and under a query timeout, reading each value
/// borrowed from the row: each key again right after itself, then a cycle over the rows without
/// a NULL (a NULL value frees the text or blob buffer its register held, so the next longer
/// value there is allocated again, by the VDBE as by the fast path). Expect: no heap allocation
/// once warm (`AC-NS.2.1`).
#[test]
fn warm_point_lookups_allocate_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open(&dir);

    type Enter = fn(&Arc<Connection>);
    let modes: [(&str, Enter); 3] = [
        ("full", |_| {}),
        ("deferred", |c| c.set_versioned_deferred_sync(true)),
        ("timeout", |c| {
            c.set_versioned_deferred_sync(false);
            c.set_query_timeout(Duration::from_secs(3600));
        }),
    ];
    let repeated = IDS.iter().flat_map(|&id| [(id, false), (id, true)]);
    let no_nulls = [1i64, 3, 4, 5, 9];
    let cycle = no_nulls
        .iter()
        .map(|&id| (id, false))
        .chain(no_nulls.iter().map(|&id| (id, true)));
    let schedule: Vec<(i64, bool)> = repeated.chain(cycle).collect();
    for (mode, enter) in modes {
        enter(&conn);
        let mut stmt = warm(&conn);
        for (id, measured) in schedule.iter().copied() {
            if !measured {
                let _ = run_point(&mut stmt, id);
                continue;
            }
            let mut columns = 0usize;
            let mut executed = 0u64;
            let allocated = allocations_in(|| {
                bind_id(&mut stmt, id);
                let before = stmt.metrics().insn_executed;
                loop {
                    match stmt.step().unwrap() {
                        StepResult::Row => {
                            let row = stmt.row().unwrap();
                            for i in 0..row.len() {
                                let _ = row.get_value(i);
                                columns += 1;
                            }
                        }
                        StepResult::Done => break,
                        other => panic!("{mode}: unexpected step {other:?}"),
                    }
                }
                executed = stmt.metrics().insn_executed - before;
            });
            assert_eq!(executed, 0, "{mode}: id {id} ran no VDBE instruction");
            assert_eq!(
                columns,
                if id == 9 { 0 } else { 5 },
                "{mode}: id {id} read its row"
            );
            assert_eq!(allocated, 0, "{mode}: id {id} allocated once warm");
        }
    }
}

/// Do: commit from writers at `FULL` and deferred while a reader samples
/// `Storage::latest_published` then `Storage::newest`; each writer reads `latest_published` once
/// its commit is acknowledged (at `FULL` when it returns, deferred once `sync_through` covers it).
/// Expect: `latest_published` never goes back, never passes the `newest` read after it, covers
/// every acknowledged commit, and meets `newest` once the writers stop.
#[test]
fn latest_published_follows_newest_across_concurrent_commits() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open(&dir);
    let storage = conn.versioned_storage().expect("versioned storage");
    let writers = 4usize;
    let per_writer = 200i64;
    let start = Arc::new(Barrier::new(writers + 1));
    let done = Arc::new(AtomicBool::new(false));

    let handles: Vec<_> = (0..writers)
        .map(|w| {
            let db = db.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                let c = connect(&db);
                let deferred = w % 2 == 1;
                c.set_versioned_deferred_sync(deferred);
                let storage = c.versioned_storage().unwrap();
                start.wait();
                let base = 1000 + i64::try_from(w).unwrap() * per_writer;
                for k in 0..per_writer {
                    c.execute(format!(
                        "INSERT INTO t VALUES ({}, {k}, 0.5, 'w', x'00')",
                        base + k
                    ))
                    .unwrap();
                    let mine = c.last_versioned_commit_ts();
                    if deferred {
                        storage.sync_through(mine).unwrap();
                    }
                    let published = storage.latest_published();
                    assert!(
                        published >= mine,
                        "acknowledged commit {mine} is published, saw {published}"
                    );
                }
            })
        })
        .collect();

    let reader = {
        let storage = storage.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            start.wait();
            let mut last = storage.latest_published();
            loop {
                let stop = done.load(Ordering::Acquire);
                let published = storage.latest_published();
                let newest = storage.newest();
                assert!(
                    published >= last,
                    "latest_published went back: {published} < {last}"
                );
                assert!(
                    published <= newest,
                    "latest_published {published} passed the newest read after it {newest}"
                );
                last = published;
                if stop {
                    break;
                }
            }
        })
    };

    for h in handles {
        h.join().unwrap();
    }
    done.store(true, Ordering::Release);
    reader.join().unwrap();

    let newest = storage.newest();
    assert_eq!(storage.latest_published(), newest, "quiet: the two meet");
    let total = i64::try_from(writers).unwrap() * per_writer;
    let mut count = conn
        .prepare("SELECT count(*) FROM t WHERE id >= 1000")
        .unwrap();
    assert_eq!(
        count.run_collect_rows().unwrap(),
        vec![vec![Value::from_i64(total)]]
    );
}
