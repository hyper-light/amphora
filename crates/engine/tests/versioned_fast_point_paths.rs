//! Rowid point lookups on versioned storage run without the VDBE (`AC-NS.2.1`, `T-NS.2.6`)
//! under deferred group commit, `synchronous = OFF` and a query timeout as they do at `FULL`:
//! the same rows as the VDBE, nothing allocated once warm, and every commit the connection
//! made or saw published read. `Storage::latest_published` follows `Storage::newest` without
//! the publish gate. `Statement::try_stream_point_fast` hands the row's values borrowed, with
//! nothing allocated even across NULLs, in the SQLite and PostgreSQL dialects alike, and a
//! SERIALIZABLE lookup whose snapshot is not safe keeps the VDBE and its read tracking.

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

use amphora_engine::storage::versioned::switch::Level;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, Numeric, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, Statement, StepResult, SyncMode, Value, ValueRef,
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

/// Do: a deferred writer updates row 1 and deletes row 5, both undurable; a connection at
/// `synchronous = OFF` looks them up on the fast path (stepped, then streamed), with no VDBE
/// instruction, and sees both changes; then a `FULL` connection looks them up. Expect: the `FULL`
/// read sees what the `OFF` read showed (the new value, the deletion), never the older durable
/// rows: an answer at `OFF` is externally visible, so a later `FULL` read on any connection
/// waits for what it showed (`AC-NS.2.1`, linearizability across connections).
#[test]
fn off_point_lookups_mark_what_they_show_so_a_later_full_read_sees_it() {
    for streamed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn) = open(&dir);
        let storage = conn.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        let r_off = connect(&db);
        r_off.set_sync_mode(SyncMode::Off);
        let mut off = warm(&r_off);
        let r_full = connect(&db);
        let mut full = warm(&r_full);

        let w = connect(&db);
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET s = 'new' WHERE id = 1").unwrap();
        w.execute("DELETE FROM t WHERE id = 5").unwrap();
        let ts = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts,
            "streamed {streamed}: non-vacuity: the deferred commits start undurable"
        );

        let (one, five) = if streamed {
            off.reset().unwrap();
            let one = stream_point(&mut off, 1).expect("row 1 streamed");
            off.reset().unwrap();
            let five = stream_point(&mut off, 5).expect("row 5 streamed");
            (one, five)
        } else {
            let (one, one_executed) = run_point(&mut off, 1);
            let (five, five_executed) = run_point(&mut off, 5);
            assert_eq!(
                (one_executed, five_executed),
                (0, 0),
                "the OFF reads ran no VDBE instruction"
            );
            (one, five)
        };
        assert_eq!(
            one[0][3],
            format!("{:?}", Value::from_text("new")),
            "streamed {streamed}: the OFF read sees the update"
        );
        assert!(
            five.is_empty(),
            "streamed {streamed}: the OFF read sees the deletion"
        );
        assert!(
            storage.durable_published() < ts,
            "streamed {streamed}: non-vacuity: the OFF reads made nothing durable"
        );

        let (one, _) = run_point(&mut full, 1);
        assert_eq!(
            one[0][3],
            format!("{:?}", Value::from_text("new")),
            "streamed {streamed}: the FULL read after the OFF one sees the update"
        );
        let (five, _) = run_point(&mut full, 5);
        assert!(
            five.is_empty(),
            "streamed {streamed}: the FULL read after the OFF one sees the deletion: {five:?}"
        );
    }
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

/// The dialects a lookup is checked in.
#[derive(Clone, Copy, Debug)]
enum Dialect {
    Sqlite,
    Postgres,
}

const DIALECTS: [Dialect; 2] = [Dialect::Sqlite, Dialect::Postgres];

/// [`ROWS`] in PostgreSQL's syntax.
const PG_ROWS: &str = "INSERT INTO t VALUES \
    (1, 7, 2.5, 'seven', '\\x0102'), \
    (2, NULL, NULL, NULL, NULL), \
    (3, -9223372036854775807 - 1, -0.0, '', '\\x'), \
    (4, 9223372036854775807, 1e308, 'four', '\\xff'), \
    (5, 0, -1.25, 'five', '\\x00')";

impl Dialect {
    /// [`POINT`] in the dialect.
    fn point(self) -> &'static str {
        match self {
            Dialect::Sqlite => POINT,
            Dialect::Postgres => "SELECT id, i, r, s, b FROM t WHERE id = $1",
        }
    }

    /// The database [`open`] makes, in the dialect.
    fn open(self, dir: &tempfile::TempDir) -> (Arc<Database>, Arc<Connection>) {
        match self {
            Dialect::Sqlite => open(dir),
            Dialect::Postgres => {
                let path = dir.path().join("point-pg.db");
                let io = Arc::new(PlatformIO::new().unwrap());
                let db = Database::open(
                    io,
                    path.to_str().unwrap(),
                    OpenOptions::new(Arc::new(PostgresDialect::new()))
                        .db_opts(DatabaseOpts::new().with_without_rowid(true)),
                )
                .unwrap();
                let conn = connect(&db);
                conn.execute(
                    "CREATE TABLE t (id int8 PRIMARY KEY, i int8, r float8, s text, b bytea)",
                )
                .unwrap();
                conn.execute(PG_ROWS).unwrap();
                (db, conn)
            }
        }
    }
}

/// How a connection syncs and times its statements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Full,
    Deferred,
    Off,
    Timeout,
}

const MODES: [Mode; 4] = [Mode::Full, Mode::Deferred, Mode::Off, Mode::Timeout];

impl Mode {
    /// Puts `conn` in this mode (statements prepared before must be prepared again).
    fn enter(self, conn: &Arc<Connection>) {
        conn.set_sync_mode(if self == Mode::Off {
            SyncMode::Off
        } else {
            SyncMode::Full
        });
        conn.set_versioned_deferred_sync(self == Mode::Deferred);
        conn.set_query_timeout(if self == Mode::Timeout {
            Duration::from_secs(3600)
        } else {
            Duration::ZERO
        });
    }
}

/// What the VDBE answers for `sql` at `id`, inside an explicit transaction the fast path never
/// serves, each value as its `Debug` text.
fn vdbe_rows(conn: &Arc<Connection>, sql: &str, id: i64) -> Vec<Vec<String>> {
    conn.execute("BEGIN").unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    let (rows, executed) = run_point(&mut stmt, id);
    assert!(executed > 0, "the oracle ran on the VDBE");
    drop(stmt);
    conn.execute("ROLLBACK").unwrap();
    rows
}

/// What `try_stream_point_fast` answers for `id` bound without a reset: `None` when it does not
/// serve the run, else its row (none for a miss), each value as its `Debug` text.
fn stream_point(stmt: &mut Statement, id: i64) -> Option<Vec<Vec<String>>> {
    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
        .unwrap();
    let before = stmt.metrics().insn_executed;
    let mut row = Vec::new();
    let served = stmt
        .try_stream_point_fast(|index, value| {
            assert_eq!(index, row.len(), "columns come in result order");
            row.push(format!("{:?}", value.to_owned().unwrap()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        stmt.metrics().insn_executed - before,
        0,
        "a stream runs no VDBE instruction"
    );
    served.map(|found| {
        if found {
            vec![row]
        } else {
            assert!(row.is_empty(), "a miss hands no value");
            Vec::new()
        }
    })
}

/// Prepares the dialect's lookup and runs it once on the VDBE, which caches the schema the fast
/// path checks.
fn warm_in(conn: &Arc<Connection>, dialect: Dialect) -> Statement {
    let mut stmt = conn.prepare(dialect.point()).unwrap();
    let _ = run_point(&mut stmt, 1);
    stmt.reset().unwrap();
    stmt
}

/// Do: stream every id (NULLs, integer extremes, negative zero, empty text and blob, a miss) in
/// both dialects and every mode, then run each on the step path. Expect: the stream serves every
/// run with no VDBE instruction and hands, column by column, the VDBE's row; the step path after
/// it answers the same (`AC-NS.2.1`).
#[test]
fn streamed_point_lookups_answer_as_the_vdbe_in_both_dialects_and_every_mode() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        for mode in MODES {
            mode.enter(&conn);
            let mut stmt = warm_in(&conn, dialect);
            for id in IDS {
                let want = vdbe_rows(&conn, dialect.point(), id);
                stmt.reset().unwrap();
                let got = stream_point(&mut stmt, id)
                    .unwrap_or_else(|| panic!("{dialect:?} {mode:?}: id {id} streamed"));
                assert_eq!(
                    got, want,
                    "{dialect:?} {mode:?}: id {id} streams the VDBE's row"
                );
                let (stepped, executed) = run_point(&mut stmt, id);
                assert_eq!(
                    stepped, want,
                    "{dialect:?} {mode:?}: id {id} steps the VDBE's row"
                );
                assert_eq!(executed, 0, "{dialect:?} {mode:?}: id {id} stepped fast");
            }
        }
    }
}

/// Do: warm, then stream ids in turn so a row of NULLs comes between rows of text, blob, integer
/// and float values and a miss, in both dialects and every mode. Expect: no heap allocation on
/// any run, the NULL row included (`AC-NS.2.1`).
#[test]
fn streamed_point_lookups_allocate_nothing_across_nulls_values_and_misses() {
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        for mode in MODES {
            mode.enter(&conn);
            let mut stmt = warm_in(&conn, dialect);
            for id in IDS {
                assert!(
                    stream_point(&mut stmt, id).is_some(),
                    "{dialect:?} {mode:?}: warm {id}"
                );
            }
            let order = [2i64, 1, 2, 3, 9, 2, 4, 5, 2, 9, 1];
            for id in order {
                let mut columns = 0usize;
                let mut touched = 0usize;
                let mut served = None;
                let allocated = allocations_in(|| {
                    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
                        .unwrap();
                    served = stmt
                        .try_stream_point_fast(|_, value| {
                            columns += 1;
                            touched += match value {
                                ValueRef::Null => 0,
                                ValueRef::Numeric(Numeric::Integer(_)) => 8,
                                ValueRef::Numeric(Numeric::Float(_)) => 8,
                                ValueRef::Text(text) => text.as_str().len(),
                                ValueRef::Blob(blob) => blob.len(),
                            };
                            Ok(())
                        })
                        .unwrap();
                });
                assert_eq!(
                    served,
                    Some(id != 9),
                    "{dialect:?} {mode:?}: id {id} served"
                );
                assert_eq!(
                    columns,
                    if id == 9 { 0 } else { 5 },
                    "{dialect:?} {mode:?}: id {id} handed its row"
                );
                if id == 2 {
                    assert_eq!(
                        touched, 8,
                        "{dialect:?} {mode:?}: row 2 is its id and NULLs"
                    );
                }
                assert_eq!(
                    allocated, 0,
                    "{dialect:?} {mode:?}: id {id} allocated nothing"
                );
            }
        }
    }
}

/// Do: under SERIALIZABLE in both dialects and every mode, look ids up quiet; then while another
/// connection's read-write transaction is open, first with no commit since it began, then with a
/// third connection's commit after it; then after it commits. Expect: quiet, beside a writer as
/// new as the lookup's snapshot (whose conflicts out can only be to commits the snapshot doesn't
/// see), and after, the fast path answers with no VDBE instruction and reads every commit; while
/// the open writer is older than the snapshot, the snapshot is not safe (Ports & Grittner §4.3),
/// so the stream declines and the step runs the VDBE, with its read tracking, answering the
/// VDBE's rows without the uncommitted change (`AC-NS.2.1`).
#[test]
fn serializable_point_lookups_keep_the_vdbe_and_its_tracking_while_a_snapshot_is_unsafe() {
    for dialect in DIALECTS {
        for mode in MODES {
            let dir = tempfile::tempdir().unwrap();
            let (db, conn) = dialect.open(&dir);
            let other = connect(&db);
            mode.enter(&conn);
            mode.enter(&other);
            conn.set_isolation(Level::Serializable);
            let mut stmt = warm_in(&conn, dialect);

            let (_, executed) = run_point(&mut stmt, 5);
            assert_eq!(
                executed, 0,
                "{dialect:?} {mode:?}: quiet, the lookup is fast"
            );

            other.execute("BEGIN").unwrap();
            other
                .execute("UPDATE t SET s = 'changed' WHERE id = 5")
                .unwrap();
            let (five, executed) = run_point(&mut stmt, 5);
            assert_eq!(
                executed, 0,
                "{dialect:?} {mode:?}: beside a writer as new as the snapshot, the lookup is fast"
            );
            assert_eq!(five, vdbe_rows(&conn, dialect.point(), 5));

            let third = connect(&db);
            mode.enter(&third);
            third
                .execute("INSERT INTO t VALUES (7, 7, 7.5, 'seven', NULL)")
                .unwrap();
            for id in IDS {
                let want = vdbe_rows(&conn, dialect.point(), id);
                stmt.reset().unwrap();
                assert_eq!(
                    stream_point(&mut stmt, id),
                    None,
                    "{dialect:?} {mode:?}: id {id} is not streamed on an unsafe snapshot"
                );
                let (got, executed) = run_point(&mut stmt, id);
                assert!(
                    executed > 0,
                    "{dialect:?} {mode:?}: id {id} ran on the VDBE, its reads tracked"
                );
                assert_eq!(
                    got, want,
                    "{dialect:?} {mode:?}: id {id} answers the VDBE's row"
                );
            }
            let (five, _) = run_point(&mut stmt, 5);
            assert_eq!(
                five[0][3],
                format!("{:?}", Value::from_text("five")),
                "{dialect:?} {mode:?}: the uncommitted change is not read"
            );
            other.execute("COMMIT").unwrap();

            let (five, executed) = run_point(&mut stmt, 5);
            assert_eq!(
                executed, 0,
                "{dialect:?} {mode:?}: quiet again, the lookup is fast"
            );
            assert_eq!(
                five[0][3],
                format!("{:?}", Value::from_text("changed")),
                "{dialect:?} {mode:?}: the commit is read"
            );
            stmt.reset().unwrap();
            assert_eq!(
                stream_point(&mut stmt, 5),
                Some(five),
                "{dialect:?} {mode:?}: the stream reads it too"
            );
        }
    }
}

/// Do: stream a row with a visitor that refuses its second column, stream again unreset, then
/// reset and stream. Expect: the refusal is the run's error as the visitor gave it, with no
/// column after it handed; the failed run is not streamed again before a reset; after the reset
/// the stream hands the VDBE's row whole (`AC-NS.2.1`).
#[test]
fn a_visitor_refusal_fails_the_stream_until_a_reset() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open(&dir);
    let mut stmt = warm_in(&conn, Dialect::Sqlite);
    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(1))
        .unwrap();
    let mut handed = 0usize;
    let refused = stmt.try_stream_point_fast(|index, _| {
        handed += 1;
        if index == 1 {
            Err(LimboError::Interrupt)
        } else {
            Ok(())
        }
    });
    assert!(
        matches!(refused, Err(LimboError::Interrupt)),
        "the visitor's error: {refused:?}"
    );
    assert_eq!(handed, 2, "no column after the refusal is handed");
    assert_eq!(
        stream_point(&mut stmt, 1),
        None,
        "a failed run is not streamed again before a reset"
    );
    stmt.reset().unwrap();
    assert_eq!(stream_point(&mut stmt, 1), Some(vdbe_rows(&conn, POINT, 1)));
}

/// Do: add a column with a default, write a row with its own value, then stream rows through a
/// lookup naming its columns out of record order (a REAL column holding an integral value among
/// them). Expect: rows written before the column hand its default, the newer row its own value,
/// a REAL stored as an integer hands a float, each row the VDBE's, with no VDBE instruction
/// (`AC-NS.2.1`).
#[test]
fn streamed_lookups_hand_added_column_defaults_and_columns_out_of_record_order() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open(&dir);
    conn.execute("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'def'")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (6, 6, 6.0, 'six', x'06', 'own')")
        .unwrap();
    let sql = "SELECT extra, s, id, r FROM t WHERE id = ?";
    let mut stmt = conn.prepare(sql).unwrap();
    let _ = run_point(&mut stmt, 1);
    for id in [1i64, 2, 6, 9] {
        let want = vdbe_rows(&conn, sql, id);
        stmt.reset().unwrap();
        assert_eq!(stream_point(&mut stmt, id), Some(want), "id {id}");
    }
    stmt.reset().unwrap();
    assert_eq!(
        stream_point(&mut stmt, 6),
        Some(vec![vec![
            format!("{:?}", Value::from_text("own")),
            format!("{:?}", Value::from_text("six")),
            format!("{:?}", Value::from_i64(6)),
            format!("{:?}", Value::from_f64(6.0)),
        ]])
    );
    stmt.reset().unwrap();
    assert_eq!(
        stream_point(&mut stmt, 1).unwrap()[0][0],
        format!("{:?}", Value::from_text("def"))
    );
}

/// AC-MB.1.2: prepare statements of growing size and read the bytes each holds for its cache's
/// charge. Do: prepare a point
/// lookup carrying a text literal of 1 byte and of `n` bytes, and select lists of 1 and of `k`
/// columns. Expect: a nonzero footprint at least the statement's own SQL text, growing by at
/// least twice the literal's added bytes (the SQL text and the constant the plan loads each hold
/// them) and by more than the added columns' result registers, and grown by a run that reads a
/// row holding a text and a blob into its registers or point-lookup buffers.
#[test]
fn statement_footprints_count_what_the_statement_holds() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open(&dir);
    let with_literal = |n: usize| {
        let sql = format!("SELECT id, '{}' FROM t WHERE id = ?", "x".repeat(n));
        let stmt = conn.prepare(&sql).unwrap();
        (stmt.memory_footprint_bytes(), sql.len())
    };
    let (small, small_sql) = with_literal(1);
    assert!(small >= small_sql, "{small} below its SQL text {small_sql}");
    let n = 64 * 1024;
    let (big, _) = with_literal(n);
    assert!(
        big - small >= 2 * (n - 1),
        "a literal {} bytes longer grew the footprint {} bytes",
        n - 1,
        big - small
    );

    let columns = |k: usize| {
        let list = vec!["i"; k].join(", ");
        conn.prepare(format!("SELECT {list} FROM t WHERE id = ?"))
            .unwrap()
            .memory_footprint_bytes()
    };
    let (one, many) = (columns(1), columns(256));
    assert!(
        many > one + 255 * std::mem::size_of::<Value>(),
        "255 more columns grew the footprint from {one} to {many}"
    );

    let mut stmt = conn.prepare(POINT).unwrap();
    let before = stmt.memory_footprint_bytes();
    bind_id(&mut stmt, 4);
    let rows = run_bound(&mut stmt).0;
    assert_eq!(rows.len(), 1);
    let after = stmt.memory_footprint_bytes();
    assert!(
        after > before,
        "a run holding row 4 left {before} at {after}"
    );
    // Warm the fast path so `fast_rowid_cache` and `fast_point_row` are populated, then reset:
    // the retained fast-path buffers and recycled cursor state must still be counted post-reset.
    stmt.reset().unwrap();
    let _ = stream_point(&mut stmt, 4).unwrap();
    stmt.reset().unwrap();
    let after_reset = stmt.memory_footprint_bytes();
    assert!(
        after_reset > before,
        "post-reset retained buffers fell from {after_reset} back to {before}"
    );

    // Bound parameters owned by `ProgramState::parameters` must be reflected in the footprint.
    let mut param_stmt = conn.prepare("SELECT ?").unwrap();
    let base_param = param_stmt.memory_footprint_bytes();
    let payload = "p".repeat(16 * 1024);
    param_stmt
        .bind_at(NonZeroUsize::new(1).unwrap(), Value::build_text(payload))
        .unwrap();
    let with_param = param_stmt.memory_footprint_bytes();
    assert!(
        with_param >= base_param + 16 * 1024,
        "16 KiB bound parameter grew footprint from {base_param} to {with_param}"
    );
    param_stmt.clear_bindings();
    let after_clear = param_stmt.memory_footprint_bytes();
    assert!(
        after_clear < with_param,
        "clearing 16 KiB parameter left footprint at {after_clear} (was {with_param})"
    );
}

/// A key-domain table in each dialect whose lookups by the unique integer key the fast path
/// must serve: PostgreSQL's pgbench_accounts with its key added by ALTER TABLE, and a SQLite
/// STRICT table with an INTEGER NOT NULL column under CREATE UNIQUE INDEX.
fn unique_int_keyed(dir: &tempfile::TempDir, dialect: Dialect) -> (Arc<Database>, Arc<Connection>) {
    let path = dir.path().join("unique-int.db");
    let io = Arc::new(PlatformIO::new().unwrap());
    let opts = match dialect {
        Dialect::Sqlite => OpenOptions::new(Arc::new(SqliteDialect)),
        Dialect::Postgres => OpenOptions::new(Arc::new(PostgresDialect::new())),
    };
    let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
    let conn = connect(&db);
    match dialect {
        Dialect::Postgres => {
            conn.execute(
                "CREATE TABLE pgbench_accounts(aid int4 NOT NULL, bid int4, abalance int4, filler char(84))",
            )
            .unwrap();
            // The PostgreSQL front end lowers `ALTER TABLE pgbench_accounts ADD PRIMARY KEY (aid)`
            // to this unique index (crates/pg-analysis/src/utility.rs, ChooseIndexName's `_pkey`).
            conn.execute(
                "CREATE UNIQUE INDEX \"pgbench_accounts_pkey\" ON \"pgbench_accounts\"(\"aid\")",
            )
            .unwrap();
        }
        Dialect::Sqlite => {
            conn.execute(
                "CREATE TABLE pgbench_accounts(id INTEGER PRIMARY KEY, aid INTEGER NOT NULL, bid INTEGER, abalance INTEGER, filler TEXT) STRICT",
            )
            .unwrap();
            conn.execute("CREATE UNIQUE INDEX pgbench_accounts_aid ON pgbench_accounts(aid)")
                .unwrap();
        }
    }
    for (n, aid) in [i64::from(i32::MIN), -1, 0, 1, i64::from(i32::MAX)]
        .into_iter()
        .enumerate()
    {
        let sql = match dialect {
            Dialect::Postgres => {
                format!("INSERT INTO pgbench_accounts VALUES ({aid}, 1, {n}, '')")
            }
            Dialect::Sqlite => format!(
                "INSERT INTO pgbench_accounts VALUES ({}, {aid}, 1, {n}, '')",
                n + 100
            ),
        };
        conn.execute(sql).unwrap();
    }
    (db, conn)
}

/// W2-1 (AC-NS.2.1, T-NS.2.6): look pgbench_accounts up by `aid` in both dialects, at the key
/// domain's edges and a miss. Expect: each lookup runs no VDBE instruction on the step path and
/// streamed, answers as the VDBE does, and allocates nothing once warm.
#[test]
fn unique_int_key_lookups_skip_the_vdbe_in_both_dialects() {
    let point = |dialect: Dialect| match dialect {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = unique_int_keyed(&dir, dialect);
        let mut stmt = conn.prepare(point(dialect)).unwrap();
        let _ = run_point(&mut stmt, 0);
        for aid in [i64::from(i32::MIN), -1, 0, 1, i64::from(i32::MAX), 7] {
            let want = vdbe_rows(&conn, point(dialect), aid);
            let (got, executed) = run_point(&mut stmt, aid);
            assert_eq!(got, want, "{dialect:?}: aid {aid} answers as the VDBE");
            assert_eq!(
                executed, 0,
                "{dialect:?}: aid {aid} ran no VDBE instruction"
            );
            stmt.reset().unwrap();
            let streamed = stream_point(&mut stmt, aid)
                .unwrap_or_else(|| panic!("{dialect:?}: aid {aid} streamed"));
            assert_eq!(
                streamed, want,
                "{dialect:?}: aid {aid} streams the VDBE's row"
            );
            stmt.reset().unwrap();
        }
        for aid in [-1, 0, 1, 7] {
            let _ = run_point(&mut stmt, aid);
            let allocated = allocations_in(|| {
                bind_id(&mut stmt, aid);
                loop {
                    match stmt.step().unwrap() {
                        StepResult::Row => {
                            let row = stmt.row().unwrap();
                            for i in 0..row.len() {
                                let _ = row.get_value(i);
                            }
                        }
                        StepResult::Done => break,
                        other => panic!("{dialect:?}: unexpected step {other:?}"),
                    }
                }
            });
            assert_eq!(
                allocated, 0,
                "{dialect:?}: warm lookup of aid {aid} allocated"
            );
        }
    }
}

/// W2-1 (AC-NS.2.1): duplicate-key enforcement (`23505` / UNIQUE constraint), non-key and key
/// `UPDATE`, `DELETE`, `ORDER BY` / `BETWEEN` range scans, multi-column selection, non-integer
/// bind fallbacks, and burst streaming (`try_stream_point_fast_in_burst`) over `UniqueIntBe8`
/// indexes in both dialects.
fn check_unique_int_be8_dml_ranges_and_burst() {
    let point = |dialect: Dialect| match dialect {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    let pair = |dialect: Dialect| match dialect {
        Dialect::Postgres => "SELECT aid, abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT aid, abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = unique_int_keyed(&dir, dialect);

        // 1. Duplicate key insert must be refused with a UNIQUE constraint error.
        let dup_sql = match dialect {
            Dialect::Postgres => "INSERT INTO pgbench_accounts VALUES (0, 1, 99, '')",
            Dialect::Sqlite => "INSERT INTO pgbench_accounts VALUES (999, 0, 1, 99, '')",
        };
        let dup_err = conn.execute(dup_sql).unwrap_err();
        assert!(
            matches!(dup_err, LimboError::Constraint(_)),
            "{dialect:?}: expected Constraint error on duplicate aid, got {dup_err:?}"
        );

        let mut stmt = conn.prepare(point(dialect)).unwrap();
        let _ = run_point(&mut stmt, 0);

        // 2. Non-key UPDATE: fast lookup and burst stream both see the updated row.
        conn.execute("UPDATE pgbench_accounts SET abalance = 999 WHERE aid = 1")
            .unwrap();
        let (got, executed) = run_point(&mut stmt, 1);
        assert_eq!(executed, 0, "{dialect:?}: post-UPDATE lookup skips VDBE");
        assert_eq!(got, vdbe_rows(&conn, point(dialect), 1));
        assert_eq!(got, vec![vec![format!("{:?}", Value::from_i64(999))]]);

        // 3. Key-column UPDATE: old key disappears, new key resolves cleanly with 0 VDBE insns.
        conn.execute("UPDATE pgbench_accounts SET aid = 42 WHERE aid = 1")
            .unwrap();
        let (old_got, old_exec) = run_point(&mut stmt, 1);
        assert_eq!(old_exec, 0, "{dialect:?}: old key miss skips VDBE");
        assert!(old_got.is_empty(), "{dialect:?}: stale key 1 returned rows");
        let (new_got, new_exec) = run_point(&mut stmt, 42);
        assert_eq!(new_exec, 0, "{dialect:?}: moved key hit skips VDBE");
        assert_eq!(new_got, vec![vec![format!("{:?}", Value::from_i64(999))]]);

        // 4. DELETE: deleted key misses cleanly without disturbing neighbors.
        conn.execute("DELETE FROM pgbench_accounts WHERE aid = -1")
            .unwrap();
        let (del_got, del_exec) = run_point(&mut stmt, -1);
        assert_eq!(del_exec, 0, "{dialect:?}: deleted key miss skips VDBE");
        assert!(del_got.is_empty());

        // 5. Multi-column projection (`SELECT aid, abalance`) skips VDBE and matches VDBE.
        let mut pair_stmt = conn.prepare(pair(dialect)).unwrap();
        let _ = run_point(&mut pair_stmt, 0);
        let (pair_got, pair_exec) = run_point(&mut pair_stmt, 42);
        assert_eq!(pair_exec, 0, "{dialect:?}: 2-col UniqueIntBe8 skips VDBE");
        assert_eq!(pair_got, vdbe_rows(&conn, pair(dialect), 42));

        // 6. Burst streaming (`try_stream_point_fast_in_burst`) across hits and misses.
        {
            let burst = conn
                .begin_read_burst()
                .unwrap()
                .expect("clean autocommit connection begins read burst");
            for aid in [i64::from(i32::MIN), -1, 0, 1, 42, i64::from(i32::MAX)] {
                stmt.reset().unwrap();
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(aid))
                    .unwrap();
                let before = stmt.metrics().insn_executed;
                let mut row = Vec::new();
                let served = stmt
                    .try_stream_point_fast_in_burst(&burst, |i, val| {
                        assert_eq!(i, row.len());
                        row.push(format!("{:?}", val.to_owned().unwrap()));
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(stmt.metrics().insn_executed - before, 0);
                let got = match served.unwrap_or_else(|| panic!("{dialect:?}: aid {aid} burst")) {
                    true => vec![row],
                    false => Vec::new(),
                };
                assert_eq!(
                    got,
                    vdbe_rows(&conn, point(dialect), aid),
                    "{dialect:?}: burst aid {aid}"
                );
            }
            let _ = burst.finish().unwrap();
        }

        // 7. `ORDER BY aid` and `BETWEEN` range scans preserve signed 64-bit integer order.
        let ordered = conn
            .prepare("SELECT aid FROM pgbench_accounts ORDER BY aid")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            ordered,
            vec![
                vec![Value::from_i64(i64::from(i32::MIN))],
                vec![Value::from_i64(0)],
                vec![Value::from_i64(42)],
                vec![Value::from_i64(i64::from(i32::MAX))],
            ],
            "{dialect:?}: ORDER BY aid"
        );
        let ranged = conn
            .prepare("SELECT aid, abalance FROM pgbench_accounts WHERE aid BETWEEN -1 AND 42 ORDER BY aid")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            ranged,
            vec![
                vec![Value::from_i64(0), Value::from_i64(2)],
                vec![Value::from_i64(42), Value::from_i64(999)],
            ],
            "{dialect:?}: BETWEEN range scan"
        );

        // 8. Non-integer binds (`NULL`, float) fall back cleanly without misreading.
        for bad_bind in [Value::Null, Value::from_f64(0.5)] {
            stmt.reset().unwrap();
            stmt.bind_at(NonZeroUsize::new(1).unwrap(), bad_bind)
                .unwrap();
            let before = stmt.metrics().insn_executed;
            let rows = stmt.run_collect_rows().unwrap();
            assert!(rows.is_empty(), "{dialect:?}: non-matching bind");
            assert!(
                stmt.metrics().insn_executed > before,
                "{dialect:?}: non-integer bind falls back to VDBE"
            );
        }
    }
}

/// W2-1 (AC-NS.2.1, AC-T1.3.6): SERIALIZABLE 2-hop `UniqueIntBe8` lookups fall back to VDBE
/// read tracking when a snapshot is unsafe, and concurrent write-skew through the `UniqueIntBe8`
/// index is caught with `LimboError::SerializationFailure`.
fn check_unique_int_be8_ssi_conflicts() {
    let point = |dialect: Dialect| match dialect {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn) = unique_int_keyed(&dir, dialect);
        conn.set_isolation(Level::Serializable);

        let mut stmt = conn.prepare(point(dialect)).unwrap();
        let _ = run_point(&mut stmt, 0);
        let (got, executed) = run_point(&mut stmt, 0);
        assert_eq!(executed, 0, "{dialect:?}: quiet SSI 2-hop lookup is fast");
        assert_eq!(got, vec![vec![format!("{:?}", Value::from_i64(2))]]);

        // Open an uncommitted writer on aid=0 and advance the clock with a third connection so
        // `conn`'s snapshot is no longer safe-snapshot eligible.
        let writer = connect(&db);
        writer.set_isolation(Level::Serializable);
        writer.execute("BEGIN").unwrap();
        writer
            .execute("UPDATE pgbench_accounts SET abalance = 777 WHERE aid = 0")
            .unwrap();
        let third = connect(&db);
        let ins_sql = match dialect {
            Dialect::Postgres => "INSERT INTO pgbench_accounts VALUES (55, 1, 55, '')",
            Dialect::Sqlite => "INSERT INTO pgbench_accounts VALUES (555, 55, 1, 55, '')",
        };
        third.execute(ins_sql).unwrap();

        stmt.reset().unwrap();
        assert_eq!(
            stream_point(&mut stmt, 0),
            None,
            "{dialect:?}: unsafe SSI snapshot does not stream 2-hop"
        );
        let (rows_during, exec_during) = run_point(&mut stmt, 0);
        assert!(
            exec_during > 0,
            "{dialect:?}: unsafe SSI snapshot falls back to VDBE"
        );
        assert_eq!(rows_during, vec![vec![format!("{:?}", Value::from_i64(2))]]);

        writer.execute("COMMIT").unwrap();
        let (rows_after, exec_after) = run_point(&mut stmt, 0);
        assert_eq!(
            exec_after, 0,
            "{dialect:?}: quiet SSI 2-hop resumes fast path"
        );
        assert_eq!(
            rows_after,
            vec![vec![format!("{:?}", Value::from_i64(777))]]
        );

        // Classic SERIALIZABLE write skew through the UniqueIntBe8 index:
        // T1 reads aid=0 and writes aid=1; T2 reads aid=1 and writes aid=0.
        let t1 = connect(&db);
        let t2 = connect(&db);
        t1.set_isolation(Level::Serializable);
        t2.set_isolation(Level::Serializable);
        t1.execute("BEGIN").unwrap();
        t2.execute("BEGIN").unwrap();
        let _ = t1
            .prepare("SELECT abalance FROM pgbench_accounts WHERE aid = 0")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let _ = t2
            .prepare("SELECT abalance FROM pgbench_accounts WHERE aid = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        t1.execute("UPDATE pgbench_accounts SET abalance = 1001 WHERE aid = 1")
            .unwrap();
        t2.execute("UPDATE pgbench_accounts SET abalance = 1002 WHERE aid = 0")
            .unwrap();
        t1.execute("COMMIT").unwrap();
        let conflict = t2.execute("COMMIT");
        assert!(
            matches!(conflict, Err(LimboError::SerializationFailure)),
            "{dialect:?}: expected SerializationFailure on write skew, got {conflict:?}"
        );
        let _ = t2.execute("ROLLBACK");
    }
}

/// W2-1 (AC-NS.2.1): `ORDER_V2_UNIQUE_INT_BE8` survives a clean close and durable reopen from
/// disk in both dialects, and 2-hop lookups continue executing `0` VDBE instructions and `0` warm
/// allocations after reopen.
fn check_unique_int_be8_durable_reopen() {
    let point = |dialect: Dialect| match dialect {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        let dir = tempfile::tempdir().unwrap();
        {
            let (_db, conn) = unique_int_keyed(&dir, dialect);
            conn.execute("UPDATE pgbench_accounts SET abalance = 888 WHERE aid = 0")
                .unwrap();
            conn.execute("DELETE FROM pgbench_accounts WHERE aid = -1")
                .unwrap();
        }
        let path = dir.path().join("unique-int.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let opts = match dialect {
            Dialect::Sqlite => OpenOptions::new(Arc::new(SqliteDialect)),
            Dialect::Postgres => OpenOptions::new(Arc::new(PostgresDialect::new())),
        };
        let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
        let conn = connect(&db);
        let mut stmt = conn.prepare(point(dialect)).unwrap();
        let _ = run_point(&mut stmt, 0);
        for aid in [i64::from(i32::MIN), -1, 0, 1, i64::from(i32::MAX), 7] {
            let want = vdbe_rows(&conn, point(dialect), aid);
            let (got, executed) = run_point(&mut stmt, aid);
            assert_eq!(got, want, "{dialect:?}: reopened aid {aid} matches VDBE");
            assert_eq!(
                executed, 0,
                "{dialect:?}: reopened aid {aid} still skips VDBE"
            );
            stmt.reset().unwrap();
            let streamed = stream_point(&mut stmt, aid)
                .unwrap_or_else(|| panic!("{dialect:?}: reopened aid {aid} streamed"));
            assert_eq!(streamed, want, "{dialect:?}: reopened aid {aid} stream");
            stmt.reset().unwrap();
        }
        let _ = run_point(&mut stmt, 0);
        let allocated = allocations_in(|| {
            bind_id(&mut stmt, 0);
            loop {
                match stmt.step().unwrap() {
                    StepResult::Row => {
                        let row = stmt.row().unwrap();
                        let _ = row.get_value(0);
                    }
                    StepResult::Done => break,
                    other => panic!("{dialect:?}: unexpected reopened step {other:?}"),
                }
            }
        });
        assert_eq!(
            allocated, 0,
            "{dialect:?}: warm reopened lookup allocated {allocated}"
        );
    }
}

/// W2-1 (never-trade-functionality): a non-`STRICT` SQLite table with `UNIQUE` on an `INTEGER
/// NOT NULL` column must NOT use `UniqueIntBe8`, preserving SQLite 3.54.1 flexible typing for
/// TEXT and REAL values alongside integers.
fn check_non_strict_sqlite_unique_parity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flex.db");
    let io = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io,
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = connect(&db);
    conn.execute("CREATE TABLE flex (id INTEGER PRIMARY KEY, aid INTEGER NOT NULL, val TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX flex_aid ON flex(aid)")
        .unwrap();
    conn.execute("INSERT INTO flex VALUES (1, 'abc', 'text-row')")
        .unwrap();
    conn.execute("INSERT INTO flex VALUES (2, 3.5, 'real-row')")
        .unwrap();
    conn.execute("INSERT INTO flex VALUES (3, 42, 'int-row')")
        .unwrap();
    conn.execute("INSERT INTO flex VALUES (4, -7, 'neg-row')")
        .unwrap();

    let mut stmt = conn.prepare("SELECT val FROM flex WHERE aid = ?").unwrap();
    // Warm schema cookie on run 0, then verify non-STRICT index falls back to VDBE (`executed > 0`)
    // and never activates the `UniqueIntBe8` 2-hop stream path.
    let _ = run_point(&mut stmt, 42);
    let (got_int, executed) = run_point(&mut stmt, 42);
    assert!(
        executed > 0,
        "non-STRICT SQLite unique index must not take UniqueIntBe8 fast path"
    );
    assert_eq!(
        got_int,
        vec![vec![format!("{:?}", Value::from_text("int-row"))]]
    );
    stmt.reset().unwrap();
    assert_eq!(
        stream_point(&mut stmt, 42),
        None,
        "non-STRICT SQLite unique index must decline 2-hop streaming"
    );

    for (bind, want) in [
        (Value::build_text("abc"), Some("text-row")),
        (Value::from_f64(3.5), Some("real-row")),
        (Value::from_i64(-7), Some("neg-row")),
        (Value::Null, None),
    ] {
        stmt.reset().unwrap();
        stmt.bind_at(NonZeroUsize::new(1).unwrap(), bind).unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        match want {
            Some(v) => assert_eq!(rows, vec![vec![Value::build_text(v)]]),
            None => assert!(rows.is_empty()),
        }
    }
}

/// W2-1 (AC-NS.2.1): `ALTER COLUMN` flipping `UniqueIntBe8` eligibility (`true -> false` via
/// dropping `NOT NULL` or changing `INTEGER -> TEXT`, and `false -> true` via adding `NOT NULL`),
/// plus an unrecorded index tree opened for the first time after reopen and a failed `ALTER COLUMN`
/// rollback, all rebuild into fresh B-tree roots and preserve exact SQLite semantics across reopen.
fn check_unique_int_be8_alter_column_and_reopen_transitions() {
    let open_sqlite = |path: &std::path::Path| -> (Arc<Database>, Arc<Connection>) {
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = connect(&db);
        (db, conn)
    };

    // 1. Mirrors pool_bug/a_drop_not_null_then_insert_null.test (true -> false on autoindex).
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alter-drop-nn.db");
        {
            let (_db, conn) = open_sqlite(&path);
            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER NOT NULL UNIQUE, val TEXT) STRICT",
            )
            .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 10, 'ten')").unwrap();

            let mut stmt = conn.prepare("SELECT id, val FROM t WHERE k = ?").unwrap();
            let _ = run_point(&mut stmt, 10);
            let (got, executed) = run_point(&mut stmt, 10);
            assert_eq!(executed, 0, "pre-ALTER STRICT NOT NULL UNIQUE uses 2-hop");
            assert_eq!(
                got,
                vec![vec![
                    format!("{:?}", Value::from_i64(1)),
                    format!("{:?}", Value::build_text("ten")),
                ]]
            );

            conn.execute("ALTER TABLE t ALTER COLUMN k TO k INTEGER")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (2, NULL, 'n1')")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (3, NULL, 'n2')")
                .unwrap();

            let null_count = conn
                .prepare("SELECT count(*) FROM t WHERE k IS NULL")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(null_count, vec![vec![Value::from_i64(2)]]);
            let ten_rows = conn
                .prepare("SELECT id FROM t WHERE k = 10")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(ten_rows, vec![vec![Value::from_i64(1)]]);
            let check = conn
                .prepare("PRAGMA integrity_check")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(check, vec![vec![Value::build_text("ok")]]);
        }
        // Reopen from disk and verify new rootpage + Record order survive.
        let (_db, conn) = open_sqlite(&path);
        conn.execute("INSERT INTO t VALUES (4, NULL, 'n3')")
            .unwrap();
        let null_count = conn
            .prepare("SELECT count(*) FROM t WHERE k IS NULL")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(null_count, vec![vec![Value::from_i64(3)]]);
        let ten_rows = conn
            .prepare("SELECT id FROM t WHERE k = 10")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(ten_rows, vec![vec![Value::from_i64(1)]]);
    }

    // 2. Mirrors pool_bug/b_alter_type_to_text.test (true -> false on explicit UNIQUE index).
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alter-type-text.db");
        {
            let (_db, conn) = open_sqlite(&path);
            conn.execute(
                "CREATE TABLE u(id INTEGER PRIMARY KEY, k INTEGER NOT NULL, val TEXT) STRICT",
            )
            .unwrap();
            conn.execute("CREATE UNIQUE INDEX uk ON u(k)").unwrap();
            conn.execute("INSERT INTO u VALUES (1, 10, 'ten')").unwrap();

            let mut stmt = conn.prepare("SELECT id, val FROM u WHERE k = ?").unwrap();
            let _ = run_point(&mut stmt, 10);
            let (got, executed) = run_point(&mut stmt, 10);
            assert_eq!(executed, 0, "pre-ALTER explicit UNIQUE index uses 2-hop");
            assert_eq!(
                got,
                vec![vec![
                    format!("{:?}", Value::from_i64(1)),
                    format!("{:?}", Value::build_text("ten")),
                ]]
            );

            conn.execute("ALTER TABLE u ALTER COLUMN k TO k TEXT NOT NULL")
                .unwrap();
            conn.execute("INSERT INTO u VALUES (2, 'abc', 'two')")
                .unwrap();

            let row2 = conn
                .prepare("SELECT k FROM u WHERE id = 2")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(row2, vec![vec![Value::build_text("abc")]]);
            let by_idx = conn
                .prepare("SELECT id FROM u WHERE k = 'abc'")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(by_idx, vec![vec![Value::from_i64(2)]]);
            let by_converted = conn
                .prepare("SELECT id FROM u WHERE k = '10'")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(by_converted, vec![vec![Value::from_i64(1)]]);
            let check = conn
                .prepare("PRAGMA integrity_check")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(check, vec![vec![Value::build_text("ok")]]);
        }
        let (_db, conn) = open_sqlite(&path);
        conn.execute("INSERT INTO u VALUES (3, 'xyz', 'three')")
            .unwrap();
        let by_idx = conn
            .prepare("SELECT id FROM u WHERE k = 'xyz'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(by_idx, vec![vec![Value::from_i64(3)]]);
    }

    // 3. Reverse transition (false -> true via adding NOT NULL) + durable reopen persistence.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alter-add-nn.db");
        {
            let (_db, conn) = open_sqlite(&path);
            conn.execute(
                "CREATE TABLE v(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, val TEXT) STRICT",
            )
            .unwrap();
            conn.execute("INSERT INTO v VALUES (1, 10, 'a'), (2, 20, 'b')")
                .unwrap();

            let mut pre_stmt = conn.prepare("SELECT val FROM v WHERE k = ?").unwrap();
            let _ = run_point(&mut pre_stmt, 10);
            let (pre_got, pre_exec) = run_point(&mut pre_stmt, 10);
            assert!(
                pre_exec > 0,
                "nullable UNIQUE column must not compile 2-hop plan"
            );
            assert_eq!(pre_got, vec![vec![format!("{:?}", Value::build_text("a"))]]);

            conn.execute("ALTER TABLE v ALTER COLUMN k TO k INTEGER NOT NULL")
                .unwrap();

            let mut post_stmt = conn.prepare("SELECT val FROM v WHERE k = ?").unwrap();
            let _ = run_point(&mut post_stmt, 10);
            let (got10, exec10) = run_point(&mut post_stmt, 10);
            let (got20, exec20) = run_point(&mut post_stmt, 20);
            assert_eq!(exec10, 0, "post-ALTER NOT NULL index uses 2-hop");
            assert_eq!(exec20, 0, "post-ALTER NOT NULL index uses 2-hop");
            assert_eq!(got10, vec![vec![format!("{:?}", Value::build_text("a"))]]);
            assert_eq!(got20, vec![vec![format!("{:?}", Value::build_text("b"))]]);

            let null_err = conn
                .execute("INSERT INTO v VALUES (3, NULL, 'c')")
                .unwrap_err();
            assert!(
                matches!(null_err, LimboError::Constraint(_)),
                "expected NOT NULL constraint error, got {null_err:?}"
            );
        }
        let (_db, conn) = open_sqlite(&path);
        let mut reopened_stmt = conn.prepare("SELECT val FROM v WHERE k = ?").unwrap();
        let _ = run_point(&mut reopened_stmt, 10);
        let (got, executed) = run_point(&mut reopened_stmt, 20);
        assert_eq!(
            executed, 0,
            "reopened post-ALTER UniqueIntBe8 index still skips VDBE"
        );
        assert_eq!(got, vec![vec![format!("{:?}", Value::build_text("b"))]]);
    }

    // 4. Unrecorded index tree opened for the first time after reopen persists its KeyOrder
    //    (switch.rs lazy order recording) and handles subsequent ALTER COLUMN cleanly.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reopen-unrecorded.db");
        {
            let (_db, conn) = open_sqlite(&path);
            // Create table + autoindex, then close without ever opening a cursor on the index.
            conn.execute(
                "CREATE TABLE empty_idx(id INTEGER PRIMARY KEY, k INTEGER NOT NULL UNIQUE, val TEXT) STRICT",
            )
            .unwrap();
        }
        {
            let (_db, conn) = open_sqlite(&path);
            conn.execute("INSERT INTO empty_idx VALUES (1, 42, 'ok')")
                .unwrap();
            let mut stmt = conn
                .prepare("SELECT val FROM empty_idx WHERE k = ?")
                .unwrap();
            let _ = run_point(&mut stmt, 42);
            let (got, executed) = run_point(&mut stmt, 42);
            assert_eq!(
                executed, 0,
                "first-opened-after-reopen index must persist UniqueIntBe8 into storage.orders"
            );
            assert_eq!(got, vec![vec![format!("{:?}", Value::build_text("ok"))]]);

            conn.execute("ALTER TABLE empty_idx ALTER COLUMN k TO k INTEGER")
                .unwrap();
            conn.execute("INSERT INTO empty_idx VALUES (2, NULL, 'null')")
                .unwrap();
        }
        let (_db, conn) = open_sqlite(&path);
        let rows = conn
            .prepare("SELECT id, k, val FROM empty_idx ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::from_i64(1),
                    Value::from_i64(42),
                    Value::build_text("ok"),
                ],
                vec![Value::from_i64(2), Value::Null, Value::build_text("null")],
            ]
        );
    }

    // 5. Failed ALTER COLUMN (duplicate collision on TEXT -> INTEGER) inside an explicit
    //    transaction must leave the original schema and index intact.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alter-fail-dup.db");
        let (_db, conn) = open_sqlite(&path);
        conn.execute("CREATE TABLE dup(id INTEGER PRIMARY KEY, k TEXT NOT NULL UNIQUE) STRICT")
            .unwrap();
        conn.execute("INSERT INTO dup VALUES (1, '01'), (2, '1')")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        let err = conn
            .execute("ALTER TABLE dup ALTER COLUMN k TO k INTEGER NOT NULL")
            .unwrap_err();
        assert!(
            matches!(err, LimboError::Constraint(_)),
            "expected UNIQUE constraint error on duplicate conversion, got {err:?}"
        );
        conn.execute("ROLLBACK").unwrap();
        conn.execute("INSERT INTO dup VALUES (3, 'abc')").unwrap();
        let rows = conn
            .prepare("SELECT id, k FROM dup ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Value::from_i64(1), Value::build_text("01")],
                vec![Value::from_i64(2), Value::build_text("1")],
                vec![Value::from_i64(3), Value::build_text("abc")],
            ]
        );
    }
}

/// W2-1 (AC-NS.2.1, AC-T1.3.6): runs the isolated SQL-level behavioral checks for `UniqueIntBe8`
/// (uniqueness/DML/ranges/burst streaming, SSI conflicts & unsafe-snapshot fallback, durable
/// reopen persistence, non-`STRICT` SQLite flexible-typing parity, and `ALTER COLUMN` eligibility
/// transitions) sequentially so parallel test execution stays well within macOS's default 256-FD
/// soft limit.
#[test]
fn unique_int_be8_sql_dml_ranges_ssi_reopen_and_non_strict_parity() {
    check_unique_int_be8_dml_ranges_and_burst();
    check_unique_int_be8_ssi_conflicts();
    check_unique_int_be8_durable_reopen();
    check_non_strict_sqlite_unique_parity();
    check_unique_int_be8_alter_column_and_reopen_transitions();
}
