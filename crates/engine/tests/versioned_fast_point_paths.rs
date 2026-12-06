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

/// RAII guard that forces VDBE execution on `conn` via a no-op progress handler and restores it on
/// drop, giving an independent VDBE oracle both outside and inside explicit transactions.
struct ForceVdbeGuard<'a>(&'a Arc<Connection>);

impl<'a> ForceVdbeGuard<'a> {
    fn new(conn: &'a Arc<Connection>) -> Self {
        conn.set_progress_handler(100_000, Some(Box::new(|| false)));
        Self(conn)
    }
}

impl Drop for ForceVdbeGuard<'_> {
    fn drop(&mut self) {
        self.0.set_progress_handler(0, None);
    }
}

/// What the VDBE answers for `id`, forced onto the VDBE via [`ForceVdbeGuard`].
fn vdbe_point(conn: &Arc<Connection>, id: i64) -> Vec<Vec<String>> {
    let _vdbe = ForceVdbeGuard::new(conn);
    let mut stmt = conn.prepare(POINT).unwrap();
    let (rows, executed) = run_point(&mut stmt, id);
    assert!(executed > 0, "the oracle ran on the VDBE");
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

/// What the VDBE answers for `sql` at `id`, forced onto the VDBE via [`ForceVdbeGuard`], each
/// value as its `Debug` text.
fn vdbe_rows(conn: &Arc<Connection>, sql: &str, id: i64) -> Vec<Vec<String>> {
    let _vdbe = ForceVdbeGuard::new(conn);
    let mut stmt = conn.prepare(sql).unwrap();
    let (rows, executed) = run_point(&mut stmt, id);
    assert!(executed > 0, "the oracle ran on the VDBE");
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

/// Streams a batch of keys through `try_stream_point_batch_fast` and returns each key's row as
/// `Debug` strings (`None` when the fast batch path declined).
fn stream_batch(stmt: &mut Statement, keys: &[i64]) -> Option<(usize, Vec<Vec<Vec<String>>>)> {
    let before = stmt.metrics().insn_executed;
    let mut by_key: Vec<Vec<Vec<String>>> = vec![Vec::new(); keys.len()];
    let mut cur_key: Option<usize> = None;
    let mut cur_row: Vec<String> = Vec::new();
    let served = stmt
        .try_stream_point_batch_fast(keys, |key_idx, col_idx, value| {
            if cur_key != Some(key_idx) {
                if let Some(prev) = cur_key {
                    by_key[prev].push(std::mem::take(&mut cur_row));
                }
                if let Some(prev) = cur_key {
                    assert!(key_idx > prev, "batch keys must arrive in ascending order");
                }
                cur_key = Some(key_idx);
            }
            assert_eq!(col_idx, cur_row.len(), "columns must arrive in order");
            cur_row.push(format!("{:?}", value.to_owned().unwrap()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        stmt.metrics().insn_executed - before,
        0,
        "a fast batch runs no VDBE instruction"
    );
    if let Some(prev) = cur_key {
        by_key[prev].push(cur_row);
    }
    served.map(|found_count| (found_count, by_key))
}

/// W3-1 (AC-NS.2.1, T-NS.2.6): inside an explicit `BEGIN..COMMIT` transaction (and pipelined
/// multi-statement blocks), ALL 64/64 point lookups (both 1-hop `rowid` and 2-hop `UniqueIntBe8`,
/// both SQLite and PostgreSQL dialects, across `ReadCommitted`, `RepeatableRead`, and
/// `Serializable`) execute with 0 VDBE instructions on BOTH `try_stream_point_fast` and `step()`,
/// answer identically to the VDBE oracle, and allocate 0 heap bytes once warm under snapshot
/// isolation levels.
#[test]
fn explicit_txn_64_point_lookups_skip_vdbe_for_rowid_and_unique_int_in_both_dialects() {
    let levels = [
        None,
        Some(Level::ReadCommitted),
        Some(Level::RepeatableRead),
        Some(Level::Serializable),
    ];
    let pgbench_sql = |d: Dialect| match d {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        // 1-hop rowid table.
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        for level in levels {
            if let Some(lvl) = level {
                conn.set_isolation(lvl);
            }
            let mut stmt = warm_in(&conn, dialect);
            conn.execute("BEGIN").unwrap();
            for step_idx in 0..64usize {
                let id = IDS[step_idx % IDS.len()];
                let want = vdbe_rows(&conn, dialect.point(), id);
                if step_idx % 2 == 0 {
                    stmt.reset().unwrap();
                    let streamed = stream_point(&mut stmt, id).unwrap_or_else(|| {
                        panic!("{dialect:?} {level:?} step {step_idx}: rowid explicit txn must stream fast")
                    });
                    assert_eq!(
                        streamed, want,
                        "{dialect:?} {level:?} step {step_idx}: rowid stream matches VDBE"
                    );
                } else {
                    let (got, executed) = run_point(&mut stmt, id);
                    assert_eq!(
                        executed, 0,
                        "{dialect:?} {level:?} step {step_idx}: rowid explicit txn step must run 0 VDBE insns"
                    );
                    assert_eq!(
                        got, want,
                        "{dialect:?} {level:?} step {step_idx}: rowid step matches VDBE"
                    );
                }
            }
            // Verify 0 warm allocations inside explicit txn for non-tracking isolation levels.
            if matches!(level, Some(Level::ReadCommitted | Level::RepeatableRead)) {
                for id in [2i64, 1, 9, 3, 4, 5] {
                    stmt.reset().unwrap();
                    let _ = stream_point(&mut stmt, id).unwrap();
                }
                for id in [2i64, 1, 9, 3, 4, 5] {
                    let mut served = None;
                    let allocs = allocations_in(|| {
                        stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
                            .unwrap();
                        served = stmt.try_stream_point_fast(|_, _| Ok(())).unwrap();
                    });
                    assert_eq!(served, Some(id != 9));
                    assert_eq!(
                        allocs, 0,
                        "{dialect:?} {level:?}: warm explicit txn stream allocated {allocs} for id={id}"
                    );
                }
            }
            conn.execute("COMMIT").unwrap();
        }

        // 2-hop UniqueIntBe8 table.
        let dir2 = tempfile::tempdir().unwrap();
        let (_db2, conn2) = unique_int_keyed(&dir2, dialect);
        let aids = [i64::from(i32::MIN), -1, 0, 1, i64::from(i32::MAX), 7];
        for level in levels {
            if let Some(lvl) = level {
                conn2.set_isolation(lvl);
            }
            let mut stmt = conn2.prepare(pgbench_sql(dialect)).unwrap();
            let _ = run_point(&mut stmt, 0);
            conn2.execute("BEGIN").unwrap();
            for step_idx in 0..64usize {
                let aid = aids[step_idx % aids.len()];
                let want = vdbe_rows(&conn2, pgbench_sql(dialect), aid);
                if step_idx % 2 == 0 {
                    stmt.reset().unwrap();
                    let streamed = stream_point(&mut stmt, aid).unwrap_or_else(|| {
                        panic!("{dialect:?} {level:?} step {step_idx}: UniqueIntBe8 explicit txn must stream fast")
                    });
                    assert_eq!(streamed, want);
                } else {
                    let (got, executed) = run_point(&mut stmt, aid);
                    assert_eq!(
                        executed, 0,
                        "{dialect:?} {level:?} step {step_idx}: UniqueIntBe8 explicit txn step must run 0 VDBE insns"
                    );
                    assert_eq!(got, want);
                }
            }
            conn2.execute("COMMIT").unwrap();
        }
    }
}

/// W3-1 (AC-NS.2.1, AC-T1.3.6): explicit-txn fast point lookups preserve exact isolation semantics:
/// - `RepeatableRead` / SQLite default hides concurrent commits after `BEGIN`;
/// - `ReadCommitted` reveals concurrent commits on statement #2 after `renew_snapshot()`;
/// - `Serializable` (and default `Precision`) never drops rw-antidependencies or write-skew
///   conflicts on hits OR misses for both `rowid` and `UniqueIntBe8`.
#[test]
fn explicit_txn_isolation_semantics_snapshot_read_committed_and_serializable() {
    let pgbench_sql = |d: Dialect| match d {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        // 1. RepeatableRead vs ReadCommitted on rowid table.
        {
            let dir = tempfile::tempdir().unwrap();
            let (db, conn) = dialect.open(&dir);
            let writer = connect(&db);

            // RepeatableRead hides concurrent commit after statement #1.
            conn.set_isolation(Level::RepeatableRead);
            let mut stmt = warm_in(&conn, dialect);
            conn.execute("BEGIN").unwrap();
            let before_rr = stream_point(&mut stmt, 1).expect("RR stmt #1 fast");
            assert_eq!(before_rr[0][3], format!("{:?}", Value::from_text("seven")));
            writer
                .execute("UPDATE t SET s = 'concurrent-rr' WHERE id = 1")
                .unwrap();
            let (after_rr, exec_rr) = run_point(&mut stmt, 1);
            assert_eq!(exec_rr, 0, "{dialect:?}: RR stmt #2 fast");
            assert_eq!(
                after_rr[0][3],
                format!("{:?}", Value::from_text("seven")),
                "{dialect:?}: RepeatableRead must hide concurrent commit"
            );
            conn.execute("COMMIT").unwrap();

            // ReadCommitted sees concurrent commit after renew_snapshot().
            conn.set_isolation(Level::ReadCommitted);
            let mut stmt_rc = warm_in(&conn, dialect);
            conn.execute("BEGIN").unwrap();
            let before_rc = stream_point(&mut stmt_rc, 1).expect("RC stmt #1 fast");
            assert_eq!(
                before_rc[0][3],
                format!("{:?}", Value::from_text("concurrent-rr"))
            );
            writer
                .execute("UPDATE t SET s = 'concurrent-rc' WHERE id = 1")
                .unwrap();
            conn.renew_snapshot().unwrap();
            stmt_rc.reset().unwrap();
            let after_rc = stream_point(&mut stmt_rc, 1).expect("RC stmt #2 fast");
            assert_eq!(
                after_rc[0][3],
                format!("{:?}", Value::from_text("concurrent-rc")),
                "{dialect:?}: ReadCommitted must see concurrent commit on statement #2"
            );
            conn.execute("COMMIT").unwrap();
        }

        // 2. Serializable write-skew on rowid table (both hit and miss/absent-key!).
        for miss_case in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (db, _setup) = dialect.open(&dir);
            let t1 = connect(&db);
            let t2 = connect(&db);
            t1.set_isolation(Level::Serializable);
            t2.set_isolation(Level::Serializable);
            let mut s1 = warm_in(&t1, dialect);
            let mut s2 = warm_in(&t2, dialect);
            t1.execute("BEGIN").unwrap();
            t2.execute("BEGIN").unwrap();
            if !miss_case {
                let r1 = stream_point(&mut s1, 1).expect("SSI t1 read 1 fast");
                let r2 = stream_point(&mut s2, 5).expect("SSI t2 read 5 fast");
                assert_eq!(r1.len(), 1);
                assert_eq!(r2.len(), 1);
                t1.execute("UPDATE t SET s = 'skew1' WHERE id = 5").unwrap();
                t2.execute("UPDATE t SET s = 'skew2' WHERE id = 1").unwrap();
            } else {
                // Absent-key write skew: T1 sees id=90 absent, inserts 91; T2 sees 91 absent, inserts 90.
                let r1 = stream_point(&mut s1, 90).expect("SSI t1 miss 90 fast");
                let r2 = stream_point(&mut s2, 91).expect("SSI t2 miss 91 fast");
                assert!(r1.is_empty());
                assert!(r2.is_empty());
                t1.execute("INSERT INTO t VALUES (91, 1, 1.0, 'a', NULL)")
                    .unwrap();
                t2.execute("INSERT INTO t VALUES (90, 2, 2.0, 'b', NULL)")
                    .unwrap();
            }
            t1.execute("COMMIT").unwrap();
            let err = t2.execute("COMMIT");
            assert!(
                matches!(err, Err(LimboError::SerializationFailure)),
                "{dialect:?} miss={miss_case}: expected SerializationFailure, got {err:?}"
            );
            let _ = t2.execute("ROLLBACK");
        }

        // 3. Serializable write-skew on UniqueIntBe8 table.
        {
            let dir = tempfile::tempdir().unwrap();
            let (db, _setup) = unique_int_keyed(&dir, dialect);
            let t1 = connect(&db);
            let t2 = connect(&db);
            t1.set_isolation(Level::Serializable);
            t2.set_isolation(Level::Serializable);
            let mut s1 = t1.prepare(pgbench_sql(dialect)).unwrap();
            let mut s2 = t2.prepare(pgbench_sql(dialect)).unwrap();
            let _ = run_point(&mut s1, 0);
            let _ = run_point(&mut s2, 1);
            t1.execute("BEGIN").unwrap();
            t2.execute("BEGIN").unwrap();
            s1.reset().unwrap();
            s2.reset().unwrap();
            let r1 = stream_point(&mut s1, 0).expect("SSI 2-hop t1 fast");
            let r2 = stream_point(&mut s2, 1).expect("SSI 2-hop t2 fast");
            assert_eq!(r1.len(), 1);
            assert_eq!(r2.len(), 1);
            t1.execute("UPDATE pgbench_accounts SET abalance = 501 WHERE aid = 1")
                .unwrap();
            t2.execute("UPDATE pgbench_accounts SET abalance = 502 WHERE aid = 0")
                .unwrap();
            t1.execute("COMMIT").unwrap();
            let err = t2.execute("COMMIT");
            assert!(
                matches!(err, Err(LimboError::SerializationFailure)),
                "{dialect:?}: 2-hop SSI write skew must fail with SerializationFailure, got {err:?}"
            );
            let _ = t2.execute("ROLLBACK");
        }
    }
}

/// W3-1 (AC-NS.2.1, AC-NS.2.3): own-writes (same-table UPDATE/INSERT/DELETE, key-column UPDATE,
/// cross-table writes like `tpcb`, `SAVEPOINT`/`ROLLBACK TO SAVEPOINT`, and `ROLLBACK`) never
/// return stale pre-write data and match VDBE bit-for-bit in both dialects.
#[test]
fn explicit_txn_own_writes_cross_table_savepoints_and_rollback_match_vdbe() {
    let pgbench_sql = |d: Dialect| match d {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };
    for dialect in DIALECTS {
        // 1. Rowid table + auxiliary table (cross-table & same-table writes + savepoints).
        {
            let dir = tempfile::tempdir().unwrap();
            let (_db, conn) = dialect.open(&dir);
            conn.execute(match dialect {
                Dialect::Sqlite => "CREATE TABLE branches (bid INTEGER PRIMARY KEY, bal INTEGER)",
                Dialect::Postgres => "CREATE TABLE branches (bid int8 PRIMARY KEY, bal int8)",
            })
            .unwrap();
            conn.execute("INSERT INTO branches VALUES (1, 100)")
                .unwrap();

            let mut stmt = warm_in(&conn, dialect);
            conn.execute("BEGIN").unwrap();
            // Cross-table write (branches) followed by fast point read on t.
            conn.execute("UPDATE branches SET bal = 200 WHERE bid = 1")
                .unwrap();
            let (r_cross, exec_cross) = run_point(&mut stmt, 1);
            assert_eq!(
                exec_cross, 0,
                "{dialect:?}: cross-table write + fast read skips VDBE"
            );
            assert_eq!(r_cross, vdbe_rows(&conn, dialect.point(), 1));

            // Same-table UPDATE, INSERT, DELETE + SAVEPOINT + ROLLBACK TO SAVEPOINT.
            conn.execute("UPDATE t SET i = 99, s = 'own-upd' WHERE id = 1")
                .unwrap();
            let (r_upd, exec_upd) = run_point(&mut stmt, 1);
            assert_eq!(exec_upd, 0, "{dialect:?}: same-table UPDATE + fast read");
            assert_eq!(r_upd[0][1], format!("{:?}", Value::from_i64(99)));
            assert_eq!(r_upd[0][3], format!("{:?}", Value::from_text("own-upd")));
            assert_eq!(r_upd, vdbe_rows(&conn, dialect.point(), 1));

            conn.execute("SAVEPOINT sp1").unwrap();
            conn.execute("UPDATE t SET i = 777, s = 'sp-upd' WHERE id = 1")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (77, 77, 7.5, 'inserted', NULL)")
                .unwrap();
            conn.execute("DELETE FROM t WHERE id = 5").unwrap();

            for id in [1i64, 77, 5] {
                let want = vdbe_rows(&conn, dialect.point(), id);
                stmt.reset().unwrap();
                let got = stream_point(&mut stmt, id).expect("own-write inside savepoint fast");
                assert_eq!(got, want, "{dialect:?}: savepoint own-write id={id}");
            }

            conn.execute("ROLLBACK TO sp1").unwrap();
            // `ROLLBACK TO` bumps `prepare_context_generation` so statements prepared before the
            // savepoint reprepare once against the restored schema, then resume 0-insn fast reads.
            let (first_rb, _) = run_point(&mut stmt, 1);
            assert_eq!(first_rb, vdbe_rows(&conn, dialect.point(), 1));
            for id in [1i64, 77, 5] {
                let want = vdbe_rows(&conn, dialect.point(), id);
                let (got, executed) = run_point(&mut stmt, id);
                assert_eq!(executed, 0, "{dialect:?}: post-ROLLBACK TO sp1 fast");
                assert_eq!(got, want, "{dialect:?}: post-ROLLBACK TO sp1 id={id}");
            }
            assert_eq!(
                run_point(&mut stmt, 1).0[0][1],
                format!("{:?}", Value::from_i64(99))
            );
            assert!(run_point(&mut stmt, 77).0.is_empty());
            assert_eq!(
                run_point(&mut stmt, 5).0[0][3],
                format!("{:?}", Value::from_text("five"))
            );

            conn.execute("ROLLBACK").unwrap();
            let (after_rb, exec_rb) = run_point(&mut stmt, 1);
            assert_eq!(exec_rb, 0);
            assert_eq!(after_rb[0][1], format!("{:?}", Value::from_i64(7)));
            assert_eq!(after_rb[0][3], format!("{:?}", Value::from_text("seven")));
        }

        // 2. UniqueIntBe8 table (`tpcb` shape: UPDATE accounts; SELECT abalance FROM accounts;).
        {
            let dir = tempfile::tempdir().unwrap();
            let (_db, conn) = unique_int_keyed(&dir, dialect);
            let mut stmt = conn.prepare(pgbench_sql(dialect)).unwrap();
            let _ = run_point(&mut stmt, 0);

            conn.execute("BEGIN").unwrap();
            conn.execute("UPDATE pgbench_accounts SET abalance = 9999 WHERE aid = 1")
                .unwrap();
            let (got, executed) = run_point(&mut stmt, 1);
            assert_eq!(
                executed, 0,
                "{dialect:?}: tpcb UPDATE+SELECT on UniqueIntBe8 skips VDBE"
            );
            assert_eq!(got, vec![vec![format!("{:?}", Value::from_i64(9999))]]);
            assert_eq!(got, vdbe_rows(&conn, pgbench_sql(dialect), 1));

            conn.execute("SAVEPOINT sp_key").unwrap();
            conn.execute("UPDATE pgbench_accounts SET aid = 4242 WHERE aid = 1")
                .unwrap();
            stmt.reset().unwrap();
            assert!(
                stream_point(&mut stmt, 1).unwrap().is_empty(),
                "{dialect:?}: moved key 1 misses inside savepoint"
            );
            assert_eq!(
                stream_point(&mut stmt, 4242).unwrap(),
                vec![vec![format!("{:?}", Value::from_i64(9999))]]
            );
            conn.execute("ROLLBACK TO sp_key").unwrap();
            let _ = run_point(&mut stmt, 4242);
            stmt.reset().unwrap();
            assert!(stream_point(&mut stmt, 4242).unwrap().is_empty());
            assert_eq!(
                stream_point(&mut stmt, 1).unwrap(),
                vec![vec![format!("{:?}", Value::from_i64(9999))]]
            );
            conn.execute("ROLLBACK").unwrap();
            assert_eq!(
                run_point(&mut stmt, 1).0,
                vec![vec![format!("{:?}", Value::from_i64(3))]]
            );
        }
    }
}

/// W3-1 (T-T1.3.1): reading an unsynced deferred commit inside an explicit transaction via
/// `try_stream_point_fast`, `step()`, or `try_stream_point_batch_fast` updates
/// `Connection::last_dependency_ts()` identically to VDBE while the commit stays unsynced.
#[test]
fn explicit_txn_deferred_sync_updates_last_dependency_ts_like_vdbe() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open(&dir);
    let storage = conn.versioned_storage().unwrap();
    storage.sync_through(storage.newest()).unwrap();

    let writer = connect(&db);
    writer.set_versioned_deferred_sync(true);
    writer
        .execute("UPDATE t SET s = 'unsynced-1' WHERE id = 1")
        .unwrap();
    let ts1 = writer.last_versioned_commit_ts();
    assert!(
        storage.durable_published() < ts1,
        "non-vacuity: ts1 starts undurable"
    );

    // Explicit txn reader under ReadCommitted + Deferred mode.
    let reader = connect(&db);
    reader.set_versioned_deferred_sync(true);
    reader.set_isolation(Level::ReadCommitted);
    let mut stmt = warm_in(&reader, Dialect::Sqlite);
    reader.execute("BEGIN").unwrap();
    let r1 = stream_point(&mut stmt, 1).expect("explicit deferred stream fast");
    assert_eq!(r1[0][3], format!("{:?}", Value::from_text("unsynced-1")));
    assert!(
        reader.last_dependency_ts() >= ts1,
        "explicit txn read must advance last_dependency_ts ({}) >= ts1 ({ts1})",
        reader.last_dependency_ts()
    );

    // Second unsynced commit observed after renew_snapshot() via batch lookup.
    writer
        .execute("UPDATE t SET s = 'unsynced-2' WHERE id = 1")
        .unwrap();
    let ts2 = writer.last_versioned_commit_ts();
    assert!(storage.durable_published() < ts2);
    reader.renew_snapshot().unwrap();
    stmt.reset().unwrap();
    let (found, rows) = stream_batch(&mut stmt, &[1, 9]).expect("explicit deferred batch fast");
    assert_eq!(found, 1);
    assert_eq!(
        rows[0][0][3],
        format!("{:?}", Value::from_text("unsynced-2"))
    );
    assert!(rows[1].is_empty());
    assert!(
        reader.last_dependency_ts() >= ts2,
        "explicit txn batch read must advance last_dependency_ts ({}) >= ts2 ({ts2})",
        reader.last_dependency_ts()
    );
    reader.execute("COMMIT").unwrap();
}

/// W3-1 (AC-NS.2.1, T-NS.2.6, relentless-ceiling): `Statement::try_stream_point_batch_fast`
/// matches VDBE bit-for-bit across hits, misses, NULLs, extremes, out-of-order columns,
/// added-column defaults, overflow rows, both `rowid` and `UniqueIntBe8`, both dialects, autocommit
/// and explicit transactions; allocates 0 heap bytes once warm; propagates visitor refusals cleanly
/// and tracks SSI conflicts; and reports batch vs per-key release timing.
#[test]
fn batch_point_lookup_matches_vdbe_allocates_nothing_and_handles_errors() {
    let pgbench_sql = |d: Dialect| match d {
        Dialect::Postgres => "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        Dialect::Sqlite => "SELECT abalance FROM pgbench_accounts WHERE aid = ?",
    };

    for dialect in DIALECTS {
        // 1. Rowid table: hits, misses, NULLs, extremes, added-column default, out-of-order cols,
        //    overflow row, empty slice, autocommit & explicit txn.
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = dialect.open(&dir);
        let big = "Z".repeat(6000);
        let out_of_order = match dialect {
            Dialect::Sqlite => {
                conn.execute("ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'def'")
                    .unwrap();
                conn.execute(format!(
                    "INSERT INTO t VALUES (6, 6, 6.0, 'six', x'06', 'own'), (7, 7, 7.0, '{big}', x'07', 'ovf')"
                ))
                .unwrap();
                "SELECT extra, s, id, r, b FROM t WHERE id = ?"
            }
            Dialect::Postgres => {
                conn.execute(format!(
                    "INSERT INTO t VALUES (6, 6, 6.0, 'six', '\\x06'), (7, 7, 7.0, '{big}', '\\x07')"
                ))
                .unwrap();
                "SELECT s, id, r, b, i FROM t WHERE id = $1"
            }
        };
        let mut stmt = conn.prepare(out_of_order).unwrap();
        let _ = run_point(&mut stmt, 1);
        stmt.reset().unwrap();

        // Empty batch returns Ok(Some(0)).
        assert_eq!(stream_batch(&mut stmt, &[]), Some((0, Vec::new())));

        let batch_keys = [2i64, 9, 1, 3, 4, 5, 6, 7, 999, 1, 2];
        let expected: Vec<Vec<Vec<String>>> = batch_keys
            .iter()
            .map(|&id| vdbe_rows(&conn, out_of_order, id))
            .collect();
        let expected_found = expected.iter().filter(|r| !r.is_empty()).count();

        // Autocommit batch.
        let (found_auto, got_auto) = stream_batch(&mut stmt, &batch_keys)
            .unwrap_or_else(|| panic!("{dialect:?}: autocommit rowid batch must run fast"));
        assert_eq!(found_auto, expected_found);
        assert_eq!(got_auto, expected);

        // Explicit txn batch.
        conn.execute("BEGIN").unwrap();
        let (found_tx, got_tx) = stream_batch(&mut stmt, &batch_keys)
            .unwrap_or_else(|| panic!("{dialect:?}: explicit txn rowid batch must run fast"));
        assert_eq!(found_tx, expected_found);
        assert_eq!(got_tx, expected);
        conn.execute("COMMIT").unwrap();

        // Zero steady-state heap allocations for non-overflow keys (including NULLs & misses).
        let warm_keys = [2i64, 9, 1, 3, 4, 5, 6, 999, 1, 2];
        let mut warm_stmt = warm_in(&conn, dialect);
        assert!(stream_batch(&mut warm_stmt, &warm_keys).is_some());
        let mut seen_cols = 0usize;
        let mut batch_found = None;
        let allocs = allocations_in(|| {
            batch_found = warm_stmt
                .try_stream_point_batch_fast(&warm_keys, |_, _, _| {
                    seen_cols += 1;
                    Ok(())
                })
                .unwrap();
        });
        assert_eq!(batch_found, Some(8));
        assert_eq!(seen_cols, 8 * 5);
        assert_eq!(
            allocs, 0,
            "{dialect:?}: warm rowid batch allocated {allocs} bytes"
        );

        // Visitor refusal mid-batch fails cleanly until reset().
        let mut visited = 0usize;
        let err = warm_stmt.try_stream_point_batch_fast(&warm_keys, |k_idx, c_idx, _| {
            visited += 1;
            if k_idx == 2 && c_idx == 1 {
                Err(LimboError::Interrupt)
            } else {
                Ok(())
            }
        });
        assert!(matches!(err, Err(LimboError::Interrupt)));
        assert_eq!(
            visited,
            5 + 2,
            "key 0 had 5 cols, key 1 missed, key 2 stopped at col 1"
        );
        assert_eq!(
            warm_stmt
                .try_stream_point_batch_fast(&warm_keys, |_, _, _| Ok(()))
                .unwrap(),
            None,
            "failed batch statement declines until reset()"
        );
        warm_stmt.reset().unwrap();
        assert_eq!(
            warm_stmt
                .try_stream_point_batch_fast(&warm_keys, |_, _, _| Ok(()))
                .unwrap(),
            Some(8)
        );

        // Const-key statement declines batch API.
        let mut const_stmt = conn.prepare("SELECT id, s FROM t WHERE id = 1").unwrap();
        let _ = const_stmt.run_collect_rows().unwrap();
        const_stmt.reset().unwrap();
        assert_eq!(
            const_stmt
                .try_stream_point_batch_fast(&[1, 2], |_, _, _| Ok(()))
                .unwrap(),
            None
        );

        // 2. UniqueIntBe8 table: batch hits, misses, metrics, zero allocations, autocommit & BEGIN.
        let dir2 = tempfile::tempdir().unwrap();
        let (_db2, conn2) = unique_int_keyed(&dir2, dialect);
        let mut u_stmt = conn2.prepare(pgbench_sql(dialect)).unwrap();
        let _ = run_point(&mut u_stmt, 0);
        u_stmt.reset().unwrap();

        let u_keys = [i64::from(i32::MIN), 7, -1, 0, 999, 1, i64::from(i32::MAX)];
        let u_want: Vec<Vec<Vec<String>>> = u_keys
            .iter()
            .map(|&aid| vdbe_rows(&conn2, pgbench_sql(dialect), aid))
            .collect();
        let u_want_found = u_want.iter().filter(|r| !r.is_empty()).count();

        let before_m = u_stmt.metrics().clone();
        let (u_found, u_got) = stream_batch(&mut u_stmt, &u_keys)
            .unwrap_or_else(|| panic!("{dialect:?}: UniqueIntBe8 batch must run fast"));
        assert_eq!(u_found, u_want_found);
        assert_eq!(u_got, u_want);
        let after_m = u_stmt.metrics();
        assert_eq!(
            after_m.rows_read - before_m.rows_read,
            u64::try_from(u_want_found).unwrap()
        );
        assert_eq!(
            after_m.btree_index_seeks - before_m.btree_index_seeks,
            u64::try_from(u_keys.len()).unwrap()
        );
        assert_eq!(
            after_m.btree_table_seeks - before_m.btree_table_seeks,
            u64::try_from(u_want_found).unwrap()
        );
        assert_eq!(
            after_m.btree_seeks - before_m.btree_seeks,
            u64::try_from(u_keys.len() + u_want_found).unwrap()
        );

        // Zero warm allocations on UniqueIntBe8 batch.
        conn2.set_isolation(Level::RepeatableRead);
        conn2.execute("BEGIN").unwrap();
        assert!(stream_batch(&mut u_stmt, &u_keys).is_some());
        let allocs_u = allocations_in(|| {
            let res = u_stmt
                .try_stream_point_batch_fast(&u_keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(res, Some(u_want_found));
        });
        conn2.execute("COMMIT").unwrap();
        assert_eq!(
            allocs_u, 0,
            "{dialect:?}: warm UniqueIntBe8 explicit-txn batch allocated {allocs_u}"
        );
    }

    // 3. SSI write-skew detection through `try_stream_point_batch_fast` inside explicit `BEGIN`.
    {
        let dir = tempfile::tempdir().unwrap();
        let (db, _setup) = open(&dir);
        let t1 = connect(&db);
        let t2 = connect(&db);
        t1.set_isolation(Level::Serializable);
        t2.set_isolation(Level::Serializable);
        let mut s1 = warm_in(&t1, Dialect::Sqlite);
        let mut s2 = warm_in(&t2, Dialect::Sqlite);
        t1.execute("BEGIN").unwrap();
        t2.execute("BEGIN").unwrap();
        assert_eq!(
            s1.try_stream_point_batch_fast(&[1, 9], |_, _, _| Ok(()))
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            s2.try_stream_point_batch_fast(&[5, 9], |_, _, _| Ok(()))
                .unwrap(),
            Some(1)
        );
        t1.execute("UPDATE t SET s = 'b1' WHERE id = 5").unwrap();
        t2.execute("UPDATE t SET s = 'b2' WHERE id = 1").unwrap();
        t1.execute("COMMIT").unwrap();
        let err = t2.execute("COMMIT");
        assert!(
            matches!(err, Err(LimboError::SerializationFailure)),
            "SSI write skew via batch read must fail with SerializationFailure, got {err:?}"
        );
        let _ = t2.execute("ROLLBACK");
    }
}

/// W3-1 (`relentless-ceiling`, AC-NS.2.1): multi-leaf release micro-benchmark and steady-state
/// zero-allocation verification comparing 64-key `Statement::try_stream_point_batch_fast` against
/// 64x `Statement::try_stream_point_fast` across both `rowid` (SQLite) and `UniqueIntBe8`
/// (Postgres) in autocommit and explicit `BEGIN` (`RepeatableRead`).
#[test]
fn batch_point_lookup_release_microbench_and_zero_alloc() {
    const N_ROWS: i64 = 8_192;
    const BATCH_LEN: usize = 64;
    const ROUNDS: usize = 400;

    // Deterministic xorshift64 random keys spanning all leaves (multi-level B-link tree).
    let mut keys = Vec::with_capacity(BATCH_LEN);
    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
    for _ in 0..BATCH_LEN {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let k = i64::try_from(rng % u64::try_from(N_ROWS).unwrap()).unwrap() + 1;
        keys.push(k);
    }

    // 1. Multi-leaf `rowid` table (SQLite).
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bench-rowid.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = connect(&db);
        conn.execute(
            "CREATE TABLE bench_r (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, pad TEXT NOT NULL)",
        )
        .unwrap();
        conn.execute("BEGIN").unwrap();
        let mut ins = conn
            .prepare("INSERT INTO bench_r VALUES (?, ?, ?)")
            .unwrap();
        let pad = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
        for i in 1..=N_ROWS {
            ins.reset().unwrap();
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(i * 3))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::build_text(pad))
                .unwrap();
            ins.run_ignore_rows().unwrap();
        }
        conn.execute("COMMIT").unwrap();

        let mut stmt = conn
            .prepare("SELECT bal FROM bench_r WHERE id = ?")
            .unwrap();
        let _ = run_point(&mut stmt, 1);
        stmt.reset().unwrap();
        let insns_before = stmt.metrics().insn_executed;

        // Warm caches & verify zero steady-state allocations.
        let mut warm_sum = 0i64;
        assert_eq!(
            stmt.try_stream_point_batch_fast(&keys, |_, _, v| {
                if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                    warm_sum += n;
                }
                Ok(())
            })
            .unwrap(),
            Some(BATCH_LEN)
        );
        let alloc_auto = allocations_in(|| {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        });
        assert_eq!(alloc_auto, 0, "multi-leaf rowid autocommit batch allocated");

        let mut single_sum = 0i64;
        let t0 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            for &k in &keys {
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(k))
                    .unwrap();
                let hit = stmt
                    .try_stream_point_fast(|_, v| {
                        if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                            single_sum += n;
                        }
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(hit, Some(true));
            }
        }
        let auto_single_ns = t0.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;

        let mut batch_sum = 0i64;
        let t1 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, v| {
                    if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                        batch_sum += n;
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        }
        let auto_batch_ns = t1.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;
        assert_eq!(batch_sum, single_sum);

        // Explicit BEGIN (RepeatableRead).
        conn.set_isolation(Level::RepeatableRead);
        conn.execute("BEGIN").unwrap();
        let _ = stmt
            .try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
            .unwrap();
        let alloc_txn = allocations_in(|| {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        });
        assert_eq!(
            alloc_txn, 0,
            "multi-leaf rowid explicit-txn batch allocated"
        );

        let mut tx_single_sum = 0i64;
        let t2 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            for &k in &keys {
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(k))
                    .unwrap();
                let hit = stmt
                    .try_stream_point_fast(|_, v| {
                        if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                            tx_single_sum += n;
                        }
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(hit, Some(true));
            }
        }
        let txn_single_ns = t2.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;

        let mut tx_batch_sum = 0i64;
        let t3 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, v| {
                    if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                        tx_batch_sum += n;
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        }
        let txn_batch_ns = t3.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;
        conn.execute("COMMIT").unwrap();
        assert_eq!(tx_batch_sum, tx_single_sum);
        assert_eq!(tx_batch_sum, batch_sum);
        assert_eq!(stmt.metrics().insn_executed, insns_before);

        eprintln!(
            "[W3-1 bench rowid 8192r/64k] auto: single={auto_single_ns:.1} ns/q, batch={auto_batch_ns:.1} ns/q ({:.2}x) | txn: single={txn_single_ns:.1} ns/q, batch={txn_batch_ns:.1} ns/q ({:.2}x)",
            auto_single_ns / auto_batch_ns,
            txn_single_ns / txn_batch_ns,
        );
    }

    // 2. Multi-leaf `UniqueIntBe8` table (Postgres `pgbench_accounts` shape).
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bench-unique.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(PostgresDialect::new())),
        )
        .unwrap();
        let conn = connect(&db);
        conn.execute(
            "CREATE TABLE pgbench_accounts (aid INT PRIMARY KEY, bid INT, abalance INT, filler CHAR(84))",
        )
        .unwrap();
        conn.execute("BEGIN").unwrap();
        let mut ins = conn
            .prepare("INSERT INTO pgbench_accounts VALUES ($1, 1, $2, $3)")
            .unwrap();
        let pad = "pppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppp";
        for i in 1..=N_ROWS {
            ins.reset().unwrap();
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(i * 5))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::build_text(pad))
                .unwrap();
            ins.run_ignore_rows().unwrap();
        }
        conn.execute("COMMIT").unwrap();

        let mut stmt = conn
            .prepare("SELECT abalance FROM pgbench_accounts WHERE aid = $1")
            .unwrap();
        let _ = run_point(&mut stmt, 1);
        stmt.reset().unwrap();
        let insns_before = stmt.metrics().insn_executed;

        assert_eq!(
            stmt.try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
                .unwrap(),
            Some(BATCH_LEN)
        );
        let alloc_auto = allocations_in(|| {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        });
        assert_eq!(
            alloc_auto, 0,
            "multi-leaf UniqueIntBe8 autocommit batch allocated"
        );

        let mut single_sum = 0i64;
        let t0 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            for &k in &keys {
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(k))
                    .unwrap();
                let hit = stmt
                    .try_stream_point_fast(|_, v| {
                        if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                            single_sum += n;
                        }
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(hit, Some(true));
            }
        }
        let auto_single_ns = t0.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;

        let mut batch_sum = 0i64;
        let t1 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, v| {
                    if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                        batch_sum += n;
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        }
        let auto_batch_ns = t1.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;
        assert_eq!(batch_sum, single_sum);

        conn.set_isolation(Level::RepeatableRead);
        conn.execute("BEGIN").unwrap();
        let _ = stmt
            .try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
            .unwrap();
        let alloc_txn = allocations_in(|| {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        });
        assert_eq!(
            alloc_txn, 0,
            "multi-leaf UniqueIntBe8 explicit-txn batch allocated"
        );

        let mut tx_single_sum = 0i64;
        let t2 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            for &k in &keys {
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(k))
                    .unwrap();
                let hit = stmt
                    .try_stream_point_fast(|_, v| {
                        if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                            tx_single_sum += n;
                        }
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(hit, Some(true));
            }
        }
        let txn_single_ns = t2.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;

        let mut tx_batch_sum = 0i64;
        let t3 = std::time::Instant::now();
        for _ in 0..ROUNDS {
            let found = stmt
                .try_stream_point_batch_fast(&keys, |_, _, v| {
                    if let ValueRef::Numeric(amphora_engine::Numeric::Integer(n)) = v {
                        tx_batch_sum += n;
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(found, Some(BATCH_LEN));
        }
        let txn_batch_ns = t3.elapsed().as_nanos() as f64 / (ROUNDS * BATCH_LEN) as f64;
        conn.execute("COMMIT").unwrap();
        assert_eq!(tx_batch_sum, tx_single_sum);
        assert_eq!(tx_batch_sum, batch_sum);
        assert_eq!(stmt.metrics().insn_executed, insns_before);

        eprintln!(
            "[W3-1 bench UniqueIntBe8 8192r/64k] auto: single={auto_single_ns:.1} ns/q, batch={auto_batch_ns:.1} ns/q ({:.2}x) | txn: single={txn_single_ns:.1} ns/q, batch={txn_batch_ns:.1} ns/q ({:.2}x)",
            auto_single_ns / auto_batch_ns,
            txn_single_ns / txn_batch_ns,
        );
    }
}

/// W3-1 (`REV-W3-1-CLAUDE` P4, `T-T1.3.1`): when a batch visitor refuses mid-batch after seeing at
/// least one row from an undurable commit (in both autocommit `SyncMode::Off` and explicit `BEGIN`
/// deferred/OFF), durability bookkeeping (`last_dependency_ts` and `unflushed_external` so a later
/// `FULL` read waits for what was revealed) must already be recorded before the error unwinds.
#[test]
fn batch_visitor_refusal_mid_batch_preserves_durability_bookkeeping() {
    for in_txn in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn) = open(&dir);
        let storage = conn.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();

        let r_off = connect(&db);
        r_off.set_sync_mode(SyncMode::Off);
        let mut off_stmt = warm(&r_off);
        off_stmt.reset().unwrap();
        let r_full = connect(&db);
        let mut full_stmt = warm(&r_full);

        let w = connect(&db);
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET s = 'partial-off' WHERE id = 1")
            .unwrap();
        let ts = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < ts,
            "in_txn={in_txn}: non-vacuity: deferred commit starts undurable"
        );
        assert!(
            r_off.last_dependency_ts() < ts,
            "in_txn={in_txn}: non-vacuity: reader starts below ts"
        );

        if in_txn {
            r_off.execute("BEGIN").unwrap();
        }
        let mut saw_updated = false;
        let err = off_stmt.try_stream_point_batch_fast(&[1, 2, 3], |k_idx, c_idx, val| {
            if k_idx == 0 && c_idx == 3 {
                if let ValueRef::Text(t) = val {
                    saw_updated = t.as_str() == "partial-off";
                }
            }
            if k_idx == 1 && c_idx == 0 {
                return Err(LimboError::InternalError("refuse mid-batch".into()));
            }
            Ok(())
        });
        assert!(
            matches!(err, Err(LimboError::InternalError(_))),
            "in_txn={in_txn}: visitor refusal must propagate, got {err:?}"
        );
        assert!(
            saw_updated,
            "in_txn={in_txn}: non-vacuity: visitor saw the undurable update on row 1"
        );
        assert!(
            r_off.last_dependency_ts() >= ts,
            "in_txn={in_txn}: partial batch must advance last_dependency_ts ({}) >= ts ({ts})",
            r_off.last_dependency_ts()
        );
        if in_txn {
            r_off.execute("ROLLBACK").unwrap();
        }

        // At SyncMode::Off, revealing row 1 to a refusing visitor must also record
        // unflushed_external so a subsequent FULL reader sees 'partial-off' (T-T1.3.1).
        let (full_rows, _) = run_point(&mut full_stmt, 1);
        assert_eq!(
            full_rows[0][3],
            format!("{:?}", Value::from_text("partial-off")),
            "in_txn={in_txn}: FULL reader after refusing OFF batch must see revealed undurable row"
        );
    }
}

/// Deterministic `MemoryIO` wrapper with a test-controlled monotonic clock for timeout tests
/// (`CLAUDE.md §4`, `tests-assert-behaviour`: zero wall-clock sleeps).
struct SteppableClockIO {
    inner: amphora_engine::MemoryIO,
    now_nanos: Arc<std::sync::atomic::AtomicU64>,
}

impl amphora_engine::Clock for SteppableClockIO {
    fn current_time_monotonic(&self) -> amphora_engine::MonotonicInstant {
        amphora_engine::MonotonicInstant::from_nanos(u128::from(
            self.now_nanos.load(Ordering::Acquire),
        ))
    }

    fn current_time_wall_clock(&self) -> amphora_engine::WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl amphora_engine::IO for SteppableClockIO {
    fn open_file(
        &self,
        path: &str,
        flags: amphora_engine::OpenFlags,
        direct: bool,
    ) -> amphora_engine::Result<Arc<dyn amphora_engine::File>> {
        self.inner.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> amphora_engine::Result<()> {
        self.inner.remove_file(path)
    }

    fn step(&self) -> amphora_engine::Result<()> {
        self.inner.step()
    }

    fn file_id(&self, path: &str) -> amphora_engine::Result<amphora_engine::io::FileId> {
        self.inner.file_id(path)
    }
}

/// W3-1 (`REV-W3-1-CLAUDE` P4, `AC-NS.2.1`): an armed query timeout (connection timeout or
/// per-statement override) is checked per wave across multi-wave batches for both `rowid` and
/// `UniqueIntBe8` routes, in autocommit and explicit `BEGIN`, aborting with `LimboError::Interrupt`
/// as soon as the monotonic deadline passes.
#[test]
fn batch_point_lookup_enforces_query_timeout_per_wave() {
    let now_nanos = Arc::new(std::sync::atomic::AtomicU64::new(1_000_000_000));
    let io: Arc<dyn amphora_engine::IO> = Arc::new(SteppableClockIO {
        inner: amphora_engine::MemoryIO::new(),
        now_nanos: Arc::clone(&now_nanos),
    });
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute(
        "CREATE TABLE a(id INTEGER PRIMARY KEY, aid INTEGER NOT NULL, bal INTEGER) STRICT",
    )
    .unwrap();
    conn.execute("CREATE UNIQUE INDEX a_aid ON a(aid)").unwrap();
    for i in 1..=200 {
        conn.execute(format!(
            "INSERT INTO a VALUES ({i}, {}, {})",
            i + 1000,
            i * 5
        ))
        .unwrap();
    }

    let rowid_keys: Vec<i64> = (1..=200).collect();
    let idx_keys: Vec<i64> = (1001..=1200).collect();

    for (label, sql, keys) in [
        ("rowid", "SELECT bal FROM a WHERE id = ?", &rowid_keys),
        (
            "unique_int_be8",
            "SELECT bal FROM a WHERE aid = ?",
            &idx_keys,
        ),
    ] {
        for in_txn in [false, true] {
            let mut stmt = conn.prepare(sql).unwrap();
            stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(keys[0]))
                .unwrap();
            let _ = stmt.run_collect_rows().unwrap();
            stmt.reset().unwrap();

            // 1. Positive timeout not yet reached -> full 200-key batch completes fast.
            conn.set_query_timeout(Duration::from_millis(5));
            if in_txn {
                conn.execute("BEGIN").unwrap();
            }
            let ok = stmt
                .try_stream_point_batch_fast(keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(
                ok,
                Some(200),
                "{label} in_txn={in_txn}: unexpired timeout must serve all 200 keys"
            );

            // 2. Clock advances past 5 ms deadline during wave 0 -> wave 1 aborts with Interrupt.
            let mut keys_seen = 0usize;
            let mut jumped = false;
            let err = stmt.try_stream_point_batch_fast(keys, |k_idx, c_idx, _| {
                if c_idx == 0 {
                    keys_seen += 1;
                }
                if k_idx == 0 && c_idx == 0 && !jumped {
                    jumped = true;
                    now_nanos.fetch_add(10_000_000, Ordering::Release);
                }
                Ok(())
            });
            assert!(
                matches!(err, Err(LimboError::Interrupt)),
                "{label} in_txn={in_txn}: expired per-wave timeout must abort with Interrupt, got {err:?}"
            );
            assert!(
                keys_seen > 0 && keys_seen < keys.len(),
                "{label} in_txn={in_txn}: timeout must stop mid-batch after wave 0, saw {keys_seen}/{}",
                keys.len()
            );
            stmt.reset().unwrap();

            // 3. Per-statement override also aborts mid-batch when deadline passes.
            conn.set_query_timeout(Duration::ZERO);
            stmt.set_query_timeout_override(Some(Some(Duration::from_millis(2))));
            let mut override_seen = 0usize;
            let mut jumped2 = false;
            let err2 = stmt.try_stream_point_batch_fast(keys, |k_idx, c_idx, _| {
                if c_idx == 0 {
                    override_seen += 1;
                }
                if k_idx == 0 && c_idx == 0 && !jumped2 {
                    jumped2 = true;
                    now_nanos.fetch_add(5_000_000, Ordering::Release);
                }
                Ok(())
            });
            assert!(
                matches!(err2, Err(LimboError::Interrupt)),
                "{label} in_txn={in_txn}: expired timeout override must abort with Interrupt, got {err2:?}"
            );
            assert!(
                override_seen > 0 && override_seen < keys.len(),
                "{label} in_txn={in_txn}: override timeout must stop mid-batch, saw {override_seen}/{}",
                keys.len()
            );
            stmt.reset().unwrap();

            // 4. Zero timeout override declines fast path so VDBE interrupts immediately.
            stmt.set_query_timeout_override(Some(Some(Duration::ZERO)));
            assert_eq!(
                stmt.try_stream_point_batch_fast(keys, |_, _, _| Ok(()))
                    .unwrap(),
                None,
                "{label} in_txn={in_txn}: zero timeout override must decline fast path"
            );
            stmt.reset().unwrap();

            if in_txn {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
    conn.set_query_timeout(Duration::ZERO);
}

/// W3-2-FIX (W3-WIRE-10M seam): sparse parameter queries (`WHERE id = ?2`) MUST decline
/// both `try_stream_point_batch_fast` and `try_stream_point_batch_fast_in_burst` (`Ok(None)`),
/// single-key `DirectPlan::PointSelect` (`try_stream_point_fast`) must honor `?2` identically to
/// VDBE, and binding only parameter 1 must return 0 rows (never fabricate rows) across both
/// SQLite (`Rowid`) and PostgreSQL (`UniqueIntBe8`, where `pg-analysis` lowers `$n` to `?n`).
#[test]
fn sparse_parameter_index_declines_point_batch_fast_and_in_burst() {
    for is_pg in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse_param.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let opts = if is_pg {
            OpenOptions::new(Arc::new(PostgresDialect::new()))
        } else {
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true))
        };
        let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
        let conn = connect(&db);
        let pk = if is_pg {
            "INT PRIMARY KEY"
        } else {
            "INTEGER PRIMARY KEY"
        };
        conn.execute(format!("CREATE TABLE t (id {pk}, v TEXT)"))
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')")
            .unwrap();

        let mut stmt = conn.prepare("SELECT v FROM t WHERE id = ?2").unwrap();
        assert_eq!(
            stmt.parameters_count(),
            2,
            "is_pg={is_pg}: sparse ?2 must report parameters_count() == 2"
        );

        // Warm schema cookie via one VDBE lookup with param 2 bound.
        stmt.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(1))
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            rows.len(),
            1,
            "is_pg={is_pg}: binding param 2 on WHERE id = ?2 must return 1 row"
        );
        stmt.reset().unwrap();

        // Warm single-key DirectPlan::PointSelect must read param 2 accurately.
        let mut streamed_val = None;
        let streamed = stmt
            .try_stream_point_fast(|col_idx, val| {
                assert_eq!(col_idx, 0);
                if let ValueRef::Text(t) = val {
                    streamed_val = Some(t.as_str().to_string());
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            streamed,
            Some(true),
            "is_pg={is_pg}: warm single-key PointSelect must serve ?2"
        );
        assert_eq!(streamed_val.as_deref(), Some("one"));

        assert_eq!(
            stmt.try_stream_point_batch_fast(&[1, 2, 3], |_, _, _| Ok(()))
                .unwrap(),
            None,
            "is_pg={is_pg}: sparse ?2 must decline try_stream_point_batch_fast"
        );
        let burst = conn.begin_read_burst().unwrap().unwrap();
        assert_eq!(
            stmt.try_stream_point_batch_fast_in_burst(&burst, &[1, 2, 3], |_, _, _| Ok(()))
                .unwrap(),
            None,
            "is_pg={is_pg}: sparse ?2 must decline try_stream_point_batch_fast_in_burst"
        );
        assert!(burst.finish().unwrap().is_none());

        // Single-frame step with only parameter 1 bound (parameter 2 stays NULL) must return 0 rows.
        stmt.clear_bindings();
        stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(1))
            .unwrap();
        assert_eq!(
            stmt.try_stream_point_fast(|_, _| Ok(())).unwrap(),
            None,
            "is_pg={is_pg}: unbound ?2 must decline try_stream_point_fast"
        );
        let empty = stmt.run_collect_rows().unwrap();
        assert!(
            empty.is_empty(),
            "is_pg={is_pg}: binding only param 1 on WHERE id = ?2 must return 0 rows, got {empty:?}"
        );
    }
}

/// W3-2-FIX (W3-WIRE-10M seam): `try_stream_point_batch_fast_in_burst` executes a 64-key AMAC
/// batch directly on `burst`'s pinned durable snapshot with ZERO redo flushes and ZERO warm heap
/// allocations even while an undurable deferred concurrent writer commit is in flight, across
/// both SQLite (`Rowid`) and PostgreSQL (`UniqueIntBe8`), and declines invalid bursts cleanly.
#[test]
fn point_batch_fast_in_burst_lock_free_under_undurable_concurrent_writer() {
    for is_pg in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("burst_batch.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let opts = if is_pg {
            OpenOptions::new(Arc::new(PostgresDialect::new()))
        } else {
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true))
        };
        let db = Database::open(io, path.to_str().unwrap(), opts).unwrap();
        let writer = connect(&db);
        let reader = connect(&db);
        let other = connect(&db);
        let pk = if is_pg {
            "INT PRIMARY KEY"
        } else {
            "INTEGER PRIMARY KEY"
        };
        writer
            .execute(format!("CREATE TABLE kv (id {pk}, v INT NOT NULL)"))
            .unwrap();
        writer.execute("BEGIN").unwrap();
        for id in 1..=128i64 {
            writer
                .execute(format!("INSERT INTO kv VALUES ({id}, {})", id * 10))
                .unwrap();
        }
        writer.execute("COMMIT").unwrap();

        let sql = if is_pg {
            "SELECT v FROM kv WHERE id = $1"
        } else {
            "SELECT v FROM kv WHERE id = ?1"
        };
        let mut stmt = reader.prepare(sql).unwrap();
        // Warm schema cookie + route cache + row buffer.
        stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(1))
            .unwrap();
        assert_eq!(stmt.run_collect_rows().unwrap().len(), 1);
        stmt.reset().unwrap();

        // 64 keys: 48 hits + 16 misses interleaved, including key 1.
        let keys: Vec<i64> = (0..64i64)
            .map(|i| if i % 4 == 3 { 1000 + i } else { i * 2 + 1 })
            .collect();
        let expected: Vec<(usize, i64)> = keys
            .iter()
            .enumerate()
            .filter_map(|(idx, &k)| (1..=128).contains(&k).then_some((idx, k * 10)))
            .collect();

        // Warm batch path once, then verify ZERO heap allocations on warm unversioned burst.
        {
            let warm_burst = reader.begin_read_burst().unwrap().unwrap();
            let served = stmt
                .try_stream_point_batch_fast_in_burst(&warm_burst, &keys, |_, _, _| Ok(()))
                .unwrap();
            assert_eq!(served, Some(expected.len()));
            assert!(warm_burst.finish().unwrap().is_none());

            let unversioned_burst = reader.begin_read_burst().unwrap().unwrap();
            let unversioned_allocs = allocations_in(|| {
                let served = stmt
                    .try_stream_point_batch_fast_in_burst(&unversioned_burst, &keys, |_, _, _| {
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(served, Some(expected.len()));
            });
            assert!(unversioned_burst.finish().unwrap().is_none());
            assert_eq!(
                unversioned_allocs, 0,
                "is_pg={is_pg}: warm unversioned burst batch must perform ZERO heap allocations"
            );
        }

        // Start an undurable deferred commit on `writer` modifying id=1 WITHOUT syncing!
        writer.set_versioned_deferred_sync(true);
        writer
            .execute("UPDATE kv SET v = 999999 WHERE id = 1")
            .unwrap();
        let undurable_ts = writer.last_versioned_commit_ts();
        assert!(undurable_ts > 0);

        let storage = reader.versioned_storage().unwrap();
        let flushes_before = storage.log_counters().flushes;

        // First burst after `writer` turned row id=1 versioned warms `cache.scratch` and
        // `fast_point_row` once for MVCC fallback while still performing ZERO redo flushes.
        {
            let mvcc_warm_burst = reader.begin_read_burst().unwrap().unwrap();
            let mut got_warm: Vec<(usize, i64)> = Vec::with_capacity(expected.len());
            let served = stmt
                .try_stream_point_batch_fast_in_burst(
                    &mvcc_warm_burst,
                    &keys,
                    |k_idx, col_idx, val| {
                        assert_eq!(col_idx, 0);
                        let ValueRef::Numeric(Numeric::Integer(v)) = val else {
                            panic!("expected integer value");
                        };
                        got_warm.push((k_idx, v));
                        Ok(())
                    },
                )
                .unwrap();
            assert_eq!(served, Some(expected.len()));
            assert_eq!(got_warm, expected);
            assert!(mvcc_warm_burst.finish().unwrap().is_none());
            assert_eq!(
                storage.log_counters().flushes,
                flushes_before,
                "is_pg={is_pg}: first versioned burst batch must perform ZERO redo flushes"
            );
        }

        // Steady-state 64-key burst while `writer`'s undurable versioned row is STILL active:
        // must see pre-undurable durable snapshot (`id=1 -> 10`, NOT `999999`), execute 0 redo
        // flushes, perform ZERO heap allocations, and return `finish() == Ok(None)`.
        let mut got: Vec<(usize, i64)> = Vec::with_capacity(expected.len());
        let burst = reader.begin_read_burst().unwrap().unwrap();
        let allocs = allocations_in(|| {
            let served = stmt
                .try_stream_point_batch_fast_in_burst(&burst, &keys, |k_idx, col_idx, val| {
                    assert_eq!(col_idx, 0);
                    let ValueRef::Numeric(Numeric::Integer(v)) = val else {
                        panic!("expected integer value");
                    };
                    got.push((k_idx, v));
                    Ok(())
                })
                .unwrap();
            assert_eq!(served, Some(expected.len()));
        });
        assert_eq!(
            storage.log_counters().flushes,
            flushes_before,
            "is_pg={is_pg}: burst batch must perform ZERO redo flushes under undurable writer"
        );
        assert!(
            burst.finish().unwrap().is_none(),
            "is_pg={is_pg}: durable burst batch must need no durability wait"
        );
        assert_eq!(
            got, expected,
            "is_pg={is_pg}: burst batch must return exact durable snapshot values in strict order"
        );
        assert_eq!(
            allocs, 0,
            "is_pg={is_pg}: warm versioned burst batch must perform ZERO heap allocations"
        );

        // Negative guard: another connection's burst MUST decline (even on empty `&[]`).
        let other_burst = other.begin_read_burst().unwrap().unwrap();
        assert_eq!(
            stmt.try_stream_point_batch_fast_in_burst(&other_burst, &keys, |_, _, _| Ok(()))
                .unwrap(),
            None
        );
        assert_eq!(
            stmt.try_stream_point_batch_fast_in_burst(&other_burst, &[], |_, _, _| Ok(()))
                .unwrap(),
            None
        );
        assert!(other_burst.finish().unwrap().is_none());

        // Sync writer's deferred commit; a fresh burst now sees `id=1 -> 999999`.
        storage.sync_through(undurable_ts).unwrap();
        writer.set_versioned_deferred_sync(false);
        let burst2 = reader.begin_read_burst().unwrap().unwrap();
        let mut seen_key1 = None;
        let served2 = stmt
            .try_stream_point_batch_fast_in_burst(&burst2, &[1], |_, _, val| {
                if let ValueRef::Numeric(Numeric::Integer(v)) = val {
                    seen_key1 = Some(v);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(served2, Some(1));
        assert_eq!(seen_key1, Some(999_999));
        assert!(burst2.finish().unwrap().is_none());
    }
}
