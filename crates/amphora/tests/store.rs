//! The store's pipeline (CP-T1.1, AC-T1.1.1: the conversation store drops no update and serves
//! reads without waiting on writes), on a small engine of keyed events over Turso.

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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use amphora::db::Db;
use amphora::store::{
    Checkpointed, Config, Engine, Flush, ForReaders, Opener, Refused, Store, Upkept,
};
use amphora_engine::Value;

struct Events {
    db: Db,
    /// The upkeep to answer next, for a test of what readers do around it.
    next: Arc<std::sync::Mutex<Vec<ForReaders>>>,
}

struct Row {
    key: String,
    seq: i64,
    text: String,
}

const INSERT: &str = "INSERT INTO events (key, seq, text) VALUES (?1, ?2, ?3)";
const COUNT: &str = "SELECT count(*) FROM events WHERE key = ?1";

impl Engine for Events {
    type Row = Row;
    type Reader = Db;

    fn key(row: &Row) -> &str {
        &row.key
    }

    fn row_bytes(row: &Row) -> usize {
        std::mem::size_of::<Row>()
            .saturating_add(row.key.capacity())
            .saturating_add(row.text.capacity())
    }

    fn apply(&mut self, rows: &[Row]) -> anyhow::Result<usize> {
        self.db.transaction(|db| insert(db, rows))?;
        Ok(rows.len())
    }

    fn apply_batches(&mut self, rows: &[Row], ends: &[usize]) -> anyhow::Result<(usize, usize)> {
        let mut start = 0;
        let batches = ends.iter().map(|&end| {
            let batch = &rows[start..end];
            start = end;
            batch
        });
        let mut written = 0;
        let committed = self.db.transaction_while_room(batches, |db, batch| {
            insert(db, batch)?;
            written += batch.len();
            Ok(())
        })?;
        Ok((committed, written))
    }

    fn flusher(&self) -> Option<Flush> {
        Some(self.db.flusher())
    }

    fn opener(&self) -> Option<Opener<Db>> {
        Some(self.db.opener())
    }

    fn checkpoint(reader: &mut Db) -> anyhow::Result<Checkpointed> {
        reader.checkpoint()
    }

    // As Amphora's own engine (`database::Local`): the store sees what its log holds uncopied.
    fn uncopied(reader: &mut Db) -> anyhow::Result<Option<Checkpointed>> {
        Ok(Some(reader.uncopied()))
    }

    fn restart_log(&mut self) -> anyhow::Result<bool> {
        self.db.restart_log()
    }

    fn upkeep(&mut self, _quiet: bool) -> anyhow::Result<Upkept> {
        let readers = self.next.lock().unwrap().pop().unwrap_or_default();
        Ok(Upkept {
            again_in: Some(Duration::from_millis(20)),
            readers,
        })
    }
}

fn insert(db: &mut Db, rows: &[Row]) -> anyhow::Result<()> {
    for r in rows {
        let params = [
            Value::from_text(r.key.clone()),
            Value::from_i64(r.seq),
            Value::from_text(r.text.clone()),
        ];
        db.query(INSERT, params, |_| Ok(true))?;
    }
    Ok(())
}

fn count_on(db: &mut Db, key: &str) -> anyhow::Result<i64> {
    let mut n = 0;
    db.query(COUNT, [Value::from_text(key.to_owned())], |r| {
        n = r.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(true)
    })?;
    Ok(n)
}

struct Lab {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
    store: Store<Events>,
    next: Arc<std::sync::Mutex<Vec<ForReaders>>>,
}

fn lab(config: Config, flush: Option<Flush>) -> Lab {
    lab_keeping(config, |_| flush, None)
}

/// A lab whose writer keeps `pages` pages in memory (None: Amphora's default), flushed as `flush`
/// says given the database (None: the engine's own flusher).
fn lab_keeping(
    config: Config,
    flush: impl FnOnce(&Db) -> Option<Flush>,
    pages: Option<i64>,
) -> Lab {
    lab_set(config, flush, |db| {
        if let Some(pages) = pages {
            db.keep_pages(pages).unwrap();
        }
    })
}

/// A lab whose writer is as `set` makes it.
fn lab_set(
    config: Config,
    flush: impl FnOnce(&Db) -> Option<Flush>,
    set: impl FnOnce(&mut Db),
) -> Lab {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.db");
    let mut db = Db::open(&path).unwrap();
    set(&mut db);
    // A row of negative seq can't be written: a batch that holds one fails.
    db.exec("CREATE TABLE events (key TEXT, seq INTEGER CHECK (seq >= 0), text TEXT); CREATE INDEX by_key ON events (key, seq)")
        .unwrap();
    let flush = flush(&db);
    let next = Arc::new(std::sync::Mutex::new(Vec::new()));
    let engine = Events {
        db,
        next: next.clone(),
    };
    let store = Store::start_with(engine, config, flush).unwrap();
    Lab {
        _dir: dir,
        path,
        store,
        next,
    }
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn row(key: &str, seq: i64) -> Row {
    Row {
        key: key.to_owned(),
        seq,
        text: format!("event {seq} of {key}"),
    }
}

fn count(store: &Store<Events>, key: &str) -> i64 {
    let (k, w) = (key.to_owned(), key.to_owned());
    store
        .read(
            Some(key),
            soon(),
            move |r| count_on(r, &k),
            move |e| count_on(&mut e.db, &w),
        )
        .unwrap()
}

/// What is put is read back by its key at once: a read waits for its key's writes handed over
/// before it, and no longer.
fn rows_in(db: &Db) -> i64 {
    let mut n = 0;
    db.query("SELECT count(*) FROM t", [], |r| {
        n = r.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(true)
    })
    .unwrap();
    n
}

/// Decision 45 (lane B18): one slow reader never holds up a write. Do: commit 10 rows, open a
/// read transaction on a reader and leave it open, start the log again on the writer, and commit
/// 50 rows past it. Expect: the restart happens with the read still open (the writer switches to
/// the log's free segment), a new reader reads all 60 rows, and the open read still reads the 10
/// committed before it began.
#[test]
fn d45_a_reader_that_never_finishes_holds_up_no_restart_and_no_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slow.db");
    let mut writer = Db::open(&path).unwrap();
    writer.exec("CREATE TABLE t (n INTEGER)").unwrap();
    for n in 0..10 {
        writer.exec(&format!("INSERT INTO t VALUES ({n})")).unwrap();
    }
    let slow = writer.reader().unwrap();
    slow.exec("BEGIN").unwrap();
    assert_eq!(rows_in(&slow), 10);
    assert!(
        writer.restart_log().unwrap(),
        "the writer starts the log again with a read under way"
    );
    for n in 10..60 {
        writer.exec(&format!("INSERT INTO t VALUES ({n})")).unwrap();
    }
    assert_eq!(
        rows_in(&writer.reader().unwrap()),
        60,
        "a new read sees every commit"
    );
    assert_eq!(rows_in(&slow), 10, "the open read keeps its snapshot");
    slow.exec("COMMIT").unwrap();
    assert_eq!(rows_in(&slow), 60);
}

/// Decision 45 (Ada, 2026-11-24: one slow read never holds up a write; lane B27). Do: on a store
/// whose log's bound is 64 frames, its room 512 a segment, hold a read in a transaction of its own
/// and put rows until the log has filled its room with that read on the segment it closed; then let
/// the read go on to pages it had not read. The same with a room the rows never fill. Expect: every
/// row durable and read back at once throughout, and each of the log's two files within its room and
/// one turn's frames; the slow read answered that its snapshot is too old, and answered whole when
/// asked again; with room to spare, the slow read answered from its own snapshot.
#[test]
fn d45_a_slow_read_gives_way_when_the_logs_room_is_full() {
    use amphora_engine::{CompletionError, LimboError};
    for (room, ended) in [(512u64, true), (1 << 20, false)] {
        let lab = lab_set(
            Config {
                log_frames: 64,
                checkpoint_every: Duration::from_millis(1),
                ..Config::default()
            },
            |_| None,
            |db| db.keep_log(room),
        );
        for batch in 0..20 {
            let rows = (0..100).map(|n| row("slow", batch * 100 + n)).collect();
            lab.store.put(rows).unwrap();
        }
        lab.store.sync(soon()).unwrap();
        let (begun, is_begun) = std::sync::mpsc::channel::<()>();
        let (go_on, goes_on) = std::sync::mpsc::channel::<()>();
        let store = lab.store.clone();
        let slow = std::thread::spawn(move || {
            store.read(
                Some("slow"),
                Instant::now() + Duration::from_secs(120),
                move |r| {
                    r.exec("BEGIN")?;
                    r.query("SELECT seq FROM events WHERE rowid = 1", [], |_| Ok(true))?;
                    begun.send(())?;
                    goes_on.recv_timeout(Duration::from_secs(100))?;
                    let mut text = 0;
                    let read = r.query("SELECT sum(length(text)) FROM events", [], |r| {
                        text = r.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
                        Ok(true)
                    });
                    // A read the log's owner ended has ended its transaction too.
                    if read.is_ok() {
                        r.exec("COMMIT")?;
                    }
                    Ok(read.map(|_| text))
                },
                |_| Err(anyhow::anyhow!("the writer read")),
            )
        });
        is_begun.recv_timeout(Duration::from_secs(30)).unwrap();
        let files = ["-wal", "-wal2"].map(|suffix| {
            let mut p = lab.path.clone().into_os_string();
            p.push(suffix);
            std::path::PathBuf::from(p)
        });
        let mut most = 0;
        for seq in 0..1500 {
            lab.store.put(vec![row("fast", seq)]).unwrap();
            if seq % 3 == 0 {
                lab.store.sync(soon()).unwrap();
            }
            if seq % 30 == 0 {
                assert_eq!(count(&lab.store, "fast"), seq + 1);
                for file in &files {
                    most = most.max(std::fs::metadata(file).map_or(0, |m| m.len()));
                }
            }
        }
        lab.store.sync(soon()).unwrap();
        assert_eq!(count(&lab.store, "fast"), 1500);
        go_on.send(()).unwrap();
        let read = slow.join().unwrap().unwrap();
        if ended {
            let error = read.expect_err("the slow read kept the log past its room");
            assert!(
                error.chain().any(|cause| matches!(
                    cause.downcast_ref::<LimboError>(),
                    Some(
                        LimboError::SnapshotTooOld
                            | LimboError::CompletionError(CompletionError::SnapshotTooOld)
                    )
                )),
                "{error:#}"
            );
            assert!(
                most <= 32 + (room + 64) * (24 + 4096),
                "a file of the log grew to {most} bytes"
            );
        } else {
            let own: i64 = (0..2000)
                .map(|n| i64::try_from(format!("event {n} of slow").len()).unwrap())
                .sum();
            assert_eq!(read.unwrap(), own, "the slow read's own snapshot");
        }
        assert_eq!(count(&lab.store, "slow"), 2000);
    }
}

#[test]
fn what_is_put_is_read_back_by_its_key_at_once() {
    let lab = lab(Config::default(), None);
    for seq in 0..50 {
        lab.store.put(vec![row("a", seq)]).unwrap();
        assert_eq!(count(&lab.store, "a"), seq + 1);
    }
    assert_eq!(count(&lab.store, "b"), 0);
}

/// A read isn't held by a busy writer: it runs on its own connection, on its caller's thread, and
/// is answered while the writer is still held by a job of its own.
#[test]
fn a_read_is_not_held_by_a_busy_writer() {
    let lab = lab(Config::default(), None);
    lab.store.put(vec![row("a", 1)]).unwrap();
    lab.store.sync(soon()).unwrap();
    let busy = lab.store.clone();
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let job = std::thread::spawn(move || {
        busy.run(soon(), move |_| {
            started_tx.send(()).unwrap();
            // Held until the read below has been answered.
            done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        })
    });
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(count(&lab.store, "a"), 1);
    assert!(
        !job.is_finished(),
        "the read was answered only once the writer let go"
    );
    done_tx.send(()).unwrap();
    job.join().unwrap().unwrap();
}

/// A read of what is committed doesn't wait for writes handed over and not yet committed: it
/// answers while the writer is held, with what was committed before.
#[test]
fn a_read_of_what_is_committed_waits_for_no_write() {
    let lab = lab(Config::default(), None);
    lab.store.put(vec![row("a", 1)]).unwrap();
    assert_eq!(count(&lab.store, "a"), 1);
    let busy = lab.store.clone();
    let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let job = std::thread::spawn(move || {
        busy.run(soon(), move |_| {
            held_tx.send(()).unwrap();
            go_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        })
    });
    held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    // Handed over, not committed: the writer is held.
    lab.store.put(vec![row("a", 2)]).unwrap();
    let committed = lab
        .store
        .read_committed(soon(), |r| count_on(r, "a"), |e| count_on(&mut e.db, "a"))
        .unwrap();
    assert_eq!(committed, 1);
    assert!(!job.is_finished(), "the read waited for the writer");
    go_tx.send(()).unwrap();
    job.join().unwrap().unwrap();
    assert_eq!(count(&lab.store, "a"), 2);
}

/// A sync waits for a flush begun after its commit; a read of what was committed doesn't.
#[test]
fn a_sync_waits_for_a_flush_begun_after_its_commit_and_a_read_does_not() {
    let flushes = Arc::new(AtomicUsize::new(0));
    let counted = flushes.clone();
    let slow: Flush = Box::new(move || {
        let until = Instant::now() + Duration::from_millis(250);
        while Instant::now() < until {
            std::thread::park_timeout(until - Instant::now());
        }
        counted.fetch_add(1, Ordering::Relaxed);
        Ok(())
    });
    let lab = lab(Config::default(), Some(slow));
    let began = Instant::now();
    lab.store.put(vec![row("a", 1)]).unwrap();
    assert_eq!(count(&lab.store, "a"), 1);
    assert!(
        began.elapsed() < Duration::from_millis(200),
        "the read waited for a flush: {:?}",
        began.elapsed()
    );
    lab.store.sync(soon()).unwrap();
    assert!(
        began.elapsed() >= Duration::from_millis(250),
        "the sync didn't wait for a flush: {:?}",
        began.elapsed()
    );
    assert!(flushes.load(Ordering::Relaxed) >= 1);
}

/// A batch's ticket is durable once a flush begun after its batch's commit ends, not before.
#[test]
fn a_ticket_is_durable_once_a_flush_begun_after_its_commit_ends() {
    let began = Instant::now();
    let slow: Flush = Box::new(move || {
        let until = Instant::now() + Duration::from_millis(250);
        while Instant::now() < until {
            std::thread::park_timeout(until - Instant::now());
        }
        Ok(())
    });
    let lab = lab(Config::default(), Some(slow));
    let ticket = lab.store.put(vec![row("a", 1)]).unwrap();
    lab.store.durable(&ticket, soon()).unwrap();
    assert!(
        began.elapsed() >= Duration::from_millis(250),
        "the ticket was durable before a flush ended: {:?}",
        began.elapsed()
    );
}

/// A sender of `put_then` is told once its batch is durable, after a flush begun after its commit,
/// and the sender of a batch that fails is told it failed (AC-T1.1.1).
#[test]
fn a_sender_is_told_once_its_batch_is_durable_or_that_it_failed() {
    let began = Instant::now();
    let slow: Flush = Box::new(move || {
        let until = Instant::now() + Duration::from_millis(100);
        while Instant::now() < until {
            std::thread::park_timeout(until - Instant::now());
        }
        Ok(())
    });
    let lab = lab(Config::default(), Some(slow));
    let (tx, rx) = std::sync::mpsc::channel();
    for (n, seq) in [(1, 1), (2, -1)] {
        let tell = tx.clone();
        lab.store
            .put_then(vec![row("a", seq)], soon(), move |answer| {
                tell.send((n, answer, began.elapsed())).unwrap();
            })
            .unwrap();
    }
    let mut told = std::collections::HashMap::new();
    for _ in 0..2 {
        let (n, answer, at) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        told.insert(n, (answer, at));
    }
    assert_eq!(told[&1].0, Ok(()));
    assert!(
        told[&1].1 >= Duration::from_millis(100),
        "told durable before a flush ended: {:?}",
        told[&1].1
    );
    assert_eq!(told[&2].0, Err(Refused::Failed));
    assert_eq!(count(&lab.store, "a"), 1);
}

/// A batch whose commit fails is refused to its sender, nothing of it written; the batches
/// committed with it are kept and made durable (AC-T1.1.1: no update is dropped unsaid).
#[test]
fn a_batch_that_fails_is_refused_to_its_sender_and_the_rest_of_its_commit_is_kept() {
    let lab = lab(Config::default(), None);
    // The writer held by a job while three batches queue behind it: they share one commit.
    let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let busy = lab.store.clone();
    let job = std::thread::spawn(move || {
        busy.run(soon(), move |_| {
            held_tx.send(()).unwrap();
            go_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        })
    });
    held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let first = lab.store.put(vec![row("a", 1), row("a", 2)]).unwrap();
    let bad = lab.store.put(vec![row("a", 3), row("a", -1)]).unwrap();
    let last = lab.store.put(vec![row("b", 1)]).unwrap();
    go_tx.send(()).unwrap();
    job.join().unwrap().unwrap();
    assert_eq!(lab.store.durable(&first, soon()), Ok(()));
    assert_eq!(lab.store.durable(&bad, soon()), Err(Refused::Failed));
    assert_eq!(lab.store.durable(&last, soon()), Ok(()));
    // Not even the failed batch's good row is there.
    assert_eq!(count(&lab.store, "a"), 2);
    assert_eq!(count(&lab.store, "b"), 1);
    assert_eq!(lab.store.counters().failed, 1);
}

/// Do: hand ten batches to a held writer, each a key's 400 rows of 400 bytes (about 45 pages of
/// the table), the writer keeping 200 pages (the fewest a cache keeps). Expect: more than one
/// commit and fewer than ten, each batch durable and whole; with Amphora's default pages, one
/// commit (docs/design/store.md, decision 23; AC-T1.1.1).
#[test]
fn batches_that_outgrow_the_writers_cache_take_more_than_one_commit_each_whole() {
    for (pages, one_commit) in [(Some(200), false), (None, true)] {
        // No row bound in the way: the commits are cut by pages alone.
        let config = Config {
            commit_rows: 100_000,
            ..Config::default()
        };
        let lab = lab_keeping(config, |_| None, pages);
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let busy = lab.store.clone();
        let job = std::thread::spawn(move || {
            busy.run(soon(), move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                Ok(())
            })
        });
        held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let tickets: Vec<_> = (0..10)
            .map(|b| {
                let key = format!("k{b}");
                let rows = (0..400)
                    .map(|seq| Row {
                        key: key.clone(),
                        seq,
                        text: "x".repeat(400),
                    })
                    .collect();
                lab.store.put(rows).unwrap()
            })
            .collect();
        go_tx.send(()).unwrap();
        job.join().unwrap().unwrap();
        for t in &tickets {
            assert_eq!(lab.store.durable(t, soon()), Ok(()));
        }
        for b in 0..10 {
            assert_eq!(count(&lab.store, &format!("k{b}")), 400, "batch {b}");
        }
        let commits = lab.store.counters().commits;
        if one_commit {
            assert_eq!(commits, 1, "a cache that holds them all");
        } else {
            assert!((2..10).contains(&commits), "{commits} commits");
        }
    }
}

/// Do: a transaction over ten batches of about 45 pages each, the connection keeping 200 pages
/// (the fewest a cache keeps); then one over batches whose first alone outgrows the cache. Expect:
/// the first takes more than one batch and fewer than ten and commits exactly those; the second
/// takes its first batch whole, alone (docs/design/store.md, decision 23).
#[test]
fn a_transaction_over_batches_ends_before_one_its_cache_might_not_hold() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Db::open(&dir.path().join("t.db")).unwrap();
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, text TEXT)")
        .unwrap();
    db.keep_pages(200).unwrap();
    let text = "x".repeat(400);
    let mut id = 0;
    let mut rows_of = |db: &mut Db, n: i64| -> anyhow::Result<()> {
        for _ in 0..n {
            id += 1;
            let params = [Value::from_i64(id), Value::from_text(text.clone())];
            db.query("INSERT INTO t VALUES (?1, ?2)", params, |_| Ok(true))?;
        }
        Ok(())
    };
    let count = |db: &mut Db| {
        let mut n = 0;
        db.query("SELECT count(*) FROM t", [], |r| {
            n = r.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(true)
        })
        .unwrap();
        n
    };
    let taken = db
        .transaction_while_room(0..10, |db, _| rows_of(db, 400))
        .unwrap();
    assert!((2..10).contains(&taken), "{taken} batches");
    assert_eq!(count(&mut db), 400 * i64::try_from(taken).unwrap());
    let before = count(&mut db);
    let taken = db
        .transaction_while_room([5_000, 100, 100], |db, n| rows_of(db, n))
        .unwrap();
    assert_eq!(taken, 1);
    assert_eq!(count(&mut db), before + 5_000);
}

/// The writer keeps no statement journal, so a statement that fails after writing can't be undone
/// alone: its transaction is never committed. One that returns the failure is rolled back; one
/// that ignores it and asks to commit is refused, rolled back whole; and the connection takes
/// the next transaction (docs/design/store.md, decision 7).
#[test]
fn a_transaction_holding_a_failed_statement_is_never_committed() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Db::open(&dir.path().join("t.db")).unwrap();
    db.exec("CREATE TABLE t (n INTEGER CHECK (n >= 0))")
        .unwrap();
    const ONE: &str = "INSERT INTO t (n) VALUES (?1)";
    // Writes its first row, then fails on its second.
    const TWO: &str = "INSERT INTO t (n) VALUES (?1), (?2)";
    let two = |db: &mut Db| db.query(TWO, [Value::from_i64(2), Value::from_i64(-1)], |_| Ok(true));
    let ignored = db.transaction(|db| {
        db.query(ONE, [Value::from_i64(1)], |_| Ok(true))?;
        assert!(two(db).is_err());
        Ok(())
    });
    assert!(
        ignored.is_err(),
        "a transaction with a failed statement committed"
    );
    let returned = db.transaction(|db| {
        db.query(ONE, [Value::from_i64(1)], |_| Ok(true))?;
        two(db)
    });
    assert!(returned.is_err());
    db.transaction(|db| db.query(ONE, [Value::from_i64(3)], |_| Ok(true)))
        .unwrap();
    let mut rows = Vec::new();
    db.query("SELECT n FROM t", [], |r| {
        rows.push(r.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?);
        Ok(true)
    })
    .unwrap();
    assert_eq!(rows, vec![3]);
}

/// Under writes and reads that never pause, the log stays bounded: the checkpointer copies it and
/// the writer starts it again between commits, holding the readers back for the moment it takes.
#[test]
fn the_log_stays_bounded_under_writes_and_reads_that_never_pause() {
    let lab = lab(
        Config {
            log_frames: 256,
            ..Config::default()
        },
        None,
    );
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (store, stop) = (lab.store.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    count(&store, "a");
                }
            })
        })
        .collect();
    let wal = {
        let mut p = lab.path.clone().into_os_string();
        p.push("-wal");
        std::path::PathBuf::from(p)
    };
    let mut most = 0;
    for seq in 0..4000 {
        lab.store.put(vec![row("a", seq)]).unwrap();
        if seq % 100 == 0 {
            most = most.max(std::fs::metadata(&wal).map_or(0, |m| m.len()));
        }
    }
    lab.store.sync(soon()).unwrap();
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().unwrap();
    }
    assert_eq!(count(&lab.store, "a"), 4000);
    // 256 frames of 4 KiB is 1 MiB; a log that never started again holds every commit's pages.
    assert!(most < 16 << 20, "the log grew to {most} bytes");
}

/// Do: write commits of 500 rows on a store whose log's bound is 12,288 frames until the log holds
/// at least 10,240, past the 8,192 a pass once waited for. Expect: no checkpoint pass while the log is
/// within its bound, since a recovery reads the whole log whatever was copied (docs/design/
/// store.md, decision 35, 2026-11-11: the copy waits for the bound, not a picked count of frames);
/// then, once the log has passed its bound, passes that copy it, and every row read back
/// (AC-T1.4.4).
#[test]
fn a_log_within_its_bound_is_not_copied() {
    let config = Config {
        checkpoint_every: Duration::from_millis(1),
        log_frames: 12_288,
        ..Config::default()
    };
    let bound = config.log_frames;
    let lab = lab(config, None);
    let wal = {
        let mut p = lab.path.clone().into_os_string();
        p.push("-wal");
        std::path::PathBuf::from(p)
    };
    // The log's header and its frames, each a 24-byte header and a 4 KiB page.
    let frames = || std::fs::metadata(&wal).map_or(0, |m| m.len().saturating_sub(32) / (24 + 4096));
    // A key of 1,000 bytes, in the table and its index: a commit of 500 rows writes hundreds of
    // pages, so the log reaches its bound in a few dozen commits.
    let key = "a".repeat(1_000);
    let mut seq = 0;
    let put = |seq: &mut i64| {
        let rows = (0..500).map(|i| row(&key, *seq + i)).collect();
        lab.store.put(rows).unwrap();
        *seq += 500;
    };
    while frames() < 10_240 {
        put(&mut seq);
        lab.store.sync(soon()).unwrap();
    }
    assert!(frames() < bound, "{} frames", frames());
    assert_eq!(
        lab.store.counters().checkpoints,
        0,
        "passes with {} frames in a log of bound {bound}",
        frames()
    );
    while lab.store.counters().checkpoints == 0 {
        put(&mut seq);
        lab.store.sync(soon()).unwrap();
    }
    assert!(frames() > bound, "a pass at {} frames", frames());
    assert_eq!(count(&lab.store, &key), seq);
}

/// Do: let one flush go, then hold every flush until let go and write until the log is past its
/// bound (64 frames) and short of twice it, so the checkpointer has nothing durable to copy, and
/// watch it for 500 ms; then let the flushes go. Expect: about a pass a checkpoint period (100 ms
/// here) in those 500 ms, where it had passed again and again without pause, each pass taking locks
/// every commit takes; every row durable and read back after (docs/design/store.md, decision 25).
#[test]
fn a_checkpointer_with_nothing_durable_to_copy_waits_for_a_flush() {
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let go = std::sync::Mutex::new(go_rx);
    let config = Config {
        log_frames: 64,
        checkpoint_every: Duration::from_millis(100),
        ..Config::default()
    };
    let lab = lab_keeping(
        config,
        move |db| {
            let flush = db.flusher();
            let held: Flush = Box::new(move || {
                // Held until let go, or until the test lets go of every flush at once.
                let _ = go.lock().unwrap().recv();
                flush()
            });
            Some(held)
        },
        None,
    );
    let wal = {
        let mut p = lab.path.clone().into_os_string();
        p.push("-wal");
        std::path::PathBuf::from(p)
    };
    // The log's header and its frames, each a 24-byte header and a 4 KiB page.
    let frames = || std::fs::metadata(&wal).map_or(0, |m| m.len().saturating_sub(32) / (24 + 4096));
    // One flush let go: the log's durable end is known, and checkpoints copy only up to it.
    lab.store.put(vec![row("a", 0)]).unwrap();
    go_tx.send(()).unwrap();
    lab.store.sync(soon()).unwrap();
    let mut seq = 1;
    while frames() <= 64 {
        lab.store.put(vec![row("a", seq)]).unwrap();
        seq += 1;
        assert_eq!(count(&lab.store, "a"), seq);
    }
    assert!(frames() < 128, "{} frames", frames());
    let before = lab.store.counters().checkpoints;
    let until = Instant::now() + Duration::from_millis(500);
    while Instant::now() < until {
        std::thread::park_timeout(until - Instant::now());
    }
    let passes = lab.store.counters().checkpoints - before;
    assert!(passes <= 10, "{passes} passes with nothing durable to copy");
    drop(go_tx);
    lab.store.sync(soon()).unwrap();
    assert_eq!(count(&lab.store, "a"), seq);
}

/// While the engine replaces its file, its readers let it go and reads go to the writer; then they
/// open on the new one.
#[test]
fn reads_go_on_while_the_engine_replaces_its_file() {
    let lab = lab(Config::default(), None);
    lab.store.put(vec![row("a", 1)]).unwrap();
    assert_eq!(count(&lab.store, "a"), 1);
    lab.next
        .lock()
        .unwrap()
        .extend([ForReaders::Again, ForReaders::Release]);
    // Upkeep runs every 20 ms while nothing comes: both are taken.
    let until = Instant::now() + Duration::from_secs(10);
    while !lab.next.lock().unwrap().is_empty() {
        assert!(Instant::now() < until, "the upkeep wasn't asked");
        std::thread::park_timeout(Duration::from_millis(5));
    }
    lab.store.put(vec![row("a", 2)]).unwrap();
    assert_eq!(count(&lab.store, "a"), 2);
}

/// A flush the test holds while it runs: how many began, and whether the first may end yet.
struct Held {
    state: std::sync::Mutex<(u64, bool)>,
    moved: std::sync::Condvar,
}

impl Held {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new((0, true)),
            moved: std::sync::Condvar::new(),
        })
    }

    /// A flush that counts itself and holds the first until [`Held::end_first`].
    fn flush(self: &Arc<Self>) -> Flush {
        let me = self.clone();
        Box::new(move || {
            let mut s = me.state.lock().unwrap();
            s.0 += 1;
            me.moved.notify_all();
            while s.0 == 1 && s.1 {
                s = me.moved.wait(s).unwrap();
            }
            Ok(())
        })
    }

    fn first_began(&self) {
        let mut s = self.state.lock().unwrap();
        while s.0 == 0 {
            s = self.moved.wait(s).unwrap();
        }
    }

    fn end_first(&self) {
        self.state.lock().unwrap().1 = false;
        self.moved.notify_all();
    }

    fn began(&self) -> u64 {
        self.state.lock().unwrap().0
    }
}

/// A flush waits for the batches handed to the writer before it begins: one committed during the
/// last flush and one the busy writer had not yet taken are made durable by one flush, the next
/// (docs/design/store.md, decision 14; AC-T1.1.1).
#[test]
fn a_batch_handed_before_a_flush_begins_is_made_durable_by_it() {
    let held = Held::new();
    let lab = lab(Config::default(), Some(held.flush()));
    let store = &lab.store;
    store.put(vec![row("p", 1)]).unwrap();
    held.first_began();
    let x = store.put(vec![row("x", 1)]).unwrap();
    assert_eq!(
        count(store, "x"),
        1,
        "x is committed during the first flush"
    );
    let job = Arc::new((
        std::sync::Mutex::new((false, false)),
        std::sync::Condvar::new(),
    ));
    std::thread::scope(|s| {
        let busy = job.clone();
        s.spawn(move || {
            store
                .run(soon(), move |_e| {
                    let (m, cv) = &*busy;
                    let mut j = m.lock().unwrap();
                    j.0 = true;
                    cv.notify_all();
                    while !j.1 {
                        j = cv.wait(j).unwrap();
                    }
                    Ok(())
                })
                .unwrap();
        });
        let (m, cv) = &*job;
        let mut j = m.lock().unwrap();
        while !j.0 {
            j = cv.wait(j).unwrap();
        }
        drop(j);
        let y = store.put(vec![row("y", 1)]).unwrap();
        held.end_first();
        m.lock().unwrap().1 = true;
        cv.notify_all();
        store.durable(&y, soon()).unwrap();
    });
    store.durable(&x, soon()).unwrap();
    assert_eq!(
        held.began(),
        2,
        "x and y were made durable by one flush after the first"
    );
}

/// A sender told its batch is durable that never sends again holds no flush: what was committed
/// during the flush that told it is made durable by the next (docs/design/store.md, decision 14;
/// AC-T1.1.1).
#[test]
fn a_sender_told_durable_that_sends_nothing_more_holds_no_flush() {
    let held = Held::new();
    let lab = lab(Config::default(), Some(held.flush()));
    let store = &lab.store;
    let p = store.put(vec![row("p", 1)]).unwrap();
    held.first_began();
    std::thread::scope(|s| {
        let told = s.spawn(|| store.durable(&p, soon()));
        let x = store.put(vec![row("x", 1)]).unwrap();
        assert_eq!(
            count(store, "x"),
            1,
            "x is committed during the first flush"
        );
        held.end_first();
        told.join().unwrap().unwrap();
        store.durable(&x, soon()).unwrap();
    });
    assert_eq!(held.began(), 2);
}

/// Multi-flush gate for concurrency tests: holds any chosen 1-based flush numbers until released
/// individually, with `Condvar` barriers and zero sleeps.
struct FlushGate {
    state: std::sync::Mutex<FlushGateState>,
    moved: std::sync::Condvar,
}

struct FlushGateState {
    began: u64,
    held: std::collections::HashSet<u64>,
}

impl FlushGate {
    fn holding(flushes: impl IntoIterator<Item = u64>) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(FlushGateState {
                began: 0,
                held: flushes.into_iter().collect(),
            }),
            moved: std::sync::Condvar::new(),
        })
    }

    fn plain_flush(self: &Arc<Self>) -> Flush {
        let me = Arc::clone(self);
        Box::new(move || {
            me.enter();
            Ok(())
        })
    }

    fn settled_flush(self: &Arc<Self>) -> amphora::store::SettledFlush {
        let me = Arc::clone(self);
        Box::new(move |settle| {
            me.enter();
            settle(Ok(()));
            Ok(())
        })
    }

    fn enter(&self) {
        let mut s = self.state.lock().unwrap();
        s.began += 1;
        let id = s.began;
        self.moved.notify_all();
        while s.held.contains(&id) {
            s = self.moved.wait(s).unwrap();
        }
    }

    fn wait_began(&self, n: u64) {
        let deadline = soon();
        let mut s = self.state.lock().unwrap();
        while s.began < n {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for flush {n} to begin (at {})",
                s.began
            );
            s = self.moved.wait_timeout(s, left).unwrap().0;
        }
    }

    fn release(&self, id: u64) {
        self.state.lock().unwrap().held.remove(&id);
        self.moved.notify_all();
    }

    fn release_all(&self) {
        self.state.lock().unwrap().held.clear();
        self.moved.notify_all();
    }

    fn hold(&self, id: u64) {
        self.state.lock().unwrap().held.insert(id);
    }

    fn began(&self) -> u64 {
        self.state.lock().unwrap().began
    }
}

/// Commit watcher backed by a `Condvar` so tests can wait on exact commit counts without calling
/// `read()` or `committed()` (which themselves wake the writer).
struct CommitWatch {
    count: std::sync::Mutex<usize>,
    moved: std::sync::Condvar,
}

impl CommitWatch {
    fn attach<E: Engine>(store: &Store<E>) -> Arc<Self> {
        let watch = Arc::new(Self {
            count: std::sync::Mutex::new(0),
            moved: std::sync::Condvar::new(),
        });
        let told = Arc::clone(&watch);
        store.on_commit(Box::new(move || {
            let mut n = told.count.lock().unwrap();
            *n += 1;
            told.moved.notify_all();
            true
        }));
        watch
    }

    fn wait_at_least(&self, target: usize) {
        let deadline = soon();
        let mut n = self.count.lock().unwrap();
        while *n < target {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for commit count {target} (at {})",
                *n
            );
            n = self.moved.wait_timeout(n, left).unwrap().0;
        }
    }
}

/// Lightweight in-memory engine supporting configurable `row_bytes` (including `0`, matching
/// `Database`'s `Local`), `Flusher::Plain`, `Flusher::Settled`, or no flusher (`total_flushers = 0`),
/// plus real reader connections so `read()` / `read_committed()` never fall back to `Msg::Run`.
struct MemRow {
    key: String,
    val: i64,
    bytes: usize,
}

type MemRows = Arc<std::sync::Mutex<Vec<(String, i64)>>>;

struct MemEngine {
    rows: MemRows,
    plain: Option<Arc<FlushGate>>,
    settled: Option<Arc<FlushGate>>,
}

impl MemEngine {
    fn new(plain: Option<Arc<FlushGate>>, settled: Option<Arc<FlushGate>>) -> (Self, MemRows) {
        let rows = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Self {
                rows: Arc::clone(&rows),
                plain,
                settled,
            },
            rows,
        )
    }
}

impl Engine for MemEngine {
    type Row = MemRow;
    type Reader = MemRows;

    fn key(row: &MemRow) -> &str {
        &row.key
    }

    fn row_bytes(row: &MemRow) -> usize {
        row.bytes
    }

    fn apply(&mut self, rows: &[MemRow]) -> anyhow::Result<usize> {
        let mut guard = self.rows.lock().unwrap();
        for r in rows {
            guard.push((r.key.clone(), r.val));
        }
        Ok(rows.len())
    }

    fn flusher(&self) -> Option<Flush> {
        self.plain.as_ref().map(FlushGate::plain_flush)
    }

    fn settled_flusher(&self) -> Option<amphora::store::SettledFlush> {
        self.settled.as_ref().map(FlushGate::settled_flush)
    }

    fn opener(&self) -> Option<Opener<Self::Reader>> {
        let rows = Arc::clone(&self.rows);
        Some(Arc::new(move || Ok(Arc::clone(&rows))))
    }
}

fn mem_row(key: &str, val: i64, bytes: usize) -> MemRow {
    MemRow {
        key: key.to_owned(),
        val,
        bytes,
    }
}

fn mem_count(store: &Store<MemEngine>, key: Option<&str>) -> usize {
    let owned = key.map(str::to_owned);
    let owned_w = owned.clone();
    store
        .read(
            key,
            soon(),
            move |r| {
                let guard = r.lock().unwrap();
                Ok(match &owned {
                    Some(k) => guard.iter().filter(|(rk, _)| rk == k).count(),
                    None => guard.len(),
                })
            },
            move |e| {
                let guard = e.rows.lock().unwrap();
                Ok(match &owned_w {
                    Some(k) => guard.iter().filter(|(rk, _)| rk == k).count(),
                    None => guard.len(),
                })
            },
        )
        .unwrap()
}

/// Serializes the tight-`Use::Queues` tests inside this binary so they do not interfere with each
/// other if `cargo test` runs tests in parallel, while leaving `1/3` of system memory untouched for
/// every normal test.
static BUDGET_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn tight_queue_chunk() -> usize {
    let room = amphora::memory::process()
        .room(amphora::memory::Use::Queues)
        .unwrap();
    assert!(
        room >= 1024,
        "process queue room too small for test: {room}"
    );
    usize::try_from((room / 3) * 2).unwrap()
}

/// W3B Hazard 1 (AC-T1.1.1, T-T1.1.2): intra-flush writes coalesce into one commit per flush on
/// both `flushers = 1` and `flushers = 2`, under both `Flusher::Plain` and `Flusher::Settled`.
#[test]
fn w3b_coalesces_intra_flush_writes_to_one_commit_per_flush_for_one_and_two_flushers() {
    // 1. Flusher::Plain over real SQLite `Events`, flushers = 1 and flushers = 2.
    for flushers in [1usize, 2usize] {
        let held = FlushGate::holding(1..=u64::try_from(flushers).unwrap());
        let lab = lab(
            Config {
                flushers,
                ..Config::default()
            },
            Some(held.plain_flush()),
        );
        let store = &lab.store;
        for f in 1..=u64::try_from(flushers).unwrap() {
            store
                .put(vec![row(&format!("seed{f}"), i64::try_from(f).unwrap())])
                .unwrap();
            held.wait_began(f);
        }
        assert_eq!(store.counters().commits, u64::try_from(flushers).unwrap());

        let mut last = None;
        for seq in 0..16 {
            last = Some(store.put(vec![row("coal", seq)]).unwrap());
            // Real reader SQLite work separates puts without sleeping and without waking writer.
            let seen = store
                .read_committed(
                    soon(),
                    |r| count_on(r, "seed1"),
                    |e| count_on(&mut e.db, "seed1"),
                )
                .unwrap();
            assert_eq!(seen, 1);
        }
        assert_eq!(
            store.counters().commits,
            u64::try_from(flushers).unwrap(),
            "flushers={flushers}: writes arriving while all flushers are busy must stay coalesced"
        );

        held.release(1);
        let expected_commits = u64::try_from(flushers).unwrap() + 1;
        held.wait_began(expected_commits);
        held.release_all();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        assert_eq!(store.counters().commits, expected_commits);
        assert_eq!(held.began(), expected_commits);
        assert_eq!(count(store, "coal"), 16);
    }

    // 2. Flusher::Settled on both flushers = 1 and flushers = 2.
    for flushers in [1usize, 2usize] {
        let held = FlushGate::holding(1..=u64::try_from(flushers).unwrap());
        let (engine, rows) = MemEngine::new(None, Some(Arc::clone(&held)));
        let store = Store::start(
            engine,
            Config {
                flushers,
                ..Config::default()
            },
        )
        .unwrap();
        for f in 1..=u64::try_from(flushers).unwrap() {
            store
                .put(vec![mem_row(
                    &format!("s{f}"),
                    i64::try_from(f).unwrap(),
                    0,
                )])
                .unwrap();
            held.wait_began(f);
        }
        let mut last = None;
        for seq in 0..16 {
            last = Some(store.put(vec![mem_row("k", seq, 0)]).unwrap());
            let _ = store
                .read_committed(
                    soon(),
                    |r| Ok(r.lock().unwrap().len()),
                    |e| Ok(e.rows.lock().unwrap().len()),
                )
                .unwrap();
        }
        assert_eq!(
            store.counters().commits,
            u64::try_from(flushers).unwrap(),
            "settled flushers={flushers}: writes must stay coalesced while all flushers run"
        );
        held.release(1);
        let expected = u64::try_from(flushers).unwrap() + 1;
        held.wait_began(expected);
        held.release_all();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();
        assert_eq!(store.counters().commits, expected);
        assert_eq!(held.began(), expected);
        assert_eq!(rows.lock().unwrap().len(), flushers + 16);
    }
}

/// W3B Hazard 2 (AC-T1.1.1): with `flushers = 2` and only 1 flusher busy, the writer must NOT
/// coalesce or delay — it commits immediately so the idle flusher starts flush 2 right away.
#[test]
fn w3b_multi_flusher_idle_commits_and_flushes_without_delay() {
    let held = FlushGate::holding([1]);
    let lab = lab(
        Config {
            flushers: 2,
            ..Config::default()
        },
        Some(held.plain_flush()),
    );
    let store = &lab.store;
    store.put(vec![row("first", 1)]).unwrap();
    held.wait_began(1);
    assert_eq!(store.counters().commits, 1);

    // Flusher 1 is held, Flusher 2 is idle: second put must commit and start flush 2 immediately
    // without any read/committed wakeup and while flush 1 is still held.
    let second = store.put(vec![row("second", 1)]).unwrap();
    held.wait_began(2);
    assert_eq!(store.counters().commits, 2);

    held.release_all();
    store.durable(&second, soon()).unwrap();
    assert_eq!(count(store, "first"), 1);
    assert_eq!(count(store, "second"), 1);
}

/// W3B Hazard 3 (AC-T1.1.1): key-scoped and global RYW reads (`read`, `committed`) arriving right
/// after `Msg::Rows` parks in `pending` wake the writer immediately with zero lost wakeups, while
/// reads of unrelated keys do not break coalescing.
#[test]
fn w3b_ryw_read_and_read_key_wake_parked_writes_with_zero_lost_wakeup() {
    let held = FlushGate::holding([1]);
    let lab = lab(Config::default(), Some(held.plain_flush()));
    let store = &lab.store;
    store.put(vec![row("seed", 0)]).unwrap();
    held.wait_began(1);
    assert_eq!(store.counters().commits, 1);

    // Put key "a" while flush 1 is held; reading an unrelated key must return immediately and must
    // not force "a" to commit.
    store.put(vec![row("a", 1)]).unwrap();
    assert_eq!(count(store, "unrelated"), 0);
    assert_eq!(store.counters().commits, 1);

    // Key-scoped RYW on "a" wakes writer immediately while flush 1 is still held.
    assert_eq!(count(store, "a"), 1);
    assert_eq!(store.counters().commits, 2);

    // Global RYW (`read(None)`) wakes writer immediately while flush 1 is still held.
    store.put(vec![row("b", 1)]).unwrap();
    let seen_b = store
        .read(
            None,
            soon(),
            |r| count_on(r, "b"),
            |e| count_on(&mut e.db, "b"),
        )
        .unwrap();
    assert_eq!(seen_b, 1);
    assert_eq!(store.counters().commits, 3);

    // Stress 64 rapid put -> RYW read pairs while flush 1 stays held: zero lost wakeups.
    for i in 0..64 {
        let key = format!("ryw_{i}");
        store.put(vec![row(&key, i)]).unwrap();
        if i % 2 == 0 {
            assert_eq!(count(store, &key), 1, "lost key-scoped RYW wakeup at {i}");
        } else {
            store.committed(None, soon()).unwrap();
            let kw = key.clone();
            let got = store
                .read_committed(
                    soon(),
                    |r| count_on(r, &key),
                    move |e| count_on(&mut e.db, &kw),
                )
                .unwrap();
            assert_eq!(got, 1, "lost global RYW wakeup at {i}");
        }
    }

    held.release_all();
    store.sync(soon()).unwrap();
}

/// W3B Hazard 4 (AC-T1.1.1): `durable()` and `sync()` wait for durability without breaking
/// intra-flush coalescing while all flushers are busy, whereas `read()` / `committed()` wake the
/// writer immediately for committed visibility.
#[test]
fn w3b_durable_and_sync_preserve_coalescing_while_read_wakes_immediately() {
    let held = FlushGate::holding([1]);
    let lab = lab(Config::default(), Some(held.plain_flush()));
    let store = &lab.store;
    store.put(vec![row("p", 0)]).unwrap();
    held.wait_began(1);
    assert_eq!(store.counters().commits, 1);

    let t1 = store.put(vec![row("d1", 1)]).unwrap();
    let t2 = store.put(vec![row("d2", 1)]).unwrap();

    std::thread::scope(|s| {
        let s1 = store.clone();
        let t1_c = t1.clone();
        let wait_durable = s.spawn(move || s1.durable(&t1_c, soon()));
        let s2 = store.clone();
        let wait_sync = s.spawn(move || s2.sync(soon()));

        // Put a third batch separated by real reader work while durable() and sync() are waiting:
        // coalescing must remain intact (commits stays 1) until flush 1 finishes.
        for _ in 0..4 {
            let _ = store
                .read_committed(soon(), |r| count_on(r, "p"), |e| count_on(&mut e.db, "p"))
                .unwrap();
        }
        let t3 = store.put(vec![row("d3", 1)]).unwrap();
        for _ in 0..4 {
            let _ = store
                .read_committed(soon(), |r| count_on(r, "p"), |e| count_on(&mut e.db, "p"))
                .unwrap();
        }
        assert_eq!(
            store.counters().commits,
            1,
            "durable() and sync() must not break intra-flush coalescing while flush 1 runs"
        );

        held.release(1);
        wait_durable.join().unwrap().unwrap();
        wait_sync.join().unwrap().unwrap();
        store.durable(&t2, soon()).unwrap();
        store.durable(&t3, soon()).unwrap();
    });
    assert_eq!(store.counters().commits, 2);
    assert_eq!(held.began(), 2);

    // Part B: while flush 3 is held and durable() is waiting on "d4", a key-scoped read of "d4"
    // must commit and return immediately while durable() keeps waiting for flush 3 + flush 4.
    held.hold(3);
    store.put(vec![row("p2", 0)]).unwrap();
    held.wait_began(3);
    assert_eq!(store.counters().commits, 3);

    let t4 = store.put(vec![row("d4", 1)]).unwrap();
    std::thread::scope(|s| {
        let sd = store.clone();
        let t4_c = t4.clone();
        let wait_durable = s.spawn(move || sd.durable(&t4_c, soon()));
        let _ = store
            .read_committed(soon(), |r| count_on(r, "p2"), |e| count_on(&mut e.db, "p2"))
            .unwrap();
        assert_eq!(store.counters().commits, 3);

        // RYW read commits "d4" immediately while flush 3 is still held.
        assert_eq!(count(store, "d4"), 1);
        assert_eq!(store.counters().commits, 4);
        assert!(
            !wait_durable.is_finished(),
            "durable() must still wait for flush 4 even after read() forced commit"
        );

        held.release(3);
        wait_durable.join().unwrap().unwrap();
    });
}

/// W3B Hazard 5 (AC-T1.1.1): concurrent writers, key-scoped readers, global readers, `Msg::Run`
/// jobs, and multiple flushers complete with zero deadlocks and exact final state.
#[test]
fn w3b_lock_order_stress_concurrent_writers_readers_flushers_and_runs() {
    let lab = lab(
        Config {
            flushers: 2,
            ..Config::default()
        },
        None,
    );
    let store = &lab.store;
    let writers = 6usize;
    let per_writer = 25i64;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    std::thread::scope(|s| {
        let mut readers = Vec::new();
        for r in 0..4 {
            let store = store.clone();
            let stop = Arc::clone(&stop);
            readers.push(s.spawn(move || {
                let key = format!("s{}", r % writers);
                while !stop.load(Ordering::Relaxed) {
                    let _ = count(&store, &key);
                    store.committed(Some(&key), soon()).unwrap();
                }
            }));
        }
        for _ in 0..2 {
            let store = store.clone();
            let stop = Arc::clone(&stop);
            readers.push(s.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    store.committed(None, soon()).unwrap();
                    let _ = store
                        .read_committed(
                            soon(),
                            |r| count_on(r, "s0"),
                            |e| count_on(&mut e.db, "s0"),
                        )
                        .unwrap();
                }
            }));
        }
        let stop_run = Arc::clone(&stop);
        let run_store = store.clone();
        readers.push(s.spawn(move || {
            while !stop_run.load(Ordering::Relaxed) {
                let _ = run_store
                    .run(soon(), |e| count_on(&mut e.db, "s0"))
                    .unwrap();
            }
        }));

        let mut writer_handles = Vec::new();
        for w in 0..writers {
            let store = store.clone();
            writer_handles.push(s.spawn(move || {
                let key = format!("s{w}");
                for seq in 0..per_writer {
                    let ticket = if seq % 3 == 0 {
                        store.put_wait(vec![row(&key, seq)], soon()).unwrap()
                    } else {
                        store.put(vec![row(&key, seq)]).unwrap()
                    };
                    if seq % 4 == 0 {
                        store.durable(&ticket, soon()).unwrap();
                    }
                }
            }));
        }
        for handle in writer_handles {
            handle.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for handle in readers {
            handle.join().unwrap();
        }
    });

    store.sync(soon()).unwrap();
    for w in 0..writers {
        assert_eq!(count(store, &format!("s{w}")), per_writer);
    }
    assert_eq!(store.counters().dropped, 0);
}

/// W3B Hazard 6 (MB.1, Race 1): non-waiting `Store::put()` hitting `Refused::Full` on tight
/// `Use::Queues` wakes the writer so uncommitted `pending` charges commit and release promptly
/// while flushers are still busy.
#[test]
fn w3b_non_waiting_put_under_tight_queues_wakes_writer_to_release_pending() {
    let _budget_guard = BUDGET_LOCK.lock().unwrap();
    let each = tight_queue_chunk();
    let held = FlushGate::holding([1]);
    let (engine, rows) = MemEngine::new(Some(Arc::clone(&held)), None);
    let store = Store::start(engine, Config::default()).unwrap();
    let watch = CommitWatch::attach(&store);

    store.put(vec![mem_row("seed", 0, 0)]).unwrap();
    held.wait_began(1);
    watch.wait_at_least(1);

    // Park a charged batch in `pending` while flush 1 is held.
    let t1 = store.put(vec![mem_row("r1", 1, each)]).unwrap();
    for _ in 0..4 {
        let _ = store
            .read_committed(
                soon(),
                |r| Ok(r.lock().unwrap().len()),
                |e| Ok(e.rows.lock().unwrap().len()),
            )
            .unwrap();
    }
    assert_eq!(store.counters().commits, 1);
    assert!(
        amphora::memory::process().held(amphora::memory::Use::Queues)
            >= u64::try_from(each).unwrap(),
        "r1 charge must still be held while coalesced in pending"
    );

    // Non-waiting `put()` exceeds remaining `Use::Queues` room: it must wake the writer to commit
    // `r1` and free its charge even though flush 1 is still held and no reader/run/put_wait ran.
    let second = store.put(vec![mem_row("r2", 2, each)]);
    watch.wait_at_least(2);
    assert_eq!(
        held.began(),
        1,
        "flush 1 must still be held when r1 commits"
    );

    let t2 = match second {
        Ok(ticket) => ticket,
        Err(Refused::Full) => {
            // `r1` already committed (commit 2); wait for `Sends::wake`, which runs right after
            // `batches.drain(..)` drops `r1`'s `Charge`.
            store.committed(Some("r1"), soon()).unwrap();
            store.put(vec![mem_row("r2", 2, each)]).unwrap()
        }
        Err(other) => panic!("unexpected refusal: {other:?}"),
    };

    held.release_all();
    store.durable(&t1, soon()).unwrap();
    store.durable(&t2, soon()).unwrap();
    assert_eq!(rows.lock().unwrap().len(), 3);
}

/// W3B Hazard 7 (MB.1, Race 2): cross-store `Groups` `Use::Queues` fairness — Store B waiting in
/// `put_wait()` wakes Store A holding uncommitted `pending_queue_bytes > 0` via the process-global
/// `Budget` hook so Store B makes progress while Store A's flush is still held.
#[test]
fn w3b_cross_store_groups_queues_fairness_wakes_other_store() {
    let _budget_guard = BUDGET_LOCK.lock().unwrap();
    let each = tight_queue_chunk();

    let held_a = FlushGate::holding([1]);
    let (engine_a, rows_a) = MemEngine::new(Some(Arc::clone(&held_a)), None);
    let store_a = Store::start(engine_a, Config::default()).unwrap();

    let (engine_b, rows_b) = MemEngine::new(None, None);
    let store_b = Store::start(engine_b, Config::default()).unwrap();

    store_a.put(vec![mem_row("seed", 0, 0)]).unwrap();
    held_a.wait_began(1);
    assert_eq!(store_a.counters().commits, 1);

    // Store A parks a charged batch in `pending` while its flush 1 is held.
    let ta = store_a.put(vec![mem_row("a1", 1, each)]).unwrap();
    for _ in 0..4 {
        let _ = store_a
            .read_committed(
                soon(),
                |r| Ok(r.lock().unwrap().len()),
                |e| Ok(e.rows.lock().unwrap().len()),
            )
            .unwrap();
    }
    assert_eq!(store_a.counters().commits, 1);
    assert!(
        amphora::memory::process().held(amphora::memory::Use::Queues)
            >= u64::try_from(each).unwrap(),
        "a1 charge must still be held in Store A's pending before Store B waits"
    );

    // Store B waits for `Use::Queues` room: it must wake Store A to commit `a1` and release its
    // charge while Store A's flush 1 is still held.
    let tb = store_b
        .put_wait(vec![mem_row("b1", 1, each)], soon())
        .unwrap();
    assert_eq!(held_a.began(), 1, "Store A's flush 1 must still be held");
    assert_eq!(store_a.counters().commits, 2);

    held_a.release_all();
    store_a.durable(&ta, soon()).unwrap();
    store_b.durable(&tb, soon()).unwrap();
    assert_eq!(rows_a.lock().unwrap().len(), 2);
    assert_eq!(rows_b.lock().unwrap().len(), 1);
}

/// W3B Hazard 8 (MB.1, Race 3): an engine with `row_bytes == 0` (such as `Database`'s `Local`, so
/// `pending_queue_bytes == 0`) must NOT be spuriously woken out of intra-flush coalescing when
/// unrelated callers wait on the shared `Budget`.
#[test]
fn w3b_zero_row_bytes_local_does_not_spuriously_wake_on_budget_wait() {
    let _budget_guard = BUDGET_LOCK.lock().unwrap();
    let each = u64::try_from(tight_queue_chunk()).unwrap();
    let budget = amphora::memory::process();

    let held = FlushGate::holding([1]);
    let (engine, rows) = MemEngine::new(Some(Arc::clone(&held)), None);
    let store = Store::start(engine, Config::default()).unwrap();

    store.put(vec![mem_row("seed", 0, 0)]).unwrap();
    held.wait_began(1);
    assert_eq!(store.counters().commits, 1);

    // Park a zero-charge batch in `pending` (`pending_queue_bytes == 0`).
    let t1 = store.put(vec![mem_row("l1", 1, 0)]).unwrap();

    // Hold `each` bytes in `Use::Images` and block an unrelated `Use::Queues` waiter on `budget`.
    let images = budget.take(amphora::memory::Use::Images, each).unwrap();
    let ending = amphora::memory::Ending::new();
    let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|s| {
        let b = Arc::clone(&budget);
        let e = &ending;
        let mut notified = false;
        let waiter = s.spawn(move || {
            b.take_until(amphora::memory::Use::Queues, each, soon(), e, || {
                if !notified {
                    notified = true;
                    let _ = parked_tx.send(());
                }
            })
        });
        parked_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("budget waiter did not park");

        // Additional zero-charge writes must stay coalesced even while `budget.waiting() > 0`.
        let mut last = t1.clone();
        for seq in 2..=8 {
            last = store.put(vec![mem_row("l", seq, 0)]).unwrap();
            let _ = store
                .read_committed(
                    soon(),
                    |r| Ok(r.lock().unwrap().len()),
                    |e| Ok(e.rows.lock().unwrap().len()),
                )
                .unwrap();
        }
        assert_eq!(
            store.counters().commits,
            1,
            "zero-row-bytes store must keep coalescing during unrelated budget wait"
        );

        drop(images);
        let charge = waiter.join().unwrap().unwrap();
        drop(charge);

        held.release_all();
        store.durable(&last, soon()).unwrap();
        store.sync(soon()).unwrap();
    });

    assert_eq!(store.counters().commits, 2);
    assert_eq!(held.began(), 2);
    assert_eq!(rows.lock().unwrap().len(), 9);
}

/// W3B Hazard 9 (AC-T1.1.1): neither `total_flushers == 0` (no flusher), `Config { flushers: 0 }`,
/// nor a panicking flusher thread wedges the writer (`FlusherExitGuard` decrements counters and
/// wakes the writer cleanly on unwind).
#[test]
fn w3b_flusher_panic_and_no_flusher_never_wedge_writer() {
    // Part A: engine with no flusher (`total_flushers == 0`, durable as committed).
    let (engine, rows) = MemEngine::new(None, None);
    let no_flush = Store::start(engine, Config::default()).unwrap();
    for seq in 0..8 {
        let t = no_flush.put(vec![mem_row("nf", seq, 0)]).unwrap();
        no_flush.durable(&t, soon()).unwrap();
    }
    assert_eq!(rows.lock().unwrap().len(), 8);

    // Part B: `Config { flushers: 0, .. }` with a real flusher still makes progress cleanly.
    let lab0 = lab(
        Config {
            flushers: 0,
            ..Config::default()
        },
        None,
    );
    let t0 = lab0.store.put(vec![row("z", 1)]).unwrap();
    lab0.store.durable(&t0, soon()).unwrap();
    assert_eq!(count(&lab0.store, "z"), 1);

    // Part C: flusher panics while active with a batch parked in `pending`.
    let gate = Arc::new((
        std::sync::Mutex::new((false, false)),
        std::sync::Condvar::new(),
    ));
    let gate_flush = Arc::clone(&gate);
    let panicking: Flush = Box::new(move || {
        let (m, cv) = &*gate_flush;
        let mut s = m.lock().unwrap();
        s.0 = true;
        cv.notify_all();
        while !s.1 {
            s = cv.wait(s).unwrap();
        }
        panic!("simulated flusher panic");
    });
    let (engine, rows) = MemEngine::new(None, None);
    let store = Store::start_with(engine, Config::default(), Some(panicking)).unwrap();
    let watch = CommitWatch::attach(&store);

    store.put(vec![mem_row("p", 0, 0)]).unwrap();
    {
        let (m, cv) = &*gate;
        let mut s = m.lock().unwrap();
        while !s.0 {
            s = cv.wait(s).unwrap();
        }
    }
    watch.wait_at_least(1);

    // Park "x" in pending while the single flusher is active.
    store.put(vec![mem_row("x", 1, 0)]).unwrap();

    // Trigger the flusher panic: `FlusherExitGuard` must decrement `active_flushers` and
    // `total_flushers` to 0 and wake the writer automatically (no read/committed call needed!).
    {
        let (m, cv) = &*gate;
        m.lock().unwrap().1 = true;
        cv.notify_all();
    }
    watch.wait_at_least(2);
    assert_eq!(mem_count(&store, Some("x")), 1);

    // Subsequent writes must commit immediately instead of wedging.
    store.put(vec![mem_row("y", 2, 0)]).unwrap();
    watch.wait_at_least(3);
    assert_eq!(mem_count(&store, Some("y")), 1);
    assert_eq!(rows.lock().unwrap().len(), 3);
}

/// W3B Hazard 10 (AC-T1.1.1): `Msg::Run` preserves strict FIFO causal commit-before-run — any
/// parked `Msg::Rows` enqueued before `Msg::Run` commits before the job executes, while rows
/// enqueued after `Msg::Run` stay coalesced until flush ends.
#[test]
fn w3b_msg_run_strict_fifo_causal_commit_before_run() {
    let held = FlushGate::holding([1]);
    let lab = lab(Config::default(), Some(held.plain_flush()));
    let store = &lab.store;
    store.put(vec![row("seed", 0)]).unwrap();
    held.wait_began(1);
    assert_eq!(store.counters().commits, 1);

    // Park two batches while flush 1 is held, then run a job: it must commit both first and observe
    // count == 2 while flush 1 is still held.
    store.put(vec![row("fifo", 1)]).unwrap();
    store.put(vec![row("fifo", 2)]).unwrap();
    let seen = store.run(soon(), |e| count_on(&mut e.db, "fifo")).unwrap();
    assert_eq!(seen, 2);
    assert_eq!(store.counters().commits, 2);
    assert_eq!(held.began(), 1);

    // A write after `Msg::Run` parks in pending again while flush 1 is still held.
    let t3 = store.put(vec![row("fifo", 3)]).unwrap();
    let _ = store
        .read_committed(
            soon(),
            |r| count_on(r, "seed"),
            |e| count_on(&mut e.db, "seed"),
        )
        .unwrap();
    assert_eq!(store.counters().commits, 2);

    // Release flush 1: `t3` commits and flushes cleanly.
    held.release_all();
    store.durable(&t3, soon()).unwrap();
    assert_eq!(store.counters().commits, 3);
    assert_eq!(count(store, "fifo"), 3);
}

/// W3B (AC-T1.1.1, CLAUDE.md §2): a log restart the engine refuses (`Db::restart_log` ->
/// `Ok(false)`: a read still holds the segment the last switch closed; db.rs: "the caller asks
/// again at its next turn") must be asked again at the writer's next turn, not in a hot loop. Do:
/// hold a read in its own transaction on a store whose log bound is 64 frames and whose room never
/// fills, write until a restart is asked and refused, then write nothing for a quiet window.
/// Expect: restart attempts in the window bounded by the writer's idle turns (`again_in` 20 ms
/// here: ~25 per 500 ms), not thousands.
#[test]
fn w3b_refused_restart_is_not_retried_in_a_hot_loop() {
    let lab = lab_set(
        Config {
            log_frames: 64,
            checkpoint_every: Duration::from_millis(1),
            ..Config::default()
        },
        |_| None,
        |db| db.keep_log(1 << 20),
    );
    for batch in 0..20 {
        let rows = (0..100).map(|n| row("slow", batch * 100 + n)).collect();
        lab.store.put(rows).unwrap();
    }
    lab.store.sync(soon()).unwrap();
    let (begun, is_begun) = std::sync::mpsc::channel::<()>();
    let (go_on, goes_on) = std::sync::mpsc::channel::<()>();
    let store = lab.store.clone();
    let slow = std::thread::spawn(move || {
        store.read(
            Some("slow"),
            Instant::now() + Duration::from_secs(120),
            move |r| {
                r.exec("BEGIN")?;
                r.query("SELECT seq FROM events WHERE rowid = 1", [], |_| Ok(true))?;
                begun.send(())?;
                goes_on.recv_timeout(Duration::from_secs(100))?;
                r.exec("COMMIT")?;
                Ok(())
            },
            |_| Err(anyhow::anyhow!("the writer read")),
        )
    });
    is_begun.recv_timeout(Duration::from_secs(30)).unwrap();
    for seq in 0..1500 {
        lab.store.put(vec![row("fast", seq)]).unwrap();
        if seq % 3 == 0 {
            lab.store.sync(soon()).unwrap();
        }
    }
    lab.store.sync(soon()).unwrap();
    let after_writes = lab.store.counters().restarts;
    let window = Duration::from_millis(500);
    let until = Instant::now() + window;
    while Instant::now() < until {
        std::thread::park_timeout(until.saturating_duration_since(Instant::now()));
    }
    let after_quiet = lab.store.counters().restarts;
    go_on.send(()).unwrap();
    slow.join().unwrap().unwrap();
    let attempts = after_quiet - after_writes;
    assert!(
        attempts <= 100,
        "a refused restart was asked again {attempts} times in {window:?} with nothing written: a hot loop"
    );
}

/// W3B (AC-T1.1.1, event-driven): edge-triggered restart wakeups work in both directions:
/// (1) a brand-new checkpointer restart request wakes a coalescing writer immediately while a
/// flush is held; (2) when `Engine::restart_log` returns `Ok(false)` (refused), repeated
/// checkpointer passes do not re-wake the writer or break coalescing; (3) the next real commit
/// turn retries the refused restart and returns to `Idle` on `Ok(true)`; (4) a subsequent
/// brand-new restart request wakes an idle writer immediately without waiting for `idle_every`.
#[test]
fn w3b_new_restart_wakes_coalescing_and_idle_writer_while_refused_does_not_spin() {
    struct ControlState {
        log: u64,
        left: u64,
        allow_restart: bool,
        checkpoint_passes: u64,
        idle_uncopied_passes: u64,
        restart_calls: u64,
    }

    struct RestartControl {
        state: std::sync::Mutex<ControlState>,
        moved: std::sync::Condvar,
    }

    impl RestartControl {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: std::sync::Mutex::new(ControlState {
                    log: 0,
                    left: 0,
                    allow_restart: false,
                    checkpoint_passes: 0,
                    idle_uncopied_passes: 0,
                    restart_calls: 0,
                }),
                moved: std::sync::Condvar::new(),
            })
        }

        fn set_log(&self, log: u64, left: u64) {
            let mut s = self.state.lock().unwrap();
            s.log = log;
            s.left = left;
            self.moved.notify_all();
        }

        fn set_allow_restart(&self, allow: bool) {
            self.state.lock().unwrap().allow_restart = allow;
        }

        fn restart_calls(&self) -> u64 {
            self.state.lock().unwrap().restart_calls
        }

        fn checkpoint_passes(&self) -> u64 {
            self.state.lock().unwrap().checkpoint_passes
        }

        fn idle_uncopied_passes(&self) -> u64 {
            self.state.lock().unwrap().idle_uncopied_passes
        }

        fn wait_restarts(&self, target: u64, deadline: Instant) {
            let mut s = self.state.lock().unwrap();
            while s.restart_calls < target {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !left.is_zero(),
                    "timed out waiting for {target} restart calls (at {})",
                    s.restart_calls
                );
                s = self.moved.wait_timeout(s, left).unwrap().0;
            }
        }

        fn wait_checkpoints(&self, target: u64, deadline: Instant) {
            let mut s = self.state.lock().unwrap();
            while s.checkpoint_passes < target {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !left.is_zero(),
                    "timed out waiting for {target} checkpoint passes (at {})",
                    s.checkpoint_passes
                );
                s = self.moved.wait_timeout(s, left).unwrap().0;
            }
        }

        fn wait_idle_uncopied(&self, target: u64, deadline: Instant) {
            let mut s = self.state.lock().unwrap();
            while s.idle_uncopied_passes < target {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !left.is_zero(),
                    "timed out waiting for checkpointer to settle idle (at {})",
                    s.idle_uncopied_passes
                );
                s = self.moved.wait_timeout(s, left).unwrap().0;
            }
        }
    }

    struct RestartEngine {
        rows: MemRows,
        flush: Arc<FlushGate>,
        control: Arc<RestartControl>,
    }

    impl Engine for RestartEngine {
        type Row = MemRow;
        type Reader = (MemRows, Arc<RestartControl>);

        fn key(row: &MemRow) -> &str {
            &row.key
        }

        fn row_bytes(row: &MemRow) -> usize {
            row.bytes
        }

        fn apply(&mut self, rows: &[MemRow]) -> anyhow::Result<usize> {
            let mut guard = self.rows.lock().unwrap();
            for r in rows {
                guard.push((r.key.clone(), r.val));
            }
            Ok(rows.len())
        }

        fn flusher(&self) -> Option<Flush> {
            Some(self.flush.plain_flush())
        }

        fn opener(&self) -> Option<Opener<Self::Reader>> {
            let rows = Arc::clone(&self.rows);
            let control = Arc::clone(&self.control);
            Some(Arc::new(move || {
                Ok((Arc::clone(&rows), Arc::clone(&control)))
            }))
        }

        fn checkpoint(reader: &mut Self::Reader) -> anyhow::Result<Checkpointed> {
            let mut s = reader.1.state.lock().unwrap();
            s.checkpoint_passes += 1;
            let out = Checkpointed {
                log: s.log,
                left: s.left,
            };
            reader.1.moved.notify_all();
            Ok(out)
        }

        fn uncopied(reader: &mut Self::Reader) -> anyhow::Result<Option<Checkpointed>> {
            let mut s = reader.1.state.lock().unwrap();
            if s.log == 0 {
                s.idle_uncopied_passes += 1;
                reader.1.moved.notify_all();
            }
            Ok(Some(Checkpointed {
                log: s.log,
                left: s.left,
            }))
        }

        fn restart_log(&mut self) -> anyhow::Result<bool> {
            let mut s = self.control.state.lock().unwrap();
            s.restart_calls += 1;
            let ok = s.allow_restart;
            if ok {
                s.log = 0;
                s.left = 0;
            }
            self.control.moved.notify_all();
            Ok(ok)
        }
    }

    let held = FlushGate::holding([1]);
    let control = RestartControl::new();
    let rows = Arc::new(std::sync::Mutex::new(Vec::new()));
    let store = Store::start(
        RestartEngine {
            rows: Arc::clone(&rows),
            flush: Arc::clone(&held),
            control: Arc::clone(&control),
        },
        Config {
            log_frames: 64,
            checkpoint_every: Duration::from_millis(1),
            idle_every: Duration::from_secs(60),
            ..Config::default()
        },
    )
    .unwrap();
    let watch = CommitWatch::attach(&store);
    let deadline = Instant::now() + Duration::from_secs(10);

    // Seed commits and holds flush 1.
    store.put(vec![mem_row("seed", 0, 0)]).unwrap();
    held.wait_began(1);
    watch.wait_at_least(1);

    // Phase 1: park writes while flush 1 is held, then trigger a brand-new checkpointer restart
    // request that will be refused (`Ok(false)`). The writer must wake immediately out of
    // coalescing, commit the parked rows, and try `restart_log` once while flush 1 is still held.
    store.put(vec![mem_row("a", 1, 0)]).unwrap();
    store.put(vec![mem_row("a2", 2, 0)]).unwrap();
    let _ = store
        .read_committed(
            deadline,
            |(r, _)| Ok(r.lock().unwrap().len()),
            |e| Ok(e.rows.lock().unwrap().len()),
        )
        .unwrap();
    assert_eq!(store.counters().commits, 1);

    control.set_log(128, 0);
    control.wait_restarts(1, deadline);
    assert_eq!(store.counters().commits, 2);
    assert_eq!(held.began(), 1);

    // Phase 2: while refused (`Ok(false)`) and `(log, left)` remains above bound, repeated
    // checkpointer passes must not spin or re-wake the writer, and new intra-flush writes stay
    // coalesced.
    let passes = control.checkpoint_passes();
    control.wait_checkpoints(passes + 5, deadline);
    assert_eq!(
        control.restart_calls(),
        1,
        "refused restart must not re-wake idle writer on subsequent checkpointer passes"
    );

    let tb = store.put(vec![mem_row("b", 3, 0)]).unwrap();
    let tc = store.put(vec![mem_row("c", 4, 0)]).unwrap();
    let passes = control.checkpoint_passes();
    control.wait_checkpoints(passes + 5, deadline);
    assert_eq!(
        store.counters().commits,
        2,
        "refused restart must not break coalescing on subsequent intra-flush writes"
    );
    assert_eq!(control.restart_calls(), 1);

    // Phase 3: clear checkpointer's view and wait for it to settle non-draining so no stale pass
    // races Phase 4, allow restart, and release flush 1. The coalesced commit turn retries the
    // refused restart (`Ok(true)`) and returns to `Idle`.
    let settled = control.idle_uncopied_passes();
    control.set_log(0, 0);
    control.wait_idle_uncopied(settled + 1, deadline);
    assert_eq!(control.restart_calls(), 1);

    control.set_allow_restart(true);
    held.release_all();
    control.wait_restarts(2, deadline);
    store.durable(&tb, deadline).unwrap();
    store.durable(&tc, deadline).unwrap();
    store.sync(deadline).unwrap();
    assert_eq!(store.counters().commits, 3);
    assert_eq!(control.restart_calls(), 2);
    assert_eq!(rows.lock().unwrap().len(), 5);

    // Phase 4: with the writer completely idle (`idle_every = 60s`), a brand-new checkpointer
    // restart request must wake the writer immediately without waiting for `idle_every`.
    control.set_log(128, 0);
    control.wait_restarts(3, deadline);
    assert_eq!(store.counters().commits, 3);
    assert_eq!(control.restart_calls(), 3);
}
