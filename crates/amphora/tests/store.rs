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

/// Isolates tests that deliberately saturate process-global `Use::Queues` pressure (write lock)
/// from each other and from `Events`-backed coalescing tests whose non-zero `row_bytes` respond to
/// cross-store `Budget` pressure (read lock).
static BUDGET_LOCK: std::sync::RwLock<()> = std::sync::RwLock::new(());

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
    let _no_budget_pressure = BUDGET_LOCK.read().unwrap();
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
    let _no_budget_pressure = BUDGET_LOCK.read().unwrap();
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
    let _no_budget_pressure = BUDGET_LOCK.read().unwrap();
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

    // Part B: while flush 1 is held (unmeasured flush_dur == 0 on a fresh store, avoiding Part A's
    // unheld no-op FlushGate timing) and durable() is waiting on "d4", a key-scoped read of "d4"
    // must commit and return immediately while durable() keeps waiting for flush 1 + flush 2.
    let held_b = FlushGate::holding([1]);
    let lab_b = self::lab(Config::default(), Some(held_b.plain_flush()));
    let store_b = &lab_b.store;
    store_b.put(vec![row("p2", 0)]).unwrap();
    held_b.wait_began(1);
    assert_eq!(store_b.counters().commits, 1);

    let t4 = store_b.put(vec![row("d4", 1)]).unwrap();
    std::thread::scope(|s| {
        let sd = store_b.clone();
        let t4_c = t4.clone();
        let wait_durable = s.spawn(move || sd.durable(&t4_c, soon()));
        let _ = store_b
            .read_committed(soon(), |r| count_on(r, "p2"), |e| count_on(&mut e.db, "p2"))
            .unwrap();
        assert_eq!(store_b.counters().commits, 1);

        // RYW read commits "d4" immediately while flush 1 is still held.
        assert_eq!(count(store_b, "d4"), 1);
        assert_eq!(store_b.counters().commits, 2);
        assert!(
            !wait_durable.is_finished(),
            "durable() must still wait for flush 2 even after read() forced commit"
        );

        held_b.release(1);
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
    let _budget_guard = BUDGET_LOCK.write().unwrap();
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
    let _budget_guard = BUDGET_LOCK.write().unwrap();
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
    let _budget_guard = BUDGET_LOCK.write().unwrap();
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
    let _no_budget_pressure = BUDGET_LOCK.read().unwrap();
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

fn park_for(dur: Duration) {
    let began = Instant::now();
    while began.elapsed() < dur {
        let left = dur.saturating_sub(began.elapsed());
        if !left.is_zero() {
            std::thread::park_timeout(left);
        }
    }
}

/// Holds the store's writer thread inside a `Store::run` job until the returned release channel is
/// dropped or signaled, so tests can deterministically queue a multi-message backlog into the
/// writer inbox before the writer wakes.
struct WriterHold {
    release: Option<std::sync::mpsc::Sender<()>>,
    handle: Option<std::thread::JoinHandle<anyhow::Result<()>>>,
}

impl WriterHold {
    fn acquire<E: Engine>(store: &Store<E>) -> Self {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let s = store.clone();
        let handle = std::thread::spawn(move || {
            s.run(soon(), move |_| {
                let _ = entered_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
                Ok(())
            })
        });
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("writer did not enter hold job");
        Self {
            release: Some(release_tx),
            handle: Some(handle),
        }
    }

    fn release(mut self) {
        drop(self.release.take());
        if let Some(handle) = self.handle.take() {
            handle.join().unwrap().unwrap();
        }
    }
}

impl Drop for WriterHold {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Recorded commit observation from `WaveEngine::apply_batches`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WaveCommit {
    rows: usize,
    batches: usize,
    active_flushes_at_apply: usize,
}

type WaveApplyHook = Arc<dyn Fn(usize, usize) + Send + Sync>;
type WaveFlushHook = Arc<dyn Fn(u64) -> std::io::Result<()> + Send + Sync>;

struct WaveState {
    rows: Vec<(String, i64)>,
    commits: Vec<WaveCommit>,
    active_flushes: usize,
    flushes_began: u64,
    restart_calls: u64,
    log_frames: u64,
    high_log_checkpoints: u64,
}

struct WaveShared {
    state: std::sync::Mutex<WaveState>,
    moved: std::sync::Condvar,
}

impl WaveShared {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(WaveState {
                rows: Vec::new(),
                commits: Vec::new(),
                active_flushes: 0,
                flushes_began: 0,
                restart_calls: 0,
                log_frames: 0,
                high_log_checkpoints: 0,
            }),
            moved: std::sync::Condvar::new(),
        })
    }

    fn commits(&self) -> Vec<WaveCommit> {
        self.state.lock().unwrap().commits.clone()
    }

    fn row_count(&self) -> usize {
        self.state.lock().unwrap().rows.len()
    }

    fn flushes_began(&self) -> u64 {
        self.state.lock().unwrap().flushes_began
    }

    fn set_log_frames(&self, frames: u64) {
        self.state.lock().unwrap().log_frames = frames;
        self.moved.notify_all();
    }

    fn wait_high_log_checkpoints(&self, target: u64, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut s = self.state.lock().unwrap();
        while s.high_log_checkpoints < target {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for {target} high-log checkpoint passes (at {})",
                s.high_log_checkpoints
            );
            s = self.moved.wait_timeout(s, left).unwrap().0;
        }
    }

    fn wait_restarts(&self, target: u64, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut s = self.state.lock().unwrap();
        while s.restart_calls < target {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for {target} restart_log calls (at {})",
                s.restart_calls
            );
            s = self.moved.wait_timeout(s, left).unwrap().0;
        }
    }

    fn wait_commits(&self, target: usize, timeout: Duration) -> Vec<WaveCommit> {
        let deadline = Instant::now() + timeout;
        let mut s = self.state.lock().unwrap();
        while s.commits.len() < target {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for {target} commits (saw {}: {:?})",
                s.commits.len(),
                s.commits
            );
            s = self.moved.wait_timeout(s, left).unwrap().0;
        }
        s.commits.clone()
    }
}

enum WaveFlusherMode {
    Plain(WaveFlushHook),
    Settled(WaveFlushHook),
    SettledConcurrent(WaveFlushHook, usize),
}

struct WaveEngine {
    shared: Arc<WaveShared>,
    apply_hook: Option<WaveApplyHook>,
    flusher_mode: Option<WaveFlusherMode>,
}

impl Engine for WaveEngine {
    type Row = MemRow;
    type Reader = Arc<WaveShared>;

    fn key(row: &MemRow) -> &str {
        &row.key
    }

    fn row_bytes(row: &MemRow) -> usize {
        row.bytes
    }

    fn apply(&mut self, rows: &[MemRow]) -> anyhow::Result<usize> {
        let (commit_idx, _) = {
            let s = self.shared.state.lock().unwrap();
            (s.commits.len() + 1, s.active_flushes)
        };
        if let Some(hook) = &self.apply_hook {
            hook(commit_idx, rows.len());
        }
        let mut s = self.shared.state.lock().unwrap();
        let active_flushes_at_apply = s.active_flushes;
        for r in rows {
            s.rows.push((r.key.clone(), r.val));
        }
        s.commits.push(WaveCommit {
            rows: rows.len(),
            batches: 1,
            active_flushes_at_apply,
        });
        self.shared.moved.notify_all();
        Ok(rows.len())
    }

    fn apply_batches(&mut self, rows: &[MemRow], ends: &[usize]) -> anyhow::Result<(usize, usize)> {
        let commit_idx = self.shared.state.lock().unwrap().commits.len() + 1;
        if let Some(hook) = &self.apply_hook {
            hook(commit_idx, rows.len());
        }
        let mut s = self.shared.state.lock().unwrap();
        let active_flushes_at_apply = s.active_flushes;
        for r in rows {
            s.rows.push((r.key.clone(), r.val));
        }
        s.commits.push(WaveCommit {
            rows: rows.len(),
            batches: ends.len(),
            active_flushes_at_apply,
        });
        self.shared.moved.notify_all();
        Ok((ends.len(), rows.len()))
    }

    fn flusher(&self) -> Option<Flush> {
        let Some(WaveFlusherMode::Plain(hook)) = &self.flusher_mode else {
            return None;
        };
        let shared = Arc::clone(&self.shared);
        let hook = Arc::clone(hook);
        Some(Box::new(move || {
            let id = {
                let mut s = shared.state.lock().unwrap();
                s.flushes_began += 1;
                s.active_flushes += 1;
                shared.moved.notify_all();
                s.flushes_began
            };
            let res = hook(id);
            {
                let mut s = shared.state.lock().unwrap();
                s.active_flushes = s.active_flushes.saturating_sub(1);
                shared.moved.notify_all();
            }
            res
        }))
    }

    fn settled_flusher(&self) -> Option<amphora::store::SettledFlush> {
        let (WaveFlusherMode::Settled(hook) | WaveFlusherMode::SettledConcurrent(hook, _)) =
            self.flusher_mode.as_ref()?
        else {
            return None;
        };
        let shared = Arc::clone(&self.shared);
        let hook = Arc::clone(hook);
        Some(Box::new(move |settle| {
            let id = {
                let mut s = shared.state.lock().unwrap();
                s.flushes_began += 1;
                s.active_flushes += 1;
                shared.moved.notify_all();
                s.flushes_began
            };
            let res = hook(id);
            {
                let mut s = shared.state.lock().unwrap();
                s.active_flushes = s.active_flushes.saturating_sub(1);
                shared.moved.notify_all();
            }
            match &res {
                Ok(()) => settle(Ok(())),
                Err(e) => settle(Err(std::io::Error::new(e.kind(), e.to_string()))),
            }
            res
        }))
    }

    fn flush_concurrency(&self) -> usize {
        match &self.flusher_mode {
            Some(WaveFlusherMode::SettledConcurrent(_, slots)) => *slots,
            _ => 1,
        }
    }

    fn opener(&self) -> Option<Opener<Self::Reader>> {
        let shared = Arc::clone(&self.shared);
        Some(Arc::new(move || Ok(Arc::clone(&shared))))
    }

    fn checkpoint(reader: &mut Self::Reader) -> anyhow::Result<Checkpointed> {
        let mut s = reader.state.lock().unwrap();
        let log = s.log_frames;
        if log > 0 {
            s.high_log_checkpoints += 1;
            reader.moved.notify_all();
        }
        Ok(Checkpointed { log, left: 0 })
    }

    fn uncopied(reader: &mut Self::Reader) -> anyhow::Result<Option<Checkpointed>> {
        let log = reader.state.lock().unwrap().log_frames;
        Ok(Some(Checkpointed { log, left: 0 }))
    }

    fn restart_log(&mut self) -> anyhow::Result<bool> {
        let mut s = self.shared.state.lock().unwrap();
        s.restart_calls += 1;
        s.log_frames = 0;
        self.shared.moved.notify_all();
        Ok(true)
    }
}

/// W4-A5 / Fix-A R2 (no-picked-constants, AC-T1.1.1): default `Config::default()` has no arbitrary
/// 512-row ceiling:
/// - Under fsync-bound timing on a single-handle WAL (`apply_dur <= flush_dur`), >512 queued
///   writes (`600`) drain into one single commit wave (`[600]`) and one flush.
/// - Under CPU-apply-bound timing (`apply_dur > flush_dur`), both single-handle WAL and multi-slot
///   backends split `1,200` queued writes into `k = 2` double-buffered waves (`[600, 600]`, each
///   wave >512 rows).
#[test]
fn w4a5_default_config_batches_over_512_queued_writes_into_one_wave_when_apply_bound() {
    // Regime A: single-handle fsync-bound (`apply_dur <= flush_dur`) commits all 600 rows (>512)
    // in one single wave and one flush.
    {
        let shared = WaveShared::new();
        let last_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let last_apply_hook = Arc::clone(&last_apply);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
            if commit_idx == 1 {
                let began = Instant::now();
                park_for(Duration::from_millis(1));
                *last_apply_hook.lock().unwrap() = began.elapsed();
            }
        });
        let last_apply_flush = Arc::clone(&last_apply);
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            if id == 1 {
                let apply = *last_apply_flush.lock().unwrap();
                park_for(apply.saturating_mul(6).max(Duration::from_millis(15)));
            }
            Ok(())
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
            },
            Config {
                flushers: 1,
                ..Config::default()
            },
        )
        .unwrap();

        let warmup = store.put(vec![mem_row("warm", 0, 0)]).unwrap();
        store.durable(&warmup, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }
        assert_eq!(shared.commits().len(), 1);

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..600i64 {
            last = Some(store.put(vec![mem_row("fsync-bulk", seq, 0)]).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        let after: Vec<usize> = shared.commits()[1..].iter().map(|c| c.rows).collect();
        assert_eq!(
            after,
            vec![600],
            "single-handle fsync-bound store must batch >512 queued writes into one wave"
        );
        assert_eq!(shared.flushes_began(), 2);
        assert_eq!(shared.row_count(), 601);
    }

    // Regime B: CPU-apply-bound (`apply_dur > flush_dur`) splits 1,200 queued writes into 2
    // double-buffered waves of [600, 600] (each >512, zero picked ceiling) on both single-handle
    // and multi-slot backends.
    for (label, concurrent_slots, flushers) in [
        ("default-single-handle", None, 1usize),
        ("multi-slot-apply-bound", Some(2), 2),
    ] {
        let shared = WaveShared::new();
        let flush_dur = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let flush_dur_apply = Arc::clone(&flush_dur);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
            if commit_idx == 1 {
                let prev_flush = *flush_dur_apply.lock().unwrap();
                let target = prev_flush.saturating_mul(4).max(Duration::from_millis(15));
                park_for(target);
            }
        });
        let flush_dur_hook = Arc::clone(&flush_dur);
        let flush_hook: WaveFlushHook = Arc::new(move |_id| {
            let began = Instant::now();
            *flush_dur_hook.lock().unwrap() = began.elapsed();
            Ok(())
        });
        let flusher_mode = match concurrent_slots {
            Some(slots) => WaveFlusherMode::SettledConcurrent(flush_hook, slots),
            None => WaveFlusherMode::Plain(flush_hook),
        };
        let engine = WaveEngine {
            shared: Arc::clone(&shared),
            apply_hook: Some(apply_hook),
            flusher_mode: Some(flusher_mode),
        };
        let store = Store::start(
            engine,
            Config {
                flushers,
                ..Config::default()
            },
        )
        .unwrap();

        // Warm up one apply-bound cycle so `apply_dur > flush_dur` is measured live.
        let warmup = store.put(vec![mem_row("warm", 0, 0)]).unwrap();
        store.durable(&warmup, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }
        let before = shared.commits().len();
        assert_eq!(before, 1, "{label}");

        // Queue 1,200 single-row batches (>2x old 512 ceiling) while writer is held.
        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..1_200i64 {
            last = Some(store.put(vec![mem_row("bulk", seq, 0)]).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        let after: Vec<usize> = shared.commits()[before..].iter().map(|c| c.rows).collect();
        assert_eq!(
            after,
            vec![600, 600],
            "{label}: must split 1,200 apply-bound writes into 2 waves of [600, 600] (>512 each)"
        );
        assert_eq!(shared.row_count(), 1_201, "{label}");
    }
}

/// W4-A5 (no-picked-constants, AC-T1.1.1, Decision 14): when `flush_dur > apply_dur` with a
/// backlog of queued writes:
/// - Single-handle serialized WALs (`Engine::flush_concurrency() == 1`, whether using
///   `Engine::flusher()` or `Engine::settled_flusher()`, even with `flushers > 1`) and
///   single-flusher stores (`flushers == 1`, even if `flush_concurrency > 1`) NEVER split (`k = 1`,
///   committing the whole backlog in 1 wave and 1 flush).
/// - Multi-target backends (`Engine::flush_concurrency() >= 2` with `flushers >= 2`) overlap later
///   waves' `apply` with earlier waves' in-flight flushes up to `min(flushers, flush_concurrency)`.
#[test]
fn w4a5_adaptive_wave_split_overlaps_apply_with_in_flight_flush_and_caps_plain_vs_settled() {
    struct Case {
        label: &'static str,
        settled: bool,
        flush_concurrency: Option<usize>,
        flushers: usize,
        backlog: usize,
        expected_waves: Vec<usize>,
    }

    let cases = [
        Case {
            label: "plain-1-flusher-no-split",
            settled: false,
            flush_concurrency: None,
            flushers: 1,
            backlog: 10,
            expected_waves: vec![10],
        },
        Case {
            label: "plain-2-flushers-single-handle-no-split",
            settled: false,
            flush_concurrency: None,
            flushers: 2,
            backlog: 12,
            expected_waves: vec![12],
        },
        Case {
            label: "settled-3-flushers-default-single-handle-no-split",
            settled: true,
            flush_concurrency: None,
            flushers: 3,
            backlog: 12,
            expected_waves: vec![12],
        },
        Case {
            label: "settled-1-flusher-concurrent-3-no-split",
            settled: true,
            flush_concurrency: Some(3),
            flushers: 1,
            backlog: 12,
            expected_waves: vec![12],
        },
        Case {
            label: "settled-2-flushers-concurrent-2-capped-at-2",
            settled: true,
            flush_concurrency: Some(2),
            flushers: 2,
            backlog: 12,
            expected_waves: vec![6, 6],
        },
        Case {
            label: "settled-3-flushers-concurrent-3-capped-at-3",
            settled: true,
            flush_concurrency: Some(3),
            flushers: 3,
            backlog: 12,
            expected_waves: vec![4, 4, 4],
        },
    ];

    for case in cases {
        let shared = WaveShared::new();
        let warmup_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let k = case.expected_waves.len();
        // Hold flushes 2..=k (the flushes for waves 1..=(k-1)) so every overlapping wave applies
        // while all prior wave flushes are guaranteed in flight. When k == 1, no flush is held.
        let held_flushes: Vec<u64> = (2..=u64::try_from(k).unwrap()).collect();
        let gate = FlushGate::holding(held_flushes.iter().copied());

        let warmup_apply_hook = Arc::clone(&warmup_apply);
        let gate_apply = Arc::clone(&gate);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
            if commit_idx == 1 {
                let began = Instant::now();
                park_for(Duration::from_millis(2));
                *warmup_apply_hook.lock().unwrap() = began.elapsed();
            } else if commit_idx >= 3 && commit_idx <= k + 1 {
                // Wave `w = commit_idx - 1` (for w >= 2) must overlap with wave `w - 1`'s flush
                // (flush id == w == commit_idx - 1). Waiting here proves the prior wave's flush
                // ACTUALLY started before this wave finished applying!
                let prior_flush = u64::try_from(commit_idx - 1).unwrap();
                gate_apply.wait_began(prior_flush);
            }
        });

        let warmup_apply_flush = Arc::clone(&warmup_apply);
        let gate_flush = Arc::clone(&gate);
        let ratio_mult = u32::try_from(k.saturating_add(2)).unwrap();
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            if id == 1 {
                let apply = *warmup_apply_flush.lock().unwrap();
                let target = apply
                    .saturating_mul(ratio_mult)
                    .max(Duration::from_millis(12));
                park_for(target);
            }
            gate_flush.enter();
            Ok(())
        });

        let flusher_mode = match (case.settled, case.flush_concurrency) {
            (true, Some(slots)) => WaveFlusherMode::SettledConcurrent(flush_hook, slots),
            (true, None) => WaveFlusherMode::Settled(flush_hook),
            (false, _) => WaveFlusherMode::Plain(flush_hook),
        };
        let engine = WaveEngine {
            shared: Arc::clone(&shared),
            apply_hook: Some(apply_hook),
            flusher_mode: Some(flusher_mode),
        };
        let store = Store::start(
            engine,
            Config {
                flushers: case.flushers,
                ..Config::default()
            },
        )
        .unwrap();

        // Warmup cycle establishes `flush_dur >= (k + 2) * apply_dur` and leaves all flushers idle.
        let seed = store.put(vec![mem_row("seed", 0, 0)]).unwrap();
        store.durable(&seed, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }
        assert_eq!(shared.commits().len(), 1, "{}: warmup commit", case.label);

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..i64::try_from(case.backlog).unwrap() {
            last = Some(store.put(vec![mem_row("w", seq, 0)]).unwrap());
        }
        hold.release();

        if k == 1 {
            store.durable(last.as_ref().unwrap(), soon()).unwrap();
            store.sync(soon()).unwrap();
            while store.counters().flushes < 2 {
                std::thread::yield_now();
            }
            let commits = shared.commits();
            let wave_rows: Vec<usize> = commits[1..].iter().map(|c| c.rows).collect();
            assert_eq!(
                wave_rows, case.expected_waves,
                "{}: single-slot backend must commit whole backlog in 1 wave without splitting, got {commits:?}",
                case.label
            );
            assert_eq!(
                shared.flushes_began(),
                2,
                "{}: single-slot backend must flush once for warmup and once for the entire backlog",
                case.label
            );
        } else {
            // All `k` waves MUST commit BEFORE any held wave flush is released.
            let commits = shared.wait_commits(1 + k, Duration::from_secs(3));
            let wave_rows: Vec<usize> = commits[1..].iter().map(|c| c.rows).collect();
            assert_eq!(
                wave_rows, case.expected_waves,
                "{}: expected {k} waves {:?}, got {commits:?}",
                case.label, case.expected_waves
            );
            // Every wave after Wave 1 observed prior waves' flushes actively in flight.
            for (idx, commit) in commits[2..].iter().enumerate() {
                let expected_in_flight = idx + 1;
                assert!(
                    commit.active_flushes_at_apply >= expected_in_flight,
                    "{}: wave {} applied with {} flushes in flight (expected >= {})",
                    case.label,
                    idx + 2,
                    commit.active_flushes_at_apply,
                    expected_in_flight
                );
            }

            gate.release_all();
            store.durable(last.as_ref().unwrap(), soon()).unwrap();
            store.sync(soon()).unwrap();
        }
        assert_eq!(shared.row_count(), 1 + case.backlog, "{}", case.label);
    }
}

/// W4-A5 / Fix-A R2 (no-picked-constants, AC-T1.1.1): a 1-row `reader_wait` commit must NOT poison
/// the adaptive `(apply_dur, flush_dur)` timing state across regime boundaries:
/// 1. Single-slot fsync-bound (`apply <= flush`, `k = 1`) stays `k = 1` after a slow-apply /
///    fast-flush 1-row `reader_wait` commit.
/// 2. Multi-slot flush-bound (`flush >> apply`, `k = 3` on 3 slots) stays `k = 3` after a
///    slow-apply / fast-flush 1-row `reader_wait` commit.
///
/// The apply-bound single-slot `k = 2` direction is verified with deterministic
/// `reader_wait_keys` synchronization in `store::tests::w4a5_fix_a_r2_unit_one_row_ryw_does_not_poison_apply_bound_timing`.
#[test]
fn w4a5_one_row_reader_wait_commit_does_not_poison_adaptive_timing() {
    // Direction 1: single-slot fsync-bound (`apply_dur <= flush_dur` -> `k = 1`) stays `k = 1`
    // after a slow-apply (60 ms) / fast-flush 1-row `reader_wait` commit.
    {
        let shared = WaveShared::new();
        let warmup_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        // Hold Flush 2 (covering `p1`) so `ryw` parks in `pending`, and Flush 3 covers ONLY `ryw`.
        let flush_gate = FlushGate::holding([2]);

        let wa = Arc::clone(&warmup_apply);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
            if commit_idx == 1 || commit_idx == 2 {
                let began = Instant::now();
                park_for(Duration::from_millis(2));
                *wa.lock().unwrap() = began.elapsed();
            } else if commit_idx == 3 {
                // Commit 3 is the 1-row `reader_wait` commit: slow apply (60 ms > flush 2!).
                park_for(Duration::from_millis(60));
            }
        });
        let wf = Arc::clone(&warmup_apply);
        let gate_flush = Arc::clone(&flush_gate);
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            gate_flush.enter();
            if id == 1 || id == 2 {
                let apply = *wf.lock().unwrap();
                park_for(apply.saturating_mul(6).max(Duration::from_millis(20)));
            }
            // Flush 3 covers ONLY `ryw`: instant (~0 ms). Neither Commit 3's 60 ms apply nor
            // Flush 3's instant sync may poison fsync-bound timing into apply-bound `k = 2`.
            Ok(())
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
            },
            Config {
                flushers: 1,
                ..Config::default()
            },
        )
        .unwrap();

        let w = store
            .put(vec![mem_row("w", 1, 0), mem_row("w", 2, 0)])
            .unwrap();
        store.durable(&w, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        let p1 = store
            .put(vec![mem_row("p1", 1, 0), mem_row("p1", 2, 0)])
            .unwrap();
        flush_gate.wait_began(2);

        let ryw = store.put(vec![mem_row("ryw", 1, 0)]).unwrap();
        store.committed(Some("ryw"), soon()).unwrap();

        flush_gate.release(2);
        store.durable(&p1, soon()).unwrap();
        store.durable(&ryw, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 3 {
            std::thread::yield_now();
        }
        assert_eq!(shared.commits().len(), 3);

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..10i64 {
            last = Some(store.put(vec![mem_row("post", seq, 0)]).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        let post: Vec<usize> = shared.commits()[3..].iter().map(|c| c.rows).collect();
        assert_eq!(
            post,
            vec![10],
            "1-row reader_wait commit must not poison fsync-bound single-slot timing into k = 2"
        );
    }

    // Direction 2: 3-slot flush-bound (`flush_dur >> apply_dur` -> `k = 3`) stays `k = 3` after a
    // slow-apply (60 ms) / fast-flush 1-row `reader_wait` commit (if poisoned to `apply > flush`,
    // `adaptive_wave_count` would drop to `k = 2` -> `[6, 6]` instead of `[4, 4, 4]`).
    {
        let shared = WaveShared::new();
        let warmup_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        // Hold Flushes 2, 3, 4 (all 3 flushers busy for 1-row RYW) and Flushes 6, 7 (Waves 1 & 2
        // of the post-RYW 3-wave backlog).
        let flush_gate = FlushGate::holding([2, 3, 4, 6, 7]);

        let warmup_apply_hook = Arc::clone(&warmup_apply);
        let gate_apply = Arc::clone(&flush_gate);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
            if commit_idx <= 4 {
                let began = Instant::now();
                park_for(Duration::from_millis(2));
                *warmup_apply_hook.lock().unwrap() = began.elapsed();
            } else if commit_idx == 5 {
                // Commit 5 is the 1-row `reader_wait` commit: deliberately slow apply (60 ms)!
                park_for(Duration::from_millis(60));
            } else if commit_idx == 7 {
                // Wave 2 overlaps Wave 1's Flush 6.
                gate_apply.wait_began(6);
            } else if commit_idx == 8 {
                // Wave 3 overlaps Wave 2's Flush 7.
                gate_apply.wait_began(7);
            }
        });

        let warmup_apply_flush = Arc::clone(&warmup_apply);
        let gate_flush = Arc::clone(&flush_gate);
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            gate_flush.enter();
            if id <= 4 {
                let apply = *warmup_apply_flush.lock().unwrap();
                park_for(apply.saturating_mul(6).max(Duration::from_millis(18)));
            }
            Ok(())
        });

        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::SettledConcurrent(flush_hook, 3)),
            },
            Config {
                flushers: 3,
                ..Config::default()
            },
        )
        .unwrap();

        let w = store
            .put(vec![mem_row("w", 1, 0), mem_row("w", 2, 0)])
            .unwrap();
        store.durable(&w, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        let p1 = store
            .put(vec![mem_row("p1", 1, 0), mem_row("p1", 2, 0)])
            .unwrap();
        flush_gate.wait_began(2);
        let p2 = store
            .put(vec![mem_row("p2", 1, 0), mem_row("p2", 2, 0)])
            .unwrap();
        flush_gate.wait_began(3);
        let p3 = store
            .put(vec![mem_row("p3", 1, 0), mem_row("p3", 2, 0)])
            .unwrap();
        flush_gate.wait_began(4);

        let ryw = store.put(vec![mem_row("ryw", 1, 0)]).unwrap();
        store.committed(Some("ryw"), soon()).unwrap();
        flush_gate.release(2);
        flush_gate.release(3);
        flush_gate.release(4);
        store.durable(&p1, soon()).unwrap();
        store.durable(&p2, soon()).unwrap();
        store.durable(&p3, soon()).unwrap();
        store.durable(&ryw, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 5 {
            std::thread::yield_now();
        }
        assert_eq!(shared.commits().len(), 5);

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..12i64 {
            last = Some(store.put(vec![mem_row("post", seq, 0)]).unwrap());
        }
        hold.release();

        let commits = shared.wait_commits(8, Duration::from_secs(3));
        let post: Vec<usize> = commits[5..].iter().map(|c| c.rows).collect();
        assert_eq!(
            post,
            vec![4, 4, 4],
            "1-row reader_wait commit must not poison 3-slot flush-bound timing out of k = 3"
        );
        assert!(commits[6].active_flushes_at_apply >= 1);
        assert!(commits[7].active_flushes_at_apply >= 2);

        flush_gate.release_all();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();
    }
}

/// W4-A5 (never-trade-functionality, AC-T1.1.1, CLAUDE.md §1-§3):
/// 1. A single `Msg::Rows` batch is NEVER split, even under wave-splitting or a smaller explicit
///    `commit_rows`.
/// 2. A queued `Msg::Run` barrier commits all preceding rows without wave-splitting and executes
///    in strict FIFO order.
/// 3. `RestartSignal`, `disk_failed`, and `Use::Queues` `budget_pressure` yield immediately.
#[test]
fn w4a5_never_splits_single_batch_and_yields_immediately_on_barriers() {
    // 1. Single Msg::Rows batch of 700 rows is NEVER split, even under flush-bound wave-splitting
    //    (2-slot backend) and explicit `commit_rows: 16`.
    {
        let shared = WaveShared::new();
        let warmup_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let wa = Arc::clone(&warmup_apply);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _| {
            if commit_idx == 1 {
                let began = Instant::now();
                park_for(Duration::from_millis(2));
                *wa.lock().unwrap() = began.elapsed();
            }
        });
        let wf = Arc::clone(&warmup_apply);
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            if id == 1 {
                park_for(
                    wf.lock()
                        .unwrap()
                        .saturating_mul(6)
                        .max(Duration::from_millis(12)),
                );
            }
            Ok(())
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::SettledConcurrent(flush_hook, 2)),
            },
            Config {
                commit_rows: 16,
                flushers: 2,
                ..Config::default()
            },
        )
        .unwrap();

        let seed = store.put(vec![mem_row("s", 0, 0)]).unwrap();
        store.durable(&seed, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        let huge: Vec<MemRow> = (0..700).map(|i| mem_row("big", i, 0)).collect();
        let t = store.put(huge).unwrap();
        store.durable(&t, soon()).unwrap();
        store.sync(soon()).unwrap();

        let commits = shared.commits();
        assert_eq!(commits.len(), 2, "single 700-row batch must never be split");
        assert_eq!(commits[1].rows, 700);
        assert_eq!(commits[1].batches, 1);
    }

    // 2. `Msg::Run` barrier commits all parked rows in one shot without wave-splitting and
    //    executes in strict FIFO order while a flush is held.
    {
        let shared = WaveShared::new();
        let warmup_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let gate = FlushGate::holding([2]);
        let wa = Arc::clone(&warmup_apply);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _| {
            if commit_idx == 1 {
                let began = Instant::now();
                park_for(Duration::from_millis(2));
                *wa.lock().unwrap() = began.elapsed();
            }
        });
        let wf = Arc::clone(&warmup_apply);
        let gate_flush = Arc::clone(&gate);
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            gate_flush.enter();
            if id == 1 {
                park_for(
                    wf.lock()
                        .unwrap()
                        .saturating_mul(6)
                        .max(Duration::from_millis(12)),
                );
            }
            Ok(())
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
            },
            Config::default(),
        )
        .unwrap();

        let seed = store.put(vec![mem_row("s", 0, 0)]).unwrap();
        store.durable(&seed, soon()).unwrap();
        store.sync(soon()).unwrap();

        // Start and hold Flush 2 so the next 10 puts park in pending, then issue `Msg::Run`
        // directly on this thread with zero sleep.
        store.put(vec![mem_row("hold", 0, 0)]).unwrap();
        gate.wait_began(2);
        for seq in 0..10i64 {
            store.put(vec![mem_row("bar", seq, 0)]).unwrap();
        }
        let seen = store.run(soon(), |e| Ok(e.shared.row_count())).unwrap();
        assert_eq!(
            seen, 12,
            "Msg::Run must observe seed + hold + all 10 queued rows"
        );
        let after: Vec<usize> = shared.commits()[2..].iter().map(|c| c.rows).collect();
        assert_eq!(
            after,
            vec![10],
            "Msg::Run barrier must commit preceding rows in one shot without splitting"
        );
        gate.release_all();
        store.sync(soon()).unwrap();
    }

    // 3. `RestartSignal` yields immediately during a large queued backlog instead of draining all
    //    queued messages before calling `restart_log`.
    {
        let shared = WaveShared::new();
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: None,
                flusher_mode: None,
            },
            Config {
                log_frames: 64,
                checkpoint_every: Duration::from_millis(1),
                ..Config::default()
            },
        )
        .unwrap();

        let hold = WriterHold::acquire(&store);
        for seq in 0..20i64 {
            store.put(vec![mem_row("rst", seq, 0)]).unwrap();
        }
        shared.set_log_frames(256);
        // Wait for at least two high-log checkpoint passes so the first pass has returned and
        // raised `RestartSignal::Requested` before releasing the writer hold.
        shared.wait_high_log_checkpoints(2, Duration::from_secs(3));
        hold.release();

        shared.wait_restarts(1, Duration::from_secs(3));
        store.sync(soon()).unwrap();
        let commits = shared.commits();
        assert_eq!(
            commits[0].rows, 1,
            "RestartSignal::Requested must yield after 1 batch to run restart_log immediately, got {commits:?}"
        );
        assert_eq!(shared.row_count(), 20);
    }

    // 4. `disk_failed` yields immediately and refuses subsequent writes with `Refused::Disk`.
    {
        let shared = WaveShared::new();
        let fail_next = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_flag = Arc::clone(&fail_next);
        let flush_hook: WaveFlushHook = Arc::new(move |_| {
            if fail_flag.load(Ordering::SeqCst) {
                return Err(std::io::Error::other("injected disk failure"));
            }
            Ok(())
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: None,
                flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
            },
            Config::default(),
        )
        .unwrap();

        fail_next.store(true, Ordering::SeqCst);
        let t = store.put(vec![mem_row("d", 1, 0)]).unwrap();
        assert_eq!(store.durable(&t, soon()), Err(Refused::Disk));
        assert_eq!(
            store.put(vec![mem_row("d", 2, 0)]).err(),
            Some(Refused::Disk)
        );
    }

    // 5. `Use::Queues` `budget_pressure` yields immediately during a queued backlog.
    {
        let _budget_guard = BUDGET_LOCK.write().unwrap();
        let chunk = tight_queue_chunk();
        let each = chunk / 4;
        let shared = WaveShared::new();
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: None,
                flusher_mode: None,
            },
            Config::default(),
        )
        .unwrap();

        let hold = WriterHold::acquire(&store);
        // Fill > 1/2 of queue room across 4 batches, leaving room for a waiter that needs `chunk`.
        for seq in 0..4i64 {
            store.put(vec![mem_row("bp", seq, each)]).unwrap();
        }
        let s_wait = store.clone();
        let waiter =
            std::thread::spawn(move || s_wait.put_wait(vec![mem_row("big", 99, chunk)], soon()));
        while store.counters().room_waits == 0 && !waiter.is_finished() {
            std::thread::yield_now();
        }
        hold.release();

        let t_big = waiter.join().unwrap().unwrap();
        store.durable(&t_big, soon()).unwrap();
        store.sync(soon()).unwrap();
        let commits = shared.commits();
        assert!(
            commits[0].rows < 4,
            "budget_pressure must yield promptly to free queue charges instead of draining all batches, got {commits:?}"
        );
        assert_eq!(shared.row_count(), 5);
    }
}

/// W4-A5 (no-hidden-config): explicit `Config { commit_rows: N, .. }` override is honored verbatim
/// for both `N > 0` (under both apply-bound and flush-bound schedules) and `N == 0`.
#[test]
fn w4a5_explicit_commit_rows_override_honored_verbatim_for_zero_and_nonzero() {
    // Subcase A: explicit `commit_rows: 5`, apply-bound (`k = 1`).
    {
        let shared = WaveShared::new();
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: None,
                flusher_mode: None,
            },
            Config {
                commit_rows: 5,
                ..Config::default()
            },
        )
        .unwrap();

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..13i64 {
            last = Some(store.put(vec![mem_row("cap", seq, 0)]).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        let sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
        assert_eq!(sizes, vec![5, 5, 3]);
    }

    // Subcase B: explicit `commit_rows: 3`, flush-bound (`k = 2`, 10 queued rows -> wave target 5
    // clamped down to 3 by explicit `commit_rows: 3`). Hold both Flush 2 and Flush 3 so Flush 3
    // does not finish in ~2 µs and flip timing into apply-bound before the remaining 4 rows drain.
    {
        let shared = WaveShared::new();
        let warmup_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let gate = FlushGate::holding([2, 3]);

        let wa = Arc::clone(&warmup_apply);
        let gate_apply = Arc::clone(&gate);
        let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _| {
            if commit_idx == 1 {
                let began = Instant::now();
                park_for(Duration::from_millis(2));
                *wa.lock().unwrap() = began.elapsed();
            } else if commit_idx == 3 {
                gate_apply.wait_began(2);
            }
        });
        let wf = Arc::clone(&warmup_apply);
        let gate_flush = Arc::clone(&gate);
        let flush_hook: WaveFlushHook = Arc::new(move |id| {
            if id == 1 {
                park_for(
                    wf.lock()
                        .unwrap()
                        .saturating_mul(6)
                        .max(Duration::from_millis(12)),
                );
            }
            gate_flush.enter();
            Ok(())
        });

        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::SettledConcurrent(flush_hook, 2)),
            },
            Config {
                commit_rows: 3,
                flushers: 2,
                ..Config::default()
            },
        )
        .unwrap();

        let seed = store.put(vec![mem_row("s", 0, 0)]).unwrap();
        store.durable(&seed, soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..10i64 {
            last = Some(store.put(vec![mem_row("cap", seq, 0)]).unwrap());
        }
        hold.release();

        // Wave 2 overlaps with held flush 2 while every commit honors `commit_rows == 3`.
        let commits = shared.wait_commits(3, Duration::from_secs(3));
        assert_eq!(commits[1].rows, 3);
        assert_eq!(commits[2].rows, 3);
        assert!(commits[2].active_flushes_at_apply >= 1);

        gate.release_all();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();
        let post: Vec<usize> = shared.commits()[1..].iter().map(|c| c.rows).collect();
        assert_eq!(post, vec![3, 3, 3, 1]);
    }

    // Subcase C: explicit `commit_rows: 0` commits each batch individually and whole.
    {
        let shared = WaveShared::new();
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: None,
                flusher_mode: None,
            },
            Config {
                commit_rows: 0,
                ..Config::default()
            },
        )
        .unwrap();

        let hold = WriterHold::acquire(&store);
        let batch_sizes = [1usize, 2, 1, 3];
        let mut last = None;
        for (b, &sz) in batch_sizes.iter().enumerate() {
            let rows = (0..sz)
                .map(|i| mem_row("z", i64::try_from(b * 10 + i).unwrap(), 0))
                .collect();
            last = Some(store.put(rows).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        let sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
        assert_eq!(sizes, vec![1, 2, 1, 3]);
    }
}

/// W4-A5 R2 P2 #1 (`prefix`, event-driven): with no separate flusher (where every engine commit is
/// immediately durable), committing a strict prefix of a large turn must settle keys, release queue
/// charges, and wake ticket + read waiters immediately after each prefix instead of blocking behind
/// later batches in the same turn.
#[test]
fn w4a5_r2_prefix_commit_publishes_tickets_readers_and_charges_before_later_batches() {
    struct PrefixGateEngine {
        committed: Arc<std::sync::Mutex<Vec<usize>>>,
        tail_entered: Arc<(std::sync::Mutex<(bool, bool)>, std::sync::Condvar)>,
    }

    impl Engine for PrefixGateEngine {
        type Row = MemRow;
        type Reader = ();

        fn key(row: &MemRow) -> &str {
            &row.key
        }

        fn row_bytes(row: &MemRow) -> usize {
            row.bytes
        }

        fn apply(&mut self, _: &[MemRow]) -> anyhow::Result<usize> {
            anyhow::bail!("unexpected fallback")
        }

        fn apply_batches(
            &mut self,
            rows: &[MemRow],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            let written = ends[0];
            if rows[..written].iter().any(|r| r.key == "tail-gate") {
                let (m, cv) = &*self.tail_entered;
                let mut s = m.lock().unwrap();
                s.0 = true;
                cv.notify_all();
                let (s, _) = cv
                    .wait_timeout_while(s, Duration::from_secs(10), |s| !s.1)
                    .unwrap();
                assert!(s.1, "tail-gate was never released");
            }
            self.committed.lock().unwrap().push(written);
            Ok((1, written))
        }
    }

    let _budget_guard = BUDGET_LOCK.write().unwrap();
    let chunk = tight_queue_chunk();
    let each = (chunk / 512).max(1);
    let committed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let tail_entered = Arc::new((
        std::sync::Mutex::new((false, false)),
        std::sync::Condvar::new(),
    ));
    let store = Store::start(
        PrefixGateEngine {
            committed: Arc::clone(&committed),
            tail_entered: Arc::clone(&tail_entered),
        },
        Config::default(),
    )
    .unwrap();

    let hold = WriterHold::acquire(&store);
    let first = store.put(vec![mem_row("early", 0, each)]).unwrap();
    for i in 1..512i64 {
        store.put(vec![mem_row("middle", i, each)]).unwrap();
    }
    let last = store.put(vec![mem_row("tail-gate", 512, each)]).unwrap();
    // Before release, the 513 batches hold ~2/3 of `Use::Queues`, so another `chunk` put fails.
    assert_eq!(
        store.put(vec![mem_row("too-full", 998, chunk)]).err(),
        Some(Refused::Full),
        "all 513 batches must still be charged before the writer drains them"
    );
    hold.release();

    // Wait until the 513th batch enters apply_batches (after the first 512 have committed).
    {
        let (m, cv) = &*tail_entered;
        let s = m.lock().unwrap();
        let (s, _) = cv
            .wait_timeout_while(s, Duration::from_secs(10), |s| !s.0)
            .unwrap();
        assert!(s.0, "513th batch never entered apply_batches");
    }

    assert_eq!(committed.lock().unwrap().len(), 512);
    assert_eq!(
        store.durable(&first, Instant::now()),
        Ok(()),
        "first committed prefix ticket must already be durable while 513th batch is blocked"
    );
    assert_eq!(
        store.committed(Some("early"), Instant::now()),
        Ok(()),
        "first committed prefix key barrier must already be satisfied while 513th batch is blocked"
    );
    // The 512 committed prefixes must already have dropped their `Use::Queues` charges so a new
    // `chunk`-sized put is admitted immediately while the 513th batch is still blocked.
    let reclaimed = store.put(vec![mem_row("reclaimed", 999, chunk)]).expect(
        "charges for the 512 committed prefixes must already be released while 513th batch is held",
    );

    {
        let (m, cv) = &*tail_entered;
        m.lock().unwrap().1 = true;
        cv.notify_all();
    }
    store.durable(&last, soon()).unwrap();
    store.durable(&reclaimed, soon()).unwrap();
    store.sync(soon()).unwrap();
    assert_eq!(committed.lock().unwrap().len(), 514);
}

/// W4-A5 R2 P2 #2 (`fence`, Decision 14, no-implicit-states): a wave-split early flush must stay
/// strictly bound to its planned cohort and never bypass Decision 14's `before` snapshot when an
/// unrelated batch C arrives after a FIFO `Msg::Run` before the flusher snapshots `handed`.
#[test]
fn w4a5_r2_wave_early_flush_honors_decision_14_for_post_run_unrelated_batch() {
    #[derive(Default)]
    struct FenceState {
        rows: usize,
        flush_rows: Vec<usize>,
    }

    struct Gate {
        state: std::sync::Mutex<(bool, bool)>,
        cv: std::sync::Condvar,
    }

    impl Gate {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: std::sync::Mutex::new((false, false)),
                cv: std::sync::Condvar::new(),
            })
        }
        fn enter(&self) {
            let mut s = self.state.lock().unwrap();
            s.0 = true;
            self.cv.notify_all();
            let (s, _) = self
                .cv
                .wait_timeout_while(s, Duration::from_secs(10), |s| !s.1)
                .unwrap();
            assert!(s.1, "fence gate was never released");
        }
        fn wait(&self) {
            let s = self.state.lock().unwrap();
            let (s, _) = self
                .cv
                .wait_timeout_while(s, Duration::from_secs(10), |s| !s.0)
                .unwrap();
            assert!(s.0, "engine never reached fence gate");
        }
        fn release(&self) {
            self.state.lock().unwrap().1 = true;
            self.cv.notify_all();
        }
    }

    struct FenceEngine {
        state: Arc<std::sync::Mutex<FenceState>>,
        first_gate: Arc<Gate>,
        tail_gate: Arc<Gate>,
        flush: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>,
    }

    impl Engine for FenceEngine {
        type Row = &'static str;
        type Reader = ();

        fn key(row: &Self::Row) -> &str {
            row
        }
        fn row_bytes(_: &&'static str) -> usize {
            0
        }
        fn flusher(&self) -> Option<Flush> {
            let flush = Arc::clone(&self.flush);
            Some(Box::new(move || flush()))
        }
        fn flush_concurrency(&self) -> usize {
            2
        }
        fn apply(&mut self, rows: &[&'static str]) -> anyhow::Result<usize> {
            if rows.contains(&"first-gate") {
                self.first_gate.enter();
            }
            if rows.contains(&"tail-gate") {
                self.tail_gate.enter();
            }
            self.state.lock().unwrap().rows += rows.len();
            Ok(rows.len())
        }
    }

    let state = Arc::new(std::sync::Mutex::new(FenceState::default()));
    let first_gate = Gate::new();
    let tail_gate = Gate::new();
    let flush_state = Arc::clone(&state);
    let flush: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync> = Arc::new(move || {
        let count = {
            let mut s = flush_state.lock().unwrap();
            let rows = s.rows;
            s.flush_rows.push(rows);
            s.flush_rows.len()
        };
        if count == 1 {
            park_for(Duration::from_millis(30));
        }
        Ok(())
    });

    let store = Store::start(
        FenceEngine {
            state: Arc::clone(&state),
            first_gate: Arc::clone(&first_gate),
            tail_gate: Arc::clone(&tail_gate),
            flush,
        },
        Config {
            commit_rows: 1,
            flushers: 2,
            ..Config::default()
        },
    )
    .unwrap();

    // Warmup establishes flush-bound timing (`flush_dur >> apply_dur`).
    let seed = store.put(vec!["seed"]).unwrap();
    store.durable(&seed, soon()).unwrap();
    while store.counters().flushes < 1 {
        std::thread::yield_now();
    }

    let hold = WriterHold::acquire(&store);
    let (cb_tx, cb_rx) = std::sync::mpsc::channel();
    let a = store
        .put_then(vec!["first-gate"], soon(), {
            let tx = cb_tx.clone();
            move |r| tx.send(("A", r)).unwrap()
        })
        .unwrap();
    let _b = store
        .put_then(vec!["B"], soon(), move |r| cb_tx.send(("B", r)).unwrap())
        .unwrap();
    hold.release();

    first_gate.wait();
    // Queue FIFO Run and unrelated batch C before A finishes and before the flusher snapshots.
    let (run_tx, run_rx) = std::sync::mpsc::channel();
    assert!(
        store
            .run(Instant::now(), move |_| {
                run_tx.send(()).unwrap();
                Ok(())
            })
            .is_err()
    );
    let c = store.put(vec!["tail-gate"]).unwrap();
    first_gate.release();

    tail_gate.wait();
    run_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // Decision 14: because C was handed before the flusher took its snapshot, A must NOT be
    // flushed separately while C is held in apply.
    let before_release = store.durable(&a, Instant::now() + Duration::from_millis(150));
    let flushes_while_c_held = state.lock().unwrap().flush_rows.clone();
    tail_gate.release();
    store.durable(&c, soon()).unwrap();
    store.sync(soon()).unwrap();
    let final_flushes = state.lock().unwrap().flush_rows.clone();
    assert_eq!(
        cb_rx.recv_timeout(Duration::from_secs(5)).unwrap().1,
        Ok(())
    );
    assert_eq!(
        cb_rx.recv_timeout(Duration::from_secs(5)).unwrap().1,
        Ok(())
    );

    assert_eq!(
        before_release,
        Err(Refused::Timeout),
        "A must not bypass Decision 14 while post-Run batch C is already handed"
    );
    assert_eq!(flushes_while_c_held, vec![1]);
    assert_eq!(
        final_flushes,
        vec![1, 4],
        "Decision 14 must cover A, B, and C in one flush rather than [1, 3, 4]"
    );

    // Control: without an unrelated post-Run batch C, Wave 1's early flush still overlaps Wave 2,
    // and a failed Wave 1 flush refuses both A and B (and subsequent writes) with `Refused::Disk`.
    let fail_state = Arc::new(std::sync::Mutex::new(FenceState::default()));
    let fail_first_gate = Gate::new();
    let fail_tail_gate = Gate::new();
    let fail_flush_state = Arc::clone(&fail_state);
    let fail_tail_for_flush = Arc::clone(&fail_tail_gate);
    let fail_flush: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync> = Arc::new(move || {
        let count = {
            let mut s = fail_flush_state.lock().unwrap();
            let rows = s.rows;
            s.flush_rows.push(rows);
            s.flush_rows.len()
        };
        if count == 1 {
            park_for(Duration::from_millis(30));
        } else if count == 2 {
            fail_tail_for_flush.wait();
            return Err(std::io::Error::other("injected wave-1 flush error"));
        }
        Ok(())
    });
    let fail_store = Store::start(
        FenceEngine {
            state: Arc::clone(&fail_state),
            first_gate: Arc::clone(&fail_first_gate),
            tail_gate: Arc::clone(&fail_tail_gate),
            flush: fail_flush,
        },
        Config {
            commit_rows: 1,
            flushers: 2,
            ..Config::default()
        },
    )
    .unwrap();
    let seed = fail_store.put(vec!["seed"]).unwrap();
    fail_store.durable(&seed, soon()).unwrap();
    while fail_store.counters().flushes < 1 {
        std::thread::yield_now();
    }
    let hold = WriterHold::acquire(&fail_store);
    let (cb_tx, cb_rx) = std::sync::mpsc::channel();
    let a = fail_store
        .put_then(vec!["first-gate"], soon(), {
            let tx = cb_tx.clone();
            move |r| tx.send(("A", r)).unwrap()
        })
        .unwrap();
    let b = fail_store
        .put_then(vec!["tail-gate"], soon(), move |r| {
            cb_tx.send(("B", r)).unwrap()
        })
        .unwrap();
    hold.release();
    fail_first_gate.wait();
    fail_first_gate.release();
    fail_tail_gate.wait();
    assert_eq!(fail_store.durable(&a, soon()), Err(Refused::Disk));
    assert_eq!(fail_store.durable(&b, soon()), Err(Refused::Disk));
    fail_tail_gate.release();
    assert_eq!(fail_store.durable(&b, soon()), Err(Refused::Disk));
    assert_eq!(fail_store.put(vec!["after"]).err(), Some(Refused::Disk));
    assert_eq!(
        cb_rx.recv_timeout(Duration::from_secs(5)).unwrap().1,
        Err(Refused::Disk)
    );
    assert_eq!(
        cb_rx.recv_timeout(Duration::from_secs(5)).unwrap().1,
        Err(Refused::Disk)
    );
}

/// W4-A5 R2 P2 #4 (`boundaries`, data-structures-first): a cache-limited engine that accepts one
/// whole batch per commit must receive O(N) total offered batch boundaries across a burst, never
/// O(N^2), while still growing its offer when later batches fit.
#[test]
fn w4a5_r2_cache_limited_prefix_engine_receives_linear_boundaries_not_quadratic() {
    struct PrefixBoundaryEngine {
        max_per_commit: Arc<AtomicUsize>,
        boundaries_offered: Arc<AtomicUsize>,
        commits: Arc<AtomicUsize>,
        rows: Arc<AtomicUsize>,
    }

    impl Engine for PrefixBoundaryEngine {
        type Row = &'static str;
        type Reader = ();

        fn key(row: &Self::Row) -> &str {
            row
        }
        fn row_bytes(_: &&'static str) -> usize {
            0
        }
        fn apply(&mut self, _: &[&'static str]) -> anyhow::Result<usize> {
            anyhow::bail!("unexpected fallback")
        }
        fn apply_batches(
            &mut self,
            rows: &[&'static str],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            let cap = self.max_per_commit.load(Ordering::Acquire).max(1);
            let take = cap.min(ends.len());
            let written = ends[take - 1];
            assert_eq!(
                rows.len(),
                *ends.last().unwrap(),
                "rows slice length must match last offered boundary"
            );
            self.boundaries_offered
                .fetch_add(ends.len(), Ordering::Relaxed);
            self.commits.fetch_add(1, Ordering::Relaxed);
            self.rows.fetch_add(written, Ordering::Relaxed);
            Ok((take, written))
        }
    }

    let run_burst = |n: usize| -> usize {
        let boundaries_offered = Arc::new(AtomicUsize::new(0));
        let commits = Arc::new(AtomicUsize::new(0));
        let rows = Arc::new(AtomicUsize::new(0));
        let store = Store::start(
            PrefixBoundaryEngine {
                max_per_commit: Arc::new(AtomicUsize::new(1)),
                boundaries_offered: Arc::clone(&boundaries_offered),
                commits: Arc::clone(&commits),
                rows: Arc::clone(&rows),
            },
            Config::default(),
        )
        .unwrap();
        let hold = WriterHold::acquire(&store);
        for _ in 0..n {
            store.put(vec!["r"]).unwrap();
        }
        hold.release();
        store.sync(soon()).unwrap();
        assert_eq!(rows.load(Ordering::Relaxed), n);
        assert_eq!(commits.load(Ordering::Relaxed), n);
        boundaries_offered.load(Ordering::Relaxed)
    };

    let small = run_burst(2_048);
    let large = run_burst(4_096);
    assert!(
        large <= 3 * small,
        "offered boundaries grew super-linearly: small(2048)={small}, large(4096)={large}"
    );
    assert!(
        large < 3 * 4_096,
        "offered boundaries must stay strictly < 3*N: got {large} for N=4096"
    );

    // Recovery subcase: if batch 1 triggers a 1-batch partial prefix and subsequent batches fit
    // unboundedly, amortized doubling recovers in O(log N) commits instead of staying stuck at 1.
    let cap = Arc::new(AtomicUsize::new(1));
    let boundaries_offered = Arc::new(AtomicUsize::new(0));
    let commits = Arc::new(AtomicUsize::new(0));
    let rows = Arc::new(AtomicUsize::new(0));
    let cap_for_engine = Arc::clone(&cap);
    struct RecoveringEngine {
        first_only: bool,
        cap: Arc<AtomicUsize>,
        boundaries_offered: Arc<AtomicUsize>,
        commits: Arc<AtomicUsize>,
        rows: Arc<AtomicUsize>,
    }
    impl Engine for RecoveringEngine {
        type Row = &'static str;
        type Reader = ();
        fn key(row: &Self::Row) -> &str {
            row
        }
        fn row_bytes(_: &&'static str) -> usize {
            0
        }
        fn apply(&mut self, _: &[&'static str]) -> anyhow::Result<usize> {
            anyhow::bail!("unexpected fallback")
        }
        fn apply_batches(
            &mut self,
            rows: &[&'static str],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            let take = if self.first_only {
                self.first_only = false;
                self.cap.load(Ordering::Acquire).min(ends.len())
            } else {
                ends.len()
            };
            let written = ends[take - 1];
            assert_eq!(rows.len(), *ends.last().unwrap());
            self.boundaries_offered
                .fetch_add(ends.len(), Ordering::Relaxed);
            self.commits.fetch_add(1, Ordering::Relaxed);
            self.rows.fetch_add(written, Ordering::Relaxed);
            Ok((take, written))
        }
    }
    let store = Store::start(
        RecoveringEngine {
            first_only: true,
            cap: cap_for_engine,
            boundaries_offered: Arc::clone(&boundaries_offered),
            commits: Arc::clone(&commits),
            rows: Arc::clone(&rows),
        },
        Config::default(),
    )
    .unwrap();
    let hold = WriterHold::acquire(&store);
    for _ in 0..1_024 {
        store.put(vec!["r"]).unwrap();
    }
    hold.release();
    store.sync(soon()).unwrap();
    assert_eq!(rows.load(Ordering::Relaxed), 1_024);
    assert!(
        commits.load(Ordering::Relaxed) <= 12,
        "offer cap must recover exponentially in O(log N) commits, got {} commits",
        commits.load(Ordering::Relaxed)
    );
    assert!(
        boundaries_offered.load(Ordering::Relaxed) < 3 * 1_024,
        "offered boundaries on recovery must remain < 3*N, got {}",
        boundaries_offered.load(Ordering::Relaxed)
    );
}

/// W4-A5 R2 P2 #5 (`run-wal.sh`, no-shared-writes, Decision 14): a real single-handle `Db` WAL
/// file serializes physical syncs under `WriteBackFile::syncing` (`Engine::flush_concurrency() == 1`),
/// so default `Config { flushers: 1 }` and `Config { flushers: 3 }` through BOTH `Db::flusher()`
/// and `Db::settled_flusher()` must NEVER wave-split (`[12]` in 1 wave and 1 flush).
#[test]
fn w4a5_r2_real_wal_settled_flusher_caps_sync_slots_to_single_handle() {
    struct RealWal {
        db: Db,
        settled: bool,
        sizes: Arc<std::sync::Mutex<Vec<usize>>>,
        first: Arc<std::sync::atomic::AtomicBool>,
        flush_calls: Arc<AtomicUsize>,
    }

    impl Engine for RealWal {
        type Row = ();
        type Reader = ();

        fn key(_: &()) -> &str {
            "example"
        }
        fn row_bytes(_: &()) -> usize {
            0
        }
        fn apply(&mut self, rows: &[()]) -> anyhow::Result<usize> {
            self.db.transaction(|db| {
                for _ in rows {
                    db.exec("INSERT INTO example VALUES (1)")?;
                }
                Ok(())
            })?;
            self.sizes.lock().unwrap().push(rows.len());
            Ok(rows.len())
        }
        fn flusher(&self) -> Option<Flush> {
            let first = Arc::clone(&self.first);
            let flush_calls = Arc::clone(&self.flush_calls);
            let flush = self.db.flusher();
            Some(Box::new(move || {
                flush_calls.fetch_add(1, Ordering::SeqCst);
                if first.swap(false, Ordering::SeqCst) {
                    park_for(Duration::from_millis(60));
                }
                flush()
            }))
        }
        fn settled_flusher(&self) -> Option<amphora::store::SettledFlush> {
            if !self.settled {
                return None;
            }
            let first = Arc::clone(&self.first);
            let flush_calls = Arc::clone(&self.flush_calls);
            let flush = self.db.settled_flusher();
            Some(Box::new(move |done| {
                flush_calls.fetch_add(1, Ordering::SeqCst);
                if first.swap(false, Ordering::SeqCst) {
                    park_for(Duration::from_millis(60));
                }
                flush(done)
            }))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    for (name, settled, flushers) in [
        ("default.db", false, 1usize),
        ("plain.db", false, 3),
        ("settled.db", true, 3),
    ] {
        let db = Db::open(&dir.path().join(name)).unwrap();
        db.exec("CREATE TABLE example (v INTEGER)").unwrap();
        let sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let flush_calls = Arc::new(AtomicUsize::new(0));
        let store = Store::start(
            RealWal {
                db,
                settled,
                sizes: Arc::clone(&sizes),
                first: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                flush_calls: Arc::clone(&flush_calls),
            },
            Config {
                flushers,
                ..Config::default()
            },
        )
        .unwrap();

        let warm = store.put(vec![()]).unwrap();
        store.durable(&warm, soon()).unwrap();
        while store.counters().flushes == 0 {
            std::thread::yield_now();
        }

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for _ in 0..12 {
            last = Some(store.put(vec![()]).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();
        while store.counters().flushes < 2 {
            std::thread::yield_now();
        }

        let count = store
            .run(soon(), |e| {
                let mut count = 0i64;
                e.db.query("SELECT count(*) FROM example", [], |row| {
                    count = row.get::<i64>(0).map_err(|err| anyhow::anyhow!("{err}"))?;
                    Ok(false)
                })?;
                Ok(count)
            })
            .unwrap();
        assert_eq!(count, 13, "settled={settled} flushers={flushers}");
        let burst_commits: Vec<usize> = sizes.lock().unwrap()[1..].to_vec();
        assert_eq!(
            burst_commits,
            vec![12],
            "settled={settled} flushers={flushers}: single-handle WAL must commit all 12 queued writes in 1 wave without splitting, got {burst_commits:?}"
        );
        assert_eq!(
            flush_calls.load(Ordering::SeqCst),
            2,
            "settled={settled} flushers={flushers}: single-handle WAL must flush once for warmup and once for the entire 12-write backlog"
        );
    }
}

/// W4-A5 R2 P2 #6 (`retained-coverage`, minimize-state-stores): draining a burst must release the
/// writer's burst-sized row buffer instead of retaining uncharged megabytes across subsequent turns.
#[test]
fn w4a5_r2_writer_releases_burst_buffer_after_drain() {
    struct PtrEngine {
        last_ptr: Arc<AtomicUsize>,
    }

    impl Engine for PtrEngine {
        type Row = [u8; 256];
        type Reader = ();

        fn key(_: &[u8; 256]) -> &str {
            "k"
        }
        fn row_bytes(row: &[u8; 256]) -> usize {
            std::mem::size_of_val(row)
        }
        fn apply(&mut self, rows: &[[u8; 256]]) -> anyhow::Result<usize> {
            self.last_ptr
                .store(rows.as_ptr() as usize, Ordering::Release);
            Ok(rows.len())
        }
    }

    let last_ptr = Arc::new(AtomicUsize::new(0));
    let store = Store::start(
        PtrEngine {
            last_ptr: Arc::clone(&last_ptr),
        },
        Config::default(),
    )
    .unwrap();

    // Drain a 4,096-put burst (1 MiB of rows).
    let hold = WriterHold::acquire(&store);
    for _ in 0..4_096 {
        store.put(vec![[42u8; 256]]).unwrap();
    }
    hold.release();
    store.sync(soon()).unwrap();
    let burst_ptr = last_ptr.load(Ordering::Acquire);
    assert_ne!(burst_ptr, 0);

    // Next single-batch put must not reuse the retained 1 MiB burst buffer; its own Vec is moved
    // straight into the released writer buffer.
    let single = vec![[7u8; 256]];
    let single_ptr = single.as_ptr() as usize;
    let ticket = store.put(single).unwrap();
    store.durable(&ticket, soon()).unwrap();
    let after_ptr = last_ptr.load(Ordering::Acquire);
    assert_eq!(
        after_ptr, single_ptr,
        "writer retained the 1 MiB burst buffer ({burst_ptr:#x}) instead of releasing it after drain (saw {after_ptr:#x}, expected {single_ptr:#x})"
    );
}

/// W4-A5 R2 P2 #7 (`cap`, no-hidden-config): positive explicit `Config::commit_rows = N` must
/// never combine another batch when doing so would exceed `N`, while keeping the single oversized
/// whole-batch exception when `pending` is empty.
#[test]
fn w4a5_r2_positive_commit_rows_never_combines_past_cap_when_each_put_fits() {
    let shared = WaveShared::new();
    let store = Store::start(
        WaveEngine {
            shared: Arc::clone(&shared),
            apply_hook: None,
            flusher_mode: None,
        },
        Config {
            commit_rows: 3,
            ..Config::default()
        },
    )
    .unwrap();

    // Case 1: two 2-row puts under cap=3 must commit as [2, 2], never [4].
    let hold = WriterHold::acquire(&store);
    store
        .put(vec![mem_row("a", 1, 0), mem_row("a", 2, 0)])
        .unwrap();
    store
        .put(vec![mem_row("b", 1, 0), mem_row("b", 2, 0)])
        .unwrap();
    hold.release();
    store.sync(soon()).unwrap();
    let sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
    assert_eq!(sizes, vec![2, 2], "cap=3 must not combine [2, 2] into [4]");

    // Case 2: [2, 1, 2] under cap=3 combines [2, 1] -> 3, then [2] -> 2.
    let before = shared.commits().len();
    let hold = WriterHold::acquire(&store);
    store
        .put(vec![mem_row("c", 1, 0), mem_row("c", 2, 0)])
        .unwrap();
    store.put(vec![mem_row("d", 1, 0)]).unwrap();
    store
        .put(vec![mem_row("e", 1, 0), mem_row("e", 2, 0)])
        .unwrap();
    hold.release();
    store.sync(soon()).unwrap();
    let sizes: Vec<usize> = shared.commits()[before..].iter().map(|c| c.rows).collect();
    assert_eq!(sizes, vec![3, 2]);

    // Case 3: oversized 5-row put still commits whole, followed by [2, 2] staying capped at 3.
    let before = shared.commits().len();
    let hold = WriterHold::acquire(&store);
    let five: Vec<MemRow> = (0..5).map(|i| mem_row("big", i, 0)).collect();
    store.put(five).unwrap();
    store
        .put(vec![mem_row("f", 1, 0), mem_row("f", 2, 0)])
        .unwrap();
    store
        .put(vec![mem_row("g", 1, 0), mem_row("g", 2, 0)])
        .unwrap();
    hold.release();
    store.sync(soon()).unwrap();
    let sizes: Vec<usize> = shared.commits()[before..].iter().map(|c| c.rows).collect();
    assert_eq!(sizes, vec![5, 2, 2]);

    // Case 4: while a flush is held and a 2-row put is coalescing in `pending` under cap=3, a
    // second 2-row put arriving must commit the first 2-row put separately rather than combining
    // into 4 rows or stalling.
    let shared_held = WaveShared::new();
    let gate = FlushGate::holding([1]);
    let gate_flush = Arc::clone(&gate);
    let store_held = Store::start(
        WaveEngine {
            shared: Arc::clone(&shared_held),
            apply_hook: None,
            flusher_mode: Some(WaveFlusherMode::Plain(Arc::new(move |_| {
                gate_flush.enter();
                Ok(())
            }))),
        },
        Config {
            commit_rows: 3,
            ..Config::default()
        },
    )
    .unwrap();
    store_held.put(vec![mem_row("s", 0, 0)]).unwrap();
    gate.wait_began(1);
    let t1 = store_held
        .put(vec![mem_row("h", 1, 0), mem_row("h", 2, 0)])
        .unwrap();
    let t2 = store_held
        .put(vec![mem_row("h", 3, 0), mem_row("h", 4, 0)])
        .unwrap();
    // First 2-row put must commit immediately once the second 2-row put cannot fit in cap=3.
    let commits = shared_held.wait_commits(2, Duration::from_secs(3));
    assert_eq!(commits[1].rows, 2);
    gate.release_all();
    store_held.durable(&t1, soon()).unwrap();
    store_held.durable(&t2, soon()).unwrap();
    store_held.sync(soon()).unwrap();
    let sizes: Vec<usize> = shared_held.commits()[1..].iter().map(|c| c.rows).collect();
    assert_eq!(sizes, vec![2, 2]);
}

/// W4-A5 R3 P2 #1 (`restart.rs`, `waverestart.rs`, `event-driven`): a newly requested WAL restart
/// during a multi-transaction commit turn must be serviced at the very next safe transaction
/// boundary across (A) single-turn `apply_batches` partial prefixes, (B) adaptive wave splits, and
/// (C) single-batch fallback loops, while (D) preserving the refused-restart retry policy (never
/// spinning on every transaction in a turn after `Ok(false)`).
#[test]
fn w4a5_r3_wal_restart_services_at_next_transaction_boundary_across_prefix_wave_and_fallback() {
    #[derive(Default)]
    struct RestartTurnState {
        log: u64,
        passes: usize,
        commits: usize,
        allow_restart: bool,
        restart_at: Vec<usize>,
    }

    #[derive(Clone, Copy)]
    enum Mode {
        Prefix { pause_last_row: u32 },
        Fallback { pause_last_row: u32 },
    }

    struct RestartTurnEngine {
        mode: Mode,
        slow_warmup_flush: bool,
        state: Arc<(std::sync::Mutex<RestartTurnState>, std::sync::Condvar)>,
        first_tx: std::sync::mpsc::Sender<()>,
        first_go: std::sync::mpsc::Receiver<()>,
        last_tx: std::sync::mpsc::Sender<()>,
        last_go: std::sync::mpsc::Receiver<()>,
        failed_once: bool,
    }

    impl Engine for RestartTurnEngine {
        type Row = u32;
        type Reader = Arc<(std::sync::Mutex<RestartTurnState>, std::sync::Condvar)>;

        fn key(id: &u32) -> &str {
            if *id == 0 { "first" } else { "other" }
        }
        fn row_bytes(_: &u32) -> usize {
            4
        }
        fn flusher(&self) -> Option<Flush> {
            if !self.slow_warmup_flush {
                return None;
            }
            let warm = std::sync::atomic::AtomicBool::new(true);
            Some(Box::new(move || {
                if warm.swap(false, Ordering::SeqCst) {
                    park_for(Duration::from_millis(60));
                }
                Ok(())
            }))
        }
        fn flush_concurrency(&self) -> usize {
            if self.slow_warmup_flush { 2 } else { 1 }
        }
        fn opener(&self) -> Option<Opener<Self::Reader>> {
            let state = Arc::clone(&self.state);
            Some(Arc::new(move || Ok(Arc::clone(&state))))
        }
        fn uncopied(r: &mut Self::Reader) -> anyhow::Result<Option<Checkpointed>> {
            Ok(Some(Checkpointed {
                log: r.0.lock().unwrap().log,
                left: 0,
            }))
        }
        fn checkpoint(r: &mut Self::Reader) -> anyhow::Result<Checkpointed> {
            let mut s = r.0.lock().unwrap();
            let log = s.log;
            if log > 0 {
                s.passes += 1;
                r.1.notify_all();
            }
            Ok(Checkpointed { log, left: 0 })
        }
        fn restart_log(&mut self) -> anyhow::Result<bool> {
            let mut s = self.state.0.lock().unwrap();
            let done = s.commits;
            s.restart_at.push(done);
            let ok = s.allow_restart;
            if ok {
                s.log = 0;
            }
            self.state.1.notify_all();
            Ok(ok)
        }
        fn apply(&mut self, rows: &[u32]) -> anyhow::Result<usize> {
            let Mode::Fallback { pause_last_row } = self.mode else {
                anyhow::bail!("unexpected fallback")
            };
            let id = rows[0];
            if id == 0 {
                self.first_tx.send(())?;
                self.first_go.recv_timeout(Duration::from_secs(8))?;
            } else if id == pause_last_row {
                self.last_tx.send(())?;
                self.last_go.recv_timeout(Duration::from_secs(8))?;
            }
            self.state.0.lock().unwrap().commits += 1;
            Ok(rows.len())
        }
        fn apply_batches(
            &mut self,
            rows: &[u32],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            assert_eq!(ends[0], 1);
            match self.mode {
                Mode::Prefix { pause_last_row } => {
                    let id = rows[0];
                    if id == 0 {
                        self.first_tx.send(())?;
                        self.first_go.recv_timeout(Duration::from_secs(8))?;
                    } else if id == pause_last_row {
                        self.last_tx.send(())?;
                        self.last_go.recv_timeout(Duration::from_secs(8))?;
                    }
                    self.state.0.lock().unwrap().commits += 1;
                    Ok((1, 1))
                }
                Mode::Fallback { .. } => {
                    if !self.failed_once && rows[0] == 0 {
                        self.failed_once = true;
                        anyhow::bail!("trigger single-batch fallback");
                    }
                    self.state.0.lock().unwrap().commits += 1;
                    Ok((ends.len(), rows.len()))
                }
            }
        }
    }

    // Subcase A: single multi-transaction turn (1,025 batches, 1 per commit) must service the
    // restart right after tx 1, long before tx 1,025 begins.
    {
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        let (first_resume, first_go) = std::sync::mpsc::channel();
        let (last_tx, last_rx) = std::sync::mpsc::channel();
        let (last_resume, last_go) = std::sync::mpsc::channel();
        let state = Arc::new((
            std::sync::Mutex::new(RestartTurnState {
                allow_restart: true,
                ..RestartTurnState::default()
            }),
            std::sync::Condvar::new(),
        ));
        let store = Store::start(
            RestartTurnEngine {
                mode: Mode::Prefix {
                    pause_last_row: 1024,
                },
                slow_warmup_flush: false,
                state: Arc::clone(&state),
                first_tx,
                first_go,
                last_tx,
                last_go,
                failed_once: false,
            },
            Config {
                log_frames: 64,
                checkpoint_every: Duration::from_millis(1),
                ..Config::default()
            },
        )
        .unwrap();
        let hold = WriterHold::acquire(&store);
        for i in 0..1025u32 {
            store.put(vec![i]).unwrap();
        }
        hold.release();
        first_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        {
            let mut s = state.0.lock().unwrap();
            s.log = 256;
            let (s, _) = state
                .1
                .wait_timeout_while(s, Duration::from_secs(5), |st| st.passes < 2)
                .unwrap();
            assert!(s.passes >= 2);
        }
        first_resume.send(()).unwrap();
        last_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        let seen = state.0.lock().unwrap().restart_at.clone();
        last_resume.send(()).unwrap();
        store.sync(soon()).unwrap();
        assert_eq!(
            seen,
            vec![1],
            "WAL restart requested during tx 1 of a 1,025-tx turn must run right after tx 1, got {seen:?}"
        );
    }

    // Subcase B: adaptive wave split (first wave = 513 txes) must service the restart right after
    // wave 1's first transaction (commit 2 after warmup), not wait for all 513 txes.
    {
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        let (first_resume, first_go) = std::sync::mpsc::channel();
        let (last_tx, last_rx) = std::sync::mpsc::channel();
        let (last_resume, last_go) = std::sync::mpsc::channel();
        let state = Arc::new((
            std::sync::Mutex::new(RestartTurnState {
                allow_restart: true,
                ..RestartTurnState::default()
            }),
            std::sync::Condvar::new(),
        ));
        let store = Store::start(
            RestartTurnEngine {
                mode: Mode::Prefix {
                    pause_last_row: 512,
                },
                slow_warmup_flush: true,
                state: Arc::clone(&state),
                first_tx,
                first_go,
                last_tx,
                last_go,
                failed_once: false,
            },
            Config {
                log_frames: 64,
                checkpoint_every: Duration::from_millis(1),
                flushers: 2,
                ..Config::default()
            },
        )
        .unwrap();
        let warm = store.put(vec![2000]).unwrap();
        store.durable(&warm, soon()).unwrap();
        while store.counters().flushes == 0 {
            std::thread::yield_now();
        }
        let hold = WriterHold::acquire(&store);
        for i in 0..1025u32 {
            store.put(vec![i]).unwrap();
        }
        hold.release();
        first_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        {
            let mut s = state.0.lock().unwrap();
            s.log = 256;
            let (s, _) = state
                .1
                .wait_timeout_while(s, Duration::from_secs(5), |st| st.passes < 2)
                .unwrap();
            assert!(s.passes >= 2);
        }
        first_resume.send(()).unwrap();
        last_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        let seen = state.0.lock().unwrap().restart_at.clone();
        last_resume.send(()).unwrap();
        store.sync(soon()).unwrap();
        assert_eq!(
            seen,
            vec![2],
            "WAL restart requested during wave 1 tx 1 must run right after commit 2, got {seen:?}"
        );
    }

    // Subcase C: single-batch fallback loop must service a newly requested restart right after
    // fallback batch 0, not wait for the rest of the fallback batches.
    {
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        let (first_resume, first_go) = std::sync::mpsc::channel();
        let (last_tx, last_rx) = std::sync::mpsc::channel();
        let (last_resume, last_go) = std::sync::mpsc::channel();
        let state = Arc::new((
            std::sync::Mutex::new(RestartTurnState {
                allow_restart: true,
                ..RestartTurnState::default()
            }),
            std::sync::Condvar::new(),
        ));
        let store = Store::start(
            RestartTurnEngine {
                mode: Mode::Fallback { pause_last_row: 7 },
                slow_warmup_flush: false,
                state: Arc::clone(&state),
                first_tx,
                first_go,
                last_tx,
                last_go,
                failed_once: false,
            },
            Config {
                log_frames: 64,
                checkpoint_every: Duration::from_millis(1),
                ..Config::default()
            },
        )
        .unwrap();
        let hold = WriterHold::acquire(&store);
        for i in 0..8u32 {
            store.put(vec![i]).unwrap();
        }
        hold.release();
        first_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        {
            let mut s = state.0.lock().unwrap();
            s.log = 256;
            let (s, _) = state
                .1
                .wait_timeout_while(s, Duration::from_secs(5), |st| st.passes < 2)
                .unwrap();
            assert!(s.passes >= 2);
        }
        first_resume.send(()).unwrap();
        last_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        let seen = state.0.lock().unwrap().restart_at.clone();
        last_resume.send(()).unwrap();
        store.sync(soon()).unwrap();
        assert_eq!(
            seen,
            vec![1],
            "WAL restart requested during fallback batch 0 must run right after batch 0, got {seen:?}"
        );
    }

    // Subcase D: refused restart (`Ok(false)`) during tx 1 of a 16-tx turn must be attempted ONCE
    // after tx 1 (never spin-retried on txes 2..16), then retried and satisfied on the next turn.
    {
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        let (first_resume, first_go) = std::sync::mpsc::channel();
        let (last_tx, last_rx) = std::sync::mpsc::channel();
        let (last_resume, last_go) = std::sync::mpsc::channel();
        let state = Arc::new((
            std::sync::Mutex::new(RestartTurnState {
                allow_restart: false,
                ..RestartTurnState::default()
            }),
            std::sync::Condvar::new(),
        ));
        let store = Store::start(
            RestartTurnEngine {
                mode: Mode::Prefix { pause_last_row: 15 },
                slow_warmup_flush: false,
                state: Arc::clone(&state),
                first_tx,
                first_go,
                last_tx,
                last_go,
                failed_once: false,
            },
            Config {
                log_frames: 64,
                checkpoint_every: Duration::from_millis(1),
                idle_every: Duration::from_secs(60),
                ..Config::default()
            },
        )
        .unwrap();
        let hold = WriterHold::acquire(&store);
        for i in 0..16u32 {
            store.put(vec![i]).unwrap();
        }
        hold.release();
        first_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        {
            let mut s = state.0.lock().unwrap();
            s.log = 256;
            let (s, _) = state
                .1
                .wait_timeout_while(s, Duration::from_secs(5), |st| st.passes < 2)
                .unwrap();
            assert!(s.passes >= 2);
        }
        first_resume.send(()).unwrap();
        last_rx.recv_timeout(Duration::from_secs(8)).unwrap();
        let during_turn = state.0.lock().unwrap().restart_at.clone();
        last_resume.send(()).unwrap();
        store.sync(soon()).unwrap();
        let after_first_turn = state.0.lock().unwrap().restart_at.clone();
        assert_eq!(
            during_turn,
            vec![1],
            "refused restart must be tried once after tx 1 and NOT spin on txes 2..15, got {during_turn:?}"
        );
        assert_eq!(
            after_first_turn,
            vec![1],
            "refused restart already attempted in this turn must wait for the next turn, got {after_first_turn:?}"
        );
        state.0.lock().unwrap().allow_restart = true;
        let next = store.put(vec![99]).unwrap();
        store.durable(&next, soon()).unwrap();
        let after_second_turn = state.0.lock().unwrap().restart_at.clone();
        assert_eq!(
            after_second_turn,
            vec![1, 17],
            "refused restart must retry and succeed on the next commit turn, got {after_second_turn:?}"
        );
    }
}

/// W4-A5 R3 P2 #2 (`cohort.rs`, `no-implicit-states`, Decision 14): replanning wave 2 of a
/// multi-wave split must keep the original frozen cohort end and never absorb a post-split write
/// into `WaveReady::cohort_end` so Decision 14's flush fence is preserved.
#[test]
fn w4a5_r3_wave_replanning_freezes_cohort_boundary_for_decision_14() {
    struct CohortEngine {
        applied: Arc<std::sync::Mutex<Vec<usize>>>,
        flushes: Arc<std::sync::Mutex<Vec<usize>>>,
        original_began: std::sync::mpsc::Sender<()>,
        original_go: std::sync::mpsc::Receiver<()>,
        tail_began: std::sync::mpsc::Sender<()>,
        tail_go: std::sync::mpsc::Receiver<()>,
    }

    impl Engine for CohortEngine {
        type Row = &'static str;
        type Reader = ();

        fn key(row: &Self::Row) -> &str {
            row
        }
        fn row_bytes(_: &Self::Row) -> usize {
            0
        }
        fn flush_concurrency(&self) -> usize {
            3
        }
        fn apply(&mut self, rows: &[Self::Row]) -> anyhow::Result<usize> {
            if rows.contains(&"first") {
                self.original_began.send(())?;
                self.original_go.recv_timeout(Duration::from_secs(8))?;
            }
            if rows.contains(&"later") {
                self.tail_began.send(())?;
                self.tail_go.recv_timeout(Duration::from_secs(8))?;
            }
            self.applied.lock().unwrap().push(rows.len());
            Ok(rows.len())
        }
        fn settled_flusher(&self) -> Option<amphora::store::SettledFlush> {
            let applied = Arc::clone(&self.applied);
            let flushes = Arc::clone(&self.flushes);
            Some(Box::new(move |settle| {
                let rows = applied.lock().unwrap().iter().sum::<usize>();
                flushes.lock().unwrap().push(rows);
                if rows == 1 {
                    park_for(Duration::from_millis(60));
                }
                settle(Ok(()));
                Ok(())
            }))
        }
    }

    let (original_began, before) = std::sync::mpsc::channel();
    let (resume, original_go) = std::sync::mpsc::channel();
    let (tail_began, tail) = std::sync::mpsc::channel();
    let (finish, tail_go) = std::sync::mpsc::channel();
    let applied = Arc::new(std::sync::Mutex::new(Vec::new()));
    let flushes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let store = Store::start(
        CohortEngine {
            applied: Arc::clone(&applied),
            flushes: Arc::clone(&flushes),
            original_began,
            original_go,
            tail_began,
            tail_go,
        },
        Config {
            flushers: 3,
            ..Config::default()
        },
    )
    .unwrap();

    let seed = store.put(vec!["seed"]).unwrap();
    store.durable(&seed, soon()).unwrap();
    while store.counters().flushes == 0 {
        std::thread::yield_now();
    }

    let hold = WriterHold::acquire(&store);
    let first = store.put(vec!["first"]).unwrap();
    for _ in 1..6 {
        store.put(vec!["cohort"]).unwrap();
    }
    hold.release();

    before.recv_timeout(Duration::from_secs(8)).unwrap();
    let later = store.put(vec!["later"]).unwrap();
    resume.send(()).unwrap();
    tail.recv_timeout(Duration::from_secs(8)).unwrap();

    let first_while_tail = store.durable(&first, Instant::now() + Duration::from_millis(250));
    let before_flush = flushes.lock().unwrap().clone();
    finish.send(()).unwrap();
    store.durable(&later, soon()).unwrap();
    store.sync(soon()).unwrap();
    let final_flushes = flushes.lock().unwrap().clone();

    assert_eq!(
        first_while_tail,
        Err(Refused::Timeout),
        "first ticket must not bypass Decision 14 while post-split `later` is still held in apply"
    );
    assert_eq!(
        before_flush,
        vec![1],
        "replanning wave 2 must not move cohort_end to include `later`: got {before_flush:?}"
    );
    assert_eq!(
        final_flushes,
        vec![1, 8],
        "final flush must cover all 8 rows together under Decision 14, got {final_flushes:?}"
    );
    assert_eq!(
        *applied.lock().unwrap(),
        vec![1, 2, 2, 2, 1],
        "expected warmup + 3-wave cohort [2, 2, 2] + post-split `later` so Wave 2 replanning is exercised"
    );
}

/// W4-A5 R3 P2 #3 (`partial.rs memory`, `minimize-state-stores`): publishing a durable prefix must
/// drop ownership of its row payloads BEFORE returning its queue charge, so live resident payload
/// bytes never exceed charged queue bytes while subsequent offers are blocked.
#[test]
fn w4a5_r3_prefix_publish_drops_row_payloads_before_returning_queue_charge() {
    use std::sync::Weak;

    struct PayloadRow {
        key: &'static str,
        id: u32,
        data: Arc<Vec<u8>>,
    }

    struct PartialMemoryEngine {
        entered: std::sync::mpsc::Sender<()>,
        resumed: std::sync::mpsc::Receiver<()>,
        calls: usize,
        writes: Arc<std::sync::Mutex<Vec<u32>>>,
    }

    impl Engine for PartialMemoryEngine {
        type Row = PayloadRow;
        type Reader = ();

        fn key(row: &PayloadRow) -> &str {
            row.key
        }
        fn row_bytes(row: &PayloadRow) -> usize {
            row.data.len()
        }
        fn apply(&mut self, _: &[PayloadRow]) -> anyhow::Result<usize> {
            anyhow::bail!("unexpected fallback")
        }
        fn apply_batches(
            &mut self,
            rows: &[PayloadRow],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            self.calls += 1;
            assert_eq!(ends.last().copied(), Some(rows.len()));
            if self.calls == 1 {
                self.writes
                    .lock()
                    .unwrap()
                    .extend(rows[..ends[0]].iter().map(|r| r.id));
                return Ok((1, ends[0]));
            }
            if self.calls == 2 {
                self.entered.send(())?;
                self.resumed.recv_timeout(Duration::from_secs(8))?;
            }
            self.writes
                .lock()
                .unwrap()
                .extend(rows.iter().map(|r| r.id));
            Ok((ends.len(), rows.len()))
        }
    }

    let _budget_guard = BUDGET_LOCK.write().unwrap();
    let (entered, waiting) = std::sync::mpsc::channel();
    let (go, resumed) = std::sync::mpsc::channel();
    let writes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let store = Store::start(
        PartialMemoryEngine {
            entered,
            resumed,
            calls: 0,
            writes: Arc::clone(&writes),
        },
        Config::default(),
    )
    .unwrap();

    let hold = WriterHold::acquire(&store);
    let mut tickets = Vec::new();
    let mut early: Vec<Weak<Vec<u8>>> = Vec::new();
    let mut id = 0u32;
    for (index, (key, count)) in [("early", 3), ("bad", 2), ("good", 4), ("tail", 1)]
        .into_iter()
        .enumerate()
    {
        let mut rows = Vec::new();
        for _ in 0..count {
            let data = Arc::new(vec![42u8; if index == 0 { 1024 * 1024 } else { 16 }]);
            if index == 0 {
                early.push(Arc::downgrade(&data));
            }
            rows.push(PayloadRow { key, id, data });
            id += 1;
        }
        tickets.push(store.put(rows).unwrap());
    }
    let before_prefix = amphora::memory::process().held(amphora::memory::Use::Queues);
    hold.release();

    waiting.recv_timeout(Duration::from_secs(8)).unwrap();
    let held_while_blocked = amphora::memory::process().held(amphora::memory::Use::Queues);
    let live: usize = early
        .iter()
        .filter_map(Weak::upgrade)
        .map(|d| d.len())
        .sum();
    let first_ticket = store.durable(&tickets[0], Instant::now());
    let first_key = store.committed(Some("early"), Instant::now());

    go.send(()).unwrap();
    store.sync(soon()).unwrap();

    assert_eq!(first_ticket, Ok(()));
    assert_eq!(first_key, Ok(()));
    assert_eq!(
        live, 0,
        "published prefix rows must be dropped before releasing their queue charge (still {live} live bytes vs {held_while_blocked} charged)"
    );
    assert!(
        u64::try_from(live).unwrap() <= held_while_blocked,
        "live prefix bytes ({live}) exceeded charged queue bytes ({held_while_blocked})"
    );
    assert!(
        before_prefix.saturating_sub(held_while_blocked) >= 2 * 1024 * 1024,
        "expected >= 2 MiB of prefix charge to be released (before={before_prefix}, held={held_while_blocked})"
    );
    assert_eq!(*writes.lock().unwrap(), (0..10u32).collect::<Vec<_>>());
}

/// W4-A5 R3 P2 #4 (`panicevidence.rs`, `never-trade-functionality`): an engine panic after a
/// committed prefix must preserve the published prefix while settling every remaining in-turn AND
/// in-inbox batch, key barrier, ticket, callback, and global sync strictly once with a typed
/// terminal refusal, releasing row payloads before their charges.
#[test]
fn w4a5_r3_writer_panic_after_prefix_settles_remaining_tickets_keys_callbacks_and_sync() {
    use std::sync::Weak;

    struct PanicRow {
        key: &'static str,
        id: u32,
        data: Arc<Vec<u8>>,
    }

    struct PanicEngine {
        entered: std::sync::mpsc::Sender<()>,
        resumed: std::sync::mpsc::Receiver<()>,
        calls: usize,
        writes: Arc<std::sync::Mutex<Vec<u32>>>,
    }

    impl Engine for PanicEngine {
        type Row = PanicRow;
        type Reader = ();

        fn key(row: &PanicRow) -> &str {
            row.key
        }
        fn row_bytes(row: &PanicRow) -> usize {
            row.data.len()
        }
        fn apply(&mut self, _: &[PanicRow]) -> anyhow::Result<usize> {
            anyhow::bail!("unexpected fallback")
        }
        fn apply_batches(
            &mut self,
            rows: &[PanicRow],
            ends: &[usize],
        ) -> anyhow::Result<(usize, usize)> {
            self.calls += 1;
            if self.calls == 1 {
                self.writes
                    .lock()
                    .unwrap()
                    .extend(rows[..ends[0]].iter().map(|r| r.id));
                return Ok((1, ends[0]));
            }
            if self.calls == 2 {
                self.entered.send(())?;
                self.resumed.recv_timeout(Duration::from_secs(8))?;
                panic!("controlled engine unwind after a committed prefix");
            }
            Ok((ends.len(), rows.len()))
        }
    }

    // Subcase A: no flusher (`panicevidence.rs`), 4 in-turn batches, panic on offer 2.
    {
        let _budget_guard = BUDGET_LOCK.write().unwrap();
        let (entered, waiting) = std::sync::mpsc::channel();
        let (go, resumed) = std::sync::mpsc::channel();
        let writes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let store = Store::start(
            PanicEngine {
                entered,
                resumed,
                calls: 0,
                writes: Arc::clone(&writes),
            },
            Config::default(),
        )
        .unwrap();

        let hold = WriterHold::acquire(&store);
        let (cb_tx, cb_rx) = std::sync::mpsc::channel();
        let mut tickets = Vec::new();
        let mut abandoned_weaks: Vec<Weak<Vec<u8>>> = Vec::new();
        let mut id = 0u32;
        for (index, (key, count)) in [("early", 3), ("bad", 2), ("good", 4), ("tail", 1)]
            .into_iter()
            .enumerate()
        {
            let mut rows = Vec::new();
            for _ in 0..count {
                let data = Arc::new(vec![9u8; 64]);
                if index > 0 {
                    abandoned_weaks.push(Arc::downgrade(&data));
                }
                rows.push(PanicRow { key, id, data });
                id += 1;
            }
            let tx = cb_tx.clone();
            tickets.push(
                store
                    .put_then(rows, soon(), move |res| {
                        let _ = tx.send((index, res));
                    })
                    .unwrap(),
            );
        }
        drop(cb_tx);
        hold.release();

        waiting.recv_timeout(Duration::from_secs(8)).unwrap();
        assert_eq!(store.durable(&tickets[0], Instant::now()), Ok(()));
        assert_eq!(store.committed(Some("early"), Instant::now()), Ok(()));

        // Release call 2 to panic, then wait for confirmed writer exit via `store.run`.
        go.send(()).unwrap();
        let barrier = store.run(soon(), |_| Ok(()));
        assert_eq!(
            barrier.err().and_then(|e| e.downcast::<Refused>().ok()),
            Some(Refused::Stopped)
        );

        let tickets_out: Vec<_> = tickets
            .iter()
            .map(|t| store.durable(t, Instant::now()))
            .collect();
        let keys =
            ["early", "bad", "good", "tail"].map(|k| store.committed(Some(k), Instant::now()));
        let sync = store.sync(Instant::now());

        let mut callbacks = Vec::new();
        for _ in 0..4 {
            callbacks.push(
                cb_rx
                    .recv_timeout(Duration::from_secs(4))
                    .expect("missing callback after writer panic"),
            );
        }
        callbacks.sort_by_key(|x| x.0);

        drop(tickets);
        assert_eq!(
            cb_rx.recv_timeout(Duration::from_secs(2)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            "every accepted callback must run strictly once and then disconnect"
        );
        let live_abandoned: usize = abandoned_weaks
            .iter()
            .filter_map(Weak::upgrade)
            .map(|d| d.len())
            .sum();

        assert_eq!(
            tickets_out,
            vec![
                Ok(()),
                Err(Refused::Stopped),
                Err(Refused::Stopped),
                Err(Refused::Stopped),
            ]
        );
        assert_eq!(keys, [Ok(()); 4]);
        assert_eq!(sync, Ok(()));
        assert_eq!(
            callbacks,
            vec![
                (0, Ok(())),
                (1, Err(Refused::Stopped)),
                (2, Err(Refused::Stopped)),
                (3, Err(Refused::Stopped)),
            ]
        );
        assert_eq!(*writes.lock().unwrap(), vec![0, 1, 2]);
        assert_eq!(live_abandoned, 0);
    }

    // Subcase B: with a real flusher AND an inbox batch + queued Run behind the panicking turn.
    {
        let _budget_guard = BUDGET_LOCK.write().unwrap();
        let (entered, waiting) = std::sync::mpsc::channel();
        let (go, resumed) = std::sync::mpsc::channel();
        let writes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let flush: Flush = Box::new(|| Ok(()));
        let store = Store::start_with(
            PanicEngine {
                entered,
                resumed,
                calls: 0,
                writes: Arc::clone(&writes),
            },
            Config::default(),
            Some(flush),
        )
        .unwrap();

        let hold = WriterHold::acquire(&store);
        let (cb_tx, cb_rx) = std::sync::mpsc::channel();
        let mut tickets = Vec::new();
        for (index, key) in ["early", "bad", "in_turn"].into_iter().enumerate() {
            let tx = cb_tx.clone();
            let row = PanicRow {
                key,
                id: u32::try_from(index).unwrap(),
                data: Arc::new(vec![1u8; 32]),
            };
            tickets.push(
                store
                    .put_then(vec![row], soon(), move |res| {
                        let _ = tx.send((index, res));
                    })
                    .unwrap(),
            );
        }
        hold.release();

        waiting.recv_timeout(Duration::from_secs(8)).unwrap();
        // Queue one more batch + a Run while call 2 is parked (so they sit in the inbox).
        let tx = cb_tx.clone();
        tickets.push(
            store
                .put_then(
                    vec![PanicRow {
                        key: "in_inbox",
                        id: 3,
                        data: Arc::new(vec![1u8; 32]),
                    }],
                    soon(),
                    move |res| {
                        let _ = tx.send((3, res));
                    },
                )
                .unwrap(),
        );
        drop(cb_tx);

        let run_store = store.clone();
        let run_handle = std::thread::spawn(move || run_store.run(soon(), |_| Ok(())));
        go.send(()).unwrap();

        let run_res = run_handle.join().unwrap();
        assert_eq!(
            run_res.err().and_then(|e| e.downcast::<Refused>().ok()),
            Some(Refused::Stopped)
        );
        assert_eq!(store.durable(&tickets[0], soon()), Ok(()));
        assert_eq!(store.durable(&tickets[1], soon()), Err(Refused::Stopped));
        assert_eq!(store.durable(&tickets[2], soon()), Err(Refused::Stopped));
        assert_eq!(store.durable(&tickets[3], soon()), Err(Refused::Stopped));
        for k in ["early", "bad", "in_turn", "in_inbox"] {
            assert_eq!(store.committed(Some(k), soon()), Ok(()));
        }
        assert_eq!(store.sync(soon()), Ok(()));

        let mut callbacks = Vec::new();
        for _ in 0..4 {
            callbacks.push(
                cb_rx
                    .recv_timeout(Duration::from_secs(4))
                    .expect("missing callback in flushed panic subcase"),
            );
        }
        callbacks.sort_by_key(|x| x.0);
        assert_eq!(
            callbacks,
            vec![
                (0, Ok(())),
                (1, Err(Refused::Stopped)),
                (2, Err(Refused::Stopped)),
                (3, Err(Refused::Stopped)),
            ]
        );
    }
}

/// W4-A5 R3 P2 #5 (`coalesced.rs`, `no-implicit-states`): writes admitted while all flushers are
/// busy must retain coalescing suppression across both (A) explicit `commit_rows` capped turns and
/// (B) a preceding FIFO `Store::run` job, instead of clearing a single inbox-wide flag on the
/// first drain (verified on a 2-slot backend where `adaptive_wave_count` would otherwise split).
#[test]
fn w4a5_r3_coalesced_intra_flush_writes_stay_unsplit_across_cap_and_fifo_run() {
    struct CoalesceEngine {
        commits: Arc<std::sync::Mutex<Vec<usize>>>,
        flush: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>,
    }

    impl Engine for CoalesceEngine {
        type Row = u32;
        type Reader = ();

        fn key(_: &u32) -> &str {
            "k"
        }
        fn row_bytes(_: &u32) -> usize {
            0
        }
        fn flusher(&self) -> Option<Flush> {
            let flush = Arc::clone(&self.flush);
            Some(Box::new(move || flush()))
        }
        fn flush_concurrency(&self) -> usize {
            2
        }
        fn apply(&mut self, rows: &[u32]) -> anyhow::Result<usize> {
            self.commits.lock().unwrap().push(rows.len());
            Ok(rows.len())
        }
    }

    for (mode, commit_rows, expected) in [
        ("cap", 8usize, vec![1, 1, 8, 8]),
        ("run", usize::MAX, vec![1, 1, 1, 16]),
    ] {
        let gate = FlushGate::holding([1, 2]);
        let gate_flush = Arc::clone(&gate);
        let commits = Arc::new(std::sync::Mutex::new(Vec::new()));
        let flush: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync> = Arc::new(move || {
            gate_flush.enter();
            Ok(())
        });
        let store = Store::start(
            CoalesceEngine {
                commits: Arc::clone(&commits),
                flush,
            },
            Config {
                commit_rows,
                flushers: 2,
                ..Config::default()
            },
        )
        .unwrap();

        let seed1 = store.put(vec![0]).unwrap();
        gate.wait_began(1);
        let seed2 = store.put(vec![0]).unwrap();
        gate.wait_began(2);

        let hold = WriterHold::acquire(&store);
        if mode == "run" {
            store.put(vec![1]).unwrap();
            assert!(store.run(Instant::now(), |_| Ok(())).is_err());
        }
        for i in 0..16u32 {
            store.put(vec![i]).unwrap();
        }
        // Let the warmup flush duration clearly exceed in-memory apply duration so adaptive
        // wave-splitting would fire on this 2-slot backend if coalescing suppression were lost.
        park_for(Duration::from_millis(50));
        gate.release_all();
        store.durable(&seed1, soon()).unwrap();
        store.durable(&seed2, soon()).unwrap();
        while store.counters().flushes < 2 {
            std::thread::yield_now();
        }
        hold.release();
        store.sync(soon()).unwrap();

        let got = commits.lock().unwrap().clone();
        assert_eq!(
            got, expected,
            "mode={mode}: 16 writes admitted during held flushes lost coalescing suppression: got {got:?}, expected {expected:?}"
        );
    }
}

/// Fix-A R2 (`no-picked-constants`, AC-T1.1.1, Decision 10 & 14): on a single-handle serialized
/// WAL (`flush_concurrency == 1`, `flushers == 1`) under CPU-apply-bound timing (`apply_dur >
/// flush_dur`):
/// 1. An idle backlog of `>= 2` batches splits into `k = 2` double-buffered waves (`[5, 5]`),
///    overlapping Wave 2's `apply` with Wave 1's in-flight flush.
/// 2. While Wave 2's flush is in flight (`active_flushers == 1 == total_flushers`), Wave 3 starts
///    `apply` immediately without sleeping in `should_coalesce` for Wave 2's flush to finish.
/// 3. Self-stabilization: once a fast Wave 3 commit updates `last_apply_dur <= last_flush_dur`,
///    subsequent arrivals during the same held flush coalesce cleanly until the flush completes.
#[test]
fn w4a5_fix_a_r2_single_slot_apply_bound_splits_two_waves_and_overlaps_wave3_apply() {
    let shared = WaveShared::new();
    let gate = FlushGate::holding([2, 3]);
    let flush_durs = Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
    let wave2_saw_active_flush = Arc::new(AtomicUsize::new(0));
    let (wave2_tx, wave2_rx) = std::sync::mpsc::channel::<()>();
    let (wave2_go_tx, wave2_go_rx) = std::sync::mpsc::channel::<Duration>();
    let wave2_go_rx = std::sync::Mutex::new(wave2_go_rx);

    let gate_apply = Arc::clone(&gate);
    let flush_durs_apply = Arc::clone(&flush_durs);
    let shared_apply = Arc::clone(&shared);
    let wave2_active_hook = Arc::clone(&wave2_saw_active_flush);
    let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
        if commit_idx == 1 {
            // Warmup: apply_dur (~25 ms) >> flush_dur (~0-2 ms).
            park_for(Duration::from_millis(25));
        } else if commit_idx == 2 {
            // Wave 1: keep apply_dur > warmup flush_dur.
            let prev_flush = flush_durs_apply
                .lock()
                .unwrap()
                .last()
                .copied()
                .unwrap_or(Duration::ZERO);
            park_for(prev_flush.saturating_mul(2).max(Duration::from_millis(20)));
        } else if commit_idx == 3 {
            // Wave 2: wait until Wave 1's flush (Flush 2) is actively in flight and record the
            // live overlap count before releasing Flush 2, then extend Wave 2's apply past 2x
            // Flush 2's duration so `last_apply_dur > last_flush_dur` holds before Wave 3.
            gate_apply.wait_began(2);
            let active_now = shared_apply.state.lock().unwrap().active_flushes;
            wave2_active_hook.store(active_now, Ordering::Release);
            let _ = wave2_tx.send(());
            if let Ok(min_extra) = wave2_go_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
            {
                park_for(min_extra);
            }
        }
    });

    let gate_flush = Arc::clone(&gate);
    let flush_durs_hook = Arc::clone(&flush_durs);
    let flush_hook: WaveFlushHook = Arc::new(move |_id| {
        let began = Instant::now();
        gate_flush.enter();
        flush_durs_hook.lock().unwrap().push(began.elapsed());
        Ok(())
    });

    let store = Store::start(
        WaveEngine {
            shared: Arc::clone(&shared),
            apply_hook: Some(apply_hook),
            flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
        },
        Config {
            flushers: 1,
            ..Config::default()
        },
    )
    .unwrap();

    // Warmup cycle establishes `apply_dur > flush_dur` on a single-handle single-flusher store.
    let seed = store.put(vec![mem_row("seed", 0, 0)]).unwrap();
    store.durable(&seed, soon()).unwrap();
    store.sync(soon()).unwrap();
    while store.counters().flushes < 1 {
        std::thread::yield_now();
    }
    assert_eq!(shared.commits().len(), 1);

    // Phase 1: idle backlog of 10 batches MUST split into 2 waves [5, 5], overlapping Wave 2's
    // apply with Wave 1's held flush (Flush 2).
    let hold = WriterHold::acquire(&store);
    let mut wave_last = None;
    for seq in 0..10i64 {
        wave_last = Some(store.put(vec![mem_row("ab", seq, 0)]).unwrap());
    }
    hold.release();

    if wave2_rx.recv_timeout(Duration::from_secs(2)).is_err() {
        gate.release_all();
        panic!(
            "apply-bound single-slot backlog did not split into 2 waves and overlap Wave 2 with Flush 2; commits={:?}",
            shared.commits()
        );
    }
    // Wave 1 committed [5], Flush 2 is in flight, and Wave 2 is actively applying right now.
    let during_wave2 = shared.commits();
    assert_eq!(during_wave2.len(), 2, "expected warmup + Wave 1 committed");
    assert_eq!(during_wave2[1].rows, 5, "Wave 1 must take ceil(10/2) = 5");
    assert_eq!(gate.began(), 2, "Wave 1's flush (Flush 2) must be active");
    assert_eq!(
        wave2_saw_active_flush.load(Ordering::Acquire),
        1,
        "Wave 2 must observe Wave 1's flush actively in flight during apply"
    );

    // Release Flush 2 and measure its real duration, then keep Wave 2 applying longer than Flush 2
    // so `state.last_apply_dur > inbox.last_flush_dur` holds deterministically when Flush 3 begins.
    gate.release(2);
    while store.counters().flushes < 2 {
        std::thread::yield_now();
    }
    let flush2_dur = flush_durs.lock().unwrap()[1];
    wave2_go_tx
        .send(flush2_dur.saturating_mul(2) + Duration::from_millis(15))
        .unwrap();

    // Wave 2 finishes commit 3 and starts Flush 3 (held on `gate`).
    let after_wave2 = shared.wait_commits(3, Duration::from_secs(5));
    assert_eq!(after_wave2[2].rows, 5, "Wave 2 must take remaining 5");
    gate.wait_began(3);
    assert_eq!(
        gate.began(),
        3,
        "Wave 2's flush (Flush 3) must now be held in flight"
    );

    // Phase 2: enqueue Wave 3 (4 batches) while Flush 3 is STILL held (`active_flushers == 1`).
    // Because `last_apply_dur > last_flush_dur`, `should_coalesce` MUST return `false` so Wave 3
    // commits immediately in parallel with Flush 3 (NO RYW read, NO Msg::Run, NO budget pressure).
    let hold3 = WriterHold::acquire(&store);
    let mut wave3_last = None;
    for seq in 0..4i64 {
        wave3_last = Some(store.put(vec![mem_row("w3", seq, 0)]).unwrap());
    }
    hold3.release();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut commits_with_w3 = shared.commits();
    while commits_with_w3.len() < 4 && Instant::now() < deadline {
        std::thread::yield_now();
        commits_with_w3 = shared.commits();
    }
    if commits_with_w3.len() < 4 {
        gate.release_all();
        panic!(
            "Wave 3 slept in should_coalesce instead of applying immediately during held Flush 3 under apply_dur > flush_dur; commits={commits_with_w3:?}"
        );
    }
    assert_eq!(
        commits_with_w3[3].rows, 4,
        "Wave 3 must drain all 4 returning batches intact (available_flush_slots == 0 -> k = 1)"
    );
    assert_eq!(
        commits_with_w3[3].active_flushes_at_apply, 1,
        "Wave 3 must apply while Flush 3 is actively in flight"
    );
    assert_eq!(
        gate.began(),
        3,
        "Flush 3 must still be the held in-flight flush when Wave 3 commits"
    );

    // Phase 3 (self-stabilization): Wave 3's fast in-memory apply updated `last_apply_dur <=
    // last_flush_dur`, so subsequent arrivals while Flush 3 is STILL held coalesce cleanly.
    let mut wave4_last = None;
    for seq in 0..3i64 {
        wave4_last = Some(store.put(vec![mem_row("w4", seq, 0)]).unwrap());
        let _ = store
            .read_committed(soon(), |r| Ok(r.row_count()), |e| Ok(e.shared.row_count()))
            .unwrap();
    }
    assert_eq!(
        store.counters().commits,
        4,
        "after a fast turn updates last_apply_dur <= last_flush_dur, subsequent arrivals must coalesce while Flush 3 is held"
    );

    gate.release_all();
    store.durable(wave_last.as_ref().unwrap(), soon()).unwrap();
    store.durable(wave3_last.as_ref().unwrap(), soon()).unwrap();
    store.durable(wave4_last.as_ref().unwrap(), soon()).unwrap();
    store.sync(soon()).unwrap();
    let final_sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
    assert_eq!(final_sizes, vec![1, 5, 5, 4, 3]);
    assert_eq!(shared.row_count(), 18);
}

/// Fix-A R2 (`no-picked-constants`, AC-T1.1.1, Decision 14): on a single-handle serialized WAL
/// (`flush_concurrency == 1`, `flushers == 1`) under fsync-bound timing (`apply_dur <= flush_dur`):
/// 1. An idle backlog stays `k = 1` (single wave, single flush).
/// 2. Subsequent arrivals during an in-flight flush STILL coalesce cleanly until the flush ends.
#[test]
fn w4a5_fix_a_r2_single_slot_fsync_bound_stays_one_wave_and_coalesces_arrivals() {
    let shared = WaveShared::new();
    let gate = FlushGate::holding([]);
    let last_apply = Arc::new(std::sync::Mutex::new(Duration::ZERO));

    let last_apply_hook = Arc::clone(&last_apply);
    let apply_hook: WaveApplyHook = Arc::new(move |commit_idx, _rows| {
        if commit_idx <= 3 {
            let began = Instant::now();
            park_for(Duration::from_millis(1));
            *last_apply_hook.lock().unwrap() = began.elapsed();
        }
    });

    let last_apply_flush = Arc::clone(&last_apply);
    let gate_flush = Arc::clone(&gate);
    let flush_hook: WaveFlushHook = Arc::new(move |id| {
        if id <= 2 {
            let apply = *last_apply_flush.lock().unwrap();
            park_for(apply.saturating_mul(6).max(Duration::from_millis(15)));
        }
        gate_flush.enter();
        Ok(())
    });

    let store = Store::start(
        WaveEngine {
            shared: Arc::clone(&shared),
            apply_hook: Some(apply_hook),
            flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
        },
        Config {
            flushers: 1,
            ..Config::default()
        },
    )
    .unwrap();

    // Warmup establishes `apply_dur <= flush_dur` (fsync-bound).
    let seed = store.put(vec![mem_row("seed", 0, 0)]).unwrap();
    store.durable(&seed, soon()).unwrap();
    store.sync(soon()).unwrap();
    while store.counters().flushes < 1 {
        std::thread::yield_now();
    }

    // Phase 1: idle backlog of 10 batches MUST commit in 1 wave and 1 flush.
    let hold = WriterHold::acquire(&store);
    let mut last_backlog = None;
    for seq in 0..10i64 {
        last_backlog = Some(store.put(vec![mem_row("fb", seq, 0)]).unwrap());
    }
    hold.release();
    store
        .durable(last_backlog.as_ref().unwrap(), soon())
        .unwrap();
    store.sync(soon()).unwrap();
    while store.counters().flushes < 2 {
        std::thread::yield_now();
    }

    let after_backlog: Vec<usize> = shared.commits()[1..].iter().map(|c| c.rows).collect();
    assert_eq!(
        after_backlog,
        vec![10],
        "fsync-bound single-slot backlog must stay 1 wave"
    );
    assert_eq!(shared.flushes_began(), 2);

    // Phase 2: hold Flush 3 while `apply_dur <= flush_dur` holds; 6 arrivals during Flush 3 MUST
    // coalesce into a single commit when Flush 3 completes.
    gate.hold(3);
    let h3 = store.put(vec![mem_row("h3", 0, 0)]).unwrap();
    gate.wait_began(3);
    assert_eq!(shared.commits().len(), 3);

    let mut last_coal = None;
    for seq in 0..6i64 {
        last_coal = Some(store.put(vec![mem_row("coal", seq, 0)]).unwrap());
        let _ = store
            .read_committed(soon(), |r| Ok(r.row_count()), |e| Ok(e.shared.row_count()))
            .unwrap();
    }
    assert_eq!(
        store.counters().commits,
        3,
        "fsync-bound arrivals during an in-flight flush must stay coalesced in pending"
    );

    gate.release(3);
    store.durable(&h3, soon()).unwrap();
    store.durable(last_coal.as_ref().unwrap(), soon()).unwrap();
    store.sync(soon()).unwrap();
    let final_sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
    assert_eq!(
        final_sizes,
        vec![1, 10, 1, 6],
        "expected warmup [1], single-wave backlog [10], held seed [1], and one coalesced commit [6]"
    );
    assert_eq!(shared.flushes_began(), 4);
}

/// Fix-A R2 (`no-picked-constants`, AC-T1.1.1): when `flush_dur == 0` (either no separate flusher,
/// as in `versioned` durable-as-committed storage, or before the first flush has completed),
/// `adaptive_wave_count` stays `k = 1` and `should_coalesce` preserves full coalescing even when
/// `apply_dur` is large.
#[test]
fn w4a5_fix_a_r2_zero_flush_dur_keeps_single_wave_and_preserves_coalescing() {
    // Subcase A: no flusher (`total_flushers == 0`, durable as committed) with slow apply stays k=1.
    {
        let shared = WaveShared::new();
        let apply_hook: WaveApplyHook = Arc::new(|commit_idx, _| {
            if commit_idx == 1 {
                park_for(Duration::from_millis(15));
            }
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: None,
            },
            Config::default(),
        )
        .unwrap();

        let seed = store.put(vec![mem_row("seed", 0, 0)]).unwrap();
        store.durable(&seed, soon()).unwrap();

        let hold = WriterHold::acquire(&store);
        let mut last = None;
        for seq in 0..12i64 {
            last = Some(store.put(vec![mem_row("nf", seq, 0)]).unwrap());
        }
        hold.release();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();

        let sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
        assert_eq!(sizes, vec![1, 12], "no-flusher store must stay single-wave");
    }

    // Subcase B: flusher present, Flush 1 held before any flush completes (`last_flush_dur == 0`)
    // even though Commit 1 had slow `apply_dur = 20 ms`: arrivals MUST stay coalesced.
    {
        let shared = WaveShared::new();
        let gate = FlushGate::holding([1]);
        let apply_hook: WaveApplyHook = Arc::new(|commit_idx, _| {
            if commit_idx == 1 {
                park_for(Duration::from_millis(20));
            }
        });
        let gate_flush = Arc::clone(&gate);
        let flush_hook: WaveFlushHook = Arc::new(move |_| {
            gate_flush.enter();
            Ok(())
        });
        let store = Store::start(
            WaveEngine {
                shared: Arc::clone(&shared),
                apply_hook: Some(apply_hook),
                flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
            },
            Config {
                flushers: 1,
                ..Config::default()
            },
        )
        .unwrap();

        let seed = store.put(vec![mem_row("seed", 0, 0)]).unwrap();
        gate.wait_began(1);
        assert_eq!(store.counters().commits, 1);

        let mut last = None;
        for seq in 0..5i64 {
            last = Some(store.put(vec![mem_row("z", seq, 0)]).unwrap());
            let _ = store
                .read_committed(soon(), |r| Ok(r.row_count()), |e| Ok(e.shared.row_count()))
                .unwrap();
        }
        assert_eq!(
            store.counters().commits,
            1,
            "unmeasured last_flush_dur == 0 must preserve coalescing even when last_apply_dur > 0"
        );

        gate.release_all();
        store.durable(&seed, soon()).unwrap();
        store.durable(last.as_ref().unwrap(), soon()).unwrap();
        store.sync(soon()).unwrap();
        let sizes: Vec<usize> = shared.commits().iter().map(|c| c.rows).collect();
        assert_eq!(sizes, vec![1, 5]);
    }
}

/// Fix-A R3 (`data-structures-first`, `no-picked-constants`, AC-T1.1.1): on a single-handle
/// serialized WAL (`flush_concurrency == 1`, `flushers == 1`, `Flusher::Plain`) with linear
/// per-batch apply cost in the `(F, 2F]` regime (4 batches × 8 ms = 32 ms > F = 22 ms, while
/// 1 batch = 8 ms < 22 ms and a 2-batch half-wave = 16 ms < 22 ms):
/// 1. A 1-batch post-flush race turn (8 ms < 22 ms) must NOT overwrite cohort apply timing; the
///    next 4-batch backlog (32 ms > 22 ms) still splits into `[2, 2]`.
/// 2. The `[2, 2]` half-waves (16 ms + 16 ms <= 22 ms each) must accumulate into the full 4-batch
///    cohort (32 ms > 22 ms) instead of collapsing back to `k = 1`; an immediate second 4-batch
///    backlog ALSO splits into `[2, 2]`.
/// 3. `Flusher::Plain` finishes `end_flush` + `meter.flushed` BEFORE waking `durable()`, so
///    clients woken directly by `durable()` observe `flushes` incremented and `active_flushers ==
///    0`, never get falsely stamped `coalesced = true`, and split cleanly into `[2, 2]`.
#[test]
fn w4a5_fix_a_r3_single_batch_race_and_half_wave_preserve_two_wave_overlap() {
    let per_batch = Duration::from_millis(8);
    let flush_dur = Duration::from_millis(22);

    let shared = WaveShared::new();
    let gate = FlushGate::holding([]);

    let apply_hook: WaveApplyHook = Arc::new(move |_commit_idx, rows| {
        let count = u32::try_from(rows).unwrap();
        park_for(per_batch.saturating_mul(count));
    });

    let gate_flush = Arc::clone(&gate);
    let flush_hook: WaveFlushHook = Arc::new(move |_id| {
        gate_flush.enter();
        park_for(flush_dur);
        Ok(())
    });

    let store = Store::start(
        WaveEngine {
            shared: Arc::clone(&shared),
            apply_hook: Some(apply_hook),
            flusher_mode: Some(WaveFlusherMode::Plain(flush_hook)),
        },
        Config {
            flushers: 1,
            ..Config::default()
        },
    )
    .unwrap();

    // Phase 0: initial 4-batch cohort (~32 ms apply > ~22 ms flush) under cold start (`k = 1`).
    let hold0 = WriterHold::acquire(&store);
    let mut init_last = None;
    for seq in 0..4i64 {
        init_last = Some(store.put(vec![mem_row("init", seq, 0)]).unwrap());
    }
    hold0.release();
    store.durable(init_last.as_ref().unwrap(), soon()).unwrap();
    assert!(
        store.counters().flushes >= 1,
        "Flusher::Plain must record meter.flushed before waking durable()"
    );
    store.sync(soon()).unwrap();
    assert_eq!(
        shared.commits().iter().map(|c| c.rows).collect::<Vec<_>>(),
        vec![4]
    );

    // Phase 1: 1-batch post-flush race turn (~8 ms < ~22 ms flush) must NOT wipe cohort timing.
    let race = store.put(vec![mem_row("race", 0, 0)]).unwrap();
    store.durable(&race, soon()).unwrap();
    assert!(
        store.counters().flushes >= 2,
        "Flusher::Plain must record meter.flushed before waking durable() after 1-batch race"
    );
    store.sync(soon()).unwrap();
    assert_eq!(
        shared.commits().iter().map(|c| c.rows).collect::<Vec<_>>(),
        vec![4, 1]
    );

    // Phase 2: first 4-batch backlog (~32 ms > ~22 ms) after the 1-batch race MUST split `[2, 2]`.
    let before_p2 = shared.commits().len();
    let hold2 = WriterHold::acquire(&store);
    let mut p2_last = None;
    for seq in 0..4i64 {
        p2_last = Some(store.put(vec![mem_row("p2", seq, 0)]).unwrap());
    }
    hold2.release();
    store.durable(p2_last.as_ref().unwrap(), soon()).unwrap();
    let p2_commits: Vec<usize> = shared.commits()[before_p2..]
        .iter()
        .map(|c| c.rows)
        .collect();
    assert_eq!(
        p2_commits,
        vec![2, 2],
        "1-batch race turn (8 ms < 22 ms) must not wipe 4-batch cohort timing out of 2-wave split"
    );

    // Phase 3: immediate second 4-batch backlog right after `[2, 2]` half-waves (16 ms <= 22 ms
    // each) MUST ALSO split `[2, 2]`, proving half-waves accumulated to 32 ms > 22 ms instead of
    // triggering feedback collapse to `k = 1`, AND that `durable()` returned with `active_flushers
    // == 0` so submissions are not falsely stamped `coalesced = true`.
    let before_p3 = shared.commits().len();
    let hold3 = WriterHold::acquire(&store);
    let mut p3_last = None;
    for seq in 0..4i64 {
        p3_last = Some(store.put(vec![mem_row("p3", seq, 0)]).unwrap());
    }
    hold3.release();
    store.durable(p3_last.as_ref().unwrap(), soon()).unwrap();
    let p3_commits: Vec<usize> = shared.commits()[before_p3..]
        .iter()
        .map(|c| c.rows)
        .collect();
    assert_eq!(
        p3_commits,
        vec![2, 2],
        "two 16 ms <= 22 ms half-waves must accumulate to 32 ms > 22 ms cohort and keep 2-wave split"
    );

    // Phase 4: explicit post-`Plain`-flush completion test — hold the writer while a 1-batch
    // probe's `Plain` flush is actively in flight, await `durable(&probe)` directly (zero
    // spin-wait on `counters().flushes`), verify `flushes` already incremented, submit 4 batches
    // immediately, release writer, and assert `[2, 2]`.
    let probe_flush_id = gate.began() + 1;
    let probe = store.put(vec![mem_row("probe", 0, 0)]).unwrap();
    gate.wait_began(probe_flush_id);
    let hold4 = WriterHold::acquire(&store);
    store.durable(&probe, soon()).unwrap();
    assert!(
        store.counters().flushes >= probe_flush_id,
        "Flusher::Plain must finish end_flush + meter.flushed before waking durable(&probe)"
    );
    let before_p4 = shared.commits().len();
    let mut p4_last = None;
    for seq in 0..4i64 {
        p4_last = Some(store.put(vec![mem_row("p4", seq, 0)]).unwrap());
    }
    hold4.release();
    store.durable(p4_last.as_ref().unwrap(), soon()).unwrap();
    store.sync(soon()).unwrap();
    let p4_commits: Vec<usize> = shared.commits()[before_p4..]
        .iter()
        .map(|c| c.rows)
        .collect();
    assert_eq!(
        p4_commits,
        vec![2, 2],
        "post-Plain-flush submissions after durable() must not be falsely stamped coalesced=true"
    );
    assert_eq!(shared.row_count(), 18);
}
