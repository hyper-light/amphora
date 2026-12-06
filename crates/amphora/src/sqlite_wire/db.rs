use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread::JoinHandle;

use amphora_api::Refusal;
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::storage::versioned::switch::Storage;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
    SqliteDialect,
};

use crate::memory::{Budget, StorageMemory};

/// A SQLite-dialect database whose B-trees are on the versioned storage (`<path>` and
/// `<path>-versioned/`), opened with the store's options (`WITHOUT ROWID` tables on, as SQLite's).
/// Every connection of it shares one storage and its group-commit flusher. A session's commits
/// return once made, before they are durable (`set_versioned_deferred_sync`): its answers wait on
/// [`Durability`] instead.
pub struct SqliteVersionedDb {
    engine: Arc<Database>,
    memory: Arc<dyn Source>,
    durability: Arc<Durability>,
    /// The thread that waits on the engine's flusher for [`Durability`]'s sessions.
    watcher: Option<JoinHandle<()>>,
}

impl SqliteVersionedDb {
    /// Opens (or makes) the database at `path`, its storage's memory charged to `budget`. The
    /// connection that makes the storage is made here, so a storage the machine refuses is refused
    /// at open, not at a client's first request.
    pub fn open(path: &Path, budget: Arc<Budget>) -> Result<Self, Refusal> {
        let name = path
            .to_str()
            .ok_or_else(|| amphora_api::invalid("database path", "is not UTF-8"))?;
        let io = PlatformIO::new().map_err(|e| unavailable(&e))?;
        let engine = Database::open(
            Arc::new(io),
            name,
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
        )
        .map_err(|e| unavailable(&e))?;
        let memory: Arc<dyn Source> = Arc::new(StorageMemory(budget));
        let first = engine
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(Arc::clone(&memory)),
            )
            .map_err(|e| unavailable(&e))?;
        let storage = first.versioned_storage().ok_or_else(|| {
            Refusal::Unavailable("SQLite database: connection is not on versioned storage".into())
        })?;
        let durability = Arc::new(Durability {
            storage,
            waiting: Mutex::new(Waiting::default()),
            asked: Condvar::new(),
        });
        let watched = Arc::clone(&durability);
        let watcher = std::thread::Builder::new()
            .name("amphora-sqlite-durable".into())
            .spawn(move || watched.watch())
            .map_err(|e| Refusal::Unavailable(format!("SQLite database: {e}")))?;
        Ok(Self {
            engine,
            memory,
            durability,
            watcher: Some(watcher),
        })
    }

    /// What wakes this database's sessions as their commits become durable.
    pub(crate) fn durability(&self) -> Arc<Durability> {
        Arc::clone(&self.durability)
    }

    /// A new connection on the versioned storage.
    pub fn connect(&self) -> Result<Arc<Connection>, Refusal> {
        self.engine
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(Arc::clone(&self.memory)),
            )
            .map_err(|e| unavailable(&e))
    }
}

impl Drop for SqliteVersionedDb {
    fn drop(&mut self) {
        self.durability.close();
        if let Some(watcher) = self.watcher.take() {
            // The watcher only waits; its end leaves nothing to report.
            let _ = watcher.join();
        }
    }
}

/// Wakes a database's sessions as the commits their answers wait on become durable: one thread
/// waits on the engine's group-commit flusher ([`Storage::wait_durable`], a condition variable the
/// flusher signals) for the oldest commit asked, then wakes every waiter whose commit it covers.
/// The list holds one entry a live [`Durable`] that has waited, removed when it settles or drops
/// (timed out, cancelled): a connection awaits one at a time, so the list is bounded by the
/// daemon's connection ceiling.
pub(crate) struct Durability {
    storage: Arc<Storage>,
    waiting: Mutex<Waiting>,
    asked: Condvar,
}

#[derive(Default)]
struct Waiting {
    wakers: Vec<Waiter>,
    /// The id the next waiter listed takes: unique while 2^64 waiters haven't been listed.
    next: u64,
    closing: bool,
}

/// A [`Durable`] listed: its id, the commit it waits on, and the waker of the task awaiting it.
struct Waiter {
    id: u64,
    ts: u64,
    waker: Waker,
}

/// Ready once commit `ts` is durable; [`Refusal::UnknownOutcome`] once a flush failed, the
/// commits it held neither durable nor undone. Its entry in the watcher's list goes when it is
/// ready or dropped, whichever comes first.
pub(crate) struct Durable<'d> {
    durability: &'d Durability,
    ts: u64,
    id: Option<u64>,
}

impl Future for Durable<'_> {
    type Output = Result<(), Refusal>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let polled = this.durability.poll(this.ts, &mut this.id, cx);
        if polled.is_ready()
            && let Some(id) = this.id.take()
        {
            this.durability.forget(id);
        }
        polled
    }
}

impl Drop for Durable<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.durability.forget(id);
        }
    }
}

impl Durability {
    /// Commit `ts` settled: [`Durable`].
    pub(crate) fn durable(&self, ts: u64) -> Durable<'_> {
        Durable {
            durability: self,
            ts,
            id: None,
        }
    }

    /// Has the engine's flusher start making the commits so far durable now, rather than when its
    /// group fills or another waiter asks.
    pub(crate) fn kick(&self) {
        self.storage.kick_durable_flusher();
    }

    /// Ready once commit `ts` is settled; else the waiter `id` is listed (listing it first) with
    /// the task's waker, woken when it is.
    fn poll(
        &self,
        ts: u64,
        id: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Refusal>> {
        if let Some(ready) = self.settled(ts) {
            return Poll::Ready(ready);
        }
        let Ok(mut waiting) = self.waiting.lock() else {
            return Poll::Ready(Err(Refusal::Unavailable(
                "the durability watcher's list is poisoned".into(),
            )));
        };
        if waiting.closing {
            return Poll::Ready(Err(Refusal::Unavailable("the database is closing".into())));
        }
        let listed = id.and_then(|id| waiting.wakers.iter_mut().find(|w| w.id == id));
        match listed {
            Some(waiter) => waiter.waker.clone_from(cx.waker()),
            None => {
                let new = waiting.next;
                waiting.next = new.wrapping_add(1);
                waiting.wakers.push(Waiter {
                    id: new,
                    ts,
                    waker: cx.waker().clone(),
                });
                *id = Some(new);
            }
        }
        drop(waiting);
        self.asked.notify_one();
        // A flush that ended before the entry was listed woke no one for it: look again.
        self.settled(ts).map_or(Poll::Pending, Poll::Ready)
    }

    /// Waiter `id`'s entry gone from the list.
    fn forget(&self, id: u64) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.wakers.retain(|waiter| waiter.id != id);
        }
    }

    /// Whether commit `ts` is settled: durable, or a flush failed.
    fn settled(&self, ts: u64) -> Option<Result<(), Refusal>> {
        if self.storage.durable_published() >= ts {
            return Some(Ok(()));
        }
        if let Err(error) = self.storage.durable_wait_error() {
            tracing::error!(target: "amphora.sqlite_wire", event = "commit_not_durable", %error);
            return Some(Err(Refusal::UnknownOutcome));
        }
        None
    }

    fn watch(&self) {
        loop {
            let target = {
                let Ok(mut waiting) = self.waiting.lock() else {
                    return;
                };
                loop {
                    if waiting.closing {
                        let woken = std::mem::take(&mut waiting.wakers);
                        drop(waiting);
                        woken.into_iter().for_each(|waiter| waiter.waker.wake());
                        return;
                    }
                    if let Some(oldest) = waiting.wakers.iter().map(|waiter| waiter.ts).min() {
                        break oldest;
                    }
                    waiting = match self.asked.wait(waiting) {
                        Ok(waiting) => waiting,
                        Err(_) => return,
                    };
                }
            };
            let flushed = self.storage.wait_durable(target);
            let durable = self.storage.durable_published();
            let Ok(mut waiting) = self.waiting.lock() else {
                return;
            };
            // Woken once the list's lock is let go, so a woken task polling its wait (which
            // takes the lock) never finds it held by the watcher.
            let (woken, kept): (Vec<Waiter>, Vec<Waiter>) = waiting
                .wakers
                .drain(..)
                .partition(|waiter| flushed.is_err() || waiter.ts <= durable);
            waiting.wakers = kept;
            drop(waiting);
            woken.into_iter().for_each(|waiter| waiter.waker.wake());
        }
    }

    fn close(&self) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.closing = true;
        }
        self.asked.notify_one();
    }
}

fn unavailable(error: &LimboError) -> Refusal {
    Refusal::Unavailable(format!("SQLite database: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Commits once when dropped, on success or unwind: the watcher, waiting on the storage's next
    /// commit, then ends, so the database's drop can join it.
    struct CommitsOnDrop<'d>(&'d SqliteVersionedDb);

    impl Drop for CommitsOnDrop<'_> {
        fn drop(&mut self) {
            if let Ok(conn) = self.0.connect() {
                let _ = conn.execute("CREATE TABLE t (x INTEGER)");
            }
        }
    }

    /// V1 P2 #8 (T-T1.3.1): 100 waits on a commit not yet made (the storage's next), each polled
    /// once, so listed, then dropped, as a request deadline drops one. Expect each listed alone
    /// while it waits and the watcher's list empty after: a wait that times out or is cancelled
    /// leaves no entry. The 60 s receive only guards against a watcher that never lets go.
    #[test]
    fn dropped_waits_leave_no_entry_in_the_watchers_list() {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let dir = tempfile::tempdir().unwrap();
            let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
            let (budget, _guard) = crate::memory::tests::budget(&fed);
            let db = SqliteVersionedDb::open(&dir.path().join("t.db"), budget).unwrap();
            let _commits = CommitsOnDrop(&db);
            let durability = db.durability();
            let next = durability.storage.newest() + 1;
            let mut cx = Context::from_waker(Waker::noop());
            let mut pending = true;
            let mut most = 0;
            for _ in 0..100 {
                let mut wait = std::pin::pin!(durability.durable(next));
                pending &= wait.as_mut().poll(&mut cx).is_pending();
                most = most.max(durability.waiting.lock().unwrap().wakers.len());
            }
            let left = durability.waiting.lock().unwrap().wakers.len();
            done.send((pending, most, left)).unwrap();
        });
        let (pending, most, left) = finished
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the waits were never polled");
        assert!(pending, "a commit not yet made is not durable");
        assert_eq!(most, 1, "each wait listed alone while it waits");
        assert_eq!(left, 0, "no entry left once every wait is dropped");
    }
}
