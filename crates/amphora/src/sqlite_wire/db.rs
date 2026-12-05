use std::path::Path;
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
/// flusher signals) for the oldest commit asked, then wakes every session whose commit it covers.
/// Each session asks for at most one commit at a time (its waker's entry is replaced), so the
/// list holds at most one entry a connection: bounded by the daemon's connection ceiling.
pub(crate) struct Durability {
    storage: Arc<Storage>,
    waiting: Mutex<Waiting>,
    asked: Condvar,
}

#[derive(Default)]
struct Waiting {
    wakers: Vec<(u64, Waker)>,
    closing: bool,
}

impl Durability {
    /// Ready once commit `ts` is durable; [`Refusal::UnknownOutcome`] once a flush failed, the
    /// commits it held neither durable nor undone; else the task is woken when it is.
    pub(crate) fn poll(&self, ts: u64, cx: &mut Context<'_>) -> Poll<Result<(), Refusal>> {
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
        // The earliest commit a task asked for is kept: waking it early only has it ask again,
        // while waking it late would hold an answer that may go.
        match waiting
            .wakers
            .iter_mut()
            .find(|(_, waker)| waker.will_wake(cx.waker()))
        {
            Some(entry) => entry.0 = entry.0.min(ts),
            None => waiting.wakers.push((ts, cx.waker().clone())),
        }
        drop(waiting);
        self.asked.notify_one();
        // A flush that ended before the entry was listed woke no one for it, and leaves the
        // entry for no one: it goes.
        let Some(ready) = self.settled(ts) else {
            return Poll::Pending;
        };
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting
                .wakers
                .retain(|(asked, waker)| !(*asked <= ts && waker.will_wake(cx.waker())));
        }
        Poll::Ready(ready)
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
                        waiting.wakers.drain(..).for_each(|(_, waker)| waker.wake());
                        return;
                    }
                    if let Some(oldest) = waiting.wakers.iter().map(|(ts, _)| *ts).min() {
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
            waiting.wakers.retain(|(ts, waker)| {
                let settled = flushed.is_err() || *ts <= durable;
                if settled {
                    waker.wake_by_ref();
                }
                !settled
            });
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
