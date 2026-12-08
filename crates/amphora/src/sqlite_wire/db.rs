use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use amphora_api::Refusal;
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::storage::versioned::switch::{DurableFence, Storage};
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
    SqliteDialect,
};

use crate::memory::{Budget, StorageMemory};

/// A SQLite-dialect database whose B-trees live on versioned MVCC storage (`<path>` and
/// `<path>-versioned/`), opened with `WITHOUT ROWID` tables enabled as in SQLite. Every
/// connection shares one storage and its built-in group-commit flusher; deferred commits wake
/// sessions directly through [`Storage::register_durable_waker`] via [`Durable`].
pub struct SqliteVersionedDb {
    engine: Arc<Database>,
    memory: Arc<dyn Source>,
}

impl SqliteVersionedDb {
    /// Opens (or creates) the database at `path`, charging its storage memory to `budget`.
    /// Opening the first connection here ensures storage refusal surfaces at open rather than on
    /// the first client request.
    pub fn open(path: &Path, budget: Arc<Budget>) -> Result<Self, Refusal> {
        let name = path
            .to_str()
            .ok_or_else(|| amphora_api::invalid("database path", "is not UTF-8"))?;
        let io = PlatformIO::new().map_err(|e| unavailable(&e))?;
        let memory: Arc<dyn Source> = Arc::new(StorageMemory(budget));
        let engine = Database::open(
            Arc::new(io),
            name,
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true))
                .with_versioned_storage()
                .with_memory(Arc::clone(&memory)),
        )
        .map_err(|e| unavailable(&e))?;
        let first = engine
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(Arc::clone(&memory)),
            )
            .map_err(|e| unavailable(&e))?;
        if first.versioned_storage().is_none() {
            return Err(Refusal::Unavailable(
                "SQLite database: connection is not on versioned storage".into(),
            ));
        }
        Ok(Self { engine, memory })
    }

    /// Opens a new connection on the versioned storage.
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

/// Ready once generation-bound `fence` is durable on disk (or superseded by a newer durable
/// storage generation); returns [`Refusal::UnknownOutcome`] when a flush fails. Registers directly
/// with the storage's sharded event-driven flusher via [`Storage::register_durable_waker_fence`]
/// and deduplicates spurious polls using [`Storage::durable_flush_epoch`].
pub(crate) struct Durable<'d> {
    storage: &'d Storage,
    fence: DurableFence,
    registered: Option<(u64, Waker)>,
}

impl<'d> Durable<'d> {
    pub(crate) fn new(storage: &'d Storage, fence: DurableFence) -> Self {
        Self {
            storage,
            fence,
            registered: None,
        }
    }
}

impl Future for Durable<'_> {
    type Output = Result<(), Refusal>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if this.storage.durable_fence() >= this.fence {
            return Poll::Ready(Ok(()));
        }
        if let Err(error) = this.storage.durable_wait_error_for(this.fence) {
            tracing::error!(
                target: "amphora.sqlite_wire",
                event = "commit_not_durable",
                %error
            );
            return Poll::Ready(Err(Refusal::UnknownOutcome));
        }
        let epoch = this.storage.durable_flush_epoch();
        if let Some((registered_epoch, prev_waker)) = &this.registered
            && *registered_epoch == epoch
            && prev_waker.will_wake(cx.waker())
        {
            return Poll::Pending;
        }
        match this
            .storage
            .register_durable_waker_fence(this.fence, cx.waker())
        {
            Ok(true) => Poll::Ready(Ok(())),
            Ok(false) => {
                match &mut this.registered {
                    Some((registered_epoch, prev_waker)) => {
                        *registered_epoch = epoch;
                        prev_waker.clone_from(cx.waker());
                    }
                    None => {
                        this.registered = Some((epoch, cx.waker().clone()));
                    }
                }
                Poll::Pending
            }
            Err(error) => {
                tracing::error!(
                    target: "amphora.sqlite_wire",
                    event = "commit_not_durable",
                    %error
                );
                Poll::Ready(Err(Refusal::UnknownOutcome))
            }
        }
    }
}

fn unavailable(error: &LimboError) -> Refusal {
    Refusal::Unavailable(format!("SQLite database: {error}"))
}

#[cfg(test)]
mod tests {
    use std::task::Wake;

    use super::*;

    struct Unpark(std::thread::Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return out;
            }
            std::thread::park();
        }
    }

    /// V1 P2 #8, W2-5 (T-T1.3.1): 100 waits on an uncommitted timestamp polled once and dropped
    /// leave no stuck watcher thread when the database closes, and a real deferred commit wakes
    /// directly via `Storage::register_durable_waker`. The 60 s receive only guards against hangs.
    #[test]
    fn dropped_waits_leave_no_entry_in_the_watchers_list() {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let dir = tempfile::tempdir().unwrap();
            let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
            let (budget, _guard) = crate::memory::tests::budget(&fed);
            let db = SqliteVersionedDb::open(&dir.path().join("t.db"), budget).unwrap();
            let conn = db.connect().unwrap();
            let storage = conn.versioned_storage().unwrap();
            let next = DurableFence::new(storage.storage_gen(), storage.latest_published() + 100);
            let mut cx = Context::from_waker(Waker::noop());
            let mut pending = true;
            for _ in 0..100 {
                let mut wait = std::pin::pin!(Durable::new(&storage, next));
                pending &= wait.as_mut().poll(&mut cx).is_pending();
            }

            conn.set_versioned_deferred_sync(true);
            conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)")
                .unwrap();
            let commit_fence = conn.last_versioned_commit_fence();
            let settled = block_on(Durable::new(&storage, commit_fence)).is_ok();
            let durable = storage.durable_fence();
            let immediate = std::pin::pin!(Durable::new(&storage, commit_fence))
                .poll(&mut cx)
                .is_ready();
            drop(conn);
            drop(storage);
            drop(db);
            done.send((pending, settled, durable >= commit_fence, immediate))
                .unwrap();
        });
        let (pending, settled, covered, immediate) = finished
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the waits were never polled or database drop hung");
        assert!(pending, "a commit not yet made is not durable");
        assert!(settled, "deferred commit wakes via register_durable_waker");
        assert!(covered, "durable_published covers settled commit");
        assert!(immediate, "already-durable wait resolves on first poll");
    }
}
