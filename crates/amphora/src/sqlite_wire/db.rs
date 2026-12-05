use std::path::Path;
use std::sync::Arc;

use amphora_api::Refusal;
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO,
    SqliteDialect,
};

use crate::memory::{Budget, StorageMemory};

/// A SQLite-dialect database whose B-trees are on the versioned storage (`<path>` and
/// `<path>-versioned/`), opened with the store's options (`WITHOUT ROWID` tables on, as SQLite's).
/// Every connection of it shares one storage and its group-commit flusher; statements run at
/// `PRAGMA synchronous = FULL`, the engine's default, so a commit stepped to its end is durable.
pub struct SqliteVersionedDb {
    engine: Arc<Database>,
    memory: Arc<dyn Source>,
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
        let db = Self {
            engine,
            memory: Arc::new(StorageMemory(budget)),
        };
        db.connect()?;
        Ok(db)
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

fn unavailable(error: &LimboError) -> Refusal {
    Refusal::Unavailable(format!("SQLite database: {error}"))
}
