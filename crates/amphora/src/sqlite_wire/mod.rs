//! The SQLite wire's own engine (SQLITE-W2 / W2-5, `T-T1.3.1`): a standalone `state.db` on
//! Amphora's versioned MVCC storage in the SQLite dialect, served by one [`Session`] per `Q`
//! connection on the shard that accepted it (for TCP, TLS, and multi-shard UDS via
//! `hyper_rt::local::serve`). A session keeps its connection and its compiled statements (with
//! `schema_cookie`-keyed column metadata) for the connection's life, streams adjacent buffered
//! autocommit rowid point lookups through engine-chosen read bursts (`Connection::begin_read_burst`
//! and `Statement::try_stream_point_fast_in_burst`) with zero durability wait when the engine
//! selects a durable snapshot, fences exact dependencies (`ReadBurstGuard::finish`,
//! `Connection::last_dependency_ts`, `Connection::last_read_snapshot_ts`) when an undurable commit
//! is read or made, and wakes directly on `Storage::register_durable_waker` with no watcher thread.

mod db;
mod frames;
pub(crate) mod server;
mod session;

pub use db::SqliteVersionedDb;
pub(crate) use frames::{
    AmacScratch, DecodedBatch, EXEC_READ_BATCH_TAG, EXEC_WRITE_BATCH_TAG, FrameReader, FrameWriter,
    Next, PreparedExec, READ_TAG, ROWS_MAX, decode_prepared_batch, decode_prepared_exec,
    decode_request_tag, decode_single_i64_exec_read, decode_strict_request,
};
pub(crate) use session::{BurstStep, Op, PointBatchOutcome, Session, WriteReply};
