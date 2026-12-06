//! The SQLite wire's own engine (SQLITE-W2, `T-T1.3.1`): a standalone `state.db` on Amphora's
//! versioned MVCC storage in the SQLite dialect, served by one [`Session`] per `Q` connection on the
//! shard that accepted it. A session keeps its connection and its compiled statements for the
//! connection's life, reads in autocommit on that connection, and sends no answer that may show a
//! commit before the engine's flusher has made it durable (`Session::fence`; commits themselves
//! return once made). Its reads run through the VDBE today. The engine's rowid point-lookup fast
//! path and read bursts (`Statement::try_stream_point_fast`, `Connection::begin_read_burst`)
//! accept a session's deferred sync and statement timeouts; a session takes them once it fences
//! their answers on what they read (`ReadBurstGuard::finish`, `Connection::last_dependency_ts`).
//!
//! Research and walls: `~/.astack/amphora/research/sqlite_wire_100x_roofline.md` (R1, R2, W1,
//! W2, B1).

mod db;
mod frames;
pub(crate) mod server;
mod session;

pub use db::SqliteVersionedDb;
pub(crate) use frames::{FrameReader, FrameWriter, Next, ROWS_MAX};
pub(crate) use session::{Op, Session};
