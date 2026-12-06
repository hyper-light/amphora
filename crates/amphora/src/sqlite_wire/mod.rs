//! The SQLite wire's own engine (SQLITE-W2, `T-T1.3.1`): a standalone `state.db` on Amphora's
//! versioned MVCC storage in the SQLite dialect, served by one [`Session`] per `Q` connection on the
//! shard that accepted it. A session keeps its connection and its compiled statements for the
//! connection's life, reads in autocommit on that connection, and sends no answer that may show a
//! commit before the engine's flusher has made it durable (`Session::fence`; commits themselves
//! return once made). Its reads don't take the engine's rowid point-lookup fast path today: that
//! path refuses a connection whose sync is deferred and a statement with its own timeout, and a
//! session's are both; they take it once the engine allows both (`1000X-W1A`).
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
