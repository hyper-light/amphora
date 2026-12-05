//! The SQLite wire's own engine (SQLITE-W2, `T-T1.3.1`): a standalone `state.db` on Amphora's
//! versioned MVCC storage in the SQLite dialect, served by one [`Session`] per `Q` connection on the
//! shard that accepted it. A session keeps its connection and its compiled statements for the
//! connection's life, reads in autocommit (the engine's rowid point-lookup path stays open), and
//! answers a write only once the engine reports its commit durable.
//!
//! Research and walls: `~/.astack/amphora/research/sqlite_wire_100x_roofline.md` (R1, R2, W1,
//! W2, B1).

mod db;
mod frames;
mod session;

pub use db::SqliteVersionedDb;
pub(crate) use frames::{FrameReader, FrameWriter, Next};
pub(crate) use session::{Op, Session};
