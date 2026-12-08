//! Group movement and commit notification types shared across storage, replication, and resharding.

use crate::reshard::{Pos, Seq};

/// A key's rows moving from one group to another (CP-T1.9): its rows encoded by its engine (none:
/// it has none now), the entry of the old group's log that changed it (for a copy, the log's head)
/// and the head it was read at, the stamp it is written with.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Moved {
    pub pos: Pos,
    pub key: String,
    pub rows: Option<Vec<u8>>,
    pub entry: Seq,
    pub at: Seq,
}

/// A batch of a span's keys, read at entry `at` of the log: through `last` (the last position
/// whose keys are all in it, none: the span has no key), and `done` when none is past it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Exported {
    pub keys: Vec<Moved>,
    pub at: Seq,
    pub last: Option<Pos>,
    pub done: bool,
}

/// The keys changed by a run of the log's entries, through entry `through`; `head` the log's head.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Changed {
    pub keys: Vec<Moved>,
    pub through: Seq,
    pub head: Seq,
}

/// Told after every commit; false: it doesn't want to be told again.
pub type Watcher = Box<dyn Fn() -> bool + Send + Sync>;
