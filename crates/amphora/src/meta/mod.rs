//! The range directory (docs/design/DISTRIBUTED.md, item 14.2): which data group holds each range
//! of the key space, kept in two levels so no one machine keeps every range. A pure core, with no
//! clock, disk or network (CLAUDE.md §9):
//!
//! - [`meta1`]: the root, small enough for every gateway: which `Meta2` shard indexes each span.
//! - [`meta2`]: a shard's leaf descriptors: which group holds each range, its replicas and its
//!   epoch, changed only by a compare-and-set on the descriptor the caller saw.
//! - [`cache`]: a gateway's `SIEVE` cache of descriptors, filled on a miss, inside a byte budget.
//! - [`split`]: a split or merge as a fenced cutover between two groups' holdings and one `Meta2`
//!   compare-and-set, safe to run again from any step after a crash.
//!
//! Positions are [`crate::reshard::position_of`]'s: the directory indexes the same key space the
//! groups' holdings ([`crate::reshard::holding`]) answer for, so a descriptor and a holding speak
//! of the same spans, and a group refuses a request whose descriptor isn't one of its own.

pub mod cache;
pub mod meta1;
pub mod meta2;
pub mod split;

use crate::reshard::{NodeId, OpId, Pos, Span};
use meta1::Meta2Id;

/// The most replicas a range has: groups of 3 to 7 voters (docs/design/DISTRIBUTED.md, item
/// 14.2's descriptor), kept inline so a descriptor has a fixed size and nothing on the heap.
pub const MAX_REPLICAS: usize = 7;

/// A range: one group's span of the key space. Ids are never used again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RangeId(pub u64);

/// A range's epoch: `version` is the operation ([`OpId`]) that last changed its span, and
/// `conf_version` counts the changes to its replicas since.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct RangeEpoch {
    pub version: u64,
    pub conf_version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaRole {
    Leader,
    Voter,
    Learner,
}

/// Where one replica of a range is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaLoc {
    pub node_id: NodeId,
    pub store_id: u32,
    pub role: ReplicaRole,
}

/// A range's replicas, inline.
pub type Replicas = [Option<ReplicaLoc>; MAX_REPLICAS];

/// A range as the directory describes it: `[start_key, end_key)` of positions, the group's
/// replicas, and the epoch a request routed by it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeDescriptor {
    pub range_id: RangeId,
    pub span: Span,
    pub epoch: RangeEpoch,
    pub replicas: Replicas,
}

impl RangeDescriptor {
    #[must_use]
    pub fn start_key(&self) -> Pos {
        self.span.lo()
    }

    /// The position just past the range; none for the range that ends the key space.
    #[must_use]
    pub fn end_key(&self) -> Option<Pos> {
        self.span.hi().checked_add(1)
    }
}

/// Why a route, or a change to the directory, is refused. Nothing is changed by a refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RouteRefusal {
    /// The caller's descriptor is not the range as it is now: refresh it from `Meta2` and retry.
    #[error("stale route: the range is at version {expected}, the caller saw {got}")]
    StaleRange { expected: u64, got: u64 },
    /// The position is fenced, or being taken in, for a cutover: ask again once it ends.
    #[error("range {range_id:?} is held for a cutover")]
    RangeHolding { range_id: RangeId },
    /// The position is outside the span this directory shard indexes.
    #[error("position {pos} is outside the shard's span")]
    KeyOutOfBounds { pos: Pos },
    /// The ranges would stop covering the span exactly once, from `at`.
    #[error("the ranges would stop covering the span exactly once at {at}")]
    ContiguityViolation { at: Pos },
    /// The range is already in another cutover: one at a time each.
    #[error("range {range_id:?} is already in a cutover")]
    Busy { range_id: RangeId },
    /// The directory shard keeps at most `limit` entries.
    #[error("the directory shard keeps at most {limit} entries")]
    Full { limit: usize },
    /// No such cutover is under way.
    #[error("no cutover {0:?} is under way")]
    NoCutover(OpId),
    /// The cutover has been committed: it can only finish.
    #[error("cutover {0:?} is committed")]
    Committed(OpId),
    /// The cutover has been given up: it can't be committed.
    #[error("cutover {0:?} has been given up")]
    Abandoned(OpId),
    /// The step isn't the cutover's next.
    #[error("cutover {0:?} is not at that step")]
    OutOfStep(OpId),
    /// The range's replica changes have run out of versions.
    #[error("range {range_id:?} has no replica version left")]
    Exhausted { range_id: RangeId },
    /// The operation is no newer than a range it changes: the ranges it makes carry its id as
    /// their version, so their epochs would go back.
    #[error("operation {op:?} is not newer than version {version} of a range it changes")]
    StaleOp { op: OpId, version: u64 },
    /// The id already names a range: ids are never used again.
    #[error("range {0:?} already exists")]
    RangeExists(RangeId),
    /// The id already names a `Meta2` shard: ids are never used again.
    #[error("shard {0:?} already exists")]
    ShardExists(Meta2Id),
    /// The cutover names one range as both its source and its target.
    #[error("range {0:?} can't be a cutover's source and target both")]
    SameRange(RangeId),
}
