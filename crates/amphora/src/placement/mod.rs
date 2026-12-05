//! Where a cell's groups and stripes live (docs/design/DISTRIBUTED.md, item 14.3). A pure core,
//! with no clock, disk or network (CLAUDE.md §9):
//!
//! - [`copyset`]: the cell's nodes cut into fate-disjoint copysets, each node sharing them with at
//!   most its liveness peer cap, so a correlated failure loses data only when it takes a whole
//!   copyset, and placement refuses rather than put two replicas on one fate.
//! - [`shard_manager`]: leaders, then replicas, then splits, moved by each node's five measured
//!   resources against its own capacity, never undoing itself and never risking a quorum.

pub mod copyset;
pub mod shard_manager;
