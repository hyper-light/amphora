//! Autonomous repair (docs/design/DISTRIBUTED.md, item 15.4): keeps every LRC stripe of a cell at
//! full redundancy without an operator, and never lets repair starve foreground traffic.
//!
//! - [`priority`]: the strict three-tier order degraded stripes are rebuilt in.
//! - [`pacer`]: the closed-loop AIMD rate repair spends, paced by a byte-debt GCRA.
//! - [`coordinator`]: membership views in; LRC reconstructions onto Fate-disjoint hosts out, with
//!   host death gated by [`hyper_durable::QuorumGuard`].
//! - [`scrubber`]: the cyclic digest check that turns silent bit rot into a repair.
//! - [`drain`]: the state machine that empties a host before it powers off.
//!
//! Every part is sans-IO: time is the caller's monotonic `now_ns`, and chunk bytes move through
//! [`ChunkStore`], which the shell implements over the chunk servers and tests over memory.

pub mod coordinator;
pub mod drain;
pub mod pacer;
pub mod priority;
pub mod scrubber;

pub use coordinator::{
    HostState, RepairConfig, RepairCoordinator, RepairReport, RepairStats, RepairStep,
    StripeRecord, TickReport, ViewChange,
};
pub use drain::{DrainAction, DrainCensus, DrainState, HostedReplica, NodeDrain};
pub use pacer::{Pace, PacerConfig, Ppm, RateSignal, RepairPacer};
pub use priority::{RepairPriority, RepairTier};
pub use scrubber::{ScrubStep, Scrubber};

use amphora_erasure::ErasureError;

use crate::membership::ViewId;
use crate::reshard::{GroupId, NodeId};

/// Where chunk bytes live: the chunk servers in production, memory in tests and simulation.
pub trait ChunkStore {
    /// Fills `out` with shard `shard` of stripe `stripe` as host `host` holds it.
    ///
    /// # Errors
    /// [`StoreError`] when the host can't be reached, holds no such shard, or holds one of another
    /// length than `out`.
    fn read(
        &mut self,
        host: NodeId,
        stripe: u64,
        shard: usize,
        out: &mut [u8],
    ) -> Result<(), StoreError>;

    /// Stores `bytes` as shard `shard` of stripe `stripe` on host `host`.
    ///
    /// # Errors
    /// [`StoreError`] when the host can't be reached.
    fn write(
        &mut self,
        host: NodeId,
        stripe: u64,
        shard: usize,
        bytes: &[u8],
    ) -> Result<(), StoreError>;

    /// Deletes host `host`'s copy of shard `shard` of stripe `stripe`.
    ///
    /// # Errors
    /// [`StoreError`] when the host can't be reached or holds no such shard.
    fn remove(&mut self, host: NodeId, stripe: u64, shard: usize) -> Result<(), StoreError>;
}

/// Why a [`ChunkStore`] refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("host {host:?} is unreachable")]
    Unreachable { host: NodeId },
    #[error("host {host:?} holds no shard {shard} of stripe {stripe}")]
    Missing {
        host: NodeId,
        stripe: u64,
        shard: usize,
    },
    #[error(
        "host {host:?} holds {actual} bytes of shard {shard} of stripe {stripe}, not {expected}"
    )]
    LengthMismatch {
        host: NodeId,
        stripe: u64,
        shard: usize,
        expected: usize,
        actual: usize,
    },
}

/// What is wrong with a stripe offered to the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StripeDefect {
    /// Its placement names `actual` hosts where its profile has `expected` shards.
    PlacementLength { expected: usize, actual: usize },
    /// It carries `actual` digests where its profile has `expected` shards.
    DigestCount { expected: usize, actual: usize },
    /// Its shards are zero bytes long.
    EmptyShards,
}

/// Why repair refused an operation. A refusal leaves the coordinator's state as it was, but for
/// what a failed repair learned: shards found damaged are quarantined, hosts whose writes failed
/// are marked, and a stripe that can't be repaired now is parked.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RepairError {
    #[error("{field} must be nonzero")]
    ZeroConfig { field: &'static str },
    #[error("{field} is {value}, above its bound {bound}")]
    ConfigAboveBound {
        field: &'static str,
        value: u64,
        bound: u64,
    },
    #[error("{what} overflowed")]
    Overflow { what: &'static str },
    #[error("clock went back from {last_ns} ns to {now_ns} ns")]
    ClockRegressed { last_ns: u64, now_ns: u64 },
    #[error("view {offered:?} is not newer than the installed {current:?}")]
    StaleView { current: ViewId, offered: ViewId },
    #[error("host {host:?} is not registered")]
    UnknownHost { host: NodeId },
    #[error("host {host:?} is already registered")]
    DuplicateHost { host: NodeId },
    #[error("stripe {stripe} is not tracked")]
    UnknownStripe { stripe: u64 },
    #[error("stripe {stripe} is already tracked")]
    DuplicateStripe { stripe: u64 },
    #[error("the coordinator already tracks its bound of {max} stripes")]
    StripeCapacity { max: usize },
    #[error(
        "stripe {stripe}'s shards are {shard_len} bytes, above the {max} bytes of repair scratch"
    )]
    ShardTooLarge {
        stripe: u64,
        shard_len: usize,
        max: usize,
    },
    #[error("stripe {stripe} is malformed: {defect:?}")]
    MalformedStripe { stripe: u64, defect: StripeDefect },
    #[error("stripe {stripe}: {source}")]
    Codec { stripe: u64, source: ErasureError },
    #[error("stripe {stripe} has {lost} shards gone and can't be rebuilt")]
    Unrecoverable { stripe: u64, lost: usize },
    #[error("no live host is fate-disjoint from the rest of stripe {stripe} for shard {shard}")]
    NoFateDisjointHost { stripe: u64, shard: usize },
    #[error("shard {shard} of stripe {stripe} rebuilt to bytes that miss its digest")]
    RebuildMismatch { stripe: u64, shard: usize },
    #[error("host {host:?} did not read back shard {shard} of stripe {stripe} as written")]
    WriteVerify {
        stripe: u64,
        shard: usize,
        host: NodeId,
    },
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("host {host:?} is not live, so it can't start draining")]
    NotLive { host: NodeId },
    #[error("host {host:?} is already draining")]
    AlreadyDraining { host: NodeId },
    #[error("host {host:?} is not draining")]
    NotDraining { host: NodeId },
    #[error("a drain in {state:?} can't {event}")]
    DrainTransition {
        state: DrainState,
        event: &'static str,
    },
    #[error("group {group:?} is not hosted by the draining node")]
    UnknownGroup { group: GroupId },
    #[error("group {group:?} is listed twice among the draining node's replicas")]
    DuplicateGroup { group: GroupId },
    #[error("group {group:?} has its only voter on the draining node; promote a replacement first")]
    SoleReplica { group: GroupId },
    #[error("the drained node still holds {census:?}")]
    DrainNotEmpty { census: DrainCensus },
}
