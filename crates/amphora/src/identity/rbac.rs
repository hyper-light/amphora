//! Which role may perform which cluster operation (DISTRIBUTED.md, item 14.7: least privilege at
//! the mTLS layer, so a compromised gateway SVID can never vote in Raft or write chunk stripes).
//! The matrix is one exhaustive match with no wildcard: a new role or operation does not compile
//! until every pair is decided, and nothing is allowed by default.

use super::spiffe::{NodeRole, VerifiedSpiffePeer};

/// An operation one node asks of another, checked before any payload byte is parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClusterOp {
    /// Raft log replication into a Meta or log group.
    RaftAppendEntries,
    /// A Raft election vote (RequestVote or PreVote).
    RaftVote,
    /// Reading range descriptors and routing metadata.
    MetaRead,
    /// Proposing a change to Meta ranges (DDL, splits, manifests).
    MetaWrite,
    /// Submitting a transaction's read and write sets for conflict validation.
    ResolveConflicts,
    /// Reading closed log envelopes (a resolver's tail replay).
    LogRead,
    /// Reading erasure-coded chunk stripes.
    ChunkRead,
    /// Writing erasure-coded chunk stripes (archival or repair).
    ChunkWrite,
    /// Reading through the shared NVMe cache tier.
    CacheRead,
}

/// Why a verified peer was refused an operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthRefusal {
    #[error("role {role:?} may not perform {op:?}", role = peer.role())]
    RoleNotAuthorized {
        peer: VerifiedSpiffePeer,
        op: ClusterOp,
    },
}

/// Whether `role` may perform `op` (DISTRIBUTED.md 15.1's division of the roles): Raft voting and
/// replication only among log nodes; Meta writes from gateways (DDL) and log nodes; conflict
/// validation submitted by gateways; log reads by resolvers and log nodes; chunk reads by the
/// tiers that serve or repair them; chunk writes by log nodes (archival) and chunk nodes (repair);
/// cache reads by gateways and peer caches. `All` runs every role in one process.
const fn permits(role: NodeRole, op: ClusterOp) -> bool {
    use ClusterOp as Op;
    use NodeRole as Role;
    match (op, role) {
        (Op::RaftAppendEntries | Op::RaftVote, Role::All | Role::Log)
        | (
            Op::MetaRead,
            Role::All | Role::Gateway | Role::Resolver | Role::Log | Role::Cache | Role::Chunk,
        )
        | (Op::MetaWrite, Role::All | Role::Gateway | Role::Log)
        | (Op::ResolveConflicts, Role::All | Role::Gateway)
        | (Op::LogRead, Role::All | Role::Resolver | Role::Log)
        | (Op::ChunkRead, Role::All | Role::Log | Role::Cache | Role::Chunk)
        | (Op::ChunkWrite, Role::All | Role::Log | Role::Chunk)
        | (Op::CacheRead, Role::All | Role::Gateway | Role::Cache) => true,
        (
            Op::RaftAppendEntries | Op::RaftVote,
            Role::Gateway | Role::Resolver | Role::Cache | Role::Chunk,
        )
        | (Op::MetaWrite, Role::Resolver | Role::Cache | Role::Chunk)
        | (Op::ResolveConflicts, Role::Resolver | Role::Log | Role::Cache | Role::Chunk)
        | (Op::LogRead, Role::Gateway | Role::Cache | Role::Chunk)
        | (Op::ChunkRead, Role::Gateway | Role::Resolver)
        | (Op::ChunkWrite, Role::Gateway | Role::Resolver | Role::Cache)
        | (Op::CacheRead, Role::Resolver | Role::Log | Role::Chunk) => false,
    }
}

/// Allows `op` for `peer` or refuses it with the peer and operation named.
///
/// # Errors
/// [`AuthRefusal::RoleNotAuthorized`] when the peer's role may not perform `op`.
pub fn authorize(peer: &VerifiedSpiffePeer, op: ClusterOp) -> Result<(), AuthRefusal> {
    if permits(peer.role(), op) {
        Ok(())
    } else {
        Err(AuthRefusal::RoleNotAuthorized {
            peer: peer.clone(),
            op,
        })
    }
}
