//! Which role may perform which cluster operation (DISTRIBUTED.md, item 14.7: least privilege at
//! the mTLS layer, so a compromised gateway SVID can never vote in Raft or write chunk stripes, and
//! a peer of another cell never reaches this cell's Raft group, log, chunk writes or cache).
//! The matrices are exhaustive matches with no wildcard: a new role or operation does not compile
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
    /// Proposing a schema change (DDL) to Meta.
    MetaDdlWrite,
    /// Proposing a range split, merge or manifest to Meta.
    MetaControlWrite,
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
    #[error("a peer of cell {peer_cell} may not perform {op:?} in cell {local_cell_id}",
        peer_cell = peer.cell_id())]
    CrossCellNotAuthorized {
        peer: VerifiedSpiffePeer,
        local_cell_id: u32,
        op: ClusterOp,
    },
}

/// Whether `role` may perform `op` (DISTRIBUTED.md 15.1's division of the roles): Raft voting and
/// replication only among log nodes; DDL from gateways and log nodes, Meta control (splits,
/// merges, manifests) from log nodes only; conflict validation submitted by gateways; log reads by
/// resolvers and log nodes; chunk reads by the tiers that serve or repair them; chunk writes by
/// log nodes (archival) and chunk nodes (repair); cache reads by gateways and peer caches. `All`
/// runs every role in one process.
const fn permits(role: NodeRole, op: ClusterOp) -> bool {
    use ClusterOp as Op;
    use NodeRole as Role;
    match (op, role) {
        (Op::RaftAppendEntries | Op::RaftVote, Role::All | Role::Log)
        | (
            Op::MetaRead,
            Role::All | Role::Gateway | Role::Resolver | Role::Log | Role::Cache | Role::Chunk,
        )
        | (Op::MetaDdlWrite, Role::All | Role::Gateway | Role::Log)
        | (Op::MetaControlWrite, Role::All | Role::Log)
        | (Op::ResolveConflicts, Role::All | Role::Gateway)
        | (Op::LogRead, Role::All | Role::Resolver | Role::Log)
        | (Op::ChunkRead, Role::All | Role::Log | Role::Cache | Role::Chunk)
        | (Op::ChunkWrite, Role::All | Role::Log | Role::Chunk)
        | (Op::CacheRead, Role::All | Role::Gateway | Role::Cache) => true,
        (
            Op::RaftAppendEntries | Op::RaftVote,
            Role::Gateway | Role::Resolver | Role::Cache | Role::Chunk,
        )
        | (Op::MetaDdlWrite, Role::Resolver | Role::Cache | Role::Chunk)
        | (Op::MetaControlWrite, Role::Gateway | Role::Resolver | Role::Cache | Role::Chunk)
        | (Op::ResolveConflicts, Role::Resolver | Role::Log | Role::Cache | Role::Chunk)
        | (Op::LogRead, Role::Gateway | Role::Cache | Role::Chunk)
        | (Op::ChunkRead, Role::Gateway | Role::Resolver)
        | (Op::ChunkWrite, Role::Gateway | Role::Resolver | Role::Cache)
        | (Op::CacheRead, Role::Resolver | Role::Log | Role::Chunk) => false,
    }
}

/// Whether `op` is served only to peers of the serving node's own cell: a cell's Raft traffic and
/// log reads stay among its own log group, and its chunk writes and cache reads stay its own.
/// Meta, conflict validation and chunk reads span cells.
const fn cell_scoped(op: ClusterOp) -> bool {
    use ClusterOp as Op;
    match op {
        Op::RaftAppendEntries | Op::RaftVote | Op::LogRead | Op::ChunkWrite | Op::CacheRead => true,
        Op::MetaRead
        | Op::MetaDdlWrite
        | Op::MetaControlWrite
        | Op::ResolveConflicts
        | Op::ChunkRead => false,
    }
}

/// Allows `op` for `peer` by role alone or refuses it with the peer and operation named.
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

/// The check a node of cell `local_cell_id` makes before serving `op`: the peer's role must permit
/// it, and a cell-scoped operation must come from the same cell.
///
/// # Errors
/// [`AuthRefusal::RoleNotAuthorized`], or [`AuthRefusal::CrossCellNotAuthorized`] when a peer of
/// another cell asks for a cell-scoped operation.
pub fn authorize_in_cell(
    peer: &VerifiedSpiffePeer,
    local_cell_id: u32,
    op: ClusterOp,
) -> Result<(), AuthRefusal> {
    authorize(peer, op)?;
    if cell_scoped(op) && peer.cell_id() != local_cell_id {
        return Err(AuthRefusal::CrossCellNotAuthorized {
            peer: peer.clone(),
            local_cell_id,
            op,
        });
    }
    Ok(())
}
