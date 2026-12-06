//! Graceful node drain (DISTRIBUTED.md item 15.4, "Graceful Zero-Impact Node Drain"): leadership
//! moves off first, then each Raft replica is replaced and each chunk moved (the coordinator's
//! Tier 2 work), and the host is safe to power off only once an independent census finds nothing
//! left on it.
//!
//! ```text
//! Active -> Draining -> LeadershipTransferred -> Replicating -> VerifiedEmpty -> SafeToPowerOff
//!                                    \              ^  |
//!                                     +-> BlockedByQuorumGuard   (any non-final state) -> Aborted
//! ```
//!
//! A census that finds anything left sends `VerifiedEmpty` back to `Replicating`: power-off takes
//! two empty censuses in a row.
//!
//! A replica leaves its group only as [`QuorumGuard::check_shrink`] allows: removing it without a
//! promoted replacement from a group of 3 or 5 would leave an even quorum (2 or 4), which loses
//! fault tolerance, so the drain blocks until the replacement joins in the same joint change.

use std::collections::{BTreeMap, BTreeSet};

use hyper_durable::{QuorumGuard, ShrinkDecision};

use super::RepairError;
use crate::reshard::{GroupId, NodeId};

/// Where a drain is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DrainState {
    Active,
    /// Leadership is moving off the host.
    Draining,
    /// The host leads no group; replicas wait for replacements.
    LeadershipTransferred,
    /// Replicas are being replaced and chunks moved.
    Replicating,
    /// A replica removal was refused by the quorum guard; a promoted replacement unblocks it.
    BlockedByQuorumGuard,
    /// The drain's own books and a census agree the host is empty; a second census confirms it.
    VerifiedEmpty,
    SafeToPowerOff,
    Aborted,
}

/// A Raft replica the draining host holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostedReplica {
    pub group: GroupId,
    /// The group's voters, this host's included.
    pub voters: usize,
    pub leader: bool,
}

/// What the shell does for the drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainAction {
    TransferLeadership {
        group: GroupId,
    },
    /// Add a Fate-disjoint learner, promote it, and remove this host in the same joint change.
    ReplaceReplica {
        group: GroupId,
    },
    PowerOff,
}

/// What an authoritative scan finds still on the host: leaderships from the Raft groups, replicas
/// from their configurations, chunks from the repair coordinator's placements
/// ([`super::RepairCoordinator::chunks_on`]), and stripes sharing a fate
/// ([`super::RepairCoordinator::fate_violations`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DrainCensus {
    pub live_leaders: usize,
    pub live_replicas: usize,
    pub sole_or_unreplaced_chunks: usize,
    pub fate_violations: usize,
}

impl DrainCensus {
    #[must_use]
    pub fn is_empty(self) -> bool {
        self == Self::default()
    }
}

/// The drain of one host.
#[derive(Debug, Clone)]
pub struct NodeDrain {
    node: NodeId,
    state: DrainState,
    leaders: BTreeSet<GroupId>,
    /// Groups still holding a replica here, with their voter counts.
    replicas: BTreeMap<GroupId, usize>,
    blocked: BTreeSet<GroupId>,
}

impl NodeDrain {
    #[must_use]
    pub fn new(node: NodeId) -> Self {
        Self {
            node,
            state: DrainState::Active,
            leaders: BTreeSet::new(),
            replicas: BTreeMap::new(),
            blocked: BTreeSet::new(),
        }
    }

    #[must_use]
    pub fn node(&self) -> NodeId {
        self.node
    }

    #[must_use]
    pub fn state(&self) -> DrainState {
        self.state
    }

    /// Replicas not yet removed from their groups.
    #[must_use]
    pub fn remaining_replicas(&self) -> usize {
        self.replicas.len()
    }

    /// Starts the drain over `replicas`: leadership transfers first.
    ///
    /// # Errors
    /// [`RepairError::DrainTransition`] unless `Active`; [`RepairError::ZeroConfig`] for a replica
    /// of a group with no voters; [`RepairError::DuplicateGroup`] for a group listed twice.
    pub fn begin(&mut self, replicas: &[HostedReplica]) -> Result<Vec<DrainAction>, RepairError> {
        self.require_state(&[DrainState::Active], "begin")?;
        let mut books = BTreeMap::new();
        for replica in replicas {
            if replica.voters == 0 {
                return Err(RepairError::ZeroConfig {
                    field: "HostedReplica::voters",
                });
            }
            if books.insert(replica.group, replica.voters).is_some() {
                return Err(RepairError::DuplicateGroup {
                    group: replica.group,
                });
            }
        }
        self.leaders = replicas
            .iter()
            .filter(|replica| replica.leader)
            .map(|replica| replica.group)
            .collect();
        self.replicas = books;
        self.state = DrainState::Draining;
        if self.leaders.is_empty() {
            return Ok(self.leadership_done());
        }
        Ok(self
            .leaders
            .iter()
            .map(|group| DrainAction::TransferLeadership { group: *group })
            .collect())
    }

    /// Group `group`'s leadership left the host; once none is left, replicas are replaced.
    ///
    /// # Errors
    /// [`RepairError::DrainTransition`] unless `Draining`; [`RepairError::UnknownGroup`] for a
    /// group the host does not lead.
    pub fn leadership_transferred(
        &mut self,
        group: GroupId,
    ) -> Result<Vec<DrainAction>, RepairError> {
        self.require_state(&[DrainState::Draining], "transfer leadership")?;
        if !self.leaders.remove(&group) {
            return Err(RepairError::UnknownGroup { group });
        }
        if self.leaders.is_empty() {
            return Ok(self.leadership_done());
        }
        Ok(Vec::new())
    }

    /// Removes the host's replica of `group`, as `guard` allows: a replacement promoted in the
    /// same joint change keeps the voter count; without one the group shrinks by one, which the
    /// guard refuses where it lands on an even quorum, and which is never allowed for a group
    /// whose only voter is here.
    ///
    /// # Errors
    /// [`RepairError::DrainTransition`] before leadership is off or after the drain ends;
    /// [`RepairError::UnknownGroup`]; [`RepairError::SoleReplica`].
    pub fn remove_replica(
        &mut self,
        guard: &QuorumGuard,
        group: GroupId,
        replacement_promoted: bool,
    ) -> Result<ShrinkDecision, RepairError> {
        self.require_state(
            &[
                DrainState::LeadershipTransferred,
                DrainState::Replicating,
                DrainState::BlockedByQuorumGuard,
            ],
            "remove a replica",
        )?;
        let voters = *self
            .replicas
            .get(&group)
            .ok_or(RepairError::UnknownGroup { group })?;
        let after = if replacement_promoted {
            voters
        } else {
            voters
                .checked_sub(1)
                .ok_or(RepairError::SoleReplica { group })?
        };
        if after == 0 {
            return Err(RepairError::SoleReplica { group });
        }
        let decision = guard.check_shrink(voters, after, false);
        match decision {
            ShrinkDecision::Allow => {
                self.replicas.remove(&group);
                self.blocked.remove(&group);
            }
            ShrinkDecision::EvenQuorumCliff { .. } => {
                self.blocked.insert(group);
            }
        }
        self.state = if self.blocked.is_empty() {
            DrainState::Replicating
        } else {
            DrainState::BlockedByQuorumGuard
        };
        Ok(decision)
    }

    /// Checks `census`, taken from the authoritative sources, against the drain's own books:
    /// the first empty census reaches `VerifiedEmpty`, a second consecutive one `SafeToPowerOff`.
    ///
    /// # Errors
    /// [`RepairError::DrainNotEmpty`] while the books or the census show anything left: a drain
    /// in `VerifiedEmpty` goes back to `Replicating`, so power-off waits for two empty censuses
    /// in a row, and any other state is kept; [`RepairError::DrainTransition`] before
    /// replication or after the end.
    pub fn verify(&mut self, census: DrainCensus) -> Result<Vec<DrainAction>, RepairError> {
        self.require_state(
            &[
                DrainState::LeadershipTransferred,
                DrainState::Replicating,
                DrainState::VerifiedEmpty,
            ],
            "verify",
        )?;
        let books = DrainCensus {
            live_leaders: self.leaders.len(),
            live_replicas: self.replicas.len(),
            ..DrainCensus::default()
        };
        if !books.is_empty() || !census.is_empty() {
            if self.state == DrainState::VerifiedEmpty {
                self.state = DrainState::Replicating;
            }
            return Err(RepairError::DrainNotEmpty {
                census: DrainCensus {
                    live_leaders: census.live_leaders.max(books.live_leaders),
                    live_replicas: census.live_replicas.max(books.live_replicas),
                    ..census
                },
            });
        }
        if self.state == DrainState::VerifiedEmpty {
            self.state = DrainState::SafeToPowerOff;
            return Ok(vec![DrainAction::PowerOff]);
        }
        self.state = DrainState::VerifiedEmpty;
        Ok(Vec::new())
    }

    /// Stops the drain; the host stays in service.
    ///
    /// # Errors
    /// [`RepairError::DrainTransition`] once safe to power off or already aborted.
    pub fn abort(&mut self) -> Result<(), RepairError> {
        if matches!(self.state, DrainState::SafeToPowerOff | DrainState::Aborted) {
            return Err(RepairError::DrainTransition {
                state: self.state,
                event: "abort",
            });
        }
        self.state = DrainState::Aborted;
        Ok(())
    }

    fn leadership_done(&mut self) -> Vec<DrainAction> {
        self.state = DrainState::LeadershipTransferred;
        self.replicas
            .keys()
            .map(|group| DrainAction::ReplaceReplica { group: *group })
            .collect()
    }

    fn require_state(
        &self,
        allowed: &[DrainState],
        event: &'static str,
    ) -> Result<(), RepairError> {
        if allowed.contains(&self.state) {
            Ok(())
        } else {
            Err(RepairError::DrainTransition {
                state: self.state,
                event,
            })
        }
    }
}
