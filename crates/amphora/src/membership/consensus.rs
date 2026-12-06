//! Leaderless 1-RTT Fast-Paxos view-change consensus with classic Paxos fallback
//! (Lamport, "Fast Paxos", Distributed Computing 19(2):79-103, 2006, §3.2 Theorem 1;
//! Suresh, Malkhi et al., "Stable and Consistent Membership at Scale with Rapid",
//! USENIX ATC 2018, §4.2; `docs/design/DISTRIBUTED.md` §Item 15.3).
//!
//! Quorum bounds are derived strictly from the current view's member count `N`:
//! - Classic Paxos quorum: `Q_c(N) = floor(N / 2) + 1`.
//! - Fast Paxos quorum: `Q_f(N) = ceil(3N / 4)`, the tightest size satisfying
//!   `2 * Q_f(N) + Q_c(N) > 2N` for every `N >= 1`, guaranteeing that any classic recovery
//!   quorum observes at most one value that could have been decided on the fast path.

use std::collections::{BTreeMap, BTreeSet};

use crate::reshard::NodeId;

use super::{MembershipRefusal, Proposal, ViewId};

/// Strict majority classic Paxos quorum `floor(N / 2) + 1` (Lamport 2006, §3.2).
#[must_use]
pub fn classic_quorum(members: usize) -> usize {
    if members == 0 {
        return 0;
    }
    members.checked_div(2).unwrap_or(0).saturating_add(1)
}

/// Fast Paxos quorum `ceil(3N / 4)` (Lamport 2006, §3.2 Theorem 1): satisfies
/// `2 * Q_f(N) + Q_c(N) > 2N` for all `N >= 1`.
#[must_use]
pub fn fast_quorum(members: usize) -> usize {
    if members == 0 {
        return 0;
    }
    let n = u128::try_from(members).unwrap_or(u128::MAX);
    let q = n
        .saturating_mul(3)
        .saturating_add(3)
        .checked_div(4)
        .unwrap_or(0);
    usize::try_from(q).unwrap_or(usize::MAX)
}

/// Totally ordered Paxos ballot. Round `0` (`Ballot::FAST`) is the leaderless fast-path ballot;
/// rounds `>= 1` are classic coordinator ballots uniquely owned by `proposer`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct Ballot {
    pub round: u64,
    pub proposer: NodeId,
}

impl Ballot {
    /// The unique leaderless fast-path ballot (Lamport 2006, §3).
    pub const FAST: Self = Self {
        round: 0,
        proposer: NodeId(0),
    };

    /// Whether this ballot is the fast-path round `0` ballot.
    #[must_use]
    pub const fn is_fast(self) -> bool {
        self.round == 0
    }
}

/// Consensus messages exchanged for a single view-change epoch `ViewId(v) -> ViewId(v + 1)`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConsensusMessage {
    /// 1-RTT leaderless fast-path vote in `Ballot::FAST`.
    FastVote {
        view_id: ViewId,
        voter: NodeId,
        proposal: Proposal,
    },
    /// Classic Paxos Phase 1a prepare for a unique fallback ballot (`ballot.round >= 1`).
    Prepare { view_id: ViewId, ballot: Ballot },
    /// Classic Paxos Phase 1b promise carrying the acceptor's highest accepted `(ballot, proposal)`.
    Promise {
        view_id: ViewId,
        ballot: Ballot,
        voter: NodeId,
        accepted: Option<(Ballot, Proposal)>,
    },
    /// Acceptor rejection notifying the proposer of a higher promised ballot.
    Nack {
        view_id: ViewId,
        rejected_ballot: Ballot,
        promised_ballot: Ballot,
        voter: NodeId,
    },
    /// Classic Paxos Phase 2a accept request.
    Accept {
        view_id: ViewId,
        ballot: Ballot,
        proposal: Proposal,
    },
    /// Classic Paxos Phase 2b acceptance reply.
    Accepted {
        view_id: ViewId,
        ballot: Ballot,
        voter: NodeId,
        proposal: Proposal,
    },
    /// Broadcast once a fast or classic quorum decides `proposal` for `next_view_id`.
    Decided {
        view_id: ViewId,
        next_view_id: ViewId,
        proposal: Proposal,
    },
}

impl ConsensusMessage {
    /// Epoch `ViewId` this consensus message belongs to.
    #[must_use]
    pub const fn view_id(&self) -> ViewId {
        match self {
            Self::FastVote { view_id, .. }
            | Self::Prepare { view_id, .. }
            | Self::Promise { view_id, .. }
            | Self::Nack { view_id, .. }
            | Self::Accept { view_id, .. }
            | Self::Accepted { view_id, .. }
            | Self::Decided { view_id, .. } => *view_id,
        }
    }

    /// Member that authored this consensus message (when carried in the message itself).
    #[must_use]
    pub const fn sender(&self) -> Option<NodeId> {
        match self {
            Self::FastVote { voter, .. }
            | Self::Promise { voter, .. }
            | Self::Nack { voter, .. }
            | Self::Accepted { voter, .. } => Some(*voter),
            Self::Prepare { ballot, .. } | Self::Accept { ballot, .. } => Some(ballot.proposer),
            Self::Decided { .. } => None,
        }
    }
}

/// Outbound routing instruction emitted by [`ViewConsensus`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsensusOutbound {
    /// Broadcast to every peer in the current view.
    Broadcast(ConsensusMessage),
    /// Direct reply to one specific peer.
    Send {
        to: NodeId,
        message: ConsensusMessage,
    },
}

/// Result of processing one consensus event or message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsensusStep {
    pub outbound: Vec<ConsensusOutbound>,
    pub decided: Option<Proposal>,
    /// True once remaining fast votes cannot bring any proposal to `Q_f(N)`, signaling that
    /// classic Paxos fallback should be initiated.
    pub fast_conflict: bool,
    /// Set when a classic prepare/accept received a `Nack` carrying a higher promised ballot.
    pub nacked_by: Option<Ballot>,
}

impl ConsensusStep {
    #[must_use]
    fn idle() -> Self {
        Self {
            outbound: Vec::new(),
            decided: None,
            fast_conflict: false,
            nacked_by: None,
        }
    }
}

/// Interned proposal index inside one epoch's [`ViewConsensus`], eliminating `O(N)` `Proposal`
/// cloning when tallying votes across 500–2,000 peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ProposalId(usize);

#[derive(Debug, Clone)]
struct ProposalSlot {
    proposal: Proposal,
    fast_votes: usize,
}

#[derive(Debug, Clone, Copy)]
struct AcceptorState {
    promised: Ballot,
    accepted: Option<(Ballot, ProposalId)>,
}

/// Proposal stage [`ViewConsensus`] is awaiting from the cut detector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingProposal {
    Fast,
    ClassicFallback,
}

/// Explicit state machine phase for one view-change consensus epoch.
#[derive(Debug, Clone)]
enum Phase {
    Fast {
        local_voted: bool,
    },
    FastConflicted,
    Preparing {
        ballot: Ballot,
        preferred: ProposalId,
        promises: BTreeMap<NodeId, Option<(Ballot, ProposalId)>>,
    },
    Accepting {
        ballot: Ballot,
        proposal: ProposalId,
        accepted_by: BTreeSet<NodeId>,
    },
    Decided {
        proposal: ProposalId,
    },
}

/// Sans-IO Fast-Paxos + classic Paxos fallback engine for a single view transition.
#[derive(Debug, Clone)]
pub struct ViewConsensus {
    view_id: ViewId,
    local_node: NodeId,
    member_count: usize,
    max_proposals: usize,
    proposals: Vec<ProposalSlot>,
    fast_votes: BTreeMap<NodeId, ProposalId>,
    acceptor: AcceptorState,
    phase: Phase,
    highest_seen_round: u64,
}

impl ViewConsensus {
    /// Creates a new consensus instance for `view_id` over `member_count` voters.
    #[must_use]
    pub fn new(view_id: ViewId, local_node: NodeId, member_count: usize) -> Self {
        // Each voter can introduce at most one fast proposal and one classic proposal per epoch.
        let max_proposals = member_count.saturating_mul(2).max(1);
        Self {
            view_id,
            local_node,
            member_count,
            max_proposals,
            proposals: Vec::new(),
            fast_votes: BTreeMap::new(),
            acceptor: AcceptorState {
                promised: Ballot::FAST,
                accepted: None,
            },
            phase: Phase::Fast { local_voted: false },
            highest_seen_round: 0,
        }
    }

    /// Whether this epoch has reached a linearizable decision.
    #[must_use]
    pub fn is_decided(&self) -> bool {
        matches!(self.phase, Phase::Decided { .. })
    }

    /// Decided proposal if consensus has completed for this epoch.
    #[must_use]
    pub fn decided_proposal(&self) -> Option<&Proposal> {
        match self.phase {
            Phase::Decided { proposal } => self.proposal_by_id(proposal),
            Phase::Fast { .. }
            | Phase::FastConflicted
            | Phase::Preparing { .. }
            | Phase::Accepting { .. } => None,
        }
    }

    /// Whether this node has already moved past waiting to cast its local fast-path vote.
    #[must_use]
    pub fn has_fast_voted(&self) -> bool {
        match self.phase {
            Phase::Fast { local_voted } => local_voted,
            Phase::FastConflicted
            | Phase::Preparing { .. }
            | Phase::Accepting { .. }
            | Phase::Decided { .. } => true,
        }
    }

    /// Which proposal stage, if any, this epoch still needs from the cut detector.
    #[must_use]
    pub(crate) const fn pending_proposal(&self) -> Option<PendingProposal> {
        match self.phase {
            Phase::Fast { local_voted: false } => Some(PendingProposal::Fast),
            Phase::FastConflicted => Some(PendingProposal::ClassicFallback),
            Phase::Fast { local_voted: true }
            | Phase::Preparing { .. }
            | Phase::Accepting { .. }
            | Phase::Decided { .. } => None,
        }
    }

    /// Casts this node's 1-RTT leaderless `FastVote` for `proposal` if still on the fast path
    /// and no higher classic ballot has been promised.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::CapacityExceeded`] or [`MembershipRefusal::ViewIdExhausted`].
    pub fn propose_fast(&mut self, proposal: Proposal) -> Result<ConsensusStep, MembershipRefusal> {
        if !matches!(self.phase, Phase::Fast { local_voted: false })
            || self.acceptor.promised != Ballot::FAST
            || self.fast_votes.contains_key(&self.local_node)
        {
            return Ok(ConsensusStep::idle());
        }
        let pid = self.intern_proposal(proposal.clone())?;
        self.acceptor.accepted = Some((Ballot::FAST, pid));
        self.phase = Phase::Fast { local_voted: true };

        let mut step = ConsensusStep::idle();
        step.outbound
            .push(ConsensusOutbound::Broadcast(ConsensusMessage::FastVote {
                view_id: self.view_id,
                voter: self.local_node,
                proposal,
            }));
        self.tally_fast_vote(self.local_node, pid, &mut step)?;
        Ok(step)
    }

    /// Initiates classic Paxos fallback at the next unused round above `highest_seen_round`.
    /// Safe to invoke after a fast-path conflict or when a `RoundBudget` consensus wait expires.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::BallotExhausted`], [`MembershipRefusal::CapacityExceeded`],
    /// or [`MembershipRefusal::ViewIdExhausted`].
    pub fn start_fallback(
        &mut self,
        preferred: Proposal,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        if self.is_decided() {
            return Ok(ConsensusStep::idle());
        }
        let next_round = self
            .highest_seen_round
            .checked_add(1)
            .ok_or(MembershipRefusal::BallotExhausted)?;
        let ballot = Ballot {
            round: next_round,
            proposer: self.local_node,
        };
        self.highest_seen_round = next_round;
        let pref_pid = self.intern_proposal(preferred)?;

        // Self-promise so the coordinator counts itself in the classic quorum immediately.
        self.acceptor.promised = ballot;
        let mut promises = BTreeMap::new();
        promises.insert(self.local_node, self.acceptor.accepted);

        if promises.len() >= classic_quorum(self.member_count) {
            return self.enter_accept_phase(ballot, pref_pid, &promises);
        }

        self.phase = Phase::Preparing {
            ballot,
            preferred: pref_pid,
            promises,
        };
        let mut step = ConsensusStep::idle();
        step.outbound
            .push(ConsensusOutbound::Broadcast(ConsensusMessage::Prepare {
                view_id: self.view_id,
                ballot,
            }));
        Ok(step)
    }

    /// Processes an inbound [`ConsensusMessage`] delivered from `from`.
    ///
    /// # Errors
    /// Refuses stale/future views, unknown voters, fast-round classic messages, or equivocation.
    pub fn on_message(
        &mut self,
        from: NodeId,
        msg: ConsensusMessage,
        is_member: impl Fn(NodeId) -> bool,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        let received_view = msg.view_id();
        if received_view < self.view_id {
            return Err(MembershipRefusal::StaleView {
                current: self.view_id,
                received: received_view,
            });
        }
        if received_view > self.view_id {
            return Err(MembershipRefusal::FutureView {
                current: self.view_id,
                received: received_view,
            });
        }
        if !is_member(from) {
            return Err(MembershipRefusal::UnknownMember { node_id: from });
        }
        match &msg {
            ConsensusMessage::Prepare { ballot, .. } | ConsensusMessage::Accept { ballot, .. }
                if ballot.is_fast() =>
            {
                return Err(MembershipRefusal::InvalidBallot { ballot: *ballot });
            }
            _ => {}
        }
        let sender = msg.sender().unwrap_or(from);
        if !is_member(sender) {
            return Err(MembershipRefusal::UnknownMember { node_id: sender });
        }

        match msg {
            ConsensusMessage::FastVote {
                voter, proposal, ..
            } => self.on_fast_vote(voter, proposal),
            ConsensusMessage::Prepare { ballot, .. } => self.on_prepare(ballot),
            ConsensusMessage::Promise {
                ballot,
                voter,
                accepted,
                ..
            } => self.on_promise(ballot, voter, accepted),
            ConsensusMessage::Nack {
                promised_ballot, ..
            } => Ok(self.on_nack(promised_ballot)),
            ConsensusMessage::Accept {
                ballot, proposal, ..
            } => self.on_accept(ballot, proposal),
            ConsensusMessage::Accepted {
                ballot,
                voter,
                proposal,
                ..
            } => self.on_accepted(ballot, voter, proposal),
            ConsensusMessage::Decided {
                next_view_id,
                proposal,
                ..
            } => self.on_decided(from, next_view_id, proposal),
        }
    }

    fn on_fast_vote(
        &mut self,
        voter: NodeId,
        proposal: Proposal,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        if self.is_decided() {
            return Ok(ConsensusStep::idle());
        }
        let pid = self.intern_proposal(proposal)?;
        let mut step = ConsensusStep::idle();
        self.tally_fast_vote(voter, pid, &mut step)?;
        Ok(step)
    }

    fn tally_fast_vote(
        &mut self,
        voter: NodeId,
        pid: ProposalId,
        step: &mut ConsensusStep,
    ) -> Result<(), MembershipRefusal> {
        if let Some(&existing) = self.fast_votes.get(&voter) {
            if existing == pid {
                return Ok(());
            }
            return Err(MembershipRefusal::Equivocation {
                voter,
                view_id: self.view_id,
            });
        }
        self.fast_votes.insert(voter, pid);
        if voter == self.local_node
            && let Phase::Fast { local_voted } = &mut self.phase
        {
            *local_voted = true;
            if self.acceptor.promised == Ballot::FAST && self.acceptor.accepted.is_none() {
                self.acceptor.accepted = Some((Ballot::FAST, pid));
            }
        }
        let new_count = if let Some(slot) = self.proposals.get_mut(pid.0) {
            slot.fast_votes = slot.fast_votes.saturating_add(1);
            slot.fast_votes
        } else {
            0
        };

        let fq = fast_quorum(self.member_count);
        if new_count >= fq {
            return self.finish_decision(pid, true, step);
        }

        if matches!(self.phase, Phase::Fast { .. }) {
            let max_votes = self
                .proposals
                .iter()
                .map(|slot| slot.fast_votes)
                .max()
                .unwrap_or(0);
            let remaining = self.member_count.saturating_sub(self.fast_votes.len());
            if max_votes.saturating_add(remaining) < fq {
                self.phase = Phase::FastConflicted;
                step.fast_conflict = true;
            }
        }
        Ok(())
    }

    fn on_nack(&mut self, promised_ballot: Ballot) -> ConsensusStep {
        self.highest_seen_round = self.highest_seen_round.max(promised_ballot.round);
        let active_ballot = match self.phase {
            Phase::Preparing { ballot, .. } | Phase::Accepting { ballot, .. } => Some(ballot),
            Phase::Fast { .. } | Phase::FastConflicted | Phase::Decided { .. } => None,
        };
        let mut step = ConsensusStep::idle();
        if let Some(current) = active_ballot
            && promised_ballot > current
        {
            step.nacked_by = Some(promised_ballot);
        }
        step
    }

    fn on_prepare(&mut self, ballot: Ballot) -> Result<ConsensusStep, MembershipRefusal> {
        if ballot.is_fast() {
            return Err(MembershipRefusal::InvalidBallot { ballot });
        }
        self.highest_seen_round = self.highest_seen_round.max(ballot.round);
        let mut step = ConsensusStep::idle();
        if ballot > self.acceptor.promised {
            self.acceptor.promised = ballot;
            let accepted = self
                .acceptor
                .accepted
                .and_then(|(b, pid)| self.proposal_by_id(pid).cloned().map(|p| (b, p)));
            step.outbound.push(ConsensusOutbound::Send {
                to: ballot.proposer,
                message: ConsensusMessage::Promise {
                    view_id: self.view_id,
                    ballot,
                    voter: self.local_node,
                    accepted,
                },
            });
        } else {
            step.outbound.push(ConsensusOutbound::Send {
                to: ballot.proposer,
                message: ConsensusMessage::Nack {
                    view_id: self.view_id,
                    rejected_ballot: ballot,
                    promised_ballot: self.acceptor.promised,
                    voter: self.local_node,
                },
            });
        }
        Ok(step)
    }

    fn on_promise(
        &mut self,
        ballot: Ballot,
        voter: NodeId,
        accepted: Option<(Ballot, Proposal)>,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        if self.is_decided() {
            return Ok(ConsensusStep::idle());
        }
        let interned = match accepted {
            Some((acc_ballot, proposal)) => {
                let pid = self.intern_proposal(proposal)?;
                Some((acc_ballot, pid))
            }
            None => None,
        };
        let ready = match &mut self.phase {
            Phase::Preparing {
                ballot: active_ballot,
                preferred,
                promises,
            } if *active_ballot == ballot => {
                promises.entry(voter).or_insert(interned);
                if promises.len() >= classic_quorum(self.member_count) {
                    Some((*active_ballot, *preferred, promises.clone()))
                } else {
                    None
                }
            }
            Phase::Fast { .. }
            | Phase::FastConflicted
            | Phase::Preparing { .. }
            | Phase::Accepting { .. }
            | Phase::Decided { .. } => None,
        };
        if let Some((active_ballot, preferred, promises)) = ready {
            return self.enter_accept_phase(active_ballot, preferred, &promises);
        }
        Ok(ConsensusStep::idle())
    }

    /// Lamport 2006 Fast Paxos §3.2 Phase 1b value-selection rule:
    /// 1. If the highest accepted ballot in `promises` is a classic ballot (`round >= 1`), its
    ///    value is unique and MUST be chosen.
    /// 2. If the highest accepted ballot is `Ballot::FAST`, any value that could have been
    ///    decided by a fast quorum appears at least `Q_f(N) + |promises| - N` times in
    ///    `promises`. Since `2 * Q_f(N) + |promises| > 2N`, at most one such value exists and
    ///    MUST be chosen. Otherwise any value is safe (we deterministically pick the modal
    ///    fast-ballot value or `preferred`).
    fn enter_accept_phase(
        &mut self,
        ballot: Ballot,
        preferred: ProposalId,
        promises: &BTreeMap<NodeId, Option<(Ballot, ProposalId)>>,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        let chosen = self.select_safe_value(preferred, promises);
        let Some(chosen_proposal) = self.proposal_by_id(chosen).cloned() else {
            return Err(MembershipRefusal::EmptyProposal);
        };

        let mut accepted_by = BTreeSet::new();
        let mut step = ConsensusStep::idle();
        step.outbound
            .push(ConsensusOutbound::Broadcast(ConsensusMessage::Accept {
                view_id: self.view_id,
                ballot,
                proposal: chosen_proposal.clone(),
            }));

        if ballot >= self.acceptor.promised {
            self.acceptor.promised = ballot;
            self.acceptor.accepted = Some((ballot, chosen));
            accepted_by.insert(self.local_node);
        }

        if accepted_by.len() >= classic_quorum(self.member_count) {
            self.finish_decision(chosen, true, &mut step)?;
            return Ok(step);
        }

        self.phase = Phase::Accepting {
            ballot,
            proposal: chosen,
            accepted_by,
        };
        Ok(step)
    }

    fn select_safe_value(
        &self,
        preferred: ProposalId,
        promises: &BTreeMap<NodeId, Option<(Ballot, ProposalId)>>,
    ) -> ProposalId {
        let Some(max_ballot) = promises.values().flatten().map(|(b, _)| *b).max() else {
            return preferred;
        };
        if !max_ballot.is_fast() {
            return promises
                .values()
                .flatten()
                .find(|(b, _)| *b == max_ballot)
                .map_or(preferred, |(_, pid)| *pid);
        }

        let mut counts: BTreeMap<ProposalId, usize> = BTreeMap::new();
        for (b, pid) in promises.values().flatten() {
            if b.is_fast() {
                let entry = counts.entry(*pid).or_insert(0);
                *entry = entry.saturating_add(1);
            }
        }
        let fq = fast_quorum(self.member_count);
        let threshold = fq
            .saturating_add(promises.len())
            .saturating_sub(self.member_count)
            .max(1);
        if let Some((&unique_pid, _)) = counts.iter().find(|&(_, &count)| count >= threshold) {
            return unique_pid;
        }
        counts
            .into_iter()
            .max_by(|(pid_a, count_a), (pid_b, count_b)| {
                count_a.cmp(count_b).then_with(|| {
                    let prop_a = self.proposal_by_id(*pid_a);
                    let prop_b = self.proposal_by_id(*pid_b);
                    prop_b.cmp(&prop_a)
                })
            })
            .map_or(preferred, |(pid, _)| pid)
    }

    fn on_accept(
        &mut self,
        ballot: Ballot,
        proposal: Proposal,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        if ballot.is_fast() {
            return Err(MembershipRefusal::InvalidBallot { ballot });
        }
        self.highest_seen_round = self.highest_seen_round.max(ballot.round);
        let mut step = ConsensusStep::idle();
        if ballot >= self.acceptor.promised {
            let pid = self.intern_proposal(proposal.clone())?;
            self.acceptor.promised = ballot;
            self.acceptor.accepted = Some((ballot, pid));
            step.outbound.push(ConsensusOutbound::Send {
                to: ballot.proposer,
                message: ConsensusMessage::Accepted {
                    view_id: self.view_id,
                    ballot,
                    voter: self.local_node,
                    proposal,
                },
            });
        } else {
            step.outbound.push(ConsensusOutbound::Send {
                to: ballot.proposer,
                message: ConsensusMessage::Nack {
                    view_id: self.view_id,
                    rejected_ballot: ballot,
                    promised_ballot: self.acceptor.promised,
                    voter: self.local_node,
                },
            });
        }
        Ok(step)
    }

    fn on_accepted(
        &mut self,
        ballot: Ballot,
        voter: NodeId,
        proposal: Proposal,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        if self.is_decided() {
            return Ok(ConsensusStep::idle());
        }
        let pid = self.intern_proposal(proposal)?;
        let decided_pid = match &mut self.phase {
            Phase::Accepting {
                ballot: active_ballot,
                proposal: active_pid,
                accepted_by,
            } if *active_ballot == ballot && *active_pid == pid => {
                accepted_by.insert(voter);
                if accepted_by.len() >= classic_quorum(self.member_count) {
                    Some(*active_pid)
                } else {
                    None
                }
            }
            Phase::Fast { .. }
            | Phase::FastConflicted
            | Phase::Preparing { .. }
            | Phase::Accepting { .. }
            | Phase::Decided { .. } => None,
        };
        let mut step = ConsensusStep::idle();
        if let Some(chosen) = decided_pid {
            self.finish_decision(chosen, true, &mut step)?;
        }
        Ok(step)
    }

    fn on_decided(
        &mut self,
        from: NodeId,
        next_view_id: ViewId,
        proposal: Proposal,
    ) -> Result<ConsensusStep, MembershipRefusal> {
        let expected_next = self.view_id.next()?;
        if next_view_id != expected_next {
            return Err(MembershipRefusal::StaleView {
                current: expected_next,
                received: next_view_id,
            });
        }
        if let Phase::Decided { proposal: existing } = self.phase {
            if self.proposal_by_id(existing) == Some(&proposal) {
                return Ok(ConsensusStep::idle());
            }
            return Err(MembershipRefusal::Equivocation {
                voter: from,
                view_id: self.view_id,
            });
        }
        let pid = self.intern_proposal(proposal)?;
        let mut step = ConsensusStep::idle();
        self.finish_decision(pid, false, &mut step)?;
        Ok(step)
    }

    fn finish_decision(
        &mut self,
        pid: ProposalId,
        broadcast_decided: bool,
        step: &mut ConsensusStep,
    ) -> Result<(), MembershipRefusal> {
        let next_view_id = self.view_id.next()?;
        let Some(proposal) = self.proposal_by_id(pid).cloned() else {
            return Err(MembershipRefusal::EmptyProposal);
        };
        self.phase = Phase::Decided { proposal: pid };
        if broadcast_decided {
            step.outbound
                .push(ConsensusOutbound::Broadcast(ConsensusMessage::Decided {
                    view_id: self.view_id,
                    next_view_id,
                    proposal: proposal.clone(),
                }));
        }
        step.decided = Some(proposal);
        Ok(())
    }

    fn intern_proposal(&mut self, proposal: Proposal) -> Result<ProposalId, MembershipRefusal> {
        if let Some((idx, _)) = self
            .proposals
            .iter()
            .enumerate()
            .find(|(_, slot)| slot.proposal == proposal)
        {
            return Ok(ProposalId(idx));
        }
        if self.proposals.len() >= self.max_proposals {
            return Err(MembershipRefusal::CapacityExceeded {
                limit: self.max_proposals,
            });
        }
        let idx = self.proposals.len();
        self.proposals.push(ProposalSlot {
            proposal,
            fast_votes: 0,
        });
        Ok(ProposalId(idx))
    }

    fn proposal_by_id(&self, id: ProposalId) -> Option<&Proposal> {
        self.proposals.get(id.0).map(|slot| &slot.proposal)
    }
}
