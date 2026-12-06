//! Rapid expander-graph consistent cell membership (`docs/design/DISTRIBUTED.md` §Item 15.3;
//! Suresh, Malkhi, Gopalan, Ivanova & Zvi, *"Stable and Consistent Membership at Scale with
//! Rapid"*, USENIX ATC 2018).
//!
//! A pure sans-IO core with no clock, sockets, or background threads (`CLAUDE.md` §9):
//! - [`ring`]: constant-degree `K`-ring expander monitoring overlay (`O(K)` probes/node,
//!   `O(K log N)` incremental join/remove updates).
//! - [`cut`]: `{K, H, L}` multi-process cut detector with single-pass implicit reinforcement,
//!   Late Homework (`hyper_timing::ProgressWitness` / `DeadlineExtender`) protection, and
//!   `RoundBudget`-bounded unstable-cut deferral.
//! - [`consensus`]: 1-RTT leaderless Fast-Paxos (`Q_f = ceil(3N / 4)`) with Lamport 2006 classic
//!   Paxos fallback (`Q_c = floor(N / 2) + 1`), producing a single linearizable sequence of
//!   monotonic [`ViewId`]s with zero split views.
//! - [`liveness`]: integration seam bridging `hyper_liveness::{OwnProof, Change}` copyset signals
//!   directly into observer alerts while suppressing accusations during local durability stalls.

pub mod consensus;
pub mod cut;
pub mod liveness;
pub mod ring;

use std::collections::BTreeMap;

use hyper_liveness::{Change as LivenessChange, OwnProof};
use hyper_timing::RoundBudget;

use crate::reshard::NodeId;

use consensus::PendingProposal;
pub use consensus::{
    Ballot, ConsensusMessage, ConsensusOutbound, ConsensusStep, ViewConsensus, classic_quorum,
    fast_quorum,
};
pub use cut::{
    AlertKind, AlertRetraction, CutDecision, CutDetector, EdgeAlert, ProgressReport,
    SubjectCutState, classify_with_watermarks,
};
pub use liveness::{LivenessSignal, own_proof_stalled_at, translate_liveness_change};
pub use ring::ExpanderGraph;

/// Monotonic cell membership configuration epoch (`ViewId(1), ViewId(2), ...`).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct ViewId(pub u64);

impl ViewId {
    /// Returns the next monotonic view identifier or refuses on `u64::MAX` exhaustion.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::ViewIdExhausted`] if `self.0 == u64::MAX`.
    pub fn next(self) -> Result<Self, MembershipRefusal> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(MembershipRefusal::ViewIdExhausted { current: self })
    }
}

/// Strictly monotonic per-node membership incarnation, incremented whenever an evicted node
/// rejoins the cell so delayed alerts or stale partitioned instances cannot resurrect across
/// rejoins. Unlike `hyper_liveness::Settings::run` (which advances on every process restart even
/// without eviction), a peer that restarts before eviction keeps its current view incarnation
/// while observers retract suspicion alerts via [`liveness::translate_liveness_change`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct Incarnation(pub u64);

impl Incarnation {
    /// Next monotonic incarnation for an evicted node rejoining the cell.
    #[must_use]
    pub fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// One cell member and its active incarnation.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct Member {
    pub node_id: NodeId,
    pub incarnation: Incarnation,
}

/// Validated `{K, H, L}` parameters satisfying Rapid's Almost-Everywhere Agreement theorem
/// (Suresh, Malkhi et al., USENIX ATC 2018, §4.1):
///
/// 1. `1 <= L <= H <= K`
/// 2. `H + L > K` (equivalently `K - H < L`, preventing minority/divergent cuts)
/// 3. `2 * H > K` (strict majority observer corroboration)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct RapidParams {
    monitors_per_subject: u8,
    high_watermark: u8,
    low_watermark: u8,
}

impl RapidParams {
    /// Expander degree evaluated in Suresh, Malkhi et al., USENIX ATC 2018 §5 (10–4,000 nodes)
    /// and specified in `docs/design/DISTRIBUTED.md` §Item 15.3.
    pub const PAPER_K: u8 = 10;
    /// High watermark evaluated in Suresh, Malkhi et al., USENIX ATC 2018 §5 (`K - H = 1 < L`).
    pub const PAPER_H: u8 = 9;
    /// Low watermark evaluated in Suresh, Malkhi et al., USENIX ATC 2018 §5 (filters up to
    /// `L - 1 = 2` unilateral asymmetric grey-link failures; `H + L = 12 > K`).
    pub const PAPER_L: u8 = 3;

    /// Constructs validated `{K, H, L}` parameters enforcing every Rapid §4.1 theorem bound.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::InvalidWatermarks`] if any theorem invariant fails.
    pub fn new(
        monitors_per_subject: u8,
        high_watermark: u8,
        low_watermark: u8,
    ) -> Result<Self, MembershipRefusal> {
        let k = u16::from(monitors_per_subject);
        let h = u16::from(high_watermark);
        let l = u16::from(low_watermark);
        let valid = k >= 1
            && l >= 1
            && l <= h
            && h <= k
            && h.saturating_add(l) > k
            && h.saturating_mul(2) > k;
        if !valid {
            return Err(MembershipRefusal::InvalidWatermarks {
                k: monitors_per_subject,
                h: high_watermark,
                l: low_watermark,
            });
        }
        Ok(Self {
            monitors_per_subject,
            high_watermark,
            low_watermark,
        })
    }

    /// Derives `{K, H, L}` directly from explicit fault-tolerance bounds:
    /// - `L = max_grey_links + 1` (guarantees zero suspicion for `<= max_grey_links` asymmetric drops)
    /// - `H = expander_degree - max_silent_observers` (tolerates `<= max_silent_observers` non-reporting edges)
    /// - validated against Rapid USENIX ATC 2018 §4.1 (`H + L > K`, `2H > K`, `1 <= L <= H <= K`).
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::InvalidWatermarks`] if the derived tuple violates Rapid §4.1.
    pub fn derive(
        max_grey_links: u8,
        max_silent_observers: u8,
        expander_degree: u8,
    ) -> Result<Self, MembershipRefusal> {
        let Some(l) = max_grey_links.checked_add(1) else {
            return Err(MembershipRefusal::InvalidWatermarks {
                k: expander_degree,
                h: 0,
                l: u8::MAX,
            });
        };
        let Some(h) = expander_degree.checked_sub(max_silent_observers) else {
            return Err(MembershipRefusal::InvalidWatermarks {
                k: expander_degree,
                h: 0,
                l,
            });
        };
        Self::new(expander_degree, h, l)
    }

    /// Rapid USENIX ATC 2018 §5 / `docs/design/DISTRIBUTED.md` §Item 15.3 default `{K=10, H=9, L=3}`.
    #[must_use]
    pub const fn paper_default() -> Self {
        Self {
            monitors_per_subject: Self::PAPER_K,
            high_watermark: Self::PAPER_H,
            low_watermark: Self::PAPER_L,
        }
    }

    /// Constant expander ring degree `K`.
    #[must_use]
    pub const fn monitors_per_subject(self) -> u8 {
        self.monitors_per_subject
    }

    /// High watermark `H`.
    #[must_use]
    pub const fn high_watermark(self) -> u8 {
        self.high_watermark
    }

    /// Low watermark `L`.
    #[must_use]
    pub const fn low_watermark(self) -> u8 {
        self.low_watermark
    }

    /// Missing-observer tolerance margin `K - H` (`< L` by invariant).
    #[must_use]
    pub const fn missing_margin(self) -> u8 {
        self.monitors_per_subject
            .saturating_sub(self.high_watermark)
    }

    /// Effective `(L_eff, H_eff)` for a subject with `distinct_observers <= K` distinct monitors
    /// (e.g., when two rings collide on one observer or on small cells `N <= K`). Preserves
    /// both `L_eff = min(L, d)` and the exact missing-observer margin `d - (K - H)`.
    #[must_use]
    pub fn effective_watermarks(self, distinct_observers: usize) -> Option<(usize, usize)> {
        if distinct_observers == 0 {
            return None;
        }
        let l_eff = usize::from(self.low_watermark).min(distinct_observers);
        let h_eff = distinct_observers
            .saturating_sub(usize::from(self.missing_margin()))
            .max(l_eff);
        Some((l_eff, h_eff))
    }
}

/// Typed refusals returned by the membership core; nothing panics or silently drops state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MembershipRefusal {
    #[error(
        "invalid Rapid watermarks K={k}, H={h}, L={l} (require 1 <= L <= H <= K, H + L > K, 2H > K)"
    )]
    InvalidWatermarks { k: u8, h: u8, l: u8 },
    #[error("cell membership capacity must be non-zero")]
    ZeroCapacity,
    #[error("initial membership view must contain at least one member")]
    EmptyInitialView,
    #[error("cell membership capacity limit {limit} exceeded")]
    CapacityExceeded { limit: usize },
    #[error("member {node_id:?} is already present in the view")]
    DuplicateMember { node_id: NodeId },
    #[error("node {node_id:?} is not a member of the current view")]
    UnknownMember { node_id: NodeId },
    #[error("stale view {received:?}; current view is {current:?}")]
    StaleView { current: ViewId, received: ViewId },
    #[error("future view {received:?}; current view is {current:?} (sync required)")]
    FutureView { current: ViewId, received: ViewId },
    #[error("stale incarnation {received:?} for {node_id:?}; minimum required is {minimum:?}")]
    StaleIncarnation {
        node_id: NodeId,
        minimum: Incarnation,
        received: Incarnation,
    },
    #[error("node {observer:?} is not a Rapid observer of {subject:?} in the current view")]
    InvalidObserver { observer: NodeId, subject: NodeId },
    #[error("node {node_id:?} cannot emit an observer alert about itself")]
    SelfObservation { node_id: NodeId },
    #[error("node {node_id:?} is already a member of the current view")]
    AlreadyMember { node_id: NodeId },
    #[error("voter {voter:?} equivocated in consensus for {view_id:?}")]
    Equivocation { voter: NodeId, view_id: ViewId },
    #[error("classic Paxos ballot {ballot:?} cannot use fast round 0")]
    InvalidBallot { ballot: Ballot },
    #[error("membership proposal must contain at least one change")]
    EmptyProposal,
    #[error(
        "cut proposal is deferred until {next_judgement_ns}ns ({stable_count} stable, {unstable_count} unstable)"
    )]
    CutDeferred {
        stable_count: usize,
        unstable_count: usize,
        next_judgement_ns: u64,
    },
    #[error(
        "view snapshot parameters {received:?} do not match local cell parameters {expected:?}"
    )]
    ParamsMismatch {
        expected: RapidParams,
        received: RapidParams,
    },
    #[error("view identifier exhausted at {current:?}")]
    ViewIdExhausted { current: ViewId },
    #[error("classic Paxos ballot round counter exhausted")]
    BallotExhausted,
    #[error("incarnation counter exhausted for {node_id:?}")]
    IncarnationExhausted { node_id: NodeId },
    #[error("applying proposal would leave zero members in the cell")]
    EmptyViewAfterProposal,
    #[error(
        "local node {node_id:?} is evicted at {view_id:?} and must rejoin before participating"
    )]
    LocalNodeEvicted { node_id: NodeId, view_id: ViewId },
}

/// One atomic membership change inside a consensus [`Proposal`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum MembershipChange {
    Join {
        node_id: NodeId,
        incarnation: Incarnation,
    },
    Remove {
        node_id: NodeId,
        incarnation: Incarnation,
    },
}

/// Canonical, non-empty, sorted, deduplicated set of membership changes proposed for the next view.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct Proposal {
    changes: Vec<MembershipChange>,
}

impl Proposal {
    /// Canonicalizes `changes` (sorted and deduplicated) and rejects empty proposals or
    /// conflicting changes referencing the same [`NodeId`].
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::EmptyProposal`] when `changes` is empty, or
    /// [`MembershipRefusal::DuplicateMember`] when two distinct changes target the same node.
    pub fn new(mut changes: Vec<MembershipChange>) -> Result<Self, MembershipRefusal> {
        if changes.is_empty() {
            return Err(MembershipRefusal::EmptyProposal);
        }
        changes.sort_unstable();
        changes.dedup();
        let mut seen = std::collections::BTreeSet::new();
        for &change in &changes {
            let node_id = match change {
                MembershipChange::Join { node_id, .. }
                | MembershipChange::Remove { node_id, .. } => node_id,
            };
            if !seen.insert(node_id) {
                return Err(MembershipRefusal::DuplicateMember { node_id });
            }
        }
        Ok(Self { changes })
    }

    /// Canonical slice of membership changes.
    #[must_use]
    pub fn changes(&self) -> &[MembershipChange] {
        &self.changes
    }

    /// Number of membership changes in this proposal.
    #[must_use]
    pub fn len(&self) -> usize {
        self.changes.len()
    }

    /// Always `false` because empty proposals are rejected at construction.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

/// Serializable snapshot of a committed cell view used to fast-forward lagging or healed nodes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ViewSnapshot {
    pub view_id: ViewId,
    pub params: RapidParams,
    pub members: Vec<Member>,
    pub evicted_incarnations: Vec<(NodeId, Incarnation, ViewId)>,
}

/// Protocol messages exchanged among cell members over the transport layer (`P0` control class).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RapidMessage {
    Alert(EdgeAlert),
    Retract(AlertRetraction),
    Progress(ProgressReport),
    Consensus(ConsensusMessage),
    JoinRequest {
        target_view_id: ViewId,
        node_id: NodeId,
        incarnation: Incarnation,
    },
    ViewSync(ViewSnapshot),
}

/// Outbound effects emitted by [`RapidNode`] for the surrounding shell or simulator to execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RapidAction {
    /// Broadcast a protocol message to every peer in the current view.
    Broadcast(RapidMessage),
    /// Send a protocol message to one specific peer.
    Send { to: NodeId, message: RapidMessage },
    /// A linearized membership view was committed and installed locally.
    ViewInstalled {
        view_id: ViewId,
        member_count: usize,
        proposal: Proposal,
    },
    /// This node is no longer in the installed view and must rejoin at `next_incarnation`.
    SelfEvicted {
        view_id: ViewId,
        next_incarnation: Incarnation,
    },
    /// Local `hyper_liveness::OwnProof` suppressed an outbound suspicion alert.
    AlertSuppressedByOwnProof { subject: NodeId, at_ns: u64 },
    /// Earliest local monotonic timestamp (`now_ns`) at which the shell should invoke
    /// [`RapidNode::tick`] to judge a pending unstable-cut deferral or Late Homework gate.
    WakeAt { at_ns: u64 },
    /// A classic Paxos fallback ballot was nacked by an acceptor that promised `promised_ballot`;
    /// the shell may invoke [`RapidNode::trigger_consensus_fallback`] to retry above it.
    ConsensusNacked {
        view_id: ViewId,
        promised_ballot: Ballot,
    },
}

/// Configuration for bootstrapping one [`RapidNode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RapidNodeConfig {
    pub local_node: NodeId,
    pub initial_view_id: ViewId,
    pub params: RapidParams,
    pub max_members: usize,
    pub late_homework_budget: RoundBudget,
    pub deferral_budget: RoundBudget,
}

/// Explicit lifecycle role of a [`RapidNode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// Active member monitoring `K` subjects, running cut detection and view consensus.
    Active,
    /// Removed from the latest known view; must rejoin with a strictly higher incarnation.
    Evicted,
}

#[derive(Debug, Clone)]
struct ActiveEpoch {
    cut: CutDetector,
    consensus: ViewConsensus,
}

#[derive(Debug, Clone)]
enum Lifecycle {
    Active(Box<ActiveEpoch>),
    Evicted,
}

/// Unified sans-IO Rapid cell membership node.
#[derive(Debug, Clone)]
pub struct RapidNode {
    local_node: NodeId,
    params: RapidParams,
    max_members: usize,
    late_homework_budget: RoundBudget,
    deferral_budget: RoundBudget,
    view_id: ViewId,
    incarnation: Incarnation,
    graph: ExpanderGraph,
    lifecycle: Lifecycle,
    /// Bounded tombstone table (`len <= max_members`, oldest-`ViewId` eviction) ensuring healed
    /// nodes cannot rejoin with a recycled or stale incarnation.
    tombstones: BTreeMap<NodeId, (Incarnation, ViewId)>,
}

impl RapidNode {
    /// Creates an active `RapidNode` initialized at `config.initial_view_id` with `initial_members`.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal`] if `initial_members` violates capacity/uniqueness bounds or
    /// omits `config.local_node`.
    pub fn new(
        config: RapidNodeConfig,
        initial_members: &[Member],
    ) -> Result<Self, MembershipRefusal> {
        let graph = ExpanderGraph::new(
            config.params.monitors_per_subject(),
            config.max_members,
            initial_members,
        )?;
        let Some(incarnation) = graph.incarnation_of(config.local_node) else {
            return Err(MembershipRefusal::UnknownMember {
                node_id: config.local_node,
            });
        };
        let cut = CutDetector::new(
            config.initial_view_id,
            config.params,
            config.late_homework_budget,
            config.deferral_budget,
        );
        let consensus = ViewConsensus::new(config.initial_view_id, config.local_node, graph.len());
        Ok(Self {
            local_node: config.local_node,
            params: config.params,
            max_members: config.max_members,
            late_homework_budget: config.late_homework_budget,
            deferral_budget: config.deferral_budget,
            view_id: config.initial_view_id,
            incarnation,
            graph,
            lifecycle: Lifecycle::Active(Box::new(ActiveEpoch { cut, consensus })),
            tombstones: BTreeMap::new(),
        })
    }

    /// Local node identity.
    #[must_use]
    pub const fn local_node(&self) -> NodeId {
        self.local_node
    }

    /// Current explicit lifecycle role (`Active` or `Evicted`).
    #[must_use]
    pub const fn role(&self) -> NodeRole {
        match self.lifecycle {
            Lifecycle::Active { .. } => NodeRole::Active,
            Lifecycle::Evicted => NodeRole::Evicted,
        }
    }

    /// Current monotonic `ViewId` installed on this node.
    #[must_use]
    pub const fn view_id(&self) -> ViewId {
        self.view_id
    }

    /// Local node's active or last-known incarnation.
    #[must_use]
    pub const fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Configured Rapid `{K, H, L}` parameters.
    #[must_use]
    pub const fn params(&self) -> RapidParams {
        self.params
    }

    /// Current expander monitoring graph.
    #[must_use]
    pub const fn graph(&self) -> &ExpanderGraph {
        &self.graph
    }

    /// Distinct subjects monitored by this node in the current view (`<= K`).
    #[must_use]
    pub fn monitored_subjects(&self) -> Vec<NodeId> {
        match self.lifecycle {
            Lifecycle::Active { .. } => self.graph.subjects_of(self.local_node),
            Lifecycle::Evicted => Vec::new(),
        }
    }

    /// Distinct observers monitoring this node in the current view (`<= K`).
    #[must_use]
    pub fn my_observers(&self) -> Vec<NodeId> {
        match self.lifecycle {
            Lifecycle::Active { .. } => self.graph.observers_of(self.local_node),
            Lifecycle::Evicted => Vec::new(),
        }
    }

    /// Builds a serializable [`ViewSnapshot`] for syncing lagging or healed peers.
    #[must_use]
    pub fn snapshot(&self) -> ViewSnapshot {
        ViewSnapshot {
            view_id: self.view_id,
            params: self.params,
            members: self.graph.members().collect(),
            evicted_incarnations: self
                .tombstones
                .iter()
                .map(|(&node_id, &(inc, view))| (node_id, inc, view))
                .collect(),
        }
    }

    /// Earliest local monotonic timestamp (`now_ns`) at which the shell should invoke
    /// [`RapidNode::tick`] to judge a pending deferral or Late Homework progress gate.
    #[must_use]
    pub fn next_wake_ns(&self) -> Option<u64> {
        match &self.lifecycle {
            Lifecycle::Active(epoch) if epoch.consensus.pending_proposal().is_some() => {
                epoch.cut.next_judgement_ns()
            }
            Lifecycle::Active(_) | Lifecycle::Evicted => None,
        }
    }

    /// Current cut classification for `subject` at `now_ns`.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::LocalNodeEvicted`] if this node is currently evicted.
    pub fn subject_cut_state(
        &mut self,
        subject: NodeId,
        now_ns: u64,
    ) -> Result<SubjectCutState, MembershipRefusal> {
        match &mut self.lifecycle {
            Lifecycle::Active(epoch) => Ok(epoch.cut.subject_state(subject, now_ns)),
            Lifecycle::Evicted => Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            }),
        }
    }

    /// Emits a `Remove` edge alert from this observer about one of its monitored subjects,
    /// records it locally, evaluates the cut detector, and returns all outbound actions.
    ///
    /// # Errors
    /// Refuses if evicted, not an observer of `subject`, or `subject` is unknown.
    pub fn report_subject_failure(
        &mut self,
        subject: NodeId,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            });
        }
        if !self.graph.is_observer(self.local_node, subject) {
            return Err(MembershipRefusal::InvalidObserver {
                observer: self.local_node,
                subject,
            });
        }
        let Some(incarnation) = self.graph.incarnation_of(subject) else {
            return Err(MembershipRefusal::UnknownMember { node_id: subject });
        };
        let alert = EdgeAlert {
            view_id: self.view_id,
            observer: self.local_node,
            subject,
            kind: AlertKind::Remove { incarnation },
        };
        let mut actions = vec![RapidAction::Broadcast(RapidMessage::Alert(alert))];
        let follow = self.ingest_alert(alert, now_ns)?;
        actions.extend(follow);
        Ok(actions)
    }

    /// Retracts a previously emitted `Remove` alert after a monitored subject recovers.
    ///
    /// # Errors
    /// Refuses if evicted or not an observer of `subject`.
    pub fn report_subject_recovery(
        &mut self,
        subject: NodeId,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            });
        }
        if !self.graph.is_observer(self.local_node, subject) {
            return Err(MembershipRefusal::InvalidObserver {
                observer: self.local_node,
                subject,
            });
        }
        let retraction = AlertRetraction {
            view_id: self.view_id,
            observer: self.local_node,
            subject,
        };
        let removed = self.ingest_retraction(retraction)?;
        if removed {
            Ok(vec![RapidAction::Broadcast(RapidMessage::Retract(
                retraction,
            ))])
        } else {
            Ok(Vec::new())
        }
    }

    /// Feeds a `hyper_liveness::Change` and local `hyper_liveness::OwnProof` directly from the
    /// copyset liveness tier into Rapid's observer alert stream.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal`] if this node is evicted or alert ingestion fails.
    pub fn on_liveness_change(
        &mut self,
        own_proof: OwnProof,
        change: LivenessChange,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            });
        }
        let signal = translate_liveness_change(
            self.local_node,
            self.view_id,
            &self.graph,
            own_proof,
            change,
        );
        match signal {
            LivenessSignal::Alert(alert) => {
                let mut actions = vec![RapidAction::Broadcast(RapidMessage::Alert(alert))];
                let follow = self.ingest_alert(alert, now_ns)?;
                actions.extend(follow);
                Ok(actions)
            }
            LivenessSignal::Retract(retraction) => {
                let removed = self.ingest_retraction(retraction)?;
                if removed {
                    Ok(vec![RapidAction::Broadcast(RapidMessage::Retract(
                        retraction,
                    ))])
                } else {
                    Ok(Vec::new())
                }
            }
            LivenessSignal::SuppressedByOwnProof { subject, at_ns } => {
                Ok(vec![RapidAction::AlertSuppressedByOwnProof {
                    subject,
                    at_ns,
                }])
            }
            LivenessSignal::Ignored => Ok(Vec::new()),
        }
    }

    /// Publishes a Late Homework progress witness for this node (broadcast to cell peers).
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::LocalNodeEvicted`] if currently evicted.
    pub fn publish_progress(
        &mut self,
        measure: u64,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            });
        }
        let report = ProgressReport {
            view_id: self.view_id,
            subject: self.local_node,
            incarnation: self.incarnation,
            measure,
            observed_at_ns: now_ns,
        };
        let mut actions = vec![RapidAction::Broadcast(RapidMessage::Progress(report))];
        let follow = self.ingest_progress(report, now_ns)?;
        actions.extend(follow);
        Ok(actions)
    }

    /// Evaluates pending Late Homework progress gates and bounded unstable-cut deferral timers
    /// at `now_ns`, launching Fast-Paxos consensus (or classic Paxos fallback after a fast-path
    /// split vote) once a stable cut becomes ready.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal`] if consensus cannot propose.
    pub fn tick(&mut self, now_ns: u64) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Ok(Vec::new());
        }
        self.evaluate_cut_and_propose(now_ns)
    }

    /// Builds a `JoinRequest` for a healed/evicted node targeting `seed` in the latest known view
    /// with a strictly incremented incarnation.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::AlreadyMember`] if still active, or
    /// [`MembershipRefusal::IncarnationExhausted`] on `u64::MAX`.
    pub fn build_rejoin_request(&self, seed: NodeId) -> Result<RapidAction, MembershipRefusal> {
        match self.lifecycle {
            Lifecycle::Active { .. } => Err(MembershipRefusal::AlreadyMember {
                node_id: self.local_node,
            }),
            Lifecycle::Evicted => {
                let next_inc =
                    self.incarnation
                        .next()
                        .ok_or(MembershipRefusal::IncarnationExhausted {
                            node_id: self.local_node,
                        })?;
                Ok(RapidAction::Send {
                    to: seed,
                    message: RapidMessage::JoinRequest {
                        target_view_id: self.view_id,
                        node_id: self.local_node,
                        incarnation: next_inc,
                    },
                })
            }
        }
    }

    /// Manually initiates classic Paxos fallback consensus for the current stable cut (e.g., when
    /// a `RoundBudget` fast-path consensus wait expires or after a split fast vote).
    ///
    /// # Errors
    /// Returns [`MembershipRefusal`] if evicted, no cut is ready, the cut is currently deferred
    /// ([`MembershipRefusal::CutDeferred`]), or ballot space is exhausted.
    pub fn trigger_consensus_fallback(
        &mut self,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        let step = match &mut self.lifecycle {
            Lifecycle::Active(epoch) => match epoch.cut.evaluate(now_ns) {
                CutDecision::Ready(proposal) => epoch.consensus.start_fallback(proposal)?,
                CutDecision::Deferred {
                    stable_count,
                    unstable_count,
                    next_judgement_ns,
                } => {
                    return Err(MembershipRefusal::CutDeferred {
                        stable_count,
                        unstable_count,
                        next_judgement_ns,
                    });
                }
                CutDecision::None => return Err(MembershipRefusal::EmptyProposal),
            },
            Lifecycle::Evicted => {
                return Err(MembershipRefusal::LocalNodeEvicted {
                    node_id: self.local_node,
                    view_id: self.view_id,
                });
            }
        };
        let mut actions = Vec::with_capacity(step.outbound.len().saturating_add(1));
        let _ = self.apply_single_consensus_step(step, &mut actions)?;
        Ok(actions)
    }

    /// Handles one inbound [`RapidMessage`] from `from` at `now_ns`.
    ///
    /// # Errors
    /// Refuses stale/future views, unknown senders, invalid observers, stale incarnations,
    /// equivocation, or capacity overflows with typed [`MembershipRefusal`]s.
    pub fn on_message(
        &mut self,
        from: NodeId,
        message: RapidMessage,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        match message {
            RapidMessage::ViewSync(snapshot) => self.apply_view_sync(from, snapshot),
            RapidMessage::Alert(alert) => self.ingest_alert(alert, now_ns),
            RapidMessage::Retract(retraction) => {
                if self.ingest_retraction(retraction)? {
                    self.evaluate_cut_and_propose(now_ns)
                } else {
                    Ok(Vec::new())
                }
            }
            RapidMessage::Progress(report) => self.ingest_progress(report, now_ns),
            RapidMessage::JoinRequest {
                target_view_id,
                node_id,
                incarnation,
            } => self.on_join_request(target_view_id, node_id, incarnation, now_ns),
            RapidMessage::Consensus(msg) => self.on_consensus_message(from, msg, now_ns),
        }
    }

    fn ingest_alert(
        &mut self,
        alert: EdgeAlert,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        let tombstones = &self.tombstones;
        let graph = &self.graph;
        let inserted = match &mut self.lifecycle {
            Lifecycle::Active(epoch) => epoch.cut.record_alert(alert, graph, |node| {
                tombstones.get(&node).map(|&(inc, _)| inc)
            })?,
            Lifecycle::Evicted => {
                return Err(MembershipRefusal::LocalNodeEvicted {
                    node_id: self.local_node,
                    view_id: self.view_id,
                });
            }
        };
        if !inserted {
            return Ok(Vec::new());
        }
        self.evaluate_cut_and_propose(now_ns)
    }

    fn ingest_retraction(
        &mut self,
        retraction: AlertRetraction,
    ) -> Result<bool, MembershipRefusal> {
        let graph = &self.graph;
        match &mut self.lifecycle {
            Lifecycle::Active(epoch) => epoch.cut.retract_alert(retraction, graph),
            Lifecycle::Evicted => Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            }),
        }
    }

    fn ingest_progress(
        &mut self,
        report: ProgressReport,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        let graph = &self.graph;
        match &mut self.lifecycle {
            Lifecycle::Active(epoch) => epoch.cut.record_progress(report, graph, now_ns)?,
            Lifecycle::Evicted => {
                return Err(MembershipRefusal::LocalNodeEvicted {
                    node_id: self.local_node,
                    view_id: self.view_id,
                });
            }
        }
        self.evaluate_cut_and_propose(now_ns)
    }

    fn on_join_request(
        &mut self,
        target_view_id: ViewId,
        node_id: NodeId,
        incarnation: Incarnation,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            });
        }
        if target_view_id < self.view_id {
            return Err(MembershipRefusal::StaleView {
                current: self.view_id,
                received: target_view_id,
            });
        }
        if target_view_id > self.view_id {
            return Err(MembershipRefusal::FutureView {
                current: self.view_id,
                received: target_view_id,
            });
        }
        if self.graph.contains(node_id) {
            return Err(MembershipRefusal::AlreadyMember { node_id });
        }
        if self.graph.len() >= self.graph.max_members() {
            return Err(MembershipRefusal::CapacityExceeded {
                limit: self.graph.max_members(),
            });
        }
        if let Some(&(evicted_inc, _)) = self.tombstones.get(&node_id)
            && incarnation <= evicted_inc
        {
            let minimum = evicted_inc.next().unwrap_or(Incarnation(u64::MAX));
            return Err(MembershipRefusal::StaleIncarnation {
                node_id,
                minimum,
                received: incarnation,
            });
        }

        if self.graph.is_observer(self.local_node, node_id) {
            let alert = EdgeAlert {
                view_id: self.view_id,
                observer: self.local_node,
                subject: node_id,
                kind: AlertKind::Join { incarnation },
            };
            let mut actions = vec![RapidAction::Broadcast(RapidMessage::Alert(alert))];
            let follow = self.ingest_alert(alert, now_ns)?;
            actions.extend(follow);
            Ok(actions)
        } else {
            let view_id = self.view_id;
            Ok(self
                .graph
                .observers_of(node_id)
                .into_iter()
                .map(|observer| RapidAction::Send {
                    to: observer,
                    message: RapidMessage::JoinRequest {
                        target_view_id: view_id,
                        node_id,
                        incarnation,
                    },
                })
                .collect())
        }
    }

    fn evaluate_cut_and_propose(
        &mut self,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        let step = match &mut self.lifecycle {
            Lifecycle::Active(epoch) => {
                let Some(pending) = epoch.consensus.pending_proposal() else {
                    return Ok(Vec::new());
                };
                match epoch.cut.evaluate(now_ns) {
                    CutDecision::Ready(proposal) => match pending {
                        PendingProposal::Fast => epoch.consensus.propose_fast(proposal)?,
                        PendingProposal::ClassicFallback => {
                            epoch.consensus.start_fallback(proposal)?
                        }
                    },
                    CutDecision::Deferred { .. } | CutDecision::None => {
                        return Ok(epoch
                            .cut
                            .next_judgement_ns()
                            .map(|at_ns| vec![RapidAction::WakeAt { at_ns }])
                            .unwrap_or_default());
                    }
                }
            }
            Lifecycle::Evicted => return Ok(Vec::new()),
        };
        self.apply_consensus_step(step, now_ns)
    }

    fn on_consensus_message(
        &mut self,
        from: NodeId,
        msg: ConsensusMessage,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        let graph = &self.graph;
        let step = match &mut self.lifecycle {
            Lifecycle::Active(epoch) => epoch
                .consensus
                .on_message(from, msg, |id| graph.contains(id))?,
            Lifecycle::Evicted => {
                let received = msg.view_id();
                if received < self.view_id {
                    return Err(MembershipRefusal::StaleView {
                        current: self.view_id,
                        received,
                    });
                }
                return Err(MembershipRefusal::LocalNodeEvicted {
                    node_id: self.local_node,
                    view_id: self.view_id,
                });
            }
        };
        self.apply_consensus_step(step, now_ns)
    }

    fn apply_consensus_step(
        &mut self,
        step: ConsensusStep,
        now_ns: u64,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        let mut actions = Vec::with_capacity(step.outbound.len().saturating_add(1));
        let fast_conflict = step.fast_conflict;
        if self.apply_single_consensus_step(step, &mut actions)? {
            return Ok(actions);
        }
        if fast_conflict {
            let mut fallback_step = None;
            let mut wake_at = None;
            if let Lifecycle::Active(epoch) = &mut self.lifecycle {
                match epoch.cut.evaluate(now_ns) {
                    CutDecision::Ready(preferred) => {
                        fallback_step = Some(epoch.consensus.start_fallback(preferred)?);
                    }
                    CutDecision::Deferred { .. } | CutDecision::None => {
                        wake_at = epoch.cut.next_judgement_ns();
                    }
                }
            }
            if let Some(step) = fallback_step {
                let _ = self.apply_single_consensus_step(step, &mut actions)?;
            } else if let Some(at_ns) = wake_at {
                actions.push(RapidAction::WakeAt { at_ns });
            }
        }
        Ok(actions)
    }

    fn apply_single_consensus_step(
        &mut self,
        step: ConsensusStep,
        actions: &mut Vec<RapidAction>,
    ) -> Result<bool, MembershipRefusal> {
        for out in step.outbound {
            match out {
                ConsensusOutbound::Broadcast(msg) => {
                    actions.push(RapidAction::Broadcast(RapidMessage::Consensus(msg)));
                }
                ConsensusOutbound::Send { to, message } => {
                    actions.push(RapidAction::Send {
                        to,
                        message: RapidMessage::Consensus(message),
                    });
                }
            }
        }
        if let Some(promised_ballot) = step.nacked_by {
            actions.push(RapidAction::ConsensusNacked {
                view_id: self.view_id,
                promised_ballot,
            });
        }
        if let Some(decided) = step.decided {
            let install_actions = self.install_decided_proposal(decided)?;
            actions.extend(install_actions);
            return Ok(true);
        }
        Ok(false)
    }

    fn install_decided_proposal(
        &mut self,
        proposal: Proposal,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if matches!(self.lifecycle, Lifecycle::Evicted) {
            return Err(MembershipRefusal::LocalNodeEvicted {
                node_id: self.local_node,
                view_id: self.view_id,
            });
        }
        let next_view_id = self.view_id.next()?;

        // Pre-validate every change read-only so refusals leave state untouched and valid
        // proposals update the K-ring expander graph in place in O(|changes| * K log N).
        let mut remove_count: usize = 0;
        let mut join_count: usize = 0;
        for &change in proposal.changes() {
            match change {
                MembershipChange::Remove {
                    node_id,
                    incarnation,
                } => {
                    let Some(current_inc) = self.graph.incarnation_of(node_id) else {
                        return Err(MembershipRefusal::UnknownMember { node_id });
                    };
                    if current_inc != incarnation {
                        return Err(MembershipRefusal::StaleIncarnation {
                            node_id,
                            minimum: current_inc,
                            received: incarnation,
                        });
                    }
                    remove_count = remove_count.saturating_add(1);
                }
                MembershipChange::Join { node_id, .. } => {
                    if self.graph.contains(node_id) {
                        return Err(MembershipRefusal::DuplicateMember { node_id });
                    }
                    join_count = join_count.saturating_add(1);
                }
            }
        }
        let after_removes = self.graph.len().saturating_sub(remove_count);
        let final_len =
            after_removes
                .checked_add(join_count)
                .ok_or(MembershipRefusal::CapacityExceeded {
                    limit: self.graph.max_members(),
                })?;
        if final_len == 0 {
            return Err(MembershipRefusal::EmptyViewAfterProposal);
        }
        if final_len > self.graph.max_members() {
            return Err(MembershipRefusal::CapacityExceeded {
                limit: self.graph.max_members(),
            });
        }

        let mut removed_records = Vec::with_capacity(remove_count);
        for &change in proposal.changes() {
            if let MembershipChange::Remove { node_id, .. } = change {
                let removed_inc = self.graph.remove(node_id)?;
                removed_records.push((node_id, removed_inc));
            }
        }
        for &change in proposal.changes() {
            if let MembershipChange::Join {
                node_id,
                incarnation,
            } = change
            {
                self.graph.insert(Member {
                    node_id,
                    incarnation,
                })?;
            }
        }
        for (node_id, removed_inc) in removed_records {
            self.record_tombstone(node_id, removed_inc, next_view_id);
        }

        self.view_id = next_view_id;
        let member_count = self.graph.len();
        if let Some(new_incarnation) = self.graph.incarnation_of(self.local_node) {
            self.incarnation = new_incarnation;
            self.lifecycle = Lifecycle::Active(Box::new(ActiveEpoch {
                cut: CutDetector::new(
                    next_view_id,
                    self.params,
                    self.late_homework_budget,
                    self.deferral_budget,
                ),
                consensus: ViewConsensus::new(next_view_id, self.local_node, member_count),
            }));
            Ok(vec![RapidAction::ViewInstalled {
                view_id: next_view_id,
                member_count,
                proposal,
            }])
        } else {
            let next_incarnation =
                self.incarnation
                    .next()
                    .ok_or(MembershipRefusal::IncarnationExhausted {
                        node_id: self.local_node,
                    })?;
            self.lifecycle = Lifecycle::Evicted;
            Ok(vec![
                RapidAction::ViewInstalled {
                    view_id: next_view_id,
                    member_count,
                    proposal,
                },
                RapidAction::SelfEvicted {
                    view_id: next_view_id,
                    next_incarnation,
                },
            ])
        }
    }

    fn apply_view_sync(
        &mut self,
        from: NodeId,
        snapshot: ViewSnapshot,
    ) -> Result<Vec<RapidAction>, MembershipRefusal> {
        if snapshot.view_id < self.view_id {
            return Err(MembershipRefusal::StaleView {
                current: self.view_id,
                received: snapshot.view_id,
            });
        }
        if snapshot.params != self.params {
            return Err(MembershipRefusal::ParamsMismatch {
                expected: self.params,
                received: snapshot.params,
            });
        }
        let next_graph = ExpanderGraph::new(
            self.params.monitors_per_subject(),
            self.max_members,
            &snapshot.members,
        )?;
        if snapshot.view_id == self.view_id {
            if next_graph == self.graph {
                return Ok(Vec::new());
            }
            return Err(MembershipRefusal::Equivocation {
                voter: from,
                view_id: self.view_id,
            });
        }
        for (node_id, inc, evicted_at) in snapshot.evicted_incarnations {
            self.record_tombstone(node_id, inc, evicted_at);
        }

        self.view_id = snapshot.view_id;
        self.graph = next_graph;
        let member_count = self.graph.len();
        if let Some(new_incarnation) = self.graph.incarnation_of(self.local_node) {
            self.incarnation = new_incarnation;
            self.lifecycle = Lifecycle::Active(Box::new(ActiveEpoch {
                cut: CutDetector::new(
                    snapshot.view_id,
                    self.params,
                    self.late_homework_budget,
                    self.deferral_budget,
                ),
                consensus: ViewConsensus::new(snapshot.view_id, self.local_node, member_count),
            }));
            Ok(Vec::new())
        } else {
            let next_incarnation =
                self.incarnation
                    .next()
                    .ok_or(MembershipRefusal::IncarnationExhausted {
                        node_id: self.local_node,
                    })?;
            self.lifecycle = Lifecycle::Evicted;
            Ok(vec![RapidAction::SelfEvicted {
                view_id: snapshot.view_id,
                next_incarnation,
            }])
        }
    }

    /// Maintains the bounded tombstone map (`len <= max_members`), evicting the oldest `ViewId`
    /// entry deterministically if full (`CLAUDE.md` §2).
    fn record_tombstone(&mut self, node_id: NodeId, incarnation: Incarnation, view_id: ViewId) {
        if let Some(existing) = self.tombstones.get_mut(&node_id) {
            if incarnation > existing.0 || (incarnation == existing.0 && view_id > existing.1) {
                *existing = (incarnation, view_id);
            }
            return;
        }
        if self.tombstones.len() >= self.max_members
            && let Some((&oldest_node, _)) = self
                .tombstones
                .iter()
                .min_by_key(|&(&id, &(_, evicted_view))| (evicted_view, id))
        {
            self.tombstones.remove(&oldest_node);
        }
        self.tombstones.insert(node_id, (incarnation, view_id));
    }
}
