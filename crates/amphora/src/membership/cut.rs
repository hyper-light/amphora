//! Multi-process `{K, H, L}` cut detector with Rapid implicit reinforcement, Late Homework
//! progress-witness protection, and `RoundBudget`-bounded unstable-cut deferral
//! (Suresh, Malkhi et al., USENIX ATC 2018, §4.1; `docs/design/DISTRIBUTED.md` §Item 15.3 & Risk #5).

use std::collections::{BTreeMap, BTreeSet};

use hyper_timing::{DeadlineExtender, ProgressWitness, RoundBudget, RoundWait, Verdict};

use crate::reshard::NodeId;

use super::ring::ExpanderGraph;
use super::{Incarnation, MembershipChange, MembershipRefusal, Proposal, RapidParams, ViewId};

/// Per-subject classification in Rapid's `{K, H, L}` multi-process cut detector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectCutState {
    /// Below low watermark `L`: transient or asymmetric grey-link noise, ignored.
    Healthy { alert_count: usize },
    /// Reached `>= L` alerts but actively protected by a fresh Late Homework `ProgressWitness`.
    ProtectedByProgress {
        alert_count: usize,
        deadline_ns: u64,
    },
    /// Between `L` (inclusive) and `H` (exclusive): defer view proposal to batch correlated faults.
    Unstable { alert_count: usize },
    /// Reached `>= H` corroborating observers with no active progress witness blocking removal.
    Stable { alert_count: usize },
}

/// Kind of observer alert disseminated over the expander graph.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum AlertKind {
    /// Observer confirmed subject unreachable or cleanly stopped.
    Remove { incarnation: Incarnation },
    /// Prospective observer validated a joining or rejoining node.
    Join { incarnation: Incarnation },
}

/// A single observer's alert about a monitored subject in `view_id`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct EdgeAlert {
    pub view_id: ViewId,
    pub observer: NodeId,
    pub subject: NodeId,
    pub kind: AlertKind,
}

/// Retraction of a previously emitted remove alert when the link or peer recovers before a cut.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct AlertRetraction {
    pub view_id: ViewId,
    pub observer: NodeId,
    pub subject: NodeId,
}

/// Monotonic Late Homework progress report from a slow-but-working member
/// (`docs/design/DISTRIBUTED.md` §Item 15.3, S15.3.3).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct ProgressReport {
    pub view_id: ViewId,
    pub subject: NodeId,
    pub incarnation: Incarnation,
    /// Strictly increasing unit of verifiable work completed (chunks streamed, bytes compacted).
    pub measure: u64,
    /// Sender's monotonic timestamp in nanoseconds (retained append-only on the wire;
    /// receivers judge Late Homework gates strictly on their own local monotonic clock).
    pub observed_at_ns: u64,
}

/// Outcome of evaluating the current epoch's accumulated alerts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CutDecision {
    /// No subject has reached `>= H` stable alerts.
    None,
    /// One or more subjects are `Stable`, but at least one other subject is `Unstable`; holding
    /// proposal until unstable alerts stabilize or the `RoundBudget`-derived deferral expires.
    Deferred {
        stable_count: usize,
        unstable_count: usize,
        next_judgement_ns: u64,
    },
    /// A canonical cut proposal is ready to enter Fast-Paxos consensus.
    Ready(Proposal),
}

/// Pure classifier matching `docs/design/DISTRIBUTED.md` §Item 15.3 for a known effective watermark.
#[must_use]
pub fn classify_with_watermarks(
    alert_count: usize,
    low_watermark: usize,
    high_watermark: usize,
    progress_deadline_ns: Option<u64>,
) -> SubjectCutState {
    if alert_count < low_watermark {
        SubjectCutState::Healthy { alert_count }
    } else if let Some(deadline_ns) = progress_deadline_ns {
        SubjectCutState::ProtectedByProgress {
            alert_count,
            deadline_ns,
        }
    } else if alert_count < high_watermark {
        SubjectCutState::Unstable { alert_count }
    } else {
        SubjectCutState::Stable { alert_count }
    }
}

#[derive(Debug, Clone)]
struct SubjectAlerts {
    incarnation: Incarnation,
    /// Distinct observers for this subject in the immutable current `ViewId` graph, sorted.
    expected_observers: Vec<NodeId>,
    observers: BTreeSet<NodeId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProgressGate {
    Active {
        extender: DeadlineExtender,
        witness: ProgressWitness,
        started_ns: u64,
    },
    Expired,
}

impl ProgressGate {
    fn begin(budget: &RoundBudget, measure: u64, now_ns: u64) -> Self {
        let mut witness = ProgressWitness::new(budget.stall_window_ns);
        witness.observe(measure, now_ns);
        let mut gate = Self::Active {
            extender: DeadlineExtender::new(budget),
            witness,
            started_ns: now_ns,
        };
        let _ = gate.advance_to(now_ns);
        gate
    }

    fn observe(&mut self, measure: u64, now_ns: u64) {
        if let Self::Active { witness, .. } = self {
            witness.observe(measure, now_ns);
            let _ = self.advance_to(now_ns);
        }
    }

    /// Advances the `DeadlineExtender` through any passed judgement points up to `now_ns`.
    /// Returns `Some(deadline_ns)` while actively protected by a monotonic witness, or `None`
    /// once stalled/expired or if no non-zero progress was ever reported.
    fn advance_to(&mut self, now_ns: u64) -> Option<u64> {
        let Self::Active {
            extender,
            witness,
            started_ns,
        } = self
        else {
            return None;
        };
        if !witness.has_advanced() {
            return None;
        }
        let elapsed = now_ns.saturating_sub(*started_ns);
        // Bounded by `max_extensions + 1` steps so even a large time jump terminates deterministically.
        loop {
            let prev_deadline = extender.deadline_ns();
            match extender.evaluate(elapsed, witness, now_ns) {
                Verdict::Continue => return Some(extender.deadline_ns()),
                Verdict::Extend { deadline_ns } => {
                    if deadline_ns <= prev_deadline {
                        return Some(deadline_ns);
                    }
                }
                Verdict::Expire => {
                    *self = Self::Expired;
                    return None;
                }
            }
        }
    }
    fn next_judgement_ns(&self) -> Option<u64> {
        match self {
            Self::Active {
                extender,
                witness,
                started_ns,
            } if witness.has_advanced() => {
                Some(started_ns.saturating_add(extender.judgement_ns(witness)))
            }
            Self::Active { .. } | Self::Expired => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeferralState {
    Idle,
    Deferring(RoundWait),
    Expired,
}

/// Sans-IO `{K, H, L}` cut detector for a single cell membership epoch (`ViewId`).
#[derive(Debug, Clone)]
pub struct CutDetector {
    view_id: ViewId,
    params: RapidParams,
    late_homework_budget: RoundBudget,
    deferral_budget: RoundBudget,
    remove_alerts: BTreeMap<NodeId, SubjectAlerts>,
    join_alerts: BTreeMap<NodeId, SubjectAlerts>,
    progress_gates: BTreeMap<NodeId, ProgressGate>,
    total_alerts_received: u64,
    deferral: DeferralState,
}

impl CutDetector {
    /// Creates a fresh cut detector for `view_id` with budgets derived from `hyper_timing`.
    #[must_use]
    pub fn new(
        view_id: ViewId,
        params: RapidParams,
        late_homework_budget: RoundBudget,
        deferral_budget: RoundBudget,
    ) -> Self {
        Self {
            view_id,
            params,
            late_homework_budget,
            deferral_budget,
            remove_alerts: BTreeMap::new(),
            join_alerts: BTreeMap::new(),
            progress_gates: BTreeMap::new(),
            total_alerts_received: 0,
            deferral: DeferralState::Idle,
        }
    }

    /// Epoch this cut detector belongs to.
    #[must_use]
    pub const fn view_id(&self) -> ViewId {
        self.view_id
    }

    /// Active `{K, H, L}` parameters.
    #[must_use]
    pub const fn params(&self) -> RapidParams {
        self.params
    }

    /// Records a validated observer edge alert, deduplicated per distinct `(observer, subject)`.
    ///
    /// Returns `Ok(true)` if the alert was newly recorded, or `Ok(false)` if idempotently duplicate.
    ///
    /// # Errors
    /// Refuses stale/future view IDs, self-observation, non-observers, invalid incarnations,
    /// unknown remove targets, already-present join targets, or exceeded join capacity.
    pub fn record_alert(
        &mut self,
        alert: EdgeAlert,
        graph: &ExpanderGraph,
        min_rejoin_incarnation: impl Fn(NodeId) -> Option<Incarnation>,
    ) -> Result<bool, MembershipRefusal> {
        self.check_view_id(alert.view_id)?;
        if alert.observer == alert.subject {
            return Err(MembershipRefusal::SelfObservation {
                node_id: alert.observer,
            });
        }

        let inserted = match alert.kind {
            AlertKind::Remove { incarnation } => {
                if let Some(entry) = self.remove_alerts.get_mut(&alert.subject) {
                    if entry
                        .expected_observers
                        .binary_search(&alert.observer)
                        .is_err()
                    {
                        return Err(MembershipRefusal::InvalidObserver {
                            observer: alert.observer,
                            subject: alert.subject,
                        });
                    }
                    if incarnation != entry.incarnation {
                        return Err(MembershipRefusal::StaleIncarnation {
                            node_id: alert.subject,
                            minimum: entry.incarnation,
                            received: incarnation,
                        });
                    }
                    entry.observers.insert(alert.observer)
                } else {
                    if !graph.is_observer(alert.observer, alert.subject) {
                        return Err(MembershipRefusal::InvalidObserver {
                            observer: alert.observer,
                            subject: alert.subject,
                        });
                    }
                    let Some(current_inc) = graph.incarnation_of(alert.subject) else {
                        return Err(MembershipRefusal::UnknownMember {
                            node_id: alert.subject,
                        });
                    };
                    if incarnation != current_inc {
                        return Err(MembershipRefusal::StaleIncarnation {
                            node_id: alert.subject,
                            minimum: current_inc,
                            received: incarnation,
                        });
                    }
                    let mut observers = BTreeSet::new();
                    observers.insert(alert.observer);
                    self.remove_alerts.insert(
                        alert.subject,
                        SubjectAlerts {
                            incarnation: current_inc,
                            expected_observers: graph.observers_of(alert.subject),
                            observers,
                        },
                    );
                    true
                }
            }
            AlertKind::Join { incarnation } => {
                if let Some(entry) = self.join_alerts.get_mut(&alert.subject) {
                    if entry
                        .expected_observers
                        .binary_search(&alert.observer)
                        .is_err()
                    {
                        return Err(MembershipRefusal::InvalidObserver {
                            observer: alert.observer,
                            subject: alert.subject,
                        });
                    }
                    if let Some(min_inc) = min_rejoin_incarnation(alert.subject)
                        && incarnation <= min_inc
                    {
                        let minimum = min_inc.next().unwrap_or(Incarnation(u64::MAX));
                        return Err(MembershipRefusal::StaleIncarnation {
                            node_id: alert.subject,
                            minimum,
                            received: incarnation,
                        });
                    }
                    if incarnation < entry.incarnation {
                        return Err(MembershipRefusal::StaleIncarnation {
                            node_id: alert.subject,
                            minimum: entry.incarnation,
                            received: incarnation,
                        });
                    }
                    if incarnation > entry.incarnation {
                        entry.incarnation = incarnation;
                        entry.observers.clear();
                    }
                    entry.observers.insert(alert.observer)
                } else {
                    if !graph.is_observer(alert.observer, alert.subject) {
                        return Err(MembershipRefusal::InvalidObserver {
                            observer: alert.observer,
                            subject: alert.subject,
                        });
                    }
                    if graph.contains(alert.subject) {
                        return Err(MembershipRefusal::AlreadyMember {
                            node_id: alert.subject,
                        });
                    }
                    if let Some(min_inc) = min_rejoin_incarnation(alert.subject)
                        && incarnation <= min_inc
                    {
                        let minimum = min_inc.next().unwrap_or(Incarnation(u64::MAX));
                        return Err(MembershipRefusal::StaleIncarnation {
                            node_id: alert.subject,
                            minimum,
                            received: incarnation,
                        });
                    }
                    let free_slots = graph.max_members().saturating_sub(graph.len());
                    if self.join_alerts.len() >= free_slots {
                        return Err(MembershipRefusal::CapacityExceeded {
                            limit: graph.max_members(),
                        });
                    }
                    let mut observers = BTreeSet::new();
                    observers.insert(alert.observer);
                    self.join_alerts.insert(
                        alert.subject,
                        SubjectAlerts {
                            incarnation,
                            expected_observers: graph.observers_of(alert.subject),
                            observers,
                        },
                    );
                    true
                }
            }
        };

        if inserted {
            self.total_alerts_received = self.total_alerts_received.saturating_add(1);
        }
        Ok(inserted)
    }

    /// Retracts a previously recorded remove alert after a transient link fault heals.
    ///
    /// # Errors
    /// Refuses stale/future view IDs, self-observation, or non-observers.
    pub fn retract_alert(
        &mut self,
        retraction: AlertRetraction,
        graph: &ExpanderGraph,
    ) -> Result<bool, MembershipRefusal> {
        self.check_view_id(retraction.view_id)?;
        if retraction.observer == retraction.subject {
            return Err(MembershipRefusal::SelfObservation {
                node_id: retraction.observer,
            });
        }
        if !graph.is_observer(retraction.observer, retraction.subject) {
            return Err(MembershipRefusal::InvalidObserver {
                observer: retraction.observer,
                subject: retraction.subject,
            });
        }
        let Some(entry) = self.remove_alerts.get_mut(&retraction.subject) else {
            return Ok(false);
        };
        let removed = entry.observers.remove(&retraction.observer);
        if entry.observers.is_empty() {
            self.remove_alerts.remove(&retraction.subject);
        }
        Ok(removed)
    }

    /// Records a Late Homework `ProgressReport` for a slow-but-working member in the current view,
    /// stamping the local gate with the receiver's monotonic `now_ns` rather than the sender's
    /// `report.observed_at_ns`.
    ///
    /// # Errors
    /// Refuses stale/future view IDs, non-members, or mismatched incarnations.
    pub fn record_progress(
        &mut self,
        report: ProgressReport,
        graph: &ExpanderGraph,
        now_ns: u64,
    ) -> Result<(), MembershipRefusal> {
        self.check_view_id(report.view_id)?;
        let Some(current_inc) = graph.incarnation_of(report.subject) else {
            return Err(MembershipRefusal::UnknownMember {
                node_id: report.subject,
            });
        };
        if report.incarnation != current_inc {
            return Err(MembershipRefusal::StaleIncarnation {
                node_id: report.subject,
                minimum: current_inc,
                received: report.incarnation,
            });
        }
        match self.progress_gates.get_mut(&report.subject) {
            Some(gate) => gate.observe(report.measure, now_ns),
            None => {
                let gate = ProgressGate::begin(&self.late_homework_budget, report.measure, now_ns);
                self.progress_gates.insert(report.subject, gate);
            }
        }
        Ok(())
    }

    /// Earliest receiver-clock timestamp (`now_ns`) at which an active unstable-cut deferral or
    /// Late Homework progress gate blocking an alerted (`>= L_eff`) subject can change the cut
    /// outcome. Returns `None` when no time-bounded judgement is pending.
    #[must_use]
    pub fn next_judgement_ns(&self) -> Option<u64> {
        let mut earliest = match self.deferral {
            DeferralState::Deferring(wait) => Some(wait.next_judgement_ns()),
            DeferralState::Idle | DeferralState::Expired => None,
        };
        for (&subject, gate) in &self.progress_gates {
            let Some(gate_ns) = gate.next_judgement_ns() else {
                continue;
            };
            let Some(entry) = self.remove_alerts.get(&subject) else {
                continue;
            };
            let Some((l_eff, _)) = self
                .params
                .effective_watermarks(entry.expected_observers.len())
            else {
                continue;
            };
            if entry.observers.len() >= l_eff {
                earliest = Some(earliest.map_or(gate_ns, |cur| cur.min(gate_ns)));
            }
        }
        earliest
    }

    /// Current cut classification for a single existing member at `now_ns`.
    pub fn subject_state(&mut self, subject: NodeId, now_ns: u64) -> SubjectCutState {
        let protected = self.evaluate_progress_gates(now_ns);
        let suspected = self.explicit_suspected_removes(&protected);
        let Some(entry) = self.remove_alerts.get(&subject) else {
            return SubjectCutState::Healthy { alert_count: 0 };
        };
        self.classify_remove(subject, entry, &protected, &suspected)
    }

    /// Evaluates all alerted subjects at `now_ns`, applying single-pass Rapid implicit
    /// reinforcement (USENIX ATC 2018 §4.1), Late Homework progress protection, and
    /// `RoundBudget`-bounded unstable-cut deferral (`docs/design/DISTRIBUTED.md` Risk #5).
    pub fn evaluate(&mut self, now_ns: u64) -> CutDecision {
        let protected = self.evaluate_progress_gates(now_ns);
        let suspected = self.explicit_suspected_removes(&protected);

        let mut stable_changes = Vec::new();
        let mut unstable_count: usize = 0;

        for (&subject, entry) in &self.remove_alerts {
            match self.classify_remove(subject, entry, &protected, &suspected) {
                SubjectCutState::Stable { .. } => {
                    stable_changes.push(MembershipChange::Remove {
                        node_id: subject,
                        incarnation: entry.incarnation,
                    });
                }
                SubjectCutState::Unstable { .. } => {
                    unstable_count = unstable_count.saturating_add(1);
                }
                SubjectCutState::Healthy { .. } | SubjectCutState::ProtectedByProgress { .. } => {}
            }
        }

        for (&subject, entry) in &self.join_alerts {
            let distinct = entry.expected_observers.len();
            let Some((l_eff, h_eff)) = self.params.effective_watermarks(distinct) else {
                continue;
            };
            match classify_with_watermarks(entry.observers.len(), l_eff, h_eff, None) {
                SubjectCutState::Stable { .. } => {
                    stable_changes.push(MembershipChange::Join {
                        node_id: subject,
                        incarnation: entry.incarnation,
                    });
                }
                SubjectCutState::Unstable { .. } => {
                    unstable_count = unstable_count.saturating_add(1);
                }
                SubjectCutState::Healthy { .. } | SubjectCutState::ProtectedByProgress { .. } => {}
            }
        }

        let Ok(proposal) = Proposal::new(stable_changes) else {
            self.deferral = DeferralState::Idle;
            return CutDecision::None;
        };

        if unstable_count == 0 {
            self.deferral = DeferralState::Idle;
            return CutDecision::Ready(proposal);
        }

        match self.deferral {
            DeferralState::Idle => {
                let mut wait = RoundWait::begin(&self.deferral_budget, now_ns);
                if wait.judge(self.total_alerts_received, now_ns) {
                    let next_judgement_ns = wait.next_judgement_ns();
                    self.deferral = DeferralState::Deferring(wait);
                    CutDecision::Deferred {
                        stable_count: proposal.len(),
                        unstable_count,
                        next_judgement_ns,
                    }
                } else {
                    self.deferral = DeferralState::Expired;
                    CutDecision::Ready(proposal)
                }
            }
            DeferralState::Deferring(mut wait) => {
                if wait.judge(self.total_alerts_received, now_ns) {
                    let next_judgement_ns = wait.next_judgement_ns();
                    self.deferral = DeferralState::Deferring(wait);
                    CutDecision::Deferred {
                        stable_count: proposal.len(),
                        unstable_count,
                        next_judgement_ns,
                    }
                } else {
                    self.deferral = DeferralState::Expired;
                    CutDecision::Ready(proposal)
                }
            }
            DeferralState::Expired => CutDecision::Ready(proposal),
        }
    }

    fn check_view_id(&self, received: ViewId) -> Result<(), MembershipRefusal> {
        if received < self.view_id {
            Err(MembershipRefusal::StaleView {
                current: self.view_id,
                received,
            })
        } else if received > self.view_id {
            Err(MembershipRefusal::FutureView {
                current: self.view_id,
                received,
            })
        } else {
            Ok(())
        }
    }

    fn evaluate_progress_gates(&mut self, now_ns: u64) -> BTreeMap<NodeId, u64> {
        let mut active = BTreeMap::new();
        for (&node_id, gate) in &mut self.progress_gates {
            if let Some(deadline_ns) = gate.advance_to(now_ns) {
                active.insert(node_id, deadline_ns);
            }
        }
        active
    }

    /// Subjects with `>= L_eff` explicit remove alerts and no active progress witness.
    /// These subjects qualify to implicitly reinforce their own subjects when correlated crashes
    /// take out observers alongside subjects (Rapid USENIX ATC 2018 §4.1).
    fn explicit_suspected_removes(&self, protected: &BTreeMap<NodeId, u64>) -> BTreeSet<NodeId> {
        let mut suspected = BTreeSet::new();
        for (&subject, entry) in &self.remove_alerts {
            if protected.contains_key(&subject) {
                continue;
            }
            let distinct = entry.expected_observers.len();
            let Some((l_eff, _)) = self.params.effective_watermarks(distinct) else {
                continue;
            };
            if entry.observers.len() >= l_eff {
                suspected.insert(subject);
            }
        }
        suspected
    }

    fn classify_remove(
        &self,
        subject: NodeId,
        entry: &SubjectAlerts,
        protected: &BTreeMap<NodeId, u64>,
        suspected: &BTreeSet<NodeId>,
    ) -> SubjectCutState {
        let distinct = entry.expected_observers.len();
        let Some((l_eff, h_eff)) = self.params.effective_watermarks(distinct) else {
            return SubjectCutState::Healthy {
                alert_count: entry.observers.len(),
            };
        };
        let explicit_count = entry.observers.len();
        if let Some(&deadline_ns) = protected.get(&subject) {
            return classify_with_watermarks(explicit_count, l_eff, h_eff, Some(deadline_ns));
        }
        // Implicit reinforcement applies strictly when the subject already has >= L explicit alerts,
        // preserving unconditional immunity to < L unilateral grey-link drops.
        let mut effective_count = explicit_count;
        if explicit_count >= l_eff {
            for &observer in &entry.expected_observers {
                if !entry.observers.contains(&observer) && suspected.contains(&observer) {
                    effective_count = effective_count.saturating_add(1);
                }
            }
        }
        classify_with_watermarks(effective_count, l_eff, h_eff, None)
    }
}
