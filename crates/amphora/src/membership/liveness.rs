//! Integration seam between data-plane copyset liveness (`hyper_liveness`) and Rapid's
//! cell-plane expander membership overlay (`docs/design/DISTRIBUTED.md` §Item 15.3).
//!
//! Translates `hyper_liveness::Change` events into Rapid [`EdgeAlert`] / [`AlertRetraction`]
//! signals while honoring storage-level Lifeguard self-health ([`hyper_liveness::OwnProof`]):
//! an observer whose own durable flush proof was stalled at the suspicion timestamp suppresses
//! outbound `Remove` alerts so local disk stalls never falsely accuse healthy peers.

use hyper_liveness::{Change, OwnProof};

use crate::reshard::NodeId;

use super::ViewId;
use super::cut::{AlertKind, AlertRetraction, EdgeAlert};
use super::ring::ExpanderGraph;

/// Result of translating one `hyper_liveness::Change` against the current Rapid expander view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LivenessSignal {
    /// Emit a Rapid `Remove` alert for a monitored `K`-ring subject.
    Alert(EdgeAlert),
    /// Retract a previously emitted `Remove` alert after the peer recovered.
    Retract(AlertRetraction),
    /// Suppressed because the local observer's `OwnProof` shows a durability wait overlapping
    /// the suspicion window (storage-level Lifeguard self-health protection).
    SuppressedByOwnProof { subject: NodeId, at_ns: u64 },
    /// Change does not affect a `K`-ring subject or leaves peer trust unchanged (`DiskSlow`, etc.).
    Ignored,
}

/// Whether `proof` indicates the local observer's own durable flush was stalled at `at_ns`.
///
/// Mirrors `hyper_liveness`'s Lifeguard rule ("A judge whose own proof stalls"):
/// - an open wait `Some((since_ns, None))` suppresses all peer suspicions until durability resumes;
/// - a completed wait `Some((since_ns, Some(ended_ns)))` suppresses suspicions whose timestamp
///   falls inside `[since_ns, ended_ns]`.
#[must_use]
pub const fn own_proof_stalled_at(proof: OwnProof, at_ns: u64) -> bool {
    match proof.waited {
        Some((_, None)) => true,
        Some((since_ns, Some(ended_ns))) => at_ns >= since_ns && at_ns <= ended_ns,
        None => false,
    }
}

/// Translates a `hyper_liveness::Change` from the local copyset liveness engine into a Rapid
/// observer signal for `view_id`, gated by `own_proof` and the `K`-ring `graph`.
#[must_use]
pub fn translate_liveness_change(
    local_node: NodeId,
    view_id: ViewId,
    graph: &ExpanderGraph,
    own_proof: OwnProof,
    change: Change,
) -> LivenessSignal {
    match change {
        Change::Suspected(suspicion) => {
            let subject = NodeId(suspicion.peer);
            if !graph.is_observer(local_node, subject) {
                return LivenessSignal::Ignored;
            }
            if own_proof_stalled_at(own_proof, suspicion.at_ns)
                || own_proof_stalled_at(own_proof, suspicion.noticed_ns)
            {
                return LivenessSignal::SuppressedByOwnProof {
                    subject,
                    at_ns: suspicion.at_ns,
                };
            }
            let Some(incarnation) = graph.incarnation_of(subject) else {
                return LivenessSignal::Ignored;
            };
            LivenessSignal::Alert(EdgeAlert {
                view_id,
                observer: local_node,
                subject,
                kind: AlertKind::Remove { incarnation },
            })
        }
        // `Stopped` is an explicit shutdown announcement received from the peer itself, not a
        // silence timeout, so a local disk wait cannot produce a false `Stopped` report.
        Change::Stopped { peer, .. } => {
            let subject = NodeId(peer);
            if !graph.is_observer(local_node, subject) {
                return LivenessSignal::Ignored;
            }
            let Some(incarnation) = graph.incarnation_of(subject) else {
                return LivenessSignal::Ignored;
            };
            LivenessSignal::Alert(EdgeAlert {
                view_id,
                observer: local_node,
                subject,
                kind: AlertKind::Remove { incarnation },
            })
        }
        Change::Trusted { peer, .. } | Change::Restarted { peer, .. } => {
            let subject = NodeId(peer);
            if !graph.is_observer(local_node, subject) {
                return LivenessSignal::Ignored;
            }
            LivenessSignal::Retract(AlertRetraction {
                view_id,
                observer: local_node,
                subject,
            })
        }
        Change::DiskSlow { .. }
        | Change::DiskCaughtUp { .. }
        | Change::ModeDiffers { .. }
        | Change::ModeAgrees { .. } => LivenessSignal::Ignored,
    }
}
