//! Constant-degree `K`-ring expander monitor graph for Rapid cell membership
//! (Suresh, Malkhi, Gopalan, Ivanova & Zvi, "Stable and Consistent Membership at Scale with
//! Rapid", USENIX ATC 2018, §3.2; `docs/design/DISTRIBUTED.md` §Item 15.3).
//!
//! Each of the `K` rings is a deterministic `BTreeMap` keyed by
//! `(reshard::position_of(ring_index, node_id), node_id)`. Every node monitors its clockwise
//! successor on each ring (at most `K` distinct subjects) and is monitored by its counterclockwise
//! predecessor on each ring (at most `K` distinct observers), giving `O(K log N)` incremental
//! join/remove updates and strictly `O(K)` per-node probe fan-out regardless of cell size `N`.

use std::collections::BTreeMap;
use std::ops::Bound;

use crate::reshard::{NodeId, position_of};

use super::{Incarnation, Member, MembershipRefusal};

/// Total-order key placing one node on one expander ring without hash-collision ambiguity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct RingKey {
    position: u64,
    node_id: NodeId,
}

impl RingKey {
    #[must_use]
    fn for_node(ring_index: u8, node_id: NodeId) -> Self {
        let [b0, b1, b2, b3, b4, b5, b6, b7] = node_id.0.to_le_bytes();
        let buf = [ring_index, b0, b1, b2, b3, b4, b5, b6, b7];
        Self {
            position: position_of(&buf),
            node_id,
        }
    }
}

/// Deterministic `K`-ring expander monitoring overlay over a bounded cell membership set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpanderGraph {
    k: u8,
    max_members: usize,
    rings: Vec<BTreeMap<RingKey, NodeId>>,
    members: BTreeMap<NodeId, Incarnation>,
}

impl ExpanderGraph {
    /// Builds a `K`-ring expander graph from `initial`, enforcing `k >= 1`, `max_members >= 1`,
    /// non-empty membership, capacity bounds, and member uniqueness.
    ///
    /// # Errors
    /// Returns a typed [`MembershipRefusal`] if any invariant fails at construction.
    pub fn new(k: u8, max_members: usize, initial: &[Member]) -> Result<Self, MembershipRefusal> {
        if k == 0 {
            return Err(MembershipRefusal::InvalidWatermarks { k: 0, h: 0, l: 0 });
        }
        if max_members == 0 {
            return Err(MembershipRefusal::ZeroCapacity);
        }
        if initial.is_empty() {
            return Err(MembershipRefusal::EmptyInitialView);
        }
        if initial.len() > max_members {
            return Err(MembershipRefusal::CapacityExceeded { limit: max_members });
        }

        let ring_count = usize::from(k);
        let mut graph = Self {
            k,
            max_members,
            rings: vec![BTreeMap::new(); ring_count],
            members: BTreeMap::new(),
        };
        for &member in initial {
            graph.insert(member)?;
        }
        Ok(graph)
    }

    /// Number of expander rings (`K`).
    #[must_use]
    pub const fn ring_count(&self) -> u8 {
        self.k
    }

    /// Maximum number of members this cell graph may hold.
    #[must_use]
    pub const fn max_members(&self) -> usize {
        self.max_members
    }

    /// Current member count (`N`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether the graph contains zero members.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Whether `node_id` is currently a member of the cell.
    #[must_use]
    pub fn contains(&self, node_id: NodeId) -> bool {
        self.members.contains_key(&node_id)
    }

    /// Current incarnation of `node_id` if present.
    #[must_use]
    pub fn incarnation_of(&self, node_id: NodeId) -> Option<Incarnation> {
        self.members.get(&node_id).copied()
    }

    /// Iterates over all current members in deterministic `NodeId` order.
    pub fn members(&self) -> impl Iterator<Item = Member> + '_ {
        self.members.iter().map(|(&node_id, &incarnation)| Member {
            node_id,
            incarnation,
        })
    }

    /// Inserts `member` into all `K` rings in `O(K log N)`.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::DuplicateMember`] or [`MembershipRefusal::CapacityExceeded`].
    pub fn insert(&mut self, member: Member) -> Result<(), MembershipRefusal> {
        if self.members.contains_key(&member.node_id) {
            return Err(MembershipRefusal::DuplicateMember {
                node_id: member.node_id,
            });
        }
        if self.members.len() >= self.max_members {
            return Err(MembershipRefusal::CapacityExceeded {
                limit: self.max_members,
            });
        }
        self.members.insert(member.node_id, member.incarnation);
        for (idx, ring) in self.rings.iter_mut().enumerate() {
            if let Ok(ring_index) = u8::try_from(idx) {
                ring.insert(
                    RingKey::for_node(ring_index, member.node_id),
                    member.node_id,
                );
            }
        }
        Ok(())
    }

    /// Removes `node_id` from all `K` rings in `O(K log N)`, returning its removed incarnation.
    ///
    /// # Errors
    /// Returns [`MembershipRefusal::UnknownMember`] if `node_id` is absent.
    pub fn remove(&mut self, node_id: NodeId) -> Result<Incarnation, MembershipRefusal> {
        let Some(incarnation) = self.members.remove(&node_id) else {
            return Err(MembershipRefusal::UnknownMember { node_id });
        };
        for (idx, ring) in self.rings.iter_mut().enumerate() {
            if let Ok(ring_index) = u8::try_from(idx) {
                ring.remove(&RingKey::for_node(ring_index, node_id));
            }
        }
        Ok(incarnation)
    }

    /// Clockwise successor of `observer` on `ring_index`, wrapping around the ring.
    /// Returns `None` if `ring_index >= K` or no other member exists on the ring.
    #[must_use]
    pub fn successor_on_ring(&self, ring_index: u8, observer: NodeId) -> Option<NodeId> {
        let ring = self.rings.get(usize::from(ring_index))?;
        let key = RingKey::for_node(ring_index, observer);
        let candidate = ring
            .range((Bound::Excluded(key), Bound::Unbounded))
            .next()
            .or_else(|| ring.first_key_value())
            .map(|(_, &id)| id)?;
        if candidate == observer {
            None
        } else {
            Some(candidate)
        }
    }

    /// Counterclockwise predecessor of `subject` on `ring_index`, wrapping around the ring.
    /// Works uniformly for both existing members and prospective joiners in `O(log N)`.
    #[must_use]
    pub fn predecessor_on_ring(&self, ring_index: u8, subject: NodeId) -> Option<NodeId> {
        let ring = self.rings.get(usize::from(ring_index))?;
        let key = RingKey::for_node(ring_index, subject);
        let candidate = ring
            .range((Bound::Unbounded, Bound::Excluded(key)))
            .next_back()
            .or_else(|| ring.last_key_value())
            .map(|(_, &id)| id)?;
        if candidate == subject {
            None
        } else {
            Some(candidate)
        }
    }

    /// Distinct subjects monitored by `observer`, sorted by `NodeId` (`len <= K`).
    #[must_use]
    pub fn subjects_of(&self, observer: NodeId) -> Vec<NodeId> {
        if !self.members.contains_key(&observer) {
            return Vec::new();
        }
        let mut subjects = Vec::with_capacity(usize::from(self.k));
        for ring_index in 0..self.k {
            if let Some(subject) = self.successor_on_ring(ring_index, observer) {
                subjects.push(subject);
            }
        }
        subjects.sort_unstable();
        subjects.dedup();
        subjects
    }

    /// Distinct observers monitoring `subject` (or prospective observers if `subject` is joining),
    /// sorted by `NodeId` (`len <= K`).
    #[must_use]
    pub fn observers_of(&self, subject: NodeId) -> Vec<NodeId> {
        let mut observers = Vec::with_capacity(usize::from(self.k));
        for ring_index in 0..self.k {
            if let Some(observer) = self.predecessor_on_ring(ring_index, subject) {
                observers.push(observer);
            }
        }
        observers.sort_unstable();
        observers.dedup();
        observers
    }

    /// Zero-allocation check whether `observer` monitors `subject` on at least one ring.
    #[must_use]
    pub fn is_observer(&self, observer: NodeId, subject: NodeId) -> bool {
        if observer == subject || !self.members.contains_key(&observer) {
            return false;
        }
        for ring_index in 0..self.k {
            if self.predecessor_on_ring(ring_index, subject) == Some(observer) {
                return true;
            }
        }
        false
    }

    /// Count of distinct observers for `subject` (`<= K`).
    #[must_use]
    pub fn distinct_observer_count(&self, subject: NodeId) -> usize {
        self.observers_of(subject).len()
    }
}
