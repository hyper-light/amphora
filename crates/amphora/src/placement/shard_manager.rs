//! The cell's shard manager (docs/design/DISTRIBUTED.md, item 14.3; Lee et al., "Shard Manager: A
//! Generic Shard Management Framework for Geo-distributed Applications", SOSP 2021): where each
//! replicated group's leader and replicas go, from what each replica measurably uses of its host.
//!
//! - **Five dimensions, each against its host.** A replica's use is measured in base units
//!   ([`Usage`]) and read as parts per million of its host's [`Capacity`]: cores and memory from
//!   the host's [`MachineProfile`], NVMe IOPS and bandwidth and NIC bandwidth as the host measured
//!   its own devices. A node's pressure is its dominant share, the largest of the five (Ghodsi et
//!   al., "Dominant Resource Fairness", NSDI 2011): the resource that runs out first.
//! - **Leaders first.** A leader does more than its followers (it takes the writes and serves the
//!   reads). Moving leadership to a follower ([`RebalanceAction::TransferLeader`]) copies no byte,
//!   so the hottest node gives up leaders before any replica is copied
//!   ([`RebalanceAction::MoveReplica`]) or any range split ([`RebalanceAction::SplitRange`]).
//! - **Never overshoot.** An action is taken only if it leaves the receiver no busier than the
//!   giver: the same rule as `reshard::plan`'s moves, so an action is never undone by the next.
//! - **Benefit over cost.** A replica move is taken only if the pressure it takes off the hot node,
//!   held for the window the loads were measured over, outweighs the copy: the move's bytes over
//!   the narrowest of the two NICs and the receiver's NVMe, as the fraction of that path the copy
//!   fills for that long. Both sides are a fraction of a resource for a time, so neither needs a
//!   weight picked. A leader transfer copies nothing, so any relief pays for it.
//! - **Quorum first.** A move adds the new replica as a learner, then swaps it in through a joint
//!   configuration that needs a majority of the old voters and of the new. A group with a voter
//!   down has the least margin for that, so it is never moved (it is repaired, not rebalanced) and
//!   the refusal is reported ([`Held::Degraded`]); and a move never puts two voters on one fate
//!   ([`verify_fate_disjoint`]).
//! - **Split last.** Only when the hot node is past its measured capacity and nothing it holds can
//!   go elsewhere does its busiest group split, at its measured load's middle
//!   ([`crate::reshard::plan::Cut`]).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::time::Duration;

use amphora_engine::storage::MachineProfile;

use super::copyset::{DomainKind, FailureDomain, verify_fate_disjoint};
use crate::reshard::plan::Cut;
use crate::reshard::{GroupId, NodeId, Pos};

/// Parts per million: the unit of a share.
const PPM: u64 = 1_000_000;
/// Non-zero [`PPM`] for exact unit-count shares (`ppm(k, PPM_NZ) == k` for `k <= u32::MAX`).
const PPM_NZ: NonZeroU64 = match NonZeroU64::new(PPM) {
    Some(value) => value,
    None => NonZeroU64::MIN,
};
/// A core's work in a second, in nanoseconds: the unit of a core.
const NS_PER_S: u64 = 1_000_000_000;
/// Milliseconds in a second: the unit benefit and cost are both counted in.
const MS_PER_S: u64 = 1_000;

/// One of the five resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Dimension {
    Cpu,
    NvmeIops,
    NvmeBandwidth,
    NetBandwidth,
    Memory,
}

/// What a replica, or a node, uses per second (memory: held), in base units.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub cpu_ns_per_s: u64,
    pub nvme_iops: u64,
    pub nvme_bytes_per_s: u64,
    pub net_bytes_per_s: u64,
    pub mem_bytes: u64,
}

impl Usage {
    /// Saturating: a sum past `u64::MAX` reads as the most there can be, still the busiest.
    fn plus(self, other: Self) -> Self {
        Self {
            cpu_ns_per_s: self.cpu_ns_per_s.saturating_add(other.cpu_ns_per_s),
            nvme_iops: self.nvme_iops.saturating_add(other.nvme_iops),
            nvme_bytes_per_s: self.nvme_bytes_per_s.saturating_add(other.nvme_bytes_per_s),
            net_bytes_per_s: self.net_bytes_per_s.saturating_add(other.net_bytes_per_s),
            mem_bytes: self.mem_bytes.saturating_add(other.mem_bytes),
        }
    }

    /// Saturating at zero: a node never gives up more than it holds.
    fn minus(self, other: Self) -> Self {
        Self {
            cpu_ns_per_s: self.cpu_ns_per_s.saturating_sub(other.cpu_ns_per_s),
            nvme_iops: self.nvme_iops.saturating_sub(other.nvme_iops),
            nvme_bytes_per_s: self.nvme_bytes_per_s.saturating_sub(other.nvme_bytes_per_s),
            net_bytes_per_s: self.net_bytes_per_s.saturating_sub(other.net_bytes_per_s),
            mem_bytes: self.mem_bytes.saturating_sub(other.mem_bytes),
        }
    }
}

/// The ceilings a host measured of its own devices: what [`MachineProfile`] does not say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ceilings {
    pub nvme_iops: u64,
    pub nvme_bytes_per_s: u64,
    pub net_bytes_per_s: u64,
}

/// Why a host's capacity was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CapacityRefusal {
    /// The host stated none of this resource: no share of it can be read.
    #[error("the host measured no {0:?}")]
    Unmeasured(Dimension),
    /// The host's capacity of this resource can't be counted.
    #[error("the host's {0:?} overflows")]
    Overflow(Dimension),
}

/// What a host can do, every dimension non-zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capacity {
    cpu_ns_per_s: NonZeroU64,
    nvme_iops: NonZeroU64,
    nvme_bytes_per_s: NonZeroU64,
    net_bytes_per_s: NonZeroU64,
    mem_bytes: NonZeroU64,
}

impl Capacity {
    /// A host's capacity: its cores (a core does a second of work a second) and memory as its
    /// [`MachineProfile`] found them, its devices as it measured them.
    ///
    /// # Errors
    /// [`CapacityRefusal`] for a dimension that is zero or can't be counted.
    pub fn from_profile(
        profile: &MachineProfile,
        measured: Ceilings,
    ) -> Result<Self, CapacityRefusal> {
        let cores =
            u64::try_from(profile.cores).map_err(|_| CapacityRefusal::Overflow(Dimension::Cpu))?;
        let cpu = cores
            .checked_mul(NS_PER_S)
            .ok_or(CapacityRefusal::Overflow(Dimension::Cpu))?;
        let stated = |value: u64, dimension| {
            NonZeroU64::new(value).ok_or(CapacityRefusal::Unmeasured(dimension))
        };
        Ok(Self {
            cpu_ns_per_s: stated(cpu, Dimension::Cpu)?,
            nvme_iops: stated(measured.nvme_iops, Dimension::NvmeIops)?,
            nvme_bytes_per_s: stated(measured.nvme_bytes_per_s, Dimension::NvmeBandwidth)?,
            net_bytes_per_s: stated(measured.net_bytes_per_s, Dimension::NetBandwidth)?,
            mem_bytes: stated(profile.memory_limit_bytes, Dimension::Memory)?,
        })
    }

    /// Unit-count capacity where one unit of [`Usage`] equals one part per million (`1` unit of
    /// dominant share), for pure sans-IO count-based leader balancing (`R48 §4.6`).
    #[must_use]
    pub const fn unit_counts() -> Self {
        Self {
            cpu_ns_per_s: PPM_NZ,
            nvme_iops: PPM_NZ,
            nvme_bytes_per_s: PPM_NZ,
            net_bytes_per_s: PPM_NZ,
            mem_bytes: PPM_NZ,
        }
    }

    /// `usage` as shares of this capacity.
    #[must_use]
    pub fn share(&self, usage: Usage) -> ResourceVector {
        ResourceVector {
            cpu_frac: ppm(usage.cpu_ns_per_s, self.cpu_ns_per_s),
            nvme_iops_frac: ppm(usage.nvme_iops, self.nvme_iops),
            nvme_bw_frac: ppm(usage.nvme_bytes_per_s, self.nvme_bytes_per_s),
            net_bw_frac: ppm(usage.net_bytes_per_s, self.net_bytes_per_s),
            mem_frac: ppm(usage.mem_bytes, self.mem_bytes),
        }
    }
}

/// `used` in parts per million of `of`; past `u32::MAX` (over 4,000 times the capacity) reads as
/// `u32::MAX`, still the busiest.
fn ppm(used: u64, of: NonZeroU64) -> u32 {
    u128::from(used)
        .checked_mul(u128::from(PPM))
        .and_then(|scaled| scaled.checked_div(u128::from(of.get())))
        .and_then(|share| u32::try_from(share).ok())
        .unwrap_or(u32::MAX)
}

/// A load as parts per million of its host's capacity on each of the five dimensions; above
/// 1,000,000 on one is past what the host measured it can do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResourceVector {
    pub cpu_frac: u32,
    pub nvme_iops_frac: u32,
    pub nvme_bw_frac: u32,
    pub net_bw_frac: u32,
    pub mem_frac: u32,
}

impl ResourceVector {
    /// The dominant share: the largest of the five.
    #[must_use]
    pub fn dominant(&self) -> u32 {
        self.cpu_frac
            .max(self.nvme_iops_frac)
            .max(self.nvme_bw_frac)
            .max(self.net_bw_frac)
            .max(self.mem_frac)
    }
}

/// A node of the cell: its capacity, its place, and whether it is up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeState {
    pub node: NodeId,
    pub capacity: Capacity,
    pub domain: FailureDomain,
    pub live: bool,
}

/// A replicated group as measured over the window: its voters (the leader among them), what its
/// leader replica and each follower replica use, its bytes (what a replica move copies) and where
/// its load falls half each side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupState {
    pub group: GroupId,
    pub leader: NodeId,
    pub voters: Vec<NodeId>,
    pub as_leader: Usage,
    pub as_follower: Usage,
    pub bytes: u64,
    pub by_load: Option<Cut>,
}

/// What the manager is told besides the measures: the fate level voters must stay disjoint at,
/// and the window the loads were measured over (relief is projected to hold that long again).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub level: DomainKind,
    pub window: Duration,
}

/// One step of rebalancing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebalanceAction {
    /// Hand `group`'s leadership from `from` to its follower on `to`: no byte copied.
    TransferLeader {
        group: GroupId,
        from: NodeId,
        to: NodeId,
    },
    /// Add a replica of `group` on `to` as a learner, catch it up, and swap it for `from`'s.
    MoveReplica {
        group: GroupId,
        from: NodeId,
        to: NodeId,
        bytes: u64,
    },
    /// Split `group` before `at`, its measured load's middle.
    SplitRange { group: GroupId, at: Pos },
}

impl RebalanceAction {
    /// The bytes the action copies between nodes: none for a leader transfer or a split (whose
    /// halves stay where the group is), the group's bytes for a replica move.
    #[must_use]
    pub fn bytes_copied(&self) -> u64 {
        match self {
            Self::MoveReplica { bytes, .. } => *bytes,
            Self::TransferLeader { .. } | Self::SplitRange { .. } => 0,
        }
    }
}

/// A move the quorum guard refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// `group` has its voter on `down` not live: it is repaired before it is rebalanced.
    Degraded { group: GroupId, down: NodeId },
}

/// The actions, in the order to take them, and the moves held back.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rebalance {
    pub actions: Vec<RebalanceAction>,
    pub held: Vec<Held>,
}

/// Why the manager refused its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ShardRefusal {
    #[error("node {node:?} is listed twice")]
    DuplicateNode { node: NodeId },
    #[error("group {group:?} is listed twice")]
    DuplicateGroup { group: GroupId },
    #[error("group {group:?} names node {node:?}, which is not in the cell")]
    UnknownNode { group: GroupId, node: NodeId },
    #[error("group {group:?} lists voter {node:?} twice")]
    DuplicateVoter { group: GroupId, node: NodeId },
    #[error("group {group:?}'s leader is not one of its voters")]
    LeaderNotVoter { group: GroupId },
}

/// The actions that rebalance `groups` over `nodes`: each group in one at most, leader transfers
/// before replica moves before splits, each taken from the node under the most pressure.
///
/// # Errors
/// [`ShardRefusal`] for input that names a node twice, a group twice, or a voter the cell doesn't
/// have: a decision on a wrong picture could break a quorum.
pub fn rebalance(
    nodes: &[NodeState],
    groups: &[GroupState],
    policy: Policy,
) -> Result<Rebalance, ShardRefusal> {
    let mut cell = Cell::new(nodes, groups)?;
    let mut out = Rebalance::default();
    let mut held_groups = BTreeSet::new();
    for _ in 0..groups.len() {
        let Some(hot) = cell.hottest() else { break };
        let action = cell
            .best_transfer(hot)
            .or_else(|| cell.best_move(hot, policy, &mut held_groups, &mut out.held))
            .or_else(|| cell.split(hot));
        let Some(action) = action else { break };
        cell.apply(&action);
        out.actions.push(action);
    }
    Ok(out)
}

struct Cell<'a> {
    nodes: BTreeMap<NodeId, &'a NodeState>,
    groups: Vec<&'a GroupState>,
    load: BTreeMap<NodeId, Usage>,
    leader: BTreeMap<GroupId, NodeId>,
    voters: BTreeMap<GroupId, Vec<NodeId>>,
    used: BTreeSet<GroupId>,
}

impl<'a> Cell<'a> {
    fn new(nodes: &'a [NodeState], groups: &'a [GroupState]) -> Result<Self, ShardRefusal> {
        let mut by_node = BTreeMap::new();
        for n in nodes {
            if by_node.insert(n.node, n).is_some() {
                return Err(ShardRefusal::DuplicateNode { node: n.node });
            }
        }
        let mut load: BTreeMap<NodeId, Usage> =
            by_node.keys().map(|n| (*n, Usage::default())).collect();
        let mut leader = BTreeMap::new();
        let mut voters = BTreeMap::new();
        for g in groups {
            let mut seen = BTreeSet::new();
            for v in &g.voters {
                if !seen.insert(*v) {
                    return Err(ShardRefusal::DuplicateVoter {
                        group: g.group,
                        node: *v,
                    });
                }
                let held = load.get_mut(v).ok_or(ShardRefusal::UnknownNode {
                    group: g.group,
                    node: *v,
                })?;
                let usage = if *v == g.leader {
                    g.as_leader
                } else {
                    g.as_follower
                };
                *held = held.plus(usage);
            }
            if !seen.contains(&g.leader) {
                return Err(ShardRefusal::LeaderNotVoter { group: g.group });
            }
            if leader.insert(g.group, g.leader).is_some() {
                return Err(ShardRefusal::DuplicateGroup { group: g.group });
            }
            voters.insert(g.group, g.voters.clone());
        }
        Ok(Self {
            nodes: by_node,
            groups: groups.iter().collect(),
            load,
            leader,
            voters,
            used: BTreeSet::new(),
        })
    }

    fn pressure(&self, node: NodeId, load: Usage) -> u32 {
        self.nodes
            .get(&node)
            .map_or(u32::MAX, |n| n.capacity.share(load).dominant())
    }

    fn load_of(&self, node: NodeId) -> Usage {
        self.load.get(&node).copied().unwrap_or_default()
    }

    fn live(&self, node: NodeId) -> bool {
        self.nodes.get(&node).is_some_and(|n| n.live)
    }

    /// The live node under the most pressure; the lowest id among equals.
    fn hottest(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .filter(|n| n.live)
            .max_by_key(|n| {
                (
                    self.pressure(n.node, self.load_of(n.node)),
                    std::cmp::Reverse(n.node),
                )
            })
            .map(|n| n.node)
    }

    fn free(&self) -> impl Iterator<Item = &'a GroupState> + '_ {
        self.groups
            .iter()
            .copied()
            .filter(|g| !self.used.contains(&g.group))
    }

    /// `hot` giving up `usage` to `to`: the giver's pressure before and after, and the
    /// receiver's after, if the receiver ends no busier than the giver and the giver gains.
    fn relief(&self, hot: NodeId, to: NodeId, usage: Usage) -> Option<(u32, u32, u32)> {
        let before = self.pressure(hot, self.load_of(hot));
        let after = self.pressure(hot, self.load_of(hot).minus(usage));
        let receiver = self.pressure(to, self.load_of(to).plus(usage));
        if receiver <= after && after < before {
            Some((before, after, receiver))
        } else {
            None
        }
    }

    fn best_transfer(&self, hot: NodeId) -> Option<RebalanceAction> {
        let mut best: Option<((u32, std::cmp::Reverse<u32>), RebalanceAction)> = None;
        for g in self.free() {
            if self.leader.get(&g.group) != Some(&hot) {
                continue;
            }
            let delta = g.as_leader.minus(g.as_follower);
            for to in self.voters.get(&g.group).into_iter().flatten() {
                if *to == hot || !self.live(*to) {
                    continue;
                }
                let Some((before, after, receiver)) = self.relief(hot, *to, delta) else {
                    continue;
                };
                let key = (before.saturating_sub(after), std::cmp::Reverse(receiver));
                if best.as_ref().is_none_or(|(k, _)| key > *k) {
                    best = Some((
                        key,
                        RebalanceAction::TransferLeader {
                            group: g.group,
                            from: hot,
                            to: *to,
                        },
                    ));
                }
            }
        }
        best.map(|(_, action)| action)
    }

    fn best_move(
        &self,
        hot: NodeId,
        policy: Policy,
        held_groups: &mut BTreeSet<GroupId>,
        held: &mut Vec<Held>,
    ) -> Option<RebalanceAction> {
        let window_ms = policy.window.as_millis();
        let mut best: Option<(u128, RebalanceAction)> = None;
        for g in self.free() {
            let Some(voters) = self.voters.get(&g.group) else {
                continue;
            };
            if !voters.contains(&hot) || self.leader.get(&g.group) == Some(&hot) {
                continue;
            }
            if let Some(down) = voters.iter().find(|v| !self.live(**v)) {
                if held_groups.insert(g.group) {
                    held.push(Held::Degraded {
                        group: g.group,
                        down: *down,
                    });
                }
                continue;
            }
            for to in self.nodes.values().filter(|n| n.live) {
                if voters.contains(&to.node) || !self.keeps_fates(voters, hot, to, policy.level) {
                    continue;
                }
                let Some((before, after, _)) = self.relief(hot, to.node, g.as_follower) else {
                    continue;
                };
                let benefit = u128::from(before.saturating_sub(after)).saturating_mul(window_ms);
                let Some(cost) = self.copy_cost(hot, to, g.bytes) else {
                    continue;
                };
                let Some(gain) = benefit.checked_sub(cost).filter(|gain| *gain > 0) else {
                    continue;
                };
                if best.as_ref().is_none_or(|(k, _)| gain > *k) {
                    best = Some((
                        gain,
                        RebalanceAction::MoveReplica {
                            group: g.group,
                            from: hot,
                            to: to.node,
                            bytes: g.bytes,
                        },
                    ));
                }
            }
        }
        best.map(|(_, action)| action)
    }

    /// Whether `voters` with `from` swapped for `to` share no fate at `level`.
    fn keeps_fates(
        &self,
        voters: &[NodeId],
        from: NodeId,
        to: &NodeState,
        level: DomainKind,
    ) -> bool {
        let mut after: Vec<(NodeId, FailureDomain)> = voters
            .iter()
            .filter(|v| **v != from)
            .filter_map(|v| self.nodes.get(v).map(|n| (n.node, n.domain)))
            .collect();
        after.push((to.node, to.domain));
        verify_fate_disjoint(&after, level).is_ok()
    }

    /// The copy of `bytes` from `from` to `to` as parts-per-million-milliseconds of the path it
    /// fills: the slowest of the sender's NIC, the receiver's NIC and the receiver's NVMe.
    fn copy_cost(&self, from: NodeId, to: &NodeState, bytes: u64) -> Option<u128> {
        let sender = self.nodes.get(&from)?;
        let path = sender
            .capacity
            .net_bytes_per_s
            .min(to.capacity.net_bytes_per_s)
            .min(to.capacity.nvme_bytes_per_s);
        u128::from(bytes)
            .checked_mul(u128::from(PPM))?
            .checked_mul(u128::from(MS_PER_S))?
            .checked_div(u128::from(path.get()))
    }

    /// The busiest group `hot` leads, split at its load's middle, when `hot` is past its
    /// measured capacity and nothing it holds could go elsewhere.
    fn split(&self, hot: NodeId) -> Option<RebalanceAction> {
        if u64::from(self.pressure(hot, self.load_of(hot))) <= PPM {
            return None;
        }
        self.free()
            .filter(|g| self.leader.get(&g.group) == Some(&hot))
            .filter_map(|g| {
                let cut = g.by_load.filter(|c| c.left > 0 && c.right > 0)?;
                Some((self.pressure(hot, g.as_leader), g.group, cut.at))
            })
            .max_by_key(|(pressure, group, _)| (*pressure, std::cmp::Reverse(*group)))
            .map(|(_, group, at)| RebalanceAction::SplitRange { group, at })
    }

    fn apply(&mut self, action: &RebalanceAction) {
        match *action {
            RebalanceAction::TransferLeader { group, from, to } => {
                if let Some(g) = self.groups.iter().find(|g| g.group == group) {
                    let delta = g.as_leader.minus(g.as_follower);
                    self.shift(from, to, delta);
                }
                self.leader.insert(group, to);
                self.used.insert(group);
            }
            RebalanceAction::MoveReplica {
                group, from, to, ..
            } => {
                if let Some(g) = self.groups.iter().find(|g| g.group == group) {
                    self.shift(from, to, g.as_follower);
                }
                if let Some(voters) = self.voters.get_mut(&group) {
                    for v in voters.iter_mut().filter(|v| **v == from) {
                        *v = to;
                    }
                }
                self.used.insert(group);
            }
            RebalanceAction::SplitRange { group, .. } => {
                self.used.insert(group);
            }
        }
    }

    fn shift(&mut self, from: NodeId, to: NodeId, usage: Usage) {
        if let Some(l) = self.load.get_mut(&from) {
            *l = l.minus(usage);
        }
        if let Some(l) = self.load.get_mut(&to) {
            *l = l.plus(usage);
        }
    }
}
