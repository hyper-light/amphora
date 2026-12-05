//! Fate-disjoint copysets (docs/design/DISTRIBUTED.md, item 14.3; Cidon, Rumble, Stutsman, Katti,
//! Ousterhout and Rosenblum, "Copysets: Reducing the Frequency of Data Loss in Cloud Storage",
//! USENIX ATC 2013).
//!
//! A cell's nodes are cut into copysets: sets of `width` nodes (a Raft group's `R`, or an erasure
//! stripe's `k + m` chunks) no two of which share a fate at the level asked. Every group or stripe
//! is placed on one whole copyset, so data is lost only when a whole copyset fails at once, and the
//! number of copysets, not the number of groups, sets how likely that is.
//!
//! The copysets come from Copyset Replication's permutation phase: `P` random permutations of the
//! nodes, each cut into copysets of `width`, with `P = max_peers / (width - 1)`. A node is in at
//! most one copyset of each permutation, so it shares copysets with at most
//! `P × (width - 1) <= max_peers` other nodes: its scatter width `S`, in the paper's terms, is
//! bounded by the liveness pairs the node may keep (`hyper_liveness::Settings::max_peers`: "the
//! nodes placement lets it share groups with"), however many nodes the cell has. `P` is the largest
//! that bound allows, since in the paper a wider scatter recovers a lost node from more peers at
//! once.
//!
//! Each permutation is cut so a copyset never takes two nodes of one failure domain: the domains
//! with the most nodes left give one node each (largest first forms the most whole copysets), and a
//! node left over in one permutation is first of its domain in the next, so every node ends in a
//! copyset or the generator refuses. Placement fails closed: where the cell has too few distinct
//! domains, it refuses with the two nodes that would have to share a fate, never placing them.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use crate::reshard::{NodeId, position_of};

/// Where a node sits, by what can fail together: its region, availability zone, rack and host,
/// and the switch (ToR, power PDU or CXL switch) it hangs off, which may span racks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FailureDomain {
    pub region: u32,
    pub az: u32,
    pub rack: u32,
    pub host: u64,
    pub switch_fate_id: u32,
}

/// A level of fate, finest first. Disjoint at a level means disjoint at every finer one too, and
/// at [`DomainKind::Switch`] and above, no two members behind one switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DomainKind {
    Host,
    Switch,
    Rack,
    Az,
    Region,
}

/// Why a placement was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PlacementViolation {
    /// Two members would share a fate at `domain_kind`.
    #[error("nodes {node_a:?} and {node_b:?} share a {domain_kind:?}")]
    SharedFate {
        domain_kind: DomainKind,
        node_a: NodeId,
        node_b: NodeId,
    },
    /// A copyset of no members.
    #[error("a copyset needs at least one member")]
    EmptyWidth,
    /// A node listed more than once.
    #[error("node {node:?} is listed twice")]
    DuplicateNode { node: NodeId },
    /// `max_peers` is below the `width - 1` peers one copyset gives each member.
    #[error("max_peers {max_peers} is below the {needed} peers one copyset of the width gives")]
    PeerCapBelowWidth { max_peers: usize, needed: usize },
    /// After every permutation, `node` was in no copyset: its domain had more nodes than the
    /// other domains could pair with.
    #[error("node {node:?} is in no copyset")]
    Uncovered { node: NodeId },
    /// Fewer nodes than one copyset's width, each on its own fate.
    #[error("a copyset of {width} needs {width} nodes; the cell has {nodes}")]
    TooFewNodes { width: usize, nodes: usize },
    /// No copyset to place on.
    #[error("no copysets")]
    NoCopysets,
}

/// The finest level at which `a` and `b` share a fate, judged at `level`; `None` if they are
/// disjoint there.
#[must_use]
pub fn shared_fate(a: &FailureDomain, b: &FailureDomain, level: DomainKind) -> Option<DomainKind> {
    let region = a.region == b.region;
    let az = region && a.az == b.az;
    let rack = az && a.rack == b.rack;
    let host = rack && a.host == b.host;
    if level >= DomainKind::Region && region {
        Some(DomainKind::Region)
    } else if level >= DomainKind::Az && az {
        Some(DomainKind::Az)
    } else if level >= DomainKind::Rack && rack {
        Some(DomainKind::Rack)
    } else if level >= DomainKind::Switch && a.switch_fate_id == b.switch_fate_id {
        Some(DomainKind::Switch)
    } else if host {
        Some(DomainKind::Host)
    } else {
        None
    }
}

/// Fail-closed placement check: no two of `replicas` share a fate at `required`.
///
/// # Errors
/// [`PlacementViolation::SharedFate`] naming the first pair, in order, that does.
pub fn verify_fate_disjoint(
    replicas: &[(NodeId, FailureDomain)],
    required: DomainKind,
) -> Result<(), PlacementViolation> {
    for (i, (node_a, a)) in replicas.iter().enumerate() {
        for (node_b, b) in replicas.iter().skip(i.saturating_add(1)) {
            if let Some(domain_kind) = shared_fate(a, b, required) {
                return Err(PlacementViolation::SharedFate {
                    domain_kind,
                    node_a: *node_a,
                    node_b: *node_b,
                });
            }
        }
    }
    Ok(())
}

/// What to generate: copysets of `width` members, disjoint at `level`, each node sharing copysets
/// with at most `max_peers` others, permuted from `seed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopysetSpec {
    pub width: usize,
    pub level: DomainKind,
    pub max_peers: usize,
    pub seed: u64,
}

/// A cell's copysets, `width` members each, stored end to end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Copysets {
    width: usize,
    members: Vec<NodeId>,
}

impl Copysets {
    /// The copysets of `nodes` under `spec`.
    ///
    /// # Errors
    /// [`PlacementViolation::SharedFate`] when the nodes have fewer than `width` distinct domains
    /// at `spec.level`, naming two nodes of one domain that a copyset would have to take; and the
    /// other [`PlacementViolation`]s for a spec no cell can meet.
    pub fn generate(
        nodes: &[(NodeId, FailureDomain)],
        spec: CopysetSpec,
    ) -> Result<Self, PlacementViolation> {
        let peers_each = spec
            .width
            .checked_sub(1)
            .ok_or(PlacementViolation::EmptyWidth)?;
        let permutations = match peers_each {
            0 => 1,
            n => spec.max_peers.checked_div(n).unwrap_or(0),
        };
        if permutations == 0 {
            return Err(PlacementViolation::PeerCapBelowWidth {
                max_peers: spec.max_peers,
                needed: peers_each,
            });
        }
        let mut domains: BTreeMap<DomainKey, Vec<(NodeId, FailureDomain)>> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for (node, domain) in nodes {
            if !seen.insert(*node) {
                return Err(PlacementViolation::DuplicateNode { node: *node });
            }
            domains
                .entry(DomainKey::of(domain, spec.level))
                .or_default()
                .push((*node, *domain));
        }
        if domains.len() < spec.width {
            return Err(too_few_domains(&domains, spec));
        }
        let pools: Vec<Vec<(NodeId, FailureDomain)>> = domains.into_values().collect();
        let mut rng = SplitMix64(spec.seed);
        let mut members = Vec::new();
        let mut carry: BTreeSet<NodeId> = BTreeSet::new();
        for _ in 0..permutations {
            carry = permute(&pools, &carry, spec, &mut rng, &mut members);
        }
        let placed: BTreeSet<NodeId> = members.iter().copied().collect();
        if let Some(node) = seen.iter().find(|n| !placed.contains(n)) {
            return Err(PlacementViolation::Uncovered { node: *node });
        }
        Ok(Self {
            width: spec.width,
            members,
        })
    }

    /// Members per copyset.
    #[must_use]
    pub fn width(&self) -> usize {
        self.width
    }

    /// How many copysets there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.members.len().checked_div(self.width).unwrap_or(0)
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Every copyset, in the order generated.
    pub fn iter(&self) -> impl Iterator<Item = &[NodeId]> {
        self.members.chunks_exact(self.width.max(1))
    }

    /// The copyset a group or stripe keyed `key` is placed on: its key's position
    /// ([`position_of`]) reduced onto the copysets by multiply-shift (Lemire, "Fast Random Integer
    /// Generation in an Interval", ACM TOMACS 2019), so the same key always lands on the same one.
    ///
    /// # Errors
    /// [`PlacementViolation::NoCopysets`] when there are none.
    pub fn place(&self, key: u64) -> Result<&[NodeId], PlacementViolation> {
        let index = below(position_of(&key.to_le_bytes()), self.len())
            .ok_or(PlacementViolation::NoCopysets)?;
        self.iter().nth(index).ok_or(PlacementViolation::NoCopysets)
    }

    /// Each node's peers: the other nodes it shares at least one copyset with, which are the
    /// liveness pairs it keeps.
    #[must_use]
    pub fn peers(&self) -> BTreeMap<NodeId, BTreeSet<NodeId>> {
        let mut peers: BTreeMap<NodeId, BTreeSet<NodeId>> = BTreeMap::new();
        for set in self.iter() {
            for node in set {
                let mine = peers.entry(*node).or_default();
                mine.extend(set.iter().filter(|other| *other != node));
            }
        }
        peers
    }
}

/// A domain's identity at a level: the fields that level and the ones above it name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct DomainKey(u32, u32, u32, u64);

impl DomainKey {
    fn of(d: &FailureDomain, level: DomainKind) -> Self {
        match level {
            DomainKind::Region => Self(d.region, 0, 0, 0),
            DomainKind::Az => Self(d.region, d.az, 0, 0),
            DomainKind::Rack => Self(d.region, d.az, d.rack, 0),
            DomainKind::Switch => Self(d.switch_fate_id, 0, 0, 0),
            DomainKind::Host => Self(d.region, d.az, d.rack, d.host),
        }
    }
}

/// The refusal for a cell with fewer distinct domains than a copyset's width: by pigeonhole a
/// copyset would take two nodes of one domain, so name the first two of the largest; with no
/// domain holding two, there are fewer nodes than the width.
fn too_few_domains(
    domains: &BTreeMap<DomainKey, Vec<(NodeId, FailureDomain)>>,
    spec: CopysetSpec,
) -> PlacementViolation {
    let largest = domains.values().max_by_key(|pool| pool.len());
    let mut nodes = largest.into_iter().flatten();
    match (nodes.next(), nodes.next()) {
        (Some((node_a, a)), Some((node_b, b))) => PlacementViolation::SharedFate {
            domain_kind: shared_fate(a, b, spec.level).unwrap_or(spec.level),
            node_a: *node_a,
            node_b: *node_b,
        },
        _ => PlacementViolation::TooFewNodes {
            width: spec.width,
            nodes: domains.len(),
        },
    }
}

/// One permutation: each domain's nodes in a random order, last carried first; copysets cut from
/// the domains with the most nodes left until fewer than `width` fate-disjoint nodes remain.
/// Returns the nodes left over, to go first in the next.
fn permute(
    pools: &[Vec<(NodeId, FailureDomain)>],
    carry: &BTreeSet<NodeId>,
    spec: CopysetSpec,
    rng: &mut SplitMix64,
    members: &mut Vec<NodeId>,
) -> BTreeSet<NodeId> {
    let mut stacks: Vec<Vec<(NodeId, FailureDomain)>> = pools
        .iter()
        .map(|pool| {
            let mut keyed: Vec<(bool, u64, (NodeId, FailureDomain))> = pool
                .iter()
                .map(|entry| (!carry.contains(&entry.0), rng.next(), *entry))
                .collect();
            // Popped from the back: carried nodes last in the stack, so first out.
            keyed.sort_unstable_by_key(|(fresh, key, (node, _))| (Reverse(*fresh), *key, *node));
            keyed.into_iter().map(|(_, _, entry)| entry).collect()
        })
        .collect();
    let mut heap: BinaryHeap<(usize, u64, usize)> = stacks
        .iter()
        .enumerate()
        .map(|(index, stack)| (stack.len(), rng.next(), index))
        .filter(|(len, _, _)| *len > 0)
        .collect();
    // Each round but the last takes `width` nodes: at most one round a node.
    let rounds = stacks.iter().map(Vec::len).sum::<usize>();
    for _ in 0..=rounds {
        let mut chosen: Vec<(usize, u64, usize)> = Vec::with_capacity(spec.width);
        let mut skipped: Vec<(usize, u64, usize)> = Vec::new();
        while chosen.len() < spec.width {
            let Some(top) = heap.pop() else { break };
            let candidate = stacks.get(top.2).and_then(|s| s.last());
            let fits = candidate.is_some_and(|(_, d)| {
                chosen.iter().all(|c| {
                    stacks
                        .get(c.2)
                        .and_then(|s| s.last())
                        .is_some_and(|(_, other)| shared_fate(d, other, spec.level).is_none())
                })
            });
            if fits {
                chosen.push(top);
            } else {
                skipped.push(top);
            }
        }
        let whole = chosen.len() == spec.width;
        if whole {
            for (_, rank, index) in &chosen {
                if let Some(stack) = stacks.get_mut(*index)
                    && let Some((node, _)) = stack.pop()
                {
                    members.push(node);
                    if !stack.is_empty() {
                        heap.push((stack.len(), *rank, *index));
                    }
                }
            }
        } else {
            heap.extend(chosen);
        }
        heap.extend(skipped);
        if !whole {
            break;
        }
    }
    stacks.iter().flatten().map(|(node, _)| *node).collect()
}

/// `x` reduced onto `0..n` by multiply-shift; `None` for `n == 0`.
fn below(x: u64, n: usize) -> Option<usize> {
    let n = u64::try_from(n).ok().filter(|n| *n > 0)?;
    let wide = u128::from(x).checked_mul(u128::from(n))?;
    usize::try_from(wide.checked_shr(64)?).ok()
}

/// SplitMix64 (Steele, Lea and Flood, "Fast Splittable Pseudorandom Number Generators", OOPSLA
/// 2014, as Java's `SplittableRandom` and Vigna's `splitmix64.c` implement it; its gamma and
/// multipliers are theirs): integer-only, so a seed gives the same copysets on every platform.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}
