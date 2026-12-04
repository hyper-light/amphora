//! Detock's lane for one-shot transactions homed in several regions (Nguyen, Miller & Abadi,
//! "Detock: High Performance Multi-region Transactions at Scale", SIGMOD 2023; the concurrency
//! design's Phase 4 Item 4.3; CP-T1.11: AC-T1.11.3, AC-T1.11.4).
//!
//! A transaction is split into one piece per home region; each piece enters its home region's
//! [`RegionalLog`], and every region replicates every log. Each [`DetockReplica`] builds the same
//! dependency graph from the logs, an edge from the earlier to the later writer of a key in that
//! key's home log, and runs a transaction once every piece of it, and of everything it depends
//! on, has arrived. Two logs may order two transactions' pieces oppositely, a cycle: instead of
//! aborting one, every replica finds the cycle's strongly connected component (Tarjan, "Depth-First
//! Search and Linear Graph Algorithms", SIAM J. Comput. 1972, run on an explicit frame stack),
//! orders the components topologically and the members of each by [`TieKey`], one total order
//! everywhere: no aborts and no round trip between regions.
//!
//! The opportunistic timestamp ([`Rfc6298OwdEstimator::opportunistic_ts`]) holds a piece back
//! until every home region has likely received its transaction, so most logs agree and few cycles
//! form. It never decides correctness, only how often the cycle breaker runs.
//!
//! Waits close per transaction (the design's §5.1 Risk 5): a transaction needs only its own home
//! regions' pieces and the earlier writers of its own keys, so a transaction homed in `{US, EU}`
//! never waits on `AP`'s log, and a single-home one never waits on another region's. A piece late
//! past its learned straggler deadline ([`DetockReplica::stragglers`]) is refused to its client as
//! [`DetockError::Unavailable`] rather than left to hang, and new transactions homed in its region
//! are refused before any log takes them ([`TxnMeta::admit`]).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::replication::bounded_clock::{BoundedClock, TimeInterval};

/// A key's number. Its home region's log orders every write of it.
pub type Key = u64;

/// What the Detock lane refuses, and why.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DetockError {
    /// A region index past what a [`RegionSet`] holds, or past the regions configured.
    #[error("region {index} is past the {regions} regions configured")]
    NoSuchRegion { index: u32, regions: u32 },
    /// An edge naming a node the graph doesn't have.
    #[error("edge {from} -> {to} names a node past the graph's {nodes}")]
    EdgeOutOfRange { from: u32, to: u32, nodes: u32 },
    /// More nodes or edges than a `u32` index names.
    #[error("the graph's {what} pass what a u32 index names")]
    GraphTooLarge { what: &'static str },
    /// The opportunistic timestamp would pass the clock's range.
    #[error("timestamp {now} plus lookahead {lookahead} passes the clock's range")]
    ClockOverflow { now: u64, lookahead: u64 },
    /// A bounded table is full; the entry is refused, nothing already held is dropped.
    #[error("{what} holds its limit of {limit}; refused one more")]
    Full { what: &'static str, limit: usize },
    /// A piece in a log its transaction isn't homed in.
    #[error("transaction {txn}'s piece is in log {log}, not one of its homes")]
    NotHome { txn: u64, log: u32 },
    /// Two pieces of one transaction disagree on what the transaction is.
    #[error("transaction {txn}'s pieces disagree on its origin, timestamp or homes")]
    Mismatch { txn: u64 },
    /// A second piece of one transaction in the same log.
    #[error("transaction {txn} has a second piece in log {log}")]
    DuplicatePiece { txn: u64, log: u32 },
    /// The cycle breaker's scratch disagrees with its graph: a defect, refused rather than run.
    #[error("the cycle breaker's scratch fell out of step at node {node}")]
    OutOfStep { node: u32 },
    /// The transaction waits on `regions`' pieces past their learned straggler deadline, or is
    /// new and homed in such a region.
    #[error("transaction {txn} waits on regions {regions:?} past their learned straggler deadline")]
    Unavailable { txn: u64, regions: RegionSet },
}

/// A region's place among a cluster's regions, below [`RegionSet::CAPACITY`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegionIx(u8);

impl RegionIx {
    /// The region at `index`, refused past [`RegionSet::CAPACITY`].
    pub fn new(index: u32) -> Result<Self, DetockError> {
        let refused = DetockError::NoSuchRegion {
            index,
            regions: RegionSet::CAPACITY,
        };
        if index >= RegionSet::CAPACITY {
            return Err(refused);
        }
        u8::try_from(index).map(Self).map_err(|_| refused)
    }

    #[must_use]
    pub fn get(self) -> u32 {
        u32::from(self.0)
    }

    fn bit(self) -> u64 {
        1u64.checked_shl(self.get()).unwrap_or(0)
    }

    fn at(self) -> usize {
        usize::from(self.0)
    }
}

/// A set of regions as one word's bits: membership and subset tests are one instruction each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct RegionSet(u64);

impl RegionSet {
    /// The regions one set holds: the bits of its word.
    pub const CAPACITY: u32 = u64::BITS;

    #[must_use]
    pub fn of(regions: &[RegionIx]) -> Self {
        regions.iter().fold(Self::default(), |set, &r| set.with(r))
    }

    #[must_use]
    pub fn with(self, region: RegionIx) -> Self {
        Self(self.0 | region.bit())
    }

    #[must_use]
    pub fn contains(self, region: RegionIx) -> bool {
        self.0 & region.bit() != 0
    }

    #[must_use]
    pub fn is_subset(self, of: Self) -> bool {
        self.0 & !of.0 == 0
    }

    #[must_use]
    pub fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[must_use]
    pub fn intersection(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    #[must_use]
    pub fn len(self) -> u32 {
        self.0.count_ones()
    }

    #[must_use]
    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The set's regions, lowest index first.
    pub fn iter(self) -> impl Iterator<Item = RegionIx> {
        let mut rest = self.0;
        std::iter::from_fn(move || {
            if rest == 0 {
                return None;
            }
            let index = rest.trailing_zeros();
            rest &= rest.wrapping_sub(1);
            u8::try_from(index).ok().map(RegionIx)
        })
    }
}

/// One ordered region pair's one-way delay, smoothed as RFC 6298 §2 smooths a round trip.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Smoothed {
    mean: u64,
    deviation: u64,
}

/// Each ordered region pair's one-way delay in the hybrid logical clock's ticks, learned as TCP
/// learns a round trip (RFC 6298 §2, after Jacobson, "Congestion Avoidance and Control", SIGCOMM
/// 1988): the first sample seeds the mean and half of it the deviation (§2.2); each later one
/// moves the deviation by a quarter and the mean by an eighth (§2.3). The delay a piece is
/// unlikely to exceed is mean + 4 × deviation. The gains and the factor 4 are RFC 6298's.
#[derive(Debug, Clone)]
pub struct Rfc6298OwdEstimator {
    regions: u32,
    /// Row `from`, column `to`: `pairs[from * regions + to]`.
    pairs: Vec<Option<Smoothed>>,
}

impl Rfc6298OwdEstimator {
    /// An estimator over `regions` regions, refused past [`RegionSet::CAPACITY`].
    pub fn new(regions: u32) -> Result<Self, DetockError> {
        if regions > RegionSet::CAPACITY {
            return Err(DetockError::NoSuchRegion {
                index: regions,
                regions: RegionSet::CAPACITY,
            });
        }
        let cells = usize::try_from(regions)
            .ok()
            .and_then(|n| n.checked_mul(n))
            .ok_or(DetockError::Full {
                what: "the estimator's region pairs",
                limit: usize::MAX,
            })?;
        Ok(Self {
            regions,
            pairs: vec![None; cells],
        })
    }

    fn cell(&self, from: RegionIx, to: RegionIx) -> Result<usize, DetockError> {
        for region in [from, to] {
            if region.get() >= self.regions {
                return Err(DetockError::NoSuchRegion {
                    index: region.get(),
                    regions: self.regions,
                });
            }
        }
        let row = usize::try_from(self.regions)
            .ok()
            .and_then(|n| n.checked_mul(from.at()))
            .and_then(|row| row.checked_add(to.at()));
        row.ok_or(DetockError::NoSuchRegion {
            index: from.get(),
            regions: self.regions,
        })
    }

    /// Takes one measured one-way delay from `from` to `to`.
    pub fn observe(&mut self, from: RegionIx, to: RegionIx, owd: u64) -> Result<(), DetockError> {
        let cell = self.cell(from, to)?;
        let slot = self.pairs.get_mut(cell).ok_or(DetockError::NoSuchRegion {
            index: to.get(),
            regions: self.regions,
        })?;
        *slot = Some(match *slot {
            None => Smoothed {
                mean: owd,
                deviation: part(owd, 2),
            },
            Some(Smoothed { mean, deviation }) => Smoothed {
                deviation: deviation
                    .saturating_sub(part(deviation, 4))
                    .saturating_add(part(mean.abs_diff(owd), 4)),
                mean: mean
                    .saturating_sub(part(mean, 8))
                    .saturating_add(part(owd, 8)),
            },
        });
        Ok(())
    }

    /// The pair's learned delay, mean + 4 × deviation; none before its first sample.
    #[must_use]
    pub fn learned_owd(&self, from: RegionIx, to: RegionIx) -> Option<u64> {
        let cell = self.cell(from, to).ok()?;
        let Smoothed { mean, deviation } = (*self.pairs.get(cell)?)?;
        Some(mean.saturating_add(deviation.saturating_mul(4)))
    }

    /// The longest learned delay from `origin` to any of `homes` but itself. A pair not yet
    /// sampled adds none: the timestamp only makes cycles rarer, the cycle breaker keeps the
    /// order right without it.
    #[must_use]
    pub fn lookahead(&self, origin: RegionIx, homes: RegionSet) -> u64 {
        homes
            .iter()
            .filter(|&home| home != origin)
            .filter_map(|home| self.learned_owd(origin, home))
            .max()
            .unwrap_or(0)
    }

    /// Detock's opportunistic timestamp: `now` on the hybrid logical clock plus the lookahead.
    pub fn opportunistic_ts(
        &self,
        now: u64,
        origin: RegionIx,
        homes: RegionSet,
    ) -> Result<u64, DetockError> {
        let lookahead = self.lookahead(origin, homes);
        now.checked_add(lookahead)
            .ok_or(DetockError::ClockOverflow { now, lookahead })
    }

    /// Observes one cross-region delivery whose send and receive timestamps came from
    /// [`BoundedClock`] intervals: `received.latest_ns - sent.earliest_ns` is a safe upper bound
    /// on the one-way delay (`d + ε_send + ε_recv`) that widens automatically under clock
    /// uncertainty or disruption.
    pub fn observe_bounded(
        &mut self,
        from: RegionIx,
        to: RegionIx,
        sent: TimeInterval,
        received: TimeInterval,
    ) -> Result<u64, DetockError> {
        let upper_owd = received.latest_ns.saturating_sub(sent.earliest_ns);
        self.observe(from, to, upper_owd)?;
        Ok(upper_owd)
    }

    /// Detock's opportunistic timestamp derived from a lock-free [`BoundedClock`]: stamps at
    /// `bounds.latest_ns + lookahead_ns` so every home region waiting until its own
    /// `earliest_ns >= opportunistic_ts` satisfies causal wait (`true_time >= origin_true_time +
    /// lookahead`).
    pub fn opportunistic_ts_bounded(
        &self,
        clock: &dyn BoundedClock,
        origin: RegionIx,
        homes: RegionSet,
    ) -> Result<BoundedOpportunisticTs, DetockError> {
        let origin_bounds = clock.now_bounds();
        let lookahead_ns = self.lookahead(origin, homes);
        let opportunistic_ts = origin_bounds.latest_ns.checked_add(lookahead_ns).ok_or(
            DetockError::ClockOverflow {
                now: origin_bounds.latest_ns,
                lookahead: lookahead_ns,
            },
        )?;
        Ok(BoundedOpportunisticTs {
            origin_bounds,
            lookahead_ns,
            opportunistic_ts,
        })
    }
}

/// Opportunistic timestamp stamped from a [`BoundedClock`] uncertainty interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundedOpportunisticTs {
    pub origin_bounds: TimeInterval,
    pub lookahead_ns: u64,
    pub opportunistic_ts: u64,
}

/// `value / by`, RFC 6298's gains as integer division.
fn part(value: u64, by: u64) -> u64 {
    value.checked_div(by).unwrap_or(0)
}

/// The total order cycles break by: a transaction's opportunistic timestamp, then its origin
/// region, then its id. Every replica sees the same three, so every replica breaks a cycle alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TieKey {
    pub opportunistic_ts: u64,
    pub origin: RegionIx,
    pub txn_id: u64,
}

/// A dependency graph in compressed sparse rows: an edge `a -> b` means `a` runs before `b`, and
/// node `n`'s successors are `targets[offsets[n]..offsets[n + 1]]`.
#[derive(Debug, Default)]
pub struct DepGraph {
    keys: Vec<TieKey>,
    offsets: Vec<u32>,
    targets: Vec<u32>,
}

impl DepGraph {
    /// Refills the graph: node `n`'s tie key is `keys[n]`; `edges` is sorted in place. The
    /// buffers keep their room, so a refill no larger than an earlier one allocates nothing. A
    /// refusal leaves the graph empty.
    pub fn rebuild(
        &mut self,
        keys: &[TieKey],
        edges: &mut [(u32, u32)],
    ) -> Result<(), DetockError> {
        self.keys.clear();
        self.offsets.clear();
        self.targets.clear();
        let nodes =
            u32::try_from(keys.len()).map_err(|_| DetockError::GraphTooLarge { what: "nodes" })?;
        u32::try_from(edges.len()).map_err(|_| DetockError::GraphTooLarge { what: "edges" })?;
        if let Some(&(from, to)) = edges.iter().find(|&&(f, t)| f >= nodes || t >= nodes) {
            return Err(DetockError::EdgeOutOfRange { from, to, nodes });
        }
        edges.sort_unstable();
        self.keys.extend_from_slice(keys);
        let mut cursor = 0usize;
        for node in 0..nodes {
            self.offsets.push(edge_count(cursor)?);
            while let Some(&(from, to)) = edges.get(cursor) {
                if from != node {
                    break;
                }
                self.targets.push(to);
                cursor = cursor.saturating_add(1);
            }
        }
        self.offsets.push(edge_count(cursor)?);
        Ok(())
    }

    #[must_use]
    pub fn node_count(&self) -> u32 {
        u32::try_from(self.keys.len()).unwrap_or(u32::MAX)
    }

    /// The nodes `node` runs before; none for a node the graph doesn't have.
    #[must_use]
    pub fn successors(&self, node: u32) -> &[u32] {
        let at = |n: Option<u32>| n.and_then(|n| usize::try_from(n).ok());
        let start = at(slot_at(&self.offsets, node));
        let end = at(node
            .checked_add(1)
            .and_then(|next| slot_at(&self.offsets, next)));
        match (start, end) {
            (Some(start), Some(end)) => self.targets.get(start..end).unwrap_or(&[]),
            _ => &[],
        }
    }

    #[must_use]
    pub fn tie_key(&self, node: u32) -> Option<TieKey> {
        slot_at(&self.keys, node)
    }
}

fn edge_count(cursor: usize) -> Result<u32, DetockError> {
    u32::try_from(cursor).map_err(|_| DetockError::GraphTooLarge { what: "edges" })
}

fn slot_at<T: Copy>(slots: &[T], node: u32) -> Option<T> {
    usize::try_from(node)
        .ok()
        .and_then(|n| slots.get(n))
        .copied()
}

fn read<T: Copy>(slots: &[T], node: u32) -> Result<T, DetockError> {
    slot_at(slots, node).ok_or(DetockError::OutOfStep { node })
}

fn write<T>(slots: &mut [T], node: u32, value: T) -> Result<(), DetockError> {
    let slot = usize::try_from(node)
        .ok()
        .and_then(|n| slots.get_mut(n))
        .ok_or(DetockError::OutOfStep { node })?;
    *slot = value;
    Ok(())
}

/// Tarjan's strongly connected components with no recursion (CLAUDE.md §11): the depth-first
/// walk's call frames are `dfs_frames`, at most one per node, so a 50,000-node cycle needs no
/// more thread stack than a 2-node one. Every buffer is cleared and refilled in place: once warm
/// on a graph, a pass over one no larger allocates nothing.
#[derive(Debug, Default)]
pub struct IterativeSccScratch {
    /// A node's visit number, from 1; 0 while unvisited.
    index: Vec<u32>,
    lowlink: Vec<u32>,
    on_stack: Vec<bool>,
    tarjan_stack: Vec<u32>,
    /// The walk's frames: a node and the index of the next successor to look at.
    dfs_frames: Vec<(u32, usize)>,
    /// The components' members, component after component, in topological order.
    scc_members: Vec<u32>,
    /// Component `c` is `scc_members[scc_offsets[c]..scc_offsets[c + 1]]`.
    scc_offsets: Vec<u32>,
}

impl IterativeSccScratch {
    /// Finds `graph`'s strongly connected components. Afterwards [`Self::components`] walks them
    /// in topological order, sources first, each one's members sorted by [`TieKey`].
    pub fn condense(&mut self, graph: &DepGraph) -> Result<(), DetockError> {
        let nodes = graph.node_count();
        let len =
            usize::try_from(nodes).map_err(|_| DetockError::GraphTooLarge { what: "nodes" })?;
        self.index.clear();
        self.index.resize(len, 0);
        self.lowlink.clear();
        self.lowlink.resize(len, 0);
        self.on_stack.clear();
        self.on_stack.resize(len, false);
        self.tarjan_stack.clear();
        self.dfs_frames.clear();
        self.scc_members.clear();
        self.scc_offsets.clear();
        self.scc_offsets.push(0);
        let mut visited = 0u32;
        for root in 0..nodes {
            if read(&self.index, root)? != 0 {
                continue;
            }
            visited = self.visit(root, visited)?;
            while let Some(&(node, next)) = self.dfs_frames.last() {
                if let Some(&succ) = graph.successors(node).get(next) {
                    if let Some(frame) = self.dfs_frames.last_mut() {
                        frame.1 = next.saturating_add(1);
                    }
                    if read(&self.index, succ)? == 0 {
                        visited = self.visit(succ, visited)?;
                    } else if read(&self.on_stack, succ)? {
                        let reached = read(&self.index, succ)?;
                        self.lower(node, reached)?;
                    }
                    continue;
                }
                self.dfs_frames.pop();
                let low = read(&self.lowlink, node)?;
                if let Some(&(parent, _)) = self.dfs_frames.last() {
                    self.lower(parent, low)?;
                }
                if low == read(&self.index, node)? {
                    self.pop_component(node)?;
                }
            }
        }
        self.turn_topological(graph)
    }

    fn visit(&mut self, node: u32, visited: u32) -> Result<u32, DetockError> {
        let order = visited
            .checked_add(1)
            .ok_or(DetockError::GraphTooLarge { what: "nodes" })?;
        write(&mut self.index, node, order)?;
        write(&mut self.lowlink, node, order)?;
        write(&mut self.on_stack, node, true)?;
        self.tarjan_stack.push(node);
        self.dfs_frames.push((node, 0));
        Ok(order)
    }

    fn lower(&mut self, node: u32, candidate: u32) -> Result<(), DetockError> {
        let low = read(&self.lowlink, node)?;
        write(&mut self.lowlink, node, low.min(candidate))
    }

    fn pop_component(&mut self, root: u32) -> Result<(), DetockError> {
        while let Some(member) = self.tarjan_stack.pop() {
            write(&mut self.on_stack, member, false)?;
            self.scc_members.push(member);
            if member == root {
                let end = u32::try_from(self.scc_members.len())
                    .map_err(|_| DetockError::GraphTooLarge { what: "nodes" })?;
                self.scc_offsets.push(end);
                return Ok(());
            }
        }
        Err(DetockError::OutOfStep { node: root })
    }

    /// Tarjan emits a component only after every component it reaches: reverse topological order.
    /// Reversing the members and mirroring the offsets turns it around in place.
    fn turn_topological(&mut self, graph: &DepGraph) -> Result<(), DetockError> {
        let total = u32::try_from(self.scc_members.len())
            .map_err(|_| DetockError::GraphTooLarge { what: "nodes" })?;
        self.scc_members.reverse();
        self.scc_offsets.reverse();
        for offset in &mut self.scc_offsets {
            *offset = total
                .checked_sub(*offset)
                .ok_or(DetockError::OutOfStep { node: *offset })?;
        }
        for bounds in self.scc_offsets.windows(2) {
            let (Some(&start), Some(&end)) = (bounds.first(), bounds.get(1)) else {
                continue;
            };
            let range = usize::try_from(start).unwrap_or(usize::MAX)
                ..usize::try_from(end).unwrap_or(usize::MAX);
            let members = self
                .scc_members
                .get_mut(range)
                .ok_or(DetockError::OutOfStep { node: start })?;
            members.sort_unstable_by_key(|&node| graph.tie_key(node));
        }
        Ok(())
    }

    /// The components found by the last [`Self::condense`], in topological order.
    pub fn components(&self) -> impl Iterator<Item = &[u32]> {
        self.scc_offsets.windows(2).filter_map(|bounds| {
            let start = usize::try_from(*bounds.first()?).ok()?;
            let end = usize::try_from(*bounds.get(1)?).ok()?;
            self.scc_members.get(start..end)
        })
    }

    /// The execution order every replica computes alike: the components in topological order,
    /// each cycle broken by [`TieKey`]. No transaction is aborted.
    pub fn linearize_abort_free(
        &mut self,
        graph: &DepGraph,
        out_order: &mut Vec<u32>,
    ) -> Result<(), DetockError> {
        self.condense(graph)?;
        out_order.clear();
        for component in self.components() {
            out_order.extend_from_slice(component);
        }
        Ok(())
    }

    /// The bytes the scratch holds reserved, to charge to a memory budget.
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        let bytes = |capacity: usize, size: usize| capacity.saturating_mul(size);
        [
            bytes(self.index.capacity(), std::mem::size_of::<u32>()),
            bytes(self.lowlink.capacity(), std::mem::size_of::<u32>()),
            bytes(self.on_stack.capacity(), std::mem::size_of::<bool>()),
            bytes(self.tarjan_stack.capacity(), std::mem::size_of::<u32>()),
            bytes(
                self.dfs_frames.capacity(),
                std::mem::size_of::<(u32, usize)>(),
            ),
            bytes(self.scc_members.capacity(), std::mem::size_of::<u32>()),
            bytes(self.scc_offsets.capacity(), std::mem::size_of::<u32>()),
        ]
        .into_iter()
        .fold(0usize, usize::saturating_add)
    }
}

/// What a multi-home transaction is, the same in each of its pieces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TxnMeta {
    pub id: u64,
    pub origin: RegionIx,
    pub opportunistic_ts: u64,
    pub homes: RegionSet,
}

impl TxnMeta {
    /// Stamps a new multi-home transaction directly from a live [`BoundedClock`] and the learned
    /// cross-region one-way delay estimator.
    pub fn stamp_bounded(
        id: u64,
        origin: RegionIx,
        homes: RegionSet,
        owd: &Rfc6298OwdEstimator,
        clock: &dyn BoundedClock,
    ) -> Result<Self, DetockError> {
        let stamped = owd.opportunistic_ts_bounded(clock, origin, homes)?;
        Ok(Self {
            id,
            origin,
            opportunistic_ts: stamped.opportunistic_ts,
            homes,
        })
    }

    #[must_use]
    pub fn tie_key(&self) -> TieKey {
        TieKey {
            opportunistic_ts: self.opportunistic_ts,
            origin: self.origin,
            txn_id: self.id,
        }
    }

    /// Admits the transaction unless it is homed in a region `straggling` names
    /// ([`DetockReplica::stragglers`]): refused before any log takes a piece of it, it holds
    /// nothing anywhere. One homed only in reachable regions is admitted.
    pub fn admit(&self, straggling: RegionSet) -> Result<(), DetockError> {
        let blocked = self.homes.intersection(straggling);
        if blocked.is_empty() {
            return Ok(());
        }
        Err(DetockError::Unavailable {
            txn: self.id,
            regions: blocked,
        })
    }
}

/// A transaction's part in one home region's log: the keys it writes there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Piece {
    pub txn: TxnMeta,
    pub keys: Box<[Key]>,
}

/// A run of one region's log, numbered from 0 in its log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogBatch {
    pub log: RegionIx,
    pub seq: u64,
    pub pieces: Vec<Piece>,
}

/// One region's log: a piece waits until the region's clock reaches its transaction's
/// opportunistic timestamp, then enters the log in [`TieKey`] order. A piece arriving after its
/// timestamp enters with the next batch, after pieces already logged: the inversion the cycle
/// breaker undoes. The log knows a transaction by its id while it holds its piece back and while
/// the piece is among the last `limit` it logged, and refuses a second piece of one it knows,
/// whatever that piece's timestamp.
#[derive(Debug)]
pub struct RegionalLog {
    region: RegionIx,
    held: BTreeMap<TieKey, Piece>,
    limit: usize,
    next_seq: u64,
    /// The transactions of the held pieces and of the last `limit` pieces logged.
    known: BTreeSet<u64>,
    /// The transactions of the last `limit` pieces logged, oldest first.
    logged: VecDeque<u64>,
}

impl RegionalLog {
    /// A log holding at most `limit` pieces back and knowing the last `limit` it logged.
    #[must_use]
    pub fn new(region: RegionIx, limit: usize) -> Self {
        Self {
            region,
            held: BTreeMap::new(),
            limit,
            next_seq: 0,
            known: BTreeSet::new(),
            logged: VecDeque::new(),
        }
    }

    /// Takes a piece for this region, late or not; refused when it isn't homed here, the log
    /// knows its transaction (it holds a piece of it or logged one among its last `limit`), or the
    /// log holds `limit` pieces back.
    pub fn receive(&mut self, piece: Piece) -> Result<(), DetockError> {
        if !piece.txn.homes.contains(self.region) {
            return Err(DetockError::NotHome {
                txn: piece.txn.id,
                log: self.region.get(),
            });
        }
        if self.known.contains(&piece.txn.id) {
            return Err(DetockError::DuplicatePiece {
                txn: piece.txn.id,
                log: self.region.get(),
            });
        }
        if self.held.len() >= self.limit {
            return Err(DetockError::Full {
                what: "a regional log's held pieces",
                limit: self.limit,
            });
        }
        self.known.insert(piece.txn.id);
        self.held.insert(piece.txn.tie_key(), piece);
        Ok(())
    }

    /// Closes the next batch at the region's clock `now`: every held piece whose timestamp has
    /// come, in tie order.
    pub fn close(&mut self, now: u64) -> LogBatch {
        let later = match now.checked_add(1) {
            Some(after) => self.held.split_off(&TieKey {
                opportunistic_ts: after,
                origin: RegionIx(0),
                txn_id: 0,
            }),
            None => BTreeMap::new(),
        };
        let due = std::mem::replace(&mut self.held, later);
        for key in due.keys() {
            self.remember(key.txn_id);
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        LogBatch {
            log: self.region,
            seq,
            pieces: due.into_values().collect(),
        }
    }

    /// Remaining causal wait in nanoseconds before the earliest held piece's opportunistic
    /// timestamp is guaranteed elapsed (`clock.now_bounds().earliest_ns >= opportunistic_ts`).
    /// Returns `0` when no pieces are held or the earliest piece is ready to close.
    #[must_use]
    pub fn causal_wait_ns(&self, clock: &dyn BoundedClock) -> u64 {
        let Some(first) = self.held.keys().next() else {
            return 0;
        };
        let bounds = clock.now_bounds();
        first.opportunistic_ts.saturating_sub(bounds.earliest_ns)
    }

    /// Closes the next batch using a [`BoundedClock`]'s conservative lower bound (`earliest_ns`),
    /// guaranteeing every closed piece's opportunistic timestamp has causally elapsed in real time.
    pub fn close_bounded(&mut self, clock: &dyn BoundedClock) -> LogBatch {
        let bounds = clock.now_bounds();
        self.close(bounds.earliest_ns)
    }

    /// Closes the next batch using a [`BoundedClock`] with explicit disruption fallback: when
    /// `disrupted` is `false`, closes at `earliest_ns` (strict causal wait); when `disrupted` is
    /// `true`, flushes all currently held pieces immediately in [`TieKey`] order (`u64::MAX`
    /// cutoff) so a frozen or disrupted wall clock never stalls batching while Tarjan SCC
    /// preserves deterministic abort-free ordering across all replicas.
    pub fn close_bounded_with_fallback(
        &mut self,
        clock: &dyn BoundedClock,
        disrupted: bool,
    ) -> LogBatch {
        if disrupted {
            self.close(u64::MAX)
        } else {
            self.close_bounded(clock)
        }
    }

    /// Notes `txn`'s piece logged, forgetting the oldest logged past the last `limit`.
    fn remember(&mut self, txn: u64) {
        self.logged.push_back(txn);
        while self.logged.len() > self.limit {
            let Some(forgotten) = self.logged.pop_front() else {
                break;
            };
            self.known.remove(&forgotten);
        }
    }
}

/// What became of a delivered batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// Taken into the graph, with any held batches it let follow.
    Applied,
    /// Ahead of its log's next batch: held until the gap fills.
    Held,
    /// Already taken: nothing changes.
    Duplicate,
}

/// A transaction the replica may run now, in the order it must run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ready {
    pub meta: TxnMeta,
    pub keys: Vec<Key>,
}

/// What a replica counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplicaCounts {
    pub executed: u64,
    /// Components of more than one transaction run: cycles broken with no abort.
    pub cycles_broken: u64,
    pub duplicates_ignored: u64,
}

/// Caller-set bounds of one replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaLimits {
    /// Transactions taken but not yet run; also how many of each log's last pieces the replica
    /// remembers, to tell a repeat of one from a new piece.
    pub pending_txns: usize,
    pub held_batches: usize,
}

/// What one log's piece of a transaction said: the transaction, and a digest of its keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SeenPiece {
    meta: TxnMeta,
    keys: u64,
}

impl SeenPiece {
    fn of(piece: &Piece) -> Self {
        Self {
            meta: piece.txn,
            keys: keys_digest(&piece.keys),
        }
    }
}

/// FNV-1a, 64-bit (Fowler, Noll & Vo; IETF draft-eastlake-fnv), over the keys' little-endian
/// bytes: one fixed function, so every replica, on any platform or toolchain, digests the same
/// keys alike. The offset basis and prime are the specification's 64-bit ones.
fn keys_digest(keys: &[Key]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    keys.iter()
        .flat_map(|key| key.to_le_bytes())
        .fold(OFFSET_BASIS, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(PRIME)
        })
}

/// One log's last pieces taken, at most `limit` of them, oldest first. Filled only as the log's
/// own batches are taken, in its order, so for any prefix whose repeats fall within `pending_txns`
/// what it holds when batch `seq` is checked follows from the log's batches before `seq` alone:
/// every replica holds the same, whatever it interleaved with other logs and whenever it ran what
/// was ready.
#[derive(Debug, Default)]
struct PerLogSeen {
    pieces: BTreeMap<u64, SeenPiece>,
    order: VecDeque<u64>,
}

impl PerLogSeen {
    fn get(&self, txn: u64) -> Option<SeenPiece> {
        self.pieces.get(&txn).copied()
    }

    /// Notes `txn`'s piece, which this table doesn't hold, forgetting the oldest past `limit`.
    fn record(&mut self, limit: usize, txn: u64, piece: SeenPiece) {
        if limit == 0 {
            return;
        }
        if self.order.len() >= limit
            && let Some(oldest) = self.order.pop_front()
        {
            self.pieces.remove(&oldest);
        }
        self.pieces.insert(txn, piece);
        self.order.push_back(txn);
    }
}

#[derive(Debug)]
struct PendingTxn {
    meta: TxnMeta,
    arrived: RegionSet,
    keys: Vec<Key>,
    /// Per arrived log, the `(start, end)` range in `keys` contributed by that log.
    log_key_spans: Vec<(RegionIx, usize, usize)>,
    preds: Vec<u64>,
}

impl PendingTxn {
    fn log_keys_match(&self, log: RegionIx, keys: &[Key]) -> bool {
        self.log_key_spans
            .iter()
            .find(|&&(entry_log, _, _)| entry_log == log)
            .is_some_and(|&(_, start, end)| self.keys.get(start..end) == Some(keys))
    }
}

/// One region's copy of the lane: it takes every log's batches, in any interleaving across logs,
/// and hands back transactions in an order whose effect is the same on every replica.
#[derive(Debug)]
pub struct DetockReplica {
    regions: u32,
    limits: ReplicaLimits,
    next_seq: Vec<u64>,
    held: BTreeMap<(RegionIx, u64), LogBatch>,
    pending: BTreeMap<u64, PendingTxn>,
    /// Per log, its last pieces taken: a repeat of one is skipped, never run twice, and a
    /// conflicting one refused, alike on every replica, pending or already run.
    seen_by_log: Vec<PerLogSeen>,
    /// Per log and key, the latest pending writer: the chain a key's writes run in.
    last_writer: BTreeMap<(RegionIx, Key), u64>,
    counts: ReplicaCounts,
    graph: DepGraph,
    scratch: IterativeSccScratch,
    node_ids: Vec<u64>,
    node_keys: Vec<TieKey>,
    edges: Vec<(u32, u32)>,
    tainted: Vec<bool>,
    runnable: Vec<u64>,
    /// Scratch for pieces accepted during one [`Self::take`], bounded by [`ReplicaLimits::pending_txns`].
    batch_seen: Vec<(u64, SeenPiece)>,
}

impl DetockReplica {
    /// A replica of `regions` logs, refused past [`RegionSet::CAPACITY`].
    pub fn new(regions: u32, limits: ReplicaLimits) -> Result<Self, DetockError> {
        if regions > RegionSet::CAPACITY {
            return Err(DetockError::NoSuchRegion {
                index: regions,
                regions: RegionSet::CAPACITY,
            });
        }
        let logs = usize::try_from(regions).map_err(|_| DetockError::NoSuchRegion {
            index: regions,
            regions: RegionSet::CAPACITY,
        })?;
        Ok(Self {
            regions,
            limits,
            next_seq: vec![0; logs],
            held: BTreeMap::new(),
            pending: BTreeMap::new(),
            seen_by_log: std::iter::repeat_with(PerLogSeen::default)
                .take(logs)
                .collect(),
            last_writer: BTreeMap::new(),
            counts: ReplicaCounts::default(),
            graph: DepGraph::default(),
            scratch: IterativeSccScratch::default(),
            node_ids: Vec::new(),
            node_keys: Vec::new(),
            edges: Vec::new(),
            tainted: Vec::new(),
            runnable: Vec::new(),
            batch_seen: Vec::new(),
        })
    }

    #[must_use]
    pub fn counts(&self) -> ReplicaCounts {
        self.counts
    }

    /// Transactions taken but not yet run.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// Refuses into `out`, at this replica's clock `now`, each pending transaction still missing
    /// a piece past its learned straggler deadline: its opportunistic timestamp, by which every
    /// home log has most likely taken the piece, plus the learned delay from that log to `here`
    /// ([`Rfc6298OwdEstimator::learned_owd`], RFC 6298's mean + 4 × deviation). A log with no
    /// sample to `here` sets no deadline. A refused transaction stays pending: a replica holding
    /// every piece runs it, so dropping it here could split the replicas, and it runs here too
    /// once the piece arrives. Returns the regions refused pieces wait on, for [`TxnMeta::admit`].
    pub fn stragglers(
        &self,
        now: u64,
        here: RegionIx,
        owd: &Rfc6298OwdEstimator,
        out: &mut Vec<DetockError>,
    ) -> RegionSet {
        out.clear();
        let mut straggling = RegionSet::default();
        for (&txn, pending) in &self.pending {
            let late = pending
                .meta
                .homes
                .iter()
                .filter(|&log| !pending.arrived.contains(log))
                .filter(|&log| {
                    owd.learned_owd(log, here)
                        .and_then(|delay| pending.meta.opportunistic_ts.checked_add(delay))
                        .is_some_and(|deadline| now > deadline)
                })
                .fold(RegionSet::default(), RegionSet::with);
            if !late.is_empty() {
                straggling = straggling.union(late);
                out.push(DetockError::Unavailable { txn, regions: late });
            }
        }
        straggling
    }

    /// Bounded-clock straggler detection: evaluates deadlines against `clock.now_bounds().earliest_ns`
    /// (the conservative real-time lower bound), so a `+500 ms` clock jump, expired lease, or
    /// `DISRUPTED` clock widening `uncertainty_ns` never produces false straggler timeouts.
    pub fn stragglers_bounded(
        &self,
        clock: &dyn BoundedClock,
        here: RegionIx,
        owd: &Rfc6298OwdEstimator,
        out: &mut Vec<DetockError>,
    ) -> RegionSet {
        let bounds = clock.now_bounds();
        self.stragglers(bounds.earliest_ns, here, owd, out)
    }

    /// Takes one batch of one log. Batches of a log apply in their order; one ahead of a gap is
    /// held, bounded by [`ReplicaLimits::held_batches`]. Held batches the gap's filling lets
    /// follow apply too while the replica has room; one it has none for stays held until
    /// [`Self::run_ready`] frees some, and the batch delivered is still [`Delivery::Applied`].
    pub fn deliver(&mut self, batch: LogBatch) -> Result<Delivery, DetockError> {
        let log = batch.log;
        let expected = self.next_seq_of(log)?;
        if batch.seq < expected || self.held.contains_key(&(log, batch.seq)) {
            self.counts.duplicates_ignored = self.counts.duplicates_ignored.saturating_add(1);
            return Ok(Delivery::Duplicate);
        }
        if batch.seq > expected {
            if self.held.len() >= self.limits.held_batches {
                return Err(DetockError::Full {
                    what: "a replica's held batches",
                    limit: self.limits.held_batches,
                });
            }
            self.held.insert((log, batch.seq), batch);
            return Ok(Delivery::Held);
        }
        self.check(&batch)?;
        self.take(batch)?;
        self.take_held(log)?;
        Ok(Delivery::Applied)
    }

    /// Applies `log`'s held batches from its next one on, each only once [`Self::check`] admits
    /// it: the first refused stays held.
    fn take_held(&mut self, log: RegionIx) -> Result<(), DetockError> {
        loop {
            let next = (log, self.next_seq_of(log)?);
            let Some(batch) = self.held.remove(&next) else {
                return Ok(());
            };
            if self.check(&batch).is_err() {
                self.held.insert(next, batch);
                return Ok(());
            }
            self.take(batch)?;
        }
    }

    fn next_seq_of(&self, log: RegionIx) -> Result<u64, DetockError> {
        self.next_seq
            .get(log.at())
            .copied()
            .ok_or(DetockError::NoSuchRegion {
                index: log.get(),
                regions: self.regions,
            })
    }

    fn seen_of(&self, log: RegionIx) -> Result<&PerLogSeen, DetockError> {
        self.seen_by_log
            .get(log.at())
            .ok_or(DetockError::NoSuchRegion {
                index: log.get(),
                regions: self.regions,
            })
    }

    /// Refuses a batch the replica can't take whole: a piece not homed in the log, mismatched,
    /// conflicting, or repeated within the same batch, and then one past the pending limit, so
    /// every replica gives a bad piece the same answer however full it is. Nothing changes either
    /// way.
    fn check(&mut self, batch: &LogBatch) -> Result<(), DetockError> {
        let log = batch.log;
        for piece in &batch.pieces {
            self.check_piece(log, piece)?;
        }
        self.node_ids.clear();
        self.node_ids
            .extend(batch.pieces.iter().map(|piece| piece.txn.id));
        self.node_ids.sort_unstable();
        if let Some(pair) = self
            .node_ids
            .windows(2)
            .find(|pair| pair.first() == pair.get(1))
        {
            return Err(DetockError::DuplicatePiece {
                txn: pair.first().copied().unwrap_or_default(),
                log: log.get(),
            });
        }
        let seen = self.seen_of(log)?;
        let new_pieces = batch
            .pieces
            .iter()
            .filter(|piece| {
                !self.pending.contains_key(&piece.txn.id) && seen.get(piece.txn.id).is_none()
            })
            .count();
        if self.pending.len().saturating_add(new_pieces) > self.limits.pending_txns {
            return Err(DetockError::Full {
                what: "a replica's pending transactions",
                limit: self.limits.pending_txns,
            });
        }
        Ok(())
    }

    /// Takes a batch [`Self::check`] admitted into the graph: the log's next. A piece the log
    /// already gave, met again, is skipped.
    fn take(&mut self, batch: LogBatch) -> Result<(), DetockError> {
        let log = batch.log;
        let Self {
            regions,
            limits,
            next_seq,
            pending,
            seen_by_log,
            last_writer,
            counts,
            batch_seen,
            ..
        } = self;
        let (Some(seen), Some(slot)) = (seen_by_log.get_mut(log.at()), next_seq.get_mut(log.at()))
        else {
            return Err(DetockError::NoSuchRegion {
                index: log.get(),
                regions: *regions,
            });
        };
        let pre_seen: &PerLogSeen = seen;
        batch_seen.clear();
        for piece in batch.pieces {
            let id = piece.txn.id;
            if pre_seen.get(id).is_some()
                || pending
                    .get(&id)
                    .is_some_and(|known| known.arrived.contains(log))
            {
                counts.duplicates_ignored = counts.duplicates_ignored.saturating_add(1);
                continue;
            }
            let mut preds = Vec::new();
            for &key in piece.keys.iter() {
                if let Some(prev) = last_writer.insert((log, key), id)
                    && prev != id
                    && pending.contains_key(&prev)
                {
                    preds.push(prev);
                }
            }
            batch_seen.push((id, SeenPiece::of(&piece)));
            let entry = pending.entry(id).or_insert_with(|| PendingTxn {
                meta: piece.txn,
                arrived: RegionSet::default(),
                keys: Vec::new(),
                log_key_spans: Vec::new(),
                preds: Vec::new(),
            });
            entry.arrived = entry.arrived.with(log);
            let start = entry.keys.len();
            entry.keys.extend_from_slice(&piece.keys);
            let end = entry.keys.len();
            entry.log_key_spans.push((log, start, end));
            entry.preds.extend(preds);
        }
        for (id, seen_piece) in batch_seen.drain(..) {
            seen.record(limits.pending_txns, id, seen_piece);
        }
        *slot = slot.saturating_add(1);
        Ok(())
    }

    /// A piece the log gave among its last pieces is judged by what that piece said alone; any
    /// other by the pending transaction it would join.
    fn check_piece(&self, log: RegionIx, piece: &Piece) -> Result<(), DetockError> {
        let txn = piece.txn.id;
        if !piece.txn.homes.contains(log) {
            return Err(DetockError::NotHome {
                txn,
                log: log.get(),
            });
        }
        if let Some(seen) = self.seen_of(log)?.get(txn) {
            if seen.meta != piece.txn {
                return Err(DetockError::Mismatch { txn });
            }
            if seen.keys != keys_digest(&piece.keys) {
                return Err(DetockError::DuplicatePiece {
                    txn,
                    log: log.get(),
                });
            }
            return Ok(());
        }
        if let Some(known) = self.pending.get(&txn) {
            if known.meta != piece.txn {
                return Err(DetockError::Mismatch { txn });
            }
            if known.arrived.contains(log) && !known.log_keys_match(log, &piece.keys) {
                return Err(DetockError::DuplicatePiece {
                    txn,
                    log: log.get(),
                });
            }
        }
        Ok(())
    }

    /// Hands back, into `out`, every pending transaction that may run now, in run order: a
    /// component runs once each member has every piece and nothing it depends on waits. The room
    /// they leave takes held batches that were waiting on it, whose transactions the next call
    /// hands back.
    pub fn run_ready(&mut self, out: &mut Vec<Ready>) -> Result<(), DetockError> {
        out.clear();
        self.node_ids.clear();
        self.node_keys.clear();
        self.edges.clear();
        for (&id, txn) in &self.pending {
            self.node_ids.push(id);
            self.node_keys.push(txn.meta.tie_key());
        }
        for (to, txn) in self.pending.values().enumerate() {
            let to = u32::try_from(to).map_err(|_| DetockError::GraphTooLarge { what: "nodes" })?;
            for pred in &txn.preds {
                if let Ok(from) = self.node_ids.binary_search(pred) {
                    let from = u32::try_from(from)
                        .map_err(|_| DetockError::GraphTooLarge { what: "nodes" })?;
                    self.edges.push((from, to));
                }
            }
        }
        self.graph.rebuild(&self.node_keys, &mut self.edges)?;
        self.scratch.condense(&self.graph)?;
        self.tainted.clear();
        self.tainted.resize(self.node_ids.len(), false);
        self.runnable.clear();
        for component in self.scratch.components() {
            let mut blocked = false;
            for &node in component {
                let id = read(&self.node_ids, node)?;
                let complete = self
                    .pending
                    .get(&id)
                    .is_some_and(|txn| txn.meta.homes.is_subset(txn.arrived));
                blocked = blocked || !complete || read(&self.tainted, node)?;
            }
            if blocked {
                for &node in component {
                    for &succ in self.graph.successors(node) {
                        write(&mut self.tainted, succ, true)?;
                    }
                }
                continue;
            }
            if component.len() > 1 {
                self.counts.cycles_broken = self.counts.cycles_broken.saturating_add(1);
            }
            for &node in component {
                self.runnable.push(read(&self.node_ids, node)?);
            }
        }
        for id in &self.runnable {
            let Some(txn) = self.pending.remove(id) else {
                return Err(DetockError::OutOfStep { node: 0 });
            };
            for log in txn.meta.homes.iter() {
                for &key in &txn.keys {
                    if self.last_writer.get(&(log, key)) == Some(id) {
                        self.last_writer.remove(&(log, key));
                    }
                }
            }
            self.counts.executed = self.counts.executed.saturating_add(1);
            out.push(Ready {
                meta: txn.meta,
                keys: txn.keys,
            });
        }
        if !self.runnable.is_empty() {
            for index in 0..self.regions {
                self.take_held(RegionIx::new(index)?)?;
            }
        }
        Ok(())
    }
}
