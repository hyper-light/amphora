//! Oze's multi-version serialization graph for long-running updaters
//! (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 7 Item 7.2).
//!
//! Precision locking, OCC and SSI refuse a long updater as soon as a short transaction overwrites
//! something it read, though most such overlaps leave a serial order intact. Oze (PVLDB 2025)
//! certifies the long updater on the multi-version serialization graph instead: a history is
//! serializable iff that graph is acyclic (Bernstein, Hadzilacos & Goodman, "Concurrency Control
//! and Recovery in Database Systems", 1987, Theorem 2.1; Adya, MIT PhD thesis, 2000, for the `wr`,
//! `ww` and `rw` dependency edges, each meaning "the first transaction precedes the second").
//!
//! Only promoted long updaters take a node; short transactions commit at their own commit
//! timestamps ([`SerialOrder::at_commit`]) and never touch the graph, and a caller reads
//! [`LongUpdaters::active`] once per commit to skip whatever it records only for open long
//! updaters. A node's dependencies on committed transactions are folded into the interval of
//! serial positions it may still take, the way TicToc derives a commit timestamp from the data it
//! touched (Yu et al., "TicToc: Time Traveling Optimistic Concurrency Control", SIGMOD 2016);
//! dependencies between two open transactions are edges in bounded per-node lists. A commit walks
//! the edges from its node each way with a pre-sized stack and visited bitset and refuses if the
//! walk comes back to it; otherwise it takes a position strictly inside its interval, inside the
//! bounds of the open nodes the walks reached where those leave room, and never a short commit's
//! own position. Each open neighbour's interval narrows by that position, so a cycle through a
//! committed node is refused when its last open member commits.
//!
//! The caller owns completeness: every committed predecessor and successor it knows of must reach
//! [`MvsgGraph::follows`] and [`MvsgGraph::precedes`] before [`MvsgGraph::commit`].

use crate::error::LimboError;
use crate::sync::atomic::{AtomicUsize, Ordering};
use std::mem::size_of;
use std::num::{NonZeroU64, NonZeroUsize};

/// A position in the serial order: a commit timestamp in the high 64 bits and, below it, the
/// fraction that places a long updater between two commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SerialOrder(u128);

impl SerialOrder {
    /// Before every commit.
    pub const ORIGIN: Self = Self(0);
    /// After every commit.
    pub const END: Self = Self(u128::MAX);

    /// Where the transaction that committed at `commit_ts` stands.
    pub fn at_commit(commit_ts: u64) -> Self {
        Self(u128::from(commit_ts).wrapping_shl(u64::BITS))
    }

    /// The commit timestamp this position is at or just after.
    pub fn commit_ts(self) -> u64 {
        u64::try_from(self.0.wrapping_shr(u64::BITS)).unwrap_or(u64::MAX)
    }

    /// A short transaction's own position: a whole commit, no fraction.
    fn is_commit(self) -> bool {
        self.0 & u128::from(u64::MAX) == 0
    }

    /// A position strictly between `lo` and `hi` that is no commit's own, leaving room on both
    /// sides for later placements: the midpoint, or, when the midpoint is a commit's position,
    /// the middle of what the interval holds of the span just below that commit, else of the span
    /// just above it. A tie with a short commit would order the long updater neither before nor
    /// after it, refusing every later neighbour bound to either side; off it, only neighbours
    /// bound to the far side are. `None` when no such position lies strictly between them.
    fn between(lo: Self, hi: Self) -> Option<Self> {
        let half = hi.0.checked_sub(lo.0)?.checked_div(2)?;
        if half == 0 {
            return None;
        }
        let mid = lo.0.checked_add(half)?;
        if !Self(mid).is_commit() {
            return Some(Self(mid));
        }
        let span = Self::at_commit(1).0;
        let below = lo.0.max(mid.saturating_sub(span));
        let down = below.checked_add(mid.checked_sub(below)?.checked_div(2)?)?;
        if down > lo.0 {
            return Some(Self(down));
        }
        let above = hi.0.min(mid.saturating_add(span));
        let up = mid.checked_add(above.checked_sub(mid)?.checked_div(2)?)?;
        if up > mid {
            Some(Self(up))
        } else {
            None
        }
    }
}

/// Why the graph refused. Every refusal but [`MvsgRefusal::Stale`] is the standard retryable
/// `40001` ([`LimboError::SerializationFailure`]): the transaction falls back to running again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MvsgRefusal {
    /// The walk from the committing node over open dependencies came back to it.
    Cycle,
    /// No serial position is left strictly between the node's predecessors and successors.
    NoPlacement {
        min_order: SerialOrder,
        max_order: SerialOrder,
    },
    /// A node's in- or out-edge list already holds `capacity` distinct neighbours.
    DegreeBound { capacity: usize },
    /// All `capacity` nodes are open: the transaction stays under the standard protocol.
    PoolFull { capacity: usize },
    /// The handle's transaction has already committed or aborted.
    Stale,
}

impl From<MvsgRefusal> for LimboError {
    fn from(refusal: MvsgRefusal) -> Self {
        match refusal {
            MvsgRefusal::Cycle
            | MvsgRefusal::NoPlacement { .. }
            | MvsgRefusal::DegreeBound { .. }
            | MvsgRefusal::PoolFull { .. } => LimboError::SerializationFailure,
            MvsgRefusal::Stale => {
                LimboError::InternalError("mvsg: handle of a finished transaction".into())
            }
        }
    }
}

/// How many long updaters hold an open node: the one atomic load a short transaction pays.
#[derive(Debug, Default)]
pub struct LongUpdaters {
    active: AtomicUsize,
}

impl LongUpdaters {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn active(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }
}

/// When an open writer becomes a long updater: once more commits have landed since its snapshot
/// than there are writers, it has outlived a full round of every concurrent writer committing
/// once, so under OCC it is exposed to more overwrites than any short transaction is. Ages are
/// counted on the commit clock, which advances at the live commit rate, so the horizon in time
/// is `writers / commit rate`, with no tick threshold picked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConflictHorizon {
    writers: NonZeroU64,
}

impl ConflictHorizon {
    pub fn new(writers: NonZeroUsize) -> Result<Self, LimboError> {
        let writers = u64::try_from(writers.get())
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(Self { writers })
    }

    /// The transaction whose snapshot is at commit `snapshot_ts` has crossed the horizon by
    /// commit `now_ts`. A clock behind the snapshot is an age of zero.
    pub fn crossed(self, snapshot_ts: u64, now_ts: u64) -> bool {
        now_ts.saturating_sub(snapshot_ts) > self.writers.get()
    }
}

/// An open node: its transaction, the slot generation it was taken at, and its edge lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MvsgHandle {
    slot: u32,
    generation: u32,
}

/// One edge-list entry: the neighbour's slot and the generation its node was taken at.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct EdgeRef {
    slot: u32,
    generation: u32,
}

impl From<MvsgHandle> for EdgeRef {
    fn from(handle: MvsgHandle) -> Self {
        Self {
            slot: handle.slot,
            generation: handle.generation,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Node {
    Free {
        generation: u32,
    },
    Open {
        generation: u32,
        /// Exclusive bounds on the serial position the node may take.
        min_order: SerialOrder,
        max_order: SerialOrder,
        ins: usize,
        outs: usize,
    },
}

/// A node's exclusive bounds after a narrowing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Interval {
    min_order: SerialOrder,
    max_order: SerialOrder,
}

impl Interval {
    fn placeable(self) -> Result<(), MvsgRefusal> {
        match SerialOrder::between(self.min_order, self.max_order) {
            Some(_) => Ok(()),
            None => Err(MvsgRefusal::NoPlacement {
                min_order: self.min_order,
                max_order: self.max_order,
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    /// Neighbours that precede the node.
    In,
    /// Neighbours the node precedes.
    Out,
}

/// What a walk from a node over its open dependencies in one direction found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    /// The walk came back to the node.
    Cycle,
    /// The tightest bound the open nodes it reached put on the node: the greatest lower bound of
    /// its predecessors (`In`), or the least upper bound of its successors (`Out`).
    Bound(SerialOrder),
}

/// The cache line one direction's edge list fills: crossbeam's per-target `CachePadded`
/// alignment (128 bytes on x86_64 and aarch64: the adjacent-line prefetch pair and Apple
/// Silicon's line), so a walk reads one node's neighbours in one line.
fn cache_line_bytes() -> usize {
    std::mem::align_of::<crossbeam_utils::CachePadded<u8>>()
}

/// The graph's shape, derived from a byte budget and the cache line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MvsgConfig {
    nodes: NonZeroUsize,
    edges_per_direction: NonZeroUsize,
}

impl MvsgConfig {
    /// Sizes the graph to `budget_bytes`: each direction's edge list fills one cache line, and the
    /// budget holds as many nodes as fit at that size (node, both edge lists, a stack slot, a free
    /// list slot and a visited bit). Refuses a budget too small for one node.
    pub fn for_budget(budget_bytes: usize) -> Result<Self, LimboError> {
        let edges = cache_line_bytes()
            .checked_div(size_of::<EdgeRef>())
            .and_then(NonZeroUsize::new)
            .ok_or(LimboError::IntegerOverflow)?;
        let per_node = node_bytes(edges).ok_or(LimboError::IntegerOverflow)?;
        let fit = budget_bytes.checked_div(per_node).unwrap_or(0);
        let slots = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
        let nodes = NonZeroUsize::new(fit.min(slots)).ok_or_else(|| {
            LimboError::InvalidArgument(format!(
                "mvsg: a {budget_bytes}-byte budget holds no {per_node}-byte node"
            ))
        })?;
        Ok(Self {
            nodes,
            edges_per_direction: edges,
        })
    }
}

/// Nodes one word of the visited bitset covers.
fn word_bits() -> usize {
    usize::try_from(u64::BITS).unwrap_or(usize::MAX)
}

/// Bytes one node costs: its slot, both edge lists, a stack slot, a free-list slot, and a word
/// of visited bits per word's worth of nodes (rounded up per node).
fn node_bytes(edges: NonZeroUsize) -> Option<usize> {
    let lists = edges
        .get()
        .checked_mul(2)?
        .checked_mul(size_of::<EdgeRef>())?;
    size_of::<Node>()
        .checked_add(lists)?
        .checked_add(size_of::<u32>().checked_mul(2)?)?
        .checked_add(size_of::<u64>())
}

/// A shard's MVSG: a fixed pool of nodes and edge lists allocated once, owned by one thread.
#[derive(Debug)]
pub struct MvsgGraph<'g> {
    gate: &'g LongUpdaters,
    nodes: Box<[Node]>,
    /// Node `s`'s in-edges at `[2 s e, 2 s e + e)`, its out-edges at `[2 s e + e, 2 (s + 1) e)`.
    edges: Box<[EdgeRef]>,
    per_direction: usize,
    free: Vec<u32>,
    stack: Box<[u32]>,
    visited: Box<[u64]>,
}

impl<'g> MvsgGraph<'g> {
    pub fn new(config: MvsgConfig, gate: &'g LongUpdaters) -> Result<Self, LimboError> {
        let nodes = config.nodes.get();
        let per_direction = config.edges_per_direction.get();
        let edge_slots = nodes
            .checked_mul(per_direction)
            .and_then(|n| n.checked_mul(2))
            .ok_or(LimboError::IntegerOverflow)?;
        let top = u32::try_from(nodes).map_err(|_| LimboError::IntegerOverflow)?;
        Ok(Self {
            gate,
            nodes: vec![Node::Free { generation: 0 }; nodes].into_boxed_slice(),
            edges: vec![EdgeRef::default(); edge_slots].into_boxed_slice(),
            per_direction,
            free: (0..top).rev().collect(),
            stack: vec![0; nodes].into_boxed_slice(),
            visited: vec![0; nodes.div_ceil(word_bits())].into_boxed_slice(),
        })
    }

    pub fn node_capacity(&self) -> usize {
        self.nodes.len()
    }

    /// Distinct neighbours one node may hold in each direction.
    pub fn edge_capacity(&self) -> usize {
        self.per_direction
    }

    /// Bytes the graph holds; fixed for its life however many transactions pass through it.
    pub fn bytes(&self) -> usize {
        size_of_val(&*self.nodes)
            .saturating_add(size_of_val(&*self.edges))
            .saturating_add(self.free.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(size_of_val(&*self.stack))
            .saturating_add(size_of_val(&*self.visited))
    }

    /// Opens a node for a long updater. [`MvsgRefusal::PoolFull`] leaves it under the standard
    /// protocol.
    pub fn promote(&mut self) -> Result<MvsgHandle, MvsgRefusal> {
        let full = MvsgRefusal::PoolFull {
            capacity: self.nodes.len(),
        };
        let slot = *self.free.last().ok_or(full)?;
        let node = self.node_mut(slot).ok_or(full)?;
        let Node::Free { generation } = *node else {
            return Err(full);
        };
        *node = Node::Open {
            generation,
            min_order: SerialOrder::ORIGIN,
            max_order: SerialOrder::END,
            ins: 0,
            outs: 0,
        };
        self.free.pop();
        self.gate.active.fetch_add(1, Ordering::AcqRel);
        Ok(MvsgHandle { slot, generation })
    }

    /// The exclusive bounds `node` must take a serial position between.
    pub fn interval(&self, node: MvsgHandle) -> Result<(SerialOrder, SerialOrder), MvsgRefusal> {
        match self.open(node)? {
            Node::Open {
                min_order,
                max_order,
                ..
            } => Ok((min_order, max_order)),
            Node::Free { .. } => Err(MvsgRefusal::Stale),
        }
    }

    /// `node` follows the committed transaction at `predecessor`: it read that transaction's
    /// write (`wr`), overwrites it (`ww`), or overwrites what it read (`rw`).
    /// [`MvsgRefusal::NoPlacement`] once no position is left; the node stays open until aborted.
    pub fn follows(
        &mut self,
        node: MvsgHandle,
        predecessor: SerialOrder,
    ) -> Result<(), MvsgRefusal> {
        self.narrow(node, predecessor, Direction::In)?.placeable()
    }

    /// `node` precedes the committed transaction at `successor`: that transaction overwrote a
    /// version `node` read (`rw`).
    pub fn precedes(
        &mut self,
        node: MvsgHandle,
        successor: SerialOrder,
    ) -> Result<(), MvsgRefusal> {
        self.narrow(node, successor, Direction::Out)?.placeable()
    }

    /// Records that open `from` precedes open `to`. A duplicate is kept once, a self-edge not at
    /// all; [`MvsgRefusal::DegreeBound`] when either list is full, nothing recorded.
    pub fn add_edge(&mut self, from: MvsgHandle, to: MvsgHandle) -> Result<(), MvsgRefusal> {
        self.open(from)?;
        self.open(to)?;
        if from == to {
            return Ok(());
        }
        let capacity = self.per_direction;
        let known = self
            .list(from.slot, Direction::Out)?
            .contains(&EdgeRef::from(to));
        if known {
            return Ok(());
        }
        if self.len(from.slot, Direction::Out)? >= capacity
            || self.len(to.slot, Direction::In)? >= capacity
        {
            return Err(MvsgRefusal::DegreeBound { capacity });
        }
        self.push(from.slot, Direction::Out, to.into())?;
        self.push(to.slot, Direction::In, from.into())
    }

    /// Certifies `node` and gives its serial position: refused if its open dependencies lead back
    /// to it, or if no position lies strictly between its predecessors and the lesser of its
    /// successors and `ceiling` (the next commit, which every later commit follows). The position
    /// also keeps above the lower bound of every open node that transitively precedes it and below
    /// the upper bound of every open node it transitively precedes, so a chain bound at its far
    /// end by a committed transaction commits in any order; where those bounds leave no room, its
    /// own interval decides. On success each open neighbour's interval narrows by the position
    /// and the node is freed.
    pub fn commit(
        &mut self,
        node: MvsgHandle,
        ceiling: SerialOrder,
    ) -> Result<SerialOrder, MvsgRefusal> {
        let (min_order, max_order) = self.interval(node)?;
        let Reach::Bound(successors_max) = self.reach(node, Direction::Out)? else {
            return Err(MvsgRefusal::Cycle);
        };
        let Reach::Bound(predecessors_min) = self.reach(node, Direction::In)? else {
            return Err(MvsgRefusal::Cycle);
        };
        let upper = max_order.min(ceiling);
        let position =
            SerialOrder::between(min_order.max(predecessors_min), upper.min(successors_max))
                .or_else(|| SerialOrder::between(min_order, upper))
                .ok_or(MvsgRefusal::NoPlacement {
                    min_order,
                    max_order: upper,
                })?;
        self.retire(node, Some(position))?;
        Ok(position)
    }

    /// Ends `node` without a position: its edges leave its neighbours unchanged otherwise.
    pub fn abort(&mut self, node: MvsgHandle) -> Result<(), MvsgRefusal> {
        self.open(node)?;
        self.retire(node, None)
    }

    fn open(&self, node: MvsgHandle) -> Result<Node, MvsgRefusal> {
        let found = *self.slot(node.slot).ok_or(MvsgRefusal::Stale)?;
        match found {
            Node::Open { generation, .. } if generation == node.generation => Ok(found),
            Node::Open { .. } | Node::Free { .. } => Err(MvsgRefusal::Stale),
        }
    }

    fn slot(&self, slot: u32) -> Option<&Node> {
        self.nodes.get(usize::try_from(slot).ok()?)
    }

    fn node_mut(&mut self, slot: u32) -> Option<&mut Node> {
        self.nodes.get_mut(usize::try_from(slot).ok()?)
    }

    /// Moves `node`'s lower bound up to `order` (a committed neighbour `In` before it) or its upper
    /// bound down to it (`Out`, after it), and returns the bounds now held.
    fn narrow(
        &mut self,
        node: MvsgHandle,
        order: SerialOrder,
        side: Direction,
    ) -> Result<Interval, MvsgRefusal> {
        self.open(node)?;
        let Some(Node::Open {
            min_order,
            max_order,
            ..
        }) = self.node_mut(node.slot)
        else {
            return Err(MvsgRefusal::Stale);
        };
        match side {
            Direction::In => *min_order = (*min_order).max(order),
            Direction::Out => *max_order = (*max_order).min(order),
        }
        Ok(Interval {
            min_order: *min_order,
            max_order: *max_order,
        })
    }

    fn range(&self, slot: u32, direction: Direction) -> Option<std::ops::Range<usize>> {
        let base = usize::try_from(slot)
            .ok()?
            .checked_mul(self.per_direction)?
            .checked_mul(2)?;
        let start = match direction {
            Direction::In => base,
            Direction::Out => base.checked_add(self.per_direction)?,
        };
        Some(start..start.checked_add(self.per_direction)?)
    }

    fn len(&self, slot: u32, direction: Direction) -> Result<usize, MvsgRefusal> {
        match self.slot(slot).ok_or(MvsgRefusal::Stale)? {
            Node::Open { ins, .. } if direction == Direction::In => Ok(*ins),
            Node::Open { outs, .. } => Ok(*outs),
            Node::Free { .. } => Err(MvsgRefusal::Stale),
        }
    }

    fn list(&self, slot: u32, direction: Direction) -> Result<&[EdgeRef], MvsgRefusal> {
        let len = self.len(slot, direction)?;
        let range = self.range(slot, direction).ok_or(MvsgRefusal::Stale)?;
        self.edges
            .get(range)
            .and_then(|list| list.get(..len))
            .ok_or(MvsgRefusal::Stale)
    }

    fn set_len(&mut self, slot: u32, direction: Direction, to: usize) -> Result<(), MvsgRefusal> {
        match self.node_mut(slot).ok_or(MvsgRefusal::Stale)? {
            Node::Open { ins, .. } if direction == Direction::In => *ins = to,
            Node::Open { outs, .. } => *outs = to,
            Node::Free { .. } => return Err(MvsgRefusal::Stale),
        }
        Ok(())
    }

    fn push(&mut self, slot: u32, direction: Direction, edge: EdgeRef) -> Result<(), MvsgRefusal> {
        let len = self.len(slot, direction)?;
        let start = self.range(slot, direction).ok_or(MvsgRefusal::Stale)?.start;
        let at = start.checked_add(len).ok_or(MvsgRefusal::Stale)?;
        *self.edges.get_mut(at).ok_or(MvsgRefusal::Stale)? = edge;
        self.set_len(
            slot,
            direction,
            len.checked_add(1).ok_or(MvsgRefusal::Stale)?,
        )
    }

    /// Removes `edge` from `slot`'s list in `direction` by moving the last entry into its place.
    fn unlink(
        &mut self,
        slot: u32,
        direction: Direction,
        edge: EdgeRef,
    ) -> Result<(), MvsgRefusal> {
        let Some(at) = self.list(slot, direction)?.iter().position(|e| *e == edge) else {
            return Ok(());
        };
        let last = self
            .len(slot, direction)?
            .checked_sub(1)
            .ok_or(MvsgRefusal::Stale)?;
        let start = self.range(slot, direction).ok_or(MvsgRefusal::Stale)?.start;
        let from = start.checked_add(last).ok_or(MvsgRefusal::Stale)?;
        let to = start.checked_add(at).ok_or(MvsgRefusal::Stale)?;
        let moved = *self.edges.get(from).ok_or(MvsgRefusal::Stale)?;
        *self.edges.get_mut(to).ok_or(MvsgRefusal::Stale)? = moved;
        self.set_len(slot, direction, last)
    }

    /// Walks the edges from `node` in `direction` with the pre-sized stack, marking each node
    /// once, so the walk takes at most one stack slot per node and never recurses, and folds the
    /// bound each node reached puts on `node`.
    fn reach(&mut self, node: MvsgHandle, direction: Direction) -> Result<Reach, MvsgRefusal> {
        self.visited.fill(0);
        let mut top = 0usize;
        let start = node.slot;
        let mut bound = match direction {
            Direction::In => SerialOrder::ORIGIN,
            Direction::Out => SerialOrder::END,
        };
        let mut next = Some(start);
        while let Some(slot) = next {
            for index in 0..self.len(slot, direction)? {
                let edge = *self
                    .list(slot, direction)?
                    .get(index)
                    .ok_or(MvsgRefusal::Stale)?;
                if edge.slot == start {
                    return Ok(Reach::Cycle);
                }
                if self.mark(edge.slot)? {
                    let Node::Open {
                        min_order,
                        max_order,
                        ..
                    } = *self.slot(edge.slot).ok_or(MvsgRefusal::Stale)?
                    else {
                        return Err(MvsgRefusal::Stale);
                    };
                    bound = match direction {
                        Direction::In => bound.max(min_order),
                        Direction::Out => bound.min(max_order),
                    };
                    *self.stack.get_mut(top).ok_or(MvsgRefusal::Stale)? = edge.slot;
                    top = top.checked_add(1).ok_or(MvsgRefusal::Stale)?;
                }
            }
            next = match top.checked_sub(1) {
                Some(below) => {
                    top = below;
                    self.stack.get(top).copied()
                }
                None => None,
            };
        }
        Ok(Reach::Bound(bound))
    }

    /// Marks `slot` visited; `false` if it already was.
    fn mark(&mut self, slot: u32) -> Result<bool, MvsgRefusal> {
        let slot = usize::try_from(slot).map_err(|_| MvsgRefusal::Stale)?;
        let bits = word_bits();
        let word = self
            .visited
            .get_mut(slot.checked_div(bits).ok_or(MvsgRefusal::Stale)?)
            .ok_or(MvsgRefusal::Stale)?;
        let shift = slot
            .checked_rem(bits)
            .and_then(|bit| u32::try_from(bit).ok())
            .ok_or(MvsgRefusal::Stale)?;
        let bit = 1u64.wrapping_shl(shift);
        let fresh = *word & bit == 0;
        *word |= bit;
        Ok(fresh)
    }

    /// Frees `node`, first narrowing each open neighbour by its `position` (if it committed) and
    /// taking the node out of the neighbour's list.
    fn retire(
        &mut self,
        node: MvsgHandle,
        position: Option<SerialOrder>,
    ) -> Result<(), MvsgRefusal> {
        let me = EdgeRef::from(node);
        for direction in [Direction::In, Direction::Out] {
            while let Some(&edge) = self.list(node.slot, direction)?.last() {
                let len = self.len(node.slot, direction)?;
                self.set_len(node.slot, direction, len.saturating_sub(1))?;
                let mirror = match direction {
                    Direction::In => Direction::Out,
                    Direction::Out => Direction::In,
                };
                self.unlink(edge.slot, mirror, me)?;
                if let Some(position) = position {
                    let neighbour = MvsgHandle {
                        slot: edge.slot,
                        generation: edge.generation,
                    };
                    // A neighbour left without room is refused at its own commit.
                    self.narrow(neighbour, position, mirror)?;
                }
            }
        }
        let generation = node.generation.wrapping_add(1);
        *self.node_mut(node.slot).ok_or(MvsgRefusal::Stale)? = Node::Free { generation };
        self.free.push(node.slot);
        self.gate.active.fetch_sub(1, Ordering::AcqRel);
        Ok(())
    }
}

impl Drop for MvsgGraph<'_> {
    /// Takes the nodes still open out of the gate's count, which each added one to when promoted,
    /// so short transactions stop paying for long updaters no graph holds.
    fn drop(&mut self) {
        let open = self
            .nodes
            .iter()
            .filter(|node| matches!(node, Node::Open { .. }))
            .count();
        self.gate.active.fetch_sub(open, Ordering::AcqRel);
    }
}
