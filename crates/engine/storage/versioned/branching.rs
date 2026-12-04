//! Copy-on-write speculative branches over one store (`docs/CONCURRENCY_DESIGN_PT2.md` Item 10.1
//! and §13.1 Risk #4).
//!
//! A fork allocates one [`BranchDescriptor`] and an empty [`BranchOverlay`]: no base data is
//! copied. A branch's view of a key is the first hit walking its ancestor chain, flattened into a
//! fixed array (`CLAUDE.md` §11), checking each level's own writes and then its fork-time
//! snapshot. A write to a branch first copies its pre-write view of the key into every live child
//! that holds neither, so each child keeps seeing the branch as it was at its `fork_ts`; those
//! copies are the child's pinned versions and are charged to the child (Risk #4 (a)).
//!
//! Every byte a branch holds (descriptor, writes, pinned snapshot, tracked reads) is charged to
//! one shared [`BranchBudget`] and the branch's own cap; a refused charge changes nothing. Leases
//! bound how long an abandoned branch holds memory (Risk #4 (b)), and a cold branch spills its
//! payload to a [`BranchSpillSink`] as [`CommitEnvelope`] frames (Risk #4 (c)). A merge checks the
//! branch's writes, and under read validation its reads, against the parent's writes since the
//! fork, names every colliding key, and otherwise commits one envelope into the parent.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

use twox_hash::XxHash3_128;

use crate::error::{BudgetFull, LimboError};
use crate::storage::versioned::commit_envelope::{
    CommitEnvelope, EnvelopeOp, EnvelopeSlabPool, EnvelopeSlice, ENVELOPE_HEADER_BYTES,
};
use crate::storage::versioned::txn_policy::ValidationMode;
use crate::Result;

/// The deepest a branch may sit below `main`: Item 10.1 stores a branch's depth in a `u8`.
pub const MAX_BRANCH_DEPTH: u8 = u8::MAX;

/// A chain holds the branch and every ancestor up to `main`.
const CHAIN_CAP: usize = (MAX_BRANCH_DEPTH as usize).saturating_add(1);

/// Byte range of `payload_len` inside a [`CommitEnvelope`] header:
/// `magic(4) + version(1) + flags(1) + reserved(2) + op_count(4)` precede it.
const PAYLOAD_LEN_AT: usize = 12;
const PAYLOAD_LEN_END: usize = 16;

/// Spill frame roles, carried as the frame's leading `Header` op.
const ROLE_WRITE: u32 = 1;
const ROLE_SNAPSHOT: u32 = 2;
const ROLE_READ: u32 = 3;

/// A prolly chunk holds at least two children, so every level at most halves the one below and
/// the tree's height stays within `log2(entries) + 1`.
const MIN_CHUNK_CHILDREN: usize = 2;

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("branching: {what}"))
}

fn refuse(what: String) -> LimboError {
    LimboError::InvalidArgument(format!("branching: {what}"))
}

fn budget_full(what: &'static str, asked: u64, held: u64, limit: u64) -> LimboError {
    LimboError::MemoryBudget(Box::new(BudgetFull {
        what,
        asked,
        held,
        limit,
    }))
}

fn overflow() -> LimboError {
    LimboError::IntegerOverflow
}

/// Bytes one map entry of `V` holds: its boxed key, its value slot, and the key and value bytes.
fn entry_bytes<V>(key_len: usize, value_len: usize) -> Result<u64> {
    let total = size_of::<Box<[u8]>>()
        .checked_add(size_of::<V>())
        .and_then(|n| n.checked_add(key_len))
        .and_then(|n| n.checked_add(value_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn descriptor_bytes(name_len: usize) -> Result<u64> {
    let total = size_of::<Slot>()
        .checked_add(size_of::<BranchId>())
        .and_then(|n| n.checked_add(name_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn value_len(value: Option<&[u8]>) -> usize {
    value.map_or(0, <[u8]>::len)
}

/// Keys grouped by tree so lookups borrow the caller's key bytes without allocating.
struct KeyMap<V> {
    trees: BTreeMap<u64, BTreeMap<Box<[u8]>, V>>,
}

impl<V> Default for KeyMap<V> {
    fn default() -> Self {
        Self {
            trees: BTreeMap::new(),
        }
    }
}

impl<V> KeyMap<V> {
    fn get(&self, tree: u64, key: &[u8]) -> Option<&V> {
        self.trees.get(&tree).and_then(|keys| keys.get(key))
    }

    fn contains(&self, tree: u64, key: &[u8]) -> bool {
        self.get(tree, key).is_some()
    }

    fn insert(&mut self, tree: u64, key: &[u8], value: V) -> Option<V> {
        let keys = self.trees.entry(tree).or_default();
        if let Some(slot) = keys.get_mut(key) {
            return Some(std::mem::replace(slot, value));
        }
        keys.insert(Box::from(key), value)
    }

    fn iter(&self) -> impl Iterator<Item = (u64, &[u8], &V)> {
        self.trees
            .iter()
            .flat_map(|(tree, keys)| keys.iter().map(move |(key, v)| (*tree, &**key, v)))
    }
}

struct WriteCell {
    value: Option<Box<[u8]>>,
    written_ts: u64,
}

/// Generational handle to a live branch; a handle to a dropped branch fails closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BranchId {
    slot: u32,
    generation: u32,
}

impl BranchId {
    /// The handle packed as `slot << 32 | generation`, the `txn_id` of the branch's frames.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        (self.slot as u64).wrapping_shl(32) | self.generation as u64
    }
}

/// Where a branch's payload lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BranchState {
    /// In memory: readable, writable, mergeable.
    Active,
    /// In a [`BranchSpillSink`] at this reference until [`BranchRegistry::reload`].
    Spilled(SpillRef),
}

/// A branch's identity and lineage: the whole cost of a fork.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchDescriptor {
    pub id: BranchId,
    pub name: Box<str>,
    pub parent_id: Option<BranchId>,
    /// The parent's clock when this branch forked; the parent's later writes are invisible here.
    pub fork_ts: u64,
    pub depth: u8,
    pub overlay_id: u32,
    /// Caller-clock instant at which [`BranchRegistry::expire_stale_branches`] reclaims it.
    pub lease_expires_at: u64,
    pub state: BranchState,
}

/// A branch's own writes, its pinned fork-time snapshot of keys its parent later changed, and
/// the reads a merge validates.
#[derive(Default)]
pub struct BranchOverlay {
    writes: KeyMap<WriteCell>,
    snapshot: KeyMap<Option<Box<[u8]>>>,
    reads: KeyMap<()>,
    bytes: u64,
}

impl BranchOverlay {
    /// Bytes charged for this overlay's entries.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }
}

/// The byte budget every branch of a registry draws on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BranchBudget {
    limit: u64,
    held: u64,
}

impl BranchBudget {
    #[must_use]
    pub const fn limit(&self) -> u64 {
        self.limit
    }

    #[must_use]
    pub const fn held(&self) -> u64 {
        self.held
    }

    /// The bytes held after releasing `release` and taking `asked`, or a refusal naming `what`.
    fn admit(&self, what: &'static str, release: u64, asked: u64) -> Result<u64> {
        let after = self
            .held
            .checked_sub(release)
            .ok_or_else(|| corrupt("budget release exceeds the bytes held"))?
            .checked_add(asked)
            .ok_or_else(overflow)?;
        if after > self.limit {
            return Err(budget_full(what, asked, self.held, self.limit));
        }
        Ok(after)
    }
}

/// What a fork asks for.
#[derive(Clone, Copy, Debug)]
pub struct ForkSpec<'a> {
    pub name: &'a str,
    pub lease_expires_at: u64,
    /// The most bytes the branch's descriptor and its own writes and reads may hold.
    pub overlay_budget: u64,
}

/// A key a merge found written on both sides.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BranchKey {
    pub tree: u64,
    pub key: Box<[u8]>,
}

/// The result of [`BranchRegistry::merge`].
#[derive(Debug, PartialEq, Eq)]
pub enum MergeOutcome {
    /// The branch's writes committed into its parent at `new_parent_ts` as `envelope`, and the
    /// branch is gone. The caller marks `envelope` with `new_parent_ts` once it is logged.
    Committed {
        new_parent_ts: u64,
        envelope: CommitEnvelope,
    },
    /// The parent wrote these keys after the fork; nothing changed on either side.
    Conflicts { colliding_keys: Vec<BranchKey> },
}

/// What [`BranchRegistry::expire_stale_branches`] reclaimed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExpiryReport {
    pub expired: usize,
    pub bytes_released: u64,
}

struct Branch {
    desc: BranchDescriptor,
    overlay: BranchOverlay,
    children: BTreeSet<BranchId>,
    cap: u64,
    charged: u64,
}

impl Branch {
    fn ensure_active(&self) -> Result<()> {
        match self.desc.state {
            BranchState::Active => Ok(()),
            BranchState::Spilled(_) => Err(refuse(format!(
                "branch {} is spilled; reload it first",
                self.desc.name
            ))),
        }
    }

    fn ensure_leaf(&self) -> Result<()> {
        if self.children.is_empty() {
            return Ok(());
        }
        Err(refuse(format!(
            "branch {} has live children reading through it",
            self.desc.name
        )))
    }

    fn holds(&self, tree: u64, key: &[u8]) -> bool {
        self.overlay.writes.contains(tree, key) || self.overlay.snapshot.contains(tree, key)
    }

    /// The branch's charge after releasing `release` and taking `asked`, refused past its cap.
    fn admit(&self, release: u64, asked: u64) -> Result<u64> {
        let after = self
            .charged
            .checked_sub(release)
            .ok_or_else(|| corrupt("branch release exceeds its charge"))?
            .checked_add(asked)
            .ok_or_else(overflow)?;
        if asked > release && after > self.cap {
            return Err(budget_full("branch_overlay", asked, self.charged, self.cap));
        }
        Ok(after)
    }
}

struct Slot {
    generation: u32,
    branch: Option<Branch>,
}

/// A branch and its ancestors up to `main`, nearest first.
struct Chain {
    slots: [usize; CHAIN_CAP],
    len: usize,
}

/// Bytes one write takes and gives back, worked out before anything changes.
struct WritePlan {
    new_bytes: u64,
    old_bytes: u64,
    copy_bytes: u64,
}

/// Every branch of one store, single-owner: callers serialize through `&mut self`.
pub struct BranchRegistry {
    slots: Vec<Slot>,
    free: Vec<u32>,
    budget: BranchBudget,
    clock: u64,
    main: BranchId,
}

impl BranchRegistry {
    /// A registry holding only `main`, every branch charged to `budget_bytes`.
    pub fn new(budget_bytes: u64) -> Result<Self> {
        let mut registry = Self {
            slots: Vec::new(),
            free: Vec::new(),
            budget: BranchBudget {
                limit: budget_bytes,
                held: 0,
            },
            clock: 0,
            main: BranchId {
                slot: 0,
                generation: 0,
            },
        };
        let spec = ForkSpec {
            name: "main",
            lease_expires_at: u64::MAX,
            overlay_budget: budget_bytes,
        };
        registry.main = registry.install(None, &spec, 0)?;
        Ok(registry)
    }

    #[must_use]
    pub const fn main(&self) -> BranchId {
        self.main
    }

    #[must_use]
    pub const fn budget(&self) -> BranchBudget {
        self.budget
    }

    /// The timestamp of the latest commit on any branch.
    #[must_use]
    pub const fn clock(&self) -> u64 {
        self.clock
    }

    #[must_use]
    pub fn live_branches(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| slot.branch.is_some())
            .count()
    }

    pub fn descriptor(&self, id: BranchId) -> Result<&BranchDescriptor> {
        Ok(&self.branch(id)?.desc)
    }

    /// Bytes charged to `id`: its descriptor, writes, pinned snapshot and tracked reads.
    pub fn charged(&self, id: BranchId) -> Result<u64> {
        Ok(self.branch(id)?.charged)
    }

    pub fn overlay(&self, id: BranchId) -> Result<&BranchOverlay> {
        Ok(&self.branch(id)?.overlay)
    }

    /// Forks a branch off `parent` at the current clock, copying no data.
    pub fn fork(&mut self, parent: BranchId, spec: ForkSpec<'_>) -> Result<BranchId> {
        let p = self.branch(parent)?;
        p.ensure_active()?;
        let depth = p.desc.depth.checked_add(1).ok_or_else(|| {
            refuse(format!(
                "branch {} is {MAX_BRANCH_DEPTH} deep, the most a branch may be",
                p.desc.name
            ))
        })?;
        self.install(Some(parent), &spec, depth)
    }

    fn install(
        &mut self,
        parent: Option<BranchId>,
        spec: &ForkSpec<'_>,
        depth: u8,
    ) -> Result<BranchId> {
        let bytes = descriptor_bytes(spec.name.len())?;
        if bytes > spec.overlay_budget {
            return Err(budget_full("branch_overlay", bytes, 0, spec.overlay_budget));
        }
        let held = self.budget.admit("branch_descriptor", 0, bytes)?;
        let index = match self.free.last() {
            Some(index) => *index,
            None => {
                let index = u32::try_from(self.slots.len()).map_err(|_| overflow())?;
                self.slots
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                self.slots.push(Slot {
                    generation: 0,
                    branch: None,
                });
                self.free
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                self.free.push(index);
                index
            }
        };
        let fork_ts = self.clock;
        let slot = usize::try_from(index)
            .ok()
            .and_then(|i| self.slots.get_mut(i))
            .ok_or_else(|| corrupt("free slot outside the slot table"))?;
        if slot.branch.is_some() {
            return Err(corrupt("free slot still holds a branch"));
        }
        let id = BranchId {
            slot: index,
            generation: slot.generation,
        };
        slot.branch = Some(Branch {
            desc: BranchDescriptor {
                id,
                name: Box::from(spec.name),
                parent_id: parent,
                fork_ts,
                depth,
                overlay_id: index,
                lease_expires_at: spec.lease_expires_at,
                state: BranchState::Active,
            },
            overlay: BranchOverlay::default(),
            children: BTreeSet::new(),
            cap: spec.overlay_budget,
            charged: bytes,
        });
        self.free.pop();
        if let Some(parent) = parent {
            self.branch_mut(parent)?.children.insert(id);
        }
        self.budget.held = held;
        Ok(id)
    }

    fn live_at(&self, index: usize) -> Result<&Branch> {
        self.slots
            .get(index)
            .and_then(|slot| slot.branch.as_ref())
            .ok_or_else(|| corrupt("ancestor slot is empty"))
    }

    fn branch(&self, id: BranchId) -> Result<&Branch> {
        usize::try_from(id.slot)
            .ok()
            .and_then(|i| self.slots.get(i))
            .filter(|slot| slot.generation == id.generation)
            .and_then(|slot| slot.branch.as_ref())
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))
    }

    fn branch_mut(&mut self, id: BranchId) -> Result<&mut Branch> {
        usize::try_from(id.slot)
            .ok()
            .and_then(|i| self.slots.get_mut(i))
            .filter(|slot| slot.generation == id.generation)
            .and_then(|slot| slot.branch.as_mut())
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))
    }

    fn chain(&self, id: BranchId) -> Result<Chain> {
        let mut chain = Chain {
            slots: [0; CHAIN_CAP],
            len: 0,
        };
        let mut at = Some(id);
        while let Some(current) = at {
            let branch = self.branch(current)?;
            let cell = chain
                .slots
                .get_mut(chain.len)
                .ok_or_else(|| corrupt("ancestor chain deeper than MAX_BRANCH_DEPTH"))?;
            *cell = usize::try_from(current.slot).map_err(|_| overflow())?;
            chain.len = chain.len.checked_add(1).ok_or_else(overflow)?;
            at = branch.desc.parent_id;
        }
        Ok(chain)
    }

    /// `id`'s view of `key` without recording a read.
    pub fn get(&self, id: BranchId, tree: u64, key: &[u8]) -> Result<Option<&[u8]>> {
        let chain = self.chain(id)?;
        for index in chain.slots.iter().take(chain.len) {
            let branch = self.live_at(*index)?;
            branch.ensure_active()?;
            if let Some(cell) = branch.overlay.writes.get(tree, key) {
                return Ok(cell.value.as_deref());
            }
            if let Some(pinned) = branch.overlay.snapshot.get(tree, key) {
                return Ok(pinned.as_deref());
            }
        }
        Ok(None)
    }

    /// `id`'s view of `key`, recorded in its read set so a merge can validate it.
    pub fn read(&mut self, id: BranchId, tree: u64, key: &[u8]) -> Result<Option<&[u8]>> {
        let branch = self.branch(id)?;
        branch.ensure_active()?;
        if branch.desc.parent_id.is_some() && !branch.overlay.reads.contains(tree, key) {
            let bytes = entry_bytes::<()>(key.len(), 0)?;
            let charged = branch.admit(0, bytes)?;
            let held = self.budget.admit("branch_reads", 0, bytes)?;
            let branch = self.branch_mut(id)?;
            branch.overlay.reads.insert(tree, key, ());
            branch.overlay.bytes = branch
                .overlay
                .bytes
                .checked_add(bytes)
                .ok_or_else(overflow)?;
            branch.charged = charged;
            self.budget.held = held;
        }
        self.get(id, tree, key)
    }

    /// Writes `value` under `key` on `id`, returning the commit timestamp.
    pub fn put(&mut self, id: BranchId, tree: u64, key: &[u8], value: &[u8]) -> Result<u64> {
        self.commit_one(id, tree, key, Some(value))
    }

    /// Deletes `key` on `id`, returning the commit timestamp.
    pub fn remove(&mut self, id: BranchId, tree: u64, key: &[u8]) -> Result<u64> {
        self.commit_one(id, tree, key, None)
    }

    fn commit_one(
        &mut self,
        id: BranchId,
        tree: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<u64> {
        let ts = self.clock.checked_add(1).ok_or_else(overflow)?;
        self.write_at(id, tree, key, value, ts)?;
        self.clock = ts;
        Ok(ts)
    }

    fn plan_write(
        &self,
        id: BranchId,
        tree: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<WritePlan> {
        let branch = self.branch(id)?;
        branch.ensure_active()?;
        let new_bytes = entry_bytes::<WriteCell>(key.len(), value_len(value))?;
        let old_bytes = match branch.overlay.writes.get(tree, key) {
            Some(cell) => entry_bytes::<WriteCell>(key.len(), value_len(cell.value.as_deref()))?,
            None => 0,
        };
        let mut copy_bytes = 0u64;
        if !branch.children.is_empty() {
            let before = value_len(self.get(id, tree, key)?);
            let pinned = entry_bytes::<Option<Box<[u8]>>>(key.len(), before)?;
            for child in &branch.children {
                if !self.branch(*child)?.holds(tree, key) {
                    copy_bytes = copy_bytes.checked_add(pinned).ok_or_else(overflow)?;
                }
            }
        }
        Ok(WritePlan {
            new_bytes,
            old_bytes,
            copy_bytes,
        })
    }

    /// Commits one write at `ts`: pins the pre-write view in every child lacking the key, then
    /// replaces the branch's cell. Refused before any change when a budget can't hold it.
    fn write_at(
        &mut self,
        id: BranchId,
        tree: u64,
        key: &[u8],
        value: Option<&[u8]>,
        ts: u64,
    ) -> Result<()> {
        let plan = self.plan_write(id, tree, key, value)?;
        let branch = self.branch(id)?;
        let charged = branch.admit(plan.old_bytes, plan.new_bytes)?;
        let asked = plan
            .new_bytes
            .checked_add(plan.copy_bytes)
            .ok_or_else(overflow)?;
        let held = self.budget.admit("branch_overlay", plan.old_bytes, asked)?;
        if plan.copy_bytes > 0 {
            let before: Option<Box<[u8]>> = self.get(id, tree, key)?.map(Box::from);
            let pinned = entry_bytes::<Option<Box<[u8]>>>(key.len(), value_len(before.as_deref()))?;
            let children: Vec<BranchId> = self.branch(id)?.children.iter().copied().collect();
            for child in children {
                let child = self.branch_mut(child)?;
                if child.holds(tree, key) {
                    continue;
                }
                child.overlay.snapshot.insert(tree, key, before.clone());
                child.overlay.bytes = child
                    .overlay
                    .bytes
                    .checked_add(pinned)
                    .ok_or_else(overflow)?;
                child.charged = child.charged.checked_add(pinned).ok_or_else(overflow)?;
            }
        }
        let branch = self.branch_mut(id)?;
        branch.overlay.writes.insert(
            tree,
            key,
            WriteCell {
                value: value.map(Box::from),
                written_ts: ts,
            },
        );
        branch.overlay.bytes = branch
            .overlay
            .bytes
            .checked_sub(plan.old_bytes)
            .and_then(|b| b.checked_add(plan.new_bytes))
            .ok_or_else(|| corrupt("overlay bytes out of step with its cells"))?;
        branch.charged = charged;
        self.budget.held = held;
        Ok(())
    }

    /// Bytes `frame`'s writes take on `target` and its children, at most: what it adds, ignoring
    /// what it gives back, so every intermediate write of the frame fits once the total does.
    fn frame_demand(&self, target: BranchId, frame: &EnvelopeSlice<'_>) -> Result<(u64, u64)> {
        let mut asked = 0u64;
        let mut growth = 0u64;
        for op in frame.ops() {
            let (tree, key, value) = write_of(op?)?;
            let plan = self.plan_write(target, tree, key, value)?;
            growth = growth.checked_add(plan.new_bytes).ok_or_else(overflow)?;
            asked = asked
                .checked_add(plan.new_bytes)
                .and_then(|n| n.checked_add(plan.copy_bytes))
                .ok_or_else(overflow)?;
        }
        Ok((asked, growth))
    }

    fn apply_frame_at(
        &mut self,
        target: BranchId,
        frame: &EnvelopeSlice<'_>,
        ts: u64,
    ) -> Result<()> {
        for op in frame.ops() {
            let (tree, key, value) = write_of(op?)?;
            self.write_at(target, tree, key, value, ts)?;
        }
        Ok(())
    }

    /// Commits every `Put` and `Remove` of `frame` onto `target` as one write at one timestamp,
    /// or refuses before changing anything.
    pub fn apply_frame(&mut self, target: BranchId, frame: &EnvelopeSlice<'_>) -> Result<u64> {
        let (asked, growth) = self.frame_demand(target, frame)?;
        let branch = self.branch(target)?;
        branch.admit(0, growth)?;
        self.budget.admit("branch_overlay", 0, asked)?;
        let ts = self.clock.checked_add(1).ok_or_else(overflow)?;
        self.apply_frame_at(target, frame, ts)?;
        self.clock = ts;
        Ok(ts)
    }

    /// Merges `id` into its parent: refused with every colliding key when the parent wrote any
    /// key `id` wrote (or, under read validation, read) after the fork; otherwise `id`'s writes
    /// are encoded once into `pool` and that envelope commits into the parent, consuming `id`.
    pub fn merge(
        &mut self,
        id: BranchId,
        mode: ValidationMode,
        pool: &mut EnvelopeSlabPool,
    ) -> Result<MergeOutcome> {
        let branch = self.branch(id)?;
        branch.ensure_active()?;
        branch.ensure_leaf()?;
        let parent_id = branch
            .desc
            .parent_id
            .ok_or_else(|| refuse("main has no parent to merge into".into()))?;
        let parent = self.branch(parent_id)?;
        let fork_ts = branch.desc.fork_ts;
        let newer = |tree: u64, key: &[u8]| {
            parent
                .overlay
                .writes
                .get(tree, key)
                .is_some_and(|cell| cell.written_ts > fork_ts)
        };
        let mut colliding = BTreeSet::new();
        if mode != ValidationMode::None {
            for (tree, key, _) in branch.overlay.writes.iter() {
                if newer(tree, key) {
                    colliding.insert(BranchKey {
                        tree,
                        key: Box::from(key),
                    });
                }
            }
        }
        if matches!(
            mode,
            ValidationMode::ResolverRange | ValidationMode::PostgresSsi
        ) {
            for (tree, key, ()) in branch.overlay.reads.iter() {
                if newer(tree, key) {
                    colliding.insert(BranchKey {
                        tree,
                        key: Box::from(key),
                    });
                }
            }
        }
        if !colliding.is_empty() {
            return Ok(MergeOutcome::Conflicts {
                colliding_keys: colliding.into_iter().collect(),
            });
        }

        let mut ops = Vec::new();
        for (tree, key, cell) in branch.overlay.writes.iter() {
            ops.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            ops.push(match cell.value.as_deref() {
                Some(value) => EnvelopeOp::Put { tree, key, value },
                None => EnvelopeOp::Remove { tree, key },
            });
        }
        let released = branch.charged;
        let envelope = pool.encode(id.as_u64(), fork_ts, &ops)?;
        let frame = pool.slice(envelope)?;
        let checked = self.check_merge(parent_id, &frame, released);
        if let Err(refused) = checked {
            pool.mark_commit_ts(envelope, 0)?;
            return Err(refused);
        }
        let ts = self.clock.checked_add(1).ok_or_else(overflow)?;
        self.release(id)?;
        self.apply_frame_at(parent_id, &frame, ts)?;
        self.clock = ts;
        Ok(MergeOutcome::Committed {
            new_parent_ts: ts,
            envelope,
        })
    }

    /// Whether `frame` fits on `parent` once the merging branch's `released` bytes are given back.
    fn check_merge(
        &self,
        parent: BranchId,
        frame: &EnvelopeSlice<'_>,
        released: u64,
    ) -> Result<()> {
        let (asked, growth) = self.frame_demand(parent, frame)?;
        self.branch(parent)?.admit(0, growth)?;
        self.budget.admit("branch_merge", released, asked)?;
        Ok(())
    }

    /// Drops `id`, giving back every byte charged to it.
    pub fn drop_branch(&mut self, id: BranchId) -> Result<u64> {
        let branch = self.branch(id)?;
        if branch.desc.parent_id.is_none() {
            return Err(refuse("main cannot be dropped".into()));
        }
        branch.ensure_leaf()?;
        self.release(id)
    }

    fn release(&mut self, id: BranchId) -> Result<u64> {
        self.free
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        let slot = usize::try_from(id.slot)
            .ok()
            .and_then(|i| self.slots.get_mut(i))
            .filter(|slot| slot.generation == id.generation)
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))?;
        let branch = slot
            .branch
            .take()
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))?;
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
            self.free.push(id.slot);
        }
        if let Some(parent) = branch.desc.parent_id {
            self.branch_mut(parent)?.children.remove(&id);
        }
        self.budget.held = self
            .budget
            .held
            .checked_sub(branch.charged)
            .ok_or_else(|| corrupt("branch charge exceeds the bytes held"))?;
        Ok(branch.charged)
    }

    /// Extends `id`'s lease to `lease_expires_at`.
    pub fn renew_lease(&mut self, id: BranchId, lease_expires_at: u64) -> Result<()> {
        let branch = self.branch_mut(id)?;
        if branch.desc.parent_id.is_none() {
            return Err(refuse("main holds no lease".into()));
        }
        branch.desc.lease_expires_at = lease_expires_at;
        Ok(())
    }

    /// Drops every branch whose lease ended at or before `now`, with every branch forked from
    /// it: a child reads through its parent and can't outlive it.
    pub fn expire_stale_branches(&mut self, now: u64) -> Result<ExpiryReport> {
        let mut order = Vec::new();
        for slot in &self.slots {
            if let Some(branch) = &slot.branch {
                if branch.desc.parent_id.is_some() {
                    order.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                    order.push((branch.desc.depth, branch.desc.id));
                }
            }
        }
        order.sort_unstable();
        let mut doomed = BTreeSet::new();
        for (_, id) in &order {
            let branch = self.branch(*id)?;
            let orphaned = branch
                .desc
                .parent_id
                .is_some_and(|parent| doomed.contains(&parent));
            if orphaned || branch.desc.lease_expires_at <= now {
                doomed.insert(*id);
            }
        }
        let mut report = ExpiryReport::default();
        for (_, id) in order.iter().rev() {
            if doomed.contains(id) {
                let bytes = self.release(*id)?;
                report.expired = report.expired.checked_add(1).ok_or_else(overflow)?;
                report.bytes_released = report
                    .bytes_released
                    .checked_add(bytes)
                    .ok_or_else(overflow)?;
            }
        }
        Ok(report)
    }

    /// Moves `id`'s overlay to `sink` and gives back its bytes. Writes its parent makes while it
    /// is spilled still pin their pre-write views here, charged to it, until [`Self::reload`].
    pub fn spill(
        &mut self,
        id: BranchId,
        journal: &mut BranchJournal,
        sink: &mut dyn BranchSpillSink,
    ) -> Result<u64> {
        let branch = self.branch(id)?;
        if branch.desc.parent_id.is_none() {
            return Err(refuse("main cannot be spilled".into()));
        }
        branch.ensure_active()?;
        branch.ensure_leaf()?;
        let mut payload = Vec::new();
        for (tree, key, cell) in branch.overlay.writes.iter() {
            let ops = [role(ROLE_WRITE), op_of(tree, key, cell.value.as_deref())];
            journal.encode_into(id, cell.written_ts, &ops, &mut payload)?;
        }
        for (tree, key, pinned) in branch.overlay.snapshot.iter() {
            let ops = [role(ROLE_SNAPSHOT), op_of(tree, key, pinned.as_deref())];
            journal.encode_into(id, 0, &ops, &mut payload)?;
        }
        for (tree, key, ()) in branch.overlay.reads.iter() {
            let ops = [role(ROLE_READ), EnvelopeOp::Remove { tree, key }];
            journal.encode_into(id, 0, &ops, &mut payload)?;
        }
        let at = sink.append(&payload)?;
        let branch = self.branch_mut(id)?;
        let released = branch.overlay.bytes;
        branch.overlay = BranchOverlay::default();
        branch.charged = branch
            .charged
            .checked_sub(released)
            .ok_or_else(|| corrupt("overlay bytes exceed the branch charge"))?;
        branch.desc.state = BranchState::Spilled(at);
        self.budget.held = self
            .budget
            .held
            .checked_sub(released)
            .ok_or_else(|| corrupt("overlay bytes exceed the bytes held"))?;
        Ok(released)
    }

    /// Reads `id`'s spilled overlay back from `sink`. Its spilled entries win over views pinned
    /// while it was out; refused, unchanged, when the budget can't hold it.
    pub fn reload(&mut self, id: BranchId, sink: &dyn BranchSpillSink) -> Result<()> {
        let branch = self.branch(id)?;
        let BranchState::Spilled(at) = branch.desc.state else {
            return Err(refuse(format!(
                "branch {} is not spilled",
                branch.desc.name
            )));
        };
        let bytes = sink.read(at)?;
        let recovered = recover_frames(bytes)?;
        if recovered.valid_len != bytes.len() {
            return Err(corrupt("spilled branch payload is torn"));
        }
        let mut overlay = BranchOverlay::default();
        for frame in &recovered.frames {
            let mut ops = frame.ops();
            let field = match ops.next() {
                Some(Ok(EnvelopeOp::Header { field, .. })) => field,
                _ => return Err(corrupt("spill frame lacks its role")),
            };
            let (tree, key, value) = write_of(
                ops.next()
                    .ok_or_else(|| corrupt("spill frame lacks its entry"))??,
            )?;
            if ops.next().is_some() {
                return Err(corrupt("spill frame holds more than one entry"));
            }
            let added = match field {
                ROLE_WRITE => {
                    overlay.writes.insert(
                        tree,
                        key,
                        WriteCell {
                            value: value.map(Box::from),
                            written_ts: frame.snap_ts(),
                        },
                    );
                    entry_bytes::<WriteCell>(key.len(), value_len(value))?
                }
                ROLE_SNAPSHOT => {
                    overlay.snapshot.insert(tree, key, value.map(Box::from));
                    entry_bytes::<Option<Box<[u8]>>>(key.len(), value_len(value))?
                }
                ROLE_READ => {
                    overlay.reads.insert(tree, key, ());
                    entry_bytes::<()>(key.len(), 0)?
                }
                _ => return Err(corrupt("spill frame has an unknown role")),
            };
            overlay.bytes = overlay.bytes.checked_add(added).ok_or_else(overflow)?;
        }
        for (tree, key, pinned) in branch.overlay.snapshot.iter() {
            if overlay.writes.contains(tree, key) || overlay.snapshot.contains(tree, key) {
                continue;
            }
            let added = entry_bytes::<Option<Box<[u8]>>>(key.len(), value_len(pinned.as_deref()))?;
            overlay.snapshot.insert(tree, key, pinned.clone());
            overlay.bytes = overlay.bytes.checked_add(added).ok_or_else(overflow)?;
        }
        let pending = branch.overlay.bytes;
        let held = self.budget.admit("branch_reload", pending, overlay.bytes)?;
        let charged = branch
            .charged
            .checked_sub(pending)
            .and_then(|c| c.checked_add(overlay.bytes))
            .ok_or_else(overflow)?;
        let branch = self.branch_mut(id)?;
        branch.overlay = overlay;
        branch.charged = charged;
        branch.desc.state = BranchState::Active;
        self.budget.held = held;
        Ok(())
    }
}

fn role(field: u32) -> EnvelopeOp<'static> {
    EnvelopeOp::Header { field, value: 0 }
}

fn op_of<'a>(tree: u64, key: &'a [u8], value: Option<&'a [u8]>) -> EnvelopeOp<'a> {
    match value {
        Some(value) => EnvelopeOp::Put { tree, key, value },
        None => EnvelopeOp::Remove { tree, key },
    }
}

/// One write of a branch frame: its tree, key, and value (`None` deletes).
type FrameWrite<'a> = (u64, &'a [u8], Option<&'a [u8]>);

fn write_of(op: EnvelopeOp<'_>) -> Result<FrameWrite<'_>> {
    match op {
        EnvelopeOp::Put { tree, key, value } => Ok((tree, key, Some(value))),
        EnvelopeOp::Remove { tree, key } => Ok((tree, key, None)),
        EnvelopeOp::Header { .. } | EnvelopeOp::EscrowAdd { .. } => {
            Err(corrupt("a branch frame holds an op that isn't a write"))
        }
    }
}

/// Where a spilled payload or journal frame sits in a [`BranchSpillSink`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpillRef {
    pub offset: u64,
    pub len: u64,
}

/// The graveyard a cold branch spills to and a journal appends to.
pub trait BranchSpillSink {
    /// Stores `bytes` whole, or refuses having stored none of them.
    fn append(&mut self, bytes: &[u8]) -> Result<SpillRef>;
    /// The bytes stored at `at`.
    fn read(&self, at: SpillRef) -> Result<&[u8]>;
}

/// A [`BranchSpillSink`] in memory, bounded by `limit_bytes`: the simulator beside a disk sink.
pub struct MemorySpillSink {
    bytes: Vec<u8>,
    limit: u64,
}

impl MemorySpillSink {
    #[must_use]
    pub const fn new(limit_bytes: u64) -> Self {
        Self {
            bytes: Vec::new(),
            limit: limit_bytes,
        }
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl BranchSpillSink for MemorySpillSink {
    fn append(&mut self, bytes: &[u8]) -> Result<SpillRef> {
        let offset = u64::try_from(self.bytes.len()).map_err(|_| overflow())?;
        let len = u64::try_from(bytes.len()).map_err(|_| overflow())?;
        if offset.checked_add(len).ok_or_else(overflow)? > self.limit {
            return Err(budget_full("branch_spill_sink", len, offset, self.limit));
        }
        self.bytes
            .try_reserve(bytes.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        self.bytes.extend_from_slice(bytes);
        Ok(SpillRef { offset, len })
    }

    fn read(&self, at: SpillRef) -> Result<&[u8]> {
        let start = usize::try_from(at.offset).map_err(|_| overflow())?;
        let len = usize::try_from(at.len).map_err(|_| overflow())?;
        let end = start.checked_add(len).ok_or_else(overflow)?;
        self.bytes
            .get(start..end)
            .ok_or_else(|| corrupt("spill reference outside the sink"))
    }
}

/// Encodes branch frames once through an [`EnvelopeSlabPool`], recycling its slab after each.
pub struct BranchJournal {
    pool: EnvelopeSlabPool,
}

impl BranchJournal {
    /// The largest frame it writes is `pool`'s slab.
    #[must_use]
    pub const fn new(pool: EnvelopeSlabPool) -> Self {
        Self { pool }
    }

    /// Appends one checksummed frame of `ops`, stamped `branch` and `ts`, to `sink`.
    pub fn append(
        &mut self,
        branch: BranchId,
        ts: u64,
        ops: &[EnvelopeOp<'_>],
        sink: &mut dyn BranchSpillSink,
    ) -> Result<SpillRef> {
        let mut frame = Vec::new();
        self.encode_into(branch, ts, ops, &mut frame)?;
        sink.append(&frame)
    }

    fn encode_into(
        &mut self,
        branch: BranchId,
        ts: u64,
        ops: &[EnvelopeOp<'_>],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let envelope = self.pool.encode(branch.as_u64(), ts, ops)?;
        let copied = match self.pool.bytes(envelope.slice_ref) {
            Some(bytes) => out
                .try_reserve(bytes.len())
                .map(|()| out.extend_from_slice(bytes))
                .map_err(|_| LimboError::OutOfMemory),
            None => Err(corrupt("an encoded frame left its slab")),
        };
        self.pool.mark_commit_ts(envelope, ts)?;
        self.pool.reclaim_through(u64::MAX);
        copied
    }
}

/// The frames of a log up to its first torn or corrupt one.
pub struct RecoveredFrames<'a> {
    pub frames: Vec<EnvelopeSlice<'a>>,
    /// Bytes of `frames`; a log longer than this ends in a torn tail to truncate.
    pub valid_len: usize,
}

/// Decodes `bytes` frame by frame, stopping at the first frame that is cut short or fails its
/// checksums: everything before it is intact, and nothing after it is trusted.
pub fn recover_frames(bytes: &[u8]) -> Result<RecoveredFrames<'_>> {
    let mut frames = Vec::new();
    let mut at = 0usize;
    while let Some(rest) = bytes.get(at..).filter(|rest| !rest.is_empty()) {
        let Some(len_bytes) = rest.get(PAYLOAD_LEN_AT..PAYLOAD_LEN_END) else {
            break;
        };
        let payload_len: [u8; 4] = len_bytes
            .try_into()
            .map_err(|_| corrupt("payload length field is not four bytes"))?;
        let payload_len =
            usize::try_from(u32::from_le_bytes(payload_len)).map_err(|_| overflow())?;
        let total = ENVELOPE_HEADER_BYTES
            .checked_add(payload_len)
            .ok_or_else(overflow)?;
        let Some(frame) = rest.get(..total) else {
            break;
        };
        let Ok(slice) = EnvelopeSlice::decode(frame) else {
            break;
        };
        frames.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
        frames.push(slice);
        at = at.checked_add(total).ok_or_else(overflow)?;
    }
    Ok(RecoveredFrames {
        frames,
        valid_len: at,
    })
}

/// XXH3-128 digest of a prolly chunk or entry.
pub type ProllyDigest = u128;

/// One `(key, value)` entry of a [`ProllyTree`].
pub type ProllyEntry = (Box<[u8]>, Box<[u8]>);

/// How a [`ProllyTree`] cuts chunks: after a child whose digest's low bits under `mask` are all
/// zero, so boundaries depend only on content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProllyConfig {
    mask: u128,
}

impl ProllyConfig {
    /// Chunks average `expected_fanout` children: a power of two of at least two.
    pub fn new(expected_fanout: u64) -> Result<Self> {
        if expected_fanout < 2 || !expected_fanout.is_power_of_two() {
            return Err(refuse(format!(
                "prolly fanout {expected_fanout} is not a power of two of at least 2"
            )));
        }
        let mask = expected_fanout.checked_sub(1).ok_or_else(overflow)?;
        Ok(Self {
            mask: u128::from(mask),
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct ProllyNode {
    digest: ProllyDigest,
    start: usize,
    end: usize,
}

/// A history-independent Merkle tree over sorted `(key, value)` entries: the same map gives the
/// same chunks and root whatever order it was built in.
pub struct ProllyTree {
    entries: Vec<ProllyEntry>,
    /// `levels[0]` chunks `entries`; each higher level chunks the one below; the last is the root.
    levels: Vec<Vec<ProllyNode>>,
    root: ProllyDigest,
}

impl ProllyTree {
    /// Builds the tree of `entries`, refusing a key given twice.
    pub fn build(mut entries: Vec<ProllyEntry>, config: ProllyConfig) -> Result<Self> {
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for pair in entries.windows(2) {
            if let [a, b] = pair {
                if a.0 == b.0 {
                    return Err(refuse("prolly entries repeat a key".into()));
                }
            }
        }
        let mut digests = Vec::new();
        digests
            .try_reserve_exact(entries.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for (key, value) in &entries {
            digests.push(entry_digest(key, value)?);
        }
        let mut levels = Vec::new();
        let mut level = chunk_level(&digests, config)?;
        let mut root = None;
        for _ in 0..=usize::BITS {
            let next: Vec<ProllyDigest> = level.iter().map(|node| node.digest).collect();
            let done = level.len() <= 1;
            levels.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            levels.push(level);
            if done {
                root = next.first().copied();
                break;
            }
            level = chunk_level(&next, config)?;
        }
        let root = root.ok_or_else(|| corrupt("prolly levels did not shrink to one root"))?;
        Ok(Self {
            entries,
            levels,
            root,
        })
    }

    #[must_use]
    pub const fn root(&self) -> ProllyDigest {
        self.root
    }

    /// Levels from the leaf chunks up to the root, both included.
    #[must_use]
    pub fn height(&self) -> usize {
        self.levels.len()
    }

    /// Chunks across every level.
    #[must_use]
    pub fn chunk_count(&self) -> usize {
        self.levels.iter().map(Vec::len).sum()
    }

    fn node(&self, level: usize, index: usize) -> Result<ProllyNode> {
        self.levels
            .get(level)
            .and_then(|nodes| nodes.get(index))
            .copied()
            .ok_or_else(|| corrupt("prolly node outside its level"))
    }

    fn top(&self) -> Result<usize> {
        self.levels
            .len()
            .checked_sub(1)
            .ok_or_else(|| corrupt("prolly tree has no levels"))
    }
}

fn entry_digest(key: &[u8], value: &[u8]) -> Result<ProllyDigest> {
    let mut hasher = XxHash3_128::new();
    let key_len = u64::try_from(key.len()).map_err(|_| overflow())?;
    hasher.write(&key_len.to_le_bytes());
    hasher.write(key);
    hasher.write(value);
    Ok(hasher.finish_128())
}

fn chunk_level(children: &[ProllyDigest], config: ProllyConfig) -> Result<Vec<ProllyNode>> {
    let mut nodes = Vec::new();
    if children.is_empty() {
        nodes.push(ProllyNode {
            digest: XxHash3_128::oneshot(&[]),
            start: 0,
            end: 0,
        });
        return Ok(nodes);
    }
    let mut start = 0usize;
    let mut hasher = XxHash3_128::new();
    for (index, digest) in children.iter().enumerate() {
        hasher.write(&digest.to_le_bytes());
        let end = index.checked_add(1).ok_or_else(overflow)?;
        let size = end.checked_sub(start).ok_or_else(overflow)?;
        let cut = size >= MIN_CHUNK_CHILDREN && digest & config.mask == 0;
        if cut || end == children.len() {
            nodes.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            nodes.push(ProllyNode {
                digest: hasher.finish_128(),
                start,
                end,
            });
            hasher = XxHash3_128::new();
            start = end;
        }
    }
    Ok(nodes)
}

/// The keys two prolly trees disagree on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProllyDiff {
    pub keys: Vec<Box<[u8]>>,
    /// Chunks the walk opened, reading their child digests or entries. A chunk whose digest its
    /// parent lists on both sides is skipped unopened.
    pub visited_chunks: usize,
}

/// Walks both trees level by level from their roots, dropping every chunk whose digest the other
/// side's frontier also holds, and compares entries only under the chunks left at the leaves.
pub fn prolly_diff(a: &ProllyTree, b: &ProllyTree) -> Result<ProllyDiff> {
    if a.root == b.root {
        return Ok(ProllyDiff {
            keys: Vec::new(),
            visited_chunks: 0,
        });
    }
    let mut level_a = a.top()?;
    let mut level_b = b.top()?;
    let mut frontier_a = vec![0usize];
    let mut frontier_b = vec![0usize];
    let mut visited = 0usize;
    loop {
        if level_a == level_b {
            prune_shared(a, level_a, &mut frontier_a, b, &mut frontier_b)?;
            if level_a == 0 {
                break;
            }
        }
        let expand_a = level_a >= level_b;
        let expand_b = level_b >= level_a;
        if expand_a {
            visited = visited.checked_add(frontier_a.len()).ok_or_else(overflow)?;
            frontier_a = expand(a, level_a, &frontier_a)?;
            level_a = level_a.checked_sub(1).ok_or_else(overflow)?;
        }
        if expand_b {
            visited = visited.checked_add(frontier_b.len()).ok_or_else(overflow)?;
            frontier_b = expand(b, level_b, &frontier_b)?;
            level_b = level_b.checked_sub(1).ok_or_else(overflow)?;
        }
    }
    visited = visited
        .checked_add(frontier_a.len())
        .and_then(|n| n.checked_add(frontier_b.len()))
        .ok_or_else(overflow)?;
    let left = leaf_entries(a, &frontier_a)?;
    let right = leaf_entries(b, &frontier_b)?;
    let mut keys = Vec::new();
    let mut left = left.into_iter().peekable();
    let mut right = right.into_iter().peekable();
    loop {
        let differs = match (left.peek(), right.peek()) {
            (None, None) => break,
            (Some((key, _)), None) => {
                let key = *key;
                left.next();
                Some(key)
            }
            (None, Some((key, _))) => {
                let key = *key;
                right.next();
                Some(key)
            }
            (Some((lk, lv)), Some((rk, rv))) => match lk.cmp(rk) {
                std::cmp::Ordering::Less => {
                    let key = *lk;
                    left.next();
                    Some(key)
                }
                std::cmp::Ordering::Greater => {
                    let key = *rk;
                    right.next();
                    Some(key)
                }
                std::cmp::Ordering::Equal => {
                    let key = *lk;
                    let same = lv == rv;
                    left.next();
                    right.next();
                    if same {
                        None
                    } else {
                        Some(key)
                    }
                }
            },
        };
        if let Some(key) = differs {
            keys.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            keys.push(Box::from(key));
        }
    }
    Ok(ProllyDiff {
        keys,
        visited_chunks: visited,
    })
}

fn prune_shared(
    a: &ProllyTree,
    level: usize,
    frontier_a: &mut Vec<usize>,
    b: &ProllyTree,
    frontier_b: &mut Vec<usize>,
) -> Result<()> {
    let mut in_a = BTreeSet::new();
    for index in frontier_a.iter() {
        in_a.insert(a.node(level, *index)?.digest);
    }
    let mut in_b = BTreeSet::new();
    for index in frontier_b.iter() {
        in_b.insert(b.node(level, *index)?.digest);
    }
    let mut kept_a = Vec::new();
    for index in frontier_a.iter() {
        if !in_b.contains(&a.node(level, *index)?.digest) {
            kept_a.push(*index);
        }
    }
    let mut kept_b = Vec::new();
    for index in frontier_b.iter() {
        if !in_a.contains(&b.node(level, *index)?.digest) {
            kept_b.push(*index);
        }
    }
    *frontier_a = kept_a;
    *frontier_b = kept_b;
    Ok(())
}

fn expand(tree: &ProllyTree, level: usize, frontier: &[usize]) -> Result<Vec<usize>> {
    let mut children = Vec::new();
    for index in frontier {
        let node = tree.node(level, *index)?;
        children
            .try_reserve(node.end.saturating_sub(node.start))
            .map_err(|_| LimboError::OutOfMemory)?;
        children.extend(node.start..node.end);
    }
    Ok(children)
}

fn leaf_entries<'t>(tree: &'t ProllyTree, frontier: &[usize]) -> Result<Vec<(&'t [u8], &'t [u8])>> {
    let mut out = Vec::new();
    for index in frontier {
        let node = tree.node(0, *index)?;
        let entries = tree
            .entries
            .get(node.start..node.end)
            .ok_or_else(|| corrupt("prolly leaf outside its entries"))?;
        out.try_reserve(entries.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        out.extend(entries.iter().map(|(k, v)| (&**k, &**v)));
    }
    Ok(out)
}
