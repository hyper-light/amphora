//! Logical `Versioned` read sets and pure unshifted-bound `EscrowSpec` log-order rebase
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2; AC-T1.8.R1–R3).
//!
//! Every `amphora.delta.v2\0` write optionally carries its logical [`LogicalReadSet`] and
//! [`EscrowSpec`]s. When the leader appends a write (or chained batch) prepared on an older base
//! `orig_base < before`, it walks every intervening entry `(orig_base + 1 ..= before)` (applied OR
//! unapplied in the leader's Raft log). Standard OCC rebase succeeds iff zero intervening entries
//! mutated any key, range, header field, or `schema_cookie` read or written by the transaction.
//! Commutative [`EscrowSpec`] updates are additionally validated via `EscrowSpec::validate_against_record`
//! / `validate_log_rebase` (unshifted `where_min..=where_max` on pre-image, `IntDomain`/`CHECK`/width
//! on post-image, zero non-escrow/DDL/other-column/schema mutations). Any conflict leaves the write
//! un-rebased so it fails deterministically before mutation — never `Fatal` on apply.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use amphora_engine::ValueRef;
use amphora_engine::schema::Schema;
use amphora_engine::storage::versioned::escrow_bamboo::{
    EscrowSpec, IntDomain, patch_record_int_column,
};
use amphora_engine::storage::versioned::redo::{self, HEADER_DELTA_TREE, Op};
use amphora_engine::storage::versioned::txn_arena::{HeaderDelta, HeaderMetadata};
use amphora_engine::storage::versioned::version::{SpeculativeReadRange, SpeculativeReadSet};
use amphora_engine::types::{ImmutableRecordRef, IndexInfo, KeyInfo, compare_immutable_iter};
use hyper_durable::Point;
use serde::{Deserialize, Serialize};

/// Wire representation of one inclusive key range read on `tree`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WireReadRange {
    pub(crate) tree: u64,
    pub(crate) start: Option<Vec<u8>>,
    pub(crate) end: Option<Vec<u8>>,
}

impl From<&SpeculativeReadRange> for WireReadRange {
    fn from(range: &SpeculativeReadRange) -> Self {
        Self {
            tree: range.tree,
            start: range.start.clone(),
            end: range.end.clone(),
        }
    }
}

/// Logical `Versioned` read set carried inside an `amphora.delta.v2\0` entry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LogicalReadSet {
    pub(crate) read_keys: Vec<(u64, Vec<u8>)>,
    pub(crate) read_ranges: Vec<WireReadRange>,
    /// Bitmask of [`HeaderDelta`] fields read (`HeaderDelta::BIT_*`).
    pub(crate) header_fields_read: u16,
    /// `schema_cookie` observed during speculative capture, if read.
    pub(crate) schema_cookie_read: Option<u32>,
}

impl From<&SpeculativeReadSet> for LogicalReadSet {
    fn from(set: &SpeculativeReadSet) -> Self {
        Self {
            read_keys: set.read_keys.clone(),
            read_ranges: set.read_ranges.iter().map(WireReadRange::from).collect(),
            header_fields_read: set.header_fields_read,
            schema_cookie_read: set.schema_cookie_read,
        }
    }
}

impl LogicalReadSet {
    /// What the commit of a READ COMMITTED transaction that wrote `ops`, its statements planned at
    /// `schema_cookie`, is checked for. PostgreSQL validates none of a statement's reads at this
    /// level (REL_19_0 doc/src/sgml/mvcc.sgml, "Read Committed Isolation Level"), but a foreign
    /// key's check reads the rows as they are when it runs, whatever the snapshot
    /// (src/backend/utils/adt/ri_triggers.c, `RI_FKey_check` and `ri_restrict`): those probes are
    /// kept, and everything `read` holds if the keys can't be resolved. A unique key needs none of
    /// them: two writes of one key conflict as writes ([`claims_a_taken_key`]).
    pub(crate) fn of_constraints(
        read: &SpeculativeReadSet,
        ops: &[Op],
        schema: &Schema,
        schema_cookie: u32,
    ) -> Self {
        let mut kept = Self::from(read);
        kept.schema_cookie_read = Some(kept.schema_cookie_read.unwrap_or(schema_cookie));
        if let Ok(probed) = foreign_key_probes(ops, schema) {
            kept.read_keys.retain(|(tree, _)| probed.contains(tree));
            kept.read_ranges
                .retain(|range| probed.contains(&range.tree));
        }
        kept
    }
}

/// The trees the foreign-key checks of a transaction that wrote `ops` look in: the referenced key's,
/// for a table it put rows in, and the referencing table's and its indexes', for a key it took away.
fn foreign_key_probes(ops: &[Op], schema: &Schema) -> anyhow::Result<BTreeSet<u64>> {
    let (mut put, mut removed) = (BTreeSet::new(), BTreeSet::new());
    for op in ops {
        match op {
            Op::Put { tree, .. } | Op::EscrowAdd { tree, .. } => put.insert(*tree),
            Op::Remove { tree, .. } => removed.insert(*tree),
            _ => continue,
        };
    }
    let mut probed = BTreeSet::new();
    for table in schema.tables.values() {
        let Some(child) = table.btree().filter(|child| !child.foreign_keys.is_empty()) else {
            continue;
        };
        let rows = u64::try_from(child.root_page)?;
        for key in schema.resolved_fks_for_child(&child.name)? {
            let referenced = match &key.parent_unique_index {
                Some(index) => index.root_page,
                None => {
                    schema
                        .get_btree_table(&key.fk.parent_table)
                        .ok_or_else(|| anyhow::anyhow!("no table {}", key.fk.parent_table))?
                        .root_page
                }
            };
            let referenced = u64::try_from(referenced)?;
            if put.contains(&rows) {
                probed.insert(referenced);
            }
            if removed.contains(&referenced) {
                probed.insert(rows);
                for index in schema.get_indices(&child.name) {
                    probed.insert(u64::try_from(index.root_page)?);
                }
            }
        }
    }
    Ok(probed)
}

/// The part of a READ COMMITTED transaction first written under a later statement's snapshot than
/// its delta's base (docs/design/postgres.md, "Decision (`RAFT-V7-S2B`...)").
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Step {
    /// The log index that snapshot covers: only an entry past it can conflict with the step.
    pub(crate) base_index: u64,
    /// How many of the delta's ops are the step's, the steps' ops one after another at its end.
    pub(crate) ops: u64,
    pub(crate) read_set: LogicalReadSet,
}

/// Wire-serializable [`EscrowSpec`] carrying unshifted pre-image `WHERE` bounds and post-image
/// domain/`CHECK`/width bounds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WireEscrowSpec {
    pub(crate) tree: u64,
    pub(crate) key: Vec<u8>,
    pub(crate) col_idx: u16,
    pub(crate) delta: i64,
    pub(crate) domain_bits: u8,
    pub(crate) min_bound: Option<i64>,
    pub(crate) max_bound: Option<i64>,
    pub(crate) where_min: Option<i64>,
    pub(crate) where_max: Option<i64>,
    pub(crate) max_inline_bytes: u64,
}

impl TryFrom<&EscrowSpec> for WireEscrowSpec {
    type Error = amphora_api::Refusal;

    fn try_from(spec: &EscrowSpec) -> Result<Self, Self::Error> {
        let domain_bits = match spec.domain {
            IntDomain::Int4 => 4,
            IntDomain::Int8 => 8,
        };
        let max_inline_bytes = u64::try_from(spec.max_inline_bytes)
            .map_err(|_| amphora_api::invalid("escrow spec", "max_inline_bytes overflow"))?;
        Ok(Self {
            tree: spec.tree,
            key: spec.key.clone(),
            col_idx: spec.col_idx,
            delta: spec.delta,
            domain_bits,
            min_bound: spec.min_bound,
            max_bound: spec.max_bound,
            where_min: spec.where_min,
            where_max: spec.where_max,
            max_inline_bytes,
        })
    }
}

impl TryFrom<WireEscrowSpec> for EscrowSpec {
    type Error = amphora_api::Refusal;

    fn try_from(wire: WireEscrowSpec) -> Result<Self, Self::Error> {
        let domain = match wire.domain_bits {
            4 => IntDomain::Int4,
            8 => IntDomain::Int8,
            _ => {
                return Err(amphora_api::invalid(
                    "escrow spec",
                    "unknown integer domain tag",
                ));
            }
        };
        let max_inline_bytes = usize::try_from(wire.max_inline_bytes)
            .map_err(|_| amphora_api::invalid("escrow spec", "max_inline_bytes out of range"))?;
        Ok(Self {
            tree: wire.tree,
            key: wire.key,
            col_idx: wire.col_idx,
            delta: wire.delta,
            domain,
            min_bound: wire.min_bound,
            max_bound: wire.max_bound,
            where_min: wire.where_min,
            where_max: wire.where_max,
            max_inline_bytes,
        })
    }
}

/// What an intervening Raft log entry wrote, for the leader's backward OCC/Escrow walk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Wrote {
    /// Empty Raft no-op or internal `PitrClose` entry: disjoint from user tables and schema.
    Empty,
    /// Resolved `Versioned` delta operations and optional sparse header delta.
    Delta {
        ops: Vec<Op>,
        header_delta: Option<HeaderDelta>,
    },
    /// ConfChange, seed, class, member bound, lock delta, or undecodable entry: blocks rebase.
    Opaque,
}

/// [`Wrote`], borrowed from where it is kept: a log entry already read, or a write still in line.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Says<'a> {
    Empty,
    Delta {
        ops: &'a [Op],
        header_delta: Option<HeaderDelta>,
    },
    Opaque,
}

impl<'a> From<&'a Wrote> for Says<'a> {
    fn from(wrote: &'a Wrote) -> Self {
        match wrote {
            Wrote::Empty => Self::Empty,
            Wrote::Delta { ops, header_delta } => Self::Delta {
                ops,
                header_delta: *header_delta,
            },
            Wrote::Opaque => Self::Opaque,
        }
    }
}

/// `wrote`, each with its index in the log, borrowed for a check ([`RebaseContext`]).
pub(crate) fn said(wrote: &[(u64, Wrote)]) -> Vec<(u64, Says<'_>)> {
    wrote
        .iter()
        .map(|(index, wrote)| (*index, wrote.into()))
        .collect()
}

impl Wrote {
    /// The bytes its operations hold in memory.
    pub(crate) fn held_bytes(&self) -> usize {
        match self {
            Self::Delta { ops, .. } => ops_bytes(ops),
            Self::Empty | Self::Opaque => 0,
        }
    }
}

impl From<Write> for Wrote {
    /// What the write's entry says it wrote ([`wrote`]), its operations moved out of it.
    fn from(write: Write) -> Self {
        if write.locked {
            return Self::Opaque;
        }
        let mut ops = write.ops;
        for step in write.later.into_iter().rev() {
            ops.extend(step.ops);
        }
        Self::Delta {
            ops,
            header_delta: write.header_delta,
        }
    }
}

/// The bytes of every slot `held` has allocated, filled or not.
fn slots_bytes<T>(held: &Vec<T>) -> usize {
    held.capacity().saturating_mul(std::mem::size_of::<T>())
}

/// The bytes `ops` hold in memory.
fn ops_bytes(ops: &Vec<Op>) -> usize {
    ops.iter().fold(slots_bytes(ops), |bytes, op| {
        let held = match op {
            Op::Put { key, value, .. } => key.capacity().saturating_add(value.capacity()),
            Op::Remove { key, .. } | Op::EscrowAdd { key, .. } => key.capacity(),
            Op::Ordered { order, .. } => order.capacity(),
            Op::Made { .. } | Op::Dropped { .. } | Op::Header(_) | Op::EpochSeal { .. } => 0,
        };
        bytes.saturating_add(held)
    })
}

/// A decoded `amphora.delta.v2\0` write eligible for OCC/Escrow log-order rebasing.
#[derive(Debug)]
pub(crate) struct Write {
    pub(crate) base: Point,
    pub(crate) ops: Vec<Op>,
    pub(crate) header_delta: Option<HeaderDelta>,
    pub(crate) escrow_specs: Vec<EscrowSpec>,
    pub(crate) orig_schema_cookie: u32,
    pub(crate) read_set: LogicalReadSet,
    /// Its later steps, the last first, each a write of its own with its own base; `ops` are the
    /// first's.
    pub(crate) later: Vec<Write>,
    /// Byte offset of the 16-byte fixed little-endian `(base_index, base_term)` pair inside the
    /// raw (possibly `closed::stamp`-wrapped) entry slice.
    base_offset: usize,
    /// True for lock-stamped deltas (no OCC read set): may advance only across [`Wrote::Empty`]
    /// entries (e.g. pre-jump `PitrClose` or election no-ops), never across data deltas.
    empty_only: bool,
    /// A lock-stamped delta: its apply writes more than its operations say, so no write behind it
    /// is checked past it.
    locked: bool,
}

impl Write {
    /// Decodes a rebasable `amphora.delta.v2\0` write (inside an optional `closed::stamp`),
    /// returning `None` only for non-deltas or malformed frames. Lock-stamped deltas decode with
    /// `empty_only = true` so they may step over [`Wrote::Empty`] entries (`PitrClose`) while
    /// still refusing any intervening [`Wrote::Delta`].
    pub(crate) fn decode(data: &[u8]) -> Option<Self> {
        let (_, inner) = super::closed::open(data).ok()?;
        if !inner.starts_with(super::DELTA_V2_MAGIC) {
            return None;
        }
        let prefix_offset = data.len().checked_sub(inner.len())?;
        let base_offset = prefix_offset.checked_add(super::DELTA_V2_MAGIC.len())?;
        if base_offset.checked_add(16)? > data.len() {
            return None;
        }
        Self::of(super::Prepared::decode(inner).ok()?, base_offset)
    }

    /// What `prepared` says once its entry holds its base at `base_offset`; none where its steps
    /// count more operations than it holds.
    pub(crate) fn of(prepared: super::Prepared, base_offset: usize) -> Option<Self> {
        let locked = prepared.lock.is_some()
            || prepared.pg_intent.is_some()
            || !prepared.set_range_fences.is_empty();
        let (empty_only, read_set) = match (locked, prepared.read_set) {
            (false, Some(read_set)) => (false, read_set),
            _ => (true, LogicalReadSet::default()),
        };
        let mut ops = prepared.ops;
        let mut later = Vec::with_capacity(prepared.later.len());
        for step in prepared.later.into_iter().rev() {
            let at = ops.len().checked_sub(usize::try_from(step.ops).ok()?)?;
            later.push(Self {
                base: Point {
                    index: step.base_index,
                    term: prepared.base_term,
                },
                ops: ops.split_off(at),
                header_delta: prepared.header_delta,
                escrow_specs: Vec::new(),
                orig_schema_cookie: prepared.orig_schema_cookie,
                read_set: step.read_set,
                later: Vec::new(),
                base_offset,
                empty_only,
                locked,
            });
        }
        Some(Self {
            base: Point {
                index: prepared.base_index,
                term: prepared.base_term,
            },
            ops,
            header_delta: prepared.header_delta,
            escrow_specs: prepared.escrow_specs,
            orig_schema_cookie: prepared.orig_schema_cookie,
            read_set,
            later,
            base_offset,
            empty_only,
            locked,
        })
    }

    /// What it writes, a part for each of its steps in the order of its entry's operations.
    pub(crate) fn says(&self) -> impl Iterator<Item = Says<'_>> {
        std::iter::once(self)
            .chain(self.later.iter().rev())
            .map(|step| {
                if step.locked {
                    Says::Opaque
                } else {
                    Says::Delta {
                        ops: &step.ops,
                        header_delta: step.header_delta,
                    }
                }
            })
    }

    /// The bytes it holds in memory: the slots its vectors have allocated, as splitting a step off and
    /// filtering its reads leave some of them free, and what is in them.
    pub(crate) fn held_bytes(&self) -> usize {
        let own = std::mem::size_of::<Self>().saturating_add(slots_bytes(&self.later));
        std::iter::once(self)
            .chain(&self.later)
            .fold(own, |bytes, step| {
                let reads = &step.read_set;
                let keys = reads
                    .read_keys
                    .iter()
                    .fold(slots_bytes(&reads.read_keys), |bytes, (_, key)| {
                        bytes.saturating_add(key.capacity())
                    });
                let ranges = reads.read_ranges.iter().fold(
                    slots_bytes(&reads.read_ranges),
                    |bytes, range| {
                        bytes
                            .saturating_add(range.start.as_ref().map_or(0, Vec::capacity))
                            .saturating_add(range.end.as_ref().map_or(0, Vec::capacity))
                    },
                );
                let specs = step
                    .escrow_specs
                    .iter()
                    .fold(slots_bytes(&step.escrow_specs), |bytes, spec| {
                        bytes.saturating_add(spec.key.capacity())
                    });
                bytes
                    .saturating_add(ops_bytes(&step.ops))
                    .saturating_add(keys)
                    .saturating_add(ranges)
                    .saturating_add(specs)
            })
    }

    /// Returns a copy of `data` with its fixed 16-byte `(base_index, base_term)` updated to `to`
    /// in place (preserving length and any enclosing `closed::stamp`).
    pub(crate) fn rebased(&self, data: &[u8], to: Point) -> Option<Vec<u8>> {
        let mut bytes = data.to_vec();
        self.move_to(&mut bytes, to)?;
        Some(bytes)
    }

    /// Writes `to` as the base of this write's entry `data`, in place; none where `data` ends
    /// before it.
    pub(crate) fn move_to(&self, data: &mut [u8], to: Point) -> Option<()> {
        let end = self.base_offset.checked_add(16)?;
        let target = data.get_mut(self.base_offset..end)?;
        let (idx_dst, term_dst) = target.split_at_mut(8);
        idx_dst.copy_from_slice(&to.index.to_le_bytes());
        term_dst.copy_from_slice(&to.term.to_le_bytes());
        Some(())
    }

    /// Checks whether this write's non-escrow reads/writes are untouched by a single intervening
    /// entry `wrote`, at `index` in the log. (Escrow validation across the full intervening log
    /// slice is performed by [`validate_rebase`].)
    pub(crate) fn untouched_by<'w>(
        &self,
        index: u64,
        wrote: impl Into<Says<'w>>,
        internal_trees: &[u64],
        is_byte_order: &impl Fn(u64) -> bool,
    ) -> bool {
        match wrote.into() {
            Says::Empty => true,
            Says::Opaque => false,
            Says::Delta { .. } if self.empty_only => false,
            Says::Delta { ops, header_delta } => {
                self.disjoint_from_delta(ops, header_delta, internal_trees, is_byte_order)
                    && self
                        .later
                        .iter()
                        .filter(|step| index > step.base.index)
                        .all(|step| {
                            step.disjoint_from_delta(
                                ops,
                                header_delta,
                                internal_trees,
                                is_byte_order,
                            )
                        })
            }
        }
    }

    fn touches_internal(&self, tree: u64) -> bool {
        self.read_set.read_keys.iter().any(|(t, _)| *t == tree)
            || self.read_set.read_ranges.iter().any(|r| r.tree == tree)
            || self.ops.iter().any(|op| op_tree(op) == Some(tree))
    }

    fn has_ddl(&self) -> bool {
        self.ops.iter().any(op_is_ddl)
            || self
                .header_delta
                .is_some_and(|d| (d.mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0)
    }

    fn is_escrow_target_col(&self, tree: u64, key: &[u8], col_idx: u16) -> bool {
        self.escrow_specs
            .iter()
            .any(|spec| spec.tree == tree && spec.key.as_slice() == key && spec.col_idx == col_idx)
    }

    fn disjoint_from_delta(
        &self,
        other_ops: &[Op],
        other_header: Option<HeaderDelta>,
        internal_trees: &[u64],
        is_byte_order: &impl Fn(u64) -> bool,
    ) -> bool {
        // 1. Header fields and schema_cookie checks.
        let other_header_mask = collect_header_mask(other_ops, other_header);
        if (self.read_set.header_fields_read & other_header_mask) != 0 {
            return false;
        }
        let own_header_mask = collect_header_mask(&self.ops, self.header_delta);
        if (own_header_mask & other_header_mask) != 0 {
            return false;
        }
        let other_ddl = other_ops.iter().any(op_is_ddl)
            || (other_header_mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0;
        if other_ddl && (self.read_set.schema_cookie_read.is_some() || self.has_ddl()) {
            return false;
        }
        if let Some(expected_cookie) = self.read_set.schema_cookie_read
            && schema_cookie_changed(other_ops, other_header, expected_cookie)
        {
            return false;
        }

        // 2. Per-op checks against read_keys, read_ranges, and non-escrow write_keys.
        for op in other_ops {
            if matches!(op, Op::Header(_) | Op::EpochSeal { .. }) {
                continue;
            }
            if matches!(op, Op::Put { tree, .. } if *tree == HEADER_DELTA_TREE) {
                continue;
            }
            let Some(tree) = op_tree(op) else {
                return false;
            };
            if internal_trees.contains(&tree) && !self.touches_internal(tree) {
                continue;
            }
            match op {
                Op::Made { tree } | Op::Dropped { tree } | Op::Ordered { tree, .. } => {
                    if self.read_set.read_keys.iter().any(|(t, _)| t == tree)
                        || self.read_set.read_ranges.iter().any(|r| r.tree == *tree)
                        || self.ops.iter().any(|own| op_tree(own) == Some(*tree))
                    {
                        return false;
                    }
                }
                Op::Put { tree, key, .. }
                | Op::Remove { tree, key }
                | Op::EscrowAdd { tree, key, .. } => {
                    if self
                        .read_set
                        .read_keys
                        .iter()
                        .any(|(t, k)| t == tree && k.as_slice() == key.as_slice())
                    {
                        return false;
                    }
                    for range in &self.read_set.read_ranges {
                        if range.tree != *tree {
                            continue;
                        }
                        if range_hits_key(range, key, is_byte_order(*tree)) {
                            return false;
                        }
                    }
                    // Write-write conflict on non-escrow mutations (escrow targets are validated
                    // separately by `EscrowSpec::validate_against_record` / `validate_log_rebase`).
                    let other_escrow_col = match op {
                        Op::EscrowAdd { col_idx, .. } => Some(*col_idx),
                        _ => None,
                    };
                    for own in &self.ops {
                        match own {
                            Op::Put {
                                tree: ot, key: ok, ..
                            }
                            | Op::Remove { tree: ot, key: ok }
                                if ot == tree && ok.as_slice() == key.as_slice() =>
                            {
                                return false;
                            }
                            Op::EscrowAdd {
                                tree: ot,
                                key: ok,
                                col_idx: ocol,
                                ..
                            } if ot == tree
                                && ok.as_slice() == key.as_slice()
                                && other_escrow_col != Some(*ocol) =>
                            {
                                return false;
                            }
                            Op::EscrowAdd {
                                tree: ot,
                                key: ok,
                                col_idx: ocol,
                                ..
                            } if ot == tree
                                && ok.as_slice() == key.as_slice()
                                && !self.is_escrow_target_col(*tree, key, *ocol) =>
                            {
                                return false;
                            }
                            _ => {}
                        }
                    }
                }
                Op::Header(_) | Op::EpochSeal { .. } => {}
            }
        }
        true
    }
}

/// Context describing the leader's log slice and storage lookup callbacks for [`validate_rebase`].
pub(crate) struct RebaseContext<'a, FByte, FRow> {
    pub(crate) orig_base_index: u64,
    pub(crate) applied_index: u64,
    /// What was written after the writes' snapshot, by index, a part for each step of a write.
    pub(crate) intervening: &'a [(u64, Says<'a>)],
    pub(crate) prior_unapplied: &'a [(u64, Says<'a>)],
    pub(crate) internal_trees: &'a [u64],
    pub(crate) is_byte_order: FByte,
    /// The unique indexes the writes put entries in, by tree, whose entries end in their row's
    /// rowid ([`claims_a_taken_key`]).
    pub(crate) unique: &'a BTreeMap<u64, IndexInfo>,
    pub(crate) read_applied_row: FRow,
}

/// Validates rebasing `writes` across EVERY intervening entry `(orig_base + 1 ..= before)` (both
/// applied and unapplied), checking both logical OCC read/write disjointness AND pure
/// unshifted-bound `EscrowSpec` pre-image `WHERE` + post-image `IntDomain`/`CHECK`/width bounds.
pub(crate) fn validate_rebase<FByte, FRow>(
    writes: &[Write],
    ctx: &RebaseContext<'_, FByte, FRow>,
) -> bool
where
    FByte: Fn(u64) -> bool,
    FRow: Fn(u64, &[u8]) -> Option<Vec<u8>>,
{
    if writes.is_empty() {
        return false;
    }
    // Any tree whose order or existence changed in an unapplied entry cannot be assumed to use
    // applied storage's raw byte order.
    let mut unapplied_order_trees: Vec<u64> = Vec::new();
    // Nor is it known what an index made or changed there keeps unique. A table's tree has no order.
    let mut unapplied_indexes: BTreeSet<u64> = BTreeSet::new();
    for (_, wrote) in ctx.prior_unapplied.iter().chain(ctx.intervening.iter()) {
        if let Says::Delta { ops, .. } = *wrote {
            for op in ops {
                if let Op::Made { tree } | Op::Dropped { tree } | Op::Ordered { tree, .. } = op
                    && !unapplied_order_trees.contains(tree)
                {
                    unapplied_order_trees.push(*tree);
                }
                if let Op::Ordered { tree, .. } = op {
                    unapplied_indexes.insert(*tree);
                }
            }
        }
    }
    let effective_byte_order =
        |tree: u64| !unapplied_order_trees.contains(&tree) && (ctx.is_byte_order)(tree);

    for (index, wrote) in ctx.intervening {
        if matches!(wrote, Says::Opaque) {
            return false;
        }
        if writes.iter().any(|write| {
            !write.untouched_by(*index, *wrote, ctx.internal_trees, &effective_byte_order)
        }) {
            return false;
        }
    }
    if claims_a_taken_key(writes, ctx.intervening, ctx.unique, &unapplied_indexes) {
        return false;
    }

    // Validate every `EscrowSpec` in `writes` against the exact log-ordered intervening ops.
    let mut all_intervening_ops: Vec<&Op> = Vec::new();
    let mut all_intervening_headers: Vec<HeaderDelta> = Vec::new();
    for (_, wrote) in ctx.intervening {
        if let Says::Delta { ops, header_delta } = *wrote {
            for op in ops {
                all_intervening_ops.push(op);
            }
            if let Some(delta) = header_delta {
                all_intervening_headers.push(delta);
            }
        }
    }

    // Track cumulative deltas emitted by earlier writes within this SAME rebased batch so two
    // chained writes targeting the same escrow column validate sequentially.
    let mut intra_batch_ops: Vec<Op> = Vec::new();
    let mut intra_batch_headers: Vec<HeaderDelta> = Vec::new();
    for write in writes {
        if !write.escrow_specs.is_empty() {
            let mut same_write_seen: BTreeSet<(u64, Vec<u8>, u16)> = BTreeSet::new();
            for spec in &write.escrow_specs {
                if !same_write_seen.insert((spec.tree, spec.key.clone(), spec.col_idx)) {
                    return false;
                }
                if !validate_single_escrow_spec(
                    spec,
                    write.orig_schema_cookie,
                    ctx,
                    &all_intervening_ops,
                    &all_intervening_headers,
                    &intra_batch_ops,
                    &intra_batch_headers,
                ) {
                    return false;
                }
            }
        }
        intra_batch_ops.extend(write.ops.iter().cloned());
        for step in &write.later {
            intra_batch_ops.extend(step.ops.iter().cloned());
        }
        if let Some(delta) = write.header_delta {
            intra_batch_headers.push(delta);
        }
    }
    true
}

/// Whether a write puts an entry in a unique index under a key an intervening entry put another
/// row's under since the write's snapshot. Such an index keys a row by its columns and its rowid, so
/// the two entries differ as bytes: a conflict between writes, whatever either transaction read.
/// Each step's own keys are sorted once, so the cost is `(own + intervening) * log own`.
fn claims_a_taken_key(
    writes: &[Write],
    intervening: &[(u64, Says<'_>)],
    unique: &BTreeMap<u64, IndexInfo>,
    unapplied_indexes: &BTreeSet<u64>,
) -> bool {
    let put_since = |since: Option<u64>, tree: u64| {
        intervening
            .iter()
            .filter(move |(index, _)| since.is_none_or(|since| *index > since))
            .filter_map(|(_, wrote)| match *wrote {
                Says::Delta { ops, .. } => Some(ops),
                Says::Empty | Says::Opaque => None,
            })
            .flatten()
            .filter_map(move |op| match op {
                Op::Put { tree: t, key, .. } if *t == tree => Some(key.as_slice()),
                _ => None,
            })
    };
    let steps = writes.iter().flat_map(|write| {
        std::iter::once((None, &write.ops)).chain(
            write
                .later
                .iter()
                .map(|step| (Some(step.base.index), &step.ops)),
        )
    });
    for (since, ops) in steps {
        let mut own: BTreeMap<u64, Vec<&[u8]>> = BTreeMap::new();
        for op in ops {
            if let Op::Put { tree, key, .. } = op
                && (unique.contains_key(tree) || unapplied_indexes.contains(tree))
            {
                own.entry(*tree).or_default().push(key);
            }
        }
        for (tree, mut keys) in own {
            let Some(index) = unique
                .get(&tree)
                .filter(|_| !unapplied_indexes.contains(&tree))
            else {
                if put_since(since, tree).next().is_some() {
                    return true;
                }
                continue;
            };
            // A key that can't be read is taken for one another holds.
            let mut unreadable = false;
            keys.retain(|key| {
                !has_null(index, key).unwrap_or_else(|_| {
                    unreadable = true;
                    false
                })
            });
            let mut order = |a: &[u8], b: &[u8]| {
                compare_columns(index, a, b).unwrap_or_else(|_| {
                    unreadable = true;
                    Ordering::Equal
                })
            };
            keys.sort_unstable_by(|a, b| order(a, b));
            let taken = put_since(since, tree)
                .any(|key| keys.binary_search_by(|own| order(own, key)).is_ok());
            if taken || unreadable {
                return true;
            }
        }
    }
    false
}

/// The key columns of a unique index's entries: all but the rowid that ends them.
fn unique_columns(index: &IndexInfo) -> &[KeyInfo] {
    index
        .key_info
        .split_last()
        .map_or(&[], |(_rowid, columns)| columns)
}

/// Whether a key column of the entry is NULL: such a key is never another's (NULLS DISTINCT, 19's
/// default).
fn has_null(index: &IndexInfo, key: &[u8]) -> amphora_engine::Result<bool> {
    let columns = unique_columns(index).len();
    for value in ImmutableRecordRef::from_bin_record(key)
        .iter()?
        .take(columns)
    {
        if matches!(value?, ValueRef::Null) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn compare_columns(index: &IndexInfo, a: &[u8], b: &[u8]) -> amphora_engine::Result<Ordering> {
    compare_immutable_iter(
        ImmutableRecordRef::from_bin_record(a).iter()?,
        ImmutableRecordRef::from_bin_record(b).iter()?,
        unique_columns(index),
    )
}

fn validate_single_escrow_spec<FByte, FRow>(
    spec: &EscrowSpec,
    orig_schema_cookie: u32,
    ctx: &RebaseContext<'_, FByte, FRow>,
    all_intervening_ops: &[&Op],
    all_intervening_headers: &[HeaderDelta],
    intra_batch_ops: &[Op],
    intra_batch_headers: &[HeaderDelta],
) -> bool
where
    FByte: Fn(u64) -> bool,
    FRow: Fn(u64, &[u8]) -> Option<Vec<u8>>,
{
    for delta in all_intervening_headers
        .iter()
        .chain(intra_batch_headers.iter())
    {
        if (delta.mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0
            && delta.values.schema_cookie != orig_schema_cookie
        {
            return false;
        }
    }
    if ctx.orig_base_index <= ctx.applied_index {
        let Some(base_record) = (ctx.read_applied_row)(spec.tree, &spec.key) else {
            return false;
        };
        let mut unapplied_deltas: Vec<i64> = Vec::new();
        for op in all_intervening_ops {
            if !op_compatible_with_escrow(spec, orig_schema_cookie, op) {
                return false;
            }
        }
        for (idx, wrote) in ctx.intervening {
            if *idx <= ctx.applied_index {
                continue;
            }
            if let Says::Delta { ops, .. } = *wrote {
                for op in ops {
                    if let Op::EscrowAdd {
                        tree,
                        key,
                        col_idx,
                        delta,
                    } = op
                        && *tree == spec.tree
                        && key.as_slice() == spec.key.as_slice()
                        && *col_idx == spec.col_idx
                    {
                        unapplied_deltas.push(*delta);
                    }
                }
            }
        }
        for op in intra_batch_ops {
            if !op_compatible_with_escrow(spec, orig_schema_cookie, op) {
                return false;
            }
            if let Op::EscrowAdd {
                tree,
                key,
                col_idx,
                delta,
            } = op
                && *tree == spec.tree
                && key.as_slice() == spec.key.as_slice()
                && *col_idx == spec.col_idx
            {
                unapplied_deltas.push(*delta);
            }
        }
        spec.validate_against_record(&base_record, &unapplied_deltas)
            .is_ok()
    } else {
        let mut base_record = (ctx.read_applied_row)(spec.tree, &spec.key);
        for (_, wrote) in ctx.prior_unapplied {
            let ops = match *wrote {
                Says::Empty => continue,
                Says::Opaque => return false,
                Says::Delta { ops, .. } => ops,
            };
            for op in ops {
                match op {
                    Op::Put { tree, key, value }
                        if *tree == spec.tree && key.as_slice() == spec.key.as_slice() =>
                    {
                        base_record = Some(value.clone());
                    }
                    Op::Remove { tree, key }
                        if *tree == spec.tree && key.as_slice() == spec.key.as_slice() =>
                    {
                        base_record = None;
                    }
                    Op::Dropped { tree } if *tree == spec.tree => {
                        base_record = None;
                    }
                    Op::EscrowAdd {
                        tree,
                        key,
                        col_idx,
                        delta,
                    } if *tree == spec.tree && key.as_slice() == spec.key.as_slice() => {
                        let Some(ref record) = base_record else {
                            return false;
                        };
                        let Some(cur) = amphora_engine::storage::versioned::escrow_bamboo::read_record_int_column(record, *col_idx).ok().flatten() else {
                            return false;
                        };
                        let Some(next) = cur.checked_add(*delta) else {
                            return false;
                        };
                        let Ok(patched) = patch_record_int_column(record, *col_idx, |_| Ok(next))
                        else {
                            return false;
                        };
                        base_record = Some(patched);
                    }
                    _ => {}
                }
            }
        }
        let Some(base_record) = base_record else {
            return false;
        };
        let mut combined: Vec<&Op> = all_intervening_ops.to_vec();
        for op in intra_batch_ops {
            combined.push(op);
        }
        spec.validate_log_rebase(&base_record, orig_schema_cookie, &combined)
            .is_ok()
    }
}

fn op_compatible_with_escrow(spec: &EscrowSpec, orig_schema_cookie: u32, op: &Op) -> bool {
    match op {
        Op::Header(meta) => meta.schema_cookie == orig_schema_cookie,
        Op::Put { tree, key, value } if *tree == HEADER_DELTA_TREE => {
            if let Ok(delta) = redo::decode_header_delta_op(key, value) {
                (delta.mask & HeaderDelta::BIT_SCHEMA_COOKIE) == 0
                    || delta.values.schema_cookie == orig_schema_cookie
            } else {
                false
            }
        }
        Op::Made { tree } | Op::Dropped { tree } | Op::Ordered { tree, .. } => *tree != spec.tree,
        Op::Put { tree, key, .. } | Op::Remove { tree, key } => {
            *tree != spec.tree || key.as_slice() != spec.key.as_slice()
        }
        Op::EscrowAdd {
            tree, key, col_idx, ..
        } => {
            *tree != spec.tree || key.as_slice() != spec.key.as_slice() || *col_idx == spec.col_idx
        }
        Op::EpochSeal { .. } => true,
    }
}

pub(crate) fn range_hits_key(range: &WireReadRange, key: &[u8], byte_order: bool) -> bool {
    if range.start.is_none() && range.end.is_none() {
        return true;
    }
    if !byte_order {
        return true;
    }
    let ge_start = range.start.as_deref().is_none_or(|s| key >= s);
    let le_end = range.end.as_deref().is_none_or(|e| key <= e);
    ge_start && le_end
}

fn op_tree(op: &Op) -> Option<u64> {
    match op {
        Op::Put { tree, .. }
        | Op::Remove { tree, .. }
        | Op::Made { tree }
        | Op::Dropped { tree }
        | Op::Ordered { tree, .. }
        | Op::EscrowAdd { tree, .. } => Some(*tree),
        Op::Header(_) | Op::EpochSeal { .. } => None,
    }
}

fn op_is_ddl(op: &Op) -> bool {
    matches!(
        op,
        Op::Made { .. }
            | Op::Dropped { .. }
            | Op::Ordered { .. }
            | Op::Put { tree: 1, .. }
            | Op::Remove { tree: 1, .. }
            | Op::EscrowAdd { tree: 1, .. }
    )
}

fn collect_header_mask(ops: &[Op], header_delta: Option<HeaderDelta>) -> u16 {
    let mut mask = header_delta.map_or(0, |d| d.mask);
    for op in ops {
        match op {
            Op::Header(_) => {
                mask |= HeaderDelta::ALL_CONTENT_MASK | HeaderDelta::BIT_PG_NEXT_OID;
            }
            Op::Put { tree, key, value } if *tree == HEADER_DELTA_TREE => {
                if let Ok(delta) = redo::decode_header_delta_op(key, value) {
                    mask |= delta.mask;
                } else {
                    mask |= HeaderDelta::ALL_CONTENT_MASK | HeaderDelta::BIT_PG_NEXT_OID;
                }
            }
            _ => {}
        }
    }
    mask
}

fn schema_cookie_changed(
    ops: &[Op],
    header_delta: Option<HeaderDelta>,
    expected_cookie: u32,
) -> bool {
    if let Some(delta) = header_delta
        && (delta.mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0
        && delta.values.schema_cookie != expected_cookie
    {
        return true;
    }
    for op in ops {
        match op {
            Op::Header(meta) if meta.schema_cookie != expected_cookie => return true,
            Op::Put { tree, key, value } if *tree == HEADER_DELTA_TREE => {
                match redo::decode_header_delta_op(key, value) {
                    Ok(delta)
                        if (delta.mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0
                            && delta.values.schema_cookie != expected_cookie =>
                    {
                        return true;
                    }
                    Err(_) => return true,
                    Ok(_) => {}
                }
            }
            _ => {}
        }
    }
    false
}

/// Decodes what a normal Raft log entry `data` wrote for the leader's OCC/Escrow walk.
pub(crate) fn wrote(data: &[u8]) -> Wrote {
    if data.is_empty() {
        return Wrote::Empty;
    }
    let Ok((_, inner)) = super::closed::open(data) else {
        return Wrote::Opaque;
    };
    if inner.is_empty() || super::closed::is_pitr(inner) {
        return Wrote::Empty;
    }
    if super::class::is_class(inner)
        || super::bootstrap::is_seed(inner)
        || super::members::is_bound(inner)
    {
        return Wrote::Opaque;
    }
    if !inner.starts_with(super::DELTA_V2_MAGIC) {
        return Wrote::Opaque;
    }
    let Ok(prepared) = super::Prepared::decode(inner) else {
        return Wrote::Opaque;
    };
    if prepared.lock.is_some()
        || prepared.pg_intent.is_some()
        || !prepared.set_range_fences.is_empty()
    {
        return Wrote::Opaque;
    }
    Wrote::Delta {
        ops: prepared.ops,
        header_delta: prepared.header_delta,
    }
}

/// Helper converting [`HeaderMetadata`] <-> `[u64; 6]` cleanly without field duplication.
pub(crate) fn header_to_words(meta: HeaderMetadata) -> [u64; 6] {
    meta.to_words()
}

pub(crate) fn header_from_words(words: [u64; 6]) -> HeaderMetadata {
    HeaderMetadata::from_words(words)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(tree: u64, key: &[u8], val: &[u8]) -> Op {
        Op::Put {
            tree,
            key: key.to_vec(),
            value: val.to_vec(),
        }
    }

    fn write_with(
        base: Point,
        ops: Vec<Op>,
        read_set: LogicalReadSet,
        escrow_specs: Vec<EscrowSpec>,
        header_delta: Option<HeaderDelta>,
    ) -> Write {
        Write {
            base,
            ops,
            header_delta,
            escrow_specs,
            orig_schema_cookie: 1,
            read_set,
            later: Vec::new(),
            base_offset: 0,
            empty_only: false,
            locked: false,
        }
    }

    /// AC-T1.8.R1: logical Versioned OCC validation rejects overlapping key reads, range reads,
    /// non-escrow writes, header fields, schema cookies, and opaque entries, while allowing
    /// disjoint keys, internal bookkeeping trees, and `PitrClose` entries.
    #[test]
    fn r1_logical_read_set_checks_keys_ranges_headers_and_internal_trees() {
        let internal = [900u64, 901u64];
        let w = write_with(
            Point { index: 1, term: 1 },
            vec![put(10, b"k2", b"v2")],
            LogicalReadSet {
                read_keys: vec![(10, b"k1".to_vec())],
                read_ranges: vec![WireReadRange {
                    tree: 11,
                    start: Some(b"b".to_vec()),
                    end: Some(b"d".to_vec()),
                }],
                header_fields_read: HeaderDelta::BIT_USER_VERSION,
                schema_cookie_read: Some(1),
            },
            Vec::new(),
            None,
        );
        let byte_order = |_: u64| true;

        // Disjoint key, outside range, internal bookkeeping, and Empty/PitrClose all pass.
        assert!(w.untouched_by(2, &Wrote::Empty, &internal, &byte_order));
        assert!(w.untouched_by(
            2,
            &Wrote::Delta {
                ops: vec![
                    put(10, b"k9", b"v9"),
                    put(11, b"a", b"v"),
                    put(11, b"e", b"v"),
                    put(900, b"replica", b"x"),
                ],
                header_delta: Some(HeaderDelta::application_id(7)),
            },
            &internal,
            &byte_order,
        ));

        // Overlapping key read fails.
        assert!(!w.untouched_by(
            2,
            &Wrote::Delta {
                ops: vec![put(10, b"k1", b"mut")],
                header_delta: None,
            },
            &internal,
            &byte_order,
        ));

        // Overlapping write-write key fails.
        assert!(!w.untouched_by(
            2,
            &Wrote::Delta {
                ops: vec![put(10, b"k2", b"mut")],
                header_delta: None,
            },
            &internal,
            &byte_order,
        ));

        // Phantom insert inside range fails.
        assert!(!w.untouched_by(
            2,
            &Wrote::Delta {
                ops: vec![put(11, b"c", b"phantom")],
                header_delta: None,
            },
            &internal,
            &byte_order,
        ));

        // Matching header field read fails.
        assert!(!w.untouched_by(
            2,
            &Wrote::Delta {
                ops: Vec::new(),
                header_delta: Some(HeaderDelta::user_version(9)),
            },
            &internal,
            &byte_order,
        ));

        // Schema cookie change fails.
        assert!(!w.untouched_by(
            2,
            &Wrote::Delta {
                ops: Vec::new(),
                header_delta: Some(HeaderDelta::schema_cookie(2)),
            },
            &internal,
            &byte_order,
        ));

        // Opaque entry fails.
        assert!(!w.untouched_by(2, &Wrote::Opaque, &internal, &byte_order));
    }

    /// AC-T1.8.R3: `amphora.delta.v2\0` fixed-offset base rebasing preserves length, stamp, ops,
    /// and read set, and `PitrClose` entries classify as `Wrote::Empty`.
    #[test]
    fn r3_delta_v2_rebase_rewrites_base_in_place_and_pitr_close_is_disjoint() {
        let prepared = super::super::Prepared::for_test(
            Point { index: 4, term: 2 },
            vec![put(10, b"k", b"v")],
            Some(LogicalReadSet {
                read_keys: vec![(10, b"k".to_vec())],
                read_ranges: Vec::new(),
                header_fields_read: 0,
                schema_cookie_read: Some(1),
            }),
        );
        let data = prepared.encode().unwrap();
        assert!(data.starts_with(super::super::DELTA_V2_MAGIC));
        let w = Write::decode(&data).unwrap();
        assert_eq!(w.base, Point { index: 4, term: 2 });
        let moved = w
            .rebased(
                &data,
                Point {
                    index: 300,
                    term: 3,
                },
            )
            .unwrap();
        assert_eq!(
            moved.len(),
            data.len(),
            "fixed-width LE base keeps exact len"
        );
        let again = Write::decode(&moved).unwrap();
        assert_eq!(
            again.base,
            Point {
                index: 300,
                term: 3
            }
        );
        assert_eq!(again.ops, w.ops);
        assert_eq!(again.read_set, w.read_set);

        let stamped = super::super::closed::stamp(77, &data);
        let sw = Write::decode(&stamped).unwrap();
        let moved_stamped = sw.rebased(&stamped, Point { index: 9, term: 3 }).unwrap();
        let (stamp, inner) = super::super::closed::open(&moved_stamped).unwrap();
        assert_eq!(stamp, Some(77));
        assert_eq!(
            Write::decode(inner).unwrap().base,
            Point { index: 9, term: 3 }
        );

        let pitr = super::super::closed::stamp(
            88,
            &super::super::closed::pitr_entry(super::super::closed::PitrClose {
                up_to_index: 4,
                closed_sec: 100,
                unknown_from: None,
            })
            .unwrap(),
        );
        assert_eq!(wrote(&pitr), Wrote::Empty);
    }

    /// §1.2: pure unshifted-bound `EscrowSpec` log-order rebase evaluates `where_min..=where_max`
    /// on pre-image (`base + sum(intervening_deltas)`) and `IntDomain`/`CHECK` on post-image,
    /// across both applied and unapplied intervening entries.
    #[test]
    fn s2a_escrow_spec_log_rebase_validates_unshifted_where_and_post_bounds() {
        // SQLite record holding single integer column 0 = 100: header_len=2, serial_type=1 (i8), val=100.
        let rec_100 = vec![2u8, 1u8, 100u8];
        let spec = EscrowSpec {
            tree: 10,
            key: b"acct1".to_vec(),
            col_idx: 0,
            delta: -30,
            domain: IntDomain::Int8,
            min_bound: Some(0),
            max_bound: None,
            where_min: Some(50),
            where_max: None,
            max_inline_bytes: 256,
        };
        let w = write_with(
            Point { index: 1, term: 1 },
            vec![spec.into_redo_op()],
            LogicalReadSet {
                read_keys: Vec::new(),
                read_ranges: Vec::new(),
                header_fields_read: 0,
                schema_cookie_read: Some(1),
            },
            vec![spec.clone()],
            None,
        );
        let byte_order = |_: u64| true;

        // Intervening unapplied delta -40: pre = 100 - 40 = 60 >= where_min(50), post = 30 >= min_bound(0) -> OK.
        let intervening_ok = vec![(
            2,
            Wrote::Delta {
                ops: vec![Op::EscrowAdd {
                    tree: 10,
                    key: b"acct1".to_vec(),
                    col_idx: 0,
                    delta: -40,
                }],
                header_delta: None,
            },
        )];
        assert!(validate_rebase(
            &[w],
            &RebaseContext {
                orig_base_index: 1,
                applied_index: 1,
                intervening: &said(&intervening_ok),
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: byte_order,
                unique: &BTreeMap::new(),
                read_applied_row: |_: u64, _: &[u8]| Some(rec_100.clone()),
            },
        ));

        // Intervening unapplied delta -60: pre = 100 - 60 = 40 < where_min(50) -> CONFLICT.
        let w2 = write_with(
            Point { index: 1, term: 1 },
            vec![spec.into_redo_op()],
            LogicalReadSet {
                read_keys: Vec::new(),
                read_ranges: Vec::new(),
                header_fields_read: 0,
                schema_cookie_read: Some(1),
            },
            vec![spec.clone()],
            None,
        );
        let intervening_where_fail = vec![(
            2,
            Wrote::Delta {
                ops: vec![Op::EscrowAdd {
                    tree: 10,
                    key: b"acct1".to_vec(),
                    col_idx: 0,
                    delta: -60,
                }],
                header_delta: None,
            },
        )];
        assert!(!validate_rebase(
            &[w2],
            &RebaseContext {
                orig_base_index: 1,
                applied_index: 1,
                intervening: &said(&intervening_where_fail),
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: byte_order,
                unique: &BTreeMap::new(),
                read_applied_row: |_: u64, _: &[u8]| Some(rec_100.clone()),
            },
        ));

        // Non-escrow intervening Put on the same row -> CONFLICT.
        let w3 = write_with(
            Point { index: 1, term: 1 },
            vec![spec.into_redo_op()],
            LogicalReadSet {
                read_keys: Vec::new(),
                read_ranges: Vec::new(),
                header_fields_read: 0,
                schema_cookie_read: Some(1),
            },
            vec![spec],
            None,
        );
        let intervening_put = vec![(
            2,
            Wrote::Delta {
                ops: vec![put(10, b"acct1", &rec_100)],
                header_delta: None,
            },
        )];
        assert!(!validate_rebase(
            &[w3],
            &RebaseContext {
                orig_base_index: 1,
                applied_index: 1,
                intervening: &said(&intervening_put),
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: byte_order,
                unique: &BTreeMap::new(),
                read_applied_row: |_: u64, _: &[u8]| Some(rec_100.clone()),
            },
        ));
    }

    /// A unique index on one text column and the rowid, and an entry of it.
    fn text_index() -> IndexInfo {
        let column = || KeyInfo {
            sort_order: amphora_engine_parser::ast::SortOrder::Asc,
            collation: Default::default(),
            nulls_order: None,
        };
        IndexInfo::new(vec![column(), column()], true, 2, true).unwrap()
    }

    fn entry(key: Option<&str>, rowid: i64) -> Vec<u8> {
        let key = key.map_or(amphora_engine::Value::Null, |key| {
            amphora_engine::Value::build_text(key.to_owned())
        });
        amphora_engine::types::ImmutableRecord::from_values(
            &[key, amphora_engine::Value::from_i64(rowid)],
            2,
        )
        .unwrap()
        .get_payload()
        .to_vec()
    }

    fn lands(write: Write, intervening: &[(u64, Wrote)]) -> bool {
        validate_rebase(
            &[write],
            &RebaseContext {
                orig_base_index: 1,
                applied_index: 1,
                intervening: &said(intervening),
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: |tree| tree == 10,
                unique: &BTreeMap::from([(20, text_index())]),
                read_applied_row: |_, _: &[u8]| None,
            },
        )
    }

    fn wrote_ops(ops: Vec<Op>) -> Wrote {
        Wrote::Delta {
            ops,
            header_delta: None,
        }
    }

    /// Do: rebase a write that read nothing over one that puts another row under its unique text key,
    /// another key, or a NULL one, and over the index's own making. Expect: only the same key, and an
    /// index whose columns no applied schema tells, refuse it.
    #[test]
    fn two_rows_under_one_unique_key_conflict_whatever_was_read() {
        let base = Point { index: 1, term: 1 };
        let own = |key| {
            write_with(
                base,
                vec![put(20, &entry(key, 4), b"")],
                LogicalReadSet::default(),
                Vec::new(),
                None,
            )
        };
        let other = |key| vec![(2, wrote_ops(vec![put(20, &entry(key, 5), b"")]))];
        assert!(!lands(own(Some("same")), &other(Some("same"))));
        assert!(lands(own(Some("same")), &other(Some("other"))));
        assert!(lands(own(None), &other(None)));
        assert!(lands(
            own(Some("same")),
            &[(
                2,
                wrote_ops(vec![Op::Remove {
                    tree: 20,
                    key: entry(Some("same"), 5),
                }])
            )]
        ));
        let made = wrote_ops(vec![Op::Ordered {
            tree: 20,
            order: Vec::new(),
        }]);
        let mut later = own(Some("same"));
        later.ops = vec![put(21, &entry(Some("same"), 4), b"")];
        assert!(lands(later, &[(2, made)]));
    }

    /// REV-MAIN-L146-L148 P2 (QB.1, MB.1): a sealed write is charged for what it holds, and a vector
    /// holds what it allocated, however little of it is filled. Do: seal a write of 1 operation and
    /// then 99 on a later snapshot, the second step's reads filtered from 100 keys to one. Expect: at
    /// least the first step's 100 slots, the second's 99, and the 100 keys'.
    #[test]
    fn w47c_a_split_write_is_charged_for_what_it_holds() {
        let ops: Vec<Op> = (0..100u8).map(|n| put(10, &[n], b"v")).collect();
        let mut reads = LogicalReadSet {
            read_keys: (0..100).map(|n: u64| (n, Vec::new())).collect(),
            ..LogicalReadSet::default()
        };
        reads.read_keys.retain(|(tree, _)| *tree == 0);
        let prepared = super::super::Prepared {
            later: vec![Step {
                base_index: 2,
                ops: 99,
                read_set: reads,
            }],
            ..super::super::Prepared::for_test(
                Point { index: 1, term: 1 },
                ops,
                Some(LogicalReadSet::default()),
            )
        };
        let write = Write::of(prepared, 0).unwrap();
        assert_eq!((write.ops.len(), write.later[0].ops.len()), (1, 99));
        let slots = 199 * std::mem::size_of::<Op>() + 100 * std::mem::size_of::<(u64, Vec<u8>)>();
        assert!(
            write.held_bytes() >= slots,
            "{} charged for {slots} bytes of slots",
            write.held_bytes()
        );
    }

    /// Do: rebase a delta of two steps, the second on a snapshot that covers entry 2, over a write of
    /// the second step's row at entry 2, at entry 3, and of the first step's at entry 2; encoded and
    /// decoded between. Expect: refused but for the write the second step's snapshot had seen.
    #[test]
    fn each_step_of_a_delta_conflicts_only_past_its_own_snapshot() {
        let prepared = super::super::Prepared {
            later: vec![Step {
                base_index: 2,
                ops: 1,
                read_set: LogicalReadSet::default(),
            }],
            ..super::super::Prepared::for_test(
                Point { index: 1, term: 1 },
                vec![put(10, b"first", b"v"), put(10, b"second", b"v")],
                Some(LogicalReadSet::default()),
            )
        };
        let data = prepared.encode().unwrap();
        let write = || Write::decode(&data).unwrap();
        assert_eq!(write().ops, vec![put(10, b"first", b"v")]);
        let wrote = |key: &[u8]| wrote_ops(vec![put(10, key, b"other")]);
        assert!(lands(write(), &[(2, wrote(b"second"))]));
        assert!(!lands(write(), &[(2, Wrote::Empty), (3, wrote(b"second"))]));
        assert!(!lands(write(), &[(2, wrote(b"first"))]));
        assert!(
            super::super::Prepared::decode(&[data.as_slice(), b"\x00"].concat()).is_err(),
            "bytes past the steps are refused"
        );
        let overcounted = super::super::Prepared {
            later: vec![Step {
                base_index: 2,
                ops: 3,
                read_set: LogicalReadSet::default(),
            }],
            ..super::super::Prepared::for_test(
                Point { index: 1, term: 1 },
                vec![put(10, b"first", b"v"), put(10, b"second", b"v")],
                Some(LogicalReadSet::default()),
            )
        };
        assert!(
            super::super::Prepared::decode(&overcounted.encode().unwrap()).is_err(),
            "steps that count more operations than there are"
        );
    }
}
