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

use std::collections::BTreeSet;

use amphora_engine::storage::versioned::escrow_bamboo::{
    EscrowSpec, IntDomain, patch_record_int_column,
};
use amphora_engine::storage::versioned::redo::{self, HEADER_DELTA_TREE, Op};
use amphora_engine::storage::versioned::txn_arena::{HeaderDelta, HeaderMetadata};
use amphora_engine::storage::versioned::version::{SpeculativeReadRange, SpeculativeReadSet};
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

/// A decoded `amphora.delta.v2\0` write eligible for OCC/Escrow log-order rebasing.
#[derive(Debug)]
pub(crate) struct Write {
    pub(crate) base: Point,
    pub(crate) ops: Vec<Op>,
    pub(crate) header_delta: Option<HeaderDelta>,
    pub(crate) escrow_specs: Vec<EscrowSpec>,
    pub(crate) orig_schema_cookie: u32,
    pub(crate) read_set: LogicalReadSet,
    /// Byte offset of the 16-byte fixed little-endian `(base_index, base_term)` pair inside the
    /// raw (possibly `closed::stamp`-wrapped) entry slice.
    base_offset: usize,
    /// True for lock-stamped deltas (no OCC read set): may advance only across [`Wrote::Empty`]
    /// entries (e.g. pre-jump `PitrClose` or election no-ops), never across data deltas.
    empty_only: bool,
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
        let prepared = super::Prepared::decode(inner).ok()?;
        let (empty_only, read_set) = match (prepared.lock.is_some(), prepared.read_set) {
            (false, Some(read_set)) => (false, read_set),
            _ => (true, LogicalReadSet::default()),
        };
        Some(Self {
            base: Point {
                index: prepared.base_index,
                term: prepared.base_term,
            },
            ops: prepared.ops,
            header_delta: prepared.header_delta,
            escrow_specs: prepared.escrow_specs,
            orig_schema_cookie: prepared.orig_schema_cookie,
            read_set,
            base_offset,
            empty_only,
        })
    }

    /// Returns a copy of `data` with its fixed 16-byte `(base_index, base_term)` updated to `to`
    /// in place (preserving length and any enclosing `closed::stamp`).
    pub(crate) fn rebased(&self, data: &[u8], to: Point) -> Option<Vec<u8>> {
        let end = self.base_offset.checked_add(16)?;
        if end > data.len() {
            return None;
        }
        let mut bytes = data.to_vec();
        let target = bytes.get_mut(self.base_offset..end)?;
        let (idx_dst, term_dst) = target.split_at_mut(8);
        idx_dst.copy_from_slice(&to.index.to_le_bytes());
        term_dst.copy_from_slice(&to.term.to_le_bytes());
        Some(bytes)
    }

    /// Checks whether this write's non-escrow reads/writes are untouched by a single intervening
    /// entry `wrote`. (Escrow validation across the full intervening log slice is performed by
    /// [`validate_rebase`].)
    pub(crate) fn untouched_by(
        &self,
        wrote: &Wrote,
        internal_trees: &[u64],
        is_byte_order: &impl Fn(u64) -> bool,
    ) -> bool {
        match wrote {
            Wrote::Empty => true,
            Wrote::Opaque => false,
            Wrote::Delta { .. } if self.empty_only => false,
            Wrote::Delta { ops, header_delta } => {
                self.disjoint_from_delta(ops, *header_delta, internal_trees, is_byte_order)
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
    pub(crate) intervening: &'a [(u64, Wrote)],
    pub(crate) prior_unapplied: &'a [(u64, Wrote)],
    pub(crate) internal_trees: &'a [u64],
    pub(crate) is_byte_order: FByte,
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
    for (_, wrote) in ctx.prior_unapplied.iter().chain(ctx.intervening.iter()) {
        if let Wrote::Delta { ops, .. } = wrote {
            for op in ops {
                if let Op::Made { tree } | Op::Dropped { tree } | Op::Ordered { tree, .. } = op
                    && !unapplied_order_trees.contains(tree)
                {
                    unapplied_order_trees.push(*tree);
                }
            }
        }
    }
    let effective_byte_order =
        |tree: u64| !unapplied_order_trees.contains(&tree) && (ctx.is_byte_order)(tree);

    for (_, wrote) in ctx.intervening {
        if matches!(wrote, Wrote::Opaque) {
            return false;
        }
        if writes
            .iter()
            .any(|write| !write.untouched_by(wrote, ctx.internal_trees, &effective_byte_order))
        {
            return false;
        }
    }

    // Validate every `EscrowSpec` in `writes` against the exact log-ordered intervening ops.
    let mut all_intervening_ops: Vec<&Op> = Vec::new();
    let mut all_intervening_headers: Vec<HeaderDelta> = Vec::new();
    for (_, wrote) in ctx.intervening {
        if let Wrote::Delta { ops, header_delta } = wrote {
            for op in ops {
                all_intervening_ops.push(op);
            }
            if let Some(delta) = header_delta {
                all_intervening_headers.push(*delta);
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
        if let Some(delta) = write.header_delta {
            intra_batch_headers.push(delta);
        }
    }
    true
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
            if let Wrote::Delta { ops, .. } = wrote {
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
            let ops = match wrote {
                Wrote::Empty => continue,
                Wrote::Opaque => return false,
                Wrote::Delta { ops, .. } => ops,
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

fn range_hits_key(range: &WireReadRange, key: &[u8], byte_order: bool) -> bool {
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
    if prepared.lock.is_some() {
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
            base_offset: 0,
            empty_only: false,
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
        assert!(w.untouched_by(&Wrote::Empty, &internal, &byte_order));
        assert!(w.untouched_by(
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
            &Wrote::Delta {
                ops: vec![put(10, b"k1", b"mut")],
                header_delta: None,
            },
            &internal,
            &byte_order,
        ));

        // Overlapping write-write key fails.
        assert!(!w.untouched_by(
            &Wrote::Delta {
                ops: vec![put(10, b"k2", b"mut")],
                header_delta: None,
            },
            &internal,
            &byte_order,
        ));

        // Phantom insert inside range fails.
        assert!(!w.untouched_by(
            &Wrote::Delta {
                ops: vec![put(11, b"c", b"phantom")],
                header_delta: None,
            },
            &internal,
            &byte_order,
        ));

        // Matching header field read fails.
        assert!(!w.untouched_by(
            &Wrote::Delta {
                ops: Vec::new(),
                header_delta: Some(HeaderDelta::user_version(9)),
            },
            &internal,
            &byte_order,
        ));

        // Schema cookie change fails.
        assert!(!w.untouched_by(
            &Wrote::Delta {
                ops: Vec::new(),
                header_delta: Some(HeaderDelta::schema_cookie(2)),
            },
            &internal,
            &byte_order,
        ));

        // Opaque entry fails.
        assert!(!w.untouched_by(&Wrote::Opaque, &internal, &byte_order));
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
                intervening: &intervening_ok,
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: byte_order,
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
                intervening: &intervening_where_fail,
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: byte_order,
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
                intervening: &intervening_put,
                prior_unapplied: &[],
                internal_trees: &[],
                is_byte_order: byte_order,
                read_applied_row: |_: u64, _: &[u8]| Some(rec_100.clone()),
            },
        ));
    }
}
