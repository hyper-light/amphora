//! Amphora's resolved-`Versioned` state machine for hyper-durable (U15, CP-T1.8;
//! `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2–§1.5).
//!
//! The leader (or forwarded proposer) evaluates SQL once speculatively against a budget-charged
//! [`VersionedOverlay`] after a quorum read fence, validating deferred foreign keys and commit
//! verdicts before freezing resolved `Versioned` redo operations (`amphora.delta.v2\0`). No
//! random/default/trigger expression ever runs again on apply. Ordinary Raft applies call
//! `Storage::apply_resolved_with_raft_index(..., CommitDurability::Deferred, Some(entry.index))`
//! with ZERO extra `F_FULLFSYNC` barriers and publish a wait-free [`AppliedReadPoint`] for
//! caller-thread MVCC reads. Snapshots stream directly through `amphora.snapshot.v2\0` and
//! `CURRENT` generation swaps; seeds stream resumably through `amphora.seed.v2\0`; PITR cuts close
//! monotonically through quorum-committed `amphora.pitr.v2\0` entries. Legacy `.v1` and untagged
//! payloads fail closed before mutating any state.

use std::collections::VecDeque;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use amphora_api::{self as api, Refusal};
use amphora_engine::Value;
#[cfg(test)]
use amphora_engine::storage::versioned::disk::Disk as VersionedDisk;
use amphora_engine::storage::versioned::durable::{
    CommitDurability, DurableAdvanceSubscription, SNAPSHOT_V2_MAGIC,
};
use amphora_engine::storage::versioned::escrow_bamboo::EscrowSpec;
use amphora_engine::storage::versioned::redo::Op;
pub(crate) use amphora_engine::storage::versioned::switch::AppliedReadPoint;
use amphora_engine::storage::versioned::switch::{DurableFence, Storage as VersionedStorage};
use amphora_engine::storage::versioned::txn_arena::HeaderDelta;
use amphora_engine::storage::versioned::version::VersionedOverlay;
use hyper_durable::{EntryRef, Fatal, Point, StateMachine};
use hyper_raft::proto::{ConfChangeV2, ConfState};
use hyper_raft::wire::Record;
use serde::{Deserialize, Serialize};

use crate::db::Db;

pub use crate::database::replicated::{ReceiveReceipt, ReplicaHandle};
pub use closed::{PITR_V2_MAGIC, PitrClose, PitrCut, resolve_pitr_cut};
pub mod bootstrap;
pub mod bounded_clock;
pub(crate) mod class;
pub(crate) mod closed;
pub mod fast_path_log;
pub(crate) mod floor;
pub mod lazy_log;
pub(crate) mod members;
pub(crate) mod readsets;
pub mod virtual_log_raft;
pub use virtual_log_raft::{
    CommitPipeline, Committed, GroupSettings, HyperRaftLoglet, RaftLogGroup,
};

/// Outer magic tag for resolved `Versioned` Raft deltas (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §0 D1).
pub const DELTA_V2_MAGIC: &[u8] = b"amphora.delta.v2\0";
/// Fixed prefix length of an `amphora.delta.v2\0` entry: magic + LE `base_index` + LE `base_term`.
pub(crate) const DELTA_V2_HEAD_LEN: usize = DELTA_V2_MAGIC.len().saturating_add(16);

const LEGACY_DELTA_V1: &[u8] = b"amphora.delta.v1\0";
const LEGACY_LOCK_V1: &[u8] = b"amphora.lock.v1\0";
const LEGACY_SNAPSHOT_V1: &[u8] = b"amphora.snapshot.v1\0";

const META: &str = "CREATE TABLE IF NOT EXISTS __amphora_replica (id INTEGER PRIMARY KEY CHECK(id = 1), applied TEXT NOT NULL, term TEXT NOT NULL, configuration BLOB NOT NULL)";

/// One resolved transaction's encoded budget. Oversize transactions are refused before proposal.
pub const COMMAND_BYTES: usize = api::REQUEST_MAX;

/// The room for one image now: the process memory budget's room for an image (SB.1).
pub(crate) fn image_room() -> Result<usize, Refusal> {
    crate::memory::process().image_room()
}

/// Format: storage page size in bytes (`Versioned` `PAGE_SIZE`, 4,096 B).
pub(crate) const PAGE_BYTES: usize = 4096;
/// Format (postcard varint widths): `u64`/`usize` at most 10 bytes, `u32` at most 5.
const U64_MOST: usize = 10;
const U32_MOST: usize = 5;

/// The most bytes a declared baseline's encoding takes: its source node varint and 32-byte identity.
const BOOTSTRAP_MOST: usize = U64_MOST.saturating_add(32);

/// Worst-case envelope overhead of a `.v2` delta past [`COMMAND_BYTES`]: fixed `.v2` header,
/// optional bootstrap declaration, optional lock `TxnId`, `orig_schema_cookie`, and optional
/// `HeaderDelta` words.
pub(crate) const COMMAND_ENVELOPE: usize = DELTA_V2_HEAD_LEN
    .saturating_add(1)
    .saturating_add(BOOTSTRAP_MOST)
    .saturating_add(1)
    .saturating_add(U64_MOST.saturating_mul(3))
    .saturating_add(U32_MOST)
    .saturating_add(1)
    .saturating_add(U32_MOST)
    .saturating_add(U64_MOST.saturating_mul(6))
    .saturating_add(U64_MOST.saturating_mul(4));

/// Worst-case snapshot metadata envelope overhead wrapping `Storage::write_snapshot`:
/// outer `amphora.snapshot.v2\0` (20 B) + 4-byte LE meta length + `SnapshotMeta` (optional
/// bootstrap declaration + optional class durability + flags + closed micros).
pub(crate) const fn image_envelope(_budget: usize) -> usize {
    SNAPSHOT_V2_MAGIC
        .len()
        .saturating_add(4)
        .saturating_add(1)
        .saturating_add(BOOTSTRAP_MOST)
        .saturating_add(4096)
}

/// What the filesystem holding a machine's database has free for this process, in bytes.
pub(crate) type FreeSpace = Box<dyn FnMut() -> std::io::Result<u64> + Send>;

/// Lock-free single-writer / multi-reader seqlock publishing the replica's latest
/// [`AppliedReadPoint`] so caller-thread wait-free reads never acquire locks or bounce `Arc`
/// refcounts (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.4).
pub(crate) struct PublishedReadPoint {
    seq: AtomicU64,
    applied_index: AtomicU64,
    applied_term: AtomicU64,
    closed_micros: AtomicU64,
    has_closed: AtomicBool,
    mvcc_ts: AtomicU64,
    gen_id: AtomicU64,
}

impl PublishedReadPoint {
    pub(crate) fn new(point: AppliedReadPoint, has_closed: bool) -> Self {
        Self {
            seq: AtomicU64::new(0),
            applied_index: AtomicU64::new(point.applied_index),
            applied_term: AtomicU64::new(point.applied_term),
            closed_micros: AtomicU64::new(point.closed_micros),
            has_closed: AtomicBool::new(has_closed),
            mvcc_ts: AtomicU64::new(point.mvcc_ts),
            gen_id: AtomicU64::new(point.gen_id),
        }
    }

    pub(crate) fn publish(&self, point: AppliedReadPoint, has_closed: bool) {
        self.seq.fetch_add(1, Ordering::Release);
        self.applied_index
            .store(point.applied_index, Ordering::Release);
        self.applied_term
            .store(point.applied_term, Ordering::Release);
        self.closed_micros
            .store(point.closed_micros, Ordering::Release);
        self.has_closed.store(has_closed, Ordering::Release);
        self.mvcc_ts.store(point.mvcc_ts, Ordering::Release);
        self.gen_id.store(point.gen_id, Ordering::Release);
        self.seq.fetch_add(1, Ordering::Release);
    }

    #[inline]
    pub(crate) fn load(&self) -> (AppliedReadPoint, bool) {
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let applied_index = self.applied_index.load(Ordering::Acquire);
            let applied_term = self.applied_term.load(Ordering::Acquire);
            let closed_micros = self.closed_micros.load(Ordering::Acquire);
            let has_closed = self.has_closed.load(Ordering::Acquire);
            let mvcc_ts = self.mvcc_ts.load(Ordering::Acquire);
            let gen_id = self.gen_id.load(Ordering::Acquire);
            std::sync::atomic::fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Acquire);
            if s1 == s2 {
                return (
                    AppliedReadPoint {
                        applied_index,
                        applied_term,
                        closed_micros,
                        mvcc_ts,
                        gen_id,
                    },
                    has_closed,
                );
            }
        }
    }
}

/// Bounded coalesced `(ts, Point)` ring mapping deferred `Versioned` commit timestamps to Raft
/// applied points so `StateMachine::durable()` advances cleanly as `Versioned`'s flusher settles.
/// Capacity is derived from one storage page (`PAGE_BYTES / size_of::<(u64, Point)>()`).
struct Watermarks {
    entries: VecDeque<(u64, Point)>,
    cap: usize,
}

impl Watermarks {
    fn new() -> Self {
        let entry_bytes = std::mem::size_of::<(u64, Point)>().max(1);
        let cap = PAGE_BYTES.checked_div(entry_bytes).unwrap_or(1).max(2);
        Self {
            entries: VecDeque::with_capacity(cap),
            cap,
        }
    }

    fn push(&mut self, ts: u64, point: Point) {
        if let Some(back) = self.entries.back_mut()
            && back.0 == ts
        {
            back.1 = point;
            return;
        }
        if self.entries.len() >= self.cap {
            // Conservatively coalesce the oldest entry into its successor: `durable()` may lag
            // slightly until the successor flushes, never over-reporting durability.
            let _ = self.entries.pop_front();
        }
        self.entries.push_back((ts, point));
    }

    fn drain_durable(&mut self, durable_ts: u64) -> Option<Point> {
        let mut advanced = None;
        while let Some(&(ts, point)) = self.entries.front() {
            if ts <= durable_ts {
                self.entries.pop_front();
                advanced = Some(point);
            } else {
                break;
            }
        }
        advanced
    }

    fn latest_ts(&self) -> Option<u64> {
        self.entries.back().map(|(ts, _)| *ts)
    }

    fn clear(&mut self) {
        self.entries.clear();
    }
}

/// Fast byte-vector serde helper avoiding serde's byte-at-a-time `Vec<u8>` encoding.
mod wire_bytes {
    use serde::Serializer;
    use serde::de::{Deserializer, Error, Visitor};

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        struct Bytes;
        impl Visitor<'_> for Bytes {
            type Value = Vec<u8>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a byte slice")
            }
            fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<Vec<u8>, E> {
                Ok(v.to_vec())
            }
            fn visit_byte_buf<E: Error>(self, v: Vec<u8>) -> Result<Vec<u8>, E> {
                Ok(v)
            }
        }
        deserializer.deserialize_byte_buf(Bytes)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum WireOp {
    Put {
        tree: u64,
        #[serde(with = "wire_bytes")]
        key: Vec<u8>,
        #[serde(with = "wire_bytes")]
        value: Vec<u8>,
    },
    Remove {
        tree: u64,
        #[serde(with = "wire_bytes")]
        key: Vec<u8>,
    },
    Made {
        tree: u64,
    },
    Dropped {
        tree: u64,
    },
    Ordered {
        tree: u64,
        #[serde(with = "wire_bytes")]
        order: Vec<u8>,
    },
    Header([u64; 6]),
    EscrowAdd {
        tree: u64,
        #[serde(with = "wire_bytes")]
        key: Vec<u8>,
        col_idx: u16,
        delta: i64,
    },
}

impl TryFrom<&Op> for WireOp {
    type Error = Refusal;

    fn try_from(op: &Op) -> Result<Self, Self::Error> {
        Ok(match op {
            Op::Put { tree, key, value } => Self::Put {
                tree: *tree,
                key: key.clone(),
                value: value.clone(),
            },
            Op::Remove { tree, key } => Self::Remove {
                tree: *tree,
                key: key.clone(),
            },
            Op::Made { tree } => Self::Made { tree: *tree },
            Op::Dropped { tree } => Self::Dropped { tree: *tree },
            Op::Ordered { tree, order } => Self::Ordered {
                tree: *tree,
                order: order.clone(),
            },
            Op::Header(meta) => Self::Header(readsets::header_to_words(*meta)),
            Op::EscrowAdd {
                tree,
                key,
                col_idx,
                delta,
            } => Self::EscrowAdd {
                tree: *tree,
                key: key.clone(),
                col_idx: *col_idx,
                delta: *delta,
            },
            Op::EpochSeal { .. } => {
                return Err(api::invalid(
                    "replicated delta op",
                    "redo-internal EpochSeal cannot appear in a replicated delta",
                ));
            }
        })
    }
}

impl From<WireOp> for Op {
    fn from(wire: WireOp) -> Self {
        match wire {
            WireOp::Put { tree, key, value } => Self::Put { tree, key, value },
            WireOp::Remove { tree, key } => Self::Remove { tree, key },
            WireOp::Made { tree } => Self::Made { tree },
            WireOp::Dropped { tree } => Self::Dropped { tree },
            WireOp::Ordered { tree, order } => Self::Ordered { tree, order },
            WireOp::Header(words) => Self::Header(readsets::header_from_words(words)),
            WireOp::EscrowAdd {
                tree,
                key,
                col_idx,
                delta,
            } => Self::EscrowAdd {
                tree,
                key,
                col_idx,
                delta,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireHeaderDelta {
    mask: u16,
    values: [u64; 6],
}

impl From<HeaderDelta> for WireHeaderDelta {
    fn from(delta: HeaderDelta) -> Self {
        Self {
            mask: delta.mask,
            values: readsets::header_to_words(delta.values),
        }
    }
}

impl From<WireHeaderDelta> for HeaderDelta {
    fn from(wire: WireHeaderDelta) -> Self {
        Self {
            mask: wire.mask,
            values: readsets::header_from_words(wire.values),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireDeltaBody {
    baseline: Option<api::replication::Bootstrap>,
    lock: Option<crate::xgroup::TxnId>,
    orig_schema_cookie: u32,
    ops: Vec<WireOp>,
    header_delta: Option<WireHeaderDelta>,
    escrow_specs: Vec<readsets::WireEscrowSpec>,
    read_set: Option<readsets::LogicalReadSet>,
}

/// Pre-install snapshot envelope metadata verified fail-closed BEFORE `Storage::install_snapshot`
/// mutates any generation on disk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SnapshotMeta {
    declaration: Option<api::replication::Bootstrap>,
    class: Option<api::replication::Durability>,
    unproven_floor: bool,
    closed_micros: Option<u64>,
}

/// Durable `__amphora_replica` marker written inside `gen-<N+1>/` before `CURRENT` publication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReplicaMarkerFile {
    applied_index: u64,
    applied_term: u64,
    #[serde(with = "wire_bytes")]
    configuration: Vec<u8>,
    closed_micros: Option<u64>,
}

/// One resolved `Versioned` speculative transaction ready to encode into `amphora.delta.v2\0`.
#[derive(Debug)]
pub struct Prepared {
    pub(crate) base_index: u64,
    pub(crate) base_term: u64,
    pub(crate) baseline: Option<api::replication::Bootstrap>,
    pub(crate) lock: Option<crate::xgroup::TxnId>,
    pub(crate) orig_schema_cookie: u32,
    pub(crate) ops: Vec<Op>,
    pub(crate) header_delta: Option<HeaderDelta>,
    pub(crate) escrow_specs: Vec<EscrowSpec>,
    pub(crate) read_set: Option<readsets::LogicalReadSet>,
    /// Frozen budget-charged `VersionedOverlay` chainable under the next write in a `C4` batch.
    overlay: Option<Arc<VersionedOverlay>>,
}

/// The state a session is prepared at (`Machine::session_base`).
#[derive(Clone)]
pub(crate) struct SessionBase {
    point: Point,
    baseline: Option<api::replication::Bootstrap>,
    timed: bool,
}

impl SessionBase {
    pub(crate) fn point(&self) -> Point {
        self.point
    }

    pub(crate) fn timed(&self) -> bool {
        self.timed
    }

    /// The base of the write staged behind one prepared at this base in a leader's batch: the
    /// point that write's entry makes, proposed in `term` (replication.md, "Decision (C4)").
    pub(crate) fn after(&self, term: u64) -> Option<SessionBase> {
        Some(SessionBase {
            point: Point {
                index: self.point.index.checked_add(1)?,
                term,
            },
            baseline: self.baseline.clone(),
            timed: self.timed,
        })
    }
}

/// Runs `f` in a speculative `Versioned` session on `db` at `base`, layered over optional frozen
/// `parent` overlay from prior staged writes in a `C4` leader batch.
pub(crate) fn prepare_at<R>(
    db: &mut Db,
    base: &SessionBase,
    parent: Option<Arc<VersionedOverlay>>,
    f: impl FnOnce(&mut Db) -> anyhow::Result<R>,
) -> Result<(Prepared, R), Refusal> {
    let (answer, resolved, lock, orig_schema_cookie) = db
        .prepare_speculative(parent, f)
        .map_err(|e| crate::database::refused(&e))?;
    let read_set = if lock.is_none() {
        Some(readsets::LogicalReadSet::from(&resolved.read_set))
    } else {
        None
    };
    let prepared = Prepared {
        base_index: base.point.index,
        base_term: base.point.term,
        baseline: base.baseline.clone(),
        lock,
        orig_schema_cookie,
        ops: resolved.ops,
        header_delta: resolved.header_delta,
        escrow_specs: resolved.escrow_specs,
        read_set,
        overlay: Some(resolved.overlay),
    };
    Ok((prepared, answer))
}

impl Prepared {
    #[cfg(test)]
    pub(crate) fn for_test(
        base: Point,
        ops: Vec<Op>,
        read_set: Option<readsets::LogicalReadSet>,
    ) -> Self {
        Self {
            base_index: base.index,
            base_term: base.term,
            baseline: None,
            lock: None,
            orig_schema_cookie: 1,
            ops,
            header_delta: None,
            escrow_specs: Vec::new(),
            read_set,
            overlay: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ops.is_empty() && self.header_delta.is_none() && self.lock.is_none()
    }

    /// Frozen budget-charged `VersionedOverlay` produced by this write's speculative capture,
    /// chainable directly as the parent of the next write in a `C4` batch.
    pub(crate) fn overlay(&self) -> Option<Arc<VersionedOverlay>> {
        self.overlay.as_ref().map(Arc::clone)
    }

    /// Whether a leader's batch ends after this write: DDL / schema cookie changes or cross-group
    /// lock stamps (whose apply-time vote timestamp is written beyond `self.ops`).
    pub(crate) fn ends_batch(&self) -> bool {
        if self.lock.is_some() {
            return true;
        }
        if self
            .header_delta
            .is_some_and(|d| (d.mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0)
        {
            return true;
        }
        self.ops.iter().any(|op| {
            matches!(
                op,
                Op::Made { .. }
                    | Op::Dropped { .. }
                    | Op::Ordered { .. }
                    | Op::Put { tree: 1, .. }
                    | Op::Remove { tree: 1, .. }
                    | Op::Header(_)
            )
        })
    }

    /// Encodes this resolved delta prefixed with [`DELTA_V2_MAGIC`] and fixed 16-byte LE
    /// `(base_index, base_term)`. If including `read_set` would exceed the command byte bound,
    /// drops `read_set` cleanly so the exact base fence decides it.
    pub fn encode(&self) -> Result<Vec<u8>, Refusal> {
        let bound = COMMAND_BYTES.saturating_add(COMMAND_ENVELOPE);
        let ops: Vec<WireOp> = self
            .ops
            .iter()
            .map(WireOp::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let escrow_specs: Vec<readsets::WireEscrowSpec> = self
            .escrow_specs
            .iter()
            .map(readsets::WireEscrowSpec::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let header_delta = self.header_delta.map(WireHeaderDelta::from);

        let encode_body = |read_set: Option<readsets::LogicalReadSet>| -> Result<Vec<u8>, Refusal> {
            let body = WireDeltaBody {
                baseline: self.baseline.clone(),
                lock: self.lock,
                orig_schema_cookie: self.orig_schema_cookie,
                ops: ops.clone(),
                header_delta,
                escrow_specs: escrow_specs.clone(),
                read_set,
            };
            let mut bytes = Vec::with_capacity(DELTA_V2_HEAD_LEN.saturating_add(64));
            bytes.extend_from_slice(DELTA_V2_MAGIC);
            bytes.extend_from_slice(&self.base_index.to_le_bytes());
            bytes.extend_from_slice(&self.base_term.to_le_bytes());
            postcard::to_extend(&body, bytes).map_err(unavailable)
        };

        let with_reads = encode_body(self.read_set.clone())?;
        if with_reads.len() <= bound {
            return Ok(with_reads);
        }
        if self.read_set.is_some() {
            let without_reads = encode_body(None)?;
            api::bound("replicated command", without_reads.len(), bound)?;
            return Ok(without_reads);
        }
        api::bound("replicated command", with_reads.len(), bound)?;
        Ok(with_reads)
    }

    /// Minimum encoded byte length of a non-empty `.v2` delta at `base`, used by `BatchRoom`
    /// pipelining admission so a chained batch never starts without room for at least one op.
    pub(crate) fn min_encoded_len(base: &SessionBase) -> usize {
        let baseline = base.baseline.as_ref().map_or(0, |d| {
            1usize
                .saturating_add(varint_bytes(
                    usize::try_from(d.source_node).unwrap_or(usize::MAX),
                ))
                .saturating_add(d.source_id.len())
        });
        // Header + baseline + lock(None=1) + cookie(1) + 1 small Put op (~6 B) + empty options (~4 B).
        DELTA_V2_HEAD_LEN
            .saturating_add(baseline)
            .saturating_add(12)
    }

    /// Decodes an `amphora.delta.v2\0` payload, strictly refusing `.v1` and untagged payloads
    /// fail-closed before mutation.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Refusal> {
        api::bound(
            "replicated command",
            bytes.len(),
            COMMAND_BYTES.saturating_add(COMMAND_ENVELOPE),
        )?;
        if bytes.starts_with(LEGACY_DELTA_V1) || bytes.starts_with(LEGACY_LOCK_V1) {
            return Err(api::invalid(
                "replicated command",
                "legacy .v1 page-bearing delta is unsupported; requires amphora.delta.v2",
            ));
        }
        let rest = bytes.strip_prefix(DELTA_V2_MAGIC).ok_or_else(|| {
            api::invalid(
                "replicated command",
                "missing amphora.delta.v2 magic (untagged legacy payloads are refused)",
            )
        })?;
        let (head, body_bytes) = rest.split_first_chunk::<16>().ok_or_else(|| {
            api::invalid(
                "replicated command",
                "truncated amphora.delta.v2 base header",
            )
        })?;
        let (idx_bytes, term_bytes) = head.split_at(8);
        let base_index = u64::from_le_bytes(
            idx_bytes
                .try_into()
                .map_err(|_| api::invalid("replicated command", "invalid base_index"))?,
        );
        let base_term = u64::from_le_bytes(
            term_bytes
                .try_into()
                .map_err(|_| api::invalid("replicated command", "invalid base_term"))?,
        );
        let (body, trailing): (WireDeltaBody, &[u8]) = postcard::take_from_bytes(body_bytes)
            .map_err(|e| api::invalid("replicated command", &e.to_string()))?;
        if !trailing.is_empty() {
            return Err(api::invalid(
                "replicated command",
                "trailing bytes after amphora.delta.v2 payload",
            ));
        }
        let ops: Vec<Op> = body.ops.into_iter().map(Op::from).collect();
        let escrow_specs: Vec<EscrowSpec> = body
            .escrow_specs
            .into_iter()
            .map(EscrowSpec::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            base_index,
            base_term,
            baseline: body.baseline,
            lock: body.lock,
            orig_schema_cookie: body.orig_schema_cookie,
            ops,
            header_delta: body.header_delta.map(HeaderDelta::from),
            escrow_specs,
            read_set: body.read_set,
            overlay: None,
        })
    }
}

const fn varint_bytes(n: usize) -> usize {
    let (mut rest, mut bytes) = (n, 1usize);
    while let Some(next) = rest.checked_div(128) {
        if next == 0 {
            break;
        }
        rest = next;
        bytes = bytes.saturating_add(1);
    }
    bytes
}

/// The base fence: a prepared transaction applies only on the point it was prepared at.
fn on_base(base_index: u64, base_term: u64, point: Point) -> Result<(), Refusal> {
    if base_index == point.index && base_term == point.term {
        Ok(())
    } else {
        Err(Refusal::Serialization {
            what: "prepared transaction".into(),
            why: "the database advanced since preparation".into(),
        })
    }
}

/// O(1) log-level base-fence verdict for an `amphora.delta.v2\0` entry (inside optional
/// `closed::stamp`), used by the replicated class to answer follower commits and by rebase checks.
pub(crate) fn verdict(data: &[u8], before: Point) -> Result<Result<(), Refusal>, Refusal> {
    let (_, inner) = closed::open(data)?;
    api::bound(
        "replicated command",
        inner.len(),
        COMMAND_BYTES.saturating_add(COMMAND_ENVELOPE),
    )?;
    let rest = inner.strip_prefix(DELTA_V2_MAGIC).ok_or_else(|| {
        api::invalid(
            "replicated command",
            "missing amphora.delta.v2 magic in delta verdict",
        )
    })?;
    let (head, _) = rest
        .split_first_chunk::<16>()
        .ok_or_else(|| api::invalid("replicated command", "truncated amphora.delta.v2 header"))?;
    let (idx_bytes, term_bytes) = head.split_at(8);
    let base_index = u64::from_le_bytes(
        idx_bytes
            .try_into()
            .map_err(|_| api::invalid("replicated command", "invalid base_index"))?,
    );
    let base_term = u64::from_le_bytes(
        term_bytes
            .try_into()
            .map_err(|_| api::invalid("replicated command", "invalid base_term"))?,
    );
    Ok(on_base(base_index, base_term, before))
}

/// A local apply result released only once its entry is committed.
#[derive(Debug)]
pub struct Applied {
    pub index: u64,
    /// The group's closed time once the entry is applied (`None` before the first stamped entry).
    pub time: Option<u64>,
    pub context: Vec<u8>,
    pub result: Result<(), Refusal>,
}

/// Owned exclusively by one hyper-durable Replica. Runs 100% on `Versioned` storage.
pub struct Machine {
    db: Db,
    storage: Arc<VersionedStorage>,
    /// The last entry applied.
    point: Point,
    /// The last entry a finished flush of `Versioned` redo covers ([`StateMachine::durable`]).
    flushed: Point,
    /// Bounded coalesced `(ts, Point)` watermark ring tracking deferred applies on `watermark_gen`.
    watermarks: Watermarks,
    watermark_gen: u64,
    /// Approximate byte volume of deferred applied entries awaiting redo flush (`log_bound`).
    unflushed_bytes: u64,
    /// Lock-free published [`AppliedReadPoint`] shared with caller-thread wait-free readers.
    published: Arc<PublishedReadPoint>,
    /// The replicated class (`Durability::Replicated`).
    replicated: bool,
    configuration: ConfState,
    baseline: bootstrap::Baseline,
    /// The group's closed time at the last entry applied (`None` before first stamped entry).
    time: Option<u64>,
    /// Durable replicated PITR state and committed `PitrClose` history (`§1.5`).
    pitr_state: closed::PitrState,
    pitr_history: Vec<PitrClose>,
    #[cfg(test)]
    lifted: u64,
    /// The group's class as its log recorded it last, and the class this owner stated.
    class: Option<api::replication::Durability>,
    stated: Option<api::replication::Durability>,
    #[cfg(test)]
    class_changes: u64,
    members: Arc<AtomicUsize>,
    bound: Option<usize>,
    image_cap: usize,
    image_disk: usize,
    #[cfg(test)]
    free_bytes: Arc<std::sync::Mutex<Option<u64>>>,
    #[cfg(test)]
    filesystem: Option<u64>,
    configuration_at: u64,
    #[cfg(test)]
    floor_aware: bool,
    #[cfg(test)]
    digests: Option<Vec<(u64, u64)>>,
    #[cfg(test)]
    flush_gate: Arc<FlushGate>,
    opened_bytes: u64,
    imaged_bytes: u64,
    applied_bytes: u64,
    _owner: crate::database::Owned,
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct FlushGate {
    state: std::sync::Mutex<GateState>,
    opened: std::sync::Condvar,
}

#[cfg(test)]
#[derive(Default)]
struct GateState {
    held: bool,
    from: Option<std::thread::ThreadId>,
    reached_from: u64,
    full: bool,
    closed: bool,
}

#[cfg(test)]
impl FlushGate {
    pub(crate) fn hold(&self) {
        let mut state = self.state.lock().unwrap();
        state.held = true;
        state.from = Some(std::thread::current().id());
    }

    pub(crate) fn open(&self) {
        self.state.lock().unwrap().held = false;
        self.opened.notify_all();
    }

    pub(crate) fn close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        state.held = false;
        self.opened.notify_all();
    }

    pub(crate) fn is_held(&self) -> bool {
        self.state.lock().unwrap().held
    }

    pub(crate) fn is_blocked(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.held || state.full || state.closed
    }

    pub(crate) fn fill(&self) {
        self.state.lock().unwrap().full = true;
    }

    pub(crate) fn reached_from_holder(&self) -> u64 {
        self.state.lock().unwrap().reached_from
    }

    pub(crate) fn pass(&self) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.held && state.from == Some(std::thread::current().id()) {
            state.reached_from += 1;
            return Ok(());
        }
        while state.held && !state.closed {
            state = self.opened.wait(state).unwrap();
        }
        if state.closed {
            return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        }
        if state.full {
            return Err(std::io::Error::from(std::io::ErrorKind::StorageFull));
        }
        Ok(())
    }
}

fn unproven_floor(db: &Db) -> anyhow::Result<()> {
    if crate::database::installed_floor(db)?.is_some() && floor::tracked(db)?.is_none() {
        return Err(Refusal::Fenced(
            "a floor not proven by this group's members; raise it again once joins are tracked"
                .into(),
        )
        .into());
    }
    Ok(())
}

fn unavailable(e: impl std::fmt::Display) -> Refusal {
    Refusal::Unavailable(e.to_string())
}

fn failed(e: impl std::fmt::Display) -> Fatal {
    tracing::error!(target: "amphora.replication", event = "machine_failed", error = %e, "replica must reopen from durable state");
    Fatal("Amphora state machine failed; see amphora.replication event")
}

fn text(n: u64) -> Value {
    Value::from_text(n.to_string())
}

fn marker(db: &mut Db, point: Point, configuration: &ConfState) -> anyhow::Result<()> {
    let mut bytes = Vec::new();
    configuration.encode(&mut bytes);
    db.query(
        "INSERT INTO __amphora_replica(id, applied, term, configuration) VALUES (1, ?1, ?2, ?3) ON CONFLICT(id) DO UPDATE SET applied = excluded.applied, term = excluded.term, configuration = excluded.configuration",
        [text(point.index), text(point.term), Value::from_slice(&bytes)?],
        |_| Ok(true),
    )
}

fn encode_replica_marker_file(
    at: Point,
    configuration: &ConfState,
    closed_micros: Option<u64>,
) -> Result<Vec<u8>, Refusal> {
    let mut conf_bytes = Vec::new();
    configuration.encode(&mut conf_bytes);
    postcard::to_allocvec(&ReplicaMarkerFile {
        applied_index: at.index,
        applied_term: at.term,
        configuration: conf_bytes,
        closed_micros,
    })
    .map_err(unavailable)
}

fn read_replica_marker_file(storage: &VersionedStorage) -> Option<(Point, ConfState, Option<u64>)> {
    let bytes = storage
        .active_disk()
        .read_file("__amphora_replica")
        .ok()??;
    let file: ReplicaMarkerFile = postcard::from_bytes(&bytes).ok()?;
    let conf = ConfState::decode(&file.configuration).ok()?;
    Some((
        Point {
            index: file.applied_index,
            term: file.applied_term,
        },
        conf,
        file.closed_micros,
    ))
}

fn open_versioned_for_owner(path: &Path, owner: &crate::database::Owned) -> Result<Db, Refusal> {
    if !owner.guarded() {
        Db::open_versioned(path).map_err(unavailable)
    } else {
        Db::open_versioned_made(path).map_err(unavailable)
    }
}

impl Machine {
    pub fn open(path: &Path, initial: ConfState) -> Result<Self, Refusal> {
        let descriptor = crate::descriptors::process()?.take("open descriptors", 1)?;
        let owner = crate::database::Owned::new(
            Arc::new(crate::database::exclusive_file(path)?),
            descriptor,
            None,
        );
        Self::open_with_owner(path, initial, owner, 0, None, false)
    }

    pub(crate) fn open_with_owner(
        path: &Path,
        initial: ConfState,
        owner: crate::database::Owned,
        node_id: u64,
        bootstrap: Option<api::replication::Bootstrap>,
        replicated: bool,
    ) -> Result<Self, Refusal> {
        Self::open_db(
            |owner| open_versioned_for_owner(path, owner),
            initial,
            owner,
            node_id,
            bootstrap,
            replicated,
        )
    }

    /// [`Machine::open_with_owner`] backed by a custom `Versioned` [`VersionedDisk`] (such as
    /// `Simulated` for power-cut crash-at-every-write testing).
    #[cfg(test)]
    pub(crate) fn open_on(
        path: &Path,
        disk: Arc<dyn VersionedDisk>,
        initial: ConfState,
        owner: crate::database::Owned,
        node_id: u64,
        replicated: bool,
    ) -> Result<Self, Refusal> {
        Self::open_db(
            |_| Db::open_versioned_with_disk(path, disk).map_err(unavailable),
            initial,
            owner,
            node_id,
            None,
            replicated,
        )
    }

    fn open_db(
        open: impl FnOnce(&crate::database::Owned) -> Result<Db, Refusal>,
        initial: ConfState,
        owner: crate::database::Owned,
        node_id: u64,
        bootstrap: Option<api::replication::Bootstrap>,
        replicated: bool,
    ) -> Result<Self, Refusal> {
        if let Some(declaration) = &bootstrap
            && (node_id == 0 || !initial.voters.contains(&declaration.source_node))
        {
            return Err(api::invalid(
                "replica baseline",
                "the declared source must be an initial voter and the local node ID must be positive",
            ));
        }
        let mut db = open(&owner)?;
        db.hold_owner(owner.clone());
        let storage = db
            .versioned_storage()
            .ok_or_else(|| unavailable("replica machine requires versioned storage"))?;
        // Check before retaining a baseline image or writing a replica marker.
        unproven_floor(&db).map_err(|e| crate::database::refused(&e))?;
        let mut marked = false;
        db.query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_replica'",
            [],
            |_| {
                marked = true;
                Ok(false)
            },
        )
        .map_err(unavailable)?;
        let mut restore_table = false;
        db.query(
            "SELECT 1 FROM sqlite_schema WHERE name = '__amphora_restore'",
            [],
            |_| {
                restore_table = true;
                Ok(false)
            },
        )
        .map_err(unavailable)?;
        if restore_table {
            let mut incomplete = false;
            db.query(
                "SELECT 1 FROM __amphora_restore WHERE done = 0 LIMIT 1",
                [],
                |_| {
                    incomplete = true;
                    Ok(false)
                },
            )
            .map_err(unavailable)?;
            if incomplete {
                return Err(api::invalid(
                    "replica baseline",
                    "complete the pinned restore before replicated startup",
                ));
            }
        }
        let baseline = bootstrap::Baseline::open(&mut db, node_id, bootstrap, marked)?;
        crate::database::bootstrap_db(&db)?;
        let mut incomplete = false;
        db.query("SELECT 1 FROM __amphora_restore WHERE done = 0", [], |_| {
            incomplete = true;
            Ok(false)
        })
        .map_err(unavailable)?;
        if incomplete {
            return Err(api::invalid(
                "replica baseline",
                "complete the pinned restore before replicated startup",
            ));
        }
        db.exec(META).map_err(unavailable)?;
        closed::init_tables(&db).map_err(unavailable)?;
        class::init_table(&db).map_err(unavailable)?;
        members::init_table(&db).map_err(unavailable)?;
        let mut state = None;
        db.query(
            "SELECT applied, term, configuration FROM __amphora_replica WHERE id = 1",
            [],
            |row| {
                let index = row.get::<String>(0).map_err(unavailable)?.parse()?;
                let term = row.get::<String>(1).map_err(unavailable)?.parse()?;
                let bytes = row
                    .get_value(2)
                    .to_blob()
                    .ok_or_else(|| anyhow::anyhow!("membership is not a blob"))?;
                state = Some((Point { index, term }, ConfState::decode(bytes)?));
                Ok(false)
            },
        )
        .map_err(unavailable)?;
        if marked && state.is_none() {
            return Err(Refusal::Fenced(
                "replica table lacks its durable applied marker".into(),
            ));
        }
        let mut file_closed = None;
        let (point, configuration) = match (state, read_replica_marker_file(&storage)) {
            (Some((sql_pt, _sql_conf)), Some((file_pt, file_conf, f_closed)))
                if file_pt.index > sql_pt.index
                    || (file_pt.index == sql_pt.index && file_pt.term > sql_pt.term) =>
            {
                file_closed = f_closed;
                (file_pt, file_conf)
            }
            (Some(sql_pair), _) => sql_pair,
            (None, Some((file_pt, file_conf, f_closed))) => {
                file_closed = f_closed;
                (file_pt, file_conf)
            }
            (None, None) => (Point::default(), initial),
        };
        let recorded = class::recorded(&db).map_err(unavailable)?;
        let bound = members::recorded(&db).map_err(unavailable)?;
        let mut time = closed::recorded(&db).map_err(unavailable)?;
        if let Some(fc) = file_closed
            && time.is_none_or(|t| fc > t)
        {
            time = Some(fc);
        }
        let pitr_state = closed::pitr_load_state(&db).map_err(unavailable)?;
        let pitr_history = closed::pitr_load_history(&db).map_err(unavailable)?;
        db.transaction(|db| {
            marker(db, point, &configuration)?;
            if let Some(t) = time {
                closed::record(db, None, Some(t))?;
            }
            Ok(())
        })
        .map_err(unavailable)?;
        storage
            .sync_through(storage.latest_published())
            .map_err(unavailable)?;
        let opened_bytes = storage.encoded_snapshot_bytes();
        let gen_id = storage.storage_gen();
        let initial_rp = AppliedReadPoint {
            applied_index: point.index,
            applied_term: point.term,
            closed_micros: time.unwrap_or(0),
            mvcc_ts: storage.latest_sealed(),
            gen_id,
        };
        storage.set_applied_read_point(initial_rp);
        let published = Arc::new(PublishedReadPoint::new(initial_rp, time.is_some()));
        Ok(Self {
            db,
            storage,
            point,
            flushed: point,
            watermarks: Watermarks::new(),
            watermark_gen: gen_id,
            unflushed_bytes: 0,
            published,
            replicated,
            configuration,
            baseline,
            time,
            pitr_state,
            pitr_history,
            #[cfg(test)]
            lifted: 0,
            class: recorded,
            stated: None,
            #[cfg(test)]
            class_changes: 0,
            members: Arc::new(AtomicUsize::new(bound.unwrap_or(0))),
            bound,
            image_cap: usize::MAX,
            image_disk: usize::MAX,
            #[cfg(test)]
            free_bytes: Arc::default(),
            #[cfg(test)]
            filesystem: None,
            configuration_at: point.index,
            #[cfg(test)]
            floor_aware: true,
            #[cfg(test)]
            digests: None,
            #[cfg(test)]
            flush_gate: Arc::default(),
            opened_bytes,
            imaged_bytes: 0,
            applied_bytes: 0,
            _owner: owner,
        })
    }

    /// Underlying `Versioned` [`VersionedStorage`].
    #[must_use]
    pub(crate) fn storage(&self) -> &Arc<VersionedStorage> {
        &self.storage
    }

    /// Lock-free published [`AppliedReadPoint`] handle for caller-thread wait-free reads.
    #[must_use]
    pub(crate) fn published_read_point(&self) -> Arc<PublishedReadPoint> {
        Arc::clone(&self.published)
    }

    /// Passive subscription to `Versioned` durable watermark advances (never kicks or wakes the
    /// flusher).
    pub(crate) fn subscribe_durable_advance(&self) -> DurableAdvanceSubscription {
        self.storage.subscribe_durable_advance()
    }

    /// Advances `self.flushed` from `Versioned`'s current `durable_published()` watermark via the
    /// coalesced `(ts, Point)` watermark ring without issuing any extra fsync.
    pub(crate) fn sync_durable_from_storage(&mut self) {
        let cur_gen = self.storage.storage_gen();
        if cur_gen != self.watermark_gen {
            self.watermarks.clear();
            self.watermark_gen = cur_gen;
            return;
        }
        let durable_ts = self.storage.durable_published();
        if let Some(point) = self.watermarks.drain_durable(durable_ts)
            && point.index > self.flushed.index
            && point.index <= self.point.index
        {
            self.flushed = point;
            if self.flushed.index >= self.point.index {
                self.unflushed_bytes = 0;
            }
        }
    }

    /// Byte volume of deferred applied commits still buffered in memory awaiting redo flush.
    #[must_use]
    pub(crate) fn unflushed_bytes(&self) -> u64 {
        if self.point.index <= self.flushed.index {
            0
        } else {
            self.unflushed_bytes
        }
    }

    /// Highest deferred `Versioned` commit fence still awaiting durability, if any.
    pub(crate) fn unflushed_fence(&self) -> Option<(DurableFence, Point)> {
        if self.point.index <= self.flushed.index {
            return None;
        }
        let ts = self
            .watermarks
            .latest_ts()
            .unwrap_or_else(|| self.storage.latest_published());
        Some((DurableFence::new(self.watermark_gen, ts), self.point))
    }

    /// Synchronously flushes pending `Versioned` commits through the active durable point (used by
    /// tests and explicit compaction flushes).
    #[cfg(test)]
    pub(crate) fn flush_durable(&mut self) -> Result<(), Refusal> {
        self.log_flusher()().map_err(unavailable)?;
        self.sync_durable_from_storage();
        if self.point.index > self.flushed.index {
            self.flushed = self.point;
        }
        Ok(())
    }

    fn publish_read_point(&self, mvcc_ts: u64) {
        let rp = AppliedReadPoint {
            applied_index: self.point.index,
            applied_term: self.point.term,
            closed_micros: self.time.unwrap_or(0),
            mvcc_ts,
            gen_id: self.storage.storage_gen(),
        };
        self.storage.set_applied_read_point(rp);
        self.published.publish(rp, self.time.is_some());
    }

    /// Committed [`PitrClose`] history in strictly increasing `closed_sec` order.
    #[must_use]
    pub fn pitr_history(&self) -> &[PitrClose] {
        &self.pitr_history
    }

    /// Highest quorum-committed PITR `closed_sec`, if any.
    #[must_use]
    pub fn pitr_closed_sec(&self) -> Option<u64> {
        self.pitr_state.closed_sec
    }

    /// Highest Raft index covered by a committed [`PitrClose`].
    #[must_use]
    pub fn pitr_closed_index(&self) -> u64 {
        self.pitr_state.closed_index
    }

    /// Highest durable causal second floor persisted across restarts and failovers.
    #[must_use]
    pub fn observed_causal_sec(&self) -> u64 {
        self.pitr_state.observed_causal_sec
    }

    /// Highest Raft index of any applied user/data delta (excluding empty entries and `PitrClose`).
    #[must_use]
    pub(crate) fn last_data_index(&self) -> u64 {
        self.pitr_state.last_data_index
    }

    /// Whether a logical snapshot of this database fits within the machine's snapshot budget.
    pub(crate) fn image_fits(&mut self) -> Result<bool, Refusal> {
        let size = usize::try_from(self.storage.encoded_snapshot_bytes()).unwrap_or(usize::MAX);
        Ok(size <= self.snapshot_bytes()?)
    }

    pub(crate) fn imaged_bytes(&self) -> u64 {
        self.imaged_bytes
    }

    pub(crate) fn applied_bytes(&self) -> u64 {
        self.applied_bytes
    }

    pub(crate) fn admits_joiner(&mut self) -> Result<(), Refusal> {
        let size = usize::try_from(self.storage.encoded_snapshot_bytes()).unwrap_or(usize::MAX);
        api::bound(
            "database a joiner installs as a snapshot",
            size,
            self.snapshot_bytes()?,
        )
    }

    #[cfg(test)]
    pub(crate) fn set_free_bytes(&self, bytes: u64) {
        *self.free_bytes.lock().unwrap() = Some(bytes);
    }

    pub(crate) fn set_members(&mut self, members: usize) {
        self.members.store(members, Ordering::Release);
    }

    pub(crate) fn members(&self) -> usize {
        self.members.load(Ordering::Acquire)
    }

    pub(crate) fn members_shared(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.members)
    }

    pub(crate) fn member_bound(&self) -> Option<usize> {
        self.bound
    }

    pub(crate) fn set_snapshot_bytes(&mut self, bytes: usize) {
        self.image_cap = bytes;
    }

    pub(crate) fn set_image_disk(&mut self, bytes: u64) {
        self.image_disk = usize::try_from(bytes).unwrap_or(usize::MAX);
    }

    fn snapshot_bytes(&self) -> Result<usize, Refusal> {
        Ok(image_room()?.min(self.image_cap).min(self.image_disk))
    }

    pub(crate) fn state_class(
        &mut self,
        durability: &api::replication::Durability,
    ) -> Result<(), Refusal> {
        let stated = class::canonical(durability);
        if let Some(record) = &self.class
            && !class::compatible(&stated, record)
        {
            return Err(api::invalid(
                "replicated class",
                "the group's log states another class than this member's",
            ));
        }
        self.stated = Some(stated);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn class(&self) -> Option<&api::replication::Durability> {
        self.class.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn class_changes(&self) -> u64 {
        self.class_changes
    }

    pub(crate) fn class_agreed(&self) -> bool {
        let (Some(stated), Some(record)) = (&self.stated, &self.class) else {
            return false;
        };
        class::compatible(stated, record) && class::recorded_all(record, stated, &self.named())
    }

    fn named(&self) -> Vec<u64> {
        let conf = &self.configuration;
        conf.voters
            .iter()
            .chain(&conf.learners)
            .chain(&conf.voters_outgoing)
            .chain(&conf.learners_next)
            .copied()
            .collect()
    }

    pub(crate) fn class_proposal(&self) -> Option<api::replication::Durability> {
        let stated = self.stated.as_ref()?;
        let named = self.named();
        let proposal = match &self.class {
            Some(record) if !class::compatible(record, stated) => return None,
            record => class::joined(record.as_ref(), stated, &named),
        };
        if self.class.as_ref() == Some(&proposal) {
            None
        } else {
            Some(proposal)
        }
    }

    fn hold_to_class(&self) -> Result<(), Fatal> {
        if let (Some(stated), Some(record)) = (&self.stated, &self.class)
            && !class::compatible(stated, record)
        {
            tracing::error!(target: "amphora.replication", event = "class_refused", stated = ?stated, recorded = ?record);
            return Err(Fatal(
                "the group's log states another replicated class than this member's",
            ));
        }
        Ok(())
    }

    pub(crate) fn configuration_at(&self) -> u64 {
        self.configuration_at
    }

    #[cfg(test)]
    pub(crate) fn reopen_configuration_at(&mut self) {
        self.configuration_at = self.point.index;
    }

    #[cfg(test)]
    pub(crate) fn set_floor_aware(&mut self, aware: bool) {
        self.floor_aware = aware;
    }

    #[cfg(test)]
    fn writes_joins(&self) -> bool {
        self.floor_aware
    }

    #[cfg(not(test))]
    fn writes_joins(&self) -> bool {
        true
    }

    #[cfg(test)]
    pub(crate) fn record_digests(&mut self) {
        self.digests = Some(Vec::new());
    }

    #[cfg(test)]
    pub(crate) fn digests(&self) -> &[(u64, u64)] {
        self.digests.as_deref().unwrap_or_default()
    }

    #[cfg(test)]
    fn record_digest(&mut self, at: u64) -> Result<(), Fatal> {
        use std::hash::{Hash, Hasher};
        if self.digests.is_none() {
            return Ok(());
        }
        // Hash logical user/replica state deterministically via tree-metadata + row frames
        // (`SNAP_FRAME_TREE_META = 1`, `SNAP_FRAME_TREE_ROWS = 2`), excluding storage-local
        // `snap_ts`, `HeaderMetadata` (`change_counter` incremented by `install`'s metadata
        // commit), the stream header CRC, and `SNAP_FRAME_END` (kind = 3).
        let mut snap = Vec::new();
        self.storage.write_snapshot(&mut snap).map_err(failed)?;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        let hdr_len_off = SNAPSHOT_V2_MAGIC.len() + 12;
        if snap.len() >= hdr_len_off + 4 {
            let hdr_len = usize::try_from(u32::from_le_bytes(
                snap[hdr_len_off..hdr_len_off + 4].try_into().unwrap(),
            ))
            .unwrap();
            let frames_start = hdr_len_off + 4 + hdr_len + 8 + 4;
            if frames_start <= snap.len() {
                let mut pos = frames_start;
                while pos + 16 <= snap.len() {
                    let kind = snap[pos];
                    let body_len = usize::try_from(u32::from_le_bytes(
                        snap[pos + 8..pos + 12].try_into().unwrap(),
                    ))
                    .unwrap();
                    let next = pos + 16 + body_len;
                    if next > snap.len() {
                        break;
                    }
                    if kind == 2 {
                        snap[pos..next].hash(&mut hasher);
                    }
                    pos = next;
                }
            } else {
                snap.hash(&mut hasher);
            }
        } else {
            snap.hash(&mut hasher);
        }
        if let Some(digests) = self.digests.as_mut() {
            digests.push((at, hasher.finish()));
        }
        Ok(())
    }

    pub(crate) fn is_replicated(&self) -> bool {
        self.replicated
    }

    pub(crate) fn bootstrap_pending(&self) -> bool {
        self.baseline.pending()
    }

    pub(crate) fn bootstrap_source(&self) -> Option<u64> {
        self.baseline.source()
    }

    pub(crate) fn prepare_bootstrap(&self, entry_room: usize) -> Result<Option<Vec<u8>>, Refusal> {
        unproven_floor(&self.db).map_err(|e| crate::database::refused(&e))?;
        self.baseline.proposal(entry_room)
    }

    fn require_baseline(&self) -> Result<(), Refusal> {
        if self.baseline.pending() {
            return Err(api::invalid(
                "replica baseline",
                "initial image has not committed; canonical operations are withheld",
            ));
        }
        Ok(())
    }

    pub(crate) fn prepare_db<R>(
        &mut self,
        f: impl FnOnce(&mut Db) -> anyhow::Result<R>,
    ) -> Result<(Prepared, R), Refusal> {
        let base = self.session_base()?;
        prepare_at(&mut self.db, &base, None, f)
    }

    /// Lightweight `Versioned` connection for the owner's session worker.
    pub(crate) fn session_connection(&self) -> anyhow::Result<Db> {
        self.db.reader()
    }

    /// Lightweight unowned `Versioned` reader opener for caller-thread wait-free reads.
    pub(crate) fn versioned_reader_opener(&self) -> crate::store::Opener<Db> {
        let template_opener = self.db.opener();
        Arc::new(move || {
            let db = template_opener()?;
            db.versioned_reader_unowned()
        })
    }

    pub(crate) fn session_base(&self) -> Result<SessionBase, Refusal> {
        self.require_baseline()?;
        Ok(SessionBase {
            point: self.point,
            baseline: self.baseline.declaration().cloned(),
            timed: self.time.is_some(),
        })
    }

    pub(crate) fn prepare_compaction(
        &mut self,
        namespace: &str,
        before: api::Rev,
        until: std::time::Instant,
        room: usize,
    ) -> Result<(Prepared, api::CompactionProgress), Refusal> {
        use crate::database::compaction;
        self.require_baseline()?;
        let room = room.min(COMMAND_BYTES);
        let base = self.session_base()?;
        let (prepared, answer) = compaction::retry(|visits| {
            let result = self
                .db
                .prepare_speculative(None, |db| {
                    let _deadline = db.deadline(until);
                    compaction::ready(db, namespace, until, false)?;
                    compaction::step(db, namespace, before, visits)
                })
                .and_then(|(answer, resolved, lock, orig_schema_cookie)| {
                    let prepared = Prepared {
                        base_index: base.point.index,
                        base_term: base.point.term,
                        baseline: base.baseline.clone(),
                        lock,
                        orig_schema_cookie,
                        ops: resolved.ops,
                        header_delta: resolved.header_delta,
                        escrow_specs: resolved.escrow_specs,
                        read_set: None,
                        overlay: None,
                    };
                    let encoded = prepared.encode()?;
                    if encoded.len() > room {
                        return Err(amphora_engine::LimboError::TransactionPageLimit {
                            limit: room,
                            attempted: encoded.len(),
                        }
                        .into());
                    }
                    Ok((prepared, answer))
                });
            compaction::deadline_result(result, until)
        })?;
        Ok((prepared, answer))
    }

    pub(crate) fn reader(&self) -> crate::store::Opener<Db> {
        self.db.opener()
    }

    pub(crate) fn read_db<R>(
        &mut self,
        f: impl FnOnce(&mut Db) -> anyhow::Result<R>,
    ) -> Result<R, Refusal> {
        self.require_baseline()?;
        let (point, _) = self.published.load();
        self.db
            .with_read_only_snap_for_gen(point.gen_id, point.mvcc_ts, |db| db.query_only(f))
            .map_err(|e| crate::database::refused(&e))
    }

    pub fn prepare<R>(
        &mut self,
        f: impl FnOnce(&mut crate::sql::Connection<'_>) -> anyhow::Result<R>,
    ) -> Result<(Prepared, R), Refusal> {
        self.prepare_db(|db| {
            let mut connection = crate::sql::Connection::new(db);
            let value = f(&mut connection)?;
            connection.finish()?;
            Ok(value)
        })
    }

    /// Executes a read-only SQL closure wait-free on `Versioned` `ReadOnlySnap` pinned at the
    /// machine's latest applied point (zero `publish_gate.write()`).
    pub fn read<R>(
        &mut self,
        f: impl FnOnce(&mut crate::sql::Connection<'_>) -> anyhow::Result<R>,
    ) -> Result<R, Refusal> {
        self.read_db(|db| {
            let mut connection = crate::sql::Connection::new(db);
            let value = f(&mut connection)?;
            connection.finish()?;
            Ok(value)
        })
    }

    /// Root tree IDs of internal replica bookkeeping tables ignored by OCC rebase when disjoint.
    pub(crate) fn internal_trees(&self) -> Vec<u64> {
        let mut trees = Vec::with_capacity(4);
        for name in [
            "__amphora_replica",
            "__amphora_closed",
            "__amphora_pitr",
            "__amphora_pitr_state",
            "__amphora_class",
            "__amphora_member_bound",
        ] {
            if let Ok(root) = self.db.root_page(name) {
                trees.push(u64::from(root));
            }
        }
        trees
    }

    /// Reads one raw row record at the currently applied snapshot (for pure `EscrowSpec` rebase).
    pub(crate) fn read_applied_row(&self, tree: u64, key: &[u8]) -> Option<Vec<u8>> {
        self.db.read_versioned_row(tree, key).ok().flatten()
    }

    /// Whether `tree` uses lexicographic byte order (`Rowid` or `UniqueIntBe8`).
    pub(crate) fn tree_is_byte_order(&self, tree: u64) -> bool {
        self.db.versioned_tree_is_byte_order(tree).unwrap_or(false)
    }

    /// Applies `user_ops` together with `marker` + `also` in ONE atomic `Versioned` transaction
    /// (`apply_resolved_with_raft_index`). Ordinary applies pass `flush = false` ->
    /// `CommitDurability::Deferred` (0 additional `Versioned` `F_FULLFSYNC` barriers).
    fn advance_with(
        &mut self,
        at: Point,
        user_ops: &[Op],
        configuration: &ConfState,
        flush: bool,
        next_time: Option<u64>,
        also: impl FnOnce(&mut Db) -> anyhow::Result<()>,
    ) -> Result<u64, Fatal> {
        let (_, meta_commit, _, _) = self
            .db
            .prepare_speculative(None, |db| {
                marker(db, at, configuration)?;
                also(db)
            })
            .map_err(failed)?;
        let mut combined = Vec::with_capacity(
            user_ops
                .len()
                .saturating_add(meta_commit.ops.len())
                .saturating_add(1),
        );
        combined.extend_from_slice(user_ops);
        combined.extend(meta_commit.ops);
        let touches_schema = combined.iter().any(|op| {
            matches!(
                op,
                Op::Put { tree: 1, .. }
                    | Op::Remove { tree: 1, .. }
                    | Op::Made { .. }
                    | Op::Dropped { .. }
            )
        });
        if touches_schema {
            let cur_cookie = self.storage.schema_cookie();
            let mut max_cookie = cur_cookie;
            for op in &combined {
                if let Op::Put { tree, key, value } = op
                    && *tree == amphora_engine::storage::versioned::redo::HEADER_DELTA_TREE
                    && let Ok(delta) =
                        amphora_engine::storage::versioned::redo::decode_header_delta_op(key, value)
                    && (delta.mask & HeaderDelta::BIT_SCHEMA_COOKIE) != 0
                {
                    max_cookie = max_cookie.max(delta.values.schema_cookie);
                }
            }
            let next_cookie = if max_cookie > cur_cookie {
                max_cookie
            } else {
                cur_cookie.wrapping_add(1)
            };
            let mut values = self.storage.header_metadata();
            values.schema_cookie = next_cookie;
            combined.push(
                amphora_engine::storage::versioned::redo::encode_header_delta_op(HeaderDelta {
                    mask: HeaderDelta::BIT_SCHEMA_COOKIE,
                    values,
                }),
            );
        }
        let durability = if flush {
            CommitDurability::GroupFlusher
        } else {
            CommitDurability::Deferred
        };
        let outcome = self
            .storage
            .apply_resolved_with_raft_index(&combined, durability, Some(at.index))
            .map_err(failed)?;
        if outcome.schema_or_header_changed {
            self.db.clear_statement_cache().map_err(failed)?;
        }
        if flush {
            #[cfg(test)]
            self.flush_gate.pass().map_err(failed)?;
            self.storage.wait_durable(outcome.ts).map_err(failed)?;
            self.flushed = at;
            self.watermarks.clear();
            self.watermark_gen = self.storage.storage_gen();
            self.unflushed_bytes = 0;
        } else {
            let cur_gen = self.storage.storage_gen();
            if cur_gen != self.watermark_gen {
                self.watermarks.clear();
                self.watermark_gen = cur_gen;
                self.unflushed_bytes = 0;
            }
            let op_bytes = combined.iter().fold(0u64, |acc, op| {
                let add = match op {
                    Op::Put { key, value, .. } => key
                        .len()
                        .saturating_add(value.len())
                        .saturating_add(std::mem::size_of::<u64>().saturating_mul(2)),
                    Op::Remove { key, .. } => key
                        .len()
                        .saturating_add(std::mem::size_of::<u64>().saturating_mul(2)),
                    Op::Ordered { order, .. } => {
                        order.len().saturating_add(std::mem::size_of::<u64>())
                    }
                    Op::EscrowAdd { key, .. } => key
                        .len()
                        .saturating_add(std::mem::size_of::<u64>().saturating_mul(2)),
                    Op::Made { .. } | Op::Dropped { .. } | Op::Header(_) | Op::EpochSeal { .. } => {
                        std::mem::size_of::<u64>().saturating_mul(2)
                    }
                };
                acc.saturating_add(u64::try_from(add).unwrap_or(u64::MAX))
            });
            self.unflushed_bytes = self.unflushed_bytes.saturating_add(op_bytes.max(1));
            self.watermarks.push(outcome.ts, at);
        }
        self.point = at;
        self.configuration = configuration.clone();
        self.time = next_time;
        self.publish_read_point(outcome.ts);
        #[cfg(test)]
        self.record_digest(at.index)?;
        Ok(outcome.ts)
    }

    fn advance(
        &mut self,
        at: Point,
        user_ops: &[Op],
        configuration: &ConfState,
        flush: bool,
    ) -> Result<(), Fatal> {
        let time = self.time;
        self.advance_with(at, user_ops, configuration, flush, time, |_| Ok(()))?;
        Ok(())
    }

    pub(crate) fn applied(&self) -> Point {
        self.point
    }

    pub(crate) fn closed(&self) -> Option<u64> {
        self.time
    }

    fn record_lifted(&mut self, next: closed::Next) {
        #[cfg(test)]
        if next.lifted {
            self.lifted = self.lifted.saturating_add(1);
        }
        #[cfg(not(test))]
        let _ = next.lifted;
    }

    #[cfg(test)]
    pub(crate) fn lifted(&self) -> u64 {
        self.lifted
    }

    pub(crate) fn unflushed(&self) -> Option<Point> {
        if self.point.index > self.flushed.index {
            Some(self.point)
        } else {
            None
        }
    }

    pub(crate) fn flush_backlog(&self) -> u64 {
        self.point.index.saturating_sub(self.flushed.index)
    }

    #[cfg(test)]
    pub(crate) fn stand_in_filesystem(&mut self, filesystem: u64, free: u64) {
        self.filesystem = Some(filesystem);
        self.set_free_bytes(free);
    }

    fn directory(&self) -> std::path::PathBuf {
        match self.db.path().parent() {
            Some(directory) if !directory.as_os_str().is_empty() => directory.to_path_buf(),
            _ => std::path::PathBuf::from("."),
        }
    }

    pub(crate) fn free_space(&self) -> FreeSpace {
        let directory = self.directory();
        #[cfg(test)]
        let set = Arc::clone(&self.free_bytes);
        Box::new(move || {
            #[cfg(test)]
            if let Some(bytes) = *set.lock().unwrap() {
                return Ok(bytes);
            }
            fs4::available_space(&directory)
        })
    }

    pub(crate) fn filesystem(&self) -> std::io::Result<u64> {
        #[cfg(test)]
        if let Some(filesystem) = self.filesystem {
            return Ok(filesystem);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(std::fs::metadata(self.directory())?.dev())
        }
        #[cfg(windows)]
        {
            let directory = winapi_util::Handle::from_path_any(self.directory())?;
            Ok(winapi_util::file::information(&directory)?.volume_serial_number())
        }
        #[cfg(not(any(unix, windows)))]
        {
            Ok(0)
        }
    }

    pub(crate) fn keep_log(&mut self, frames: u64) {
        self.db.keep_log(frames);
    }

    pub(crate) fn restart_log(&mut self) -> anyhow::Result<bool> {
        self.db.switch_log()
    }

    pub(crate) fn closing_reads(&self) -> u64 {
        0
    }

    pub(crate) fn end_closing_reads(&self) -> usize {
        0
    }

    pub(crate) fn log_flusher(&self) -> crate::store::Flush {
        let flush = self.db.flusher();
        #[cfg(test)]
        let flush: crate::store::Flush = {
            let gate = Arc::clone(&self.flush_gate);
            Box::new(move || {
                gate.pass()?;
                flush()
            })
        };
        flush
    }

    #[cfg(test)]
    pub(crate) fn flush_gate(&self) -> Arc<FlushGate> {
        Arc::clone(&self.flush_gate)
    }

    pub(crate) fn log_frames(&self) -> anyhow::Result<u64> {
        self.db.log_frames_in_use()
    }

    pub(crate) fn flushed_through(&mut self, at: Point) {
        self.sync_durable_from_storage();
        if at.index > self.flushed.index && at.index <= self.point.index {
            self.flushed = at;
            if self.flushed.index >= self.point.index {
                self.unflushed_bytes = 0;
            }
        }
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        if self.point.index <= self.flushed.index {
            return;
        }
        #[cfg(test)]
        if self.flush_gate.is_blocked() {
            return;
        }
        let _ = self.storage.sync_through(self.storage.latest_published());
    }
}

impl StateMachine for Machine {
    type Answer = Applied;

    fn apply(&mut self, entry: &EntryRef<'_>, answers: &mut Vec<Applied>) -> Result<(), Fatal> {
        if entry.index <= self.point.index {
            return Err(failed("a committed entry was applied twice"));
        }
        self.applied_bytes = self.applied_bytes.saturating_add(entry.encoded_bytes());
        let at = Point {
            index: entry.index,
            term: entry.term,
        };
        let (stamp, data) = closed::open(entry.data).map_err(failed)?;
        let before = self.time;
        let next = closed::next(before, stamp, !data.is_empty()).map_err(failed)?;
        let stamp_sec = next.time.map_or(0, |micros| micros / 1_000_000);

        // 1. Resumable `.v2` seed (fail-closed on `.v1` seed before mutation).
        if !data.is_empty() && (bootstrap::is_seed(data) || bootstrap::is_legacy_seed(data)) {
            let marker_bytes =
                encode_replica_marker_file(at, &self.configuration, next.time).map_err(failed)?;
            let next_rp = AppliedReadPoint {
                applied_index: at.index,
                applied_term: at.term,
                closed_micros: next.time.unwrap_or(0),
                mvcc_ts: self.storage.latest_sealed(),
                gen_id: self.storage.storage_gen(),
            };
            let applied_seed = self
                .baseline
                .apply_seed(&mut self.db, data, next_rp, &marker_bytes, |db| {
                    crate::database::bootstrap_db(db)?;
                    db.exec(META)?;
                    closed::init_tables(db)?;
                    class::init_table(db)?;
                    members::init_table(db)?;
                    marker(db, at, &self.configuration)?;
                    closed::record(db, None, next.time)
                })
                .map_err(failed)?;
            if applied_seed {
                self.point = at;
                self.flushed = at;
                self.watermarks.clear();
                self.watermark_gen = self.storage.storage_gen();
                self.unflushed_bytes = 0;
                self.time = next.time;
                self.record_lifted(next);
                self.pitr_state = closed::pitr_load_state(&self.db).map_err(failed)?;
                self.pitr_history = closed::pitr_load_history(&self.db).map_err(failed)?;
                self.publish_read_point(self.storage.latest_sealed());
                answers.push(Applied {
                    index: entry.index,
                    time: next.time,
                    context: entry.context.to_vec(),
                    result: Ok(()),
                });
                return Ok(());
            }
        }

        // 2. Member bound entry.
        if members::is_bound(data) {
            let stated = members::decode(data).map_err(failed)?;
            let rises = self.bound.is_none_or(|bound| stated > bound);
            let configuration = self.configuration.clone();
            self.advance_with(at, &[], &configuration, !self.replicated, next.time, |db| {
                closed::record(db, before, next.time)?;
                if rises {
                    members::record(db, stated)?;
                }
                Ok(())
            })?;
            if rises {
                self.bound = Some(stated);
                self.members.fetch_max(stated, Ordering::AcqRel);
            }
            self.record_lifted(next);
            return Ok(());
        }

        // 3. Replicated durability class entry.
        if class::is_class(data) {
            let stated = class::decode(data, self.members()).map_err(failed)?;
            let supersedes = self
                .class
                .as_ref()
                .is_none_or(|record| class::compatible(record, &stated));
            let configuration = self.configuration.clone();
            if supersedes {
                self.advance_with(at, &[], &configuration, !self.replicated, next.time, |db| {
                    closed::record(db, before, next.time)?;
                    class::record(db, &stated)
                })?;
                #[cfg(test)]
                if self.class.as_ref() != Some(&stated) {
                    self.class_changes = self.class_changes.saturating_add(1);
                }
                self.class = Some(stated);
            } else {
                self.advance_with(at, &[], &configuration, !self.replicated, next.time, |db| {
                    closed::record(db, before, next.time)
                })?;
            }
            self.record_lifted(next);
            return self.hold_to_class();
        }

        // 4. Strictly-monotonic quorum-committed `PitrClose` (`amphora.pitr.v2\0`, §1.5).
        if closed::is_pitr(data) {
            let close = closed::pitr_decode(data).map_err(failed)?;
            if close.up_to_index >= at.index {
                return Err(failed(
                    "PitrClose up_to_index must precede the PitrClose entry index",
                ));
            }
            let accepted = self
                .pitr_state
                .closed_sec
                .is_none_or(|prev| close.closed_sec > prev)
                && close.up_to_index >= self.pitr_state.closed_index;
            let mut next_pitr = self.pitr_state;
            if accepted {
                next_pitr.closed_index = close.up_to_index;
                next_pitr.closed_sec = Some(close.closed_sec);
                next_pitr.observed_causal_sec = next_pitr
                    .observed_causal_sec
                    .max(close.closed_sec)
                    .max(stamp_sec);
            } else {
                next_pitr.observed_causal_sec = next_pitr.observed_causal_sec.max(stamp_sec);
            }
            let configuration = self.configuration.clone();
            self.advance_with(at, &[], &configuration, false, next.time, |db| {
                closed::record(db, before, next.time)?;
                if accepted {
                    closed::pitr_insert_close(db, close)?;
                }
                closed::pitr_save_state(db, next_pitr)
            })?;
            self.pitr_state = next_pitr;
            if accepted {
                self.pitr_history.push(close);
            }
            self.record_lifted(next);
            return Ok(());
        }

        // 5. Ordinary resolved `.v2` delta (or empty Raft election no-op).
        // Fail closed on `.v1` or untagged non-empty entries BEFORE mutating any state!
        let mut result = Ok(());
        let mut user_ops = Vec::new();
        let mut lock = None;
        let mut applied_data = false;
        if !data.is_empty() {
            self.require_baseline().map_err(failed)?;
            let prepared = Prepared::decode(data).map_err(failed)?;
            if prepared.baseline.as_ref() != self.baseline.declaration() {
                return Err(failed("resolved delta baseline identity differs"));
            }
            result = on_base(prepared.base_index, prepared.base_term, self.point);
            if result.is_ok() {
                user_ops = prepared.ops;
                lock = prepared.lock;
                applied_data = true;
            }
        }

        let mut next_pitr = self.pitr_state;
        let mut pitr_dirty = false;
        if applied_data {
            next_pitr.last_data_index = at.index;
            pitr_dirty = true;
        }
        if stamp_sec > next_pitr.observed_causal_sec {
            next_pitr.observed_causal_sec = stamp_sec;
            pitr_dirty = true;
        }

        let configuration = self.configuration.clone();
        self.advance_with(at, &user_ops, &configuration, false, next.time, |db| {
            closed::record(db, before, next.time)?;
            if pitr_dirty {
                closed::pitr_save_state(db, next_pitr)?;
            }
            if let Some(txn) = lock {
                let time = next.time.ok_or_else(|| {
                    anyhow::anyhow!("a replicated lock delta requires a closed time")
                })?;
                crate::xgroup::sql::keep_lock_stamp(db, txn, time)?;
            }
            Ok(())
        })?;
        self.pitr_state = next_pitr;
        self.record_lifted(next);
        if !data.is_empty() {
            answers.push(Applied {
                index: entry.index,
                time: next.time,
                context: entry.context.to_vec(),
                result,
            });
        }
        Ok(())
    }

    fn apply_change(
        &mut self,
        at: Point,
        _: &ConfChangeV2,
        configuration: &ConfState,
    ) -> Result<(), Fatal> {
        let time = self.time;
        if self.writes_joins() {
            self.advance_with(at, &[], configuration, true, time, |db| {
                floor::apply_joins(db, at.index, configuration)
            })?;
        } else {
            self.advance(at, &[], configuration, true)?;
        }
        self.configuration_at = at.index;
        Ok(())
    }

    fn durable(&self) -> Point {
        self.flushed
    }

    fn configuration(&self) -> &ConfState {
        &self.configuration
    }

    fn acts_at_start(&self, entry: &EntryRef<'_>) -> bool {
        !self.replicated || closed::open(entry.data).is_ok_and(|(_, data)| bootstrap::is_seed(data))
    }

    fn image(&mut self, into: &mut Vec<u8>) -> Result<(Point, ConfState), Fatal> {
        self.require_baseline().map_err(failed)?;
        let room = self.snapshot_bytes().map_err(failed)?;
        let has_unproven_floor = unproven_floor(&self.db).is_err();
        let meta = SnapshotMeta {
            declaration: self.baseline.declaration().cloned(),
            class: self.class.clone(),
            unproven_floor: has_unproven_floor,
            closed_micros: self.time,
        };
        let meta_bytes = postcard::to_allocvec(&meta).map_err(failed)?;
        let meta_len = u32::try_from(meta_bytes.len()).map_err(failed)?;
        let mut storage_stream = Vec::new();
        self.storage
            .write_snapshot(&mut storage_stream)
            .map_err(failed)?;
        let total_len = SNAPSHOT_V2_MAGIC
            .len()
            .saturating_add(4)
            .saturating_add(meta_bytes.len())
            .saturating_add(storage_stream.len());
        api::bound(
            "snapshot",
            total_len,
            room.saturating_add(image_envelope(room)),
        )
        .map_err(failed)?;
        into.reserve(total_len);
        into.extend_from_slice(SNAPSHOT_V2_MAGIC);
        into.extend_from_slice(&meta_len.to_le_bytes());
        into.extend_from_slice(&meta_bytes);
        into.extend_from_slice(&storage_stream);
        self.imaged_bytes = u64::try_from(total_len).unwrap_or(u64::MAX);
        Ok((self.point, self.configuration.clone()))
    }

    fn image_bytes(&self) -> Option<u64> {
        Some(self.opened_bytes)
    }

    fn install(&mut self, image: &[u8], at: Point, configuration: &ConfState) -> Result<(), Fatal> {
        let room = self.snapshot_bytes().map_err(failed)?;
        api::bound(
            "snapshot",
            image.len(),
            room.saturating_add(image_envelope(room)),
        )
        .map_err(failed)?;
        // Fail closed on `.v1` and untagged snapshots BEFORE touching disk or mutating state!
        if image.starts_with(LEGACY_SNAPSHOT_V1) {
            return Err(failed(
                "legacy amphora.snapshot.v1 is unsupported; requires amphora.snapshot.v2",
            ));
        }
        let rest = image.strip_prefix(SNAPSHOT_V2_MAGIC).ok_or_else(|| {
            failed("snapshot missing amphora.snapshot.v2 magic (untagged snapshots refused)")
        })?;
        let (len_bytes, after_len) = rest
            .split_first_chunk::<4>()
            .ok_or_else(|| failed("truncated amphora.snapshot.v2 metadata length"))?;
        let meta_len = usize::try_from(u32::from_le_bytes(*len_bytes)).map_err(failed)?;
        let meta_bytes = after_len
            .get(..meta_len)
            .ok_or_else(|| failed("truncated amphora.snapshot.v2 metadata body"))?;
        let storage_stream = after_len
            .get(meta_len..)
            .ok_or_else(|| failed("missing amphora.snapshot.v2 stream body"))?;
        if !storage_stream.starts_with(SNAPSHOT_V2_MAGIC) {
            return Err(failed(
                "inner snapshot stream lacks amphora.snapshot.v2 magic",
            ));
        }
        let meta: SnapshotMeta = postcard::from_bytes(meta_bytes).map_err(failed)?;
        if self.baseline.declaration() != meta.declaration.as_ref() {
            return Err(failed("snapshot baseline declaration differs"));
        }
        if meta.unproven_floor {
            return Err(failed(
                "a floor not proven by this group's members; raise it again once joins are tracked",
            ));
        }
        if let (Some(stated), Some(record)) = (&self.stated, &meta.class)
            && !class::compatible(stated, record)
        {
            return Err(Fatal(
                "the group's log states another replicated class than this member's",
            ));
        }

        let marker_bytes =
            encode_replica_marker_file(at, configuration, meta.closed_micros).map_err(failed)?;
        let next_gen_hint = self.storage.storage_gen().saturating_add(1);
        let install_rp = AppliedReadPoint {
            applied_index: at.index,
            applied_term: at.term,
            closed_micros: meta.closed_micros.unwrap_or(0),
            mvcc_ts: 0,
            gen_id: next_gen_hint,
        };
        let (new_gen_id, _) = self
            .storage
            .install_snapshot(
                Cursor::new(storage_stream),
                Some(install_rp),
                Some(&marker_bytes),
            )
            .map_err(failed)?;
        self.db.clear_statement_cache().map_err(failed)?;

        // Defense-in-depth post-install validation against restored catalog/tables.
        unproven_floor(&self.db).map_err(failed)?;
        self.db
            .transaction(|db| {
                db.exec(META)?;
                closed::init_tables(db)?;
                class::init_table(db)?;
                members::init_table(db)?;
                marker(db, at, configuration)?;
                self.baseline.completed_marker(db)
            })
            .map_err(failed)?;
        self.storage
            .sync_through(self.storage.latest_published())
            .map_err(failed)?;

        self.point = at;
        self.flushed = at;
        self.watermarks.clear();
        self.watermark_gen = new_gen_id;
        self.unflushed_bytes = 0;
        self.configuration = configuration.clone();
        self.configuration_at = at.index;
        self.baseline.completed();
        self.class = class::recorded(&self.db).map_err(failed)?;
        self.bound = members::recorded(&self.db).map_err(failed)?;
        if let Some(bound) = self.bound {
            self.members.fetch_max(bound, Ordering::AcqRel);
        }
        self.time = closed::recorded(&self.db).map_err(failed)?;
        self.pitr_state = closed::pitr_load_state(&self.db).map_err(failed)?;
        self.pitr_history = closed::pitr_load_history(&self.db).map_err(failed)?;
        self.hold_to_class()?;
        self.publish_read_point(self.storage.latest_sealed());
        #[cfg(test)]
        self.record_digest(at.index)?;
        Ok(())
    }

    fn install_configuration(&mut self, at: Point, configuration: &ConfState) -> Result<(), Fatal> {
        if at.index < self.point.index
            || (at.index == self.point.index && at.term < self.point.term)
        {
            return Err(failed(
                "configuration install cannot rewind past applied point",
            ));
        }
        let time = self.time;
        if self.writes_joins() {
            self.advance_with(at, &[], configuration, true, time, |db| {
                floor::apply_joins(db, at.index, configuration)
            })?;
        } else {
            self.advance(at, &[], configuration, true)?;
        }
        self.configuration_at = self.configuration_at.max(at.index);
        Ok(())
    }

    fn persist(&mut self) -> Result<(), Fatal> {
        Ok(())
    }
}

#[cfg(test)]
mod envelope_tests {
    use super::*;

    fn widest_declaration() -> api::replication::Bootstrap {
        api::replication::Bootstrap {
            source_node: u64::MAX,
            source_id: [u8::MAX; 32],
        }
    }

    /// D1: `.v1` and untagged deltas and snapshots are refused BEFORE mutating state.
    #[test]
    fn d1_legacy_v1_and_untagged_deltas_and_snapshots_fail_closed_before_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let conf = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let mut machine = Machine::open(&dir.path().join("m.db"), conf.clone()).unwrap();
        let (p, _) = machine
            .prepare(|c| {
                c.execute_batch(
                    "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)",
                )?;
                Ok(())
            })
            .unwrap();
        let mut ans = Vec::new();
        machine
            .apply(
                &EntryRef {
                    index: 1,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"ok",
                    data: &p.encode().unwrap(),
                },
                &mut ans,
            )
            .unwrap();
        assert_eq!(machine.applied(), Point { index: 1, term: 1 });

        // Legacy `.v1` delta, `.v1` lock delta, and untagged postcard page list must all fail closed.
        for bad in [
            b"amphora.delta.v1\0payload".as_slice(),
            b"amphora.lock.v1\0payload".as_slice(),
            b"\x01\x01\x00".as_slice(),
        ] {
            assert!(Prepared::decode(bad).is_err());
            let mut out = Vec::new();
            assert!(
                machine
                    .apply(
                        &EntryRef {
                            index: 2,
                            term: 1,
                            kind: hyper_raft::proto::EntryType::EntryNormal,
                            context: b"bad",
                            data: bad,
                        },
                        &mut out,
                    )
                    .is_err()
            );
            assert_eq!(
                machine.applied(),
                Point { index: 1, term: 1 },
                "rejected delta must leave machine state untouched"
            );
        }

        // Legacy `.v1` snapshot and untagged postcard page dump must fail closed before mutation.
        for bad_snap in [
            b"amphora.snapshot.v1\0payload".as_slice(),
            &postcard::to_allocvec(&vec![(1u32, vec![0u8; 4096])]).unwrap(),
        ] {
            assert!(
                machine
                    .install(bad_snap, Point { index: 5, term: 2 }, &conf)
                    .is_err()
            );
            assert_eq!(machine.applied(), Point { index: 1, term: 1 });
        }

        // Original row intact.
        let count: i64 = machine
            .read(|c| Ok(c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0usize))?))
            .unwrap();
        assert_eq!(count, 1);
    }

    /// §1.4: ordinary Raft `apply` uses `CommitDurability::Deferred` -> 0 extra Versioned fsyncs.
    #[test]
    fn s2a_ordinary_apply_adds_zero_versioned_fsync_barriers() {
        let dir = tempfile::tempdir().unwrap();
        let conf = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let mut machine = Machine::open(&dir.path().join("m.db"), conf).unwrap();
        let flushes_before = machine.storage().log_counters().flushes;
        for index in 1..=5u64 {
            let (p, _) = machine
                .prepare(|c| {
                    c.execute_batch(
                        "CREATE TABLE IF NOT EXISTS k(id INTEGER PRIMARY KEY); INSERT INTO k VALUES (?1)",
                    )?;
                    Ok(())
                })
                .or_else(|_| {
                    machine.prepare(|c| {
                        c.execute_batch(&format!(
                            "CREATE TABLE IF NOT EXISTS k(id INTEGER PRIMARY KEY); INSERT INTO k VALUES ({index})"
                        ))?;
                        Ok(())
                    })
                })
                .unwrap();
            machine
                .apply(
                    &EntryRef {
                        index,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"d",
                        data: &p.encode().unwrap(),
                    },
                    &mut Vec::new(),
                )
                .unwrap();
        }
        assert_eq!(
            machine.storage().log_counters().flushes,
            flushes_before,
            "ordinary Raft apply must perform 0 additional Versioned fsync barriers"
        );
        assert_eq!(machine.durable(), Point::default());
        machine.flush_durable().unwrap();
        assert_eq!(machine.durable(), Point { index: 5, term: 1 });
    }

    #[test]
    fn t_t1_9_r30_a_lock_only_carries_txn_id_inside_delta_v2() {
        let txn = crate::xgroup::TxnId {
            coordinator: 7,
            epoch: 300,
            seq: 2,
        };
        let op = Op::Put {
            tree: 3,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        for baseline in [None, Some(widest_declaration())] {
            let mut prepared = Prepared {
                base_index: 7,
                base_term: 3,
                baseline,
                lock: None,
                orig_schema_cookie: 1,
                ops: vec![op.clone()],
                header_delta: None,
                escrow_specs: Vec::new(),
                read_set: None,
                overlay: None,
            };
            let unlocked = prepared.encode().unwrap();
            assert!(unlocked.starts_with(DELTA_V2_MAGIC));
            assert_eq!(Prepared::decode(&unlocked).unwrap().lock, None);

            prepared.lock = Some(txn);
            assert!(
                prepared.ends_batch(),
                "a lock-stamped delta must end a batch"
            );
            let bytes = prepared.encode().unwrap();
            let read = Prepared::decode(&bytes).unwrap();
            assert_eq!(read.lock, Some(txn));
            assert_eq!(read.ops, vec![op.clone()]);
            assert_eq!(
                verdict(&bytes, Point { index: 7, term: 3 }).unwrap(),
                Ok(())
            );
            assert!(matches!(
                verdict(&bytes, Point { index: 8, term: 3 }).unwrap(),
                Err(Refusal::Serialization { .. })
            ));
        }
    }

    #[test]
    fn envelope_varints_take_seven_bits_a_byte() {
        for (n, bytes) in [
            (0, 1),
            (127, 1),
            (128, 2),
            (4096, 2),
            (16_383, 2),
            (16_384, 3),
        ] {
            assert_eq!(varint_bytes(n), bytes, "{n}");
            assert_eq!(postcard::to_allocvec(&n).unwrap().len(), bytes, "{n}");
        }
        assert_eq!(
            postcard::to_allocvec(&widest_declaration()).unwrap().len(),
            BOOTSTRAP_MOST
        );
        assert_eq!(postcard::to_allocvec(&u32::MAX).unwrap().len(), U32_MOST);
        assert_eq!(postcard::to_allocvec(&u64::MAX).unwrap().len(), U64_MOST);
    }
}

#[cfg(test)]
mod image_room_tests {
    use super::*;
    use crate::memory::tests::{Fed, budget};

    /// SB.1: snapshot admission uses `Storage::encoded_snapshot_bytes()` against the process memory
    /// budget's room for one image and carrier cap.
    #[test]
    fn sb1_an_image_is_bounded_by_the_memory_budgets_room_for_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut machine = Machine::open(&dir.path().join("m.db"), ConfState::default()).unwrap();
        machine.db.exec("CREATE TABLE t(b)").unwrap();
        machine
            .db
            .exec("INSERT INTO t VALUES(randomblob(131072))")
            .unwrap();
        let fed = Fed::new(Some(1 << 30), Some(1 << 20));
        let (_budget, _unset) = budget(&fed);
        assert!(machine.image_fits().unwrap());
        machine.admits_joiner().unwrap();

        fed.set(Some((1 << 20) + (64 << 10)), Some(1 << 20));
        assert!(!machine.image_fits().unwrap());
        let refused = machine.admits_joiner();
        assert!(
            matches!(&refused, Err(Refusal::TooLarge { what, size, limit })
                if what.contains("joiner") && *size > 64 << 10 && *limit == 64 << 10),
            "{refused:?}"
        );

        fed.set(None, Some(1 << 20));
        assert!(matches!(machine.image_fits(), Err(Refusal::Unavailable(_))));
        assert!(matches!(
            machine.admits_joiner(),
            Err(Refusal::Unavailable(_))
        ));

        fed.set(Some(1 << 30), Some(1 << 20));
        machine.set_snapshot_bytes(32 << 10);
        let refused = machine.admits_joiner();
        assert!(
            matches!(&refused, Err(Refusal::TooLarge { limit, .. }) if *limit == 32 << 10),
            "{refused:?}"
        );
    }
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    fn apply(machine: &mut Machine, at: Point, data: &[u8]) -> Result<(), Refusal> {
        let mut answers = Vec::new();
        machine
            .apply(
                &EntryRef {
                    index: at.index,
                    term: at.term,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"c4",
                    data,
                },
                &mut answers,
            )
            .unwrap();
        assert_eq!(answers.len(), 1);
        answers.pop().unwrap().result
    }

    fn rows(machine: &mut Machine) -> (i64, i64, i64) {
        machine
            .read(|c| {
                let (count, sum) = c.query_row("SELECT count(*), sum(n) FROM items", [], |r| {
                    Ok((r.get::<_, i64>(0usize)?, r.get::<_, i64>(1usize)?))
                })?;
                let one = c.query_row("SELECT n FROM items WHERE id = 1", [], |r| {
                    r.get::<_, i64>(0usize)
                })?;
                Ok((count, sum, one))
            })
            .unwrap()
    }

    fn after(base: &SessionBase, term: u64) -> SessionBase {
        SessionBase {
            point: Point {
                index: base.point.index + 1,
                term,
            },
            baseline: base.baseline.clone(),
            timed: base.timed,
        }
    }

    fn staged(
        machine: &mut Machine,
        base: &SessionBase,
        overlay: Option<Arc<VersionedOverlay>>,
        sql: &str,
    ) -> Prepared {
        prepare_at(&mut machine.db, base, overlay, |db| db.exec(sql))
            .unwrap()
            .0
    }

    /// C4 (`VersionedOverlay` chaining): staged writes chain frozen `Arc<VersionedOverlay>`s and
    /// pass every replica's base fence with zero lost increments.
    #[test]
    fn c4_staged_writes_chain_bases_and_pass_every_replicas_fence() {
        let configuration = || ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let mut machines: Vec<Machine> = ["leader", "follower", "lost", "term"]
            .into_iter()
            .map(|name| Machine::open(&dir.path().join(name), configuration()).unwrap())
            .collect();
        let base = machines[0].session_base().unwrap();
        let table = staged(
            &mut machines[0],
            &base,
            None,
            "CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER)",
        );
        let table = table.encode().unwrap();
        for machine in &mut machines {
            apply(machine, Point { index: 1, term: 1 }, &table).unwrap();
        }
        let base = machines[0].session_base().unwrap();
        let row = staged(
            &mut machines[0],
            &base,
            None,
            "INSERT INTO items VALUES (1, 0)",
        );
        let row = row.encode().unwrap();
        for machine in &mut machines {
            apply(machine, Point { index: 2, term: 1 }, &row).unwrap();
        }

        let term = 2;
        let first_base = machines[0].session_base().unwrap();
        assert_eq!(first_base.point, Point { index: 2, term: 1 });
        let increment = "UPDATE items SET n = n + 1 WHERE id = 1";
        let first = staged(&mut machines[0], &first_base, None, increment);
        let ov1 = first.overlay();
        let second_base = after(&first_base, term);
        let lost = staged(&mut machines[0], &second_base, None, increment);
        let stale_term = staged(
            &mut machines[0],
            &after(&first_base, first_base.point.term),
            ov1.clone(),
            increment,
        );
        let second = staged(&mut machines[0], &second_base, ov1, increment);
        let ov2 = second.overlay();
        let third = staged(
            &mut machines[0],
            &after(&second_base, term),
            ov2,
            "INSERT INTO items VALUES (2, 7)",
        );
        let batch = [&first, &second, &third].map(|prepared| prepared.encode().unwrap());
        // Nothing staged is committed before its entry applies.
        assert_eq!(rows(&mut machines[0]), (1, 0, 0));

        for machine in &mut machines[..2] {
            for (index, entry) in (3..).zip(&batch) {
                apply(machine, Point { index, term }, entry).unwrap();
            }
            assert_eq!(rows(machine), (2, 9, 2));
        }

        let [.., lost_replica, term_replica] = &mut machines[..] else {
            panic!("four machines");
        };
        apply(lost_replica, Point { index: 3, term }, &batch[0]).unwrap();
        apply(
            lost_replica,
            Point { index: 4, term },
            &lost.encode().unwrap(),
        )
        .unwrap();
        assert_eq!(rows(lost_replica), (1, 1, 1), "one increment lost");

        apply(term_replica, Point { index: 3, term }, &batch[0]).unwrap();
        let refused = apply(
            term_replica,
            Point { index: 4, term },
            &stale_term.encode().unwrap(),
        );
        assert!(
            matches!(refused, Err(Refusal::Serialization { .. })),
            "{refused:?}"
        );
        assert_eq!(rows(term_replica), (1, 1, 1));
    }

    /// C4: a failed or empty write moves neither the overlay nor the base.
    #[test]
    fn c4_a_failed_or_empty_write_moves_neither_the_overlay_nor_the_base() {
        let configuration = || ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let mut machines: Vec<Machine> = ["leader", "follower"]
            .into_iter()
            .map(|name| Machine::open(&dir.path().join(name), configuration()).unwrap())
            .collect();
        for (index, sql) in (1..).zip([
            "CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO items VALUES (1, 0)",
        ]) {
            let base = machines[0].session_base().unwrap();
            let entry = staged(&mut machines[0], &base, None, sql).encode().unwrap();
            for machine in &mut machines {
                apply(machine, Point { index, term: 1 }, &entry).unwrap();
            }
        }

        let term = 2;
        let increment = "UPDATE items SET n = n + 1 WHERE id = 1";
        let first_base = machines[0].session_base().unwrap();
        let first = staged(&mut machines[0], &first_base, None, increment);
        let ov1 = first.overlay();
        let next_base = after(&first_base, term);
        let interrupted = prepare_at(&mut machines[0].db, &next_base, ov1.clone(), |db| {
            let until = std::time::Instant::now();
            let _deadline = db.deadline_on(until, move || until);
            let err = db
                .exec(
                    "INSERT INTO items(id, n) WITH RECURSIVE r(x) AS (VALUES(10) UNION ALL \
                     SELECT x + 1 FROM r WHERE x < 10000000) SELECT x, 0 FROM r",
                )
                .unwrap_err();
            assert!(
                matches!(
                    err.downcast_ref::<amphora_engine::LimboError>(),
                    Some(amphora_engine::LimboError::Interrupt)
                ),
                "{err:#}"
            );
            Err::<(), _>(err)
        });
        assert!(interrupted.is_err());
        let empty = staged(
            &mut machines[0],
            &next_base,
            ov1.clone(),
            "UPDATE items SET n = n + 1 WHERE id = 99",
        );
        assert!(empty.is_empty());
        let second = staged(&mut machines[0], &next_base, ov1, increment);
        let batch = [&first, &second].map(|prepared| prepared.encode().unwrap());
        for machine in &mut machines {
            for (index, entry) in (3..).zip(&batch) {
                apply(machine, Point { index, term }, entry).unwrap();
            }
            assert_eq!(rows(machine), (1, 2, 2));
        }
    }

    #[test]
    fn install_configuration_persists_across_reopen_and_rejects_rewinds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("witness.db");
        let initial = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let mut machine = Machine::open(&path, initial).unwrap();
        let base = machine.session_base().unwrap();
        let create = prepare_at(&mut machine.db, &base, None, |db| {
            db.exec("CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER)")?;
            db.exec("INSERT INTO items VALUES (1, 42)")
        })
        .unwrap()
        .0
        .encode()
        .unwrap();
        let mut answers = Vec::new();
        machine
            .apply(
                &EntryRef {
                    index: 1,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"init",
                    data: &create,
                },
                &mut answers,
            )
            .unwrap();
        assert_eq!(answers.len(), 1);
        assert!(answers[0].result.is_ok());

        let updated_conf = ConfState {
            voters: vec![1, 2, 4],
            learners: vec![5],
            ..ConfState::default()
        };
        let target = Point { index: 5, term: 2 };
        machine
            .install_configuration(target, &updated_conf)
            .unwrap();
        assert_eq!(machine.durable(), target);
        assert_eq!(machine.applied(), target);
        assert_eq!(machine.configuration(), &updated_conf);
        assert_eq!(machine.configuration_at(), 5);

        assert!(
            machine
                .install_configuration(
                    Point { index: 4, term: 9 },
                    &ConfState {
                        voters: vec![9],
                        ..ConfState::default()
                    },
                )
                .is_err()
        );
        assert!(
            machine
                .install_configuration(
                    Point { index: 5, term: 1 },
                    &ConfState {
                        voters: vec![9],
                        ..ConfState::default()
                    },
                )
                .is_err()
        );
        assert_eq!(machine.applied(), target);
        assert_eq!(machine.configuration(), &updated_conf);

        drop(machine);
        let mut reopened = Machine::open(&path, ConfState::default()).unwrap();
        assert_eq!(reopened.durable(), target);
        assert_eq!(reopened.applied(), target);
        assert_eq!(reopened.configuration(), &updated_conf);
        let value: i64 = reopened
            .read(|c| {
                Ok(c.query_row("SELECT n FROM items WHERE id = 1", [], |r| {
                    r.get::<_, i64>(0usize)
                })?)
            })
            .unwrap();
        assert_eq!(value, 42);
    }
}
