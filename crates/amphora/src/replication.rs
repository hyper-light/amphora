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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Cursor;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock, mpsc};
use std::time::Instant;

use amphora_api::{self as api, Refusal};
use amphora_engine::Value;
use amphora_engine::storage::versioned::cursor::{key_rowid, rowid_key};
#[cfg(test)]
use amphora_engine::storage::versioned::disk::Disk as VersionedDisk;
use amphora_engine::storage::versioned::durable::{
    CommitDurability, DurableAdvanceSubscription, RestoredSnapshotMeta, SNAPSHOT_V2_MAGIC,
    SnapshotWriter,
};
use amphora_engine::storage::versioned::escrow_bamboo::{EscrowSpec, patch_record_int_column};
use amphora_engine::storage::versioned::overflow;
use amphora_engine::storage::versioned::redo::Op;
pub(crate) use amphora_engine::storage::versioned::switch::AppliedReadPoint;
use amphora_engine::storage::versioned::switch::{
    DurableFence, Generation as VersionedGeneration, HeldSnapshot, Storage as VersionedStorage,
};
use amphora_engine::storage::versioned::txn_arena::HeaderDelta;
use amphora_engine::storage::versioned::version::{
    ResolvedCommit, Snapshot as VersionedSnapshot, VersionedOverlay,
};
use amphora_engine::types::{ImmutableRecord, ImmutableRecordRef};
use amphora_pg_catalog::data::type_oid;
use hyper_durable::{EntryRef, Fatal, Point, StateMachine};
use hyper_raft::proto::{ConfChangeV2, ConfState};
use hyper_raft::wire::Record;
use serde::{Deserialize, Serialize};

use crate::db::{Db, MachineDialect};
use crate::postgres::catalog::{KeyMap, KeyType, TableRangeEpoch};
use crate::postgres::ranges::{KeyValue, encode_key_pos};
use crate::reshard::{Pos, Span};

pub use crate::database::replicated::{ReceiveReceipt, ReplicaHandle, SnapshotStreamStats};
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

/// Outer magic tag for unconditional monotonic PostgreSQL `spent_pg_next_oid` floor entries
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2 / `S2b`): magic + 4-byte LE `u32` OID ceiling.
pub(crate) const PG_OID_FLOOR_MAGIC: &[u8] = b"amphora.pg_oid.v1\0";

pub(crate) fn encode_pg_oid_floor(spent_pg_next_oid: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(PG_OID_FLOOR_MAGIC.len().saturating_add(4));
    out.extend_from_slice(PG_OID_FLOOR_MAGIC);
    out.extend_from_slice(&spent_pg_next_oid.to_le_bytes());
    out
}

pub(crate) fn decode_pg_oid_floor(data: &[u8]) -> Option<u32> {
    let rest = data.strip_prefix(PG_OID_FLOOR_MAGIC)?;
    let bytes: [u8; 4] = rest.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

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

/// Target wire-chunk payload size derived from LZ4's 16-bit match-offset window (`65_536` B,
/// matching `Versioned` `SnapshotWriter`'s `SNAP_WIRE_CHUNK_TARGET`).
pub(crate) const SNAPSHOT_CHUNK_TARGET_BYTES: usize = (u16::MAX as usize) + 1;

/// Minimum wire-chunk payload size: one storage page (`PAGE_BYTES`).
pub(crate) const SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES: usize = PAGE_BYTES;

/// Wire-chunked `O(page_size)` streaming snapshot framing (`amphora.snap.chunk.v2\0`,
/// `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3 / `S2c`).
///
/// Every record begins with `b"amphora.snap.chunk.v2\0"` (first byte `0x61`, disjoint from
/// `hyper_raft::wire::VERSION = 1`), ends with an 8-byte truncated SHA-256 checksum over the entire
/// preceding frame, and is validated before any payload allocation (`check-your-boundaries`).
pub(crate) mod snap_wire {
    use amphora_api::{self as api, Refusal};
    use hyper_durable::Point;
    use sha2::{Digest, Sha256};

    use super::{PAGE_BYTES, SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES, SNAPSHOT_CHUNK_TARGET_BYTES};

    pub(crate) const MAGIC: &[u8; 22] = b"amphora.snap.chunk.v2\0";
    pub(crate) const VERSION: u8 = 1;
    const KIND_START: u8 = 1;
    const KIND_DATA: u8 = 2;
    const KIND_ACK: u8 = 3;
    const KIND_ABORT: u8 = 4;
    const CHECKSUM_BYTES: usize = 8;

    /// Common header: magic (22) + version (1) + kind (1) + from (8) + to (8) + term (8) +
    /// stream_id (8) = 56 B.
    const COMMON_HEADER_BYTES: usize = MAGIC.len() + 1 + 1 + 8 + 8 + 8 + 8;

    /// Exact non-payload framing of a `Data` wire frame: common header + seq (8) + is_final (1) +
    /// payload_len (4) + running stream_digest (32) + frame checksum (8) = 109 B.
    pub(crate) const DATA_FRAME_OVERHEAD_BYTES: usize =
        COMMON_HEADER_BYTES + 8 + 1 + 4 + 32 + CHECKSUM_BYTES;

    /// Minimum RAM budget required to stream a single page-sized snapshot chunk:
    /// 1 page payload + exact `Data` wire framing + 1 page builder/copy scratch.
    pub(crate) const MIN_CHUNK_RAM_BYTES: usize =
        SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES + DATA_FRAME_OVERHEAD_BYTES + PAGE_BYTES;

    fn frame_checksum(body: &[u8]) -> [u8; CHECKSUM_BYTES] {
        let digest = Sha256::digest(body);
        let mut out = [0u8; CHECKSUM_BYTES];
        if let Some(prefix) = digest.get(..CHECKSUM_BYTES) {
            out.copy_from_slice(prefix);
        }
        out
    }

    /// Running SHA-256 stream digest across chunks `0..=seq`.
    pub(crate) fn stream_digest(hasher: &Sha256) -> [u8; 32] {
        let digest = hasher.clone().finalize();
        let mut out = [0u8; 32];
        if let Some(slice) = digest.get(..32) {
            out.copy_from_slice(slice);
        }
        out
    }

    /// Typed abort reason carried in one wire byte (`no-implicit-states`, `no-picked-constants`).
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum AbortReason {
        Cancelled = 1,
        Rejected = 2,
        Corrupt = 3,
        ResourceExhausted = 4,
        InstallFailed = 5,
    }

    impl AbortReason {
        fn from_byte(byte: u8) -> Option<Self> {
            match byte {
                1 => Some(Self::Cancelled),
                2 => Some(Self::Rejected),
                3 => Some(Self::Corrupt),
                4 => Some(Self::ResourceExhausted),
                5 => Some(Self::InstallFailed),
                _ => None,
            }
        }
    }

    /// One bounded wire frame of a streaming Raft snapshot transfer.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) enum Frame {
        Start {
            from: u64,
            to: u64,
            term: u64,
            stream_id: u64,
            point: Point,
            classic: Option<u64>,
            estimated_bytes: u64,
            conf_bytes: Vec<u8>,
            meta_envelope: Vec<u8>,
        },
        Data {
            from: u64,
            to: u64,
            term: u64,
            stream_id: u64,
            seq: u64,
            is_final: bool,
            stream_digest: [u8; 32],
            payload: Vec<u8>,
        },
        Ack {
            from: u64,
            to: u64,
            term: u64,
            stream_id: u64,
            acked_seq: u64,
            max_chunk_bytes: u32,
            completed: bool,
        },
        Abort {
            from: u64,
            to: u64,
            term: u64,
            stream_id: u64,
            reason: AbortReason,
        },
    }

    impl Frame {
        pub(crate) fn routing(&self) -> (u64, u64, u64, u64) {
            match self {
                Self::Start {
                    from,
                    to,
                    term,
                    stream_id,
                    ..
                }
                | Self::Data {
                    from,
                    to,
                    term,
                    stream_id,
                    ..
                }
                | Self::Ack {
                    from,
                    to,
                    term,
                    stream_id,
                    ..
                }
                | Self::Abort {
                    from,
                    to,
                    term,
                    stream_id,
                    ..
                } => (*from, *to, *term, *stream_id),
            }
        }
    }

    #[inline]
    pub(crate) fn is_snapshot_chunk_frame(bytes: &[u8]) -> bool {
        bytes.starts_with(MAGIC)
    }

    /// Safe single-chunk payload size derived from live `Use::Images` stream RAM room and
    /// `wire_bound` (`AC-MB.1.2`, zero picked constants). Returns `0` when below
    /// [`SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES`].
    pub(crate) fn chunk_payload_budget(wire_bound: usize) -> Result<usize, Refusal> {
        let ram_room =
            usize::try_from(crate::memory::process().stream_room(crate::memory::Use::Images)?)
                .unwrap_or(usize::MAX);
        let ram_payload =
            ram_room.saturating_sub(DATA_FRAME_OVERHEAD_BYTES.saturating_add(PAGE_BYTES));
        let wire_payload = wire_bound.saturating_sub(DATA_FRAME_OVERHEAD_BYTES);
        let chosen = SNAPSHOT_CHUNK_TARGET_BYTES
            .min(ram_payload)
            .min(wire_payload);
        if chosen < SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES {
            Ok(0)
        } else {
            Ok(chosen)
        }
    }

    fn invalid(why: &str) -> Refusal {
        api::invalid("replica snapshot chunk", why)
    }

    fn take_u8(bytes: &[u8], at: &mut usize) -> Result<u8, Refusal> {
        let b = *bytes
            .get(*at)
            .ok_or_else(|| invalid("truncated snapshot chunk frame"))?;
        *at = at
            .checked_add(1)
            .ok_or_else(|| invalid("snapshot chunk cursor overflow"))?;
        Ok(b)
    }

    fn take_u32(bytes: &[u8], at: &mut usize) -> Result<u32, Refusal> {
        let end = at
            .checked_add(4)
            .ok_or_else(|| invalid("snapshot chunk cursor overflow"))?;
        let raw: [u8; 4] = bytes
            .get(*at..end)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| invalid("truncated snapshot chunk u32"))?;
        *at = end;
        Ok(u32::from_le_bytes(raw))
    }

    fn take_u64(bytes: &[u8], at: &mut usize) -> Result<u64, Refusal> {
        let end = at
            .checked_add(8)
            .ok_or_else(|| invalid("snapshot chunk cursor overflow"))?;
        let raw: [u8; 8] = bytes
            .get(*at..end)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| invalid("truncated snapshot chunk u64"))?;
        *at = end;
        Ok(u64::from_le_bytes(raw))
    }

    fn take_slice<'a>(bytes: &'a [u8], at: &mut usize, len: usize) -> Result<&'a [u8], Refusal> {
        let end = at
            .checked_add(len)
            .ok_or_else(|| invalid("snapshot chunk length overflow"))?;
        let slice = bytes
            .get(*at..end)
            .ok_or_else(|| invalid("truncated snapshot chunk payload"))?;
        *at = end;
        Ok(slice)
    }

    pub(crate) fn encode(frame: &Frame, out: &mut Vec<u8>) -> Result<(), Refusal> {
        out.clear();
        let (from, to, term, stream_id) = frame.routing();
        let kind = match frame {
            Frame::Start { .. } => KIND_START,
            Frame::Data { .. } => KIND_DATA,
            Frame::Ack { .. } => KIND_ACK,
            Frame::Abort { .. } => KIND_ABORT,
        };
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        out.push(kind);
        out.extend_from_slice(&from.to_le_bytes());
        out.extend_from_slice(&to.to_le_bytes());
        out.extend_from_slice(&term.to_le_bytes());
        out.extend_from_slice(&stream_id.to_le_bytes());
        match frame {
            Frame::Start {
                point,
                classic,
                estimated_bytes,
                conf_bytes,
                meta_envelope,
                ..
            } => {
                let conf_len = u32::try_from(conf_bytes.len())
                    .map_err(|_| invalid("conf_bytes exceeds u32"))?;
                let meta_len = u32::try_from(meta_envelope.len())
                    .map_err(|_| invalid("meta_envelope exceeds u32"))?;
                out.extend_from_slice(&point.index.to_le_bytes());
                out.extend_from_slice(&point.term.to_le_bytes());
                out.push(u8::from(classic.is_some()));
                out.extend_from_slice(&classic.unwrap_or(0).to_le_bytes());
                out.extend_from_slice(&estimated_bytes.to_le_bytes());
                out.extend_from_slice(&conf_len.to_le_bytes());
                out.extend_from_slice(conf_bytes);
                out.extend_from_slice(&meta_len.to_le_bytes());
                out.extend_from_slice(meta_envelope);
            }
            Frame::Data {
                seq,
                is_final,
                stream_digest,
                payload,
                ..
            } => {
                let payload_len = u32::try_from(payload.len())
                    .map_err(|_| invalid("chunk payload exceeds u32"))?;
                out.extend_from_slice(&seq.to_le_bytes());
                out.push(u8::from(*is_final));
                out.extend_from_slice(&payload_len.to_le_bytes());
                out.extend_from_slice(stream_digest);
                out.extend_from_slice(payload);
            }
            Frame::Ack {
                acked_seq,
                max_chunk_bytes,
                completed,
                ..
            } => {
                out.extend_from_slice(&acked_seq.to_le_bytes());
                out.extend_from_slice(&max_chunk_bytes.to_le_bytes());
                out.push(u8::from(*completed));
            }
            Frame::Abort { reason, .. } => {
                out.push(*reason as u8);
            }
        }
        let checksum = frame_checksum(out);
        out.extend_from_slice(&checksum);
        Ok(())
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Frame, Refusal> {
        let min_len = COMMON_HEADER_BYTES.saturating_add(CHECKSUM_BYTES);
        if bytes.len() < min_len {
            return Err(invalid("snapshot chunk frame shorter than header"));
        }
        let body_end = bytes
            .len()
            .checked_sub(CHECKSUM_BYTES)
            .ok_or_else(|| invalid("snapshot chunk frame missing checksum"))?;
        let body = bytes
            .get(..body_end)
            .ok_or_else(|| invalid("snapshot chunk body out of bounds"))?;
        let stored_checksum = bytes
            .get(body_end..)
            .ok_or_else(|| invalid("snapshot chunk checksum truncated"))?;
        if frame_checksum(body).as_slice() != stored_checksum {
            return Err(invalid("snapshot chunk checksum mismatch"));
        }
        if body.get(..MAGIC.len()) != Some(MAGIC.as_slice()) {
            return Err(invalid("missing amphora.snap.chunk.v2 magic"));
        }
        let mut at = MAGIC.len();
        let version = take_u8(body, &mut at)?;
        if version != VERSION {
            return Err(invalid("unsupported snapshot chunk wire version"));
        }
        let kind = take_u8(body, &mut at)?;
        let from = take_u64(body, &mut at)?;
        let to = take_u64(body, &mut at)?;
        let term = take_u64(body, &mut at)?;
        let stream_id = take_u64(body, &mut at)?;
        let frame = match kind {
            KIND_START => {
                let point_index = take_u64(body, &mut at)?;
                let point_term = take_u64(body, &mut at)?;
                let classic_flag = take_u8(body, &mut at)?;
                let classic_val = take_u64(body, &mut at)?;
                let classic = match classic_flag {
                    0 => None,
                    1 => Some(classic_val),
                    _ => return Err(invalid("invalid snapshot Start classic flag")),
                };
                let estimated_bytes = take_u64(body, &mut at)?;
                let conf_len = usize::try_from(take_u32(body, &mut at)?)
                    .map_err(|_| invalid("conf length overflow"))?;
                let conf_bytes = take_slice(body, &mut at, conf_len)?.to_vec();
                let meta_len = usize::try_from(take_u32(body, &mut at)?)
                    .map_err(|_| invalid("meta length overflow"))?;
                let meta_envelope = take_slice(body, &mut at, meta_len)?.to_vec();
                Frame::Start {
                    from,
                    to,
                    term,
                    stream_id,
                    point: Point {
                        index: point_index,
                        term: point_term,
                    },
                    classic,
                    estimated_bytes,
                    conf_bytes,
                    meta_envelope,
                }
            }
            KIND_DATA => {
                let seq = take_u64(body, &mut at)?;
                let final_byte = take_u8(body, &mut at)?;
                let is_final = match final_byte {
                    0 => false,
                    1 => true,
                    _ => return Err(invalid("invalid snapshot Data finality flag")),
                };
                let payload_len = usize::try_from(take_u32(body, &mut at)?)
                    .map_err(|_| invalid("chunk payload length overflow"))?;
                let digest_slice = take_slice(body, &mut at, 32)?;
                let mut stream_digest = [0u8; 32];
                stream_digest.copy_from_slice(digest_slice);
                let payload = take_slice(body, &mut at, payload_len)?.to_vec();
                Frame::Data {
                    from,
                    to,
                    term,
                    stream_id,
                    seq,
                    is_final,
                    stream_digest,
                    payload,
                }
            }
            KIND_ACK => {
                let acked_seq = take_u64(body, &mut at)?;
                let max_chunk_bytes = take_u32(body, &mut at)?;
                let completed_byte = take_u8(body, &mut at)?;
                let completed = match completed_byte {
                    0 => false,
                    1 => true,
                    _ => return Err(invalid("invalid snapshot Ack completed flag")),
                };
                Frame::Ack {
                    from,
                    to,
                    term,
                    stream_id,
                    acked_seq,
                    max_chunk_bytes,
                    completed,
                }
            }
            KIND_ABORT => {
                let reason = AbortReason::from_byte(take_u8(body, &mut at)?)
                    .ok_or_else(|| invalid("unknown snapshot Abort reason"))?;
                Frame::Abort {
                    from,
                    to,
                    term,
                    stream_id,
                    reason,
                }
            }
            _ => return Err(invalid("unknown snapshot chunk frame kind")),
        };
        if at != body.len() {
            return Err(invalid("trailing bytes in snapshot chunk frame"));
        }
        Ok(frame)
    }
}
/// Format (postcard varint widths): `u64`/`usize` at most 10 bytes, `u32` at most 5, `u16` at most 3.
const U64_MOST: usize = 10;
const U32_MOST: usize = 5;
const U16_MOST: usize = 3;

/// The most bytes a declared baseline's encoding takes: its source node varint and 32-byte identity.
const BOOTSTRAP_MOST: usize = U64_MOST.saturating_add(32);

/// Worst-case envelope overhead of a `.v2` delta past [`COMMAND_BYTES`]: fixed `.v2` header,
/// optional bootstrap declaration, optional lock `TxnId`, `orig_schema_cookie`, `ops` list length
/// varint, optional `HeaderDelta` (`u16` mask + 6 `u64` words), empty `escrow_specs` length byte,
/// and `read_set: None` tag byte.
pub(crate) const COMMAND_ENVELOPE: usize = DELTA_V2_HEAD_LEN
    .saturating_add(1)
    .saturating_add(BOOTSTRAP_MOST)
    .saturating_add(1)
    .saturating_add(U64_MOST.saturating_mul(3))
    .saturating_add(U32_MOST)
    .saturating_add(U64_MOST)
    .saturating_add(1)
    .saturating_add(U16_MOST)
    .saturating_add(U64_MOST.saturating_mul(6))
    .saturating_add(1)
    .saturating_add(1);

/// Exact worst-case `amphora.snapshot.v2\0` outer metadata envelope wrapping `Storage::write_snapshot`
/// for a group of at most `members`: outer magic (20 B) + 4-byte LE metadata length + `SnapshotMeta`
/// (optional bootstrap declaration + optional `Durability` class + `unproven_floor` flag + optional
/// `closed_micros`).
pub(crate) const fn image_envelope_for(members: usize) -> usize {
    SNAPSHOT_V2_MAGIC
        .len()
        .saturating_add(core::mem::size_of::<u32>())
        .saturating_add(1)
        .saturating_add(BOOTSTRAP_MOST)
        .saturating_add(1)
        .saturating_add(class::durability_bytes(members))
        .saturating_add(1)
        .saturating_add(1)
        .saturating_add(U64_MOST)
}

/// Non-member-scaled `amphora.snapshot.v2\0` outer metadata envelope (used where per-member framing
/// is accounted separately, e.g. `transport::quic` bulk stream bounds and `bootstrap` chunking).
pub(crate) const fn image_envelope(_budget: usize) -> usize {
    image_envelope_for(0)
}

/// What the filesystem holding a machine's database has free for this process, in bytes.
pub(crate) type FreeSpace = Box<dyn FnMut() -> std::io::Result<u64> + Send>;

/// Holds a snapshot at `point` for [`Machine::publish_read_point`]. A refused hold is logged: with
/// none at or before the point, a capture that loses the point to garbage collection gets its
/// typed `40001`.
fn hold_read_point(storage: &VersionedStorage, point: AppliedReadPoint) -> Option<HeldSnapshot> {
    match storage.hold_snapshot_at(point.gen_id, point.mvcc_ts) {
        Ok(held) => held,
        Err(error) => {
            tracing::warn!(
                target: "amphora.replication",
                event = "read_point_unheld",
                %error,
                mvcc_ts = point.mvcc_ts,
            );
            None
        }
    }
}

/// Monotonic nanosecond hybrid-logical clock shared across local groups and propagated over
/// `MUX_PG_REMOTE` so cross-group `REPEATABLE READ` / `SERIALIZABLE` snapshots and committed
/// writes share one strictly ordered timeline (`AC-T1.14.5`).
pub(crate) fn advance_hlc_ns(observed: u64) -> u64 {
    static HLC_NS: AtomicU64 = AtomicU64::new(0);
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
        .max(1);
    let floor = wall.max(observed);
    let mut cur = HLC_NS.load(Ordering::Acquire);
    loop {
        let next = floor.max(cur.saturating_add(1));
        match HLC_NS.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return next,
            Err(actual) => cur = actual,
        }
    }
}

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
    last_data_commit_ts: AtomicU64,
    applied_schema_version: AtomicU64,
    schema_lease_horizon_hlc: AtomicU64,
    schema_prior_lease_horizon_hlc: AtomicU64,
    schema_wait_mu: std::sync::Mutex<()>,
    schema_wait_cv: std::sync::Condvar,
    has_range_fences: AtomicBool,
    range_fences: std::sync::RwLock<BTreeMap<u32, (Option<Span>, TableRangeEpoch)>>,
    has_escrow_fences: AtomicBool,
    escrow_fences: std::sync::RwLock<BTreeMap<(u32, String, String), u64>>,
    max_active_owner_escrow_epoch: AtomicU64,
    pg_intents: PgIntentView,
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
            last_data_commit_ts: AtomicU64::new(0),
            applied_schema_version: AtomicU64::new(0),
            schema_lease_horizon_hlc: AtomicU64::new(0),
            schema_prior_lease_horizon_hlc: AtomicU64::new(0),
            schema_wait_mu: std::sync::Mutex::new(()),
            schema_wait_cv: std::sync::Condvar::new(),
            has_range_fences: AtomicBool::new(false),
            range_fences: std::sync::RwLock::new(BTreeMap::new()),
            has_escrow_fences: AtomicBool::new(false),
            escrow_fences: std::sync::RwLock::new(BTreeMap::new()),
            max_active_owner_escrow_epoch: AtomicU64::new(0),
            pg_intents: PgIntentView::default(),
        }
    }

    /// Publishes this group's durably applied escrow epoch fences (`AC-T1.14.7`).
    pub(crate) fn sync_escrow_fences(&self, applied: &BTreeMap<(u32, String, String), u64>) {
        if applied.is_empty() {
            if self.has_escrow_fences.swap(false, Ordering::AcqRel) {
                let mut guard = self
                    .escrow_fences
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.clear();
            }
            return;
        }
        let mut guard = self
            .escrow_fences
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
        for (k, &v) in applied {
            guard.insert(k.clone(), v);
        }
        self.has_escrow_fences.store(true, Ordering::Release);
    }

    /// Returns this group's durably applied minimum accepted escrow epoch for
    /// `(table_id, pk_key, col_name)` (`0` locks, `0` heap allocs when `!has_escrow_fences`).
    #[must_use]
    pub(crate) fn escrow_fence_epoch(&self, table_id: u32, pk_key: &str, col_name: &str) -> u64 {
        if !self.has_escrow_fences.load(Ordering::Acquire) {
            return 0;
        }
        let guard = self
            .escrow_fences
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .get(&(table_id, pk_key.to_owned(), col_name.to_ascii_lowercase()))
            .copied()
            .unwrap_or(0)
    }

    /// Publishes the maximum active owner-group Doppel escrow epoch (`0` when no owner escrow is
    /// active on this group; `AC-T1.14.7`).
    pub(crate) fn sync_owner_escrows(&self, applied: &BTreeMap<(u32, String, String), u64>) {
        let max_ep = applied.values().copied().max().unwrap_or(0);
        self.max_active_owner_escrow_epoch
            .store(max_ep, Ordering::Release);
    }

    /// Returns the maximum active owner-group Doppel escrow epoch on this group (`0` when none;
    /// single `AtomicU64::load(Acquire)`, `0` locks, `0` heap allocs; `AC-T1.14.7`).
    #[must_use]
    pub(crate) fn max_active_owner_escrow_epoch(&self) -> u64 {
        self.max_active_owner_escrow_epoch.load(Ordering::Acquire)
    }

    /// Publishes this group's applied per-table range ownership spans & epochs for wait-free
    /// stale-reader rejection after `Flip` (`AC-T1.14.6`).
    pub(crate) fn sync_range_fences(&self, applied: &BTreeMap<u32, AppliedRangeFence>) {
        if applied.is_empty() {
            if self.has_range_fences.swap(false, Ordering::AcqRel) {
                let mut guard = self
                    .range_fences
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.clear();
            }
            return;
        }
        let mut guard = self
            .range_fences
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
        for (&table_id, fence) in applied {
            guard.insert(table_id, (fence.span, fence.epoch));
        }
        self.has_range_fences.store(true, Ordering::Release);
    }

    /// Returns this group's durably applied `(span, epoch)` for `table_id`, if any (`AC-T1.14.6`).
    #[must_use]
    pub(crate) fn applied_range_fence(
        &self,
        table_id: u32,
    ) -> Option<(Option<Span>, TableRangeEpoch)> {
        if !self.has_range_fences.load(Ordering::Acquire) {
            return None;
        }
        let guard = self
            .range_fences
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(&table_id).copied()
    }

    /// Checks a read request's cached `route_fences` against this group's durably applied range
    /// ownership (`0` locks, `0` heap allocs when `!has_range_fences`; `AC-T1.14.6`).
    pub(crate) fn check_read_route_fences(&self, fences: &[RouteFence]) -> Result<(), String> {
        if fences.is_empty() || !self.has_range_fences.load(Ordering::Acquire) {
            return Ok(());
        }
        let guard = self
            .range_fences
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for fence in fences {
            match guard.get(&fence.table_id) {
                Some(&(span, epoch)) => {
                    if epoch != fence.epoch || span != Some(fence.span) {
                        return Err(format!(
                            "table {} read route fence ({:?}, {:?}) disagrees with applied ({span:?}, {epoch:?})",
                            fence.table_id, fence.span, fence.epoch
                        ));
                    }
                }
                None => {
                    if fence.epoch != TableRangeEpoch::default() {
                        return Err(format!(
                            "table {} read expects fence ({:?}, {:?}) but group holds no fence",
                            fence.table_id, fence.span, fence.epoch
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Wait-free durably applied F1 schema version on this Raft group (`0` on unsplit / no-F1-DDL
    /// groups; `AC-T1.14.5`).
    #[inline]
    pub(crate) fn schema_version(&self) -> u64 {
        self.applied_schema_version.load(Ordering::Acquire)
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn schema_fence(&self) -> (u64, u64, u64) {
        (
            self.applied_schema_version.load(Ordering::Acquire),
            self.schema_lease_horizon_hlc.load(Ordering::Acquire),
            self.schema_prior_lease_horizon_hlc.load(Ordering::Acquire),
        )
    }

    /// Publishes the durably applied F1 schema fence from Raft apply / reopen and wakes any
    /// event-driven schema barrier waiters (`B11`, `event-driven`).
    #[inline]
    pub(crate) fn set_schema_fence(
        &self,
        version: u64,
        lease_horizon_hlc: u64,
        prior_lease_horizon_hlc: u64,
    ) {
        self.schema_lease_horizon_hlc
            .store(lease_horizon_hlc, Ordering::Release);
        self.schema_prior_lease_horizon_hlc
            .store(prior_lease_horizon_hlc, Ordering::Release);
        let prev = self.applied_schema_version.swap(version, Ordering::AcqRel);
        if version != prev {
            let _guard = self
                .schema_wait_mu
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.schema_wait_cv.notify_all();
        }
    }

    /// Event-driven wait until `applied_schema_version >= min_version` or `until` elapses
    /// (`B11`, `event-driven`, zero polling / zero picked constants).
    pub(crate) fn wait_schema_version(&self, min_version: u64, until: Instant) -> bool {
        if self.applied_schema_version.load(Ordering::Acquire) >= min_version {
            return true;
        }
        let mut guard = self
            .schema_wait_mu
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if self.applied_schema_version.load(Ordering::Acquire) >= min_version {
                return true;
            }
            let Some(rem) = until.checked_duration_since(Instant::now()) else {
                return false;
            };
            if rem.is_zero() {
                return false;
            }
            let (next_guard, wait_res) = self
                .schema_wait_cv
                .wait_timeout(guard, rem)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next_guard;
            if wait_res.timed_out() {
                return self.applied_schema_version.load(Ordering::Acquire) >= min_version;
            }
        }
    }

    /// Wait-free monotonic HLC timestamp of the newest visible data write committed on this group
    /// (`0` if no user write has committed since open, `AC-T1.14.5`).
    #[inline]
    pub(crate) fn last_data_commit_ts(&self) -> u64 {
        self.last_data_commit_ts.load(Ordering::Acquire)
    }

    /// Advances the group's visible data commit HLC watermark monotonically (`0` locks, `0` allocs).
    #[inline]
    pub(crate) fn record_data_commit_ts(&self, ts: u64) {
        self.last_data_commit_ts.fetch_max(ts, Ordering::Release);
    }

    /// Wait-free single atomic check whether this group currently holds any unresolved invisible
    /// cross-group PG write/read intents (`0` locks and `0` allocations when empty, `AC-T1.14.4`).
    #[inline]
    pub(crate) fn has_active_pg_intents(&self) -> bool {
        self.pg_intents.has_active()
    }

    pub(crate) fn pg_anchor_status(&self, txn: PgIntentTxnId) -> Option<PgAnchorStatus> {
        self.pg_intents.anchor_status(txn)
    }

    pub(crate) fn pg_intent_participant_state(
        &self,
        txn: PgIntentTxnId,
    ) -> PgIntentParticipantState {
        self.pg_intents.participant_state(txn)
    }

    pub(crate) fn pg_active_intents(&self) -> Vec<ActivePgIntentSummary> {
        self.pg_intents.active_intents()
    }

    pub(crate) fn sync_pg_intents(
        &self,
        active: &BTreeMap<PgIntentTxnId, StoredPgIntent>,
        anchors: &BTreeMap<PgIntentTxnId, PgAnchorStatus>,
        done: &BTreeMap<PgIntentTxnId, (PgIntentOutcome, u64)>,
        aborted_floors: &BTreeMap<u64, (u64, u64)>,
        committed_floors: &BTreeMap<u64, (u64, u64)>,
    ) {
        self.pg_intents
            .sync(active, anchors, done, aborted_floors, committed_floors);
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

/// A leader's read lease as its owner last published it, before any message naming its commit
/// left (replication.md, "Decision (W16A-2): leases a follower grants"): the end of the lease on the
/// suspend-counting clock (`hyper_rt::machine::clock::shard_clock_ns`), zero for none, and the
/// commit it covers. The owner alone writes it; callers read it lock-free.
#[derive(Debug, Default)]
pub(crate) struct PublishedLease {
    until_ns: AtomicU64,
    commit: AtomicU64,
}

impl PublishedLease {
    /// Publishes the commit first, so a reader that sees this lease sees a commit at least as new.
    pub(crate) fn publish(&self, until_ns: u64, commit: u64) {
        self.commit.store(commit, Ordering::Release);
        self.until_ns.store(until_ns, Ordering::Release);
    }

    /// Whether the lease answers a read at `now_ns` from a point applied through `applied`: it
    /// holds then, and the point has applied the commit it covers.
    pub(crate) fn serves(&self, now_ns: u64, applied: u64) -> bool {
        let until_ns = self.until_ns.load(Ordering::Acquire);
        now_ns < until_ns && applied >= self.commit.load(Ordering::Acquire)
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
                    "replicated op",
                    "EpochSeal is local-only and cannot be serialized into a PG intent",
                ));
            }
        })
    }
}

/// [`WireOp`] over an operation still in hand: the same bytes, its rows never copied.
#[derive(Serialize)]
enum WireOpRef<'a> {
    Put {
        tree: u64,
        #[serde(serialize_with = "wire_bytes::serialize")]
        key: &'a [u8],
        #[serde(serialize_with = "wire_bytes::serialize")]
        value: &'a [u8],
    },
    Remove {
        tree: u64,
        #[serde(serialize_with = "wire_bytes::serialize")]
        key: &'a [u8],
    },
    Made {
        tree: u64,
    },
    Dropped {
        tree: u64,
    },
    Ordered {
        tree: u64,
        #[serde(serialize_with = "wire_bytes::serialize")]
        order: &'a [u8],
    },
    Header([u64; 6]),
    EscrowAdd {
        tree: u64,
        #[serde(serialize_with = "wire_bytes::serialize")]
        key: &'a [u8],
        col_idx: u16,
        delta: i64,
    },
}

impl<'a> TryFrom<&'a Op> for WireOpRef<'a> {
    type Error = Refusal;

    fn try_from(op: &'a Op) -> Result<Self, Self::Error> {
        Ok(match op {
            Op::Put { tree, key, value } => Self::Put {
                tree: *tree,
                key,
                value,
            },
            Op::Remove { tree, key } => Self::Remove { tree: *tree, key },
            Op::Made { tree } => Self::Made { tree: *tree },
            Op::Dropped { tree } => Self::Dropped { tree: *tree },
            Op::Ordered { tree, order } => Self::Ordered { tree: *tree, order },
            Op::Header(meta) => Self::Header(readsets::header_to_words(*meta)),
            Op::EscrowAdd {
                tree,
                key,
                col_idx,
                delta,
            } => Self::EscrowAdd {
                tree: *tree,
                key,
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

/// Canonical `Refusal::Serialization { what, .. }` marker emitted when Raft-apply range fencing
/// rejects a stale or out-of-span write (`AC-T1.14.3`).
pub const STALE_RANGE_WHAT: &str = "stale_range";

/// Constructs the typed Raft-apply `StaleRange` refusal (`AC-T1.14.3`).
#[must_use]
pub fn stale_range_refusal(detail: String) -> Refusal {
    Refusal::Serialization {
        what: STALE_RANGE_WHAT.to_owned(),
        why: detail,
    }
}

/// Returns `true` when `refusal` is a Raft-apply `StaleRange` fence rejection.
#[must_use]
pub fn is_stale_range_refusal(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::Serialization { what, .. } if what == STALE_RANGE_WHAT)
}

/// Canonical `Refusal::Serialization { what, .. }` marker emitted when Raft-apply or remote
/// execution F1 schema fencing rejects a stale or out-of-window schema version (`AC-T1.14.5`).
pub const STALE_SCHEMA_WHAT: &str = "stale_schema";

/// Constructs the typed `StaleSchema` refusal (`AC-T1.14.5`).
#[must_use]
pub fn stale_schema_refusal(detail: String) -> Refusal {
    Refusal::Serialization {
        what: STALE_SCHEMA_WHAT.to_owned(),
        why: detail,
    }
}

/// Returns `true` when `refusal` is a `StaleSchema` fence rejection.
#[must_use]
pub fn is_stale_schema_refusal(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::Serialization { what, .. } if what == STALE_SCHEMA_WHAT)
}

/// Serialization `what` tag when a PG intent stage or ordinary write collides with an active
/// invisible PG intent (`AC-T1.14.4`). `why` carries structured [`PgIntentConflict`] metadata.
pub const PG_INTENT_CONFLICT_WHAT: &str = "pg_intent_conflict";

/// Serialization `what` tag when a late `Stage` targets an already-decided transaction.
pub const PG_INTENT_LATE_WHAT: &str = "pg_intent_late";

/// Serialization `what` tag when `REPEATABLE READ` / `SERIALIZABLE` / OCC validation detects an
/// intervening committed mutation (`40001`).
pub const PG_INTENT_SERIALIZATION_WHAT: &str = "pg_intent_serialization";

/// Serialization `what` tag when an anchor or participant decision conflicts with an existing
/// write-once decision (`safe-to-rerun`).
pub const PG_INTENT_DECISION_MISMATCH_WHAT: &str = "pg_intent_decision_mismatch";

const PG_INTENTS_TABLE: &str = "__amphora_pg_intents";
const PG_INTENT_ANCHORS_TABLE: &str = "__amphora_pg_intent_anchors";
const PG_INTENT_DONE_TABLE: &str = "__amphora_pg_intent_done";
const PG_INTENT_DONE_FLOORS_TABLE: &str = "__amphora_pg_intent_done_floors";
const PG_INTENT_COMMITTED_FLOORS_TABLE: &str = "__amphora_pg_intent_committed_floors";

const CREATE_PG_INTENTS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_pg_intents (\
    id INTEGER PRIMARY KEY, \
    coord INTEGER NOT NULL, \
    epoch INTEGER NOT NULL, \
    seq INTEGER NOT NULL, \
    payload BLOB NOT NULL\
)";
const CREATE_PG_INTENT_ANCHORS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_pg_intent_anchors (\
    id INTEGER PRIMARY KEY, \
    coord INTEGER NOT NULL, \
    epoch INTEGER NOT NULL, \
    seq INTEGER NOT NULL, \
    payload BLOB NOT NULL\
)";
const CREATE_PG_INTENT_DONE_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_pg_intent_done (\
    id INTEGER PRIMARY KEY, \
    coord INTEGER NOT NULL, \
    epoch INTEGER NOT NULL, \
    seq INTEGER NOT NULL, \
    outcome INTEGER NOT NULL, \
    applied_index INTEGER NOT NULL\
)";
const CREATE_PG_INTENT_DONE_FLOORS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_pg_intent_done_floors (\
    coord INTEGER PRIMARY KEY, \
    max_epoch INTEGER NOT NULL, \
    max_seq INTEGER NOT NULL\
)";
const CREATE_PG_INTENT_COMMITTED_FLOORS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_pg_intent_committed_floors (\
    coord INTEGER PRIMARY KEY, \
    max_epoch INTEGER NOT NULL, \
    max_seq INTEGER NOT NULL\
)";

/// Globally unique cross-group PostgreSQL transaction identity (`AC-T1.14.4`).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct PgIntentTxnId {
    pub coordinator: u64,
    pub epoch: u64,
    pub seq: u64,
}

/// Wound-Wait priority ordering: lower `(begin_hlc, txn)` is older and wins (`ACM TODS 1978`).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct PgIntentPriority {
    pub begin_hlc: u64,
    pub txn: PgIntentTxnId,
}

/// Durable anchor transaction status stored on the anchor group (`no-implicit-states`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgAnchorStatus {
    /// Parallel Commits staging record: implicitly committed iff every participant holds its
    /// staged intent (or resolved `Committed`), aborted if recovery proves any participant absent.
    Staging {
        participants: Vec<crate::xgroup::GroupId>,
        commit_ts: u64,
    },
    Committed {
        commit_ts: u64,
    },
    Aborted,
}

/// Durable participant outcome tombstone so late duplicate `Stage` proposals can never resurrect
/// an already-decided transaction (`safe-to-rerun`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgIntentOutcome {
    Committed,
    Aborted,
}

/// Conflict metadata returned when a write or intent collides with an active invisible PG intent,
/// providing exact Wound-Wait and anchor-recovery coordinates (`AC-T1.14.4`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgIntentConflict {
    pub holder_txn: PgIntentTxnId,
    pub anchor_group: crate::xgroup::GroupId,
    pub holder_priority: PgIntentPriority,
    pub tree: u64,
    pub key: Vec<u8>,
}

/// Summary of one active staged invisible PG intent published via [`PublishedReadPoint`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivePgIntentSummary {
    pub txn: PgIntentTxnId,
    pub anchor_group: crate::xgroup::GroupId,
    pub priority: PgIntentPriority,
    pub commit_ts: u64,
    pub written_trees: Vec<u64>,
    pub has_writes: bool,
}

/// Linearizable participant intent status queried during Parallel Commits anchor recovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgIntentParticipantState {
    Staged {
        anchor_group: crate::xgroup::GroupId,
        priority: PgIntentPriority,
        commit_ts: u64,
    },
    Done(PgIntentOutcome),
    Absent,
}

/// Raft-replicated cross-group PG intent or anchor state transition (`no-implicit-states`,
/// `AC-T1.14.4`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgIntentOp {
    /// Atomically validates `route_fences`, active PG intent conflicts, and isolation constraints
    /// against intervening committed writes since `snapshot_index`, then persists `prepared.ops`
    /// durably into `__amphora_pg_intents` WITHOUT mutating visible user tables.
    ///
    /// When `staging_participants` is `Some(participants)`, ALSO persists
    /// `PgAnchorStatus::Staging { participants, commit_ts }` into `__amphora_pg_intent_anchors`
    /// in the same atomic Raft consensus round (`Protocol::Parallel`).
    Stage {
        txn: PgIntentTxnId,
        anchor_group: crate::xgroup::GroupId,
        priority: PgIntentPriority,
        commit_ts: u64,
        staging_participants: Option<Vec<crate::xgroup::GroupId>>,
        validate_reads: bool,
        snapshot_index: u64,
    },
    /// Idempotently re-verifies `route_fences` and applies the stored invisible intent's `ops` to
    /// visible user tables, removes the pending intent row, records a bounded `Committed` done
    /// tombstone, and (when `finalize_anchor`) transitions the anchor record to `Committed`.
    Commit {
        txn: PgIntentTxnId,
        commit_ts: u64,
        finalize_anchor: bool,
    },
    /// Idempotently drops any pending invisible intent for `txn` without mutating visible tables,
    /// records a bounded `Aborted` done tombstone, and (when `finalize_anchor`) transitions the
    /// anchor record to `Aborted` (refusing if already `Committed`).
    Abort {
        txn: PgIntentTxnId,
        finalize_anchor: bool,
    },
    /// Write-once anchor decision transition (`Staging -> Committed`, `Staging -> Aborted`, or
    /// `None -> Aborted`) used by explicit commit finalization and dead-coordinator recovery.
    DecideAnchor {
        txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        commit_ts: u64,
    },
    /// Participant-side recovery prevention (`Prevent`): preserves a live staged intent or
    /// `Committed` done row; otherwise durably writes an `Aborted` done tombstone so late `Stage`
    /// proposals are permanently refused.
    Prevent { txn: PgIntentTxnId },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredPgIntent {
    txn: PgIntentTxnId,
    anchor_group: crate::xgroup::GroupId,
    priority: PgIntentPriority,
    commit_ts: u64,
    validate_reads: bool,
    ops: Vec<WireOp>,
    header_delta: Option<WireHeaderDelta>,
    route_fences: Vec<RouteFence>,
    read_set: Option<readsets::LogicalReadSet>,
    #[serde(default)]
    expected_schema_version: Option<u64>,
}

impl StoredPgIntent {
    fn summary(&self) -> ActivePgIntentSummary {
        let mut trees = BTreeSet::new();
        let mut has_writes = false;
        for op in &self.ops {
            match op {
                WireOp::Put { tree, .. }
                | WireOp::Remove { tree, .. }
                | WireOp::EscrowAdd { tree, .. } => {
                    trees.insert(*tree);
                    has_writes = true;
                }
                WireOp::Made { tree } | WireOp::Dropped { tree } | WireOp::Ordered { tree, .. } => {
                    trees.insert(*tree);
                    has_writes = true;
                }
                WireOp::Header(_) => {}
            }
        }
        ActivePgIntentSummary {
            txn: self.txn,
            anchor_group: self.anchor_group,
            priority: self.priority,
            commit_ts: self.commit_ts,
            written_trees: trees.into_iter().collect(),
            has_writes,
        }
    }

    fn written_keys(&self) -> Vec<(u64, &[u8])> {
        let mut out = Vec::new();
        for op in &self.ops {
            match op {
                WireOp::Put { tree, key, .. }
                | WireOp::Remove { tree, key }
                | WireOp::EscrowAdd { tree, key, .. } => {
                    out.push((*tree, key.as_slice()));
                }
                _ => {}
            }
        }
        out
    }
}

#[derive(Default)]
struct PgIntentViewState {
    active: BTreeMap<PgIntentTxnId, ActivePgIntentSummary>,
    anchors: BTreeMap<PgIntentTxnId, PgAnchorStatus>,
    done: BTreeMap<PgIntentTxnId, PgIntentOutcome>,
    /// Contiguous evicted `Aborted`/`Prevented` prefixes per coordinator (never advances over
    /// `Committed` entries or unseen open-transaction gaps; `W49-5c` B5, S1).
    aborted_floors: BTreeMap<u64, (u64, u64)>,
    /// Contiguous evicted `Committed` prefixes per coordinator (never advances over `Aborted`
    /// entries or unseen gaps; preserves `Done(Committed)` across eviction, `W49-5c` B5).
    committed_floors: BTreeMap<u64, (u64, u64)>,
}

/// True iff `cand` is the immediate contiguous successor of `prior` with zero skipped sequences
/// (either `seq == 1` of a newer epoch or `seq == prior.1 + 1` in the same epoch).
fn is_contiguous_floor_step(prior: (u64, u64), cand: (u64, u64)) -> bool {
    (cand.1 == 1 && cand.0 > prior.0)
        || (cand.0 == prior.0 && prior.1.checked_add(1) == Some(cand.1))
}

/// Resolves an evicted `(epoch, seq)` against a coordinator's ordered `(aborted_floor,
/// committed_floor)` pair (`B6`, `data-structures-first`).
///
/// The two floors represent disjoint contiguous prefixes: when both are non-zero, the strictly
/// smaller floor covers `(0, 0)..=smaller` and the larger floor covers `(smaller, larger]`.
/// Checking the smaller floor first guarantees that a higher-epoch floor of the opposite outcome
/// NEVER flips an already-evicted entry's outcome!
fn evicted_outcome_from_floors(
    aborted_floor: Option<(u64, u64)>,
    committed_floor: Option<(u64, u64)>,
    cand: (u64, u64),
) -> Option<PgIntentOutcome> {
    let a = aborted_floor.unwrap_or((0, 0));
    let c = committed_floor.unwrap_or((0, 0));
    if a > (0, 0) && c > (0, 0) {
        if a <= c {
            if cand <= a {
                return Some(PgIntentOutcome::Aborted);
            }
            if cand <= c {
                return Some(PgIntentOutcome::Committed);
            }
        } else {
            if cand <= c {
                return Some(PgIntentOutcome::Committed);
            }
            if cand <= a {
                return Some(PgIntentOutcome::Aborted);
            }
        }
        return None;
    }
    if a > (0, 0) && cand <= a {
        return Some(PgIntentOutcome::Aborted);
    }
    if c > (0, 0) && cand <= c {
        return Some(PgIntentOutcome::Committed);
    }
    None
}

/// Returns the updated `(next_aborted_floor, next_committed_floor)` iff `(cand, outcome)` can be
/// absorbed contiguously into the two ordered prefix floors without skipping any unseen gap or
/// overwriting any previously evicted outcome (`B6`, `safe-to-rerun`).
fn try_absorb_done_into_floors(
    cur_aborted: (u64, u64),
    cur_committed: (u64, u64),
    cand: (u64, u64),
    outcome: PgIntentOutcome,
) -> Option<((u64, u64), (u64, u64))> {
    let high = cur_aborted.max(cur_committed);
    if !is_contiguous_floor_step(high, cand) {
        return None;
    }
    match outcome {
        PgIntentOutcome::Aborted => {
            if cur_aborted == high || cur_aborted == (0, 0) {
                Some((cand, cur_committed))
            } else {
                None
            }
        }
        PgIntentOutcome::Committed => {
            if cur_committed == high || cur_committed == (0, 0) {
                Some((cur_aborted, cand))
            } else {
                None
            }
        }
    }
}

#[derive(Default)]
struct PgIntentView {
    active_count: AtomicUsize,
    state: RwLock<PgIntentViewState>,
}

impl PgIntentView {
    #[inline]
    fn has_active(&self) -> bool {
        self.active_count.load(Ordering::Acquire) > 0
    }

    fn anchor_status(&self, txn: PgIntentTxnId) -> Option<PgAnchorStatus> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .anchors
            .get(&txn)
            .cloned()
    }

    fn participant_state(&self, txn: PgIntentTxnId) -> PgIntentParticipantState {
        let guard = self.state.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(summary) = guard.active.get(&txn) {
            return PgIntentParticipantState::Staged {
                anchor_group: summary.anchor_group,
                priority: summary.priority,
                commit_ts: summary.commit_ts,
            };
        }
        if let Some(&outcome) = guard.done.get(&txn) {
            return PgIntentParticipantState::Done(outcome);
        }
        if let Some(outcome) = evicted_outcome_from_floors(
            guard.aborted_floors.get(&txn.coordinator).copied(),
            guard.committed_floors.get(&txn.coordinator).copied(),
            (txn.epoch, txn.seq),
        ) {
            return PgIntentParticipantState::Done(outcome);
        }
        PgIntentParticipantState::Absent
    }

    fn active_intents(&self) -> Vec<ActivePgIntentSummary> {
        if !self.has_active() {
            return Vec::new();
        }
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .active
            .values()
            .cloned()
            .collect()
    }

    fn sync(
        &self,
        active: &BTreeMap<PgIntentTxnId, StoredPgIntent>,
        anchors: &BTreeMap<PgIntentTxnId, PgAnchorStatus>,
        done: &BTreeMap<PgIntentTxnId, (PgIntentOutcome, u64)>,
        aborted_floors: &BTreeMap<u64, (u64, u64)>,
        committed_floors: &BTreeMap<u64, (u64, u64)>,
    ) {
        let mut guard = self.state.write().unwrap_or_else(PoisonError::into_inner);
        guard.active.clear();
        for (&txn, stored) in active {
            guard.active.insert(txn, stored.summary());
        }
        guard.anchors = anchors.clone();
        guard.done.clear();
        for (&txn, &(outcome, _)) in done {
            guard.done.insert(txn, outcome);
        }
        guard.aborted_floors = aborted_floors.clone();
        guard.committed_floors = committed_floors.clone();
        self.active_count
            .store(guard.active.len(), Ordering::Release);
    }
}

struct CommittedWriteRecord {
    index: u64,
    keys: Vec<(u64, Vec<u8>)>,
    bytes: usize,
}

fn hex_encode_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        let hi = usize::from(b >> 4);
        let lo = usize::from(b & 0x0f);
        out.push(char::from(HEX.get(hi).copied().unwrap_or(b'0')));
        out.push(char::from(HEX.get(lo).copied().unwrap_or(b'0')));
    }
    out
}

fn hex_decode_bytes(text: &str) -> Option<Vec<u8>> {
    let raw = text.as_bytes();
    if !raw.len().is_multiple_of(2) {
        return None;
    }
    let nibble = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b.saturating_sub(b'0')),
            b'a'..=b'f' => Some(b.saturating_sub(b'a').saturating_add(10)),
            b'A'..=b'F' => Some(b.saturating_sub(b'A').saturating_add(10)),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(raw.len() / 2);
    let mut idx = 0usize;
    while idx < raw.len() {
        let hi = nibble(*raw.get(idx)?)?;
        let lo = nibble(*raw.get(idx.checked_add(1)?)?)?;
        out.push((hi << 4) | lo);
        idx = idx.checked_add(2)?;
    }
    Some(out)
}

/// Encodes a [`PgIntentConflict`] inside a typed [`Refusal::Serialization`] without widening
/// `amphora-api` (`AC-T1.14.4`).
#[must_use]
pub fn encode_pg_intent_conflict(conflict: &PgIntentConflict) -> Refusal {
    let key_hex = hex_encode_bytes(&conflict.key);
    Refusal::Serialization {
        what: PG_INTENT_CONFLICT_WHAT.to_owned(),
        why: format!(
            "{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            conflict.holder_txn.coordinator,
            conflict.holder_txn.epoch,
            conflict.holder_txn.seq,
            conflict.anchor_group,
            conflict.holder_priority.begin_hlc,
            conflict.holder_priority.txn.coordinator,
            conflict.holder_priority.txn.epoch,
            conflict.holder_priority.txn.seq,
            conflict.tree,
            key_hex,
        ),
    }
}

/// Decodes a [`PgIntentConflict`] from a [`Refusal`] emitted by Raft apply.
#[must_use]
pub fn decode_pg_intent_conflict(refusal: &Refusal) -> Option<PgIntentConflict> {
    let Refusal::Serialization { what, why } = refusal else {
        return None;
    };
    if what != PG_INTENT_CONFLICT_WHAT {
        return None;
    }
    let mut parts = why.split(':');
    let holder_txn = PgIntentTxnId {
        coordinator: parts.next()?.parse().ok()?,
        epoch: parts.next()?.parse().ok()?,
        seq: parts.next()?.parse().ok()?,
    };
    let anchor_group: crate::xgroup::GroupId = parts.next()?.parse().ok()?;
    let holder_priority = PgIntentPriority {
        begin_hlc: parts.next()?.parse().ok()?,
        txn: PgIntentTxnId {
            coordinator: parts.next()?.parse().ok()?,
            epoch: parts.next()?.parse().ok()?,
            seq: parts.next()?.parse().ok()?,
        },
    };
    let tree: u64 = parts.next()?.parse().ok()?;
    let key = hex_decode_bytes(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    Some(PgIntentConflict {
        holder_txn,
        anchor_group,
        holder_priority,
        tree,
        key,
    })
}

/// Returns `true` when `refusal` indicates a late PG intent proposal for an already-decided txn.
#[must_use]
pub fn is_pg_intent_late_refusal(refusal: &Refusal) -> bool {
    matches!(refusal, Refusal::Serialization { what, .. } if what == PG_INTENT_LATE_WHAT)
}

/// Returns `true` when `refusal` is a cross-group isolation (`40001`) serialization failure.
#[must_use]
pub fn is_pg_intent_serialization_refusal(refusal: &Refusal) -> bool {
    matches!(
        refusal,
        Refusal::Serialization { what, .. }
            if what == PG_INTENT_SERIALIZATION_WHAT || what == PG_INTENT_CONFLICT_WHAT
    )
}

fn pg_intent_late_refusal(txn: PgIntentTxnId, outcome: PgIntentOutcome) -> Refusal {
    Refusal::Serialization {
        what: PG_INTENT_LATE_WHAT.to_owned(),
        why: format!("transaction {txn:?} already decided ({outcome:?})"),
    }
}

fn pg_intent_serialization_refusal(why: String) -> Refusal {
    Refusal::Serialization {
        what: PG_INTENT_SERIALIZATION_WHAT.to_owned(),
        why,
    }
}

fn pg_intent_decision_mismatch_refusal(why: String) -> Refusal {
    Refusal::Serialization {
        what: PG_INTENT_DECISION_MISMATCH_WHAT.to_owned(),
        why,
    }
}

/// Trailing extension tag byte (`0x00`, disjoint from non-empty `Vec<Step>` varint length >= 1)
/// marking optional `route_fences` / `set_range_fences` on `amphora.delta.v2\0`.
const RANGE_EXT_TAG: u8 = 0x00;

/// Durable range-fencing metadata table stored lazily inside a fenced group's `Versioned` DB.
const RANGE_FENCES_TABLE: &str = "__amphora_range_fences";

/// Durable F1 schema-fence metadata table stored lazily inside a schema-fenced group's `Versioned` DB.
const SCHEMA_FENCE_TABLE: &str = "__amphora_schema_fence";

/// Durable Doppel local-escrow epoch fence table stored lazily on fenced holder/owner groups
/// (`AC-T1.14.7`, `safe-to-rerun`).
const ESCROW_FENCES_TABLE: &str = "__amphora_escrow_fences";

const CREATE_ESCROW_FENCES_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_escrow_fences (\
    escrow_key TEXT PRIMARY KEY, \
    table_id INTEGER NOT NULL, \
    pk_key TEXT NOT NULL, \
    col_name TEXT NOT NULL, \
    min_epoch TEXT NOT NULL\
)";

const CREATE_OWNER_ESCROWS_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_owner_escrows (\
    escrow_key TEXT PRIMARY KEY, \
    table_id INTEGER NOT NULL, \
    pk_key TEXT NOT NULL, \
    col_name TEXT NOT NULL, \
    epoch TEXT NOT NULL\
)";

const CREATE_SCHEMA_FENCE_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_schema_fence (\
    singleton INTEGER PRIMARY KEY, \
    schema_version TEXT NOT NULL, \
    lease_horizon_hlc TEXT NOT NULL, \
    prior_lease_horizon_hlc TEXT NOT NULL\
)";

const CREATE_RANGE_FENCES_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS __amphora_range_fences (\
    table_id INTEGER PRIMARY KEY, \
    has_span INTEGER NOT NULL, \
    span_lo TEXT NOT NULL, \
    span_hi TEXT NOT NULL, \
    version TEXT NOT NULL, \
    conf_version TEXT NOT NULL, \
    key_map BLOB, \
    has_fenced INTEGER NOT NULL DEFAULT 0, \
    fenced_lo TEXT NOT NULL DEFAULT '0', \
    fenced_hi TEXT NOT NULL DEFAULT '0', \
    has_incoming INTEGER NOT NULL DEFAULT 0, \
    incoming_lo TEXT NOT NULL DEFAULT '0', \
    incoming_hi TEXT NOT NULL DEFAULT '0'\
)";

/// Per-table range route fence carried on replicated PostgreSQL write proposals (`AC-T1.14.3`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteFence {
    pub table_id: u32,
    pub span: Span,
    pub epoch: TableRangeEpoch,
}

/// Durable replicated barrier op applied inside a target data group's Raft log on every
/// ownership, first-split, subsequent-split, move, merge, or same-span `conf_version`/placement
/// transition (`AC-T1.14.3`, `AC-T1.14.6`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeFenceOp {
    SetRangeFence {
        table_id: u32,
        span: Option<Span>,
        epoch: TableRangeEpoch,
        #[serde(default)]
        key_map: Option<KeyMap>,
    },
    /// Durable F1 online schema fence installed atomically inside each range group's Raft log
    /// (`AC-T1.14.5`).
    SetSchemaFence {
        schema_version: u64,
        lease_horizon_hlc: u64,
        prior_lease_horizon_hlc: u64,
    },
    /// Durably fences or unfences a migrating sub-span on `G_src` during `Cutover` without
    /// disrupting writes to the non-migrating half or sibling tables (`AC-T1.14.6`).
    SetSubSpanFence {
        table_id: u32,
        fenced_span: Option<Span>,
        #[serde(default)]
        key_map: Option<KeyMap>,
    },
    /// Durably records `Holding::receive` / `discard` incoming span on `G_dst` (`AC-T1.14.6`).
    SetIncomingSpan {
        table_id: u32,
        incoming_span: Option<Span>,
        #[serde(default)]
        key_map: Option<KeyMap>,
    },
    /// Removes `table_id`'s applied range fence when a table merges completely back to unsplit
    /// home (`AC-T1.14.6`).
    ClearRangeFence { table_id: u32 },
    /// Authorizes internal reshard copy-import into `incoming_span` or post-flip garbage sweep
    /// strictly inside `allowed_span` (`Holding::garbage` invariant; `AC-T1.14.6`).
    ReshardMaintenance { table_id: u32, allowed_span: Span },
    /// Durably advances this group's minimum accepted Doppel escrow epoch for
    /// `(table_id, pk_key, col_name)` inside its Raft log (`AC-T1.14.7`, append-only).
    SetEscrowFence {
        table_id: u32,
        pk_key: String,
        col_name: String,
        min_epoch: u64,
    },
    /// Apply-time guard validating that `(table_id, pk_key, col_name)` has NOT been fenced past
    /// `epoch` (`applied_min_epoch <= epoch`, `AC-T1.14.7`, append-only).
    CheckEscrowFence {
        table_id: u32,
        pk_key: String,
        col_name: String,
        epoch: u64,
    },
    /// Records (`active = true`) or clears (`active = false`) an active Doppel escrow grant on its
    /// `owner_group` atomically with `EscrowInstallPart` / `EscrowFoldOnOwner` so stale reads or
    /// direct writes arriving before Group 1 catalog catch-up are rejected with `StaleRange`
    /// (`AC-T1.14.7`, append-only).
    SetOwnerEscrow {
        table_id: u32,
        pk_key: String,
        col_name: String,
        epoch: u64,
        active: bool,
    },
}

/// Durably applied F1 schema fence state inside [`Machine`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppliedSchemaFence {
    pub schema_version: u64,
    pub lease_horizon_hlc: u64,
    pub prior_lease_horizon_hlc: u64,
}

/// Durably applied range ownership state for one table inside [`Machine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppliedRangeFence {
    pub table_id: u32,
    pub span: Option<Span>,
    pub epoch: TableRangeEpoch,
    pub key_map: Option<KeyMap>,
    pub fenced_span: Option<Span>,
    pub incoming_span: Option<Span>,
}

#[derive(Clone, Debug)]
struct FencedTreeInfo {
    table_id: u32,
    is_primary_table: bool,
    rowid_alias_col: Option<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct WireRangeExtension {
    #[serde(default)]
    route_fences: Vec<RouteFence>,
    #[serde(default)]
    set_range_fences: Vec<RangeFenceOp>,
    #[serde(default)]
    pg_intent: Option<PgIntentOp>,
    #[serde(default)]
    expected_schema_version: Option<u64>,
}

#[derive(Serialize)]
struct WireRangeExtensionRef<'a> {
    route_fences: &'a [RouteFence],
    set_range_fences: &'a [RangeFenceOp],
    pg_intent: Option<&'a PgIntentOp>,
    expected_schema_version: Option<u64>,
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

/// [`WireDeltaBody`] over a delta still in hand: the same bytes.
#[derive(Serialize)]
struct WireDeltaBodyRef<'a> {
    baseline: Option<&'a api::replication::Bootstrap>,
    lock: Option<crate::xgroup::TxnId>,
    orig_schema_cookie: u32,
    ops: &'a [WireOpRef<'a>],
    header_delta: Option<WireHeaderDelta>,
    escrow_specs: &'a [readsets::WireEscrowSpec],
    read_set: Option<&'a readsets::LogicalReadSet>,
}

/// Pre-install snapshot envelope metadata verified fail-closed BEFORE `Storage::install_snapshot`
/// mutates any generation on disk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SnapshotMeta {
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

/// Optional trailing baseline state stored inside `gen-N/__amphora_replica` so a power cut between
/// `Storage::install_snapshot`'s atomic `CURRENT` swap and the SQL metadata flush reconciles both
/// `declaration` and `baseline_complete` deterministically on reopen (`safe-to-rerun`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReplicaMarkerBaseline {
    declaration: Option<api::replication::Bootstrap>,
    baseline_complete: bool,
}

struct RecoveredReplicaMarker {
    point: Point,
    configuration: ConfState,
    closed_micros: Option<u64>,
    declaration: Option<api::replication::Bootstrap>,
    baseline_complete: bool,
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
    /// The steps after the first of a READ COMMITTED transaction whose statements read snapshots of
    /// their own: none for any other.
    pub(crate) later: Vec<readsets::Step>,
    /// Per-table route fences validated at Raft apply (empty `Vec` on unsplit DBs: 0 heap allocs).
    pub(crate) route_fences: Vec<RouteFence>,
    /// Durable `SetRangeFence` barriers applied atomically inside the target group's Raft log.
    pub(crate) set_range_fences: Vec<RangeFenceOp>,
    /// Optional durable invisible PG intent or anchor state transition (`None` on unsplit and
    /// single-group DBs: 0 extra wire bytes and 0 heap allocations, `AC-T1.14.4`).
    pub(crate) pg_intent: Option<Box<PgIntentOp>>,
    /// Optional F1 schema version expected on the target group at Raft apply (`None` on unsplit /
    /// `schema_version == 0` DBs: 0 extra wire bytes and 0 heap allocations, `AC-T1.14.5`).
    pub(crate) expected_schema_version: Option<u64>,
    /// Frozen budget-charged `VersionedOverlay` chainable under the next write in a `C4` batch.
    overlay: Option<Arc<VersionedOverlay>>,
}

/// What the statements of one snapshot wrote in a PostgreSQL transaction, and what its commit is
/// checked for since that snapshot.
#[derive(Debug)]
pub(crate) struct Written {
    /// The log index the snapshot covers.
    pub(crate) base_index: u64,
    pub(crate) ops: Vec<Op>,
    pub(crate) read_set: readsets::LogicalReadSet,
    pub(crate) escrow_specs: Vec<EscrowSpec>,
}

/// The state a session is prepared at (`Machine::session_base`).
#[derive(Clone)]
pub(crate) struct SessionBase {
    point: Point,
    pub(crate) baseline: Option<api::replication::Bootstrap>,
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
        later: Vec::new(),
        route_fences: Vec::new(),
        set_range_fences: Vec::new(),
        pg_intent: None,
        expected_schema_version: None,
        overlay: Some(resolved.overlay),
    };
    Ok((prepared, answer))
}

/// What the steps of a transaction of several snapshots wrote, folded into one delta that applies as
/// the steps one after another do ([`Prepared::from_resolved_pg`]). A row has one whole write at most,
/// or an add to each of some columns.
#[derive(Default)]
struct Folded {
    /// The first step's operations, then every later step's adds to rows the transaction wrote no
    /// other way: an add reads no snapshot, so it is checked as the first step's. None where a later
    /// write of the whole row took an add's place.
    first: Vec<Option<Op>>,
    /// The later steps' other operations, one step after another.
    later: Vec<Option<Op>>,
    /// Where each row is written.
    written: std::collections::HashMap<(u64, Vec<u8>), Vec<Place>>,
    /// `(tree, key, col_idx)` targets where a second add folded into an earlier write/add, so
    /// neither step's individual bounds describe the combined delta.
    folded_cols: std::collections::HashSet<(u64, Vec<u8>, u16)>,
}

#[derive(Clone, Copy)]
enum Place {
    First(usize),
    Later(usize),
}

impl Folded {
    /// Folds in one operation of the `first` step or of a later one. A row written again keeps its
    /// first writer's place, so no commit since that writer's snapshot may have changed it, and
    /// takes its last value.
    fn push(&mut self, op: Op, first: bool) -> Result<(), Refusal> {
        let row = match &op {
            Op::Put { tree, key, .. }
            | Op::Remove { tree, key }
            | Op::EscrowAdd { tree, key, .. } => (*tree, key.clone()),
            _ => {
                let place = self.room(first);
                self.set(place, Some(op));
                return Ok(());
            }
        };
        let mut places = self.written.remove(&row).unwrap_or_default();
        if let Op::EscrowAdd { col_idx, delta, .. } = op {
            for place in &places {
                let held = match place {
                    Place::First(i) => self.first.get_mut(*i),
                    Place::Later(i) => self.later.get_mut(*i),
                };
                if let Some(held) = held.and_then(Option::as_mut)
                    && add(held, col_idx, delta)?
                {
                    self.folded_cols.insert((row.0, row.1.clone(), col_idx));
                    self.written.insert(row, places);
                    return Ok(());
                }
            }
            let place = self.room(true);
            self.set(place, Some(op));
            places.push(place);
        } else {
            for spent in places.drain(1.min(places.len())..) {
                self.set(spent, None);
            }
            if places.is_empty() {
                places.push(self.room(first));
            }
            for place in &places {
                self.set(*place, Some(op.clone()));
            }
        }
        self.written.insert(row, places);
        Ok(())
    }

    fn room(&mut self, first: bool) -> Place {
        let (ops, place): (_, fn(usize) -> Place) = if first {
            (&mut self.first, Place::First)
        } else {
            (&mut self.later, Place::Later)
        };
        ops.push(None);
        place(ops.len().saturating_sub(1))
    }

    fn set(&mut self, place: Place, op: Option<Op>) {
        let held = match place {
            Place::First(i) => self.first.get_mut(i),
            Place::Later(i) => self.later.get_mut(i),
        };
        if let Some(held) = held {
            *held = op;
        }
    }
}

/// Adds `delta` to column `col_idx` in what the transaction already wrote of the row: its record, or
/// its add to the same column. False where that is an add to another column, which stands beside it.
fn add(held: &mut Op, col_idx: u16, delta: i64) -> Result<bool, Refusal> {
    let past = || {
        api::invalid(
            "replicated transaction",
            "a commutative update the row the transaction wrote has no room for",
        )
    };
    match held {
        Op::Put { key, value, .. } if !overflow::continues(key, value) => {
            *value = patch_record_int_column(value, col_idx, |v| {
                v.checked_add(delta)
                    .ok_or(amphora_engine::LimboError::IntegerOverflow)
            })
            .map_err(|_| past())?;
            Ok(true)
        }
        Op::EscrowAdd {
            col_idx: col,
            delta: sum,
            ..
        } => {
            if *col != col_idx {
                return Ok(false);
            }
            *sum = sum.checked_add(delta).ok_or_else(past)?;
            Ok(true)
        }
        _ => Err(past()),
    }
}

impl Prepared {
    /// Constructs a proposable [`Prepared`] delta from the last speculative capture of a PostgreSQL
    /// 19 transaction (`Connection::finish_speculative`), its commit checked for `read_set`, and
    /// what its statements wrote under the snapshots before that one, `earlier`, the first of them
    /// taken at committed Raft `base` ([`Folded`]). An add keeps its bounds to be checked past
    /// another's add only where it is its row's one write: one folded into another or into a record
    /// is refused past any write of the row, as a plain write is.
    pub(crate) fn from_resolved_pg(
        base: Point,
        orig_schema_cookie: u32,
        earlier: Vec<Written>,
        last: (u64, ResolvedCommit, readsets::LogicalReadSet),
    ) -> Result<Self, Refusal> {
        let (last_index, resolved, last_reads) = last;
        let mut steps = earlier;
        steps.push(Written {
            base_index: last_index,
            ops: resolved.ops,
            read_set: last_reads,
            escrow_specs: resolved.escrow_specs,
        });
        let mut later = Vec::new();
        let mut steps = steps.into_iter();
        let first = steps.next().ok_or_else(|| {
            api::invalid("replicated transaction", "a transaction with no snapshot")
        })?;
        let read_set = Some(first.read_set);
        let (ops, escrow_specs) = if steps.len() == 0 {
            (first.ops, first.escrow_specs)
        } else {
            let mut folded = Folded::default();
            let mut all_specs = first.escrow_specs;
            for op in first.ops {
                folded.push(op, true)?;
            }
            for step in steps {
                let before = folded.later.len();
                all_specs.extend(step.escrow_specs);
                for op in step.ops {
                    folded.push(op, false)?;
                }
                later.push(readsets::Step {
                    base_index: step.base_index,
                    ops: u64::try_from(folded.later.len().saturating_sub(before))
                        .map_err(unavailable)?,
                    read_set: step.read_set,
                });
            }
            let first_ops: Vec<Op> = folded.first.into_iter().flatten().collect();
            let mut kept_specs = Vec::with_capacity(all_specs.len());
            for spec in all_specs {
                if !folded
                    .folded_cols
                    .contains(&(spec.tree, spec.key.clone(), spec.col_idx))
                    && first_ops.contains(&spec.into_redo_op())
                {
                    kept_specs.push(spec);
                }
            }
            let mut ops = first_ops;
            ops.extend(folded.later.into_iter().flatten());
            (ops, kept_specs)
        };
        Ok(Self {
            base_index: base.index,
            base_term: base.term,
            baseline: None,
            lock: None,
            orig_schema_cookie,
            ops,
            header_delta: resolved.header_delta,
            escrow_specs,
            read_set,
            later,
            route_fences: Vec::new(),
            set_range_fences: Vec::new(),
            pg_intent: None,
            expected_schema_version: None,
            overlay: Some(resolved.overlay),
        })
    }

    /// Attaches deduplicated per-table [`RouteFence`]s to this prepared write proposal
    /// (`AC-T1.14.3`).
    #[must_use]
    pub(crate) fn with_route_fences(mut self, route_fences: Vec<RouteFence>) -> Self {
        self.route_fences = route_fences;
        self
    }

    /// Attaches an expected F1 schema version fence verified at Raft apply (`AC-T1.14.5`).
    #[must_use]
    pub fn with_expected_schema_version(mut self, expected_schema_version: Option<u64>) -> Self {
        self.expected_schema_version = expected_schema_version;
        self
    }

    /// Attaches durable [`RangeFenceOp`] barriers (`SetRangeFence` / `SetSchemaFence`) to commit
    /// atomically alongside this prepared proposal's `ops` (`AC-T1.14.5`).
    #[must_use]
    pub(crate) fn with_set_range_fences(mut self, set_range_fences: Vec<RangeFenceOp>) -> Self {
        self.set_range_fences = set_range_fences;
        self
    }

    /// Wraps this prepared speculative write as a durable invisible cross-group PG intent
    /// (`PgIntentOp::Stage`) so Raft apply persists `ops` inside `__amphora_pg_intents` WITHOUT
    /// mutating visible user tables until `PgIntentOp::Commit` (`AC-T1.14.4`).
    #[must_use]
    pub fn with_pg_intent(mut self, op: PgIntentOp) -> Self {
        self.pg_intent = Some(Box::new(op));
        self
    }

    /// Clones this prepared delta with `op` attached (dropping any speculative overlay chain) so a
    /// participant can retry `PgIntentOp::Stage` cleanly after resolving an `IntentConflict`.
    #[must_use]
    pub(crate) fn clone_with_pg_intent(&self, op: PgIntentOp) -> Self {
        Self {
            base_index: self.base_index,
            base_term: self.base_term,
            baseline: self.baseline.clone(),
            lock: self.lock,
            orig_schema_cookie: self.orig_schema_cookie,
            ops: self.ops.clone(),
            header_delta: self.header_delta,
            escrow_specs: self.escrow_specs.clone(),
            read_set: self.read_set.clone(),
            later: self.later.clone(),
            route_fences: self.route_fences.clone(),
            set_range_fences: self.set_range_fences.clone(),
            pg_intent: Some(Box::new(op)),
            expected_schema_version: self.expected_schema_version,
            overlay: None,
        }
    }

    /// Builds a durable replicated cross-group PG intent control proposal (`Commit`, `Abort`,
    /// `DecideAnchor`, `Prevent`, or read-only `Stage`) ordered inside the target group's Raft
    /// log (`AC-T1.14.4`).
    #[must_use]
    pub fn pg_intent_control(base: Point, op: PgIntentOp) -> Self {
        Self {
            base_index: base.index,
            base_term: base.term,
            baseline: None,
            lock: None,
            orig_schema_cookie: 0,
            ops: Vec::new(),
            header_delta: None,
            escrow_specs: Vec::new(),
            read_set: None,
            later: Vec::new(),
            route_fences: Vec::new(),
            set_range_fences: Vec::new(),
            pg_intent: Some(Box::new(op)),
            expected_schema_version: None,
            overlay: None,
        }
    }

    /// Builds a durable replicated `SetRangeFence` barrier proposal ordered inside the target
    /// group's Raft log (`AC-T1.14.3`).
    #[must_use]
    pub fn set_range_fence(base: Point, fences: Vec<RangeFenceOp>) -> Self {
        Self {
            base_index: base.index,
            base_term: base.term,
            baseline: None,
            lock: None,
            orig_schema_cookie: 0,
            ops: Vec::new(),
            header_delta: None,
            escrow_specs: Vec::new(),
            read_set: Some(readsets::LogicalReadSet::default()),
            later: Vec::new(),
            route_fences: Vec::new(),
            set_range_fences: fences,
            pg_intent: None,
            expected_schema_version: None,
            overlay: None,
        }
    }

    /// Builds a durable replicated `SetSchemaFence` barrier proposal ordered inside the target
    /// group's Raft log (`AC-T1.14.5`).
    #[must_use]
    pub fn set_schema_fence(
        base: Point,
        schema_version: u64,
        lease_horizon_hlc: u64,
        prior_lease_horizon_hlc: u64,
    ) -> Self {
        Self::set_range_fence(
            base,
            vec![RangeFenceOp::SetSchemaFence {
                schema_version,
                lease_horizon_hlc,
                prior_lease_horizon_hlc,
            }],
        )
    }

    /// Builds a durable replicated atomic schema-mutation (`sqlite_schema` + optional row rewrites)
    /// bundled with `SetRangeFence`/`SetSchemaFence` barriers under strict `base_index` +
    /// `orig_schema_cookie` validation (`AC-T1.14.5`).
    #[must_use]
    pub(crate) fn schema_ops_with_fence(
        base: Point,
        orig_schema_cookie: u32,
        ops: Vec<Op>,
        fences: Vec<RangeFenceOp>,
    ) -> Self {
        Self {
            base_index: base.index,
            base_term: base.term,
            baseline: None,
            lock: None,
            orig_schema_cookie,
            ops,
            header_delta: None,
            escrow_specs: Vec::new(),
            read_set: None,
            later: Vec::new(),
            route_fences: Vec::new(),
            set_range_fences: fences,
            pg_intent: None,
            expected_schema_version: None,
            overlay: None,
        }
    }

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
            later: Vec::new(),
            route_fences: Vec::new(),
            set_range_fences: Vec::new(),
            pg_intent: None,
            expected_schema_version: None,
            overlay: None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ops.is_empty()
            && self.header_delta.is_none()
            && self.lock.is_none()
            && self.set_range_fences.is_empty()
            && self.pg_intent.is_none()
    }

    /// Frozen budget-charged `VersionedOverlay` produced by this write's speculative capture,
    /// chainable directly as the parent of the next write in a `C4` batch.
    pub(crate) fn overlay(&self) -> Option<Arc<VersionedOverlay>> {
        self.overlay.as_ref().map(Arc::clone)
    }

    /// Returns `true` when `set_range_fences` carries at least one state-changing barrier op
    /// (excluding apply-time `CheckEscrowFence` guards and OCC-validated `SetOwnerEscrow` markers).
    #[must_use]
    pub(crate) fn has_barrier_fence_op(&self) -> bool {
        self.set_range_fences.iter().any(|op| {
            !matches!(
                op,
                RangeFenceOp::CheckEscrowFence { .. } | RangeFenceOp::SetOwnerEscrow { .. }
            )
        })
    }

    /// Returns `true` when `set_range_fences` carries a `SetOwnerEscrow` marker update (`AC-T1.14.7`).
    #[must_use]
    pub(crate) fn has_owner_escrow_op(&self) -> bool {
        self.set_range_fences
            .iter()
            .any(|op| matches!(op, RangeFenceOp::SetOwnerEscrow { .. }))
    }

    /// Whether a leader's batch ends after this write: DDL / schema cookie changes, range fence
    /// transitions, owner-escrow activation/fold transitions, cross-group PG intent operations, or
    /// cross-group lock stamps.
    pub(crate) fn ends_batch(&self) -> bool {
        if self.lock.is_some()
            || self.has_barrier_fence_op()
            || self.has_owner_escrow_op()
            || self.pg_intent.is_some()
        {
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
    /// drops `read_set` cleanly so the exact base fence decides it. The later steps of a
    /// transaction that has them follow the body, so every other delta is the body alone.
    pub fn encode(&self) -> Result<Vec<u8>, Refusal> {
        Ok(self.encode_after(Vec::new())?.0)
    }

    /// [`Prepared::encode`] behind `head`, and whether the read set is in it.
    fn encode_after(&self, head: Vec<u8>) -> Result<(Vec<u8>, bool), Refusal> {
        #[cfg(test)]
        CODED.with(|coded| coded.set((coded.get().0.saturating_add(1), coded.get().1)));
        let bound = COMMAND_BYTES.saturating_add(COMMAND_ENVELOPE);
        let before = head.len();
        let ops: Vec<WireOpRef<'_>> = self
            .ops
            .iter()
            .map(WireOpRef::try_from)
            .collect::<Result<_, _>>()?;
        let escrow_specs: Vec<readsets::WireEscrowSpec> = self
            .escrow_specs
            .iter()
            .map(readsets::WireEscrowSpec::try_from)
            .collect::<Result<_, _>>()?;
        let encode_body = |read_set: Option<&readsets::LogicalReadSet>,
                           mut bytes: Vec<u8>|
         -> Result<Vec<u8>, Refusal> {
            bytes.truncate(before);
            bytes.extend_from_slice(DELTA_V2_MAGIC);
            bytes.extend_from_slice(&self.base_index.to_le_bytes());
            bytes.extend_from_slice(&self.base_term.to_le_bytes());
            let body = WireDeltaBodyRef {
                baseline: self.baseline.as_ref(),
                lock: self.lock,
                orig_schema_cookie: self.orig_schema_cookie,
                ops: &ops,
                header_delta: self.header_delta.map(WireHeaderDelta::from),
                escrow_specs: &escrow_specs,
                read_set,
            };
            let mut bytes = postcard::to_extend(&body, bytes).map_err(unavailable)?;
            if read_set.is_some() && !self.later.is_empty() {
                bytes = postcard::to_extend(&self.later, bytes).map_err(unavailable)?;
            }
            if !self.route_fences.is_empty()
                || !self.set_range_fences.is_empty()
                || self.pg_intent.is_some()
                || self.expected_schema_version.is_some()
            {
                bytes.push(RANGE_EXT_TAG);
                let ext = WireRangeExtensionRef {
                    route_fences: &self.route_fences,
                    set_range_fences: &self.set_range_fences,
                    pg_intent: self.pg_intent.as_deref(),
                    expected_schema_version: self.expected_schema_version,
                };
                bytes = postcard::to_extend(&ext, bytes).map_err(unavailable)?;
            }
            Ok(bytes)
        };

        let mut bytes = encode_body(self.read_set.as_ref(), head)?;
        let mut reads = self.read_set.is_some();
        if reads && bytes.len().saturating_sub(before) > bound {
            bytes = encode_body(None, bytes)?;
            reads = false;
        }
        api::bound(
            "replicated command",
            bytes.len().saturating_sub(before),
            bound,
        )?;
        Ok((bytes, reads))
    }

    /// Exact minimum encoded byte length of a non-empty `.v2` delta at `base`, derived from the
    /// postcard wire format of `WireDeltaBody`:
    /// - `DELTA_V2_HEAD_LEN` (16 B magic + 8 B `base_index` + 8 B `base_term`)
    /// - `baseline`: `1` B tag (`None`) or `1 + varint(source_node) + source_id.len()` (`Some`)
    /// - `lock`: `1` B (`None`)
    /// - `orig_schema_cookie`: `1` B (min `u32` varint)
    /// - `ops`: `1` B length (`1`) + `2` B smallest `WireOp` (`Made { tree: 1 }`: 1 B tag + 1 B varint)
    /// - `header_delta`: `1` B (`None`)
    /// - `escrow_specs`: `1` B length (`0`)
    /// - `read_set`: `1` B (`None`)
    pub(crate) fn min_encoded_len(base: &SessionBase) -> usize {
        const MIN_NON_EMPTY_OP_BYTES: usize = 1usize.saturating_add(1);
        const FIXED_MIN_BODY_BYTES: usize = 1usize // lock: None
            .saturating_add(1) // orig_schema_cookie: min varint
            .saturating_add(1) // ops: vec len 1
            .saturating_add(MIN_NON_EMPTY_OP_BYTES)
            .saturating_add(1) // header_delta: None
            .saturating_add(1) // escrow_specs: vec len 0
            .saturating_add(1); // read_set: None
        let baseline = base.baseline.as_ref().map_or(1, |d| {
            1usize
                .saturating_add(varint_bytes(
                    usize::try_from(d.source_node).unwrap_or(usize::MAX),
                ))
                .saturating_add(d.source_id.len())
        });
        DELTA_V2_HEAD_LEN
            .saturating_add(baseline)
            .saturating_add(FIXED_MIN_BODY_BYTES)
    }

    /// Decodes an `amphora.delta.v2\0` payload, strictly refusing `.v1` and untagged payloads
    /// fail-closed before mutation.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Refusal> {
        #[cfg(test)]
        CODED.with(|coded| coded.set((coded.get().0, coded.get().1.saturating_add(1))));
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
        let (body, mut trailing): (WireDeltaBody, &[u8]) = postcard::take_from_bytes(body_bytes)
            .map_err(|e| api::invalid("replicated command", &e.to_string()))?;
        let later = if trailing.is_empty() || trailing.first() == Some(&RANGE_EXT_TAG) {
            Vec::new()
        } else {
            let (later, rem): (Vec<readsets::Step>, &[u8]) = postcard::take_from_bytes(trailing)
                .map_err(|e| api::invalid("replicated command", &e.to_string()))?;
            let counted = later
                .iter()
                .try_fold(0u64, |ops, step| ops.checked_add(step.ops));
            let held = u64::try_from(body.ops.len()).map_err(unavailable)?;
            if counted.is_none_or(|ops| ops > held) {
                return Err(api::invalid(
                    "replicated command",
                    "the steps count more operations than the delta holds",
                ));
            }
            if later.is_empty() || body.read_set.is_none() {
                return Err(api::invalid(
                    "replicated command",
                    "trailing bytes after amphora.delta.v2 payload",
                ));
            }
            trailing = rem;
            later
        };
        let (route_fences, set_range_fences, pg_intent, expected_schema_version) =
            if trailing.is_empty() {
                (Vec::new(), Vec::new(), None, None)
            } else if let Some(ext_bytes) = trailing.strip_prefix(&[RANGE_EXT_TAG]) {
                let (ext, rem): (WireRangeExtension, &[u8]) = postcard::take_from_bytes(ext_bytes)
                    .map_err(|e| api::invalid("replicated command", &e.to_string()))?;
                if !rem.is_empty()
                    || (ext.route_fences.is_empty()
                        && ext.set_range_fences.is_empty()
                        && ext.pg_intent.is_none()
                        && ext.expected_schema_version.is_none())
                {
                    return Err(api::invalid(
                        "replicated command",
                        "trailing bytes after amphora.delta.v2 range extension",
                    ));
                }
                (
                    ext.route_fences,
                    ext.set_range_fences,
                    ext.pg_intent.map(Box::new),
                    ext.expected_schema_version,
                )
            } else {
                return Err(api::invalid(
                    "replicated command",
                    "trailing bytes after amphora.delta.v2 payload",
                ));
            };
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
            later,
            route_fences,
            set_range_fences,
            pg_intent,
            expected_schema_version,
            overlay: None,
        })
    }
}

#[cfg(test)]
thread_local! {
    /// The deltas this thread encoded and decoded.
    pub(crate) static CODED: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// A PostgreSQL write as its session made it (replication.md, "Decision (W46B)"): its log entry, and
/// what that entry says. The owner checks the one and logs the other, so nothing but
/// [`Sealed::place`] changes either once they are made together.
pub(crate) struct Sealed {
    /// Stamped with time 0: the entry's time and its base have fixed places.
    entry: Vec<u8>,
    write: readsets::Write,
    baseline: Option<api::replication::Bootstrap>,
}

impl Sealed {
    /// `prepared`, written over the image `baseline` names, if its group took one. What only its
    /// session needed of it, its overlay above all, ends here.
    pub(crate) fn seal(
        mut prepared: Prepared,
        baseline: Option<api::replication::Bootstrap>,
    ) -> Result<Self, Refusal> {
        prepared.baseline = baseline;
        let (entry, reads) = prepared.encode_after(closed::stamp(0, &[]))?;
        // The entry leaves out a read set past its bound, and the steps with it.
        if !reads {
            prepared.read_set = None;
            prepared.later.clear();
        }
        let baseline = prepared.baseline.take();
        let base_at = closed::STAMP_BYTES.saturating_add(DELTA_V2_MAGIC.len());
        let write = readsets::Write::of(prepared, base_at).ok_or_else(|| {
            api::invalid(
                "replicated command",
                "the steps count more operations than the delta holds",
            )
        })?;
        Ok(Self {
            entry,
            write,
            baseline,
        })
    }

    pub(crate) fn write(&self) -> &readsets::Write {
        &self.write
    }

    pub(crate) fn baseline(&self) -> Option<&api::replication::Bootstrap> {
        self.baseline.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn entry(&self) -> &[u8] {
        &self.entry
    }

    /// Its entry's bytes, its stamp among them.
    pub(crate) fn entry_bytes(&self) -> usize {
        self.entry.len()
    }

    /// The bytes it holds in memory.
    pub(crate) fn held_bytes(&self) -> usize {
        self.entry
            .capacity()
            .saturating_add(self.write.held_bytes())
    }

    /// The entry as its session sealed it, for the member that leads to place.
    pub(crate) fn into_entry(self) -> Vec<u8> {
        self.entry
    }

    /// The entry as its leader proposes it, at time `now`, and what it writes there. `onto` is the
    /// log's entry right before it, for a write checked past every entry since its own base; one
    /// that failed its check keeps its base, where its apply refuses it and it writes nothing.
    pub(crate) fn place(
        mut self,
        now: u64,
        onto: Option<Point>,
    ) -> Result<(Vec<u8>, readsets::Wrote), Refusal> {
        closed::restamp(now, &mut self.entry)?;
        let Some(onto) = onto else {
            return Ok((self.entry, readsets::Wrote::Empty));
        };
        self.write
            .move_to(&mut self.entry, onto)
            .ok_or_else(|| api::invalid("sealed write", "the entry ends before its base"))?;
        Ok((self.entry, readsets::Wrote::from(self.write)))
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
    if decode_pg_oid_floor(inner).is_some() {
        return Ok(Ok(()));
    }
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

/// Cached root tree IDs for the three single-row (`id = 1`) replica bookkeeping tables updated on
/// every ordinary apply (`__amphora_replica`, `__amphora_closed`, `__amphora_pitr_state`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MetaRoots {
    replica: u64,
    closed: u64,
    pitr_state: u64,
}

/// Owned exclusively by one hyper-durable Replica. Runs 100% on `Versioned` storage.
pub struct Machine {
    db: Db,
    storage: Arc<VersionedStorage>,
    dialect: MachineDialect,
    /// Monotonic catalog/leader invalidation epoch observed wait-free by PG sessions.
    catalog_epoch: Arc<AtomicU64>,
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
    /// A snapshot at or before the published point, so garbage collection never passes a point a
    /// capture may still pin ([`Machine::publish_read_point`]).
    published_pin: Option<HeldSnapshot>,
    /// The replicated class (`Durability::Replicated`).
    replicated: bool,
    /// This member's ID.
    node: u64,
    configuration: ConfState,
    /// Cached wire encoding of `configuration` so ordinary applies skip re-encoding it.
    conf_encoded: Vec<u8>,
    /// Cached root tree IDs for direct metadata `Op::Put` on ordinary applies.
    meta_roots: Option<MetaRoots>,
    /// Cached root tree IDs of the bookkeeping tables ([`Machine::internal_trees`]).
    internal_trees: Vec<u64>,
    /// Cached root tree IDs of the application floor's tables.
    floor_trees: Vec<u64>,
    /// Cached root tree IDs of the PostgreSQL multi-database catalog (`__amphora_pg_databases`).
    pg_databases_trees: Vec<u64>,
    /// Durably applied per-table range ownership fences (`AC-T1.14.3`; empty on unsplit DBs for
    /// a single `is_empty()` fast-path check with zero heap allocations).
    applied_fences: BTreeMap<u32, AppliedRangeFence>,
    /// Durably applied F1 online schema fence (`schema_version == 0` on unsplit / no-F1-DDL DBs;
    /// single integer check on hot path, `AC-T1.14.5`).
    applied_schema_fence: AppliedSchemaFence,
    /// Durably applied Doppel local-escrow minimum accepted epoch per `(table_id, pk_key, col_name)`
    /// (`AC-T1.14.7`; empty = `0` heap allocs on non-escrow DBs).
    applied_escrow_fences: BTreeMap<(u32, String, String), u64>,
    /// Active owner-group Doppel escrow grants `(table_id, pk_key, col_name) -> epoch` persisted
    /// atomically with `EscrowInstallPart` / cleared with `EscrowFoldOnOwner` (`AC-T1.14.7`).
    applied_owner_escrows: BTreeMap<(u32, String, String), u64>,
    /// Cached engine `tree_id -> FencedTreeInfo` lookup populated only when `applied_fences` is
    /// non-empty (`AC-T1.14.3`).
    fenced_trees: BTreeMap<u64, FencedTreeInfo>,
    /// Durable invisible cross-group PG intents (`AC-T1.14.4`; empty on unsplit / single-group DBs).
    active_pg_intents: BTreeMap<PgIntentTxnId, StoredPgIntent>,
    /// Durable anchor decisions/staging records on this group (`AC-T1.14.4`).
    pg_intent_anchors: BTreeMap<PgIntentTxnId, PgAnchorStatus>,
    /// Bounded resolved participant tombstones (`(outcome, applied_index)`, `safe-to-rerun`).
    pg_intent_done: BTreeMap<PgIntentTxnId, (PgIntentOutcome, u64)>,
    /// Contiguous per-coordinator evicted `Aborted`/`Prevented` floor (`coord -> (epoch, seq)`).
    pg_intent_done_floors: BTreeMap<u64, (u64, u64)>,
    /// Contiguous per-coordinator evicted `Committed` floor (`coord -> (epoch, seq)`).
    pg_intent_committed_floors: BTreeMap<u64, (u64, u64)>,
    /// Bounded ring of recent committed write-sets (capped at `COMMAND_BYTES`) for cross-group
    /// `READ COMMITTED` lost-update prevention, `REPEATABLE READ`, and `SERIALIZABLE` (`40001`).
    recent_committed_writes: VecDeque<CommittedWriteRecord>,
    recent_committed_bytes: usize,
    recent_committed_floor: u64,
    /// [`Machine::changes`].
    changes: u64,
    /// The times this machine's own connection was asked SQL.
    #[cfg(test)]
    pub(crate) asked: u64,
    baseline: bootstrap::Baseline,
    /// The group's closed time at the last entry applied (`None` before first stamped entry).
    time: Option<u64>,
    /// Durable replicated PITR state and committed `PitrClose` history (`§1.5`).
    pitr_state: closed::PitrState,
    pitr_history: Vec<PitrClose>,
    /// Raft term of `pitr_state.last_data_index` and highest applied data index from any strictly
    /// earlier term, so post-election crash-gap disambiguation checks only entries from `< term`.
    last_data_term: u64,
    prev_term_data_index: u64,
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
    image_disk: u64,
    armed_install: Option<ArmedStagedInstall>,
    last_installed_meta: Option<RestoredSnapshotMeta>,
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

impl Drop for Machine {
    fn drop(&mut self) {
        self.cancel_armed_install();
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

/// Catalog and replication metadata validated on a staged `gen-<N+1>/` before swapping `CURRENT`.
pub(crate) struct ValidatedSnapshot {
    class: Option<api::replication::Durability>,
    bound: Option<usize>,
    time: Option<u64>,
    pitr_state: closed::PitrState,
    pitr_history: Vec<PitrClose>,
}

/// One chunk emitted by the leader's bounded background `SnapshotWriter` exporter.
pub(crate) struct ExportChunk {
    pub(crate) bytes: Vec<u8>,
    pub(crate) is_final: bool,
}

/// RAII guard pinning a `Versioned` MVCC snapshot on a specific generation until export finishes or
/// cancels, guaranteeing zero leaked snapshot pins across every exit path.
struct PinnedSnapshot {
    generation: Arc<VersionedGeneration>,
    snap: Option<VersionedSnapshot>,
}

impl Drop for PinnedSnapshot {
    fn drop(&mut self) {
        if let Some(snap) = self.snap.take() {
            self.generation.db.close_snapshot(snap);
        }
    }
}

struct ChunkPipeWriter {
    tx: mpsc::SyncSender<Result<ExportChunk, String>>,
    chunk_size: Arc<AtomicUsize>,
    cancel: Arc<AtomicBool>,
    wake: Arc<dyn Fn() + Send + Sync>,
    buf: Vec<u8>,
}

impl ChunkPipeWriter {
    fn target_chunk_bytes(&self) -> usize {
        self.chunk_size.load(Ordering::Acquire).clamp(
            SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES,
            SNAPSHOT_CHUNK_TARGET_BYTES,
        )
    }

    fn emit(&mut self, bytes: Vec<u8>, is_final: bool) -> std::io::Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "snapshot export cancelled",
            ));
        }
        self.tx
            .send(Ok(ExportChunk { bytes, is_final }))
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::BrokenPipe, "snapshot export closed")
            })?;
        (self.wake)();
        Ok(())
    }

    fn finish(mut self) -> std::io::Result<()> {
        loop {
            if self.cancel.load(Ordering::Acquire) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "snapshot export cancelled",
                ));
            }
            let target = self.target_chunk_bytes();
            if self.buf.len() > target {
                let remainder = self.buf.split_off(target);
                let full = std::mem::replace(&mut self.buf, remainder);
                self.emit(full, false)?;
            } else {
                let tail = std::mem::take(&mut self.buf);
                return self.emit(tail, true);
            }
        }
    }
}

impl std::io::Write for ChunkPipeWriter {
    fn write(&mut self, mut data: &[u8]) -> std::io::Result<usize> {
        let total = data.len();
        while !data.is_empty() {
            if self.cancel.load(Ordering::Acquire) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "snapshot export cancelled",
                ));
            }
            let target = self.target_chunk_bytes();
            if self.buf.len() >= target {
                let remainder = self.buf.split_off(target);
                let full = std::mem::replace(&mut self.buf, remainder);
                self.emit(full, false)?;
                continue;
            }
            let room = target.saturating_sub(self.buf.len());
            let take = data.len().min(room);
            let head = data.get(..take).unwrap_or(&[]);
            self.buf.extend_from_slice(head);
            data = data.get(take..).unwrap_or(&[]);
            if self.buf.len() >= target {
                let remainder = self.buf.split_off(target);
                let full = std::mem::replace(&mut self.buf, remainder);
                self.emit(full, false)?;
            }
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Active bounded `O(page_size)` leader snapshot exporter streaming directly from a pinned MVCC
/// `Versioned` snapshot. Chunk production starts only once `StartAck` supplies the negotiated
/// `max_chunk_bytes` via [`Self::start`]. Dropping immediately cancels the worker, releases the
/// MVCC pin, and joins the exporter thread.
pub(crate) struct SnapshotExport {
    pub(crate) point: Point,
    pub(crate) configuration: ConfState,
    pub(crate) estimated_bytes: u64,
    pub(crate) meta_envelope: Vec<u8>,
    chunk_size: Arc<AtomicUsize>,
    cancel: Arc<AtomicBool>,
    start_tx: Option<mpsc::SyncSender<usize>>,
    rx: Option<mpsc::Receiver<Result<ExportChunk, String>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl SnapshotExport {
    pub(crate) fn start(&mut self, negotiated_bytes: usize) {
        let clamped = negotiated_bytes.clamp(
            SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES,
            SNAPSHOT_CHUNK_TARGET_BYTES,
        );
        self.chunk_size.store(clamped, Ordering::Release);
        if let Some(tx) = self.start_tx.take() {
            let _ = tx.try_send(clamped);
        }
    }

    pub(crate) fn set_chunk_size(&self, bytes: usize) {
        self.chunk_size.store(
            bytes.clamp(
                SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES,
                SNAPSHOT_CHUNK_TARGET_BYTES,
            ),
            Ordering::Release,
        );
    }

    pub(crate) fn try_next(&self) -> Result<Result<ExportChunk, String>, mpsc::TryRecvError> {
        match &self.rx {
            Some(rx) => rx.try_recv(),
            None => Err(mpsc::TryRecvError::Disconnected),
        }
    }
}

impl Drop for SnapshotExport {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Release);
        let _ = self.start_tx.take();
        let _ = self.rx.take();
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

/// Maximum queued [`InstallEvent`]s under strict 1-in-flight stop-and-wait:
/// at most 1 chunk `Consumed` plus 1 terminal (`StagedReady` or `Failed`).
const INSTALL_EVENT_SLOTS: usize = 2;

enum PipeItem {
    Chunk {
        seq: u64,
        bytes: Vec<u8>,
        is_final: bool,
        _charge: crate::memory::Charge,
    },
    Abort(&'static str),
}

struct ChunkPipeReader {
    rx: mpsc::Receiver<PipeItem>,
    events: mpsc::SyncSender<InstallEvent>,
    wake: Arc<dyn Fn() + Send + Sync>,
    current: Option<(u64, Vec<u8>, usize, bool, crate::memory::Charge)>,
    eof: bool,
}

impl std::io::Read for ChunkPipeReader {
    fn read(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some((seq, bytes, offset, is_final, charge)) = self.current.take() {
                let remaining = bytes.get(offset..).unwrap_or(&[]);
                if remaining.is_empty() {
                    drop(bytes);
                    drop(charge);
                    if is_final {
                        self.eof = true;
                    }
                    let _ = self.events.send(InstallEvent::Consumed(seq));
                    (self.wake)();
                    continue;
                }
                let take = remaining.len().min(dst.len());
                if let (Some(out), Some(src)) = (dst.get_mut(..take), remaining.get(..take)) {
                    out.copy_from_slice(src);
                }
                let next_offset = offset.saturating_add(take);
                if next_offset >= bytes.len() {
                    drop(bytes);
                    drop(charge);
                    if is_final {
                        self.eof = true;
                    }
                    let _ = self.events.send(InstallEvent::Consumed(seq));
                    (self.wake)();
                } else {
                    self.current = Some((seq, bytes, next_offset, is_final, charge));
                }
                return Ok(take);
            }
            if self.eof {
                return Ok(0);
            }
            match self.rx.recv() {
                Ok(PipeItem::Chunk {
                    seq,
                    bytes,
                    is_final,
                    _charge,
                }) => {
                    if bytes.is_empty() {
                        drop(_charge);
                        if is_final {
                            self.eof = true;
                        }
                        let _ = self.events.send(InstallEvent::Consumed(seq));
                        (self.wake)();
                        if self.eof {
                            return Ok(0);
                        }
                    } else {
                        self.current = Some((seq, bytes, 0, is_final, _charge));
                    }
                }
                Ok(PipeItem::Abort(why)) => {
                    return Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, why));
                }
                Err(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "snapshot stream sender disconnected",
                    ));
                }
            }
        }
    }
}

/// Progress event sent from the follower's streaming installer worker back to the owner actor.
pub(crate) enum InstallEvent {
    Consumed(u64),
    StagedReady(ValidatedSnapshot),
    Failed(String),
}

/// Active follower streaming install feeding chunks directly into `Storage::install_snapshot_validated`
/// (`1x` write amp, `O(page_size)` RAM) and holding `CURRENT` unswapped at `commit_gate` until Raft
/// accepts the snapshot metadata. Dropping aborts cleanly and deletes `gen-<N+1>/`.
pub(crate) struct StagedInstall {
    point: Point,
    configuration: ConfState,
    pipe_tx: Option<mpsc::SyncSender<PipeItem>>,
    events_rx: Option<mpsc::Receiver<InstallEvent>>,
    commit_gate: Option<mpsc::SyncSender<bool>>,
    done_rx: Option<mpsc::Receiver<Result<(u64, RestoredSnapshotMeta), Fatal>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl StagedInstall {
    pub(crate) fn push_chunk(
        &mut self,
        seq: u64,
        bytes: Vec<u8>,
        is_final: bool,
        charge: crate::memory::Charge,
    ) -> Result<(), &'static str> {
        let send_res = {
            let Some(tx) = &self.pipe_tx else {
                return Err("snapshot pipe closed");
            };
            tx.try_send(PipeItem::Chunk {
                seq,
                bytes,
                is_final,
                _charge: charge,
            })
        };
        match send_res {
            Ok(()) => {
                if is_final {
                    let _ = self.pipe_tx.take();
                }
                Ok(())
            }
            Err(mpsc::TrySendError::Full(_)) => Err("snapshot installer pipe full"),
            Err(mpsc::TrySendError::Disconnected(_)) => Err("snapshot installer stopped"),
        }
    }

    pub(crate) fn poll_event(&self) -> Result<InstallEvent, mpsc::TryRecvError> {
        match &self.events_rx {
            Some(rx) => rx.try_recv(),
            None => Err(mpsc::TryRecvError::Disconnected),
        }
    }

    pub(crate) fn into_armed(
        mut self,
        validated: ValidatedSnapshot,
        installed_bytes: u64,
        stream: crate::memory::Stream,
    ) -> Result<ArmedStagedInstall, Fatal> {
        let commit_gate = self
            .commit_gate
            .take()
            .ok_or(Fatal("staged snapshot missing commit gate"))?;
        let done_rx = self
            .done_rx
            .take()
            .ok_or(Fatal("staged snapshot missing completion receiver"))?;
        let thread = self.thread.take();
        let point = self.point;
        let configuration = std::mem::take(&mut self.configuration);
        self.pipe_tx = None;
        self.events_rx = None;
        Ok(ArmedStagedInstall {
            point,
            configuration,
            validated: Some(validated),
            installed_bytes,
            commit_gate: Some(commit_gate),
            done_rx: Some(done_rx),
            thread,
            _stream: stream,
        })
    }
}

impl Drop for StagedInstall {
    fn drop(&mut self) {
        if let Some(tx) = self.pipe_tx.take() {
            let _ = tx.try_send(PipeItem::Abort("snapshot install cancelled"));
        }
        // Drop receivers before joining so the worker can never block sending into a full channel.
        let _ = self.events_rx.take();
        let _ = self.done_rx.take();
        if let Some(gate) = self.commit_gate.take() {
            let _ = gate.try_send(false);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

/// Verified `gen-<N+1>/` snapshot armed on [`Machine`] waiting for `hyper-durable` `Replica::write_ready`
/// to call [`StateMachine::install_streamed`] right before writing WAL `Write { start }` (I8).
/// Dropping aborts `commit_gate`, removes `gen-<N+1>/`, and refunds its `Use::Images` stream.
pub(crate) struct ArmedStagedInstall {
    point: Point,
    configuration: ConfState,
    validated: Option<ValidatedSnapshot>,
    installed_bytes: u64,
    commit_gate: Option<mpsc::SyncSender<bool>>,
    done_rx: Option<mpsc::Receiver<Result<(u64, RestoredSnapshotMeta), Fatal>>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _stream: crate::memory::Stream,
}

impl Drop for ArmedStagedInstall {
    fn drop(&mut self) {
        let _ = self.done_rx.take();
        if let Some(gate) = self.commit_gate.take() {
            let _ = gate.try_send(false);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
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

std::thread_local! {
    /// What [`failed`] was last given on this thread. A [`Fatal`] carries a fixed text only, and the
    /// replica's owner, whose thread runs its machine, names the cause as it fences.
    static FAILURE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// The cause behind this thread's last [`Fatal`], taken.
pub(crate) fn failure() -> Option<String> {
    FAILURE.take()
}

fn failed(e: impl std::fmt::Display) -> Fatal {
    FAILURE.set(Some(e.to_string()));
    tracing::error!(target: "amphora.replication", event = "machine_failed", error = %e, "replica must reopen from durable state");
    Fatal("Amphora state machine failed; see amphora.replication event")
}

fn text(n: u64) -> Value {
    Value::from_text(n.to_string())
}

fn encode_conf_state(configuration: &ConfState) -> Vec<u8> {
    let mut bytes = Vec::new();
    configuration.encode(&mut bytes);
    bytes
}

fn load_meta_roots(db: &Db) -> Option<MetaRoots> {
    Some(MetaRoots {
        replica: u64::from(db.root_page("__amphora_replica").ok()?),
        closed: u64::from(db.root_page("__amphora_closed").ok()?),
        pitr_state: u64::from(db.root_page("__amphora_pitr_state").ok()?),
    })
}

/// Root tree IDs of the replica's bookkeeping tables.
fn load_internal_trees(db: &Db) -> Vec<u64> {
    load_trees(
        db,
        &[
            "__amphora_replica",
            "__amphora_closed",
            "__amphora_pitr",
            "__amphora_pitr_state",
            "__amphora_class",
            "__amphora_member_bound",
            RANGE_FENCES_TABLE,
            SCHEMA_FENCE_TABLE,
            PG_INTENTS_TABLE,
            PG_INTENT_ANCHORS_TABLE,
            PG_INTENT_DONE_TABLE,
            PG_INTENT_DONE_FLOORS_TABLE,
            PG_INTENT_COMMITTED_FLOORS_TABLE,
        ],
    )
}

fn u64_to_sql_i64(v: u64) -> Value {
    Value::from_i64(i64::from_le_bytes(v.to_le_bytes()))
}

fn u64_from_sql_row(row: &amphora_engine::Row, idx: usize) -> anyhow::Result<u64> {
    Ok(u64::from_le_bytes(row.get::<i64>(idx)?.to_le_bytes()))
}

fn pg_intent_done_cap() -> usize {
    let entry_size = std::mem::size_of::<(PgIntentTxnId, PgIntentOutcome, u64)>().max(1);
    SNAPSHOT_CHUNK_TARGET_BYTES
        .checked_div(entry_size)
        .unwrap_or(1)
        .max(1)
}

fn table_exists(db: &Db, name: &str) -> anyhow::Result<bool> {
    let mut exists = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
        [Value::from_text(name.to_owned())],
        |_| {
            exists = true;
            Ok(false)
        },
    )?;
    Ok(exists)
}

struct LoadedPgIntentState {
    active: BTreeMap<PgIntentTxnId, StoredPgIntent>,
    anchors: BTreeMap<PgIntentTxnId, PgAnchorStatus>,
    done: BTreeMap<PgIntentTxnId, (PgIntentOutcome, u64)>,
    done_floors: BTreeMap<u64, (u64, u64)>,
    committed_floors: BTreeMap<u64, (u64, u64)>,
}

fn load_pg_intent_state(db: &Db) -> anyhow::Result<LoadedPgIntentState> {
    let mut active = BTreeMap::new();
    let mut anchors = BTreeMap::new();
    let mut done = BTreeMap::new();
    let mut done_floors = BTreeMap::new();
    let mut committed_floors = BTreeMap::new();
    if table_exists(db, PG_INTENTS_TABLE)? {
        db.query(
            "SELECT coord, epoch, seq, payload FROM __amphora_pg_intents",
            [],
            |row| {
                let txn = PgIntentTxnId {
                    coordinator: u64_from_sql_row(row, 0)?,
                    epoch: u64_from_sql_row(row, 1)?,
                    seq: u64_from_sql_row(row, 2)?,
                };
                let Value::Blob(bytes) = row.get::<&Value>(3)? else {
                    anyhow::bail!("corrupt pg_intents payload column");
                };
                let stored: StoredPgIntent = postcard::from_bytes(bytes)
                    .map_err(|e| anyhow::anyhow!("decoding pg_intent: {e}"))?;
                active.insert(txn, stored);
                Ok(true)
            },
        )?;
    }
    if table_exists(db, PG_INTENT_ANCHORS_TABLE)? {
        db.query(
            "SELECT coord, epoch, seq, payload FROM __amphora_pg_intent_anchors",
            [],
            |row| {
                let txn = PgIntentTxnId {
                    coordinator: u64_from_sql_row(row, 0)?,
                    epoch: u64_from_sql_row(row, 1)?,
                    seq: u64_from_sql_row(row, 2)?,
                };
                let Value::Blob(bytes) = row.get::<&Value>(3)? else {
                    anyhow::bail!("corrupt pg_intent_anchors payload column");
                };
                let status: PgAnchorStatus = postcard::from_bytes(bytes)
                    .map_err(|e| anyhow::anyhow!("decoding pg_intent_anchor: {e}"))?;
                anchors.insert(txn, status);
                Ok(true)
            },
        )?;
    }
    if table_exists(db, PG_INTENT_DONE_TABLE)? {
        db.query(
            "SELECT coord, epoch, seq, outcome, applied_index FROM __amphora_pg_intent_done",
            [],
            |row| {
                let txn = PgIntentTxnId {
                    coordinator: u64_from_sql_row(row, 0)?,
                    epoch: u64_from_sql_row(row, 1)?,
                    seq: u64_from_sql_row(row, 2)?,
                };
                let outcome = match row.get::<i64>(3)? {
                    1 => PgIntentOutcome::Committed,
                    2 => PgIntentOutcome::Aborted,
                    other => anyhow::bail!("invalid pg_intent_done outcome {other}"),
                };
                let applied_index = u64_from_sql_row(row, 4)?;
                done.insert(txn, (outcome, applied_index));
                Ok(true)
            },
        )?;
    }
    if table_exists(db, PG_INTENT_DONE_FLOORS_TABLE)? {
        db.query(
            "SELECT coord, max_epoch, max_seq FROM __amphora_pg_intent_done_floors",
            [],
            |row| {
                let coord = u64_from_sql_row(row, 0)?;
                let max_epoch = u64_from_sql_row(row, 1)?;
                let max_seq = u64_from_sql_row(row, 2)?;
                done_floors.insert(coord, (max_epoch, max_seq));
                Ok(true)
            },
        )?;
    }
    if table_exists(db, PG_INTENT_COMMITTED_FLOORS_TABLE)? {
        db.query(
            "SELECT coord, max_epoch, max_seq FROM __amphora_pg_intent_committed_floors",
            [],
            |row| {
                let coord = u64_from_sql_row(row, 0)?;
                let max_epoch = u64_from_sql_row(row, 1)?;
                let max_seq = u64_from_sql_row(row, 2)?;
                committed_floors.insert(coord, (max_epoch, max_seq));
                Ok(true)
            },
        )?;
    }
    Ok(LoadedPgIntentState {
        active,
        anchors,
        done,
        done_floors,
        committed_floors,
    })
}

struct DoneEvictionPlan {
    evict_done: Vec<PgIntentTxnId>,
    aborted_floor_updates: Vec<(u64, u64, u64)>,
    committed_floor_updates: Vec<(u64, u64, u64)>,
}

enum PgIntentPersistPlan {
    Stage {
        stored: Box<StoredPgIntent>,
        anchor: Option<PgAnchorStatus>,
    },
    Resolve {
        txn: PgIntentTxnId,
        outcome: PgIntentOutcome,
        applied_index: u64,
        anchor: Option<PgAnchorStatus>,
        eviction: DoneEvictionPlan,
    },
    AnchorOnly {
        txn: PgIntentTxnId,
        anchor: PgAnchorStatus,
    },
    PreventAbort {
        txn: PgIntentTxnId,
        applied_index: u64,
        eviction: DoneEvictionPlan,
    },
}

fn persist_pg_intent_plan(db: &Db, plan: &PgIntentPersistPlan) -> anyhow::Result<()> {
    db.exec(CREATE_PG_INTENTS_TABLE_SQL)?;
    db.exec(CREATE_PG_INTENT_ANCHORS_TABLE_SQL)?;
    db.exec(CREATE_PG_INTENT_DONE_TABLE_SQL)?;
    db.exec(CREATE_PG_INTENT_DONE_FLOORS_TABLE_SQL)?;
    db.exec(CREATE_PG_INTENT_COMMITTED_FLOORS_TABLE_SQL)?;
    let write_anchor = |txn: PgIntentTxnId, status: &PgAnchorStatus| -> anyhow::Result<()> {
        let bytes = postcard::to_allocvec(status)
            .map_err(|e| anyhow::anyhow!("encoding pg_intent_anchor: {e}"))?;
        db.query(
            "DELETE FROM __amphora_pg_intent_anchors WHERE coord = ?1 AND epoch = ?2 AND seq = ?3",
            [
                u64_to_sql_i64(txn.coordinator),
                u64_to_sql_i64(txn.epoch),
                u64_to_sql_i64(txn.seq),
            ],
            |_| Ok(false),
        )?;
        db.query(
            "INSERT INTO __amphora_pg_intent_anchors (coord, epoch, seq, payload) \
             VALUES (?1, ?2, ?3, ?4)",
            [
                u64_to_sql_i64(txn.coordinator),
                u64_to_sql_i64(txn.epoch),
                u64_to_sql_i64(txn.seq),
                Value::from_blob(bytes),
            ],
            |_| Ok(false),
        )
    };
    let write_done = |txn: PgIntentTxnId,
                      outcome: PgIntentOutcome,
                      applied_index: u64,
                      eviction: &DoneEvictionPlan|
     -> anyhow::Result<()> {
        let code = match outcome {
            PgIntentOutcome::Committed => 1i64,
            PgIntentOutcome::Aborted => 2i64,
        };
        db.query(
            "DELETE FROM __amphora_pg_intent_done WHERE coord = ?1 AND epoch = ?2 AND seq = ?3",
            [
                u64_to_sql_i64(txn.coordinator),
                u64_to_sql_i64(txn.epoch),
                u64_to_sql_i64(txn.seq),
            ],
            |_| Ok(false),
        )?;
        db.query(
            "INSERT INTO __amphora_pg_intent_done (coord, epoch, seq, outcome, applied_index) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            [
                u64_to_sql_i64(txn.coordinator),
                u64_to_sql_i64(txn.epoch),
                u64_to_sql_i64(txn.seq),
                Value::from_i64(code),
                u64_to_sql_i64(applied_index),
            ],
            |_| Ok(false),
        )?;
        for dead in &eviction.evict_done {
            db.query(
                "DELETE FROM __amphora_pg_intent_done WHERE coord = ?1 AND epoch = ?2 AND seq = ?3",
                [
                    u64_to_sql_i64(dead.coordinator),
                    u64_to_sql_i64(dead.epoch),
                    u64_to_sql_i64(dead.seq),
                ],
                |_| Ok(false),
            )?;
        }
        for &(coord, max_epoch, max_seq) in &eviction.aborted_floor_updates {
            db.query(
                "DELETE FROM __amphora_pg_intent_done_floors WHERE coord = ?1",
                [u64_to_sql_i64(coord)],
                |_| Ok(false),
            )?;
            db.query(
                "INSERT INTO __amphora_pg_intent_done_floors (coord, max_epoch, max_seq) \
                 VALUES (?1, ?2, ?3)",
                [
                    u64_to_sql_i64(coord),
                    u64_to_sql_i64(max_epoch),
                    u64_to_sql_i64(max_seq),
                ],
                |_| Ok(false),
            )?;
        }
        for &(coord, max_epoch, max_seq) in &eviction.committed_floor_updates {
            db.query(
                "DELETE FROM __amphora_pg_intent_committed_floors WHERE coord = ?1",
                [u64_to_sql_i64(coord)],
                |_| Ok(false),
            )?;
            db.query(
                "INSERT INTO __amphora_pg_intent_committed_floors (coord, max_epoch, max_seq) \
                 VALUES (?1, ?2, ?3)",
                [
                    u64_to_sql_i64(coord),
                    u64_to_sql_i64(max_epoch),
                    u64_to_sql_i64(max_seq),
                ],
                |_| Ok(false),
            )?;
        }
        Ok(())
    };
    match plan {
        PgIntentPersistPlan::Stage { stored, anchor } => {
            let bytes = postcard::to_allocvec(stored)
                .map_err(|e| anyhow::anyhow!("encoding pg_intent: {e}"))?;
            db.query(
                "DELETE FROM __amphora_pg_intents WHERE coord = ?1 AND epoch = ?2 AND seq = ?3",
                [
                    u64_to_sql_i64(stored.txn.coordinator),
                    u64_to_sql_i64(stored.txn.epoch),
                    u64_to_sql_i64(stored.txn.seq),
                ],
                |_| Ok(false),
            )?;
            db.query(
                "INSERT INTO __amphora_pg_intents (coord, epoch, seq, payload) \
                 VALUES (?1, ?2, ?3, ?4)",
                [
                    u64_to_sql_i64(stored.txn.coordinator),
                    u64_to_sql_i64(stored.txn.epoch),
                    u64_to_sql_i64(stored.txn.seq),
                    Value::from_blob(bytes),
                ],
                |_| Ok(false),
            )?;
            if let Some(status) = anchor {
                write_anchor(stored.txn, status)?;
            }
            Ok(())
        }
        PgIntentPersistPlan::Resolve {
            txn,
            outcome,
            applied_index,
            anchor,
            eviction,
        } => {
            db.query(
                "DELETE FROM __amphora_pg_intents WHERE coord = ?1 AND epoch = ?2 AND seq = ?3",
                [
                    u64_to_sql_i64(txn.coordinator),
                    u64_to_sql_i64(txn.epoch),
                    u64_to_sql_i64(txn.seq),
                ],
                |_| Ok(false),
            )?;
            write_done(*txn, *outcome, *applied_index, eviction)?;
            if let Some(status) = anchor {
                write_anchor(*txn, status)?;
            }
            Ok(())
        }
        PgIntentPersistPlan::AnchorOnly { txn, anchor } => write_anchor(*txn, anchor),
        PgIntentPersistPlan::PreventAbort {
            txn,
            applied_index,
            eviction,
        } => write_done(*txn, PgIntentOutcome::Aborted, *applied_index, eviction),
    }
}

fn load_applied_fences(db: &Db) -> Result<BTreeMap<u32, AppliedRangeFence>, anyhow::Error> {
    let mut exists = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_range_fences'",
        [],
        |_| {
            exists = true;
            Ok(false)
        },
    )?;
    if !exists {
        return Ok(BTreeMap::new());
    }
    let mut fences = BTreeMap::new();
    db.query(
        "SELECT table_id, has_span, span_lo, span_hi, version, conf_version, key_map, \
         has_fenced, fenced_lo, fenced_hi, has_incoming, incoming_lo, incoming_hi \
         FROM __amphora_range_fences",
        [],
        |row| {
            let table_id = u32::try_from(row.get::<i64>(0)?)
                .map_err(|_| anyhow::anyhow!("range fence table_id overflow"))?;
            let has_span = row.get::<i64>(1)? != 0;
            let parse_u64 = |idx: usize, field: &str| -> anyhow::Result<u64> {
                let text = row.get::<String>(idx)?;
                text.parse::<u64>()
                    .map_err(|e| anyhow::anyhow!("invalid {field}: {e}"))
            };
            let span = if has_span {
                let lo = parse_u64(2, "span_lo")?;
                let hi = parse_u64(3, "span_hi")?;
                Some(
                    Span::new(lo, hi)
                        .ok_or_else(|| anyhow::anyhow!("invalid persisted span [{lo}, {hi}]"))?,
                )
            } else {
                None
            };
            let version = parse_u64(4, "version")?;
            let conf_version = parse_u64(5, "conf_version")?;
            let key_map = match row.get::<&Value>(6) {
                Ok(Value::Blob(bytes)) if !bytes.is_empty() => Some(
                    postcard::from_bytes::<KeyMap>(bytes)
                        .map_err(|e| anyhow::anyhow!("decoding range fence key_map: {e}"))?,
                ),
                _ => None,
            };
            let has_fenced = row.get::<i64>(7).unwrap_or(0) != 0;
            let fenced_span = if has_fenced {
                let lo = parse_u64(8, "fenced_lo")?;
                let hi = parse_u64(9, "fenced_hi")?;
                Some(
                    Span::new(lo, hi)
                        .ok_or_else(|| anyhow::anyhow!("invalid fenced span [{lo}, {hi}]"))?,
                )
            } else {
                None
            };
            let has_incoming = row.get::<i64>(10).unwrap_or(0) != 0;
            let incoming_span = if has_incoming {
                let lo = parse_u64(11, "incoming_lo")?;
                let hi = parse_u64(12, "incoming_hi")?;
                Some(
                    Span::new(lo, hi)
                        .ok_or_else(|| anyhow::anyhow!("invalid incoming span [{lo}, {hi}]"))?,
                )
            } else {
                None
            };
            fences.insert(
                table_id,
                AppliedRangeFence {
                    table_id,
                    span,
                    epoch: TableRangeEpoch {
                        version,
                        conf_version,
                    },
                    key_map,
                    fenced_span,
                    incoming_span,
                },
            );
            Ok(true)
        },
    )?;
    Ok(fences)
}

fn load_applied_schema_fence(db: &Db) -> Result<AppliedSchemaFence, anyhow::Error> {
    let mut exists = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_schema_fence'",
        [],
        |_| {
            exists = true;
            Ok(false)
        },
    )?;
    if !exists {
        return Ok(AppliedSchemaFence::default());
    }
    let mut out = AppliedSchemaFence::default();
    db.query(
        "SELECT schema_version, lease_horizon_hlc, prior_lease_horizon_hlc FROM __amphora_schema_fence WHERE singleton = 1",
        [],
        |row| {
            let parse_u64 = |idx: usize, field: &str| -> anyhow::Result<u64> {
                row.get::<String>(idx)?
                    .parse::<u64>()
                    .map_err(|e| anyhow::anyhow!("invalid {field}: {e}"))
            };
            out = AppliedSchemaFence {
                schema_version: parse_u64(0, "schema_version")?,
                lease_horizon_hlc: parse_u64(1, "lease_horizon_hlc")?,
                prior_lease_horizon_hlc: parse_u64(2, "prior_lease_horizon_hlc")?,
            };
            Ok(false)
        },
    )?;
    Ok(out)
}

fn load_applied_escrow_fences(
    db: &Db,
) -> Result<BTreeMap<(u32, String, String), u64>, anyhow::Error> {
    let mut exists = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_escrow_fences'",
        [],
        |_| {
            exists = true;
            Ok(false)
        },
    )?;
    if !exists {
        return Ok(BTreeMap::new());
    }
    let mut out = BTreeMap::new();
    db.query(
        "SELECT table_id, pk_key, col_name, min_epoch FROM __amphora_escrow_fences",
        [],
        |row| {
            let table_id = u32::try_from(row.get::<i64>(0)?)
                .map_err(|_| anyhow::anyhow!("invalid escrow fence table_id"))?;
            let pk_key: String = row.get(1)?;
            let col_name: String = row.get(2)?;
            let min_epoch: u64 = row
                .get::<String>(3)?
                .parse()
                .map_err(|e| anyhow::anyhow!("invalid escrow fence min_epoch: {e}"))?;
            let key = (table_id, pk_key, col_name.to_ascii_lowercase());
            out.entry(key)
                .and_modify(|prev: &mut u64| *prev = (*prev).max(min_epoch))
                .or_insert(min_epoch);
            Ok(true)
        },
    )?;
    Ok(out)
}

fn load_applied_owner_escrows(
    db: &Db,
) -> Result<BTreeMap<(u32, String, String), u64>, anyhow::Error> {
    let mut exists = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_owner_escrows'",
        [],
        |_| {
            exists = true;
            Ok(false)
        },
    )?;
    if !exists {
        return Ok(BTreeMap::new());
    }
    let mut out = BTreeMap::new();
    db.query(
        "SELECT table_id, pk_key, col_name, epoch FROM __amphora_owner_escrows",
        [],
        |row| {
            let table_id = u32::try_from(row.get::<i64>(0)?)
                .map_err(|_| anyhow::anyhow!("invalid owner escrow table_id"))?;
            let pk_key: String = row.get(1)?;
            let col_name: String = row.get(2)?;
            let epoch: u64 = row
                .get::<String>(3)?
                .parse()
                .map_err(|e| anyhow::anyhow!("invalid owner escrow epoch: {e}"))?;
            let key = (table_id, pk_key, col_name.to_ascii_lowercase());
            out.entry(key)
                .and_modify(|prev: &mut u64| *prev = (*prev).max(epoch))
                .or_insert(epoch);
            Ok(true)
        },
    )?;
    Ok(out)
}

fn persist_range_fence_ops(db: &Db, ops: &[RangeFenceOp]) -> anyhow::Result<()> {
    let mut range_table_ready = false;
    let mut schema_table_ready = false;
    let mut escrow_table_ready = false;
    let mut owner_escrow_table_ready = false;
    for op in ops {
        match op {
            RangeFenceOp::SetRangeFence {
                table_id,
                span,
                epoch,
                key_map,
            } => {
                if !range_table_ready {
                    db.exec(CREATE_RANGE_FENCES_TABLE_SQL)?;
                    range_table_ready = true;
                }
                let (has_span, span_lo, span_hi) = match span {
                    Some(s) => (1i64, s.lo().to_string(), s.hi().to_string()),
                    None => (0i64, "0".to_owned(), "0".to_owned()),
                };
                let key_map_val = match key_map {
                    Some(km) => Value::from_blob(
                        postcard::to_allocvec(km)
                            .map_err(|e| anyhow::anyhow!("encoding range fence key_map: {e}"))?,
                    ),
                    None => Value::Null,
                };
                db.query(
                    "INSERT INTO __amphora_range_fences \
                     (table_id, has_span, span_lo, span_hi, version, conf_version, key_map, \
                      has_fenced, fenced_lo, fenced_hi, has_incoming, incoming_lo, incoming_hi) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, '0', '0', 0, '0', '0') \
                     ON CONFLICT(table_id) DO UPDATE SET \
                        has_span = excluded.has_span, \
                        span_lo = excluded.span_lo, \
                        span_hi = excluded.span_hi, \
                        version = excluded.version, \
                        conf_version = excluded.conf_version, \
                        key_map = COALESCE(excluded.key_map, __amphora_range_fences.key_map), \
                        has_fenced = 0, \
                        fenced_lo = '0', \
                        fenced_hi = '0', \
                        has_incoming = 0, \
                        incoming_lo = '0', \
                        incoming_hi = '0'",
                    [
                        Value::from_i64(i64::from(*table_id)),
                        Value::from_i64(has_span),
                        Value::from_text(span_lo),
                        Value::from_text(span_hi),
                        Value::from_text(epoch.version.to_string()),
                        Value::from_text(epoch.conf_version.to_string()),
                        key_map_val,
                    ],
                    |_| Ok(false),
                )?;
            }
            RangeFenceOp::SetSubSpanFence {
                table_id,
                fenced_span,
                key_map,
            } => {
                if !range_table_ready {
                    db.exec(CREATE_RANGE_FENCES_TABLE_SQL)?;
                    range_table_ready = true;
                }
                let (has_fenced, fenced_lo, fenced_hi) = match fenced_span {
                    Some(s) => (1i64, s.lo().to_string(), s.hi().to_string()),
                    None => (0i64, "0".to_owned(), "0".to_owned()),
                };
                let key_map_val = match key_map {
                    Some(km) => Value::from_blob(
                        postcard::to_allocvec(km)
                            .map_err(|e| anyhow::anyhow!("encoding range fence key_map: {e}"))?,
                    ),
                    None => Value::Null,
                };
                db.query(
                    "INSERT INTO __amphora_range_fences \
                     (table_id, has_span, span_lo, span_hi, version, conf_version, key_map, \
                      has_fenced, fenced_lo, fenced_hi, has_incoming, incoming_lo, incoming_hi) \
                     VALUES (?1, 1, '0', ?2, '0', '0', ?3, ?4, ?5, ?6, 0, '0', '0') \
                     ON CONFLICT(table_id) DO UPDATE SET \
                        key_map = COALESCE(excluded.key_map, __amphora_range_fences.key_map), \
                        has_fenced = excluded.has_fenced, \
                        fenced_lo = excluded.fenced_lo, \
                        fenced_hi = excluded.fenced_hi",
                    [
                        Value::from_i64(i64::from(*table_id)),
                        Value::from_text(u64::MAX.to_string()),
                        key_map_val,
                        Value::from_i64(has_fenced),
                        Value::from_text(fenced_lo),
                        Value::from_text(fenced_hi),
                    ],
                    |_| Ok(false),
                )?;
            }
            RangeFenceOp::SetIncomingSpan {
                table_id,
                incoming_span,
                key_map,
            } => {
                if !range_table_ready {
                    db.exec(CREATE_RANGE_FENCES_TABLE_SQL)?;
                    range_table_ready = true;
                }
                let (has_incoming, incoming_lo, incoming_hi) = match incoming_span {
                    Some(s) => (1i64, s.lo().to_string(), s.hi().to_string()),
                    None => (0i64, "0".to_owned(), "0".to_owned()),
                };
                let key_map_val = match key_map {
                    Some(km) => Value::from_blob(
                        postcard::to_allocvec(km)
                            .map_err(|e| anyhow::anyhow!("encoding range fence key_map: {e}"))?,
                    ),
                    None => Value::Null,
                };
                db.query(
                    "INSERT INTO __amphora_range_fences \
                     (table_id, has_span, span_lo, span_hi, version, conf_version, key_map, \
                      has_fenced, fenced_lo, fenced_hi, has_incoming, incoming_lo, incoming_hi) \
                     VALUES (?1, 0, '0', '0', '0', '0', ?2, 0, '0', '0', ?3, ?4, ?5) \
                     ON CONFLICT(table_id) DO UPDATE SET \
                        key_map = COALESCE(excluded.key_map, __amphora_range_fences.key_map), \
                        has_incoming = excluded.has_incoming, \
                        incoming_lo = excluded.incoming_lo, \
                        incoming_hi = excluded.incoming_hi",
                    [
                        Value::from_i64(i64::from(*table_id)),
                        key_map_val,
                        Value::from_i64(has_incoming),
                        Value::from_text(incoming_lo),
                        Value::from_text(incoming_hi),
                    ],
                    |_| Ok(false),
                )?;
            }
            RangeFenceOp::ClearRangeFence { table_id } => {
                if !range_table_ready {
                    db.exec(CREATE_RANGE_FENCES_TABLE_SQL)?;
                    range_table_ready = true;
                }
                db.query(
                    "DELETE FROM __amphora_range_fences WHERE table_id = ?1",
                    [Value::from_i64(i64::from(*table_id))],
                    |_| Ok(false),
                )?;
            }
            RangeFenceOp::ReshardMaintenance { .. } => {}
            RangeFenceOp::SetSchemaFence {
                schema_version,
                lease_horizon_hlc,
                prior_lease_horizon_hlc,
            } => {
                if !schema_table_ready {
                    db.exec(CREATE_SCHEMA_FENCE_TABLE_SQL)?;
                    schema_table_ready = true;
                }
                db.query(
                    "INSERT INTO __amphora_schema_fence (singleton, schema_version, lease_horizon_hlc, prior_lease_horizon_hlc) \
                     VALUES (1, ?1, ?2, ?3) \
                     ON CONFLICT(singleton) DO UPDATE SET \
                        schema_version = excluded.schema_version, \
                        lease_horizon_hlc = excluded.lease_horizon_hlc, \
                        prior_lease_horizon_hlc = excluded.prior_lease_horizon_hlc",
                    [
                        Value::from_text(schema_version.to_string()),
                        Value::from_text(lease_horizon_hlc.to_string()),
                        Value::from_text(prior_lease_horizon_hlc.to_string()),
                    ],
                    |_| Ok(false),
                )?;
            }
            RangeFenceOp::SetEscrowFence {
                table_id,
                pk_key,
                col_name,
                min_epoch,
            } => {
                if !escrow_table_ready {
                    db.exec(CREATE_ESCROW_FENCES_TABLE_SQL)?;
                    escrow_table_ready = true;
                }
                let col_lower = col_name.to_ascii_lowercase();
                let storage_key = crate::postgres::ranges::canonical_escrow_storage_key(
                    *table_id, pk_key, &col_lower,
                );
                let mut existing: Option<u64> = None;
                db.query(
                    "SELECT min_epoch FROM __amphora_escrow_fences WHERE escrow_key = ?1 LIMIT 1",
                    [Value::from_text(storage_key.clone())],
                    |row| {
                        if let Ok(raw) = row.get::<String>(0)
                            && let Ok(parsed) = raw.parse::<u64>()
                        {
                            existing = Some(parsed);
                        }
                        Ok(false)
                    },
                )?;
                let effective = existing.map_or(*min_epoch, |prev| prev.max(*min_epoch));
                db.query(
                    "INSERT INTO __amphora_escrow_fences (escrow_key, table_id, pk_key, col_name, min_epoch) \
                     VALUES (?1, ?2, ?3, ?4, ?5) \
                     ON CONFLICT(escrow_key) DO UPDATE SET min_epoch = excluded.min_epoch",
                    [
                        Value::from_text(storage_key),
                        Value::from_i64(i64::from(*table_id)),
                        Value::from_text(pk_key.clone()),
                        Value::from_text(col_lower),
                        Value::from_text(effective.to_string()),
                    ],
                    |_| Ok(false),
                )?;
            }
            RangeFenceOp::CheckEscrowFence { .. } => {}
            RangeFenceOp::SetOwnerEscrow {
                table_id,
                pk_key,
                col_name,
                epoch,
                active,
            } => {
                if !owner_escrow_table_ready {
                    db.exec(CREATE_OWNER_ESCROWS_TABLE_SQL)?;
                    owner_escrow_table_ready = true;
                }
                let col_lower = col_name.to_ascii_lowercase();
                let storage_key = crate::postgres::ranges::canonical_escrow_storage_key(
                    *table_id, pk_key, &col_lower,
                );
                let mut existing: Option<u64> = None;
                db.query(
                    "SELECT epoch FROM __amphora_owner_escrows WHERE escrow_key = ?1 LIMIT 1",
                    [Value::from_text(storage_key.clone())],
                    |row| {
                        if let Ok(raw) = row.get::<String>(0)
                            && let Ok(parsed) = raw.parse::<u64>()
                        {
                            existing = Some(parsed);
                        }
                        Ok(false)
                    },
                )?;
                if *active {
                    let effective = existing.map_or(*epoch, |prev| prev.max(*epoch));
                    db.query(
                        "INSERT INTO __amphora_owner_escrows (escrow_key, table_id, pk_key, col_name, epoch) \
                         VALUES (?1, ?2, ?3, ?4, ?5) \
                         ON CONFLICT(escrow_key) DO UPDATE SET epoch = excluded.epoch",
                        [
                            Value::from_text(storage_key),
                            Value::from_i64(i64::from(*table_id)),
                            Value::from_text(pk_key.clone()),
                            Value::from_text(col_lower),
                            Value::from_text(effective.to_string()),
                        ],
                        |_| Ok(false),
                    )?;
                } else if existing.is_some_and(|prev| prev <= *epoch) {
                    db.query(
                        "DELETE FROM __amphora_owner_escrows WHERE escrow_key = ?1",
                        [Value::from_text(storage_key)],
                        |_| Ok(false),
                    )?;
                }
            }
        }
    }
    let _ = ESCROW_FENCES_TABLE;
    Ok(())
}

fn sql_has_pg_class_oid(sql: &str, table_id: u32) -> bool {
    let prefix = format!("/* pg_class.oid {table_id}");
    if let Some(rest) = sql
        .find(&prefix)
        .and_then(|pos| sql.get(pos.saturating_add(prefix.len())..))
    {
        matches!(rest.as_bytes().first(), Some(b' ' | b';' | b'*'))
    } else {
        false
    }
}

fn build_fenced_trees(
    db: &Db,
    dialect: MachineDialect,
    applied_fences: &BTreeMap<u32, AppliedRangeFence>,
) -> BTreeMap<u64, FencedTreeInfo> {
    if applied_fences.is_empty() {
        return BTreeMap::new();
    }
    let mut map = BTreeMap::new();
    let is_pg = dialect == MachineDialect::Postgres;
    for &table_id in applied_fences.keys() {
        let mut tbl_name: Option<String> = None;
        if is_pg {
            // `pg_class` is a virtual table (`pg_catalog_vtab`), not a BTree root in
            // `sqlite_schema`, so query it directly without `db.root_page("pg_class")`.
            let _ = db.query(
                "SELECT relname FROM pg_class WHERE oid = ?1",
                [Value::from_i64(i64::from(table_id))],
                |row| {
                    if let Ok(name) = row.get::<String>(0) {
                        tbl_name = Some(name);
                    }
                    Ok(false)
                },
            );
            if tbl_name.is_none() {
                let _ = db.query(
                    "SELECT tbl_name, sql FROM sqlite_schema WHERE type = 'table'",
                    [],
                    |row| {
                        let sql = row.get::<String>(1).unwrap_or_default();
                        if sql_has_pg_class_oid(&sql, table_id)
                            && let Ok(name) = row.get::<String>(0)
                        {
                            tbl_name = Some(name);
                            return Ok(false);
                        }
                        Ok(true)
                    },
                );
            }
        }
        if tbl_name.is_none() && !is_pg {
            // Direct SQLite rootpage fallback for non-PG or pre-DDL tests.
            let _ = db.query(
                "SELECT tbl_name FROM sqlite_schema WHERE type = 'table' AND rootpage = ?1",
                [Value::from_i64(i64::from(table_id))],
                |row| {
                    if let Ok(name) = row.get::<String>(0) {
                        tbl_name = Some(name);
                    }
                    Ok(false)
                },
            );
        }
        if let Some(name) = tbl_name {
            let mut primary_registered = false;
            let _ = db.query(
                "SELECT type, rootpage, sql FROM sqlite_schema WHERE tbl_name = ?1",
                [Value::from_text(name)],
                |row| {
                    let kind = row.get::<String>(0).unwrap_or_default();
                    let root = row
                        .get::<i64>(1)
                        .ok()
                        .and_then(|r| u64::try_from(r).ok())
                        .unwrap_or(0);
                    if root == 0 {
                        return Ok(true);
                    }
                    if kind == "table" {
                        let sql = row.get::<String>(2).unwrap_or_default();
                        let rowid_alias_col =
                            if !is_pg && sql.to_ascii_uppercase().contains("INTEGER PRIMARY KEY") {
                                Some(0)
                            } else {
                                None
                            };
                        map.insert(
                            root,
                            FencedTreeInfo {
                                table_id,
                                is_primary_table: true,
                                rowid_alias_col,
                            },
                        );
                        primary_registered = true;
                    } else if kind == "index" {
                        map.insert(
                            root,
                            FencedTreeInfo {
                                table_id,
                                is_primary_table: false,
                                rowid_alias_col: None,
                            },
                        );
                    }
                    Ok(true)
                },
            );
            if primary_registered {
                continue;
            }
        }
        map.insert(
            u64::from(table_id),
            FencedTreeInfo {
                table_id,
                is_primary_table: true,
                rowid_alias_col: if is_pg { None } else { Some(0) },
            },
        );
    }
    map
}

fn ordered_key_type_oid(ty: KeyType) -> u32 {
    match ty {
        KeyType::Int2 => type_oid::INT2,
        KeyType::Int4 => type_oid::INT4,
        KeyType::Int8 => type_oid::INT8,
        KeyType::Oid => type_oid::OID,
        KeyType::Date => type_oid::DATE,
        KeyType::Timestamp => type_oid::TIMESTAMP,
        KeyType::Timestamptz => type_oid::TIMESTAMPTZ,
    }
}

fn extract_record_column(
    record_bytes: Option<&[u8]>,
    key_bytes: &[u8],
    col_idx: usize,
    rowid_alias_col: Option<usize>,
) -> Option<Value> {
    if rowid_alias_col == Some(col_idx) {
        return key_rowid(key_bytes).ok().map(Value::from_i64);
    }
    let bytes = record_bytes?;
    let record = ImmutableRecordRef::from_bin_record(bytes);
    let iter = record.iter().ok()?;
    for (idx, val) in iter.enumerate() {
        if idx == col_idx {
            let v = val.ok()?.to_owned().ok()?;
            if matches!(v, Value::Null) && rowid_alias_col == Some(col_idx) {
                return key_rowid(key_bytes).ok().map(Value::from_i64);
            }
            return Some(v);
        }
    }
    None
}

/// Root tree IDs of those of `tables` the database has.
fn load_trees(db: &Db, tables: &[&str]) -> Vec<u64> {
    tables
        .iter()
        .filter_map(|name| db.root_page(name).ok().map(u64::from))
        .collect()
}

fn direct_meta_ops(
    roots: MetaRoots,
    at: Point,
    conf_encoded: &[u8],
    write_closed_time: Option<u64>,
    write_pitr: Option<closed::PitrState>,
    out: &mut Vec<Op>,
) -> Result<(), Fatal> {
    let key = rowid_key(1).to_vec();
    let replica_vals = [
        Value::from_i64(1),
        text(at.index),
        text(at.term),
        Value::from_blob(conf_encoded.to_vec()),
    ];
    let replica_rec =
        ImmutableRecord::from_values(&replica_vals, replica_vals.len()).map_err(failed)?;
    out.push(Op::Put {
        tree: roots.replica,
        key: key.clone(),
        value: replica_rec.get_payload().to_vec(),
    });
    if let Some(time) = write_closed_time {
        let micros = i64::try_from(time).map_err(failed)?;
        let closed_vals = [Value::from_i64(1), Value::from_i64(micros)];
        let closed_rec =
            ImmutableRecord::from_values(&closed_vals, closed_vals.len()).map_err(failed)?;
        out.push(Op::Put {
            tree: roots.closed,
            key: key.clone(),
            value: closed_rec.get_payload().to_vec(),
        });
    }
    if let Some(next_pitr) = write_pitr {
        let closed_index = i64::try_from(next_pitr.closed_index).map_err(failed)?;
        let closed_sec = match next_pitr.closed_sec {
            Some(sec) => Value::from_i64(i64::try_from(sec).map_err(failed)?),
            None => Value::Null,
        };
        let observed_causal_sec = i64::try_from(next_pitr.observed_causal_sec).map_err(failed)?;
        let last_data_index = i64::try_from(next_pitr.last_data_index).map_err(failed)?;
        let pitr_vals = [
            Value::from_i64(1),
            Value::from_i64(closed_index),
            closed_sec,
            Value::from_i64(observed_causal_sec),
            Value::from_i64(last_data_index),
        ];
        let pitr_rec = ImmutableRecord::from_values(&pitr_vals, pitr_vals.len()).map_err(failed)?;
        out.push(Op::Put {
            tree: roots.pitr_state,
            key,
            value: pitr_rec.get_payload().to_vec(),
        });
    }
    Ok(())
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
    declaration: Option<api::replication::Bootstrap>,
    baseline_complete: bool,
) -> Result<Vec<u8>, Refusal> {
    let mut conf_bytes = Vec::new();
    configuration.encode(&mut conf_bytes);
    let bytes = postcard::to_allocvec(&ReplicaMarkerFile {
        applied_index: at.index,
        applied_term: at.term,
        configuration: conf_bytes,
        closed_micros,
    })
    .map_err(unavailable)?;
    postcard::to_extend(
        &ReplicaMarkerBaseline {
            declaration,
            baseline_complete,
        },
        bytes,
    )
    .map_err(unavailable)
}

fn load_replica_marker_file(
    storage: &VersionedStorage,
) -> Result<Option<RecoveredReplicaMarker>, Refusal> {
    let Some(bytes) = storage
        .active_disk()
        .read_file("__amphora_replica")
        .map_err(unavailable)?
    else {
        return Ok(None);
    };
    let (file, rest): (ReplicaMarkerFile, &[u8]) = postcard::take_from_bytes(&bytes)
        .map_err(|_| Refusal::Fenced("durable replica marker is corrupt".into()))?;
    let conf = ConfState::decode(&file.configuration)
        .map_err(|_| Refusal::Fenced("durable replica marker configuration is corrupt".into()))?;
    let (declaration, baseline_complete) = if rest.is_empty() {
        (None, true)
    } else {
        let (ext, trailing): (ReplicaMarkerBaseline, &[u8]) = postcard::take_from_bytes(rest)
            .map_err(|_| Refusal::Fenced("durable replica marker baseline is corrupt".into()))?;
        if !trailing.is_empty() {
            return Err(Refusal::Fenced(
                "durable replica marker has trailing bytes".into(),
            ));
        }
        (ext.declaration, ext.baseline_complete)
    };
    Ok(Some(RecoveredReplicaMarker {
        point: Point {
            index: file.applied_index,
            term: file.applied_term,
        },
        configuration: conf,
        closed_micros: file.closed_micros,
        declaration,
        baseline_complete,
    }))
}

fn is_reserved_amphora_name(name: &str) -> bool {
    const RESERVED: &str = "__amphora_";
    name.get(..RESERVED.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(RESERVED))
}

fn is_allowed_amphora_index(name: &str, tbl_name: &str) -> bool {
    const ALLOWED_INDEXES: &[(&str, &str)] = &[
        ("__amphora_feed", "__amphora_versions"),
        ("__amphora_rev_stamps_order", "__amphora_rev_stamps"),
        ("__amphora_moved_stamps_order", "__amphora_moved_stamps"),
        ("__amphora_xg_lock_txn", "__amphora_xg_lock"),
        ("__amphora_group_feed_seq", "__amphora_group_feed"),
    ];
    ALLOWED_INDEXES
        .iter()
        .any(|&(idx, tbl)| name.eq_ignore_ascii_case(idx) && tbl_name.eq_ignore_ascii_case(tbl))
}

fn validate_staged_system_tables(
    db: &Db,
    expected_declaration: Option<&api::replication::Bootstrap>,
) -> anyhow::Result<()> {
    let mut has_baseline_table = false;
    let mut has_restore = false;
    db.query(
        "SELECT type, name, tbl_name FROM sqlite_schema",
        [],
        |row| {
            let obj_type = row.get::<String>(0)?;
            let name = row.get::<String>(1)?;
            let tbl_name = row.get::<String>(2)?;
            if obj_type.eq_ignore_ascii_case("trigger")
                && (is_reserved_amphora_name(&name) || is_reserved_amphora_name(&tbl_name))
            {
                anyhow::bail!("snapshot contains reserved trigger {name} on {tbl_name}");
            }
            if is_reserved_amphora_name(&name) {
                if obj_type.eq_ignore_ascii_case("table") {
                    if name.eq_ignore_ascii_case("__amphora_baseline") {
                        has_baseline_table = true;
                    } else if name.eq_ignore_ascii_case("__amphora_restore") {
                        has_restore = true;
                    }
                } else if obj_type.eq_ignore_ascii_case("index") {
                    if !is_allowed_amphora_index(&name, &tbl_name) {
                        anyhow::bail!(
                            "snapshot contains unexpected reserved index {name} on {tbl_name}"
                        );
                    }
                } else {
                    anyhow::bail!("snapshot contains non-table reserved object {obj_type} {name}");
                }
            }
            Ok(true)
        },
    )?;
    if has_baseline_table {
        let Some(expected) = expected_declaration else {
            anyhow::bail!("snapshot contains unexpected __amphora_baseline table");
        };
        let mut rows = 0usize;
        db.query(
            "SELECT id, source, identity, complete, received, total, image FROM __amphora_baseline",
            [],
            |row| {
                rows = rows
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("baseline row count overflow"))?;
                if rows > 1 {
                    anyhow::bail!("snapshot __amphora_baseline contains multiple rows");
                }
                let id = row.get::<i64>(0)?;
                let source_node = row.get::<String>(1)?.parse::<u64>()?;
                let source_id: [u8; 32] = row
                    .get_value(2)
                    .to_blob()
                    .ok_or_else(|| anyhow::anyhow!("baseline identity is not a blob"))?
                    .try_into()?;
                let complete = row.get::<i64>(3)?;
                let received = row.get::<String>(4)?.parse::<usize>()?;
                let total = row.get::<String>(5)?.parse::<usize>()?;
                let image = row
                    .get_value(6)
                    .to_blob()
                    .ok_or_else(|| anyhow::anyhow!("baseline image is not a blob"))?;
                if id != 1
                    || source_node != expected.source_node
                    || source_id != expected.source_id
                    || complete != 1
                    || received != total
                    || !image.is_empty()
                {
                    anyhow::bail!("snapshot __amphora_baseline differs from durable declaration");
                }
                Ok(true)
            },
        )?;
        if rows == 0 {
            anyhow::bail!("snapshot __amphora_baseline table lacks durable declaration row");
        }
    }
    if has_restore {
        let mut incomplete = false;
        db.query(
            "SELECT 1 FROM __amphora_restore WHERE done = 0 LIMIT 1",
            [],
            |_| {
                incomplete = true;
                Ok(false)
            },
        )?;
        if incomplete {
            anyhow::bail!("snapshot contains an incomplete pinned restore");
        }
    }
    Ok(())
}

struct CountingWriter(u64);

impl std::io::Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .saturating_add(u64::try_from(buf.len()).unwrap_or(u64::MAX));
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn compute_image_bytes(
    db: &Db,
    storage: &VersionedStorage,
    declaration: Option<&api::replication::Bootstrap>,
    class: Option<&api::replication::Durability>,
    closed_micros: Option<u64>,
    dialect: MachineDialect,
) -> Result<u64, Refusal> {
    let has_unproven_floor = dialect == MachineDialect::Sqlite && unproven_floor(db).is_err();
    let meta = SnapshotMeta {
        declaration: declaration.cloned(),
        class: class.cloned(),
        unproven_floor: has_unproven_floor,
        closed_micros,
    };
    let meta_bytes = postcard::to_allocvec(&meta).map_err(unavailable)?;
    let mut counter = CountingWriter(0);
    storage.write_snapshot(&mut counter).map_err(unavailable)?;
    let prefix_len = SNAPSHOT_V2_MAGIC
        .len()
        .saturating_add(core::mem::size_of::<u32>())
        .saturating_add(meta_bytes.len());
    Ok(u64::try_from(prefix_len)
        .unwrap_or(u64::MAX)
        .saturating_add(counter.0))
}

fn open_versioned_for_owner(
    path: &Path,
    owner: &crate::database::Owned,
    dialect: MachineDialect,
) -> Result<Db, Refusal> {
    if !owner.guarded() {
        Db::open_versioned_with_dialect(path, dialect).map_err(unavailable)
    } else {
        Db::open_versioned_made_with_dialect(path, dialect).map_err(unavailable)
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
        Self::open_with_dialect(
            path,
            initial,
            owner,
            node_id,
            bootstrap,
            replicated,
            MachineDialect::Sqlite,
        )
    }

    pub(crate) fn open_with_dialect(
        path: &Path,
        initial: ConfState,
        owner: crate::database::Owned,
        node_id: u64,
        bootstrap: Option<api::replication::Bootstrap>,
        replicated: bool,
        dialect: MachineDialect,
    ) -> Result<Self, Refusal> {
        Self::open_db(
            |owner| open_versioned_for_owner(path, owner, dialect),
            initial,
            owner,
            node_id,
            bootstrap,
            replicated,
            dialect,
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
        Self::open_on_with_bootstrap(path, disk, initial, owner, node_id, None, replicated)
    }

    #[cfg(test)]
    pub(crate) fn open_on_with_bootstrap(
        path: &Path,
        disk: Arc<dyn VersionedDisk>,
        initial: ConfState,
        owner: crate::database::Owned,
        node_id: u64,
        bootstrap: Option<api::replication::Bootstrap>,
        replicated: bool,
    ) -> Result<Self, Refusal> {
        Self::open_db(
            |_| Db::open_versioned_with_disk(path, disk).map_err(unavailable),
            initial,
            owner,
            node_id,
            bootstrap,
            replicated,
            MachineDialect::Sqlite,
        )
    }

    fn open_db(
        open: impl FnOnce(&crate::database::Owned) -> Result<Db, Refusal>,
        initial: ConfState,
        owner: crate::database::Owned,
        node_id: u64,
        bootstrap: Option<api::replication::Bootstrap>,
        replicated: bool,
        dialect: MachineDialect,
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
        db.set_deferred_sync();
        db.hold_owner(owner.clone());
        let storage = db
            .versioned_storage()
            .ok_or_else(|| unavailable("replica machine requires versioned storage"))?;
        // Check before retaining a baseline image or writing a replica marker.
        if dialect == MachineDialect::Sqlite {
            unproven_floor(&db).map_err(|e| crate::database::refused(&e))?;
        }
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
        let mut state = None;
        if marked {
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
            if state.is_none() {
                return Err(Refusal::Fenced(
                    "replica table lacks its durable applied marker".into(),
                ));
            }
        }
        let file_marker = load_replica_marker_file(&storage)?;
        let recovered_baseline = file_marker
            .as_ref()
            .map(|marker| (marker.declaration.clone(), marker.baseline_complete));
        let effective_marked = marked || file_marker.as_ref().is_some_and(|m| m.baseline_complete);
        let baseline = bootstrap::Baseline::open(
            &mut db,
            node_id,
            bootstrap,
            effective_marked,
            recovered_baseline,
        )?;
        let mut file_closed = None;
        let (point, configuration) = match (&state, file_marker) {
            (Some((sql_pt, _sql_conf)), Some(fm))
                if fm.point.index > sql_pt.index
                    || (fm.point.index == sql_pt.index && fm.point.term > sql_pt.term) =>
            {
                file_closed = fm.closed_micros;
                (fm.point, fm.configuration)
            }
            (Some((sql_pt, sql_conf)), _) => (*sql_pt, sql_conf.clone()),
            (None, Some(fm)) => {
                file_closed = fm.closed_micros;
                (fm.point, fm.configuration)
            }
            (None, None) => (Point::default(), initial),
        };
        let recorded = class::recorded(&db).map_err(unavailable)?;
        let bound = members::recorded(&db).map_err(unavailable)?;
        let mut time = closed::recorded(&db).map_err(unavailable)?;
        let mut time_advanced = false;
        if let Some(fc) = file_closed
            && time.is_none_or(|t| fc > t)
        {
            time = Some(fc);
            time_advanced = true;
        }
        let pitr_state = closed::pitr_load_state(&db).map_err(unavailable)?;
        let pitr_history = closed::pitr_load_history(&db).map_err(unavailable)?;
        let mut has_pitr_state_table = false;
        if marked {
            db.query(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_pitr_state'",
                [],
                |_| {
                    has_pitr_state_table = true;
                    Ok(false)
                },
            )
            .map_err(unavailable)?;
        }
        let needs_bootstrap = !marked || !has_pitr_state_table;
        if needs_bootstrap {
            // Create all replica/product tables and write the durable `id = 1` applied marker
            // inside ONE atomic transaction so a power cut can never leave an empty
            // `__amphora_replica` table (`safe-to-rerun`).
            db.transaction(|db| {
                if dialect == MachineDialect::Sqlite {
                    crate::database::bootstrap_db(db)?;
                }
                db.exec(META)?;
                closed::init_tables(db)?;
                class::init_table(db)?;
                members::init_table(db)?;
                marker(db, point, &configuration)?;
                if let Some(t) = time {
                    closed::record(db, None, Some(t))?;
                }
                if !baseline.pending() {
                    baseline.completed_marker(db)?;
                }
                Ok(())
            })
            .map_err(|e| crate::database::refused(&e))?;
            db.warm_schema_tree_orders(true).map_err(unavailable)?;
            if baseline.pending() {
                storage
                    .sync_through(storage.latest_published())
                    .map_err(unavailable)?;
            } else {
                // Stamp `raft_index = Some(point.index)` and fold bootstrap DDL + `Op::Ordered`
                // into the initial checkpoint so `RecoveryCut::RaftIndex` works deterministically
                // from index `point.index` onward with zero untagged bootstrap redo records.
                storage
                    .apply_resolved_with_raft_index(
                        &[],
                        CommitDurability::Deferred,
                        Some(point.index),
                    )
                    .map_err(unavailable)?;
                storage
                    .checkpoint(amphora_engine::CheckpointMode::Full)
                    .map_err(unavailable)?;
            }
        } else {
            db.warm_schema_tree_orders(false).map_err(unavailable)?;
            let marker_changed = state
                .as_ref()
                .is_none_or(|(sql_pt, sql_conf)| *sql_pt != point || *sql_conf != configuration);
            if marker_changed || time_advanced {
                let (_, resolved, _, _) = db
                    .prepare_speculative(None, |db| {
                        marker(db, point, &configuration)?;
                        if let Some(t) = time {
                            closed::record(db, None, Some(t))?;
                        }
                        Ok(())
                    })
                    .map_err(unavailable)?;
                let outcome = storage
                    .apply_resolved_with_raft_index(
                        &resolved.ops,
                        CommitDurability::Deferred,
                        Some(point.index),
                    )
                    .map_err(unavailable)?;
                storage.sync_through(outcome.ts).map_err(unavailable)?;
            }
        }
        if dialect == MachineDialect::Postgres {
            db.sync_pg_dialect(true);
            db.share_rowids(node_id, &configuration);
        }
        let opened_bytes = if baseline.pending() {
            storage.encoded_snapshot_bytes()
        } else {
            compute_image_bytes(
                &db,
                &storage,
                baseline.declaration(),
                recorded.as_ref(),
                time,
                dialect,
            )?
        };
        let gen_id = storage.storage_gen();
        let initial_rp = AppliedReadPoint {
            applied_index: point.index,
            applied_term: point.term,
            closed_micros: time.unwrap_or(0),
            mvcc_ts: storage.latest_sealed(),
            gen_id,
        };
        let published_pin = hold_read_point(&storage, initial_rp);
        storage.set_applied_read_point(initial_rp);
        let published = Arc::new(PublishedReadPoint::new(initial_rp, time.is_some()));
        let conf_encoded = encode_conf_state(&configuration);
        let meta_roots = load_meta_roots(&db);
        let internal_trees = load_internal_trees(&db);
        let floor_trees = load_trees(&db, &floor::TABLES);
        let pg_databases_trees = if dialect == MachineDialect::Postgres {
            load_trees(&db, &[crate::postgres::host::CATALOG_TABLE_NAME])
        } else {
            Vec::new()
        };
        let applied_fences = load_applied_fences(&db).map_err(unavailable)?;
        published.sync_range_fences(&applied_fences);
        let applied_schema_fence = load_applied_schema_fence(&db).map_err(unavailable)?;
        published.set_schema_fence(
            applied_schema_fence.schema_version,
            applied_schema_fence.lease_horizon_hlc,
            applied_schema_fence.prior_lease_horizon_hlc,
        );
        let applied_escrow_fences = load_applied_escrow_fences(&db).map_err(unavailable)?;
        published.sync_escrow_fences(&applied_escrow_fences);
        let applied_owner_escrows = load_applied_owner_escrows(&db).map_err(unavailable)?;
        published.sync_owner_escrows(&applied_owner_escrows);
        let fenced_trees = build_fenced_trees(&db, dialect, &applied_fences);
        let LoadedPgIntentState {
            active: active_pg_intents,
            anchors: pg_intent_anchors,
            done: pg_intent_done,
            done_floors: pg_intent_done_floors,
            committed_floors: pg_intent_committed_floors,
        } = load_pg_intent_state(&db).map_err(unavailable)?;
        published.sync_pg_intents(
            &active_pg_intents,
            &pg_intent_anchors,
            &pg_intent_done,
            &pg_intent_done_floors,
            &pg_intent_committed_floors,
        );
        Ok(Self {
            db,
            storage,
            dialect,
            catalog_epoch: Arc::new(AtomicU64::new(0)),
            point,
            flushed: point,
            watermarks: Watermarks::new(),
            watermark_gen: gen_id,
            unflushed_bytes: 0,
            published,
            published_pin,
            replicated,
            node: node_id,
            configuration,
            conf_encoded,
            meta_roots,
            internal_trees,
            floor_trees,
            pg_databases_trees,
            applied_fences,
            applied_schema_fence,
            applied_escrow_fences,
            applied_owner_escrows,
            fenced_trees,
            active_pg_intents,
            pg_intent_anchors,
            pg_intent_done,
            pg_intent_done_floors,
            pg_intent_committed_floors,
            recent_committed_writes: VecDeque::new(),
            recent_committed_bytes: 0,
            recent_committed_floor: 0,
            changes: 1,
            #[cfg(test)]
            asked: 0,
            baseline,
            time,
            pitr_state,
            pitr_history,
            last_data_term: if pitr_state.last_data_index > 0 {
                point.term
            } else {
                0
            },
            prev_term_data_index: 0,
            #[cfg(test)]
            lifted: 0,
            class: recorded,
            stated: None,
            #[cfg(test)]
            class_changes: 0,
            members: Arc::new(AtomicUsize::new(bound.unwrap_or(0))),
            bound,
            image_cap: usize::MAX,
            image_disk: u64::MAX,
            armed_install: None,
            last_installed_meta: None,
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

    /// SQL dialect owned by this state machine (`Sqlite` or `Postgres`).
    #[must_use]
    pub(crate) fn dialect(&self) -> MachineDialect {
        self.dialect
    }

    /// Shared engine [`amphora_engine::Database`] handle for opening PG wire sessions on the same
    /// `Versioned` storage and synchronized dialect/catalog state.
    #[must_use]
    pub(crate) fn engine_database(&self) -> Arc<amphora_engine::Database> {
        self.db.engine_database()
    }

    /// Lock-free monotonic catalog/leader invalidation epoch observed by PG sessions.
    #[must_use]
    pub(crate) fn catalog_epoch(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.catalog_epoch)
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
    pub(crate) fn flush_durable(&mut self) -> Result<(), Refusal> {
        #[cfg(test)]
        self.flush_gate.pass().map_err(unavailable)?;
        self.db.flusher()().map_err(unavailable)?;
        self.sync_durable_from_storage();
        if self.point.index > self.flushed.index {
            self.flushed = self.point;
        }
        Ok(())
    }

    /// Publishes the point a capture reads, hand over hand with the snapshot that keeps it
    /// pinnable: the new point is held before it is published, and the previous hold is let go
    /// only after, so garbage collection never passes the published point. When the new point
    /// can't be held, the previous hold stays while it is on the same generation: a hold at or
    /// before the point keeps collection behind it all the same.
    fn publish_read_point(&mut self, mvcc_ts: u64) {
        let rp = AppliedReadPoint {
            applied_index: self.point.index,
            applied_term: self.point.term,
            closed_micros: self.time.unwrap_or(0),
            mvcc_ts,
            gen_id: self.storage.storage_gen(),
        };
        let held = hold_read_point(&self.storage, rp);
        self.storage.set_applied_read_point(rp);
        self.published.publish(rp, self.time.is_some());
        if held.is_some()
            || self
                .published_pin
                .as_ref()
                .is_some_and(|pin| pin.gen_id() != rp.gen_id)
        {
            self.published_pin = held;
        }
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

    /// Highest Raft index of any applied user/data delta from a term strictly earlier than `term`
    /// (excluding empty entries and `PitrClose`), so a newly elected leader's own term-`term`
    /// writes applied in the same batch as its no-op never trigger a spurious crash gap.
    #[must_use]
    pub(crate) fn last_data_index_before_term(&self, term: u64) -> u64 {
        if self.last_data_term < term {
            self.pitr_state.last_data_index
        } else {
            self.prev_term_data_index
        }
    }

    /// Whether a streaming snapshot of this database fits within the per-chunk RAM budget AND the
    /// separate staging disk headroom (`AC-MB.1.2`, `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
    pub(crate) fn image_fits(&mut self) -> Result<bool, Refusal> {
        let ram_room = image_room()?;
        if ram_room < snap_wire::MIN_CHUNK_RAM_BYTES {
            return Ok(false);
        }
        let size = self.storage.encoded_snapshot_bytes();
        Ok(size <= self.staging_disk_room())
    }

    pub(crate) fn imaged_bytes(&self) -> u64 {
        self.imaged_bytes
    }

    pub(crate) fn applied_bytes(&self) -> u64 {
        self.applied_bytes
    }

    /// Disk headroom reserved for staging a snapshot generation (`gen-<N+1>/`), bounded by both
    /// filesystem headroom (`image_disk`) and any explicit cap (`set_snapshot_bytes`).
    pub(crate) fn staging_disk_room(&self) -> u64 {
        u64::try_from(self.image_cap)
            .unwrap_or(u64::MAX)
            .min(self.image_disk)
    }

    pub(crate) fn admits_joiner(&mut self) -> Result<(), Refusal> {
        let ram_room = image_room()?;
        api::bound(
            "memory for a snapshot chunk",
            snap_wire::MIN_CHUNK_RAM_BYTES,
            ram_room,
        )?;
        let size = usize::try_from(self.storage.encoded_snapshot_bytes()).unwrap_or(usize::MAX);
        let disk = usize::try_from(self.staging_disk_room()).unwrap_or(usize::MAX);
        api::bound("database a joiner installs as a snapshot", size, disk)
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
        self.image_disk = bytes;
    }

    fn snapshot_bytes(&self) -> Result<usize, Refusal> {
        let disk = usize::try_from(self.staging_disk_room()).unwrap_or(usize::MAX);
        Ok(image_room()?.min(disk))
    }

    /// Encodes the outer `amphora.snapshot.v2\0` + `SnapshotMeta` envelope for the current applied
    /// state.
    fn encode_snapshot_meta_envelope(&self) -> Result<Vec<u8>, Fatal> {
        let has_unproven_floor =
            self.dialect == MachineDialect::Sqlite && unproven_floor(&self.db).is_err();
        let meta = SnapshotMeta {
            declaration: self.baseline.declaration().cloned(),
            class: self.class.clone(),
            unproven_floor: has_unproven_floor,
            closed_micros: self.time,
        };
        let meta_bytes = postcard::to_allocvec(&meta).map_err(failed)?;
        let meta_len = u32::try_from(meta_bytes.len()).map_err(failed)?;
        let mut envelope = Vec::with_capacity(
            SNAPSHOT_V2_MAGIC
                .len()
                .saturating_add(core::mem::size_of::<u32>())
                .saturating_add(meta_bytes.len()),
        );
        envelope.extend_from_slice(SNAPSHOT_V2_MAGIC);
        envelope.extend_from_slice(&meta_len.to_le_bytes());
        envelope.extend_from_slice(&meta_bytes);
        Ok(envelope)
    }

    /// Parses and validates an outer `amphora.snapshot.v2\0` + `SnapshotMeta` envelope at the
    /// boundary BEFORE opening any staging generation (`check-your-boundaries`).
    pub(crate) fn decode_and_check_meta_envelope(
        &self,
        envelope: &[u8],
    ) -> Result<(SnapshotMeta, usize), Fatal> {
        if envelope.starts_with(LEGACY_SNAPSHOT_V1) {
            return Err(failed(
                "legacy amphora.snapshot.v1 is unsupported; requires amphora.snapshot.v2",
            ));
        }
        let rest = envelope.strip_prefix(SNAPSHOT_V2_MAGIC).ok_or_else(|| {
            failed("snapshot missing amphora.snapshot.v2 magic (untagged snapshots refused)")
        })?;
        let (len_bytes, after_len) = rest
            .split_first_chunk::<4>()
            .ok_or_else(|| failed("truncated amphora.snapshot.v2 metadata length"))?;
        let meta_len = usize::try_from(u32::from_le_bytes(*len_bytes)).map_err(failed)?;
        let meta_bytes = after_len
            .get(..meta_len)
            .ok_or_else(|| failed("truncated amphora.snapshot.v2 metadata body"))?;
        let (meta, trailing): (SnapshotMeta, &[u8]) =
            postcard::take_from_bytes(meta_bytes).map_err(failed)?;
        if !trailing.is_empty() {
            return Err(failed("trailing bytes in amphora.snapshot.v2 metadata"));
        }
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
        let consumed = SNAPSHOT_V2_MAGIC
            .len()
            .saturating_add(core::mem::size_of::<u32>())
            .saturating_add(meta_len);
        Ok((meta, consumed))
    }

    /// Starts a bounded `O(page_size)` streaming export pinned synchronously to the leader's
    /// current applied state `(self.point, self.configuration)` so concurrent applies never tear
    /// the exported snapshot. Chunk production waits until `StartAck` supplies the negotiated
    /// `max_chunk_bytes` via [`SnapshotExport::start`].
    pub(crate) fn open_snapshot_export(
        &mut self,
        initial_chunk_bytes: usize,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<SnapshotExport, Fatal> {
        self.require_baseline().map_err(failed)?;
        let meta_envelope = self.encode_snapshot_meta_envelope()?;
        let point = self.point;
        let configuration = self.configuration.clone();
        let estimated_bytes = self.storage.encoded_snapshot_bytes();
        let generation = self.storage.current_generation();
        let snap = generation.db.snapshot().map_err(failed)?;
        let pinned = PinnedSnapshot {
            generation,
            snap: Some(snap),
        };
        let chunk_size = Arc::new(AtomicUsize::new(initial_chunk_bytes.clamp(
            SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES,
            SNAPSHOT_CHUNK_TARGET_BYTES,
        )));
        let cancel = Arc::new(AtomicBool::new(false));
        let (start_tx, start_rx) = mpsc::sync_channel::<usize>(1);
        let (tx, rx) = mpsc::sync_channel(1);
        let worker_chunk_size = Arc::clone(&chunk_size);
        let worker_cancel = Arc::clone(&cancel);
        let worker_wake = Arc::clone(&wake);
        let thread = std::thread::Builder::new()
            .name("amphora-snap-tx".into())
            .spawn(move || {
                let Ok(negotiated) = start_rx.recv() else {
                    drop(pinned);
                    return;
                };
                if worker_cancel.load(Ordering::Acquire) {
                    drop(pinned);
                    return;
                }
                worker_chunk_size.store(
                    negotiated.clamp(
                        SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES,
                        SNAPSHOT_CHUNK_TARGET_BYTES,
                    ),
                    Ordering::Release,
                );
                let mut writer = ChunkPipeWriter {
                    tx: tx.clone(),
                    chunk_size: worker_chunk_size,
                    cancel: Arc::clone(&worker_cancel),
                    wake: Arc::clone(&worker_wake),
                    buf: Vec::new(),
                };
                let write_res = if let Some(snap) = pinned.snap {
                    SnapshotWriter::write_database(&pinned.generation.db, &snap, &mut writer)
                } else {
                    Err(amphora_engine::LimboError::InternalError(
                        "missing pinned MVCC snapshot".into(),
                    ))
                };
                match write_res {
                    Ok(_) => {
                        if let Err(err) = writer.finish()
                            && !worker_cancel.load(Ordering::Acquire)
                        {
                            let _ = tx.send(Err(err.to_string()));
                            (worker_wake)();
                        }
                    }
                    Err(err) => {
                        if !worker_cancel.load(Ordering::Acquire) {
                            let _ = tx.send(Err(err.to_string()));
                            (worker_wake)();
                        }
                    }
                }
                drop(pinned);
            })
            .map_err(failed)?;
        Ok(SnapshotExport {
            point,
            configuration,
            estimated_bytes,
            meta_envelope,
            chunk_size,
            cancel,
            start_tx: Some(start_tx),
            rx: Some(rx),
            thread: Some(thread),
        })
    }

    /// Starts a bounded `O(page_size)` streaming install directly into `gen-<N+1>/` (`1x` write
    /// amplification), holding `CURRENT` unswapped at `commit_gate` until Raft commits the
    /// metadata-only `MsgSnapshot` via [`StateMachine::install_streamed`].
    pub(crate) fn start_staged_install(
        &self,
        at: Point,
        configuration: ConfState,
        meta: SnapshotMeta,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<StagedInstall, Fatal> {
        let marker_bytes = encode_replica_marker_file(
            at,
            &configuration,
            meta.closed_micros,
            self.baseline.declaration().cloned(),
            true,
        )
        .map_err(failed)?;
        let next_gen_hint = self.storage.storage_gen().saturating_add(1);
        let install_rp = AppliedReadPoint {
            applied_index: at.index,
            applied_term: at.term,
            closed_micros: meta.closed_micros.unwrap_or(0),
            mvcc_ts: 0,
            gen_id: next_gen_hint,
        };
        let storage = Arc::clone(&self.storage);
        let dialect = self.dialect;
        let stated = self.stated.clone();
        let baseline_decl = self.baseline.declaration().cloned();
        let worker_conf = configuration.clone();
        let (pipe_tx, pipe_rx) = mpsc::sync_channel(1);
        let (events_tx, events_rx) = mpsc::sync_channel(INSTALL_EVENT_SLOTS);
        let (commit_tx, commit_rx) = mpsc::sync_channel(1);
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let reader_wake = Arc::clone(&wake);
        let worker_wake = Arc::clone(&wake);
        let thread = std::thread::Builder::new()
            .name("amphora-snap-rx".into())
            .spawn(move || {
                let reader = ChunkPipeReader {
                    rx: pipe_rx,
                    events: events_tx.clone(),
                    wake: reader_wake,
                    current: None,
                    eof: false,
                };
                let mut validation_fatal: Option<Fatal> = None;
                let mut gate_aborted = false;
                let res = storage.install_snapshot_validated(
                    reader,
                    Some(install_rp),
                    Some(&marker_bytes),
                    |staged_storage| {
                        let checked = validate_staged_snapshot_generation(
                            staged_storage,
                            dialect,
                            at,
                            &worker_conf,
                            &meta,
                            &stated,
                            baseline_decl.as_ref(),
                        );
                        match checked {
                            Ok(validated) => {
                                if events_tx
                                    .send(InstallEvent::StagedReady(validated))
                                    .is_err()
                                {
                                    gate_aborted = true;
                                    return Err(amphora_engine::LimboError::Interrupt);
                                }
                                (worker_wake)();
                                match commit_rx.recv() {
                                    Ok(true) => Ok(()),
                                    Ok(false) | Err(_) => {
                                        gate_aborted = true;
                                        Err(amphora_engine::LimboError::Interrupt)
                                    }
                                }
                            }
                            Err(fatal) => {
                                validation_fatal = Some(fatal);
                                Err(amphora_engine::LimboError::Constraint(
                                    "snapshot catalog validation failed".into(),
                                ))
                            }
                        }
                    },
                );
                match res {
                    Ok(installed) => {
                        let _ = done_tx.send(Ok(installed));
                    }
                    Err(err) => {
                        let fatal = validation_fatal.unwrap_or_else(|| failed(&err));
                        if !gate_aborted {
                            let _ = events_tx.send(InstallEvent::Failed(err.to_string()));
                            (worker_wake)();
                        }
                        let _ = done_tx.send(Err(fatal));
                    }
                }
            })
            .map_err(failed)?;
        Ok(StagedInstall {
            point: at,
            configuration,
            pipe_tx: Some(pipe_tx),
            events_rx: Some(events_rx),
            commit_gate: Some(commit_tx),
            done_rx: Some(done_rx),
            thread: Some(thread),
        })
    }

    pub(crate) fn arm_staged_install(&mut self, armed: ArmedStagedInstall) {
        self.cancel_armed_install();
        self.armed_install = Some(armed);
    }

    pub(crate) fn cancel_armed_install(&mut self) {
        let _ = self.armed_install.take();
    }

    pub(crate) fn has_armed_install(&self) -> bool {
        self.armed_install.is_some()
    }

    pub(crate) fn last_installed_meta(&self) -> Option<&RestoredSnapshotMeta> {
        self.last_installed_meta.as_ref()
    }

    fn apply_installed_state(
        &mut self,
        at: Point,
        configuration: &ConfState,
        new_gen_id: u64,
        installed_bytes: u64,
        restored: RestoredSnapshotMeta,
        validated: ValidatedSnapshot,
    ) -> Result<(), Fatal> {
        self.db.clear_statement_cache().map_err(failed)?;
        if self.dialect == MachineDialect::Postgres {
            self.db.sync_pg_dialect(true);
            self.db
                .refresh_schema_from_versioned(true)
                .map_err(failed)?;
            self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        }
        self.point = at;
        self.flushed = at;
        self.watermarks.clear();
        self.watermark_gen = new_gen_id;
        self.unflushed_bytes = 0;
        self.opened_bytes = installed_bytes;
        self.last_installed_meta = Some(restored);
        self.take_configuration(configuration);
        self.applied_fences = load_applied_fences(&self.db).map_err(failed)?;
        self.published.sync_range_fences(&self.applied_fences);
        self.applied_schema_fence = load_applied_schema_fence(&self.db).map_err(failed)?;
        self.published.set_schema_fence(
            self.applied_schema_fence.schema_version,
            self.applied_schema_fence.lease_horizon_hlc,
            self.applied_schema_fence.prior_lease_horizon_hlc,
        );
        self.applied_escrow_fences = load_applied_escrow_fences(&self.db).map_err(failed)?;
        self.published
            .sync_escrow_fences(&self.applied_escrow_fences);
        self.applied_owner_escrows = load_applied_owner_escrows(&self.db).map_err(failed)?;
        self.published
            .sync_owner_escrows(&self.applied_owner_escrows);
        let LoadedPgIntentState {
            active: active_intents,
            anchors: intent_anchors,
            done: intent_done,
            done_floors: intent_done_floors,
            committed_floors: intent_committed_floors,
        } = load_pg_intent_state(&self.db).map_err(failed)?;
        self.active_pg_intents = active_intents;
        self.pg_intent_anchors = intent_anchors;
        self.pg_intent_done = intent_done;
        self.pg_intent_done_floors = intent_done_floors;
        self.pg_intent_committed_floors = intent_committed_floors;
        self.recent_committed_writes.clear();
        self.recent_committed_bytes = 0;
        self.recent_committed_floor = at.index;
        self.published.sync_pg_intents(
            &self.active_pg_intents,
            &self.pg_intent_anchors,
            &self.pg_intent_done,
            &self.pg_intent_done_floors,
            &self.pg_intent_committed_floors,
        );
        self.load_roots();
        self.configuration_at = at.index;
        self.baseline.completed();
        self.class = validated.class;
        self.bound = validated.bound;
        if let Some(bound) = self.bound {
            self.members.fetch_max(bound, Ordering::AcqRel);
        }
        self.time = validated.time;
        self.pitr_state = validated.pitr_state;
        self.pitr_history = validated.pitr_history;
        self.last_data_term = if self.pitr_state.last_data_index > 0 {
            at.term
        } else {
            0
        };
        self.prev_term_data_index = 0;
        self.hold_to_class()?;
        self.publish_read_point(self.storage.latest_sealed());
        #[cfg(test)]
        self.record_digest(at.index)?;
        Ok(())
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
        if self.dialect == MachineDialect::Sqlite {
            unproven_floor(&self.db).map_err(|e| crate::database::refused(&e))?;
        }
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
        let conn = self.db.reader()?;
        conn.set_deferred_sync();
        Ok(conn)
    }

    /// The image this member's group is declared to have taken, if any, as it was opened with it.
    pub(crate) fn declaration(&self) -> Option<&api::replication::Bootstrap> {
        self.baseline.declaration()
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
                        later: Vec::new(),
                        route_fences: Vec::new(),
                        set_range_fences: Vec::new(),
                        pg_intent: None,
                        expected_schema_version: None,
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
        #[cfg(test)]
        {
            self.asked = self.asked.saturating_add(1);
        }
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

    /// Reads the bookkeeping tables' root tree IDs again, where they may have moved: an installed
    /// image, a seed, a schema change.
    fn load_roots(&mut self) {
        self.meta_roots = load_meta_roots(&self.db);
        self.internal_trees = load_internal_trees(&self.db);
        self.floor_trees = load_trees(&self.db, &floor::TABLES);
        if self.dialect == MachineDialect::Postgres {
            self.pg_databases_trees =
                load_trees(&self.db, &[crate::postgres::host::CATALOG_TABLE_NAME]);
        }
        if !self.applied_fences.is_empty() {
            self.fenced_trees = build_fenced_trees(&self.db, self.dialect, &self.applied_fences);
        }
        self.changed();
    }

    /// Validates `prepared`'s explicit `route_fences` AND every op's `(table_id, key_position)`
    /// against this group's durably applied range fences (`AC-T1.14.3`, closing B6 + colocated
    /// multi-table commits + first-split delayed `epoch == 0` writes).
    ///
    /// Fast path: caller checks `!self.applied_fences.is_empty()` first so unsplit DBs pay one
    /// branch and zero heap allocations.
    fn has_user_ops(&self, ops: &[Op]) -> bool {
        use amphora_engine::storage::versioned::redo::HEADER_DELTA_TREE;
        ops.iter().any(|op| {
            let tree = match op {
                Op::Put { tree, .. }
                | Op::Remove { tree, .. }
                | Op::EscrowAdd { tree, .. }
                | Op::Made { tree }
                | Op::Dropped { tree }
                | Op::Ordered { tree, .. } => *tree,
                Op::Header(_) | Op::EpochSeal { .. } => return false,
            };
            tree != HEADER_DELTA_TREE
                && !self.internal_trees.contains(&tree)
                && !self.pg_databases_trees.contains(&tree)
        })
    }

    /// Validates `expected_schema_version` against this group's durably applied F1 schema version
    /// (`AC-T1.14.5`, "no statement runs on two schemas"):
    /// - Fast path: `self.applied_schema_fence.schema_version == 0 && expected.is_none()` -> `Ok`.
    /// - Explicit `Some(v)` must exactly match `self.applied_schema_fence.schema_version` (and
    ///   surfaces window violation when `|v - applied| > 1`).
    /// - When `self.applied_schema_fence.schema_version > 0`, a missing (`None`) version on a
    ///   user-data mutation (`has_user_writes`) is treated as version `0` and refused fail-closed.
    fn validate_expected_schema_version(
        &self,
        expected: Option<u64>,
        has_user_writes: bool,
    ) -> Result<(), Refusal> {
        let applied = self.applied_schema_fence.schema_version;
        match expected {
            None if applied == 0 => Ok(()),
            None if !has_user_writes => Ok(()),
            None => Err(stale_schema_refusal(format!(
                "write carries no schema version (0) against shard applied schema version {applied}"
            ))),
            Some(exp) if exp == applied => Ok(()),
            Some(exp) => {
                if !crate::schema_f1::SchemaLease::within_two_version_window(exp, applied) {
                    Err(stale_schema_refusal(format!(
                        "schema version {exp} violates F1 two-version window against shard version {applied}"
                    )))
                } else {
                    Err(stale_schema_refusal(format!(
                        "stale schema version {exp} against shard applied schema version {applied}"
                    )))
                }
            }
        }
    }

    fn validate_prepared_range_fences(&self, prepared: &Prepared) -> Result<(), Refusal> {
        self.validate_ops_range_fences(&prepared.route_fences, &prepared.ops)
    }

    /// Validates every `CheckEscrowFence` guard carried on a local escrow add proposal against
    /// this group's durably applied `applied_escrow_fences` (`AC-T1.14.7`).
    ///
    /// Fast path: zero work when `ops` is empty or `self.applied_escrow_fences` is empty.
    fn validate_escrow_fences(&self, ops: &[RangeFenceOp]) -> Result<(), Refusal> {
        if ops.is_empty() || self.applied_escrow_fences.is_empty() {
            return Ok(());
        }
        for op in ops {
            if let RangeFenceOp::CheckEscrowFence {
                table_id,
                pk_key,
                col_name,
                epoch,
            } = op
            {
                let key = (*table_id, pk_key.clone(), col_name.to_ascii_lowercase());
                if let Some(&min_epoch) = self.applied_escrow_fences.get(&key)
                    && *epoch < min_epoch
                {
                    return Err(stale_range_refusal(format!(
                        "escrow fence rejected stale add on table {table_id} pk={pk_key} col={col_name} epoch {epoch} < min_epoch {min_epoch}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn validate_ops_range_fences(
        &self,
        route_fences: &[RouteFence],
        ops: &[Op],
    ) -> Result<(), Refusal> {
        // 1. Validate EVERY explicit `RouteFence`.
        for fence in route_fences {
            match self.applied_fences.get(&fence.table_id) {
                Some(applied) => {
                    if applied.epoch != fence.epoch || applied.span != Some(fence.span) {
                        return Err(stale_range_refusal(format!(
                            "table {} route fence ({:?}, {:?}) disagrees with applied ({:?}, {:?})",
                            fence.table_id, fence.span, fence.epoch, applied.span, applied.epoch
                        )));
                    }
                }
                None => {
                    if fence.epoch != TableRangeEpoch::default() {
                        return Err(stale_range_refusal(format!(
                            "table {} expects applied fence ({:?}, {:?}) but group holds no fence",
                            fence.table_id, fence.span, fence.epoch
                        )));
                    }
                }
            }
        }

        // 2. Validate EVERY op touching a fenced table: any touched fenced table absent from
        // `route_fences` is treated as `epoch == (0, 0)` (unsplit), and every primary-table key
        // position must lie inside the group's durably applied owned span. When sentinel
        // `table_id == 0` carries an active `fenced_span`, reject any non-keyed (`KeyMap::Local`)
        // user write so draining local holders cannot accept late writes before retirement.
        let local_drain_fenced = self
            .applied_fences
            .get(&0)
            .is_some_and(|f| f.fenced_span.is_some());
        for op in ops {
            let (tree, key_bytes, put_value) = match op {
                Op::Put { tree, key, value } => (*tree, key.as_slice(), Some(value.as_slice())),
                Op::Remove { tree, key } | Op::EscrowAdd { tree, key, .. } => {
                    (*tree, key.as_slice(), None)
                }
                _ => continue,
            };
            let Some(info) = self.fenced_trees.get(&tree) else {
                if local_drain_fenced
                    && tree != 1
                    && tree != amphora_engine::storage::versioned::redo::HEADER_DELTA_TREE
                    && !self.internal_trees.contains(&tree)
                {
                    return Err(stale_range_refusal(
                        "group is draining KeyMap::Local rows; route local writes to home"
                            .to_owned(),
                    ));
                }
                continue;
            };
            let Some(applied) = self.applied_fences.get(&info.table_id) else {
                continue;
            };
            if local_drain_fenced && matches!(applied.key_map, Some(KeyMap::Local)) {
                return Err(stale_range_refusal(
                    "group is draining KeyMap::Local rows; route local writes to home".to_owned(),
                ));
            }
            let carried = route_fences.iter().find(|f| f.table_id == info.table_id);
            match carried {
                None => {
                    let unsplit = TableRangeEpoch::default();
                    if applied.epoch != unsplit || applied.span.is_none() {
                        return Err(stale_range_refusal(format!(
                            "delayed unsplit write (epoch 0) on fenced table {} (applied {:?}, {:?})",
                            info.table_id, applied.span, applied.epoch
                        )));
                    }
                }
                Some(rf) => {
                    if applied.epoch != rf.epoch || applied.span != Some(rf.span) {
                        return Err(stale_range_refusal(format!(
                            "table {} route fence ({:?}, {:?}) disagrees with applied ({:?}, {:?})",
                            info.table_id, rf.span, rf.epoch, applied.span, applied.epoch
                        )));
                    }
                }
            }
            let Some(owned_span) = applied.span else {
                return Err(stale_range_refusal(format!(
                    "table {} span is fenced/released on this group",
                    info.table_id
                )));
            };
            if info.is_primary_table
                && let Some(key_map) = applied.key_map.as_ref()
                && !matches!(key_map, KeyMap::Local)
            {
                let pos = self
                    .extract_op_key_pos(info, key_map, tree, key_bytes, put_value)
                    .ok_or_else(|| {
                        stale_range_refusal(format!(
                            "could not verify key position on fenced table {}",
                            info.table_id
                        ))
                    })?;
                if applied.fenced_span.is_some_and(|fs| fs.contains(pos)) {
                    return Err(stale_range_refusal(format!(
                        "table {} key position {pos} lies in cutover-fenced span {:?}",
                        info.table_id, applied.fenced_span
                    )));
                }
                if !owned_span.contains(pos) {
                    return Err(stale_range_refusal(format!(
                        "table {} key position {pos} lies outside applied owned span {:?}",
                        info.table_id, owned_span
                    )));
                }
            }
        }
        Ok(())
    }

    /// Validates `PgIntentOp::Commit` materialization against durably applied owned spans
    /// (`Holding::owned` invariant, `AC-T1.14.6`/`AC-T1.14.8`): `PgIntentOp::Stage` already
    /// validated exact `(span, epoch)` and `fenced_span` before accepting the intent into
    /// `active_pg_intents`. Once the anchor commits, materializing staged ops MUST succeed across
    /// both `SetSubSpanFence` pre-tail intent drains and post-flip surviving-span `SetRangeFence`
    /// epoch bumps, while still failing closed if any primary-table key is no longer owned.
    fn validate_committed_intent_owned_spans(&self, ops: &[Op]) -> Result<(), Refusal> {
        for op in ops {
            let (tree, key_bytes, put_value) = match op {
                Op::Put { tree, key, value } => (*tree, key.as_slice(), Some(value.as_slice())),
                Op::Remove { tree, key } | Op::EscrowAdd { tree, key, .. } => {
                    (*tree, key.as_slice(), None)
                }
                _ => continue,
            };
            let Some(info) = self.fenced_trees.get(&tree) else {
                continue;
            };
            let Some(applied) = self.applied_fences.get(&info.table_id) else {
                continue;
            };
            let Some(owned_span) = applied.span else {
                return Err(stale_range_refusal(format!(
                    "table {} span is fenced/released on this group",
                    info.table_id
                )));
            };
            if info.is_primary_table
                && let Some(key_map) = applied.key_map.as_ref()
                && !matches!(key_map, KeyMap::Local)
            {
                let pos = self
                    .extract_op_key_pos(info, key_map, tree, key_bytes, put_value)
                    .ok_or_else(|| {
                        stale_range_refusal(format!(
                            "could not verify key position on fenced table {}",
                            info.table_id
                        ))
                    })?;
                if !owned_span.contains(pos) {
                    return Err(stale_range_refusal(format!(
                        "table {} key position {pos} lies outside applied owned span {:?}",
                        info.table_id, owned_span
                    )));
                }
            }
        }
        Ok(())
    }

    /// Validates an internal `ReshardMaintenance` import or post-flip garbage sweep proposal
    /// (`Holding::garbage` invariant: sweeps NEVER delete a currently owned key; imports ONLY
    /// touch keys inside `allowed_span` / `incoming_span`; `AC-T1.14.6`).
    fn validate_reshard_maintenance_ops(
        &self,
        table_id: u32,
        allowed_span: Span,
        ops: &[Op],
    ) -> Result<(), Refusal> {
        let Some(applied) = self.applied_fences.get(&table_id) else {
            return Ok(());
        };
        let Some(key_map) = applied.key_map.as_ref() else {
            return Ok(());
        };
        if matches!(key_map, KeyMap::Local) {
            return Ok(());
        }
        for op in ops {
            let (tree, key_bytes, put_value, is_remove) = match op {
                Op::Put { tree, key, value } => {
                    (*tree, key.as_slice(), Some(value.as_slice()), false)
                }
                Op::Remove { tree, key } => (*tree, key.as_slice(), None, true),
                _ => continue,
            };
            let Some(info) = self.fenced_trees.get(&tree) else {
                continue;
            };
            if info.table_id != table_id || !info.is_primary_table {
                continue;
            }
            let pos = self
                .extract_op_key_pos(info, key_map, tree, key_bytes, put_value)
                .ok_or_else(|| {
                    stale_range_refusal(format!(
                        "could not verify reshard maintenance key position on table {table_id}"
                    ))
                })?;
            if !allowed_span.contains(pos) {
                return Err(stale_range_refusal(format!(
                    "reshard maintenance key position {pos} lies outside allowed span {allowed_span:?}"
                )));
            }
            if is_remove {
                // `Holding::garbage`: a sweep NEVER deletes a key this group owns!
                if applied.span.is_some_and(|owned| owned.contains(pos)) {
                    return Err(stale_range_refusal(format!(
                        "reshard sweep refused: table {table_id} key position {pos} is still owned"
                    )));
                }
            } else if applied.span.is_some_and(|owned| owned.contains(pos))
                && !applied.incoming_span.is_some_and(|inc| inc.contains(pos))
            {
                return Err(stale_range_refusal(format!(
                    "reshard import refused: table {table_id} key position {pos} conflicts with owned span"
                )));
            }
        }
        Ok(())
    }

    fn collect_written_keys(&self, ops: &[Op]) -> Vec<(u64, Vec<u8>)> {
        use amphora_engine::storage::versioned::redo::HEADER_DELTA_TREE;
        let mut out = Vec::new();
        for op in ops {
            match op {
                Op::Put { tree, key, .. }
                | Op::Remove { tree, key }
                | Op::EscrowAdd { tree, key, .. }
                    if *tree != HEADER_DELTA_TREE && !self.internal_trees.contains(tree) =>
                {
                    out.push((*tree, key.clone()));
                }
                _ => {}
            }
        }
        out
    }

    fn record_committed_writes(&mut self, index: u64, ops: &[Op]) {
        if self.applied_fences.is_empty()
            && self.active_pg_intents.is_empty()
            && self.pg_intent_anchors.is_empty()
            && self.pg_intent_done.is_empty()
            && self.pg_intent_done_floors.is_empty()
            && self.pg_intent_committed_floors.is_empty()
        {
            return;
        }
        let keys = self.collect_written_keys(ops);
        if keys.is_empty() {
            return;
        }
        let bytes = keys.iter().fold(
            std::mem::size_of::<CommittedWriteRecord>(),
            |acc, (_, k)| {
                acc.saturating_add(std::mem::size_of::<(u64, Vec<u8>)>())
                    .saturating_add(k.len())
            },
        );
        self.recent_committed_bytes = self.recent_committed_bytes.saturating_add(bytes);
        self.recent_committed_writes
            .push_back(CommittedWriteRecord { index, keys, bytes });
        while self.recent_committed_bytes > COMMAND_BYTES {
            let Some(oldest) = self.recent_committed_writes.pop_front() else {
                break;
            };
            self.recent_committed_bytes = self.recent_committed_bytes.saturating_sub(oldest.bytes);
            self.recent_committed_floor = self.recent_committed_floor.max(oldest.index);
        }
    }

    fn check_ops_against_active_pg_intents(
        &self,
        self_txn: Option<PgIntentTxnId>,
        ops: &[Op],
        read_set: Option<&readsets::LogicalReadSet>,
        validate_reads: bool,
    ) -> Result<(), Refusal> {
        if self.active_pg_intents.is_empty() {
            return Ok(());
        }
        let own_writes = self.collect_written_keys(ops);
        for (&holder_txn, holder) in &self.active_pg_intents {
            if Some(holder_txn) == self_txn {
                continue;
            }
            let holder_writes = holder.written_keys();
            // 1. Write-write conflict (our writes vs holder's writes).
            for (wt, wk) in &own_writes {
                if holder_writes
                    .iter()
                    .any(|(ht, hk)| ht == wt && *hk == wk.as_slice())
                {
                    return Err(encode_pg_intent_conflict(&PgIntentConflict {
                        holder_txn,
                        anchor_group: holder.anchor_group,
                        holder_priority: holder.priority,
                        tree: *wt,
                        key: wk.clone(),
                    }));
                }
                // 2. Write vs holder's SERIALIZABLE read lock (`validate_reads`).
                if holder.validate_reads
                    && let Some(h_rs) = holder.read_set.as_ref()
                {
                    let key_hit = h_rs
                        .read_keys
                        .iter()
                        .any(|(rt, rk)| rt == wt && rk.as_slice() == wk.as_slice());
                    let range_hit = h_rs.read_ranges.iter().any(|r| {
                        r.tree == *wt
                            && readsets::range_hits_key(r, wk, self.tree_is_byte_order(*wt))
                    });
                    if key_hit || range_hit {
                        return Err(encode_pg_intent_conflict(&PgIntentConflict {
                            holder_txn,
                            anchor_group: holder.anchor_group,
                            holder_priority: holder.priority,
                            tree: *wt,
                            key: wk.clone(),
                        }));
                    }
                }
            }
            // 3. Our SERIALIZABLE read-set vs holder's active write intents.
            if validate_reads && let Some(own_rs) = read_set {
                for &(ht, hk) in &holder_writes {
                    if self.internal_trees.contains(&ht) {
                        continue;
                    }
                    let key_hit = own_rs
                        .read_keys
                        .iter()
                        .any(|(rt, rk)| *rt == ht && rk.as_slice() == hk);
                    let range_hit = own_rs.read_ranges.iter().any(|r| {
                        r.tree == ht && readsets::range_hits_key(r, hk, self.tree_is_byte_order(ht))
                    });
                    if key_hit || range_hit {
                        return Err(encode_pg_intent_conflict(&PgIntentConflict {
                            holder_txn,
                            anchor_group: holder.anchor_group,
                            holder_priority: holder.priority,
                            tree: ht,
                            key: hk.to_vec(),
                        }));
                    }
                }
            }
        }
        Ok(())
    }

    fn check_stage_isolation_history(
        &self,
        ops: &[Op],
        read_set: Option<&readsets::LogicalReadSet>,
        base_index: u64,
        snapshot_index: u64,
        validate_reads: bool,
    ) -> Result<(), Refusal> {
        let write_since = if snapshot_index > 0 {
            if base_index > 0 {
                snapshot_index.min(base_index)
            } else {
                snapshot_index
            }
        } else {
            base_index
        };
        let own_writes = self.collect_written_keys(ops);
        let check_writes = write_since > 0 && !own_writes.is_empty();
        let check_reads = validate_reads
            && snapshot_index > 0
            && read_set.is_some_and(|rs| !rs.read_keys.is_empty() || !rs.read_ranges.is_empty());
        if !check_writes && !check_reads {
            return Ok(());
        }
        if check_writes && write_since < self.recent_committed_floor {
            return Err(pg_intent_serialization_refusal(
                "could not serialize access due to concurrent update (history window evicted)"
                    .to_owned(),
            ));
        }
        if check_reads && snapshot_index < self.recent_committed_floor {
            return Err(pg_intent_serialization_refusal(
                "could not serialize access due to read/write dependencies (history window evicted)"
                    .to_owned(),
            ));
        }
        for rec in &self.recent_committed_writes {
            if check_writes && rec.index > write_since {
                for (wt, wk) in &own_writes {
                    if rec
                        .keys
                        .iter()
                        .any(|(ct, ck)| ct == wt && ck.as_slice() == wk.as_slice())
                    {
                        return Err(pg_intent_serialization_refusal(
                            "could not serialize access due to concurrent update".to_owned(),
                        ));
                    }
                }
            }
            if check_reads
                && rec.index > snapshot_index
                && let Some(rs) = read_set
            {
                for (ct, ck) in &rec.keys {
                    let key_hit = rs
                        .read_keys
                        .iter()
                        .any(|(rt, rk)| rt == ct && rk.as_slice() == ck.as_slice());
                    let range_hit = rs.read_ranges.iter().any(|r| {
                        r.tree == *ct
                            && readsets::range_hits_key(r, ck, self.tree_is_byte_order(*ct))
                    });
                    if key_hit || range_hit {
                        return Err(pg_intent_serialization_refusal(
                            "could not serialize access due to read/write dependencies among transactions"
                                .to_owned(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn evicted_outcome_for(&self, txn: PgIntentTxnId) -> Option<PgIntentOutcome> {
        evicted_outcome_from_floors(
            self.pg_intent_done_floors.get(&txn.coordinator).copied(),
            self.pg_intent_committed_floors
                .get(&txn.coordinator)
                .copied(),
            (txn.epoch, txn.seq),
        )
    }

    fn plan_done_evictions(&self, inserting: PgIntentTxnId) -> DoneEvictionPlan {
        let cap = pg_intent_done_cap();
        let next_len = if self.pg_intent_done.contains_key(&inserting) {
            self.pg_intent_done.len()
        } else {
            self.pg_intent_done.len().saturating_add(1)
        };
        if next_len <= cap {
            return DoneEvictionPlan {
                evict_done: Vec::new(),
                aborted_floor_updates: Vec::new(),
                committed_floor_updates: Vec::new(),
            };
        }
        // `self.pg_intent_done` is sorted by `(coordinator, epoch, seq)`. Evict oldest entries
        // per coordinator ONLY when the entry can be absorbed contiguously into that coordinator's
        // ordered `(aborted_floor, committed_floor)` without skipping any unseen gap or losing its
        // outcome (`B6`, `data-structures-first`, `safe-to-rerun`).
        let mut by_coord: BTreeMap<u64, VecDeque<(u64, PgIntentTxnId, PgIntentOutcome)>> =
            BTreeMap::new();
        for (&txn, &(outcome, idx)) in &self.pg_intent_done {
            if txn != inserting {
                by_coord
                    .entry(txn.coordinator)
                    .or_default()
                    .push_back((idx, txn, outcome));
            }
        }
        let drop_count = next_len.saturating_sub(cap);
        let mut evict_done = Vec::with_capacity(drop_count);
        let mut updated_aborted: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        let mut updated_committed: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        for _ in 0..drop_count {
            let best_coord = by_coord
                .iter()
                .filter_map(|(&coord, queue)| {
                    let &(idx, txn, outcome) = queue.front()?;
                    let cur_aborted = updated_aborted
                        .get(&coord)
                        .copied()
                        .or_else(|| self.pg_intent_done_floors.get(&coord).copied())
                        .unwrap_or((0, 0));
                    let cur_committed = updated_committed
                        .get(&coord)
                        .copied()
                        .or_else(|| self.pg_intent_committed_floors.get(&coord).copied())
                        .unwrap_or((0, 0));
                    let next_floors = try_absorb_done_into_floors(
                        cur_aborted,
                        cur_committed,
                        (txn.epoch, txn.seq),
                        outcome,
                    )?;
                    Some((idx, txn, coord, next_floors))
                })
                .min_by_key(|&(idx, txn, coord, _)| (idx, txn, coord));
            let Some((_, dead_txn, coord, (next_a, next_c))) = best_coord else {
                break;
            };
            let _ = by_coord.get_mut(&coord).and_then(VecDeque::pop_front);
            if by_coord.get(&coord).is_some_and(VecDeque::is_empty) {
                by_coord.remove(&coord);
            }
            evict_done.push(dead_txn);
            let prev_a = updated_aborted
                .get(&coord)
                .copied()
                .or_else(|| self.pg_intent_done_floors.get(&coord).copied())
                .unwrap_or((0, 0));
            let prev_c = updated_committed
                .get(&coord)
                .copied()
                .or_else(|| self.pg_intent_committed_floors.get(&coord).copied())
                .unwrap_or((0, 0));
            if next_a != prev_a {
                updated_aborted.insert(coord, next_a);
            }
            if next_c != prev_c {
                updated_committed.insert(coord, next_c);
            }
        }
        let aborted_floor_updates = updated_aborted
            .into_iter()
            .map(|(coord, (max_epoch, max_seq))| (coord, max_epoch, max_seq))
            .collect();
        let committed_floor_updates = updated_committed
            .into_iter()
            .map(|(coord, (max_epoch, max_seq))| (coord, max_epoch, max_seq))
            .collect();
        DoneEvictionPlan {
            evict_done,
            aborted_floor_updates,
            committed_floor_updates,
        }
    }

    fn evaluate_pg_intent_op(
        &self,
        at: Point,
        prepared: &Prepared,
        intent_op: &PgIntentOp,
    ) -> Result<(Vec<Op>, Option<PgIntentPersistPlan>), Refusal> {
        match intent_op {
            PgIntentOp::Stage {
                txn,
                anchor_group,
                priority,
                commit_ts,
                staging_participants,
                validate_reads,
                snapshot_index,
            } => {
                if let Some(&(done, _)) = self.pg_intent_done.get(txn) {
                    return Err(pg_intent_late_refusal(*txn, done));
                }
                if let Some(PgAnchorStatus::Aborted) = self.pg_intent_anchors.get(txn) {
                    return Err(pg_intent_late_refusal(*txn, PgIntentOutcome::Aborted));
                }
                if self.active_pg_intents.contains_key(txn) {
                    // Idempotent duplicate `Stage` retry for the same transaction.
                    return Ok((Vec::new(), None));
                }
                if let Some(evicted_outcome) = self.evicted_outcome_for(*txn) {
                    return Err(pg_intent_late_refusal(*txn, evicted_outcome));
                }
                if !self.applied_fences.is_empty() {
                    self.validate_ops_range_fences(&prepared.route_fences, &prepared.ops)?;
                }
                if !prepared.set_range_fences.is_empty() {
                    self.validate_escrow_fences(&prepared.set_range_fences)?;
                }
                if self.applied_schema_fence.schema_version != 0
                    || prepared.expected_schema_version.is_some()
                {
                    let has_user_writes = self.has_user_ops(&prepared.ops);
                    self.validate_expected_schema_version(
                        prepared.expected_schema_version,
                        has_user_writes,
                    )?;
                }
                self.check_ops_against_active_pg_intents(
                    Some(*txn),
                    &prepared.ops,
                    prepared.read_set.as_ref(),
                    *validate_reads,
                )?;
                self.check_stage_isolation_history(
                    &prepared.ops,
                    prepared.read_set.as_ref(),
                    prepared.base_index,
                    *snapshot_index,
                    *validate_reads,
                )?;
                let wire_ops: Vec<WireOp> = prepared
                    .ops
                    .iter()
                    .map(WireOp::try_from)
                    .collect::<Result<_, _>>()?;
                let stored = StoredPgIntent {
                    txn: *txn,
                    anchor_group: *anchor_group,
                    priority: *priority,
                    commit_ts: *commit_ts,
                    validate_reads: *validate_reads,
                    ops: wire_ops,
                    header_delta: prepared.header_delta.map(WireHeaderDelta::from),
                    route_fences: prepared.route_fences.clone(),
                    read_set: prepared.read_set.clone(),
                    expected_schema_version: prepared.expected_schema_version,
                };
                let anchor = staging_participants
                    .as_ref()
                    .map(|parts| PgAnchorStatus::Staging {
                        participants: parts.clone(),
                        commit_ts: *commit_ts,
                    });
                // NEVER apply `prepared.ops` to visible user tables during `Stage`!
                Ok((
                    Vec::new(),
                    Some(PgIntentPersistPlan::Stage {
                        stored: Box::new(stored),
                        anchor,
                    }),
                ))
            }
            PgIntentOp::Commit {
                txn,
                commit_ts,
                finalize_anchor,
            } => {
                if let Some(&(done, _)) = self.pg_intent_done.get(txn) {
                    if done != PgIntentOutcome::Committed {
                        return Err(pg_intent_decision_mismatch_refusal(format!(
                            "cannot commit transaction {txn:?} already decided {done:?}"
                        )));
                    }
                    let anchor_update = if *finalize_anchor {
                        match self.pg_intent_anchors.get(txn) {
                            Some(PgAnchorStatus::Committed { .. }) => None,
                            Some(PgAnchorStatus::Aborted) => {
                                return Err(pg_intent_decision_mismatch_refusal(format!(
                                    "anchor for {txn:?} is Aborted, cannot finalize Committed"
                                )));
                            }
                            Some(PgAnchorStatus::Staging { .. }) | None => {
                                Some(PgAnchorStatus::Committed {
                                    commit_ts: *commit_ts,
                                })
                            }
                        }
                    } else {
                        None
                    };
                    let plan = anchor_update
                        .map(|anchor| PgIntentPersistPlan::AnchorOnly { txn: *txn, anchor });
                    return Ok((Vec::new(), plan));
                }
                let anchor = if *finalize_anchor {
                    match self.pg_intent_anchors.get(txn) {
                        Some(PgAnchorStatus::Aborted) => {
                            return Err(pg_intent_decision_mismatch_refusal(format!(
                                "anchor for {txn:?} is already Aborted, cannot commit"
                            )));
                        }
                        _ => Some(PgAnchorStatus::Committed {
                            commit_ts: *commit_ts,
                        }),
                    }
                } else {
                    None
                };
                if !self.active_pg_intents.contains_key(txn)
                    && let Some(evicted) = self.evicted_outcome_for(*txn)
                {
                    if evicted != PgIntentOutcome::Committed {
                        return Err(pg_intent_decision_mismatch_refusal(format!(
                            "cannot commit transaction {txn:?} already decided {evicted:?}"
                        )));
                    }
                    let plan =
                        anchor.map(|anchor| PgIntentPersistPlan::AnchorOnly { txn: *txn, anchor });
                    return Ok((Vec::new(), plan));
                }
                let materialized_ops = if let Some(stored) = self.active_pg_intents.get(txn) {
                    let ops: Vec<Op> = stored.ops.iter().cloned().map(Op::from).collect();
                    if !self.applied_fences.is_empty() {
                        self.validate_committed_intent_owned_spans(&ops)?;
                    }
                    ops
                } else {
                    Vec::new()
                };
                let eviction = self.plan_done_evictions(*txn);
                Ok((
                    materialized_ops,
                    Some(PgIntentPersistPlan::Resolve {
                        txn: *txn,
                        outcome: PgIntentOutcome::Committed,
                        applied_index: at.index,
                        anchor,
                        eviction,
                    }),
                ))
            }
            PgIntentOp::Abort {
                txn,
                finalize_anchor,
            } => {
                if let Some(&(done, _)) = self.pg_intent_done.get(txn) {
                    if done != PgIntentOutcome::Aborted {
                        return Err(pg_intent_decision_mismatch_refusal(format!(
                            "cannot abort transaction {txn:?} already decided {done:?}"
                        )));
                    }
                    let anchor_update = if *finalize_anchor {
                        match self.pg_intent_anchors.get(txn) {
                            Some(PgAnchorStatus::Aborted) => None,
                            Some(PgAnchorStatus::Committed { .. }) => {
                                return Err(pg_intent_decision_mismatch_refusal(format!(
                                    "anchor for {txn:?} is Committed, cannot finalize Aborted"
                                )));
                            }
                            Some(PgAnchorStatus::Staging { .. }) | None => {
                                Some(PgAnchorStatus::Aborted)
                            }
                        }
                    } else {
                        None
                    };
                    let plan = anchor_update
                        .map(|anchor| PgIntentPersistPlan::AnchorOnly { txn: *txn, anchor });
                    return Ok((Vec::new(), plan));
                }
                let anchor = if *finalize_anchor {
                    match self.pg_intent_anchors.get(txn) {
                        Some(PgAnchorStatus::Committed { .. }) => {
                            return Err(pg_intent_decision_mismatch_refusal(format!(
                                "anchor for {txn:?} is already Committed, cannot abort"
                            )));
                        }
                        _ => Some(PgAnchorStatus::Aborted),
                    }
                } else {
                    None
                };
                if !self.active_pg_intents.contains_key(txn)
                    && let Some(evicted) = self.evicted_outcome_for(*txn)
                {
                    if evicted != PgIntentOutcome::Aborted {
                        return Err(pg_intent_decision_mismatch_refusal(format!(
                            "cannot abort transaction {txn:?} already decided {evicted:?}"
                        )));
                    }
                    let plan =
                        anchor.map(|anchor| PgIntentPersistPlan::AnchorOnly { txn: *txn, anchor });
                    return Ok((Vec::new(), plan));
                }
                let eviction = self.plan_done_evictions(*txn);
                Ok((
                    Vec::new(),
                    Some(PgIntentPersistPlan::Resolve {
                        txn: *txn,
                        outcome: PgIntentOutcome::Aborted,
                        applied_index: at.index,
                        anchor,
                        eviction,
                    }),
                ))
            }
            PgIntentOp::DecideAnchor {
                txn,
                outcome,
                commit_ts,
            } => {
                let desired = match outcome {
                    PgIntentOutcome::Committed => PgAnchorStatus::Committed {
                        commit_ts: *commit_ts,
                    },
                    PgIntentOutcome::Aborted => PgAnchorStatus::Aborted,
                };
                match self.pg_intent_anchors.get(txn) {
                    Some(PgAnchorStatus::Committed { .. })
                        if *outcome == PgIntentOutcome::Committed =>
                    {
                        Ok((Vec::new(), None))
                    }
                    Some(PgAnchorStatus::Aborted) if *outcome == PgIntentOutcome::Aborted => {
                        Ok((Vec::new(), None))
                    }
                    Some(
                        existing @ (PgAnchorStatus::Committed { .. } | PgAnchorStatus::Aborted),
                    ) => Err(pg_intent_decision_mismatch_refusal(format!(
                        "anchor for {txn:?} already decided {existing:?}, refusing {outcome:?}"
                    ))),
                    Some(PgAnchorStatus::Staging { .. }) | None => Ok((
                        Vec::new(),
                        Some(PgIntentPersistPlan::AnchorOnly {
                            txn: *txn,
                            anchor: desired,
                        }),
                    )),
                }
            }
            PgIntentOp::Prevent { txn } => {
                if self.active_pg_intents.contains_key(txn) {
                    return Ok((Vec::new(), None));
                }
                if let Some(&(done, _)) = self.pg_intent_done.get(txn) {
                    return match done {
                        PgIntentOutcome::Committed | PgIntentOutcome::Aborted => {
                            Ok((Vec::new(), None))
                        }
                    };
                }
                if self.evicted_outcome_for(*txn).is_some() {
                    return Ok((Vec::new(), None));
                }
                let eviction = self.plan_done_evictions(*txn);
                Ok((
                    Vec::new(),
                    Some(PgIntentPersistPlan::PreventAbort {
                        txn: *txn,
                        applied_index: at.index,
                        eviction,
                    }),
                ))
            }
        }
    }

    fn apply_pg_intent_plan_in_memory(&mut self, plan: PgIntentPersistPlan) {
        match plan {
            PgIntentPersistPlan::Stage { stored, anchor } => {
                let txn = stored.txn;
                self.active_pg_intents.insert(txn, *stored);
                if let Some(status) = anchor {
                    self.pg_intent_anchors.insert(txn, status);
                }
            }
            PgIntentPersistPlan::Resolve {
                txn,
                outcome,
                applied_index,
                anchor,
                eviction,
            } => {
                self.active_pg_intents.remove(&txn);
                for dead in eviction.evict_done {
                    self.pg_intent_done.remove(&dead);
                }
                for (coord, max_epoch, max_seq) in eviction.aborted_floor_updates {
                    let entry = self.pg_intent_done_floors.entry(coord).or_insert((0, 0));
                    *entry = (*entry).max((max_epoch, max_seq));
                }
                for (coord, max_epoch, max_seq) in eviction.committed_floor_updates {
                    let entry = self
                        .pg_intent_committed_floors
                        .entry(coord)
                        .or_insert((0, 0));
                    *entry = (*entry).max((max_epoch, max_seq));
                }
                self.pg_intent_done.insert(txn, (outcome, applied_index));
                if let Some(status) = anchor {
                    self.pg_intent_anchors.insert(txn, status);
                }
            }
            PgIntentPersistPlan::AnchorOnly { txn, anchor } => {
                self.pg_intent_anchors.insert(txn, anchor);
            }
            PgIntentPersistPlan::PreventAbort {
                txn,
                applied_index,
                eviction,
            } => {
                for dead in eviction.evict_done {
                    self.pg_intent_done.remove(&dead);
                }
                for (coord, max_epoch, max_seq) in eviction.aborted_floor_updates {
                    let entry = self.pg_intent_done_floors.entry(coord).or_insert((0, 0));
                    *entry = (*entry).max((max_epoch, max_seq));
                }
                for (coord, max_epoch, max_seq) in eviction.committed_floor_updates {
                    let entry = self
                        .pg_intent_committed_floors
                        .entry(coord)
                        .or_insert((0, 0));
                    *entry = (*entry).max((max_epoch, max_seq));
                }
                self.pg_intent_done
                    .insert(txn, (PgIntentOutcome::Aborted, applied_index));
            }
        }
        self.published.sync_pg_intents(
            &self.active_pg_intents,
            &self.pg_intent_anchors,
            &self.pg_intent_done,
            &self.pg_intent_done_floors,
            &self.pg_intent_committed_floors,
        );
    }

    fn extract_op_key_pos(
        &self,
        info: &FencedTreeInfo,
        key_map: &KeyMap,
        tree: u64,
        key_bytes: &[u8],
        put_value: Option<&[u8]>,
    ) -> Option<Pos> {
        let fetched_existing;
        let record_bytes = match put_value {
            Some(v) => Some(v),
            None => {
                fetched_existing = self.read_applied_row(tree, key_bytes);
                fetched_existing.as_deref()
            }
        };
        match key_map {
            KeyMap::Local => None,
            KeyMap::Ordered { column, ty } => {
                let col_idx = usize::from(*column).checked_sub(1)?;
                let val =
                    extract_record_column(record_bytes, key_bytes, col_idx, info.rowid_alias_col)?;
                let kv = KeyValue::from_engine(ordered_key_type_oid(*ty), &val)?;
                encode_key_pos(key_map, &[kv]).ok()
            }
            KeyMap::Hashed { columns } => {
                let mut kvs = Vec::with_capacity(columns.len());
                for col in columns {
                    let col_idx = usize::from(col.attnum).checked_sub(1)?;
                    let val = extract_record_column(
                        record_bytes,
                        key_bytes,
                        col_idx,
                        info.rowid_alias_col,
                    )?;
                    let kv = KeyValue::from_engine(col.type_oid, &val)?;
                    kvs.push(kv);
                }
                encode_key_pos(key_map, &kvs).ok()
            }
        }
    }

    /// Moves with every applied entry and image but an entry of plain row writes: one whose
    /// operations put or take away rows, of no bookkeeping table and not of the schema's. What is
    /// read of the schema, the configuration, the bookkeeping or the application floor can have
    /// changed only if this did. Never 0, which is the count before any.
    pub(crate) fn changes(&self) -> u64 {
        self.changes
    }

    fn changed(&mut self) {
        self.changes = self.changes.wrapping_add(1).max(1);
    }

    /// Whether `op` is a plain row write ([`Machine::changes`]).
    fn writes_a_row(&self, op: &Op) -> bool {
        use amphora_engine::storage::versioned::redo::HEADER_DELTA_TREE;
        match op {
            Op::Put { tree: 1, .. }
            | Op::Remove { tree: 1, .. }
            | Op::Made { .. }
            | Op::Dropped { .. }
            | Op::Ordered { .. }
            | Op::Header(_)
            | Op::EpochSeal { .. } => false,
            Op::Put { tree, .. } | Op::Remove { tree, .. } | Op::EscrowAdd { tree, .. } => {
                *tree != HEADER_DELTA_TREE
                    && !self.internal_trees.contains(tree)
                    && !self.floor_trees.contains(tree)
                    && !self.pg_databases_trees.contains(tree)
            }
        }
    }

    /// Root tree IDs of internal replica bookkeeping tables ignored by OCC rebase when disjoint.
    /// They are read as they change, never here: a leader asks for each wave it proposes, and a
    /// query that waited on a lock would hold its heartbeats behind it (replication.md, "Decision
    /// (W37A)").
    pub(crate) fn internal_trees(&self) -> Vec<u64> {
        self.internal_trees.clone()
    }

    #[cfg(test)]
    pub(crate) fn stored_internal_trees(&self) -> Vec<u64> {
        load_internal_trees(&self.db)
    }

    /// Reads one raw row record at the currently applied snapshot (for pure `EscrowSpec` rebase).
    pub(crate) fn read_applied_row(&self, tree: u64, key: &[u8]) -> Option<Vec<u8>> {
        self.db.read_versioned_row(tree, key).ok().flatten()
    }

    /// The unique indexes `writes` put entries in ([`Db::unique_indexes`]).
    pub(crate) fn unique_indexes(
        &self,
        writes: &[readsets::Write],
    ) -> Result<std::collections::BTreeMap<u64, amphora_engine::types::IndexInfo>, Refusal> {
        let trees = writes
            .iter()
            .flat_map(|write| std::iter::once(write).chain(&write.later))
            .flat_map(|step| &step.ops)
            .filter_map(|op| match op {
                Op::Put { tree, .. } => Some(*tree),
                _ => None,
            })
            .collect();
        self.db.unique_indexes(&trees).map_err(unavailable)
    }

    /// Whether `tree` uses lexicographic byte order (`Rowid` or `UniqueIntBe8`).
    pub(crate) fn tree_is_byte_order(&self, tree: u64) -> bool {
        self.db.versioned_tree_is_byte_order(tree).unwrap_or(false)
    }

    /// Normalizes newly inserted `sqlite_schema` (tree 1) rowids produced locally inside
    /// `advance_with` (`CREATE TABLE IF NOT EXISTS __amphora_*`) so every replica commits the
    /// exact same `sqlite_schema` rowids regardless of per-node `RowidShare` striding.
    /// Zero queries and zero allocations when `meta_ops` writes no `sqlite_schema` rows.
    fn normalize_meta_schema_rowids(
        db: &Db,
        user_ops: &[Op],
        meta_ops: &mut [Op],
    ) -> Result<(), Fatal> {
        if !meta_ops
            .iter()
            .any(|op| matches!(op, Op::Put { tree: 1, .. }))
        {
            return Ok(());
        }
        let mut pre_max: i64 = 0;
        db.query(
            "SELECT COALESCE(MAX(rowid), 0) FROM sqlite_schema",
            [],
            |row| {
                pre_max = row.get::<i64>(0)?;
                Ok(false)
            },
        )
        .map_err(failed)?;
        let mut next_rowid = pre_max;
        for op in user_ops {
            if let Op::Put { tree: 1, key, .. } = op
                && let Ok(rowid) = key_rowid(key)
            {
                next_rowid = next_rowid.max(rowid);
            }
        }
        let mut inserted: Vec<(usize, i64)> = Vec::new();
        for (idx, op) in meta_ops.iter().enumerate() {
            if let Op::Put { tree: 1, key, .. } = op {
                let rowid = key_rowid(key).map_err(failed)?;
                if rowid > pre_max {
                    inserted.push((idx, rowid));
                }
            }
        }
        inserted.sort_by_key(|&(_, rowid)| rowid);
        for (idx, _) in inserted {
            next_rowid = next_rowid
                .checked_add(1)
                .ok_or_else(|| failed("sqlite_schema rowid overflow"))?;
            if let Some(Op::Put { key, .. }) = meta_ops.get_mut(idx) {
                *key = rowid_key(next_rowid).to_vec();
            }
        }
        Ok(())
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
        #[cfg(test)]
        {
            self.asked = self.asked.saturating_add(1);
        }
        let (_, mut meta_commit, _, _) = self
            .db
            .prepare_speculative(None, |db| {
                marker(db, at, configuration)?;
                also(db)
            })
            .map_err(failed)?;
        Self::normalize_meta_schema_rowids(&self.db, user_ops, &mut meta_commit.ops)?;
        let mut combined = Vec::with_capacity(
            user_ops
                .len()
                .saturating_add(meta_commit.ops.len())
                .saturating_add(1),
        );
        combined.extend_from_slice(user_ops);
        combined.extend(meta_commit.ops);
        self.commit_resolved_ops(at, &mut combined, configuration, flush, next_time, true)
    }

    fn commit_resolved_ops(
        &mut self,
        at: Point,
        combined: &mut Vec<Op>,
        configuration: &ConfState,
        flush: bool,
        next_time: Option<u64>,
        publish: bool,
    ) -> Result<u64, Fatal> {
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
            for op in combined.iter() {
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
            .apply_resolved_with_raft_index(combined, durability, Some(at.index))
            .map_err(failed)?;
        if outcome.schema_or_header_changed {
            self.db.clear_statement_cache().map_err(failed)?;
            if self.dialect == MachineDialect::Postgres {
                self.db.sync_pg_dialect(false);
                self.db
                    .refresh_schema_from_versioned(false)
                    .map_err(failed)?;
                self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
            }
            if touches_schema {
                self.load_roots();
            }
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
        self.take_configuration(configuration);
        self.time = next_time;
        if publish || outcome.schema_or_header_changed {
            self.publish_read_point(outcome.ts);
        }
        #[cfg(test)]
        self.record_digest(at.index)?;
        Ok(outcome.ts)
    }

    /// The configuration the entries applied from here on were proposed under. Taken before the read
    /// point it belongs to is published, so a write prepared at that point numbers its rows by it.
    fn take_configuration(&mut self, configuration: &ConfState) {
        if self.configuration != *configuration {
            self.configuration = configuration.clone();
            self.conf_encoded = encode_conf_state(&self.configuration);
            self.db.share_rowids(self.node, configuration);
        }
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

    #[cfg(test)]
    pub(crate) fn log_flusher(&self) -> crate::store::Flush {
        let flush = self.db.flusher();
        let gate = Arc::clone(&self.flush_gate);
        Box::new(move || {
            gate.pass()?;
            flush()
        })
    }

    #[cfg(test)]
    pub(crate) fn flush_gate(&self) -> Arc<FlushGate> {
        Arc::clone(&self.flush_gate)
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

fn validate_staged_snapshot_generation(
    staged_storage: &Arc<VersionedStorage>,
    dialect: MachineDialect,
    at: Point,
    configuration: &ConfState,
    meta: &SnapshotMeta,
    stated: &Option<api::replication::Durability>,
    baseline_decl: Option<&api::replication::Bootstrap>,
) -> Result<ValidatedSnapshot, Fatal> {
    let mut staged_db = Db::open_versioned_staged_with_dialect(Arc::clone(staged_storage), dialect)
        .map_err(failed)?;
    let checked = (|| -> Result<ValidatedSnapshot, Fatal> {
        validate_staged_system_tables(&staged_db, baseline_decl).map_err(failed)?;
        if dialect == MachineDialect::Sqlite {
            unproven_floor(&staged_db).map_err(failed)?;
        }
        let staged_class = class::recorded(&staged_db).map_err(failed)?;
        if let (Some(stated), Some(record)) = (stated, &staged_class)
            && !class::compatible(stated, record)
        {
            tracing::error!(
                target: "amphora.replication",
                event = "class_refused",
                stated = ?stated,
                recorded = ?record
            );
            return Err(Fatal(
                "the group's log states another replicated class than this member's",
            ));
        }
        let staged_bound = members::recorded(&staged_db).map_err(failed)?;
        let staged_time = closed::recorded(&staged_db).map_err(failed)?;
        if meta.closed_micros != staged_time {
            return Err(failed(
                "snapshot closed_micros metadata differs from __amphora_closed",
            ));
        }
        let staged_pitr_state = closed::pitr_load_state(&staged_db).map_err(failed)?;
        let staged_pitr_history = closed::pitr_load_history(&staged_db).map_err(failed)?;
        for mark in &staged_pitr_history {
            if let Some(unknown_from) = mark.unknown_from
                && unknown_from > mark.closed_sec
            {
                return Err(failed(
                    "snapshot __amphora_pitr entry has unknown_from > closed_sec",
                ));
            }
        }
        staged_db
            .transaction(|db| {
                db.exec(META)?;
                closed::init_tables(db)?;
                class::init_table(db)?;
                members::init_table(db)?;
                marker(db, at, configuration)?;
                if let Some(decl) = baseline_decl {
                    db.exec(
                        "CREATE TABLE IF NOT EXISTS __amphora_baseline (id INTEGER PRIMARY KEY CHECK(id = 1), source TEXT NOT NULL, identity BLOB NOT NULL, complete INTEGER NOT NULL, received TEXT NOT NULL, total TEXT NOT NULL, image BLOB NOT NULL)",
                    )?;
                    db.query(
                        "INSERT OR IGNORE INTO __amphora_baseline(id,source,identity,complete,received,total,image) VALUES(1,?1,?2,1,'0','0',?3)",
                        [
                            Value::from_text(decl.source_node.to_string()),
                            Value::from_slice(&decl.source_id)?,
                            Value::from_slice(&[])?,
                        ],
                        |_| Ok(true),
                    )?;
                }
                Ok(())
            })
            .map_err(failed)?;
        let probe_pitr_sec = staged_pitr_history
            .last()
            .and_then(|mark| {
                let max_i64 = u64::try_from(i64::MAX).ok()?;
                (mark.closed_sec < max_i64).then(|| mark.closed_sec.saturating_add(1))
            })
            .unwrap_or(1);
        let probe_class = staged_class
            .clone()
            .unwrap_or(api::replication::Durability::Persisted);
        let probe_bound = staged_bound.unwrap_or(2);
        let _ = staged_db
            .prepare_speculative(None, |db| {
                closed::record(db, None, Some(staged_time.unwrap_or(0)))?;
                closed::pitr_save_state(db, staged_pitr_state)?;
                closed::pitr_insert_close(
                    db,
                    PitrClose {
                        up_to_index: 0,
                        closed_sec: probe_pitr_sec,
                        unknown_from: None,
                    },
                )?;
                class::record(db, &probe_class)?;
                members::record(db, probe_bound)?;
                Ok(())
            })
            .map_err(failed)?;
        staged_db.warm_schema_tree_orders(true).map_err(failed)?;
        staged_storage
            .apply_resolved_with_raft_index(&[], CommitDurability::Deferred, Some(at.index))
            .map_err(failed)?;
        staged_storage
            .checkpoint(amphora_engine::CheckpointMode::Full)
            .map_err(failed)?;
        staged_storage.set_applied_read_point(AppliedReadPoint {
            applied_index: at.index,
            applied_term: at.term,
            closed_micros: staged_time.unwrap_or(0),
            mvcc_ts: staged_storage.latest_sealed(),
            gen_id: staged_storage.storage_gen(),
        });
        Ok(ValidatedSnapshot {
            class: staged_class,
            bound: staged_bound,
            time: staged_time,
            pitr_state: staged_pitr_state,
            pitr_history: staged_pitr_history,
        })
    })();
    drop(staged_db);
    checked
}

impl Machine {
    fn apply_entry_inner(
        &mut self,
        entry: &EntryRef<'_>,
        answers: &mut Vec<Applied>,
        buf: &mut Vec<Op>,
        publish: bool,
    ) -> Result<Option<u64>, Fatal> {
        if entry.index <= self.point.index {
            return Err(failed("a committed entry was applied twice"));
        }
        self.applied_bytes = self.applied_bytes.saturating_add(entry.encoded_bytes());
        let at = Point {
            index: entry.index,
            term: entry.term,
        };
        let (stamp, data) = closed::open(entry.data).map_err(failed)?;
        if !data.starts_with(DELTA_V2_MAGIC) {
            self.changed();
        }
        let before = self.time;
        let next = closed::next(before, stamp, !data.is_empty()).map_err(failed)?;
        let stamp_sec = next.time.map_or(0, |micros| micros / 1_000_000);

        // 1. Resumable `.v2` seed (fail-closed on `.v1` seed before mutation).
        if !data.is_empty() && (bootstrap::is_seed(data) || bootstrap::is_legacy_seed(data)) {
            let marker_bytes = encode_replica_marker_file(
                at,
                &self.configuration,
                next.time,
                self.baseline.declaration().cloned(),
                true,
            )
            .map_err(failed)?;
            let next_rp = AppliedReadPoint {
                applied_index: at.index,
                applied_term: at.term,
                closed_micros: next.time.unwrap_or(0),
                mvcc_ts: self.storage.latest_sealed(),
                gen_id: self.storage.storage_gen(),
            };
            let dialect = self.dialect;
            let applied_seed = self
                .baseline
                .apply_seed(&mut self.db, data, next_rp, &marker_bytes, |db| {
                    if dialect == MachineDialect::Sqlite {
                        crate::database::bootstrap_db(db)?;
                    }
                    db.exec(META)?;
                    closed::init_tables(db)?;
                    class::init_table(db)?;
                    members::init_table(db)?;
                    marker(db, at, &self.configuration)?;
                    closed::record(db, None, next.time)
                })
                .map_err(failed)?;
            if applied_seed {
                self.db.warm_schema_tree_orders(true).map_err(failed)?;
                if self.dialect == MachineDialect::Postgres {
                    self.db.sync_pg_dialect(true);
                    self.db
                        .refresh_schema_from_versioned(true)
                        .map_err(failed)?;
                    self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
                }
                if self.baseline.pending() {
                    self.storage
                        .sync_through(self.storage.latest_published())
                        .map_err(failed)?;
                } else {
                    self.storage
                        .apply_resolved_with_raft_index(
                            &[],
                            CommitDurability::Deferred,
                            Some(at.index),
                        )
                        .map_err(failed)?;
                    self.storage
                        .checkpoint(amphora_engine::CheckpointMode::Full)
                        .map_err(failed)?;
                }
                self.point = at;
                self.flushed = at;
                self.watermarks.clear();
                self.watermark_gen = self.storage.storage_gen();
                self.unflushed_bytes = 0;
                self.time = next.time;
                self.record_lifted(next);
                self.pitr_state = closed::pitr_load_state(&self.db).map_err(failed)?;
                self.pitr_history = closed::pitr_load_history(&self.db).map_err(failed)?;
                self.applied_fences = load_applied_fences(&self.db).map_err(failed)?;
                self.applied_schema_fence = load_applied_schema_fence(&self.db).map_err(failed)?;
                self.published.set_schema_fence(
                    self.applied_schema_fence.schema_version,
                    self.applied_schema_fence.lease_horizon_hlc,
                    self.applied_schema_fence.prior_lease_horizon_hlc,
                );
                self.applied_escrow_fences =
                    load_applied_escrow_fences(&self.db).map_err(failed)?;
                self.published
                    .sync_escrow_fences(&self.applied_escrow_fences);
                self.applied_owner_escrows =
                    load_applied_owner_escrows(&self.db).map_err(failed)?;
                self.published
                    .sync_owner_escrows(&self.applied_owner_escrows);
                let LoadedPgIntentState {
                    active: active_intents,
                    anchors: intent_anchors,
                    done: intent_done,
                    done_floors: intent_done_floors,
                    committed_floors: intent_committed_floors,
                } = load_pg_intent_state(&self.db).map_err(failed)?;
                self.active_pg_intents = active_intents;
                self.pg_intent_anchors = intent_anchors;
                self.pg_intent_done = intent_done;
                self.pg_intent_done_floors = intent_done_floors;
                self.pg_intent_committed_floors = intent_committed_floors;
                self.recent_committed_writes.clear();
                self.recent_committed_bytes = 0;
                self.recent_committed_floor = at.index;
                self.published.sync_pg_intents(
                    &self.active_pg_intents,
                    &self.pg_intent_anchors,
                    &self.pg_intent_done,
                    &self.pg_intent_done_floors,
                    &self.pg_intent_committed_floors,
                );
                self.load_roots();
                self.publish_read_point(self.storage.latest_sealed());
                answers.push(Applied {
                    index: entry.index,
                    time: next.time,
                    context: entry.context.to_vec(),
                    result: Ok(()),
                });
                return Ok(None);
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
            return Ok(None);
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
                self.advance_with(at, &[], &configuration, true, next.time, |db| {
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
            self.hold_to_class()?;
            return Ok(None);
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
            answers.push(Applied {
                index: entry.index,
                time: next.time,
                context: entry.context.to_vec(),
                result: if accepted {
                    Ok(())
                } else {
                    Err(api::invalid(
                        "pitr close",
                        &format!(
                            "second {} is already closed and immutable",
                            close.closed_sec
                        ),
                    ))
                },
            });
            return Ok(None);
        }

        // 4b. Monotonic PostgreSQL `pg_next_oid` floor raise after aborted DDL (`S2b`).
        if let Some(spent_oid) = decode_pg_oid_floor(data) {
            self.require_baseline().map_err(failed)?;
            let ops = [
                amphora_engine::storage::versioned::redo::encode_header_delta_op(
                    HeaderDelta::pg_next_oid(spent_oid),
                ),
            ];
            let before_last_data_index = self.pitr_state.last_data_index;
            let mut next_pitr = self.pitr_state;
            next_pitr.last_data_index = at.index;
            if stamp_sec > next_pitr.observed_causal_sec {
                next_pitr.observed_causal_sec = stamp_sec;
            }
            let configuration = self.configuration.clone();
            self.advance_with(at, &ops, &configuration, false, next.time, |db| {
                closed::record(db, before, next.time)?;
                closed::pitr_save_state(db, next_pitr)
            })?;
            self.pitr_state = next_pitr;
            if at.term > self.last_data_term {
                self.prev_term_data_index = before_last_data_index;
                self.last_data_term = at.term;
            }
            self.record_lifted(next);
            answers.push(Applied {
                index: entry.index,
                time: next.time,
                context: entry.context.to_vec(),
                result: Ok(()),
            });
            return Ok(None);
        }

        // 5. Ordinary resolved `.v2` delta (or empty Raft election no-op).
        // Fail closed on `.v1` or untagged non-empty entries BEFORE mutating any state!
        let mut result = Ok(());
        let mut user_ops = Vec::new();
        let mut lock = None;
        let mut applied_data = false;
        let mut explicit_commit_ts: u64 = 0;
        let mut range_fence_ops: Vec<RangeFenceOp> = Vec::new();
        let mut pg_intent_plan: Option<PgIntentPersistPlan> = None;
        if !data.is_empty() {
            self.require_baseline().map_err(failed)?;
            let prepared = Prepared::decode(data).map_err(failed)?;
            if prepared.baseline.as_ref() != self.baseline.declaration() {
                return Err(failed("resolved delta baseline identity differs"));
            }
            if let Some(intent_op) = prepared.pg_intent.as_deref() {
                if let PgIntentOp::Commit { commit_ts, .. } = intent_op {
                    explicit_commit_ts = *commit_ts;
                }
                match self.evaluate_pg_intent_op(at, &prepared, intent_op) {
                    Ok((ops, plan)) => {
                        user_ops = ops;
                        pg_intent_plan = plan;
                        applied_data = true;
                    }
                    Err(refusal) => {
                        result = Err(refusal);
                    }
                }
            } else if prepared.has_barrier_fence_op() {
                let schema_check = if let Some(exp) = prepared.expected_schema_version {
                    self.validate_expected_schema_version(Some(exp), true)
                } else {
                    Ok(())
                };
                let escrow_check = match schema_check {
                    Err(stale) => Err(stale),
                    Ok(()) => self.validate_escrow_fences(&prepared.set_range_fences),
                };
                let maintenance_check = match escrow_check {
                    Err(stale) => Err(stale),
                    Ok(()) => {
                        let mut check_res = Ok(());
                        for fop in &prepared.set_range_fences {
                            if let RangeFenceOp::ReshardMaintenance {
                                table_id,
                                allowed_span,
                            } = *fop
                                && let Err(err) = self.validate_reshard_maintenance_ops(
                                    table_id,
                                    allowed_span,
                                    &prepared.ops,
                                )
                            {
                                check_res = Err(err);
                                break;
                            }
                        }
                        check_res
                    }
                };
                result = match maintenance_check {
                    Err(stale) => Err(stale),
                    Ok(()) => on_base(prepared.base_index, prepared.base_term, self.point),
                };
                if result.is_ok() {
                    range_fence_ops = prepared.set_range_fences;
                    user_ops = prepared.ops;
                    lock = prepared.lock;
                    applied_data = true;
                }
            } else {
                // CRITICAL Raft-apply range fence + schema fence + escrow fence + active PG intent
                // check (`AC-T1.14.3` / `AC-T1.14.4` / `AC-T1.14.5` / `AC-T1.14.7`): single integer
                // / `is_empty()` branches on unsplit DBs (0 heap allocations, 0 lookups).
                let schema_check = if self.applied_schema_fence.schema_version != 0
                    || prepared.expected_schema_version.is_some()
                {
                    let has_user_writes = self.has_user_ops(&prepared.ops);
                    self.validate_expected_schema_version(
                        prepared.expected_schema_version,
                        has_user_writes,
                    )
                } else {
                    Ok(())
                };
                let fence_check = match schema_check {
                    Err(stale) => Err(stale),
                    Ok(()) if !self.applied_fences.is_empty() => {
                        self.validate_prepared_range_fences(&prepared)
                    }
                    Ok(()) => Ok(()),
                };
                let escrow_check = match fence_check {
                    Err(stale) => Err(stale),
                    Ok(()) if !prepared.set_range_fences.is_empty() => {
                        self.validate_escrow_fences(&prepared.set_range_fences)
                    }
                    Ok(()) => Ok(()),
                };
                let intent_check = match escrow_check {
                    Err(stale) => Err(stale),
                    Ok(()) if !self.active_pg_intents.is_empty() => self
                        .check_ops_against_active_pg_intents(
                            None,
                            &prepared.ops,
                            prepared.read_set.as_ref(),
                            false,
                        ),
                    Ok(()) => Ok(()),
                };
                result = match intent_check {
                    Err(refusal) => Err(refusal),
                    Ok(()) => on_base(prepared.base_index, prepared.base_term, self.point),
                };
                if result.is_ok() {
                    if prepared.has_owner_escrow_op() {
                        range_fence_ops = prepared.set_range_fences;
                    }
                    user_ops = prepared.ops;
                    lock = prepared.lock;
                    applied_data = true;
                } else if self.dialect == MachineDialect::Postgres
                    && let Some(delta) = prepared.header_delta
                    && (delta.mask & HeaderDelta::BIT_PG_NEXT_OID) != 0
                    && delta.values.pg_next_oid > 0
                {
                    user_ops.push(
                        amphora_engine::storage::versioned::redo::encode_header_delta_op(
                            HeaderDelta::pg_next_oid(delta.values.pg_next_oid),
                        ),
                    );
                }
            }
        }

        if lock.is_some()
            || !range_fence_ops.is_empty()
            || pg_intent_plan.is_some()
            || !user_ops.iter().all(|op| self.writes_a_row(op))
        {
            self.changed();
        }

        let before_last_data_index = self.pitr_state.last_data_index;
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

        let wrote_visible_data = applied_data && !user_ops.is_empty();
        let configuration = self.configuration.clone();
        let deferred_ts = if lock.is_none()
            && range_fence_ops.is_empty()
            && pg_intent_plan.is_none()
            && let Some(roots) = self.meta_roots
        {
            if wrote_visible_data {
                self.record_committed_writes(at.index, &user_ops);
            }
            buf.clear();
            buf.reserve(user_ops.len().saturating_add(4));
            buf.extend(user_ops);
            direct_meta_ops(
                roots,
                at,
                &self.conf_encoded,
                next.time.filter(|&time| before != Some(time)),
                if pitr_dirty { Some(next_pitr) } else { None },
                buf,
            )?;
            let ts =
                self.commit_resolved_ops(at, buf, &configuration, false, next.time, publish)?;
            if wrote_visible_data {
                self.published
                    .record_data_commit_ts(advance_hlc_ns(explicit_commit_ts));
            }
            if !self.applied_fences.is_empty()
                && buf.iter().any(|op| {
                    matches!(
                        op,
                        Op::Put { tree: 1, .. }
                            | Op::Remove { tree: 1, .. }
                            | Op::Made { .. }
                            | Op::Dropped { .. }
                    )
                })
            {
                self.fenced_trees =
                    build_fenced_trees(&self.db, self.dialect, &self.applied_fences);
            }
            if publish { None } else { Some(ts) }
        } else {
            let applied_fence_updates = range_fence_ops;
            let had_pg_intent = pg_intent_plan.is_some();
            if wrote_visible_data {
                self.record_committed_writes(at.index, &user_ops);
            }
            let persist_ref = pg_intent_plan.as_ref();
            self.advance_with(at, &user_ops, &configuration, false, next.time, |db| {
                closed::record(db, before, next.time)?;
                if pitr_dirty {
                    closed::pitr_save_state(db, next_pitr)?;
                }
                if !applied_fence_updates.is_empty() {
                    persist_range_fence_ops(db, &applied_fence_updates)?;
                }
                if let Some(plan) = persist_ref {
                    persist_pg_intent_plan(db, plan)?;
                }
                if let Some(txn) = lock {
                    let time = next.time.ok_or_else(|| {
                        anyhow::anyhow!("a replicated lock delta requires a closed time")
                    })?;
                    crate::xgroup::sql::keep_lock_stamp(db, txn, time)?;
                }
                Ok(())
            })?;
            if wrote_visible_data {
                self.published
                    .record_data_commit_ts(advance_hlc_ns(explicit_commit_ts));
            }
            if let Some(plan) = pg_intent_plan {
                self.apply_pg_intent_plan_in_memory(plan);
            }
            if !applied_fence_updates.is_empty() {
                let mut schema_fence_changed = false;
                let mut range_fences_changed = false;
                let mut escrow_fences_changed = false;
                let mut owner_escrows_changed = false;
                for op in applied_fence_updates {
                    match op {
                        RangeFenceOp::SetRangeFence {
                            table_id,
                            span,
                            epoch,
                            key_map,
                        } => {
                            let merged_km = key_map.or_else(|| {
                                self.applied_fences
                                    .get(&table_id)
                                    .and_then(|prev| prev.key_map.clone())
                            });
                            self.applied_fences.insert(
                                table_id,
                                AppliedRangeFence {
                                    table_id,
                                    span,
                                    epoch,
                                    key_map: merged_km,
                                    fenced_span: None,
                                    incoming_span: None,
                                },
                            );
                            range_fences_changed = true;
                        }
                        RangeFenceOp::SetSubSpanFence {
                            table_id,
                            fenced_span,
                            key_map,
                        } => {
                            let entry = self.applied_fences.entry(table_id).or_insert_with(|| {
                                AppliedRangeFence {
                                    table_id,
                                    span: Some(Span::ALL),
                                    epoch: TableRangeEpoch::default(),
                                    key_map: None,
                                    fenced_span: None,
                                    incoming_span: None,
                                }
                            });
                            if let Some(km) = key_map {
                                entry.key_map = Some(km);
                            }
                            entry.fenced_span = fenced_span;
                            range_fences_changed = true;
                        }
                        RangeFenceOp::SetIncomingSpan {
                            table_id,
                            incoming_span,
                            key_map,
                        } => {
                            let entry = self.applied_fences.entry(table_id).or_insert_with(|| {
                                AppliedRangeFence {
                                    table_id,
                                    span: None,
                                    epoch: TableRangeEpoch::default(),
                                    key_map: None,
                                    fenced_span: None,
                                    incoming_span: None,
                                }
                            });
                            if let Some(km) = key_map {
                                entry.key_map = Some(km);
                            }
                            entry.incoming_span = incoming_span;
                            range_fences_changed = true;
                        }
                        RangeFenceOp::ClearRangeFence { table_id } => {
                            self.applied_fences.remove(&table_id);
                            range_fences_changed = true;
                        }
                        RangeFenceOp::ReshardMaintenance { .. } => {}
                        RangeFenceOp::SetSchemaFence {
                            schema_version,
                            lease_horizon_hlc,
                            prior_lease_horizon_hlc,
                        } => {
                            self.applied_schema_fence = AppliedSchemaFence {
                                schema_version,
                                lease_horizon_hlc,
                                prior_lease_horizon_hlc,
                            };
                            self.published.set_schema_fence(
                                schema_version,
                                lease_horizon_hlc,
                                prior_lease_horizon_hlc,
                            );
                            schema_fence_changed = true;
                        }
                        RangeFenceOp::SetEscrowFence {
                            table_id,
                            pk_key,
                            col_name,
                            min_epoch,
                        } => {
                            let key = (table_id, pk_key, col_name.to_ascii_lowercase());
                            self.applied_escrow_fences
                                .entry(key)
                                .and_modify(|prev| *prev = (*prev).max(min_epoch))
                                .or_insert(min_epoch);
                            escrow_fences_changed = true;
                        }
                        RangeFenceOp::CheckEscrowFence { .. } => {}
                        RangeFenceOp::SetOwnerEscrow {
                            table_id,
                            pk_key,
                            col_name,
                            epoch,
                            active,
                        } => {
                            let key = (table_id, pk_key, col_name.to_ascii_lowercase());
                            if active {
                                self.applied_owner_escrows
                                    .entry(key)
                                    .and_modify(|prev| *prev = (*prev).max(epoch))
                                    .or_insert(epoch);
                            } else if self
                                .applied_owner_escrows
                                .get(&key)
                                .is_some_and(|&prev| prev <= epoch)
                            {
                                self.applied_owner_escrows.remove(&key);
                            }
                            owner_escrows_changed = true;
                        }
                    }
                }
                if range_fences_changed {
                    self.published.sync_range_fences(&self.applied_fences);
                    if self.applied_fences.is_empty() {
                        self.fenced_trees.clear();
                    }
                }
                if escrow_fences_changed {
                    self.published
                        .sync_escrow_fences(&self.applied_escrow_fences);
                }
                if owner_escrows_changed {
                    self.published
                        .sync_owner_escrows(&self.applied_owner_escrows);
                }
                if schema_fence_changed && self.dialect == MachineDialect::Postgres {
                    self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
                }
                self.load_roots();
            } else if had_pg_intent {
                self.load_roots();
            }
            None
        };
        self.pitr_state = next_pitr;
        if applied_data && at.term > self.last_data_term {
            self.prev_term_data_index = before_last_data_index;
            self.last_data_term = at.term;
        }
        self.record_lifted(next);
        if !data.is_empty() {
            answers.push(Applied {
                index: entry.index,
                time: next.time,
                context: entry.context.to_vec(),
                result,
            });
        }
        Ok(deferred_ts)
    }
}

impl StateMachine for Machine {
    type Answer = Applied;

    fn apply(&mut self, entry: &EntryRef<'_>, answers: &mut Vec<Applied>) -> Result<(), Fatal> {
        let mut buf = Vec::new();
        let _ = self.apply_entry_inner(entry, answers, &mut buf, true)?;
        Ok(())
    }

    fn apply_batch(
        &mut self,
        entries: &[EntryRef<'_>],
        answers: &mut Vec<Applied>,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<usize, Fatal> {
        let mut buf = Vec::new();
        let mut unpublished_ts: Option<u64> = None;
        let mut applied = 0usize;
        for entry in entries {
            if applied > 0 && stop() {
                break;
            }
            let count = applied.saturating_add(1);
            let publish = count == entries.len();
            match self.apply_entry_inner(entry, answers, &mut buf, publish) {
                Ok(ts) => unpublished_ts = ts,
                Err(err) => {
                    if let Some(ts) = unpublished_ts {
                        self.publish_read_point(ts);
                    }
                    return Err(err);
                }
            }
            applied = count;
        }
        if let Some(ts) = unpublished_ts {
            self.publish_read_point(ts);
        }
        Ok(applied)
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
        self.changed();
        Ok(())
    }

    fn durable(&self) -> Point {
        self.flushed
    }

    fn configuration(&self) -> &ConfState {
        &self.configuration
    }

    /// The seed alone: a member finishes or asks for its group's first image as it opens, before it
    /// hears from its group. Every other entry applies once committed, as Raft's commit is volatile
    /// (Ongaro's thesis, figure 3.1), and in the persisted class only once this member's own log
    /// holds it (`apply_unpersisted` is the replicated class's alone), so its database is never
    /// durable past that log (replication.md, "Decision (W16D)").
    fn acts_at_start(&self, entry: &EntryRef<'_>) -> bool {
        closed::open(entry.data).is_ok_and(|(_, data)| bootstrap::is_seed(data))
    }

    fn image(&mut self, into: &mut Vec<u8>) -> Result<(Point, ConfState), Fatal> {
        self.require_baseline().map_err(failed)?;
        let room = self.snapshot_bytes().map_err(failed)?;
        let meta_envelope = self.encode_snapshot_meta_envelope()?;
        let mut storage_stream = Vec::new();
        self.storage
            .write_snapshot(&mut storage_stream)
            .map_err(failed)?;
        let total_len = meta_envelope.len().saturating_add(storage_stream.len());
        let envelope_members = self.members().max(match &self.class {
            Some(api::replication::Durability::Replicated(fates)) => fates.of.len(),
            _ => 0,
        });
        api::bound(
            "snapshot",
            total_len,
            room.saturating_add(image_envelope_for(envelope_members)),
        )
        .map_err(failed)?;
        into.reserve(total_len);
        into.extend_from_slice(&meta_envelope);
        into.extend_from_slice(&storage_stream);
        self.imaged_bytes = u64::try_from(total_len).unwrap_or(u64::MAX);
        Ok((self.point, self.configuration.clone()))
    }

    fn image_bytes(&self) -> Option<u64> {
        Some(self.opened_bytes)
    }

    fn install(&mut self, image: &[u8], at: Point, configuration: &ConfState) -> Result<(), Fatal> {
        let room = self.snapshot_bytes().map_err(failed)?;
        let conf_members = configuration
            .voters
            .len()
            .saturating_add(configuration.learners.len());
        let envelope_members = self.members().max(conf_members);
        let (meta, header_len) = self.decode_and_check_meta_envelope(image)?;
        let storage_stream = image
            .get(header_len..)
            .ok_or_else(|| failed("missing amphora.snapshot.v2 stream body"))?;
        if !storage_stream.starts_with(SNAPSHOT_V2_MAGIC) {
            return Err(failed(
                "inner snapshot stream lacks amphora.snapshot.v2 magic",
            ));
        }
        let envelope_members = envelope_members.max(match &meta.class {
            Some(api::replication::Durability::Replicated(fates)) => fates.of.len(),
            _ => 0,
        });
        api::bound(
            "snapshot",
            image.len(),
            room.saturating_add(image_envelope_for(envelope_members)),
        )
        .map_err(failed)?;

        let marker_bytes = encode_replica_marker_file(
            at,
            configuration,
            meta.closed_micros,
            self.baseline.declaration().cloned(),
            true,
        )
        .map_err(failed)?;
        let next_gen_hint = self.storage.storage_gen().saturating_add(1);
        let install_rp = AppliedReadPoint {
            applied_index: at.index,
            applied_term: at.term,
            closed_micros: meta.closed_micros.unwrap_or(0),
            mvcc_ts: 0,
            gen_id: next_gen_hint,
        };

        let mut validated: Option<ValidatedSnapshot> = None;
        let mut validation_fatal: Option<Fatal> = None;
        let dialect = self.dialect;
        let stated = &self.stated;
        let baseline_decl = self.baseline.declaration();

        let install_res = self.storage.install_snapshot_validated(
            Cursor::new(storage_stream),
            Some(install_rp),
            Some(&marker_bytes),
            |staged_storage| match validate_staged_snapshot_generation(
                staged_storage,
                dialect,
                at,
                configuration,
                &meta,
                stated,
                baseline_decl,
            ) {
                Ok(snapshot) => {
                    validated = Some(snapshot);
                    Ok(())
                }
                Err(fatal) => {
                    validation_fatal = Some(fatal);
                    Err(amphora_engine::LimboError::Constraint(
                        "snapshot catalog validation failed".into(),
                    ))
                }
            },
        );
        let (new_gen_id, restored_meta) = match install_res {
            Ok(installed) => installed,
            Err(err) => return Err(validation_fatal.unwrap_or_else(|| failed(err))),
        };
        let validated = validated.ok_or_else(|| failed("snapshot validation returned no state"))?;
        self.apply_installed_state(
            at,
            configuration,
            new_gen_id,
            u64::try_from(image.len()).unwrap_or(u64::MAX),
            restored_meta,
            validated,
        )
    }

    fn streams_snapshots(&self) -> bool {
        true
    }

    fn snapshot_descriptor(&mut self) -> Result<(Point, ConfState, u64), Fatal> {
        self.require_baseline().map_err(failed)?;
        let estimated = self.storage.encoded_snapshot_bytes();
        self.imaged_bytes = estimated;
        Ok((self.point, self.configuration.clone(), estimated))
    }

    fn install_streamed(&mut self, at: Point, configuration: &ConfState) -> Result<u64, Fatal> {
        let mut armed = self.armed_install.take().ok_or(Fatal(
            "install_streamed called without an armed staged snapshot",
        ))?;
        if armed.point != at || armed.configuration != *configuration {
            return Err(Fatal(
                "armed staged snapshot point or configuration mismatch",
            ));
        }
        let validated = armed
            .validated
            .take()
            .ok_or(Fatal("armed staged snapshot missing validated state"))?;
        let installed_bytes = armed.installed_bytes;
        let commit_gate = armed
            .commit_gate
            .take()
            .ok_or(Fatal("armed staged snapshot missing commit gate"))?;
        commit_gate
            .send(true)
            .map_err(|_| Fatal("staged snapshot installer stopped before commit gate"))?;
        let done_rx = armed
            .done_rx
            .take()
            .ok_or(Fatal("armed staged snapshot missing completion receiver"))?;
        let outcome = done_rx
            .recv()
            .map_err(|_| Fatal("staged snapshot installer dropped before completion"))?;
        if let Some(handle) = armed.thread.take() {
            let _ = handle.join();
        }
        let (new_gen_id, restored_meta) = outcome?;
        self.apply_installed_state(
            at,
            configuration,
            new_gen_id,
            installed_bytes,
            restored_meta,
            validated,
        )?;
        Ok(installed_bytes)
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
        assert!(
            flushes_before <= 2,
            "coalesced Machine::open bootstrap should take <= 2 flushes, got {flushes_before}"
        );
        for index in 1..=5u64 {
            let (p, _) = machine
                .prepare(|c| {
                    c.execute_batch(&format!(
                        "CREATE TABLE IF NOT EXISTS k(id INTEGER PRIMARY KEY); INSERT INTO k VALUES ({index})"
                    ))?;
                    Ok(())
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
                later: Vec::new(),
                route_fences: Vec::new(),
                set_range_fences: Vec::new(),
                pg_intent: None,
                expected_schema_version: None,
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

    /// T-EN.1.1: the widest prepared `.v2` delta a command admits — declared baseline, `u64::MAX`
    /// base index/term, `u32::MAX` schema cookie, full `TxnId` lock, full `HeaderDelta`, and ops
    /// filling `COMMAND_BYTES` — encodes within `COMMAND_BYTES + COMMAND_ENVELOPE` short only by
    /// the unused varint bytes of the op list length.
    #[test]
    fn envelope_a_command_at_its_widest_fits_its_bound_exactly() {
        let key = vec![0xAAu8; 8];
        let header_delta = HeaderDelta {
            mask: u16::MAX,
            values: amphora_engine::storage::versioned::txn_arena::HeaderMetadata {
                schema_cookie: u32::MAX,
                user_version: -1,
                application_id: -1,
                pg_next_oid: u32::MAX,
                database_format: u32::MAX,
                default_page_cache_size: -1,
                largest_root_page_number: u32::MAX,
                text_encoding: u32::MAX,
                incremental_vacuum: u32::MAX,
                version_valid_for: u32::MAX,
                free_page_count: u32::MAX,
                page_size: u32::MAX,
            },
        };
        let empty_put_overhead = postcard::to_allocvec(&WireOp::Put {
            tree: u64::MAX,
            key: key.clone(),
            value: Vec::new(),
        })
        .unwrap()
        .len();
        let val_len = COMMAND_BYTES
            .saturating_sub(empty_put_overhead)
            .saturating_sub(varint_bytes(COMMAND_BYTES).saturating_sub(1));
        let op = Op::Put {
            tree: u64::MAX,
            key,
            value: vec![0x55u8; val_len],
        };
        let single_op_len = postcard::to_allocvec(&WireOpRef::try_from(&op).unwrap())
            .unwrap()
            .len();
        assert!(single_op_len <= COMMAND_BYTES);
        let prepared = Prepared {
            base_index: u64::MAX,
            base_term: u64::MAX,
            baseline: Some(widest_declaration()),
            lock: Some(crate::xgroup::TxnId {
                coordinator: u64::MAX,
                epoch: u64::MAX,
                seq: u64::MAX,
            }),
            orig_schema_cookie: u32::MAX,
            ops: vec![op],
            header_delta: Some(header_delta),
            escrow_specs: Vec::new(),
            read_set: None,
            later: Vec::new(),
            route_fences: Vec::new(),
            set_range_fences: Vec::new(),
            pg_intent: None,
            expected_schema_version: None,
            overlay: None,
        };
        let bytes = prepared.encode().unwrap();
        let bound = COMMAND_BYTES.saturating_add(COMMAND_ENVELOPE);
        assert!(
            bytes.len() <= bound,
            "widest command {} exceeded bound {bound}",
            bytes.len()
        );
        let slack = bound.saturating_sub(bytes.len());
        let expected_slack = COMMAND_BYTES
            .saturating_sub(single_op_len)
            .saturating_add(U64_MOST.saturating_sub(varint_bytes(1)));
        assert_eq!(slack, expected_slack);
        assert!(Prepared::decode(&bytes).is_ok());
    }

    /// W3D-1 round 8, P2 1 (replication.md, "Pipelined leader batches"; QB.1, CP-T1.13): the
    /// fewest bytes a non-empty `.v2` delta encodes to is counted by hand from postcard's wire
    /// format and equals `Prepared::min_encoded_len(&base)`.
    #[test]
    fn a_writes_fewest_encoded_bytes_are_a_one_page_writes_counted_by_hand() {
        let min_op = || vec![Op::Made { tree: 1 }];
        let base = |index, term, timed, baseline| SessionBase {
            point: Point { index, term },
            baseline,
            timed,
        };
        let declaration = api::replication::Bootstrap {
            source_node: 3,
            source_id: [7; 32],
        };
        // 33 (header: 17 B magic + 8 B index + 8 B term) + 1 (baseline None) + 1 (lock None)
        // + 1 (cookie 0) + 1 (ops len 1) + 2 (Made { tree: 1 }) + 1 (header_delta None)
        // + 1 (escrow_specs len 0) + 1 (read_set None) = 42.
        // With declaration (source_node=3 -> 1 B varint, source_id -> 32 B): +33 = 75.
        let cases = [
            (base(5, 1, false, None), 42usize),
            (base(5, 1, true, None), 42usize),
            (base(300, 2, false, Some(declaration)), 75usize),
        ];
        for (at, bytes) in cases {
            let prepared = Prepared {
                base_index: at.point.index,
                base_term: at.point.term,
                baseline: at.baseline.clone(),
                lock: None,
                orig_schema_cookie: 0,
                ops: min_op(),
                header_delta: None,
                escrow_specs: Vec::new(),
                read_set: None,
                later: Vec::new(),
                route_fences: Vec::new(),
                set_range_fences: Vec::new(),
                pg_intent: None,
                expected_schema_version: None,
                overlay: None,
            };
            assert_eq!(prepared.encode().unwrap().len(), bytes);
            assert_eq!(Prepared::min_encoded_len(&at), bytes);
        }
        let at = base(5, 1, true, None);
        let wider = Prepared {
            base_index: 5,
            base_term: 1,
            baseline: None,
            lock: None,
            orig_schema_cookie: 1,
            ops: vec![Op::Put {
                tree: 2,
                key: vec![0; 8],
                value: vec![1; 16],
            }],
            header_delta: None,
            escrow_specs: Vec::new(),
            read_set: Some(readsets::LogicalReadSet {
                read_keys: vec![(2, vec![0; 8])],
                read_ranges: Vec::new(),
                header_fields_read: 0,
                schema_cookie_read: Some(1),
            }),
            later: Vec::new(),
            route_fences: Vec::new(),
            set_range_fences: Vec::new(),
            pg_intent: None,
            expected_schema_version: None,
            overlay: None,
        };
        assert!(wider.encode().unwrap().len() > Prepared::min_encoded_len(&at));
    }

    /// T-EN.1.2: the widest `.v2` snapshot outer metadata envelope for any group size `members`
    /// (including `members > 204` where a fixed 4096-byte constant would under-bound) fits
    /// `image_envelope_for(members)` exactly modulo postcard's unused varint slack.
    #[test]
    fn envelope_an_image_at_its_widest_fits_its_bound_exactly() {
        for members in [0usize, 3, 16, 256] {
            let fates = api::replication::Fates {
                of: (0..members)
                    .map(|i| (u64::MAX.saturating_sub(i as u64), u64::MAX))
                    .collect(),
                spanning: u32::MAX,
            };
            let meta = SnapshotMeta {
                declaration: Some(widest_declaration()),
                class: Some(api::replication::Durability::Replicated(fates)),
                unproven_floor: true,
                closed_micros: Some(u64::MAX),
            };
            let meta_bytes = postcard::to_allocvec(&meta).unwrap();
            let framed = SNAPSHOT_V2_MAGIC
                .len()
                .saturating_add(core::mem::size_of::<u32>())
                .saturating_add(meta_bytes.len());
            let bound = image_envelope_for(members);
            assert!(
                framed <= bound,
                "members={members}: framed={framed} > bound={bound}"
            );
            // `Replicated` variant tag is 1 B (budgeted 5 B varint max), `of.len()` varint is
            // `varint_bytes(members)` (budgeted 10 B max).
            let expected_slack = (5usize.saturating_sub(1))
                .saturating_add(U64_MOST.saturating_sub(varint_bytes(members)));
            assert_eq!(
                bound.saturating_sub(framed),
                expected_slack,
                "members={members}"
            );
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

    /// CT.1: reopen a machine over an empty database and a populated database; the byte count
    /// reported by `Machine::image_bytes()` equals `image().len()` verbatim.
    #[test]
    fn ct1_the_image_a_machine_opened_with_is_counted_as_image_writes_it() {
        let fed = Fed::new(Some(1 << 30), Some(1 << 20));
        let (_budget, _unset) = budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db");
        for rows in [0usize, 200] {
            {
                let machine = Machine::open(&path, ConfState::default()).unwrap();
                machine.db.exec("CREATE TABLE IF NOT EXISTS t(b)").unwrap();
                machine.db.exec("BEGIN").unwrap();
                for _ in 0..rows {
                    machine
                        .db
                        .exec("INSERT INTO t VALUES(randomblob(4000))")
                        .unwrap();
                }
                machine.db.exec("COMMIT").unwrap();
                machine.db.flusher()().unwrap();
            }
            let mut machine = Machine::open(&path, ConfState::default()).unwrap();
            let mut image = Vec::new();
            machine.image(&mut image).unwrap();
            assert_eq!(
                machine.image_bytes(),
                Some(image.len() as u64),
                "{rows} rows"
            );
        }
    }

    /// SB.1 / AC-MB.1.2 (`S2c`): streaming snapshot admission checks RAM per in-flight chunk
    /// (`MIN_CHUNK_RAM_BYTES`, so a DB strictly larger than RAM room still fits!) while checking
    /// full logical snapshot bytes separately against staging disk headroom (`image_disk`) and any
    /// explicit snapshot ceiling (`set_snapshot_bytes`).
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

        // A 128 KiB+ DB strictly larger than a 64 KiB RAM room still fits via O(page_size)
        // streaming chunks when staging disk room suffices.
        fed.set(Some((1 << 20) + (64 << 10)), Some(1 << 20));
        assert!(machine.image_fits().unwrap());
        machine.admits_joiner().unwrap();

        // Exhausting RAM below a single page chunk refuses deterministically with `TooLarge`.
        let sub_chunk_ram = u64::try_from(snap_wire::MIN_CHUNK_RAM_BYTES - 1).unwrap();
        fed.set(Some((1 << 20) + sub_chunk_ram), Some(1 << 20));
        assert!(!machine.image_fits().unwrap());
        let refused_ram = machine.admits_joiner();
        assert!(
            matches!(&refused_ram, Err(Refusal::TooLarge { what, size, limit })
                if what.contains("snapshot chunk")
                    && *size == snap_wire::MIN_CHUNK_RAM_BYTES
                    && *limit == snap_wire::MIN_CHUNK_RAM_BYTES - 1),
            "{refused_ram:?}"
        );

        fed.set(None, Some(1 << 20));
        assert!(matches!(machine.image_fits(), Err(Refusal::Unavailable(_))));
        assert!(matches!(
            machine.admits_joiner(),
            Err(Refusal::Unavailable(_))
        ));

        // Exhausting staging disk headroom refuses full DB size against `image_disk`.
        fed.set(Some(1 << 30), Some(1 << 20));
        machine.set_image_disk(64 << 10);
        assert!(!machine.image_fits().unwrap());
        let refused_disk = machine.admits_joiner();
        assert!(
            matches!(&refused_disk, Err(Refusal::TooLarge { what, size, limit })
                if what.contains("joiner") && *size > 64 << 10 && *limit == 64 << 10),
            "{refused_disk:?}"
        );
        machine.set_image_disk(u64::MAX);

        machine.set_snapshot_bytes(32 << 10);
        let refused = machine.admits_joiner();
        assert!(
            matches!(&refused, Err(Refusal::TooLarge { limit, .. }) if *limit == 32 << 10),
            "{refused:?}"
        );
    }

    #[test]
    fn snap_wire_frames_round_trip_and_reject_corrupt_or_truncated_input() {
        let frames = [
            snap_wire::Frame::Start {
                from: 1,
                to: 2,
                term: 7,
                stream_id: 42,
                point: Point { index: 99, term: 6 },
                classic: Some(98),
                estimated_bytes: 4_194_304,
                conf_bytes: vec![1, 2, 3, 4],
                meta_envelope: SNAPSHOT_V2_MAGIC.to_vec(),
            },
            snap_wire::Frame::Data {
                from: 1,
                to: 2,
                term: 7,
                stream_id: 42,
                seq: 3,
                is_final: true,
                stream_digest: [0x5a; 32],
                payload: vec![0xab; PAGE_BYTES],
            },
            snap_wire::Frame::Ack {
                from: 2,
                to: 1,
                term: 7,
                stream_id: 42,
                acked_seq: 3,
                max_chunk_bytes: 65_536,
                completed: true,
            },
            snap_wire::Frame::Abort {
                from: 2,
                to: 1,
                term: 7,
                stream_id: 42,
                reason: snap_wire::AbortReason::Corrupt,
            },
        ];
        let mut buf = Vec::new();
        for frame in &frames {
            snap_wire::encode(frame, &mut buf).unwrap();
            assert!(snap_wire::is_snapshot_chunk_frame(&buf));
            assert_ne!(buf[0], hyper_raft::wire::VERSION);
            assert_eq!(snap_wire::decode(&buf).unwrap(), *frame);

            // Bit flip anywhere in the frame must fail the 8-byte SHA-256 frame checksum.
            let mut flipped = buf.clone();
            let mid = flipped.len() / 2;
            flipped[mid] ^= 0x01;
            assert!(snap_wire::decode(&flipped).is_err());

            // Truncated frame must fail cleanly.
            assert!(snap_wire::decode(&buf[..buf.len() - 1]).is_err());

            // Trailing garbage must fail cleanly.
            let mut trailing = buf.clone();
            trailing.push(0);
            assert!(snap_wire::decode(&trailing).is_err());
        }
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

    /// AC-T1.8.6: garbage collection never passes the point a replica published. After another
    /// snapshot begun at that point closes by its start, an entry applies and isn't published yet
    /// (the apply thread mid-batch) and a collection runs, a capture still pins the published
    /// point; the point published before it is collected past, so the collection ran.
    #[test]
    fn collection_never_passes_the_published_read_point() {
        use amphora_engine::storage::versioned::blink::Descender;

        let dir = tempfile::tempdir().unwrap();
        let mut machine = Machine::open(
            &dir.path().join("one"),
            ConfState {
                voters: vec![1],
                ..ConfState::default()
            },
        )
        .unwrap();
        let base = machine.session_base().unwrap();
        let table = staged(
            &mut machine,
            &base,
            None,
            "CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER)",
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 1, term: 1 }, &table).unwrap();
        let (created, _) = machine.published_read_point().load();
        let base = machine.session_base().unwrap();
        let row = staged(&mut machine, &base, None, "INSERT INTO items VALUES (1, 0)")
            .encode()
            .unwrap();
        apply(&mut machine, Point { index: 2, term: 1 }, &row).unwrap();
        let (published, _) = machine.published_read_point().load();
        assert!(published.mvcc_ts > created.mvcc_ts);
        let generation = machine.storage().current_generation();
        let other = generation.db.snapshot().unwrap();
        assert_eq!(other.start, published.mvcc_ts);
        generation.db.close_snapshot(other);

        let base = machine.session_base().unwrap();
        let update = staged(
            &mut machine,
            &base,
            None,
            "UPDATE items SET n = 1 WHERE id = 1",
        )
        .encode()
        .unwrap();
        let mut answers = Vec::new();
        let mut buf = Vec::new();
        machine
            .apply_entry_inner(
                &EntryRef {
                    index: 3,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"c4",
                    data: &update,
                },
                &mut answers,
                &mut buf,
                false,
            )
            .unwrap();
        assert_eq!(machine.published_read_point().load().0, published);
        assert!(machine.storage().latest_sealed() > published.mvcc_ts);
        machine.flush_durable().unwrap();
        machine
            .storage()
            .current_generation()
            .db
            .collect(&mut Descender::new())
            .unwrap();

        let conn = machine
            .engine_database()
            .connect(
                amphora_engine::ConnectOpts::new()
                    .with_memory(Arc::new(crate::memory::StorageMemory(
                        crate::memory::process(),
                    )))
                    .with_versioned_storage(),
            )
            .unwrap();
        let before = conn
            .begin_speculative_at(None, created.gen_id, created.mvcc_ts)
            .unwrap();
        assert!(before.is_none(), "collection passed the earlier point");
        let at = conn
            .begin_speculative_at(None, published.gen_id, published.mvcc_ts)
            .unwrap();
        assert!(at.is_some(), "a capture pins the published point");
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

    /// §2 #6 / T-T1.3.1: power-cut crash-at-every-write sweep on `Machine::open_on` with
    /// `Simulated` disk across ordinary Raft applies, `PitrClose`, explicit `flush_durable`,
    /// and checkpointing (including background-checkpoint-triggering payload volume).
    #[test]
    fn s2a_machine_simulated_disk_crash_at_every_write_recovers_consistently() {
        use amphora_engine::storage::versioned::disk::Simulated;

        let dir = tempfile::tempdir().unwrap();
        let conf = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let open_machine = |name: &str, disk: Arc<Simulated>| -> Result<Machine, Refusal> {
            let path = dir.path().join(name);
            let owner = crate::database::Owned::unbudgeted(
                Arc::new(crate::database::exclusive_file(&path).unwrap()),
                None,
            );
            Machine::open_on(&path, disk, conf.clone(), owner, 1, true)
        };

        // Pre-build deterministic Raft entries on a clean reference machine so every crash-sweep
        // iteration replays the exact same byte sequence across applies, PitrClose, and flush.
        let mut ref_machine = Machine::open(&dir.path().join("ref.db"), conf.clone()).unwrap();
        let mut entries: Vec<(u64, Vec<u8>)> = Vec::new();
        // Entry 1: schema + baseline row (made durable before crash injection starts).
        let (p1, ()) = ref_machine
            .prepare(|c| {
                c.execute_batch(
                    "CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT, pad BLOB); \
                     INSERT INTO items VALUES (1, 'base', zeroblob(64))",
                )?;
                Ok(())
            })
            .unwrap();
        let e1 = closed::stamp(1_000_000_000, &p1.encode().unwrap());
        ref_machine
            .apply(
                &EntryRef {
                    index: 1,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"e1",
                    data: &e1,
                },
                &mut Vec::new(),
            )
            .unwrap();
        entries.push((1, e1));

        // Entries 2..=5: incompressible payload rows large enough to cross `checkpointed_bytes`
        // (12 KiB) and trigger background/explicit checkpointing alongside PitrClose.
        let mut rng = 0x517c_c1b7_2722_0a95u64;
        for idx in 2..=5u64 {
            let mut blob = vec![0u8; 4096];
            for b in &mut blob {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                *b = (rng & 0xff) as u8;
            }
            let hex: String = blob.iter().map(|b| format!("{b:02x}")).collect();
            let (p, ()) = ref_machine
                .prepare(|c| {
                    c.execute_batch(&format!(
                        "INSERT INTO items VALUES ({idx}, 'row-{idx}', X'{hex}')"
                    ))?;
                    Ok(())
                })
                .unwrap();
            let data = closed::stamp(1_000_000_000 + idx * 1_000_000, &p.encode().unwrap());
            ref_machine
                .apply(
                    &EntryRef {
                        index: idx,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"d",
                        data: &data,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
            entries.push((idx, data));
        }
        // Entry 6: quorum-committed PitrClose covering indices <= 5 at second 1005.
        let pitr_close = closed::PitrClose {
            up_to_index: 5,
            closed_sec: 1005,
            unknown_from: None,
        };
        let e6 = closed::stamp(1_005_000_000, &closed::pitr_entry(pitr_close).unwrap());
        ref_machine
            .apply(
                &EntryRef {
                    index: 6,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"pitr",
                    data: &e6,
                },
                &mut Vec::new(),
            )
            .unwrap();
        entries.push((6, e6));
        drop(ref_machine);

        let setup_base = |name: &str, disk: &Arc<Simulated>| -> Machine {
            let mut m = open_machine(name, Arc::clone(disk)).unwrap();
            m.apply(
                &EntryRef {
                    index: entries[0].0,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"e1",
                    data: &entries[0].1,
                },
                &mut Vec::new(),
            )
            .unwrap();
            m.flush_durable().unwrap();
            m
        };

        // Measure exact operation count for applying entries 2..=6 + flush_durable + checkpoint.
        let probe = Arc::new(Simulated::new(1, 1).unwrap());
        let mut probe_m = setup_base("probe.db", &probe);
        let ops_before = probe.operations();
        for (idx, data) in &entries[1..] {
            probe_m
                .apply(
                    &EntryRef {
                        index: *idx,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"d",
                        data,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
        }
        probe_m.flush_durable().unwrap();
        probe_m
            .storage()
            .checkpoint(amphora_engine::CheckpointMode::Full)
            .unwrap();
        let total_ops = probe.operations().saturating_sub(ops_before);
        drop(probe_m);
        assert!(
            total_ops > 0,
            "expected disk operations during apply+flush+checkpoint"
        );

        for crash_op in 0..=total_ops {
            let disk =
                Arc::new(Simulated::new(crash_op.wrapping_mul(17).wrapping_add(3), 1).unwrap());
            let name = format!("crash-{crash_op}.db");
            let mut m = setup_base(&name, &disk);
            disk.crash_after(crash_op);
            let mut flushed_ok = false;
            let mut applied_all = true;
            for (idx, data) in &entries[1..] {
                if m.apply(
                    &EntryRef {
                        index: *idx,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"d",
                        data,
                    },
                    &mut Vec::new(),
                )
                .is_err()
                {
                    applied_all = false;
                    break;
                }
            }
            if applied_all && m.flush_durable().is_ok() {
                flushed_ok = true;
                let _ = m.storage().checkpoint(amphora_engine::CheckpointMode::Full);
            }
            drop(m);
            disk.power_cut().unwrap();

            let mut reopened = open_machine(&name, Arc::clone(&disk)).unwrap_or_else(|e| {
                panic!(
                    "crash_op {crash_op}/{total_ops} (flushed={flushed_ok}): reopen failed: {e:?}"
                )
            });
            let applied_idx = reopened.applied().index;
            assert!(
                (1..=6).contains(&applied_idx),
                "crash_op {crash_op}: unexpected applied index {applied_idx}"
            );
            if flushed_ok {
                assert_eq!(
                    applied_idx, 6,
                    "crash_op {crash_op}: flush_durable succeeded but lost committed prefix"
                );
                assert_eq!(reopened.pitr_history(), &[pitr_close]);
            }
            // Verify exact prefix consistency between `applied_idx` and table rows in `items`.
            let rows: Vec<(i64, String)> = reopened
                .read(|c| {
                    let mut out = Vec::new();
                    let mut stmt = c.prepare("SELECT id, val FROM items ORDER BY id")?;
                    let mut iter = stmt.query([])?;
                    while let Some(row) = iter.next()? {
                        out.push((row.get::<_, i64>(0usize)?, row.get::<_, String>(1usize)?));
                    }
                    Ok(out)
                })
                .unwrap();
            let expected_data_rows = applied_idx.min(5);
            assert_eq!(
                rows.len(),
                usize::try_from(expected_data_rows).unwrap(),
                "crash_op {crash_op}: applied_idx={applied_idx} vs rows={rows:?}"
            );
            assert_eq!(rows[0], (1, "base".to_string()));
            for r in 2..=expected_data_rows {
                let idx = usize::try_from(r - 1).unwrap();
                assert_eq!(rows[idx], (i64::try_from(r).unwrap(), format!("row-{r}")));
            }
            if applied_idx == 6 {
                assert_eq!(reopened.pitr_history(), &[pitr_close]);
            } else {
                assert!(reopened.pitr_history().is_empty());
            }
        }

        // Sweep 2: crash-at-every-write starting from op 0 (during fresh Machine::open_on
        // bootstrap AND concurrent background `amphora-vckpt` checkpointing with speculative
        // prepare/apply cycles).
        let probe2 = Arc::new(Simulated::new(2, 1).unwrap());
        {
            let mut m = open_machine("probe-bg.db", Arc::clone(&probe2)).unwrap();
            for (idx, data) in &entries {
                let _ = m.prepare(|c| {
                    c.execute_batch("CREATE TABLE IF NOT EXISTS probe_tmp(k INTEGER PRIMARY KEY)")?;
                    Ok(())
                });
                m.apply(
                    &EntryRef {
                        index: *idx,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"bg",
                        data,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
            }
            m.flush_durable().unwrap();
        }
        let open_and_bg_ops = probe2.operations();
        for crash_op in 0..=open_and_bg_ops {
            let disk =
                Arc::new(Simulated::new(crash_op.wrapping_mul(31).wrapping_add(7), 1).unwrap());
            let name = format!("crash-bg-{crash_op}.db");
            disk.crash_after(crash_op);
            if let Ok(mut m) = open_machine(&name, Arc::clone(&disk)) {
                for (idx, data) in &entries {
                    let _ = m.prepare(|c| {
                        c.execute_batch(
                            "CREATE TABLE IF NOT EXISTS probe_tmp(k INTEGER PRIMARY KEY)",
                        )?;
                        Ok(())
                    });
                    if m.apply(
                        &EntryRef {
                            index: *idx,
                            term: 1,
                            kind: hyper_raft::proto::EntryType::EntryNormal,
                            context: b"bg",
                            data,
                        },
                        &mut Vec::new(),
                    )
                    .is_err()
                    {
                        break;
                    }
                }
                let _ = m.flush_durable();
            }
            disk.power_cut().unwrap();

            let mut reopened = open_machine(&name, Arc::clone(&disk)).unwrap_or_else(|e| {
                panic!("crash_bg_op {crash_op}/{open_and_bg_ops}: reopen failed: {e:?}")
            });
            let applied_idx = reopened.applied().index;
            assert!(
                applied_idx <= 6,
                "crash_bg_op {crash_op}: unexpected applied index {applied_idx}"
            );
            if applied_idx >= 1 {
                let rows: Vec<i64> = reopened
                    .read(|c| {
                        let mut out = Vec::new();
                        let mut stmt = c.prepare("SELECT id FROM items ORDER BY id")?;
                        let mut iter = stmt.query([])?;
                        while let Some(row) = iter.next()? {
                            out.push(row.get::<_, i64>(0usize)?);
                        }
                        Ok(out)
                    })
                    .unwrap();
                let expected: Vec<i64> = (1..=i64::try_from(applied_idx.min(5)).unwrap()).collect();
                assert_eq!(rows, expected, "crash_bg_op {crash_op}: prefix mismatch");
            }
        }
    }

    /// §1.5 / §2 #6: resumable `.v2` bootstrap seed (`amphora.seed.v2\0`) on `Simulated` disk
    /// survives power cuts at EVERY disk write across intermediate chunks and final snapshot
    /// installation, resumes cleanly without duplicating or corrupting base rows, refuses `.v1`
    /// seeds fail-closed, and keeps post-seed deltas intact on duplicate final chunk replay.
    #[test]
    fn s2a_resumable_v2_seed_simulated_disk_crash_recovery() {
        use amphora_engine::storage::versioned::disk::Simulated;

        let dir = tempfile::tempdir().unwrap();
        let conf = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let source_path = dir.path().join("seed-src.db");
        let mut rng = 0x243f_6a88_85a3_08d3u64;
        let mut payload = vec![0u8; 9_000];
        for b in &mut payload {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            *b = (rng & 0xff) as u8;
        }
        {
            let db = Db::open_versioned(&source_path).unwrap();
            db.exec("CREATE TABLE retained(id INTEGER PRIMARY KEY, label TEXT, pad BLOB)")
                .unwrap();
            db.query(
                "INSERT INTO retained(id, label, pad) VALUES (1, 'seeded-base', ?1)",
                [amphora_engine::Value::from_slice(&payload).unwrap()],
                |_| Ok(true),
            )
            .unwrap();
            db.flusher()().unwrap();
        }
        let declaration = bootstrap::inspect_source(&source_path, 1).unwrap();

        // Collect all `.v2` seed chunk proposals from the source machine.
        let mut src_machine = Machine::open_with_owner(
            &source_path,
            conf.clone(),
            crate::database::Owned::unbudgeted(
                Arc::new(crate::database::exclusive_file(&source_path).unwrap()),
                None,
            ),
            1,
            Some(declaration.clone()),
            true,
        )
        .unwrap();
        let mut chunks: Vec<Vec<u8>> = Vec::new();
        let mut idx = 1u64;
        while src_machine.bootstrap_pending() {
            let chunk = src_machine.prepare_bootstrap(4096).unwrap().unwrap();
            assert!(chunk.starts_with(b"amphora.seed.v2\0"));
            src_machine
                .apply(
                    &EntryRef {
                        index: idx,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"seed",
                        data: &chunk,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
            chunks.push(chunk);
            idx += 1;
        }
        assert!(
            chunks.len() > 1,
            "incompressible payload must span multiple resumable .v2 seed chunks"
        );
        // Build a post-seed delta entry to verify duplicate final chunk idempotence.
        let (post_delta, ()) = src_machine
            .prepare(|c| {
                c.execute_batch("UPDATE retained SET label = 'post-seed-delta' WHERE id = 1")?;
                Ok(())
            })
            .unwrap();
        let post_delta_bytes = post_delta.encode().unwrap();
        drop(src_machine);

        let open_follower = |name: &str, disk: Arc<Simulated>| -> Result<Machine, Refusal> {
            let path = dir.path().join(name);
            let owner = crate::database::Owned::unbudgeted(
                Arc::new(crate::database::exclusive_file(&path).unwrap()),
                None,
            );
            Machine::open_on_with_bootstrap(
                &path,
                disk,
                conf.clone(),
                owner,
                2,
                Some(declaration.clone()),
                true,
            )
        };

        // Measure disk ops required to apply all seed chunks on a follower, including the exact
        // start op of the final chunk (which performs `Storage::install_snapshot` `CURRENT` swap
        // + post-swap SQL metadata reconciliation).
        let probe = Arc::new(Simulated::new(1, 1).unwrap());
        let mut probe_m = open_follower("seed-probe.db", Arc::clone(&probe)).unwrap();
        let ops_before = probe.operations();
        let mut final_chunk_start = 0u64;
        for (i, chunk) in chunks.iter().enumerate() {
            if i + 1 == chunks.len() {
                final_chunk_start = probe.operations().saturating_sub(ops_before);
            }
            probe_m
                .apply(
                    &EntryRef {
                        index: u64::try_from(i + 1).unwrap(),
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"seed",
                        data: chunk,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
        }
        let seed_ops = probe.operations().saturating_sub(ops_before);
        drop(probe_m);
        assert!(seed_ops > 0);

        // Crash across earlier seed chunks AND sweep EVERY SINGLE disk op across the entire final
        // chunk (including every op around `CURRENT` swap and post-swap metadata flush!),
        // power-cut, reopen, resume remaining chunks, and verify exact state!
        let step = (final_chunk_start / 24).max(1);
        let mut crash_points: Vec<u64> = (0..final_chunk_start)
            .step_by(usize::try_from(step).unwrap())
            .collect();
        for op in final_chunk_start..=seed_ops {
            crash_points.push(op);
        }
        crash_points.sort_unstable();
        crash_points.dedup();

        for crash_op in crash_points {
            let disk =
                Arc::new(Simulated::new(crash_op.wrapping_mul(13).wrapping_add(5), 1).unwrap());
            let name = format!("seed-crash-{crash_op}.db");
            let mut follower = open_follower(&name, Arc::clone(&disk)).unwrap();
            // Fail closed on legacy `.v1` seed chunk before mutating state.
            assert!(
                follower
                    .apply(
                        &EntryRef {
                            index: 1,
                            term: 1,
                            kind: hyper_raft::proto::EntryType::EntryNormal,
                            context: b"v1",
                            data: b"amphora.seed.v1\0legacy",
                        },
                        &mut Vec::new(),
                    )
                    .is_err()
            );
            disk.crash_after(crash_op);
            for (i, chunk) in chunks.iter().enumerate() {
                if follower
                    .apply(
                        &EntryRef {
                            index: u64::try_from(i + 1).unwrap(),
                            term: 1,
                            kind: hyper_raft::proto::EntryType::EntryNormal,
                            context: b"seed",
                            data: chunk,
                        },
                        &mut Vec::new(),
                    )
                    .is_err()
                {
                    break;
                }
            }
            drop(follower);
            disk.power_cut().unwrap();

            // Reopen and resume from the durably recovered applied index.
            let mut resumed = open_follower(&name, Arc::clone(&disk)).unwrap_or_else(|e| {
                panic!("seed crash_op {crash_op}/{seed_ops}: reopen failed: {e:?}")
            });
            let resume_from = usize::try_from(resumed.applied().index).unwrap();
            assert!(resume_from <= chunks.len());
            for (i, chunk) in chunks.iter().enumerate().skip(resume_from) {
                resumed
                    .apply(
                        &EntryRef {
                            index: u64::try_from(i + 1).unwrap(),
                            term: 1,
                            kind: hyper_raft::proto::EntryType::EntryNormal,
                            context: b"seed",
                            data: chunk,
                        },
                        &mut Vec::new(),
                    )
                    .unwrap_or_else(|e| {
                        panic!("seed crash_op {crash_op}: resume chunk {i} failed: {e:?}")
                    });
            }
            assert!(!resumed.bootstrap_pending(), "crash_op {crash_op}");
            let label: String = resumed
                .read(|c| {
                    Ok(
                        c.query_row("SELECT label FROM retained WHERE id = 1", [], |r| {
                            r.get::<_, String>(0usize)
                        })?,
                    )
                })
                .unwrap();
            assert_eq!(label, "seeded-base", "crash_op {crash_op}");

            // Apply post-seed delta, then replay the final seed chunk as a later log entry and
            // assert the post-seed delta is preserved idempotently!
            let delta_idx = u64::try_from(chunks.len() + 1).unwrap();
            resumed
                .apply(
                    &EntryRef {
                        index: delta_idx,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"post-delta",
                        data: &post_delta_bytes,
                    },
                    &mut Vec::new(),
                )
                .unwrap();
            resumed
                .apply(
                    &EntryRef {
                        index: delta_idx + 1,
                        term: 1,
                        kind: hyper_raft::proto::EntryType::EntryNormal,
                        context: b"dup-final",
                        data: chunks.last().unwrap(),
                    },
                    &mut Vec::new(),
                )
                .unwrap();
            let after_dup: String = resumed
                .read(|c| {
                    Ok(
                        c.query_row("SELECT label FROM retained WHERE id = 1", [], |r| {
                            r.get::<_, String>(0usize)
                        })?,
                    )
                })
                .unwrap();
            assert_eq!(after_dup, "post-seed-delta", "crash_op {crash_op}");
        }
    }

    #[test]
    fn w12b1_direct_meta_ops_and_apply_batch_preserve_rows_metadata_and_pitr_cuts() {
        let dir = tempfile::tempdir().unwrap();
        let ref_path = dir.path().join("ref.db");
        let batch_path = dir.path().join("batch.db");
        let initial = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let open_disk =
            |path: &std::path::Path| -> Machine { Machine::open(path, initial.clone()).unwrap() };

        let mut ref_m = open_disk(&ref_path);
        let (p1, ()) = ref_m
            .prepare(|c| {
                c.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT)")?;
                c.execute_batch("INSERT INTO items VALUES (1, 'a')")?;
                Ok(())
            })
            .unwrap();
        let e1 = closed::stamp(1_001_000_000, &p1.encode().unwrap());
        ref_m
            .apply(
                &EntryRef {
                    index: 1,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"e1",
                    data: &e1,
                },
                &mut Vec::new(),
            )
            .unwrap();

        let (p2, ()) = ref_m
            .prepare(|c| {
                c.execute_batch("INSERT INTO items VALUES (2, 'b')")?;
                Ok(())
            })
            .unwrap();
        let e2 = closed::stamp(1_002_000_000, &p2.encode().unwrap());
        ref_m
            .apply(
                &EntryRef {
                    index: 2,
                    term: 1,
                    kind: hyper_raft::proto::EntryType::EntryNormal,
                    context: b"e2",
                    data: &e2,
                },
                &mut Vec::new(),
            )
            .unwrap();

        let (p3, ()) = ref_m
            .prepare(|c| {
                c.execute_batch("INSERT INTO items VALUES (3, 'c')")?;
                Ok(())
            })
            .unwrap();
        let e3 = closed::stamp(1_003_000_000, &p3.encode().unwrap());
        let pitr_close = closed::PitrClose {
            up_to_index: 2,
            closed_sec: 1002,
            unknown_from: None,
        };
        let e4 = closed::stamp(1_004_000_000, &closed::pitr_entry(pitr_close).unwrap());

        // Compare direct_meta_ops bytes against SQL-generated metadata ops for the exact same state.
        let roots = ref_m.meta_roots.expect("meta roots must be cached");
        let pitr_state = closed::PitrState {
            closed_index: 2,
            closed_sec: Some(1002),
            observed_causal_sec: 1002,
            last_data_index: 2,
        };
        let mut direct_ops = Vec::new();
        direct_meta_ops(
            roots,
            Point { index: 9, term: 2 },
            &ref_m.conf_encoded,
            Some(1_009_000_000),
            Some(pitr_state),
            &mut direct_ops,
        )
        .unwrap();
        assert_eq!(direct_ops.len(), 3);
        let conf_snapshot = ref_m.configuration.clone();
        let before_time = ref_m.time;
        let (_, sql_resolved, _, _) = ref_m
            .db
            .prepare_speculative(None, |c| {
                marker(c, Point { index: 9, term: 2 }, &conf_snapshot)?;
                closed::record(c, before_time, Some(1_009_000_000))?;
                closed::pitr_save_state(c, pitr_state)?;
                Ok(())
            })
            .unwrap();
        assert_eq!(direct_ops, sql_resolved.ops);

        // Apply all 4 entries in a single StateMachine::apply_batch call on a fresh machine.
        let mut batch_m = open_disk(&batch_path);
        let batch_entries = [
            EntryRef {
                index: 1,
                term: 1,
                kind: hyper_raft::proto::EntryType::EntryNormal,
                context: b"e1",
                data: &e1,
            },
            EntryRef {
                index: 2,
                term: 1,
                kind: hyper_raft::proto::EntryType::EntryNormal,
                context: b"e2",
                data: &e2,
            },
            EntryRef {
                index: 3,
                term: 1,
                kind: hyper_raft::proto::EntryType::EntryNormal,
                context: b"e3",
                data: &e3,
            },
            EntryRef {
                index: 4,
                term: 1,
                kind: hyper_raft::proto::EntryType::EntryNormal,
                context: b"e4",
                data: &e4,
            },
        ];
        let mut answers = Vec::new();
        let applied = batch_m.apply_batch(&batch_entries, &mut answers, &mut || false);
        assert_eq!(applied, Ok(4));
        assert_eq!(batch_m.applied(), Point { index: 4, term: 1 });
        assert_eq!(batch_m.closed(), Some(1_004_000_000));
        assert_eq!(batch_m.pitr_history(), &[pitr_close]);
        let all_rows: Vec<(i64, String)> = batch_m
            .read(|c| {
                let mut out = Vec::new();
                let mut stmt = c.prepare("SELECT id, v FROM items ORDER BY id")?;
                let mut rows = stmt.query([])?;
                while let Some(r) = rows.next()? {
                    out.push((r.get(0usize)?, r.get(1usize)?));
                }
                Ok(out)
            })
            .unwrap();
        assert_eq!(
            all_rows,
            vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
        );

        // Flush, reopen at mid-batch RecoveryCut::RaftIndex(2), and verify exact prefix cut!
        batch_m.flush_durable().unwrap();
        drop(batch_m);
        let reopened = open_disk(&batch_path);
        assert_eq!(reopened.applied(), Point { index: 4, term: 1 });
        assert_eq!(reopened.closed(), Some(1_004_000_000));
        assert_eq!(reopened.pitr_history(), &[pitr_close]);
        drop(reopened);

        let cut_storage = VersionedStorage::open_recovering_through(
            batch_path.to_str().unwrap(),
            false,
            None,
            None,
            amphora_engine::storage::versioned::redo::RecoveryCut::RaftIndex(2),
            None,
        )
        .unwrap();
        drop(cut_storage);
        let cut_db = Db::open_versioned(&batch_path).unwrap();
        let mut cut_rows = Vec::new();
        cut_db
            .query_owned("SELECT id, v FROM items ORDER BY id", [], |r| {
                cut_rows.push((r.get::<i64>(0)?, r.get::<String>(1)?));
                Ok(true)
            })
            .unwrap();
        assert_eq!(
            cut_rows,
            vec![(1, "a".into()), (2, "b".into())],
            "apply_batch must preserve exact per-entry raft_index for middle-of-batch PITR cuts"
        );
    }

    /// CP-T1.8 (replication.md, "Decision (W47A)"): a batch stopped anywhere is the same batch. Do:
    /// 24 writes applied as one batch; then on 24 seeded schedules, in batches stopped where the
    /// schedule says, the machine flushed or not and opened again after some of them, what is left
    /// given from the point it opened at. Expect: at each stop the readers' count of rows is that of
    /// the writes applied, at least one a batch; and at the end the same answers, in order, the same
    /// rows and the same closed time, opened again too.
    #[test]
    fn w47a_a_stopped_batch_is_the_same_batch() {
        const WRITES: u64 = 24;
        let dir = tempfile::tempdir().unwrap();
        let initial = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let open = |name: &str| Machine::open(&dir.path().join(name), initial.clone()).unwrap();
        let mut whole = open("whole.db");
        let mut data = Vec::new();
        for index in 1..=WRITES {
            let (prepared, ()) = whole
                .prepare(|c| {
                    if index == 1 {
                        c.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT)")?;
                    }
                    c.execute_batch(&format!("INSERT INTO items VALUES ({index}, 'v{index}')"))?;
                    Ok(())
                })
                .unwrap();
            let stamped = closed::stamp((1_000 + index) * 1_000_000, &prepared.encode().unwrap());
            let entry = EntryRef {
                index,
                term: 1,
                kind: hyper_raft::proto::EntryType::EntryNormal,
                context: b"w",
                data: &stamped,
            };
            whole.apply(&entry, &mut Vec::new()).unwrap();
            data.push(stamped);
        }
        let entries: Vec<EntryRef<'_>> = (1..=WRITES)
            .zip(&data)
            .map(|(index, data)| EntryRef {
                index,
                term: 1,
                kind: hyper_raft::proto::EntryType::EntryNormal,
                context: b"w",
                data,
            })
            .collect();
        let rows = |m: &mut Machine| -> Vec<(i64, String)> {
            m.read(|c| {
                let mut out = Vec::new();
                let mut stmt = c.prepare("SELECT id, v FROM items ORDER BY id")?;
                let mut rows = stmt.query([])?;
                while let Some(r) = rows.next()? {
                    out.push((r.get(0usize)?, r.get(1usize)?));
                }
                Ok(out)
            })
            .unwrap()
        };
        let mut expected = Vec::new();
        let mut at_once = open("at-once.db");
        let applied = at_once.apply_batch(&entries, &mut expected, &mut || false);
        assert_eq!(applied, Ok(entries.len()));
        let all = rows(&mut whole);
        assert_eq!(rows(&mut at_once), all);

        let mut stops = 0;
        for seed in 0..24u64 {
            let mut draw = seed;
            let mut chance = |of: u64| {
                draw = draw
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (draw >> 33) % of == 0
            };
            let name = format!("stopped-{seed}.db");
            let mut m = open(&name);
            let mut answers: Vec<Applied> = Vec::new();
            while m.applied().index < WRITES {
                let from = usize::try_from(m.applied().index).unwrap();
                let left = &entries[from..];
                let done = m
                    .apply_batch(left, &mut answers, &mut || chance(3))
                    .unwrap();
                assert!(done > 0, "seed {seed}: a batch that moved nothing");
                stops += u32::from(done < left.len());
                assert_eq!(m.applied().index, u64::try_from(from + done).unwrap());
                assert_eq!(
                    rows(&mut m).len(),
                    from + done,
                    "seed {seed}: a reader's rows"
                );
                if chance(2) {
                    m.flush_durable().unwrap();
                }
                if chance(4) {
                    drop(m);
                    m = open(&name);
                    let kept = m.applied().index;
                    answers.retain(|answer| answer.index <= kept);
                }
            }
            let said = |answers: &[Applied]| -> Vec<(u64, Option<u64>, bool)> {
                let each = answers.iter();
                each.map(|a| (a.index, a.time, a.result.is_ok())).collect()
            };
            assert_eq!(said(&answers), said(&expected), "seed {seed}");
            m.flush_durable().unwrap();
            let closed = m.closed();
            drop(m);
            let mut reopened = open(&name);
            assert_eq!(rows(&mut reopened), all, "seed {seed}");
            assert_eq!(
                (reopened.closed(), closed),
                (whole.closed(), whole.closed())
            );
            assert_eq!(reopened.applied(), whole.applied());
        }
        assert!(stops > 100, "{stops} batches stopped short");
    }

    /// A `[NULL, a, b]` record, as a table with a rowid alias and two integers keeps it.
    fn two_ints(a: i64, b: i64) -> Vec<u8> {
        let mut out = vec![4u8, 0, 6, 6];
        out.extend_from_slice(&a.to_be_bytes());
        out.extend_from_slice(&b.to_be_bytes());
        out
    }

    /// Applies `ops` to `rows` as a follower does: a put and a removal of the row, an add to the
    /// column's value as it stands.
    fn applied(rows: &mut std::collections::BTreeMap<Vec<u8>, (i64, i64)>, ops: &[Op]) {
        use amphora_engine::storage::versioned::escrow_bamboo::read_record_int_column;
        for op in ops {
            match op {
                Op::Put { key, value, .. } => {
                    let int = |col| read_record_int_column(value, col).unwrap().unwrap();
                    rows.insert(key.clone(), (int(1), int(2)));
                }
                Op::Remove { key, .. } => {
                    rows.remove(key);
                }
                Op::EscrowAdd {
                    key,
                    col_idx,
                    delta,
                    ..
                } => {
                    let row = rows.get_mut(key).expect("an add to no row");
                    *(if *col_idx == 1 {
                        &mut row.0
                    } else {
                        &mut row.1
                    }) += delta;
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// Do: capture transactions of one to four snapshots, seeded, over eight rows of two integers,
    /// each step over the ones before it, its statements putting rows, removing them and adding to
    /// either column; fold each into a delta. Expect: the delta, applied, leaves the rows the steps
    /// leave applied one after another; each add still carrying its bounds is the one write of its
    /// column, and the steps count the operations they hold (W12B-1, `AC-T1.9.1`).
    #[test]
    fn w12b1_a_transactions_folded_steps_apply_as_its_steps_one_after_another() {
        use amphora_engine::storage::versioned::escrow_bamboo::{EscrowEligibility, IntDomain};
        use amphora_engine::storage::versioned::memory::Capped;
        const TREE: u64 = 5;
        let wide = |a: i64| 1_000_000_000_000 + a;
        let eligible = EscrowEligibility {
            has_returning: false,
            read_col_before: false,
            read_col_after: false,
            has_triggers: false,
            has_secondary_index_on_col: false,
            has_foreign_key: false,
            is_generated_col: false,
            has_multi_col_check: false,
            is_non_null_int_cell: true,
            affected_rows: 1,
        };
        let mut rng = 0x5EED_u64;
        let mut under = |bound: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % bound
        };
        let (mut kept, mut spent) = (0, 0);
        for round in 0..400 {
            let before: std::collections::BTreeMap<Vec<u8>, (i64, i64)> = (0..8i64)
                .map(|r| (rowid_key(r).to_vec(), (wide(r), wide(-r))))
                .collect();
            let mut rows = before.clone();
            let (mut earlier, mut last, mut parent) = (Vec::new(), None, None);
            let steps = 1 + under(4);
            for step in 0..steps {
                let source = Arc::new(Capped::new(1 << 24));
                let header = Default::default();
                let mut ov = VersionedOverlay::new(source, parent.take(), 1, 0, header, 8);
                for _ in 0..=under(4) {
                    let key = rowid_key(i64::try_from(under(8)).unwrap()).to_vec();
                    let by = i64::try_from(under(1_000)).unwrap() - 500;
                    match (under(5), rows.get(&key).copied()) {
                        (0, _) => {
                            ov.put(TREE, key.clone(), two_ints(wide(by), wide(round)))
                                .unwrap();
                            rows.insert(key, (wide(by), wide(round)));
                        }
                        (1, _) => {
                            ov.remove(TREE, key.clone()).unwrap();
                            rows.remove(&key);
                        }
                        (_, None) => {}
                        (_, Some((mut a, mut b))) => {
                            let col_idx = 1 + u16::try_from(under(2)).unwrap();
                            *(if col_idx == 1 { &mut a } else { &mut b }) += by;
                            let spec = EscrowSpec {
                                tree: TREE,
                                key: key.clone(),
                                col_idx,
                                delta: by,
                                domain: IntDomain::Int8,
                                min_bound: None,
                                max_bound: None,
                                where_min: None,
                                where_max: None,
                                max_inline_bytes: 256,
                            };
                            ov.put_escrow_or_demote(spec, two_ints(a, b), eligible)
                                .unwrap();
                            rows.insert(key, (a, b));
                        }
                    }
                }
                let resolved = ov.into_resolved_commit();
                parent = Some(Arc::clone(&resolved.overlay));
                let reads = readsets::LogicalReadSet::default();
                if step + 1 == steps {
                    last = Some((10 + step, resolved, reads));
                } else {
                    earlier.push(Written {
                        base_index: 10 + step,
                        ops: resolved.ops,
                        read_set: reads,
                        escrow_specs: Vec::new(),
                    });
                }
            }
            let last = last.unwrap();
            let offered = last.1.escrow_specs.len();
            let base = Point { index: 10, term: 2 };
            let prepared = Prepared::from_resolved_pg(base, 1, earlier, last).unwrap();
            let mut folded = before.clone();
            applied(&mut folded, &prepared.ops);
            assert_eq!(folded, rows, "round {round}: {:?}", prepared.ops);
            for spec in &prepared.escrow_specs {
                let writes = prepared.ops.iter().filter(|op| match op {
                    Op::Put { key, .. } | Op::Remove { key, .. } => *key == spec.key,
                    Op::EscrowAdd { key, col_idx, .. } => {
                        *key == spec.key && *col_idx == spec.col_idx
                    }
                    _ => false,
                });
                if steps > 1 {
                    assert_eq!(writes.count(), 1, "round {round}: {spec:?}");
                }
                kept += 1;
            }
            spent += offered - prepared.escrow_specs.len();
            let counted: u64 = prepared.later.iter().map(|step| step.ops).sum();
            assert!(counted <= prepared.ops.len() as u64);
            let read = Prepared::decode(&prepared.encode().unwrap()).unwrap();
            assert_eq!((read.ops, read.later), (prepared.ops, prepared.later));
        }
        assert!(
            kept > 0 && spent > 0,
            "{kept} adds kept their bounds, {spent} lost them"
        );
    }

    /// The next of a fixed run of numbers (splitmix64, Steele, Lea and Flood, OOPSLA 2014).
    fn drawn(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// CP-T1.8 (AC-T1.8.3; replication.md, "Decision (W46B)"): what a sealed write says is what its
    /// entry says, so a leader that checks the one logs what it checked. Do: seal 500 transactions
    /// drawn at random, of every operation, one to four snapshots, adds, header changes and read sets,
    /// one in fifty with a read set past the entry's bound; place each, half of them as checked.
    /// Expect: each entry the bytes the owned wire form encodes to, with its own base and no time;
    /// what it decodes to the write it was sealed with; and once placed the leader's time, the new
    /// base of a checked one and the old of the other, nothing else moved, and what the leader keeps
    /// of it what the entry decodes to.
    #[test]
    fn w46b_a_sealed_write_says_what_its_entry_says() {
        use amphora_engine::storage::versioned::escrow_bamboo::IntDomain;
        let mut state = 46;
        let (mut steps, mut cut) = (0, 0);
        for round in 0..500 {
            let mut draw = |below: u64| drawn(&mut state) % below;
            let bytes =
                |n: u64, fill: u64| vec![u8::try_from(fill).unwrap(); usize::try_from(n).unwrap()];
            let op = |draw: &mut dyn FnMut(u64) -> u64| {
                let (tree, key) = (2 + draw(9), bytes(1 + draw(20), draw(256)));
                match draw(7) {
                    0 | 1 => Op::Put {
                        tree,
                        key,
                        value: bytes(draw(300), draw(256)),
                    },
                    2 => Op::Remove { tree, key },
                    3 => Op::EscrowAdd {
                        tree,
                        key,
                        col_idx: u16::try_from(draw(5)).unwrap(),
                        delta: i64::try_from(draw(1 << 40)).unwrap() - (1 << 39),
                    },
                    4 => Op::Made { tree },
                    5 => Op::Dropped { tree },
                    _ => Op::Ordered { tree, order: key },
                }
            };
            let read_set =
                |draw: &mut dyn FnMut(u64) -> u64, past_bound: bool| readsets::LogicalReadSet {
                    read_keys: (0..draw(5))
                        .map(|_| (draw(9), bytes(1 + draw(9), draw(256))))
                        .collect(),
                    read_ranges: (0..draw(3))
                        .map(|_| readsets::WireReadRange {
                            tree: draw(9),
                            start: (draw(2) == 0).then(|| bytes(draw(9), draw(256))),
                            end: Some(bytes(
                                if past_bound {
                                    u64::try_from(COMMAND_BYTES + COMMAND_ENVELOPE).unwrap()
                                } else {
                                    draw(9)
                                },
                                draw(256),
                            )),
                        })
                        .collect(),
                    header_fields_read: u16::try_from(draw(64)).unwrap(),
                    schema_cookie_read: (draw(2) == 0)
                        .then(|| u32::try_from(draw(1 << 20)).unwrap()),
                };
            let base = Point {
                index: 1 + draw(1 << 40),
                term: 1 + draw(1 << 20),
            };
            let mut ops: Vec<Op> = (0..1 + draw(6)).map(|_| op(&mut draw)).collect();
            let later: Vec<readsets::Step> = (0..draw(4))
                .map(|_| {
                    let own: Vec<Op> = (0..draw(4)).map(|_| op(&mut draw)).collect();
                    let step = readsets::Step {
                        base_index: base.index + draw(50),
                        ops: u64::try_from(own.len()).unwrap(),
                        read_set: read_set(&mut draw, false),
                    };
                    ops.extend(own);
                    step
                })
                .collect();
            let mut prepared =
                Prepared::for_test(base, ops, Some(read_set(&mut draw, round % 50 == 0)));
            prepared.later = later;
            prepared.orig_schema_cookie = u32::try_from(draw(1 << 20)).unwrap();
            prepared.header_delta = (draw(4) == 0)
                .then(|| HeaderDelta::pg_next_oid(u32::try_from(1 + draw(1 << 20)).unwrap()));
            prepared.escrow_specs = (0..draw(3))
                .map(|_| EscrowSpec {
                    tree: draw(9),
                    key: bytes(draw(9), draw(256)),
                    col_idx: u16::try_from(draw(5)).unwrap(),
                    delta: i64::try_from(draw(1 << 20)).unwrap(),
                    domain: if draw(2) == 0 {
                        IntDomain::Int4
                    } else {
                        IntDomain::Int8
                    },
                    min_bound: if draw(2) == 0 { Some(-7) } else { None },
                    max_bound: if draw(2) == 0 { Some(7) } else { None },
                    where_min: None,
                    where_max: Some(1 << 30),
                    max_inline_bytes: 256,
                })
                .collect();
            let image = (draw(2) == 0).then(|| api::replication::Bootstrap {
                source_node: 1 + draw(9),
                source_id: [3; 32],
            });

            let owned = |read_set: Option<readsets::LogicalReadSet>| {
                let wire_op = |op: &Op| match op.clone() {
                    Op::Put { tree, key, value } => WireOp::Put { tree, key, value },
                    Op::Remove { tree, key } => WireOp::Remove { tree, key },
                    Op::Made { tree } => WireOp::Made { tree },
                    Op::Dropped { tree } => WireOp::Dropped { tree },
                    Op::Ordered { tree, order } => WireOp::Ordered { tree, order },
                    Op::EscrowAdd {
                        tree,
                        key,
                        col_idx,
                        delta,
                    } => WireOp::EscrowAdd {
                        tree,
                        key,
                        col_idx,
                        delta,
                    },
                    other => panic!("not drawn: {other:?}"),
                };
                let mut entry = closed::stamp(0, DELTA_V2_MAGIC);
                entry.extend(base.index.to_le_bytes());
                entry.extend(base.term.to_le_bytes());
                let steps = read_set.is_some() && !prepared.later.is_empty();
                entry.extend(
                    postcard::to_allocvec(&WireDeltaBody {
                        baseline: image.clone(),
                        lock: None,
                        orig_schema_cookie: prepared.orig_schema_cookie,
                        ops: prepared.ops.iter().map(wire_op).collect(),
                        header_delta: prepared.header_delta.map(WireHeaderDelta::from),
                        escrow_specs: prepared
                            .escrow_specs
                            .iter()
                            .map(|spec| readsets::WireEscrowSpec::try_from(spec).unwrap())
                            .collect(),
                        read_set,
                    })
                    .unwrap(),
                );
                if steps {
                    entry.extend(postcard::to_allocvec(&prepared.later).unwrap());
                }
                entry
            };
            let bound = closed::STAMP_BYTES + COMMAND_BYTES + COMMAND_ENVELOPE;
            let whole = owned(prepared.read_set.clone());
            let expected = if whole.len() > bound {
                owned(None)
            } else {
                whole
            };
            cut += usize::from(
                expected.len() < bound && owned(prepared.read_set.clone()).len() > bound,
            );
            steps += prepared.later.len();

            let sealed = Sealed::seal(prepared, image).unwrap();
            assert!(sealed.entry == expected, "round {round}: the entry's bytes");
            let said = format!("{:?}", sealed.write);
            let decoded = readsets::Write::decode(&sealed.entry).unwrap();
            assert_eq!(said, format!("{decoded:?}"), "round {round}");
            let (now, onto) = (
                1 + draw(1 << 50),
                Point {
                    index: 1 + draw(1 << 40),
                    term: 9,
                },
            );
            let checked = draw(2) == 0;
            let target = if checked { Some(onto) } else { None };
            let (entry, wrote) = sealed.place(now, target).unwrap();
            let (stamp, body) = closed::open(&entry).unwrap();
            assert_eq!(stamp, Some(now), "round {round}");
            let placed = readsets::Write::decode(&entry).unwrap();
            assert_eq!(
                placed.base,
                if checked { onto } else { base },
                "round {round}"
            );
            let moved = closed::STAMP_BYTES + DELTA_V2_HEAD_LEN;
            assert!(
                entry[moved..] == expected[moved..],
                "round {round}: past the head"
            );
            assert!(body.starts_with(DELTA_V2_MAGIC), "round {round}");
            let reads = if checked {
                readsets::wrote(&entry)
            } else {
                readsets::Wrote::Empty
            };
            assert_eq!(wrote, reads, "round {round}");
        }
        assert!(
            steps > 100 && cut >= 5,
            "{steps} steps, {cut} read sets left out"
        );
    }

    /// Do: end a transaction of two snapshots with an add of 5 to a row, beside its own insert, and
    /// rebase it past another's add of 7 to the same column committed since both snapshots; then past
    /// another's write of the whole row. Expect: the first allowed and the second refused, as one
    /// snapshot's add is (W12B-1, `AC-T1.9.1`).
    #[test]
    fn w12b1_an_add_in_a_transactions_last_step_rebases_past_anothers_add() {
        use amphora_engine::storage::versioned::escrow_bamboo::IntDomain;
        use amphora_engine::storage::versioned::memory::Capped;
        let (tree, key) = (5u64, rowid_key(1).to_vec());
        let spec = EscrowSpec {
            tree,
            key: key.clone(),
            col_idx: 1,
            delta: 5,
            domain: IntDomain::Int8,
            min_bound: None,
            max_bound: None,
            where_min: None,
            where_max: None,
            max_inline_bytes: 256,
        };
        let overlay = VersionedOverlay::new(
            Arc::new(Capped::new(1 << 20)),
            None,
            1,
            0,
            Default::default(),
            8,
        );
        let mut resolved = overlay.into_resolved_commit();
        resolved.ops = vec![spec.into_redo_op()];
        resolved.escrow_specs = vec![spec];
        let insert = Op::Put {
            tree: 6,
            key: rowid_key(9).to_vec(),
            value: two_ints(1, 1),
        };
        let reads = readsets::LogicalReadSet::default;
        let earlier = vec![Written {
            base_index: 10,
            ops: vec![insert.clone()],
            read_set: reads(),
            escrow_specs: Vec::new(),
        }];
        let base = Point { index: 10, term: 2 };
        let prepared =
            Prepared::from_resolved_pg(base, 1, earlier, (11, resolved, reads())).unwrap();
        let write = readsets::Write::decode(&prepared.encode().unwrap()).unwrap();
        let rebased_past = |op: Op| {
            let intervening = [(
                12,
                readsets::Wrote::Delta {
                    ops: vec![op],
                    header_delta: None,
                },
            )];
            readsets::validate_rebase(
                std::slice::from_ref(&write),
                &readsets::RebaseContext {
                    orig_base_index: 10,
                    applied_index: 11,
                    intervening: &readsets::said(&intervening),
                    prior_unapplied: &[],
                    internal_trees: &[],
                    is_byte_order: |_: u64| true,
                    unique: &Default::default(),
                    read_applied_row: |_: u64, _: &[u8]| Some(two_ints(100, 100)),
                },
            )
        };
        assert!(rebased_past(Op::EscrowAdd {
            tree,
            key: key.clone(),
            col_idx: 1,
            delta: 7,
        }));
        assert!(!rebased_past(Op::Put {
            tree,
            key,
            value: two_ints(3, 3),
        }));
        assert!(!rebased_past(insert));
    }

    /// W12B-1 Fix 2 (`AC-T1.9.1`, `tpcb_like` shape): an `EscrowAdd` staged in an earlier step
    /// (`Written::escrow_specs`, e.g. `UPDATE pgbench_branches` before `INSERT INTO pgbench_history`)
    /// preserves its `WHERE`/`CHECK`/domain bounds through `Prepared::from_resolved_pg` and rebases
    /// past concurrent `Op::EscrowAdd`s only while bounds hold; two cancelling adds (`+d` then `-d`)
    /// across steps fold to empty ops and leave no stale spec.
    #[test]
    fn w12b1_an_add_in_an_earlier_step_keeps_its_bounds_and_rebases_past_anothers_add() {
        use amphora_engine::storage::versioned::escrow_bamboo::IntDomain;
        use amphora_engine::storage::versioned::memory::Capped;
        let (tree, key) = (5, rowid_key(1).to_vec());
        let guarded_spec = |delta: i64| EscrowSpec {
            tree,
            key: key.clone(),
            col_idx: 1,
            delta,
            domain: IntDomain::Int4,
            min_bound: None,
            max_bound: None,
            where_min: Some(50),
            where_max: None,
            max_inline_bytes: 256,
        };
        let insert_history = Op::Put {
            tree: 6,
            key: rowid_key(9).to_vec(),
            value: two_ints(1, 1),
        };
        let reads = readsets::LogicalReadSet::default;

        // Case 1: earlier step stages guarded EscrowAdd(-40, where_min=50); last step inserts history.
        let spec_ok = guarded_spec(-40);
        let earlier = vec![Written {
            base_index: 10,
            ops: vec![spec_ok.into_redo_op()],
            read_set: reads(),
            escrow_specs: vec![spec_ok],
        }];
        let mut last_resolved = VersionedOverlay::new(
            Arc::new(Capped::new(1 << 20)),
            None,
            1,
            0,
            Default::default(),
            8,
        )
        .into_resolved_commit();
        last_resolved.ops = vec![insert_history.clone()];
        let prepared = Prepared::from_resolved_pg(
            Point { index: 10, term: 2 },
            1,
            earlier,
            (11, last_resolved, reads()),
        )
        .unwrap();
        let write = readsets::Write::decode(&prepared.encode().unwrap()).unwrap();
        let rebase_with = |intervening_delta: i64| {
            let intervening = [(
                12,
                readsets::Wrote::Delta {
                    ops: vec![Op::EscrowAdd {
                        tree,
                        key: key.clone(),
                        col_idx: 1,
                        delta: intervening_delta,
                    }],
                    header_delta: None,
                },
            )];
            readsets::validate_rebase(
                std::slice::from_ref(&write),
                &readsets::RebaseContext {
                    orig_base_index: 10,
                    applied_index: 11,
                    intervening: &readsets::said(&intervening),
                    prior_unapplied: &[],
                    internal_trees: &[],
                    is_byte_order: |_: u64| true,
                    unique: &Default::default(),
                    read_applied_row: |_: u64, _: &[u8]| Some(two_ints(100, 100)),
                },
            )
        };
        // 100 + (-10) = 90 >= 50 (pre-bound holds) and 90 + (-40) = 50 -> rebase succeeds.
        assert!(rebase_with(-10));
        // 100 + (-55) = 45 < 50 -> where_min bound from the earlier step is violated -> rebase rejects!
        assert!(!rebase_with(-55));

        // Case 2: cancelling adds (+25 in earlier step, -25 in last step) fold cleanly to zero ops.
        let spec_plus = guarded_spec(25);
        let spec_minus = guarded_spec(-25);
        let earlier_cancel = vec![Written {
            base_index: 10,
            ops: vec![spec_plus.into_redo_op()],
            read_set: reads(),
            escrow_specs: vec![spec_plus],
        }];
        let mut last_cancel = VersionedOverlay::new(
            Arc::new(Capped::new(1 << 20)),
            None,
            1,
            0,
            Default::default(),
            8,
        )
        .into_resolved_commit();
        last_cancel.ops = vec![spec_minus.into_redo_op(), insert_history];
        last_cancel.escrow_specs = vec![spec_minus];
        let prepared_cancel = Prepared::from_resolved_pg(
            Point { index: 10, term: 2 },
            1,
            earlier_cancel,
            (11, last_cancel, reads()),
        )
        .unwrap();
        let write_cancel = readsets::Write::decode(&prepared_cancel.encode().unwrap()).unwrap();
        assert_eq!(
            write_cancel.escrow_specs.len(),
            0,
            "cancelling adds across steps must not keep stale EscrowSpecs"
        );
    }

    /// AC-T1.14.3 / B6 / Rev-3 #4 / Rev-4: Raft apply validates BOTH explicit `route_fences` AND
    /// every op's `(table_id, key_position)` against durably applied `SetRangeFence` barriers:
    /// (a) delayed unsplit (`epoch = 0`, empty `route_fences`) write after first split -> StaleRange
    /// (b) delayed write across subsequent cutover -> StaleRange
    /// (c) same-span `conf_version` bump with identical `(base_index, base_term)` -> StaleRange
    /// (d) colocated two-table commit `A + B` where only `B`'s fence changed -> StaleRange, 0 ops installed
    /// (e) out-of-span key position even with matching epoch -> StaleRange
    /// (f) durable across Machine reopen!
    #[test]
    fn w49_2_raft_apply_fences_all_four_cases_and_survives_reopen() {
        use crate::postgres::ranges::signed_to_pos;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fenced");
        let conf = ConfState {
            voters: vec![1],
            ..ConfState::default()
        };
        let mut machine = Machine::open(&path, conf.clone()).unwrap();
        let base = machine.session_base().unwrap();
        let ddl = staged(
            &mut machine,
            &base,
            None,
            "CREATE TABLE tbl_a (id INTEGER PRIMARY KEY, v INTEGER); \
             CREATE TABLE tbl_b (id INTEGER PRIMARY KEY, v INTEGER);",
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 1, term: 1 }, &ddl).unwrap();

        let tree_a = machine.db.root_page("tbl_a").unwrap();
        let tree_b = machine.db.root_page("tbl_b").unwrap();
        let km_a = KeyMap::Ordered {
            column: 1,
            ty: KeyType::Int4,
        };
        let km_b = KeyMap::Ordered {
            column: 1,
            ty: KeyType::Int4,
        };

        // Case (a): Prepare an unsplit write (`route_fences = []`, epoch = 0) BEFORE first split.
        let base1 = machine.session_base().unwrap();
        let mut delayed_unsplit = staged(
            &mut machine,
            &base1,
            None,
            "INSERT INTO tbl_a VALUES (10, 100)",
        );
        assert!(delayed_unsplit.route_fences.is_empty());

        // First split installs `SetRangeFence` for `tbl_a` owning [MIN..=pos(50)] at epoch (1, 0).
        let span_a1 = Span::new(0, signed_to_pos(50)).unwrap();
        let fence1 = Prepared::set_range_fence(
            base1.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id: tree_a,
                span: Some(span_a1),
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
                key_map: Some(km_a.clone()),
            }],
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 2, term: 1 }, &fence1).unwrap();

        // Even if the delayed unsplit write's `(base_index, base_term)` is rebased onto index 2,
        // Raft apply MUST reject it with `StaleRange` before installing ANY op!
        delayed_unsplit.base_index = 2;
        delayed_unsplit.base_term = 1;
        let err_a = apply(
            &mut machine,
            Point { index: 3, term: 1 },
            &delayed_unsplit.encode().unwrap(),
        )
        .unwrap_err();
        assert!(
            is_stale_range_refusal(&err_a),
            "Case (a) delayed unsplit write must fail StaleRange, got {err_a:?}"
        );
        let mut count_a = 0i64;
        machine
            .db
            .query("SELECT COUNT(*) FROM tbl_a", [], |r| {
                count_a = r.get::<i64>(0)?;
                Ok(false)
            })
            .unwrap();
        assert_eq!(count_a, 0, "Case (a) must install zero ops");

        // Fresh write with matching fence (span_a1, (1, 0)) and in-span key 10 succeeds!
        let base3 = machine.session_base().unwrap();
        let good = staged(
            &mut machine,
            &base3,
            None,
            "INSERT INTO tbl_a VALUES (10, 100)",
        )
        .with_route_fences(vec![RouteFence {
            table_id: tree_a,
            span: span_a1,
            epoch: TableRangeEpoch {
                version: 1,
                conf_version: 0,
            },
        }]);
        apply(
            &mut machine,
            Point { index: 4, term: 1 },
            &good.encode().unwrap(),
        )
        .unwrap();

        // Case (e): Out-of-span key (aid = 99 > 50) rejected even with matching epoch!
        let base4 = machine.session_base().unwrap();
        let oos = staged(
            &mut machine,
            &base4,
            None,
            "INSERT INTO tbl_a VALUES (99, 999)",
        )
        .with_route_fences(vec![RouteFence {
            table_id: tree_a,
            span: span_a1,
            epoch: TableRangeEpoch {
                version: 1,
                conf_version: 0,
            },
        }]);
        let err_oos = apply(
            &mut machine,
            Point { index: 5, term: 1 },
            &oos.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_oos));

        // Case (b): Subsequent cutover shrinks `tbl_a` to [0..=pos(25)] at epoch (2, 0).
        let span_a2 = Span::new(0, signed_to_pos(25)).unwrap();
        let base5 = machine.session_base().unwrap();
        let fence2 = Prepared::set_range_fence(
            base5.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id: tree_a,
                span: Some(span_a2),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
                key_map: None,
            }],
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 6, term: 1 }, &fence2).unwrap();

        let base6 = machine.session_base().unwrap();
        let stale_b = staged(
            &mut machine,
            &base6,
            None,
            "INSERT INTO tbl_a VALUES (12, 120)",
        )
        .with_route_fences(vec![RouteFence {
            table_id: tree_a,
            span: span_a1,
            epoch: TableRangeEpoch {
                version: 1,
                conf_version: 0,
            },
        }]);
        let err_b = apply(
            &mut machine,
            Point { index: 7, term: 1 },
            &stale_b.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_b));

        // Case (c): Same-span `conf_version` bump `(2, 0) -> (2, 1)` with identical `(base_index, base_term)`!
        let base7 = machine.session_base().unwrap();
        let fence_conf = Prepared::set_range_fence(
            base7.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id: tree_a,
                span: Some(span_a2),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 1,
                },
                key_map: None,
            }],
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 8, term: 1 }, &fence_conf).unwrap();

        let base8 = machine.session_base().unwrap();
        let stale_conf = staged(
            &mut machine,
            &base8,
            None,
            "INSERT INTO tbl_a VALUES (13, 130)",
        )
        .with_route_fences(vec![RouteFence {
            table_id: tree_a,
            span: span_a2,
            epoch: TableRangeEpoch {
                version: 2,
                conf_version: 0,
            },
        }]);
        assert_eq!(stale_conf.base_index, 8);
        assert_eq!(stale_conf.base_term, 1);
        let err_c = apply(
            &mut machine,
            Point { index: 9, term: 1 },
            &stale_conf.encode().unwrap(),
        )
        .unwrap_err();
        assert!(
            is_stale_range_refusal(&err_c),
            "Case (c) same-span conf_version drift must fail StaleRange even at exact base"
        );

        // Case (d): Colocated two-table commit `A + B` where `A`'s fence matches `(2, 1)` but `B`'s
        // fence advanced to `(2, 0)` -> refuses ENTIRE transaction, installing NEITHER A NOR B!
        let span_b = Span::new(0, signed_to_pos(50)).unwrap();
        let base9 = machine.session_base().unwrap();
        let fence_b = Prepared::set_range_fence(
            base9.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id: tree_b,
                span: Some(span_b),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
                key_map: Some(km_b),
            }],
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 10, term: 1 }, &fence_b).unwrap();

        let base10 = machine.session_base().unwrap();
        let colocated = staged(
            &mut machine,
            &base10,
            None,
            "INSERT INTO tbl_a VALUES (14, 140); INSERT INTO tbl_b VALUES (14, 240);",
        )
        .with_route_fences(vec![
            RouteFence {
                table_id: tree_a,
                span: span_a2,
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 1,
                },
            },
            RouteFence {
                table_id: tree_b,
                span: span_b,
                epoch: TableRangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
            },
        ]);
        let err_d = apply(
            &mut machine,
            Point { index: 11, term: 1 },
            &colocated.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_d));
        let mut rows_ab = (0i64, 0i64);
        machine
            .db
            .query(
                "SELECT (SELECT COUNT(*) FROM tbl_a WHERE id = 14), (SELECT COUNT(*) FROM tbl_b WHERE id = 14)",
                [],
                |r| {
                    rows_ab = (r.get::<i64>(0)?, r.get::<i64>(1)?);
                    Ok(false)
                },
            )
            .unwrap();
        assert_eq!(
            rows_ab,
            (0, 0),
            "Case (d) colocated commit must install zero ops when only B's fence disagreed"
        );

        // Case (f): Flush and reopen `Machine` from disk -> fences remain durably enforced!
        machine.flush_durable().unwrap();
        drop(machine);
        let mut reopened = Machine::open(&path, conf).unwrap();
        assert_eq!(reopened.applied_fences.len(), 2);
        let base_re = reopened.session_base().unwrap();
        let stale_after_reopen = staged(
            &mut reopened,
            &base_re,
            None,
            "INSERT INTO tbl_a VALUES (15, 150)",
        );
        let err_reopen = apply(
            &mut reopened,
            Point { index: 12, term: 1 },
            &stale_after_reopen.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_reopen));
    }

    /// AC-T1.14.5: `expected_schema_version: None` adds exact 0 wire bytes on unsplit DBs,
    /// `SetSchemaFence` persists across reopen, and Raft apply refuses mismatched/missing/
    /// out-of-window `expected_schema_version` with `stale_schema` BEFORE mutating any row.
    #[test]
    fn w49_5a_schema_fence_wire_zero_bytes_when_none_and_raft_apply_refuses_stale_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("schema_f1.db");
        let conf = ConfState {
            voters: vec![1],
            ..Default::default()
        };
        let mut machine = Machine::open(&path, conf.clone()).unwrap();
        assert_eq!(machine.published.schema_version(), 0);

        let base0 = machine.session_base().unwrap();
        let ddl = staged(
            &mut machine,
            &base0,
            None,
            "CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)",
        );
        // Zero extra wire bytes when expected_schema_version is None.
        let bytes_none = ddl.encode().unwrap();
        let decoded_none = Prepared::decode(&bytes_none).unwrap();
        assert_eq!(decoded_none.expected_schema_version, None);
        apply(&mut machine, Point { index: 1, term: 1 }, &bytes_none).unwrap();

        // Install SetSchemaFence(version=2, horizon=500, prior=200) durably through Raft apply.
        let base1 = machine.session_base().unwrap();
        let fence_op = Prepared::set_schema_fence(base1.point(), 2, 500, 200);
        apply(
            &mut machine,
            Point { index: 2, term: 1 },
            &fence_op.encode().unwrap(),
        )
        .unwrap();
        assert_eq!(machine.published.schema_fence(), (2, 500, 200));

        // 1. Delayed write with None (v=0) is refused fail-closed with stale_schema.
        let base2 = machine.session_base().unwrap();
        let w_none = staged(
            &mut machine,
            &base2,
            None,
            "INSERT INTO items VALUES (1, 10)",
        );
        let err_none = apply(
            &mut machine,
            Point { index: 3, term: 1 },
            &w_none.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_schema_refusal(&err_none), "{err_none:?}");

        // 2. Write carrying stale adjacent version (v=1) is refused fail-closed.
        let base3 = machine.session_base().unwrap();
        let w_stale = staged(
            &mut machine,
            &base3,
            None,
            "INSERT INTO items VALUES (2, 20)",
        )
        .with_expected_schema_version(Some(1));
        let err_stale = apply(
            &mut machine,
            Point { index: 4, term: 1 },
            &w_stale.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_schema_refusal(&err_stale), "{err_stale:?}");

        // 3. Write carrying out-of-window version (v=4, |4-2|>1) is refused fail-closed.
        let base4 = machine.session_base().unwrap();
        let w_oob = staged(
            &mut machine,
            &base4,
            None,
            "INSERT INTO items VALUES (3, 30)",
        )
        .with_expected_schema_version(Some(4));
        let err_oob = apply(
            &mut machine,
            Point { index: 5, term: 1 },
            &w_oob.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_schema_refusal(&err_oob), "{err_oob:?}");

        // 4. Write carrying exact matching version (v=2) applies cleanly.
        let base5 = machine.session_base().unwrap();
        let w_ok = staged(
            &mut machine,
            &base5,
            None,
            "INSERT INTO items VALUES (4, 40)",
        )
        .with_expected_schema_version(Some(2));
        apply(
            &mut machine,
            Point { index: 6, term: 1 },
            &w_ok.encode().unwrap(),
        )
        .unwrap();

        let mut count = 0i64;
        machine
            .db
            .query("SELECT COUNT(*) FROM items", [], |r| {
                count = r.get::<i64>(0)?;
                Ok(false)
            })
            .unwrap();
        assert_eq!(count, 1, "only the version-matched write may land");

        // 5. Durability across reopen: schema fence survives flush + reopen and still refuses v=1.
        machine.flush_durable().unwrap();
        drop(machine);
        let mut reopened = Machine::open(&path, conf).unwrap();
        assert_eq!(reopened.published.schema_fence(), (2, 500, 200));
        let base_re = reopened.session_base().unwrap();
        let w_re_stale = staged(
            &mut reopened,
            &base_re,
            None,
            "INSERT INTO items VALUES (5, 50)",
        )
        .with_expected_schema_version(Some(1));
        let err_re = apply(
            &mut reopened,
            Point { index: 7, term: 1 },
            &w_re_stale.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_schema_refusal(&err_re));
    }

    /// S1 (`AC-T1.14.4`): filling `__amphora_pg_intent_done` past capacity evicts older entries,
    /// advances and persists `done_floor[coord]` across machine reopen, and rejects delayed
    /// `Stage` and `Prevent` queries for evicted `(coord, epoch, seq)` while allowing newer
    /// transactions and other coordinators cleanly.
    #[test]
    fn w49_4b_done_floor_persists_across_eviction_and_reopen_rejecting_late_stage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("done_floor.db");
        let conf = ConfState {
            voters: vec![1],
            ..Default::default()
        };
        let mut machine = Machine::open(&path, conf.clone()).unwrap();
        let base0 = machine.session_base().unwrap();
        let ddl = staged(
            &mut machine,
            &base0,
            None,
            "CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)",
        );
        apply(
            &mut machine,
            Point { index: 1, term: 1 },
            &ddl.encode().unwrap(),
        )
        .unwrap();

        let cap = pg_intent_done_cap();
        let total = u64::try_from(cap).unwrap().saturating_add(12);
        let mut next_index = 2u64;
        for seq in 1..=total {
            let base = machine.session_base().unwrap();
            let txn = PgIntentTxnId {
                coordinator: 7,
                epoch: 1,
                seq,
            };
            let prevent = Prepared::pg_intent_control(base.point(), PgIntentOp::Prevent { txn });
            apply(
                &mut machine,
                Point {
                    index: next_index,
                    term: 1,
                },
                &prevent.encode().unwrap(),
            )
            .unwrap();
            next_index = next_index.saturating_add(1);
        }

        let evicted = PgIntentTxnId {
            coordinator: 7,
            epoch: 1,
            seq: 1,
        };
        assert_eq!(
            machine.published.pg_intent_participant_state(evicted),
            PgIntentParticipantState::Done(PgIntentOutcome::Aborted),
            "evicted txn below done_floor must report Done(Aborted), never Absent"
        );

        let stage_evicted = |m: &mut Machine, idx: u64, txn: PgIntentTxnId| {
            let base = m.session_base().unwrap();
            let mut prep = staged(m, &base, None, "INSERT INTO items VALUES (1, 100)");
            prep.pg_intent = Some(Box::new(PgIntentOp::Stage {
                txn,
                anchor_group: 2,
                priority: PgIntentPriority {
                    begin_hlc: 100,
                    txn,
                },
                commit_ts: 100,
                staging_participants: None,
                validate_reads: false,
                snapshot_index: 0,
            }));
            apply(
                m,
                Point {
                    index: idx,
                    term: 1,
                },
                &prep.encode().unwrap(),
            )
        };

        let late_err = stage_evicted(&mut machine, next_index, evicted)
            .expect_err("delayed Stage for evicted txn must be rejected below done_floor");
        assert!(
            matches!(
                late_err,
                Refusal::Serialization { ref what, .. } if what == PG_INTENT_LATE_WHAT
            ),
            "expected pg_intent_late refusal, got {late_err:?}"
        );
        next_index = next_index.saturating_add(1);

        // Flush + reopen from disk: `done_floor[7]` must survive durably and still reject seq=1.
        machine.flush_durable().unwrap();
        drop(machine);
        let mut reopened = Machine::open(&path, conf).unwrap();
        assert_eq!(
            reopened.published.pg_intent_participant_state(evicted),
            PgIntentParticipantState::Done(PgIntentOutcome::Aborted),
            "persisted done_floor must survive Machine reopen"
        );
        let late_after_reopen = stage_evicted(&mut reopened, next_index, evicted)
            .expect_err("delayed Stage after reopen must still be rejected below done_floor");
        assert!(
            matches!(
                late_after_reopen,
                Refusal::Serialization { ref what, .. } if what == PG_INTENT_LATE_WHAT
            ),
            "expected pg_intent_late after reopen, got {late_after_reopen:?}"
        );
        next_index = next_index.saturating_add(1);

        // Newer seq on coordinator 7 and seq=1 on independent coordinator 8 both stage cleanly.
        let fresh_same_coord = PgIntentTxnId {
            coordinator: 7,
            epoch: 1,
            seq: total.saturating_add(50),
        };
        stage_evicted(&mut reopened, next_index, fresh_same_coord)
            .expect("newer seq above done_floor must stage cleanly");
        next_index = next_index.saturating_add(1);

        let other_coord = PgIntentTxnId {
            coordinator: 8,
            epoch: 1,
            seq: 1,
        };
        let base_other = reopened.session_base().unwrap();
        let mut prep_other = staged(
            &mut reopened,
            &base_other,
            None,
            "INSERT INTO items VALUES (2, 200)",
        );
        prep_other.pg_intent = Some(Box::new(PgIntentOp::Stage {
            txn: other_coord,
            anchor_group: 2,
            priority: PgIntentPriority {
                begin_hlc: 200,
                txn: other_coord,
            },
            commit_ts: 200,
            staging_participants: None,
            validate_reads: false,
            snapshot_index: 0,
        }));
        apply(
            &mut reopened,
            Point {
                index: next_index,
                term: 1,
            },
            &prep_other.encode().unwrap(),
        )
        .expect("other coordinator's seq=1 must not be blocked by coordinator 7's done_floor");
    }

    /// Proves W49-5c B5 & S1 directly on `Machine`:
    /// 1. (B5) Resolving `T=1` as `Committed` on participant group B followed by `cap + 50` later
    ///    `Committed` transactions evicting `T=1` from `pg_intent_done` MUST still report
    ///    `Done(Committed)` (NEVER `Done(Aborted)`!) before AND after `Machine::open` reopen so
    ///    an unfinalized `Staging` anchor on group A commits atomically instead of tearing.
    /// 2. (S1) An open long-lived transaction `seq=1` on coordinator 9 that has NOT staged yet
    ///    while `cap + 50` later transactions (`seq=2..`) commit and evict on group B MUST still
    ///    stage cleanly (NEVER refused as `pg_intent_late`!).
    #[test]
    fn w49_5c_committed_eviction_never_aborts_and_open_lagging_txn_stages_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("done-floor-b5-s1.db");
        let conf = ConfState {
            voters: vec![1],
            ..Default::default()
        };
        let mut machine = Machine::open(&path, conf.clone()).unwrap();
        let mut next_index = 1u64;
        {
            let base = machine.session_base().unwrap();
            let create = staged(
                &mut machine,
                &base,
                None,
                "CREATE TABLE items (k INT PRIMARY KEY, v INT)",
            );
            apply(
                &mut machine,
                Point {
                    index: next_index,
                    term: 1,
                },
                &create.encode().unwrap(),
            )
            .unwrap();
            next_index = next_index.saturating_add(1);
        }

        let cap = u64::try_from(pg_intent_done_cap()).unwrap();
        let total = cap.saturating_add(50);
        // B5: coordinator 7 resolves seq=1..=total as Committed (evicting seq=1 past cap).
        for seq in 1..=total {
            let base = machine.session_base().unwrap();
            let txn = PgIntentTxnId {
                coordinator: 7,
                epoch: 1,
                seq,
            };
            let commit_op = Prepared::pg_intent_control(
                base.point(),
                PgIntentOp::Commit {
                    txn,
                    commit_ts: seq.saturating_mul(10),
                    finalize_anchor: false,
                },
            );
            apply(
                &mut machine,
                Point {
                    index: next_index,
                    term: 1,
                },
                &commit_op.encode().unwrap(),
            )
            .unwrap();
            next_index = next_index.saturating_add(1);
        }
        let b5_txn = PgIntentTxnId {
            coordinator: 7,
            epoch: 1,
            seq: 1,
        };
        assert_eq!(
            machine.published.pg_intent_participant_state(b5_txn),
            PgIntentParticipantState::Done(PgIntentOutcome::Committed),
            "B5: evicted Committed txn must report Done(Committed), never Done(Aborted)"
        );

        // S1: coordinator 9 leaves seq=1 open/unseen while seq=2..=(total+1) commit and evict.
        for seq in 2..=total.saturating_add(1) {
            let base = machine.session_base().unwrap();
            let txn = PgIntentTxnId {
                coordinator: 9,
                epoch: 1,
                seq,
            };
            let commit_op = Prepared::pg_intent_control(
                base.point(),
                PgIntentOp::Commit {
                    txn,
                    commit_ts: seq.saturating_mul(10),
                    finalize_anchor: false,
                },
            );
            apply(
                &mut machine,
                Point {
                    index: next_index,
                    term: 1,
                },
                &commit_op.encode().unwrap(),
            )
            .unwrap();
            next_index = next_index.saturating_add(1);
        }
        let lagging_open = PgIntentTxnId {
            coordinator: 9,
            epoch: 1,
            seq: 1,
        };
        assert_eq!(
            machine.published.pg_intent_participant_state(lagging_open),
            PgIntentParticipantState::Absent,
            "S1: unseen open seq=1 must stay Absent, never poisoned by later seq evictions"
        );

        // Flush + reopen: both B5 (Committed floor) and S1 (open seq=1 staging) must hold!
        machine.flush_durable().unwrap();
        drop(machine);
        let mut reopened = Machine::open(&path, conf).unwrap();
        assert_eq!(
            reopened.published.pg_intent_participant_state(b5_txn),
            PgIntentParticipantState::Done(PgIntentOutcome::Committed),
            "B5: committed_floor must persist across reopen and keep reporting Done(Committed)"
        );
        let base = reopened.session_base().unwrap();
        let mut stage_lagging = staged(
            &mut reopened,
            &base,
            None,
            "INSERT INTO items VALUES (1, 100)",
        );
        stage_lagging.pg_intent = Some(Box::new(PgIntentOp::Stage {
            txn: lagging_open,
            anchor_group: 2,
            priority: PgIntentPriority {
                begin_hlc: 1,
                txn: lagging_open,
            },
            commit_ts: 10_000,
            staging_participants: None,
            validate_reads: false,
            snapshot_index: 0,
        }));
        apply(
            &mut reopened,
            Point {
                index: next_index,
                term: 1,
            },
            &stage_lagging.encode().unwrap(),
        )
        .expect("S1: long-lived open seq=1 must stage cleanly after >1638 later txns commit");
    }

    #[test]
    fn w49_7_meta_schema_rowids_stay_deterministic_across_strided_pg_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let conf = ConfState {
            voters: vec![1, 2, 3],
            ..ConfState::default()
        };
        let open_pg = |name: &str, node_id: u64| -> Machine {
            let path = dir.path().join(name);
            let owner = crate::database::Owned::unbudgeted(
                Arc::new(crate::database::exclusive_file(&path).unwrap()),
                None,
            );
            Machine::open_with_dialect(
                &path,
                conf.clone(),
                owner,
                node_id,
                None,
                true,
                MachineDialect::Postgres,
            )
            .unwrap()
        };
        let mut n1 = open_pg("node1.db", 1);
        let mut n2 = open_pg("node2.db", 2);

        // 1. Replicate a user table creation from node 1 to both nodes.
        let base1 = n1.session_base().unwrap();
        let create_ledger = staged(
            &mut n1,
            &base1,
            None,
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL CONSTRAINT chk_bal CHECK (balance >= 0))",
        )
        .encode()
        .unwrap();
        apply(&mut n1, Point { index: 1, term: 1 }, &create_ledger).unwrap();
        apply(&mut n2, Point { index: 1, term: 1 }, &create_ledger).unwrap();

        // 2. Apply fence ops that lazily create internal `__amphora_*` tables locally inside
        //    `advance_with` while both PG nodes have distinct `RowidShare` strides (1 vs 2 mod 3).
        let base2 = n1.session_base().unwrap();
        let fence_bytes = Prepared::set_range_fence(
            base2.point(),
            vec![
                RangeFenceOp::SetRangeFence {
                    table_id: 16384,
                    span: None,
                    epoch: TableRangeEpoch {
                        version: 1,
                        conf_version: 0,
                    },
                    key_map: None,
                },
                RangeFenceOp::SetOwnerEscrow {
                    table_id: 16384,
                    pk_key: "1".to_owned(),
                    col_name: "balance".to_owned(),
                    epoch: 1,
                    active: true,
                },
                RangeFenceOp::SetEscrowFence {
                    table_id: 16384,
                    pk_key: "1".to_owned(),
                    col_name: "balance".to_owned(),
                    min_epoch: 2,
                },
            ],
        )
        .encode()
        .unwrap();
        apply(&mut n1, Point { index: 2, term: 1 }, &fence_bytes).unwrap();
        apply(&mut n2, Point { index: 2, term: 1 }, &fence_bytes).unwrap();

        let schema_rows = |m: &Machine| -> Vec<(i64, String)> {
            let mut rows = Vec::new();
            m.db.query(
                "SELECT rowid, name FROM sqlite_schema ORDER BY rowid",
                [],
                |row| {
                    rows.push((row.get::<i64>(0)?, row.get::<String>(1)?));
                    Ok(true)
                },
            )
            .unwrap();
            rows
        };
        assert_eq!(
            schema_rows(&n1),
            schema_rows(&n2),
            "locally-created internal metadata tables must receive identical sqlite_schema rowids on every strided PG replica"
        );

        // 3. Replicate `ALTER TABLE ... ALTER COLUMN ... TO ...` (which rewrites every
        //    `sqlite_schema` row by rowid from leader's tree 1) onto both nodes.
        let base3 = n1.session_base().unwrap();
        let alter_bytes = staged(
            &mut n1,
            &base3,
            None,
            "ALTER TABLE ledger ALTER COLUMN balance TO balance integer NOT NULL",
        )
        .encode()
        .unwrap();
        apply(&mut n1, Point { index: 3, term: 1 }, &alter_bytes).unwrap();
        apply(&mut n2, Point { index: 3, term: 1 }, &alter_bytes).expect(
            "follower must apply ALTER TABLE ALTER COLUMN without duplicate __amphora_range_fences",
        );
        assert_eq!(schema_rows(&n1), schema_rows(&n2));
    }

    /// AC-T1.14.6 / AC-T1.14.8: already-staged 2PC intents (`PgIntentOp::Commit`) MUST materialize
    /// cleanly across surviving-span `SetRangeFence` epoch bumps and `SetSubSpanFence` pre-tail
    /// drains (while new `Stage` ops inside `fenced_span` stay blocked), and MUST still fail
    /// closed when `applied.span` no longer owns the intent's key or has been released (`None`).
    #[test]
    fn w49_8_pg_intent_commit_survives_subspan_fence_and_surviving_epoch_bump_while_refusing_unowned_span()
     {
        use crate::postgres::catalog::{KeyMap, KeyType, TableRangeEpoch};
        use crate::postgres::ranges::signed_to_pos;
        use crate::reshard::Span;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("intent_live_split.db");
        let conf = ConfState {
            voters: vec![1],
            ..Default::default()
        };
        let mut machine = Machine::open(&path, conf).unwrap();

        let base = machine.session_base().unwrap();
        let ddl = staged(
            &mut machine,
            &base,
            None,
            "CREATE TABLE accts (id INTEGER PRIMARY KEY, bal INTEGER)",
        )
        .encode()
        .unwrap();
        apply(&mut machine, Point { index: 1, term: 1 }, &ddl).unwrap();

        let table_id = machine.db.root_page("accts").unwrap();
        let key_map = KeyMap::Ordered {
            column: 1,
            ty: KeyType::Int4,
        };
        let span_v2 = Span::new(signed_to_pos(801), u64::MAX).unwrap();
        let epoch_v2 = TableRangeEpoch {
            version: 2,
            conf_version: 2,
        };
        let span_v3 = Span::new(signed_to_pos(801), signed_to_pos(1000)).unwrap();
        let epoch_v3 = TableRangeEpoch {
            version: 3,
            conf_version: 2,
        };
        let span_v4 = Span::new(signed_to_pos(801), signed_to_pos(900)).unwrap();
        let epoch_v4 = TableRangeEpoch {
            version: 4,
            conf_version: 2,
        };
        let epoch_v5 = TableRangeEpoch {
            version: 5,
            conf_version: 2,
        };

        // Install initial range fence [801..=MAX] at epoch (2, 2).
        let mut idx = 2u64;
        let base = machine.session_base().unwrap();
        let f_v2 = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id,
                span: Some(span_v2),
                epoch: epoch_v2,
                key_map: Some(key_map.clone()),
            }],
        )
        .encode()
        .unwrap();
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &f_v2,
        )
        .unwrap();
        idx += 1;

        let stage_intent = |m: &mut Machine,
                            txn: PgIntentTxnId,
                            sql: &str,
                            span: Span,
                            epoch: TableRangeEpoch|
         -> Prepared {
            let b = m.session_base().unwrap();
            let mut p = staged(m, &b, None, sql).with_route_fences(vec![RouteFence {
                table_id,
                span,
                epoch,
            }]);
            p.pg_intent = Some(Box::new(PgIntentOp::Stage {
                txn,
                anchor_group: 2,
                priority: PgIntentPriority { begin_hlc: 1, txn },
                commit_ts: 100,
                staging_participants: None,
                validate_reads: false,
                snapshot_index: 0,
            }));
            p
        };

        // 1. Stage txn1 on surviving key 850 at epoch (2, 2), then bump fence to ([801..=1000], (3, 2)).
        let txn1 = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 1,
        };
        let s1 = stage_intent(
            &mut machine,
            txn1,
            "INSERT INTO accts VALUES (850, 10)",
            span_v2,
            epoch_v2,
        );
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &s1.encode().unwrap(),
        )
        .unwrap();
        idx += 1;

        let base = machine.session_base().unwrap();
        let f_v3 = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id,
                span: Some(span_v3),
                epoch: epoch_v3,
                key_map: Some(key_map.clone()),
            }],
        )
        .encode()
        .unwrap();
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &f_v3,
        )
        .unwrap();
        idx += 1;

        // Commit txn1 after epoch moved (2, 2) -> (3, 2): MUST succeed because 850 is still owned.
        let base = machine.session_base().unwrap();
        let c1 = Prepared::pg_intent_control(
            base.point(),
            PgIntentOp::Commit {
                txn: txn1,
                commit_ts: 100,
                finalize_anchor: false,
            },
        );
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &c1.encode().unwrap(),
        )
        .expect("committed intent on surviving span must materialize after epoch bump");
        idx += 1;
        assert!(!machine.published.has_active_pg_intents());

        // 2. Stage txn2 on key 950 at epoch (3, 2), then apply SetSubSpanFence([901..=1000]).
        let txn2 = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 2,
        };
        let s2 = stage_intent(
            &mut machine,
            txn2,
            "INSERT INTO accts VALUES (950, 20)",
            span_v3,
            epoch_v3,
        );
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &s2.encode().unwrap(),
        )
        .unwrap();
        idx += 1;

        let sub_fence = Span::new(signed_to_pos(901), signed_to_pos(1000)).unwrap();
        let base = machine.session_base().unwrap();
        let sf = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetSubSpanFence {
                table_id,
                fenced_span: Some(sub_fence),
                key_map: Some(key_map.clone()),
            }],
        )
        .encode()
        .unwrap();
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &sf,
        )
        .unwrap();
        idx += 1;

        // A NEW Stage inside the fenced sub-span MUST still be rejected with StaleRange.
        let txn_blocked = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 99,
        };
        let s_blocked = stage_intent(
            &mut machine,
            txn_blocked,
            "INSERT INTO accts VALUES (960, 99)",
            span_v3,
            epoch_v3,
        );
        let err_blocked = apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &s_blocked.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_blocked));
        idx += 1;

        // Pre-fence staged txn2 MUST drain cleanly via Commit before final tail sync.
        let base = machine.session_base().unwrap();
        let c2 = Prepared::pg_intent_control(
            base.point(),
            PgIntentOp::Commit {
                txn: txn2,
                commit_ts: 200,
                finalize_anchor: false,
            },
        );
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &c2.encode().unwrap(),
        )
        .expect("pre-fence staged intent must commit cleanly during SetSubSpanFence drain");
        idx += 1;
        assert!(!machine.published.has_active_pg_intents());

        // Clear sub-span fence, stage txn3 on 980, then shrink owned span to [801..=900].
        let base = machine.session_base().unwrap();
        let unf = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetSubSpanFence {
                table_id,
                fenced_span: None,
                key_map: None,
            }],
        )
        .encode()
        .unwrap();
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &unf,
        )
        .unwrap();
        idx += 1;

        let txn3 = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 3,
        };
        let s3 = stage_intent(
            &mut machine,
            txn3,
            "INSERT INTO accts VALUES (980, 30)",
            span_v3,
            epoch_v3,
        );
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &s3.encode().unwrap(),
        )
        .unwrap();
        idx += 1;

        let base = machine.session_base().unwrap();
        let f_v4 = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id,
                span: Some(span_v4),
                epoch: epoch_v4,
                key_map: Some(key_map.clone()),
            }],
        )
        .encode()
        .unwrap();
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &f_v4,
        )
        .unwrap();
        idx += 1;

        // 3. Commit txn3 on key 980 outside [801..=900]: MUST fail closed with StaleRange.
        let base = machine.session_base().unwrap();
        let c3 = Prepared::pg_intent_control(
            base.point(),
            PgIntentOp::Commit {
                txn: txn3,
                commit_ts: 300,
                finalize_anchor: false,
            },
        );
        let err_oos = apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &c3.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_oos));
        idx += 1;

        // 4. Stage txn4 on 820, then release span (`None`, Move/Merge) -> Commit MUST fail closed.
        let txn4 = PgIntentTxnId {
            coordinator: 1,
            epoch: 1,
            seq: 4,
        };
        let s4 = stage_intent(
            &mut machine,
            txn4,
            "INSERT INTO accts VALUES (820, 40)",
            span_v4,
            epoch_v4,
        );
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &s4.encode().unwrap(),
        )
        .unwrap();
        idx += 1;

        let base = machine.session_base().unwrap();
        let f_v5 = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetRangeFence {
                table_id,
                span: None,
                epoch: epoch_v5,
                key_map: Some(key_map),
            }],
        )
        .encode()
        .unwrap();
        apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &f_v5,
        )
        .unwrap();
        idx += 1;

        let base = machine.session_base().unwrap();
        let c4 = Prepared::pg_intent_control(
            base.point(),
            PgIntentOp::Commit {
                txn: txn4,
                commit_ts: 400,
                finalize_anchor: false,
            },
        );
        let err_rel = apply(
            &mut machine,
            Point {
                index: idx,
                term: 1,
            },
            &c4.encode().unwrap(),
        )
        .unwrap_err();
        assert!(is_stale_range_refusal(&err_rel));

        // Verify exact visible rows: ONLY (850, 10) and (950, 20) materialized.
        let mut rows = Vec::new();
        machine
            .db
            .query("SELECT id, bal FROM accts ORDER BY id", [], |r| {
                rows.push((r.get::<i64>(0)?, r.get::<i64>(1)?));
                Ok(true)
            })
            .unwrap();
        assert_eq!(rows, vec![(850, 10), (950, 20)]);
    }

    #[test]
    fn w49_8b_b6_done_evictions_preserve_interleaved_and_epoch_bump_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b6_done.db");
        let conf = ConfState {
            voters: vec![1],
            ..Default::default()
        };
        let mut machine = Machine::open(&path, conf.clone()).unwrap();
        let cap = u64::try_from(pg_intent_done_cap()).unwrap();
        let mut idx = 1u64;

        // Counterexample 1: coordinator 11 resolves (1,1)=Committed, (1,2)=Aborted, (1,3)=Committed
        // followed by > cap additional commits. Neither (1,2) nor (1,3) may lose its outcome!
        let resolve = |m: &mut Machine, idx: &mut u64, txn: PgIntentTxnId, commit: bool| {
            let base = m.session_base().unwrap();
            let op = if commit {
                PgIntentOp::Commit {
                    txn,
                    commit_ts: idx.saturating_mul(10),
                    finalize_anchor: false,
                }
            } else {
                PgIntentOp::Prevent { txn }
            };
            let prep = Prepared::pg_intent_control(base.point(), op);
            apply(
                m,
                Point {
                    index: *idx,
                    term: 1,
                },
                &prep.encode().unwrap(),
            )
            .unwrap();
            *idx = idx.saturating_add(1);
        };

        let t11 = PgIntentTxnId {
            coordinator: 11,
            epoch: 1,
            seq: 1,
        };
        let t12 = PgIntentTxnId {
            coordinator: 11,
            epoch: 1,
            seq: 2,
        };
        let t13 = PgIntentTxnId {
            coordinator: 11,
            epoch: 1,
            seq: 3,
        };
        resolve(&mut machine, &mut idx, t11, true);
        resolve(&mut machine, &mut idx, t12, false);
        resolve(&mut machine, &mut idx, t13, true);
        for seq in 4..=cap.saturating_add(10) {
            resolve(
                &mut machine,
                &mut idx,
                PgIntentTxnId {
                    coordinator: 11,
                    epoch: 1,
                    seq,
                },
                true,
            );
        }
        assert_eq!(
            machine.published.pg_intent_participant_state(t11),
            PgIntentParticipantState::Done(PgIntentOutcome::Committed)
        );
        assert_eq!(
            machine.published.pg_intent_participant_state(t12),
            PgIntentParticipantState::Done(PgIntentOutcome::Aborted)
        );
        assert_eq!(
            machine.published.pg_intent_participant_state(t13),
            PgIntentParticipantState::Done(PgIntentOutcome::Committed)
        );

        // Counterexample 2: coordinator 22 commits (1,1), then epoch 2 starts with (2,1)=Aborted
        // and > cap aborts so (2,1) evicts into aborted_floor. (1,1) MUST stay Committed!
        let c11 = PgIntentTxnId {
            coordinator: 22,
            epoch: 1,
            seq: 1,
        };
        let a21 = PgIntentTxnId {
            coordinator: 22,
            epoch: 2,
            seq: 1,
        };
        resolve(&mut machine, &mut idx, c11, true);
        resolve(&mut machine, &mut idx, a21, false);
        for seq in 2..=cap.saturating_add(10) {
            resolve(
                &mut machine,
                &mut idx,
                PgIntentTxnId {
                    coordinator: 22,
                    epoch: 2,
                    seq,
                },
                false,
            );
        }
        assert_eq!(
            machine.published.pg_intent_participant_state(c11),
            PgIntentParticipantState::Done(PgIntentOutcome::Committed),
            "epoch-2 aborted_floor must NEVER flip epoch-1 (1,1) from Committed to Aborted"
        );
        assert_eq!(
            machine.published.pg_intent_participant_state(a21),
            PgIntentParticipantState::Done(PgIntentOutcome::Aborted)
        );
    }

    #[test]
    fn w49_8b_b4_local_drain_fence_rejects_late_keymap_local_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b4_local_drain.db");
        let conf = ConfState {
            voters: vec![1],
            ..Default::default()
        };
        let mut machine = Machine::open(&path, conf).unwrap();
        let base = machine.session_base().unwrap();
        let create = staged(&mut machine, &base, None, "CREATE TABLE hist (v INT)");
        apply(
            &mut machine,
            Point { index: 1, term: 1 },
            &create.encode().unwrap(),
        )
        .unwrap();

        let base = machine.session_base().unwrap();
        let ins1 = staged(&mut machine, &base, None, "INSERT INTO hist VALUES (1)");
        apply(
            &mut machine,
            Point { index: 2, term: 1 },
            &ins1.encode().unwrap(),
        )
        .unwrap();

        let base = machine.session_base().unwrap();
        let fence = Prepared::set_range_fence(
            base.point(),
            vec![RangeFenceOp::SetSubSpanFence {
                table_id: 0,
                fenced_span: Some(Span::ALL),
                key_map: Some(KeyMap::Local),
            }],
        );
        apply(
            &mut machine,
            Point { index: 3, term: 1 },
            &fence.encode().unwrap(),
        )
        .unwrap();

        let base = machine.session_base().unwrap();
        let late_ins = staged(&mut machine, &base, None, "INSERT INTO hist VALUES (2)");
        let err = apply(
            &mut machine,
            Point { index: 4, term: 1 },
            &late_ins.encode().unwrap(),
        )
        .unwrap_err();
        assert!(
            is_stale_range_refusal(&err),
            "late KeyMap::Local write on draining group must be rejected with stale_range: {err:?}"
        );
    }
}
