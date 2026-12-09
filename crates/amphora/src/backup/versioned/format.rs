//! Wire objects and streaming SHA-256 framing for `Versioned` backup archives (`CLAUDE.md` §2–§3).
//!
//! Every object stored in [`amphora_api::blobs::Blobs`] is `SHA-256(body) || body`, matching
//! [`super::super::object`] so any single-bit tamper or truncation is refused fail-closed before
//! database mutation.

use amphora_engine::storage::versioned::txn_arena::HeaderMetadata;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::super::plan::Link;
use super::{ArchiveMode, PitrClose};

/// Wire format version for `Versioned` v2 backup objects (format value, raised on layout change).
pub const ARCHIVE_FORMAT: u8 = 2;

/// SHA-256 digest width in bytes (FIPS 180-4).
pub const SUM_BYTES: usize = 32;

/// `SUM_BYTES` as `u64` for checked byte-budget arithmetic.
pub(super) const SUM_BYTES_U64: u64 = 32;

/// Maximum encoded length of a `usize`/`u64` varint in postcard wire format.
const POSTCARD_VARINT_MAX: usize = 10;

/// S3 `ListObjectsV2` `MaxKeys` page ceiling (matches [`super::super::ship::LIST_PAGE`]).
pub const LIST_PAGE: usize = 1000;

/// SQL dialect preserved across `Versioned` backup and restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DialectKind {
    Sqlite,
    Postgres,
}

/// Serializable mirror of [`HeaderMetadata`] carrying all 12 SQLite/PostgreSQL header cookies,
/// including monotonic `pg_next_oid`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderMetaRecord {
    pub schema_cookie: u32,
    pub user_version: i32,
    pub application_id: i32,
    pub pg_next_oid: u32,
    pub database_format: u32,
    pub default_page_cache_size: i32,
    pub largest_root_page_number: u32,
    pub text_encoding: u32,
    pub incremental_vacuum: u32,
    pub version_valid_for: u32,
    pub free_page_count: u32,
    pub page_size: u32,
}

impl From<HeaderMetadata> for HeaderMetaRecord {
    fn from(h: HeaderMetadata) -> Self {
        Self {
            schema_cookie: h.schema_cookie,
            user_version: h.user_version,
            application_id: h.application_id,
            pg_next_oid: h.pg_next_oid,
            database_format: h.database_format,
            default_page_cache_size: h.default_page_cache_size,
            largest_root_page_number: h.largest_root_page_number,
            text_encoding: h.text_encoding,
            incremental_vacuum: h.incremental_vacuum,
            version_valid_for: h.version_valid_for,
            free_page_count: h.free_page_count,
            page_size: h.page_size,
        }
    }
}

impl From<HeaderMetaRecord> for HeaderMetadata {
    fn from(r: HeaderMetaRecord) -> Self {
        Self {
            schema_cookie: r.schema_cookie,
            user_version: r.user_version,
            application_id: r.application_id,
            pg_next_oid: r.pg_next_oid,
            database_format: r.database_format,
            default_page_cache_size: r.default_page_cache_size,
            largest_root_page_number: r.largest_root_page_number,
            text_encoding: r.text_encoding,
            incremental_vacuum: r.incremental_vacuum,
            version_valid_for: r.version_valid_for,
            free_page_count: r.free_page_count,
            page_size: r.page_size,
        }
    }
}

/// Base backup manifest written ONLY after every chunk of the `amphora.snapshot.v2\0` logical
/// stream is durably stored in `Blobs` (`safe-to-rerun`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: u8,
    pub id: u64,
    pub mode: ArchiveMode,
    pub dialect: DialectKind,
    pub gen_id: u64,
    pub snap_ts: u64,
    /// Highest standalone causal `commit_sec` folded into `snap_ts`, if any.
    pub snap_commit_sec: Option<u64>,
    /// Deterministic Raft index at `snap_ts` for replicated databases, if any.
    pub snap_raft_index: Option<u64>,
    /// Standalone whole-through second recorded when this base was published (`0` for replicated).
    pub through_sec: u64,
    pub header: HeaderMetaRecord,
    pub total_bytes: u64,
    pub chunk_bytes: u64,
    pub chunks: u64,
    /// Per-chunk plain byte sizes and SHA-256 digests (`len == chunks`).
    pub chunk_sizes: Vec<u64>,
    pub chunk_digests: Vec<[u8; SUM_BYTES]>,
    pub total_trees: u64,
    pub total_rows: u64,
}

impl Manifest {
    /// Validates internal structural invariants at the untrusted blob boundary.
    pub fn validate(&self, key: &str) -> Result<(), super::super::plan::Unrestorable> {
        let bad = |why: String| super::super::plan::Unrestorable::Malformed {
            key: key.to_owned(),
            why,
        };
        if self.format != ARCHIVE_FORMAT {
            return Err(bad(format!("unknown base manifest format {}", self.format)));
        }
        let chunks_usize = usize::try_from(self.chunks)
            .map_err(|_| bad("chunk count exceeds platform usize".into()))?;
        if self.chunk_sizes.len() != chunks_usize || self.chunk_digests.len() != chunks_usize {
            return Err(bad(
                "manifest chunk metadata length disagrees with chunk count".into(),
            ));
        }
        if self.chunks == 0 || self.total_bytes == 0 || self.chunk_bytes == 0 {
            return Err(bad("manifest describes an empty snapshot stream".into()));
        }
        let mut sum = 0u64;
        for &sz in &self.chunk_sizes {
            if sz == 0 || sz > self.chunk_bytes {
                return Err(bad(format!(
                    "manifest chunk size {sz} outside 1..={}",
                    self.chunk_bytes
                )));
            }
            sum = sum
                .checked_add(sz)
                .ok_or_else(|| bad("manifest total byte sum overflows".into()))?;
        }
        if sum != self.total_bytes {
            return Err(bad(format!(
                "manifest chunk sizes sum to {sum}, expected {}",
                self.total_bytes
            )));
        }
        Ok(())
    }

    /// Largest plain chunk size in this base (used to bound ranged-get part size).
    #[must_use]
    pub fn max_chunk_bytes(&self) -> u64 {
        self.chunk_sizes
            .iter()
            .copied()
            .max()
            .unwrap_or(self.chunk_bytes)
    }
}

/// Sealed redo segment carrying native `MAGIC_V2` redo record bytes (`records` last so
/// [`RedoSegmentHead`] decodes before streaming the record payload in ranged parts).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedoSegment {
    pub format: u8,
    pub mode: ArchiveMode,
    pub gen_id: u64,
    pub first_ts: u64,
    pub last_ts: u64,
    pub min_commit_sec: Option<u64>,
    pub max_commit_sec: Option<u64>,
    pub min_raft_index: Option<u64>,
    pub max_raft_index: Option<u64>,
    pub through: u64,
    pub unknown_from: Option<u64>,
    pub link: Option<Link>,
    pub open_epoch: bool,
    pub record_count: u64,
    /// Concatenated `MAGIC_V2` redo records in strict ascending `ts` order.
    pub records: Vec<u8>,
}

/// Streaming prefix of [`RedoSegment`] matching postcard's wire layout (`records` becomes its
/// varint byte length `records_len`, followed immediately by the raw record bytes).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RedoSegmentHead {
    pub format: u8,
    pub mode: ArchiveMode,
    pub gen_id: u64,
    pub first_ts: u64,
    pub last_ts: u64,
    pub min_commit_sec: Option<u64>,
    pub max_commit_sec: Option<u64>,
    pub min_raft_index: Option<u64>,
    pub max_raft_index: Option<u64>,
    pub through: u64,
    pub unknown_from: Option<u64>,
    pub link: Option<Link>,
    pub open_epoch: bool,
    pub record_count: u64,
    pub records_len: u64,
}

/// Sealed quorum-committed replicated PITR close object stored under `{prefix}/v2/pitr/...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PitrCloseRecord {
    pub format: u8,
    pub gen_id: u64,
    pub close: PitrClose,
}

/// Sealed quiet/stopped archive watermark object stored under `{prefix}/v2/through/...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThroughRecord {
    pub format: u8,
    pub mode: ArchiveMode,
    pub gen_id: u64,
    pub last_ts: u64,
    /// Standalone whole-through second, or replicated shipped-through Raft index.
    pub through: u64,
}

/// Memory charged while exporting one base chunk (`plain + sealed`, held until `Blobs::create`).
#[must_use]
pub fn copy_charge(len: u64) -> u64 {
    len.saturating_mul(2).saturating_add(SUM_BYTES_U64)
}

/// Memory charged while shipping one redo segment (`encoded + sealed`, held until `Blobs::create`).
#[must_use]
pub fn ship_charge(sealed_len: u64) -> u64 {
    sealed_len.saturating_mul(2)
}

/// Total sealed bytes of a chunk of `plain_len` bytes (`SHA-256 || plain`).
#[must_use]
pub fn fetch_charge(plain_len: u64) -> u64 {
    plain_len.saturating_add(SUM_BYTES_U64)
}

/// Prefixes `body` with its 32-byte SHA-256 digest.
pub fn sealed(body: &[u8]) -> anyhow::Result<Vec<u8>> {
    let total = body
        .len()
        .checked_add(SUM_BYTES)
        .ok_or_else(|| anyhow::anyhow!("versioned backup object size overflows"))?;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&Sha256::digest(body));
    out.extend_from_slice(body);
    Ok(out)
}

/// Verifies `SHA-256(body) == sum` and returns `body`, refusing truncated or tampered objects.
pub fn opened<'a>(key: &str, object: &'a [u8]) -> anyhow::Result<&'a [u8]> {
    let (sum, body) = object
        .split_at_checked(SUM_BYTES)
        .ok_or_else(|| anyhow::anyhow!("versioned archive object {key} is shorter than its sum"))?;
    if Sha256::digest(body).as_slice() != sum {
        anyhow::bail!("versioned archive object {key} doesn't match its sum");
    }
    Ok(body)
}

/// Streaming SHA-256 verifier for ranged-get objects (`AC-MB.1.2`): consumes the leading 32-byte
/// digest across arbitrary part boundaries and hashes every subsequent body byte.
#[derive(Default)]
pub struct Opening {
    sum: [u8; SUM_BYTES],
    sum_len: usize,
    hasher: Sha256,
}

impl Opening {
    /// Feeds the next ranged-get slice in order and returns the body bytes contained in `part`.
    pub fn feed<'a>(&mut self, part: &'a [u8]) -> &'a [u8] {
        let need = SUM_BYTES.saturating_sub(self.sum_len).min(part.len());
        let (head, body) = part.split_at_checked(need).unwrap_or((&[], part));
        let end = self.sum_len.saturating_add(head.len());
        if let Some(dst) = self.sum.get_mut(self.sum_len..end) {
            dst.copy_from_slice(head);
            self.sum_len = end;
        }
        self.hasher.update(body);
        body
    }

    /// Finalizes verification, returning the verified 32-byte digest or refusing tamper/truncation.
    pub fn finish(self, key: &str) -> anyhow::Result<[u8; SUM_BYTES]> {
        if self.sum_len < SUM_BYTES {
            anyhow::bail!("versioned archive object {key} is shorter than its sum");
        }
        let actual: [u8; SUM_BYTES] = self.hasher.finalize().into();
        if actual != self.sum {
            anyhow::bail!("versioned archive object {key} doesn't match its sum");
        }
        Ok(actual)
    }
}

/// Serializes `value` with postcard and seals it with SHA-256.
pub fn encode<T: Serialize>(value: &T) -> anyhow::Result<Vec<u8>> {
    sealed(&postcard::to_allocvec(value)?)
}

/// Verifies and decodes a sealed [`Manifest`].
pub fn decode_manifest(key: &str, bytes: &[u8]) -> anyhow::Result<Manifest> {
    let body = opened(key, bytes)?;
    let manifest: Manifest =
        postcard::from_bytes(body).map_err(|e| super::super::plan::Unrestorable::Malformed {
            key: key.to_owned(),
            why: format!("manifest decode failed: {e}"),
        })?;
    manifest.validate(key)?;
    Ok(manifest)
}

/// Verifies and decodes a sealed [`PitrCloseRecord`].
pub fn decode_pitr_close(key: &str, bytes: &[u8]) -> anyhow::Result<PitrCloseRecord> {
    let body = opened(key, bytes)?;
    let rec: PitrCloseRecord =
        postcard::from_bytes(body).map_err(|e| super::super::plan::Unrestorable::Malformed {
            key: key.to_owned(),
            why: format!("pitr close decode failed: {e}"),
        })?;
    if rec.format != ARCHIVE_FORMAT {
        return Err(super::super::plan::Unrestorable::Malformed {
            key: key.to_owned(),
            why: format!("unknown pitr close format {}", rec.format),
        }
        .into());
    }
    Ok(rec)
}

/// Verifies and decodes a sealed [`ThroughRecord`].
pub fn decode_through(key: &str, bytes: &[u8]) -> anyhow::Result<ThroughRecord> {
    let body = opened(key, bytes)?;
    let rec: ThroughRecord =
        postcard::from_bytes(body).map_err(|e| super::super::plan::Unrestorable::Malformed {
            key: key.to_owned(),
            why: format!("through mark decode failed: {e}"),
        })?;
    if rec.format != ARCHIVE_FORMAT {
        return Err(super::super::plan::Unrestorable::Malformed {
            key: key.to_owned(),
            why: format!("unknown through mark format {}", rec.format),
        }
        .into());
    }
    Ok(rec)
}

/// Maximum sealed framing bytes a [`RedoSegment`] consumes beyond its raw `records` payload.
pub fn segment_overhead(sample: &RedoSegment) -> anyhow::Result<usize> {
    let empty = RedoSegment {
        records: Vec::new(),
        ..sample.clone()
    };
    encode(&empty)?
        .len()
        .checked_add(POSTCARD_VARINT_MAX)
        .ok_or_else(|| anyhow::anyhow!("versioned redo segment overhead overflows"))
}
