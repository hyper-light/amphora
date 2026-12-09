//! Tear-free chunked online base export for `Versioned` storage
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; `AC-T1.12.4`, `AC-MB.1.2`).
//!
//! Streams `Storage::export_consistent_base` (`amphora.snapshot.v2\0`) directly into SHA-256-sealed
//! objects in [`amphora_api::blobs::Blobs`] bounded by [`crate::memory::Budget`] (`Use::Chunks`),
//! acquiring a generation-bound [`RedoFloorPin`] before releasing any predecessor pin and writing
//! the base [`Manifest`] only after every chunk is durably stored (`safe-to-rerun`).

use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use amphora_api::blobs::{BlobRefusal, Blobs};
use amphora_engine::storage::versioned::redo::RedoFloorPin;
use amphora_engine::storage::versioned::switch::{DurableFence, Storage};
use sha2::{Digest as _, Sha256};

use super::super::plan::Unrestorable;
use super::format::{
    ARCHIVE_FORMAT, DialectKind, HeaderMetaRecord, Manifest, SUM_BYTES, SUM_BYTES_U64, copy_charge,
    encode, sealed,
};
use super::plan::{BaseKey, chunk_key};
use super::{ArchiveMode, dialect_from_header};
use crate::memory::{Budget as Memory, Use};

/// Typed retryable error returned when `Storage::install_snapshot` moves `storage_gen()` while an
/// online base export is in progress, ensuring an unsynced or unpinned stale base manifest is never
/// published (`safe-to-rerun`, `fail-safely`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "storage generation changed during base export (exported gen {exported_gen}, active gen {active_gen})"
)]
pub(super) struct GenerationSwapped {
    pub exported_gen: u64,
    pub active_gen: u64,
}

/// Parameters for one chunked online base export.
pub(super) struct BaseExportArgs<'a> {
    pub prefix: &'a str,
    pub base_id: u64,
    pub mode: ArchiveMode,
    pub dialect_override: Option<DialectKind>,
    pub memory_cap: usize,
    pub memory: &'a Arc<Memory>,
    pub blobs: &'a dyn Blobs,
    pub until: Instant,
}

/// Completed online base export with its durable manifest and generation-bound redo pin.
pub(super) struct ExportedBase {
    pub manifest: Manifest,
    /// Pin protecting redo records with `ts > manifest.snap_ts` on `manifest.gen_id`.
    pub redo_pin: RedoFloorPin,
}

/// Writes `key` with `bytes`; if the object already exists (retried create after lost reply),
/// compares it in ranged parts of `part` bytes without reading it whole (`safe-to-rerun`).
pub(super) fn create_idempotent(
    blobs: &dyn Blobs,
    key: &str,
    bytes: &[u8],
    part: usize,
    until: Instant,
) -> anyhow::Result<()> {
    match blobs.create(key, bytes, until) {
        Ok(()) => Ok(()),
        Err(BlobRefusal::Exists(_)) => {
            if same_ranged(blobs, key, bytes, part, until)? {
                Ok(())
            } else {
                anyhow::bail!("versioned archive object {key} exists and differs")
            }
        }
        Err(e) => Err(e.into()),
    }
}

pub(super) fn same_ranged(
    blobs: &dyn Blobs,
    key: &str,
    bytes: &[u8],
    part: usize,
    until: Instant,
) -> anyhow::Result<bool> {
    let mut at = 0u64;
    let step = part.max(1);
    for want in bytes.chunks(step) {
        if blobs.get_range(key, at, want.len(), until)? != want {
            return Ok(false);
        }
        at = at.saturating_add(u64::try_from(want.len())?);
    }
    Ok(blobs.get_range(key, at, 1, until)?.is_empty())
}

/// Streaming `std::io::Write` sink that splits a logical v2 snapshot stream into bounded,
/// SHA-256-sealed chunk objects in `Blobs` with `O(chunk_bytes)` peak memory.
struct ChunkedBlobWriter<'a> {
    prefix: &'a str,
    base_id: u64,
    chunk_bytes: usize,
    blobs: &'a dyn Blobs,
    until: Instant,
    buf: Vec<u8>,
    chunk_index: u64,
    total_bytes: u64,
    chunk_sizes: Vec<u64>,
    chunk_digests: Vec<[u8; SUM_BYTES]>,
    error: Option<anyhow::Error>,
}

struct WrittenChunks {
    chunks: u64,
    total_bytes: u64,
    chunk_sizes: Vec<u64>,
    chunk_digests: Vec<[u8; SUM_BYTES]>,
}

impl<'a> ChunkedBlobWriter<'a> {
    fn new(
        prefix: &'a str,
        base_id: u64,
        chunk_bytes: usize,
        blobs: &'a dyn Blobs,
        until: Instant,
    ) -> Self {
        Self {
            prefix,
            base_id,
            chunk_bytes,
            blobs,
            until,
            buf: Vec::with_capacity(chunk_bytes),
            chunk_index: 0,
            total_bytes: 0,
            chunk_sizes: Vec::new(),
            chunk_digests: Vec::new(),
            error: None,
        }
    }

    fn flush_chunk(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let digest: [u8; SUM_BYTES] = Sha256::digest(&self.buf).into();
        let len_u64 = match u64::try_from(self.buf.len()) {
            Ok(n) => n,
            Err(e) => {
                self.error = Some(e.into());
                return Err(std::io::Error::other("chunk length overflows u64"));
            }
        };
        let sealed_bytes = match sealed(&self.buf) {
            Ok(b) => b,
            Err(e) => {
                self.error = Some(e);
                return Err(std::io::Error::other("chunk seal failed"));
            }
        };
        let key = chunk_key(self.prefix, self.base_id, self.chunk_index);
        if let Err(e) = create_idempotent(
            self.blobs,
            &key,
            &sealed_bytes,
            self.chunk_bytes,
            self.until,
        ) {
            self.error = Some(e);
            return Err(std::io::Error::other("chunk create failed"));
        }
        self.chunk_sizes.push(len_u64);
        self.chunk_digests.push(digest);
        self.total_bytes = self.total_bytes.saturating_add(len_u64);
        self.chunk_index = self.chunk_index.saturating_add(1);
        self.buf.clear();
        Ok(())
    }

    fn finish(mut self) -> anyhow::Result<WrittenChunks> {
        if let Some(err) = self.error.take() {
            return Err(err);
        }
        if let Err(io_err) = self.flush_chunk() {
            if let Some(err) = self.error.take() {
                return Err(err);
            }
            return Err(io_err.into());
        }
        Ok(WrittenChunks {
            chunks: self.chunk_index,
            total_bytes: self.total_bytes,
            chunk_sizes: self.chunk_sizes,
            chunk_digests: self.chunk_digests,
        })
    }
}

impl Write for ChunkedBlobWriter<'_> {
    fn write(&mut self, mut src: &[u8]) -> std::io::Result<usize> {
        let total = src.len();
        while !src.is_empty() {
            let space = self.chunk_bytes.saturating_sub(self.buf.len());
            let take = space.min(src.len());
            let (head, rest) = src.split_at_checked(take).unwrap_or((src, &[]));
            self.buf.extend_from_slice(head);
            src = rest;
            if self.buf.len() >= self.chunk_bytes {
                self.flush_chunk()?;
            }
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Computes the largest plain chunk payload bounded by the process memory budget (`Use::Chunks`),
/// the blob store's `object_max()`, and the caller's `memory_cap` (`no-picked-constants`).
pub(super) fn base_chunk_bytes(
    memory: &Arc<Memory>,
    blobs: &dyn Blobs,
    memory_cap: usize,
) -> anyhow::Result<u64> {
    let stream_room = memory.stream_room(Use::Chunks)?;
    let from_budget = stream_room
        .saturating_sub(SUM_BYTES_U64)
        .checked_div(2)
        .unwrap_or(0);
    let from_store = u64::try_from(blobs.object_max())?.saturating_sub(SUM_BYTES_U64);
    let from_cap = u64::try_from(memory_cap)?;
    Ok(from_budget.min(from_store).min(from_cap))
}

/// Exports a 100% tear-free online base snapshot of `storage` into `args.blobs`.
pub(super) fn export_base_to_blobs(
    storage: &Storage,
    args: BaseExportArgs<'_>,
) -> anyhow::Result<ExportedBase> {
    let stream = args.memory.stream(Use::Chunks);
    let chunk_bytes_u64 = base_chunk_bytes(args.memory, args.blobs, args.memory_cap)?;
    if chunk_bytes_u64 == 0 {
        return Err(Unrestorable::PastRoom { base: args.base_id }.into());
    }
    let chunk_bytes = usize::try_from(chunk_bytes_u64)?;
    let held = args
        .memory
        .take(Use::Chunks, copy_charge(chunk_bytes_u64))
        .map_err(|_| anyhow::Error::from(Unrestorable::PastRoom { base: args.base_id }))?;

    // Pin redo floor BEFORE inspecting the durable checkpoint so no concurrent `amphora-vckpt`
    // checkpoint can truncate commits `> ckpt_ts` needed to resolve exact committed
    // `snap_commit_sec` or follow `snap_ts` on `gen_id`.
    let gen_id = storage.storage_gen();
    let Some(pre_pin) = storage.pin_redo_floor_on_gen(gen_id, 1) else {
        return Err(GenerationSwapped {
            exported_gen: gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    };
    let latest_before = storage.latest_published();
    if storage.durable_published() < latest_before {
        storage
            .wait_durable_fence(DurableFence::new(gen_id, latest_before))
            .map_err(|e| anyhow::anyhow!("syncing source storage before base export: {e}"))?;
        if storage.storage_gen() != gen_id {
            return Err(GenerationSwapped {
                exported_gen: gen_id,
                active_gen: storage.storage_gen(),
            }
            .into());
        }
    }
    let Some(ckpt_info) = storage
        .durable_checkpoint_info_on_gen(gen_id)
        .map_err(|e| anyhow::anyhow!("reading durable checkpoint metadata for base export: {e}"))?
    else {
        return Err(GenerationSwapped {
            exported_gen: gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    };
    let ckpt_ts = ckpt_info.checkpoint_ts;
    let ckpt_commit_sec = ckpt_info.commit_sec;

    let mut writer = ChunkedBlobWriter::new(
        args.prefix,
        args.base_id,
        chunk_bytes,
        args.blobs,
        args.until,
    );
    let export_res = storage.export_consistent_base(&mut writer);
    let export = match export_res {
        Ok(export) => export,
        Err(engine_err) => {
            if let Some(err) = writer.error.take() {
                return Err(err);
            }
            return Err(anyhow::anyhow!(
                "versioned base export failed: {engine_err}"
            ));
        }
    };
    if pre_pin.gen_id() != export.gen_id {
        return Err(GenerationSwapped {
            exported_gen: export.gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    }
    let WrittenChunks {
        chunks,
        total_bytes,
        chunk_sizes,
        chunk_digests,
    } = writer.finish()?;

    // Release chunk buffer charge promptly before sync/manifest steps.
    drop(held);
    drop(stream);

    // Never publish a base holding unflushed writes or from a superseded generation
    // (`docs/design/backup.md`: "Only durable frames are shipped").
    if storage.storage_gen() != export.gen_id {
        return Err(GenerationSwapped {
            exported_gen: export.gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    }
    if storage.durable_published() < export.snap_ts {
        storage
            .wait_durable_fence(DurableFence::new(export.gen_id, export.snap_ts))
            .map_err(|e| anyhow::anyhow!("syncing source storage for base export: {e}"))?;
    }
    if storage.storage_gen() != export.gen_id {
        return Err(GenerationSwapped {
            exported_gen: export.gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    }

    // Acquire generation-bound redo floor pin BEFORE releasing `pre_pin` (hand-over-hand transfer).
    let Some(redo_pin) =
        storage.pin_redo_floor_on_gen(export.gen_id, export.snap_ts.saturating_add(1))
    else {
        return Err(GenerationSwapped {
            exported_gen: export.gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    };

    let snap_commit_sec = resolve_snap_commit_sec(
        storage,
        args.mode,
        export.gen_id,
        export.snap_ts,
        ckpt_ts,
        ckpt_commit_sec,
    )?;
    drop(pre_pin);

    let dialect = args
        .dialect_override
        .unwrap_or_else(|| dialect_from_header(&export.header));
    let manifest = Manifest {
        format: ARCHIVE_FORMAT,
        id: args.base_id,
        mode: args.mode,
        dialect,
        gen_id: export.gen_id,
        snap_ts: export.snap_ts,
        snap_commit_sec,
        snap_raft_index: export.snap_raft_index,
        through_sec: 0,
        header: HeaderMetaRecord::from(export.header),
        total_bytes,
        chunk_bytes: chunk_bytes_u64,
        chunks,
        chunk_sizes,
        chunk_digests,
        total_trees: export.summary.total_trees,
        total_rows: export.summary.total_rows,
    };

    let manifest_key = BaseKey {
        gen_id: manifest.gen_id,
        snap_ts: manifest.snap_ts,
        id: manifest.id,
    }
    .key(args.prefix);
    let encoded_manifest = encode(&manifest)?;
    let manifest_len_u64 = u64::try_from(encoded_manifest.len())?;
    let _manifest_held = args
        .memory
        .take(Use::Chunks, manifest_len_u64)
        .map_err(|_| anyhow::Error::from(Unrestorable::PastRoom { base: args.base_id }))?;
    create_idempotent(
        args.blobs,
        &manifest_key,
        &encoded_manifest,
        encoded_manifest.len(),
        args.until,
    )?;

    Ok(ExportedBase { manifest, redo_pin })
}

/// Resolves the exact highest committed standalone causal `commit_sec` folded into `snap_ts`,
/// strictly excluding uncommitted `observe_causal_sec` raises.
fn resolve_snap_commit_sec(
    storage: &Storage,
    mode: ArchiveMode,
    gen_id: u64,
    snap_ts: u64,
    ckpt_ts: u64,
    ckpt_commit_sec: Option<u64>,
) -> anyhow::Result<Option<u64>> {
    if mode != ArchiveMode::Standalone || snap_ts == 0 {
        return Ok(None);
    }
    if storage.storage_gen() != gen_id {
        return Err(GenerationSwapped {
            exported_gen: gen_id,
            active_gen: storage.storage_gen(),
        }
        .into());
    }
    let mut best = ckpt_commit_sec;
    if snap_ts > ckpt_ts {
        let records = storage
            .read_committed_redo_records(ckpt_ts, Some(snap_ts))
            .map_err(|e| {
                anyhow::anyhow!(
                    "reading committed redo records ({ckpt_ts}..={snap_ts}) for base snap_commit_sec: {e}"
                )
            })?;
        if storage.storage_gen() != gen_id {
            return Err(GenerationSwapped {
                exported_gen: gen_id,
                active_gen: storage.storage_gen(),
            }
            .into());
        }
        for entry in records {
            if let Some(sec) = entry.meta.commit_sec {
                best = Some(best.map_or(sec, |b| b.max(sec)));
            }
        }
    }
    Ok(best)
}
