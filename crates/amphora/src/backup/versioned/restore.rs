//! Crash-safe, memory-budgeted, paced exact-cut PITR restorer and retention expirer for
//! `Versioned` storage (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; `AC-T1.12.1`, `AC-T1.12.4`,
//! `AC-MB.1.2`, `T-T1.12.C8`, `safe-to-rerun`).
//!
//! Restores strictly into `<target>.restoring-versioned`, streaming base snapshot chunks in
//! ranged gets bounded by [`crate::memory::Budget`] (`Use::Chunks`) directly into
//! [`SnapshotReader::install_to_disk_with_order_and_meta`], streaming shipped redo records onto
//! `File::Redo` with a closing [`Op::EpochSeal`], running engine-native seal-aware cut recovery via
//! [`Storage::open_recovering_through`] with [`RecoveryPaceHook`], and atomically finalizing to
//! `<target>-versioned` with `sync_dir` only after complete verification.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Instant;

use amphora_api::blobs::Blobs;
use amphora_engine::CheckpointMode;
use amphora_engine::storage::versioned::disk::{Disk as _, File, Files};
use amphora_engine::storage::versioned::durable::{RecoveryPaceHook, SnapshotReader};
use amphora_engine::storage::versioned::redo::{
    self, CommitMeta, EpochMembers, HEAD_V2, Op, RecoveryCut, Tally,
};
use amphora_engine::storage::versioned::switch::{Storage, decode_order};
use amphora_engine::storage::versioned::txn_arena::HeaderMetadata;

use super::super::drill::{Pace, Unpaced};
use super::super::folder::sync_dir;
use super::super::plan::Unrestorable;
use super::super::restore::Restored;
use super::format::{
    ARCHIVE_FORMAT, DialectKind, Manifest, Opening, RedoSegmentHead, decode_manifest,
    decode_pitr_close, decode_through, fetch_charge,
};
use super::plan::{
    self, BaseKey, BaseSummary, PitrCloseKey, RedoSegmentKey, ThroughKey, chunk_id, chunk_key,
    cover,
};
use super::ship::list_all;
use super::{
    ArchiveMode, PitrClose, restoring_base_of, restoring_versioned_dir_of, versioned_dir_of,
};
use crate::memory::{Budget as Memory, Charge, Use};

/// Result of a completed exact-cut `Versioned` restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedRestored {
    /// Restored `(gen_id, cut_marker)` where `cut_marker` is `restored_ts` (or `up_to_index`).
    pub cut: (u64, u64),
    pub base: u64,
    pub bytes: u64,
    pub log_bytes: u64,
    pub mode: ArchiveMode,
    pub dialect: DialectKind,
    pub restored_ts: u64,
    pub restored_commit_sec: u64,
    pub restored_raft_index: Option<u64>,
    pub header: HeaderMetadata,
}

impl VersionedRestored {
    /// Converts into the legacy-compatible [`Restored`] summary used by [`super::super::Check`].
    #[must_use]
    pub const fn into_restored(&self) -> Restored {
        Restored {
            cut: self.cut,
            base: self.base,
            bytes: self.bytes,
            log_bytes: self.log_bytes,
        }
    }
}

/// Parameters for [`restore_versioned_within`].
pub struct RestoreRequest<'a> {
    pub blobs: &'a dyn Blobs,
    pub prefix: &'a str,
    pub second: u64,
    pub path: &'a Path,
    pub memory: &'a Arc<Memory>,
    pub until: Instant,
}

/// Restores the `Versioned` database as it stood at `second` into `<path>-versioned`.
pub fn restore_versioned(
    blobs: &dyn Blobs,
    prefix: &str,
    second: u64,
    path: &Path,
    until: Instant,
) -> anyhow::Result<VersionedRestored> {
    restore_versioned_paced(blobs, prefix, second, path, &mut Unpaced, until)
}

/// [`restore_versioned`], pacing every base chunk, redo segment fetch, and engine replay step
/// through `pace` (`T-T1.12.C8`).
pub fn restore_versioned_paced(
    blobs: &dyn Blobs,
    prefix: &str,
    second: u64,
    path: &Path,
    pace: &mut dyn Pace,
    until: Instant,
) -> anyhow::Result<VersionedRestored> {
    let process_memory = crate::memory::process();
    restore_versioned_within(
        RestoreRequest {
            blobs,
            prefix,
            second,
            path,
            memory: &process_memory,
            until,
        },
        pace,
    )
}

/// [`restore_versioned_paced`], charging chunk and segment buffers to `req.memory` (`AC-MB.1.2`).
pub fn restore_versioned_within(
    req: RestoreRequest<'_>,
    pace: &mut dyn Pace,
) -> anyhow::Result<VersionedRestored> {
    let inv = load_archive_inventory(req.blobs, req.prefix, req.until)?;
    let chosen = plan_restore(&inv, req.second)?;

    // Pre-flight memory room check BEFORE touching disk so tight-budget refusals leave zero files.
    let stream = req.memory.stream(Use::Chunks);
    let room = req
        .memory
        .stream_room(Use::Chunks)?
        .min(u64::try_from(req.blobs.object_max())?);
    let base_part_u64 = room.min(fetch_charge(chosen.manifest.max_chunk_bytes()));
    if base_part_u64 == 0 {
        return Err(Unrestorable::PastRoom {
            base: chosen.manifest.id,
        }
        .into());
    }
    let log_part = usize::try_from(room.checked_div(2).unwrap_or(0))?;
    if !chosen.segments.is_empty() && log_part == 0 {
        let first_key = chosen
            .segments
            .first()
            .and_then(|&i| inv.covered.get(i))
            .map_or_else(String::new, |(_, k, _)| k.clone());
        return Err(Unrestorable::SegmentPastRoom { key: first_key }.into());
    }
    let base_part = usize::try_from(base_part_u64)?;
    let base_held = req.memory.take(Use::Chunks, base_part_u64).map_err(|_| {
        anyhow::Error::from(Unrestorable::PastRoom {
            base: chosen.manifest.id,
        })
    })?;

    let making = Making::begin(req.path)?;
    let mut total_bytes = 0u64;
    let mut log_bytes = 0u64;

    // 1. Stream base chunks via ranged gets + SHA-256 verification directly into staging Disk.
    let staging_disk = Arc::new(
        Files::open(&making.staging_dir, 1)
            .map_err(|e| anyhow::anyhow!("opening staging versioned disk: {e}"))?,
    );
    {
        let mut reader = ChunkedBlobReader::new(
            req.blobs,
            req.prefix,
            &chosen.manifest,
            base_part,
            pace,
            req.until,
        );
        let base_meta = match chosen.manifest.mode {
            ArchiveMode::Standalone => CommitMeta {
                commit_sec: if chosen.manifest.snap_ts > 0 {
                    Some(chosen.manifest.snap_commit_sec.unwrap_or(0))
                } else {
                    chosen.manifest.snap_commit_sec
                },
                raft_index: None,
            },
            ArchiveMode::Replicated => CommitMeta {
                commit_sec: None,
                raft_index: Some(chosen.manifest.snap_raft_index.unwrap_or(0)),
            },
        };
        let install_res = SnapshotReader::open(&mut reader).and_then(|snap_reader| {
            snap_reader.install_to_disk_with_order_and_meta(
                staging_disk.as_ref(),
                None,
                base_meta,
                |_tree, bytes| Ok(decode_order(bytes)?.comparator()),
            )
        });
        let reader_bytes = reader.bytes_fetched;
        let reader_err = reader.error.take();
        if let Err(engine_err) = install_res {
            if let Some(err) = reader_err {
                return Err(err);
            }
            return Err(anyhow::anyhow!(
                "installing logical v2 base snapshot {}: {engine_err}",
                chosen.manifest.id
            ));
        }
        if let Some(err) = reader_err {
            return Err(err);
        }
        total_bytes = total_bytes.saturating_add(reader_bytes);
    }
    drop(base_held);

    // 2. Stream shipped redo segments via ranged gets onto staging `File::Redo { lane: 0, turn: 0 }`.
    let mut replayer = RedoStager::new(staging_disk.as_ref(), chosen.manifest.snap_ts);
    for &seg_idx in &chosen.segments {
        let Some((seg_key, obj_key, obj_size)) = inv.covered.get(seg_idx) else {
            anyhow::bail!("planned redo segment {seg_idx} missing from inventory");
        };
        pace.ready()?;
        let head = read_redo_segment(
            SegmentReadArgs {
                blobs: req.blobs,
                key: obj_key,
                size: *obj_size,
                part: log_part,
                expected_gen: chosen.manifest.gen_id,
                expected_mode: chosen.manifest.mode,
                memory: req.memory,
                until: req.until,
            },
            &mut |rec_bytes| replayer.accept_record(obj_key, rec_bytes),
        )?;
        if head.first_ts != seg_key.first_ts || head.last_ts != seg_key.last_ts {
            return Err(Unrestorable::Malformed {
                key: obj_key.clone(),
                why: "redo segment header ts range disagrees with key".to_owned(),
            }
            .into());
        }
        pace.done(None, *obj_size)?;
        total_bytes = total_bytes.saturating_add(*obj_size);
        log_bytes = log_bytes.saturating_add(*obj_size);
    }
    replayer.finish()?;
    drop(staging_disk);
    drop(stream);

    // 3. Engine-native seal-aware exact-cut recovery with Pace bridge (`T-T1.12.C8`).
    let staging_base_str = making
        .staging_base
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("restore staging path is not UTF-8"))?;
    let recovered = open_recovering_paced(staging_base_str, chosen.cut, pace)?;
    let restored_ts = recovered.durable_published();
    let restored_commit_sec = recovered.latest_commit_sec();
    let restored_raft_index = recovered.latest_raft_index();
    let header = recovered.header_metadata();

    // Fold any kept redo records cleanly into `File::Data` so restored storage starts clean.
    recovered
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .map_err(|e| anyhow::anyhow!("final checkpoint on restored database: {e}"))?;
    drop(recovered);

    // 4. Atomic directory publication (`safe-to-rerun`).
    making.end()?;

    let cut_marker = match chosen.cut {
        RecoveryCut::RaftIndex(idx) => idx,
        RecoveryCut::CommitSec(_) | RecoveryCut::CommitTs(_) | RecoveryCut::All => restored_ts,
    };

    Ok(VersionedRestored {
        cut: (chosen.manifest.gen_id, cut_marker),
        base: chosen.manifest.id,
        bytes: total_bytes,
        log_bytes,
        mode: chosen.manifest.mode,
        dialect: chosen.manifest.dialect,
        restored_ts,
        restored_commit_sec,
        restored_raft_index,
        header,
    })
}

/// Removes a `Versioned` database directory (`<path>-versioned`) and any leftover restoring
/// directory (`<path>.restoring-versioned`), if present.
pub fn remove_versioned(path: &Path) -> anyhow::Result<()> {
    for dir in [versioned_dir_of(path), restoring_versioned_dir_of(path)] {
        match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    for file in [path.to_path_buf(), restoring_base_of(path)] {
        match std::fs::remove_file(&file) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    Ok(())
}

/// Removes only a crashed restore's staging directory (`<path>.restoring-versioned`) so a retry can
/// proceed cleanly without disturbing `<path>-versioned` (`safe-to-rerun`).
pub fn cleanup_restoring_versioned(path: &Path) -> anyhow::Result<()> {
    let dir = restoring_versioned_dir_of(path);
    match std::fs::remove_dir_all(&dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    let file = restoring_base_of(path);
    match std::fs::remove_file(&file) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    Ok(())
}

/// Expires archived objects older than `now_sec.saturating_sub(retention_secs)` while strictly
/// retaining the newest preceding base and all segments/chunks/closes needed to restore every
/// unexpired second (`AC-T1.12.1`). Returns the number of deleted objects.
pub fn expire_versioned(
    blobs: &dyn Blobs,
    prefix: &str,
    now_sec: u64,
    retention_secs: u64,
    until: Instant,
) -> anyhow::Result<usize> {
    let inv = load_archive_inventory(blobs, prefix, until)?;
    let mut chunks = Vec::new();
    for (key, _) in list_all(blobs, &format!("{prefix}/v2/chunks/"), until)? {
        chunks.push((chunk_id(prefix, &key)?, key));
    }
    let input = plan::RetentionInput {
        prefix,
        bases: &inv.summaries,
        segments: &inv.raw_segments,
        chunks: &chunks,
        through_marks: &inv.through_marks,
        now_sec,
        retention_secs,
    };
    let gone = match inv.mode {
        ArchiveMode::Standalone => plan::expired_standalone(&input),
        ArchiveMode::Replicated => plan::expired_replicated(&input, &inv.closes),
    };
    let mut deleted = 0usize;
    for key in gone {
        blobs.delete(&key, until)?;
        deleted = deleted.saturating_add(1);
    }
    Ok(deleted)
}

/// Parsed, checksum-verified archive inventory for planning restores, checks, and expirations.
pub(super) struct ArchiveInventory {
    pub mode: ArchiveMode,
    pub manifests: Vec<Manifest>,
    pub summaries: Vec<BaseSummary>,
    pub raw_segments: Vec<RedoSegmentKey>,
    pub covered: Vec<(RedoSegmentKey, String, u64)>,
    pub covered_keys: Vec<RedoSegmentKey>,
    pub through_marks: Vec<(ThroughKey, String)>,
    pub through_keys: Vec<ThroughKey>,
    pub closes: Vec<PitrClose>,
}

pub(super) fn load_archive_inventory(
    blobs: &dyn Blobs,
    prefix: &str,
    until: Instant,
) -> anyhow::Result<ArchiveInventory> {
    let mut manifests = Vec::new();
    let mut summaries = Vec::new();
    for (key, _) in list_all(blobs, &format!("{prefix}/v2/base/"), until)? {
        let parsed = BaseKey::parse(prefix, &key)?;
        let manifest = decode_manifest(&key, &blobs.get(&key, until)?)?;
        if (manifest.gen_id, manifest.snap_ts, manifest.id)
            != (parsed.gen_id, parsed.snap_ts, parsed.id)
        {
            return Err(Unrestorable::Malformed {
                key,
                why: "manifest identity disagrees with key".to_owned(),
            }
            .into());
        }
        summaries.push(BaseSummary {
            key: parsed,
            mode: manifest.mode,
            snap_commit_sec: manifest.snap_commit_sec,
            snap_raft_index: manifest.snap_raft_index,
            through_sec: manifest.through_sec,
            total_bytes: manifest.total_bytes,
        });
        manifests.push(manifest);
    }

    let mut listed_segs = Vec::new();
    for (key, size) in list_all(blobs, &format!("{prefix}/v2/redo/"), until)? {
        listed_segs.push((RedoSegmentKey::parse(prefix, &key)?, key, size));
    }
    let raw_segments: Vec<RedoSegmentKey> = listed_segs.iter().map(|(s, _, _)| s.clone()).collect();
    let mut covered: Vec<(RedoSegmentKey, String, u64)> = cover(&raw_segments)
        .into_iter()
        .filter_map(|i| listed_segs.get(i).cloned())
        .collect();

    let mut through_marks = Vec::new();
    for (key, _) in list_all(blobs, &format!("{prefix}/v2/through/"), until)? {
        let parsed = ThroughKey::parse(prefix, &key)?;
        let decoded = decode_through(&key, &blobs.get(&key, until)?)?;
        if (decoded.gen_id, decoded.last_ts, decoded.through)
            != (parsed.gen_id, parsed.last_ts, parsed.through)
        {
            return Err(Unrestorable::Malformed {
                key,
                why: "through mark payload disagrees with key".to_owned(),
            }
            .into());
        }
        through_marks.push((parsed, key));
    }
    let through_keys: Vec<ThroughKey> = through_marks.iter().map(|(k, _)| *k).collect();

    let mut covered_keys: Vec<RedoSegmentKey> = covered.iter().map(|(k, _, _)| k.clone()).collect();
    plan::raise_through(&mut covered_keys, &through_keys);
    for (entry, updated) in covered.iter_mut().zip(covered_keys.iter()) {
        entry.0.through = updated.through;
    }

    let mut closes = Vec::new();
    for (key, _) in list_all(blobs, &format!("{prefix}/v2/pitr/"), until)? {
        let parsed = PitrCloseKey::parse(prefix, &key)?;
        let decoded = decode_pitr_close(&key, &blobs.get(&key, until)?)?;
        if decoded.close != parsed.close {
            return Err(Unrestorable::Malformed {
                key,
                why: "pitr close payload disagrees with key".to_owned(),
            }
            .into());
        }
        closes.push(parsed.close);
    }

    let mode = if !closes.is_empty()
        || manifests.iter().any(|m| m.mode == ArchiveMode::Replicated)
        || covered_keys
            .iter()
            .any(|s| s.mode == ArchiveMode::Replicated)
    {
        ArchiveMode::Replicated
    } else {
        ArchiveMode::Standalone
    };

    Ok(ArchiveInventory {
        mode,
        manifests,
        summaries,
        raw_segments,
        covered,
        covered_keys,
        through_marks,
        through_keys,
        closes,
    })
}

struct ChosenPlan {
    manifest: Manifest,
    segments: Vec<usize>,
    cut: RecoveryCut,
}

fn plan_restore(inv: &ArchiveInventory, second: u64) -> anyhow::Result<ChosenPlan> {
    match inv.mode {
        ArchiveMode::Standalone => {
            let planned = plan::plan_standalone(
                &inv.summaries,
                &inv.covered_keys,
                &inv.through_keys,
                second,
            )?;
            let manifest = inv
                .manifests
                .iter()
                .find(|m| m.id == planned.base.key.id)
                .cloned()
                .ok_or(Unrestorable::NoBase(second))?;
            Ok(ChosenPlan {
                manifest,
                segments: planned.segments,
                cut: RecoveryCut::CommitSec(planned.target_sec),
            })
        }
        ArchiveMode::Replicated => {
            let planned = plan::plan_replicated(
                &inv.summaries,
                &inv.covered_keys,
                &inv.through_keys,
                &inv.closes,
                second,
            )?;
            let manifest = inv
                .manifests
                .iter()
                .find(|m| m.id == planned.base.key.id)
                .cloned()
                .ok_or(Unrestorable::NoBase(second))?;
            Ok(ChosenPlan {
                manifest,
                segments: planned.segments,
                cut: RecoveryCut::RaftIndex(planned.up_to_index),
            })
        }
    }
}

/// Crash-safe staging directory guard (`<path>.restoring-versioned`): removes staging files on
/// error/drop and atomically renames to `<path>-versioned` + `sync_dir` only on [`Making::end`].
struct Making {
    target_path: PathBuf,
    target_dir: PathBuf,
    staging_base: PathBuf,
    staging_dir: PathBuf,
    committed: bool,
}

impl Making {
    fn begin(path: &Path) -> anyhow::Result<Self> {
        let target_dir = versioned_dir_of(path);
        let staging_base = restoring_base_of(path);
        let staging_dir = restoring_versioned_dir_of(path);
        for existing in [path, &target_dir, &staging_base, &staging_dir] {
            if existing.try_exists()? {
                anyhow::bail!(
                    "{} exists: a restore makes a new database (or a prior restore was interrupted)",
                    existing.display()
                );
            }
        }
        if let Some(parent) = staging_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::create_dir(&staging_dir)?;
        Ok(Self {
            target_path: path.to_path_buf(),
            target_dir,
            staging_base,
            staging_dir,
            committed: false,
        })
    }

    fn end(mut self) -> anyhow::Result<()> {
        if self.target_path.try_exists()? || self.target_dir.try_exists()? {
            anyhow::bail!(
                "{} exists: a restore makes a new database",
                self.target_dir.display()
            );
        }
        let _ = sync_dir(&self.staging_dir);
        std::fs::rename(&self.staging_dir, &self.target_dir)?;
        if let Some(parent) = self
            .target_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            sync_dir(parent)?;
        }
        self.committed = true;
        Ok(())
    }
}

impl Drop for Making {
    fn drop(&mut self) {
        if !self.committed
            && let Err(e) = std::fs::remove_dir_all(&self.staging_dir)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                target: "amphora.backup.versioned",
                event = "restore.cleanup_failed",
                dir = %self.staging_dir.display(),
                error = %e,
            );
        }
    }
}

/// Streaming `std::io::Read` over a base's chunk objects in `Blobs`, reading at most `part` bytes
/// per ranged get (`AC-MB.1.2`), verifying streaming SHA-256 per chunk (`Opening`), and pacing
/// every chunk (`T-T1.12.C8`).
struct ChunkedBlobReader<'a> {
    blobs: &'a dyn Blobs,
    prefix: &'a str,
    manifest: &'a Manifest,
    part: usize,
    pace: &'a mut dyn Pace,
    until: Instant,
    chunk_index: usize,
    chunk_key: String,
    chunk_sealed_len: u64,
    chunk_offset: u64,
    opening: Option<Opening>,
    buf: Vec<u8>,
    buf_pos: usize,
    bytes_fetched: u64,
    error: Option<anyhow::Error>,
}

impl<'a> ChunkedBlobReader<'a> {
    fn new(
        blobs: &'a dyn Blobs,
        prefix: &'a str,
        manifest: &'a Manifest,
        part: usize,
        pace: &'a mut dyn Pace,
        until: Instant,
    ) -> Self {
        Self {
            blobs,
            prefix,
            manifest,
            part: part.max(1),
            pace,
            until,
            chunk_index: 0,
            chunk_key: String::new(),
            chunk_sealed_len: 0,
            chunk_offset: 0,
            opening: None,
            buf: Vec::new(),
            buf_pos: 0,
            bytes_fetched: 0,
            error: None,
        }
    }

    fn fail(&mut self, err: anyhow::Error) -> std::io::Error {
        let msg = format!("{err:#}");
        self.error = Some(err);
        std::io::Error::other(msg)
    }

    fn fill_buf(&mut self) -> std::io::Result<bool> {
        self.buf.clear();
        self.buf_pos = 0;

        loop {
            if self.opening.is_none() {
                let Some(&plain_len) = self.manifest.chunk_sizes.get(self.chunk_index) else {
                    return Ok(false);
                };
                if let Err(e) = self.pace.ready() {
                    return Err(self.fail(e));
                }
                let chunk_u64 = match u64::try_from(self.chunk_index) {
                    Ok(n) => n,
                    Err(e) => return Err(self.fail(e.into())),
                };
                self.chunk_key = chunk_key(self.prefix, self.manifest.id, chunk_u64);
                self.chunk_sealed_len = fetch_charge(plain_len);
                self.chunk_offset = 0;
                self.opening = Some(Opening::default());
            }

            if self.chunk_offset < self.chunk_sealed_len {
                let rem = self.chunk_sealed_len.saturating_sub(self.chunk_offset);
                let want = usize::try_from(rem).unwrap_or(usize::MAX).min(self.part);
                let got =
                    match self
                        .blobs
                        .get_range(&self.chunk_key, self.chunk_offset, want, self.until)
                    {
                        Ok(bytes) => bytes,
                        Err(e) => return Err(self.fail(e.into())),
                    };
                if got.is_empty() {
                    let err = anyhow::anyhow!(
                        "versioned base chunk {} ended at byte {}, expected {}",
                        self.chunk_key,
                        self.chunk_offset,
                        self.chunk_sealed_len
                    );
                    return Err(self.fail(err));
                }
                let got_u64 = match u64::try_from(got.len()) {
                    Ok(n) => n,
                    Err(e) => return Err(self.fail(e.into())),
                };
                self.chunk_offset = self.chunk_offset.saturating_add(got_u64);
                self.bytes_fetched = self.bytes_fetched.saturating_add(got_u64);

                let Some(opening) = self.opening.as_mut() else {
                    return Err(self.fail(anyhow::anyhow!("chunk opening state lost")));
                };
                let body = opening.feed(&got);
                self.buf.extend_from_slice(body);
            }

            if self.chunk_offset >= self.chunk_sealed_len {
                let Some(opening) = self.opening.take() else {
                    return Err(self.fail(anyhow::anyhow!("chunk opening state lost")));
                };
                let digest = match opening.finish(&self.chunk_key) {
                    Ok(d) => d,
                    Err(e) => return Err(self.fail(e)),
                };
                let expected = self.manifest.chunk_digests.get(self.chunk_index).copied();
                if expected != Some(digest) {
                    let err = anyhow::anyhow!(
                        "versioned base chunk {} digest disagrees with manifest",
                        self.chunk_key
                    );
                    return Err(self.fail(err));
                }
                let plain_len = self
                    .manifest
                    .chunk_sizes
                    .get(self.chunk_index)
                    .copied()
                    .unwrap_or(0);
                if let Err(e) = self.pace.done(None, plain_len) {
                    return Err(self.fail(e));
                }
                self.chunk_index = self.chunk_index.saturating_add(1);
            }

            if !self.buf.is_empty() {
                return Ok(true);
            }
        }
    }
}

impl Read for ChunkedBlobReader<'_> {
    fn read(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        if self.buf_pos >= self.buf.len() && !self.fill_buf()? {
            return Ok(0);
        }
        let avail = self.buf.get(self.buf_pos..).unwrap_or_default();
        let take = avail.len().min(dst.len());
        if let (Some(src_slice), Some(dst_slice)) = (avail.get(..take), dst.get_mut(..take)) {
            dst_slice.copy_from_slice(src_slice);
        }
        self.buf_pos = self.buf_pos.saturating_add(take);
        Ok(take)
    }
}

struct SegmentReadArgs<'a> {
    blobs: &'a dyn Blobs,
    key: &'a str,
    size: u64,
    part: usize,
    expected_gen: u64,
    expected_mode: ArchiveMode,
    memory: &'a Arc<Memory>,
    until: Instant,
}

/// Streams a sealed [`super::format::RedoSegment`] in ranged gets bounded by `args.part` and
/// `args.memory`, verifying SHA-256 over the full body and handing each complete `MAGIC_V2`
/// record byte slice to `on_record` in order (`AC-MB.1.2`).
fn read_redo_segment(
    args: SegmentReadArgs<'_>,
    on_record: &mut dyn FnMut(&[u8]) -> anyhow::Result<()>,
) -> anyhow::Result<RedoSegmentHead> {
    if args.part == 0 {
        return Err(Unrestorable::SegmentPastRoom {
            key: args.key.to_owned(),
        }
        .into());
    }
    let malformed = |why: String| Unrestorable::Malformed {
        key: args.key.to_owned(),
        why,
    };

    let mut opening = Opening::default();
    let mut head: Option<RedoSegmentHead> = None;
    let mut head_buf: Vec<u8> = Vec::new();
    let mut head_charges: Vec<Charge> = Vec::new();
    let mut rec_buf: Vec<u8> = Vec::new();
    let mut rec_charges: Vec<Charge> = Vec::new();
    let mut payload_seen = 0u64;
    let mut records_seen = 0u64;
    let mut at = 0u64;

    while at < args.size {
        let want = usize::try_from(args.size.saturating_sub(at))
            .unwrap_or(usize::MAX)
            .min(args.part);
        let _part_charge = args
            .memory
            .take(Use::Chunks, u64::try_from(want)?)
            .map_err(|_| {
                anyhow::Error::from(Unrestorable::SegmentPastRoom {
                    key: args.key.to_owned(),
                })
            })?;
        let got = args.blobs.get_range(args.key, at, want, args.until)?;
        if got.is_empty() {
            anyhow::bail!(
                "versioned redo segment {} ended at byte {}, expected {}",
                args.key,
                at,
                args.size
            );
        }
        at = at.saturating_add(u64::try_from(got.len())?);
        let body = opening.feed(&got);

        let payload_chunk: &[u8] = if head.is_some() {
            body
        } else {
            let decoded = if head_buf.is_empty() {
                postcard::take_from_bytes::<RedoSegmentHead>(body)
            } else {
                head_charges.push(
                    args.memory
                        .take(Use::Chunks, u64::try_from(body.len())?)
                        .map_err(|_| {
                            anyhow::Error::from(Unrestorable::SegmentPastRoom {
                                key: args.key.to_owned(),
                            })
                        })?,
                );
                head_buf.extend_from_slice(body);
                postcard::take_from_bytes::<RedoSegmentHead>(&head_buf)
            };
            match decoded {
                Ok((h, rest)) => {
                    if h.format != ARCHIVE_FORMAT {
                        return Err(
                            malformed(format!("unknown redo segment format {}", h.format)).into(),
                        );
                    }
                    if h.gen_id != args.expected_gen {
                        return Err(malformed(format!(
                            "redo segment gen_id {} disagrees with base gen_id {}",
                            h.gen_id, args.expected_gen
                        ))
                        .into());
                    }
                    if h.mode != args.expected_mode {
                        return Err(
                            malformed("redo segment mode disagrees with base".into()).into()
                        );
                    }
                    let rest_owned = rest.to_vec();
                    head = Some(h);
                    head_buf.clear();
                    head_charges.clear();
                    if !rest_owned.is_empty() {
                        payload_seen =
                            payload_seen.saturating_add(u64::try_from(rest_owned.len())?);
                        drain_records(
                            args.key,
                            args.memory,
                            &mut rec_buf,
                            &mut rec_charges,
                            &rest_owned,
                            &mut records_seen,
                            on_record,
                        )?;
                    }
                    continue;
                }
                Err(postcard::Error::DeserializeUnexpectedEnd) => {
                    if head_buf.is_empty() && !body.is_empty() {
                        head_charges.push(
                            args.memory
                                .take(Use::Chunks, u64::try_from(body.len())?)
                                .map_err(|_| {
                                    anyhow::Error::from(Unrestorable::SegmentPastRoom {
                                        key: args.key.to_owned(),
                                    })
                                })?,
                        );
                        head_buf.extend_from_slice(body);
                    }
                    continue;
                }
                Err(e) => return Err(malformed(format!("redo segment head decode: {e}")).into()),
            }
        };

        if !payload_chunk.is_empty() {
            payload_seen = payload_seen.saturating_add(u64::try_from(payload_chunk.len())?);
            drain_records(
                args.key,
                args.memory,
                &mut rec_buf,
                &mut rec_charges,
                payload_chunk,
                &mut records_seen,
                on_record,
            )?;
        }
    }

    let _ = opening.finish(args.key)?;
    let head = head.ok_or_else(|| malformed("redo segment ended inside its head".into()))?;
    if !rec_buf.is_empty() {
        return Err(malformed("redo segment ended mid-record".into()).into());
    }
    if payload_seen != head.records_len {
        return Err(malformed(format!(
            "redo segment payload held {payload_seen} bytes, head claimed {}",
            head.records_len
        ))
        .into());
    }
    if records_seen != head.record_count {
        return Err(malformed(format!(
            "redo segment held {records_seen} records, head claimed {}",
            head.record_count
        ))
        .into());
    }
    Ok(head)
}

/// Extracts complete `MAGIC_V2` redo records incrementally from streaming bytes.
fn drain_records(
    key: &str,
    memory: &Arc<Memory>,
    rec_buf: &mut Vec<u8>,
    rec_charges: &mut Vec<Charge>,
    incoming: &[u8],
    records_seen: &mut u64,
    on_record: &mut dyn FnMut(&[u8]) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    rec_charges.push(
        memory
            .take(Use::Chunks, u64::try_from(incoming.len())?)
            .map_err(|_| {
                anyhow::Error::from(Unrestorable::SegmentPastRoom {
                    key: key.to_owned(),
                })
            })?,
    );
    rec_buf.extend_from_slice(incoming);

    let mut consumed = 0usize;
    loop {
        let rest = rec_buf.get(consumed..).unwrap_or_default();
        if rest.len() < HEAD_V2 {
            break;
        }
        let flags = rest.get(4).copied().unwrap_or(0);
        let hdr_len = redo::header_total_len(flags);
        if rest.len() < hdr_len {
            break;
        }
        let body_len_bytes: [u8; 4] = rest
            .get(13..17)
            .and_then(|b| b.try_into().ok())
            .ok_or_else(|| Unrestorable::Malformed {
                key: key.to_owned(),
                why: "redo record header missing body_len".to_owned(),
            })?;
        let body_len = usize::try_from(u32::from_le_bytes(body_len_bytes))?;
        let total_len = hdr_len
            .checked_add(body_len)
            .ok_or_else(|| Unrestorable::Malformed {
                key: key.to_owned(),
                why: "redo record length overflows".to_owned(),
            })?;
        if rest.len() < total_len {
            break;
        }
        let rec_slice = rest
            .get(..total_len)
            .ok_or_else(|| Unrestorable::Malformed {
                key: key.to_owned(),
                why: "redo record slice out of range".to_owned(),
            })?;
        on_record(rec_slice)?;
        *records_seen = records_seen.saturating_add(1);
        consumed = consumed.saturating_add(total_len);
    }

    if consumed > 0 {
        let tail = rec_buf.get(consumed..).unwrap_or_default().to_vec();
        rec_buf.clear();
        rec_charges.clear();
        if !tail.is_empty() {
            rec_charges.push(
                memory
                    .take(Use::Chunks, u64::try_from(tail.len())?)
                    .map_err(|_| {
                        anyhow::Error::from(Unrestorable::SegmentPastRoom {
                            key: key.to_owned(),
                        })
                    })?,
            );
            rec_buf.extend_from_slice(&tail);
        }
    }
    Ok(())
}

/// Writes authenticated shipped redo records onto staging `File::Redo { lane: 0, turn: 0 }` and
/// seals the replayed range `(snap_ts, last_ts + 1)` with an [`Op::EpochSeal`] so engine-native
/// `Storage::open_recovering_through` enforces seal-validated cut recovery across both serial and
/// multi-lane-gapped (`9, 12, 13`) commit timestamps.
struct RedoStager<'a> {
    disk: &'a Files,
    snap_ts: u64,
    last_ts: u64,
    offset: u64,
    tally: Tally,
}

impl<'a> RedoStager<'a> {
    fn new(disk: &'a Files, snap_ts: u64) -> Self {
        Self {
            disk,
            snap_ts,
            last_ts: snap_ts,
            offset: 0,
            tally: Tally::default(),
        }
    }

    fn accept_record(&mut self, key: &str, rec_bytes: &[u8]) -> anyhow::Result<()> {
        let decoded =
            redo::decode_spans_with_meta(rec_bytes).map_err(|e| Unrestorable::Malformed {
                key: key.to_owned(),
                why: format!("invalid MAGIC_V2 redo record: {e}"),
            })?;
        let Some((record, end, flags, meta)) = decoded.first() else {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: "empty redo record".to_owned(),
            }
            .into());
        };
        if decoded.len() != 1 || *end != rec_bytes.len() {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: "trailing bytes inside redo record".to_owned(),
            }
            .into());
        }
        if record.ts <= self.snap_ts {
            return Ok(());
        }
        if record.ts <= self.last_ts {
            // Overlapping retried segment covering an already-staged commit ts.
            return Ok(());
        }

        // Ensure every staged record carries `FLAG_EPOCH_MEMBER` so the closing `Op::EpochSeal`
        // validates both contiguous and multi-lane-gapped (`9, 12, 13`) commit timestamps.
        let owned_encoded;
        let to_write: &[u8] = if (flags & redo::FLAG_EPOCH_MEMBER) != 0 {
            rec_bytes
        } else {
            owned_encoded = redo::encode_epoch_member_with_meta(record.ts, &record.ops, *meta)
                .map_err(|e| anyhow::anyhow!("re-encoding redo record ts={}: {e}", record.ts))?;
            &owned_encoded
        };

        let write_flags = to_write.get(4).copied().unwrap_or(0);
        let hdr_len = redo::header_total_len(write_flags);
        let hdr = to_write
            .get(..hdr_len)
            .ok_or_else(|| Unrestorable::Malformed {
                key: key.to_owned(),
                why: "encoded redo header truncated".to_owned(),
            })?;
        let digest = redo::record_digest_bytes(hdr);

        self.disk
            .write_sync(File::Redo { lane: 0, turn: 0 }, self.offset, to_write)
            .map_err(|e| anyhow::anyhow!("staging redo record ts={}: {e}", record.ts))?;
        self.offset = self.offset.saturating_add(u64::try_from(to_write.len())?);
        self.tally.count = self
            .tally
            .count
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("staged redo tally count overflows"))?;
        self.tally.digest ^= digest;
        self.last_ts = record.ts;
        Ok(())
    }

    fn finish(self) -> anyhow::Result<()> {
        if self.tally.count == 0 {
            return Ok(());
        }
        let seal_ts = self
            .last_ts
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("epoch seal timestamp overflows"))?;
        let seal = redo::encode(
            seal_ts,
            &[Op::EpochSeal {
                from_ts: self.snap_ts,
                members: EpochMembers {
                    floor: self.snap_ts,
                    split_ts: self.snap_ts,
                    below: Tally::default(),
                    above: self.tally,
                },
            }],
        )
        .map_err(|e| anyhow::anyhow!("encoding closing epoch seal: {e}"))?;
        self.disk
            .write_sync(File::Redo { lane: 0, turn: 0 }, self.offset, &seal)
            .map_err(|e| anyhow::anyhow!("writing closing epoch seal: {e}"))?;
        self.disk
            .sync(File::Redo { lane: 0, turn: 0 })
            .map_err(|e| anyhow::anyhow!("syncing staged redo file: {e}"))?;
        Ok(())
    }
}

/// Runs [`Storage::open_recovering_through`] directly when unpaced, or bridged via a deadlock-free
/// rendezvous channel inside `std::thread::scope` when `pace.paced()` is true so `RecoveryPaceHook`
/// drives any `&mut dyn Pace` (including `Stopped` cancellation, `T-T1.12.C8`) with zero `unsafe`.
fn open_recovering_paced(
    staging_base_str: &str,
    cut: RecoveryCut,
    pace: &mut dyn Pace,
) -> anyhow::Result<Arc<Storage>> {
    if !pace.paced() {
        return Storage::open_recovering_through(staging_base_str, false, None, None, cut, None)
            .map_err(|e| anyhow::anyhow!("exact-cut recovery failed: {e}"));
    }

    pace.ready()?;
    let (req_tx, req_rx) = mpsc::sync_channel::<u64>(0);
    let (ack_tx, ack_rx) = mpsc::sync_channel::<bool>(0);
    let aborted = Arc::new(AtomicBool::new(false));
    let aborted_hook = Arc::clone(&aborted);
    let hook_state = Mutex::new((req_tx, ack_rx));
    let pace_hook: RecoveryPaceHook = Arc::new(move |rec_bytes| {
        if aborted_hook.load(Ordering::Acquire) {
            return;
        }
        let Ok(guard) = hook_state.lock() else {
            aborted_hook.store(true, Ordering::Release);
            return;
        };
        if guard.0.send(rec_bytes).is_err() {
            aborted_hook.store(true, Ordering::Release);
            return;
        }
        match guard.1.recv() {
            Ok(true) => {}
            Ok(false) | Err(_) => {
                aborted_hook.store(true, Ordering::Release);
            }
        }
    });

    let mut pace_err: Option<anyhow::Error> = None;
    let recovered_res = std::thread::scope(|scope| {
        let handle = scope.spawn(move || {
            Storage::open_recovering_through(
                staging_base_str,
                false,
                None,
                None,
                cut,
                Some(pace_hook),
            )
        });
        while let Ok(rec_bytes) = req_rx.recv() {
            if pace_err.is_none()
                && let Err(e) = pace.done(None, rec_bytes).and_then(|()| pace.ready())
            {
                pace_err = Some(e);
            }
            let keep_going = pace_err.is_none();
            let _ = ack_tx.send(keep_going);
        }
        handle.join()
    });

    if let Some(err) = pace_err {
        return Err(err);
    }
    pace.done(None, 0)?;

    match recovered_res {
        Ok(Ok(storage)) => Ok(storage),
        Ok(Err(e)) => Err(anyhow::anyhow!("exact-cut recovery failed: {e}")),
        Err(_) => anyhow::bail!("exact-cut recovery worker thread panicked"),
    }
}

/// Bytes moved per paced digest step, derived from `blobs.object_max()` (`no-picked-constants`).
pub(super) fn digest_step_bytes(blobs: &dyn Blobs) -> u64 {
    u64::try_from(blobs.object_max()).unwrap_or(u64::MAX)
}
