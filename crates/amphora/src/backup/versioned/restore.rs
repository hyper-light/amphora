//! Crash-safe, memory-budgeted, paced exact-cut PITR restorer and retention expirer for
//! `Versioned` storage (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; `AC-T1.12.1`, `AC-T1.12.4`,
//! `AC-MB.1.2`, `T-T1.12.C8`, `safe-to-rerun`).
//!
//! Restores strictly into `<target>.restoring-versioned`, streaming base snapshot chunks in
//! ranged gets bounded by [`crate::memory::Budget`] (`Use::Chunks`) directly into
//! [`SnapshotReader::install_to_disk_with_order_and_meta`], streaming authenticated shipped redo
//! records (including authentic [`Op::EpochSeal`] fences) verbatim onto `File::Redo`, running
//! engine-native seal-aware cut recovery via [`Storage::open_recovering_through`] with
//! [`RecoveryPaceHook`], verifying recovered progress against the staged cut, and atomically
//! finalizing to `<target>-versioned` with `sync_dir` only after complete verification.

use std::collections::BTreeMap;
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
    self, CommitMeta, HEAD_V2, MAX_HEAD_V2, Op, RecoveryCut, Tally,
};
use amphora_engine::storage::versioned::switch::{Storage, decode_order};
use amphora_engine::storage::versioned::txn_arena::HeaderMetadata;
use sha2::{Digest as _, Sha256};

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
use super::ship::{join_tally, list_all};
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
    if (!chosen.segments.is_empty() || chosen.witness.is_some())
        && room.checked_div(2).unwrap_or(0) == 0
    {
        let first_key = chosen
            .segments
            .first()
            .copied()
            .or(chosen.witness)
            .and_then(|i| inv.covered.get(i))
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
    // Precompute suffix minimum `first_ts` so `RedoStager` retains overlap spans ONLY when a later
    // planned segment actually overlaps the current one (`O(1)` RAM on normal restores).
    let mut suffix_min_first: Vec<Option<u64>> = vec![None; chosen.segments.len()];
    let mut running_min: Option<u64> = None;
    for pos in (0..chosen.segments.len()).rev() {
        if let Some(slot) = suffix_min_first.get_mut(pos) {
            *slot = running_min;
        }
        if let Some(&seg_idx) = chosen.segments.get(pos)
            && let Some((seg_key, _, _)) = inv.covered.get(seg_idx)
        {
            running_min = Some(running_min.map_or(seg_key.first_ts, |m| m.min(seg_key.first_ts)));
        }
    }

    let mut replayer = RedoStager::new(
        staging_disk.as_ref(),
        req.memory,
        chosen.manifest.gen_id,
        chosen.manifest.mode,
        chosen.manifest.snap_ts,
        chosen.manifest.snap_raft_index,
        chosen.cut,
    );
    for (pos, &seg_idx) in chosen.segments.iter().enumerate() {
        let Some((seg_key, obj_key, obj_size)) = inv.covered.get(seg_idx) else {
            anyhow::bail!("planned redo segment {seg_idx} missing from inventory");
        };
        let min_future_first = suffix_min_first.get(pos).copied().flatten();
        replayer.begin_segment(seg_key.first_ts, seg_key.last_ts, min_future_first);
        pace.ready()?;
        let head = read_redo_segment(
            SegmentReadArgs {
                blobs: req.blobs,
                key: obj_key,
                size: *obj_size,
                room,
                expected_gen: chosen.manifest.gen_id,
                expected_mode: chosen.manifest.mode,
                memory: req.memory,
                until: req.until,
            },
            &mut |rec_bytes| replayer.accept_record(obj_key, rec_bytes),
        )?;
        replayer.end_segment(obj_key, seg_key, &head)?;
        pace.done(None, *obj_size)?;
        total_bytes = total_bytes.saturating_add(*obj_size);
        log_bytes = log_bytes.saturating_add(*obj_size);
    }
    let staged_cut = replayer.finish()?;
    if let Some(witness_idx) = chosen.witness {
        let Some((seg_key, obj_key, obj_size)) = inv.covered.get(witness_idx) else {
            anyhow::bail!("planned witness segment {witness_idx} missing from inventory");
        };
        pace.ready()?;
        verify_witness_segment(
            SegmentReadArgs {
                blobs: req.blobs,
                key: obj_key,
                size: *obj_size,
                room,
                expected_gen: chosen.manifest.gen_id,
                expected_mode: chosen.manifest.mode,
                memory: req.memory,
                until: req.until,
            },
            seg_key,
        )?;
        pace.done(None, *obj_size)?;
        total_bytes = total_bytes.saturating_add(*obj_size);
    }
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

    // Verify recovery actually replayed the full staged cut BEFORE checkpointing or publishing
    // (`docs/design/backup.md`: "A restore proves what it replayed", `AC-T1.12.4`).
    if restored_ts < staged_cut.expected_ts {
        return Err(Unrestorable::Short {
            generation: chosen.manifest.gen_id,
            archived: staged_cut.expected_ts,
            replayed: restored_ts,
        }
        .into());
    }
    if restored_ts > staged_cut.expected_ts {
        return Err(Unrestorable::Malformed {
            key: format!("{}/v2/redo/{}", req.prefix, chosen.manifest.gen_id),
            why: format!(
                "recovery advanced to ts={restored_ts} past staged cut ts={}",
                staged_cut.expected_ts
            ),
        }
        .into());
    }
    if let RecoveryCut::RaftIndex(target_idx) = chosen.cut {
        let got_idx = restored_raft_index.unwrap_or(0);
        if let Some(expected_idx) = staged_cut.expected_raft_index
            && got_idx < expected_idx
        {
            return Err(Unrestorable::Short {
                generation: chosen.manifest.gen_id,
                archived: expected_idx,
                replayed: got_idx,
            }
            .into());
        }
        if got_idx > target_idx {
            return Err(Unrestorable::Malformed {
                key: format!("{}/v2/redo/{}", req.prefix, chosen.manifest.gen_id),
                why: format!(
                    "recovery advanced to raft_index={got_idx} past planned cut {target_idx}"
                ),
            }
            .into());
        }
    }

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
    let covered: Vec<(RedoSegmentKey, String, u64)> = cover(&raw_segments)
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

    // Keep `covered` carrying the raw pre-`raise_through` `RedoSegmentKey` so restore authenticates
    // `head.through == raw_seg_key.through`, while `covered_keys` incorporates authenticated
    // `ThroughKey` watermarks for planning (`AC-T1.12.4`).
    let mut covered_keys: Vec<RedoSegmentKey> = covered.iter().map(|(k, _, _)| k.clone()).collect();
    plan::raise_through(&mut covered_keys, &through_keys);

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
    witness: Option<usize>,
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
                witness: planned.witness,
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
                witness: planned.witness,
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
        sync_dir(&self.staging_dir)?;
        std::fs::rename(&self.staging_dir, &self.target_dir)?;
        let parent = self
            .target_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync_dir(parent)?;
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
        // Release the previous buffer BEFORE calling `get_range` so at most one `part`-sized
        // allocation is live at a time (matching `base_held` 1:1).
        self.buf = Vec::new();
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
                let body_len = opening.feed(&got).len();
                let skip = got.len().saturating_sub(body_len);
                self.buf = got;
                self.buf_pos = skip;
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

            if self.buf_pos < self.buf.len() {
                return Ok(true);
            }
            self.buf = Vec::new();
            self.buf_pos = 0;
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
    room: u64,
    expected_gen: u64,
    expected_mode: ArchiveMode,
    memory: &'a Arc<Memory>,
    until: Instant,
}

/// Streams a sealed [`super::format::RedoSegment`] in ranged gets strictly bounded by `args.room`
/// and `args.memory` (without double-charging buffered tails and incoming parts), verifying
/// SHA-256 over the full body and handing each complete `MAGIC_V2` record byte slice to
/// `on_record` in order (`AC-MB.1.2`).
fn read_redo_segment(
    args: SegmentReadArgs<'_>,
    on_record: &mut dyn FnMut(&[u8]) -> anyhow::Result<()>,
) -> anyhow::Result<RedoSegmentHead> {
    if args.room.checked_div(2).unwrap_or(0) == 0 {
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
    let mut head_held = 0u64;
    let mut rec_buf = RecordBuffer::default();
    let mut payload_seen = 0u64;
    let mut records_seen = 0u64;
    let mut at = 0u64;

    while at < args.size {
        let buffered = head_held.saturating_add(rec_buf.held);
        let free_room = args.room.saturating_sub(buffered);
        let part_cap = free_room.checked_div(2).unwrap_or(0);
        if part_cap == 0 {
            return Err(Unrestorable::SegmentPastRoom {
                key: args.key.to_owned(),
            }
            .into());
        }
        let want = usize::try_from(args.size.saturating_sub(at).min(part_cap))
            .unwrap_or(usize::MAX)
            .max(1);
        let part_charge = args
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

        if head.is_some() {
            if !body.is_empty() {
                payload_seen = payload_seen.saturating_add(u64::try_from(body.len())?);
                rec_buf.stream(args.key, args.memory, body, &mut records_seen, on_record)?;
            }
        } else {
            let decoded = if head_buf.is_empty() {
                postcard::take_from_bytes::<RedoSegmentHead>(body)
            } else {
                let add = u64::try_from(body.len())?;
                head_charges.push(args.memory.take(Use::Chunks, add).map_err(|_| {
                    anyhow::Error::from(Unrestorable::SegmentPastRoom {
                        key: args.key.to_owned(),
                    })
                })?);
                head_held = head_held.saturating_add(add);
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
                    if h.record_count == 0 {
                        return Err(malformed("redo segment contains zero records".into()).into());
                    }
                    let rest_len = rest.len();
                    head = Some(h);
                    // Release `head_buf` / `head_charges` BEFORE streaming `tail` into `rec_buf`
                    // so header-straddling parts never triple-charge `rest` against `Use::Chunks`.
                    head_buf.clear();
                    head_charges.clear();
                    head_held = 0;
                    if rest_len > 0 {
                        let tail_start = body.len().saturating_sub(rest_len);
                        let tail = body.get(tail_start..).unwrap_or_default();
                        payload_seen = payload_seen.saturating_add(u64::try_from(tail.len())?);
                        rec_buf.stream(
                            args.key,
                            args.memory,
                            tail,
                            &mut records_seen,
                            on_record,
                        )?;
                    }
                }
                Err(postcard::Error::DeserializeUnexpectedEnd) => {
                    if head_buf.is_empty() && !body.is_empty() {
                        let add = u64::try_from(body.len())?;
                        head_charges.push(args.memory.take(Use::Chunks, add).map_err(|_| {
                            anyhow::Error::from(Unrestorable::SegmentPastRoom {
                                key: args.key.to_owned(),
                            })
                        })?);
                        head_held = head_held.saturating_add(add);
                        head_buf.extend_from_slice(body);
                    }
                }
                Err(e) => return Err(malformed(format!("redo segment head decode: {e}")).into()),
            }
        }
        drop(got);
        drop(part_charge);
    }

    let _ = opening.finish(args.key)?;
    let head = head.ok_or_else(|| malformed("redo segment ended inside its head".into()))?;
    if !rec_buf.buf.is_empty() {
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

/// Computes the exact next target byte length needed for a `MAGIC_V2` record starting at `buf`:
/// returns `Ok(TotalLen)` once `buf` holds the full header, or `Ok(HeaderTarget)` with the exact
/// header boundary (`HEAD_V2` or `hdr_len`) still needed.
enum RecordNeed {
    HeaderTarget(usize),
    TotalLen(usize),
}

fn inspect_record_len(key: &str, buf: &[u8]) -> anyhow::Result<RecordNeed> {
    if buf.len() < HEAD_V2 {
        return Ok(RecordNeed::HeaderTarget(HEAD_V2));
    }
    let flags = buf.get(4).copied().unwrap_or(0);
    let hdr_len = redo::header_total_len(flags);
    if buf.len() < hdr_len {
        return Ok(RecordNeed::HeaderTarget(hdr_len));
    }
    let body_len_bytes: [u8; 4] =
        buf.get(13..17)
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
    Ok(RecordNeed::TotalLen(total_len))
}

/// Charged partial-record buffer for streaming `MAGIC_V2` redo segments: completes any straddling
/// record to the exact byte without overshooting, slices complete records directly from `incoming`
/// zero-copy, and buffers only a trailing partial record tail.
#[derive(Default)]
struct RecordBuffer {
    buf: Vec<u8>,
    charges: Vec<Charge>,
    held: u64,
}

impl RecordBuffer {
    fn stream(
        &mut self,
        key: &str,
        memory: &Arc<Memory>,
        incoming: &[u8],
        records_seen: &mut u64,
        on_record: &mut dyn FnMut(&[u8]) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut cursor = incoming;

        while !self.buf.is_empty() && !cursor.is_empty() {
            let target = match inspect_record_len(key, &self.buf)? {
                RecordNeed::HeaderTarget(h) => h,
                RecordNeed::TotalLen(total) => total,
            };
            let need = target.saturating_sub(self.buf.len());
            let take = need.min(cursor.len());
            let (piece, rest) = cursor.split_at_checked(take).unwrap_or((cursor, &[]));
            let add = u64::try_from(piece.len())?;
            self.charges
                .push(memory.take(Use::Chunks, add).map_err(|_| {
                    anyhow::Error::from(Unrestorable::SegmentPastRoom {
                        key: key.to_owned(),
                    })
                })?);
            self.held = self.held.saturating_add(add);
            self.buf.extend_from_slice(piece);
            cursor = rest;

            if let RecordNeed::TotalLen(total) = inspect_record_len(key, &self.buf)?
                && self.buf.len() >= total
            {
                let slice = self
                    .buf
                    .get(..total)
                    .ok_or_else(|| Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: "buffered redo record out of range".to_owned(),
                    })?;
                on_record(slice)?;
                *records_seen = records_seen.saturating_add(1);
                self.buf.clear();
                self.charges.clear();
                self.held = 0;
            }
        }

        while !cursor.is_empty() {
            match inspect_record_len(key, cursor)? {
                RecordNeed::TotalLen(total) if cursor.len() >= total => {
                    let (rec_slice, rest) =
                        cursor
                            .split_at_checked(total)
                            .ok_or_else(|| Unrestorable::Malformed {
                                key: key.to_owned(),
                                why: "redo record slice out of range".to_owned(),
                            })?;
                    on_record(rec_slice)?;
                    *records_seen = records_seen.saturating_add(1);
                    cursor = rest;
                }
                _ => {
                    let tail_len = u64::try_from(cursor.len())?;
                    self.charges
                        .push(memory.take(Use::Chunks, tail_len).map_err(|_| {
                            anyhow::Error::from(Unrestorable::SegmentPastRoom {
                                key: key.to_owned(),
                            })
                        })?);
                    self.held = self.held.saturating_add(tail_len);
                    self.buf.extend_from_slice(cursor);
                    break;
                }
            }
        }

        Ok(())
    }
}

#[derive(Default)]
struct SegmentValidation {
    prev_ts: Option<u64>,
    first_ts: Option<u64>,
    last_ts: Option<u64>,
    min_sec: Option<u64>,
    max_sec: Option<u64>,
    min_idx: Option<u64>,
    max_idx: Option<u64>,
    retain_overlap_from: Option<u64>,
}

/// Expected recovered watermark proven by [`RedoStager`] up through `chosen.cut`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StagedCut {
    expected_ts: u64,
    expected_raft_index: Option<u64>,
}

/// Validates every key/header/record invariant of one redo segment (used for both replayed
/// segments and past-target witness segments, `AC-T1.12.4`).
fn validate_segment_head(
    key: &str,
    mode: ArchiveMode,
    seg_key: &RedoSegmentKey,
    head: &RedoSegmentHead,
    seg: &SegmentValidation,
) -> anyhow::Result<()> {
    let bad = |why: String| Unrestorable::Malformed {
        key: key.to_owned(),
        why,
    };
    if head.record_count == 0 {
        return Err(bad("redo segment has zero records".into()).into());
    }
    if head.first_ts != seg_key.first_ts || head.last_ts != seg_key.last_ts {
        return Err(bad("redo segment header ts range disagrees with key".into()).into());
    }
    if head.link != seg_key.link {
        return Err(bad("redo segment header link disagrees with key".into()).into());
    }
    if head.open_epoch != seg_key.open_epoch {
        return Err(bad("redo segment header open_epoch disagrees with key".into()).into());
    }
    if head.through != seg_key.through {
        return Err(bad("redo segment header through disagrees with key".into()).into());
    }
    if head.unknown_from != seg_key.unknown_from {
        return Err(bad("redo segment header unknown_from disagrees with key".into()).into());
    }
    if seg.first_ts != Some(head.first_ts) || seg.last_ts != Some(head.last_ts) {
        return Err(bad(format!(
            "redo segment actual record ts range {:?}..={:?} disagrees with header {}..={}",
            seg.first_ts, seg.last_ts, head.first_ts, head.last_ts
        ))
        .into());
    }
    match seg_key.marks {
        None => {
            if head.min_commit_sec.is_some()
                || head.max_commit_sec.is_some()
                || head.min_raft_index.is_some()
                || head.max_raft_index.is_some()
                || seg.min_sec.is_some()
                || seg.max_sec.is_some()
                || seg.min_idx.is_some()
                || seg.max_idx.is_some()
            {
                return Err(bad(
                    "redo segment key omits marks while header or records carry them".into(),
                )
                .into());
            }
        }
        Some((k_lo, k_hi)) => match mode {
            ArchiveMode::Standalone => {
                if head.min_commit_sec != Some(k_lo) || head.max_commit_sec != Some(k_hi) {
                    return Err(bad(
                        "standalone redo segment header commit_sec range disagrees with key".into(),
                    )
                    .into());
                }
                if seg.min_sec != Some(k_lo) || seg.max_sec != Some(k_hi) {
                    return Err(bad(
                        "standalone redo segment record commit_sec range disagrees with header"
                            .into(),
                    )
                    .into());
                }
            }
            ArchiveMode::Replicated => {
                if head.min_raft_index != Some(k_lo) || head.max_raft_index != Some(k_hi) {
                    return Err(bad(
                        "replicated redo segment header raft_index range disagrees with key".into(),
                    )
                    .into());
                }
                if seg.min_idx != Some(k_lo) || seg.max_idx != Some(k_hi) {
                    return Err(bad(
                        "replicated redo segment record raft_index range disagrees with header"
                            .into(),
                    )
                    .into());
                }
            }
        },
    }
    Ok(())
}

/// Streams and cryptographically authenticates a past-target witness segment (`min_mark > target`)
/// without staging its records onto disk, proving its `link`, `open_epoch`, `through`,
/// `unknown_from`, and `marks` against its SHA-256-sealed header and body (`AC-T1.12.4`).
fn verify_witness_segment(
    args: SegmentReadArgs<'_>,
    seg_key: &RedoSegmentKey,
) -> anyhow::Result<()> {
    let key = args.key;
    let mode = args.expected_mode;
    let mut seg = SegmentValidation::default();
    let head = read_redo_segment(args, &mut |rec_bytes| {
        let decoded =
            redo::decode_spans_with_meta(rec_bytes).map_err(|e| Unrestorable::Malformed {
                key: key.to_owned(),
                why: format!("invalid MAGIC_V2 witness redo record: {e}"),
            })?;
        let Some((record, end, flags, meta)) = decoded.first() else {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: "empty witness redo record".to_owned(),
            }
            .into());
        };
        if decoded.len() != 1 || *end != rec_bytes.len() {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: "trailing bytes inside witness redo record".to_owned(),
            }
            .into());
        }
        if let Some(prev) = seg.prev_ts
            && record.ts <= prev
        {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: format!(
                    "witness redo segment timestamps not strictly ascending: ts={} after {}",
                    record.ts, prev
                ),
            }
            .into());
        }
        seg.prev_ts = Some(record.ts);
        if seg.first_ts.is_none() {
            seg.first_ts = Some(record.ts);
        }
        seg.last_ts = Some(record.ts);
        let is_seal = record
            .ops
            .iter()
            .any(|op| matches!(op, Op::EpochSeal { .. }));
        if is_seal && ((*flags & redo::FLAG_EPOCH_MEMBER) != 0 || record.ops.len() != 1) {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: format!("malformed witness Op::EpochSeal at ts={}", record.ts),
            }
            .into());
        }
        if !is_seal {
            if let Some(sec) = meta.commit_sec {
                seg.min_sec = Some(seg.min_sec.map_or(sec, |m| m.min(sec)));
                seg.max_sec = Some(seg.max_sec.map_or(sec, |m| m.max(sec)));
            }
            if let Some(idx) = meta.raft_index {
                seg.min_idx = Some(seg.min_idx.map_or(idx, |m| m.min(idx)));
                seg.max_idx = Some(seg.max_idx.map_or(idx, |m| m.max(idx)));
            }
        }
        Ok(())
    })?;
    validate_segment_head(key, mode, seg_key, &head, &seg)
}

/// Validates and stages authenticated shipped redo records verbatim onto staging
/// `File::Redo { lane: 0, turn: 0 }` WITHOUT ever synthesizing fake [`Op::EpochSeal`] records
/// (`AC-T1.12.4`, `docs/design/backup.md`: "A restore proves what it replayed").
///
/// Enforces:
/// - strict ascending `ts` inside every segment (rejecting out-of-order and duplicate timestamps),
/// - exact header/key/record parity (`first_ts`, `last_ts`, `link`, `open_epoch`, `through`,
///   `unknown_from`, `record_count > 0`, `marks`),
/// - cryptographic SHA-256 identity across overlapping retried segments (charged to `Use::Chunks`,
///   zero uncharged heap allocations or extra disk reads),
/// - unconditional engine-exact `seal_holds` verification on every [`Op::EpochSeal`],
/// - exact staged-cut progress tracking (`StagedCut`) verified after engine recovery.
struct RedoStager<'a> {
    disk: &'a Files,
    memory: &'a Arc<Memory>,
    gen_id: u64,
    mode: ArchiveMode,
    snap_ts: u64,
    cut: RecoveryCut,
    cut_trimmed: bool,
    last_cut_commit_ts: u64,
    last_cut_raft_index: Option<u64>,
    last_ts: u64,
    verified_durable_ts: u64,
    pending_epoch_count: u64,
    pending_epoch_tally: Tally,
    total_staged_tally: Tally,
    offset: u64,
    overlap_digests: BTreeMap<u64, ([u8; 32], Charge)>,
    pre_snap_digests: BTreeMap<u64, (u64, Charge)>,
    seg: SegmentValidation,
}

impl<'a> RedoStager<'a> {
    fn new(
        disk: &'a Files,
        memory: &'a Arc<Memory>,
        gen_id: u64,
        mode: ArchiveMode,
        snap_ts: u64,
        snap_raft_index: Option<u64>,
        cut: RecoveryCut,
    ) -> Self {
        Self {
            disk,
            memory,
            gen_id,
            mode,
            snap_ts,
            cut,
            cut_trimmed: false,
            last_cut_commit_ts: snap_ts,
            last_cut_raft_index: snap_raft_index,
            last_ts: snap_ts,
            verified_durable_ts: snap_ts,
            pending_epoch_count: 0,
            pending_epoch_tally: Tally::default(),
            total_staged_tally: Tally::default(),
            offset: 0,
            overlap_digests: BTreeMap::new(),
            pre_snap_digests: BTreeMap::new(),
            seg: SegmentValidation::default(),
        }
    }

    fn begin_segment(&mut self, first_ts: u64, last_ts: u64, min_future_first: Option<u64>) {
        let keep_from = match min_future_first {
            Some(f) => first_ts.min(f),
            None => first_ts,
        };
        self.overlap_digests.retain(|&ts, _| ts >= keep_from);
        self.seg = SegmentValidation {
            retain_overlap_from: min_future_first.filter(|&f| f <= last_ts),
            ..SegmentValidation::default()
        };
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

        // Reject out-of-order or duplicate timestamps inside the same segment.
        if let Some(prev) = self.seg.prev_ts
            && record.ts <= prev
        {
            return Err(Unrestorable::Malformed {
                key: key.to_owned(),
                why: format!(
                    "redo segment timestamps not strictly ascending: ts={} after {}",
                    record.ts, prev
                ),
            }
            .into());
        }
        self.seg.prev_ts = Some(record.ts);
        if self.seg.first_ts.is_none() {
            self.seg.first_ts = Some(record.ts);
        }
        self.seg.last_ts = Some(record.ts);

        let mut seal_info: Option<(u64, redo::EpochMembers)> = None;
        for op in &record.ops {
            if let Op::EpochSeal { from_ts, members } = *op {
                if seal_info.is_some()
                    || record.ops.len() != 1
                    || (*flags & redo::FLAG_EPOCH_MEMBER) != 0
                    || from_ts >= record.ts
                {
                    return Err(Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: format!("malformed Op::EpochSeal record at ts={}", record.ts),
                    }
                    .into());
                }
                seal_info = Some((from_ts, members));
            }
        }

        if seal_info.is_none() {
            if let Some(sec) = meta.commit_sec {
                self.seg.min_sec = Some(self.seg.min_sec.map_or(sec, |m| m.min(sec)));
                self.seg.max_sec = Some(self.seg.max_sec.map_or(sec, |m| m.max(sec)));
            }
            if let Some(idx) = meta.raft_index {
                self.seg.min_idx = Some(self.seg.min_idx.map_or(idx, |m| m.min(idx)));
                self.seg.max_idx = Some(self.seg.max_idx.map_or(idx, |m| m.max(idx)));
            }
        }

        if record.ts <= self.snap_ts {
            if seal_info.is_none() {
                let hdr_len = redo::header_total_len(*flags);
                let hdr = rec_bytes
                    .get(..hdr_len)
                    .ok_or_else(|| Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: "encoded redo header truncated".to_owned(),
                    })?;
                let digest = redo::record_digest_bytes(hdr);
                if let Some(&(existing_digest, _)) = self.pre_snap_digests.get(&record.ts) {
                    if existing_digest != digest {
                        return Err(Unrestorable::Malformed {
                            key: key.to_owned(),
                            why: format!(
                                "overlapping pre-snap redo record digest differs at ts={}",
                                record.ts
                            ),
                        }
                        .into());
                    }
                } else {
                    let entry_bytes = u64::try_from(std::mem::size_of::<(u64, u64, Charge)>())?;
                    let charge = self.memory.take(Use::Chunks, entry_bytes).map_err(|_| {
                        anyhow::Error::from(Unrestorable::SegmentPastRoom {
                            key: key.to_owned(),
                        })
                    })?;
                    self.pre_snap_digests.insert(record.ts, (digest, charge));
                }
            }
            return Ok(());
        }

        if record.ts <= self.last_ts {
            // Overlapping retried segment: verify SHA-256 identity against the staged record
            // digest (charged to `Use::Chunks`, zero uncharged allocation or extra disk read).
            let Some((expected_digest, _)) = self.overlap_digests.get(&record.ts) else {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: format!(
                        "overlapping redo segment contains unexpected ts={} <= {}",
                        record.ts, self.last_ts
                    ),
                }
                .into());
            };
            let actual_digest: [u8; 32] = Sha256::digest(rec_bytes).into();
            if &actual_digest != expected_digest {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: format!(
                        "overlapping redo segment payload differs at ts={}",
                        record.ts
                    ),
                }
                .into());
            }
            return Ok(());
        }

        // Write the authenticated record bytes verbatim (preserving serial, 0-op Raft metadata,
        // `FLAG_EPOCH_MEMBER`, `FLAG_LZ4`, and authentic `Op::EpochSeal` records faithfully).
        let hdr_len = redo::header_total_len(*flags);
        let hdr = rec_bytes
            .get(..hdr_len)
            .ok_or_else(|| Unrestorable::Malformed {
                key: key.to_owned(),
                why: "encoded redo header truncated".to_owned(),
            })?;
        let digest = redo::record_digest_bytes(hdr);

        let mut staged_wire: Option<Vec<u8>> = None;
        if let Some((from_ts, members)) = seal_info {
            if from_ts > self.verified_durable_ts {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: format!(
                        "Op::EpochSeal(from_ts={from_ts}, ts={}) leaves unverified gap after {}",
                        record.ts, self.verified_durable_ts
                    ),
                }
                .into());
            }
            // Unconditionally enforce exact engine `redo::seal_holds` rules against checkpoint
            // `t = self.snap_ts` so torn/mismatched seals NEVER slip past staging into silent
            // engine tail truncation (`AC-T1.12.4`). When an authentic seal spans `self.snap_ts`
            // (a pre-existing or cut-recovered mid-epoch base), cryptographically prove
            // `pre_snap_bridge.join(total_staged_tally) == want` and stage a re-anchored seal at
            // `self.snap_ts` (mirroring `ship.rs::build_verified_seal_wire`).
            let (floor, bridge_from, want) = if self.snap_ts >= members.split_ts {
                (self.snap_ts, members.split_ts, Some(members.above))
            } else {
                (
                    members.floor.max(self.snap_ts),
                    members.floor,
                    join_tally(members.below, members.above),
                )
            };
            let Some(want) = want else {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: format!("Op::EpochSeal ts={} member tally overflows", record.ts),
                }
                .into());
            };
            let got = if floor == self.verified_durable_ts {
                self.pending_epoch_tally
            } else if floor == self.snap_ts {
                self.total_staged_tally
            } else if floor > self.verified_durable_ts {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: format!(
                        "Op::EpochSeal ts={} floor {floor} exceeds verified durable ts {}",
                        record.ts, self.verified_durable_ts
                    ),
                }
                .into());
            } else {
                let prefix = self.tally_staged_range(key, floor, self.verified_durable_ts)?;
                join_tally(prefix, self.pending_epoch_tally).ok_or_else(|| {
                    Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: format!("Op::EpochSeal ts={} staged tally overflows", record.ts),
                    }
                })?
            };
            if got != want {
                let bridged_ok = if floor == self.snap_ts && bridge_from < self.snap_ts {
                    let pre_bridge = self.tally_pre_snap_range(key, bridge_from)?;
                    pre_bridge.count > 0
                        && join_tally(pre_bridge, self.total_staged_tally) == Some(want)
                } else {
                    false
                };
                if !bridged_ok {
                    return Err(Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: format!(
                            "Op::EpochSeal ts={} member tally disagrees with staged epoch records",
                            record.ts
                        ),
                    }
                    .into());
                }
                staged_wire = Some(
                    redo::encode(
                        record.ts,
                        &[Op::EpochSeal {
                            from_ts: from_ts.max(self.snap_ts),
                            members: redo::EpochMembers {
                                floor: self.snap_ts,
                                split_ts: self.snap_ts,
                                below: Tally::default(),
                                above: self.total_staged_tally,
                            },
                        }],
                    )
                    .map_err(|e| {
                        anyhow::anyhow!("re-anchoring Op::EpochSeal ts={}: {e}", record.ts)
                    })?,
                );
            }
            self.verified_durable_ts = record.ts;
            self.pending_epoch_count = 0;
            self.pending_epoch_tally = Tally::default();
        } else {
            self.total_staged_tally.count = self
                .total_staged_tally
                .count
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("staged redo total tally count overflows"))?;
            self.total_staged_tally.digest ^= digest;
            if (*flags & redo::FLAG_EPOCH_MEMBER) == 0
                && self.pending_epoch_count == 0
                && record.ts == self.verified_durable_ts.saturating_add(1)
            {
                self.verified_durable_ts = record.ts;
            } else {
                self.pending_epoch_count = self.pending_epoch_count.saturating_add(1);
                self.pending_epoch_tally.count = self
                    .pending_epoch_tally
                    .count
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("staged redo tally count overflows"))?;
                self.pending_epoch_tally.digest ^= digest;
            }
            self.record_cut_progress(key, record.ts, *meta)?;
        }

        let write_bytes = staged_wire.as_deref().unwrap_or(rec_bytes);
        let write_offset = self.offset;
        self.disk
            .write_sync(File::Redo { lane: 0, turn: 0 }, write_offset, write_bytes)
            .map_err(|e| anyhow::anyhow!("staging redo record ts={}: {e}", record.ts))?;
        self.offset = self
            .offset
            .saturating_add(u64::try_from(write_bytes.len())?);
        if self
            .seg
            .retain_overlap_from
            .is_some_and(|floor| record.ts >= floor)
        {
            let entry_bytes = u64::try_from(std::mem::size_of::<(u64, [u8; 32], Charge)>())?;
            let charge = self.memory.take(Use::Chunks, entry_bytes).map_err(|_| {
                anyhow::Error::from(Unrestorable::SegmentPastRoom {
                    key: key.to_owned(),
                })
            })?;
            let sha: [u8; 32] = Sha256::digest(rec_bytes).into();
            self.overlap_digests.insert(record.ts, (sha, charge));
        }
        self.last_ts = record.ts;
        Ok(())
    }

    fn tally_pre_snap_range(&self, key: &str, after_ts: u64) -> anyhow::Result<Tally> {
        let mut tally = Tally::default();
        for (_, &(digest, _)) in self.pre_snap_digests.range((
            std::ops::Bound::Excluded(after_ts),
            std::ops::Bound::Included(self.snap_ts),
        )) {
            tally.count = tally
                .count
                .checked_add(1)
                .ok_or_else(|| Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: "pre-snap bridge tally count overflows".to_owned(),
                })?;
            tally.digest ^= digest;
        }
        Ok(tally)
    }

    fn record_cut_progress(&mut self, key: &str, ts: u64, meta: CommitMeta) -> anyhow::Result<()> {
        if self.cut_trimmed {
            return Ok(());
        }
        match self.cut {
            RecoveryCut::All => {
                self.last_cut_commit_ts = ts;
                if let Some(idx) = meta.raft_index {
                    self.last_cut_raft_index = Some(idx);
                }
            }
            RecoveryCut::CommitTs(cut_ts) => {
                if ts <= cut_ts {
                    self.last_cut_commit_ts = ts;
                    if let Some(idx) = meta.raft_index {
                        self.last_cut_raft_index = Some(idx);
                    }
                } else {
                    self.cut_trimmed = true;
                }
            }
            RecoveryCut::CommitSec(target_sec) => {
                let Some(sec) = meta.commit_sec else {
                    return Err(Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: format!("redo commit ts={ts} lacks commit_sec metadata"),
                    }
                    .into());
                };
                if sec <= target_sec {
                    self.last_cut_commit_ts = ts;
                } else {
                    self.cut_trimmed = true;
                }
            }
            RecoveryCut::RaftIndex(target_idx) => {
                let Some(idx) = meta.raft_index else {
                    return Err(Unrestorable::Malformed {
                        key: key.to_owned(),
                        why: format!("redo commit ts={ts} lacks raft_index metadata"),
                    }
                    .into());
                };
                if idx <= target_idx {
                    self.last_cut_commit_ts = ts;
                    self.last_cut_raft_index = Some(idx);
                } else {
                    self.cut_trimmed = true;
                }
            }
        }
        Ok(())
    }

    /// Computes the exact non-seal `Tally` over already-staged records in `(after_ts, through_ts]`
    /// directly from staging `File::Redo { lane: 0, turn: 0 }` using fixed stack buffers (`O(1)`
    /// RAM, zero heap allocations).
    fn tally_staged_range(
        &self,
        key: &str,
        after_ts: u64,
        through_ts: u64,
    ) -> anyhow::Result<Tally> {
        const SEAL_OP_RAW_LEN: u32 = 69;
        const MAX_SEAL_REC_BYTES: usize = MAX_HEAD_V2 + 69;
        let mut tally = Tally::default();
        let mut off = 0u64;
        let mut hdr_buf = [0u8; MAX_HEAD_V2];
        let mut seal_buf = [0u8; MAX_SEAL_REC_BYTES];
        while off < self.offset {
            let rem = self.offset.saturating_sub(off);
            let want = usize::try_from(rem).unwrap_or(MAX_HEAD_V2).min(MAX_HEAD_V2);
            let Some(hdr_dst) = hdr_buf.get_mut(..want) else {
                break;
            };
            let n = self
                .disk
                .read_at(File::Redo { lane: 0, turn: 0 }, off, hdr_dst)
                .map_err(|e| anyhow::anyhow!("reading staged redo header at offset {off}: {e}"))?;
            if n < HEAD_V2 {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: "truncated staged redo record header".to_owned(),
                }
                .into());
            }
            let flags = hdr_buf.get(4).copied().unwrap_or(0);
            let hdr_len = redo::header_total_len(flags);
            if n < hdr_len {
                return Err(Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: "truncated staged redo extended header".to_owned(),
                }
                .into());
            }
            let op_count = hdr_buf
                .get(5..9)
                .and_then(|s| s.try_into().ok())
                .map_or(0, u32::from_le_bytes);
            let raw_len = hdr_buf
                .get(9..13)
                .and_then(|s| s.try_into().ok())
                .map_or(0, u32::from_le_bytes);
            let body_len = hdr_buf
                .get(13..17)
                .and_then(|s| s.try_into().ok())
                .map_or(0, u32::from_le_bytes);
            let ts = hdr_buf
                .get(17..25)
                .and_then(|s| s.try_into().ok())
                .map_or(0, u64::from_le_bytes);
            let total_len = hdr_len
                .checked_add(usize::try_from(body_len)?)
                .ok_or_else(|| Unrestorable::Malformed {
                    key: key.to_owned(),
                    why: "staged redo record length overflows".to_owned(),
                })?;
            let total_u64 = u64::try_from(total_len)?;

            if ts > through_ts {
                break;
            }
            if ts > after_ts {
                let is_seal = if op_count == 1
                    && raw_len == SEAL_OP_RAW_LEN
                    && total_len <= MAX_SEAL_REC_BYTES
                {
                    if let Some(rec_dst) = seal_buf.get_mut(..total_len) {
                        let rn = self
                            .disk
                            .read_at(File::Redo { lane: 0, turn: 0 }, off, rec_dst)
                            .map_err(|e| {
                                anyhow::anyhow!("reading staged redo seal at offset {off}: {e}")
                            })?;
                        rn == total_len
                            && redo::decode_spans_with_meta(rec_dst).is_ok_and(|spans| {
                                spans.first().is_some_and(|(r, _, _, _)| {
                                    r.ops.iter().any(|op| matches!(op, Op::EpochSeal { .. }))
                                })
                            })
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !is_seal && let Some(hdr) = hdr_buf.get(..hdr_len) {
                    tally.count = tally
                        .count
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("staged range tally count overflows"))?;
                    tally.digest ^= redo::record_digest_bytes(hdr);
                }
            }
            off = off.saturating_add(total_u64);
        }
        Ok(tally)
    }

    fn end_segment(
        &self,
        key: &str,
        seg_key: &RedoSegmentKey,
        head: &RedoSegmentHead,
    ) -> anyhow::Result<()> {
        validate_segment_head(key, self.mode, seg_key, head, &self.seg)
    }

    fn finish(self) -> anyhow::Result<StagedCut> {
        if self.pending_epoch_count > 0 || self.verified_durable_ts < self.last_ts {
            return Err(Unrestorable::Short {
                generation: self.gen_id,
                archived: self.last_ts,
                replayed: self.verified_durable_ts,
            }
            .into());
        }
        if self.offset > 0 {
            self.disk
                .sync(File::Redo { lane: 0, turn: 0 })
                .map_err(|e| anyhow::anyhow!("syncing staged redo file: {e}"))?;
        }
        let cut_trimmed = self.cut_trimmed
            || matches!(self.cut, RecoveryCut::CommitTs(cut_ts) if self.verified_durable_ts > cut_ts);
        let expected_ts = if cut_trimmed {
            self.last_cut_commit_ts
        } else {
            self.verified_durable_ts
        };
        Ok(StagedCut {
            expected_ts,
            expected_raft_index: self.last_cut_raft_index,
        })
    }
}

/// Runs [`Storage::open_recovering_through`] directly when unpaced, or bridged via an unwind-safe
/// rendezvous channel inside `std::thread::scope` when `pace.paced()` is true so `RecoveryPaceHook`
/// drives any `&mut dyn Pace` (including `Stopped` cancellation and panics, `T-T1.12.C8`) with zero
/// `unsafe`.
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
    let mut pace_err: Option<anyhow::Error> = None;
    let recovered_res = std::thread::scope(|scope| {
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

        // Scope `req_rx`, `ack_tx`, and an unwind guard strictly inside this block so a panic
        // inside `pace` closes `ack_tx` BEFORE `std::thread::scope` joins `handle` (never
        // deadlocking the worker on `ack_rx.recv()`).
        {
            struct AbortOnDrop(Arc<AtomicBool>);
            impl Drop for AbortOnDrop {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::Release);
                }
            }
            let _abort_guard = AbortOnDrop(aborted);
            let req_rx = req_rx;
            let ack_tx = ack_tx;
            while let Ok(rec_bytes) = req_rx.recv() {
                if pace_err.is_none()
                    && let Err(e) = pace.done(None, rec_bytes).and_then(|()| pace.ready())
                {
                    pace_err = Some(e);
                }
                let keep_going = pace_err.is_none();
                let _ = ack_tx.send(keep_going);
            }
        }
        handle.join()
    });

    if let Some(err) = pace_err {
        return Err(err);
    }
    let storage = match recovered_res {
        Ok(Ok(storage)) => storage,
        Ok(Err(e)) => return Err(anyhow::anyhow!("exact-cut recovery failed: {e}")),
        Err(_) => anyhow::bail!("exact-cut recovery worker thread panicked"),
    };
    pace.done(None, 0)?;
    Ok(storage)
}

/// Bytes moved per paced digest step, derived from `blobs.object_max()` (`no-picked-constants`).
pub(super) fn digest_step_bytes(blobs: &dyn Blobs) -> u64 {
    u64::try_from(blobs.object_max()).unwrap_or(u64::MAX)
}
