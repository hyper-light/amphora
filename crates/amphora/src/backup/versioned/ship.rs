//! Online redo record shipper and base coordinator for `Versioned` storage
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; `AC-T1.12.1`, `AC-T1.12.4`, `T-T1.12.D2`).
//!
//! Ships seal-validated committed redo records in memory-budgeted (`Use::Chunks`) SHA-256-sealed
//! segments, detects `Storage::storage_gen()` transitions explicitly (`Link::Gap` + forcing a fresh
//! base export on the new generation), enforces strict monotonic immutability on replicated
//! [`PitrClose`] markers, and advances [`RedoFloorPin`] strictly AFTER durable object puts.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use amphora_api::blobs::{BlobRefusal, Blobs};
use amphora_engine::storage::versioned::redo::{
    self, CommitMeta, EpochMembers, Op, RedoFloorPin, RedoRecordEntry, Tally,
};
use amphora_engine::storage::versioned::switch::{DurableFence, Storage};

use super::super::plan::{Link, Unrestorable};
use super::super::ship::Shipped;
use super::base::{BaseExportArgs, GenerationSwapped, create_idempotent, export_base_to_blobs};
use super::format::{
    ARCHIVE_FORMAT, DialectKind, LIST_PAGE, Manifest, PitrCloseRecord, RedoSegment, ThroughRecord,
    decode_manifest, decode_pitr_close, encode, segment_overhead,
};
use super::plan::{BaseKey, PitrCloseKey, RedoSegmentKey, ThroughKey, cover};
use super::{ArchiveMode, PitrClose, SecClock};
use crate::memory::{Budget as Memory, Charge, Use};

/// Configuration for opening a [`VersionedShipper`].
pub struct VersionedShipperConfig {
    pub prefix: String,
    pub mode: ArchiveMode,
    /// Optional explicit SQL dialect; inferred from [`HeaderMetadata::pg_next_oid`] when `None`.
    pub dialect: Option<DialectKind>,
    /// Standalone wall clock in Unix seconds (used for standalone `through` watermarks).
    pub clock: Option<SecClock>,
    /// Memory budget governing chunk and segment shipping (`Use::Chunks`).
    pub memory: Arc<Memory>,
}

/// Lists all keys and sizes under `prefix` in lexicographical order, stopping at `until`.
pub(super) fn list_all(
    blobs: &dyn Blobs,
    prefix: &str,
    until: Instant,
) -> anyhow::Result<Vec<(String, u64)>> {
    let mut all = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = blobs.list(prefix, after.as_deref(), LIST_PAGE, until)?;
        after = page.objects.last().map(|(k, _)| k.clone());
        all.extend(page.objects);
        if !page.truncated || after.is_none() {
            return Ok(all);
        }
        if Instant::now() >= until {
            return Err(BlobRefusal::Timeout.into());
        }
    }
}

/// Online backup shipper for one `Versioned` [`Storage`].
pub struct VersionedShipper {
    prefix: String,
    mode: ArchiveMode,
    dialect: Option<DialectKind>,
    clock: Option<SecClock>,
    memory: Arc<Memory>,
    active_gen_id: u64,
    shipped_ts: u64,
    redo_pin: Option<RedoFloorPin>,
    last_commit_sec: u64,
    last_raft_index: u64,
    archived_through: u64,
    through_key: Option<String>,
    last_pitr_close: Option<PitrClose>,
    next_base_id: u64,
    latest_base: Option<Manifest>,
    redo_bytes_since_base: u64,
    pending_link: Option<Link>,
    pending_unknown_from: Option<u64>,
    needs_base: bool,
}

impl VersionedShipper {
    /// Opens a shipper on `storage`, reconstructing its cursor from existing objects under
    /// `config.prefix` so restarts and reruns resume cleanly (`safe-to-rerun`).
    pub fn open(
        config: VersionedShipperConfig,
        storage: &Storage,
        blobs: &dyn Blobs,
        until: Instant,
    ) -> anyhow::Result<Self> {
        let cur_gen = storage.storage_gen();
        let mut bases: Vec<(BaseKey, String)> = Vec::new();
        for (key, _) in list_all(blobs, &format!("{}/v2/base/", config.prefix), until)? {
            bases.push((BaseKey::parse(&config.prefix, &key)?, key));
        }
        let next_base_id = bases
            .iter()
            .map(|(b, _)| b.id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let latest_base = if let Some((_, key)) = bases
            .iter()
            .max_by_key(|(b, _)| (b.gen_id, b.snap_ts, b.id))
        {
            Some(decode_manifest(key, &blobs.get(key, until)?)?)
        } else {
            None
        };

        let mut listed_segs: Vec<(RedoSegmentKey, u64)> = Vec::new();
        for (key, size) in list_all(blobs, &format!("{}/v2/redo/", config.prefix), until)? {
            listed_segs.push((RedoSegmentKey::parse(&config.prefix, &key)?, size));
        }
        let seg_keys_only: Vec<RedoSegmentKey> =
            listed_segs.iter().map(|(s, _)| s.clone()).collect();
        let covered: Vec<(RedoSegmentKey, u64)> = cover(&seg_keys_only)
            .into_iter()
            .filter_map(|i| listed_segs.get(i).cloned())
            .collect();

        let mut through_marks = Vec::new();
        for (key, _) in list_all(blobs, &format!("{}/v2/through/", config.prefix), until)? {
            through_marks.push((ThroughKey::parse(&config.prefix, &key)?, key));
        }

        let mut pitr_closes = Vec::new();
        for (key, _) in list_all(blobs, &format!("{}/v2/pitr/", config.prefix), until)? {
            let parsed = PitrCloseKey::parse(&config.prefix, &key)?;
            let decoded = decode_pitr_close(&key, &blobs.get(&key, until)?)?;
            if decoded.close != parsed.close {
                return Err(Unrestorable::Malformed {
                    key,
                    why: "pitr close payload disagrees with key".to_owned(),
                }
                .into());
            }
            pitr_closes.push(parsed.close);
        }
        super::plan::validate_pitr_closes(&pitr_closes)?;
        let last_pitr_close = pitr_closes.last().copied();

        let archive_latest_gen = covered
            .iter()
            .map(|(s, _)| s.gen_id)
            .chain(latest_base.iter().map(|b| b.gen_id))
            .max();

        let (
            shipped_ts,
            last_commit_sec,
            last_raft_index,
            archived_through,
            through_key,
            pending_link,
            needs_base,
            redo_bytes_since_base,
        ) = match archive_latest_gen {
            None => (0, 0, 0, 0, None, None, true, 0),
            Some(arch_gen) if arch_gen == cur_gen => {
                // Reconstruct durable shipping cursors strictly from closed (`!open_epoch`)
                // segments so a restart after a mid-epoch crash re-ships the open epoch from the
                // pre-epoch floor (`safe-to-rerun`, `create_idempotent` deduplicates partial ones).
                let seg_last_ts = covered
                    .iter()
                    .filter(|(s, _)| s.gen_id == cur_gen && !s.open_epoch)
                    .map(|(s, _)| s.last_ts)
                    .max()
                    .unwrap_or(0);
                let base_snap_ts = latest_base
                    .as_ref()
                    .filter(|b| b.gen_id == cur_gen)
                    .map_or(0, |b| b.snap_ts);
                let shipped = seg_last_ts.max(base_snap_ts);
                let last_sec = covered
                    .iter()
                    .filter(|(s, _)| {
                        s.gen_id == cur_gen && !s.open_epoch && s.mode == ArchiveMode::Standalone
                    })
                    .filter_map(|(s, _)| s.marks.map(|(_, hi)| hi))
                    .max()
                    .unwrap_or(0)
                    .max(
                        latest_base
                            .as_ref()
                            .filter(|b| b.gen_id == cur_gen)
                            .and_then(|b| b.snap_commit_sec)
                            .unwrap_or(0),
                    );
                let last_idx = covered
                    .iter()
                    .filter(|(s, _)| {
                        s.gen_id == cur_gen && !s.open_epoch && s.mode == ArchiveMode::Replicated
                    })
                    .filter_map(|(s, _)| s.marks.map(|(_, hi)| hi))
                    .max()
                    .unwrap_or(0)
                    .max(
                        latest_base
                            .as_ref()
                            .filter(|b| b.gen_id == cur_gen)
                            .and_then(|b| b.snap_raft_index)
                            .unwrap_or(0),
                    );
                let best_through_mark = through_marks
                    .iter()
                    .filter(|(m, _)| m.gen_id == cur_gen)
                    .max_by_key(|(m, _)| (m.last_ts, m.through));
                let archived_through = covered
                    .iter()
                    .filter(|(s, _)| s.gen_id == cur_gen && !s.open_epoch)
                    .map(|(s, _)| s.through)
                    .max()
                    .unwrap_or(0)
                    .max(best_through_mark.map_or(0, |(m, _)| m.through));
                let through_key = best_through_mark.map(|(_, k)| k.clone());
                let has_base_on_gen = latest_base.as_ref().is_some_and(|b| b.gen_id == cur_gen);
                let has_post_base_gap = covered.iter().any(|(s, _)| {
                    s.gen_id == cur_gen && s.link == Some(Link::Gap) && s.first_ts > base_snap_ts
                });
                let pending_link = if covered.iter().any(|(s, _)| {
                    s.gen_id == cur_gen
                        && s.open_epoch
                        && s.link == Some(Link::Gap)
                        && s.first_ts > shipped
                }) {
                    Some(Link::Gap)
                } else {
                    None
                };
                let redo_bytes_since_base = if has_base_on_gen {
                    covered
                        .iter()
                        .filter(|(s, _)| {
                            s.gen_id == cur_gen && !s.open_epoch && s.last_ts > base_snap_ts
                        })
                        .fold(0u64, |acc, (_, sz)| acc.saturating_add(*sz))
                } else {
                    0
                };
                (
                    shipped,
                    last_sec,
                    last_idx,
                    archived_through,
                    through_key,
                    pending_link,
                    !has_base_on_gen || has_post_base_gap,
                    redo_bytes_since_base,
                )
            }
            Some(_) => {
                // Storage moved to a newer generation while shipper was closed (`install_snapshot`).
                let ckpt_ts = storage
                    .durable_checkpoint_info_on_gen(cur_gen)
                    .ok()
                    .flatten()
                    .map_or(0, |c| c.checkpoint_ts);
                (ckpt_ts, 0, 0, 0, None, Some(Link::Gap), true, 0)
            }
        };

        let redo_pin = storage.pin_redo_floor_on_gen(cur_gen, shipped_ts.saturating_add(1));

        Ok(Self {
            prefix: config.prefix,
            mode: config.mode,
            dialect: config.dialect,
            clock: config.clock,
            memory: config.memory,
            active_gen_id: cur_gen,
            shipped_ts,
            redo_pin,
            last_commit_sec,
            last_raft_index,
            archived_through,
            through_key,
            last_pitr_close,
            next_base_id,
            latest_base,
            redo_bytes_since_base,
            pending_link,
            pending_unknown_from: None,
            needs_base,
        })
    }

    #[must_use]
    pub fn active_gen_id(&self) -> u64 {
        self.active_gen_id
    }

    #[must_use]
    pub fn shipped_ts(&self) -> u64 {
        self.shipped_ts
    }

    #[must_use]
    pub fn needs_base(&self) -> bool {
        self.needs_base
    }

    #[must_use]
    pub fn latest_base(&self) -> Option<&Manifest> {
        self.latest_base.as_ref()
    }

    #[must_use]
    pub fn redo_bytes_since_base(&self) -> u64 {
        self.redo_bytes_since_base
    }

    #[must_use]
    pub fn last_pitr_close(&self) -> Option<PitrClose> {
        self.last_pitr_close
    }

    /// Marks an ambiguous standalone commit range starting at `unknown_from_sec` so the next
    /// shipped segment carries it and cuts inside that range refuse [`Unrestorable::Inexact`].
    pub fn mark_unknown_from(&mut self, unknown_from_sec: u64) {
        self.pending_unknown_from = Some(
            self.pending_unknown_from
                .map_or(unknown_from_sec, |u| u.min(unknown_from_sec)),
        );
    }

    fn current_sec(&self, storage: &Storage) -> u64 {
        let wall = self.clock.as_ref().map_or(0, |c| c());
        wall.max(storage.latest_commit_sec())
            .max(self.last_commit_sec)
    }

    /// Detects a generation swap (`install_snapshot`) on `storage`, marking `Link::Gap` and forcing
    /// a fresh logical base export on the new generation so redo records never splice across
    /// mismatched generations.
    fn sync_generation(&mut self, storage: &Storage) -> bool {
        let cur_gen = storage.storage_gen();
        if cur_gen == self.active_gen_id {
            return false;
        }
        let ckpt_ts = storage
            .durable_checkpoint_info_on_gen(cur_gen)
            .ok()
            .flatten()
            .map_or(0, |c| c.checkpoint_ts);
        self.active_gen_id = cur_gen;
        self.shipped_ts = ckpt_ts;
        self.last_commit_sec = 0;
        self.last_raft_index = 0;
        self.archived_through = 0;
        self.through_key = None;
        self.pending_link = Some(Link::Gap);
        self.needs_base = true;
        self.redo_pin = storage.pin_redo_floor_on_gen(cur_gen, ckpt_ts.saturating_add(1));
        true
    }

    /// Exports a tear-free online base snapshot of `storage` into `blobs`, pinning the redo floor
    /// on the exported generation before releasing the previous pin.
    ///
    /// When an unbroken prior base and cursor already exist on `active_gen_id`, this NEVER
    /// advances `shipped_ts` or `redo_pin` past unshipped commits so every second between Base 1
    /// and Base 2 remains restorable (`AC-T1.12.1`, `AC-T1.12.4`). On a concurrent generation swap
    /// (`install_snapshot`), aborts before publishing any manifest, advances `next_base_id`, syncs
    /// to the new generation with `needs_base = true`, and returns a retryable error.
    pub fn export_base(
        &mut self,
        storage: &Storage,
        blobs: &dyn Blobs,
        memory_cap: usize,
        until: Instant,
    ) -> anyhow::Result<Manifest> {
        let _ = self.sync_generation(storage);
        let base_id = self.next_base_id;
        let exported = match export_base_to_blobs(
            storage,
            BaseExportArgs {
                prefix: &self.prefix,
                base_id,
                mode: self.mode,
                dialect_override: self.dialect,
                memory_cap,
                memory: &self.memory,
                blobs,
                until,
            },
        ) {
            Ok(exported) => exported,
            Err(err) => {
                // Consume `base_id` so any partially uploaded chunks cannot collide with the next
                // base export on retry (`safe-to-rerun`).
                self.next_base_id = self.next_base_id.saturating_add(1);
                if err.downcast_ref::<GenerationSwapped>().is_some() {
                    let _ = self.sync_generation(storage);
                }
                return Err(err);
            }
        };
        self.next_base_id = self.next_base_id.saturating_add(1);
        let gen_id = exported.manifest.gen_id;
        let snap_ts = exported.manifest.snap_ts;
        if gen_id == self.active_gen_id {
            let bridges_start_or_gap = self.needs_base
                || self.latest_base.as_ref().is_none_or(|b| b.gen_id != gen_id)
                || self.pending_link == Some(Link::Gap);
            if bridges_start_or_gap {
                if snap_ts > self.shipped_ts {
                    self.shipped_ts = snap_ts;
                }
                if let Some(sec) = exported.manifest.snap_commit_sec {
                    self.last_commit_sec = self.last_commit_sec.max(sec);
                }
                if let Some(idx) = exported.manifest.snap_raft_index {
                    self.last_raft_index = self.last_raft_index.max(idx);
                }
                self.redo_pin = Some(exported.redo_pin);
                self.pending_link = None;
                self.needs_base = false;
            } else if self.redo_pin.is_none() {
                self.redo_pin =
                    storage.pin_redo_floor_on_gen(gen_id, self.shipped_ts.saturating_add(1));
            }
            self.redo_bytes_since_base = 0;
        }
        let manifest = exported.manifest;
        self.latest_base = Some(manifest.clone());
        let _ = self.sync_generation(storage);
        Ok(manifest)
    }

    /// Ships all seal-validated committed durable redo records past `self.shipped_ts` in
    /// memory-budgeted SHA-256-sealed segments, advancing the [`RedoFloorPin`] only after durable
    /// `Blobs::create` calls.
    pub fn ship(
        &mut self,
        storage: &Storage,
        blobs: &dyn Blobs,
        until: Instant,
    ) -> anyhow::Result<Shipped> {
        let _ = self.sync_generation(storage);
        let gen_id = self.active_gen_id;

        // Sample wall clock BEFORE reading `latest_published` and committed redo records so
        // standalone `ThroughKey` can never seal past an unflushed (`Deferred`) or concurrent
        // commit (`T-T1.12.D2`).
        let now_before_sec = self.current_sec(storage);
        let latest_published_before = storage.latest_published();
        let durable_before = storage.durable_published();

        let records =
            match storage.read_committed_redo_records(self.shipped_ts, Some(durable_before)) {
                Ok(recs) => recs,
                Err(amphora_engine::LimboError::InvalidArgument(_)) => {
                    // Pre-checkpoint redo history was truncated before a pin covered `self.shipped_ts`.
                    // Refuse silently splicing; record a gap and force a fresh base export.
                    self.pending_link = Some(Link::Gap);
                    self.needs_base = true;
                    self.shipped_ts = durable_before;
                    self.redo_pin =
                        storage.pin_redo_floor_on_gen(gen_id, durable_before.saturating_add(1));
                    return Ok(Shipped::default());
                }
                Err(e) => return Err(anyhow::anyhow!("reading committed redo records: {e}")),
            };

        // Re-verify generation didn't swap concurrently while reading redo segments.
        if storage.storage_gen() != gen_id {
            let _ = self.sync_generation(storage);
            return Ok(Shipped::default());
        }

        let shipped = if records.is_empty() {
            Shipped::default()
        } else {
            self.ship_records(storage, blobs, gen_id, durable_before, &records, until)?
        };

        let caught_up_through_before = self.shipped_ts >= latest_published_before
            || records.is_empty()
            || records
                .last()
                .is_some_and(|e| self.shipped_ts >= e.record.ts);
        if self.mode == ArchiveMode::Standalone
            && !self.needs_base
            && storage.storage_gen() == gen_id
            && durable_before >= latest_published_before
            && caught_up_through_before
        {
            let whole_through = now_before_sec.saturating_sub(1);
            if whole_through > self.archived_through {
                self.write_through_mark(blobs, whole_through, until)?;
            }
        }

        Ok(shipped)
    }

    /// Ships any pending durable redo records AND seals the archive as whole through the current
    /// second (used when a standalone database goes quiet or shuts down, `T-T1.12.D2`).
    pub fn ship_final_through(
        &mut self,
        storage: &Storage,
        blobs: &dyn Blobs,
        until: Instant,
    ) -> anyhow::Result<Shipped> {
        let _ = self.sync_generation(storage);
        let gen_id = self.active_gen_id;
        let latest_ts = storage.latest_published();
        if storage.durable_published() < latest_ts {
            storage
                .wait_durable_fence(DurableFence::new(gen_id, latest_ts))
                .map_err(|e| {
                    anyhow::anyhow!("waiting for durable flush before final through mark: {e}")
                })?;
        }
        let mut shipped = self.ship(storage, blobs, until)?;
        if self.mode == ArchiveMode::Standalone
            && !self.needs_base
            && storage.storage_gen() == self.active_gen_id
        {
            let final_sec = self.current_sec(storage);
            let cur_latest = storage.latest_published();
            if storage.durable_published() < cur_latest {
                storage
                    .wait_durable_fence(DurableFence::new(self.active_gen_id, cur_latest))
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "waiting for trailing durable flush before final through mark: {e}"
                        )
                    })?;
            }
            if self.shipped_ts < cur_latest {
                let extra = self.ship(storage, blobs, until)?;
                shipped.segments = shipped.segments.saturating_add(extra.segments);
                shipped.bytes = shipped.bytes.saturating_add(extra.bytes);
            }
            let cur_durable = storage.durable_published();
            if !self.needs_base
                && storage.storage_gen() == self.active_gen_id
                && cur_durable >= cur_latest
                && final_sec > self.archived_through
            {
                let caught_up = if self.shipped_ts >= cur_latest {
                    true
                } else {
                    match storage.read_committed_redo_records(self.shipped_ts, Some(cur_durable)) {
                        Ok(recs) => recs.is_empty(),
                        Err(amphora_engine::LimboError::InvalidArgument(_)) => {
                            self.pending_link = Some(Link::Gap);
                            self.needs_base = true;
                            self.shipped_ts = cur_durable;
                            self.redo_pin = storage.pin_redo_floor_on_gen(
                                self.active_gen_id,
                                cur_durable.saturating_add(1),
                            );
                            false
                        }
                        Err(e) => {
                            return Err(anyhow::anyhow!(
                                "verifying trailing redo records before final through mark: {e}"
                            ));
                        }
                    }
                };
                if caught_up && !self.needs_base && storage.storage_gen() == self.active_gen_id {
                    self.write_through_mark(blobs, final_sec, until)?;
                }
            }
        }
        Ok(shipped)
    }

    /// Records a quorum-committed replicated [`PitrClose`] marker in the archive (`§1.5`):
    /// 1. Enforces strict monotonic immutability (`closed_sec` strictly increases, `up_to_index`
    ///    never regresses; identical retries are idempotent).
    /// 2. Ensures all applied commits up through `close.up_to_index` are durable and shipped
    ///    before advancing the replicated `ThroughKey` watermark.
    /// 3. Never folds unshipped `storage.latest_raft_index()` into `ThroughKey`.
    pub fn record_pitr_close(
        &mut self,
        storage: &Storage,
        close: PitrClose,
        blobs: &dyn Blobs,
        until: Instant,
    ) -> anyhow::Result<()> {
        if self.mode != ArchiveMode::Replicated {
            anyhow::bail!("PitrClose can only be recorded on a Replicated archive");
        }
        if let Some(prev) = self.last_pitr_close {
            if prev == close {
                return Ok(());
            }
            if close.closed_sec <= prev.closed_sec {
                anyhow::bail!(
                    "PitrClose closed_sec {} must strictly exceed immutable closed_sec {}",
                    close.closed_sec,
                    prev.closed_sec
                );
            }
            if close.up_to_index < prev.up_to_index {
                anyhow::bail!(
                    "PitrClose up_to_index {} regressed below {}",
                    close.up_to_index,
                    prev.up_to_index
                );
            }
        }

        let _ = self.sync_generation(storage);
        let gen_id = self.active_gen_id;
        if self.last_raft_index < close.up_to_index {
            let latest_ts = storage.latest_published();
            if storage.durable_published() < latest_ts {
                storage
                    .wait_durable_fence(DurableFence::new(gen_id, latest_ts))
                    .map_err(|e| {
                        anyhow::anyhow!("flushing durable commits before PitrClose: {e}")
                    })?;
            }
        }

        let _ = self.ship(storage, blobs, until)?;

        let record = PitrCloseRecord {
            format: ARCHIVE_FORMAT,
            gen_id: self.active_gen_id,
            close,
        };
        let key = PitrCloseKey { close }.key(&self.prefix);
        let bytes = encode(&record)?;
        match blobs.create(&key, &bytes, until) {
            Ok(()) => {}
            Err(BlobRefusal::Exists(_)) => {
                // `PitrClose` is a generation-independent Raft-log invariant (`restore.rs`
                // validates `decoded.close == parsed.close`), so retrying an identical close
                // after an `install_snapshot` generation swap is idempotent (`safe-to-rerun`).
                let existing = blobs.get(&key, until)?;
                let decoded = decode_pitr_close(&key, &existing)?;
                if decoded.close != close {
                    anyhow::bail!("versioned archive object {key} exists and differs");
                }
            }
            Err(e) => return Err(e.into()),
        }

        let same_gen = storage.storage_gen() == self.active_gen_id;
        let cur_latest_ts = storage.latest_published();
        let cur_durable_ts = storage.durable_published();
        let cur_latest_idx = storage.latest_raft_index().unwrap_or(0);
        let all_up_to_shipped = self.last_raft_index >= close.up_to_index
            || (same_gen
                && cur_durable_ts >= cur_latest_ts
                && self.shipped_ts >= cur_latest_ts
                && cur_latest_idx <= close.up_to_index);
        if !self.needs_base && same_gen && all_up_to_shipped {
            let covered_index = self.last_raft_index.max(close.up_to_index);
            if covered_index > self.archived_through {
                self.write_through_mark(blobs, covered_index, until)?;
            }
        }
        self.last_pitr_close = Some(close);
        Ok(())
    }

    fn ship_records(
        &mut self,
        storage: &Storage,
        blobs: &dyn Blobs,
        gen_id: u64,
        durable_cap: u64,
        records: &[RedoRecordEntry],
        until: Instant,
    ) -> anyhow::Result<Shipped> {
        let _stream = self.memory.stream(Use::Chunks);
        let stream_room = self.memory.stream_room(Use::Chunks)?;
        // `encode` holds raw payload + sealed output simultaneously (`<= 2 * max_sealed`), while
        // `blobs.object_max()` caps the sealed object itself (never halved when RAM exceeds it).
        let max_sealed_u64 = stream_room
            .checked_div(2)
            .unwrap_or(0)
            .min(u64::try_from(blobs.object_max())?);
        let max_sealed = usize::try_from(max_sealed_u64)?;
        let sample = RedoSegment {
            format: ARCHIVE_FORMAT,
            mode: self.mode,
            gen_id,
            first_ts: u64::MAX,
            last_ts: u64::MAX,
            min_commit_sec: Some(u64::MAX),
            max_commit_sec: Some(u64::MAX),
            min_raft_index: Some(u64::MAX),
            max_raft_index: Some(u64::MAX),
            through: u64::MAX,
            unknown_from: Some(u64::MAX),
            link: Some(Link::Whole(u64::MAX)),
            open_epoch: true,
            record_count: u64::MAX,
            records: Vec::new(),
        };
        let overhead = segment_overhead(&sample)?;
        let payload_cap = max_sealed.saturating_sub(overhead);
        if payload_cap == 0 {
            return Err(Unrestorable::SegmentPastRoom {
                key: format!("{}/v2/redo/{gen_id}", self.prefix),
            }
            .into());
        }

        // Only inspect source disk for authentic raw records and `Op::EpochSeal` frames when
        // shipping multi-lane epoch members or timestamp gaps (zero extra disk reads on serial
        // and replicated paths).
        let has_epoch_or_gap = records
            .iter()
            .any(|e| (e.flags & redo::FLAG_EPOCH_MEMBER) != 0)
            || has_ts_gap(self.shipped_ts, records);
        let disk_snapshot = if has_epoch_or_gap {
            match collect_authentic_disk_records(storage, gen_id, self.shipped_ts, durable_cap)? {
                Some(snap) => Some(snap),
                None => {
                    let _ = self.sync_generation(storage);
                    return Ok(Shipped::default());
                }
            }
        } else {
            None
        };
        let seal_wire_len = if let Some(ref snap) = disk_snapshot {
            let max_raw = snap.seals.iter().map(|s| s.raw.len()).max().unwrap_or(0);
            max_raw.max(encode_epoch_seal_wire(u64::MAX, 0, Tally::default())?.len())
        } else {
            0
        };

        let target = ShipTarget {
            gen_id,
            overhead,
            max_sealed,
            storage,
            blobs,
            until,
        };

        let mut total_shipped = Shipped::default();
        let mut batch = SegmentBatch::default();
        let mut cursor = ShipCursor {
            link_ts: self.shipped_ts,
            pending_link: self.pending_link,
            pending_unknown_from: self.pending_unknown_from,
            epoch_bytes: 0,
            epoch_max_sec: None,
            epoch_max_idx: None,
        };
        let mut epoch_floor = self.shipped_ts;
        let mut epoch_tally = Tally::default();
        let mut in_epoch = false;
        let mut seal_cursor = 0usize;
        let mut last_record_ts = self.shipped_ts;

        for entry in records {
            // Emit every authentic `Op::EpochSeal` strictly before `entry.record.ts` — both when
            // closing an active parallel epoch AND when an empty/preceding seal sits ahead of a
            // serial commit — advancing `epoch_floor` so the following serial commit is never
            // misclassified as an unsealed gap.
            if let Some(ref snap) = disk_snapshot {
                while let Some(seal) = snap.seals.get(seal_cursor) {
                    if seal.ts >= entry.record.ts {
                        break;
                    }
                    seal_cursor = seal_cursor.saturating_add(1);
                    if seal.ts <= epoch_floor {
                        continue;
                    }
                    let seal_wire = build_verified_seal_wire(
                        seal,
                        epoch_floor,
                        epoch_tally,
                        &snap.all_digests,
                    )?;
                    self.push_record_to_batch(
                        &mut batch,
                        &mut cursor,
                        &target,
                        &seal_wire,
                        BatchRecordMeta {
                            ts: seal.ts,
                            meta: None,
                            open_epoch_after: false,
                            cap: payload_cap,
                        },
                        &mut total_shipped,
                    )?;
                    epoch_floor = seal.ts;
                    epoch_tally = Tally::default();
                    in_epoch = false;
                }
            }

            match self.mode {
                ArchiveMode::Standalone => {
                    if entry.meta.commit_sec.is_none() {
                        anyhow::bail!(
                            "standalone redo commit ts={} lacks commit_sec metadata",
                            entry.record.ts
                        );
                    }
                }
                ArchiveMode::Replicated => {
                    if entry.meta.raft_index.is_none() {
                        anyhow::bail!(
                            "replicated redo commit ts={} lacks raft_index metadata",
                            entry.record.ts
                        );
                    }
                }
            }

            // Preserve authentic record bytes verbatim when available from disk (retaining
            // `FLAG_LZ4`, `FLAG_EPOCH_MEMBER`, and exact `record_digest_bytes` vouched for by
            // authentic `Op::EpochSeal` records); fall back to encoding for pure serial paths.
            let is_member =
                !entry.record.ops.is_empty() && (entry.flags & redo::FLAG_EPOCH_MEMBER) != 0;
            let encoded_fallback;
            let wire: &[u8] = if let Some(raw) = disk_snapshot
                .as_ref()
                .and_then(|snap| snap.raw_records.get(&entry.record.ts))
            {
                raw.as_slice()
            } else {
                encoded_fallback = if is_member {
                    redo::encode_epoch_member_with_meta(
                        entry.record.ts,
                        &entry.record.ops,
                        entry.meta,
                    )
                } else {
                    redo::encode_with_meta(entry.record.ts, &entry.record.ops, entry.meta)
                }
                .map_err(|e| anyhow::anyhow!("encoding redo record ts={}: {e}", entry.record.ts))?;
                encoded_fallback.as_slice()
            };

            let wire_flags = wire.get(4).copied().unwrap_or(0);
            let hdr_len = redo::header_total_len(wire_flags);
            let hdr = wire
                .get(..hdr_len)
                .ok_or_else(|| anyhow::anyhow!("encoded redo header truncated"))?;
            let digest = redo::record_digest_bytes(hdr);

            let starts_or_continues_epoch =
                in_epoch || is_member || entry.record.ts > epoch_floor.saturating_add(1);
            if starts_or_continues_epoch {
                in_epoch = true;
                epoch_tally.count = epoch_tally
                    .count
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("epoch tally count overflows"))?;
                epoch_tally.digest ^= digest;
            } else {
                epoch_floor = entry.record.ts;
            }

            // Reserve `seal_wire_len` while inside an epoch so the closing `Op::EpochSeal` always
            // rides with its final member in the same segment.
            let data_cap = if in_epoch {
                payload_cap.saturating_sub(seal_wire_len)
            } else {
                payload_cap
            };
            self.push_record_to_batch(
                &mut batch,
                &mut cursor,
                &target,
                wire,
                BatchRecordMeta {
                    ts: entry.record.ts,
                    meta: Some(entry.meta),
                    open_epoch_after: in_epoch,
                    cap: data_cap,
                },
                &mut total_shipped,
            )?;
            last_record_ts = entry.record.ts;
        }

        if in_epoch {
            let Some(snap) = disk_snapshot.as_ref() else {
                anyhow::bail!(
                    "missing authentic Op::EpochSeal covering multi-lane epoch through ts={last_record_ts}"
                );
            };
            let Some(seal) = snap
                .seals
                .get(seal_cursor..)
                .unwrap_or_default()
                .iter()
                .find(|s| s.ts > last_record_ts)
            else {
                anyhow::bail!(
                    "missing authentic Op::EpochSeal covering multi-lane epoch through ts={last_record_ts}"
                );
            };
            let seal_wire =
                build_verified_seal_wire(seal, epoch_floor, epoch_tally, &snap.all_digests)?;
            self.push_record_to_batch(
                &mut batch,
                &mut cursor,
                &target,
                &seal_wire,
                BatchRecordMeta {
                    ts: seal.ts,
                    meta: None,
                    open_epoch_after: false,
                    cap: payload_cap,
                },
                &mut total_shipped,
            )?;
        }

        if !batch.is_empty() {
            self.flush_segment_batch(&mut batch, &mut cursor, &target, &mut total_shipped)?;
        }

        Ok(total_shipped)
    }

    fn push_record_to_batch(
        &mut self,
        batch: &mut SegmentBatch,
        cursor: &mut ShipCursor,
        target: &ShipTarget<'_>,
        wire: &[u8],
        rec: BatchRecordMeta,
        total_shipped: &mut Shipped,
    ) -> anyhow::Result<()> {
        if wire.len() > rec.cap {
            return Err(Unrestorable::SegmentPastRoom {
                key: format!("{}/v2/redo/{}/{}", self.prefix, target.gen_id, rec.ts),
            }
            .into());
        }
        if !batch.is_empty() && batch.payload.len().saturating_add(wire.len()) > rec.cap {
            self.flush_segment_batch(batch, cursor, target, total_shipped)?;
        }
        let charge = self
            .memory
            .take(Use::Chunks, u64::try_from(wire.len())?)
            .map_err(|_| {
                anyhow::Error::from(Unrestorable::SegmentPastRoom {
                    key: format!("{}/v2/redo/{}/{}", self.prefix, target.gen_id, rec.ts),
                })
            })?;
        batch.push(wire, charge, rec.ts, rec.meta, rec.open_epoch_after);
        Ok(())
    }

    fn flush_segment_batch(
        &mut self,
        batch: &mut SegmentBatch,
        cursor: &mut ShipCursor,
        target: &ShipTarget<'_>,
        total_shipped: &mut Shipped,
    ) -> anyhow::Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let gen_id = target.gen_id;
        let first_ts = batch.first_ts;
        let last_ts = batch.last_ts;
        let record_count = batch.record_count;
        let open_epoch = batch.open_epoch;

        // Preserve real per-segment marks even on `open_epoch` segments (never overload
        // `marks = None` to signal `open_epoch`); keep `through` pinned to `self.archived_through`
        // until the closing `Op::EpochSeal` segment lands (`safe-to-rerun`).
        let (min_sec, max_sec, min_idx, max_idx, marks) = match self.mode {
            ArchiveMode::Standalone => (
                batch.min_sec,
                batch.max_sec,
                None,
                None,
                batch.min_sec.zip(batch.max_sec),
            ),
            ArchiveMode::Replicated => (
                None,
                None,
                batch.min_idx,
                batch.max_idx,
                batch.min_idx.zip(batch.max_idx),
            ),
        };
        if let Some(hi) = max_sec {
            cursor.epoch_max_sec = Some(cursor.epoch_max_sec.map_or(hi, |cur| cur.max(hi)));
        }
        if let Some(hi) = max_idx {
            cursor.epoch_max_idx = Some(cursor.epoch_max_idx.map_or(hi, |cur| cur.max(hi)));
        }
        let through = if open_epoch {
            self.archived_through
        } else {
            match self.mode {
                ArchiveMode::Standalone => cursor
                    .epoch_max_sec
                    .map_or(self.archived_through, |hi| hi.saturating_sub(1))
                    .max(self.archived_through),
                ArchiveMode::Replicated => {
                    cursor.epoch_max_idx.unwrap_or(0).max(self.last_raft_index)
                }
            }
        };

        let unknown_from = cursor.pending_unknown_from;
        // Chain every normal continuation explicitly to `cursor.link_ts` (`Link::Whole`) so
        // restore planners detect any missing intermediate segment fail-closed (`AC-T1.12.4`).
        let link = cursor.pending_link.or(Some(Link::Whole(cursor.link_ts)));
        let seg_key = RedoSegmentKey {
            gen_id,
            first_ts,
            last_ts,
            mode: self.mode,
            marks,
            through,
            unknown_from,
            link,
            open_epoch,
        }
        .key(&self.prefix);

        // Charge the sealed output BEFORE encoding so `payload + sealed` stays strictly inside
        // `Use::Chunks` (`AC-MB.1.2`).
        let sealed_reserve = u64::try_from(batch.payload.len().saturating_add(target.overhead))?;
        let sealed_charge = self.memory.take(Use::Chunks, sealed_reserve).map_err(|_| {
            anyhow::Error::from(Unrestorable::SegmentPastRoom {
                key: seg_key.clone(),
            })
        })?;

        let payload = std::mem::take(&mut batch.payload);
        let segment = RedoSegment {
            format: ARCHIVE_FORMAT,
            mode: self.mode,
            gen_id,
            first_ts,
            last_ts,
            min_commit_sec: min_sec,
            max_commit_sec: max_sec,
            min_raft_index: min_idx,
            max_raft_index: max_idx,
            through,
            unknown_from,
            link,
            open_epoch,
            record_count,
            records: payload,
        };
        let sealed_bytes = encode(&segment)?;
        // Drop raw `segment.records` and its payload charges before network upload completes.
        drop(segment);
        batch.clear_charges();

        let sealed_len = u64::try_from(sealed_bytes.len())?;
        create_idempotent(
            target.blobs,
            &seg_key,
            &sealed_bytes,
            target.max_sealed.max(1),
            target.until,
        )?;
        drop(sealed_charge);

        cursor.link_ts = last_ts;
        cursor.pending_link = None;

        if open_epoch {
            // Mid-epoch partial segment: keep `self.shipped_ts`, `self.redo_pin`,
            // `self.through_key`, and persistent cursors anchored at the pre-epoch floor until
            // the closing `Op::EpochSeal` segment succeeds durably (`safe-to-rerun`).
            cursor.epoch_bytes = cursor.epoch_bytes.saturating_add(sealed_len);
        } else {
            self.shipped_ts = last_ts;
            if let Some(hi) = cursor.epoch_max_sec.take() {
                self.last_commit_sec = self.last_commit_sec.max(hi);
            }
            if let Some(hi) = cursor.epoch_max_idx.take() {
                self.last_raft_index = self.last_raft_index.max(hi);
            }
            self.archived_through = self.archived_through.max(through);
            self.pending_link = None;
            self.pending_unknown_from = None;
            cursor.pending_unknown_from = None;
            let epoch_total = std::mem::take(&mut cursor.epoch_bytes).saturating_add(sealed_len);
            self.redo_bytes_since_base = self.redo_bytes_since_base.saturating_add(epoch_total);
            if let Some(old_through) = self.through_key.take() {
                let _ = target.blobs.delete(&old_through, target.until);
            }
            if let Some(pin) = self.redo_pin.as_mut() {
                pin.advance(last_ts.saturating_add(1));
            } else {
                self.redo_pin = target
                    .storage
                    .pin_redo_floor_on_gen(gen_id, last_ts.saturating_add(1));
            }
        }

        total_shipped.segments = total_shipped.segments.saturating_add(1);
        total_shipped.bytes = total_shipped.bytes.saturating_add(sealed_len);
        batch.reset_meta();
        Ok(())
    }

    fn write_through_mark(
        &mut self,
        blobs: &dyn Blobs,
        through: u64,
        until: Instant,
    ) -> anyhow::Result<()> {
        let record = ThroughRecord {
            format: ARCHIVE_FORMAT,
            mode: self.mode,
            gen_id: self.active_gen_id,
            last_ts: self.shipped_ts,
            through,
        };
        let key = ThroughKey {
            gen_id: self.active_gen_id,
            last_ts: self.shipped_ts,
            through,
        }
        .key(&self.prefix);
        let bytes = encode(&record)?;
        create_idempotent(blobs, &key, &bytes, bytes.len(), until)?;
        if let Some(old) = self.through_key.replace(key)
            && self.through_key.as_deref() != Some(old.as_str())
        {
            let _ = blobs.delete(&old, until);
        }
        self.archived_through = self.archived_through.max(through);
        Ok(())
    }
}

struct ShipTarget<'a> {
    gen_id: u64,
    overhead: usize,
    max_sealed: usize,
    storage: &'a Storage,
    blobs: &'a dyn Blobs,
    until: Instant,
}

struct BatchRecordMeta {
    ts: u64,
    meta: Option<CommitMeta>,
    open_epoch_after: bool,
    cap: usize,
}

#[derive(Default)]
struct SegmentBatch {
    payload: Vec<u8>,
    charges: Vec<Charge>,
    first_ts: u64,
    last_ts: u64,
    record_count: u64,
    min_sec: Option<u64>,
    max_sec: Option<u64>,
    min_idx: Option<u64>,
    max_idx: Option<u64>,
    open_epoch: bool,
}

impl SegmentBatch {
    fn is_empty(&self) -> bool {
        self.record_count == 0
    }

    fn push(
        &mut self,
        wire: &[u8],
        charge: Charge,
        ts: u64,
        meta: Option<CommitMeta>,
        open_epoch_after: bool,
    ) {
        if self.record_count == 0 {
            self.first_ts = ts;
        }
        self.last_ts = ts;
        self.record_count = self.record_count.saturating_add(1);
        if let Some(m) = meta {
            if let Some(sec) = m.commit_sec {
                self.min_sec = Some(self.min_sec.map_or(sec, |cur| cur.min(sec)));
                self.max_sec = Some(self.max_sec.map_or(sec, |cur| cur.max(sec)));
            }
            if let Some(idx) = m.raft_index {
                self.min_idx = Some(self.min_idx.map_or(idx, |cur| cur.min(idx)));
                self.max_idx = Some(self.max_idx.map_or(idx, |cur| cur.max(idx)));
            }
        }
        self.open_epoch = open_epoch_after;
        self.charges.push(charge);
        self.payload.extend_from_slice(wire);
    }

    fn clear_charges(&mut self) {
        self.charges.clear();
    }

    fn reset_meta(&mut self) {
        self.first_ts = 0;
        self.last_ts = 0;
        self.record_count = 0;
        self.min_sec = None;
        self.max_sec = None;
        self.min_idx = None;
        self.max_idx = None;
        self.open_epoch = false;
    }
}

struct ShipCursor {
    link_ts: u64,
    pending_link: Option<Link>,
    pending_unknown_from: Option<u64>,
    epoch_bytes: u64,
    epoch_max_sec: Option<u64>,
    epoch_max_idx: Option<u64>,
}

struct AuthenticSeal {
    ts: u64,
    from_ts: u64,
    members: EpochMembers,
    raw: Vec<u8>,
}

struct DiskRedoSnapshot {
    seals: Vec<AuthenticSeal>,
    raw_records: BTreeMap<u64, Vec<u8>>,
    all_digests: Vec<(u64, u64)>,
}

fn has_ts_gap(prev_shipped_ts: u64, records: &[RedoRecordEntry]) -> bool {
    let mut expected_prev = prev_shipped_ts;
    for entry in records {
        if entry.record.ts > expected_prev.saturating_add(1) {
            return true;
        }
        expected_prev = entry.record.ts;
    }
    false
}

/// Scans every redo `(lane, turn)` on `storage` for `gen_id` via `.filter` (never
/// `skip_while`/`take_while`, since parallel stripes flush out of `ts` order within a file) to
/// collect authentic raw `Op::EpochSeal` records and verbatim raw member bytes covering
/// `(after_ts, through_ts]`. Returns `Ok(None)` if `install_snapshot` already swapped past
/// `gen_id`.
fn collect_authentic_disk_records(
    storage: &Storage,
    gen_id: u64,
    after_ts: u64,
    through_ts: u64,
) -> anyhow::Result<Option<DiskRedoSnapshot>> {
    let Some(disk) = storage.disk_on_gen(gen_id) else {
        return Ok(None);
    };
    let mut seals: Vec<AuthenticSeal> = Vec::new();
    let mut raw_records: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut all_digests: Vec<(u64, u64)> = Vec::new();
    for lane in 0..disk.lanes() {
        for turn in 0..2 {
            let raw = redo::read_raw_segment(&*disk, lane, turn).map_err(|e| {
                anyhow::anyhow!("reading redo segment ({lane},{turn}) for epoch seals: {e}")
            })?;
            if raw.is_empty() {
                continue;
            }
            let spans = redo::decode_spans_with_meta(&raw).map_err(|e| {
                anyhow::anyhow!("decoding redo segment ({lane},{turn}) for epoch seals: {e}")
            })?;
            let mut start = 0usize;
            for (record, end, flags, _) in spans {
                let rec_slice = raw.get(start..end).ok_or_else(|| {
                    anyhow::anyhow!(
                        "redo span {start}..{end} out of bounds for segment ({lane},{turn})"
                    )
                })?;
                start = end;
                if record.ts > through_ts {
                    continue;
                }
                let seal_op = if record.ops.len() == 1 {
                    match record.ops.first() {
                        Some(Op::EpochSeal { from_ts, members }) if *from_ts < record.ts => {
                            Some((*from_ts, *members))
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                if let Some((from_ts, members)) = seal_op {
                    if (flags & redo::FLAG_EPOCH_MEMBER) == 0 && record.ts > after_ts {
                        seals.push(AuthenticSeal {
                            ts: record.ts,
                            from_ts,
                            members,
                            raw: rec_slice.to_vec(),
                        });
                    }
                } else {
                    let hdr_len = redo::header_total_len(flags);
                    if let Some(hdr) = rec_slice.get(..hdr_len) {
                        all_digests.push((record.ts, redo::record_digest_bytes(hdr)));
                    }
                    if record.ts > after_ts {
                        raw_records
                            .entry(record.ts)
                            .or_insert_with(|| rec_slice.to_vec());
                    }
                }
            }
        }
    }
    seals.sort_by_key(|s| s.ts);
    seals.dedup_by_key(|s| s.ts);
    all_digests.sort_unstable_by_key(|&(ts, _)| ts);
    all_digests.dedup_by_key(|(ts, _)| *ts);
    Ok(Some(DiskRedoSnapshot {
        seals,
        raw_records,
        all_digests,
    }))
}

fn tally_digest_range(
    digests: &[(u64, u64)],
    after_ts: u64,
    through_ts: u64,
) -> anyhow::Result<Tally> {
    let first = digests.partition_point(|&(ts, _)| ts <= after_ts);
    let mut got = Tally::default();
    for &(_, digest) in digests
        .get(first..)
        .unwrap_or_default()
        .iter()
        .take_while(|&&(ts, _)| ts <= through_ts)
    {
        got.count = got
            .count
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("bridge digest tally count overflows"))?;
        got.digest ^= digest;
    }
    Ok(got)
}

pub(super) fn join_tally(a: Tally, b: Tally) -> Option<Tally> {
    Some(Tally {
        count: a.count.checked_add(b.count)?,
        digest: a.digest ^ b.digest,
    })
}

/// Returns the verified `Op::EpochSeal` wire bytes for `seal`: ships the raw authentic disk bytes
/// verbatim whenever the on-disk seal is already anchored at `epoch_floor`, or cryptographically
/// proves `bridge.join(epoch_tally) == vouched` against `all_digests` before re-anchoring a
/// live-parity seal whose floor precedes `epoch_floor` (e.g., an uncheckpointed base export).
fn build_verified_seal_wire(
    seal: &AuthenticSeal,
    epoch_floor: u64,
    epoch_tally: Tally,
    all_digests: &[(u64, u64)],
) -> anyhow::Result<Vec<u8>> {
    if seal.from_ts > epoch_floor {
        anyhow::bail!(
            "authentic Op::EpochSeal(from_ts={}, ts={}) leaves unverified gap after {epoch_floor}",
            seal.from_ts,
            seal.ts
        );
    }
    if seal.members.floor == epoch_floor
        && seal.members.split_ts <= epoch_floor
        && seal.members.below == Tally::default()
    {
        if seal.members.above != epoch_tally {
            anyhow::bail!(
                "authentic Op::EpochSeal ts={} member tally disagrees with shipped epoch records",
                seal.ts
            );
        }
        return Ok(seal.raw.clone());
    }

    if seal.members.split_ts <= epoch_floor {
        let bridge = tally_digest_range(all_digests, seal.members.split_ts, epoch_floor)?;
        if join_tally(bridge, epoch_tally) != Some(seal.members.above) {
            anyhow::bail!(
                "authentic Op::EpochSeal ts={} above-split tally disagrees with disk records",
                seal.ts
            );
        }
    } else {
        if seal.members.floor > epoch_floor {
            anyhow::bail!(
                "authentic Op::EpochSeal ts={} floor {} exceeds shipped epoch floor {epoch_floor}",
                seal.ts,
                seal.members.floor
            );
        }
        let bridge = tally_digest_range(all_digests, seal.members.floor, epoch_floor)?;
        let Some(want) = join_tally(seal.members.below, seal.members.above) else {
            anyhow::bail!("authentic Op::EpochSeal ts={} tally overflows", seal.ts);
        };
        if join_tally(bridge, epoch_tally) != Some(want) {
            anyhow::bail!(
                "authentic Op::EpochSeal ts={} combined tally disagrees with disk records",
                seal.ts
            );
        }
    }
    encode_epoch_seal_wire(seal.ts, epoch_floor, epoch_tally)
}

fn encode_epoch_seal_wire(seal_ts: u64, from_ts: u64, above: Tally) -> anyhow::Result<Vec<u8>> {
    redo::encode(
        seal_ts,
        &[Op::EpochSeal {
            from_ts,
            members: EpochMembers {
                floor: from_ts,
                split_ts: from_ts,
                below: Tally::default(),
                above,
            },
        }],
    )
    .map_err(|e| anyhow::anyhow!("encoding authentic Op::EpochSeal ts={seal_ts}: {e}"))
}
