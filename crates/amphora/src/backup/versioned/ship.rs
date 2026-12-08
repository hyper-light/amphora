//! Online redo record shipper and base coordinator for `Versioned` storage
//! (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5; `AC-T1.12.1`, `AC-T1.12.4`, `T-T1.12.D2`).
//!
//! Ships seal-validated committed redo records in memory-budgeted (`Use::Chunks`) SHA-256-sealed
//! segments, detects `Storage::storage_gen()` transitions explicitly (`Link::Gap` + forcing a fresh
//! base export on the new generation), enforces strict monotonic immutability on replicated
//! [`PitrClose`] markers, and advances [`RedoFloorPin`] strictly AFTER durable object puts.

use std::sync::Arc;
use std::time::Instant;

use amphora_api::blobs::{BlobRefusal, Blobs};
use amphora_engine::storage::versioned::redo::{self, RedoFloorPin, RedoRecordEntry};
use amphora_engine::storage::versioned::switch::Storage;

use super::super::plan::{Link, Unrestorable};
use super::super::ship::Shipped;
use super::base::{BaseExportArgs, create_idempotent, export_base_to_blobs};
use super::format::{
    ARCHIVE_FORMAT, DialectKind, LIST_PAGE, Manifest, PitrCloseRecord, RedoSegment, ThroughRecord,
    decode_manifest, decode_pitr_close, encode, segment_overhead, ship_charge,
};
use super::plan::{BaseKey, PitrCloseKey, RedoSegmentKey, ThroughKey, cover};
use super::{ArchiveMode, PitrClose, SecClock};
use crate::memory::{Budget as Memory, Use};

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

        let mut parsed_segs = Vec::new();
        for (key, _) in list_all(blobs, &format!("{}/v2/redo/", config.prefix), until)? {
            parsed_segs.push(RedoSegmentKey::parse(&config.prefix, &key)?);
        }
        let covered: Vec<RedoSegmentKey> = cover(&parsed_segs)
            .into_iter()
            .filter_map(|i| parsed_segs.get(i).cloned())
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
            .map(|s| s.gen_id)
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
        ) = match archive_latest_gen {
            None => (0, 0, 0, 0, None, None, true),
            Some(arch_gen) if arch_gen == cur_gen => {
                let seg_last_ts = covered
                    .iter()
                    .filter(|s| s.gen_id == cur_gen)
                    .map(|s| s.last_ts)
                    .max()
                    .unwrap_or(0);
                let base_snap_ts = latest_base
                    .as_ref()
                    .filter(|b| b.gen_id == cur_gen)
                    .map_or(0, |b| b.snap_ts);
                let shipped = seg_last_ts.max(base_snap_ts);
                let last_sec = covered
                    .iter()
                    .filter(|s| s.gen_id == cur_gen && s.mode == ArchiveMode::Standalone)
                    .filter_map(|s| s.marks.map(|(_, hi)| hi))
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
                    .filter(|s| s.gen_id == cur_gen && s.mode == ArchiveMode::Replicated)
                    .filter_map(|s| s.marks.map(|(_, hi)| hi))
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
                    .filter(|s| s.gen_id == cur_gen)
                    .map(|s| s.through)
                    .max()
                    .unwrap_or(0)
                    .max(best_through_mark.map_or(0, |(m, _)| m.through));
                let through_key = best_through_mark.map(|(_, k)| k.clone());
                let has_base_on_gen = latest_base.as_ref().is_some_and(|b| b.gen_id == cur_gen);
                (
                    shipped,
                    last_sec,
                    last_idx,
                    archived_through,
                    through_key,
                    None,
                    !has_base_on_gen,
                )
            }
            Some(_) => {
                // Storage moved to a newer generation while shipper was closed (`install_snapshot`).
                (0, 0, 0, 0, None, Some(Link::Gap), true)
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
            redo_bytes_since_base: 0,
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
        self.active_gen_id = cur_gen;
        self.shipped_ts = 0;
        self.last_commit_sec = 0;
        self.last_raft_index = storage.latest_raft_index().unwrap_or(0);
        self.archived_through = 0;
        self.through_key = None;
        self.pending_link = Some(Link::Gap);
        self.needs_base = true;
        self.redo_pin = storage.pin_redo_floor_on_gen(cur_gen, 1);
        true
    }

    /// Exports a tear-free online base snapshot of `storage` into `blobs`, pinning the redo floor
    /// on the exported generation before releasing the previous pin.
    pub fn export_base(
        &mut self,
        storage: &Storage,
        blobs: &dyn Blobs,
        memory_cap: usize,
        until: Instant,
    ) -> anyhow::Result<Manifest> {
        let _ = self.sync_generation(storage);
        let base_id = self.next_base_id;
        let exported = export_base_to_blobs(
            storage,
            BaseExportArgs {
                prefix: &self.prefix,
                base_id,
                mode: self.mode,
                dialect_override: self.dialect,
                prev_shipped_ts: self.shipped_ts,
                known_commit_sec: self.last_commit_sec,
                memory_cap,
                memory: &self.memory,
                blobs,
                until,
            },
        )?;
        self.next_base_id = self.next_base_id.saturating_add(1);
        let gen_id = exported.manifest.gen_id;
        let snap_ts = exported.manifest.snap_ts;
        if gen_id == self.active_gen_id {
            if snap_ts > self.shipped_ts {
                self.shipped_ts = snap_ts;
            }
            if let Some(sec) = exported.manifest.snap_commit_sec {
                self.last_commit_sec = self.last_commit_sec.max(sec);
            }
            if let Some(idx) = exported.manifest.snap_raft_index {
                self.last_raft_index = self.last_raft_index.max(idx);
            }
            if let Some(pin) = exported.redo_pin {
                self.redo_pin = Some(pin);
            }
            // Fresh base bridges any preceding gap on this generation.
            self.pending_link = None;
            self.needs_base = false;
            self.redo_bytes_since_base = 0;
        }
        let manifest = exported.manifest;
        self.latest_base = Some(manifest.clone());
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
        let records = match storage.read_committed_redo_records(self.shipped_ts, None) {
            Ok(recs) => recs,
            Err(amphora_engine::LimboError::InvalidArgument(_)) => {
                // Pre-checkpoint redo history was truncated before a pin covered `self.shipped_ts`.
                // Refuse silently splicing; record a gap and force a fresh base export.
                self.pending_link = Some(Link::Gap);
                self.needs_base = true;
                let floor = storage.durable_published();
                self.shipped_ts = floor;
                self.redo_pin = storage.pin_redo_floor_on_gen(gen_id, floor.saturating_add(1));
                return Ok(Shipped::default());
            }
            Err(e) => return Err(anyhow::anyhow!("reading committed redo records: {e}")),
        };

        // Re-verify generation didn't swap concurrently while reading redo segments.
        if storage.storage_gen() != gen_id {
            let _ = self.sync_generation(storage);
            return Ok(Shipped::default());
        }

        if records.is_empty() {
            if self.mode == ArchiveMode::Standalone {
                let whole_through = self.current_sec(storage).saturating_sub(1);
                if whole_through > self.archived_through {
                    self.write_through_mark(blobs, whole_through, until)?;
                }
            }
            return Ok(Shipped::default());
        }

        let shipped = self.ship_records(storage, blobs, gen_id, &records, until)?;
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
        let shipped = self.ship(storage, blobs, until)?;
        if self.mode == ArchiveMode::Standalone {
            let now_sec = self.current_sec(storage);
            if now_sec > self.archived_through {
                self.write_through_mark(blobs, now_sec, until)?;
            }
        }
        Ok(shipped)
    }

    /// Records a quorum-committed replicated [`PitrClose`] marker in the archive (`§1.5`):
    /// 1. Enforces strict monotonic immutability (`closed_sec` strictly increases, `up_to_index`
    ///    never regresses; identical retries are idempotent).
    /// 2. Ships all committed durable redo records on the active generation first.
    /// 3. Persists the sealed [`PitrCloseRecord`] and advances the replicated shipped-through
    ///    Raft-index watermark so no-op Raft indices (`up_to_index > last_data_raft_index`) restore
    ///    cleanly.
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

        let _ = self.ship(storage, blobs, until)?;

        let record = PitrCloseRecord {
            format: ARCHIVE_FORMAT,
            gen_id: self.active_gen_id,
            close,
        };
        let key = PitrCloseKey { close }.key(&self.prefix);
        let bytes = encode(&record)?;
        create_idempotent(blobs, &key, &bytes, bytes.len(), until)?;

        let covered_index = self
            .last_raft_index
            .max(close.up_to_index)
            .max(storage.latest_raft_index().unwrap_or(0));
        if covered_index > self.archived_through && !self.needs_base {
            self.write_through_mark(blobs, covered_index, until)?;
        }
        self.last_pitr_close = Some(close);
        Ok(())
    }

    fn ship_records(
        &mut self,
        storage: &Storage,
        blobs: &dyn Blobs,
        gen_id: u64,
        records: &[RedoRecordEntry],
        until: Instant,
    ) -> anyhow::Result<Shipped> {
        let _stream = self.memory.stream(Use::Chunks);
        let room = self
            .memory
            .stream_room(Use::Chunks)?
            .min(u64::try_from(blobs.object_max())?);
        let half = usize::try_from(room.checked_div(2).unwrap_or(0))?;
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
            record_count: u64::MAX,
            records: Vec::new(),
        };
        let overhead = segment_overhead(&sample)?;
        let payload_cap = half.saturating_sub(overhead);
        if payload_cap == 0 {
            return Err(Unrestorable::SegmentPastRoom {
                key: format!("{}/v2/redo/{gen_id}", self.prefix),
            }
            .into());
        }

        // Encode each committed record in native `MAGIC_V2` wire format with `FLAG_EPOCH_MEMBER`
        // so restore replays both contiguous and multi-lane-gapped (`9, 12, 13`) records directly
        // onto `File::Redo` through `Storage::open_recovering_through`.
        let mut encoded_records: Vec<(&RedoRecordEntry, Vec<u8>)> =
            Vec::with_capacity(records.len());
        for entry in records {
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
            let wire =
                redo::encode_epoch_member_with_meta(entry.record.ts, &entry.record.ops, entry.meta)
                    .map_err(|e| {
                        anyhow::anyhow!("encoding redo record ts={}: {e}", entry.record.ts)
                    })?;
            if wire.len() > payload_cap {
                return Err(Unrestorable::SegmentPastRoom {
                    key: format!("{}/v2/redo/{gen_id}/{}", self.prefix, entry.record.ts),
                }
                .into());
            }
            encoded_records.push((entry, wire));
        }

        let mut total_shipped = Shipped::default();
        let mut cursor = 0usize;
        let round_now_sec = self.current_sec(storage);

        while cursor < encoded_records.len() {
            let mut chunk_bytes = 0usize;
            let mut end = cursor;
            while let Some((_, wire)) = encoded_records.get(end) {
                let next_bytes = chunk_bytes.saturating_add(wire.len());
                if end > cursor && next_bytes > payload_cap {
                    break;
                }
                chunk_bytes = next_bytes;
                end = end.saturating_add(1);
            }
            let slice = encoded_records.get(cursor..end).unwrap_or_default();
            let (Some((first_entry, _)), Some((last_entry, _))) = (slice.first(), slice.last())
            else {
                break;
            };
            let first_ts = first_entry.record.ts;
            let last_ts = last_entry.record.ts;

            let mut min_sec: Option<u64> = None;
            let mut max_sec: Option<u64> = None;
            let mut min_idx: Option<u64> = None;
            let mut max_idx: Option<u64> = None;
            let mut payload = Vec::with_capacity(chunk_bytes);
            for (entry, wire) in slice {
                if let Some(sec) = entry.meta.commit_sec {
                    min_sec = Some(min_sec.map_or(sec, |m| m.min(sec)));
                    max_sec = Some(max_sec.map_or(sec, |m| m.max(sec)));
                }
                if let Some(idx) = entry.meta.raft_index {
                    min_idx = Some(min_idx.map_or(idx, |m| m.min(idx)));
                    max_idx = Some(max_idx.map_or(idx, |m| m.max(idx)));
                }
                payload.extend_from_slice(wire);
            }

            let is_last_part = end == encoded_records.len();
            let (marks, through) = match self.mode {
                ArchiveMode::Standalone => {
                    let marks = min_sec.zip(max_sec);
                    let t = if is_last_part {
                        round_now_sec
                            .saturating_sub(1)
                            .max(self.archived_through)
                            .max(max_sec.map_or(0, |hi| hi.saturating_sub(1)))
                    } else {
                        max_sec
                            .map_or(self.archived_through, |hi| hi.saturating_sub(1))
                            .max(self.archived_through)
                    };
                    (marks, t)
                }
                ArchiveMode::Replicated => {
                    let marks = min_idx.zip(max_idx);
                    let t = max_idx.unwrap_or(0).max(self.last_raft_index);
                    (marks, t)
                }
            };

            let unknown_from = self.pending_unknown_from;
            let link = self.pending_link;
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
                record_count: u64::try_from(slice.len())?,
                records: payload,
            };
            let seg_key = RedoSegmentKey {
                gen_id,
                first_ts,
                last_ts,
                mode: self.mode,
                marks,
                through,
                unknown_from,
                link,
            }
            .key(&self.prefix);
            let sealed_bytes = encode(&segment)?;
            let sealed_len = u64::try_from(sealed_bytes.len())?;
            let _held = self
                .memory
                .take(Use::Chunks, ship_charge(sealed_len))
                .map_err(|_| {
                    anyhow::Error::from(Unrestorable::SegmentPastRoom {
                        key: seg_key.clone(),
                    })
                })?;
            create_idempotent(blobs, &seg_key, &sealed_bytes, half.max(1), until)?;
            drop(_held);

            // Advance durable cursor and redo floor pin ONLY AFTER durable `Blobs::create`.
            self.shipped_ts = last_ts;
            if let Some(hi) = max_sec {
                self.last_commit_sec = self.last_commit_sec.max(hi);
            }
            if let Some(hi) = max_idx {
                self.last_raft_index = self.last_raft_index.max(hi);
            }
            self.archived_through = self.archived_through.max(through);
            self.pending_link = None;
            self.pending_unknown_from = None;
            self.redo_bytes_since_base = self.redo_bytes_since_base.saturating_add(sealed_len);
            if let Some(old_through) = self.through_key.take() {
                let _ = blobs.delete(&old_through, until);
            }
            if let Some(pin) = self.redo_pin.as_mut() {
                pin.advance(last_ts.saturating_add(1));
            } else {
                self.redo_pin = storage.pin_redo_floor_on_gen(gen_id, last_ts.saturating_add(1));
            }

            total_shipped.segments = total_shipped.segments.saturating_add(1);
            total_shipped.bytes = total_shipped.bytes.saturating_add(sealed_len);
            cursor = end;
        }

        Ok(total_shipped)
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
