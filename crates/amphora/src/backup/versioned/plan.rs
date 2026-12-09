//! Pure sans-IO planning core for `Versioned` online backup, exact-cut PITR, and retention
//! expiration (`CLAUDE.md` §9, `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
//!
//! Object keys under `{prefix}/v2/` use 20-digit zero-padded numbers so `Blobs::list` returns keys
//! in exact numeric order:
//! - `{prefix}/v2/base/{gen_id}/{snap_ts}/{id}`: base manifest (written after every chunk)
//! - `{prefix}/v2/chunks/{id}/{chunk}`: SHA-256-sealed `amphora.snapshot.v2\0` stream chunk
//! - `{prefix}/v2/redo/{gen_id}/{first_ts}/{last_ts}/{mode}/{min_mark}/{max_mark}/{through}/{unknown}/{link}/{epoch}`:
//!   SHA-256-sealed redo segment carrying native `MAGIC_V2` records (`epoch` is `c` when closed or
//!   `o` when mid-parallel-epoch before its closing `Op::EpochSeal`)
//! - `{prefix}/v2/through/{gen_id}/{last_ts}/{through}`: standalone whole-through second or
//!   replicated shipped-through Raft index watermark
//! - `{prefix}/v2/pitr/{closed_sec}/{up_to_index}/{unknown}`: quorum-committed replicated
//!   [`PitrClose`] marker

use super::super::plan::{Link, Rates, Unrestorable};
use super::{ArchiveMode, PitrClose};

fn pad(n: u64) -> String {
    format!("{n:020}")
}

fn opt(n: Option<u64>) -> String {
    n.map_or_else(|| "-".to_owned(), pad)
}

fn parse_u64(key: &str, field: &str) -> Result<u64, Unrestorable> {
    if field.len() != 20 || !field.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Unrestorable::Malformed {
            key: key.to_owned(),
            why: format!("field '{field}' is not a canonical 20-digit u64"),
        });
    }
    field.parse::<u64>().map_err(|_| Unrestorable::Malformed {
        key: key.to_owned(),
        why: format!("field '{field}' overflows u64"),
    })
}

fn parse_opt_u64(key: &str, field: &str) -> Result<Option<u64>, Unrestorable> {
    match field {
        "-" => Ok(None),
        raw => parse_u64(key, raw).map(Some),
    }
}

/// Base manifest key under `{prefix}/v2/base/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseKey {
    pub gen_id: u64,
    pub snap_ts: u64,
    pub id: u64,
}

impl BaseKey {
    #[must_use]
    pub fn key(&self, prefix: &str) -> String {
        format!(
            "{prefix}/v2/base/{}/{}/{}",
            pad(self.gen_id),
            pad(self.snap_ts),
            pad(self.id),
        )
    }

    pub fn parse(prefix: &str, key: &str) -> Result<Self, Unrestorable> {
        let bad = |why: &str| Unrestorable::Malformed {
            key: key.to_owned(),
            why: why.to_owned(),
        };
        let rest = key
            .strip_prefix(prefix)
            .and_then(|k| k.strip_prefix("/v2/base/"))
            .ok_or_else(|| bad("not a v2 base key"))?;
        let parts: Vec<&str> = rest.split('/').collect();
        let [gen_id, snap_ts, id] = parts.as_slice() else {
            return Err(bad("v2 base key must have three fields"));
        };
        Ok(Self {
            gen_id: parse_u64(key, gen_id)?,
            snap_ts: parse_u64(key, snap_ts)?,
            id: parse_u64(key, id)?,
        })
    }
}

/// Chunk object key for base `id`, 0-based `chunk`.
#[must_use]
pub fn chunk_key(prefix: &str, id: u64, chunk: u64) -> String {
    format!("{prefix}/v2/chunks/{}/{}", pad(id), pad(chunk))
}

/// Parses base `id` from a v2 chunk key.
pub fn chunk_id(prefix: &str, key: &str) -> Result<u64, Unrestorable> {
    let rest = key
        .strip_prefix(prefix)
        .and_then(|k| k.strip_prefix("/v2/chunks/"))
        .ok_or_else(|| Unrestorable::Malformed {
            key: key.to_owned(),
            why: "not a v2 chunk key".to_owned(),
        })?;
    let mut parts = rest.split('/');
    let id = parts.next().ok_or_else(|| Unrestorable::Malformed {
        key: key.to_owned(),
        why: "missing base id".to_owned(),
    })?;
    let chunk = parts.next().ok_or_else(|| Unrestorable::Malformed {
        key: key.to_owned(),
        why: "missing chunk index".to_owned(),
    })?;
    if parts.next().is_some() {
        return Err(Unrestorable::Malformed {
            key: key.to_owned(),
            why: "trailing fields in v2 chunk key".to_owned(),
        });
    }
    let _ = parse_u64(key, chunk)?;
    parse_u64(key, id)
}

/// Redo segment key under `{prefix}/v2/redo/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedoSegmentKey {
    pub gen_id: u64,
    pub first_ts: u64,
    pub last_ts: u64,
    pub mode: ArchiveMode,
    /// Standalone `(min_commit_sec, max_commit_sec)` or replicated `(min_raft_index, max_raft_index)`.
    pub marks: Option<(u64, u64)>,
    /// Standalone whole-through second, or replicated shipped-through Raft index.
    pub through: u64,
    /// Earliest ambiguous second (standalone mark gap), if any.
    pub unknown_from: Option<u64>,
    /// Generation link metadata (`Link::Gap` when an unbridged snapshot swap began this generation).
    pub link: Option<Link>,
    /// True when this segment ends mid-parallel-epoch before its closing `Op::EpochSeal`.
    pub open_epoch: bool,
}

impl RedoSegmentKey {
    #[must_use]
    pub fn key(&self, prefix: &str) -> String {
        let mode = match self.mode {
            ArchiveMode::Standalone => "s",
            ArchiveMode::Replicated => "r",
        };
        let (min_mark, max_mark) = match self.marks {
            Some((a, b)) => (pad(a), pad(b)),
            None => ("-".to_owned(), "-".to_owned()),
        };
        let link = match self.link {
            Some(Link::Whole(prev_last_ts)) => format!("w{}", pad(prev_last_ts)),
            Some(Link::Gap) => "g".to_owned(),
            None => "-".to_owned(),
        };
        let epoch = if self.open_epoch { "o" } else { "c" };
        format!(
            "{prefix}/v2/redo/{}/{}/{}/{mode}/{min_mark}/{max_mark}/{}/{}/{link}/{epoch}",
            pad(self.gen_id),
            pad(self.first_ts),
            pad(self.last_ts),
            pad(self.through),
            opt(self.unknown_from),
        )
    }

    pub fn parse(prefix: &str, key: &str) -> Result<Self, Unrestorable> {
        let bad = |why: &str| Unrestorable::Malformed {
            key: key.to_owned(),
            why: why.to_owned(),
        };
        let rest = key
            .strip_prefix(prefix)
            .and_then(|k| k.strip_prefix("/v2/redo/"))
            .ok_or_else(|| bad("not a v2 redo segment key"))?;
        let parts: Vec<&str> = rest.split('/').collect();
        let [
            gen_id,
            first_ts,
            last_ts,
            mode,
            min_mark,
            max_mark,
            through,
            unknown,
            link,
            epoch,
        ] = parts.as_slice()
        else {
            return Err(bad("v2 redo segment key must have ten fields"));
        };
        let mode = match *mode {
            "s" => ArchiveMode::Standalone,
            "r" => ArchiveMode::Replicated,
            _ => return Err(bad("unknown v2 redo archive mode")),
        };
        let marks = match (*min_mark, *max_mark) {
            ("-", "-") => None,
            (a, b) => {
                let lo = parse_u64(key, a)?;
                let hi = parse_u64(key, b)?;
                if lo > hi {
                    return Err(bad("segment min mark exceeds max mark"));
                }
                Some((lo, hi))
            }
        };
        let first_ts = parse_u64(key, first_ts)?;
        let last_ts = parse_u64(key, last_ts)?;
        if first_ts == 0 || first_ts > last_ts {
            return Err(bad("segment ts range invalid"));
        }
        let link = match *link {
            "-" => None,
            "g" => Some(Link::Gap),
            w => match w.strip_prefix('w') {
                Some(prev) => Some(Link::Whole(parse_u64(key, prev)?)),
                None => return Err(bad("unknown segment link tag")),
            },
        };
        let open_epoch = match *epoch {
            "c" => false,
            "o" => true,
            _ => return Err(bad("unknown segment epoch state tag")),
        };
        Ok(Self {
            gen_id: parse_u64(key, gen_id)?,
            first_ts,
            last_ts,
            mode,
            marks,
            through: parse_u64(key, through)?,
            unknown_from: parse_opt_u64(key, unknown)?,
            link,
            open_epoch,
        })
    }
}

/// Through watermark key under `{prefix}/v2/through/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThroughKey {
    pub gen_id: u64,
    pub last_ts: u64,
    pub through: u64,
}

impl ThroughKey {
    #[must_use]
    pub fn key(&self, prefix: &str) -> String {
        format!(
            "{prefix}/v2/through/{}/{}/{}",
            pad(self.gen_id),
            pad(self.last_ts),
            pad(self.through),
        )
    }

    pub fn parse(prefix: &str, key: &str) -> Result<Self, Unrestorable> {
        let bad = |why: &str| Unrestorable::Malformed {
            key: key.to_owned(),
            why: why.to_owned(),
        };
        let rest = key
            .strip_prefix(prefix)
            .and_then(|k| k.strip_prefix("/v2/through/"))
            .ok_or_else(|| bad("not a v2 through key"))?;
        let parts: Vec<&str> = rest.split('/').collect();
        let [gen_id, last_ts, through] = parts.as_slice() else {
            return Err(bad("v2 through key must have three fields"));
        };
        Ok(Self {
            gen_id: parse_u64(key, gen_id)?,
            last_ts: parse_u64(key, last_ts)?,
            through: parse_u64(key, through)?,
        })
    }
}

/// Quorum-committed replicated [`PitrClose`] key under `{prefix}/v2/pitr/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PitrCloseKey {
    pub close: PitrClose,
}

impl PitrCloseKey {
    #[must_use]
    pub fn key(&self, prefix: &str) -> String {
        format!(
            "{prefix}/v2/pitr/{}/{}/{}",
            pad(self.close.closed_sec),
            pad(self.close.up_to_index),
            opt(self.close.unknown_from),
        )
    }

    pub fn parse(prefix: &str, key: &str) -> Result<Self, Unrestorable> {
        let bad = |why: &str| Unrestorable::Malformed {
            key: key.to_owned(),
            why: why.to_owned(),
        };
        let rest = key
            .strip_prefix(prefix)
            .and_then(|k| k.strip_prefix("/v2/pitr/"))
            .ok_or_else(|| bad("not a v2 pitr close key"))?;
        let parts: Vec<&str> = rest.split('/').collect();
        let [closed_sec, up_to_index, unknown] = parts.as_slice() else {
            return Err(bad("v2 pitr close key must have three fields"));
        };
        Ok(Self {
            close: PitrClose {
                closed_sec: parse_u64(key, closed_sec)?,
                up_to_index: parse_u64(key, up_to_index)?,
                unknown_from: parse_opt_u64(key, unknown)?,
            },
        })
    }
}

/// Minimal base metadata required by pure restore and retention planners (parsed from manifests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseSummary {
    pub key: BaseKey,
    pub mode: ArchiveMode,
    pub snap_commit_sec: Option<u64>,
    pub snap_raft_index: Option<u64>,
    pub through_sec: u64,
    pub total_bytes: u64,
}

/// De-duplicates retried/overlapping redo segments per generation, returning kept indices in
/// `(gen_id, first_ts)` order: for segments beginning at the same `(gen_id, first_ts)`, keeps the
/// furthest-reaching segment and drops any segment fully covered by a preceding one.
#[must_use]
pub fn cover(segments: &[RedoSegmentKey]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..segments.len()).collect();
    order.sort_by_key(|&i| {
        segments.get(i).map(|s| {
            (
                s.gen_id,
                s.first_ts,
                std::cmp::Reverse(s.last_ts),
                s.open_epoch,
                std::cmp::Reverse(s.through),
            )
        })
    });
    let mut kept = Vec::with_capacity(order.len());
    let mut reach: Option<(u64, u64)> = None;
    for i in order {
        let Some(s) = segments.get(i) else { continue };
        if reach.is_some_and(|(gen_id, last)| gen_id == s.gen_id && s.last_ts <= last) {
            continue;
        }
        reach = Some((s.gen_id, s.last_ts));
        kept.push(i);
    }
    kept
}

/// Applies quiet/stopped [`ThroughKey`] watermarks onto matching `(gen_id, last_ts)` segments.
pub fn raise_through(segments: &mut [RedoSegmentKey], through_marks: &[ThroughKey]) {
    for mark in through_marks {
        for seg in segments
            .iter_mut()
            .filter(|s| s.gen_id == mark.gen_id && s.last_ts == mark.last_ts)
        {
            seg.through = seg.through.max(mark.through);
        }
    }
}

/// Pure restore plan for standalone `commit_sec` PITR (`§1.5`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandalonePlan {
    pub base: BaseSummary,
    /// Indices into the caller's covered `segments` slice to replay onto `base` in order.
    pub segments: Vec<usize>,
    /// Optional first past-target segment index (`min_mark > target_sec`) whose sealed header must
    /// be authenticated to prove continuity and absence of intermediate commits (`AC-T1.12.4`).
    pub witness: Option<usize>,
    /// Exact target second passed to `RecoveryCut::CommitSec(target_sec)`.
    pub target_sec: u64,
}

/// Pure restore plan for replicated Raft `PitrClose` PITR (`§1.5`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicatedPlan {
    pub base: BaseSummary,
    /// Indices into the caller's covered `segments` slice to replay onto `base` in order.
    pub segments: Vec<usize>,
    /// Optional first past-target segment index (`min_idx > up_to_index`) whose sealed header must
    /// be authenticated to prove continuity and absence of intermediate commits (`AC-T1.12.4`).
    pub witness: Option<usize>,
    /// Earliest committed [`PitrClose`] with `closed_sec >= target_sec`.
    pub close: PitrClose,
    /// Exact Raft index passed to `RecoveryCut::RaftIndex(up_to_index)`.
    pub up_to_index: u64,
}

/// Validates strict monotonic immutability of committed replicated [`PitrClose`] entries (`§1.5`):
/// `closed_sec` must be strictly increasing (at most one committed entry per `closed_sec`) and
/// `up_to_index` must be non-decreasing.
pub fn validate_pitr_closes(closes: &[PitrClose]) -> Result<(), Unrestorable> {
    for pair in closes.windows(2) {
        let (Some(prev), Some(next)) = (pair.first(), pair.get(1)) else {
            continue;
        };
        if next.closed_sec <= prev.closed_sec {
            return Err(Unrestorable::Malformed {
                key: format!("v2/pitr/{}", prev.closed_sec),
                why: format!(
                    "duplicate or non-monotonic PitrClose for closed_sec={} (next={})",
                    prev.closed_sec, next.closed_sec
                ),
            });
        }
        if next.up_to_index < prev.up_to_index {
            return Err(Unrestorable::Malformed {
                key: format!("v2/pitr/{}", next.closed_sec),
                why: format!(
                    "PitrClose up_to_index regressed from {} to {} at closed_sec={}",
                    prev.up_to_index, next.up_to_index, next.closed_sec
                ),
            });
        }
    }
    Ok(())
}

/// Computes the exact standalone whole-through second for `gen_id`, incorporating bases,
/// covered redo segments, and standalone through markers on `gen_id`.
fn gen_standalone_through(
    gen_id: u64,
    bases: &[BaseSummary],
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
) -> u64 {
    let from_bases = bases
        .iter()
        .filter(|b| b.key.gen_id == gen_id)
        .map(|b| b.through_sec)
        .max()
        .unwrap_or(0);
    let from_segs = segments
        .iter()
        .filter(|s| s.gen_id == gen_id && !s.open_epoch)
        .map(|s| s.through)
        .max()
        .unwrap_or(0);
    let from_marks = through_marks
        .iter()
        .filter(|m| m.gen_id == gen_id)
        .map(|m| m.through)
        .max()
        .unwrap_or(0);
    from_bases.max(from_segs).max(from_marks)
}

/// Verifies unbroken segment-chain continuity from `last_covered_ts` into `seg` on `gen_id`.
///
/// - `Link::Gap` past `base_snap_ts` breaks continuity (`Unrestorable::Gap`).
/// - `Link::Whole(prev_ts)` requires `prev_ts <= last_covered_ts` (allowing overlapping retried
///   segments while refusing any missing intermediate segment with `Unrestorable::Short`).
/// - `None` (unlinked segments) requires direct contiguity `seg.first_ts <= last_covered_ts + 1`.
fn check_segment_link(
    gen_id: u64,
    base_snap_ts: u64,
    last_covered_ts: u64,
    seg: &RedoSegmentKey,
) -> Result<(), Unrestorable> {
    match seg.link {
        Some(Link::Gap) => {
            if seg.first_ts > base_snap_ts {
                return Err(Unrestorable::Gap(gen_id));
            }
        }
        Some(Link::Whole(prev_ts)) => {
            if prev_ts > last_covered_ts {
                return Err(Unrestorable::Short {
                    generation: gen_id,
                    archived: seg.last_ts,
                    replayed: last_covered_ts,
                });
            }
        }
        None => {
            if seg.first_ts > last_covered_ts.saturating_add(1) {
                return Err(Unrestorable::Short {
                    generation: gen_id,
                    archived: seg.last_ts,
                    replayed: last_covered_ts,
                });
            }
        }
    }
    Ok(())
}

struct PlannedSegments {
    segments: Vec<usize>,
    witness: Option<usize>,
}

/// Checks whether a standalone generation's segments starting after `base.key.snap_ts` form an
/// unbroken contiguous chain to `target_sec` with no missing segment or unbridged `Link::Gap`.
fn standalone_gen_segments_for_base(
    base: &BaseSummary,
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
    target_sec: u64,
) -> Result<Option<PlannedSegments>, Unrestorable> {
    let gen_id = base.key.gen_id;
    let mut gen_indices: Vec<usize> = segments
        .iter()
        .enumerate()
        .filter(|(_, s)| s.gen_id == gen_id && s.last_ts > base.key.snap_ts)
        .map(|(i, _)| i)
        .collect();
    gen_indices.sort_by_key(|&i| segments.get(i).map(|s| (s.first_ts, s.last_ts)));

    let mut kept = Vec::new();
    let mut witness: Option<usize> = None;
    let mut saw_past_target = false;
    let mut open_epoch = false;
    let mut max_covered_through = base.through_sec;
    let mut last_covered_ts = base.key.snap_ts;

    // Incorporate quiet through marks anchored directly on `base.snap_ts` (no post-base commits).
    for mark in through_marks
        .iter()
        .filter(|m| m.gen_id == gen_id && m.last_ts == base.key.snap_ts)
    {
        max_covered_through = max_covered_through.max(mark.through);
    }

    for idx in gen_indices {
        let Some(seg) = segments.get(idx) else {
            continue;
        };
        if !open_epoch && max_covered_through >= target_sec {
            return Ok(Some(PlannedSegments {
                segments: kept,
                witness,
            }));
        }
        // Verify unbroken predecessor linkage BEFORE allowing `min_sec > target_sec` to conclude
        // that no commit fell in the gap (`AC-T1.12.4`).
        check_segment_link(gen_id, base.key.snap_ts, last_covered_ts, seg)?;

        // Check for standalone mark-gap unknown range covering `target_sec`.
        if let Some(unknown) = seg.unknown_from
            && unknown <= target_sec
            && seg.marks.is_some_and(|(_, max_sec)| max_sec >= target_sec)
        {
            return Err(Unrestorable::Inexact {
                asked: target_sec,
                from: unknown,
            });
        }
        // If this closed segment begins strictly after `target_sec` (and we aren't finishing an
        // open multi-lane epoch), every commit `<= target_sec` is already covered by `kept`;
        // record it as the witness segment so restore authenticates its sealed header.
        if !open_epoch
            && !seg.open_epoch
            && let Some((min_sec, _)) = seg.marks
            && min_sec > target_sec
        {
            if let Some(unknown) = seg.unknown_from
                && unknown <= target_sec
            {
                return Err(Unrestorable::Inexact {
                    asked: target_sec,
                    from: unknown,
                });
            }
            saw_past_target = true;
            witness = Some(idx);
            break;
        }
        kept.push(idx);
        last_covered_ts = last_covered_ts.max(seg.last_ts);
        open_epoch = seg.open_epoch;
        if !open_epoch {
            max_covered_through = max_covered_through.max(seg.through);
            for mark in through_marks
                .iter()
                .filter(|m| m.gen_id == gen_id && m.last_ts == seg.last_ts)
            {
                max_covered_through = max_covered_through.max(mark.through);
            }
            if let Some((min_sec, max_sec)) = seg.marks {
                max_covered_through = max_covered_through.max(min_sec.saturating_sub(1));
                if max_sec > target_sec {
                    saw_past_target = true;
                    break;
                }
            }
        }
    }

    if open_epoch {
        return Err(Unrestorable::Short {
            generation: gen_id,
            archived: last_covered_ts,
            replayed: base.key.snap_ts,
        });
    }

    // Also accept a quiet through mark anchored on the highest covered `last_ts`.
    for mark in through_marks
        .iter()
        .filter(|m| m.gen_id == gen_id && m.last_ts == last_covered_ts)
    {
        max_covered_through = max_covered_through.max(mark.through);
    }

    if saw_past_target || max_covered_through >= target_sec {
        Ok(Some(PlannedSegments {
            segments: kept,
            witness,
        }))
    } else {
        Ok(None)
    }
}

/// Plans an exact-cut standalone PITR restore to `target_sec` (`§1.5`).
///
/// Refuses:
/// - `BeforeArchive`: `target_sec` precedes the earliest archived commit/base second.
/// - `NotYetArchived`: archive is not yet whole through `target_sec`.
/// - `Inexact`: `target_sec` falls inside an `unknown_from` range.
/// - `Short` / `Gap` / `NoBase`: missing segment or no preceding base reaches `target_sec` on an
///   unbroken chain.
pub fn plan_standalone(
    bases: &[BaseSummary],
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
    target_sec: u64,
) -> Result<StandalonePlan, Unrestorable> {
    let first_base_sec = bases
        .iter()
        .filter_map(|b| b.snap_commit_sec.filter(|&s| s > 0))
        .min();
    let first_seg_sec = segments
        .iter()
        .filter_map(|s| s.marks.map(|(lo, _)| lo))
        .min();
    let first_sec = match (first_base_sec, first_seg_sec) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let Some(first_sec) = first_sec else {
        // An empty base at `snap_ts == 0` with explicit through mark can still answer cuts <= through.
        let max_through = through_marks
            .iter()
            .map(|m| m.through)
            .chain(bases.iter().map(|b| b.through_sec))
            .max()
            .unwrap_or(0);
        if max_through == 0 || target_sec > max_through {
            return Err(if bases.is_empty() && segments.is_empty() {
                Unrestorable::BeforeArchive(target_sec)
            } else {
                Unrestorable::NotYetArchived {
                    asked: target_sec,
                    through: max_through,
                }
            });
        }
        let base = bases
            .iter()
            .max_by_key(|b| (b.key.gen_id, b.key.snap_ts, b.key.id))
            .cloned()
            .ok_or(Unrestorable::NoBase(target_sec))?;
        return Ok(StandalonePlan {
            base,
            segments: Vec::new(),
            witness: None,
            target_sec,
        });
    };

    if target_sec < first_sec {
        return Err(Unrestorable::BeforeArchive(target_sec));
    }

    // Check archive-wide whole-through second across all generations (ignoring unsealed
    // `open_epoch` segments until their closing seal lands).
    let mut max_through = 0u64;
    for b in bases {
        max_through = max_through.max(b.through_sec);
    }
    for s in segments {
        if !s.open_epoch {
            max_through = max_through.max(s.through);
            if let Some((min_sec, _)) = s.marks {
                max_through = max_through.max(min_sec.saturating_sub(1));
            }
        }
    }
    for m in through_marks {
        max_through = max_through.max(m.through);
    }
    if target_sec > max_through {
        let covered_by_unbridged_gap = segments.iter().any(|s| {
            !s.open_epoch
                && s.link == Some(Link::Gap)
                && s.marks
                    .is_some_and(|(lo, hi)| target_sec >= lo && target_sec <= hi)
                && !bases
                    .iter()
                    .any(|b| b.key.gen_id == s.gen_id && b.key.snap_ts >= s.first_ts)
        });
        if covered_by_unbridged_gap {
            return Err(Unrestorable::NoBase(target_sec));
        }
        return Err(Unrestorable::NotYetArchived {
            asked: target_sec,
            through: max_through,
        });
    }

    // Check whether any segment explicitly marks `target_sec` inside an unknown stretch before
    // trying bases (ensuring `Inexact` surfaces cleanly even if no base bridges that gap).
    for seg in segments {
        if let Some(unknown) = seg.unknown_from
            && unknown <= target_sec
            && seg.marks.is_some_and(|(_, max_sec)| max_sec >= target_sec)
        {
            return Err(Unrestorable::Inexact {
                asked: target_sec,
                from: unknown,
            });
        }
    }

    // Try candidate bases newest-first with `base.snap_commit_sec <= target_sec`.
    let mut candidates: Vec<&BaseSummary> = bases
        .iter()
        .filter(|b| b.snap_commit_sec.unwrap_or(0) <= target_sec)
        .collect();
    candidates.sort_by(|a, b| {
        (b.key.gen_id, b.key.snap_ts, b.key.id).cmp(&(a.key.gen_id, a.key.snap_ts, a.key.id))
    });

    let mut chain_err: Option<Unrestorable> = None;
    for base in candidates {
        match standalone_gen_segments_for_base(base, segments, through_marks, target_sec) {
            Ok(Some(planned)) => {
                return Ok(StandalonePlan {
                    base: base.clone(),
                    segments: planned.segments,
                    witness: planned.witness,
                    target_sec,
                });
            }
            Ok(None) => {}
            Err(e @ Unrestorable::Inexact { .. }) => return Err(e),
            Err(e) => {
                if chain_err.is_none() {
                    chain_err = Some(e);
                }
            }
        }
    }

    // Distinguish an unbridged generation gap (`Link::Gap`) or missing segment (`Short`) from
    // simply having no preceding base.
    if let Some(gap_gen) = segments
        .iter()
        .filter(|s| s.link == Some(Link::Gap))
        .filter(|s| gen_standalone_through(s.gen_id, bases, segments, through_marks) >= target_sec)
        .map(|s| s.gen_id)
        .max()
    {
        return Err(Unrestorable::Gap(gap_gen));
    }
    if let Some(err) = chain_err {
        return Err(err);
    }
    Err(Unrestorable::NoBase(target_sec))
}

/// Plans an exact-cut replicated Raft PITR restore to `target_sec` using the exact `§1.5` rule:
/// 1. Find earliest committed `PitrClose` `M` with `M.closed_sec >= target_sec`.
/// 2. No such `M` -> `Unrestorable::NotYetArchived` (off-log heartbeats NEVER finalize `T`).
/// 3. `M.up_to_index < earliest_base.snap_raft_index` -> `Unrestorable::BeforeArchive`.
/// 4. `M.unknown_from.is_some_and(|u| u <= target_sec)` -> `Unrestorable::Inexact`.
/// 5. Otherwise restore exact prefix through `M.up_to_index` (`RecoveryCut::RaftIndex`).
pub fn plan_replicated(
    bases: &[BaseSummary],
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
    closes: &[PitrClose],
    target_sec: u64,
) -> Result<ReplicatedPlan, Unrestorable> {
    validate_pitr_closes(closes)?;

    let Some(close) = closes.iter().copied().find(|c| c.closed_sec >= target_sec) else {
        let max_closed = closes.last().map_or(0, |c| c.closed_sec);
        return Err(Unrestorable::NotYetArchived {
            asked: target_sec,
            through: max_closed,
        });
    };

    // Expired seconds whose matched `PitrClose` precedes every remaining base refuse cleanly as
    // `BeforeArchive` instead of snapping forward to a future `PitrClose` (`AC-T1.12.1`).
    if let Some(min_base_idx) = bases.iter().map(|b| b.snap_raft_index.unwrap_or(0)).min()
        && close.up_to_index < min_base_idx
    {
        return Err(Unrestorable::BeforeArchive(target_sec));
    }

    if let Some(from) = close.unknown_from
        && from <= target_sec
    {
        return Err(Unrestorable::Inexact {
            asked: target_sec,
            from,
        });
    }

    let up_to_index = close.up_to_index;

    // Candidate bases newest-first whose `snap_raft_index <= up_to_index`.
    let mut candidates: Vec<&BaseSummary> = bases
        .iter()
        .filter(|b| b.snap_raft_index.unwrap_or(0) <= up_to_index)
        .collect();
    candidates.sort_by(|a, b| {
        (
            b.snap_raft_index.unwrap_or(0),
            b.key.gen_id,
            b.key.snap_ts,
            b.key.id,
        )
            .cmp(&(
                a.snap_raft_index.unwrap_or(0),
                a.key.gen_id,
                a.key.snap_ts,
                a.key.id,
            ))
    });

    let mut chain_err: Option<Unrestorable> = None;
    for base in candidates {
        let base_idx = base.snap_raft_index.unwrap_or(0);
        if base_idx == up_to_index {
            return Ok(ReplicatedPlan {
                base: base.clone(),
                segments: Vec::new(),
                witness: None,
                close,
                up_to_index,
            });
        }
        match replicated_gen_segments_for_base(base, segments, through_marks, up_to_index) {
            Ok(Some(planned)) => {
                return Ok(ReplicatedPlan {
                    base: base.clone(),
                    segments: planned.segments,
                    witness: planned.witness,
                    close,
                    up_to_index,
                });
            }
            Ok(None) => {}
            Err(e) => {
                if chain_err.is_none() {
                    chain_err = Some(e);
                }
            }
        }
    }

    if let Some(err) = chain_err {
        return Err(err);
    }
    if let Some(gap_gen) = segments
        .iter()
        .filter(|s| s.link == Some(Link::Gap))
        .map(|s| s.gen_id)
        .max()
    {
        return Err(Unrestorable::Gap(gap_gen));
    }
    Err(Unrestorable::NoBase(target_sec))
}

fn replicated_gen_segments_for_base(
    base: &BaseSummary,
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
    up_to_index: u64,
) -> Result<Option<PlannedSegments>, Unrestorable> {
    let gen_id = base.key.gen_id;
    let mut gen_indices: Vec<usize> = segments
        .iter()
        .enumerate()
        .filter(|(_, s)| s.gen_id == gen_id && s.last_ts > base.key.snap_ts)
        .map(|(i, _)| i)
        .collect();
    gen_indices.sort_by_key(|&i| segments.get(i).map(|s| (s.first_ts, s.last_ts)));

    let mut kept = Vec::new();
    let mut witness: Option<usize> = None;
    let mut max_shipped_index = base.snap_raft_index.unwrap_or(0);
    let mut last_covered_ts = base.key.snap_ts;

    for mark in through_marks
        .iter()
        .filter(|m| m.gen_id == gen_id && m.last_ts == base.key.snap_ts)
    {
        max_shipped_index = max_shipped_index.max(mark.through);
    }

    let mut reached_past = false;
    let mut open_epoch = false;
    for idx in gen_indices {
        let Some(seg) = segments.get(idx) else {
            continue;
        };
        if !open_epoch && max_shipped_index >= up_to_index {
            return Ok(Some(PlannedSegments {
                segments: kept,
                witness,
            }));
        }
        // Verify unbroken predecessor linkage BEFORE allowing `min_idx > up_to_index` to conclude
        // no commit fell in the gap (`AC-T1.12.4`).
        check_segment_link(gen_id, base.key.snap_ts, last_covered_ts, seg)?;

        if !open_epoch
            && !seg.open_epoch
            && let Some((min_idx, _)) = seg.marks
            && min_idx > up_to_index
        {
            reached_past = true;
            witness = Some(idx);
            break;
        }
        kept.push(idx);
        last_covered_ts = last_covered_ts.max(seg.last_ts);
        open_epoch = seg.open_epoch;
        if !open_epoch {
            max_shipped_index = max_shipped_index.max(seg.through);
            for mark in through_marks
                .iter()
                .filter(|m| m.gen_id == gen_id && m.last_ts == seg.last_ts)
            {
                max_shipped_index = max_shipped_index.max(mark.through);
            }
            if let Some((_, max_idx)) = seg.marks {
                max_shipped_index = max_shipped_index.max(max_idx);
                if max_idx >= up_to_index {
                    reached_past = true;
                    break;
                }
            }
        }
    }

    if open_epoch {
        return Err(Unrestorable::Short {
            generation: gen_id,
            archived: last_covered_ts,
            replayed: base.key.snap_ts,
        });
    }

    for mark in through_marks
        .iter()
        .filter(|m| m.gen_id == gen_id && m.last_ts == last_covered_ts)
    {
        max_shipped_index = max_shipped_index.max(mark.through);
    }

    if reached_past || max_shipped_index >= up_to_index {
        Ok(Some(PlannedSegments {
            segments: kept,
            witness,
        }))
    } else {
        Ok(None)
    }
}

/// Newest restorable standalone second covered whole by the archive, walking back past unbridged
/// gaps or inexact stretches at the archive tip just like [`newest_replicated_second`].
#[must_use]
pub fn newest_standalone_second(
    bases: &[BaseSummary],
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
) -> Option<u64> {
    let mut candidates: Vec<u64> = Vec::new();
    for b in bases {
        if b.through_sec > 0 {
            candidates.push(b.through_sec);
        }
        if let Some(sec) = b.snap_commit_sec.filter(|&s| s > 0) {
            candidates.push(sec);
        }
    }
    for s in segments {
        if s.through > 0 {
            candidates.push(s.through);
        }
        if let Some((lo, hi)) = s.marks {
            if hi > 0 {
                candidates.push(hi);
            }
            if lo > 0 {
                candidates.push(lo);
                let prev = lo.saturating_sub(1);
                if prev > 0 {
                    candidates.push(prev);
                }
            }
        }
        if let Some(unknown) = s.unknown_from {
            let before = unknown.saturating_sub(1);
            if before > 0 {
                candidates.push(before);
            }
        }
    }
    for m in through_marks {
        if m.through > 0 {
            candidates.push(m.through);
        }
    }
    candidates.sort_unstable_by(|a, b| b.cmp(a));
    candidates.dedup();
    candidates
        .into_iter()
        .find(|&sec| plan_standalone(bases, segments, through_marks, sec).is_ok())
}

/// Newest restorable replicated second finalized by a committed [`PitrClose`].
pub fn newest_replicated_second(
    bases: &[BaseSummary],
    segments: &[RedoSegmentKey],
    through_marks: &[ThroughKey],
    closes: &[PitrClose],
) -> Result<Option<u64>, Unrestorable> {
    validate_pitr_closes(closes)?;
    for close in closes.iter().rev() {
        let sec = close.closed_sec;
        if plan_replicated(bases, segments, through_marks, closes, sec).is_ok() {
            return Ok(Some(sec));
        }
    }
    Ok(None)
}

/// Archive snapshot passed to pure retention planners ([`expired_standalone`],
/// [`expired_replicated`]).
pub struct RetentionInput<'a> {
    pub prefix: &'a str,
    pub bases: &'a [BaseSummary],
    pub segments: &'a [RedoSegmentKey],
    pub chunks: &'a [(u64, String)],
    pub through_marks: &'a [(ThroughKey, String)],
    pub now_sec: u64,
    pub retention_secs: u64,
}

/// Keys of expired objects under standalone retention (`now_sec.saturating_sub(retention_secs)`).
///
/// Strictly retains the newest base needed to restore `oldest_kept_sec`, every newer base, all
/// chunks belonging to retained bases, and every redo segment / through mark needed to restore any
/// unexpired second `>= oldest_kept_sec`.
#[must_use]
pub fn expired_standalone(input: &RetentionInput<'_>) -> Vec<String> {
    let oldest = input.now_sec.saturating_sub(input.retention_secs);
    let covered_indices = cover(input.segments);
    let covered: Vec<RedoSegmentKey> = covered_indices
        .into_iter()
        .filter_map(|i| input.segments.get(i).cloned())
        .collect();
    let marks_only: Vec<ThroughKey> = input.through_marks.iter().map(|(m, _)| *m).collect();
    let Ok(plan) = plan_standalone(input.bases, &covered, &marks_only, oldest) else {
        return Vec::new();
    };
    collect_expired_keys(
        input.prefix,
        &plan.base,
        input.bases,
        input.segments,
        input.chunks,
        input.through_marks,
    )
}

/// Keys of expired objects under replicated retention (`now_sec.saturating_sub(retention_secs)`).
///
/// Retains the newest expired boundary [`PitrClose`] strictly before `oldest` (at most one
/// sentinel object) so expired seconds `< oldest` continue to match their expired prefix and refuse
/// with [`Unrestorable::BeforeArchive`] rather than snapping forward to a future `PitrClose`.
#[must_use]
pub fn expired_replicated(input: &RetentionInput<'_>, closes: &[PitrClose]) -> Vec<String> {
    let oldest = input.now_sec.saturating_sub(input.retention_secs);
    let covered_indices = cover(input.segments);
    let covered: Vec<RedoSegmentKey> = covered_indices
        .into_iter()
        .filter_map(|i| input.segments.get(i).cloned())
        .collect();
    let marks_only: Vec<ThroughKey> = input.through_marks.iter().map(|(m, _)| *m).collect();
    let Ok(plan) = plan_replicated(input.bases, &covered, &marks_only, closes, oldest) else {
        return Vec::new();
    };
    let mut gone = collect_expired_keys(
        input.prefix,
        &plan.base,
        input.bases,
        input.segments,
        input.chunks,
        input.through_marks,
    );
    let min_kept_base_idx = input
        .bases
        .iter()
        .filter(|b| base_kept_by_retention(b, &plan.base))
        .map(|b| b.snap_raft_index.unwrap_or(0))
        .min()
        .unwrap_or(0);
    let boundary_sec = closes
        .iter()
        .filter(|c| {
            c.up_to_index < min_kept_base_idx
                && c.closed_sec < oldest
                && c.closed_sec < plan.close.closed_sec
        })
        .map(|c| c.closed_sec)
        .max();
    if let Some(boundary) = boundary_sec {
        for close in closes {
            if close.closed_sec < boundary {
                gone.push(PitrCloseKey { close: *close }.key(input.prefix));
            }
        }
    }
    gone
}

fn base_kept_by_retention(candidate: &BaseSummary, keep_base: &BaseSummary) -> bool {
    candidate.key.id == keep_base.key.id
        || candidate.key.gen_id > keep_base.key.gen_id
        || (candidate.key.gen_id == keep_base.key.gen_id
            && candidate.key.snap_ts >= keep_base.key.snap_ts
            && candidate.key.id >= keep_base.key.id)
}

fn collect_expired_keys(
    prefix: &str,
    keep_base: &BaseSummary,
    bases: &[BaseSummary],
    segments: &[RedoSegmentKey],
    chunks: &[(u64, String)],
    through_marks: &[(ThroughKey, String)],
) -> Vec<String> {
    let keep_gen = keep_base.key.gen_id;
    let keep_snap_ts = keep_base.key.snap_ts;

    let mut kept_base_ids: Vec<u64> = Vec::new();
    let mut gone: Vec<String> = Vec::new();

    for b in bases {
        if base_kept_by_retention(b, keep_base) {
            kept_base_ids.push(b.key.id);
        } else {
            gone.push(b.key.key(prefix));
        }
    }

    for (base_id, key) in chunks {
        if !kept_base_ids.contains(base_id) {
            gone.push(key.clone());
        }
    }

    for seg in segments {
        let drop_seg =
            seg.gen_id < keep_gen || (seg.gen_id == keep_gen && seg.last_ts <= keep_snap_ts);
        if drop_seg {
            gone.push(seg.key(prefix));
        }
    }

    for (mark, key) in through_marks {
        let drop_mark =
            mark.gen_id < keep_gen || (mark.gen_id == keep_gen && mark.last_ts < keep_snap_ts);
        if drop_mark {
            gone.push(key.clone());
        }
    }

    gone
}

/// Whether a new base backup is due (`docs/design/backup.md`, "No picked numbers"): due when no
/// base covers the current generation, after a generation gap, when redo shipped since the latest
/// base outweighs that base's bytes, or when measured restore rates would breach `objective_s`
/// (`AC-T1.12.3`).
#[must_use]
pub fn base_due(
    base_bytes: Option<u64>,
    redo_since_base: u64,
    after_gap: bool,
    rates: Option<Rates>,
    objective_s: f64,
) -> bool {
    super::super::plan::base_due(
        base_bytes,
        after_gap,
        redo_since_base,
        None,
        rates,
        objective_s,
    )
}
