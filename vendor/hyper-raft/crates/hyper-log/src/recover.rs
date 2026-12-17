//! Creating a log and opening one (docs/design/raft-log.md §6).

use std::collections::HashMap;

use hyper_block::block::BlockFile;
use hyper_block::buf::{AlignedBuf, Alignment, MAX_BUFFER};

use hyper_seal::log::FrameMac;

use crate::format::{self, FRAME_HEADER_BYTES, FrameHeader, MAC_LEN, Owned, SegmentHeader};
use crate::seal::Sealer;
use crate::state::{self, Live, Place, Replayed, Slot};
use crate::state::{Head, Segments, State};
use crate::{Config, LogError, QuarantineRecovery, QuarantinedGroup, Recovery};

/// What a cached window lookup at a frame offset found before any uncached retry.
enum CachedFrame {
    /// A verified frame at `window[from..to]`, with its padded byte length.
    Frame(FrameHeader, usize, usize, u64),
    /// No frame of this segment at this offset.
    End,
    /// A frame of this segment that failed length or checksum validation.
    Invalid,
}

/// What a frame's position holds.
pub(crate) enum Found<'a> {
    /// A verified frame: its header, its bytes and its padded length.
    Frame(FrameHeader, &'a [u8], u64),
    /// No frame of this segment: its frames end before here.
    End,
    /// A frame of this segment whose checksum fails, or that runs past the segment or file.
    Invalid,
}

/// Which segment a frame must name to be one of its frames.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Segment {
    pub(crate) log: u128,
    pub(crate) incarnation: u64,
    pub(crate) nonce: u64,
}

/// Reads a log file's frames through a window of one segment's bytes, the most any frame
/// takes. A frame the window holds is verified there, and the window moves to the start of one
/// it does not hold, which then lies wholly within it. A walk of a segment, or a search of its
/// blocks, then reads it in one read, or two where the walk began part way; each frame took a
/// read of its first block, another of the whole frame and a look at the file's length, and a
/// search read the segment a block at a time (audit P07).
pub(crate) struct Reader<'a, F> {
    file: &'a F,
    align: Alignment,
    /// The file's length when the reader was made: nothing writes the file while a reader
    /// walks it.
    len: u64,
    window: AlignedBuf,
    /// The file offset of the window's first byte, and the bytes it holds.
    start: u64,
    held: u64,
    /// A sealed log's framing MAC: every frame it reads is checked against it once its CRC holds.
    mac: Option<FrameMac>,
    /// Frames whose cached window read failed but an independent direct `read_exact_at` verified
    /// cleanly (transient read glitch).
    transient_reads: u64,
}

impl<'a, F: BlockFile> Reader<'a, F> {
    /// A reader of `file` whose window holds `segment_bytes`, checking a sealed log's frames
    /// against `mac`.
    pub(crate) fn new(
        file: &'a F,
        align: Alignment,
        segment_bytes: u64,
        mac: Option<FrameMac>,
    ) -> Result<Self, LogError> {
        let size = usize::try_from(segment_bytes).map_err(|_| LogError::Config("segment"))?;
        Ok(Self {
            file,
            align,
            len: file.len()?,
            window: AlignedBuf::zeroed(size, align).map_err(|e| LogError::Disk(e.into()))?,
            start: 0,
            held: 0,
            mac,
            transient_reads: 0,
        })
    }

    /// Count of frames rescued by an uncached direct double-read after the window read failed.
    pub(crate) fn transient_reads(&self) -> u64 {
        self.transient_reads
    }

    /// Ensures the window holds `[at, at + n)` and returns the `(from, to)` slice range inside
    /// `self.window`. `None` when the range runs past the file or window capacity.
    fn window_range(&mut self, at: u64, n: u64) -> Result<Option<(usize, usize)>, LogError> {
        let Some(end) = at.checked_add(n).filter(|&e| e <= self.len) else {
            return Ok(None);
        };
        if at < self.start || end > self.start.saturating_add(self.held) {
            let capacity = u64::try_from(self.window.capacity()).unwrap_or(0);
            if n > capacity {
                return Ok(None);
            }
            // Whole blocks: the file's end may fall within one, past the last frame.
            let want = self
                .align
                .down_u64(capacity.min(self.len.saturating_sub(at)));
            self.held = 0;
            self.window
                .set_len(usize::try_from(want).unwrap_or(0))
                .map_err(|e| LogError::Disk(e.into()))?;
            self.file.read_exact_at(self.window.as_mut_slice(), at)?;
            self.start = at;
            self.held = want;
        }
        let from = usize::try_from(at.saturating_sub(self.start)).unwrap_or(usize::MAX);
        let to = usize::try_from(end.saturating_sub(self.start)).unwrap_or(usize::MAX);
        Ok(self.window.as_slice().get(from..to).map(|_| (from, to)))
    }

    /// File bytes `[at, at + n)`, `n` at most the window's size, moving the window to `at` when
    /// it does not hold them. `None` when they run past the file.
    fn bytes(&mut self, at: u64, n: u64) -> Result<Option<&[u8]>, LogError> {
        let Some((from, to)) = self.window_range(at, n)? else {
            return Ok(None);
        };
        Ok(self.window.as_slice().get(from..to))
    }

    /// The header in the block at `offset`, if one decodes there, not yet verified.
    fn header(&mut self, offset: u64) -> Result<Option<FrameHeader>, LogError> {
        let block = block_of(self.align)?;
        Ok(self.bytes(offset, block)?.and_then(FrameHeader::decode))
    }

    /// Computes a header's aligned byte length if it fits inside `[offset, end)` and the file.
    fn padded_fit(&self, header: &FrameHeader, offset: u64, end: u64) -> Option<u64> {
        let frame_len = header.frame_len().and_then(|l| u64::try_from(l).ok())?;
        let padded = self.align.up_u64(frame_len)?;
        offset
            .checked_add(padded)
            .filter(|&e| e <= end && e <= self.len)?;
        Some(padded)
    }

    /// Checks whether `header` belongs to `segment` and matches this log's sealing mode.
    fn matches_segment(&self, segment: Segment, header: &FrameHeader) -> Result<bool, LogError> {
        if header.log != segment.log
            || header.incarnation != segment.incarnation
            || header.nonce != segment.nonce
        {
            return Ok(false);
        }
        self.ours(header)
    }

    /// Verifies a frame's CRC and, when sealed, its framing MAC.
    fn verify_frame(&self, header: &FrameHeader, bytes: &[u8]) -> Result<bool, LogError> {
        if !header.verifies(bytes) {
            return Ok(false);
        }
        if let Some(mac) = &self.mac {
            check_frame_mac(mac, header, bytes)?;
        }
        Ok(true)
    }

    /// Reads and verifies the frame of `segment` at `offset` through the cached window.
    fn frame_at_cached(
        &mut self,
        segment: Segment,
        offset: u64,
        end: u64,
    ) -> Result<CachedFrame, LogError> {
        let block = block_of(self.align)?;
        if offset
            .checked_add(block)
            .is_none_or(|e| e > end || e > self.len)
        {
            return Ok(CachedFrame::End);
        }
        let Some(header) = self.header(offset)? else {
            return Ok(CachedFrame::End);
        };
        if !self.matches_segment(segment, &header)? {
            return Ok(CachedFrame::End);
        }
        let Some(padded) = self.padded_fit(&header, offset, end) else {
            return Ok(CachedFrame::Invalid);
        };
        let Some((from, to)) = self.window_range(offset, padded)? else {
            return Ok(CachedFrame::Invalid);
        };
        let verified = self
            .window
            .as_slice()
            .get(from..to)
            .map(|bytes| self.verify_frame(&header, bytes))
            .transpose()?
            .unwrap_or(false);
        if verified {
            Ok(CachedFrame::Frame(header, from, to, padded))
        } else {
            Ok(CachedFrame::Invalid)
        }
    }

    /// Performs an independent uncached direct `file.read_exact_at` bypassing `self.window` to
    /// distinguish a transient read glitch from persistent disk corruption or a genuine torn tail.
    fn read_frame_direct(
        &self,
        segment: Segment,
        offset: u64,
        end: u64,
    ) -> Result<Option<(FrameHeader, AlignedBuf, u64)>, LogError> {
        let block = block_of(self.align)?;
        if offset
            .checked_add(block)
            .is_none_or(|e| e > end || e > self.len)
        {
            return Ok(None);
        }
        let first = self.read_direct_buf(offset, block)?;
        let Some(header) = FrameHeader::decode(first.as_slice()) else {
            return Ok(None);
        };
        if !self.matches_segment(segment, &header)? {
            return Ok(None);
        }
        let Some(padded) = self.padded_fit(&header, offset, end) else {
            return Ok(None);
        };
        let buf = if padded == block {
            first
        } else {
            let full = self.read_direct_buf(offset, padded)?;
            if !same_frame_header(full.as_slice(), first.as_slice()) {
                return Ok(None);
            }
            full
        };
        if self.verify_frame(&header, buf.as_slice())? {
            Ok(Some((header, buf, padded)))
        } else {
            Ok(None)
        }
    }

    /// Allocates an aligned buffer of `len` bytes and reads `[offset, offset + len)` directly from
    /// `self.file`, bypassing `self.window`.
    fn read_direct_buf(&self, offset: u64, len: u64) -> Result<AlignedBuf, LogError> {
        let size = usize::try_from(len).map_err(|_| LogError::Damaged("a frame past usize"))?;
        let mut buf = AlignedBuf::zeroed(size, self.align).map_err(|e| LogError::Disk(e.into()))?;
        buf.set_len(size).map_err(|e| LogError::Disk(e.into()))?;
        self.file.read_exact_at(buf.as_mut_slice(), offset)?;
        Ok(buf)
    }

    /// Copies verified direct-read bytes into `self.window` (patching in-place when inside the
    /// active window so cached sibling frames stay intact) and returns the verified slice.
    fn install_verified(&mut self, offset: u64, bytes: &[u8]) -> Result<&[u8], LogError> {
        let len = u64::try_from(bytes.len()).map_err(|_| LogError::Damaged("a frame past u64"))?;
        let end = offset
            .checked_add(len)
            .ok_or(LogError::Damaged("an offset past u64"))?;
        let in_window = offset >= self.start && end <= self.start.saturating_add(self.held);
        let (from, to) = if in_window {
            let from = usize::try_from(offset.saturating_sub(self.start))
                .map_err(|_| LogError::Damaged("an offset past usize"))?;
            let to = from
                .checked_add(bytes.len())
                .ok_or(LogError::Damaged("an offset past usize"))?;
            (from, to)
        } else {
            self.held = 0;
            self.window
                .set_len(bytes.len())
                .map_err(|e| LogError::Disk(e.into()))?;
            self.start = offset;
            self.held = len;
            (0, bytes.len())
        };
        let dst = self
            .window
            .as_mut_slice()
            .get_mut(from..to)
            .ok_or(LogError::Damaged("a verified frame past window"))?;
        dst.copy_from_slice(bytes);
        self.window
            .as_slice()
            .get(from..to)
            .ok_or(LogError::Damaged("a verified frame past window"))
    }

    /// Re-reads `offset` directly bypassing `self.window` after a failing cached read.
    fn retry_direct(
        &mut self,
        segment: Segment,
        offset: u64,
        end: u64,
        tampered: Option<&'static str>,
    ) -> Result<Found<'_>, LogError> {
        match self.read_frame_direct(segment, offset, end)? {
            Some((header, buf, padded)) => {
                self.transient_reads = self.transient_reads.saturating_add(1);
                let slice = self.install_verified(offset, buf.as_slice())?;
                Ok(Found::Frame(header, slice, padded))
            }
            None => match tampered {
                Some(msg) => Err(LogError::Tampered(msg)),
                None => Ok(Found::Invalid),
            },
        }
    }

    /// Independent uncached direct check at a tail stop (`Found::End`) before `erase()` runs,
    /// catching transient glitches that corrupted a valid tail frame's header in `self.window`.
    fn retry_tail_direct(
        &mut self,
        segment: Segment,
        offset: u64,
        end: u64,
    ) -> Result<Option<(FrameHeader, u64)>, LogError> {
        let Some((header, buf, padded)) = self.read_frame_direct(segment, offset, end)? else {
            return Ok(None);
        };
        self.transient_reads = self.transient_reads.saturating_add(1);
        let _ = self.install_verified(offset, buf.as_slice())?;
        Ok(Some((header, padded)))
    }

    /// The frame of `segment` at `offset`, reading no further than `end`, the segment's end.
    pub(crate) fn frame_at(
        &mut self,
        segment: Segment,
        offset: u64,
        end: u64,
    ) -> Result<Found<'_>, LogError> {
        match self.frame_at_cached(segment, offset, end) {
            Ok(CachedFrame::Frame(header, from, to, padded)) => {
                let bytes = self
                    .window
                    .as_slice()
                    .get(from..to)
                    .ok_or(LogError::Damaged("a frame past window"))?;
                Ok(Found::Frame(header, bytes, padded))
            }
            Ok(CachedFrame::End) => Ok(Found::End),
            Ok(CachedFrame::Invalid) => self.retry_direct(segment, offset, end, None),
            Err(LogError::Tampered(msg)) => self.retry_direct(segment, offset, end, Some(msg)),
            Err(other) => Err(other),
        }
    }

    /// Whether a frame of this log's ID is of its kind. A sealed log writes no frame of format 3:
    /// one of its own there was put there by someone else. An unsealed log reads a sealed frame as
    /// no frame of its own.
    fn ours(&self, header: &FrameHeader) -> Result<bool, LogError> {
        match (self.mac.is_some(), header.sealed) {
            (true, false) => Err(LogError::Tampered("an unsealed frame in a sealed log")),
            (false, true) => Ok(false),
            _ => Ok(true),
        }
    }

    /// Whether `segment` holds a valid frame after the block at `from`, up to `end`, with a
    /// sequence past `after`.
    fn later_frame(
        &mut self,
        segment: Segment,
        from: u64,
        end: u64,
        after: Option<u64>,
    ) -> Result<bool, LogError> {
        let block = block_of(self.align)?;
        let mut offset = from;
        loop {
            offset = match offset.checked_add(block) {
                Some(next) if next < end => next,
                _ => return Ok(false),
            };
            if let Found::Frame(header, ..) = self.frame_at(segment, offset, end)?
                && after.is_none_or(|seq| header.sequence > seq)
            {
                return Ok(true);
            }
        }
    }

    /// Whether a valid frame of log `log` from a segment newer than incarnation `above` lies
    /// in the blocks after the one at `first`, up to `end`, whatever segment header the slot
    /// holds.
    fn newer_frame(
        &mut self,
        log: u128,
        first: u64,
        end: u64,
        above: u64,
    ) -> Result<bool, LogError> {
        let block = block_of(self.align)?;
        let mut offset = first;
        loop {
            offset = match offset.checked_add(block) {
                Some(next)
                    if next < end && next.checked_add(block).is_some_and(|e| e <= self.len) =>
                {
                    next
                }
                _ => return Ok(false),
            };
            let Some(header) = self.header(offset)? else {
                continue;
            };
            if header.log != log || header.incarnation <= above {
                continue;
            }
            let segment = Segment {
                log,
                incarnation: header.incarnation,
                nonce: header.nonce,
            };
            if let Found::Frame(..) = self.frame_at(segment, offset, end)? {
                return Ok(true);
            }
        }
    }
}

/// Whether a persist record read whole is its log's: in a sealed log, sealed and its MAC holding
/// (checked once its CRC held, so a mismatch is tampering); in an unsealed one, unsealed.
fn check_record(
    record: &format::Persist,
    bytes: &[u8],
    sealer: Option<&Sealer>,
) -> Result<(), LogError> {
    match (sealer, record.sealed) {
        (Some(sealer), true) => {
            let len = record
                .encoded_len()
                .ok_or(LogError::Tampered("a persist record's length"))?;
            let end = len
                .checked_add(MAC_LEN)
                .ok_or(LogError::Tampered("a persist record's length"))?;
            let (Some(covered), Some(mac)) = (bytes.get(..len), bytes.get(len..end)) else {
                return Err(LogError::Tampered("a persist record cut short of its MAC"));
            };
            sealer.verify(covered, mac)
        }
        (Some(_), false) => Err(LogError::Tampered(
            "an unsealed persist record in a sealed log",
        )),
        (None, true) => Err(LogError::Foreign(
            "a sealed persist record in an unsealed log",
        )),
        (None, false) => Ok(()),
    }
}

/// Whether a sealed frame's MAC holds over its header and payload: checked once its CRC holds, so
/// a mismatch is tampering, never a torn write.
fn check_frame_mac(mac: &FrameMac, header: &FrameHeader, bytes: &[u8]) -> Result<(), LogError> {
    let at = header
        .mac_at()
        .ok_or(LogError::Tampered("a frame's length"))?;
    let end = at
        .checked_add(MAC_LEN)
        .ok_or(LogError::Tampered("a frame's length"))?;
    let (Some(covered), Some(tag)) = (bytes.get(..at), bytes.get(at..end)) else {
        return Err(LogError::Tampered("a frame cut short of its MAC"));
    };
    let expected = crate::seal::frame_mac(mac, covered, header.records)?;
    crate::seal::same_mac(&expected, tag)
}

/// Whether two direct reads of a multi-block frame returned identical frame header bytes.
fn same_frame_header(a: &[u8], b: &[u8]) -> bool {
    let (Some(a), Some(b)) = (
        a.get(..format::FRAME_HEADER_LEN),
        b.get(..format::FRAME_HEADER_LEN),
    ) else {
        return false;
    };
    a == b
}

fn block_of(align: Alignment) -> Result<u64, LogError> {
    u64::try_from(align.get()).map_err(|_| LogError::Config("block"))
}

pub(crate) fn check(config: &Config, align: Alignment, sealed: bool) -> Result<(), LogError> {
    let block = block_of(align)?;
    let blocks = config.segment_bytes.checked_div(block).unwrap_or(0);
    if !align.is_aligned_u64(config.segment_bytes) || blocks < 4 {
        return Err(LogError::Config(
            "a segment is a multiple of the alignment, four blocks at least",
        ));
    }
    // Recovery reads a segment through one window, and a frame may fill a segment.
    if config.segment_bytes > u64::try_from(MAX_BUFFER).unwrap_or(u64::MAX) {
        return Err(LogError::Config(
            "a segment fits one I/O buffer (hyper_block::buf::MAX_BUFFER)",
        ));
    }
    if u64::from(config.max_segments) < 3 {
        return Err(LogError::Config(
            "three segments at least: the head, its successor and one to reclaim into",
        ));
    }
    if config.max_groups == 0 || config.queue_submissions == 0 {
        return Err(LogError::Config(
            "room for one group and one submission at least",
        ));
    }
    let slot = persist_slot(config, align, sealed)?;
    let half = persist_half(config, align)?;
    if slot > half {
        return Err(LogError::Config(
            "a segment holds two persist records of the log's groups",
        ));
    }
    Ok(())
}

/// Bytes the file keeps before its first segment slot for persist records: one segment's
/// length, so that every frame lies at least that far from them (docs/design/raft-log.md §2).
pub(crate) fn persist_area(config: &Config) -> u64 {
    config.segment_bytes
}

/// Byte offset of the second persist slot: the block-aligned midpoint of the persist area
/// (`(blocks / 2) * block`, at least two blocks since `blocks >= 4`). Keeping odd sequences
/// at this fixed midpoint decouples slot 1 from `config.max_groups`.
pub(crate) fn persist_half(config: &Config, align: Alignment) -> Result<u64, LogError> {
    let block = block_of(align)?;
    let blocks = config
        .segment_bytes
        .checked_div(block)
        .ok_or(LogError::Config("block"))?;
    let half_blocks = blocks.checked_div(2).ok_or(LogError::Config("block"))?;
    let min_half = block
        .checked_mul(2)
        .ok_or(LogError::Config("persist half past u64"))?;
    half_blocks
        .checked_mul(block)
        .filter(|&half| half >= min_half)
        .ok_or(LogError::Config("persist half past u64"))
}

/// Bytes of one persist record of `config.max_groups` groups, and a sealed log's MAC after it,
/// padded to the block.
pub(crate) fn persist_slot(
    config: &Config,
    align: Alignment,
    sealed: bool,
) -> Result<u64, LogError> {
    format::persist_len(config.max_groups)
        .and_then(|len| len.checked_add(if sealed { MAC_LEN } else { 0 }))
        .and_then(|len| u64::try_from(len).ok())
        .and_then(|len| align.up_u64(len))
        .ok_or(LogError::Config("persist records past u64"))
}

/// The file offset of the persist slot of the frame of `sequence`: `0` for even sequences and
/// `half` ([`persist_half`]) for odd sequences.
pub(crate) fn persist_at(half: u64, sequence: u64) -> u64 {
    if sequence.is_multiple_of(2) { 0 } else { half }
}

/// Writes `record` at `at`, the start of a persist slot, padded to the block, a sealed log's MAC
/// after it.
pub(crate) fn write_record<F: BlockFile>(
    file: &F,
    record: &format::Persist,
    at: u64,
    sealer: Option<&Sealer>,
) -> Result<(), LogError> {
    let mut bytes = record
        .encode()
        .ok_or(LogError::TooLarge(record.groups.len()))?;
    if let Some(sealer) = sealer {
        let mac = sealer.mac(&bytes)?;
        bytes.extend_from_slice(&mac);
    }
    let mut buf = AlignedBuf::zeroed(bytes.len(), file.layout_block())
        .map_err(|e| LogError::Disk(e.into()))?;
    buf.extend_from_slice(&bytes)
        .map_err(|e| LogError::Disk(e.into()))?;
    let padded = buf.padded().map_err(|e| LogError::Disk(e.into()))?;
    file.write_all_at(padded, at)?;
    Ok(())
}

/// A lost frame's persist record as copied into the other slot before its restore is written:
/// the slot's offset and the record (docs/design/raft-log.md §6).
type RecordCopy = (u64, format::Persist);

/// A group's state to write back as it was after a frame that no longer reads, which its
/// persist record describes, before the log serves anyone (docs/design/raft-log.md §6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Restore {
    pub(crate) group: u128,
    pub(crate) update: crate::Update,
    pub(crate) uncertain: Option<format::Start>,
    /// The group is marked damaged; the update is empty.
    pub(crate) damaged: bool,
}

/// Writes segment 0, incarnation 1: its header and an empty first frame. A sealed log's header
/// carries its first session's key frame, and both end with their MACs.
pub(crate) fn create<F: BlockFile>(
    file: &F,
    config: &Config,
    id: u128,
    mut sealer: Option<&mut Sealer>,
) -> Result<State, LogError> {
    let align = file.layout_block();
    check(config, align, sealer.is_some())?;
    if !file.is_empty()? {
        return Err(LogError::Foreign("a new log needs an empty file"));
    }
    let block = align.get();
    let nonce = random_nonce()?;
    let at = persist_area(config);
    let first_frame = at
        .checked_add(u64::try_from(block).map_err(|_| LogError::Config("block"))?)
        .ok_or(LogError::Config("frame"))?;
    let key = match sealer.as_deref_mut() {
        Some(sealer) => Some(sealer.begin(1, first_frame)?),
        None => None,
    };
    let header = SegmentHeader {
        log: id,
        incarnation: 1,
        nonce,
        segment_bytes: config.segment_bytes,
        key,
    };
    let frame = format::Frame {
        log: id,
        incarnation: 1,
        nonce,
        sequence: 0,
        tail: 1,
        records: 0,
        sealed: sealer.is_some(),
    };
    let mut frame = frame.header(&[]).ok_or(LogError::Config("frame"))?.to_vec();
    let mut header = header.encode();
    if let Some(sealer) = sealer.as_deref() {
        let mac = sealer.mac(&header)?;
        header.extend_from_slice(&mac);
        let mac = sealer.mac_frame(&frame, 0)?;
        frame.extend_from_slice(&mac);
    }
    if header.len() > block {
        return Err(LogError::Config("a segment header past its block"));
    }
    let total = block
        .checked_add(frame.len())
        .ok_or(LogError::Config("frame"))?;
    let mut buf = AlignedBuf::zeroed(total, align).map_err(|e| LogError::Disk(e.into()))?;
    buf.extend_from_slice(&header)
        .map_err(|e| LogError::Disk(e.into()))?;
    buf.extend_zeros(block.saturating_sub(buf.len()))
        .map_err(|e| LogError::Disk(e.into()))?;
    buf.extend_from_slice(&frame)
        .map_err(|e| LogError::Disk(e.into()))?;
    let bytes = buf.padded().map_err(|e| LogError::Disk(e.into()))?;
    let written = u64::try_from(bytes.len()).map_err(|_| LogError::Config("frame"))?;
    // The first slot is written whole with zeros before its header and frame, under the same flush,
    // as every slot the file grows by is (`device::Frame::zero`): its later frames are overwrites.
    if file.fills_new_space() {
        let slot =
            usize::try_from(config.segment_bytes).map_err(|_| LogError::Config("segment"))?;
        let mut zeros = AlignedBuf::zeroed(slot, align).map_err(|e| LogError::Disk(e.into()))?;
        zeros.set_len(slot).map_err(|e| LogError::Disk(e.into()))?;
        file.write_all_at(zeros.as_slice(), at)?;
    }
    file.write_all_at(bytes, at)?;
    file.sync_data()?;
    Ok(State {
        groups: HashMap::new(),
        damaged: HashMap::new(),
        live: Live::with_slots(1),
        segments: Segments {
            incarnation: vec![1],
            nonce: vec![nonce],
            live: [0].into(),
            free: Default::default(),
        },
        head: Head {
            slot: 0,
            incarnation: 1,
            nonce,
            offset: at.checked_add(written).ok_or(LogError::Config("frame"))?,
        },
        next_sequence: 1,
        next_incarnation: 2,
        durable: 0,
        durable_tail: 1,
        ceiling: u32::MAX,
    })
}

pub(crate) fn random_nonce() -> Result<u64, LogError> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).map_err(|_| LogError::Config("no randomness for a nonce"))?;
    Ok(u64::from_le_bytes(bytes))
}

/// Called with each verified frame of a segment: its offset, header, bytes and padded length.
type Visit<'a> = dyn FnMut(u64, &FrameHeader, &[u8], u64) -> Result<(), LogError> + 'a;

/// The last valid frame: its segment's incarnation, its offset, sequence and tail, and the
/// offset after it.
#[derive(Debug, Clone, Copy)]
struct Last {
    incarnation: u64,
    offset: u64,
    sequence: u64,
    tail: u64,
    after: u64,
}

/// The file as an open finds it: its block, its length, the persist area before its segment
/// slots, and how many slots it has.
#[derive(Debug, Clone, Copy)]
struct Shape {
    id: u128,
    block: u64,
    len: u64,
    segment: u64,
    area: u64,
    slots: u32,
}

impl Shape {
    fn of<F: BlockFile>(file: &F, config: &Config, id: u128) -> Result<Self, LogError> {
        let block = block_of(file.layout_block())?;
        let len = file.len()?;
        if len == 0 {
            return Err(LogError::Foreign("the file is empty"));
        }
        let segment = config.segment_bytes;
        let area = persist_area(config);
        let slots = len
            .checked_sub(area)
            .filter(|&rest| rest > 0)
            .ok_or(LogError::Foreign("no segment past the persist area"))?
            .div_ceil(segment);
        let slots = u32::try_from(slots)
            .ok()
            .filter(|&s| s <= config.max_segments)
            .ok_or(LogError::Foreign("more segments than the log's quota"))?;
        Ok(Self {
            id,
            block,
            len,
            segment,
            area,
            slots,
        })
    }

    /// Where slot `slot` begins.
    fn start_of(&self, slot: u32) -> Result<u64, LogError> {
        u64::from(slot)
            .checked_mul(self.segment)
            .and_then(|s| s.checked_add(self.area))
            .ok_or(LogError::Damaged("an offset past u64"))
    }

    /// Where slot `slot` ends.
    fn end_of(&self, slot: u32) -> Result<u64, LogError> {
        self.start_of(slot)?
            .checked_add(self.segment)
            .ok_or(LogError::Damaged("an offset past u64"))
    }

    /// Where slot `slot`'s first frame goes, after its header block.
    fn first_frame(&self, slot: u32) -> Result<u64, LogError> {
        self.start_of(slot)?
            .checked_add(self.block)
            .ok_or(LogError::Damaged("an offset past u64"))
    }
}

/// Every segment header that reads as this log's: each slot's incarnation, 0 where none reads,
/// and nonce, which slot holds each incarnation, and the highest.
struct Headers {
    incarnation: Vec<u64>,
    nonce: Vec<u64>,
    by_incarnation: HashMap<u64, u32>,
    highest: u64,
}

impl Headers {
    /// The slot of incarnation `inc`, which must be live.
    fn slot(&self, inc: u64) -> Result<u32, LogError> {
        self.by_incarnation
            .get(&inc)
            .copied()
            .ok_or(LogError::Damaged("a live segment is missing"))
    }

    /// Which segment the frames of incarnation `inc` in `slot` name.
    fn segment(&self, id: u128, slot: u32, inc: u64) -> Segment {
        Segment {
            log: id,
            incarnation: inc,
            nonce: self
                .nonce
                .get(usize::try_from(slot).unwrap_or(usize::MAX))
                .copied()
                .unwrap_or(0),
        }
    }

    /// Whether slot `slot`'s header read as this log's.
    fn reads(&self, slot: u32) -> bool {
        usize::try_from(slot)
            .ok()
            .and_then(|i| self.incarnation.get(i))
            .is_some_and(|&inc| inc != 0)
    }
}

/// Step 1: every segment header. In a sealed log each header's MAC is checked once its CRC holds,
/// and the session it opened is known from its first frame on.
fn headers<F: BlockFile>(
    file: &F,
    shape: &Shape,
    mut sealer: Option<&mut Sealer>,
) -> Result<Headers, LogError> {
    let align = file.layout_block();
    let count = usize::try_from(shape.slots).unwrap_or(0);
    let mut heads = Headers {
        incarnation: vec![0u64; count],
        nonce: vec![0u64; count],
        by_incarnation: HashMap::new(),
        highest: 0,
    };
    let mut block = AlignedBuf::zeroed(align.get(), align).map_err(|e| LogError::Disk(e.into()))?;
    block
        .set_len(align.get())
        .map_err(|e| LogError::Disk(e.into()))?;
    // This log's headers of the other kind than the open's: sealed ones read without keys, or
    // unsealed ones read with them. Counted, never taken, so the open's refusal can name why.
    let mut other_kind = 0u64;
    for slot in 0..shape.slots {
        let at = shape.start_of(slot)?;
        if at
            .checked_add(shape.block)
            .is_none_or(|end| end > shape.len)
        {
            continue;
        }
        file.read_exact_at(block.as_mut_slice(), at)?;
        let Some(h) = SegmentHeader::decode(block.as_slice()) else {
            continue;
        };
        if h.log != shape.id || h.segment_bytes != shape.segment || h.incarnation == 0 {
            continue;
        }
        match (sealer.as_deref_mut(), h.key) {
            (Some(sealer), Some(key)) => {
                let end = format::SEALED_SEGMENT_HEADER_LEN.saturating_add(MAC_LEN);
                let (Some(covered), Some(mac)) = (
                    block.as_slice().get(..format::SEALED_SEGMENT_HEADER_LEN),
                    block.as_slice().get(format::SEALED_SEGMENT_HEADER_LEN..end),
                ) else {
                    return Err(LogError::Tampered("a segment header cut short of its MAC"));
                };
                sealer.verify(covered, mac)?;
                sealer.found(h.incarnation, shape.first_frame(slot)?, &key)?;
            }
            (Some(_), None) | (None, Some(_)) => {
                other_kind = other_kind.saturating_add(1);
                continue;
            }
            (None, None) => {}
        }
        if heads.by_incarnation.insert(h.incarnation, slot).is_some() {
            return Err(LogError::Damaged("two segments share an incarnation"));
        }
        let i = usize::try_from(slot).unwrap_or(usize::MAX);
        if let (Some(e), Some(n)) = (heads.incarnation.get_mut(i), heads.nonce.get_mut(i)) {
            *e = h.incarnation;
            *n = h.nonce;
        }
    }
    // A log is sealed or not from its creation: headers of both kinds are bytes someone changed;
    // headers of the other kind alone are a log opened with the wrong expectation of keys.
    if other_kind > 0 {
        return Err(match (heads.by_incarnation.is_empty(), sealer.is_some()) {
            (false, true) => LogError::Tampered("an unsealed segment header in a sealed log"),
            (false, false) => LogError::Tampered("a sealed segment header in an unsealed log"),
            (true, true) => LogError::UnsealedWithKeys,
            (true, false) => LogError::SealedWithoutKeys,
        });
    }
    heads.highest = heads
        .by_incarnation
        .keys()
        .copied()
        .max()
        .ok_or(LogError::Foreign("no segment of this log"))?;
    Ok(heads)
}

/// Walks the frames of `which` starting at `offset` up to `end`, visiting each that verifies:
/// returns where they stop and whether what stops them is a frame that failed verification.
fn frames_of_from<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    which: Segment,
    mut offset: u64,
    end: u64,
    visit: &mut Visit<'_>,
) -> Result<(u64, bool), LogError> {
    loop {
        match reader.frame_at(which, offset, end)? {
            Found::Frame(header, bytes, padded) => {
                visit(offset, &header, bytes, padded)?;
                offset = offset
                    .checked_add(padded)
                    .ok_or(LogError::Damaged("an offset past u64"))?;
            }
            Found::End => return Ok((offset, false)),
            Found::Invalid => return Ok((offset, true)),
        }
    }
}

/// Scans segment `inc` for its last valid frame, performing an uncached direct re-read at a tail
/// stop so a transient read glitch never causes a valid tail frame to be erased.
fn scan_segment_last<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    shape: &Shape,
    heads: &Headers,
    inc: u64,
) -> Result<(Option<Last>, u64), LogError> {
    let slot = heads.slot(inc)?;
    let which = heads.segment(shape.id, slot, inc);
    let end = shape.end_of(slot)?;
    let mut offset = shape.first_frame(slot)?;
    let mut found: Option<Last> = None;
    loop {
        let (stop, invalid) =
            frames_of_from(reader, which, offset, end, &mut |at, header, _, padded| {
                found = Some(Last {
                    incarnation: inc,
                    offset: at,
                    sequence: header.sequence,
                    tail: header.tail,
                    after: at.saturating_add(padded),
                });
                Ok(())
            })?;
        if !invalid && let Some((header, padded)) = reader.retry_tail_direct(which, stop, end)? {
            found = Some(Last {
                incarnation: inc,
                offset: stop,
                sequence: header.sequence,
                tail: header.tail,
                after: stop.saturating_add(padded),
            });
            offset = stop
                .checked_add(padded)
                .ok_or(LogError::Damaged("an offset past u64"))?;
            continue;
        }
        return Ok((found, stop));
    }
}

/// 2. The last valid frame, in the highest segment that holds one.
fn last_frame<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    shape: &Shape,
    heads: &Headers,
) -> Result<Last, LogError> {
    let mut inc = heads.highest;
    loop {
        let (found, stop) = scan_segment_last(reader, shape, heads, inc)?;
        // A frame is written only after the one before it is flushed, so a valid frame past
        // the point where the frames stop proves the frame there was acknowledged, whatever
        // part of it no longer reads: its checksum, or its magic, format or identity
        // (06 §A3). Only with none past it is the stop the log's end.
        let slot = heads.slot(inc)?;
        let end = shape.end_of(slot)?;
        let after = found.map(|f| f.sequence);
        if reader.later_frame(heads.segment(shape.id, slot, inc), stop, end, after)? {
            return Err(LogError::Damaged("an acknowledged frame does not verify"));
        }
        if let Some(last) = found {
            return Ok(last);
        }
        inc = inc
            .checked_sub(1)
            .filter(|i| heads.by_incarnation.contains_key(i))
            .ok_or(LogError::Damaged("no segment holds a valid frame"))?;
    }
}

/// A slot whose header no longer reads as this log's may hold a newer segment whose header
/// was damaged. A segment's header is written with its first frame and flushed with it, so a
/// valid frame of this log past that first frame, in a segment newer than any whose header
/// reads, proves the header was durable and is now damaged. The first frame alone is an
/// opening that may never have been flushed, the torn tail's case.
fn lost_headers<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    shape: &Shape,
    heads: &Headers,
) -> Result<(), LogError> {
    for slot in 0..shape.slots {
        if heads.reads(slot) {
            continue;
        }
        let first = shape.first_frame(slot)?;
        if reader.newer_frame(shape.id, first, shape.end_of(slot)?, heads.highest)? {
            return Err(LogError::Damaged(
                "a segment's header does not read, but its frames do",
            ));
        }
    }
    Ok(())
}

/// What replaying the live segments rebuilt: each group, the frames replayed, the bytes each
/// live segment's frames take, and any groups quarantined for inner entry-CRC corruption inside
/// an otherwise verified frame.
struct Replay {
    groups: HashMap<u128, Replayed>,
    frames: u64,
    used: HashMap<u32, u64>,
    quarantined: Vec<QuarantinedGroup>,
}

/// Replays every verified frame of live segment `inc`, retrying directly if a transient header
/// read glitch stopped the cached walk short of a frame known to precede `last`.
#[allow(clippy::too_many_arguments)]
fn replay_segment<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    shape: &Shape,
    heads: &Headers,
    last: &Last,
    inc: u64,
    replay: &mut Replay,
    expected: &mut Option<u64>,
    mut sealer: Option<&mut Sealer>,
    quarantining: bool,
) -> Result<(u64, u64, bool), LogError> {
    let slot = heads.slot(inc)?;
    let which = heads.segment(shape.id, slot, inc);
    let end = shape.end_of(slot)?;
    let mut offset = shape.first_frame(slot)?;
    let mut held = 0u64;
    loop {
        let (stop, invalid) = frames_of_from(
            reader,
            which,
            offset,
            end,
            &mut |at, header, bytes, padded| {
                if expected.is_some_and(|e| e != header.sequence) {
                    return Err(LogError::Damaged("a frame is missing"));
                }
                *expected = header.sequence.checked_add(1);
                held = held.saturating_add(1);
                let frame = Frame {
                    slot,
                    incarnation: inc,
                    offset: at,
                    padded,
                };
                replay_frame(
                    replay,
                    frame,
                    header,
                    bytes,
                    sealer.as_deref_mut(),
                    quarantining,
                )
            },
        )?;
        let expects_more =
            inc < last.incarnation || (inc == last.incarnation && stop <= last.offset);
        if !invalid && expects_more && reader.retry_tail_direct(which, stop, end)?.is_some() {
            offset = stop;
            continue;
        }
        return Ok((held, stop, invalid));
    }
}

/// 3. Replays the live segments, the tail to the highest, in sequence order.
fn replay_live<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    shape: &Shape,
    heads: &Headers,
    last: &Last,
    mut sealer: Option<&mut Sealer>,
    quarantining: bool,
) -> Result<Replay, LogError> {
    let mut replay = Replay {
        groups: HashMap::new(),
        frames: 0,
        used: HashMap::new(),
        quarantined: Vec::new(),
    };
    let mut expected: Option<u64> = None;
    for inc in last.tail..=heads.highest {
        let (held, end, invalid) = replay_segment(
            reader,
            shape,
            heads,
            last,
            inc,
            &mut replay,
            &mut expected,
            sealer.as_deref_mut(),
            quarantining,
        )?;
        // A segment's header is flushed with its first frame, so a live segment before the
        // last frame's holds a frame at least. With none, its frames were written over or
        // damaged where they begin: the torn opening of a later frame in its reused slot, where
        // the last frame, which freed it, no longer reads. Sequences are checked only from the
        // first frame replayed, so without this the segment's pieces vanished unreported
        // (mantle docs/design/raft-log.md §6, step 4).
        if held == 0 && inc < last.incarnation {
            return Err(LogError::Damaged("a live segment holds no frame"));
        }
        // Damage unless it lies after the last valid frame: then it is the torn tail.
        let before_last = inc < last.incarnation || (inc == last.incarnation && end < last.offset);
        if invalid && before_last {
            return Err(LogError::Damaged("an acknowledged frame does not verify"));
        }
    }
    if expected != last.sequence.checked_add(1) {
        return Err(LogError::Damaged("a frame is missing"));
    }
    Ok(replay)
}

/// Where a frame being replayed lies: its segment's slot and incarnation, its offset, and its
/// padded length.
#[derive(Debug, Clone, Copy)]
struct Frame {
    slot: u32,
    incarnation: u64,
    offset: u64,
    padded: u64,
}

/// Records a newly quarantined group if not already quarantined in the current live incarnation
/// of that group.
fn record_quarantined(
    quarantined: &mut Vec<QuarantinedGroup>,
    bad: format::CorruptRecord,
    frame_sequence: u64,
) {
    if !quarantined.iter().any(|q| q.group == bad.group) {
        quarantined.push(QuarantinedGroup {
            group: bad.group,
            frame_sequence,
            index: bad.index,
        });
    }
}

/// Replays one verified frame. In a sealed log its key records are known first, in order, then
/// its proposals are opened, which the state keeps, and its entries' lengths are their
/// plaintexts': the log reads an entry's bytes back when asked, and opens them then.
fn replay_frame(
    replay: &mut Replay,
    at: Frame,
    header: &FrameHeader,
    bytes: &[u8],
    sealer: Option<&mut Sealer>,
    quarantining: bool,
) -> Result<(), LogError> {
    replay.frames = replay.frames.saturating_add(1);
    let payload = bytes
        .get(format::FRAME_HEADER_LEN..header.mac_at().unwrap_or(0))
        .ok_or(LogError::Damaged("a frame shorter than its header says"))?;
    let base = at
        .offset
        .checked_add(FRAME_HEADER_BYTES)
        .ok_or(LogError::Damaged("an offset past u64"))?;
    let used = replay.used.entry(at.slot).or_insert(0);
    *used = used.saturating_add(at.padded);
    if quarantining {
        let mut steps = format::records_quarantining_in_order(payload, header.records)
            .ok_or(LogError::Damaged("a verified frame does not decode"))?;
        let tag = open_quarantined_steps(sealer, at.incarnation, base, &mut steps)?;
        return replay_quarantining_steps(replay, at.slot, base, header.sequence, steps, tag);
    }
    let mut records = format::records(payload, header.records)
        .ok_or(LogError::Damaged("a verified frame does not decode"))?;
    let tag = match sealer {
        Some(sealer) => {
            open_records(sealer, at.incarnation, base, &mut records)?;
            format::TAG_LEN
        }
        None => 0,
    };
    replay_records(&mut replay.groups, at.slot, base, records, tag)
}

/// Opens a sealed frame's decoded records in exact order under per-group quarantine.
fn open_quarantined_steps(
    sealer: Option<&mut Sealer>,
    incarnation: u64,
    base: u64,
    steps: &mut [Result<Owned, format::CorruptRecord>],
) -> Result<usize, LogError> {
    let Some(sealer) = sealer else {
        return Ok(0);
    };
    for record in steps.iter_mut().flatten() {
        open_record(sealer, incarnation, base, record)?;
    }
    Ok(format::TAG_LEN)
}

/// Opens one sealed record (a key record or a proposal).
fn open_record(
    sealer: &mut Sealer,
    incarnation: u64,
    base: u64,
    record: &mut Owned,
) -> Result<(), LogError> {
    let offset = |at: usize, past: usize| {
        u64::try_from(at.checked_add(past)?)
            .ok()
            .and_then(|at| base.checked_add(at))
    };
    match record {
        Owned::Key { at, frame } => {
            let from = offset(*at, 0).ok_or(LogError::Damaged("an offset past u64"))?;
            sealer.found(incarnation, from, frame)?;
        }
        Owned::Proposal { group, proposal } => {
            let from = offset(proposal.at, format::PROPOSAL_FIELDS_LEN)
                .ok_or(LogError::Damaged("an offset past u64"))?;
            proposal.bytes = sealer.open(
                incarnation,
                from,
                *group,
                proposal.index,
                proposal.term,
                &proposal.bytes,
            )?;
        }
        _ => {}
    }
    Ok(())
}

/// A sealed frame's records made plain where the state keeps them: each key record's session known
/// from its offset on, then each proposal opened.
fn open_records(
    sealer: &mut Sealer,
    incarnation: u64,
    base: u64,
    records: &mut [Owned],
) -> Result<(), LogError> {
    for record in records.iter_mut() {
        open_record(sealer, incarnation, base, record)?;
    }
    Ok(())
}

/// The groups replay rebuilt, as they run: those whose records run unbroken, those with a
/// record missing, which recover from their peers, and those an earlier recovery fenced as
/// damaged, with where the fence is.
type Finished = (HashMap<u128, state::Group>, Vec<u128>, HashMap<u128, Place>);

/// 4. The groups as they run.
fn finish(replayed: HashMap<u128, Replayed>) -> Finished {
    let mut groups = HashMap::new();
    let mut damaged = Vec::new();
    let mut fenced = HashMap::new();
    for (group, r) in replayed {
        if let Some(at) = r.damaged {
            fenced.insert(group, at);
            continue;
        }
        match r.finish() {
            Some(g) => {
                groups.insert(group, g);
            }
            None => damaged.push(group),
        }
    }
    (groups, damaged, fenced)
}

/// Each segment slot's live pieces and bytes, and the bytes its frames take.
fn live_of(
    slots: usize,
    groups: &HashMap<u128, state::Group>,
    fenced: &HashMap<u128, Place>,
    used: &HashMap<u32, u64>,
) -> Live {
    let mut live = Live::with_slots(slots);
    for g in groups.values() {
        for (place, bytes) in g.pieces() {
            live.add(place, bytes);
        }
    }
    for &place in fenced.values() {
        live.add(place, state::DAMAGED_BYTES);
    }
    for (&slot, &bytes) in used {
        live.wrote(slot, bytes);
    }
    live
}

/// Step 5: the block where the next frame goes is erased; returns its offset. A frame there was never
/// acknowledged but may be partly durable, its header whole while its last sectors, or the
/// file's end, are not; left alone, a later crash could complete it with the zeros of a newer
/// frame's padding and bring it back. Erased, it can neither return nor be taken for damage once
/// frames follow it elsewhere.
///
/// The restore's frame takes the lost frame's sequence, so its persist record goes in the lost
/// frame's slot, before its flush, and may tear there while the frame does not become durable.
/// The lost frame's record, and whether it was confirmed, are copied to the other slot first
/// and flushed with the erasure (`copy`, when there is a restore): what restores the lost frame
/// then survives until the restore itself is durable. The other slot holds nothing recovery
/// still needs: the record of the frame before, which reads whole, or of the frame after, which
/// never became durable and so was never answered, and whose confirmation of the lost frame the
/// copy carries.
fn erase<F: BlockFile>(
    file: &F,
    shape: &Shape,
    heads: &Headers,
    last: &Last,
    copy: Option<RecordCopy>,
    sealer: Option<&Sealer>,
) -> Result<u64, LogError> {
    let mut flush = false;
    if let Some((at, record)) = copy {
        write_record(file, &record, at, sealer)?;
        flush = true;
    }
    let head_slot = heads.slot(heads.highest)?;
    let head_offset = if heads.highest == last.incarnation {
        last.after
    } else {
        shape.first_frame(head_slot)?
    };
    // Where the head is a newer segment than the last frame's, an opening whose frame never
    // became durable, the block after the last frame is erased as well. A frame there was
    // flushed before that opening was written, and no longer reads: the lost frame. Left in
    // the tail, a sweep of that segment took it for a live frame damaged, and the restore's
    // own frame fenced the log (mantle docs/design/raft-log.md §6, step 6).
    let mut erasures = vec![(head_offset, shape.end_of(head_slot)?)];
    if heads.highest != last.incarnation {
        erasures.push((last.after, shape.end_of(heads.slot(last.incarnation)?)?));
    }
    let align = file.layout_block();
    let mut zeros = AlignedBuf::zeroed(align.get(), align).map_err(|e| LogError::Disk(e.into()))?;
    zeros
        .set_len(align.get())
        .map_err(|e| LogError::Disk(e.into()))?;
    for (at, end) in erasures {
        if at.checked_add(shape.block).is_some_and(|stop| stop <= end) {
            file.write_all_at(zeros.as_slice(), at)?;
            flush = true;
        }
    }
    if flush {
        file.sync_data()?;
    }
    Ok(head_offset)
}

pub(crate) fn open<F: BlockFile>(
    file: &F,
    config: &Config,
    id: u128,
    sealer: Option<&mut Sealer>,
) -> Result<(State, Recovery, Vec<Restore>), LogError> {
    let (state, qr, restores) = open_mode(file, config, id, sealer, false)?;
    Ok((state, qr.recovery, restores))
}

pub(crate) fn open_quarantining<F: BlockFile>(
    file: &F,
    config: &Config,
    id: u128,
    sealer: Option<&mut Sealer>,
) -> Result<(State, QuarantineRecovery, Vec<Restore>), LogError> {
    open_mode(file, config, id, sealer, true)
}

/// Removes quarantined groups from live replay state and adds any unfenced ones to `damaged` so
/// they are fenced before the log serves anyone, while sorting `quarantined` deterministically.
fn apply_quarantined(
    quarantined: &mut [QuarantinedGroup],
    groups: &mut HashMap<u128, state::Group>,
    fenced: &HashMap<u128, Place>,
    damaged: &mut Vec<u128>,
) {
    quarantined.sort_unstable_by_key(|q| q.group);
    for q in quarantined.iter() {
        groups.remove(&q.group);
        if !fenced.contains_key(&q.group) {
            damaged.push(q.group);
        }
    }
}

fn open_mode<F: BlockFile>(
    file: &F,
    config: &Config,
    id: u128,
    mut sealer: Option<&mut Sealer>,
    quarantining: bool,
) -> Result<(State, QuarantineRecovery, Vec<Restore>), LogError> {
    check(config, file.layout_block(), sealer.is_some())?;
    let half = persist_half(config, file.layout_block())?;
    let mut prior_restored: Vec<u128> = Vec::new();
    for pass in 0..2u8 {
        if pass > 0
            && let Some(s) = sealer.as_deref_mut()
        {
            s.retain(|_| false);
        }
        let shape = Shape::of(file, config, id)?;
        let heads = headers(file, &shape, sealer.as_deref_mut())?;
        let mac = sealer.as_deref().map(Sealer::frame_mac);
        let mut reader = Reader::new(file, file.layout_block(), shape.segment, mac)?;
        let last = last_frame(&mut reader, &shape, &heads)?;
        lost_headers(&mut reader, &shape, &heads)?;
        if last.tail > last.incarnation {
            return Err(LogError::Damaged(
                "a frame names a tail after its own segment",
            ));
        }
        let mut replay = replay_live(
            &mut reader,
            &shape,
            &heads,
            &last,
            sealer.as_deref_mut(),
            quarantining,
        )?;
        let (mut groups, mut damaged, fenced) = finish(replay.groups);
        apply_quarantined(&mut replay.quarantined, &mut groups, &fenced, &mut damaged);
        let discovered =
            discover_persists(file, &mut reader, config, shape.len, id, sealer.as_deref())?;
        let plan = plan_migration(&discovered, last.sequence, half);
        if pass == 0
            && let MigrationPlan::FlushPredecessorFirst {
                missing_sequence,
                predecessor,
                confirmed,
            } = plan
        {
            let restored = flush_predecessor_restore(
                file,
                PredecessorFlush {
                    config,
                    shape: &shape,
                    heads: &heads,
                    last: &last,
                    missing_sequence,
                    predecessor,
                    confirmed,
                },
                (&groups, &fenced),
                &mut damaged,
                sealer.as_deref_mut(),
            )?;
            prior_restored.extend(restored);
            continue;
        }
        let current = execute_migration(
            file,
            config,
            shape.len,
            id,
            plan,
            discovered,
            sealer.as_deref(),
        )?;
        // 4b. A frame after the last valid one may have been flushed and damaged since: its
        // persist record, written in the same flush, says what it held (AGL+18 §3.3.3).
        let (mut restores, copy) = restores_from(
            &current,
            half,
            last.sequence,
            (&groups, &fenced),
            &mut damaged,
        )?;
        damaged.sort_unstable();
        damaged.dedup();
        // A group newly found damaged is fenced by a record written before the log serves
        // anyone, so that the fence outlives what showed the damage: the frame is overwritten
        // by the next, and a record missing may be swept away (mantle audit S16).
        restores.extend(damaged.iter().map(|&group| Restore {
            group,
            update: crate::Update::default(),
            uncertain: None,
            damaged: true,
        }));
        let live = live_of(heads.incarnation.len(), &groups, &fenced, &replay.used);
        let copy = copy.filter(|_| !restores.is_empty());
        let head_offset = erase(file, &shape, &heads, &last, copy, sealer.as_deref())?;
        let opened = Opened {
            groups,
            damaged,
            fenced,
            live,
            head_offset,
            frames: replay.frames,
        };
        let (state, mut recovery) = opened.into_state(heads, &last, shape.slots, &restores)?;
        for group in prior_restored {
            if !recovery.restored.contains(&group) && !recovery.damaged.contains(&group) {
                recovery.restored.push(group);
            }
        }
        let report = QuarantineRecovery {
            recovery,
            transient_reads: reader.transient_reads(),
            quarantined: replay.quarantined,
        };
        return Ok((state, report, restores));
    }
    Err(LogError::Damaged("persist migration did not converge"))
}

/// What an open found, before it is the log's state.
struct Opened {
    groups: HashMap<u128, state::Group>,
    damaged: Vec<u128>,
    fenced: HashMap<u128, Place>,
    live: Live,
    head_offset: u64,
    frames: u64,
}

impl Opened {
    /// The log's state, its head after the last frame, and what the open reports.
    fn into_state(
        self,
        heads: Headers,
        last: &Last,
        slots: u32,
        restores: &[Restore],
    ) -> Result<(State, Recovery), LogError> {
        let highest = heads.highest;
        let head_slot = heads.slot(highest)?;
        let head_nonce = heads.segment(0, head_slot, highest).nonce;
        let live_segments = (last.tail..=highest)
            .filter_map(|inc| heads.by_incarnation.get(&inc).copied())
            .collect();
        let free = (0..slots)
            .filter(|slot| {
                let inc = heads
                    .incarnation
                    .get(usize::try_from(*slot).unwrap_or(usize::MAX))
                    .copied()
                    .unwrap_or(0);
                inc < last.tail
            })
            .map(|slot| (slot, 0))
            .collect();
        let restored = restores
            .iter()
            .filter(|r| !r.damaged)
            .map(|r| r.group)
            .collect();
        let state = State {
            damaged: self
                .damaged
                .iter()
                .map(|&group| (group, None))
                .chain(self.fenced.iter().map(|(&group, &at)| (group, Some(at))))
                .collect(),
            groups: self.groups,
            live: self.live,
            segments: Segments {
                incarnation: heads.incarnation,
                nonce: heads.nonce,
                live: live_segments,
                free,
            },
            head: Head {
                slot: head_slot,
                incarnation: highest,
                nonce: head_nonce,
                offset: self.head_offset,
            },
            next_sequence: last
                .sequence
                .checked_add(1)
                .ok_or(LogError::Damaged("sequences past u64"))?,
            next_incarnation: highest
                .checked_add(1)
                .ok_or(LogError::Damaged("incarnations past u64"))?,
            durable: last.sequence,
            durable_tail: last.tail,
            ceiling: u32::MAX,
        };
        let mut all: Vec<u128> = self
            .damaged
            .into_iter()
            .chain(self.fenced.into_keys())
            .collect();
        all.sort_unstable();
        let recovery = Recovery {
            frames: self.frames,
            damaged: all,
            restored,
        };
        Ok((state, recovery))
    }
}

/// A valid, authenticated persist record discovered in the persist area.
struct PersistCandidate {
    at: u64,
    padded_len: u64,
    record: format::Persist,
    body: Vec<u8>,
}

/// A CRC-valid sealed persist record whose MAC failed verification.
struct BadMacPersist {
    body: Vec<u8>,
    msg: &'static str,
}

/// Outcome of probing one aligned offset in the persist area.
enum PersistProbe {
    Empty,
    Authenticated(PersistCandidate),
    BadMac(BadMacPersist),
}

/// Persist-slot migration action required before `open()` restores or admits post-patch writes.
enum MigrationPlan {
    None,
    /// Dual-fault Case III: earlier even frame `missing_sequence` at `0` was lost and
    /// overlapping odd record `R` at `old_slot` confirms it; flush its restore frame into the
    /// segment ring first without touching `[0, persist_area)`.
    FlushPredecessorFirst {
        missing_sequence: u64,
        predecessor: format::Persist,
        confirmed: bool,
    },
    /// Disjoint install (`[src, src + len)` does not intersect `[half, half + len)`):
    /// write `record` to `half`, flush, then zero superseded legacy slot headers.
    DirectInstall {
        record: format::Persist,
        legacy_slots: Vec<u64>,
    },
    /// Overlapping install (`[old_slot, old_slot + len)` intersects `[half, half + len)`):
    /// Hop 1 stages `record` to `0` + flush, Hop 2 installs `record` to `half` + flush,
    /// then zeroes superseded legacy slot headers + flush.
    TwoHopInstall {
        record: format::Persist,
        legacy_slots: Vec<u64>,
    },
}

/// Parses a persist record's fixed header from its first block: `(log, group_count, sealed)`.
fn parse_persist_header(bytes: &[u8]) -> Option<(u128, usize, bool)> {
    let mut r = crate::codec::Reader::new(bytes.get(..format::PERSIST_HEADER_LEN)?);
    if r.take(4)? != format::PERSIST_MAGIC {
        return None;
    }
    let sealed = match r.u8()? {
        format::FORMAT => false,
        format::FORMAT_SEALED => true,
        _ => return None,
    };
    r.take(3)?;
    let log = r.u128()?;
    let _sequence = r.u64()?;
    let _confirms = r.u64()?;
    let count = usize::try_from(r.u32()?).ok()?;
    Some((log, count, sealed))
}

/// Immutable bounds for probing persist slots in one log file.
#[derive(Clone, Copy)]
struct PersistBounds {
    align: Alignment,
    half: u64,
    limit: u64,
    id: u128,
}

/// Target frame metadata for encoding a Case III predecessor restore frame.
#[derive(Clone, Copy)]
struct RestoreTarget {
    log: u128,
    incarnation: u64,
    nonce: u64,
    sequence: u64,
    tail: u64,
}

/// Bounds a persist record's aligned byte length (including sealed MAC) at `at`.
fn checked_persist_total(
    bounds: PersistBounds,
    at: u64,
    count: usize,
    sealed: bool,
) -> Option<(usize, u64)> {
    let body_len = format::persist_len(count)?;
    let raw_len = body_len.checked_add(if sealed { MAC_LEN } else { 0 })?;
    let total = bounds.align.up_u64(u64::try_from(raw_len).ok()?)?;
    if total > bounds.half || at.checked_add(total).is_none_or(|end| end > bounds.limit) {
        return None;
    }
    // Every valid legacy odd record at `0 < at < half` satisfied `total <= old_slot == at`,
    // guaranteeing `[0, total)` is disjoint from `[at, at + total)` during Hop 1.
    if at > 0 && at < bounds.half && total > at {
        return None;
    }
    Some((body_len, total))
}

/// Lazy checked multi-block read of one persist candidate at `at`: reads one block first,
/// computes exact aligned length including sealed `MAC_LEN`, then reads the full span before
/// CRC and MAC verification.
fn probe_persist_at<F: BlockFile>(
    file: &F,
    bounds: PersistBounds,
    at: u64,
    sealer: Option<&Sealer>,
) -> Result<PersistProbe, LogError> {
    let block = block_of(bounds.align)?;
    if at.checked_add(block).is_none_or(|end| end > bounds.limit) {
        return Ok(PersistProbe::Empty);
    }
    let mut first = AlignedBuf::zeroed(bounds.align.get(), bounds.align)
        .map_err(|e| LogError::Disk(e.into()))?;
    first
        .set_len(bounds.align.get())
        .map_err(|e| LogError::Disk(e.into()))?;
    file.read_exact_at(first.as_mut_slice(), at)?;
    let Some((log, count, header_sealed)) = parse_persist_header(first.as_slice()) else {
        return Ok(PersistProbe::Empty);
    };
    if log != bounds.id {
        return Ok(PersistProbe::Empty);
    }
    let Some((body_len, total)) = checked_persist_total(bounds, at, count, header_sealed) else {
        return Ok(PersistProbe::Empty);
    };
    let buf = if total == block {
        first
    } else {
        let size = usize::try_from(total).map_err(|_| LogError::Config("a persist slot"))?;
        let mut full =
            AlignedBuf::zeroed(size, bounds.align).map_err(|e| LogError::Disk(e.into()))?;
        full.set_len(size).map_err(|e| LogError::Disk(e.into()))?;
        file.read_exact_at(full.as_mut_slice(), at)?;
        full
    };
    let Some(record) = format::Persist::decode(buf.as_slice()).filter(|p| p.log == bounds.id)
    else {
        return Ok(PersistProbe::Empty);
    };
    let Some(body) = buf.as_slice().get(..body_len) else {
        return Ok(PersistProbe::Empty);
    };
    match check_record(&record, buf.as_slice(), sealer) {
        Ok(()) => Ok(PersistProbe::Authenticated(PersistCandidate {
            at,
            padded_len: total,
            record,
            body: body.to_vec(),
        })),
        Err(LogError::Tampered(msg)) if sealer.is_some() && record.sealed => {
            Ok(PersistProbe::BadMac(BadMacPersist {
                body: body.to_vec(),
                msg,
            }))
        }
        Err(other) => Err(other),
    }
}

/// Scans `[start, half)` in one window read for block-aligned offsets carrying `id`'s persist
/// magic and log ID.
fn scan_legacy_offsets<F: BlockFile>(
    reader: &mut Reader<'_, F>,
    align: Alignment,
    start: u64,
    half: u64,
    id: u128,
) -> Result<Vec<u64>, LogError> {
    let block = block_of(align)?;
    let block_usize = align.get();
    let Some(span) = half.checked_sub(start).filter(|&s| s >= block) else {
        return Ok(Vec::new());
    };
    let Some(slice) = reader.bytes(start, span)? else {
        return Ok(Vec::new());
    };
    let mut hits = Vec::new();
    let mut rel = 0usize;
    while let Some(chunk) = slice.get(rel..rel.saturating_add(block_usize)) {
        if let Some((log, _, _)) = parse_persist_header(chunk)
            && log == id
            && let Ok(rel_u64) = u64::try_from(rel)
            && let Some(at) = start.checked_add(rel_u64)
        {
            hits.push(at);
        }
        rel = match rel.checked_add(block_usize) {
            Some(next) => next,
            None => break,
        };
    }
    Ok(hits)
}

/// Discards a `BadMac` candidate only when another discovered offset holds a fully
/// MAC-authenticated twin with byte-for-byte identical unsealed body bytes; fails closed
/// otherwise.
fn reconcile_bad_macs(
    authenticated: &[PersistCandidate],
    bad_macs: Vec<BadMacPersist>,
) -> Result<(), LogError> {
    for bad in bad_macs {
        if !authenticated.iter().any(|good| good.body == bad.body) {
            return Err(LogError::Tampered(bad.msg));
        }
    }
    Ok(())
}

/// Probes `[0, half]` first; only when `half` holds no authenticated persist record for `id`,
/// scans `[start, half)` for pre-patch legacy odd slots regardless of prior `max_groups`.
fn discover_persists<F: BlockFile>(
    file: &F,
    reader: &mut Reader<'_, F>,
    config: &Config,
    file_len: u64,
    id: u128,
    sealer: Option<&Sealer>,
) -> Result<Vec<PersistCandidate>, LogError> {
    let align = file.layout_block();
    let block = block_of(align)?;
    let half = persist_half(config, align)?;
    let bounds = PersistBounds {
        align,
        half,
        limit: persist_area(config).min(file_len),
        id,
    };
    let mut authenticated = Vec::new();
    let mut bad_macs = Vec::new();
    let mut slot0_auth_len: Option<u64> = None;
    let mut half_authenticated = false;
    for at in [0, half] {
        match probe_persist_at(file, bounds, at, sealer)? {
            PersistProbe::Empty => {}
            PersistProbe::Authenticated(c) => {
                if at == 0 {
                    slot0_auth_len = Some(c.padded_len);
                } else {
                    half_authenticated = true;
                }
                authenticated.push(c);
            }
            PersistProbe::BadMac(bad) => bad_macs.push(bad),
        }
    }
    if !half_authenticated {
        let start = slot0_auth_len.map_or(block, |len| len.max(block));
        let offsets = scan_legacy_offsets(reader, align, start, half, id)?;
        for at in offsets {
            match probe_persist_at(file, bounds, at, sealer)? {
                PersistProbe::Empty => {}
                PersistProbe::Authenticated(c) => authenticated.push(c),
                PersistProbe::BadMac(bad) => bad_macs.push(bad),
            }
        }
    }
    reconcile_bad_macs(&authenticated, bad_macs)?;
    Ok(authenticated)
}

/// Probes only the two canonical fixed-half slots `[0, half]` after migration completes.
fn probe_canonical_slots<F: BlockFile>(
    file: &F,
    config: &Config,
    file_len: u64,
    id: u128,
    sealer: Option<&Sealer>,
) -> Result<Vec<PersistCandidate>, LogError> {
    let align = file.layout_block();
    let half = persist_half(config, align)?;
    let bounds = PersistBounds {
        align,
        half,
        limit: persist_area(config).min(file_len),
        id,
    };
    let mut authenticated = Vec::new();
    let mut bad_macs = Vec::new();
    for at in [0, half] {
        match probe_persist_at(file, bounds, at, sealer)? {
            PersistProbe::Empty => {}
            PersistProbe::Authenticated(c) => authenticated.push(c),
            PersistProbe::BadMac(bad) => bad_macs.push(bad),
        }
    }
    reconcile_bad_macs(&authenticated, bad_macs)?;
    Ok(authenticated)
}

/// Selects the best authenticated candidate for `seq`: prefers `confirms >= effective_confirms`,
/// then `at == 0` (skips Hop 1), then disjoint from `[half, half + len)`.
fn pick_best_source(
    candidates: &[PersistCandidate],
    seq: u64,
    effective_confirms: u64,
    half: u64,
) -> Option<&PersistCandidate> {
    candidates
        .iter()
        .filter(|c| c.record.sequence == seq)
        .max_by_key(|c| {
            let has_confirms = c.record.confirms >= effective_confirms;
            let at_zero = c.at == 0;
            let disjoint = c.at.checked_add(c.padded_len).is_some_and(|e| e <= half);
            (has_confirms, at_zero, disjoint, c.record.confirms)
        })
}

/// Computes the exact crash-safe migration plan from discovered authenticated persist records.
fn plan_migration(candidates: &[PersistCandidate], last: u64, half: u64) -> MigrationPlan {
    let Some(max_seq) = candidates.iter().map(|c| c.record.sequence).max() else {
        return MigrationPlan::None;
    };
    if max_seq.is_multiple_of(2) {
        return MigrationPlan::None;
    }
    let self_confirms = candidates
        .iter()
        .filter(|c| c.record.sequence == max_seq)
        .map(|c| c.record.confirms)
        .max()
        .unwrap_or(0);
    let effective_confirms = if candidates.iter().any(|c| c.record.confirms >= max_seq) {
        self_confirms.max(max_seq)
    } else {
        self_confirms
    };
    let installed_at_half = candidates.iter().any(|c| {
        c.at == half && c.record.sequence == max_seq && c.record.confirms >= effective_confirms
    });
    if installed_at_half {
        return MigrationPlan::None;
    }
    let Some(src) = pick_best_source(candidates, max_seq, effective_confirms, half) else {
        return MigrationPlan::None;
    };
    let legacy_slots: Vec<u64> = candidates
        .iter()
        .filter(|c| c.at > 0 && c.at < half)
        .map(|c| c.at)
        .collect();
    let target = format::Persist {
        confirms: effective_confirms,
        ..src.record.clone()
    };
    let overlaps = src.at.checked_add(src.padded_len).is_none_or(|e| e > half);
    if !overlaps {
        return MigrationPlan::DirectInstall {
            record: target,
            legacy_slots,
        };
    }
    if let Some(missing) = last.checked_add(1).filter(|&m| m < max_seq)
        && let Some(pred) = candidates
            .iter()
            .find(|c| c.at == 0 && c.record.sequence == missing)
    {
        let pred_confirmed = candidates.iter().any(|c| c.record.confirms >= missing);
        return MigrationPlan::FlushPredecessorFirst {
            missing_sequence: missing,
            predecessor: pred.record.clone(),
            confirmed: pred_confirmed,
        };
    }
    MigrationPlan::TwoHopInstall {
        record: target,
        legacy_slots,
    }
}

/// Zeroes the first block of every superseded legacy slot (`0 < at < half`) and flushes.
fn zero_legacy_headers<F: BlockFile>(file: &F, legacy_slots: &[u64]) -> Result<(), LogError> {
    if legacy_slots.is_empty() {
        return Ok(());
    }
    let align = file.layout_block();
    let mut zeros = AlignedBuf::zeroed(align.get(), align).map_err(|e| LogError::Disk(e.into()))?;
    zeros
        .set_len(align.get())
        .map_err(|e| LogError::Disk(e.into()))?;
    for &at in legacy_slots {
        file.write_all_at(zeros.as_slice(), at)?;
    }
    file.sync_data()?;
    Ok(())
}

/// Executes Case 1 (`DirectInstall`) or Case 2 (`TwoHopInstall`) and returns post-migration
/// canonical slot records `[0, half]`.
fn execute_migration<F: BlockFile>(
    file: &F,
    config: &Config,
    file_len: u64,
    id: u128,
    plan: MigrationPlan,
    candidates: Vec<PersistCandidate>,
    sealer: Option<&Sealer>,
) -> Result<Vec<PersistCandidate>, LogError> {
    let half = persist_half(config, file.layout_block())?;
    match plan {
        MigrationPlan::None | MigrationPlan::FlushPredecessorFirst { .. } => Ok(candidates),
        MigrationPlan::DirectInstall {
            record,
            legacy_slots,
        } => {
            write_record(file, &record, half, sealer)?;
            file.sync_data()?;
            zero_legacy_headers(file, &legacy_slots)?;
            probe_canonical_slots(file, config, file_len, id, sealer)
        }
        MigrationPlan::TwoHopInstall {
            record,
            legacy_slots,
        } => {
            // Hop 1: stage disjointly into [0, len) and flush.
            write_record(file, &record, 0, sealer)?;
            file.sync_data()?;
            // Hop 2: install disjointly from [0, len) into [half, half + len) and flush.
            write_record(file, &record, half, sealer)?;
            file.sync_data()?;
            zero_legacy_headers(file, &legacy_slots)?;
            probe_canonical_slots(file, config, file_len, id, sealer)
        }
    }
}

/// Encodes restore updates into a frame payload and record count, matching `writer.rs` layout.
fn encode_restore_payload(restores: &[Restore]) -> Result<(Vec<u8>, u32), LogError> {
    let mut w = crate::codec::Writer::with_capacity(0);
    let mut count = 0u32;
    let mut put = |rec: &format::Record<'_>| -> Result<(), LogError> {
        format::put(&mut w, rec, 0).ok_or(LogError::TooLarge(w.len()))?;
        count = count
            .checked_add(1)
            .ok_or(LogError::Damaged("restore record count past u32"))?;
        Ok(())
    };
    for r in restores {
        if r.damaged {
            put(&format::Record::Damaged { group: r.group })?;
            continue;
        }
        if r.update.remove {
            put(&format::Record::Removed { group: r.group })?;
            continue;
        }
        if let Some(start) = r.update.start {
            put(&format::Record::Start {
                group: r.group,
                start,
            })?;
        }
        if let Some(entries) = &r.update.entries {
            put(&format::Record::Entries {
                group: r.group,
                first: entries.first,
                entries: &[],
            })?;
        }
        if let Some(state) = r.update.hard_state {
            put(&format::Record::HardState {
                group: r.group,
                state,
            })?;
        }
        if let Some(mark) = r.uncertain {
            put(&format::Record::Uncertain {
                group: r.group,
                mark,
            })?;
        }
    }
    Ok((w.into_vec(), count))
}

/// Context needed to flush a Case III predecessor restore frame into the segment ring.
struct PredecessorFlush<'a> {
    config: &'a Config,
    shape: &'a Shape,
    heads: &'a Headers,
    last: &'a Last,
    missing_sequence: u64,
    predecessor: format::Persist,
    confirmed: bool,
}

/// Encodes a restore frame (with MAC when sealed), padded to `align`.
fn build_restore_frame(
    align: Alignment,
    target: RestoreTarget,
    records: u32,
    payload: &[u8],
    sealer: Option<&Sealer>,
) -> Result<AlignedBuf, LogError> {
    let header = format::Frame {
        log: target.log,
        incarnation: target.incarnation,
        nonce: target.nonce,
        sequence: target.sequence,
        tail: target.tail,
        records,
        sealed: sealer.is_some(),
    }
    .header(payload)
    .ok_or(LogError::TooLarge(payload.len()))?;
    let mut raw = Vec::with_capacity(
        header
            .len()
            .saturating_add(payload.len())
            .saturating_add(if sealer.is_some() { MAC_LEN } else { 0 }),
    );
    raw.extend_from_slice(&header);
    raw.extend_from_slice(payload);
    if let Some(sealer) = sealer {
        let mac = sealer.mac_frame(&raw, records)?;
        raw.extend_from_slice(&mac);
    }
    let padded = align.up(raw.len()).ok_or(LogError::TooLarge(raw.len()))?;
    let mut buf = AlignedBuf::zeroed(padded, align).map_err(|e| LogError::Disk(e.into()))?;
    buf.extend_from_slice(&raw)
        .map_err(|e| LogError::Disk(e.into()))?;
    buf.extend_zeros(padded.saturating_sub(raw.len()))
        .map_err(|e| LogError::Disk(e.into()))?;
    Ok(buf)
}

/// Picks a free segment slot (`incarnation < tail`) or grows a new slot if `< max_segments`.
fn pick_segment_slot(
    shape: &Shape,
    heads: &Headers,
    tail: u64,
    max_segments: u32,
) -> Result<(u32, bool), LogError> {
    for slot in 0..shape.slots {
        let inc = usize::try_from(slot)
            .ok()
            .and_then(|i| heads.incarnation.get(i))
            .copied()
            .unwrap_or(0);
        if inc < tail {
            return Ok((slot, false));
        }
    }
    if shape.slots < max_segments {
        Ok((shape.slots, true))
    } else {
        Err(LogError::Full)
    }
}

/// Writes a restore frame into a newly opened segment when the current head segment is full.
fn write_restore_in_new_segment<F: BlockFile>(
    file: &F,
    ctx: &PredecessorFlush<'_>,
    head_offset: u64,
    head_end: u64,
    records: u32,
    payload: &[u8],
    mut sealer: Option<&mut Sealer>,
) -> Result<(), LogError> {
    let align = file.layout_block();
    let (new_slot, grown) =
        pick_segment_slot(ctx.shape, ctx.heads, ctx.last.tail, ctx.config.max_segments)?;
    let new_inc = ctx
        .heads
        .highest
        .checked_add(1)
        .ok_or(LogError::Damaged("incarnations past u64"))?;
    let new_nonce = random_nonce()?;
    let seg_at = ctx.shape.start_of(new_slot)?;
    let first_frame = ctx.shape.first_frame(new_slot)?;
    let key = match sealer.as_deref_mut() {
        Some(s) => Some(s.begin(new_inc, first_frame)?),
        None => None,
    };
    let mut seg_header = SegmentHeader {
        log: ctx.shape.id,
        incarnation: new_inc,
        nonce: new_nonce,
        segment_bytes: ctx.config.segment_bytes,
        key,
    }
    .encode();
    if let Some(s) = sealer.as_deref() {
        let mac = s.mac(&seg_header)?;
        seg_header.extend_from_slice(&mac);
    }
    let target = RestoreTarget {
        log: ctx.shape.id,
        incarnation: new_inc,
        nonce: new_nonce,
        sequence: ctx.missing_sequence,
        tail: ctx.last.tail,
    };
    let new_frame = build_restore_frame(align, target, records, payload, sealer.as_deref())?;
    if grown && file.fills_new_space() {
        let seg_len =
            usize::try_from(ctx.config.segment_bytes).map_err(|_| LogError::Config("segment"))?;
        let mut fill = AlignedBuf::zeroed(seg_len, align).map_err(|e| LogError::Disk(e.into()))?;
        fill.set_len(seg_len)
            .map_err(|e| LogError::Disk(e.into()))?;
        file.write_all_at(fill.as_slice(), seg_at)?;
    }
    let total = align
        .get()
        .checked_add(new_frame.len())
        .ok_or(LogError::Config("frame"))?;
    let mut combined = AlignedBuf::zeroed(total, align).map_err(|e| LogError::Disk(e.into()))?;
    combined
        .extend_from_slice(&seg_header)
        .map_err(|e| LogError::Disk(e.into()))?;
    combined
        .extend_zeros(align.get().saturating_sub(combined.len()))
        .map_err(|e| LogError::Disk(e.into()))?;
    combined
        .extend_from_slice(new_frame.as_slice())
        .map_err(|e| LogError::Disk(e.into()))?;
    let bytes = combined.padded().map_err(|e| LogError::Disk(e.into()))?;
    let mut zeros = AlignedBuf::zeroed(align.get(), align).map_err(|e| LogError::Disk(e.into()))?;
    zeros
        .set_len(align.get())
        .map_err(|e| LogError::Disk(e.into()))?;
    if head_offset
        .checked_add(ctx.shape.block)
        .is_some_and(|e| e <= head_end)
    {
        file.write_all_at(zeros.as_slice(), head_offset)?;
    }
    file.write_all_at(bytes, seg_at)?;
    file.sync_data()?;
    Ok(())
}

/// Dual-fault Case III pre-check: writes and flushes the restore frame for lost predecessor
/// `ctx.missing_sequence` directly into the segment ring without touching `[0, persist_area)`.
fn flush_predecessor_restore<F: BlockFile>(
    file: &F,
    ctx: PredecessorFlush<'_>,
    state_maps: (&HashMap<u128, state::Group>, &HashMap<u128, Place>),
    damaged: &mut Vec<u128>,
    sealer: Option<&mut Sealer>,
) -> Result<Vec<u128>, LogError> {
    let align = file.layout_block();
    let mut out = build_restores(ctx.predecessor.clone(), ctx.confirmed, state_maps, damaged)?;
    damaged.sort_unstable();
    damaged.dedup();
    let restored_ids: Vec<u128> = out.iter().map(|r| r.group).collect();
    out.extend(damaged.iter().map(|&group| Restore {
        group,
        update: crate::Update::default(),
        uncertain: None,
        damaged: true,
    }));
    let (payload, records) = encode_restore_payload(&out)?;
    if payload.len() > crate::frame_room(ctx.config, align, sealer.is_some())? {
        return Err(LogError::TooLarge(payload.len()));
    }
    let head_slot = ctx.heads.slot(ctx.heads.highest)?;
    let head_offset = if ctx.heads.highest == ctx.last.incarnation {
        ctx.last.after
    } else {
        ctx.shape.first_frame(head_slot)?
    };
    let head_end = ctx.shape.end_of(head_slot)?;
    let head_nonce = ctx
        .heads
        .segment(ctx.shape.id, head_slot, ctx.heads.highest)
        .nonce;
    let target = RestoreTarget {
        log: ctx.shape.id,
        incarnation: ctx.heads.highest,
        nonce: head_nonce,
        sequence: ctx.missing_sequence,
        tail: ctx.last.tail,
    };
    let frame = build_restore_frame(align, target, records, &payload, sealer.as_deref())?;
    let padded = u64::try_from(frame.len()).map_err(|_| LogError::Config("frame"))?;
    if head_offset
        .checked_add(padded)
        .is_some_and(|after| after <= head_end)
    {
        let mut zeros =
            AlignedBuf::zeroed(align.get(), align).map_err(|e| LogError::Disk(e.into()))?;
        zeros
            .set_len(align.get())
            .map_err(|e| LogError::Disk(e.into()))?;
        if ctx.heads.highest != ctx.last.incarnation {
            let last_end = ctx.shape.end_of(ctx.heads.slot(ctx.last.incarnation)?)?;
            if ctx
                .last
                .after
                .checked_add(ctx.shape.block)
                .is_some_and(|e| e <= last_end)
            {
                file.write_all_at(zeros.as_slice(), ctx.last.after)?;
            }
        }
        file.write_all_at(frame.as_slice(), head_offset)?;
        if let Some(next_at) = head_offset.checked_add(padded)
            && next_at
                .checked_add(ctx.shape.block)
                .is_some_and(|e| e <= head_end)
        {
            file.write_all_at(zeros.as_slice(), next_at)?;
        }
        file.sync_data()?;
        return Ok(restored_ids);
    }
    write_restore_in_new_segment(file, &ctx, head_offset, head_end, records, &payload, sealer)?;
    Ok(restored_ids)
}

/// Builds per-group `Restore` entries from a lost frame's persist record.
fn build_restores(
    record: format::Persist,
    confirmed: bool,
    (groups, fenced): (&HashMap<u128, state::Group>, &HashMap<u128, Place>),
    damaged: &mut Vec<u128>,
) -> Result<Vec<Restore>, LogError> {
    let empty = state::Group::default();
    let mut out = Vec::new();
    for p in record.groups {
        if damaged.contains(&p.group) || (fenced.contains_key(&p.group) && !p.removed) {
            continue;
        }
        // A fence the frame wrote is kept whether or not the frame was confirmed: marking a
        // group damaged is always safe, and the frame it fenced may be gone.
        if p.damaged || (confirmed && p.proposals) {
            damaged.push(p.group);
            continue;
        }
        let g = groups.get(&p.group).unwrap_or(&empty);
        let restore = if confirmed {
            restore_confirmed(&p, g)?
        } else {
            restore_torn(&p, g)
        };
        out.extend(restore);
    }
    Ok(out)
}

/// Resolves restores and any required pre-restore persist copy from post-migration canonical
/// slots `[0, half]`.
fn restores_from(
    candidates: &[PersistCandidate],
    half: u64,
    last: u64,
    (groups, fenced): (&HashMap<u128, state::Group>, &HashMap<u128, Place>),
    damaged: &mut Vec<u128>,
) -> Result<(Vec<Restore>, Option<RecordCopy>), LogError> {
    let Some(sequence) = last.checked_add(1) else {
        return Ok((Vec::new(), None));
    };
    let confirmed = candidates.iter().any(|c| c.record.confirms >= sequence);
    let own = persist_at(half, sequence);
    let other = if own == 0 { half } else { 0 };
    let chosen = [own, other].into_iter().find_map(|from| {
        candidates
            .iter()
            .find(|c| c.at == from && c.record.sequence == sequence)
            .map(|c| (from, c.record.clone()))
    });
    let Some((from, record)) = chosen else {
        return Ok((Vec::new(), None));
    };
    let copy = (from == own).then(|| {
        (
            other,
            format::Persist {
                confirms: if confirmed { sequence } else { record.confirms },
                ..record.clone()
            },
        )
    });
    let out = build_restores(record, confirmed, (groups, fenced), damaged)?;
    Ok((out, copy))
}

/// An unconfirmed frame's group: the torn tail, keeping only a later term or a vote given, at
/// the group's own commit.
fn restore_torn(p: &format::Persisted, g: &state::Group) -> Option<Restore> {
    let h = p.hard_state?;
    let current = g.hard.map(|(h, _)| h);
    let later = current.is_none_or(|c| h.term > c.term || (h.term == c.term && c.vote == 0));
    later.then(|| Restore {
        group: p.group,
        update: crate::Update {
            hard_state: Some(format::HardState {
                commit: current.map_or(0, |c| c.commit),
                // Nor its promise: none was answered for on it, unconfirmed (hyper-raft's R-8).
                held: current.and_then(|c| c.held),
                ..h
            }),
            ..crate::Update::default()
        },
        uncertain: None,
        damaged: false,
    })
}

/// A confirmed frame's group, the frame damaged since it was acknowledged: its removal, or the
/// start and hard state the frame left, its entries cut back to where the frame's began, and,
/// where the frame wrote entries, the mark that the log may lack them. `None` where that
/// changes nothing.
fn restore_confirmed(p: &format::Persisted, g: &state::Group) -> Result<Option<Restore>, LogError> {
    if p.removed {
        return Ok(Some(Restore {
            group: p.group,
            update: crate::Update {
                remove: true,
                ..crate::Update::default()
            },
            uncertain: None,
            damaged: false,
        }));
    }
    let current = g.hard.map(|(h, _)| h);
    let mut update = crate::Update::default();
    let mut last_index = g.last().ok_or(LogError::Damaged("an index past u64"))?;
    if let Some(start) = p.start.filter(|s| s.index >= g.start.index) {
        update.start = Some(start);
        last_index = last_index.max(start.index);
    }
    let mut uncertain = g.uncertain.map(|(mark, _)| mark);
    if let Some(w) = p.entries {
        let from = w.first.max(
            update
                .start
                .map_or(g.start.index, |s| s.index)
                .saturating_add(1),
        );
        update.entries = Some(crate::Entries {
            first: from,
            entries: Vec::new(),
        });
        last_index = last_index.min(from.saturating_sub(1));
        uncertain = lacking(uncertain, w)?;
    }
    if let Some(mark) = p.uncertain {
        uncertain = Some(merge(uncertain, mark));
    }
    let newer = p
        .hard_state
        .filter(|h| current.is_none_or(|c| h.term >= c.term));
    // A commit past the entries the log still holds would name entries it lacks; the
    // leader tells the replica its commit again.
    let hard = newer.or(current).map(|h| format::HardState {
        commit: h.commit.min(last_index),
        ..h
    });
    if hard != current {
        update.hard_state = hard;
    }
    if update == crate::Update::default() && uncertain == g.uncertain.map(|(m, _)| m) {
        return Ok(None);
    }
    Ok(Some(Restore {
        group: p.group,
        update,
        uncertain,
        damaged: false,
    }))
}

/// The mark `mark` widened to the entries `w` a lost frame wrote, if it wrote any.
fn lacking(
    mark: Option<format::Start>,
    w: format::Written,
) -> Result<Option<format::Start>, LogError> {
    if w.count == 0 {
        return Ok(mark);
    }
    let lost = format::Start {
        index: w
            .first
            .checked_add(w.count)
            .and_then(|end| end.checked_sub(1))
            .ok_or(LogError::Damaged("an index past u64"))?,
        term: w.term,
    };
    Ok(Some(merge(mark, lost)))
}

/// A mark covering both marks.
fn merge(mark: Option<format::Start>, other: format::Start) -> format::Start {
    match mark {
        Some(m) => format::Start {
            index: m.index.max(other.index),
            term: m.term.max(other.term),
        },
        None => other,
    }
}

/// Applies one frame's records, in order, to the groups being rebuilt. `base` is the file
/// offset of the frame's payload in segment `slot`.
fn replay_records(
    groups: &mut HashMap<u128, Replayed>,
    slot: u32,
    base: u64,
    records: Vec<Owned>,
    tag: usize,
) -> Result<(), LogError> {
    let place = |at: usize| -> Result<Place, LogError> {
        Ok(Place {
            slot,
            offset: u64::try_from(at)
                .ok()
                .and_then(|at| base.checked_add(at))
                .ok_or(LogError::Damaged("an offset past u64"))?,
        })
    };
    for record in records {
        replay_record(groups, record, &place, tag)?;
    }
    Ok(())
}

/// Applies one frame's decoded records and skipped corrupt records in exact record order under
/// per-group quarantine: a replayed [`Owned::Removed`] clears any prior quarantine for that group
/// so a quarantined -> removed -> rebuilt group is never wiped or resurrected as damaged.
fn replay_quarantining_steps(
    replay: &mut Replay,
    slot: u32,
    base: u64,
    frame_sequence: u64,
    steps: Vec<Result<Owned, format::CorruptRecord>>,
    tag: usize,
) -> Result<(), LogError> {
    let place = |at: usize| -> Result<Place, LogError> {
        Ok(Place {
            slot,
            offset: u64::try_from(at)
                .ok()
                .and_then(|at| base.checked_add(at))
                .ok_or(LogError::Damaged("an offset past u64"))?,
        })
    };
    for step in steps {
        match step {
            Err(bad) => record_quarantined(&mut replay.quarantined, bad, frame_sequence),
            Ok(Owned::Removed { group }) => {
                replay.groups.remove(&group);
                replay.quarantined.retain(|q| q.group != group);
            }
            Ok(record) => replay_record(&mut replay.groups, record, &place, tag)?,
        }
    }
    Ok(())
}

/// Applies one decoded record to `groups`.
fn replay_record(
    groups: &mut HashMap<u128, Replayed>,
    record: Owned,
    place: &impl Fn(usize) -> Result<Place, LogError>,
    tag: usize,
) -> Result<(), LogError> {
    match record {
        Owned::Entries {
            group,
            first,
            entries,
        } => {
            let g = groups.entry(group).or_default();
            g.truncate(first);
            let held = u64::try_from(entries.len()).unwrap_or(u64::MAX);
            let last = first
                .checked_add(held)
                .and_then(|end| end.checked_sub(1))
                .ok_or(LogError::Damaged("an index past u64"))?;
            insert(g, entries, place, tag)?;
            g.reach(last);
        }
        Owned::Relocated { group, entries, .. } => {
            insert(groups.entry(group).or_default(), entries, place, tag)?;
        }
        Owned::HardState { at, group, state } => {
            groups.entry(group).or_default().hard = Some((state, place(at)?));
        }
        Owned::Start { at, group, start } => {
            let g = groups.entry(group).or_default();
            g.start = start;
            g.start_at = Some(place(at)?);
            let last = g.last.max(start.index);
            g.reach(last);
        }
        // A sealed log's session key: what opens the records after it, not a group's piece.
        Owned::Key { .. } => {}
        Owned::Proposal { group, proposal } => {
            groups.entry(group).or_default().proposals.insert(
                proposal.index,
                state::Proposal {
                    term: proposal.term,
                    place: place(proposal.at)?,
                    bytes: proposal.bytes,
                },
            );
        }
        Owned::Removed { group } => {
            groups.remove(&group);
        }
        Owned::Uncertain { at, group, mark } => {
            groups.entry(group).or_default().uncertain = Some((mark, place(at)?));
        }
        Owned::Released { at, group, through } => {
            groups
                .entry(group)
                .or_default()
                .release(through, place(at)?);
        }
        Owned::Damaged { at, group } => {
            *groups.entry(group).or_default() = Replayed {
                damaged: Some(place(at)?),
                ..Replayed::default()
            };
        }
    }
    Ok(())
}

fn insert(
    g: &mut Replayed,
    entries: Vec<format::Decoded>,
    place: &impl Fn(usize) -> Result<Place, LogError>,
    tag: usize,
) -> Result<(), LogError> {
    for e in entries {
        let plain = e
            .bytes
            .len()
            .checked_sub(tag)
            .ok_or(LogError::Damaged("a sealed entry shorter than its tag"))?;
        let len = u32::try_from(plain).map_err(|_| LogError::Damaged("an entry past u32"))?;
        g.entries.insert(
            e.index,
            Slot {
                term: e.term,
                place: place(e.at)?,
                len,
                cached: None,
            },
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intra_frame_removed_clears_only_prior_quarantine_for_that_group() {
        let mut replay = Replay {
            groups: HashMap::new(),
            frames: 0,
            used: HashMap::new(),
            quarantined: Vec::new(),
        };
        // Corrupt(2) followed by Removed(2) in the same frame clears group 2 cleanly.
        let steps_clear = vec![
            Err(format::CorruptRecord { group: 2, index: 1 }),
            Ok(Owned::Removed { group: 2 }),
        ];
        replay_quarantining_steps(&mut replay, 0, 0, 1, steps_clear, 0).unwrap();
        assert!(replay.quarantined.is_empty());

        // Removed(2) followed by Corrupt(2) in the same frame quarantines group 2.
        let steps_keep = vec![
            Ok(Owned::Removed { group: 2 }),
            Err(format::CorruptRecord { group: 2, index: 3 }),
        ];
        replay_quarantining_steps(&mut replay, 0, 0, 2, steps_keep, 0).unwrap();
        assert_eq!(
            replay.quarantined,
            vec![QuarantinedGroup {
                group: 2,
                frame_sequence: 2,
                index: 3,
            }]
        );
    }

    #[test]
    fn multi_block_direct_read_header_check_rejects_mismatch_and_short() {
        let mut a = vec![0xabu8; format::FRAME_HEADER_LEN + 16];
        let mut b = a.clone();
        assert!(same_frame_header(&a, &b));
        // Tail payload bytes outside header do not invalidate header comparison.
        b[format::FRAME_HEADER_LEN] ^= 0xff;
        assert!(same_frame_header(&a, &b));
        // Mutating any header byte rejects.
        b[0] ^= 0x01;
        assert!(!same_frame_header(&a, &b));
        // Short buffer rejects.
        a.truncate(format::FRAME_HEADER_LEN - 1);
        assert!(!same_frame_header(&a, &b));
    }
}
