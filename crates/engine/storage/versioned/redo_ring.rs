//! The redo ring (CP-T1.3, T-T1.3.1): a redo file written in place, never cut or grown after it
//! opens. The file is materialized once ([`Disk::preallocate_materialized`]), so every flush is a
//! [`Disk::write_sync_in_place`] over bytes the file system already holds: `RWF_DSYNC` on Linux,
//! `FILE_FLUSH_MIN_METADATA` on Windows, `F_FULLFSYNC` on macOS, with no length or extent change
//! to make durable (Checkpoint 1's `nvme_flush_probe`, `M1b` against `M0`).
//!
//! Layout: two superblock slots of one alignment unit each, then `capacity` bytes of ring. Every
//! byte of the ring has a log position `pos` that only grows; it sits at `pos % capacity` and was
//! written in generation `pos / capacity`. Frames are whole alignment units and never straddle
//! the ring's end: a frame that would is preceded by a wrap sentinel filling the rest of the lap.
//!
//! Frame (little-endian), `frame_len` bytes:
//!
//! | bytes      | field                                                        |
//! |------------|--------------------------------------------------------------|
//! | `0..4`     | magic `AMRF`                                                 |
//! | `4..6`     | format version                                               |
//! | `6..8`     | flags: `1` marks a wrap sentinel, every other bit is zero    |
//! | `8..16`    | generation                                                   |
//! | `16..24`   | `min_ts`                                                     |
//! | `24..32`   | `max_ts`                                                     |
//! | `32..36`   | `payload_len`                                                |
//! | `36..40`   | `frame_len`                                                  |
//! | `40..44`   | CRC-32C of the payload                                       |
//! | `44..48`   | CRC-32C of bytes `0..44`                                     |
//! | `48..`     | payload, then zeros                                          |
//! | last 12    | generation again, then CRC-32C of the header and that copy   |
//!
//! The header and the trailer sit in the frame's first and last sectors, so a write torn at any
//! sector boundary fails one of the three checksums or the generation match.
//!
//! Recovery reads the superblock's tail (the oldest position not yet reclaimed, written durably
//! before any byte behind it is overwritten) and walks forward frame by frame, each expected at
//! the generation its position implies. The walk stops at the first frame that fails a check or
//! carries another generation: a torn write, a corrupt frame, or an earlier lap's leftovers.

use super::disk::{os_page_align, Disk, File};
use super::page::PAGE_SIZE;
use crate::error::LimboError;
use std::collections::VecDeque;

const FRAME_MAGIC: [u8; 4] = *b"AMRF";
const SUPER_MAGIC: [u8; 4] = *b"AMRS";
const FORMAT_VERSION: u16 = 1;
const FLAG_WRAP: u16 = 1;
/// Bytes of a frame's header.
pub const FRAME_HEADER_BYTES: usize = 48;
/// Bytes of a frame's trailer.
pub const FRAME_TRAILER_BYTES: usize = 12;
const SUPER_BYTES: usize = 44;
const SUPER_SLOTS: u64 = 2;

/// Why the ring refused.
#[derive(Debug)]
pub enum RingError {
    /// Appending needs more room than the checkpoint has freed: the oldest frame still live
    /// carries `oldest_uncheckpointed_ts` (`0` when only a wrap sentinel is live), so a checkpoint
    /// through it frees room. Nothing was written.
    RingFull {
        oldest_uncheckpointed_ts: u64,
        needed_bytes: u64,
        free_bytes: u64,
    },
    /// A frame of `frame_bytes` can never fit a ring of `capacity_bytes`.
    FrameTooLarge {
        frame_bytes: u64,
        capacity_bytes: u64,
    },
    /// `min_ts` above `max_ts`.
    InvalidTimestamps { min_ts: u64, max_ts: u64 },
    /// An alignment that is not a power of two at least the engine's page, or a capacity that
    /// holds no frame.
    InvalidGeometry { align: u64, capacity: u64 },
    /// The file's superblock was written for another geometry.
    GeometryMismatch {
        expected: RingGeometry,
        found: RingGeometry,
    },
    /// An earlier write or flush failed, so the file's bytes past the last durable frame are
    /// unknown; reopen to recover.
    Failed,
    /// A position or length past `u64`.
    Overflow,
    /// The disk's own failure.
    Disk(LimboError),
}

impl std::fmt::Display for RingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RingFull {
                oldest_uncheckpointed_ts,
                needed_bytes,
                free_bytes,
            } => write!(
                f,
                "redo ring full: {needed_bytes} bytes needed, {free_bytes} free until a \
                 checkpoint through ts {oldest_uncheckpointed_ts}"
            ),
            Self::FrameTooLarge {
                frame_bytes,
                capacity_bytes,
            } => write!(
                f,
                "redo frame of {frame_bytes} bytes exceeds the ring's {capacity_bytes}"
            ),
            Self::InvalidTimestamps { min_ts, max_ts } => {
                write!(f, "redo frame min_ts {min_ts} above max_ts {max_ts}")
            }
            Self::InvalidGeometry { align, capacity } => write!(
                f,
                "redo ring geometry invalid: align {align}, capacity {capacity}"
            ),
            Self::GeometryMismatch { expected, found } => write!(
                f,
                "redo ring written with {found:?}, opened with {expected:?}"
            ),
            Self::Failed => write!(f, "redo ring failed earlier; reopen to recover"),
            Self::Overflow => write!(f, "redo ring position overflow"),
            Self::Disk(e) => write!(f, "redo ring disk failure: {e}"),
        }
    }
}

impl std::error::Error for RingError {}

impl From<LimboError> for RingError {
    fn from(e: LimboError) -> Self {
        Self::Disk(e)
    }
}

/// The ring's shape: alignment unit and capacity, both fixed for the file's life.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RingGeometry {
    align: u64,
    capacity: u64,
}

impl RingGeometry {
    /// `align` must be a power of two at least the engine's page; `capacity_bytes` (the caller's
    /// budget for this ring) rounds up to a whole number of alignment units.
    pub fn new(align: usize, capacity_bytes: u64) -> Result<Self, RingError> {
        let align_u64 = u64::try_from(align).map_err(|_| RingError::Overflow)?;
        let floor = u64::try_from(PAGE_SIZE).map_err(|_| RingError::Overflow)?;
        let invalid = RingError::InvalidGeometry {
            align: align_u64,
            capacity: capacity_bytes,
        };
        if !align_u64.is_power_of_two() || align_u64 < floor || capacity_bytes == 0 {
            return Err(invalid);
        }
        let capacity = align_up(capacity_bytes, align_u64)?;
        Ok(Self {
            align: align_u64,
            capacity,
        })
    }

    /// The host's virtual-memory page as the alignment unit: a multiple of every sector size
    /// the platforms Amphora runs on report, so aligned writes never share a sector.
    pub fn for_host(capacity_bytes: u64) -> Result<Self, RingError> {
        Self::new(os_page_align(), capacity_bytes)
    }

    #[must_use]
    pub const fn align(self) -> u64 {
        self.align
    }

    #[must_use]
    pub const fn capacity(self) -> u64 {
        self.capacity
    }

    /// Where the ring starts in the file, past the superblock slots.
    pub fn ring_start(self) -> Result<u64, RingError> {
        self.align
            .checked_mul(SUPER_SLOTS)
            .ok_or(RingError::Overflow)
    }

    /// The file's whole length.
    pub fn file_len(self) -> Result<u64, RingError> {
        self.ring_start()?
            .checked_add(self.capacity)
            .ok_or(RingError::Overflow)
    }

    /// The frame length a payload of `payload_len` bytes takes.
    pub fn frame_len(self, payload_len: usize) -> Result<u64, RingError> {
        let raw = payload_len
            .checked_add(FRAME_HEADER_BYTES)
            .and_then(|n| n.checked_add(FRAME_TRAILER_BYTES))
            .ok_or(RingError::Overflow)?;
        align_up(
            u64::try_from(raw).map_err(|_| RingError::Overflow)?,
            self.align,
        )
    }

    /// The ring offset and generation of log position `pos`.
    fn locate(self, pos: u64) -> Result<(u64, u64), RingError> {
        let offset = pos.checked_rem(self.capacity).ok_or(RingError::Overflow)?;
        let generation = pos.checked_div(self.capacity).ok_or(RingError::Overflow)?;
        Ok((offset, generation))
    }

    /// The file offset of log position `pos`.
    fn file_offset(self, pos: u64) -> Result<u64, RingError> {
        let (offset, _) = self.locate(pos)?;
        self.ring_start()?
            .checked_add(offset)
            .ok_or(RingError::Overflow)
    }
}

/// One live stretch of the ring, oldest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Span {
    start: u64,
    end: u64,
    content: SpanContent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpanContent {
    /// A frame of records, reclaimable once a checkpoint covers `max_ts`.
    Frame { max_ts: u64 },
    /// A wrap sentinel and the rest of its lap: no records, reclaimable whenever it is oldest.
    Wrap,
}

/// A frame recovered by [`RedoRing::scan`], in log order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredFrame {
    pub pos: u64,
    pub generation: u64,
    pub min_ts: u64,
    pub max_ts: u64,
    pub payload: Vec<u8>,
}

/// What [`RedoRing::scan`] found.
#[derive(Debug)]
pub struct RingScan {
    /// The oldest position not reclaimed, from the superblock.
    pub tail_pos: u64,
    /// The position after the last intact frame: where the next append goes.
    pub head_pos: u64,
    /// The intact frames from the tail on, in log order.
    pub frames: Vec<RecoveredFrame>,
    spans: VecDeque<Span>,
    super_seq: u64,
}

/// Where an append landed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Appended {
    pub pos: u64,
    pub generation: u64,
    pub file_offset: u64,
    pub frame_len: u64,
    /// Whether the append wrote a wrap sentinel and started a new generation first.
    pub wrapped: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Health {
    Writable,
    /// A write or flush failed: bytes past the last durable frame are unknown.
    Failed,
}

/// The ring's writer: one per redo file, owned by that file's flusher.
#[derive(Debug)]
pub struct RedoRing {
    file: File,
    geometry: RingGeometry,
    /// Next append position.
    head_pos: u64,
    /// Live spans, oldest first; the first span's start is the durable tail.
    spans: VecDeque<Span>,
    /// The tail when no span is live.
    empty_tail: u64,
    super_seq: u64,
    scratch: Vec<u8>,
    health: Health,
}

impl RedoRing {
    /// Opens the ring in `file`: materializes the whole file once, then recovers every intact
    /// frame from the durable tail on. The caller replays the frames whose `max_ts` exceeds its
    /// checkpoint and calls [`RedoRing::reclaim_through`] with that checkpoint.
    pub fn open<D: Disk + ?Sized>(
        disk: &D,
        file: File,
        geometry: RingGeometry,
    ) -> Result<(Self, Vec<RecoveredFrame>), RingError> {
        disk.preallocate_materialized(file, geometry.file_len()?)?;
        let scan = Self::scan(disk, file, geometry)?;
        let max_spans = geometry
            .capacity
            .checked_div(geometry.align)
            .ok_or(RingError::Overflow)?;
        let mut spans = VecDeque::new();
        spans
            .try_reserve_exact(usize::try_from(max_spans).map_err(|_| RingError::Overflow)?)
            .map_err(|_| RingError::Disk(LimboError::OutOfMemory))?;
        spans.extend(scan.spans);
        let ring = Self {
            file,
            geometry,
            head_pos: scan.head_pos,
            spans,
            empty_tail: scan.tail_pos,
            super_seq: scan.super_seq,
            scratch: Vec::new(),
            health: Health::Writable,
        };
        Ok((ring, scan.frames))
    }

    /// Reads the ring without changing it: the durable tail, then each intact frame in log order
    /// until the first torn, corrupt or earlier-generation one.
    pub fn scan<D: Disk + ?Sized>(
        disk: &D,
        file: File,
        geometry: RingGeometry,
    ) -> Result<RingScan, RingError> {
        let (super_seq, tail_pos) = read_superblock(disk, file, geometry)?;
        let mut frames = Vec::new();
        let mut spans = VecDeque::new();
        let end = tail_pos
            .checked_add(geometry.capacity)
            .ok_or(RingError::Overflow)?;
        let mut pos = tail_pos;
        let mut buf = Vec::new();
        while pos < end {
            let Some(frame) = read_frame(disk, file, geometry, pos, &mut buf)? else {
                break;
            };
            let next = pos
                .checked_add(frame.frame_len)
                .ok_or(RingError::Overflow)?;
            if next > end {
                break;
            }
            match frame.kind {
                FrameKind::Wrap => {
                    let (offset, _) = geometry.locate(pos)?;
                    let lap_end = pos
                        .checked_add(
                            geometry
                                .capacity
                                .checked_sub(offset)
                                .ok_or(RingError::Overflow)?,
                        )
                        .ok_or(RingError::Overflow)?;
                    if lap_end > end {
                        break;
                    }
                    spans.push_back(Span {
                        start: pos,
                        end: lap_end,
                        content: SpanContent::Wrap,
                    });
                    pos = lap_end;
                }
                FrameKind::Records { min_ts, max_ts } => {
                    let payload = buf
                        .get(FRAME_HEADER_BYTES..)
                        .and_then(|rest| rest.get(..frame.payload_len))
                        .ok_or(RingError::Overflow)?;
                    let mut owned = Vec::new();
                    owned
                        .try_reserve_exact(payload.len())
                        .map_err(|_| RingError::Disk(LimboError::OutOfMemory))?;
                    owned.extend_from_slice(payload);
                    frames.push(RecoveredFrame {
                        pos,
                        generation: frame.generation,
                        min_ts,
                        max_ts,
                        payload: owned,
                    });
                    spans.push_back(Span {
                        start: pos,
                        end: next,
                        content: SpanContent::Frame { max_ts },
                    });
                    pos = next;
                }
            }
        }
        Ok(RingScan {
            tail_pos,
            head_pos: pos,
            frames,
            spans,
            super_seq,
        })
    }

    #[must_use]
    pub const fn geometry(&self) -> RingGeometry {
        self.geometry
    }

    #[must_use]
    pub const fn head_pos(&self) -> u64 {
        self.head_pos
    }

    /// The oldest position not reclaimed.
    #[must_use]
    pub fn tail_pos(&self) -> u64 {
        self.spans.front().map_or(self.empty_tail, |s| s.start)
    }

    /// The generation the next append writes in (before any wrap it needs).
    pub fn generation(&self) -> Result<u64, RingError> {
        Ok(self.geometry.locate(self.head_pos)?.1)
    }

    /// Bytes an append may use without overwriting a live frame.
    pub fn free_bytes(&self) -> Result<u64, RingError> {
        let used = self
            .head_pos
            .checked_sub(self.tail_pos())
            .ok_or(RingError::Overflow)?;
        self.geometry
            .capacity
            .checked_sub(used)
            .ok_or(RingError::Overflow)
    }

    /// Appends one frame of records `min_ts..=max_ts` and makes it durable before returning.
    /// Refuses with [`RingError::RingFull`], writing nothing, when the frame (and the wrap
    /// sentinel it needs) would overwrite any frame a checkpoint has not covered.
    pub fn append<D: Disk + ?Sized>(
        &mut self,
        disk: &D,
        payload: &[u8],
        min_ts: u64,
        max_ts: u64,
    ) -> Result<Appended, RingError> {
        if self.health == Health::Failed {
            return Err(RingError::Failed);
        }
        if min_ts > max_ts {
            return Err(RingError::InvalidTimestamps { min_ts, max_ts });
        }
        let geometry = self.geometry;
        let frame_len = geometry.frame_len(payload.len())?;
        if frame_len > geometry.capacity {
            return Err(RingError::FrameTooLarge {
                frame_bytes: frame_len,
                capacity_bytes: geometry.capacity,
            });
        }
        let (head_off, _) = geometry.locate(self.head_pos)?;
        let room_in_lap = geometry
            .capacity
            .checked_sub(head_off)
            .ok_or(RingError::Overflow)?;
        let wrap_pad = if frame_len > room_in_lap {
            room_in_lap
        } else {
            0
        };
        let needed = wrap_pad.checked_add(frame_len).ok_or(RingError::Overflow)?;
        let free = self.free_bytes()?;
        if needed > free {
            return Err(RingError::RingFull {
                oldest_uncheckpointed_ts: self.oldest_live_ts(),
                needed_bytes: needed,
                free_bytes: free,
            });
        }
        let wrapped = wrap_pad > 0;
        if wrapped {
            let lap_end = self
                .head_pos
                .checked_add(wrap_pad)
                .ok_or(RingError::Overflow)?;
            let (_, generation) = geometry.locate(self.head_pos)?;
            let sentinel_len = usize::try_from(geometry.align).map_err(|_| RingError::Overflow)?;
            encode_frame(
                &mut self.scratch,
                sentinel_len,
                FrameFields {
                    flags: FLAG_WRAP,
                    generation,
                    min_ts: 0,
                    max_ts: 0,
                },
                &[],
            )?;
            self.write_durably(disk, self.head_pos, sentinel_len)?;
            self.spans.push_back(Span {
                start: self.head_pos,
                end: lap_end,
                content: SpanContent::Wrap,
            });
            self.head_pos = lap_end;
        }
        let pos = self.head_pos;
        let (_, generation) = geometry.locate(pos)?;
        let frame_usize = usize::try_from(frame_len).map_err(|_| RingError::Overflow)?;
        encode_frame(
            &mut self.scratch,
            frame_usize,
            FrameFields {
                flags: 0,
                generation,
                min_ts,
                max_ts,
            },
            payload,
        )?;
        self.write_durably(disk, pos, frame_usize)?;
        let end = pos.checked_add(frame_len).ok_or(RingError::Overflow)?;
        self.spans.push_back(Span {
            start: pos,
            end,
            content: SpanContent::Frame { max_ts },
        });
        self.head_pos = end;
        Ok(Appended {
            pos,
            generation,
            file_offset: geometry.file_offset(pos)?,
            frame_len,
            wrapped,
        })
    }

    /// Frees, oldest first, every frame whose `max_ts` is at most `checkpoint_durable_ts` (and
    /// every wrap sentinel that becomes oldest), stopping at the first frame the checkpoint does
    /// not cover. The new tail is made durable in the superblock before any freed byte can be
    /// overwritten. Returns the bytes freed.
    pub fn reclaim_through<D: Disk + ?Sized>(
        &mut self,
        disk: &D,
        checkpoint_durable_ts: u64,
    ) -> Result<u64, RingError> {
        if self.health == Health::Failed {
            return Err(RingError::Failed);
        }
        let mut freed_spans = 0usize;
        let mut new_tail = self.tail_pos();
        for span in &self.spans {
            let covered = match span.content {
                SpanContent::Wrap => true,
                SpanContent::Frame { max_ts } => max_ts <= checkpoint_durable_ts,
            };
            if !covered {
                break;
            }
            freed_spans = freed_spans.checked_add(1).ok_or(RingError::Overflow)?;
            new_tail = span.end;
        }
        if freed_spans == 0 {
            return Ok(0);
        }
        let freed = new_tail
            .checked_sub(self.tail_pos())
            .ok_or(RingError::Overflow)?;
        let seq = self.super_seq.checked_add(1).ok_or(RingError::Overflow)?;
        self.write_superblock(disk, seq, new_tail)?;
        self.super_seq = seq;
        self.spans.drain(..freed_spans).for_each(drop);
        self.empty_tail = new_tail;
        Ok(freed)
    }

    /// The `max_ts` of the oldest live frame, `0` when none is live.
    fn oldest_live_ts(&self) -> u64 {
        self.spans
            .iter()
            .find_map(|s| match s.content {
                SpanContent::Frame { max_ts } => Some(max_ts),
                SpanContent::Wrap => None,
            })
            .unwrap_or(0)
    }

    fn write_superblock<D: Disk + ?Sized>(
        &mut self,
        disk: &D,
        seq: u64,
        tail_pos: u64,
    ) -> Result<(), RingError> {
        let align = usize::try_from(self.geometry.align).map_err(|_| RingError::Overflow)?;
        self.scratch.clear();
        self.scratch
            .try_reserve(align)
            .map_err(|_| RingError::Disk(LimboError::OutOfMemory))?;
        self.scratch.resize(align, 0);
        let head = self
            .scratch
            .get_mut(..SUPER_BYTES)
            .ok_or(RingError::Overflow)?;
        encode_superblock(head, seq, tail_pos, self.geometry)?;
        let slot = seq.checked_rem(SUPER_SLOTS).ok_or(RingError::Overflow)?;
        let at = slot
            .checked_mul(self.geometry.align)
            .ok_or(RingError::Overflow)?;
        let result = disk.write_sync_in_place(self.file, at, &self.scratch);
        self.settle(result)
    }

    fn write_durably<D: Disk + ?Sized>(
        &mut self,
        disk: &D,
        pos: u64,
        len: usize,
    ) -> Result<(), RingError> {
        let at = self.geometry.file_offset(pos)?;
        let bytes = self.scratch.get(..len).ok_or(RingError::Overflow)?;
        let result = disk.write_sync_in_place(self.file, at, bytes);
        self.settle(result)
    }

    fn settle(&mut self, result: crate::Result<()>) -> Result<(), RingError> {
        result.map_err(|e| {
            self.health = Health::Failed;
            RingError::Disk(e)
        })
    }
}

#[derive(Clone, Copy)]
struct FrameFields {
    flags: u16,
    generation: u64,
    min_ts: u64,
    max_ts: u64,
}

/// Fills `out` with one frame of `frame_len` bytes.
fn encode_frame(
    out: &mut Vec<u8>,
    frame_len: usize,
    fields: FrameFields,
    payload: &[u8],
) -> Result<(), RingError> {
    out.clear();
    out.try_reserve(frame_len)
        .map_err(|_| RingError::Disk(LimboError::OutOfMemory))?;
    out.resize(frame_len, 0);
    let payload_len = u32::try_from(payload.len()).map_err(|_| RingError::Overflow)?;
    let frame_len_u32 = u32::try_from(frame_len).map_err(|_| RingError::Overflow)?;
    let mut header = [0u8; FRAME_HEADER_BYTES];
    put(&mut header, 0, &FRAME_MAGIC)?;
    put(&mut header, 4, &FORMAT_VERSION.to_le_bytes())?;
    put(&mut header, 6, &fields.flags.to_le_bytes())?;
    put(&mut header, 8, &fields.generation.to_le_bytes())?;
    put(&mut header, 16, &fields.min_ts.to_le_bytes())?;
    put(&mut header, 24, &fields.max_ts.to_le_bytes())?;
    put(&mut header, 32, &payload_len.to_le_bytes())?;
    put(&mut header, 36, &frame_len_u32.to_le_bytes())?;
    put(&mut header, 40, &crc32c::crc32c(payload).to_le_bytes())?;
    let header_crc = crc32c::crc32c(header.get(..44).ok_or(RingError::Overflow)?);
    put(&mut header, 44, &header_crc.to_le_bytes())?;
    put(out, 0, &header)?;
    put(out, FRAME_HEADER_BYTES, payload)?;
    let trailer_at = frame_len
        .checked_sub(FRAME_TRAILER_BYTES)
        .ok_or(RingError::Overflow)?;
    put(out, trailer_at, &fields.generation.to_le_bytes())?;
    let trailer_crc = trailer_crc(&header, fields.generation);
    let crc_at = trailer_at.checked_add(8).ok_or(RingError::Overflow)?;
    put(out, crc_at, &trailer_crc.to_le_bytes())
}

fn trailer_crc(header: &[u8; FRAME_HEADER_BYTES], generation: u64) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(header), &generation.to_le_bytes())
}

#[derive(Clone, Copy)]
enum FrameKind {
    Wrap,
    Records { min_ts: u64, max_ts: u64 },
}

#[derive(Clone, Copy)]
struct ReadFrame {
    kind: FrameKind,
    generation: u64,
    payload_len: usize,
    frame_len: u64,
}

/// Reads and checks the frame at `pos` into `buf`: `None` when it is torn, corrupt, of another
/// generation, or not a frame at all.
fn read_frame<D: Disk + ?Sized>(
    disk: &D,
    file: File,
    geometry: RingGeometry,
    pos: u64,
    buf: &mut Vec<u8>,
) -> Result<Option<ReadFrame>, RingError> {
    let (offset, generation) = geometry.locate(pos)?;
    let at = geometry.file_offset(pos)?;
    let mut header = [0u8; FRAME_HEADER_BYTES];
    if disk.read_at(file, at, &mut header)? < FRAME_HEADER_BYTES {
        return Ok(None);
    }
    let Some(parsed) = parse_header(&header, geometry, offset, generation)? else {
        return Ok(None);
    };
    let frame_usize = usize::try_from(parsed.frame_len).map_err(|_| RingError::Overflow)?;
    buf.clear();
    buf.try_reserve(frame_usize)
        .map_err(|_| RingError::Disk(LimboError::OutOfMemory))?;
    buf.resize(frame_usize, 0);
    if disk.read_at(file, at, buf)? < frame_usize {
        return Ok(None);
    }
    if buf.get(..FRAME_HEADER_BYTES) != Some(&header[..]) {
        return Ok(None);
    }
    let payload_end = FRAME_HEADER_BYTES
        .checked_add(parsed.payload_len)
        .ok_or(RingError::Overflow)?;
    let payload = buf
        .get(FRAME_HEADER_BYTES..payload_end)
        .ok_or(RingError::Overflow)?;
    if crc32c::crc32c(payload) != parsed.payload_crc {
        return Ok(None);
    }
    let trailer_at = frame_usize
        .checked_sub(FRAME_TRAILER_BYTES)
        .ok_or(RingError::Overflow)?;
    let trailer_gen = read_u64(buf, trailer_at)?;
    let trailer_crc_at = trailer_at.checked_add(8).ok_or(RingError::Overflow)?;
    let stored_trailer_crc = read_u32(buf, trailer_crc_at)?;
    if trailer_gen != generation || stored_trailer_crc != trailer_crc(&header, generation) {
        return Ok(None);
    }
    Ok(Some(ReadFrame {
        kind: parsed.kind,
        generation,
        payload_len: parsed.payload_len,
        frame_len: parsed.frame_len,
    }))
}

struct ParsedHeader {
    kind: FrameKind,
    payload_len: usize,
    frame_len: u64,
    payload_crc: u32,
}

fn parse_header(
    header: &[u8; FRAME_HEADER_BYTES],
    geometry: RingGeometry,
    offset: u64,
    generation: u64,
) -> Result<Option<ParsedHeader>, RingError> {
    if header.get(..4) != Some(&FRAME_MAGIC[..]) || read_u16(header, 4)? != FORMAT_VERSION {
        return Ok(None);
    }
    let stored_header_crc = read_u32(header, 44)?;
    if crc32c::crc32c(header.get(..44).ok_or(RingError::Overflow)?) != stored_header_crc {
        return Ok(None);
    }
    let flags = read_u16(header, 6)?;
    let stored_generation = read_u64(header, 8)?;
    let min_ts = read_u64(header, 16)?;
    let max_ts = read_u64(header, 24)?;
    let payload_len = usize::try_from(read_u32(header, 32)?).map_err(|_| RingError::Overflow)?;
    let frame_len = u64::from(read_u32(header, 36)?);
    let payload_crc = read_u32(header, 40)?;
    if stored_generation != generation || min_ts > max_ts {
        return Ok(None);
    }
    if frame_len != geometry.frame_len(payload_len)? {
        return Ok(None);
    }
    let fits = offset
        .checked_add(frame_len)
        .is_some_and(|end| end <= geometry.capacity);
    if !fits {
        return Ok(None);
    }
    let kind = match flags {
        0 => FrameKind::Records { min_ts, max_ts },
        FLAG_WRAP if payload_len == 0 && min_ts == 0 && max_ts == 0 => FrameKind::Wrap,
        _ => return Ok(None),
    };
    Ok(Some(ParsedHeader {
        kind,
        payload_len,
        frame_len,
        payload_crc,
    }))
}

fn encode_superblock(
    out: &mut [u8],
    seq: u64,
    tail_pos: u64,
    geometry: RingGeometry,
) -> Result<(), RingError> {
    put(out, 0, &SUPER_MAGIC)?;
    put(out, 4, &FORMAT_VERSION.to_le_bytes())?;
    put(out, 6, &0u16.to_le_bytes())?;
    put(out, 8, &seq.to_le_bytes())?;
    put(out, 16, &tail_pos.to_le_bytes())?;
    put(out, 24, &geometry.capacity.to_le_bytes())?;
    put(out, 32, &geometry.align.to_le_bytes())?;
    let crc = crc32c::crc32c(out.get(..40).ok_or(RingError::Overflow)?);
    put(out, 40, &crc.to_le_bytes())
}

/// The newest intact superblock's `(seq, tail_pos)`, or `(0, 0)` for a ring never reclaimed.
fn read_superblock<D: Disk + ?Sized>(
    disk: &D,
    file: File,
    geometry: RingGeometry,
) -> Result<(u64, u64), RingError> {
    let mut best: Option<(u64, u64)> = None;
    for slot in 0..SUPER_SLOTS {
        let at = slot
            .checked_mul(geometry.align)
            .ok_or(RingError::Overflow)?;
        let mut raw = [0u8; SUPER_BYTES];
        if disk.read_at(file, at, &mut raw)? < SUPER_BYTES {
            continue;
        }
        if raw.get(..4) != Some(&SUPER_MAGIC[..])
            || read_u16(&raw, 4)? != FORMAT_VERSION
            || crc32c::crc32c(raw.get(..40).ok_or(RingError::Overflow)?) != read_u32(&raw, 40)?
        {
            continue;
        }
        let found = RingGeometry {
            capacity: read_u64(&raw, 24)?,
            align: read_u64(&raw, 32)?,
        };
        if found != geometry {
            return Err(RingError::GeometryMismatch {
                expected: geometry,
                found,
            });
        }
        let seq = read_u64(&raw, 8)?;
        let tail_pos = read_u64(&raw, 16)?;
        if best.is_none_or(|(best_seq, _)| seq > best_seq) {
            best = Some((seq, tail_pos));
        }
    }
    Ok(best.unwrap_or((0, 0)))
}

fn put(out: &mut [u8], at: usize, bytes: &[u8]) -> Result<(), RingError> {
    let end = at.checked_add(bytes.len()).ok_or(RingError::Overflow)?;
    out.get_mut(at..end)
        .ok_or(RingError::Overflow)?
        .copy_from_slice(bytes);
    Ok(())
}

fn read_array<const N: usize>(buf: &[u8], at: usize) -> Result<[u8; N], RingError> {
    let end = at.checked_add(N).ok_or(RingError::Overflow)?;
    let slice = buf.get(at..end).ok_or(RingError::Overflow)?;
    <[u8; N]>::try_from(slice).map_err(|_| RingError::Overflow)
}

fn read_u16(buf: &[u8], at: usize) -> Result<u16, RingError> {
    Ok(u16::from_le_bytes(read_array(buf, at)?))
}

fn read_u32(buf: &[u8], at: usize) -> Result<u32, RingError> {
    Ok(u32::from_le_bytes(read_array(buf, at)?))
}

fn read_u64(buf: &[u8], at: usize) -> Result<u64, RingError> {
    Ok(u64::from_le_bytes(read_array(buf, at)?))
}

fn align_up(value: u64, align: u64) -> Result<u64, RingError> {
    let rem = value.checked_rem(align).ok_or(RingError::Overflow)?;
    if rem == 0 {
        Ok(value)
    } else {
        value
            .checked_add(align.checked_sub(rem).ok_or(RingError::Overflow)?)
            .ok_or(RingError::Overflow)
    }
}

/// The flush cohort a device's measured costs call for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CohortTarget {
    /// Hockney's half-performance length `n½ = t₀ / s` (fixed cost over per-byte cost): below
    /// it the fixed cost dominates a flush, above it the transfer does. Clamped to one alignment
    /// unit and the ring's capacity.
    pub target_bytes: u64,
    /// The fixed cost `t₀`: merging two cohorts saves at most one fixed cost, so waiting longer
    /// for company never pays.
    pub max_wait_ns: u64,
}

/// Online least-squares fit of `flush_ns = t₀ + s · bytes` over executed barriers (Hockney 1991,
/// "Performance parameters and benchmarking of supercomputers", Parallel Computing 17: the
/// `(r∞, n½)` model), updated by West's weighted mean and covariance recurrence (West 1979,
/// CACM 22(9)). Each sample weighs `1 / min(n, window)`: the exact mean until `window` samples,
/// then exponential forgetting over `window` = the frames the ring can hold, so the fit spans
/// the same history the ring does. Pure and deterministic: no clock, no I/O.
#[derive(Clone, Debug)]
pub struct AdaptiveCohortSizer {
    window: u64,
    min_bytes: u64,
    max_bytes: u64,
    samples: u64,
    mean_bytes: f64,
    mean_ns: f64,
    cov: f64,
    var_bytes: f64,
}

impl AdaptiveCohortSizer {
    /// A sizer for `geometry`'s ring: cohorts between one alignment unit and the capacity.
    pub fn for_ring(geometry: RingGeometry) -> Result<Self, RingError> {
        let window = geometry
            .capacity
            .checked_div(geometry.align)
            .ok_or(RingError::Overflow)?
            .max(1);
        Ok(Self {
            window,
            min_bytes: geometry.align,
            max_bytes: geometry.capacity,
            samples: 0,
            mean_bytes: 0.0,
            mean_ns: 0.0,
            cov: 0.0,
            var_bytes: 0.0,
        })
    }

    /// Records one executed barrier: `bytes` flushed in `flush_ns`.
    pub fn observe(&mut self, bytes: u64, flush_ns: u64) {
        self.samples = self.samples.saturating_add(1);
        let weight = 1.0 / u64_to_f64(self.samples.min(self.window));
        let x = u64_to_f64(bytes);
        let y = u64_to_f64(flush_ns);
        let dx = x - self.mean_bytes;
        let dy = y - self.mean_ns;
        self.mean_bytes += weight * dx;
        self.mean_ns += weight * dy;
        let keep = 1.0 - weight;
        self.cov = keep * (self.cov + weight * dx * dy);
        self.var_bytes = keep * (self.var_bytes + weight * dx * dx);
    }

    /// The fitted fixed cost and per-byte cost, once two distinct sizes have been seen.
    #[must_use]
    pub fn model(&self) -> Option<(f64, f64)> {
        if self.var_bytes <= 0.0 || !self.var_bytes.is_finite() {
            return None;
        }
        let per_byte = self.cov / self.var_bytes;
        let fixed = self.mean_ns - per_byte * self.mean_bytes;
        if per_byte.is_finite() && fixed.is_finite() {
            Some((fixed, per_byte))
        } else {
            None
        }
    }

    /// The cohort the fit calls for; `None` until [`Self::model`] has one. A device with no
    /// measurable per-byte cost takes the largest cohort, one with no fixed cost the smallest.
    #[must_use]
    pub fn target(&self) -> Option<CohortTarget> {
        let (fixed, per_byte) = self.model()?;
        let fixed_ns = f64_to_u64(fixed);
        let target_bytes = if per_byte <= 0.0 {
            self.max_bytes
        } else if fixed <= 0.0 {
            self.min_bytes
        } else {
            f64_to_u64(fixed / per_byte).clamp(self.min_bytes, self.max_bytes)
        };
        Some(CohortTarget {
            target_bytes,
            max_wait_ns: fixed_ns,
        })
    }
}

/// `u64` to `f64` through its two halves, each exact in an `f64`.
fn u64_to_f64(v: u64) -> f64 {
    let hi = u32::try_from(v.checked_shr(32).unwrap_or(0)).unwrap_or(u32::MAX);
    let lo = u32::try_from(v & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    f64::from(hi) * 4_294_967_296.0 + f64::from(lo)
}

/// A finite `f64` to `u64`, truncated toward zero and saturating; below one or not finite is `0`.
/// Decodes IEEE 754 binary64 directly: 52 fraction bits, an 11-bit exponent biased by 1023.
fn f64_to_u64(v: f64) -> u64 {
    if !v.is_finite() || v < 1.0 {
        return 0;
    }
    let bits = v.to_bits();
    let exponent = bits.checked_shr(52).unwrap_or(0) & 0x7ff;
    let fraction = (bits & 0x000f_ffff_ffff_ffff) | 0x0010_0000_0000_0000;
    let Some(power) = exponent.checked_sub(1023) else {
        return 0;
    };
    if power >= 64 {
        return u64::MAX;
    }
    let power = u32::try_from(power).unwrap_or(u32::MAX);
    match power.checked_sub(52) {
        Some(up) => fraction.checked_shl(up).unwrap_or(u64::MAX),
        None => fraction
            .checked_shr(52u32.saturating_sub(power))
            .unwrap_or(0),
    }
}
