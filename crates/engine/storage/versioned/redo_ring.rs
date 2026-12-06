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
//! Superblock (little-endian), the first 64 bytes of its slot. Slot 0 is written when the ring
//! is created, before any frame; each later tail goes to slot `seq % 2`. Slot 0 sits at offset 0
//! whatever the alignment, so a file written with another geometry is told apart before anything
//! changes it.
//!
//! | bytes    | field                                                   |
//! |----------|---------------------------------------------------------|
//! | `0..4`   | magic `AMRS`                                            |
//! | `4..6`   | format version                                          |
//! | `6..8`   | reserved, zero                                          |
//! | `8..16`  | sequence                                                |
//! | `16..24` | tail position, a whole number of alignment units        |
//! | `24..32` | the chain hash the frame at the tail carries            |
//! | `32..40` | capacity                                                |
//! | `40..48` | alignment unit                                          |
//! | `48..56` | ring salt                                               |
//! | `56..64` | XXH3-64 of bytes `0..56`                                |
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
//! | `40..48`   | `prev_hash`: the chain hash of the frame before this one     |
//! | `48..56`   | hash of the payload                                          |
//! | `56..64`   | nonce: 64 random bits drawn for this write                   |
//! | `64..72`   | hash of bytes `0..64`                                        |
//! | `72..`     | payload, then zeros                                          |
//! | last 16    | generation again, then the frame's chain hash                |
//!
//! Every frame hash is XXH3-64 seeded with the ring's salt, 64 random bits drawn when the ring is
//! created. The chain hash is that of the header hash and the generation, so it commits to the
//! whole frame and, through `prev_hash`, to every frame back to the tail. The nonce gives every
//! write its own chain hash, so a frame or wrap sentinel rewritten with the same contents after
//! the same predecessor chains to the frame that followed what it replaced only if 64 random
//! bits repeat. The header and the trailer sit in the frame's first and last sectors, so a write
//! torn at any sector boundary fails a hash or the generation match.
//!
//! Recovery reads the superblock's tail (the oldest position not yet reclaimed, written durably
//! before any byte behind it is overwritten) and walks forward frame by frame, each expected at
//! the generation its position implies and carrying the chain hash of the one before it. The walk
//! stops at the first frame that fails: a torn write, a corrupt frame, an earlier lap's
//! leftovers, a frame a rewrite of its predecessor orphaned, or bytes a payload carried that look
//! like a frame (they cannot carry hashes seeded with a salt the writer never saw).

use super::disk::{os_page_align, Disk, File};
use super::page::PAGE_SIZE;
use crate::error::LimboError;
use std::collections::VecDeque;
use twox_hash::XxHash3_64;

const FRAME_MAGIC: [u8; 4] = *b"AMRF";
const SUPER_MAGIC: [u8; 4] = *b"AMRS";
const FORMAT_VERSION: u16 = 3;
const FLAG_WRAP: u16 = 1;
/// Bytes of a frame's header.
pub const FRAME_HEADER_BYTES: usize = 72;
/// Bytes of a frame's trailer.
pub const FRAME_TRAILER_BYTES: usize = 16;
const NONCE_AT: usize = 56;
const HEADER_HASHED_BYTES: usize = 64;
const SUPER_BYTES: usize = 64;
const SUPER_HASHED_BYTES: usize = 56;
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
    /// The file's superblock was written for another geometry. Nothing was written.
    GeometryMismatch {
        expected: RingGeometry,
        found: RingGeometry,
    },
    /// The file holds a ring, or something else, but neither superblock slot is intact or the
    /// file is shorter than the ring, so which frames are live is unknown. Nothing was written.
    Corrupt,
    /// The file's superblock was written by format version `found`. Nothing was written.
    UnsupportedVersion { found: u16 },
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
            Self::Corrupt => write!(
                f,
                "redo ring corrupt: no intact superblock, or the file shorter than the ring"
            ),
            Self::UnsupportedVersion { found } => {
                write!(f, "redo ring written by format version {found}")
            }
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

fn out_of_memory<E>(_: E) -> RingError {
    RingError::Disk(LimboError::OutOfMemory)
}

/// The ring's shape: alignment unit and capacity, both fixed for the file's life.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RingGeometry {
    align: u64,
    capacity: u64,
}

impl RingGeometry {
    /// `align` must be a power of two at least the engine's page; `capacity_bytes` (the caller's
    /// budget for this ring) rounds up to a whole number of alignment units, and the file holding
    /// it must have a length within `u64`.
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
        let geometry = Self {
            align: align_u64,
            capacity: align_up(capacity_bytes, align_u64)?,
        };
        geometry.file_len()?;
        Ok(geometry)
    }

    /// The geometry a superblock records: `None` unless [`Self::new`] makes exactly it.
    fn parsed(align: u64, capacity: u64) -> Option<Self> {
        Self::new(usize::try_from(align).ok()?, capacity)
            .ok()
            .filter(|geometry| geometry.capacity == capacity)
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

    /// Bytes from `pos` to the end of its lap.
    fn room_in_lap(self, pos: u64) -> Result<u64, RingError> {
        let (offset, _) = self.locate(pos)?;
        self.capacity.checked_sub(offset).ok_or(RingError::Overflow)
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
    /// The chain hash of the frame at `start`: the `prev_hash` the frame after it carries.
    hash: u64,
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
}

/// Where an append landed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Appended {
    pub pos: u64,
    pub generation: u64,
    pub file_offset: u64,
    pub frame_len: u64,
    /// Whether the append started a new generation first, with one more durable write before
    /// the frame: a wrap sentinel, or for a ring with nothing live, the superblock moving its tail
    /// to the next lap's start.
    pub wrapped: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Health {
    Writable,
    /// A write or flush failed: bytes past the last durable frame are unknown.
    Failed,
}

/// One superblock slot's contents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Superblock {
    seq: u64,
    tail_pos: u64,
    tail_prev_hash: u64,
    geometry: RingGeometry,
    ring_salt: u64,
}

/// What one superblock slot holds.
enum Slot {
    /// All zero: never written.
    Blank,
    /// Not an intact superblock of this format.
    Torn,
    /// A superblock of another format version.
    OtherVersion(u16),
    Intact(Superblock),
}

/// The ring's writer: one per redo file, owned by that file's flusher.
#[derive(Debug)]
pub struct RedoRing {
    file: File,
    geometry: RingGeometry,
    ring_salt: u64,
    /// The oldest position not reclaimed: the durable superblock's tail.
    tail_pos: u64,
    /// The chain hash the frame at `tail_pos` carries.
    tail_prev_hash: u64,
    /// Live spans from `tail_pos` on, oldest first, each ending where the next starts; the last
    /// ends at the head.
    spans: VecDeque<Span>,
    super_seq: u64,
    scratch: Vec<u8>,
    health: Health,
}

impl RedoRing {
    /// Opens the ring in `file`. It reads both superblock slots first and refuses a file holding
    /// another geometry, another format version or no intact superblock before changing a byte;
    /// then it materializes the whole file once, writes a new ring's first superblock, and
    /// recovers every intact frame from the durable tail on. The caller replays the frames whose
    /// `max_ts` exceeds its checkpoint and calls [`RedoRing::reclaim_through`] with that
    /// checkpoint.
    pub fn open<D: Disk + ?Sized>(
        disk: &D,
        file: File,
        geometry: RingGeometry,
    ) -> Result<(Self, Vec<RecoveredFrame>), RingError> {
        let found = probe_superblock(disk, file, geometry)?;
        disk.preallocate_materialized(file, geometry.file_len()?)?;
        let mut scratch = Vec::new();
        let superblock = match found {
            Some(superblock) => superblock,
            None => {
                let ring_salt = rand::random::<u64>();
                let superblock = Superblock {
                    seq: 0,
                    tail_pos: 0,
                    tail_prev_hash: ring_salt,
                    geometry,
                    ring_salt,
                };
                let at = encode_superblock(&mut scratch, &superblock)?;
                disk.write_sync_in_place(file, at, &scratch)?;
                superblock
            }
        };
        let scan = recover(disk, file, &superblock)?;
        let ring = Self {
            file,
            geometry,
            ring_salt: superblock.ring_salt,
            tail_pos: superblock.tail_pos,
            tail_prev_hash: superblock.tail_prev_hash,
            spans: scan.spans,
            super_seq: superblock.seq,
            scratch,
            health: Health::Writable,
        };
        Ok((ring, scan.frames))
    }

    /// Reads the ring without changing it: the durable tail, then each intact frame in log order
    /// until the first torn, corrupt, earlier-generation or unchained one. A file never holding
    /// a ring scans empty.
    pub fn scan<D: Disk + ?Sized>(
        disk: &D,
        file: File,
        geometry: RingGeometry,
    ) -> Result<RingScan, RingError> {
        match probe_superblock(disk, file, geometry)? {
            Some(superblock) => recover(disk, file, &superblock),
            None => Ok(RingScan {
                tail_pos: 0,
                head_pos: 0,
                frames: Vec::new(),
                spans: VecDeque::new(),
            }),
        }
    }

    #[must_use]
    pub const fn geometry(&self) -> RingGeometry {
        self.geometry
    }

    /// The next append position.
    #[must_use]
    pub fn head_pos(&self) -> u64 {
        self.spans.back().map_or(self.tail_pos, |s| s.end)
    }

    /// The oldest position not reclaimed.
    #[must_use]
    pub const fn tail_pos(&self) -> u64 {
        self.tail_pos
    }

    /// The chain hash the next frame carries.
    fn head_prev_hash(&self) -> u64 {
        self.spans.back().map_or(self.tail_prev_hash, |s| s.hash)
    }

    /// The generation the next append writes in (before any wrap it needs).
    pub fn generation(&self) -> Result<u64, RingError> {
        Ok(self.geometry.locate(self.head_pos())?.1)
    }

    /// Bytes an append may use without overwriting a live frame.
    pub fn free_bytes(&self) -> Result<u64, RingError> {
        let used = self
            .head_pos()
            .checked_sub(self.tail_pos)
            .ok_or(RingError::Overflow)?;
        self.geometry
            .capacity
            .checked_sub(used)
            .ok_or(RingError::Overflow)
    }

    /// Retained heap bytes of the live span index and write scratch buffer.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.spans
            .capacity()
            .saturating_mul(std::mem::size_of::<Span>())
            .saturating_add(self.scratch.capacity())
    }

    /// Appends one frame of records `min_ts..=max_ts` and makes it durable before returning.
    /// Refuses with [`RingError::RingFull`], writing nothing, when the frame (and the wrap
    /// sentinel it needs) would overwrite any frame a checkpoint has not covered. With nothing
    /// live and too little of the lap left, it moves the tail to the next lap's start instead of
    /// padding to it, so an empty ring always takes any frame that fits its capacity.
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
        let payload_len = u32::try_from(payload.len()).map_err(|_| RingError::Overflow)?;
        let frame_len = geometry.frame_len(payload.len())?;
        if frame_len > geometry.capacity {
            return Err(RingError::FrameTooLarge {
                frame_bytes: frame_len,
                capacity_bytes: geometry.capacity,
            });
        }
        let frame_len_u32 = u32::try_from(frame_len).map_err(|_| RingError::Overflow)?;
        let frame_usize = usize::try_from(frame_len).map_err(|_| RingError::Overflow)?;
        let sentinel_len = u32::try_from(geometry.align).map_err(|_| RingError::Overflow)?;
        let sentinel_usize = usize::try_from(geometry.align).map_err(|_| RingError::Overflow)?;

        let mut head = self.head_pos();
        let room_in_lap = geometry.room_in_lap(head)?;
        let needs_wrap = frame_len > room_in_lap;
        let restart_lap = needs_wrap && self.spans.is_empty();
        let wrap_pad = if needs_wrap && !restart_lap {
            room_in_lap
        } else {
            0
        };
        let needed = wrap_pad.checked_add(frame_len).ok_or(RingError::Overflow)?;
        if !restart_lap {
            let free = self.free_bytes()?;
            if needed > free {
                return Err(RingError::RingFull {
                    oldest_uncheckpointed_ts: self.oldest_live_ts(),
                    needed_bytes: needed,
                    free_bytes: free,
                });
            }
        }
        let first = if restart_lap {
            head.checked_add(room_in_lap).ok_or(RingError::Overflow)?
        } else {
            head
        };
        first.checked_add(needed).ok_or(RingError::Overflow)?;
        self.scratch.clear();
        self.scratch
            .try_reserve(frame_usize.max(sentinel_usize))
            .map_err(out_of_memory)?;
        self.spans.try_reserve(2).map_err(out_of_memory)?;

        if restart_lap {
            self.store_tail(disk, first, self.tail_prev_hash)?;
            head = first;
        }
        if wrap_pad > 0 {
            let lap_end = head.checked_add(wrap_pad).ok_or(RingError::Overflow)?;
            let (_, generation) = geometry.locate(head)?;
            let prev_hash = self.head_prev_hash();
            let hash = encode_frame(
                &mut self.scratch,
                self.ring_salt,
                FrameFields {
                    flags: FLAG_WRAP,
                    generation,
                    min_ts: 0,
                    max_ts: 0,
                    payload_len: 0,
                    frame_len: sentinel_len,
                    prev_hash,
                },
                &[],
            )?;
            self.write_durably(disk, head, sentinel_usize)?;
            self.spans.push_back(Span {
                start: head,
                end: lap_end,
                content: SpanContent::Wrap,
                hash,
            });
            head = lap_end;
        }
        let pos = head;
        let (_, generation) = geometry.locate(pos)?;
        let prev_hash = self.head_prev_hash();
        let hash = encode_frame(
            &mut self.scratch,
            self.ring_salt,
            FrameFields {
                flags: 0,
                generation,
                min_ts,
                max_ts,
                payload_len,
                frame_len: frame_len_u32,
                prev_hash,
            },
            payload,
        )?;
        self.write_durably(disk, pos, frame_usize)?;
        let end = pos.checked_add(frame_len).ok_or(RingError::Overflow)?;
        self.spans.push_back(Span {
            start: pos,
            end,
            content: SpanContent::Frame { max_ts },
            hash,
        });
        contract(&mut self.scratch, frame_usize);
        Ok(Appended {
            pos,
            generation,
            file_offset: geometry.file_offset(pos)?,
            frame_len,
            wrapped: restart_lap || wrap_pad > 0,
        })
    }

    /// Frees, oldest first, every frame whose `max_ts` is at most `checkpoint_durable_ts` (and
    /// every wrap sentinel that becomes oldest), stopping at the first frame the checkpoint does
    /// not cover. A ring left with nothing live moves its tail to the next lap's start, so the
    /// next frame never needs a wrap. The new tail is made durable in the superblock before any
    /// freed byte can be overwritten. Returns the bytes freed: how much
    /// [`RedoRing::free_bytes`] grows, never the rest of the lap an emptied ring's tail skips.
    pub fn reclaim_through<D: Disk + ?Sized>(
        &mut self,
        disk: &D,
        checkpoint_durable_ts: u64,
    ) -> Result<u64, RingError> {
        if self.health == Health::Failed {
            return Err(RingError::Failed);
        }
        let mut freed_spans = 0usize;
        let mut new_tail = self.tail_pos;
        let mut new_prev_hash = self.tail_prev_hash;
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
            new_prev_hash = span.hash;
        }
        if freed_spans == 0 {
            return Ok(0);
        }
        let freed = new_tail
            .checked_sub(self.tail_pos)
            .ok_or(RingError::Overflow)?;
        if freed_spans == self.spans.len() {
            let room = self.geometry.room_in_lap(new_tail)?;
            if room < self.geometry.capacity {
                new_tail = new_tail.checked_add(room).ok_or(RingError::Overflow)?;
            }
        }
        self.store_tail(disk, new_tail, new_prev_hash)?;
        self.spans.drain(..freed_spans).for_each(drop);
        contract_spans(&mut self.spans);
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

    /// Makes `tail_pos` the durable tail in the next superblock slot.
    fn store_tail<D: Disk + ?Sized>(
        &mut self,
        disk: &D,
        tail_pos: u64,
        tail_prev_hash: u64,
    ) -> Result<(), RingError> {
        let seq = self.super_seq.checked_add(1).ok_or(RingError::Overflow)?;
        let superblock = Superblock {
            seq,
            tail_pos,
            tail_prev_hash,
            geometry: self.geometry,
            ring_salt: self.ring_salt,
        };
        let at = encode_superblock(&mut self.scratch, &superblock)?;
        let result = disk.write_sync_in_place(self.file, at, &self.scratch);
        self.settle(result)?;
        self.super_seq = seq;
        self.tail_pos = tail_pos;
        self.tail_prev_hash = tail_prev_hash;
        Ok(())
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

/// Halves `scratch`'s capacity once a write used under a quarter of it: table contraction
/// (Cormen et al., *Introduction to Algorithms*, 3rd ed., §17.4.2), amortized O(1) per write, so
/// one burst frame does not hold its buffer for the ring's life.
fn contract(scratch: &mut Vec<u8>, used: usize) {
    let capacity = scratch.capacity();
    if capacity
        .checked_div(4)
        .is_some_and(|quarter| used < quarter)
    {
        scratch.shrink_to(capacity.checked_div(2).unwrap_or(capacity));
    }
}

/// Contracts `spans` once live entries fill at most a quarter of its capacity: table
/// contraction (Cormen et al., *Introduction to Algorithms*, 3rd ed., §17.4.2), amortized O(1),
/// releasing heap capacity back to the allocator after a burst.
fn contract_spans(spans: &mut VecDeque<Span>) {
    let capacity = spans.capacity();
    if capacity > 0
        && spans
            .len()
            .checked_mul(4)
            .is_some_and(|quarter| quarter <= capacity)
    {
        spans.shrink_to(spans.len().saturating_mul(2));
    }
}

/// The newest intact superblock, `None` when both slots and the ring's first frame are blank (a
/// ring never created), or why the file cannot hold this ring: another geometry or format
/// version, no intact slot, or a file shorter than the ring. Reads only.
fn probe_superblock<D: Disk + ?Sized>(
    disk: &D,
    file: File,
    geometry: RingGeometry,
) -> Result<Option<Superblock>, RingError> {
    let mut newest: Option<Superblock> = None;
    let mut other_version = None;
    let mut torn = false;
    for at in [0, geometry.align] {
        let mut raw = [0u8; SUPER_BYTES];
        disk.read_at(file, at, &mut raw)?;
        match parse_superblock(&raw)? {
            Slot::Blank => {}
            Slot::Torn => torn = true,
            Slot::OtherVersion(found) => other_version = Some(found),
            Slot::Intact(found) => {
                if found.geometry != geometry {
                    return Err(RingError::GeometryMismatch {
                        expected: geometry,
                        found: found.geometry,
                    });
                }
                if newest.is_none_or(|n| found.seq > n.seq) {
                    newest = Some(found);
                }
            }
        }
    }
    if let Some(found) = other_version {
        return Err(RingError::UnsupportedVersion { found });
    }
    if newest.is_some() {
        if disk.len(file)? < geometry.file_len()? {
            return Err(RingError::Corrupt);
        }
        return Ok(newest);
    }
    if torn {
        return Err(RingError::Corrupt);
    }
    let mut first = [0u8; FRAME_HEADER_BYTES];
    disk.read_at(file, geometry.ring_start()?, &mut first)?;
    if first.iter().any(|b| *b != 0) {
        return Err(RingError::Corrupt);
    }
    Ok(None)
}

/// Classifies one slot's bytes; bytes past the file's end read as zero.
fn parse_superblock(raw: &[u8; SUPER_BYTES]) -> Result<Slot, RingError> {
    if raw.iter().all(|b| *b == 0) {
        return Ok(Slot::Blank);
    }
    let version = read_u16(raw, 4)?;
    // No format is version 0: zeros there are a torn write, not another writer's format.
    if raw.get(..4) != Some(&SUPER_MAGIC[..]) || version == 0 {
        return Ok(Slot::Torn);
    }
    if version != FORMAT_VERSION {
        return Ok(Slot::OtherVersion(version));
    }
    let hashed = raw.get(..SUPER_HASHED_BYTES).ok_or(RingError::Overflow)?;
    if XxHash3_64::oneshot(hashed) != read_u64(raw, SUPER_HASHED_BYTES)? || read_u16(raw, 6)? != 0 {
        return Ok(Slot::Torn);
    }
    let tail_pos = read_u64(raw, 16)?;
    let Some(geometry) = RingGeometry::parsed(read_u64(raw, 40)?, read_u64(raw, 32)?) else {
        return Ok(Slot::Torn);
    };
    if !tail_pos
        .checked_rem(geometry.align)
        .is_some_and(|rem| rem == 0)
    {
        return Ok(Slot::Torn);
    }
    Ok(Slot::Intact(Superblock {
        seq: read_u64(raw, 8)?,
        tail_pos,
        tail_prev_hash: read_u64(raw, 24)?,
        geometry,
        ring_salt: read_u64(raw, 48)?,
    }))
}

/// Fills `out` with `superblock`'s slot and returns the slot's file offset.
fn encode_superblock(out: &mut Vec<u8>, superblock: &Superblock) -> Result<u64, RingError> {
    let align = usize::try_from(superblock.geometry.align).map_err(|_| RingError::Overflow)?;
    out.clear();
    out.try_reserve(align).map_err(out_of_memory)?;
    out.resize(align, 0);
    let head = out.get_mut(..SUPER_BYTES).ok_or(RingError::Overflow)?;
    put(head, 0, &SUPER_MAGIC)?;
    put(head, 4, &FORMAT_VERSION.to_le_bytes())?;
    put(head, 8, &superblock.seq.to_le_bytes())?;
    put(head, 16, &superblock.tail_pos.to_le_bytes())?;
    put(head, 24, &superblock.tail_prev_hash.to_le_bytes())?;
    put(head, 32, &superblock.geometry.capacity.to_le_bytes())?;
    put(head, 40, &superblock.geometry.align.to_le_bytes())?;
    put(head, 48, &superblock.ring_salt.to_le_bytes())?;
    let hash = XxHash3_64::oneshot(head.get(..SUPER_HASHED_BYTES).ok_or(RingError::Overflow)?);
    put(head, SUPER_HASHED_BYTES, &hash.to_le_bytes())?;
    superblock
        .seq
        .checked_rem(SUPER_SLOTS)
        .and_then(|slot| slot.checked_mul(superblock.geometry.align))
        .ok_or(RingError::Overflow)
}

/// Every intact, chained frame from `superblock`'s tail on, and the spans they fill.
fn recover<D: Disk + ?Sized>(
    disk: &D,
    file: File,
    superblock: &Superblock,
) -> Result<RingScan, RingError> {
    let geometry = superblock.geometry;
    let mut frames = Vec::new();
    let mut spans = VecDeque::new();
    let end = superblock
        .tail_pos
        .checked_add(geometry.capacity)
        .ok_or(RingError::Overflow)?;
    let mut pos = superblock.tail_pos;
    let mut prev_hash = superblock.tail_prev_hash;
    let mut buf = Vec::new();
    while pos < end {
        let Some(frame) = read_frame(
            disk,
            file,
            geometry,
            superblock.ring_salt,
            pos,
            prev_hash,
            &mut buf,
        )?
        else {
            break;
        };
        let (span_end, content) = match frame.kind {
            FrameKind::Wrap => (
                pos.checked_add(geometry.room_in_lap(pos)?)
                    .ok_or(RingError::Overflow)?,
                SpanContent::Wrap,
            ),
            FrameKind::Records { max_ts, .. } => (
                pos.checked_add(frame.frame_len)
                    .ok_or(RingError::Overflow)?,
                SpanContent::Frame { max_ts },
            ),
        };
        if span_end > end {
            break;
        }
        spans.try_reserve(1).map_err(out_of_memory)?;
        if let FrameKind::Records { min_ts, max_ts } = frame.kind {
            let payload = buf
                .get(FRAME_HEADER_BYTES..)
                .and_then(|rest| rest.get(..frame.payload_len))
                .ok_or(RingError::Overflow)?;
            let mut owned = Vec::new();
            owned
                .try_reserve_exact(payload.len())
                .map_err(out_of_memory)?;
            owned.extend_from_slice(payload);
            frames.try_reserve(1).map_err(out_of_memory)?;
            frames.push(RecoveredFrame {
                pos,
                generation: frame.generation,
                min_ts,
                max_ts,
                payload: owned,
            });
        }
        spans.push_back(Span {
            start: pos,
            end: span_end,
            content,
            hash: frame.hash,
        });
        prev_hash = frame.hash;
        pos = span_end;
    }
    Ok(RingScan {
        tail_pos: superblock.tail_pos,
        head_pos: pos,
        frames,
        spans,
    })
}

#[derive(Clone, Copy)]
struct FrameFields {
    flags: u16,
    generation: u64,
    min_ts: u64,
    max_ts: u64,
    payload_len: u32,
    frame_len: u32,
    prev_hash: u64,
}

/// Fills `out` with one frame of `fields.frame_len` bytes; returns its chain hash.
fn encode_frame(
    out: &mut Vec<u8>,
    salt: u64,
    fields: FrameFields,
    payload: &[u8],
) -> Result<u64, RingError> {
    let frame_len = usize::try_from(fields.frame_len).map_err(|_| RingError::Overflow)?;
    out.clear();
    out.try_reserve(frame_len).map_err(out_of_memory)?;
    out.resize(frame_len, 0);
    let mut header = [0u8; FRAME_HEADER_BYTES];
    put(&mut header, 0, &FRAME_MAGIC)?;
    put(&mut header, 4, &FORMAT_VERSION.to_le_bytes())?;
    put(&mut header, 6, &fields.flags.to_le_bytes())?;
    put(&mut header, 8, &fields.generation.to_le_bytes())?;
    put(&mut header, 16, &fields.min_ts.to_le_bytes())?;
    put(&mut header, 24, &fields.max_ts.to_le_bytes())?;
    put(&mut header, 32, &fields.payload_len.to_le_bytes())?;
    put(&mut header, 36, &fields.frame_len.to_le_bytes())?;
    put(&mut header, 40, &fields.prev_hash.to_le_bytes())?;
    put(
        &mut header,
        48,
        &XxHash3_64::oneshot_with_seed(salt, payload).to_le_bytes(),
    )?;
    put(&mut header, NONCE_AT, &rand::random::<u64>().to_le_bytes())?;
    let header_hash = XxHash3_64::oneshot_with_seed(
        salt,
        header
            .get(..HEADER_HASHED_BYTES)
            .ok_or(RingError::Overflow)?,
    );
    put(&mut header, HEADER_HASHED_BYTES, &header_hash.to_le_bytes())?;
    put(out, 0, &header)?;
    put(out, FRAME_HEADER_BYTES, payload)?;
    let trailer_at = frame_len
        .checked_sub(FRAME_TRAILER_BYTES)
        .ok_or(RingError::Overflow)?;
    put(out, trailer_at, &fields.generation.to_le_bytes())?;
    let hash = chain_hash(salt, header_hash, fields.generation)?;
    let hash_at = trailer_at.checked_add(8).ok_or(RingError::Overflow)?;
    put(out, hash_at, &hash.to_le_bytes())?;
    Ok(hash)
}

/// A frame's chain hash: its header hash and its generation, seeded with the ring's salt.
fn chain_hash(salt: u64, header_hash: u64, generation: u64) -> Result<u64, RingError> {
    let mut both = [0u8; 16];
    put(&mut both, 0, &header_hash.to_le_bytes())?;
    put(&mut both, 8, &generation.to_le_bytes())?;
    Ok(XxHash3_64::oneshot_with_seed(salt, &both))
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
    hash: u64,
}

/// Reads and checks the frame at `pos` into `buf`: `None` when it is torn, corrupt, of another
/// generation, not chained to `prev_hash`, or not a frame at all.
fn read_frame<D: Disk + ?Sized>(
    disk: &D,
    file: File,
    geometry: RingGeometry,
    salt: u64,
    pos: u64,
    prev_hash: u64,
    buf: &mut Vec<u8>,
) -> Result<Option<ReadFrame>, RingError> {
    let (offset, generation) = geometry.locate(pos)?;
    let at = geometry.file_offset(pos)?;
    let mut header = [0u8; FRAME_HEADER_BYTES];
    if disk.read_at(file, at, &mut header)? < FRAME_HEADER_BYTES {
        return Ok(None);
    }
    let Some(parsed) = parse_header(
        &header,
        geometry,
        HeaderExpect {
            salt,
            offset,
            generation,
            prev_hash,
        },
    )?
    else {
        return Ok(None);
    };
    let frame_usize = usize::try_from(parsed.frame_len).map_err(|_| RingError::Overflow)?;
    buf.clear();
    buf.try_reserve(frame_usize).map_err(out_of_memory)?;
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
    if XxHash3_64::oneshot_with_seed(salt, payload) != parsed.payload_hash {
        return Ok(None);
    }
    let trailer_at = frame_usize
        .checked_sub(FRAME_TRAILER_BYTES)
        .ok_or(RingError::Overflow)?;
    let trailer_gen = read_u64(buf, trailer_at)?;
    let hash_at = trailer_at.checked_add(8).ok_or(RingError::Overflow)?;
    let stored_hash = read_u64(buf, hash_at)?;
    if trailer_gen != generation || stored_hash != chain_hash(salt, parsed.header_hash, generation)?
    {
        return Ok(None);
    }
    Ok(Some(ReadFrame {
        kind: parsed.kind,
        generation,
        payload_len: parsed.payload_len,
        frame_len: parsed.frame_len,
        hash: stored_hash,
    }))
}

/// What the frame at a position must carry.
#[derive(Clone, Copy)]
struct HeaderExpect {
    salt: u64,
    offset: u64,
    generation: u64,
    prev_hash: u64,
}

struct ParsedHeader {
    kind: FrameKind,
    payload_len: usize,
    frame_len: u64,
    payload_hash: u64,
    header_hash: u64,
}

fn parse_header(
    header: &[u8; FRAME_HEADER_BYTES],
    geometry: RingGeometry,
    expect: HeaderExpect,
) -> Result<Option<ParsedHeader>, RingError> {
    if header.get(..4) != Some(&FRAME_MAGIC[..]) || read_u16(header, 4)? != FORMAT_VERSION {
        return Ok(None);
    }
    let header_hash = read_u64(header, HEADER_HASHED_BYTES)?;
    let hashed = header
        .get(..HEADER_HASHED_BYTES)
        .ok_or(RingError::Overflow)?;
    if XxHash3_64::oneshot_with_seed(expect.salt, hashed) != header_hash {
        return Ok(None);
    }
    let flags = read_u16(header, 6)?;
    let stored_generation = read_u64(header, 8)?;
    let min_ts = read_u64(header, 16)?;
    let max_ts = read_u64(header, 24)?;
    let payload_len = usize::try_from(read_u32(header, 32)?).map_err(|_| RingError::Overflow)?;
    let frame_len = u64::from(read_u32(header, 36)?);
    let prev_hash = read_u64(header, 40)?;
    let payload_hash = read_u64(header, 48)?;
    if stored_generation != expect.generation || min_ts > max_ts || prev_hash != expect.prev_hash {
        return Ok(None);
    }
    if frame_len != geometry.frame_len(payload_len)? {
        return Ok(None);
    }
    let fits = expect
        .offset
        .checked_add(frame_len)
        .is_some_and(|end| end <= geometry.capacity);
    if !fits {
        return Ok(None);
    }
    let kind = match flags {
        0 => FrameKind::Records { min_ts, max_ts },
        FLAG_WRAP if expect.offset != 0 && payload_len == 0 && min_ts == 0 && max_ts == 0 => {
            FrameKind::Wrap
        }
        _ => return Ok(None),
    };
    Ok(Some(ParsedHeader {
        kind,
        payload_len,
        frame_len,
        payload_hash,
        header_hash,
    }))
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
    /// for company never pays. Never above the mean measured flush.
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

    /// The fitted fixed cost and per-byte cost, once the sizes seen vary by more than the
    /// recurrence's own rounding. Whole-byte sizes that varied leave a variance of at least one
    /// square byte between two of them; below that, or below `(mean · ε · window)²` — the
    /// rounding `window` updates of relative error `ε` can leave in a mean of that size (Higham,
    /// *Accuracy and Stability of Numerical Algorithms*, 2nd ed., §3.1, `γₙ ≈ n·u`) — the
    /// variance is noise and the slope it gives means nothing.
    #[must_use]
    pub fn model(&self) -> Option<(f64, f64)> {
        let noise = self.mean_bytes * f64::EPSILON * u64_to_f64(self.window);
        if !self.var_bytes.is_finite() || self.var_bytes < 1.0 || self.var_bytes <= noise * noise {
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

    /// The cohort the fit calls for; `None` until [`Self::model`] has one. The fit is the least
    /// squares one constrained to non-negative costs: a device with no measurable per-byte cost
    /// is all fixed cost (the mean flush), so it takes the largest cohort and waits at most a
    /// mean flush; one with no fixed cost takes the smallest and never waits.
    #[must_use]
    pub fn target(&self) -> Option<CohortTarget> {
        let (fixed, per_byte) = self.model()?;
        Some(if per_byte <= 0.0 {
            CohortTarget {
                target_bytes: self.max_bytes,
                max_wait_ns: f64_to_u64(self.mean_ns),
            }
        } else if fixed <= 0.0 {
            CohortTarget {
                target_bytes: self.min_bytes,
                max_wait_ns: 0,
            }
        } else {
            CohortTarget {
                target_bytes: f64_to_u64(fixed / per_byte).clamp(self.min_bytes, self.max_bytes),
                max_wait_ns: f64_to_u64(fixed),
            }
        })
    }
}

/// `u64` to `f64` through its two halves, each exact in an `f64`.
fn u64_to_f64(v: u64) -> f64 {
    let hi = u32::try_from(v.checked_shr(32).unwrap_or(0)).unwrap_or(u32::MAX);
    let lo = u32::try_from(v & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    f64::from(hi) * 4_294_967_296.0 + f64::from(lo)
}

/// An `f64` to `u64`, truncated toward zero and saturating: `+∞` and anything at or past `2⁶⁴`
/// is `u64::MAX`; NaN, `-∞` and anything below one is `0`. Decodes IEEE 754 binary64 directly:
/// 52 fraction bits, an 11-bit exponent biased by 1023.
fn f64_to_u64(v: f64) -> u64 {
    if v.is_infinite() && v.is_sign_positive() {
        return u64::MAX;
    }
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
