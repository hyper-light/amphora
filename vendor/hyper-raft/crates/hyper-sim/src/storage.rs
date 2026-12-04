//! The block device (bytes), `docs/sim.md` §3.5, step S-3: a file with power-loss semantics, the
//! faults the literature finds in real stacks, and the crash states a run is judged after.
//!
//! The model is hyper-block's `SimFile` moved here, the same rule for every byte. A write lands in a
//! volatile cache and is durable only after a successful flush; at a crash each sector written since
//! the last flush independently survives or not, so a multi-sector write can tear and later writes
//! can persist without earlier ones (Pillai et al., OSDI 2014, §2.2). A failed flush leaves each of
//! those sectors durable or not while the cache still returns the new bytes, as Linux does after
//! marking the pages clean (Rebello et al., ATC 2020, §3.3). Reads can fail or return flipped bits,
//! writes can fail or meet a full device, the single-block faults of Ganesan et al. (FAST 2017,
//! Table 1). New here, from the same table: a **lost write**, acknowledged and never written to the
//! medium; a **misdirected write**, written to another offset, leaving its target stale and the other
//! corrupt; and a block **read as zeros or junk**.
//!
//! The crash draws come from one SplitMix64 of the device's seed, in the order hyper-block's
//! `SimFile` made them, so a run's bytes are its seed's (hyper-log's equivalence hashes, `docs/sim.md`
//! §9's S-3 gate); junk comes from its own stream of the seed, so a test that reads junk changes no
//! crash.
//!
//! **Crash states** (§3.5): [`Crash`] is the random state (each unflushed sector kept or lost) and its
//! two extremes; a crash after every persistence point (CrashMonkey's B3, Mohan et al., OSDI 2018,
//! §4) is a harness crashing with [`Crash::LoseAll`] at each flush; and the states within a
//! persistence point (ALICE, Pillai et al. §3.3), each prefix of the writes since the last flush and
//! each with one of them omitted, are [`Device::states_since_flush`], over the writes a device records
//! when asked to ([`Device::record`]), up to the bytes it is given.
//!
//! **The typed write queue** ([`Writes`]) is the other device of §3.5: writes the harness defines,
//! made durable in order as the world completes them.

mod writes;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::rng::{Seeded, stream_seed};

pub use writes::{WriteStats, Writes};

/// A fault the next matching operation suffers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// Reads overlapping `[offset, offset + len)` fail with EIO.
    ReadError {
        /// Where the failing range begins.
        offset: u64,
        /// Its length.
        len: u64,
    },
    /// Reads of the byte at `offset` return it with bit `bit` inverted; the stored byte is intact, as
    /// with a transient transfer error, unless `stored` is set.
    BitFlip {
        /// The byte's offset.
        offset: u64,
        /// The bit flipped, 0 to 7.
        bit: u8,
        /// The flip is on the medium, healed only by a write over it.
        stored: bool,
    },
    /// The next write fails with EIO before changing anything.
    WriteError,
    /// The next barrier fails with EIO without ordering prior writes.
    BarrierError,
    /// The next flush fails with EIO; each unflushed sector is left durable or not.
    SyncError,
    /// Writes that would grow the device past `len` fail with ENOSPC.
    Capacity {
        /// The device's capacity.
        len: u64,
    },
    /// Power is cut after `ops` more writes and flushes: that operation and every one after it
    /// fails, until the test crashes the device and clears its faults.
    PowerCut {
        /// Writes and flushes that still succeed.
        ops: u64,
    },
    /// The next write is acknowledged and never reaches the medium: reads return it from the cache
    /// until a crash, and no flush makes it durable (a lost write, Ganesan et al. Table 1).
    LostWrite,
    /// The next write lands at `to` instead of its own offset: its target keeps what it held, and
    /// `to` holds what the write carried (a misdirected write, Ganesan et al. Table 1; TigerBeetle's
    /// `storage.zig` misdirects within a zone).
    Misdirected {
        /// Where the write lands, aligned as the write was.
        to: u64,
    },
    /// Reads of `[offset, offset + len)` return zeros there (a block read as zeros, Ganesan et al.
    /// §3.1); the stored bytes are intact.
    ReadZeros {
        /// Where the range begins.
        offset: u64,
        /// Its length.
        len: u64,
    },
    /// Reads of `[offset, offset + len)` return bytes drawn afresh at each read (junk, Ganesan et al.
    /// §3.1); the stored bytes are intact.
    ReadJunk {
        /// Where the range begins.
        offset: u64,
        /// Its length.
        len: u64,
    },
}

/// What a crash does with sectors written since the last successful flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// Each sector in the first incomplete barrier epoch independently survives with probability
    /// one half; sectors after an incomplete epoch are lost.
    Random,
    /// None survives (every unflushed epoch, before and after any barrier, is lost).
    LoseAll,
    /// Every one survives, applied in barrier epoch order.
    KeepAll,
    /// Prefix-ordered partial crash: the first `complete_epochs` barrier-separated epochs survive
    /// whole, each sector in the next epoch independently survives with probability one half, and
    /// every later epoch is lost.
    Partial {
        /// Barrier-separated epochs that reached the medium completely before power failed.
        complete_epochs: usize,
    },
}

/// The operations a device counted, so a test can assert what an engine did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Reads issued.
    pub reads: u64,
    /// Writes issued.
    pub writes: u64,
    /// Barriers issued ([`Device::barrier`]).
    pub barriers: u64,
    /// Flushes issued.
    pub syncs: u64,
    /// Writes made durable on their own ([`Device::write_durable`]), each also counted a write.
    pub durable_writes: u64,
    /// Crashes the test made.
    pub crashes: u64,
}

/// What the device refuses, typed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// The operation failed as an EIO does: an injected fault or a cut power.
    Io {
        /// The operation: `"read"`, `"write"`, `"barrier_data"` or `"sync_data"`.
        op: &'static str,
    },
    /// The write would grow the device past its capacity (ENOSPC).
    NoSpace,
    /// The read reaches past the device's end.
    ShortRead {
        /// Where the read began.
        offset: u64,
        /// The bytes past the end.
        missing: usize,
    },
    /// A transfer past [`MAX_LEN`], or an offset past what this host addresses.
    TooLarge,
    /// A sector of no bytes.
    Sector,
    /// A device recording its writes since the last flush holds `bound` bytes of them already.
    RecordFull {
        /// The bytes the device was given to record.
        bound: usize,
    },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { op } => write!(f, "{op} failed"),
            Self::NoSpace => f.write_str("no space left on the device"),
            Self::ShortRead { offset, missing } => {
                write!(f, "a read at {offset} reaches {missing} bytes past the end")
            }
            Self::TooLarge => f.write_str("a transfer past the largest simulated device"),
            Self::Sector => f.write_str("a sector of no bytes"),
            Self::RecordFull { bound } => {
                write!(
                    f,
                    "the writes since the last flush fill the {bound} bytes recorded"
                )
            }
        }
    }
}

impl std::error::Error for StorageError {}

/// The largest simulated device: tests hold two copies of it in memory.
pub const MAX_LEN: u64 = 1 << 30;

/// A write the device takes: where it lands, the misdirection it fires, and the bytes recorded with
/// it.
#[derive(Debug, Clone, Copy)]
struct Admitted {
    at: u64,
    end: u64,
    misdirected: Option<usize>,
    recorded: Option<usize>,
}

/// One non-empty byte span remaining from a volatile write after durable excisions.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Span {
    offset: u64,
    bytes: Vec<u8>,
}

impl Span {
    fn end(&self) -> u64 {
        let len = u64::try_from(self.bytes.len()).unwrap_or(u64::MAX);
        self.offset.saturating_add(len)
    }

    fn overlaps(&self, start: u64, end: u64) -> bool {
        start < end && self.offset < end && start < self.end()
    }

    /// Appends the sub-ranges of `self` outside `[start, end)` to `out`.
    fn excise(self, start: u64, end: u64, out: &mut Vec<Self>) {
        if !self.overlaps(start, end) {
            out.push(self);
            return;
        }
        let span_end = self.end();
        if self.offset < start
            && let Some(prefix) = usize::try_from(start.saturating_sub(self.offset))
                .ok()
                .and_then(|n| self.bytes.get(..n))
                .filter(|s| !s.is_empty())
        {
            out.push(Self {
                offset: self.offset,
                bytes: prefix.to_vec(),
            });
        }
        if span_end > end
            && let Some(suffix) = usize::try_from(end.saturating_sub(self.offset))
                .ok()
                .and_then(|from| self.bytes.get(from..))
                .filter(|s| !s.is_empty())
        {
            out.push(Self {
                offset: end,
                bytes: suffix.to_vec(),
            });
        }
    }

    /// Applies this span onto `image`, growing it with zeros as needed.
    fn apply(&self, image: &mut Vec<u8>) -> Option<()> {
        let start = usize::try_from(self.offset).ok()?;
        let stop = start.checked_add(self.bytes.len())?;
        if image.len() < stop {
            image.resize(stop, 0);
        }
        if let Some(dst) = image.get_mut(start..stop) {
            dst.copy_from_slice(&self.bytes);
        }
        Some(())
    }
}

/// A write since the last flush, as a crash within a persistence point replays it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Pending {
    spans: Vec<Span>,
    epoch: u64,
}

impl Pending {
    /// One recorded write before any durable excision trims or splits its spans.
    fn single(offset: u64, bytes: Vec<u8>, epoch: u64) -> Self {
        Self {
            spans: vec![Span { offset, bytes }],
            epoch,
        }
    }

    /// Excises `[start, end)` from every span of this write; returns whether any bytes remain.
    fn excise(&mut self, start: u64, end: u64) -> bool {
        if !self.spans.iter().any(|span| span.overlaps(start, end)) {
            return !self.spans.is_empty();
        }
        let mut remaining = Vec::with_capacity(self.spans.len());
        for span in std::mem::take(&mut self.spans) {
            span.excise(start, end, &mut remaining);
        }
        self.spans = remaining;
        !self.spans.is_empty()
    }

    /// Total non-persisted byte length remaining across this write's spans.
    fn byte_len(&self) -> usize {
        self.spans
            .iter()
            .fold(0usize, |sum, span| sum.saturating_add(span.bytes.len()))
    }

    /// Replays every remaining span of this write onto `image`.
    fn apply(&self, image: &mut Vec<u8>) -> Option<()> {
        for span in &self.spans {
            span.apply(image)?;
        }
        Some(())
    }
}

/// A simulated block device: its images, faults, generators and counts.
#[derive(Debug, Clone)]
pub struct Device {
    /// What reads return: the durable image plus writes not yet flushed.
    visible: Vec<u8>,
    /// What survives a crash.
    durable: Vec<u8>,
    /// Dirty epochs sealed by [`Device::barrier`], in barrier order, each holding its sectors'
    /// bytes as of that barrier.
    sealed: Vec<BTreeMap<u64, Vec<u8>>>,
    /// Sectors written since the last barrier or flush.
    dirty: BTreeSet<u64>,
    /// Sectors a lost write holds in the cache alone: never flushed, gone at a crash.
    lost: BTreeSet<u64>,
    faults: Vec<Fault>,
    /// The crash draws, SplitMix64 of the seed itself.
    crashes: Seeded,
    /// The junk reads return, a stream of its own.
    junk: Seeded,
    stats: Stats,
    sector: u64,
    /// The writes since the last flush, kept while the device records them, and the bytes it may.
    since_flush: Vec<Pending>,
    recorded: usize,
    record_bytes: usize,
    /// Monotonic barrier epoch counter within the current persistence point for `since_flush`.
    recorded_epoch: u64,
}

impl Device {
    /// An empty device whose writes tear at `sector` bytes, drawing every crash from `seed`.
    pub fn new(sector: u64, seed: u64) -> Result<Self, StorageError> {
        if sector == 0 {
            return Err(StorageError::Sector);
        }
        Ok(Self {
            visible: Vec::new(),
            durable: Vec::new(),
            sealed: Vec::new(),
            dirty: BTreeSet::new(),
            lost: BTreeSet::new(),
            faults: Vec::new(),
            crashes: Seeded::new(seed),
            junk: Seeded::new(stream_seed(seed, "storage.junk", &[])),
            stats: Stats::default(),
            sector,
            since_flush: Vec::new(),
            recorded: 0,
            record_bytes: 0,
            recorded_epoch: 0,
        })
    }

    /// Records each write since the last flush, up to `bytes` of them, so that the states within a
    /// persistence point can be made ([`Self::states_since_flush`]); a write past them is refused
    /// ([`StorageError::RecordFull`]). Zero records nothing, the default.
    pub fn record(&mut self, bytes: usize) {
        self.record_bytes = bytes;
        if bytes == 0 {
            self.since_flush.clear();
            self.recorded = 0;
            self.recorded_epoch = 0;
        }
    }

    /// Arms a fault. Read faults persist until cleared; the others fire once.
    pub fn inject(&mut self, fault: Fault) {
        self.faults.push(fault);
    }

    /// Disarms every fault.
    pub fn clear_faults(&mut self) {
        self.faults.clear();
    }

    /// Loses power: unflushed sectors survive per `crash`, a lost write's never, and what reads
    /// return becomes what survived.
    pub fn crash(&mut self, crash: Crash) {
        let sealed = std::mem::take(&mut self.sealed);
        let dirty = std::mem::take(&mut self.dirty);
        match crash {
            Crash::LoseAll => {}
            Crash::KeepAll => self.persist_all_epochs(sealed, dirty),
            Crash::Random => self.persist_random_epochs(sealed, dirty),
            Crash::Partial { complete_epochs } => {
                self.persist_partial_epochs(sealed, dirty, complete_epochs);
            }
        }
        self.lost.clear();
        self.visible = self.durable.clone();
        self.since_flush.clear();
        self.recorded = 0;
        self.recorded_epoch = 0;
        self.stats.crashes = self.stats.crashes.saturating_add(1);
    }

    /// The operations counted so far.
    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// What would survive a crash that kept nothing unflushed.
    pub fn durable_image(&self) -> &[u8] {
        &self.durable
    }

    /// The device's length: the end of the furthest write.
    pub fn len(&self) -> u64 {
        u64::try_from(self.visible.len()).unwrap_or(u64::MAX)
    }

    /// Whether nothing was ever written.
    pub fn is_empty(&self) -> bool {
        self.visible.is_empty()
    }

    /// Fills `buf` from `offset`.
    pub fn read(&mut self, buf: &mut [u8], offset: u64) -> Result<(), StorageError> {
        self.stats.reads = self.stats.reads.saturating_add(1);
        let len = u64::try_from(buf.len()).map_err(|_| StorageError::TooLarge)?;
        let end = offset.checked_add(len).ok_or(StorageError::TooLarge)?;
        let failed = self.faults.iter().any(|f| {
            matches!(f, Fault::ReadError { offset: o, len: l } if overlaps(offset, len, *o, *l))
        });
        if failed {
            return Err(StorageError::Io { op: "read" });
        }
        let (start, stop) = (index(offset)?, index(end)?);
        let Some(src) = self.visible.get(start..stop) else {
            return Err(StorageError::ShortRead {
                offset,
                missing: stop.saturating_sub(self.visible.len().max(start)),
            });
        };
        buf.copy_from_slice(src);
        for fault in &self.faults {
            match fault {
                Fault::BitFlip {
                    offset: at, bit, ..
                } if (offset..end).contains(at) => {
                    let at = usize::try_from(at.saturating_sub(offset)).unwrap_or(usize::MAX);
                    if let Some(byte) = buf.get_mut(at) {
                        *byte ^= 1u8.checked_shl(u32::from(*bit % 8)).unwrap_or(0);
                    }
                }
                Fault::ReadZeros { offset: o, len: l } => {
                    for byte in overlap_mut(buf, offset, *o, *l) {
                        *byte = 0;
                    }
                }
                Fault::ReadJunk { offset: o, len: l } => {
                    for byte in overlap_mut(buf, offset, *o, *l) {
                        *byte = self.junk.next_u64().to_le_bytes()[0];
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Writes `buf` at `offset` into the volatile cache.
    pub fn write(&mut self, buf: &[u8], offset: u64) -> Result<(), StorageError> {
        self.stats.writes = self.stats.writes.saturating_add(1);
        if self.power_cut() {
            return Err(StorageError::Io { op: "write" });
        }
        if let Some(i) = self.faults.iter().position(|f| *f == Fault::WriteError) {
            self.faults.remove(i);
            return Err(StorageError::Io { op: "write" });
        }
        let admitted = self.admit(buf, offset)?;
        // Nothing was taken until here: the write now happens, and fires its faults.
        if let Some(i) = admitted.misdirected {
            self.faults.remove(i);
        }
        let lost = match self.faults.iter().position(|f| *f == Fault::LostWrite) {
            Some(i) => {
                self.faults.remove(i);
                true
            }
            None => false,
        };
        if let Some(recorded) = admitted.recorded {
            self.recorded = recorded;
            if !lost {
                self.since_flush.push(Pending::single(
                    admitted.at,
                    buf.to_vec(),
                    self.recorded_epoch,
                ));
            }
        }
        self.land(buf, admitted.at, admitted.end, lost)
    }

    /// Where a write lands and whether the device takes it: its offset, or a misdirected one's; past
    /// the largest device, the capacity, or what is recorded, refused, typed, with nothing changed.
    fn admit(&self, buf: &[u8], offset: u64) -> Result<Admitted, StorageError> {
        let len = u64::try_from(buf.len()).map_err(|_| StorageError::TooLarge)?;
        let misdirected = self
            .faults
            .iter()
            .position(|f| matches!(f, Fault::Misdirected { .. }));
        let at = misdirected
            .and_then(|i| match self.faults.get(i) {
                Some(Fault::Misdirected { to }) => Some(*to),
                _ => None,
            })
            .unwrap_or(offset);
        let end = at.checked_add(len).ok_or(StorageError::TooLarge)?;
        if end > MAX_LEN {
            return Err(StorageError::TooLarge);
        }
        let capacity = self.faults.iter().find_map(|f| match f {
            Fault::Capacity { len } => Some(*len),
            _ => None,
        });
        if capacity.is_some_and(|cap| end > cap) {
            return Err(StorageError::NoSpace);
        }
        let recorded = if self.record_bytes > 0 && !buf.is_empty() {
            Some(
                self.recorded
                    .checked_add(buf.len())
                    .filter(|r| *r <= self.record_bytes)
                    .ok_or(StorageError::RecordFull {
                        bound: self.record_bytes,
                    })?,
            )
        } else {
            None
        };
        Ok(Admitted {
            at,
            end,
            misdirected,
            recorded,
        })
    }

    /// Puts `buf` in the cache at `[at, end)` and marks its sectors: dirty, or a lost write's, in the
    /// cache alone, which a flush passes by and a crash takes back.
    fn land(&mut self, buf: &[u8], at: u64, end: u64, lost: bool) -> Result<(), StorageError> {
        let (start, stop) = (index(at)?, index(end)?);
        if self.visible.len() < stop {
            self.visible.resize(stop, 0);
        }
        if let Some(dst) = self.visible.get_mut(start..stop) {
            dst.copy_from_slice(buf);
        }
        if !buf.is_empty() {
            let first = at.checked_div(self.sector).unwrap_or(0);
            let last = end.saturating_sub(1).checked_div(self.sector).unwrap_or(0);
            for sector in first..=last {
                let (from, to) = if lost {
                    (&mut self.dirty, &mut self.lost)
                } else {
                    (&mut self.lost, &mut self.dirty)
                };
                from.remove(&sector);
                to.insert(sector);
            }
        }
        // A stored bit flip is re-applied on every read of its byte; a write over it heals it.
        self.faults.retain(|f| {
            !matches!(f, Fault::BitFlip { offset: o, stored: true, .. } if (at..end).contains(o))
        });
        Ok(())
    }

    /// The write, durable on its own as a FUA write is: any barrier-sealed predecessor epochs
    /// reach the medium in order before this write's sectors become durable, while unrelated
    /// writes in the open epoch stay volatile (durable at the next flush or lost at a crash).
    /// One operation, as a power cut counts it.
    pub fn write_durable(&mut self, buf: &[u8], offset: u64) -> Result<(), StorageError> {
        let lost = self.faults.contains(&Fault::LostWrite);
        let to = self.faults.iter().find_map(|f| match f {
            Fault::Misdirected { to } => Some(*to),
            _ => None,
        });
        self.write(buf, offset)?;
        self.stats.durable_writes = self.stats.durable_writes.saturating_add(1);
        if buf.is_empty() || lost {
            return Ok(());
        }
        let sealed = std::mem::take(&mut self.sealed);
        if !sealed.is_empty() {
            self.persist_sealed_epochs(sealed);
            self.drop_recorded_before_epoch(self.recorded_epoch);
        }
        let at = to.unwrap_or(offset);
        let len = u64::try_from(buf.len()).map_err(|_| StorageError::TooLarge)?;
        let end = at.checked_add(len).ok_or(StorageError::TooLarge)?;
        let first = at.checked_div(self.sector).unwrap_or(0);
        let last = end.saturating_sub(1).checked_div(self.sector).unwrap_or(0);
        for sector in first..=last {
            self.dirty.remove(&sector);
            self.persist_sector(sector);
        }
        let persisted_start = first.saturating_mul(self.sector);
        let persisted_end = last.saturating_add(1).saturating_mul(self.sector);
        self.excise_recorded_range(persisted_start, persisted_end);
        Ok(())
    }

    /// Orders every unflushed write before this call ahead of every write after it without making
    /// prior writes durable (`fcntl(F_BARRIERFSYNC)` on macOS): seals the current dirty epoch and
    /// begins a new one. Counts as one operation against an armed power cut.
    pub fn barrier(&mut self) -> Result<(), StorageError> {
        self.stats.barriers = self.stats.barriers.saturating_add(1);
        if self.power_cut() {
            return Err(StorageError::Io { op: "barrier_data" });
        }
        if let Some(i) = self.faults.iter().position(|f| *f == Fault::BarrierError) {
            self.faults.remove(i);
            return Err(StorageError::Io { op: "barrier_data" });
        }
        self.seal_epoch();
        self.recorded_epoch = self.recorded_epoch.saturating_add(1);
        Ok(())
    }

    /// Makes every sector written and not yet flushed durable: a flush is the device's, not a
    /// handle's (fdatasync(2): "all modified in-core data of the file referred to by fd"; fcntl(2)
    /// on macOS, F_FULLFSYNC: the drive flushes all buffered data to permanent storage).
    pub fn sync(&mut self) -> Result<(), StorageError> {
        self.stats.syncs = self.stats.syncs.saturating_add(1);
        if self.power_cut() {
            return Err(StorageError::Io { op: "sync_data" });
        }
        let sealed = std::mem::take(&mut self.sealed);
        let dirty = std::mem::take(&mut self.dirty);
        self.since_flush.clear();
        self.recorded = 0;
        self.recorded_epoch = 0;
        if let Some(i) = self.faults.iter().position(|f| *f == Fault::SyncError) {
            self.faults.remove(i);
            // The kernel has marked these pages clean; whether they reached the medium is unknown,
            // and a later flush will not write them again. Barrier ordering still governs which
            // epochs could have reached the medium.
            self.persist_random_epochs(sealed, dirty);
            return Err(StorageError::Io { op: "sync_data" });
        }
        self.persist_all_epochs(sealed, dirty);
        if self.durable.len() < self.visible.len() {
            let len = self.visible.len();
            self.durable.resize(len, 0);
        }
        Ok(())
    }

    /// The states a crash within this persistence point may leave (ALICE, Pillai et al. §3.3):
    /// the durable image with each prefix of the writes since the last flush applied, the empty
    /// prefix first and the whole last, and then with each write omitted from the whole. Made one at
    /// a time; none while the device records nothing ([`Self::record`]).
    pub fn states_since_flush(&self) -> States<'_> {
        States {
            device: self,
            next: 0,
        }
    }

    /// Counts one write or flush against an armed power cut; true once the power is off.
    fn power_cut(&mut self) -> bool {
        for fault in &mut self.faults {
            if let Fault::PowerCut { ops } = fault {
                if *ops == 0 {
                    return true;
                }
                *ops = ops.saturating_sub(1);
            }
        }
        false
    }

    /// Copies one sector from the visible image to the durable one, growing it as needed.
    fn persist_sector(&mut self, sector: u64) {
        let Some(start) = sector
            .checked_mul(self.sector)
            .and_then(|s| usize::try_from(s).ok())
        else {
            return;
        };
        let size = usize::try_from(self.sector).unwrap_or(0);
        let end = start.saturating_add(size).min(self.visible.len());
        if start >= end {
            return;
        }
        if self.durable.len() < end {
            self.durable.resize(end, 0);
        }
        if let (Some(dst), Some(src)) = (
            self.durable.get_mut(start..end),
            self.visible.get(start..end),
        ) {
            dst.copy_from_slice(src);
        }
    }

    /// Copies one snapshotted sector from a sealed barrier epoch into the durable image.
    fn persist_bytes(&mut self, sector: u64, bytes: &[u8]) {
        let Some(start) = sector
            .checked_mul(self.sector)
            .and_then(|s| usize::try_from(s).ok())
        else {
            return;
        };
        let Some(end) = start.checked_add(bytes.len()) else {
            return;
        };
        if self.durable.len() < end {
            self.durable.resize(end, 0);
        }
        if let Some(dst) = self.durable.get_mut(start..end) {
            dst.copy_from_slice(bytes);
        }
    }

    /// Snapshots `sector`'s current bytes from the visible cache for a sealed epoch.
    fn sector_bytes(&self, sector: u64) -> Option<Vec<u8>> {
        let start = sector
            .checked_mul(self.sector)
            .and_then(|s| usize::try_from(s).ok())?;
        let size = usize::try_from(self.sector).ok()?;
        let end = start.saturating_add(size).min(self.visible.len());
        if start >= end {
            return None;
        }
        self.visible.get(start..end).map(<[u8]>::to_vec)
    }

    /// Seals the open dirty epoch into `self.sealed` so later writes cannot leak across it.
    fn seal_epoch(&mut self) {
        if self.dirty.is_empty() {
            return;
        }
        let dirty = std::mem::take(&mut self.dirty);
        let mut epoch = BTreeMap::new();
        for sector in dirty {
            if let Some(bytes) = self.sector_bytes(sector) {
                epoch.insert(sector, bytes);
            }
        }
        if !epoch.is_empty() {
            self.sealed.push(epoch);
        }
    }

    /// Drops recorded writes from barrier-sealed epochs now settled into `self.durable`.
    fn drop_recorded_before_epoch(&mut self, epoch: u64) {
        if self.since_flush.is_empty() {
            return;
        }
        self.since_flush.retain(|pending| pending.epoch >= epoch);
        self.recompute_recorded();
    }

    /// Excises the persisted sector byte span `[start, end)` from `self.since_flush` so
    /// `states_since_flush` never rolls already-durable sectors backwards.
    fn excise_recorded_range(&mut self, start: u64, end: u64) {
        if self.since_flush.is_empty() || start >= end {
            return;
        }
        self.since_flush
            .retain_mut(|pending| pending.excise(start, end));
        self.recompute_recorded();
    }

    /// Syncs `self.recorded` to the exact byte length held in `self.since_flush`.
    fn recompute_recorded(&mut self) {
        self.recorded = self
            .since_flush
            .iter()
            .fold(0usize, |sum, p| sum.saturating_add(p.byte_len()));
    }

    /// Persists one sealed epoch into `self.durable`.
    fn persist_epoch(&mut self, epoch: BTreeMap<u64, Vec<u8>>) {
        for (sector, bytes) in epoch {
            self.persist_bytes(sector, &bytes);
        }
    }

    /// Persists every sealed epoch in barrier order into `self.durable`.
    fn persist_sealed_epochs(&mut self, sealed: Vec<BTreeMap<u64, Vec<u8>>>) {
        for epoch in sealed {
            self.persist_epoch(epoch);
        }
    }

    /// Persists every sector in `dirty` into `self.durable`.
    fn persist_all_dirty(&mut self, dirty: BTreeSet<u64>) {
        for sector in dirty {
            self.persist_sector(sector);
        }
    }

    /// Persists each sector in `dirty` independently with probability one half.
    fn persist_random_dirty(&mut self, dirty: BTreeSet<u64>) {
        for sector in dirty {
            if self.crashes.next_u64() & 1 == 1 {
                self.persist_sector(sector);
            }
        }
    }

    /// Persists every sealed epoch in barrier order, then the open dirty epoch.
    fn persist_all_epochs(&mut self, sealed: Vec<BTreeMap<u64, Vec<u8>>>, dirty: BTreeSet<u64>) {
        self.persist_sealed_epochs(sealed);
        self.persist_all_dirty(dirty);
    }

    /// Persists one sealed epoch randomly; returns whether every sector in it survived.
    fn persist_random_epoch(&mut self, epoch: BTreeMap<u64, Vec<u8>>) -> bool {
        let mut complete = true;
        for (sector, bytes) in epoch {
            if self.crashes.next_u64() & 1 == 1 {
                self.persist_bytes(sector, &bytes);
            } else {
                complete = false;
            }
        }
        complete
    }

    /// Persists epochs in barrier order: stops as soon as an epoch drops any sector.
    fn persist_random_epochs(&mut self, sealed: Vec<BTreeMap<u64, Vec<u8>>>, dirty: BTreeSet<u64>) {
        for epoch in sealed {
            if !self.persist_random_epoch(epoch) {
                return;
            }
        }
        self.persist_random_dirty(dirty);
    }

    /// Persists `complete_epochs` whole, tears the next epoch randomly, and drops later ones.
    fn persist_partial_epochs(
        &mut self,
        sealed: Vec<BTreeMap<u64, Vec<u8>>>,
        dirty: BTreeSet<u64>,
        complete_epochs: usize,
    ) {
        let sealed_len = sealed.len();
        for (idx, epoch) in sealed.into_iter().enumerate() {
            match idx.cmp(&complete_epochs) {
                std::cmp::Ordering::Less => self.persist_epoch(epoch),
                std::cmp::Ordering::Equal => {
                    self.persist_random_epoch(epoch);
                    return;
                }
                std::cmp::Ordering::Greater => return,
            }
        }
        match sealed_len.cmp(&complete_epochs) {
            std::cmp::Ordering::Less => self.persist_all_dirty(dirty),
            std::cmp::Ordering::Equal => self.persist_random_dirty(dirty),
            std::cmp::Ordering::Greater => {}
        }
    }
}

/// The crash states within a persistence point, made one at a time ([`Device::states_since_flush`]).
#[derive(Debug)]
pub struct States<'a> {
    device: &'a Device,
    next: usize,
}

impl Iterator for States<'_> {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Vec<u8>> {
        let writes = &self.device.since_flush;
        let count = writes.len();
        let at = self.next;
        if self.device.record_bytes == 0 || at > count.checked_mul(2)? {
            return None;
        }
        self.next = at.checked_add(1)?;
        let mut image = self.device.durable.clone();
        // States 0..=count are prefixes (inherently barrier-ordered); count+1.. omit one write
        // within its barrier epoch while keeping earlier epochs complete and dropping later epochs.
        let omitted = at.checked_sub(count).and_then(|s| s.checked_sub(1));
        let cutoff_epoch = omitted.and_then(|idx| writes.get(idx).map(|w| w.epoch));
        let applied = |k: usize, write: &Pending| {
            if at <= count {
                k < at
            } else {
                omitted.is_none_or(|idx| k != idx)
                    && cutoff_epoch.is_none_or(|epoch| write.epoch <= epoch)
            }
        };
        for (k, write) in writes.iter().enumerate() {
            if applied(k, write) {
                write.apply(&mut image)?;
            }
        }
        Some(image)
    }
}

/// An offset as an index into the images.
fn index(offset: u64) -> Result<usize, StorageError> {
    usize::try_from(offset).map_err(|_| StorageError::TooLarge)
}

fn overlaps(offset: u64, len: u64, start: u64, span: u64) -> bool {
    let end = offset.saturating_add(len);
    let fault_end = start.saturating_add(span);
    offset < fault_end && start < end
}

/// The bytes of `buf`, read from `offset`, that `[start, start + span)` covers.
fn overlap_mut(
    buf: &mut [u8],
    offset: u64,
    start: u64,
    span: u64,
) -> impl Iterator<Item = &mut u8> {
    let len = u64::try_from(buf.len()).unwrap_or(u64::MAX);
    let from = start.max(offset).saturating_sub(offset);
    let to = start
        .saturating_add(span)
        .min(offset.saturating_add(len))
        .saturating_sub(offset);
    let (from, to) = (
        usize::try_from(from).unwrap_or(usize::MAX),
        usize::try_from(to).unwrap_or(0),
    );
    buf.get_mut(from..to.max(from)).into_iter().flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device() -> Device {
        Device::new(512, 7).unwrap()
    }

    /// A lost write reads back from the cache until a crash, survives no flush, and leaves what the
    /// medium held.
    #[test]
    fn a_lost_write_reads_back_and_is_gone_after_a_crash_whatever_was_flushed() {
        let mut d = device();
        d.write(&[1; 1024], 0).unwrap();
        d.sync().unwrap();
        d.inject(Fault::LostWrite);
        d.write(&[2; 512], 0).unwrap();
        let mut b = [0u8; 512];
        d.read(&mut b, 0).unwrap();
        assert_eq!(b, [2; 512]);
        d.sync().unwrap();
        d.crash(Crash::KeepAll);
        d.read(&mut b, 0).unwrap();
        assert_eq!(b, [1; 512], "the medium never held the lost write");
        // The next write is an ordinary one again.
        d.write(&[3; 512], 0).unwrap();
        d.sync().unwrap();
        d.crash(Crash::LoseAll);
        d.read(&mut b, 0).unwrap();
        assert_eq!(b, [3; 512]);
    }

    /// A misdirected write lands at its other offset: the target keeps what it held.
    #[test]
    fn a_misdirected_write_leaves_its_target_stale_and_the_other_corrupt() {
        let mut d = device();
        d.write(&[1; 1024], 0).unwrap();
        d.inject(Fault::Misdirected { to: 512 });
        d.write(&[9; 512], 0).unwrap();
        d.sync().unwrap();
        d.crash(Crash::LoseAll);
        let mut b = [0u8; 1024];
        d.read(&mut b, 0).unwrap();
        assert_eq!(&b[..512], &[1; 512]);
        assert_eq!(&b[512..], &[9; 512]);
    }

    /// Zeros and junk replace what a read returns where they lie, and leave the medium as it was.
    #[test]
    fn reads_of_zeros_and_junk_leave_the_stored_bytes() {
        let mut d = device();
        d.write(&[5; 1024], 0).unwrap();
        d.inject(Fault::ReadZeros {
            offset: 100,
            len: 10,
        });
        d.inject(Fault::ReadJunk {
            offset: 600,
            len: 300,
        });
        let mut b = [0u8; 1024];
        d.read(&mut b, 0).unwrap();
        assert_eq!(&b[100..110], &[0; 10]);
        assert_eq!(&b[..100], &[5; 100]);
        assert_eq!(&b[110..600], &[5; 490]);
        assert_ne!(
            &b[600..900],
            &[5; 300],
            "junk is not the stored byte everywhere"
        );
        assert_eq!(&b[900..], &[5; 124]);
        d.clear_faults();
        d.read(&mut b, 0).unwrap();
        assert_eq!(b, [5; 1024]);
    }

    /// Within a persistence point: every prefix, then every omission, each over the durable image.
    #[test]
    fn the_states_within_a_persistence_point_are_its_prefixes_and_omissions() {
        let mut d = device();
        d.write(&[1; 512], 0).unwrap();
        d.sync().unwrap();
        d.record(1 << 20);
        d.write(&[2; 512], 0).unwrap();
        d.write(&[3; 512], 512).unwrap();
        let first = |s: &[u8]| (s.first().copied(), s.get(512).copied());
        let states: Vec<_> = d.states_since_flush().map(|s| first(&s)).collect();
        assert_eq!(
            states,
            vec![
                (Some(1), None),
                (Some(2), None),
                (Some(2), Some(3)),
                (Some(1), Some(3)),
                (Some(2), None),
            ]
        );
        d.sync().unwrap();
        assert_eq!(d.states_since_flush().count(), 1, "the durable image alone");
    }

    /// Recording past its bytes refuses the write, typed, and changes nothing.
    #[test]
    fn a_write_past_what_is_recorded_is_refused() {
        let mut d = device();
        d.record(512);
        d.write(&[1; 512], 0).unwrap();
        assert_eq!(
            d.write(&[2; 512], 512),
            Err(StorageError::RecordFull { bound: 512 })
        );
        assert_eq!(d.len(), 512);
    }

    fn two_epoch_device(seed: u64, block: usize) -> Device {
        let mut d = Device::new(512, seed).unwrap();
        d.write(&vec![1; block], 0).unwrap();
        d.sync().unwrap();
        d.write(&vec![2; block], 0).unwrap();
        d.write(&vec![3; block], block as u64).unwrap();
        d.barrier().unwrap();
        d.write(&vec![4; block], 0).unwrap();
        d
    }

    fn assert_partial_epoch0_never_leaks_epoch1() {
        let mut epoch0_torn = false;
        for seed in 0..64 {
            let mut d = two_epoch_device(seed, 4096);
            d.crash(Crash::Partial { complete_epochs: 0 });
            let img = d.durable_image();
            assert!(!img.contains(&4), "seed {seed}: post-barrier byte leaked");
            let has_old = img[..4096].contains(&1);
            let has_ep0 =
                img[..4096].contains(&2) || img.get(4096..).is_some_and(|s| s.contains(&3));
            epoch0_torn |= has_old && has_ep0;
        }
        assert!(epoch0_torn, "expected at least one torn epoch 0");
    }

    fn assert_partial_epoch1_keeps_epoch0_and_tears_confirm() {
        let mut confirm_torn = false;
        for seed in 0..64 {
            let mut d = two_epoch_device(seed, 4096);
            d.crash(Crash::Partial { complete_epochs: 1 });
            let img = d.durable_image();
            assert_eq!(
                &img[4096..8192],
                &[3; 4096],
                "seed {seed}: pre-barrier frame must survive whole"
            );
            for sector in img[..4096].chunks(512) {
                assert!(sector.iter().all(|&b| b == sector[0]), "a sector tore");
                assert!(sector[0] == 2 || sector[0] == 4, "seed {seed}");
            }
            confirm_torn |= img[..4096].contains(&2) && img[..4096].contains(&4);
        }
        assert!(confirm_torn, "expected at least one torn confirm");
    }

    fn assert_random_barrier_order() {
        let mut saw_ep1 = false;
        let mut saw_ep0_partial = false;
        for seed in 0..256 {
            let mut d = two_epoch_device(seed, 512);
            d.crash(Crash::Random);
            let img = d.durable_image();
            let ep1 = img[..512].contains(&4);
            let frame_intact = img.get(512..1024) == Some(&[3; 512]);
            assert!(!ep1 || frame_intact, "seed {seed}: post-barrier leaked");
            saw_ep1 |= ep1;
            saw_ep0_partial |= !frame_intact && img[..512] == [2; 512];
        }
        assert!(saw_ep1, "expected some seeds to advance past epoch 0");
        assert!(saw_ep0_partial, "expected some seeds to tear epoch 0");
    }

    /// A barrier seals an ordered dirty epoch without making prior writes durable: `LoseAll`
    /// drops both pre- and post-barrier epochs; `Partial { complete_epochs: 0 }` tears epoch 0 and
    /// never leaks epoch 1; `Partial { complete_epochs: 1 }` keeps epoch 0 whole and tears epoch 1
    /// over epoch 0's bytes; `Random` never keeps any post-barrier sector unless every pre-barrier
    /// sector survived; and `KeepAll` keeps both in epoch order.
    #[test]
    fn a_barrier_orders_epochs_without_making_prior_writes_durable() {
        let mut base = Device::new(512, 19).unwrap();
        base.write(&[1; 4096], 0).unwrap();
        base.sync().unwrap();
        base.write(&[2; 4096], 0).unwrap();
        base.write(&[3; 4096], 4096).unwrap();
        base.barrier().unwrap();
        assert_eq!((base.stats().barriers, base.stats().syncs), (1, 1));
        assert_eq!(base.durable_image(), &[1; 4096]);
        base.write(&[4; 4096], 0).unwrap();

        let mut lose = base.clone();
        lose.crash(Crash::LoseAll);
        assert_eq!(lose.durable_image(), &[1; 4096]);

        let mut keep = base.clone();
        keep.crash(Crash::KeepAll);
        assert_eq!(&keep.durable_image()[..4096], &[4; 4096]);
        assert_eq!(&keep.durable_image()[4096..8192], &[3; 4096]);

        assert_partial_epoch0_never_leaks_epoch1();
        assert_partial_epoch1_keeps_epoch0_and_tears_confirm();
        assert_random_barrier_order();
    }

    /// A barrier counts against an armed power cut and fires `Fault::BarrierError` once.
    #[test]
    fn a_barrier_counts_against_power_cut_and_fails_on_barrier_error() {
        let mut d = device();
        d.write(&[1; 512], 0).unwrap();
        d.inject(Fault::BarrierError);
        assert_eq!(d.barrier(), Err(StorageError::Io { op: "barrier_data" }));
        d.barrier().unwrap();
        d.inject(Fault::PowerCut { ops: 1 });
        d.write(&[2; 512], 0).unwrap();
        assert_eq!(d.barrier(), Err(StorageError::Io { op: "barrier_data" }));
    }

    /// A durable write after a barrier supersedes sealed bytes for those sectors so a later flush
    /// never overwrites the durable write with older pre-barrier bytes.
    #[test]
    fn a_durable_write_after_a_barrier_is_never_clobbered_by_stale_sealed_bytes() {
        let mut d = device();
        d.write(&[1; 512], 0).unwrap();
        d.write(&[2; 512], 512).unwrap();
        d.barrier().unwrap();
        d.write_durable(&[9; 512], 0).unwrap();
        d.sync().unwrap();
        d.crash(Crash::LoseAll);
        let mut buf = [0u8; 1024];
        d.read(&mut buf, 0).unwrap();
        assert_eq!(&buf[..512], &[9; 512]);
        assert_eq!(&buf[512..1024], &[2; 512]);
    }

    /// A durable write after a barrier settles every sealed predecessor epoch in order before
    /// completing while keeping unrelated writes in the open post-barrier epoch volatile.
    #[test]
    fn write_durable_after_barrier_persists_sealed_predecessors_and_keeps_open_epoch_volatile() {
        let mut d = device();
        d.write(&[0; 1536], 0).unwrap();
        d.sync().unwrap();
        d.write(&[1; 512], 0).unwrap();
        d.barrier().unwrap();
        // Unrelated open-epoch write C at sector 2 and overwrite D at sector 0 after the barrier.
        d.write(&[3; 512], 1024).unwrap();
        d.write(&[5; 512], 0).unwrap();
        d.write_durable(&[2; 512], 512).unwrap();

        let mut lose = d.clone();
        lose.crash(Crash::LoseAll);
        let img = lose.durable_image();
        assert_eq!(
            (img[0], img[512], img[1024]),
            (1, 2, 0),
            "durable B must preserve sealed predecessor A while keeping open-epoch C and D volatile"
        );

        let mut keep = d.clone();
        keep.crash(Crash::KeepAll);
        let img = keep.durable_image();
        assert_eq!(
            (img[0], img[512], img[1024]),
            (5, 2, 3),
            "KeepAll must apply open-epoch overwrites on top of durable state"
        );
    }

    /// `states_since_flush` respects barrier epochs: never emits a post-barrier write without all
    /// pre-barrier writes, and restricts omissions to the last epoch represented in an image.
    #[test]
    fn states_since_flush_respects_barrier_epochs_and_keeps_within_epoch_omissions() {
        let mut d = device();
        d.write(&[0; 1024], 0).unwrap();
        d.sync().unwrap();
        d.record(4096);
        d.write(&[1; 512], 0).unwrap();
        d.barrier().unwrap();
        d.write(&[2; 512], 512).unwrap();
        let states: Vec<_> = d.states_since_flush().map(|b| (b[0], b[512])).collect();
        assert!(
            !states.contains(&(0, 2)),
            "post-barrier B must never survive without A: {states:?}"
        );
        assert!(states.contains(&(0, 0)), "{states:?}");
        assert!(states.contains(&(1, 0)), "{states:?}");
        assert!(states.contains(&(1, 2)), "{states:?}");

        let mut multi = device();
        multi.write(&[0; 2048], 0).unwrap();
        multi.sync().unwrap();
        multi.record(8192);
        multi.write(&[1; 512], 0).unwrap();
        multi.write(&[2; 512], 512).unwrap();
        multi.barrier().unwrap();
        multi.write(&[3; 512], 1024).unwrap();
        multi.write(&[4; 512], 1536).unwrap();
        let images: Vec<_> = multi
            .states_since_flush()
            .map(|b| (b[0], b[512], b[1024], b[1536]))
            .collect();
        assert!(
            images
                .iter()
                .all(|&(a1, a2, b1, b2)| (b1 == 0 && b2 == 0) || (a1 == 1 && a2 == 2)),
            "any post-barrier write requires complete epoch 0: {images:?}"
        );
        assert!(
            images.contains(&(0, 2, 0, 0)),
            "epoch 0 omission must still be explored without epoch 1: {images:?}"
        );
        assert!(
            images.contains(&(1, 2, 0, 4)),
            "epoch 1 omission must still be explored with complete epoch 0: {images:?}"
        );
    }

    /// A durable write after a barrier settles sealed epochs so `states_since_flush` never
    /// replays settled pre-barrier writes backwards over the newer durable write.
    #[test]
    fn states_since_flush_never_reverts_durable_write_to_settled_pre_barrier_bytes() {
        let mut d = device();
        d.write(&[0; 512], 0).unwrap();
        d.sync().unwrap();
        d.record(4096);
        d.write(&[1; 512], 0).unwrap();
        d.barrier().unwrap();
        d.write_durable(&[9; 512], 0).unwrap();
        assert!(
            d.states_since_flush().all(|img| img[0] == 9),
            "settled pre-barrier write must not revert a newer durable write"
        );
    }

    fn assert_overlap_with_mode(with_barrier: bool, expected: &[(u8, u8, u8)]) {
        let mut d = device();
        d.write(&[0; 1536], 0).unwrap();
        d.sync().unwrap();
        d.record(8192);
        if with_barrier {
            d.write(&[7; 512], 512).unwrap();
            d.barrier().unwrap();
        }
        d.write(&[1; 512], 0).unwrap();
        d.write(&[3; 512], 1024).unwrap();
        d.write_durable(&[9; 512], 0).unwrap();
        if with_barrier {
            d.barrier().unwrap();
        }
        let mut physical = BTreeSet::new();
        for crash in [
            Crash::LoseAll,
            Crash::KeepAll,
            Crash::Random,
            Crash::Partial { complete_epochs: 0 },
            Crash::Partial { complete_epochs: 1 },
        ] {
            let mut copy = d.clone();
            copy.crash(crash);
            let b = copy.durable_image();
            physical.insert((b[0], b[512], b[1024]));
        }
        let recorded: BTreeSet<_> = d
            .states_since_flush()
            .map(|b| (b[0], b[512], b[1024]))
            .collect();
        let want: BTreeSet<_> = expected.iter().copied().collect();
        assert_eq!(physical, want);
        assert_eq!(recorded, want);
    }

    /// An open-epoch write overlapped by a later `write_durable` must be excised so
    /// `states_since_flush` matches `crash` reachable images both with and without barriers.
    #[test]
    fn write_durable_overlap_in_states_since_flush_matches_crash_with_and_without_barrier() {
        assert_overlap_with_mode(false, &[(9, 0, 0), (9, 0, 3)]);
        assert_overlap_with_mode(true, &[(9, 7, 0), (9, 7, 3)]);
    }

    fn assert_multi_sector_overlap_case(
        durable_offset: u64,
        expected: &[(u8, u8, u8)],
        lose_all: (u8, u8, u8),
        keep_all: (u8, u8, u8),
    ) {
        let mut d = device();
        d.write(&[0; 1536], 0).unwrap();
        d.sync().unwrap();
        d.record(2048);
        d.write(&[1; 1536], 0).unwrap();
        d.write_durable(&[9; 512], durable_offset).unwrap();

        let recorded: BTreeSet<_> = d
            .states_since_flush()
            .map(|b| (b[0], b[512], b[1024]))
            .collect();
        let want: BTreeSet<_> = expected.iter().copied().collect();
        assert_eq!(recorded, want);

        let mut lose = d.clone();
        lose.crash(Crash::LoseAll);
        let b = lose.durable_image();
        assert_eq!((b[0], b[512], b[1024]), lose_all);

        let mut keep = d.clone();
        keep.crash(Crash::KeepAll);
        let b = keep.durable_image();
        assert_eq!((b[0], b[512], b[1024]), keep_all);

        // 1024 volatile bytes remain recorded (out of 2048), so 1024 more fit and 1 more overflows.
        d.write(&[4; 1024], 1536).unwrap();
        assert_eq!(
            d.write(&[5; 1], 2560),
            Err(StorageError::RecordFull { bound: 2048 })
        );
    }

    /// A multi-sector volatile write partially overlapped on the left, middle, or right by
    /// `write_durable` keeps only its non-persisted spans as one write unit in
    /// `states_since_flush` and keeps the recorded byte count exact.
    #[test]
    fn write_durable_partial_overlaps_split_multi_sector_writes_and_keep_recorded_exact() {
        assert_multi_sector_overlap_case(0, &[(9, 0, 0), (9, 1, 1)], (9, 0, 0), (9, 1, 1));
        assert_multi_sector_overlap_case(512, &[(0, 9, 0), (1, 9, 1)], (0, 9, 0), (1, 9, 1));
        assert_multi_sector_overlap_case(1024, &[(0, 0, 9), (1, 1, 9)], (0, 0, 9), (1, 1, 9));
    }

    /// A partial-sector `write_durable` persists the entire sector via `persist_sector`, so
    /// earlier writes to other bytes of that same sector are excised too and never roll back.
    #[test]
    fn write_durable_partial_sector_overlap_excises_whole_persisted_sector() {
        let mut d = device();
        d.write(&[0; 512], 0).unwrap();
        d.sync().unwrap();
        d.record(1024);
        d.write(&[1; 256], 0).unwrap();
        d.write(&[2; 256], 0).unwrap();
        d.write_durable(&[9; 256], 256).unwrap();

        let mut expected = vec![2u8; 256];
        expected.extend_from_slice(&[9u8; 256]);
        let states: Vec<_> = d.states_since_flush().collect();
        assert_eq!(states, vec![expected.clone()]);

        let mut lose = d.clone();
        lose.crash(Crash::LoseAll);
        assert_eq!(lose.durable_image(), expected.as_slice());

        d.write(&[4; 1024], 512).unwrap();
        assert_eq!(
            d.write(&[5; 1], 1536),
            Err(StorageError::RecordFull { bound: 1024 })
        );

        let mut cross = device();
        cross.write(&[0; 1024], 0).unwrap();
        cross.sync().unwrap();
        cross.record(1024);
        cross.write(&[1; 768], 0).unwrap();
        cross.write_durable(&[9; 256], 256).unwrap();
        let pairs: BTreeSet<_> = cross
            .states_since_flush()
            .map(|b| (b[0], b[256], b[512]))
            .collect();
        assert_eq!(pairs, BTreeSet::from([(1, 9, 0), (1, 9, 1)]));
        // Only the 256 bytes in sector 1 remain recorded; 768 more fit and 1 more overflows.
        cross.write(&[4; 768], 1024).unwrap();
        assert_eq!(
            cross.write(&[5; 1], 1792),
            Err(StorageError::RecordFull { bound: 1024 })
        );
    }

    /// `Fault::LostWrite` on `write_durable` persists nothing and leaves earlier volatile
    /// `since_flush` writes (including pre-barrier epochs) untouched.
    #[test]
    fn write_durable_with_lost_write_preserves_earlier_volatile_states_since_flush() {
        let mut d = device();
        d.write(&[0; 1536], 0).unwrap();
        d.sync().unwrap();
        d.record(4096);
        d.write(&[7; 512], 512).unwrap();
        d.barrier().unwrap();
        d.write(&[1; 512], 0).unwrap();
        d.write(&[3; 512], 1024).unwrap();
        d.inject(Fault::LostWrite);
        d.write_durable(&[9; 512], 0).unwrap();

        assert_eq!(d.durable_image(), &[0; 1536]);
        let recorded: BTreeSet<_> = d
            .states_since_flush()
            .map(|b| (b[0], b[512], b[1024]))
            .collect();
        assert_eq!(
            recorded,
            BTreeSet::from([(0, 0, 0), (0, 7, 0), (1, 7, 0), (1, 7, 3), (0, 7, 3)])
        );

        let mut keep = d.clone();
        keep.crash(Crash::KeepAll);
        let b = keep.durable_image();
        assert_eq!((b[0], b[512], b[1024]), (0, 7, 3));
    }

    /// A misdirected `write_durable` excises the sector where it actually landed, leaving
    /// volatile writes at its original target offset intact.
    #[test]
    fn write_durable_misdirected_excises_landed_sector_only() {
        let mut d = device();
        d.write(&[0; 1024], 0).unwrap();
        d.sync().unwrap();
        d.record(4096);
        d.write(&[2; 512], 0).unwrap();
        d.write(&[1; 512], 512).unwrap();
        d.inject(Fault::Misdirected { to: 512 });
        d.write_durable(&[9; 512], 0).unwrap();

        let recorded: BTreeSet<_> = d.states_since_flush().map(|b| (b[0], b[512])).collect();
        assert_eq!(recorded, BTreeSet::from([(0, 9), (2, 9)]));

        let mut lose = d.clone();
        lose.crash(Crash::LoseAll);
        assert_eq!((lose.durable_image()[0], lose.durable_image()[512]), (0, 9));

        let mut keep = d.clone();
        keep.crash(Crash::KeepAll);
        assert_eq!((keep.durable_image()[0], keep.durable_image()[512]), (2, 9));
    }

    /// A middle-sector `write_durable` overlapping a multi-sector volatile write keeps the
    /// remaining spans bound to one `Pending` write so `states_since_flush` still explores
    /// omitting that original write as a whole while retaining later writes (matching
    /// `Crash::Random`).
    #[test]
    fn write_durable_middle_overlap_preserves_single_write_omission_in_states_since_flush() {
        let prepare = |seed: u64| {
            let mut d = Device::new(512, seed).unwrap();
            d.write(&[0; 2048], 0).unwrap();
            d.sync().unwrap();
            d.record(4096);
            d.write(&[1; 1536], 0).unwrap();
            d.write(&[4; 512], 1536).unwrap();
            d.write_durable(&[9; 512], 512).unwrap();
            d
        };
        let sig = |b: &[u8]| [b[0], b[512], b[1024], b[1536]];
        let omitted = [0, 9, 0, 4];
        let witness = (0..256)
            .find(|&seed| {
                let mut d = prepare(seed);
                d.crash(Crash::Random);
                sig(d.durable_image()) == omitted
            })
            .expect("Crash::Random must reach whole-write omission [0, 9, 0, 4]");
        let d = prepare(witness);
        let observed: BTreeSet<_> = d.states_since_flush().map(|img| sig(&img)).collect();
        assert_eq!(
            observed,
            BTreeSet::from([[0, 9, 0, 0], [0, 9, 0, 4], [1, 9, 1, 0], [1, 9, 1, 4]]),
        );
    }

    /// Repeated `write_durable` excisions into the same multi-sector volatile write keep all
    /// surviving spans in one `Pending` write until fully excised, with exact recorded bytes.
    #[test]
    fn repeated_write_durable_excisions_preserve_single_write_identity_and_recorded_bytes() {
        let mut d = device();
        d.write(&[0; 3072], 0).unwrap();
        d.sync().unwrap();
        d.record(3584);
        d.write(&[1; 2560], 0).unwrap();
        d.write(&[4; 512], 2560).unwrap();
        d.write_durable(&[9; 512], 512).unwrap();
        d.write_durable(&[8; 512], 1536).unwrap();

        let sig = |b: &[u8]| [b[0], b[512], b[1024], b[1536], b[2048], b[2560]];
        let observed: BTreeSet<_> = d.states_since_flush().map(|img| sig(&img)).collect();
        assert_eq!(
            observed,
            BTreeSet::from([
                [0, 9, 0, 8, 0, 0],
                [0, 9, 0, 8, 0, 4],
                [1, 9, 1, 8, 1, 0],
                [1, 9, 1, 8, 1, 4],
            ]),
        );
        // 3 remaining sectors of A (1536 B) + B (512 B) = 2048 B recorded out of 3584 B.
        d.write(&[7; 1536], 3072).unwrap();
        assert_eq!(
            d.write(&[7; 1], 4608),
            Err(StorageError::RecordFull { bound: 3584 })
        );

        // Excising the remaining spans of A one by one drops A cleanly once its last span goes.
        d.record(4096);
        d.write_durable(&[6; 512], 0).unwrap();
        d.write_durable(&[6; 512], 1024).unwrap();
        d.write_durable(&[6; 512], 2048).unwrap();
        let after: BTreeSet<_> = d.states_since_flush().map(|img| sig(&img)).collect();
        assert_eq!(
            after,
            BTreeSet::from([[6, 9, 6, 8, 6, 0], [6, 9, 6, 8, 6, 4]])
        );
    }
}
