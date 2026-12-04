//! Amphora: the log every commit is durable in (`docs/CONCURRENCY_DESIGN.md` Phase 3 Item 3.3).
//! One seam, [`VirtualLog`], served on one node by a [`Loglet`] on the versioned storage's files
//! ([`super::disk::Disk`]) and on many by a replicated loglet, joined by [`VirtualLogChain`]: a
//! loglet sealed at `L` continues at `L + 1` in the next one (Balakrishnan et al., "Virtual
//! Consensus in Delos", OSDI 2020, §3).
//!
//! A loglet groups appends into flush waves sized by [`AdaptiveWaveLaw`]: one wave while a
//! cohort's build time `A` stays at or under the flush time `F`, two pipelined waves only once its
//! 2-point affine model predicts `A > F`, because double-buffering beats one wave iff
//! `N / max(A, 2F) > N / (A + F)`, that is iff `A > F` (amphora lesson
//! `compounding-perf-regressions`, `Fix-A R3`).
//!
//! A frame on disk: `len: u32, kind: u32, pos: u64, hlc: u64, check: u64` little-endian, then
//! `len` payload bytes. `check` is FNV-1a 64 over the previous frame's check, the first 24 header
//! bytes and the payload, so a torn or stale frame ends the readable prefix of its segment.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock};
use std::time::Instant;

use crate::error::{BudgetFull, LimboError};
use crate::Result;

use super::disk::{Disk, File};

/// A position in a log: the `n`th entry appended, from 1; 0 is before the first.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogPos(pub u64);

/// An append's claim on its durability: optionally the specific loglet/segment in a chain it went
/// to, its position there, and its position in the whole log.
///
/// Tickets created via [`Self::for_segment`] are bound to a specific segment (`bound_segment()`
/// returns `Some(idx)`), while position-only tickets created via [`Self::new`] carry no segment
/// binding (`bound_segment()` returns `None`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogTicket {
    loglet: Option<usize>,
    local: u64,
    pos: u64,
}

impl LogTicket {
    /// A loglet's ticket for its entry at `pos`; a chain maps it into the whole log.
    pub const fn new(pos: LogPos) -> Self {
        Self {
            loglet: None,
            local: pos.0,
            pos: pos.0,
        }
    }

    /// A segment-bound ticket stamped with the exact segment index `loglet`, segment-local
    /// position `local`, and global log position `pos`.
    pub const fn for_segment(loglet: usize, local: u64, pos: u64) -> Self {
        Self {
            loglet: Some(loglet),
            local,
            pos,
        }
    }

    pub const fn pos(self) -> LogPos {
        LogPos(self.pos)
    }

    /// Segment index stamped on this ticket (`0` for an unbound single-loglet ticket).
    pub const fn segment(&self) -> usize {
        match self.loglet {
            Some(idx) => idx,
            None => 0,
        }
    }

    /// Exact segment binding if this ticket was issued for a specific segment (`Some(idx)`), or
    /// `None` for a position-only ticket created via [`Self::new`].
    pub const fn bound_segment(&self) -> Option<usize> {
        self.loglet
    }

    /// Segment-local position stamped on this ticket.
    pub const fn local_pos(&self) -> u64 {
        self.local
    }
}

/// A durable entry read back from a log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    pub pos: LogPos,
    pub hlc_ts: u64,
    pub payload: Vec<u8>,
}

/// The log seam: identical on one node, a replicated group and a chain of both.
pub trait VirtualLog: Send + Sync {
    /// Stages `payload` at the next position. `hlc_ts` must exceed every earlier append's.
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket>;
    /// Returns once `ticket`'s entry is durable, waking on the flush that makes it so;
    /// [`LimboError::Busy`] once `deadline` passes first.
    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos>;
    /// Lets the log drop entries at or before `materialized_durable_pos`, never after:
    /// [`LimboError::InvalidArgument`] past the position [`VirtualLog::note_materialized`] last
    /// published or past what is durable, dropping nothing.
    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()>;
    /// The last position durable; one atomic load.
    fn durable_pos(&self) -> LogPos;
    /// Flushes what was appended and refuses later appends with [`LimboError::ReadOnly`]:
    /// the last position this log will ever hold.
    fn seal_for_reconfig(&self) -> Result<LogPos>;
    /// The storage holds everything through `pos`: the fence [`VirtualLog::compact_through`]
    /// never crosses. Only rises.
    fn note_materialized(&self, pos: LogPos);
    /// The durable entries after `after`, in order.
    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>>;
    /// The highest timestamp the log took or holds, 0 before any: a writer's
    /// [`HlcClock`](super::resolver::HlcClock) observes it before stamping its next append
    /// (Kulkarni's receive rule), so stamps keep rising across a restart's recovery, a new
    /// leader and a reconfiguration.
    fn last_hlc(&self) -> Result<u64>;
}

/// How many flush waves a backlog is split into, from measured cohort build and flush times.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdaptiveWaveLaw {
    /// The latest one-batch cohort's build time.
    d1_ns: u64,
    /// The latest multi-batch cohort's build time and its batches; a one-batch cohort never
    /// overwrites them (the lesson's 1-batch race).
    dm_ns: u64,
    nm: u64,
    /// The mean of the latest two flushes: the same two-observation horizon as the affine model.
    flush_ns: u64,
    last_flush_ns: u64,
    flushes: u64,
}

impl AdaptiveWaveLaw {
    pub const fn new() -> Self {
        Self {
            d1_ns: 0,
            dm_ns: 0,
            nm: 0,
            flush_ns: 0,
            last_flush_ns: 0,
            flushes: 0,
        }
    }

    /// A whole cohort of `batches` took `apply_ns` to build.
    pub fn observe_cohort(&mut self, batches: u64, apply_ns: u64) {
        match batches {
            0 => {}
            1 => self.d1_ns = apply_ns,
            n => {
                self.dm_ns = apply_ns;
                self.nm = n;
            }
        }
    }

    /// A flush took `flush_ns`.
    pub fn observe_flush(&mut self, flush_ns: u64) {
        self.flush_ns = if self.flushes == 0 {
            flush_ns
        } else {
            self.last_flush_ns.midpoint(flush_ns)
        };
        self.last_flush_ns = flush_ns;
        self.flushes = self.flushes.saturating_add(1);
    }

    /// `T(q) = d1 + (dm - d1) (q - 1) / (nm - 1)`: a `queued`-batch cohort's predicted build time,
    /// once a multi-batch cohort has been measured.
    pub fn predicted_apply_ns(&self, queued: u64) -> Option<u64> {
        if self.nm <= 1 || queued == 0 {
            return None;
        }
        let slope_num = u128::from(self.dm_ns.saturating_sub(self.d1_ns));
        let slope_den = u128::from(self.nm.saturating_sub(1));
        let extra = slope_num
            .checked_mul(u128::from(queued.saturating_sub(1)))
            .and_then(|n| n.checked_div(slope_den))
            .map_or(u64::MAX, |e| u64::try_from(e).unwrap_or(u64::MAX));
        Some(self.d1_ns.saturating_add(extra))
    }

    /// The last measured flush time, once one was measured.
    pub fn flush_estimate_ns(&self) -> Option<u64> {
        if self.flushes == 0 {
            None
        } else {
            Some(self.flush_ns)
        }
    }

    /// Two pipelined waves iff the backlog's predicted build time exceeds a flush.
    pub fn should_pipeline(&self, queued_batches: u64) -> bool {
        if queued_batches <= 1 {
            return false;
        }
        match (
            self.predicted_apply_ns(queued_batches),
            self.flush_estimate_ns(),
        ) {
            (Some(apply), Some(flush)) => apply > flush,
            _ => false,
        }
    }

    /// `k`: 1 or 2.
    pub fn waves(&self, queued_batches: u64) -> u64 {
        if self.should_pipeline(queued_batches) {
            2
        } else {
            1
        }
    }
}

/// FNV-1a 64 (Fowler, Noll, Vo; IETF draft-eastlake-fnv-21 §2: offset basis and prime).
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv(mut h: u64, bytes: &[u8]) -> u64 {
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

const HEADER: usize = 32;
const CHECKED: usize = 24;
const KIND_ENTRY: u32 = 1;
const KIND_SEAL: u32 = 2;

fn frame_check(prev: u64, header: &[u8], payload: &[u8]) -> u64 {
    fnv(fnv(fnv(FNV_OFFSET, &prev.to_le_bytes()), header), payload)
}

fn le_u32(b: &[u8], at: usize) -> Option<u32> {
    let end = at.checked_add(4)?;
    Some(u32::from_le_bytes(b.get(at..end)?.try_into().ok()?))
}

fn le_u64(b: &[u8], at: usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    Some(u64::from_le_bytes(b.get(at..end)?.try_into().ok()?))
}

fn to_usize(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| LimboError::IntegerOverflow)
}

fn to_u64(v: usize) -> Result<u64> {
    u64::try_from(v).map_err(|_| LimboError::IntegerOverflow)
}

/// One frame parsed from a segment.
struct Frame<'a> {
    kind: u32,
    pos: u64,
    hlc: u64,
    check: u64,
    payload: &'a [u8],
    end: usize,
}

/// Parses the frame at `at` chained to `prev`; `None` ends the readable prefix.
fn parse_frame(bytes: &[u8], at: usize, prev: u64) -> Option<Frame<'_>> {
    let header_end = at.checked_add(HEADER)?;
    let header = bytes.get(at..header_end)?;
    let len = usize::try_from(le_u32(header, 0)?).ok()?;
    let kind = le_u32(header, 4)?;
    let pos = le_u64(header, 8)?;
    let hlc = le_u64(header, 16)?;
    let check = le_u64(header, CHECKED)?;
    let end = header_end.checked_add(len)?;
    let payload = bytes.get(header_end..end)?;
    if (kind != KIND_ENTRY && kind != KIND_SEAL)
        || frame_check(prev, header.get(..CHECKED)?, payload) != check
    {
        return None;
    }
    Some(Frame {
        kind,
        pos,
        hlc,
        check,
        payload,
        end,
    })
}

fn push_frame(out: &mut Vec<u8>, kind: u32, pos: u64, hlc: u64, payload: &[u8]) -> Result<()> {
    let len = u32::try_from(payload.len()).map_err(|_| LimboError::TooBig)?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&kind.to_le_bytes());
    out.extend_from_slice(&pos.to_le_bytes());
    out.extend_from_slice(&hlc.to_le_bytes());
    out.extend_from_slice(&[0u8; 8]);
    out.extend_from_slice(payload);
    Ok(())
}

/// Fills the checks of the frames in `wave`, chained from `chain`: the last check.
fn seal_checks(wave: &mut [u8], mut chain: u64) -> Result<u64> {
    let mut at = 0usize;
    while at < wave.len() {
        let header_end = at.checked_add(HEADER).ok_or(LimboError::IntegerOverflow)?;
        let len = wave
            .get(at..header_end)
            .and_then(|h| le_u32(h, 0))
            .ok_or(LimboError::IntegerOverflow)?;
        let end = header_end
            .checked_add(usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?)
            .ok_or(LimboError::IntegerOverflow)?;
        let check = {
            let header = wave
                .get(at..at.saturating_add(CHECKED))
                .ok_or(LimboError::IntegerOverflow)?;
            let payload = wave
                .get(header_end..end)
                .ok_or(LimboError::IntegerOverflow)?;
            frame_check(chain, header, payload)
        };
        wave.get_mut(at.saturating_add(CHECKED)..header_end)
            .ok_or(LimboError::IntegerOverflow)?
            .copy_from_slice(&check.to_le_bytes());
        chain = check;
        at = end;
    }
    Ok(chain)
}

/// The byte length of the first `frames` frames of `staged`.
fn prefix_bytes(staged: &[u8], frames: u64) -> Result<usize> {
    let mut at = 0usize;
    let mut left = frames;
    while left > 0 && at < staged.len() {
        let len = le_u32(staged, at).ok_or(LimboError::IntegerOverflow)?;
        at = at
            .checked_add(HEADER)
            .and_then(|a| a.checked_add(usize::try_from(len).ok()?))
            .ok_or(LimboError::IntegerOverflow)?;
        left = left.saturating_sub(1);
    }
    Ok(at)
}

/// What one segment holds: its bytes and its first and last entry (0: none).
#[derive(Clone, Copy, Debug, Default)]
struct Segment {
    len: u64,
    first: u64,
    last: u64,
}

impl Segment {
    fn holds(&self) -> bool {
        self.first != 0
    }
}

/// A loglet's lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Open,
    /// Refusing appends while what was appended through `at` becomes durable.
    Sealing {
        at: u64,
    },
    Sealed {
        at: u64,
    },
    /// A flush failed: what the disk holds past `durable` is unknown, so everything is refused.
    Failed,
}

struct LogletState {
    phase: Phase,
    next_pos: u64,
    last_hlc: u64,
    /// Encoded frames, checks unfilled, that no wave has taken.
    staged: Vec<u8>,
    staged_frames: u64,
    staged_first: u64,
    /// A finished wave's buffer, kept for the next.
    spare: Vec<u8>,
    /// Waves between taking frames and their flush's end.
    flushers: u64,
    /// The durable prefix: every wave through here has flushed.
    durable: u64,
    /// Waves flushed ahead of an earlier one still flushing: `(first, last)`.
    finished_early: Vec<(u64, u64)>,
    active: usize,
    segments: [Segment; 2],
    chain: u64,
    law: AdaptiveWaveLaw,
}

impl LogletState {
    fn segment(&self, turn: usize) -> Result<&Segment> {
        self.segments.get(turn).ok_or(LimboError::IntegerOverflow)
    }

    fn segment_mut(&mut self, turn: usize) -> Result<&mut Segment> {
        self.segments
            .get_mut(turn)
            .ok_or(LimboError::IntegerOverflow)
    }

    fn refuse_unless_open(&self) -> Result<()> {
        match self.phase {
            Phase::Open => Ok(()),
            Phase::Sealing { .. } | Phase::Sealed { .. } => Err(LimboError::ReadOnly),
            Phase::Failed => Err(failed()),
        }
    }

    /// A wave `(first, last)` flushed: the durable prefix grows over it and any wave it unblocks.
    fn finish_wave(&mut self, first: u64, last: u64) {
        if first != self.durable.saturating_add(1) {
            self.finished_early.push((first, last));
            return;
        }
        self.durable = last;
        while let Some(i) = self
            .finished_early
            .iter()
            .position(|(f, _)| *f == self.durable.saturating_add(1))
        {
            let (_, l) = self.finished_early.swap_remove(i);
            self.durable = l;
        }
    }
}

fn failed() -> LimboError {
    LimboError::InternalError("loglet: an earlier flush failed; nothing more is taken".into())
}

/// A wave taken for flushing: its frames, where they go and which positions they hold.
struct Wave {
    bytes: Vec<u8>,
    turn: usize,
    offset: u64,
    first: u64,
    last: u64,
}

/// A local loglet: lane `lane`'s two redo files of a [`Disk`], written in flush waves whose
/// size [`AdaptiveWaveLaw`] sets. Appends stage frames in memory, bounded by `staging_bytes`;
/// a caller awaiting durability flushes the staged frames itself when no wave holds them (group
/// commit) and otherwise parks until the wave that does ends.
pub struct Loglet<'d> {
    disk: &'d dyn Disk,
    lane: usize,
    staging_bytes: u64,
    state: Mutex<LogletState>,
    flushed: Condvar,
    durable: AtomicU64,
    materialized: AtomicU64,
}

impl<'d> Loglet<'d> {
    /// Opens lane `lane`'s loglet, recovering every frame of each segment's readable prefix and
    /// cutting what follows it (a torn or never-flushed tail).
    pub fn open(disk: &'d dyn Disk, lane: usize, staging_bytes: u64) -> Result<Self> {
        let mut scans = Vec::with_capacity(2);
        for turn in 0..2 {
            let bytes = read_file(disk, File::Redo { lane, turn })?;
            let scan = scan_segment(&bytes);
            if to_u64(bytes.len())? > scan.valid {
                disk.truncate(File::Redo { lane, turn }, scan.valid)?;
                disk.sync(File::Redo { lane, turn })?;
            }
            scans.push(scan);
        }
        let (s0, s1) = match scans.as_slice() {
            [s0, s1] => (s0, s1),
            _ => return Err(LimboError::IntegerOverflow),
        };
        let active = usize::from(s1.top() > s0.top());
        let (newest, older) = if active == 1 { (s1, s0) } else { (s0, s1) };
        if older.first != 0 && newest.first != 0 && older.last.checked_add(1) != Some(newest.first)
        {
            return Err(LimboError::Corrupt(format!(
                "loglet lane {lane}: segments hold {}..={} and {}..={}",
                older.first, older.last, newest.first, newest.last
            )));
        }
        let last = newest.last.max(older.last);
        let phase = match newest.sealed {
            Some(at) => Phase::Sealed { at },
            None => Phase::Open,
        };
        let state = LogletState {
            phase,
            next_pos: last.checked_add(1).ok_or(LimboError::IntegerOverflow)?,
            last_hlc: newest.last_hlc.max(older.last_hlc),
            staged: Vec::new(),
            staged_frames: 0,
            staged_first: 0,
            spare: Vec::new(),
            flushers: 0,
            durable: last,
            finished_early: Vec::new(),
            active,
            segments: [s0.segment(), s1.segment()],
            chain: newest.chain,
            law: AdaptiveWaveLaw::new(),
        };
        Ok(Self {
            disk,
            lane,
            staging_bytes,
            state: Mutex::new(state),
            flushed: Condvar::new(),
            durable: AtomicU64::new(last),
            materialized: AtomicU64::new(0),
        })
    }

    /// The flush-wave law as measured so far.
    pub fn law(&self) -> Result<AdaptiveWaveLaw> {
        Ok(self.lock()?.law)
    }

    /// Bytes the loglet's segments hold on disk.
    pub fn disk_bytes(&self) -> Result<u64> {
        let st = self.lock()?;
        Ok(st
            .segments
            .iter()
            .fold(0u64, |acc, s| acc.saturating_add(s.len)))
    }

    fn lock(&self) -> Result<MutexGuard<'_, LogletState>> {
        self.state
            .lock()
            .map_err(|_| LimboError::InternalError("loglet: state lock poisoned".into()))
    }

    fn file(&self, turn: usize) -> File {
        File::Redo {
            lane: self.lane,
            turn,
        }
    }

    /// Takes the next wave of staged frames when the law lets another flusher start.
    fn take_wave(&self, st: &mut LogletState) -> Result<Option<Wave>> {
        if st.staged_frames == 0 {
            return Ok(None);
        }
        let k = st.law.waves(st.staged_frames);
        if st.flushers >= k {
            return Ok(None);
        }
        let frames = if k == 2 && st.flushers == 0 {
            st.staged_frames.div_ceil(2)
        } else {
            st.staged_frames
        };
        let mut bytes = if frames == st.staged_frames {
            let mut spare = std::mem::take(&mut st.spare);
            spare.clear();
            std::mem::replace(&mut st.staged, spare)
        } else {
            let cut = prefix_bytes(&st.staged, frames)?;
            let tail = st.staged.split_off(cut);
            std::mem::replace(&mut st.staged, tail)
        };
        let started = Instant::now();
        st.chain = seal_checks(&mut bytes, st.chain)?;
        let apply_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        st.law.observe_cohort(frames, apply_ns);
        let first = st.staged_first;
        let last = first
            .checked_add(frames.saturating_sub(1))
            .ok_or(LimboError::IntegerOverflow)?;
        st.staged_frames = st.staged_frames.saturating_sub(frames);
        st.staged_first = last.saturating_add(1);
        let turn = st.active;
        let seg = st.segment_mut(turn)?;
        let offset = seg.len;
        seg.len = seg
            .len
            .checked_add(to_u64(bytes.len())?)
            .ok_or(LimboError::IntegerOverflow)?;
        if seg.first == 0 {
            seg.first = first;
        }
        seg.last = last;
        st.flushers = st.flushers.saturating_add(1);
        Ok(Some(Wave {
            bytes,
            turn,
            offset,
            first,
            last,
        }))
    }

    /// Writes and flushes `wave` outside the lock, then ends the flush before waking anyone.
    fn flush_wave<'g>(
        &'g self,
        guard: MutexGuard<'g, LogletState>,
        wave: Wave,
    ) -> Result<MutexGuard<'g, LogletState>> {
        drop(guard);
        let started = Instant::now();
        let wrote = self
            .disk
            .write_sync(self.file(wave.turn), wave.offset, &wave.bytes);
        let flush_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let mut st = self.lock()?;
        st.flushers = st.flushers.saturating_sub(1);
        match wrote {
            Ok(()) => {
                st.finish_wave(wave.first, wave.last);
                st.law.observe_flush(flush_ns);
                if st.spare.capacity() < wave.bytes.capacity() {
                    st.spare = wave.bytes;
                }
                self.durable.store(st.durable, Ordering::Release);
                self.flushed.notify_all();
                Ok(st)
            }
            Err(e) => {
                st.phase = Phase::Failed;
                self.flushed.notify_all();
                Err(e)
            }
        }
    }

    /// Waits until `want` is durable, leading a wave whenever one may start. With no deadline it
    /// waits only while another flusher's wave is in flight, which that wave's write and sync
    /// end, landing it or failing the loglet.
    fn wait_durable(&self, want: u64, deadline: Option<Instant>) -> Result<()> {
        if self.durable.load(Ordering::Acquire) >= want {
            return Ok(());
        }
        let mut st = self.lock()?;
        loop {
            if st.durable >= want {
                return Ok(());
            }
            if st.phase == Phase::Failed {
                return Err(failed());
            }
            if want >= st.next_pos {
                return Err(LimboError::InvalidArgument(format!(
                    "loglet: position {want} was never appended"
                )));
            }
            let taken = match self.take_wave(&mut st) {
                Ok(taken) => taken,
                Err(e) => {
                    st.phase = Phase::Failed;
                    self.flushed.notify_all();
                    return Err(e);
                }
            };
            if let Some(wave) = taken {
                st = self.flush_wave(st, wave)?;
                continue;
            }
            st = match deadline {
                None => self
                    .flushed
                    .wait(st)
                    .map_err(|_| LimboError::InternalError("loglet: state lock poisoned".into()))?,
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(LimboError::Busy);
                    }
                    self.flushed
                        .wait_timeout(st, left)
                        .map_err(|_| {
                            LimboError::InternalError("loglet: state lock poisoned".into())
                        })?
                        .0
                }
            };
        }
    }
}

/// What a segment's readable prefix holds.
struct Scan {
    valid: u64,
    first: u64,
    last: u64,
    last_hlc: u64,
    chain: u64,
    sealed: Option<u64>,
}

impl Scan {
    /// The highest position any frame names, a seal's included: the newer segment's is higher.
    fn top(&self) -> u64 {
        self.sealed
            .map_or(self.last, |at| at.saturating_add(1))
            .max(self.last)
    }

    fn segment(&self) -> Segment {
        Segment {
            len: self.valid,
            first: self.first,
            last: self.last,
        }
    }
}

fn read_file(disk: &dyn Disk, file: File) -> Result<Vec<u8>> {
    let len = to_usize(disk.len(file)?)?;
    let mut bytes = vec![0u8; len];
    let got = disk.read_at(file, 0, &mut bytes)?;
    bytes.truncate(got);
    Ok(bytes)
}

fn scan_segment(bytes: &[u8]) -> Scan {
    let mut scan = Scan {
        valid: 0,
        first: 0,
        last: 0,
        last_hlc: 0,
        chain: 0,
        sealed: None,
    };
    let mut at = 0usize;
    while let Some(frame) = parse_frame(bytes, at, scan.chain) {
        if scan.sealed.is_some() {
            break;
        }
        let expected = scan.last.checked_add(1);
        if scan.first != 0 && Some(frame.pos) != expected {
            break;
        }
        match frame.kind {
            KIND_SEAL => scan.sealed = Some(frame.pos.saturating_sub(1)),
            _ => {
                if scan.first == 0 {
                    scan.first = frame.pos;
                }
                scan.last = frame.pos;
                scan.last_hlc = frame.hlc;
            }
        }
        scan.chain = frame.check;
        scan.valid = u64::try_from(frame.end).unwrap_or(scan.valid);
        at = frame.end;
    }
    scan
}

fn records_of(bytes: &[u8], after: u64, through: u64, out: &mut Vec<LogRecord>) {
    let mut at = 0usize;
    let mut chain = 0u64;
    while let Some(frame) = parse_frame(bytes, at, chain) {
        if frame.kind == KIND_ENTRY && frame.pos > after && frame.pos <= through {
            out.push(LogRecord {
                pos: LogPos(frame.pos),
                hlc_ts: frame.hlc,
                payload: frame.payload.to_vec(),
            });
        }
        chain = frame.check;
        at = frame.end;
    }
}

impl VirtualLog for Loglet<'_> {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        let mut st = self.lock()?;
        st.refuse_unless_open()?;
        if hlc_ts <= st.last_hlc {
            return Err(LimboError::InvalidArgument(format!(
                "loglet: hlc {hlc_ts} does not follow {}",
                st.last_hlc
            )));
        }
        let grown = to_u64(st.staged.len())?
            .checked_add(to_u64(HEADER)?)
            .and_then(|n| n.checked_add(u64::try_from(payload.len()).ok()?))
            .ok_or(LimboError::IntegerOverflow)?;
        if grown > self.staging_bytes {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "loglet staging",
                asked: grown.saturating_sub(to_u64(st.staged.len())?),
                held: to_u64(st.staged.len())?,
                limit: self.staging_bytes,
            })));
        }
        let pos = st.next_pos;
        push_frame(&mut st.staged, KIND_ENTRY, pos, hlc_ts, payload)?;
        if st.staged_frames == 0 {
            st.staged_first = pos;
        }
        st.staged_frames = st.staged_frames.saturating_add(1);
        st.next_pos = pos.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        st.last_hlc = hlc_ts;
        Ok(LogTicket::new(LogPos(pos)))
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        self.wait_durable(ticket.local, Some(deadline))?;
        Ok(LogPos(ticket.local))
    }

    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()> {
        let p = materialized_durable_pos.0;
        let mut st = self.lock()?;
        if p > st.durable {
            return Err(LimboError::InvalidArgument(format!(
                "loglet: compaction through {p} passes the durable {}",
                st.durable
            )));
        }
        let fence = self.materialized.load(Ordering::Acquire);
        if p > fence {
            return Err(LimboError::InvalidArgument(format!(
                "loglet: compaction through {p} passes the materialized {fence}"
            )));
        }
        let active = st.active;
        let older = active ^ 1;
        let newest = *st.segment(active)?;
        let old = *st.segment(older)?;
        if old.holds() && old.last <= p && newest.holds() && newest.first <= st.durable {
            self.disk.truncate(self.file(older), 0)?;
            self.disk.sync(self.file(older))?;
            *st.segment_mut(older)? = Segment::default();
        }
        let old = *st.segment(older)?;
        if !old.holds() && old.len == 0 && newest.holds() && newest.last <= p && st.flushers == 0 {
            st.active = older;
            st.chain = 0;
        }
        Ok(())
    }

    fn durable_pos(&self) -> LogPos {
        LogPos(self.durable.load(Ordering::Acquire))
    }

    fn seal_for_reconfig(&self) -> Result<LogPos> {
        let at = {
            let mut st = self.lock()?;
            match st.phase {
                Phase::Sealed { at } => return Ok(LogPos(at)),
                Phase::Sealing { at } => at,
                Phase::Failed => return Err(failed()),
                Phase::Open => {
                    let at = st.next_pos.saturating_sub(1);
                    st.phase = Phase::Sealing { at };
                    at
                }
            }
        };
        self.wait_durable(at, None)?;
        let mut st = self.lock()?;
        if let Phase::Sealed { at } = st.phase {
            return Ok(LogPos(at));
        }
        let mut frame = Vec::with_capacity(HEADER);
        push_frame(
            &mut frame,
            KIND_SEAL,
            at.saturating_add(1),
            st.last_hlc,
            &[],
        )?;
        st.chain = seal_checks(&mut frame, st.chain)?;
        let turn = st.active;
        let offset = st.segment(turn)?.len;
        if let Err(e) = self.disk.write_sync(self.file(turn), offset, &frame) {
            st.phase = Phase::Failed;
            return Err(e);
        }
        let seg = st.segment_mut(turn)?;
        seg.len = seg
            .len
            .checked_add(to_u64(frame.len())?)
            .ok_or(LimboError::IntegerOverflow)?;
        st.phase = Phase::Sealed { at };
        Ok(LogPos(at))
    }

    fn note_materialized(&self, pos: LogPos) {
        let durable = self.durable.load(Ordering::Acquire);
        self.materialized
            .fetch_max(pos.0.min(durable), Ordering::AcqRel);
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        let through = self.durable.load(Ordering::Acquire);
        let mut out = Vec::new();
        for turn in 0..2 {
            let bytes = read_file(self.disk, self.file(turn))?;
            records_of(&bytes, after.0, through, &mut out);
        }
        out.sort_by_key(|r| r.pos);
        Ok(out)
    }

    fn last_hlc(&self) -> Result<u64> {
        Ok(self.lock()?.last_hlc)
    }
}

/// A loglet installed in a chain and the global position just before its first entry.
struct Link<'l> {
    base: u64,
    log: &'l dyn VirtualLog,
}

/// Loglets chained by reconfiguration: each sealed at its last position `L`, the next serving
/// `L + 1` on (Delos's virtual log). Appends take one atomic load to find the active loglet; the
/// reconfiguration lock is taken only by a reconfiguration and by an append its seal refused.
pub struct VirtualLogChain<'l> {
    links: Box<[OnceLock<Link<'l>>]>,
    active: AtomicUsize,
    materialized: AtomicU64,
    reconfig: Mutex<()>,
}

impl<'l> VirtualLogChain<'l> {
    /// A chain starting at `first`, room for `capacity` loglets over its life (the caller's
    /// bound on reconfigurations).
    pub fn new(first: &'l dyn VirtualLog, capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(LimboError::InvalidArgument(
                "virtual log: a chain needs room for a loglet".into(),
            ));
        }
        let links: Box<[OnceLock<Link<'l>>]> = (0..capacity).map(|_| OnceLock::new()).collect();
        links
            .first()
            .ok_or(LimboError::IntegerOverflow)?
            .set(Link {
                base: 0,
                log: first,
            })
            .map_err(|_| LimboError::InternalError("virtual log: first link set".into()))?;
        Ok(Self {
            links,
            active: AtomicUsize::new(0),
            materialized: AtomicU64::new(0),
            reconfig: Mutex::new(()),
        })
    }

    fn link(&self, i: usize) -> Result<&Link<'l>> {
        self.links
            .get(i)
            .and_then(OnceLock::get)
            .ok_or_else(|| LimboError::InternalError(format!("virtual log: no loglet {i}")))
    }

    fn installed(&self) -> impl Iterator<Item = &Link<'l>> {
        self.links.iter().map_while(OnceLock::get)
    }

    /// Seals the active loglet at `L` and makes `next`, which must be empty, serve `L + 1` on.
    pub fn reconfigure(&self, next: &'l dyn VirtualLog) -> Result<LogPos> {
        let _held = self
            .reconfig
            .lock()
            .map_err(|_| LimboError::InternalError("virtual log: reconfig lock".into()))?;
        if next.durable_pos() != LogPos(0) {
            return Err(LimboError::InvalidArgument(
                "virtual log: the next loglet already holds entries".into(),
            ));
        }
        let i = self.active.load(Ordering::Acquire);
        let to = i.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let slot = self.links.get(to).ok_or(LimboError::TooBig)?;
        let cur = self.link(i)?;
        let sealed = cur.log.seal_for_reconfig()?;
        let base = cur
            .base
            .checked_add(sealed.0)
            .ok_or(LimboError::IntegerOverflow)?;
        slot.set(Link { base, log: next })
            .map_err(|_| LimboError::InternalError("virtual log: link set twice".into()))?;
        self.active.store(to, Ordering::Release);
        Ok(LogPos(base))
    }

    fn append_to(&self, i: usize, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        let link = self.link(i)?;
        let t = link.log.append(payload, hlc_ts)?;
        Ok(LogTicket::for_segment(
            i,
            t.local,
            link.base
                .checked_add(t.local)
                .ok_or(LimboError::IntegerOverflow)?,
        ))
    }
}

impl VirtualLog for VirtualLogChain<'_> {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        let i = self.active.load(Ordering::Acquire);
        match self.append_to(i, payload, hlc_ts) {
            Err(LimboError::ReadOnly) => {
                let _settled = self
                    .reconfig
                    .lock()
                    .map_err(|_| LimboError::InternalError("virtual log: reconfig lock".into()))?;
                let now = self.active.load(Ordering::Acquire);
                if now == i {
                    return Err(LimboError::ReadOnly);
                }
                self.append_to(now, payload, hlc_ts)
            }
            other => other,
        }
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        let link = self.link(ticket.segment())?;
        let local = link
            .log
            .await_durable(LogTicket::new(LogPos(ticket.local)), deadline)?;
        link.base
            .checked_add(local.0)
            .map(LogPos)
            .ok_or(LimboError::IntegerOverflow)
    }

    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()> {
        let p = materialized_durable_pos.0;
        let fence = self.materialized.load(Ordering::Acquire);
        if p > fence {
            return Err(LimboError::InvalidArgument(format!(
                "virtual log: compaction through {p} passes the materialized {fence}"
            )));
        }
        for link in self.installed() {
            let local = p.saturating_sub(link.base).min(link.log.durable_pos().0);
            if local > 0 {
                link.log.compact_through(LogPos(local))?;
            }
        }
        Ok(())
    }

    fn durable_pos(&self) -> LogPos {
        let i = self.active.load(Ordering::Acquire);
        match self.link(i) {
            Ok(link) => LogPos(link.base.saturating_add(link.log.durable_pos().0)),
            Err(_) => LogPos(0),
        }
    }

    fn seal_for_reconfig(&self) -> Result<LogPos> {
        let _held = self
            .reconfig
            .lock()
            .map_err(|_| LimboError::InternalError("virtual log: reconfig lock".into()))?;
        let link = self.link(self.active.load(Ordering::Acquire))?;
        let sealed = link.log.seal_for_reconfig()?;
        link.base
            .checked_add(sealed.0)
            .map(LogPos)
            .ok_or(LimboError::IntegerOverflow)
    }

    fn note_materialized(&self, pos: LogPos) {
        let durable = self.durable_pos().0;
        let p = pos.0.min(durable);
        self.materialized.fetch_max(p, Ordering::AcqRel);
        for link in self.installed() {
            link.log
                .note_materialized(LogPos(p.saturating_sub(link.base)));
        }
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        for link in self.installed() {
            for mut r in link
                .log
                .read_durable(LogPos(after.0.saturating_sub(link.base)))?
            {
                r.pos = LogPos(
                    link.base
                        .checked_add(r.pos.0)
                        .ok_or(LimboError::IntegerOverflow)?,
                );
                if r.pos > after {
                    out.push(r);
                }
            }
        }
        Ok(out)
    }

    /// The highest of every installed loglet's: a reconfiguration's next loglet starts empty.
    fn last_hlc(&self) -> Result<u64> {
        let mut top = 0u64;
        for link in self.installed() {
            top = top.max(link.log.last_hlc()?);
        }
        Ok(top)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_ticket_disambiguates_segment_bound_and_unbound_tickets() {
        let unbound = LogTicket::new(LogPos(7));
        assert_eq!(unbound.pos(), LogPos(7));
        assert_eq!(unbound.segment(), 0);
        assert_eq!(unbound.bound_segment(), None);
        assert_eq!(unbound.local_pos(), 7);

        let seg0 = LogTicket::for_segment(0, 7, 7);
        let seg1 = LogTicket::for_segment(1, 1, 7);
        assert_eq!(seg0.pos(), LogPos(7));
        assert_eq!(seg0.segment(), 0);
        assert_eq!(seg0.bound_segment(), Some(0));
        assert_eq!(seg0.local_pos(), 7);

        assert_eq!(seg1.pos(), LogPos(7));
        assert_eq!(seg1.segment(), 1);
        assert_eq!(seg1.bound_segment(), Some(1));
        assert_eq!(seg1.local_pos(), 1);

        assert_ne!(seg0, seg1);
        assert_ne!(seg0, unbound);
    }
}
