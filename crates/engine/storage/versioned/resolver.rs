//! Core-pinned sharded lock-free [`ResolverShard`], [`ResolverCluster`], decentralized
//! [`HlcClock`], and Alhomssi-Leis O(1) [`CommitBatchHeader`] (`docs/CONCURRENCY_DESIGN.md`,
//! Phase 3 Items 3.1 & 3.2).
//!
//! - [`EventBell`] provides 100% event-driven wakeups with zero polling, zero sleep loops, and
//!   zero lock acquisition on the hot path when no waiter is parked.
//! - [`CommitBatchHeader`] is 128-byte aligned and exposes an entire transaction or batch (1 to
//!   50,000+ rows) atomically in O(1) time by flipping one `AtomicU64`.
//! - [`HlcClock`] implements a lock-free monotonic Hybrid Logical Clock `(physical_us: 48b,
//!   logical: 16b)` with Kulkarni's receive rule (`observe`).
//! - [`ResolverShard`] is single-owner, zero-mutex, and zero-`Arc`: an iterative AVL
//!   [`IntervalArena`] stores `(prefix_u64, KeyLoc)` without per-commit `Vec<u8>` allocations,
//!   a bounded [`FixedRing`] prunes expired history as `oldest_active_snap` advances (escalating
//!   excess windows to per-table/global watermarks under byte-budget pressure with zero false
//!   commits), and a fixed-size O(1)-KiB [`HotKeySketch`] tracks per-key conflict EWMA.
//! - [`BoundedMpscRing`] is a 100% safe-Rust lock-free bounded Vyukov MPSC ring backed by atomic
//!   slot storage and [`EventBell`] backpressure.
//! - [`ResolverCluster`] routes single-shard transactions in 1 hop with zero cross-shard
//!   coordination and validates multi-shard transactions in parallel with atomic abort across all
//!   touched shards (zero leaked timestamps on partial conflict).

use super::commit_envelope::{
    key_prefix_u64, CommitEnvelope, EnvelopeSlabPool, EnvelopeSlice, SlabSliceRef,
};
use crate::error::LimboError;
use crate::storage::MachineProfile;
use crate::sync::atomic::{
    self, AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use crate::sync::Arc;
use crate::Result;
use smallvec::SmallVec;
use std::cmp::Ordering as CmpOrdering;
use std::hash::Hasher;
use std::mem::size_of;
use std::ops::RangeInclusive;
use std::thread::{self, JoinHandle};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Raw state word in [`CommitBatchHeader`] indicating an in-flight batch.
pub const BATCH_STATE_IN_FLIGHT: u64 = 0;

/// Raw state word in [`CommitBatchHeader`] indicating an aborted batch.
pub const BATCH_STATE_ABORTED: u64 = u64::MAX;

/// Sentinel index for absent links inside [`IntervalArena`].
const NO_NODE: u32 = u32::MAX;

/// Maximum iterative traversal stack depth for an AVL tree up to `u32::MAX` nodes
/// (`h < 1.4404 * log2(2^32 + 2) < 47`; 64 provides strict headroom with zero recursion).
const MAX_AVL_STACK: usize = 64;

/// High bit of `usize` used for modular signed-difference tests without narrowing/wrapping casts.
const USIZE_SIGN_BIT: usize = 1usize.rotate_right(1);

/// RFC 6298 §2.3 EWMA smoothing shift (`alpha = 1/8 = 2^-3`).
const EWMA_SHIFT: u32 = 3;

/// Fixed-point unit added per conflict event in [`HotKeySketch`] (`2^8 = 256`).
const EWMA_UNIT: u32 = 1u32.wrapping_shl(8);

/// Independent second seed (2^64 / phi) for Kirsch-Mitzenmacher (ESA 2006) double hashing.
const SKETCH_SEED_2: u64 = 0x9E37_79B9_7F4A_7C15;

/// Bit width of the logical counter in [`HlcTimestamp`] (`11` bits => `0..=2_047` causal ticks
/// per microsecond, giving `53` bits of Unix-epoch microseconds through year 2255 AD).
const HLC_LOGICAL_BITS: u32 = 11;

/// Mask extracting the 11-bit logical counter from a packed [`HlcTimestamp`].
const HLC_LOGICAL_MASK: u64 = (1u64.wrapping_shl(HLC_LOGICAL_BITS)).saturating_sub(1);

/// Cache-line-isolated `AtomicUsize` preventing false sharing across 64 B x86_64 spatial
/// prefetch pairs and 128 B Apple Silicon L1/L2 lines.
#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

impl PaddedAtomicUsize {
    const fn new(v: usize) -> Self {
        Self(AtomicUsize::new(v))
    }
}

/// Event-driven wakeup bell with zero lock acquisition when no waiter is parked.
///
/// Hot-path [`EventBell::ring_all`] and [`EventBell::ring_one`] execute one `Release` fetch-add,
/// a `SeqCst` fence, and a relaxed load of `waiters`, avoiding `park_lock` completely unless at
/// least one thread is genuinely parked.
pub struct EventBell {
    epoch: AtomicU64,
    waiters: AtomicUsize,
    park_lock: parking_lot::Mutex<()>,
    park_cv: parking_lot::Condvar,
}

impl EventBell {
    /// Creates a new un-rung bell at epoch `0`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            waiters: AtomicUsize::new(0),
            park_lock: parking_lot::const_mutex(()),
            park_cv: parking_lot::Condvar::new(),
        }
    }

    /// Current monotonic ring epoch.
    #[inline]
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Number of threads currently parked waiting on this bell.
    #[inline]
    #[must_use]
    pub fn waiter_count(&self) -> usize {
        self.waiters.load(Ordering::Acquire)
    }

    /// Advances the ring epoch and wakes all currently parked waiters.
    #[inline]
    pub fn ring_all(&self) -> u64 {
        let next = self.epoch.fetch_add(1, Ordering::Release).wrapping_add(1);
        atomic::fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::Relaxed) != 0 {
            let _guard = self.park_lock.lock();
            self.park_cv.notify_all();
        }
        next
    }

    /// Advances the ring epoch and wakes one currently parked waiter.
    #[inline]
    pub fn ring_one(&self) -> u64 {
        let next = self.epoch.fetch_add(1, Ordering::Release).wrapping_add(1);
        atomic::fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::Relaxed) != 0 {
            let _guard = self.park_lock.lock();
            self.park_cv.notify_one();
        }
        next
    }

    /// Blocks event-driven until the bell's epoch moves past `seen_epoch`.
    pub fn wait_since(&self, seen_epoch: u64) -> u64 {
        let cur = self.epoch.load(Ordering::Acquire);
        if cur != seen_epoch {
            return cur;
        }
        let mut guard = self.park_lock.lock();
        self.waiters.fetch_add(1, Ordering::Relaxed);
        atomic::fence(Ordering::SeqCst);
        let observed = loop {
            let now = self.epoch.load(Ordering::Acquire);
            if now != seen_epoch {
                break now;
            }
            self.park_cv.wait(&mut guard);
        };
        self.waiters.fetch_sub(1, Ordering::Relaxed);
        observed
    }

    /// Blocks event-driven until the bell's epoch moves past `seen_epoch` or `deadline` expires.
    /// Returns `Some(new_epoch)` if rung, or `None` on deadline expiry.
    pub fn wait_until(&self, seen_epoch: u64, deadline: Instant) -> Option<u64> {
        let cur = self.epoch.load(Ordering::Acquire);
        if cur != seen_epoch {
            return Some(cur);
        }
        if Instant::now() >= deadline {
            return None;
        }
        let mut guard = self.park_lock.lock();
        self.waiters.fetch_add(1, Ordering::Relaxed);
        atomic::fence(Ordering::SeqCst);
        let observed = loop {
            let now = self.epoch.load(Ordering::Acquire);
            if now != seen_epoch {
                break Some(now);
            }
            let timed_out = self.park_cv.wait_until(&mut guard, deadline).timed_out();
            if timed_out {
                let final_epoch = self.epoch.load(Ordering::Acquire);
                if final_epoch != seen_epoch {
                    break Some(final_epoch);
                }
                break None;
            }
        };
        self.waiters.fetch_sub(1, Ordering::Relaxed);
        observed
    }
}

impl Default for EventBell {
    fn default() -> Self {
        Self::new()
    }
}

/// Explicit visibility lifecycle of a [`CommitBatchHeader`] (`no-implicit-states`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchVisibility {
    InFlight,
    Committed(u64),
    Aborted,
}

/// O(1) commit publication header (Alhomssi & Leis, PVLDB 2023; `docs/CONCURRENCY_DESIGN.md`
/// Item 3.2).
///
/// Aligned to 128 bytes to prevent false sharing across both 64 B x86_64 spatial prefetch pairs
/// and 128 B Apple Silicon cache lines. Flipping `state` once exposes all materialized rows
/// belonging to the batch atomically in O(1) time without revisiting each row.
#[repr(align(128))]
pub struct CommitBatchHeader {
    /// `0` = `InFlight`, `u64::MAX` = `Aborted`, `1..u64::MAX` = `Committed(hlc_ts)`.
    pub state: AtomicU64,
    pub durable_bell: EventBell,
}

impl CommitBatchHeader {
    /// Creates an in-flight batch header.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: AtomicU64::new(BATCH_STATE_IN_FLIGHT),
            durable_bell: EventBell::new(),
        }
    }

    /// Decodes the current visibility state with one `Acquire` load.
    #[inline]
    #[must_use]
    pub fn visibility(&self) -> BatchVisibility {
        match self.state.load(Ordering::Acquire) {
            BATCH_STATE_IN_FLIGHT => BatchVisibility::InFlight,
            BATCH_STATE_ABORTED => BatchVisibility::Aborted,
            commit_ts => BatchVisibility::Committed(commit_ts),
        }
    }

    /// Returns `true` iff this batch committed at a timestamp `<= snap_ts`.
    #[inline]
    #[must_use]
    pub fn is_visible_to(&self, snap_ts: u64) -> bool {
        match self.visibility() {
            BatchVisibility::Committed(commit_ts) => commit_ts <= snap_ts,
            BatchVisibility::InFlight | BatchVisibility::Aborted => false,
        }
    }

    /// Atomically publishes this batch as committed at `hlc_ts` and rings `durable_bell`.
    ///
    /// Rejects sentinel timestamps (`0` or `u64::MAX`) with [`LimboError::InvalidArgument`] and
    /// rejects duplicate/post-abort transitions with [`LimboError::TxError`].
    pub fn publish_committed(&self, hlc_ts: u64) -> Result<()> {
        if hlc_ts == BATCH_STATE_IN_FLIGHT || hlc_ts == BATCH_STATE_ABORTED {
            return Err(LimboError::InvalidArgument(
                "commit_batch_header: commit timestamp uses reserved sentinel value".into(),
            ));
        }
        self.state
            .compare_exchange(
                BATCH_STATE_IN_FLIGHT,
                hlc_ts,
                Ordering::Release,
                Ordering::Acquire,
            )
            .map_err(|_| {
                LimboError::TxError("commit_batch_header: batch is already settled".into())
            })?;
        let _ = self.durable_bell.ring_all();
        Ok(())
    }

    /// Atomically transitions this batch to `Aborted` and wakes any waiters.
    pub fn publish_aborted(&self) -> Result<()> {
        self.state
            .compare_exchange(
                BATCH_STATE_IN_FLIGHT,
                BATCH_STATE_ABORTED,
                Ordering::Release,
                Ordering::Acquire,
            )
            .map_err(|_| {
                LimboError::TxError("commit_batch_header: batch is already settled".into())
            })?;
        let _ = self.durable_bell.ring_all();
        Ok(())
    }

    /// Blocks event-driven until this batch is either `Committed` or `Aborted`.
    pub fn await_settled(&self) -> BatchVisibility {
        loop {
            let epoch = self.durable_bell.epoch();
            let vis = self.visibility();
            if vis != BatchVisibility::InFlight {
                return vis;
            }
            let _ = self.durable_bell.wait_since(epoch);
        }
    }

    /// Blocks event-driven until this batch settles or `deadline` expires.
    pub fn await_settled_until(&self, deadline: Instant) -> Option<BatchVisibility> {
        loop {
            let epoch = self.durable_bell.epoch();
            let vis = self.visibility();
            if vis != BatchVisibility::InFlight {
                return Some(vis);
            }
            self.durable_bell.wait_until(epoch, deadline)?;
        }
    }
}

impl Default for CommitBatchHeader {
    fn default() -> Self {
        Self::new()
    }
}

/// Monotonic packed Hybrid Logical Clock timestamp `(physical_us: 53b, logical: 11b)`.
///
/// Every valid [`HlcTimestamp`] lies strictly in `1..=(u64::MAX - 2)`, preserving natural `u64`
/// causal ordering while never colliding with `0` (`InFlight`/`Open`), `u64::MAX - 1`
/// (`STATUS_EMPTY`), or `u64::MAX` (`Aborted`/`TS_UNPINNED`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct HlcTimestamp(u64);

impl HlcTimestamp {
    /// Maximum 53-bit physical timestamp in microseconds since Unix epoch (~285 years, through
    /// year 2255 AD).
    pub const MAX_PHYSICAL_US: u64 = 1u64.wrapping_shl(53).saturating_sub(1);
    /// Maximum 11-bit logical counter within one physical microsecond (`2_047`, carrying cleanly
    /// into `physical_us + 1` on increment).
    pub const MAX_LOGICAL: u16 = 0x07FF;
    /// Smallest valid raw timestamp (`physical_us = 0, logical = 1`).
    pub const MIN_RAW: u64 = 1;
    /// Largest valid raw timestamp (`u64::MAX - 2`, excluding reserved sentinels).
    pub const MAX_RAW: u64 = u64::MAX.saturating_sub(2);

    /// Packs `(physical_us, logical)` into a validated [`HlcTimestamp`].
    pub fn pack(physical_us: u64, logical: u16) -> Result<Self> {
        if physical_us > Self::MAX_PHYSICAL_US || logical > Self::MAX_LOGICAL {
            return Err(LimboError::IntegerOverflow);
        }
        let raw = physical_us
            .wrapping_shl(HLC_LOGICAL_BITS)
            .checked_add(u64::from(logical))
            .ok_or(LimboError::IntegerOverflow)?;
        if raw > Self::MAX_RAW {
            return Err(LimboError::IntegerOverflow);
        }
        Self::from_raw(raw)
    }

    /// Validates a raw `u64` into an [`HlcTimestamp`], rejecting reserved sentinels.
    pub fn from_raw(raw: u64) -> Result<Self> {
        if !(Self::MIN_RAW..=Self::MAX_RAW).contains(&raw) {
            return Err(LimboError::InvalidArgument(
                "hlc timestamp outside valid non-sentinel range".into(),
            ));
        }
        Ok(Self(raw))
    }

    #[inline]
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    #[inline]
    #[must_use]
    pub const fn physical_us(self) -> u64 {
        self.0.wrapping_shr(HLC_LOGICAL_BITS)
    }

    #[inline]
    #[must_use]
    pub const fn logical(self) -> u16 {
        let [b0, b1, ..] = self.0.to_le_bytes();
        u16::from_le_bytes([b0, b1]) & Self::MAX_LOGICAL
    }
}

fn hlc_step_logical(l: u64, c: u16) -> Result<HlcTimestamp> {
    if c < HlcTimestamp::MAX_LOGICAL {
        let next_c = c.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        HlcTimestamp::pack(l, next_c)
    } else {
        let next_l = l.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        HlcTimestamp::pack(next_l, 0)
    }
}

/// Lock-free decentralized Hybrid Logical Clock (Kulkarni et al., OPODIS 2014;
/// `docs/CONCURRENCY_DESIGN.md` Item 3.2).
///
/// Aligned to 128 bytes so each shard or coordinator clock sits on its own cache line.
#[repr(align(128))]
pub struct HlcClock {
    last: AtomicU64,
}

impl HlcClock {
    /// Creates a fresh clock at raw state `0` (prior to first tick).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            last: AtomicU64::new(0),
        }
    }

    /// Initializes a clock already advanced to `initial`.
    #[must_use]
    pub const fn at(initial: HlcTimestamp) -> Self {
        Self {
            last: AtomicU64::new(initial.as_u64()),
        }
    }

    /// Returns the most recently issued timestamp, or `None` if no tick has occurred yet.
    #[inline]
    #[must_use]
    pub fn current(&self) -> Option<HlcTimestamp> {
        let raw = self.last.load(Ordering::Acquire);
        if raw == 0 {
            None
        } else {
            HlcTimestamp::from_raw(raw).ok()
        }
    }

    /// Local send/commit rule: returns a strictly monotonic [`HlcTimestamp`] greater than every
    /// prior value issued by this clock, even if `physical_us` stalls or jumps backward.
    pub fn tick(&self, physical_us: u64) -> Result<HlcTimestamp> {
        if physical_us > HlcTimestamp::MAX_PHYSICAL_US {
            return Err(LimboError::IntegerOverflow);
        }
        loop {
            let prev = self.last.load(Ordering::Acquire);
            let next = if prev == 0 {
                if physical_us == 0 {
                    HlcTimestamp::pack(0, 1)?
                } else {
                    HlcTimestamp::pack(physical_us, 0)?
                }
            } else {
                let prev_l = prev.wrapping_shr(HLC_LOGICAL_BITS);
                let prev_c = u16::try_from(prev & HLC_LOGICAL_MASK)
                    .map_err(|_| LimboError::IntegerOverflow)?;
                if physical_us > prev_l {
                    HlcTimestamp::pack(physical_us, 0)?
                } else {
                    hlc_step_logical(prev_l, prev_c)?
                }
            };
            if self
                .last
                .compare_exchange_weak(prev, next.as_u64(), Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(next);
            }
        }
    }

    /// Kulkarni receive rule: advances this clock past both its own prior state and `remote`,
    /// guaranteeing `returned > remote` and `returned > prev` even under arbitrary clock skew.
    pub fn observe(&self, physical_us: u64, remote: HlcTimestamp) -> Result<HlcTimestamp> {
        if physical_us > HlcTimestamp::MAX_PHYSICAL_US {
            return Err(LimboError::IntegerOverflow);
        }
        let rem_l = remote.physical_us();
        let rem_c = remote.logical();
        loop {
            let prev = self.last.load(Ordering::Acquire);
            let prev_l = prev.wrapping_shr(HLC_LOGICAL_BITS);
            let prev_c =
                u16::try_from(prev & HLC_LOGICAL_MASK).map_err(|_| LimboError::IntegerOverflow)?;

            let l_max = prev_l.max(rem_l).max(physical_us);
            let next = if prev != 0 && l_max == prev_l && l_max == rem_l {
                hlc_step_logical(l_max, prev_c.max(rem_c))?
            } else if prev != 0 && l_max == prev_l {
                hlc_step_logical(l_max, prev_c)?
            } else if l_max == rem_l {
                hlc_step_logical(l_max, rem_c)?
            } else if l_max == 0 {
                HlcTimestamp::pack(0, 1)?
            } else {
                HlcTimestamp::pack(l_max, 0)?
            };

            if self
                .last
                .compare_exchange_weak(prev, next.as_u64(), Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(next);
            }
        }
    }

    /// Kulkarni receive rule enforcing a caller-supplied maximum tolerated future clock skew
    /// (`remote.physical_us() - physical_us <= max_skew_us`).
    pub fn observe_bounded(
        &self,
        physical_us: u64,
        remote: HlcTimestamp,
        max_skew_us: u64,
    ) -> Result<HlcTimestamp> {
        let forward_skew = remote.physical_us().saturating_sub(physical_us);
        if forward_skew > max_skew_us {
            return Err(LimboError::InvalidArgument(format!(
                "hlc remote skew {forward_skew}us exceeds configured bound {max_skew_us}us"
            )));
        }
        self.observe(physical_us, remote)
    }

    /// Reads the host wall clock in microseconds since the Unix epoch.
    pub fn system_now_us() -> Result<u64> {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| LimboError::InternalError("system clock precedes Unix epoch".into()))?;
        let micros = u64::try_from(dur.as_micros()).map_err(|_| LimboError::IntegerOverflow)?;
        if micros > HlcTimestamp::MAX_PHYSICAL_US {
            return Err(LimboError::IntegerOverflow);
        }
        Ok(micros)
    }

    /// Advances the clock using [`HlcClock::system_now_us`].
    pub fn tick_system(&self) -> Result<HlcTimestamp> {
        self.tick(Self::system_now_us()?)
    }

    /// Runs the Kulkarni receive rule using [`HlcClock::system_now_us`].
    pub fn observe_system(&self, remote: HlcTimestamp) -> Result<HlcTimestamp> {
        self.observe(Self::system_now_us()?, remote)
    }
}

impl Default for HlcClock {
    fn default() -> Self {
        Self::new()
    }
}

/// Validation policy governing which conflict checks a [`ResolverShard`] runs
/// (`docs/CONCURRENCY_DESIGN.md` Item 2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ValidationMode {
    None = 0,
    SnapshotOnly = 1,
    ResolverRange = 2,
    PostgresSsi = 3,
}

impl ValidationMode {
    fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::None),
            1 => Some(Self::SnapshotOnly),
            2 => Some(Self::ResolverRange),
            3 => Some(Self::PostgresSsi),
            _ => None,
        }
    }
}

/// Outcome of conflict validation for one transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolveVerdict {
    CommitAt(u64),
    AbortSerialization,
}

/// Point read recorded by an executing transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadPoint<'a> {
    pub tree: u64,
    pub key: &'a [u8],
}

/// Range scan recorded by an executing transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadSpan<'a> {
    pub tree: u64,
    pub lo: &'a [u8],
    pub hi: &'a [u8],
    pub lo_inclusive: bool,
    pub hi_inclusive: bool,
}

/// Key modified by an executing transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteKey<'a> {
    pub tree: u64,
    pub key: &'a [u8],
}

/// Validation input submitted to a [`ResolverShard`].
#[derive(Clone, Copy, Debug)]
pub struct ResolveRequest<'a> {
    pub txn_id: u64,
    pub snap_ts: u64,
    pub validation: ValidationMode,
    pub read_points: &'a [ReadPoint<'a>],
    pub read_spans: &'a [ReadSpan<'a>],
    pub write_keys: &'a [WriteKey<'a>],
}

/// Fixed-size O(1)-KiB Count-Min EWMA sketch (Cormode & Muthukrishnan, 2005; Kirsch &
/// Mitzenmacher, ESA 2006; RFC 6298 §2.3 EWMA) tracking per-key conflict heat for Phase 4 HDCC
/// promotion without unbounded hash maps.
pub struct HotKeySketch {
    cells: Box<[u32]>,
    depth: usize,
    width: usize,
    mask: usize,
}

impl HotKeySketch {
    /// Allocates a fixed `depth x width` Count-Min sketch (`width` must be a non-zero power of 2).
    pub fn new(depth: usize, width: usize) -> Result<Self> {
        if depth == 0 {
            return Err(LimboError::InvalidArgument(
                "hot_key_sketch: depth must be >= 1".into(),
            ));
        }
        if width == 0 || !width.is_power_of_two() {
            return Err(LimboError::InvalidArgument(
                "hot_key_sketch: width must be a power of two >= 1".into(),
            ));
        }
        let total = depth
            .checked_mul(width)
            .ok_or(LimboError::IntegerOverflow)?;
        let mut cells = Vec::new();
        cells
            .try_reserve_exact(total)
            .map_err(|_| LimboError::OutOfMemory)?;
        cells.resize(total, 0);
        Ok(Self {
            cells: cells.into_boxed_slice(),
            depth,
            width,
            mask: width.saturating_sub(1),
        })
    }

    /// Derives the largest power-of-two `width` whose `depth * width * 4` footprint fits within
    /// `bytes` (zero picked constants).
    pub fn with_byte_budget(bytes: usize, depth: usize) -> Result<Self> {
        if depth == 0 {
            return Err(LimboError::InvalidArgument(
                "hot_key_sketch: depth must be >= 1".into(),
            ));
        }
        let row_bytes = bytes.checked_div(depth).unwrap_or(0);
        let max_cells_per_row = row_bytes.checked_div(size_of::<u32>()).unwrap_or(0);
        if max_cells_per_row == 0 {
            return Err(LimboError::InvalidArgument(
                "hot_key_sketch: byte budget too small for one cell per row".into(),
            ));
        }
        let width = floor_power_of_two(max_cells_per_row);
        Self::new(depth, width)
    }

    fn hash_pair(tree: u64, key: &[u8]) -> (u64, u64) {
        let mut h1 = twox_hash::XxHash3_64::with_seed(0);
        h1.write(&tree.to_le_bytes());
        h1.write(key);
        let mut h2 = twox_hash::XxHash3_64::with_seed(SKETCH_SEED_2);
        h2.write(&tree.to_le_bytes());
        h2.write(key);
        (h1.finish(), h2.finish() | 1)
    }

    #[inline]
    fn cell_index(&self, row: usize, h1: u64, h2: u64) -> Option<usize> {
        let row_u64 = u64::try_from(row).ok()?;
        let col_u64 = h1.wrapping_add(row_u64.wrapping_mul(h2));
        let col = usize::try_from(col_u64 & u64::try_from(self.mask).ok()?).ok()?;
        row.checked_mul(self.width)?.checked_add(col)
    }

    /// Raises the EWMA conflict score of `(tree, key)` using conservative Count-Min updates.
    pub fn record_conflict(&mut self, tree: u64, key: &[u8]) {
        let (h1, h2) = Self::hash_pair(tree, key);
        let mut min_val = u32::MAX;
        for row in 0..self.depth {
            if let Some(idx) = self.cell_index(row, h1, h2) {
                if let Some(&v) = self.cells.get(idx) {
                    min_val = min_val.min(v);
                }
            }
        }
        let decayed = min_val.saturating_sub(min_val.wrapping_shr(EWMA_SHIFT));
        let target = decayed.saturating_add(EWMA_UNIT);
        for row in 0..self.depth {
            if let Some(idx) = self.cell_index(row, h1, h2) {
                if let Some(cell) = self.cells.get_mut(idx) {
                    if *cell < target {
                        *cell = target;
                    }
                }
            }
        }
    }

    /// Cools the EWMA conflict score of `(tree, key)` upon a conflict-free commit.
    pub fn record_commit(&mut self, tree: u64, key: &[u8]) {
        let (h1, h2) = Self::hash_pair(tree, key);
        for row in 0..self.depth {
            if let Some(idx) = self.cell_index(row, h1, h2) {
                if let Some(cell) = self.cells.get_mut(idx) {
                    let drop_by = cell.wrapping_shr(EWMA_SHIFT);
                    if drop_by == 0 && *cell > 0 {
                        *cell = cell.saturating_sub(1);
                    } else {
                        *cell = cell.saturating_sub(drop_by);
                    }
                }
            }
        }
    }

    /// Applies one RFC 6298 decay step (`7/8`) uniformly across the fixed sketch table.
    pub fn decay_all(&mut self) {
        for cell in self.cells.iter_mut() {
            let drop_by = cell.wrapping_shr(EWMA_SHIFT);
            *cell = cell.saturating_sub(drop_by);
        }
    }

    /// Returns the Count-Min EWMA conflict heat estimate for `(tree, key)`.
    #[must_use]
    pub fn estimate(&self, tree: u64, key: &[u8]) -> u32 {
        let (h1, h2) = Self::hash_pair(tree, key);
        let mut min_val = u32::MAX;
        for row in 0..self.depth {
            if let Some(idx) = self.cell_index(row, h1, h2) {
                if let Some(&v) = self.cells.get(idx) {
                    min_val = min_val.min(v);
                }
            }
        }
        if min_val == u32::MAX {
            0
        } else {
            min_val
        }
    }

    /// Exact fixed heap footprint of the sketch backing array in bytes.
    #[inline]
    #[must_use]
    pub const fn memory_bytes(&self) -> usize {
        self.cells.len().saturating_mul(size_of::<u32>())
    }

    #[inline]
    #[must_use]
    pub const fn depth(&self) -> usize {
        self.depth
    }

    #[inline]
    #[must_use]
    pub const fn width(&self) -> usize {
        self.width
    }
}

fn floor_power_of_two(n: usize) -> usize {
    if n <= 1 {
        return 1;
    }
    let shift = usize::BITS
        .saturating_sub(1)
        .saturating_sub(n.leading_zeros());
    1usize.wrapping_shl(shift)
}

/// Pre-allocated fixed-capacity circular FIFO ring with zero steady-state heap allocations.
pub struct FixedRing<T> {
    buf: Box<[T]>,
    head: usize,
    len: usize,
}

impl<T: Copy + Default> FixedRing<T> {
    /// Allocates a bounded circular ring holding at most `capacity` entries (`capacity >= 1`).
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(LimboError::InvalidArgument(
                "fixed_ring: capacity must be >= 1".into(),
            ));
        }
        let mut buf = Vec::new();
        buf.try_reserve_exact(capacity)
            .map_err(|_| LimboError::OutOfMemory)?;
        buf.resize(capacity, T::default());
        Ok(Self {
            buf: buf.into_boxed_slice(),
            head: 0,
            len: 0,
        })
    }

    #[inline]
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    #[must_use]
    pub const fn is_full(&self) -> bool {
        self.len >= self.buf.len()
    }

    /// Pushes `value` if room remains, otherwise returns `Err(value)` without dropping data.
    pub fn try_push(&mut self, value: T) -> std::result::Result<(), T> {
        let cap = self.buf.len();
        if self.len >= cap || cap == 0 {
            return Err(value);
        }
        let tail = self
            .head
            .checked_add(self.len)
            .and_then(|s| s.checked_rem(cap))
            .unwrap_or(0);
        if let Some(slot) = self.buf.get_mut(tail) {
            *slot = value;
            self.len = self.len.saturating_add(1);
            Ok(())
        } else {
            Err(value)
        }
    }

    /// Peeks at the oldest entry in the ring.
    #[inline]
    #[must_use]
    pub fn front(&self) -> Option<&T> {
        if self.len == 0 {
            return None;
        }
        self.buf.get(self.head)
    }

    /// Removes and returns the oldest entry in the ring in O(1).
    pub fn pop_front(&mut self) -> Option<T> {
        let cap = self.buf.len();
        if self.len == 0 || cap == 0 {
            return None;
        }
        let value = *self.buf.get(self.head)?;
        self.head = self
            .head
            .checked_add(1)
            .and_then(|n| n.checked_rem(cap))
            .unwrap_or(0);
        self.len = self.len.saturating_sub(1);
        Some(value)
    }

    /// Exact fixed heap footprint of the ring backing array in bytes.
    #[inline]
    #[must_use]
    pub const fn memory_bytes(&self) -> usize {
        self.buf.len().saturating_mul(size_of::<T>())
    }
}

/// Commit history link recorded in [`ResolverShard`]'s bounded [`FixedRing`] for O(1) eviction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HistoryEntry {
    pub node_idx: u32,
    pub generation: u32,
    pub tree: u64,
    pub commit_ts: u64,
}

/// Explicit byte-bounded resource configuration for one [`ResolverShard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardBudgetConfig {
    pub max_nodes: usize,
    pub history_capacity: usize,
    pub key_slab_bytes: usize,
    pub key_slab_chunks: usize,
    pub max_table_watermarks: usize,
    pub max_staged_intents: usize,
    pub sketch_depth: usize,
    pub sketch_width: usize,
}

impl ShardBudgetConfig {
    /// Derives every shard capacity strictly from the caller's `total_bytes` budget and
    /// `sketch_depth` with zero arbitrary magic counts.
    pub fn from_byte_budget(total_bytes: usize, sketch_depth: usize) -> Result<Self> {
        if sketch_depth == 0 {
            return Err(LimboError::InvalidArgument(
                "shard_budget: sketch_depth must be >= 1".into(),
            ));
        }
        let min_sketch = sketch_depth
            .checked_mul(size_of::<u32>())
            .ok_or(LimboError::IntegerOverflow)?;
        let node_plus_hist = size_of::<IntervalNode>()
            .checked_add(size_of::<HistoryEntry>())
            .ok_or(LimboError::IntegerOverflow)?;
        // Minimum structural footprint: sketch + 2 double-buffered key chunks + 1 node/history +
        // 1 watermark + 1 staged slot.
        let min_slab = size_of::<u64>().saturating_mul(4);
        let min_needed = min_sketch
            .checked_add(node_plus_hist)
            .and_then(|v| v.checked_add(min_slab))
            .and_then(|v| v.checked_add(size_of::<TableWatermark>()))
            .ok_or(LimboError::IntegerOverflow)?;
        if total_bytes < min_needed {
            return Err(LimboError::InvalidArgument(format!(
                "shard_budget: total_bytes ({total_bytes}) below minimum structural size ({min_needed})"
            )));
        }

        // Partition budget strictly by structural fractions derived from total_bytes:
        // 1/8 for Count-Min sketch, 1/2 of remainder for double-buffered key slab, rest for
        // interval nodes, history ring, watermarks, and staged intents.
        let sketch_budget = total_bytes.checked_div(8).unwrap_or(0).max(min_sketch);
        let sketch_row_cells = sketch_budget
            .checked_div(sketch_depth)
            .and_then(|b| b.checked_div(size_of::<u32>()))
            .unwrap_or(1)
            .max(1);
        let sketch_width = floor_power_of_two(sketch_row_cells);
        let actual_sketch_bytes = sketch_depth
            .saturating_mul(sketch_width)
            .saturating_mul(size_of::<u32>());

        let after_sketch = total_bytes.saturating_sub(actual_sketch_bytes);
        // Minimum 2 chunks (active + sealed) enable O(1) cyclic slab reclamation.
        let key_slab_chunks = 2usize;
        let key_slab_bytes = after_sketch.checked_div(2).unwrap_or(0).max(min_slab);

        let after_slab = after_sketch.saturating_sub(key_slab_bytes);
        let max_nodes = after_slab.checked_div(node_plus_hist).unwrap_or(1).max(1);
        let history_capacity = max_nodes;
        let max_table_watermarks = max_nodes.checked_div(8).unwrap_or(1).max(1);
        let max_staged_intents = max_nodes.checked_div(8).unwrap_or(1).max(1);

        Ok(Self {
            max_nodes,
            history_capacity,
            key_slab_bytes,
            key_slab_chunks,
            max_table_watermarks,
            max_staged_intents,
            sketch_depth,
            sketch_width,
        })
    }
}

const LOC_INLINE: u8 = 0;
const LOC_INTERNAL: u8 = 1;
const LOC_EXTERNAL: u8 = 2;

#[derive(Clone, Copy, Debug)]
struct IntervalNode {
    tree: u64,
    prefix: u64,
    commit_ts: u64,
    max_commit_ts: u64,
    slab_id: u32,
    slab_gen: u32,
    slab_off: u32,
    key_len: u32,
    parent: u32,
    left: u32,
    right: u32,
    generation: u32,
    loc_kind: u8,
    height: u8,
    active: bool,
}

impl IntervalNode {
    const fn empty(next_free: u32) -> Self {
        Self {
            tree: 0,
            prefix: 0,
            commit_ts: 0,
            max_commit_ts: 0,
            slab_id: 0,
            slab_gen: 0,
            slab_off: 0,
            key_len: 0,
            parent: next_free,
            left: NO_NODE,
            right: NO_NODE,
            generation: 1,
            loc_kind: LOC_INLINE,
            height: 0,
            active: false,
        }
    }

    const fn slab_ref(&self) -> SlabSliceRef {
        SlabSliceRef {
            slab_id: self.slab_id,
            generation: self.slab_gen,
            offset: self.slab_off,
            len: self.key_len,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct TableWatermark {
    tree: u64,
    watermark_ts: u64,
    occupied: bool,
}

struct KeySlabChunk {
    bytes: Box<[u8]>,
    len: usize,
    generation: u32,
    max_commit_ts: u64,
}

impl KeySlabChunk {
    fn new(chunk_bytes: usize) -> Result<Self> {
        let mut buf = Vec::new();
        buf.try_reserve_exact(chunk_bytes)
            .map_err(|_| LimboError::OutOfMemory)?;
        buf.resize(chunk_bytes, 0);
        Ok(Self {
            bytes: buf.into_boxed_slice(),
            len: 0,
            generation: 1,
            max_commit_ts: 0,
        })
    }

    fn recycle(&mut self) {
        self.len = 0;
        let next = self.generation.wrapping_add(1);
        self.generation = if next == 0 { 1 } else { next };
        self.max_commit_ts = 0;
    }
}

/// Pre-allocated circular byte slab storing keys `> 8` bytes for [`IntervalArena`] without
/// per-commit `Vec<u8>` heap allocations.
struct KeySlab {
    chunks: Box<[KeySlabChunk]>,
    chunk_bytes: usize,
    active_chunk: usize,
}

enum KeySlabAlloc {
    Stored(SlabSliceRef),
    Full {
        oldest_chunk_idx: usize,
        oldest_max_ts: u64,
    },
    Oversized,
}

impl KeySlab {
    fn new(total_bytes: usize, chunk_count: usize) -> Result<Self> {
        if chunk_count == 0 {
            return Err(LimboError::InvalidArgument(
                "key_slab: chunk_count must be >= 1".into(),
            ));
        }
        let chunk_bytes = total_bytes.checked_div(chunk_count).unwrap_or(0);
        if chunk_bytes == 0 || u32::try_from(chunk_bytes).is_err() {
            return Err(LimboError::InvalidArgument(
                "key_slab: chunk byte size must fit in 1..=u32::MAX".into(),
            ));
        }
        let mut chunks = Vec::new();
        chunks
            .try_reserve_exact(chunk_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..chunk_count {
            chunks.push(KeySlabChunk::new(chunk_bytes)?);
        }
        Ok(Self {
            chunks: chunks.into_boxed_slice(),
            chunk_bytes,
            active_chunk: 0,
        })
    }

    fn try_store(&mut self, key: &[u8], commit_ts: u64, oldest_active_snap: u64) -> KeySlabAlloc {
        if key.len() > self.chunk_bytes {
            return KeySlabAlloc::Oversized;
        }
        if let Some(cur) = self.chunks.get(self.active_chunk) {
            if let Some(end) = cur.len.checked_add(key.len()) {
                if end <= self.chunk_bytes {
                    return self.write_into(self.active_chunk, key, commit_ts);
                }
            }
        }

        let count = self.chunks.len();
        for step in 1..=count {
            let idx = self
                .active_chunk
                .checked_add(step)
                .and_then(|v| v.checked_rem(count))
                .unwrap_or(0);
            if let Some(chunk) = self.chunks.get_mut(idx) {
                if chunk.len == 0 {
                    self.active_chunk = idx;
                    return self.write_into(idx, key, commit_ts);
                }
                if chunk.max_commit_ts <= oldest_active_snap {
                    chunk.recycle();
                    self.active_chunk = idx;
                    return self.write_into(idx, key, commit_ts);
                }
            }
        }

        // All chunks are pinned past `oldest_active_snap`; nominate the chunk with the lowest
        // `max_commit_ts` for history escalation.
        let mut oldest_idx = 0usize;
        let mut oldest_ts = u64::MAX;
        for (idx, chunk) in self.chunks.iter().enumerate() {
            if chunk.max_commit_ts < oldest_ts {
                oldest_ts = chunk.max_commit_ts;
                oldest_idx = idx;
            }
        }
        KeySlabAlloc::Full {
            oldest_chunk_idx: oldest_idx,
            oldest_max_ts: oldest_ts,
        }
    }

    fn write_into(&mut self, chunk_idx: usize, key: &[u8], commit_ts: u64) -> KeySlabAlloc {
        let Some(chunk) = self.chunks.get_mut(chunk_idx) else {
            return KeySlabAlloc::Oversized;
        };
        let start = chunk.len;
        let Some(end) = start.checked_add(key.len()) else {
            return KeySlabAlloc::Oversized;
        };
        let Some(dst) = chunk.bytes.get_mut(start..end) else {
            return KeySlabAlloc::Oversized;
        };
        dst.copy_from_slice(key);
        chunk.len = end;
        if commit_ts > chunk.max_commit_ts {
            chunk.max_commit_ts = commit_ts;
        }
        let (Ok(slab_id), Ok(offset), Ok(len)) = (
            u32::try_from(chunk_idx),
            u32::try_from(start),
            u32::try_from(key.len()),
        ) else {
            return KeySlabAlloc::Oversized;
        };
        KeySlabAlloc::Stored(SlabSliceRef {
            slab_id,
            generation: chunk.generation,
            offset,
            len,
        })
    }

    fn bump_chunk_commit_ts(&mut self, slab_id: u32, slab_gen: u32, commit_ts: u64) {
        if let Ok(idx) = usize::try_from(slab_id) {
            if let Some(chunk) = self.chunks.get_mut(idx) {
                if chunk.generation == slab_gen && commit_ts > chunk.max_commit_ts {
                    chunk.max_commit_ts = commit_ts;
                }
            }
        }
    }

    fn recycle_chunk(&mut self, chunk_idx: usize) {
        if let Some(chunk) = self.chunks.get_mut(chunk_idx) {
            chunk.recycle();
            self.active_chunk = chunk_idx;
        }
    }

    fn recycle_through(&mut self, oldest_active_snap: u64) {
        for chunk in self.chunks.iter_mut() {
            if chunk.len > 0 && chunk.max_commit_ts <= oldest_active_snap {
                chunk.recycle();
            }
        }
    }

    #[inline]
    fn bytes(&self, slice_ref: SlabSliceRef) -> Option<&[u8]> {
        let idx = usize::try_from(slice_ref.slab_id).ok()?;
        let chunk = self.chunks.get(idx)?;
        if chunk.generation != slice_ref.generation {
            return None;
        }
        let start = usize::try_from(slice_ref.offset).ok()?;
        let len = usize::try_from(slice_ref.len).ok()?;
        let end = start.checked_add(len)?;
        if end > chunk.len {
            return None;
        }
        chunk.bytes.get(start..end)
    }

    #[inline]
    const fn memory_bytes(&self) -> usize {
        self.chunks.len().saturating_mul(self.chunk_bytes)
    }
}

/// Flat arena-backed iterative AVL interval tree mapping committed keys `(tree, key) -> commit_ts`
/// with augmented subtree `max_commit_ts` for O(log N) range-overlap pruning and zero per-commit
/// heap allocations (`docs/CONCURRENCY_DESIGN.md` Item 3.1, §5.1 Risk #1 & #4).
pub struct IntervalArena {
    nodes: Box<[IntervalNode]>,
    root: u32,
    free_head: u32,
    live_nodes: usize,
    key_slab: KeySlab,
    table_watermarks: Box<[TableWatermark]>,
    global_watermark: u64,
    escalated_entries: u64,
}

impl IntervalArena {
    /// Pre-allocates a bounded flat arena, circular key slab, and per-table watermark table.
    pub fn new(
        max_nodes: usize,
        key_slab_bytes: usize,
        key_slab_chunks: usize,
        max_table_watermarks: usize,
    ) -> Result<Self> {
        if max_nodes == 0 || u32::try_from(max_nodes).is_err() {
            return Err(LimboError::InvalidArgument(
                "interval_arena: max_nodes must be within 1..=u32::MAX".into(),
            ));
        }
        if max_table_watermarks == 0 {
            return Err(LimboError::InvalidArgument(
                "interval_arena: max_table_watermarks must be >= 1".into(),
            ));
        }
        let key_slab = KeySlab::new(key_slab_bytes, key_slab_chunks)?;
        let mut nodes = Vec::new();
        nodes
            .try_reserve_exact(max_nodes)
            .map_err(|_| LimboError::OutOfMemory)?;
        for i in 0..max_nodes {
            let next_free = match i.checked_add(1) {
                Some(n) if n < max_nodes => u32::try_from(n).unwrap_or(NO_NODE),
                _ => NO_NODE,
            };
            nodes.push(IntervalNode::empty(next_free));
        }
        let mut watermarks = Vec::new();
        watermarks
            .try_reserve_exact(max_table_watermarks)
            .map_err(|_| LimboError::OutOfMemory)?;
        watermarks.resize(max_table_watermarks, TableWatermark::default());

        Ok(Self {
            nodes: nodes.into_boxed_slice(),
            root: NO_NODE,
            free_head: 0,
            live_nodes: 0,
            key_slab,
            table_watermarks: watermarks.into_boxed_slice(),
            global_watermark: 0,
            escalated_entries: 0,
        })
    }

    #[inline]
    #[must_use]
    pub const fn live_nodes(&self) -> usize {
        self.live_nodes
    }

    #[inline]
    #[must_use]
    pub const fn has_free_slot(&self) -> bool {
        self.free_head != NO_NODE
    }

    /// Exact fixed heap footprint of the arena, key slab, and table watermark array in bytes.
    #[inline]
    #[must_use]
    pub const fn memory_bytes(&self) -> usize {
        self.nodes
            .len()
            .saturating_mul(size_of::<IntervalNode>())
            .saturating_add(self.key_slab.memory_bytes())
            .saturating_add(
                self.table_watermarks
                    .len()
                    .saturating_mul(size_of::<TableWatermark>()),
            )
    }

    /// Per-table escalated watermark for `tree` (excluding `global_watermark`).
    #[must_use]
    pub fn table_watermark(&self, tree: u64) -> u64 {
        for wm in self.table_watermarks.iter() {
            if wm.occupied && wm.tree == tree {
                return wm.watermark_ts;
            }
        }
        0
    }

    #[inline]
    #[must_use]
    pub const fn global_watermark(&self) -> u64 {
        self.global_watermark
    }

    #[inline]
    #[must_use]
    pub const fn escalated_entries(&self) -> u64 {
        self.escalated_entries
    }

    #[inline]
    fn effective_watermark(&self, tree: u64) -> u64 {
        self.global_watermark.max(self.table_watermark(tree))
    }

    fn raise_table_watermark(&mut self, tree: u64, ts: u64) {
        self.escalated_entries = self.escalated_entries.saturating_add(1);
        let mut free_idx: Option<usize> = None;
        for (idx, wm) in self.table_watermarks.iter_mut().enumerate() {
            if wm.occupied && wm.tree == tree {
                if ts > wm.watermark_ts {
                    wm.watermark_ts = ts;
                }
                return;
            }
            if !wm.occupied && free_idx.is_none() {
                free_idx = Some(idx);
            }
        }
        if let Some(idx) = free_idx {
            if let Some(wm) = self.table_watermarks.get_mut(idx) {
                wm.occupied = true;
                wm.tree = tree;
                wm.watermark_ts = ts;
                return;
            }
        }
        if ts > self.global_watermark {
            self.global_watermark = ts;
        }
    }

    #[inline]
    fn node(&self, idx: u32) -> Option<&IntervalNode> {
        if idx == NO_NODE {
            return None;
        }
        let i = usize::try_from(idx).ok()?;
        self.nodes.get(i)
    }

    #[inline]
    fn node_mut(&mut self, idx: u32) -> Option<&mut IntervalNode> {
        if idx == NO_NODE {
            return None;
        }
        let i = usize::try_from(idx).ok()?;
        self.nodes.get_mut(i)
    }

    #[inline]
    fn node_height(&self, idx: u32) -> u8 {
        self.node(idx).map_or(0, |n| n.height)
    }

    #[inline]
    fn node_max_ts(&self, idx: u32) -> u64 {
        self.node(idx).map_or(0, |n| n.max_commit_ts)
    }

    #[inline]
    fn balance_factor(&self, idx: u32) -> i16 {
        let Some(n) = self.node(idx) else {
            return 0;
        };
        let lh = i16::from(self.node_height(n.left));
        let rh = i16::from(self.node_height(n.right));
        lh.saturating_sub(rh)
    }

    fn refresh_aug(&mut self, idx: u32) {
        let Some(n) = self.node(idx) else {
            return;
        };
        let left = n.left;
        let right = n.right;
        let own_ts = n.commit_ts;
        let lh = self.node_height(left);
        let rh = self.node_height(right);
        let l_ts = self.node_max_ts(left);
        let r_ts = self.node_max_ts(right);
        let height = lh.max(rh).saturating_add(1);
        let max_ts = own_ts.max(l_ts).max(r_ts);
        if let Some(n_mut) = self.node_mut(idx) {
            n_mut.height = height;
            n_mut.max_commit_ts = max_ts;
        }
    }

    fn replace_child(&mut self, parent: u32, old_child: u32, new_child: u32) {
        if parent == NO_NODE {
            self.root = new_child;
        } else if let Some(p) = self.node_mut(parent) {
            if p.left == old_child {
                p.left = new_child;
            } else if p.right == old_child {
                p.right = new_child;
            }
        }
        if let Some(c) = self.node_mut(new_child) {
            c.parent = parent;
        }
    }

    fn rotate_left(&mut self, x: u32) -> u32 {
        let Some(xn) = self.node(x) else {
            return x;
        };
        let y = xn.right;
        let p = xn.parent;
        let Some(yn) = self.node(y) else {
            return x;
        };
        let b = yn.left;

        if let Some(xm) = self.node_mut(x) {
            xm.right = b;
        }
        if let Some(bm) = self.node_mut(b) {
            bm.parent = x;
        }
        self.replace_child(p, x, y);
        if let Some(ym) = self.node_mut(y) {
            ym.left = x;
        }
        if let Some(xm) = self.node_mut(x) {
            xm.parent = y;
        }
        self.refresh_aug(x);
        self.refresh_aug(y);
        y
    }

    fn rotate_right(&mut self, y: u32) -> u32 {
        let Some(yn) = self.node(y) else {
            return y;
        };
        let x = yn.left;
        let p = yn.parent;
        let Some(xn) = self.node(x) else {
            return y;
        };
        let b = xn.right;

        if let Some(ym) = self.node_mut(y) {
            ym.left = b;
        }
        if let Some(bm) = self.node_mut(b) {
            bm.parent = y;
        }
        self.replace_child(p, y, x);
        if let Some(xm) = self.node_mut(x) {
            xm.right = y;
        }
        if let Some(ym) = self.node_mut(y) {
            ym.parent = x;
        }
        self.refresh_aug(y);
        self.refresh_aug(x);
        x
    }

    fn rebalance_upward(&mut self, mut cur: u32) {
        let bound = self.nodes.len();
        for _ in 0..bound {
            if cur == NO_NODE {
                break;
            }
            self.refresh_aug(cur);
            let bal = self.balance_factor(cur);
            if bal > 1 {
                let left = self.node(cur).map_or(NO_NODE, |n| n.left);
                if self.balance_factor(left) < 0 {
                    let _ = self.rotate_left(left);
                }
                cur = self.rotate_right(cur);
            } else if bal < -1 {
                let right = self.node(cur).map_or(NO_NODE, |n| n.right);
                if self.balance_factor(right) > 0 {
                    let _ = self.rotate_right(right);
                }
                cur = self.rotate_left(cur);
            }
            cur = self.node(cur).map_or(NO_NODE, |n| n.parent);
        }
    }

    fn refresh_max_ts_upward(&mut self, mut cur: u32) {
        let bound = self.nodes.len();
        for _ in 0..bound {
            if cur == NO_NODE {
                break;
            }
            self.refresh_aug(cur);
            cur = self.node(cur).map_or(NO_NODE, |n| n.parent);
        }
    }

    /// Compares `node`'s key against `(tree, query_prefix, query_key)`.
    /// Returns `None` if `node` references a stale or missing slab (caller must fail closed).
    fn compare_node_key(
        &self,
        node: &IntervalNode,
        tree: u64,
        query_prefix: u64,
        query_key: &[u8],
        external: Option<&EnvelopeSlabPool>,
    ) -> Option<CmpOrdering> {
        let tree_cmp = node.tree.cmp(&tree);
        if tree_cmp != CmpOrdering::Equal {
            return Some(tree_cmp);
        }
        let pfx_cmp = node.prefix.cmp(&query_prefix);
        if pfx_cmp != CmpOrdering::Equal {
            return Some(pfx_cmp);
        }
        let node_len = usize::try_from(node.key_len).ok()?;
        if node.loc_kind == LOC_INLINE && query_key.len() <= 8 {
            return Some(node_len.cmp(&query_key.len()));
        }
        if node.loc_kind == LOC_INLINE {
            // `node` has len <= 8 and `query_key` has len > 8 with identical 8-byte prefix:
            // compare exact prefix bytes against `query_key`.
            let bytes = node.prefix.to_be_bytes();
            let node_slice = bytes.get(..node_len)?;
            return Some(node_slice.cmp(query_key));
        }
        let node_slice = match node.loc_kind {
            LOC_INTERNAL => self.key_slab.bytes(node.slab_ref())?,
            LOC_EXTERNAL => external?.bytes(node.slab_ref())?,
            _ => return None,
        };
        Some(node_slice.cmp(query_key))
    }

    fn alloc_slot(&mut self) -> Option<(u32, u32)> {
        let idx = self.free_head;
        if idx == NO_NODE {
            return None;
        }
        let (next_free, gen) = {
            let node = self.node_mut(idx)?;
            let next_free = node.parent;
            let gen = node.generation;
            node.parent = NO_NODE;
            node.left = NO_NODE;
            node.right = NO_NODE;
            node.height = 1;
            node.active = true;
            (next_free, gen)
        };
        self.free_head = next_free;
        self.live_nodes = self.live_nodes.saturating_add(1);
        Some((idx, gen))
    }

    fn free_slot(&mut self, idx: u32) {
        let free_head = self.free_head;
        if let Some(node) = self.node_mut(idx) {
            node.active = false;
            let next_gen = node.generation.wrapping_add(1);
            node.generation = if next_gen == 0 { 1 } else { next_gen };
            node.parent = free_head;
            node.left = NO_NODE;
            node.right = NO_NODE;
            node.height = 0;
            node.max_commit_ts = 0;
            self.free_head = idx;
            self.live_nodes = self.live_nodes.saturating_sub(1);
        }
    }

    /// Inserts or updates `(tree, key) -> commit_ts` in the AVL tree.
    /// Caller must ensure a free slot exists before calling (via pruning/escalation).
    fn upsert_key(
        &mut self,
        tree: u64,
        key: &[u8],
        external_ref: Option<SlabSliceRef>,
        external_pool: Option<&EnvelopeSlabPool>,
        commit_ts: u64,
        oldest_active_snap: u64,
    ) -> std::result::Result<(u32, u32), UpsertNeedSpace> {
        let prefix = key_prefix_u64(key);
        let key_len_u32 = match u32::try_from(key.len()) {
            Ok(v) => v,
            Err(_) => {
                self.raise_table_watermark(tree, commit_ts);
                return Err(UpsertNeedSpace::Escalated);
            }
        };

        // Iterative descent to find existing node or insertion parent.
        let mut parent = NO_NODE;
        let mut go_left = false;
        let mut cur = self.root;
        let bound = self.nodes.len();
        for _ in 0..bound {
            let Some(n) = self.node(cur) else {
                break;
            };
            let Some(ord) = self.compare_node_key(n, tree, prefix, key, external_pool) else {
                // Node references a stale slab; escalate conservatively and abort upsert into it.
                self.raise_table_watermark(tree, commit_ts);
                return Err(UpsertNeedSpace::Escalated);
            };
            match ord {
                CmpOrdering::Equal => {
                    let generation = n.generation;
                    let loc_kind = n.loc_kind;
                    let slab_id = n.slab_id;
                    let slab_gen = n.slab_gen;
                    if commit_ts > n.commit_ts {
                        if let Some(nm) = self.node_mut(cur) {
                            nm.commit_ts = commit_ts;
                        }
                        if loc_kind == LOC_INTERNAL {
                            self.key_slab
                                .bump_chunk_commit_ts(slab_id, slab_gen, commit_ts);
                        }
                        self.refresh_max_ts_upward(cur);
                    }
                    return Ok((cur, generation));
                }
                CmpOrdering::Greater => {
                    parent = cur;
                    go_left = true;
                    cur = n.left;
                }
                CmpOrdering::Less => {
                    parent = cur;
                    go_left = false;
                    cur = n.right;
                }
            }
        }

        if !self.has_free_slot() {
            return Err(UpsertNeedSpace::NodeFull);
        }

        // Resolve key storage (inline <=8B, external zero-copy slab ref, or internal KeySlab).
        let (loc_kind, sref) = if key.len() <= 8 {
            (LOC_INLINE, SlabSliceRef::default())
        } else if let Some(ext) = external_ref {
            (LOC_EXTERNAL, ext)
        } else {
            match self.key_slab.try_store(key, commit_ts, oldest_active_snap) {
                KeySlabAlloc::Stored(r) => (LOC_INTERNAL, r),
                KeySlabAlloc::Full {
                    oldest_chunk_idx,
                    oldest_max_ts,
                } => {
                    return Err(UpsertNeedSpace::SlabFull {
                        oldest_chunk_idx,
                        oldest_max_ts,
                    });
                }
                KeySlabAlloc::Oversized => {
                    self.raise_table_watermark(tree, commit_ts);
                    return Err(UpsertNeedSpace::Escalated);
                }
            }
        };

        let Some((idx, gen)) = self.alloc_slot() else {
            return Err(UpsertNeedSpace::NodeFull);
        };
        if let Some(nm) = self.node_mut(idx) {
            nm.tree = tree;
            nm.prefix = prefix;
            nm.commit_ts = commit_ts;
            nm.max_commit_ts = commit_ts;
            nm.slab_id = sref.slab_id;
            nm.slab_gen = sref.generation;
            nm.slab_off = sref.offset;
            nm.key_len = key_len_u32;
            nm.loc_kind = loc_kind;
            nm.parent = parent;
        }
        if parent == NO_NODE {
            self.root = idx;
        } else if let Some(pm) = self.node_mut(parent) {
            if go_left {
                pm.left = idx;
            } else {
                pm.right = idx;
            }
        }
        self.rebalance_upward(parent);
        Ok((idx, gen))
    }

    /// Removes `target` from the AVL tree if its `(generation, commit_ts)` matches `expected_gen`
    /// and `commit_ts <= max_ts`, keeping all other nodes' arena indices invariant.
    fn remove_if_matches(&mut self, target: u32, expected_gen: u32, expected_ts: u64) -> bool {
        let Some(n) = self.node(target) else {
            return false;
        };
        if !n.active || n.generation != expected_gen || n.commit_ts != expected_ts {
            return false;
        }
        self.delete_active_node(target);
        true
    }

    fn delete_active_node(&mut self, target: u32) {
        let Some(tn) = self.node(target) else {
            return;
        };
        let t_parent = tn.parent;
        let t_left = tn.left;
        let t_right = tn.right;

        if t_left == NO_NODE || t_right == NO_NODE {
            let child = if t_left != NO_NODE { t_left } else { t_right };
            self.replace_child(t_parent, target, child);
            self.free_slot(target);
            self.rebalance_upward(t_parent);
            return;
        }

        // Two children: find in-order successor in `t_right` and physically swap links so
        // `succ`'s arena index (referenced by `HistoryEntry`) never changes.
        let mut succ = t_right;
        let bound = self.nodes.len();
        for _ in 0..bound {
            let next_left = self.node(succ).map_or(NO_NODE, |n| n.left);
            if next_left == NO_NODE {
                break;
            }
            succ = next_left;
        }

        let Some(sn) = self.node(succ) else {
            return;
        };
        let s_parent = sn.parent;
        let s_right = sn.right;

        if s_parent == target {
            // Direct right child case: `succ` directly takes `target`'s spot.
            self.replace_child(t_parent, target, succ);
            if let Some(sm) = self.node_mut(succ) {
                sm.left = t_left;
                sm.right = s_right;
            }
            if let Some(lm) = self.node_mut(t_left) {
                lm.parent = succ;
            }
            if let Some(srm) = self.node_mut(s_right) {
                srm.parent = succ;
            }
            self.free_slot(target);
            self.rebalance_upward(succ);
        } else {
            // Deeper successor case: splice `s_right` into `s_parent.left`, then move `succ` into
            // `target`'s exact spot and rebalance upward from `s_parent` through `succ` to root.
            if let Some(spm) = self.node_mut(s_parent) {
                spm.left = s_right;
            }
            if let Some(srm) = self.node_mut(s_right) {
                srm.parent = s_parent;
            }
            self.replace_child(t_parent, target, succ);
            if let Some(sm) = self.node_mut(succ) {
                sm.left = t_left;
                sm.right = t_right;
            }
            if let Some(lm) = self.node_mut(t_left) {
                lm.parent = succ;
            }
            if let Some(rm) = self.node_mut(t_right) {
                rm.parent = succ;
            }
            self.free_slot(target);
            self.rebalance_upward(s_parent);
        }
    }

    /// Checks whether any committed write with `commit_ts > snap_ts` overlaps `read_points` or
    /// `read_spans`.
    #[must_use]
    pub fn any_overlap_after(
        &self,
        read_points: &[ReadPoint<'_>],
        read_spans: &[ReadSpan<'_>],
        snap_ts: u64,
        external: Option<&EnvelopeSlabPool>,
    ) -> bool {
        for rp in read_points {
            if self.point_conflict_after(rp.tree, rp.key, snap_ts, external) {
                return true;
            }
        }
        for rs in read_spans {
            if self.span_conflict_after(rs, snap_ts, external) {
                return true;
            }
        }
        false
    }

    /// Checks whether any committed write with `commit_ts > snap_ts` conflicts with `write_keys`.
    #[must_use]
    pub fn any_write_conflict_after(
        &self,
        write_keys: &[WriteKey<'_>],
        snap_ts: u64,
        external: Option<&EnvelopeSlabPool>,
    ) -> bool {
        for wk in write_keys {
            if self.point_conflict_after(wk.tree, wk.key, snap_ts, external) {
                return true;
            }
        }
        false
    }

    fn point_conflict_after(
        &self,
        tree: u64,
        key: &[u8],
        snap_ts: u64,
        external: Option<&EnvelopeSlabPool>,
    ) -> bool {
        if self.effective_watermark(tree) > snap_ts {
            return true;
        }
        let prefix = key_prefix_u64(key);
        let mut cur = self.root;
        let bound = self.nodes.len();
        for _ in 0..bound {
            let Some(n) = self.node(cur) else {
                return false;
            };
            if n.max_commit_ts <= snap_ts {
                return false;
            }
            let Some(ord) = self.compare_node_key(n, tree, prefix, key, external) else {
                // Stale or missing external slab reference: fail closed (0 false commits).
                return true;
            };
            match ord {
                CmpOrdering::Equal => return n.commit_ts > snap_ts,
                CmpOrdering::Greater => cur = n.left,
                CmpOrdering::Less => cur = n.right,
            }
        }
        false
    }

    fn span_conflict_after(
        &self,
        span: &ReadSpan<'_>,
        snap_ts: u64,
        external: Option<&EnvelopeSlabPool>,
    ) -> bool {
        if self.effective_watermark(span.tree) > snap_ts {
            return true;
        }
        // Check for mathematically empty range: lo > hi, or lo == hi without both bounds inclusive.
        match span.lo.cmp(span.hi) {
            CmpOrdering::Greater => return false,
            CmpOrdering::Equal if !(span.lo_inclusive && span.hi_inclusive) => return false,
            _ => {}
        }
        if self.root == NO_NODE || self.node_max_ts(self.root) <= snap_ts {
            return false;
        }

        let lo_prefix = key_prefix_u64(span.lo);
        let hi_prefix = key_prefix_u64(span.hi);

        let mut stack = [NO_NODE; MAX_AVL_STACK];
        let mut sp = 0usize;
        if let Some(slot) = stack.get_mut(0) {
            *slot = self.root;
            sp = 1;
        }

        while sp > 0 {
            sp = sp.saturating_sub(1);
            let Some(&idx) = stack.get(sp) else {
                break;
            };
            let Some(n) = self.node(idx) else {
                continue;
            };
            if n.max_commit_ts <= snap_ts {
                continue;
            }

            let Some(cmp_lo) = self.compare_node_key(n, span.tree, lo_prefix, span.lo, external)
            else {
                return true;
            };
            let below_lo = match cmp_lo {
                CmpOrdering::Less => true,
                CmpOrdering::Equal => !span.lo_inclusive,
                CmpOrdering::Greater => false,
            };
            if below_lo {
                if n.right != NO_NODE && self.node_max_ts(n.right) > snap_ts {
                    if let Some(slot) = stack.get_mut(sp) {
                        *slot = n.right;
                        sp = sp.saturating_add(1);
                    } else {
                        return true;
                    }
                }
                continue;
            }

            let Some(cmp_hi) = self.compare_node_key(n, span.tree, hi_prefix, span.hi, external)
            else {
                return true;
            };
            let above_hi = match cmp_hi {
                CmpOrdering::Greater => true,
                CmpOrdering::Equal => !span.hi_inclusive,
                CmpOrdering::Less => false,
            };
            if above_hi {
                if n.left != NO_NODE && self.node_max_ts(n.left) > snap_ts {
                    if let Some(slot) = stack.get_mut(sp) {
                        *slot = n.left;
                        sp = sp.saturating_add(1);
                    } else {
                        return true;
                    }
                }
                continue;
            }

            // Node lies strictly inside the query span!
            if n.commit_ts > snap_ts {
                return true;
            }
            if n.right != NO_NODE && self.node_max_ts(n.right) > snap_ts {
                if let Some(slot) = stack.get_mut(sp) {
                    *slot = n.right;
                    sp = sp.saturating_add(1);
                } else {
                    return true;
                }
            }
            if n.left != NO_NODE && self.node_max_ts(n.left) > snap_ts {
                if let Some(slot) = stack.get_mut(sp) {
                    *slot = n.left;
                    sp = sp.saturating_add(1);
                } else {
                    return true;
                }
            }
        }
        false
    }
}

enum UpsertNeedSpace {
    NodeFull,
    SlabFull {
        oldest_chunk_idx: usize,
        oldest_max_ts: u64,
    },
    Escalated,
}

#[derive(Clone, Copy, Debug)]
struct StagedPoint {
    tree: u64,
    off: u32,
    len: u32,
}

#[derive(Clone, Copy, Debug)]
struct StagedSpan {
    tree: u64,
    lo_off: u32,
    lo_len: u32,
    hi_off: u32,
    hi_len: u32,
    lo_inclusive: bool,
    hi_inclusive: bool,
}

/// Reusable pre-allocated slot holding one in-flight multi-shard prepared intent.
struct StagedSlot {
    occupied: bool,
    intent_id: u64,
    validation: ValidationMode,
    bytes: Vec<u8>,
    read_points: Vec<StagedPoint>,
    read_spans: Vec<StagedSpan>,
    write_keys: Vec<StagedPoint>,
}

impl StagedSlot {
    fn new() -> Self {
        Self {
            occupied: false,
            intent_id: 0,
            validation: ValidationMode::ResolverRange,
            bytes: Vec::new(),
            read_points: Vec::new(),
            read_spans: Vec::new(),
            write_keys: Vec::new(),
        }
    }

    fn clear(&mut self) {
        self.occupied = false;
        self.intent_id = 0;
        self.bytes.clear();
        self.read_points.clear();
        self.read_spans.clear();
        self.write_keys.clear();
    }

    fn push_bytes(&mut self, slice: &[u8]) -> Option<(u32, u32)> {
        let off = u32::try_from(self.bytes.len()).ok()?;
        let len = u32::try_from(slice.len()).ok()?;
        self.bytes.extend_from_slice(slice);
        Some((off, len))
    }

    fn slice(&self, off: u32, len: u32) -> Option<&[u8]> {
        let start = usize::try_from(off).ok()?;
        let n = usize::try_from(len).ok()?;
        let end = start.checked_add(n)?;
        self.bytes.get(start..end)
    }

    fn write_overlaps_point(&self, tree: u64, key: &[u8]) -> bool {
        for wk in &self.write_keys {
            if wk.tree == tree {
                if let Some(k) = self.slice(wk.off, wk.len) {
                    if k == key {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn write_overlaps_span(&self, span: &ReadSpan<'_>) -> bool {
        for wk in &self.write_keys {
            if wk.tree == span.tree {
                if let Some(k) = self.slice(wk.off, wk.len) {
                    if key_in_span(k, span) {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn read_overlaps_write(&self, tree: u64, key: &[u8]) -> bool {
        if self.validation != ValidationMode::ResolverRange
            && self.validation != ValidationMode::PostgresSsi
        {
            return false;
        }
        for rp in &self.read_points {
            if rp.tree == tree {
                if let Some(k) = self.slice(rp.off, rp.len) {
                    if k == key {
                        return true;
                    }
                }
            }
        }
        for rs in &self.read_spans {
            if rs.tree == tree {
                if let (Some(lo), Some(hi)) = (
                    self.slice(rs.lo_off, rs.lo_len),
                    self.slice(rs.hi_off, rs.hi_len),
                ) {
                    let span = ReadSpan {
                        tree: rs.tree,
                        lo,
                        hi,
                        lo_inclusive: rs.lo_inclusive,
                        hi_inclusive: rs.hi_inclusive,
                    };
                    if key_in_span(key, &span) {
                        return true;
                    }
                }
            }
        }
        false
    }
}

fn key_in_span(key: &[u8], span: &ReadSpan<'_>) -> bool {
    let above_lo = match key.cmp(span.lo) {
        CmpOrdering::Greater => true,
        CmpOrdering::Equal => span.lo_inclusive,
        CmpOrdering::Less => false,
    };
    if !above_lo {
        return false;
    }
    match key.cmp(span.hi) {
        CmpOrdering::Less => true,
        CmpOrdering::Equal => span.hi_inclusive,
        CmpOrdering::Greater => false,
    }
}

/// Single-owner, zero-mutex, zero-`Arc` Resolver shard (`docs/CONCURRENCY_DESIGN.md` Item 3.1).
///
/// Designed to run pinned to one core/actor with strictly bounded O(1) memory, flat arena-backed
/// interval validation, automatic history pruning/escalation, and fixed-size O(1)-KiB hot-key
/// EWMA tracking.
pub struct ResolverShard {
    arena: IntervalArena,
    history_ring: FixedRing<HistoryEntry>,
    hot_tracker: HotKeySketch,
    staged: Box<[StagedSlot]>,
    staged_count: usize,
    next_intent_id: u64,
    oldest_active_snap: u64,
    commit_key_scratch: Vec<u8>,
}

impl ResolverShard {
    /// Allocates a single-owner [`ResolverShard`] strictly within `config`.
    pub fn new(config: ShardBudgetConfig) -> Result<Self> {
        if config.max_staged_intents == 0 {
            return Err(LimboError::InvalidArgument(
                "resolver_shard: max_staged_intents must be >= 1".into(),
            ));
        }
        let arena = IntervalArena::new(
            config.max_nodes,
            config.key_slab_bytes,
            config.key_slab_chunks,
            config.max_table_watermarks,
        )?;
        let history_ring = FixedRing::new(config.history_capacity)?;
        let hot_tracker = HotKeySketch::new(config.sketch_depth, config.sketch_width)?;
        let mut staged = Vec::new();
        staged
            .try_reserve_exact(config.max_staged_intents)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..config.max_staged_intents {
            staged.push(StagedSlot::new());
        }
        Ok(Self {
            arena,
            history_ring,
            hot_tracker,
            staged: staged.into_boxed_slice(),
            staged_count: 0,
            next_intent_id: 1,
            oldest_active_snap: 0,
            commit_key_scratch: Vec::new(),
        })
    }

    fn conflicts_with_staged(&self, req: &ResolveRequest<'_>) -> bool {
        if self.staged_count == 0 {
            return false;
        }
        let check_reads = req.validation == ValidationMode::ResolverRange
            || req.validation == ValidationMode::PostgresSsi;
        for slot in self.staged.iter() {
            if !slot.occupied {
                continue;
            }
            if check_reads {
                for rp in req.read_points {
                    if slot.write_overlaps_point(rp.tree, rp.key) {
                        return true;
                    }
                }
                for rs in req.read_spans {
                    if slot.write_overlaps_span(rs) {
                        return true;
                    }
                }
            }
            if req.validation != ValidationMode::None {
                for wk in req.write_keys {
                    if slot.write_overlaps_point(wk.tree, wk.key) {
                        return true;
                    }
                }
            }
            // Prevent any write from invalidating an in-flight prepared multi-shard read set.
            for wk in req.write_keys {
                if slot.read_overlaps_write(wk.tree, wk.key) {
                    return true;
                }
            }
        }
        false
    }

    fn validate_read_write(
        &mut self,
        req: &ResolveRequest<'_>,
        external: Option<&EnvelopeSlabPool>,
    ) -> bool {
        let check_reads = req.validation == ValidationMode::ResolverRange
            || req.validation == ValidationMode::PostgresSsi;
        if check_reads
            && self
                .arena
                .any_overlap_after(req.read_points, req.read_spans, req.snap_ts, external)
        {
            for wk in req.write_keys {
                self.hot_tracker.record_conflict(wk.tree, wk.key);
            }
            return false;
        }
        if req.validation != ValidationMode::None
            && self
                .arena
                .any_write_conflict_after(req.write_keys, req.snap_ts, external)
        {
            for wk in req.write_keys {
                self.hot_tracker.record_conflict(wk.tree, wk.key);
            }
            return false;
        }
        if self.conflicts_with_staged(req) {
            for wk in req.write_keys {
                self.hot_tracker.record_conflict(wk.tree, wk.key);
            }
            return false;
        }
        true
    }

    /// Validates a single-shard transaction and records its write keys into the arena if clean.
    pub fn resolve_one(
        &mut self,
        req: &ResolveRequest<'_>,
        assigned_commit_ts: u64,
    ) -> ResolveVerdict {
        if !self.validate_read_write(req, None) {
            return ResolveVerdict::AbortSerialization;
        }
        for wk in req.write_keys {
            self.record_write_key(wk.tree, wk.key, None, None, assigned_commit_ts);
            self.hot_tracker.record_commit(wk.tree, wk.key);
        }
        ResolveVerdict::CommitAt(assigned_commit_ts)
    }

    /// Validates a single-shard transaction whose write keys reside inside an immutable
    /// [`EnvelopeSlabPool`], storing `(prefix_u64, SlabSliceRef)` directly with zero key copies.
    pub fn resolve_one_from_pool(
        &mut self,
        req: &ResolveRequest<'_>,
        envelope: CommitEnvelope,
        pool: &EnvelopeSlabPool,
        assigned_commit_ts: u64,
    ) -> Result<ResolveVerdict> {
        let slice = pool.slice(envelope)?;
        if !self.validate_read_write(req, Some(pool)) {
            return Ok(ResolveVerdict::AbortSerialization);
        }
        for span_res in slice.key_spans() {
            let span = span_res?;
            let kref = pool.key_slice_ref(envelope, span.key_offset, span.key_len)?;
            self.record_write_key(
                span.tree,
                span.key,
                Some(kref),
                Some(pool),
                assigned_commit_ts,
            );
            self.hot_tracker.record_commit(span.tree, span.key);
        }
        Ok(ResolveVerdict::CommitAt(assigned_commit_ts))
    }

    /// Phase 1 of multi-shard validation: validates `req` against committed history and active
    /// staged intents, installing a provisional staged intent without polluting committed history.
    pub fn prepare_multi(
        &mut self,
        req: &ResolveRequest<'_>,
    ) -> std::result::Result<u64, ResolveVerdict> {
        if !self.validate_read_write(req, None) {
            return Err(ResolveVerdict::AbortSerialization);
        }
        let mut free_idx: Option<usize> = None;
        for (idx, slot) in self.staged.iter().enumerate() {
            if !slot.occupied {
                free_idx = Some(idx);
                break;
            }
        }
        let Some(idx) = free_idx else {
            return Err(ResolveVerdict::AbortSerialization);
        };
        let intent_id = self.next_intent_id;
        self.next_intent_id = self.next_intent_id.saturating_add(1);
        let Some(slot) = self.staged.get_mut(idx) else {
            return Err(ResolveVerdict::AbortSerialization);
        };
        slot.clear();
        slot.occupied = true;
        slot.intent_id = intent_id;
        slot.validation = req.validation;
        for rp in req.read_points {
            let Some((off, len)) = slot.push_bytes(rp.key) else {
                slot.clear();
                return Err(ResolveVerdict::AbortSerialization);
            };
            slot.read_points.push(StagedPoint {
                tree: rp.tree,
                off,
                len,
            });
        }
        for rs in req.read_spans {
            let (Some((lo_off, lo_len)), Some((hi_off, hi_len))) =
                (slot.push_bytes(rs.lo), slot.push_bytes(rs.hi))
            else {
                slot.clear();
                return Err(ResolveVerdict::AbortSerialization);
            };
            slot.read_spans.push(StagedSpan {
                tree: rs.tree,
                lo_off,
                lo_len,
                hi_off,
                hi_len,
                lo_inclusive: rs.lo_inclusive,
                hi_inclusive: rs.hi_inclusive,
            });
        }
        for wk in req.write_keys {
            let Some((off, len)) = slot.push_bytes(wk.key) else {
                slot.clear();
                return Err(ResolveVerdict::AbortSerialization);
            };
            slot.write_keys.push(StagedPoint {
                tree: wk.tree,
                off,
                len,
            });
        }
        self.staged_count = self.staged_count.saturating_add(1);
        Ok(intent_id)
    }

    /// Phase 2 commit of a previously prepared multi-shard intent at unified `assigned_commit_ts`.
    pub fn commit_prepared(&mut self, intent_id: u64, assigned_commit_ts: u64) -> Result<()> {
        let mut found_idx: Option<usize> = None;
        for (idx, slot) in self.staged.iter().enumerate() {
            if slot.occupied && slot.intent_id == intent_id {
                found_idx = Some(idx);
                break;
            }
        }
        let Some(idx) = found_idx else {
            return Err(LimboError::TxError(
                "resolver_shard: unknown staged intent_id on commit".into(),
            ));
        };

        // Extract write coordinates using reusable `commit_key_scratch` so steady-state commits
        // perform zero heap allocations while avoiding aliasing `self.staged` and `self.arena`.
        let write_count = self.staged.get(idx).map_or(0, |slot| slot.write_keys.len());
        let mut key_scratch = std::mem::take(&mut self.commit_key_scratch);
        for w_i in 0..write_count {
            let Some(slot) = self.staged.get(idx) else {
                break;
            };
            let Some(wk) = slot.write_keys.get(w_i).copied() else {
                break;
            };
            let Some(kslice) = slot.slice(wk.off, wk.len) else {
                continue;
            };
            key_scratch.clear();
            key_scratch.extend_from_slice(kslice);
            self.record_write_key(wk.tree, &key_scratch, None, None, assigned_commit_ts);
            self.hot_tracker.record_commit(wk.tree, &key_scratch);
        }
        self.commit_key_scratch = key_scratch;

        if let Some(slot) = self.staged.get_mut(idx) {
            slot.clear();
        }
        self.staged_count = self.staged_count.saturating_sub(1);
        Ok(())
    }

    /// Phase 2 abort of a previously prepared multi-shard intent.
    /// Deletes provisional state completely without touching committed interval history.
    pub fn abort_prepared(&mut self, intent_id: u64) -> bool {
        for slot in self.staged.iter_mut() {
            if slot.occupied && slot.intent_id == intent_id {
                slot.clear();
                self.staged_count = self.staged_count.saturating_sub(1);
                return true;
            }
        }
        false
    }

    fn record_write_key(
        &mut self,
        tree: u64,
        key: &[u8],
        external_ref: Option<SlabSliceRef>,
        external_pool: Option<&EnvelopeSlabPool>,
        commit_ts: u64,
    ) {
        // Ensure history ring has room before inserting a new entry.
        if self.history_ring.is_full() {
            let _ = self.prune(self.oldest_active_snap);
            if self.history_ring.is_full() {
                self.escalate_oldest_entry();
            }
        }

        // Bounded retry loop (at most `history_ring.capacity() + 2` iterations): prune or escalate
        // until both a node slot and key-slab space exist.
        let max_attempts = self.history_ring.capacity().saturating_add(4);
        for _ in 0..max_attempts {
            match self.arena.upsert_key(
                tree,
                key,
                external_ref,
                external_pool,
                commit_ts,
                self.oldest_active_snap,
            ) {
                Ok((node_idx, generation)) => {
                    let entry = HistoryEntry {
                        node_idx,
                        generation,
                        tree,
                        commit_ts,
                    };
                    if self.history_ring.try_push(entry).is_err() {
                        self.escalate_oldest_entry();
                        if self.history_ring.try_push(entry).is_err() {
                            self.arena.raise_table_watermark(tree, commit_ts);
                            let _ = self
                                .arena
                                .remove_if_matches(node_idx, generation, commit_ts);
                        }
                    }
                    return;
                }
                Err(UpsertNeedSpace::Escalated) => return,
                Err(UpsertNeedSpace::NodeFull) => {
                    let _ = self.prune(self.oldest_active_snap);
                    if !self.arena.has_free_slot() && !self.escalate_until_free_node() {
                        self.arena.raise_table_watermark(tree, commit_ts);
                        return;
                    }
                }
                Err(UpsertNeedSpace::SlabFull {
                    oldest_chunk_idx,
                    oldest_max_ts,
                }) => {
                    self.escalate_chunk(oldest_chunk_idx, oldest_max_ts);
                    self.arena.key_slab.recycle_chunk(oldest_chunk_idx);
                }
            }
        }
        self.arena.raise_table_watermark(tree, commit_ts);
    }

    fn escalate_oldest_entry(&mut self) -> bool {
        let Some(entry) = self.history_ring.pop_front() else {
            return false;
        };
        let _ = self
            .arena
            .remove_if_matches(entry.node_idx, entry.generation, entry.commit_ts);
        self.arena
            .raise_table_watermark(entry.tree, entry.commit_ts);
        true
    }

    fn escalate_until_free_node(&mut self) -> bool {
        let limit = self.history_ring.len();
        for _ in 0..limit {
            if !self.escalate_oldest_entry() {
                break;
            }
            if self.arena.has_free_slot() {
                return true;
            }
        }
        self.arena.has_free_slot()
    }

    fn escalate_chunk(&mut self, chunk_idx: usize, max_ts: u64) {
        let limit = self.history_ring.len();
        for _ in 0..limit {
            let should_pop = self
                .history_ring
                .front()
                .is_some_and(|e| e.commit_ts <= max_ts);
            if !should_pop {
                break;
            }
            if !self.escalate_oldest_entry() {
                break;
            }
        }
        // Evict every remaining active node referencing `chunk_idx` (including any whose
        // `commit_ts` advanced in place past `max_ts`) so recycling never leaves a stale ref.
        let chunk_u32 = u32::try_from(chunk_idx).unwrap_or(u32::MAX);
        let mut to_remove = [NO_NODE; MAX_AVL_STACK];
        loop {
            let mut count = 0usize;
            for (idx_usize, node) in self.arena.nodes.iter().enumerate() {
                if node.active
                    && node.loc_kind == LOC_INTERNAL
                    && (node.slab_id == chunk_u32 || node.commit_ts <= max_ts)
                {
                    if let Ok(idx_u32) = u32::try_from(idx_usize) {
                        if let Some(slot) = to_remove.get_mut(count) {
                            *slot = idx_u32;
                            count = count.saturating_add(1);
                        }
                        if count >= MAX_AVL_STACK {
                            break;
                        }
                    }
                }
            }
            if count == 0 {
                break;
            }
            for i in 0..count {
                if let Some(&idx) = to_remove.get(i) {
                    if let Some(n) = self.arena.node(idx) {
                        let tree = n.tree;
                        let ts = n.commit_ts;
                        self.arena.delete_active_node(idx);
                        self.arena.raise_table_watermark(tree, ts);
                    }
                }
            }
        }
    }

    /// Prunes every history entry with `commit_ts <= oldest_active_snap` in O(pruned log N).
    pub fn prune(&mut self, oldest_active_snap: u64) -> usize {
        if oldest_active_snap > self.oldest_active_snap {
            self.oldest_active_snap = oldest_active_snap;
        }
        let mut pruned = 0usize;
        let limit = self.history_ring.len();
        for _ in 0..limit {
            let expired = self
                .history_ring
                .front()
                .is_some_and(|e| e.commit_ts <= self.oldest_active_snap);
            if !expired {
                break;
            }
            if let Some(entry) = self.history_ring.pop_front() {
                let _ =
                    self.arena
                        .remove_if_matches(entry.node_idx, entry.generation, entry.commit_ts);
                pruned = pruned.saturating_add(1);
            }
        }
        self.arena.key_slab.recycle_through(self.oldest_active_snap);
        pruned
    }

    /// Sets the pinned `oldest_active_snap` watermark and prunes expired history immediately.
    pub fn set_oldest_active_snap(&mut self, oldest_active_snap: u64) -> usize {
        self.oldest_active_snap = oldest_active_snap;
        self.prune(oldest_active_snap)
    }

    /// Fixed O(1) memory footprint of the arena, history ring, and hot-key sketch in bytes.
    #[inline]
    #[must_use]
    pub const fn memory_bytes(&self) -> usize {
        self.arena
            .memory_bytes()
            .saturating_add(self.history_ring.memory_bytes())
            .saturating_add(self.hot_tracker.memory_bytes())
    }

    #[inline]
    #[must_use]
    pub const fn live_interval_count(&self) -> usize {
        self.arena.live_nodes()
    }

    #[inline]
    #[must_use]
    pub const fn history_len(&self) -> usize {
        self.history_ring.len()
    }

    #[inline]
    #[must_use]
    pub const fn staged_intent_count(&self) -> usize {
        self.staged_count
    }

    #[inline]
    #[must_use]
    pub const fn escalated_entries(&self) -> u64 {
        self.arena.escalated_entries()
    }

    #[inline]
    #[must_use]
    pub fn table_watermark(&self, tree: u64) -> u64 {
        self.arena.table_watermark(tree)
    }

    #[inline]
    #[must_use]
    pub const fn global_watermark(&self) -> u64 {
        self.arena.global_watermark()
    }

    #[inline]
    #[must_use]
    pub const fn hot_sketch(&self) -> &HotKeySketch {
        &self.hot_tracker
    }

    #[inline]
    #[must_use]
    pub const fn arena(&self) -> &IntervalArena {
        &self.arena
    }
}

/// Typed submission refusal returned by [`BoundedMpscRing`] and [`ResolverCluster`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmitError {
    Full { capacity: usize },
    PayloadTooLarge { bytes: usize, limit: usize },
    Closed,
    Corrupt,
    Internal,
}

#[repr(align(128))]
struct MpscSlot {
    /// Even (`2 * lap`) = free for producer ticket `lap`;
    /// Odd (`2 * lap + 1`) = published and ready for consumer ticket `lap`.
    seq: AtomicUsize,
    tag: AtomicU64,
    payload_len: AtomicU32,
    payload: Box<[AtomicU8]>,
}

impl MpscSlot {
    fn new(index: usize, slot_payload_bytes: usize) -> Result<Self> {
        let mut payload = Vec::new();
        payload
            .try_reserve_exact(slot_payload_bytes)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..slot_payload_bytes {
            payload.push(AtomicU8::new(0));
        }
        Ok(Self {
            seq: AtomicUsize::new(index.wrapping_mul(2)),
            tag: AtomicU64::new(0),
            payload_len: AtomicU32::new(0),
            payload: payload.into_boxed_slice(),
        })
    }

    fn write_payload(&self, tag: u64, data: &[u8]) {
        self.tag.store(tag, Ordering::Relaxed);
        let len_u32 = u32::try_from(data.len()).unwrap_or(0);
        self.payload_len.store(len_u32, Ordering::Relaxed);
        for (dst, &byte) in self.payload.iter().zip(data.iter()) {
            dst.store(byte, Ordering::Relaxed);
        }
    }

    fn read_payload(&self, out: &mut Vec<u8>) -> u64 {
        let tag = self.tag.load(Ordering::Relaxed);
        let len = usize::try_from(self.payload_len.load(Ordering::Relaxed)).unwrap_or(0);
        let bounded = len.min(self.payload.len());
        out.clear();
        if let Some(src) = self.payload.get(..bounded) {
            out.reserve(bounded);
            for cell in src {
                out.push(cell.load(Ordering::Relaxed));
            }
        }
        tag
    }
}

/// 100% safe-Rust lock-free bounded Vyukov MPSC ring with event-driven [`EventBell`] wakeups
/// (`docs/CONCURRENCY_DESIGN.md` Item 3.1, `S3.1.4`).
///
/// Uses zero `unsafe`, zero `Mutex` on push/pop, zero `Arc`, and zero per-message heap
/// allocations. Supports every power-of-two capacity `>= 1` (including `1` via even/odd sequence
/// encoding).
pub struct BoundedMpscRing {
    slots: Box<[MpscSlot]>,
    mask: usize,
    slot_payload_bytes: usize,
    tail: PaddedAtomicUsize,
    head: PaddedAtomicUsize,
    closed: AtomicBool,
    data_bell: EventBell,
    space_bell: EventBell,
}

impl BoundedMpscRing {
    /// Allocates a bounded MPSC ring of `capacity` slots (power of two `>= 1`), each holding up to
    /// `slot_payload_bytes` payload bytes.
    pub fn new(capacity: usize, slot_payload_bytes: usize) -> Result<Self> {
        if capacity == 0 || !capacity.is_power_of_two() {
            return Err(LimboError::InvalidArgument(
                "bounded_mpsc_ring: capacity must be a power of two >= 1".into(),
            ));
        }
        if u32::try_from(slot_payload_bytes).is_err() {
            return Err(LimboError::InvalidArgument(
                "bounded_mpsc_ring: slot_payload_bytes exceeds u32".into(),
            ));
        }
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(capacity)
            .map_err(|_| LimboError::OutOfMemory)?;
        for idx in 0..capacity {
            slots.push(MpscSlot::new(idx, slot_payload_bytes)?);
        }
        Ok(Self {
            slots: slots.into_boxed_slice(),
            mask: capacity.saturating_sub(1),
            slot_payload_bytes,
            tail: PaddedAtomicUsize::new(0),
            head: PaddedAtomicUsize::new(0),
            closed: AtomicBool::new(false),
            data_bell: EventBell::new(),
            space_bell: EventBell::new(),
        })
    }

    #[inline]
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    #[must_use]
    pub const fn slot_payload_bytes(&self) -> usize {
        self.slot_payload_bytes
    }

    /// Non-blocking wait-free/lock-free push. Refuses with [`SubmitError::Full`] when saturated.
    pub fn try_push(&self, tag: u64, payload: &[u8]) -> std::result::Result<(), SubmitError> {
        if payload.len() > self.slot_payload_bytes {
            return Err(SubmitError::PayloadTooLarge {
                bytes: payload.len(),
                limit: self.slot_payload_bytes,
            });
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(SubmitError::Closed);
        }
        loop {
            let pos = self.tail.0.load(Ordering::Relaxed);
            let idx = pos & self.mask;
            let Some(slot) = self.slots.get(idx) else {
                return Err(SubmitError::Internal);
            };
            let seq = slot.seq.load(Ordering::Acquire);
            let expected_free = pos.wrapping_mul(2);
            let diff = seq.wrapping_sub(expected_free);
            if diff == 0 {
                if self
                    .tail
                    .0
                    .compare_exchange_weak(
                        pos,
                        pos.wrapping_add(1),
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    slot.write_payload(tag, payload);
                    slot.seq
                        .store(expected_free.wrapping_add(1), Ordering::Release);
                    let _ = self.data_bell.ring_one();
                    return Ok(());
                }
            } else if (diff & USIZE_SIGN_BIT) != 0 {
                return Err(SubmitError::Full {
                    capacity: self.slots.len(),
                });
            } else {
                std::hint::spin_loop();
            }
        }
    }

    /// Event-driven backpressure push: waits on `space_bell` when saturated until space opens or
    /// `deadline` expires (zero polling, zero sleep).
    pub fn push_until(
        &self,
        tag: u64,
        payload: &[u8],
        deadline: Instant,
    ) -> std::result::Result<(), SubmitError> {
        loop {
            let space_epoch = self.space_bell.epoch();
            match self.try_push(tag, payload) {
                Ok(()) => return Ok(()),
                Err(SubmitError::Full { capacity }) => {
                    if self.closed.load(Ordering::Acquire) {
                        return Err(SubmitError::Closed);
                    }
                    if self.space_bell.wait_until(space_epoch, deadline).is_none() {
                        return Err(SubmitError::Full { capacity });
                    }
                }
                Err(other) => return Err(other),
            }
        }
    }

    fn push_blocking(&self, tag: u64, payload: &[u8]) -> std::result::Result<(), SubmitError> {
        loop {
            let space_epoch = self.space_bell.epoch();
            match self.try_push(tag, payload) {
                Ok(()) => return Ok(()),
                Err(SubmitError::Full { .. }) => {
                    if self.closed.load(Ordering::Acquire) {
                        return Err(SubmitError::Closed);
                    }
                    let _ = self.space_bell.wait_since(space_epoch);
                }
                Err(other) => return Err(other),
            }
        }
    }

    /// Single-consumer non-blocking pop (zero CAS) copying payload into caller's reusable `out`.
    pub fn try_pop(&self, out: &mut Vec<u8>) -> Option<u64> {
        let head = self.head.0.load(Ordering::Relaxed);
        let idx = head & self.mask;
        let slot = self.slots.get(idx)?;
        let expected_ready = head.wrapping_mul(2).wrapping_add(1);
        if slot.seq.load(Ordering::Acquire) != expected_ready {
            return None;
        }
        let tag = slot.read_payload(out);
        let next_free = head.wrapping_add(self.slots.len()).wrapping_mul(2);
        slot.seq.store(next_free, Ordering::Release);
        self.head.0.store(head.wrapping_add(1), Ordering::Relaxed);
        let _ = self.space_bell.ring_all();
        Some(tag)
    }

    /// Single-consumer event-driven pop waiting on `data_bell` until a message arrives, the ring
    /// closes and drains completely, or `deadline` expires.
    pub fn wait_pop(&self, out: &mut Vec<u8>, deadline: Option<Instant>) -> Option<u64> {
        loop {
            let data_epoch = self.data_bell.epoch();
            if let Some(tag) = self.try_pop(out) {
                return Some(tag);
            }
            if self.closed.load(Ordering::Acquire) {
                return self.try_pop(out);
            }
            match deadline {
                Some(dl) => {
                    self.data_bell.wait_until(data_epoch, dl)?;
                }
                None => {
                    let _ = self.data_bell.wait_since(data_epoch);
                }
            }
        }
    }

    /// Marks the ring closed and wakes all parked producers and the consumer.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.data_bell.ring_all();
        let _ = self.space_bell.ring_all();
    }

    #[inline]
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    #[must_use]
    pub const fn data_bell(&self) -> &EventBell {
        &self.data_bell
    }

    #[inline]
    #[must_use]
    pub const fn space_bell(&self) -> &EventBell {
        &self.space_bell
    }
}

/// Deterministic range-aware keyspace partitioner for [`ResolverCluster`].
#[derive(Clone, Debug)]
pub enum ShardRouter {
    /// Uniformly splits the 64-bit big-endian key prefix across a power-of-two `shard_count`.
    UniformPrefix { shard_count: usize },
    /// Partitions strictly by `tree % shard_count` (power-of-two `shard_count`).
    ByTree { shard_count: usize },
    /// Sorted byte-slice split keys `[s_1, ..., s_{R-1}]` dividing keyspace into `R` contiguous
    /// ranges (`(-inf, s_1)`, `[s_1, s_2)`, ..., `[s_{R-1}, +inf)`).
    Boundaries { splits: Box<[Box<[u8]>]> },
}

impl ShardRouter {
    fn validate(&self) -> Result<()> {
        match self {
            Self::UniformPrefix { shard_count } | Self::ByTree { shard_count } => {
                if *shard_count == 0 || !shard_count.is_power_of_two() {
                    return Err(LimboError::InvalidArgument(
                        "shard_router: shard_count must be a power of two >= 1".into(),
                    ));
                }
            }
            Self::Boundaries { splits } => {
                for pair in splits.windows(2) {
                    if let (Some(a), Some(b)) = (pair.first(), pair.get(1)) {
                        if a.as_ref() >= b.as_ref() {
                            return Err(LimboError::InvalidArgument(
                                "shard_router: boundary splits must be strictly ascending".into(),
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Total number of shards addressed by this router.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        match self {
            Self::UniformPrefix { shard_count } | Self::ByTree { shard_count } => {
                (*shard_count).max(1)
            }
            Self::Boundaries { splits } => splits.len().saturating_add(1),
        }
    }

    /// Maps a single `(tree, key)` to its owning shard index in `0..shard_count()`.
    #[must_use]
    pub fn route_key(&self, tree: u64, key: &[u8]) -> usize {
        match self {
            Self::UniformPrefix { shard_count } => {
                let count = (*shard_count).max(1);
                if count == 1 {
                    return 0;
                }
                let bits = count.trailing_zeros();
                let shift = 64u32.saturating_sub(bits);
                let bucket = key_prefix_u64(key).wrapping_shr(shift);
                usize::try_from(bucket)
                    .unwrap_or(0)
                    .min(count.saturating_sub(1))
            }
            Self::ByTree { shard_count } => {
                let count = (*shard_count).max(1);
                let mask = u64::try_from(count.saturating_sub(1)).unwrap_or(0);
                usize::try_from(tree & mask).unwrap_or(0)
            }
            Self::Boundaries { splits } => splits.partition_point(|split| split.as_ref() <= key),
        }
    }

    /// Returns the exact inclusive contiguous range of shards that could contain any key in
    /// `[lo, hi]` on `tree`.
    #[must_use]
    pub fn route_span(&self, tree: u64, lo: &[u8], hi: &[u8]) -> RangeInclusive<usize> {
        match self {
            Self::ByTree { .. } => {
                let s = self.route_key(tree, lo);
                s..=s
            }
            Self::UniformPrefix { .. } | Self::Boundaries { .. } => {
                let s_lo = self.route_key(tree, lo);
                let s_hi = self.route_key(tree, hi);
                if s_lo <= s_hi {
                    s_lo..=s_hi
                } else {
                    s_hi..=s_lo
                }
            }
        }
    }
}

/// Configuration for [`ResolverCluster`].
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub router: ShardRouter,
    pub ring_capacity: usize,
    pub slot_payload_bytes: usize,
    pub shard_budget: ShardBudgetConfig,
}

impl ClusterConfig {
    /// Derives shard count from [`MachineProfile::shard_count`] and shard capacities from the
    /// caller's byte budget (zero picked constants).
    pub fn from_profile(
        profile: &MachineProfile,
        ring_capacity: usize,
        slot_payload_bytes: usize,
        shard_budget_bytes: usize,
        sketch_depth: usize,
    ) -> Result<Self> {
        let shard_budget = ShardBudgetConfig::from_byte_budget(shard_budget_bytes, sketch_depth)?;
        Ok(Self {
            router: ShardRouter::UniformPrefix {
                shard_count: profile.shard_count(),
            },
            ring_capacity,
            slot_payload_bytes,
            shard_budget,
        })
    }
}

/// Cluster-wide aggregate resolution counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusterStats {
    pub single_shard_commits: u64,
    pub multi_shard_commits: u64,
    pub aborts: u64,
    pub multi_shard_aborts: u64,
}

/// Per-shard observable state snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardSnapshotStats {
    pub live_intervals: u64,
    pub history_len: u64,
    pub staged_intents: u64,
    pub escalated_entries: u64,
    pub committed_total: u64,
    pub aborted_total: u64,
}

const MSG_SINGLE_RESOLVE: u8 = 1;
const MSG_MULTI_PREPARE: u8 = 2;
const MSG_MULTI_COMMIT: u8 = 3;
const MSG_MULTI_ABORT: u8 = 4;
const MSG_PRUNE: u8 = 5;

const RESP_PENDING: u8 = 0;
const RESP_COMMITTED: u8 = 1;
const RESP_PREPARED: u8 = 2;
const RESP_ABORTED: u8 = 3;
const RESP_OK: u8 = 4;
const RESP_ERR: u8 = 5;

fn pack_msg_tag(op: u8, resp_slot: u32) -> u64 {
    u64::from(op).wrapping_shl(32) | u64::from(resp_slot)
}

fn unpack_msg_tag(tag: u64) -> (u8, u32) {
    let op = u8::try_from(tag.wrapping_shr(32) & 0xFF).unwrap_or(0);
    let slot = u32::try_from(tag & 0xFFFF_FFFF).unwrap_or(0);
    (op, slot)
}

#[repr(align(128))]
struct ResponseSlot {
    in_use: AtomicBool,
    status: AtomicU8,
    value_a: AtomicU64,
    value_b: AtomicU64,
    bell: EventBell,
}

impl ResponseSlot {
    const fn new() -> Self {
        Self {
            in_use: AtomicBool::new(false),
            status: AtomicU8::new(RESP_PENDING),
            value_a: AtomicU64::new(0),
            value_b: AtomicU64::new(0),
            bell: EventBell::new(),
        }
    }

    fn complete(&self, status: u8, value_a: u64, value_b: u64) {
        self.value_a.store(value_a, Ordering::Relaxed);
        self.value_b.store(value_b, Ordering::Relaxed);
        self.status.store(status, Ordering::Release);
        let _ = self.bell.ring_one();
    }

    fn wait_until(&self, seen_epoch: u64, deadline: Instant) -> Option<(u8, u64, u64)> {
        let mut epoch = seen_epoch;
        loop {
            let st = self.status.load(Ordering::Acquire);
            if st != RESP_PENDING {
                return Some((
                    st,
                    self.value_a.load(Ordering::Relaxed),
                    self.value_b.load(Ordering::Relaxed),
                ));
            }
            epoch = self.bell.wait_until(epoch, deadline)?;
        }
    }
}

struct ClaimedResponse<'a> {
    mailbox: &'a ShardMailbox,
    slot_idx: u32,
    initial_epoch: u64,
}

impl Drop for ClaimedResponse<'_> {
    fn drop(&mut self) {
        if let Ok(idx) = usize::try_from(self.slot_idx) {
            if let Some(slot) = self.mailbox.responses.get(idx) {
                slot.status.store(RESP_PENDING, Ordering::Relaxed);
                slot.in_use.store(false, Ordering::Release);
                let _ = self.mailbox.resp_bell.ring_one();
            }
        }
    }
}

struct ShardAtomicStats {
    live_intervals: AtomicU64,
    history_len: AtomicU64,
    staged_intents: AtomicU64,
    escalated_entries: AtomicU64,
    committed_total: AtomicU64,
    aborted_total: AtomicU64,
}

impl ShardAtomicStats {
    const fn new() -> Self {
        Self {
            live_intervals: AtomicU64::new(0),
            history_len: AtomicU64::new(0),
            staged_intents: AtomicU64::new(0),
            escalated_entries: AtomicU64::new(0),
            committed_total: AtomicU64::new(0),
            aborted_total: AtomicU64::new(0),
        }
    }

    fn publish_from(&self, shard: &ResolverShard) {
        self.live_intervals.store(
            u64::try_from(shard.live_interval_count()).unwrap_or(u64::MAX),
            Ordering::Release,
        );
        self.history_len.store(
            u64::try_from(shard.history_len()).unwrap_or(u64::MAX),
            Ordering::Release,
        );
        self.staged_intents.store(
            u64::try_from(shard.staged_intent_count()).unwrap_or(u64::MAX),
            Ordering::Release,
        );
        self.escalated_entries
            .store(shard.escalated_entries(), Ordering::Release);
    }

    fn snapshot(&self) -> ShardSnapshotStats {
        ShardSnapshotStats {
            live_intervals: self.live_intervals.load(Ordering::Acquire),
            history_len: self.history_len.load(Ordering::Acquire),
            staged_intents: self.staged_intents.load(Ordering::Acquire),
            escalated_entries: self.escalated_entries.load(Ordering::Acquire),
            committed_total: self.committed_total.load(Ordering::Acquire),
            aborted_total: self.aborted_total.load(Ordering::Acquire),
        }
    }
}

struct ShardMailbox {
    ring: BoundedMpscRing,
    responses: Box<[ResponseSlot]>,
    claim_hint: PaddedAtomicUsize,
    resp_bell: EventBell,
    hlc: HlcClock,
    stats: ShardAtomicStats,
}

impl ShardMailbox {
    fn new(ring_capacity: usize, slot_payload_bytes: usize) -> Result<Self> {
        let ring = BoundedMpscRing::new(ring_capacity, slot_payload_bytes)?;
        let mut responses = Vec::new();
        responses
            .try_reserve_exact(ring_capacity)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..ring_capacity {
            responses.push(ResponseSlot::new());
        }
        Ok(Self {
            ring,
            responses: responses.into_boxed_slice(),
            claim_hint: PaddedAtomicUsize::new(0),
            resp_bell: EventBell::new(),
            hlc: HlcClock::new(),
            stats: ShardAtomicStats::new(),
        })
    }

    fn try_claim_response(&self) -> std::result::Result<ClaimedResponse<'_>, SubmitError> {
        let cap = self.responses.len();
        let start = self.claim_hint.0.fetch_add(1, Ordering::Relaxed);
        for step in 0..cap {
            let idx = start.wrapping_add(step).checked_rem(cap).unwrap_or(0);
            if let Some(slot) = self.responses.get(idx) {
                if slot
                    .in_use
                    .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    slot.status.store(RESP_PENDING, Ordering::Relaxed);
                    let initial_epoch = slot.bell.epoch();
                    let slot_idx = u32::try_from(idx).map_err(|_| SubmitError::Internal)?;
                    return Ok(ClaimedResponse {
                        mailbox: self,
                        slot_idx,
                        initial_epoch,
                    });
                }
            }
        }
        Err(SubmitError::Full { capacity: cap })
    }

    fn claim_response_until(
        &self,
        deadline: Instant,
    ) -> std::result::Result<ClaimedResponse<'_>, SubmitError> {
        loop {
            let epoch = self.resp_bell.epoch();
            match self.try_claim_response() {
                Ok(claim) => return Ok(claim),
                Err(SubmitError::Full { capacity }) => {
                    if self.ring.is_closed() {
                        return Err(SubmitError::Closed);
                    }
                    if self.resp_bell.wait_until(epoch, deadline).is_none() {
                        return Err(SubmitError::Full { capacity });
                    }
                }
                Err(other) => return Err(other),
            }
        }
    }

    fn claim_response_blocking(&self) -> std::result::Result<ClaimedResponse<'_>, SubmitError> {
        loop {
            let epoch = self.resp_bell.epoch();
            match self.try_claim_response() {
                Ok(claim) => return Ok(claim),
                Err(SubmitError::Full { .. }) => {
                    if self.ring.is_closed() {
                        return Err(SubmitError::Closed);
                    }
                    let _ = self.resp_bell.wait_since(epoch);
                }
                Err(other) => return Err(other),
            }
        }
    }

    fn complete_response(&self, slot_idx: u32, status: u8, value_a: u64, value_b: u64) {
        if let Ok(idx) = usize::try_from(slot_idx) {
            if let Some(slot) = self.responses.get(idx) {
                slot.complete(status, value_a, value_b);
            }
        }
    }
}

struct MsgReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> MsgReader<'a> {
    const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let s = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).and_then(|b| b.first().copied())
    }

    fn u32_usize(&mut self) -> Option<usize> {
        let b: [u8; 4] = self.take(4)?.try_into().ok()?;
        usize::try_from(u32::from_le_bytes(b)).ok()
    }

    fn u64(&mut self) -> Option<u64> {
        let b: [u8; 8] = self.take(8)?.try_into().ok()?;
        Some(u64::from_le_bytes(b))
    }
}

struct ResolveArgs<'a> {
    txn_id: u64,
    snap_ts: u64,
    physical_us: u64,
    validation: ValidationMode,
    read_points: &'a [ReadPoint<'a>],
    read_spans: &'a [ReadSpan<'a>],
    write_keys: &'a [WriteKey<'a>],
    deadline: Instant,
}

fn encode_resolve_msg(
    out: &mut Vec<u8>,
    args: &ResolveArgs<'_>,
) -> std::result::Result<(), SubmitError> {
    out.clear();
    let rp_len = u32::try_from(args.read_points.len()).map_err(|_| SubmitError::Internal)?;
    let rs_len = u32::try_from(args.read_spans.len()).map_err(|_| SubmitError::Internal)?;
    let wk_len = u32::try_from(args.write_keys.len()).map_err(|_| SubmitError::Internal)?;

    out.extend_from_slice(&args.txn_id.to_le_bytes());
    out.extend_from_slice(&args.snap_ts.to_le_bytes());
    out.extend_from_slice(&args.physical_us.to_le_bytes());
    out.push(args.validation as u8);
    out.extend_from_slice(&rp_len.to_le_bytes());
    out.extend_from_slice(&rs_len.to_le_bytes());
    out.extend_from_slice(&wk_len.to_le_bytes());

    for rp in args.read_points {
        let klen = u32::try_from(rp.key.len()).map_err(|_| SubmitError::Internal)?;
        out.extend_from_slice(&rp.tree.to_le_bytes());
        out.extend_from_slice(&klen.to_le_bytes());
        out.extend_from_slice(rp.key);
    }
    for rs in args.read_spans {
        let lo_len = u32::try_from(rs.lo.len()).map_err(|_| SubmitError::Internal)?;
        let hi_len = u32::try_from(rs.hi.len()).map_err(|_| SubmitError::Internal)?;
        out.extend_from_slice(&rs.tree.to_le_bytes());
        out.push(u8::from(rs.lo_inclusive));
        out.push(u8::from(rs.hi_inclusive));
        out.extend_from_slice(&lo_len.to_le_bytes());
        out.extend_from_slice(rs.lo);
        out.extend_from_slice(&hi_len.to_le_bytes());
        out.extend_from_slice(rs.hi);
    }
    for wk in args.write_keys {
        let klen = u32::try_from(wk.key.len()).map_err(|_| SubmitError::Internal)?;
        out.extend_from_slice(&wk.tree.to_le_bytes());
        out.extend_from_slice(&klen.to_le_bytes());
        out.extend_from_slice(wk.key);
    }
    Ok(())
}

fn shard_advance_hlc(hlc: &HlcClock, physical_us: u64, min_ts: u64) -> Result<HlcTimestamp> {
    if (HlcTimestamp::MIN_RAW..=HlcTimestamp::MAX_RAW).contains(&min_ts) {
        let remote = HlcTimestamp::from_raw(min_ts)?;
        hlc.observe(physical_us, remote)
    } else {
        hlc.tick(physical_us)
    }
}

fn run_shard_worker(mut shard: ResolverShard, mailbox: Arc<ShardMailbox>) {
    let mut scratch = Vec::new();
    let _ = scratch.try_reserve(mailbox.ring.slot_payload_bytes());

    while let Some(tag) = mailbox.ring.wait_pop(&mut scratch, None) {
        let (op, resp_slot) = unpack_msg_tag(tag);
        match op {
            MSG_SINGLE_RESOLVE | MSG_MULTI_PREPARE => {
                process_resolve_or_prepare(&mut shard, &mailbox, op, resp_slot, &scratch);
            }
            MSG_MULTI_COMMIT => {
                let mut r = MsgReader::new(&scratch);
                if let (Some(intent_id), Some(commit_ts), Some(physical_us)) =
                    (r.u64(), r.u64(), r.u64())
                {
                    let _ = shard_advance_hlc(&mailbox.hlc, physical_us, commit_ts);
                    match shard.commit_prepared(intent_id, commit_ts) {
                        Ok(()) => {
                            mailbox
                                .stats
                                .committed_total
                                .fetch_add(1, Ordering::Relaxed);
                            mailbox.stats.publish_from(&shard);
                            mailbox.complete_response(resp_slot, RESP_COMMITTED, commit_ts, 0);
                        }
                        Err(_) => {
                            mailbox.stats.publish_from(&shard);
                            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
                        }
                    }
                } else {
                    mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
                }
            }
            MSG_MULTI_ABORT => {
                let mut r = MsgReader::new(&scratch);
                if let Some(intent_id) = r.u64() {
                    let _ = shard.abort_prepared(intent_id);
                    mailbox.stats.publish_from(&shard);
                    mailbox.complete_response(resp_slot, RESP_OK, 0, 0);
                } else {
                    mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
                }
            }
            MSG_PRUNE => {
                let mut r = MsgReader::new(&scratch);
                if let Some(oldest_snap) = r.u64() {
                    let _ = shard.prune(oldest_snap);
                    mailbox.stats.publish_from(&shard);
                    mailbox.complete_response(resp_slot, RESP_OK, 0, 0);
                } else {
                    mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
                }
            }
            _ => {
                mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            }
        }
    }
}

fn process_resolve_or_prepare(
    shard: &mut ResolverShard,
    mailbox: &ShardMailbox,
    op: u8,
    resp_slot: u32,
    payload: &[u8],
) {
    let mut r = MsgReader::new(payload);
    let (
        Some(txn_id),
        Some(snap_ts),
        Some(physical_us),
        Some(val_raw),
        Some(rp_count),
        Some(rs_count),
        Some(wk_count),
    ) = (
        r.u64(),
        r.u64(),
        r.u64(),
        r.u8(),
        r.u32_usize(),
        r.u32_usize(),
        r.u32_usize(),
    )
    else {
        mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
        return;
    };
    let Some(validation) = ValidationMode::from_u8(val_raw) else {
        mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
        return;
    };

    let mut read_points: SmallVec<[ReadPoint<'_>; 8]> = SmallVec::new();
    for _ in 0..rp_count {
        let (Some(tree), Some(klen)) = (r.u64(), r.u32_usize()) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        let Some(key) = r.take(klen) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        read_points.push(ReadPoint { tree, key });
    }

    let mut read_spans: SmallVec<[ReadSpan<'_>; 4]> = SmallVec::new();
    for _ in 0..rs_count {
        let (Some(tree), Some(lo_inc), Some(hi_inc), Some(lo_len)) =
            (r.u64(), r.u8(), r.u8(), r.u32_usize())
        else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        let Some(lo) = r.take(lo_len) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        let Some(hi_len) = r.u32_usize() else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        let Some(hi) = r.take(hi_len) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        read_spans.push(ReadSpan {
            tree,
            lo,
            hi,
            lo_inclusive: lo_inc != 0,
            hi_inclusive: hi_inc != 0,
        });
    }

    let mut write_keys: SmallVec<[WriteKey<'_>; 8]> = SmallVec::new();
    for _ in 0..wk_count {
        let (Some(tree), Some(klen)) = (r.u64(), r.u32_usize()) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        let Some(key) = r.take(klen) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        write_keys.push(WriteKey { tree, key });
    }

    let req = ResolveRequest {
        txn_id,
        snap_ts,
        validation,
        read_points: &read_points,
        read_spans: &read_spans,
        write_keys: &write_keys,
    };

    if op == MSG_SINGLE_RESOLVE {
        let Ok(commit_hlc) = shard_advance_hlc(&mailbox.hlc, physical_us, snap_ts) else {
            mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            return;
        };
        let verdict = shard.resolve_one(&req, commit_hlc.as_u64());
        match verdict {
            ResolveVerdict::CommitAt(ts) => {
                mailbox
                    .stats
                    .committed_total
                    .fetch_add(1, Ordering::Relaxed);
                mailbox.stats.publish_from(shard);
                mailbox.complete_response(resp_slot, RESP_COMMITTED, ts, 0);
            }
            ResolveVerdict::AbortSerialization => {
                mailbox.stats.aborted_total.fetch_add(1, Ordering::Relaxed);
                mailbox.stats.publish_from(shard);
                mailbox.complete_response(resp_slot, RESP_ABORTED, 0, 0);
            }
        }
    } else {
        match shard.prepare_multi(&req) {
            Ok(intent_id) => {
                let Ok(shard_hlc) = shard_advance_hlc(&mailbox.hlc, physical_us, snap_ts) else {
                    let _ = shard.abort_prepared(intent_id);
                    mailbox.stats.publish_from(shard);
                    mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
                    return;
                };
                mailbox.stats.publish_from(shard);
                mailbox.complete_response(resp_slot, RESP_PREPARED, intent_id, shard_hlc.as_u64());
            }
            Err(ResolveVerdict::AbortSerialization) => {
                mailbox.stats.aborted_total.fetch_add(1, Ordering::Relaxed);
                mailbox.stats.publish_from(shard);
                mailbox.complete_response(resp_slot, RESP_ABORTED, 0, 0);
            }
            Err(ResolveVerdict::CommitAt(_)) => {
                mailbox.complete_response(resp_slot, RESP_ERR, 0, 0);
            }
        }
    }
}

/// Sharded lock-free Resolver cluster running one single-owner [`ResolverShard`] actor per shard
/// behind a bounded wait-free [`BoundedMpscRing`] (`docs/CONCURRENCY_DESIGN.md` Item 3.1).
///
/// - **Single-shard commits:** 1 MPSC hop, zero cross-shard coordination, zero staging.
/// - **Multi-shard commits:** parallel `Prepare` across all touched shards; commits atomically at
///   one causal [`HlcClock`] timestamp iff every shard prepares cleanly, else aborts every
///   prepared shard atomically with zero leaked write timestamps (`S3.1.3`).
pub struct ResolverCluster {
    router: ShardRouter,
    mailboxes: Box<[Arc<ShardMailbox>]>,
    workers: Vec<JoinHandle<()>>,
    cluster_hlc: HlcClock,
    single_shard_commits: AtomicU64,
    multi_shard_commits: AtomicU64,
    aborts: AtomicU64,
    multi_shard_aborts: AtomicU64,
}

impl ResolverCluster {
    /// Spawns `config.router.shard_count()` single-owner event-driven shard actors.
    pub fn start(config: ClusterConfig) -> Result<Self> {
        config.router.validate()?;
        let shard_count = config.router.shard_count();
        let mut mailboxes = Vec::new();
        mailboxes
            .try_reserve_exact(shard_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut workers = Vec::new();
        workers
            .try_reserve_exact(shard_count)
            .map_err(|_| LimboError::OutOfMemory)?;

        for shard_id in 0..shard_count {
            let shard = ResolverShard::new(config.shard_budget)?;
            let mailbox = Arc::new(ShardMailbox::new(
                config.ring_capacity,
                config.slot_payload_bytes,
            )?);
            let worker_mb = Arc::clone(&mailbox);
            let handle = thread::Builder::new()
                .name(format!("amphora-resolver-{shard_id}"))
                .spawn(move || run_shard_worker(shard, worker_mb))
                .map_err(|err| {
                    LimboError::InternalError(format!(
                        "failed to spawn resolver shard thread: {err}"
                    ))
                })?;
            mailboxes.push(mailbox);
            workers.push(handle);
        }

        Ok(Self {
            router: config.router,
            mailboxes: mailboxes.into_boxed_slice(),
            workers,
            cluster_hlc: HlcClock::new(),
            single_shard_commits: AtomicU64::new(0),
            multi_shard_commits: AtomicU64::new(0),
            aborts: AtomicU64::new(0),
            multi_shard_aborts: AtomicU64::new(0),
        })
    }

    /// Validates a pre-encoded [`EnvelopeSlice`] using the host physical wall clock for HLC stamps.
    pub fn resolve_envelope(
        &self,
        envelope: EnvelopeSlice<'_>,
        validation: ValidationMode,
        read_points: &[ReadPoint<'_>],
        read_spans: &[ReadSpan<'_>],
        deadline: Instant,
    ) -> std::result::Result<ResolveVerdict, SubmitError> {
        let physical_us = HlcClock::system_now_us().map_err(|_| SubmitError::Internal)?;
        self.resolve_envelope_at_pt(
            envelope,
            validation,
            read_points,
            read_spans,
            physical_us,
            deadline,
        )
    }

    /// Validates a pre-encoded [`EnvelopeSlice`] using an explicit `physical_us` clock reading
    /// (enabling deterministic causal testing without wall-clock dependence).
    pub fn resolve_envelope_at_pt(
        &self,
        envelope: EnvelopeSlice<'_>,
        validation: ValidationMode,
        read_points: &[ReadPoint<'_>],
        read_spans: &[ReadSpan<'_>],
        physical_us: u64,
        deadline: Instant,
    ) -> std::result::Result<ResolveVerdict, SubmitError> {
        let mut all_writes: SmallVec<[WriteKey<'_>; 8]> = SmallVec::new();
        for span_res in envelope.key_spans() {
            let span = span_res.map_err(|_| SubmitError::Corrupt)?;
            all_writes.push(WriteKey {
                tree: span.tree,
                key: span.key,
            });
        }

        let mut touched: SmallVec<[usize; 8]> = SmallVec::new();
        let mut add_shard = |s: usize| {
            if !touched.contains(&s) {
                touched.push(s);
            }
        };
        for wk in &all_writes {
            add_shard(self.router.route_key(wk.tree, wk.key));
        }
        for rp in read_points {
            add_shard(self.router.route_key(rp.tree, rp.key));
        }
        for rs in read_spans {
            for s in self.router.route_span(rs.tree, rs.lo, rs.hi) {
                add_shard(s);
            }
        }
        if touched.is_empty() {
            touched.push(0);
        }
        touched.sort_unstable();

        let args = ResolveArgs {
            txn_id: envelope.txn_id(),
            snap_ts: envelope.snap_ts(),
            physical_us,
            validation,
            read_points,
            read_spans,
            write_keys: &all_writes,
            deadline,
        };

        if touched.len() == 1 {
            let shard_id = touched.first().copied().unwrap_or(0);
            return self.resolve_single_shard(shard_id, &args);
        }

        self.resolve_multi_shard(&touched, &args)
    }

    /// Fail-closed boundary entry point decoding raw bytes via [`EnvelopeSlice::decode`] before
    /// routing to the cluster.
    pub fn resolve_bytes(
        &self,
        raw_envelope: &[u8],
        validation: ValidationMode,
        read_points: &[ReadPoint<'_>],
        read_spans: &[ReadSpan<'_>],
        deadline: Instant,
    ) -> Result<std::result::Result<ResolveVerdict, SubmitError>> {
        let slice = EnvelopeSlice::decode(raw_envelope)?;
        Ok(self.resolve_envelope(slice, validation, read_points, read_spans, deadline))
    }

    fn resolve_single_shard(
        &self,
        shard_id: usize,
        args: &ResolveArgs<'_>,
    ) -> std::result::Result<ResolveVerdict, SubmitError> {
        let mailbox = self.mailboxes.get(shard_id).ok_or(SubmitError::Internal)?;
        let claim = mailbox.claim_response_until(args.deadline)?;
        let mut msg = Vec::new();
        encode_resolve_msg(&mut msg, args)?;
        let tag = pack_msg_tag(MSG_SINGLE_RESOLVE, claim.slot_idx);
        mailbox.ring.push_until(tag, &msg, args.deadline)?;

        let slot_usize = usize::try_from(claim.slot_idx).map_err(|_| SubmitError::Internal)?;
        let resp_slot = mailbox
            .responses
            .get(slot_usize)
            .ok_or(SubmitError::Internal)?;
        let Some((status, val_a, _)) = resp_slot.wait_until(claim.initial_epoch, args.deadline)
        else {
            return Err(SubmitError::Full {
                capacity: mailbox.ring.capacity(),
            });
        };
        match status {
            RESP_COMMITTED => {
                self.single_shard_commits.fetch_add(1, Ordering::Relaxed);
                Ok(ResolveVerdict::CommitAt(val_a))
            }
            RESP_ABORTED => {
                self.aborts.fetch_add(1, Ordering::Relaxed);
                Ok(ResolveVerdict::AbortSerialization)
            }
            _ => Err(SubmitError::Internal),
        }
    }

    fn resolve_multi_shard(
        &self,
        touched: &[usize],
        args: &ResolveArgs<'_>,
    ) -> std::result::Result<ResolveVerdict, SubmitError> {
        // Phase 1: submit Prepare to every touched shard in parallel.
        let mut pending: SmallVec<[(usize, ClaimedResponse<'_>); 8]> = SmallVec::new();
        let mut msg = Vec::new();
        let mut shard_rp: SmallVec<[ReadPoint<'_>; 8]> = SmallVec::new();
        let mut shard_rs: SmallVec<[ReadSpan<'_>; 4]> = SmallVec::new();
        let mut shard_wk: SmallVec<[WriteKey<'_>; 8]> = SmallVec::new();

        let mut dispatch_err: Option<SubmitError> = None;
        for &shard_id in touched {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                dispatch_err = Some(SubmitError::Internal);
                break;
            };
            let claim = match mailbox.claim_response_until(args.deadline) {
                Ok(c) => c,
                Err(e) => {
                    dispatch_err = Some(e);
                    break;
                }
            };
            shard_rp.clear();
            for &rp in args.read_points {
                if self.router.route_key(rp.tree, rp.key) == shard_id {
                    shard_rp.push(rp);
                }
            }
            shard_rs.clear();
            for &rs in args.read_spans {
                let range = self.router.route_span(rs.tree, rs.lo, rs.hi);
                if range.contains(&shard_id) {
                    shard_rs.push(rs);
                }
            }
            shard_wk.clear();
            for &wk in args.write_keys {
                if self.router.route_key(wk.tree, wk.key) == shard_id {
                    shard_wk.push(wk);
                }
            }
            let shard_args = ResolveArgs {
                txn_id: args.txn_id,
                snap_ts: args.snap_ts,
                physical_us: args.physical_us,
                validation: args.validation,
                read_points: &shard_rp,
                read_spans: &shard_rs,
                write_keys: &shard_wk,
                deadline: args.deadline,
            };
            if let Err(e) = encode_resolve_msg(&mut msg, &shard_args) {
                dispatch_err = Some(e);
                break;
            }
            let tag = pack_msg_tag(MSG_MULTI_PREPARE, claim.slot_idx);
            if let Err(e) = mailbox.ring.push_until(tag, &msg, args.deadline) {
                dispatch_err = Some(e);
                break;
            }
            pending.push((shard_id, claim));
        }

        // Collect all Phase 1 verdicts without abandoning any already-enqueued Prepare so no
        // staged intent can ever leak on a partial dispatch failure or deadline expiry.
        let mut prepared: SmallVec<[(usize, u64); 8]> = SmallVec::new();
        let mut all_prepared = dispatch_err.is_none();
        let mut max_hlc_raw = args.snap_ts;

        for (shard_id, claim) in pending {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                all_prepared = false;
                continue;
            };
            let Ok(slot_usize) = usize::try_from(claim.slot_idx) else {
                all_prepared = false;
                continue;
            };
            let Some(resp_slot) = mailbox.responses.get(slot_usize) else {
                all_prepared = false;
                continue;
            };
            let mut epoch = claim.initial_epoch;
            let reply = loop {
                let st = resp_slot.status.load(Ordering::Acquire);
                if st != RESP_PENDING {
                    break Some((
                        st,
                        resp_slot.value_a.load(Ordering::Relaxed),
                        resp_slot.value_b.load(Ordering::Relaxed),
                    ));
                }
                if mailbox.ring.is_closed() {
                    break None;
                }
                epoch = resp_slot.bell.wait_since(epoch);
            };
            match reply {
                Some((RESP_PREPARED, intent_id, shard_hlc)) => {
                    prepared.push((shard_id, intent_id));
                    if shard_hlc > max_hlc_raw {
                        max_hlc_raw = shard_hlc;
                    }
                }
                Some((RESP_ABORTED, _, _)) => {
                    all_prepared = false;
                }
                Some(_) => {
                    all_prepared = false;
                    if dispatch_err.is_none() {
                        dispatch_err = Some(SubmitError::Internal);
                    }
                }
                None => {
                    all_prepared = false;
                    if dispatch_err.is_none() {
                        dispatch_err = Some(SubmitError::Closed);
                    }
                }
            }
        }

        // Phase 2a: ANY shard conflicted or failed -> atomically abort EVERY prepared shard
        // before returning so zero staged intents or write timestamps leak!
        if !all_prepared {
            self.abort_prepared_shards(&prepared);
            if let Some(err) = dispatch_err {
                return Err(err);
            }
            self.aborts.fetch_add(1, Ordering::Relaxed);
            self.multi_shard_aborts.fetch_add(1, Ordering::Relaxed);
            return Ok(ResolveVerdict::AbortSerialization);
        }

        // Phase 2b: ALL touched shards prepared cleanly -> assign one unified causal HLC commit
        // timestamp and commit all prepared shards in parallel!
        let Ok(commit_hlc) = shard_advance_hlc(&self.cluster_hlc, args.physical_us, max_hlc_raw)
        else {
            self.abort_prepared_shards(&prepared);
            return Err(SubmitError::Internal);
        };
        let commit_ts = commit_hlc.as_u64();

        let mut commit_waiters: SmallVec<[(usize, ClaimedResponse<'_>); 8]> = SmallVec::new();
        let mut commit_buf = [0u8; 24];
        for &(shard_id, intent_id) in &prepared {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                return Err(SubmitError::Internal);
            };
            let claim = mailbox.claim_response_blocking()?;
            if let Some(s) = commit_buf.get_mut(0..8) {
                s.copy_from_slice(&intent_id.to_le_bytes());
            }
            if let Some(s) = commit_buf.get_mut(8..16) {
                s.copy_from_slice(&commit_ts.to_le_bytes());
            }
            if let Some(s) = commit_buf.get_mut(16..24) {
                s.copy_from_slice(&args.physical_us.to_le_bytes());
            }
            let tag = pack_msg_tag(MSG_MULTI_COMMIT, claim.slot_idx);
            mailbox.ring.push_blocking(tag, &commit_buf)?;
            commit_waiters.push((shard_id, claim));
        }
        for (shard_id, claim) in commit_waiters {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                return Err(SubmitError::Internal);
            };
            let Ok(slot_usize) = usize::try_from(claim.slot_idx) else {
                return Err(SubmitError::Internal);
            };
            let Some(resp_slot) = mailbox.responses.get(slot_usize) else {
                return Err(SubmitError::Internal);
            };
            let mut epoch = claim.initial_epoch;
            let status = loop {
                let st = resp_slot.status.load(Ordering::Acquire);
                if st != RESP_PENDING {
                    break st;
                }
                if mailbox.ring.is_closed() {
                    break RESP_ERR;
                }
                epoch = resp_slot.bell.wait_since(epoch);
            };
            if status != RESP_COMMITTED {
                return Err(SubmitError::Internal);
            }
        }

        self.multi_shard_commits.fetch_add(1, Ordering::Relaxed);
        Ok(ResolveVerdict::CommitAt(commit_ts))
    }

    fn abort_prepared_shards(&self, prepared: &[(usize, u64)]) {
        let mut abort_waiters: Vec<(usize, ClaimedResponse<'_>)> = Vec::new();
        for &(shard_id, intent_id) in prepared {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                continue;
            };
            let Ok(claim) = mailbox.claim_response_blocking() else {
                continue;
            };
            let tag = pack_msg_tag(MSG_MULTI_ABORT, claim.slot_idx);
            if mailbox
                .ring
                .push_blocking(tag, &intent_id.to_le_bytes())
                .is_ok()
            {
                abort_waiters.push((shard_id, claim));
            }
        }
        for (shard_id, claim) in abort_waiters {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                continue;
            };
            let Ok(slot_usize) = usize::try_from(claim.slot_idx) else {
                continue;
            };
            let Some(resp_slot) = mailbox.responses.get(slot_usize) else {
                continue;
            };
            let mut epoch = claim.initial_epoch;
            while resp_slot.status.load(Ordering::Acquire) == RESP_PENDING {
                if mailbox.ring.is_closed() {
                    break;
                }
                epoch = resp_slot.bell.wait_since(epoch);
            }
        }
    }

    /// Broadcasts `oldest_active_snap` pruning across every shard in the cluster.
    pub fn prune_all(
        &self,
        oldest_active_snap: u64,
        deadline: Instant,
    ) -> std::result::Result<(), SubmitError> {
        let mut waiters: Vec<(usize, ClaimedResponse<'_>)> = Vec::new();
        for shard_id in 0..self.mailboxes.len() {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                return Err(SubmitError::Internal);
            };
            let claim = mailbox.claim_response_until(deadline)?;
            let tag = pack_msg_tag(MSG_PRUNE, claim.slot_idx);
            mailbox
                .ring
                .push_until(tag, &oldest_active_snap.to_le_bytes(), deadline)?;
            waiters.push((shard_id, claim));
        }
        for (shard_id, claim) in waiters {
            let Some(mailbox) = self.mailboxes.get(shard_id) else {
                return Err(SubmitError::Internal);
            };
            let Ok(slot_usize) = usize::try_from(claim.slot_idx) else {
                return Err(SubmitError::Internal);
            };
            let Some(resp_slot) = mailbox.responses.get(slot_usize) else {
                return Err(SubmitError::Internal);
            };
            if resp_slot
                .wait_until(claim.initial_epoch, deadline)
                .is_none()
            {
                return Err(SubmitError::Full {
                    capacity: mailbox.ring.capacity(),
                });
            }
        }
        Ok(())
    }

    #[inline]
    #[must_use]
    pub const fn shard_count(&self) -> usize {
        self.mailboxes.len()
    }

    #[must_use]
    pub fn stats(&self) -> ClusterStats {
        ClusterStats {
            single_shard_commits: self.single_shard_commits.load(Ordering::Acquire),
            multi_shard_commits: self.multi_shard_commits.load(Ordering::Acquire),
            aborts: self.aborts.load(Ordering::Acquire),
            multi_shard_aborts: self.multi_shard_aborts.load(Ordering::Acquire),
        }
    }

    #[must_use]
    pub fn shard_stats(&self, shard_id: usize) -> Option<ShardSnapshotStats> {
        self.mailboxes.get(shard_id).map(|m| m.stats.snapshot())
    }

    /// Gracefully closes all shard rings and joins every shard worker thread.
    pub fn shutdown(&mut self) {
        for mb in self.mailboxes.iter() {
            mb.ring.close();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for ResolverCluster {
    fn drop(&mut self) {
        self.shutdown();
    }
}
