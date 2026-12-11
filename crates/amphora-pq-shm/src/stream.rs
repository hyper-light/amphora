//! Pure, `unsafe`-free bidirectional `HRTSHM01` shared-memory stream engine.
//!
//! Provides byte-stream semantics (`send` / `recv` / partial reads / multi-frame coalescing /
//! `MSG_PEEK` / `WouldBlock` / EOF) on top of `HRTSHM01`'s 8-byte-aligned `HRTF` framed SPSC
//! rings, with Dekker `ParkGuard` wakeup safety and Karlin-Li-Manasse-Owicki adaptive
//! look-while-paying spinning.

use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering, fence};
use std::time::{Duration, Instant};

use crate::adaptive::{Costs, Rang, Spending, Wait};
use crate::clock::{host_clock_ns, thread_cpu_now};
use crate::layout::{
    FRAME_HEADER_BYTES, FRAME_MAGIC, OFF_MAGIC, OFF_RING_BYTES, OFF_VERSION, RingOffsets, RingSide,
    SHM_MAGIC, SHM_VERSION, ShmError, frame_wire_bytes, max_payload_bytes, stream_chunk_bytes,
};
#[cfg(all(unix, test))]
use crate::layout::{OFF_CLOSED_CREATOR, OFF_CLOSED_PEER};
use crate::mapping::Mapping;
#[cfg(unix)]
use crate::os_unix as os;
#[cfg(windows)]
use crate::os_win as os;
pub(crate) use crate::wait_mux::ParkDir;

/// Minimum wire bytes for a 1-byte frame (`align_up_8(8 + 1) = 16`), used for `POLLOUT` checks.
const MIN_FRAME_WIRE_BYTES: usize = 16;

/// Reference-counted Dekker parking announcement guard: records `start_epoch`, increments the
/// per-direction local waiter count, stores `1` (`Release`) + `SeqCst` fence on arm, and withdraws
/// (`swap(0, AcqRel)`) when the last local waiter for that direction drops.
pub(crate) struct ParkGuard<'a> {
    dir: ParkDir,
    flag: Option<&'a AtomicU32>,
    wake: &'a os::WakeChannel,
    start_epoch: u64,
}

impl<'a> ParkGuard<'a> {
    #[inline]
    pub(crate) fn arm(
        dir: ParkDir,
        flag: Option<&'a AtomicU32>,
        wake: &'a os::WakeChannel,
    ) -> Self {
        let start_epoch = wake.arm_park(dir, flag);
        Self {
            dir,
            flag,
            wake,
            start_epoch,
        }
    }

    #[inline]
    pub(crate) const fn start_epoch(&self) -> u64 {
        self.start_epoch
    }
}

impl Drop for ParkGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.wake.disarm_park(self.dir, self.flag);
    }
}

/// Initializes an `HRTSHM01` 4 KiB header page (used by in-process pairs and tests).
#[cfg(all(unix, test))]
pub(crate) fn init_shm_header(mapping: &Mapping, ring_bytes: usize) {
    let cap = u32::try_from(ring_bytes).unwrap_or(0);
    if let Some(a) = mapping.atomic_u32(OFF_VERSION) {
        a.store(SHM_VERSION, Ordering::Relaxed);
    }
    if let Some(a) = mapping.atomic_u32(OFF_RING_BYTES) {
        a.store(cap, Ordering::Relaxed);
    }
    if let Some(a) = mapping.atomic_u32(OFF_CLOSED_CREATOR) {
        a.store(0, Ordering::Relaxed);
    }
    if let Some(a) = mapping.atomic_u32(OFF_CLOSED_PEER) {
        a.store(0, Ordering::Relaxed);
    }
    for side in [RingSide::Creator, RingSide::Peer] {
        let says = side.own_says();
        for offset in [says.rang_ns, says.awake_ns] {
            if let Some(a) = mapping.atomic_u64(offset) {
                a.store(0, Ordering::Relaxed);
            }
        }
        if let Some(a) = mapping.atomic_u32(says.sleeps) {
            a.store(0, Ordering::Relaxed);
        }
        let tx = side.tx_offsets(ring_bytes);
        if let Some(a) = mapping.atomic_u64(tx.tail) {
            a.store(0, Ordering::Relaxed);
        }
        if let Some(a) = mapping.atomic_u32(tx.prod_parked) {
            a.store(0, Ordering::Relaxed);
        }
        if let Some(a) = mapping.atomic_u64(tx.head) {
            a.store(0, Ordering::Relaxed);
        }
        if let Some(a) = mapping.atomic_u32(tx.cons_parked) {
            a.store(0, Ordering::Relaxed);
        }
    }
    if let Some(a) = mapping.atomic_u64(OFF_MAGIC) {
        a.store(SHM_MAGIC, Ordering::Release);
    }
}

/// Verifies `HRTSHM01` header magic, version, and per-direction ring capacity.
pub(crate) fn verify_shm_header(
    mapping: &Mapping,
    expected_ring_bytes: usize,
) -> Result<(), ShmError> {
    let magic = mapping
        .atomic_u64(OFF_MAGIC)
        .ok_or(ShmError::InvalidHeader)?
        .load(Ordering::Acquire);
    let version = mapping
        .atomic_u32(OFF_VERSION)
        .ok_or(ShmError::InvalidHeader)?
        .load(Ordering::Acquire);
    let ring = mapping
        .atomic_u32(OFF_RING_BYTES)
        .ok_or(ShmError::InvalidHeader)?
        .load(Ordering::Acquire);
    let expected = u32::try_from(expected_ring_bytes).map_err(|_| ShmError::InvalidHeader)?;
    if magic != SHM_MAGIC || version != SHM_VERSION || ring != expected {
        return Err(ShmError::InvalidHeader);
    }
    Ok(())
}

/// Lock-free atomic view of a channel's shared mapping, doorbell, and published shadow cursors.
///
/// Allows `poll()` / `select()` to inspect readability/writability and arm Dekker parking flags
/// without holding any mutex across kernel waits.
#[derive(Debug)]
pub(crate) struct ShmCore {
    pub(crate) mapping: Mapping,
    pub(crate) wake: os::WakeChannel,
    pub(crate) side: RingSide,
    pub(crate) ring_bytes: usize,
    pub(crate) tx: RingOffsets,
    pub(crate) rx: RingOffsets,
    pub(crate) nonblocking: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) ctrl_eof: AtomicBool,
    pub(crate) rx_head_shadow: AtomicU64,
    pub(crate) rx_carried_avail: AtomicUsize,
    pub(crate) tx_tail_shadow: AtomicU64,
    /// Cached `costs.sleep_window()` (0 means `None` / not yet measured).
    pub(crate) cached_sleep_window: AtomicU64,
    /// Cached `costs.looking.pays()`.
    pub(crate) cached_wants_look: AtomicBool,
    /// Cached `costs.looking.is_max()` so saturated fast spin hits skip locking `costs`.
    pub(crate) cached_at_max_credit: AtomicBool,
    /// Cached `costs.awake_ns` so `ring_if_parked` publishes wake timestamps lock-free.
    pub(crate) cached_awake_ns: AtomicU64,
    /// Cached `costs.bell.due()` so non-sampled rings skip locking `costs`.
    pub(crate) cached_bell_due: AtomicBool,
    /// Cached `costs.sleep.due()` so non-sampled kernel waits skip reading thread CPU time.
    pub(crate) cached_sleep_due: AtomicBool,
}

impl ShmCore {
    pub(crate) fn new(
        mapping: Mapping,
        wake: os::WakeChannel,
        side: RingSide,
        ring_bytes: usize,
        nonblocking: bool,
    ) -> Self {
        Self {
            mapping,
            wake,
            side,
            ring_bytes,
            tx: side.tx_offsets(ring_bytes),
            rx: side.rx_offsets(ring_bytes),
            nonblocking: AtomicBool::new(nonblocking),
            closed: AtomicBool::new(false),
            ctrl_eof: AtomicBool::new(false),
            rx_head_shadow: AtomicU64::new(0),
            rx_carried_avail: AtomicUsize::new(0),
            tx_tail_shadow: AtomicU64::new(0),
            cached_sleep_window: AtomicU64::new(0),
            cached_wants_look: AtomicBool::new(true),
            cached_at_max_credit: AtomicBool::new(true),
            cached_awake_ns: AtomicU64::new(0),
            cached_bell_due: AtomicBool::new(true),
            cached_sleep_due: AtomicBool::new(true),
        }
    }

    #[inline]
    pub(crate) fn peer_closed(&self) -> bool {
        self.ctrl_eof.load(Ordering::Acquire)
            || self
                .mapping
                .atomic_u32(self.side.peer_closed_offset())
                .is_some_and(|flag| flag.load(Ordering::Acquire) != 0)
    }

    /// True if unread bytes are present in `carried` or the RX ring, or if the peer closed/died.
    #[inline]
    pub(crate) fn has_readable(&self) -> bool {
        if self.rx_carried_avail.load(Ordering::Acquire) > 0 {
            return true;
        }
        let head = self.rx_head_shadow.load(Ordering::Acquire);
        self.mapping
            .atomic_u64(self.rx.tail)
            .is_some_and(|tail| tail.load(Ordering::Acquire) != head)
            || self.peer_closed()
    }

    /// True if unread bytes are present (excluding pure EOF).
    #[inline]
    pub(crate) fn has_unread_bytes(&self) -> bool {
        if self.rx_carried_avail.load(Ordering::Acquire) > 0 {
            return true;
        }
        let head = self.rx_head_shadow.load(Ordering::Acquire);
        self.mapping
            .atomic_u64(self.rx.tail)
            .is_some_and(|tail| tail.load(Ordering::Acquire) != head)
    }

    /// Approximate unread byte count for `kqueue` `EVFILT_READ` `data` reporting.
    #[cfg(target_os = "macos")]
    #[inline]
    pub(crate) fn readable_bytes(&self) -> usize {
        let carried = self.rx_carried_avail.load(Ordering::Acquire);
        let head = self.rx_head_shadow.load(Ordering::Acquire);
        let tail = self.rx_tail_snapshot();
        let ring_avail = usize::try_from(tail.saturating_sub(head)).unwrap_or(self.ring_bytes);
        carried.saturating_add(ring_avail)
    }

    /// Approximate free TX bytes for `kqueue` `EVFILT_WRITE` `data` reporting.
    #[cfg(target_os = "macos")]
    #[inline]
    pub(crate) fn writable_bytes(&self) -> usize {
        if self.closed.load(Ordering::Acquire) || self.peer_closed() {
            return 0;
        }
        let tail = self.tx_tail_shadow.load(Ordering::Acquire);
        let head = self.tx_head_snapshot();
        let used = usize::try_from(tail.saturating_sub(head)).unwrap_or(self.ring_bytes);
        self.ring_bytes.saturating_sub(used)
    }

    /// Snapshot of peer's RX producer tail cursor (used by `EPOLLET` / `EV_CLEAR` edge tracking).
    #[cfg(unix)]
    #[inline]
    pub(crate) fn rx_tail_snapshot(&self) -> u64 {
        self.mapping
            .atomic_u64(self.rx.tail)
            .map_or(0, |t| t.load(Ordering::Acquire))
    }

    /// Snapshot of peer's TX consumer head cursor (used by `EPOLLET` / `EV_CLEAR` edge tracking).
    #[cfg(unix)]
    #[inline]
    pub(crate) fn tx_head_snapshot(&self) -> u64 {
        self.mapping
            .atomic_u64(self.tx.head)
            .map_or(0, |h| h.load(Ordering::Acquire))
    }

    /// True if the TX ring has room for at least a minimum frame, or if the peer closed/died.
    #[inline]
    pub(crate) fn has_writable(&self) -> bool {
        if self.closed.load(Ordering::Acquire) || self.peer_closed() {
            return true;
        }
        let tail = self.tx_tail_shadow.load(Ordering::Acquire);
        let head = self
            .mapping
            .atomic_u64(self.tx.head)
            .map_or(0, |h| h.load(Ordering::Acquire));
        let used = usize::try_from(tail.saturating_sub(head)).unwrap_or(self.ring_bytes);
        let free = self.ring_bytes.saturating_sub(used);
        free >= MIN_FRAME_WIRE_BYTES
    }

    /// True if both local adaptive policy and peer `SaidOffsets.sleeps` permit spinning.
    #[inline]
    pub(crate) fn should_look(&self) -> Option<u64> {
        let window = self.cached_sleep_window.load(Ordering::Relaxed);
        if window == 0 || !self.cached_wants_look.load(Ordering::Relaxed) {
            return None;
        }
        let peer_sleeps = self
            .mapping
            .atomic_u32(self.side.peer_says().sleeps)
            .is_some_and(|f| f.load(Ordering::Relaxed) != 0);
        if peer_sleeps { None } else { Some(window) }
    }

    /// Reads what the peer published about its last doorbell ring.
    pub(crate) fn peer_rang(&self) -> Rang {
        let says = self.side.peer_says();
        let read = |off| {
            self.mapping
                .atomic_u64(off)
                .map_or(0, |w| w.load(Ordering::Acquire))
        };
        Rang {
            at_ns: read(says.rang_ns),
            awake_ns: read(says.awake_ns),
        }
    }

    /// Marks this endpoint closed in shared memory and rings/shuts down the doorbell socket.
    pub(crate) fn close_with_fd(&self, #[cfg(unix)] ctrl_fd: std::os::fd::RawFd) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(flag) = self.mapping.atomic_u32(self.side.own_closed_offset()) {
            flag.store(1, Ordering::Release);
        }
        fence(Ordering::SeqCst);
        #[cfg(unix)]
        {
            self.wake.wake_on(ctrl_fd);
            self.wake.shutdown_on(ctrl_fd);
        }
        #[cfg(windows)]
        {
            self.wake.wake();
            self.wake.shutdown();
        }
        self.wake.notify_local();
    }

    pub(crate) fn close(&self) {
        #[cfg(unix)]
        self.close_with_fd(self.wake.raw_fd());
        #[cfg(windows)]
        self.close_with_fd();
    }

    #[inline]
    pub(crate) fn sync_cost_cache(&self, costs: &mut Costs) {
        let sleeps = !costs.looking.pays();
        if costs.told != sleeps {
            costs.told = sleeps;
            if let Some(own) = self.mapping.atomic_u32(self.side.own_says().sleeps) {
                own.store(u32::from(sleeps), Ordering::Relaxed);
            }
        }
        self.cached_wants_look.store(!sleeps, Ordering::Relaxed);
        self.cached_at_max_credit
            .store(costs.looking.is_max(), Ordering::Relaxed);
        self.cached_sleep_window
            .store(costs.sleep_window().unwrap_or(0), Ordering::Relaxed);
        self.cached_awake_ns
            .store(costs.awake_ns, Ordering::Relaxed);
        self.cached_bell_due
            .store(costs.bell.due(), Ordering::Relaxed);
        self.cached_sleep_due
            .store(costs.sleep.due(), Ordering::Relaxed);
    }
}

/// Short-critical-section access to [`Costs`] (either `&mut Costs` in single-owner `ShmClient` or
/// `&Mutex<Costs>` in full-duplex interposed sockets, never held across spins or kernel waits).
pub(crate) trait CostAccess {
    fn update_costs(&mut self, f: impl FnOnce(&mut Costs));
}

impl CostAccess for Costs {
    #[inline]
    fn update_costs(&mut self, f: impl FnOnce(&mut Costs)) {
        f(self);
    }
}

impl CostAccess for &std::sync::Mutex<Costs> {
    #[inline]
    fn update_costs(&mut self, f: impl FnOnce(&mut Costs)) {
        let mut guard = match self.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        f(&mut guard);
    }
}

fn ring_if_parked<C: CostAccess>(
    core: &ShmCore,
    parked_offset: usize,
    costs: &mut C,
    #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
) {
    fence(Ordering::SeqCst);
    if core
        .mapping
        .atomic_u32(parked_offset)
        .is_some_and(|f| f.load(Ordering::Relaxed) != 0 && f.swap(0, Ordering::AcqRel) != 0)
    {
        let says = core.side.own_says();
        for (offset, ns) in [
            (says.awake_ns, core.cached_awake_ns.load(Ordering::Relaxed)),
            (says.rang_ns, host_clock_ns()),
        ] {
            if let Some(word) = core.mapping.atomic_u64(offset) {
                word.store(ns, Ordering::Release);
            }
        }
        let measure = core.cached_bell_due.load(Ordering::Relaxed);
        let before = if measure { thread_cpu_now() } else { None };
        #[cfg(unix)]
        core.wake.wake_on(ctrl_fd);
        #[cfg(windows)]
        core.wake.wake();
        if let (Some(b), Some(a)) = (before, if measure { thread_cpu_now() } else { None }) {
            costs.update_costs(|c| {
                c.bell.record(a.saturating_sub(b));
                core.sync_cost_cache(c);
            });
        }
    }
}

fn copy_ring_write(core: &ShmCore, base: usize, cursor: u64, src: &[u8]) -> Result<(), ShmError> {
    let mask = core.ring_bytes.saturating_sub(1);
    let start = usize::try_from(cursor & u64::try_from(mask).unwrap_or(0))
        .map_err(|_| ShmError::CorruptIndex)?;
    let first_len = core.ring_bytes.saturating_sub(start).min(src.len());
    let first = src.get(..first_len).ok_or(ShmError::CorruptIndex)?;
    if !core.mapping.copy_to_shm(base.saturating_add(start), first) {
        return Err(ShmError::CorruptIndex);
    }
    let rest_len = src.len().saturating_sub(first_len);
    if rest_len > 0 {
        let rest = src.get(first_len..).ok_or(ShmError::CorruptIndex)?;
        if !core.mapping.copy_to_shm(base, rest) {
            return Err(ShmError::CorruptIndex);
        }
    }
    Ok(())
}

fn copy_ring_read(
    core: &ShmCore,
    base: usize,
    cursor: u64,
    dst: &mut [u8],
) -> Result<(), ShmError> {
    let mask = core.ring_bytes.saturating_sub(1);
    let start = usize::try_from(cursor & u64::try_from(mask).unwrap_or(0))
        .map_err(|_| ShmError::CorruptIndex)?;
    let first_len = core.ring_bytes.saturating_sub(start).min(dst.len());
    let first = dst.get_mut(..first_len).ok_or(ShmError::CorruptIndex)?;
    if !core
        .mapping
        .copy_from_shm(base.saturating_add(start), first)
    {
        return Err(ShmError::CorruptIndex);
    }
    let rest_len = dst.len().saturating_sub(first_len);
    if rest_len > 0 {
        let rest = dst.get_mut(first_len..).ok_or(ShmError::CorruptIndex)?;
        if !core.mapping.copy_from_shm(base, rest) {
            return Err(ShmError::CorruptIndex);
        }
    }
    Ok(())
}

fn look_blocking_unlocked<C: CostAccess>(
    core: &ShmCore,
    moved: impl Fn() -> bool,
    costs: &mut C,
) -> Option<Wait> {
    let began_ns = host_clock_ns();
    let cached_win = core.cached_sleep_window.load(Ordering::Relaxed);
    let sleep = if cached_win > 0 {
        Some(cached_win)
    } else {
        None
    };
    if let Some(window) = core.should_look()
        && let Some(spending) = Spending::since(began_ns)
    {
        let (mut now, mut looked) = (began_ns, 0u64);
        while looked < window {
            if moved() {
                if !core.cached_at_max_credit.load(Ordering::Relaxed) {
                    costs.update_costs(|c| {
                        c.answered(window, looked);
                        core.sync_cost_cache(c);
                    });
                }
                return None;
            }
            std::hint::spin_loop();
            now = host_clock_ns();
            looked = spending.by(now);
        }
        let lasted = now.saturating_sub(began_ns);
        costs.update_costs(|c| {
            c.looking.ran_out(lasted);
            core.sync_cost_cache(c);
        });
    }
    Some(Wait { began_ns, sleep })
}

/// Outbound (TX) SPSC ring state, decoupled from [`ShmRxState`] so blocking `recv` and concurrent
/// `send` on the same full-duplex socket never block each other.
#[derive(Debug)]
pub(crate) struct ShmTxState {
    tx_tail: u64,
    tx_peer_head: u64,
}

impl ShmTxState {
    pub(crate) const fn new() -> Self {
        Self {
            tx_tail: 0,
            tx_peer_head: 0,
        }
    }

    fn load_validated_tx_peer_head(&mut self, core: &ShmCore) -> Result<u64, ShmError> {
        let head = core
            .mapping
            .atomic_u64(core.tx.head)
            .ok_or(ShmError::InvalidHeader)?
            .load(Ordering::Acquire);
        let cap = u64::try_from(core.ring_bytes).map_err(|_| ShmError::CorruptIndex)?;
        if head < self.tx_peer_head
            || head > self.tx_tail
            || self.tx_tail.saturating_sub(head) > cap
        {
            return Err(ShmError::CorruptIndex);
        }
        self.tx_peer_head = head;
        Ok(head)
    }

    fn try_send_frame<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        payload: &[u8],
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<(), ShmError> {
        if core.closed.load(Ordering::Acquire) || core.peer_closed() {
            return Err(ShmError::PeerDisconnected);
        }
        let max = max_payload_bytes(core.ring_bytes);
        if payload.len() > max {
            return Err(ShmError::MessageTooLarge {
                len: payload.len(),
                max,
            });
        }
        let wire_bytes = frame_wire_bytes(payload.len()).ok_or(ShmError::MessageTooLarge {
            len: payload.len(),
            max,
        })?;
        let head = self.load_validated_tx_peer_head(core)?;
        let used = usize::try_from(self.tx_tail.saturating_sub(head))
            .map_err(|_| ShmError::CorruptIndex)?;
        let free = core.ring_bytes.saturating_sub(used);
        if wire_bytes > free {
            return Err(ShmError::WouldBlock);
        }

        let len_u32 = u32::try_from(payload.len()).map_err(|_| ShmError::MessageTooLarge {
            len: payload.len(),
            max,
        })?;
        let mut hdr = [0u8; FRAME_HEADER_BYTES];
        if let Some(s) = hdr.get_mut(0..4) {
            s.copy_from_slice(&len_u32.to_le_bytes());
        }
        if let Some(s) = hdr.get_mut(4..8) {
            s.copy_from_slice(&FRAME_MAGIC.to_le_bytes());
        }
        let cursor = self.tx_tail;
        copy_ring_write(core, core.tx.data, cursor, &hdr)?;
        let payload_cursor = cursor.saturating_add(u64::try_from(FRAME_HEADER_BYTES).unwrap_or(8));
        copy_ring_write(core, core.tx.data, payload_cursor, payload)?;

        let new_tail = cursor
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.tx_tail = new_tail;
        core.tx_tail_shadow.store(new_tail, Ordering::Release);
        core.mapping
            .atomic_u64(core.tx.tail)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_tail, Ordering::Release);
        #[cfg(unix)]
        ring_if_parked(core, core.tx.cons_parked, costs, ctrl_fd);
        #[cfg(windows)]
        ring_if_parked(core, core.tx.cons_parked, costs);
        Ok(())
    }

    /// Non-blocking stream send: splits `src` into ring-sized chunks and enqueues as many as
    /// currently fit. Returns `Ok(n > 0)`, or `Err(WouldBlock)` if zero chunks fit.
    pub(crate) fn try_send_stream<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        src: &[u8],
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        if core.closed.load(Ordering::Acquire) || core.peer_closed() {
            return Err(ShmError::PeerDisconnected);
        }
        if src.is_empty() {
            return Ok(0);
        }
        let chunk_max = stream_chunk_bytes(core.ring_bytes);
        let mut sent = 0usize;
        while sent < src.len() {
            let end = sent.saturating_add(chunk_max).min(src.len());
            let Some(chunk) = src.get(sent..end) else {
                break;
            };
            #[cfg(unix)]
            let res = self.try_send_frame(core, chunk, costs, ctrl_fd);
            #[cfg(windows)]
            let res = self.try_send_frame(core, chunk, costs);
            match res {
                Ok(()) => sent = end,
                Err(ShmError::WouldBlock) if sent > 0 => return Ok(sent),
                Err(ShmError::WouldBlock) => {
                    let head = self.load_validated_tx_peer_head(core)?;
                    let used = usize::try_from(self.tx_tail.saturating_sub(head))
                        .map_err(|_| ShmError::CorruptIndex)?;
                    let free = core.ring_bytes.saturating_sub(used);
                    if free >= MIN_FRAME_WIRE_BYTES {
                        let partial_len = free.saturating_sub(FRAME_HEADER_BYTES).min(chunk.len());
                        if partial_len > 0
                            && let Some(sub) = chunk.get(..partial_len)
                        {
                            #[cfg(unix)]
                            self.try_send_frame(core, sub, costs, ctrl_fd)?;
                            #[cfg(windows)]
                            self.try_send_frame(core, sub, costs)?;
                            return Ok(partial_len);
                        }
                    }
                    return Err(ShmError::WouldBlock);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(sent)
    }

    /// Blocking stream send with adaptive look-while-paying + Dekker kernel park.
    pub(crate) fn send_blocking<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        src: &[u8],
        timeout: Option<Duration>,
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        if src.is_empty() {
            return Ok(0);
        }
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        let mut total_sent = 0usize;
        while total_sent < src.len() {
            let Some(rem_src) = src.get(total_sent..) else {
                break;
            };
            #[cfg(unix)]
            let res = self.try_send_stream(core, rem_src, costs, ctrl_fd);
            #[cfg(windows)]
            let res = self.try_send_stream(core, rem_src, costs);
            match res {
                Ok(n) => {
                    total_sent = total_sent.saturating_add(n);
                    continue;
                }
                Err(ShmError::WouldBlock) => {}
                Err(e) => {
                    return if total_sent > 0 {
                        Ok(total_sent)
                    } else {
                        Err(e)
                    };
                }
            }

            let Some(wait) = look_blocking_unlocked(core, || core.has_writable(), costs) else {
                continue;
            };
            #[cfg(unix)]
            let drain_res = core.wake.drain_if_rung(ctrl_fd);
            #[cfg(windows)]
            let drain_res = core.wake.drain_if_rung();
            if let Err(ShmError::PeerDisconnected) = drain_res {
                core.ctrl_eof.store(true, Ordering::Release);
                return if total_sent > 0 {
                    Ok(total_sent)
                } else {
                    Err(ShmError::PeerDisconnected)
                };
            }

            let measure_sleep = core.cached_sleep_due.load(Ordering::Relaxed);
            let (waited, measured_dt) = {
                let guard = ParkGuard::arm(
                    ParkDir::Tx,
                    core.mapping.atomic_u32(core.tx.prod_parked),
                    &core.wake,
                );
                if core.has_writable() {
                    continue;
                }
                let rem = match deadline {
                    None => None,
                    Some(end) => {
                        let now = Instant::now();
                        if now >= end {
                            return if total_sent > 0 {
                                Ok(total_sent)
                            } else {
                                Err(ShmError::WouldBlock)
                            };
                        }
                        Some(end.saturating_duration_since(now))
                    }
                };
                let before = if measure_sleep {
                    thread_cpu_now()
                } else {
                    None
                };
                #[cfg(unix)]
                let r = core
                    .wake
                    .wait_blocking_since(ctrl_fd, rem, guard.start_epoch());
                #[cfg(windows)]
                let r = core.wake.wait_blocking_since(rem, guard.start_epoch());
                let dt = match (
                    before,
                    if measure_sleep {
                        thread_cpu_now()
                    } else {
                        None
                    },
                ) {
                    (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                    _ => None,
                };
                (r, dt)
            };
            let peer_rang = core.peer_rang();
            costs.update_costs(|c| {
                if let Some(dt) = measured_dt {
                    c.sleep.record(dt);
                }
                c.woke(wait, peer_rang);
                core.sync_cost_cache(c);
            });
            match waited {
                Ok(true) => {}
                Ok(false) => {
                    return if total_sent > 0 {
                        Ok(total_sent)
                    } else {
                        Err(ShmError::WouldBlock)
                    };
                }
                Err(ShmError::PeerDisconnected) => {
                    core.ctrl_eof.store(true, Ordering::Release);
                    return if total_sent > 0 {
                        Ok(total_sent)
                    } else {
                        Err(ShmError::PeerDisconnected)
                    };
                }
                Err(e) => return Err(e),
            }
        }
        Ok(total_sent)
    }
}

/// Inbound (RX) SPSC ring state + partial-frame carry buffer, decoupled from [`ShmTxState`].
#[derive(Debug)]
pub(crate) struct ShmRxState {
    rx_head: u64,
    rx_peer_tail: u64,
    carried: Vec<u8>,
    carried_pos: usize,
}

impl ShmRxState {
    pub(crate) const fn new() -> Self {
        Self {
            rx_head: 0,
            rx_peer_tail: 0,
            carried: Vec::new(),
            carried_pos: 0,
        }
    }

    #[inline]
    fn carried_remaining(&self) -> usize {
        self.carried.len().saturating_sub(self.carried_pos)
    }

    fn load_validated_rx_peer_tail(&mut self, core: &ShmCore) -> Result<u64, ShmError> {
        let tail = core
            .mapping
            .atomic_u64(core.rx.tail)
            .ok_or(ShmError::InvalidHeader)?
            .load(Ordering::Acquire);
        let cap = u64::try_from(core.ring_bytes).map_err(|_| ShmError::CorruptIndex)?;
        if tail < self.rx_peer_tail
            || tail < self.rx_head
            || tail.saturating_sub(self.rx_head) > cap
        {
            return Err(ShmError::CorruptIndex);
        }
        self.rx_peer_tail = tail;
        Ok(tail)
    }

    fn peek_next_frame(&mut self, core: &ShmCore) -> Result<Option<(usize, usize)>, ShmError> {
        let tail = self.load_validated_rx_peer_tail(core)?;
        let available = usize::try_from(tail.saturating_sub(self.rx_head))
            .map_err(|_| ShmError::CorruptIndex)?;
        if available == 0 {
            return Ok(None);
        }
        if available < FRAME_HEADER_BYTES {
            return Err(ShmError::CorruptFrame);
        }
        let mut hdr = [0u8; FRAME_HEADER_BYTES];
        copy_ring_read(core, core.rx.data, self.rx_head, &mut hdr)?;
        let len_bytes: [u8; 4] = hdr
            .get(0..4)
            .and_then(|s| s.try_into().ok())
            .ok_or(ShmError::CorruptFrame)?;
        let magic_bytes: [u8; 4] = hdr
            .get(4..8)
            .and_then(|s| s.try_into().ok())
            .ok_or(ShmError::CorruptFrame)?;
        let payload_len =
            usize::try_from(u32::from_le_bytes(len_bytes)).map_err(|_| ShmError::CorruptFrame)?;
        let magic = u32::from_le_bytes(magic_bytes);
        if magic != FRAME_MAGIC || payload_len > max_payload_bytes(core.ring_bytes) {
            return Err(ShmError::CorruptFrame);
        }
        let wire_bytes = frame_wire_bytes(payload_len).ok_or(ShmError::CorruptFrame)?;
        if wire_bytes > available {
            return Err(ShmError::CorruptFrame);
        }
        Ok(Some((payload_len, wire_bytes)))
    }

    fn consume_next_frame_into<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        dst: &mut [u8],
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<Option<usize>, ShmError> {
        let Some((payload_len, wire_bytes)) = self.peek_next_frame(core)? else {
            return Ok(None);
        };
        if dst.len() < payload_len {
            return Err(ShmError::BufferTooSmall {
                needed: payload_len,
                available: dst.len(),
            });
        }
        let payload_cursor = self
            .rx_head
            .saturating_add(u64::try_from(FRAME_HEADER_BYTES).unwrap_or(8));
        let slice = dst.get_mut(..payload_len).ok_or(ShmError::CorruptFrame)?;
        copy_ring_read(core, core.rx.data, payload_cursor, slice)?;

        let new_head = self
            .rx_head
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.rx_head = new_head;
        core.rx_head_shadow.store(new_head, Ordering::Release);
        core.mapping
            .atomic_u64(core.rx.head)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_head, Ordering::Release);
        #[cfg(unix)]
        ring_if_parked(core, core.rx.prod_parked, costs, ctrl_fd);
        #[cfg(windows)]
        ring_if_parked(core, core.rx.prod_parked, costs);
        Ok(Some(payload_len))
    }

    fn pull_frame_into_carried<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<bool, ShmError> {
        let Some((payload_len, wire_bytes)) = self.peek_next_frame(core)? else {
            return Ok(false);
        };
        self.carried.clear();
        self.carried
            .try_reserve(payload_len)
            .map_err(|_| ShmError::Os {
                call: "try_reserve",
                code: None,
            })?;
        self.carried.resize(payload_len, 0);
        let payload_cursor = self
            .rx_head
            .saturating_add(u64::try_from(FRAME_HEADER_BYTES).unwrap_or(8));
        copy_ring_read(core, core.rx.data, payload_cursor, &mut self.carried)?;

        let new_head = self
            .rx_head
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.rx_head = new_head;
        self.carried_pos = 0;
        core.rx_carried_avail
            .store(self.carried.len(), Ordering::Release);
        core.rx_head_shadow.store(new_head, Ordering::Release);
        core.mapping
            .atomic_u64(core.rx.head)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_head, Ordering::Release);
        #[cfg(unix)]
        ring_if_parked(core, core.rx.prod_parked, costs, ctrl_fd);
        #[cfg(windows)]
        ring_if_parked(core, core.rx.prod_parked, costs);
        Ok(true)
    }

    fn drain_into_dst<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        dst: &mut [u8],
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        let mut total = 0usize;
        while total < dst.len() {
            if self.carried_remaining() > 0 {
                let rem_dst = dst.len().saturating_sub(total);
                let n = self.carried_remaining().min(rem_dst);
                if let (Some(to), Some(from)) = (
                    dst.get_mut(total..total.saturating_add(n)),
                    self.carried
                        .get(self.carried_pos..self.carried_pos.saturating_add(n)),
                ) {
                    to.copy_from_slice(from);
                }
                self.carried_pos = self.carried_pos.saturating_add(n);
                if self.carried_pos >= self.carried.len() {
                    self.carried.clear();
                    self.carried_pos = 0;
                }
                core.rx_carried_avail
                    .store(self.carried_remaining(), Ordering::Release);
                total = total.saturating_add(n);
                continue;
            }

            let Some(tail_dst) = dst.get_mut(total..) else {
                break;
            };
            #[cfg(unix)]
            let res = self.consume_next_frame_into(core, tail_dst, costs, ctrl_fd);
            #[cfg(windows)]
            let res = self.consume_next_frame_into(core, tail_dst, costs);
            match res {
                Ok(Some(0)) => {}
                Ok(Some(n)) => {
                    total = total.saturating_add(n);
                }
                Ok(None) => break,
                Err(ShmError::BufferTooSmall { .. }) => {
                    if total > 0 {
                        break;
                    }
                    #[cfg(unix)]
                    let _ = self.pull_frame_into_carried(core, costs, ctrl_fd)?;
                    #[cfg(windows)]
                    let _ = self.pull_frame_into_carried(core, costs)?;
                }
                Err(e) => {
                    if total > 0 {
                        return Ok(total);
                    }
                    return Err(e);
                }
            }
        }
        Ok(total)
    }

    /// Non-blocking stream receive: drains `carried` and coalesces complete frames directly into
    /// `dst` (zero-copy when `dst` holds the next frame). Rechecks the RX ring after observing
    /// `peer_closed` so a peer's final frame written right before closing is never lost.
    pub(crate) fn try_recv_stream<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        dst: &mut [u8],
        peek: bool,
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<Option<usize>, ShmError> {
        if dst.is_empty() {
            return Ok(Some(0));
        }

        if peek {
            if self.carried_remaining() == 0 {
                let mut rechecked_after_close = false;
                loop {
                    #[cfg(unix)]
                    let pulled = self.pull_frame_into_carried(core, costs, ctrl_fd)?;
                    #[cfg(windows)]
                    let pulled = self.pull_frame_into_carried(core, costs)?;
                    if !pulled {
                        if core.peer_closed() {
                            if !rechecked_after_close && core.has_unread_bytes() {
                                rechecked_after_close = true;
                                continue;
                            }
                            return Ok(Some(0));
                        }
                        return Ok(None);
                    }
                    if self.carried_remaining() > 0 {
                        break;
                    }
                }
            }
            if let Some(rest) = self.carried.get(self.carried_pos..) {
                let n = rest.len().min(dst.len());
                if let (Some(to), Some(from)) = (dst.get_mut(..n), rest.get(..n)) {
                    to.copy_from_slice(from);
                }
                return Ok(Some(n));
            }
            return Ok(None);
        }

        #[cfg(unix)]
        let total = self.drain_into_dst(core, dst, costs, ctrl_fd)?;
        #[cfg(windows)]
        let total = self.drain_into_dst(core, dst, costs)?;
        if total > 0 {
            return Ok(Some(total));
        }
        if core.peer_closed() {
            // Peer publishes `rx.tail` (Release) before setting `closed = 1` (Release): one final
            // drain after observing `peer_closed` (Acquire) guarantees no trailing frame is lost.
            #[cfg(unix)]
            let trailing = self.drain_into_dst(core, dst, costs, ctrl_fd)?;
            #[cfg(windows)]
            let trailing = self.drain_into_dst(core, dst, costs)?;
            return Ok(Some(trailing));
        }
        Ok(None)
    }

    /// Blocking stream receive with adaptive look-while-paying + Dekker kernel park.
    pub(crate) fn recv_blocking<C: CostAccess>(
        &mut self,
        core: &ShmCore,
        dst: &mut [u8],
        peek: bool,
        timeout: Option<Duration>,
        costs: &mut C,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        if dst.is_empty() {
            return Ok(0);
        }
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        loop {
            #[cfg(unix)]
            let res = self.try_recv_stream(core, dst, peek, costs, ctrl_fd)?;
            #[cfg(windows)]
            let res = self.try_recv_stream(core, dst, peek, costs)?;
            if let Some(n) = res {
                return Ok(n);
            }

            let Some(wait) = look_blocking_unlocked(core, || core.has_readable(), costs) else {
                continue;
            };
            #[cfg(unix)]
            let drain_res = core.wake.drain_if_rung(ctrl_fd);
            #[cfg(windows)]
            let drain_res = core.wake.drain_if_rung();
            if let Err(ShmError::PeerDisconnected) = drain_res {
                core.ctrl_eof.store(true, Ordering::Release);
                continue;
            }

            let measure_sleep = core.cached_sleep_due.load(Ordering::Relaxed);
            let (waited, measured_dt) = {
                let guard = ParkGuard::arm(
                    ParkDir::Rx,
                    core.mapping.atomic_u32(core.rx.cons_parked),
                    &core.wake,
                );
                if core.has_readable() {
                    continue;
                }
                let rem = match deadline {
                    None => None,
                    Some(end) => {
                        let now = Instant::now();
                        if now >= end {
                            return Err(ShmError::WouldBlock);
                        }
                        Some(end.saturating_duration_since(now))
                    }
                };
                let before = if measure_sleep {
                    thread_cpu_now()
                } else {
                    None
                };
                #[cfg(unix)]
                let r = core
                    .wake
                    .wait_blocking_since(ctrl_fd, rem, guard.start_epoch());
                #[cfg(windows)]
                let r = core.wake.wait_blocking_since(rem, guard.start_epoch());
                let dt = match (
                    before,
                    if measure_sleep {
                        thread_cpu_now()
                    } else {
                        None
                    },
                ) {
                    (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                    _ => None,
                };
                (r, dt)
            };
            let peer_rang = core.peer_rang();
            costs.update_costs(|c| {
                if let Some(dt) = measured_dt {
                    c.sleep.record(dt);
                }
                c.woke(wait, peer_rang);
                core.sync_cost_cache(c);
            });
            match waited {
                Ok(true) => {}
                Ok(false) => return Err(ShmError::WouldBlock),
                Err(ShmError::PeerDisconnected) => {
                    core.ctrl_eof.store(true, Ordering::Release);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// Combined single-owner TX/RX/Costs wrapper used by standalone [`ShmClient`] and tests.
#[derive(Debug)]
pub(crate) struct ShmIoState {
    tx: ShmTxState,
    rx: ShmRxState,
    pub(crate) costs: Costs,
}

impl ShmIoState {
    pub(crate) fn new() -> Self {
        Self {
            tx: ShmTxState::new(),
            rx: ShmRxState::new(),
            costs: Costs::new(),
        }
    }

    pub(crate) fn try_send_stream(
        &mut self,
        core: &ShmCore,
        src: &[u8],
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        #[cfg(unix)]
        return self.tx.try_send_stream(core, src, &mut self.costs, ctrl_fd);
        #[cfg(windows)]
        return self.tx.try_send_stream(core, src, &mut self.costs);
    }

    pub(crate) fn try_recv_stream(
        &mut self,
        core: &ShmCore,
        dst: &mut [u8],
        peek: bool,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<Option<usize>, ShmError> {
        #[cfg(unix)]
        return self
            .rx
            .try_recv_stream(core, dst, peek, &mut self.costs, ctrl_fd);
        #[cfg(windows)]
        return self.rx.try_recv_stream(core, dst, peek, &mut self.costs);
    }

    pub(crate) fn send_blocking(
        &mut self,
        core: &ShmCore,
        src: &[u8],
        timeout: Option<Duration>,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        #[cfg(unix)]
        return self
            .tx
            .send_blocking(core, src, timeout, &mut self.costs, ctrl_fd);
        #[cfg(windows)]
        return self.tx.send_blocking(core, src, timeout, &mut self.costs);
    }

    pub(crate) fn recv_blocking(
        &mut self,
        core: &ShmCore,
        dst: &mut [u8],
        peek: bool,
        timeout: Option<Duration>,
        #[cfg(unix)] ctrl_fd: std::os::fd::RawFd,
    ) -> Result<usize, ShmError> {
        #[cfg(unix)]
        return self
            .rx
            .recv_blocking(core, dst, peek, timeout, &mut self.costs, ctrl_fd);
        #[cfg(windows)]
        return self
            .rx
            .recv_blocking(core, dst, peek, timeout, &mut self.costs);
    }
}

/// Standalone cross-OS `HRTSHM01` shared-memory stream client.
#[derive(Debug)]
pub struct ShmClient {
    core: ShmCore,
    io: ShmIoState,
}

impl Drop for ShmClient {
    fn drop(&mut self) {
        self.core.close();
    }
}

impl ShmClient {
    /// Connects to an Amphora `--pg-shm` rendezvous socket at `path`.
    pub fn connect(path: &Path) -> Result<Self, ShmError> {
        Self::connect_with_timeout(path, None)
    }

    /// Connects to an Amphora `--pg-shm` rendezvous socket at `path` with an optional deadline.
    pub fn connect_with_timeout(path: &Path, timeout: Option<Duration>) -> Result<Self, ShmError> {
        let ctrl = os::connect_ctrl_blocking(path, timeout)?;
        let (mapping, ctrl, ring_bytes) = os::client_handshake(ctrl, timeout)?;
        verify_shm_header(&mapping, ring_bytes)?;
        let core = ShmCore::new(
            mapping,
            os::WakeChannel::from_owned(ctrl),
            RingSide::Peer,
            ring_bytes,
            false,
        );
        Ok(Self {
            core,
            io: ShmIoState::new(),
        })
    }

    /// Creates a connected in-process `(creator, peer)` pair (Unix tests).
    #[cfg(all(unix, test))]
    pub(crate) fn pair(ring_bytes: usize) -> Result<(Self, Self), ShmError> {
        let ((map_a, wake_a), (map_b, wake_b)) =
            os::test_support::create_pair(ring_bytes, |m| init_shm_header(m, ring_bytes))?;
        verify_shm_header(&map_b, ring_bytes)?;
        Ok((
            Self {
                core: ShmCore::new(map_a, wake_a, RingSide::Creator, ring_bytes, false),
                io: ShmIoState::new(),
            },
            Self {
                core: ShmCore::new(map_b, wake_b, RingSide::Peer, ring_bytes, false),
                io: ShmIoState::new(),
            },
        ))
    }

    /// Per-direction ring capacity in bytes.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.core.ring_bytes
    }

    /// Toggles non-blocking mode for [`Self::send`] and [`Self::recv`].
    pub fn set_nonblocking(&mut self, nonblocking: bool) {
        self.core.nonblocking.store(nonblocking, Ordering::Release);
    }

    /// Returns whether the stream is in non-blocking mode.
    #[must_use]
    pub fn is_nonblocking(&self) -> bool {
        self.core.nonblocking.load(Ordering::Acquire)
    }

    /// Returns `true` if unread bytes or peer EOF are immediately available without blocking.
    #[must_use]
    pub fn has_readable(&self) -> bool {
        self.core.has_readable()
    }

    /// Returns `true` if the TX ring has room for at least one frame or the peer disconnected.
    #[must_use]
    pub fn has_writable(&self) -> bool {
        self.core.has_writable()
    }

    /// Returns the underlying OS doorbell fd/handle (`RawFd` on Unix, `SOCKET` on Windows).
    #[must_use]
    pub fn poll_raw_handle(&self) -> i64 {
        #[cfg(unix)]
        {
            i64::from(self.core.wake.raw_fd())
        }
        #[cfg(windows)]
        {
            self.core.wake.raw_handle()
        }
    }

    /// Closes this endpoint, publishes the closed bit, and wakes a parked peer.
    pub fn close(&mut self) {
        self.core.close();
    }

    /// Non-blocking stream send.
    pub fn try_send(&mut self, buf: &[u8]) -> Result<usize, ShmError> {
        #[cfg(unix)]
        return self
            .io
            .try_send_stream(&self.core, buf, self.core.wake.raw_fd());
        #[cfg(windows)]
        return self.io.try_send_stream(&self.core, buf);
    }

    /// Non-blocking stream receive (`Ok(None)` = empty, `Ok(Some(0))` = EOF).
    pub fn try_recv(&mut self, buf: &mut [u8]) -> Result<Option<usize>, ShmError> {
        #[cfg(unix)]
        return self
            .io
            .try_recv_stream(&self.core, buf, false, self.core.wake.raw_fd());
        #[cfg(windows)]
        return self.io.try_recv_stream(&self.core, buf, false);
    }

    /// Sends bytes (blocking or non-blocking according to [`Self::is_nonblocking`]).
    pub fn send(&mut self, buf: &[u8]) -> Result<usize, ShmError> {
        if self.is_nonblocking() {
            return self.try_send(buf);
        }
        #[cfg(unix)]
        return self
            .io
            .send_blocking(&self.core, buf, None, self.core.wake.raw_fd());
        #[cfg(windows)]
        return self.io.send_blocking(&self.core, buf, None);
    }

    /// Sends all bytes in `buf`, blocking until complete or peer disconnects.
    pub fn send_all(&mut self, buf: &[u8]) -> Result<(), ShmError> {
        let mut off = 0usize;
        while off < buf.len() {
            let Some(rem) = buf.get(off..) else {
                break;
            };
            #[cfg(unix)]
            let n = self
                .io
                .send_blocking(&self.core, rem, None, self.core.wake.raw_fd())?;
            #[cfg(windows)]
            let n = self.io.send_blocking(&self.core, rem, None)?;
            if n == 0 {
                return Err(ShmError::PeerDisconnected);
            }
            off = off.saturating_add(n);
        }
        Ok(())
    }

    /// Receives bytes (`Ok(0)` on peer EOF; blocking or non-blocking per [`Self::is_nonblocking`]).
    pub fn recv(&mut self, buf: &mut [u8]) -> Result<usize, ShmError> {
        if self.is_nonblocking() {
            return match self.try_recv(buf)? {
                Some(n) => Ok(n),
                None => Err(ShmError::WouldBlock),
            };
        }
        #[cfg(unix)]
        return self
            .io
            .recv_blocking(&self.core, buf, false, None, self.core.wake.raw_fd());
        #[cfg(windows)]
        return self.io.recv_blocking(&self.core, buf, false, None);
    }

    /// Receives bytes with an explicit timeout (`Err(WouldBlock)` if timeout elapses).
    pub fn recv_timeout(&mut self, buf: &mut [u8], timeout: Duration) -> Result<usize, ShmError> {
        #[cfg(unix)]
        return self.io.recv_blocking(
            &self.core,
            buf,
            false,
            Some(timeout),
            self.core.wake.raw_fd(),
        );
        #[cfg(windows)]
        return self.io.recv_blocking(&self.core, buf, false, Some(timeout));
    }

    /// Exposes the underlying mapping for corruption unit tests.
    #[cfg(all(unix, test))]
    pub(crate) fn test_mapping(&self) -> &Mapping {
        &self.core.mapping
    }

    /// Exposes TX ring offsets for corruption unit tests.
    #[cfg(all(unix, test))]
    pub(crate) const fn test_tx_offsets(&self) -> RingOffsets {
        self.core.tx
    }
}

fn shm_to_io_error(err: ShmError) -> io::Error {
    match err {
        ShmError::WouldBlock => io::Error::new(io::ErrorKind::WouldBlock, err),
        ShmError::PeerDisconnected => io::Error::new(io::ErrorKind::BrokenPipe, err),
        ShmError::Os {
            code: Some(code), ..
        } => io::Error::from_raw_os_error(code),
        other => io::Error::other(other),
    }
}

impl Read for ShmClient {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.recv(buf).map_err(shm_to_io_error)
    }
}

impl Write for ShmClient {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.send(buf).map_err(shm_to_io_error)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
