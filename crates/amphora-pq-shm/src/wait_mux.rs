//! Pure, `unsafe`-free single-doorbell waiter coordinator shared across Unix and Windows.
//!
//! Eliminates stolen doorbell wakeups when concurrent threads wait on the same `HRTSHM01` stream
//! (for example `recv_blocking` + `send_blocking` under split TX/RX locks, or blocking stream I/O
//! alongside `poll` / `select` / `kevent` / `epoll` / `WSAPoll` / `WSAWaitForMultipleEvents`).
//!
//! Invariants:
//! - At most one unwakered OS poller (`leader_polling` OR `has_unwakered_ext`) watches `ctrl_fd`
//!   at a time; additional direct waiters sleep on `cvar` with zero extra OS file descriptors.
//! - `ParkGuard` reference-counts `rx_parked` and `tx_parked` and captures `start_epoch` under the
//!   same lock before publishing the SHM parked bit + `SeqCst` fence, closing every arm-vs-drain
//!   race window.
//! - Draining `ctrl_fd` is serialized under the coordinator lock, advances `epoch`, and wakes all
//!   `cvar` followers and registered external multiplexers (`kqueue` `EVFILT_USER`, Linux `eventfd`,
//!   macOS local pipe, or Windows `WSAEVENT`).

use std::sync::atomic::{AtomicU32, Ordering, fence};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::layout::ShmError;

/// Direction of a Dekker parking announcement on a bidirectional `HRTSHM01` stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParkDir {
    /// Waiting for inbound RX bytes or peer EOF (`rx.cons_parked`).
    Rx,
    /// Waiting for outbound TX ring space or peer EOF (`tx.prod_parked`).
    Tx,
}

/// Non-blocking wakeup signal for a concurrently parked external OS multiplexer.
pub(crate) trait ExtWakerSignal: Copy + Eq {
    fn signal(self);
}

/// Outcome of one kernel doorbell poll performed by the active Leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PollEvent {
    Timeout,
    Readable,
    HupOnly,
}

#[derive(Debug)]
struct WaitState<W> {
    leader_polling: bool,
    has_unwakered_ext: bool,
    ext_pollers: u32,
    followers: u32,
    rx_parked: u32,
    tx_parked: u32,
    epoch: u64,
    peer_eof: bool,
    next_waker_id: u64,
    ext_wakers: Vec<(u64, W)>,
}

impl<W: ExtWakerSignal> WaitState<W> {
    const fn new() -> Self {
        Self {
            leader_polling: false,
            has_unwakered_ext: false,
            ext_pollers: 0,
            followers: 0,
            rx_parked: 0,
            tx_parked: 0,
            epoch: 0,
            peer_eof: false,
            next_waker_id: 0,
            ext_wakers: Vec::new(),
        }
    }

    fn bump_and_signal(&mut self, cvar: &Condvar, skip_waker_id: Option<u64>) {
        self.epoch = self.epoch.wrapping_add(1);
        if self.followers > 0 {
            cvar.notify_all();
        }
        for &(id, waker) in &self.ext_wakers {
            if skip_waker_id != Some(id) {
                waker.signal();
            }
        }
    }

    fn mark_eof_and_signal(&mut self, cvar: &Condvar) {
        self.peer_eof = true;
        self.bump_and_signal(cvar, None);
    }
}

/// Portable single-doorbell coordinator embedded in each OS `WakeChannel`.
#[derive(Debug)]
pub(crate) struct WaitMux<W: ExtWakerSignal> {
    state: Mutex<WaitState<W>>,
    cvar: Condvar,
}

struct LeaderGuard<'a, W: ExtWakerSignal> {
    mux: &'a WaitMux<W>,
    active: bool,
}

impl<W: ExtWakerSignal> Drop for LeaderGuard<'_, W> {
    fn drop(&mut self) {
        if self.active {
            let mut guard = self.mux.lock_state();
            guard.leader_polling = false;
            if guard.followers > 0 {
                self.mux.cvar.notify_all();
            }
        }
    }
}

/// RAII guard registering an external multiplexer (`poll_mixed`, multi-fd `poll`, `pselect`,
/// `kevent`, `epoll_wait`, `WSAWaitForMultipleEvents`) on a [`WaitMux`].
pub(crate) struct ExtPollerGuard<'a, W: ExtWakerSignal> {
    mux: &'a WaitMux<W>,
    waker_id: Option<u64>,
    owns_unwakered: bool,
}

impl<W: ExtWakerSignal> ExtPollerGuard<'_, W> {
    #[inline]
    pub(crate) const fn waker_id(&self) -> Option<u64> {
        self.waker_id
    }
}

impl<W: ExtWakerSignal> Drop for ExtPollerGuard<'_, W> {
    fn drop(&mut self) {
        self.mux.leave_ext(self.waker_id, self.owns_unwakered);
    }
}

impl<W: ExtWakerSignal> WaitMux<W> {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            state: Mutex::new(WaitState::new()),
            cvar: Condvar::new(),
        }
    }

    #[inline]
    fn lock_state(&self) -> MutexGuard<'_, WaitState<W>> {
        match self.state.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Reference-counts the local waiter for `dir`, sets the SHM Dekker parked flag (`Release`),
    /// captures the current wake `epoch`, and issues the Dekker `SeqCst` fence.
    #[inline]
    pub(crate) fn arm_park(&self, dir: ParkDir, flag: Option<&AtomicU32>) -> u64 {
        let mut st = self.lock_state();
        let start_epoch = st.epoch;
        match dir {
            ParkDir::Rx => st.rx_parked = st.rx_parked.saturating_add(1),
            ParkDir::Tx => st.tx_parked = st.tx_parked.saturating_add(1),
        }
        if let Some(f) = flag {
            f.store(1, Ordering::Release);
        }
        drop(st);
        fence(Ordering::SeqCst);
        start_epoch
    }

    /// Releases one local `ParkGuard` for `dir`; clears the SHM Dekker flag only when the last
    /// local waiter for `dir` leaves, recording `rung` if the peer had already claimed it.
    #[inline]
    pub(crate) fn disarm_park(&self, dir: ParkDir, flag: Option<&AtomicU32>, rung: &AtomicU32) {
        let mut st = self.lock_state();
        let remaining = match dir {
            ParkDir::Rx => {
                st.rx_parked = st.rx_parked.saturating_sub(1);
                st.rx_parked
            }
            ParkDir::Tx => {
                st.tx_parked = st.tx_parked.saturating_sub(1);
                st.tx_parked
            }
        };
        if remaining == 0 && flag.is_some_and(|f| f.swap(0, Ordering::AcqRel) == 0) {
            rung.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drains stale doorbell bytes only when `rung > 0` and no poller is currently watching
    /// `ctrl_fd`, preventing pre-park drains from stealing a live bell from a concurrent waiter.
    pub(crate) fn drain_if_rung(
        &self,
        rung: &AtomicU32,
        drain: impl FnOnce() -> Result<usize, ShmError>,
    ) -> Result<(), ShmError> {
        if rung.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let mut st = self.lock_state();
        if st.peer_eof {
            return Err(ShmError::PeerDisconnected);
        }
        if st.leader_polling || st.ext_pollers > 0 {
            return Ok(());
        }
        match drain() {
            Ok(n) => {
                if n > 0 {
                    st.bump_and_signal(&self.cvar, None);
                }
                Ok(())
            }
            Err(ShmError::PeerDisconnected) => {
                st.mark_eof_and_signal(&self.cvar);
                Err(ShmError::PeerDisconnected)
            }
            Err(e) => Err(e),
        }
    }

    /// Coordinated blocking doorbell wait for direct waiters (`send_blocking`, `recv_blocking`,
    /// single-fd `poll`/`select`/`WSAPoll`).
    ///
    /// Returns `Ok(true)` if woken (or if any drain occurred since `start_epoch`), `Ok(false)` on
    /// timeout, or `Err(PeerDisconnected)` on doorbell EOF/error.
    pub(crate) fn wait_blocking_since(
        &self,
        start_epoch: u64,
        timeout: Option<Duration>,
        mut poll_once: impl FnMut(Option<Duration>) -> Result<PollEvent, ShmError>,
        mut drain: impl FnMut() -> Result<usize, ShmError>,
    ) -> Result<bool, ShmError> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        let mut guard = self.lock_state();
        loop {
            if guard.peer_eof {
                return Err(ShmError::PeerDisconnected);
            }
            if guard.epoch != start_epoch {
                return Ok(true);
            }
            if !guard.leader_polling && guard.ext_pollers == 0 {
                let rem = match deadline {
                    None => None,
                    Some(end) => {
                        let now = Instant::now();
                        if now >= end {
                            return Ok(false);
                        }
                        Some(end.saturating_duration_since(now))
                    }
                };
                guard.leader_polling = true;
                drop(guard);

                let mut leader_guard = LeaderGuard {
                    mux: self,
                    active: true,
                };
                let poll_res = poll_once(rem);

                let mut g = self.lock_state();
                g.leader_polling = false;
                leader_guard.active = false;
                return match poll_res {
                    Err(e) => {
                        if g.followers > 0 {
                            self.cvar.notify_all();
                        }
                        Err(e)
                    }
                    Ok(PollEvent::Timeout) => {
                        if g.followers > 0 {
                            self.cvar.notify_all();
                        }
                        Ok(false)
                    }
                    Ok(PollEvent::Readable) => match drain() {
                        Ok(_) => {
                            g.bump_and_signal(&self.cvar, None);
                            Ok(true)
                        }
                        Err(ShmError::PeerDisconnected) => {
                            g.mark_eof_and_signal(&self.cvar);
                            Err(ShmError::PeerDisconnected)
                        }
                        Err(e) => {
                            g.bump_and_signal(&self.cvar, None);
                            Err(e)
                        }
                    },
                    Ok(PollEvent::HupOnly) => {
                        let _ = drain();
                        g.mark_eof_and_signal(&self.cvar);
                        Err(ShmError::PeerDisconnected)
                    }
                };
            }

            let wait_rem = match deadline {
                None => None,
                Some(end) => {
                    let now = Instant::now();
                    if now >= end {
                        return Ok(false);
                    }
                    Some(end.saturating_duration_since(now))
                }
            };
            guard.followers = guard.followers.saturating_add(1);
            let timed_out = match wait_rem {
                None => {
                    guard = match self.cvar.wait(guard) {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    false
                }
                Some(rem) => {
                    let (g, res) = match self.cvar.wait_timeout(guard, rem) {
                        Ok(pair) => pair,
                        Err(p) => p.into_inner(),
                    };
                    guard = g;
                    res.timed_out()
                }
            };
            guard.followers = guard.followers.saturating_sub(1);
            if guard.peer_eof {
                return Err(ShmError::PeerDisconnected);
            }
            if guard.epoch != start_epoch {
                return Ok(true);
            }
            if timed_out {
                return Ok(false);
            }
        }
    }

    /// Registers an uncontended external multiplexer without allocating a wake handle. Returns
    /// `None` if a Leader or another external multiplexer is already active on this channel.
    pub(crate) fn try_enter_ext_uncontended(&self) -> Option<ExtPollerGuard<'_, W>> {
        let mut st = self.lock_state();
        if !st.leader_polling && st.ext_pollers == 0 {
            st.ext_pollers = 1;
            st.has_unwakered_ext = true;
            Some(ExtPollerGuard {
                mux: self,
                waker_id: None,
                owns_unwakered: true,
            })
        } else {
            None
        }
    }

    /// Registers an external multiplexer with an optional non-blocking wake handle.
    pub(crate) fn enter_ext(&self, waker: Option<W>) -> ExtPollerGuard<'_, W> {
        let mut st = self.lock_state();
        st.ext_pollers = st.ext_pollers.saturating_add(1);
        let waker_id = if let Some(w) = waker {
            st.next_waker_id = st.next_waker_id.wrapping_add(1);
            let id = st.next_waker_id;
            if st.ext_wakers.try_reserve(1).is_ok() {
                st.ext_wakers.push((id, w));
                Some(id)
            } else {
                None
            }
        } else {
            None
        };
        ExtPollerGuard {
            mux: self,
            waker_id,
            owns_unwakered: false,
        }
    }

    fn leave_ext(&self, waker_id: Option<u64>, owns_unwakered: bool) {
        let mut st = self.lock_state();
        if let Some(id) = waker_id
            && let Some(pos) = st.ext_wakers.iter().position(|(k, _)| *k == id)
        {
            st.ext_wakers.swap_remove(pos);
        }
        if owns_unwakered {
            st.has_unwakered_ext = false;
        }
        st.ext_pollers = st.ext_pollers.saturating_sub(1);
        if st.ext_pollers == 0 && st.followers > 0 {
            self.cvar.notify_all();
        }
    }

    /// Drains `ctrl_fd` on behalf of an external multiplexer. Returns `Ok(true)` if drained,
    /// `Ok(false)` if deferred to an active unwakered owner, or `Err(PeerDisconnected)` on EOF.
    pub(crate) fn drain_wakes_ext(
        &self,
        my_waker_id: Option<u64>,
        hup_only: bool,
        drain: impl FnOnce() -> Result<usize, ShmError>,
    ) -> Result<bool, ShmError> {
        let mut st = self.lock_state();
        let defer = st.leader_polling || (my_waker_id.is_some() && st.has_unwakered_ext);
        if defer {
            if hup_only {
                st.mark_eof_and_signal(&self.cvar);
                return Err(ShmError::PeerDisconnected);
            }
            return Ok(false);
        }
        match drain() {
            Ok(_) => {
                if hup_only {
                    st.mark_eof_and_signal(&self.cvar);
                    return Err(ShmError::PeerDisconnected);
                }
                st.bump_and_signal(&self.cvar, my_waker_id);
                Ok(true)
            }
            Err(ShmError::PeerDisconnected) => {
                st.mark_eof_and_signal(&self.cvar);
                Err(ShmError::PeerDisconnected)
            }
            Err(e) => {
                st.bump_and_signal(&self.cvar, my_waker_id);
                Err(e)
            }
        }
    }

    /// Wakes all local followers and registered external multiplexers (e.g. on local `close()`).
    pub(crate) fn notify_local(&self) {
        let mut st = self.lock_state();
        st.bump_and_signal(&self.cvar, None);
    }
}
