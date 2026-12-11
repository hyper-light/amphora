//! Pure, `unsafe`-free Linux `epoll` SHM interest-list state machine.
//!
//! Tracks registered SHM descriptors per `epfd`, enforcing bounded capacity, exact level-triggered,
//! edge-triggered (`EPOLLET`), and `EPOLLONESHOT` delivery rules, and zero-collision doorbell tags.

use std::collections::BTreeMap;

/// Linux `<sys/epoll.h>` event masks and `epoll_ctl` opcodes (Linux UAPI `uapi/linux/eventpoll.h`).
pub const EPOLLIN: u32 = 0x001;
pub const EPOLLPRI: u32 = 0x002;
pub const EPOLLOUT: u32 = 0x004;
pub const EPOLLERR: u32 = 0x008;
pub const EPOLLHUP: u32 = 0x010;
pub const EPOLLRDHUP: u32 = 0x2000;
pub const EPOLLONESHOT: u32 = 1 << 30;
pub const EPOLLET: u32 = 1 << 31;

pub const EPOLL_CTL_ADD: i32 = 1;
pub const EPOLL_CTL_DEL: i32 = 2;
pub const EPOLL_CTL_MOD: i32 = 3;

/// Typed errors matching Linux `epoll_ctl(2)` errno contracts (`EEXIST`, `ENOENT`, `EINVAL`, `ENOMEM`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EpollError {
    AlreadyExists,
    NotFound,
    InvalidOp,
    CapacityExceeded,
}

/// Live atomic snapshot of one SHM connection's ring and peer-close state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RingReadiness {
    pub has_readable: bool,
    pub has_unread_bytes: bool,
    pub has_writable: bool,
    pub peer_closed: bool,
    pub rx_tail: u64,
    pub tx_head: u64,
}

/// One SHM descriptor registered in an `epoll` interest list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpollEntry {
    pub fd: i32,
    pub conn_id: u64,
    pub events: u32,
    pub data: u64,
    pub disarmed: bool,
    pub last_reported: u32,
    pub last_rx_tail: u64,
    pub last_tx_head: u64,
}

/// Emitted event matching `struct epoll_event { events: u32, u64: u64 }`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FiredEvent {
    pub fd: i32,
    pub events: u32,
    pub data: u64,
}

/// Computes the level-triggered `epoll` event mask from caller interest bits and ring state.
#[must_use]
pub const fn compute_level_mask(interest: u32, snap: RingReadiness) -> u32 {
    let mut out = 0u32;
    if (interest & (EPOLLIN | EPOLLPRI)) != 0 && snap.has_readable {
        out |= EPOLLIN;
    }
    if (interest & EPOLLOUT) != 0 && snap.has_writable {
        out |= EPOLLOUT;
    }
    if snap.peer_closed {
        if !snap.has_unread_bytes {
            out |= EPOLLHUP;
            if (interest & EPOLLRDHUP) != 0 {
                out |= EPOLLRDHUP;
            }
        }
        if (interest & EPOLLOUT) != 0 {
            out |= EPOLLERR;
        }
    }
    out
}

/// Bounded per-`epfd` SHM interest-list state machine with round-robin fairness (`epoll_wait(2)`).
#[derive(Clone, Debug)]
pub struct EpollInterestSet {
    max_entries: usize,
    entries: BTreeMap<i32, EpollEntry>,
    rr_cursor: Option<i32>,
}

impl EpollInterestSet {
    /// Creates an interest set bounded to `max_entries` simultaneous SHM descriptors.
    #[must_use]
    pub const fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            entries: BTreeMap::new(),
            rr_cursor: None,
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[must_use]
    pub fn contains_fd(&self, fd: i32) -> bool {
        self.entries.contains_key(&fd)
    }

    /// Applies `EPOLL_CTL_ADD`, `EPOLL_CTL_MOD`, or `EPOLL_CTL_DEL` for an SHM descriptor.
    pub fn ctl(
        &mut self,
        op: i32,
        fd: i32,
        conn_id: u64,
        events: u32,
        data: u64,
    ) -> Result<(), EpollError> {
        match op {
            EPOLL_CTL_ADD => {
                if self.entries.contains_key(&fd) {
                    return Err(EpollError::AlreadyExists);
                }
                if self.entries.len() >= self.max_entries {
                    return Err(EpollError::CapacityExceeded);
                }
                self.entries.insert(
                    fd,
                    EpollEntry {
                        fd,
                        conn_id,
                        events,
                        data,
                        disarmed: false,
                        last_reported: 0,
                        last_rx_tail: 0,
                        last_tx_head: 0,
                    },
                );
                Ok(())
            }
            EPOLL_CTL_MOD => {
                let entry = self.entries.get_mut(&fd).ok_or(EpollError::NotFound)?;
                entry.conn_id = conn_id;
                entry.events = events;
                entry.data = data;
                entry.disarmed = false;
                entry.last_reported = 0;
                Ok(())
            }
            EPOLL_CTL_DEL => self
                .entries
                .remove(&fd)
                .map(|_| ())
                .ok_or(EpollError::NotFound),
            _ => Err(EpollError::InvalidOp),
        }
    }

    /// Removes `fd` if present (used when pruning closed or recycled descriptors).
    pub fn remove_fd(&mut self, fd: i32) -> bool {
        self.entries.remove(&fd).is_some()
    }

    /// Evaluates registered SHM entries against `probe(fd, conn_id)` in round-robin order starting
    /// at `rr_cursor`, pruning stale entries whose `probe` returns `None`, and emitting up to
    /// `max_events` ready events without starving higher-numbered descriptors.
    pub fn collect_ready(
        &mut self,
        max_events: usize,
        mut probe: impl FnMut(i32, u64) -> Option<RingReadiness>,
        out: &mut Vec<FiredEvent>,
    ) {
        if max_events == 0 || self.entries.is_empty() {
            return;
        }
        let mut stale = Vec::new();
        let mut last_emitted_fd: Option<i32> = None;
        let start = self.rr_cursor.unwrap_or(i32::MIN);

        let mut visit = |entry: &mut EpollEntry| {
            let Some(snap) = probe(entry.fd, entry.conn_id) else {
                stale.push(entry.fd);
                return;
            };
            let level = compute_level_mask(entry.events, snap);
            if level == 0 {
                entry.last_reported = 0;
                return;
            }
            if entry.disarmed {
                return;
            }
            let emit_mask = if (entry.events & EPOLLET) != 0 {
                let newly_set = level & !entry.last_reported;
                let rx_moved = (level & EPOLLIN) != 0 && snap.rx_tail != entry.last_rx_tail;
                let tx_moved = (level & EPOLLOUT) != 0 && snap.tx_head != entry.last_tx_head;
                if newly_set != 0 || rx_moved || tx_moved {
                    level
                } else {
                    0
                }
            } else {
                level
            };
            if emit_mask != 0 && out.len() < max_events {
                out.push(FiredEvent {
                    fd: entry.fd,
                    events: emit_mask,
                    data: entry.data,
                });
                entry.last_reported = level;
                entry.last_rx_tail = snap.rx_tail;
                entry.last_tx_head = snap.tx_head;
                if (entry.events & EPOLLONESHOT) != 0 {
                    entry.disarmed = true;
                }
                last_emitted_fd = Some(entry.fd);
            }
        };

        for entry in self.entries.range_mut(start..).map(|(_, e)| e) {
            visit(entry);
        }
        if start > i32::MIN {
            for entry in self.entries.range_mut(..start).map(|(_, e)| e) {
                visit(entry);
            }
        }
        for fd in stale {
            self.entries.remove(&fd);
        }
        if let Some(fd) = last_emitted_fd {
            self.rr_cursor = fd.checked_add(1);
        }
    }

    /// Returns `(fd, conn_id, want_in, want_out)` for every armed entry needing Dekker parking.
    pub fn armed_watches(&self, out: &mut Vec<(i32, u64, bool, bool)>) {
        out.clear();
        for entry in self.entries.values() {
            if entry.disarmed {
                continue;
            }
            let want_in = (entry.events & (EPOLLIN | EPOLLPRI | EPOLLRDHUP)) != 0;
            let want_out = (entry.events & EPOLLOUT) != 0;
            if want_in || want_out {
                out.push((entry.fd, entry.conn_id, want_in, want_out));
            }
        }
    }
}

/// Reserved negative sentinel packed into [`doorbell_tag`] for an `epfd`'s internal cross-thread
/// wakeup `eventfd`. Cannot collide with real non-negative file descriptors.
pub const WAKE_FD_SENTINEL: i32 = -1;

/// Packs a per-process 32-bit nonce and `fd` into an `epoll_event.u64` tag so kernel doorbell
/// notifications for SHM descriptors are distinguished unambiguously from user-registered non-SHM
/// descriptors.
#[must_use]
pub const fn doorbell_tag(nonce: u32, fd: i32) -> u64 {
    let [n0, n1, n2, n3] = nonce.to_le_bytes();
    let [f0, f1, f2, f3] = fd.to_le_bytes();
    u64::from_le_bytes([f0, f1, f2, f3, n0, n1, n2, n3])
}

/// Tag identifying an `epfd`'s internal cross-thread wakeup `eventfd`.
#[must_use]
pub const fn wake_tag(nonce: u32) -> u64 {
    doorbell_tag(nonce, WAKE_FD_SENTINEL)
}

/// Extracts `Some(fd)` if `tag` carries our process `nonce`.
#[must_use]
pub const fn decode_doorbell_tag(nonce: u32, tag: u64) -> Option<i32> {
    let [f0, f1, f2, f3, n0, n1, n2, n3] = tag.to_le_bytes();
    if u32::from_le_bytes([n0, n1, n2, n3]) == nonce {
        Some(i32::from_le_bytes([f0, f1, f2, f3]))
    } else {
        None
    }
}
