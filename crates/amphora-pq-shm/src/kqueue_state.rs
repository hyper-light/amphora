//! Pure, `unsafe`-free macOS / BSD `kqueue` SHM interest-list state machine.
//!
//! Tracks registered SHM `(fd, filter)` entries per `kq`, enforcing bounded capacity, exact
//! `EV_ADD`/`EV_DELETE`/`EV_ENABLE`/`EV_DISABLE`/`EV_ONESHOT`/`EV_CLEAR`/`EV_DISPATCH`/
//! `EV_RECEIPT`/`EV_EOF` semantics, round-robin delivery fairness, and zero-collision doorbell tags.

use std::collections::BTreeMap;

/// BSD / XNU `<sys/event.h>` filter and flag constants.
pub const EVFILT_READ: i16 = -1;
pub const EVFILT_WRITE: i16 = -2;
pub const EVFILT_USER: i16 = -10;

pub const EV_ADD: u16 = 0x0001;
pub const EV_DELETE: u16 = 0x0002;
pub const EV_ENABLE: u16 = 0x0004;
pub const EV_DISABLE: u16 = 0x0008;
pub const EV_ONESHOT: u16 = 0x0010;
pub const EV_CLEAR: u16 = 0x0020;
pub const EV_RECEIPT: u16 = 0x0040;
pub const EV_DISPATCH: u16 = 0x0080;
pub const EV_ERROR: u16 = 0x4000;
pub const EV_EOF: u16 = 0x8000;

pub const NOTE_TRIGGER: u32 = 0x0100_0000;

/// Portable POSIX errno values used in `EV_ERROR` receipts (`<sys/errno.h>`).
pub const KQ_ENOENT: i64 = 2;
pub const KQ_ENOMEM: i64 = 12;

/// Live atomic snapshot of one SHM connection for `kqueue` filter evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KqueueReadiness {
    pub has_readable: bool,
    pub has_unread_bytes: bool,
    pub readable_bytes: usize,
    pub has_writable: bool,
    pub writable_bytes: usize,
    pub peer_closed: bool,
    pub rx_tail: u64,
    pub tx_head: u64,
}

/// One registered `(fd, filter)` SHM entry inside a `kqueue`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KqueueEntry {
    pub fd: i32,
    pub filter: i16,
    pub conn_id: u64,
    pub flags: u16,
    pub fflags: u32,
    pub udata: u64,
    pub ext: [u64; 2],
    pub disabled: bool,
    pub last_fired: bool,
    pub last_eof: bool,
    pub last_rx_tail: u64,
    pub last_tx_head: u64,
}

/// Emitted kqueue event mapped onto `struct kevent` or `struct kevent64_s`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FiredKevent {
    pub ident: u64,
    pub filter: i16,
    pub flags: u16,
    pub fflags: u32,
    pub data: i64,
    pub udata: u64,
    pub ext: [u64; 2],
}

/// Kernel doorbell watch synchronization requested by a single changelist operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DoorbellAction {
    None,
    Add(i32),
    Delete(i32),
}

/// Result of applying one SHM changelist item to [`KqueueInterestSet`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KqueueChangeOutcome {
    pub doorbell: DoorbellAction,
    pub receipt: Option<FiredKevent>,
    pub woke_interest: bool,
}

/// Input parameters for one `kevent` / `kevent64` changelist item targeting an SHM descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KqueueChange {
    pub fd: i32,
    pub filter: i16,
    pub conn_id: u64,
    pub flags: u16,
    pub fflags: u32,
    pub udata: u64,
    pub ext: [u64; 2],
}

/// Bounded per-`kq` SHM interest-list state machine with round-robin fairness.
#[derive(Clone, Debug)]
pub struct KqueueInterestSet {
    max_entries: usize,
    entries: BTreeMap<(i32, i16), KqueueEntry>,
    rr_cursor: Option<(i32, i16)>,
}

impl KqueueInterestSet {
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
    pub fn has_fd(&self, fd: i32) -> bool {
        self.entries.contains_key(&(fd, EVFILT_READ))
            || self.entries.contains_key(&(fd, EVFILT_WRITE))
    }

    #[must_use]
    pub fn contains(&self, fd: i32, filter: i16) -> bool {
        self.entries.contains_key(&(fd, filter))
    }

    fn has_enabled_filter(&self, fd: i32) -> bool {
        self.entries
            .get(&(fd, EVFILT_READ))
            .is_some_and(|e| !e.disabled)
            || self
                .entries
                .get(&(fd, EVFILT_WRITE))
                .is_some_and(|e| !e.disabled)
    }

    /// Applies one `kevent` / `kevent64` changelist item for an SHM descriptor (`EVFILT_READ` or
    /// `EVFILT_WRITE`).
    pub fn apply_change(&mut self, change: KqueueChange) -> KqueueChangeOutcome {
        let KqueueChange {
            fd,
            filter,
            conn_id,
            flags,
            fflags,
            udata,
            ext,
        } = change;
        let had_enabled_before = self.has_enabled_filter(fd);
        let key = (fd, filter);
        let ident = u64::try_from(fd).unwrap_or(0);
        let receipt_ok = |out_udata: u64| {
            if (flags & EV_RECEIPT) != 0 {
                Some(FiredKevent {
                    ident,
                    filter,
                    flags: EV_ERROR,
                    fflags: 0,
                    data: 0,
                    udata: out_udata,
                    ext,
                })
            } else {
                None
            }
        };
        let receipt_err = |errno: i64| {
            Some(FiredKevent {
                ident,
                filter,
                flags: EV_ERROR,
                fflags: 0,
                data: errno,
                udata,
                ext,
            })
        };

        let mut woke_interest = false;
        let receipt = if (flags & EV_DELETE) != 0 {
            if self.entries.remove(&key).is_some() {
                receipt_ok(udata)
            } else {
                receipt_err(KQ_ENOENT)
            }
        } else if (flags & EV_ADD) != 0 {
            let replacing = self.entries.contains_key(&key);
            if !replacing && self.entries.len() >= self.max_entries {
                return KqueueChangeOutcome {
                    doorbell: DoorbellAction::None,
                    receipt: receipt_err(KQ_ENOMEM),
                    woke_interest: false,
                };
            }
            let disabled = (flags & EV_DISABLE) != 0 && (flags & EV_ENABLE) == 0;
            let stored_flags = flags & (EV_ONESHOT | EV_CLEAR | EV_DISPATCH);
            self.entries.insert(
                key,
                KqueueEntry {
                    fd,
                    filter,
                    conn_id,
                    flags: stored_flags,
                    fflags,
                    udata,
                    ext,
                    disabled,
                    last_fired: false,
                    last_eof: false,
                    last_rx_tail: 0,
                    last_tx_head: 0,
                },
            );
            woke_interest = !disabled;
            receipt_ok(udata)
        } else if let Some(entry) = self.entries.get_mut(&key) {
            if (flags & EV_DISABLE) != 0 {
                entry.disabled = true;
            } else if (flags & EV_ENABLE) != 0 {
                entry.disabled = false;
                entry.last_fired = false;
                woke_interest = true;
            }
            receipt_ok(entry.udata)
        } else {
            receipt_err(KQ_ENOENT)
        };

        let has_enabled_after = self.has_enabled_filter(fd);
        let doorbell = match (had_enabled_before, has_enabled_after) {
            (false, true) => DoorbellAction::Add(fd),
            (true, false) => DoorbellAction::Delete(fd),
            _ => DoorbellAction::None,
        };

        KqueueChangeOutcome {
            doorbell,
            receipt,
            woke_interest,
        }
    }

    /// Removes all filters registered for `fd` (e.g. when `close(fd)` runs).
    pub fn remove_fd(&mut self, fd: i32) -> bool {
        let a = self.entries.remove(&(fd, EVFILT_READ)).is_some();
        let b = self.entries.remove(&(fd, EVFILT_WRITE)).is_some();
        a || b
    }

    /// Evaluates registered SHM entries in round-robin order starting at `rr_cursor`, pruning stale
    /// entries whose `probe` returns `None`, and emitting up to `max_events` ready events.
    /// Returns file descriptors whose last enabled filter was removed or pruned.
    pub fn collect_ready(
        &mut self,
        max_events: usize,
        mut probe: impl FnMut(i32, u64) -> Option<KqueueReadiness>,
        out: &mut Vec<FiredKevent>,
    ) -> Vec<i32> {
        if max_events == 0 || self.entries.is_empty() {
            return Vec::new();
        }
        let mut to_remove: Vec<(i32, i16)> = Vec::new();
        let mut last_emitted_key: Option<(i32, i16)> = None;
        let start = self.rr_cursor.unwrap_or((i32::MIN, i16::MIN));

        let mut visit = |entry: &mut KqueueEntry| {
            let Some(snap) = probe(entry.fd, entry.conn_id) else {
                to_remove.push((entry.fd, entry.filter));
                return;
            };
            let (is_ready, data_bytes, cursor_moved) = match entry.filter {
                EVFILT_READ => {
                    let bytes = if snap.has_unread_bytes {
                        snap.readable_bytes.max(1)
                    } else {
                        0
                    };
                    (snap.has_readable, bytes, snap.rx_tail != entry.last_rx_tail)
                }
                EVFILT_WRITE => (
                    snap.has_writable,
                    snap.writable_bytes,
                    snap.tx_head != entry.last_tx_head,
                ),
                _ => return,
            };

            if !is_ready {
                entry.last_fired = false;
                return;
            }
            if entry.disabled {
                return;
            }
            let should_emit = if (entry.flags & EV_CLEAR) != 0 {
                !entry.last_fired || cursor_moved || (snap.peer_closed && !entry.last_eof)
            } else {
                true
            };
            if should_emit && out.len() < max_events {
                let mut ev_flags = entry.flags & (EV_CLEAR | EV_ONESHOT | EV_DISPATCH);
                if snap.peer_closed {
                    ev_flags |= EV_EOF;
                }
                out.push(FiredKevent {
                    ident: u64::try_from(entry.fd).unwrap_or(0),
                    filter: entry.filter,
                    flags: ev_flags,
                    fflags: 0,
                    data: i64::try_from(data_bytes).unwrap_or(i64::MAX),
                    udata: entry.udata,
                    ext: entry.ext,
                });
                entry.last_fired = true;
                entry.last_eof = snap.peer_closed;
                entry.last_rx_tail = snap.rx_tail;
                entry.last_tx_head = snap.tx_head;
                if (entry.flags & EV_ONESHOT) != 0 {
                    to_remove.push((entry.fd, entry.filter));
                } else if (entry.flags & EV_DISPATCH) != 0 {
                    entry.disabled = true;
                }
                last_emitted_key = Some((entry.fd, entry.filter));
            }
        };

        for entry in self.entries.range_mut(start..).map(|(_, e)| e) {
            visit(entry);
        }
        if start > (i32::MIN, i16::MIN) {
            for entry in self.entries.range_mut(..start).map(|(_, e)| e) {
                visit(entry);
            }
        }

        let mut deactivated_fds = Vec::new();
        for key in to_remove {
            let had_enabled = self.has_enabled_filter(key.0);
            self.entries.remove(&key);
            if had_enabled && !self.has_enabled_filter(key.0) && !deactivated_fds.contains(&key.0) {
                deactivated_fds.push(key.0);
            }
        }
        if let Some((fd, filter)) = last_emitted_key {
            self.rr_cursor = match filter.checked_add(1) {
                Some(next_f) => Some((fd, next_f)),
                None => fd.checked_add(1).map(|next_fd| (next_fd, i16::MIN)),
            };
        }
        deactivated_fds
    }

    /// Aggregates `(fd, conn_id, want_in, want_out)` for every descriptor with at least one
    /// enabled filter needing Dekker parking.
    pub fn armed_watches(&self, out: &mut Vec<(i32, u64, bool, bool)>) {
        out.clear();
        for entry in self.entries.values() {
            if entry.disabled {
                continue;
            }
            let want_in = entry.filter == EVFILT_READ;
            let want_out = entry.filter == EVFILT_WRITE;
            if let Some(existing) = out
                .iter_mut()
                .find(|(fd, cid, _, _)| *fd == entry.fd && *cid == entry.conn_id)
            {
                existing.2 |= want_in;
                existing.3 |= want_out;
            } else {
                out.push((entry.fd, entry.conn_id, want_in, want_out));
            }
        }
    }
}

/// Non-colliding `EVFILT_USER` ident derived from the process nonce for cross-thread `kevent`
/// wakeups.
#[must_use]
pub const fn kqueue_wake_ident(nonce: u32) -> usize {
    let [n0, n1, n2, n3] = nonce.to_le_bytes();
    let tag = u64::from_le_bytes([0x51, 0x4B, 0x48, 0x53, n0, n1, n2, n3]);
    #[cfg(target_pointer_width = "64")]
    {
        usize::from_ne_bytes(tag.to_ne_bytes())
    }
    #[cfg(target_pointer_width = "32")]
    {
        let _ = tag;
        usize::from_ne_bytes([n0, n1, n2, n3])
    }
}
