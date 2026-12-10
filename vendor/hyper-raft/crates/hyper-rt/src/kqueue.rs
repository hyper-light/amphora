//! The kqueue driver (macOS, BSD): `EVFILT_USER` for kicks, the kernel's wait for events
//! [B: kqueue(2)]. macOS has no completion I/O, so later phases drive sockets by readiness through the
//! same `wait`. BSD's calls are rustix's `kevent`; macOS's are all [`kevent64`], XNU serving a queue one
//! record format (`EINVAL` for another).
//!
//! On macOS a wait that may not block passes `KEVENT_FLAG_IMMEDIATE`. The loop of a busy shard asks what is
//! ready once a quantum, and `kevent` with a zero timeout that found nothing slept until a deadline
//! already past: 14.5 µs a call, 1.9 µs of it CPU, where the flag answers in 0.15 µs (M5 Max, macOS 26.4,
//! measured 2026-12-10).
//!
//! On macOS a timed wait is a one-shot `EVFILT_TIMER` with `NOTE_CRITICAL` in the wait's own call, the
//! wait itself untimed: XNU coalesces a `kevent` timeout as it sees fit, so a 1 ms wait ended at 1.3 ms at
//! the median and a 5 ms one at 6.3 ms, where the critical timer ended within 0.05 ms of its deadline
//! (measured 2026-10-16, docs/runtime.md §3.6). The shard's tick, the most a wait may end late, could be
//! the timer's `NOTE_LEEWAY`; it is a few microseconds on Apple silicon, so the timer takes none.
//!
//! On macOS a readiness arm makes no system call of its own: what it changes rides in the next wait's
//! call, which the loop makes anyway, beside the timer's change.
//!
//! - A socket this crate opened is registered for reads once, `EV_ADD | EV_CLEAR`, by its first read wait,
//!   and the edges are kept in user space ([`crate::epoll_state::EdgeTable`], as the epoll driver keeps
//!   `EPOLLET`'s): every read wait after it changes nothing in the kernel. A one-shot registration
//!   allocated and dropped a knote a wait, half of what a one-query exchange cost a server of 16 shards
//!   in CPU (9.8 to 10.9 µs against 4.6 to 5.5 µs, M5 Max, measured 2026-12-10).
//! - Its write waits stay one-shot (`EV_ADD | EV_ONESHOT`): XNU signals a socket's write filter each time
//!   the peer reads (`sowwakeup`), so a registration that stayed would wake the shard for every answer
//!   read, where a write waits only once its send buffer fills.
//! - Any other descriptor is one-shot in both directions and asked its kind once an arm (`fstat`), so a
//!   named FIFO keeps its select path. One-shot changes name their descriptor afresh each arm, so a
//!   descriptor closed and its number reused is never mistaken for the one registered before it.
//!
//! The queue is created and its kick event registered by [`prepare`] on whatever thread builds
//! the shard's seed (the registry owns the descriptor and pins each foreign borrow);
//! the driver itself, which holds an event buffer of raw kernel records, is built on the shard's
//! own thread by [`KqueueDriver::from_prepared`].
#![allow(unsafe_code)]

use std::os::fd::OwnedFd;

use crate::driver::KickFd;
#[cfg(not(target_os = "macos"))]
use std::time::Duration;

use rustix::event::kqueue::kqueue;
#[cfg(not(target_os = "macos"))]
use rustix::event::kqueue::{Event, EventFilter, EventFlags, UserDefinedFlags, UserFlags, kevent};
use rustix::io::Errno;

use crate::driver::{Completion, Driver, DriverKind, Kick, nanos_since, refused};
#[cfg(target_os = "macos")]
use crate::epoll_state::{ArmAction, EdgeTable};
use crate::error::RtError;
use crate::interests::{HandleNews, Readiness};

#[cfg(target_os = "macos")]
use rustix::event::{FdSetElement, FdSetIter, fd_set_insert, fd_set_num_elements};

/// Format: the identifier of the kick event on the queue.
#[cfg(target_os = "macos")]
const KICK_IDENT: u64 = 0;
/// Format: the identifier of the kick event on the queue.
#[cfg(not(target_os = "macos"))]
const KICK_IDENT: isize = 0;

/// Shape: events drained per wait; a wait that fills the buffer returns and the next wait drains
/// the rest (kqueue keeps them), so the size bounds latency, not correctness.
const EVENTS_PER_WAIT: usize = 64;

/// Format: the identifier of a timed wait's timer on the queue (macOS); filters keep their own
/// identifiers, so the kick's 0 is not in its way.
#[cfg(target_os = "macos")]
const TIMER_IDENT: u64 = 1;

/// The driver.
pub struct KqueueDriver {
    kq: KickFd,
    /// The shard-clock reading the driver counts its clock from (`machine::clock::shard_clock_ns`).
    epoch: u64,
    #[cfg(not(target_os = "macos"))]
    events: Vec<Event>,
    /// The records the wait's call fills (macOS).
    #[cfg(target_os = "macos")]
    events: Vec<libc::kevent64_s>,
    nops: Vec<u64>,
    /// A timed wait's timer (macOS).
    #[cfg(target_os = "macos")]
    timer: Timer,
    /// The sockets registered once for reads, and the edges they reported (macOS).
    #[cfg(target_os = "macos")]
    edges: EdgeTable,
    /// Darwin's named FIFOs do not report empty-writer EOF through kqueue or poll.
    /// They share this reactor's wait through unlimited select, including its kqueue FD.
    #[cfg(target_os = "macos")]
    fifos: Vec<Fifo>,
    /// The handles the loop may wait on (`reserve_handles`): the most FIFO records, and the most refusals
    /// held, one a handle (macOS).
    #[cfg(target_os = "macos")]
    handle_bound: usize,
    #[cfg(target_os = "macos")]
    reads: Vec<FdSetElement>,
    #[cfg(target_os = "macos")]
    writes: Vec<FdSetElement>,
    /// Readiness changes the next wait's call makes (macOS), at most [`KqueueDriver::change_room`].
    #[cfg(target_os = "macos")]
    changes: Vec<libc::kevent64_s>,
    /// The refusals of changes made early (`flush_changes`), one a descriptor whatever its tag, which the
    /// next wait returns (macOS); at most `handle_bound`.
    #[cfg(target_os = "macos")]
    held: Vec<Held>,
    /// The system calls the driver made (macOS).
    #[cfg(target_os = "macos")]
    syscalls: Syscalls,
}

/// The system calls a driver made (macOS): its `kevent64` calls and its descriptor-kind checks (`fstat`).
#[cfg(target_os = "macos")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Syscalls {
    kevent: u64,
    fstat: u64,
}

#[cfg(target_os = "macos")]
struct Fifo {
    raw: i32,
    want: Readiness,
    tag: u64,
    fired: Readiness,
}

/// A refusal held for the next wait: the descriptor whose registration the OS refused (its receipt's
/// `ident`), so a disarm of it takes the refusal back whatever its tag, and the completion that reports it.
#[cfg(target_os = "macos")]
struct Held {
    raw: i32,
    completion: Completion,
}

/// Where an arm's waits go (macOS): a named FIFO's select path, or the queue's one-shot filters on `ident`.
#[cfg(target_os = "macos")]
#[derive(Clone, Copy)]
enum Path {
    Fifo,
    Queue { ident: u64 },
}

/// A timed wait's one-shot timer: whether one a wait armed has not yet fired, and when it does.
#[cfg(target_os = "macos")]
#[derive(Debug, Default)]
struct Timer {
    armed: bool,
    /// When the armed timer fires, on the driver's clock.
    due_ns: u64,
    /// The most a timed wait may end late ([`Driver::set_timer_slack_ns`]).
    slack_ns: u64,
}

#[cfg(target_os = "macos")]
impl Timer {
    /// Whether the armed timer already ends a wait due at `due_ns`, within the slack a wait may end late:
    /// a deadline carried from wait to wait is read against the clock again by each, so it moves by the
    /// time between two readings.
    fn ends_at(&self, due_ns: u64) -> bool {
        self.armed && self.due_ns.abs_diff(due_ns) <= self.slack_ns
    }
}

/// Whether `tag` names a socket this crate opened by its number and a generation of its own: one tag, one
/// socket, so its registration can outlive a wait.
#[cfg(target_os = "macos")]
fn names_one_socket(raw: i32, tag: u64) -> bool {
    crate::interests::is_socket_tag(tag) && tag != crate::interests::socket_tag_of(raw)
}

/// Whether `change` is a one-shot arm's, which the next arm of its descriptor takes back; a socket's one
/// registration, and its deletion, are not.
#[cfg(target_os = "macos")]
fn is_one_shot(change: &libc::kevent64_s) -> bool {
    change.flags & libc::EV_ONESHOT != 0
}

/// The change that arms (`EV_ADD | EV_ONESHOT`, replacing one armed) or removes (`EV_DELETE`) the
/// timer, `ns` from now.
#[cfg(target_os = "macos")]
fn timer_change(flags: u16, ns: u64) -> libc::kevent64_s {
    libc::kevent64_s {
        fflags: libc::NOTE_NSECONDS | libc::NOTE_CRITICAL,
        data: i64::try_from(ns).unwrap_or(i64::MAX),
        ..change(TIMER_IDENT, libc::EVFILT_TIMER, flags, 0)
    }
}

/// A change to the registration of `filter` on `ident`, whose events carry `udata`.
#[cfg(target_os = "macos")]
const fn change(ident: u64, filter: i16, flags: u16, udata: u64) -> libc::kevent64_s {
    libc::kevent64_s {
        ident,
        filter,
        flags,
        fflags: 0,
        data: 0,
        udata,
        ext: [0; 2],
    }
}

/// Whether a [`kevent64`] call may sleep until an event.
#[cfg(target_os = "macos")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wait {
    /// Until the first event.
    Event,
    /// Not at all (`KEVENT_FLAG_IMMEDIATE`).
    Never,
}

/// Every call on a queue (macOS): makes `changes` in order, then fills `events`, emptied first, with at most
/// `room` records, the changes' errors and receipts ahead of what is ready, waiting for the first as `wait`
/// says. An error of a change with no room left for its record is the call's.
#[cfg(target_os = "macos")]
fn kevent64(
    kq: &OwnedFd,
    changes: &[libc::kevent64_s],
    events: &mut Vec<libc::kevent64_s>,
    room: usize,
    wait: Wait,
) -> Result<(), Errno> {
    use std::os::fd::AsRawFd;
    events.clear();
    let room = room.min(events.capacity());
    let flags = match wait {
        Wait::Event => libc::KEVENT_FLAG_NONE,
        Wait::Never => libc::KEVENT_FLAG_IMMEDIATE,
    };
    let (Ok(nchanges), Ok(nevents)) = (
        libc::c_int::try_from(changes.len()),
        libc::c_int::try_from(room),
    ) else {
        return Err(Errno::INVAL);
    };
    // SAFETY: `changes` is `nchanges` valid records the kernel reads; `events` has room for `nevents`
    // records (at most its capacity), which the kernel fills at most; a null timeout is none.
    let filled = unsafe {
        libc::kevent64(
            kq.as_raw_fd(),
            changes.as_ptr(),
            nchanges,
            events.as_mut_ptr(),
            nevents,
            flags,
            std::ptr::null(),
        )
    };
    let Ok(filled) = usize::try_from(filled) else {
        let code = std::io::Error::last_os_error().raw_os_error();
        return Err(Errno::from_raw_os_error(code.unwrap_or(0)));
    };
    if filled > room {
        return Err(Errno::INVAL);
    }
    // SAFETY: the kernel wrote `filled` records, at most the buffer's capacity (checked), into its first
    // places.
    unsafe { events.set_len(filled) };
    Ok(())
}

impl std::fmt::Debug for KqueueDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("KqueueDriver");
        debug.field("events_capacity", &self.events.capacity());
        #[cfg(target_os = "macos")]
        debug.field("syscalls", &self.syscalls);
        debug.finish()
    }
}

/// What the kick event is asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KickChange {
    /// To be on the queue, each kick told once (`EV_CLEAR`).
    Register,
    /// To fire.
    Trigger,
}

/// Makes `asked` of the queue's kick event.
#[cfg(target_os = "macos")]
fn change_kick(kq: &OwnedFd, asked: KickChange) -> Result<(), Errno> {
    let (flags, fflags) = match asked {
        KickChange::Register => (libc::EV_ADD | libc::EV_CLEAR, 0),
        KickChange::Trigger => (0, libc::NOTE_TRIGGER),
    };
    let kick = libc::kevent64_s {
        fflags,
        ..change(KICK_IDENT, libc::EVFILT_USER, flags, 0)
    };
    kevent64(kq, &[kick], &mut Vec::new(), 0, Wait::Never)
}

/// Makes `asked` of the queue's kick event.
#[cfg(not(target_os = "macos"))]
fn change_kick(kq: &OwnedFd, asked: KickChange) -> Result<(), Errno> {
    let (flags, event_flags) = match asked {
        KickChange::Register => (UserFlags::empty(), EventFlags::ADD | EventFlags::CLEAR),
        KickChange::Trigger => (UserFlags::TRIGGER, EventFlags::empty()),
    };
    let kick = Event::new(
        EventFilter::User {
            ident: KICK_IDENT,
            flags,
            user_flags: UserDefinedFlags::new(0),
        },
        event_flags,
        std::ptr::null_mut(),
    );
    let mut none: Vec<Event> = Vec::new();
    // SAFETY: the change list is one valid event; the empty output vector receives nothing.
    unsafe { kevent(kq, &[kick], &mut none, None) }.map(|_| ())
}

/// Creates the queue and registers the kick event; the descriptor is owned by the registry slot
/// that the shard registers into (closed at unregistration, never leaked).
pub fn prepare() -> Result<OwnedFd, RtError> {
    let kq = kqueue().map_err(|e| refused("kqueue", e))?;
    change_kick(&kq, KickChange::Register).map_err(|e| refused("kevent(EV_ADD EVFILT_USER)", e))?;
    Ok(kq)
}

/// Triggers the kick event on `kq`; safe from any thread. A closed slot (the shard unregistered)
/// makes it a no-op, and a closed queue's error is ignored.
pub fn trigger(kq: &KickFd) {
    let _ = kq.with(|kq| change_kick(kq, KickChange::Trigger));
}

impl KqueueDriver {
    /// Builds the driver over the slot's prepared queue, on the shard's thread.
    pub fn from_prepared(kq: KickFd) -> KqueueDriver {
        KqueueDriver {
            kq,
            epoch: crate::machine::clock::shard_clock_ns(),
            events: Vec::with_capacity(EVENTS_PER_WAIT),
            nops: Vec::new(),
            #[cfg(target_os = "macos")]
            timer: Timer::default(),
            #[cfg(target_os = "macos")]
            edges: EdgeTable::new(),
            #[cfg(target_os = "macos")]
            fifos: Vec::new(),
            #[cfg(target_os = "macos")]
            handle_bound: EVENTS_PER_WAIT,
            #[cfg(target_os = "macos")]
            reads: Vec::new(),
            #[cfg(target_os = "macos")]
            writes: Vec::new(),
            #[cfg(target_os = "macos")]
            changes: Vec::with_capacity(EVENTS_PER_WAIT),
            #[cfg(target_os = "macos")]
            held: Vec::new(),
            #[cfg(target_os = "macos")]
            syscalls: Syscalls::default(),
        }
    }

    /// The readiness changes a wait's call may carry: one less than the records its buffer holds, the
    /// timer's change the last, so the kernel has room to report every change's error. XNU's
    /// `kevent_register` loop stops at the first error it has no room to report, leaving the rest unmade
    /// (kevent(2): "If an error occurs while processing an element of the changelist and there is
    /// enough room in the eventlist, then the event will be placed in the eventlist with EV_ERROR set").
    #[cfg(target_os = "macos")]
    fn change_room(&self) -> usize {
        self.events
            .capacity()
            .min(self.changes.capacity())
            .saturating_sub(1)
    }

    /// Where an arm of `raw` in `want` (not empty) goes, checked so the arm can no longer fail: a named FIFO
    /// (`fstat`, unless `tag` says a socket) with a record free for it, or the queue with room for a change
    /// in each direction beside the other descriptors' changes, which are made early when it has none
    /// (`raw`'s own the arm takes back, so they are never made). Nothing waited on `raw` changes, so a
    /// refused arm leaves the waits before it as they were.
    #[cfg(target_os = "macos")]
    fn path(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<Path, RtError> {
        if !crate::interests::is_socket_tag(tag) && self.is_fifo(raw)? {
            let recorded = self.fifos.binary_search_by_key(&raw, |f| f.raw).is_ok();
            if !recorded {
                if self.fifos.len() >= self.handle_bound {
                    return Err(RtError::Capacity {
                        what: "FIFO readiness handles",
                        bound: self.handle_bound,
                    });
                }
                self.fifos.try_reserve(1).map_err(|_| {
                    RtError::Mem(crate::mem::MemError::RegionRefused {
                        len: std::mem::size_of::<Fifo>(),
                        code: None,
                    })
                })?;
            }
            return Ok(Path::Fifo);
        }
        let ident = u64::try_from(raw).map_err(|_| refused("kevent(EV_ADD)", Errno::BADF))?;
        let needed = [Readiness::READ, Readiness::WRITE]
            .into_iter()
            .filter(|direction| want.contains(*direction))
            .count();
        let room = self.change_room();
        if needed > room {
            return Err(RtError::Capacity {
                what: "kevent changes",
                bound: room,
            });
        }
        let same = self
            .changes
            .iter()
            .filter(|change| change.ident == ident && is_one_shot(change))
            .count();
        let other = self.changes.len().saturating_sub(same);
        if other.saturating_add(needed) > room {
            self.flush_others(ident, same)?;
        }
        Ok(Path::Queue { ident })
    }

    /// Makes early the queued changes but `ident`'s `same` one-shot ones, which the arm of `ident` takes
    /// back: they leave the queue unmade, and come back to it when the call fails.
    #[cfg(target_os = "macos")]
    fn flush_others(&mut self, ident: u64, same: usize) -> Result<(), RtError> {
        // An arm queues one change a direction and takes back those before it (`disarm`).
        let mut saved = [None; 2];
        if same > saved.len() {
            return Err(RtError::Capacity {
                what: "kevent changes a descriptor",
                bound: saved.len(),
            });
        }
        let mut slots = saved.iter_mut();
        self.changes.retain(|change| {
            if change.ident != ident || !is_one_shot(change) {
                return true;
            }
            if let Some(slot) = slots.next() {
                *slot = Some(*change);
            }
            false
        });
        let made = self.flush_changes();
        if made.is_err() {
            self.changes.extend(saved.into_iter().flatten());
        }
        made
    }

    /// Queues `ident`'s one-shot registration in each direction `want` names for the next wait's call, in
    /// the room [`KqueueDriver::path`] made.
    #[cfg(target_os = "macos")]
    fn queue_changes(&mut self, ident: u64, want: Readiness, tag: u64) {
        for (direction, filter) in [
            (Readiness::READ, libc::EVFILT_READ),
            (Readiness::WRITE, libc::EVFILT_WRITE),
        ] {
            if want.contains(direction) {
                self.changes
                    .push(change(ident, filter, libc::EV_ADD | libc::EV_ONESHOT, tag));
            }
        }
    }

    /// Queues `flags` on `ident`'s read filter, registered under `data`, for the next wait's call; the
    /// changes queued before it are made early when the call has no room for one more.
    #[cfg(target_os = "macos")]
    fn queue_read_filter(&mut self, ident: u64, flags: u16, data: u64) -> Result<(), RtError> {
        let room = self.change_room();
        if room == 0 {
            return Err(RtError::Capacity {
                what: "kevent changes",
                bound: room,
            });
        }
        if self.changes.len() >= room {
            self.flush_changes()?;
        }
        self.changes
            .push(change(ident, libc::EVFILT_READ, flags, data));
        Ok(())
    }

    /// Waits for the next read edge of the socket `tag` names: on the registration its first wait made, or
    /// on one queued now for a socket the table does not know, or whose number an earlier socket held.
    #[cfg(target_os = "macos")]
    fn arm_read_edge(&mut self, raw: i32, tag: u64) -> Result<(), RtError> {
        let ident = u64::try_from(raw).map_err(|_| refused("kevent(EV_ADD)", Errno::BADF))?;
        let data = match self.edges.arm(raw, Readiness::READ, tag)? {
            ArmAction::None => return Ok(()),
            ArmAction::Add { data } | ArmAction::Replace { data } => data,
        };
        self.forget_queued_registration(ident);
        self.queue_read_filter(ident, libc::EV_ADD | libc::EV_CLEAR, data)
            .inspect_err(|_| self.edges.rollback_add(raw, data))
    }

    /// Takes back a registration of `ident` queued and not yet made; whether there was one.
    #[cfg(target_os = "macos")]
    fn forget_queued_registration(&mut self, ident: u64) -> bool {
        let queued = self.changes.len();
        self.changes
            .retain(|change| change.ident != ident || change.flags & libc::EV_CLEAR == 0);
        self.changes.len() != queued
    }

    /// Takes back what earlier one-shot arms left under `raw`: its FIFO record, the changes queued for it
    /// and the refusal held for it.
    #[cfg(target_os = "macos")]
    fn take_back(&mut self, raw: i32) {
        if let Ok(index) = self.fifos.binary_search_by_key(&raw, |f| f.raw) {
            self.fifos.remove(index);
        }
        if let Ok(ident) = u64::try_from(raw) {
            self.changes
                .retain(|change| change.ident != ident || !is_one_shot(change));
        }
        self.held.retain(|held| held.raw != raw);
    }

    /// Arms `raw` one-shot in the directions `want` names (not none), under `tag`.
    #[cfg(target_os = "macos")]
    fn arm_one_shot(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<(), RtError> {
        let path = self.path(raw, want, tag)?;
        // This arm names every direction waited on `raw`, and the next wait reports its registration's
        // outcome: what an earlier arm left under the number (a FIFO record, queued changes, a held
        // refusal) is stale, so a descriptor closed and its number reused takes none of it.
        self.take_back(raw);
        match path {
            Path::Fifo => {
                let index = self.fifos.partition_point(|fifo| fifo.raw < raw);
                self.fifos.insert(
                    index,
                    Fifo {
                        raw,
                        want,
                        tag,
                        fired: Readiness::NONE,
                    },
                );
            }
            // One filter per direction, each its own registration (ident and filter), so arming one never
            // touches the other; a filter armed earlier and no longer wanted fires once, to no waiter.
            Path::Queue { ident } => self.queue_changes(ident, want, tag),
        }
        Ok(())
    }

    /// Makes the queued changes now, each asking for its receipt (`EV_RECEIPT`) into a buffer with room for
    /// no more, so the call drains nothing the next wait is owed, neither a kick nor any readiness
    /// (kevent(2): `EV_RECEIPT` "is useful for making bulk changes to a kqueue without draining any pending
    /// events"). A change the OS refused is held, its descriptor's refusal, for the next wait. A call that
    /// fails leaves every change queued: each is safe to make twice, in the order queued.
    #[cfg(target_os = "macos")]
    fn flush_changes(&mut self) -> Result<(), RtError> {
        let made = self.changes.len();
        if made > self.events.capacity() {
            return Err(RtError::Capacity {
                what: "kevent receipts",
                bound: self.events.capacity(),
            });
        }
        for change in &mut self.changes {
            change.flags |= libc::EV_RECEIPT;
        }
        let queue = self.kq;
        let outcome =
            queue.with(|kq| kevent64(kq, &self.changes, &mut self.events, made, Wait::Never));
        for change in &mut self.changes {
            change.flags &= !libc::EV_RECEIPT;
        }
        let outcome = outcome.ok_or(RtError::DriverLost)?;
        self.syscalls.kevent = self.syscalls.kevent.saturating_add(1);
        outcome.map_err(|errno| match errno {
            Errno::BADF => RtError::DriverLost,
            other => refused("kevent(EV_RECEIPT)", other),
        })?;
        self.changes.clear();
        let mut kept = Ok(());
        for receipt in &self.events {
            if receipt.flags & libc::EV_ERROR == 0 || receipt.data == 0 {
                continue;
            }
            let code = i32::try_from(receipt.data)
                .ok()
                .filter(|code| *code > 0)
                .unwrap_or(libc::EINVAL);
            // Each change names a descriptor taken from an `i32` (`path`).
            let held = i32::try_from(receipt.ident)
                .map_err(|_| refused("kevent(EV_RECEIPT)", Errno::INVAL))
                .and_then(|raw| match refused_change(&mut self.edges, receipt, code) {
                    Some(refusal) => hold(&mut self.held, self.handle_bound, raw, refusal),
                    None => Ok(()),
                });
            if let Err(error) = held {
                kept = Err(error);
            }
        }
        kept
    }

    /// Waits for events into `out`, for at most `timeout_ns` (none: until one); its completions past
    /// `from` are this wait's, each handle's once (`report`).
    #[cfg(not(target_os = "macos"))]
    fn collect(
        &mut self,
        timeout_ns: Option<u64>,
        out: &mut Vec<Completion>,
        from: usize,
    ) -> Result<(), RtError> {
        let timeout = timeout_ns.map(Duration::from_nanos);
        self.events.clear();
        let outcome = self
            .kq
            .with(|kq| {
                // SAFETY: no changes; the output buffer is the vector's spare capacity.
                unsafe {
                    kevent(
                        kq,
                        &[],
                        rustix::buffer::spare_capacity(&mut self.events),
                        timeout,
                    )
                }
            })
            .ok_or(RtError::DriverLost)?;
        if let Err(e) = outcome {
            return match e {
                Errno::INTR => Ok(()),
                Errno::BADF => Err(RtError::DriverLost),
                other => Err(refused("kevent", other)),
            };
        }
        // Kick events carry nothing; other filters become completions keyed by udata.
        for ev in &self.events {
            let fired = match ev.filter() {
                EventFilter::User { .. } => continue,
                EventFilter::Write(_) => Readiness::WRITE,
                _ => Readiness::READ,
            };
            report(
                out,
                from,
                Completion {
                    user_data: u64::try_from(ev.udata().addr()).unwrap_or(0),
                    result: fired.bits(),
                },
            );
        }
        Ok(())
    }

    /// Waits for events into `out`, for at most `timeout_ns` (none: until one), the timeout a
    /// one-shot timer in the same call: a timed wait arms it (replacing one an earlier wait left, or
    /// keeping it where it fires at this wait's deadline) and waits untimed, a zero timeout needs none,
    /// and an untimed wait removes the one an earlier wait left, which would end it.
    #[cfg(target_os = "macos")]
    fn collect_kqueue(
        &mut self,
        timeout_ns: Option<u64>,
        dont_wait: bool,
        out: &mut Vec<Completion>,
        from: usize,
    ) -> Result<bool, RtError> {
        let due_ns = match timeout_ns {
            None | Some(0) => None,
            Some(ns) => Some(self.now_ns().saturating_add(ns)),
        };
        let timer = match (timeout_ns, due_ns) {
            (Some(ns), Some(due)) if !self.timer.ends_at(due) => {
                Some(timer_change(libc::EV_ADD | libc::EV_ONESHOT, ns))
            }
            (None, _) if self.timer.armed => Some(timer_change(libc::EV_DELETE, 0)),
            _ => None,
        };
        // Room for it: the readiness changes stop one short of the buffer (`change_room`).
        self.changes.extend(timer);
        let wait = if dont_wait || timeout_ns == Some(0) {
            Wait::Never
        } else {
            Wait::Event
        };
        let room = self.events.capacity();
        let queue = self.kq;
        let outcome = queue
            .with(|kq| kevent64(kq, &self.changes, &mut self.events, room, wait))
            .ok_or(RtError::DriverLost)?;
        self.syscalls.kevent = self.syscalls.kevent.saturating_add(1);
        if let Err(errno) = outcome
            && errno != Errno::INTR
        {
            // The call failed outright, so which changes it made is unknown: each readiness change is
            // safe to make twice and stays for the next wait; the timer's goes, and the timer is as it
            // was.
            if timer.is_some() {
                self.changes.pop();
            }
            return Err(match errno {
                Errno::BADF => RtError::DriverLost,
                other => refused("kevent", other),
            });
        }
        // A change is applied before the call waits, so an interrupted wait applied it too.
        self.changes.clear();
        if timer.is_some() {
            self.timer.armed = due_ns.is_some();
            self.timer.due_ns = due_ns.unwrap_or(0);
        }
        if outcome.is_err() {
            return Ok(true);
        }
        for ev in &self.events {
            if ev.filter == libc::EVFILT_TIMER && ev.ident == TIMER_IDENT {
                // The timeout passed (or, `EV_ERROR`, a timer already fired was not there to
                // remove): the shard's clock tells which timers are due.
                self.timer.armed = false;
                continue;
            }
            let readiness = matches!(ev.filter, libc::EVFILT_READ | libc::EVFILT_WRITE);
            if ev.flags & libc::EV_ERROR != 0 {
                let code = i32::try_from(ev.data)
                    .ok()
                    .filter(|code| *code > 0)
                    .unwrap_or(libc::EINVAL);
                if !readiness {
                    // The timer and the readiness registrations are the only changes made here.
                    return Err(refused("kevent change", Errno::from_raw_os_error(code)));
                }
                // A readiness registration the OS refused, which refuses the handle's waits in the
                // directions it names (`Driver::arm`).
                if let Some(refusal) = refused_change(&mut self.edges, ev, code) {
                    report(out, from, refusal);
                }
                continue;
            }
            // Kick events carry nothing; other filters become completions keyed by udata.
            let fired = match ev.filter {
                libc::EVFILT_USER => continue,
                libc::EVFILT_WRITE => Readiness::WRITE,
                _ => Readiness::READ,
            };
            let done = if ev.flags & libc::EV_CLEAR != 0 {
                // The end of the stream is told once, in the edge it came with, its last bytes' too.
                let ended = if ev.flags & libc::EV_EOF != 0 {
                    fired
                } else {
                    Readiness::NONE
                };
                self.edges.on_kernel_event(ev.udata, fired, ended)
            } else {
                Some(Completion {
                    user_data: ev.udata,
                    result: fired.bits(),
                })
            };
            if let Some(done) = done {
                report(out, from, done);
            }
        }
        Ok(!self.events.is_empty())
    }

    /// Waits into `out`, whose completions past `from` are this wait's: each handle's once (`report`).
    #[cfg(target_os = "macos")]
    fn collect(
        &mut self,
        timeout_ns: Option<u64>,
        out: &mut Vec<Completion>,
        from: usize,
    ) -> Result<(), RtError> {
        let hybrid = !self.fifos.is_empty();
        // Arm the existing critical timer before the combined wait. An already queued kick,
        // timer or completion must return this wait without parking again.
        let awake = self.collect_kqueue(timeout_ns, hybrid, out, from)?;
        if hybrid {
            self.select_fifos(
                timeout_ns == Some(0) || awake || out.len() > from,
                out,
                from,
            )?;
            self.collect_kqueue(Some(0), true, out, from)?;
        }
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn select_fifos(
        &mut self,
        dont_wait: bool,
        out: &mut Vec<Completion>,
        from: usize,
    ) -> Result<(), RtError> {
        use std::os::fd::AsRawFd as _;
        let queue = self.kq;
        let result = queue
            .with(|queue| {
                let nfds = self.fifo_sets(queue.as_raw_fd())?;
                let zero = rustix::event::Timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                };
                // SAFETY: readiness waiters retain their descriptors until withdrawal. KickFd
                // pins the queue through this syscall; both sets cover every fd up to nfds.
                // Rustix uses select$DARWIN_EXTSN$NOCANCEL, without the fixed FD_SETSIZE limit.
                match unsafe {
                    rustix::event::select(
                        nfds,
                        Some(&mut self.reads),
                        Some(&mut self.writes),
                        None,
                        dont_wait.then_some(&zero),
                    )
                } {
                    Ok(_) => Ok(true),
                    Err(Errno::INTR) => Ok(false),
                    Err(error) => Err(refused("select(FIFO)", error)),
                }
            })
            .ok_or(RtError::DriverLost)?;
        if !result? {
            return Ok(());
        }
        mark_fifos(&self.reads, Readiness::READ, &mut self.fifos);
        mark_fifos(&self.writes, Readiness::WRITE, &mut self.fifos);
        self.fifos.retain(|fifo| {
            if fifo.fired.is_empty() {
                return true;
            }
            report(
                out,
                from,
                Completion {
                    user_data: fifo.tag,
                    result: fifo.fired.bits(),
                },
            );
            false
        });
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn fifo_sets(&mut self, raw_queue: i32) -> Result<i32, RtError> {
        let highest = self.fifos.iter().map(|f| f.raw).max().unwrap_or(0);
        let nfds = highest
            .max(raw_queue)
            .checked_add(1)
            .ok_or(RtError::Capacity {
                what: "FIFO descriptor range",
                bound: usize::try_from(i32::MAX).unwrap_or(usize::MAX),
            })?;
        let elements = fd_set_num_elements(self.fifos.len().saturating_add(1), nfds);
        reset_set(&mut self.reads, elements)?;
        reset_set(&mut self.writes, elements)?;
        fd_set_insert(&mut self.reads, raw_queue);
        for fifo in &self.fifos {
            if fifo.want.contains(Readiness::READ) {
                fd_set_insert(&mut self.reads, fifo.raw);
            }
            if fifo.want.contains(Readiness::WRITE) {
                fd_set_insert(&mut self.writes, fifo.raw);
            }
        }
        Ok(nfds)
    }

    /// Whether `raw` is a named FIFO (`fstat`), which waits on the select path.
    #[cfg(target_os = "macos")]
    fn is_fifo(&mut self, raw: i32) -> Result<bool, RtError> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        self.syscalls.fstat = self.syscalls.fstat.saturating_add(1);
        // SAFETY: the output pointer is valid and sized for stat. fstat accepts invalid raw
        // descriptors as ordinary EBADF errors; do not construct an I/O-safe borrow first.
        if unsafe { libc::fstat(raw, stat.as_mut_ptr()) } < 0 {
            return Err(refused(
                "fstat(readiness)",
                Errno::from_raw_os_error(
                    std::io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EBADF),
                ),
            ));
        }
        // SAFETY: a successful fstat initialized every field of the output structure.
        let stat = unsafe { stat.assume_init() };
        Ok(rustix::fs::FileType::from_raw_mode(stat.st_mode) == rustix::fs::FileType::Fifo)
    }
}

/// Adds `completion` to `out`, merged into the completion for its handle already past `from`, if any: a
/// wait reports each handle once, its directions together (`HandleNews`), so the loop never arms again a
/// direction that fires later in the same batch.
fn report(out: &mut Vec<Completion>, from: usize, completion: Completion) {
    if let Some(first) = merge(out.get_mut(from..).unwrap_or_default(), completion) {
        out.push(first);
    }
}

/// Merges `completion` into the completion `reported` holds for its handle: `None` when it did, else the
/// completion back, the first for its handle (or not a handle's).
fn merge(reported: &mut [Completion], completion: Completion) -> Option<Completion> {
    let Some(raw) = crate::interests::handle_of(completion.user_data) else {
        return Some(completion);
    };
    let Some(same) = reported
        .iter_mut()
        .find(|done| crate::interests::handle_of(done.user_data) == Some(raw))
    else {
        return Some(completion);
    };
    same.result = HandleNews::of(same.result)
        .merge(HandleNews::of(completion.result))
        .result();
    None
}

/// Holds `raw`'s refusal for the next wait, merged into the one held for that descriptor. `Capacity` past
/// `bound` descriptors: each refusal held is for a handle the loop waits on, which its table bounds
/// (`reserve_handles`), so only a caller arming past that bound meets it, and its arm is refused.
#[cfg(target_os = "macos")]
fn hold(
    held: &mut Vec<Held>,
    bound: usize,
    raw: i32,
    completion: Completion,
) -> Result<(), RtError> {
    if let Some(same) = held.iter_mut().find(|same| same.raw == raw) {
        same.completion.result = HandleNews::of(same.completion.result)
            .merge(HandleNews::of(completion.result))
            .result();
        return Ok(());
    }
    if held.len() >= bound {
        return Err(RtError::Capacity {
            what: "held readiness refusals",
            bound,
        });
    }
    held.try_reserve(1).map_err(|_| {
        RtError::Mem(crate::mem::MemError::RegionRefused {
            len: std::mem::size_of::<Held>(),
            code: None,
        })
    })?;
    held.push(Held { raw, completion });
    Ok(())
}

/// What the `EV_ERROR` record of a readiness change tells the waits on its descriptor, `code` the OS's:
/// nothing for a deletion (a socket closed before its deletion was made took its registration with it) or
/// for a registration whose socket is gone, else the refusal, under the tag the waits are known by.
#[cfg(target_os = "macos")]
fn refused_change(edges: &mut EdgeTable, ev: &libc::kevent64_s, code: i32) -> Option<Completion> {
    if ev.flags & libc::EV_DELETE != 0 {
        return None;
    }
    let tag = if ev.flags & libc::EV_CLEAR != 0 {
        edges.refuse(i32::try_from(ev.ident).ok()?, ev.udata)?
    } else {
        ev.udata
    };
    Some(refusal(ev, tag, code))
}

/// The refusal an `EV_ERROR` record of a readiness registration reports under `tag`, `code` the OS's: a
/// descriptor it does not hold open (`EBADF`) refuses both directions, any other code only the filter's (a
/// kqueue's own descriptor takes a read filter alone, so its write filter is refused while its read filter
/// stands).
#[cfg(target_os = "macos")]
fn refusal(ev: &libc::kevent64_s, tag: u64, code: i32) -> Completion {
    let directions = if code == libc::EBADF {
        Readiness::READ.union(Readiness::WRITE)
    } else if ev.filter == libc::EVFILT_WRITE {
        Readiness::WRITE
    } else {
        Readiness::READ
    };
    Completion {
        user_data: tag,
        result: HandleNews {
            fired: Readiness::NONE,
            refused: Some(crate::interests::Refusal { directions, code }),
        }
        .result(),
    }
}

#[cfg(target_os = "macos")]
fn reset_set(set: &mut Vec<FdSetElement>, elements: usize) -> Result<(), RtError> {
    if elements > set.len() {
        set.try_reserve(elements.saturating_sub(set.len()))
            .map_err(|_| RtError::Capacity {
                what: "FIFO descriptor set",
                bound: elements,
            })?;
        set.resize(elements, FdSetElement::default());
    }
    set.fill(FdSetElement::default());
    Ok(())
}

#[cfg(target_os = "macos")]
fn mark_fifos(set: &[FdSetElement], direction: Readiness, fifos: &mut [Fifo]) {
    for raw in FdSetIter::new(set) {
        if let Ok(index) = fifos.binary_search_by_key(&raw, |f| f.raw)
            && let Some(fifo) = fifos.get_mut(index)
        {
            fifo.fired = fifo.fired.union(direction);
        }
    }
}

impl Driver for KqueueDriver {
    fn kind(&self) -> DriverKind {
        DriverKind::Kqueue
    }

    fn kick_handle(&self) -> Kick {
        Kick::Kqueue(self.kq)
    }

    fn now_ns(&self) -> u64 {
        nanos_since(self.epoch)
    }

    fn clock(&self) -> crate::driver::Clock {
        crate::driver::Clock::Since(self.epoch)
    }

    fn wait(&mut self, timeout_ns: Option<u64>, out: &mut Vec<Completion>) -> Result<(), RtError> {
        let mut timeout_ns = timeout_ns;
        let from = out.len();
        if !self.nops.is_empty() {
            out.extend(self.nops.drain(..).map(|user_data| Completion {
                user_data,
                result: 0,
            }));
            timeout_ns = Some(0);
        }
        #[cfg(target_os = "macos")]
        if !self.held.is_empty() {
            out.extend(self.held.drain(..).map(|held| held.completion));
            timeout_ns = Some(0);
        }
        #[cfg(target_os = "macos")]
        if self.edges.drain_pending(out) {
            timeout_ns = Some(0);
        }
        self.collect(timeout_ns, out, from)
    }

    fn submit_nop(&mut self, user_data: u64) -> Result<(), RtError> {
        self.nops.push(user_data);
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn arm(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<(), RtError> {
        if want.is_empty() {
            self.disarm(raw);
            return Ok(());
        }
        if !names_one_socket(raw, tag) {
            return self.arm_one_shot(raw, want, tag);
        }
        let writes = want.difference(Readiness::READ);
        if writes.is_empty() {
            self.take_back(raw);
        } else {
            self.arm_one_shot(raw, writes, tag)?;
        }
        if want.contains(Readiness::READ) {
            self.arm_read_edge(raw, tag)
        } else {
            self.edges.disarm(raw);
            Ok(())
        }
    }

    #[cfg(not(target_os = "macos"))]
    fn arm(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<(), RtError> {
        // One filter per direction, each its own registration (ident and filter), so arming one never
        // touches the other; a filter armed earlier and no longer wanted fires once, to no waiter.
        let udata = core::ptr::without_provenance_mut(usize::try_from(tag).unwrap_or(usize::MAX));
        let read = want.contains(Readiness::READ).then(|| {
            Event::new(
                EventFilter::Read(raw),
                EventFlags::ADD | EventFlags::ONESHOT,
                udata,
            )
        });
        let write = want.contains(Readiness::WRITE).then(|| {
            Event::new(
                EventFilter::Write(raw),
                EventFlags::ADD | EventFlags::ONESHOT,
                udata,
            )
        });
        let mut none: Vec<Event> = Vec::new();
        for change in [read, write].into_iter().flatten() {
            self.kq
                .with(|kq| {
                    // SAFETY: one valid change record on the open queue; the output buffer receives nothing.
                    unsafe { kevent(kq, &[change], &mut none, None) }
                })
                .ok_or(RtError::DriverLost)?
                .map_err(|e| refused("kevent(EV_ADD)", e))?;
        }
        Ok(())
    }

    /// No wait is left on `raw`: its FIFO record, the changes queued for it and the refusal held for it go,
    /// and a socket's registration stays for its next wait.
    #[cfg(target_os = "macos")]
    fn disarm(&mut self, raw: i32) {
        self.take_back(raw);
        self.edges.disarm(raw);
    }

    #[cfg(target_os = "macos")]
    fn clear_readiness(&mut self, raw: i32, direction: Readiness, tag: u64) {
        self.edges.clear_readiness(raw, direction, tag);
    }

    /// The socket closed, or moved to another shard, where its data would go on waking this one: a
    /// registration not yet made is taken back, one made is deleted in the next wait's call. A deletion
    /// the queue refuses leaves a registration whose events name no entry.
    #[cfg(target_os = "macos")]
    fn deregister(&mut self, raw: i32, tag: u64) {
        if !self.edges.deregister(raw, tag) {
            return;
        }
        if let Ok(ident) = u64::try_from(raw)
            && !self.forget_queued_registration(ident)
        {
            let _ = self.queue_read_filter(ident, libc::EV_DELETE, 0);
        }
    }

    /// The shard's timer tick, which bounds how late a timed wait may end: the timer itself takes none of
    /// it (module doc), and one already armed within it of a wait's deadline is not armed again.
    #[cfg(target_os = "macos")]
    fn set_timer_slack_ns(&mut self, slack_ns: u64) -> Result<(), RtError> {
        self.timer.slack_ns = slack_ns;
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn reserve_handles(&mut self, handles: usize) -> Result<(), RtError> {
        self.handle_bound = handles;
        self.edges.reserve_handles(handles);
        Ok(())
    }

    fn has_pending(&self) -> bool {
        #[cfg(target_os = "macos")]
        if !self.held.is_empty() || self.edges.has_pending() {
            return true;
        }
        !self.nops.is_empty()
    }
}

#[cfg(all(test, target_os = "macos"))]
#[cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::panic,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::indexing_slicing
    )
)]
mod tests {
    use super::*;

    /// Empty named-FIFO EOF is not a kqueue event on Darwin. The same driver still wakes
    /// for its kick/timer, withdraws stale waits, and reports data/EOF once per live owner.
    #[test]
    fn a_named_fifo_reports_eof_without_losing_kqueue_wakeups()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd as _;
        use std::os::unix::{ffi::OsStrExt as _, fs::OpenOptionsExt as _};
        let parent = std::env::var_os("HOME")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(".cache");
        std::fs::create_dir_all(&parent)?;
        let dir = parent.join(format!("hyper-rt-fifo-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        struct Remove(std::path::PathBuf);
        impl Drop for Remove {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _remove = Remove(dir.clone());
        let path = std::ffi::CString::new(dir.join("output").as_os_str().as_bytes())?;
        // SAFETY: private NUL-terminated fixture path, no existing FIFO is replaced.
        if unsafe { libc::mkfifo(path.as_ptr(), 0o600) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let mut reader = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(dir.join("output"))?;
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(dir.join("output"))?;
        let mut byte = [0u8; 1];
        assert_eq!(
            reader.read(&mut byte).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        let kq = prepare()?;
        let registration =
            crate::registry::register(2, 1, crate::runtime::register_kick(Some(kq)))?;
        let kick = crate::registry::with_entry(registration.shard(), |entry| entry.kick)
            .ok_or("missing fixture kick")?;
        let Kick::Kqueue(fd) = kick else {
            return Err("wrong fixture driver".into());
        };
        let mut driver = KqueueDriver::from_prepared(fd);
        driver.reserve_handles(2)?;
        assert!(
            driver.arm(-1, Readiness::READ, 9).is_err(),
            "invalid descriptors remain typed refusals"
        );
        let raw = reader.as_raw_fd();
        driver.arm(raw, Readiness::READ, 10)?;
        let mut out = Vec::new();
        kick.kick();
        driver.wait(Some(1_000_000_000), &mut out)?;
        assert!(
            out.is_empty() && driver.timer.armed,
            "the kick ends the hybrid wait without inventing FIFO data"
        );
        driver.wait(Some(WAIT_NS), &mut out)?;
        assert!(
            out.is_empty() && !driver.timer.armed,
            "the existing critical timer still ends the combined wait"
        );
        driver.disarm(raw);
        driver.arm(raw, Readiness::READ, 11)?;
        writer.write_all(b"x")?;
        driver.wait(Some(1_000_000_000), &mut out)?;
        assert_eq!(out.len(), 1);
        assert!(
            out.iter()
                .all(|event| event.user_data == 11 && event.result == Readiness::READ.bits())
        );
        assert_eq!(reader.read(&mut byte)?, 1);
        assert_eq!(byte, *b"x");
        out.clear();
        driver.arm(raw, Readiness::READ, 12)?;
        drop(writer);
        driver.wait(Some(1_000_000_000), &mut out)?;
        assert_eq!(
            out.len(),
            1,
            "writer close is real EOF even when kqueue has no event"
        );
        assert!(
            out.iter()
                .all(|event| event.user_data == 12 && event.result == Readiness::READ.bits())
        );
        assert_eq!(reader.read(&mut byte)?, 0);
        out.clear();
        driver.wait(Some(0), &mut out)?;
        assert!(
            out.is_empty(),
            "one-shot FIFO readiness cannot outlive its wait"
        );
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// A driver over a fresh queue, its registration held for the driver's life, and its kick.
    fn fixture()
    -> Result<(KqueueDriver, crate::registry::Registration, Kick), Box<dyn std::error::Error>> {
        let kq = prepare()?;
        let registration =
            crate::registry::register(2, 1, crate::runtime::register_kick(Some(kq)))?;
        let kick = crate::registry::with_entry(registration.shard(), |entry| entry.kick)
            .ok_or("missing fixture kick")?;
        let Kick::Kqueue(fd) = kick else {
            return Err("wrong fixture driver".into());
        };
        Ok((KqueueDriver::from_prepared(fd), registration, kick))
    }

    /// The context switches this process has made, which macOS counts a process and not a thread
    /// (`getrusage`): a thread that sleeps makes one.
    fn switches() -> i64 {
        // SAFETY: zeroed rusage is a valid out-parameter, which getrusage fills for this process.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: as above.
        assert_eq!(
            unsafe { libc::getrusage(libc::RUSAGE_SELF, &raw mut usage) },
            0
        );
        usage.ru_nvcsw + usage.ru_nivcsw
    }

    /// Do: in a process of its own, where no other thread runs, ask a driver with a socket registered what is
    /// ready, without waiting, while nothing is. Expect: fewer context switches than asks: a zero timeout given
    /// to `kevent` slept at every one, 13 to 19 µs of a busy shard's time each.
    #[test]
    fn asking_what_is_ready_never_sleeps() -> Result<(), Box<dyn std::error::Error>> {
        use std::os::fd::AsRawFd as _;
        /// Format: the variable that tells the child it is the run alone.
        const ALONE: &str = "HYPER_RT_KQUEUE_ALONE";
        /// Shape: asks, so that a switch each stands far past the few any process makes in their time.
        const ASKS: i64 = 1_000;
        if std::env::var_os(ALONE).is_none() {
            let name = "kqueue::tests::asking_what_is_ready_never_sleeps";
            let run = std::process::Command::new(std::env::current_exe()?)
                .args(["--exact", name, "--test-threads=1", "--nocapture"])
                .env(ALONE, "1")
                .output()?;
            let told = String::from_utf8_lossy(&run.stdout);
            assert!(
                run.status.success() && told.contains("1 passed"),
                "{told}{}",
                String::from_utf8_lossy(&run.stderr)
            );
            return Ok(());
        }
        let (ours, _peer) = std::os::unix::net::UnixStream::pair()?;
        let (mut driver, registration, _kick) = fixture()?;
        let raw = ours.as_raw_fd();
        driver.arm(
            raw,
            Readiness::READ,
            crate::interests::socket_tag_of_gen(raw, 1),
        )?;
        let mut out = Vec::new();
        driver.wait(Some(0), &mut out)?;
        let before = switches();
        for _ in 0..ASKS {
            driver.wait(Some(0), &mut out)?;
        }
        let made = switches() - before;
        assert!(out.is_empty(), "nothing was ready: {out:?}");
        assert!(made < ASKS, "{ASKS} asks made {made} context switches");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: round after round, find a socket empty, arm it, have its peer send a byte, wait, read it, first
    /// with the socket's tag and then with a descriptor's of unknown kind. Expect: each wait returns that
    /// socket's readability alone; a socket's arms make no system call of their own (one `kevent` a wait,
    /// the arm inside it) and ask nothing of its kind, while an unknown descriptor is asked its kind once an
    /// arm (`fstat`), so a FIFO still takes its select path.
    #[test]
    fn a_sockets_arm_rides_in_the_waits_own_call_and_asks_nothing_of_its_kind()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd as _;
        /// Shape: rounds of each kind.
        const ROUNDS: u64 = 64;
        let (mut ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        ours.set_nonblocking(true)?;
        let (mut driver, registration, _kick) = fixture()?;
        let raw = ours.as_raw_fd();
        let mut out = Vec::new();
        let mut byte = [0u8; 1];
        for (tag, fstat) in [
            (crate::interests::socket_tag_of(raw), 0),
            (crate::interests::tag_of(raw), ROUNDS),
        ] {
            driver.syscalls = Syscalls::default();
            for round in 0..ROUNDS {
                assert_eq!(
                    ours.read(&mut byte).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
                driver.arm(raw, Readiness::READ, tag)?;
                peer.write_all(&[u8::try_from(round)?])?;
                out.clear();
                driver.wait(Some(1_000_000_000), &mut out)?;
                assert_eq!(
                    out,
                    [Completion {
                        user_data: tag,
                        result: Readiness::READ.bits()
                    }]
                );
                assert_eq!(ours.read(&mut byte)?, 1);
                assert_eq!(u64::from(byte[0]), round);
            }
            assert_eq!(
                driver.syscalls,
                Syscalls {
                    kevent: ROUNDS,
                    fstat
                },
                "one kevent a wait; fstat only for an unknown kind"
            );
        }
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: arm a socket's tag on a descriptor number no process holds open, so the registration the next
    /// wait makes is refused by the OS. Expect: that wait returns the handle's tag with the negated
    /// `EBADF`, which refuses its waits (`Driver::arm`), and the driver goes on: a later arm of a live
    /// socket wakes as before.
    #[test]
    fn a_registration_the_os_refuses_inside_the_wait_comes_back_as_its_handles_refusal()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        // Past the per-process descriptor limit (`kern.maxfilesperproc`), so never open here.
        let closed = i32::MAX - 1;
        let (mut driver, registration, _kick) = fixture()?;
        let tag = crate::interests::socket_tag_of(closed);
        driver.arm(closed, Readiness::READ, tag)?;
        let mut out = Vec::new();
        driver.wait(Some(1_000_000_000), &mut out)?;
        // Hand-packed: -(EBADF 9 << 4 | both directions 0b11 << 2 | none fired).
        assert_eq!(
            out,
            [Completion {
                user_data: tag,
                result: -(9 << 4 | 0b11 << 2)
            }]
        );
        assert_eq!(
            crate::interests::HandleNews::of(out[0].result),
            crate::interests::HandleNews {
                fired: Readiness::NONE,
                refused: Some(crate::interests::Refusal {
                    directions: Readiness::READ.union(Readiness::WRITE),
                    code: libc::EBADF
                }),
            },
            "a descriptor the OS does not hold open refuses both directions"
        );
        let (ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        let live = crate::interests::socket_tag_of(ours.as_raw_fd());
        driver.arm(ours.as_raw_fd(), Readiness::READ, live)?;
        peer.write_all(b"x")?;
        out.clear();
        driver.wait(Some(1_000_000_000), &mut out)?;
        assert_eq!(
            out,
            [Completion {
                user_data: live,
                result: Readiness::READ.bits()
            }]
        );
        assert!(
            driver
                .arm(-1, Readiness::READ, crate::interests::socket_tag_of(-1))
                .is_err(),
            "a negative descriptor is refused at once"
        );
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: queue more readiness changes than one wait's call may carry, each for a live socket. Expect:
    /// the arm that finds the changes at their room makes them early, in one call, and every socket's
    /// readability arrives once in the waits that follow.
    #[test]
    fn changes_past_one_waits_room_are_made_early_and_lose_nothing()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, _kick) = fixture()?;
        let pairs = (0..=driver.change_room())
            .map(|_| std::os::unix::net::UnixStream::pair())
            .collect::<Result<Vec<_>, _>>()?;
        for (ours, peer) in &pairs {
            let mut peer = peer;
            peer.write_all(b"x")?;
            driver.arm(
                ours.as_raw_fd(),
                Readiness::READ,
                crate::interests::socket_tag_of(ours.as_raw_fd()),
            )?;
        }
        assert_eq!(
            driver.syscalls.kevent, 1,
            "the arm past the room made the changes early, in one call"
        );
        let mut tags: Vec<u64> = Vec::new();
        let mut out = Vec::new();
        while tags.len() < pairs.len() {
            out.clear();
            driver.wait(Some(1_000_000_000), &mut out)?;
            assert!(
                !out.is_empty(),
                "every wait returns readiness until each socket's has arrived"
            );
            tags.extend(out.iter().map(|done| done.user_data));
        }
        tags.sort_unstable();
        let mut expected: Vec<u64> = pairs
            .iter()
            .map(|(ours, _)| crate::interests::socket_tag_of(ours.as_raw_fd()))
            .collect();
        expected.sort_unstable();
        assert_eq!(tags, expected, "each socket's readability once");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Shape: a wait's timeout long past anything the test waits for, so a wait the timer ends shows.
    const LONG_NS: u64 = 5_000_000_000;

    /// A socket pair whose first end sits at the descriptor number `at` (`dup2`, which replaces what the
    /// number held in one step, so no other thread's descriptor takes it between), nonblocking.
    fn pair_at(
        at: i32,
    ) -> Result<(std::os::fd::OwnedFd, std::os::unix::net::UnixStream), Box<dyn std::error::Error>>
    {
        use std::os::fd::{AsRawFd as _, FromRawFd as _};
        let (ours, peer) = std::os::unix::net::UnixStream::pair()?;
        ours.set_nonblocking(true)?;
        // SAFETY: `ours` is open for the call; `at` is a number this test owns (`spare_number`).
        if unsafe { libc::dup2(ours.as_raw_fd(), at) } != at {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: `dup2` succeeded, so `at` is an open descriptor no other owner holds.
        Ok((unsafe { std::os::fd::OwnedFd::from_raw_fd(at) }, peer))
    }

    /// A descriptor number below the process's table size that nothing here opens in its own course (`open`
    /// takes the lowest free number): near the top of the table or of 16 Ki numbers, distinct per `slot`.
    fn spare_number(slot: i32) -> Result<i32, Box<dyn std::error::Error>> {
        // SAFETY: no arguments; it reads the process's descriptor-table size.
        let table = unsafe { libc::getdtablesize() };
        if table < 64 {
            return Err("descriptor table too small for a spare number".into());
        }
        Ok(table.min(1 << 14) - 1 - slot)
    }

    /// Do: kick the driver, then arm one socket more than a wait's call carries, so an arm makes the
    /// changes early; then wait, long. Expect: the kick ends that wait, the timer it armed still armed:
    /// the early call drained no kick the wait was owed (REV-1000X-HYPER-RT P1 3).
    #[test]
    fn a_kick_before_changes_made_early_still_ends_the_next_wait()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, kick) = fixture()?;
        let pairs = (0..=driver.change_room())
            .map(|_| std::os::unix::net::UnixStream::pair())
            .collect::<Result<Vec<_>, _>>()?;
        kick.kick();
        for (ours, _) in &pairs {
            driver.arm(
                ours.as_raw_fd(),
                Readiness::READ,
                crate::interests::socket_tag_of(ours.as_raw_fd()),
            )?;
        }
        assert_eq!(driver.syscalls.kevent, 1, "an arm made the changes early");
        let mut out = Vec::new();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert!(out.is_empty(), "no socket was readable");
        assert!(driver.timer.armed, "the kick ended the wait, not its timer");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: queue a socket's arm, close the socket, have a wait's room of other arms make the stale change
    /// early (the OS refuses it: no such descriptor), then give a new socket the closed one's number, arm
    /// it, and have its peer send. Expect: the next wait reports the new socket readable and nothing else:
    /// an arm supersedes the refusal held for its number (REV-1000X-HYPER-RT P1 2, path 2B).
    #[test]
    fn a_refusal_held_for_a_closed_descriptor_never_refuses_the_socket_that_takes_its_number()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, _kick) = fixture()?;
        driver.reserve_handles(driver.change_room().saturating_add(2))?;
        let decoys = (0..driver.change_room())
            .map(|_| std::os::unix::net::UnixStream::pair())
            .collect::<Result<Vec<_>, _>>()?;
        let number = spare_number(0)?;
        let tag = crate::interests::socket_tag_of(number);
        let (closed, _closed_peer) = pair_at(number)?;
        driver.arm(number, Readiness::READ, tag)?;
        drop(closed);
        for (ours, _) in &decoys {
            driver.arm(
                ours.as_raw_fd(),
                Readiness::READ,
                crate::interests::socket_tag_of(ours.as_raw_fd()),
            )?;
        }
        assert_eq!(
            driver.syscalls.kevent, 1,
            "the decoys' arms made the stale change early"
        );
        let (reused, mut peer) = pair_at(number)?;
        driver.arm(number, Readiness::READ, tag)?;
        peer.write_all(b"x")?;
        let mut out = Vec::new();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(
            out,
            [Completion {
                user_data: tag,
                result: Readiness::READ.bits()
            }],
            "the new socket's readability, no refusal"
        );
        drop(reused);
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: queue a socket's write arm (the loop's arm again of a direction another fires), close the
    /// socket and give a named FIFO's read end its number, wait on the FIFO's readability, and close the
    /// FIFO's writer. Expect: the wait reports the FIFO's end of file alone, under its own tag: the FIFO's
    /// arm takes back what was queued under the number (REV-1000X-HYPER-RT P1 2, path 2A).
    #[test]
    fn a_change_queued_for_a_closed_socket_never_reaches_the_fifo_that_takes_its_number()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::fd::AsRawFd as _;
        use std::os::unix::{ffi::OsStrExt as _, fs::OpenOptionsExt as _};
        let parent = std::env::var_os("HOME")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(".cache");
        std::fs::create_dir_all(&parent)?;
        let dir = parent.join(format!("hyper-rt-fifo-reuse-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        struct Remove(std::path::PathBuf);
        impl Drop for Remove {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _remove = Remove(dir.clone());
        let path = std::ffi::CString::new(dir.join("fifo").as_os_str().as_bytes())?;
        // SAFETY: private NUL-terminated fixture path, no existing FIFO is replaced.
        if unsafe { libc::mkfifo(path.as_ptr(), 0o600) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let (mut driver, registration, _kick) = fixture()?;
        let number = spare_number(1)?;
        let (socket, _peer) = pair_at(number)?;
        driver.arm(
            number,
            Readiness::WRITE,
            crate::interests::socket_tag_of(number),
        )?;
        drop(socket);
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(dir.join("fifo"))?;
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(dir.join("fifo"))?;
        // SAFETY: `reader` is open; `number` is this test's own and closed (the socket dropped above).
        if unsafe { libc::dup2(reader.as_raw_fd(), number) } != number {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: `dup2` succeeded, so `number` is an open descriptor no other owner holds.
        let fifo = unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(number) };
        drop(reader);
        let tag = crate::interests::tag_of(number);
        driver.arm(number, Readiness::READ, tag)?;
        drop(writer);
        let mut out = Vec::new();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(
            out,
            [Completion {
                user_data: tag,
                result: Readiness::READ.bits()
            }],
            "the FIFO's end of file alone"
        );
        drop(fifo);
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// A kqueue of its own whose user event is triggered, so it is readable, and whose write filter the OS
    /// refuses: a kqueue takes a read filter alone (XNU `kqueue_kqfilter`: `EINVAL` for any other).
    fn readable_queue() -> Result<OwnedFd, Box<dyn std::error::Error>> {
        let queue = prepare()?;
        change_kick(&queue, KickChange::Trigger)?;
        Ok(queue)
    }

    /// Do: arm a readable kqueue's descriptor, watched as a socket, for both directions (the OS refuses
    /// its write filter). Expect: only writability is refused, with a code other than `EBADF`, and
    /// readability fires: the refusal of one filter leaves the other standing (REV-1000X-HYPER-RT P2 6).
    #[test]
    fn a_refused_filter_refuses_its_direction_alone() -> Result<(), Box<dyn std::error::Error>> {
        use std::os::fd::AsRawFd as _;
        let queue = readable_queue()?;
        let (mut driver, registration, _kick) = fixture()?;
        let raw = queue.as_raw_fd();
        let tag = crate::interests::socket_tag_of(raw);
        driver.arm(raw, Readiness::READ.union(Readiness::WRITE), tag)?;
        let mut news = crate::interests::HandleNews::default();
        let mut out = Vec::new();
        // The call that reports a change's error drains nothing else, so readability may take a second wait.
        for _ in 0..2 {
            out.clear();
            driver.wait(Some(LONG_NS), &mut out)?;
            assert!(out.len() <= 1, "one completion a handle a wait: {out:?}");
            for done in &out {
                assert_eq!(done.user_data, tag);
                news = news.merge(crate::interests::HandleNews::of(done.result));
            }
            if news.fired.contains(Readiness::READ) {
                break;
            }
        }
        assert_eq!(news.fired, Readiness::READ, "readability fired");
        let refused = news.refused.ok_or("the write filter was refused")?;
        assert_eq!(
            refused.directions,
            Readiness::WRITE,
            "writability alone refused"
        );
        assert!(
            refused.code > 0 && refused.code != libc::EBADF,
            "a filter's refusal, not a descriptor's: {}",
            refused.code
        );
        drop(queue);
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: make a wait's call fail outright (its event buffer emptied, so the error a change makes has no
    /// room and the call returns it), the failing change queued ahead of a readable socket's; then wait
    /// again with the buffer back. Expect: the failed wait returns its typed refusal, and the next wait
    /// still makes the socket's change and reports it readable: no change is dropped with a failed call
    /// (REV-1000X-HYPER-RT P2 4).
    #[test]
    fn a_wait_whose_call_fails_keeps_its_changes_for_the_next()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        let queue = readable_queue()?;
        let (ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        let (mut driver, registration, _kick) = fixture()?;
        let queue_tag = crate::interests::socket_tag_of(queue.as_raw_fd());
        driver.arm(queue.as_raw_fd(), Readiness::WRITE, queue_tag)?;
        let tag = crate::interests::socket_tag_of(ours.as_raw_fd());
        driver.arm(ours.as_raw_fd(), Readiness::READ, tag)?;
        peer.write_all(b"x")?;
        let events = std::mem::take(&mut driver.events);
        let mut out = Vec::new();
        let failed = driver.wait(Some(LONG_NS), &mut out);
        assert!(
            matches!(failed, Err(RtError::DriverRefused { .. })),
            "the failed call's refusal: {failed:?}"
        );
        assert!(!driver.timer.armed, "the failed call armed no timer");
        driver.events = events;
        let mut fired = Readiness::NONE;
        // The wait that makes the changes again reports the refused one's error, which drains nothing else.
        for _ in 0..3 {
            out.clear();
            driver.wait(Some(LONG_NS), &mut out)?;
            for done in out.iter().filter(|done| done.user_data == tag) {
                fired = fired.union(crate::interests::HandleNews::of(done.result).fired);
            }
            if fired.contains(Readiness::READ) {
                break;
            }
        }
        assert_eq!(
            fired,
            Readiness::READ,
            "the socket's change survived the failed call"
        );
        drop(queue);
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: reserve one handle, then arm a wait's room of descriptor numbers no process holds open and
    /// one more, so the early call's every change is refused. Expect: one refusal held, and the arm that
    /// would hold a second handle's is refused `Capacity`: the hold never grows past the handles the loop
    /// reserved (REV-1000X-HYPER-RT P2 5).
    #[test]
    fn refusals_held_stop_at_the_handles_reserved() -> Result<(), Box<dyn std::error::Error>> {
        let (mut driver, registration, _kick) = fixture()?;
        driver.reserve_handles(1)?;
        let room = i32::try_from(driver.change_room())?;
        // Past the per-process descriptor limit (`kern.maxfilesperproc`), so never open here.
        for offset in 1..=room {
            let closed = i32::MAX - offset;
            driver.arm(
                closed,
                Readiness::READ,
                crate::interests::socket_tag_of(closed),
            )?;
        }
        let last = i32::MAX - room - 1;
        let refused = driver.arm(last, Readiness::READ, crate::interests::socket_tag_of(last));
        assert!(
            matches!(
                refused,
                Err(RtError::Capacity {
                    what: "held readiness refusals",
                    bound: 1
                })
            ),
            "{refused:?}"
        );
        assert_eq!(driver.held.len(), 1, "one handle's refusal held");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Format: a tag that names no handle (its `HANDLE_TAG` bit clear), as a caller of the driver may arm with.
    const PLAIN_TAG: u64 = 0x5EAD;

    /// Hand-packed: -(EBADF 9 << 4 | both directions 0b11 << 2 | none fired).
    const REFUSED_BADF: i32 = -(9 << 4 | 0b11 << 2);

    /// A wait's room of socket pairs, whose arms make every change queued before them early.
    fn decoys(
        driver: &KqueueDriver,
    ) -> Result<
        Vec<(
            std::os::unix::net::UnixStream,
            std::os::unix::net::UnixStream,
        )>,
        std::io::Error,
    > {
        (0..driver.change_room())
            .map(|_| std::os::unix::net::UnixStream::pair())
            .collect()
    }

    fn arm_decoys(
        driver: &mut KqueueDriver,
        decoys: &[(
            std::os::unix::net::UnixStream,
            std::os::unix::net::UnixStream,
        )],
    ) -> Result<(), RtError> {
        use std::os::fd::AsRawFd as _;
        for (ours, _) in decoys {
            let raw = ours.as_raw_fd();
            driver.arm(raw, Readiness::READ, crate::interests::socket_tag_of(raw))?;
        }
        Ok(())
    }

    /// Do: arm, under a tag that names no handle, a readable socket; then a socket closed before its queued
    /// change is made early, so the OS refuses it; then another so refused, disarmed before the next wait.
    /// Expect: the first wait reports the readability under the tag, the second the refusal held for the
    /// closed socket, and the third nothing: no completion or refusal is dropped for its tag, and a disarm
    /// takes back the refusal held for its descriptor whatever the tag (REV-1000X-HYPER-RT-R2 P1).
    #[test]
    fn a_tag_that_names_no_handle_keeps_its_readiness_and_refusals()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, _kick) = fixture()?;
        let (ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        peer.write_all(b"x")?;
        driver.arm(ours.as_raw_fd(), Readiness::READ, PLAIN_TAG)?;
        let mut out = Vec::new();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(
            out,
            [Completion {
                user_data: PLAIN_TAG,
                result: Readiness::READ.bits()
            }],
            "the readability under its tag"
        );
        let decoys = decoys(&driver)?;
        for (slot, disarmed) in [(2, false), (3, true)] {
            let number = spare_number(slot)?;
            let (closed, _closed_peer) = pair_at(number)?;
            driver.arm(number, Readiness::READ, PLAIN_TAG)?;
            drop(closed);
            arm_decoys(&mut driver, &decoys)?;
            assert_eq!(driver.held.len(), 1, "the closed socket's refusal held");
            if disarmed {
                driver.disarm(number);
            }
            out.clear();
            driver.wait(Some(0), &mut out)?;
            let expected: &[Completion] = if disarmed {
                &[]
            } else {
                &[Completion {
                    user_data: PLAIN_TAG,
                    result: REFUSED_BADF,
                }]
            };
            assert_eq!(out, expected, "disarmed: {disarmed}");
        }
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: arm a socket and close it before its queued change is made early, so its refusal is held; arm
    /// another and close it with its change still queued; then arm each number again as a descriptor of
    /// unknown kind, which the OS refuses at once (`fstat`: no such descriptor). Expect: both arms refused,
    /// and the next wait still reports both sockets' refusals: a refused arm leaves what the arms before it
    /// left under the number, so their waiters still hear (REV-1000X-HYPER-RT-R2 P3).
    #[test]
    fn a_refused_arm_leaves_the_registrations_and_refusals_before_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut driver, registration, _kick) = fixture()?;
        let decoys = decoys(&driver)?;
        let held = spare_number(4)?;
        let (closed, _held_peer) = pair_at(held)?;
        driver.arm(held, Readiness::READ, crate::interests::socket_tag_of(held))?;
        drop(closed);
        arm_decoys(&mut driver, &decoys)?;
        assert_eq!(driver.held.len(), 1, "the first socket's refusal held");
        let queued = spare_number(5)?;
        let (closed, _queued_peer) = pair_at(queued)?;
        driver.arm(
            queued,
            Readiness::READ,
            crate::interests::socket_tag_of(queued),
        )?;
        drop(closed);
        for number in [held, queued] {
            let again = driver.arm(
                number,
                Readiness::READ.union(Readiness::WRITE),
                crate::interests::tag_of(number),
            );
            assert!(
                matches!(
                    again,
                    Err(RtError::DriverRefused {
                        code: Some(libc::EBADF),
                        ..
                    })
                ),
                "{again:?}"
            );
        }
        let mut out = Vec::new();
        driver.wait(Some(0), &mut out)?;
        out.sort_unstable_by_key(|done| done.user_data);
        let mut expected = [held, queued].map(|number| Completion {
            user_data: crate::interests::socket_tag_of(number),
            result: REFUSED_BADF,
        });
        expected.sort_unstable_by_key(|done| done.user_data);
        assert_eq!(out, expected, "both earlier arms' refusals");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// A kernel record's descriptor, filter and tag.
    type Record = (u64, i16, u64);

    /// What the kernel holds ready on the driver's queue, drained by a call of the test's own that makes no
    /// change and waits for nothing: each registration made that fired.
    fn ready_on_queue(driver: &KqueueDriver) -> Result<Vec<Record>, Box<dyn std::error::Error>> {
        let mut ready = Vec::with_capacity(EVENTS_PER_WAIT);
        driver
            .kq
            .with(|kq| kevent64(kq, &[], &mut ready, EVENTS_PER_WAIT, Wait::Never))
            .ok_or("the driver's queue is open")??;
        Ok(ready
            .iter()
            .map(|ev| (ev.ident, ev.filter, ev.udata))
            .collect())
    }

    /// Do: arm a socket's writability, close it and open another socket at its number, fill the next wait's
    /// change room with other sockets' arms, then arm the number's readability alone under the new socket's
    /// tag. Expect: the next wait reports nothing, and the arm made no system call (the stale change it takes
    /// back frees the room it needs): the closed socket's writability never reaches the new socket, which is
    /// writable (REV-1000X-HYPER-RT-R3 P2).
    #[test]
    fn rearming_a_reused_descriptor_at_change_room_never_flushes_its_stale_change()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut driver, registration, _kick) = fixture()?;
        let decoys = decoys(&driver)?;
        let number = spare_number(6)?;
        let (closed, _closed_peer) = pair_at(number)?;
        driver.arm(number, Readiness::WRITE, crate::interests::tag_of(number))?;
        drop(closed);
        let (reused, _reused_peer) = pair_at(number)?;
        arm_decoys(&mut driver, &decoys[1..])?;
        assert_eq!(
            driver.changes.len(),
            driver.change_room(),
            "the wait's change room full"
        );
        driver.arm(
            number,
            Readiness::READ,
            crate::interests::socket_tag_of(number),
        )?;
        let early = driver.syscalls.kevent;
        let mut out = Vec::new();
        driver.wait(Some(0), &mut out)?;
        assert!(out.is_empty(), "no stale writability: {out:?}");
        assert_eq!(early, 0, "the arm made no early call");
        drop(reused);
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: reserve one handle and arm a socket's writability; fill the next wait's change room with other
    /// arms, sockets alone and then with two for descriptors no process holds open; then arm the socket's
    /// both directions under a new tag, one change more than its stale one frees. Expect: the other changes
    /// are made early and the socket's stale one is not, so the kernel holds nothing ready for the writable
    /// socket; the arm goes through, or, when the early call's refusals pass the handle reserved, is refused
    /// `Capacity` with the socket's change still queued as it found it, which the next wait makes and reports
    /// (REV-1000X-HYPER-RT-R3 P2).
    #[test]
    fn changes_made_early_for_an_arm_leave_out_its_descriptors_stale_ones()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::fd::AsRawFd as _;
        for refused in [0, 2] {
            let (mut driver, registration, _kick) = fixture()?;
            driver.reserve_handles(1)?;
            let decoys = decoys(&driver)?;
            let (ours, _peer) = std::os::unix::net::UnixStream::pair()?;
            let raw = ours.as_raw_fd();
            let old_tag = crate::interests::tag_of(raw);
            let new_tag = crate::interests::socket_tag_of(raw);
            driver.arm(raw, Readiness::WRITE, old_tag)?;
            for offset in 1..=refused {
                let closed = i32::MAX - offset;
                driver.arm(
                    closed,
                    Readiness::READ,
                    crate::interests::socket_tag_of(closed),
                )?;
            }
            arm_decoys(&mut driver, &decoys[1 + usize::try_from(refused)?..])?;
            assert_eq!(
                driver.changes.len(),
                driver.change_room(),
                "the wait's change room full"
            );
            let rearmed = driver.arm(raw, Readiness::READ.union(Readiness::WRITE), new_tag);
            assert_eq!(driver.syscalls.kevent, 1, "the other changes made early");
            let ready = ready_on_queue(&driver)?;
            assert!(ready.is_empty(), "the stale writability made: {ready:?}");
            let queued: Vec<Record> = driver
                .changes
                .iter()
                .map(|change| (change.ident, change.filter, change.udata))
                .collect();
            let mut out = Vec::new();
            driver.wait(Some(0), &mut out)?;
            if refused == 0 {
                assert!(rearmed.is_ok(), "{rearmed:?}");
                assert_eq!(
                    out,
                    [Completion {
                        user_data: new_tag,
                        result: Readiness::WRITE.bits()
                    }],
                    "the new arm's writability"
                );
            } else {
                assert!(
                    matches!(
                        rearmed,
                        Err(RtError::Capacity {
                            what: "held readiness refusals",
                            bound: 1
                        })
                    ),
                    "{rearmed:?}"
                );
                assert_eq!(
                    queued,
                    [(u64::try_from(raw)?, libc::EVFILT_WRITE, old_tag)],
                    "the socket's change queued as the arm found it"
                );
                assert_eq!(
                    out,
                    [
                        Completion {
                            user_data: crate::interests::socket_tag_of(i32::MAX - 1),
                            result: REFUSED_BADF,
                        },
                        Completion {
                            user_data: old_tag,
                            result: Readiness::WRITE.bits()
                        }
                    ],
                    "the refusal held and the earlier arm's writability"
                );
            }
            drop(ours);
            drop(driver);
            drop(registration);
        }
        Ok(())
    }

    /// The tag of the socket of `generation` at `raw`, as the loop arms a socket this crate opened.
    fn one_socket(raw: i32, generation: u32) -> u64 {
        crate::interests::socket_tag_of_gen(raw, generation)
    }

    /// The readability of the socket `tag` names, alone.
    fn readable(tag: u64) -> [Completion; 1] {
        [Completion {
            user_data: tag,
            result: Readiness::READ.bits(),
        }]
    }

    /// Arms `tag`'s socket to be read after a read found it empty, as the loop does.
    fn arm_empty(driver: &mut KqueueDriver, raw: i32, tag: u64) -> Result<(), RtError> {
        driver.clear_readiness(raw, Readiness::READ, tag);
        driver.arm(raw, Readiness::READ, tag)
    }

    /// Do: ask of the tags a driver may be armed with, a plain word, a descriptor's, a socket's with no
    /// generation and one's with it, whether each names one socket. Expect: what the epoll driver asks of
    /// them, a socket's tag with a generation that is not zero: the two drivers watch the same sockets
    /// once.
    #[test]
    fn a_tag_names_one_socket_where_the_epoll_driver_says_so() {
        let raw = 7;
        for tag in [
            PLAIN_TAG,
            crate::interests::tag_of(raw),
            crate::interests::socket_tag_of(raw),
            one_socket(raw, 1),
            one_socket(raw, (1 << 30) - 1),
        ] {
            assert_eq!(
                names_one_socket(raw, tag),
                crate::interests::is_socket_tag(tag) && crate::interests::socket_gen_of(tag) != 0,
                "{tag:#x}"
            );
        }
    }

    /// Do: round after round, find a socket empty, arm it, have its peer send, wait, and read it; every
    /// fourth round the byte comes before the arm. Expect: each wait returns that socket's readability
    /// alone, the first carries the registration, and no arm after it changes anything in the kernel: no
    /// change queued, one call a wait, one registration in all.
    #[test]
    fn a_sockets_read_waits_after_its_first_change_nothing_in_the_kernel()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd as _;
        /// Shape: request and answer rounds on one connection.
        const ROUNDS: u64 = 256;
        let (mut ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        ours.set_nonblocking(true)?;
        let (mut driver, registration, _kick) = fixture()?;
        let raw = ours.as_raw_fd();
        let tag = one_socket(raw, 41);
        let mut byte = [0u8; 1];
        let mut out = Vec::new();
        for round in 0..ROUNDS {
            assert_eq!(
                ours.read(&mut byte).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            let sent = [u8::try_from(round % 251)?];
            if round % 4 == 0 {
                peer.write_all(&sent)?;
            }
            arm_empty(&mut driver, raw, tag)?;
            assert_eq!(
                driver.changes.len(),
                usize::from(round == 0),
                "round {round}: the first arm registers, no other changes anything"
            );
            if round % 4 != 0 {
                peer.write_all(&sent)?;
            }
            out.clear();
            driver.wait(None, &mut out)?;
            assert_eq!(out, readable(tag), "round {round}");
            assert_eq!(ours.read(&mut byte)?, 1);
            assert_eq!(byte, sent);
        }
        assert_eq!(
            driver.syscalls,
            Syscalls {
                kevent: ROUNDS,
                fstat: 0
            }
        );
        assert_eq!(driver.edges.stats().adds, 1);
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: have a peer send eight bytes, wait, read four and arm again without having found the socket
    /// empty; read the rest, find it empty, and have the peer send once more before the arm; then close the
    /// peer, with bytes of its own still unread. Expect: the unread four are told at once, the byte that
    /// came before the arm by the next wait, and the close by the one after, whose read ends the stream:
    /// no edge is lost to a partial read, to a send that raced the arm, or to a close.
    #[test]
    fn no_edge_is_lost_to_a_partial_read_a_racing_send_or_a_close()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd as _;
        let (mut ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        ours.set_nonblocking(true)?;
        let (mut driver, registration, _kick) = fixture()?;
        let raw = ours.as_raw_fd();
        let tag = one_socket(raw, 5);
        let mut four = [0u8; 4];
        let mut out = Vec::new();

        arm_empty(&mut driver, raw, tag)?;
        peer.write_all(b"abcdefgh")?;
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(out, readable(tag));
        ours.read_exact(&mut four)?;
        assert_eq!(&four, b"abcd");

        driver.arm(raw, Readiness::READ, tag)?;
        assert!(driver.has_pending(), "the unread bytes are known already");
        out.clear();
        driver.wait(None, &mut out)?;
        assert_eq!(out, readable(tag), "the partial read's rest");
        ours.read_exact(&mut four)?;
        assert_eq!(&four, b"efgh");

        assert!(ours.read(&mut four).is_err(), "found empty");
        peer.write_all(b"i")?;
        arm_empty(&mut driver, raw, tag)?;
        out.clear();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(out, readable(tag), "the send that raced the arm");
        assert_eq!(ours.read(&mut four)?, 1);

        assert!(ours.read(&mut four).is_err(), "found empty again");
        arm_empty(&mut driver, raw, tag)?;
        peer.write_all(b"z")?;
        drop(peer);
        out.clear();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(out, readable(tag), "the last byte and the close");
        assert_eq!(ours.read(&mut four)?, 1);
        assert_eq!(ours.read(&mut four)?, 0, "the stream ended");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: wait on a socket, then close it and open another at its number with the old one's readability
    /// still unread on the queue; once telling the driver the first closed, once not (its owner dropped it
    /// on another shard and the word has not come). Then wait on the new one, empty, and have its peer send.
    /// Expect: the empty socket reports nothing, its data is reported under its own tag, and a late word of
    /// the first one's close takes nothing from it.
    #[test]
    fn a_number_reused_by_another_socket_takes_no_edge_of_the_first()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        for (slot, told) in [(7, true), (8, false)] {
            let (mut driver, registration, _kick) = fixture()?;
            let number = spare_number(slot)?;
            let (first, second) = (one_socket(number, 100), one_socket(number, 101));
            let (socket, mut peer) = pair_at(number)?;
            arm_empty(&mut driver, number, first)?;
            let mut out = Vec::new();
            driver.wait(Some(0), &mut out)?;
            assert!(out.is_empty(), "registered, with nothing to read");
            peer.write_all(b"x")?;
            drop(socket);
            if told {
                driver.deregister(number, first);
            }
            let (socket, mut peer) = pair_at(number)?;
            arm_empty(&mut driver, number, second)?;
            for _ in 0..2 {
                driver.wait(Some(0), &mut out)?;
            }
            assert!(
                out.is_empty(),
                "told: {told}: the first one's edge: {out:?}"
            );
            driver.deregister(number, first);
            peer.write_all(b"y")?;
            driver.wait(Some(LONG_NS), &mut out)?;
            assert_eq!(out, readable(second), "told: {told}");
            drop(socket);
            drop(driver);
            drop(registration);
        }
        Ok(())
    }

    /// Do: register a socket, then tell the driver it left for another shard, still open, and have its peer
    /// send; and tell it the same of one whose registration has not been made yet. Expect: the queue holds
    /// nothing ready after the next wait: neither socket's data wakes the shard it left.
    #[test]
    fn a_socket_that_left_the_shard_wakes_it_no_more() -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, _kick) = fixture()?;
        for made in [true, false] {
            let (ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
            let raw = ours.as_raw_fd();
            let tag = one_socket(raw, 9);
            arm_empty(&mut driver, raw, tag)?;
            let mut out = Vec::new();
            if made {
                driver.wait(Some(0), &mut out)?;
            }
            driver.deregister(raw, tag);
            assert_eq!(
                driver.changes.len(),
                usize::from(made),
                "a registration made is deleted, one not made is taken back"
            );
            driver.wait(Some(0), &mut out)?;
            assert!(out.is_empty(), "{out:?}");
            peer.write_all(b"x")?;
            let ready = ready_on_queue(&driver)?;
            assert!(ready.is_empty(), "made: {made}: {ready:?}");
        }
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: arm a socket's number that no process holds open, in the next wait's own call and, behind a
    /// wait's room of others, in an early one; then a live socket's. Expect: each refusal comes back under
    /// the tag its waits are known by and gives its entry up, and the live socket still wakes.
    #[test]
    fn a_registration_refused_is_told_under_its_sockets_tag_and_keeps_no_entry()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::Write as _;
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, _kick) = fixture()?;
        // Past the per-process descriptor limit (`kern.maxfilesperproc`), so never open here.
        let closed = i32::MAX - 1;
        let tag = one_socket(closed, 3);
        let decoys = decoys(&driver)?;
        for early in [false, true] {
            driver.reserve_handles(decoys.len() + 1)?;
            driver.arm(closed, Readiness::READ, tag)?;
            if early {
                arm_decoys(&mut driver, &decoys)?;
                assert_eq!(driver.held.len(), 1, "the early call's refusal held");
            }
            let mut out = Vec::new();
            driver.wait(Some(0), &mut out)?;
            assert_eq!(
                out,
                [Completion {
                    user_data: tag,
                    result: REFUSED_BADF,
                }],
                "early: {early}"
            );
            assert!(!driver.edges.deregister(closed, tag), "no entry is left");
        }
        let (ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        let live = one_socket(ours.as_raw_fd(), 4);
        arm_empty(&mut driver, ours.as_raw_fd(), live)?;
        peer.write_all(b"x")?;
        let mut out = Vec::new();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(out, readable(live));
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: register more sockets than one wait's call may carry, each with a byte to read, then have every
    /// peer send again. Expect: every socket's readability arrives once for each send, the registrations
    /// made early among them.
    #[test]
    fn registrations_past_one_waits_room_lose_no_edge() -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd as _;
        let (mut driver, registration, _kick) = fixture()?;
        let mut pairs = (0..=2 * driver.change_room())
            .map(|_| std::os::unix::net::UnixStream::pair())
            .collect::<Result<Vec<_>, _>>()?;
        driver.reserve_handles(pairs.len())?;
        for send in 0..3 {
            let mut expected = Vec::new();
            for (ours, peer) in &mut pairs {
                let tag = one_socket(ours.as_raw_fd(), 1);
                arm_empty(&mut driver, ours.as_raw_fd(), tag)?;
                peer.write_all(b"x")?;
                expected.push(tag);
            }
            let mut told: Vec<u64> = Vec::new();
            while told.len() < expected.len() {
                let mut out = Vec::new();
                driver.wait(Some(LONG_NS), &mut out)?;
                assert!(!out.is_empty(), "send {send}: {} told", told.len());
                told.extend(out.iter().map(|done| done.user_data));
            }
            told.sort_unstable();
            expected.sort_unstable();
            assert_eq!(told, expected, "send {send}");
            for (ours, _) in &mut pairs {
                assert_eq!(ours.read(&mut [0u8; 8])?, 1);
            }
        }
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: wait on one socket in both directions, writable and with nothing to read, then have its peer read
    /// what it sent while only its reads are waited on. Expect: writability is told once, the reader's wait
    /// stays, and the peer's reading wakes nothing: a socket's write filter never outlives its wait.
    #[test]
    fn a_peer_that_reads_wakes_no_one_once_the_write_wait_ended()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd as _;
        let (mut ours, mut peer) = std::os::unix::net::UnixStream::pair()?;
        let (mut driver, registration, _kick) = fixture()?;
        let raw = ours.as_raw_fd();
        let tag = one_socket(raw, 8);
        driver.arm(raw, Readiness::READ.union(Readiness::WRITE), tag)?;
        let mut out = Vec::new();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(
            out,
            [Completion {
                user_data: tag,
                result: Readiness::WRITE.bits()
            }]
        );
        // The loop arms again what is left waited on, under the tag that fired.
        driver.arm(raw, Readiness::READ, tag)?;
        ours.write_all(b"answer")?;
        assert_eq!(peer.read(&mut [0u8; 16])?, 6);
        let ready = ready_on_queue(&driver)?;
        assert!(
            ready.is_empty(),
            "the peer's read woke the shard: {ready:?}"
        );
        peer.write_all(b"x")?;
        out.clear();
        driver.wait(Some(LONG_NS), &mut out)?;
        assert_eq!(out, readable(tag), "the reader's wait stood");
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Do: give the driver a slack, and make timed waits a kick ends: two whose deadlines are within it, one
    /// due past it, and one the timer ends. Expect: the second leaves the first one's timer armed as it was,
    /// the third arms its own, and the last is not ended before its own deadline less the slack: a deadline
    /// carried from wait to wait costs one change.
    #[test]
    fn a_timer_armed_for_the_same_deadline_is_not_armed_again()
    -> Result<(), Box<dyn std::error::Error>> {
        /// Shape: far more than the time between two readings of the clock on a loaded host.
        const SLACK_NS: u64 = 1_000_000_000;
        let (mut driver, registration, kick) = fixture()?;
        driver.set_timer_slack_ns(SLACK_NS)?;
        let deadline = driver.now_ns() + 20 * SLACK_NS;
        let mut out = Vec::new();
        let mut waited = |driver: &mut KqueueDriver, deadline: u64| {
            kick.kick();
            let timeout = deadline.saturating_sub(driver.now_ns());
            driver
                .wait(Some(timeout), &mut out)
                .map(|()| driver.timer.due_ns)
        };
        let first = waited(&mut driver, deadline)?;
        assert!(driver.timer.armed && first.abs_diff(deadline) < SLACK_NS);
        assert_eq!(waited(&mut driver, deadline)?, first, "kept as armed");
        let later = waited(&mut driver, deadline + 2 * SLACK_NS)?;
        assert!(later > first + SLACK_NS, "another deadline arms its own");
        let before = driver.now_ns();
        driver.timer.slack_ns = 0;
        driver.wait(Some(WAIT_NS), &mut out)?;
        assert!(!driver.timer.armed, "the timer ended the wait");
        assert!(driver.now_ns() >= before + WAIT_NS);
        assert!(out.is_empty());
        drop(driver);
        drop(registration);
        Ok(())
    }

    /// Shape: a timed wait's timeout.
    const WAIT_NS: u64 = 5_000_000;

    /// A timed wait is XNU's critical timer, not a `kevent` timeout XNU may coalesce (a 5 ms wait
    /// ended at 6.3 ms at the median that way, the critical timer within 0.05 ms of its deadline:
    /// measured 2026-10-16, docs/runtime.md §3.6): the change a timed wait arms is a one-shot
    /// `EVFILT_TIMER` in nanoseconds with `NOTE_CRITICAL`, for the wait's own timeout, and a wait with
    /// nothing else to end it is ended by that timer, which fires. The check is the armed record's,
    /// exact; how late a
    /// loaded host then runs the woken thread is the host's, which a median over its wakes judged
    /// (it failed at a load average of 29, its wakes 8.5 to 9.4 ms late, 2026-10-17). And an untimed
    /// wait after a timed one is not ended by the timer that one left.
    #[test]
    fn a_timed_wait_is_a_critical_timer_for_its_own_timeout() {
        let change = timer_change(libc::EV_ADD | libc::EV_ONESHOT, WAIT_NS);
        assert_eq!(change.filter, libc::EVFILT_TIMER);
        assert_eq!(change.ident, TIMER_IDENT);
        assert_eq!(change.flags, libc::EV_ADD | libc::EV_ONESHOT);
        assert_eq!(
            change.fflags & (libc::NOTE_NSECONDS | libc::NOTE_CRITICAL),
            libc::NOTE_NSECONDS | libc::NOTE_CRITICAL,
            "nanoseconds, critical: no coalescing"
        );
        assert_eq!(change.data, i64::try_from(WAIT_NS).unwrap());
        let kq = prepare().unwrap();
        let registration =
            crate::registry::register(2, 1, crate::runtime::register_kick(Some(kq))).unwrap();
        let kick = crate::registry::with_entry(registration.shard(), |entry| entry.kick).unwrap();
        let Kick::Kqueue(fd) = kick else {
            panic!("the kqueue driver's kick is its queue");
        };
        let mut driver = KqueueDriver::from_prepared(fd);
        let mut out = Vec::new();
        driver.wait(Some(WAIT_NS), &mut out).unwrap();
        assert!(out.is_empty(), "nothing but the timer ended the wait");
        assert!(!driver.timer.armed, "the timer that ended the wait fired");
        // A timed wait a kick ends leaves its timer armed; the untimed wait after it removes it.
        kick.kick();
        driver.wait(Some(1_000_000_000), &mut out).unwrap();
        assert!(driver.timer.armed);
        kick.kick();
        driver.wait(None, &mut out).unwrap();
        assert!(!driver.timer.armed);
        drop(driver);
        drop(registration);
    }
}
