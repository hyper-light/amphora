//! The room of a replicated owner's command queue, and the calls that wait for it in line
//! (replication.md, QB.1 and its amendments of lanes perf-A26 and perf-A27). What it shares between
//! threads comes from `super::sync`: `crates/line-loom` compiles this file over loom's, and runs
//! every interleaving of the events that change it (T-QB.1.19).

use super::sync::{Arc, AtomicUsize, Instant, Mutex, fence};
use super::{Bell, Refusal, api, locked, unavailable};
use std::sync::atomic::Ordering;
use std::task::{Poll, Waker};

/// The command queue's room: what its inputs hold of it, the bounds they are held to, and the calls
/// that wait for some.
pub(super) struct Room {
    /// The bytes every input in the queue holds, the calls' and the wire records'.
    pub(super) admitted: AtomicUsize,
    /// The inputs in the command queue's channel, not yet taken by the owner: no more than
    /// `command_bound` (QB.1, lane constants-20), as a channel of that many slots held them.
    pub(super) commands: AtomicUsize,
    /// The inputs no caller waits on, a peer's wire records above all, that came to the queue and the
    /// owner has not begun: what stops an apply (replication.md, "Decision (W47A)"). Never the calls:
    /// on a busy leader one nearly always waits.
    pub(super) records: AtomicUsize,
    /// The calls waiting for the command queue's room (lane perf-A26).
    pub(super) line: Line,
    /// The most inputs the command queue holds, as the owner last learned it (`Bounds::commands`).
    pub(super) command_bound: AtomicUsize,
    /// The bytes the application calls waiting in the command queue hold, each its own real or
    /// declared size (`Admission::bytes_for`), held to `applications` apart from the wire records
    /// beside them (QB.1, lane perf-A11). Calls are not counted: the bytes bound them.
    pub(super) called: AtomicUsize,
    /// The bytes of `admitted` that their writes hold on the memory budget themselves
    /// ([`Room::submit_by`], lane perf-A21): the queues' charge each tick takes leaves them out
    /// (`Actor::rebound`), so no byte is charged twice.
    pub(super) charged: AtomicUsize,
    // The command queue's bound in bytes, the calls' share of it and the most one call takes of it
    // alone (`within`), as the owner last learned them (`queue_bounds`; QB.1).
    pub(super) queued: AtomicUsize,
    pub(super) applications: AtomicUsize,
    pub(super) alone: AtomicUsize,
}
impl Room {
    /// The room of a queue that holds nothing, bound to `queued` bytes, `applications` of them the
    /// calls' and `alone` one call's alone, and `commands` inputs.
    pub(super) fn new(
        queued: usize,
        applications: usize,
        alone: usize,
        commands: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            admitted: AtomicUsize::new(0),
            commands: AtomicUsize::new(0),
            records: AtomicUsize::new(0),
            line: Line::new(),
            command_bound: AtomicUsize::new(commands),
            called: AtomicUsize::new(0),
            charged: AtomicUsize::new(0),
            queued: AtomicUsize::new(queued),
            applications: AtomicUsize::new(applications),
            alone: AtomicUsize::new(alone),
        })
    }

    /// The room a write of `bytes` takes, on the memory budget and in the command queue, waited
    /// for until its deadline on the events that make it, holding none of it meanwhile. Its bytes
    /// are charged to the budget's room for queues as a local writer's admission charges them
    /// (`Admission`, lane perf-A21): past the budget's whole limit refused `TooLarge` at once, with
    /// no room at its deadline `Full`. A write in line holds no charge (lane perf-A26): charges held
    /// by writes the queue has no room for would take the images' and the caches' room.
    pub(super) fn submit_by(
        room: &Arc<Self>,
        bytes: usize,
        until: Instant,
    ) -> Result<(Reservation, Option<Turn<'_>>), Refusal> {
        let budget = crate::memory::process();
        let size = u64::try_from(bytes).unwrap_or(u64::MAX);
        loop {
            let charge = budget.take_until(
                crate::memory::Use::Queues,
                size,
                until,
                &room.line.ending,
                || {},
            )?;
            if room.line.waiting.load(Ordering::Acquire) == 0
                && let Ok(place) = Self::place(room, bytes, true)
            {
                return Ok((place.charged(charge, bytes), None));
            }
            drop(charge);
            let (place, turn) = Self::place_by(room, bytes, until)?;
            match budget.take(crate::memory::Use::Queues, size) {
                Ok(charge) => return Ok((place.charged(charge, bytes), turn)),
                // The budget's room went meanwhile: it is waited for again, the place given back
                // and then the turn, so that the call behind finds the place.
                Err(Refusal::TooLarge { .. }) => {
                    drop(place);
                    drop(turn);
                }
                Err(refusal) => return Err(refusal),
            }
        }
    }

    /// A call's place in the command queue, waited for in line (`Line`) until `until`, holding
    /// nothing meanwhile: refused `Full` at the bound it is past once `until` has passed, with the
    /// owner's reason once it ended, and `TooLarge` at once past what one call may hold (`Room::alone`),
    /// which no bytes given back make room for. A call that stood in line keeps its turn until it
    /// sends what it has the place for: a call behind it, let look as it left, would send first
    /// (lane perf-A27).
    pub(super) fn place_by(
        room: &Arc<Self>,
        bytes: usize,
        until: Instant,
    ) -> Result<(Reservation, Option<Turn<'_>>), Refusal> {
        let line = &room.line;
        if line.waiting.load(Ordering::Acquire) == 0
            && let Ok(place) = Self::place(room, bytes, true)
        {
            return Ok((place, None));
        }
        let turn = line.join()?;
        loop {
            let alone = room.alone.load(Ordering::Acquire);
            api::bound("replica command queue bytes", bytes, alone)?;
            // Looked at before it is taken: a place taken in part and given back would ring this
            // call again, and it would look without end.
            let past = room.past(bytes);
            if line.first(turn.turn)?
                && past.is_none()
                && let Ok(place) = Self::place(room, bytes, true)
            {
                return Ok((place, Some(turn)));
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(past.unwrap_or(Refusal::Full {
                    limit: room.applications.load(Ordering::Acquire),
                }));
            }
            turn.bell.wait(left)?;
        }
    }

    /// The bound of the command queue a call of `bytes` is past now, as the refusal naming it.
    fn past(&self, bytes: usize) -> Option<Refusal> {
        let commands = self.command_bound.load(Ordering::Acquire);
        if self.commands.load(Ordering::Acquire) >= commands.saturating_sub(1) {
            return Some(Refusal::Full { limit: commands });
        }
        let queued = self.queued.load(Ordering::Acquire);
        let applications = self.applications.load(Ordering::Acquire);
        let alone = self.alone.load(Ordering::Acquire);
        let called = self.called.load(Ordering::Acquire);
        if within(called, bytes, applications, alone).is_none() {
            return Some(Refusal::Full {
                limit: applications,
            });
        }
        let admitted = self.admitted.load(Ordering::Acquire);
        if admitted.saturating_add(bytes) > queued {
            return Some(Refusal::Full { limit: queued });
        }
        None
    }

    /// A call's place for a session's task, which never blocks: [`Room::place_by`]'s wait a look at a
    /// time, in the same line. `Pending` leaves the task there with `waker`, woken as the first in
    /// line, past its deadline `until` by the owner's clock `now` ([`Line::overdue`]), and at the
    /// owner's end. `turn` is what it holds of the line between looks: kept with the place until the
    /// call is sent, as a thread keeps its own, and dropped, it leaves the line to the next.
    pub(super) fn poll_call(
        room: &Arc<Self>,
        turn: &mut Option<TaskTurn>,
        bytes: usize,
        until: Instant,
        now: Instant,
        waker: &Waker,
    ) -> Poll<Result<Reservation, Refusal>> {
        let alone = room.alone.load(Ordering::Acquire);
        api::bound("replica command queue bytes", bytes, alone)?;
        let own = match turn.take() {
            Some(own) => {
                own.wakes(waker, until)?;
                own
            }
            None => {
                if room.line.waiting.load(Ordering::Acquire) == 0
                    && let Ok(place) = Self::place(room, bytes, true)
                {
                    return Poll::Ready(Ok(place));
                }
                TaskTurn::join(room, waker, until)?
            }
        };
        let own = turn.insert(own);
        // Looked at before it is taken, as `place_by` does.
        let past = room.past(bytes);
        if room.line.first(own.turn)?
            && past.is_none()
            && let Ok(place) = Self::place(room, bytes, true)
        {
            return Poll::Ready(Ok(place));
        }
        if now >= until {
            return Poll::Ready(Err(past.unwrap_or(Refusal::Full {
                limit: room.applications.load(Ordering::Acquire),
            })));
        }
        Poll::Pending
    }

    /// A wire record's place, or `Pending` while the queue has no room for its `bytes`: each event
    /// that may make some then wakes `waker`, its link's, to look again. A link waits outside the
    /// calls' line, so that no call holds back the record that finds a leader (QB.1). A record that
    /// would wait is refused with the owner's reason once it ended, and `TooLarge` past the queue's
    /// whole bound, which no bytes given back make room for.
    pub(super) fn poll_record(
        room: &Arc<Self>,
        bytes: usize,
        waker: &Waker,
    ) -> Poll<Result<Reservation, Refusal>> {
        if let Some(place) = Self::record_place(room, bytes) {
            return Poll::Ready(Ok(place));
        }
        if let Err(refusal) = room.line.listen(waker) {
            return Poll::Ready(Err(refusal));
        }
        if let Some(reason) = room.line.ending.reason() {
            return Poll::Ready(Err(reason));
        }
        let queued = room.queued.load(Ordering::Acquire);
        if let Err(refusal) = api::bound("replica command queue bytes", bytes, queued) {
            return Poll::Ready(Err(refusal));
        }
        match Self::record_place(room, bytes) {
            Some(place) => Poll::Ready(Ok(place)),
            None => Poll::Pending,
        }
    }

    /// A wire record's place if there is one now, looked at before it is taken as a call's is
    /// ([`Room::place_by`]): a place taken in part and given back would wake the links that wait,
    /// and one that looks again at each wake would look without end.
    pub(super) fn record_place(room: &Arc<Self>, bytes: usize) -> Option<Reservation> {
        let free = room.commands.load(Ordering::Acquire)
            < room.command_bound.load(Ordering::Acquire)
            && room.admitted.load(Ordering::Acquire).saturating_add(bytes)
                <= room.queued.load(Ordering::Acquire);
        if !free {
            return None;
        }
        Self::place(room, bytes, false).ok()
    }

    /// A place in the command queue for an input of `bytes`, a call's (`call`) or another's, or the
    /// refusal naming the bound it is past. Calls leave room for a wire record, the one that finds
    /// a leader above all: the last place, and the queue's bytes past the calls' bound (QB.1).
    pub(super) fn place(
        room: &Arc<Self>,
        bytes: usize,
        call: bool,
    ) -> Result<Reservation, Refusal> {
        let limit = room.queued.load(Ordering::Acquire);
        let application_limit = room.applications.load(Ordering::Acquire);
        let alone = room.alone.load(Ordering::Acquire);
        let command_limit = room.command_bound.load(Ordering::Acquire);
        // Built before any refusal below, so that dropping it gives back what it took.
        let mut reservation = Reservation::none(room);
        // Every input takes a place in the channel, held to the inputs' bound (lane constants-20); a
        // call never the last, which stays a wire record's.
        let places = if call {
            command_limit.saturating_sub(1)
        } else {
            command_limit
        };
        room.commands
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(1).filter(|next| *next <= places)
            })
            .map_err(|_| Refusal::Full {
                limit: command_limit,
            })?;
        reservation.slot = true;
        // A call's bytes are held to the calls' bound on their own: the wire records queued beside
        // it are the rest of the queue's, not the calls'.
        if call {
            room.called
                .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                    within(held, bytes, application_limit, alone)
                })
                .map_err(|_| Refusal::Full {
                    limit: application_limit,
                })?;
            reservation.called = bytes;
        }
        room.admitted
            .try_update(Ordering::AcqRel, Ordering::Acquire, |charged| {
                charged.checked_add(bytes).filter(|next| *next <= limit)
            })
            .map_err(|charged| match charged.checked_add(bytes) {
                Some(next) => api::bound("replica command queue bytes", next, limit)
                    .err()
                    .unwrap_or(Refusal::Full { limit }),
                None => Refusal::Full { limit },
            })?;
        reservation.bytes = bytes;
        // Counted last, so that a place refused was never counted, and before its sender has the
        // place to send it by, so that the owner never begins one that is not.
        if !call {
            room.records.fetch_add(1, Ordering::AcqRel);
            reservation.record = true;
        }
        Ok(reservation)
    }
}

/// What an input holds of the queue's room, given back as it drops.
pub(super) struct Reservation {
    room: Arc<Room>,
    /// An input's place in the command queue's channel (`Room::commands`), given back once the
    /// owner takes it or it is dropped untaken (QB.1, lane constants-20).
    slot: bool,
    /// Counted in `Room::records`, until the owner begins its input or it is dropped unbegun.
    record: bool,
    pub(super) bytes: usize,
    /// An application call's bytes in `called`, given back with it.
    pub(super) called: usize,
    /// A write's bytes held on the memory budget ([`Room::submit_by`], lane perf-A21) and
    /// counted in `charged`: given back with the rest, whether the write applied or was refused.
    charge: Option<crate::memory::Charge>,
}
impl Reservation {
    /// One that holds nothing: of work the owner began itself, which came through no queue.
    pub(super) fn none(room: &Arc<Room>) -> Self {
        Self {
            room: Arc::clone(room),
            slot: false,
            record: false,
            bytes: 0,
            called: 0,
            charge: None,
        }
    }
    /// With the charge its write's `bytes` hold on the memory budget.
    fn charged(mut self, charge: crate::memory::Charge, bytes: usize) -> Self {
        self.room.charged.fetch_add(bytes, Ordering::AcqRel);
        self.charge = Some(charge);
        self
    }
    /// The owner took its input from the channel: its place there is free, its bytes still held.
    pub(super) fn taken(&mut self) {
        if std::mem::take(&mut self.slot) {
            self.room.commands.fetch_sub(1, Ordering::SeqCst);
            self.room.line.room_came();
        }
    }
    /// The owner begins its input: no apply stops for it any more. Not where it leaves the channel,
    /// as the owner may put it behind others it holds (QB.2's pause, a batch drained ahead of it),
    /// where it waits as before.
    pub(super) fn begun(&mut self) {
        if std::mem::take(&mut self.record) {
            self.room.records.fetch_sub(1, Ordering::AcqRel);
        }
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.taken();
        self.begun();
        self.room.admitted.fetch_sub(self.bytes, Ordering::SeqCst);
        self.room.called.fetch_sub(self.called, Ordering::SeqCst);
        if let Some(charge) = self.charge.take() {
            let bytes = usize::try_from(charge.bytes()).unwrap_or(usize::MAX);
            self.room.charged.fetch_sub(bytes, Ordering::AcqRel);
        }
        self.room.line.room_came();
    }
}
/// The calls waiting for the command queue's room ([`Room::place_by`] for a thread,
/// [`Room::poll_call`] for a session's task; QB.1, lane perf-A26), first come, first served: one entry
/// a waiting caller, gone by that caller's deadline. Only the first looks for room, woken by each event
/// that may make some (a place given back, bytes given back, the bounds learned again), and the next is
/// woken as the first leaves, so an event wakes one caller however many wait.
pub(super) struct Line {
    /// The calls in line: read without the lock by what makes room, so that room made with none
    /// waiting takes no lock.
    pub(super) waiting: AtomicUsize,
    turns: Mutex<Turns>,
    /// The wakers of the peer links that wait with a record ([`Room::poll_record`]), each link's
    /// once: no more than the links the host keeps.
    links: Mutex<Vec<Waker>>,
    /// How many `links` holds: read without the lock by what makes room, as `waiting` is.
    linked: AtomicUsize,
    /// The owner's end: its reason, which every call in line is refused with, and every call that
    /// waits for the memory budget's room ([`Room::submit_by`], lane perf-A28).
    pub(super) ending: crate::memory::Ending,
}
struct Turns {
    /// Each waiting caller by its turn, the first in line first.
    line: std::collections::BTreeMap<u64, Caller>,
    next: u64,
}
/// Who stands in line: a thread on its bell, or a session's task by its waker.
enum Caller {
    Thread(Arc<Bell>),
    /// Its deadline passes on the owner's clock, whose tick wakes it ([`Line::overdue`]).
    Task {
        waker: Waker,
        until: Instant,
    },
}
impl Caller {
    /// Rings a thread's bell. A task's waker is the caller's to wake, once it let go of the line's
    /// lock: it may hold its task's last reference, whose end drops the task's turn, which takes
    /// that lock.
    fn call(&self) -> Option<Waker> {
        match self {
            Self::Thread(bell) => {
                bell.ring();
                None
            }
            Self::Task { waker, .. } => Some(waker.clone()),
        }
    }
}
impl Line {
    fn new() -> Self {
        Self {
            waiting: AtomicUsize::new(0),
            turns: Mutex::new(Turns {
                line: std::collections::BTreeMap::new(),
                next: 0,
            }),
            links: Mutex::new(Vec::new()),
            linked: AtomicUsize::new(0),
            ending: crate::memory::Ending::new(),
        }
    }
    /// The queue's room moved, by a sequentially consistent change made before this: every link that
    /// waits and the first call in line look again. Pairs with the fences of [`Line::listen`] and
    /// [`Line::join`] (C++ [atomics.order], the single total order): either this sees the link or the
    /// call that came to wait, or its look sees the room.
    pub(super) fn room_came(&self) {
        if self.linked.load(Ordering::SeqCst) != 0 {
            self.wake_links();
        }
        if self.waiting.load(Ordering::SeqCst) == 0 {
            return;
        }
        // A poisoned line is heard by its own calls, each of whose looks fails on the poison.
        let task = match self.turns.lock() {
            Ok(turns) => turns.line.values().next().and_then(Caller::call),
            Err(_) => None,
        };
        if let Some(task) = task {
            task.wake();
        }
    }
    /// Wakes each task in line whose deadline `now`, the owner's clock, is past. A thread's wait ends
    /// on its own.
    pub(super) fn overdue(&self, now: Instant) {
        if self.waiting.load(Ordering::SeqCst) != 0 {
            self.rouse(|caller| matches!(caller, Caller::Task { until, .. } if *until <= now));
        }
    }
    /// Wakes each caller in line that is `called`.
    fn rouse(&self, called: impl Fn(&Caller) -> bool) {
        let Ok(turns) = self.turns.lock() else {
            return;
        };
        let tasks: Vec<Waker> = turns
            .line
            .values()
            .filter(|caller| called(caller))
            .filter_map(Caller::call)
            .collect();
        drop(turns);
        for task in tasks {
            task.wake();
        }
    }
    /// `waker` is woken at the next event that may make room.
    fn listen(&self, waker: &Waker) -> Result<(), Refusal> {
        let mut links = locked(&self.links)?;
        if !links.iter().any(|link| link.will_wake(waker)) {
            links.push(waker.clone());
        }
        self.linked.store(links.len(), Ordering::SeqCst);
        drop(links);
        fence(Ordering::SeqCst);
        Ok(())
    }
    fn wake_links(&self) {
        // Poisoned links are heard by the links themselves, each of whose looks fails on the poison.
        let Ok(mut links) = self.links.lock() else {
            return;
        };
        let woken = std::mem::take(&mut *links);
        self.linked.store(0, Ordering::SeqCst);
        drop(links);
        for link in woken {
            link.wake();
        }
    }
    /// A thread's call joins the line, last.
    fn join(&self) -> Result<Turn<'_>, Refusal> {
        let bell = Bell::new();
        let turn = self.enter(Caller::Thread(Arc::clone(&bell)))?;
        Ok(Turn {
            line: self,
            turn,
            bell,
        })
    }
    /// `caller` joins the line, last: its turn. The room is looked at after this and never before, by
    /// the fence's pairing with [`Line::room_came`].
    fn enter(&self, caller: Caller) -> Result<u64, Refusal> {
        let mut turns = locked(&self.turns)?;
        let turn = turns.next;
        turns.next = turn
            .checked_add(1)
            .ok_or_else(|| unavailable("the queue's line ran out of turns"))?;
        turns.line.insert(turn, caller);
        self.waiting.fetch_add(1, Ordering::SeqCst);
        drop(turns);
        fence(Ordering::SeqCst);
        Ok(turn)
    }
    /// Whether `turn` is the first in line, or the owner's reason once it ended.
    fn first(&self, turn: u64) -> Result<bool, Refusal> {
        let turns = locked(&self.turns)?;
        match self.ending.reason() {
            Some(reason) => Err(reason),
            None => Ok(turns.line.keys().next() == Some(&turn)),
        }
    }
    /// The caller of `turn` leaves the line, and the first behind it looks.
    fn leave(&self, turn: u64) {
        let Ok(mut turns) = self.turns.lock() else {
            return;
        };
        let left = match turns.line.remove(&turn) {
            Some(Caller::Task { waker, .. }) => Some(waker),
            Some(Caller::Thread(_)) | None => None,
        };
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        let first = turns.line.values().next().and_then(Caller::call);
        drop(turns);
        drop(left);
        if let Some(first) = first {
            first.wake();
        }
    }
    /// The owner ended: every link that waits, every call in line, each that waits for the memory
    /// budget's room, and each that comes after, is refused with `reason`.
    pub(super) fn end(&self, reason: &Refusal) {
        self.ending.end(reason);
        self.wake_links();
        self.rouse(|_| true);
    }
}
/// A thread's turn in the line; it leaves the line as this drops, and the first behind it looks. Kept
/// by a call with its place until it sent what the place is for, so that calls come to the owner in
/// the order they stood in line.
pub(super) struct Turn<'a> {
    line: &'a Line,
    turn: u64,
    bell: Arc<Bell>,
}
impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.line.leave(self.turn);
    }
}
/// A task's turn in the line, as a thread's [`Turn`] is: its waiter holds it between looks, so it owns
/// the room it waits for.
pub(super) struct TaskTurn {
    room: Arc<Room>,
    turn: u64,
}
impl TaskTurn {
    /// A task's call joins the line, last, to be woken by `waker`.
    fn join(room: &Arc<Room>, waker: &Waker, until: Instant) -> Result<Self, Refusal> {
        let turn = room.line.enter(Caller::Task {
            waker: waker.clone(),
            until,
        })?;
        Ok(Self {
            room: Arc::clone(room),
            turn,
        })
    }
    /// The task is woken by `waker` from here on, and overdue at `until`. What came before this is
    /// seen by the look after it, as both took the line's lock.
    fn wakes(&self, waker: &Waker, until: Instant) -> Result<(), Refusal> {
        let mut turns = locked(&self.room.line.turns)?;
        let before = match turns.line.get_mut(&self.turn) {
            Some(Caller::Task {
                waker: kept,
                until: deadline,
            }) => {
                *deadline = until;
                if kept.will_wake(waker) {
                    None
                } else {
                    Some(std::mem::replace(kept, waker.clone()))
                }
            }
            _ => None,
        };
        drop(turns);
        drop(before);
        Ok(())
    }
}
impl Drop for TaskTurn {
    fn drop(&mut self) {
        self.room.line.leave(self.turn);
    }
}
/// What the calls' bytes hold with `bytes` more, within their `limit`; holding none, they take one
/// call of up to `alone`, as a window that holds nothing sends one entry however large (hyper-raft's
/// `Inflights::full`): what the memory budget has room for never waits for room no one can make.
fn within(held: usize, bytes: usize, limit: usize, alone: usize) -> Option<usize> {
    let limit = if held == 0 { limit.max(alone) } else { limit };
    held.checked_add(bytes).filter(|next| *next <= limit)
}
