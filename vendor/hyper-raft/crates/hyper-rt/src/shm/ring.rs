//! Safe, `unsafe`-free bidirectional shared-memory SPSC ring channel and listener.
//!
//! All reads and writes go through [`super::os::Mapping`]'s atomic copy-out/copy-in primitives and
//! locally validated monotonic ring cursors.

use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering, fence};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use super::layout::{
    FRAME_HEADER_BYTES, FRAME_MAGIC, OFF_CLOSED_CREATOR, OFF_CLOSED_PEER, OFF_MAGIC,
    OFF_RING_BYTES, OFF_VERSION, RingOffsets, RingSide, SHM_MAGIC, SHM_VERSION, ShmError,
    frame_wire_bytes, max_payload_bytes, validate_capacity,
};
use super::os::{
    Mapping, OsListener, WakeChannel, client_handshake, client_handshake_async, connect_ctrl_async,
    connect_ctrl_blocking, create_pair, server_handshake, server_handshake_async,
};
use crate::attribution::thread_cpu_now;
use crate::error::RtError;
use crate::local::PeerIdentity;
use crate::machine::clock::shard_clock_ns;
use crate::park_cost::{Looking, ParkCost, Spending};
use crate::sync::cell::{CellRef, claim};
use crate::waker::polling_task;

/// A side's announcement that it is about to sleep on one ring's cursor, withdrawn when dropped, however
/// the wait ends (a cancelled future included). The store and the `SeqCst` fence come before the side looks
/// at the cursor again, and the peer's fence between its cursor's store and its look at the flag
/// ([`ring_if_parked`]): one of the two sees the other's (C++20 `[atomics.order]`, the fence-fence case, as in
/// [`crate::parking`]). The peer claims the announcement before it rings, so a sleep is rung once at most;
/// an announcement found claimed leaves a doorbell for `wake` to count.
struct ParkGuard<'a> {
    flag: Option<&'a AtomicU32>,
    wake: &'a WakeChannel,
}

impl<'a> ParkGuard<'a> {
    #[inline]
    fn arm(flag: Option<&'a AtomicU32>, wake: &'a WakeChannel) -> Self {
        if let Some(f) = flag {
            f.store(1, Ordering::Release);
            fence(Ordering::SeqCst);
        }
        Self { flag, wake }
    }
}

impl Drop for ParkGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.flag.is_some_and(|f| f.swap(0, Ordering::AcqRel) == 0) {
            self.wake.rang();
        }
    }
}

fn init_shm_header(mapping: &Mapping, ring_bytes: usize) {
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

fn verify_shm_header(mapping: &Mapping, expected_ring_bytes: usize) -> Result<(), ShmError> {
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

/// Server-side listener accepting cross-process [`ShmChannel`] connections on a local socket path.
#[derive(Debug)]
pub struct ShmListener {
    inner: OsListener,
    ring_bytes: usize,
    turns: Turns,
}

/// Whose turn it is to accept. The shards that share a listener take its connections one at a time, each
/// going to the shard with the fewest of its channels open, as [`crate::tcp::serve`]'s acceptor deals a
/// socket's. With every shard waiting on the one socket the kernel woke them all and the same few won: 11
/// of 18 shards held 32 channels, and the other seven slept (M5 Max, 2026-12-10).
///
/// **No lock.** An accept takes a seat and then looks whether the turn is held; one that gives the turn up, or
/// its seat, does so and then looks who is seated. Each fences between its write and its look, so whichever
/// fence comes first the later one sees the other's write ([`crate::handoff`]): no accept sleeps beside a turn
/// nobody holds. Whoever finds the turn another's wakes that one, which takes it by a compare-and-swap. A shard
/// adds its seats itself, each where no other shard writes, so none waits for another's to go in: in one chain for
/// all, a shard the scheduler stopped as it added its seat would hold up every shard behind it.
#[derive(Debug)]
struct Turns {
    /// Each shard's first seat, by its id; each seat names the shard's next.
    rows: Box<[OnceLock<Box<Seat>>]>,
    /// One past the highest shard seated yet.
    seated: AtomicUsize,
    /// The ticket of the accept that holds the turn, and watches the socket; 0 while none does.
    held: AtomicU64,
    /// Tickets given out, from 1.
    tickets: AtomicU64,
}

/// Where an accept waits for the turn: one shard's for good, and one accept's at a time. So a listener keeps as
/// many as ever waited at once, one a shard where each shard runs one accept.
#[derive(Debug)]
struct Seat {
    /// The shard's channels open of this listener (`state`), one cell for all its seats.
    open: CellRef,
    /// The ticket of the accept waiting here; 0 while none does.
    ticket: AtomicU64,
    /// The waiting accept's task.
    waiter: AtomicU64,
    next: OnceLock<Box<Seat>>,
}

impl Seat {
    fn channels(&self) -> u64 {
        self.open
            .cell()
            .map_or(0, |cell| cell.state.load(Ordering::Acquire))
    }

    /// Frees the seat for the shard's next accept.
    fn leave(&self) {
        crate::handoff::clear_waiter(&self.waiter);
        self.ticket.store(0, Ordering::Release);
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.open.release();
    }
}

impl Default for Turns {
    fn default() -> Self {
        Self {
            rows: (0..crate::registry::MAX_SHARDS)
                .map(|_| OnceLock::new())
                .collect(),
            seated: AtomicUsize::new(0),
            held: AtomicU64::new(0),
            tickets: AtomicU64::new(0),
        }
    }
}

impl Turns {
    fn seats(&self) -> impl Iterator<Item = &Seat> {
        self.rows
            .iter()
            .take(self.seated.load(Ordering::Acquire))
            .filter_map(OnceLock::get)
            .flat_map(|first| std::iter::successors(Some(first), |seat| seat.next.get()))
            .map(Box::as_ref)
    }

    /// The accept whose turn is next: its shard holds the fewest channels, and it waited longest of those.
    fn next(&self) -> Option<(&Seat, u64)> {
        self.seats()
            .map(|seat| (seat, seat.ticket.load(Ordering::Acquire)))
            .filter(|(_, ticket)| *ticket != 0)
            .min_by_key(|(seat, ticket)| (seat.channels(), *ticket))
    }

    /// Wakes the accept whose turn is next, where nobody holds the turn. The caller gave something up before.
    fn hand_on(&self) {
        fence(Ordering::SeqCst);
        if self.held.load(Ordering::Acquire) == 0
            && let Some((next, _)) = self.next()
        {
            crate::handoff::wake_waiter(&next.waiter);
        }
    }

    /// Seats an accept of `shard`'s with `ticket`, on that shard's thread: where none waits, or in a seat added
    /// behind the shard's others.
    fn sit(&self, shard: u16, ticket: u64) -> Result<&Seat, ShmError> {
        let shard = usize::from(shard);
        let Some(mut end) = self.rows.get(shard) else {
            return Err(RtError::NotOnShardThread.into());
        };
        let mut open = None;
        loop {
            while let Some(seat) = end.get() {
                let free = &seat.ticket;
                if free
                    .compare_exchange(0, ticket, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    return Ok(seat);
                }
                open = Some(seat.open);
                end = &seat.next;
            }
            let open = match open {
                Some(open) => {
                    open.retain();
                    open
                }
                None => claim(1)?,
            };
            let _ = end.set(Box::new(Seat {
                open,
                ticket: AtomicU64::new(0),
                waiter: AtomicU64::new(crate::handoff::NO_WAITER),
                next: OnceLock::new(),
            }));
            self.seated
                .fetch_max(shard.saturating_add(1), Ordering::AcqRel);
        }
    }
}

impl Drop for Turns {
    fn drop(&mut self) {
        // A seat at a time: a row's first would drop the next inside its own drop, and so on down the row.
        for row in &mut self.rows {
            let mut next = row.take();
            while let Some(mut seat) = next {
                next = seat.next.take();
            }
        }
    }
}

/// A channel's place among its shard's open ones, given back when it drops.
#[derive(Debug)]
struct Place(CellRef);

impl Place {
    fn taken(open: CellRef) -> Self {
        open.retain();
        if let Some(cell) = open.cell() {
            cell.state.fetch_add(1, Ordering::AcqRel);
        }
        Self(open)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(cell) = self.0.cell() {
            cell.state.fetch_sub(1, Ordering::AcqRel);
        }
        self.0.release();
    }
}

/// An accept's turn: waited for in its seat, then held until it drops, which hands it on.
struct Turn<'a> {
    turns: &'a Turns,
    seat: &'a Seat,
    ticket: u64,
    held: bool,
}

impl<'a> Turn<'a> {
    async fn taken(turns: &'a Turns, shard: u16) -> Result<Self, ShmError> {
        let ticket = turns
            .tickets
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        let mut turn = Self {
            turns,
            seat: turns.sit(shard, ticket)?,
            ticket,
            held: false,
        };
        std::future::poll_fn(|cx| turn.poll(cx)).await?;
        Ok(turn)
    }

    fn poll(&mut self, cx: &Context<'_>) -> Poll<Result<(), ShmError>> {
        let Some(task) = polling_task(cx.waker()) else {
            return Poll::Ready(Err(RtError::NotOnShardThread.into()));
        };
        crate::handoff::register_task(&self.seat.waiter, task.word());
        if self.turns.held.load(Ordering::Acquire) != 0 {
            return Poll::Pending;
        }
        // A channel that closed since this accept was woken may have made it another's turn.
        if let Some((next, _)) = self.turns.next().filter(|(_, next)| *next != self.ticket) {
            crate::handoff::wake_waiter(&next.waiter);
            return Poll::Pending;
        }
        let held = &self.turns.held;
        if held
            .compare_exchange(0, self.ticket, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return Poll::Pending;
        }
        self.held = true;
        self.seat.leave();
        Poll::Ready(Ok(()))
    }

    /// Whether an accept waits on a shard with fewer channels open than this one's.
    fn another_holds_fewer(&self) -> bool {
        self.turns
            .next()
            .is_some_and(|(next, _)| next.channels() < self.seat.channels())
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if self.held {
            self.turns.held.store(0, Ordering::Release);
        } else {
            self.seat.leave();
        }
        self.turns.hand_on();
    }
}

impl ShmListener {
    /// Binds a shared-memory listener at `path` where each accepted channel has `ring_bytes` bytes
    /// per direction (must be a power of two in [`super::MIN_RING_BYTES`]..=[`super::MAX_RING_BYTES`]).
    pub fn bind(path: &Path, ring_bytes: usize) -> Result<Self, ShmError> {
        let _ = validate_capacity(ring_bytes)?;
        let inner = OsListener::bind(path)?;
        Ok(Self {
            inner,
            ring_bytes,
            turns: Turns::default(),
        })
    }

    /// Blocks the calling thread until a peer connects and completes the sealed-SHM handshake.
    pub fn accept_blocking(&self) -> Result<ShmChannel, ShmError> {
        let ctrl = self.inner.accept_blocking()?;
        let ring_bytes = self.ring_bytes;
        let (mapping, wake) =
            server_handshake(ctrl, ring_bytes, |m| init_shm_header(m, ring_bytes))?;
        Ok(ShmChannel::from_parts(
            mapping,
            wake,
            RingSide::Creator,
            ring_bytes,
        ))
    }

    /// Awaits a peer connection on the current `hyper-rt` shard and completes the sealed-SHM handshake. Of the
    /// shards accepting at once, the one with the fewest channels of this listener open takes the next.
    pub async fn accept(&self) -> Result<ShmChannel, ShmError> {
        let shard = crate::registry::with_current(|ctx| ctx.id).unwrap_or(u16::MAX);
        let (ctrl, place) = 'turns: loop {
            let turn = Turn::taken(&self.turns, shard).await?;
            loop {
                // An accept seated as this one took the turn, or a channel that closed since, leaves another
                // shard with fewer: the connection stays pending for it.
                if turn.another_holds_fewer() {
                    break;
                }
                if let Some(ctrl) = self.inner.accept_nonblock()? {
                    break 'turns (ctrl, Place::taken(turn.seat.open));
                }
                crate::readiness::readable(self.inner.raw_fd()).await?;
            }
        };
        let ring_bytes = self.ring_bytes;
        let (mapping, wake) =
            server_handshake_async(ctrl, ring_bytes, |m| init_shm_header(m, ring_bytes)).await?;
        let mut channel = ShmChannel::from_parts(mapping, wake, RingSide::Creator, ring_bytes);
        channel.place = Some(place);
        Ok(channel)
    }
}

/// What a side's waits for its peer cost it, in CPU, and so whether it looks at the ring before it sleeps.
///
/// A sleep costs its own (the call that sleeps and the switches out and back) and the doorbell that ends it,
/// which the peer pays and this side prices by its own; both are measured where they happen. A look lasts as
/// long at most, so a look and then a sleep spend at most twice the CPU of the better of the two, whenever the
/// peer answers, and a side that goes by its last waits does better (Karlin, Li, Manasse, Owicki, "Empirical
/// studies of competitive spinning for a shared-memory multiprocessor", SOSP 1991): it looks while looking pays
/// ([`Looking`], the rule of a shard's own looks too).
///
/// What a look finds depends on the peer being awake, and a peer asleep answers later by its own wake. Judged
/// by that, two sides once asleep would each find the other too slow to look for, for good. So a wait slept
/// through is judged by how long the peer, awake, had what it answered ([`Costs::woke`]), and a side whose peer
/// says it sleeps at once does the same.
#[derive(Debug)]
struct Costs {
    sleep: ParkCost,
    bell: ParkCost,
    /// Whether looking first has paid.
    looking: Looking,
    /// When this side's last sleep ended, by the host's clock ([`shard_clock_ns`]).
    awake_ns: u64,
    /// Whether it last told its peer that it sleeps at once.
    told: bool,
}

impl Default for Costs {
    fn default() -> Self {
        Self {
            sleep: ParkCost::new(),
            bell: ParkCost::new(),
            looking: Looking::new(),
            awake_ns: 0,
            told: false,
        }
    }
}

/// Runs `call` and, where one is due, adds the CPU it cost this thread to `cost`.
fn charged<T>(cost: &mut ParkCost, call: impl FnOnce() -> T) -> T {
    if !cost.due() {
        return call();
    }
    let before = thread_cpu_now();
    let done = call();
    if let (Some(before), Some(after)) = (before, thread_cpu_now()) {
        cost.record(after.saturating_sub(before));
    }
    done
}

/// A wait for the peer's next move that a look did not answer, to be slept through.
#[derive(Clone, Copy, Debug)]
struct Wait {
    /// When it began, by the host's clock.
    began_ns: u64,
    /// What sleeping through it costs, the doorbell included; `None` before the first sleep, such a wait being
    /// slept through at once.
    sleep: Option<u64>,
}

/// What a side says of the last time it rang its peer ([`super::layout::SaidOffsets`]).
#[derive(Clone, Copy, Debug)]
struct Rang {
    at_ns: u64,
    awake_ns: u64,
}

impl Costs {
    /// What a sleep costs, the doorbell that ends it included, where its own share is `own`.
    fn with_bell(&self, own: u64) -> u64 {
        own.saturating_add(self.bell.mean_ns().unwrap_or(0))
    }

    /// A wait answered `after` its start, where a look saves a sleep and lasts as long as one costs.
    fn answered(&mut self, sleep: u64, after: u64) {
        self.looking.answered(sleep, sleep, after);
    }

    /// A sleep through `wait` ended. A peer that `rang` since it began had this side's last move in hand from
    /// when it was awake: an answer it took that long over, awake, is what a look would have waited for.
    fn woke(&mut self, wait: Wait, rang: Rang) {
        self.awake_ns = shard_clock_ns();
        if let Some(lasts) = wait.sleep.and_then(|sleep| self.looking.lasts_ns(sleep))
            && rang.at_ns >= wait.began_ns
        {
            let in_hand = wait.began_ns.max(rang.awake_ns);
            self.answered(lasts, rang.at_ns.saturating_sub(in_hand));
        }
    }
}

/// Local validated shadow cursors and ring offsets, kept separate from [`Mapping`] and
/// [`WakeChannel`] so a [`ParkGuard`] borrowing `&Mapping` stays live across rechecks and awaits.
#[derive(Debug)]
struct RingState {
    side: RingSide,
    ring_bytes: usize,
    tx: RingOffsets,
    rx: RingOffsets,
    /// Local shadow of outbound write cursor (monotonically non-decreasing).
    tx_tail: u64,
    /// Last validated outbound peer read cursor (monotonically non-decreasing).
    tx_peer_head: u64,
    /// Local shadow of inbound read cursor (monotonically non-decreasing).
    rx_head: u64,
    /// Last validated inbound peer write cursor (monotonically non-decreasing).
    rx_peer_tail: u64,
    closed: bool,
}

/// Bidirectional cross-process shared-memory SPSC ring channel.
///
/// Every read atomically copies frame headers and payloads into caller-owned buffers before any
/// validation or parsing, and every peer head/tail cursor is bounds- and monotonicity-checked
/// against locally cached shadow cursors.
#[derive(Debug)]
pub struct ShmChannel {
    mapping: Mapping,
    wake: WakeChannel,
    state: RingState,
    costs: Costs,
    /// Its place among the open channels of the shard that accepted it.
    place: Option<Place>,
}

impl Drop for ShmChannel {
    fn drop(&mut self) {
        self.close();
    }
}

impl RingState {
    fn new(side: RingSide, ring_bytes: usize) -> Self {
        Self {
            side,
            ring_bytes,
            tx: side.tx_offsets(ring_bytes),
            rx: side.rx_offsets(ring_bytes),
            tx_tail: 0,
            tx_peer_head: 0,
            rx_head: 0,
            rx_peer_tail: 0,
            closed: false,
        }
    }

    const fn max_message_bytes(&self) -> usize {
        max_payload_bytes(self.ring_bytes)
    }

    /// Whether the peer wrote since this side last looked, or closed.
    fn arrived(&self, mapping: &Mapping) -> bool {
        mapping
            .atomic_u64(self.rx.tail)
            .is_some_and(|tail| tail.load(Ordering::Relaxed) != self.rx_head)
            || self.peer_closed(mapping)
    }

    /// Whether the peer read since this side last looked, or closed.
    fn drained(&self, mapping: &Mapping) -> bool {
        mapping
            .atomic_u64(self.tx.head)
            .is_some_and(|head| head.load(Ordering::Relaxed) != self.tx_peer_head)
            || self.peer_closed(mapping)
    }

    /// Rings the peer if it announced a sleep at `parked`, on the cursor this side just moved, claiming the
    /// announcement: a peer that is awake, or that another ring already wakes, costs a fence and a load.
    #[inline]
    fn ring_if_parked(
        &self,
        mapping: &Mapping,
        wake: &WakeChannel,
        costs: &mut Costs,
        parked: usize,
    ) {
        fence(Ordering::SeqCst);
        if mapping
            .atomic_u32(parked)
            .is_some_and(|f| f.load(Ordering::Relaxed) != 0 && f.swap(0, Ordering::AcqRel) != 0)
        {
            let says = self.side.own_says();
            for (offset, ns) in [
                (says.awake_ns, costs.awake_ns),
                (says.rang_ns, shard_clock_ns()),
            ] {
                if let Some(word) = mapping.atomic_u64(offset) {
                    word.store(ns, Ordering::Release);
                }
            }
            charged(&mut costs.bell, || wake.wake());
        }
    }

    /// What the peer says of its last ring of this side.
    fn rang(&self, mapping: &Mapping) -> Rang {
        let says = self.side.peer_says();
        let said = |offset| {
            mapping
                .atomic_u64(offset)
                .map_or(0, |word| word.load(Ordering::Acquire))
        };
        Rang {
            at_ns: said(says.rang_ns),
            awake_ns: said(says.awake_ns),
        }
    }

    /// Whether to look at the ring before a sleep: while looking has earned one ([`Costs`]), of which the peer
    /// is told when it changes, and not for a peer that says it sleeps at once.
    fn looks(&self, mapping: &Mapping, costs: &mut Costs) -> bool {
        let sleeps = !costs.looking.pays();
        if costs.told != sleeps {
            costs.told = sleeps;
            if let Some(own) = mapping.atomic_u32(self.side.own_says().sleeps) {
                own.store(u32::from(sleeps), Ordering::Relaxed);
            }
        }
        !sleeps
            && mapping
                .atomic_u32(self.side.peer_says().sleeps)
                .is_none_or(|peer| peer.load(Ordering::Relaxed) == 0)
    }

    /// Looks for `moved` before this thread sleeps: the wait to sleep through, or `None` where it found it.
    fn look_blocking(
        &self,
        mapping: &Mapping,
        costs: &mut Costs,
        moved: impl Fn() -> bool,
    ) -> Option<Wait> {
        let began_ns = shard_clock_ns();
        let sleep = costs.sleep.mean_ns().map(|own| costs.with_bell(own));
        if let Some(window) = sleep
            && self.looks(mapping, costs)
            && let Some(spending) = Spending::since(began_ns)
        {
            let (mut now, mut looked) = (began_ns, 0);
            while looked < window {
                if moved() {
                    costs.answered(window, looked);
                    return None;
                }
                std::hint::spin_loop();
                now = shard_clock_ns();
                looked = spending.by(now);
            }
            costs.looking.ran_out(now.saturating_sub(began_ns));
        }
        Some(Wait { began_ns, sleep })
    }

    /// The same look from a task, its sleep the shard's park, whose cost the shard measures. Whatever else
    /// wants the shard goes first, each turn and before a look that finds something too, so a ring that is
    /// never empty for long holds the shard no longer than any task that yields where it is asked to. No look
    /// off a shard.
    async fn look_on_shard(
        &self,
        mapping: &Mapping,
        costs: &mut Costs,
        moved: impl Fn() -> bool,
    ) -> Option<Wait> {
        let turn = || {
            crate::registry::with_current(|ctx| {
                let park = Some(ctx.blocking_cost.get()).filter(|cost| *cost > 0);
                (ctx.wanted(), ctx.now_ns(), park)
            })
        };
        let mut lasted_ns = 0;
        let mut sleep = None;
        if let Some((mut wanted, began, Some(own))) = turn() {
            let window = costs.with_bell(own);
            sleep = Some(window);
            if self.looks(mapping, costs)
                && let Some(spending) = Spending::since(began)
            {
                let mut looked = 0;
                while looked < window {
                    if wanted {
                        crate::futures::yield_now().await;
                    }
                    if moved() {
                        costs.answered(window, looked);
                        return None;
                    }
                    std::hint::spin_loop();
                    let Some((again, now, _)) = turn() else {
                        break;
                    };
                    wanted = again;
                    looked = spending.by(now);
                    lasted_ns = now.saturating_sub(began);
                }
                costs.looking.ran_out(lasted_ns);
            }
        }
        Some(Wait {
            began_ns: shard_clock_ns().saturating_sub(lasted_ns),
            sleep,
        })
    }

    fn peer_closed(&self, mapping: &Mapping) -> bool {
        mapping
            .atomic_u32(self.side.peer_closed_offset())
            .is_some_and(|flag| flag.load(Ordering::Acquire) != 0)
    }

    fn load_validated_tx_peer_head(&mut self, mapping: &Mapping) -> Result<u64, ShmError> {
        let head = mapping
            .atomic_u64(self.tx.head)
            .ok_or(ShmError::InvalidHeader)?
            .load(Ordering::Acquire);
        let cap = u64::try_from(self.ring_bytes).map_err(|_| ShmError::CorruptIndex)?;
        if head < self.tx_peer_head
            || head > self.tx_tail
            || self.tx_tail.saturating_sub(head) > cap
        {
            return Err(ShmError::CorruptIndex);
        }
        self.tx_peer_head = head;
        Ok(head)
    }

    fn load_validated_rx_peer_tail(&mut self, mapping: &Mapping) -> Result<u64, ShmError> {
        let tail = mapping
            .atomic_u64(self.rx.tail)
            .ok_or(ShmError::InvalidHeader)?
            .load(Ordering::Acquire);
        let cap = u64::try_from(self.ring_bytes).map_err(|_| ShmError::CorruptIndex)?;
        if tail < self.rx_peer_tail
            || tail < self.rx_head
            || tail.saturating_sub(self.rx_head) > cap
        {
            return Err(ShmError::CorruptIndex);
        }
        self.rx_peer_tail = tail;
        Ok(tail)
    }

    fn copy_ring_write(
        &self,
        mapping: &Mapping,
        base: usize,
        cursor: u64,
        src: &[u8],
    ) -> Result<(), ShmError> {
        let mask = self.ring_bytes.saturating_sub(1);
        let start = usize::try_from(cursor & u64::try_from(mask).unwrap_or(0))
            .map_err(|_| ShmError::CorruptIndex)?;
        let first_len = self.ring_bytes.saturating_sub(start).min(src.len());
        let first = src.get(..first_len).ok_or(ShmError::CorruptIndex)?;
        if !mapping.copy_to_shm(base.saturating_add(start), first) {
            return Err(ShmError::CorruptIndex);
        }
        let rest_len = src.len().saturating_sub(first_len);
        if rest_len > 0 {
            let rest = src.get(first_len..).ok_or(ShmError::CorruptIndex)?;
            if !mapping.copy_to_shm(base, rest) {
                return Err(ShmError::CorruptIndex);
            }
        }
        Ok(())
    }

    fn copy_ring_read(
        &self,
        mapping: &Mapping,
        base: usize,
        cursor: u64,
        dst: &mut [u8],
    ) -> Result<(), ShmError> {
        let mask = self.ring_bytes.saturating_sub(1);
        let start = usize::try_from(cursor & u64::try_from(mask).unwrap_or(0))
            .map_err(|_| ShmError::CorruptIndex)?;
        let first_len = self.ring_bytes.saturating_sub(start).min(dst.len());
        let first = dst.get_mut(..first_len).ok_or(ShmError::CorruptIndex)?;
        if !mapping.copy_from_shm(base.saturating_add(start), first) {
            return Err(ShmError::CorruptIndex);
        }
        let rest_len = dst.len().saturating_sub(first_len);
        if rest_len > 0 {
            let rest = dst.get_mut(first_len..).ok_or(ShmError::CorruptIndex)?;
            if !mapping.copy_from_shm(base, rest) {
                return Err(ShmError::CorruptIndex);
            }
        }
        Ok(())
    }

    fn try_send(
        &mut self,
        mapping: &Mapping,
        wake: &WakeChannel,
        costs: &mut Costs,
        payload: &[u8],
    ) -> Result<(), ShmError> {
        if self.closed || self.peer_closed(mapping) {
            return Err(ShmError::PeerDisconnected);
        }
        let max = self.max_message_bytes();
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
        let head = self.load_validated_tx_peer_head(mapping)?;
        let used = usize::try_from(self.tx_tail.saturating_sub(head))
            .map_err(|_| ShmError::CorruptIndex)?;
        let free = self.ring_bytes.saturating_sub(used);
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
        self.copy_ring_write(mapping, self.tx.data, cursor, &hdr)?;
        let payload_cursor = cursor.saturating_add(u64::try_from(FRAME_HEADER_BYTES).unwrap_or(8));
        self.copy_ring_write(mapping, self.tx.data, payload_cursor, payload)?;

        let new_tail = cursor
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.tx_tail = new_tail;
        mapping
            .atomic_u64(self.tx.tail)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_tail, Ordering::Release);
        self.ring_if_parked(mapping, wake, costs, self.tx.cons_parked);
        Ok(())
    }

    fn peek_next_frame(&mut self, mapping: &Mapping) -> Result<Option<(usize, usize)>, ShmError> {
        let tail = self.load_validated_rx_peer_tail(mapping)?;
        let available = usize::try_from(tail.saturating_sub(self.rx_head))
            .map_err(|_| ShmError::CorruptIndex)?;
        if available == 0 {
            return Ok(None);
        }
        if available < FRAME_HEADER_BYTES {
            return Err(ShmError::CorruptFrame);
        }
        // Copy-out-before-parse: copy 8-byte header into private stack array first.
        let mut hdr = [0u8; FRAME_HEADER_BYTES];
        self.copy_ring_read(mapping, self.rx.data, self.rx_head, &mut hdr)?;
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
        if magic != FRAME_MAGIC || payload_len > self.max_message_bytes() {
            return Err(ShmError::CorruptFrame);
        }
        let wire_bytes = frame_wire_bytes(payload_len).ok_or(ShmError::CorruptFrame)?;
        if wire_bytes > available {
            return Err(ShmError::CorruptFrame);
        }
        Ok(Some((payload_len, wire_bytes)))
    }

    fn try_recv_into(
        &mut self,
        mapping: &Mapping,
        wake: &WakeChannel,
        costs: &mut Costs,
        dst: &mut [u8],
    ) -> Result<Option<usize>, ShmError> {
        let Some((payload_len, wire_bytes)) = self.peek_next_frame(mapping)? else {
            if self.peer_closed(mapping) {
                return Err(ShmError::PeerDisconnected);
            }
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
        self.copy_ring_read(mapping, self.rx.data, payload_cursor, slice)?;

        let new_head = self
            .rx_head
            .checked_add(u64::try_from(wire_bytes).map_err(|_| ShmError::CorruptIndex)?)
            .ok_or(ShmError::CorruptIndex)?;
        self.rx_head = new_head;
        mapping
            .atomic_u64(self.rx.head)
            .ok_or(ShmError::InvalidHeader)?
            .store(new_head, Ordering::Release);
        self.ring_if_parked(mapping, wake, costs, self.rx.prod_parked);
        Ok(Some(payload_len))
    }
}

impl ShmChannel {
    fn from_parts(mapping: Mapping, wake: WakeChannel, side: RingSide, ring_bytes: usize) -> Self {
        Self {
            mapping,
            wake,
            state: RingState::new(side, ring_bytes),
            costs: Costs::default(),
            place: None,
        }
    }

    /// Creates a connected bidirectional pair with `ring_bytes` bytes per direction.
    pub fn pair(ring_bytes: usize) -> Result<(Self, Self), ShmError> {
        let _ = validate_capacity(ring_bytes)?;
        let ((map_a, wake_a), (map_b, wake_b)) =
            create_pair(ring_bytes, |m| init_shm_header(m, ring_bytes))?;
        verify_shm_header(&map_b, ring_bytes)?;
        Ok((
            Self::from_parts(map_a, wake_a, RingSide::Creator, ring_bytes),
            Self::from_parts(map_b, wake_b, RingSide::Peer, ring_bytes),
        ))
    }

    /// Connects to a [`ShmListener`] bound at `path` (blocking thread API).
    pub fn connect_blocking(path: &Path) -> Result<Self, ShmError> {
        let ctrl = connect_ctrl_blocking(path)?;
        let (mapping, wake, ring_bytes) = client_handshake(ctrl)?;
        verify_shm_header(&mapping, ring_bytes)?;
        Ok(Self::from_parts(mapping, wake, RingSide::Peer, ring_bytes))
    }

    /// Connects to a [`ShmListener`] bound at `path` on the current `hyper-rt` shard.
    pub async fn connect(path: &Path) -> Result<Self, ShmError> {
        let ctrl = connect_ctrl_async(path).await?;
        let (mapping, wake, ring_bytes) = client_handshake_async(ctrl).await?;
        verify_shm_header(&mapping, ring_bytes)?;
        Ok(Self::from_parts(mapping, wake, RingSide::Peer, ring_bytes))
    }

    /// Per-direction ring byte capacity.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.state.ring_bytes
    }

    /// Maximum single-frame payload size in bytes accepted by [`Self::try_send`] / [`Self::send`].
    #[must_use]
    pub const fn max_message_bytes(&self) -> usize {
        self.state.max_message_bytes()
    }

    /// Kernel-verified identity of the connected peer process.
    pub fn peer_identity(&self) -> Result<PeerIdentity, ShmError> {
        self.wake.peer_identity()
    }

    /// Explicitly closes this endpoint, publishing the closed bit and waking a parked peer.
    pub fn close(&mut self) {
        if self.state.closed {
            return;
        }
        self.state.closed = true;
        if let Some(flag) = self.mapping.atomic_u32(self.state.side.own_closed_offset()) {
            flag.store(1, Ordering::Release);
        }
        fence(Ordering::SeqCst);
        self.wake.wake();
        self.wake.shutdown();
    }

    /// Attempts to enqueue one framed message without blocking.
    ///
    /// Returns `Ok(())` on success, `Err(ShmError::WouldBlock)` when the ring lacks space,
    /// `Err(ShmError::PeerDisconnected)` if the peer closed, or `Err(ShmError::CorruptIndex)` if
    /// the peer corrupted its shared head cursor.
    pub fn try_send(&mut self, payload: &[u8]) -> Result<(), ShmError> {
        self.state
            .try_send(&self.mapping, &self.wake, &mut self.costs, payload)
    }

    /// Sends one framed message, parking in the OS kernel (`0%` idle CPU) when the ring is full.
    pub fn send_blocking(
        &mut self,
        payload: &[u8],
        timeout: Option<Duration>,
    ) -> Result<(), ShmError> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        loop {
            match self.try_send(payload) {
                Ok(()) => return Ok(()),
                Err(ShmError::WouldBlock) => {}
                Err(e) => return Err(e),
            }
            let drained = || self.state.drained(&self.mapping);
            let Some(wait) = self
                .state
                .look_blocking(&self.mapping, &mut self.costs, drained)
            else {
                continue;
            };
            let _guard = ParkGuard::arm(
                self.mapping.atomic_u32(self.state.tx.prod_parked),
                &self.wake,
            );
            let retry = self
                .state
                .try_send(&self.mapping, &self.wake, &mut self.costs, payload);
            if !matches!(retry, Err(ShmError::WouldBlock)) {
                return retry;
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
            let rung = charged(&mut self.costs.sleep, || self.wake.wait_blocking(rem))?;
            self.costs.woke(wait, self.state.rang(&self.mapping));
            if !rung {
                return Err(ShmError::WouldBlock);
            }
        }
    }

    /// Sends one framed message on the current `hyper-rt` shard, parking via the shard's driver
    /// (`0%` idle CPU) when the ring is full.
    pub async fn send(&mut self, payload: &[u8]) -> Result<(), ShmError> {
        loop {
            match self.try_send(payload) {
                Ok(()) => return Ok(()),
                Err(ShmError::WouldBlock) => {}
                Err(e) => return Err(e),
            }
            let drained = || self.state.drained(&self.mapping);
            let Some(wait) = self
                .state
                .look_on_shard(&self.mapping, &mut self.costs, drained)
                .await
            else {
                continue;
            };
            self.wake.settle()?;
            let _guard = ParkGuard::arm(
                self.mapping.atomic_u32(self.state.tx.prod_parked),
                &self.wake,
            );
            let retry = self
                .state
                .try_send(&self.mapping, &self.wake, &mut self.costs, payload);
            if !matches!(retry, Err(ShmError::WouldBlock)) {
                return retry;
            }
            self.wake.wait_async().await?;
            self.costs.woke(wait, self.state.rang(&self.mapping));
        }
    }

    /// Attempts to receive one framed message by atomic copy-out into caller-owned `dst`.
    ///
    /// Returns `Ok(Some(len))` when a frame was copied into `dst[..len]`, `Ok(None)` when no frame
    /// is queued yet, `Err(ShmError::BufferTooSmall { needed, available })` without consuming the
    /// frame if `dst` is too short, or a typed corruption/disconnect error.
    pub fn try_recv_into(&mut self, dst: &mut [u8]) -> Result<Option<usize>, ShmError> {
        self.state
            .try_recv_into(&self.mapping, &self.wake, &mut self.costs, dst)
    }

    /// Attempts to receive one framed message into a newly allocated owned `Vec<u8>`.
    pub fn try_recv_vec(&mut self) -> Result<Option<Vec<u8>>, ShmError> {
        let Some((payload_len, _)) = self.state.peek_next_frame(&self.mapping)? else {
            if self.state.peer_closed(&self.mapping) {
                return Err(ShmError::PeerDisconnected);
            }
            return Ok(None);
        };
        let mut buf = Vec::new();
        buf.try_reserve_exact(payload_len)
            .map_err(|_| ShmError::Os {
                call: "try_reserve_exact",
                code: None,
            })?;
        buf.resize(payload_len, 0);
        match self.try_recv_into(&mut buf)? {
            Some(n) => {
                buf.truncate(n);
                Ok(Some(buf))
            }
            None => Ok(None),
        }
    }

    /// Receives one framed message into `dst`, parking in the OS kernel (`0%` idle CPU) until a
    /// frame arrives, the peer disconnects/dies, or `timeout` elapses.
    pub fn recv_blocking(
        &mut self,
        dst: &mut [u8],
        timeout: Option<Duration>,
    ) -> Result<usize, ShmError> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        loop {
            if let Some(n) = self.try_recv_into(dst)? {
                return Ok(n);
            }
            let arrived = || self.state.arrived(&self.mapping);
            let Some(wait) = self
                .state
                .look_blocking(&self.mapping, &mut self.costs, arrived)
            else {
                continue;
            };
            let waited = {
                let _guard = ParkGuard::arm(
                    self.mapping.atomic_u32(self.state.rx.cons_parked),
                    &self.wake,
                );
                if let Some(n) =
                    self.state
                        .try_recv_into(&self.mapping, &self.wake, &mut self.costs, dst)?
                {
                    return Ok(n);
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
                charged(&mut self.costs.sleep, || self.wake.wait_blocking(rem))
            };
            self.costs.woke(wait, self.state.rang(&self.mapping));
            match waited {
                Ok(true) => {}
                Ok(false) => return Err(ShmError::WouldBlock),
                Err(ShmError::PeerDisconnected) => {
                    if let Some(n) = self.try_recv_into(dst)? {
                        return Ok(n);
                    }
                    return Err(ShmError::PeerDisconnected);
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Receives one framed message into `dst` on the current `hyper-rt` shard (`0%` idle CPU while parked).
    pub async fn recv_into(&mut self, dst: &mut [u8]) -> Result<usize, ShmError> {
        loop {
            if let Some(n) = self.try_recv_into(dst)? {
                return Ok(n);
            }
            let arrived = || self.state.arrived(&self.mapping);
            let Some(wait) = self
                .state
                .look_on_shard(&self.mapping, &mut self.costs, arrived)
                .await
            else {
                continue;
            };
            let waited = match self.wake.settle() {
                Ok(()) => {
                    let _guard = ParkGuard::arm(
                        self.mapping.atomic_u32(self.state.rx.cons_parked),
                        &self.wake,
                    );
                    if let Some(n) =
                        self.state
                            .try_recv_into(&self.mapping, &self.wake, &mut self.costs, dst)?
                    {
                        return Ok(n);
                    }
                    self.wake.wait_async().await
                }
                ended => ended,
            };
            self.costs.woke(wait, self.state.rang(&self.mapping));
            match waited {
                Ok(()) => {}
                Err(ShmError::PeerDisconnected) => {
                    if let Some(n) = self.try_recv_into(dst)? {
                        return Ok(n);
                    }
                    return Err(ShmError::PeerDisconnected);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_round_trips_and_wraps_cleanly() {
        let (mut a, mut b) = ShmChannel::pair(4096).unwrap();
        let mut buf = [0u8; 256];
        for i in 0u32..512 {
            let msg = format!("frame-{i:04}-payload-bytes");
            a.try_send(msg.as_bytes()).unwrap();
            let n = b.try_recv_into(&mut buf).unwrap().unwrap();
            assert_eq!(&buf[..n], msg.as_bytes());
            b.try_send(&buf[..n]).unwrap();
            let m = a.try_recv_into(&mut buf).unwrap().unwrap();
            assert_eq!(&buf[..m], msg.as_bytes());
        }
    }

    #[test]
    fn buffer_too_small_preserves_frame_for_retry() {
        let (mut a, mut b) = ShmChannel::pair(4096).unwrap();
        a.try_send(b"hello-world-12345").unwrap();
        let mut small = [0u8; 4];
        assert_eq!(
            b.try_recv_into(&mut small),
            Err(ShmError::BufferTooSmall {
                needed: 17,
                available: 4
            })
        );
        let mut big = [0u8; 32];
        let n = b.try_recv_into(&mut big).unwrap().unwrap();
        assert_eq!(&big[..n], b"hello-world-12345");
    }

    #[test]
    fn corrupt_peer_indices_and_frame_lengths_return_typed_errors() {
        let (a, mut b) = ShmChannel::pair(4096).unwrap();
        let mut buf = [0u8; 64];

        // 1. Out-of-bounds tail (> capacity) -> CorruptIndex.
        a.mapping
            .atomic_u64(a.state.tx.tail)
            .unwrap()
            .store(8192, Ordering::Release);
        assert_eq!(b.try_recv_into(&mut buf), Err(ShmError::CorruptIndex));

        // Reset tail to valid 16 bytes, write bad frame magic -> CorruptFrame.
        let (a2, mut b2) = ShmChannel::pair(4096).unwrap();
        let bad_hdr = [8u8, 0, 0, 0, 0xDE, 0xAD, 0xBE, 0xEF];
        a2.state
            .copy_ring_write(&a2.mapping, a2.state.tx.data, 0, &bad_hdr)
            .unwrap();
        a2.mapping
            .atomic_u64(a2.state.tx.tail)
            .unwrap()
            .store(16, Ordering::Release);
        assert_eq!(b2.try_recv_into(&mut buf), Err(ShmError::CorruptFrame));

        // Valid magic, but payload_len exceeds committed available bytes -> CorruptFrame.
        let (a3, mut b3) = ShmChannel::pair(4096).unwrap();
        let mut over_hdr = [0u8; 8];
        over_hdr[0..4].copy_from_slice(&1024u32.to_le_bytes());
        over_hdr[4..8].copy_from_slice(&FRAME_MAGIC.to_le_bytes());
        a3.state
            .copy_ring_write(&a3.mapping, a3.state.tx.data, 0, &over_hdr)
            .unwrap();
        a3.mapping
            .atomic_u64(a3.state.tx.tail)
            .unwrap()
            .store(16, Ordering::Release);
        assert_eq!(b3.try_recv_into(&mut buf), Err(ShmError::CorruptFrame));
    }

    fn shards(shards: u16) -> crate::runtime::RuntimeConfig {
        crate::runtime::RuntimeConfig {
            shards,
            tasks_per_shard: 32,
            timers_per_shard: 32,
            interests_per_shard: 32,
            ring_entries: 64,
            step_budget_ns: 1_000_000_000,
            timer_tick_ns: 1_000_000,
            batch: 32,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        }
    }

    /// Do: while one accept holds the turn, have five wait for it, of shards with one channel open, none, none,
    /// none and none, the last two on one shard; give the turn up, and cancel the one whose turn it is: before it
    /// was woken for it, then after. Expect: the turn passed over it to the others, those of shards with no
    /// channel in the order they came and the one with a channel last.
    #[test]
    fn the_turn_goes_to_the_fewest_open_then_the_longest_waiting_and_past_one_cancelled() {
        use std::cell::RefCell;
        use std::rc::Rc;
        for woken_first in [false, true] {
            let order = crate::runtime::LocalRuntime::new(&shards(1))
                .unwrap()
                .block_on(async move {
                    let turns = Rc::new(Turns::default());
                    let order = Rc::new(RefCell::new(Vec::new()));
                    let first = Turn::taken(&turns, 10).await.unwrap();
                    let _channel = Place::taken(first.seat.open);
                    drop(first);
                    let held = Turn::taken(&turns, 9).await.unwrap();
                    let mut waiting = Vec::new();
                    for (name, shard) in [("a", 10), ("b", 11), ("c", 12), ("d", 13), ("e", 13)] {
                        let (turns, order) = (Rc::clone(&turns), Rc::clone(&order));
                        let wait = async move {
                            let turn = Turn::taken(&turns, shard).await.unwrap();
                            order.borrow_mut().push(name);
                            crate::futures::yield_now().await;
                            drop(turn);
                        };
                        waiting.push(crate::futures::spawn(wait).unwrap());
                        crate::futures::yield_now().await;
                    }
                    assert_eq!(turns.seats().count(), 6, "one a shard, and one more");
                    if woken_first {
                        drop(held);
                        crate::futures::cancel(waiting[1]).unwrap();
                    } else {
                        crate::futures::cancel(waiting[1]).unwrap();
                        crate::futures::yield_now().await;
                        drop(held);
                    }
                    for task in waiting {
                        let _ = crate::futures::join(task).await;
                    }
                    let order = order.borrow().clone();
                    drop(Turn::taken(&turns, 11).await.unwrap());
                    assert_eq!(turns.seats().count(), 6, "its seat is taken again");
                    order
                })
                .unwrap();
            assert_eq!(order, ["c", "d", "e", "a"], "woken first: {woken_first}");
        }
    }

    /// Do: on each of four shards, have two accepts take the turn five hundred times each, giving it up at once or
    /// a turn of the loop later, and give up waiting for it at seeded moments between. Expect: one holds it at a
    /// time, and every one gets it: an accept left asleep beside a turn nobody holds would end the test at its
    /// hang guard.
    #[test]
    fn one_accept_holds_the_turn_at_a_time_and_none_is_left_waiting() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        const TIMES: usize = 500;
        let runtime = crate::runtime::Runtime::start(&shards(4)).unwrap();
        let turns = Arc::new((Turns::default(), AtomicBool::new(false)));
        let (done, all_done) = std::sync::mpsc::channel();
        for (seed, shard) in (1u64..).zip(runtime.shard_ids().iter().cycle().take(8)) {
            let (turns, done, shard) = (Arc::clone(&turns), done.clone(), *shard);
            let accepts = async move {
                let (turns, inside) = &*turns;
                let mut rng = crate::machine::stats::Xorshift::new(seed);
                let mut taken = 0;
                while taken < TIMES {
                    if rng.below(4) == 0 {
                        let wait = Turn::taken(turns, shard.0);
                        let _ = crate::combine::race2(wait, crate::futures::yield_now()).await;
                        continue;
                    }
                    let turn = Turn::taken(turns, shard.0).await.unwrap();
                    assert!(!inside.swap(true, Ordering::AcqRel), "two hold the turn");
                    if rng.below(2) == 0 {
                        crate::futures::yield_now().await;
                    }
                    inside.store(false, Ordering::Release);
                    drop(turn);
                    taken += 1;
                }
                done.send(()).unwrap();
            };
            runtime.spawn_on(shard, accepts).unwrap();
        }
        for _ in 0..8 {
            all_done
                .recv_timeout(Duration::from_secs(60))
                .expect("an accept slept beside a turn nobody held");
        }
        runtime.shutdown().unwrap();
    }

    #[test]
    fn bad_capacity_is_rejected() {
        assert_eq!(
            ShmChannel::pair(1024).unwrap_err(),
            ShmError::BadCapacity { requested: 1024 }
        );
        assert_eq!(
            ShmChannel::pair(5000).unwrap_err(),
            ShmError::BadCapacity { requested: 5000 }
        );
    }

    #[test]
    fn park_guard_sets_and_clears_flag_on_drop() {
        let (a, _b) = ShmChannel::pair(4096).unwrap();
        let flag = AtomicU32::new(0);
        {
            let _guard = ParkGuard::arm(Some(&flag), &a.wake);
            assert_eq!(flag.load(Ordering::Acquire), 1);
        }
        assert_eq!(flag.load(Ordering::Acquire), 0);
    }

    /// Do: answer a side's waits at once and then one late, twice, the sleep through the first late one having
    /// raised what a sleep costs; then two late running, then two at once; and have its peer find two late of its
    /// own. Expect: neither late answer alone changes anything, the two stop the side looking, the two quick ones
    /// start it again, and a peer that sleeps at once is not looked for.
    #[test]
    fn a_side_looks_until_two_answers_running_come_late_or_its_peer_sleeps_at_once() {
        const SLEEP: u64 = 5_000;
        const DEARER: u64 = SLEEP + 1;
        const LATE: u64 = u64::MAX;
        fn looks_after(side: &mut ShmChannel, waits: &[(u64, u64)]) -> bool {
            for (sleep, after) in waits {
                side.costs.answered(*sleep, *after);
            }
            side.state.looks(&side.mapping, &mut side.costs)
        }
        let (mut a, mut b) = ShmChannel::pair(4096).unwrap();
        assert!(looks_after(&mut a, &[]), "nothing seen yet");
        assert!(looks_after(&mut a, &[(SLEEP, 9), (SLEEP, LATE)]));
        assert!(looks_after(&mut a, &[(DEARER, 9), (DEARER, 9)]));
        assert!(looks_after(&mut a, &[(DEARER, LATE)]), "one late again");
        assert!(!looks_after(&mut a, &[(SLEEP, SLEEP)]), "two running");
        assert!(!looks_after(&mut a, &[(SLEEP, LATE); 9]), "and after");
        assert!(!looks_after(&mut a, &[(SLEEP, SLEEP / 2)]), "one quick");
        assert!(looks_after(&mut a, &[(SLEEP, SLEEP / 2)]), "two quick");

        assert!(!looks_after(&mut b, &[(SLEEP, LATE); 2]));
        let asleep = looks_after(&mut a, &[(SLEEP, 9)]);
        assert!(!asleep, "its peer sleeps at once");
        assert!(looks_after(&mut b, &[(SLEEP, 9); 2]));
        assert!(looks_after(&mut a, &[]), "and no longer does");
    }

    /// Do: ring a side awake again and again as a peer that says it was awake for a second before each answer,
    /// then as one that answered the moment it was awake. Expect: the side comes to say that it sleeps at once,
    /// then takes it back, though the peer it waits for slept before every answer.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[cfg_attr(miri, ignore)]
    fn a_side_sleeps_at_once_only_while_its_peer_takes_longer_than_a_sleep_costs() {
        /// Shape: rings within which a side learns either, far past the two a change of mind takes.
        const RINGS: usize = 1_000;
        /// Shape: how long a wait for the side goes on before it is a lost wake.
        const HANG: Duration = Duration::from_secs(10);
        let (mut side, mut peer) = ShmChannel::pair(4096).unwrap();
        let waiting = std::thread::spawn(move || {
            let mut frame = [0u8; 64];
            // A frame of no bytes ends it.
            while side.recv_blocking(&mut frame, None).unwrap() > 0 {}
        });
        // Ends the side's next sleep with `frame`, and says the peer had been awake for `held_ns` as it rang:
        // past the start of any wait here, so each ring is the sleep's that it ends.
        let mut ring = |frame: &[u8], held_ns: u64| {
            let (state, map) = (&peer.state, &peer.mapping);
            let word = |offset| map.atomic_u64(offset).unwrap();
            let asleep = map.atomic_u32(state.tx.cons_parked).unwrap();
            let began = Instant::now();
            while asleep.swap(0, Ordering::SeqCst) == 0 {
                assert!(began.elapsed() < HANG, "the side never slept");
                std::thread::yield_now();
            }
            let sleeps = map.atomic_u32(state.side.peer_says().sleeps).unwrap();
            let sleeps = sleeps.load(Ordering::SeqCst) == 1;
            let (says, awake_ns) = (state.side.own_says(), u64::MAX / 2);
            word(says.awake_ns).store(awake_ns, Ordering::SeqCst);
            word(says.rang_ns).store(awake_ns + held_ns, Ordering::SeqCst);
            // The announcement is withdrawn, so the send leaves what was said as it is and rings no one.
            peer.try_send(frame).unwrap();
            peer.wake.wake();
            sleeps
        };
        assert!(!ring(b"frame", 0), "a side that has seen no answer looks");
        for (held_ns, sleeps) in [(1_000_000_000, true), (0, false)] {
            let learned = (0..RINGS).any(|_| ring(b"frame", held_ns) == sleeps);
            assert!(
                learned,
                "answers held {held_ns} ns: sleeps at once {sleeps}"
            );
        }
        ring(b"", 0);
        waiting.join().unwrap();
    }

    #[test]
    fn cancelled_async_recv_and_send_clear_parked_flags() {
        let mut rt = crate::runtime::LocalRuntime::new(&crate::runtime::RuntimeConfig {
            shards: 1,
            tasks_per_shard: 32,
            timers_per_shard: 32,
            interests_per_shard: 32,
            ring_entries: 64,
            step_budget_ns: 1_000_000_000,
            timer_tick_ns: 100_000,
            batch: 32,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        })
        .unwrap();

        rt.block_on(async move {
            let (mut a, mut b) = ShmChannel::pair(4096).unwrap();
            // Cancel parked recv_into -> cons_parked MUST return to 0.
            let mut buf = [0u8; 64];
            let res =
                crate::combine::race2(b.recv_into(&mut buf), crate::futures::sleep(10_000_000))
                    .await;
            assert!(matches!(res, crate::combine::Either::Second(Ok(()))));
            assert_eq!(
                b.mapping
                    .atomic_u32(b.state.rx.cons_parked)
                    .unwrap()
                    .load(Ordering::Acquire),
                0,
                "cancelled async recv_into must clear cons_parked via ParkGuard"
            );

            // Fill TX ring completely, then cancel parked send -> prod_parked MUST return to 0.
            let chunk = [0xABu8; 256];
            while a.try_send(&chunk).is_ok() {}
            let res_send =
                crate::combine::race2(a.send(&chunk), crate::futures::sleep(10_000_000)).await;
            assert!(matches!(res_send, crate::combine::Either::Second(Ok(()))));
            assert_eq!(
                a.mapping
                    .atomic_u32(a.state.tx.prod_parked)
                    .unwrap()
                    .load(Ordering::Acquire),
                0,
                "cancelled async send must clear prod_parked via ParkGuard"
            );
        })
        .unwrap();
    }

    #[cfg(loom)]
    #[test]
    fn dekker_park_guard_protocol_has_zero_lost_wakes() {
        use loom::sync::Arc as LArc;
        use loom::sync::atomic::{
            AtomicU32 as LAtomicU32, AtomicU64 as LAtomicU64, Ordering as LO, fence as lfence,
        };
        use loom::thread;

        loom::model(|| {
            let tail = LArc::new(LAtomicU64::new(0));
            let cons_parked = LArc::new(LAtomicU32::new(0));
            let t_p = LArc::clone(&tail);
            let p_p = LArc::clone(&cons_parked);

            let producer = thread::spawn(move || {
                t_p.store(1, LO::Release);
                lfence(LO::SeqCst);
                p_p.load(LO::Acquire)
            });

            // Matches ParkGuard::arm + load_validated_rx_peer_tail:
            cons_parked.store(1, LO::Release);
            lfence(LO::SeqCst);
            let observed_tail = tail.load(LO::Acquire);

            let observed_parked = producer.join().unwrap();
            assert!(!(observed_parked == 0 && observed_tail == 0));
        });
    }
}
