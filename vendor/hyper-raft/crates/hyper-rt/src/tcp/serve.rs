//! Accepting on every shard (docs/runtime.md §5.2). [`serve`] binds an address for a runtime, and
//! [`crate::local::serve`] a local socket's path, and serves each connection on a shard with the caller's
//! handler:
//!
//! - **Linux**: every shard binds its own listener with `SO_REUSEPORT`, and the kernel spreads connections
//!   among them by a hash of their addresses (socket(7)); each shard accepts and serves its own.
//! - **macOS and Windows**: one acceptor shard accepts and hands each connection to the shard with the
//!   fewest open connections among those that serve sockets (the acceptor's own included), the socket moving
//!   as its owned handle in a spawn request; the handler's future is made on the target shard, so it never
//!   crosses a thread and need not be `Send`. Windows has no `SO_REUSEPORT`; macOS has it with BSD's meaning, which does not balance: every
//!   connection went to the last listener bound (`tests/tcp_serve.rs` measured 32 of 32 on one of four
//!   shards), and XNU has no `SO_REUSEPORT_LB`.
//! - **Local sockets, every OS**: one acceptor hands off as on macOS and Windows; no OS spreads an
//!   `AF_UNIX` listener's connections over several listeners of one path.
//!
//! Every connection takes a slot of the process-wide [`ConnectionBudget`] and is counted on its shard;
//! both are given back when the stream drops, wherever it went. The shard counts are process-wide cells
//! (`crate::sync::cell`), read to choose a shard ([`SocketPlacement`]) and by [`Serving::open`].
//!
//! **How many shards serve sockets** is measured, not set ([`SocketPlacement`]), one count for every address
//! a runtime serves. More shards share the work of a request and, where the system's calls contend for
//! something the process has one of, make every call dearer: macOS takes one lock a process at each call that
//! names a descriptor (XNU `kern_descrip.c`, `fp_lookup`), and 32 clients' point SELECTs over local sockets
//! ran at 440k a second on 18 shards and 876k on four, where batches of 64 ran at 17.2M on 18 and 9.2M on
//! four (M5 Max, 2026-12-10). Linux looks a descriptor up without a lock (`fs/file.c`, RCU), so more shards
//! serve there for as long as they answer sooner.
//!
//! **Descriptors run out** (`EMFILE`, `ENFILE`, `ENOBUFS`, `ENOMEM`; Winsock's `WSAEMFILE`,
//! `WSAENOBUFS`): an accept loop of an address with connections open waits until one of them closes and frees
//! its descriptor, then accepts again; it never spins on the error. With none open, the address's own
//! connections cannot be the cause, so the shard stops serving and records the error ([`Serving::ended`]):
//! the descriptor limit is below what the process needs, a configuration to fix, not a condition to wait out.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use super::{ConnectionBudget, ConnectionSlot, OwnedStream, SocketAddr, TcpListener, TcpStream};
use crate::control::Control;
use crate::error::RtError;
use crate::machine::bench::{MIN_SAMPLES, nanos};
use crate::machine::clock::monotonic_ns;
use crate::machine::stats::{CONVERGED_WIDTH_PERMILLE, PERMILLE};
use crate::machine::wake::sample_window;
use crate::registry::{self, MAX_SHARDS, SlotHolder};
use crate::runtime::Runtime;
use crate::shard::{ShardContext, ShardId};
use crate::sync::SyncError;
use crate::sync::cell::{CellRef, claim};
use crate::sync::oneshot;
use crate::sync::ring::Ring;
use crate::task::SpawnRequest;
use crate::waker::polling_task;

/// Format: a shard count cell's `aux` bit, set when a connection closed since its accept loop last looked.
/// With [`WAITING`], among the bits a cell's word leaves clear (`CellRef::to_word`: an index is below 2²⁴).
const RETURNED: u64 = 1 << 24;
/// Format: a shard count cell's `aux` bit, set while an accept loop of the address is to be told of a close.
const WAITING: u64 = 1 << 25;
/// Format: where a shard count cell's `state` names its shard, above the connections open there.
const SHARD_SHIFT: u32 = 48;
/// Format: the connections open there.
const OPEN: u64 = (1 << SHARD_SHIFT) - 1;

/// One shard's place in a served address: its open connections (`state`, under its shard's id; `aux` names the
/// next shard's cell, [`Counts`]), and its accept loop's end (`ended`'s `state` is 1 once it stopped, its `aux`
/// the OS error code plus one, 0 for none).
#[derive(Debug)]
struct ShardCells {
    shard: ShardId,
    count: CellRef,
    ended: CellRef,
}

/// One retained cell owned by an accept future, including before its first poll.
#[derive(Debug)]
struct HeldCell(CellRef);

impl HeldCell {
    fn retained(cell: CellRef) -> Self {
        cell.retain();
        Self(cell)
    }

    // A method borrows the whole guard, so precise async capture cannot move only its Copy field.
    fn get(&self) -> CellRef {
        self.0
    }
}

impl Drop for HeldCell {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// A listener an acceptor takes connections from, to hand each to the shard that serves it.
pub(crate) trait Acceptor {
    /// What an accept yields.
    type Stream: Handed;

    /// The next connection.
    fn accept(&self) -> impl Future<Output = Result<Self::Stream, RtError>> + Send;
}

mod seam {
    use super::{CellRef, ConnectionSlot, OwnedStream, RtError};

    /// A shard's count cell, as a trait that others see may name it.
    #[derive(Clone, Copy, Debug)]
    pub struct Count(pub(crate) CellRef);

    /// A stream counted on the shard that serves it and moved there as its owned socket and budget slot.
    pub trait Handed: Sized + Send + 'static {
        /// Counts the stream in its shard's `local` cell, given back with its slot, and in no other.
        fn count_in(&mut self, local: Count);

        /// The cell it is counted in, if a served address's listener accepted it.
        fn counted_in(&self) -> Option<Count>;

        /// The stream's socket and its budget slot, to move both to another shard.
        fn into_parts(self) -> (OwnedStream, Option<ConnectionSlot>);

        /// Adopts a moved socket and its slot on the current shard.
        fn from_parts(owned: OwnedStream, slot: Option<ConnectionSlot>) -> Result<Self, RtError>;
    }
}

pub(crate) use seam::{Count, Handed};

/// A stream [`serve`] or [`crate::local::serve`] accepted, which [`SocketPlacement::migrate`] moves between
/// shards: [`TcpStream`] and [`crate::local::LocalStream`], and no type of another crate's.
pub trait MovableStream: Handed {}

impl MovableStream for TcpStream {}
impl MovableStream for crate::local::LocalStream {}

impl Acceptor for TcpListener {
    type Stream = TcpStream;

    fn accept(&self) -> impl Future<Output = Result<TcpStream, RtError>> + Send {
        TcpListener::accept(self)
    }
}

impl Handed for TcpStream {
    fn count_in(&mut self, local: Count) {
        TcpStream::count_in(self, local.0);
    }

    fn counted_in(&self) -> Option<Count> {
        TcpStream::counted_in(self).map(Count)
    }

    fn into_parts(self) -> (OwnedStream, Option<ConnectionSlot>) {
        TcpStream::into_parts(self)
    }

    fn from_parts(owned: OwnedStream, slot: Option<ConnectionSlot>) -> Result<Self, RtError> {
        TcpStream::from_parts(owned, slot)
    }
}

/// An address (a [`SocketAddr`], or a local socket's [`PathBuf`]) served on a runtime's shards. Dropping it
/// gives the counts back; the accept loops end with the runtime.
#[derive(Debug)]
pub struct Serving<A = SocketAddr> {
    addr: A,
    shards: Shards,
    placement: SocketPlacement,
}

/// A served address's cells, one shard's after another's in the runtime's order, given back when they drop.
#[derive(Debug)]
struct Shards(Vec<ShardCells>);

impl Drop for Shards {
    fn drop(&mut self) {
        for cells in &self.0 {
            cells.count.release();
            cells.ended.release();
        }
    }
}

impl Serving {
    /// The address served (the OS-assigned port, when bound to port 0).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Serving<PathBuf> {
    /// The local socket's path served.
    pub fn path(&self) -> &Path {
        &self.addr
    }
}

impl<A> Serving<A> {
    /// Claims a count and an end cell for each of `rt`'s shards, with the holders their loops are sent to, and
    /// seats the shards for the placement of their sockets. Refused for a runtime of no shards, before any
    /// listener binds or socket file appears.
    pub(crate) fn claimed(rt: &Runtime, addr: A) -> Result<(Self, Vec<SlotHolder>), RtError> {
        let holders = rt
            .shard_ids()
            .iter()
            .map(|shard| {
                rt.holder_of(*shard)
                    .ok_or(RtError::ShardGone { shard: shard.0 })
            })
            .collect::<Result<Vec<SlotHolder>, RtError>>()?;
        let mut cells = Vec::new();
        cells
            .try_reserve_exact(holders.len())
            .map_err(|_| RtError::Capacity {
                what: "served shards",
                bound: holders.len(),
            })?;
        let mut shards = Shards(cells);
        for shard in rt.shard_ids() {
            let count = claim(1)?;
            let ended = claim(1).inspect_err(|_| count.release())?;
            shards.0.push(ShardCells {
                shard: *shard,
                count,
                ended,
            });
        }
        let (Some(first), Some(counts)) = (
            holders.first().copied(),
            shards.0.first().map(|cells| cells.count),
        ) else {
            return Err(RtError::BadConfig {
                what: "serving on a runtime with no shards",
            });
        };
        let following = shards.0.iter().cycle().skip(1);
        for (cells, after) in shards.0.iter().zip(following) {
            if let Some(cell) = cells.count.cell() {
                let named = u64::from(cells.shard.0) << SHARD_SHIFT;
                cell.state.store(named, Ordering::Release);
                cell.aux.store(after.count.to_word(), Ordering::Release);
            }
        }
        let placement = SocketPlacement { first, counts };
        placement.seat(&holders)?;
        let serving = Serving {
            addr,
            shards,
            placement,
        };
        Ok((serving, holders))
    }

    /// Where this address's connections are served, and how many of the runtime's shards serve sockets.
    pub fn placement(&self) -> SocketPlacement {
        self.placement
    }

    /// Starts one acceptor on the first shard, taking `listener`'s connections and handing each to the shard
    /// with the fewest open among those that serve sockets (the acceptor's own included).
    pub(crate) fn hand_off<L, H, F>(
        &self,
        holders: &[SlotHolder],
        listener: L,
        handler: &H,
    ) -> Result<(), RtError>
    where
        L: Acceptor + Send + Sync + 'static,
        H: Fn(L::Stream) -> F + Clone + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        let (Some(acceptor), Some(first)) = (holders.first(), self.shards.0.first()) else {
            return Err(RtError::BadConfig {
                what: "serving on a runtime with no shards",
            });
        };
        let mut targets = Vec::new();
        targets
            .try_reserve_exact(self.shards.0.len())
            .map_err(|_| RtError::Capacity {
                what: "served shards",
                bound: self.shards.0.len(),
            })?;
        for (cells, holder) in self.shards.0.iter().zip(holders) {
            targets.push((*holder, HeldCell::retained(cells.count)));
        }
        let ended = HeldCell::retained(first.ended);
        let handler = handler.clone();
        let placement = self.placement;
        let accept = async move {
            accept_and_hand_off(&listener, placement, &targets, ended.get(), handler).await;
        };
        let request = Box::new(SpawnRequest::new(Box::pin(accept), None));
        registry::send_control_to_holder(*acceptor, Control::Spawn(request))
    }

    /// The connections open on each shard now.
    pub fn open(&self) -> Vec<(ShardId, u64)> {
        self.shards
            .0
            .iter()
            .map(|cells| (cells.shard, open(cells.count)))
            .collect()
    }

    /// The shards whose accept loop stopped, with the OS error that stopped it, if one did.
    pub fn ended(&self) -> Vec<(ShardId, Option<i32>)> {
        self.shards
            .0
            .iter()
            .filter_map(|cells| {
                let ended = cells.ended.cell()?;
                (ended.state.load(Ordering::Acquire) != 0).then(|| {
                    let code = ended.aux.load(Ordering::Acquire);
                    let code = code
                        .checked_sub(1)
                        .and_then(|code| u32::try_from(code).ok())
                        .map(|code| i32::from_ne_bytes(code.to_ne_bytes()));
                    (cells.shard, code)
                })
            })
            .collect()
    }
}

/// The connections open in a shard count cell.
fn open(count: CellRef) -> u64 {
    count
        .cell()
        .map_or(0, |cell| cell.state.load(Ordering::Acquire) & OPEN)
}

/// The shard a count cell counts for.
fn shard_of(count: CellRef) -> Option<ShardId> {
    let named = count.cell()?.state.load(Ordering::Acquire) >> SHARD_SHIFT;
    u16::try_from(named).ok().map(ShardId)
}

/// A served address's count cells in its shards' order, from one of them round to it again: each names the
/// next. Ends early where one was given back, the address served no more.
struct Counts {
    from: CellRef,
    next: Option<CellRef>,
}

impl Counts {
    fn from(count: CellRef) -> Self {
        Self {
            from: count,
            next: Some(count),
        }
    }
}

impl Iterator for Counts {
    type Item = CellRef;

    fn next(&mut self) -> Option<CellRef> {
        let here = self.next.take()?;
        let named = here.cell()?.aux.load(Ordering::Acquire) & !(RETURNED | WAITING);
        self.next = Some(CellRef::from_word(named)).filter(|next| *next != self.from);
        Some(here)
    }
}

/// Whether any connection of the address `count` is a cell of is open, on whichever shard.
fn any_open(count: CellRef) -> bool {
    Counts::from(count).any(|count| open(count) > 0)
}

/// Counts a connection in `count`, holding a handle for it.
pub(super) fn counted(count: CellRef) {
    if let Some(cell) = count.cell() {
        cell.state.fetch_add(1, Ordering::AcqRel);
    }
    count.retain();
}

/// Gives a closed connection's count back, and tells the accept loops that wait for one.
pub(super) fn returned(count: CellRef) {
    if let Some(cell) = count.cell() {
        cell.state.fetch_sub(1, Ordering::AcqRel);
        if cell.aux.fetch_or(RETURNED, Ordering::AcqRel) & WAITING != 0 {
            tell_accept_loops(count);
        }
    }
    count.release();
}

/// Gives back the count of a connection that another shard counts now. Nothing closed, so no loop is told.
pub(super) fn moved_on(count: CellRef) {
    if let Some(cell) = count.cell() {
        cell.state.fetch_sub(1, Ordering::AcqRel);
    }
    count.release();
}

/// Tells every accept loop of the address that a connection closed, on whichever shard it was served: the
/// descriptor it freed is the process's.
#[cold]
fn tell_accept_loops(count: CellRef) {
    for count in Counts::from(count) {
        if let Some(cell) = count.cell() {
            cell.aux.fetch_or(RETURNED, Ordering::AcqRel);
            cell.aux.fetch_and(!WAITING, Ordering::AcqRel);
        }
        count.wake();
    }
}

/// Asks to be told of the address's next close. A loop out of descriptors accepts once more after it asked,
/// and then waits ([`Returned`]): a close before it asked left its descriptor free for that accept, and every
/// later one tells it.
fn ask_for_closes(count: CellRef) {
    for count in Counts::from(count) {
        if let Some(cell) = count.cell() {
            cell.aux.fetch_or(WAITING, Ordering::AcqRel);
        }
    }
}

/// Records why `ended`'s accept loop stopped.
fn record_end(ended: CellRef, error: &RtError) {
    let Some(cell) = ended.cell() else {
        return;
    };
    let code = match error {
        RtError::DriverRefused {
            code: Some(code), ..
        } => u64::from(u32::from_ne_bytes(code.to_ne_bytes())).saturating_add(1),
        _ => 0,
    };
    cell.aux.store(code, Ordering::Release);
    cell.state.store(1, Ordering::Release);
}

/// Whether `error` is the process running out of descriptors or socket buffers.
fn exhausted(error: &RtError) -> bool {
    let RtError::DriverRefused {
        code: Some(code), ..
    } = error
    else {
        return false;
    };
    #[cfg(unix)]
    {
        matches!(
            *code,
            libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM
        )
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Networking::WinSock::{WSAEMFILE, WSAENOBUFS};
        matches!(*code, WSAEMFILE | WSAENOBUFS)
    }
}

/// Waits until the accept loop whose cell `count` is has been told of a close ([`ask_for_closes`]).
struct Returned {
    count: CellRef,
}

impl Future for Returned {
    type Output = Result<(), RtError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let told = || {
            self.count
                .cell()
                .is_some_and(|cell| cell.aux.fetch_and(!RETURNED, Ordering::AcqRel) & RETURNED != 0)
        };
        if told() {
            return Poll::Ready(Ok(()));
        }
        let Some(word) = polling_task(cx.waker()) else {
            return Poll::Ready(Err(RtError::NotOnShardThread));
        };
        self.count.register(word);
        if told() {
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    }
}

/// Serves `addr` on every shard of `rt` (module doc): each connection takes a slot of `budget` and is
/// handed to `handler` on the shard that serves it; `backlog` is each listener's accept queue. Returns once
/// every listener is bound; the accept loops run until the runtime shuts down.
pub fn serve<H, F>(
    rt: &Runtime,
    addr: impl Into<SocketAddr>,
    backlog: u32,
    budget: ConnectionBudget,
    handler: H,
) -> Result<Serving, RtError>
where
    H: Fn(TcpStream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let (mut serving, holders) = Serving::claimed(rt, addr.into())?;
    serving.addr = start(&serving, &holders, backlog, &budget, &handler)?;
    Ok(serving)
}

/// Linux: a listener per shard on one port.
#[cfg(target_os = "linux")]
fn start<H, F>(
    serving: &Serving,
    holders: &[SlotHolder],
    backlog: u32,
    budget: &ConnectionBudget,
    handler: &H,
) -> Result<SocketAddr, RtError>
where
    H: Fn(TcpStream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let mut bound = serving.addr;
    let mut listeners = Vec::new();
    listeners
        .try_reserve_exact(serving.shards.0.len())
        .map_err(|_| RtError::Capacity {
            what: "served shards",
            bound: serving.shards.0.len(),
        })?;
    // All bound before any serves, so a refusal leaves nothing running.
    for _ in &serving.shards.0 {
        let listener = TcpListener::bind_shared(bound, backlog)?.with_budget(budget.clone());
        bound = listener.local_addr()?;
        listeners.push(listener);
    }
    for ((cells, holder), listener) in serving.shards.0.iter().zip(holders).zip(listeners) {
        let count = HeldCell::retained(cells.count);
        let ended = HeldCell::retained(cells.ended);
        let handler = handler.clone();
        let accept = async move {
            accept_here(&listener, count.get(), ended.get(), handler).await;
        };
        let request = Box::new(SpawnRequest::new(Box::pin(accept), None));
        registry::send_control_to_holder(*holder, Control::Spawn(request))?;
    }
    Ok(bound)
}

/// One shard's accept loop on its own listener.
#[cfg(target_os = "linux")]
async fn accept_here<H, F>(listener: &TcpListener, count: CellRef, ended: CellRef, handler: H)
where
    H: Fn(TcpStream) -> F,
    F: Future<Output = ()> + 'static,
{
    let mut asked = false;
    loop {
        match listener.accept().await {
            Ok(mut stream) => {
                asked = false;
                stream.count_in(count);
                // A shard whose arena is full drops the connection (closed); the slot comes back with it.
                let _ = crate::futures::spawn_detached(handler(stream));
            }
            Err(error) if exhausted(&error) && any_open(count) => {
                asked = !asked;
                if asked {
                    ask_for_closes(count);
                } else if let Err(error) = (Returned { count }).await {
                    record_end(ended, &error);
                    return;
                }
            }
            Err(error) => {
                record_end(ended, &error);
                return;
            }
        }
    }
}

/// macOS and Windows: one acceptor, on the first shard, handing each connection to the least-loaded shard.
#[cfg(not(target_os = "linux"))]
fn start<H, F>(
    serving: &Serving,
    holders: &[SlotHolder],
    backlog: u32,
    budget: &ConnectionBudget,
    handler: &H,
) -> Result<SocketAddr, RtError>
where
    H: Fn(TcpStream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let listener = TcpListener::bind(serving.addr, backlog)?.with_budget(budget.clone());
    let bound = listener.local_addr()?;
    serving.hand_off(holders, listener, handler)?;
    Ok(bound)
}

/// The acceptor's loop ([`Serving::hand_off`]).
async fn accept_and_hand_off<L, H, F>(
    listener: &L,
    placement: SocketPlacement,
    targets: &[(SlotHolder, HeldCell)],
    ended: CellRef,
    handler: H,
) where
    L: Acceptor,
    H: Fn(L::Stream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let here = registry::with_current(|context| context.id);
    let count = placement.counts;
    let mut asked = false;
    loop {
        match listener.accept().await {
            Ok(mut stream) => {
                asked = false;
                let Some((holder, count)) = placement.takes(targets) else {
                    continue;
                };
                let holder = *holder;
                stream.count_in(Count(count.get()));
                if here == Some(holder.shard()) {
                    let _ = crate::futures::spawn_detached(handler(stream));
                    continue;
                }
                let (owned, slot) = stream.into_parts();
                let handler = handler.clone();
                // Made on the target shard: the handler's future never crosses a thread.
                let launch = async move {
                    if let Ok(stream) = L::Stream::from_parts(owned, slot) {
                        let _ = crate::futures::spawn_detached(handler(stream));
                    }
                };
                let request = Box::new(SpawnRequest::new(Box::pin(launch), None));
                // A target whose control queue is full drops the request, and with it the connection
                // (closed) and its slot.
                let _ = registry::send_control_to_holder(holder, Control::Spawn(request));
            }
            Err(error) if exhausted(&error) && any_open(count) => {
                asked = !asked;
                if asked {
                    ask_for_closes(count);
                } else if let Err(error) = (Returned { count }).await {
                    record_end(ended, &error);
                    return;
                }
            }
            Err(error) => {
                record_end(ended, &error);
                return;
            }
        }
    }
}

// --------------------------------------------------------------------------------------- the placement

/// Shape: the blocks a window is judged by, as many as the wake probe has rounds. Five of one count all faster
/// than five of another come about by chance once in C(10, 5) = 252 windows.
const BLOCKS: usize = 5;

/// Two windows of requests at two counts, or at one at two times, differ where every block of the one was
/// faster than every block of the other: by more, that is, than the blocks of either spread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Window {
    /// The fastest block's mean, ready to answered, nanoseconds.
    fastest: u64,
    /// The slowest block's.
    slowest: u64,
}

impl Window {
    fn of(means: &[u64; BLOCKS]) -> Self {
        Self {
            fastest: means.iter().copied().min().unwrap_or(0),
            slowest: means.iter().copied().max().unwrap_or(0),
        }
    }

    fn faster_than(self, other: Self) -> bool {
        self.slowest < other.fastest
    }

    /// Midpoint of this window's `[fastest, slowest]` band.
    fn midpoint(self) -> u64 {
        self.fastest.saturating_add(self.slowest) >> 1
    }

    /// Relative `[fastest, slowest]` spread in permille (`0` when `midpoint == 0`).
    fn width_permille(self) -> u64 {
        let mid = self.midpoint();
        if mid == 0 {
            return 0;
        }
        u64::try_from(
            u128::from(self.slowest.saturating_sub(self.fastest))
                .saturating_mul(u128::from(PERMILLE))
                .checked_div(u128::from(mid))
                .unwrap_or(0),
        )
        .unwrap_or(u64::MAX)
    }
}

/// Which way from the count kept the next one lies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Toward {
    Fewer,
    More,
}

impl Toward {
    fn turned(self) -> Self {
        match self {
            Self::Fewer => Self::More,
            Self::More => Self::Fewer,
        }
    }

    /// The count one shard on from `count`, of 1 to `shards`.
    fn next(self, count: usize, shards: usize) -> Option<usize> {
        match self {
            Self::Fewer => count.checked_sub(1).filter(|count| *count > 0),
            Self::More => count.checked_add(1).filter(|count| *count <= shards),
        }
    }
}

/// What the window under way is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// The count kept, for this window and `rest` more before another count is tried.
    Keeping { rest: u64 },
    /// A count tried, against the kept one's window before it.
    Trying { against: Window },
}

/// How many shards serve sockets: the count answering soonest, found a shard at a time.
///
/// From the count kept it tries the next, and the one after while the windows are too close to tell apart, for
/// one shard in eighteen changes a request's time by less than a window resolves. A count whose requests took
/// less is kept, and the search goes on from there; one whose requests took more ends that way, and the other
/// is tried. Both ways done, the count rests for twice as many windows as it did last time, so a load that
/// stays keeps its count for all but a vanishing share of its requests. A window of the kept count that differs
/// from the one the search began with tells that the load changed, however slowly it did, and the search starts
/// again at once.
#[derive(Debug)]
struct Climb {
    shards: usize,
    /// The count in force.
    count: usize,
    /// The count that answered soonest yet.
    kept: usize,
    toward: Toward,
    /// Whether the other way from the count kept was tried already.
    turned: bool,
    /// How many windows the count rests for once both ways were tried.
    rest: u64,
    stage: Stage,
    /// The kept count's window when the search beside it began.
    began: Option<Window>,
    /// Whether `began` was measured under active-shard CPU saturation (`2 * work_ns >= count * wall_ns`).
    began_saturated: bool,
    /// Geometric probe step (`1`, doubling on consecutive wins in throughput mode so high-core
    /// workloads converge in `O(log N)` windows instead of crawling one shard at a time).
    stride: usize,
    /// Nearest non-winning count past `kept` in `toward` after a multi-shard jump overshot;
    /// bisected back toward `kept` before turning around.
    bound: Option<usize>,
}

impl Climb {
    /// Every shard serves until it is measured that fewer answer sooner.
    fn new(shards: usize) -> Self {
        Self {
            shards,
            count: shards,
            kept: shards,
            toward: Toward::Fewer,
            turned: false,
            rest: 1,
            stage: Stage::Keeping { rest: 0 },
            began: None,
            began_saturated: false,
            stride: 1,
            bound: None,
        }
    }

    /// Judges the window `seen` at the count in force, and sets the count of the next.
    fn judge(&mut self, seen: Window) {
        match self.stage {
            Stage::Keeping { rest } => {
                let changed = self
                    .began
                    .is_none_or(|began| seen.faster_than(began) || began.faster_than(seen));
                if changed {
                    self.start_over(seen);
                }
                match rest.checked_sub(1) {
                    Some(rest) if !changed => self.stage = Stage::Keeping { rest },
                    _ => self.try_on_from(self.kept, seen),
                }
            }
            Stage::Trying { against } if seen.faster_than(against) => {
                self.kept = self.count;
                self.start_over(seen);
                self.try_on_from(self.kept, seen);
            }
            Stage::Trying { against } if against.faster_than(seen) => self.give_up(),
            Stage::Trying { against } => self.try_on_from(self.count, against),
        }
    }

    /// Judges one throughput window with Bentley-Yao galloping (`stride` doubling on wins and
    /// starting at `kept` when active shards are CPU-saturated) plus binary bisection back toward
    /// `kept` whenever a multi-shard jump overshoots a contention knee.
    fn judge_throughput(&mut self, seen: Window, cap: usize, saturated: bool, stalled: bool) {
        let cap = cap.clamp(1, self.shards.max(1));
        match self.stage {
            Stage::Keeping { rest } => {
                let changed = self
                    .began
                    .is_none_or(|began| seen.faster_than(began) || began.faster_than(seen));
                if changed {
                    self.start_over(seen);
                    self.began_saturated = saturated;
                }
                match rest.checked_sub(1) {
                    Some(rest) if !changed => self.stage = Stage::Keeping { rest },
                    _ => {
                        self.flip_if_at_edge(cap);
                        if self.toward == Toward::More && saturated {
                            self.stride = self.kept.max(1);
                        }
                        self.try_gallop_from(self.kept, seen, cap);
                    }
                }
            }
            Stage::Trying { against } if seen.faster_than(against) => {
                let kept_bound = self.bound.filter(|&b| match self.toward {
                    Toward::More => b > self.count,
                    Toward::Fewer => b < self.count,
                });
                let next_stride = if kept_bound.is_some() {
                    1
                } else {
                    let doubled = self.stride.saturating_mul(2).max(1);
                    if self.toward == Toward::More && saturated {
                        doubled.max(self.count)
                    } else {
                        doubled
                    }
                };
                self.kept = self.count;
                self.began = Some(seen);
                self.began_saturated = saturated;
                self.turned = false;
                self.rest = 1;
                self.bound = kept_bound;
                self.stride = next_stride;
                self.try_gallop_from(self.kept, seen, cap);
            }
            Stage::Trying { against } if against.faster_than(seen) || stalled => {
                if self.count.abs_diff(self.kept) > 1 {
                    self.bound = Some(self.count);
                    self.stride = 1;
                    self.try_gallop_from(self.kept, against, cap);
                } else {
                    self.give_up();
                }
            }
            Stage::Trying { against } => {
                if self.bound.is_some() {
                    // Narrow the bisection interval when an interior midpoint is indeterminate.
                    if self.count.abs_diff(self.kept) > 1 {
                        self.bound = Some(self.count);
                        self.try_gallop_from(self.kept, against, cap);
                    } else {
                        self.give_up();
                    }
                } else {
                    if self.toward == Toward::More && saturated {
                        self.stride = self.stride.saturating_mul(2).max(self.count);
                    }
                    self.try_gallop_from(self.count, against, cap);
                }
            }
        }
    }

    /// Avoids spending a full window probing past `1` or `cap` when the opposite direction is still
    /// untried.
    fn flip_if_at_edge(&mut self, cap: usize) {
        if self.turned {
            return;
        }
        let blocked = match self.toward {
            Toward::Fewer => self.kept <= 1,
            Toward::More => self.kept >= cap,
        };
        if blocked {
            self.toward = self.toward.turned();
            self.turned = true;
            self.bound = None;
            self.stride = 1;
        }
    }

    /// Next candidate shard count in `self.toward` under galloping/bisection, bounded by `1..=cap`.
    fn next_gallop(&self, from: usize, cap: usize) -> Option<usize> {
        if let Some(bound) = self.bound {
            return match self.toward {
                Toward::More if bound > self.kept.saturating_add(1) => {
                    Some(self.kept.saturating_add(bound.saturating_sub(self.kept) >> 1))
                }
                Toward::Fewer if self.kept > bound.saturating_add(1) => {
                    Some(bound.saturating_add(self.kept.saturating_sub(bound) >> 1))
                }
                _ => None,
            };
        }
        let step = self.stride.max(1);
        match self.toward {
            Toward::More if from < cap => Some(from.saturating_add(step).min(cap)),
            Toward::Fewer if from > 1 => Some(from.saturating_sub(step).max(1)),
            _ => None,
        }
    }

    /// Probes the next galloping/bisection candidate from `from`, or gives up on `self.toward`.
    fn try_gallop_from(&mut self, from: usize, against: Window, cap: usize) {
        match self.next_gallop(from, cap) {
            Some(count) => {
                self.count = count;
                self.stage = Stage::Trying { against };
            }
            None => self.give_up(),
        }
    }

    /// The search begins again with the kept count's window `seen`: what was learned beside it was learned of
    /// another count, or of another load.
    fn start_over(&mut self, seen: Window) {
        self.began = Some(seen);
        self.began_saturated = false;
        self.turned = false;
        self.rest = 1;
        self.stride = 1;
        self.bound = None;
    }

    /// Tries the count after `from`; past the last, this way is done.
    fn try_on_from(&mut self, from: usize, against: Window) {
        match self.toward.next(from, self.shards) {
            Some(count) => {
                self.count = count;
                self.stage = Stage::Trying { against };
            }
            None => self.give_up(),
        }
    }

    /// Back to the count kept: to try the other way after its next window, or, with both done, to rest.
    fn give_up(&mut self) {
        self.count = self.kept;
        self.toward = self.toward.turned();
        let rest = if self.turned { self.rest } else { 0 };
        if self.turned {
            self.rest = self.rest.saturating_mul(2);
        }
        self.turned = !self.turned;
        self.stride = 1;
        self.bound = None;
        self.stage = Stage::Keeping { rest };
    }

    /// Moves directly to `count` and begins probing in `toward` from a fresh baseline.
    fn jump_to(&mut self, count: usize, toward: Toward) {
        let count = count.clamp(1, self.shards.max(1));
        self.count = count;
        self.kept = count;
        self.toward = toward;
        self.turned = false;
        self.rest = 1;
        self.stride = 1;
        self.bound = None;
        self.stage = Stage::Keeping { rest: 0 };
        self.began = None;
        self.began_saturated = false;
    }

    /// Wakes a resting search immediately in `Toward::More` when concurrency grows or active shards
    /// become CPU-saturated below `open_cap`.
    fn wake_for_more(&mut self, seen: Option<Window>, saturated: bool) {
        self.toward = Toward::More;
        self.turned = false;
        self.rest = 1;
        self.stride = if saturated { self.kept.max(1) } else { 1 };
        self.bound = None;
        self.began = seen;
        self.began_saturated = saturated;
        self.stage = Stage::Keeping { rest: 0 };
    }
}

/// Requests answered, explicit durations (when given), active server work time, and in-shard
/// ready-queue wait time: running totals, which wrap.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Served {
    requests: u64,
    spent_ns: u64,
    squares: u64,
    work_ns: u64,
    queue_ns: u64,
}

impl Served {
    fn and(self, other: Self) -> Self {
        Self {
            requests: self.requests.wrapping_add(other.requests),
            spent_ns: self.spent_ns.wrapping_add(other.spent_ns),
            squares: self.squares.wrapping_add(other.squares),
            work_ns: self.work_ns.wrapping_add(other.work_ns),
            queue_ns: self.queue_ns.wrapping_add(other.queue_ns),
        }
    }

    fn since(self, earlier: Self) -> Self {
        Self {
            requests: self.requests.wrapping_sub(earlier.requests),
            spent_ns: self.spent_ns.wrapping_sub(earlier.spent_ns),
            squares: self.squares.wrapping_sub(earlier.squares),
            work_ns: self.work_ns.wrapping_sub(earlier.work_ns),
            queue_ns: self.queue_ns.wrapping_sub(earlier.queue_ns),
        }
    }

    /// The mean time of a request, where any was answered.
    fn mean(self) -> Option<u64> {
        self.spent_ns.checked_div(self.requests)
    }

    /// How many requests a block takes for its mean to be as precise as the probes ask of theirs, by the spread
    /// of these ([`sample_window`]).
    fn asks(self) -> Option<u64> {
        let mean = self.mean()?;
        let square = self.squares.checked_div(self.requests)?;
        let spread = square.saturating_sub(mean.saturating_mul(mean)).isqrt();
        Some(sample_window(mean, spread))
    }
}

/// The requests a [`Climb`] judges, block by block. The shard that closes a block takes this out of its place
/// ([`Seat::pace`]), changes it and puts it back, so it has one owner at a time and no lock.
#[derive(Debug)]
struct Pace {
    climb: Climb,
    /// The window's blocks so far.
    means: [u64; BLOCKS],
    filled: usize,
    /// The shards' totals when the window began, and when the block under way did.
    opened: Served,
    began: Served,
    /// Process-wide monotonic timestamp when the block and window under way began (`None` until the cold-start
    /// block closes or when driven without a wall clock).
    began_ns: Option<u64>,
    opened_ns: Option<u64>,
    /// Prior throughput window's relative width in permille, stopping `length` growth when longer blocks no
    /// longer narrow the spread (host jitter vs sub-wave aliasing).
    prev_width_permille: u64,
    /// Whether throughput placement has performed its initial active-core demand sizing from all shards.
    sized: bool,
    /// How many requests a block takes. By the spread of requests, not of blocks: what holds a whole block up, a
    /// busy host above all, no longer block averages out, and a length that chased it would grow for good.
    length: u64,
    /// The count just changed: its sockets are on their way, and the block under way is let go unjudged.
    moving: bool,
    /// The connections open when the block under way began.
    open: u64,
    /// Peak open connections observed across blocks of the window under way, so a transient
    /// connect/disconnect dip on the closing block does not under-report concurrency.
    window_max_open: u64,
    /// Open-connection shard cap observed at the previous throughput window, used both to wake a
    /// resting low-concurrency search immediately when new concurrent clients arrive and to require
    /// a lower cap to persist across consecutive windows before down-clamping `climb.count`.
    prev_open_cap: usize,
}

impl Pace {
    fn new(shards: usize) -> Self {
        Self {
            climb: Climb::new(shards),
            means: [0; BLOCKS],
            filled: 0,
            opened: Served::default(),
            began: Served::default(),
            began_ns: None,
            opened_ns: None,
            prev_width_permille: u64::MAX,
            sized: false,
            length: shortest_block(),
            moving: false,
            open: 0,
            window_max_open: 0,
            prev_open_cap: shards,
        }
    }

    /// The requests one shard answers before it closes the block: its share of them, and its share of open
    /// connections while they move, each moving once it has answered and waits.
    fn share(&self) -> u64 {
        let count = u64::try_from(self.climb.count).unwrap_or(u64::MAX).max(1);
        let share = self.length.div_ceil(count);
        if self.moving {
            share.max(self.open.div_ceil(count))
        } else {
            share
        }
    }

    /// Ends the block under way with the shards' totals `now` and `open` connections (without wall timestamps).
    #[cfg(test)]
    fn close(&mut self, now: Served, open: u64) {
        self.close_at(now, open, None);
    }

    /// Ends the block under way with `now`, `open` connections, and process-wide monotonic time `now_ns`.
    fn close_at(&mut self, now: Served, open: u64, now_ns: Option<u64>) {
        let block = now.since(self.began);
        let prev_ns = self.began_ns;
        self.began = now;
        self.began_ns = now_ns;
        self.open = open;
        if std::mem::take(&mut self.moving) {
            self.opened = now;
            self.opened_ns = now_ns;
            self.window_max_open = 0;
            return;
        }
        if block.requests == 0 {
            return;
        }
        if block.spent_ns > 0 {
            self.close_spent(now, block, now_ns);
        } else {
            self.close_throughput(now, block, open, prev_ns, now_ns);
        }
    }

    /// Explicit per-request duration mode ([`SocketPlacement::record_request`]).
    fn close_spent(&mut self, now: Served, block: Served, now_ns: Option<u64>) {
        let Some(took) = block.mean() else { return };
        if let Some(mean) = self.means.get_mut(self.filled) {
            *mean = took;
        }
        self.filled = self.filled.saturating_add(1);
        if self.filled < BLOCKS {
            return;
        }
        // At most twice the last, so a request held up for long lengthens the next window and not the ones after.
        let asked = now.since(self.opened).asks().unwrap_or(self.length);
        self.length = asked.min(self.length.saturating_mul(2));
        self.opened = now;
        self.opened_ns = now_ns;
        self.filled = 0;
        let count = self.climb.count;
        self.climb.judge(Window::of(&self.means));
        self.moving = self.climb.count != count;
    }

    /// Active shards are CPU-saturated when total work reaches at least half of their combined
    /// wall capacity (`u >= 1/2`, the exact binary-doubling utilization point); in that regime
    /// `work_ns / wall_ns` is capacity-censored by `count`.
    fn is_saturated(&self, work_ns: u64, wall_ns: u64) -> bool {
        let count_u128 = u128::try_from(self.climb.count).unwrap_or(u128::MAX);
        wall_ns > 0
            && u128::from(work_ns).saturating_mul(2)
                >= count_u128.saturating_mul(u128::from(wall_ns))
    }

    /// Pure event-driven aggregate throughput mode ([`SocketPlacement::record_served`]): judges `Climb` on
    /// aggregate wall time per completed request (`wall_ns / requests`, in picoseconds for precision) and
    /// sizes directly to measured active-core demand (`ceil(work_ns / wall_ns)`) when a workload starts or shifts
    /// below the active shard count.
    fn close_throughput(
        &mut self,
        now: Served,
        block: Served,
        open: u64,
        prev_ns: Option<u64>,
        now_ns: Option<u64>,
    ) {
        let (Some(prev_ns), Some(now_ns)) = (prev_ns, now_ns) else {
            self.opened = now;
            self.opened_ns = now_ns;
            self.window_max_open = 0;
            return;
        };
        let wall_ns = now_ns.saturating_sub(prev_ns);
        self.window_max_open = self.window_max_open.max(open);
        // Physical unit conversion: 1 ns = 1,000 ps avoids integer truncation at multi-million QPS.
        let pace_ps = u64::try_from(
            u128::from(wall_ns)
                .saturating_mul(1_000)
                .checked_div(u128::from(block.requests))
                .unwrap_or(0),
        )
        .unwrap_or(u64::MAX);
        if let Some(mean) = self.means.get_mut(self.filled) {
            *mean = pace_ps;
        }
        self.filled = self.filled.saturating_add(1);
        if self.filled < BLOCKS {
            return;
        }
        let window_served = now.since(self.opened);
        let window_wall_ns = self
            .opened_ns
            .map_or(0, |opened_ns| now_ns.saturating_sub(opened_ns));
        let window_open = self.window_max_open;
        self.opened = now;
        self.opened_ns = Some(now_ns);
        self.filled = 0;
        self.window_max_open = 0;
        self.judge_throughput_window(window_served, window_wall_ns, window_open);
    }

    /// Evaluates one completed throughput window after all [`BLOCKS`] samples are collected.
    fn judge_throughput_window(
        &mut self,
        window_served: Served,
        window_wall_ns: u64,
        window_open: u64,
    ) {
        let window = Window::of(&self.means);
        let prev_count = self.climb.count;
        let open_cap = self.open_shard_cap(window_open);
        let prev_open_cap = self.prev_open_cap;
        // Require a lower concurrency cap to persist across two consecutive windows before
        // down-clamping so transient connect/disconnect ramps (`32 -> 0 -> 1 -> 32`) never
        // collapse active shards, while scale-up reacts immediately on `open_cap`.
        let sustained_cap = open_cap.max(prev_open_cap);
        let concurrency_grew = open_cap > prev_open_cap && self.climb.count < open_cap;
        self.prev_open_cap = open_cap;

        let saturated = self.is_saturated(window_served.work_ns, window_wall_ns);
        let workload_changed = matches!(self.climb.stage, Stage::Keeping { .. })
            && self
                .climb
                .began
                .is_some_and(|began| window.faster_than(began) || began.faster_than(window));
        let became_saturated = matches!(self.climb.stage, Stage::Keeping { .. })
            && saturated
            && self.climb.count < open_cap
            && (!self.climb.began_saturated || workload_changed);

        let mut woke = false;
        if concurrency_grew || became_saturated {
            self.length = shortest_block().max(window_open);
            self.prev_width_permille = u64::MAX;
            if matches!(self.climb.stage, Stage::Keeping { .. }) {
                if window.width_permille() > CONVERGED_WIDTH_PERMILLE {
                    self.climb.wake_for_more(None, saturated);
                    return;
                }
                self.climb.wake_for_more(Some(window), saturated);
                woke = true;
            }
        }

        let urgent_scale_up = saturated && self.climb.count < open_cap;
        let can_grow = sustained_cap > 1
            && !urgent_scale_up
            && !matches!(self.climb.stage, Stage::Keeping { rest } if rest > 0);
        let aliased = if woke {
            false
        } else {
            self.adapt_throughput_length(window, window_open, sustained_cap, can_grow)
        };
        let demand = demand_shards(
            window_served.work_ns,
            window_served.queue_ns,
            window_wall_ns,
            sustained_cap,
        );
        let unqueued = window_served.queue_ns == 0;
        let sub_half_core = window_wall_ns > 0
            && u128::from(window_served.work_ns).saturating_mul(2) < u128::from(window_wall_ns);

        if (!self.sized && demand < self.climb.count)
            || (window.width_permille() <= CONVERGED_WIDTH_PERMILLE
                && workload_changed
                && unqueued
                && demand == 1
                && sub_half_core
                && self.climb.count > 1)
        {
            self.sized = true;
            self.climb.jump_to(demand, Toward::More);
            self.moving = self.climb.count != prev_count;
            return;
        }
        self.sized = true;
        if self.climb.count > sustained_cap {
            self.climb.jump_to(sustained_cap, Toward::Fewer);
            self.moving = self.climb.count != prev_count;
            return;
        }
        let resolved_try = matches!(
            self.climb.stage,
            Stage::Trying { against }
                if window.faster_than(against) || against.faster_than(window)
        );
        if aliased && !resolved_try && !urgent_scale_up {
            return;
        }
        let stalled_above_demand = !saturated
            && matches!(
                self.climb.stage,
                Stage::Trying { against }
                    if !window.faster_than(against) && window.midpoint() >= against.midpoint()
            )
            && self.climb.toward == Toward::More
            && self.climb.count > self.climb.kept
            && demand <= self.climb.kept;
        self.climb
            .judge_throughput(window, sustained_cap, saturated, stalled_above_demand);
        self.moving = self.climb.count != prev_count;
    }

    /// Upper bound on shards that `open` connections can occupy (pigeonhole principle).
    fn open_shard_cap(&self, open: u64) -> usize {
        if open > 0 {
            usize::try_from(open)
                .unwrap_or(self.climb.shards)
                .clamp(1, self.climb.shards)
        } else {
            self.climb.shards
        }
    }

    /// Adapts `length` in throughput mode from the completed window's relative block spread against
    /// [`CONVERGED_WIDTH_PERMILLE`]. Returns `true` while doubling to smooth sub-wave aliasing, stopping as
    /// soon as doubling fails to narrow the spread (host jitter) or reaches one base window (`BLOCKS * floor`),
    /// resetting to `floor` when only one shard can serve (`sustained_cap <= 1`), and pausing growth while resting.
    fn adapt_throughput_length(
        &mut self,
        window: Window,
        open: u64,
        sustained_cap: usize,
        can_grow: bool,
    ) -> bool {
        let floor = shortest_block().max(open);
        let ceiling = floor.saturating_mul(u64::try_from(BLOCKS).unwrap_or(1));
        if sustained_cap <= 1 {
            self.length = floor;
            self.prev_width_permille = u64::MAX;
            return false;
        }
        if self.length < floor {
            self.length = floor;
            self.prev_width_permille = u64::MAX;
            return true;
        }
        if self.length > ceiling {
            self.length = ceiling;
            self.prev_width_permille = u64::MAX;
        }
        let width_permille = window.width_permille();
        if width_permille > CONVERGED_WIDTH_PERMILLE {
            if !can_grow {
                self.prev_width_permille = u64::MAX;
                return false;
            }
            let narrowed = width_permille < self.prev_width_permille;
            if narrowed {
                let doubled = self.length.saturating_mul(2);
                if doubled <= ceiling {
                    self.prev_width_permille = width_permille;
                    self.length = doubled;
                    return true;
                }
                self.prev_width_permille = u64::MAX;
                return false;
            }
            self.prev_width_permille = width_permille;
            self.length = (self.length >> 1).max(floor);
            return false;
        }
        self.prev_width_permille = u64::MAX;
        if width_permille <= (CONVERGED_WIDTH_PERMILLE >> 1) && self.length > floor {
            self.length = (self.length >> 1).max(floor);
        }
        false
    }
}

/// Active-core demand combining cycle-average CPU utilization and burst queueing concurrency
/// (`ceil((work_ns + 2 * queue_ns) / wall_ns)`), clamped to `[1, cap]`.
///
/// By Little's Law, a synchronized wave of `B` equal-work requests on one shard accumulates
/// `queue_ns = (B - 1) / 2 * work_ns`, so `work_ns + 2 * queue_ns = B * work_ns`. When requests
/// never queue behind siblings (`queue_ns == 0`), this reduces identically to `ceil(work_ns / wall_ns)`.
fn demand_shards(work_ns: u64, queue_ns: u64, wall_ns: u64, cap: usize) -> usize {
    if wall_ns > 0 {
        let effective = u128::from(work_ns).saturating_add(u128::from(queue_ns).saturating_mul(2));
        let cores = effective.div_ceil(u128::from(wall_ns));
        usize::try_from(cores).unwrap_or(cap).clamp(1, cap)
    } else {
        cap
    }
}

/// The fewest requests a mean is taken of.
fn shortest_block() -> u64 {
    u64::try_from(MIN_SAMPLES).unwrap_or(u64::MAX)
}

/// What one shard publishes of the socket requests it serves, kept in its registry entry. Shape: on cache lines
/// of its own (the largest we target, Apple silicon's 128 bytes): the shard writes here at every request, and
/// another shard reads it once a block.
#[repr(align(128))]
#[derive(Debug, Default)]
pub(crate) struct Seat {
    /// [`Served`].
    requests: AtomicU64,
    spent_ns: AtomicU64,
    squares: AtomicU64,
    work_ns: AtomicU64,
    queue_ns: AtomicU64,
    /// The block the shard last saw under way, and the requests it had answered by then.
    block: AtomicU64,
    answered: AtomicU64,
    /// The driver's wait that told the shard of the sockets it serves now, and when the first was taken up.
    told: AtomicU64,
    told_ns: AtomicU64,
    /// The count the shard last had no connection to give up for.
    spread: AtomicU64,
    /// The first shard of its runtime ([`SlotHolder::pack`]), and how many shards lie before this one.
    first: AtomicU64,
    place: AtomicU64,
    /// The runtime's [`Pace`], in its first shard's seat: a ring of one, empty while a shard closes a block.
    pace: OnceLock<Box<Ring<Pace>>>,
}

impl Seat {
    fn served(&self) -> Served {
        Served {
            requests: self.requests.load(Ordering::Relaxed),
            spent_ns: self.spent_ns.load(Ordering::Relaxed),
            squares: self.squares.load(Ordering::Relaxed),
            work_ns: self.work_ns.load(Ordering::Relaxed),
            queue_ns: self.queue_ns.load(Ordering::Relaxed),
        }
    }

    /// Counts a request of the shard's own, and says how many it answered since the block `under_way` began.
    fn answer(&self, spent_ns: u64, under_way: u64) -> u64 {
        let served = self.served().and(Served {
            requests: 1,
            spent_ns,
            squares: spent_ns.wrapping_mul(spent_ns),
            work_ns: 0,
            queue_ns: 0,
        });
        // One shard writes these, so each is a load and a store.
        self.spent_ns.store(served.spent_ns, Ordering::Relaxed);
        self.squares.store(served.squares, Ordering::Relaxed);
        self.requests.store(served.requests, Ordering::Relaxed);
        self.note_block_progress(served.requests, under_way)
    }

    /// Counts a completed request with non-overlapping shard execution time `work_ns` and in-shard
    /// ready-queue wait `queue_ns` for throughput placement.
    fn answer_served(&self, work_ns: u64, queue_ns: u64, under_way: u64) -> u64 {
        let requests = self.requests.load(Ordering::Relaxed).wrapping_add(1);
        let total_work = self.work_ns.load(Ordering::Relaxed).wrapping_add(work_ns);
        let total_queue = self.queue_ns.load(Ordering::Relaxed).wrapping_add(queue_ns);
        self.work_ns.store(total_work, Ordering::Relaxed);
        self.queue_ns.store(total_queue, Ordering::Relaxed);
        self.requests.store(requests, Ordering::Relaxed);
        self.note_block_progress(requests, under_way)
    }

    fn note_block_progress(&self, requests: u64, under_way: u64) -> u64 {
        if self.block.load(Ordering::Relaxed) != under_way {
            self.block.store(under_way, Ordering::Relaxed);
            self.answered
                .store(requests.wrapping_sub(1), Ordering::Relaxed);
        }
        requests.wrapping_sub(self.answered.load(Ordering::Relaxed))
    }
}

/// Format: the bits of [`Turn`]'s word its count takes, 1 to [`MAX_SHARDS`] (1,024).
const COUNT_BITS: u32 = 11;
const COUNT_MASK: u64 = (1 << COUNT_BITS) - 1;
/// Format: the bits its block takes, below the generation's 32.
const BLOCK_BITS: u32 = 21;
const BLOCK_MASK: u64 = (1 << BLOCK_BITS) - 1;

/// The block under way on a runtime's shards: one word, so a shard reads the count and its block together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Turn {
    /// The registration of the runtime's first shard, which no other runtime's is.
    generation: u32,
    /// Counts the blocks, wrapping.
    block: u64,
    /// How many of the runtime's shards serve sockets, 1 to all of them.
    count: usize,
}

impl Turn {
    fn pack(self) -> u64 {
        u64::from(self.generation) << (BLOCK_BITS + COUNT_BITS)
            | (self.block & BLOCK_MASK) << COUNT_BITS
            | (u64::try_from(self.count).unwrap_or(u64::MAX) & COUNT_MASK)
    }

    fn unpack(word: u64) -> Self {
        Self {
            generation: u32::try_from(word >> (BLOCK_BITS + COUNT_BITS)).unwrap_or(0),
            block: (word >> COUNT_BITS) & BLOCK_MASK,
            count: usize::try_from(word & COUNT_MASK).unwrap_or(1),
        }
    }
}

/// What a runtime's shards are told: read by each at every request, on a line of its own that one shard writes
/// once a block.
#[repr(align(128))]
struct Told {
    /// [`Turn`].
    turn: AtomicU64,
    /// How many requests a shard answers before it closes the block ([`Pace::share`]).
    share: AtomicU64,
}

/// Each runtime's, by its first shard's id: static as the registry's slots are, so a shard reads it with no pin
/// and no handle to count, and a word that outlived its runtime is told by its generation.
static TOLD: [Told; MAX_SHARDS] = [const {
    Told {
        turn: AtomicU64::new(0),
        share: AtomicU64::new(0),
    }
}; MAX_SHARDS];

/// Which shards serve a served address's connections ([`Serving::placement`], [`TcpStream::placement`]).
///
/// A runtime's sockets are served by its first [`SocketPlacement::active_shards`] shards: as many as answer
/// soonest, found by measuring and followed as the load changes. The server tells it of each request
/// ([`SocketPlacement::record_request`]), and moves a session that waits for its client where
/// [`SocketPlacement::shed_target`] says ([`SocketPlacement::migrate`]). Until it is told of requests every
/// shard serves, as the runtime's other work does throughout: a shared-memory listener
/// ([`crate::shm::ShmListener`]) asks nothing of it.
///
/// A plain value, copied with no count to keep: one that outlived its runtime places nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SocketPlacement {
    /// The runtime's first shard.
    first: SlotHolder,
    /// The address's count cell of that shard ([`Counts`]).
    counts: CellRef,
}

impl SocketPlacement {
    /// Seats `holders`, the runtime's shards in order, and starts its count at all of them, unless an address
    /// served before this one did.
    fn seat(self, holders: &[SlotHolder]) -> Result<(), RtError> {
        for (place, holder) in (0u64..).zip(holders) {
            let _ = registry::with_holder(*holder, |entry| {
                let seat = &entry.sockets;
                seat.place.store(place, Ordering::Relaxed);
                seat.first.store(self.first.pack(), Ordering::Release);
            });
        }
        let pace = Pace::new(holders.len());
        let share = pace.share();
        let ring = Ring::new(1)?;
        let _ = ring.push(pace);
        let ring = Box::new(ring);
        let _ = registry::with_holder(self.first, |entry| entry.sockets.pace.set(ring));
        let Some(told) = self.told() else {
            return Ok(());
        };
        let seen = told.turn.load(Ordering::Acquire);
        if Turn::unpack(seen).generation != self.first.generation() {
            told.share.store(share, Ordering::Relaxed);
            let turn = Turn {
                generation: self.first.generation(),
                block: 0,
                count: holders.len(),
            };
            let _ =
                told.turn
                    .compare_exchange(seen, turn.pack(), Ordering::AcqRel, Ordering::Acquire);
        }
        Ok(())
    }

    /// The placement of the address whose count cell `count` is.
    pub(super) fn of(count: CellRef) -> Option<Self> {
        let here = shard_of(count)?;
        let first =
            registry::with_entry(here.0, |entry| entry.sockets.first.load(Ordering::Acquire))
                .and_then(SlotHolder::unpack)?;
        let counts = Counts::from(count)
            .find(|count| shard_of(*count).is_some_and(|shard| shard.0 == first.shard()))?;
        Some(Self { first, counts })
    }

    fn told(&self) -> Option<&'static Told> {
        TOLD.get(usize::from(self.first.shard()))
    }

    /// The block under way, while the runtime is the one this was made for.
    fn turn(&self) -> Option<Turn> {
        let turn = Turn::unpack(self.told()?.turn.load(Ordering::Acquire));
        Some(turn).filter(|turn| turn.generation == self.first.generation())
    }

    /// The calling shard's seat, where it is one of the runtime's.
    fn here<R>(&self, f: impl FnOnce(&ShardContext, &Seat) -> R) -> Option<R> {
        registry::with_current(|shard| {
            let seat = &shard.entry?.sockets;
            let ours = seat.first.load(Ordering::Relaxed) == self.first.pack();
            ours.then(|| f(shard, seat))
        })
        .flatten()
    }

    /// How many of the runtime's shards serve sockets now: 1 to all of them, and 0 once the runtime is gone.
    pub fn active_shards(&self) -> usize {
        self.turn().map_or(0, |turn| turn.count)
    }

    /// When the shard was told that the socket the caller just waited for is ready, by the shard's clock
    /// ([`crate::futures::now_ns`]): what [`SocketPlacement::record_request`]'s time is counted from. Asked for
    /// as the wait ends.
    ///
    /// One wait of the driver's tells a shard of all that is ready, and a session polled behind the others
    /// waited for them. So this is when the first session of that wait was taken up: a time counted from the
    /// caller's own start would leave the wait out, and with it all that more shards are for.
    pub fn ready_ns(&self) -> u64 {
        self.here(|shard, seat| {
            let (wait, now) = (shard.wait_epoch.get(), shard.now_ns());
            if seat.told.load(Ordering::Relaxed) == wait {
                return seat.told_ns.load(Ordering::Relaxed);
            }
            seat.told.store(wait, Ordering::Relaxed);
            seat.told_ns.store(now, Ordering::Relaxed);
            now
        })
        .unwrap_or_else(crate::futures::now_ns)
    }

    /// Returns `(ready_ns, start_ns)` from a single reading of the shard clock: identical (`queue = 0`)
    /// for the first session woken in a driver wait, while subsequent sessions woken in the same wait see
    /// `start_ns - ready_ns` equal to the time queued behind earlier siblings.
    pub fn ready_and_now_ns(&self) -> (u64, u64) {
        self.here(|shard, seat| {
            let (wait, now) = (shard.wait_epoch.get(), shard.now_ns());
            if seat.told.load(Ordering::Relaxed) == wait {
                return (seat.told_ns.load(Ordering::Relaxed), now);
            }
            seat.told.store(wait, Ordering::Relaxed);
            seat.told_ns.store(now, Ordering::Relaxed);
            (now, now)
        })
        .unwrap_or_else(|| {
            let now = crate::futures::now_ns();
            (now, now)
        })
    }

    /// Counts a request answered on this shard, `elapsed` after its socket was ready
    /// ([`SocketPlacement::ready_ns`]): the time the request waited for other sessions of the shard included.
    /// Two loads and a few stores on the shard's own line; the shard that fills a block of requests judges it.
    pub fn record_request(&self, elapsed: Duration) {
        let Some(turn) = self.turn() else { return };
        let share = self
            .told()
            .map_or(u64::MAX, |told| told.share.load(Ordering::Relaxed));
        let answered = self.here(|_, seat| seat.answer(nanos(elapsed), turn.block));
        if answered.is_some_and(|answered| answered >= share) {
            self.close_block(turn);
        }
    }

    /// Counts a completed request with non-overlapping shard execution time `work` and in-shard
    /// ready-queue wait `queue`, judging shard placement on aggregate wall-clock throughput
    /// (`wall_ns / requests`) and burst-aware active-core demand (`(work_ns + 2 * queue_ns) / wall_ns`).
    pub fn record_served(&self, work: Duration, queue: Duration) {
        let Some(turn) = self.turn() else { return };
        let share = self
            .told()
            .map_or(u64::MAX, |told| told.share.load(Ordering::Relaxed));
        let answered =
            self.here(|_, seat| seat.answer_served(nanos(work), nanos(queue), turn.block));
        if answered.is_some_and(|answered| answered >= share) {
            self.close_block(turn);
        }
    }

    /// Closes the block `turn` is of, unless another shard did or is about to.
    #[cold]
    fn close_block(&self, turn: Turn) {
        let _ = registry::with_holder(self.first, |entry| {
            let Some(place) = entry.sockets.pace.get() else {
                return;
            };
            let Some(mut pace) = place.pop() else { return };
            if let (Some(told), Some(now)) = (self.told(), self.turn())
                && now.block == turn.block
                && let Some((served, open)) = self.totals(pace.climb.shards)
            {
                pace.close_at(served, open, Some(monotonic_ns()));
                told.share.store(pace.share(), Ordering::Relaxed);
                let next = Turn {
                    block: now.block.wrapping_add(1),
                    count: pace.climb.count,
                    ..now
                };
                told.turn.store(next.pack(), Ordering::Release);
            }
            let _ = place.push(pace);
        });
    }

    /// What the runtime's `shards` answered together, and this address's open connections; `None` once the
    /// address is served no more and its cells no longer name them all.
    fn totals(&self, shards: usize) -> Option<(Served, u64)> {
        let mut seen = 0usize;
        let mut together = (Served::default(), 0u64);
        for count in Counts::from(self.counts) {
            let served = registry::with_entry(shard_of(count)?.0, |entry| entry.sockets.served())?;
            together = (
                together.0.and(served),
                together.1.saturating_add(open(count)),
            );
            seen = seen.saturating_add(1);
        }
        if seen != shards {
            return None;
        }
        Some(together)
    }

    /// Where a new connection goes: the shard with the fewest open among those that serve sockets, or, where
    /// not even that one has room ([`has_room`]), among them all.
    fn takes<'a>(
        &self,
        targets: &'a [(SlotHolder, HeldCell)],
    ) -> Option<&'a (SlotHolder, HeldCell)> {
        let least = |among: usize| {
            targets
                .iter()
                .take(among)
                .min_by_key(|(_, count)| open(count.get()))
        };
        least(self.active_shards())
            .filter(|(_, count)| has_room(open(count.get())))
            .or_else(|| least(targets.len()))
    }

    /// Where the calling shard should move a session that waits for its client, or `None` to keep it: a shard
    /// that no longer serves sockets moves them all to the shards that do, and once the count changed, one that
    /// does moves what it has over the least-loaded's, so a shard added gets its share. Each move evens two
    /// shards out, so the moves end. A few loads of the shard's own line while there is nothing to move.
    pub fn shed_target(&self) -> Option<ShardId> {
        let turn = self.turn()?;
        let count = u64::try_from(turn.count).unwrap_or(u64::MAX);
        let place = self
            .here(|_, seat| {
                let place = seat.place.load(Ordering::Relaxed);
                let spread = seat.spread.load(Ordering::Relaxed);
                Some(place).filter(|place| *place >= count || spread != count)
            })
            .flatten()?;
        let target = self.spreads(turn.count, place);
        if target.is_none() {
            let _ = self.here(|_, seat| seat.spread.store(count, Ordering::Relaxed));
        }
        target
    }

    /// The least-loaded of the first `count` shards, where the shard at `place` has a session to give it.
    #[cold]
    fn spreads(&self, count: usize, place: u64) -> Option<ShardId> {
        let least = Counts::from(self.counts)
            .take(count)
            .min_by_key(|count| open(*count))?;
        let serves = usize::try_from(place).is_ok_and(|place| place < count);
        let held = usize::try_from(place)
            .ok()
            .and_then(|place| Counts::from(self.counts).nth(place))
            .map_or(0, open);
        let evens = !serves || held > open(least).saturating_add(1);
        shard_of(least).filter(|_| evens && has_room(open(least)))
    }

    /// Moves `stream` and its session's `state` to the shard `target`, where `resume` goes on with both: its
    /// future is made there, so it never crosses a thread and need not be `Send`. Called on the stream's shard,
    /// with no wait on the stream under way. Never waits.
    ///
    /// The connection keeps its budget slot and is counted on `target` from here on. Refused with the stream and
    /// the state as they were, still counted here: `ShardGone` where `target` serves no connection of this
    /// address or is shutting down, `ControlFull` where its queue is, `Capacity` at the cell table's bound, and
    /// `NotOnShardThread` off a shard. Where `target` turns out to have no task to spare the session comes back,
    /// and `resume` goes on with it here.
    pub fn migrate<S, T, H, F>(
        &self,
        stream: T,
        state: S,
        target: ShardId,
        resume: H,
    ) -> Result<(), (T, S, RtError)>
    where
        S: Send + 'static,
        T: MovableStream,
        H: FnOnce(T, S) -> F + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        let Some(here) = registry::current_shard() else {
            return Err((stream, state, RtError::NotOnShardThread));
        };
        let moving = Moving {
            stream,
            state,
            resume,
            left: ShardId(here),
        };
        moving
            .to(target)
            .map_err(|(moving, refusal)| (moving.stream, moving.state, refusal))
    }
}

/// Whether a shard with `open` of an address's connections takes another for sure: a session handed over holds
/// two of its tasks until it runs, the one that brought it and its own. The caller's shard stands for every
/// other of its runtime, which are built alike.
fn has_room(open: u64) -> bool {
    registry::with_current(|shard| shard.tasks.capacity())
        .and_then(|tasks| u64::try_from(tasks).ok())
        .is_some_and(|tasks| open.saturating_mul(2) < tasks)
}

/// A session between two shards.
struct Moving<S, T, H> {
    stream: T,
    state: S,
    resume: H,
    /// The shard it left.
    left: ShardId,
}

impl<S, T, H, F> Moving<S, T, H>
where
    S: Send + 'static,
    T: MovableStream,
    H: FnOnce(T, S) -> F + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    /// Sends the session to `target`, or hands it back whole. The stream goes as it is, its socket withdrawn
    /// from this shard's driver as `target` takes it: every refusal comes before that.
    fn to(mut self, target: ShardId) -> Result<(), (Self, RtError)> {
        let gone = RtError::ShardGone { shard: target.0 };
        let Some(from) = self.stream.counted_in() else {
            return Err((self, gone));
        };
        let from = HeldCell::retained(from.0);
        let count = Counts::from(from.get()).find(|count| shard_of(*count) == Some(target));
        let (Some(count), Some(holder)) = (count, registry::holder_of(target.0)) else {
            return Err((self, gone));
        };
        let (sender, receiver) = match oneshot::<Parcel<S, T, H, F>>() {
            Ok(ends) => ends,
            Err(refusal) => return Err((self, refusal)),
        };
        let launch = async move {
            if let Ok(parcel) = receiver.await {
                // Refused a task, the session drops in its parcel, which takes it back.
                let _ = crate::futures::spawn_detached(parcel.opened());
            }
        };
        let request = Box::new(SpawnRequest::new(Box::pin(launch), None));
        if let Err(refusal) = registry::send_control_to_holder(holder, Control::Spawn(request)) {
            return Err((self, refusal));
        }
        self.stream.count_in(Count(count));
        let Err(unsent) = sender.send(Parcel {
            moving: Some(self),
            session: std::marker::PhantomData,
        }) else {
            return Ok(());
        };
        let (SyncError::Closed(mut parcel)
        | SyncError::Full(mut parcel)
        | SyncError::NotOnShardThread(mut parcel)) = unsent;
        match parcel.moving.take() {
            Some(mut moving) => {
                moving.stream.count_in(Count(from.get()));
                Err((moving, gone))
            }
            None => Ok(()),
        }
    }

    /// Goes on with the session on the current shard.
    async fn resumed(self) {
        let (owned, slot) = self.stream.into_parts();
        if let Ok(stream) = T::from_parts(owned, slot) {
            (self.resume)(stream, self.state).await;
        }
    }
}

/// A session on its way. Dropped unopened, for its target had no task to spare, it goes back to the shard it
/// left, whose own task for it ended; a session that has none there either closes.
struct Parcel<S, T, H, F>
where
    S: Send + 'static,
    T: MovableStream,
    H: FnOnce(T, S) -> F + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    moving: Option<Moving<S, T, H>>,
    session: std::marker::PhantomData<fn() -> F>,
}

impl<S, T, H, F> Parcel<S, T, H, F>
where
    S: Send + 'static,
    T: MovableStream,
    H: FnOnce(T, S) -> F + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    /// Takes the session out on the current shard and goes on with it.
    async fn opened(mut self) {
        let moving = self.moving.take();
        drop(self);
        if let Some(moving) = moving {
            moving.resumed().await;
        }
    }
}

impl<S, T, H, F> Drop for Parcel<S, T, H, F>
where
    S: Send + 'static,
    T: MovableStream,
    H: FnOnce(T, S) -> F + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    fn drop(&mut self) {
        let Some(mut moving) = self.moving.take() else {
            return;
        };
        let left = moving.left;
        let count = moving
            .stream
            .counted_in()
            .and_then(|count| Counts::from(count.0).find(|count| shard_of(*count) == Some(left)));
        let (Some(count), Some(holder)) = (count, registry::holder_of(left.0)) else {
            return;
        };
        moving.stream.count_in(Count(count));
        let launch = async move {
            let _ = crate::futures::spawn_detached(moving.resumed());
        };
        let request = Box::new(SpawnRequest::new(Box::pin(launch), None));
        let _ = registry::send_control_to_holder(holder, Control::Spawn(request));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::stats::Xorshift;

    /// Runs `climb` for `windows` windows of a load that takes `took(count)` at each count, every block alike,
    /// and returns the count each window was judged at.
    fn climbed(climb: &mut Climb, windows: usize, took: impl Fn(usize) -> u64) -> Vec<usize> {
        (0..windows)
            .map(|_| {
                let count = climb.count;
                climb.judge(Window::of(&[took(count); BLOCKS]));
                count
            })
            .collect()
    }

    /// A load answered soonest by `best` shards, a shard's difference either way costing `step`.
    fn soonest_at(best: usize, step: u64) -> impl Fn(usize) -> u64 {
        move |count| 10_000 + step * u64::try_from(count.abs_diff(best)).unwrap()
    }

    /// Do: climb from 18 shards where four answer soonest, as point SELECTs' do on macOS; then where all 18 do, as
    /// batches of 64 do and as a system without the lock does. Expect: down a shard a window to four, one past it
    /// and back; then, from the window that tells of the change, up a shard a window to 18.
    #[test]
    fn the_count_steps_down_to_the_fewest_that_answer_sooner_and_up_again() {
        let mut climb = Climb::new(18);
        let down = climbed(&mut climb, 18, soonest_at(4, 100));
        assert_eq!(down[..16], (3..=18).rev().collect::<Vec<_>>());
        assert_eq!((climb.kept, &down[16..]), (4, &[4, 5][..]));
        let up = climbed(&mut climb, 40, soonest_at(18, 100));
        assert_eq!(climb.kept, 18, "{up:?}");
        let steps = up.windows(2).filter(|pair| pair[1] == pair[0] + 1).count();
        assert!(steps >= 13, "a shard at a time: {up:?}");
        assert!(
            up.iter().position(|count| *count == 18).unwrap() <= 18,
            "{up:?}"
        );
    }

    /// Do: keep one load on a climb that found its count, for a thousand windows. Expect: the count kept
    /// throughout, left for a window on each side between rests that double: ten rests at most fit (1 + 2 + … +
    /// 512 is 1,023), so twenty windows away at most; and no longer left at all where there is nothing beside it.
    #[test]
    fn a_load_that_stays_keeps_its_count() {
        for best in [1, 4, 18] {
            let mut climb = Climb::new(18);
            climbed(&mut climb, 64, soonest_at(best, 100));
            let counts = climbed(&mut climb, 1_000, soonest_at(best, 100));
            let away = counts.iter().filter(|count| **count != best).count();
            assert!(away <= 20, "{away} windows away from {best}");
            assert_eq!(climb.kept, best);
        }
        let mut one = Climb::new(1);
        assert!(
            climbed(&mut one, 1_000, |_| 7)
                .iter()
                .all(|count| *count == 1)
        );
    }

    /// Do: rest on a count for long, then let the load change in the midst of a window, and another drift a little
    /// a window, each too little to tell from the one before. Expect: both told, the first by the next window.
    #[test]
    fn a_change_is_told_however_it_falls_on_the_windows() {
        let mut climb = Climb::new(18);
        climbed(&mut climb, 1_000, soonest_at(4, 100));
        while climb.stage == (Stage::Keeping { rest: 0 }) || climb.count != 4 {
            climb.judge(Window::of(&[soonest_at(4, 100)(climb.count); BLOCKS]));
        }
        climb.judge(Window::of(&[10_000, 10_000, 30_000, 50_000, 50_000]));
        assert_eq!(climb.count, 4, "a window of both loads tells neither apart");
        climb.judge(Window::of(&[50_000; BLOCKS]));
        assert_ne!(climb.count, 4, "the search began again");

        let mut climb = Climb::new(18);
        climbed(&mut climb, 1_000, soonest_at(4, 100));
        let drifts = (0..200u64).map(|window| 10_000 + 10 * window);
        let wide = |took: u64| [took - 50, took - 20, took, took + 20, took + 50];
        let mut counts = Vec::new();
        for took in drifts {
            counts.push(climb.count);
            climb.judge(Window::of(&wide(took)));
        }
        let away = counts.iter().filter(|count| **count != 4).count();
        assert!(away >= 10, "{away} windows spent looking: {counts:?}");
    }

    /// Do: climb where the shards make no difference. Expect: every count tried and none kept but the first, for
    /// no other answered sooner.
    #[test]
    fn a_count_that_answers_no_sooner_is_not_kept() {
        let mut climb = Climb::new(6);
        let counts = climbed(&mut climb, 200, |_| 5_000);
        assert_eq!(climb.kept, 6);
        assert_eq!(counts[..7], [6, 5, 4, 3, 2, 1, 6]);
    }

    /// `requests` that each took `took`.
    fn alike(requests: u64, took: u64) -> Served {
        Served {
            requests,
            spent_ns: requests * took,
            squares: requests * took * took,
            work_ns: 0,
            queue_ns: 0,
        }
    }

    /// The requests of one block, whose mean is `took` give or take a twentieth, drawn from `rng`.
    fn block(pace: &Pace, rng: &mut Xorshift, took: u64) -> Served {
        let requests = pace.share() * u64::try_from(pace.climb.count).unwrap();
        let off = u64::try_from(rng.below(101)).unwrap();
        alike(requests, took * 95 / 100 + took * off / 1_000)
    }

    /// Do: pace a load whose blocks differ by a tenth between the fastest and the slowest, and whose requests
    /// take 2.4 % less for each shard fewer down to six, as 18 to nine shards measured (2.4 % a shard): less than
    /// any one window tells. Then let the load change to one every shard is for. Expect: the count found all the
    /// same, within what a window tells of the soonest, and within it again after the change.
    #[test]
    fn steps_too_small_to_tell_add_up_to_one_that_is_told() {
        let mut rng = Xorshift::new(Xorshift::SEED);
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut run = |pace: &mut Pace, blocks: usize, took: &dyn Fn(usize) -> u64| {
            for _ in 0..blocks {
                served = served.and(block(pace, &mut rng, took(pace.climb.count)));
                pace.close(served, 32);
            }
        };
        let fewer = |count: usize| 10_000 + 240 * u64::try_from(count.abs_diff(6)).unwrap();
        run(&mut pace, 3_000, &fewer);
        let kept = fewer(pace.climb.kept);
        assert!(kept <= 11_000, "{:?} takes {kept}", pace.climb);
        let more = |count: usize| 200_000 / u64::try_from(count).unwrap();
        run(&mut pace, 3_000, &more);
        assert!(more(pace.climb.kept) <= 200_000 / 18 * 11 / 10);
    }

    /// Do: end a window that lowers the count, then a block of requests that waited on moving sockets, a
    /// thousand times slower. Expect: that block is let go, as long as every open connection needs to move, and
    /// the count judged by the ones after it.
    #[test]
    fn the_block_in_which_sockets_move_is_not_judged() {
        let mut pace = Pace::new(2);
        let mut served = Served::default();
        let mut end = |pace: &mut Pace, took: u64| {
            served = served.and(alike(pace.share(), took));
            pace.close(served, 5_000);
        };
        for _ in 0..BLOCKS {
            end(&mut pace, 1_000);
        }
        assert_eq!((pace.climb.count, pace.moving), (1, true));
        assert_eq!(pace.share(), 5_000, "one for each open connection");
        end(&mut pace, 1_000_000);
        for _ in 0..BLOCKS {
            end(&mut pace, 500);
        }
        assert_eq!(pace.climb.kept, 1, "judged by the blocks after the move");
    }

    /// Do: pace requests all alike; then ones that take nothing or twice the mean, whose spread is their mean; then
    /// blocks a tenth apart, of requests alike; then one request held a second. Expect: the fewest requests a mean
    /// is taken of; then the 1,600 that spread asks (⌈1.96 / 0.05⌉², 40 squared), reached by doubling and not
    /// passed; the fewest again, for longer blocks tell no more of what holds whole blocks up; and one doubling for
    /// the request held.
    #[test]
    fn a_block_is_as_long_as_the_spread_of_its_requests_asks() {
        let mut pace = Pace::new(1);
        let mut served = Served::default();
        let mut window = |pace: &mut Pace, block: &dyn Fn(usize, u64) -> Served| {
            for at in 0..BLOCKS {
                served = served.and(block(at, pace.length));
                pace.close(served, 0);
            }
            pace.length
        };
        let floor = shortest_block();
        let same = |_, requests| alike(requests, 4_000);
        assert_eq!(window(&mut pace, &same), floor);
        let spread = |_, requests: u64| Served {
            requests,
            spent_ns: requests * 4_000,
            squares: requests * 8_000 * 8_000 / 2,
            work_ns: 0,
            queue_ns: 0,
        };
        let lengths = [0; 8].map(|_| window(&mut pace, &spread));
        let [two, four, eight, sixteen] = [2, 4, 8, 16].map(|times| times * floor);
        assert_eq!(lengths[..4], [two, four, eight, sixteen]);
        assert_eq!(lengths[4..], [1_600; 4]);
        let apart = |at, requests| alike(requests, [3_800, 4_200, 3_900, 4_100, 4_000][at]);
        assert_eq!(window(&mut pace, &apart), floor);
        let held = |at, requests| match at {
            2 => alike(requests - 1, 4_000).and(alike(1, 1_000_000_000)),
            _ => alike(requests, 4_000),
        };
        assert_eq!(window(&mut pace, &held), two);
        assert_eq!(window(&mut pace, &same), floor);
    }

    /// The word a shard reads at every request holds the widest values of each part.
    #[test]
    fn a_turns_word_holds_its_parts() {
        for (generation, block, count) in [
            (2, 0, 1),
            (u32::MAX, BLOCK_MASK, MAX_SHARDS),
            (7, 1 << 20, 18),
        ] {
            let turn = Turn {
                generation,
                block,
                count,
            };
            assert_eq!(Turn::unpack(turn.pack()), turn);
        }
        let wrapped = Turn {
            generation: 9,
            block: BLOCK_MASK + 1,
            count: 3,
        };
        assert_eq!(
            Turn::unpack(wrapped.pack()),
            Turn {
                block: 0,
                ..wrapped
            }
        );
    }

    /// The totals wrap, and what was served between two of them does not.
    #[test]
    fn totals_that_wrapped_still_tell_what_was_served_between() {
        let before = Served {
            requests: u64::MAX,
            spent_ns: u64::MAX - 5,
            squares: u64::MAX - 1,
            work_ns: u64::MAX - 3,
            queue_ns: u64::MAX - 7,
        };
        let between = alike(3, 30);
        assert_eq!(before.and(between).since(before), between);
    }

    /// Drives throughput-mode `Pace::close_at` for `blocks` blocks, where each block of `reqs` requests takes
    /// `(wall_ns, work_ns, queue_ns)`.
    fn drive_throughput_queued(
        pace: &mut Pace,
        served: &mut Served,
        clock_ns: &mut u64,
        open: u64,
        blocks: usize,
        mut model: impl FnMut(usize, u64) -> (u64, u64, u64),
    ) -> Vec<usize> {
        (0..blocks)
            .map(|_| {
                let count = pace.climb.count;
                let reqs = pace.share() * u64::try_from(count).unwrap();
                let (wall, work, queue) = model(count, reqs);
                *clock_ns = clock_ns.wrapping_add(wall);
                *served = served.and(Served {
                    requests: reqs,
                    spent_ns: 0,
                    squares: 0,
                    work_ns: work,
                    queue_ns: queue,
                });
                pace.close_at(*served, open, Some(*clock_ns));
                count
            })
            .collect()
    }

    /// Drives throughput-mode `Pace::close_at` for unqueued workloads (`queue_ns = 0`).
    fn drive_throughput(
        pace: &mut Pace,
        served: &mut Served,
        clock_ns: &mut u64,
        open: u64,
        blocks: usize,
        mut model: impl FnMut(usize, u64) -> (u64, u64),
    ) -> Vec<usize> {
        drive_throughput_queued(pace, served, clock_ns, open, blocks, |count, reqs| {
            let (wall, work) = model(count, reqs);
            (wall, work, 0)
        })
    }

    /// Do: 32 clients blocked on 4 ms flush latency using 0.57 total server cores across an 18-shard runtime,
    /// where 1..3 shards clear the wave faster than 17 shards contending on `fd_lock`. Expect: jumps off 18
    /// shards on the first window instead of scattering across 17, and settles on the minimal fast shard count.
    #[test]
    fn throughput_mode_packs_low_cpu_io_bound_workload_without_scattering() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        // Pure drive-bound I/O (0.20 cores total; identical 30 us/req throughput at every shard count):
        // must converge straight to 1 shard and rest there rather than bouncing back to 18 shards.
        let counts = drive_throughput(&mut pace, &mut served, &mut clock, 32, 200, |_, reqs| {
            let wall = reqs * 30_000;
            (wall, wall / 5)
        });
        assert_eq!(
            pace.climb.kept, 1,
            "pure I/O-bound <1-core load must keep 1 shard: {counts:?}"
        );
        let steady = &counts[counts.len() / 2..];
        let at_one = steady.iter().filter(|&&c| c == 1).count();
        assert!(
            at_one * 10 >= steady.len() * 8,
            "must stay concentrated at 1 shard, got {at_one}/{} ({steady:?})",
            steady.len()
        );

        // Bursty flush-bound workload like su:tcp:32:8 (0.57 avg cores, wave gap minimized around 3-4 shards,
        // degraded at 1 shard by CPU serialization and at 17-18 shards by fd_lock contention).
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let counts = drive_throughput(
            &mut pace,
            &mut served,
            &mut clock,
            32,
            300,
            |count, reqs| {
                let c = u64::try_from(count).unwrap();
                let gap_ns_per_req = 20_000 / c + c * 1_500;
                let wall = reqs * (22_000 + gap_ns_per_req);
                (wall, wall * 57 / 100)
            },
        );
        assert!(
            (2..=5).contains(&pace.climb.kept),
            "bursty flush-bound load must converge near 3-4 shards, never 17: kept={} ({counts:?})",
            pace.climb.kept
        );
    }

    /// Do: start on a low-CPU 1-shard regime, then switch to high-CPU parallel work whose aggregate throughput
    /// improves through 8 shards and degrades past 8 under contention, then switch to 18-core parallel work.
    /// Expect: scales smoothly up to 8 and retreats from contention, then scales up to 18 when all cores win.
    #[test]
    fn throughput_mode_scales_up_under_parallel_cpu_and_retreats_under_contention() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        // Phase 1: low-CPU -> packs to 1 shard.
        drive_throughput(&mut pace, &mut served, &mut clock, 32, 100, |_, reqs| {
            let wall = reqs * 30_000;
            (wall, wall / 4)
        });
        assert_eq!(pace.climb.kept, 1);

        // Phase 2: parallel CPU workload optimal at 6 shards (scales down wall/req until 6, then rises).
        let phase2 = drive_throughput(
            &mut pace,
            &mut served,
            &mut clock,
            32,
            400,
            |count, reqs| {
                let c = u64::try_from(count).unwrap();
                let ns_per_req = 1_000 + 200 * u64::try_from(count.abs_diff(6)).unwrap();
                let wall = reqs * ns_per_req;
                let work = wall.saturating_mul(c.min(6));
                (wall, work)
            },
        );
        assert_eq!(
            pace.climb.kept, 6,
            "parallel CPU load must climb to 6 and retreat from contention past 6: {phase2:?}"
        );

        // Phase 3: heavy 18-core parallel CPU workload (linearly faster up to all 18 shards).
        let phase3 = drive_throughput(
            &mut pace,
            &mut served,
            &mut clock,
            32,
            600,
            |count, reqs| {
                let c = u64::try_from(count).unwrap();
                let wall = reqs * (180_000 / c);
                let work = wall.saturating_mul(c);
                (wall, work)
            },
        );
        assert_eq!(
            pace.climb.kept, 18,
            "18-core parallel CPU load must scale all the way to 18 shards: {phase3:?}"
        );
    }

    /// Do: feed periodic flush-wave aliasing (blocks shorter than one 160-req wave have huge spread), then
    /// persistent 25% host jitter across blocks. Expect: block length grows to smooth wave aliasing, then
    /// self-stops instead of growing unboundedly under persistent host jitter.
    #[test]
    fn throughput_mode_smooths_wave_aliasing_and_self_stops_under_host_jitter() {
        let mut pace = Pace::new(4);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let mut req_cursor = 0u64;
        // Flush wave: 160 reqs take 0.4 ms burst + 4.0 ms flush.
        drive_throughput(&mut pace, &mut served, &mut clock, 32, 80, |_, reqs| {
            let before_waves = req_cursor / 160;
            req_cursor += reqs;
            let after_waves = req_cursor / 160;
            let flushes = after_waves - before_waves;
            let wall = reqs * 2_500 + flushes * 4_000_000;
            (wall, reqs * 2_500)
        });
        assert!(
            pace.length >= 160,
            "length must grow past 160-req wave aliasing: {}",
            pace.length
        );
        let smoothed_len = pace.length;

        // Now inject persistent 30% alternating host jitter independent of block length: must not blow up.
        let mut tick = 0usize;
        drive_throughput(&mut pace, &mut served, &mut clock, 32, 100, |_, reqs| {
            tick += 1;
            let per_req = if tick.is_multiple_of(2) {
                13_000
            } else {
                7_000
            };
            let wall = reqs * per_req;
            (wall, wall / 2)
        });
        assert!(
            pace.length <= smoothed_len.saturating_mul(2),
            "length must self-stop under persistent host jitter: {} vs {smoothed_len}",
            pace.length
        );
    }

    /// Do: model flush-bound bursty `su:uds:32:8:on` (0.6 ms multi-connection CPU burst across 4 shards /
    /// 1.6 ms serialized onto 1 shard + 3.4..4.2 ms NVMe flush gap with realistic jitter where `count=2`
    /// overlaps `count=1`, cycle-average `work_ns / wall_ns ~ 0.45`), beside a steady unqueued 0.20-core
    /// I/O-bound workload. Expect: bursty flush-bound workload does NOT collapse to 1 serialized shard,
    /// while steady unqueued I/O still packs onto 1 shard.
    #[test]
    fn throughput_mode_does_not_collapse_bursty_flush_wave_to_one_shard() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let mut tick = 0u64;
        // 32 connections per flush wave (~160 PG requests per cycle):
        // burst CPU = 1.6 ms total; flush = 3.4..4.2 ms deterministic jitter (~3.8 ms mean).
        // When `b = ceil(8 / c)` simultaneous client threads wake on each active shard,
        // Little's Law yields `queue = work * (b - 1) / 2`.
        let counts = drive_throughput_queued(
            &mut pace,
            &mut served,
            &mut clock,
            32,
            400,
            |count, reqs| {
                tick += 1;
                let c = u64::try_from(count).unwrap();
                // Multi-shard burst gap: 1.6 ms at 1 shard, 1.05 ms at 2, 0.60 ms at 4, rising past 4.
                let burst_us = 1_600 / c.min(4) + c.saturating_sub(4) * 90 + (c - 1) * 50;
                // Deterministic NVMe flush jitter across blocks (3.4..4.2 ms).
                let jitter_us = match tick % 5 {
                    0 => 3_400,
                    1 => 3_600,
                    2 => 3_800,
                    3 => 4_000,
                    _ => 4_200,
                };
                let cycle_ns = (burst_us + jitter_us) * 1_000;
                let wall = reqs * cycle_ns / 160;
                let work = reqs * 1_600_000 / 160;
                let burst_per_shard = 8u64.div_ceil(c);
                let queue = work * (burst_per_shard - 1) / 2;
                (wall, work, queue)
            },
        );
        assert!(
            (2..=5).contains(&pace.climb.kept),
            "bursty flush-bound workload must not collapse to 1 serialized shard: kept={} ({counts:?})",
            pace.climb.kept
        );

        // Even when requests hit fast `look()` reads (`queue_ns == 0`) with 3.4..4.2 ms flush jitter,
        // `midpoint` improvement at 2 shards must prevent `stalled_above_demand` from collapsing to 1.
        let mut pace_fast = Pace::new(18);
        let mut served_fast = Served::default();
        let mut clock_fast = 1_000_000u64;
        let mut tick_fast = 0u64;
        let counts_fast = drive_throughput(
            &mut pace_fast,
            &mut served_fast,
            &mut clock_fast,
            32,
            400,
            |count, reqs| {
                tick_fast += 1;
                let c = u64::try_from(count).unwrap();
                let burst_us = 1_600 / c.min(4) + c.saturating_sub(4) * 90 + (c - 1) * 50;
                let jitter_us = match tick_fast % 5 {
                    0 => 3_400,
                    1 => 3_600,
                    2 => 3_800,
                    3 => 4_000,
                    _ => 4_200,
                };
                let cycle_ns = (burst_us + jitter_us) * 1_000;
                let wall = reqs * cycle_ns / 160;
                let work = reqs * 1_600_000 / 160;
                (wall, work)
            },
        );
        assert!(
            (2..=5).contains(&pace_fast.climb.kept),
            "bursty flush-bound fast-look workload must not collapse to 1 shard: kept={} ({counts_fast:?})",
            pace_fast.climb.kept
        );
    }

    /// Do: model `pipe128:uds:32` (32 pipelined connections, 0.8 ms CPU per 128-txn wave + 3.6..4.4 ms
    /// NVMe flush jitter, `queue_ns = 0` from `look()`/durable waits) both after single-connection warmup
    /// (`open=1` -> `open=32`, leaving `count=1` and high `rest`) and from a cold 18-shard start.
    /// Expect: scales cleanly to `16..=18` shards in both cases instead of stalling at 4-5 shards.
    #[test]
    fn throughput_mode_scales_saturated_pipelined_workload_to_all_18_shards_despite_flush_jitter() {
        let mut tick = 0u64;
        let pipe128_model = |tick: &mut u64, count: usize, reqs: u64| -> (u64, u64) {
            *tick += 1;
            let c = u64::try_from(count).unwrap();
            let conns_per_shard = 32u64.div_ceil(c);
            let burst_us = conns_per_shard * 800;
            let flush_us = match *tick % 5 {
                0 => 3_600,
                1 => 3_800,
                2 => 4_000,
                3 => 4_200,
                _ => 4_400,
            };
            let cycle_ns = (burst_us + flush_us) * 1_000;
            let wall = reqs * cycle_ns / 32;
            let work = (reqs * 800_000).min(wall.saturating_mul(c));
            (wall, work)
        };

        // Case A: after single-connection warmup (`open = 1`, e.g. `pgbench -i` or `sel:uds:1`),
        // concurrency jumps to 32 pipelined connections.
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        drive_throughput(&mut pace, &mut served, &mut clock, 1, 200, |_, reqs| {
            let wall = reqs * 5_500;
            (wall, wall * 95 / 100)
        });
        assert_eq!(pace.climb.kept, 1);
        let counts_a = drive_throughput(&mut pace, &mut served, &mut clock, 32, 180, |count, reqs| {
            pipe128_model(&mut tick, count, reqs)
        });
        assert!(
            pace.climb.kept >= 16,
            "pipelined workload after c=1 warmup must scale to >=16 shards, stuck at {} ({counts_a:?})",
            pace.climb.kept
        );

        // Case B: cold start at 18 shards with 32 pipelined connections.
        let mut pace_b = Pace::new(18);
        let mut served_b = Served::default();
        let mut clock_b = 1_000_000u64;
        let mut tick_b = 0u64;
        let counts_b =
            drive_throughput(&mut pace_b, &mut served_b, &mut clock_b, 32, 180, |count, reqs| {
                pipe128_model(&mut tick_b, count, reqs)
            });
        assert!(
            pace_b.climb.kept >= 16,
            "cold-start pipelined workload must settle at >=16 shards, stuck at {} ({counts_b:?})",
            pace_b.climb.kept
        );
    }

    /// Do: run 1 CPU-bound connection (`open = 1`) for 300 blocks (driving `rest` backoff high), then
    /// open 32 CPU-bound connections (`open = 32`). Expect: `open = 1` stays strictly on 1 shard, and
    /// `open = 32` wakes immediately without waiting out exponential `rest` to reach all 18 shards.
    #[test]
    fn throughput_mode_single_connection_stays_on_one_shard_and_scales_when_concurrency_arrives() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let c1 = drive_throughput(&mut pace, &mut served, &mut clock, 1, 300, |_, reqs| {
            let wall = reqs * 5_000;
            (wall, wall * 95 / 100)
        });
        assert_eq!(pace.climb.kept, 1);
        assert!(
            c1[10..].iter().all(|&c| c == 1),
            "open=1 must stay strictly on 1 shard: {:?}",
            &c1[10..30]
        );

        // Same per-request pace at c=1 (`5_000 ns`) so `changed` alone might not fire before scaling!
        let c32 = drive_throughput(&mut pace, &mut served, &mut clock, 32, 90, |count, reqs| {
            let c = u64::try_from(count).unwrap();
            let wall = reqs * (5_000 / c).max(250);
            let work = wall.saturating_mul(c);
            (wall, work)
        });
        assert_eq!(
            pace.climb.kept, 18,
            "open=1 -> open=32 must wake immediately and scale to 18 shards: {c32:?}"
        );
    }

    /// Do: converge a 32-connection pipelined workload to 16..=18 shards (~5.5 busy cores, `queue_ns = 0`),
    /// then inject a transient 1-window NVMe flush hiccup (2x slower). Expect: does NOT collapse back to
    /// `demand` (`<= 6`) on a transient flush spike.
    #[test]
    fn throughput_mode_does_not_drop_multi_shard_pipeline_on_flush_hiccup() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let run_normal = |count: usize, reqs: u64| -> (u64, u64) {
            let c = u64::try_from(count).unwrap();
            let burst_us = 32u64.div_ceil(c) * 800;
            let cycle_ns = (burst_us + 4_000) * 1_000;
            let wall = reqs * cycle_ns / 32;
            let work = (reqs * 800_000).min(wall.saturating_mul(c));
            (wall, work)
        };
        drive_throughput(&mut pace, &mut served, &mut clock, 32, 150, run_normal);
        assert!(pace.climb.kept >= 16, "setup must reach >=16 shards, got {}", pace.climb.kept);

        // Inject one 2x flush hiccup window (5 blocks), then resume normal.
        let hiccup = drive_throughput(&mut pace, &mut served, &mut clock, 32, 5, |count, reqs| {
            let (wall, work) = run_normal(count, reqs);
            (wall * 2, work)
        });
        let after = drive_throughput(&mut pace, &mut served, &mut clock, 32, 30, run_normal);
        assert!(
            pace.climb.kept >= 14,
            "transient flush hiccup must not collapse multi-shard pipeline: kept={} hiccup={hiccup:?} after={after:?}",
            pace.climb.kept
        );
    }

    /// Do: settle low-CPU `c=64` flush-wave workload (`tpcb:tcp:64`-like: `open_cap == 18`, enlarged
    /// `length >= 256`, high exponential `rest`, `kept <= 4`), then switch to saturated `c=32`
    /// (`pipe128:uds:32`-like: `open_cap` stays `18`, so `concurrency_grew` is false) under a real
    /// bounded request/time budget (and also when `pipe128`'s initial pace overlaps `tpcb`'s `began`
    /// window so `changed == false`). Expect: wakes immediately from `rest`, resets enlarged
    /// `length`, and gallops to `16..=18` shards instead of staying trapped on `1..=4` shards.
    #[test]
    fn throughput_mode_wakes_from_rest_and_enlarged_length_when_saturated_at_same_open_cap() {
        // Case A: `tpcb:tcp:64` enlarged `length >= 256`, high `rest`, and `pipe128:uds:32` runs
        // within a bounded 4,500-turn (~2s) budget while `open_cap` stays 18.
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let mut req_cursor = 0u64;
        drive_throughput(&mut pace, &mut served, &mut clock, 64, 400, |_, reqs| {
            let before = req_cursor / 200;
            req_cursor += reqs;
            let after = req_cursor / 200;
            let flushes = after - before;
            let wall = reqs * 2_000 + flushes * 4_000_000;
            (wall, reqs * 2_000)
        });
        assert!(
            pace.climb.kept <= 4,
            "setup low-CPU c=64 must settle at <=4 shards, got {}",
            pace.climb.kept
        );
        assert!(
            pace.length >= 256,
            "setup wave aliasing must enlarge length >=256, got {}",
            pace.length
        );
        let enlarged = pace.length;

        // Drive saturated `c=32` (`open_cap` stays 18) for at most 4,500 requests (~2s of pipe128).
        let mut tick = 0u64;
        let mut pipe_reqs = 0u64;
        let mut counts = Vec::new();
        while pipe_reqs < 4_500 {
            let count = pace.climb.count;
            let reqs = pace.share() * u64::try_from(count).unwrap();
            tick += 1;
            let c = u64::try_from(count).unwrap();
            let burst_us = 32u64.div_ceil(c) * 800;
            let flush_us = 3_600 + (tick % 5) * 200;
            let cycle_ns = (burst_us + flush_us) * 1_000;
            let wall = reqs * cycle_ns / 32;
            let work = (reqs * 800_000).min(wall.saturating_mul(c));
            clock = clock.wrapping_add(wall);
            served = served.and(Served {
                requests: reqs,
                spent_ns: 0,
                squares: 0,
                work_ns: work,
                queue_ns: 0,
            });
            pace.close_at(served, 32, Some(clock));
            counts.push(count);
            pipe_reqs += reqs;
        }
        assert!(
            pace.length < enlarged,
            "saturated wake must reset enlarged length ({enlarged}), still {}",
            pace.length
        );
        assert!(
            pace.climb.kept >= 16,
            "saturated c=32 after low-CPU c=64 must wake and reach >=16 shards within 4,500 turns, stuck at kept={} len={} ({counts:?})",
            pace.climb.kept,
            pace.length
        );

        // Case B: low-CPU `c=64` rests at high `rest` with same per-request pace as saturated `c=32`
        // at `kept` shards (`changed == false`, `open_cap` stays 18): saturation alone must wake `rest`.
        let mut pace_b = Pace::new(18);
        let mut served_b = Served::default();
        let mut clock_b = 1_000_000u64;
        drive_throughput(&mut pace_b, &mut served_b, &mut clock_b, 64, 800, |_, reqs| {
            let wall = reqs * 100_000;
            (wall, wall / 4)
        });
        assert_eq!(pace_b.climb.kept, 1);
        let counts_b =
            drive_throughput(&mut pace_b, &mut served_b, &mut clock_b, 32, 60, |count, reqs| {
                let c = u64::try_from(count).unwrap();
                // Identical 100_000 ns/req at c=1 (`changed == false`!), scaling linearly with shards.
                let wall = reqs * (100_000 / c);
                let work = wall.saturating_mul(c);
                (wall, work)
            });
        assert_eq!(
            pace_b.climb.kept, 18,
            "saturated c=32 with overlapping initial pace must wake from rest and reach 18 shards: {counts_b:?}"
        );
    }

    /// Do: converge saturated `c=32` (`pipe128`) to `16..=18` shards, then inject a brief
    /// disconnect/connect ramp (`32 -> 0 -> 1 -> 32`, both a closing-block dip and a single-window
    /// `open = 1` ramp), then resume `c=32`, and finally switch to sustained `c=1` (`sel:uds:1`).
    /// Expect: neither transient dip collapses the `c=32` burst to 1 shard, while sustained `c=1`
    /// promptly compacts to 1 shard and stays there.
    #[test]
    fn throughput_mode_ignores_transient_connect_ramp_open_dip_and_compacts_sustained_c1() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let pipe_model = |count: usize, reqs: u64| -> (u64, u64) {
            let c = u64::try_from(count).unwrap();
            let burst_us = 32u64.div_ceil(c) * 800;
            let cycle_ns = (burst_us + 4_000) * 1_000;
            let wall = reqs * cycle_ns / 32;
            let work = (reqs * 800_000).min(wall.saturating_mul(c));
            (wall, work)
        };
        drive_throughput(&mut pace, &mut served, &mut clock, 32, 150, pipe_model);
        assert!(
            pace.climb.kept >= 16,
            "setup must reach >=16 shards, got {}",
            pace.climb.kept
        );
        // Align cleanly to a window start so Dip A puts `open = 1` on the closing block (`BLOCKS - 1`).
        while pace.filled != 0 || pace.moving {
            drive_throughput(&mut pace, &mut served, &mut clock, 32, 1, pipe_model);
        }

        // Dip A: 4 blocks at open=32 followed by 1 closing block at open=1 (teardown snapshot).
        let dip_a1 = drive_throughput(&mut pace, &mut served, &mut clock, 32, BLOCKS - 1, pipe_model);
        let dip_a2 = drive_throughput(&mut pace, &mut served, &mut clock, 1, 1, pipe_model);
        assert!(
            pace.climb.count >= 14,
            "closing-block open=1 dip must not clamp count: {} ({dip_a1:?}, {dip_a2:?})",
            pace.climb.count
        );

        // Dip B: full single-window connect-ramp (`open = 1` across one window) before `open = 32` resumes.
        while pace.filled != 0 || pace.moving {
            drive_throughput(&mut pace, &mut served, &mut clock, 32, 1, pipe_model);
        }
        let dip_b = drive_throughput(&mut pace, &mut served, &mut clock, 1, BLOCKS, |_, reqs| {
            let wall = reqs * 5_000;
            (wall, wall * 80 / 100)
        });
        assert!(
            pace.climb.count >= 12,
            "single-window open=1 connect ramp must not clamp count to 1: {} (dip_b={dip_b:?})",
            pace.climb.count
        );
        let resumed = drive_throughput(&mut pace, &mut served, &mut clock, 32, 15, pipe_model);
        assert!(
            resumed.iter().all(|&c| c >= 12) && pace.climb.kept >= 16,
            "subsequent c=32 burst must stay scaled without re-climbing from 1: kept={} resumed={resumed:?}",
            pace.climb.kept
        );

        // Phase 3: sustained `c=1` (`sel:uds:1`) must compact cleanly to 1 shard and stay there.
        let c1 = drive_throughput(&mut pace, &mut served, &mut clock, 1, 80, |_, reqs| {
            let wall = reqs * 5_000;
            (wall, wall * 95 / 100)
        });
        assert_eq!(
            pace.climb.kept, 1,
            "sustained c=1 must compact to 1 shard: {c1:?}"
        );
        let tail = &c1[20..];
        assert!(
            tail.iter().all(|&c| c == 1),
            "sustained c=1 must stay strictly on 1 shard: {tail:?}"
        );
    }

    /// Do: settle a saturated contention-knee workload (`sel:uds:32` optimal at 4 shards, `open=32`,
    /// `saturated=true`) and verify it stays calmly rested at 4 shards, then switch mid-window
    /// (2 blocks of fast `sel` + 3 blocks of slower `pipe128`) to an 18-core saturated workload.
    /// Expect: zero spurious re-probing during steady `sel:uds:32`, and immediate wake in
    /// `Toward::More` reaching `16..=18` shards without being poisoned by the mixed window.
    #[test]
    fn throughput_mode_wakes_saturated_workload_even_when_transitioning_from_saturated_contention_knee()
    {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        let sel_model = |count: usize, reqs: u64| -> (u64, u64) {
            let c = u64::try_from(count).unwrap();
            let ns_per_req = 2_500 + 400 * u64::try_from(count.abs_diff(4)).unwrap();
            let wall = reqs * ns_per_req;
            let work = wall.saturating_mul(c).saturating_mul(85) / 100;
            (wall, work)
        };
        let sel_counts = drive_throughput(&mut pace, &mut served, &mut clock, 32, 900, sel_model);
        assert_eq!(
            pace.climb.kept, 4,
            "saturated contention-knee sel:uds:32 must settle at 4 shards: {sel_counts:?}"
        );
        let steady = &sel_counts[500..];
        let at_four = steady.iter().filter(|&&c| c == 4).count();
        assert!(
            at_four * 10 >= steady.len() * 9,
            "steady saturated sel:uds:32 must rest at 4 shards without spurious re-probing: {at_four}/{} ({steady:?})",
            steady.len()
        );

        // Align to a window start while resting at 4 shards, then switch mid-window to 18-core `pipe128`.
        while pace.filled != 0 || pace.moving || pace.climb.count != 4 {
            drive_throughput(&mut pace, &mut served, &mut clock, 32, 1, sel_model);
        }
        let _ = drive_throughput(&mut pace, &mut served, &mut clock, 32, 2, sel_model);
        let pipe_counts =
            drive_throughput(&mut pace, &mut served, &mut clock, 32, 48, |count, reqs| {
                let c = u64::try_from(count).unwrap();
                let burst_us = 32u64.div_ceil(c) * 800;
                let cycle_ns = (burst_us + 4_000) * 1_000;
                let wall = reqs * cycle_ns / 32;
                let work = (reqs * 800_000).min(wall.saturating_mul(c));
                (wall, work)
            });
        assert!(
            pace.climb.kept >= 16,
            "mid-window transition from saturated sel:uds:32 to 18-core pipe128 must reach >=16 shards: kept={} ({pipe_counts:?})",
            pace.climb.kept
        );
    }

    /// Do: feed noisy host-jitter spread that gradually narrows across windows at `open = 1`
    /// (`sel:uds:1` under load) and while resting at `open = 32`. Expect: `length` stays bounded at
    /// `shortest_block()` at `open = 1` and never exceeds `BLOCKS * shortest_block().max(open)`,
    /// preventing subsequent pipelined bursts from spending multi-second windows on oversized blocks.
    #[test]
    fn throughput_mode_host_jitter_at_c1_or_rest_never_explodes_block_length() {
        let mut pace = Pace::new(18);
        let mut served = Served::default();
        let mut clock = 1_000_000u64;
        // Inject monotonically narrowing spread (`50% -> 40% -> 30% -> 20% -> 15%`) at `open = 1`.
        for w in 0..10u64 {
            let spread_pct = 50u64.saturating_sub(w * 3).max(15);
            for b in 0..BLOCKS {
                let mult = if b % 2 == 0 {
                    100 + spread_pct
                } else {
                    100 - spread_pct
                };
                drive_throughput(&mut pace, &mut served, &mut clock, 1, 1, |_, reqs| {
                    let wall = reqs * 50 * mult;
                    (wall, wall * 85 / 100)
                });
            }
        }
        assert_eq!(pace.climb.kept, 1);
        assert_eq!(
            pace.length,
            shortest_block(),
            "single-connection host jitter must never grow block length above floor: {}",
            pace.length
        );

        // Even under actively narrowing jitter at `open = 32`, `length` must stay bounded by `BLOCKS * floor`.
        let ceiling = shortest_block().max(32) * u64::try_from(BLOCKS).unwrap();
        for w in 0..12u64 {
            let spread_pct = 60u64.saturating_sub(w * 3).max(15);
            for b in 0..BLOCKS {
                let mult = if b % 2 == 0 {
                    100 + spread_pct
                } else {
                    100 - spread_pct
                };
                drive_throughput(&mut pace, &mut served, &mut clock, 32, 1, |_, reqs| {
                    let wall = reqs * 50 * mult;
                    (wall, wall * 25 / 100)
                });
            }
        }
        assert!(
            pace.length <= ceiling,
            "block length {} must never exceed BLOCKS * floor ({ceiling})",
            pace.length
        );
    }
}
