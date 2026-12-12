//! TCP on the runtime (docs/runtime.md §5.2), on Linux, macOS and Windows, IPv4 and IPv6. `accept` and
//! `read` await read-readiness through the shard's driver; a write that finds the send buffer full awaits
//! write-readiness, so a stalled peer yields the shard instead of blocking it; `connect` awaits
//! write-readiness for the handshake. The platform calls are [`crate::tcpsys`]'s: `rustix` on Unix,
//! Winsock 2 on Windows, readiness through kqueue, epoll and IOCP's AFD polls (`AFD_POLL_ACCEPT` for a
//! listener, `AFD_POLL_SEND` for a write, `AFD_POLL_CONNECT_FAIL` for a refused connect).
//!
//! **Reads into the caller's buffer.** [`TcpStream::read`] and [`TcpStream::read_vectored`] read straight
//! into slices the caller owns, with no allocation and no copy in the runtime, so a body streams into the
//! caller's own (aligned) buffers.
//!
//! **Every stream is `TCP_NODELAY`**: a small write leaves at once instead of waiting for the peer to
//! acknowledge the previous one (Nagle, RFC 896). A reply written while an earlier one is unacknowledged
//! otherwise waits for the client's delayed ACK, 40 ms on Linux (`TCP_DELACK_MIN`; slates measured 42 ms,
//! docs/bugs/2026-10-05-nagle-delayed-ack.md). A write to a peer that closed is `EPIPE`, never a `SIGPIPE`.
//!
//! **A request that comes in parts is not held up.** A peer whose own socket keeps Nagle's rule sends the rest
//! of a request only once its first part is acknowledged, and Linux puts the acknowledgement off, by the same
//! 40 ms, to send it with an answer. A stream that waits for more ([`TcpStream::readable`]) when it has
//! written nothing since it last read has no answer to send it with, so it asks for the acknowledgement first
//! (`TCP_QUICKACK`). Where an answer went out, nothing is asked.
//!
//! **Where offered**, [`TcpStream::set_notsent_lowat`] makes writability mean "the unsent queue is low"
//! (Linux, macOS), keeping a slow peer's backlog in the application's hands where a budget sees it, and
//! [`TcpStream::set_user_timeout`] bounds how long sent data may stay unacknowledged (Linux
//! `TCP_USER_TIMEOUT`, RFC 5482; macOS `TCP_RXT_CONNDROPTIME`; Windows `TCP_MAXRTMS`).
//!
//! **A connection budget.** A listener given a [`ConnectionBudget`] takes a slot of it for every connection
//! it accepts; past the budget it closes the connection at once and counts it (a refusal by close, which a
//! client sees as a reset). The budget is process-wide: every shard's listener may share one, and a slot
//! returns when its stream drops, wherever that is.
//!
//! **Accepting on every shard** is [`serve`]: a listener per shard with `SO_REUSEPORT` on Linux, and on
//! macOS and Windows, where it does not balance or does not exist, one acceptor handing each connection to
//! the least-loaded shard; [`crate::local::serve`] hands off a local socket's connections the same way. How many
//! of the shards serve sockets is measured as they do, and their sessions move with it ([`SocketPlacement`]).
//!
//! TCP is host-local here: it has no simulated fabric and runs on a real runtime.

mod serve;

pub(crate) use serve::{Acceptor, Count, Handed, Seat};
pub use serve::{MovableStream, Serving, SocketPlacement, serve};

use std::io::{IoSlice, IoSliceMut};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::error::RtError;
use crate::interests::Readiness;
use crate::netsys::{Family, Io};
use crate::readiness::ready;
use crate::shard::LookTurn;
use crate::sync::cell::{CellRef, claim};
use crate::tcpsys::{self, Stream};

// The address types are `core::net`'s, re-exported so a caller names an address without a backend.
pub use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

pub use crate::tcpsys::Shutdown;

/// The owned OS handle a stream or listener moves as: a file descriptor on Unix, a Winsock socket on
/// Windows.
pub type OwnedStream = tcpsys::OwnedStream;

// ------------------------------------------------------------------------------------------ the budget

/// The most connections a process holds open, shared by every listener given it and counted across
/// shards (docs/runtime.md §5.2). A handle to a process-wide cell (`crate::sync::cell`), not shared
/// ownership: cloning it adds a handle, and the cell is freed with the last handle or slot.
#[derive(Debug)]
pub struct ConnectionBudget {
    cell: CellRef,
    max: u64,
}

/// One connection's place in a [`ConnectionBudget`], and in its shard's count when [`serve`] accepted it;
/// both given back when dropped, wherever the stream went.
#[derive(Debug)]
pub struct ConnectionSlot {
    global: Option<CellRef>,
    local: Option<CellRef>,
}

impl ConnectionBudget {
    /// A budget of `max` connections. Refused `Capacity` at the cell table's bound.
    pub fn new(max: u64) -> Result<Self, RtError> {
        Ok(Self {
            cell: claim(1)?,
            max,
        })
    }

    /// A slot, if fewer than the maximum are open. Wait-free: one add, undone when it overshot.
    pub fn try_take(&self) -> Option<ConnectionSlot> {
        let cell = self.cell.cell()?;
        if cell.state.fetch_add(1, Ordering::AcqRel) >= self.max {
            cell.state.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        self.cell.retain();
        Some(ConnectionSlot {
            global: Some(self.cell),
            local: None,
        })
    }

    /// Connections open now.
    pub fn open(&self) -> u64 {
        self.cell
            .cell()
            .map_or(0, |cell| cell.state.load(Ordering::Acquire).min(self.max))
    }

    /// The maximum.
    pub fn max(&self) -> u64 {
        self.max
    }
}

impl Clone for ConnectionBudget {
    fn clone(&self) -> Self {
        self.cell.retain();
        Self {
            cell: self.cell,
            max: self.max,
        }
    }
}

impl Drop for ConnectionBudget {
    fn drop(&mut self) {
        self.cell.release();
    }
}

/// How a listener admits what it accepts: under its budget, if it has one, counting the connections it
/// closed for want of a slot.
#[derive(Debug, Default)]
pub(crate) struct Intake {
    budget: Option<ConnectionBudget>,
    refused: AtomicU64,
}

/// An accepted connection's admission.
pub(crate) enum Admit {
    /// Admitted, with its budget slot when the listener has a budget.
    Slot(Option<ConnectionSlot>),
    /// The budget is full: the caller closes the connection, already counted refused.
    Refused,
}

impl Intake {
    /// Admits under `budget`.
    pub(crate) fn budgeted(budget: ConnectionBudget) -> Self {
        Self {
            budget: Some(budget),
            refused: AtomicU64::new(0),
        }
    }

    /// Takes an accepted connection's slot, or counts it refused.
    pub(crate) fn admit(&self) -> Admit {
        let Some(budget) = &self.budget else {
            return Admit::Slot(None);
        };
        match budget.try_take() {
            Some(slot) => Admit::Slot(Some(slot)),
            None => {
                self.refused.fetch_add(1, Ordering::Relaxed);
                Admit::Refused
            }
        }
    }

    /// Connections closed at once because the budget was full.
    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        if let Some(global) = self.global {
            if let Some(cell) = global.cell() {
                cell.state.fetch_sub(1, Ordering::AcqRel);
            }
            global.release();
        }
        if let Some(local) = self.local {
            serve::returned(local);
        }
    }
}

// ------------------------------------------------------------------------------------------ listener

/// A listening TCP socket whose `accept` awaits the shard's driver for the next connection.
#[derive(Debug)]
pub struct TcpListener {
    stream: Stream,
    /// The kernel's accept queue, as asked: an accept takes at most this many connections before it yields.
    backlog: u32,
    intake: Intake,
}

impl TcpListener {
    /// Binds a listening socket to `addr` (port 0 for an OS-assigned port, then
    /// [`TcpListener::local_addr`]) with a `backlog` of pending connections the kernel queues before the
    /// accept loop takes them — the caller derives it from its connection fan-in; the OS clamps it.
    pub fn bind(addr: impl Into<SocketAddr>, backlog: u32) -> Result<TcpListener, RtError> {
        Self::listening(tcpsys::bound(addr.into(), false)?, backlog)
    }

    /// Binds with `SO_REUSEPORT`, so every shard binds its own listener to one address and the kernel
    /// spreads connections among them (Linux and macOS; Windows has no equivalent, docs/runtime.md §5.2).
    #[cfg(unix)]
    pub fn bind_shared(addr: impl Into<SocketAddr>, backlog: u32) -> Result<TcpListener, RtError> {
        Self::listening(tcpsys::bound(addr.into(), true)?, backlog)
    }

    fn listening(stream: Stream, backlog: u32) -> Result<TcpListener, RtError> {
        tcpsys::listen(&stream, i32::try_from(backlog).unwrap_or(i32::MAX))?;
        Ok(TcpListener {
            stream,
            backlog: backlog.max(1),
            intake: Intake::default(),
        })
    }

    /// Accepts within `budget`: a connection past it is closed at once and counted
    /// ([`TcpListener::refused`]).
    #[must_use]
    pub fn with_budget(mut self, budget: ConnectionBudget) -> Self {
        self.intake = Intake::budgeted(budget);
        self
    }

    /// Adopts a bound, listening socket a supervisor handed over (its port survives a restart). It is made
    /// non-blocking; the caller states the backlog it listened with.
    pub fn from_owned(owned: OwnedStream, backlog: u32) -> Result<TcpListener, RtError> {
        Ok(TcpListener {
            stream: tcpsys::adopt(owned)?,
            backlog: backlog.max(1),
            intake: Intake::default(),
        })
    }

    /// Gives up the socket, for a supervisor that hands it to the process it spawns.
    pub fn into_owned(self) -> OwnedStream {
        tcpsys::into_owned(self.stream)
    }

    /// The local address the listener is bound to.
    pub fn local_addr(&self) -> Result<SocketAddr, RtError> {
        tcpsys::local_addr(&self.stream)
    }

    /// Connections closed at once because the budget was full.
    pub fn refused(&self) -> u64 {
        self.intake.refused()
    }

    /// Accepts the next connection, awaiting readability through the driver when none is pending. The
    /// accepted stream is non-blocking and `TCP_NODELAY`. At most the backlog's worth of connections is
    /// taken (refused or aborted ones included) before the task yields to the driver, which reports the
    /// listener ready at once if more wait.
    pub async fn accept(&self) -> Result<TcpStream, RtError> {
        loop {
            let mut blocked = false;
            for _ in 0..self.backlog {
                let accepted = match tcpsys::accept(&self.stream)? {
                    Io::Ready(accepted) => {
                        self.stream.note_ready(Readiness::READ);
                        accepted
                    }
                    Io::WouldBlock => {
                        self.stream.note_eagain(Readiness::READ);
                        blocked = true;
                        break;
                    }
                    Io::Interrupted | Io::Astray => continue,
                };
                // Refused: closed by the drop, the refusal a client sees as a reset.
                let Admit::Slot(slot) = self.intake.admit() else {
                    continue;
                };
                // A peer that reset the connection already can refuse its options (macOS, BSD): that
                // connection is dropped, and the listener goes on (mantle's review, finding 5).
                if tcpsys::set_options(&accepted).is_err() {
                    continue;
                }
                return Ok(TcpStream {
                    stream: accepted,
                    slot,
                    unanswered: Some(AtomicBool::new(false)),
                });
            }
            if blocked {
                ready(self.stream.target(Readiness::READ), false).await?;
            } else {
                crate::futures::yield_now().await;
            }
        }
    }
}

// ------------------------------------------------------------------------------------------ stream

/// A connected TCP stream whose reads and writes await the shard's driver.
#[derive(Debug)]
pub struct TcpStream {
    stream: Stream,
    /// Its place in the listener's budget, if it was accepted under one.
    slot: Option<ConnectionSlot>,
    /// Whether bytes were read since the last were written; `None` for a local stream, whose peer waits for
    /// no acknowledgement.
    unanswered: Option<AtomicBool>,
}

impl TcpStream {
    /// Connects to `addr`, awaiting the driver until the handshake completes; a refused or unreachable
    /// peer surfaces then, as a typed refusal.
    pub async fn connect(addr: impl Into<SocketAddr>) -> Result<TcpStream, RtError> {
        let addr = addr.into();
        let stream = tcpsys::stream_socket(Family::of(addr))?;
        if let Io::WouldBlock | Io::Interrupted | Io::Astray = tcpsys::connect(&stream, addr)? {
            stream.note_eagain(Readiness::WRITE);
            ready(stream.target(Readiness::WRITE), true).await?;
            if let Some(code) = tcpsys::take_error(&stream)? {
                return Err(RtError::DriverRefused {
                    call: "connect",
                    code: Some(code),
                });
            }
        }
        tcpsys::set_options(&stream)?;
        Ok(TcpStream {
            stream,
            slot: None,
            unanswered: Some(AtomicBool::new(false)),
        })
    }

    /// Gives up the stream's socket, to move the connection to another shard. No readiness is armed
    /// between awaits (every registration is one-shot), so nothing on this shard waits on it once its task
    /// stops awaiting. The budget slot, if any, goes with [`TcpStream::into_parts`].
    pub fn into_owned(self) -> OwnedStream {
        self.into_parts().0
    }

    /// The stream's socket and its budget slot, to move both to another shard.
    pub fn into_parts(self) -> (OwnedStream, Option<ConnectionSlot>) {
        (tcpsys::into_owned(self.stream), self.slot)
    }

    /// Adopts a connected stream's socket on the current shard: non-blocking and `TCP_NODELAY`, as an
    /// accepted one.
    pub fn from_owned(owned: OwnedStream) -> Result<TcpStream, RtError> {
        Self::from_parts(owned, None)
    }

    /// A connected local (`AF_UNIX`) stream and its budget slot: [`crate::local`] reads and writes through
    /// this type, with no `TCP_NODELAY` (a local socket has no Nagle, and refuses the option) and no
    /// `SIGPIPE`.
    pub(crate) fn local(
        stream: Stream,
        slot: Option<ConnectionSlot>,
    ) -> Result<TcpStream, RtError> {
        tcpsys::set_no_sigpipe(&stream)?;
        Ok(TcpStream {
            stream,
            slot,
            unanswered: None,
        })
    }

    /// Adopts a local stream's socket and the budget slot it moved with on the current shard.
    pub(crate) fn local_from_parts(
        owned: OwnedStream,
        slot: Option<ConnectionSlot>,
    ) -> Result<TcpStream, RtError> {
        Self::local(tcpsys::adopt(owned)?, slot)
    }

    /// The handle [`crate::readiness::readable`] and [`crate::readiness::writable`] wait on (an fd on Unix,
    /// a socket's low 32 bits on Windows): for a wait kept apart from the stream's own calls.
    pub fn readiness_handle(&self) -> i32 {
        self.stream.raw_id()
    }

    /// The stream's seam handle.
    pub(crate) fn seam(&self) -> &Stream {
        &self.stream
    }

    /// Counts the stream in its shard's `local` cell ([`serve`]), given back with its slot, and no longer in
    /// the cell of the shard it left.
    pub(crate) fn count_in(&mut self, local: CellRef) {
        serve::counted(local);
        let slot = self.slot.get_or_insert(ConnectionSlot {
            global: None,
            local: None,
        });
        if let Some(left) = slot.local.replace(local) {
            serve::moved_on(left);
        }
    }

    /// The cell the stream is counted in, if [`serve`] accepted it.
    pub(crate) fn counted_in(&self) -> Option<CellRef> {
        self.slot.as_ref()?.local
    }

    /// Where the connections of the address that accepted this one are served; `None` for a stream no
    /// [`serve`] accepted.
    pub fn placement(&self) -> Option<SocketPlacement> {
        SocketPlacement::of(self.counted_in()?)
    }

    /// Adopts a socket and the budget slot it moved with.
    pub fn from_parts(
        owned: OwnedStream,
        slot: Option<ConnectionSlot>,
    ) -> Result<TcpStream, RtError> {
        let stream = tcpsys::adopt(owned)?;
        tcpsys::set_options(&stream)?;
        Ok(TcpStream {
            stream,
            slot,
            unanswered: Some(AtomicBool::new(false)),
        })
    }

    /// The local address.
    pub fn local_addr(&self) -> Result<SocketAddr, RtError> {
        tcpsys::local_addr(&self.stream)
    }

    /// The peer's address.
    pub fn peer_addr(&self) -> Result<SocketAddr, RtError> {
        tcpsys::peer_addr(&self.stream)
    }

    /// Whether `TCP_NODELAY` is set (it always is; read back from the OS).
    pub fn nodelay(&self) -> Result<bool, RtError> {
        tcpsys::nodelay(&self.stream)
    }

    /// Makes the stream writable only while fewer than `bytes` sent bytes wait unsent
    /// (`TCP_NOTSENT_LOWAT`). Whether the platform offers it (Linux and macOS do, Windows does not).
    pub fn set_notsent_lowat(&self, bytes: u32) -> Result<bool, RtError> {
        tcpsys::set_notsent_lowat(&self.stream, bytes)
    }

    /// `TCP_NOTSENT_LOWAT` read back, where offered.
    pub fn notsent_lowat(&self) -> Result<Option<u32>, RtError> {
        tcpsys::notsent_lowat(&self.stream)
    }

    /// Drops the connection when sent data stays unacknowledged for `ms` milliseconds (macOS rounds up to
    /// whole seconds). Whether the platform offers it.
    pub fn set_user_timeout(&self, ms: u32) -> Result<bool, RtError> {
        tcpsys::set_user_timeout(&self.stream, ms)
    }

    /// The deadline [`TcpStream::set_user_timeout`] set, in milliseconds, where offered.
    pub fn user_timeout_ms(&self) -> Result<Option<u32>, RtError> {
        tcpsys::user_timeout_ms(&self.stream)
    }

    /// Awaits read readiness once (or a spurious wake), the peer's bytes acknowledged first where no answer
    /// to them went out.
    pub fn readable(&self) -> crate::readiness::Ready {
        if self.set_unanswered(false) {
            tcpsys::acknowledge(&self.stream);
        }
        ready(self.stream.target(Readiness::READ), false)
    }

    /// Notes whether bytes wait for an answer, and tells whether any did before.
    fn set_unanswered(&self, now: bool) -> bool {
        self.unanswered.as_ref().is_some_and(|unanswered| {
            let before = unanswered.load(Ordering::Relaxed);
            if before != now {
                unanswered.store(now, Ordering::Relaxed);
            }
            before
        })
    }

    /// Notes a write the kernel took `n` bytes of: any carry the acknowledgement of what was read before.
    fn note_written(&self, n: usize) {
        self.stream.note_ready(Readiness::WRITE);
        if n > 0 {
            self.set_unanswered(false);
        }
    }

    /// Awaits write readiness once (or a spurious wake).
    pub fn writable(&self) -> crate::readiness::Ready {
        ready(self.stream.target(Readiness::WRITE), true)
    }

    /// Reads into `buf` without waiting: the byte count (zero at end of stream), or `None` when nothing is
    /// ready now.
    pub fn try_read(&self, buf: &mut [u8]) -> Result<Option<usize>, RtError> {
        Ok(match tcpsys::read(&self.stream, buf)? {
            Io::Ready(n) => {
                self.note_read(n, buf.len());
                Some(n)
            }
            Io::WouldBlock => {
                self.stream.note_eagain(Readiness::READ);
                None
            }
            Io::Interrupted | Io::Astray => None,
        })
    }

    /// Reads into `buf`, awaiting readability when nothing is ready: the byte count, or zero at end of
    /// stream (the peer closed its write half).
    pub async fn read(&self, buf: &mut [u8]) -> Result<usize, RtError> {
        #[cfg(target_os = "linux")]
        if self.unanswered.is_some()
            && !buf.is_empty()
            && let Some(n) = self.read_uring_tcp(buf).await?
        {
            return Ok(n);
        }
        self.read_with(buf.len(), || tcpsys::read(&self.stream, buf))
            .await
    }

    /// Completion-based Linux `io_uring` `IORING_OP_RECV` (`IOSQE_BUFFER_SELECT`) fast path, gated
    /// strictly to TCP (`self.unanswered.is_some()`; Linux `AF_UNIX` `LocalStream` stays on
    /// readiness to avoid `io-wq` fallback overhead). Returns `Ok(None)` to fall back to readiness.
    #[cfg(target_os = "linux")]
    async fn read_uring_tcp(&self, buf: &mut [u8]) -> Result<Option<usize>, RtError> {
        let Some(io) = crate::registry::with_current(|ctx| ctx.tcp_io()).flatten() else {
            return Ok(None);
        };
        if !self.stream.drained(Readiness::READ) {
            match tcpsys::read(&self.stream, buf)? {
                Io::Ready(n) => {
                    self.note_read(n, buf.len());
                    return Ok(Some(n));
                }
                Io::WouldBlock => self.stream.note_eagain(Readiness::READ),
                Io::Interrupted | Io::Astray => {}
            }
        }
        // Bind socket ownership to this shard so Drop/migration cancels any in-flight recv.
        let _ = self.stream.target(Readiness::READ);
        if self.set_unanswered(false) {
            tcpsys::acknowledge(&self.stream);
        }
        let Some(n) = crate::uring::TcpRecvFuture::new(io, self.stream.raw_id(), buf).await? else {
            return Ok(None);
        };
        self.note_read(n, buf.len());
        Ok(Some(n))
    }

    /// Reads into `bufs` in order, in one call, awaiting readability when nothing is ready.
    pub async fn read_vectored(&self, bufs: &mut [IoSliceMut<'_>]) -> Result<usize, RtError> {
        let room = bufs
            .iter()
            .fold(0usize, |room, buf| room.saturating_add(buf.len()));
        self.read_with(room, || tcpsys::read_vectored(&self.stream, bufs))
            .await
    }

    /// Reads with `take`, which offers the kernel `room` bytes, awaiting readability when nothing is ready. A
    /// stream its last read emptied ([`TcpStream::note_read`]), with no wait of the driver's since, is
    /// awaited first: asking it would only find it empty.
    async fn read_with(
        &self,
        room: usize,
        mut take: impl FnMut() -> Result<Io<usize>, RtError>,
    ) -> Result<usize, RtError> {
        if room > 0 && self.stream.drained(Readiness::READ) {
            let looked = self.look(|| {
                Ok(match take()? {
                    Io::Ready(n) => {
                        self.note_read(n, room);
                        Some(n)
                    }
                    Io::WouldBlock => {
                        self.stream.note_eagain(Readiness::READ);
                        None
                    }
                    Io::Interrupted | Io::Astray => None,
                })
            });
            if let Some(n) = looked.await? {
                return Ok(n);
            }
            self.readable().await?;
        }
        loop {
            match take()? {
                Io::Ready(n) => {
                    self.note_read(n, room);
                    return Ok(n);
                }
                Io::WouldBlock => {
                    self.stream.note_eagain(Readiness::READ);
                    self.readable().await?;
                }
                Io::Interrupted | Io::Astray => {}
            }
        }
    }

    /// Looks for the peer's next bytes with `take`, a read of this stream that does not wait, where the shard
    /// would look for them through its driver (docs/runtime.md §3.4, [`crate::shard::ShardContext::look_turn`]):
    /// what it took, or `None` for the caller to await readiness.
    ///
    /// The driver tells only that there is something to read, which a second call then takes; this takes it with
    /// the first. A client that waits in `select` or `poll` sleeps unless its answer is there by the time it asks,
    /// and a client that slept waits for a core again: stock pgbench over a Unix socket was served 195k requests
    /// a second by a server that looked this way and 133k by one that asked its kqueue, at 0.3 µs of work each
    /// (M5 Max, 2026-12-11).
    pub async fn look<T>(
        &self,
        mut take: impl FnMut() -> Result<Option<T>, RtError>,
    ) -> Result<Option<T>, RtError> {
        let socket = self.stream.tag();
        let began = crate::registry::with_current(|shard| shard.begin_look(socket));
        let Some(look) = began.flatten() else {
            return Ok(None);
        };
        loop {
            match crate::registry::with_current(|shard| shard.look_turn(look)) {
                Some(LookTurn::Ask) => {}
                Some(LookTurn::Yield) => {
                    crate::futures::yield_now().await;
                    continue;
                }
                Some(LookTurn::Wait) | None => return Ok(None),
            }
            if let Some(took) = take()? {
                let _ = crate::registry::with_current(|shard| shard.look_found(look));
                return Ok(Some(took));
            }
            std::hint::spin_loop();
        }
    }

    /// Notes a read that took `n` of the `room` bytes offered: a client's activity
    /// ([`crate::shard::ShardContext::note_activity`]) where it took any, and what it left behind. One that came back short
    /// emptied the stream (epoll(7), Q9: "if you call read(2) by asking to read a certain amount of data and
    /// read(2) returns a lower number of bytes, you can be sure of having exhausted the read I/O space"), so
    /// what comes next, the end included, is an edge, as after `EAGAIN`. A peer that marks its stream, with
    /// TCP urgent data or descriptors passed on a local socket, ends a read at the mark: these reads carry
    /// neither, and what follows the mark in the same edge is told with the next.
    fn note_read(&self, n: usize, room: usize) {
        if n > 0 {
            let socket = self.stream.tag();
            let _ = crate::registry::with_current(|shard| shard.note_served(socket));
            self.set_unanswered(true);
        }
        if n > 0 && n < room {
            self.stream.note_eagain(Readiness::READ);
        } else {
            self.stream.note_ready(Readiness::READ);
        }
    }

    /// Writes from `buf` without waiting: the bytes the kernel took, or `None` when the send buffer is full.
    pub fn try_write(&self, buf: &[u8]) -> Result<Option<usize>, RtError> {
        Ok(match tcpsys::write(&self.stream, buf)? {
            Io::Ready(n) => {
                self.note_written(n);
                Some(n)
            }
            Io::WouldBlock => {
                self.stream.note_eagain(Readiness::WRITE);
                None
            }
            Io::Interrupted | Io::Astray => None,
        })
    }

    /// Writes from `buf`, awaiting writability while the send buffer is full: the bytes the kernel took.
    pub async fn write(&self, buf: &[u8]) -> Result<usize, RtError> {
        #[cfg(target_os = "linux")]
        if self.unanswered.is_some()
            && !buf.is_empty()
            && let Some(io) = crate::registry::with_current(|ctx| ctx.tcp_io()).flatten()
        {
            let _ = self.stream.target(Readiness::WRITE);
            if let Some(n) = crate::uring::TcpSendFuture::new(io, self.stream.raw_id(), buf).await?
            {
                self.note_written(n);
                return Ok(n);
            }
        }
        loop {
            match tcpsys::write(&self.stream, buf)? {
                Io::Ready(n) => {
                    self.note_written(n);
                    return Ok(n);
                }
                Io::WouldBlock => {
                    self.stream.note_eagain(Readiness::WRITE);
                    self.writable().await?;
                }
                Io::Interrupted | Io::Astray => {}
            }
        }
    }

    /// Writes from `bufs` in order, in one call (`sendmsg`, `writev`, `WSASend`) of at most the slices one
    /// call takes (`UIO_MAXIOV` on Linux, `IOV_MAX` on macOS), without waiting: the bytes the kernel took,
    /// `Some(0)` for no slices, or `None` when the send buffer is full.
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> Result<Option<usize>, RtError> {
        Ok(match tcpsys::write_vectored(&self.stream, bufs)? {
            Io::Ready(n) => {
                self.note_written(n);
                Some(n)
            }
            Io::WouldBlock => {
                self.stream.note_eagain(Readiness::WRITE);
                None
            }
            Io::Interrupted | Io::Astray => None,
        })
    }

    /// Writes from `bufs` in order, in one call, awaiting writability while the send buffer is full.
    pub async fn write_vectored(&self, bufs: &[IoSlice<'_>]) -> Result<usize, RtError> {
        loop {
            match tcpsys::write_vectored(&self.stream, bufs)? {
                Io::Ready(n) => {
                    self.note_written(n);
                    return Ok(n);
                }
                Io::WouldBlock => {
                    self.stream.note_eagain(Readiness::WRITE);
                    self.writable().await?;
                }
                Io::Interrupted | Io::Astray => {}
            }
        }
    }

    /// Writes all of `buf`, awaiting writability whenever the send buffer is full, so a stalled peer yields
    /// the shard. A write of a non-empty slice that takes nothing without blocking is a broken pipe.
    pub async fn write_all(&self, buf: &[u8]) -> Result<(), RtError> {
        let mut sent = 0;
        while let Some(rest) = buf.get(sent..).filter(|rest| !rest.is_empty()) {
            match self.write(rest).await? {
                0 => {
                    return Err(RtError::DriverRefused {
                        call: "write",
                        code: None,
                    });
                }
                n => sent = sent.saturating_add(n),
            }
        }
        Ok(())
    }

    /// Shuts one half, or both.
    pub fn shutdown(&self, how: Shutdown) -> Result<(), RtError> {
        tcpsys::shutdown(&self.stream, how)
    }
}
