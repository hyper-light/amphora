//! Local stream sockets (docs/runtime.md §5.3): `AF_UNIX` streams on Linux, macOS and Windows, one
//! mechanism on all three, awaited through the shard's driver as TCP is (on Windows through AFD, whose
//! readiness on `AF_UNIX` sockets is §15's open item 1, measured on the Windows lanes).
//!
//! **The peer's identity comes from the kernel, never from the bytes**: [`LocalStream::peer`] asks the OS who
//! connected (Linux `SO_PEERCRED`; macOS `getpeereid` and `LOCAL_PEERPID`; Windows `SIO_AF_UNIX_GETPEERPID`
//! and that process's token's user SID), and [`current_user`] names this process's user to compare it with.
//! Access is first kept by the directory the socket lives in, one only its owner may enter, so a peer of
//! another user cannot connect at all; the identity is the second wall.
//!
//! **Serving on every shard** is [`serve`]: one acceptor, on the first shard, hands each connection to the
//! shard with the fewest open among those that serve sockets ([`SocketPlacement`]), every connection under a
//! process-wide [`ConnectionBudget`] (as [`crate::tcp::serve`] does on macOS and Windows).

use std::io::{IoSlice, IoSliceMut};
use std::path::{Path, PathBuf};

pub use crate::localsys::{PeerIdentity, UserId};

use crate::error::RtError;
use crate::interests::Readiness;
use crate::localsys;
use crate::netsys::Io;
use crate::readiness::ready;
use crate::runtime::Runtime;
use crate::tcp::{
    Acceptor, Admit, ConnectionBudget, ConnectionSlot, Count, Handed, Intake, OwnedStream, Serving,
    Shutdown, SocketPlacement, TcpStream,
};
use crate::tcpsys::{self, Stream};

/// The user this process runs as, to compare a peer's with.
pub fn current_user() -> Result<UserId, RtError> {
    localsys::current_user()
}

/// Serves `path` on every shard of `rt` (module doc): each connection takes a slot of `budget`, past which
/// it is closed at once, and is handed to `handler` on the shard that serves it; `backlog` is the
/// listener's accept queue. Refused when the path exists. Returns once the listener is bound; the accept
/// loop runs until the runtime shuts down.
pub fn serve<H, F>(
    rt: &Runtime,
    path: &Path,
    backlog: u32,
    budget: ConnectionBudget,
    handler: H,
) -> Result<Serving<PathBuf>, RtError>
where
    H: Fn(LocalStream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let (serving, holders) = Serving::claimed(rt, path.to_path_buf())?;
    let listener = LocalListener::bind(path, backlog)?.with_budget(budget);
    serving.hand_off(&holders, listener, &handler)?;
    Ok(serving)
}

/// A listening local socket.
#[derive(Debug)]
pub struct LocalListener {
    stream: Stream,
    /// An accept takes at most this many connections before it yields.
    backlog: u32,
    intake: Intake,
}

impl LocalListener {
    /// Listens at `path` with a queue of `backlog` pending connections. Refused when the path exists.
    pub fn bind(path: &Path, backlog: u32) -> Result<LocalListener, RtError> {
        let owned = localsys::listen(path, i32::try_from(backlog).unwrap_or(i32::MAX))?;
        Ok(LocalListener {
            stream: tcpsys::adopt(owned)?,
            backlog: backlog.max(1),
            intake: Intake::default(),
        })
    }

    /// Accepts within `budget`: a connection past it is closed at once and counted
    /// ([`LocalListener::refused`]).
    #[must_use]
    pub fn with_budget(mut self, budget: ConnectionBudget) -> Self {
        self.intake = Intake::budgeted(budget);
        self
    }

    /// Connections closed at once because the budget was full.
    pub fn refused(&self) -> u64 {
        self.intake.refused()
    }

    /// Accepts the next connection, awaiting readability when none is pending; at most the backlog's worth
    /// of attempts before it yields to the driver.
    pub async fn accept(&self) -> Result<LocalStream, RtError> {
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
                // Refused: closed by the drop, the refusal a client sees as an end of stream.
                let Admit::Slot(slot) = self.intake.admit() else {
                    continue;
                };
                // A peer gone already is dropped; the listener goes on (finding 5).
                if let Ok(inner) = TcpStream::local(accepted, slot) {
                    return Ok(LocalStream { inner });
                }
            }
            if blocked {
                ready(self.stream.target(Readiness::READ), false).await?;
            } else {
                crate::futures::yield_now().await;
            }
        }
    }
}

/// A connected local stream.
#[derive(Debug)]
pub struct LocalStream {
    inner: TcpStream,
}

impl LocalStream {
    /// Connects to the listener at `path`.
    pub async fn connect(path: &Path) -> Result<LocalStream, RtError> {
        let (owned, started) = localsys::connect(path)?;
        let stream = tcpsys::adopt(owned)?;
        if let Io::WouldBlock | Io::Interrupted | Io::Astray = started {
            stream.note_eagain(Readiness::WRITE);
            ready(stream.target(Readiness::WRITE), true).await?;
            if let Some(code) = tcpsys::take_error(&stream)? {
                return Err(RtError::DriverRefused {
                    call: "connect(AF_UNIX)",
                    code: Some(code),
                });
            }
        }
        Ok(LocalStream {
            inner: TcpStream::local(stream, None)?,
        })
    }

    /// Who is at the other end, as the kernel reports it.
    pub fn peer(&self) -> Result<PeerIdentity, RtError> {
        localsys::peer(self.inner.seam().raw_handle())
    }

    /// Where the connections of the path that accepted this one are served; `None` for a stream no [`serve`]
    /// accepted.
    pub fn placement(&self) -> Option<SocketPlacement> {
        self.inner.placement()
    }

    /// Awaits read readiness once (or a spurious wake).
    pub async fn readable(&self) -> Result<(), RtError> {
        self.inner.readable().await
    }

    /// Reads into `buf` without waiting: the byte count (zero at end of stream), or `None` when nothing is
    /// ready now.
    pub fn try_read(&self, buf: &mut [u8]) -> Result<Option<usize>, RtError> {
        self.inner.try_read(buf)
    }

    /// Looks for the peer's next bytes with `take`, a read of this stream that does not wait, before the caller
    /// awaits readiness ([`TcpStream::look`]).
    pub async fn look<T>(
        &self,
        take: impl FnMut() -> Result<Option<T>, RtError>,
    ) -> Result<Option<T>, RtError> {
        self.inner.look(take).await
    }

    /// Reads into `buf`, awaiting readability: the byte count, zero at end of stream.
    pub async fn read(&self, buf: &mut [u8]) -> Result<usize, RtError> {
        self.inner.read(buf).await
    }

    /// Reads into `bufs` in order, in one call.
    pub async fn read_vectored(&self, bufs: &mut [IoSliceMut<'_>]) -> Result<usize, RtError> {
        self.inner.read_vectored(bufs).await
    }

    /// Writes from `buf`, awaiting writability: the bytes taken.
    pub async fn write(&self, buf: &[u8]) -> Result<usize, RtError> {
        self.inner.write(buf).await
    }

    /// Writes from `bufs` in order, in one call of at most the slices one call takes, without waiting: the
    /// bytes the kernel took, `Some(0)` for no slices, or `None` when the send buffer is full.
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> Result<Option<usize>, RtError> {
        self.inner.try_write_vectored(bufs)
    }

    /// Writes from `bufs` in order, in one call.
    pub async fn write_vectored(&self, bufs: &[IoSlice<'_>]) -> Result<usize, RtError> {
        self.inner.write_vectored(bufs).await
    }

    /// Writes all of `buf`.
    pub async fn write_all(&self, buf: &[u8]) -> Result<(), RtError> {
        self.inner.write_all(buf).await
    }

    /// Shuts one half, or both.
    pub fn shutdown(&self, how: Shutdown) -> Result<(), RtError> {
        self.inner.shutdown(how)
    }
}

impl Acceptor for LocalListener {
    type Stream = LocalStream;

    fn accept(&self) -> impl Future<Output = Result<LocalStream, RtError>> + Send {
        LocalListener::accept(self)
    }
}

impl Handed for LocalStream {
    fn count_in(&mut self, local: Count) {
        self.inner.count_in(local.0);
    }

    fn counted_in(&self) -> Option<Count> {
        self.inner.counted_in().map(Count)
    }

    fn into_parts(self) -> (OwnedStream, Option<ConnectionSlot>) {
        self.inner.into_parts()
    }

    fn from_parts(owned: OwnedStream, slot: Option<ConnectionSlot>) -> Result<Self, RtError> {
        Ok(LocalStream {
            inner: TcpStream::local_from_parts(owned, slot)?,
        })
    }
}
