//! PostgreSQL's wire protocol over shared-memory rings, for a client on the same machine
//! (docs/design/postgres.md section 2).
//!
//! A client connects to a local socket at the listener's path and is handed a sealed mapping of two
//! rings, one a direction (`hyper_rt::shm`, which holds every `unsafe` the mapping needs). The
//! protocol's bytes go through the rings as PostgreSQL's go through a socket, cut into frames that
//! carry no meaning of their own, and the session runs on [`super::listener::serve_pg_session`] as any
//! other does: SCRAM, `max_connections` and the memory budget hold alike. A side makes a system call
//! only to wake a peer that sleeps, or to sleep.
//!
//! The peer must run as the server's own user, as the kernel reports it: whoever maps a ring can write
//! any of it at any time, and on Windows nothing but this check stands between the mapping and another
//! user's process.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Poll, Waker};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use hyper_rt::RtError;
use hyper_rt::combine::{Either, race2};
use hyper_rt::futures::{sleep, yield_now};
use hyper_rt::local::{UserId, current_user};
use hyper_rt::runtime::Runtime;
use hyper_rt::shm::{MIN_RING_BYTES, ShmChannel, ShmError, ShmListener};
use hyper_rt::sync::{OneshotReceiver, OneshotSender, oneshot};
use hyper_rt::tcp::{ConnectionBudget, ConnectionSlot};

use super::listener::PQ_SEND_BUFFER_SIZE;
use super::unix::SocketFile;
use crate::memory::{Budget, Charge, Use};

const TARGET: &str = "amphora.postgres.shm";

/// A ring's bytes a direction: the least power of two, as the rings take, that holds two of the sends
/// PostgreSQL makes at a time (`PQ_SEND_BUFFER_SIZE`) and their frame headers, so one is read while the
/// next is written.
const RING_BYTES: usize = PQ_SEND_BUFFER_SIZE
    .saturating_mul(2)
    .saturating_add(1)
    .next_power_of_two();

/// What one channel may hold: its header page (as long as the least ring), its two rings, and a frame
/// longer than a read offered room for ([`ShmStream::try_read`]), which no ring holds more than one of.
const CHANNEL_BYTES: usize = MIN_RING_BYTES.saturating_add(RING_BYTES.saturating_mul(3));

/// The channels one shard serves, and who waits for one of them to close.
#[derive(Default)]
struct Serving {
    open: Cell<usize>,
    waiting: RefCell<Option<Waker>>,
}

/// A channel's place among its shard's, given back when its session ends.
struct Place(Rc<Serving>);

impl Place {
    fn take(serving: &Rc<Serving>) -> Self {
        serving.open.set(serving.open.get().saturating_add(1));
        Self(Rc::clone(serving))
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.0.open.set(self.0.open.get().saturating_sub(1));
        if let Some(waiting) = self.0.waiting.take() {
            waiting.wake();
        }
    }
}

impl Serving {
    /// Waits until a channel of this shard's closes; with none open, for as long as it is asked.
    async fn one_closed(&self) {
        let open = self.open.get();
        poll_fn(|cx| {
            if self.open.get() < open {
                return Poll::Ready(());
            }
            *self.waiting.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// How long an accept loop waits after an accept that failed before it accepts again, where no channel of its
/// own closes sooner: what PostgreSQL's postmaster waits then (`pg_usleep(100000L)` in `AcceptConnection`,
/// REL_19_0 src/backend/libpq/pqcomm.c). Whoever holds the descriptors, a TCP client, a file, another process
/// of the machine, no event tells of the one it lets go.
const ACCEPT_AGAIN: Duration = Duration::from_millis(100);

/// The accepts of one listener that the system refused, on every shard together.
#[derive(Default)]
struct Shortages(AtomicU64);

impl Shortages {
    /// Tells of `error` on standard error too, for the shipped binary subscribes to no events: at the first and
    /// then whenever the count has doubled, for every shard asks again as long as the shortage lasts.
    fn met(&self, path: &Path, error: &ShmError) {
        let count = self.0.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        if !count.is_power_of_two() {
            return;
        }
        let path = path.display();
        tracing::warn!(target: TARGET, event = "accept_failed", %path, %error, count, "shared-memory clients wait until the system has a descriptor for them");
        let _ = writeln!(
            std::io::stderr().lock(),
            "amphora: could not accept a PostgreSQL shared-memory client at {path}: {error}. Accepting goes on once the process has descriptors to spare; raise its open-file limit if this recurs ({count} so far)"
        );
    }
}

/// Whether the system had no descriptor, socket buffer or memory for a client, or failed its accept in any other
/// way: the listener is whole, and the next client may fare better.
fn unaccepted(error: &ShmError) -> bool {
    let code = match error {
        ShmError::Os { call, .. } if call.starts_with("accept") => return true,
        ShmError::Os {
            code: Some(code), ..
        }
        | ShmError::Rt(RtError::DriverRefused {
            code: Some(code), ..
        }) => *code,
        _ => return false,
    };
    #[cfg(unix)]
    let short = {
        use rustix::io::Errno;
        [Errno::MFILE, Errno::NFILE, Errno::NOBUFS, Errno::NOMEM].map(Errno::raw_os_error)
    };
    // WSAEMFILE and WSAENOBUFS (Microsoft, Windows Sockets Error Codes).
    #[cfg(not(unix))]
    let short = [10_024, 10_055];
    short.contains(&code)
}

/// One client's rings, read and written as a stream of bytes.
pub(crate) struct ShmStream {
    channel: ShmChannel,
    /// A frame longer than the read that met it had room for, and how much of it has been read.
    carried: Vec<u8>,
    at: usize,
    _room: Charge,
    _slot: ConnectionSlot,
    _place: Place,
}

impl ShmStream {
    /// Reads into `dst` what the ring holds now: `None` when it is empty, `Some(0)` once the peer closed
    /// and every byte it sent was read.
    pub(crate) fn try_read(&mut self, dst: &mut [u8]) -> Result<Option<usize>, ShmError> {
        if dst.is_empty() {
            return Ok(None);
        }
        loop {
            if let Some(rest) = self.carried.get(self.at..).filter(|rest| !rest.is_empty()) {
                let n = rest.len().min(dst.len());
                if let (Some(to), Some(from)) = (dst.get_mut(..n), rest.get(..n)) {
                    to.copy_from_slice(from);
                }
                self.at = self.at.saturating_add(n);
                if self.at >= self.carried.len() {
                    self.carried = Vec::new();
                    self.at = 0;
                }
                return Ok(Some(n));
            }
            match self.channel.try_recv_into(dst) {
                // A frame of no bytes says nothing.
                Ok(Some(0)) => {}
                Err(ShmError::PeerDisconnected) => return Ok(Some(0)),
                Err(ShmError::BufferTooSmall { .. }) => {
                    self.carried = self.channel.try_recv_vec()?.unwrap_or_default();
                    self.at = 0;
                }
                read => return read,
            }
        }
    }

    /// Reads into `dst`, waiting until the ring holds something: the bytes read, zero once the peer
    /// closed.
    pub(crate) async fn read(&mut self, dst: &mut [u8]) -> Result<usize, ShmError> {
        loop {
            if let Some(read) = self.try_read(dst)? {
                return Ok(read);
            }
            match self.channel.recv_into(dst).await {
                Ok(0) | Err(ShmError::BufferTooSmall { .. }) => {}
                Err(ShmError::PeerDisconnected) => return Ok(0),
                read => return read,
            }
        }
    }

    /// Writes all of `bytes`, a frame for each of the sends PostgreSQL would make of them, waiting while
    /// the ring is full.
    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<(), ShmError> {
        for frame in bytes.chunks(PQ_SEND_BUFFER_SIZE) {
            self.channel.send(frame).await?;
        }
        Ok(())
    }

    /// Ends this side: the peer reads what the ring still holds, then its end.
    pub(crate) fn close(&mut self) {
        self.channel.close();
    }
}

/// A running shared-memory listener. Dropped, it stops accepting and unlinks its path if that is still
/// the socket it bound; the sessions it accepted go on.
pub struct PgShmServing {
    file: SocketFile,
    stops: Vec<OneshotSender<()>>,
}

impl PgShmServing {
    /// The path clients connect to.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.file.path()
    }
}

impl Drop for PgShmServing {
    fn drop(&mut self) {
        for stop in self.stops.drain(..) {
            let _ = stop.send(());
        }
    }
}

/// What every shard's accept loop shares.
struct Accepting {
    listener: ShmListener,
    path: PathBuf,
    shortages: Shortages,
    budget: Arc<Budget>,
    connections: ConnectionBudget,
    user: UserId,
}

/// A bound shared-memory listener held across startup before shard accept loops start.
/// Dropped before serving, it closes the listener first and unlinks only the socket inode it bound.
pub(crate) struct PreparedPgShm {
    listener: ShmListener,
    file: SocketFile,
    user: UserId,
}

/// Validates, claims, and binds `path` before writable storage opens, retaining the bound
/// listener for [`serve_prepared_pg_shm`].
pub(crate) fn prepare_pg_shm(path: &Path) -> Result<PreparedPgShm> {
    let file = SocketFile::claim(path)?;
    let listener = ShmListener::bind(path, RING_BYTES).map_err(|e| {
        anyhow!(
            "binding the PostgreSQL shared-memory path {}: {e}",
            path.display()
        )
    })?;
    let file = file.bound();
    let user = current_user().map_err(|e| anyhow!("asking this process's user: {e}"))?;
    Ok(PreparedPgShm {
        listener,
        file,
        user,
    })
}

/// Starts shard accept loops on an already-bound [`PreparedPgShm`] listener.
pub(crate) fn serve_prepared_pg_shm<H, F>(
    runtime: &Runtime,
    prepared: PreparedPgShm,
    budget: Arc<Budget>,
    connections: ConnectionBudget,
    handler: H,
) -> Result<PgShmServing>
where
    H: Fn(ShmStream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let PreparedPgShm {
        listener,
        file,
        user,
    } = prepared;
    let accepting = Arc::new(Accepting {
        listener,
        path: file.path().to_path_buf(),
        shortages: Shortages::default(),
        budget,
        connections,
        user,
    });
    let mut serving = PgShmServing {
        file,
        stops: Vec::new(),
    };
    for shard in runtime.shard_ids() {
        let (stop, stopped) = oneshot::<()>().map_err(|e| anyhow!("a stop channel: {e}"))?;
        let (accepting, handler) = (Arc::clone(&accepting), handler.clone());
        runtime
            .spawn_on(*shard, async move {
                if let Err(error) =
                    hyper_rt::futures::spawn_detached(accept_until(stopped, accepting, handler))
                {
                    tracing::warn!(target: TARGET, event = "accept_unstarted", %error);
                }
            })
            .map_err(|e| anyhow!("{e}"))
            .context("starting a shared-memory accept loop")?;
        serving.stops.push(stop);
    }
    Ok(serving)
}

/// Binds `path` and serves the clients that connect there on every shard of `runtime`: each shard
/// accepts, and serves what it accepted. A channel past `connections`, one `budget` has no room for, and
/// one whose peer runs as another user are closed as they are accepted.
pub(crate) fn serve_pg_shm<H, F>(
    runtime: &Runtime,
    path: &Path,
    budget: Arc<Budget>,
    connections: ConnectionBudget,
    handler: H,
) -> Result<PgShmServing>
where
    H: Fn(ShmStream) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + 'static,
{
    let prepared = prepare_pg_shm(path)?;
    serve_prepared_pg_shm(runtime, prepared, budget, connections, handler)
}

/// One shard's accept loop, until its listener's handle is dropped.
async fn accept_until<H, F>(mut stopped: OneshotReceiver<()>, accepting: Arc<Accepting>, handler: H)
where
    H: Fn(ShmStream) -> F,
    F: Future<Output = ()> + 'static,
{
    let _ = race2(&mut stopped, accept(&accepting, &handler)).await;
}

/// Accepts this shard's clients and serves each as a task of its own here. Nothing the system refuses a client
/// ends it: it waits a moment and accepts again ([`ACCEPT_AGAIN`]).
async fn accept<H, F>(accepting: &Accepting, handler: &H)
where
    H: Fn(ShmStream) -> F,
    F: Future<Output = ()> + 'static,
{
    let serving = Rc::new(Serving::default());
    let again = u64::try_from(ACCEPT_AGAIN.as_nanos()).unwrap_or(u64::MAX);
    loop {
        let channel = match accepting.listener.accept().await {
            Ok(channel) => channel,
            Err(error) if unaccepted(&error) => {
                accepting.shortages.met(&accepting.path, &error);
                // No timer to wait on either: whatever else the shard runs goes first.
                if let Either::Second(Err(_)) = race2(serving.one_closed(), sleep(again)).await {
                    yield_now().await;
                }
                continue;
            }
            // The client went, or its handshake failed: its channel is gone and the next is awaited.
            Err(error) => {
                tracing::info!(target: TARGET, event = "handshake_failed", %error);
                continue;
            }
        };
        let Some(stream) = admit(accepting, &serving, channel) else {
            continue;
        };
        if let Err(error) = hyper_rt::futures::spawn_detached(handler(stream)) {
            tracing::warn!(target: TARGET, event = "unaccepted", %error, "a channel past the runtime's task room closed unanswered");
        }
    }
}

/// The stream over an accepted `channel`, or `None`, closing it, when its peer or the room refuses it.
fn admit(accepting: &Accepting, serving: &Rc<Serving>, channel: ShmChannel) -> Option<ShmStream> {
    match channel.peer_identity() {
        Ok(peer) if peer.user == accepting.user => {}
        Ok(peer) => {
            tracing::warn!(target: TARGET, event = "refused_peer", pid = ?peer.pid, "a client of another user closed unanswered");
            return None;
        }
        Err(error) => {
            tracing::info!(target: TARGET, event = "refused_peer", %error, "a client the kernel names no user for closed unanswered");
            return None;
        }
    }
    let Some(slot) = accepting.connections.try_take() else {
        let open = accepting.connections.max();
        tracing::warn!(target: TARGET, event = "refused_open", open, "a channel past the connections kept open closed unanswered");
        return None;
    };
    let bytes = u64::try_from(CHANNEL_BYTES).unwrap_or(u64::MAX);
    let room = match accepting.budget.take(Use::Sessions, bytes) {
        Ok(room) => room,
        Err(refusal) => {
            tracing::warn!(target: TARGET, event = "out_of_memory", %refusal);
            return None;
        }
    };
    Some(ShmStream {
        channel,
        carried: Vec::new(),
        at: 0,
        _room: room,
        _slot: slot,
        _place: Place::take(serving),
    })
}
