//! A database's commit pipeline and its readers ([`Store`], CP-T1.1).
//!
//! - **One writer.** A thread owns the engine. Rows reach it by channel, never by lock, and are
//!   committed as soon as it takes them, with whatever else came while it committed the last: a
//!   group commit, no row waiting for a timer. A batch is charged its rows' bytes
//!   ([`Engine::row_bytes`]) to the memory budget's room for queues (MB.1) until its commit ends:
//!   past that room it is refused ([`Refused::Full`]) rather than queued; [`Store::put_wait`] waits
//!   for room instead, until its deadline, woken by each charge given back anywhere in the budget.
//!   A batch past the budget's whole limit is refused at once ([`Refused::TooLarge`]).
//! - **Durable beside the writer.** A commit doesn't wait for the disk: a flusher thread flushes
//!   what was committed, over and over, and a write is durable once a flush that began after its
//!   commit ends ([`Store::durable`] waits for that, by the [`Ticket`] its batch was handed with).
//! - **One batch's failure is its own.** A commit that fails is tried again batch by batch: the
//!   batches that commit alone are kept, and one that can't is refused to its sender
//!   ([`Refused::Failed`]), nothing of it written.
//! - **Readers beside the writer.** A read takes a connection of its own from a pool and runs on
//!   its caller's thread, once the writes of its key handed over before it are committed.
//! - **No checkpoint in a commit's way.** A checkpointer with a connection of its own copies the log
//!   into the file without waiting for anyone. Once the log has grown past its bound it copies
//!   without pausing until little is left, and then the writer starts the log again between
//!   commits, holding the readers back for the moment it takes (a log only starts again once
//!   nothing reads from it).
//!
//! What it counts is in [`Meter`].

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use crate::memory::{Budget, Charge, Ending, QueuePressureRegistration};
use crate::meter::{Counters, Meter};
use crate::reshard::{Pos, Seq, Span};
use hyper_rt::machine::clock::{Carried, counter_scale, counter_ticks, shard_clock_ns};

mod checkout;
pub use checkout::ReadCheckout;

/// Flushes what an engine has committed to its disk, from the store's flusher thread.
pub type Flush = Box<dyn Fn() -> std::io::Result<()> + Send + Sync>;

/// What a flush begun by a [`SettledFlush`] is told once it settles: `Ok` once it and every flush
/// of the same log begun before it, by any caller, ended well; `Err` once one of them failed.
pub type Settle = Box<dyn FnOnce(std::io::Result<()>) + Send>;

/// Flushes what its engine committed and returns once its own flush ended, rather than once it
/// settled, so the store's flusher can begin the next while an older one still runs; its
/// [`Settle`] is told how it settled (docs/design/store.md, decisions 9 and 47). An error is its
/// own flush's, its `Settle` told the refusal too.
pub type SettledFlush = Box<dyn Fn(Settle) -> std::io::Result<()> + Send + Sync>;

/// Opens a connection for reading on an engine's database, from any thread.
pub type Opener<R> = Arc<dyn Fn() -> anyhow::Result<R> + Send + Sync>;

/// What a store's writer drives.
pub trait Engine: Send + 'static {
    /// What a write carries.
    type Row: Send + 'static;
    /// A connection of its own for reading.
    type Reader: Send + 'static;

    /// The key a row is of: a read of a key waits for its writes handed over before it.
    fn key(row: &Self::Row) -> &str;

    /// The bytes `row` holds from its hand-over until its commit ends, its own and what it owns:
    /// what the store charges it to the memory budget's room for queues (MB.1) for that long. 0 for
    /// a row its sender charged where it admitted it (a [`crate::database::Database`]'s command,
    /// charged at its admission until it is answered).
    fn row_bytes(row: &Self::Row) -> usize;

    /// The keys, in bytes, a store in groups routes `row` by, each given to `each` (CP-T1.9;
    /// docs/design/reshard.md, decision "The routing key is bytes"): every key it reads or writes,
    /// which must all be in one group, else [`crate::groups::Groups`] refuses it
    /// ([`Refused::Groups`]). A row with none goes to the group holding position 0. Its key, unless
    /// the engine says otherwise.
    fn routes(row: &Self::Row, each: &mut dyn FnMut(&[u8])) {
        each(Self::key(row).as_bytes());
    }

    /// The rows, in one transaction, committed whole or not at all: how many it wrote. They stay
    /// the store's: a commit that fails is tried again with fewer of them.
    fn apply(&mut self, rows: &[Self::Row]) -> anyhow::Result<usize>;

    /// The rows of whole batches (batch `i`'s end in `rows` at `ends[i]`), as many from the first
    /// as one commit of the engine holds, at least one, in one transaction: how many batches it
    /// committed and how many rows it wrote. The rest are handed to it again. By default all of
    /// them, as [`Engine::apply`] commits them; an engine whose commit outgrows its memory takes
    /// fewer (docs/design/store.md, decision 23).
    fn apply_batches(
        &mut self,
        rows: &[Self::Row],
        ends: &[usize],
    ) -> anyhow::Result<(usize, usize)> {
        let written = self.apply(rows)?;
        Ok((ends.len(), written))
    }

    /// How what it committed is flushed beside its writer (None: a commit is durable as it ends).
    fn flusher(&self) -> Option<Flush> {
        None
    }

    /// How what it committed is flushed beside its writer, each flush told how it settled apart
    /// from its return ([`SettledFlush`]), so the store's flushers overlap (`Config::flushers`).
    /// None: [`Engine::flusher`]'s, each settled as it returns.
    fn settled_flusher(&self) -> Option<SettledFlush> {
        None
    }

    /// Maximum concurrent physical syncs this engine's flusher can run in parallel without
    /// serializing on one file handle (default: `1`, matching a single WAL handle whose physical
    /// syncs serialize under one `WriteBackFile` mutex).
    ///
    /// Adaptive wave-split overlap sizes waves from live measured `(apply_dur, flush_dur)` and
    /// `available_flush_slots = min(config.flushers, engine.flush_concurrency()).saturating_sub(active_flushers)`:
    /// - When `apply_dur > flush_dur` (CPU-apply-bound) and `available_flush_slots >= 1`: `k = 2`
    ///   (2-wave double-buffered ping-pong, overlapping Wave 2's apply with Wave 1's flush;
    ///   `N / max(A, 2F) > N / (A + F) <=> A > F`).
    /// - When `apply_dur <= flush_dur` (fsync-bound): `k = 1` if `available_flush_slots <= 1`
    ///   (never split an fsync-bound backlog into two serial syncs on one slot), and
    ///   `min(floor(flush_dur / apply_dur) + 1, available_flush_slots)` when `>= 2` independent
    ///   physical sync targets are idle.
    ///
    /// Engines backed by `>= 2` independent physical sync targets override this to report their
    /// real sync concurrency, independently of whether durability settles inline
    /// ([`Engine::flusher`]) or via callback ([`Engine::settled_flusher`]).
    fn flush_concurrency(&self) -> usize {
        1
    }

    /// Opens readers on its database, from any thread (None: it reads only on itself).
    fn opener(&self) -> Option<Opener<Self::Reader>> {
        None
    }

    /// Opens a connection dedicated to the background checkpointer, from any thread.
    ///
    /// Some: takes precedence over [`Engine::opener`] and runs even when [`Engine::opener`]
    /// returns `None`.
    ///
    /// None (default): falls back to [`Engine::opener`]; when `Self::Reader` is [`crate::db::Db`],
    /// resizes that returned connection to [`crate::db::CHECKPOINTER_PAGES`] without thread-local
    /// side effects (safe across worker threads and auxiliary opens). Engines with custom wrapper
    /// `Reader` types that want checkpointer sizing (for example, via
    /// [`crate::db::Db::checkpointer_opener`]) or custom checkpointer configuration override this
    /// method.
    fn checkpointer_opener(&self) -> Option<Opener<Self::Reader>> {
        None
    }

    /// Private page-cache size in pages kept by each reader opened via [`Engine::opener`], if
    /// known: used by [`Config::for_engine`] to size memory-limited reader concurrency from the
    /// effective reader cache instead of assuming unshared [`crate::db::READER_PAGES`].
    /// [`Store::start`] honors [`Config::readers`] verbatim and does not consult this method.
    fn reader_pages(&self) -> Option<i64> {
        None
    }

    /// Copies what the log holds into the file as far as it can without waiting for the writer or
    /// the readers: what the log holds after.
    fn checkpoint(reader: &mut Self::Reader) -> anyhow::Result<Checkpointed> {
        let _ = reader;
        Ok(Checkpointed::default())
    }

    /// What a checkpoint would find, copying nothing: the frames its log holds and those not yet in
    /// its file (None: it can't tell, and the checkpointer copies at every period).
    fn uncopied(reader: &mut Self::Reader) -> anyhow::Result<Option<Checkpointed>> {
        let _ = reader;
        Ok(None)
    }

    /// Copies the rest of the log into the file and starts it again, with no reader reading (the
    /// store holds them back meanwhile): whether it did (not: something was in the way).
    fn restart_log(&mut self) -> anyhow::Result<bool> {
        Ok(true)
    }

    /// Its own upkeep, asked after every turn of the writer (`quiet`: nothing waited for it): when
    /// to ask again while nothing comes, and what its readers must do. An error stops the store.
    fn upkeep(&mut self, quiet: bool) -> anyhow::Result<Upkept> {
        let _ = quiet;
        Ok(Upkept::default())
    }

    /// The holding its database keeps with its rows, as [`Engine::keep_holding`] last kept it
    /// (None: it keeps none yet): what a group in groups answers from (CP-T1.9;
    /// docs/design/reshard.md, "A group's holding"). By default an engine keeps no holding, and
    /// can't be a group's.
    fn holding(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
        Err(anyhow::anyhow!(
            "this engine keeps no holding, so it can't be a group's"
        ))
    }

    /// Keeps `holding` with its rows, in place of the one kept before, in a commit of its own
    /// after everything committed before it, and durable, with all of those, before it returns:
    /// a restart answers from it, never from a router's memory. In an engine that keeps a log of
    /// its commits ([`Engine::head`]), it is one entry of it: a fence's.
    fn keep_holding(&mut self, holding: &[u8]) -> anyhow::Result<()> {
        let _ = holding;
        Err(anyhow::anyhow!(
            "this engine keeps no holding, so it can't be a group's"
        ))
    }

    // The copy path of a split, merge or move (CP-T1.9; docs/design/reshard.md, "Copy, then
    // catch-up, then a brief cutover"). A group's engine keeps a log of its commits: each commit
    // of rows, and each [`Engine::keep_holding`], is one entry, numbered from 1 in the order made,
    // and the log's head is the last entry's number. By default an engine keeps none, and a span
    // can't be copied out of it or into it.

    /// The bytes its rows hold now, for the planner's share of size (CP-T1.9; docs/design/reshard.md,
    /// decision "Load from the store's meter"): none if it can't say.
    fn bytes(&mut self) -> anyhow::Result<Option<u64>> {
        Ok(None)
    }

    /// Where its rows fall about half each side by position, for the planner's size cut (CP-T1.9,
    /// T-T1.9.R19; docs/design/reshard.md, decision "The size cut from the B-tree's middle key"),
    /// found without reading every row: none if it can't say.
    fn size_cut(&mut self) -> anyhow::Result<Option<crate::reshard::plan::Cut>> {
        Ok(None)
    }

    /// The number of the last entry in its log (0: none yet).
    fn head(&mut self) -> anyhow::Result<Seq> {
        Err(no_copy_path())
    }

    /// The keys whose position is in `span`, in position order, from the first of them: every key
    /// at the first `positions` positions that have any (so a position's keys are never cut in
    /// two), each with its rows as they stand now, stamped with the log's head.
    fn export(&mut self, span: Span, positions: usize) -> anyhow::Result<Exported> {
        let _ = (span, positions);
        Err(no_copy_path())
    }

    /// The keys in `span` changed by entries `after + 1` through `upto` (at most `entries` of
    /// them, from the first), each with its rows as they stand now, stamped with the log's head:
    /// none if the log no longer reaches back to `after + 1`.
    fn changed(
        &mut self,
        after: Seq,
        upto: Seq,
        span: Span,
        entries: u64,
    ) -> anyhow::Result<Option<Changed>> {
        let _ = (after, upto, span, entries);
        Err(no_copy_path())
    }

    /// Writes `moved` over what it holds of each key, one transaction, durable before it returns:
    /// a key only if [`crate::reshard::holding::replays`] its change over the stamp the key holds,
    /// and then with the moved stamp.
    fn import(&mut self, moved: &[Moved]) -> anyhow::Result<()> {
        let _ = moved;
        Err(no_copy_path())
    }

    /// Holds its log from entry `from` on (none: lets it go), durable before it returns: the old
    /// group's log from the first copy's position until its operation ends. Holding it again
    /// keeps the older of the two.
    fn keep_log(&mut self, from: Option<Seq>) -> anyhow::Result<()> {
        let _ = from;
        Err(no_copy_path())
    }

    /// Deletes the rows (and stamps) of the keys at the first `positions` positions in `span`
    /// that `garbage` says are no longer its, durable before it returns: whether none is left.
    fn sweep(
        &mut self,
        span: Span,
        positions: usize,
        garbage: &dyn Fn(Pos) -> bool,
    ) -> anyhow::Result<bool> {
        let _ = (span, positions, garbage);
        Err(no_copy_path())
    }
}

fn no_copy_path() -> anyhow::Error {
    anyhow::anyhow!("this engine keeps no log of its commits, so a span can't be copied with it")
}

pub use crate::events::{Changed, Exported, Moved, Watcher};

/// What a checkpoint left, in frames of the log: how many it holds, and how many of those aren't in
/// the file yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Checkpointed {
    pub log: u64,
    pub left: u64,
}

/// What an engine's upkeep asks of its store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Upkept {
    /// Ask again within this, while nothing comes (None: the store's idle period).
    pub again_in: Option<Duration>,
    pub readers: ForReaders,
}

/// What an engine's readers must do around its upkeep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ForReaders {
    #[default]
    Keep,
    /// It is about to replace its file: every reader lets go of it first.
    Release,
    /// Its file was replaced: readers open on the new one.
    Again,
}

/// A store's bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Hard ceiling on rows committed together, however many more wait (`usize::MAX` by default:
    /// no arbitrary row cap; adaptive wave-split overlap sizes waves from live apply vs. flush
    /// durations and idle sync slots — `k = 1` on single-handle fsync-bound WALs, `k = 2`
    /// double-buffered ping-pong when `apply_dur > flush_dur`, and multi-wave overlap when `>= 2`
    /// physical sync slots are idle — without ever splitting a single `put` batch). Explicit `0`
    /// commits one whole batch at a time; explicit `N > 0` never combines another batch whose rows
    /// would push the commit past `N` (a single batch of more than `N` rows still commits whole on
    /// its own). A commit of fewer rows still ends where its engine's commit is full (decision 23).
    pub commit_rows: usize,
    /// Reading connections, at most. Honored verbatim by [`Store::start`] and [`Store::start_with`]
    /// for the life of the store (preserved across [`ForReaders::Release`] and
    /// [`ForReaders::Again`]); `0` disables ordinary reader checkouts so reads fall back to the
    /// writer while the dedicated checkpointer still runs. Defaults to [`reader_room`] for
    /// unshared readers; construct with [`Config::for_engine`] to size from an engine's
    /// [`Engine::reader_pages`].
    pub readers: usize,
    /// How often the checkpointer looks at the log while the log is within its bound.
    pub checkpoint_every: Duration,
    /// The log's bound, in frames: past it the checkpointer copies without pausing, and once
    /// little is left (a 64th of the bound) the writer starts the log again. The log stops at
    /// twice its bound: the writer starts it again then, however much is left.
    pub log_frames: u64,
    /// How often the writer asks its engine's upkeep while nothing comes, unless it asks sooner.
    pub idle_every: Duration,
    /// Flusher threads: with more than one, a commit that lands while a flush is under way starts
    /// a flush of its own on an idle flusher instead of waiting for that one to end; it is durable
    /// once that flush and every one begun before it have ended well.
    pub flushers: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            commit_rows: usize::MAX,
            readers: machine_readers(),
            checkpoint_every: Duration::from_millis(25),
            // Each restart of the log holds the writer for 10-14 ms (on fedora's btrfs: what is
            // left copied, the file flushed, a new header synced). At 32 writers, whose commits
            // write about 73 frames each, a bound of 16,384 restarted 27 times in 20 s, and the
            // writes it held made p99.9 12-16 ms; at 131,072, 3-4 times, p99.9 9.1-10.6 ms, as with
            // no checkpoint at all (fedora, 2026-10-20). A log takes up to twice this many frames
            // of disk (1 GiB of 4 KiB pages) and keeps it.
            log_frames: 131_072,
            idle_every: Duration::from_secs(1),
            flushers: 1,
        }
    }
}

impl Config {
    /// Default configuration with memory-limited reader concurrency sized for `engine`'s effective
    /// private reader cache ([`Engine::reader_pages`]), falling back to [`reader_room`] when the
    /// engine does not report one. The resulting [`Config::readers`] value is authoritative for
    /// the life of the store (preserved across [`ForReaders::Release`] and [`ForReaders::Again`]).
    #[must_use]
    pub fn for_engine<E: Engine>(engine: &E) -> Self {
        let readers = engine
            .reader_pages()
            .map_or_else(machine_readers, machine_readers_for);
        Self {
            readers,
            ..Self::default()
        }
    }
}

/// The readers a store keeps at most, from the machine (AUDIT 2.5): one a core the operating system
/// lets the process run on (a reader reads on its caller's thread, so more readers than cores only
/// take turns on them), and no more than the share of memory the process's page pool may take
/// ([`crate::db::default_pages`], a quarter, cited there) holds readers' own caches
/// ([`crate::db::READER_PAGES`] pages each, 8 MiB). One at least; one a core when the system says
/// nothing of its memory.
#[must_use]
pub fn reader_room(cores: Option<usize>, memory: Option<u64>) -> usize {
    reader_room_for(cores, memory, crate::db::READER_PAGES)
}

/// [`reader_room`] for readers whose private page cache holds `reader_pages` pages (for example,
/// [`crate::db::SHARED_READER_PAGES`] when attached to a [`crate::db::SharedPages`] pool, or
/// [`crate::db::READER_PAGES`] when unshared).
#[must_use]
pub fn reader_room_for(cores: Option<usize>, memory: Option<u64>, reader_pages: i64) -> usize {
    let cores = cores.unwrap_or(1).max(1);
    let Some(memory) = memory else {
        return cores;
    };
    let Some(pages) = u64::try_from(reader_pages).ok().filter(|&p| p > 0) else {
        return cores;
    };
    let reader_bytes = pages.saturating_mul(crate::db::PAGE_BYTES);
    let fit = u64::try_from(crate::db::default_pages(Some(memory)))
        .unwrap_or(u64::MAX)
        .saturating_mul(crate::db::PAGE_BYTES)
        .checked_div(reader_bytes)
        .unwrap_or(0);
    cores.min(usize::try_from(fit).unwrap_or(usize::MAX)).max(1)
}

/// [`reader_room`] of this machine, read once a process, as the page pool it shares is sized
/// ([`crate::db::process_pages`]).
fn machine_readers() -> usize {
    static ROOM: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *ROOM.get_or_init(|| {
        reader_room(
            std::thread::available_parallelism().ok().map(usize::from),
            crate::memory::limit(),
        )
    })
}

fn machine_readers_for(reader_pages: i64) -> usize {
    reader_room_for(
        std::thread::available_parallelism().ok().map(usize::from),
        crate::memory::limit(),
        reader_pages,
    )
}

enum CheckpointerOpen<R> {
    Opened(R),
    /// `Engine::checkpointer_opener` or `Engine::opener` returned an error: preserve the
    /// best-effort `checkpointer_unopened` policy.
    Unopened(anyhow::Error),
    /// Post-opener resize of a direct `Db` checkpointer to `CHECKPOINTER_PAGES` failed.
    ResizeFailed(anyhow::Error),
}

/// Opens a background checkpointer connection from `dedicated` (preferred) or `fallback`
/// (resizing direct [`crate::db::Db`] connections to [`crate::db::CHECKPOINTER_PAGES`]).
/// Returns `None` when neither opener is supplied.
fn open_checkpointer<R: Send + 'static>(
    dedicated: Option<&Opener<R>>,
    fallback: Option<&Opener<R>>,
) -> Option<CheckpointerOpen<R>> {
    if let Some(checkpointer_open) = dedicated {
        return Some(match checkpointer_open() {
            Ok(reader) => CheckpointerOpen::Opened(reader),
            Err(e) => CheckpointerOpen::Unopened(e),
        });
    }
    let open = fallback?;
    let reader = match open() {
        Ok(reader) => reader,
        Err(e) => return Some(CheckpointerOpen::Unopened(e)),
    };
    if let Some(db) = (&reader as &dyn std::any::Any).downcast_ref::<crate::db::Db>()
        && let Err(e) = db.keep_pages(crate::db::CHECKPOINTER_PAGES)
    {
        return Some(CheckpointerOpen::ResizeFailed(e));
    }
    Some(CheckpointerOpen::Opened(reader))
}

/// Why a store didn't take or answer something.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The memory budget's room for queues has no room for its batch (MB.1).
    Full,
    /// Its batch's `size` in bytes is past the memory budget's whole `limit`: no room given back
    /// can fit it (MB.1; lane perf-A19).
    TooLarge { size: u64, limit: u64 },
    /// Its writer has stopped.
    Stopped,
    /// It didn't answer in time.
    Timeout,
    /// The batch's commit failed: nothing of it was written.
    Failed,
    /// A flush of its disk failed: nothing more is made durable until the store is started again
    /// on what its disk holds. After a failed flush the system may have dropped what it couldn't
    /// write, so a flush that succeeds after it proves nothing.
    Disk,
    /// The batch's rows are in more than one group ([`crate::groups`]): a batch is one group's.
    Groups,
    /// The key's group doesn't answer it now ([`crate::reshard::holding::Away`]): it is fenced for
    /// a cutover (ask again once the directory has flipped), or the router's directory is stale.
    Away(crate::reshard::holding::Away),
}

impl Refused {
    /// The API's refusal of what a store that has stopped, or whose disk failed, takes no more.
    pub(crate) fn ended(self) -> amphora_api::Refusal {
        match self {
            Self::Disk => {
                amphora_api::Refusal::Fenced("writer disk failed; reopen after recovery".into())
            }
            _ => amphora_api::Refusal::Unavailable("database writer stopped".into()),
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Self::TooLarge { size, limit } = self {
            return write!(
                f,
                "the batch's {size} bytes are past the memory budget's whole limit of {limit}"
            );
        }
        f.write_str(match self {
            Self::Full => "the store's writer is full",
            Self::TooLarge { .. } => "the batch is past the memory budget's whole limit",
            Self::Stopped => "the store's writer has stopped",
            Self::Timeout => "the store didn't answer in time",
            Self::Failed => "the batch couldn't be committed; nothing of it was written",
            Self::Disk => {
                "a flush of the store's disk failed; nothing more is made durable until it is started again"
            }
            Self::Groups => "the batch's rows are in more than one group; a batch is one group's",
            Self::Away(crate::reshard::holding::Away::Fenced(_)) => {
                "the key's group has fenced it for a cutover; ask again once the directory has flipped"
            }
            Self::Away(crate::reshard::holding::Away::Elsewhere) => {
                "the key's group doesn't hold it: the router's directory is stale"
            }
        })
    }
}

impl std::error::Error for Refused {}

type Job<E> = Box<dyn FnOnce(&mut E) + Send>;

enum Msg<E: Engine> {
    /// Rows, the keys they are of, what becomes of them, their charge (none: they charge
    /// nothing, [`Engine::row_bytes`]), and whether they arrived while all flushers were busy.
    Rows {
        rows: Vec<E::Row>,
        keys: Vec<String>,
        fate: Arc<Fate>,
        queued: Option<Charge>,
        coalesced: bool,
    },
    /// Run on the engine, between commits (what was sent before it is committed first).
    Run(Job<E>),
}

/// A batch handed to a store's writer: [`Store::durable`] says what became of it.
#[derive(Debug, Clone)]
pub struct Ticket(Option<Arc<Fate>>);

/// Told once its batch is durable, or why it won't be; on the store's notifier thread, so quickly.
pub type Then = Box<dyn FnOnce(Result<(), Refused>) + Send>;

/// What becomes of a batch: its state, and who is told once it is durable.
struct Fate {
    /// [`UNSETTLED`], [`FAILED`], [`STOPPED`], [`DISK_FAILED`], or the number of the commit its
    /// batch is in (numbered from 1).
    state: AtomicU64,
    then: Mutex<Option<Then>>,
}

impl std::fmt::Debug for Fate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fate")
            .field("state", &self.state.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// A batch not yet committed, failed, or abandoned on stop.
const UNSETTLED: u64 = 0;
/// A batch whose commit failed.
const FAILED: u64 = u64::MAX;
/// A batch abandoned before commit because the writer stopped or unwound.
const STOPPED: u64 = u64::MAX - 1;
/// A batch abandoned before commit after a flush of the store's disk failed.
const DISK_FAILED: u64 = u64::MAX - 2;

/// Outcome handed to the notifier thread for a settled batch's callback.
#[derive(Clone, Copy)]
enum Notice {
    Committed(u64),
    Refused(Refused),
}

/// The batches whose senders are told once they are durable ([`Store::put_then`]), for the
/// notifier.
#[derive(Default)]
struct Notices {
    /// Committed, in commit order: told once a flush covers their commit.
    awaiting: VecDeque<(u64, Arc<Fate>)>,
    /// Refused: told at once.
    refused: Vec<(Arc<Fate>, Refused)>,
    /// Commits durable.
    durable: u64,
    disk_failed: bool,
    stopping: bool,
    #[cfg(test)]
    waits: usize,
}

/// Batches settled (committed, failed or let go) and commits made, counted together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Progress {
    batches: u64,
    commits: u64,
}

/// Explicit wave-split early-flush cohort bound under `Sends::committed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WaveReady {
    /// Highest `Committed::batches` from a completed non-final wave of an adaptive wave split.
    ready_batches: u64,
    /// Highest `Committed::batches` belonging to that planned wave cohort (`ready_batches +
    /// remaining_cohort_batches`). An idle flusher may bypass Decision 14's `before` fence only
    /// while `before <= cohort_end`, so unrelated batches handed outside the cohort are never
    /// skipped.
    cohort_end: u64,
}

/// Committed progress plus wave-split and apply-timing flush coordination under
/// `Sends::committed`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Committed {
    batches: u64,
    commits: u64,
    /// Commits eligible for adaptive `(apply_dur, flush_dur)` timing (excludes 1-row `reader_wait`
    /// commits so tiny RYW commits do not poison the overlap ratio).
    timed_commits: u64,
    /// Planned wave cohort eligible for early flush without violating Decision 14 for later work.
    wave: Option<WaveReady>,
    /// Writer's latest `ApplyTiming` snapshot, published on every commit so an idle flusher can
    /// evaluate `apply_hides_flush` without touching `WriterWake::inbox`.
    apply_timing: ApplyTiming,
}

impl Committed {
    const fn progress(self) -> Progress {
        Progress {
            batches: self.batches,
            commits: self.commits,
        }
    }
}

/// What was handed to the writer, and how much of it is committed and durable, counted rather
/// than numbered in order (that took one lock with every batch queued and every read):
/// - a read of a key waits until as many of the key's batches are committed as had been handed
///   over when it began;
/// - a sync waits until as many batches in all are durable as had been handed over when it began.
struct Sends {
    /// The keys with batches handed and not yet committed, in shards by key: an entry goes once all
    /// it was handed is committed.
    keys: Vec<Mutex<HashMap<String, Counts>>>,
    /// Where a key would go if a shard were missing (none is: the index is taken modulo their number).
    spare: Mutex<HashMap<String, Counts>>,
    /// Gives each key's entry its own number: a reader that finds another entry (or none) where it
    /// read one knows everything its entry was handed is committed.
    epochs: AtomicU64,
    handed: AtomicU64,
    /// Batches settled in all (committed, failed or let go), and commits made: readers see them.
    committed: Mutex<Committed>,
    done: Condvar,
    /// Batches settled and commits made, durable: a flush that began after them ended.
    durable: Mutex<Progress>,
    flushed: Condvar,
    /// Last timed flush duration in nanoseconds (`0` = unmeasured, saturated at `u64::MAX`),
    /// stored on timed flush completion and read lock-free by `apply_hides_flush`.
    last_flush_ns: AtomicU64,
    /// Its engine's commits are durable as they end: no flusher.
    durable_as_committed: AtomicBool,
    /// The writer has stopped: the flusher flushes what is left, then stops.
    stopping: AtomicBool,
    /// A flush failed: the store takes nothing more, and acknowledges nothing more durable.
    disk_failed: AtomicBool,
    /// Either of the two above, told to the senders waiting for the memory budget's room
    /// ([`Store::charge_queue`], lane perf-A28).
    ending: Ending,
    claims: Mutex<Claims>,
    notices: Mutex<Notices>,
    noticed: Condvar,
    #[cfg(test)]
    notifier_parked: Condvar,
}

/// The flushes begun ([`flusher`]): a flush's target is made durable only once it and every flush
/// begun before it have ended well (docs/design/store.md, decision 9). A flush that failed never ends
/// well, so nothing begun after it is made durable: the disk may have dropped what it was writing,
/// and a later flush that succeeds doesn't vouch for that.
#[derive(Default)]
struct Claims {
    /// The most batches any flusher has begun a flush for: an idle flusher begins one once more are
    /// committed.
    batches: u64,
    /// Highest `Committed::timed_commits` already claimed by an earlier flush.
    timed_commits: u64,
    /// The flushes not yet made durable, in the order they began: each one's target, and whether it
    /// ended well. A run of those that ended well is kept as its last, which makes the rest durable
    /// with it, so at most two a flusher are kept.
    under_way: VecDeque<(Progress, bool)>,
}

impl Claims {
    /// The flush of `target` ended well: what is durable now, if anything is.
    fn ended_well(&mut self, target: Progress) -> Option<Progress> {
        let mut kept = VecDeque::with_capacity(self.under_way.len());
        for (t, done) in self.under_way.drain(..) {
            let done = done || t == target;
            if done && kept.back().is_some_and(|&(_, d)| d) {
                kept.pop_back();
            }
            kept.push_back((t, done));
        }
        let mut durable = None;
        while let Some(&(t, true)) = kept.front() {
            kept.pop_front();
            durable = Some(t);
        }
        self.under_way = kept;
        durable
    }
}

/// A key's batches handed and committed, under its entry's number.
struct Counts {
    epoch: u64,
    handed: u64,
    committed: u64,
}

/// Shards of the keys' counts.
const SHARDS: u64 = 64;

impl Default for Sends {
    fn default() -> Self {
        Self {
            keys: (0..SHARDS).map(|_| Mutex::default()).collect(),
            spare: Mutex::default(),
            epochs: AtomicU64::new(1),
            handed: AtomicU64::new(0),
            committed: Mutex::new(Committed::default()),
            done: Condvar::new(),
            durable: Mutex::new(Progress::default()),
            flushed: Condvar::new(),
            last_flush_ns: AtomicU64::new(0),
            durable_as_committed: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            disk_failed: AtomicBool::new(false),
            ending: Ending::new(),
            claims: Mutex::default(),
            notices: Mutex::default(),
            noticed: Condvar::new(),
            #[cfg(test)]
            notifier_parked: Condvar::new(),
        }
    }
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Sends {
    fn shard(&self, key: &str) -> MutexGuard<'_, HashMap<String, Counts>> {
        let h = key.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        });
        let i = usize::try_from(h.checked_rem(SHARDS).unwrap_or(0)).unwrap_or(0);
        locked(self.keys.get(i).unwrap_or(&self.spare))
    }

    /// A batch with rows of `keys` handed over (before it is queued).
    fn handing(&self, keys: &[String]) {
        for k in keys {
            let mut shard = self.shard(k);
            let c = shard.entry(k.clone()).or_insert_with(|| Counts {
                epoch: self.epochs.fetch_add(1, Ordering::Relaxed),
                handed: 0,
                committed: 0,
            });
            c.handed = c.handed.saturating_add(1);
        }
        self.handed.fetch_add(1, Ordering::AcqRel);
    }

    /// A batch of `keys` committed, or let go (a send that failed, a commit that failed): nothing
    /// waits on it any longer once [`Sends::wake`] counts it.
    fn settled(&self, keys: &[String]) {
        for k in keys {
            let mut shard = self.shard(k);
            if let Some(c) = shard.get_mut(k) {
                c.committed = c.committed.saturating_add(1);
                if c.committed >= c.handed {
                    shard.remove(k);
                }
            }
        }
    }

    /// `batches` more are settled, and `commits` made in all: readers and senders waiting on them
    /// look again.
    fn wake(&self, batches: u64, commits: u64) {
        self.wake_commit(batches, commits, 0, None, None);
    }

    fn wake_commit(
        &self,
        batches: u64,
        commits: u64,
        timed_delta: u64,
        wave_remaining: Option<u64>,
        apply_timing: Option<ApplyTiming>,
    ) {
        let now = {
            let mut committed = locked(&self.committed);
            committed.batches = committed.batches.saturating_add(batches);
            committed.commits = committed.commits.max(commits);
            committed.timed_commits = committed.timed_commits.saturating_add(timed_delta);
            if let Some(timing) = apply_timing {
                committed.apply_timing = timing;
            }
            if let Some(remaining) = wave_remaining {
                committed.wave = Some(WaveReady {
                    ready_batches: committed.batches,
                    cohort_end: committed.batches.saturating_add(remaining),
                });
            } else if committed
                .wave
                .is_some_and(|w| committed.batches >= w.cohort_end)
            {
                committed.wave = None;
            }
            self.done.notify_all();
            committed.progress()
        };
        if self.durable_as_committed.load(Ordering::Relaxed) {
            self.made_durable(now);
        }
    }

    fn record_flush_dur(&self, dur: Duration) {
        let ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
        self.last_flush_ns.store(ns, Ordering::Release);
    }

    /// Waits until the batches of `key` handed over before now are committed (every key's: None),
    /// up to `until`: whether they are. Registers with `wake` outside all `Sends` locks whenever
    /// uncommitted writes exist so coalescing never adds RYW latency.
    fn wait<E: Engine>(
        &self,
        key: Option<&str>,
        until: Instant,
        wake: &Arc<WriterWake<E>>,
    ) -> bool {
        match key {
            None => {
                let target = self.handed.load(Ordering::Acquire);
                let already = { locked(&self.committed).batches >= target };
                if already {
                    return true;
                }
                let _guard = wake.wait_all();
                self.wait_until(until, |_| true, target)
            }
            Some(k) => {
                let pending = { self.shard(k).get(k).map(|c| (c.epoch, c.handed)) };
                let Some((epoch, target)) = pending else {
                    return true;
                };
                let _guard = wake.wait_key(k);
                self.wait_until(
                    until,
                    |this| {
                        this.shard(k)
                            .get(k)
                            .is_none_or(|c| c.epoch != epoch || c.committed >= target)
                    },
                    0,
                )
            }
        }
    }

    /// Waits until `ready` holds and the batches settled reach `total`, up to `until`.
    fn wait_until(&self, until: Instant, ready: impl Fn(&Self) -> bool, total: u64) -> bool {
        let mut committed = locked(&self.committed);
        while !(committed.batches >= total && ready(self)) {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            committed = self
                .done
                .wait_timeout(committed, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    fn made_durable(&self, through: Progress) {
        {
            let mut durable = locked(&self.durable);
            if through.batches <= durable.batches && through.commits <= durable.commits {
                return;
            }
            durable.batches = durable.batches.max(through.batches);
            durable.commits = durable.commits.max(through.commits);
            self.flushed.notify_all();
        }
        let mut notices = locked(&self.notices);
        notices.durable = notices.durable.max(through.commits);
        self.noticed.notify_all();
    }

    /// The commits durable so far, once more than `seen` are, or `most` has passed, or the store
    /// stops or its disk failed: what a checkpointer that copied everything durable waits for
    /// (decision 25).
    fn flushed_past(&self, seen: u64, most: Duration) -> u64 {
        let began = Instant::now();
        let mut durable = locked(&self.durable);
        while durable.commits <= seen
            && !self.stopping.load(Ordering::Relaxed)
            && !self.disk_failed.load(Ordering::SeqCst)
        {
            let left = most.saturating_sub(began.elapsed());
            if left.is_zero() {
                break;
            }
            durable = self
                .flushed
                .wait_timeout(durable, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        durable.commits
    }

    /// Files each settled batch's notification outcome for the notifier thread.
    fn to_tell(&self, fates: impl Iterator<Item = (Arc<Fate>, Notice)>) {
        let mut notices = locked(&self.notices);
        for (fate, notice) in fates {
            match notice {
                Notice::Committed(c) => notices.awaiting.push_back((c, fate)),
                Notice::Refused(why) => notices.refused.push((fate, why)),
            }
        }
        self.noticed.notify_all();
    }

    /// Waits until as many batches are durable as had been handed over when it was asked, up to
    /// `until`.
    fn wait_durable(&self, until: Instant) -> Result<(), Refused> {
        let target = self.handed.load(Ordering::Acquire);
        let mut durable = locked(&self.durable);
        while durable.batches < target {
            if self.disk_failed.load(Ordering::SeqCst) {
                return Err(Refused::Disk);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Refused::Timeout);
            }
            durable = self
                .flushed
                .wait_timeout(durable, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        Ok(())
    }

    /// Waits until the batch whose fate is `fate` is committed and then flushed, up to `until`; see
    /// [`Store::durable`].
    fn wait_ticket(&self, fate: &Fate, until: Instant) -> Result<(), Refused> {
        let commit = {
            let mut committed = locked(&self.committed);
            loop {
                match fate.state.load(Ordering::Acquire) {
                    FAILED => return Err(Refused::Failed),
                    STOPPED => return Err(Refused::Stopped),
                    DISK_FAILED => return Err(Refused::Disk),
                    UNSETTLED if self.disk_failed.load(Ordering::SeqCst) => {
                        return Err(Refused::Disk);
                    }
                    UNSETTLED if self.stopping.load(Ordering::Acquire) => {
                        return Err(Refused::Stopped);
                    }
                    UNSETTLED => {}
                    commit => break commit,
                }
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(Refused::Timeout);
                }
                committed = self
                    .done
                    .wait_timeout(committed, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        };
        let mut durable = locked(&self.durable);
        while durable.commits < commit {
            if self.disk_failed.load(Ordering::SeqCst) {
                return Err(Refused::Disk);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Refused::Timeout);
            }
            durable = self
                .flushed
                .wait_timeout(durable, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        Ok(())
    }

    fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        {
            let _committed = locked(&self.committed);
            self.done.notify_all();
        }
        {
            let _durable = locked(&self.durable);
            self.flushed.notify_all();
        }
        {
            let mut notices = locked(&self.notices);
            notices.stopping = true;
            self.noticed.notify_all();
        }
        self.ending.end(&Refused::Stopped.ended());
    }

    /// The flush of `target` settled ([`flusher`]): made durable once every flush the store began
    /// before it settled well too ([`Claims`]); failed, the store makes nothing more durable, as
    /// after a failed flush the system may have dropped what it couldn't write (Linux marks those
    /// pages clean), so a later flush that succeeds proves nothing (docs/design/store.md,
    /// decision 9).
    fn flush_settled(&self, target: Progress, settled: &std::io::Result<()>) {
        match settled {
            Ok(()) => {
                let durable = locked(&self.claims).ended_well(target);
                if let Some(through) = durable {
                    self.made_durable(through);
                }
            }
            Err(e) => {
                tracing::error!(target: "amphora.store", event = "flush_failed", error = %e, "the log couldn't be flushed; the store makes nothing more durable until it is started again");
                self.disk_failed();
            }
        }
    }

    /// A flush failed: whoever waits for a commit or a flush is told.
    fn disk_failed(&self) {
        self.disk_failed.store(true, Ordering::SeqCst);
        {
            let _committed = locked(&self.committed);
            self.done.notify_all();
        }
        {
            let _durable = locked(&self.durable);
            self.flushed.notify_all();
        }
        {
            let mut notices = locked(&self.notices);
            notices.disk_failed = true;
            self.noticed.notify_all();
        }
        self.ending.end(&Refused::Disk.ended());
    }

    /// Why the store takes nothing more, once it doesn't.
    fn ended(&self) -> Option<Refused> {
        if self.disk_failed.load(Ordering::SeqCst) {
            Some(Refused::Disk)
        } else if self.stopping.load(Ordering::Relaxed) {
            Some(Refused::Stopped)
        } else {
            None
        }
    }
}

/// The notifier: tells each sender of [`Store::put_then`] once its batch is durable, or why it won't
/// be, on a thread of its own so no flush waits for a sender's code. It stops once the writer has
/// stopped and no one is left to tell.
fn notifier(sends: &Sends) {
    loop {
        let (ready, refused) = {
            let mut notices = locked(&sends.notices);
            loop {
                let durable = notices.durable;
                let due = notices.awaiting.front().is_some_and(|(c, _)| *c <= durable);
                if due
                    || !notices.refused.is_empty()
                    || (notices.disk_failed && !notices.awaiting.is_empty())
                {
                    break;
                }
                if notices.awaiting.is_empty() && notices.stopping {
                    return;
                }
                #[cfg(test)]
                {
                    notices.waits = notices.waits.saturating_add(1);
                    sends.notifier_parked.notify_all();
                }
                notices = sends
                    .noticed
                    .wait(notices)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            let durable = notices.durable;
            let mut ready = Vec::new();
            while notices.awaiting.front().is_some_and(|(c, _)| *c <= durable) {
                if let Some((_, fate)) = notices.awaiting.pop_front() {
                    ready.push(fate);
                }
            }
            let mut refused = std::mem::take(&mut notices.refused);
            // Committed but never to be durable: a flush failed.
            if notices.disk_failed {
                refused.extend(
                    notices
                        .awaiting
                        .drain(..)
                        .map(|(_, fate)| (fate, Refused::Disk)),
                );
            }
            (ready, refused)
        };
        let tell = |fate: &Fate, answer: Result<(), Refused>| {
            if let Some(then) = locked(&fate.then).take() {
                then(answer);
            }
        };
        for fate in &ready {
            tell(fate, Ok(()));
        }
        for (fate, why) in &refused {
            tell(fate, Err(*why));
        }
    }
}

/// Returns whether both the committed `ready_batches` about to flush and the handed
/// `pending_batches` about to apply have clamped predicted apply durations strictly exceeding
/// `last_flush_ns`, satisfying the closed-form two-half double-buffering condition
/// (`A_ready > F && A_pending > F`, zero picked constants; `0` means unmeasured).
fn apply_hides_flush(
    apply_timing: ApplyTiming,
    ready_batches: usize,
    pending_batches: usize,
    last_flush_ns: u64,
) -> bool {
    if last_flush_ns == 0 || ready_batches == 0 || pending_batches == 0 {
        return false;
    }
    let flush_ns = u128::from(last_flush_ns);
    apply_timing.predict_clamped_apply(ready_batches).as_nanos() > flush_ns
        && apply_timing
            .predict_clamped_apply(pending_batches)
            .as_nanos()
            > flush_ns
}

/// A flusher: flushes what was committed as soon as there is some no flusher has begun a flush
/// for, again and again; each flush makes durable what was committed before it began, once every
/// flush begun before it has ended well too ([`Claims`]). With one flusher a commit waits for the
/// flush under way and the next; with more, an idle one begins the next at once. A flush that fails
/// is the last.
///
/// Before it begins, it waits for the batches handed to the writer by the time it found something
/// to flush to be committed or refused, each a commit of the writer away; what is handed after
/// joins the next flush (docs/design/store.md, decision 14).
fn flusher<E: Engine>(
    sends: &Arc<Sends>,
    flush: &Flusher,
    meter: &Meter,
    wake: &Arc<WriterWake<E>>,
    mut exit_guard: FlusherExitGuard<E>,
) {
    loop {
        let (target, has_timed_commit) = {
            let mut committed = locked(&sends.committed);
            let mut handed: Option<u64> = None;
            loop {
                let ending = sends.stopping.load(Ordering::Relaxed)
                    || sends.disk_failed.load(Ordering::SeqCst);
                {
                    let mut claims = locked(&sends.claims);
                    if committed.batches > claims.batches {
                        let before =
                            *handed.get_or_insert_with(|| sends.handed.load(Ordering::Acquire));
                        let wave_ready = committed.wave.is_some_and(|w| {
                            w.ready_batches > claims.batches && before <= w.cohort_end
                        });
                        let ready_batches =
                            usize::try_from(committed.batches.saturating_sub(claims.batches))
                                .unwrap_or(usize::MAX);
                        let pending_batches =
                            usize::try_from(before.saturating_sub(committed.batches))
                                .unwrap_or(usize::MAX);
                        let apply_hides = apply_hides_flush(
                            committed.apply_timing,
                            ready_batches,
                            pending_batches,
                            sends.last_flush_ns.load(Ordering::Acquire),
                        );
                        if committed.batches >= before || wave_ready || apply_hides || ending {
                            let progress = committed.progress();
                            let has_timed_commit = committed.timed_commits > claims.timed_commits;
                            claims.batches = committed.batches;
                            claims.timed_commits = committed.timed_commits;
                            claims.under_way.push_back((progress, false));
                            break (progress, has_timed_commit);
                        }
                    } else {
                        handed = None;
                    }
                }
                if ending {
                    return;
                }
                // Every batch settled, the store stopping and a failed flush wake it (`Sends::wake`,
                // `stop`, `disk_failed`, each under this lock).
                committed = sends
                    .done
                    .wait(committed)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        };
        exit_guard.begin_flush();
        let began = Instant::now();
        match flush {
            Flusher::Plain(flush) => {
                let flushed = flush();
                if flushed.is_ok() {
                    let elapsed = began.elapsed();
                    if has_timed_commit {
                        sends.record_flush_dur(elapsed);
                    }
                    exit_guard.end_flush(if has_timed_commit {
                        Some(elapsed)
                    } else {
                        None
                    });
                    meter.flushed(elapsed);
                    sends.flush_settled(target, &flushed);
                } else {
                    sends.flush_settled(target, &flushed);
                    // A flush that failed is the last.
                    if !sends.disk_failed.load(Ordering::SeqCst) {
                        sends.disk_failed();
                    }
                    wake.notify_disk_failed();
                    return;
                }
            }
            Flusher::Settled(flush) => {
                let told = Arc::clone(sends);
                let wake_cb = Arc::clone(wake);
                let flushed = flush(Box::new(move |settled| {
                    told.flush_settled(target, &settled);
                    if settled.is_err() {
                        wake_cb.notify_disk_failed();
                    }
                }));
                // A flush that failed is the last.
                if flushed.is_err() {
                    if !sends.disk_failed.load(Ordering::SeqCst) {
                        sends.disk_failed();
                    }
                    wake.notify_disk_failed();
                    return;
                }
                let elapsed = began.elapsed();
                if has_timed_commit {
                    sends.record_flush_dur(elapsed);
                }
                exit_guard.end_flush(if has_timed_commit {
                    Some(elapsed)
                } else {
                    None
                });
                meter.flushed(elapsed);
            }
        }
    }
}

/// How a store's flushers flush ([`Engine::flusher`], [`Engine::settled_flusher`]).
enum Flusher {
    /// Each flush settled as it returns.
    Plain(Flush),
    /// Each flush returns once it ended, told apart how it settled.
    Settled(SettledFlush),
}

/// How a store's checkpointer copies its engine's log into its file.
struct Checkpointing<R> {
    copy: fn(&mut R) -> anyhow::Result<Checkpointed>,
    uncopied: fn(&mut R) -> anyhow::Result<Option<Checkpointed>>,
    /// How often it looks while the log is within its bound.
    every: Duration,
    /// The log's bound, in frames.
    bound: u64,
}

impl<R> Checkpointing<R> {
    fn of<E: Engine<Reader = R>>(config: &Config) -> Self {
        Self {
            copy: E::checkpoint,
            uncopied: E::uncopied,
            every: config.checkpoint_every,
            bound: config.log_frames,
        }
    }
}

/// Lifecycle of a checkpointer-initiated log restart:
/// - `Idle`: no restart pending.
/// - `Requested`: checkpointer newly asked for a restart; the writer wakes immediately out of
///   coalescing or idle wait.
/// - `Refused`: the writer tried [`Engine::restart_log`] and got `Ok(false)` (a slow read still
///   holds the closing segment, another connection writes, or backup has not shipped); the restart
///   stays armed for the writer's next real turn (`Commit` or `Idle`) without re-triggering an
///   immediate zero-wait wakeup.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RestartState {
    Idle = 0,
    Requested = 1,
    Refused = 2,
}

struct RestartSignal(AtomicU8);

impl RestartSignal {
    const IDLE: u8 = RestartState::Idle as u8;
    const REQUESTED: u8 = RestartState::Requested as u8;
    const REFUSED: u8 = RestartState::Refused as u8;

    const fn new() -> Self {
        Self(AtomicU8::new(Self::IDLE))
    }

    fn state(&self) -> RestartState {
        match self.0.load(Ordering::Acquire) {
            Self::REQUESTED => RestartState::Requested,
            Self::REFUSED => RestartState::Refused,
            _ => RestartState::Idle,
        }
    }

    /// Transitions `Idle -> Requested` and returns `true` only on that edge so an already-pending
    /// or refused restart does not re-wake the writer.
    fn request(&self) -> bool {
        self.0
            .compare_exchange(
                Self::IDLE,
                Self::REQUESTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn is_pending(&self) -> bool {
        self.state() != RestartState::Idle
    }

    fn is_requested(&self) -> bool {
        self.state() == RestartState::Requested
    }

    fn record(&self, outcome: &anyhow::Result<bool>) {
        let next = match outcome {
            Ok(false) => Self::REFUSED,
            Ok(true) | Err(_) => Self::IDLE,
        };
        self.0.store(next, Ordering::Release);
    }

    fn clear(&self) {
        self.0.store(Self::IDLE, Ordering::Release);
    }
}

/// The readers: connections of their own for reading, which a read takes from the pool and uses on
/// its own thread (no thread between a read and its answer), opened as reads want them, up to the
/// store's bound. None while the engine replaces its file: reads go to the writer then.
struct Readers<R> {
    /// Opens a reader on the database in use; none while its file is being replaced.
    open: Mutex<Option<Opener<R>>>,
    pool: Mutex<Pool<R>>,
    returned: Condvar,
    most: usize,
    /// The checkpointer: a connection of its own copying the log into the file, never in a
    /// commit's way. It goes and comes back with the readers.
    checkpointer: Mutex<Option<(mpsc::Sender<()>, std::thread::JoinHandle<()>)>>,
    /// The checkpointer found the log past its bound: the writer starts it again.
    restart: Arc<RestartSignal>,
    meter: Arc<Meter>,
    /// G3 step 6 (prototype F): a slot a reader, taken without a lock every reader shares; the
    /// pool, `open` aside, unused then. None: the pool (`ReadCheckout`).
    slots: Option<checkout::Slots<R>>,
}

/// The readers not reading, how many are reading, and which database they were opened on (a reader
/// of an earlier one, given back, is let go).
struct Pool<R> {
    idle: Vec<R>,
    out: usize,
    generation: u64,
}

impl<R: Send + 'static> Readers<R> {
    fn with_checkout(most: usize, meter: Arc<Meter>, checkout: ReadCheckout) -> Self {
        Self {
            open: Mutex::new(None),
            pool: Mutex::new(Pool {
                idle: Vec::new(),
                out: 0,
                generation: 0,
            }),
            returned: Condvar::new(),
            most,
            checkpointer: Mutex::new(None),
            restart: Arc::new(RestartSignal::new()),
            meter,
            slots: match checkout {
                ReadCheckout::Pool => None,
                ReadCheckout::Slots => Some(checkout::Slots::new(most)),
            },
        }
    }

    /// Publishes ordinary readers (when `self.most > 0` and `engine.opener()` is `Some`) and
    /// starts the background checkpointer from `engine.checkpointer_opener()`, falling back to
    /// `engine.opener()` when no dedicated opener is supplied.
    fn start_for_engine<E: Engine<Reader = R>>(
        &self,
        engine: &E,
        config: &Config,
        sends: &Arc<Sends>,
        wake: &Arc<WriterWake<E>>,
    ) -> anyhow::Result<()> {
        let dedicated = engine.checkpointer_opener();
        let ordinary = if self.most > 0 || dedicated.is_none() {
            engine.opener()
        } else {
            None
        };
        let Some(checkpointer_open) = open_checkpointer(dedicated.as_ref(), ordinary.as_ref())
        else {
            return Ok(());
        };
        let opened_checkpointer = match checkpointer_open {
            CheckpointerOpen::Opened(reader) => Ok(reader),
            CheckpointerOpen::Unopened(e) => Err(e),
            CheckpointerOpen::ResizeFailed(e) => return Err(e),
        };
        let wake_restart = Arc::clone(wake);
        self.start(
            ordinary,
            opened_checkpointer,
            Checkpointing::of::<E>(config),
            Arc::clone(sends),
            Arc::new(move || wake_restart.notify_restart()),
        );
        Ok(())
    }

    /// Reads with `open` (when supplied and `self.most > 0`), and runs a checkpointer using
    /// `opened_checkpointer` as `checkpointing` says.
    fn start(
        &self,
        open: Option<Opener<R>>,
        opened_checkpointer: anyhow::Result<R>,
        checkpointing: Checkpointing<R>,
        sends: Arc<Sends>,
        wake_restart: Arc<dyn Fn() + Send + Sync>,
    ) {
        let Checkpointing {
            copy,
            uncopied,
            every,
            bound,
        } = checkpointing;
        *locked(&self.open) = open.filter(|_| self.most > 0);
        let checkpointer = match opened_checkpointer {
            Ok(mut reader) => {
                let (tx, rx) = mpsc::channel::<()>();
                let (restart, meter) = (self.restart.clone(), self.meter.clone());
                let thread = std::thread::Builder::new()
                    .name("amphora-checkpoint".into())
                    .spawn(move || {
                        let mut failures = 0u64;
                        // Past its bound, the log is copied without pausing, until a pass copies
                        // nothing new: only what a flush made durable is copied (decision 15), so
                        // the next pass waits for a flush (decision 25).
                        let mut draining = false;
                        let mut caught_up = false;
                        // The frames the last pass left copied, and the commits durable then.
                        let mut copied_through: Option<u64> = None;
                        let mut durable = 0u64;
                        let drained = (bound / 64).max(1);
                        loop {
                            // A restart asked for is the writer's to make: no pass holds it up.
                            let pause = if !draining || restart.is_pending() {
                                every
                            } else {
                                if caught_up {
                                    durable = sends.flushed_past(durable, every);
                                }
                                Duration::ZERO
                            };
                            if !matches!(
                                rx.recv_timeout(pause),
                                Err(mpsc::RecvTimeoutError::Timeout)
                            ) {
                                break;
                            }
                            // Within its bound, the log isn't copied: a recovery reads all of it
                            // whatever was, and a page changed by many commits is copied once for
                            // them all (decision 35). An engine that can't tell, or fails to, is
                            // copied, and the copy says why it fails.
                            if !draining
                                && matches!(uncopied(&mut reader), Ok(Some(c)) if c.log <= bound)
                            {
                                continue;
                            }
                            let began = Instant::now();
                            let copied = copy(&mut reader);
                            meter.checkpointed(began.elapsed());
                            match copied {
                                Ok(c) => {
                                    draining = c.log > bound;
                                    let through = c.log.saturating_sub(c.left);
                                    caught_up = copied_through == Some(through);
                                    copied_through = Some(through);
                                    // What the writer's restart copies is what is left, and what
                                    // was committed since.
                                    if draining
                                        && (c.left <= drained || c.log > bound.saturating_mul(2))
                                        && restart.request()
                                    {
                                        wake_restart();
                                    }
                                }
                                Err(e) => {
                                    draining = false;
                                    caught_up = false;
                                    failures = failures.saturating_add(1);
                                    if failures.is_power_of_two() {
                                        tracing::warn!(target: "amphora.store", event = "checkpoint_failed", error = %format!("{e:#}"), failures, "the log couldn't be copied into the file");
                                    }
                                }
                            }
                        }
                    });
                thread.ok().map(|handle| (tx, handle))
            }
            Err(e) => {
                tracing::warn!(target: "amphora.store", event = "checkpointer_unopened", error = %format!("{e:#}"), "the checkpointer couldn't be opened");
                None
            }
        };
        *locked(&self.checkpointer) = checkpointer;
    }

    /// Lets every reader go, once each read under way is done: none holds the database after.
    fn release(&self) {
        *locked(&self.open) = None;
        {
            let mut pool = locked(&self.pool);
            pool.generation = pool.generation.wrapping_add(1);
            pool.idle.clear();
            while pool.out > 0 {
                pool = self
                    .returned
                    .wait(pool)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
        // Each slot once its read is done: `open` is gone, so none is opened in it again.
        if let Some(slots) = &self.slots {
            let mut all = slots.take_all();
            for reader in all.readers() {
                *reader = None;
            }
        }
        if let Some((tx, handle)) = locked(&self.checkpointer).take() {
            drop(tx);
            let _ = handle.join();
        }
        self.restart.clear();
    }

    fn run_restart(&self, restart: impl FnOnce() -> anyhow::Result<bool>) -> RestartOutcome {
        let began = Instant::now();
        let restarted = restart();
        self.meter.restarted(Duration::ZERO, began.elapsed());
        self.restart.record(&restarted);
        match restarted {
            Ok(true) => RestartOutcome::Done,
            Ok(false) => RestartOutcome::Refused,
            Err(e) => {
                tracing::warn!(target: "amphora.store", event = "restart_failed", error = %format!("{e:#}"), "the log couldn't be started again");
                RestartOutcome::Done
            }
        }
    }

    /// Starts the log again with `restart`, if the checkpointer asked (newly requested or
    /// previously refused): the writer's switch to the log's free segment, which waits for no read
    /// and no pass (decision 45).
    fn restart_if_asked(&self, restart: impl FnOnce() -> anyhow::Result<bool>) -> RestartOutcome {
        if !self.restart.is_pending() {
            return RestartOutcome::NotRun;
        }
        self.run_restart(restart)
    }

    /// Starts the log again with `restart` only on a brand-new checkpointer request (`Requested`),
    /// preserving the refused-restart retry policy across intra-turn transaction boundaries.
    fn restart_if_requested(
        &self,
        restart: impl FnOnce() -> anyhow::Result<bool>,
    ) -> RestartOutcome {
        if !self.restart.is_requested() {
            return RestartOutcome::NotRun;
        }
        self.run_restart(restart)
    }

    /// Runs `f` on a reader, on this thread: one idle, or one opened now, or the first given back
    /// before `until`. None when there are no readers now (the writer reads instead).
    fn with<T>(
        &self,
        until: Instant,
        f: impl FnOnce(&mut R) -> anyhow::Result<T>,
    ) -> Option<anyhow::Result<T>> {
        if self.most == 0 {
            return None;
        }
        if let Some(slots) = &self.slots {
            return self.with_slot(slots, until, f);
        }
        let (mut reader, generation) = {
            let mut pool = locked(&self.pool);
            loop {
                if let Some(r) = pool.idle.pop() {
                    pool.out = pool.out.saturating_add(1);
                    break (r, pool.generation);
                }
                let open = locked(&self.open).clone()?;
                if pool.out < self.most {
                    pool.out = pool.out.saturating_add(1);
                    let generation = pool.generation;
                    drop(pool);
                    match open() {
                        Ok(r) => break (r, generation),
                        Err(e) => {
                            self.give_back(None, generation);
                            return Some(Err(e));
                        }
                    }
                }
                let left = until.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Some(Err(Refused::Timeout.into()));
                }
                pool = self
                    .returned
                    .wait_timeout(pool, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        };
        let answer = f(&mut reader);
        self.give_back(Some(reader), generation);
        Some(answer)
    }

    /// `with` on a slot's reader (`ReadCheckout::Slots`): the slot this thread takes, its reader
    /// opened in it the first time; None when there are no readers now.
    fn with_slot<T>(
        &self,
        slots: &checkout::Slots<R>,
        until: Instant,
        f: impl FnOnce(&mut R) -> anyhow::Result<T>,
    ) -> Option<anyhow::Result<T>> {
        let mut taken = match slots.take(until) {
            Ok(Some(taken)) => taken,
            Ok(None) => return None,
            Err(refused) => return Some(Err(refused.into())),
        };
        let slot = taken.reader()?;
        if slot.is_none() {
            let open = locked(&self.open).clone()?;
            match open() {
                Ok(r) => *slot = Some(r),
                Err(e) => return Some(Err(e)),
            }
        }
        slot.as_mut().map(f)
    }

    fn give_back(&self, reader: Option<R>, generation: u64) {
        let mut pool = locked(&self.pool);
        pool.out = pool.out.saturating_sub(1);
        if let Some(r) = reader.filter(|_| pool.generation == generation) {
            pool.idle.push(r);
        }
        self.returned.notify_all();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RestartOutcome {
    NotRun,
    Done,
    Refused,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InboxState {
    Open,
    Disconnected,
    /// Writer is stopping or unwinding and settling drained batches before exposing `Stopped`.
    Stopping,
    Stopped,
}

/// Measured apply timing of a multi-batch cohort (`batches >= 2`, so `batches - 1 >= 1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CohortSample {
    dur: Duration,
    batches: usize,
}

/// Running timing accumulator across waves of an active `WavePlan::Overlap` cohort.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum CohortInFlight {
    #[default]
    Idle,
    Active {
        dur: Duration,
        batches: usize,
    },
}

/// Exact `floor((a * b) / d)` for `a: u128` and `b, d: usize`, saturating at `u128::MAX` only when
/// the mathematical result exceeds `u128::MAX` (`a % d < d <= u64::MAX` and `b <= u64::MAX`
/// guarantee `(a % d) * b < u128::MAX`).
fn mul_div_u128(a: u128, b: usize, d: usize) -> u128 {
    let d_u128 = u128::try_from(d).unwrap_or(u128::MAX);
    let b_u128 = u128::try_from(b).unwrap_or(u128::MAX);
    let Some(q) = a.checked_div(d_u128) else {
        return 0;
    };
    let r = a.checked_rem(d_u128).unwrap_or(0);
    let rem_term = r.saturating_mul(b_u128).checked_div(d_u128).unwrap_or(0);
    q.saturating_mul(b_u128).saturating_add(rem_term)
}

fn duration_from_nanos_saturating(nanos: u128) -> Duration {
    const NANOS_PER_SEC: u128 = 1_000_000_000;
    let secs = nanos.checked_div(NANOS_PER_SEC).unwrap_or(0);
    let subsec_nanos = nanos.checked_rem(NANOS_PER_SEC).unwrap_or(0);
    match u64::try_from(secs) {
        Ok(secs) => Duration::new(secs, u32::try_from(subsec_nanos).unwrap_or(0)),
        Err(_) => Duration::MAX,
    }
}

/// Writer-owned apply-time model separating single-batch turns from full multi-batch cohorts
/// (summed across all waves of a `WavePlan::Overlap` split), with a zero-constant 2-point affine
/// backlog predictor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ApplyTiming {
    single_dur: Duration,
    cohort: Option<CohortSample>,
    in_flight: CohortInFlight,
}

impl ApplyTiming {
    fn record_turn(&mut self, batches_committed: usize, dur: Duration, continues_cohort: bool) {
        if matches!(self.in_flight, CohortInFlight::Active { .. }) || continues_cohort {
            if batches_committed > 0 {
                self.in_flight = match self.in_flight {
                    CohortInFlight::Idle => CohortInFlight::Active {
                        dur,
                        batches: batches_committed,
                    },
                    CohortInFlight::Active {
                        dur: acc_dur,
                        batches: acc_batches,
                    } => CohortInFlight::Active {
                        dur: acc_dur.saturating_add(dur),
                        batches: acc_batches.saturating_add(batches_committed),
                    },
                };
            }
            if !continues_cohort {
                self.finish_in_flight();
            }
        } else if batches_committed >= 2 {
            self.cohort = Some(CohortSample {
                dur,
                batches: batches_committed,
            });
        } else if batches_committed == 1 {
            self.single_dur = dur;
        }
    }

    fn finish_in_flight(&mut self) {
        let active = std::mem::take(&mut self.in_flight);
        if let CohortInFlight::Active { dur, batches } = active {
            if batches >= 2 {
                self.cohort = Some(CohortSample { dur, batches });
            } else if batches == 1 {
                self.single_dur = dur;
            }
        }
    }

    fn predict_cohort_apply(&self, queued_batches: usize) -> Duration {
        if queued_batches == 0 {
            return Duration::ZERO;
        }
        let Some(cohort) = self.cohort else {
            return self.single_dur;
        };
        if !self.single_dur.is_zero() {
            let d1 = self.single_dur.as_nanos();
            let dm = cohort.dur.as_nanos();
            if dm <= d1 {
                return cohort.dur;
            }
            let delta = dm.saturating_sub(d1);
            let nm_minus_1 = cohort.batches.saturating_sub(1);
            let q_minus_1 = queued_batches.saturating_sub(1);
            let est_ns = d1.saturating_add(mul_div_u128(delta, q_minus_1, nm_minus_1));
            duration_from_nanos_saturating(est_ns)
        } else {
            let est_ns = mul_div_u128(cohort.dur.as_nanos(), queued_batches, cohort.batches);
            duration_from_nanos_saturating(est_ns)
        }
    }

    /// Monotone lower-bound apply predictor for `batches`: interpolates within `[1, cohort.batches]`
    /// and clamps `batches > cohort.batches` to `cohort.dur` so a small-cohort sample never
    /// extrapolates OS jitter into a false early flush (zero picked constants).
    fn predict_clamped_apply(&self, batches: usize) -> Duration {
        if batches == 0 {
            return Duration::ZERO;
        }
        let Some(cohort) = self.cohort else {
            return self.single_dur;
        };
        self.predict_cohort_apply(batches.min(cohort.batches))
    }

    fn regime_apply_dur(&self) -> Duration {
        self.cohort.map_or(self.single_dur, |c| c.dur)
    }
}

/// Adaptive wave-split overlap state owned exclusively by the single writer thread.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum WavePlan {
    /// Inspect live `(apply_dur, flush_dur)` and backlog when starting a fresh commit turn.
    #[default]
    Idle,
    /// Completing the remaining waves of a frozen backlog cohort so each wave's `apply` overlaps
    /// with the prior wave's in-flight flush without ever moving Decision 14's `cohort_end` to
    /// include post-split arrivals.
    Overlap {
        remaining_waves: usize,
        remaining_batches: usize,
    },
}

/// Target number of waves for a queued backlog, derived solely from the closed-form apply/flush
/// queueing law over live measured `(apply_dur, flush_dur)` and idle physical sync slots (zero
/// picked constants, zero EWMA alpha):
/// - `1` when no physical sync slot is idle
///   (`available_flush_slots = min(total_flushers, flush_concurrency).saturating_sub(active_flushers) == 0`),
///   `total_flushers == 0`, `flush_concurrency == 0`, or either duration is unmeasured (`0`).
/// - When `apply_dur > flush_dur` (`A > F`, CPU-apply-bound) and `available_flush_slots >= 1`:
///   returns `2` (2-wave double-buffered ping-pong: `N / max(A, 2F) > N / (A + F) <=> A > F`, and
///   under Decision 14's cohort fence `N / max(A, A/2 + 3F/2) > N / (A + F) <=> A > F`). Once the
///   single slot is busy (`active_flushers >= sync_slots`), subsequent turns see
///   `available_flush_slots == 0` -> `1` and drain returning cohorts intact without over-splitting.
/// - When `apply_dur <= flush_dur` (`A <= F`, fsync-bound):
///   - `1` when `available_flush_slots <= 1` (never split an fsync-bound backlog into two serial
///     fsyncs on a single slot; Decision 14).
///   - `floor(flush_dur / apply_dur) + 1`, clamped to `available_flush_slots`, when
///     `available_flush_slots >= 2` (overlap across independent physical sync targets).
fn adaptive_wave_count(
    apply_dur: Duration,
    flush_dur: Duration,
    total_flushers: usize,
    active_flushers: usize,
    flush_concurrency: usize,
) -> usize {
    if total_flushers == 0 || flush_concurrency == 0 || apply_dur.is_zero() || flush_dur.is_zero() {
        return 1;
    }
    let sync_slots = total_flushers.min(flush_concurrency);
    let available_flush_slots = sync_slots.saturating_sub(active_flushers);
    if available_flush_slots == 0 {
        return 1;
    }
    if apply_dur > flush_dur {
        return 2;
    }
    if available_flush_slots <= 1 {
        return 1;
    }
    let Some(ratio) = flush_dur.as_nanos().checked_div(apply_dur.as_nanos()) else {
        return 1;
    };
    usize::try_from(ratio)
        .unwrap_or(usize::MAX)
        .saturating_add(1)
        .clamp(1, available_flush_slots)
}

/// Whole `Msg::Rows` messages to drain into the next wave (`ceil(queued_msgs / waves)`, clamped to
/// `>= 1` and `<= queued_msgs`), paired with the remaining wave count after this wave.
fn wave_slice(queued_msgs: usize, waves: usize) -> (usize, usize) {
    if queued_msgs <= 1 || waves <= 1 {
        return (queued_msgs, 0);
    }
    let effective = waves.min(queued_msgs);
    let Some(quot) = queued_msgs.checked_div(effective) else {
        return (queued_msgs, 0);
    };
    let rem = queued_msgs.checked_rem(effective).unwrap_or(0);
    let take = quot.saturating_add(usize::from(rem > 0)).max(1);
    let remaining = effective.saturating_sub(1);
    (take, remaining)
}

fn front_rows_len<E: Engine>(msgs: &VecDeque<Msg<E>>) -> Option<usize> {
    match msgs.front() {
        Some(Msg::Rows { rows, .. }) => Some(rows.len()),
        _ => None,
    }
}

/// Returns whether a batch of `next_rows` fits into a commit currently holding `pending_len` rows
/// under `commit_rows`: an empty commit always admits one whole batch (never splitting a single
/// `put`), while a non-empty commit never combines another batch past `commit_rows`.
fn next_batch_fits(pending_len: usize, next_rows: usize, commit_rows: usize) -> bool {
    if pending_len == 0 {
        true
    } else {
        pending_len
            .checked_add(next_rows)
            .is_some_and(|total| total <= commit_rows)
    }
}

struct WriterInbox<E: Engine> {
    msgs: VecDeque<Msg<E>>,
    /// Number of `Msg::Run` entries currently in `msgs`. Because `Msg` has only `Rows` and `Run`,
    /// `queued_runs == 0` guarantees every item in `msgs` is `Msg::Rows` in `O(1)`.
    queued_runs: usize,
    state: InboxState,
    writer_thread: Option<std::thread::ThreadId>,
    active_flushers: usize,
    total_flushers: usize,
    flush_concurrency: usize,
    last_flush_dur: Duration,
    disk_failed: bool,
    reader_wait_all: usize,
    reader_wait_keys: HashMap<String, usize>,
    /// Incremented whenever keys are added to or removed from `reader_wait_keys`.
    reader_wait_keys_gen: u64,
    inbox_queue_bytes: u64,
    pending_queue_bytes: u64,
    budget_pressure_gen: u64,
    #[cfg(test)]
    reader_key_checks: std::sync::atomic::AtomicUsize,
}

impl<E: Engine> Default for WriterInbox<E> {
    fn default() -> Self {
        Self {
            msgs: VecDeque::new(),
            queued_runs: 0,
            state: InboxState::Open,
            writer_thread: None,
            active_flushers: 0,
            total_flushers: 0,
            flush_concurrency: 0,
            last_flush_dur: Duration::ZERO,
            disk_failed: false,
            reader_wait_all: 0,
            reader_wait_keys: HashMap::new(),
            reader_wait_keys_gen: 0,
            inbox_queue_bytes: 0,
            pending_queue_bytes: 0,
            budget_pressure_gen: 0,
            #[cfg(test)]
            reader_key_checks: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl<E: Engine> WriterInbox<E> {
    fn keys_match_reader(&self, keys: &[String]) -> bool {
        if self.reader_wait_keys.is_empty() {
            return false;
        }
        keys.iter().any(|k| {
            #[cfg(test)]
            self.reader_key_checks.fetch_add(1, Ordering::Relaxed);
            self.reader_wait_keys.contains_key(k)
        })
    }

    fn any_batch_matches_reader_key(&self, batches: &VecDeque<Batch>) -> bool {
        if self.reader_wait_keys.is_empty() {
            return false;
        }
        batches.iter().any(|b| self.keys_match_reader(&b.keys))
    }

    fn front_matches_reader_key(&self) -> bool {
        if self.reader_wait_keys.is_empty() {
            return false;
        }
        matches!(
            self.msgs.front(),
            Some(Msg::Rows { keys, .. }) if self.keys_match_reader(keys)
        )
    }

    /// Coalesce `pending` rows only while all 7 conditions hold:
    /// 1. `!pending.is_empty() && pending.len() < commit_rows`
    /// 2. `msgs.is_empty() && state == InboxState::Open` (no `Msg::Run` waiting, not stopping)
    /// 3. `total_flushers > 0 && active_flushers >= total_flushers`
    /// 4. `last_flush_dur.is_zero() || apply_dur <= last_flush_dur` (fsync-bound or unmeasured;
    ///    when the current regime's cohort apply time exceeds `last_flush_dur`, applying
    ///    immediately overlaps CPU work with the in-flight flush, and switches back to coalescing
    ///    as soon as a multi-batch cohort commits in `<= last_flush_dur`)
    /// 5. `!reader_waiting` (`reader_wait_all == 0` and no key in `batches` is in `reader_wait_keys`)
    /// 6. `!budget_pressure || pending_queue_bytes == 0`
    /// 7. `!disk_failed && !restart_requested`
    fn should_coalesce(
        &self,
        pending_len: usize,
        commit_rows: usize,
        reader_waiting: bool,
        budget_pressure: bool,
        restart_requested: bool,
        apply_dur: Duration,
    ) -> bool {
        if pending_len == 0 || pending_len >= commit_rows {
            return false;
        }
        if !self.msgs.is_empty() || self.state != InboxState::Open {
            return false;
        }
        if self.total_flushers == 0 || self.active_flushers < self.total_flushers {
            return false;
        }
        if !self.last_flush_dur.is_zero() && apply_dur > self.last_flush_dur {
            return false;
        }
        if reader_waiting {
            return false;
        }
        if self.pending_queue_bytes > 0 && budget_pressure {
            return false;
        }
        if self.disk_failed || restart_requested {
            return false;
        }
        true
    }
}

fn sum_inbox_bytes<E: Engine>(msgs: &VecDeque<Msg<E>>) -> u64 {
    msgs.iter()
        .filter_map(|msg| match msg {
            Msg::Rows {
                queued: Some(charge),
                ..
            } => Some(charge.bytes()),
            _ => None,
        })
        .try_fold(0u64, u64::checked_add)
        .unwrap_or(u64::MAX)
}

/// Event-driven inbox for the store's writer thread. `inbox` is strictly a leaf lock: never
/// acquired while holding any `Sends` or `Budget` lock, and never held while dropping a `Charge`
/// or calling into `Sends` or `Budget`.
struct WriterWake<E: Engine> {
    inbox: Mutex<WriterInbox<E>>,
    cv: Condvar,
    #[cfg(test)]
    coalescing: Condvar,
}

enum WriterTurn<E: Engine> {
    Commit {
        budget_gen: u64,
        record_timing: bool,
        wave_remaining: Option<u64>,
        next_plan: WavePlan,
    },
    Run {
        job: Job<E>,
        commit_budget_gen: Option<u64>,
        commit_record_timing: bool,
    },
    Idle {
        quiet: bool,
    },
    Disconnected,
}

struct WriterState {
    commits: u64,
    committed_budget_gen: u64,
    idle: Duration,
    apply_timing: ApplyTiming,
    wave_plan: WavePlan,
}

impl<E: Engine> Default for WriterWake<E> {
    fn default() -> Self {
        Self {
            inbox: Mutex::new(WriterInbox::default()),
            cv: Condvar::new(),
            #[cfg(test)]
            coalescing: Condvar::new(),
        }
    }
}

impl<E: Engine> WriterWake<E> {
    fn set_flush_concurrency(&self, flush_concurrency: usize) {
        locked(&self.inbox).flush_concurrency = flush_concurrency;
    }

    fn set_writer_thread(&self, thread_id: std::thread::ThreadId) {
        locked(&self.inbox).writer_thread = Some(thread_id);
    }

    fn push(&self, mut msg: Msg<E>) -> Result<(), (Box<Msg<E>>, Refused)> {
        let mut inbox = locked(&self.inbox);
        while inbox.state == InboxState::Stopping
            && inbox.writer_thread != Some(std::thread::current().id())
        {
            inbox = self.cv.wait(inbox).unwrap_or_else(PoisonError::into_inner);
        }
        if inbox.state != InboxState::Open {
            drop(inbox);
            return Err((Box::new(msg), Refused::Stopped));
        }
        match &mut msg {
            Msg::Rows {
                queued, coalesced, ..
            } => {
                if let Some(charge) = queued {
                    let Some(next) = inbox.inbox_queue_bytes.checked_add(charge.bytes()) else {
                        drop(inbox);
                        return Err((Box::new(msg), Refused::Full));
                    };
                    inbox.inbox_queue_bytes = next;
                }
                *coalesced =
                    inbox.total_flushers > 0 && inbox.active_flushers >= inbox.total_flushers;
            }
            Msg::Run(_) => {
                inbox.queued_runs = inbox.queued_runs.saturating_add(1);
            }
        }
        inbox.msgs.push_back(msg);
        self.cv.notify_one();
        Ok(())
    }

    fn disconnect(&self) {
        let mut inbox = locked(&self.inbox);
        if inbox.state == InboxState::Open {
            inbox.state = InboxState::Disconnected;
            self.cv.notify_all();
        }
    }

    fn begin_stop_and_drain(&self) -> VecDeque<Msg<E>> {
        let mut inbox = locked(&self.inbox);
        inbox.state = InboxState::Stopping;
        inbox.queued_runs = 0;
        inbox.inbox_queue_bytes = 0;
        inbox.pending_queue_bytes = 0;
        std::mem::take(&mut inbox.msgs)
    }

    fn finish_stop(&self) {
        let mut inbox = locked(&self.inbox);
        inbox.state = InboxState::Stopped;
        self.cv.notify_all();
    }

    fn notify_disk_failed(&self) {
        let mut inbox = locked(&self.inbox);
        inbox.disk_failed = true;
        self.cv.notify_all();
    }

    fn notify_restart(&self) {
        let _inbox = locked(&self.inbox);
        self.cv.notify_one();
    }

    fn notify_budget_pressure(&self) {
        let mut inbox = locked(&self.inbox);
        if inbox.inbox_queue_bytes > 0 || inbox.pending_queue_bytes > 0 {
            inbox.budget_pressure_gen = inbox.budget_pressure_gen.wrapping_add(1);
            self.cv.notify_one();
        }
    }

    fn wait_all(self: &Arc<Self>) -> ReaderAllGuard<E> {
        let counted = {
            let mut inbox = locked(&self.inbox);
            let counted = if let Some(next) = inbox.reader_wait_all.checked_add(1) {
                inbox.reader_wait_all = next;
                true
            } else {
                false
            };
            self.cv.notify_one();
            counted
        };
        ReaderAllGuard {
            wake: Arc::clone(self),
            counted,
        }
    }

    fn wait_key(self: &Arc<Self>, key: &str) -> ReaderKeyGuard<E> {
        let owned = key.to_owned();
        let counted = {
            let mut inbox = locked(&self.inbox);
            let mut added_key = false;
            let entry = inbox
                .reader_wait_keys
                .entry(owned.clone())
                .or_insert_with(|| {
                    added_key = true;
                    0
                });
            let counted = if let Some(next) = entry.checked_add(1) {
                *entry = next;
                true
            } else {
                false
            };
            if added_key {
                inbox.reader_wait_keys_gen = inbox.reader_wait_keys_gen.wrapping_add(1);
            }
            self.cv.notify_one();
            counted
        };
        ReaderKeyGuard {
            wake: Arc::clone(self),
            key: owned,
            counted,
        }
    }

    #[cfg(test)]
    fn wait_coalescing(&self, min_pending_bytes: u64, deadline: Instant) {
        let mut inbox = locked(&self.inbox);
        while inbox.pending_queue_bytes < min_pending_bytes {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "timed out waiting for writer to coalesce at least {min_pending_bytes} bytes (at {})",
                inbox.pending_queue_bytes
            );
            inbox = self
                .coalescing
                .wait_timeout(inbox, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    fn next_turn(
        &self,
        turn: &mut ActiveTurn<E>,
        env: &WriterEnv<E>,
        state: &WriterState,
    ) -> WriterTurn<E> {
        let pending = &mut turn.pending;
        let batches = &mut turn.batches;
        let commit_rows = env.config.commit_rows;
        // Declared before `inbox` so any released `VecDeque` backing buffer drops outside the lock.
        let mut freed_msgs: VecDeque<Msg<E>> = VecDeque::new();
        let mut inbox = locked(&self.inbox);
        let mut idle_began: Option<Instant> = None;
        let mut plan = state.wave_plan;
        let mut pending_matches_reader_key = false;
        let mut seen_reader_keys_gen = inbox.reader_wait_keys_gen;
        if !batches.is_empty() {
            pending_matches_reader_key = inbox.any_batch_matches_reader_key(batches);
        }
        let release_empty_msgs = |inbox: &mut WriterInbox<E>, freed: &mut VecDeque<Msg<E>>| {
            if inbox.msgs.is_empty() && inbox.msgs.capacity() > 0 && freed.capacity() == 0 {
                *freed = std::mem::take(&mut inbox.msgs);
            }
        };
        loop {
            if batches.is_empty() || inbox.reader_wait_keys.is_empty() {
                pending_matches_reader_key = false;
                seen_reader_keys_gen = inbox.reader_wait_keys_gen;
            } else if seen_reader_keys_gen != inbox.reader_wait_keys_gen {
                pending_matches_reader_key = inbox.any_batch_matches_reader_key(batches);
                seen_reader_keys_gen = inbox.reader_wait_keys_gen;
            }

            let restart_requested = env.readers.restart.is_requested();
            let budget_pressure = inbox.budget_pressure_gen != state.committed_budget_gen
                || env.budget.pressure_waiters() > 0;
            let reader_waiting = inbox.reader_wait_all > 0 || pending_matches_reader_key;

            let must_yield_pending = !pending.is_empty()
                && (restart_requested
                    || (inbox.pending_queue_bytes > 0 && budget_pressure)
                    || (pending_matches_reader_key && !inbox.front_matches_reader_key()));
            if must_yield_pending {
                let record_timing = !(pending.len() == 1 && reader_waiting);
                inbox.pending_queue_bytes = 0;
                release_empty_msgs(&mut inbox, &mut freed_msgs);
                return WriterTurn::Commit {
                    budget_gen: inbox.budget_pressure_gen,
                    record_timing,
                    wave_remaining: None,
                    next_plan: WavePlan::Idle,
                };
            }

            if pending.is_empty() && !matches!(inbox.msgs.front(), Some(Msg::Rows { .. })) {
                plan = WavePlan::Idle;
            }

            let front_fits = front_rows_len(&inbox.msgs)
                .is_some_and(|next_rows| next_batch_fits(pending.len(), next_rows, commit_rows));
            if front_fits {
                let (msg_cap, planned_remaining, cohort_total) = if pending.is_empty() {
                    let front_coalesced = matches!(
                        inbox.msgs.front(),
                        Some(Msg::Rows {
                            coalesced: true,
                            ..
                        })
                    );
                    // O(1) barrier check: `queued_runs == 0` guarantees every entry in `inbox.msgs`
                    // is `Msg::Rows`, so `inbox.msgs.len()` is the exact leading row-message run.
                    let no_split_barrier = commit_rows == 0
                        || front_coalesced
                        || inbox.queued_runs > 0
                        || restart_requested
                        || inbox.disk_failed
                        || inbox.reader_wait_all > 0;
                    match plan {
                        WavePlan::Overlap {
                            remaining_waves,
                            remaining_batches,
                        } if !no_split_barrier => {
                            let cohort_left = remaining_batches.min(inbox.msgs.len());
                            if cohort_left == 0 {
                                plan = WavePlan::Idle;
                                (None, 0, 0)
                            } else {
                                let (take, next_rem) = wave_slice(cohort_left, remaining_waves);
                                (Some(take), next_rem, cohort_left)
                            }
                        }
                        WavePlan::Overlap { .. } => {
                            plan = WavePlan::Idle;
                            (None, 0, 0)
                        }
                        WavePlan::Idle if !no_split_barrier => {
                            let queued = inbox.msgs.len();
                            if queued >= 2 {
                                let predicted_apply =
                                    state.apply_timing.predict_cohort_apply(queued);
                                let waves = adaptive_wave_count(
                                    predicted_apply,
                                    inbox.last_flush_dur,
                                    inbox.total_flushers,
                                    inbox.active_flushers,
                                    inbox.flush_concurrency,
                                );
                                if waves > 1 {
                                    let (take, next_rem) = wave_slice(queued, waves);
                                    (Some(take), next_rem, queued)
                                } else {
                                    (None, 0, 0)
                                }
                            } else {
                                (None, 0, 0)
                            }
                        }
                        WavePlan::Idle => (None, 0, 0),
                    }
                } else {
                    (None, 0, 0)
                };

                let mut popped_this_drain = 0usize;
                let mut yielded_early = false;
                while msg_cap.is_none_or(|cap| popped_this_drain < cap)
                    && front_rows_len(&inbox.msgs).is_some_and(|next_rows| {
                        next_batch_fits(pending.len(), next_rows, commit_rows)
                    })
                {
                    if let Some(Msg::Rows {
                        rows,
                        keys,
                        fate,
                        queued,
                        ..
                    }) = inbox.msgs.pop_front()
                    {
                        let bytes = queued.as_ref().map_or(0, Charge::bytes);
                        inbox.inbox_queue_bytes = inbox
                            .inbox_queue_bytes
                            .checked_sub(bytes)
                            .unwrap_or_else(|| sum_inbox_bytes(&inbox.msgs));
                        if !pending_matches_reader_key && inbox.keys_match_reader(&keys) {
                            pending_matches_reader_key = true;
                        }
                        let row_count = rows.len();
                        if pending.is_empty() && pending.capacity() == 0 {
                            *pending = VecDeque::from(rows);
                        } else {
                            pending.extend(rows);
                        }
                        batches.push_back(Batch {
                            rows: row_count,
                            keys,
                            fate,
                            queued,
                        });
                        popped_this_drain = popped_this_drain.saturating_add(1);
                        if let Some(next) = inbox.pending_queue_bytes.checked_add(bytes) {
                            inbox.pending_queue_bytes = next;
                        } else {
                            let reader_waiting =
                                inbox.reader_wait_all > 0 || pending_matches_reader_key;
                            let record_timing = !(pending.len() == 1 && reader_waiting);
                            inbox.pending_queue_bytes = 0;
                            release_empty_msgs(&mut inbox, &mut freed_msgs);
                            return WriterTurn::Commit {
                                budget_gen: inbox.budget_pressure_gen,
                                record_timing,
                                wave_remaining: None,
                                next_plan: WavePlan::Idle,
                            };
                        }
                        let key_reader_hit =
                            pending_matches_reader_key && !inbox.front_matches_reader_key();
                        let pressure_hit = inbox.pending_queue_bytes > 0 && budget_pressure;
                        if key_reader_hit || pressure_hit || restart_requested {
                            yielded_early = true;
                            break;
                        }
                    }
                }

                let reader_waiting = inbox.reader_wait_all > 0 || pending_matches_reader_key;

                if yielded_early {
                    let record_timing = !(pending.len() == 1 && reader_waiting);
                    inbox.pending_queue_bytes = 0;
                    release_empty_msgs(&mut inbox, &mut freed_msgs);
                    return WriterTurn::Commit {
                        budget_gen: inbox.budget_pressure_gen,
                        record_timing,
                        wave_remaining: None,
                        next_plan: WavePlan::Idle,
                    };
                }

                if (msg_cap.is_some() || matches!(plan, WavePlan::Overlap { .. }))
                    && !pending.is_empty()
                {
                    let remaining_in_cohort = cohort_total.saturating_sub(popped_this_drain);
                    let has_more_rows = matches!(inbox.msgs.front(), Some(Msg::Rows { .. }));
                    let next_plan =
                        if planned_remaining > 0 && remaining_in_cohort > 0 && has_more_rows {
                            WavePlan::Overlap {
                                remaining_waves: planned_remaining,
                                remaining_batches: remaining_in_cohort,
                            }
                        } else {
                            WavePlan::Idle
                        };
                    let wave_remaining = matches!(next_plan, WavePlan::Overlap { .. })
                        .then(|| u64::try_from(remaining_in_cohort).unwrap_or(u64::MAX));
                    let record_timing = !(pending.len() == 1 && reader_waiting);
                    inbox.pending_queue_bytes = 0;
                    release_empty_msgs(&mut inbox, &mut freed_msgs);
                    return WriterTurn::Commit {
                        budget_gen: inbox.budget_pressure_gen,
                        record_timing,
                        wave_remaining,
                        next_plan,
                    };
                }
            }

            let reader_waiting = inbox.reader_wait_all > 0 || pending_matches_reader_key;
            let front_blocked_by_cap = front_rows_len(&inbox.msgs)
                .is_some_and(|next_rows| !next_batch_fits(pending.len(), next_rows, commit_rows));

            if !pending.is_empty() && (pending.len() >= commit_rows || front_blocked_by_cap) {
                let record_timing = !(pending.len() == 1 && reader_waiting);
                inbox.pending_queue_bytes = 0;
                release_empty_msgs(&mut inbox, &mut freed_msgs);
                return WriterTurn::Commit {
                    budget_gen: inbox.budget_pressure_gen,
                    record_timing,
                    wave_remaining: None,
                    next_plan: WavePlan::Idle,
                };
            }

            if matches!(inbox.msgs.front(), Some(Msg::Run(_)))
                && let Some(Msg::Run(job)) = inbox.msgs.pop_front()
            {
                inbox.queued_runs = inbox.queued_runs.saturating_sub(1);
                let commit_record_timing = !(pending.len() == 1 && reader_waiting);
                let commit_budget_gen = (!pending.is_empty()).then(|| {
                    inbox.pending_queue_bytes = 0;
                    inbox.budget_pressure_gen
                });
                release_empty_msgs(&mut inbox, &mut freed_msgs);
                return WriterTurn::Run {
                    job,
                    commit_budget_gen,
                    commit_record_timing,
                };
            }

            if inbox.state != InboxState::Open {
                inbox.pending_queue_bytes = 0;
                release_empty_msgs(&mut inbox, &mut freed_msgs);
                return WriterTurn::Disconnected;
            }

            if !pending.is_empty() {
                if inbox.should_coalesce(
                    pending.len(),
                    commit_rows,
                    reader_waiting,
                    budget_pressure,
                    restart_requested,
                    state.apply_timing.regime_apply_dur(),
                ) {
                    #[cfg(test)]
                    self.coalescing.notify_all();
                    inbox = self.cv.wait(inbox).unwrap_or_else(PoisonError::into_inner);
                    continue;
                }
                let record_timing = !(pending.len() == 1 && reader_waiting);
                inbox.pending_queue_bytes = 0;
                release_empty_msgs(&mut inbox, &mut freed_msgs);
                return WriterTurn::Commit {
                    budget_gen: inbox.budget_pressure_gen,
                    record_timing,
                    wave_remaining: None,
                    next_plan: WavePlan::Idle,
                };
            }

            release_empty_msgs(&mut inbox, &mut freed_msgs);
            if restart_requested {
                return WriterTurn::Idle { quiet: false };
            }
            let began = *idle_began.get_or_insert_with(Instant::now);
            let left = state.idle.saturating_sub(began.elapsed());
            if left.is_zero() {
                return WriterTurn::Idle { quiet: true };
            }
            inbox = self
                .cv
                .wait_timeout(inbox, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

struct ReaderAllGuard<E: Engine> {
    wake: Arc<WriterWake<E>>,
    counted: bool,
}

impl<E: Engine> Drop for ReaderAllGuard<E> {
    fn drop(&mut self) {
        if !self.counted {
            return;
        }
        let mut inbox = locked(&self.wake.inbox);
        if let Some(next) = inbox.reader_wait_all.checked_sub(1) {
            inbox.reader_wait_all = next;
        }
    }
}

struct ReaderKeyGuard<E: Engine> {
    wake: Arc<WriterWake<E>>,
    key: String,
    counted: bool,
}

impl<E: Engine> Drop for ReaderKeyGuard<E> {
    fn drop(&mut self) {
        if !self.counted {
            return;
        }
        let mut inbox = locked(&self.wake.inbox);
        let mut removed_key = false;
        if let Entry::Occupied(mut entry) =
            inbox.reader_wait_keys.entry(std::mem::take(&mut self.key))
        {
            let count = entry.get_mut();
            if let Some(next) = count.checked_sub(1) {
                *count = next;
                if next == 0 {
                    entry.remove();
                    removed_key = true;
                }
            }
        }
        if removed_key {
            inbox.reader_wait_keys_gen = inbox.reader_wait_keys_gen.wrapping_add(1);
        }
    }
}

/// Tracks a flusher thread's lifetime and active disk-sync state in `WriterWake`, ensuring panic
/// unwinds and normal exits always decrement `active_flushers` and `total_flushers` and wake the
/// writer.
struct FlusherExitGuard<E: Engine> {
    wake: Arc<WriterWake<E>>,
    active: bool,
}

impl<E: Engine> FlusherExitGuard<E> {
    fn register(wake: Arc<WriterWake<E>>) -> anyhow::Result<Self> {
        {
            let mut inbox = locked(&wake.inbox);
            inbox.total_flushers = inbox
                .total_flushers
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("too many flusher threads"))?;
        }
        Ok(Self {
            wake,
            active: false,
        })
    }

    fn begin_flush(&mut self) {
        if !self.active {
            let mut inbox = locked(&self.wake.inbox);
            if let Some(next) = inbox.active_flushers.checked_add(1) {
                inbox.active_flushers = next;
                self.active = true;
            }
        }
    }

    fn end_flush(&mut self, flush_dur: Option<Duration>) {
        if self.active {
            self.active = false;
            let mut inbox = locked(&self.wake.inbox);
            if let Some(dur) = flush_dur {
                inbox.last_flush_dur = dur;
            }
            if let Some(next) = inbox.active_flushers.checked_sub(1) {
                inbox.active_flushers = next;
            }
            self.wake.cv.notify_one();
        }
    }
}

impl<E: Engine> Drop for FlusherExitGuard<E> {
    fn drop(&mut self) {
        let mut inbox = locked(&self.wake.inbox);
        if self.active {
            self.active = false;
            if let Some(next) = inbox.active_flushers.checked_sub(1) {
                inbox.active_flushers = next;
            }
        }
        if let Some(next) = inbox.total_flushers.checked_sub(1) {
            inbox.total_flushers = next;
        }
        self.wake.cv.notify_all();
    }
}

/// Disconnects the writer inbox and deregisters the budget pressure hook synchronously once the
/// last [`Store`] handle drops.
struct Disconnect<E: Engine> {
    wake: Arc<WriterWake<E>>,
    pressure: Arc<QueuePressureRegistration>,
}

impl<E: Engine> Drop for Disconnect<E> {
    fn drop(&mut self) {
        self.pressure.unregister();
        self.wake.disconnect();
    }
}

struct WriterEnv<E: Engine> {
    wake: Arc<WriterWake<E>>,
    config: Config,
    meter: Arc<Meter>,
    watchers: Arc<Mutex<Vec<Watcher>>>,
    sends: Arc<Sends>,
    readers: Arc<Readers<E::Reader>>,
    budget: Arc<Budget>,
    pressure: Arc<QueuePressureRegistration>,
}

/// Rows and batches owned by the writer for the active turn, dropped and settled together on
/// unwind or shutdown so no live payload outlives its charge and no accepted batch is stranded.
struct ActiveTurn<E: Engine> {
    pending: VecDeque<E::Row>,
    batches: VecDeque<Batch>,
    ends: Vec<usize>,
}

impl<E: Engine> Default for ActiveTurn<E> {
    fn default() -> Self {
        Self {
            pending: VecDeque::new(),
            batches: VecDeque::new(),
            ends: Vec::new(),
        }
    }
}

impl<E: Engine> ActiveTurn<E> {
    fn abandon(
        &mut self,
        refusal: Refused,
        sends: &Sends,
        telling: &mut Vec<(Arc<Fate>, Notice)>,
        abandoned: &mut u64,
    ) {
        // Release all remaining in-turn row payloads and backing buffers before returning charges.
        self.pending = VecDeque::new();
        self.ends = Vec::new();
        let drained = std::mem::take(&mut self.batches);
        for Batch {
            keys, fate, queued, ..
        } in drained
        {
            drop(queued);
            settle_abandoned_batch(keys, fate, refusal, sends, telling, abandoned);
        }
    }
}

fn settle_abandoned_batch(
    keys: Vec<String>,
    fate: Arc<Fate>,
    refusal: Refused,
    sends: &Sends,
    telling: &mut Vec<(Arc<Fate>, Notice)>,
    abandoned: &mut u64,
) {
    let terminal_state = match refusal {
        Refused::Failed => FAILED,
        Refused::Disk => DISK_FAILED,
        _ => STOPPED,
    };
    if fate
        .state
        .compare_exchange(
            UNSETTLED,
            terminal_state,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_ok()
    {
        if locked(&fate.then).is_some() {
            telling.push((fate, Notice::Refused(refusal)));
        }
        sends.settled(&keys);
        *abandoned = abandoned.saturating_add(1);
    }
}

struct WriterGuard<'a, E: Engine> {
    env: &'a WriterEnv<E>,
    turn: ActiveTurn<E>,
    active_job: Option<Job<E>>,
    stopped: bool,
}

impl<'a, E: Engine> WriterGuard<'a, E> {
    fn new(env: &'a WriterEnv<E>) -> Self {
        Self {
            env,
            turn: ActiveTurn::default(),
            active_job: None,
            stopped: false,
        }
    }

    fn stop_now(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        self.env.pressure.unregister();
        let refusal = if self.env.sends.disk_failed.load(Ordering::SeqCst) {
            Refused::Disk
        } else {
            Refused::Stopped
        };
        let mut abandoned = 0u64;
        let mut telling: Vec<(Arc<Fate>, Notice)> = Vec::new();

        // Settle every remaining in-turn batch first, preserving any already-published prefix.
        self.turn
            .abandon(refusal, &self.env.sends, &mut telling, &mut abandoned);

        // Transition inbox to `Stopping`, drain leftover messages, and settle them before exposing
        // `Stopped` or dropping queued `Msg::Run` responders.
        let leftover = self.env.wake.begin_stop_and_drain();
        let mut leftover_runs: Vec<Job<E>> = Vec::new();
        for msg in leftover {
            match msg {
                Msg::Rows {
                    rows,
                    keys,
                    fate,
                    queued,
                    ..
                } => {
                    drop(rows);
                    drop(queued);
                    settle_abandoned_batch(
                        keys,
                        fate,
                        refusal,
                        &self.env.sends,
                        &mut telling,
                        &mut abandoned,
                    );
                }
                Msg::Run(job) => leftover_runs.push(job),
            }
        }
        if !telling.is_empty() {
            self.env.sends.to_tell(telling.into_iter());
        }
        if abandoned > 0 {
            self.env.sends.wake(abandoned, 0);
        }
        self.env.sends.stop();
        self.env.wake.finish_stop();
        drop(self.active_job.take());
        drop(leftover_runs);
    }
}

impl<E: Engine> Drop for WriterGuard<'_, E> {
    fn drop(&mut self) {
        self.stop_now();
    }
}

/// A handle to a store: cheap to clone, usable from any thread. Its writer's queue counts nothing:
/// its batches are bounded by their charge ([`Engine::row_bytes`]), its jobs by their callers, each
/// waiting for its own.
pub struct Store<E: Engine> {
    wake: Arc<WriterWake<E>>,
    _disconnect: Arc<Disconnect<E>>,
    meter: Arc<Meter>,
    watchers: Arc<Mutex<Vec<Watcher>>>,
    sends: Arc<Sends>,
    readers: Arc<Readers<E::Reader>>,
}

impl<E: Engine> Clone for Store<E> {
    fn clone(&self) -> Self {
        Self {
            wake: self.wake.clone(),
            _disconnect: self._disconnect.clone(),
            meter: self.meter.clone(),
            watchers: self.watchers.clone(),
            sends: self.sends.clone(),
            readers: self.readers.clone(),
        }
    }
}

impl<E: Engine> Store<E> {
    /// The store, its writer thread started on `engine`.
    pub fn start(engine: E, config: Config) -> anyhow::Result<Self> {
        Self::start_with(engine, config, None)
    }

    /// [`Store::start`], its engine's flusher replaced by `flush` when given (tests).
    pub fn start_with(engine: E, config: Config, flush: Option<Flush>) -> anyhow::Result<Self> {
        Self::start_with_checkout(engine, config, flush, ReadCheckout::process_default())
    }

    fn start_with_checkout(
        engine: E,
        config: Config,
        flush: Option<Flush>,
        checkout: ReadCheckout,
    ) -> anyhow::Result<Self> {
        let wake: Arc<WriterWake<E>> = Arc::default();
        let budget = crate::memory::process();
        let weak_wake: Weak<WriterWake<E>> = Arc::downgrade(&wake);
        let pressure = Arc::new(budget.on_queue_pressure(move || {
            if let Some(wake) = weak_wake.upgrade() {
                wake.notify_budget_pressure();
            }
        }));
        let meter: Arc<Meter> = Arc::default();
        let watchers: Arc<Mutex<Vec<Watcher>>> = Arc::default();
        let sends: Arc<Sends> = Arc::default();
        let readers: Arc<Readers<E::Reader>> = Arc::new(Readers::with_checkout(
            config.readers,
            meter.clone(),
            checkout,
        ));
        readers.start_for_engine(&engine, &config, &sends, &wake)?;
        let (flushing, flush_concurrency) = match flush {
            Some(flush) => (Some(Flusher::Plain(flush)), 1usize),
            None => {
                let flusher = engine
                    .settled_flusher()
                    .map(Flusher::Settled)
                    .or_else(|| engine.flusher().map(Flusher::Plain));
                let concurrency = if flusher.is_some() {
                    engine.flush_concurrency().max(1)
                } else {
                    0
                };
                (flusher, concurrency)
            }
        };
        wake.set_flush_concurrency(flush_concurrency);
        match flushing {
            Some(flush) => {
                let flush = Arc::new(flush);
                for _ in 0..config.flushers.max(1) {
                    let (s, m, f, wk) = (sends.clone(), meter.clone(), flush.clone(), wake.clone());
                    let exit_guard = FlusherExitGuard::register(wk.clone())?;
                    std::thread::Builder::new()
                        .name("amphora-flush".into())
                        .spawn(move || flusher(&s, &f, &m, &wk, exit_guard))?;
                }
            }
            None => sends.durable_as_committed.store(true, Ordering::Relaxed),
        }
        let told = sends.clone();
        std::thread::Builder::new()
            .name("amphora-notify".into())
            .spawn(move || notifier(&told))?;
        let env = WriterEnv {
            wake: wake.clone(),
            config,
            meter: meter.clone(),
            watchers: watchers.clone(),
            sends: sends.clone(),
            readers: readers.clone(),
            budget,
            pressure: pressure.clone(),
        };
        if let Err(e) = std::thread::Builder::new()
            .name("amphora-writer".into())
            .spawn(move || writer(engine, env))
        {
            sends.stop();
            return Err(e.into());
        }
        let disconnect = Arc::new(Disconnect {
            wake: wake.clone(),
            pressure,
        });
        Ok(Self {
            wake,
            _disconnect: disconnect,
            meter,
            watchers,
            sends,
            readers,
        })
    }

    /// What it has done.
    #[must_use]
    pub fn counters(&self) -> Counters {
        self.meter.counters()
    }

    /// Rows to be committed with the next batch. Never waits: with no room for their charge they
    /// are refused, counted.
    pub fn put(&self, rows: Vec<E::Row>) -> Result<Ticket, Refused> {
        self.hand(rows, None, None)
    }

    /// Rows to be committed with the next batch, waiting for room until `until` ([`Store::put`]).
    pub fn put_wait(&self, rows: Vec<E::Row>, until: Instant) -> Result<Ticket, Refused> {
        self.hand(rows, Some(until), None)
    }

    /// [`Store::put_wait`], and `then` is told once the batch is durable, or why it won't be
    /// ([`Store::durable`]'s answer), on the store's notifier thread. Refused here, `then` is
    /// dropped untold: the refusal is the answer.
    pub fn put_then(
        &self,
        rows: Vec<E::Row>,
        until: Instant,
        then: impl FnOnce(Result<(), Refused>) + Send + 'static,
    ) -> Result<Ticket, Refused> {
        self.hand(rows, Some(until), Some(Box::new(then)))
    }

    fn hand(
        &self,
        rows: Vec<E::Row>,
        until: Option<Instant>,
        then: Option<Then>,
    ) -> Result<Ticket, Refused> {
        if let Some(ended) = self.sends.ended() {
            return Err(ended);
        }
        if rows.is_empty() {
            if let Some(then) = then {
                then(Ok(()));
            }
            return Ok(Ticket(None));
        }
        let queued = self.charge(&rows, until).inspect_err(|_| {
            self.meter.dropped();
        })?;
        let mut keys: Vec<String> = Vec::new();
        for r in &rows {
            let k = E::key(r);
            if !keys.iter().any(|have| have == k) {
                keys.push(k.to_owned());
            }
        }
        // Counted before it is queued: a read that begins once it is queued waits for it.
        self.sends.handing(&keys);
        let fate = Arc::new(Fate {
            state: AtomicU64::new(UNSETTLED),
            then: Mutex::new(then),
        });
        self.wake
            .push(Msg::Rows {
                rows,
                keys,
                fate: fate.clone(),
                queued,
                coalesced: false,
            })
            .map_err(|(back, refused)| {
                // Never committed: drop payload before charge, then settle keys so nothing waits.
                if let Msg::Rows {
                    rows, keys, queued, ..
                } = *back
                {
                    drop(rows);
                    drop(queued);
                    self.sends.settled(&keys);
                    self.sends.wake(1, 0);
                }
                self.sends.ended().unwrap_or(refused)
            })?;
        Ok(Ticket(Some(fate)))
    }

    /// Charges `rows`' bytes ([`Engine::row_bytes`]) to the memory budget's room for queues
    /// (MB.1) until their commit ends ([`Store::charge_queue`]; none: not waiting at all).
    /// Refused [`Refused::Full`] past `until`, [`Refused::TooLarge`] at once past the whole limit,
    /// and why the store ended once it has.
    fn charge(&self, rows: &[E::Row], until: Option<Instant>) -> Result<Option<Charge>, Refused> {
        let bytes = rows.iter().fold(0u64, |n, row| {
            n.saturating_add(u64::try_from(E::row_bytes(row)).unwrap_or(u64::MAX))
        });
        if bytes == 0 {
            return Ok(None);
        }
        self.charge_queue(bytes, until.unwrap_or_else(Instant::now))
            .map(Some)
            .map_err(|refusal| match refusal {
                amphora_api::Refusal::TooLarge { size, limit, .. } => Refused::TooLarge {
                    size: u64::try_from(size).unwrap_or(u64::MAX),
                    limit: u64::try_from(limit).unwrap_or(u64::MAX),
                },
                amphora_api::Refusal::Full { .. } => {
                    self.wake.notify_budget_pressure();
                    Refused::Full
                }
                _ => self.sends.ended().unwrap_or(Refused::Full),
            })
    }

    /// `bytes` charged to the memory budget's room for queues, this writer's queue among them, until
    /// the charge drops: waiting until `until` for room given back anywhere in the budget, or for the
    /// store's end ([`crate::memory::Budget::take_until`]; lane perf-A28), each wait counted
    /// ([`Counters::room_waits`]). Its rows' charge, or a request's admitted to a database on this
    /// store (lane perf-A19).
    pub(crate) fn charge_queue(
        &self,
        bytes: u64,
        until: Instant,
    ) -> Result<Charge, amphora_api::Refusal> {
        crate::memory::process().take_until(
            crate::memory::Use::Queues,
            bytes,
            until,
            &self.sends.ending,
            || {
                self.meter.waited_for_room();
            },
        )
    }

    /// Run `f` on a reader, on this thread, once the writes of `key` (of every key: None) handed
    /// over before are committed; or `on_writer` on the writer when the store has no reader now.
    /// Blocking, until `until` at most.
    pub fn read<T: Send + 'static>(
        &self,
        key: Option<&str>,
        until: Instant,
        f: impl FnOnce(&mut E::Reader) -> anyhow::Result<T>,
        on_writer: impl FnOnce(&mut E) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let asked = Asked::now();
        if !self.sends.wait(key, until, &self.wake) {
            self.meter.timed_out();
            return Err(Refused::Timeout.into());
        }
        match self.readers.with(until, f) {
            Some(answer) => {
                self.meter.waited(asked.elapsed());
                answer
            }
            None => self.run(until, on_writer),
        }
    }

    /// Waits until the writes of `key` (of every key: None) handed over before now are committed,
    /// up to `until`: what [`Store::read`] waits for before it reads.
    pub fn committed(&self, key: Option<&str>, until: Instant) -> Result<(), Refused> {
        if self.sends.wait(key, until, &self.wake) {
            Ok(())
        } else {
            self.meter.timed_out();
            Err(Refused::Timeout)
        }
    }

    /// The readers this store reads on at most ([`Config::readers`]).
    #[must_use]
    pub fn readers(&self) -> usize {
        self.readers.most
    }

    /// Run `f` on a reader, on this thread, on what is committed now, waiting for no write: what a
    /// reader that isn't the writer of what it reads sees in any database. Or `on_writer` on the
    /// writer when the store has no reader now (which runs once what was sent before is committed).
    /// Blocking, until `until` at most.
    pub fn read_committed<T: Send + 'static>(
        &self,
        until: Instant,
        f: impl FnOnce(&mut E::Reader) -> anyhow::Result<T>,
        on_writer: impl FnOnce(&mut E) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        match self.on_reader(until, f) {
            Some(answer) => answer,
            None => self.run(until, on_writer),
        }
    }

    /// Run `f` on a reader, on this thread, on what is committed now, as
    /// [`Store::read_committed`] does: None when the store has no reader now, its caller to run it
    /// on the writer ([`Store::run`]) as it admits it there. Blocking, until `until` at most.
    pub fn on_reader<T>(
        &self,
        until: Instant,
        f: impl FnOnce(&mut E::Reader) -> anyhow::Result<T>,
    ) -> Option<anyhow::Result<T>> {
        let asked = Asked::now();
        let answer = self.readers.with(until, f)?;
        self.meter.waited(asked.elapsed());
        Some(answer)
    }

    /// Run `f` on the engine once what was sent before is committed. Blocking, until `until` at
    /// most.
    pub fn run<T: Send + 'static>(
        &self,
        until: Instant,
        f: impl FnOnce(&mut E) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let (rtx, rrx) = mpsc::channel();
        let asked = Asked::now();
        self.wake
            .push(Msg::Run(Box::new(move |e| {
                let _ = rtx.send(f(e));
            })))
            .map_err(|(_, refused)| refused)?;
        match rrx.recv_timeout(until.saturating_duration_since(Instant::now())) {
            Ok(answer) => {
                self.meter.waited(asked.elapsed());
                answer
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.meter.timed_out();
                Err(Refused::Timeout.into())
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(Refused::Stopped.into()),
        }
    }

    /// Waits until the batch of `ticket` is durable: committed with whatever else the writer took
    /// meanwhile (it asks for no commit of its own), then flushed by a flush that began after its
    /// commit. Refused if its commit failed ([`Refused::Failed`]: nothing of it was written), if a
    /// flush failed first ([`Refused::Disk`]), or if the writer stopped before committing it. A
    /// batch never acknowledged durable may be found after a crash, whole, or not at all.
    /// Blocking, until `until` at most.
    pub fn durable(&self, ticket: &Ticket, until: Instant) -> Result<(), Refused> {
        let Some(fate) = &ticket.0 else {
            return Ok(());
        };
        let answer = self.sends.wait_ticket(fate, until);
        if answer == Err(Refused::Timeout) {
            self.meter.timed_out();
        }
        answer
    }

    /// Waits until everything handed over so far is settled and durable: committed (or failed:
    /// [`Store::durable`] tells a batch which), then flushed. Blocking, until `until` at most.
    pub fn sync(&self, until: Instant) -> Result<(), Refused> {
        let answer = self.sends.wait_durable(until);
        if answer == Err(Refused::Timeout) {
            self.meter.timed_out();
        }
        answer
    }

    /// `w` is told after every commit, until it says it doesn't want to be.
    pub fn on_commit(&self, w: Watcher) {
        locked(&self.watchers).push(w);
    }

    /// As if its disk's flush failed.
    #[cfg(test)]
    pub(crate) fn fail_disk(&self) {
        self.sends.disk_failed();
        self.wake.notify_disk_failed();
    }
}

/// When a read was asked for, to count how long it waited for its answer ([`Counters::waits`]).
/// Every read takes two readings, so they are of the counter the runtime's shards carry their
/// clock by, or of that clock where there is none: `Instant::now` twice was 27 of an embedded
/// point read's 334 ns (Apple M5 Max, 2026-12-15; docs/design/store.md, "Wave 45B"). The counter
/// is read unordered, so up to some hundred cycles off, where waits count in milliseconds.
enum Asked {
    Counter(Carried),
    Clock(u64),
}

impl Asked {
    fn now() -> Self {
        match counter_ticks().zip(counter_scale()) {
            Some((ticks, scale)) => Self::Counter(Carried::new(0, ticks, scale)),
            None => Self::Clock(shard_clock_ns()),
        }
    }

    fn elapsed(&self) -> Duration {
        Duration::from_nanos(match self {
            Self::Counter(asked) => counter_ticks().map_or(0, |ticks| asked.now_ns(ticks)),
            Self::Clock(asked) => shard_clock_ns().saturating_sub(*asked),
        })
    }
}

fn notify(watchers: &Mutex<Vec<Watcher>>) {
    locked(watchers).retain(|w| w());
}

/// A batch taken off the queue and not yet committed: its row count at the front of `pending`, the
/// keys they are of, what becomes of them, and their charge, given back once their rows drop.
struct Batch {
    rows: usize,
    keys: Vec<String>,
    fate: Arc<Fate>,
    queued: Option<Charge>,
}

#[derive(Clone, Copy)]
enum PublishState {
    Committed(u64),
    Failed,
}

fn compact_deque<T>(deque: &mut VecDeque<T>) {
    if deque.is_empty() {
        *deque = VecDeque::new();
    } else if deque.len().saturating_mul(2) <= deque.capacity() {
        deque.shrink_to_fit();
    }
}

struct CommitOutcome {
    committed: bool,
    restart_refused: bool,
}

/// The writer: drains incoming rows, splits queued backlogs into adaptive waves to overlap
/// `apply` with in-flight flushes under the closed-form apply/flush queueing dual, and coalesces
/// arrivals while all flushers are busy syncing in fsync-bound regimes (woken immediately by new
/// rows, a flusher finishing, a waiting reader, budget pressure, disk failure, log restart, or
/// shutdown — zero timers, zero polling). A job commits everything queued before it first; a
/// commit that fails is tried again batch by batch.
fn writer<E: Engine>(mut engine: E, env: WriterEnv<E>) {
    env.wake.set_writer_thread(std::thread::current().id());
    let mut guard = WriterGuard::new(&env);
    let mut state = WriterState {
        commits: 0,
        committed_budget_gen: 0,
        idle: env.config.idle_every,
        apply_timing: ApplyTiming::default(),
        wave_plan: WavePlan::Idle,
    };
    let commit = |engine: &mut E,
                  turn: &mut ActiveTurn<E>,
                  state: &mut WriterState,
                  record_timing: bool,
                  wave_remaining: Option<u64>,
                  service_restart: bool|
     -> CommitOutcome {
        if turn.batches.is_empty() {
            if wave_remaining.is_none() {
                state.apply_timing.finish_in_flight();
            }
            return CommitOutcome {
                committed: false,
                restart_refused: false,
            };
        }
        let apply_began = Instant::now();
        let commits_before = state.commits;
        let mut batches_committed = 0usize;
        let mut restart_elapsed = Duration::ZERO;
        let mut restart_refused = false;
        let mut timing_updated = false;
        // A commit made: counted, its watchers told; its number, for its batches' fates.
        let made = |commits: &mut u64, written: usize, began: Instant| {
            *commits = commits.saturating_add(1).min(DISK_FAILED.saturating_sub(1));
            env.meter.committed(written, began.elapsed());
            notify(&env.watchers);
            *commits
        };
        let publish_prefix = |turn: &mut ActiveTurn<E>,
                              state: &mut WriterState,
                              count: usize,
                              publish_state: PublishState,
                              batches_committed: usize,
                              restart_elapsed: Duration|
         -> bool {
            let take = count.min(turn.batches.len());
            let prefix_rows = turn
                .batches
                .iter()
                .take(take)
                .fold(0usize, |acc, b| acc.saturating_add(b.rows));
            for _ in 0..prefix_rows {
                let _ = turn.pending.pop_front();
            }
            let finished_turn = take >= turn.batches.len();
            if finished_turn {
                turn.pending = VecDeque::new();
            } else {
                compact_deque(&mut turn.pending);
            }
            let mut telling: Vec<(Arc<Fate>, Notice)> = Vec::new();
            let mut settled_count = 0u64;
            for _ in 0..take {
                let Some(Batch {
                    keys, fate, queued, ..
                }) = turn.batches.pop_front()
                else {
                    break;
                };
                // Row ownership and contracted backing storage are already released above before
                // returning the charge, and before settling keys so waking waiters see free room.
                drop(queued);
                let (state_val, notice) = match publish_state {
                    PublishState::Committed(c) => (c, Notice::Committed(c)),
                    PublishState::Failed => (FAILED, Notice::Refused(Refused::Failed)),
                };
                fate.state.store(state_val, Ordering::Release);
                if locked(&fate.then).is_some() {
                    telling.push((fate, notice));
                }
                env.sends.settled(&keys);
                settled_count = settled_count.saturating_add(1);
            }
            if !telling.is_empty() {
                env.sends.to_tell(telling.into_iter());
            }
            if finished_turn {
                turn.batches = VecDeque::new();
                turn.ends = Vec::new();
            } else {
                compact_deque(&mut turn.batches);
                if turn.batches.len().saturating_mul(2) <= turn.ends.capacity() {
                    turn.ends.clear();
                    turn.ends.shrink_to(turn.batches.len());
                }
            }
            let committed_delta = state.commits.saturating_sub(commits_before);
            let timed_delta = match publish_state {
                PublishState::Committed(_) => u64::from(record_timing),
                PublishState::Failed => 0,
            };
            let turn_wave_remaining = if finished_turn && committed_delta > 0 {
                wave_remaining
            } else {
                None
            };
            if finished_turn {
                let committed = committed_delta > 0 && batches_committed > 0;
                let continues_cohort = committed && wave_remaining.is_some();
                if committed && record_timing {
                    let dur = apply_began.elapsed().saturating_sub(restart_elapsed);
                    state
                        .apply_timing
                        .record_turn(batches_committed, dur, continues_cohort);
                } else if !continues_cohort {
                    state.apply_timing.finish_in_flight();
                }
            }
            env.sends.wake_commit(
                settled_count,
                state.commits,
                timed_delta,
                turn_wave_remaining,
                Some(state.apply_timing),
            );
            finished_turn
        };
        let try_mid_turn_restart =
            |engine: &mut E, restart_elapsed: &mut Duration, restart_refused: &mut bool| {
                if !service_restart {
                    return;
                }
                let began = Instant::now();
                match env.readers.restart_if_requested(|| engine.restart_log()) {
                    RestartOutcome::NotRun => {}
                    RestartOutcome::Done => {
                        *restart_elapsed = restart_elapsed.saturating_add(began.elapsed());
                    }
                    RestartOutcome::Refused => {
                        *restart_elapsed = restart_elapsed.saturating_add(began.elapsed());
                        *restart_refused = true;
                    }
                }
            };

        // The batches in as few commits as the engine takes them in (decision 23): `turn.pending`
        // starts at `turn.batches.front()`. After any strict partial acceptance `n < offer`, bound
        // the next offer by `2 * n` (amortized doubling, CLRS §17.4) so total offered boundaries
        // stay strictly `< 3 * N` even when an engine accepts one batch per commit.
        let mut offer_limit: Option<usize> = None;
        while !turn.batches.is_empty() {
            let remaining = turn.batches.len();
            let offer = offer_limit.map_or(remaining, |limit| limit.min(remaining));
            if offer == 0 {
                break;
            }
            turn.ends.clear();
            let mut offer_rows = 0usize;
            for b in turn.batches.iter().take(offer) {
                offer_rows = offer_rows.saturating_add(b.rows);
                turn.ends.push(offer_rows);
            }
            let slice = turn
                .pending
                .make_contiguous()
                .get(..offer_rows)
                .unwrap_or_default();
            let began = Instant::now();
            let failure = match engine.apply_batches(slice, &turn.ends) {
                Ok((n, written)) => {
                    let n = n.min(offer);
                    if n > 0 {
                        let commit = made(&mut state.commits, written, began);
                        batches_committed = batches_committed.saturating_add(n);
                        if n < offer || offer_limit.is_some() {
                            offer_limit = Some(n.saturating_mul(2).max(1));
                        }
                        timing_updated |= publish_prefix(
                            turn,
                            state,
                            n,
                            PublishState::Committed(commit),
                            batches_committed,
                            restart_elapsed,
                        );
                        if !turn.batches.is_empty() {
                            try_mid_turn_restart(
                                engine,
                                &mut restart_elapsed,
                                &mut restart_refused,
                            );
                        }
                        continue;
                    }
                    anyhow::anyhow!("the engine committed none of {offer} batches")
                }
                Err(e) => e,
            };
            tracing::warn!(target: "amphora.store", event = "commit_failed", error = %format!("{failure:#}"), batches = offer, "a commit failed; its batches are tried one by one");
            // The failed offer rolled back cleanly; service any newly requested restart before
            // starting single-batch fallback.
            try_mid_turn_restart(engine, &mut restart_elapsed, &mut restart_refused);
            // Each batch in the failed offer alone: one that can't be committed takes no other
            // with it, and any unoffered suffix returns to `apply_batches`.
            for _ in 0..offer {
                let Some(batch_rows) = turn.batches.front().map(|b| b.rows) else {
                    break;
                };
                let rows = turn
                    .pending
                    .make_contiguous()
                    .get(..batch_rows)
                    .unwrap_or_default();
                let began = Instant::now();
                let publish_state = match engine.apply(rows) {
                    Ok(written) => {
                        let commit = made(&mut state.commits, written, began);
                        batches_committed = batches_committed.saturating_add(1);
                        PublishState::Committed(commit)
                    }
                    Err(e) => {
                        let failed = env.meter.failed();
                        if failed.is_power_of_two() {
                            tracing::warn!(target: "amphora.store", event = "batch_failed", error = %format!("{e:#}"), failed, "a batch couldn't be committed; its sender is told");
                        }
                        PublishState::Failed
                    }
                };
                timing_updated |= publish_prefix(
                    turn,
                    state,
                    1,
                    publish_state,
                    batches_committed,
                    restart_elapsed,
                );
                if !turn.batches.is_empty() {
                    try_mid_turn_restart(engine, &mut restart_elapsed, &mut restart_refused);
                }
            }
        }
        let committed_delta = state.commits.saturating_sub(commits_before);
        let committed = committed_delta > 0 && batches_committed > 0;
        if !timing_updated {
            let continues_cohort = committed && wave_remaining.is_some();
            if committed && record_timing {
                let dur = apply_began.elapsed().saturating_sub(restart_elapsed);
                state
                    .apply_timing
                    .record_turn(batches_committed, dur, continues_cohort);
            } else if !continues_cohort {
                state.apply_timing.finish_in_flight();
            }
        }
        CommitOutcome {
            committed,
            restart_refused,
        }
    };
    loop {
        let turn = env.wake.next_turn(&mut guard.turn, &env, &state);
        let began = Instant::now();
        let quiet = matches!(turn, WriterTurn::Idle { quiet: true });
        match turn {
            WriterTurn::Commit {
                budget_gen,
                record_timing,
                wave_remaining,
                next_plan,
            } => {
                let outcome = commit(
                    &mut engine,
                    &mut guard.turn,
                    &mut state,
                    record_timing,
                    wave_remaining,
                    true,
                );
                state.committed_budget_gen = budget_gen;
                state.wave_plan = if outcome.committed {
                    next_plan
                } else {
                    WavePlan::Idle
                };
                if !outcome.restart_refused {
                    let _ = env.readers.restart_if_asked(|| engine.restart_log());
                }
            }
            WriterTurn::Run {
                job,
                commit_budget_gen,
                commit_record_timing,
            } => {
                guard.active_job = Some(job);
                let outcome = commit(
                    &mut engine,
                    &mut guard.turn,
                    &mut state,
                    commit_record_timing,
                    None,
                    true,
                );
                if let Some(budget_gen) = commit_budget_gen {
                    state.committed_budget_gen = budget_gen;
                }
                state.wave_plan = WavePlan::Idle;
                if !outcome.restart_refused {
                    let _ = env.readers.restart_if_requested(|| engine.restart_log());
                }
                if let Some(job) = guard.active_job.take() {
                    job(&mut engine);
                }
                env.meter.ran();
            }
            WriterTurn::Idle { .. } => {
                state.apply_timing.finish_in_flight();
                state.wave_plan = WavePlan::Idle;
                let _ = env.readers.restart_if_asked(|| engine.restart_log());
            }
            WriterTurn::Disconnected => {
                let _ = commit(&mut engine, &mut guard.turn, &mut state, false, None, false);
                env.readers.release();
                guard.stop_now();
                return;
            }
        }
        let upkeep_result = engine.upkeep(quiet).and_then(|up| {
            state.idle = up.again_in.unwrap_or(env.config.idle_every);
            match up.readers {
                ForReaders::Keep => {}
                ForReaders::Release => env.readers.release(),
                ForReaders::Again => {
                    env.readers
                        .start_for_engine(&engine, &env.config, &env.sends, &env.wake)?;
                }
            }
            Ok(())
        });
        if let Err(e) = upkeep_result {
            tracing::error!(target: "amphora.store", event = "upkeep_failed", error = %format!("{e:#}"), "the engine's upkeep failed; the store stops");
            let _ = commit(&mut engine, &mut guard.turn, &mut state, false, None, false);
            env.readers.release();
            guard.stop_now();
            return;
        }
        env.meter.held(began.elapsed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::tests::{BUDGET, Fed, budget};

    /// Rows kept in memory, in commit order.
    struct Kept(Arc<Mutex<Vec<String>>>);

    impl Engine for Kept {
        type Row = String;
        type Reader = ();

        fn key(row: &String) -> &str {
            row
        }

        fn row_bytes(row: &String) -> usize {
            std::mem::size_of::<String>() + row.capacity()
        }

        fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
            self.0.lock().unwrap().extend(rows.iter().cloned());
            Ok(rows.len())
        }
    }

    /// G3 step 6, graduated (docs/design/store.md, decision 46): stores start with
    /// `ReadCheckout::Slots` unless `AMPHORA_READ_CHECKOUT` or `set_process_default` says
    /// otherwise, and both checkouts answer alike. Do: read a table of 3 committed rows from 4
    /// threads, 50 reads each, through 2 readers under `Pool`, then under `Slots`. Expect: every
    /// read under each counts the 3 rows.
    #[test]
    fn g3_s6_both_read_checkouts_answer_committed_reads_and_slots_is_the_default() {
        use crate::db::{Db, Sharing};

        if std::env::var_os("AMPHORA_READ_CHECKOUT").is_none() {
            assert_eq!(ReadCheckout::process_default(), ReadCheckout::Slots);
        }
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open_sharing(&dir.path().join("checkouts.db"), &Sharing::Process).unwrap();
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1), (2), (3)")
            .unwrap();
        db.flusher()().unwrap();
        for checkout in [ReadCheckout::Pool, ReadCheckout::Slots] {
            let readers = Readers::with_checkout(2, Arc::new(Meter::default()), checkout);
            *locked(&readers.open) = Some(db.opener());
            std::thread::scope(|s| {
                for _ in 0..4 {
                    s.spawn(|| {
                        for _ in 0..50 {
                            let rows = readers
                                .with(Instant::now() + Duration::from_secs(30), |reader| {
                                    let mut rows = 0i64;
                                    reader.query("SELECT COUNT(*) FROM t", [], |row| {
                                        rows = row.get::<i64>(0).unwrap();
                                        Ok(false)
                                    })?;
                                    Ok(rows)
                                })
                                .unwrap()
                                .unwrap();
                            assert_eq!(rows, 3, "{checkout:?}");
                        }
                    });
                }
            });
        }
    }

    /// CP-T1.1 (the store's waits, which its dashboard charts). Do: read on a reader, and on the
    /// writer of a store with no readers, each held for 5 ms. Expect: each read counted once, in a
    /// bucket no lower than 5 ms's and no higher than the whole call's.
    #[test]
    fn a_read_counts_once_in_the_bucket_of_how_long_it_waited() {
        struct Opened;

        impl Engine for Opened {
            type Row = String;
            type Reader = ();

            fn key(row: &String) -> &str {
                row
            }

            fn row_bytes(row: &String) -> usize {
                row.capacity()
            }

            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }

            fn opener(&self) -> Option<Opener<()>> {
                Some(Arc::new(|| Ok(())))
            }
        }

        let held = Duration::from_millis(5);
        let hold = move || {
            let began = Instant::now();
            while began.elapsed() < held {}
        };
        let far = Instant::now() + Duration::from_secs(3600);
        for readers in [1, 0] {
            let config = Config {
                readers,
                ..Config::default()
            };
            let store = Store::start(Opened, config).unwrap();
            let called = Instant::now();
            store
                .read_committed(
                    far,
                    |()| {
                        hold();
                        Ok(())
                    },
                    move |_| {
                        hold();
                        Ok(())
                    },
                )
                .unwrap();
            let call = called.elapsed();
            let waits = store.counters().waits;
            let counted: Vec<usize> = (0..waits.len()).filter(|&i| waits[i] > 0).collect();
            let (least, most) = (
                crate::meter::wait_bucket(held),
                crate::meter::wait_bucket(call),
            );
            assert_eq!(waits.iter().sum::<u64>(), 1, "{readers} readers: {waits:?}");
            assert!(
                (least..=most).contains(&counted[0]),
                "{readers} readers: bucket {counted:?} of a wait from {held:?} to {call:?}"
            );
        }
    }

    /// AUDIT 2026-11-23 §1, MB.1: a batch past the memory budget's room for queues is refused
    /// typed and counted, and a sender waiting for room is woken by the commit that gives a batch's
    /// bytes back, no timer. Do: with room for one row, hold the writer in a job, queue a row, put a
    /// second, wait with a third until a deadline an hour off, then let the writer go. Expect: the
    /// second refused Full and counted; the third taken once the first commits; all given back.
    #[test]
    fn mb1_a_wait_for_room_is_woken_by_the_commit_that_gives_room_back() {
        let one = std::mem::size_of::<String>() + 1;
        let fed = Fed::new(Some(u64::try_from(one).unwrap()), Some(0));
        let (budget, _unset) = budget(&fed);
        let kept = Arc::new(Mutex::new(Vec::new()));
        let store = Store::start(Kept(Arc::clone(&kept)), Config::default()).unwrap();
        let far = Instant::now() + Duration::from_secs(3600);
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let job = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv().unwrap();
        let first = store.put(vec!["a".to_owned()]).unwrap();
        assert_eq!(store.put(vec!["b".to_owned()]).err(), Some(Refused::Full));
        assert_eq!(store.counters().dropped, 1);
        let (waiting, on_waiter) = (store.clone(), Arc::clone(&budget));
        let waiter = std::thread::spawn(move || {
            BUDGET.with(|slot| *slot.borrow_mut() = Some(on_waiter));
            waiting.put_wait(vec!["c".to_owned()], far)
        });
        while store.counters().room_waits == 0 {
            std::thread::yield_now();
        }
        go_tx.send(()).unwrap();
        let third = waiter.join().unwrap().unwrap();
        job.join().unwrap().unwrap();
        store.durable(&first, far).unwrap();
        store.durable(&third, far).unwrap();
        store.sync(far).unwrap();
        assert_eq!(*kept.lock().unwrap(), vec!["a".to_owned(), "c".to_owned()]);
        assert!(store.counters().room_waits >= 1);
        assert_eq!(budget.held(crate::memory::Use::Queues), 0);
    }

    /// An engine whose upkeep and whose flush fail when told to, rows of no length charged nothing.
    struct Failing(Arc<AtomicBool>);

    impl Engine for Failing {
        type Row = String;
        type Reader = ();

        fn key(row: &String) -> &str {
            row
        }

        fn row_bytes(row: &String) -> usize {
            if row.is_empty() {
                0
            } else {
                std::mem::size_of::<String>() + row.capacity()
            }
        }

        fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
            Ok(rows.len())
        }

        fn upkeep(&mut self, _: bool) -> anyhow::Result<Upkept> {
            anyhow::ensure!(!self.0.load(Ordering::SeqCst), "upkeep failed");
            Ok(Upkept::default())
        }
    }

    /// AUDIT 2026-11-23 §1, MB.1 (T-MB.1.6, lane perf-A28): a sender waiting for the memory budget's
    /// room hears its store's end and holds nothing, and one that comes after is refused the same. Do:
    /// another use holding the whole budget, a batch and an admission wait for room on threads; the
    /// writer stops, its upkeep failed, or the disk's flush fails. Expect: both refused `Stopped`, or
    /// `Disk`, none waiting, nothing held; a batch after refused the same.
    #[test]
    fn a28_a_sender_waiting_for_room_hears_its_stores_end_holding_nothing() {
        for disk in [true, false] {
            let fed = Fed::new(Some(1 << 20), Some(0));
            let (budget, _unset) = budget(&fed);
            let told = Arc::new(AtomicBool::new(false));
            let flushes = Arc::clone(&told);
            let flush: Flush = Box::new(move || {
                if disk && flushes.load(Ordering::SeqCst) {
                    return Err(std::io::Error::other("flush failed"));
                }
                Ok(())
            });
            let engine = Failing(Arc::new(AtomicBool::new(false)));
            let upkeep = Arc::clone(&engine.0);
            let store = Store::start_with(engine, Config::default(), Some(flush)).unwrap();
            let other = budget.take(crate::memory::Use::Images, 1 << 20).unwrap();
            let began = Instant::now();
            let until = began + crate::transport::HANG;
            let waiting = |admission: bool| {
                let (store, on_waiter) = (store.clone(), Arc::clone(&budget));
                std::thread::spawn(move || {
                    BUDGET.with(|slot| *slot.borrow_mut() = Some(on_waiter));
                    if admission {
                        store
                            .charge_queue(64, until)
                            .map(drop)
                            .map_err(|e| format!("{e:?}"))
                    } else {
                        store
                            .put_wait(vec!["a".to_owned()], until)
                            .map(drop)
                            .map_err(|e| format!("{e:?}"))
                    }
                })
            };
            let waits = [waiting(false), waiting(true)];
            while budget.waiting() < 2 {
                assert!(began.elapsed() < crate::transport::HANG, "a hang");
                std::thread::yield_now();
            }
            if disk {
                // A batch that charges nothing is committed, and its flush fails.
                told.store(true, Ordering::SeqCst);
                let _ = store.put(vec![String::new()]);
            } else {
                upkeep.store(true, Ordering::SeqCst);
                let _ = store.run(until, |_| Ok(()));
            }
            let refused: Vec<_> = waits
                .into_iter()
                .map(|waiting| {
                    while !waiting.is_finished() {
                        assert!(began.elapsed() < crate::transport::HANG * 2, "a hang");
                        std::thread::yield_now();
                    }
                    waiting.join().unwrap().err().unwrap()
                })
                .collect();
            let expected = if disk {
                [
                    "Disk".to_owned(),
                    "Fenced(\"writer disk failed; reopen after recovery\")".to_owned(),
                ]
            } else {
                [
                    "Stopped".to_owned(),
                    "Unavailable(\"database writer stopped\")".to_owned(),
                ]
            };
            assert_eq!(
                refused,
                expected,
                "after {:?}, disk: {disk}",
                began.elapsed()
            );
            assert_eq!((budget.waiting(), store.sends.ending.waits()), (0, 0));
            assert_eq!(budget.held(crate::memory::Use::Queues), 0);
            drop(other);
            let after = store.put(vec!["b".to_owned()]).err();
            assert_eq!(
                after,
                Some(if disk {
                    Refused::Disk
                } else {
                    Refused::Stopped
                })
            );
            assert_eq!(budget.held(crate::memory::Use::Queues), 0);
        }
    }

    /// AUDIT 2026-11-23 §1, MB.1: a sender waiting for room is woken by a charge given back
    /// anywhere in the memory budget, not only by its own store's commits. Do: with room for one
    /// row, hold store A's writer in a job and queue a row on A; on store B, which holds no charge,
    /// wait with a row until a deadline an hour off; then let A's writer go. Expect: B's wait
    /// counted, B's row taken once A's commit gives its charge back, none refused, all given back.
    #[test]
    fn mb1_a_wait_for_room_is_woken_by_another_stores_charge_given_back() {
        let one = std::mem::size_of::<String>() + 1;
        let fed = Fed::new(Some(u64::try_from(one).unwrap()), Some(0));
        let (budget, _unset) = budget(&fed);
        let (kept_a, kept_b) = (
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
        );
        let a = Store::start(Kept(Arc::clone(&kept_a)), Config::default()).unwrap();
        let b = Store::start(Kept(Arc::clone(&kept_b)), Config::default()).unwrap();
        let far = Instant::now() + Duration::from_secs(3600);
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = a.clone();
        let job = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv().unwrap();
        let first = a.put(vec!["a".to_owned()]).unwrap();
        let (waiting, on_waiter) = (b.clone(), Arc::clone(&budget));
        let waiter = std::thread::spawn(move || {
            BUDGET.with(|slot| *slot.borrow_mut() = Some(on_waiter));
            waiting.put_wait(vec!["b".to_owned()], far)
        });
        while b.counters().room_waits == 0 && !waiter.is_finished() {
            std::thread::yield_now();
        }
        go_tx.send(()).unwrap();
        let second = waiter.join().unwrap().unwrap();
        job.join().unwrap().unwrap();
        a.durable(&first, far).unwrap();
        b.durable(&second, far).unwrap();
        assert_eq!(*kept_a.lock().unwrap(), vec!["a".to_owned()]);
        assert_eq!(*kept_b.lock().unwrap(), vec!["b".to_owned()]);
        assert_eq!(b.counters().room_waits, 1);
        assert_eq!(a.counters().dropped + b.counters().dropped, 0);
        assert_eq!(budget.held(crate::memory::Use::Queues), 0);
    }

    /// W3B (MB.1): budget pressure hooks deregister synchronously when the last `Store` handle
    /// drops, and also deregister when the writer stops due to `upkeep` failure — zero hook leaks.
    #[test]
    fn w3b_budget_hook_deregisters_on_store_drop_and_upkeep_failure() {
        let fed = Fed::new(Some(1 << 20), Some(0));
        let (budget, _unset) = budget(&fed);
        assert_eq!(budget.queue_hooks_len(), 0);

        let store = Store::start(Kept(Arc::default()), Config::default()).unwrap();
        assert_eq!(budget.queue_hooks_len(), 1);
        let cloned = store.clone();
        assert_eq!(budget.queue_hooks_len(), 1);
        drop(store);
        assert_eq!(budget.queue_hooks_len(), 1);
        drop(cloned);
        assert_eq!(
            budget.queue_hooks_len(),
            0,
            "last Store drop must synchronously deregister the budget pressure hook"
        );

        let engine = Failing(Arc::new(AtomicBool::new(false)));
        let upkeep = Arc::clone(&engine.0);
        let store = Store::start(engine, Config::default()).unwrap();
        assert_eq!(budget.queue_hooks_len(), 1);
        upkeep.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(10);
        let _ = store.run(deadline, |_| Ok(()));
        {
            let mut committed = locked(&store.sends.committed);
            while !store.sends.stopping.load(Ordering::Acquire) {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !left.is_zero(),
                    "writer exit on upkeep failure did not stop store"
                );
                committed = store
                    .sends
                    .done
                    .wait_timeout(committed, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        }
        assert_eq!(budget.queue_hooks_len(), 0);
    }

    /// W3B (AC-T1.1.1): `reader_wait_keys` and `reader_wait_all` RAII guards decrement and prune
    /// zero entries both on normal completion and on timeout.
    #[test]
    fn w3b_reader_wait_guards_prune_entries_on_completion_and_timeout() {
        let store = Store::start(Kept(Arc::default()), Config::default()).unwrap();
        let far = Instant::now() + Duration::from_secs(10);
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let job = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv().unwrap();

        let _t = store.put(vec!["alpha".to_owned()]).unwrap();
        assert_eq!(
            store.committed(Some("alpha"), Instant::now()),
            Err(Refused::Timeout)
        );
        assert_eq!(store.committed(None, Instant::now()), Err(Refused::Timeout));
        {
            let inbox = locked(&store.wake.inbox);
            assert_eq!(inbox.reader_wait_all, 0);
            assert!(
                inbox.reader_wait_keys.is_empty(),
                "timed-out key wait leaked entry: {:?}",
                inbox.reader_wait_keys
            );
        }

        go_tx.send(()).unwrap();
        job.join().unwrap().unwrap();
        store.committed(Some("alpha"), far).unwrap();
        store.committed(None, far).unwrap();
        {
            let inbox = locked(&store.wake.inbox);
            assert_eq!(inbox.reader_wait_all, 0);
            assert!(inbox.reader_wait_keys.is_empty());
        }
    }

    /// W3B (MB.1): deterministic `Fed`-budget proof of Races 1, 2, and 3 while flush 1 is held.
    #[test]
    fn w3b_fed_budget_races_non_waiting_cross_store_and_zero_bytes() {
        let one = std::mem::size_of::<String>() + 1;
        let fed = Fed::new(Some(u64::try_from(one).unwrap()), Some(0));
        let (budget, _unset) = budget(&fed);
        let far = Instant::now() + Duration::from_secs(10);

        let flush_gate = Arc::new((Mutex::new((0u64, true)), Condvar::new()));
        let make_flush = |gate: &Arc<(Mutex<(u64, bool)>, Condvar)>| -> Flush {
            let g = Arc::clone(gate);
            Box::new(move || {
                let mut s = g.0.lock().unwrap();
                s.0 += 1;
                g.1.notify_all();
                while s.0 == 1 && s.1 {
                    s = g.1.wait(s).unwrap();
                }
                Ok(())
            })
        };
        let wait_began = |gate: &Arc<(Mutex<(u64, bool)>, Condvar)>| {
            let mut s = gate.0.lock().unwrap();
            while s.0 == 0 {
                s = gate.1.wait(s).unwrap();
            }
        };
        let release = |gate: &Arc<(Mutex<(u64, bool)>, Condvar)>| {
            gate.0.lock().unwrap().1 = false;
            gate.1.notify_all();
        };

        // Race 1 & Race 2: Store A parks a 1-row charge while flush 1 is held.
        let store_a = Store::start_with(
            Kept(Arc::default()),
            Config::default(),
            Some(make_flush(&flush_gate)),
        )
        .unwrap();
        let store_b = Store::start(Kept(Arc::default()), Config::default()).unwrap();

        // Seed commits & enters held flush 1, releasing seed's charge.
        store_a.put(vec![String::new()]).unwrap();
        wait_began(&flush_gate);
        assert_eq!(budget.held(crate::memory::Use::Queues), 0);
        assert_eq!(store_a.counters().commits, 1);

        // Park "a" in Store A's pending (`pending_queue_bytes == one`).
        let ta = store_a.put(vec!["a".to_owned()]).unwrap();
        store_a
            .wake
            .wait_coalescing(u64::try_from(one).unwrap(), far);
        assert_eq!(store_a.counters().commits, 1);

        // Race 1: non-waiting `put` on Store A hits tight budget and wakes Store A's writer.
        let r1 = store_a.put(vec!["b".to_owned()]);
        {
            let mut committed = locked(&store_a.sends.committed);
            while committed.commits < 2 {
                let left = far.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "non-waiting put failed to wake writer");
                committed = store_a
                    .sends
                    .done
                    .wait_timeout(committed, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        }
        assert_eq!(flush_gate.0.lock().unwrap().0, 1);
        let tb1 = match r1 {
            Ok(t) => t,
            Err(Refused::Full) => {
                assert_eq!(budget.held(crate::memory::Use::Queues), 0);
                store_a.put(vec!["b".to_owned()]).unwrap()
            }
            Err(other) => panic!("unexpected refusal: {other:?}"),
        };

        // Wait until "b" is parked in Store A's pending (`pending_queue_bytes == one`).
        store_a
            .wake
            .wait_coalescing(u64::try_from(one).unwrap(), far);
        assert_eq!(store_a.counters().commits, 2);

        // Race 2: Store B waiting in `put_wait` wakes Store A via the shared `Budget` hook.
        let tb2 = store_b.put_wait(vec!["c".to_owned()], far).unwrap();
        assert_eq!(flush_gate.0.lock().unwrap().0, 1);
        assert_eq!(store_a.counters().commits, 3);

        release(&flush_gate);
        store_a.durable(&ta, far).unwrap();
        store_a.durable(&tb1, far).unwrap();
        store_b.durable(&tb2, far).unwrap();
        drop(store_a);
        drop(store_b);
        assert_eq!(budget.queue_hooks_len(), 0);
        assert_eq!(budget.held(crate::memory::Use::Queues), 0);
    }

    /// W3E-3b: `Store`'s checkpointer ALWAYS uses `CacheSize::MIN` (`200` pages) even when the
    /// database is opened with `Sharing::Off` (where pool readers keep `READER_PAGES = 2000`),
    /// and uses `200` pages for both checkpointer and readers under `Sharing::Pool`.
    #[test]
    fn w3e3b_store_checkpointer_uses_minimum_page_cache_even_with_sharing_off() {
        let min_pages = amphora_engine::storage::sqlite3_ondisk::CacheSize::MIN;
        let far = Instant::now() + Duration::from_secs(10);

        static OBSERVED: Mutex<Option<mpsc::Sender<i64>>> = Mutex::new(None);

        struct DbEngine {
            db: crate::db::Db,
        }

        impl Engine for DbEngine {
            type Row = String;
            type Reader = crate::db::Db;

            fn key(row: &String) -> &str {
                row.as_str()
            }

            fn row_bytes(row: &String) -> usize {
                row.len()
            }

            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }

            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                Some(self.db.opener())
            }

            fn checkpoint(reader: &mut crate::db::Db) -> anyhow::Result<Checkpointed> {
                reader.checkpoint()
            }

            fn uncopied(reader: &mut crate::db::Db) -> anyhow::Result<Option<Checkpointed>> {
                let pages = reader.cache_pages()?;
                if let Some(tx) = locked(&OBSERVED).take() {
                    let _ = tx.send(pages);
                }
                Ok(Some(reader.uncopied()))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        for (name, sharing, expected_reader_pages) in [
            ("off.db", crate::db::Sharing::Off, crate::db::READER_PAGES),
            (
                "pool.db",
                crate::db::Sharing::Pool(Arc::new(crate::db::SharedPages::new(4096))),
                min_pages,
            ),
        ] {
            let (tx, rx) = mpsc::channel();
            *locked(&OBSERVED) = Some(tx);
            let db = crate::db::Db::open_sharing(&dir.path().join(name), &sharing).unwrap();
            let config = Config {
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            };
            let store = Store::start(DbEngine { db }, config).unwrap();

            let reader_pages = store
                .read(
                    None,
                    far,
                    |reader| reader.cache_pages(),
                    |engine| engine.db.cache_pages(),
                )
                .unwrap();
            assert_eq!(
                reader_pages, expected_reader_pages,
                "{name}: reader cache_pages mismatch"
            );

            let observed = rx
                .recv_timeout(far.saturating_duration_since(Instant::now()))
                .expect("checkpointer did not invoke uncopied before deadline");
            assert_eq!(
                observed, min_pages,
                "{name}: checkpointer cache_pages must be {min_pages}, got {observed}"
            );
            drop(store);
        }
    }

    /// W3E-3b R2/R3 (`wrapped`, `no-bolt-ons`, `RULES.md` 2026-12-01T17:32Z): a custom `Store`
    /// engine wrapping `Db` controls its background checkpointer via explicit
    /// `Engine::checkpointer_opener` (`ExplicitDbCheckpointer` -> `200`, `ExplicitCustom(500)` ->
    /// `500`), while an opaque custom wrapper omitting `Engine::checkpointer_opener` inherits its
    /// ordinary opener's sizing (`READER_PAGES` under `Sharing::Off`, `SHARED_READER_PAGES` under
    /// `Sharing::Pool`) without thread-local side effects.
    #[test]
    fn w3e3b_r2_wrapped_db_engine_checkpointer_sizing_default_and_explicit() {
        let min_pages = amphora_engine::storage::sqlite3_ondisk::CacheSize::MIN;
        let far = Instant::now() + Duration::from_secs(10);

        struct WrappedReader {
            db: crate::db::Db,
            report: mpsc::Sender<i64>,
        }

        #[derive(Clone, Copy)]
        enum CheckpointerMode {
            DefaultOpener,
            ExplicitDbCheckpointer,
            ExplicitCustom(i64),
        }

        struct WrappedEngine {
            db: crate::db::Db,
            report: mpsc::Sender<i64>,
            mode: CheckpointerMode,
        }

        impl Engine for WrappedEngine {
            type Row = String;
            type Reader = WrappedReader;

            fn key(row: &String) -> &str {
                row.as_str()
            }

            fn row_bytes(row: &String) -> usize {
                row.len()
            }

            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }

            fn opener(&self) -> Option<Opener<WrappedReader>> {
                let open = self.db.opener();
                let report = self.report.clone();
                Some(Arc::new(move || {
                    Ok(WrappedReader {
                        db: open()?,
                        report: report.clone(),
                    })
                }))
            }

            fn checkpointer_opener(&self) -> Option<Opener<WrappedReader>> {
                let report = self.report.clone();
                match self.mode {
                    CheckpointerMode::DefaultOpener => None,
                    CheckpointerMode::ExplicitDbCheckpointer => {
                        let open = self.db.checkpointer_opener();
                        Some(Arc::new(move || {
                            Ok(WrappedReader {
                                db: open()?,
                                report: report.clone(),
                            })
                        }))
                    }
                    CheckpointerMode::ExplicitCustom(pages) => {
                        let open = self.db.opener();
                        Some(Arc::new(move || {
                            let db = open()?;
                            db.keep_pages(pages)?;
                            Ok(WrappedReader {
                                db,
                                report: report.clone(),
                            })
                        }))
                    }
                }
            }

            fn reader_pages(&self) -> Option<i64> {
                Some(self.db.reader_pages())
            }

            fn checkpoint(reader: &mut WrappedReader) -> anyhow::Result<Checkpointed> {
                reader.db.checkpoint()
            }

            fn uncopied(reader: &mut WrappedReader) -> anyhow::Result<Option<Checkpointed>> {
                let _ = reader.report.send(reader.db.cache_pages()?);
                Ok(Some(reader.db.uncopied()))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        for (name, sharing, mode, expected_reader, expected_checkpointer) in [
            (
                "off-default.db",
                crate::db::Sharing::Off,
                CheckpointerMode::DefaultOpener,
                crate::db::READER_PAGES,
                crate::db::READER_PAGES,
            ),
            (
                "off-explicit-cp.db",
                crate::db::Sharing::Off,
                CheckpointerMode::ExplicitDbCheckpointer,
                crate::db::READER_PAGES,
                min_pages,
            ),
            (
                "off-custom-cp.db",
                crate::db::Sharing::Off,
                CheckpointerMode::ExplicitCustom(500),
                crate::db::READER_PAGES,
                500,
            ),
            (
                "pool-default.db",
                crate::db::Sharing::Pool(Arc::new(crate::db::SharedPages::new(4096))),
                CheckpointerMode::DefaultOpener,
                min_pages,
                min_pages,
            ),
        ] {
            let (tx, rx) = mpsc::channel();
            let db = crate::db::Db::open_sharing(&dir.path().join(name), &sharing).unwrap();
            let config = Config {
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            };
            let store = Store::start(
                WrappedEngine {
                    db,
                    report: tx,
                    mode,
                },
                config,
            )
            .unwrap();
            let reader_pages = store
                .read(None, far, |r| r.db.cache_pages(), |w| w.db.cache_pages())
                .unwrap();
            assert_eq!(
                reader_pages, expected_reader,
                "{name}: reader cache mismatch"
            );
            let checkpointer_pages = rx
                .recv_timeout(far.saturating_duration_since(Instant::now()))
                .expect("checkpointer did not invoke uncopied before deadline");
            assert_eq!(
                checkpointer_pages, expected_checkpointer,
                "{name}: checkpointer cache mismatch"
            );
            drop(store);
        }
    }

    /// W3E-3b R2 (P4 — `reader_room`): standalone `Store` reader concurrency derives from the
    /// effective private reader cache size (`200` pages shared vs `2,000` pages unshared) while
    /// preserving `reader_room`'s unshared calculation and explicit `Config::readers` overrides.
    #[test]
    fn w3e3b_r2_reader_room_scales_for_shared_readers_and_preserves_explicit_and_unshared() {
        const GIB: u64 = 1 << 30;
        // Unshared formula (`READER_PAGES = 2,000`, 8 MiB) preserved verbatim.
        assert_eq!(reader_room(Some(64), Some(128 << 20)), 4);
        assert_eq!(reader_room(Some(64), Some(1 << 20)), 2);

        // Shared readers (`SHARED_READER_PAGES = 200`, 800 KiB): 32 MiB budget holds 40 caches,
        // and the 16 MiB floor holds 20 caches.
        assert_eq!(
            reader_room_for(Some(64), Some(128 << 20), crate::db::SHARED_READER_PAGES),
            40
        );
        assert_eq!(
            reader_room_for(Some(64), Some(1 << 20), crate::db::SHARED_READER_PAGES),
            20
        );
        assert_eq!(
            reader_room_for(Some(32), Some(64 * GIB), crate::db::SHARED_READER_PAGES),
            32
        );
        assert_eq!(
            reader_room_for(Some(8), None, crate::db::SHARED_READER_PAGES),
            8
        );
        assert_eq!(
            reader_room_for(None, None, crate::db::SHARED_READER_PAGES),
            1
        );

        // `Config::for_engine` uses `Engine::reader_pages()` directly: scaling shared engines via
        // `reader_room_for(..., SHARED_READER_PAGES)` and keeping unshared engines at `reader_room(...)`.
        struct DbSizedEngine(crate::db::Db);
        impl Engine for DbSizedEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                Some(self.0.opener())
            }
            fn reader_pages(&self) -> Option<i64> {
                Some(self.0.reader_pages())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(crate::db::SharedPages::new(4096));
        let shared_db = crate::db::Db::open_sharing(
            &dir.path().join("shared.db"),
            &crate::db::Sharing::Pool(pool),
        )
        .unwrap();
        let shared_engine = DbSizedEngine(shared_db);
        let shared_cfg = Config::for_engine(&shared_engine);
        assert_eq!(
            shared_cfg.readers,
            machine_readers_for(crate::db::SHARED_READER_PAGES)
        );
        let unshared_db =
            crate::db::Db::open_sharing(&dir.path().join("unshared.db"), &crate::db::Sharing::Off)
                .unwrap();
        let unshared_engine = DbSizedEngine(unshared_db);
        let unshared_cfg = Config::for_engine(&unshared_engine);
        assert_eq!(unshared_cfg.readers, machine_readers());
        // Explicit `Config { readers: 2, .. }` on a shared Db-backed Store stays at 2.
        let store = Store::start(
            shared_engine,
            Config {
                readers: 2,
                ..Config::default()
            },
        )
        .unwrap();
        assert_eq!(store.readers(), 2);
    }

    /// W3E-3b R3 (rev-w3e3b-r2-codex P2 #1 `explicit`, P2 #2 `resized`, P2 #3 `replace`,
    /// `no-hidden-config`, `check-your-boundaries`, `minimize-state-stores`):
    /// `Store::start` honors `Config::readers` verbatim even when it numerically equals
    /// `machine_readers()`, while `Config::for_engine(&engine)` explicitly derives sizing from
    /// `Engine::reader_pages()`.
    #[test]
    fn w3e3b_r3_explicit_readers_cap_equal_to_default_is_honored_verbatim() {
        let default_readers = machine_readers();
        // Advertise a reader cache large enough that `reader_room_for(..., huge_pages) == 1`
        // whenever `default_readers > 1` on this host's real memory reading.
        let huge_pages = i64::try_from(crate::db::default_pages(crate::memory::limit()))
            .unwrap_or(i64::MAX)
            .max(1);

        struct LargeReaderEngine(i64);
        impl Engine for LargeReaderEngine {
            type Row = String;
            type Reader = ();
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<()>> {
                Some(Arc::new(|| Ok(())))
            }
            fn reader_pages(&self) -> Option<i64> {
                Some(self.0)
            }
        }

        let engine = LargeReaderEngine(huge_pages);
        let for_engine = Config::for_engine(&engine);
        assert_eq!(
            for_engine.readers,
            machine_readers_for(huge_pages),
            "Config::for_engine must derive concurrency from Engine::reader_pages()"
        );
        if default_readers > 1 && crate::memory::limit().is_some() {
            assert_eq!(
                for_engine.readers, 1,
                "control: huge_pages must yield a smaller derived cap than default_readers"
            );
        }

        // Explicitly configuring `readers: machine_readers()` must NEVER be rewritten by `Store::start`.
        let explicit = Config {
            readers: default_readers,
            ..Config::default()
        };
        let store = Store::start(engine, explicit).unwrap();
        assert_eq!(
            store.readers(),
            default_readers,
            "Store::start must honor explicit Config::readers equal to machine_readers() verbatim"
        );

        // Verify actual concurrent admission matches `default_readers` when > 1.
        if default_readers >= 2 {
            let (entered_tx, entered_rx) = mpsc::channel::<()>();
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let far = Instant::now() + Duration::from_secs(10);
            std::thread::scope(|s| {
                let st = &store;
                let handle = s.spawn(move || {
                    st.read_committed(
                        far,
                        |_| {
                            let _ = entered_tx.send(());
                            let _ = release_rx.recv();
                            Ok(())
                        },
                        |_| Ok(()),
                    )
                });
                let second = if entered_rx.recv().is_ok() {
                    // Second concurrent reader must be admitted immediately (not capped to 1).
                    Some(store.read_committed(
                        Instant::now() + Duration::from_secs(2),
                        |_| Ok(42usize),
                        |_| Ok(0usize),
                    ))
                } else {
                    None
                };
                drop(release_tx);
                handle.join().unwrap().unwrap();
                assert_eq!(
                    second
                        .expect("first concurrent reader must enter before probing second")
                        .unwrap(),
                    42,
                    "second concurrent checkout must succeed under explicit readers={default_readers}"
                );
            });
        }

        // Resized shared-Db adapter (`opener()` overrides cache_size back to `READER_PAGES`):
        // `Store::start` keeps `Config::default().readers` verbatim and does not silently sample
        // `Db::peer_opener` before the adapter finishes resizing.
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(crate::db::SharedPages::new(4096));
        let resized_db = crate::db::Db::open_sharing(
            &dir.path().join("resized.db"),
            &crate::db::Sharing::Pool(pool),
        )
        .unwrap();
        struct ResizedSharedEngine(crate::db::Db);
        impl Engine for ResizedSharedEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let open = self.0.opener();
                Some(Arc::new(move || {
                    let db = open()?;
                    db.keep_pages(crate::db::READER_PAGES)?;
                    Ok(db)
                }))
            }
        }
        let resized_engine = ResizedSharedEngine(resized_db);
        // Opaque engine omits `Engine::reader_pages()`, so `Config::for_engine` conservatively
        // falls back to unshared `machine_readers()`.
        assert_eq!(Config::for_engine(&resized_engine).readers, default_readers);
        let resized_store = Store::start(resized_engine, Config::default()).unwrap();
        assert_eq!(resized_store.readers(), default_readers);
        let far = Instant::now() + Duration::from_secs(10);
        let observed_pages = resized_store
            .read_committed(far, |r| r.cache_pages(), |w| w.0.cache_pages())
            .unwrap();
        assert_eq!(observed_pages, crate::db::READER_PAGES);
    }

    /// W3E-3b R3 (rev-w3e3b-r2-codex P3 `thread` & `auxiliary`, `no-bolt-ons`):
    /// direct-`Db` engines without an explicit `checkpointer_opener` still receive a
    /// `CHECKPOINTER_PAGES` (`200`) checkpointer even when `opener()` runs on a worker thread,
    /// and never leak checkpointer sizing into unrelated auxiliary `Db` opens inside `opener()`.
    #[test]
    fn w3e3b_r3_direct_db_checkpointer_works_on_worker_thread_and_isolates_auxiliary_opens() {
        let min_pages = crate::db::CHECKPOINTER_PAGES;
        let far = Instant::now() + Duration::from_secs(10);
        let dir = tempfile::tempdir().unwrap();

        let primary_path = dir.path().join("primary.db");
        let aux_path = dir.path().join("auxiliary.db");
        let primary_db =
            crate::db::Db::open_sharing(&primary_path, &crate::db::Sharing::Off).unwrap();
        let aux_db = crate::db::Db::open_sharing(&aux_path, &crate::db::Sharing::Off).unwrap();

        // Case 1 (`thread`): `opener()` opens the direct `Db` on a spawned worker thread.
        let (cp_tx, cp_rx) = mpsc::channel();
        static WORKER_CP: Mutex<Option<mpsc::Sender<i64>>> = Mutex::new(None);
        struct WorkerReportingEngine(crate::db::Db);
        impl Engine for WorkerReportingEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let open = self.0.opener();
                Some(Arc::new(move || {
                    let open = Arc::clone(&open);
                    std::thread::spawn(move || open())
                        .join()
                        .map_err(|_| anyhow::anyhow!("worker opener panicked"))?
                }))
            }
            fn checkpoint(reader: &mut crate::db::Db) -> anyhow::Result<Checkpointed> {
                reader.checkpoint()
            }
            fn uncopied(reader: &mut crate::db::Db) -> anyhow::Result<Option<Checkpointed>> {
                let pages = reader.cache_pages()?;
                if let Some(tx) = locked(&WORKER_CP).take() {
                    let _ = tx.send(pages);
                }
                Ok(Some(reader.uncopied()))
            }
        }
        *locked(&WORKER_CP) = Some(cp_tx);
        let store = Store::start(
            WorkerReportingEngine(primary_db),
            Config {
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            },
        )
        .unwrap();
        let reader_pages = store
            .read(None, far, |r| r.cache_pages(), |w| w.0.cache_pages())
            .unwrap();
        assert_eq!(reader_pages, crate::db::READER_PAGES);
        let cp_pages = cp_rx
            .recv_timeout(far.saturating_duration_since(Instant::now()))
            .expect("worker-thread checkpointer did not report");
        assert_eq!(
            cp_pages, min_pages,
            "worker-thread direct-Db checkpointer must be sized to {min_pages}, got {cp_pages}"
        );
        drop(store);

        // Case 2 (`auxiliary`): `opener()` opens an unrelated auxiliary unshared `Db` on the
        // calling thread before returning the primary `Db`.
        static AUX_CP: Mutex<Option<mpsc::Sender<i64>>> = Mutex::new(None);
        let (aux_cp_tx, aux_cp_rx) = mpsc::channel();
        let aux_observed = Arc::new(Mutex::new(Vec::<i64>::new()));
        struct AuxOpenerEngine {
            primary: crate::db::Db,
            aux_opener: Opener<crate::db::Db>,
            aux_observed: Arc<Mutex<Vec<i64>>>,
        }
        impl Engine for AuxOpenerEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let primary_open = self.primary.opener();
                let aux_open = Arc::clone(&self.aux_opener);
                let aux_observed = Arc::clone(&self.aux_observed);
                Some(Arc::new(move || {
                    let aux = aux_open()?;
                    let aux_pages = aux.cache_pages()?;
                    locked(&aux_observed).push(aux_pages);
                    primary_open()
                }))
            }
            fn checkpoint(reader: &mut crate::db::Db) -> anyhow::Result<Checkpointed> {
                reader.checkpoint()
            }
            fn uncopied(reader: &mut crate::db::Db) -> anyhow::Result<Option<Checkpointed>> {
                let pages = reader.cache_pages()?;
                if let Some(tx) = locked(&AUX_CP).take() {
                    let _ = tx.send(pages);
                }
                Ok(Some(reader.uncopied()))
            }
        }
        let primary2 =
            crate::db::Db::open_sharing(&dir.path().join("primary2.db"), &crate::db::Sharing::Off)
                .unwrap();
        *locked(&AUX_CP) = Some(aux_cp_tx);
        let store2 = Store::start(
            AuxOpenerEngine {
                primary: primary2,
                aux_opener: aux_db.opener(),
                aux_observed: Arc::clone(&aux_observed),
            },
            Config {
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            },
        )
        .unwrap();
        let primary_reader_pages = store2
            .read(None, far, |r| r.cache_pages(), |w| w.primary.cache_pages())
            .unwrap();
        assert_eq!(primary_reader_pages, crate::db::READER_PAGES);
        let cp2_pages = aux_cp_rx
            .recv_timeout(far.saturating_duration_since(Instant::now()))
            .expect("auxiliary-open checkpointer did not report");
        assert_eq!(
            cp2_pages, min_pages,
            "primary checkpointer must still be {min_pages}, got {cp2_pages}"
        );
        let seen_aux = locked(&aux_observed).clone();
        assert!(
            !seen_aux.is_empty() && seen_aux.iter().all(|&p| p == crate::db::READER_PAGES),
            "auxiliary unshared Db opened inside opener() must keep READER_PAGES ({}), observed {:?}",
            crate::db::READER_PAGES,
            seen_aux
        );
        drop(store2);
    }

    /// W3E-3b R3 (rev-w3e3b-r2-codex P2 #3 `replace`, `minimize-state-stores`):
    /// replacing a shared `Db` with an unshared `Db` via `ForReaders::Release` -> `Again`
    /// preserves the explicit `Config::readers` cap and sizes the replacement checkpointer to
    /// `CHECKPOINTER_PAGES` (`200`) while replacement ordinary readers keep `READER_PAGES` (`2000`).
    #[test]
    fn w3e3b_r3_file_replacement_preserves_explicit_readers_cap_and_sizes_replacement_checkpointer()
    {
        let min_pages = crate::db::CHECKPOINTER_PAGES;
        let far = Instant::now() + Duration::from_secs(10);
        let dir = tempfile::tempdir().unwrap();

        let pool = Arc::new(crate::db::SharedPages::new(4096));
        let gen1 = crate::db::Db::open_sharing(
            &dir.path().join("gen1.db"),
            &crate::db::Sharing::Pool(pool),
        )
        .unwrap();
        gen1.exec("CREATE TABLE marker (v TEXT NOT NULL); INSERT INTO marker VALUES ('gen1')")
            .unwrap();

        let gen2 =
            crate::db::Db::open_sharing(&dir.path().join("gen2.db"), &crate::db::Sharing::Off)
                .unwrap();
        gen2.exec("CREATE TABLE marker (v TEXT NOT NULL); INSERT INTO marker VALUES ('gen2')")
            .unwrap();

        static REPLACE_CP: Mutex<Option<mpsc::Sender<(String, i64)>>> = Mutex::new(None);

        enum Phase {
            Gen1,
            ReleaseNow,
            SwapAndAgain,
            Gen2,
        }
        struct ReplacingEngine {
            db: crate::db::Db,
            replacement: Option<crate::db::Db>,
            phase: Phase,
        }
        impl Engine for ReplacingEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                Some(self.db.opener())
            }
            fn checkpoint(reader: &mut crate::db::Db) -> anyhow::Result<Checkpointed> {
                reader.checkpoint()
            }
            fn uncopied(reader: &mut crate::db::Db) -> anyhow::Result<Option<Checkpointed>> {
                let mut marker = String::new();
                reader.query("SELECT v FROM marker", [], |row| {
                    marker = row.get::<String>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
                    Ok(false)
                })?;
                let pages = reader.cache_pages()?;
                if let Some(tx) = locked(&REPLACE_CP).as_ref() {
                    let _ = tx.send((marker, pages));
                }
                Ok(Some(reader.uncopied()))
            }
            fn upkeep(&mut self, _quiet: bool) -> anyhow::Result<Upkept> {
                match self.phase {
                    Phase::Gen1 | Phase::Gen2 => Ok(Upkept::default()),
                    Phase::ReleaseNow => {
                        self.phase = Phase::SwapAndAgain;
                        Ok(Upkept {
                            again_in: Some(Duration::ZERO),
                            readers: ForReaders::Release,
                        })
                    }
                    Phase::SwapAndAgain => {
                        if let Some(next) = self.replacement.take() {
                            self.db = next;
                        }
                        self.phase = Phase::Gen2;
                        Ok(Upkept {
                            again_in: None,
                            readers: ForReaders::Again,
                        })
                    }
                }
            }
        }

        let (tx, rx) = mpsc::channel();
        *locked(&REPLACE_CP) = Some(tx);
        let cap = 2usize;
        let store = Store::start(
            ReplacingEngine {
                db: gen1,
                replacement: Some(gen2),
                phase: Phase::Gen1,
            },
            Config {
                readers: cap,
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            },
        )
        .unwrap();
        assert_eq!(store.readers(), cap);

        // Confirm gen1 reader is shared (200 pages) and reads 'gen1'.
        let (m1, p1) = store
            .read_committed(
                far,
                |r| {
                    let mut m = String::new();
                    r.query("SELECT v FROM marker", [], |row| {
                        m = row.get::<String>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
                        Ok(false)
                    })?;
                    Ok((m, r.cache_pages()?))
                },
                |_| Err(anyhow::anyhow!("expected read on reader pool, not writer")),
            )
            .unwrap();
        assert_eq!(m1, "gen1");
        assert_eq!(p1, crate::db::SHARED_READER_PAGES);

        // Trigger Release on turn 1, then Swap + Again on turn 2.
        store
            .run(far, |e| {
                e.phase = Phase::ReleaseNow;
                Ok(())
            })
            .unwrap();
        // Second turn runs upkeep after Release has completed, swapping to gen2 and returning Again.
        store.run(far, |_| Ok(())).unwrap();
        // Wait until writer completes the upkeep after turn 2 by running one more turn.
        store
            .run(far, |e| {
                assert!(matches!(e.phase, Phase::Gen2));
                Ok(())
            })
            .unwrap();

        assert_eq!(
            store.readers(),
            cap,
            "explicit Config::readers cap must stay {cap} across ForReaders::Release -> Again"
        );

        // Replacement ordinary readers read 'gen2' and keep READER_PAGES (2,000).
        let (m2, p2) = store
            .read_committed(
                far,
                |r| {
                    let mut m = String::new();
                    r.query("SELECT v FROM marker", [], |row| {
                        m = row.get::<String>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
                        Ok(false)
                    })?;
                    Ok((m, r.cache_pages()?))
                },
                |_| Err(anyhow::anyhow!("expected read on reader pool, not writer")),
            )
            .unwrap();
        assert_eq!(m2, "gen2");
        assert_eq!(p2, crate::db::READER_PAGES);

        // Verify actual concurrency enforcement on the replacement file: 2 concurrent readers
        // hold both slots while a 3rd times out with `Refused::Timeout`.
        std::thread::scope(|s| {
            let mut entered_rxs = Vec::with_capacity(cap);
            let mut release_txs = Vec::with_capacity(cap);
            let mut handles = Vec::with_capacity(cap);
            for _ in 0..cap {
                let (entered_tx, entered_rx) = mpsc::channel::<()>();
                let (release_tx, release_rx) = mpsc::channel::<()>();
                entered_rxs.push(entered_rx);
                release_txs.push(release_tx);
                let st = &store;
                handles.push(s.spawn(move || {
                    let (m, p) = st.read_committed(
                        far,
                        |r| {
                            let mut m = String::new();
                            r.query("SELECT v FROM marker", [], |row| {
                                m = row.get::<String>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
                                Ok(false)
                            })?;
                            let p = r.cache_pages()?;
                            let _ = entered_tx.send(());
                            let _ = release_rx.recv();
                            Ok((m, p))
                        },
                        |_| Err(anyhow::anyhow!("expected read on reader pool, not writer")),
                    )?;
                    anyhow::ensure!(m == "gen2", "expected marker 'gen2', got {m:?}");
                    anyhow::ensure!(
                        p == crate::db::READER_PAGES,
                        "expected READER_PAGES ({}), got {p}",
                        crate::db::READER_PAGES
                    );
                    Ok::<(), anyhow::Error>(())
                }));
            }
            let all_entered = entered_rxs.into_iter().all(|rx| rx.recv().is_ok());
            let third = if all_entered {
                Some(store.read_committed(
                    Instant::now() + Duration::from_millis(50),
                    |_| Ok(()),
                    |_| Ok(()),
                ))
            } else {
                None
            };
            drop(release_txs);
            for handle in handles {
                handle.join().unwrap().unwrap();
            }
            let err = third
                .expect("all replacement readers must enter before probing third checkout")
                .expect_err("3rd concurrent reader must be refused under cap=2");
            assert_eq!(err.downcast_ref::<Refused>(), Some(&Refused::Timeout));
        });

        // Replacement checkpointer runs on 'gen2' and keeps CHECKPOINTER_PAGES (200).
        let deadline = Instant::now() + Duration::from_secs(10);
        let gen2_cp_pages = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let (marker, pages) = rx
                .recv_timeout(remaining)
                .expect("replacement checkpointer did not report gen2 before deadline");
            if marker == "gen2" {
                break pages;
            }
        };
        assert_eq!(
            gen2_cp_pages, min_pages,
            "replacement checkpointer must use CHECKPOINTER_PAGES ({min_pages}), got {gen2_cp_pages}"
        );
        *locked(&REPLACE_CP) = None;
        drop(store);
    }

    /// W3E-3b R4/R5 (rev-w3e3b-r3-codex P2 Blocker, rev-w3e3b-r4-codex P4 `no-shared-writes`):
    /// explicit `Config { readers: 0, .. }` is honored verbatim across `Store::start`,
    /// `Store::start_with`, and explicit `ReadCheckout::Pool`/`ReadCheckout::Slots` injection
    /// without mutating the process-wide checkout default: `store.readers() == 0`, `on_reader`
    /// returns `None` immediately without opening ordinary readers, `read`/`read_committed` fall
    /// back to the writer, and the dedicated checkpointer continues running independently.
    #[test]
    fn w3e3b_r4_explicit_zero_readers_honored_across_constructors_and_checkouts_with_independent_checkpointer()
     {
        static ZERO_CP: Mutex<Option<mpsc::Sender<i64>>> = Mutex::new(None);
        struct ZeroReadersEngine {
            db: crate::db::Db,
            opens: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Engine for ZeroReadersEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let open = self.db.opener();
                let opens = Arc::clone(&self.opens);
                Some(Arc::new(move || {
                    opens.fetch_add(1, Ordering::SeqCst);
                    open()
                }))
            }
            fn checkpoint(reader: &mut crate::db::Db) -> anyhow::Result<Checkpointed> {
                reader.checkpoint()
            }
            fn uncopied(reader: &mut crate::db::Db) -> anyhow::Result<Option<Checkpointed>> {
                let pages = reader.cache_pages()?;
                if let Some(tx) = locked(&ZERO_CP).take() {
                    let _ = tx.send(pages);
                }
                Ok(Some(reader.uncopied()))
            }
        }

        enum StartKind {
            DefaultStart,
            DefaultStartWith,
            Injected(ReadCheckout),
        }

        let cases = [
            ("default/start", "default-start", StartKind::DefaultStart),
            (
                "default/start_with",
                "default-start_with",
                StartKind::DefaultStartWith,
            ),
            (
                "Pool/start_with_checkout",
                "pool-injected",
                StartKind::Injected(ReadCheckout::Pool),
            ),
            (
                "Slots/start_with_checkout",
                "slots-injected",
                StartKind::Injected(ReadCheckout::Slots),
            ),
        ];

        let dir = tempfile::tempdir().unwrap();
        let far = Instant::now() + Duration::from_secs(10);
        for (label, file_tag, kind) in cases {
            let path = dir.path().join(format!("zero-{file_tag}.db"));
            let db = crate::db::Db::open_sharing(&path, &crate::db::Sharing::Off).unwrap();
            db.exec("CREATE TABLE v (n INTEGER PRIMARY KEY); INSERT INTO v VALUES (37)")
                .unwrap();

            let (cp_tx, cp_rx) = mpsc::channel();
            *locked(&ZERO_CP) = Some(cp_tx);
            let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let engine = ZeroReadersEngine {
                db,
                opens: Arc::clone(&opens),
            };
            let config = Config {
                readers: 0,
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            };
            let (store, expected_checkout) = match kind {
                StartKind::DefaultStart => (
                    Store::start(engine, config).unwrap(),
                    ReadCheckout::process_default(),
                ),
                StartKind::DefaultStartWith => (
                    Store::start_with(engine, config, None).unwrap(),
                    ReadCheckout::process_default(),
                ),
                StartKind::Injected(checkout) => (
                    Store::start_with_checkout(engine, config, None, checkout).unwrap(),
                    checkout,
                ),
            };

            assert_eq!(
                store.readers.slots.is_some(),
                expected_checkout == ReadCheckout::Slots,
                "{label}: store checkout mode must match {expected_checkout:?}"
            );
            assert_eq!(store.readers(), 0, "{label}: store.readers() must report 0");

            let on_reader = store.on_reader(far, |r| {
                let mut n = None;
                r.query("SELECT n FROM v", [], |row| {
                    n = Some(row.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?);
                    Ok(false)
                })?;
                Ok(n)
            });
            assert!(
                on_reader.is_none(),
                "{label}: on_reader must return None when readers == 0, got {on_reader:?}"
            );

            let via_read = store
                .read(
                    None,
                    far,
                    |_| {
                        Err(anyhow::anyhow!(
                            "ordinary reader must not run under readers == 0"
                        ))
                    },
                    |e| {
                        let mut n = 0i64;
                        e.db.query("SELECT n FROM v", [], |row| {
                            n = row.get::<i64>(0).map_err(|err| anyhow::anyhow!("{err}"))?;
                            Ok(false)
                        })?;
                        Ok(n)
                    },
                )
                .unwrap();
            assert_eq!(via_read, 37, "{label}: read must fall back to writer");

            let via_read_committed = store
                .read_committed(
                    far,
                    |_| {
                        Err(anyhow::anyhow!(
                            "ordinary reader must not run under readers == 0"
                        ))
                    },
                    |e| {
                        let mut n = 0i64;
                        e.db.query("SELECT n FROM v", [], |row| {
                            n = row.get::<i64>(0).map_err(|err| anyhow::anyhow!("{err}"))?;
                            Ok(false)
                        })?;
                        Ok(n)
                    },
                )
                .unwrap();
            assert_eq!(
                via_read_committed, 37,
                "{label}: read_committed must fall back to writer"
            );

            let cp_pages = cp_rx
                .recv_timeout(far.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|e| {
                    panic!("{label}: dedicated checkpointer did not run under readers == 0: {e}")
                });
            assert_eq!(
                cp_pages,
                crate::db::CHECKPOINTER_PAGES,
                "{label}: dedicated checkpointer must keep CHECKPOINTER_PAGES"
            );
            assert_eq!(
                opens.load(Ordering::SeqCst),
                1,
                "{label}: opener must be called only once (for checkpointer), never for ordinary readers"
            );

            *locked(&ZERO_CP) = None;
            drop(store);
        }
    }

    /// W3E-3b R4 (rev-w3e3b-r3-codex P3 `resize-error`, `no-hidden-flow-control`):
    /// a post-opener checkpointer `keep_pages(CHECKPOINTER_PAGES)` failure in `open_checkpointer`
    /// propagates to `Store::start` before publishing the opener and stops the writer through its
    /// `upkeep_failed` failure path during `ForReaders::Again`, while an `opener()` error itself
    /// preserves the existing best-effort `checkpointer_unopened` startup behavior.
    #[test]
    fn w3e3b_r4_checkpointer_resize_error_propagates_on_start_and_again() {
        let dir = tempfile::tempdir().unwrap();
        let far = Instant::now() + Duration::from_secs(10);

        let poisoned_hooks = || {
            let hooks = crate::backup::Hooks::new(
                Arc::new(|| panic!("injected local backup clock fault")),
                100,
            );
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = hooks.marks.committed(1, 1);
            }));
            assert!(panicked.is_err());
            assert!(hooks.marks.latest().is_err());
            hooks
        };

        // Control: verify the poisoned backup hooks cause `keep_pages(CHECKPOINTER_PAGES)` to fail.
        let hooks = poisoned_hooks();
        let start_db = crate::db::Db::open_sharing(
            &dir.path().join("start-resize-fail.db"),
            &crate::db::Sharing::Off,
        )
        .unwrap();
        start_db
            .exec("CREATE TABLE ids (id INTEGER PRIMARY KEY); INSERT INTO ids VALUES (1)")
            .unwrap();
        let mut candidate = start_db.opener()().unwrap();
        candidate.back_up(Arc::clone(&hooks));
        assert!(
            candidate.keep_pages(crate::db::CHECKPOINTER_PAGES).is_err(),
            "control: poisoned backup hooks must fail keep_pages(CHECKPOINTER_PAGES)"
        );
        drop(candidate);

        // Subcase A: `Store::start` must return `Err` when post-opener checkpointer resize fails.
        struct ResizeFailingEngine {
            db: crate::db::Db,
            hooks: Arc<crate::backup::Hooks>,
        }
        impl Engine for ResizeFailingEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let open = self.db.opener();
                let hooks = Arc::clone(&self.hooks);
                let first = AtomicBool::new(true);
                Some(Arc::new(move || {
                    let mut db = open()?;
                    if first.swap(false, Ordering::SeqCst) {
                        db.back_up(Arc::clone(&hooks));
                    }
                    Ok(db)
                }))
            }
        }
        let started = Store::start(
            ResizeFailingEngine {
                db: start_db,
                hooks: Arc::clone(&hooks),
            },
            Config {
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            },
        );
        assert!(
            started.is_err(),
            "Store::start must propagate checkpointer keep_pages failure instead of starting without a checkpointer"
        );

        // Subcase B (control): when `opener()` itself fails for the checkpointer, `Store::start`
        // preserves the existing best-effort `checkpointer_unopened` policy and ordinary reads work.
        let open_err_db = crate::db::Db::open_sharing(
            &dir.path().join("start-open-fail.db"),
            &crate::db::Sharing::Off,
        )
        .unwrap();
        open_err_db
            .exec("CREATE TABLE ids (id INTEGER PRIMARY KEY); INSERT INTO ids VALUES (7)")
            .unwrap();
        struct FirstOpenErrorEngine(crate::db::Db);
        impl Engine for FirstOpenErrorEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let open = self.0.opener();
                let first = AtomicBool::new(true);
                Some(Arc::new(move || {
                    if first.swap(false, Ordering::SeqCst) {
                        anyhow::bail!("injected checkpointer opener error");
                    }
                    open()
                }))
            }
        }
        let best_effort = Store::start(
            FirstOpenErrorEngine(open_err_db),
            Config {
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            },
        )
        .expect("best-effort opener failure must still start Store");
        let val = best_effort
            .on_reader(far, |r| {
                let mut n = 0i64;
                r.query("SELECT id FROM ids", [], |row| {
                    n = row.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?;
                    Ok(false)
                })?;
                Ok(n)
            })
            .expect("ordinary reader must be available after opener failure")
            .unwrap();
        assert_eq!(val, 7);
        drop(best_effort);

        // Subcase C: `ForReaders::Again` failing post-opener checkpointer resize must enter the
        // writer's `upkeep_failed` failure path without publishing the replacement opener.
        let gen1 = crate::db::Db::open_sharing(
            &dir.path().join("again-gen1.db"),
            &crate::db::Sharing::Off,
        )
        .unwrap();
        gen1.exec("CREATE TABLE m (v TEXT); INSERT INTO m VALUES ('gen1')")
            .unwrap();
        let gen2 = crate::db::Db::open_sharing(
            &dir.path().join("again-gen2.db"),
            &crate::db::Sharing::Off,
        )
        .unwrap();
        gen2.exec("CREATE TABLE m (v TEXT); INSERT INTO m VALUES ('gen2')")
            .unwrap();

        enum AgainPhase {
            Idle,
            ReleaseNow,
            AwaitSwap,
            SwapAndAgain,
            Done,
        }
        struct AgainResizeFailEngine {
            db: crate::db::Db,
            replacement: Option<crate::db::Db>,
            hooks: Arc<crate::backup::Hooks>,
            fail_next_checkpointer_resize: bool,
            phase: AgainPhase,
        }
        impl Engine for AgainResizeFailEngine {
            type Row = String;
            type Reader = crate::db::Db;
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<crate::db::Db>> {
                let open = self.db.opener();
                let hooks = Arc::clone(&self.hooks);
                let poison_first = self.fail_next_checkpointer_resize;
                let first = AtomicBool::new(true);
                Some(Arc::new(move || {
                    let mut db = open()?;
                    if poison_first && first.swap(false, Ordering::SeqCst) {
                        db.back_up(Arc::clone(&hooks));
                    }
                    Ok(db)
                }))
            }
            fn upkeep(&mut self, _quiet: bool) -> anyhow::Result<Upkept> {
                match self.phase {
                    AgainPhase::Idle | AgainPhase::AwaitSwap | AgainPhase::Done => {
                        Ok(Upkept::default())
                    }
                    AgainPhase::ReleaseNow => {
                        self.phase = AgainPhase::AwaitSwap;
                        Ok(Upkept {
                            again_in: None,
                            readers: ForReaders::Release,
                        })
                    }
                    AgainPhase::SwapAndAgain => {
                        if let Some(next) = self.replacement.take() {
                            self.db = next;
                        }
                        self.fail_next_checkpointer_resize = true;
                        self.phase = AgainPhase::Done;
                        Ok(Upkept {
                            again_in: None,
                            readers: ForReaders::Again,
                        })
                    }
                }
            }
        }
        let store = Store::start(
            AgainResizeFailEngine {
                db: gen1,
                replacement: Some(gen2),
                hooks,
                fail_next_checkpointer_resize: false,
                phase: AgainPhase::Idle,
            },
            Config {
                readers: 2,
                checkpoint_every: Duration::from_millis(5),
                ..Config::default()
            },
        )
        .unwrap();

        // Turn 1: release gen1 readers cleanly.
        store
            .run(far, |e| {
                e.phase = AgainPhase::ReleaseNow;
                Ok(())
            })
            .unwrap();
        // Turn 2: schedule swap + `ForReaders::Again` (upkeep runs right after this turn).
        store
            .run(far, |e| {
                e.phase = AgainPhase::SwapAndAgain;
                Ok(())
            })
            .unwrap();
        // Turn 3: writer must have stopped via its `upkeep_failed` failure path, and the
        // replacement opener must never have been published.
        let run_err = store
            .run(far, |_| Ok(()))
            .expect_err("writer must stop when ForReaders::Again checkpointer resize fails");
        assert_eq!(
            run_err.downcast_ref::<Refused>(),
            Some(&Refused::Stopped),
            "expected Refused::Stopped after Again checkpointer resize failure, got {run_err:?}"
        );
        assert!(
            store.on_reader(far, |_| Ok(())).is_none(),
            "replacement opener must not be published after Again checkpointer resize failure"
        );
    }

    /// W3E-3b R5 (rev-w3e3b-r4-codex P2 Blocker, `no-hidden-config`):
    /// an engine exposing `Engine::checkpointer_opener()` without `Engine::opener()` still runs
    /// background WAL checkpointing on both startup (generation 1) and after
    /// `ForReaders::Release` -> `ForReaders::Again` (generation 2), across both `readers: 0` and
    /// `readers > 0`, as well as when transitioning from both openers (gen 1) to dedicated-only
    /// (gen 2), and preserves best-effort `checkpointer_unopened` fallback on opener error.
    #[test]
    fn w3e3b_r5_dedicated_only_checkpointer_runs_on_start_and_again_across_reader_caps() {
        struct CheckReader {
            db: crate::db::Db,
            generation: usize,
            observed: mpsc::Sender<(usize, i64, Checkpointed)>,
        }

        struct DedicatedEngine {
            db: crate::db::Db,
            replacement: Option<crate::db::Db>,
            generation: usize,
            offer_ordinary: bool,
            fail_dedicated_open: bool,
            next_readers: ForReaders,
            ordinary_opens: Arc<std::sync::atomic::AtomicUsize>,
            dedicated_opens: Arc<std::sync::atomic::AtomicUsize>,
            observed: mpsc::Sender<(usize, i64, Checkpointed)>,
        }

        fn read_marker(db: &crate::db::Db) -> anyhow::Result<i64> {
            let mut val = None;
            db.query("SELECT v FROM marker", [], |row| {
                val = Some(row.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?);
                Ok(false)
            })?;
            val.ok_or_else(|| anyhow::anyhow!("expected one marker row"))
        }

        impl Engine for DedicatedEngine {
            type Row = String;
            type Reader = CheckReader;

            fn key(row: &String) -> &str {
                row.as_str()
            }

            fn row_bytes(row: &String) -> usize {
                row.len()
            }

            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                Ok(rows.len())
            }

            fn opener(&self) -> Option<Opener<CheckReader>> {
                if !self.offer_ordinary {
                    return None;
                }
                let open = self.db.opener();
                let opens = Arc::clone(&self.ordinary_opens);
                let observed = self.observed.clone();
                let generation = self.generation;
                Some(Arc::new(move || {
                    let db = open()?;
                    opens.fetch_add(1, Ordering::SeqCst);
                    Ok(CheckReader {
                        db,
                        generation,
                        observed: observed.clone(),
                    })
                }))
            }

            fn checkpointer_opener(&self) -> Option<Opener<CheckReader>> {
                let open = self.db.checkpointer_opener();
                let opens = Arc::clone(&self.dedicated_opens);
                let observed = self.observed.clone();
                let generation = self.generation;
                let fail = self.fail_dedicated_open;
                Some(Arc::new(move || {
                    opens.fetch_add(1, Ordering::SeqCst);
                    if fail {
                        anyhow::bail!("injected dedicated checkpointer opener error");
                    }
                    let db = open()?;
                    Ok(CheckReader {
                        db,
                        generation,
                        observed: observed.clone(),
                    })
                }))
            }

            fn checkpoint(reader: &mut CheckReader) -> anyhow::Result<Checkpointed> {
                let copied = reader.db.checkpoint()?;
                let pages = reader.db.cache_pages()?;
                let _ = reader.observed.send((reader.generation, pages, copied));
                Ok(copied)
            }

            fn upkeep(&mut self, _quiet: bool) -> anyhow::Result<Upkept> {
                Ok(Upkept {
                    again_in: None,
                    readers: std::mem::take(&mut self.next_readers),
                })
            }
        }

        let make_flushed_db = |path: &std::path::Path, value: i64| -> crate::db::Db {
            let db = crate::db::Db::open_sharing(path, &crate::db::Sharing::Off).unwrap();
            db.exec(&format!(
                "CREATE TABLE marker (v INTEGER PRIMARY KEY); INSERT INTO marker VALUES ({value})"
            ))
            .unwrap();
            db.flusher()().unwrap();
            let before = db.uncopied();
            assert!(
                before.left > 0,
                "fixture {path:?} must have flushed uncopied WAL frames before Store::start"
            );
            db
        };

        let wait_for_copied = |rx: &mpsc::Receiver<(usize, i64, Checkpointed)>,
                               want_gen: usize,
                               deadline: Instant,
                               label: &str|
         -> i64 {
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                let (gen_seen, pages, copied) = rx.recv_timeout(left).unwrap_or_else(|e| {
                    panic!(
                        "{label}: dedicated checkpointer gen {want_gen} did not copy flushed WAL before deadline: {e}"
                    )
                });
                if gen_seen == want_gen && copied.left == 0 {
                    return pages;
                }
            }
        };

        let dir = tempfile::tempdir().unwrap();
        let far = Instant::now() + Duration::from_secs(10);

        // Subcases A & B: dedicated-only (`opener() -> None`, `checkpointer_opener() -> Some`)
        // across both `readers: 0` and `readers: 2`, on startup (gen 1) and after
        // `ForReaders::Release` -> `ForReaders::Again` (gen 2).
        for readers_cap in [0usize, 2usize] {
            let label = format!("dedicated-only/readers={readers_cap}");
            let gen1 = make_flushed_db(&dir.path().join(format!("ded-r{readers_cap}-gen1.db")), 37);
            let gen2 = make_flushed_db(&dir.path().join(format!("ded-r{readers_cap}-gen2.db")), 73);
            let ordinary_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let dedicated_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (tx, rx) = mpsc::channel();
            let store = Store::start(
                DedicatedEngine {
                    db: gen1,
                    replacement: Some(gen2),
                    generation: 1,
                    offer_ordinary: false,
                    fail_dedicated_open: false,
                    next_readers: ForReaders::Keep,
                    ordinary_opens: Arc::clone(&ordinary_opens),
                    dedicated_opens: Arc::clone(&dedicated_opens),
                    observed: tx,
                },
                Config {
                    readers: readers_cap,
                    checkpoint_every: Duration::from_millis(5),
                    ..Config::default()
                },
            )
            .unwrap();

            assert_eq!(store.readers(), readers_cap, "{label}: readers() cap");
            assert_eq!(
                dedicated_opens.load(Ordering::SeqCst),
                1,
                "{label}: startup must invoke checkpointer_opener() even when opener() is None"
            );
            assert!(
                store.on_reader(far, |r| read_marker(&r.db)).is_none(),
                "{label}: on_reader must return None when opener() is None"
            );
            let val1 = store
                .read_committed(
                    far,
                    |_| Err(anyhow::anyhow!("ordinary reader must not run")),
                    |e| read_marker(&e.db),
                )
                .unwrap();
            assert_eq!(val1, 37, "{label}: gen1 writer read");

            let cp_pages_1 = wait_for_copied(&rx, 1, far, &label);
            assert_eq!(
                cp_pages_1,
                crate::db::CHECKPOINTER_PAGES,
                "{label}: gen1 checkpointer cache_pages"
            );
            let uncopied_1 = store.run(far, |e| Ok(e.db.uncopied())).unwrap();
            assert_eq!(
                uncopied_1.left, 0,
                "{label}: gen1 flushed WAL frames must be copied by background checkpointer"
            );

            // Replace file: `ForReaders::Release` then swap to gen2 + `ForReaders::Again`.
            store
                .run(far, |e| {
                    e.next_readers = ForReaders::Release;
                    Ok(())
                })
                .unwrap();
            store
                .run(far, |e| {
                    e.db = e.replacement.take().expect("gen2 replacement db");
                    e.generation = 2;
                    e.next_readers = ForReaders::Again;
                    Ok(())
                })
                .unwrap();
            let val2 = store.run(far, |e| read_marker(&e.db)).unwrap();
            assert_eq!(val2, 73, "{label}: gen2 writer read");
            assert_eq!(
                dedicated_opens.load(Ordering::SeqCst),
                2,
                "{label}: ForReaders::Again must invoke checkpointer_opener() for generation 2"
            );
            assert!(
                store.on_reader(far, |r| read_marker(&r.db)).is_none(),
                "{label}: gen2 on_reader must remain None"
            );

            let cp_pages_2 = wait_for_copied(&rx, 2, far, &label);
            assert_eq!(
                cp_pages_2,
                crate::db::CHECKPOINTER_PAGES,
                "{label}: gen2 checkpointer cache_pages"
            );
            let uncopied_2 = store.run(far, |e| Ok(e.db.uncopied())).unwrap();
            assert_eq!(
                uncopied_2.left, 0,
                "{label}: gen2 flushed WAL frames must be copied by background checkpointer"
            );
            assert_eq!(
                ordinary_opens.load(Ordering::SeqCst),
                0,
                "{label}: ordinary opener must never be invoked"
            );
            drop(store);
        }

        // Subcase C: gen 1 offers both openers (`readers: 2`), then gen 2 switches to
        // dedicated-only (`opener() -> None`, `checkpointer_opener() -> Some`).
        {
            let label = "both-to-dedicated-only/readers=2";
            let gen1 = make_flushed_db(&dir.path().join("switch-gen1.db"), 37);
            let gen2 = make_flushed_db(&dir.path().join("switch-gen2.db"), 73);
            let ordinary_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let dedicated_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (tx, rx) = mpsc::channel();
            let store = Store::start(
                DedicatedEngine {
                    db: gen1,
                    replacement: Some(gen2),
                    generation: 1,
                    offer_ordinary: true,
                    fail_dedicated_open: false,
                    next_readers: ForReaders::Keep,
                    ordinary_opens: Arc::clone(&ordinary_opens),
                    dedicated_opens: Arc::clone(&dedicated_opens),
                    observed: tx,
                },
                Config {
                    readers: 2,
                    checkpoint_every: Duration::from_millis(5),
                    ..Config::default()
                },
            )
            .unwrap();

            let reader_val = store
                .on_reader(far, |r| read_marker(&r.db))
                .expect("gen1 ordinary reader must be active")
                .unwrap();
            assert_eq!(reader_val, 37, "{label}: gen1 ordinary read");
            assert_eq!(ordinary_opens.load(Ordering::SeqCst), 1);
            assert_eq!(
                wait_for_copied(&rx, 1, far, label),
                crate::db::CHECKPOINTER_PAGES
            );

            store
                .run(far, |e| {
                    e.next_readers = ForReaders::Release;
                    Ok(())
                })
                .unwrap();
            store
                .run(far, |e| {
                    e.db = e.replacement.take().expect("gen2 replacement db");
                    e.generation = 2;
                    e.offer_ordinary = false;
                    e.next_readers = ForReaders::Again;
                    Ok(())
                })
                .unwrap();
            let val2 = store
                .read_committed(
                    far,
                    |_| Err(anyhow::anyhow!("gen2 ordinary reader must not run")),
                    |e| read_marker(&e.db),
                )
                .unwrap();
            assert_eq!(val2, 73, "{label}: gen2 falls back to writer");
            assert!(
                store.on_reader(far, |r| read_marker(&r.db)).is_none(),
                "{label}: gen2 on_reader must return None after dropping ordinary opener"
            );
            assert_eq!(dedicated_opens.load(Ordering::SeqCst), 2);
            assert_eq!(
                wait_for_copied(&rx, 2, far, label),
                crate::db::CHECKPOINTER_PAGES
            );
            let uncopied_2 = store.run(far, |e| Ok(e.db.uncopied())).unwrap();
            assert_eq!(uncopied_2.left, 0, "{label}: gen2 flushed WAL copied");
            drop(store);
        }

        // Subcase D (control): dedicated-only opener error still starts Store best-effort
        // (`checkpointer_unopened`), leaving writer SQL usable.
        {
            let db = make_flushed_db(&dir.path().join("ded-err.db"), 91);
            let dedicated_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (tx, _rx) = mpsc::channel();
            let store = Store::start(
                DedicatedEngine {
                    db,
                    replacement: None,
                    generation: 1,
                    offer_ordinary: false,
                    fail_dedicated_open: true,
                    next_readers: ForReaders::Keep,
                    ordinary_opens: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                    dedicated_opens: Arc::clone(&dedicated_opens),
                    observed: tx,
                },
                Config {
                    readers: 0,
                    checkpoint_every: Duration::from_millis(5),
                    ..Config::default()
                },
            )
            .expect("dedicated-only opener error must preserve best-effort startup");
            assert_eq!(dedicated_opens.load(Ordering::SeqCst), 1);
            let val = store.run(far, |e| read_marker(&e.db)).unwrap();
            assert_eq!(val, 91);
            drop(store);
        }
    }

    /// W3E-3b R5 (rev-w3e3b-r4-codex P4, `no-shared-writes`):
    /// constructing stores with explicit `ReadCheckout::Pool` and `ReadCheckout::Slots` injection
    /// never mutates `ReadCheckout::process_default()` for concurrent threads.
    #[test]
    fn w3e3b_r5_injected_checkout_modes_do_not_mutate_process_default() {
        let baseline = ReadCheckout::process_default();
        if std::env::var_os("AMPHORA_READ_CHECKOUT").is_none() {
            assert_eq!(baseline, ReadCheckout::Slots);
        }
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let done = Arc::new(AtomicBool::new(false));
        let far = Instant::now() + Duration::from_secs(10);

        std::thread::scope(|s| {
            let mut builders = Vec::new();
            for checkout in [ReadCheckout::Pool, ReadCheckout::Slots] {
                let barrier = Arc::clone(&barrier);
                builders.push(s.spawn(move || {
                    barrier.wait();
                    for _ in 0..8 {
                        let kept = Arc::new(Mutex::new(Vec::new()));
                        let store = Store::start_with_checkout(
                            Kept(kept),
                            Config {
                                readers: 0,
                                ..Config::default()
                            },
                            None,
                            checkout,
                        )
                        .unwrap();
                        assert_eq!(store.readers(), 0);
                        assert_eq!(
                            store.readers.slots.is_some(),
                            checkout == ReadCheckout::Slots
                        );
                        assert!(store.on_reader(far, |_| Ok(())).is_none());
                        drop(store);
                    }
                }));
            }

            let mut observers = Vec::new();
            for _ in 0..2 {
                let barrier = Arc::clone(&barrier);
                let done = Arc::clone(&done);
                observers.push(s.spawn(move || {
                    barrier.wait();
                    while !done.load(Ordering::Acquire) {
                        assert_eq!(ReadCheckout::process_default(), baseline);
                        std::thread::yield_now();
                    }
                    assert_eq!(ReadCheckout::process_default(), baseline);
                }));
            }

            for builder in builders {
                builder.join().unwrap();
            }
            done.store(true, Ordering::Release);
            for observer in observers {
                observer.join().unwrap();
            }
        });
    }

    /// W4-A5 / Fix-A R2 (`no-picked-constants`): verifies `Config::default().commit_rows ==
    /// usize::MAX`, `adaptive_wave_count` across the exact closed-form 2-regime law (`apply >
    /// flush` double-buffered `k = 2` vs `apply <= flush` single-slot `k = 1` / multi-slot
    /// `floor(f/a)+1`, plus unmeasured/zero-slot/overflow guards), `wave_slice`, and
    /// `next_batch_fits`.
    #[test]
    fn w4a5_unit_adaptive_wave_count_and_wave_slice_cover_all_regimes_without_constants() {
        assert_eq!(Config::default().commit_rows, usize::MAX);

        let ms = Duration::from_millis;
        // Unmeasured, no flushers, or zero flush_concurrency -> k = 1.
        assert_eq!(adaptive_wave_count(Duration::ZERO, ms(10), 1, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), Duration::ZERO, 1, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(10), Duration::ZERO, 1, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(10), 0, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(10), 0, 0, 3), 1);
        assert_eq!(adaptive_wave_count(ms(10), ms(1), 0, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(10), 3, 0, 0), 1);
        assert_eq!(adaptive_wave_count(ms(10), ms(1), 3, 0, 0), 1);

        // CPU apply-bound (`apply_dur > flush_dur`, A > F): 2-wave double-buffered ping-pong
        // whenever `available_flush_slots >= 1`, returning 1 once all physical sync slots are busy
        // (`available_flush_slots == 0`) so returning half-cohorts drain intact.
        assert_eq!(adaptive_wave_count(ms(35), ms(4), 1, 0, 1), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 1, 0, 1), 2);
        assert_eq!(
            adaptive_wave_count(
                Duration::from_nanos(10_001),
                Duration::from_nanos(10_000),
                1,
                0,
                1
            ),
            2
        );
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 2, 0, 1), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 1, 0, 3), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 2, 0, 2), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 2, 1, 2), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 3, 0, 3), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 3, 2, 3), 2);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 1, 1, 1), 1);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 2, 1, 1), 1);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 1, 1, 3), 1);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 2, 2, 2), 1);
        assert_eq!(adaptive_wave_count(ms(12), ms(10), 3, 3, 3), 1);

        // Exact boundary (`apply_dur == flush_dur`, A <= F): `1` on a single slot (max(A, 2F) ==
        // A + F yields no throughput gain for a 2nd serial fsync), `2` on >= 2 independent slots.
        assert_eq!(adaptive_wave_count(ms(10), ms(10), 1, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(10), ms(10), 2, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(10), ms(10), 1, 0, 2), 1);
        assert_eq!(adaptive_wave_count(ms(10), ms(10), 2, 1, 2), 1);
        assert_eq!(adaptive_wave_count(ms(10), ms(10), 2, 0, 2), 2);
        assert_eq!(adaptive_wave_count(ms(10), ms(10), 3, 0, 3), 2);

        // Fsync-bound (`apply_dur < flush_dur`) on a single-handle serialized WAL
        // (`flush_concurrency == 1`) or single flusher (`total_flushers == 1`): ALWAYS returns 1
        // so an fsync-bound backlog never splits into two serial fsyncs.
        assert_eq!(adaptive_wave_count(ms(1), ms(2), 1, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(2), ms(3), 1, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 2, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 4, 0, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 2, 1, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 1, 1, 1), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 1, 0, 3), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 1, 1, 3), 1);

        // Fsync-bound multi-target backend (`total_flushers >= 2, flush_concurrency >= 2`): scales
        // as `floor(flush_dur / apply_dur) + 1`, clamped to `available_flush_slots` (returning 1
        // whenever `available_flush_slots <= 1`).
        assert_eq!(
            adaptive_wave_count(
                Duration::from_micros(1_000),
                Duration::from_micros(1_500),
                3,
                0,
                3
            ),
            2
        );
        assert_eq!(
            adaptive_wave_count(
                Duration::from_micros(1_000),
                Duration::from_micros(2_500),
                3,
                0,
                3
            ),
            3
        );
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 2, 0, 2), 2);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 2, 0, 4), 2);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 2, 1, 2), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 2, 2, 2), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 3, 0, 3), 3);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 3, 1, 3), 2);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 3, 2, 3), 1);
        assert_eq!(adaptive_wave_count(ms(1), ms(100), 3, 0, 2), 2);
        assert_eq!(
            adaptive_wave_count(Duration::from_nanos(1), Duration::MAX, 3, 0, 3),
            3
        );

        // `wave_slice`: balanced whole-message ceiling partitioning without overflow.
        assert_eq!(wave_slice(0, 2), (0, 0));
        assert_eq!(wave_slice(1, 2), (1, 0));
        assert_eq!(wave_slice(2, 2), (1, 1));
        assert_eq!(wave_slice(3, 2), (2, 1));
        assert_eq!(wave_slice(2, 4), (1, 1));
        let mut left = 10usize;
        let mut waves = 3usize;
        let mut plan = Vec::new();
        while left > 0 {
            let (take, rem) = wave_slice(left, waves);
            plan.push(take);
            left -= take;
            waves = rem.max(1);
        }
        assert_eq!(plan, vec![4, 3, 3]);
        assert_eq!(wave_slice(usize::MAX, 2), (usize::MAX / 2 + 1, 1));

        // `next_batch_fits`: empty commit admits any single whole batch; non-empty never exceeds cap.
        assert!(next_batch_fits(0, 700, 16));
        assert!(next_batch_fits(0, 5, 0));
        assert!(!next_batch_fits(1, 1, 0));
        assert!(next_batch_fits(2, 1, 3));
        assert!(!next_batch_fits(2, 2, 3));
        assert!(!next_batch_fits(usize::MAX, 1, usize::MAX));
    }

    /// Fix-A R2 (`no-picked-constants`): verifies `WriterInbox::should_coalesce` sleeps only when
    /// `last_flush_dur.is_zero() || last_apply_dur <= last_flush_dur` (preserving coalescing for
    /// unmeasured flushes and fsync-bound workloads) and returns `false` when
    /// `!last_flush_dur.is_zero() && last_apply_dur > last_flush_dur` so apply overlaps the
    /// in-flight flush.
    #[test]
    fn w4a5_fix_a_r2_unit_should_coalesce_respects_apply_vs_flush_regime() {
        let ms = Duration::from_millis;
        let mut inbox = WriterInbox::<Kept> {
            total_flushers: 1,
            active_flushers: 1,
            flush_concurrency: 1,
            ..WriterInbox::default()
        };

        // Unmeasured flush (`last_flush_dur == 0`): preserves coalescing even when apply > 0.
        assert!(inbox.should_coalesce(10, usize::MAX, false, false, false, Duration::ZERO));
        assert!(inbox.should_coalesce(10, usize::MAX, false, false, false, ms(35)));

        // Measured flush (`last_flush_dur == 5 ms`): fsync-bound (`apply <= flush`) coalesces;
        // CPU-apply-bound (`apply > flush`) returns false immediately.
        inbox.last_flush_dur = ms(5);
        assert!(inbox.should_coalesce(10, usize::MAX, false, false, false, Duration::ZERO));
        assert!(inbox.should_coalesce(10, usize::MAX, false, false, false, ms(4)));
        assert!(inbox.should_coalesce(10, usize::MAX, false, false, false, ms(5)));
        assert!(!inbox.should_coalesce(
            10,
            usize::MAX,
            false,
            false,
            false,
            ms(5) + Duration::from_nanos(1),
        ));
        assert!(!inbox.should_coalesce(10, usize::MAX, false, false, false, ms(35)));

        // Existing 6 invariants still suppress coalescing under fsync-bound timing (`1 ms <= 5 ms`).
        assert!(!inbox.should_coalesce(0, usize::MAX, false, false, false, ms(1)));
        assert!(!inbox.should_coalesce(10, 10, false, false, false, ms(1)));
        assert!(!inbox.should_coalesce(10, usize::MAX, true, false, false, ms(1)));
        assert!(!inbox.should_coalesce(10, usize::MAX, false, false, true, ms(1)));
        inbox.pending_queue_bytes = 64;
        assert!(!inbox.should_coalesce(10, usize::MAX, false, true, false, ms(1)));
        inbox.pending_queue_bytes = 0;
        assert!(inbox.should_coalesce(10, usize::MAX, false, true, false, ms(1)));
        inbox.disk_failed = true;
        assert!(!inbox.should_coalesce(10, usize::MAX, false, false, false, ms(1)));
        inbox.disk_failed = false;
        inbox.active_flushers = 0;
        assert!(!inbox.should_coalesce(10, usize::MAX, false, false, false, ms(1)));
    }

    /// Fix-A R2 (`tests-assert-behaviour`): on a single-slot apply-bound store (`apply > flush`
    /// -> `k = 2`), an untimed 1-row `reader_wait` commit with instant apply and slow flush (80 ms)
    /// must NOT poison adaptive timing into `k = 1` (verified deterministically by awaiting
    /// `reader_wait_keys` registration before releasing the writer).
    #[test]
    fn w4a5_fix_a_r2_unit_one_row_ryw_does_not_poison_apply_bound_timing() {
        struct TimedEngine {
            sizes: Arc<Mutex<Vec<usize>>>,
            flush_calls: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Engine for TimedEngine {
            type Row = String;
            type Reader = ();
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(_: &String) -> usize {
                0
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                let idx = {
                    let mut s = self.sizes.lock().unwrap();
                    s.push(rows.len());
                    s.len()
                };
                if idx == 1 {
                    let began = Instant::now();
                    while began.elapsed() < Duration::from_millis(25) {
                        std::thread::park_timeout(Duration::from_millis(1));
                    }
                }
                Ok(rows.len())
            }
            fn flusher(&self) -> Option<Flush> {
                let fc = Arc::clone(&self.flush_calls);
                Some(Box::new(move || {
                    let id = fc.fetch_add(1, Ordering::SeqCst) + 1;
                    if id == 2 {
                        let began = Instant::now();
                        while began.elapsed() < Duration::from_millis(80) {
                            std::thread::park_timeout(Duration::from_millis(2));
                        }
                    }
                    Ok(())
                }))
            }
        }

        let far = Instant::now() + Duration::from_secs(10);
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let flush_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let store = Store::start(
            TimedEngine {
                sizes: Arc::clone(&sizes),
                flush_calls,
            },
            Config {
                flushers: 1,
                ..Config::default()
            },
        )
        .unwrap();

        // Warmup: apply (~25 ms) >> flush (~0 ms) -> apply-bound (`k = 2`).
        let warm = store.put(vec!["w1".to_owned(), "w2".to_owned()]).unwrap();
        store.durable(&warm, far).unwrap();
        store.sync(far).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        // Hold writer so `committed(Some("ryw"))` registers `reader_wait_keys` deterministically
        // before the writer pops the 1-row `ryw` batch (`record_timing == false`).
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let job = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv().unwrap();
        let ryw = store.put(vec!["ryw".to_owned()]).unwrap();
        let s_ryw = store.clone();
        let reader = std::thread::spawn(move || s_ryw.committed(Some("ryw"), far));
        while !locked(&store.wake.inbox)
            .reader_wait_keys
            .contains_key("ryw")
        {
            std::thread::yield_now();
        }
        go_tx.send(()).unwrap();
        job.join().unwrap().unwrap();
        reader.join().unwrap().unwrap();
        store.durable(&ryw, far).unwrap();
        store.sync(far).unwrap();
        while store.counters().flushes < 2 {
            std::thread::yield_now();
        }

        // Post-RYW backlog of 10 batches MUST still split into `[5, 5]` (`k = 2`).
        let (held_tx2, held_rx2) = mpsc::channel::<()>();
        let (go_tx2, go_rx2) = mpsc::channel::<()>();
        let busy2 = store.clone();
        let job2 = std::thread::spawn(move || {
            busy2.run(far, move |_| {
                held_tx2.send(()).unwrap();
                go_rx2.recv().unwrap();
                Ok(())
            })
        });
        held_rx2.recv().unwrap();
        let mut last = None;
        for i in 0..10 {
            last = Some(store.put(vec![format!("p{i}")]).unwrap());
        }
        go_tx2.send(()).unwrap();
        job2.join().unwrap().unwrap();
        store.durable(last.as_ref().unwrap(), far).unwrap();
        store.sync(far).unwrap();

        let post: Vec<usize> = sizes.lock().unwrap()[2..].to_vec();
        assert_eq!(
            post,
            vec![5, 5],
            "untimed 1-row RYW commit with slow flush must not poison apply-bound single-slot timing out of k = 2"
        );
    }

    /// W4-A5 R2 P2 #3 & #6 + coalescing race (`data-structures-first`, `minimize-state-stores`):
    /// 1. Reader-key matching scales linearly O(N) (`256 -> 512` checks = 2x, not 4x) when a reader
    ///    waits on the last key of a burst, and re-evaluates cleanly when a new waiter arrives
    ///    while coalescing.
    /// 2. After draining a 4,096-put burst or `commit_rows = 1` burst, `inbox.msgs` releases its
    ///    backing capacity back to `0` and `queued_runs` returns to `0`.
    /// 3. Writes pushed while all flushers are busy (`active_flushers >= total_flushers`) stay one
    ///    commit even if the flush finishes before the writer moves them from `msgs` into `pending`.
    #[test]
    fn w4a5_r2_unit_linear_reader_key_checks_inbox_release_and_coalesced_arrival_flag() {
        struct SimpleEngine {
            sizes: Arc<Mutex<Vec<usize>>>,
            rows: Arc<Mutex<usize>>,
        }
        impl Engine for SimpleEngine {
            type Row = String;
            type Reader = ();
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(_: &String) -> usize {
                0
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                self.sizes.lock().unwrap().push(rows.len());
                *self.rows.lock().unwrap() += rows.len();
                Ok(rows.len())
            }
        }

        let far = Instant::now() + Duration::from_secs(10);

        // 1. Key-reader lookup work scales strictly O(N): doubling 256 -> 512 doubles lookups.
        let measure_key_checks = |n: usize| -> usize {
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let rows = Arc::new(Mutex::new(0usize));
            let store = Store::start(
                SimpleEngine {
                    sizes: Arc::clone(&sizes),
                    rows: Arc::clone(&rows),
                },
                Config::default(),
            )
            .unwrap();
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let job = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv().unwrap();
            for _ in 1..n {
                store.put(vec!["other".to_owned()]).unwrap();
            }
            store.put(vec!["needle".to_owned()]).unwrap();

            let reader_store = store.clone();
            let reader = std::thread::spawn(move || reader_store.committed(Some("needle"), far));
            while !locked(&store.wake.inbox)
                .reader_wait_keys
                .contains_key("needle")
            {
                std::thread::yield_now();
            }
            locked(&store.wake.inbox)
                .reader_key_checks
                .store(0, Ordering::Relaxed);
            go_tx.send(()).unwrap();
            job.join().unwrap().unwrap();
            reader.join().unwrap().unwrap();
            store.sync(far).unwrap();
            assert_eq!(*rows.lock().unwrap(), n);
            locked(&store.wake.inbox)
                .reader_key_checks
                .load(Ordering::Relaxed)
        };

        let checks_256 = measure_key_checks(256);
        let checks_512 = measure_key_checks(512);
        assert!(
            checks_256 >= 256,
            "reader registration must have been observed during drain: got {checks_256}"
        );
        assert!(
            checks_512 <= 3 * checks_256,
            "reader key checks grew super-linearly: 256->{checks_256}, 512->{checks_512}"
        );

        // 2. Draining a 4,096-put burst releases `inbox.msgs` capacity back to 0 and keeps
        //    `queued_runs == 0`.
        {
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let rows = Arc::new(Mutex::new(0usize));
            let store = Store::start(
                SimpleEngine {
                    sizes: Arc::clone(&sizes),
                    rows: Arc::clone(&rows),
                },
                Config::default(),
            )
            .unwrap();
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let job = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv().unwrap();
            for _ in 0..4_096 {
                store.put(vec!["burst".to_owned()]).unwrap();
            }
            assert!(locked(&store.wake.inbox).msgs.capacity() >= 4_096);
            go_tx.send(()).unwrap();
            job.join().unwrap().unwrap();
            store.sync(far).unwrap();
            assert_eq!(*rows.lock().unwrap(), 4_096);
            let inbox = locked(&store.wake.inbox);
            assert_eq!(inbox.queued_runs, 0);
            assert_eq!(
                inbox.msgs.capacity(),
                0,
                "drained inbox must release burst capacity back to 0"
            );
        }

        // 3. Writes pushed while all flushers are busy stay one commit even if the flush ends
        //    before the writer moves them from `msgs` into `pending` (tested on a 2-slot backend
        //    where `adaptive_wave_count` would otherwise split into 2 waves).
        {
            struct MultiSlotEngine {
                sizes: Arc<Mutex<Vec<usize>>>,
                rows: Arc<Mutex<usize>>,
                flush_calls: Arc<std::sync::atomic::AtomicUsize>,
            }
            impl Engine for MultiSlotEngine {
                type Row = String;
                type Reader = ();
                fn key(row: &String) -> &str {
                    row.as_str()
                }
                fn row_bytes(_: &String) -> usize {
                    0
                }
                fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                    self.sizes.lock().unwrap().push(rows.len());
                    *self.rows.lock().unwrap() += rows.len();
                    Ok(rows.len())
                }
                fn flusher(&self) -> Option<Flush> {
                    let fc = Arc::clone(&self.flush_calls);
                    Some(Box::new(move || {
                        if fc.fetch_add(1, Ordering::SeqCst) == 0 {
                            let began = Instant::now();
                            while began.elapsed() < Duration::from_millis(20) {
                                std::thread::park_timeout(Duration::from_millis(1));
                            }
                        }
                        Ok(())
                    }))
                }
                fn flush_concurrency(&self) -> usize {
                    2
                }
            }
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let rows = Arc::new(Mutex::new(0usize));
            let flush_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let store = Store::start(
                MultiSlotEngine {
                    sizes: Arc::clone(&sizes),
                    rows: Arc::clone(&rows),
                    flush_calls,
                },
                Config {
                    flushers: 2,
                    ..Config::default()
                },
            )
            .unwrap();
            // Warm up flush-bound timing.
            let seed = store.put(vec!["seed".to_owned()]).unwrap();
            store.durable(&seed, far).unwrap();
            while store.counters().flushes < 1 {
                std::thread::yield_now();
            }

            // Hold the writer so `pending` stays empty, simulate all flushers busy while 16 puts
            // arrive, then end the simulated flush before releasing the writer.
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let job = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv().unwrap();
            {
                let mut inbox = locked(&store.wake.inbox);
                inbox.active_flushers = inbox.total_flushers;
            }
            for i in 0..16 {
                store.put(vec![format!("c{i}")]).unwrap();
            }
            {
                let mut inbox = locked(&store.wake.inbox);
                inbox.active_flushers = 0;
            }
            go_tx.send(()).unwrap();
            job.join().unwrap().unwrap();
            store.sync(far).unwrap();

            let after: Vec<usize> = sizes.lock().unwrap()[1..].to_vec();
            assert_eq!(
                after,
                vec![16],
                "writes arriving while all flushers were busy must commit as one coalesced commit even if the flush ended before the writer popped them"
            );
        }

        // 4. Registering a new key waiter while a batch is already coalescing in `pending`
        //    increments `reader_wait_keys_gen`, triggers re-evaluation, and commits immediately.
        {
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let rows = Arc::new(Mutex::new(0usize));
            let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
            let g_flush = Arc::clone(&gate);
            let flush: Flush = Box::new(move || {
                let (m, cv) = &*g_flush;
                let mut s = m.lock().unwrap();
                if !s.0 {
                    s.0 = true;
                    cv.notify_all();
                    while !s.1 {
                        s = cv.wait(s).unwrap();
                    }
                }
                Ok(())
            });
            let store = Store::start_with(
                SimpleEngine {
                    sizes: Arc::clone(&sizes),
                    rows: Arc::clone(&rows),
                },
                Config::default(),
                Some(flush),
            )
            .unwrap();
            store.put(vec!["seed".to_owned()]).unwrap();
            {
                let (m, cv) = &*gate;
                let mut s = m.lock().unwrap();
                while !s.0 {
                    s = cv.wait(s).unwrap();
                }
            }
            // Park "parked_key" into `pending` while flush 1 is held.
            store.put(vec!["parked_key".to_owned()]).unwrap();
            while !locked(&store.wake.inbox).msgs.is_empty() {
                std::thread::yield_now();
            }
            assert_eq!(store.counters().commits, 1);

            // Key-scoped reader arrives AFTER "parked_key" was popped into `pending`: must bump
            // `reader_wait_keys_gen`, wake the writer, re-evaluate `batches`, and commit now.
            store.committed(Some("parked_key"), far).unwrap();
            assert_eq!(store.counters().commits, 2);

            {
                let (m, cv) = &*gate;
                m.lock().unwrap().1 = true;
                cv.notify_all();
            }
            store.sync(far).unwrap();
        }
    }

    /// W4-A5 (`event-driven`, `never-trade-functionality`): deterministic zero-sleep verification
    /// that (1) key-scoped `reader_wait_keys` yields immediately out of a large queued backlog
    /// without dragging unrelated queued messages into the commit, and (2) a queued `Msg::Run`
    /// barrier behind a backlog suppresses wave-splitting and commits all preceding rows in 1 shot.
    #[test]
    fn w4a5_unit_key_reader_and_msg_run_barriers_yield_deterministically_from_backlog() {
        struct CountingEngine {
            sizes: Arc<Mutex<Vec<usize>>>,
            rows: Arc<Mutex<Vec<String>>>,
        }
        impl Engine for CountingEngine {
            type Row = String;
            type Reader = Arc<Mutex<Vec<String>>>;

            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(row: &String) -> usize {
                row.len()
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                let began = Instant::now();
                self.sizes.lock().unwrap().push(rows.len());
                self.rows.lock().unwrap().extend(rows.iter().cloned());
                while began.elapsed().is_zero() {
                    std::hint::spin_loop();
                }
                Ok(rows.len())
            }
            fn opener(&self) -> Option<Opener<Self::Reader>> {
                let rows = Arc::clone(&self.rows);
                Some(Arc::new(move || Ok(Arc::clone(&rows))))
            }
        }

        let far = Instant::now() + Duration::from_secs(10);

        // Subcase 1: key-scoped `reader_wait` on `"hot"` amid `[other0, hot, cold0..cold19]` yields
        // immediately after popping `[other0, hot]` (2 rows, not 22).
        {
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let rows = Arc::new(Mutex::new(Vec::new()));
            let store = Store::start(
                CountingEngine {
                    sizes: Arc::clone(&sizes),
                    rows: Arc::clone(&rows),
                },
                Config::default(),
            )
            .unwrap();

            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let job = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv().unwrap();

            store.put(vec!["other0".to_owned()]).unwrap();
            store.put(vec!["hot".to_owned()]).unwrap();
            for i in 0..20 {
                store.put(vec![format!("cold{i}")]).unwrap();
            }

            let reader_store = store.clone();
            let reader = std::thread::spawn(move || reader_store.committed(Some("hot"), far));
            while !locked(&store.wake.inbox)
                .reader_wait_keys
                .contains_key("hot")
            {
                std::thread::yield_now();
            }
            go_tx.send(()).unwrap();
            job.join().unwrap().unwrap();
            reader.join().unwrap().unwrap();
            store.sync(far).unwrap();

            let observed = sizes.lock().unwrap().clone();
            assert_eq!(
                observed.first().copied(),
                Some(2),
                "key-scoped reader_wait must yield immediately after [other0, hot], got {observed:?}"
            );
            assert_eq!(rows.lock().unwrap().len(), 22);
        }

        // Subcase 2: queued `Msg::Run` barrier behind 10 `Msg::Rows` under flush-bound timing on a
        // 2-slot backend (where `adaptive_wave_count` would otherwise split into 2 waves)
        // suppresses wave-splitting and commits all 10 preceding rows in one commit before running.
        {
            struct ConcurrentCountingEngine {
                sizes: Arc<Mutex<Vec<usize>>>,
                rows: Arc<Mutex<Vec<String>>>,
                flush_calls: Arc<std::sync::atomic::AtomicUsize>,
            }
            impl Engine for ConcurrentCountingEngine {
                type Row = String;
                type Reader = Arc<Mutex<Vec<String>>>;

                fn key(row: &String) -> &str {
                    row.as_str()
                }
                fn row_bytes(row: &String) -> usize {
                    row.len()
                }
                fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                    let began = Instant::now();
                    self.sizes.lock().unwrap().push(rows.len());
                    self.rows.lock().unwrap().extend(rows.iter().cloned());
                    while began.elapsed().is_zero() {
                        std::hint::spin_loop();
                    }
                    Ok(rows.len())
                }
                fn flusher(&self) -> Option<Flush> {
                    let fc = Arc::clone(&self.flush_calls);
                    Some(Box::new(move || {
                        if fc.fetch_add(1, Ordering::SeqCst) == 0 {
                            let began = Instant::now();
                            while began.elapsed() < Duration::from_millis(15) {
                                std::thread::park_timeout(Duration::from_millis(1));
                            }
                        }
                        Ok(())
                    }))
                }
                fn flush_concurrency(&self) -> usize {
                    2
                }
                fn opener(&self) -> Option<Opener<Self::Reader>> {
                    let rows = Arc::clone(&self.rows);
                    Some(Arc::new(move || Ok(Arc::clone(&rows))))
                }
            }
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let rows = Arc::new(Mutex::new(Vec::new()));
            let flush_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let store = Store::start(
                ConcurrentCountingEngine {
                    sizes: Arc::clone(&sizes),
                    rows: Arc::clone(&rows),
                    flush_calls,
                },
                Config {
                    flushers: 2,
                    ..Config::default()
                },
            )
            .unwrap();

            // Warmup establishes `flush_dur (~15 ms) >> apply_dur (~0.01 ms)` -> flush-bound.
            let seed = store.put(vec!["seed".to_owned()]).unwrap();
            store.durable(&seed, far).unwrap();
            store.sync(far).unwrap();
            while store.counters().flushes < 1 {
                std::thread::yield_now();
            }

            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let job = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv().unwrap();

            for i in 0..10 {
                store.put(vec![format!("r{i}")]).unwrap();
            }
            let barrier_store = store.clone();
            let barrier = std::thread::spawn(move || {
                barrier_store.run(far, |e| Ok(e.rows.lock().unwrap().len()))
            });
            while locked(&store.wake.inbox).msgs.len() < 11 {
                std::thread::yield_now();
            }
            go_tx.send(()).unwrap();
            job.join().unwrap().unwrap();
            let seen = barrier.join().unwrap().unwrap();
            store.sync(far).unwrap();

            assert_eq!(seen, 11);
            let after: Vec<usize> = sizes.lock().unwrap()[1..].to_vec();
            assert_eq!(
                after,
                vec![10],
                "queued Msg::Run barrier must commit all 10 preceding rows in one shot without splitting"
            );
        }
    }

    /// W4-A5 R3 P4 #2 (`event-driven`, `no-picked-constants`): the notifier thread must wait
    /// directly on `Condvar::wait` and exit immediately on `Sends::stop()` without a 1-second
    /// timed-wait poll loop, while still delivering any committed callbacks awaiting durability.
    #[test]
    fn w4a5_r3_unit_notifier_wakes_immediately_on_stop_without_polling() {
        // Subcase 1: idle notifier parks once and wakes immediately on `Sends::stop()`.
        {
            let sends = Arc::new(Sends::default());
            let (done_tx, done_rx) = mpsc::channel();
            let (first_tx, first_rx) = mpsc::channel();
            let sends_thread = Arc::clone(&sends);
            let handle = std::thread::spawn(move || {
                notifier(&sends_thread);
                let _ = done_tx.send(());
            });

            let fate = Arc::new(Fate {
                state: AtomicU64::new(FAILED),
                then: Mutex::new(Some(Box::new(move |res| {
                    let _ = first_tx.send(res);
                }))),
            });
            sends.to_tell(std::iter::once((fate, Notice::Refused(Refused::Failed))));
            assert_eq!(
                first_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
                Err(Refused::Failed)
            );
            // Wait deterministically until notifier enters its condvar wait after the callback.
            {
                let mut notices = locked(&sends.notices);
                let deadline = Instant::now() + Duration::from_secs(2);
                while notices.waits == 0 {
                    let left = deadline.saturating_duration_since(Instant::now());
                    assert!(!left.is_zero(), "notifier never parked on sends.noticed");
                    notices = sends.notifier_parked.wait_timeout(notices, left).unwrap().0;
                }
            }
            let waits_before_stop = locked(&sends.notices).waits;
            sends.stop();
            assert_eq!(
                done_rx.recv_timeout(Duration::from_millis(250)),
                Ok(()),
                "notifier did not wake immediately on Sends::stop(); still stuck in timed poll"
            );
            handle.join().unwrap();
            assert_eq!(
                locked(&sends.notices).waits,
                waits_before_stop,
                "notifier must exit on the stop wake without re-entering wait"
            );
        }

        // Subcase 2: stopping while a committed callback awaits durability must keep notifier
        // alive until `made_durable` covers that commit, deliver `Ok(())`, and then exit.
        {
            let sends = Arc::new(Sends::default());
            let (done_tx, done_rx) = mpsc::channel();
            let (cb_tx, cb_rx) = mpsc::channel();
            let sends_thread = Arc::clone(&sends);
            let handle = std::thread::spawn(move || {
                notifier(&sends_thread);
                let _ = done_tx.send(());
            });

            let fate = Arc::new(Fate {
                state: AtomicU64::new(1),
                then: Mutex::new(Some(Box::new(move |res| {
                    let _ = cb_tx.send(res);
                }))),
            });
            sends.to_tell(std::iter::once((fate, Notice::Committed(1))));
            sends.stop();
            assert_eq!(
                done_rx.recv_timeout(Duration::from_millis(50)),
                Err(mpsc::RecvTimeoutError::Timeout),
                "notifier must wait for awaiting committed callback before exiting on stop"
            );
            sends.made_durable(Progress {
                batches: 1,
                commits: 1,
            });
            assert_eq!(cb_rx.recv_timeout(Duration::from_secs(2)).unwrap(), Ok(()));
            assert_eq!(done_rx.recv_timeout(Duration::from_millis(250)), Ok(()));
            handle.join().unwrap();
        }
    }

    /// W4-A5 R3 P2 #3 (`minimize-state-stores`): verifies `compact_deque` contracts backing
    /// storage geometrically without O(N^2) work as elements drain from the front and releases all
    /// capacity when emptied.
    #[test]
    fn w4a5_r3_unit_compact_deque_bounds_retained_backing_storage() {
        let mut deque: VecDeque<[u8; 4096]> = VecDeque::with_capacity(64);
        for i in 0..64u8 {
            deque.push_back([i; 4096]);
        }
        assert!(deque.capacity() >= 64);

        for remaining in (1..64usize).rev() {
            let _ = deque.pop_front();
            compact_deque(&mut deque);
            assert_eq!(deque.len(), remaining);
            assert!(
                deque.capacity() < remaining.saturating_mul(2).max(2),
                "retained backing capacity {} exceeded 2x live rows {}",
                deque.capacity(),
                remaining
            );
            // Contiguous prefix invariant: front-only popping never wraps the ring buffer.
            assert!(deque.as_slices().1.is_empty());
        }
        let _ = deque.pop_front();
        compact_deque(&mut deque);
        assert!(deque.is_empty());
        assert_eq!(deque.capacity(), 0);
    }

    /// Fix-A R3 (`no-shared-writes`, `tests-assert-behaviour`): `Flusher::Plain` must complete
    /// `exit_guard.end_flush(...)` and `meter.flushed(...)` BEFORE `sends.flush_settled(...)`
    /// wakes `Store::durable()`. Deterministically pauses the flusher on `sends.notices` inside
    /// `made_durable` (strictly after `sends.durable` wakes `durable()`) so any client waking from
    /// `durable()` observes `active_flushers == 0`, recorded `last_flush_dur > 0`, incremented
    /// `counters().flushes`, `coalesced == false` on immediate post-flush `put()`s, and a `[2, 2]`
    /// split once the writer drains.
    #[test]
    fn w4a5_fix_a_r3_unit_plain_flusher_ends_flush_before_waking_durable() {
        struct PlainOrderEngine {
            sizes: Arc<Mutex<Vec<usize>>>,
            flush_gate: Arc<(Mutex<(bool, bool)>, Condvar)>,
        }
        impl Engine for PlainOrderEngine {
            type Row = String;
            type Reader = ();
            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(_: &String) -> usize {
                0
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                let idx = {
                    let mut s = self.sizes.lock().unwrap();
                    s.push(rows.len());
                    s.len()
                };
                if idx == 1 {
                    let began = Instant::now();
                    while began.elapsed() < Duration::from_millis(25) {
                        std::thread::park_timeout(Duration::from_millis(1));
                    }
                }
                Ok(rows.len())
            }
            fn flusher(&self) -> Option<Flush> {
                let gate = Arc::clone(&self.flush_gate);
                Some(Box::new(move || {
                    let (m, cv) = &*gate;
                    let mut s = m.lock().unwrap();
                    if !s.0 {
                        s.0 = true;
                        cv.notify_all();
                        while !s.1 {
                            s = cv.wait(s).unwrap();
                        }
                    }
                    drop(s);
                    let began = Instant::now();
                    while began.elapsed() < Duration::from_millis(2) {
                        std::thread::park_timeout(Duration::from_millis(1));
                    }
                    Ok(())
                }))
            }
        }

        let far = Instant::now() + Duration::from_secs(10);
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let flush_gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let store = Store::start(
            PlainOrderEngine {
                sizes: Arc::clone(&sizes),
                flush_gate: Arc::clone(&flush_gate),
            },
            Config {
                flushers: 1,
                ..Config::default()
            },
        )
        .unwrap();

        let seed = store.put(vec!["seed".to_owned()]).unwrap();
        {
            let (m, cv) = &*flush_gate;
            let mut s = m.lock().unwrap();
            while !s.0 {
                s = cv.wait(s).unwrap();
            }
        }

        // Hold writer so post-flush puts accumulate in `inbox.msgs` for inspection before drain.
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let job = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv().unwrap();

        // Pause the flusher inside `Sends::made_durable` right after `sends.durable` wakes
        // `durable(&seed)` by holding `sends.notices` (notifier is parked in `Condvar::wait`).
        let notices_guard = locked(&store.sends.notices);
        {
            let (m, cv) = &*flush_gate;
            m.lock().unwrap().1 = true;
            cv.notify_all();
        }
        store.durable(&seed, far).unwrap();

        let (active_after_durable, last_flush_after_durable) = {
            let inbox = locked(&store.wake.inbox);
            (inbox.active_flushers, inbox.last_flush_dur)
        };
        let flushes_after_durable = store.counters().flushes;

        let mut last = None;
        for i in 0..4 {
            last = Some(store.put(vec![format!("post{i}")]).unwrap());
        }
        let coalesced_flags: Vec<bool> = locked(&store.wake.inbox)
            .msgs
            .iter()
            .filter_map(|m| match m {
                Msg::Rows { coalesced, .. } => Some(*coalesced),
                Msg::Run(_) => None,
            })
            .collect();

        // Release `notices_guard` before asserting so the flusher never stalls on test failure.
        drop(notices_guard);
        go_tx.send(()).unwrap();
        job.join().unwrap().unwrap();
        store.durable(last.as_ref().unwrap(), far).unwrap();
        store.sync(far).unwrap();

        assert_eq!(
            active_after_durable, 0,
            "Flusher::Plain must decrement active_flushers via end_flush before waking durable()"
        );
        assert!(
            !last_flush_after_durable.is_zero(),
            "Flusher::Plain must publish last_flush_dur before waking durable()"
        );
        assert_eq!(
            flushes_after_durable, 1,
            "Flusher::Plain must increment meter.flushes before waking durable()"
        );
        assert_eq!(
            coalesced_flags,
            vec![false, false, false, false],
            "post-flush puts after durable() must not be stamped coalesced=true"
        );
        let post: Vec<usize> = sizes.lock().unwrap()[1..].to_vec();
        assert_eq!(
            post,
            vec![2, 2],
            "post-flush 4-batch backlog must split into [2, 2] without false coalesced suppression"
        );
    }

    /// Fix-A R3 (`data-structures-first`, `no-implicit-states`, `no-picked-constants`): verifies
    /// `ApplyTiming` across single-batch race immunity, half-wave `F < A <= 2F` cohort
    /// accumulation, exact 2-point affine prediction (linear, sublinear, constant-sleep, and
    /// proportional fallback), cold-start non-extrapolation, `finish_in_flight` abort isolation,
    /// workload-switch recovery, and `u128`/`Duration::MAX` overflow safety.
    #[test]
    fn w4a5_fix_a_r3_unit_apply_timing_preserves_cohort_across_single_batch_and_half_waves() {
        let us = Duration::from_micros;
        let ms = Duration::from_millis;

        // 1. Cold start & non-extrapolation when only `single_dur` has been observed.
        let mut t = ApplyTiming::default();
        assert_eq!(t.regime_apply_dur(), Duration::ZERO);
        assert_eq!(t.predict_cohort_apply(0), Duration::ZERO);
        assert_eq!(t.predict_cohort_apply(16), Duration::ZERO);

        t.record_turn(1, us(650), false);
        assert_eq!(t.regime_apply_dur(), us(650));
        assert_eq!(t.predict_cohort_apply(1), us(650));
        assert_eq!(t.predict_cohort_apply(16), us(650));
        assert_eq!(t.predict_cohort_apply(600), us(650));

        // 2. Proportional fallback when a multi-batch cohort lands before any 1-batch turn.
        let mut prop = ApplyTiming::default();
        prop.record_turn(4, ms(16), false);
        assert_eq!(prop.regime_apply_dur(), ms(16));
        assert_eq!(prop.predict_cohort_apply(0), Duration::ZERO);
        assert_eq!(prop.predict_cohort_apply(2), ms(8));
        assert_eq!(prop.predict_cohort_apply(4), ms(16));
        assert_eq!(prop.predict_cohort_apply(8), ms(32));

        // 3. Linear workload (`insert_batch_100`): 1-batch race immunity + half-wave accumulation.
        let mut linear = ApplyTiming::default();
        linear.record_turn(15, us(21_750), false);
        // Single-batch post-flush race (1.45 ms < 6.35 ms) updates `single_dur` ONLY.
        linear.record_turn(1, us(1_450), false);
        assert_eq!(linear.regime_apply_dur(), us(21_750));
        assert_eq!(linear.predict_cohort_apply(1), us(1_450));
        assert_eq!(linear.predict_cohort_apply(15), us(21_750));
        assert_eq!(linear.predict_cohort_apply(8), us(11_600));
        assert_eq!(linear.predict_cohort_apply(4), us(5_800));
        assert_eq!(linear.predict_cohort_apply(16), us(23_200));

        // Half-wave `F < A <= 2F` split: two 4-batch waves of 5.8 ms (each <= 6.35 ms) accumulate
        // to `(11.6 ms, 8)` instead of overwriting cohort timing with a 5.8 ms half-wave.
        linear.record_turn(4, us(5_800), true);
        assert_eq!(linear.regime_apply_dur(), us(21_750));
        linear.record_turn(4, us(5_800), false);
        assert_eq!(linear.regime_apply_dur(), us(11_600));
        assert_eq!(linear.predict_cohort_apply(8), us(11_600));
        assert_eq!(linear.predict_cohort_apply(15), us(21_750));
        assert_eq!(
            adaptive_wave_count(linear.predict_cohort_apply(8), us(6_350), 1, 0, 1),
            2
        );

        // Another 1-batch race turn still leaves the accumulated `(11.6 ms, 8)` cohort intact.
        linear.record_turn(1, us(1_450), false);
        assert_eq!(linear.regime_apply_dur(), us(11_600));
        assert_eq!(linear.predict_cohort_apply(8), us(11_600));

        // 4. Workload switch (`insert_batch_100` -> `insert_one`): first >=2-batch light cohort
        //    immediately restores fsync-bound regime (`<= 4.5 ms`) for BOTH `regime_apply_dur` and
        //    `predict_cohort_apply`, even before a new 1-batch light turn arrives.
        linear.record_turn(8, us(700), false);
        assert_eq!(linear.regime_apply_dur(), us(700));
        assert_eq!(linear.predict_cohort_apply(8), us(700));
        assert_eq!(linear.predict_cohort_apply(16), us(700));
        assert_eq!(
            adaptive_wave_count(linear.predict_cohort_apply(16), us(4_500), 1, 0, 1),
            1
        );

        // 5. Sublinear / fixed-commit-cost workload (`insert_one` / `k0_b1`).
        let mut sub = ApplyTiming::default();
        sub.record_turn(1, us(650), false);
        sub.record_turn(16, us(800), false);
        assert_eq!(sub.regime_apply_dur(), us(800));
        assert_eq!(sub.predict_cohort_apply(1), us(650));
        assert_eq!(sub.predict_cohort_apply(16), us(800));
        assert_eq!(sub.predict_cohort_apply(31), us(950));
        assert_eq!(
            adaptive_wave_count(sub.predict_cohort_apply(31), us(4_500), 1, 0, 1),
            1
        );

        // 6. Constant-sleep workload (`cohort_dur == single_dur` and noisy `cohort_dur < single_dur`).
        let mut constant = ApplyTiming::default();
        constant.record_turn(1, ms(5), false);
        constant.record_turn(8, ms(5), false);
        assert_eq!(constant.predict_cohort_apply(1), ms(5));
        assert_eq!(constant.predict_cohort_apply(32), ms(5));
        constant.record_turn(1, us(5_100), false);
        assert_eq!(constant.predict_cohort_apply(32), ms(5));

        // 7. Early overlap abort (`finish_in_flight`) and zero-batch guards: partial waves never
        //    leak into a later unrelated cohort.
        let mut abort = ApplyTiming::default();
        abort.record_turn(1, ms(2), false);
        abort.record_turn(4, ms(8), true);
        abort.finish_in_flight();
        assert_eq!(abort.regime_apply_dur(), ms(8));
        assert_eq!(abort.predict_cohort_apply(4), ms(8));
        // Later unrelated cohort must NOT accumulate the already-finished 8 ms.
        abort.record_turn(2, ms(1), false);
        assert_eq!(abort.regime_apply_dur(), ms(1));
        assert_eq!(abort.predict_cohort_apply(2), ms(1));

        // Interrupted 1-batch wave updates `single_dur` without overwriting `cohort`.
        abort.record_turn(1, ms(3), true);
        abort.finish_in_flight();
        assert_eq!(abort.regime_apply_dur(), ms(1));
        assert_eq!(abort.single_dur, ms(3));
        // Idle `finish_in_flight` and 0-batch turns are no-ops.
        abort.finish_in_flight();
        abort.record_turn(0, ms(99), false);
        assert_eq!(abort.regime_apply_dur(), ms(1));
        assert_eq!(abort.single_dur, ms(3));

        // 8. `u128` / `Duration::MAX` overflow safety without truncation or panics.
        let mut big = ApplyTiming::default();
        big.record_turn(1, Duration::from_nanos(1), false);
        big.record_turn(4, Duration::MAX, false);
        assert_eq!(big.predict_cohort_apply(usize::MAX), Duration::MAX);

        let mut big_exact = ApplyTiming::default();
        big_exact.record_turn(usize::MAX, Duration::MAX, true);
        big_exact.record_turn(usize::MAX, Duration::MAX, false);
        assert_eq!(big_exact.regime_apply_dur(), Duration::MAX);
        assert_eq!(big_exact.predict_cohort_apply(usize::MAX), Duration::MAX);
        big_exact.record_turn(1, Duration::from_secs(1), false);
        assert_eq!(big_exact.predict_cohort_apply(usize::MAX), Duration::MAX);
    }

    fn r2_park_for(dur: Duration) {
        let began = Instant::now();
        while began.elapsed() < dur {
            let left = dur.saturating_sub(began.elapsed());
            std::thread::park_timeout(left.min(Duration::from_millis(1)));
        }
    }

    /// AC-T1.1.1 (R2, `no-picked-constants`, Decision 14): in an apply-bound 2-wave cohort
    /// (`apply > flush`), once Wave 1 settles and Wave-1 clients resubmit Wave 3 (`X` batches)
    /// while Wave 2 is applying, Wave 2's flush MUST begin and make Wave 2 durable immediately
    /// while Wave 3's `X` is STILL held in `apply`, because both `predict_clamped_apply(ready)`
    /// and `predict_clamped_apply(pending)` strictly exceed `last_flush_ns`. Verified on both
    /// `Flusher::Plain` and `Flusher::Settled`.
    #[test]
    fn r2_unit_apply_bound_wave2_early_flushes_when_pending_apply_hides_flush() {
        for use_settled in [false, true] {
            struct ApplyBoundR2Engine {
                use_settled: bool,
                sizes: Arc<Mutex<Vec<usize>>>,
                last_flush: Arc<Mutex<Duration>>,
                flushes_began: Arc<std::sync::atomic::AtomicUsize>,
                wave2_entered: mpsc::Sender<()>,
                wave2_go: mpsc::Receiver<()>,
                wave3_entered: mpsc::Sender<()>,
                wave3_go: mpsc::Receiver<()>,
            }
            impl Engine for ApplyBoundR2Engine {
                type Row = String;
                type Reader = ();

                fn key(row: &String) -> &str {
                    row.as_str()
                }
                fn row_bytes(_: &String) -> usize {
                    0
                }
                fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                    let is_wave2 = rows.iter().any(|r| r == "c2");
                    let is_wave3 = rows.iter().any(|r| r == "x0");
                    if is_wave2 {
                        self.wave2_entered.send(()).unwrap();
                        self.wave2_go.recv_timeout(Duration::from_secs(10)).unwrap();
                    }
                    if is_wave3 {
                        self.wave3_entered.send(()).unwrap();
                        self.wave3_go.recv_timeout(Duration::from_secs(10)).unwrap();
                    }
                    if !is_wave3 {
                        let flush_ref = *self.last_flush.lock().unwrap();
                        let per_batch = flush_ref.saturating_mul(3).max(Duration::from_millis(15));
                        let count = u32::try_from(rows.len()).unwrap();
                        r2_park_for(per_batch.saturating_mul(count));
                    }
                    self.sizes.lock().unwrap().push(rows.len());
                    Ok(rows.len())
                }
                fn flusher(&self) -> Option<Flush> {
                    if self.use_settled {
                        return None;
                    }
                    let last_flush = Arc::clone(&self.last_flush);
                    let flushes_began = Arc::clone(&self.flushes_began);
                    Some(Box::new(move || {
                        flushes_began.fetch_add(1, Ordering::AcqRel);
                        let began = Instant::now();
                        r2_park_for(Duration::from_millis(3));
                        *last_flush.lock().unwrap() = began.elapsed();
                        Ok(())
                    }))
                }
                fn settled_flusher(&self) -> Option<SettledFlush> {
                    if !self.use_settled {
                        return None;
                    }
                    let last_flush = Arc::clone(&self.last_flush);
                    let flushes_began = Arc::clone(&self.flushes_began);
                    Some(Box::new(move |settle| {
                        flushes_began.fetch_add(1, Ordering::AcqRel);
                        let began = Instant::now();
                        r2_park_for(Duration::from_millis(3));
                        *last_flush.lock().unwrap() = began.elapsed();
                        settle(Ok(()));
                        Ok(())
                    }))
                }
            }

            let far = Instant::now() + Duration::from_secs(10);
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let last_flush = Arc::new(Mutex::new(Duration::ZERO));
            let flushes_began = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (w2_entered_tx, w2_entered_rx) = mpsc::channel();
            let (w2_go_tx, w2_go_rx) = mpsc::channel();
            let (w3_entered_tx, w3_entered_rx) = mpsc::channel();
            let (w3_go_tx, w3_go_rx) = mpsc::channel();

            let store = Store::start(
                ApplyBoundR2Engine {
                    use_settled,
                    sizes: Arc::clone(&sizes),
                    last_flush: Arc::clone(&last_flush),
                    flushes_began: Arc::clone(&flushes_began),
                    wave2_entered: w2_entered_tx,
                    wave2_go: w2_go_rx,
                    wave3_entered: w3_entered_tx,
                    wave3_go: w3_go_rx,
                },
                Config {
                    flushers: 1,
                    ..Config::default()
                },
            )
            .unwrap();

            // Warmup: 4-batch cohort (~60 ms apply >> ~3 ms flush) establishes apply-bound cohort.
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let hold = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let mut warmup_last = None;
            for i in 0..4 {
                warmup_last = Some(store.put(vec![format!("w{i}")]).unwrap());
            }
            go_tx.send(()).unwrap();
            hold.join().unwrap().unwrap();
            store.durable(warmup_last.as_ref().unwrap(), far).unwrap();
            while store.counters().flushes < 1 {
                std::thread::yield_now();
            }

            // Enqueue 4-batch cohort `[c0, c1, c2, c3]` while writer is held -> splits `[2, 2]`.
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let hold = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let _w1_a = store.put(vec!["c0".to_owned()]).unwrap();
            let w1_b = store.put(vec!["c1".to_owned()]).unwrap();
            let _w2_a = store.put(vec!["c2".to_owned()]).unwrap();
            let w2_b = store.put(vec!["c3".to_owned()]).unwrap();
            go_tx.send(()).unwrap();
            hold.join().unwrap().unwrap();

            // Wave 1 commits and starts Flush #2 while Wave 2 pauses in `apply`.
            w2_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            store.durable(&w1_b, far).unwrap();
            while store.counters().flushes < 2 {
                std::thread::yield_now();
            }

            // Wave-1 clients resubmit Wave 3 (`X = 2` batches) before Wave 2 commits.
            let _x0 = store.put(vec!["x0".to_owned()]).unwrap();
            let x1 = store.put(vec!["x1".to_owned()]).unwrap();

            // Release Wave 2; wait until Wave 3 is held in `apply`.
            w2_go_tx.send(()).unwrap();
            w3_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // Wave 2 MUST flush early and become durable while Wave 3 is STILL held in `apply`.
            let w2_while_w3_held =
                store.durable(&w2_b, Instant::now() + Duration::from_millis(500));
            let flushes_while_w3_held = flushes_began.load(Ordering::Acquire);
            let sizes_while_w3_held = sizes.lock().unwrap().clone();

            // Release Wave 3 before asserting so worker threads always exit cleanly on failure.
            w3_go_tx.send(()).unwrap();
            store.durable(&x1, far).unwrap();
            store.sync(far).unwrap();

            assert_eq!(
                sizes_while_w3_held,
                vec![4, 2, 2],
                "expected warmup [4] + 2-wave cohort [2, 2] before Wave 3 held (use_settled={use_settled})"
            );
            assert_eq!(
                w2_while_w3_held,
                Ok(()),
                "Wave 2 must flush early while Wave 3 is held in apply when predict_clamped_apply(ready) > F && predict_clamped_apply(pending) > F (use_settled={use_settled})"
            );
            assert!(
                flushes_while_w3_held >= 3,
                "Flush #3 for Wave 2 must have begun while Wave 3 was still held (got {flushes_while_w3_held}, use_settled={use_settled})"
            );
            assert_eq!(sizes.lock().unwrap().iter().sum::<usize>(), 10);
        }
    }

    /// AC-T1.1.1 (R2, `no-picked-constants`, Decision 14): under fsync-bound timing
    /// (`flush_dur > predicted_apply(X)`), the same resubmission sequence with `X` held in `apply`
    /// MUST preserve Decision 14's `before` fence: Wave 2 does NOT flush early while `X` is held,
    /// and total flush count after releasing `X` stays unchanged (one combined flush for Wave 2 + X).
    #[test]
    fn r2_unit_fsync_bound_preserves_decision_14_fence_and_flush_count() {
        struct FsyncBoundR2Engine {
            sizes: Arc<Mutex<Vec<usize>>>,
            flushes_began: Arc<std::sync::atomic::AtomicUsize>,
            flush2_began: Mutex<Option<mpsc::Sender<()>>>,
            flush2_go: Mutex<Option<mpsc::Receiver<()>>>,
            wave2_entered: mpsc::Sender<()>,
            wave2_go: mpsc::Receiver<()>,
            wave3_entered: mpsc::Sender<()>,
            wave3_go: mpsc::Receiver<()>,
        }
        impl Engine for FsyncBoundR2Engine {
            type Row = String;
            type Reader = ();

            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(_: &String) -> usize {
                0
            }
            fn flush_concurrency(&self) -> usize {
                2
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                let began = Instant::now();
                if rows.iter().any(|r| r == "c2") {
                    self.wave2_entered.send(()).unwrap();
                    self.wave2_go.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                if rows.iter().any(|r| r == "x0") {
                    self.wave3_entered.send(()).unwrap();
                    self.wave3_go.recv_timeout(Duration::from_secs(10)).unwrap();
                }
                while began.elapsed().is_zero() {
                    std::hint::spin_loop();
                }
                self.sizes.lock().unwrap().push(rows.len());
                Ok(rows.len())
            }
            fn flusher(&self) -> Option<Flush> {
                let flushes_began = Arc::clone(&self.flushes_began);
                let flush2_began = self.flush2_began.lock().unwrap().take();
                let flush2_go = self.flush2_go.lock().unwrap().take();
                let flush2_began = Arc::new(Mutex::new(flush2_began));
                let flush2_go = Arc::new(Mutex::new(flush2_go));
                Some(Box::new(move || {
                    let idx = flushes_began.fetch_add(1, Ordering::AcqRel) + 1;
                    let began = Instant::now();
                    if idx == 1 {
                        r2_park_for(Duration::from_millis(80));
                    } else if idx == 2 {
                        if let Some(tx) = flush2_began.lock().unwrap().take() {
                            tx.send(()).unwrap();
                        }
                        if let Some(rx) = flush2_go.lock().unwrap().take() {
                            rx.recv_timeout(Duration::from_secs(10)).unwrap();
                        }
                        let left = Duration::from_millis(80).saturating_sub(began.elapsed());
                        if !left.is_zero() {
                            r2_park_for(left);
                        }
                    } else {
                        r2_park_for(Duration::from_millis(5));
                    }
                    Ok(())
                }))
            }
        }

        let far = Instant::now() + Duration::from_secs(10);
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let flushes_began = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (f2_began_tx, f2_began_rx) = mpsc::channel();
        let (f2_go_tx, f2_go_rx) = mpsc::channel();
        let (w2_entered_tx, w2_entered_rx) = mpsc::channel();
        let (w2_go_tx, w2_go_rx) = mpsc::channel();
        let (w3_entered_tx, w3_entered_rx) = mpsc::channel();
        let (w3_go_tx, w3_go_rx) = mpsc::channel();

        let store = Store::start(
            FsyncBoundR2Engine {
                sizes: Arc::clone(&sizes),
                flushes_began: Arc::clone(&flushes_began),
                flush2_began: Mutex::new(Some(f2_began_tx)),
                flush2_go: Mutex::new(Some(f2_go_rx)),
                wave2_entered: w2_entered_tx,
                wave2_go: w2_go_rx,
                wave3_entered: w3_entered_tx,
                wave3_go: w3_go_rx,
            },
            Config {
                flushers: 2,
                ..Config::default()
            },
        )
        .unwrap();

        // Warmup establishes fsync-bound timing (`flush ~80 ms >> apply < 1 ms`).
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let hold = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut warmup_last = None;
        for i in 0..4 {
            warmup_last = Some(store.put(vec![format!("w{i}")]).unwrap());
        }
        go_tx.send(()).unwrap();
        hold.join().unwrap().unwrap();
        store.durable(warmup_last.as_ref().unwrap(), far).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        // Enqueue 4-batch cohort `[c0, c1, c2, c3]` -> 2-slot fsync-bound splits `[2, 2]`.
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let hold = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let _w1_a = store.put(vec!["c0".to_owned()]).unwrap();
        let w1_b = store.put(vec!["c1".to_owned()]).unwrap();
        let _w2_a = store.put(vec!["c2".to_owned()]).unwrap();
        let w2_b = store.put(vec!["c3".to_owned()]).unwrap();
        go_tx.send(()).unwrap();
        hold.join().unwrap().unwrap();

        // Wait until Flush #2 has claimed Wave 1 and Wave 2 is paused in `apply`.
        f2_began_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        w2_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Resubmit Wave 3 (`X = 2` batches) before Wave 2 commits, then release Wave 2 immediately
        // so Wave 2's measured apply stays << 80 ms flush duration.
        let _x0 = store.put(vec!["x0".to_owned()]).unwrap();
        let x1 = store.put(vec!["x1".to_owned()]).unwrap();
        w2_go_tx.send(()).unwrap();
        w3_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Let Flush #2 finish (`>= 80 ms`) so Wave 1 is durable and both flushers are idle.
        f2_go_tx.send(()).unwrap();
        store.durable(&w1_b, far).unwrap();
        while store.counters().flushes < 2 {
            std::thread::yield_now();
        }

        // Decision 14 must hold: Wave 2 must NOT flush early while `X` is held in `apply`.
        let w2_while_x_held = store.durable(&w2_b, Instant::now() + Duration::from_millis(120));
        let flushes_while_x_held = flushes_began.load(Ordering::Acquire);

        // Release Wave 3 before asserting so all threads finish cleanly.
        w3_go_tx.send(()).unwrap();
        store.durable(&w2_b, far).unwrap();
        store.durable(&x1, far).unwrap();
        store.sync(far).unwrap();

        assert_eq!(
            w2_while_x_held,
            Err(Refused::Timeout),
            "fsync-bound Wave 2 must honor Decision 14 fence while X is held in apply"
        );
        assert_eq!(
            flushes_while_x_held, 2,
            "no extra flush may start while fsync-bound X is held in apply"
        );
        assert_eq!(
            flushes_began.load(Ordering::Acquire),
            3,
            "releasing X must coalesce Wave 2 and X into one single Flush #3 (total 3)"
        );
        assert_eq!(store.counters().flushes, 3);
        assert_eq!(*sizes.lock().unwrap(), vec![4, 2, 2, 2]);
    }

    /// AC-T1.1.1 (R2, `no-picked-constants`, Decision 14): in an apply-bound cohort regime
    /// (`cohort(4) > F`, `single_dur < F`), when only 1 stray batch `X` arrives and is held in
    /// `apply` after Wave 2 commits, `predict_clamped_apply(1) == single_dur <= F` MUST preserve
    /// Decision 14 coalescing (no unhidden early flush for Wave 2). Also checks `apply_hides_flush`
    /// boundary conditions.
    #[test]
    fn r2_unit_single_stray_batch_below_flush_dur_still_coalesces() {
        struct StrayBatchR2Engine {
            sizes: Arc<Mutex<Vec<usize>>>,
            flush_target: Arc<Mutex<Duration>>,
            flushes_began: Arc<std::sync::atomic::AtomicUsize>,
            wave2_entered: mpsc::Sender<()>,
            wave2_go: mpsc::Receiver<()>,
            stray_entered: mpsc::Sender<()>,
            stray_go: mpsc::Receiver<()>,
        }
        impl Engine for StrayBatchR2Engine {
            type Row = String;
            type Reader = ();

            fn key(row: &String) -> &str {
                row.as_str()
            }
            fn row_bytes(_: &String) -> usize {
                0
            }
            fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                if rows == ["s0"] {
                    let began = Instant::now();
                    r2_park_for(Duration::from_millis(5));
                    let single_dur = began.elapsed();
                    *self.flush_target.lock().unwrap() =
                        single_dur.saturating_mul(3).max(Duration::from_millis(25));
                } else if rows.iter().any(|r| r == "c2") {
                    self.wave2_entered.send(()).unwrap();
                    self.wave2_go.recv_timeout(Duration::from_secs(10)).unwrap();
                    let f = *self.flush_target.lock().unwrap();
                    r2_park_for(f);
                } else if rows.iter().any(|r| r == "stray") {
                    self.stray_entered.send(()).unwrap();
                    self.stray_go.recv_timeout(Duration::from_secs(10)).unwrap();
                } else {
                    // 4-batch warmup takes ~2*F (> F); 2-batch Wave 1 takes ~F.
                    let f = *self.flush_target.lock().unwrap();
                    let half_f = f.checked_div(2).unwrap_or(f);
                    let count = u32::try_from(rows.len()).unwrap();
                    r2_park_for(half_f.saturating_mul(count));
                }
                self.sizes.lock().unwrap().push(rows.len());
                Ok(rows.len())
            }
            fn flusher(&self) -> Option<Flush> {
                let flush_target = Arc::clone(&self.flush_target);
                let flushes_began = Arc::clone(&self.flushes_began);
                Some(Box::new(move || {
                    flushes_began.fetch_add(1, Ordering::AcqRel);
                    let f = *flush_target.lock().unwrap();
                    r2_park_for(f);
                    Ok(())
                }))
            }
        }

        let far = Instant::now() + Duration::from_secs(10);
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let flush_target = Arc::new(Mutex::new(Duration::from_millis(25)));
        let flushes_began = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (w2_entered_tx, w2_entered_rx) = mpsc::channel();
        let (w2_go_tx, w2_go_rx) = mpsc::channel();
        let (stray_entered_tx, stray_entered_rx) = mpsc::channel();
        let (stray_go_tx, stray_go_rx) = mpsc::channel();

        let store = Store::start(
            StrayBatchR2Engine {
                sizes: Arc::clone(&sizes),
                flush_target: Arc::clone(&flush_target),
                flushes_began: Arc::clone(&flushes_began),
                wave2_entered: w2_entered_tx,
                wave2_go: w2_go_rx,
                stray_entered: stray_entered_tx,
                stray_go: stray_go_rx,
            },
            Config {
                flushers: 1,
                ..Config::default()
            },
        )
        .unwrap();

        // Warmup 1: single batch establishes `single_dur <= F / 3 < F`.
        let s0 = store.put(vec!["s0".to_owned()]).unwrap();
        store.durable(&s0, far).unwrap();
        while store.counters().flushes < 1 {
            std::thread::yield_now();
        }

        // Warmup 2: 4-batch cohort establishes `cohort(4) ~ 2*F > F` while keeping `single_dur < F`.
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let hold = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut w_last = None;
        for i in 0..4 {
            w_last = Some(store.put(vec![format!("w{i}")]).unwrap());
        }
        go_tx.send(()).unwrap();
        hold.join().unwrap().unwrap();
        store.durable(w_last.as_ref().unwrap(), far).unwrap();
        while store.counters().flushes < 2 {
            std::thread::yield_now();
        }

        // Enqueue 4-batch cohort `[c0, c1, c2, c3]` -> splits `[2, 2]`.
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let busy = store.clone();
        let hold = std::thread::spawn(move || {
            busy.run(far, move |_| {
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                Ok(())
            })
        });
        held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let _w1_a = store.put(vec!["c0".to_owned()]).unwrap();
        let w1_b = store.put(vec!["c1".to_owned()]).unwrap();
        let _w2_a = store.put(vec!["c2".to_owned()]).unwrap();
        let w2_b = store.put(vec!["c3".to_owned()]).unwrap();
        go_tx.send(()).unwrap();
        hold.join().unwrap().unwrap();

        // Wait for Wave 2 to enter `apply` and Wave 1's Flush #3 to settle.
        w2_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        store.durable(&w1_b, far).unwrap();
        while store.counters().flushes < 3 {
            std::thread::yield_now();
        }

        // Submit ONLY 1 stray batch (`pending_batches == 1`, `predict_clamped_apply(1) <= F`).
        let stray = store.put(vec!["stray".to_owned()]).unwrap();
        w2_go_tx.send(()).unwrap();
        stray_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();

        // Wave 2 MUST NOT fire an unhidden early flush while the single stray batch is held.
        let w2_while_stray_held = store.durable(&w2_b, Instant::now() + Duration::from_millis(120));
        let flushes_while_stray_held = flushes_began.load(Ordering::Acquire);

        stray_go_tx.send(()).unwrap();
        store.durable(&w2_b, far).unwrap();
        store.durable(&stray, far).unwrap();
        store.sync(far).unwrap();

        assert_eq!(
            w2_while_stray_held,
            Err(Refused::Timeout),
            "single stray batch with predict_clamped_apply(1) <= F must keep Decision 14 coalescing intact"
        );
        assert_eq!(
            flushes_while_stray_held, 3,
            "no unhidden early flush may start while the single stray batch is held"
        );
        assert_eq!(
            flushes_began.load(Ordering::Acquire),
            4,
            "Wave 2 and the single stray batch must coalesce into Flush #4 (total 4)"
        );
        assert_eq!(*sizes.lock().unwrap(), vec![1, 4, 2, 2, 1]);

        // Direct boundary checks on `apply_hides_flush` (zero picked constants).
        let ms = Duration::from_millis;
        let f_ns = 5_000_000u64; // 5 ms

        // Unmeasured apply or unmeasured flush or 0 ready/pending always return false.
        let cold = ApplyTiming::default();
        assert!(!apply_hides_flush(cold, 8, 8, f_ns));
        assert!(!apply_hides_flush(cold, 0, 8, f_ns));
        assert!(!apply_hides_flush(cold, 8, 0, f_ns));
        assert!(!apply_hides_flush(cold, 8, 8, 0));

        // Exact tie `predicted == F` -> false; `predicted == F + 1 ns` -> true.
        let mut tie = ApplyTiming::default();
        tie.record_turn(1, Duration::from_nanos(f_ns), false);
        assert!(!apply_hides_flush(tie, 1, 1, 0));
        assert!(!apply_hides_flush(tie, 0, 1, f_ns));
        assert!(!apply_hides_flush(tie, 1, 0, f_ns));
        assert!(!apply_hides_flush(tie, 1, 1, f_ns));
        assert!(apply_hides_flush(tie, 1, 1, f_ns - 1));
        tie.record_turn(1, Duration::from_nanos(f_ns + 1), false);
        assert!(apply_hides_flush(tie, 1, 1, f_ns));

        // Only `single_dur` measured (`cohort == None`, `1 ms < 5 ms`): never extrapolates.
        let mut single_only = ApplyTiming::default();
        single_only.record_turn(1, ms(1), false);
        assert!(!apply_hides_flush(single_only, 16, 16, f_ns));

        // Apply-bound cohort (`cohort(16) = 20 ms > 5 ms`, `single_dur = 1 ms < 5 ms`):
        // stray 1-batch (`1 ms`) and 4-batch (`4.8 ms`) stay false on either half;
        // 5-batch (`6.066 ms`) and 8-batch (`9.866 ms`) on both halves return true.
        let mut linear = ApplyTiming::default();
        linear.record_turn(1, ms(1), false);
        linear.record_turn(16, ms(20), false);
        assert!(!apply_hides_flush(linear, 0, 8, f_ns));
        assert!(!apply_hides_flush(linear, 8, 0, f_ns));
        assert!(!apply_hides_flush(linear, 8, 8, 0));
        assert!(!apply_hides_flush(linear, 8, 1, f_ns));
        assert!(!apply_hides_flush(linear, 1, 8, f_ns));
        assert!(!apply_hides_flush(linear, 8, 4, f_ns));
        assert!(!apply_hides_flush(linear, 4, 8, f_ns));
        assert!(apply_hides_flush(linear, 5, 5, f_ns));
        assert!(apply_hides_flush(linear, 8, 8, f_ns));

        // Saturation / `Duration::MAX` safety.
        let mut big = ApplyTiming::default();
        big.record_turn(1, Duration::from_nanos(1), false);
        big.record_turn(4, Duration::MAX, false);
        assert!(apply_hides_flush(big, usize::MAX, usize::MAX, u64::MAX));
    }

    /// AC-T1.1.1 (R2 R2, `no-picked-constants`, Decision 14): a small 2-batch cohort blip whose
    /// measured duration is below `last_flush_ns` MUST NOT linearly extrapolate OS jitter into a
    /// false early flush when `ready_batches` and `pending_batches` exceed `cohort.batches`.
    /// Verified on both `Flusher::Plain` and `Flusher::Settled`.
    #[test]
    fn r2_unit_small_cohort_blip_does_not_extrapolate_into_early_flush() {
        let us = Duration::from_micros;
        let ms = Duration::from_millis;
        let f_ns = 4_200_000u64; // 4.2 ms
        let mut blip = ApplyTiming::default();
        blip.record_turn(1, us(400), false);
        blip.record_turn(2, us(900), false);
        // Unconstrained linear extrapolation from a 2-batch blip shoots from 0.9 ms to 7.9 ms
        // (> 4.2 ms), whereas clamped prediction bounds at the measured 0.9 ms cohort duration.
        assert_eq!(blip.predict_cohort_apply(16), us(7_900));
        assert!(blip.predict_cohort_apply(16).as_nanos() > u128::from(f_ns));
        assert_eq!(blip.predict_clamped_apply(0), Duration::ZERO);
        assert_eq!(blip.predict_clamped_apply(1), us(400));
        assert_eq!(blip.predict_clamped_apply(2), us(900));
        assert_eq!(blip.predict_clamped_apply(16), us(900));
        assert!(!apply_hides_flush(blip, 16, 16, f_ns));

        // Additional `predict_clamped_apply` branches: `cohort == None`, `single_dur == 0`,
        // and noisy `cohort.dur <= single_dur`.
        let mut single_only = ApplyTiming::default();
        single_only.record_turn(1, us(400), false);
        assert_eq!(single_only.predict_clamped_apply(0), Duration::ZERO);
        assert_eq!(single_only.predict_clamped_apply(1), us(400));
        assert_eq!(single_only.predict_clamped_apply(16), us(400));
        assert!(!apply_hides_flush(single_only, 16, 16, f_ns));

        let mut cohort_only = ApplyTiming::default();
        cohort_only.record_turn(16, ms(10), false);
        assert_eq!(cohort_only.predict_clamped_apply(8), ms(5));
        assert_eq!(cohort_only.predict_clamped_apply(16), ms(10));
        assert_eq!(cohort_only.predict_clamped_apply(32), ms(10));

        let mut noisy = ApplyTiming::default();
        noisy.record_turn(1, ms(6), false);
        noisy.record_turn(4, ms(5), false);
        assert_eq!(noisy.predict_clamped_apply(1), ms(5));
        assert_eq!(noisy.predict_clamped_apply(2), ms(5));
        assert_eq!(noisy.predict_clamped_apply(16), ms(5));

        for use_settled in [false, true] {
            struct BlipR2Engine {
                use_settled: bool,
                sizes: Arc<Mutex<Vec<usize>>>,
                d1_dur: Arc<Mutex<Duration>>,
                d2_dur: Arc<Mutex<Duration>>,
                flushes_began: Arc<std::sync::atomic::AtomicUsize>,
                flush2_began: Mutex<Option<mpsc::Sender<()>>>,
                flush2_go: Mutex<Option<mpsc::Receiver<()>>>,
                pending_entered: mpsc::Sender<()>,
                pending_go: mpsc::Receiver<()>,
            }
            impl BlipR2Engine {
                fn make_flush(&self) -> impl Fn() + Send + Sync + 'static {
                    let d1_dur = Arc::clone(&self.d1_dur);
                    let d2_dur = Arc::clone(&self.d2_dur);
                    let flushes_began = Arc::clone(&self.flushes_began);
                    let flush2_began =
                        Arc::new(Mutex::new(self.flush2_began.lock().unwrap().take()));
                    let flush2_go = Arc::new(Mutex::new(self.flush2_go.lock().unwrap().take()));
                    move || {
                        let idx = flushes_began.fetch_add(1, Ordering::AcqRel) + 1;
                        let began = Instant::now();
                        if idx == 1 {
                            let d1 = *d1_dur.lock().unwrap();
                            r2_park_for(d1.saturating_mul(12).max(Duration::from_millis(36)));
                        } else if idx == 2 {
                            if let Some(tx) = flush2_began.lock().unwrap().take() {
                                tx.send(()).unwrap();
                            }
                            if let Some(rx) = flush2_go.lock().unwrap().take() {
                                rx.recv_timeout(Duration::from_secs(10)).unwrap();
                            }
                            let d2 = *d2_dur.lock().unwrap();
                            let target = d2.saturating_mul(3).max(Duration::from_millis(27));
                            let left = target.saturating_sub(began.elapsed());
                            if !left.is_zero() {
                                r2_park_for(left);
                            }
                        } else {
                            r2_park_for(Duration::from_millis(3));
                        }
                    }
                }
            }
            impl Engine for BlipR2Engine {
                type Row = String;
                type Reader = ();

                fn key(row: &String) -> &str {
                    row.as_str()
                }
                fn row_bytes(_: &String) -> usize {
                    0
                }
                fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                    let began = Instant::now();
                    if rows == ["s0"] {
                        r2_park_for(Duration::from_millis(3));
                        *self.d1_dur.lock().unwrap() = began.elapsed();
                    } else if rows.iter().any(|r| r == "b0") {
                        let d1 = *self.d1_dur.lock().unwrap();
                        r2_park_for(d1.saturating_mul(3));
                        *self.d2_dur.lock().unwrap() = began.elapsed();
                    } else if rows.iter().any(|r| r == "p0") {
                        self.pending_entered.send(()).unwrap();
                        self.pending_go
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap();
                    } else {
                        while began.elapsed().is_zero() {
                            std::hint::spin_loop();
                        }
                    }
                    self.sizes.lock().unwrap().push(rows.len());
                    Ok(rows.len())
                }
                fn flusher(&self) -> Option<Flush> {
                    if self.use_settled {
                        return None;
                    }
                    let run = self.make_flush();
                    Some(Box::new(move || {
                        run();
                        Ok(())
                    }))
                }
                fn settled_flusher(&self) -> Option<SettledFlush> {
                    if !self.use_settled {
                        return None;
                    }
                    let run = self.make_flush();
                    Some(Box::new(move |settle| {
                        run();
                        settle(Ok(()));
                        Ok(())
                    }))
                }
            }

            let far = Instant::now() + Duration::from_secs(10);
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let d1_dur = Arc::new(Mutex::new(Duration::from_millis(3)));
            let d2_dur = Arc::new(Mutex::new(Duration::from_millis(9)));
            let flushes_began = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (f2_began_tx, f2_began_rx) = mpsc::channel();
            let (f2_go_tx, f2_go_rx) = mpsc::channel();
            let (p_entered_tx, p_entered_rx) = mpsc::channel();
            let (p_go_tx, p_go_rx) = mpsc::channel();

            let store = Store::start(
                BlipR2Engine {
                    use_settled,
                    sizes: Arc::clone(&sizes),
                    d1_dur: Arc::clone(&d1_dur),
                    d2_dur: Arc::clone(&d2_dur),
                    flushes_began: Arc::clone(&flushes_began),
                    flush2_began: Mutex::new(Some(f2_began_tx)),
                    flush2_go: Mutex::new(Some(f2_go_rx)),
                    pending_entered: p_entered_tx,
                    pending_go: p_go_rx,
                },
                Config {
                    flushers: 1,
                    ..Config::default()
                },
            )
            .unwrap();

            // Warmup 1: single batch establishes `single_dur = d1` (~3 ms) and `F1 >= 12 * d1`.
            let s0 = store.put(vec!["s0".to_owned()]).unwrap();
            store.durable(&s0, far).unwrap();
            while store.counters().flushes < 1 && Instant::now() < far {
                std::thread::yield_now();
            }

            // Trigger held Flush #2 with a 2-batch commit `[w0, w1]`.
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let hold = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let _w0 = store.put(vec!["w0".to_owned()]).unwrap();
            let w1 = store.put(vec!["w1".to_owned()]).unwrap();
            go_tx.send(()).unwrap();
            hold.join().unwrap().unwrap();
            f2_began_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // While Flush #2 is held, accumulate 10 ready batches as five 2-batch commits whose
            // final 2-batch blip `[b0, b1]` measures `d2 = 3 * d1 < F2 = 3 * d2`.
            for pair in 0..4 {
                let _a = store.put(vec![format!("r{}", pair * 2)]).unwrap();
                let _b = store.put(vec![format!("r{}", pair * 2 + 1)]).unwrap();
                store.run(far, |_| Ok(())).unwrap();
            }
            let _b0 = store.put(vec!["b0".to_owned()]).unwrap();
            let b1 = store.put(vec!["b1".to_owned()]).unwrap();
            store.run(far, |_| Ok(())).unwrap();

            // Queue 16 pending batches atomically behind a writer hold, then pause them in `apply`.
            let (hp_tx, hp_rx) = mpsc::channel::<()>();
            let (hp_go_tx, hp_go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let hold_p = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    hp_tx.send(()).unwrap();
                    hp_go_rx.recv().unwrap();
                    Ok(())
                })
            });
            hp_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let mut p_last = None;
            for i in 0..16 {
                p_last = Some(store.put(vec![format!("p{i}")]).unwrap());
            }
            let p_last = p_last.unwrap();
            let s_bar = store.clone();
            let p_bar = std::thread::spawn(move || s_bar.run(far, |_| Ok(())));
            while locked(&store.wake.inbox).queued_runs < 1 {
                std::thread::yield_now();
            }
            hp_go_tx.send(()).unwrap();
            hold_p.join().unwrap().unwrap();
            p_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // Release Flush #2 (`F2 >= 3 * d2`); flusher now sees `ready_batches = 10`,
            // `pending_batches = 16`, and `cohort = (2, d2)`.
            f2_go_tx.send(()).unwrap();
            store.durable(&w1, far).unwrap();
            while store.counters().flushes < 2 && Instant::now() < far {
                std::thread::yield_now();
            }

            let b1_while_p_held = store.durable(&b1, Instant::now() + Duration::from_millis(120));
            let flushes_while_p_held = flushes_began.load(Ordering::Acquire);

            p_go_tx.send(()).unwrap();
            p_bar.join().unwrap().unwrap();
            store.durable(&b1, far).unwrap();
            store.durable(&p_last, far).unwrap();
            store.sync(far).unwrap();
            while store.counters().flushes < 3 && Instant::now() < far {
                std::thread::yield_now();
            }

            assert_eq!(
                b1_while_p_held,
                Err(Refused::Timeout),
                "2-batch blip (d2 < F) must not extrapolate into early flush (use_settled={use_settled})"
            );
            assert_eq!(
                flushes_while_p_held, 2,
                "no premature Flush #3 may start while p0..p15 is held (use_settled={use_settled})"
            );
            assert_eq!(
                flushes_began.load(Ordering::Acquire),
                3,
                "ready 10 batches + pending 16 batches must coalesce into Flush #3 (use_settled={use_settled})"
            );
            assert_eq!(store.counters().flushes, 3);
            assert_eq!(*sizes.lock().unwrap(), vec![1, 2, 2, 2, 2, 2, 2, 16]);
        }
    }

    /// AC-T1.1.1 (R2 R2, `no-picked-constants`, Decision 14): even in an apply-bound cohort regime
    /// (`cohort(8) > F`, `single_dur < F`), a 1-batch committed RYW crumb (`ready_batches = 1`)
    /// beside large pending work (`pending_batches = 7`, `A_pending > F`) MUST coalesce under
    /// Decision 14 instead of wasting an early fsync, on both `Flusher::Plain` and
    /// `Flusher::Settled`.
    #[test]
    fn r2_unit_tiny_ready_crumb_still_coalesces_despite_large_pending_apply() {
        let us = Duration::from_micros;
        let ms = Duration::from_millis;
        let f_ns = 4_200_000u64; // 4.2 ms
        let mut timing = ApplyTiming::default();
        timing.record_turn(1, us(500), false);
        timing.record_turn(16, ms(10), false);

        // 1-batch RYW crumb has `predict_clamped_apply(1) = 0.5 ms <= 4.2 ms`, so early flush
        // MUST stay false even when `pending_batches = 15` (`~9.367 ms > 4.2 ms`), while balanced
        // halves `ready_batches = 8, pending_batches = 8` (`~4.933 ms > 4.2 ms`) return true.
        assert_eq!(timing.predict_clamped_apply(1), us(500));
        assert_eq!(
            timing.predict_clamped_apply(6),
            Duration::from_nanos(3_666_666)
        );
        assert_eq!(timing.predict_clamped_apply(7), us(4_300));
        assert_eq!(
            timing.predict_clamped_apply(8),
            Duration::from_nanos(4_933_333)
        );
        assert_eq!(
            timing.predict_clamped_apply(15),
            Duration::from_nanos(9_366_666)
        );
        assert_eq!(timing.predict_clamped_apply(16), ms(10));
        assert_eq!(timing.predict_clamped_apply(32), ms(10));
        assert!(!apply_hides_flush(timing, 1, 15, f_ns));
        assert!(!apply_hides_flush(timing, 15, 1, f_ns));
        assert!(!apply_hides_flush(timing, 6, 10, f_ns));
        assert!(apply_hides_flush(timing, 7, 7, f_ns));
        assert!(apply_hides_flush(timing, 8, 8, f_ns));
        assert!(apply_hides_flush(timing, 16, 16, f_ns));
        assert!(apply_hides_flush(timing, 32, 32, f_ns));

        for use_settled in [false, true] {
            struct CrumbR2Engine {
                use_settled: bool,
                sizes: Arc<Mutex<Vec<usize>>>,
                flush_target: Arc<Mutex<Duration>>,
                flushes_began: Arc<std::sync::atomic::AtomicUsize>,
                pending_entered: mpsc::Sender<()>,
                pending_go: mpsc::Receiver<()>,
            }
            impl Engine for CrumbR2Engine {
                type Row = String;
                type Reader = ();

                fn key(row: &String) -> &str {
                    row.as_str()
                }
                fn row_bytes(_: &String) -> usize {
                    0
                }
                fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
                    if rows == ["s0"] {
                        let began = Instant::now();
                        r2_park_for(Duration::from_millis(2));
                        let d1 = began.elapsed();
                        *self.flush_target.lock().unwrap() =
                            d1.saturating_mul(5).max(Duration::from_millis(12));
                    } else if rows.iter().any(|r| r == "w0") {
                        let f = *self.flush_target.lock().unwrap();
                        r2_park_for(f.saturating_mul(4));
                    } else if rows.iter().any(|r| r == "p0") {
                        self.pending_entered.send(()).unwrap();
                        self.pending_go
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap();
                    }
                    self.sizes.lock().unwrap().push(rows.len());
                    Ok(rows.len())
                }
                fn flusher(&self) -> Option<Flush> {
                    if self.use_settled {
                        return None;
                    }
                    let flush_target = Arc::clone(&self.flush_target);
                    let flushes_began = Arc::clone(&self.flushes_began);
                    Some(Box::new(move || {
                        flushes_began.fetch_add(1, Ordering::AcqRel);
                        let f = *flush_target.lock().unwrap();
                        r2_park_for(f);
                        Ok(())
                    }))
                }
                fn settled_flusher(&self) -> Option<SettledFlush> {
                    if !self.use_settled {
                        return None;
                    }
                    let flush_target = Arc::clone(&self.flush_target);
                    let flushes_began = Arc::clone(&self.flushes_began);
                    Some(Box::new(move |settle| {
                        flushes_began.fetch_add(1, Ordering::AcqRel);
                        let f = *flush_target.lock().unwrap();
                        r2_park_for(f);
                        settle(Ok(()));
                        Ok(())
                    }))
                }
            }

            let far = Instant::now() + Duration::from_secs(10);
            let sizes = Arc::new(Mutex::new(Vec::new()));
            let flush_target = Arc::new(Mutex::new(Duration::from_millis(12)));
            let flushes_began = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (p_entered_tx, p_entered_rx) = mpsc::channel();
            let (p_go_tx, p_go_rx) = mpsc::channel();

            let store = Store::start(
                CrumbR2Engine {
                    use_settled,
                    sizes: Arc::clone(&sizes),
                    flush_target: Arc::clone(&flush_target),
                    flushes_began: Arc::clone(&flushes_began),
                    pending_entered: p_entered_tx,
                    pending_go: p_go_rx,
                },
                Config {
                    flushers: 1,
                    ..Config::default()
                },
            )
            .unwrap();

            // Warmup 1: single batch establishes `single_dur = d1 <= F / 5`.
            let s0 = store.put(vec!["s0".to_owned()]).unwrap();
            store.durable(&s0, far).unwrap();
            while store.counters().flushes < 1 && Instant::now() < far {
                std::thread::yield_now();
            }

            // Warmup 2: 8-batch cohort establishes `cohort(8) ~ 4*F > F` while `single_dur < F`.
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let hold = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let mut w_last = None;
            for i in 0..8 {
                w_last = Some(store.put(vec![format!("w{i}")]).unwrap());
            }
            go_tx.send(()).unwrap();
            hold.join().unwrap().unwrap();
            store.durable(w_last.as_ref().unwrap(), far).unwrap();
            while store.counters().flushes < 2 && Instant::now() < far {
                std::thread::yield_now();
            }

            // Hold writer so `"crumb"` + RYW reader + 7 pending batches `p0..p6` + trailing barrier
            // are all queued before the writer resumes.
            let (held_tx, held_rx) = mpsc::channel::<()>();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let busy = store.clone();
            let hold = std::thread::spawn(move || {
                busy.run(far, move |_| {
                    held_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                    Ok(())
                })
            });
            held_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let crumb = store.put(vec!["crumb".to_owned()]).unwrap();
            let s_ryw = store.clone();
            let ryw_reader = std::thread::spawn(move || s_ryw.committed(Some("crumb"), far));
            while !locked(&store.wake.inbox)
                .reader_wait_keys
                .contains_key("crumb")
            {
                std::thread::yield_now();
            }
            let mut p_last = None;
            for i in 0..7 {
                p_last = Some(store.put(vec![format!("p{i}")]).unwrap());
            }
            let p_last = p_last.unwrap();
            let s_bar = store.clone();
            let p_bar = std::thread::spawn(move || s_bar.run(far, |_| Ok(())));
            while locked(&store.wake.inbox).queued_runs < 1 {
                std::thread::yield_now();
            }

            // Release writer: `"crumb"` yields early for RYW (`ready_batches = 1`, `record_timing =
            // false`), then `p0..p6` (`pending_batches = 7`, `A_pending > F`) pauses in `apply`.
            go_tx.send(()).unwrap();
            hold.join().unwrap().unwrap();
            ryw_reader.join().unwrap().unwrap();
            p_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // Decision 14 must hold: the 1-batch RYW crumb MUST NOT waste an early fsync.
            let crumb_while_p_held =
                store.durable(&crumb, Instant::now() + Duration::from_millis(120));
            let flushes_while_p_held = flushes_began.load(Ordering::Acquire);

            p_go_tx.send(()).unwrap();
            p_bar.join().unwrap().unwrap();
            store.durable(&crumb, far).unwrap();
            store.durable(&p_last, far).unwrap();
            store.sync(far).unwrap();
            while store.counters().flushes < 3 && Instant::now() < far {
                std::thread::yield_now();
            }

            assert_eq!(
                crumb_while_p_held,
                Err(Refused::Timeout),
                "1-batch RYW crumb (A_ready <= F) must coalesce instead of early-flushing (use_settled={use_settled})"
            );
            assert_eq!(
                flushes_while_p_held, 2,
                "no early Flush #3 may start for a 1-batch crumb while p0..p6 is held (use_settled={use_settled})"
            );
            assert_eq!(
                flushes_began.load(Ordering::Acquire),
                3,
                "1-batch crumb and p0..p6 must coalesce into one Flush #3 (use_settled={use_settled})"
            );
            assert_eq!(store.counters().flushes, 3);
            assert_eq!(*sizes.lock().unwrap(), vec![1, 8, 1, 7]);
        }
    }
}
