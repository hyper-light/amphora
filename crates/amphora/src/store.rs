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

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::memory::{Charge, Ending};
use crate::meter::{Counters, Meter};
use crate::reshard::{Pos, Seq, Span};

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

    /// Opens readers on its database, from any thread (None: it reads only on itself).
    fn opener(&self) -> Option<Opener<Self::Reader>> {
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

/// A key's rows moving from one group to another (CP-T1.9): its rows encoded by its engine (none:
/// it has none now), the entry of the old group's log that changed it (for a copy, the log's head)
/// and the head it was read at, the stamp it is written with.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Moved {
    pub pos: Pos,
    pub key: String,
    pub rows: Option<Vec<u8>>,
    pub entry: Seq,
    pub at: Seq,
}

/// A batch of a span's keys, read at entry `at` of the log: through `last` (the last position
/// whose keys are all in it, none: the span has no key), and `done` when none is past it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Exported {
    pub keys: Vec<Moved>,
    pub at: Seq,
    pub last: Option<Pos>,
    pub done: bool,
}

/// The keys changed by a run of the log's entries, through entry `through`; `head` the log's head.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Changed {
    pub keys: Vec<Moved>,
    pub through: Seq,
    pub head: Seq,
}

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
    /// Rows that make a commit at once, however many more wait. A commit of fewer rows still ends
    /// where its engine's commit is full (decision 23).
    pub commit_rows: usize,
    /// Reading connections, at most.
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
            // A commit's pages fit its writer's cache: at 10,000 writers a commit of 512 rows wrote
            // 35,000-41,000 rows a second, of 2,048 rows 22,000-24,000 (fedora, 2026-10-20).
            commit_rows: 512,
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

/// The readers a store keeps at most, from the machine (AUDIT 2.5): one a core the operating system
/// lets the process run on (a reader reads on its caller's thread, so more readers than cores only
/// take turns on them), and no more than the share of memory the process's page pool may take
/// ([`crate::db::default_pages`], a quarter, cited there) holds readers' own caches
/// ([`crate::db::READER_PAGES`] pages each, 8 MiB). One at least; one a core when the system says
/// nothing of its memory.
#[must_use]
pub fn reader_room(cores: Option<usize>, memory: Option<u64>) -> usize {
    let cores = cores.unwrap_or(1).max(1);
    let Some(memory) = memory else {
        return cores;
    };
    let reader_bytes = u64::try_from(crate::db::READER_PAGES)
        .unwrap_or(u64::MAX)
        .saturating_mul(crate::db::PAGE_BYTES);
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
    /// Rows, the keys they are of, what becomes of them, and their charge (none: they charge
    /// nothing, [`Engine::row_bytes`]).
    Rows(Vec<E::Row>, Vec<String>, Arc<Fate>, Option<Charge>),
    /// Run on the engine, between commits (what was sent before it is committed first).
    Run(Job<E>),
}

/// Told after every commit; false: it doesn't want to be told again.
pub type Watcher = Box<dyn Fn() -> bool + Send + Sync>;

/// A batch handed to a store's writer: [`Store::durable`] says what became of it.
#[derive(Debug, Clone)]
pub struct Ticket(Option<Arc<Fate>>);

/// Told once its batch is durable, or why it won't be; on the store's notifier thread, so quickly.
pub type Then = Box<dyn FnOnce(Result<(), Refused>) + Send>;

/// What becomes of a batch: its state, and who is told once it is durable.
struct Fate {
    /// [`UNSETTLED`], [`FAILED`], or the number of the commit its batch is in (numbered from 1).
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

/// A batch not yet committed, nor failed.
const UNSETTLED: u64 = 0;
/// A batch whose commit failed.
const FAILED: u64 = u64::MAX;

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
}

/// Batches settled (committed, failed or let go) and commits made, counted together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Progress {
    batches: u64,
    commits: u64,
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
    committed: Mutex<Progress>,
    done: Condvar,
    /// Batches settled and commits made, durable: a flush that began after them ended.
    durable: Mutex<Progress>,
    flushed: Condvar,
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
            committed: Mutex::new(Progress::default()),
            done: Condvar::new(),
            durable: Mutex::new(Progress::default()),
            flushed: Condvar::new(),
            durable_as_committed: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            disk_failed: AtomicBool::new(false),
            ending: Ending::new(),
            claims: Mutex::default(),
            notices: Mutex::default(),
            noticed: Condvar::new(),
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
        self.handed.fetch_add(1, Ordering::Relaxed);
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
        let now = {
            let mut committed = locked(&self.committed);
            committed.batches = committed.batches.saturating_add(batches);
            committed.commits = committed.commits.max(commits);
            self.done.notify_all();
            *committed
        };
        if self.durable_as_committed.load(Ordering::Relaxed) {
            self.made_durable(now);
        }
    }

    /// Waits until the batches of `key` handed over before now are committed (every key's: None),
    /// up to `until`: whether they are.
    fn wait(&self, key: Option<&str>, until: Instant) -> bool {
        match key {
            None => {
                let target = self.handed.load(Ordering::Relaxed);
                self.wait_until(until, |_| true, target)
            }
            Some(k) => {
                let Some((epoch, target)) = self.shard(k).get(k).map(|c| (c.epoch, c.handed))
                else {
                    return true;
                };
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

    /// The batches of a commit (numbered `commit`, or none: it failed) that have a sender to tell.
    fn to_tell(&self, fates: impl Iterator<Item = (Arc<Fate>, Option<u64>)>) {
        let mut notices = locked(&self.notices);
        for (fate, commit) in fates {
            match commit {
                Some(c) => notices.awaiting.push_back((c, fate)),
                None => notices.refused.push((fate, Refused::Failed)),
            }
        }
        self.noticed.notify_all();
    }

    /// Waits until as many batches are durable as had been handed over when it was asked, up to
    /// `until`.
    fn wait_durable(&self, until: Instant) -> Result<(), Refused> {
        let target = self.handed.load(Ordering::Relaxed);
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
                    UNSETTLED if self.disk_failed.load(Ordering::SeqCst) => {
                        return Err(Refused::Disk);
                    }
                    UNSETTLED if self.stopping.load(Ordering::Relaxed) => {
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
        self.stopping.store(true, Ordering::Relaxed);
        {
            let _committed = locked(&self.committed);
            self.done.notify_all();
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
                if notices.awaiting.is_empty() && sends.stopping.load(Ordering::Relaxed) {
                    return;
                }
                notices = sends
                    .noticed
                    .wait_timeout(notices, Duration::from_secs(1))
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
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

/// A flusher: flushes what was committed as soon as there is some no flusher has begun a flush
/// for, again and again; each flush makes durable what was committed before it began, once every
/// flush begun before it has ended well too ([`Claims`]). With one flusher a commit waits for the
/// flush under way and the next; with more, an idle one begins the next at once. A flush that fails
/// is the last.
///
/// Before it begins, it waits for the batches handed to the writer by the time it found something
/// to flush to be committed or refused, each a commit of the writer away; what is handed after
/// joins the next flush (docs/design/store.md, decision 14).
fn flusher(sends: &Arc<Sends>, flush: &Flusher, meter: &Meter) {
    loop {
        let target = {
            let mut committed = locked(&sends.committed);
            let mut handed: Option<u64> = None;
            loop {
                let ending = sends.stopping.load(Ordering::Relaxed)
                    || sends.disk_failed.load(Ordering::SeqCst);
                {
                    let mut claims = locked(&sends.claims);
                    if committed.batches > claims.batches {
                        let before =
                            *handed.get_or_insert_with(|| sends.handed.load(Ordering::Relaxed));
                        if committed.batches >= before || ending {
                            claims.batches = committed.batches;
                            claims.under_way.push_back((*committed, false));
                            break *committed;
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
        let began = Instant::now();
        let flushed = match flush {
            Flusher::Plain(flush) => {
                let flushed = flush();
                sends.flush_settled(target, &flushed);
                flushed
            }
            Flusher::Settled(flush) => {
                let told = Arc::clone(sends);
                flush(Box::new(move |settled| {
                    told.flush_settled(target, &settled)
                }))
            }
        };
        // A flush that failed is the last.
        if flushed.is_err() {
            return;
        }
        meter.flushed(began.elapsed());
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
    restart: Arc<AtomicBool>,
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
    fn new(most: usize, meter: Arc<Meter>) -> Self {
        Self::with_checkout(most, meter, ReadCheckout::process_default())
    }

    fn with_checkout(most: usize, meter: Arc<Meter>, checkout: ReadCheckout) -> Self {
        Self {
            open: Mutex::new(None),
            pool: Mutex::new(Pool {
                idle: Vec::new(),
                out: 0,
                generation: 0,
            }),
            returned: Condvar::new(),
            most: most.max(1),
            checkpointer: Mutex::new(None),
            restart: Arc::new(AtomicBool::new(false)),
            meter,
            slots: match checkout {
                ReadCheckout::Pool => None,
                ReadCheckout::Slots => Some(checkout::Slots::new(most)),
            },
        }
    }

    /// Reads with `open`, and a checkpointer as `checkpointing` says.
    fn start(&self, open: Opener<R>, checkpointing: Checkpointing<R>, sends: Arc<Sends>) {
        let Checkpointing {
            copy,
            uncopied,
            every,
            bound,
        } = checkpointing;
        *locked(&self.open) = Some(open.clone());
        let checkpointer = match open() {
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
                            let pause = if !draining || restart.load(Ordering::Relaxed) {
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
                                    {
                                        restart.store(true, Ordering::Relaxed);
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
    }

    /// Starts the log again with `restart`, if the checkpointer asked: the writer's switch to the
    /// log's free segment, which waits for no read and no pass (decision 45).
    fn restart_if_asked(&self, restart: impl FnOnce() -> anyhow::Result<bool>) {
        if !self.restart.swap(false, Ordering::Relaxed) {
            return;
        }
        let began = Instant::now();
        let restarted = restart();
        self.meter.restarted(Duration::ZERO, began.elapsed());
        match restarted {
            Ok(true) => {}
            Ok(false) => self.restart.store(true, Ordering::Relaxed),
            Err(e) => {
                tracing::warn!(target: "amphora.store", event = "restart_failed", error = %format!("{e:#}"), "the log couldn't be started again");
            }
        }
    }

    /// Runs `f` on a reader, on this thread: one idle, or one opened now, or the first given back
    /// before `until`. None when there are no readers now (the writer reads instead).
    fn with<T>(
        &self,
        until: Instant,
        f: impl FnOnce(&mut R) -> anyhow::Result<T>,
    ) -> Option<anyhow::Result<T>> {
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
        let Some(mut taken) = slots.take(until) else {
            return Some(Err(Refused::Timeout.into()));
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

/// A handle to a store: cheap to clone, usable from any thread. Its writer's queue counts nothing:
/// its batches are bounded by their charge ([`Engine::row_bytes`]), its jobs by their callers, each
/// waiting for its own.
pub struct Store<E: Engine> {
    tx: mpsc::Sender<Msg<E>>,
    meter: Arc<Meter>,
    watchers: Arc<Mutex<Vec<Watcher>>>,
    sends: Arc<Sends>,
    readers: Arc<Readers<E::Reader>>,
}

impl<E: Engine> Clone for Store<E> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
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
        let (tx, rx) = mpsc::channel::<Msg<E>>();
        let meter: Arc<Meter> = Arc::default();
        let watchers: Arc<Mutex<Vec<Watcher>>> = Arc::default();
        let sends: Arc<Sends> = Arc::default();
        let readers: Arc<Readers<E::Reader>> =
            Arc::new(Readers::new(config.readers, meter.clone()));
        if let Some(open) = engine.opener() {
            readers.start(open, Checkpointing::of::<E>(&config), sends.clone());
        }
        let flushing = match flush {
            Some(flush) => Some(Flusher::Plain(flush)),
            None => engine
                .settled_flusher()
                .map(Flusher::Settled)
                .or_else(|| engine.flusher().map(Flusher::Plain)),
        };
        match flushing {
            Some(flush) => {
                let flush = Arc::new(flush);
                for _ in 0..config.flushers.max(1) {
                    let (s, m, f) = (sends.clone(), meter.clone(), flush.clone());
                    std::thread::Builder::new()
                        .name("amphora-flush".into())
                        .spawn(move || flusher(&s, &f, &m))?;
                }
            }
            None => sends.durable_as_committed.store(true, Ordering::Relaxed),
        }
        let told = sends.clone();
        std::thread::Builder::new()
            .name("amphora-notify".into())
            .spawn(move || notifier(&told))?;
        let (m, w, s, r) = (
            meter.clone(),
            watchers.clone(),
            sends.clone(),
            readers.clone(),
        );
        std::thread::Builder::new()
            .name("amphora-writer".into())
            .spawn(move || writer(engine, &rx, &config, &m, &w, &s, &r))?;
        Ok(Self {
            tx,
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
        if self.sends.disk_failed.load(Ordering::SeqCst) {
            return Err(Refused::Disk);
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
        self.tx
            .send(Msg::Rows(rows, keys, fate.clone(), queued))
            .map_err(|mpsc::SendError(back)| {
                // Never committed: nothing waits on it.
                if let Msg::Rows(_, keys, ..) = back {
                    self.sends.settled(&keys);
                    self.sends.wake(1, 0);
                }
                Refused::Stopped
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
                amphora_api::Refusal::Full { .. } => Refused::Full,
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
        let asked = Instant::now();
        if !self.sends.wait(key, until) {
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
        if self.sends.wait(key, until) {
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
        let asked = Instant::now();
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
        let asked = Instant::now();
        self.tx
            .send(Msg::Run(Box::new(move |e| {
                let _ = rtx.send(f(e));
            })))
            .map_err(|_| Refused::Stopped)?;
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
    }
}

fn notify(watchers: &Mutex<Vec<Watcher>>) {
    locked(watchers).retain(|w| w());
}

/// A batch taken off the queue and not yet committed: where its rows end among those pending, the
/// keys they are of, what becomes of them, and their charge, given back once their commit ends.
struct Batch {
    end: usize,
    keys: Vec<String>,
    fate: Arc<Fate>,
    _queued: Option<Charge>,
}

/// The writer: rows are committed as soon as nothing else waits in the queue (or at the commit's
/// row bound), so what came while it committed shares the next commit, in as many commits as the
/// engine needs to hold them (decision 23); a job commits what waits first, so it sees everything
/// sent before it. A commit that fails is tried again batch by batch.
fn writer<E: Engine>(
    mut engine: E,
    rx: &mpsc::Receiver<Msg<E>>,
    config: &Config,
    meter: &Meter,
    watchers: &Mutex<Vec<Watcher>>,
    sends: &Arc<Sends>,
    readers: &Readers<E::Reader>,
) {
    let mut pending: Vec<E::Row> = Vec::new();
    let mut batches: Vec<Batch> = Vec::new();
    // Commits made, which number the batches' fates.
    let mut commits = 0u64;
    let mut idle = config.idle_every;
    let commit = |engine: &mut E,
                  pending: &mut Vec<E::Row>,
                  batches: &mut Vec<Batch>,
                  commits: &mut u64| {
        if batches.is_empty() {
            return;
        }
        // A commit made: counted, its watchers told; its number, for its batches' fates.
        let made = |commits: &mut u64, written: usize, began: Instant| {
            *commits = commits.saturating_add(1);
            meter.committed(written, began.elapsed());
            notify(watchers);
            *commits
        };
        // The batches in as few commits as the engine takes them in (decision 23): `from` the
        // first batch not committed yet, `start` its first row.
        let (mut from, mut start) = (0usize, 0usize);
        while let Some(rest) = batches.get(from..).filter(|rest| !rest.is_empty()) {
            let ends: Vec<usize> = rest.iter().map(|b| b.end.saturating_sub(start)).collect();
            let began = Instant::now();
            let failure = match engine
                .apply_batches(pending.get(start..).unwrap_or_default(), &ends)
            {
                Ok((n, written)) => {
                    let n = n.min(rest.len());
                    match n.checked_sub(1).and_then(|last| rest.get(last)) {
                        Some(last) => {
                            let commit = made(commits, written, began);
                            for b in rest.iter().take(n) {
                                b.fate.state.store(commit, Ordering::Release);
                            }
                            start = last.end;
                            from = from.saturating_add(n);
                            continue;
                        }
                        None => {
                            anyhow::anyhow!("the engine committed none of {} batches", rest.len())
                        }
                    }
                }
                Err(e) => e,
            };
            tracing::warn!(target: "amphora.store", event = "commit_failed", error = %format!("{failure:#}"), batches = rest.len(), "a commit failed; its batches are tried one by one");
            // Each batch alone: one that can't be committed takes no other with it.
            for b in rest {
                let rows = pending.get(start..b.end).unwrap_or_default();
                start = b.end;
                let began = Instant::now();
                match engine.apply(rows) {
                    Ok(written) => {
                        let commit = made(commits, written, began);
                        b.fate.state.store(commit, Ordering::Release);
                    }
                    Err(e) => {
                        b.fate.state.store(FAILED, Ordering::Release);
                        let failed = meter.failed();
                        if failed.is_power_of_two() {
                            tracing::warn!(target: "amphora.store", event = "batch_failed", error = %format!("{e:#}"), failed, "a batch couldn't be committed; its sender is told");
                        }
                    }
                }
            }
            break;
        }
        pending.clear();
        // Senders to tell once their batches are durable, or that they failed.
        let telling: Vec<(Arc<Fate>, Option<u64>)> = batches
            .iter()
            .filter(|b| locked(&b.fate.then).is_some())
            .map(|b| {
                let state = b.fate.state.load(Ordering::Acquire);
                (
                    b.fate.clone(),
                    if state == FAILED { None } else { Some(state) },
                )
            })
            .collect();
        if !telling.is_empty() {
            sends.to_tell(telling.into_iter());
        }
        // Committed or failed: either way no read waits on it any longer.
        let n = u64::try_from(batches.len()).unwrap_or(u64::MAX);
        for b in batches.drain(..) {
            sends.settled(&b.keys);
        }
        sends.wake(n, *commits);
    };
    loop {
        // Rows pending are committed once the queue has nothing more for them at once.
        let wait = if pending.is_empty() {
            idle
        } else {
            Duration::ZERO
        };
        let got = rx.recv_timeout(wait);
        let began = Instant::now();
        let quiet = matches!(got, Err(mpsc::RecvTimeoutError::Timeout)) && pending.is_empty();
        match got {
            Ok(Msg::Rows(rows, keys, fate, queued)) => {
                pending.extend(rows);
                batches.push(Batch {
                    end: pending.len(),
                    keys,
                    fate,
                    _queued: queued,
                });
                if pending.len() >= config.commit_rows {
                    commit(&mut engine, &mut pending, &mut batches, &mut commits);
                    readers.restart_if_asked(|| engine.restart_log());
                }
            }
            Ok(Msg::Run(job)) => {
                commit(&mut engine, &mut pending, &mut batches, &mut commits);
                job(&mut engine);
                meter.ran();
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                commit(&mut engine, &mut pending, &mut batches, &mut commits);
                readers.restart_if_asked(|| engine.restart_log());
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                commit(&mut engine, &mut pending, &mut batches, &mut commits);
                readers.release();
                sends.stop();
                return;
            }
        }
        match engine.upkeep(quiet) {
            Ok(up) => {
                idle = up.again_in.unwrap_or(config.idle_every);
                match up.readers {
                    ForReaders::Keep => {}
                    ForReaders::Release => readers.release(),
                    ForReaders::Again => {
                        if let Some(open) = engine.opener() {
                            readers.start(open, Checkpointing::of::<E>(config), sends.clone());
                        }
                    }
                }
            }
            Err(e) => {
                tracing::error!(target: "amphora.store", event = "upkeep_failed", error = %format!("{e:#}"), "the engine's upkeep failed; the store stops");
                commit(&mut engine, &mut pending, &mut batches, &mut commits);
                readers.release();
                sends.stop();
                return;
            }
        }
        meter.held(began.elapsed());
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
}
