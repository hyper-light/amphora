//! Amphora: a log segment's file whose writes made while a flush of it runs are kept in memory
//! until a sync of the file writes them (docs/design/store.md, decision 47). On macOS a file's
//! `F_FULLFSYNC` holds every write and read of that file while it runs; a write kept here waits for
//! no flush, and a read of kept bytes is served from here. With no flush under way and nothing
//! kept, a write goes to the file with its own completion, as it would unwrapped ([`Route::File`]).
//! Every other write of the file the wrapper makes, of kept bytes, past the room, a truncate's or a
//! sync's, it waits on ([`IO::wait_for_completion`], which steps an asynchronous IO until they
//! end), so each has ended when the call that made it returns.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::error::CompletionError;
use crate::io::{
    Buffer, Completion, File, FileSyncType, SharedWalLockKind, SharedWalMappedRegion, IO,
};
use crate::storage::versioned::memory::Source;
use crate::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use crate::sync::{Mutex, RwLock};
use crate::{LimboError, Result};

/// What a log's segment files keep between them: at most `bound` bytes across both, every kept
/// byte charged to the memory budget too until it is let go (docs/design/store.md, decision 47).
/// A write neither has room for goes to the file, as unwrapped.
pub struct Room {
    bound: AtomicU64,
    held: Mutex<u64>,
    memory: Arc<dyn Source>,
}

impl Room {
    pub fn new(bound: u64, memory: Arc<dyn Source>) -> Self {
        Self {
            bound: AtomicU64::new(bound),
            held: Mutex::new(0),
            memory,
        }
    }

    /// The most bytes the files keep from now on; what they keep past it stays until let go.
    pub fn set_bound(&self, bound: u64) {
        self.bound.store(bound, Ordering::Release);
    }

    /// The bytes the files keep now.
    #[cfg(test)]
    pub fn held(&self) -> u64 {
        *self.held.lock()
    }

    /// `bytes` more kept, if the bound and the budget have room for them. A refusal of the budget's,
    /// whatever its reason, keeps nothing more: the write goes to the file.
    fn take(&self, bytes: u64) -> bool {
        let mut held = self.held.lock();
        let Some(after) = held.checked_add(bytes) else {
            return false;
        };
        if after > self.bound.load(Ordering::Acquire) || self.memory.take(KEPT, bytes).is_err() {
            return false;
        }
        *held = after;
        true
    }

    /// `bytes` the files took let go. A file gives back only what it took, so the count stops at
    /// zero.
    fn give(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        {
            let mut held = self.held.lock();
            *held = held.saturating_sub(bytes);
        }
        self.memory.give(bytes);
    }
}

/// What the budget is told the bytes are for.
const KEPT: &str = "the log's kept writes";

/// Kept writes by the offset each starts at; no two overlap, none is empty.
type Writes = BTreeMap<u64, Arc<Buffer>>;

/// Kept writes in the file, read from here until a flush that covers them and every flush begun
/// before it ended well (decision 9).
struct Batch {
    id: u64,
    writes: Writes,
    stage: Stage,
}

/// Where a batch's bytes are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// A sync took them and wrote them to the file; its flush is under way.
    Flushing(By),
    /// A write past the room or a truncate wrote them to the file while a flush was under way: the
    /// next sync's flush covers them.
    Written,
    /// A flush covering them ended well: let go once every older batch is.
    Flushed,
}

/// Whose flush a sync of the file is, which says what it waits for once its own flush ended well
/// ([`Kept::older_flushing`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum By {
    /// A sync of the file ([`File::sync`]): it waits for every flush of the file begun before it.
    File,
    /// A flush of the log, by its ticket in the database's order ([`WriteBackFile::sync_ordered`],
    /// [`Flushes`]): the database settles it only behind the flushes of every older ticket, so of
    /// the file's flushes begun before it, it waits for the file's own syncs and for the flushes of
    /// the log of newer tickets, which took their batches first.
    Log(u64),
}

#[derive(Default)]
struct Kept {
    /// Written since a sync last took what was kept: the newest bytes of their ranges.
    pending: Writes,
    /// Oldest first; a later batch's bytes are newer than an earlier one's. A run of flushed
    /// batches is one, and so is a run of written ones; a batch holding no bytes is a sync's, under
    /// way or flushed behind an older one still under way, so there are at most three a sync under
    /// way, and one more.
    flushing: VecDeque<Batch>,
    /// The bytes of `pending` and `flushing`, each charged to the log's [`Room`].
    bytes: u64,
    next_batch: u64,
    /// The syncs of the file under way, from taking what is kept to the end of their flush.
    syncs: u64,
    fault: Fault,
}

/// Whether the file refuses writes; once refused, never again taken.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Fault {
    #[default]
    None,
    /// A flush failed, a write of kept bytes failed, or the file was replaced under this one.
    /// After a failed flush the system may have dropped what it was writing (Linux marks such
    /// pages clean; docs/design/store.md, decision 9), and a later flush of the file may end well
    /// without writing them, so no later sync could say what is on disk: every later write,
    /// truncate and sync is refused. Kept bytes stay readable from here until the file is
    /// abandoned or dropped.
    Refused,
}

/// Where a write goes ([`WriteBackFile::write`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// No bytes: nothing to write.
    Nothing,
    /// No flush under way and nothing kept: to the file with the caller's completion, as
    /// unwrapped; it may still be under way when the write returns.
    File,
    /// Kept, within the room.
    Kept,
    /// Past the room: what is kept, then this, to the file.
    Through,
}

/// A segment file of the log, its writes kept while a flush runs (module docs).
pub struct WriteBackFile {
    file: Arc<dyn File>,
    io: Arc<dyn IO>,
    room: Arc<Room>,
    kept: RwLock<Kept>,
    /// Held across a sync's flush, from taking its batch to saying in `kept` how the file's sync
    /// ended: one sync of the file runs at a time. Linux reports a writeback error once to each
    /// open file (`errseq_t`, Documentation/filesystems/vfs.rst, "Handling errors during
    /// writeback"): of two syncs of one handle at once, the one that looks first takes the error
    /// and the other ends well on bytes the system dropped (decision 9). Taken before `writing`
    /// and `kept`, never while either is held; writes and reads never take it, so neither waits
    /// for a sync.
    syncing: Mutex<()>,
    /// Held while kept bytes go to the file, and across a write past the room and a truncate: the
    /// file takes writes in the order they were made, and a sync's flush begins only once every
    /// write before it reached the file.
    writing: Mutex<()>,
    /// Held by a sync waiting for the flushes begun before it, told each time one ends or the file
    /// comes to refuse writes ([`WriteBackFile::wait_older`]).
    settled: parking_lot::Mutex<()>,
    moved: parking_lot::Condvar,
}

fn past_end() -> LimboError {
    LimboError::InternalError("a write of the log reaches past the largest file offset".into())
}

pub(crate) fn refused() -> LimboError {
    LimboError::InternalError(
        "an earlier write or flush of the log's file failed, so what it kept may not be on disk: \
         the database must be opened again"
            .into(),
    )
}

fn short() -> LimboError {
    LimboError::CompletionError(CompletionError::IOError(
        std::io::ErrorKind::WriteZero,
        "a write of the log reached its file short",
    ))
}

/// The bytes a completion counted; a negative count is the error an IO completed it with
/// (io_uring's `-errno`).
fn counted(n: i64) -> Result<u64> {
    u64::try_from(n).map_err(|_| {
        LimboError::CompletionError(CompletionError::IOError(
            std::io::ErrorKind::Other,
            "a read or write of the log completed with an error count",
        ))
    })
}

/// The most bytes one write may carry: [`Completion::complete`] counts what a write wrote in an
/// `i32`, so a larger one's count would not fit it (`UnixFile::pwritev` and
/// `WindowsFile::pwritev` report theirs so).
fn largest_write() -> u64 {
    u64::from(i32::MAX.unsigned_abs())
}

fn end_of(at: u64, bytes: &Buffer) -> Result<u64> {
    at.checked_add(len_of(bytes)?).ok_or_else(past_end)
}

fn len_of(bytes: &Buffer) -> Result<u64> {
    u64::try_from(bytes.len()).map_err(|_| past_end())
}

fn total(writes: &Writes) -> Result<u64> {
    let mut sum = 0u64;
    for bytes in writes.values() {
        sum = sum.checked_add(len_of(bytes)?).ok_or_else(past_end)?;
    }
    Ok(sum)
}

/// The bytes of `bytes` (kept at `at`) from offset `from` to `to`, copied.
fn piece(at: u64, bytes: &Buffer, from: u64, to: u64) -> Result<Arc<Buffer>> {
    let start =
        usize::try_from(from.checked_sub(at).ok_or_else(past_end)?).map_err(|_| past_end())?;
    let stop = usize::try_from(to.checked_sub(at).ok_or_else(past_end)?).map_err(|_| past_end())?;
    let src = bytes.as_slice().get(start..stop).ok_or_else(past_end)?;
    let copy = Buffer::new_temporary(src.len());
    copy.as_mut_slice().copy_from_slice(src);
    Ok(Arc::new(copy))
}

/// The writes of `writes` overlapping `from..to`, by offset: none for an empty range.
fn overlapping(writes: &Writes, from: u64, to: u64) -> Result<Vec<(u64, Arc<Buffer>)>> {
    let mut found = Vec::new();
    if from >= to {
        return Ok(found);
    }
    for (&at, bytes) in writes.range(..to).rev() {
        if end_of(at, bytes)? <= from {
            break;
        }
        found.push((at, Arc::clone(bytes)));
    }
    found.reverse();
    Ok(found)
}

/// Takes `from..to` out of `writes`: a write inside it dropped, one across its ends cut to what
/// lies outside. The bytes taken out.
fn cut(writes: &mut Writes, from: u64, to: u64) -> Result<u64> {
    let mut freed = 0u64;
    for (at, old) in overlapping(writes, from, to)? {
        let end = end_of(at, &old)?;
        writes.remove(&at);
        let mut gone = len_of(&old)?;
        if at < from {
            let head = piece(at, &old, at, from)?;
            gone = gone.checked_sub(len_of(&head)?).ok_or_else(past_end)?;
            writes.insert(at, head);
        }
        if end > to {
            let tail = piece(at, &old, to, end)?;
            gone = gone.checked_sub(len_of(&tail)?).ok_or_else(past_end)?;
            writes.insert(to, tail);
        }
        freed = freed.checked_add(gone).ok_or_else(past_end)?;
    }
    Ok(freed)
}

/// Lays `bytes` (not empty) at `at` over `writes`, whose bytes in its range give way: the bytes
/// that gave way.
fn lay(writes: &mut Writes, at: u64, bytes: Arc<Buffer>) -> Result<u64> {
    let freed = cut(writes, at, end_of(at, &bytes)?)?;
    writes.insert(at, bytes);
    Ok(freed)
}

impl Kept {
    /// Keeps `bytes` (not empty, already charged) at `at`, newer than the kept bytes of its range:
    /// the bytes it took the place of, to give back.
    fn keep(&mut self, at: u64, bytes: Arc<Buffer>) -> Result<u64> {
        let len = len_of(&bytes)?;
        let freed = lay(&mut self.pending, at, bytes)?;
        self.bytes = self
            .bytes
            .checked_add(len)
            .and_then(|b| b.checked_sub(freed))
            .ok_or_else(past_end)?;
        Ok(freed)
    }

    /// `freed` bytes let go of.
    fn freed(&mut self, freed: u64) -> Result<u64> {
        self.bytes = self.bytes.checked_sub(freed).ok_or_else(past_end)?;
        Ok(freed)
    }

    /// Every kept write overlapping `from..to`, oldest first.
    fn reading(&self, from: u64, to: u64) -> Result<Vec<(u64, Arc<Buffer>)>> {
        let mut found = Vec::new();
        for batch in &self.flushing {
            found.extend(overlapping(&batch.writes, from, to)?);
        }
        found.extend(overlapping(&self.pending, from, to)?);
        Ok(found)
    }

    /// What is pending, now a batch being written for a flush `by`: its id and writes.
    fn take(&mut self, by: By) -> Result<(u64, Writes)> {
        let id = self.next_batch;
        self.next_batch = id.checked_add(1).ok_or_else(past_end)?;
        let writes = std::mem::take(&mut self.pending);
        self.flushing.push_back(Batch {
            id,
            writes: writes.clone(),
            stage: Stage::Flushing(by),
        });
        Ok((id, writes))
    }

    /// Whether a flush of the file begun before batch `id`'s still runs, of those a flush `by`
    /// waits for: of either kind for a sync of the file; for a flush of the log, the file's own
    /// syncs and the log's flushes of newer tickets ([`By::Log`]). One of an older ticket the
    /// database waits for, never this: a wait here is only ever for an older batch of a newer
    /// ticket, so no two flushes wait for each other.
    fn older_flushing(&self, id: u64, by: By) -> bool {
        self.flushing.iter().any(|b| {
            b.id < id
                && match (b.stage, by) {
                    (Stage::Flushing(By::File), _) | (Stage::Flushing(By::Log(_)), By::File) => {
                        true
                    }
                    (Stage::Flushing(By::Log(older)), By::Log(mine)) => older > mine,
                    (Stage::Written | Stage::Flushed, _) => false,
                }
        })
    }

    /// Batch `id`'s flush ended well, covering it and every batch written to the file before it:
    /// the batches up to the oldest whose flush is still under way are let go, never that one or a
    /// newer (decision 9). The bytes let go.
    fn synced(&mut self, id: u64) -> Result<u64> {
        let mut freed = 0u64;
        let mut kept: VecDeque<Batch> = VecDeque::with_capacity(self.flushing.len());
        for mut batch in std::mem::take(&mut self.flushing) {
            if batch.id == id || (batch.stage == Stage::Written && batch.id < id) {
                batch.stage = Stage::Flushed;
            }
            match kept.back_mut() {
                // Two flushed in a row are one: the newer's bytes over the older's.
                Some(last) if last.stage == Stage::Flushed && batch.stage == Stage::Flushed => {
                    for (at, bytes) in batch.writes {
                        let gone = lay(&mut last.writes, at, bytes)?;
                        freed = freed.checked_add(gone).ok_or_else(past_end)?;
                    }
                }
                _ => kept.push_back(batch),
            }
        }
        while kept.front().is_some_and(|b| b.stage == Stage::Flushed) {
            if let Some(batch) = kept.pop_front() {
                freed = freed
                    .checked_add(total(&batch.writes)?)
                    .ok_or_else(past_end)?;
            }
        }
        self.flushing = kept;
        self.freed(freed)
    }

    /// Batch `id`, written to the file by a write past the room or a truncate while a flush is
    /// under way: that flush failing may drop it from the system's cache (decision 9), so it stays
    /// readable from here until the next sync's flush, and every one begun before it, ended well.
    /// An empty batch holds nothing to keep; one after a written batch joins it, its bytes over
    /// the older's. The bytes let go.
    fn hold_written(&mut self, id: u64) -> Result<u64> {
        let Some(at) = self.flushing.iter().position(|b| b.id == id) else {
            return Ok(0);
        };
        let Some(mut batch) = self.flushing.remove(at) else {
            return Ok(0);
        };
        if batch.writes.is_empty() {
            return Ok(0);
        }
        let before = at.checked_sub(1).and_then(|b| self.flushing.get_mut(b));
        match before {
            Some(prev) if prev.stage == Stage::Written => {
                let mut freed = 0u64;
                for (at, bytes) in std::mem::take(&mut batch.writes) {
                    let gone = lay(&mut prev.writes, at, bytes)?;
                    freed = freed.checked_add(gone).ok_or_else(past_end)?;
                }
                prev.id = id;
                self.freed(freed)
            }
            _ => {
                batch.stage = Stage::Written;
                self.flushing.insert(at, batch);
                Ok(0)
            }
        }
    }

    /// Batch `id`, written to the file by a write past the room or a truncate, not a sync, with no
    /// flush under way: the file holds its bytes, newer than every older batch's, which give way
    /// to them. The bytes let go.
    fn written(&mut self, id: u64) -> Result<u64> {
        let Some(batch) = self
            .flushing
            .iter()
            .position(|b| b.id == id)
            .and_then(|at| self.flushing.remove(at))
        else {
            return Ok(0);
        };
        let mut freed = total(&batch.writes)?;
        self.freed(freed)?;
        for (&at, bytes) in &batch.writes {
            let gone = self.give_way(at, end_of(at, bytes)?)?;
            freed = freed.checked_add(gone).ok_or_else(past_end)?;
        }
        Ok(freed)
    }

    /// Batch `id` reached the file by a write past the room or a truncate: let go of with no flush
    /// under way ([`Kept::written`]), held until a flush covers it otherwise
    /// ([`Kept::hold_written`]). The bytes let go.
    fn wrote(&mut self, id: u64) -> Result<u64> {
        if self.syncs == 0 {
            return self.written(id);
        }
        self.hold_written(id)
    }

    /// Where a write of `want` bytes goes before the room is asked for them: [`Route::Kept`] while
    /// a flush runs or older bytes are kept.
    fn route(&self, want: u64) -> Result<Route> {
        if self.fault == Fault::Refused {
            return Err(refused());
        }
        if want == 0 {
            return Ok(Route::Nothing);
        }
        if self.syncs == 0 && self.pending.is_empty() && self.flushing.is_empty() {
            return Ok(Route::File);
        }
        Ok(Route::Kept)
    }

    /// Keeps `bytes` (none empty, `want` bytes together, already charged) from `at` on: whether
    /// they were, and the charged bytes to give back, those they took the place of and any not
    /// kept. A failure refuses every later write.
    fn keep_all(&mut self, at: u64, bytes: &[Arc<Buffer>], want: u64) -> (Result<()>, u64) {
        let before = self.bytes;
        let mut pos = at;
        let mut kept = Ok(());
        for b in bytes {
            match end_of(pos, b).and_then(|next| self.keep(pos, Arc::clone(b)).map(|_| next)) {
                Ok(next) => pos = next,
                Err(e) => {
                    self.fault = Fault::Refused;
                    kept = Err(e);
                    break;
                }
            }
        }
        // The room holds what the files keep: what was charged past that goes back.
        match before
            .checked_add(want)
            .and_then(|charged| charged.checked_sub(self.bytes))
        {
            Some(give) => (kept, give),
            None => {
                self.fault = Fault::Refused;
                (Err(past_end()), 0)
            }
        }
    }

    /// The flushing batches' bytes in `from..to` give way to the file's, which are newer: the
    /// bytes let go. A batch left empty goes, but for a sync's under way.
    fn give_way(&mut self, from: u64, to: u64) -> Result<u64> {
        let mut freed = 0u64;
        for batch in &mut self.flushing {
            let gone = cut(&mut batch.writes, from, to)?;
            freed = freed.checked_add(gone).ok_or_else(past_end)?;
        }
        self.flushing
            .retain(|b| matches!(b.stage, Stage::Flushing(_)) || !b.writes.is_empty());
        self.freed(freed)
    }

    /// Every later write, truncate and sync refused, for `e`.
    fn refuse<T>(&mut self, e: LimboError) -> Result<T> {
        self.fault = Fault::Refused;
        Err(e)
    }

    /// Batch `id` reached the file by a write past the room or a truncate, the file's bytes of
    /// `from..to` now the newest: whether it ended well, and the bytes let go, to give back to the
    /// room either way. Refused when a flush failed while it was written, nothing kept then let go;
    /// a failure here refuses every later write.
    fn let_go_written(&mut self, id: u64, from: u64, to: u64) -> (Result<()>, u64) {
        if self.fault == Fault::Refused {
            return (Err(refused()), 0);
        }
        let wrote = match self.wrote(id) {
            Ok(wrote) => wrote,
            Err(e) => return (self.refuse(e), 0),
        };
        match self
            .give_way(from, to)
            .and_then(|gone| wrote.checked_add(gone).ok_or_else(past_end))
        {
            Ok(freed) => (Ok(()), freed),
            Err(e) => (self.refuse(e), wrote),
        }
    }

    /// Where the kept bytes end.
    fn end(&self) -> Result<u64> {
        let mut end = 0u64;
        let lasts = self
            .flushing
            .iter()
            .filter_map(|b| b.writes.iter().next_back())
            .chain(self.pending.iter().next_back());
        for (&at, bytes) in lasts {
            end = end.max(end_of(at, bytes)?);
        }
        Ok(end)
    }
}

/// Whether `pieces` cover every byte of `from..to`.
fn covers(pieces: &[(u64, Arc<Buffer>)], from: u64, to: u64) -> Result<bool> {
    let mut spans = Vec::with_capacity(pieces.len());
    for (at, bytes) in pieces {
        spans.push((*at, end_of(*at, bytes)?));
    }
    spans.sort_unstable();
    let mut reached = from;
    for (start, end) in spans {
        if start > reached {
            break;
        }
        reached = reached.max(end);
    }
    Ok(reached >= to)
}

impl WriteBackFile {
    pub fn new(file: Arc<dyn File>, io: Arc<dyn IO>, room: Arc<Room>) -> Self {
        Self {
            file,
            io,
            room,
            kept: RwLock::new(Kept::default()),
            syncing: Mutex::new(()),
            writing: Mutex::new(()),
            settled: parking_lot::Mutex::new(()),
            moved: parking_lot::Condvar::new(),
        }
    }

    /// Lets go of everything kept without writing it: the file was replaced under this one
    /// (an external restore), whose bytes the kept ones would overwrite. Every later write and
    /// sync of this file is refused.
    pub fn abandon(&self) {
        let freed = {
            let _writing = self.writing.lock();
            let mut kept = self.kept.write();
            kept.pending.clear();
            kept.flushing.clear();
            kept.fault = Fault::Refused;
            std::mem::take(&mut kept.bytes)
        };
        self.room.give(freed);
        self.tell_waiting();
    }

    /// Whether the file refuses writes and syncs: a flush or a write of it failed, or it was
    /// abandoned ([`Fault::Refused`]).
    pub(crate) fn refuses(&self) -> bool {
        self.kept.read().fault == Fault::Refused
    }

    /// The syncs of the file under way ([`Kept::syncs`]).
    #[cfg(all(test, not(shuttle)))]
    pub(crate) fn syncs_under_way(&self) -> u64 {
        self.kept.read().syncs
    }

    /// Whether a flush holds the file's sync ([`WriteBackFile::syncing`]).
    #[cfg(all(test, not(shuttle)))]
    pub(crate) fn sync_held(&self) -> bool {
        self.syncing.try_lock().is_none()
    }

    /// Wakes the syncs waiting for older flushes to look again: one ended, or the file came to
    /// refuse writes. Called holding no lock of the file's.
    fn tell_waiting(&self) {
        drop(self.settled.lock());
        self.moved.notify_all();
    }

    /// Waits until no flush of the file begun before batch `id`'s, of those a flush `by` waits for
    /// ([`By`]), still runs: refused once the file refuses writes. It waits no longer than those
    /// flushes run, each ending, well or not, as its sync of the file does.
    fn wait_older(&self, id: u64, by: By) -> Result<()> {
        let mut settled = self.settled.lock();
        loop {
            {
                let kept = self.kept.read();
                if kept.fault == Fault::Refused {
                    return Err(refused());
                }
                if !kept.older_flushing(id, by) {
                    return Ok(());
                }
            }
            self.moved.wait(&mut settled);
        }
    }

    /// Writes what is kept to the file and flushes it, as the flush of the log of `ticket` in the
    /// database's order ([`Flushes`]): once this returns well, every write made before it began is
    /// on disk, and every sync of the file and every flush of the log of a newer ticket begun before
    /// it ended well; a flush of the log of an older ticket may still run, which the database waits
    /// for (decision 9). Refused once a flush or a write of the file failed.
    pub(crate) fn sync_ordered(&self, sync_type: FileSyncType, ticket: u64) -> Result<()> {
        self.sync_by(sync_type, By::Log(ticket))
    }

    /// A sync `by`, counted under way from taking what is kept to the end of its flush, then the
    /// wait for the older flushes it waits for.
    fn sync_by(&self, sync_type: FileSyncType, by: By) -> Result<()> {
        let syncing = Syncing::begin(self)?;
        let flushed = self.flush(sync_type, by);
        syncing.end();
        self.wait_older(flushed?, by)
    }

    /// Writes `buffers` at `at` and waits: the bytes the file says it wrote.
    fn write_at(&self, at: u64, buffers: Vec<Arc<Buffer>>) -> Result<u64> {
        let written = Arc::new(AtomicI64::new(0));
        let seen = Arc::clone(&written);
        let c = Completion::new_write(move |n| {
            if let Ok(n) = n {
                seen.store(i64::from(n), Ordering::Release);
            }
        });
        let c = self.file.pwritev(at, buffers, c)?;
        self.io.wait_for_completion(c)?;
        counted(written.load(Ordering::Acquire))
    }

    /// Writes `writes` to the file, each run of adjacent ones in one `pwritev` no larger than a
    /// write may be ([`largest_write`]), and waits.
    fn write_out(&self, writes: &Writes) -> Result<()> {
        let largest = largest_write();
        let mut runs: Vec<(u64, u64, Vec<Arc<Buffer>>)> = Vec::new();
        let mut run_end = None;
        for (&at, bytes) in writes {
            let len = len_of(bytes)?;
            match runs.last_mut() {
                Some((_, run_len, run))
                    if run_end == Some(at)
                        && run_len.checked_add(len).is_some_and(|l| l <= largest) =>
                {
                    *run_len = run_len.checked_add(len).ok_or_else(past_end)?;
                    run.push(Arc::clone(bytes));
                }
                _ => runs.push((at, len, vec![Arc::clone(bytes)])),
            }
            run_end = Some(end_of(at, bytes)?);
        }
        for (at, want, run) in runs {
            if self.write_at(at, run)? != want {
                return Err(short());
            }
        }
        Ok(())
    }

    /// Writes what is pending to the file in the order it was made, as one batch for a flush `by`,
    /// under the write lock the caller holds: the batch's id.
    fn write_pending(&self, by: By) -> Result<u64> {
        let (id, writes) = {
            let mut kept = self.kept.write();
            if kept.fault == Fault::Refused {
                return Err(refused());
            }
            kept.take(by)?
        };
        if let Err(e) = self.write_out(&writes) {
            self.kept.write().fault = Fault::Refused;
            return Err(e);
        }
        Ok(id)
    }

    /// Keeps the `want` bytes of `bytes` (none empty) at `at` while a flush runs or older bytes are
    /// kept, within the room: where the write goes. The room is asked with no lock on what is kept
    /// held, as the budget's take may ask the system for memory and reads of kept bytes wait on
    /// that lock; what is kept is looked at again once it is.
    fn route(&self, at: u64, bytes: &[Arc<Buffer>], want: u64) -> Result<Route> {
        let route = self.kept.read().route(want)?;
        if route != Route::Kept {
            return Ok(route);
        }
        if !self.room.take(want) {
            return Ok(Route::Through);
        }
        let (route, give) = {
            let mut kept = self.kept.write();
            match kept.route(want) {
                Ok(Route::Kept) => {
                    let (kept, give) = kept.keep_all(at, bytes, want);
                    (kept.map(|()| Route::Kept), give)
                }
                // What is kept changed while the room was asked: the write goes where it says now.
                route => (route, want),
            }
        };
        self.room.give(give);
        route
    }

    /// A write past the room: what is kept goes to the file first, then this, as every write did
    /// before writes were kept. The file then holds the newest bytes of its range, to which a
    /// flush under way gives way there; its completion runs once `kept` says so. A write that
    /// fails or ends short refuses every later write, its kept bytes staying readable from here.
    fn write_through(
        &self,
        at: u64,
        bytes: Vec<Arc<Buffer>>,
        want: u64,
        c: Completion,
    ) -> Result<Completion> {
        let count = i32::try_from(want).map_err(|_| past_end())?;
        let end = at.checked_add(want).ok_or_else(past_end)?;
        let written = {
            // Begun before the write lock is taken, so dropped after it is let go: an unwound
            // write tells the syncs waiting holding no lock of the file's.
            let outside = Outside::begin(self);
            let _writing = self.writing.lock();
            let held = Held::begin(self);
            // Its batch is written under the write lock, before any later one is taken: no sync
            // waits for it.
            let written = match self.write_pending(By::File) {
                Ok(id) => {
                    let written = self.write_at(at, bytes);
                    let mut kept = self.kept.write();
                    match written {
                        Ok(n) if n == want => kept.let_go_written(id, at, end),
                        Ok(_) => (kept.refuse(short()), 0),
                        Err(e) => (kept.refuse(e), 0),
                    }
                }
                Err(e) => (Err(e), 0),
            };
            held.end();
            outside.end();
            written
        };
        self.settle_written(written)?;
        c.complete(count);
        Ok(c)
    }

    /// What a write past the room or a truncate let go of given back to the room, and its failure
    /// told to the syncs waiting.
    fn settle_written(&self, (written, freed): (Result<()>, u64)) -> Result<()> {
        self.room.give(freed);
        if written.is_err() {
            self.tell_waiting();
        }
        written
    }

    fn write(&self, at: u64, bytes: Vec<Arc<Buffer>>, c: Completion) -> Result<Completion> {
        let bytes: Vec<Arc<Buffer>> = bytes.into_iter().filter(|b| !b.is_empty()).collect();
        let mut want = 0u64;
        for b in &bytes {
            want = want.checked_add(len_of(b)?).ok_or_else(past_end)?;
        }
        // Checked before anything is kept: its completion's count, and the offsets it reaches.
        let count = i32::try_from(want).map_err(|_| {
            LimboError::InvalidArgument(format!(
                "a write of the log of {want} bytes is larger than a write's completion counts"
            ))
        })?;
        at.checked_add(want).ok_or_else(past_end)?;
        let route = self.route(at, &bytes, want);
        if route.is_err() {
            self.tell_waiting();
        }
        match route? {
            Route::Nothing | Route::Kept => {
                c.complete(count);
                Ok(c)
            }
            Route::File => self.file.pwritev(at, bytes, c),
            Route::Through => self.write_through(at, bytes, want, c),
        }
    }

    /// What is kept written to the file, then the file flushed, for a flush `by`: its batch's id.
    /// What the batch kept is let go once every flush begun before it ended well too. A failed
    /// flush refuses every later write, truncate and sync before the next sync of the file begins
    /// ([`WriteBackFile::syncing`]), and one ending after it says nothing of what is on disk:
    /// refused too. So does one that unwinds ([`Held`]).
    fn flush(&self, sync_type: FileSyncType, by: By) -> Result<u64> {
        let _syncing = self.syncing.lock();
        let held = Held::begin(self);
        let flushed = self.flush_held(sync_type, by);
        held.end();
        flushed
    }

    /// [`WriteBackFile::flush`], the file's sync held.
    fn flush_held(&self, sync_type: FileSyncType, by: By) -> Result<u64> {
        let id = {
            let _writing = self.writing.lock();
            let held = Held::begin(self);
            let id = self.write_pending(by);
            held.end();
            id?
        };
        let flushed = self
            .file
            .sync(Completion::new_sync(|_| {}), sync_type)
            .and_then(|s| self.io.wait_for_completion(s));
        let freed = {
            let mut kept = self.kept.write();
            if let Err(e) = flushed {
                kept.fault = Fault::Refused;
                return Err(e);
            }
            if kept.fault == Fault::Refused {
                return Err(refused());
            }
            match kept.synced(id) {
                Ok(freed) => freed,
                Err(e) => {
                    kept.fault = Fault::Refused;
                    return Err(e);
                }
            }
        };
        self.room.give(freed);
        Ok(id)
    }
}

/// A sync of the file counted under way ([`Kept::syncs`]) from its making to its drop, however the
/// sync ends, the syncs waiting for older flushes told then. One dropped before its flush ended
/// ([`Syncing::end`]) unwound mid-flush, its batch left flushing for good: the file refuses writes
/// from then on, so no sync waits for that batch.
struct Syncing<'a> {
    file: &'a WriteBackFile,
    ended: bool,
}

impl<'a> Syncing<'a> {
    /// Refused once the file refuses writes: no sync is counted then.
    fn begin(file: &'a WriteBackFile) -> Result<Self> {
        let mut counted = file.kept.write();
        if counted.fault == Fault::Refused {
            return Err(refused());
        }
        counted.syncs = counted.syncs.checked_add(1).ok_or_else(past_end)?;
        Ok(Self { file, ended: false })
    }

    /// Its flush ended, well or not.
    fn end(mut self) {
        self.ended = true;
    }
}

impl Drop for Syncing<'_> {
    fn drop(&mut self) {
        {
            let mut kept = self.file.kept.write();
            // This sync's own count is in it, so it is at least one.
            if let Some(syncs) = kept.syncs.checked_sub(1) {
                kept.syncs = syncs;
            }
            if !self.ended {
                kept.fault = Fault::Refused;
            }
        }
        self.file.tell_waiting();
    }
}

/// A lock of the file's held: its sync ([`WriteBackFile::syncing`]) by a flush, or its write lock
/// ([`WriteBackFile::writing`]) by a flush writing its batch, a write past the room or a truncate.
/// One dropped before it ended
/// ([`Held::end`]) unwound under the lock: the file refuses writes before the lock is let go, so
/// nothing waiting for the lock takes a batch or reaches the file after it. [`Syncing`]'s drop, or
/// [`Outside`]'s, then tells the syncs waiting for older flushes, holding no lock of the file's.
struct Held<'a> {
    file: &'a WriteBackFile,
    ended: bool,
}

impl<'a> Held<'a> {
    fn begin(file: &'a WriteBackFile) -> Self {
        Self { file, ended: false }
    }

    /// What it did under the lock returned, well or not.
    fn end(mut self) {
        self.ended = true;
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.file.kept.write().fault = Fault::Refused;
        }
    }
}

/// A write past the room or a truncate under way, from taking its batch to saying in `kept` how it
/// reached the file. One dropped before it ended ([`Outside::end`]) unwound mid-write, its batch left
/// flushing for good: the file refuses writes from then on, marked before the write lock is let go
/// ([`Held`]), and the syncs waiting are told once it is.
struct Outside<'a> {
    file: &'a WriteBackFile,
    ended: bool,
}

impl<'a> Outside<'a> {
    fn begin(file: &'a WriteBackFile) -> Self {
        Self { file, ended: false }
    }

    /// What it wrote is said in `kept`, well or not.
    fn end(mut self) {
        self.ended = true;
    }
}

impl Drop for Outside<'_> {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        self.file.kept.write().fault = Fault::Refused;
        self.file.tell_waiting();
    }
}

impl File for WriteBackFile {
    fn lock_file(&self, exclusive: bool) -> Result<()> {
        self.file.lock_file(exclusive)
    }

    fn unlock_file(&self) -> Result<()> {
        self.file.unlock_file()
    }

    fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
        let dest = c.as_read().buf_arc();
        let end = end_of(pos, &dest)?;
        let pieces = self.kept.read().reading(pos, end)?;
        if pieces.is_empty() {
            return self.file.pread(pos, c);
        }
        let mut read = 0u64;
        if !covers(&pieces, pos, end)? {
            let n = Arc::new(AtomicI64::new(0));
            let seen = Arc::clone(&n);
            let under = Completion::new_read(Arc::clone(&dest), move |r| {
                if let Ok((_, got)) = r {
                    seen.store(i64::from(got), Ordering::Release);
                }
                None
            });
            let under = self.file.pread(pos, under)?;
            self.io.wait_for_completion(under)?;
            read = counted(n.load(Ordering::Acquire))?;
        }
        let out = dest.as_mut_slice();
        for (at, bytes) in &pieces {
            let from = pos.max(*at);
            let to = end.min(end_of(*at, bytes)?);
            let src = bytes
                .as_slice()
                .get(
                    usize::try_from(from.checked_sub(*at).ok_or_else(past_end)?)
                        .map_err(|_| past_end())?..,
                )
                .and_then(|s| s.get(..usize::try_from(to.saturating_sub(from)).ok()?))
                .ok_or_else(past_end)?;
            let off = usize::try_from(from.checked_sub(pos).ok_or_else(past_end)?)
                .map_err(|_| past_end())?;
            if let Some(gap) = out.get_mut(usize::try_from(read).map_err(|_| past_end())?..off) {
                gap.fill(0);
            }
            out.get_mut(off..)
                .and_then(|d| d.get_mut(..src.len()))
                .ok_or_else(past_end)?
                .copy_from_slice(src);
            read = read.max(to.checked_sub(pos).ok_or_else(past_end)?);
        }
        c.complete(i32::try_from(read).map_err(|_| past_end())?);
        Ok(c)
    }

    fn pread_inline(&self, pos: u64, dest: &mut [u8]) -> Result<Option<usize>> {
        let len = u64::try_from(dest.len()).map_err(|_| past_end())?;
        let end = pos.checked_add(len).ok_or_else(past_end)?;
        let pieces = self.kept.read().reading(pos, end)?;
        if pieces.is_empty() {
            return self.file.pread_inline(pos, dest);
        }
        // Kept bytes in the range: the read with a completion overlays them.
        Ok(None)
    }

    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
        self.write(pos, vec![buffer], c)
    }

    fn pwritev(&self, pos: u64, buffers: Vec<Arc<Buffer>>, c: Completion) -> Result<Completion> {
        self.write(pos, buffers, c)
    }

    /// Writes what is kept to the file, in one `pwritev` a run of adjacent writes, then flushes
    /// it and waits for every flush of the file begun before it: once this completes, every write
    /// made before it began is on disk. Refused once a flush or a write of the file failed
    /// ([`Fault::Refused`]), before or while it waited, every kept byte then staying readable from
    /// here (decision 9).
    fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
        self.sync_by(sync_type, By::File)?;
        c.complete(0);
        Ok(c)
    }

    fn size(&self) -> Result<u64> {
        let kept = self.kept.read().end()?;
        Ok(self.file.size()?.max(kept))
    }

    /// What is kept goes to the file first, then the file is cut; a flush under way keeps nothing
    /// past the cut. Its completion runs once `kept` says so. Refused once a flush or a write of
    /// the file failed; a failed cut refuses every later write.
    fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
        let cut = {
            // As in a write past the room: dropped once the write lock is let go.
            let outside = Outside::begin(self);
            let _writing = self.writing.lock();
            let held = Held::begin(self);
            let cut = match self.write_pending(By::File) {
                Ok(id) => {
                    let cut = self
                        .file
                        .truncate(len, Completion::new_trunc(|_| {}))
                        .and_then(|t| self.io.wait_for_completion(t));
                    let mut kept = self.kept.write();
                    match cut {
                        Ok(()) => kept.let_go_written(id, len, u64::MAX),
                        Err(e) => (kept.refuse(e), 0),
                    }
                }
                Err(e) => (Err(e), 0),
            };
            held.end();
            outside.end();
            cut
        };
        self.settle_written(cut)?;
        c.complete(0);
        Ok(c)
    }

    fn shared_wal_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<()> {
        self.file.shared_wal_lock_byte(offset, exclusive, kind)
    }

    fn shared_wal_try_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<bool> {
        self.file.shared_wal_try_lock_byte(offset, exclusive, kind)
    }

    fn shared_wal_unlock_byte(&self, offset: u64, kind: SharedWalLockKind) -> Result<()> {
        self.file.shared_wal_unlock_byte(offset, kind)
    }

    fn shared_wal_set_len(&self, len: u64) -> Result<()> {
        self.file.shared_wal_set_len(len)
    }

    fn shared_wal_map(&self, offset: u64, len: usize) -> Result<Box<dyn SharedWalMappedRegion>> {
        self.file.shared_wal_map(offset, len)
    }
}

impl Drop for WriteBackFile {
    /// What is kept goes to the file, unflushed, as the last handle on it closes, as each write
    /// did before writes were kept: a commit no flush covered survives the process's exit, though
    /// not a power cut. Nothing goes once the file refuses writes. Its bytes go back to the room
    /// either way.
    fn drop(&mut self) {
        let _writing = self.writing.lock();
        let refused = self.kept.read().fault == Fault::Refused;
        if !refused {
            if let Err(e) = self.write_pending(By::File) {
                tracing::error!(
                    target: "amphora.log",
                    event = "kept_writes_lost",
                    error = %e,
                    "the log's kept writes failed to reach its file as it closed"
                );
            }
        }
        let held = std::mem::take(&mut self.kept.write().bytes);
        self.room.give(held);
    }
}

/// What a flush of the log begun by [`crate::Database::flush_wal_settled`] is told once it
/// settles: `Ok` once it and every flush begun before it ended well, `Err` once one of them
/// failed or an external restore replaced the log. It runs on the thread that settles it, holding
/// no lock of the log's.
pub type Settle = Box<dyn FnOnce(Result<()>) + Send>;

/// The flushes of a log begun ([`crate::Database::flush_wal`]), by every caller alike, oldest
/// first, each with its prefix once it ended well: a prefix is made durable only once its flush and
/// every flush begun before it ended well (docs/design/store.md, decision 9). A run of those that
/// ended well is kept as its last, which makes the rest durable with it, so at most two a flush
/// under way are kept. Once one fails, every later flush is refused, as the log's files refuse
/// them ([`Fault::Refused`]), until an external restore starts the log again.
pub(crate) struct Flushes<P> {
    began: u64,
    /// The first ticket of the log as it is now: an older one is of files a restore replaced.
    since: u64,
    /// Every ticket before it settled well.
    retired: u64,
    under_way: VecDeque<(u64, Option<P>)>,
    /// The settle of the one flush that ended well while a flush begun before it still ran, with
    /// its ticket: told once that settles. Another flush ending so finds it taken, and its caller
    /// waits for its ticket as a synchronous one does ([`Flushes::ended_well`]).
    ahead: Option<(u64, Settle)>,
    failed: bool,
}

impl<P> Default for Flushes<P> {
    fn default() -> Self {
        Self {
            began: 0,
            since: 0,
            retired: 0,
            under_way: VecDeque::new(),
            ahead: None,
            failed: false,
        }
    }
}

impl<P> Flushes<P> {
    /// Refused once a flush failed.
    pub(crate) fn check(&self) -> Result<()> {
        if self.failed {
            return Err(refused());
        }
        Ok(())
    }

    /// A flush begins: its ticket.
    pub(crate) fn begin(&mut self) -> Result<u64> {
        self.check()?;
        let ticket = self.began;
        self.began = ticket.checked_add(1).ok_or_else(|| {
            LimboError::InternalError("past the most flushes a log counts".into())
        })?;
        self.under_way.push_back((ticket, None));
        Ok(ticket)
    }

    /// The flush of `ticket` failed: every later one is refused.
    pub(crate) fn failed(&mut self, ticket: u64) {
        if ticket >= self.since {
            self.failed = true;
        }
    }

    /// A file of the log refuses writes, a write, truncate or sync of it outside a flush of the log
    /// having failed: every flush not settled, and every later one, is refused.
    pub(crate) fn refuse(&mut self) {
        self.failed = true;
    }

    /// The flush of `ticket` ended well, `prefix` its target, `settle` what to tell once it settles:
    /// the prefix now durable, if any, and `settle` given back when another flush ahead holds the
    /// place ([`Flushes::ahead`]), for the caller to wait for its ticket ([`Flushes::settled`])
    /// and tell it then. Nothing is made durable once a flush failed: one ending after it says
    /// nothing of what is on disk.
    pub(crate) fn ended_well(
        &mut self,
        ticket: u64,
        prefix: P,
        settle: Option<Settle>,
    ) -> (Option<P>, Option<Settle>) {
        if self.failed {
            return (None, settle);
        }
        let mut prefix = Some(prefix);
        let mut kept = VecDeque::with_capacity(self.under_way.len());
        for (t, done) in self.under_way.drain(..) {
            let done = if t == ticket { prefix.take() } else { done };
            if done.is_some()
                && kept
                    .back()
                    .is_some_and(|(_, d): &(u64, Option<P>)| d.is_some())
            {
                kept.pop_back();
            }
            kept.push_back((t, done));
        }
        let mut durable = None;
        while kept.front().is_some_and(|(_, d)| d.is_some()) {
            durable = kept.pop_front().and_then(|(_, d)| d);
        }
        // Every ticket before the oldest under way, or every one begun, settled well.
        self.retired = kept.front().map_or(self.began, |(t, _)| *t);
        self.under_way = kept;
        (durable, settle.and_then(|settle| self.park(ticket, settle)))
    }

    /// `settle` kept to tell once `ticket` settles, when no other is ([`Flushes::ahead`]); given
    /// back otherwise, for its caller to wait for `ticket` and tell it then. `ticket` may have
    /// settled already: the caller asks [`Flushes::told`] before letting go of the lock.
    pub(crate) fn park(&mut self, ticket: u64, settle: Settle) -> Option<Settle> {
        if self.ahead.is_some() {
            return Some(settle);
        }
        self.ahead = Some((ticket, settle));
        None
    }

    /// The newest flush begun that has not settled, None once every one has: a flush with nothing
    /// of its own to make durable settles as it does (decision 9).
    pub(crate) fn newest_unsettled(&self) -> Option<u64> {
        self.under_way.back().map(|(t, _)| *t)
    }

    /// How the flush of `ticket` settled, None while it waits for an older one: well once it and
    /// every flush begun before it ended well, refused once one failed or a restore replaced the
    /// files it flushed.
    pub(crate) fn settled(&self, ticket: u64) -> Option<Result<()>> {
        if ticket < self.since {
            return Some(Err(LimboError::InternalError(
                "the log was restored while it was flushed: nothing it flushed is the log now"
                    .into(),
            )));
        }
        if ticket < self.retired {
            return Some(Ok(()));
        }
        if self.failed {
            return Some(Err(refused()));
        }
        None
    }

    /// The settle of the flush ahead and how it settled, once it has, to tell holding no lock.
    pub(crate) fn told(&mut self) -> Option<(Settle, Result<()>)> {
        let ticket = self.ahead.as_ref().map(|(t, _)| *t)?;
        let settled = self.settled(ticket)?;
        self.ahead.take().map(|(_, settle)| (settle, settled))
    }

    /// The log starts again on files an external restore put in place: no flush of the replaced
    /// ones counts, nor their failure.
    #[cfg(any(test, feature = "conn_raw_api"))]
    pub(crate) fn restart(&mut self) {
        self.since = self.began;
        self.under_way.clear();
        self.failed = false;
    }
}

#[cfg(all(test, not(shuttle)))]
mod tests {
    //! docs/design/store.md, decision 47 (CP-T1.1): a kept write is read back before any sync and
    //! reaches the file only at a sync, before its flush; a batch is let go only once a flush
    //! covering it and every one begun before it ended well, and a failed flush refuses every later
    //! write, truncate and sync while kept bytes stay readable (decision 9). Each flush here is a
    //! real sync on its own thread, held open by the disk.
    use super::*;
    use crate::io::MemoryIO;
    use crate::sync::atomic::AtomicBool;
    use crate::OpenFlags;

    /// Each flush of the disk by the order it began: held while its number is in `held`, failed
    /// once let go if it is in `failing`.
    #[derive(Default)]
    struct Gate {
        began: u64,
        held: Vec<u64>,
        failing: Vec<u64>,
    }

    /// The file under test's own file: counts its reads, records how long it was as each flush
    /// began, holds and fails flushes by their order, and can count writes without keeping them.
    struct Disk {
        file: Arc<dyn File>,
        fail_write: AtomicBool,
        /// Writes are counted one byte short, not kept.
        short_write: AtomicBool,
        /// Reads complete with an error's count.
        error_read: AtomicBool,
        /// A flush panics.
        panic_sync: AtomicBool,
        /// The next write or truncate, once it reached the disk, says so on the first, waits until
        /// the second says to go on, and panics.
        panic_next_write:
            Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
        /// Writes are counted, not kept: the largest one asked for, in bytes.
        discard: AtomicBool,
        largest_write: AtomicU64,
        reads: AtomicU64,
        sizes_at_sync: Mutex<Vec<u64>>,
        gate: Mutex<Gate>,
        moved: parking_lot::Condvar,
    }

    fn injected() -> LimboError {
        LimboError::CompletionError(CompletionError::IOError(
            std::io::ErrorKind::Other,
            "injected disk failure",
        ))
    }

    impl Disk {
        fn hold(&self, n: u64) {
            self.gate.lock().held.push(n);
        }
        fn fail(&self, n: u64) {
            self.gate.lock().failing.push(n);
        }
        fn let_go(&self, n: u64) {
            self.gate.lock().held.retain(|&h| h != n);
            self.moved.notify_all();
        }
        /// Waits for `n` flushes to have begun.
        fn began(&self, n: u64) {
            let mut gate = self.gate.lock();
            while gate.began < n {
                self.moved.wait(&mut gate);
            }
        }
        fn reads(&self) -> u64 {
            self.reads.load(Ordering::Acquire)
        }
        fn panic_if_told(&self) {
            let next = self.panic_next_write.lock().take();
            if let Some((reached, go)) = next {
                let _ = reached.send(());
                let _ = go.recv();
                panic!("the disk panics mid-write");
            }
        }
    }

    impl File for Disk {
        fn lock_file(&self, exclusive: bool) -> Result<()> {
            self.file.lock_file(exclusive)
        }
        fn unlock_file(&self) -> Result<()> {
            self.file.unlock_file()
        }
        fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
            self.reads.fetch_add(1, Ordering::AcqRel);
            if self.error_read.load(Ordering::Acquire) {
                // What io_uring counts a failed read: `-EIO`.
                c.complete(-5);
                return Ok(c);
            }
            self.file.pread(pos, c)
        }
        fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
            self.pwritev(pos, vec![buffer], c)
        }
        fn pwritev(
            &self,
            pos: u64,
            buffers: Vec<Arc<Buffer>>,
            c: Completion,
        ) -> Result<Completion> {
            self.panic_if_told();
            if self.fail_write.load(Ordering::Acquire) {
                return Err(injected());
            }
            let total: u64 = buffers.iter().map(|b| b.len() as u64).sum();
            self.largest_write.fetch_max(total, Ordering::AcqRel);
            if self.short_write.load(Ordering::Acquire) {
                c.complete(i32::try_from(total - 1).unwrap());
                return Ok(c);
            }
            if self.discard.load(Ordering::Acquire) {
                // As `UnixFile::pwritev` counts: what is past an `i32` comes back wrong.
                c.complete(i32::try_from(total).unwrap_or(i32::MIN));
                return Ok(c);
            }
            self.file.pwritev(pos, buffers, c)
        }
        fn sync(&self, c: Completion, sync_type: FileSyncType) -> Result<Completion> {
            self.sizes_at_sync.lock().push(self.file.size()?);
            let failing = {
                let mut gate = self.gate.lock();
                let n = gate.began;
                gate.began += 1;
                self.moved.notify_all();
                while gate.held.contains(&n) {
                    self.moved.wait(&mut gate);
                }
                gate.failing.contains(&n)
            };
            assert!(
                !self.panic_sync.load(Ordering::Acquire),
                "the disk panics mid-flush"
            );
            if failing {
                return Err(injected());
            }
            self.file.sync(c, sync_type)
        }
        fn size(&self) -> Result<u64> {
            self.file.size()
        }
        fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
            self.panic_if_told();
            self.file.truncate(len, c)
        }
    }

    fn disk(io: &Arc<dyn IO>, name: &str) -> Arc<Disk> {
        Arc::new(Disk {
            file: io.open_file(name, OpenFlags::Create, false).unwrap(),
            fail_write: AtomicBool::new(false),
            short_write: AtomicBool::new(false),
            error_read: AtomicBool::new(false),
            panic_sync: AtomicBool::new(false),
            panic_next_write: Mutex::new(None),
            discard: AtomicBool::new(false),
            largest_write: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            sizes_at_sync: Mutex::new(Vec::new()),
            gate: Mutex::new(Gate::default()),
            moved: parking_lot::Condvar::new(),
        })
    }

    /// A memory budget of `limit` bytes, counting what it holds.
    struct Budget {
        limit: u64,
        held: Mutex<u64>,
    }

    impl Source for Budget {
        fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
            let mut held = self.held.lock();
            *held = held
                .checked_add(bytes)
                .filter(|after| *after <= self.limit)
                .ok_or_else(|| LimboError::InternalError(format!("{what}: no room")))?;
            Ok(())
        }
        fn give(&self, bytes: u64) {
            let mut held = self.held.lock();
            *held = held.checked_sub(bytes).expect("gave back more than taken");
        }
        fn room(&self) -> Result<u64> {
            Ok(self.limit - *self.held.lock())
        }
    }

    fn budget(limit: u64) -> Arc<Budget> {
        Arc::new(Budget {
            limit,
            held: Mutex::new(0),
        })
    }

    fn wrap(io: &Arc<dyn IO>, disk: &Arc<Disk>, room: &Arc<Room>) -> Arc<WriteBackFile> {
        Arc::new(WriteBackFile::new(
            disk.clone(),
            Arc::clone(io),
            Arc::clone(room),
        ))
    }

    fn setup(bound: u64) -> (Arc<dyn IO>, Arc<Disk>, Arc<WriteBackFile>) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let disk = disk(&io, "t-wal");
        let room = Arc::new(Room::new(bound, budget(u64::MAX)));
        let kept = wrap(&io, &disk, &room);
        (io, disk, kept)
    }

    fn bytes(fill: u8, len: usize) -> Arc<Buffer> {
        let b = Buffer::new_temporary(len);
        b.as_mut_slice().fill(fill);
        Arc::new(b)
    }

    fn write(io: &Arc<dyn IO>, f: &dyn File, at: u64, fill: u8, len: usize) {
        let c = f
            .pwrite(at, bytes(fill, len), Completion::new_write(|_| {}))
            .unwrap();
        io.wait_for_completion(c).unwrap();
    }

    fn read(io: &Arc<dyn IO>, f: &dyn File, at: u64, len: usize) -> Vec<u8> {
        let got = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&got);
        let c = Completion::new_read(Arc::new(Buffer::new_temporary(len)), move |r| {
            let (buf, n) = r.unwrap();
            *seen.lock() = buf.as_slice()[..usize::try_from(n).unwrap()].to_vec();
            None
        });
        let c = f.pread(at, c).unwrap();
        io.wait_for_completion(c).unwrap();
        let out = got.lock().clone();
        out
    }

    fn sync(io: &Arc<dyn IO>, f: &dyn File) -> Result<()> {
        let c = f.sync(Completion::new_sync(|_| {}), FileSyncType::DataSync)?;
        io.wait_for_completion(c)
    }

    /// A flush of the log through `kept` on its own thread, as the database's flusher's
    /// ([`WriteBackFile::sync_ordered`]), the disk holding it open as flush `n`, once it began; its
    /// ticket is `n`, the flushes of the log begun in the order the disk flushes them.
    fn held_flush(
        disk: &Disk,
        kept: &Arc<WriteBackFile>,
        n: u64,
    ) -> std::thread::JoinHandle<Result<()>> {
        disk.hold(n);
        let kept = Arc::clone(kept);
        let flush = std::thread::spawn(move || kept.sync_ordered(FileSyncType::DataSync, n));
        disk.began(n + 1);
        flush
    }

    /// A flush of the log through `kept` on its own thread, as `ticket`, begun while another flush
    /// of the file runs: it waits for that one ([`WriteBackFile::syncing`]). Returns once it is
    /// counted under way ([`Kept::syncs`]), so it waits for the file's sync, not to begin.
    fn waiting_flush(
        kept: &Arc<WriteBackFile>,
        ticket: u64,
    ) -> std::thread::JoinHandle<Result<()>> {
        let counted = kept.kept.read().syncs + 1;
        let flush = std::thread::spawn({
            let kept = Arc::clone(kept);
            move || kept.sync_ordered(FileSyncType::DataSync, ticket)
        });
        // A hang guard only: the flush is counted as soon as its thread runs.
        let hang = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while kept.kept.read().syncs < counted {
            assert!(
                std::time::Instant::now() < hang,
                "flush {ticket} was never counted under way"
            );
            std::thread::yield_now();
        }
        flush
    }

    #[test]
    fn with_no_flush_under_way_a_write_goes_to_the_file() {
        let (io, disk, kept) = setup(1 << 20);
        write(&io, &*kept, 0, 7, 32);
        assert_eq!(read(&io, &*disk, 0, 32), vec![7; 32]);
        assert_eq!(kept.kept.read().bytes, 0);
    }

    #[test]
    fn a_write_while_a_flush_runs_is_read_back_and_reaches_the_file_before_the_next_flush() {
        let (io, disk, kept) = setup(1 << 20);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 7, 32);
        write(&io, &*kept, 32, 9, 64);
        assert_eq!(
            disk.size().unwrap(),
            0,
            "nothing reaches the file while the flush runs"
        );
        assert_eq!(kept.size().unwrap(), 96);
        let reads = disk.reads();
        assert_eq!(
            read(&io, &*kept, 0, 96),
            [vec![7; 32], vec![9; 64]].concat()
        );
        assert_eq!(disk.reads(), reads, "kept bytes are read from memory");
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        assert_eq!(
            disk.size().unwrap(),
            0,
            "a flush covers only what was written before it"
        );
        sync(&io, &*kept).unwrap();
        // The second flush began once both writes, the header's first, were in the file.
        assert_eq!(*disk.sizes_at_sync.lock(), vec![0, 96]);
        assert_eq!(
            read(&io, &*disk, 0, 96),
            [vec![7; 32], vec![9; 64]].concat()
        );
        assert_eq!(kept.kept.read().bytes, 0, "a flushed write is let go");
        write(&io, &*kept, 96, 3, 8);
        assert_eq!(
            read(&io, &*disk, 96, 8),
            vec![3; 8],
            "to the file again once nothing is kept"
        );
    }

    #[test]
    fn a_later_write_wins_over_the_kept_and_the_flushed_bytes_of_its_range() {
        let (io, disk, kept) = setup(1 << 20);
        write(&io, &*kept, 0, 1, 100);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 40, 2, 20);
        write(&io, &*kept, 50, 3, 20);
        let want = [vec![1; 40], vec![2; 10], vec![3; 20], vec![1; 30]].concat();
        assert_eq!(
            read(&io, &*kept, 0, 100),
            want,
            "file bytes under kept ones"
        );
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert_eq!(read(&io, &*disk, 0, 100), want);
        assert_eq!(kept.kept.read().bytes, 0);
    }

    #[test]
    fn truncate_cuts_kept_bytes_and_the_file() {
        let (io, disk, kept) = setup(1 << 20);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 4, 64);
        write(&io, &*kept, 64, 5, 64);
        let c = kept.truncate(32, Completion::new_trunc(|_| {})).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(kept.size().unwrap(), 32);
        assert_eq!(disk.size().unwrap(), 32);
        assert_eq!(
            read(&io, &*kept, 0, 128),
            vec![4; 32],
            "nothing past the cut"
        );
        write(&io, &*kept, 32, 6, 32);
        assert_eq!(
            read(&io, &*kept, 0, 64),
            [vec![4; 32], vec![6; 32]].concat()
        );
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
    }

    /// A flush under way holding a write of `0..32`, a newer write of `0..64` kept over it: a
    /// truncate to 32 keeps the newer's first half readable from memory, never the older's bytes
    /// under it, until a later flush covers it.
    #[test]
    fn truncate_keeps_the_head_of_a_flushing_write_it_cuts_into() {
        let (io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 32);
        disk.let_go(0);
        first.join().unwrap().unwrap();
        let older = held_flush(&disk, &kept, 1);
        write(&io, &*kept, 0, 4, 64);
        let c = kept.truncate(32, Completion::new_trunc(|_| {})).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(kept.size().unwrap(), 32);
        let reads = disk.reads();
        assert_eq!(read(&io, &*kept, 0, 32), vec![4; 32]);
        assert_eq!(
            disk.reads(),
            reads,
            "the newer write's kept head serves the read, not the file"
        );
        disk.let_go(1);
        older.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert_eq!(kept.kept.read().bytes, 0);
        assert_eq!(read(&io, &*disk, 0, 64), vec![4; 32]);
    }

    /// A write past the bound while a flush holds older bytes of its range: the flush's other bytes
    /// stay kept, and the writer's completion runs once a read sees the new bytes.
    #[test]
    fn a_write_past_the_bound_keeps_an_earlier_flushs_bytes_and_completes_once_readable() {
        let (io, disk, kept) = setup(64);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 64);
        disk.let_go(0);
        first.join().unwrap().unwrap();
        let flushing = held_flush(&disk, &kept, 1);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let c = {
            let (io, kept, seen) = (Arc::clone(&io), Arc::clone(&kept), Arc::clone(&seen));
            Completion::new_write(move |n| {
                assert_eq!(n.unwrap(), 16);
                *seen.lock() = read(&io, &*kept, 16, 16);
            })
        };
        let c = kept.pwrite(16, bytes(2, 16), c).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(
            *seen.lock(),
            vec![2; 16],
            "the writer's completion read its own bytes"
        );
        let want = [vec![1; 16], vec![2; 16], vec![1; 32]].concat();
        assert_eq!(read(&io, &*kept, 0, 64), want);
        assert_eq!(read(&io, &*disk, 0, 64), want);
        let reads = disk.reads();
        assert_eq!(read(&io, &*kept, 0, 16), vec![1; 16]);
        assert_eq!(
            disk.reads(),
            reads,
            "the flush under way still serves the bytes the write left"
        );
        assert_eq!(
            kept.kept.read().bytes,
            48,
            "only the overwritten 16 are let go"
        );
        disk.let_go(1);
        flushing.join().unwrap().unwrap();
        assert_eq!(kept.kept.read().bytes, 0);
    }

    #[test]
    fn a_write_past_the_bound_goes_to_the_file_after_what_was_kept() {
        let (io, disk, kept) = setup(64);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 64);
        assert_eq!(disk.size().unwrap(), 0);
        write(&io, &*kept, 0, 2, 32);
        // No room for 32 more: the kept 64 bytes went first, then this write, both in the file.
        assert_eq!(
            read(&io, &*disk, 0, 64),
            [vec![2; 32], vec![1; 32]].concat()
        );
        assert_eq!(
            kept.kept.read().bytes,
            32,
            "the flush under way may yet fail: what was kept stays, but for what the write overwrote"
        );
        assert_eq!(
            read(&io, &*kept, 0, 64),
            [vec![2; 32], vec![1; 32]].concat()
        );
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "a write past the bound flushes nothing"
        );
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert_eq!(kept.kept.read().bytes, 0, "let go once a flush covers it");
    }

    /// Decision 9: a failed flush may have lost what it wrote from the system's cache, and a later
    /// flush of the file may end well without writing it. Do: a flush held, a write kept, a second
    /// flush begun behind it; the held flush fails; then a sync, a write and a truncate. Expect:
    /// each refused, the waiting flush too, no flush past the failed one reaching the disk, and
    /// every kept byte read back from memory.
    #[test]
    fn after_a_failed_flush_every_write_truncate_and_sync_is_refused_and_kept_bytes_stay_readable()
    {
        let (io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 8, 48);
        let waiting = waiting_flush(&kept, 1);
        disk.fail(0);
        disk.let_go(0);
        assert!(
            matches!(first.join().unwrap(), Err(LimboError::CompletionError(_))),
            "the disk's failure"
        );
        assert!(
            matches!(waiting.join().unwrap(), Err(LimboError::InternalError(_))),
            "a flush waiting for the failed one says nothing of the disk"
        );
        let flushes = disk.sizes_at_sync.lock().len();
        assert_eq!(flushes, 1, "the waiting flush never reached the disk");
        assert!(matches!(
            sync(&io, &*kept),
            Err(LimboError::InternalError(_))
        ));
        assert!(matches!(
            kept.pwrite(48, bytes(1, 8), Completion::new_write(|_| {})),
            Err(LimboError::InternalError(_))
        ));
        assert!(matches!(
            kept.truncate(16, Completion::new_trunc(|_| {})),
            Err(LimboError::InternalError(_))
        ));
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            flushes,
            "no flush after the failed one reached the disk"
        );
        assert_eq!(
            kept.kept.read().bytes,
            48,
            "nothing is let go after a failed flush"
        );
        assert_eq!(kept.size().unwrap(), 48, "the refused truncate cut nothing");
        let reads = disk.reads();
        assert_eq!(read(&io, &*kept, 0, 48), vec![8; 48]);
        assert_eq!(disk.reads(), reads, "read from memory, not the file");
    }

    /// A write past the room that fails, or reaches the file short, while a flush holds older
    /// bytes of its range. Do: a flush holding 64 bytes, then a write of 16 inside them past the
    /// room, the disk failing it (or counting it short). Expect: the write refused, every later
    /// sync and write refused, and the flush's 64 bytes still kept and read from memory.
    #[test]
    fn a_write_past_the_room_that_fails_or_ends_short_refuses_later_writes_and_keeps_older_bytes() {
        for short in [false, true] {
            let (io, disk, kept) = setup(64);
            let first = held_flush(&disk, &kept, 0);
            write(&io, &*kept, 0, 1, 64);
            disk.let_go(0);
            first.join().unwrap().unwrap();
            let flushing = held_flush(&disk, &kept, 1);
            if short {
                disk.short_write.store(true, Ordering::Release);
            } else {
                disk.fail_write.store(true, Ordering::Release);
            }
            let through = kept.pwrite(16, bytes(2, 16), Completion::new_write(|_| {}));
            assert!(through.is_err(), "short {short}: the write fails");
            disk.short_write.store(false, Ordering::Release);
            disk.fail_write.store(false, Ordering::Release);
            assert!(
                sync(&io, &*kept).is_err(),
                "short {short}: no later sync says the write is on disk"
            );
            assert!(kept
                .pwrite(64, bytes(3, 8), Completion::new_write(|_| {}))
                .is_err());
            assert_eq!(kept.kept.read().bytes, 64, "short {short}");
            let reads = disk.reads();
            assert_eq!(read(&io, &*kept, 0, 64), vec![1; 64], "short {short}");
            assert_eq!(disk.reads(), reads, "short {short}: read from memory");
            disk.let_go(1);
            assert!(flushing.join().unwrap().is_err());
        }
    }

    /// A write past the room while a flush runs puts the kept bytes in the file before that flush
    /// ends. Do: a flush held, 48 bytes kept, then a write of 32 past the room; the held flush
    /// fails. Expect: the 48 bytes still kept and read from memory, as the failure may have dropped
    /// them from the system's cache.
    #[test]
    fn kept_bytes_a_write_past_the_room_wrote_stay_kept_while_an_older_flush_may_fail() {
        let (io, disk, kept) = setup(64);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 48);
        write(&io, &*kept, 48, 2, 32);
        assert_eq!(
            read(&io, &*disk, 0, 80),
            [vec![1; 48], vec![2; 32]].concat(),
            "past the room: what was kept, then the write, to the file"
        );
        disk.fail(0);
        disk.let_go(0);
        assert!(first.join().unwrap().is_err());
        assert_eq!(kept.kept.read().bytes, 48);
        let reads = disk.reads();
        assert_eq!(read(&io, &*kept, 0, 48), vec![1; 48]);
        assert_eq!(disk.reads(), reads, "read from memory, not the file");
    }

    /// The same, the held flush ending well. Expect: the 48 bytes kept until a flush begun after
    /// the write ends well, then let go.
    #[test]
    fn kept_bytes_a_write_past_the_room_wrote_are_let_go_once_a_later_flush_covers_them() {
        let (io, disk, kept) = setup(64);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 48);
        write(&io, &*kept, 48, 2, 32);
        disk.let_go(0);
        first.join().unwrap().unwrap();
        assert_eq!(
            kept.kept.read().bytes,
            48,
            "the held flush began before they reached the file"
        );
        sync(&io, &*kept).unwrap();
        assert_eq!(kept.kept.read().bytes, 0);
        assert_eq!(
            read(&io, &*kept, 0, 80),
            [vec![1; 48], vec![2; 32]].concat()
        );
    }

    /// A read of the file under kept bytes whose completion counts an error (io_uring's
    /// `-errno`). Expect: the read fails, never served as zeros.
    #[test]
    fn a_read_under_kept_bytes_whose_count_is_an_error_fails() {
        let (io, disk, kept) = setup(1 << 20);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 16);
        disk.error_read.store(true, Ordering::Release);
        let c = Completion::new_read(Arc::new(Buffer::new_temporary(32)), |_| None);
        assert!(kept.pread(0, c).is_err());
        disk.error_read.store(false, Ordering::Release);
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
    }

    /// A sync whose disk panics mid-flush leaves no sync counted under way, and its batch, left
    /// flushing, waited for by no sync (`rev-w2-wb-r4-agy` P3): the file refuses every later sync.
    #[test]
    fn a_sync_that_unwinds_leaves_no_sync_counted() {
        let (io, disk, kept) = setup(1 << 20);
        disk.panic_sync.store(true, Ordering::Release);
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = sync(&io, &*kept);
        }));
        assert!(unwound.is_err());
        assert_eq!(kept.kept.read().syncs, 0);
        disk.panic_sync.store(false, Ordering::Release);
        assert!(kept.refuses(), "its batch never ends: the file refuses");
        assert!(
            sync(&io, &*kept).is_err(),
            "a later sync is refused rather than waiting for it"
        );
    }

    /// Decisions 9 and 47 (`rev-w2-wb-r6` P3): a flush unwinding mid-flush refuses writes before it
    /// lets go of the file's sync, so no sync behind it takes a batch or reaches the disk, which
    /// may tell it nothing of what the unwound one lost. Do: a flush held on the disk; what is kept
    /// held for reading, so the flush's refusal waits on it; the disk panicking as the flush is let
    /// go. Expect: once its refusal waits, the flush still holds the file's sync; it unwinds; the
    /// file refuses, no sync counted.
    #[test]
    fn a_flush_unwinding_holds_the_files_sync_until_it_refused_the_file() {
        let (_io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        disk.panic_sync.store(true, Ordering::Release);
        let read = kept.kept.read();
        disk.let_go(0);
        // A hang guard only: a read fails once a write of what is kept waits.
        let hang = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while kept.kept.try_read().is_some() {
            assert!(
                std::time::Instant::now() < hang,
                "the unwinding flush never refused the file"
            );
            std::thread::yield_now();
        }
        assert!(
            kept.syncing.try_lock().is_none(),
            "the unwinding flush holds the file's sync until it refused the file"
        );
        drop(read);
        assert!(first.join().is_err(), "the disk panicked mid-flush");
        assert!(kept.refuses());
        assert_eq!(kept.kept.read().syncs, 0);
    }

    /// Decisions 9 and 47: a flush waiting for one that unwinds mid-flush is refused and never
    /// reaches the disk. Do: a flush held on the disk; a write; a flush of a newer ticket counted
    /// under way behind it; the disk panicking as the first is let go. Expect: the first holds the
    /// file's sync while on the disk; it unwinds; the waiting flush is refused and never on the
    /// disk; the file refuses, no sync counted.
    #[test]
    fn a_flush_unwinding_refuses_the_flush_waiting_for_its_sync_of_the_file() {
        let (io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 6, 32);
        let waiting = waiting_flush(&kept, 1);
        assert!(
            kept.syncing.try_lock().is_none(),
            "the held flush holds the file's sync while on the disk"
        );
        disk.panic_sync.store(true, Ordering::Release);
        disk.let_go(0);
        assert!(first.join().is_err(), "the disk panicked mid-flush");
        assert!(
            matches!(waiting.join().unwrap(), Err(LimboError::InternalError(_))),
            "the waiting flush is refused"
        );
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "the waiting flush never reached the disk"
        );
        assert!(kept.refuses());
        assert_eq!(kept.kept.read().syncs, 0);
    }

    /// Decisions 9 and 47 (`rev-w2-wb-r7-agy` P4): a write past the room or a truncate unwinding
    /// under the write lock refuses writes before it lets go of the lock, so no flush waiting for
    /// the lock takes a batch or reaches the disk after it. Do, for each: a flush held on the disk,
    /// so a write finds no room; the write or truncate, its disk panicking once it holds the write
    /// lock; what is kept held for reading as it unwinds, so its refusal waits on it. Expect: once
    /// its refusal waits, it still holds the write lock; it unwinds; the file refuses, and the held
    /// flush is refused.
    #[test]
    fn a_write_unwinding_holds_the_write_lock_until_it_refused_the_file() {
        for truncate in [false, true] {
            let (io, disk, kept) = setup(0);
            let first = held_flush(&disk, &kept, 0);
            let (reached_tx, reached) = std::sync::mpsc::channel();
            let (go, go_rx) = std::sync::mpsc::channel();
            *disk.panic_next_write.lock() = Some((reached_tx, go_rx));
            let unwinding = std::thread::spawn({
                let (io, kept) = (Arc::clone(&io), Arc::clone(&kept));
                move || {
                    if truncate {
                        let c = kept.truncate(0, Completion::new_trunc(|_| {})).unwrap();
                        io.wait_for_completion(c).unwrap();
                    } else {
                        write(&io, &*kept, 0, 6, 32);
                    }
                }
            });
            // A hang guard only: it reaches the disk as soon as its thread runs, and its refusal
            // waits on the read held here once it unwinds.
            let hang = std::time::Duration::from_secs(10);
            reached
                .recv_timeout(hang)
                .expect("it reached the disk holding the write lock");
            let read = kept.kept.read();
            go.send(()).unwrap();
            let until = std::time::Instant::now() + hang;
            while kept.kept.try_read().is_some() {
                assert!(
                    std::time::Instant::now() < until,
                    "truncate {truncate}: it never refused the file"
                );
                std::thread::yield_now();
            }
            assert!(
                kept.writing.try_lock().is_none(),
                "truncate {truncate}: it holds the write lock until it refused the file"
            );
            drop(read);
            assert!(
                unwinding.join().is_err(),
                "truncate {truncate}: the disk panicked"
            );
            assert!(kept.refuses(), "truncate {truncate}");
            disk.let_go(0);
            assert!(
                first.join().unwrap().is_err(),
                "truncate {truncate}: the held flush is refused"
            );
        }
    }

    /// Decisions 9 and 47 (`rev-w2-wb-r8-agy` P4): a flush unwinding as it writes what was kept,
    /// under the write lock, refuses writes before it lets go of the lock, as a write past the room
    /// or a truncate does, so no write or truncate waiting for the lock reaches the disk after it.
    /// Do: a flush held on the disk; a write, kept; the held flush let go; a second flush, its disk
    /// panicking once it holds the write lock writing what was kept; what is kept held for reading
    /// as it unwinds, so its refusal waits on it. Expect: once its refusal waits, it still holds
    /// the write lock; it unwinds; the file refuses.
    #[test]
    fn a_flush_unwinding_as_it_writes_what_was_kept_holds_the_write_lock_until_it_refused_the_file()
    {
        let (io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 6, 32);
        assert_eq!(disk.size().unwrap(), 0, "the write is kept");
        disk.let_go(0);
        first.join().unwrap().unwrap();
        let (reached_tx, reached) = std::sync::mpsc::channel();
        let (go, go_rx) = std::sync::mpsc::channel();
        *disk.panic_next_write.lock() = Some((reached_tx, go_rx));
        let unwinding = std::thread::spawn({
            let kept = Arc::clone(&kept);
            move || kept.sync_ordered(FileSyncType::DataSync, 1)
        });
        // A hang guard only: it reaches the disk as soon as its thread runs, and its refusal waits
        // on the read held here once it unwinds.
        let hang = std::time::Duration::from_secs(10);
        reached
            .recv_timeout(hang)
            .expect("its write of what was kept reached the disk holding the write lock");
        let read = kept.kept.read();
        go.send(()).unwrap();
        let until = std::time::Instant::now() + hang;
        while kept.kept.try_read().is_some() {
            assert!(
                std::time::Instant::now() < until,
                "it never refused the file"
            );
            std::thread::yield_now();
        }
        assert!(
            kept.writing.try_lock().is_none(),
            "it holds the write lock until it refused the file"
        );
        drop(read);
        assert!(unwinding.join().is_err(), "the disk panicked");
        assert!(kept.refuses());
    }

    /// Decision 9 across the database's order of flushes and the file's (`rev-w2-wb-r4-agy` P0
    /// #1): the flush of the log of ticket 1 takes its batch first; the flush of ticket 0, begun
    /// earlier in the database's order, takes the next one. Do: ticket 1's flush held on the disk,
    /// failing; a write; ticket 0's flush on its own thread; ticket 1's flush let go. Expect:
    /// ticket 0's flush waits for ticket 1's sync of the file and is refused, never well, as the
    /// database would otherwise settle it, the oldest, well.
    #[test]
    fn a_flush_of_an_older_ticket_waits_for_an_older_batch_of_a_newer_one_and_is_refused_with_it() {
        let (io, disk, kept) = setup(1 << 20);
        write(&io, &*kept, 0, 1, 32);
        disk.hold(0);
        disk.fail(0);
        let newer = waiting_flush(&kept, 1);
        disk.began(1);
        write(&io, &*kept, 32, 2, 32);
        let older = waiting_flush(&kept, 0);
        disk.let_go(0);
        assert!(newer.join().unwrap().is_err(), "ticket 1's flush failed");
        assert!(
            older.join().unwrap().is_err(),
            "ticket 0's flush is refused once the older batch of ticket 1 fails"
        );
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "ticket 0's flush waited for ticket 1's and never reached the disk"
        );
    }

    /// Decision 9's order across flushes begun by different callers. Do: two flushes begun, the
    /// newer ending first, then the older; then three more, one failing, and one after it.
    /// Expect: nothing durable until the older ends, then the newer's prefix; after the failure,
    /// every flush refused, one ending well included; after a restart, flushes again.
    #[test]
    fn flushes_make_durable_only_in_the_order_they_began_and_refuse_every_one_after_a_failure() {
        let mut flushes = Flushes::<u64>::default();
        let older = flushes.begin().unwrap();
        let newer = flushes.begin().unwrap();
        assert_eq!(
            flushes.ended_well(newer, 20, None).0,
            None,
            "the older is under way"
        );
        assert!(flushes.settled(newer).is_none(), "the newer waits for it");
        assert_eq!(flushes.ended_well(older, 10, None).0, Some(20));
        assert!(matches!(flushes.settled(newer), Some(Ok(()))));
        let (a, b, c) = (
            flushes.begin().unwrap(),
            flushes.begin().unwrap(),
            flushes.begin().unwrap(),
        );
        assert_eq!(flushes.ended_well(b, 40, None).0, None);
        assert_eq!(flushes.ended_well(c, 50, None).0, None);
        assert_eq!(
            flushes.under_way.len(),
            2,
            "a run that ended well is kept as its last"
        );
        flushes.failed(a);
        assert_eq!(flushes.ended_well(a, 30, None).0, None, "the older failed");
        for t in [a, b, c] {
            assert!(
                matches!(flushes.settled(t), Some(Err(_))),
                "flush {t} is refused: the older failed"
            );
        }
        assert!(flushes.begin().is_err(), "every later flush is refused");
        let stale = b;
        flushes.restart();
        let fresh = flushes.begin().unwrap();
        flushes.failed(stale);
        assert_eq!(
            flushes.ended_well(fresh, 70, None).0,
            Some(70),
            "a replaced file's failure counts for nothing after a restart"
        );
        assert!(
            matches!(flushes.settled(stale), Some(Err(_))),
            "a replaced file's flush never settles well"
        );
    }

    /// Settles told across callers (decision 9; `rev-w2-wb-r3-agy` P0 #1). Do: a synchronous
    /// flush begun, then two flushes with settles ending well behind it, then the older ending
    /// well; again with the older failing. Expect: the first settle kept and told well only once the
    /// older ended well, the second given back for its caller to wait; once the older fails, the
    /// kept settle told the refusal, never well.
    #[test]
    fn a_settle_is_told_only_once_every_older_flush_of_any_caller_settled() {
        let told = Arc::new(Mutex::new(Vec::new()));
        let settle = |name: &'static str| -> Settle {
            let told = Arc::clone(&told);
            Box::new(move |r: Result<()>| told.lock().push((name, r.is_ok())))
        };
        let mut flushes = Flushes::<u64>::default();
        let shipper = flushes.begin().unwrap();
        let store = flushes.begin().unwrap();
        let next = flushes.begin().unwrap();
        let (durable, unkept) = flushes.ended_well(store, 20, Some(settle("store")));
        assert!(
            durable.is_none() && unkept.is_none(),
            "kept, ahead of the older"
        );
        assert!(flushes.told().is_none(), "the shipper's flush still runs");
        let (_, unkept) = flushes.ended_well(next, 30, Some(settle("next")));
        let unkept = unkept.expect("one settle waits ahead at a time");
        assert_eq!(flushes.ended_well(shipper, 10, None).0, Some(30));
        let (s, r) = flushes.told().expect("the store's flush settled");
        s(r);
        unkept(flushes.settled(next).expect("settled with the shipper's"));
        assert_eq!(*told.lock(), vec![("store", true), ("next", true)]);

        told.lock().clear();
        let shipper = flushes.begin().unwrap();
        let store = flushes.begin().unwrap();
        let (_, unkept) = flushes.ended_well(store, 50, Some(settle("store")));
        assert!(unkept.is_none());
        flushes.failed(shipper);
        let (s, r) = flushes.told().expect("the failure settles it");
        s(r);
        assert_eq!(
            *told.lock(),
            vec![("store", false)],
            "a flush ending well after an older one began is never told well once that one fails"
        );
    }

    /// A sync of the file, as a checkpoint's (`CheckpointState::SyncWal`) or `WalFile::sync` is,
    /// while an older flush runs and then fails (decision 9; `rev-w2-wb-r3-agy` P0 #2). Do: flush 0
    /// held, failing; a write; a second sync on its own thread; then flush 0 let go. Expect: the
    /// second sync waits for flush 0's sync of the file and is refused once it fails, never well,
    /// never reaching the disk.
    #[test]
    fn a_sync_waits_for_an_older_flush_and_is_refused_when_it_fails() {
        let (io, disk, kept) = setup(1 << 20);
        write(&io, &*kept, 0, 1, 32);
        disk.fail(0);
        let older = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 32, 2, 32);
        let newer = {
            let (io, kept) = (Arc::clone(&io), Arc::clone(&kept));
            std::thread::spawn(move || sync(&io, &*kept))
        };
        disk.let_go(0);
        assert!(older.join().unwrap().is_err(), "the older flush failed");
        assert!(
            newer.join().unwrap().is_err(),
            "a sync begun while an older flush runs is refused once it fails"
        );
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "the second sync never reached the disk"
        );
    }

    /// Writes past the room and truncates while a flush runs (`rev-w2-wb-r3-agy` P1 #3). Do: flush
    /// 0 held; eight times a kept write of `0..32` then a write of 128 bytes past the room; a kept
    /// write and a truncate to 16; flush 0 let go and the file synced. Expect: at most two batches
    /// kept throughout, none empty but the flush's; the written batches' bytes charged once, the
    /// newest 32, then 16; once the flushes end nothing kept, nothing charged, and a write goes to
    /// the file.
    #[test]
    fn writes_past_the_room_while_a_flush_runs_keep_a_bounded_list_of_batches() {
        let (io, disk, kept) = setup(64);
        let flusher = held_flush(&disk, &kept, 0);
        for i in 0..8u8 {
            write(&io, &*kept, 0, i, 32);
            write(&io, &*kept, 1000, i, 128);
            let k = kept.kept.read();
            assert!(k.flushing.len() <= 2, "{} batches kept", k.flushing.len());
            assert!(
                k.flushing
                    .iter()
                    .all(|b| matches!(b.stage, Stage::Flushing(_)) || !b.writes.is_empty()),
                "no empty batch is kept"
            );
            drop(k);
            assert_eq!(kept.room.held(), 32, "the newest 32 bytes, charged once");
        }
        write(&io, &*kept, 0, 9, 32);
        let c = kept.truncate(16, Completion::new_trunc(|_| {})).unwrap();
        io.wait_for_completion(c).unwrap();
        assert!(kept.kept.read().flushing.len() <= 2);
        assert_eq!(kept.room.held(), 16);
        assert_eq!(read(&io, &*kept, 0, 16), vec![9; 16]);
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert_eq!(kept.kept.read().route(1).unwrap(), Route::File);
        assert_eq!(kept.room.held(), 0);
        assert_eq!(read(&io, &*disk, 0, 16), vec![9; 16]);
    }

    /// Flushes begun while one runs wait for its sync of the file: none ends before it or lets go
    /// of anything, and once it fails every one waiting is refused and nothing is let go at all.
    #[test]
    fn flushes_begun_while_one_runs_wait_for_it_and_let_go_of_nothing_once_it_fails() {
        let (io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 32);
        let older = waiting_flush(&kept, 1);
        write(&io, &*kept, 32, 2, 32);
        let newer = waiting_flush(&kept, 2);
        assert_eq!(
            kept.kept.read().bytes,
            64,
            "the waiting flushes wait for the one under way"
        );
        let reads = disk.reads();
        let want = [vec![1; 32], vec![2; 32]].concat();
        assert_eq!(read(&io, &*kept, 0, 64), want);
        assert_eq!(disk.reads(), reads);
        disk.fail(0);
        disk.let_go(0);
        assert!(first.join().unwrap().is_err());
        assert!(
            older.join().unwrap().is_err(),
            "a flush ending after the failure is refused"
        );
        assert!(newer.join().unwrap().is_err());
        assert!(sync(&io, &*kept).is_err(), "and every later one");
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "no flush after the failed one reached the disk"
        );
        assert_eq!(
            kept.kept.read().bytes,
            64,
            "nothing is let go after the failure"
        );
        assert_eq!(read(&io, &*kept, 0, 64), want);
    }

    #[test]
    fn a_failed_write_of_kept_bytes_refuses_every_later_write_and_sync() {
        let (io, disk, kept) = setup(1 << 20);
        let first = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 8, 48);
        disk.fail_write.store(true, Ordering::Release);
        let failing = {
            let (io, kept) = (Arc::clone(&io), Arc::clone(&kept));
            std::thread::spawn(move || sync(&io, &*kept))
        };
        disk.let_go(0);
        let _ = first.join().unwrap();
        assert!(failing.join().unwrap().is_err());
        disk.fail_write.store(false, Ordering::Release);
        assert!(
            sync(&io, &*kept).is_err(),
            "no sync reports the unwritten bytes durable"
        );
        assert!(kept
            .pwrite(48, bytes(1, 8), Completion::new_write(|_| {}))
            .is_err());
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "nothing more was flushed"
        );
        assert_eq!(read(&io, &*kept, 0, 48), vec![8; 48]);
    }

    /// A write of no bytes, alone or among others, changes nothing kept.
    #[test]
    fn a_write_of_no_bytes_keeps_every_kept_byte() {
        let (io, disk, kept) = setup(1 << 20);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 100);
        write(&io, &*kept, 50, 9, 0);
        write(&io, &*kept, 0, 9, 0);
        let c = kept
            .pwritev(
                100,
                vec![bytes(9, 0), bytes(2, 4), bytes(9, 0)],
                Completion::new_write(|n| assert_eq!(n.unwrap(), 4)),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();
        let want = [vec![1; 100], vec![2; 4]].concat();
        let reads = disk.reads();
        assert_eq!(read(&io, &*kept, 0, 104), want);
        assert_eq!(disk.reads(), reads);
        assert_eq!(kept.kept.read().bytes, 104);
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert_eq!(read(&io, &*disk, 0, 104), want);
        assert_eq!(kept.kept.read().bytes, 0);
    }

    /// `Completion::complete` counts a write's bytes in an `i32`: a write past that is refused
    /// before anything of it is kept.
    #[test]
    fn a_write_larger_than_a_completion_counts_is_refused_before_it_is_kept() {
        let (io, disk, kept) = setup(u64::MAX);
        let flusher = held_flush(&disk, &kept, 0);
        let mib = bytes(5, 1 << 20);
        let past = usize::try_from(i32::MAX).unwrap() / mib.len() + 1;
        let buffers = vec![mib; past];
        assert!(kept
            .pwritev(0, buffers, Completion::new_write(|_| {}))
            .is_err());
        assert_eq!(kept.kept.read().bytes, 0);
        assert!(
            read(&io, &*kept, 0, 8).is_empty(),
            "nothing of it is read back"
        );
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
    }

    /// Adjacent kept writes reach the file in runs no larger than a completion counts.
    #[test]
    fn kept_writes_reach_the_file_in_runs_a_completion_counts() {
        let (io, disk, kept) = setup(u64::MAX);
        disk.discard.store(true, Ordering::Release);
        let flusher = held_flush(&disk, &kept, 0);
        let mib = bytes(5, 1 << 20);
        let per_write = usize::try_from(i32::MAX).unwrap() / mib.len();
        let mut at = 0u64;
        for _ in 0..2 {
            let c = kept
                .pwritev(
                    at,
                    vec![Arc::clone(&mib); per_write],
                    Completion::new_write(|_| {}),
                )
                .unwrap();
            io.wait_for_completion(c).unwrap();
            at += (per_write * mib.len()) as u64;
        }
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert!(disk.largest_write.load(Ordering::Acquire) <= i32::MAX as u64);
        assert_eq!(kept.kept.read().bytes, 0);
    }

    /// The last handle on the file writes what it keeps to the file, unflushed.
    #[test]
    fn a_dropped_file_writes_what_it_kept_unflushed() {
        let (io, disk, kept) = setup(1 << 20);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 3, 16);
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        assert_eq!(disk.size().unwrap(), 0);
        drop(kept);
        assert_eq!(read(&io, &*disk, 0, 16), vec![3; 16]);
        assert_eq!(
            disk.sizes_at_sync.lock().len(),
            1,
            "dropping flushes nothing"
        );
    }

    /// Every kept byte is charged to the memory budget until it is let go; a write the budget has
    /// no room for goes to the file.
    #[test]
    fn kept_bytes_are_charged_to_the_memory_budget_and_a_write_past_its_room_goes_through() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let disk = disk(&io, "t-wal");
        let memory = budget(64);
        let room = Arc::new(Room::new(u64::MAX, memory.clone()));
        let kept = wrap(&io, &disk, &room);
        let flusher = held_flush(&disk, &kept, 0);
        write(&io, &*kept, 0, 1, 64);
        assert_eq!(*memory.held.lock(), 64);
        assert_eq!(disk.size().unwrap(), 0);
        write(&io, &*kept, 64, 2, 8);
        assert_eq!(
            read(&io, &*disk, 0, 72),
            [vec![1; 64], vec![2; 8]].concat(),
            "past the budget's room: what was kept, then the write, to the file"
        );
        assert_eq!(
            *memory.held.lock(),
            64,
            "what reached the file while the flush runs stays charged until a flush covers it"
        );
        disk.let_go(0);
        flusher.join().unwrap().unwrap();
        sync(&io, &*kept).unwrap();
        assert_eq!(
            *memory.held.lock(),
            0,
            "what reached the file is given back"
        );
        assert_eq!(room.held(), 0);
    }

    /// The bound is the log's, across both segments' files.
    #[test]
    fn both_segments_files_share_one_bound() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let (first_disk, second_disk) = (disk(&io, "t-wal"), disk(&io, "t-wal2"));
        let memory = budget(u64::MAX);
        let room = Arc::new(Room::new(64, memory.clone()));
        let first = wrap(&io, &first_disk, &room);
        let second = wrap(&io, &second_disk, &room);
        let first_flush = held_flush(&first_disk, &first, 0);
        let second_flush = held_flush(&second_disk, &second, 0);
        write(&io, &*first, 0, 1, 48);
        write(&io, &*second, 0, 2, 32);
        assert_eq!(first_disk.size().unwrap(), 0, "within the bound: kept");
        assert_eq!(
            read(&io, &*second_disk, 0, 32),
            vec![2; 32],
            "48 kept beside it leave no room for 32 more of 64"
        );
        assert_eq!(room.held(), 48);
        assert_eq!(*memory.held.lock(), 48);
        for (disk, flush) in [(&first_disk, first_flush), (&second_disk, second_flush)] {
            disk.let_go(0);
            flush.join().unwrap().unwrap();
        }
        drop(first);
        drop(second);
        assert_eq!(read(&io, &*first_disk, 0, 48), vec![1; 48]);
        assert_eq!(room.held(), 0, "a dropped file gives back what it kept");
        assert_eq!(*memory.held.lock(), 0);
    }
}
