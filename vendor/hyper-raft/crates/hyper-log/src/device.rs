//! The log's file and what is done with it: the I/O the log's owner asks for, done by a caller
//! that waits on the frame's answer or by the log's I/O thread (`serve`), never by the owner's.
//! The device is one owner's: it travels with the job, in a [`Carrier`], to the thread that does
//! it and comes back to the owner with the completion (hyper-raft CLAUDE.md §1, the sans-io rule's
//! exception).
//!
//! The way back is the thread's, not the job's: each thread that does jobs holds its own [`Lines`]
//! to the owner, the I/O thread's and each handle's a caller does its frame's I/O through (`Log`,
//! `GroupLog`, `LogOpener`), and lends them to each job it does. The carrier and the device hold
//! no channel, so nothing that goes back to the owner holds a way back to itself, and no drop runs
//! itself (mantle CLAUDE.md §10). A caller is handed its frame's I/O through a job slot of its own
//! ([`Slot`]), never its reply port: the I/O holds the tickets of the frame's callers, which hold
//! reply ports.
//!
//! The completion comes back through the owner's returns, which wake no one: the owner reads them
//! before every message it takes, so anything a caller sends after hearing an answer the device
//! gave is heard after the completion that freed its room, as when the writer answered under its
//! lock. The thread that did the job wakes the owner only when the completion leaves the owner
//! something to answer (a frame another frame will confirm, a failure, a sweep, a read, a look),
//! or when the owner waits on the job, which it says through its wake (`wake.rs`). So a write
//! whose frame confirms itself, with no one else submitting, crosses from its caller to the owner
//! and back: the owner sleeps once and the caller once, as mantle's writer and its caller did.
//!
//! The operations of a frame are mantle's, in mantle's order: the frame, its persist record, then
//! one flush, nothing after a failed write, and a failed flush never retried (mantle
//! docs/design/raft-log.md §3). The thread that flushed a frame finishes it as mantle's writer
//! did, without handing back first: the frame before it is confirmed by this one's record, so its
//! callers are answered; then, unless the owner has said another frame follows
//! (`Device::follows`), this frame is confirmed on its own, as the owner would have had it be,
//! and its callers are answered too. The owner hears of the flush before the confirmation is
//! written, and publishes the frame then, as the writer published a frame once flushed. Each
//! answer goes out only after the owner's inbox holds the message that frees its room, so a
//! caller that submits again on hearing it finds the room given back, as it did when the writer
//! answered under its lock.

use std::any::Any;
use std::cell::RefCell;
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, sync_channel};

use hyper_block::block::{Barrier, BlockFile};
use hyper_block::buf::{AlignedBuf, Alignment, Pool};

use crate::format::{self, FRAME_HEADER_BYTES, FRAME_HEADER_LEN, Owned};
use crate::owner::Message;
use crate::recover::{Found, Reader, Segment};
use crate::stats::{self, Timing};
use crate::ticket::{Answer, Ticket, Waiting};
use crate::{Entry, LogError};

/// Jobs the owner holds for the device at most: one write-path job (a sweep, a frame or a
/// confirmation), one read of entries and one caller's look at the file, each of which the owner
/// keeps to one at a time.
pub(crate) const JOBS: usize = 3;

/// Frames the owner may say another follows for before the device looks: the frame on the device,
/// and a stale word about the frame before, which the device drops.
pub(crate) const MORE: usize = 2;

/// Concurrent transfers in one Linux AIO frame batch: frame buffer and persist record
/// (`Device::frame_aio`).
#[cfg(target_os = "linux")]
const AIO_WRITES: usize = 2;

/// Number of in-flight AIO batches per [`Device`]: one frame job executes at a time.
#[cfg(target_os = "linux")]
const AIO_BATCHES: usize = 1;

/// Jobs the I/O thread's queue holds at most: the owner has one job out at a time, and gives the
/// next only once the last is back, which the I/O thread took from its queue before doing it.
pub(crate) const REQUESTS: usize = 1;

/// A look at the file a caller runs on the thread that holds the device.
pub(crate) type Look<F> = Box<dyn FnOnce(&F) + Send>;

/// Where a thread that does the log's jobs reaches the owner: its inbox, the slot for a frame's
/// word that it is flushed while the device confirms it (`owner::Owner::flushes`), its returns,
/// and its wake's slot, which the thread fills to wake an owner that waits on the job back
/// (`wake.rs`). Every thread that does jobs holds its own and lends it to the job (module docs).
pub(crate) struct Lines<F> {
    pub(crate) inbox: SyncSender<Message<F>>,
    pub(crate) flushed: SyncSender<Completion>,
    pub(crate) returns: SyncSender<Box<Carrier<F>>>,
    pub(crate) wake: SyncSender<()>,
}

impl<F> Clone for Lines<F> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
            flushed: self.flushed.clone(),
            returns: self.returns.clone(),
            wake: self.wake.clone(),
        }
    }
}

/// A caller's job slot, both ends: where the owner puts the frame's I/O for a caller that waits on
/// its answer from the moment it submits, before telling it so through its port
/// (`ticket::Reply::Job`).
pub(crate) type Slot<F> = (SyncSender<Box<Carrier<F>>>, Receiver<Box<Carrier<F>>>);

/// Jobs a slot holds: a caller is handed at most the one frame its submission is in.
const SLOT_JOBS: usize = 1;

thread_local! {
    /// This thread's free job slots, at most one for each type of file of a log it waited on a
    /// write to: a thread waits on one write at a time.
    static SLOTS: RefCell<Vec<Box<dyn Any>>> = const { RefCell::new(Vec::new()) };
}

/// A free job slot of this thread's for a log of `F`, or a new one.
pub(crate) fn slot<F: 'static>() -> Box<Slot<F>> {
    SLOTS
        .try_with(|slots| {
            let mut slots = slots.try_borrow_mut().ok()?;
            let at = slots.iter().position(|slot| slot.is::<Slot<F>>())?;
            slots.swap_remove(at).downcast::<Slot<F>>().ok()
        })
        .ok()
        .flatten()
        .unwrap_or_else(|| Box::new(sync_channel(SLOT_JOBS)))
}

/// Keeps a job slot, its caller answered and the slot empty, for this thread's next write.
pub(crate) fn keep_slot<F: 'static>(slot: Box<Slot<F>>) {
    let _ = SLOTS.try_with(|slots| {
        if let Ok(mut slots) = slots.try_borrow_mut() {
            slots.push(slot);
        }
    });
}

/// Waits on `waiting` for the answer of a submission whose caller does its frame's I/O when told
/// to: the owner puts it in `slot`, and it goes back to the owner through `lines`. The caller keeps
/// the slot until its answer, which only that I/O gives, so the job is never left in a slot no one
/// reads.
pub(crate) fn wait_doing<F: BlockFile + Send + 'static>(
    waiting: &Waiting,
    slot: &Receiver<Box<Carrier<F>>>,
    lines: &Lines<F>,
) -> Result<Answer, LogError> {
    waiting.wait_doing(|| {
        // The owner puts the job in the slot before it tells the caller.
        if let Ok(carrier) = slot.try_recv() {
            carrier.run(lines);
        }
    })
}

/// A job and the device on their way to the thread that does it, and the completion and the
/// device on their way back: one box, kept by the owner from job to job.
pub(crate) struct Carrier<F> {
    pub(crate) job: Option<Job<F>>,
    pub(crate) device: Option<Device<F>>,
    pub(crate) completion: Option<Completion>,
}

impl<F> Carrier<F> {
    pub(crate) fn new(job: Job<F>, device: Device<F>) -> Self {
        Self {
            job: Some(job),
            device: Some(device),
            completion: None,
        }
    }
}

thread_local! {
    /// The answers a job gives once the owner holds its completion, kept by each thread that does
    /// jobs from one job to the next: at most one frame's updates and the frame's before it.
    static ANSWERS: RefCell<Vec<Answering>> = const { RefCell::new(Vec::new()) };
}

impl<F: BlockFile + Send + 'static> Carrier<F> {
    /// Does the job, gives the owner back the device and the completion through `lines`, the
    /// doing thread's own, and gives the answers the job gave.
    pub(crate) fn run(mut self: Box<Self>, lines: &Lines<F>) {
        let (Some(job), Some(mut device)) = (self.job.take(), self.device.take()) else {
            return;
        };
        let mut answers = ANSWERS
            .try_with(|a| a.try_borrow_mut().map(|mut a| std::mem::take(&mut *a)).ok())
            .ok()
            .flatten()
            .unwrap_or_default();
        let completion = device.execute(job, &mut answers, lines);
        // A confirmation that held answered every caller it confirms: the owner has only room to
        // give back and the frame to settle, which it does before the next message it takes.
        let tell = !matches!(completion, Completion::Confirm { result: Ok(()), .. });
        self.completion = Some(completion);
        self.device = Some(device);
        #[cfg(test)]
        pause::here(pause::At::Done);
        // The owner holds the completion before anyone hears an answer the job gave; should the
        // owner have gone, the answers are dropped and each caller hears the log closed.
        if lines.returns.send(self).is_ok() {
            #[cfg(test)]
            pause::here(pause::At::Back);
            // Otherwise the owner hears the job back before its next message, unless it waits on
            // the job, which the thread that fills its wake's slot tells it (`wake.rs`).
            if tell || crate::wake::claim(|| lines.wake.try_send(()).is_ok()) {
                let _ = lines.inbox.send(Message::Returned);
            }
            for answering in answers.drain(..) {
                answering.durable();
            }
        }
        answers.clear();
        let _ = ANSWERS.try_with(|a| {
            if let Ok(mut a) = a.try_borrow_mut() {
                *a = answers;
            }
        });
    }
}

/// The log's I/O thread: it does the jobs no caller does. It ends once the owner has.
pub(crate) fn serve<F: BlockFile + Send + 'static>(
    requests: &Receiver<Box<Carrier<F>>>,
    lines: &Lines<F>,
) {
    while let Ok(carrier) = requests.recv() {
        carrier.run(lines);
    }
}

/// A test's pause of a thread's next job where a thread the OS preempts may stop: done with the
/// device not yet given back, or given back with the owner not yet woken (`wake.rs`).
#[cfg(test)]
pub(crate) mod pause {
    use std::cell::RefCell;
    use std::sync::mpsc::{Receiver, SyncSender};

    /// Where a job pauses.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum At {
        /// Done, the device not yet given back.
        Done,
        /// Back in the owner's returns, the owner not yet woken.
        Back,
    }

    /// A pause: where, where the thread says it paused, and where it hears it may go on.
    type Pause = (At, SyncSender<()>, Receiver<()>);

    thread_local! {
        /// This thread's pause for its next job.
        static NEXT: RefCell<Option<Pause>> = const { RefCell::new(None) };
    }

    /// Pauses this thread's next job `at`: `paused` hears it, and the thread goes on once `go`
    /// hears or is gone.
    pub(crate) fn next(at: At, paused: SyncSender<()>, go: Receiver<()>) {
        let _ = NEXT.try_with(|next| *next.borrow_mut() = Some((at, paused, go)));
    }

    /// Pauses here if this thread's next job pauses `at`.
    pub(super) fn here(at: At) {
        let pause = NEXT
            .try_with(|next| {
                let mut next = next.borrow_mut();
                let here = next.as_ref().is_some_and(|(when, ..)| *when == at);
                if here { next.take() } else { None }
            })
            .ok()
            .flatten();
        if let Some((_, paused, go)) = pause {
            let _ = paused.send(());
            let _ = go.recv();
        }
    }
}

/// One caller's answer for an update of a frame: its ticket, and the entries a handle's write
/// gets back.
pub(crate) struct Answering {
    pub(crate) ticket: Ticket,
    pub(crate) entries: Vec<Entry>,
}

impl Answering {
    /// Answers the update durable.
    pub(crate) fn durable(mut self) {
        self.ticket.answer(Ok(Answer::Durable(self.entries)));
    }
}

/// What the owner asks of the device.
pub(crate) enum Job<F> {
    /// A frame, and its persist record, then one flush; then the frame before is answered and,
    /// unless another frame follows, this one confirmed and answered.
    Frame(Frame),
    /// A confirmation: a persist record written again, then one flush, then its frame answered.
    Confirm {
        record: AlignedBuf,
        record_at: u64,
        these: Vec<Answering>,
    },
    /// A piece of the slot past the file's last written with zeros ahead of its first frame, while
    /// the owner has nothing else for the device (`owner::write`'s fill ahead): `len` bytes at
    /// `at`, then, with `flush`, the slot's last piece, one flush. The slot's blocks are then
    /// written and the file's length covers them, so every frame in it is an overwrite the file
    /// system need not log: a flush of the device's cache alone, and a confirmation that is one FUA
    /// write where the device has FUA. On ext4 and XFS a write into an unwritten extent converts
    /// it, a change the journal must commit (fallocate(2), "Allocating disk space"; the kernel's
    /// fs/iomap/direct-io.c takes no FUA path for an unwritten extent or a write past the file's
    /// size), so allocating the slot is not enough: it is written. Zeros past the last frame read
    /// as no frame, as the end of the file does (`recover::Reader::frame_at`: neither magic has a
    /// zero byte).
    Fill {
        at: u64,
        len: u64,
        flush: bool,
    },
    /// The tail's frames, read through a window of a segment and decoded.
    Sweep {
        segment: Segment,
        offset: u64,
        end: u64,
    },
    /// Entries read back from the file.
    Read(Reads),
    Look(Look<F>),
}

/// A frame for the device.
pub(crate) struct Frame {
    pub(crate) frame: AlignedBuf,
    pub(crate) at: u64,
    pub(crate) record: AlignedBuf,
    pub(crate) record_at: u64,
    /// The frame's sequence.
    pub(crate) sequence: u64,
    /// The frame's own confirmation, written over its record should no frame follow.
    pub(crate) confirm: AlignedBuf,
    /// The answers of the frame before, which this frame's record confirms.
    pub(crate) before: Vec<Answering>,
    /// The answers of this frame's updates.
    pub(crate) these: Vec<Answering>,
    /// Another frame is known to follow (when laid out, or observed via `self.more`).
    pub(crate) more: bool,
}

/// What the device answers.
pub(crate) enum Completion {
    /// A frame flushed, or failed. With `confirming`, the device goes on to confirm it on its
    /// own, and a `Confirm` completion follows with the device.
    Frame {
        frame: AlignedBuf,
        record: AlignedBuf,
        /// The frame's own confirmation, unless the device is writing it.
        confirm: AlignedBuf,
        result: Result<(), LogError>,
        /// The frame's writes and flush, timed.
        timing: Timing,
        confirming: bool,
        /// Answers not given: the frame before's when the frame failed, and this frame's unless
        /// the device is confirming it. Emptied lists come back for later frames.
        before: Vec<Answering>,
        these: Vec<Answering>,
    },
    Confirm {
        record: AlignedBuf,
        result: Result<(), LogError>,
        these: Vec<Answering>,
        /// The confirmation's write and flush, timed.
        timing: Timing,
    },
    Sweep(Result<SweptSegment, LogError>),
    /// A piece of a fill ahead written, flushed with the slot's last piece, or failed.
    Fill {
        result: Result<(), LogError>,
        /// Its write and flush, timed.
        timing: Timing,
    },
    Read(Reads),
    Looked,
}

/// What a sweep read from the tail segment: its verified frames in order, plus any group IDs
/// that still have an un-removed inner `entry_crc`-corrupt record in this segment after
/// replay-order [`Owned::Removed`] clearing.
pub(crate) struct SweptSegment {
    pub(crate) frames: Vec<Swept>,
    pub(crate) active_corrupt: Vec<u128>,
}

/// One verified frame of a swept tail: the file offset of its payload and its decoded records.
pub(crate) struct Swept {
    pub(crate) base: u64,
    pub(crate) records: Vec<Owned>,
}

/// Runs of entries to read back, each a block-aligned span of the file, and where each entry
/// found goes in the caller's reservation.
pub(crate) struct Reads {
    pub(crate) group: u128,
    pub(crate) runs: Vec<Run>,
    /// The entries of every run, a run's after the run's before it.
    pub(crate) wanted: Vec<Wanted>,
    pub(crate) into: crate::Fetched,
    /// Entries a run did not hold as asked: moved since their place was taken, or damaged.
    pub(crate) missed: Vec<Wanted>,
    pub(crate) result: Result<(), LogError>,
    /// In a sealed log, each entry copied in as stored, to be opened by the owner, which holds the
    /// keys: its place in the reservation, its segment's slot, its bytes' file offset, its index
    /// and term. Empty in an unsealed log.
    pub(crate) sealed: Vec<Sealed>,
    /// Whether the log is sealed: its entries are copied in as stored and listed in `sealed`.
    pub(crate) seals: bool,
}

/// A sealed entry copied into a reservation as stored, for the owner to open.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sealed {
    pub(crate) at: usize,
    pub(crate) slot: u32,
    pub(crate) offset: u64,
    pub(crate) index: u64,
    pub(crate) term: u64,
}

/// A block-aligned span of the file and the entries in it.
pub(crate) struct Run {
    pub(crate) begin: u64,
    pub(crate) end: u64,
    /// The segment slot the span lies in: a run never crosses into another.
    pub(crate) slot: u32,
    /// The place in the caller's reservation that the run's next entry would take: a run holds
    /// entries asked for one after another.
    pub(crate) contiguous: usize,
    /// Its entries in the reads' list: `count` of them from `first`.
    pub(crate) first: usize,
    pub(crate) count: usize,
}

impl Reads {
    /// Reads of nothing.
    pub(crate) fn none() -> Self {
        Self {
            group: 0,
            runs: Vec::new(),
            wanted: Vec::new(),
            into: crate::Fetched::default(),
            missed: Vec::new(),
            result: Ok(()),
            sealed: Vec::new(),
            seals: false,
        }
    }
}

/// An entry to read: its position among the entries asked for, its index and term, and the
/// file offset where it was written.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Wanted {
    pub(crate) at: usize,
    pub(crate) index: u64,
    pub(crate) term: u64,
    pub(crate) offset: u64,
    pub(crate) len: u32,
}

/// The failure the caller's code run on the file is taken for when it unwound, `op` naming it: a
/// file operation (the file is the caller's), or a look at the file (`Log::with_file`).
pub(crate) fn unwound(op: &'static str) -> LogError {
    LogError::Disk(hyper_block::DiskError::Io {
        op,
        path: std::path::PathBuf::new(),
        source: std::io::Error::other("the caller's code unwound"),
    })
}

/// Runs `op` on the file inside an unwind boundary: the file is the caller's code, and should it
/// unwind the operation fails as a failed write, flush or read would (CLAUDE.md §1).
pub(crate) fn guarded<R>(op: impl FnOnce() -> Result<R, LogError>) -> Result<R, LogError> {
    crate::unwind::contained(op).unwrap_or_else(|| Err(unwound("a file operation unwound")))
}

/// The log's file, with what reading it back keeps, and where the owner says another frame
/// follows.
pub(crate) struct Device<F> {
    pub(crate) file: F,
    /// Buffers for reading entries back, kept between reads.
    pool: Pool,
    /// Zeros, written over the pieces of each slot the file grows by (`Device::zero_fill`): made
    /// at the first piece, grown to the largest asked and kept.
    zeros: Option<AlignedBuf>,
    segment_bytes: u64,
    /// The owner's word that another frame follows the one with this sequence.
    more: Receiver<u64>,
    /// A sealed log's framing MAC, which every frame a sweep reads is checked against.
    mac: Option<hyper_seal::log::FrameMac>,
    /// What making a record durable has cost this file each way ([`Device::confirm`]).
    costs: Costs,
    /// A confirmation is made durable the first way alone, whatever the costs measured: under
    /// `Waits::Told`, whose caller decides every operation the device makes.
    steady: bool,
    /// Opened via [`crate::Log::open_quarantining`]: sweeps skip inner `entry_crc`-corrupt records
    /// of already-quarantined groups inside verified frames while still failing closed on any
    /// framing error or unmoved live piece.
    quarantining: bool,
    /// Optional Linux native-AIO submitter for parallel `(frame, record)` writes + flush on a
    /// direct [`hyper_block::file::DeviceFile`].
    #[cfg(target_os = "linux")]
    aio: Option<AioBatch>,
}

/// Pre-allocated Linux AIO batcher reusing one 2-slot `Transfers` vector across every frame.
#[cfg(target_os = "linux")]
struct AioBatch {
    aio: hyper_block::aio::AioFile,
    transfers: hyper_block::aio::Transfers,
}

/// A running mean of nanoseconds, of every sample since the log opened: no constant weighs them.
#[derive(Clone, Copy, Debug, Default)]
struct Mean {
    total: u64,
    count: u64,
}

impl Mean {
    fn add(&mut self, ns: u64) {
        self.total = self.total.saturating_add(ns);
        self.count = self.count.saturating_add(1);
    }

    fn get(&self) -> Option<u64> {
        self.total.checked_div(self.count)
    }
}

/// What making a record durable has cost a file each way, as the device measured it: a frame's
/// flush and its record's write, which every frame makes, and a confirmation's durable write and
/// its write and flush, each when made.
#[derive(Clone, Copy, Debug, Default)]
struct Costs {
    flush: Mean,
    record: Mean,
    durable: Mean,
    flushed: Mean,
}

impl Costs {
    /// Whether a confirmation costs less written and flushed than written durable on its own:
    /// never before a durable write has been measured, the only way there was; the write and
    /// flush judged by its own mean once it has one, by a frame's record write and flush before.
    fn flushing_is_cheaper(&self) -> bool {
        let Some(durable) = self.durable.get() else {
            return false;
        };
        let flushed = self.flushed.get().or_else(|| {
            self.flush
                .get()
                .and_then(|flush| self.record.get().map(|record| flush.saturating_add(record)))
        });
        flushed.is_some_and(|flushed| flushed < durable)
    }
}

impl<F: BlockFile> Device<F> {
    pub(crate) fn new(file: F, pool: Pool, segment_bytes: u64, more: Receiver<u64>) -> Self {
        Self {
            file,
            pool,
            zeros: None,
            segment_bytes,
            more,
            mac: None,
            costs: Costs::default(),
            steady: false,
            quarantining: false,
            #[cfg(target_os = "linux")]
            aio: None,
        }
    }

    /// The device of a log under `Waits::Told`, whose confirmations are made durable one way,
    /// never by what it measured, so its operations follow from its frames alone.
    pub(crate) fn steady(mut self, steady: bool) -> Self {
        self.steady = steady;
        self
    }

    /// Enables quarantining record decode during segment sweeps when opened via
    /// [`crate::Log::open_quarantining`].
    pub(crate) fn quarantining(mut self, quarantining: bool) -> Self {
        self.quarantining = quarantining;
        self
    }

    /// The device of a sealed log, which checks every frame it reads against `mac`.
    pub(crate) fn sealed(mut self, mac: Option<hyper_seal::log::FrameMac>) -> Self {
        self.mac = mac;
        self
    }

    /// Enables Linux native AIO parallel `(frame, record)` writes when `F` is a direct
    /// [`hyper_block::file::DeviceFile`] and the kernel grants an AIO context, falling back cleanly
    /// to [`BlockFile`] on non-Linux, buffered files, custom `BlockFile` wrappers, or `EAGAIN`.
    #[cfg_attr(not(target_os = "linux"), allow(unused_mut))]
    pub(crate) fn with_aio(mut self) -> Self
    where
        F: 'static,
    {
        #[cfg(target_os = "linux")]
        {
            if let Some(df) =
                (&self.file as &dyn Any).downcast_ref::<hyper_block::file::DeviceFile>()
                && df.caching() == hyper_block::file::Caching::Direct
                && let Ok(dup) = df.try_clone()
                && let Ok(aio) = hyper_block::aio::AioFile::new(dup, AIO_WRITES, AIO_BATCHES)
            {
                self.aio = Some(AioBatch {
                    aio,
                    transfers: Vec::with_capacity(AIO_WRITES),
                });
            }
        }
        self
    }

    /// The file, the device done with.
    pub(crate) fn into_file(self) -> F {
        self.file
    }

    /// Does `job`: the completion for the owner, with `answers` holding the answers to give once
    /// the owner's inbox holds it; `lines` are the doing thread's.
    pub(crate) fn execute(
        &mut self,
        job: Job<F>,
        answers: &mut Vec<Answering>,
        lines: &Lines<F>,
    ) -> Completion {
        match job {
            Job::Frame(frame) => self.frame(frame, answers, lines),
            Job::Confirm {
                mut record,
                record_at,
                mut these,
            } => {
                let (result, timing) = self.confirm(&mut record, record_at);
                if result.is_ok() {
                    answers.append(&mut these);
                }
                Completion::Confirm {
                    record,
                    result,
                    these,
                    timing,
                }
            }
            Job::Sweep {
                segment,
                offset,
                end,
            } => Completion::Sweep(guarded(|| self.sweep(segment, offset, end))),
            Job::Fill { at, len, flush } => {
                let (result, timing) = self.fill(at, len, flush);
                Completion::Fill { result, timing }
            }
            Job::Read(reads) => {
                let group = reads.group;
                let read = crate::unwind::contained(|| self.read(reads)).unwrap_or_else(|| Reads {
                    group,
                    result: Err(unwound("a file operation unwound")),
                    ..Reads::none()
                });
                Completion::Read(read)
            }
            Job::Look(look) => {
                // A look holds its caller's code inside an unwind boundary of its own
                // (`Log::with_file`).
                look(&self.file);
                Completion::Looked
            }
        }
    }

    /// A frame, its record and one flush; the frame before answered; this one confirmed and
    /// answered unless another frame follows.
    ///
    /// On a solo frame whose file supports an ordering barrier (`BlockFile::barrier_data`), the
    /// confirmation is ordered behind the frame and its record and made durable together under one
    /// `sync_data()`. Publication (`Completion::Frame`) and all durable answers (`before` and
    /// `these`) are deferred strictly until that single `sync_data()` succeeds.
    fn frame(&mut self, f: Frame, answers: &mut Vec<Answering>, lines: &Lines<F>) -> Completion {
        #[cfg(target_os = "linux")]
        if self.aio.is_some() {
            return self.frame_aio(f, answers, lines);
        }
        self.frame_block(f, answers, lines)
    }

    /// Synchronous [`BlockFile`] frame path (used on macOS/Windows, buffered handles, custom
    /// [`BlockFile`] wrappers/simulators, and Linux fallback when AIO is unavailable).
    fn frame_block(
        &mut self,
        mut f: Frame,
        answers: &mut Vec<Answering>,
        lines: &Lines<F>,
    ) -> Completion {
        let (wrote, timing, started, written) =
            self.write_frame_and_record(&mut f.frame, f.at, &mut f.record, f.record_at);
        if let Err(e) = wrote {
            return failed_frame(f, Err(e), timing);
        }
        // Latch any successor notification observed after the write so `frame_unbarriered`
        // cannot lose a consumed `self.more` message across its flush.
        f.more = f.more || self.follows(f.sequence);
        if !f.more {
            match guarded(|| self.file.barrier_data().map_err(LogError::from)) {
                Ok(Barrier::Ordered) => {
                    return self.frame_barriered(f, started, timing, answers, lines);
                }
                Ok(Barrier::Unsupported) => {}
                Err(e) => return failed_frame(f, Err(e), timing),
            }
        }
        self.frame_unbarriered(f, started, written, timing, answers, lines)
    }

    /// Linux native AIO path: submits `(frame, record)` concurrently with `flush = true` reusing
    /// the pre-allocated 2-slot `Transfers` `Vec` (zero steady-state allocations).
    #[cfg(target_os = "linux")]
    fn frame_aio(
        &mut self,
        mut f: Frame,
        answers: &mut Vec<Answering>,
        lines: &Lines<F>,
    ) -> Completion {
        let Some(batcher) = self.aio.as_mut() else {
            return self.frame_block(f, answers, lines);
        };
        let (outcome, times) = submit_and_flush_aio(batcher, &mut f);
        let took_ns = stats::nanos(times.started, times.ended);
        let write_ns = stats::nanos(times.started, times.written.unwrap_or(times.ended));
        let flush_ns = times.written.map(|w| stats::nanos(w, times.ended));
        let mut timing = Timing {
            took_ns,
            write_ns,
            flush_ns,
            bytes: 0,
            flushed_at: None,
            durable_write: false,
            durable_fallback: false,
            flushed_confirmation: false,
            barrier_confirmation: false,
            zeroed: 0,
        };
        let bytes = match outcome {
            Ok(bytes) => bytes,
            Err(e) => return failed_frame(f, Err(e), timing),
        };
        timing.bytes = bytes;
        timing.flushed_at = Some(times.ended);
        if let Some(flush_ns) = flush_ns {
            self.costs.flush.add(flush_ns);
        }
        if self.costs.record.get().is_none() {
            // The frame body and persist record ran in parallel in `write_ns`; seed `0` once so
            // `flushing_is_cheaper` compares pure `flush_ns` without charging payload bytes.
            self.costs.record.add(0);
        }
        let confirming = !(f.more || self.follows(f.sequence));
        answers.append(&mut f.before);
        if !confirming {
            return failed_frame(f, Ok(()), timing);
        }
        self.publish_and_confirm(f, timing, answers, lines)
    }

    /// Completes a solo frame whose `frame` and `record` are ordered behind `barrier_data()`:
    /// writes `confirm`, issues ONE `sync_data()`, and publishes `Completion::Frame` and answers
    /// `before` and `these` only once `sync_data()` returns `Ok(())`.
    fn frame_barriered(
        &mut self,
        mut f: Frame,
        started: std::time::Instant,
        mut timing: Timing,
        answers: &mut Vec<Answering>,
        lines: &Lines<F>,
    ) -> Completion {
        let confirm_started = stats::now();
        let confirm_wrote = guarded(|| self.write(&mut f.confirm, f.record_at));
        let confirm_written = stats::now();
        let confirm_bytes = match confirm_wrote {
            Ok(bytes) => bytes,
            Err(e) => {
                timing.took_ns = stats::nanos(started, confirm_written);
                return failed_frame(f, Err(e), timing);
            }
        };
        let flushed = guarded(|| self.file.sync_data().map_err(LogError::from));
        let ended = stats::now();
        let flush_ns = stats::nanos(confirm_written, ended);
        timing.took_ns = stats::nanos(started, ended);
        timing.flush_ns = Some(flush_ns);
        if let Err(e) = flushed {
            timing.bytes = timing.bytes.saturating_add(confirm_bytes);
            return failed_frame(f, Err(e), timing);
        }
        timing.flushed_at = Some(ended);
        self.costs.flush.add(flush_ns);

        // Both the frame and its confirmation are now durable under the single sync_data().
        // Move `f.before` into `answers` BEFORE constructing `Completion::Frame` so the emptied
        // `Vec<Answering>` (with its retained heap capacity) rides back to `Owner::written` via
        // `flushed_word.before` and is recycled into `buffers.answering`, matching the unbarriered
        // path (zero steady-state allocations). Queue `Completion::Frame` before `Carrier::run`
        // queues `Completion::Confirm` so the owner processes them in order before any newly woken
        // caller's next message.
        let before_len = answers.len();
        answers.append(&mut f.before);
        let flushed_word = Completion::Frame {
            frame: f.frame,
            record: f.record,
            confirm: AlignedBuf::empty(),
            result: Ok(()),
            timing,
            confirming: true,
            before: f.before,
            these: Vec::new(),
        };
        if publish_flushed(flushed_word, lines) {
            answers.append(&mut f.these);
        } else {
            answers.truncate(before_len);
        }
        let confirm_write_ns = stats::nanos(confirm_started, confirm_written);
        let confirm_timing = Timing {
            took_ns: confirm_write_ns,
            write_ns: confirm_write_ns,
            flush_ns: None,
            bytes: confirm_bytes,
            flushed_at: Some(ended),
            durable_write: false,
            durable_fallback: false,
            flushed_confirmation: false,
            barrier_confirmation: true,
            zeroed: 0,
        };
        Completion::Confirm {
            record: f.confirm,
            result: Ok(()),
            these: f.these,
            timing: confirm_timing,
        }
    }

    /// Completes a frame without a barrier: flushes the frame + record, publishes `Completion::Frame`
    /// and answers `before`, then runs `Device::confirm` when no other frame follows.
    fn frame_unbarriered(
        &mut self,
        mut f: Frame,
        started: std::time::Instant,
        written: std::time::Instant,
        mut timing: Timing,
        answers: &mut Vec<Answering>,
        lines: &Lines<F>,
    ) -> Completion {
        let result = self.flush_frame(started, written, &mut timing);
        let confirming = result.is_ok() && !(f.more || self.follows(f.sequence));
        if result.is_ok() {
            // This frame's record confirms the frame before.
            answers.append(&mut f.before);
        }
        if !confirming {
            return failed_frame(f, result, timing);
        }
        self.publish_and_confirm(f, timing, answers, lines)
    }

    /// Publishes a flushed solo frame to the owner, answers `before`, and issues its own
    /// standalone confirmation (`Device::confirm`).
    fn publish_and_confirm(
        &mut self,
        mut f: Frame,
        timing: Timing,
        answers: &mut Vec<Answering>,
        lines: &Lines<F>,
    ) -> Completion {
        // The owner publishes the frame, and gives back the frame before's room, while the
        // confirmation is written; the frame before's callers are answered then.
        let flushed = Completion::Frame {
            frame: f.frame,
            record: f.record,
            confirm: AlignedBuf::empty(),
            result: Ok(()),
            timing,
            confirming: true,
            before: f.before,
            these: Vec::new(),
        };
        if publish_flushed(flushed, lines) {
            for answering in answers.drain(..) {
                answering.durable();
            }
        }
        let (result, timing) = self.confirm(&mut f.confirm, f.record_at);
        if result.is_ok() {
            answers.append(&mut f.these);
        }
        Completion::Confirm {
            record: f.confirm,
            result,
            these: f.these,
            timing,
        }
    }

    /// Whether the owner has said another frame follows the one of `sequence`; older words are
    /// dropped.
    fn follows(&self, sequence: u64) -> bool {
        let mut follows = false;
        loop {
            match self.more.try_recv() {
                Ok(s) => follows |= s == sequence,
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => return follows,
            }
        }
    }

    /// Writes `frame` at `at`, then `record` at `record_at`, timing both and recording the
    /// record's write cost ([`Costs`]). Nothing after a failed write.
    fn write_frame_and_record(
        &mut self,
        frame: &mut AlignedBuf,
        at: u64,
        record: &mut AlignedBuf,
        record_at: u64,
    ) -> (
        Result<(), LogError>,
        Timing,
        std::time::Instant,
        std::time::Instant,
    ) {
        let started = stats::now();
        let mut bytes = 0u64;
        let mut record_ns = None;
        // Every call into the file is inside the boundary: the file is the caller's code.
        let wrote = guarded(|| {
            bytes = self.write(frame, at)?;
            let from = stats::now();
            bytes = bytes.saturating_add(self.write(record, record_at)?);
            record_ns = Some(stats::nanos(from, stats::now()));
            Ok(())
        });
        if let Some(ns) = record_ns {
            self.costs.record.add(ns);
        }
        let written = stats::now();
        let timing = Timing {
            took_ns: stats::nanos(started, written),
            write_ns: stats::nanos(started, written),
            flush_ns: None,
            bytes,
            flushed_at: None,
            durable_write: false,
            durable_fallback: false,
            flushed_confirmation: false,
            barrier_confirmation: false,
            zeroed: 0,
        };
        (wrote, timing, started, written)
    }

    /// Flushes the file once for a frame whose writes succeeded, updating `timing` and [`Costs`].
    fn flush_frame(
        &mut self,
        started: std::time::Instant,
        written: std::time::Instant,
        timing: &mut Timing,
    ) -> Result<(), LogError> {
        let flushed = guarded(|| self.file.sync_data().map_err(LogError::from));
        let ended = stats::now();
        let flush_ns = stats::nanos(written, ended);
        timing.took_ns = stats::nanos(started, ended);
        timing.flush_ns = Some(flush_ns);
        if flushed.is_ok() {
            timing.flushed_at = Some(ended);
            self.costs.flush.add(flush_ns);
        }
        flushed
    }

    /// Makes a confirmation, `buf` at `at`, durable before it returns, the cheaper of the two ways
    /// this file has measured: a write made durable on its own ([`Device::write_durable`], a FUA
    /// write on Linux), or a write and a flush of the device's cache ([`Device::write_flushed`]).
    /// Which is cheaper is the device's: a drive whose FUA write costs less than a flush of its
    /// cache takes the first, one whose FUA write costs more (a consumer NVMe drive, measured: a
    /// 4 KiB `O_DSYNC` write 4.3 ms at the median against a 4 KiB write and `fdatasync` 2.9 ms)
    /// the second. The durable write is measured first, as it was the only way; the write and
    /// flush is judged by what every frame's record write and flush cost until it has costs of its
    /// own. Each mean is of every sample since the log opened, so no constant weighs them; a way
    /// not taken keeps the mean it had, and is taken again once the other's mean passes it.
    fn confirm(&mut self, buf: &mut AlignedBuf, at: u64) -> (Result<(), LogError>, Timing) {
        if !self.steady && self.costs.flushing_is_cheaper() {
            let (result, timing) = self.write_flushed(buf, at);
            if result.is_ok() {
                self.costs.flushed.add(timing.took_ns);
            }
            return (result, timing);
        }
        let (result, timing) = self.write_durable(buf, at);
        if result.is_ok() && timing.durable_write {
            self.costs.durable.add(timing.took_ns);
        }
        (result, timing)
    }

    /// Writes a confirmation, `buf` at `at`, then flushes the file: durable before it returns,
    /// as a frame is. Counted a flush, and a confirmation flushed.
    fn write_flushed(&self, buf: &mut AlignedBuf, at: u64) -> (Result<(), LogError>, Timing) {
        let started = stats::now();
        let mut timing = Timing {
            took_ns: 0,
            write_ns: 0,
            flush_ns: None,
            bytes: 0,
            flushed_at: None,
            durable_write: false,
            durable_fallback: false,
            flushed_confirmation: true,
            barrier_confirmation: false,
            zeroed: 0,
        };
        let wrote = guarded(|| self.write(buf, at));
        let written = stats::now();
        timing.write_ns = stats::nanos(started, written);
        match wrote {
            Ok(bytes) => timing.bytes = bytes,
            Err(e) => {
                timing.took_ns = timing.write_ns;
                return (Err(e), timing);
            }
        }
        let flushed = guarded(|| self.file.sync_data().map_err(LogError::from));
        let ended = stats::now();
        timing.took_ns = stats::nanos(started, ended);
        timing.flush_ns = Some(stats::nanos(written, ended));
        timing.flushed_at = flushed.is_ok().then_some(ended);
        (flushed, timing)
    }

    /// Writes a confirmation, `buf` at `at`, durable before it returns: on its own where the file
    /// can (`BlockFile::write_durable_at`, a FUA write on Linux), so the device's cache is not
    /// flushed for one record; otherwise a write and a flush. The confirmation is written only after
    /// its frame's flush returned, so the frame needs nothing of this write but to be durable (mantle
    /// docs/design/raft-log.md §6, step 5).
    fn write_durable(&self, buf: &mut AlignedBuf, at: u64) -> (Result<(), LogError>, Timing) {
        let started = stats::now();
        let mut timing = Timing {
            took_ns: 0,
            write_ns: 0,
            flush_ns: None,
            bytes: 0,
            flushed_at: None,
            durable_write: false,
            durable_fallback: false,
            flushed_confirmation: false,
            barrier_confirmation: false,
            zeroed: 0,
        };
        let written = guarded(|| {
            let bytes = buf.padded().map_err(|e| LogError::Disk(e.into()))?;
            timing.bytes = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            self.file
                .write_durable_at(bytes, at)
                .map_err(LogError::from)
        });
        let ended = stats::now();
        timing.took_ns = stats::nanos(started, ended);
        timing.write_ns = timing.took_ns;
        let result = match written {
            Ok(hyper_block::block::Durable::Written) => {
                timing.durable_write = true;
                Ok(())
            }
            Ok(hyper_block::block::Durable::Flushed) => {
                timing.flush_ns = Some(timing.took_ns);
                timing.durable_fallback = true;
                Ok(())
            }
            Err(e) => Err(e),
        };
        timing.flushed_at = result.is_ok().then_some(ended);
        (result, timing)
    }

    /// A fill ahead's piece ([`Job::Fill`]): its zeros written, then with `flush` the file
    /// flushed, nothing after a failed write. The write and the flush are timed apart, and the
    /// zeros counted.
    fn fill(&mut self, at: u64, len: u64, flush: bool) -> (Result<(), LogError>, Timing) {
        let started = stats::now();
        let wrote = guarded(|| self.zero_fill(at, len));
        let written = stats::now();
        let mut timing = Timing {
            took_ns: stats::nanos(started, written),
            write_ns: stats::nanos(started, written),
            flush_ns: None,
            bytes: 0,
            flushed_at: None,
            durable_write: false,
            durable_fallback: false,
            flushed_confirmation: false,
            barrier_confirmation: false,
            zeroed: 0,
        };
        match wrote {
            Ok(zeroed) => {
                timing.bytes = zeroed;
                timing.zeroed = zeroed;
            }
            Err(e) => return (Err(e), timing),
        }
        if !flush {
            return (Ok(()), timing);
        }
        let flushed = guarded(|| self.file.sync_data().map_err(LogError::from));
        let ended = stats::now();
        timing.took_ns = stats::nanos(started, ended);
        timing.flush_ns = Some(stats::nanos(written, ended));
        timing.flushed_at = flushed.is_ok().then_some(ended);
        (flushed, timing)
    }

    /// Writes zeros over `[at, at + len)`, a piece of a slot the file grows by ([`Job::Fill`]),
    /// in one write, from a zeroed buffer the device keeps for the log's life, grown to the largest
    /// piece asked: a piece costs no allocation and no page fault past the first of its size. The
    /// bytes written.
    fn zero_fill(&mut self, at: u64, len: u64) -> Result<u64, LogError> {
        let size = usize::try_from(len).map_err(|_| LogError::Damaged("a piece past usize"))?;
        if self.zeros.as_ref().is_none_or(|zeros| zeros.len() < size) {
            let mut zeros = AlignedBuf::zeroed(size, self.file.layout_block())
                .map_err(|e| LogError::Disk(e.into()))?;
            zeros.set_len(size).map_err(|e| LogError::Disk(e.into()))?;
            self.zeros = Some(zeros);
        }
        let zeros = self
            .zeros
            .as_ref()
            .and_then(|zeros| zeros.as_slice().get(..size))
            .ok_or(LogError::Damaged("no zeros to fill a slot with"))?;
        self.file.write_all_at(zeros, at)?;
        Ok(len)
    }

    /// Writes `buf`, padded with zeros to the file's alignment, at `at`: the bytes written.
    fn write(&self, buf: &mut AlignedBuf, at: u64) -> Result<u64, LogError> {
        let bytes = buf.padded().map_err(|e| LogError::Disk(e.into()))?;
        self.file.write_all_at(bytes, at)?;
        Ok(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
    }

    /// The verified frames of `segment` from `offset` to its end `end`, read through a window of
    /// a segment: nothing writes the tail while it is swept.
    fn sweep(&self, segment: Segment, offset: u64, end: u64) -> Result<SweptSegment, LogError> {
        let mut reader = Reader::new(
            &self.file,
            self.file.layout_block(),
            self.segment_bytes,
            self.mac.clone(),
        )?;
        let mut frames = Vec::new();
        let mut active_corrupt = Vec::new();
        let mut offset = offset;
        loop {
            let (header, bytes, padded) = match reader.frame_at(segment, offset, end)? {
                Found::Frame(header, bytes, padded) => (header, bytes, padded),
                Found::End => break,
                Found::Invalid => {
                    return Err(LogError::Damaged("a live frame does not verify"));
                }
            };
            let body = bytes
                .get(FRAME_HEADER_LEN..header.mac_at().unwrap_or(0))
                .ok_or(LogError::Damaged("a frame shorter than its header says"))?;
            let records = self.decode_swept_frame(body, header.records, &mut active_corrupt)?;
            let base = offset
                .checked_add(FRAME_HEADER_BYTES)
                .ok_or(LogError::Damaged("an offset past u64"))?;
            frames.push(Swept { base, records });
            offset = offset
                .checked_add(padded)
                .ok_or(LogError::Damaged("an offset past u64"))?;
        }
        Ok(SweptSegment {
            frames,
            active_corrupt,
        })
    }

    /// Decodes one verified frame during a tail sweep, maintaining segment-wide replay-order
    /// `active_corrupt` under quarantining so an [`Owned::Removed`] clears prior corrupt records
    /// for that group while preserving any corruption occurring after removal.
    fn decode_swept_frame(
        &self,
        body: &[u8],
        count: u32,
        active_corrupt: &mut Vec<u128>,
    ) -> Result<Vec<Owned>, LogError> {
        if !self.quarantining {
            return format::records(body, count)
                .ok_or(LogError::Damaged("a verified frame does not decode"));
        }
        let steps = format::records_quarantining_in_order(body, count)
            .ok_or(LogError::Damaged("a verified frame does not decode"))?;
        let mut records = Vec::with_capacity(steps.len());
        for step in steps {
            match step {
                Err(bad) => {
                    if !active_corrupt.contains(&bad.group) {
                        active_corrupt.push(bad.group);
                    }
                }
                Ok(Owned::Removed { group }) => {
                    active_corrupt.retain(|&g| g != group);
                    records.push(Owned::Removed { group });
                }
                Ok(record) => records.push(record),
            }
        }
        Ok(records)
    }

    /// Reads each run in one read, and copies each entry that verifies as the one asked for
    /// into the caller's reservation: a log whose file has no second handle, or whose caller decides
    /// every operation of its device (`Waits::Told`), reads on its device ([`Fetcher`]).
    fn read(&mut self, reads: Reads) -> Reads {
        read_runs(&self.file, &mut self.pool, reads)
    }
}

/// Reads each run of `reads` from `file` in one read, buffers from `pool`, and copies each entry
/// that verifies as the one asked for into the caller's reservation; one that does not is a miss,
/// for the owner to look up again where its group now holds it (`owner::read`).
fn read_runs<F: BlockFile>(file: &F, pool: &mut Pool, mut reads: Reads) -> Reads {
    let runs = std::mem::take(&mut reads.runs);
    let wanted = std::mem::take(&mut reads.wanted);
    for run in &runs {
        let entries = run
            .first
            .checked_add(run.count)
            .and_then(|end| wanted.get(run.first..end))
            .unwrap_or_default();
        if let Err(e) = read_run(file, pool, &mut reads, run, entries) {
            reads.result = Err(e);
            break;
        }
    }
    reads.runs = runs;
    reads.wanted = wanted;
    reads
}

fn read_run<F: BlockFile>(
    file: &F,
    pool: &mut Pool,
    reads: &mut Reads,
    run: &Run,
    entries: &[Wanted],
) -> Result<(), LogError> {
    let size = usize::try_from(run.end.saturating_sub(run.begin))
        .map_err(|_| LogError::Damaged("a read past usize"))?;
    let mut buf = pool.take(size).map_err(|e| LogError::Disk(e.into()))?;
    let read = buf
        .set_len(size)
        .map_err(|e| LogError::Disk(e.into()))
        .and_then(|()| {
            file.read_exact_at(buf.as_mut_slice(), run.begin)
                .map_err(LogError::from)
        });
    if read.is_ok() {
        for wanted in entries {
            take_entry(reads, buf.as_slice(), run.begin, *wanted, run.slot);
        }
    }
    pool.give(buf);
    read
}

/// Where a log reads entries back from its file off its device: a second handle to the file
/// (`BlockFile::try_clone`) and buffers of its own, on a thread of the log's own
/// ([`Fetcher::serve`]).
///
/// A read of entries asks nothing of the file but offsets that hold what was written there: the
/// log is append-only, so the blocks of an entry are written once, by its frame, and written again
/// only once a sweep has moved what they hold and its slot is reused. A frame and its record are
/// laid out in blocks of their own (`BlockFile::layout_block`), so no write the device makes while
/// the read is out touches the blocks an entry it reads lies in, and an entry's CRC covers its
/// group, index, term and bytes (`format::entry_slice`): one read where a sweep's reuse of its slot
/// has written since does not verify, and is looked up again where its group now holds it, as one a
/// sweep moved since its place was taken always was (`owner::read`). On the device a read was its
/// one job, and the frame behind it waited for the read (`ORIGIN.md`, 2026-11-07).
pub(crate) struct Fetcher<F> {
    file: F,
    pool: Pool,
}

impl<F: BlockFile> Fetcher<F> {
    pub(crate) fn new(file: F, pool: Pool) -> Self {
        Self { file, pool }
    }

    /// Does the reads the owner sends, one at a time, and sends each back through the owner's
    /// inbox, as a completion that comes without the device does (`Message::Done`): the inbox wakes
    /// the owner. The reads are the file's caller's code, done inside an unwind boundary; one that
    /// unwinds fails its fetch. It ends once the owner has gone.
    pub(crate) fn serve(mut self, requests: &Receiver<Reads>, inbox: &SyncSender<Message<F>>) {
        while let Ok(reads) = requests.recv() {
            let group = reads.group;
            let read = crate::unwind::contained(|| read_runs(&self.file, &mut self.pool, reads))
                .unwrap_or_else(|| Reads {
                    group,
                    result: Err(unwound("a file operation unwound")),
                    ..Reads::none()
                });
            if inbox.send(Message::Done(Completion::Read(read))).is_err() {
                return;
            }
        }
    }
}

/// Copies the entry `wanted` from `bytes`, which hold the file from `begin`, into the caller's
/// reservation if it verifies as the group's entry of that index and term; a miss otherwise.
fn take_entry(reads: &mut Reads, bytes: &[u8], begin: u64, wanted: Wanted, slot: u32) {
    let found = usize::try_from(wanted.offset.saturating_sub(begin))
        .ok()
        .and_then(|skip| bytes.get(skip..))
        .and_then(|at| format::entry_slice(at, reads.group, wanted.index))
        .filter(|(term, _)| *term == wanted.term);
    match (found, wanted.offset.checked_add(format::ENTRY_HEADER_BYTES)) {
        (Some((_, payload)), Some(offset)) => {
            reads.into.fill(wanted.at, payload);
            if reads.seals {
                reads.sealed.push(Sealed {
                    at: wanted.at,
                    slot,
                    offset,
                    index: wanted.index,
                    term: wanted.term,
                });
            }
        }
        _ => reads.missed.push(wanted),
    }
}

/// The block-aligned span of the file holding an entry of `len` payload bytes at `offset`.
pub(crate) fn span(align: Alignment, offset: u64, len: u32) -> Option<(u64, u64)> {
    let end = offset
        .checked_add(format::ENTRY_HEADER_BYTES)?
        .checked_add(u64::from(len))
        .and_then(|e| align.up_u64(e))?;
    Some((align.down_u64(offset), end))
}

/// Builds an unconfirmed failure completion that returns every buffer and unanswered ticket to
/// the owner without publishing the frame or answering any caller durable.
fn failed_frame(f: Frame, result: Result<(), LogError>, timing: Timing) -> Completion {
    Completion::Frame {
        frame: f.frame,
        record: f.record,
        confirm: f.confirm,
        result,
        timing,
        confirming: false,
        before: f.before,
        these: f.these,
    }
}

/// Delivers `flushed` (`Completion::Frame`) to the owner's flushed slot, falling back to the
/// inbox if the slot is full or disconnected.
fn publish_flushed<F>(flushed: Completion, lines: &Lines<F>) -> bool {
    match lines.flushed.try_send(flushed) {
        Ok(()) => true,
        Err(TrySendError::Full(word) | TrySendError::Disconnected(word)) => {
            lines.inbox.send(Message::Done(word)).is_ok()
        }
    }
}

#[cfg(target_os = "linux")]
fn pad_in_place(buf: &mut AlignedBuf) -> Result<u64, LogError> {
    let padded_len = buf.padded().map_err(|e| LogError::Disk(e.into()))?.len();
    buf.set_len(padded_len)
        .map_err(|e| LogError::Disk(e.into()))?;
    Ok(u64::try_from(padded_len).unwrap_or(u64::MAX))
}

#[cfg(target_os = "linux")]
fn restore_frame_buffers(back: &mut hyper_block::aio::Transfers, f: &mut Frame) {
    if let Some((record, _)) = back.pop() {
        f.record = record;
    }
    if let Some((frame, _)) = back.pop() {
        f.frame = frame;
    }
    back.clear();
}

#[cfg(target_os = "linux")]
struct AioTimes {
    started: std::time::Instant,
    written: Option<std::time::Instant>,
    ended: std::time::Instant,
}

#[cfg(target_os = "linux")]
fn reap_aio_batch(
    aio: &mut hyper_block::aio::AioFile,
    seq: u64,
    slot: &mut hyper_block::aio::Transfers,
    f: &mut Frame,
) -> (Result<(), LogError>, Option<std::time::Instant>) {
    loop {
        match aio.answer_timed() {
            Ok((done, Ok(mut back), written)) if done == seq => {
                restore_frame_buffers(&mut back, f);
                *slot = back;
                return (Ok(()), written);
            }
            Ok((done, Err(err), written)) if done == seq => {
                return (Err(LogError::from(err)), written);
            }
            Ok(_) => {}
            Err(err) => return (Err(LogError::from(err)), None),
        }
    }
}

#[cfg(target_os = "linux")]
fn submit_and_flush_aio(
    batcher: &mut AioBatch,
    f: &mut Frame,
) -> (Result<u64, LogError>, AioTimes) {
    let started = stats::now();
    let bytes = match (pad_in_place(&mut f.frame), pad_in_place(&mut f.record)) {
        (Ok(a), Ok(b)) => a.saturating_add(b),
        (Err(e), _) | (_, Err(e)) => {
            return (
                Err(e),
                AioTimes {
                    started,
                    written: None,
                    ended: stats::now(),
                },
            );
        }
    };
    let mut transfers = std::mem::take(&mut batcher.transfers);
    transfers.clear();
    transfers.push((std::mem::replace(&mut f.frame, AlignedBuf::empty()), f.at));
    transfers.push((
        std::mem::replace(&mut f.record, AlignedBuf::empty()),
        f.record_at,
    ));
    let seq = match batcher.aio.submit_writes(transfers, true) {
        Ok(seq) => seq,
        Err((err, mut back)) => {
            restore_frame_buffers(&mut back, f);
            batcher.transfers = back;
            return (
                Err(LogError::from(err)),
                AioTimes {
                    started,
                    written: None,
                    ended: stats::now(),
                },
            );
        }
    };
    let (outcome, written) = reap_aio_batch(&mut batcher.aio, seq, &mut batcher.transfers, f);
    let ended = stats::now();
    let times = AioTimes {
        started,
        written,
        ended,
    };
    match outcome {
        Ok(()) => (Ok(bytes), times),
        Err(e) => (Err(e), times),
    }
}

#[cfg(test)]
mod tests {
    use hyper_block::buf::Alignment;
    use hyper_block::file::{CachingRequest, DeviceFile};

    use super::*;

    #[test]
    fn with_aio_falls_back_gracefully_on_buffered_and_non_linux_or_executes_on_linux_direct() {
        let dir = tempfile::tempdir().unwrap();
        let align = Alignment::new(4096).unwrap();
        let buf_path = dir.path().join("buffered.log");
        let buf_file = DeviceFile::open(&buf_path, true, CachingRequest::Buffered, align).unwrap();
        let (_more_tx, more_rx) = sync_channel(4);
        let pool = Pool::new(align, 64 << 10, 64 << 10);
        let dev = Device::new(buf_file, pool, 64 << 10, more_rx).with_aio();
        #[cfg(target_os = "linux")]
        assert!(
            dev.aio.is_none(),
            "buffered DeviceFile must never open AioFile"
        );
        drop(dev.into_file());

        let direct_path = dir.path().join("direct.log");
        let direct_file =
            DeviceFile::open(&direct_path, true, CachingRequest::PreferDirect, align).unwrap();
        let caching = direct_file.caching();
        let (_more_tx, more_rx) = sync_channel(4);
        let pool = Pool::new(align, 64 << 10, 64 << 10);
        let dev = Device::new(direct_file, pool, 64 << 10, more_rx).with_aio();
        #[cfg(target_os = "linux")]
        if caching == hyper_block::file::Caching::Direct
            && let Some(batcher) = dev.aio.as_ref()
        {
            assert_eq!(batcher.transfers.capacity(), AIO_WRITES);
        }
        let _ = caching;
        drop(dev.into_file());

        // End-to-end Log::create + write + reopen over PreferDirect verifies AIO write+flush on
        // Linux Direct files and BlockFile fallback everywhere else.
        let log_path = dir.path().join("aio-log.wal");
        let file = DeviceFile::open(&log_path, true, CachingRequest::PreferDirect, align).unwrap();
        let cfg = crate::Config {
            segment_bytes: 16 * 4096,
            max_segments: 4,
            max_groups: 4,
            group_entries: 64,
            group_bytes: 64 << 10,
            group_cache: 16 << 10,
            queue_submissions: 16,
            waits: crate::Waits::Never,
        };
        let log = crate::Log::create(file, cfg, 0x4149_4f01).unwrap();
        for idx in 1..=3u64 {
            log.write(
                1,
                crate::Update {
                    entries: Some(crate::Entries {
                        first: idx,
                        entries: vec![crate::Entry {
                            term: 1,
                            bytes: vec![u8::try_from(idx).unwrap(); 64],
                        }],
                    }),
                    ..crate::Update::default()
                },
            )
            .unwrap();
        }
        drop(log.close().unwrap());
        let file = DeviceFile::open(&log_path, false, CachingRequest::PreferDirect, align).unwrap();
        let (reopened, rec) = crate::Log::open(file, cfg, 0x4149_4f01).unwrap();
        assert!(rec.damaged.is_empty());
        assert_eq!(reopened.view(1).unwrap().unwrap().last, 3);
        drop(reopened.close().unwrap());
    }
}
