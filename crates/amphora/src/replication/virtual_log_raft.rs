//! Amphora's log on a hyper-raft group (`docs/CONCURRENCY_DESIGN.md` Phase 3 Items 3.1–3.4): the
//! engine's [`VirtualLog`] seam served by a replicated loglet, so a [`VirtualLogChain`] sealed on
//! one node continues on a group at `L + 1` (Balakrishnan et al., "Virtual Consensus in Delos",
//! OSDI 2020, §3).
//!
//! A [`RaftLogGroup`] owns its members' hyper-durable replicas on one owner thread, as
//! hyper-durable's `Owner` does (its crate docs): appends stage on the member that leads, the
//! owner proposes each wave of them as one `propose_batch`, and every member applies what its
//! group committed, under the group's durability class, into its [`HyperRaftLoglet`]. A member
//! takes appends only once it leads and has applied its own term's first entry, so every entry
//! committed before is applied and the positions it gives out continue the committed log.
//!
//! An entry's bytes: `kind: u8, pos: u64, hlc: u64` little-endian, then the payload, the
//! caller's bytes copied once and never re-encoded; its context is its proposer's member id.
//!
//! [`CommitPipeline`] is the commit path on a member: a [`CommitEnvelope`]'s bytes, checked
//! (XXH3-64) before they are appended, stamped by the member's [`HlcClock`], replicated, then
//! indexed into its [`LogTailOverlay`] in commit order as soon as the member applies them, and
//! handed in that order to a [`KeyPartitionedMaterializer`] its owner drives.
//!
//! [`VirtualLogChain`]: amphora_engine::storage::versioned::virtual_log::VirtualLogChain
//! [`CommitEnvelope`]: amphora_engine::storage::versioned::commit_envelope::CommitEnvelope

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Wake, Waker};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use amphora_api::replication::Durability;
use amphora_engine::storage::versioned::commit_envelope::EnvelopeSlice;
use amphora_engine::storage::versioned::log_overlay::{
    DownstreamSink, KeyPartitionedMaterializer, LogTailOverlay, MaterializeTarget, Materialized,
    OverlayHit,
};
use amphora_engine::storage::versioned::resolver::{CommitBatchHeader, HlcClock, HlcTimestamp};
use amphora_engine::storage::versioned::virtual_log::{
    AdaptiveWaveLaw, LogPos, LogRecord, LogTicket, VirtualLog,
};
use amphora_engine::{BudgetFull, LimboError, Result};
use hyper_block::block::BlockFile;
use hyper_durable::{Bytes, EntryRef, Fatal, GroupStore, Output, Point, Replica, StateMachine};
use hyper_raft::proto::{ConfChangeV2, ConfState, Message};

use super::fast_path_log::FastPathLoglet;
use super::lazy_log::LazyOrderLoglet;

const KIND_ENTRY: u8 = 1;
const KIND_SEAL: u8 = 2;
/// `kind(1) + pos(8) + hlc(8)`.
const FRAME_HEADER: usize = 17;
/// Protocol session wait horizon matching `docs/design/local-owner-transport.md` ("The tests'
/// budgets": `SESSION_MAX`, 30 s, five times the slowest measured run under high load). Bounds
/// reconfiguration waits when no tighter caller deadline or longer Raft election timeout applies.
const RECONFIG_WAIT_HORIZON: Duration = Duration::from_secs(30);

fn frame(kind: u8, pos: u64, hlc: u64, payload: &[u8]) -> Result<Vec<u8>> {
    let len = payload
        .len()
        .checked_add(FRAME_HEADER)
        .ok_or(LimboError::TooBig)?;
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| LimboError::OutOfMemory)?;
    out.push(kind);
    out.extend_from_slice(&pos.to_le_bytes());
    out.extend_from_slice(&hlc.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

fn le_u64(b: &[u8], at: usize) -> Option<u64> {
    let end = at.checked_add(8)?;
    Some(u64::from_le_bytes(b.get(at..end)?.try_into().ok()?))
}

/// An entry's frame: its kind, position, timestamp and payload.
fn parse_frame(data: &[u8]) -> Option<(u8, u64, u64, &[u8])> {
    Some((
        *data.first()?,
        le_u64(data, 1)?,
        le_u64(data, 9)?,
        data.get(FRAME_HEADER..)?,
    ))
}

fn to_u64(v: usize) -> Result<u64> {
    u64::try_from(v).map_err(|_| LimboError::IntegerOverflow)
}

/// A member's appends `from..=through` were refused: another leader's entries took them, or the
/// group dropped them while the member did not lead.
fn refused_event(member: u64, from: u64, through: u64) {
    tracing::warn!(
        target: "amphora.replication.loglet",
        event = "positions.refused",
        member,
        from,
        through,
        "raft loglet appends refused"
    );
}

fn poisoned() -> LimboError {
    LimboError::InternalError("raft loglet: a lock was poisoned".into())
}

/// The owner thread's doorbell: an append, a control call or a finished log write rings it.
struct Bell {
    rung: Mutex<bool>,
    cv: Condvar,
}

impl Bell {
    fn ring(&self) {
        let mut rung = self.rung.lock().unwrap_or_else(PoisonError::into_inner);
        *rung = true;
        self.cv.notify_one();
    }

    /// Returns once rung or at `deadline`, clearing the ring.
    fn wait_until(&self, deadline: Instant) -> Result<()> {
        let mut rung = self.rung.lock().map_err(|_| poisoned())?;
        while !*rung {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            rung = self.cv.wait_timeout(rung, left).map_err(|_| poisoned())?.0;
        }
        *rung = false;
        Ok(())
    }
}

impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.ring();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ring();
    }
}

/// A loglet member's lifecycle as the group's log decides it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Open,
    /// This member proposed the seal and refuses appends until it commits.
    Sealing,
    /// The group committed its seal after position `at`: every member refuses appends.
    Sealed {
        at: u64,
    },
    /// The member's replica stopped or failed: it applies nothing more.
    Stopped,
}

/// An append this member gave a position and the group has not applied yet. `frame` is held
/// until proposed; `proposed_in` is the term that proposal was made in.
struct Pending {
    pos: u64,
    hlc: u64,
    bytes: u64,
    frame: Option<Vec<u8>>,
    proposed_in: Option<u64>,
}

struct TailState {
    phase: Phase,
    /// The term this member leads in, its own term's first entry applied: appends are taken.
    lead: Option<u64>,
    next_pos: u64,
    last_hlc: u64,
    pending: VecDeque<Pending>,
    /// The seal frame this member proposes, while it has not proposed it.
    seal: Option<Vec<u8>>,
    /// Positions this member gave out that another leader's entries took: refused for good, and
    /// this member gives out no position again, so a ticket names one append only.
    refused: Option<(u64, u64)>,
    /// Applied entries the log keeps until compaction, in position order.
    records: VecDeque<LogRecord>,
    /// Bytes of `records`: from the tail's budget on, the owner holds the member's apply
    /// (`Replica::hold_apply`) until compaction frees room, the entries waiting in its raft log.
    kept: u64,
    /// Bytes of pending appends and kept records: an append past the tail's budget is refused.
    held: u64,
    durable: u64,
}

impl TailState {
    fn takes_appends(&self) -> Result<u64> {
        match (self.phase, self.lead, self.refused) {
            (Phase::Open, Some(term), None) => Ok(term),
            _ => Err(LimboError::ReadOnly),
        }
    }
}

/// One member's view of the group's log: shared by its state machine on the owner thread and
/// its loglet handles.
struct Tail {
    id: u64,
    budget: u64,
    election_timeout: Duration,
    state: Mutex<TailState>,
    changed: Condvar,
    durable: AtomicU64,
    materialized: AtomicU64,
    bell: Arc<Bell>,
}

impl Tail {
    fn lock(&self) -> Result<MutexGuard<'_, TailState>> {
        self.state.lock().map_err(|_| poisoned())
    }

    /// Applies one committed entry of the group's log, in log order.
    fn commit(&self, entry: &EntryRef<'_>) -> std::result::Result<(), Fatal> {
        let (kind, pos, hlc, payload) =
            parse_frame(entry.data).ok_or(Fatal("raft loglet: a malformed entry"))?;
        let proposer = le_u64(entry.context, 0).unwrap_or(0);
        let mut st = self
            .state
            .lock()
            .map_err(|_| Fatal("raft loglet: tail lock poisoned"))?;
        if let Phase::Sealed { .. } = st.phase {
            return Err(Fatal("raft loglet: an entry after the seal"));
        }
        if kind == KIND_SEAL {
            st.phase = Phase::Sealed { at: st.durable };
            self.changed.notify_all();
            return Ok(());
        }
        if kind != KIND_ENTRY {
            return Err(Fatal("raft loglet: an entry of no known kind"));
        }
        if Some(pos) != st.durable.checked_add(1) {
            return Err(Fatal("raft loglet: an entry out of position"));
        }
        if let Some(front) = st.pending.front()
            && front.pos == pos
        {
            if proposer == self.id && front.hlc == hlc {
                let bytes = front.bytes;
                st.pending.pop_front();
                st.held = st.held.saturating_sub(bytes);
            } else {
                let through = st.pending.back().map_or(pos, |p| p.pos);
                let freed = st
                    .pending
                    .iter()
                    .fold(0u64, |a, p| a.saturating_add(p.bytes));
                st.pending.clear();
                st.held = st.held.saturating_sub(freed);
                st.refused = Some((pos, through));
                st.lead = None;
                refused_event(self.id, pos, through);
            }
        }
        // A committed entry is never refused: the owner holds apply once the kept records reach
        // the budget, so they pass it by at most the entries one drive hands the machine.
        let kept = to_u64(payload.len()).map_err(|_| Fatal("raft loglet: entry size"))?;
        st.held = st
            .held
            .checked_add(kept)
            .ok_or(Fatal("raft loglet: entry size"))?;
        st.kept = st
            .kept
            .checked_add(kept)
            .ok_or(Fatal("raft loglet: entry size"))?;
        st.records.push_back(LogRecord {
            pos: LogPos(pos),
            hlc_ts: hlc,
            payload: payload.to_vec(),
        });
        st.last_hlc = st.last_hlc.max(hlc);
        st.durable = pos;
        self.durable.store(pos, Ordering::Release);
        self.changed.notify_all();
        Ok(())
    }

    /// What the owner proposes now for this member, given whether it leads in `term`: the
    /// frames not yet proposed, as `k` waves of [`AdaptiveWaveLaw`] split them.
    fn proposals(
        &self,
        ready: Option<u64>,
        law: &AdaptiveWaveLaw,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut st = self.lock()?;
        let mut out = Vec::new();
        if st.lead != ready {
            if let Some(term) = ready {
                let stale = st
                    .pending
                    .iter()
                    .any(|p| p.proposed_in.is_some_and(|t| t != term));
                if stale {
                    // Proposed in an earlier term and not applied once this member's own term
                    // applied: the group dropped them.
                    let from = st.pending.front().map_or(0, |p| p.pos);
                    let through = st.pending.back().map_or(0, |p| p.pos);
                    let freed = st
                        .pending
                        .iter()
                        .fold(0u64, |a, p| a.saturating_add(p.bytes));
                    st.pending.clear();
                    st.held = st.held.saturating_sub(freed);
                    st.refused = Some((from, through));
                    refused_event(self.id, from, through);
                }
                st.next_pos = st
                    .durable
                    .checked_add(1)
                    .and_then(|n| n.checked_add(to_u64(st.pending.len()).ok()?))
                    .ok_or(LimboError::IntegerOverflow)?;
            }
            if st.phase == Phase::Sealing {
                // The lead the seal was proposed under is gone. If its entry reached the group's
                // log it still commits and seals every member; if not, the member is open again
                // and seals anew once it leads.
                st.phase = Phase::Open;
                st.seal = None;
            }
            st.lead = if st.refused.is_some() { None } else { ready };
            self.changed.notify_all();
        }
        let Some(term) = st.lead else {
            return Ok(out);
        };
        let queued = to_u64(st.pending.iter().filter(|p| p.frame.is_some()).count())?;
        let take = queued.div_ceil(law.waves(queued).max(1));
        let context = self.id.to_le_bytes().to_vec();
        let mut taken = 0u64;
        for p in st.pending.iter_mut() {
            if taken >= take {
                break;
            }
            if let Some(f) = p.frame.take() {
                p.proposed_in = Some(term);
                out.push((context.clone(), f));
                taken = taken.saturating_add(1);
            }
        }
        if st.pending.iter().all(|p| p.frame.is_none())
            && let Some(seal) = st.seal.take()
        {
            out.push((context, seal));
        }
        Ok(out)
    }

    fn stop(&self) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.phase = Phase::Stopped;
        st.lead = None;
        self.changed.notify_all();
    }

    /// Whether the kept records reached the budget: the member applies nothing more until
    /// compaction frees room.
    fn keeps_full(&self) -> Result<bool> {
        Ok(self.lock()?.kept >= self.budget)
    }
}

/// A member's state machine: the group's log, applied into its [`Tail`]. It keeps nothing of
/// its own on disk, so a restart replays what the member's raft log states committed
/// (hyper-durable's `StateMachine::durable`), and the raft log is never compacted under it.
struct LogMachine {
    tail: Arc<Tail>,
    configuration: ConfState,
}

impl StateMachine for LogMachine {
    type Answer = ();

    fn apply(
        &mut self,
        entry: &EntryRef<'_>,
        _answers: &mut Vec<()>,
    ) -> std::result::Result<(), Fatal> {
        if entry.data.is_empty() {
            return Ok(());
        }
        self.tail.commit(entry)
    }

    fn apply_change(
        &mut self,
        _at: Point,
        _change: &ConfChangeV2,
        configuration: &ConfState,
    ) -> std::result::Result<(), Fatal> {
        self.configuration = configuration.clone();
        Ok(())
    }

    fn durable(&self) -> Point {
        Point { index: 0, term: 0 }
    }

    fn configuration(&self) -> &ConfState {
        &self.configuration
    }

    fn acts_at_start(&self, _entry: &EntryRef<'_>) -> bool {
        false
    }

    fn image(&mut self, _into: &mut Vec<u8>) -> std::result::Result<(Point, ConfState), Fatal> {
        Err(Fatal(
            "raft loglet: the log keeps no image; members replay it",
        ))
    }

    fn image_bytes(&self) -> Option<u64> {
        None
    }

    fn install(
        &mut self,
        _image: &[u8],
        _at: Point,
        _configuration: &ConfState,
    ) -> std::result::Result<(), Fatal> {
        Err(Fatal(
            "raft loglet: the log keeps no image; members replay it",
        ))
    }

    fn persist(&mut self) -> std::result::Result<(), Fatal> {
        Ok(())
    }
}

/// How a group runs: one setting for all its members.
#[derive(Clone, Debug)]
pub struct GroupSettings {
    /// When a commit is acknowledged: a quorum's flushed disks, or members spanning fates.
    pub durability: Durability,
    /// The owner's tick, the unit elections and heartbeats are counted in.
    pub tick: Duration,
    /// The core's memory room: unstable entries, queued messages and a ready's commits.
    pub memory_bytes: usize,
    /// The largest message a member sends.
    pub message_bytes: usize,
    /// Each member's bound on the appends it holds and the records it keeps until compaction: an
    /// append past it is refused ([`LimboError::MemoryBudget`]), and a member whose kept records
    /// reach it holds its apply until compaction frees room, the group's committed entries
    /// waiting in its raft log, so the records it keeps pass it by at most one drive's entries.
    pub tail_bytes: u64,
    /// Each member's write-ahead log.
    pub log: hyper_log::Config,
}

/// A call the owner thread runs for a caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Command {
    Stop(u64),
    Transfer(u64),
}

struct Control {
    command: Option<Command>,
    done: Option<Result<()>>,
    closing: bool,
    /// The member that leads with its own term applied, or 0.
    leader: u64,
    term: u64,
}

struct GroupShared {
    bell: Arc<Bell>,
    control: Mutex<Control>,
    changed: Condvar,
    /// Messages a stopped member could not take or a member refused: what a network would lose.
    undelivered: AtomicU64,
}

impl GroupShared {
    fn lock(&self) -> Result<MutexGuard<'_, Control>> {
        self.control.lock().map_err(|_| poisoned())
    }
}

type Durable<F> = Replica<GroupStore<F>, LogMachine, Bytes>;

struct Member<F: BlockFile + 'static> {
    id: u64,
    replica: Durable<F>,
    _log: hyper_log::Log<F>,
    tail: Arc<Tail>,
    out: Output<()>,
    law: AdaptiveWaveLaw,
}

/// A hyper-raft group serving a replicated log, its members on one owner thread.
pub struct RaftLogGroup {
    shared: Arc<GroupShared>,
    tails: Vec<Arc<Tail>>,
    owner: Option<JoinHandle<()>>,
}

fn core_settings(id: u64, members: usize, s: &GroupSettings) -> Result<hyper_durable::Settings> {
    let limits = hyper_raft::Limits::derive(hyper_raft::Stated {
        message: s.message_bytes,
        members,
        memory: s.memory_bytes,
        depth: 1,
    })
    .map_err(|e| LimboError::InvalidArgument(format!("raft loglet: limits: {e}")))?;
    let fates = match &s.durability {
        Durability::Persisted => None,
        Durability::Replicated(fates) => {
            let mut of = fates.of.clone();
            of.sort_unstable();
            Some(hyper_raft::Fates {
                of,
                spanning: usize::try_from(fates.spanning)
                    .map_err(|_| LimboError::IntegerOverflow)?,
            })
        }
    };
    let memory = to_u64(s.memory_bytes)?;
    let message = to_u64(s.message_bytes)?;
    let core = hyper_raft::Config {
        apply_unpersisted: fates.is_some(),
        fates,
        check_quorum: true,
        pre_vote: true,
        max_size_per_msg: message,
        max_uncommitted_size: memory.max(message),
        max_committed_size_per_ready: memory.max(message),
        seed: id,
        ..hyper_raft::Config::new(id, limits)
    };
    let quiet = s
        .tick
        .checked_mul(u32::try_from(core.election_tick).map_err(|_| LimboError::IntegerOverflow)?)
        .ok_or(LimboError::IntegerOverflow)?;
    Ok(hyper_durable::Settings {
        core,
        disk: hyper_durable::Disk::Flushed,
        elections: hyper_raft::Elections::Ticks,
        quiet,
    })
}

impl RaftLogGroup {
    /// Opens a group of `files.len()` members, ids `1..=n`, each on its log device, and starts
    /// its owner thread; member 1 campaigns at once.
    pub fn start<F: BlockFile + 'static>(files: Vec<F>, settings: GroupSettings) -> Result<Self> {
        let bell = Arc::new(Bell {
            rung: Mutex::new(false),
            cv: Condvar::new(),
        });
        let voters: Vec<u64> = (1..=to_u64(files.len())?).collect();
        let mut members = Vec::with_capacity(files.len());
        let mut tails = Vec::with_capacity(files.len());
        for (id, file) in voters.iter().copied().zip(files) {
            let core = core_settings(id, voters.len(), &settings)?;
            let tail = Arc::new(Tail {
                id,
                budget: settings.tail_bytes,
                election_timeout: core.quiet,
                state: Mutex::new(TailState {
                    phase: Phase::Open,
                    lead: None,
                    next_pos: 1,
                    last_hlc: 0,
                    pending: VecDeque::new(),
                    seal: None,
                    refused: None,
                    records: VecDeque::new(),
                    kept: 0,
                    held: 0,
                    durable: 0,
                }),
                changed: Condvar::new(),
                durable: AtomicU64::new(0),
                materialized: AtomicU64::new(0),
                bell: Arc::clone(&bell),
            });
            let log = hyper_log::Log::create(file, settings.log, u128::from(id))
                .map_err(|e| LimboError::InternalError(format!("raft loglet: log: {e}")))?;
            let group = GroupStore::claim(&log, 1)
                .map_err(|e| LimboError::InternalError(format!("raft loglet: claim: {e}")))?;
            let machine = LogMachine {
                tail: Arc::clone(&tail),
                configuration: ConfState {
                    voters: voters.clone(),
                    ..ConfState::default()
                },
            };
            let replica = Replica::open(
                &core,
                group,
                machine,
                Bytes::new(to_u64(settings.memory_bytes)?),
            )
            .map_err(|e| LimboError::InternalError(format!("raft loglet: open: {e}")))?;
            tails.push(Arc::clone(&tail));
            members.push(Some(Member {
                id,
                replica,
                _log: log,
                tail,
                out: Output::default(),
                law: AdaptiveWaveLaw::new(),
            }));
        }
        let shared = Arc::new(GroupShared {
            bell,
            control: Mutex::new(Control {
                command: None,
                done: None,
                closing: false,
                leader: 0,
                term: 0,
            }),
            changed: Condvar::new(),
            undelivered: AtomicU64::new(0),
        });
        if let Some(Some(first)) = members.first_mut() {
            first
                .replica
                .campaign()
                .map_err(|e| LimboError::InternalError(format!("raft loglet: campaign: {e}")))?;
        }
        let owner_shared = Arc::clone(&shared);
        let tick = settings.tick;
        let owner = std::thread::Builder::new()
            .name("amphora-raft-loglet".into())
            .spawn(move || run(members, &owner_shared, tick))
            .map_err(|e| LimboError::InternalError(format!("raft loglet: owner thread: {e}")))?;
        shared.bell.ring();
        Ok(Self {
            shared,
            tails,
            owner: Some(owner),
        })
    }

    /// Member `id`'s loglet.
    pub fn loglet(&self, id: u64) -> Option<HyperRaftLoglet> {
        let i = usize::try_from(id.checked_sub(1)?).ok()?;
        self.tails.get(i).map(|tail| HyperRaftLoglet {
            tail: Arc::clone(tail),
        })
    }

    /// Waits until a member other than `past` leads with its own term applied.
    pub fn wait_leader(&self, past: u64, deadline: Instant) -> Result<u64> {
        let mut c = self.shared.lock()?;
        loop {
            if c.leader != 0 && c.leader != past {
                return Ok(c.leader);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            c = self
                .shared
                .changed
                .wait_timeout(c, left)
                .map_err(|_| poisoned())?
                .0;
        }
    }

    /// Stops member `id` as a crash would: it drives, sends and applies nothing more.
    pub fn stop(&self, id: u64, deadline: Instant) -> Result<()> {
        self.call(Command::Stop(id), deadline)
    }

    /// Asks the leader to hand the lead to `to`.
    pub fn transfer(&self, to: u64, deadline: Instant) -> Result<()> {
        self.call(Command::Transfer(to), deadline)
    }

    /// Messages that reached no member: addressed to a stopped one, or refused by its core.
    pub fn undelivered(&self) -> u64 {
        self.shared.undelivered.load(Ordering::Acquire)
    }

    fn call(&self, command: Command, deadline: Instant) -> Result<()> {
        let mut c = self.shared.lock()?;
        while c.command.is_some() || c.done.is_some() {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            c = self
                .shared
                .changed
                .wait_timeout(c, left)
                .map_err(|_| poisoned())?
                .0;
        }
        c.command = Some(command);
        self.shared.bell.ring();
        loop {
            if let Some(done) = c.done.take() {
                self.shared.changed.notify_all();
                return done;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            c = self
                .shared
                .changed
                .wait_timeout(c, left)
                .map_err(|_| poisoned())?
                .0;
        }
    }
}

impl Drop for RaftLogGroup {
    fn drop(&mut self) {
        {
            let mut c = self
                .shared
                .control
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            c.closing = true;
        }
        self.shared.bell.ring();
        if let Some(owner) = self.owner.take() {
            let _ = owner.join();
        }
        for tail in &self.tails {
            tail.stop();
        }
    }
}

fn index_of(id: u64) -> Option<usize> {
    usize::try_from(id.checked_sub(1)?).ok()
}

/// Stops member `i` for `cause`: it drives, sends and applies nothing more, and its waiters are
/// refused.
fn halt<F: BlockFile + 'static>(
    members: &mut [Option<Member<F>>],
    i: usize,
    cause: &dyn std::fmt::Display,
) {
    if let Some(m) = members.get_mut(i).and_then(Option::take) {
        tracing::warn!(
            target: "amphora.replication.loglet",
            event = "member.halted",
            member = m.id,
            %cause,
            "raft loglet member halted"
        );
        m.tail.stop();
    }
}

/// The owner thread: drives every live member whenever its bell rings or a tick is due.
fn run<F: BlockFile + 'static>(
    mut members: Vec<Option<Member<F>>>,
    shared: &Arc<GroupShared>,
    tick: Duration,
) {
    let started = Instant::now();
    let waker = Waker::from(Arc::clone(&shared.bell));
    let mut next_tick = started.checked_add(tick).unwrap_or(started);
    let mut inbox: Vec<Message> = Vec::new();
    loop {
        if shared.bell.wait_until(next_tick).is_err() {
            break;
        }
        let command = match shared.control.lock() {
            Ok(c) if c.closing => break,
            Ok(mut c) => c.command.take(),
            Err(_) => break,
        };
        if let Some(command) = command {
            let done = match command {
                Command::Stop(id) => {
                    if let Some(i) = index_of(id) {
                        halt(&mut members, i, &"stopped by its owner");
                    }
                    Ok(())
                }
                Command::Transfer(to) => members
                    .iter_mut()
                    .flatten()
                    .find(|m| m.replica.is_leader())
                    .map_or(Err(LimboError::Busy), |m| {
                        m.replica.transfer(to).map_err(|e| {
                            LimboError::InternalError(format!("raft loglet: transfer: {e}"))
                        })
                    }),
            };
            if let Ok(mut c) = shared.control.lock() {
                c.done = Some(done);
            }
            shared.changed.notify_all();
        }
        let now = Instant::now();
        if now >= next_tick {
            for i in 0..members.len() {
                let ticked = match members.get_mut(i) {
                    Some(Some(m)) => m.replica.tick().map(|_| ()),
                    _ => continue,
                };
                if let Err(e) = ticked {
                    halt(&mut members, i, &e);
                }
            }
            next_tick = now.checked_add(tick).unwrap_or(now);
        }
        let at =
            u64::try_from(now.saturating_duration_since(started).as_nanos()).unwrap_or(u64::MAX);
        let mut again = false;
        for i in 0..members.len() {
            let Some(Some(m)) = members.get_mut(i) else {
                continue;
            };
            match drive_member(m, at, &waker, &mut inbox) {
                Ok(more) => again |= more,
                Err(e) => halt(&mut members, i, &e),
            }
            for message in inbox.drain(..) {
                again = true;
                let target = index_of(message.to).and_then(|t| members.get_mut(t));
                let stepped = match target {
                    Some(Some(to)) => to.replica.step(message).map_err(|e| (to.id, e)),
                    _ => Err((0, hyper_durable::ReplicaError::Stalled)),
                };
                if let Err((id, e)) = stepped {
                    shared.undelivered.fetch_add(1, Ordering::AcqRel);
                    if let hyper_durable::ReplicaError::Fenced(_) = e
                        && let Some(t) = index_of(id)
                    {
                        halt(&mut members, t, &e);
                    }
                }
            }
        }
        publish_leader(&members, shared);
        if again {
            shared.bell.ring();
        }
    }
    for i in 0..members.len() {
        halt(&mut members, i, &"its group closed");
    }
}

/// Proposes the member's waiting appends when it leads, then drives it once. Whether driving
/// again now does more.
fn drive_member<F: BlockFile + 'static>(
    m: &mut Member<F>,
    at: u64,
    waker: &Waker,
    inbox: &mut Vec<Message>,
) -> Result<bool> {
    let full = m.tail.keeps_full()?;
    if full != m.replica.apply_held() {
        m.replica.hold_apply(full);
        tracing::info!(
            target: "amphora.replication.loglet",
            event = if full { "apply.held" } else { "apply.resumed" },
            member = m.id,
            "raft loglet apply held until compaction frees its tail, or resumed"
        );
    }
    let ready = (m.replica.is_leader() && m.replica.applied().term == m.replica.term())
        .then(|| m.replica.term());
    let built = Instant::now();
    let proposals = m.tail.proposals(ready, &m.law)?;
    let batches = to_u64(proposals.len())?;
    m.law.observe_cohort(
        batches,
        u64::try_from(built.elapsed().as_nanos()).unwrap_or(u64::MAX),
    );
    let proposed = !proposals.is_empty();
    if proposed {
        m.replica
            .propose_batch(proposals)
            .map_err(|e| LimboError::InternalError(format!("raft loglet: propose: {e}")))?;
    }
    let driving = Instant::now();
    m.out.clear();
    let driven = m
        .replica
        .drive(at, waker, &mut m.out)
        .map_err(|e| LimboError::InternalError(format!("raft loglet: drive: {e}")))?;
    if proposed {
        m.law
            .observe_flush(u64::try_from(driving.elapsed().as_nanos()).unwrap_or(u64::MAX));
    }
    inbox.append(&mut m.out.messages);
    Ok(driven.more || proposed)
}

fn publish_leader<F: BlockFile + 'static>(members: &[Option<Member<F>>], shared: &GroupShared) {
    // A deposed leader keeps its lead until its next drive; the newest term's is the group's.
    let lead = members
        .iter()
        .flatten()
        .filter_map(|m| {
            let st = m.tail.state.lock().ok()?;
            st.lead.map(|term| (m.id, term))
        })
        .max_by_key(|(_, term)| *term);
    let (leader, term) = lead.unwrap_or((0, 0));
    if let Ok(mut c) = shared.control.lock()
        && (c.leader != leader || c.term != term)
    {
        c.leader = leader;
        c.term = term;
        shared.changed.notify_all();
    }
}

/// One member's view of its group's log as an engine [`VirtualLog`]: appends are taken while
/// the member leads; every member applies, serves reads and fences compaction.
#[derive(Clone)]
pub struct HyperRaftLoglet {
    tail: Arc<Tail>,
}

impl HyperRaftLoglet {
    /// The member's id in its group.
    pub fn id(&self) -> u64 {
        self.tail.id
    }

    /// Whether the member takes appends now.
    pub fn leads(&self) -> Result<bool> {
        Ok(self.tail.lock()?.takes_appends().is_ok())
    }

    /// Whether another leader's entries took position `pos` from this member, or the group
    /// committed a seal before `pos`: an append there can never commit.
    pub fn refused(&self, pos: LogPos) -> Result<bool> {
        let st = self.tail.lock()?;
        Ok(st
            .refused
            .is_some_and(|(from, through)| pos.0 >= from && pos.0 <= through)
            || matches!(st.phase, Phase::Sealed { at } if pos.0 > at))
    }

    /// The fence [`VirtualLog::compact_through`] never crosses.
    pub fn materialized_pos(&self) -> LogPos {
        LogPos(self.tail.materialized.load(Ordering::Acquire))
    }

    /// Bounded wait horizon for sealing: the larger of Amphora's documented session horizon and
    /// two Raft election timeouts (`[election_tick, 2 * election_tick)`).
    fn seal_wait_bound(&self) -> Duration {
        RECONFIG_WAIT_HORIZON.max(self.tail.election_timeout.saturating_mul(2))
    }

    /// The timestamp of the kept durable record at `pos`, if the tail still holds it.
    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>> {
        let st = self.tail.lock()?;
        let Some(front) = st.records.front() else {
            return Ok(None);
        };
        let Some(offset) = pos
            .0
            .checked_sub(front.pos.0)
            .and_then(|d| usize::try_from(d).ok())
        else {
            return Ok(None);
        };
        Ok(st
            .records
            .get(offset)
            .filter(|r| r.pos == pos)
            .map(|r| r.hlc_ts))
    }

    /// Waits until the member applied past `after`, waking on its apply; [`LimboError::Busy`]
    /// at `deadline`, [`LimboError::ReadOnly`] once the member stopped or sealed at or before `after`.
    pub fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos> {
        let mut st = self.tail.lock()?;
        loop {
            if st.durable > after.0 {
                return Ok(LogPos(st.durable));
            }
            if st.phase == Phase::Stopped
                || matches!(st.phase, Phase::Sealed { at } if at <= after.0)
            {
                return Err(LimboError::ReadOnly);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            st = self
                .tail
                .changed
                .wait_timeout(st, left)
                .map_err(|_| poisoned())?
                .0;
        }
    }
}

impl VirtualLog for HyperRaftLoglet {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        let mut st = self.tail.lock()?;
        st.takes_appends()?;
        if hlc_ts <= st.last_hlc {
            return Err(LimboError::InvalidArgument(format!(
                "raft loglet: hlc {hlc_ts} does not follow {}",
                st.last_hlc
            )));
        }
        let pos = st.next_pos;
        let bytes = frame(KIND_ENTRY, pos, hlc_ts, payload)?;
        let cost = to_u64(bytes.len())?;
        let after = st
            .held
            .checked_add(cost)
            .ok_or(LimboError::IntegerOverflow)?;
        if after > self.tail.budget {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what: "raft loglet tail",
                asked: cost,
                held: st.held,
                limit: self.tail.budget,
            })));
        }
        st.pending.push_back(Pending {
            pos,
            hlc: hlc_ts,
            bytes: cost,
            frame: Some(bytes),
            proposed_in: None,
        });
        st.held = after;
        st.next_pos = pos.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        st.last_hlc = hlc_ts;
        drop(st);
        self.tail.bell.ring();
        Ok(LogTicket::new(LogPos(pos)))
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        let pos = ticket.pos().0;
        let mut st = self.tail.lock()?;
        loop {
            if st
                .refused
                .is_some_and(|(from, through)| pos >= from && pos <= through)
            {
                return Err(LimboError::ReadOnly);
            }
            if st.durable >= pos {
                return Ok(LogPos(pos));
            }
            if st.phase == Phase::Stopped || matches!(st.phase, Phase::Sealed { at } if pos > at) {
                return Err(LimboError::ReadOnly);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            st = self
                .tail
                .changed
                .wait_timeout(st, left)
                .map_err(|_| poisoned())?
                .0;
        }
    }

    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()> {
        let p = materialized_durable_pos.0;
        let mut st = self.tail.lock()?;
        if p > st.durable {
            return Err(LimboError::InvalidArgument(format!(
                "raft loglet: compaction through {p} passes the durable {}",
                st.durable
            )));
        }
        let fence = self.tail.materialized.load(Ordering::Acquire);
        if p > fence {
            return Err(LimboError::InvalidArgument(format!(
                "raft loglet: compaction through {p} passes the materialized {fence}"
            )));
        }
        let held_apply = st.kept >= self.tail.budget;
        while st.records.front().is_some_and(|r| r.pos.0 <= p) {
            if let Some(r) = st.records.pop_front() {
                let freed = to_u64(r.payload.len())?;
                st.held = st.held.saturating_sub(freed);
                st.kept = st.kept.saturating_sub(freed);
            }
        }
        if held_apply && st.kept < self.tail.budget {
            drop(st);
            self.tail.bell.ring();
        }
        Ok(())
    }

    fn durable_pos(&self) -> LogPos {
        LogPos(self.tail.durable.load(Ordering::Acquire))
    }

    /// Proposes the group's seal after this member's appends; only the member that leads seals.
    /// Waits until the group applied it; [`LimboError::ReadOnly`] if the member stops leading
    /// first, which a leader that cannot reach a quorum does within an election timeout
    /// (`check_quorum`), its seal dropped so it seals anew once it leads again;
    /// [`LimboError::Busy`] while its kept records hold its apply, the seal proposed and applied
    /// once compaction frees room, so a call after compaction returns it.
    fn seal_for_reconfig(&self) -> Result<LogPos> {
        let mut st = self.tail.lock()?;
        match st.phase {
            Phase::Sealed { at } => return Ok(LogPos(at)),
            Phase::Stopped => return Err(LimboError::ReadOnly),
            Phase::Sealing => {}
            Phase::Open => {
                st.takes_appends()?;
                st.seal = Some(frame(KIND_SEAL, 0, st.last_hlc, &[])?);
                st.phase = Phase::Sealing;
                self.tail.bell.ring();
            }
        }
        let started = Instant::now();
        let wait_bound = self.seal_wait_bound();
        loop {
            match st.phase {
                Phase::Sealed { at } => return Ok(LogPos(at)),
                Phase::Stopped | Phase::Open => return Err(LimboError::ReadOnly),
                Phase::Sealing => {}
            }
            if st.lead.is_none() {
                return Err(LimboError::ReadOnly);
            }
            if st.kept >= self.tail.budget {
                return Err(LimboError::Busy);
            }
            let left = wait_bound.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            st = self
                .tail
                .changed
                .wait_timeout(st, left)
                .map_err(|_| poisoned())?
                .0;
        }
    }

    fn note_materialized(&self, pos: LogPos) {
        let durable = self.tail.durable.load(Ordering::Acquire);
        self.tail
            .materialized
            .fetch_max(pos.0.min(durable), Ordering::AcqRel);
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        let st = self.tail.lock()?;
        Ok(st
            .records
            .iter()
            .filter(|r| r.pos > after)
            .cloned()
            .collect())
    }

    /// The highest timestamp the member appended or applied: its replay of the group's log after
    /// a restart and every entry another leader committed raise it.
    fn last_hlc(&self) -> Result<u64> {
        Ok(self.tail.lock()?.last_hlc)
    }
}

/// Replication protocol backing a live loglet segment (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LogletKind {
    HyperRaft,
    LazyOrder,
    FastPath,
}

/// Live selectable [`VirtualLog`] implementation: routes appends, durability waits, reads,
/// seals, and compaction across [`HyperRaftLoglet`], [`LazyOrderLoglet`], and [`FastPathLoglet`].
#[derive(Clone)]
pub enum ReplicatedLoglet {
    HyperRaft(HyperRaftLoglet),
    LazyOrder(Arc<LazyOrderLoglet>),
    FastPath(Arc<FastPathLoglet>),
}

impl ReplicatedLoglet {
    #[must_use]
    pub const fn kind(&self) -> LogletKind {
        match self {
            Self::HyperRaft(_) => LogletKind::HyperRaft,
            Self::LazyOrder(_) => LogletKind::LazyOrder,
            Self::FastPath(_) => LogletKind::FastPath,
        }
    }

    #[must_use]
    pub fn id(&self) -> u64 {
        match self {
            Self::HyperRaft(loglet) => loglet.id(),
            Self::LazyOrder(_) | Self::FastPath(_) => 0,
        }
    }

    pub fn refused(&self, pos: LogPos) -> Result<bool> {
        match self {
            Self::HyperRaft(loglet) => loglet.refused(pos),
            Self::LazyOrder(_) | Self::FastPath(_) => Ok(false),
        }
    }

    pub fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos> {
        match self {
            Self::HyperRaft(loglet) => loglet.wait_durable_past(after, deadline),
            Self::LazyOrder(loglet) => {
                wait_synchronous_loglet_past(loglet.as_ref(), after, deadline)
            }
            Self::FastPath(loglet) => {
                wait_synchronous_loglet_past(loglet.as_ref(), after, deadline)
            }
        }
    }

    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>> {
        match self {
            Self::HyperRaft(loglet) => loglet.hlc_at(pos),
            Self::LazyOrder(loglet) => hlc_at_via_read(loglet.as_ref(), pos),
            Self::FastPath(loglet) => hlc_at_via_read(loglet.as_ref(), pos),
        }
    }

    fn seal_wait_bound(&self) -> Duration {
        match self {
            Self::HyperRaft(loglet) => loglet.seal_wait_bound(),
            Self::LazyOrder(loglet) => RECONFIG_WAIT_HORIZON
                .max(Duration::from_nanos(loglet.target_seal_ns()).saturating_mul(2)),
            Self::FastPath(_) => RECONFIG_WAIT_HORIZON,
        }
    }

    /// Number of threads currently parked waiting on this loglet's durability bell.
    #[must_use]
    pub fn durable_waiter_count(&self) -> usize {
        match self {
            Self::HyperRaft(_) => 0,
            Self::LazyOrder(loglet) => loglet.durable_waiter_count(),
            Self::FastPath(loglet) => loglet.durable_waiter_count(),
        }
    }
}

fn wait_synchronous_loglet_past<L: VirtualLog>(
    loglet: &L,
    after: LogPos,
    deadline: Instant,
) -> Result<LogPos> {
    let cur = loglet.durable_pos();
    if cur > after {
        return Ok(cur);
    }
    let want = after.0.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    let _ = loglet.await_durable(LogTicket::new(LogPos(want)), deadline)?;
    Ok(loglet.durable_pos())
}

fn hlc_at_via_read<L: VirtualLog>(loglet: &L, pos: LogPos) -> Result<Option<u64>> {
    let Some(prev) = pos.0.checked_sub(1) else {
        return Ok(None);
    };
    Ok(loglet
        .read_durable(LogPos(prev))?
        .into_iter()
        .find(|r| r.pos == pos)
        .map(|r| r.hlc_ts))
}

impl From<HyperRaftLoglet> for ReplicatedLoglet {
    fn from(loglet: HyperRaftLoglet) -> Self {
        Self::HyperRaft(loglet)
    }
}

impl From<Arc<LazyOrderLoglet>> for ReplicatedLoglet {
    fn from(loglet: Arc<LazyOrderLoglet>) -> Self {
        Self::LazyOrder(loglet)
    }
}

impl From<Arc<FastPathLoglet>> for ReplicatedLoglet {
    fn from(loglet: Arc<FastPathLoglet>) -> Self {
        Self::FastPath(loglet)
    }
}

impl VirtualLog for ReplicatedLoglet {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        match self {
            Self::HyperRaft(l) => l.append(payload, hlc_ts),
            Self::LazyOrder(l) => l.append(payload, hlc_ts),
            Self::FastPath(l) => l.append(payload, hlc_ts),
        }
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        match self {
            Self::HyperRaft(l) => l.await_durable(ticket, deadline),
            Self::LazyOrder(l) => l.await_durable(ticket, deadline),
            Self::FastPath(l) => l.await_durable(ticket, deadline),
        }
    }

    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()> {
        match self {
            Self::HyperRaft(l) => l.compact_through(materialized_durable_pos),
            Self::LazyOrder(l) => l.compact_through(materialized_durable_pos),
            Self::FastPath(l) => l.compact_through(materialized_durable_pos),
        }
    }

    fn durable_pos(&self) -> LogPos {
        match self {
            Self::HyperRaft(l) => l.durable_pos(),
            Self::LazyOrder(l) => l.durable_pos(),
            Self::FastPath(l) => l.durable_pos(),
        }
    }

    fn seal_for_reconfig(&self) -> Result<LogPos> {
        match self {
            Self::HyperRaft(l) => l.seal_for_reconfig(),
            Self::LazyOrder(l) => l.seal_for_reconfig(),
            Self::FastPath(l) => l.seal_for_reconfig(),
        }
    }

    fn note_materialized(&self, pos: LogPos) {
        match self {
            Self::HyperRaft(l) => l.note_materialized(pos),
            Self::LazyOrder(l) => l.note_materialized(pos),
            Self::FastPath(l) => l.note_materialized(pos),
        }
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        match self {
            Self::HyperRaft(l) => l.read_durable(after),
            Self::LazyOrder(l) => l.read_durable(after),
            Self::FastPath(l) => l.read_durable(after),
        }
    }

    fn last_hlc(&self) -> Result<u64> {
        match self {
            Self::HyperRaft(l) => l.last_hlc(),
            Self::LazyOrder(l) => l.last_hlc(),
            Self::FastPath(l) => l.last_hlc(),
        }
    }
}

/// Metadata returned when [`SwappableVirtualLog::hot_swap`] transitions the live log from one
/// [`ReplicatedLoglet`] protocol to another at exact global log boundary `sealed_at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SwapRecord {
    pub from_kind: LogletKind,
    pub to_kind: LogletKind,
    /// Global log position at which the predecessor segment sealed (inclusive).
    pub sealed_at: LogPos,
    /// First global log position served by the replacement segment (`sealed_at + 1`).
    pub next_base: LogPos,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SwapLifecycle {
    Open,
    Swapping,
    Sealed { at: u64 },
}

struct OwnedSegment {
    /// Global log position immediately before this segment's local position `1`.
    base: u64,
    sealed: AtomicBool,
    sealed_end: AtomicU64,
    log: ReplicatedLoglet,
}

struct ReconfigState {
    lifecycle: SwapLifecycle,
    active: usize,
    swapping_waiters: usize,
    swaps: Vec<SwapRecord>,
}

struct SwappableVirtualLogInner {
    segments: Box<[OnceLock<OwnedSegment>]>,
    active: AtomicUsize,
    hlc_floor: AtomicU64,
    materialized: AtomicU64,
    swap_wait_bound: Option<Duration>,
    reconfig: Mutex<ReconfigState>,
    changed: Condvar,
}

/// RAII transition guard for [`SwappableVirtualLog::hot_swap_until`] and
/// [`SwappableVirtualLog::seal_for_reconfig_until`]: guarantees `ReconfigState.lifecycle` can
/// never remain wedged in `SwapLifecycle::Swapping` on any error or early-return exit.
struct SwapGuard<'a> {
    inner: &'a SwappableVirtualLogInner,
    cur_seg: Option<&'a OwnedSegment>,
    sealed_at: Option<u64>,
    active: bool,
}

impl<'a> SwapGuard<'a> {
    fn new(inner: &'a SwappableVirtualLogInner) -> Self {
        Self {
            inner,
            cur_seg: None,
            sealed_at: None,
            active: true,
        }
    }

    fn note_sealed(&mut self, cur_seg: &'a OwnedSegment, global_end: u64) {
        self.cur_seg = Some(cur_seg);
        self.sealed_at = Some(global_end);
    }

    fn finish_swap(mut self, next_idx: usize, prev_hlc: u64, record: SwapRecord) -> Result<()> {
        let mut st = self.inner.reconfig.lock().map_err(|_| poisoned())?;
        self.inner.hlc_floor.fetch_max(prev_hlc, Ordering::AcqRel);
        self.inner.active.store(next_idx, Ordering::Release);
        st.active = next_idx;
        st.lifecycle = SwapLifecycle::Open;
        st.swaps.push(record);
        self.active = false;
        drop(st);
        self.inner.changed.notify_all();
        Ok(())
    }

    fn finish_sealed(mut self, prev_hlc: u64, global_end: u64) -> Result<()> {
        let mut st = self.inner.reconfig.lock().map_err(|_| poisoned())?;
        self.inner.hlc_floor.fetch_max(prev_hlc, Ordering::AcqRel);
        st.lifecycle = SwapLifecycle::Sealed { at: global_end };
        self.active = false;
        drop(st);
        self.inner.changed.notify_all();
        Ok(())
    }
}

impl Drop for SwapGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut st = self
            .inner
            .reconfig
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        st.lifecycle = match self.sealed_at {
            Some(at) => {
                if let Some(seg) = self.cur_seg {
                    seg.sealed_end.store(at, Ordering::Release);
                    seg.sealed.store(true, Ordering::Release);
                }
                SwapLifecycle::Sealed { at }
            }
            None => SwapLifecycle::Open,
        };
        drop(st);
        self.inner.changed.notify_all();
    }
}

/// Live Delos-style virtual log supporting lossless online hot-swaps across [`HyperRaftLoglet`],
/// [`LazyOrderLoglet`], and [`FastPathLoglet`] (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 8).
///
/// Cloning produces another cheap handle to the same live virtual log (mirroring
/// [`HyperRaftLoglet`]), so a [`CommitPipeline`] and an online reconfiguration controller share
/// the same active segment chain without an extra `Arc` wrapper.
///
/// The hot append and read paths resolve the active segment via an atomic index into a
/// caller-bounded `Box<[OnceLock<OwnedSegment>]>` without touching the reconfiguration lock.
/// During [`Self::hot_swap`], any concurrent writer that collides with the outgoing segment's seal
/// parks on a condition variable with a bounded wait deadline and retries seamlessly on the
/// successor segment with zero dropped commits and zero duplicate global positions.
#[derive(Clone)]
pub struct SwappableVirtualLog {
    inner: Arc<SwappableVirtualLogInner>,
}

impl SwappableVirtualLog {
    /// Opens a swappable virtual log with `initial` as segment `0` and room for `max_segments`
    /// total segments (`max_segments - 1` live hot-swaps).
    pub fn new(initial: ReplicatedLoglet, max_segments: usize) -> Result<Self> {
        Self::build(initial, max_segments, None)
    }

    /// Opens a swappable virtual log with an explicit non-zero bound on reconfiguration waits
    /// (`append`, `hot_swap`, `seal_for_reconfig`).
    pub fn with_swap_wait_bound(
        initial: ReplicatedLoglet,
        max_segments: usize,
        swap_wait_bound: Duration,
    ) -> Result<Self> {
        if swap_wait_bound.is_zero() {
            return Err(LimboError::InvalidArgument(
                "swappable log: swap_wait_bound must be non-zero".into(),
            ));
        }
        Self::build(initial, max_segments, Some(swap_wait_bound))
    }

    fn build(
        initial: ReplicatedLoglet,
        max_segments: usize,
        swap_wait_bound: Option<Duration>,
    ) -> Result<Self> {
        if max_segments == 0 {
            return Err(LimboError::InvalidArgument(
                "swappable log: max_segments must be at least 1".into(),
            ));
        }
        let mut slots = Vec::with_capacity(max_segments);
        slots.resize_with(max_segments, OnceLock::new);
        let first = OwnedSegment {
            base: 0,
            sealed: AtomicBool::new(false),
            sealed_end: AtomicU64::new(0),
            log: initial,
        };
        let slot0 = slots.first().ok_or_else(|| {
            LimboError::InternalError("swappable log: missing initial slot".into())
        })?;
        slot0.set(first).map_err(|_| {
            LimboError::InternalError("swappable log: initial slot occupied".into())
        })?;
        Ok(Self {
            inner: Arc::new(SwappableVirtualLogInner {
                segments: slots.into_boxed_slice(),
                active: AtomicUsize::new(0),
                hlc_floor: AtomicU64::new(0),
                materialized: AtomicU64::new(0),
                swap_wait_bound,
                reconfig: Mutex::new(ReconfigState {
                    lifecycle: SwapLifecycle::Open,
                    active: 0,
                    swapping_waiters: 0,
                    swaps: Vec::new(),
                }),
                changed: Condvar::new(),
            }),
        })
    }

    fn lock_reconfig(&self) -> Result<MutexGuard<'_, ReconfigState>> {
        self.inner.reconfig.lock().map_err(|_| poisoned())
    }

    fn default_wait_deadline(&self) -> Instant {
        let bound = match self.inner.swap_wait_bound {
            Some(d) => d,
            None => {
                let idx = self.inner.active.load(Ordering::Acquire);
                self.segment(idx)
                    .map_or(RECONFIG_WAIT_HORIZON, |seg| seg.log.seal_wait_bound())
            }
        };
        let now = Instant::now();
        now.checked_add(bound)
            .or_else(|| now.checked_add(RECONFIG_WAIT_HORIZON))
            .unwrap_or(now)
    }

    fn wait_until_not_swapping<'a>(
        &'a self,
        mut st: MutexGuard<'a, ReconfigState>,
        deadline: Instant,
    ) -> Result<MutexGuard<'a, ReconfigState>> {
        while st.lifecycle == SwapLifecycle::Swapping {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            st.swapping_waiters = st.swapping_waiters.saturating_add(1);
            match self.inner.changed.wait_timeout(st, left) {
                Ok((mut guard, _)) => {
                    guard.swapping_waiters = guard.swapping_waiters.saturating_sub(1);
                    st = guard;
                }
                Err(_) => return Err(poisoned()),
            }
        }
        Ok(st)
    }

    fn segment(&self, index: usize) -> Result<&OwnedSegment> {
        self.inner
            .segments
            .get(index)
            .and_then(OnceLock::get)
            .ok_or_else(|| {
                LimboError::InternalError(format!("swappable log: missing segment {index}"))
            })
    }

    /// Protocol currently serving new appends.
    pub fn active_kind(&self) -> Result<LogletKind> {
        let idx = self.inner.active.load(Ordering::Acquire);
        Ok(self.segment(idx)?.log.kind())
    }

    /// Number of threads currently parked waiting on the active segment's durability bell.
    #[must_use]
    pub fn active_durable_waiter_count(&self) -> usize {
        let idx = self.inner.active.load(Ordering::Acquire);
        self.segment(idx)
            .map_or(0, |seg| seg.log.durable_waiter_count())
    }

    /// Number of segments installed (`1` plus completed hot-swaps).
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.inner.active.load(Ordering::Acquire).saturating_add(1)
    }

    /// Ordered history of completed hot-swaps.
    pub fn swap_history(&self) -> Result<Vec<SwapRecord>> {
        Ok(self.lock_reconfig()?.swaps.clone())
    }

    /// Highest global position noted as materialized across all segments.
    #[must_use]
    pub fn materialized_pos(&self) -> LogPos {
        LogPos(self.inner.materialized.load(Ordering::Acquire))
    }

    /// Seals the current active segment at its exact durable position `L` and installs `next` to
    /// serve global positions `L + 1..` without dropping or duplicating any concurrent append.
    pub fn hot_swap(&self, next: ReplicatedLoglet) -> Result<SwapRecord> {
        self.hot_swap_until(next, self.default_wait_deadline())
    }

    /// Bounded-deadline variant of [`Self::hot_swap`]: returns [`LimboError::Busy`] if another
    /// reconfiguration does not finish by `deadline`.
    pub fn hot_swap_until(&self, next: ReplicatedLoglet, deadline: Instant) -> Result<SwapRecord> {
        if next.durable_pos() != LogPos(0) {
            return Err(LimboError::InvalidArgument(
                "swappable log: replacement loglet must be empty".into(),
            ));
        }
        let to_kind = next.kind();
        let (cur_idx, mut guard) = {
            let mut st = self.wait_until_not_swapping(self.lock_reconfig()?, deadline)?;
            if matches!(st.lifecycle, SwapLifecycle::Sealed { .. }) {
                return Err(LimboError::ReadOnly);
            }
            let next_idx = st
                .active
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            if next_idx >= self.inner.segments.len() {
                return Err(LimboError::InvalidArgument(format!(
                    "swappable log: segment capacity {} exhausted",
                    self.inner.segments.len()
                )));
            }
            st.lifecycle = SwapLifecycle::Swapping;
            (st.active, SwapGuard::new(&self.inner))
        };

        let cur_seg = self.segment(cur_idx)?;
        let from_kind = cur_seg.log.kind();
        let local_end = cur_seg.log.seal_for_reconfig()?;
        guard.note_sealed(cur_seg, cur_seg.base.saturating_add(local_end.0));

        let global_end = cur_seg
            .base
            .checked_add(local_end.0)
            .ok_or(LimboError::IntegerOverflow)?;
        let next_base = global_end
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let prev_hlc = cur_seg.log.last_hlc()?;
        let next_idx = cur_idx.checked_add(1).ok_or(LimboError::IntegerOverflow)?;

        // Publish seal bounds on the outgoing segment BEFORE installing the successor and
        // publishing `active = next_idx`, so every reader observing `active == next_idx` sees
        // `cur_seg`'s exact closed boundary and the initialized successor.
        cur_seg.sealed_end.store(global_end, Ordering::Release);
        cur_seg.sealed.store(true, Ordering::Release);

        let slot = self.inner.segments.get(next_idx).ok_or_else(|| {
            LimboError::InternalError(format!("swappable log: missing slot {next_idx}"))
        })?;
        slot.set(OwnedSegment {
            base: global_end,
            sealed: AtomicBool::new(false),
            sealed_end: AtomicU64::new(0),
            log: next,
        })
        .map_err(|_| {
            LimboError::InternalError(format!("swappable log: slot {next_idx} already occupied"))
        })?;

        let record = SwapRecord {
            from_kind,
            to_kind,
            sealed_at: LogPos(global_end),
            next_base: LogPos(next_base),
        };
        guard.finish_swap(next_idx, prev_hlc, record)?;

        tracing::info!(
            target: "amphora.replication.loglet",
            event = "virtual_log.hot_swap",
            from = ?from_kind,
            to = ?to_kind,
            sealed_at = global_end,
            next_base,
            "virtual log hot-swap completed"
        );
        Ok(record)
    }

    /// Bounded-deadline variant of [`VirtualLog::append`]: returns [`LimboError::Busy`] if a
    /// colliding reconfiguration does not finish by `deadline`.
    pub fn append_until(
        &self,
        payload: &[u8],
        hlc_ts: u64,
        deadline: Instant,
    ) -> Result<LogTicket> {
        loop {
            // Load `active` before `hlc_floor` to pair with `finish_swap`'s store order
            // (`hlc_floor` before `active`), ensuring every retry and new append on a successor
            // sees the sealed predecessor's HLC floor.
            let idx = self.inner.active.load(Ordering::Acquire);
            let floor = self.inner.hlc_floor.load(Ordering::Acquire);
            if hlc_ts <= floor {
                return Err(LimboError::InvalidArgument(format!(
                    "swappable log: hlc {hlc_ts} does not follow sealed floor {floor}"
                )));
            }
            let seg = self.segment(idx)?;
            match seg.log.append(payload, hlc_ts) {
                Ok(local_ticket) => {
                    let local = local_ticket.local_pos();
                    let global = seg
                        .base
                        .checked_add(local)
                        .ok_or(LimboError::IntegerOverflow)?;
                    return Ok(LogTicket::for_segment(idx, local, global));
                }
                Err(LimboError::ReadOnly) => {
                    let st = self.wait_until_not_swapping(self.lock_reconfig()?, deadline)?;
                    if st.lifecycle == SwapLifecycle::Open && st.active > idx {
                        continue;
                    }
                    return Err(LimboError::ReadOnly);
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Bounded-deadline variant of [`VirtualLog::seal_for_reconfig`]: returns [`LimboError::Busy`]
    /// if an in-flight reconfiguration does not finish by `deadline`.
    pub fn seal_for_reconfig_until(&self, deadline: Instant) -> Result<LogPos> {
        let (cur_idx, mut guard) = {
            let mut st = self.wait_until_not_swapping(self.lock_reconfig()?, deadline)?;
            if let SwapLifecycle::Sealed { at } = st.lifecycle {
                return Ok(LogPos(at));
            }
            st.lifecycle = SwapLifecycle::Swapping;
            (st.active, SwapGuard::new(&self.inner))
        };

        let seg = self.segment(cur_idx)?;
        let local_end = seg.log.seal_for_reconfig()?;
        guard.note_sealed(seg, seg.base.saturating_add(local_end.0));

        let global_end = seg
            .base
            .checked_add(local_end.0)
            .ok_or(LimboError::IntegerOverflow)?;
        let prev_hlc = seg.log.last_hlc()?;
        seg.sealed_end.store(global_end, Ordering::Release);
        seg.sealed.store(true, Ordering::Release);

        guard.finish_sealed(prev_hlc, global_end)?;
        Ok(LogPos(global_end))
    }

    fn bound_segment(&self, seg_idx: usize, local: u64, global: LogPos) -> Result<&OwnedSegment> {
        let Some(seg) = self.inner.segments.get(seg_idx).and_then(OnceLock::get) else {
            return Err(LimboError::InvalidArgument(format!(
                "swappable log: ticket segment {seg_idx} is not installed"
            )));
        };
        if seg.base.checked_add(local) != Some(global.0) {
            return Err(LimboError::InvalidArgument(format!(
                "swappable log: ticket (segment={seg_idx}, local={local}, pos={}) does not match segment base {}",
                global.0, seg.base
            )));
        }
        Ok(seg)
    }

    /// Resolves the segment holding a committed durable record at `global_pos` among segments
    /// `0..=max_idx`, skipping sealed segments whose `sealed_end < global_pos`.
    fn committed_owner_of(
        &self,
        global_pos: LogPos,
        max_idx: usize,
    ) -> Result<Option<(usize, &OwnedSegment, LogPos)>> {
        if global_pos.0 == 0 {
            return Ok(None);
        }
        for idx in 0..=max_idx {
            let seg = self.segment(idx)?;
            if global_pos.0 <= seg.base {
                continue;
            }
            let is_sealed = seg.sealed.load(Ordering::Acquire);
            if !is_sealed || global_pos.0 <= seg.sealed_end.load(Ordering::Acquire) {
                let local = global_pos
                    .0
                    .checked_sub(seg.base)
                    .ok_or(LimboError::IntegerOverflow)?;
                return Ok(Some((idx, seg, LogPos(local))));
            }
        }
        Ok(None)
    }

    /// Whether `ticket`'s append was permanently refused (either overwritten/rejected by its
    /// segment or left past the seal boundary of its sealed segment).
    pub fn refused(&self, ticket: LogTicket) -> Result<bool> {
        let global = ticket.pos();
        if global.0 == 0 {
            return Ok(false);
        }
        if let Some(seg_idx) = ticket.bound_segment() {
            let local = ticket.local_pos();
            if local == 0 {
                return Err(LimboError::InvalidArgument(format!(
                    "swappable log: segment-bound ticket at global {} has local position 0",
                    global.0
                )));
            }
            let seg = self.bound_segment(seg_idx, local, global)?;
            if seg.sealed.load(Ordering::Acquire)
                && global.0 > seg.sealed_end.load(Ordering::Acquire)
            {
                return Ok(true);
            }
            return seg.log.refused(LogPos(local));
        }
        let max_idx = self.inner.active.load(Ordering::Acquire);
        let Some((_, seg, local)) = self.committed_owner_of(global, max_idx)? else {
            return Ok(false);
        };
        seg.log.refused(local)
    }

    pub fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos> {
        loop {
            let cur = self.durable_pos();
            if cur > after {
                return Ok(cur);
            }
            let idx = self.inner.active.load(Ordering::Acquire);
            let seg = self.segment(idx)?;
            let local_after = after.0.saturating_sub(seg.base);
            match seg.log.wait_durable_past(LogPos(local_after), deadline) {
                Ok(_) => return Ok(self.durable_pos()),
                Err(LimboError::ReadOnly) => {
                    let st = self.wait_until_not_swapping(self.lock_reconfig()?, deadline)?;
                    if st.lifecycle == SwapLifecycle::Open && st.active > idx {
                        continue;
                    }
                    drop(st);
                    let cur = self.durable_pos();
                    if cur > after {
                        return Ok(cur);
                    }
                    return Err(LimboError::ReadOnly);
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>> {
        let max_idx = self.inner.active.load(Ordering::Acquire);
        let Some((_, seg, local)) = self.committed_owner_of(pos, max_idx)? else {
            return Ok(None);
        };
        seg.log.hlc_at(local)
    }
}

impl VirtualLog for SwappableVirtualLog {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> Result<LogTicket> {
        self.append_until(payload, hlc_ts, self.default_wait_deadline())
    }

    fn await_durable(&self, ticket: LogTicket, deadline: Instant) -> Result<LogPos> {
        let global = ticket.pos();
        if global.0 == 0 {
            return Err(LimboError::InvalidArgument(
                "swappable log: ticket position 0 has no owning segment".into(),
            ));
        }
        if let Some(seg_idx) = ticket.bound_segment() {
            let local = ticket.local_pos();
            if local == 0 {
                return Err(LimboError::InvalidArgument(
                    "swappable log: ticket local position 0 is invalid".into(),
                ));
            }
            let seg = self.bound_segment(seg_idx, local, global)?;
            if seg.sealed.load(Ordering::Acquire)
                && global.0 > seg.sealed_end.load(Ordering::Acquire)
            {
                return Err(LimboError::ReadOnly);
            }
            let local_durable = seg
                .log
                .await_durable(LogTicket::new(LogPos(local)), deadline)?;
            return seg
                .base
                .checked_add(local_durable.0)
                .map(LogPos)
                .ok_or(LimboError::IntegerOverflow);
        }
        loop {
            let max_idx = self.inner.active.load(Ordering::Acquire);
            let Some((idx, seg, local)) = self.committed_owner_of(global, max_idx)? else {
                let st = self.wait_until_not_swapping(self.lock_reconfig()?, deadline)?;
                if st.lifecycle == SwapLifecycle::Open && st.active > max_idx {
                    continue;
                }
                return Err(LimboError::ReadOnly);
            };
            match seg.log.await_durable(LogTicket::new(local), deadline) {
                Ok(_) => return Ok(global),
                Err(LimboError::ReadOnly) => {
                    let st = self.wait_until_not_swapping(self.lock_reconfig()?, deadline)?;
                    if st.lifecycle == SwapLifecycle::Open
                        && st.active > idx
                        && (!seg.sealed.load(Ordering::Acquire)
                            || global.0 > seg.sealed_end.load(Ordering::Acquire))
                    {
                        continue;
                    }
                    return Err(LimboError::ReadOnly);
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn compact_through(&self, materialized_durable_pos: LogPos) -> Result<()> {
        let p = materialized_durable_pos.0;
        let durable = self.durable_pos().0;
        if p > durable {
            return Err(LimboError::InvalidArgument(format!(
                "swappable log: compaction through {p} passes durable {durable}"
            )));
        }
        let fence = self.inner.materialized.load(Ordering::Acquire);
        if p > fence {
            return Err(LimboError::InvalidArgument(format!(
                "swappable log: compaction through {p} passes materialized {fence}"
            )));
        }
        let max_idx = self.inner.active.load(Ordering::Acquire);
        for idx in 0..=max_idx {
            let seg = self.segment(idx)?;
            if p <= seg.base {
                break;
            }
            let capped = if seg.sealed.load(Ordering::Acquire) {
                p.min(seg.sealed_end.load(Ordering::Acquire))
            } else {
                p
            };
            let local = capped.saturating_sub(seg.base);
            if local > 0 {
                seg.log.compact_through(LogPos(local))?;
            }
        }
        Ok(())
    }

    fn durable_pos(&self) -> LogPos {
        let idx = self.inner.active.load(Ordering::Acquire);
        match self.segment(idx) {
            Ok(seg) => LogPos(seg.base.saturating_add(seg.log.durable_pos().0)),
            Err(_) => LogPos(0),
        }
    }

    fn seal_for_reconfig(&self) -> Result<LogPos> {
        self.seal_for_reconfig_until(self.default_wait_deadline())
    }

    fn note_materialized(&self, pos: LogPos) {
        let durable = self.durable_pos().0;
        let clamped = pos.0.min(durable);
        self.inner.materialized.fetch_max(clamped, Ordering::AcqRel);
        let max_idx = self.inner.active.load(Ordering::Acquire);
        for idx in 0..=max_idx {
            let Ok(seg) = self.segment(idx) else {
                break;
            };
            if clamped <= seg.base {
                break;
            }
            let capped = if seg.sealed.load(Ordering::Acquire) {
                clamped.min(seg.sealed_end.load(Ordering::Acquire))
            } else {
                clamped
            };
            let local = capped.saturating_sub(seg.base);
            if local > 0 {
                seg.log.note_materialized(LogPos(local));
            }
        }
    }

    fn read_durable(&self, after: LogPos) -> Result<Vec<LogRecord>> {
        let max_idx = self.inner.active.load(Ordering::Acquire);
        let mut out = Vec::new();
        for idx in 0..=max_idx {
            let seg = self.segment(idx)?;
            let is_sealed = seg.sealed.load(Ordering::Acquire);
            let sealed_end = seg.sealed_end.load(Ordering::Acquire);
            if is_sealed && sealed_end <= after.0 {
                continue;
            }
            let local_after = after.0.saturating_sub(seg.base);
            let records = seg.log.read_durable(LogPos(local_after))?;
            for mut record in records {
                let global = seg
                    .base
                    .checked_add(record.pos.0)
                    .ok_or(LimboError::IntegerOverflow)?;
                if is_sealed && global > sealed_end {
                    continue;
                }
                record.pos = LogPos(global);
                out.push(record);
            }
        }
        Ok(out)
    }

    fn last_hlc(&self) -> Result<u64> {
        let idx = self.inner.active.load(Ordering::Acquire);
        let active_hlc = self.segment(idx)?.log.last_hlc()?;
        Ok(self.inner.hlc_floor.load(Ordering::Acquire).max(active_hlc))
    }
}

/// Extension trait for [`VirtualLog`] implementations wired into [`CommitPipeline`].
pub trait PipelineLog: VirtualLog {
    fn member_id(&self) -> u64;
    fn refused(&self, ticket: LogTicket) -> Result<bool>;
    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>>;
    fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos>;
}

impl PipelineLog for HyperRaftLoglet {
    fn member_id(&self) -> u64 {
        self.id()
    }

    fn refused(&self, ticket: LogTicket) -> Result<bool> {
        HyperRaftLoglet::refused(self, LogPos(ticket.local_pos()))
    }

    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>> {
        HyperRaftLoglet::hlc_at(self, pos)
    }

    fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos> {
        HyperRaftLoglet::wait_durable_past(self, after, deadline)
    }
}

impl PipelineLog for ReplicatedLoglet {
    fn member_id(&self) -> u64 {
        self.id()
    }

    fn refused(&self, ticket: LogTicket) -> Result<bool> {
        ReplicatedLoglet::refused(self, LogPos(ticket.local_pos()))
    }

    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>> {
        ReplicatedLoglet::hlc_at(self, pos)
    }

    fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos> {
        ReplicatedLoglet::wait_durable_past(self, after, deadline)
    }
}

impl PipelineLog for SwappableVirtualLog {
    fn member_id(&self) -> u64 {
        let idx = self.inner.active.load(Ordering::Acquire);
        self.segment(idx).map_or(0, |seg| seg.log.id())
    }

    fn refused(&self, ticket: LogTicket) -> Result<bool> {
        SwappableVirtualLog::refused(self, ticket)
    }

    fn hlc_at(&self, pos: LogPos) -> Result<Option<u64>> {
        SwappableVirtualLog::hlc_at(self, pos)
    }

    fn wait_durable_past(&self, after: LogPos, deadline: Instant) -> Result<LogPos> {
        SwappableVirtualLog::wait_durable_past(self, after, deadline)
    }
}

/// A commit the group made durable: its position and timestamp, and whether this member's
/// overlay indexed it before the writer's deadline. Unindexed, [`CommitPipeline::get_as_of`] at
/// or past `hlc` refuses [`LimboError::Busy`] until [`CommitPipeline::index_through`] reaches
/// `pos`, which the next writer's commit or the next [`CommitPipeline::materialize`] that finds
/// room does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Committed {
    pub pos: LogPos,
    pub hlc: u64,
    pub indexed: bool,
}

/// A member's commit path: checked, stamped, replicated, indexed at commit, materialized later.
/// One ACE1 envelope's bytes travel it unchanged: appended, replicated, indexed by the overlay
/// and applied by the materializer, every operation of every kind.
pub struct CommitPipeline<L = HyperRaftLoglet> {
    loglet: L,
    overlay: LogTailOverlay,
    clock: HlcClock,
    /// Held from a commit's timestamp to its append, so timestamps rise with positions.
    order: Mutex<()>,
    /// The last position indexed into the overlay; the materializer applies only through it.
    /// Read without a lock, so an indexer parked for overlay room never holds back the
    /// materializer that frees it.
    indexed: AtomicU64,
    /// The timestamp of `indexed`, stored before `indexed` advances so readers at or below it
    /// never wait on unindexed commits.
    indexed_hlc: AtomicU64,
    /// Whether a caller is indexing: one at a time, in commit order; the others wait on
    /// `indexer_done`, each until its own deadline.
    indexing: Mutex<bool>,
    indexer_done: Condvar,
}

/// The one caller indexing: lets the next in when dropped.
struct IndexerClaim<'p, L> {
    pipeline: &'p CommitPipeline<L>,
}

impl<L> Drop for IndexerClaim<'_, L> {
    fn drop(&mut self) {
        let mut indexing = self
            .pipeline
            .indexing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *indexing = false;
        self.pipeline.indexer_done.notify_all();
    }
}

impl<L: PipelineLog> CommitPipeline<L> {
    /// The pipeline of `loglet`'s member, its overlay bounded by `overlay_budget` bytes.
    pub fn new(loglet: L, overlay_budget: u64) -> Self {
        Self {
            loglet,
            overlay: LogTailOverlay::new(overlay_budget),
            clock: HlcClock::new(),
            order: Mutex::new(()),
            indexed: AtomicU64::new(0),
            indexed_hlc: AtomicU64::new(0),
            indexing: Mutex::new(false),
            indexer_done: Condvar::new(),
        }
    }

    pub fn loglet(&self) -> &L {
        &self.loglet
    }

    pub fn overlay(&self) -> &LogTailOverlay {
        &self.overlay
    }

    pub fn clock(&self) -> &HlcClock {
        &self.clock
    }

    /// The last position indexed into the overlay.
    pub fn indexed(&self) -> Result<LogPos> {
        Ok(LogPos(self.indexed.load(Ordering::Acquire)))
    }

    /// Replicates one encoded commit and settles `batch`, the header its rows are published by
    /// (`docs/CONCURRENCY_DESIGN.md` Item 3.2): refused [`LimboError::Corrupt`] before anything
    /// is appended unless its XXH3-64 checks hold; stamped past every timestamp the member saw
    /// (Kulkarni's receive rule at `physical_us`); appended once; returned once the group made
    /// it durable, after this member indexed it so the writer reads it back at once, or with
    /// [`Committed::indexed`] false when the overlay had no room for it by `deadline`.
    ///
    /// `batch` turns `Committed` at the commit's timestamp once the group made it durable and
    /// this member indexed it or `deadline` passed doing so; `Aborted` once it can never commit:
    /// refused before it was appended, or its position taken by another leader's entry. A
    /// deadline passing before the group made it durable, or the member stopping, leaves it in
    /// flight: the group may still commit it.
    pub fn replicate(
        &self,
        envelope: &[u8],
        physical_us: u64,
        deadline: Instant,
        batch: &CommitBatchHeader,
    ) -> Result<Committed> {
        let (ticket, hlc) = match self.append_stamped(envelope, physical_us) {
            Ok(appended) => appended,
            Err(e) => {
                batch.publish_aborted()?;
                return Err(e);
            }
        };
        self.settle(ticket, hlc, deadline, batch)
    }

    /// Waits for the entry `ticket` names, stamped `hlc`, and settles `batch` by its fate.
    fn settle(
        &self,
        ticket: LogTicket,
        hlc: u64,
        deadline: Instant,
        batch: &CommitBatchHeader,
    ) -> Result<Committed> {
        let pos = match self.loglet.await_durable(ticket, deadline) {
            Ok(pos) => pos,
            Err(e) => {
                if self.loglet.refused(ticket)? {
                    batch.publish_aborted()?;
                }
                return Err(e);
            }
        };
        let indexed = match self.index_through(pos, deadline) {
            Ok(_) => true,
            Err(e) => {
                tracing::warn!(
                    target: "amphora.replication.pipeline",
                    event = "commit.unindexed",
                    member = self.loglet.member_id(),
                    pos = pos.0,
                    error = %e,
                    "a durable commit was not indexed by its deadline"
                );
                false
            }
        };
        batch.publish_committed(hlc)?;
        Ok(Committed { pos, hlc, indexed })
    }

    fn append_stamped(&self, envelope: &[u8], physical_us: u64) -> Result<(LogTicket, u64)> {
        EnvelopeSlice::decode(envelope)?;
        let _order = self.order.lock().map_err(|_| poisoned())?;
        let seen = self.loglet.last_hlc()?;
        if seen >= HlcTimestamp::MIN_RAW {
            self.clock
                .observe(physical_us, HlcTimestamp::from_raw(seen)?)?;
        }
        let hlc = self.clock.tick(physical_us)?.as_u64();
        Ok((self.loglet.append(envelope, hlc)?, hlc))
    }

    /// Indexes every record the member applied and the overlay lacks, in commit order, until
    /// `pos` is indexed, parking for the member's apply and for overlay room until `deadline`
    /// ([`LimboError::Busy`], [`LimboError::MemoryBudget`]); while another caller indexes, waits
    /// for it until `deadline` ([`LimboError::Busy`]). A record whose envelope fails its checks
    /// stops indexing there, [`LimboError::Corrupt`], and nothing at or after it is indexed.
    pub fn index_through(&self, pos: LogPos, deadline: Instant) -> Result<LogPos> {
        let Some(_claim) = self.claim_indexer(pos, deadline)? else {
            return self.indexed();
        };
        let mut done = self.indexed.load(Ordering::Acquire);
        while done < pos.0 {
            if self.loglet.durable_pos().0 <= done {
                self.loglet.wait_durable_past(LogPos(done), deadline)?;
                continue;
            }
            let records = self.loglet.read_durable(LogPos(done))?;
            if records.first().map(|r| r.pos.0) != done.checked_add(1) {
                return Err(LimboError::InvalidArgument(format!(
                    "commit pipeline: the log no longer holds {} for the overlay",
                    done.saturating_add(1)
                )));
            }
            for record in records.into_iter().take_while(|r| r.pos <= pos) {
                let at = HlcTimestamp::from_raw(record.hlc_ts)?;
                self.overlay.index_durable_waiting(
                    record.hlc_ts,
                    record.payload.into_boxed_slice(),
                    deadline,
                )?;
                self.clock.observe(at.physical_us(), at)?;
                done = record.pos.0;
                self.indexed_hlc.store(record.hlc_ts, Ordering::Release);
                self.indexed.store(done, Ordering::Release);
            }
        }
        Ok(LogPos(done))
    }

    /// Becomes the one caller indexing, waiting for another until `deadline`; none once `pos`
    /// is indexed.
    fn claim_indexer(&self, pos: LogPos, deadline: Instant) -> Result<Option<IndexerClaim<'_, L>>> {
        let mut indexing = self.indexing.lock().map_err(|_| poisoned())?;
        loop {
            if self.indexed.load(Ordering::Acquire) >= pos.0 {
                return Ok(None);
            }
            if !*indexing {
                *indexing = true;
                return Ok(Some(IndexerClaim { pipeline: self }));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(LimboError::Busy);
            }
            indexing = self
                .indexer_done
                .wait_timeout(indexing, left)
                .map_err(|_| poisoned())?
                .0;
        }
    }

    /// The overlay's newest version of `key` at or before `snap_ts`; refused [`LimboError::Busy`]
    /// when a durable commit at or before `snap_ts` has not yet been indexed into the overlay.
    pub fn get_as_of(&self, tree: u64, key: &[u8], snap_ts: u64) -> Result<OverlayHit> {
        let indexed = self.indexed.load(Ordering::Acquire);
        let indexed_hlc = self.indexed_hlc.load(Ordering::Acquire);
        let durable = self.loglet.durable_pos().0;
        if durable > indexed && snap_ts > indexed_hlc {
            let next = indexed.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            match self.loglet.hlc_at(LogPos(next))? {
                Some(next_hlc) if snap_ts < next_hlc => {}
                _ => return Err(LimboError::Busy),
            }
        }
        self.overlay.get_as_of(tree, key, snap_ts)
    }

    /// Indexes what the member applied and the overlay has room for now, unless another caller
    /// is indexing, then hands every indexed record the materializer has not applied, in commit
    /// order and as the log holds it, to `materializer`: the overlay drops what it applied and
    /// the loglet's compaction fence rises over it. What it did not apply is handed again by the
    /// next call. Returns [`LimboError::MemoryBudget`] if indexing could not fit the next record
    /// and nothing was materialized to free room.
    pub fn materialize(
        &self,
        materializer: &mut KeyPartitionedMaterializer,
        target: &dyn MaterializeTarget,
        sinks: &[&dyn DownstreamSink],
    ) -> Result<Option<Materialized>> {
        let mut index_budget_err = None;
        match self.index_through(self.loglet.durable_pos(), Instant::now()) {
            // Another caller is indexing, or the overlay is full until this call frees room.
            Ok(_) | Err(LimboError::Busy) => {}
            Err(LimboError::MemoryBudget(e)) => {
                index_budget_err = Some(LimboError::MemoryBudget(e));
            }
            Err(e) => return Err(e),
        }
        let through = self.indexed()?;
        let mut records = self.loglet.read_durable(materializer.applied())?;
        records.retain(|r| r.pos <= through);
        if records.is_empty() {
            if let Some(err) = index_budget_err {
                return Err(err);
            }
            return Ok(None);
        }
        materializer
            .materialize(&records, target, sinks, &self.overlay, &self.loglet)
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amphora_engine::storage::versioned::commit_envelope::{EnvelopeOp, EnvelopeSlabPool};
    use amphora_engine::storage::versioned::resolver::BatchVisibility;
    use hyper_raft::proto::EntryType;

    /// Member `id`'s tail, leading in term 1, no owner thread driving it.
    fn leading_tail(id: u64) -> Arc<Tail> {
        Arc::new(Tail {
            id,
            budget: 1 << 20,
            election_timeout: Duration::from_millis(200),
            state: Mutex::new(TailState {
                phase: Phase::Open,
                lead: Some(1),
                next_pos: 1,
                last_hlc: 0,
                pending: VecDeque::new(),
                seal: None,
                refused: None,
                records: VecDeque::new(),
                kept: 0,
                held: 0,
                durable: 0,
            }),
            changed: Condvar::new(),
            durable: AtomicU64::new(0),
            materialized: AtomicU64::new(0),
            bell: Arc::new(Bell {
                rung: Mutex::new(false),
                cv: Condvar::new(),
            }),
        })
    }

    /// The group's committed entry at `pos` from member `proposer`, carrying `payload`.
    fn commit_entry(tail: &Tail, pos: u64, proposer: u64, payload: &[u8]) {
        let data = frame(KIND_ENTRY, pos, pos, payload).unwrap();
        let context = proposer.to_le_bytes();
        tail.commit(&EntryRef {
            index: pos,
            term: 1,
            kind: EntryType::EntryNormal,
            context: &context,
            data: &data,
        })
        .unwrap();
    }

    /// Review v3 P2 #3 (CC-3.3): do apply committed entries past a member's tail budget, as a
    /// follower whose materializer lags does; expect each applied, never a halt, the member
    /// marked full so its owner holds its apply, and compaction lifting that and ringing the
    /// owner.
    #[test]
    fn kept_records_past_the_budget_hold_apply_until_compaction_and_never_halt() {
        let tail = leading_tail(2);
        let budget = tail.budget;
        let payload = vec![7u8; usize::try_from(budget / 4).unwrap()];
        for pos in 1..=5u64 {
            commit_entry(&tail, pos, 1, &payload);
        }
        let loglet = HyperRaftLoglet {
            tail: Arc::clone(&tail),
        };
        assert_eq!(
            loglet.durable_pos(),
            LogPos(5),
            "a committed entry was refused"
        );
        assert!(tail.keeps_full().unwrap());
        assert_ne!(tail.lock().unwrap().phase, Phase::Stopped);
        *tail.bell.rung.lock().unwrap() = false;
        loglet.note_materialized(LogPos(2));
        loglet.compact_through(LogPos(2)).unwrap();
        assert!(!tail.keeps_full().unwrap());
        assert!(
            *tail.bell.rung.lock().unwrap(),
            "the owner was not woken to lift the hold"
        );
        assert_eq!(loglet.read_durable(LogPos(0)).unwrap().len(), 3);
    }

    /// Review v3 (no-implicit-states): do seal on the member that leads, then lose the lead
    /// before the seal's entry commits and lead again in a later term; expect the waiting seal
    /// refused `ReadOnly`, the member open again, taking appends, and a new seal proposed.
    #[test]
    fn a_seal_whose_lead_was_lost_leaves_the_member_open_to_lead_and_seal_again() {
        let tail = leading_tail(1);
        let loglet = HyperRaftLoglet {
            tail: Arc::clone(&tail),
        };
        let law = AdaptiveWaveLaw::new();
        std::thread::scope(|s| {
            let sealing = s.spawn(|| loglet.seal_for_reconfig());
            while tail.lock().unwrap().phase != Phase::Sealing {
                std::thread::yield_now();
            }
            let proposed = tail.proposals(Some(1), &law).unwrap();
            assert_eq!(proposed.len(), 1, "the seal frame was not proposed");
            tail.proposals(None, &law).unwrap();
            assert!(matches!(sealing.join().unwrap(), Err(LimboError::ReadOnly)));
        });
        assert_eq!(tail.lock().unwrap().phase, Phase::Open);
        tail.proposals(Some(2), &law).unwrap();
        assert!(
            loglet.leads().unwrap(),
            "the re-elected member refuses appends"
        );
        loglet.append(&envelope(1), 10).unwrap();
        std::thread::scope(|s| {
            let sealing = s.spawn(|| loglet.seal_for_reconfig());
            while tail.lock().unwrap().phase != Phase::Sealing {
                std::thread::yield_now();
            }
            let proposed = tail.proposals(Some(2), &law).unwrap();
            assert_eq!(
                proposed.len(),
                2,
                "the append and a new seal were not proposed"
            );
            tail.stop();
            assert!(matches!(sealing.join().unwrap(), Err(LimboError::ReadOnly)));
        });
    }

    /// Review v3 (event-driven, every wait bounded): do seal on the member that leads while its
    /// kept records fill its budget, so its owner holds its apply; expect `Busy` rather than a
    /// wait only compaction could end, and after compaction a retried seal returning the seal's
    /// position once the group applies it.
    #[test]
    fn a_seal_on_a_member_holding_its_apply_is_refused_busy_until_compaction() {
        let tail = leading_tail(1);
        let payload = vec![7u8; usize::try_from(tail.budget / 2).unwrap()];
        commit_entry(&tail, 1, 2, &payload);
        commit_entry(&tail, 2, 2, &payload);
        let loglet = HyperRaftLoglet {
            tail: Arc::clone(&tail),
        };
        assert!(matches!(loglet.seal_for_reconfig(), Err(LimboError::Busy)));
        assert_eq!(tail.lock().unwrap().phase, Phase::Sealing);
        loglet.note_materialized(LogPos(2));
        loglet.compact_through(LogPos(2)).unwrap();
        std::thread::scope(|s| {
            let sealing = s.spawn(|| loglet.seal_for_reconfig());
            let seal = frame(KIND_SEAL, 0, 2, &[]).unwrap();
            let context = 1u64.to_le_bytes();
            tail.commit(&EntryRef {
                index: 3,
                term: 1,
                kind: EntryType::EntryNormal,
                context: &context,
                data: &seal,
            })
            .unwrap();
            assert_eq!(sealing.join().unwrap().unwrap(), LogPos(2));
        });
    }

    fn envelope(txn_id: u64) -> Vec<u8> {
        let mut pool = EnvelopeSlabPool::new(1 << 12, 1).unwrap();
        let encoded = pool
            .encode(
                txn_id,
                txn_id,
                &[EnvelopeOp::Put {
                    tree: 1,
                    key: b"k",
                    value: b"v",
                }],
            )
            .unwrap();
        pool.slice(encoded).unwrap().as_bytes().to_vec()
    }

    /// CC-3.2, CC-3.3: do append a batch on the member that leads, then apply another leader's
    /// entry at the batch's position, as a leader change does; expect the batch refused
    /// `ReadOnly`, its header published `Aborted`, and the log holding the other leader's entry.
    #[test]
    fn a_batch_whose_position_another_leader_took_is_published_aborted() {
        let tail = leading_tail(1);
        let pipe = CommitPipeline::new(
            HyperRaftLoglet {
                tail: Arc::clone(&tail),
            },
            1 << 20,
        );
        let batch = CommitBatchHeader::new();
        let (ticket, hlc) = pipe.append_stamped(&envelope(1), 1_000).unwrap();
        assert_eq!(ticket.pos(), LogPos(1));
        let theirs = envelope(2);
        let data = frame(KIND_ENTRY, 1, hlc + 1, &theirs).unwrap();
        let context = 2u64.to_le_bytes();
        tail.commit(&EntryRef {
            index: 1,
            term: 2,
            kind: EntryType::EntryNormal,
            context: &context,
            data: &data,
        })
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        assert!(matches!(
            pipe.settle(ticket, hlc, deadline, &batch),
            Err(LimboError::ReadOnly)
        ));
        assert_eq!(batch.visibility(), BatchVisibility::Aborted);
        let held = pipe.loglet().read_durable(LogPos(0)).unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].payload, theirs);
    }

    /// CC-3.2: do append a batch the group never answers and settle it at a passed deadline;
    /// expect `Busy` and its header left in flight, its fate unknown.
    #[test]
    fn a_batch_past_its_deadline_stays_in_flight() {
        let pipe = CommitPipeline::new(
            HyperRaftLoglet {
                tail: leading_tail(1),
            },
            1 << 20,
        );
        let batch = CommitBatchHeader::new();
        let (ticket, hlc) = pipe.append_stamped(&envelope(1), 1_000).unwrap();
        assert!(matches!(
            pipe.settle(ticket, hlc, Instant::now(), &batch),
            Err(LimboError::Busy)
        ));
        assert_eq!(batch.visibility(), BatchVisibility::InFlight);
    }

    /// CC-3.4 (w2-v34-claude #1): do settle a durable commit whose indexing misses its deadline
    /// (`Committed::indexed == false`) because an earlier commit fills the overlay; expect
    /// `get_as_of` at the first commit's HLC to succeed and at the unindexed second commit's HLC
    /// to refuse `LimboError::Busy`.
    #[test]
    fn get_as_of_refuses_busy_after_unindexed_committed_settle() {
        let tail = leading_tail(1);
        let env1 = envelope(1);
        let env2 = envelope(2);
        let charge = LogTailOverlay::charge_for(&env1).unwrap();
        let pipe = CommitPipeline::new(
            HyperRaftLoglet {
                tail: Arc::clone(&tail),
            },
            charge,
        );
        let (ticket1, hlc1) = pipe.append_stamped(&env1, 1_000).unwrap();
        let data1 = frame(KIND_ENTRY, 1, hlc1, &env1).unwrap();
        let context = 1u64.to_le_bytes();
        tail.commit(&EntryRef {
            index: 1,
            term: 1,
            kind: EntryType::EntryNormal,
            context: &context,
            data: &data1,
        })
        .unwrap();
        let batch1 = CommitBatchHeader::new();
        let c1 = pipe
            .settle(
                ticket1,
                hlc1,
                Instant::now() + Duration::from_secs(60),
                &batch1,
            )
            .unwrap();
        assert_eq!(
            c1,
            Committed {
                pos: LogPos(1),
                hlc: hlc1,
                indexed: true,
            }
        );

        let (ticket2, hlc2) = pipe.append_stamped(&env2, 2_000).unwrap();
        let data2 = frame(KIND_ENTRY, 2, hlc2, &env2).unwrap();
        tail.commit(&EntryRef {
            index: 2,
            term: 1,
            kind: EntryType::EntryNormal,
            context: &context,
            data: &data2,
        })
        .unwrap();
        let batch2 = CommitBatchHeader::new();
        let c2 = pipe.settle(ticket2, hlc2, Instant::now(), &batch2).unwrap();
        assert_eq!(
            c2,
            Committed {
                pos: LogPos(2),
                hlc: hlc2,
                indexed: false,
            }
        );
        assert_eq!(batch2.visibility(), BatchVisibility::Committed(hlc2));
        assert_eq!(
            pipe.get_as_of(1, b"k", hlc1).unwrap(),
            OverlayHit::Put(b"v".to_vec())
        );
        assert!(matches!(
            pipe.get_as_of(1, b"k", hlc2),
            Err(LimboError::Busy)
        ));
    }

    fn test_lazy_loglet() -> Arc<LazyOrderLoglet> {
        Arc::new(
            LazyOrderLoglet::new(crate::replication::lazy_log::LazyLogConfig {
                mode: crate::replication::lazy_log::LogOrderingMode::LazyOnRead,
                shard_count: 2,
                replicas_per_shard: 3,
                memory_budget_bytes: 16 << 20,
                target_seal_ns: 25_000_000,
                initial_seal_bytes_per_sec: Some(16 << 20),
            })
            .unwrap(),
        )
    }

    fn test_fastpath_loglet() -> Arc<FastPathLoglet> {
        let clock = Arc::new(
            crate::replication::bounded_clock::SimulatedBoundedClock::new(
                1_700_000_000_000_000_000,
                250_000,
                5_000_000,
            )
            .unwrap(),
        );
        Arc::new(
            FastPathLoglet::new(
                crate::replication::fast_path_log::FastPathConfig {
                    replica_count: 3,
                    local_replica: 1,
                    memory_budget_bytes: 16 << 20,
                    max_in_flight_proposals: 64,
                },
                clock,
            )
            .unwrap(),
        )
    }

    /// P4 (no-implicit-states): if `hot_swap` fails AFTER `seal_for_reconfig` succeeded (for
    /// example because the replacement slot was already occupied), the RAII guard must transition
    /// `ReconfigState.lifecycle` out of `Swapping` to `Sealed` and wake all waiters rather than
    /// leaving the log wedged in `Swapping` forever.
    #[test]
    fn p4_hot_swap_error_after_seal_never_leaves_swapping_stuck() {
        let seg0 = test_lazy_loglet();
        let swappable = SwappableVirtualLog::new(ReplicatedLoglet::from(seg0), 2).unwrap();
        let t1 = swappable.append(b"one", 10).unwrap();
        assert_eq!(t1.pos(), LogPos(1));

        // Pre-occupy slot 1 so `hot_swap` succeeds sealing seg0 and then fails at `slot.set`.
        let bogus = test_lazy_loglet();
        swappable.inner.segments[1]
            .set(OwnedSegment {
                base: 1,
                sealed: AtomicBool::new(false),
                sealed_end: AtomicU64::new(0),
                log: ReplicatedLoglet::from(bogus),
            })
            .unwrap_or_else(|_| panic!("slot 1 unexpectedly occupied"));

        let err = swappable.hot_swap(ReplicatedLoglet::from(test_lazy_loglet()));
        assert!(
            matches!(err, Err(LimboError::InternalError(_))),
            "expected slot-occupied error, got {err:?}"
        );

        let lifecycle = swappable.lock_reconfig().unwrap().lifecycle;
        assert_eq!(
            lifecycle,
            SwapLifecycle::Sealed { at: 1 },
            "lifecycle must never remain stuck in Swapping after post-seal failure"
        );
        // Subsequent append and hot_swap must return ReadOnly immediately rather than parking.
        assert!(matches!(
            swappable.append(b"two", 20),
            Err(LimboError::ReadOnly)
        ));
        assert!(matches!(
            swappable.hot_swap(ReplicatedLoglet::from(test_lazy_loglet())),
            Err(LimboError::ReadOnly)
        ));
    }

    /// P4 (CLAUDE.md §2): every reconfiguration wait in `append`, `hot_swap`, and
    /// `seal_for_reconfig` must respect its bounded deadline and return `Err(LimboError::Busy)`
    /// rather than parking forever if `Swapping` does not complete.
    #[test]
    fn p4_bounded_swapping_waits_return_busy_on_timeout() {
        let seg0 = test_fastpath_loglet();
        let swappable = SwappableVirtualLog::with_swap_wait_bound(
            ReplicatedLoglet::from(Arc::clone(&seg0)),
            3,
            Duration::from_millis(20),
        )
        .unwrap();
        let _ = swappable.append(b"seed", 10).unwrap();

        // Seal seg0 so `append` collides with `ReadOnly` and enters `wait_until_not_swapping`,
        // while holding `lifecycle == Swapping`.
        assert_eq!(seg0.seal_for_reconfig().unwrap(), LogPos(1));
        {
            let mut st = swappable.lock_reconfig().unwrap();
            st.lifecycle = SwapLifecycle::Swapping;
        }

        assert!(matches!(
            swappable.append(b"blocked", 20),
            Err(LimboError::Busy)
        ));
        assert!(matches!(
            swappable.hot_swap(ReplicatedLoglet::from(test_lazy_loglet())),
            Err(LimboError::Busy)
        ));
        assert!(matches!(
            swappable.seal_for_reconfig(),
            Err(LimboError::Busy)
        ));

        // Explicit past deadline returns Busy immediately without waiting.
        let expired = Instant::now();
        assert!(matches!(
            swappable.append_until(b"expired", 20, expired),
            Err(LimboError::Busy)
        ));
        assert!(matches!(
            swappable.hot_swap_until(ReplicatedLoglet::from(test_lazy_loglet()), expired),
            Err(LimboError::Busy)
        ));
        assert!(matches!(
            swappable.seal_for_reconfig_until(expired),
            Err(LimboError::Busy)
        ));
    }

    /// UNPROVEN #2 (HLC floor retry check): a writer that passes the initial floor check while
    /// `hlc_floor == 0`, collides with a concurrent seal (`ReadOnly`), parks inside
    /// `wait_until_not_swapping`, and retries on the empty successor segment MUST re-check
    /// `hlc_floor` inside the loop and reject an HLC below the sealed segment's `last_hlc`.
    #[test]
    fn p4_hlc_floor_rechecked_on_append_retry_across_hot_swap() {
        let seg0 = test_fastpath_loglet();
        let swappable =
            SwappableVirtualLog::new(ReplicatedLoglet::from(Arc::clone(&seg0)), 3).unwrap();
        let _ = swappable.append(b"hi", 100).unwrap();

        // Enter Swapping and seal seg0 BEFORE advancing `hlc_floor`. On FastPathLoglet,
        // `lifecycle != Open` is checked before `hlc_ts <= last_hlc`, so writer W with HLC 50
        // passes the pre-loop `hlc_floor == 0` check, gets `ReadOnly` from seg0, and parks in
        // `wait_until_not_swapping`.
        {
            let mut st = swappable.lock_reconfig().unwrap();
            st.lifecycle = SwapLifecycle::Swapping;
        }
        assert_eq!(seg0.seal_for_reconfig().unwrap(), LogPos(1));

        let w_log = swappable.clone();
        let writer = std::thread::spawn(move || w_log.append(b"stale", 50));

        // Wait deterministically until writer W has passed the first loop check, hit ReadOnly on
        // seg0, and parked on `changed` while `hlc_floor` is still 0.
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while swappable.lock_reconfig().unwrap().swapping_waiters == 0 {
            assert!(
                Instant::now() < wait_deadline,
                "writer did not park in wait_until_not_swapping"
            );
            std::thread::yield_now();
        }

        // Complete the swap to an empty successor with `hlc_floor = 100`.
        let seg1 = test_lazy_loglet();
        let cur_seg = swappable.segment(0).unwrap();
        cur_seg.sealed_end.store(1, Ordering::Release);
        cur_seg.sealed.store(true, Ordering::Release);
        swappable.inner.segments[1]
            .set(OwnedSegment {
                base: 1,
                sealed: AtomicBool::new(false),
                sealed_end: AtomicU64::new(0),
                log: ReplicatedLoglet::from(Arc::clone(&seg1)),
            })
            .unwrap_or_else(|_| panic!("slot 1 occupied"));
        swappable.inner.hlc_floor.fetch_max(100, Ordering::AcqRel);
        swappable.inner.active.store(1, Ordering::Release);
        {
            let mut st = swappable.lock_reconfig().unwrap();
            st.active = 1;
            st.lifecycle = SwapLifecycle::Open;
        }
        swappable.inner.changed.notify_all();

        let res = writer.join().unwrap();
        assert!(
            matches!(res, Err(LimboError::InvalidArgument(_))),
            "stale HLC 50 retrying onto empty successor with floor 100 must be rejected, got {res:?}"
        );
        assert_eq!(
            seg1.durable_pos(),
            LogPos(0),
            "successor segment must not accept a stale HLC entry"
        );
    }

    /// UNPROVEN #1 (`owner_of` refused-ticket boundary): a HyperRaft segment whose tickets `5..=7`
    /// were refused on leader loss and that sealed at `6` (`issued_end == 7`) must NOT remap
    /// refused ticket `7` to the successor segment after `hot_swap` even once the successor makes
    /// its own first record durable.
    #[test]
    fn p4_owner_of_refused_hyperraft_tickets_in_sealed_to_issued_never_remapped_to_successor() {
        let tail = leading_tail(1);
        let raft_loglet = HyperRaftLoglet {
            tail: Arc::clone(&tail),
        };
        let swappable = SwappableVirtualLog::new(ReplicatedLoglet::from(raft_loglet), 3).unwrap();

        // Append tickets 1..=7 on leader 1.
        let mut tickets = Vec::new();
        for pos in 1..=7u64 {
            let t = swappable.append(b"entry", pos * 10).unwrap();
            assert_eq!(t.pos(), LogPos(pos));
            tickets.push(t);
        }
        // Commit 1..=4 by proposer 1.
        for pos in 1..=4u64 {
            let data = frame(KIND_ENTRY, pos, pos * 10, b"entry").unwrap();
            let ctx = 1u64.to_le_bytes();
            tail.commit(&EntryRef {
                index: pos,
                term: 1,
                kind: EntryType::EntryNormal,
                context: &ctx,
                data: &data,
            })
            .unwrap();
        }
        // Another leader (proposer 2) commits entries 5 and 6, refusing leader 1's tickets 5..=7,
        // and then commits KIND_SEAL at position 6.
        for pos in 5..=6u64 {
            let data = frame(KIND_ENTRY, pos, pos * 10 + 1, b"other").unwrap();
            let ctx = 2u64.to_le_bytes();
            tail.commit(&EntryRef {
                index: pos,
                term: 2,
                kind: EntryType::EntryNormal,
                context: &ctx,
                data: &data,
            })
            .unwrap();
        }
        let seal = frame(KIND_SEAL, 0, 61, &[]).unwrap();
        let ctx2 = 2u64.to_le_bytes();
        tail.commit(&EntryRef {
            index: 7,
            term: 2,
            kind: EntryType::EntryNormal,
            context: &ctx2,
            data: &seal,
        })
        .unwrap();

        // Hot-swap onto a fresh LazyOrder successor segment.
        let seg1 = test_lazy_loglet();
        let swap = swappable
            .hot_swap(ReplicatedLoglet::from(Arc::clone(&seg1)))
            .unwrap();
        assert_eq!(swap.sealed_at, LogPos(6));
        assert_eq!(swap.next_base, LogPos(7));

        // Another writer makes seg1's first record durable (local 1).
        let _ = seg1.append(b"seg1-first", 200).unwrap();
        assert_eq!(seg1.durable_pos(), LogPos(1));

        // Ticket 7 (from seg0, past `sealed_end=6`) MUST NOT be remapped to seg1 local 1!
        let deadline = Instant::now() + Duration::from_secs(5);
        assert!(
            matches!(
                swappable.await_durable(tickets[6], deadline),
                Err(LimboError::ReadOnly)
            ),
            "refused ticket 7 must return ReadOnly, not commit against seg1"
        );
        assert!(
            swappable.refused(tickets[6]).unwrap(),
            "refused(seg0 ticket 7) must be true after hot_swap"
        );
        // Refused ticket 5 and 6 (within sealed_end) still report refused == true.
        assert!(swappable.refused(tickets[4]).unwrap());
        assert!(swappable.refused(tickets[5]).unwrap());
        // Committed ticket 4 remains valid and not refused.
        assert!(!swappable.refused(tickets[3]).unwrap());
        assert_eq!(
            swappable.await_durable(tickets[3], deadline).unwrap(),
            LogPos(4)
        );
    }

    /// Wave-2 P2 regression: after a HyperRaft hot-swap whose outgoing segment sealed at `6`
    /// with refused tickets through `7`, a real append through `SwappableVirtualLog` landing on
    /// the successor at global position `7` MUST succeed (`await_durable == Ok(LogPos(7))`,
    /// `refused == false`, served by `read_durable`, and `CommitPipeline::replicate` publishes
    /// `Committed`), while the stale `seg0` ticket at global position `7` stays refused
    /// (`await_durable == Err(ReadOnly)`, `refused == true`, and `CommitPipeline::settle`
    /// publishes `Aborted`).
    #[test]
    fn successor_append_in_sealed_issued_gap_is_not_refused() {
        let tail = leading_tail(1);
        let raft_loglet = HyperRaftLoglet {
            tail: Arc::clone(&tail),
        };
        let swappable = SwappableVirtualLog::new(ReplicatedLoglet::from(raft_loglet), 3).unwrap();

        let mut old_tickets = Vec::new();
        for pos in 1..=8u64 {
            let env = envelope(pos);
            let hlc = HlcTimestamp::MIN_RAW + pos * 10;
            let t = swappable.append(&env, hlc).unwrap();
            assert_eq!(t.pos(), LogPos(pos));
            assert_eq!(t.segment(), 0);
            assert_eq!(t.local_pos(), pos);
            old_tickets.push(t);
        }
        for pos in 1..=4u64 {
            let env = envelope(pos);
            let data = frame(KIND_ENTRY, pos, HlcTimestamp::MIN_RAW + pos * 10, &env).unwrap();
            let ctx = 1u64.to_le_bytes();
            tail.commit(&EntryRef {
                index: pos,
                term: 1,
                kind: EntryType::EntryNormal,
                context: &ctx,
                data: &data,
            })
            .unwrap();
        }
        for pos in 5..=6u64 {
            let env = envelope(pos + 100);
            let data = frame(KIND_ENTRY, pos, HlcTimestamp::MIN_RAW + pos * 10 + 1, &env).unwrap();
            let ctx = 2u64.to_le_bytes();
            tail.commit(&EntryRef {
                index: pos,
                term: 2,
                kind: EntryType::EntryNormal,
                context: &ctx,
                data: &data,
            })
            .unwrap();
        }
        let seal = frame(KIND_SEAL, 0, HlcTimestamp::MIN_RAW + 61, &[]).unwrap();
        let ctx2 = 2u64.to_le_bytes();
        tail.commit(&EntryRef {
            index: 7,
            term: 2,
            kind: EntryType::EntryNormal,
            context: &ctx2,
            data: &seal,
        })
        .unwrap();

        let seg1 = test_lazy_loglet();
        let swap = swappable
            .hot_swap(ReplicatedLoglet::from(Arc::clone(&seg1)))
            .unwrap();
        assert_eq!(swap.sealed_at, LogPos(6));
        assert_eq!(swap.next_base, LogPos(7));

        let legit_env = envelope(777);
        let t_seg1 = swappable
            .append(&legit_env, HlcTimestamp::MIN_RAW + 200)
            .unwrap();
        assert_eq!(t_seg1.pos(), LogPos(7));
        assert_eq!(t_seg1.segment(), 1);
        assert_eq!(t_seg1.local_pos(), 1);
        assert_eq!(seg1.durable_pos(), LogPos(1));
        assert_eq!(swappable.durable_pos(), LogPos(7));

        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            swappable.await_durable(t_seg1, deadline).unwrap(),
            LogPos(7),
            "durable successor append at global pos 7 must not be refused"
        );
        assert!(
            !swappable.refused(t_seg1).unwrap(),
            "durable successor append at global pos 7 must report refused == false"
        );
        let records = swappable.read_durable(LogPos(6)).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].pos, LogPos(7));
        assert_eq!(records[0].payload, legit_env);

        // Stale tickets from seg0 at global positions 7 and 8 remain refused.
        assert!(matches!(
            swappable.await_durable(old_tickets[6], deadline),
            Err(LimboError::ReadOnly)
        ));
        assert!(
            swappable.refused(old_tickets[6]).unwrap(),
            "stale seg0 ticket at global pos 7 must remain refused == true"
        );
        assert!(matches!(
            swappable.await_durable(old_tickets[7], deadline),
            Err(LimboError::ReadOnly)
        ));
        assert!(
            swappable.refused(old_tickets[7]).unwrap(),
            "stale seg0 ticket at global pos 8 must remain refused == true"
        );

        // End-to-end CommitPipeline settlement on the same SwappableVirtualLog:
        // - stale seg0 ticket 7 settles as ReadOnly + BatchVisibility::Aborted;
        // - durable seg1 ticket 7 settles as Committed + indexed;
        // - end-to-end `replicate` landing at global pos 8 (also in seg0's sealed..issued gap)
        //   commits and indexes without aborting, while stale seg0 ticket 8 aborts.
        let pipeline = CommitPipeline::new(swappable.clone(), 1 << 20);
        let stale_batch_7 = CommitBatchHeader::new();
        assert!(matches!(
            pipeline.settle(
                old_tickets[6],
                HlcTimestamp::MIN_RAW + 70,
                deadline,
                &stale_batch_7,
            ),
            Err(LimboError::ReadOnly)
        ));
        assert_eq!(stale_batch_7.visibility(), BatchVisibility::Aborted);

        let legit_batch_7 = CommitBatchHeader::new();
        let committed_7 = pipeline
            .settle(
                t_seg1,
                HlcTimestamp::MIN_RAW + 200,
                deadline,
                &legit_batch_7,
            )
            .unwrap();
        assert_eq!(committed_7.pos, LogPos(7));
        assert!(committed_7.indexed);
        assert_eq!(
            legit_batch_7.visibility(),
            BatchVisibility::Committed(HlcTimestamp::MIN_RAW + 200)
        );

        let legit_env_8 = envelope(888);
        let legit_batch_8 = CommitBatchHeader::new();
        let committed_8 = pipeline
            .replicate(&legit_env_8, 1_000, deadline, &legit_batch_8)
            .unwrap();
        assert_eq!(committed_8.pos, LogPos(8));
        assert!(committed_8.indexed);
        assert_eq!(
            legit_batch_8.visibility(),
            BatchVisibility::Committed(committed_8.hlc)
        );

        let stale_batch_8 = CommitBatchHeader::new();
        assert!(matches!(
            pipeline.settle(
                old_tickets[7],
                HlcTimestamp::MIN_RAW + 80,
                deadline,
                &stale_batch_8,
            ),
            Err(LimboError::ReadOnly)
        ));
        assert_eq!(stale_batch_8.visibility(), BatchVisibility::Aborted);

        // Malformed segment-bound tickets are rejected with typed InvalidArgument.
        assert!(matches!(
            swappable.await_durable(LogTicket::for_segment(99, 1, 1), deadline),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            swappable.await_durable(LogTicket::for_segment(1, 1, 99), deadline),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            swappable.refused(LogTicket::for_segment(1, 1, 99)),
            Err(LimboError::InvalidArgument(_))
        ));
    }

    /// Multi-hop hot-swap (`seg0 -> seg1 (HyperRaft, base > 0) -> seg2`): verifies segment-tagged
    /// `LogTicket` disambiguation holds with non-zero segment bases across multiple reconfigurations.
    #[test]
    fn multi_hop_swap_preserves_segment_bound_ticket_identity() {
        let seg0 = test_lazy_loglet();
        let swappable = SwappableVirtualLog::new(ReplicatedLoglet::from(seg0), 4).unwrap();
        let t0_1 = swappable.append(b"seg0-1", 10).unwrap();
        let t0_2 = swappable.append(b"seg0-2", 20).unwrap();
        assert_eq!(t0_1.segment(), 0);
        assert_eq!(t0_2.pos(), LogPos(2));

        let tail1 = leading_tail(1);
        let raft1 = HyperRaftLoglet {
            tail: Arc::clone(&tail1),
        };
        let swap1 = swappable.hot_swap(ReplicatedLoglet::from(raft1)).unwrap();
        assert_eq!(swap1.sealed_at, LogPos(2));
        assert_eq!(swap1.next_base, LogPos(3));

        // Append local 1..=4 on seg1 (global 3..=6).
        let mut seg1_tickets = Vec::new();
        for local in 1..=4u64 {
            let t = swappable.append(b"seg1", 100 + local * 10).unwrap();
            assert_eq!(t.segment(), 1);
            assert_eq!(t.local_pos(), local);
            assert_eq!(t.pos(), LogPos(2 + local));
            seg1_tickets.push(t);
        }
        // Commit local 1..=2 by proposer 1, overwrite local 3 + KIND_SEAL by proposer 2.
        for local in 1..=2u64 {
            let data = frame(KIND_ENTRY, local, 100 + local * 10, b"seg1").unwrap();
            let ctx = 1u64.to_le_bytes();
            tail1
                .commit(&EntryRef {
                    index: local,
                    term: 1,
                    kind: EntryType::EntryNormal,
                    context: &ctx,
                    data: &data,
                })
                .unwrap();
        }
        let other3 = frame(KIND_ENTRY, 3, 131, b"seg1-other").unwrap();
        let ctx2 = 2u64.to_le_bytes();
        tail1
            .commit(&EntryRef {
                index: 3,
                term: 2,
                kind: EntryType::EntryNormal,
                context: &ctx2,
                data: &other3,
            })
            .unwrap();
        let seal1 = frame(KIND_SEAL, 0, 132, &[]).unwrap();
        tail1
            .commit(&EntryRef {
                index: 4,
                term: 2,
                kind: EntryType::EntryNormal,
                context: &ctx2,
                data: &seal1,
            })
            .unwrap();

        let seg2 = test_lazy_loglet();
        let swap2 = swappable.hot_swap(ReplicatedLoglet::from(seg2)).unwrap();
        assert_eq!(swap2.sealed_at, LogPos(5));
        assert_eq!(swap2.next_base, LogPos(6));

        let t2_1 = swappable.append(b"seg2-legit", 300).unwrap();
        assert_eq!(t2_1.segment(), 2);
        assert_eq!(t2_1.local_pos(), 1);
        assert_eq!(t2_1.pos(), LogPos(6));

        let deadline = Instant::now() + Duration::from_secs(5);
        // Same global pos 6: seg1's refused local 4 is refused; seg2's durable local 1 succeeds.
        assert!(matches!(
            swappable.await_durable(seg1_tickets[3], deadline),
            Err(LimboError::ReadOnly)
        ));
        assert!(swappable.refused(seg1_tickets[3]).unwrap());
        assert_eq!(swappable.await_durable(t2_1, deadline).unwrap(), LogPos(6));
        assert!(!swappable.refused(t2_1).unwrap());

        // Earlier segments' committed & overwritten tickets retain exact per-segment status.
        assert_eq!(swappable.await_durable(t0_1, deadline).unwrap(), LogPos(1));
        assert!(!swappable.refused(t0_1).unwrap());
        assert_eq!(
            swappable.await_durable(seg1_tickets[1], deadline).unwrap(),
            LogPos(4)
        );
        assert!(!swappable.refused(seg1_tickets[1]).unwrap());
        assert!(matches!(
            swappable.await_durable(seg1_tickets[2], deadline),
            Err(LimboError::ReadOnly)
        ));
        assert!(swappable.refused(seg1_tickets[2]).unwrap());

        // An unbound ticket pointing to a refused position inside a sealed segment must return
        // `ReadOnly` immediately rather than spinning past its deadline.
        let short_deadline = Instant::now() + Duration::from_millis(500);
        assert!(matches!(
            swappable.await_durable(LogTicket::new(LogPos(5)), short_deadline),
            Err(LimboError::ReadOnly)
        ));
        // Malformed segment-bound tickets with local == 0 fail closed in both await_durable and
        // refused.
        let bad_local0 = LogTicket::for_segment(1, 0, 99);
        let bad_seg99 = LogTicket::for_segment(99, 0, 5);
        assert!(matches!(
            swappable.await_durable(bad_local0, short_deadline),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            swappable.refused(bad_local0),
            Err(LimboError::InvalidArgument(_))
        ));
        assert!(matches!(
            swappable.refused(bad_seg99),
            Err(LimboError::InvalidArgument(_))
        ));
    }
}
