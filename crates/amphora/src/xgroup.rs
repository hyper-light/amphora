//! Transactions across groups (CP-T1.10: AC-T1.10.2, AC-T1.10.5, T-T1.10.1; docs/design/xgroup.md).
//!
//! A transaction reads and writes keys in several groups and commits in all of them or none. Two
//! protocols run it, behind [`Protocol`], as G13 step 3 asks:
//!
//! - **Two-phase commit over groups** (Spanner, OSDI 2012, section 4.2.1): every participant group
//!   locks its keys and holds the writes (a prepare); then the anchor group records the decision;
//!   the client hears after both, two group commits one after the other.
//! - **Parallel Commits** (CockroachDB, SIGMOD 2020, section 3.2): the anchor group writes a
//!   *staging* record naming the participants in the same group commit as its own locks, beside
//!   the other groups' locks; the transaction is committed once every lock is in place, so the
//!   client hears after one group commit; the decision is made explicit afterwards.
//!
//! Each step is one atomic, durable commit in one group: [`apply`] is a group's whole part, pure
//! over a [`Tablet`] (the group's state), the same on [`Memory`] (the simulator's) and on a group's
//! own database ([`sql`]). [`Coordinator`] is the client's part, sans-IO: it says which steps to
//! send and takes their replies. Nothing here keeps time: a step whose outcome the shell can't
//! learn comes back [`Lost`], and the coordinator acts as if it may still land.
//!
//! What makes a crash safe: every decision lives in a group. A coordinator's incarnation is an
//! epoch the registry group hands out ([`Step::Begin`]); a new incarnation fences the old one in
//! every group ([`Step::Scan`]) and finishes what it left ([`Step::Recover`], [`Step::Prevent`]),
//! or, when its shell kept what the old one began ([`Left`]), fences and finishes it only in those
//! transactions' groups ([`Coordinator::start_knowing`]).
//! A group refuses a late step of a transaction it has finished (its done row) and of one below
//! the coordinator's floor (the oldest transaction it still runs), which bounds the done rows.

use std::collections::{BTreeMap, BTreeSet};

use amphora_api as api;

pub mod adjudicator_2pc;
pub mod coordinator;
pub mod detock_scc;
pub mod lan;
pub mod sql;

pub use coordinator::{
    Answer, Config, Coordinator, Counts, Event, Left, Lost, Protocol, Send, Txn, Why,
};
pub use sql::{Cluster, Member, Route};

/// A group's physical 64-bit identifier, unified with `reshard::GroupId(u64)` (`AC-T1.14.4`).
pub type GroupId = u64;

/// One page of [`Tablet::open`]: each transaction with its anchor (`None`: this group is the anchor),
/// and whether there are more.
pub type OpenPage = (Vec<(TxnId, Option<GroupId>)>, bool);

/// A place in one coordinator's order of transactions: its incarnation, then its count there.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct Mark {
    pub epoch: u64,
    pub seq: u64,
}

/// A transaction: its coordinator, the incarnation that began it, and its count there.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct TxnId {
    pub coordinator: u64,
    pub epoch: u64,
    pub seq: u64,
}

impl TxnId {
    /// Its place in its coordinator's order.
    #[must_use]
    pub fn mark(self) -> Mark {
        Mark {
            epoch: self.epoch,
            seq: self.seq,
        }
    }
}

/// What became of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Outcome {
    Committed,
    Aborted,
}

/// A transaction's record in its anchor group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    /// Parallel Commits' staging status: committed once every participant named holds its locks.
    Staging(Vec<GroupId>),
    Decided(Outcome),
}

/// What a lock holds: a read (shared with other reads) or a write waiting for the decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Intent {
    Read,
    Put(Vec<u8>),
    Delete,
}

/// A lock on a key, held by a transaction until its group resolves it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lock {
    pub txn: TxnId,
    /// The group whose record decides the transaction.
    pub anchor: GroupId,
    pub intent: Intent,
}

/// What a group knows of a coordinator: the newest incarnation it has heard from (older ones are
/// fenced) and the floor below which every transaction of it is finished everywhere.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Guard {
    pub fence: u64,
    pub floor: Option<Mark>,
}

/// One step of a transaction, applied atomically in one group.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Step {
    /// In the registry group: the coordinator's next incarnation.
    Begin,
    /// A new incarnation's look at a group: this coordinator's transactions of incarnations below
    /// `below` that hold locks or a staging record here, after `after`, a page at a time. The
    /// envelope's epoch fences the older incarnations here first.
    Scan { below: u64, after: Option<TxnId> },
    /// Lock `reads` and `writes`, holding the writes; with `stage`, also write the staging record
    /// naming the participants (Parallel Commits' anchor).
    Lock {
        txn: TxnId,
        anchor: GroupId,
        reads: Vec<Vec<u8>>,
        writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        stage: Option<Vec<GroupId>>,
    },
    /// At the anchor: decide `outcome` unless it is decided already; answers what stands.
    Decide { txn: TxnId, outcome: Outcome },
    /// At the anchor, in recovery: what the record says; a transaction with none is aborted.
    Recover { txn: TxnId },
    /// At a participant, in recovery: does it hold the transaction's locks? If not, it never will.
    Prevent { txn: TxnId },
    /// At a participant: apply the held writes (committed) or drop them (aborted), and unlock.
    Resolve { txn: TxnId, outcome: Outcome },
    /// [`Step::Lock`] with conditions (lane split-merge-20, T-T1.9.R27): each a key and the
    /// commit stamp its newest version must be at or before (none: it must have none), checked
    /// as the locks are taken, each condition's key read-locked so it stays as checked until the
    /// transaction resolves. A condition that fails locks nothing: [`Reply::Unmet`].
    LockIf {
        txn: TxnId,
        anchor: GroupId,
        reads: Vec<Vec<u8>>,
        writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        stage: Option<Vec<GroupId>>,
        conds: Vec<(Vec<u8>, Option<u64>)>,
    },
    /// [`Step::Resolve`] at the transaction's one commit stamp (lane split-merge-21,
    /// T-T1.9.R28): a committed transaction's rows are written at `at` in every group it touched,
    /// the cross-group clock's microseconds, which each group's clock takes in first, so its later
    /// commits are stamped after them. The coordinator chooses `at` at or past every group's lock
    /// stamp; an aborted transaction writes nothing and ignores it.
    ResolveAt {
        txn: TxnId,
        outcome: Outcome,
        at: u64,
    },
    /// [`Step::Decide`] with the transaction's commit stamp (lane split-merge-22, T-T1.9.R30): a
    /// committed decision keeps `at` with the record ([`Tablet::set_commit_stamp`]), before any
    /// group resolves it under two-phase commit, so a recovery resolves every group at the one
    /// stamp. Answers [`Reply::DecidedAt`] with what stands.
    DecideAt {
        txn: TxnId,
        outcome: Outcome,
        at: u64,
    },
    /// [`Step::Recover`] answering the commit stamp its decision kept: [`Reply::DecidedAt`], or
    /// [`Reply::Staging`] (lane split-merge-22, T-T1.9.R30).
    RecoverAt { txn: TxnId },
    /// [`Step::Prevent`] answering the stamps this group keeps for the transaction:
    /// [`Reply::PresentAt`] (lane split-merge-22, T-T1.9.R30).
    PreventAt { txn: TxnId },
}

impl Step {
    /// The transaction it is about, if one.
    #[must_use]
    pub fn txn(&self) -> Option<TxnId> {
        match self {
            Step::Begin | Step::Scan { .. } => None,
            Step::Lock { txn, .. }
            | Step::LockIf { txn, .. }
            | Step::Decide { txn, .. }
            | Step::Recover { txn }
            | Step::Prevent { txn }
            | Step::Resolve { txn, .. }
            | Step::ResolveAt { txn, .. }
            | Step::DecideAt { txn, .. }
            | Step::RecoverAt { txn }
            | Step::PreventAt { txn } => Some(*txn),
        }
    }
}

/// A step as a coordinator's incarnation sends it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Envelope {
    pub coordinator: u64,
    /// The sending incarnation (0 before [`Step::Begin`] answers).
    pub epoch: u64,
    /// The sender's floor, once its recovery is done: every transaction of it below is finished.
    pub floor: Option<Mark>,
    pub step: Step,
}

/// A group's answer to a step.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Reply {
    Epoch(u64),
    Open {
        txns: Vec<(TxnId, GroupId)>,
        more: bool,
    },
    /// The locks are held; the reads' committed values.
    Locked {
        reads: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    },
    /// Another transaction holds a lock on `key`: nothing was locked.
    Conflict {
        key: Vec<u8>,
    },
    /// The transaction is finished here, or below the coordinator's floor: nothing was done.
    Late,
    /// A newer incarnation of the coordinator has been here: nothing was done.
    Fenced,
    Decided(Outcome),
    Staging(Vec<GroupId>),
    Present(bool),
    Resolved,
    /// A condition on `key` fails: its newest version is stamped `at` (none: it has none).
    /// Nothing was locked.
    Unmet {
        key: Vec<u8>,
        at: Option<u64>,
    },
    /// [`Reply::Decided`] with the commit stamp the decision kept (lane split-merge-22,
    /// T-T1.9.R30): none when it aborted, or was decided with no stamp.
    DecidedAt {
        outcome: Outcome,
        at: Option<u64>,
    },
    /// [`Reply::Present`] with the stamps this group keeps for the transaction (lane
    /// split-merge-22, T-T1.9.R30): `committed`, the commit stamp it resolved it at; `locked`,
    /// its lock stamp while it holds its locks.
    PresentAt {
        present: bool,
        committed: Option<u64>,
        locked: Option<u64>,
    },
}

impl Reply {
    /// Gives back each list's spare capacity, so the reply holds the bytes its call declared
    /// (`AnswerMax`): a list grown one push at a time holds more than its entries, by however
    /// `Vec` grows.
    pub(crate) fn trim(&mut self) {
        match self {
            Reply::Open { txns, .. } => txns.shrink_to_fit(),
            Reply::Locked { reads } => trim_reads(reads),
            Reply::Conflict { key } | Reply::Unmet { key, .. } => key.shrink_to_fit(),
            Reply::Staging(groups) => groups.shrink_to_fit(),
            Reply::Epoch(_)
            | Reply::Late
            | Reply::Fenced
            | Reply::Decided(_)
            | Reply::Present(_)
            | Reply::Resolved
            | Reply::DecidedAt { .. }
            | Reply::PresentAt { .. } => {}
        }
    }
}

/// A list of reads, each a key and its value, trimmed to what it holds ([`Reply::trim`]).
pub(crate) fn trim_reads(reads: &mut Vec<(Vec<u8>, Option<Vec<u8>>)>) {
    reads.shrink_to_fit();
    for (key, value) in reads.iter_mut() {
        key.shrink_to_fit();
        if let Some(value) = value {
            value.shrink_to_fit();
        }
    }
}

impl crate::database::AnswerBytes for Reply {
    fn answer_bytes(&self) -> usize {
        let heap = match self {
            Reply::Open { txns, .. } => txns
                .capacity()
                .saturating_mul(std::mem::size_of::<(TxnId, GroupId)>()),
            Reply::Locked { reads } => crate::database::heap_bytes(reads),
            Reply::Conflict { key } | Reply::Unmet { key, .. } => key.capacity(),
            Reply::Staging(groups) => groups
                .capacity()
                .saturating_mul(std::mem::size_of::<GroupId>()),
            Reply::Epoch(_)
            | Reply::Late
            | Reply::Fenced
            | Reply::Decided(_)
            | Reply::Present(_)
            | Reply::Resolved
            | Reply::DecidedAt { .. }
            | Reply::PresentAt { .. } => 0,
        };
        std::mem::size_of::<Self>().saturating_add(heap)
    }
}

/// Whether a condition holds (lane split-merge-20, T-T1.9.R27): a key whose newest version is
/// stamped `at` (none: it has none), against the stamp the condition names (none: the key must
/// have none). A stamp names the key as a read saw it, a row's own stamp or any later one: the
/// condition holds while nothing was written to the key after it.
#[must_use]
pub fn holds(named: Option<u64>, at: Option<u64>) -> bool {
    match (named, at) {
        (None, at) => at.is_none(),
        (Some(named), Some(at)) => at <= named,
        (Some(_), None) => false,
    }
}

/// A group's state as the protocol sees it. Every method acts inside the step's one atomic commit.
pub trait Tablet {
    /// A key's committed value.
    fn value(&mut self, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>>;
    fn set_value(&mut self, key: &[u8], value: Option<&[u8]>) -> anyhow::Result<()>;
    /// [`Tablet::set_value`] of a transaction whose commit stamp is `at` (lane split-merge-21,
    /// T-T1.9.R28): the version is stamped `at`, the same in every group, and the group's clock
    /// takes it in; none stamps it by the group's own clock, as [`Tablet::set_value`] does.
    fn set_value_at(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        at: Option<u64>,
    ) -> anyhow::Result<()>;
    /// The commit stamp of a key's newest version: none while it has no value.
    fn stamp(&mut self, key: &[u8]) -> anyhow::Result<Option<u64>>;
    /// The locks on a key: at most one per transaction a coordinator runs at once.
    fn locks(&mut self, key: &[u8]) -> anyhow::Result<Vec<Lock>>;
    /// A transaction's locks here, with their keys: at most its own keys.
    fn locks_of(&mut self, txn: TxnId) -> anyhow::Result<Vec<(Vec<u8>, Lock)>>;
    fn put_lock(&mut self, key: &[u8], lock: &Lock) -> anyhow::Result<()>;
    fn drop_locks_of(&mut self, txn: TxnId) -> anyhow::Result<()>;
    fn record(&mut self, txn: TxnId) -> anyhow::Result<Option<Record>>;
    fn set_record(&mut self, txn: TxnId, record: &Record) -> anyhow::Result<()>;
    /// How a transaction finished here, until the coordinator's floor passes it.
    fn done(&mut self, txn: TxnId) -> anyhow::Result<Option<Outcome>>;
    fn set_done(&mut self, txn: TxnId, outcome: Outcome) -> anyhow::Result<()>;
    /// The transaction's lock stamp here (lane split-merge-21's `__amphora_xg_lock_at`): this
    /// group's clock at publication of the lock step, while it holds the locks; none in a
    /// group that stamps nothing.
    fn lock_stamp(&mut self, txn: TxnId) -> anyhow::Result<Option<u64>>;
    /// The transaction's commit stamp as kept here (lane split-merge-22, T-T1.9.R30): by its
    /// anchor as it decided it committed ([`Step::DecideAt`]), by a group as it resolved it
    /// committed ([`Step::ResolveAt`]); forgotten with its done row and record, below the floor.
    fn commit_stamp(&mut self, txn: TxnId) -> anyhow::Result<Option<u64>>;
    /// Keeps the transaction's commit stamp; one already kept stands.
    fn set_commit_stamp(&mut self, txn: TxnId, at: u64) -> anyhow::Result<()>;
    fn guard(&mut self, coordinator: u64) -> anyhow::Result<Guard>;
    fn set_guard(&mut self, coordinator: u64, guard: Guard) -> anyhow::Result<()>;
    /// Forgets the coordinator's done rows and decided records below `floor`.
    fn forget_below(&mut self, coordinator: u64, floor: Mark) -> anyhow::Result<()>;
    /// The registry's count of the coordinator's incarnations, one up.
    fn next_epoch(&mut self, coordinator: u64) -> anyhow::Result<u64>;
    /// The coordinator's transactions of incarnations below `below`, after `after`, in order, that
    /// hold locks here (with their anchor) or a staging record here (`None`: this group is the
    /// anchor): at most `limit`, and whether there are more.
    fn open(
        &mut self,
        coordinator: u64,
        below: u64,
        after: Option<TxnId>,
        limit: usize,
    ) -> anyhow::Result<OpenPage>;
}

/// Group `here`'s part of a step: what it does to `tablet` and answers. An error leaves the step
/// undone (its commit rolls back) and is a fault to report, never a vote.
pub fn apply<T: Tablet + ?Sized>(
    here: GroupId,
    tablet: &mut T,
    envelope: &Envelope,
) -> anyhow::Result<Reply> {
    if envelope.step != Step::Begin
        && let Some(refused) = admit(tablet, envelope)?
    {
        return Ok(refused);
    }
    let coordinator = envelope.coordinator;
    match &envelope.step {
        Step::Begin => Ok(Reply::Epoch(tablet.next_epoch(coordinator)?)),
        Step::Scan { below, after } => {
            // The API's own page bound: one reply holds no more transactions than a scan's rows.
            let (txns, more) = tablet.open(coordinator, *below, *after, api::SCAN_MAX)?;
            let txns = txns
                .into_iter()
                .map(|(txn, anchor)| (txn, anchor.unwrap_or(here)))
                .collect();
            Ok(Reply::Open { txns, more })
        }
        Step::Lock {
            txn,
            anchor,
            reads,
            writes,
            stage,
        } => lock(tablet, *txn, *anchor, reads, writes, stage.as_deref(), &[]),
        Step::Decide { txn, outcome } => match tablet.record(*txn)? {
            Some(Record::Decided(stands)) => Ok(Reply::Decided(stands)),
            Some(Record::Staging(_)) | None => {
                tablet.set_record(*txn, &Record::Decided(*outcome))?;
                Ok(Reply::Decided(*outcome))
            }
        },
        Step::Recover { txn } => match tablet.record(*txn)? {
            Some(Record::Decided(stands)) => Ok(Reply::Decided(stands)),
            Some(Record::Staging(participants)) => Ok(Reply::Staging(participants)),
            None => {
                // No record: no staging can land now, and two-phase commit never decided it.
                tablet.set_record(*txn, &Record::Decided(Outcome::Aborted))?;
                Ok(Reply::Decided(Outcome::Aborted))
            }
        },
        Step::Prevent { txn } => Ok(Reply::Present(prevent(tablet, *txn)?)),
        Step::Resolve { txn, outcome } => resolve(tablet, *txn, *outcome, None),
        Step::ResolveAt { txn, outcome, at } => resolve(tablet, *txn, *outcome, Some(*at)),
        Step::DecideAt { txn, outcome, at } => {
            let stands = match tablet.record(*txn)? {
                Some(Record::Decided(stands)) => stands,
                Some(Record::Staging(_)) | None => {
                    tablet.set_record(*txn, &Record::Decided(*outcome))?;
                    if *outcome == Outcome::Committed {
                        tablet.set_commit_stamp(*txn, *at)?;
                    }
                    *outcome
                }
            };
            decided_at(tablet, *txn, stands)
        }
        Step::RecoverAt { txn } => match tablet.record(*txn)? {
            Some(Record::Decided(stands)) => decided_at(tablet, *txn, stands),
            Some(Record::Staging(participants)) => Ok(Reply::Staging(participants)),
            None => {
                // No record: no staging can land now, and two-phase commit never decided it.
                tablet.set_record(*txn, &Record::Decided(Outcome::Aborted))?;
                decided_at(tablet, *txn, Outcome::Aborted)
            }
        },
        Step::PreventAt { txn } => {
            let present = prevent(tablet, *txn)?;
            let committed = match tablet.done(*txn)? {
                Some(Outcome::Committed) => tablet.commit_stamp(*txn)?,
                _ => None,
            };
            Ok(Reply::PresentAt {
                present,
                committed,
                locked: tablet.lock_stamp(*txn)?,
            })
        }
        Step::LockIf {
            txn,
            anchor,
            reads,
            writes,
            stage,
            conds,
        } => lock(
            tablet,
            *txn,
            *anchor,
            reads,
            writes,
            stage.as_deref(),
            conds,
        ),
    }
}

/// A step's admission in a group: refused if its incarnation is fenced or its transaction is
/// below the coordinator's floor; else the group's guard raised to what the envelope says.
fn admit<T: Tablet + ?Sized>(tablet: &mut T, envelope: &Envelope) -> anyhow::Result<Option<Reply>> {
    let coordinator = envelope.coordinator;
    let guard = tablet.guard(coordinator)?;
    if envelope.epoch < guard.fence {
        return Ok(Some(Reply::Fenced));
    }
    if let Some(txn) = envelope.step.txn() {
        if txn.coordinator != coordinator {
            anyhow::bail!("a step about transaction {txn:?} came from coordinator {coordinator}");
        }
        if guard.floor.is_some_and(|floor| txn.mark() < floor) {
            return Ok(Some(Reply::Late));
        }
        if envelope.floor.is_some_and(|floor| floor > txn.mark()) {
            anyhow::bail!(
                "a step's floor {:?} passes its own transaction {txn:?}",
                envelope.floor
            );
        }
    }
    let raised = Guard {
        fence: guard.fence.max(envelope.epoch),
        floor: guard.floor.max(envelope.floor),
    };
    if raised != guard {
        tablet.set_guard(coordinator, raised)?;
        if let Some(floor) = raised.floor
            && raised.floor != guard.floor
        {
            tablet.forget_below(coordinator, floor)?;
        }
    }
    Ok(None)
}

fn lock<T: Tablet + ?Sized>(
    tablet: &mut T,
    txn: TxnId,
    anchor: GroupId,
    reads: &[Vec<u8>],
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    stage: Option<&[GroupId]>,
    conds: &[(Vec<u8>, Option<u64>)],
) -> anyhow::Result<Reply> {
    if tablet.done(txn)?.is_some() || (stage.is_some() && tablet.record(txn)?.is_some()) {
        return Ok(Reply::Late);
    }
    let written: BTreeSet<&[u8]> = writes.iter().map(|(key, _)| key.as_slice()).collect();
    // A condition's key is read-locked as a read's is, so it stays as checked until resolved.
    let only_read: BTreeSet<&[u8]> = reads
        .iter()
        .map(Vec::as_slice)
        .chain(conds.iter().map(|(key, _)| key.as_slice()))
        .filter(|key| !written.contains(key))
        .collect();
    let wanted = written
        .iter()
        .map(|key| (*key, true))
        .chain(only_read.iter().map(|key| (*key, false)));
    for (key, writing) in wanted {
        let conflict = tablet
            .locks(key)?
            .iter()
            .any(|held| held.txn != txn && (writing || held.intent != Intent::Read));
        if conflict {
            return Ok(Reply::Conflict { key: key.to_vec() });
        }
    }
    for (key, named) in conds {
        let at = tablet.stamp(key)?;
        if !holds(*named, at) {
            return Ok(Reply::Unmet {
                key: key.clone(),
                at,
            });
        }
    }
    let mut values = Vec::with_capacity(reads.len());
    for key in reads {
        values.push((key.clone(), tablet.value(key)?));
    }
    for (key, value) in writes {
        let intent = value.clone().map_or(Intent::Delete, Intent::Put);
        tablet.put_lock(
            key,
            &Lock {
                txn,
                anchor,
                intent,
            },
        )?;
    }
    for key in only_read {
        tablet.put_lock(
            key,
            &Lock {
                txn,
                anchor,
                intent: Intent::Read,
            },
        )?;
    }
    if let Some(participants) = stage {
        tablet.set_record(txn, &Record::Staging(participants.to_vec()))?;
    }
    Ok(Reply::Locked { reads: values })
}

/// [`Step::Prevent`]'s part: whether the transaction holds its locks here, or resolved committed
/// here; one that does neither never will, so it is marked aborted here.
fn prevent<T: Tablet + ?Sized>(tablet: &mut T, txn: TxnId) -> anyhow::Result<bool> {
    match tablet.done(txn)? {
        Some(outcome) => Ok(outcome == Outcome::Committed),
        None if !tablet.locks_of(txn)?.is_empty() => Ok(true),
        None => {
            tablet.set_done(txn, Outcome::Aborted)?;
            Ok(false)
        }
    }
}

/// The decision that stands, with the commit stamp it kept if it committed.
fn decided_at<T: Tablet + ?Sized>(
    tablet: &mut T,
    txn: TxnId,
    outcome: Outcome,
) -> anyhow::Result<Reply> {
    let at = match outcome {
        Outcome::Committed => tablet.commit_stamp(txn)?,
        Outcome::Aborted => None,
    };
    Ok(Reply::DecidedAt { outcome, at })
}

fn resolve<T: Tablet + ?Sized>(
    tablet: &mut T,
    txn: TxnId,
    outcome: Outcome,
    at: Option<u64>,
) -> anyhow::Result<Reply> {
    if let Some(done) = tablet.done(txn)? {
        if done != outcome {
            anyhow::bail!("transaction {txn:?} finished {done:?} here, not {outcome:?}");
        }
        return Ok(Reply::Resolved);
    }
    if outcome == Outcome::Committed {
        // Kept before the locks go: a recovery that finds some groups resolved and others not
        // resolves the rest at this stamp ([`Step::PreventAt`]).
        if let Some(at) = at {
            tablet.set_commit_stamp(txn, at)?;
        }
        for (key, lock) in tablet.locks_of(txn)? {
            match lock.intent {
                Intent::Read => {}
                Intent::Put(value) => tablet.set_value_at(&key, Some(&value), at)?,
                Intent::Delete => tablet.set_value_at(&key, None, at)?,
            }
        }
    }
    tablet.drop_locks_of(txn)?;
    tablet.set_done(txn, outcome)?;
    Ok(Reply::Resolved)
}

/// The simulator's group: a [`Tablet`] in memory (CLAUDE.md §9's simulator implementation; the
/// conformance tests run the same steps on it and on a group's database).
#[derive(Debug, Clone, Default)]
pub struct Memory {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    locks: BTreeMap<(Vec<u8>, TxnId), Lock>,
    records: BTreeMap<TxnId, Record>,
    done: BTreeMap<TxnId, Outcome>,
    guards: BTreeMap<u64, Guard>,
    epochs: BTreeMap<u64, u64>,
    /// Each key's newest version's stamp, from `clock`, one up a value written.
    stamps: BTreeMap<Vec<u8>, u64>,
    clock: u64,
    /// Each transaction's lock stamp while it holds locks here, from `clock`, one up.
    lock_at: BTreeMap<TxnId, u64>,
    /// Each transaction's commit stamp as kept here ([`Tablet::commit_stamp`]).
    commit_at: BTreeMap<TxnId, u64>,
}

impl Memory {
    /// Apply a step in the simulator and publish it at the supplied group clock. The lock and
    /// its vote survive together even when the coordinator never receives the reply (T-T1.9.R30).
    pub fn apply_committed(
        &mut self,
        here: GroupId,
        envelope: &Envelope,
        published: Option<u64>,
    ) -> anyhow::Result<(Reply, Option<u64>)> {
        let reply = apply(here, self, envelope)?;
        if matches!(reply, Reply::Locked { .. })
            && let (Some(txn), Some(at)) = (envelope.step.txn(), published)
            && let Some(stamp) = self.lock_at.get_mut(&txn)
        {
            self.clock = self.clock.max(at);
            *stamp = self.clock;
            return Ok((reply, Some(*stamp)));
        }
        Ok((reply, None))
    }

    /// The committed values.
    #[must_use]
    pub fn data(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.data
    }

    /// Every lock held, by key and transaction.
    #[must_use]
    pub fn held(&self) -> &BTreeMap<(Vec<u8>, TxnId), Lock> {
        &self.locks
    }

    /// Every record kept.
    #[must_use]
    pub fn records(&self) -> &BTreeMap<TxnId, Record> {
        &self.records
    }

    /// How many done rows are kept.
    #[must_use]
    pub fn done_rows(&self) -> usize {
        self.done.len()
    }
}

fn below(txn: &TxnId, coordinator: u64, floor: Mark) -> bool {
    txn.coordinator == coordinator && txn.mark() < floor
}

impl Tablet for Memory {
    fn value(&mut self, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>> {
        Ok(self.data.get(key).cloned())
    }

    fn set_value(&mut self, key: &[u8], value: Option<&[u8]>) -> anyhow::Result<()> {
        match value {
            Some(value) => {
                self.clock = self
                    .clock
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("the simulator's stamps ran out"))?;
                self.stamps.insert(key.to_vec(), self.clock);
                self.data.insert(key.to_vec(), value.to_vec())
            }
            None => {
                self.stamps.remove(key);
                self.data.remove(key)
            }
        };
        Ok(())
    }

    fn set_value_at(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        at: Option<u64>,
    ) -> anyhow::Result<()> {
        let Some(at) = at else {
            return self.set_value(key, value);
        };
        match value {
            Some(value) => {
                // The clock takes the stamp in: the next value written here is stamped after it.
                self.clock = self.clock.max(at);
                self.stamps.insert(key.to_vec(), at);
                self.data.insert(key.to_vec(), value.to_vec())
            }
            None => {
                self.stamps.remove(key);
                self.data.remove(key)
            }
        };
        Ok(())
    }

    fn stamp(&mut self, key: &[u8]) -> anyhow::Result<Option<u64>> {
        Ok(self.stamps.get(key).copied())
    }

    fn locks(&mut self, key: &[u8]) -> anyhow::Result<Vec<Lock>> {
        Ok(self
            .locks
            .iter()
            .filter(|((held, _), _)| held.as_slice() == key)
            .map(|(_, lock)| lock.clone())
            .collect())
    }

    fn locks_of(&mut self, txn: TxnId) -> anyhow::Result<Vec<(Vec<u8>, Lock)>> {
        Ok(self
            .locks
            .iter()
            .filter(|((_, of), _)| *of == txn)
            .map(|((key, _), lock)| (key.clone(), lock.clone()))
            .collect())
    }

    fn put_lock(&mut self, key: &[u8], lock: &Lock) -> anyhow::Result<()> {
        if self
            .locks
            .insert((key.to_vec(), lock.txn), lock.clone())
            .is_some()
        {
            anyhow::bail!("transaction {:?} locked a key twice", lock.txn);
        }
        if !self.lock_at.contains_key(&lock.txn) {
            self.clock = self
                .clock
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("the simulator's stamps ran out"))?;
            self.lock_at.insert(lock.txn, self.clock);
        }
        Ok(())
    }

    fn drop_locks_of(&mut self, txn: TxnId) -> anyhow::Result<()> {
        self.locks.retain(|(_, of), _| *of != txn);
        self.lock_at.remove(&txn);
        Ok(())
    }

    fn lock_stamp(&mut self, txn: TxnId) -> anyhow::Result<Option<u64>> {
        Ok(self.lock_at.get(&txn).copied())
    }

    fn commit_stamp(&mut self, txn: TxnId) -> anyhow::Result<Option<u64>> {
        Ok(self.commit_at.get(&txn).copied())
    }

    fn set_commit_stamp(&mut self, txn: TxnId, at: u64) -> anyhow::Result<()> {
        self.commit_at.entry(txn).or_insert(at);
        Ok(())
    }

    fn record(&mut self, txn: TxnId) -> anyhow::Result<Option<Record>> {
        Ok(self.records.get(&txn).cloned())
    }

    fn set_record(&mut self, txn: TxnId, record: &Record) -> anyhow::Result<()> {
        self.records.insert(txn, record.clone());
        Ok(())
    }

    fn done(&mut self, txn: TxnId) -> anyhow::Result<Option<Outcome>> {
        Ok(self.done.get(&txn).copied())
    }

    fn set_done(&mut self, txn: TxnId, outcome: Outcome) -> anyhow::Result<()> {
        self.done.insert(txn, outcome);
        Ok(())
    }

    fn guard(&mut self, coordinator: u64) -> anyhow::Result<Guard> {
        Ok(self.guards.get(&coordinator).copied().unwrap_or_default())
    }

    fn set_guard(&mut self, coordinator: u64, guard: Guard) -> anyhow::Result<()> {
        self.guards.insert(coordinator, guard);
        Ok(())
    }

    fn forget_below(&mut self, coordinator: u64, floor: Mark) -> anyhow::Result<()> {
        self.done.retain(|txn, _| !below(txn, coordinator, floor));
        self.commit_at
            .retain(|txn, _| !below(txn, coordinator, floor));
        self.records.retain(|txn, record| {
            !(below(txn, coordinator, floor) && matches!(record, Record::Decided(_)))
        });
        Ok(())
    }

    fn next_epoch(&mut self, coordinator: u64) -> anyhow::Result<u64> {
        let epoch = self.epochs.entry(coordinator).or_default();
        *epoch = epoch
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("coordinator {coordinator} ran out of incarnations"))?;
        Ok(*epoch)
    }

    fn open(
        &mut self,
        coordinator: u64,
        below: u64,
        after: Option<TxnId>,
        limit: usize,
    ) -> anyhow::Result<OpenPage> {
        let wanted = |txn: &TxnId| {
            txn.coordinator == coordinator && txn.epoch < below && after.is_none_or(|a| *txn > a)
        };
        let mut found: BTreeMap<TxnId, Option<GroupId>> = BTreeMap::new();
        for lock in self.locks.values().filter(|lock| wanted(&lock.txn)) {
            found.insert(lock.txn, Some(lock.anchor));
        }
        for (txn, record) in &self.records {
            if wanted(txn) && matches!(record, Record::Staging(_)) {
                found.entry(*txn).or_insert(None);
            }
        }
        let more = found.len() > limit;
        Ok((found.into_iter().take(limit).collect(), more))
    }
}

#[cfg(test)]
mod tests;
