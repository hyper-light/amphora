//! Interactive transactions across groups with no lock table: each group's Adjudicator keeps
//! short-lived write intents in memory, and a transaction's one decision lives in its anchor
//! group (the concurrency design's Phase 4 Item 4.4; CP-T1.10: T-T1.10.1, AC-T1.10.5).
//!
//! - **Parallel Commits** (CockroachDB, SIGMOD 2020, §3.2): at commit the anchor's record turns
//!   [`AnchorRecord::Staging`], naming every participant and each write still in flight by its
//!   key and least sequence, in the same round as those writes; the transaction is committed once
//!   every participant holds its intent and every in-flight write has landed, one round, and the
//!   explicit [`AnchorRecord::Committed`] follows off the client's path.
//! - **Wound-Wait** (Rosenkrantz, Stearns & Lewis, "System Level Concurrency Control for
//!   Distributed Database Systems", ACM TODS 1978): an older transaction wounds a younger one
//!   holding a key it needs, a younger one waits for an older. A restarted transaction keeps its
//!   first [`Priority`], so it ages into the oldest and is never starved.
//! - **Recovery by anchor**: every intent carries its [`IntentHeader`]. Whoever meets an intent
//!   whose coordinator is gone asks only that intent's anchor group, and a restarted coordinator
//!   asks only its own in-flight transactions' anchors: recovery costs what is in flight, never
//!   the cluster's group count.
//! - **Reclaiming records**: a missing record reads as aborted (presumed abort, Mohan, Lindsay &
//!   Obermarck, "Transaction Management in the R* Distributed Database Management System", ACM
//!   TODS 1986), so a group lets a decided record go once its transaction is out of flight and,
//!   committed, every intent of it is settled, its in-flight writes included (CockroachDB drops a
//!   transaction record once its intents are resolved). A full table makes room from the oldest
//!   such records, and from the oldest prevention marks, whose anchors decided before they could
//!   be needed again.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::replication::bounded_clock::{
    BoundedClock, ShmBoundedClock, SimulatedBoundedClock, TimeInterval,
};

/// A group's physical 64-bit identifier (`super::GroupId`, unified with `reshard::GroupId(u64)`).
pub type GroupId = super::GroupId;

/// A key's number within its group.
pub type Key = u64;

/// What every intent carries: enough to find the one record that decides it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IntentHeader {
    pub txn_id: u128,
    pub anchor_group: u64,
    pub coordinator_epoch: u64,
    pub commit_hlc_min: u64,
}

/// A write that went out beside [`Cluster::stage`]: it has landed once `key` in `group` holds an
/// intent of the transaction at sequence `seq` or later (CockroachDB's in-flight write, key and
/// sequence, which `QueryIntent` proves).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlightWrite {
    pub group: GroupId,
    pub key: Key,
    pub seq: u64,
}

impl InFlightWrite {
    fn landed_by(&self, group: GroupId, key: Key, seq: u64) -> bool {
        self.group == group && self.key == key && seq >= self.seq
    }
}

/// A transaction's record in its anchor group: the decision every intent defers to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnchorRecord {
    Pending,
    /// Committed once each participant holds its intent and each in-flight write has landed;
    /// aborted if recovery finds one missing.
    Staging {
        participants: Box<[GroupId]>,
        in_flight: Box<[InFlightWrite]>,
    },
    Committed(u64),
    Aborted,
}

/// How a transaction ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Committed(u64),
    Aborted,
}

/// Wound-Wait's age: the lower is older and wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Priority {
    pub begin_hlc: u64,
    pub txn_id: u128,
}

/// What a transaction's step came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Done,
    /// An older transaction, or one already staging, holds the key: wait for it to end.
    Wait {
        holder: u128,
    },
    /// An older transaction wounded this one: abort it and begin again at the same priority.
    Wounded,
    /// Recovery found this transaction's write missing here and refused it for good.
    Prevented,
}

/// Caller-set bounds. Each refusal names the bound it met; nothing held is dropped for room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub groups: u64,
    pub intents_per_group: usize,
    /// Anchor records and prevention marks a group keeps.
    pub records_per_group: usize,
    pub in_flight: usize,
}

/// What the Adjudicators refuse, and why.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AdjudicatorError {
    #[error("group {group} is not among the cluster's {groups} groups")]
    NoSuchGroup { group: GroupId, groups: u64 },
    #[error("group {group}'s {what} holds its limit of {limit}; refused one more")]
    Full {
        group: GroupId,
        what: &'static str,
        limit: usize,
    },
    #[error("the coordinator holds its limit of {limit} transactions in flight; refused one more")]
    TooManyInFlight { limit: usize },
    #[error("transaction {txn:#x} already has a record at group {anchor}")]
    Exists { txn: u128, anchor: GroupId },
    #[error("transaction {txn:#x} has no record at its anchor group {anchor}")]
    NoRecord { txn: u128, anchor: GroupId },
    #[error("transaction {txn:#x} is staging: its decision ends it, an abort may not")]
    Staging { txn: u128 },
    #[error("the coordinator's epoch passes its range")]
    EpochExhausted,
    #[error("transaction {txn:#x}'s write sequence passes its range")]
    WritesExhausted { txn: u128 },
    #[error("commit timestamp passes u64 range")]
    ClockOverflow,
}

/// A lock-free [`BoundedClock`] reading paired with its explicit disruption status for
/// bounded-clock 2PC commit ordering and read-uncertainty checks (`docs/CONCURRENCY_DESIGN_PT2.md`
/// Phase 8 Item 8.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockReading {
    pub bounds: TimeInterval,
    pub disrupted: bool,
}

impl ClockReading {
    #[must_use]
    pub const fn new(bounds: TimeInterval, disrupted: bool) -> Self {
        Self { bounds, disrupted }
    }

    /// Reads any [`BoundedClock`], marking `disrupted = false`.
    #[must_use]
    pub fn from_bounded(clock: &dyn BoundedClock) -> Self {
        Self {
            bounds: clock.now_bounds(),
            disrupted: false,
        }
    }

    /// Reads a [`ShmBoundedClock`] and captures its lock-free disruption state from that reading.
    #[must_use]
    pub fn from_shm(clock: &ShmBoundedClock) -> Self {
        let bounds = clock.now_bounds();
        Self {
            bounds,
            disrupted: clock.is_disrupted(),
        }
    }

    /// Reads a [`SimulatedBoundedClock`] and captures its lock-free disruption state from that
    /// reading.
    #[must_use]
    pub fn from_simulated(clock: &SimulatedBoundedClock) -> Self {
        let bounds = clock.now_bounds();
        Self {
            bounds,
            disrupted: clock.is_disrupted(),
        }
    }
}

/// Which timestamping regime ordered a bounded-clock commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOrdering {
    /// Clock bounds were synchronized and non-regressing; external consistency holds via
    /// `[earliest_ns, latest_ns]` commit-wait / uncertainty intervals.
    BoundedClock,
    /// Clock was disrupted, inverted (`earliest_ns > latest_ns`), or stepped backward; fell back
    /// to a strictly monotonic HLC timestamp without claiming bounded wall-clock wait.
    DisruptedHlcFallback,
}

/// Result of committing or finishing a transaction under a [`ClockReading`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundedCommit {
    pub outcome: Outcome,
    pub ordering: CommitOrdering,
    /// Remaining commit-wait in nanoseconds (`commit_ts - earliest_ns`, or `0` on
    /// [`CommitOrdering::DisruptedHlcFallback`] / `Outcome::Aborted`).
    pub commit_wait_ns: u64,
}

/// Result of reading a key against a [`ClockReading`]'s uncertainty interval `[earliest_ns, latest_ns]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundedRead {
    /// No committed version fell inside the reader's uncertainty window (`committed_ts <= earliest_ns`
    /// or key absent): safe to return directly.
    Certain {
        value: Option<u64>,
        committed_ts: Option<u64>,
    },
    /// A committed version landed past `earliest_ns` (inside or ahead of the uncertainty window):
    /// caller must advance its read timestamp to at least `restart_ts` and retry.
    Uncertain {
        value: u64,
        committed_ts: u64,
        restart_ts: u64,
    },
    /// The clock reading was disrupted or regressed: value returned under HLC fallback.
    DisruptedFallback {
        value: Option<u64>,
        committed_ts: Option<u64>,
    },
}

/// A transaction as its coordinator runs it.
#[derive(Debug, Clone)]
pub struct Txn {
    header: IntentHeader,
    priority: Priority,
    participants: BTreeSet<GroupId>,
    /// Writes landed so far: the sequence of the latest, each intent carrying its own.
    writes: u64,
}

impl Txn {
    #[must_use]
    pub fn header(&self) -> IntentHeader {
        self.header
    }

    #[must_use]
    pub fn priority(&self) -> Priority {
        self.priority
    }

    /// The groups holding its intents, the anchor's record aside.
    pub fn participants(&self) -> impl Iterator<Item = GroupId> + '_ {
        self.participants.iter().copied()
    }
}

/// The groups touched since the last [`Cluster::take_probes`]: each touch counted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Probes {
    pub touches: u64,
    pub groups: BTreeSet<GroupId>,
}

/// What the cluster counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub wounds: u64,
    pub waits: u64,
    pub bounded_commits: u64,
    pub disrupted_fallbacks: u64,
    pub uncertainty_restarts: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Intent {
    header: IntentHeader,
    priority: Priority,
    value: u64,
    seq: u64,
}

/// One group's part: its committed values, the intents on them, and its anchor records.
#[derive(Debug, Default)]
struct Adjudicator {
    /// The group's committed values: the simulator's stand-in for its database, bounded there.
    values: BTreeMap<Key, u64>,
    /// Commit timestamp of each key's latest settled value for bounded-clock read uncertainty.
    committed_ts: BTreeMap<Key, u64>,
    intents: BTreeMap<Key, Intent>,
    records: BTreeMap<u128, AnchorRecord>,
    /// Committed records' in-flight writes not yet landed and settled: a record with an entry
    /// here stays, since its write landing late reads the record. At most one per record.
    unsettled: BTreeMap<u128, Vec<InFlightWrite>>,
    /// Decided records that may go, oldest first: one entry per record as it is decided out of
    /// flight, so never more than `records`.
    reclaimable: VecDeque<u128>,
    prevented: BTreeSet<u128>,
    /// `prevented`, oldest first.
    prevented_order: VecDeque<u128>,
}

impl Adjudicator {
    /// Room for one more record: the oldest reclaimable records go until there is, each checked
    /// again as it goes (decided, and its transaction not in flight). False when none may go.
    fn room_for_record(&mut self, limit: usize, in_flight: &BTreeMap<u128, GroupId>) -> bool {
        while self.records.len() >= limit {
            let Some(txn) = self.reclaimable.pop_front() else {
                return false;
            };
            let decided = matches!(
                self.records.get(&txn),
                Some(AnchorRecord::Committed(_) | AnchorRecord::Aborted)
            );
            if decided && !in_flight.contains_key(&txn) {
                self.records.remove(&txn);
            }
        }
        true
    }

    /// Marks `txn`'s writes to this group (`me`) refused for good, the oldest mark going if the
    /// table is full.
    fn prevent_or_refuse(
        &mut self,
        txn: u128,
        me: GroupId,
        limit: usize,
    ) -> Result<(), AdjudicatorError> {
        if self.prevented.contains(&txn) {
            return Ok(());
        }
        if self.prevented.len() >= limit {
            let Some(oldest) = self.prevented_order.pop_front() else {
                return Err(AdjudicatorError::Full {
                    group: me,
                    what: "prevention marks",
                    limit,
                });
            };
            self.prevented.remove(&oldest);
        }
        self.prevented.insert(txn);
        self.prevented_order.push_back(txn);
        Ok(())
    }
}

/// An open record's state, or its decision.
enum Decision {
    Final(Outcome),
    Pending,
    Staging,
}

/// The groups of one cluster, sans-IO: each method is one group's atomic step (or a
/// coordinator's run of them), and only groups a step touches exist, so a cluster of a million
/// groups costs what its active ones hold.
#[derive(Debug)]
pub struct Cluster {
    limits: Limits,
    /// Optional explicit physical identity set of cluster groups (`AC-T1.14.4`). When `Some`,
    /// group admission checks `members.contains(&group)` so sparse (`{2, 9}`) and above-`u32`
    /// (`4_294_967_297`) physical IDs work without dense `group < limits.groups` bounds. When
    /// `None`, dense `group < limits.groups` keeps large-scale simulations `O(1)` in memory.
    members: Option<BTreeSet<GroupId>>,
    live_epoch: u64,
    last_commit_ts: u64,
    last_clock_earliest: u64,
    groups: BTreeMap<GroupId, Adjudicator>,
    /// The coordinator's registry: each in-flight transaction and its anchor.
    in_flight: BTreeMap<u128, GroupId>,
    probes: Probes,
    counts: Counts,
}

impl Cluster {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            members: None,
            live_epoch: 0,
            last_commit_ts: 0,
            last_clock_earliest: 0,
            groups: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            probes: Probes::default(),
            counts: Counts::default(),
        }
    }

    /// Creates a cluster keyed by an explicit physical identity set of 64-bit [`GroupId`]s
    /// (`AC-T1.14.4`), supporting sparse and above-`u32` group IDs without dense upper bounds.
    #[must_use]
    pub fn with_members(limits: Limits, members: impl IntoIterator<Item = GroupId>) -> Self {
        let set: BTreeSet<GroupId> = members.into_iter().collect();
        let mut limits = limits;
        limits.groups = u64::try_from(set.len()).unwrap_or(u64::MAX);
        Self {
            limits,
            members: Some(set),
            live_epoch: 0,
            last_commit_ts: 0,
            last_clock_earliest: 0,
            groups: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            probes: Probes::default(),
            counts: Counts::default(),
        }
    }

    /// Returns whether `group` belongs to this cluster.
    #[must_use]
    pub fn contains_group(&self, group: GroupId) -> bool {
        match &self.members {
            Some(members) => members.contains(&group),
            None => group < self.limits.groups,
        }
    }

    /// Registers a physical group ID in an explicit-membership cluster (`AC-T1.14.4`).
    pub fn add_member(&mut self, group: GroupId) {
        if let Some(members) = &mut self.members {
            members.insert(group);
            self.limits.groups = u64::try_from(members.len()).unwrap_or(u64::MAX);
        }
    }

    #[must_use]
    pub fn live_epoch(&self) -> u64 {
        self.live_epoch
    }

    /// Highest commit timestamp assigned by this cluster (strictly monotonic under bounded-clock
    /// and `DISRUPTED` HLC fallback commits).
    #[must_use]
    pub fn last_commit_ts(&self) -> u64 {
        self.last_commit_ts
    }

    #[must_use]
    pub fn counts(&self) -> Counts {
        self.counts
    }

    /// The touches since the last call, and a fresh count.
    pub fn take_probes(&mut self) -> Probes {
        std::mem::take(&mut self.probes)
    }

    /// Groups holding any state.
    #[must_use]
    pub fn groups_materialized(&self) -> usize {
        self.groups.len()
    }

    /// Intents a group holds, without touching it.
    #[must_use]
    pub fn intents_at(&self, group: GroupId) -> usize {
        self.groups.get(&group).map_or(0, |g| g.intents.len())
    }

    /// A transaction's anchor record, without touching the group.
    #[must_use]
    pub fn record(&self, txn: u128, anchor: GroupId) -> Option<AnchorRecord> {
        self.groups.get(&anchor)?.records.get(&txn).cloned()
    }

    fn touch(&mut self, group: GroupId) -> Result<&mut Adjudicator, AdjudicatorError> {
        if !self.contains_group(group) {
            return Err(AdjudicatorError::NoSuchGroup {
                group,
                groups: self.limits.groups,
            });
        }
        self.probes.touches = self.probes.touches.saturating_add(1);
        self.probes.groups.insert(group);
        Ok(self.groups.entry(group).or_default())
    }

    /// Begins a transaction anchored at `anchor`: its record turns `Pending` there. A restart
    /// passes its first `priority_hlc` again, keeping its age.
    pub fn begin(
        &mut self,
        txn_id: u128,
        anchor: GroupId,
        priority_hlc: u64,
        commit_hlc_min: u64,
    ) -> Result<Txn, AdjudicatorError> {
        if self.in_flight.len() >= self.limits.in_flight {
            return Err(AdjudicatorError::TooManyInFlight {
                limit: self.limits.in_flight,
            });
        }
        let limit = self.limits.records_per_group;
        self.touch(anchor)?;
        let Self {
            groups, in_flight, ..
        } = self;
        let group = groups.entry(anchor).or_default();
        if group.records.contains_key(&txn_id) {
            return Err(AdjudicatorError::Exists {
                txn: txn_id,
                anchor,
            });
        }
        if !group.room_for_record(limit, in_flight) {
            return Err(AdjudicatorError::Full {
                group: anchor,
                what: "anchor records",
                limit,
            });
        }
        group.records.insert(txn_id, AnchorRecord::Pending);
        self.in_flight.insert(txn_id, anchor);
        Ok(Txn {
            header: IntentHeader {
                txn_id,
                anchor_group: anchor,
                coordinator_epoch: self.live_epoch,
                commit_hlc_min,
            },
            priority: Priority {
                begin_hlc: priority_hlc,
                txn_id,
            },
            participants: BTreeSet::new(),
            writes: 0,
        })
    }

    /// Begins a transaction using a live [`ClockReading`], setting `priority_hlc` to
    /// `reading.bounds.latest_ns` and `commit_hlc_min` to at least `last_commit_ts`.
    pub fn begin_bounded(
        &mut self,
        txn_id: u128,
        anchor: GroupId,
        reading: ClockReading,
    ) -> Result<Txn, AdjudicatorError> {
        let floor = reading.bounds.latest_ns.max(self.last_commit_ts);
        self.begin(txn_id, anchor, reading.bounds.latest_ns, floor)
    }

    /// Restarts a wounded or uncertainty-restarted transaction, keeping its original Wound-Wait
    /// `original_priority_hlc` while advancing `commit_hlc_min` to the fresh [`ClockReading`].
    pub fn begin_bounded_restart(
        &mut self,
        txn_id: u128,
        anchor: GroupId,
        original_priority_hlc: u64,
        reading: ClockReading,
    ) -> Result<Txn, AdjudicatorError> {
        let floor = reading.bounds.latest_ns.max(self.last_commit_ts);
        self.begin(txn_id, anchor, original_priority_hlc, floor)
    }

    /// Writes `value` to `key` in `group` as an intent of `txn`, under Wound-Wait.
    pub fn write(
        &mut self,
        txn: &mut Txn,
        group: GroupId,
        key: Key,
        value: u64,
    ) -> Result<Step, AdjudicatorError> {
        let me = txn.header.txn_id;
        let held = {
            let adjudicator = self.touch(group)?;
            if adjudicator.prevented.contains(&me) {
                return Ok(Step::Prevented);
            }
            adjudicator.intents.get(&key).copied()
        };
        if let Some(holder) = held.filter(|holder| holder.header.txn_id != me) {
            match self.decision(holder.header)? {
                Decision::Final(outcome) => self.settle(group, holder.header.txn_id, outcome)?,
                Decision::Pending if txn.priority < holder.priority => {
                    self.decide(holder.header, Outcome::Aborted)?;
                    self.settle(group, holder.header.txn_id, Outcome::Aborted)?;
                    self.counts.wounds = self.counts.wounds.saturating_add(1);
                }
                Decision::Pending | Decision::Staging => {
                    self.counts.waits = self.counts.waits.saturating_add(1);
                    return Ok(Step::Wait {
                        holder: holder.header.txn_id,
                    });
                }
            }
        }
        let seq = txn
            .writes
            .checked_add(1)
            .ok_or(AdjudicatorError::WritesExhausted { txn: me })?;
        let limit = self.limits.intents_per_group;
        let adjudicator = self.groups.entry(group).or_default();
        if !adjudicator.intents.contains_key(&key) && adjudicator.intents.len() >= limit {
            return Err(AdjudicatorError::Full {
                group,
                what: "intents",
                limit,
            });
        }
        adjudicator.intents.insert(
            key,
            Intent {
                header: txn.header,
                priority: txn.priority,
                value,
                seq,
            },
        );
        txn.participants.insert(group);
        txn.writes = seq;
        Ok(Step::Done)
    }

    /// The parallel commit's round: the anchor's record turns `Staging`, naming the groups the
    /// transaction wrote and `also`, the `(group, key)` writes that go out beside this step. Each
    /// of those lands only as a write made after this step, so a key the transaction already
    /// wrote is in flight again until its new intent is down.
    pub fn stage(&mut self, txn: &Txn, also: &[(GroupId, Key)]) -> Result<Step, AdjudicatorError> {
        let anchor = txn.header.anchor_group;
        let me = txn.header.txn_id;
        let seq = txn
            .writes
            .checked_add(1)
            .ok_or(AdjudicatorError::WritesExhausted { txn: me })?;
        let participants: Box<[GroupId]> = txn
            .participants
            .iter()
            .copied()
            .chain(also.iter().map(|&(group, _)| group))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let in_flight: Box<[InFlightWrite]> = also
            .iter()
            .map(|&(group, key)| InFlightWrite { group, key, seq })
            .collect();
        let group = self.touch(anchor)?;
        match group.records.get_mut(&me) {
            Some(record @ AnchorRecord::Pending) => {
                *record = AnchorRecord::Staging {
                    participants,
                    in_flight,
                };
                Ok(Step::Done)
            }
            Some(AnchorRecord::Aborted) => Ok(Step::Wounded),
            Some(AnchorRecord::Staging { .. } | AnchorRecord::Committed(_)) => Ok(Step::Done),
            None => Err(AdjudicatorError::NoRecord { txn: me, anchor }),
        }
    }

    /// Ends a staged transaction: its record turns `Committed`, each participant's intents turn
    /// into values, and it leaves the registry. A wounded one ends `Aborted`, its intents gone.
    /// The record may go once it is out of flight and every in-flight write it staged has landed
    /// and settled, here or by whichever later step settles it.
    pub fn finish(&mut self, txn: &Txn) -> Result<Outcome, AdjudicatorError> {
        let me = txn.header.txn_id;
        let anchor = txn.header.anchor_group;
        let named: Box<[GroupId]> = match self
            .groups
            .get(&anchor)
            .and_then(|group| group.records.get(&me))
        {
            Some(AnchorRecord::Staging { participants, .. }) => participants.clone(),
            _ => txn.participants().collect(),
        };
        let outcome = self.commit(txn)?;
        for &group in named.iter() {
            self.settle(group, me, outcome)?;
        }
        let unsettled = self
            .groups
            .get(&anchor)
            .is_some_and(|group| group.unsettled.contains_key(&me));
        if self.in_flight.remove(&me).is_some() && !unsettled {
            self.reclaimable(anchor, me);
        }
        Ok(outcome)
    }

    /// The explicit decision after the implicit one: `Staging` turns `Committed`, keeping the
    /// writes it staged in flight until each lands and settles.
    pub fn commit(&mut self, txn: &Txn) -> Result<Outcome, AdjudicatorError> {
        let anchor = txn.header.anchor_group;
        let me = txn.header.txn_id;
        let commit_hlc = txn.header.commit_hlc_min;
        let Adjudicator {
            records, unsettled, ..
        } = self.touch(anchor)?;
        let record = records
            .get_mut(&me)
            .ok_or(AdjudicatorError::NoRecord { txn: me, anchor })?;
        let outcome = match record {
            AnchorRecord::Staging { in_flight, .. } => {
                if !in_flight.is_empty() {
                    unsettled.insert(me, in_flight.to_vec());
                }
                Outcome::Committed(commit_hlc)
            }
            AnchorRecord::Committed(hlc) => Outcome::Committed(*hlc),
            AnchorRecord::Pending | AnchorRecord::Aborted => Outcome::Aborted,
        };
        *record = match outcome {
            Outcome::Committed(hlc) => AnchorRecord::Committed(hlc),
            Outcome::Aborted => AnchorRecord::Aborted,
        };
        if let Outcome::Committed(hlc) = outcome {
            self.last_commit_ts = self.last_commit_ts.max(hlc);
        }
        Ok(outcome)
    }

    fn reading_is_disrupted(&self, reading: ClockReading) -> bool {
        reading.disrupted
            || reading.bounds.earliest_ns > reading.bounds.latest_ns
            || reading.bounds.earliest_ns < self.last_clock_earliest
    }

    /// Commits a staged transaction under a live [`ClockReading`], assigning a strictly monotonic
    /// commit timestamp (`>= max(last_commit_ts + 1, commit_hlc_min, reading.bounds.latest_ns)`).
    ///
    /// When the clock is synchronized and non-regressing, returns [`CommitOrdering::BoundedClock`]
    /// and the commit-wait needed for external consistency (`commit_ts - earliest_ns`). When the
    /// clock is disrupted, inverted, or stepped backward, falls back to
    /// [`CommitOrdering::DisruptedHlcFallback`] with strictly monotonic HLC ordering and zero
    /// wall-clock commit-wait stall.
    pub fn commit_bounded(
        &mut self,
        txn: &Txn,
        reading: ClockReading,
    ) -> Result<BoundedCommit, AdjudicatorError> {
        let disrupted = self.reading_is_disrupted(reading);
        if !disrupted {
            self.last_clock_earliest = self.last_clock_earliest.max(reading.bounds.earliest_ns);
        }
        let ordering = if disrupted {
            CommitOrdering::DisruptedHlcFallback
        } else {
            CommitOrdering::BoundedClock
        };
        let min_next = self
            .last_commit_ts
            .checked_add(1)
            .ok_or(AdjudicatorError::ClockOverflow)?;
        let commit_ts = txn
            .header
            .commit_hlc_min
            .max(reading.bounds.latest_ns)
            .max(min_next);

        let anchor = txn.header.anchor_group;
        let me = txn.header.txn_id;
        let Adjudicator {
            records, unsettled, ..
        } = self.touch(anchor)?;
        let record = records
            .get_mut(&me)
            .ok_or(AdjudicatorError::NoRecord { txn: me, anchor })?;
        let mut newly_committed = false;
        let outcome = match record {
            AnchorRecord::Staging { in_flight, .. } => {
                if !in_flight.is_empty() {
                    unsettled.insert(me, in_flight.to_vec());
                }
                newly_committed = true;
                Outcome::Committed(commit_ts)
            }
            AnchorRecord::Committed(hlc) => Outcome::Committed(*hlc),
            AnchorRecord::Pending | AnchorRecord::Aborted => Outcome::Aborted,
        };
        *record = match outcome {
            Outcome::Committed(hlc) => AnchorRecord::Committed(hlc),
            Outcome::Aborted => AnchorRecord::Aborted,
        };
        if let Outcome::Committed(hlc) = outcome {
            self.last_commit_ts = self.last_commit_ts.max(hlc);
            if newly_committed {
                match ordering {
                    CommitOrdering::BoundedClock => {
                        self.counts.bounded_commits = self.counts.bounded_commits.saturating_add(1);
                    }
                    CommitOrdering::DisruptedHlcFallback => {
                        self.counts.disrupted_fallbacks =
                            self.counts.disrupted_fallbacks.saturating_add(1);
                    }
                }
            }
            let commit_wait_ns = match ordering {
                CommitOrdering::BoundedClock => hlc.saturating_sub(reading.bounds.earliest_ns),
                CommitOrdering::DisruptedHlcFallback => 0,
            };
            Ok(BoundedCommit {
                outcome,
                ordering,
                commit_wait_ns,
            })
        } else {
            Ok(BoundedCommit {
                outcome: Outcome::Aborted,
                ordering,
                commit_wait_ns: 0,
            })
        }
    }

    /// Ends a staged transaction under a live [`ClockReading`], settling all participant intents
    /// with the bounded/fallback commit timestamp and reclaiming the anchor record once settled.
    pub fn finish_bounded(
        &mut self,
        txn: &Txn,
        reading: ClockReading,
    ) -> Result<BoundedCommit, AdjudicatorError> {
        let me = txn.header.txn_id;
        let anchor = txn.header.anchor_group;
        let named: Box<[GroupId]> = match self
            .groups
            .get(&anchor)
            .and_then(|group| group.records.get(&me))
        {
            Some(AnchorRecord::Staging { participants, .. }) => participants.clone(),
            _ => txn.participants().collect(),
        };
        let committed = self.commit_bounded(txn, reading)?;
        for &group in named.iter() {
            self.settle(group, me, committed.outcome)?;
        }
        let unsettled = self
            .groups
            .get(&anchor)
            .is_some_and(|group| group.unsettled.contains_key(&me));
        if self.in_flight.remove(&me).is_some() && !unsettled {
            self.reclaimable(anchor, me);
        }
        Ok(committed)
    }

    /// Resolves the transaction's intents in one participant by its anchor's decision.
    pub fn resolve(&mut self, txn: &Txn, group: GroupId) -> Result<(), AdjudicatorError> {
        match self.decision(txn.header)? {
            Decision::Final(outcome) => self.settle(group, txn.header.txn_id, outcome),
            Decision::Pending | Decision::Staging => Ok(()),
        }
    }

    /// Gives a wounded (or abandoned) transaction up: aborted at its anchor unless already
    /// decided, its intents settled by that decision. A staging one is refused: it may already
    /// have committed.
    pub fn abort(&mut self, txn: &Txn) -> Result<Outcome, AdjudicatorError> {
        let me = txn.header.txn_id;
        let outcome = match self.decision(txn.header)? {
            Decision::Final(outcome) => outcome,
            Decision::Pending => {
                self.decide(txn.header, Outcome::Aborted)?;
                Outcome::Aborted
            }
            Decision::Staging => return Err(AdjudicatorError::Staging { txn: me }),
        };
        for group in txn.participants() {
            self.settle(group, me, outcome)?;
        }
        if self.in_flight.remove(&me).is_some() && outcome == Outcome::Aborted {
            self.reclaimable(txn.header.anchor_group, me);
        }
        Ok(outcome)
    }

    /// A new incarnation of the coordinator: it fences the old one's transactions as stale and
    /// ends each one it left in flight by asking only that transaction's anchor (and, for a
    /// staging one, its participants). The cost is the in-flight count, never the group count.
    pub fn recover_in_flight(&mut self) -> Result<Vec<(u128, Outcome)>, AdjudicatorError> {
        let stale = self.live_epoch;
        self.live_epoch = self
            .live_epoch
            .checked_add(1)
            .ok_or(AdjudicatorError::EpochExhausted)?;
        let in_flight = std::mem::take(&mut self.in_flight);
        let mut outcomes = Vec::with_capacity(in_flight.len());
        for (txn_id, anchor) in in_flight {
            let header = IntentHeader {
                txn_id,
                anchor_group: anchor,
                coordinator_epoch: stale,
                commit_hlc_min: 0,
            };
            // Wounded while in flight and its client gone: decided already, it leaves flight now.
            let record = self
                .groups
                .get(&anchor)
                .and_then(|g| g.records.get(&txn_id));
            if matches!(record, Some(AnchorRecord::Aborted)) {
                self.reclaimable(anchor, txn_id);
            }
            let outcome = match self.decision(header)? {
                Decision::Final(outcome) => outcome,
                Decision::Pending | Decision::Staging => {
                    return Err(AdjudicatorError::NoRecord {
                        txn: txn_id,
                        anchor,
                    });
                }
            };
            outcomes.push((txn_id, outcome));
        }
        Ok(outcomes)
    }

    /// Reads `key`'s committed value in `group`. An intent whose transaction has ended, or whose
    /// coordinator is gone, is settled on the way by its anchor's decision; a live one is not
    /// seen.
    pub fn read(&mut self, group: GroupId, key: Key) -> Result<Option<u64>, AdjudicatorError> {
        let held = self.touch(group)?.intents.get(&key).copied();
        if let Some(intent) = held
            && let Decision::Final(outcome) = self.decision(intent.header)?
        {
            self.settle(group, intent.header.txn_id, outcome)?;
        }
        Ok(self
            .groups
            .get(&group)
            .and_then(|g| g.values.get(&key))
            .copied())
    }

    /// Reads `key` in `group` against a [`ClockReading`]'s uncertainty interval: returns
    /// [`BoundedRead::Certain`] when any committed value has `committed_ts <= earliest_ns`,
    /// [`BoundedRead::Uncertain`] when a committed version falls past `earliest_ns` (signaling a
    /// CockroachDB-style read restart at `restart_ts`), and [`BoundedRead::DisruptedFallback`] when
    /// the clock is disrupted or regressed.
    pub fn read_bounded(
        &mut self,
        group: GroupId,
        key: Key,
        reading: ClockReading,
    ) -> Result<BoundedRead, AdjudicatorError> {
        let value = self.read(group, key)?;
        let committed_ts = self
            .groups
            .get(&group)
            .and_then(|g| g.committed_ts.get(&key))
            .copied();
        if self.reading_is_disrupted(reading) {
            return Ok(BoundedRead::DisruptedFallback {
                value,
                committed_ts,
            });
        }
        self.last_clock_earliest = self.last_clock_earliest.max(reading.bounds.earliest_ns);
        if let (Some(val), Some(ts)) = (value, committed_ts)
            && ts > reading.bounds.earliest_ns
        {
            self.counts.uncertainty_restarts = self.counts.uncertainty_restarts.saturating_add(1);
            return Ok(BoundedRead::Uncertain {
                value: val,
                committed_ts: ts,
                restart_ts: ts,
            });
        }
        Ok(BoundedRead::Certain {
            value,
            committed_ts,
        })
    }

    /// The decision on `header`'s transaction, from its anchor alone. A transaction of a gone
    /// coordinator is decided here: `Pending` aborts, `Staging` commits only if every
    /// participant holds its intent, and a missing intent is prevented for good.
    fn decision(&mut self, header: IntentHeader) -> Result<Decision, AdjudicatorError> {
        let stale = header.coordinator_epoch < self.live_epoch;
        let record = self
            .touch(header.anchor_group)?
            .records
            .get(&header.txn_id)
            .cloned();
        match record {
            Some(AnchorRecord::Committed(hlc)) => Ok(Decision::Final(Outcome::Committed(hlc))),
            Some(AnchorRecord::Aborted) => Ok(Decision::Final(Outcome::Aborted)),
            None => {
                self.decide(header, Outcome::Aborted)?;
                Ok(Decision::Final(Outcome::Aborted))
            }
            Some(AnchorRecord::Pending) if stale => {
                self.decide(header, Outcome::Aborted)?;
                Ok(Decision::Final(Outcome::Aborted))
            }
            Some(AnchorRecord::Pending) => Ok(Decision::Pending),
            Some(AnchorRecord::Staging {
                participants,
                in_flight,
            }) if stale => {
                let outcome = self.recover_staging(header.txn_id, &participants, &in_flight)?;
                self.decide(header, outcome)?;
                for &group in participants.iter() {
                    self.settle(group, header.txn_id, outcome)?;
                }
                Ok(Decision::Final(outcome))
            }
            Some(AnchorRecord::Staging { .. }) => Ok(Decision::Staging),
        }
    }

    /// Asks each participant of a staging transaction for its intent, and each in-flight write's
    /// group for that write: all there, it committed; one missing, it aborts, and each group
    /// missing one refuses the transaction's writes from now on.
    fn recover_staging(
        &mut self,
        txn: u128,
        participants: &[GroupId],
        in_flight: &[InFlightWrite],
    ) -> Result<Outcome, AdjudicatorError> {
        let limit = self.limits.records_per_group;
        let mut commit_hlc = None::<u64>;
        let mut missing = false;
        for &participant in participants {
            let group = self.touch(participant)?;
            let found = group
                .intents
                .values()
                .find(|intent| intent.header.txn_id == txn)
                .map(|intent| intent.header.commit_hlc_min);
            match found {
                Some(hlc) => commit_hlc = Some(commit_hlc.map_or(hlc, |seen| seen.max(hlc))),
                None => {
                    group.prevent_or_refuse(txn, participant, limit)?;
                    missing = true;
                }
            }
        }
        for write in in_flight {
            let group = self.touch(write.group)?;
            let landed = group
                .intents
                .get(&write.key)
                .is_some_and(|intent| intent.header.txn_id == txn && intent.seq >= write.seq);
            if !landed {
                group.prevent_or_refuse(txn, write.group, limit)?;
                missing = true;
            }
        }
        Ok(match commit_hlc {
            Some(hlc) if !missing => Outcome::Committed(hlc),
            _ => Outcome::Aborted,
        })
    }

    /// Records `outcome` at the transaction's anchor. One decided out of flight (by recovery, or
    /// presumed aborted) may go from now on: every caller settles its intents by the decision or
    /// leaves them to read as aborted, which a missing record also reads as.
    fn decide(&mut self, header: IntentHeader, outcome: Outcome) -> Result<(), AdjudicatorError> {
        let limit = self.limits.records_per_group;
        let anchor = header.anchor_group;
        let txn = header.txn_id;
        let Self {
            groups, in_flight, ..
        } = self;
        let group = groups.entry(anchor).or_default();
        if !group.records.contains_key(&txn) && !group.room_for_record(limit, in_flight) {
            return Err(AdjudicatorError::Full {
                group: anchor,
                what: "anchor records",
                limit,
            });
        }
        group.records.insert(
            txn,
            match outcome {
                Outcome::Committed(hlc) => AnchorRecord::Committed(hlc),
                Outcome::Aborted => AnchorRecord::Aborted,
            },
        );
        if !in_flight.contains_key(&txn) {
            group.reclaimable.push_back(txn);
        }
        Ok(())
    }

    /// `txn`'s decided record at `anchor` may go from now on.
    fn reclaimable(&mut self, anchor: GroupId, txn: u128) {
        self.groups
            .entry(anchor)
            .or_default()
            .reclaimable
            .push_back(txn);
    }

    /// Applies a decision to one group's intents of `txn`: committed ones become values,
    /// aborted ones go. A committed record whose last unsettled in-flight write this settles may
    /// go from then on, once its transaction is out of flight.
    fn settle(
        &mut self,
        group: GroupId,
        txn: u128,
        outcome: Outcome,
    ) -> Result<(), AdjudicatorError> {
        let anchor = self
            .touch(group)?
            .intents
            .values()
            .find(|intent| intent.header.txn_id == txn)
            .map(|intent| intent.header.anchor_group);
        let Some(anchor) = anchor else {
            return Ok(());
        };
        let mut unsettled = match outcome {
            Outcome::Committed(_) => self
                .groups
                .get_mut(&anchor)
                .and_then(|record| record.unsettled.remove(&txn)),
            Outcome::Aborted => None,
        };
        if let Some(Adjudicator {
            values,
            committed_ts,
            intents,
            ..
        }) = self.groups.get_mut(&group)
        {
            intents.retain(|&key, intent| {
                if intent.header.txn_id != txn {
                    return true;
                }
                if let Outcome::Committed(commit_hlc) = outcome {
                    values.insert(key, intent.value);
                    committed_ts.insert(key, commit_hlc);
                }
                if let Some(writes) = unsettled.as_mut() {
                    writes.retain(|write| !write.landed_by(group, key, intent.seq));
                }
                false
            });
        }
        if let Some(writes) = unsettled {
            let in_flight = self.in_flight.contains_key(&txn);
            let record = self.groups.entry(anchor).or_default();
            if !writes.is_empty() {
                record.unsettled.insert(txn, writes);
            } else if !in_flight {
                record.reclaimable.push_back(txn);
            }
        }
        Ok(())
    }
}
