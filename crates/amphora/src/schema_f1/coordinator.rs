//! The schema change coordinator (docs/design/DISTRIBUTED.md, item 14.6; Rae et al., PVLDB 2013,
//! §3 and §4): a pure core over a [`SchemaStore`] (the table descriptors and jobs, durable in
//! Meta2 in a cluster). Every step reloads what it needs from the store and commits by
//! compare-and-swap, so a coordinator holds nothing a crash can lose: a replacement resumes from
//! the store, and two coordinators racing commit each step once.
//!
//! Each step that changes a state first waits, on the coordinator's own clock, until `earliest`
//! is past the lease horizon of every version before the current one ([`super::lease`]). It never
//! contacts a gateway, live or dead.
//!
//! A step reads the descriptor and the job in one [`SchemaStore::load_with_job`], and every store
//! write it makes is fenced by the version it read and the job's id. Every write to the element's
//! storage carries the job's [`StorageFence`]: the job takes [`StoragePhase::Backfill`] before the
//! element goes `WriteOnly` under it, [`StoragePhase::Purge`] to purge, and
//! [`StoragePhase::Closed`] before it ends public, so no delayed write of an ended job, or of a
//! phase its job has left, lands.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};

use super::backfill::{
    BackfillCursor, BackfillPaceBudget, BackfillTarget, BatchResult, ForegroundPressure,
    SnapshotRow, StorageFence, StoragePhase, run_batch,
};
use super::lease::{
    LeaseClock, SchemaDirection, SchemaElementKind, SchemaElementState, SchemaLease, SchemaRefusal,
};

/// One element of a table's schema at one version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElementSchema {
    pub element_id: u64,
    pub kind: SchemaElementKind,
    pub state: SchemaElementState,
}

/// A table's schema descriptor at one version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub table_id: u64,
    pub version: u64,
    pub elements: Vec<ElementSchema>,
    /// The latest expiry granted on this version so far.
    pub lease_horizon_hlc: u64,
    /// The latest expiry ever granted on any version before this one, fixed when this one
    /// committed. It never falls: under skewed clocks a later version's leases can all expire
    /// before an earlier version's last one.
    pub prior_lease_horizon_hlc: u64,
}

impl TableSchema {
    #[must_use]
    pub fn element(&self, element_id: u64) -> Option<&ElementSchema> {
        self.elements.iter().find(|e| e.element_id == element_id)
    }

    /// The element's state at this version; an element the table doesn't list is `Absent`.
    #[must_use]
    pub fn state_of(&self, element_id: u64) -> SchemaElementState {
        self.element(element_id)
            .map_or(SchemaElementState::Absent, |e| e.state)
    }
}

/// Why a change is being reversed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RevertReason {
    /// `CANCEL` of an add before it went public.
    Cancelled,
    /// Backfill found a row breaking the unique index or check constraint.
    ConstraintViolation { primary_key: u64 },
}

/// Where a job is taking its element.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobGoal {
    Add,
    Drop,
    /// Back to `Absent` through `DeleteOnly`, never skipping it.
    Revert(RevertReason),
}

/// A schema change in flight: at most one per element.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaJob {
    /// Allocated by [`SchemaStore::begin_job`], larger than every earlier job's: the fencing
    /// token every later write of the job carries.
    pub job_id: u64,
    pub table_id: u64,
    pub element_id: u64,
    pub kind: SchemaElementKind,
    pub goal: JobGoal,
    pub cursor: Option<BackfillCursor>,
}

/// The next thing a job does, decided in one place ([`next_phase`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaJobPhase {
    /// Commit the element's move from `from` to `to` (after the lease wait).
    Advance {
        from: SchemaElementState,
        to: SchemaElementState,
    },
    /// Take the backfill snapshot (after the lease wait) and save its cursor.
    StartBackfill,
    Backfill(BackfillCursor),
    /// The element reached `state`; end the job (an `Absent` end purges its storage first).
    Finish(SchemaElementState),
}

/// The legal transitions, every (goal, state) pair handled.
pub fn next_phase(
    goal: JobGoal,
    state: SchemaElementState,
    cursor: Option<BackfillCursor>,
) -> Result<SchemaJobPhase, SchemaRefusal> {
    use SchemaElementState::{Absent, DeleteOnly, Public, WriteOnly};
    let advance = |direction: SchemaDirection| match state.step(direction) {
        Some(to) => SchemaJobPhase::Advance { from: state, to },
        None => SchemaJobPhase::Finish(state),
    };
    Ok(match (goal, state) {
        (JobGoal::Add, Absent | DeleteOnly | Public) => advance(SchemaDirection::Adding),
        (JobGoal::Add, WriteOnly) => match cursor {
            None => SchemaJobPhase::StartBackfill,
            Some(c) if c.is_done() => advance(SchemaDirection::Adding),
            Some(c) => SchemaJobPhase::Backfill(c),
        },
        (JobGoal::Drop, _) | (JobGoal::Revert(_), Absent | DeleteOnly | WriteOnly) => {
            advance(SchemaDirection::Dropping)
        }
        (JobGoal::Revert(_), Public) => {
            return Err(SchemaRefusal::IllegalTransition {
                from: Public,
                to: DeleteOnly,
            });
        }
    })
}

/// A granted lease and the descriptor it is on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseGrant {
    pub lease: SchemaLease,
    pub schema: TableSchema,
}

/// The durable schema state, sans IO: in a cluster, operations on Meta2's Raft group. Every
/// operation is linearizable.
pub trait SchemaStore {
    fn load(&self, table_id: u64) -> Result<TableSchema, SchemaRefusal>;

    /// The descriptor and the element's job in flight, read together: a step decides from a pair
    /// that held at one instant.
    fn load_with_job(
        &self,
        table_id: u64,
        element_id: u64,
    ) -> Result<(TableSchema, Option<SchemaJob>), SchemaRefusal>;

    /// Grants a lease on the current version expiring `term_ns` after `now_latest_hlc`, and
    /// raises the version's lease horizon to it.
    fn grant_lease(
        &self,
        table_id: u64,
        now_latest_hlc: u64,
        term_ns: u64,
    ) -> Result<LeaseGrant, SchemaRefusal>;

    /// Moves the element from `from` to `to` as version `expected_version + 1`, raising the new
    /// version's prior horizon to the current version's lease horizon, only while job
    /// `job_id` is the element's job and [`next_phase`] of its goal, the element's state and its
    /// cursor is that very step.
    fn compare_and_advance(
        &self,
        table_id: u64,
        expected_version: u64,
        element_id: u64,
        job_id: u64,
        from: SchemaElementState,
        to: SchemaElementState,
    ) -> Result<TableSchema, SchemaRefusal>;

    /// Opens a job; an add lists the element as `Absent` first.
    fn begin_job(
        &self,
        table_id: u64,
        element_id: u64,
        kind: SchemaElementKind,
        goal: JobGoal,
    ) -> Result<SchemaJob, SchemaRefusal>;

    fn job(&self, table_id: u64, element_id: u64) -> Result<Option<SchemaJob>, SchemaRefusal>;

    /// Saves job `job_id`'s backfill cursor if the table is still at `expected_version`, the
    /// element is `WriteOnly` and the saved cursor is still `expected`.
    fn save_cursor(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        expected: Option<BackfillCursor>,
        next: BackfillCursor,
    ) -> Result<(), SchemaRefusal>;

    /// Turns job `job_id`, an add that hasn't gone public, into a revert.
    fn revert_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        reason: RevertReason,
    ) -> Result<SchemaJob, SchemaRefusal>;

    /// Ends job `job_id` once the table is still at `expected_version` with the element in
    /// `state` and [`next_phase`] says the job is finished there; an element that ended `Absent`
    /// leaves the descriptor.
    fn finish_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        state: SchemaElementState,
    ) -> Result<(), SchemaRefusal>;
}

struct TableRecord {
    schema: TableSchema,
    jobs: BTreeMap<u64, SchemaJob>,
}

impl TableRecord {
    /// The element's job, if it is still job `job_id`.
    fn job(&mut self, element_id: u64, job_id: u64) -> Result<&mut SchemaJob, SchemaRefusal> {
        let table_id = self.schema.table_id;
        let job = self.jobs.get_mut(&element_id).ok_or(SchemaRefusal::NoJob {
            table_id,
            element_id,
        })?;
        if job.job_id != job_id {
            return Err(SchemaRefusal::JobFenced {
                job_id,
                current: job.job_id,
            });
        }
        Ok(job)
    }
}

#[derive(Default)]
struct StoreState {
    tables: BTreeMap<u64, TableRecord>,
    last_job_id: u64,
    healthy_ops: u64,
    unavailable_ops: u64,
    lost_races: u64,
}

impl StoreState {
    fn take_fault(&mut self) -> Result<(), SchemaRefusal> {
        if self.healthy_ops > 0 {
            self.healthy_ops = self.healthy_ops.saturating_sub(1);
            return Ok(());
        }
        if self.unavailable_ops > 0 {
            self.unavailable_ops = self.unavailable_ops.saturating_sub(1);
            return Err(SchemaRefusal::StoreUnavailable);
        }
        Ok(())
    }

    fn table(&mut self, table_id: u64) -> Result<&mut TableRecord, SchemaRefusal> {
        self.tables
            .get_mut(&table_id)
            .ok_or(SchemaRefusal::UnknownTable { table_id })
    }
}

/// [`SchemaStore`] in memory, for tests and the simulator, with injected unavailability and
/// lost compare-and-swap races. Tables and elements are bounded by its capacities.
pub struct InMemoryMeta2SchemaStore {
    state: Mutex<StoreState>,
    max_tables: usize,
    max_elements: usize,
}

impl InMemoryMeta2SchemaStore {
    #[must_use]
    pub fn new(max_tables: usize, max_elements: usize) -> Self {
        Self {
            state: Mutex::new(StoreState::default()),
            max_tables,
            max_elements,
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, StoreState>, SchemaRefusal> {
        self.state
            .lock()
            .map_err(|_| SchemaRefusal::StoreUnavailable)
    }

    /// Creates an empty table at version 1.
    pub fn create_table(&self, table_id: u64) -> Result<TableSchema, SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        if let Some(record) = state.tables.get(&table_id) {
            return Ok(record.schema.clone());
        }
        if state.tables.len() >= self.max_tables {
            return Err(SchemaRefusal::TableCapacity {
                capacity: self.max_tables,
            });
        }
        let schema = TableSchema {
            table_id,
            version: 1,
            elements: Vec::new(),
            lease_horizon_hlc: 0,
            prior_lease_horizon_hlc: 0,
        };
        state.tables.insert(
            table_id,
            TableRecord {
                schema: schema.clone(),
                jobs: BTreeMap::new(),
            },
        );
        Ok(schema)
    }

    /// After the next `after_ops` operations succeed, the `ops` after them fail with
    /// [`SchemaRefusal::StoreUnavailable`]: a crash at a chosen point of a step.
    pub fn inject_unavailable(&self, after_ops: u64, ops: u64) -> Result<(), SchemaRefusal> {
        let mut state = self.lock()?;
        state.healthy_ops = after_ops;
        state.unavailable_ops = ops;
        Ok(())
    }

    /// The next `races` compare-and-swaps lose to a rival as if it had committed first.
    pub fn inject_lost_races(&self, races: u64) -> Result<(), SchemaRefusal> {
        self.lock()?.lost_races = races;
        Ok(())
    }
}

impl SchemaStore for InMemoryMeta2SchemaStore {
    fn load(&self, table_id: u64) -> Result<TableSchema, SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        Ok(state.table(table_id)?.schema.clone())
    }

    fn load_with_job(
        &self,
        table_id: u64,
        element_id: u64,
    ) -> Result<(TableSchema, Option<SchemaJob>), SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        let record = state.table(table_id)?;
        Ok((record.schema.clone(), record.jobs.get(&element_id).copied()))
    }

    fn grant_lease(
        &self,
        table_id: u64,
        now_latest_hlc: u64,
        term_ns: u64,
    ) -> Result<LeaseGrant, SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        let record = state.table(table_id)?;
        let expiry = now_latest_hlc
            .checked_add(term_ns)
            .filter(|expiry| *expiry != u64::MAX)
            .ok_or(SchemaRefusal::Overflow)?;
        record.schema.lease_horizon_hlc = record.schema.lease_horizon_hlc.max(expiry);
        Ok(LeaseGrant {
            lease: SchemaLease {
                table_id,
                version: record.schema.version,
                lease_expiry_hlc: expiry,
            },
            schema: record.schema.clone(),
        })
    }

    fn compare_and_advance(
        &self,
        table_id: u64,
        expected_version: u64,
        element_id: u64,
        job_id: u64,
        from: SchemaElementState,
        to: SchemaElementState,
    ) -> Result<TableSchema, SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        let lose = state.lost_races > 0;
        state.lost_races = state.lost_races.saturating_sub(1);
        let record = state.table(table_id)?;
        let found = record.schema.version;
        if lose || found != expected_version {
            return Err(SchemaRefusal::VersionConflict {
                table_id,
                expected: expected_version,
                found,
            });
        }
        let job = *record.job(element_id, job_id)?;
        let version = found.checked_add(1).ok_or(SchemaRefusal::Overflow)?;
        let element = record
            .schema
            .elements
            .iter_mut()
            .find(|e| e.element_id == element_id)
            .ok_or(SchemaRefusal::UnknownElement {
                table_id,
                element_id,
            })?;
        if next_phase(job.goal, element.state, job.cursor)?
            != (SchemaJobPhase::Advance { from, to })
        {
            return Err(SchemaRefusal::IllegalTransition {
                from: element.state,
                to,
            });
        }
        element.state = to;
        record.schema.version = version;
        record.schema.prior_lease_horizon_hlc = record
            .schema
            .prior_lease_horizon_hlc
            .max(record.schema.lease_horizon_hlc);
        record.schema.lease_horizon_hlc = 0;
        Ok(record.schema.clone())
    }

    fn begin_job(
        &self,
        table_id: u64,
        element_id: u64,
        kind: SchemaElementKind,
        goal: JobGoal,
    ) -> Result<SchemaJob, SchemaRefusal> {
        let max_elements = self.max_elements;
        let mut state = self.lock()?;
        state.take_fault()?;
        let job_id = state
            .last_job_id
            .checked_add(1)
            .ok_or(SchemaRefusal::Overflow)?;
        let record = state.table(table_id)?;
        if record.jobs.contains_key(&element_id) {
            return Err(SchemaRefusal::TransitionInFlight {
                table_id,
                element_id,
            });
        }
        let listed = record.schema.element(element_id).copied();
        match (goal, listed) {
            (JobGoal::Add, None) => {
                if record.schema.elements.len() >= max_elements {
                    return Err(SchemaRefusal::ElementCapacity {
                        table_id,
                        capacity: max_elements,
                    });
                }
                record.schema.elements.push(ElementSchema {
                    element_id,
                    kind,
                    state: SchemaElementState::Absent,
                });
            }
            (JobGoal::Drop, Some(e)) if e.kind != kind => {
                return Err(SchemaRefusal::ElementKindMismatch {
                    table_id,
                    element_id,
                    listed: e.kind,
                    requested: kind,
                });
            }
            (JobGoal::Drop, Some(e)) if e.state == SchemaElementState::Public => {}
            (JobGoal::Add, Some(e)) => {
                return Err(SchemaRefusal::IllegalTransition {
                    from: e.state,
                    to: SchemaElementState::DeleteOnly,
                });
            }
            (JobGoal::Drop, Some(e)) => {
                return Err(SchemaRefusal::IllegalTransition {
                    from: e.state,
                    to: SchemaElementState::WriteOnly,
                });
            }
            (JobGoal::Drop | JobGoal::Revert(_), None) => {
                return Err(SchemaRefusal::UnknownElement {
                    table_id,
                    element_id,
                });
            }
            (JobGoal::Revert(_), Some(e)) => {
                return Err(SchemaRefusal::IllegalTransition {
                    from: e.state,
                    to: SchemaElementState::DeleteOnly,
                });
            }
        }
        let job = SchemaJob {
            job_id,
            table_id,
            element_id,
            kind,
            goal,
            cursor: None,
        };
        record.jobs.insert(element_id, job);
        state.last_job_id = job_id;
        Ok(job)
    }

    fn job(&self, table_id: u64, element_id: u64) -> Result<Option<SchemaJob>, SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        Ok(state.table(table_id)?.jobs.get(&element_id).copied())
    }

    fn save_cursor(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        expected: Option<BackfillCursor>,
        next: BackfillCursor,
    ) -> Result<(), SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        let record = state.table(table_id)?;
        let found = record.schema.version;
        if found != expected_version {
            return Err(SchemaRefusal::VersionConflict {
                table_id,
                expected: expected_version,
                found,
            });
        }
        let current = record.schema.state_of(element_id);
        let job = record.job(element_id, job_id)?;
        if current != SchemaElementState::WriteOnly {
            return Err(SchemaRefusal::NotWriteOnly {
                table_id,
                element_id,
                state: current,
            });
        }
        if job.cursor != expected || job.goal != JobGoal::Add {
            return Err(SchemaRefusal::CursorConflict {
                table_id,
                element_id,
            });
        }
        job.cursor = Some(next);
        Ok(())
    }

    fn revert_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        reason: RevertReason,
    ) -> Result<SchemaJob, SchemaRefusal> {
        let mut state = self.lock()?;
        state.take_fault()?;
        let record = state.table(table_id)?;
        let current = record.schema.state_of(element_id);
        let job = record.job(element_id, job_id)?;
        match job.goal {
            JobGoal::Add if current != SchemaElementState::Public => {
                job.goal = JobGoal::Revert(reason);
                Ok(*job)
            }
            JobGoal::Revert(_) => Ok(*job),
            JobGoal::Add | JobGoal::Drop => Err(SchemaRefusal::IllegalTransition {
                from: current,
                to: SchemaElementState::DeleteOnly,
            }),
        }
    }

    fn finish_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        state: SchemaElementState,
    ) -> Result<(), SchemaRefusal> {
        let mut store = self.lock()?;
        store.take_fault()?;
        let record = store.table(table_id)?;
        let found = record.schema.version;
        if found != expected_version {
            return Err(SchemaRefusal::VersionConflict {
                table_id,
                expected: expected_version,
                found,
            });
        }
        let job = *record.job(element_id, job_id)?;
        let current = record.schema.state_of(element_id);
        if current != state
            || next_phase(job.goal, current, job.cursor)? != SchemaJobPhase::Finish(state)
        {
            return Err(SchemaRefusal::IllegalTransition {
                from: current,
                to: state,
            });
        }
        record.jobs.remove(&element_id);
        if current == SchemaElementState::Absent {
            record
                .schema
                .elements
                .retain(|e| e.element_id != element_id);
        }
        Ok(())
    }
}

/// What one [`SchemaCoordinator::step`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    Advanced {
        version: u64,
        from: SchemaElementState,
        to: SchemaElementState,
    },
    /// Leases on the version before the current one may still be held: step again once the
    /// coordinator clock's `earliest` is past this.
    WaitForLeases {
        earliest_after_hlc: u64,
    },
    BackfillStarted {
        snapshot_hlc: u64,
    },
    Backfilled {
        rows: u64,
        installed: u64,
        skipped_newer: u64,
    },
    /// The foreground needed the time.
    Paused,
    /// Backfill found a violating row; the job now reverts to `Absent`.
    Reverting {
        primary_key: u64,
    },
    Finished {
        state: SchemaElementState,
        purged_entries: u64,
    },
}

/// What a backfill step works on: the table and element storage, the pacer, the foreground's
/// load and a reused row buffer.
pub struct BackfillContext<'a, T: BackfillTarget + ?Sized> {
    pub target: &'a mut T,
    pub pace: &'a BackfillPaceBudget,
    pub pressure: ForegroundPressure,
    pub scratch: &'a mut Vec<SnapshotRow>,
}

/// Where the coordinator's clock stands against the lease horizon of the version before the
/// current one.
enum LeaseWait {
    /// `earliest` is past it: no node can still use that version.
    Passed {
        earliest_ns: u64,
    },
    Held(StepOutcome),
}

/// Drives schema jobs one step at a time; holds nothing but the store.
pub struct SchemaCoordinator<'s, S: SchemaStore + ?Sized> {
    store: &'s S,
}

impl<'s, S: SchemaStore + ?Sized> SchemaCoordinator<'s, S> {
    #[must_use]
    pub const fn new(store: &'s S) -> Self {
        Self { store }
    }

    /// `ALTER TABLE ADD COLUMN`, `CREATE [UNIQUE] INDEX` or `ADD CONSTRAINT ... CHECK`.
    pub fn add(
        &self,
        table_id: u64,
        element_id: u64,
        kind: SchemaElementKind,
    ) -> Result<SchemaJob, SchemaRefusal> {
        self.store
            .begin_job(table_id, element_id, kind, JobGoal::Add)
    }

    /// `DROP COLUMN`, `DROP INDEX` or `DROP CONSTRAINT` of a public element, of the kind the
    /// table's descriptor lists it as.
    pub fn drop_element(&self, table_id: u64, element_id: u64) -> Result<SchemaJob, SchemaRefusal> {
        let kind = self
            .store
            .load(table_id)?
            .element(element_id)
            .ok_or(SchemaRefusal::UnknownElement {
                table_id,
                element_id,
            })?
            .kind;
        self.store
            .begin_job(table_id, element_id, kind, JobGoal::Drop)
    }

    /// `CANCEL` of the element's add in flight, if not yet public: it reverses to `Absent`
    /// through `DeleteOnly`.
    pub fn cancel(&self, table_id: u64, element_id: u64) -> Result<SchemaJob, SchemaRefusal> {
        let job = self
            .store
            .job(table_id, element_id)?
            .ok_or(SchemaRefusal::NoJob {
                table_id,
                element_id,
            })?;
        self.store
            .revert_job(table_id, element_id, job.job_id, RevertReason::Cancelled)
    }

    /// The lease wait, on one clock reading.
    fn lease_wait<C: LeaseClock + ?Sized>(
        clock: &C,
        schema: &TableSchema,
    ) -> Result<LeaseWait, SchemaRefusal> {
        let now = clock.reading()?;
        if now.earliest_ns > schema.prior_lease_horizon_hlc {
            return Ok(LeaseWait::Passed {
                earliest_ns: now.earliest_ns,
            });
        }
        Ok(LeaseWait::Held(StepOutcome::WaitForLeases {
            earliest_after_hlc: schema.prior_lease_horizon_hlc,
        }))
    }

    /// One step of the element's job.
    pub fn step<C: LeaseClock + ?Sized, T: BackfillTarget + ?Sized>(
        &self,
        table_id: u64,
        element_id: u64,
        clock: &C,
        backfill: BackfillContext<'_, T>,
    ) -> Result<StepOutcome, SchemaRefusal> {
        let (schema, job) = self.store.load_with_job(table_id, element_id)?;
        let job = job.ok_or(SchemaRefusal::NoJob {
            table_id,
            element_id,
        })?;
        let fence = |phase| StorageFence {
            job_id: job.job_id,
            phase,
        };
        match next_phase(job.goal, schema.state_of(element_id), job.cursor)? {
            SchemaJobPhase::Advance { from, to } => {
                if let LeaseWait::Held(wait) = Self::lease_wait(clock, &schema)? {
                    return Ok(wait);
                }
                if (from, to)
                    == (
                        SchemaElementState::DeleteOnly,
                        SchemaElementState::WriteOnly,
                    )
                {
                    backfill.target.fence(fence(StoragePhase::Backfill))?;
                }
                let next = self.store.compare_and_advance(
                    table_id,
                    schema.version,
                    element_id,
                    job.job_id,
                    from,
                    to,
                )?;
                Ok(StepOutcome::Advanced {
                    version: next.version,
                    from,
                    to,
                })
            }
            SchemaJobPhase::StartBackfill => {
                let earliest_ns = match Self::lease_wait(clock, &schema)? {
                    LeaseWait::Passed { earliest_ns } => earliest_ns,
                    LeaseWait::Held(wait) => return Ok(wait),
                };
                let snapshot_hlc = backfill
                    .target
                    .close_snapshot(earliest_ns, fence(StoragePhase::Backfill))?;
                self.store.save_cursor(
                    table_id,
                    element_id,
                    job.job_id,
                    schema.version,
                    None,
                    BackfillCursor::start(snapshot_hlc),
                )?;
                Ok(StepOutcome::BackfillStarted { snapshot_hlc })
            }
            SchemaJobPhase::Backfill(cursor) => {
                match run_batch(
                    backfill.target,
                    backfill.pace,
                    backfill.pressure,
                    backfill.scratch,
                    cursor,
                    job.job_id,
                )? {
                    BatchResult::Paused => Ok(StepOutcome::Paused),
                    BatchResult::Advanced {
                        cursor: next,
                        installed,
                        already_present,
                        skipped_newer,
                    } => {
                        self.store.save_cursor(
                            table_id,
                            element_id,
                            job.job_id,
                            schema.version,
                            Some(cursor),
                            next,
                        )?;
                        let rows = installed
                            .checked_add(already_present)
                            .and_then(|r| r.checked_add(skipped_newer))
                            .ok_or(SchemaRefusal::Overflow)?;
                        Ok(StepOutcome::Backfilled {
                            rows,
                            installed,
                            skipped_newer,
                        })
                    }
                    BatchResult::Violation { primary_key } => {
                        self.store.revert_job(
                            table_id,
                            element_id,
                            job.job_id,
                            RevertReason::ConstraintViolation { primary_key },
                        )?;
                        Ok(StepOutcome::Reverting { primary_key })
                    }
                }
            }
            SchemaJobPhase::Finish(state) => {
                let purged_entries = match state {
                    SchemaElementState::Absent => {
                        if let LeaseWait::Held(wait) = Self::lease_wait(clock, &schema)? {
                            return Ok(wait);
                        }
                        backfill.target.purge(fence(StoragePhase::Purge))?
                    }
                    SchemaElementState::Public => {
                        backfill.target.fence(fence(StoragePhase::Closed))?;
                        0
                    }
                    SchemaElementState::DeleteOnly | SchemaElementState::WriteOnly => 0,
                };
                self.store
                    .finish_job(table_id, element_id, job.job_id, schema.version, state)?;
                Ok(StepOutcome::Finished {
                    state,
                    purged_entries,
                })
            }
        }
    }
}

/// Which SQL dialect's catalog an element is described in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaDialect {
    Sqlite,
    Postgres,
}

/// What one write does to an element's entry for the row it touches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElementOp {
    Nothing,
    /// Remove the entry for the row's old value.
    RemoveOld,
    /// Write the entry for the row's new value, replacing the old one.
    PutNew,
}

/// What `INSERT`, `UPDATE` and `DELETE` do to an element in one state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WritePlan {
    pub insert: ElementOp,
    pub update: ElementOp,
    pub delete: ElementOp,
    /// Writes are checked against the element's constraint (a unique index or check).
    pub enforce: bool,
}

/// How the element appears in the dialect's catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogRow {
    /// SQLite plans only from `sqlite_schema`, so an element is listed there only when public.
    Sqlite { in_sqlite_schema: bool },
    /// `pg_index`'s flags as `CREATE`/`DROP INDEX CONCURRENTLY` set them (PostgreSQL 19,
    /// `src/include/catalog/pg_index.h`, `index_set_state_flags` in `catalog/index.c`).
    PostgresIndex {
        indislive: bool,
        indisready: bool,
        indisvalid: bool,
    },
    /// A `NOT VALID` check is enforced on new rows; `VALIDATE CONSTRAINT` sets `convalidated`
    /// (`pg_constraint.h`).
    PostgresCheck { enforced: bool, convalidated: bool },
    /// A column not yet public is hidden from SQL as a dropped attribute is (`pg_attribute.h`).
    PostgresColumn { attisdropped: bool },
}

/// What readers and the catalog see of an element in one state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadPlan {
    pub readable: bool,
    pub catalog: CatalogRow,
}

/// The writes' plan for an element in `state`; the same in both dialects.
#[must_use]
pub const fn write_plan(kind: SchemaElementKind, state: SchemaElementState) -> WritePlan {
    let constrains = matches!(
        kind,
        SchemaElementKind::UniqueIndex | SchemaElementKind::CheckConstraint
    );
    match state {
        SchemaElementState::Absent => WritePlan {
            insert: ElementOp::Nothing,
            update: ElementOp::Nothing,
            delete: ElementOp::Nothing,
            enforce: false,
        },
        SchemaElementState::DeleteOnly => WritePlan {
            insert: ElementOp::Nothing,
            update: ElementOp::RemoveOld,
            delete: ElementOp::RemoveOld,
            enforce: false,
        },
        SchemaElementState::WriteOnly | SchemaElementState::Public => WritePlan {
            insert: ElementOp::PutNew,
            update: ElementOp::PutNew,
            delete: ElementOp::RemoveOld,
            enforce: constrains,
        },
    }
}

/// The readers' plan and catalog row for an element in `state` under `dialect`.
#[must_use]
pub const fn read_plan(
    dialect: SchemaDialect,
    kind: SchemaElementKind,
    state: SchemaElementState,
) -> ReadPlan {
    let public = matches!(state, SchemaElementState::Public);
    let maintained = matches!(
        state,
        SchemaElementState::WriteOnly | SchemaElementState::Public
    );
    let catalog = match (dialect, kind) {
        (SchemaDialect::Sqlite, _) => CatalogRow::Sqlite {
            in_sqlite_schema: public,
        },
        (SchemaDialect::Postgres, SchemaElementKind::Index | SchemaElementKind::UniqueIndex) => {
            CatalogRow::PostgresIndex {
                indislive: !matches!(state, SchemaElementState::Absent),
                indisready: maintained,
                indisvalid: public,
            }
        }
        (SchemaDialect::Postgres, SchemaElementKind::CheckConstraint) => {
            CatalogRow::PostgresCheck {
                enforced: maintained,
                convalidated: public,
            }
        }
        (SchemaDialect::Postgres, SchemaElementKind::Column) => CatalogRow::PostgresColumn {
            attisdropped: !public,
        },
    };
    ReadPlan {
        readable: public,
        catalog,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use SchemaElementState::{Absent, DeleteOnly, Public, WriteOnly};

    fn advance(from: SchemaElementState, to: SchemaElementState) -> SchemaJobPhase {
        SchemaJobPhase::Advance { from, to }
    }

    /// Every (goal, state) pair: adds and drops walk one step at a time, a revert never skips
    /// `DeleteOnly`, and a revert of a public element is refused.
    #[test]
    fn next_phase_walks_each_trajectory_one_adjacent_step_at_a_time() {
        let done = BackfillCursor {
            snapshot_hlc: 5,
            resume: crate::schema_f1::backfill::BackfillResume::Done,
        };
        let midway = BackfillCursor {
            snapshot_hlc: 5,
            resume: crate::schema_f1::backfill::BackfillResume::After(9),
        };
        let cancel = JobGoal::Revert(RevertReason::Cancelled);
        let cases = [
            (JobGoal::Add, Absent, None, Ok(advance(Absent, DeleteOnly))),
            (
                JobGoal::Add,
                DeleteOnly,
                None,
                Ok(advance(DeleteOnly, WriteOnly)),
            ),
            (
                JobGoal::Add,
                WriteOnly,
                None,
                Ok(SchemaJobPhase::StartBackfill),
            ),
            (
                JobGoal::Add,
                WriteOnly,
                Some(midway),
                Ok(SchemaJobPhase::Backfill(midway)),
            ),
            (
                JobGoal::Add,
                WriteOnly,
                Some(done),
                Ok(advance(WriteOnly, Public)),
            ),
            (
                JobGoal::Add,
                Public,
                Some(done),
                Ok(SchemaJobPhase::Finish(Public)),
            ),
            (JobGoal::Drop, Public, None, Ok(advance(Public, WriteOnly))),
            (
                JobGoal::Drop,
                WriteOnly,
                None,
                Ok(advance(WriteOnly, DeleteOnly)),
            ),
            (
                JobGoal::Drop,
                DeleteOnly,
                None,
                Ok(advance(DeleteOnly, Absent)),
            ),
            (
                JobGoal::Drop,
                Absent,
                None,
                Ok(SchemaJobPhase::Finish(Absent)),
            ),
            (
                cancel,
                WriteOnly,
                Some(midway),
                Ok(advance(WriteOnly, DeleteOnly)),
            ),
            (cancel, DeleteOnly, None, Ok(advance(DeleteOnly, Absent))),
            (cancel, Absent, None, Ok(SchemaJobPhase::Finish(Absent))),
            (
                cancel,
                Public,
                None,
                Err(SchemaRefusal::IllegalTransition {
                    from: Public,
                    to: DeleteOnly,
                }),
            ),
        ];
        for (goal, state, cursor, expected) in cases {
            assert_eq!(
                next_phase(goal, state, cursor),
                expected,
                "{goal:?} {state:?}"
            );
        }
    }

    /// The store refuses a skipped state, a stale version and a second job on one element.
    #[test]
    fn the_store_refuses_skips_stale_versions_and_a_second_job() {
        let store = InMemoryMeta2SchemaStore::new(1, 2);
        store.create_table(1).unwrap();
        let job = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Add)
            .unwrap();
        assert_eq!(
            store.begin_job(1, 9, SchemaElementKind::Index, JobGoal::Add),
            Err(SchemaRefusal::TransitionInFlight {
                table_id: 1,
                element_id: 9
            })
        );
        assert_eq!(
            store.compare_and_advance(1, 1, 9, job.job_id, Absent, WriteOnly),
            Err(SchemaRefusal::IllegalTransition {
                from: Absent,
                to: WriteOnly
            })
        );
        let grant = store.grant_lease(1, 100, 50).unwrap();
        assert_eq!(grant.lease.lease_expiry_hlc, 150);
        let next = store
            .compare_and_advance(1, 1, 9, job.job_id, Absent, DeleteOnly)
            .unwrap();
        assert_eq!((next.version, next.prior_lease_horizon_hlc), (2, 150));
        assert_eq!(
            store.compare_and_advance(1, 1, 9, job.job_id, DeleteOnly, WriteOnly),
            Err(SchemaRefusal::VersionConflict {
                table_id: 1,
                expected: 1,
                found: 2
            })
        );
        assert_eq!(
            store.create_table(2),
            Err(SchemaRefusal::TableCapacity { capacity: 1 })
        );
    }

    /// `u64::MAX` is no expiry a lease can be granted: a grant reaching it is refused.
    #[test]
    fn a_grant_whose_expiry_reaches_u64_max_is_refused() {
        let store = InMemoryMeta2SchemaStore::new(1, 1);
        store.create_table(1).unwrap();
        assert_eq!(
            store.grant_lease(1, u64::MAX - 5, 5).map(|g| g.lease),
            Err(SchemaRefusal::Overflow)
        );
        assert_eq!(
            store
                .grant_lease(1, u64::MAX - 6, 5)
                .map(|g| g.lease.lease_expiry_hlc),
            Ok(u64::MAX - 1)
        );
    }

    /// Counterexample A: a backfill that hasn't finished never lets the element go public, and
    /// a `CANCEL` committed between a coordinator's read of `WriteOnly -> Public` and its commit
    /// wins: the stale step is refused and the element stays `WriteOnly` for the revert.
    #[test]
    fn neither_an_unfinished_backfill_nor_a_cancelled_add_goes_public() {
        let store = InMemoryMeta2SchemaStore::new(1, 1);
        store.create_table(1).unwrap();
        let job = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Add)
            .unwrap();
        store
            .compare_and_advance(1, 1, 9, job.job_id, Absent, DeleteOnly)
            .unwrap();
        store
            .compare_and_advance(1, 2, 9, job.job_id, DeleteOnly, WriteOnly)
            .unwrap();
        let refused = Err(SchemaRefusal::IllegalTransition {
            from: WriteOnly,
            to: Public,
        });
        assert_eq!(
            store.compare_and_advance(1, 3, 9, job.job_id, WriteOnly, Public),
            refused
        );
        let start = BackfillCursor::start(5);
        store.save_cursor(1, 9, job.job_id, 3, None, start).unwrap();
        let done = BackfillCursor {
            snapshot_hlc: 5,
            resume: crate::schema_f1::backfill::BackfillResume::Done,
        };
        store
            .save_cursor(1, 9, job.job_id, 3, Some(start), done)
            .unwrap();
        store
            .revert_job(1, 9, job.job_id, RevertReason::Cancelled)
            .unwrap();
        assert_eq!(
            store.compare_and_advance(1, 3, 9, job.job_id, WriteOnly, Public),
            refused
        );
        assert_eq!(store.load(1).unwrap().state_of(9), WriteOnly);
    }

    /// Counterexample B: a coordinator's late `finish_job` of a job another coordinator already
    /// ended never ends the element's next job.
    #[test]
    fn a_late_finish_of_an_ended_job_never_ends_the_next_one() {
        let store = InMemoryMeta2SchemaStore::new(1, 1);
        store.create_table(1).unwrap();
        let add = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Add)
            .unwrap();
        store
            .compare_and_advance(1, 1, 9, add.job_id, Absent, DeleteOnly)
            .unwrap();
        store
            .compare_and_advance(1, 2, 9, add.job_id, DeleteOnly, WriteOnly)
            .unwrap();
        let start = BackfillCursor::start(5);
        store.save_cursor(1, 9, add.job_id, 3, None, start).unwrap();
        let done = BackfillCursor {
            snapshot_hlc: 5,
            resume: crate::schema_f1::backfill::BackfillResume::Done,
        };
        store
            .save_cursor(1, 9, add.job_id, 3, Some(start), done)
            .unwrap();
        store
            .compare_and_advance(1, 3, 9, add.job_id, WriteOnly, Public)
            .unwrap();
        store.finish_job(1, 9, add.job_id, 4, Public).unwrap();
        let drop = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Drop)
            .unwrap();
        assert_eq!(
            store.finish_job(1, 9, add.job_id, 4, Public),
            Err(SchemaRefusal::JobFenced {
                job_id: add.job_id,
                current: drop.job_id
            })
        );
        assert_eq!(store.job(1, 9).unwrap(), Some(drop));
    }

    /// Element 9 of table 1, added as an index and public, by direct store commits.
    fn public_index(store: &InMemoryMeta2SchemaStore) {
        let add = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Add)
            .unwrap();
        store
            .compare_and_advance(1, 1, 9, add.job_id, Absent, DeleteOnly)
            .unwrap();
        store
            .compare_and_advance(1, 2, 9, add.job_id, DeleteOnly, WriteOnly)
            .unwrap();
        let start = BackfillCursor::start(5);
        store.save_cursor(1, 9, add.job_id, 3, None, start).unwrap();
        let done = BackfillCursor {
            snapshot_hlc: 5,
            resume: crate::schema_f1::backfill::BackfillResume::Done,
        };
        store
            .save_cursor(1, 9, add.job_id, 3, Some(start), done)
            .unwrap();
        store
            .compare_and_advance(1, 3, 9, add.job_id, WriteOnly, Public)
            .unwrap();
        store.finish_job(1, 9, add.job_id, 4, Public).unwrap();
    }

    /// A drop names the element as the kind the table lists: dropping index 9 as a column is
    /// refused and opens no job (REV-P14-6-F1-SCHEMA-R2 P3).
    #[test]
    fn a_drop_naming_another_kind_is_refused_and_opens_no_job() {
        let store = InMemoryMeta2SchemaStore::new(1, 1);
        store.create_table(1).unwrap();
        public_index(&store);
        assert_eq!(
            store.begin_job(1, 9, SchemaElementKind::Column, JobGoal::Drop),
            Err(SchemaRefusal::ElementKindMismatch {
                table_id: 1,
                element_id: 9,
                listed: SchemaElementKind::Index,
                requested: SchemaElementKind::Column,
            })
        );
        assert_eq!(store.job(1, 9), Ok(None));
        let drop = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Drop)
            .unwrap();
        assert_eq!(
            (drop.kind, drop.goal),
            (SchemaElementKind::Index, JobGoal::Drop)
        );
    }

    /// A backfill cursor is saved only while the element is `WriteOnly` at the version the step
    /// read (REV-P14-6-F1-SCHEMA-R2 P0).
    #[test]
    fn a_cursor_is_saved_only_while_write_only_at_the_version_read() {
        let store = InMemoryMeta2SchemaStore::new(1, 1);
        store.create_table(1).unwrap();
        let job = store
            .begin_job(1, 9, SchemaElementKind::Index, JobGoal::Add)
            .unwrap();
        let start = BackfillCursor::start(5);
        assert_eq!(
            store.save_cursor(1, 9, job.job_id, 1, None, start),
            Err(SchemaRefusal::NotWriteOnly {
                table_id: 1,
                element_id: 9,
                state: Absent
            })
        );
        assert_eq!(store.job(1, 9).unwrap().map(|j| j.cursor), Some(None));
        store
            .compare_and_advance(1, 1, 9, job.job_id, Absent, DeleteOnly)
            .unwrap();
        store
            .compare_and_advance(1, 2, 9, job.job_id, DeleteOnly, WriteOnly)
            .unwrap();
        assert_eq!(
            store.save_cursor(1, 9, job.job_id, 2, None, start),
            Err(SchemaRefusal::VersionConflict {
                table_id: 1,
                expected: 2,
                found: 3
            })
        );
        assert_eq!(store.job(1, 9).unwrap().map(|j| j.cursor), Some(None));
        store.save_cursor(1, 9, job.job_id, 3, None, start).unwrap();
        assert_eq!(
            store.job(1, 9).unwrap().map(|j| j.cursor),
            Some(Some(start))
        );
    }

    /// Writes remove before they add, and a public element is the only readable one, in both
    /// dialects' catalogs.
    #[test]
    fn plans_follow_the_four_states_in_both_dialects() {
        let delete_only = write_plan(SchemaElementKind::Index, DeleteOnly);
        assert_eq!(
            (delete_only.insert, delete_only.update, delete_only.delete),
            (
                ElementOp::Nothing,
                ElementOp::RemoveOld,
                ElementOp::RemoveOld
            )
        );
        let unique = write_plan(SchemaElementKind::UniqueIndex, WriteOnly);
        assert_eq!((unique.insert, unique.enforce), (ElementOp::PutNew, true));
        assert!(!write_plan(SchemaElementKind::UniqueIndex, DeleteOnly).enforce);
        for state in [Absent, DeleteOnly, WriteOnly] {
            assert!(!read_plan(SchemaDialect::Sqlite, SchemaElementKind::Index, state).readable);
        }
        assert_eq!(
            read_plan(SchemaDialect::Postgres, SchemaElementKind::Index, WriteOnly).catalog,
            CatalogRow::PostgresIndex {
                indislive: true,
                indisready: true,
                indisvalid: false
            }
        );
        assert_eq!(
            read_plan(SchemaDialect::Sqlite, SchemaElementKind::Index, Public).catalog,
            CatalogRow::Sqlite {
                in_sqlite_schema: true
            }
        );
        assert_eq!(
            read_plan(
                SchemaDialect::Postgres,
                SchemaElementKind::CheckConstraint,
                WriteOnly
            )
            .catalog,
            CatalogRow::PostgresCheck {
                enforced: true,
                convalidated: false
            }
        );
    }
}
