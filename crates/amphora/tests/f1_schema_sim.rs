//! Online, asynchronous schema change (docs/design/DISTRIBUTED.md, item 14.6; S14.6.1 to S14.6.3
//! and its acceptance criteria) on a simulated cluster: gateways with skewed
//! `SimulatedBoundedClock`s execute writes on an MVCC table while the coordinator adds and drops
//! indexes, unique indexes, columns and checks under partitions, late lease grants, clock
//! disruption, store faults, lost races, crashes and cancels. Independent oracles check every
//! tick: at most two adjacent versions in use, no orphaned or resurrected entry, no missing entry
//! and no broken constraint while public, and nothing leaked once an element is gone.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::ops::Bound;

use amphora::replication::bounded_clock::{LocalHlcClock, SimulatedBoundedClock};
use amphora::schema_f1::{
    BackfillContext, BackfillCursor, BackfillPaceBudget, BackfillResume, BackfillTarget, ElementOp,
    ForegroundPressure, InMemoryMeta2SchemaStore, InstallOutcome, JobGoal, LeaseClock, LeaseGrant,
    LeaseInstall, RevertReason, ScanEnd, SchemaCoordinator, SchemaElementKind, SchemaElementState,
    SchemaJob, SchemaLease, SchemaLeaseCache, SchemaRefusal, SchemaStore, SnapshotRow, StepOutcome,
    StorageFence, StoragePhase, TableSchema, write_plan,
};

const TABLE: u64 = 1;
const ELEMENT: u64 = 7;
/// The simulated lease term, in simulated nanoseconds.
const TERM: u64 = 1_000_000;
/// The simulated clock daemon's own lease: longer than any run, so no read is widened by a gap.
const SHM_LEASE: u64 = 1 << 50;
/// The simulated cost of backfilling one row.
const ROW_COST_NS: u64 = 1_000;
const START_NS: u64 = 1 << 40;
const KEYS: u64 = 64;
const VALUES: u64 = 4_096;
/// A check constraint `value < CHECK_LIMIT`: about one row in 64 breaks it.
const CHECK_LIMIT: u64 = VALUES - VALUES / 64;

/// A test's own generator (xorshift64*, Vigna 2016).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    fn chance(&mut self, one_in: u64) -> bool {
        self.below(one_in) == 0
    }
}

/// The table (every row version by primary key) and the element's entries by primary key
/// (`None` is a removed entry), each stamped with its commit timestamp.
#[derive(Default)]
struct World {
    rows: BTreeMap<u64, Vec<(u64, Option<u64>)>>,
    last_commit_hlc: u64,
    entries: BTreeMap<u64, (Option<u64>, u64)>,
    kind: Option<SchemaElementKind>,
    /// The largest fence the element's storage has taken.
    fenced_at: Option<StorageFence>,
}

impl World {
    fn admit(&mut self, fence: StorageFence) -> Result<(), SchemaRefusal> {
        if let Some(current) = self.fenced_at
            && fence < current
        {
            return Err(SchemaRefusal::StorageFenced { fence, current });
        }
        self.fenced_at = Some(fence);
        Ok(())
    }

    fn latest(&self, pk: u64) -> Option<u64> {
        self.rows
            .get(&pk)
            .and_then(|v| v.last())
            .and_then(|(_, value)| *value)
    }

    fn visible_at(&self, pk: u64, snapshot: u64) -> Option<(u64, u64)> {
        let (hlc, value) = self
            .rows
            .get(&pk)?
            .iter()
            .rev()
            .find(|(h, _)| *h <= snapshot)?;
        value.map(|v| (v, *hlc))
    }

    fn holder_of(&self, key: u64, except: u64) -> Option<u64> {
        self.entries
            .iter()
            .find(|(pk, (k, _))| **pk != except && *k == Some(key))
            .map(|(pk, _)| *pk)
    }

    fn breaks(&self, kind: SchemaElementKind, pk: u64, value: u64) -> bool {
        match kind {
            SchemaElementKind::UniqueIndex => self.holder_of(value, pk).is_some(),
            SchemaElementKind::CheckConstraint => value >= CHECK_LIMIT,
            SchemaElementKind::Index | SchemaElementKind::Column => false,
        }
    }

    fn commit(&mut self, proposed: u64) -> u64 {
        let ts = proposed.max(self.last_commit_hlc + 1);
        self.last_commit_hlc = ts;
        ts
    }

    fn live(&self) -> Vec<(u64, u64)> {
        self.rows
            .keys()
            .filter_map(|pk| self.latest(*pk).map(|v| (*pk, v)))
            .collect()
    }
}

impl BackfillTarget for World {
    fn fence(&mut self, fence: StorageFence) -> Result<(), SchemaRefusal> {
        self.admit(fence)
    }

    fn close_snapshot(
        &mut self,
        at_least_hlc: u64,
        fence: StorageFence,
    ) -> Result<u64, SchemaRefusal> {
        self.admit(fence)?;
        self.last_commit_hlc = self.last_commit_hlc.max(at_least_hlc);
        Ok(self.last_commit_hlc)
    }

    fn scan_visible(
        &self,
        resume: BackfillResume,
        snapshot_hlc: u64,
        limit: usize,
        out: &mut Vec<SnapshotRow>,
    ) -> Result<ScanEnd, SchemaRefusal> {
        let from = match resume {
            BackfillResume::Start => Bound::Unbounded,
            BackfillResume::After(pk) => Bound::Excluded(pk),
            BackfillResume::Done => return Ok(ScanEnd::Exhausted),
        };
        for pk in self.rows.range((from, Bound::Unbounded)).map(|(pk, _)| *pk) {
            if let Some((value, row_hlc)) = self.visible_at(pk, snapshot_hlc) {
                if out.len() == limit {
                    return Ok(ScanEnd::More);
                }
                out.push(SnapshotRow {
                    primary_key: pk,
                    value,
                    row_hlc,
                });
            }
        }
        Ok(ScanEnd::Exhausted)
    }

    fn install_unless_newer(
        &mut self,
        row: SnapshotRow,
        guard_hlc: u64,
        fence: StorageFence,
    ) -> Result<InstallOutcome, SchemaRefusal> {
        self.admit(fence)?;
        if let Some((key, hlc)) = self.entries.get(&row.primary_key) {
            if *hlc > guard_hlc {
                return Ok(InstallOutcome::SkippedNewer);
            }
            if *hlc == row.row_hlc && *key == Some(row.value) {
                return Ok(InstallOutcome::AlreadyPresent);
            }
        }
        if let Some(kind) = self.kind
            && self.breaks(kind, row.primary_key, row.value)
        {
            return Ok(InstallOutcome::Violates);
        }
        self.entries
            .insert(row.primary_key, (Some(row.value), row.row_hlc));
        Ok(InstallOutcome::Installed)
    }

    fn purge(&mut self, fence: StorageFence) -> Result<u64, SchemaRefusal> {
        self.admit(fence)?;
        let purged = u64::try_from(self.entries.len()).unwrap();
        self.entries.clear();
        Ok(purged)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Insert(u64, u64),
    Update(u64, u64),
    Delete(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refused {
    Schema(SchemaRefusal),
    Constraint,
    NoSuchRow,
    RowExists,
}

struct Gateway {
    clock: SimulatedBoundedClock,
    leases: SchemaLeaseCache,
    schema: Option<amphora::schema_f1::TableSchema>,
    partitioned: bool,
    late: Vec<(u64, LeaseGrant)>,
}

/// A clock whose interval holds true time `true_ns`: `offset` within half its uncertainty.
fn clock(true_ns: u64, offset: i64, uncertainty: u64) -> SimulatedBoundedClock {
    SimulatedBoundedClock::new(
        true_ns.checked_add_signed(offset).unwrap(),
        uncertainty,
        SHM_LEASE,
    )
    .unwrap()
}

impl Gateway {
    fn new(true_ns: u64, offset: i64, uncertainty: u64) -> Self {
        Self {
            clock: clock(true_ns, offset, uncertainty),
            leases: SchemaLeaseCache::new(NonZeroUsize::new(4).unwrap()),
            schema: None,
            partitioned: false,
            late: Vec::new(),
        }
    }

    fn deliver(&mut self, grant: LeaseGrant) -> LeaseInstall {
        let outcome = self.leases.install(grant.lease).unwrap();
        if outcome == LeaseInstall::Installed {
            self.schema = Some(grant.schema);
        }
        outcome
    }

    fn grant(&self, store: &InMemoryMeta2SchemaStore) -> Result<LeaseGrant, SchemaRefusal> {
        let now = self.clock.reading()?;
        store.grant_lease(TABLE, now.latest_ns, TERM)
    }

    /// The version this gateway may execute on now, if any.
    fn usable_version(&self) -> Option<u64> {
        self.leases
            .check(TABLE, &self.clock)
            .ok()
            .map(|l| l.version)
    }

    fn lease(&self) -> Option<SchemaLease> {
        self.leases.lease(TABLE).ok()
    }

    /// One autocommit statement: the lease is checked at begin and at the commit timestamp.
    fn execute(&self, world: &mut World, op: Op) -> Result<u64, Refused> {
        let lease = self
            .leases
            .check(TABLE, &self.clock)
            .map_err(Refused::Schema)?;
        let schema = self.schema.as_ref().unwrap();
        assert_eq!(
            schema.version, lease.version,
            "a gateway's schema is its lease's"
        );
        let (kind, state) = schema.element(ELEMENT).map_or(
            (SchemaElementKind::Index, SchemaElementState::Absent),
            |e| (e.kind, e.state),
        );
        let plan = write_plan(kind, state);
        let (pk, value, element_op) = match op {
            Op::Insert(pk, v) if world.latest(pk).is_none() => (pk, Some(v), plan.insert),
            Op::Insert(..) => return Err(Refused::RowExists),
            Op::Update(pk, v) if world.latest(pk).is_some() => (pk, Some(v), plan.update),
            Op::Delete(pk) if world.latest(pk).is_some() => (pk, None, plan.delete),
            Op::Update(..) | Op::Delete(_) => return Err(Refused::NoSuchRow),
        };
        if plan.enforce
            && let Some(v) = value
            && world.breaks(kind, pk, v)
        {
            return Err(Refused::Constraint);
        }
        let now = self.clock.reading().map_err(Refused::Schema)?;
        let commit = world.commit(now.latest_ns);
        lease.assert_valid(commit).map_err(Refused::Schema)?;
        world.rows.entry(pk).or_default().push((commit, value));
        match element_op {
            ElementOp::PutNew => {
                world.entries.insert(pk, (value, commit));
            }
            ElementOp::RemoveOld => {
                world.entries.insert(pk, (None, commit));
            }
            ElementOp::Nothing => {}
        }
        Ok(commit)
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Stats {
    span_breaks: u64,
    orphans: u64,
    resurrected: u64,
    missing: u64,
    violations: u64,
    leaked: u64,
    committed: u64,
    lease_refusals: u64,
    disrupted_refusals: u64,
    kept_newer: u64,
    advanced: u64,
    publics: u64,
    absents: u64,
    reverts: u64,
    cancels: u64,
    installed: u64,
    rerun_rows: u64,
    skipped_newer: u64,
    paused: u64,
    waits: u64,
    store_faults: u64,
    coordinator_disrupted: u64,
    public_checks: u64,
}

struct Sim {
    rng: Rng,
    tick: u64,
    store: InMemoryMeta2SchemaStore,
    world: World,
    gateways: Vec<Gateway>,
    coordinators: Vec<SimulatedBoundedClock>,
    pace: BackfillPaceBudget,
    scratch: Vec<SnapshotRow>,
    stats: Stats,
    trail: Vec<(SchemaElementState, SchemaElementState)>,
    writes_per_tick: u64,
}

impl Sim {
    /// Gateways and coordinators with random offsets and uncertainties up to `max_uncertainty`.
    fn new(seed: u64, gateways: usize, coordinators: usize, max_uncertainty: u64) -> Self {
        let mut rng = Rng(seed | 1);
        let skewed = |rng: &mut Rng| {
            let u = rng.below(max_uncertainty + 1) & !1;
            let half = i64::try_from(u / 2).unwrap();
            let offset = i64::try_from(rng.below(u + 1)).unwrap() - half;
            (offset, u)
        };
        let gateways = (0..gateways)
            .map(|_| {
                let (offset, u) = skewed(&mut rng);
                Gateway::new(START_NS, offset, u)
            })
            .collect();
        let coordinators = (0..coordinators)
            .map(|_| {
                let (offset, u) = skewed(&mut rng);
                clock(START_NS, offset, u)
            })
            .collect();
        let store = InMemoryMeta2SchemaStore::new(1, 1);
        store.create_table(TABLE).unwrap();
        Self {
            rng,
            tick: 0,
            store,
            world: World::default(),
            gateways,
            coordinators,
            pace: BackfillPaceBudget::new(NonZeroUsize::new(32).unwrap()),
            scratch: Vec::with_capacity(32),
            stats: Stats::default(),
            trail: Vec::new(),
            writes_per_tick: 2,
        }
    }

    fn advance(&mut self, delta: u64) {
        self.tick += 1;
        for g in &self.gateways {
            g.clock.advance_ns(delta);
        }
        for c in &self.coordinators {
            c.advance_ns(delta);
        }
    }

    /// Renews leases at half their term; with `late`, some grants arrive out of order.
    fn renew(&mut self, late: bool) {
        for i in 0..self.gateways.len() {
            if self.gateways[i].partitioned {
                continue;
            }
            let due: Vec<LeaseGrant> = {
                let tick = self.tick;
                let g = &mut self.gateways[i];
                let (now, later): (Vec<_>, Vec<_>) =
                    g.late.drain(..).partition(|(at, _)| *at <= tick);
                g.late = later;
                now.into_iter().map(|(_, grant)| grant).collect()
            };
            for grant in due.into_iter().rev() {
                if let LeaseInstall::KeptNewer { .. } = self.gateways[i].deliver(grant) {
                    self.stats.kept_newer += 1;
                }
            }
            let g = &self.gateways[i];
            let Ok(now) = g.clock.reading() else {
                continue;
            };
            let renew = g
                .lease()
                .is_none_or(|l| l.lease_expiry_hlc.saturating_sub(now.latest_ns) < TERM / 2);
            if !renew {
                continue;
            }
            let Ok(grant) = g.grant(&self.store) else {
                continue;
            };
            if late && self.rng.chance(4) {
                let at = self.tick + 1 + self.rng.below(8);
                self.gateways[i].late.push((at, grant));
            } else if let LeaseInstall::KeptNewer { .. } = self.gateways[i].deliver(grant) {
                self.stats.kept_newer += 1;
            }
        }
    }

    fn execute(&mut self, gateway: usize, op: Op) -> Result<u64, Refused> {
        let result = self.gateways[gateway].execute(&mut self.world, op);
        match result {
            Ok(_) => self.stats.committed += 1,
            Err(Refused::Schema(
                SchemaRefusal::LeaseExpired { .. } | SchemaRefusal::NoLease { .. },
            )) => {
                self.stats.lease_refusals += 1;
            }
            Err(Refused::Schema(SchemaRefusal::ClockDisrupted)) => {
                self.stats.disrupted_refusals += 1;
            }
            Err(_) => {}
        }
        result
    }

    fn random_op(&mut self) -> Op {
        let pk = self.rng.below(KEYS);
        let value = self.rng.below(VALUES);
        match (self.world.latest(pk), self.rng.below(3)) {
            (None, _) => Op::Insert(pk, value),
            (Some(_), 0) => Op::Delete(pk),
            (Some(_), _) => Op::Update(pk, value),
        }
    }

    fn step(
        &mut self,
        coordinator: usize,
        pressure: ForegroundPressure,
    ) -> Result<StepOutcome, SchemaRefusal> {
        let outcome = SchemaCoordinator::new(&self.store).step(
            TABLE,
            ELEMENT,
            &self.coordinators[coordinator],
            BackfillContext {
                target: &mut self.world,
                pace: &self.pace,
                pressure,
                scratch: &mut self.scratch,
            },
        );
        match outcome {
            Ok(StepOutcome::Advanced { from, to, .. }) => {
                self.stats.advanced += 1;
                self.trail.push((from, to));
            }
            Ok(StepOutcome::Backfilled {
                rows,
                installed,
                skipped_newer,
            }) => {
                self.stats.installed += installed;
                self.stats.skipped_newer += skipped_newer;
                self.stats.rerun_rows += rows - installed - skipped_newer;
                self.pace.observe(rows, rows * ROW_COST_NS);
            }
            Ok(StepOutcome::Finished { state, .. }) => {
                if state == SchemaElementState::Public {
                    self.stats.publics += 1;
                } else {
                    self.stats.absents += 1;
                }
            }
            Ok(StepOutcome::Reverting { .. }) => self.stats.reverts += 1,
            Ok(StepOutcome::Paused) => self.stats.paused += 1,
            Ok(StepOutcome::WaitForLeases { .. }) => self.stats.waits += 1,
            Ok(StepOutcome::BackfillStarted { .. }) => {}
            Err(
                SchemaRefusal::StoreUnavailable
                | SchemaRefusal::VersionConflict { .. }
                | SchemaRefusal::CursorConflict { .. },
            ) => self.stats.store_faults += 1,
            Err(SchemaRefusal::ClockDisrupted) => self.stats.coordinator_disrupted += 1,
            Err(other) => panic!("tick {}: unexpected refusal {other:?}", self.tick),
        }
        outcome
    }

    fn idle(&mut self) -> ForegroundPressure {
        ForegroundPressure {
            waiting_ops: 0,
            idle_ns: ROW_COST_NS * (1 + self.rng.below(16)),
        }
    }

    fn job_in_flight(&self) -> bool {
        self.store.job(TABLE, ELEMENT).unwrap().is_some()
    }

    /// The oracles, from the table and entries alone.
    fn check(&mut self) {
        let schema = self.store.load(TABLE).unwrap();
        let (mut lo, mut hi) = (schema.version, schema.version);
        for v in self.gateways.iter().filter_map(Gateway::usable_version) {
            lo = lo.min(v);
            hi = hi.max(v);
        }
        if hi - lo > 1 {
            self.stats.span_breaks += 1;
        }
        let state = schema.state_of(ELEMENT);
        if state != SchemaElementState::Absent {
            for (pk, (key, _)) in &self.world.entries {
                if let Some(k) = key {
                    match self.world.latest(*pk) {
                        None => {
                            self.stats.orphans += 1;
                            self.stats.resurrected += 1;
                        }
                        Some(v) if v != *k => self.stats.orphans += 1,
                        Some(_) => {}
                    }
                }
            }
        }
        if schema.element(ELEMENT).is_none() && !self.world.entries.is_empty() {
            self.stats.leaked += 1;
        }
        if state == SchemaElementState::Public {
            self.stats.public_checks += 1;
            let live = self.world.live();
            for (pk, v) in &live {
                if !matches!(self.world.entries.get(pk), Some((Some(k), _)) if k == v) {
                    self.stats.missing += 1;
                }
            }
            let distinct: BTreeSet<u64> = live.iter().map(|(_, v)| *v).collect();
            let broken = match schema.element(ELEMENT).map(|e| e.kind) {
                Some(SchemaElementKind::UniqueIndex) => distinct.len() != live.len(),
                Some(SchemaElementKind::CheckConstraint) => {
                    live.iter().any(|(_, v)| *v >= CHECK_LIMIT)
                }
                _ => false,
            };
            if broken {
                self.stats.violations += 1;
            }
        }
    }

    fn assert_clean(&self, label: &str) {
        let s = self.stats;
        assert_eq!(
            (
                s.span_breaks,
                s.orphans,
                s.resurrected,
                s.missing,
                s.violations,
                s.leaked
            ),
            (0, 0, 0, 0, 0, 0),
            "{label}: two-version breaks, orphans, resurrections, missing, violations, leaks: {s:?}"
        );
    }

    /// Starts the next job of the rotation when none is in flight.
    fn start_next(&mut self, rotation: &mut usize, kinds: &[SchemaElementKind]) {
        if self.job_in_flight() {
            return;
        }
        let schema = self.store.load(TABLE).unwrap();
        let coordinator = SchemaCoordinator::new(&self.store);
        match schema.element(ELEMENT) {
            None => {
                let kind = kinds[*rotation % kinds.len()];
                *rotation += 1;
                self.world.kind = Some(kind);
                coordinator.add(TABLE, ELEMENT, kind).unwrap();
            }
            Some(e) => {
                assert_eq!(e.state, SchemaElementState::Public);
                coordinator.drop_element(TABLE, ELEMENT).unwrap();
            }
        }
    }

    /// One quiet tick: time, renewals, a write or two, a check.
    fn tick(&mut self, delta: u64) {
        self.advance(delta);
        self.renew(false);
        for _ in 0..self.writes_per_tick {
            let gateway = usize::try_from(self.rng.below(self.gateways.len() as u64)).unwrap();
            let op = self.random_op();
            let _ = self.execute(gateway, op);
        }
        self.check();
    }

    /// Steps `coordinator` (one tick apart) until the job ends, up to `budget` ticks.
    fn run_job(&mut self, coordinator: usize, budget: u64) {
        for _ in 0..budget {
            if !self.job_in_flight() {
                return;
            }
            self.tick(TERM / 8);
            let pressure = self.idle();
            let _ = self.step(coordinator, pressure);
            self.check();
        }
        panic!("the job didn't end in {budget} ticks: {:?}", self.stats);
    }

    fn seed_rows(&mut self, rows: u64) {
        self.renew(false);
        for pk in 0..rows {
            let value = self.rng.below(VALUES);
            self.execute(0, Op::Insert(pk, value)).unwrap();
        }
    }
}

/// S14.6.1: gateway B, partitioned while `CREATE INDEX` runs, refuses from the instant its lease
/// expires, never writes an unindexed row while the index is public, and after healing renews
/// onto the public version and maintains the index.
#[test]
fn s14_6_1_a_partitioned_gateway_stops_at_its_lease_expiry_and_rejoins_after_healing() {
    let mut sim = Sim::new(0x61, 3, 1, TERM / 4);
    sim.seed_rows(32);
    let b = 1;
    sim.gateways[b].partitioned = true;
    let b_lease = sim.gateways[b].lease().unwrap();
    sim.world.kind = Some(SchemaElementKind::Index);
    SchemaCoordinator::new(&sim.store)
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let mut b_refused_from = None;
    for _ in 0..400 {
        if !sim.job_in_flight() {
            break;
        }
        sim.tick(TERM / 16);
        let b_latest = sim.gateways[b].clock.reading().unwrap().latest_ns;
        let op = sim.random_op();
        let result = sim.execute(b, op);
        let expired = b_latest >= b_lease.lease_expiry_hlc;
        match result {
            Err(Refused::Schema(SchemaRefusal::LeaseExpired { version, .. })) => {
                assert!(expired, "B refused before its lease expired");
                assert_eq!(version, b_lease.version);
                b_refused_from.get_or_insert(sim.tick);
            }
            Ok(_) | Err(Refused::RowExists | Refused::NoSuchRow) => {
                assert!(!expired, "B executed at or past its lease's expiry");
                let current = sim.store.load(TABLE).unwrap();
                assert!(
                    current.version <= b_lease.version + 1,
                    "B wrote while version {} was current, two past its lease",
                    current.version
                );
            }
            Err(other) => panic!("B: {other:?}"),
        }
        let pressure = sim.idle();
        let _ = sim.step(0, pressure);
        sim.check();
    }
    assert!(
        !sim.job_in_flight(),
        "CREATE INDEX finished: {:?}",
        sim.stats
    );
    assert!(
        b_refused_from.is_some(),
        "B's lease expired while partitioned"
    );
    assert_eq!(sim.stats.publics, 1);
    sim.gateways[b].partitioned = false;
    sim.renew(false);
    let public = sim.store.load(TABLE).unwrap();
    assert_eq!(sim.gateways[b].lease().unwrap().version, public.version);
    for pk in KEYS..KEYS + 8 {
        sim.execute(b, Op::Insert(pk, pk)).unwrap();
        assert_eq!(sim.world.entries.get(&pk).map(|e| e.0), Some(Some(pk)));
    }
    sim.check();
    assert!(sim.stats.public_checks > 0);
    sim.assert_clean("S14.6.1");
}

/// The chaos run every S14.6.2 seed shares.
fn chaos(seed: u64, cycles: u64, max_uncertainty: u64) -> Stats {
    let kinds = [
        SchemaElementKind::Index,
        SchemaElementKind::UniqueIndex,
        SchemaElementKind::Column,
        SchemaElementKind::CheckConstraint,
    ];
    let mut sim = Sim::new(seed, 5, 2, max_uncertainty);
    sim.seed_rows(KEYS / 2);
    let mut rotation = 0;
    for _ in 0..cycles {
        let delta = 1 + sim.rng.below(TERM / 4);
        sim.advance(delta);
        if sim.rng.chance(40) {
            let g = usize::try_from(sim.rng.below(5)).unwrap();
            sim.gateways[g].partitioned = !sim.gateways[g].partitioned;
        }
        let disrupted = sim
            .rng
            .chance(60)
            .then(|| usize::try_from(sim.rng.below(5)).unwrap());
        if let Some(g) = disrupted {
            sim.gateways[g].clock.set_disrupted(true);
        }
        sim.renew(true);
        for _ in 0..1 + sim.rng.below(3) {
            let g = usize::try_from(sim.rng.below(5)).unwrap();
            let op = sim.random_op();
            let _ = sim.execute(g, op);
        }
        if let Some(g) = disrupted {
            sim.gateways[g].clock.set_disrupted(false);
        }
        sim.start_next(&mut rotation, &kinds);
        let job = sim.store.job(TABLE, ELEMENT).unwrap();
        let state = sim.store.load(TABLE).unwrap().state_of(ELEMENT);
        if let Some(job) = job
            && job.goal == amphora::schema_f1::JobGoal::Add
            && matches!(
                state,
                SchemaElementState::DeleteOnly | SchemaElementState::WriteOnly
            )
            && sim.rng.chance(150)
        {
            SchemaCoordinator::new(&sim.store)
                .cancel(TABLE, ELEMENT)
                .unwrap();
            sim.stats.cancels += 1;
        }
        if sim.rng.chance(30) {
            let after = sim.rng.below(2);
            sim.store.inject_unavailable(after, 1).unwrap();
        }
        if sim.rng.chance(30) {
            sim.store.inject_lost_races(1).unwrap();
        }
        let coordinator_disrupted = sim.rng.chance(80);
        let coordinator = usize::try_from(sim.rng.below(2)).unwrap();
        if coordinator_disrupted {
            sim.coordinators[coordinator].set_disrupted(true);
        }
        let pressure = ForegroundPressure {
            waiting_ops: u64::from(sim.rng.chance(5)),
            idle_ns: ROW_COST_NS * sim.rng.below(17),
        };
        let _ = sim.step(coordinator, pressure);
        if coordinator_disrupted {
            sim.coordinators[coordinator].set_disrupted(false);
        }
        sim.store.inject_unavailable(0, 0).unwrap();
        sim.store.inject_lost_races(0).unwrap();
        sim.check();
    }
    sim.assert_clean(&format!("seed {seed:#x}"));
    sim.stats
}

/// S14.6.2: 10,000 cycles of concurrent writes on five skewed gateways against online
/// `CREATE INDEX`, `DROP INDEX`, `UNIQUE`, `ADD COLUMN` and `CHECK` changes under partitions,
/// late grants, disruption, store faults, lost races and cancels: no orphaned, resurrected or
/// missing entry, no broken constraint, no leak, never three versions in use.
#[test]
fn s14_6_2_ten_thousand_chaos_cycles_keep_index_and_table_equivalent() {
    let stats = chaos(0x1462, 10_000, TERM / 2);
    assert!(stats.publics >= 10, "{stats:?}");
    assert!(stats.absents >= 10, "{stats:?}");
    assert!(stats.committed >= 10_000, "{stats:?}");
    assert!(stats.installed > 0 && stats.skipped_newer > 0, "{stats:?}");
    assert!(
        stats.lease_refusals > 0 && stats.disrupted_refusals > 0,
        "{stats:?}"
    );
    assert!(stats.kept_newer > 0 && stats.store_faults > 0, "{stats:?}");
    assert!(stats.waits > 0 && stats.paused > 0, "{stats:?}");
    assert!(stats.coordinator_disrupted > 0, "{stats:?}");
    assert!(stats.public_checks > 1_000, "{stats:?}");
}

/// Clock-uncertainty boundary: uncertainty from zero up to a whole lease term, over seeds, never
/// lets three versions be in use.
#[test]
fn clock_uncertainty_up_to_a_lease_term_never_breaks_the_two_version_fence() {
    let mut runs = 0;
    for (i, max_uncertainty) in [0, TERM / 8, TERM / 2, TERM].into_iter().enumerate() {
        for seed in 0..3u64 {
            let stats = chaos(0xC10C + seed * 7 + i as u64 * 131, 1_500, max_uncertainty);
            assert!(stats.advanced > 0, "{stats:?}");
            runs += 1;
        }
    }
    assert_eq!(runs, 12);
}

/// The adversarial pair at a whole lease term of uncertainty: a gateway whose clock reads as
/// slow as its interval allows, partitioned on the first version, beside a coordinator reading
/// as fast as its own allows. The coordinator waits the stale lease out at every step.
#[test]
fn a_slow_partitioned_gateway_beside_a_fast_coordinator_stays_inside_the_fence() {
    let u = TERM;
    let half = i64::try_from(u / 2).unwrap();
    let mut sim = Sim::new(0xB0B, 2, 1, 0);
    sim.gateways[1] = Gateway::new(START_NS, -half, u);
    sim.coordinators[0] = clock(START_NS, half, u);
    sim.seed_rows(16);
    sim.gateways[1].partitioned = true;
    sim.world.kind = Some(SchemaElementKind::Index);
    SchemaCoordinator::new(&sim.store)
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    sim.run_job(0, 4_000);
    sim.assert_clean("slow gateway, fast coordinator");
    assert_eq!(sim.stats.publics, 1);
    assert!(sim.stats.waits > 0);
}

/// A disrupted coordinator clock never advances: the wait can't be proven over.
#[test]
fn a_disrupted_coordinator_clock_fails_closed_and_resumes_when_synchronized() {
    let mut sim = Sim::new(0xD15, 2, 1, TERM / 4);
    sim.seed_rows(8);
    SchemaCoordinator::new(&sim.store)
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    sim.coordinators[0].set_disrupted(true);
    let version = sim.store.load(TABLE).unwrap().version;
    for _ in 0..50 {
        sim.tick(TERM / 4);
        let pressure = sim.idle();
        assert_eq!(sim.step(0, pressure), Err(SchemaRefusal::ClockDisrupted));
    }
    assert_eq!(sim.store.load(TABLE).unwrap().version, version);
    sim.coordinators[0].set_disrupted(false);
    sim.coordinators[0].advance_ns(1);
    sim.run_job(0, 2_000);
    assert_eq!(sim.stats.publics, 1);
    sim.assert_clean("disrupted coordinator");
}

/// S14.6.2 race: rows changed and deleted behind the backfill's snapshot keep their newer state:
/// a deleted row is never resurrected and an updated value never rolled back.
#[test]
fn s14_6_2_backfill_never_resurrects_a_delete_or_rolls_back_an_update() {
    let mut sim = Sim::new(0xBACF, 2, 1, TERM / 4);
    sim.writes_per_tick = 0;
    sim.seed_rows(KEYS);
    sim.world.kind = Some(SchemaElementKind::Index);
    SchemaCoordinator::new(&sim.store)
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let mut snapshot = None;
    while snapshot.is_none() {
        sim.tick(TERM / 8);
        let pressure = sim.idle();
        if let Ok(StepOutcome::BackfillStarted { snapshot_hlc }) = sim.step(0, pressure) {
            snapshot = Some(snapshot_hlc);
        }
    }
    sim.renew(false);
    for pk in (0..KEYS).step_by(2) {
        sim.execute(0, Op::Delete(pk)).unwrap();
        sim.execute(1, Op::Update(pk + 1, VALUES + pk)).unwrap();
    }
    sim.run_job(0, 4_000);
    for pk in (0..KEYS).step_by(2) {
        assert_eq!(
            sim.world.entries.get(&pk).map(|e| e.0),
            Some(None),
            "row {pk}"
        );
        assert_eq!(
            sim.world.entries.get(&(pk + 1)).map(|e| e.0),
            Some(Some(VALUES + pk)),
            "row {}",
            pk + 1
        );
    }
    assert_eq!(sim.stats.skipped_newer, KEYS);
    sim.assert_clean("backfill race");
}

/// S14.6.3: a replacement coordinator on another clock takes over after every step of a
/// `CREATE INDEX`, including a batch whose cursor never saved, and finishes it public.
#[test]
fn s14_6_3_a_replacement_coordinator_resumes_from_every_step_boundary() {
    let reference = {
        let mut sim = Sim::new(0x3, 3, 2, TERM / 4);
        sim.seed_rows(KEYS / 2);
        SchemaCoordinator::new(&sim.store)
            .add(TABLE, ELEMENT, SchemaElementKind::Index)
            .unwrap();
        sim.run_job(0, 4_000);
        sim.tick(1);
        sim.stats.advanced + sim.stats.waits + sim.stats.installed
    };
    let (mut total_store_faults, mut total_rerun_rows, mut unsaved_batches) = (0, 0, 0);
    let (mut handoff_start, mut handoff_after, mut handoff_done, mut handoff_public) = (0, 0, 0, 0);
    for crash_after in 0..reference {
        let mut sim = Sim::new(0x3, 3, 2, TERM / 4);
        sim.seed_rows(KEYS / 2);
        sim.world.kind = Some(SchemaElementKind::Index);
        let start = sim.store.load(TABLE).unwrap().version;
        SchemaCoordinator::new(&sim.store)
            .add(TABLE, ELEMENT, SchemaElementKind::Index)
            .unwrap();
        for step in 0..crash_after {
            if !sim.job_in_flight() {
                break;
            }
            sim.tick(TERM / 8);
            let pressure = sim.idle();
            if step + 1 == crash_after
                && sim
                    .store
                    .job(TABLE, ELEMENT)
                    .unwrap()
                    .and_then(|j| j.cursor)
                    .is_some()
            {
                sim.store.inject_unavailable(1, 1).unwrap();
            }
            let entries = sim.world.entries.clone();
            if sim.step(0, pressure) == Err(SchemaRefusal::StoreUnavailable)
                && sim.world.entries != entries
            {
                unsaved_batches += 1;
            }
            sim.store.inject_unavailable(0, 0).unwrap();
        }
        let element = sim.store.load(TABLE).unwrap().state_of(ELEMENT);
        let handoff = sim
            .store
            .job(TABLE, ELEMENT)
            .unwrap()
            .map(|j| j.cursor.map(|c| c.resume));
        match (handoff, element) {
            (Some(_), SchemaElementState::Public) => handoff_public += 1,
            (Some(Some(BackfillResume::Start)), _) => handoff_start += 1,
            (Some(Some(BackfillResume::After(_))), _) => handoff_after += 1,
            (Some(Some(BackfillResume::Done)), _) => handoff_done += 1,
            (Some(None) | None, _) => {}
        }
        sim.run_job(1, 4_000);
        let end = sim.store.load(TABLE).unwrap();
        assert_eq!(end.state_of(ELEMENT), SchemaElementState::Public);
        assert_eq!(end.version, start + 3, "each step committed once");
        sim.assert_clean(&format!("crash after {crash_after}"));
        total_store_faults += sim.stats.store_faults;
        total_rerun_rows += sim.stats.rerun_rows;
    }
    assert!(
        total_store_faults > 0 && total_rerun_rows > 0 && unsaved_batches > 0,
        "store faults: {total_store_faults}, batches installed whose cursor never saved: \
         {unsaved_batches}, rows found already present: {total_rerun_rows}"
    );
    assert!(
        handoff_start > 0 && handoff_after > 0 && handoff_done > 0 && handoff_public > 0,
        "coordinator 1 took over a job at its backfill's start {handoff_start}, midway \
         {handoff_after}, end {handoff_done}, and with the element public {handoff_public} times"
    );
}

/// S14.6.3: two coordinators racing on one job commit each step once.
#[test]
fn s14_6_3_dueling_coordinators_commit_each_step_once() {
    let mut sim = Sim::new(0xD0E1, 3, 2, TERM / 4);
    sim.seed_rows(KEYS / 2);
    sim.world.kind = Some(SchemaElementKind::Index);
    let start = sim.store.load(TABLE).unwrap().version;
    SchemaCoordinator::new(&sim.store)
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let mut ticks = 0;
    while sim.job_in_flight() {
        sim.tick(TERM / 8);
        sim.store.inject_lost_races(1).unwrap();
        let pressure = sim.idle();
        let _ = sim.step(0, pressure);
        sim.store.inject_lost_races(0).unwrap();
        if sim.job_in_flight() {
            let _ = sim.step(1, pressure);
        }
        ticks += 1;
        assert!(ticks < 4_000, "{:?}", sim.stats);
        sim.check();
    }
    assert_eq!(sim.store.load(TABLE).unwrap().version, start + 3);
    assert!(sim.stats.store_faults > 0);
    assert_eq!(
        sim.trail,
        [
            (SchemaElementState::Absent, SchemaElementState::DeleteOnly),
            (
                SchemaElementState::DeleteOnly,
                SchemaElementState::WriteOnly
            ),
            (SchemaElementState::WriteOnly, SchemaElementState::Public),
        ]
    );
    sim.assert_clean("dueling coordinators");
}

/// S14.6.3: `CANCEL` mid-backfill reverses `WriteOnly -> DeleteOnly -> Absent` and purges every
/// entry; a cancel once public is refused.
#[test]
fn s14_6_3_cancel_mid_backfill_reverses_through_delete_only_and_leaks_nothing() {
    let mut sim = Sim::new(0xCA4C, 3, 1, TERM / 4);
    sim.seed_rows(KEYS);
    sim.world.kind = Some(SchemaElementKind::Index);
    let coordinator = SchemaCoordinator::new(&sim.store);
    coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    while sim.stats.installed == 0 {
        sim.tick(TERM / 8);
        let pressure = sim.idle();
        let _ = sim.step(0, pressure);
    }
    SchemaCoordinator::new(&sim.store)
        .cancel(TABLE, ELEMENT)
        .unwrap();
    sim.run_job(0, 4_000);
    assert_eq!(
        sim.trail,
        [
            (SchemaElementState::Absent, SchemaElementState::DeleteOnly),
            (
                SchemaElementState::DeleteOnly,
                SchemaElementState::WriteOnly
            ),
            (
                SchemaElementState::WriteOnly,
                SchemaElementState::DeleteOnly
            ),
            (SchemaElementState::DeleteOnly, SchemaElementState::Absent),
        ]
    );
    assert!(sim.world.entries.is_empty());
    assert!(sim.store.load(TABLE).unwrap().element(ELEMENT).is_none());
    sim.assert_clean("cancel");

    let coordinator = SchemaCoordinator::new(&sim.store);
    coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    sim.run_job(0, 4_000);
    assert_eq!(
        SchemaCoordinator::new(&sim.store).cancel(TABLE, ELEMENT),
        Err(SchemaRefusal::NoJob {
            table_id: TABLE,
            element_id: ELEMENT
        })
    );
    SchemaCoordinator::new(&sim.store)
        .drop_element(TABLE, ELEMENT)
        .unwrap();
    assert_eq!(
        SchemaCoordinator::new(&sim.store).cancel(TABLE, ELEMENT),
        Err(SchemaRefusal::IllegalTransition {
            from: SchemaElementState::Public,
            to: SchemaElementState::DeleteOnly
        })
    );
}

/// S14.6.3: a `UNIQUE` violation found by backfill reverts the change to `Absent` and leaves no
/// half-built index.
#[test]
fn s14_6_3_a_unique_violation_in_backfill_reverts_and_purges() {
    let mut sim = Sim::new(0x0111, 2, 1, TERM / 4);
    sim.renew(false);
    for pk in 0..KEYS {
        sim.execute(0, Op::Insert(pk, pk % (KEYS / 2))).unwrap();
    }
    sim.world.kind = Some(SchemaElementKind::UniqueIndex);
    SchemaCoordinator::new(&sim.store)
        .add(TABLE, ELEMENT, SchemaElementKind::UniqueIndex)
        .unwrap();
    sim.run_job(0, 4_000);
    assert_eq!(sim.stats.reverts, 1);
    assert_eq!(sim.stats.absents, 1);
    assert!(sim.world.entries.is_empty());
    assert!(sim.store.load(TABLE).unwrap().element(ELEMENT).is_none());
    sim.assert_clean("unique violation");
}

/// One step of the element's job on `clock`, with the foreground idle for one row.
fn step_on<S: SchemaStore + ?Sized>(
    store: &S,
    clock: &LocalHlcClock,
    world: &mut World,
    pace: &BackfillPaceBudget,
    scratch: &mut Vec<SnapshotRow>,
) -> Result<StepOutcome, SchemaRefusal> {
    SchemaCoordinator::new(store).step(
        TABLE,
        ELEMENT,
        clock,
        BackfillContext {
            target: world,
            pace,
            pressure: ForegroundPressure {
                waiting_ops: 0,
                idle_ns: ROW_COST_NS,
            },
            scratch,
        },
    )
}

fn drive_until(
    store: &InMemoryMeta2SchemaStore,
    clock: &LocalHlcClock,
    world: &mut World,
    pace: &BackfillPaceBudget,
    scratch: &mut Vec<SnapshotRow>,
    stop: fn(&StepOutcome) -> bool,
) -> StepOutcome {
    for _ in 0..256 {
        let outcome = step_on(store, clock, world, pace, scratch).unwrap();
        if stop(&outcome) {
            return outcome;
        }
    }
    panic!("the job never reached its stop");
}

fn indexed(world: &World) -> Vec<(u64, u64)> {
    world
        .entries
        .iter()
        .filter_map(|(pk, (value, _))| value.map(|v| (*pk, v)))
        .collect()
}

/// Counterexample C: a coordinator delayed inside an ended job's backfill or purge never touches
/// the storage the element's next job built: its late install would index a deleted row, and its
/// late purge would empty a public index.
#[test]
fn a_late_install_or_purge_from_an_ended_job_never_touches_the_next_jobs_index() {
    let store = InMemoryMeta2SchemaStore::new(1, 1);
    store.create_table(TABLE).unwrap();
    let clock = LocalHlcClock::new(START_NS);
    let mut world = World::default();
    for pk in 0..4 {
        let ts = world.commit(START_NS);
        world.rows.entry(pk).or_default().push((ts, Some(pk)));
    }
    let pace = BackfillPaceBudget::new(NonZeroUsize::new(8).unwrap());
    let mut scratch = Vec::with_capacity(8);
    let coordinator = SchemaCoordinator::new(&store);

    let ended = coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let StepOutcome::BackfillStarted { snapshot_hlc } =
        drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
            matches!(o, StepOutcome::BackfillStarted { .. })
        })
    else {
        panic!("drive_until stops only at BackfillStarted")
    };
    let stale = SnapshotRow {
        primary_key: 0,
        value: 0,
        row_hlc: world.rows[&0][0].0,
    };
    coordinator.cancel(TABLE, ELEMENT).unwrap();
    drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(o, StepOutcome::Finished { .. })
    });
    let ts = world.commit(START_NS);
    world.rows.get_mut(&0).unwrap().push((ts, None));

    let next = coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let finished = drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(o, StepOutcome::Finished { .. })
    });
    assert!(matches!(
        finished,
        StepOutcome::Finished {
            state: SchemaElementState::Public,
            ..
        }
    ));
    assert_eq!(indexed(&world), [(1, 1), (2, 2), (3, 3)]);

    let closed = StorageFence {
        job_id: next.job_id,
        phase: StoragePhase::Closed,
    };
    let late_install = StorageFence {
        job_id: ended.job_id,
        phase: StoragePhase::Backfill,
    };
    assert_eq!(
        world.install_unless_newer(stale, snapshot_hlc, late_install),
        Err(SchemaRefusal::StorageFenced {
            fence: late_install,
            current: closed
        })
    );
    assert_eq!(indexed(&world), [(1, 1), (2, 2), (3, 3)]);
    let late_purge = StorageFence {
        job_id: ended.job_id,
        phase: StoragePhase::Purge,
    };
    assert_eq!(
        world.purge(late_purge),
        Err(SchemaRefusal::StorageFenced {
            fence: late_purge,
            current: closed
        })
    );
    assert_eq!(indexed(&world), [(1, 1), (2, 2), (3, 3)]);
}

/// A table of four rows, `pk -> pk`, committed at `START_NS`.
fn four_rows() -> World {
    let mut world = World::default();
    for pk in 0..4 {
        let ts = world.commit(START_NS);
        world.rows.entry(pk).or_default().push((ts, Some(pk)));
    }
    world
}

/// What a rival coordinator commits to the store.
type Rival<'a> = Box<dyn FnOnce(&InMemoryMeta2SchemaStore) + 'a>;

/// A rival coordinator gets the store right after a step's first read of it, as a coordinator
/// delayed between its reads would find it.
struct Interleaved<'a> {
    inner: &'a InMemoryMeta2SchemaStore,
    rival: RefCell<Option<Rival<'a>>>,
    fired: Cell<u32>,
}

impl<'a> Interleaved<'a> {
    fn new(
        inner: &'a InMemoryMeta2SchemaStore,
        rival: impl FnOnce(&InMemoryMeta2SchemaStore) + 'a,
    ) -> Self {
        Self {
            inner,
            rival: RefCell::new(Some(Box::new(rival))),
            fired: Cell::new(0),
        }
    }

    fn after_read(&self) {
        let rival = self.rival.borrow_mut().take();
        if let Some(rival) = rival {
            self.fired.set(self.fired.get() + 1);
            rival(self.inner);
        }
    }
}

impl SchemaStore for Interleaved<'_> {
    fn load(&self, table_id: u64) -> Result<TableSchema, SchemaRefusal> {
        let read = self.inner.load(table_id);
        self.after_read();
        read
    }

    fn load_with_job(
        &self,
        table_id: u64,
        element_id: u64,
    ) -> Result<(TableSchema, Option<SchemaJob>), SchemaRefusal> {
        let read = self.inner.load_with_job(table_id, element_id);
        self.after_read();
        read
    }

    fn grant_lease(
        &self,
        table_id: u64,
        now_latest_hlc: u64,
        term_ns: u64,
    ) -> Result<LeaseGrant, SchemaRefusal> {
        self.inner.grant_lease(table_id, now_latest_hlc, term_ns)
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
        self.inner
            .compare_and_advance(table_id, expected_version, element_id, job_id, from, to)
    }

    fn begin_job(
        &self,
        table_id: u64,
        element_id: u64,
        kind: SchemaElementKind,
        goal: JobGoal,
    ) -> Result<SchemaJob, SchemaRefusal> {
        self.inner.begin_job(table_id, element_id, kind, goal)
    }

    fn job(&self, table_id: u64, element_id: u64) -> Result<Option<SchemaJob>, SchemaRefusal> {
        self.inner.job(table_id, element_id)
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
        self.inner.save_cursor(
            table_id,
            element_id,
            job_id,
            expected_version,
            expected,
            next,
        )
    }

    fn revert_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        reason: RevertReason,
    ) -> Result<SchemaJob, SchemaRefusal> {
        self.inner.revert_job(table_id, element_id, job_id, reason)
    }

    fn finish_job(
        &self,
        table_id: u64,
        element_id: u64,
        job_id: u64,
        expected_version: u64,
        state: SchemaElementState,
    ) -> Result<(), SchemaRefusal> {
        self.inner
            .finish_job(table_id, element_id, job_id, expected_version, state)
    }
}

/// Moves job `job_id` through `steps` by direct store commits; returns the last version.
fn commit_steps(
    store: &InMemoryMeta2SchemaStore,
    job_id: u64,
    steps: &[(SchemaElementState, SchemaElementState)],
) -> u64 {
    let mut version = store.load(TABLE).unwrap().version;
    for (from, to) in steps {
        version = store
            .compare_and_advance(TABLE, version, ELEMENT, job_id, *from, *to)
            .unwrap()
            .version;
    }
    version
}

/// An add taken public and finished by direct store commits, as a rival coordinator whose
/// backfill had already built the index would.
fn add_to_public(store: &InMemoryMeta2SchemaStore) {
    use SchemaElementState::{Absent, DeleteOnly, Public, WriteOnly};
    let job = store
        .begin_job(TABLE, ELEMENT, SchemaElementKind::Index, JobGoal::Add)
        .unwrap();
    let write_only = commit_steps(
        store,
        job.job_id,
        &[(Absent, DeleteOnly), (DeleteOnly, WriteOnly)],
    );
    let start = BackfillCursor::start(START_NS);
    let done = BackfillCursor {
        snapshot_hlc: START_NS,
        resume: BackfillResume::Done,
    };
    store
        .save_cursor(TABLE, ELEMENT, job.job_id, write_only, None, start)
        .unwrap();
    store
        .save_cursor(TABLE, ELEMENT, job.job_id, write_only, Some(start), done)
        .unwrap();
    let version = commit_steps(store, job.job_id, &[(WriteOnly, Public)]);
    store
        .finish_job(TABLE, ELEMENT, job.job_id, version, Public)
        .unwrap();
}

/// Counterexample A of a step's reads (REV-P14-6-F1-SCHEMA-R2 P0): a coordinator that read the
/// descriptor while the element was `Absent`, before a rival took it public and opened its drop,
/// never purges the public index: its step is refused and every entry stays.
#[test]
fn a_step_on_a_stale_descriptor_never_purges_a_public_index() {
    let store = InMemoryMeta2SchemaStore::new(1, 1);
    store.create_table(TABLE).unwrap();
    let clock = LocalHlcClock::new(START_NS);
    let mut world = four_rows();
    let built: Vec<(u64, u64)> = (0..4).map(|pk| (pk, pk)).collect();
    for (pk, value) in &built {
        let ts = world.rows[pk][0].0;
        world.entries.insert(*pk, (Some(*value), ts));
    }
    let pace = BackfillPaceBudget::new(NonZeroUsize::new(8).unwrap());
    let mut scratch = Vec::with_capacity(8);
    let interleaved = Interleaved::new(&store, |rival| {
        add_to_public(rival);
        rival
            .begin_job(TABLE, ELEMENT, SchemaElementKind::Index, JobGoal::Drop)
            .unwrap();
    });
    let stale = step_on(&interleaved, &clock, &mut world, &pace, &mut scratch);
    assert_eq!(interleaved.fired.get(), 1, "the rival ran inside the step");
    assert_eq!(
        store.load(TABLE).unwrap().state_of(ELEMENT),
        SchemaElementState::Public
    );
    assert_eq!(indexed(&world), built, "the public index lost entries");
    assert_eq!(
        stale,
        Err(SchemaRefusal::NoJob {
            table_id: TABLE,
            element_id: ELEMENT
        })
    );
}

/// Counterexample B of a step's reads (REV-P14-6-F1-SCHEMA-R2 P0): a coordinator that read
/// `WriteOnly` before a rival cancelled that add and opened the next never saves a backfill
/// cursor for the next add while its element is `Absent`.
#[test]
fn a_step_on_a_stale_descriptor_never_starts_a_backfill_while_absent() {
    use SchemaElementState::{Absent, DeleteOnly, WriteOnly};
    let store = InMemoryMeta2SchemaStore::new(1, 1);
    store.create_table(TABLE).unwrap();
    let clock = LocalHlcClock::new(START_NS);
    let mut world = four_rows();
    let pace = BackfillPaceBudget::new(NonZeroUsize::new(8).unwrap());
    let mut scratch = Vec::with_capacity(8);
    let first = store
        .begin_job(TABLE, ELEMENT, SchemaElementKind::Index, JobGoal::Add)
        .unwrap();
    let read_version = commit_steps(
        &store,
        first.job_id,
        &[(Absent, DeleteOnly), (DeleteOnly, WriteOnly)],
    );
    let interleaved = Interleaved::new(&store, |rival| {
        rival
            .revert_job(TABLE, ELEMENT, first.job_id, RevertReason::Cancelled)
            .unwrap();
        let version = commit_steps(
            rival,
            first.job_id,
            &[(WriteOnly, DeleteOnly), (DeleteOnly, Absent)],
        );
        rival
            .finish_job(TABLE, ELEMENT, first.job_id, version, Absent)
            .unwrap();
        rival
            .begin_job(TABLE, ELEMENT, SchemaElementKind::Index, JobGoal::Add)
            .unwrap();
    });
    let stale = step_on(&interleaved, &clock, &mut world, &pace, &mut scratch);
    assert_eq!(interleaved.fired.get(), 1, "the rival ran inside the step");
    let next = store.job(TABLE, ELEMENT).unwrap().unwrap();
    assert_eq!(
        (store.load(TABLE).unwrap().state_of(ELEMENT), next.cursor),
        (Absent, None),
        "a backfill cursor was saved while the element is Absent: {stale:?}"
    );
    assert_eq!(
        stale,
        Err(SchemaRefusal::VersionConflict {
            table_id: TABLE,
            expected: read_version,
            found: read_version + 2
        })
    );
}

/// Counterexample A of the storage fence (REV-P14-6-F1-SCHEMA-R2 P1): a backfill install of a
/// cancelled add, delayed past that add's own purge, never installs. The row it read was deleted
/// after, so its entry would sit in the next add's public index with no row behind it.
#[test]
fn a_backfill_install_delayed_past_its_own_jobs_purge_never_resurrects_a_row() {
    let store = InMemoryMeta2SchemaStore::new(1, 1);
    store.create_table(TABLE).unwrap();
    let clock = LocalHlcClock::new(START_NS);
    let mut world = four_rows();
    let pace = BackfillPaceBudget::new(NonZeroUsize::new(8).unwrap());
    let mut scratch = Vec::with_capacity(8);
    let coordinator = SchemaCoordinator::new(&store);

    let first = coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let StepOutcome::BackfillStarted { snapshot_hlc } =
        drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
            matches!(o, StepOutcome::BackfillStarted { .. })
        })
    else {
        panic!("drive_until stops only at BackfillStarted")
    };
    let delayed = SnapshotRow {
        primary_key: 0,
        value: 0,
        row_hlc: world.rows[&0][0].0,
    };
    coordinator.cancel(TABLE, ELEMENT).unwrap();
    drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(o, StepOutcome::Finished { .. })
    });
    let ts = world.commit(START_NS);
    world.rows.get_mut(&0).unwrap().push((ts, None));

    let delayed_fence = StorageFence {
        job_id: first.job_id,
        phase: StoragePhase::Backfill,
    };
    let late = world.install_unless_newer(delayed, snapshot_hlc, delayed_fence);

    coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    let finished = drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(o, StepOutcome::Finished { .. })
    });
    assert!(matches!(
        finished,
        StepOutcome::Finished {
            state: SchemaElementState::Public,
            ..
        }
    ));
    assert_eq!(
        indexed(&world),
        [(1, 1), (2, 2), (3, 3)],
        "deleted row 0 is in the public index: {late:?}"
    );
    assert_eq!(
        late,
        Err(SchemaRefusal::StorageFenced {
            fence: delayed_fence,
            current: StorageFence {
                job_id: first.job_id,
                phase: StoragePhase::Purge
            }
        })
    );
}

/// Counterexample B of the storage fence (REV-P14-6-F1-SCHEMA-R2 P1): a purge of an ended add,
/// delayed until the next add is `WriteOnly`, never removes the entries gateways write for it.
#[test]
fn a_purge_delayed_until_the_next_add_is_write_only_never_removes_its_entries() {
    let store = InMemoryMeta2SchemaStore::new(1, 1);
    store.create_table(TABLE).unwrap();
    let clock = LocalHlcClock::new(START_NS);
    let mut world = four_rows();
    let pace = BackfillPaceBudget::new(NonZeroUsize::new(8).unwrap());
    let mut scratch = Vec::with_capacity(8);
    let coordinator = SchemaCoordinator::new(&store);

    let first = coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    coordinator.cancel(TABLE, ELEMENT).unwrap();
    drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(o, StepOutcome::Finished { .. })
    });
    let next = coordinator
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(
            o,
            StepOutcome::Advanced {
                to: SchemaElementState::WriteOnly,
                ..
            }
        )
    });
    let ts = world.commit(START_NS);
    world.rows.entry(9).or_default().push((ts, Some(9)));
    world.entries.insert(9, (Some(9), ts));

    let delayed_fence = StorageFence {
        job_id: first.job_id,
        phase: StoragePhase::Purge,
    };
    let late = world.purge(delayed_fence);

    assert_eq!(
        indexed(&world),
        [(9, 9)],
        "a WriteOnly entry was purged: {late:?}"
    );
    assert_eq!(
        late,
        Err(SchemaRefusal::StorageFenced {
            fence: delayed_fence,
            current: StorageFence {
                job_id: next.job_id,
                phase: StoragePhase::Backfill
            }
        })
    );
    drive_until(&store, &clock, &mut world, &pace, &mut scratch, |o| {
        matches!(o, StepOutcome::Finished { .. })
    });
    assert_eq!(indexed(&world), [(0, 0), (1, 1), (2, 2), (3, 3), (9, 9)]);
}

/// The lease wait before the backfill snapshot covers every version that skipped the element
/// (REV-P14-6-F1-SCHEMA-R2 P2): under skewed clocks a lease on the version before `DeleteOnly`
/// can outlast every `DeleteOnly` lease, and the snapshot still waits for it.
#[test]
fn the_backfill_snapshot_waits_out_a_lease_older_than_the_version_before() {
    use SchemaElementState::{Absent, DeleteOnly, WriteOnly};
    let store = InMemoryMeta2SchemaStore::new(1, 1);
    store.create_table(TABLE).unwrap();
    let absent_horizon = START_NS + 4 * TERM;
    let delete_only_horizon = START_NS + TERM;
    let fast = LocalHlcClock::new(absent_horizon + 1);
    let slow = LocalHlcClock::new(delete_only_horizon + 1);
    let mut world = World::default();
    let pace = BackfillPaceBudget::new(NonZeroUsize::new(8).unwrap());
    let mut scratch = Vec::with_capacity(8);
    store
        .grant_lease(TABLE, absent_horizon - TERM, TERM)
        .unwrap();
    SchemaCoordinator::new(&store)
        .add(TABLE, ELEMENT, SchemaElementKind::Index)
        .unwrap();
    assert!(matches!(
        step_on(&store, &fast, &mut world, &pace, &mut scratch),
        Ok(StepOutcome::Advanced {
            from: Absent,
            to: DeleteOnly,
            ..
        })
    ));
    store
        .grant_lease(TABLE, delete_only_horizon - TERM, TERM)
        .unwrap();
    assert!(matches!(
        step_on(&store, &fast, &mut world, &pace, &mut scratch),
        Ok(StepOutcome::Advanced {
            from: DeleteOnly,
            to: WriteOnly,
            ..
        })
    ));
    assert_eq!(
        step_on(&store, &slow, &mut world, &pace, &mut scratch),
        Ok(StepOutcome::WaitForLeases {
            earliest_after_hlc: absent_horizon
        })
    );
    assert_eq!(
        store.load(TABLE).unwrap().prior_lease_horizon_hlc,
        absent_horizon
    );
    let started = step_on(&store, &fast, &mut world, &pace, &mut scratch);
    assert!(
        matches!(started, Ok(StepOutcome::BackfillStarted { snapshot_hlc }) if snapshot_hlc > absent_horizon),
        "{started:?}"
    );
}

/// The per-statement check passes a valid lease on every clock, read directly and through the
/// lease cache; the check's cost is a benchmark's to measure (`bench/`), not a test's.
#[test]
fn the_per_statement_check_passes_a_valid_lease_on_every_clock() {
    let local = LocalHlcClock::new(START_NS);
    let simulated = clock(START_NS, 0, 1_000);
    let leases = SchemaLeaseCache::new(NonZeroUsize::new(4).unwrap());
    let lease = SchemaLease {
        table_id: TABLE,
        version: 1,
        lease_expiry_hlc: START_NS + TERM,
    };
    leases.install(lease).unwrap();
    assert_eq!(lease.assert_valid(START_NS + TERM - 1), Ok(()));
    assert_eq!(lease.assert_valid_with_clock(&local), Ok(()));
    assert_eq!(leases.check(TABLE, &local), Ok(lease));
    assert_eq!(leases.check(TABLE, &simulated), Ok(lease));
}
