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

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::ops::Bound;

use amphora::replication::bounded_clock::{LocalHlcClock, SimulatedBoundedClock};
use amphora::schema_f1::{
    BackfillContext, BackfillPaceBudget, BackfillResume, BackfillTarget, ElementOp,
    ForegroundPressure, InMemoryMeta2SchemaStore, InstallOutcome, LeaseClock, LeaseGrant,
    LeaseInstall, ScanEnd, SchemaCoordinator, SchemaElementKind, SchemaElementState, SchemaLease,
    SchemaLeaseCache, SchemaRefusal, SchemaStore, SnapshotRow, StepOutcome, write_plan,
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
    /// The largest job id the element's storage has seen: its fence.
    fence: u64,
}

impl World {
    fn admit(&mut self, job_id: u64) -> Result<(), SchemaRefusal> {
        if job_id < self.fence {
            return Err(SchemaRefusal::JobFenced {
                job_id,
                current: self.fence,
            });
        }
        self.fence = job_id;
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
    fn close_snapshot(&mut self, at_least_hlc: u64, job_id: u64) -> Result<u64, SchemaRefusal> {
        self.admit(job_id)?;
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
        job_id: u64,
    ) -> Result<InstallOutcome, SchemaRefusal> {
        self.admit(job_id)?;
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

    fn purge(&mut self, job_id: u64) -> Result<u64, SchemaRefusal> {
        self.admit(job_id)?;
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
            let after = sim.rng.below(3);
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
    for crash_after in 0..reference {
        let mut sim = Sim::new(0x3, 3, 2, TERM / 4);
        sim.seed_rows(KEYS / 2);
        sim.world.kind = Some(SchemaElementKind::Index);
        let start = sim.store.load(TABLE).unwrap().version;
        SchemaCoordinator::new(&sim.store)
            .add(TABLE, ELEMENT, SchemaElementKind::Index)
            .unwrap();
        for _ in 0..crash_after {
            if !sim.job_in_flight() {
                break;
            }
            sim.tick(TERM / 8);
            let pressure = sim.idle();
            if sim
                .store
                .job(TABLE, ELEMENT)
                .unwrap()
                .and_then(|j| j.cursor)
                .is_some()
            {
                sim.store.inject_unavailable(2, 1).unwrap();
            }
            let _ = sim.step(0, pressure);
            sim.store.inject_unavailable(0, 0).unwrap();
        }
        sim.run_job(1, 4_000);
        let end = sim.store.load(TABLE).unwrap();
        assert_eq!(end.state_of(ELEMENT), SchemaElementState::Public);
        assert_eq!(end.version, start + 3, "each step committed once");
        sim.assert_clean(&format!("crash after {crash_after}"));
    }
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

fn drive_until(
    store: &InMemoryMeta2SchemaStore,
    clock: &LocalHlcClock,
    world: &mut World,
    pace: &BackfillPaceBudget,
    scratch: &mut Vec<SnapshotRow>,
    stop: fn(&StepOutcome) -> bool,
) -> StepOutcome {
    for _ in 0..256 {
        let outcome = SchemaCoordinator::new(store)
            .step(
                TABLE,
                ELEMENT,
                clock,
                BackfillContext {
                    target: &mut *world,
                    pace,
                    pressure: ForegroundPressure {
                        waiting_ops: 0,
                        idle_ns: ROW_COST_NS,
                    },
                    scratch: &mut *scratch,
                },
            )
            .unwrap();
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

    let fenced = Err(SchemaRefusal::JobFenced {
        job_id: ended.job_id,
        current: next.job_id,
    });
    assert_eq!(
        world.install_unless_newer(stale, snapshot_hlc, ended.job_id),
        fenced
    );
    assert_eq!(indexed(&world), [(1, 1), (2, 2), (3, 3)]);
    assert_eq!(world.purge(ended.job_id), fenced.map(|_| 0));
    assert_eq!(indexed(&world), [(1, 1), (2, 2), (3, 3)]);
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
