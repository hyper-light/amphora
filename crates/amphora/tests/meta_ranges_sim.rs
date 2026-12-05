//! The two-level range directory (docs/design/DISTRIBUTED.md, item 14.2; S14.2.1 to S14.2.3):
//! gateways whose caches hear of no change never get a write committed by a group that no longer
//! holds its key, a split or merge crashed at any step ends whole on one side of its commit, and a
//! gateway's cache keeps to its byte budget over 500,000 ranges.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        clippy::cast_sign_loss
    )
)]

use std::collections::BTreeMap;
use std::time::Instant;

use amphora::meta::cache::{Filled, MetaCache, MetaCacheBudget};
use amphora::meta::meta1::{Meta1State, Meta2Id};
use amphora::meta::meta2::{Applied, Meta2State};
use amphora::meta::split::{Cutover, Intent, PendingState, Step, apply};
use amphora::meta::{
    MAX_REPLICAS, RangeDescriptor, RangeEpoch, RangeId, ReplicaLoc, ReplicaRole, Replicas,
    RouteRefusal,
};
use amphora::reshard::holding::Holding;
use amphora::reshard::{NodeId, OpId, Pos, Refused, Span};

/// The test's own generator (xorshift64*, Vigna 2016).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn span(lo: Pos, hi: Pos) -> Span {
    Span::new(lo, hi).unwrap()
}

/// Three replicas from `node` on, the first leading.
fn replicas(node: u64) -> Replicas {
    let mut r = [None; MAX_REPLICAS];
    for (i, slot) in r.iter_mut().take(3).enumerate() {
        *slot = Some(ReplicaLoc {
            node_id: NodeId(node + i as u64),
            store_id: i as u32,
            role: if i == 0 {
                ReplicaRole::Leader
            } else {
                ReplicaRole::Voter
            },
        });
    }
    r
}

/// Why a step carried out failed: refused by `Meta2`, or by a group's holding.
#[derive(Debug)]
enum Failure {
    Route(RouteRefusal),
    Holding(Refused),
}

struct Group {
    holding: Holding,
    rows: BTreeMap<Pos, u64>,
    log: u64,
}

impl Group {
    fn empty() -> Self {
        Self {
            holding: Holding::owning(None),
            rows: BTreeMap::new(),
            log: 0,
        }
    }
}

/// The directory (one root, its `Meta2` shards) and each range's data group.
struct World {
    meta1: Meta1State,
    meta2: BTreeMap<Meta2Id, Meta2State>,
    groups: BTreeMap<RangeId, Group>,
    next_op: u64,
    next_range: u64,
}

impl World {
    /// One range over every position, on group 1.
    fn new(capacity: usize) -> Self {
        let first = RangeDescriptor {
            range_id: RangeId(1),
            span: Span::ALL,
            epoch: RangeEpoch::default(),
            replicas: replicas(1),
        };
        let mut group = Group::empty();
        group.holding = Holding::owning(Some(Span::ALL));
        Self {
            meta1: Meta1State::new(Meta2Id(1), 4).unwrap(),
            meta2: BTreeMap::from([(
                Meta2Id(1),
                Meta2State::restore(Span::ALL, [first], capacity).unwrap(),
            )]),
            groups: BTreeMap::from([(RangeId(1), group)]),
            next_op: 1,
            next_range: 2,
        }
    }

    fn shard(&self, pos: Pos) -> &Meta2State {
        &self.meta2[&self.meta1.locate(pos).unwrap().id]
    }

    fn shard_mut(&mut self, pos: Pos) -> &mut Meta2State {
        let id = self.meta1.locate(pos).unwrap().id;
        self.meta2.get_mut(&id).unwrap()
    }

    /// One lookup round trip: the root, which every gateway keeps, then a `Meta2` shard.
    fn resolve(&self, pos: Pos) -> RangeDescriptor {
        self.shard(pos).lookup(pos).unwrap()
    }

    /// A write routed by `seen`, taken by its group only if the group's holding admits it.
    fn write(
        &mut self,
        seen: &RangeDescriptor,
        pos: Pos,
        value: u64,
    ) -> Result<RangeId, RouteRefusal> {
        let group = self
            .groups
            .get_mut(&seen.range_id)
            .ok_or(RouteRefusal::StaleRange {
                expected: 0,
                got: seen.epoch.version,
            })?;
        group.holding.admit(pos, seen)?;
        group.rows.insert(pos, value);
        group.log += 1;
        Ok(seen.range_id)
    }

    fn op(&mut self) -> OpId {
        self.next_op += 1;
        OpId(self.next_op)
    }

    /// Split the range holding `cut` before it, onto a new group.
    fn split_at(&mut self, cut: Pos) -> Intent {
        let range = self.resolve(cut);
        let op = self.op();
        let right = RangeId(self.next_range);
        self.next_range += 1;
        Intent::split(op, range, cut, right, replicas(right.0 * 10)).unwrap()
    }

    /// Merge the range holding `pos` into the one before it.
    fn merge_into_previous(&mut self, pos: Pos) -> Intent {
        let right = self.resolve(pos);
        let left = self.resolve(right.span.lo() - 1);
        let op = self.op();
        Intent::merge(op, left, right).unwrap()
    }

    /// Carry out `step` at the group or shard it names, as a shell does.
    fn carry(&mut self, step: Step, intent: &Intent) -> Result<(), Failure> {
        let op = intent.op();
        let at = intent.moving().lo();
        match step {
            Step::Commit => {
                return self
                    .shard_mut(at)
                    .commit(op)
                    .map(drop)
                    .map_err(Failure::Route);
            }
            Step::Abandon => {
                return self
                    .shard_mut(at)
                    .abandon(op)
                    .map(drop)
                    .map_err(Failure::Route);
            }
            Step::End => {
                return self.shard_mut(at).end(op).map(drop).map_err(Failure::Route);
            }
            _ => {}
        }
        let mut source = self.groups.remove(&intent.source()).unwrap();
        let mut target = self
            .groups
            .remove(&intent.target())
            .unwrap_or_else(Group::empty);
        let moving = intent.moving();
        if matches!(step, Step::Copy | Step::Replay) {
            for (p, v) in source.rows.range(moving.lo()..=moving.hi()) {
                target.rows.insert(*p, *v);
            }
        }
        let done = apply(
            step,
            intent,
            &mut source.holding,
            &mut target.holding,
            source.log,
        );
        if done.is_ok() {
            match step {
                Step::Release => source.rows.retain(|p, _| !source.holding.garbage(*p)),
                Step::Discard => target.rows.retain(|p, _| !target.holding.garbage(*p)),
                _ => {}
            }
        }
        self.groups.insert(intent.source(), source);
        self.groups.insert(intent.target(), target);
        done.map_err(Failure::Holding)
    }

    /// A cutover begun and run to its end with no crash.
    fn run(&mut self, intent: Intent) {
        self.shard_mut(intent.moving().lo()).begin(intent).unwrap();
        let mut cutover = Cutover::new(intent);
        while let Some(step) = cutover.next() {
            self.carry(step, &intent).unwrap();
            cutover.done(step).unwrap();
        }
    }

    /// The root and every shard cover their spans exactly once with no cutover under way; each
    /// range's group holds exactly its span and is in no cutover; any other group holds nothing;
    /// and each of `probes` is answered by exactly one group.
    fn check(&self, probes: &[Pos]) {
        self.meta1.check().unwrap();
        let mut ranged = Vec::new();
        for s in self.meta1.shards() {
            let shard = &self.meta2[&s.id];
            assert_eq!(shard.span(), s.span);
            shard.check().unwrap();
            assert_eq!(shard.pending().count(), 0, "a cutover left under way");
            for d in shard.ranges() {
                let g = &self.groups[&d.range_id];
                assert_eq!(g.holding.owned(), Some(d.span), "{d:?}");
                assert_eq!(g.holding.fenced(), None);
                assert_eq!(g.holding.incoming(), None);
                ranged.push(d.range_id);
            }
        }
        for (id, g) in &self.groups {
            if !ranged.contains(id) {
                assert_eq!(
                    g.holding.owned(),
                    None,
                    "group {id:?} holds a span no range names"
                );
                assert_eq!(g.holding.incoming(), None);
            }
        }
        for &pos in probes {
            let answering = self
                .groups
                .values()
                .filter(|g| g.holding.answers(pos).is_ok())
                .count();
            assert_eq!(
                answering, 1,
                "position {pos} answered by {answering} groups"
            );
        }
    }
}

/// A gateway's write of `value` at `pos` through `cache`: a miss fills from `Meta2`; a stale route
/// is refreshed once and retried. The group that took it and the refreshes made after a refusal,
/// or the refusal that stands.
fn route(
    world: &mut World,
    cache: &mut MetaCache,
    pos: Pos,
    value: u64,
) -> (Result<RangeId, RouteRefusal>, u32) {
    let seen = cache.lookup(pos).unwrap_or_else(|| {
        let d = world.resolve(pos);
        cache.fill(d);
        d
    });
    match world.write(&seen, pos, value) {
        Err(RouteRefusal::StaleRange { .. }) => {
            cache.invalidate(pos);
            let fresh = world.resolve(pos);
            cache.fill(fresh);
            (world.write(&fresh, pos, value), 1)
        }
        other => (other, 0),
    }
}

/// S14.2.1 (AC: 0 split-brain commits; every stale write refused and retried within one extra
/// lookup): 100 gateways cache the one range and hear of no change while it is split 20 times;
/// each writes between splits, and one writes into the moving span mid-cutover.
#[test]
fn s14_2_1_frozen_gateway_caches_never_commit_to_a_range_that_moved() {
    const GATEWAYS: usize = 100;
    const SPLITS: usize = 20;
    const WRITES: usize = 8;
    let mut world = World::new(SPLITS + 1);
    let budget = MetaCache::budget_for(SPLITS + 1).unwrap();
    let mut gateways: Vec<MetaCache> = (0..GATEWAYS)
        .map(|_| MetaCache::new(budget).unwrap())
        .collect();
    for g in &mut gateways {
        assert_eq!(g.fill(world.resolve(0)), Filled::New);
    }
    let mut rng = Rng(0x5eed_1421);
    // The oracle: the test's own cuts, each naming the range that begins there.
    let mut owners: BTreeMap<Pos, RangeId> = BTreeMap::from([(0, RangeId(1))]);
    let mut acked: BTreeMap<Pos, u64> = BTreeMap::new();
    let (mut writes, mut stale, mut held, mut wrong_group, mut retried_twice) = (0, 0, 0, 0, 0);
    for round in 0..=SPLITS {
        if round > 0 {
            let cut = loop {
                let c = rng.next();
                if c != 0 && !owners.contains_key(&c) {
                    break c;
                }
            };
            let intent = world.split_at(cut);
            world.shard_mut(cut).begin(intent).unwrap();
            let mut cutover = Cutover::new(intent);
            while let Some(step) = cutover.next() {
                if step == Step::Replay {
                    // Fenced: a frozen gateway's write into the moving span is held, not taken.
                    let seen = gateways[round % GATEWAYS]
                        .lookup(cut)
                        .unwrap_or_else(|| world.resolve(cut));
                    match world.write(&seen, cut, 0) {
                        Err(RouteRefusal::RangeHolding { .. }) => held += 1,
                        Err(RouteRefusal::StaleRange { .. }) => stale += 1,
                        other => panic!("a write into a fenced span: {other:?}"),
                    }
                }
                world.carry(step, &intent).unwrap();
                cutover.done(step).unwrap();
            }
            owners.insert(cut, intent.target());
        }
        for gateway in &mut gateways {
            for _ in 0..WRITES {
                let pos = rng.next();
                let value = rng.next() | 1;
                let (&lo, &owner) = owners.range(..=pos).next_back().unwrap();
                let hi = pos
                    .checked_add(1)
                    .and_then(|after| owners.range(after..).next())
                    .map_or(Pos::MAX, |(&next, _)| next - 1);
                let cached = gateway.lookup(pos);
                let is_stale =
                    cached.is_some_and(|d| d.range_id != owner || d.span != span(lo, hi));
                let (took, refreshes) = route(&mut world, gateway, pos, value);
                let took = took.unwrap();
                writes += 1;
                if took != owner {
                    wrong_group += 1;
                }
                if refreshes > 1 {
                    retried_twice += 1;
                }
                assert_eq!(
                    refreshes == 1,
                    is_stale,
                    "a stale route admitted, or a fresh one refused, at {pos}"
                );
                stale += u64::from(refreshes);
                acked.insert(pos, value);
            }
        }
    }
    let probes: Vec<Pos> = owners
        .keys()
        .flat_map(|&k| [k, k.saturating_sub(1)])
        .collect();
    world.check(&probes);
    let mut misplaced = 0;
    for (&pos, &value) in &acked {
        let owner = *owners.range(..=pos).next_back().unwrap().1;
        let holders: Vec<_> = world
            .groups
            .iter()
            .filter(|(_, g)| g.rows.contains_key(&pos))
            .collect();
        if holders.len() != 1 || *holders[0].0 != owner || holders[0].1.rows[&pos] != value {
            misplaced += 1;
        }
    }
    println!(
        "S14.2.1: {GATEWAYS} gateways, {SPLITS} splits, {writes} writes: {stale} stale routes refused \
         and retried after one lookup, {held} held mid-cutover, {wrong_group} taken by a group \
         not the key's, {misplaced} of {} acknowledged keys lost or misplaced",
        acked.len()
    );
    assert!(stale > 0, "no stale route was exercised");
    assert!(held > 0, "no write met a fence");
    assert_eq!(wrong_group, 0);
    assert_eq!(retried_twice, 0);
    assert_eq!(misplaced, 0);
}

/// Who crashes at the chosen step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Crash {
    /// The driver: its state is gone, and a new one takes the cutover up from the shard's record.
    Driver,
    /// The source's leader: its answer to the step is lost, and the step is asked again.
    SourceLeader,
    /// `Meta2`'s leader: likewise.
    Meta2Leader,
}

/// S14.2.2 (AC: 0 gaps, 0 overlaps, 0 lost acknowledged writes): over 2,000 seeds, a split or a
/// merge crashes once at a seeded step (applied or not before the crash), by the driver, the
/// source's leader or `Meta2`'s leader, with some cutovers given up before or after the crash,
/// while a gateway keeps writing; every one ends whole, pre-split or post-split.
#[test]
fn s14_2_2_a_cutover_crashed_at_any_step_ends_whole_on_one_side_of_its_commit() {
    const SEEDS: u64 = 2000;
    let third = u64::MAX / 3;
    let (mut flipped, mut given_up, mut acked_total) = (0u64, 0u64, 0usize);
    let mut committed_after_all = 0u64;
    let mut crashes = BTreeMap::new();
    for seed in 0..SEEDS {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let mut world = World::new(16);
        let first = world.split_at(third);
        world.run(first);
        let second = world.split_at(2 * third);
        world.run(second);
        let mut gateway = MetaCache::new(MetaCache::budget_for(8).unwrap()).unwrap();
        let mut acked: BTreeMap<Pos, u64> = BTreeMap::new();
        let write_some = |world: &mut World,
                          gateway: &mut MetaCache,
                          rng: &mut Rng,
                          acked: &mut BTreeMap<Pos, u64>| {
            for _ in 0..3 {
                let pos = rng.next();
                let value = rng.next() | 1;
                let (took, refreshes) = route(world, gateway, pos, value);
                assert!(refreshes <= 1);
                match took {
                    Ok(_) => {
                        acked.insert(pos, value);
                    }
                    Err(RouteRefusal::RangeHolding { .. }) => {}
                    Err(e) => panic!("seed {seed}: {e}"),
                }
            }
        };
        write_some(&mut world, &mut gateway, &mut rng, &mut acked);
        let intent = if seed % 2 == 0 {
            world.split_at(third + 1 + rng.below(third - 2))
        } else {
            world.merge_into_previous(third)
        };
        world.shard_mut(intent.moving().lo()).begin(intent).unwrap();
        let crash = match (seed / 2) % 3 {
            0 => Crash::Driver,
            1 => Crash::SourceLeader,
            _ => Crash::Meta2Leader,
        };
        *crashes.entry(format!("{crash:?}")).or_insert(0u64) += 1;
        let crash_at = rng.below(12);
        let applied = rng.below(2) == 0;
        // Any step a crash can come at, so a give-up can follow a lost `Commit` answer.
        let give_up_at = (seed % 5 == 0).then(|| rng.below(12));
        let give_up_after_crash = rng.below(3) == 0;
        let mut cutover = Cutover::new(intent);
        let mut n = 0;
        let mut forgotten = false;
        for _ in 0..32 {
            let Some(step) = cutover.next() else { break };
            write_some(&mut world, &mut gateway, &mut rng, &mut acked);
            if give_up_at == Some(n) && !cutover.flipped() {
                cutover.abandon().unwrap();
            }
            let step = cutover.next().unwrap_or(step);
            if n == crash_at {
                n += 1;
                if applied {
                    // Carried out before the crash; a refusal here is met again on the retry.
                    let _ = world.carry(step, &intent);
                }
                if crash == Crash::Driver {
                    let shard = world.shard(intent.moving().lo());
                    let Some(p) = shard.cutover(intent.op()) else {
                        forgotten = true;
                        break;
                    };
                    cutover = Cutover::recover(p.intent, p.state);
                    if give_up_after_crash && !cutover.flipped() {
                        let _ = cutover.abandon();
                    }
                }
                continue;
            }
            n += 1;
            match world.carry(step, &intent) {
                Ok(()) => cutover.done(step).unwrap(),
                Err(Failure::Route(RouteRefusal::Committed(_))) if step == Step::Abandon => {
                    cutover.committed_after_all().unwrap();
                    committed_after_all += 1;
                }
                Err(Failure::Route(r)) => panic!("seed {seed} {step:?}: {r}"),
                Err(Failure::Holding(r)) => panic!("seed {seed} {step:?}: {r}"),
            }
        }
        assert!(
            forgotten || cutover.next().is_none(),
            "seed {seed}: the cutover didn't end"
        );
        assert!(
            world
                .shard(intent.moving().lo())
                .cutover(intent.op())
                .is_none()
        );
        write_some(&mut world, &mut gateway, &mut rng, &mut acked);
        let moving = intent.moving();
        let probes = [
            0,
            third - 1,
            third,
            2 * third - 1,
            2 * third,
            moving.lo(),
            moving.lo().saturating_sub(1),
            moving.hi(),
            moving.hi().saturating_add(1),
            Pos::MAX,
        ];
        world.check(&probes);
        let at_moving = world.resolve(moving.lo());
        if at_moving.epoch.version == intent.op().0 {
            flipped += 1;
        } else {
            given_up += 1;
        }
        for (&pos, &value) in &acked {
            let owner = world.resolve(pos).range_id;
            assert_eq!(
                world.groups[&owner].rows.get(&pos),
                Some(&value),
                "seed {seed}: acknowledged write at {pos} lost"
            );
        }
        acked_total += acked.len();
    }
    println!(
        "S14.2.2: {SEEDS} seeds ({crashes:?}): {flipped} ended committed, {given_up} given up, \
         {committed_after_all} gave up only to find the commit made; \
         0 gaps, 0 overlaps, {acked_total} acknowledged writes all found at their owner"
    );
    assert!(flipped > 0 && given_up > 0);
    assert!(
        committed_after_all > 0,
        "no give-up met a commit whose answer was lost"
    );
}

/// Zipf(`theta`) over `n` ranks: its cumulative distribution.
fn zipf_cdf(n: usize, theta: f64) -> Vec<f64> {
    let mut cdf = Vec::with_capacity(n);
    let mut sum = 0.0;
    for rank in 1..=n {
        sum += 1.0 / (rank as f64).powf(theta);
        cdf.push(sum);
    }
    for c in &mut cdf {
        *c /= sum;
    }
    cdf
}

/// S14.2.3 (AC: a gateway's memory capped by its `MetaCacheBudget`, never by the ranges'
/// count; 0 refused fills): 500,000 ranges in eight `Meta2` shards under one root; a gateway with
/// a 16 MiB budget looks positions up with Zipfian skew (YCSB's constant, theta = 0.99, ranks
/// scrambled over the key space), filling on a miss.
#[test]
fn s14_2_3_a_gateway_cache_holds_its_budget_over_500k_ranges() {
    const RANGES: u64 = 500_000;
    const SHARDS: u64 = 8;
    const BUDGET: usize = 16 << 20;
    const THETA: f64 = 0.99;
    const LOOKUPS: usize = 2_000_000;
    let width = u64::MAX / RANGES;
    let descs: Vec<RangeDescriptor> = (0..RANGES)
        .map(|i| {
            let lo = i * width;
            let hi = if i == RANGES - 1 {
                Pos::MAX
            } else {
                lo + width - 1
            };
            RangeDescriptor {
                range_id: RangeId(i + 1),
                span: span(lo, hi),
                epoch: RangeEpoch {
                    version: 1,
                    conf_version: 0,
                },
                replicas: replicas(i % 1000),
            }
        })
        .collect();
    let mut meta1 = Meta1State::new(Meta2Id(0), SHARDS as usize).unwrap();
    let mut meta2 = BTreeMap::new();
    let mut rest = Meta2State::restore(Span::ALL, descs.iter().copied(), RANGES as usize).unwrap();
    let mut id = 0;
    for s in 1..SHARDS {
        let cut = descs[(s * (RANGES / SHARDS)) as usize].span.lo();
        let seen = meta1.locate(cut).unwrap();
        meta1.split(seen, cut, Meta2Id(s)).unwrap();
        let upper = rest.split_off(cut).unwrap();
        meta2.insert(Meta2Id(id), rest);
        rest = upper;
        id = s;
    }
    meta2.insert(Meta2Id(id), rest);
    meta1.check().unwrap();
    for s in meta1.shards() {
        meta2[&s.id].check().unwrap();
    }
    let resolve = |pos: Pos| meta2[&meta1.locate(pos).unwrap().id].lookup(pos).unwrap();

    let cdf = zipf_cdf(RANGES as usize, THETA);
    let mut rng = Rng(0x0005_1423);
    // ScrambledZipfian (Cooper et al., SoCC 2010): a rank's range is spread by a multiplier
    // coprime to the count, so the hot ranges are scattered over the key space.
    let scramble = |rank: u64| (rank.wrapping_mul(1_000_003)) % RANGES;
    let positions: Vec<Pos> = (0..LOOKUPS)
        .map(|_| {
            let u = rng.unit();
            let rank = cdf.partition_point(|&c| c < u).min(RANGES as usize - 1);
            let d = &descs[scramble(rank as u64) as usize];
            d.span.lo() + rng.below(width)
        })
        .collect();

    let rss_before = amphora::memory::resident();
    let mut cache = MetaCache::new(MetaCacheBudget { bytes: BUDGET }).unwrap();
    assert!(
        cache.charged_bytes() <= BUDGET,
        "{} > {BUDGET}",
        cache.charged_bytes()
    );
    let (warm, measured) = positions.split_at(LOOKUPS / 2);
    let mut refused = 0;
    let mut serve = |cache: &mut MetaCache, pos: Pos| -> bool {
        if let Some(d) = cache.lookup(pos) {
            assert!(d.span.contains(pos));
            return true;
        }
        let d = resolve(pos);
        if cache.fill(d) != Filled::New {
            refused += 1;
        }
        false
    };
    for &pos in warm {
        serve(&mut cache, pos);
    }
    let hits = measured
        .iter()
        .filter(|&&pos| serve(&mut cache, pos))
        .count();
    let hit_rate = hits as f64 / measured.len() as f64;
    assert!(cache.charged_bytes() <= BUDGET);
    let rss_after = amphora::memory::resident();

    // The best any cache of this many entries does on this distribution: it holds the most
    // probable ranges, whose share is the CDF at its capacity.
    let optimal = cdf[cache.capacity().min(cdf.len()) - 1];

    // Warm hits, timed in batches: the clock's tick is too coarse for one lookup.
    const BATCH: usize = 256;
    let warm_hits: Vec<Pos> = measured
        .iter()
        .copied()
        .filter(|&p| cache.lookup(p).is_some())
        .collect();
    let (batches, _) = warm_hits.as_chunks::<BATCH>();
    let mut per_op: Vec<f64> = batches
        .iter()
        .map(|batch| {
            let start = Instant::now();
            let mut sum = 0u64;
            for &p in batch {
                sum = sum.wrapping_add(
                    std::hint::black_box(cache.lookup(p)).map_or(0, |d| d.range_id.0),
                );
            }
            std::hint::black_box(sum);
            start.elapsed().as_nanos() as f64 / BATCH as f64
        })
        .collect();
    per_op.sort_by(f64::total_cmp);
    let at = |q: f64| per_op[((per_op.len() as f64 - 1.0) * q) as usize];
    let stats = cache.stats();
    println!(
        "S14.2.3: {RANGES} ranges in {SHARDS} Meta2 shards; budget {BUDGET} B -> {} entries ({} B \
         charged); Zipf theta {THETA}: hit rate {:.2}% (best possible for this capacity {:.2}%, \
         SIEVE at {:.1}% of it); {} fills, {} evictions, {refused} refused; warm hit {:.1} ns p50, \
         {:.1} ns p99 (per-op means of {} batches of {BATCH}); process RSS {:?} -> {:?} bytes",
        cache.capacity(),
        cache.charged_bytes(),
        hit_rate * 100.0,
        optimal * 100.0,
        hit_rate / optimal * 100.0,
        stats.fills,
        stats.evictions,
        at(0.5),
        at(0.99),
        per_op.len(),
        rss_before,
        rss_after,
    );
    assert_eq!(refused, 0);
    assert!(cache.len() <= cache.capacity());
    // SIEVE keeps within 5% of the best any cache of its size does on this (seeded) stream.
    assert!(hit_rate >= 0.95 * optimal, "{hit_rate} vs best {optimal}");

    // The hot working set: as many ranges as the budget holds, drawn with the same skew over
    // the same scrambled key space, by a fresh gateway warmed on the stream's first half.
    let hot = cache.capacity();
    let hot_mass = cdf[hot - 1];
    let hot_positions: Vec<Pos> = (0..LOOKUPS)
        .map(|_| {
            let u = rng.unit() * hot_mass;
            let rank = cdf.partition_point(|&c| c < u).min(hot - 1);
            let d = &descs[scramble(rank as u64) as usize];
            d.span.lo() + rng.below(width)
        })
        .collect();
    let mut hot_cache = MetaCache::new(MetaCacheBudget { bytes: BUDGET }).unwrap();
    let mut hot_hits = 0usize;
    for (i, &pos) in hot_positions.iter().enumerate() {
        let hit = hot_cache.lookup(pos).is_some();
        if !hit {
            assert_eq!(hot_cache.fill(resolve(pos)), Filled::New);
        }
        if hit && i >= LOOKUPS / 2 {
            hot_hits += 1;
        }
    }
    let hot_rate = hot_hits as f64 / (LOOKUPS - LOOKUPS / 2) as f64;
    println!(
        "S14.2.3: hot working set of {hot} ranges (Zipf theta {THETA}): hit rate {:.2}%, {} \
         evictions, {} B charged",
        hot_rate * 100.0,
        hot_cache.stats().evictions,
        hot_cache.charged_bytes()
    );
    assert!(hot_rate >= 0.98, "{hot_rate}");
    assert!(hot_cache.charged_bytes() <= BUDGET);
}

/// Range `id` over `lo..=hi` at `version`.
fn desc(id: u64, lo: Pos, hi: Pos, version: u64) -> RangeDescriptor {
    RangeDescriptor {
        range_id: RangeId(id),
        span: span(lo, hi),
        epoch: RangeEpoch {
            version,
            conf_version: 0,
        },
        replicas: replicas(id * 10),
    }
}

/// S14.2.2 (P2-1): a driver restarted after the commit takes the cutover up at `Activate`: it
/// reports the cutover flipped, refuses to give it up, and finishes forward.
#[test]
fn s14_2_2_a_driver_recovered_after_the_commit_resumes_at_activate_and_cannot_give_up() {
    let mut world = World::new(16);
    let cut = u64::MAX / 3;
    let intent = world.split_at(cut);
    world.shard_mut(cut).begin(intent).unwrap();
    let mut cutover = Cutover::new(intent);
    loop {
        let step = cutover.next().unwrap();
        world.carry(step, &intent).unwrap();
        cutover.done(step).unwrap();
        if step == Step::Commit {
            break;
        }
    }
    let shard = world.shard(cut);
    let p = shard.cutover(intent.op()).unwrap();
    assert_eq!(p.state, PendingState::Committed);
    let mut recovered = Cutover::recover(p.intent, p.state);
    assert!(recovered.flipped());
    assert_eq!(recovered.next(), Some(Step::Activate));
    assert_eq!(
        recovered.abandon(),
        Err(RouteRefusal::Committed(intent.op()))
    );
    while let Some(step) = recovered.next() {
        world.carry(step, &intent).unwrap();
        recovered.done(step).unwrap();
    }
    world.check(&[0, cut - 1, cut, Pos::MAX]);
    assert_eq!(world.resolve(cut).range_id, intent.target());
}

/// S14.2.2 (P2-1): a draining driver gives up any cutover it has not seen flip. When `Commit` was
/// made but its answer lost, `Meta2` refuses the give-up as committed, and the driver finishes
/// forward from `Activate` instead of asking to give up again.
#[test]
fn s14_2_2_a_draining_driver_whose_commit_answer_was_lost_finishes_forward() {
    let mut world = World::new(16);
    let cut = u64::MAX / 3;
    let intent = world.split_at(cut);
    world.shard_mut(cut).begin(intent).unwrap();
    let mut cutover = Cutover::new(intent);
    while cutover.next() != Some(Step::Commit) {
        let step = cutover.next().unwrap();
        world.carry(step, &intent).unwrap();
        cutover.done(step).unwrap();
    }
    world.carry(Step::Commit, &intent).unwrap();
    let mut refused_as_committed = 0;
    // Every step of both paths once: a driver that goes round again runs past it.
    let budget = 12;
    let mut steps = 0;
    while cutover.next().is_some() {
        assert!(steps < budget, "the draining driver did not end");
        steps += 1;
        if !cutover.flipped() {
            cutover.abandon().unwrap();
        }
        let step = cutover.next().unwrap();
        match world.carry(step, &intent) {
            Ok(()) => cutover.done(step).unwrap(),
            Err(Failure::Route(RouteRefusal::Committed(op))) if step == Step::Abandon => {
                assert_eq!(op, intent.op());
                cutover.committed_after_all().unwrap();
                refused_as_committed += 1;
                assert!(cutover.flipped());
                assert_eq!(cutover.next(), Some(Step::Activate));
            }
            Err(e) => panic!("{step:?}: {e:?}"),
        }
    }
    assert_eq!(refused_as_committed, 1);
    world.check(&[0, cut - 1, cut, Pos::MAX]);
    assert_eq!(world.resolve(cut).range_id, intent.target());
    assert_eq!(world.resolve(cut).epoch.version, intent.op().0);
}

/// S14.2.1 (P2-2): operation 0 is no operation: no range's epoch is older than it, so neither a
/// split nor a merge takes it.
#[test]
fn s14_2_1_operation_zero_is_refused() {
    let at0 = desc(1, 0, Pos::MAX, 0);
    let refused = Err(RouteRefusal::StaleOp {
        op: OpId(0),
        version: 0,
    });
    assert_eq!(
        Intent::split(OpId(0), at0, 100, RangeId(2), replicas(20)),
        refused
    );
    assert_eq!(
        Intent::merge(OpId(0), desc(1, 0, 99, 0), desc(2, 100, Pos::MAX, 0)),
        refused
    );
}

/// S14.2.1 (P2-2): a commit gives the ranges it makes its operation's version, so an operation no
/// newer than the ranges it changes is refused: their epochs would go back, and a gateway would
/// keep the replaced descriptor as the newer one.
#[test]
fn s14_2_1_an_operation_not_newer_than_the_ranges_it_changes_is_refused() {
    let at7 = desc(1, 0, Pos::MAX, 7);
    for op in [3, 7] {
        assert_eq!(
            Intent::split(OpId(op), at7, 100, RangeId(2), replicas(20)),
            Err(RouteRefusal::StaleOp {
                op: OpId(op),
                version: 7
            }),
            "split by op {op} of a range at version 7"
        );
    }
    assert!(Intent::split(OpId(8), at7, 100, RangeId(2), replicas(20)).is_ok());
    let left = desc(1, 0, 99, 7);
    let right = desc(2, 100, Pos::MAX, 9);
    for op in [7, 9] {
        assert_eq!(
            Intent::merge(OpId(op), left, right),
            Err(RouteRefusal::StaleOp {
                op: OpId(op),
                version: 9
            }),
            "merge by op {op} of ranges at versions 7 and 9"
        );
    }

    // The control: a newer operation's descriptor replaces the ones a gateway cached.
    let mut shard = Meta2State::restore(Span::ALL, [left, right], 4).unwrap();
    let mut gateway = MetaCache::new(MetaCache::budget_for(4).unwrap()).unwrap();
    assert_eq!(gateway.fill(left), Filled::New);
    assert_eq!(gateway.fill(right), Filled::New);
    let merge = Intent::merge(OpId(10), left, right).unwrap();
    shard.begin(merge).unwrap();
    shard.commit(OpId(10)).unwrap();
    let merged = shard.lookup(0).unwrap();
    assert_eq!(merged.epoch.version, 10);
    assert_eq!(gateway.fill(merged), Filled::New);
    assert_eq!(gateway.lookup(Pos::MAX), Some(merged));
    assert_eq!(gateway.len(), 1);
}

/// S14.2.1 (P2-3): shard ids are never used again, so the root refuses to split a shard off
/// under an id one of its shards has.
#[test]
fn s14_2_1_the_root_refuses_a_shard_id_it_already_has() {
    let mut meta1 = Meta1State::new(Meta2Id(1), 4).unwrap();
    let root = meta1.locate(0).unwrap();
    assert_eq!(
        meta1.split(root, 1 << 63, Meta2Id(1)),
        Err(RouteRefusal::ShardExists(Meta2Id(1)))
    );
    assert_eq!(meta1.len(), 1);
    let (left, _) = meta1.split(root, 1 << 63, Meta2Id(2)).unwrap();
    assert_eq!(
        meta1.split(left, 1 << 62, Meta2Id(2)),
        Err(RouteRefusal::ShardExists(Meta2Id(2)))
    );
    assert_eq!(meta1.len(), 2);
    meta1.check().unwrap();
}

/// S14.2.1 (P2-3): range ids are never used again, so a shard isn't restored over two ranges
/// sharing one: a route by either would reach the one group the id names.
#[test]
fn s14_2_1_a_shard_refuses_ranges_sharing_an_id() {
    assert_eq!(
        Meta2State::restore(Span::ALL, [desc(1, 0, 99, 1), desc(1, 100, Pos::MAX, 1)], 4)
            .map(|s| s.len()),
        Err(RouteRefusal::RangeExists(RangeId(1)))
    );
}

/// S14.2.1 (P2-3): a range doesn't merge with itself.
#[test]
fn s14_2_1_a_range_does_not_merge_with_itself() {
    assert_eq!(
        Intent::merge(OpId(2), desc(1, 0, 99, 1), desc(1, 100, Pos::MAX, 1)),
        Err(RouteRefusal::SameRange(RangeId(1)))
    );
    let at1 = desc(1, 0, Pos::MAX, 1);
    assert_eq!(
        Intent::split(OpId(2), at1, 100, RangeId(1), replicas(10)),
        Err(RouteRefusal::SameRange(RangeId(1)))
    );
}

/// S14.2.3 (P3): a fill refused as stale changes nothing: the older range it overlaps stays
/// cached beside the newer one, and every slot stays usable.
#[test]
fn s14_2_3_a_stale_fill_changes_nothing_in_the_cache() {
    let mut cache = MetaCache::new(MetaCache::budget_for(4).unwrap()).unwrap();
    let older = desc(1, 0, 99, 1);
    let newer = desc(2, 100, 199, 9);
    assert_eq!(cache.fill(older), Filled::New);
    assert_eq!(cache.fill(newer), Filled::New);
    let between = desc(3, 0, 199, 5);
    assert_eq!(cache.fill(between), Filled::Stale);
    assert_eq!(cache.lookup(50), Some(older));
    assert_eq!(cache.lookup(150), Some(newer));
    assert_eq!(cache.len(), 2);
    for i in 0..4 {
        let lo = 1000 + i * 100;
        assert_eq!(cache.fill(desc(10 + i, lo, lo + 99, 1)), Filled::New);
    }
    assert_eq!(cache.len(), cache.capacity());
}

/// S14.2.2 (P3): a split the shard has no room to commit is refused before its first step, not
/// at its commit after its source was fenced.
#[test]
fn s14_2_2_a_split_the_shard_has_no_room_to_commit_is_refused_when_it_begins() {
    let a = desc(1, 0, 99, 1);
    let b = desc(2, 100, Pos::MAX, 1);
    let mut shard = Meta2State::restore(Span::ALL, [a, b], 3).unwrap();
    let first = Intent::split(OpId(2), a, 50, RangeId(3), replicas(30)).unwrap();
    assert_eq!(shard.begin(first), Ok(Applied::New));
    let second = Intent::split(OpId(3), b, 150, RangeId(4), replicas(40)).unwrap();
    assert_eq!(shard.begin(second), Err(RouteRefusal::Full { limit: 3 }));
    assert!(shard.cutover(OpId(3)).is_none());
    assert_eq!(shard.commit(OpId(2)), Ok(Applied::New));
    assert_eq!(shard.len(), 3);
}

/// S14.2.2 (P3): a cutover given up isn't begun again: a driver asking again would run it forward
/// toward a commit the shard refuses.
#[test]
fn s14_2_2_a_given_up_cutover_is_not_begun_again() {
    let a = desc(1, 0, Pos::MAX, 1);
    let mut shard = Meta2State::restore(Span::ALL, [a], 4).unwrap();
    let given_up = Intent::split(OpId(2), a, 50, RangeId(2), replicas(20)).unwrap();
    shard.begin(given_up).unwrap();
    shard.abandon(OpId(2)).unwrap();
    assert_eq!(shard.begin(given_up), Err(RouteRefusal::Abandoned(OpId(2))));
}

/// Which cutover [`a_late_begin_of_an_ended_cutover_is_refused`] gives up.
#[derive(Debug, Clone, Copy)]
enum GivenUp {
    /// The one range splits at a third of the key space.
    Split,
    /// The range from a third of the key space on merges into the one before it.
    Merge,
}

/// S14.2.2 (P1): once a cutover is given up and ended, its groups take its steps as stale no-ops,
/// so a late duplicate of its `begin`, and any other operation no newer than it, is refused as
/// stale: begun again and committed, it would change the directory under groups that never moved,
/// and every write to either side would be refused as a stale route, refresh or not.
fn a_late_begin_of_an_ended_cutover_is_refused(kind: GivenUp) {
    let cut = u64::MAX / 3;
    let probes = [0, cut - 1, cut, Pos::MAX];
    let mut world = World::new(16);
    let start = |world: &mut World| match kind {
        GivenUp::Split => world.split_at(cut),
        GivenUp::Merge => world.merge_into_previous(cut),
    };
    // The owners of `probes` as the given-up cutover finds them.
    let owners = match kind {
        GivenUp::Split => [RangeId(1); 4],
        GivenUp::Merge => {
            let first = world.split_at(cut);
            world.run(first);
            [RangeId(1), RangeId(1), RangeId(2), RangeId(2)]
        }
    };
    // Operation ids grow but needn't be consecutive: room below the given-up one for an older id.
    world.next_op = 6;
    let given_up = start(&mut world);
    let op = given_up.op();
    assert_eq!(op, OpId(7));
    world.shard_mut(cut).begin(given_up).unwrap();
    let mut cutover = Cutover::new(given_up);
    while cutover.next() != Some(Step::Commit) {
        let step = cutover.next().unwrap();
        world.carry(step, &given_up).unwrap();
        cutover.done(step).unwrap();
    }
    cutover.abandon().unwrap();
    let mut back = Vec::new();
    while let Some(step) = cutover.next() {
        world.carry(step, &given_up).unwrap();
        cutover.done(step).unwrap();
        back.push(step);
    }
    assert_eq!(
        back,
        [Step::Abandon, Step::Unfence, Step::Discard, Step::End]
    );
    world.check(&probes);
    let before: Vec<_> = probes.iter().map(|&pos| world.resolve(pos)).collect();

    // The late duplicates, and the forward steps of a driver that still thinks it is running.
    let late_begin = world.shard_mut(cut).begin(given_up);
    let late_commit = world.shard_mut(cut).commit(op);
    for step in [Step::Activate, Step::Release, Step::End] {
        let _ = world.carry(step, &given_up);
    }
    let mut gateway = MetaCache::new(MetaCache::budget_for(4).unwrap()).unwrap();
    let took: Vec<_> = probes
        .iter()
        .map(|&pos| route(&mut world, &mut gateway, pos, pos | 1))
        .collect();
    assert_eq!(
        took,
        owners.map(|owner| (Ok(owner), 0)),
        "{kind:?}: writes after a late begin and commit of ended cutover {op:?}"
    );
    world.check(&probes);
    let after: Vec<_> = probes.iter().map(|&pos| world.resolve(pos)).collect();
    assert_eq!(after, before);
    assert_eq!(late_begin, Err(RouteRefusal::StaleOp { op, version: op.0 }));
    assert_eq!(late_commit, Err(RouteRefusal::NoCutover(op)));

    // Another intent under the ended id, and an older id never begun here: both stale.
    let first = world.resolve(0);
    let same_id = Intent::split(op, first, cut / 2, RangeId(90), replicas(900)).unwrap();
    let older = Intent::split(OpId(4), first, cut / 2, RangeId(91), replicas(910)).unwrap();
    for intent in [same_id, older] {
        assert_eq!(
            world.shard_mut(cut).begin(intent),
            Err(RouteRefusal::StaleOp {
                op: intent.op(),
                version: op.0
            }),
            "{kind:?}: begin of {:?}",
            intent.op()
        );
    }
    world.check(&probes);

    // The control: a newer operation begins and makes the change the given-up one would have.
    let newer = start(&mut world);
    assert!(newer.op() > op);
    world.run(newer);
    world.check(&probes);
    assert_eq!(world.resolve(cut).range_id, newer.target());
    assert_eq!(world.resolve(cut).epoch.version, newer.op().0);
}

/// S14.2.2 (P1): [`a_late_begin_of_an_ended_cutover_is_refused`], for a split.
#[test]
fn s14_2_2_a_late_begin_of_an_ended_split_is_refused_and_every_write_still_routes() {
    a_late_begin_of_an_ended_cutover_is_refused(GivenUp::Split);
}

/// S14.2.2 (P1): [`a_late_begin_of_an_ended_cutover_is_refused`], for a merge.
#[test]
fn s14_2_2_a_late_begin_of_an_ended_merge_is_refused_and_every_write_still_routes() {
    a_late_begin_of_an_ended_cutover_is_refused(GivenUp::Merge);
}

/// S14.2.2 (P1): a shard split off by the root refuses, as the shard it came from does, every
/// operation no newer than the last that shard began, on either side of the cut.
#[test]
fn s14_2_2_both_halves_of_a_split_off_shard_refuse_operations_no_newer_than_its_last() {
    let a = desc(1, 0, 99, 1);
    let b = desc(2, 100, Pos::MAX, 1);
    let mut lower = Meta2State::restore(Span::ALL, [a, b], 8).unwrap();
    let given_up = Intent::split(OpId(5), b, 150, RangeId(3), replicas(30)).unwrap();
    assert_eq!(lower.begin(given_up), Ok(Applied::New));
    lower.abandon(OpId(5)).unwrap();
    lower.end(OpId(5)).unwrap();
    let mut upper = lower.split_off(100).unwrap();
    let stale = |op: OpId| Err(RouteRefusal::StaleOp { op, version: 5 });
    assert_eq!(upper.begin(given_up), stale(OpId(5)));
    let older_upper = Intent::split(OpId(4), b, 150, RangeId(4), replicas(40)).unwrap();
    assert_eq!(upper.begin(older_upper), stale(OpId(4)));
    let older_lower = Intent::split(OpId(3), a, 50, RangeId(5), replicas(50)).unwrap();
    assert_eq!(lower.begin(older_lower), stale(OpId(3)));
    assert_eq!(upper.pending().count() + lower.pending().count(), 0);

    // The control: newer operations begin on both halves.
    let newer_upper = Intent::split(OpId(6), b, 150, RangeId(6), replicas(60)).unwrap();
    assert_eq!(upper.begin(newer_upper), Ok(Applied::New));
    let newer_lower = Intent::split(OpId(7), a, 50, RangeId(7), replicas(70)).unwrap();
    assert_eq!(lower.begin(newer_lower), Ok(Applied::New));
}

/// S14.2.2 (P1): a shard restored from its descriptors knows of no operation newer than their
/// versions; restored with the last operation it began, as its shell kept it, it still refuses a
/// late begin of a cutover given up and ended before the restart, which left no version behind.
#[test]
fn s14_2_2_a_shard_restored_with_its_last_operation_refuses_a_late_begin_of_an_ended_cutover() {
    let a = desc(1, 0, 99, 3);
    let b = desc(2, 100, Pos::MAX, 1);
    let mut shard = Meta2State::restore(Span::ALL, [a, b], 8).unwrap();
    assert_eq!(shard.last_op(), OpId(3));
    let given_up = Intent::split(OpId(5), b, 150, RangeId(3), replicas(30)).unwrap();
    shard.begin(given_up).unwrap();
    shard.abandon(OpId(5)).unwrap();
    shard.end(OpId(5)).unwrap();
    assert_eq!(shard.last_op(), OpId(5));
    let restored = |last_op| {
        Meta2State::restore_with_last_op(shard.span(), shard.ranges().copied(), 8, last_op).unwrap()
    };

    let mut after = restored(shard.last_op());
    let stale = |op: OpId| Err(RouteRefusal::StaleOp { op, version: 5 });
    assert_eq!(after.begin(given_up), stale(OpId(5)));
    let older = Intent::split(OpId(4), a, 50, RangeId(4), replicas(40)).unwrap();
    assert_eq!(after.begin(older), stale(OpId(4)));
    assert_eq!(after.pending().count(), 0);
    // A kept last operation older than a range's version is raised to it.
    assert_eq!(restored(OpId(2)).last_op(), OpId(3));

    // The control: a newer operation begins.
    let newer = Intent::split(OpId(6), b, 150, RangeId(5), replicas(50)).unwrap();
    assert_eq!(after.begin(newer), Ok(Applied::New));
    assert_eq!(after.last_op(), OpId(6));
}

/// S14.2.2 (P3): a driver asking again to begin a cutover whose commit was made is refused as
/// committed, not told the begin is already made: it takes the cutover up from its first step
/// after the commit, and finishes forward. Asked again while the cutover can still go either way,
/// the begin changes nothing.
#[test]
fn s14_2_2_a_begin_asked_again_after_the_commit_is_refused_as_committed_and_resumes_at_activate() {
    let mut world = World::new(16);
    let cut = u64::MAX / 3;
    let intent = world.split_at(cut);
    assert_eq!(world.shard_mut(cut).begin(intent), Ok(Applied::New));
    assert_eq!(world.shard_mut(cut).begin(intent), Ok(Applied::Already));
    let mut cutover = Cutover::new(intent);
    while cutover.next() != Some(Step::Activate) {
        let step = cutover.next().unwrap();
        world.carry(step, &intent).unwrap();
        cutover.done(step).unwrap();
    }
    assert_eq!(
        world.shard_mut(cut).begin(intent),
        Err(RouteRefusal::Committed(intent.op()))
    );
    let mut resumed = Cutover::recover(intent, PendingState::Committed);
    assert!(resumed.flipped());
    assert_eq!(resumed.next(), Some(Step::Activate));
    while let Some(step) = resumed.next() {
        world.carry(step, &intent).unwrap();
        resumed.done(step).unwrap();
    }
    world.check(&[0, cut - 1, cut, Pos::MAX]);
    assert_eq!(world.resolve(cut).range_id, intent.target());
    assert_eq!(world.resolve(cut).epoch.version, intent.op().0);
}

/// S14.2.2 (P5): a driver restarted after `Meta2` recorded the give-up takes the cutover up from
/// the shard's record at its first step after the give-up, and goes back.
#[test]
fn s14_2_2_a_driver_recovered_after_the_give_up_resumes_at_unfence() {
    let mut world = World::new(16);
    let cut = u64::MAX / 3;
    let intent = world.split_at(cut);
    let all = world.resolve(0);
    world.shard_mut(cut).begin(intent).unwrap();
    let mut cutover = Cutover::new(intent);
    while cutover.next() != Some(Step::Commit) {
        let step = cutover.next().unwrap();
        world.carry(step, &intent).unwrap();
        cutover.done(step).unwrap();
    }
    cutover.abandon().unwrap();
    world.carry(Step::Abandon, &intent).unwrap();
    let p = world.shard(cut).cutover(intent.op()).unwrap();
    assert_eq!(p.state, PendingState::Abandoned);
    let mut recovered = Cutover::recover(p.intent, p.state);
    assert!(!recovered.flipped());
    assert_eq!(recovered.next(), Some(Step::Unfence));
    while let Some(step) = recovered.next() {
        world.carry(step, &intent).unwrap();
        recovered.done(step).unwrap();
    }
    world.check(&[0, cut - 1, cut, Pos::MAX]);
    assert_eq!(world.resolve(cut), all);
}

/// S14.2.2 (P3): a cutover neither committed nor given up isn't forgotten: its groups still hold
/// its fence and what they took in.
#[test]
fn s14_2_2_an_open_cutover_is_not_ended() {
    let a = desc(1, 0, Pos::MAX, 1);
    let mut shard = Meta2State::restore(Span::ALL, [a], 4).unwrap();
    let open = Intent::split(OpId(2), a, 50, RangeId(2), replicas(20)).unwrap();
    shard.begin(open).unwrap();
    assert_eq!(shard.end(OpId(2)), Err(RouteRefusal::OutOfStep(OpId(2))));
    assert_eq!(
        shard.cutover(OpId(2)).map(|p| p.state),
        Some(PendingState::Active),
        "an open cutover was forgotten"
    );
    shard.abandon(OpId(2)).unwrap();
    assert_eq!(shard.end(OpId(2)), Ok(Applied::New));
    assert_eq!(shard.end(OpId(2)), Ok(Applied::Already));
}

/// S14.2.1 (P2-2): a range in a cutover keeps its replicas until the cutover ends, whatever the
/// cutover's operation.
#[test]
fn s14_2_1_a_range_in_a_cutover_keeps_its_replicas_until_it_ends() {
    let a = desc(1, 0, Pos::MAX, 1);
    let mut shard = Meta2State::restore(Span::ALL, [a], 4).unwrap();
    let intent = Intent::split(OpId(2), a, 50, RangeId(2), replicas(20)).unwrap();
    shard.begin(intent).unwrap();
    assert_eq!(
        shard.move_replicas(&a, replicas(40)),
        Err(RouteRefusal::Busy {
            range_id: RangeId(1)
        })
    );
    shard.abandon(OpId(2)).unwrap();
    shard.end(OpId(2)).unwrap();
    let moved = shard.move_replicas(&a, replicas(40)).unwrap();
    assert_eq!(moved.replicas, replicas(40));
    assert_eq!(moved.epoch.conf_version, 1);
}

/// S14.2.1: cuts at the key space's edges, before position 1 and before the last position, leave
/// one-position ranges that route, refuse a stale route, and merge back; a cut before position 0
/// leaves one side empty and is refused.
#[test]
fn s14_2_1_cuts_at_the_key_spaces_edges_route_every_edge_position() {
    let mut world = World::new(16);
    let all = world.resolve(0);
    assert_eq!(
        Intent::split(OpId(2), all, 0, RangeId(2), replicas(20)),
        Err(RouteRefusal::ContiguityViolation { at: 0 })
    );
    let mut gateway = MetaCache::new(MetaCache::budget_for(4).unwrap()).unwrap();
    assert_eq!(gateway.fill(all), Filled::New);
    let low = world.split_at(1);
    world.run(low);
    let high = world.split_at(Pos::MAX);
    world.run(high);
    let edges = [0, 1, Pos::MAX - 1, Pos::MAX];
    world.check(&edges);
    let owners = [RangeId(1), low.target(), low.target(), high.target()];
    for (&pos, &owner) in edges.iter().zip(&owners) {
        let (took, refreshes) = route(&mut world, &mut gateway, pos, pos | 1);
        assert_eq!(took, Ok(owner), "at {pos}");
        assert!(refreshes <= 1);
    }
    assert_eq!(world.resolve(0).span, span(0, 0));
    assert_eq!(world.resolve(Pos::MAX).span, span(Pos::MAX, Pos::MAX));

    let back = world.merge_into_previous(Pos::MAX);
    world.run(back);
    world.check(&edges);
    assert_eq!(world.resolve(Pos::MAX).span, span(1, Pos::MAX));
    assert_eq!(world.resolve(Pos::MAX).range_id, low.target());
    for &pos in &edges {
        let owner = world.resolve(pos).range_id;
        assert_eq!(world.groups[&owner].rows.get(&pos), Some(&(pos | 1)));
    }
}
