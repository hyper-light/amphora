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
use amphora::meta::meta2::Meta2State;
use amphora::meta::split::{Cutover, Intent, Step, apply};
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
                self.shard_mut(at).end(op);
                return Ok(());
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
                let hi = owners
                    .range(pos + 1..)
                    .next()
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
        let give_up_at = (seed % 5 == 0).then(|| rng.below(5));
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
                    cutover = Cutover::recover(p.intent, p.abandoned, shard.committed(&p.intent));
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

/// The process's resident set, in bytes, as `ps` reports it.
fn rss_bytes() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    let kib: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
    Some(kib * 1024)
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

    let rss_before = rss_bytes();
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
    let rss_after = rss_bytes();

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
