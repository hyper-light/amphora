//! Autonomous repair (docs/design/DISTRIBUTED.md item 15.4): deterministic, sleep-free scenarios
//! S15.4.1 (double-failure preemption), S15.4.2 (foreground spike yield), S15.4.3 (reboot flap vs
//! permanent death), the bit-rot scrubber, graceful drain under `QuorumGuard`, and the typed
//! refusals at every boundary. Time is simulated `now_ns`; chunk bytes live in an in-memory
//! `ChunkStore` that counts every read, write and delete independently of the coordinator, and
//! every rebuilt byte is compared with the stripe as first encoded.

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::cast_possible_truncation
    )
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use amphora::membership::{Incarnation, Member, RapidParams, ViewId, ViewSnapshot};
use amphora::placement::copyset::{DomainKind, FailureDomain};
use amphora::repair::{
    ChunkStore, DrainAction, DrainCensus, DrainState, HostState, HostedReplica, NodeDrain, Pace,
    PacerConfig, Ppm, RepairConfig, RepairCoordinator, RepairError, RepairPacer, RepairPriority,
    RepairReport, RepairStep, RepairTier, ScrubStep, Scrubber, StoreError, StripeRecord,
};
use amphora::reshard::{GroupId, NodeId};
use amphora_erasure::{Lrc, LrcProfile, ShardDigests};
use hyper_durable::{EvictionBudget, QuorumGuard, ShrinkDecision};

const SEC: u64 = 1_000_000_000;
const MS: u64 = 1_000_000;

#[derive(Default)]
struct MemStore {
    chunks: HashMap<(NodeId, u64, usize), Vec<u8>>,
    reads: u64,
    writes: u64,
    removes: u64,
    reads_by_stripe: HashMap<u64, u64>,
    /// Every read asked for, answered or not.
    reads_by_chunk: HashMap<(NodeId, u64, usize), u64>,
    refuse_writes: bool,
    /// Hosts whose disks keep a write with its first byte flipped.
    corrupt_writes_on: BTreeSet<NodeId>,
}

impl ChunkStore for MemStore {
    fn read(
        &mut self,
        host: NodeId,
        stripe: u64,
        shard: usize,
        out: &mut [u8],
    ) -> Result<(), StoreError> {
        *self
            .reads_by_chunk
            .entry((host, stripe, shard))
            .or_default() += 1;
        let bytes = self
            .chunks
            .get(&(host, stripe, shard))
            .ok_or(StoreError::Missing {
                host,
                stripe,
                shard,
            })?;
        if bytes.len() != out.len() {
            return Err(StoreError::LengthMismatch {
                host,
                stripe,
                shard,
                expected: out.len(),
                actual: bytes.len(),
            });
        }
        out.copy_from_slice(bytes);
        self.reads += 1;
        *self.reads_by_stripe.entry(stripe).or_default() += 1;
        Ok(())
    }

    fn write(
        &mut self,
        host: NodeId,
        stripe: u64,
        shard: usize,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        if self.refuse_writes {
            return Err(StoreError::Unreachable { host });
        }
        self.writes += 1;
        let mut kept = bytes.to_vec();
        if self.corrupt_writes_on.contains(&host) {
            kept[0] ^= 0xFF;
        }
        self.chunks.insert((host, stripe, shard), kept);
        Ok(())
    }

    fn remove(&mut self, host: NodeId, stripe: u64, shard: usize) -> Result<(), StoreError> {
        self.removes += 1;
        self.chunks
            .remove(&(host, stripe, shard))
            .map(|_| ())
            .ok_or(StoreError::Missing {
                host,
                stripe,
                shard,
            })
    }
}

fn own_rack(id: u64) -> FailureDomain {
    FailureDomain {
        region: 0,
        az: 0,
        rack: id as u32,
        host: id,
        switch_fate_id: id as u32,
    }
}

fn shared_racks(id: u64) -> FailureDomain {
    FailureDomain {
        region: 0,
        az: 0,
        rack: (id / 2) as u32,
        host: id,
        switch_fate_id: (id / 2) as u32,
    }
}

/// Shards of a stripe: seeded data shards, parities from the codec.
fn encode(lrc: &Lrc, seed: u64, shard_len: usize) -> Vec<Vec<u8>> {
    let profile = lrc.profile();
    let mut shards = vec![vec![0_u8; shard_len]; profile.total_shards()];
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for shard in shards.iter_mut().take(profile.data_shards()) {
        for byte in shard.iter_mut() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *byte = x as u8;
        }
    }
    let mut refs: Vec<&mut [u8]> = shards.iter_mut().map(Vec::as_mut_slice).collect();
    lrc.encode(&mut refs).unwrap();
    shards
}

fn quiet_pacer() -> RepairPacer {
    RepairPacer::new(PacerConfig {
        measured_max_bytes_per_sec: 1 << 40,
        target_p99_ns: 2 * MS,
        max_p99_ns: 5 * MS,
        max_nvme_queue_depth: 32,
        additive_increase_fraction: Ppm::new(100_000).unwrap(),
        multiplicative_decrease_factor: Ppm::new(500_000).unwrap(),
        min_tier0_floor_bytes_per_sec: 1 << 40,
    })
    .unwrap()
}

fn guard(max_evictions: u32, systemic_peers: Option<usize>) -> QuorumGuard {
    QuorumGuard::new(
        EvictionBudget {
            window: Duration::from_secs(60),
            max_evictions,
            systemic_peers,
        },
        true,
    )
}

struct Cell {
    coordinator: RepairCoordinator,
    store: MemStore,
    originals: BTreeMap<u64, Vec<Vec<u8>>>,
    hosts: Vec<NodeId>,
    now: u64,
    view: u64,
}

impl Cell {
    fn new(
        hosts: u64,
        domain: fn(u64) -> FailureDomain,
        fate_level: DomainKind,
        grace_ns: u64,
        guard: QuorumGuard,
        max_stripes: usize,
    ) -> Self {
        let config = RepairConfig {
            grace_window_ns: grace_ns,
            fate_level,
            max_stripes,
            max_shard_bytes: 4096,
        };
        let mut coordinator = RepairCoordinator::new(config, guard, quiet_pacer()).unwrap();
        for id in 0..hosts {
            coordinator.register_host(NodeId(id), domain(id)).unwrap();
        }
        let mut cell = Self {
            coordinator,
            store: MemStore::default(),
            originals: BTreeMap::new(),
            hosts: (0..hosts).map(NodeId).collect(),
            now: SEC,
            view: 0,
        };
        cell.view_without(&[]);
        cell
    }

    fn add_stripe(&mut self, lrc: &Lrc, id: u64, shard_len: usize, placement: Vec<NodeId>) {
        let shards = encode(lrc, id, shard_len);
        let refs: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
        for (shard, (host, bytes)) in placement.iter().zip(&shards).enumerate() {
            self.store.chunks.insert((*host, id, shard), bytes.clone());
        }
        self.coordinator
            .track_stripe(StripeRecord {
                stripe_id: id,
                profile: lrc.profile(),
                shard_len,
                placement,
                digests: ShardDigests::of(&refs),
            })
            .unwrap();
        self.originals.insert(id, shards);
    }

    fn view_without(&mut self, absent: &[u64]) -> amphora::repair::ViewChange {
        self.view += 1;
        let live = self
            .hosts
            .iter()
            .copied()
            .filter(|host| !absent.contains(&host.0))
            .collect();
        self.coordinator
            .apply_view(self.now, ViewId(self.view), &live)
            .unwrap()
    }

    /// Repairs until nothing is eligible, following the pacer's wake instants.
    fn drive(&mut self) -> Vec<RepairReport> {
        let mut reports = Vec::new();
        for _ in 0..1_000_000 {
            match self
                .coordinator
                .repair_next(self.now, &mut self.store)
                .unwrap()
            {
                RepairStep::Repaired(report) => reports.push(report),
                RepairStep::WakeAt(at) => self.now = at,
                RepairStep::Idle => return reports,
                other => panic!("unexpected step {other:?}"),
            }
        }
        panic!("repair did not settle");
    }

    /// One repair attempt, following the pacer's wake instants.
    fn attempt(&mut self) -> Result<RepairStep, RepairError> {
        loop {
            match self.coordinator.repair_next(self.now, &mut self.store) {
                Ok(RepairStep::WakeAt(at)) => self.now = at,
                other => return other,
            }
        }
    }

    fn step(&mut self) -> RepairReport {
        loop {
            match self
                .coordinator
                .repair_next(self.now, &mut self.store)
                .unwrap()
            {
                RepairStep::Repaired(report) => return report,
                RepairStep::WakeAt(at) => self.now = at,
                other => panic!("unexpected step {other:?}"),
            }
        }
    }

    /// Every shard of every stripe is on its placed host, byte for byte as first encoded.
    fn assert_intact(&self) {
        for (id, shards) in &self.originals {
            let record = self.coordinator.stripe(*id).unwrap();
            for (shard, (host, original)) in record.placement.iter().zip(shards).enumerate() {
                let held = self
                    .store
                    .chunks
                    .get(&(*host, *id, shard))
                    .unwrap_or_else(|| panic!("stripe {id} shard {shard} missing on {host:?}"));
                assert_eq!(held, original, "stripe {id} shard {shard} on {host:?}");
            }
        }
    }
}

/// S15.4.1 (DISTRIBUTED.md item 15.4): 10,000 one-missing LRC(12,2,2) stripes after host A dies in
/// a 64-host cell; repair starts in Tier 1; host B then dies, leaving 50 stripes two shards short.
/// Expect those 50 to jump the queue at once (no grace for Tier 0), be rebuilt before any other
/// Tier 1 stripe, every stripe repaired exactly once, and every byte back.
#[test]
fn s15_4_1_double_failure_priority_preemption() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(
        64,
        own_rack,
        DomainKind::Rack,
        grace,
        guard(8, None),
        10_000,
    );
    let host_a = 0_u64;
    let host_b = 1_u64;
    for stripe in 0..10_000_u64 {
        let mut placement = vec![NodeId(host_a)];
        if stripe >= 9_950 {
            placement.push(NodeId(host_b));
        }
        let mut j = 0;
        while placement.len() < 16 {
            placement.push(NodeId(2 + (stripe + j) % 62));
            j += 1;
        }
        cell.add_stripe(&lrc, stripe, 32, placement);
    }

    cell.view_without(&[host_a]);
    assert_eq!(
        cell.coordinator.queue().count(),
        0,
        "A is inside its grace window"
    );
    cell.now += grace;
    let tick = cell.coordinator.tick(cell.now).unwrap();
    assert_eq!(tick.declared_dead, vec![NodeId(host_a)]);
    assert_eq!(cell.coordinator.queue().count(), 10_000);

    let mut repaired: Vec<u64> = Vec::new();
    let mut onto_b = BTreeSet::new();
    for expected in 0..100_u64 {
        let report = cell.step();
        assert_eq!(report.tier, RepairTier::Degraded);
        assert_eq!(
            report.stripe_id, expected,
            "ties break on the lower stripe id"
        );
        assert_eq!(
            report.reads.count(),
            6,
            "one data shard reads its local group"
        );
        if report.placed[0].1 == NodeId(host_b) {
            onto_b.insert(report.stripe_id);
        }
        repaired.push(report.stripe_id);
    }

    let change = cell.view_without(&[host_a, host_b]);
    assert_eq!(change.departed, 1);
    let queue: Vec<RepairPriority> = cell.coordinator.queue().copied().collect();
    assert_eq!(queue.len(), 9_900, "an upgrade replaces its Tier 1 entry");
    let head: Vec<u64> = queue.iter().take(50).map(|p| p.stripe_id).collect();
    assert_eq!(head, (9_950..10_000).collect::<Vec<_>>());
    assert!(
        queue
            .iter()
            .take(50)
            .all(|p| p.tier() == RepairTier::Emergency)
    );
    assert!(
        queue
            .iter()
            .skip(50)
            .all(|p| p.tier() == RepairTier::Degraded)
    );

    for _ in 0..50 {
        let report = cell.step();
        assert_eq!(report.tier, RepairTier::Emergency);
        assert!(report.stripe_id >= 9_950);
        assert_eq!(
            report
                .placed
                .iter()
                .map(|(shard, _)| *shard)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
        repaired.push(report.stripe_id);
    }
    for report in cell.drive() {
        assert_eq!(report.tier, RepairTier::Degraded);
        repaired.push(report.stripe_id);
    }

    assert_eq!(repaired.len(), 10_000, "no stripe repaired twice");
    assert_eq!(
        repaired.iter().copied().collect::<BTreeSet<_>>().len(),
        10_000
    );
    assert_eq!(cell.coordinator.chunks_on(NodeId(host_a)), 0);
    assert_eq!(cell.store.writes, 10_050, "one write per rebuilt shard");
    assert_eq!(
        cell.coordinator.chunks_on(NodeId(host_b)),
        onto_b.len(),
        "shards rebuilt onto B before it died wait out B's grace window"
    );

    cell.now += grace;
    assert_eq!(
        cell.coordinator.tick(cell.now).unwrap().declared_dead,
        vec![NodeId(host_b)]
    );
    let second: BTreeSet<u64> = cell.drive().into_iter().map(|r| r.stripe_id).collect();
    assert_eq!(second, onto_b);
    assert_eq!(cell.coordinator.chunks_on(NodeId(host_b)), 0);
    assert_eq!(cell.coordinator.fate_violations(), 0);
    cell.assert_intact();
}

fn spike_pacer() -> RepairPacer {
    RepairPacer::new(PacerConfig {
        measured_max_bytes_per_sec: 1_000_000_000,
        target_p99_ns: 2 * MS,
        max_p99_ns: 5 * MS,
        max_nvme_queue_depth: 32,
        additive_increase_fraction: Ppm::new(100_000).unwrap(),
        multiplicative_decrease_factor: Ppm::new(500_000).unwrap(),
        min_tier0_floor_bytes_per_sec: 50_000_000,
    })
    .unwrap()
}

/// Admits `tier` transfers of `chunk` bytes from `from` until `until`, following the pacer's wake
/// instants; returns the bytes admitted.
fn transfer(pacer: &mut RepairPacer, tier: RepairTier, chunk: u64, from: u64, until: u64) -> u64 {
    let mut now = from;
    let mut bytes = 0;
    while now < until {
        match pacer.admit(now, tier, chunk).unwrap() {
            Pace::Go => bytes += chunk,
            Pace::WakeAt(at) => now = at,
            Pace::AwaitTelemetry => return bytes,
        }
    }
    bytes
}

/// S15.4.2 (DISTRIBUTED.md item 15.4): with Tier 1 repair at >= 80% of the measured spare
/// ceiling, a 5x foreground p99 and queue-depth spike drives Tier 1 to near zero within 500 ms
/// while Tier 0 keeps its floor; once the spike ends repair ramps back, in steps no larger than
/// the additive step, to >= 80% of the ceiling.
#[test]
fn s15_4_2_foreground_oltp_spike_yield_and_recovery() {
    let mut pacer = spike_pacer();
    let max = 1_000_000_000_u64;
    let chunk = 1 << 20;
    let sample = 50 * MS;
    let mut now = 0;
    for _ in 0..20 {
        now += sample;
        pacer.observe_foreground(now, MS, 4).unwrap();
    }
    assert_eq!(pacer.rate_bytes_per_sec(RepairTier::Degraded), max);
    let moved = transfer(&mut pacer, RepairTier::Degraded, chunk, now, now + SEC);
    assert!(moved * 10 >= max * 8, "{moved} bytes in a quiet second");
    now += SEC;

    let spike_start = now;
    for _ in 0..9 {
        now += sample;
        pacer.observe_foreground(now, 5 * 2 * MS, 5 * 32).unwrap();
    }
    assert!(now - spike_start < 500 * MS);
    let yielded = pacer.rate_bytes_per_sec(RepairTier::Degraded);
    assert!(
        yielded * 100 <= max,
        "Tier 1 at {yielded} B/s under the spike"
    );
    assert_eq!(
        pacer.rate_bytes_per_sec(RepairTier::Emergency),
        50_000_000,
        "Tier 0 keeps its floor"
    );
    let spike_tier1 = transfer(&mut pacer, RepairTier::Degraded, chunk, now, now + SEC / 2);
    assert!(
        spike_tier1 <= yielded / 2 + chunk,
        "{spike_tier1} Tier 1 bytes in the spike"
    );
    now += SEC / 2;
    let spike_tier0 = transfer(&mut pacer, RepairTier::Emergency, chunk, now, now + SEC / 2);
    assert!(
        spike_tier0 >= 50_000_000 / 2 - chunk,
        "{spike_tier0} Tier 0 bytes in the spike"
    );
    now += SEC / 2;

    let mut previous = pacer.rate_bytes_per_sec(RepairTier::Degraded);
    for _ in 0..20 {
        now += sample;
        pacer.observe_foreground(now, MS, 4).unwrap();
        let rate = pacer.rate_bytes_per_sec(RepairTier::Degraded);
        assert!(
            rate >= previous && rate - previous <= max / 10,
            "smooth ramp"
        );
        previous = rate;
    }
    assert!(previous * 10 >= max * 8);
    let recovered = transfer(&mut pacer, RepairTier::Degraded, chunk, now, now + SEC);
    assert!(
        recovered * 10 >= max * 8,
        "{recovered} bytes after the spike"
    );
}

/// S15.4.3 (DISTRIBUTED.md item 15.4): five hosts reboot one after another for 15 s each inside a
/// 30 s grace window: no bulk transfer starts and every stripe is whole on rejoin. A sixth host
/// then dies for good: once its window runs out its stripes are rebuilt many-to-many, each lost
/// data or local-parity shard from its 6 local-group peers, onto Fate-disjoint hosts, byte for
/// byte.
#[test]
fn s15_4_3_reboot_flap_vs_permanent_death() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(64, own_rack, DomainKind::Rack, grace, guard(8, None), 2_000);
    for stripe in 0..2_000_u64 {
        let placement = (0..16).map(|j| NodeId((stripe + j) % 64)).collect();
        cell.add_stripe(&lrc, stripe, 32, placement);
    }

    for host in [3_u64, 17, 29, 41, 55] {
        cell.view_without(&[host]);
        assert_eq!(
            cell.coordinator.next_wake_ns(cell.now),
            Some(cell.now + grace)
        );
        cell.now += 15 * SEC;
        let tick = cell.coordinator.tick(cell.now).unwrap();
        assert!(tick.declared_dead.is_empty());
        assert_eq!(
            cell.coordinator
                .repair_next(cell.now, &mut cell.store)
                .unwrap(),
            RepairStep::Idle
        );
        let change = cell.view_without(&[]);
        assert_eq!(change.rejoined, 1);
        assert_eq!(change.queued, 0);
        assert_eq!(
            cell.coordinator.host_state(NodeId(host)),
            Some(HostState::Live)
        );
    }
    assert_eq!(cell.store.writes, 0, "no bulk transfer for a reboot");
    assert_eq!(cell.store.reads, 0);
    assert_eq!(cell.coordinator.stats().hosts_declared_dead, 0);
    cell.assert_intact();

    let dead = 10_u64;
    let doomed: BTreeMap<u64, usize> = cell
        .originals
        .keys()
        .filter_map(|id| {
            let record = cell.coordinator.stripe(*id).unwrap();
            record
                .placement
                .iter()
                .position(|h| *h == NodeId(dead))
                .map(|s| (*id, s))
        })
        .collect();
    assert!(doomed.len() >= 500);
    cell.view_without(&[dead]);
    cell.now += grace - 1;
    assert!(
        cell.coordinator
            .tick(cell.now)
            .unwrap()
            .declared_dead
            .is_empty()
    );
    cell.now += 1;
    assert_eq!(
        cell.coordinator.tick(cell.now).unwrap().declared_dead,
        vec![NodeId(dead)]
    );
    cell.store.reads_by_stripe.clear();
    let reports = cell.drive();
    assert_eq!(
        reports.len(),
        doomed.len(),
        "each stripe of the dead host rebuilt once"
    );
    let mut targets = BTreeSet::new();
    for report in &reports {
        let lost = doomed[&report.stripe_id];
        assert_eq!(report.placed.len(), 1);
        assert_eq!(report.placed[0].0, lost);
        let expected_reads = if lost < 14 { 6 } else { 12 };
        assert_eq!(report.reads.count(), expected_reads, "shard {lost}");
        assert_eq!(
            cell.store.reads_by_stripe[&report.stripe_id],
            expected_reads as u64 + 1,
            "peer reads plus the write's read-back"
        );
        targets.insert(report.placed[0].1);
    }
    assert!(targets.len() >= 32, "rebuilt onto {} hosts", targets.len());
    assert!(!targets.contains(&NodeId(dead)));
    assert_eq!(cell.coordinator.chunks_on(NodeId(dead)), 0);
    assert_eq!(cell.coordinator.fate_violations(), 0);
    cell.assert_intact();
}

/// DISTRIBUTED.md item 15.4, "continuous background BLAKE3 scrubbing" (CRC-32C here, as written):
/// single bits flipped in data, local-parity and global-parity shards are every one found in one
/// cycle, no sound shard is flagged, each is rebuilt byte for byte (two in one stripe as Tier 0),
/// and a second cycle finds nothing.
#[test]
fn bit_rot_scrubber_detects_and_auto_heals_silent_corruptions() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let mut cell = Cell::new(24, own_rack, DomainKind::Rack, 30 * SEC, guard(8, None), 64);
    for stripe in 0..40_u64 {
        let placement = (0..16).map(|j| NodeId((stripe + j) % 24)).collect();
        cell.add_stripe(&lrc, stripe, 64, placement);
    }
    let flips: BTreeSet<(u64, usize)> = [
        (0, 0),
        (3, 5),
        (7, 11),
        (9, 12),
        (12, 13),
        (20, 14),
        (25, 15),
        (31, 2),
        (31, 3),
    ]
    .into_iter()
    .collect();
    for (bit, (stripe, shard)) in flips.iter().enumerate() {
        let host = cell.coordinator.stripe(*stripe).unwrap().placement[*shard];
        let bytes = cell.store.chunks.get_mut(&(host, *stripe, *shard)).unwrap();
        bytes[bit % 64] ^= 1 << (bit % 8);
    }

    let mut scrubber = Scrubber::new();
    let mut found = BTreeSet::new();
    let mut verified = 0;
    loop {
        match scrubber
            .step(cell.now, &mut cell.coordinator, &mut cell.store)
            .unwrap()
        {
            ScrubStep::Verified { .. } => verified += 1,
            ScrubStep::Corrupt { stripe_id, shard } => {
                found.insert((stripe_id, shard));
            }
            ScrubStep::WakeAt(at) => cell.now = at,
            ScrubStep::CycleComplete => break,
            other => panic!("unexpected scrub step {other:?}"),
        }
    }
    assert_eq!(found, flips, "every flip found, nothing else");
    assert_eq!(verified, 40 * 16 - flips.len());
    assert_eq!(scrubber.cycles(), 1);

    let reports = cell.drive();
    let mut healed = BTreeSet::new();
    for report in &reports {
        let tier = if report.stripe_id == 31 {
            RepairTier::Emergency
        } else {
            RepairTier::Degraded
        };
        assert_eq!(report.tier, tier, "stripe {}", report.stripe_id);
        for (shard, _) in &report.placed {
            healed.insert((report.stripe_id, *shard));
        }
    }
    assert_eq!(healed, flips);
    cell.assert_intact();

    let mut again = 0;
    loop {
        match scrubber
            .step(cell.now, &mut cell.coordinator, &mut cell.store)
            .unwrap()
        {
            ScrubStep::Verified { .. } => {}
            ScrubStep::Corrupt { .. } => again += 1,
            ScrubStep::WakeAt(at) => cell.now = at,
            ScrubStep::CycleComplete => break,
            other => panic!("unexpected scrub step {other:?}"),
        }
    }
    assert_eq!(again, 0);
}

/// DISTRIBUTED.md item 15.4, "Graceful Zero-Impact Node Drain": leadership leaves first; removing
/// a voter of a 3- or 5-voter group without its replacement is refused by `QuorumGuard`
/// (`EvenQuorumCliff`) until the joint replacement is promoted; every chunk moves to a
/// Fate-disjoint host; and `SafeToPowerOff` comes only after two empty censuses.
#[test]
fn graceful_node_drain_zero_downtime_quorum_guard_and_fate_safety() {
    let lrc = Lrc::new(LrcProfile::Lrc4_2_1);
    let mut cell = Cell::new(
        24,
        shared_racks,
        DomainKind::Rack,
        30 * SEC,
        guard(8, None),
        64,
    );
    for stripe in 0..40_u64 {
        let placement = (0..7)
            .map(|j| NodeId(2 * ((stripe + j) % 12) + stripe % 2))
            .collect();
        cell.add_stripe(&lrc, stripe, 32, placement);
    }
    assert_eq!(cell.coordinator.fate_violations(), 0);
    let node = NodeId(0);
    let quorum_guard = *cell.coordinator.guard();
    let mut drain = NodeDrain::new(node);
    let actions = drain
        .begin(&[
            HostedReplica {
                group: GroupId(1),
                voters: 3,
                leader: true,
            },
            HostedReplica {
                group: GroupId(2),
                voters: 5,
                leader: false,
            },
            HostedReplica {
                group: GroupId(3),
                voters: 3,
                leader: true,
            },
        ])
        .unwrap();
    assert_eq!(
        actions,
        vec![
            DrainAction::TransferLeadership { group: GroupId(1) },
            DrainAction::TransferLeadership { group: GroupId(3) },
        ]
    );
    assert!(matches!(
        drain.remove_replica(&quorum_guard, GroupId(2), true),
        Err(RepairError::DrainTransition {
            state: DrainState::Draining,
            ..
        })
    ));
    assert!(drain.leadership_transferred(GroupId(1)).unwrap().is_empty());
    let replace = drain.leadership_transferred(GroupId(3)).unwrap();
    assert_eq!(drain.state(), DrainState::LeadershipTransferred);
    assert_eq!(replace.len(), 3);

    assert_eq!(
        drain
            .remove_replica(&quorum_guard, GroupId(1), false)
            .unwrap(),
        ShrinkDecision::EvenQuorumCliff {
            before: 3,
            after: 2
        }
    );
    assert_eq!(drain.state(), DrainState::BlockedByQuorumGuard);
    assert_eq!(
        drain
            .remove_replica(&quorum_guard, GroupId(2), false)
            .unwrap(),
        ShrinkDecision::EvenQuorumCliff {
            before: 5,
            after: 4
        }
    );
    assert_eq!(drain.remaining_replicas(), 3);
    for group in [1, 2, 3] {
        assert_eq!(
            drain
                .remove_replica(&quorum_guard, GroupId(group), true)
                .unwrap(),
            ShrinkDecision::Allow
        );
    }
    assert_eq!(drain.state(), DrainState::Replicating);
    assert_eq!(drain.remaining_replicas(), 0);

    let held = cell
        .originals
        .keys()
        .filter(|id| {
            cell.coordinator
                .stripe(**id)
                .unwrap()
                .placement
                .contains(&node)
        })
        .count();
    assert!(held > 0);
    let chunks = cell.coordinator.begin_drain(node).unwrap();
    assert_eq!(chunks, held);
    assert_eq!(
        cell.coordinator.begin_drain(node),
        Err(RepairError::AlreadyDraining { host: node })
    );
    let census = |cell: &Cell| DrainCensus {
        live_leaders: 0,
        live_replicas: 0,
        sole_or_unreplaced_chunks: cell.coordinator.chunks_on(node),
        fate_violations: cell.coordinator.fate_violations(),
    };
    assert!(matches!(
        drain.verify(census(&cell)),
        Err(RepairError::DrainNotEmpty { .. })
    ));
    assert_eq!(drain.state(), DrainState::Replicating);

    let reports = cell.drive();
    assert_eq!(reports.len(), held);
    for report in &reports {
        assert_eq!(report.tier, RepairTier::Background);
        assert_eq!(
            report.reads.count(),
            1,
            "a move reads the draining copy only"
        );
        assert!(report.unreleased.is_empty());
    }
    assert_eq!(cell.coordinator.chunks_on(node), 0);
    assert_eq!(cell.coordinator.fate_violations(), 0);
    assert!(cell.store.chunks.keys().all(|(host, _, _)| *host != node));
    cell.assert_intact();

    assert!(drain.verify(census(&cell)).unwrap().is_empty());
    assert_eq!(drain.state(), DrainState::VerifiedEmpty);
    assert_eq!(
        drain.verify(census(&cell)).unwrap(),
        vec![DrainAction::PowerOff]
    );
    assert_eq!(drain.state(), DrainState::SafeToPowerOff);
    assert!(drain.abort().is_err());
}

/// DISTRIBUTED.md item 15.4, `QuorumGuard` `FrozenSystemic`: three hosts vanishing at once at a
/// three-peer systemic threshold are not declared dead, so only stripes left two or more shards
/// short (Tier 0) are rebuilt; once two rejoin, the third is declared dead and its remaining
/// stripes rebuilt as Tier 1.
#[test]
fn systemic_partition_freezes_non_emergency_churn() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(32, own_rack, DomainKind::Rack, grace, guard(8, Some(3)), 64);
    for stripe in 0..40_u64 {
        let placement = (0..16).map(|j| NodeId((stripe + j) % 32)).collect();
        cell.add_stripe(&lrc, stripe, 32, placement);
    }
    let partitioned = [0_u64, 1, 2];
    let short_by = |cell: &Cell, id: u64| {
        let record = cell.coordinator.stripe(id).unwrap();
        record
            .placement
            .iter()
            .filter(|h| partitioned.contains(&h.0))
            .count()
    };
    let doubly_short: BTreeSet<u64> = cell
        .originals
        .keys()
        .copied()
        .filter(|id| short_by(&cell, *id) >= 2)
        .collect();
    let singly_short = cell
        .originals
        .keys()
        .filter(|id| short_by(&cell, **id) == 1)
        .count();
    assert!(!doubly_short.is_empty() && singly_short > 0);
    cell.view_without(&partitioned);
    cell.now += grace;
    let tick = cell.coordinator.tick(cell.now).unwrap();
    assert!(tick.declared_dead.is_empty());
    assert_eq!(tick.frozen_systemic, 3);
    let emergency: BTreeSet<u64> = cell
        .drive()
        .into_iter()
        .map(|report| {
            assert_eq!(report.tier, RepairTier::Emergency);
            report.stripe_id
        })
        .collect();
    assert_eq!(emergency, doubly_short, "only Tier 0 moves while frozen");
    let writes_while_frozen = cell.store.writes;

    cell.view_without(&[2]);
    cell.now += grace;
    assert_eq!(
        cell.coordinator.tick(cell.now).unwrap().declared_dead,
        vec![NodeId(2)]
    );
    let rebuilt = cell.drive();
    assert!(!rebuilt.is_empty());
    assert!(rebuilt.iter().all(|r| r.tier == RepairTier::Degraded));
    assert!(cell.store.writes > writes_while_frozen);
    assert_eq!(cell.coordinator.chunks_on(NodeId(2)), 0);
    assert_eq!(cell.coordinator.fate_violations(), 0);
}

/// DISTRIBUTED.md item 15.4 (rebuild reads verified against digests): a rebuild that finds a
/// local-group peer silently corrupt quarantines it and widens to rebuild both; when the write
/// then fails, the stripe stays queued at its upgraded priority (two missing, Tier 0) with its
/// placement unchanged, and the next attempt restores both byte for byte.
#[test]
fn rebuild_widens_past_corrupt_peer_and_keeps_true_priority_on_failed_write() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, grace, guard(8, None), 4);
    let placement: Vec<NodeId> = (0..16).map(NodeId).collect();
    cell.add_stripe(&lrc, 1, 64, placement.clone());
    cell.store.chunks.get_mut(&(NodeId(3), 1, 3)).unwrap()[10] ^= 0x10;
    cell.view_without(&[0]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();
    let head = *cell.coordinator.queue().next().unwrap();
    assert_eq!(
        (head.missing_chunks, head.tier()),
        (1, RepairTier::Degraded)
    );

    cell.store.refuse_writes = true;
    assert!(matches!(cell.attempt(), Err(RepairError::Store(_))));
    let head = *cell.coordinator.queue().next().unwrap();
    assert_eq!(
        (head.missing_chunks, head.tier()),
        (2, RepairTier::Emergency),
        "the corrupt peer counts as missing"
    );
    assert_eq!(cell.coordinator.stripe(1).unwrap().placement, placement);
    assert_eq!(cell.coordinator.stats().quarantined, 1);

    cell.store.refuse_writes = false;
    let report = cell.step();
    assert_eq!(report.tier, RepairTier::Emergency);
    assert_eq!(
        report
            .placed
            .iter()
            .map(|(shard, _)| *shard)
            .collect::<Vec<_>>(),
        vec![0, 3]
    );
    assert_eq!(cell.coordinator.queue().count(), 0);
    cell.assert_intact();
}

/// DISTRIBUTED.md item 15.4 `RepairPriority`: sorted order is more missing first, then smaller
/// fault margin, then lower stripe id; LRC(12,2,2) (any 3 losses rebuildable) is Tier 1 one shard
/// short and Tier 0 two short; LRC(4,2,1) (any 2) is Tier 0 already one short.
#[test]
fn repair_priority_orders_by_redundancy_then_margin_then_id() {
    let p = |stripe, profile, missing| RepairPriority::new(stripe, profile, missing).unwrap();
    let wide = LrcProfile::Lrc12_2_2;
    let narrow = LrcProfile::Lrc4_2_1;
    let mut queue = [
        p(5, wide, 1),
        p(9, wide, 2),
        p(3, wide, 1),
        p(1, wide, 0),
        p(8, narrow, 1),
    ];
    queue.sort();
    let order: Vec<u64> = queue.iter().map(|q| q.stripe_id).collect();
    assert_eq!(order, vec![9, 8, 3, 5, 1]);
    assert_eq!(p(0, wide, 0).tier(), RepairTier::Background);
    assert_eq!(p(0, wide, 1).tier(), RepairTier::Degraded);
    assert_eq!(p(0, wide, 1).remaining_fault_margin(), 2);
    assert_eq!(p(0, wide, 2).tier(), RepairTier::Emergency);
    assert_eq!(p(0, wide, 4).remaining_fault_margin(), 0);
    assert_eq!(p(0, narrow, 1).tier(), RepairTier::Emergency);
    assert_eq!(p(0, narrow, 1).remaining_fault_margin(), 1);
}

/// DISTRIBUTED.md item 15.4 and CLAUDE.md §3: every bad config, stale view, duplicate, overflow
/// and placement the cell can't satisfy is a typed refusal, never a panic.
#[test]
fn boundary_validation_and_typed_refusals() {
    let config = |measured: u64, floor: u64, keep: u32| PacerConfig {
        measured_max_bytes_per_sec: measured,
        target_p99_ns: 2 * MS,
        max_p99_ns: 5 * MS,
        max_nvme_queue_depth: 32,
        additive_increase_fraction: Ppm::new(100_000).unwrap(),
        multiplicative_decrease_factor: Ppm::new(keep).unwrap(),
        min_tier0_floor_bytes_per_sec: floor,
    };
    assert!(matches!(
        RepairPacer::new(config(0, 0, 500_000)),
        Err(RepairError::ZeroConfig { .. })
    ));
    assert!(matches!(
        RepairPacer::new(config(1_000, 2_000, 500_000)),
        Err(RepairError::ConfigAboveBound { .. })
    ));
    assert!(matches!(
        RepairPacer::new(config(1_000, 10, 1_000_000)),
        Err(RepairError::ConfigAboveBound { .. })
    ));
    assert!(matches!(
        RepairPacer::new(config(5, 1, 500_000)),
        Err(RepairError::ZeroConfig { .. })
    ));
    assert!(matches!(
        Ppm::new(1_000_001),
        Err(RepairError::ConfigAboveBound { .. })
    ));
    let mut pacer = spike_pacer();
    pacer.observe_foreground(10 * MS, MS, 1).unwrap();
    assert_eq!(
        pacer.admit(5 * MS, RepairTier::Degraded, 1),
        Err(RepairError::ClockRegressed {
            last_ns: 10 * MS,
            now_ns: 5 * MS
        })
    );
    let mut halted = RepairPacer::new(config(1_000_000, 10, 0)).unwrap();
    halted.observe_foreground(MS, 10 * MS, 1).unwrap();
    assert_eq!(
        halted.admit(MS, RepairTier::Degraded, 1),
        Ok(Pace::AwaitTelemetry)
    );
    assert_eq!(halted.admit(MS, RepairTier::Emergency, 1), Ok(Pace::Go));

    let repair_config = |grace, stripes, shard| RepairConfig {
        grace_window_ns: grace,
        fate_level: DomainKind::Rack,
        max_stripes: stripes,
        max_shard_bytes: shard,
    };
    for bad in [
        repair_config(0, 1, 1),
        repair_config(1, 0, 1),
        repair_config(1, 1, 0),
    ] {
        assert!(matches!(
            RepairCoordinator::new(bad, guard(1, None), quiet_pacer()),
            Err(RepairError::ZeroConfig { .. })
        ));
    }
    assert!(matches!(
        RepairCoordinator::new(repair_config(1, 1, 1), guard(0, None), quiet_pacer()),
        Err(RepairError::ZeroConfig { .. })
    ));

    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let mut cell = Cell::new(16, own_rack, DomainKind::Rack, 30 * SEC, guard(8, None), 2);
    assert_eq!(
        cell.coordinator.register_host(NodeId(3), own_rack(3)),
        Err(RepairError::DuplicateHost { host: NodeId(3) })
    );
    let current = ViewId(cell.view);
    for offered in [current, ViewId(cell.view - 1)] {
        assert_eq!(
            cell.coordinator
                .apply_view(cell.now, offered, &BTreeSet::new()),
            Err(RepairError::StaleView { current, offered })
        );
    }
    let shards = encode(&lrc, 7, 16);
    let refs: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
    let record = |id, placement: Vec<NodeId>, shard_len| StripeRecord {
        stripe_id: id,
        profile: LrcProfile::Lrc12_2_2,
        shard_len,
        placement,
        digests: ShardDigests::of(&refs),
    };
    let all: Vec<NodeId> = (0..16).map(NodeId).collect();
    assert!(matches!(
        cell.coordinator
            .track_stripe(record(7, all[..15].to_vec(), 16)),
        Err(RepairError::MalformedStripe { stripe: 7, .. })
    ));
    let mut stray = all.clone();
    stray[4] = NodeId(99);
    assert_eq!(
        cell.coordinator.track_stripe(record(7, stray, 16)),
        Err(RepairError::UnknownHost { host: NodeId(99) })
    );
    assert!(matches!(
        cell.coordinator.track_stripe(record(7, all.clone(), 8192)),
        Err(RepairError::ShardTooLarge { stripe: 7, .. })
    ));
    cell.add_stripe(&lrc, 7, 16, all.clone());
    assert_eq!(
        cell.coordinator.track_stripe(record(7, all.clone(), 16)),
        Err(RepairError::DuplicateStripe { stripe: 7 })
    );
    cell.add_stripe(&lrc, 8, 16, all.clone());
    assert_eq!(
        cell.coordinator.track_stripe(record(9, all.clone(), 16)),
        Err(RepairError::StripeCapacity { max: 2 })
    );
    assert_eq!(
        cell.coordinator.abort_drain(NodeId(2)),
        Err(RepairError::NotDraining { host: NodeId(2) })
    );
    assert!(matches!(
        cell.coordinator.quarantine(7, 16),
        Err(RepairError::Codec { stripe: 7, .. })
    ));

    cell.view_without(&[5]);
    cell.now += 30 * SEC;
    cell.coordinator.tick(cell.now).unwrap();
    assert_eq!(
        cell.coordinator.begin_drain(NodeId(5)),
        Err(RepairError::NotLive { host: NodeId(5) })
    );
    assert_eq!(
        cell.attempt(),
        Err(RepairError::NoFateDisjointHost {
            stripe: 7,
            shard: 5
        })
    );
    assert_eq!(
        cell.attempt(),
        Err(RepairError::NoFateDisjointHost {
            stripe: 8,
            shard: 5
        })
    );
    assert_eq!(cell.coordinator.queue().count(), 0, "refused stripes park");
    assert_eq!(cell.store.writes, 0);

    cell.coordinator
        .register_host(NodeId(16), own_rack(16))
        .unwrap();
    cell.hosts.push(NodeId(16));
    cell.view_without(&[5]);
    let reports = cell.drive();
    assert_eq!(reports.len(), 2);
    assert!(reports.iter().all(|r| r.placed == vec![(5, NodeId(16))]));
    cell.assert_intact();

    let params = RapidParams::new(
        RapidParams::PAPER_K,
        RapidParams::PAPER_H,
        RapidParams::PAPER_L,
    )
    .unwrap();
    let snapshot = ViewSnapshot {
        view_id: ViewId(cell.view + 1),
        params,
        members: cell
            .hosts
            .iter()
            .map(|node_id| Member {
                node_id: *node_id,
                incarnation: Incarnation(0),
            })
            .collect(),
        evicted_incarnations: Vec::new(),
    };
    let change = cell
        .coordinator
        .apply_snapshot(cell.now, &snapshot)
        .unwrap();
    assert_eq!(change.rejoined, 1, "the dead host is back in the snapshot");
    assert_eq!(
        cell.coordinator.host_state(NodeId(5)),
        Some(HostState::Live)
    );
    assert_eq!(
        cell.coordinator.apply_snapshot(cell.now, &snapshot),
        Err(RepairError::StaleView {
            current: snapshot.view_id,
            offered: snapshot.view_id
        })
    );

    let mut drain = NodeDrain::new(NodeId(1));
    drain
        .begin(&[HostedReplica {
            group: GroupId(4),
            voters: 1,
            leader: false,
        }])
        .unwrap();
    assert_eq!(
        drain.remove_replica(&guard(1, None), GroupId(4), false),
        Err(RepairError::SoleReplica { group: GroupId(4) })
    );
    assert_eq!(
        drain.remove_replica(&guard(1, None), GroupId(5), true),
        Err(RepairError::UnknownGroup { group: GroupId(5) })
    );
    assert!(matches!(
        drain.begin(&[]),
        Err(RepairError::DrainTransition { .. })
    ));
}

/// Chunks of `stripe` the store holds on a host its placement does not name.
fn off_placement(cell: &Cell, stripe: u64) -> Vec<(NodeId, usize)> {
    let record = cell.coordinator.stripe(stripe).unwrap();
    let mut strays: Vec<(NodeId, usize)> = cell
        .store
        .chunks
        .keys()
        .filter(|(host, id, shard)| *id == stripe && record.placement[*shard] != *host)
        .map(|(host, _, shard)| (*host, *shard))
        .collect();
    strays.sort_unstable();
    strays
}

/// DISTRIBUTED.md item 15.4 (REV-W2-10 P1): a live spare whose disk corrupts every write does not
/// stall the cell. Five stripes lose host 0, and the least-loaded spare, host 16, reads back wrong.
/// Expect all five rebuilt onto spares 17..19, host 16 tried once and its bad copy deleted, and
/// every byte back.
#[test]
fn broken_write_target_is_passed_over_and_its_copy_removed() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, grace, guard(8, None), 8);
    let placement: Vec<NodeId> = (0..16).map(NodeId).collect();
    for stripe in 1..=5 {
        cell.add_stripe(&lrc, stripe, 64, placement.clone());
    }
    cell.store.corrupt_writes_on.insert(NodeId(16));
    cell.view_without(&[0]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();

    let reports = cell.drive();
    let mut repaired: Vec<u64> = reports.iter().map(|r| r.stripe_id).collect();
    repaired.sort_unstable();
    assert_eq!(repaired, vec![1, 2, 3, 4, 5]);
    assert!(
        reports
            .iter()
            .all(|r| r.placed.len() == 1 && r.placed[0].0 == 0 && r.placed[0].1 != NodeId(16))
    );
    assert_eq!(
        cell.coordinator.stats().write_failures,
        1,
        "a host that failed a write is the last resort"
    );
    assert!(
        !cell
            .store
            .chunks
            .keys()
            .any(|(host, _, _)| *host == NodeId(16)),
        "the bad copy is deleted"
    );
    cell.assert_intact();
    assert_eq!(cell.coordinator.clear_write_failures(), 1);
    assert_eq!(cell.coordinator.clear_write_failures(), 0);
}

/// DISTRIBUTED.md item 15.4 (REV-W2-10 P1): a stripe whose rebuilt bytes miss their recorded
/// digest is parked, not retried ahead of everything else. Stripe 1's digest of shard 0 is wrong
/// and host 0 dies. Expect `RebuildMismatch` for stripe 1 once, then stripes 2..5 rebuilt.
#[test]
fn rebuild_mismatch_parks_its_stripe_and_the_rest_repair() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, grace, guard(8, None), 8);
    let placement: Vec<NodeId> = (0..16).map(NodeId).collect();
    let shards = encode(&lrc, 1, 64);
    let refs: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
    let mut digests = ShardDigests::of(&refs).as_slice().to_vec();
    digests[0] ^= 0xDEAD_BEEF;
    for (shard, (host, bytes)) in placement.iter().zip(&shards).enumerate() {
        cell.store.chunks.insert((*host, 1, shard), bytes.clone());
    }
    cell.coordinator
        .track_stripe(StripeRecord {
            stripe_id: 1,
            profile: LrcProfile::Lrc12_2_2,
            shard_len: 64,
            placement: placement.clone(),
            digests: ShardDigests::from_digests(digests),
        })
        .unwrap();
    for stripe in 2..=5 {
        cell.add_stripe(&lrc, stripe, 64, placement.clone());
    }
    cell.view_without(&[0]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();

    assert_eq!(
        cell.attempt(),
        Err(RepairError::RebuildMismatch {
            stripe: 1,
            shard: 0
        })
    );
    let repaired: Vec<u64> = cell.drive().iter().map(|r| r.stripe_id).collect();
    assert_eq!(repaired, vec![2, 3, 4, 5]);
    assert_eq!(cell.coordinator.stripe(1).unwrap().placement, placement);
}

/// DISTRIBUTED.md item 15.4 "Foreground-Headroom Dynamic Throttling" (REV-W2-10 P1): Tier 0 bytes
/// moved at the floor while the AIMD rate is zero are not owed by Tier 1 afterwards. After 60 s of
/// Tier 0 under a spike and 1 s of quiet ramp back to the ceiling, expect Tier 1 at >= 80% of the
/// ceiling at once; Tier 1 still waits while Tier 0 bytes are owed; and a rate too low to pay a
/// debt within the clock's range awaits telemetry instead of failing.
#[test]
fn tier0_bytes_never_black_out_tier1_and_a_tiny_rate_awaits_telemetry() {
    let mut pacer = spike_pacer();
    let max = 1_000_000_000_u64;
    let chunk = 1 << 20;
    let mut now = 0;
    for _ in 0..20 {
        now += 50 * MS;
        pacer.observe_foreground(now, MS, 4).unwrap();
    }
    for _ in 0..30 {
        now += 50 * MS;
        pacer.observe_foreground(now, 10 * MS, 160).unwrap();
    }
    assert_eq!(pacer.rate_bytes_per_sec(RepairTier::Degraded), 0);
    let tier0 = transfer(
        &mut pacer,
        RepairTier::Emergency,
        chunk,
        now,
        now + 60 * SEC,
    );
    assert!(tier0 >= 60 * 50_000_000 - chunk, "{tier0} Tier 0 bytes");
    now += 60 * SEC;
    for _ in 0..20 {
        now += 50 * MS;
        pacer.observe_foreground(now, MS, 4).unwrap();
    }
    assert_eq!(pacer.rate_bytes_per_sec(RepairTier::Degraded), max);
    let recovered = transfer(&mut pacer, RepairTier::Degraded, chunk, now, now + SEC);
    assert!(
        recovered * 10 >= max * 8,
        "{recovered} Tier 1 bytes in the first quiet second"
    );
    now += 2 * SEC;
    assert_eq!(pacer.admit(now, RepairTier::Emergency, chunk), Ok(Pace::Go));
    assert!(
        matches!(pacer.admit(now, RepairTier::Degraded, chunk), Ok(Pace::WakeAt(at)) if at > now),
        "Tier 1 waits out Tier 0's bytes"
    );

    let mut crawling = spike_pacer();
    let mut now = 0;
    for _ in 0..64 {
        if crawling.rate_bytes_per_sec(RepairTier::Degraded) == 1 {
            break;
        }
        now += 50 * MS;
        crawling.observe_foreground(now, 10 * MS, 160).unwrap();
    }
    assert_eq!(crawling.rate_bytes_per_sec(RepairTier::Degraded), 1);
    transfer(
        &mut crawling,
        RepairTier::Emergency,
        chunk,
        now,
        now + 10 * SEC,
    );
    now += 11 * SEC;
    assert_eq!(
        crawling.admit(now, RepairTier::Degraded, 100_000_000_000),
        Ok(Pace::Go),
        "Tier 0's 500 MB are not Tier 1's debt"
    );
    assert_eq!(
        crawling.admit(now, RepairTier::Degraded, 1),
        Ok(Pace::AwaitTelemetry),
        "100 GB at 1 B/s is paid past the clock's range"
    );
    assert_eq!(
        crawling.admit(now, RepairTier::Emergency, chunk),
        Ok(Pace::Go)
    );
}

/// DISTRIBUTED.md item 15.4 (REV-W2-10 P2): a stripe parked because its only spare was draining
/// is queued again when that drain is aborted. Expect the rebuild onto the returned host.
#[test]
fn abort_drain_requeues_stripes_parked_for_want_of_a_host() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(17, own_rack, DomainKind::Rack, grace, guard(8, None), 4);
    cell.add_stripe(&lrc, 1, 64, (0..16).map(NodeId).collect());
    cell.coordinator.begin_drain(NodeId(16)).unwrap();
    cell.view_without(&[0]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();
    assert_eq!(
        cell.attempt(),
        Err(RepairError::NoFateDisjointHost {
            stripe: 1,
            shard: 0
        })
    );
    assert_eq!(cell.coordinator.queue().count(), 0);

    cell.coordinator.abort_drain(NodeId(16)).unwrap();
    let report = cell.step();
    assert_eq!(report.placed, vec![(0, NodeId(16))]);
    cell.assert_intact();
}

/// DISTRIBUTED.md item 15.4, CLAUDE.md §3 (REV-W2-10 P2): a rebuild that proves a peer corrupt and
/// then finds the stripe unrecoverable keeps the proof. Hosts 0..2 leave while shard 3 is
/// corrupt; expect `Unrecoverable` with shard 3 quarantined, and once 0..2 rejoin, shard 3
/// rebuilt.
#[test]
fn unrecoverable_rebuild_keeps_the_damage_it_found() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, 30 * SEC, guard(8, None), 4);
    cell.add_stripe(&lrc, 1, 64, (0..16).map(NodeId).collect());
    cell.store.chunks.get_mut(&(NodeId(3), 1, 3)).unwrap()[0] ^= 0x01;
    cell.view_without(&[0, 1, 2]);
    assert_eq!(
        cell.attempt(),
        Err(RepairError::Unrecoverable { stripe: 1, lost: 4 })
    );
    assert_eq!(cell.coordinator.stats().quarantined, 1);

    cell.view_without(&[]);
    let head = *cell.coordinator.queue().next().unwrap();
    assert_eq!(
        (head.stripe_id, head.missing_chunks, head.tier()),
        (1, 1, RepairTier::Degraded)
    );
    let report = cell.step();
    assert_eq!(
        report.placed.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
        vec![3]
    );
    cell.assert_intact();
}

/// DISTRIBUTED.md item 15.4 strict tiers (REV-W2-10 P2): a drain move on a stripe whose other
/// loss is still inside its grace window is Tier 2 work. Expect the dead host's Tier 1 rebuild of
/// stripe 2 first, then stripe 1's move as Tier 2.
#[test]
fn drain_move_beside_a_grace_window_loss_stays_tier_2() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(24, own_rack, DomainKind::Rack, grace, guard(8, None), 4);
    let mut first = vec![NodeId(0), NodeId(1)];
    first.extend((3..17).map(NodeId));
    cell.add_stripe(&lrc, 1, 64, first);
    let mut second = vec![NodeId(2)];
    second.extend((3..18).map(NodeId));
    cell.add_stripe(&lrc, 2, 64, second);
    cell.view_without(&[2]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();
    cell.coordinator.begin_drain(NodeId(1)).unwrap();
    cell.view_without(&[0, 2]);

    let order: Vec<(u64, RepairTier)> = cell
        .coordinator
        .queue()
        .map(|p| (p.stripe_id, p.tier()))
        .collect();
    assert_eq!(
        order,
        vec![(2, RepairTier::Degraded), (1, RepairTier::Background)]
    );
    let rebuilt = cell.step();
    assert_eq!((rebuilt.stripe_id, rebuilt.tier), (2, RepairTier::Degraded));
    let moved = cell.step();
    assert_eq!(
        (moved.stripe_id, moved.tier, moved.placed.len()),
        (1, RepairTier::Background, 1)
    );
}

/// DISTRIBUTED.md item 15.4 grace window (REV-W2-10 P2, P3, P4): a deadline past the clock's
/// range never expires, as `next_wake_ns` says; a clock that goes back is refused; and past the
/// eviction budget the earliest departure is declared dead first, whatever the node ids.
#[test]
fn grace_deadline_past_the_clock_never_expires_and_earliest_departure_dies_first() {
    let grace = 30 * SEC;
    let mut cell = Cell::new(8, own_rack, DomainKind::Rack, grace, guard(8, None), 4);
    let t0 = u64::MAX - 10;
    cell.now = t0;
    cell.view_without(&[0]);
    assert_eq!(cell.coordinator.next_wake_ns(t0), None);
    assert!(cell.coordinator.tick(t0).unwrap().declared_dead.is_empty());
    assert!(
        cell.coordinator
            .tick(u64::MAX)
            .unwrap()
            .declared_dead
            .is_empty()
    );
    assert_eq!(
        cell.coordinator.host_state(NodeId(0)),
        Some(HostState::Absent { since_ns: t0 })
    );
    assert_eq!(
        cell.coordinator.tick(t0),
        Err(RepairError::ClockRegressed {
            last_ns: u64::MAX,
            now_ns: t0
        })
    );

    let mut cell = Cell::new(8, own_rack, DomainKind::Rack, grace, guard(1, None), 4);
    cell.view_without(&[5]);
    cell.now += SEC;
    cell.view_without(&[5, 2]);
    cell.now += grace + SEC;
    let report = cell.coordinator.tick(cell.now).unwrap();
    assert_eq!(report.declared_dead, vec![NodeId(5)]);
    assert_eq!(report.frozen_budget, 1);
    let next = ViewId(cell.view + 1);
    assert_eq!(
        cell.coordinator
            .apply_view(cell.now - 1, next, &BTreeSet::new()),
        Err(RepairError::ClockRegressed {
            last_ns: cell.now,
            now_ns: cell.now - 1
        })
    );
}

/// DISTRIBUTED.md item 15.4, scrubber parity (REV-W2-10 P2, P3): a live peer that no longer holds
/// its shard counts as damaged, and widening reads each peer once. Host 0 dies and shard 3 is gone
/// from host 3; expect the stripe Tier 0 with shard 3 quarantined after a failed write, and no
/// chunk read twice in either attempt.
#[test]
fn vanished_peer_is_quarantined_and_widening_reads_each_peer_once() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, grace, guard(8, None), 4);
    cell.add_stripe(&lrc, 1, 64, (0..16).map(NodeId).collect());
    cell.store.chunks.remove(&(NodeId(3), 1, 3));
    cell.view_without(&[0]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();

    cell.store.refuse_writes = true;
    assert!(matches!(
        cell.attempt(),
        Err(RepairError::Store(StoreError::Unreachable { .. }))
    ));
    let head = *cell.coordinator.queue().next().unwrap();
    assert_eq!(
        (head.missing_chunks, head.tier()),
        (2, RepairTier::Emergency),
        "the vanished peer counts as missing"
    );
    assert_eq!(cell.coordinator.stats().quarantined, 1);
    assert!(
        cell.store.reads_by_chunk.values().all(|reads| *reads == 1),
        "{:?}",
        cell.store.reads_by_chunk
    );

    cell.store.refuse_writes = false;
    cell.store.reads_by_chunk.clear();
    let report = cell.step();
    assert_eq!(
        report.placed.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
        vec![0, 3]
    );
    assert!(cell.store.reads_by_chunk.values().all(|reads| *reads == 1));
    cell.assert_intact();
}

/// DISTRIBUTED.md item 15.4, CLAUDE.md §3 (REV-W2-10 P2): power-off takes two consecutive empty
/// censuses, and the books a drain starts from are checked: no voterless group, no group twice.
#[test]
fn drain_power_off_takes_two_consecutive_empty_censuses_and_books_are_checked() {
    let mut drain = NodeDrain::new(NodeId(0));
    drain.begin(&[]).unwrap();
    assert_eq!(drain.verify(DrainCensus::default()), Ok(Vec::new()));
    assert_eq!(drain.state(), DrainState::VerifiedEmpty);
    let dirty = DrainCensus {
        sole_or_unreplaced_chunks: 1,
        ..DrainCensus::default()
    };
    assert!(matches!(
        drain.verify(dirty),
        Err(RepairError::DrainNotEmpty { .. })
    ));
    assert_eq!(drain.state(), DrainState::Replicating);
    assert_eq!(drain.verify(DrainCensus::default()), Ok(Vec::new()));
    assert_eq!(
        drain.verify(DrainCensus::default()),
        Ok(vec![DrainAction::PowerOff])
    );
    assert_eq!(drain.state(), DrainState::SafeToPowerOff);

    let mut voterless = NodeDrain::new(NodeId(1));
    assert_eq!(
        voterless.begin(&[HostedReplica {
            group: GroupId(1),
            voters: 0,
            leader: false,
        }]),
        Err(RepairError::ZeroConfig {
            field: "HostedReplica::voters"
        })
    );
    assert_eq!(voterless.state(), DrainState::Active);

    let replica = |voters, leader| HostedReplica {
        group: GroupId(7),
        voters,
        leader,
    };
    let mut twice = NodeDrain::new(NodeId(2));
    assert_eq!(
        twice.begin(&[replica(3, true), replica(4, false)]),
        Err(RepairError::DuplicateGroup { group: GroupId(7) })
    );
    assert_eq!(twice.state(), DrainState::Active);
    twice.begin(&[replica(3, true)]).unwrap();
    twice.leadership_transferred(GroupId(7)).unwrap();
    assert!(matches!(
        twice.remove_replica(&guard(1, None), GroupId(7), false),
        Ok(ShrinkDecision::EvenQuorumCliff { .. })
    ));
}

/// DISTRIBUTED.md item 15.4, CLAUDE.md §3 (REV-W2-10 P3): a move or rebuild that stops halfway
/// leaves no copy off the stripe's placement. Two draining hosts, one holding a corrupt shard:
/// expect the shard quarantined before anything is written. Two dead hosts whose second shard
/// every remaining spare corrupts: expect the first shard's good copy deleted, the placement and
/// queue unchanged, and the rebuild landing once writes are sound.
#[test]
fn moves_and_rebuilds_stopped_halfway_leave_no_copy_off_the_placement() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let placement: Vec<NodeId> = (0..16).map(NodeId).collect();
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, 30 * SEC, guard(8, None), 4);
    cell.add_stripe(&lrc, 1, 64, placement.clone());
    cell.coordinator.begin_drain(NodeId(0)).unwrap();
    cell.coordinator.begin_drain(NodeId(1)).unwrap();
    cell.store.chunks.get_mut(&(NodeId(1), 1, 1)).unwrap()[0] ^= 0x80;
    assert_eq!(
        cell.attempt(),
        Ok(RepairStep::Quarantined {
            stripe_id: 1,
            shard: 1
        })
    );
    assert_eq!(cell.store.writes, 0, "every moving shard is read first");
    assert_eq!(off_placement(&cell, 1), Vec::new());

    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, 30 * SEC, guard(8, None), 4);
    cell.add_stripe(&lrc, 1, 64, placement.clone());
    cell.store
        .corrupt_writes_on
        .extend([NodeId(17), NodeId(18), NodeId(19)]);
    cell.view_without(&[0, 1]);
    assert_eq!(
        cell.attempt(),
        Err(RepairError::WriteVerify {
            stripe: 1,
            shard: 1,
            host: NodeId(19)
        })
    );
    assert_eq!(cell.coordinator.stripe(1).unwrap().placement, placement);
    assert_eq!(off_placement(&cell, 1), Vec::new());
    assert_eq!(cell.coordinator.stats().write_failures, 3);
    assert_eq!(
        cell.coordinator.queue().count(),
        1,
        "the stripe stays queued"
    );

    cell.store.corrupt_writes_on.clear();
    let report = cell.step();
    assert_eq!(
        report.placed.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(report.unreleased, vec![(0, NodeId(0)), (1, NodeId(1))]);
    assert_eq!(
        off_placement(&cell, 1),
        vec![(NodeId(0), 0), (NodeId(1), 1)],
        "only the old copies on the absent hosts, which the report names"
    );
    cell.assert_intact();
}

/// DISTRIBUTED.md item 15.4, CLAUDE.md §2 (REV-W2-10 P3): a stripe whose segment is gone can be
/// untracked: it leaves the queue and frees its slot under `max_stripes`.
#[test]
fn untrack_stripe_frees_its_slot_and_queue_entry() {
    let lrc = Lrc::new(LrcProfile::Lrc12_2_2);
    let grace = 30 * SEC;
    let mut cell = Cell::new(20, own_rack, DomainKind::Rack, grace, guard(8, None), 2);
    let placement: Vec<NodeId> = (0..16).map(NodeId).collect();
    cell.add_stripe(&lrc, 1, 64, placement.clone());
    cell.add_stripe(&lrc, 2, 64, placement.clone());
    cell.view_without(&[0]);
    cell.now += grace;
    cell.coordinator.tick(cell.now).unwrap();
    assert_eq!(cell.coordinator.queue().count(), 2);

    assert!(cell.coordinator.untrack_stripe(1));
    assert!(!cell.coordinator.untrack_stripe(1));
    assert_eq!(cell.coordinator.stripe(1), None);
    assert_eq!(
        cell.coordinator
            .queue()
            .map(|p| p.stripe_id)
            .collect::<Vec<_>>(),
        vec![2]
    );
    cell.originals.remove(&1);
    cell.add_stripe(&lrc, 3, 64, placement);
    let repaired: Vec<u64> = cell.drive().iter().map(|r| r.stripe_id).collect();
    assert_eq!(repaired, vec![2, 3]);
    assert_eq!(cell.coordinator.chunks_on(NodeId(0)), 0);
    cell.assert_intact();
}
