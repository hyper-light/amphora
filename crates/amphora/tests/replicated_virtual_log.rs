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
//! The replicated loglet on a live three-member hyper-raft group: `HyperRaftLoglet` behind the
//! engine's `VirtualLog` seam, the single-encode `CommitEnvelope` path and the log-tail overlay
//! that serves a commit before the trees hold it (`docs/CONCURRENCY_DESIGN.md` Phase 3, CC-3.1 to
//! CC-3.4; replication CP-T1.8).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use amphora::replication::{CommitPipeline, GroupSettings, HyperRaftLoglet, RaftLogGroup};
use amphora_api::replication::{Durability, Fates};
use amphora_engine::LimboError;
use amphora_engine::storage::versioned::commit_envelope::{
    EnvelopeOp, EnvelopeSlabPool, EnvelopeSlice,
};
use amphora_engine::storage::versioned::disk::Simulated;
use amphora_engine::storage::versioned::log_overlay::{
    DownstreamSink, KeyPartitionedMaterializer, MaterializeTarget, OverlayHit,
};
use amphora_engine::storage::versioned::virtual_log::{
    LogPos, LogRecord, LogTicket, Loglet, VirtualLog, VirtualLogChain,
};
use hyper_block::buf::Alignment;
use hyper_block::sim::SimDevice;

/// A hang guard, never a measure of speed.
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn now_us() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

fn settings(durability: Durability) -> GroupSettings {
    GroupSettings {
        durability,
        tick: Duration::from_millis(10),
        memory_bytes: 64 << 20,
        message_bytes: 1 << 20,
        tail_bytes: 64 << 20,
        log: hyper_log::Config {
            segment_bytes: 4 << 20,
            max_segments: 8,
            max_groups: 1,
            group_entries: 65_536,
            group_bytes: 16 << 20,
            group_cache: 4 << 20,
            queue_submissions: 16,
            waits: hyper_log::Waits::Never,
        },
    }
}

fn fated() -> Durability {
    Durability::Replicated(Fates {
        of: vec![(1, 1), (2, 2), (3, 3)],
        spanning: 2,
    })
}

/// A group and the simulated devices its members' logs are on, dropped after it.
struct Live {
    group: RaftLogGroup,
    _devices: Vec<SimDevice>,
}

fn live(durability: Durability, seed: u64) -> Live {
    let align = Alignment::new(4096).unwrap();
    let sector = Alignment::new(512).unwrap();
    let devices: Vec<SimDevice> = (0..3)
        .map(|i| SimDevice::new(align, sector, seed * 16 + i, 2).unwrap())
        .collect();
    let files = devices.iter().map(|d| d.handle().unwrap()).collect();
    Live {
        group: RaftLogGroup::start(files, settings(durability)).unwrap(),
        _devices: devices,
    }
}

fn put_key(record: &LogRecord) -> Vec<u8> {
    let slice = EnvelopeSlice::decode(&record.payload).unwrap();
    match slice.ops().next().unwrap().unwrap() {
        EnvelopeOp::Put { key, .. } => key.to_vec(),
        other => panic!("not a put: {other:?}"),
    }
}

/// Waits on member `loglet`'s applies until it holds `through`.
fn applied_through(loglet: &HyperRaftLoglet, through: u64) {
    let mut at = loglet.durable_pos();
    while at.0 < through {
        at = loglet.wait_durable_past(at, deadline()).unwrap();
    }
}

/// A tree's key and the version the trees hold of it: `None` for a delete.
type Rows = BTreeMap<(u32, Vec<u8>), Option<Vec<u8>>>;

#[derive(Default)]
struct Trees(Mutex<Rows>);

impl MaterializeTarget for Trees {
    fn apply(
        &self,
        tree: u32,
        key: &[u8],
        value: Option<&[u8]>,
        _commit_ts: u64,
    ) -> amphora_engine::Result<()> {
        self.0
            .lock()
            .unwrap()
            .insert((tree, key.to_vec()), value.map(<[u8]>::to_vec));
        Ok(())
    }
}

#[derive(Default)]
struct Feed(Mutex<Vec<u64>>);

impl DownstreamSink for Feed {
    fn deliver(&self, record: &LogRecord) -> amphora_engine::Result<()> {
        self.0.lock().unwrap().push(record.pos.0);
        Ok(())
    }
}

/// CC-3.1, CC-3.3: 500 envelopes from 4 concurrent writers on a live group, under each
/// durability class: each is encoded once (`encode_calls == committed`), none is lost or
/// doubled, and every member applies the same entries in the same order.
#[test]
fn concurrent_envelopes_commit_once_each_in_one_order_on_every_member() {
    const WRITERS: u64 = 4;
    const EACH: u64 = 125;
    for (seed, durability) in [(1, Durability::Persisted), (2, fated())] {
        let live = live(durability.clone(), seed);
        let leader = live.group.wait_leader(0, deadline()).unwrap();
        let pipeline = CommitPipeline::new(live.group.loglet(leader).unwrap(), 64 << 20);
        let (encoded, committed): (u64, u64) = std::thread::scope(|s| {
            let writers: Vec<_> = (0..WRITERS)
                .map(|w| {
                    let pipeline = &pipeline;
                    s.spawn(move || {
                        let mut pool = EnvelopeSlabPool::new(64 << 10, 4).unwrap();
                        let mut committed = 0u64;
                        for i in 0..EACH {
                            let key = format!("w{w}-{i:03}");
                            let value = format!("value {w} {i}");
                            let envelope = pool
                                .encode(
                                    w * EACH + i,
                                    i,
                                    &[EnvelopeOp::Put {
                                        tree: 1,
                                        key: key.as_bytes(),
                                        value: value.as_bytes(),
                                    }],
                                )
                                .unwrap();
                            let bytes = pool.slice(envelope).unwrap().as_bytes();
                            pipeline.replicate(bytes, now_us(), deadline()).unwrap();
                            committed += 1;
                        }
                        (pool.encode_calls(), committed)
                    })
                })
                .collect();
            writers
                .into_iter()
                .map(|h| h.join().unwrap())
                .fold((0, 0), |(e, c), (de, dc)| (e + de, c + dc))
        });
        assert_eq!(committed, WRITERS * EACH, "{durability:?}");
        assert_eq!(
            encoded, committed,
            "one encode per committed batch: {durability:?}"
        );

        let mut orders = Vec::new();
        for id in 1..=3 {
            let loglet = live.group.loglet(id).unwrap();
            applied_through(&loglet, WRITERS * EACH);
            let records = loglet.read_durable(LogPos(0)).unwrap();
            let positions: Vec<u64> = records.iter().map(|r| r.pos.0).collect();
            assert_eq!(
                positions,
                (1..=WRITERS * EACH).collect::<Vec<_>>(),
                "member {id}"
            );
            orders.push(records);
        }
        assert_eq!(orders[0], orders[1]);
        assert_eq!(orders[1], orders[2]);
        let mut keys: Vec<Vec<u8>> = orders[0].iter().map(put_key).collect();
        keys.sort();
        let mut expected: Vec<Vec<u8>> = (0..WRITERS)
            .flat_map(|w| (0..EACH).map(move |i| format!("w{w}-{i:03}").into_bytes()))
            .collect();
        expected.sort();
        assert_eq!(
            keys, expected,
            "every envelope once, none lost: {durability:?}"
        );
        let hlcs: Vec<u64> = orders[0].iter().map(|r| r.hlc_ts).collect();
        assert!(
            hlcs.windows(2).all(|w| w[0] < w[1]),
            "timestamps rise with position"
        );
    }
}

/// CC-3.3: a chain on a local loglet sealed at `L` continues on a live group's loglet at
/// `L + 1`; its durable replay is `1..=L + 200` with no gap and no duplicate.
#[test]
fn chain_moves_from_a_local_loglet_to_the_group_without_a_gap() {
    const L: u64 = 100;
    let disk = Simulated::new(7, 1).unwrap();
    let local = Loglet::open(&disk, 0, 1 << 20).unwrap();
    let live = live(Durability::Persisted, 3);
    let leader_id = live.group.wait_leader(0, deadline()).unwrap();
    let leader = live.group.loglet(leader_id).unwrap();
    let chain = VirtualLogChain::new(&local, 2).unwrap();
    let payload = |i: u64| format!("entry {i}").into_bytes();
    for i in 1..=L {
        let ticket = chain.append(&payload(i), i).unwrap();
        assert_eq!(chain.await_durable(ticket, deadline()).unwrap(), LogPos(i));
    }
    assert_eq!(chain.reconfigure(&leader).unwrap(), LogPos(L));
    assert!(matches!(
        local.append(b"late", L + 1),
        Err(LimboError::ReadOnly)
    ));
    for i in L + 1..=L + 200 {
        let ticket = chain.append(&payload(i), i).unwrap();
        assert_eq!(chain.await_durable(ticket, deadline()).unwrap(), LogPos(i));
    }
    let replay = chain.read_durable(LogPos(0)).unwrap();
    let positions: Vec<u64> = replay.iter().map(|r| r.pos.0).collect();
    assert_eq!(positions, (1..=L + 200).collect::<Vec<_>>());
    for r in &replay {
        assert_eq!(r.payload, payload(r.pos.0));
    }
    for id in 1..=3 {
        let member = live.group.loglet(id).unwrap();
        applied_through(&member, 200);
        let held = member.read_durable(LogPos(0)).unwrap();
        assert_eq!(held.len(), 200, "member {id}");
        assert_eq!(held[0].payload, payload(L + 1));
    }
}

/// CC-3.4, CC-3.3: with the materializer stalled, every commit reads back from the overlay the
/// moment it returns, on the leader and on its followers; the compaction fence refuses the
/// unmaterialized log; after the leader is killed the new one holds every commit, still
/// refuses compaction, takes writes, and compacts once it materialized in order.
#[test]
fn overlay_serves_commits_while_apply_stalls_and_survives_failover() {
    let live = live(fated(), 4);
    let a = live.group.wait_leader(0, deadline()).unwrap();
    let pipes: Vec<CommitPipeline> = (1..=3)
        .map(|id| CommitPipeline::new(live.group.loglet(id).unwrap(), 64 << 20))
        .collect();
    let lead = &pipes[usize::try_from(a - 1).unwrap()];
    let mut pool = EnvelopeSlabPool::new(1 << 20, 2).unwrap();
    let mut newest: BTreeMap<Vec<u8>, (Vec<u8>, u64)> = BTreeMap::new();
    for i in 1..=200u64 {
        let key = format!("k{:02}", i % 50).into_bytes();
        let value = format!("v{i}").into_bytes();
        let envelope = pool
            .encode(
                i,
                i,
                &[EnvelopeOp::Put {
                    tree: 7,
                    key: &key,
                    value: &value,
                }],
            )
            .unwrap();
        let committed = lead
            .replicate(
                pool.slice(envelope).unwrap().as_bytes(),
                now_us(),
                deadline(),
            )
            .unwrap();
        assert_eq!(committed.pos, LogPos(i));
        assert_eq!(
            lead.get_as_of(7, &key, committed.hlc).unwrap(),
            OverlayHit::Put(value.clone())
        );
        newest.insert(key, (value, committed.hlc));
    }
    assert_eq!(lead.loglet().materialized_pos(), LogPos(0));
    assert!(matches!(
        lead.loglet().compact_through(LogPos(200)),
        Err(LimboError::InvalidArgument(_))
    ));
    let before = lead.loglet().read_durable(LogPos(0)).unwrap();
    let last_hlc = newest.values().map(|(_, h)| *h).max().unwrap();
    for (id, pipe) in (1..=3u64).zip(&pipes) {
        assert_eq!(
            pipe.index_through(LogPos(200), deadline()).unwrap(),
            LogPos(200)
        );
        for (key, (value, _)) in &newest {
            assert_eq!(
                pipe.get_as_of(7, key, last_hlc).unwrap(),
                OverlayHit::Put(value.clone()),
                "member {id}"
            );
        }
    }

    live.group.stop(a, deadline()).unwrap();
    assert!(matches!(
        lead.loglet().append(b"after the kill", u64::MAX - 3),
        Err(LimboError::ReadOnly)
    ));
    let b = live.group.wait_leader(a, deadline()).unwrap();
    assert_ne!(a, b);
    assert!(
        live.group.undelivered() > 0,
        "the election's messages to the killed member are counted, not dropped unseen"
    );
    let next = &pipes[usize::try_from(b - 1).unwrap()];
    assert_eq!(next.loglet().durable_pos(), LogPos(200));
    assert!(matches!(
        next.loglet()
            .await_durable(LogTicket::new(LogPos(10_000)), Instant::now()),
        Err(LimboError::Busy)
    ));
    assert_eq!(next.loglet().read_durable(LogPos(0)).unwrap(), before);
    assert!(matches!(
        next.loglet().compact_through(LogPos(200)),
        Err(LimboError::InvalidArgument(_))
    ));
    let key = b"after".to_vec();
    let envelope = pool
        .encode(
            201,
            201,
            &[EnvelopeOp::Put {
                tree: 7,
                key: &key,
                value: b"failover",
            }],
        )
        .unwrap();
    let committed = next
        .replicate(
            pool.slice(envelope).unwrap().as_bytes(),
            now_us(),
            deadline(),
        )
        .unwrap();
    assert_eq!(committed.pos, LogPos(201));
    assert!(committed.hlc > last_hlc);

    let trees = Trees::default();
    let feed = Feed::default();
    let mut materializer = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let done = next
        .materialize(&mut materializer, &trees, &[&feed])
        .unwrap()
        .unwrap();
    assert_eq!(done.pos, LogPos(201));
    assert_eq!(*feed.0.lock().unwrap(), (1..=201).collect::<Vec<_>>());
    for (key, (value, _)) in &newest {
        assert_eq!(
            trees.0.lock().unwrap()[&(7, key.clone())],
            Some(value.clone())
        );
    }
    assert_eq!(next.overlay().entries().unwrap(), 0);
    next.loglet().compact_through(LogPos(201)).unwrap();
    assert!(next.loglet().read_durable(LogPos(0)).unwrap().is_empty());
}

/// CC-3.1, CC-3.2, CC-3.3: timestamps stay causal across a leader transfer though the new
/// leader's clock is 10 s behind; an envelope failing its checksum is refused before it is
/// appended, and one that reached the log stops a follower's indexing there; a sealed loglet
/// refuses appends.
#[test]
fn hlc_stays_causal_across_transfer_corruption_fails_closed_and_seal_refuses() {
    const SKEW_US: u64 = 10_000_000;
    let live = live(fated(), 5);
    let a = live.group.wait_leader(0, deadline()).unwrap();
    let b = a % 3 + 1;
    let pipes: Vec<CommitPipeline> = (1..=3)
        .map(|id| CommitPipeline::new(live.group.loglet(id).unwrap(), 64 << 20))
        .collect();
    let pipe = |id: u64| &pipes[usize::try_from(id - 1).unwrap()];
    let mut pool = EnvelopeSlabPool::new(1 << 20, 2).unwrap();
    let mut encode = |i: u64| {
        let key = format!("h{i}").into_bytes();
        let envelope = pool
            .encode(
                i,
                i,
                &[EnvelopeOp::Put {
                    tree: 2,
                    key: &key,
                    value: b"x",
                }],
            )
            .unwrap();
        pool.slice(envelope).unwrap().as_bytes().to_vec()
    };
    let mut ahead = Vec::new();
    for i in 1..=20 {
        ahead.push(
            pipe(a)
                .replicate(&encode(i), now_us() + SKEW_US, deadline())
                .unwrap()
                .hlc,
        );
    }
    applied_through(pipe(b).loglet(), 20);
    live.group.transfer(b, deadline()).unwrap();
    assert_eq!(live.group.wait_leader(a, deadline()).unwrap(), b);
    let mut behind = Vec::new();
    for i in 21..=40 {
        behind.push(
            pipe(b)
                .replicate(&encode(i), now_us(), deadline())
                .unwrap()
                .hlc,
        );
    }
    assert!(
        behind[0] > *ahead.last().unwrap(),
        "the new leader's first commit follows"
    );
    let all: Vec<u64> = pipe(b)
        .loglet()
        .read_durable(LogPos(0))
        .unwrap()
        .iter()
        .map(|r| r.hlc_ts)
        .collect();
    assert_eq!(all.len(), 40);
    assert!(all.windows(2).all(|w| w[0] < w[1]));
    pipe(a).index_through(LogPos(40), deadline()).unwrap();
    assert!(pipe(a).clock().current().unwrap().as_u64() >= *behind.last().unwrap());

    let mut torn = encode(41);
    let last = torn.len() - 1;
    torn[last] ^= 0x5a;
    assert!(matches!(
        pipe(b).replicate(&torn, now_us(), deadline()),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(pipe(b).loglet().durable_pos(), LogPos(40));
    let ticket = pipe(b)
        .loglet()
        .append(&torn, pipe(b).loglet().last_hlc().unwrap() + 1)
        .unwrap();
    assert_eq!(
        pipe(b).loglet().await_durable(ticket, deadline()).unwrap(),
        LogPos(41)
    );
    applied_through(pipe(a).loglet(), 41);
    let entries = pipe(a).overlay().entries().unwrap();
    assert!(matches!(
        pipe(a).index_through(LogPos(41), deadline()),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(pipe(a).indexed().unwrap(), LogPos(40));
    assert_eq!(pipe(a).overlay().entries().unwrap(), entries);

    let sealed = pipe(b).loglet().seal_for_reconfig().unwrap();
    assert_eq!(sealed, LogPos(41));
    assert_eq!(pipe(b).loglet().seal_for_reconfig().unwrap(), sealed);
    assert!(matches!(
        pipe(b).replicate(&encode(42), now_us(), deadline()),
        Err(LimboError::ReadOnly)
    ));
    assert!(matches!(
        pipe(a).loglet().append(b"follower", u64::MAX - 3),
        Err(LimboError::ReadOnly)
    ));
}
