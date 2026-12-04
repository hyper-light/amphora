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
    DownstreamSink, EscrowBase, EscrowDelta, KeyPartitionedMaterializer, LogTailOverlay,
    MaterializeTarget, OverlayHit,
};
use amphora_engine::storage::versioned::resolver::{BatchVisibility, CommitBatchHeader};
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
type Rows = BTreeMap<(u64, Vec<u8>), Option<Vec<u8>>>;

/// What the materializer applied: rows, header ops `(field, value)` and escrow adds
/// `(tree, key, delta)`, each as it arrived.
#[derive(Default)]
struct Trees {
    rows: Mutex<Rows>,
    headers: Mutex<Vec<(u32, u64)>>,
    escrows: Mutex<Vec<(u64, Vec<u8>, i64)>>,
}

impl MaterializeTarget for Trees {
    fn apply(&self, op: EnvelopeOp<'_>, _commit_ts: u64) -> amphora_engine::Result<()> {
        match op {
            EnvelopeOp::Put { tree, key, value } => {
                self.rows
                    .lock()
                    .unwrap()
                    .insert((tree, key.to_vec()), Some(value.to_vec()));
            }
            EnvelopeOp::Remove { tree, key } => {
                self.rows.lock().unwrap().insert((tree, key.to_vec()), None);
            }
            EnvelopeOp::Header { field, value } => {
                self.headers.lock().unwrap().push((field, value))
            }
            EnvelopeOp::EscrowAdd {
                tree, key, delta, ..
            } => self
                .escrows
                .lock()
                .unwrap()
                .push((tree, key.to_vec(), delta)),
        }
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
                            pipeline
                                .replicate(bytes, now_us(), deadline(), &CommitBatchHeader::new())
                                .unwrap();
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
/// refuses compaction, takes writes, and compacts once it materialized in order, every batch's
/// ACE1 header (its transaction id and snapshot) reaching the sinks as the writer encoded it.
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
                &CommitBatchHeader::new(),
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
            &CommitBatchHeader::new(),
        )
        .unwrap();
    assert_eq!(committed.pos, LogPos(201));
    assert!(committed.hlc > last_hlc);

    let trees = Trees::default();
    let feed = Feed::default();
    let payloads = Payloads::default();
    let mut materializer = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let done = next
        .materialize(&mut materializer, &trees, &[&feed, &payloads])
        .unwrap()
        .unwrap();
    assert_eq!(done.pos, LogPos(201));
    assert_eq!(*feed.0.lock().unwrap(), (1..=201).collect::<Vec<_>>());
    let carried: Vec<(u64, u64)> = payloads
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|p| {
            let envelope = EnvelopeSlice::decode(p).unwrap();
            (envelope.txn_id(), envelope.snap_ts())
        })
        .collect();
    assert_eq!(
        carried,
        (1..=201).map(|i| (i, i)).collect::<Vec<_>>(),
        "each batch's ACE1 header crossed the append, the failover and materialization"
    );
    for (key, (value, _)) in &newest {
        assert_eq!(
            trees.rows.lock().unwrap()[&(7, key.clone())],
            Some(value.clone())
        );
    }
    assert_eq!(next.overlay().entries().unwrap(), 0);
    next.loglet().compact_through(LogPos(201)).unwrap();
    assert!(next.loglet().read_durable(LogPos(0)).unwrap().is_empty());
}

#[derive(Default)]
struct Payloads(Mutex<Vec<Vec<u8>>>);

impl DownstreamSink for Payloads {
    fn deliver(&self, record: &LogRecord) -> amphora_engine::Result<()> {
        self.0.lock().unwrap().push(record.payload.clone());
        Ok(())
    }
}

/// CC-3.1, CC-3.3, CC-3.4: do replicate on a live group one ACE1 envelope holding a put, a
/// header op and an escrow add on the put's row, then one whose put's tree id is past
/// `u32::MAX`, and materialize them; expect both to commit, the overlay to answer the row with
/// its escrow delta, the header's value and the wide tree's put before the trees hold them, the
/// materializer to apply every op of every kind, and the sink to receive the writer's bytes.
#[test]
fn ace1_every_op_kind_and_a_u64_tree_pass_the_raft_pipeline_intact() {
    const WIDE: u64 = 1 << 40;
    let live = live(Durability::Persisted, 6);
    let leader = live.group.wait_leader(0, deadline()).unwrap();
    let pipe = CommitPipeline::new(live.group.loglet(leader).unwrap(), 64 << 20);
    let mut pool = EnvelopeSlabPool::new(1 << 16, 2).unwrap();
    let envelope = pool
        .encode(
            1,
            1,
            &[
                EnvelopeOp::Put {
                    tree: 7,
                    key: b"row",
                    value: b"v1",
                },
                EnvelopeOp::Header {
                    field: 3,
                    value: 16_385,
                },
                EnvelopeOp::EscrowAdd {
                    tree: 7,
                    key: b"row",
                    column: 2,
                    delta: -5,
                    min_bound: 0,
                },
            ],
        )
        .unwrap();
    let bytes = pool.slice(envelope).unwrap().as_bytes().to_vec();
    let first_batch = CommitBatchHeader::new();
    let first = pipe
        .replicate(&bytes, now_us(), deadline(), &first_batch)
        .unwrap();
    assert_eq!(
        first_batch.visibility(),
        BatchVisibility::Committed(first.hlc),
        "a durable batch is published at its commit timestamp"
    );
    assert!(first_batch.is_visible_to(first.hlc) && !first_batch.is_visible_to(first.hlc - 1));
    let wide = pool
        .encode(
            2,
            2,
            &[EnvelopeOp::Put {
                tree: WIDE,
                key: b"wide",
                value: b"v2",
            }],
        )
        .unwrap();
    let wide_bytes = pool.slice(wide).unwrap().as_bytes().to_vec();
    let second = pipe
        .replicate(&wide_bytes, now_us(), deadline(), &CommitBatchHeader::new())
        .unwrap();
    assert_eq!((first.pos, second.pos), (LogPos(1), LogPos(2)));

    assert_eq!(
        pipe.get_as_of(7, b"row", second.hlc).unwrap(),
        OverlayHit::Escrowed {
            base: EscrowBase::Put(b"v1".to_vec()),
            deltas: vec![EscrowDelta {
                column: 2,
                delta: -5,
                min_bound: 0,
            }],
        }
    );
    assert_eq!(
        pipe.get_as_of(WIDE, b"wide", second.hlc).unwrap(),
        OverlayHit::Put(b"v2".to_vec())
    );
    assert_eq!(
        pipe.get_as_of(WIDE % (1 << 32), b"wide", second.hlc)
            .unwrap(),
        OverlayHit::Absent,
        "the tree id was narrowed"
    );
    assert_eq!(
        pipe.overlay().header_as_of(3, first.hlc).unwrap(),
        Some(16_385)
    );

    let trees = Trees::default();
    let sink = Payloads::default();
    let mut materializer = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let done = pipe
        .materialize(&mut materializer, &trees, &[&sink])
        .unwrap()
        .unwrap();
    assert_eq!(done.pos, LogPos(2));
    assert_eq!(
        *sink.0.lock().unwrap(),
        vec![bytes, wide_bytes],
        "the sink receives the writer's ACE1 bytes"
    );
    assert_eq!(
        *trees.rows.lock().unwrap(),
        BTreeMap::from([
            ((7, b"row".to_vec()), Some(b"v1".to_vec())),
            ((WIDE, b"wide".to_vec()), Some(b"v2".to_vec())),
        ])
    );
    assert_eq!(*trees.headers.lock().unwrap(), vec![(3, 16_385)]);
    assert_eq!(
        *trees.escrows.lock().unwrap(),
        vec![(7, b"row".to_vec(), -5)]
    );
    assert_eq!(pipe.overlay().entries().unwrap(), 0);
    assert_eq!(
        pipe.materialize(&mut materializer, &trees, &[&sink])
            .unwrap(),
        None,
        "a materialized record is handed again"
    );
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
                .replicate(
                    &encode(i),
                    now_us() + SKEW_US,
                    deadline(),
                    &CommitBatchHeader::new(),
                )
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
                .replicate(&encode(i), now_us(), deadline(), &CommitBatchHeader::new())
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
    let torn_batch = CommitBatchHeader::new();
    assert!(matches!(
        pipe(b).replicate(&torn, now_us(), deadline(), &torn_batch),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(
        torn_batch.visibility(),
        BatchVisibility::Aborted,
        "a batch refused before its append is published aborted"
    );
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
    let sealed_batch = CommitBatchHeader::new();
    assert!(matches!(
        pipe(b).replicate(&encode(42), now_us(), deadline(), &sealed_batch),
        Err(LimboError::ReadOnly)
    ));
    assert_eq!(
        sealed_batch.visibility(),
        BatchVisibility::Aborted,
        "a batch a sealed loglet refused is published aborted"
    );
    assert!(matches!(
        pipe(a).loglet().append(b"follower", u64::MAX - 3),
        Err(LimboError::ReadOnly)
    ));
}

/// A target that keeps nothing: what is measured is the pipeline, not the trees.
struct NoTrees;

impl MaterializeTarget for NoTrees {
    fn apply(&self, _: EnvelopeOp<'_>, _: u64) -> amphora_engine::Result<()> {
        Ok(())
    }
}

/// `n`'s one-put ACE1 envelope: key `k{n}`, value `v`.
fn one_put(pool: &mut EnvelopeSlabPool, n: u64) -> Vec<u8> {
    let key = format!("k{n}").into_bytes();
    let env = pool
        .encode(
            n,
            n,
            &[EnvelopeOp::Put {
                tree: 1,
                key: &key,
                value: b"v",
            }],
        )
        .unwrap();
    let bytes = pool.slice(env).unwrap().as_bytes().to_vec();
    pool.mark_commit_ts(env, n).unwrap();
    pool.reclaim_through(n);
    bytes
}

/// CC-3.4 (review v3 P2 #2): do fill a member's overlay with one commit, park a second writer's
/// indexing for room, then materialize; expect the materializer to free room without waiting
/// behind the parked writer, the writer's commit indexed and published `Committed`, and a read
/// at its timestamp to see it.
#[test]
fn cc_3_4_a_parked_indexer_never_holds_back_the_materializer_that_frees_its_room() {
    let live = live(Durability::Persisted, 9);
    let leader = live.group.wait_leader(0, deadline()).unwrap();
    let mut pool = EnvelopeSlabPool::new(1 << 12, 2).unwrap();
    let (first, second) = (one_put(&mut pool, 1), one_put(&mut pool, 2));
    let charge = LogTailOverlay::charge_for(&first).unwrap();
    assert_eq!(charge, LogTailOverlay::charge_for(&second).unwrap());
    let pipe = CommitPipeline::new(live.group.loglet(leader).unwrap(), charge);
    let one = pipe
        .replicate(&first, now_us(), deadline(), &CommitBatchHeader::new())
        .unwrap();
    assert!(one.indexed);
    let batch = CommitBatchHeader::new();
    let (writer, materialized) = std::thread::scope(|s| {
        let w = s.spawn(|| pipe.replicate(&second, now_us(), deadline(), &batch));
        applied_through(pipe.loglet(), 2);
        // The writer holds the indexer and is parked for the room commit 1 holds.
        while !matches!(
            pipe.index_through(LogPos(2), Instant::now()),
            Err(LimboError::Busy)
        ) {
            assert_eq!(pipe.indexed().unwrap(), LogPos(1));
            std::thread::yield_now();
        }
        let mut materializer = KeyPartitionedMaterializer::new(1, LogPos(0)).unwrap();
        let m = pipe.materialize(&mut materializer, &NoTrees, &[]);
        (w.join().unwrap(), m)
    });
    assert_eq!(materialized.unwrap().unwrap().pos, LogPos(1));
    let two = writer.unwrap();
    assert_eq!((two.pos, two.indexed), (LogPos(2), true));
    assert_eq!(batch.visibility(), BatchVisibility::Committed(two.hlc));
    assert_eq!(
        pipe.get_as_of(1, b"k2", two.hlc).unwrap(),
        OverlayHit::Put(b"v".to_vec())
    );
}

/// CC-3.3 (review v3 P2 #3): do commit 200 envelopes on a group whose members keep 4 KiB of
/// records, the leader materializing and compacting each while its followers compact nothing;
/// expect every commit to succeed, the followers to hold their apply instead of halting, and
/// each to apply the whole log once it materializes and compacts.
#[test]
fn cc_3_3_a_followers_past_their_tail_budget_hold_apply_and_catch_up_never_halting() {
    let align = Alignment::new(4096).unwrap();
    let sector = Alignment::new(512).unwrap();
    let devices: Vec<SimDevice> = (0..3)
        .map(|i| SimDevice::new(align, sector, 700 + i, 2).unwrap())
        .collect();
    let files = devices.iter().map(|d| d.handle().unwrap()).collect();
    let tail_bytes = 4096;
    let group = RaftLogGroup::start(
        files,
        GroupSettings {
            tail_bytes,
            ..settings(Durability::Persisted)
        },
    )
    .unwrap();
    let leader = group.wait_leader(0, deadline()).unwrap();
    let pipe = CommitPipeline::new(group.loglet(leader).unwrap(), 1 << 20);
    let mut pool = EnvelopeSlabPool::new(1 << 16, 2).unwrap();
    let mut materializer = KeyPartitionedMaterializer::new(1, LogPos(0)).unwrap();
    let mut committed_bytes = 0u64;
    for n in 1..=200u64 {
        let bytes = one_put(&mut pool, n);
        committed_bytes += bytes.len() as u64;
        let c = pipe
            .replicate(&bytes, now_us(), deadline(), &CommitBatchHeader::new())
            .unwrap_or_else(|e| panic!("commit {n} failed: {e:?}"));
        assert_eq!(c.pos, LogPos(n));
        let done = pipe
            .materialize(&mut materializer, &NoTrees, &[])
            .unwrap()
            .unwrap();
        pipe.loglet().compact_through(done.pos).unwrap();
    }
    assert!(committed_bytes > 2 * tail_bytes);
    let followers: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    for id in &followers {
        let loglet = group.loglet(*id).unwrap();
        assert!(
            matches!(
                loglet.wait_durable_past(LogPos(u64::MAX - 1), Instant::now()),
                Err(LimboError::Busy)
            ),
            "follower {id} halted"
        );
        let kept: u64 = loglet
            .read_durable(LogPos(0))
            .unwrap()
            .iter()
            .map(|r| r.payload.len() as u64)
            .sum();
        assert!(
            loglet.durable_pos() < LogPos(200) && kept < committed_bytes,
            "follower {id} kept every record past its budget"
        );
    }
    for id in followers {
        let fpipe = CommitPipeline::new(group.loglet(id).unwrap(), 1 << 20);
        let mut m = KeyPartitionedMaterializer::new(1, LogPos(0)).unwrap();
        while m.applied() < LogPos(200) {
            match fpipe.materialize(&mut m, &NoTrees, &[]).unwrap() {
                Some(done) => fpipe.loglet().compact_through(done.pos).unwrap(),
                None => {
                    let at = fpipe.loglet().durable_pos();
                    fpipe.loglet().wait_durable_past(at, deadline()).unwrap();
                }
            }
        }
        assert_eq!(fpipe.loglet().durable_pos(), LogPos(200), "follower {id}");
    }
    let n = 201;
    let bytes = one_put(&mut pool, n);
    assert_eq!(
        pipe.replicate(&bytes, now_us(), deadline(), &CommitBatchHeader::new())
            .unwrap()
            .pos,
        LogPos(n)
    );
    drop(group);
    drop(devices);
}

/// CC-3.4 (w2-seams-gemini #3): do commit an envelope larger than the pipeline's overlay budget
/// so `index_through` fails with `MemoryBudget` while nothing is indexed ahead of the
/// materializer; expect `CommitPipeline::materialize` to return `Err(LimboError::MemoryBudget)`
/// rather than swallowing it into `Ok(None)`.
#[test]
fn cc_3_4_materialize_returns_memory_budget_when_overlay_cannot_fit_next_record() {
    let live = live(Durability::Persisted, 10);
    let leader = live.group.wait_leader(0, deadline()).unwrap();
    let mut pool = EnvelopeSlabPool::new(1 << 12, 2).unwrap();
    let small = one_put(&mut pool, 1);
    let small_charge = LogTailOverlay::charge_for(&small).unwrap();
    let big_env = pool
        .encode(
            2,
            2,
            &[EnvelopeOp::Put {
                tree: 1,
                key: b"big-key",
                value: &[0xab; 512],
            }],
        )
        .unwrap();
    let big = pool.slice(big_env).unwrap().as_bytes().to_vec();
    let big_charge = LogTailOverlay::charge_for(&big).unwrap();
    assert!(big_charge > small_charge);

    // Case 1: overlay budget smaller than record 1 (nothing ever indexed or materialized).
    let tiny_pipe = CommitPipeline::new(live.group.loglet(leader).unwrap(), small_charge - 1);
    let t1 = tiny_pipe.loglet().append(&small, 1).unwrap();
    assert_eq!(
        tiny_pipe.loglet().await_durable(t1, deadline()).unwrap(),
        LogPos(1)
    );
    let mut m1 = KeyPartitionedMaterializer::new(1, LogPos(0)).unwrap();
    match tiny_pipe.materialize(&mut m1, &NoTrees, &[]) {
        Err(LimboError::MemoryBudget(full)) => {
            assert_eq!(full.asked, small_charge);
            assert_eq!(full.limit, small_charge - 1);
        }
        other => panic!("expected MemoryBudget on unindexable record 1, got {other:?}"),
    }

    // Case 2: record 1 fits and materializes, leaving overlay empty; record 2 exceeds budget.
    let fit_pipe = CommitPipeline::new(live.group.loglet(leader).unwrap(), small_charge);
    let mut m2 = KeyPartitionedMaterializer::new(1, LogPos(0)).unwrap();
    let done = fit_pipe
        .materialize(&mut m2, &NoTrees, &[])
        .unwrap()
        .unwrap();
    assert_eq!(done.pos, LogPos(1));
    assert_eq!(fit_pipe.overlay().held_bytes().unwrap(), 0);
    let t2 = fit_pipe.loglet().append(&big, 2).unwrap();
    assert_eq!(
        fit_pipe.loglet().await_durable(t2, deadline()).unwrap(),
        LogPos(2)
    );
    match fit_pipe.materialize(&mut m2, &NoTrees, &[]) {
        Err(LimboError::MemoryBudget(full)) => {
            assert_eq!(full.asked, big_charge);
            assert_eq!(full.limit, small_charge);
        }
        other => panic!("expected MemoryBudget on unindexable record 2, got {other:?}"),
    }
}

/// CC-3.4 (w2-v34-claude #1): do make two durable commits where only the first is indexed in the
/// overlay; expect `CommitPipeline::get_as_of` to serve snapshots at or before the first commit's
/// HLC (and strictly before the second's), refuse snapshots at or past the unindexed commit's HLC
/// with `LimboError::Busy`, and serve the second commit once indexed.
#[test]
fn cc_3_4_get_as_of_refuses_busy_past_unindexed_durable_commit_and_serves_once_indexed() {
    let live = live(Durability::Persisted, 11);
    let leader = live.group.wait_leader(0, deadline()).unwrap();
    let follower = leader % 3 + 1;
    let lead_pipe = CommitPipeline::new(live.group.loglet(leader).unwrap(), 64 << 20);
    let mut pool = EnvelopeSlabPool::new(1 << 12, 2).unwrap();
    let first = one_put(&mut pool, 1);
    let second = one_put(&mut pool, 2);
    let charge = LogTailOverlay::charge_for(&first).unwrap();
    assert_eq!(charge, LogTailOverlay::charge_for(&second).unwrap());

    let t0 = now_us();
    let one = lead_pipe
        .replicate(&first, t0, deadline(), &CommitBatchHeader::new())
        .unwrap();
    // Advance wall clock so there is a timestamp strictly between `one.hlc` and `two.hlc`.
    let two = lead_pipe
        .replicate(&second, t0 + 10_000, deadline(), &CommitBatchHeader::new())
        .unwrap();
    assert!(two.hlc > one.hlc + 1);

    // Follower has both durable commits, but indexes only position 1 (`overlay_budget = charge`).
    let follower_loglet = live.group.loglet(follower).unwrap();
    applied_through(&follower_loglet, 2);
    let fpipe = CommitPipeline::new(follower_loglet, charge);
    assert_eq!(
        fpipe.index_through(LogPos(1), deadline()).unwrap(),
        LogPos(1)
    );
    assert_eq!(fpipe.loglet().durable_pos(), LogPos(2));

    // At `one.hlc` (already indexed): served cleanly.
    assert_eq!(
        fpipe.get_as_of(1, b"k1", one.hlc).unwrap(),
        OverlayHit::Put(b"v".to_vec())
    );
    // Strictly between `one.hlc` and `two.hlc`: no unindexed commit falls at or before it.
    assert_eq!(
        fpipe.get_as_of(1, b"k1", one.hlc + 1).unwrap(),
        OverlayHit::Put(b"v".to_vec())
    );
    assert_eq!(
        fpipe.get_as_of(1, b"k2", one.hlc + 1).unwrap(),
        OverlayHit::Absent
    );
    // At or past `two.hlc` (unindexed durable commit): must refuse Busy, never return Absent.
    assert!(matches!(
        fpipe.get_as_of(1, b"k2", two.hlc),
        Err(LimboError::Busy)
    ));
    assert!(matches!(
        fpipe.get_as_of(1, b"k2", two.hlc + 100),
        Err(LimboError::Busy)
    ));

    // Once commit 1 is materialized and commit 2 is indexed, `two.hlc` serves `k2`.
    let mut m = KeyPartitionedMaterializer::new(1, LogPos(0)).unwrap();
    assert_eq!(
        fpipe
            .materialize(&mut m, &NoTrees, &[])
            .unwrap()
            .unwrap()
            .pos,
        LogPos(1)
    );
    assert_eq!(
        fpipe.index_through(LogPos(2), deadline()).unwrap(),
        LogPos(2)
    );
    assert_eq!(
        fpipe.get_as_of(1, b"k2", two.hlc).unwrap(),
        OverlayHit::Put(b"v".to_vec())
    );
}
