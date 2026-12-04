//! `docs/CONCURRENCY_DESIGN.md` Phase 3 Items 3.3 and 3.4: the loglet's power-cut safety
//! (S3.3.1), its compaction fence (S3.3.3), the flush-wave law on a slow and a fast disk
//! (S3.3.4), reads that see every durable commit while the materializer is stalled (S3.4.1), and
//! the overlay's byte bound, a chain's reconfiguration and the materializer's ordered fan-out
//! (S3.4.2). Every wait wakes on an event; deadlines here only stop a hang.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::commit_envelope::{
    envelope_encoded_len, EnvelopeOp, EnvelopeSlabPool, EnvelopeSlice,
};
use amphora_engine::storage::versioned::disk::{Disk, File, Simulated};
use amphora_engine::storage::versioned::log_overlay::{
    merge_range, DownstreamSink, EscrowBase, EscrowDelta, KeyPartitionedMaterializer,
    LogTailOverlay, MaterializeTarget, OverlayHit,
};
use amphora_engine::storage::versioned::resolver::{HlcClock, HlcTimestamp};
use amphora_engine::storage::versioned::virtual_log::{
    AdaptiveWaveLaw, LogPos, LogRecord, LogTicket, Loglet, VirtualLog, VirtualLogChain,
};
use amphora_engine::LimboError;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const STAGING: u64 = 64 << 20;

fn hang_guard() -> Instant {
    Instant::now() + Duration::from_secs(120)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Entry `pos`'s payload under `seed`: 1 to 1300 bytes, so frames straddle 512-byte sectors.
fn payload(seed: u64, pos: u64) -> Vec<u8> {
    let mut r = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ pos.wrapping_add(1) | 1);
    let len = 1 + r.below(1300) as usize;
    (0..len).map(|_| r.next() as u8).collect()
}

/// What a crash-injected workload did before its disk stopped.
struct Run {
    appended: u64,
    acked: u64,
    fence: u64,
}

/// Appends cohorts of 1 to 6 entries, awaiting each cohort's last, and every fourth cohort
/// publishes half the acknowledged prefix as materialized and compacts through it.
fn workload(disk: &Simulated, seed: u64) -> Run {
    let mut run = Run {
        appended: 0,
        acked: 0,
        fence: 0,
    };
    let Ok(log) = Loglet::open(disk, 0, STAGING) else {
        return run;
    };
    let mut r = Rng(seed | 1);
    for cohort in 0..24u64 {
        let mut last = None;
        for _ in 0..1 + r.below(6) {
            let pos = run.appended + 1;
            match log.append(&payload(seed, pos), pos) {
                Ok(t) => {
                    run.appended = pos;
                    last = Some(t);
                }
                Err(_) => return run,
            }
        }
        match log.await_durable(last.unwrap(), hang_guard()) {
            Ok(p) => run.acked = p.0,
            Err(_) => return run,
        }
        if cohort % 4 == 3 {
            let fence = run.acked / 2;
            log.note_materialized(LogPos(fence));
            run.fence = fence;
            if log.compact_through(LogPos(fence)).is_err() {
                return run;
            }
        }
    }
    run
}

fn replay(disk: &Simulated) -> Vec<LogRecord> {
    let log = Loglet::open(disk, 0, STAGING).unwrap();
    log.read_durable(LogPos(0)).unwrap()
}

/// S3.3.1 (`T-T1.3.1`): do crash a workload at every op count a seed picks across 500 seeds and
/// cut the power, keeping of each unflushed write all, none or a sector prefix; expect every
/// acknowledged entry replayed, nothing torn or foreign replayed, and positions contiguous.
#[test]
fn s3_3_1_a_power_cut_loses_no_acknowledged_entry_and_replays_no_torn_one() {
    let mut torn_tails = 0u64;
    let mut crashed_mid_flush = 0u64;
    for seed in 1..=500u64 {
        let whole = Simulated::new(seed, 1).unwrap();
        let full = workload(&whole, seed);
        assert_eq!(
            full.acked, full.appended,
            "seed {seed}: an uncrashed run acks all"
        );
        let ops = whole.operations();

        let disk = Simulated::new(seed, 1).unwrap();
        disk.crash_after(seed.wrapping_mul(7919) % ops);
        let run = workload(&disk, seed);
        disk.power_cut().unwrap();
        let got = replay(&disk);

        if run.appended > run.acked {
            crashed_mid_flush += 1;
        }
        let first = got.first().map_or(run.fence + 1, |r| r.pos.0);
        assert!(
            first <= run.fence + 1,
            "seed {seed}: entries after the fence {} were dropped: replay starts at {first}",
            run.fence
        );
        for (i, rec) in got.iter().enumerate() {
            assert_eq!(
                rec.pos.0,
                first + i as u64,
                "seed {seed}: a gap in the replay"
            );
            assert!(
                rec.pos.0 <= run.appended,
                "seed {seed}: replayed a never-appended entry"
            );
            assert_eq!(
                rec.hlc_ts, rec.pos.0,
                "seed {seed}: wrong hlc at {}",
                rec.pos.0
            );
            assert_eq!(
                rec.payload,
                payload(seed, rec.pos.0),
                "seed {seed}: entry {} replayed torn or foreign",
                rec.pos.0
            );
        }
        let last = got.last().map_or(first - 1, |r| r.pos.0);
        assert!(
            last >= run.acked,
            "seed {seed}: acknowledged {} but replayed through {last}",
            run.acked
        );
        if last < run.appended {
            torn_tails += 1;
        }
        // A reopened loglet continues after what it replayed, never reusing a position.
        let log = Loglet::open(&disk, 0, STAGING).unwrap();
        let t = log.append(b"after", u64::MAX).unwrap();
        assert_eq!(
            t.pos().0,
            last + 1,
            "seed {seed}: position reused after recovery"
        );
    }
    assert!(
        crashed_mid_flush > 0,
        "no seed crashed between an append and its flush"
    );
    assert!(
        torn_tails > 0,
        "no seed lost an unflushed tail: the crash model went unexercised"
    );
}

/// S3.3.1 (`T-T1.3.1`): do damage one byte inside a flushed frame's payload, as a dropped
/// sector would, and reopen; expect the replay to end just before that frame, the reopened
/// loglet to cut it and all after it, and the next append to take its position.
#[test]
fn s3_3_1_b_a_frame_with_a_damaged_inner_sector_ends_the_replay_there() {
    let disk = Simulated::new(31, 1).unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    let mut last = None;
    for pos in 1..=20u64 {
        last = Some(log.append(&payload(31, pos), pos).unwrap());
    }
    log.await_durable(last.unwrap(), hang_guard()).unwrap();
    drop(log);
    let frame = |pos: u64| 32 + payload(31, pos).len() as u64;
    let at = (1..10).map(frame).sum::<u64>() + 32 + payload(31, 10).len() as u64 / 2;
    let file = File::Redo { lane: 0, turn: 0 };
    let mut byte = [0u8; 1];
    disk.read_at(file, at, &mut byte).unwrap();
    disk.write_at(file, at, &[!byte[0]]).unwrap();
    disk.sync(file).unwrap();
    let got = replay(&disk);
    assert_eq!(
        got.iter().map(|r| r.pos.0).collect::<Vec<_>>(),
        (1..=9).collect::<Vec<_>>()
    );
    assert!(got.iter().all(|r| r.payload == payload(31, r.pos.0)));
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    assert_eq!(log.append(b"next", u64::MAX).unwrap().pos(), LogPos(10));
}

/// S3.3.3 (`T-T1.3.1`): do commit 2,000 entries while the materializer publishes nothing and
/// ask to compact through all of them; expect a typed refusal that drops nothing, and after a
/// power cut all 2,000 replayed. Then publish the fence: compaction drops only what it covers
/// and positions keep rising across a reopen.
#[test]
fn s3_3_3_compaction_never_drops_what_the_materializer_has_not_published() {
    let disk = Simulated::new(33, 1).unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    for cohort in 0..40u64 {
        let mut last = None;
        for i in 1..=50u64 {
            let pos = cohort * 50 + i;
            last = Some(log.append(&payload(3, pos), pos).unwrap());
        }
        log.await_durable(last.unwrap(), hang_guard()).unwrap();
    }
    assert_eq!(log.durable_pos(), LogPos(2000));
    let bytes = log.disk_bytes().unwrap();
    for p in [1, 1000, 2000] {
        assert!(
            matches!(
                log.compact_through(LogPos(p)),
                Err(LimboError::InvalidArgument(_))
            ),
            "compaction through {p} passed a fence of 0"
        );
    }
    assert_eq!(
        log.disk_bytes().unwrap(),
        bytes,
        "a refused compaction dropped bytes"
    );
    drop(log);
    disk.power_cut().unwrap();
    let got = replay(&disk);
    assert_eq!(got.len(), 2000);
    for (i, rec) in got.iter().enumerate() {
        assert_eq!(rec.pos, LogPos(i as u64 + 1));
        assert_eq!(rec.payload, payload(3, rec.pos.0));
    }

    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    log.note_materialized(LogPos(2000));
    assert!(matches!(
        log.compact_through(LogPos(2001)),
        Err(LimboError::InvalidArgument(_))
    ));
    log.compact_through(LogPos(2000)).unwrap();
    let mut last = None;
    for pos in 2001..=2010u64 {
        last = Some(log.append(&payload(3, pos), pos).unwrap());
    }
    log.await_durable(last.unwrap(), hang_guard()).unwrap();
    log.compact_through(LogPos(2000)).unwrap();
    assert!(
        log.disk_bytes().unwrap() < bytes / 10,
        "compacting through the published fence kept the covered segment"
    );
    drop(log);
    disk.power_cut().unwrap();
    let got = replay(&disk);
    let positions: Vec<u64> = got.iter().map(|r| r.pos.0).collect();
    assert_eq!(positions, (2001..=2010).collect::<Vec<_>>());
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    assert_eq!(log.append(b"next", u64::MAX).unwrap().pos(), LogPos(2011));
}

/// One simulated round of a group commit: a backlog of `q` batches built in `waves` waves and
/// flushed once per wave. Returns the fsyncs it took.
fn simulate_round(law: &mut AdaptiveWaveLaw, q: u64, apply_ns: impl Fn(u64) -> u64, f: u64) -> u64 {
    let waves = law.waves(q);
    let per_wave = q.div_ceil(waves);
    let mut left = q;
    let mut fsyncs = 0;
    while left > 0 {
        let n = per_wave.min(left);
        law.observe_cohort(n, apply_ns(n));
        law.observe_flush(f);
        fsyncs += 1;
        left -= n;
    }
    fsyncs
}

/// S3.3.4: do drive the law through 50 rounds of an 8-batch backlog on a toaster disk
/// (`F = 8 ms`, a batch's cohort costing 0.5 ms) and on an apply-bound NVMe load
/// (`F = 0.3 ms`, 5 ms a batch); expect one wave and one fsync a round on the toaster from
/// the first round on, and two pipelined waves on the NVMe load once measured: the choice
/// `N / max(A, 2F) > N / (A + F)` makes by hand.
#[test]
fn s3_3_4_wave_law_keeps_one_wave_on_a_toaster_and_pipelines_an_apply_bound_load() {
    let ms = 1_000_000u64;
    let mut toaster = AdaptiveWaveLaw::new();
    let rounds: Vec<u64> = (0..50)
        .map(|_| simulate_round(&mut toaster, 8, |n| n * ms / 2, 8 * ms))
        .collect();
    assert!(
        rounds.iter().all(|&f| f == 1),
        "the toaster double-fsynced: {rounds:?}"
    );
    // By hand: A = 4 ms, F = 8 ms: max(A, 2F) = 16 ms > A + F = 12 ms, so one wave is faster.
    let (a, f) = (4 * ms, 8 * ms);
    assert!(a.max(2 * f) > a + f);
    assert_eq!(toaster.waves(8), 1);

    let mut nvme = AdaptiveWaveLaw::new();
    let rounds: Vec<u64> = (0..50)
        .map(|_| simulate_round(&mut nvme, 8, |n| n * 5 * ms, 3 * ms / 10))
        .collect();
    assert_eq!(
        rounds[0], 1,
        "a cold law never splits a backlog it has not measured"
    );
    assert!(
        rounds[1..].iter().all(|&f| f == 2),
        "NVMe did not pipeline: {rounds:?}"
    );
    // By hand: A = 40 ms, F = 0.3 ms: max(A, 2F) = 40 ms < A + F = 40.3 ms, so two waves are.
    let (a, f) = (40 * ms, 3 * ms / 10);
    assert!(a.max(2 * f) < a + f);
    assert_eq!(nvme.waves(8), 2);

    // A one-batch race never overwrites the multi-batch timing the law decides by.
    nvme.observe_cohort(1, 1);
    assert_eq!(nvme.waves(8), 2);
    // A single batch is never split, however slow.
    assert_eq!(nvme.waves(1), 1);
}

/// The trees a materializer fills: a key's latest value, refusing an operation older than one it
/// applied to the same key.
type TreeKey = (u64, Vec<u8>);

#[derive(Default)]
struct Trees {
    rows: Mutex<BTreeMap<TreeKey, (u64, Vec<u8>)>>,
    deleted: Mutex<BTreeMap<TreeKey, u64>>,
    /// Header ops applied: `(commit_ts, field, value)`.
    headers: Mutex<Vec<(u64, u32, u64)>>,
    fail_at: Option<u64>,
}

impl Trees {
    fn get(&self, tree: u64, key: &[u8]) -> Option<Vec<u8>> {
        self.rows
            .lock()
            .unwrap()
            .get(&(tree, key.to_vec()))
            .map(|(_, v)| v.clone())
    }

    fn range(&self, tree: u64, lo: &[u8], hi: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.rows
            .lock()
            .unwrap()
            .range((tree, lo.to_vec())..(tree, hi.to_vec()))
            .map(|((_, k), (_, v))| (k.clone(), v.clone()))
            .collect()
    }
}

/// An escrow row's value: one little-endian `i64` column, the codec the test rows use.
fn fold(row: Option<Vec<u8>>, deltas: &[EscrowDelta]) -> amphora_engine::Result<Option<Vec<u8>>> {
    let row = row.ok_or_else(|| LimboError::InternalError("an escrow add on no row".into()))?;
    let mut n = i64::from_le_bytes(row.try_into().unwrap());
    for d in deltas {
        n += d.delta;
        if n < d.min_bound {
            return Err(LimboError::InternalError(
                "an escrow add passed its bound".into(),
            ));
        }
    }
    Ok(Some(n.to_le_bytes().to_vec()))
}

impl MaterializeTarget for Trees {
    fn apply(&self, op: EnvelopeOp<'_>, ts: u64) -> amphora_engine::Result<()> {
        if self.fail_at == Some(ts) {
            return Err(LimboError::InternalError("injected apply failure".into()));
        }
        let (tree, key, value) = match op {
            EnvelopeOp::Put { tree, key, value } => (tree, key, Some(value.to_vec())),
            EnvelopeOp::Remove { tree, key } => (tree, key, None),
            EnvelopeOp::EscrowAdd {
                tree,
                key,
                column,
                delta,
                min_bound,
            } => {
                let row = self.get(tree, key);
                let folded = fold(
                    row,
                    &[EscrowDelta {
                        column,
                        delta,
                        min_bound,
                    }],
                )?;
                (tree, key, folded)
            }
            EnvelopeOp::Header { field, value } => {
                self.headers.lock().unwrap().push((ts, field, value));
                return Ok(());
            }
        };
        let k = (tree, key.to_vec());
        let mut rows = self.rows.lock().unwrap();
        let mut deleted = self.deleted.lock().unwrap();
        let newest = rows.get(&k).map(|(t, _)| *t).max(deleted.get(&k).copied());
        if newest.is_some_and(|t| t > ts) {
            return Err(LimboError::InternalError(
                "applied out of commit order".into(),
            ));
        }
        match value {
            Some(v) => {
                deleted.remove(&k);
                rows.insert(k, (ts, v));
            }
            None => {
                rows.remove(&k);
                deleted.insert(k, ts);
            }
        }
        Ok(())
    }
}

/// A change feed: what it was handed, in order.
#[derive(Default)]
struct Feed(Mutex<Vec<(u64, u64)>>);

impl DownstreamSink for Feed {
    fn deliver(&self, record: &LogRecord) -> amphora_engine::Result<()> {
        self.0.lock().unwrap().push((record.pos.0, record.hlc_ts));
        Ok(())
    }
}

/// A sink keeping the payloads it was handed, in order.
#[derive(Default)]
struct Payloads(Mutex<Vec<Vec<u8>>>);

impl DownstreamSink for Payloads {
    fn deliver(&self, record: &LogRecord) -> amphora_engine::Result<()> {
        self.0.lock().unwrap().push(record.payload.clone());
        Ok(())
    }
}

fn key(n: u64) -> Vec<u8> {
    format!("k{n:05}").into_bytes()
}

/// `ops` encoded once as an ACE1 frame, the bytes a writer hands the log.
fn ace1(ops: &[EnvelopeOp<'_>]) -> Vec<u8> {
    let mut pool = EnvelopeSlabPool::new(envelope_encoded_len(ops).unwrap(), 1).unwrap();
    let envelope = pool.encode(1, 1, ops).unwrap();
    pool.slice(envelope).unwrap().as_bytes().to_vec()
}

/// A read at `snap`: the overlay's version, else the trees'.
fn read(
    overlay: &LogTailOverlay,
    trees: &Trees,
    tree: u64,
    k: &[u8],
    snap: u64,
) -> Option<Vec<u8>> {
    match overlay.get_as_of(tree, k, snap).unwrap() {
        OverlayHit::Put(v) => Some(v),
        OverlayHit::Deleted => None,
        OverlayHit::Absent => trees.get(tree, k),
        OverlayHit::Escrowed { base, deltas } => {
            let under = match base {
                EscrowBase::Trees => trees.get(tree, k),
                EscrowBase::Put(v) => Some(v),
                EscrowBase::Deleted => None,
            };
            fold(under, &deltas).unwrap()
        }
    }
}

fn scan(
    overlay: &LogTailOverlay,
    trees: &Trees,
    tree: u64,
    lo: &[u8],
    hi: &[u8],
    snap: u64,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    merge_range(
        trees.range(tree, lo, hi),
        overlay.range_as_of(tree, lo, hi, snap).unwrap(),
        &fold,
    )
    .unwrap()
}

/// Commits one transaction: reserves overlay room, appends, awaits durability, indexes.
fn commit(
    log: &dyn VirtualLog,
    overlay: &LogTailOverlay,
    ops: &[EnvelopeOp<'_>],
    ts: u64,
) -> LogPos {
    let env = ace1(ops);
    let room = overlay
        .reserve(LogTailOverlay::charge_for(&env).unwrap())
        .unwrap();
    let ticket = log.append(&env, ts).unwrap();
    let pos = log.await_durable(ticket, hang_guard()).unwrap();
    overlay
        .index_durable(room, ts, env.into_boxed_slice())
        .unwrap();
    pos
}

/// S3.4.1: do commit 1,000 transactions of puts, updates, deletes and range
/// inserts while the materializer applies nothing, reading each touched key and a range right
/// after each commit; expect every read to equal an independent model, then, once the
/// materializer catches up on 4 workers, the trees to equal the model with the overlay empty.
#[test]
fn s3_4_1_reads_see_every_durable_commit_while_the_materializer_is_stalled() {
    let disk = Simulated::new(41, 1).unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    let overlay = LogTailOverlay::new(64 << 20);
    let trees = Trees::default();
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut r = Rng(0x5eed);
    let mut overlay_reads = 0u64;
    for ts in 1..=1000u64 {
        let mut owned: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        match r.below(4) {
            0 | 1 => {
                let k = key(r.below(400));
                owned.push((k, Some(format!("v{ts}").into_bytes())));
            }
            2 => {
                if let Some(k) = model
                    .keys()
                    .nth(r.below(model.len().max(1) as u64) as usize)
                {
                    owned.push((k.clone(), None));
                } else {
                    owned.push((key(r.below(400)), None));
                }
            }
            _ => {
                let start = r.below(390);
                for n in start..start + 1 + r.below(8) {
                    owned.push((key(n), Some(format!("r{ts}-{n}").into_bytes())));
                }
            }
        }
        let ops: Vec<EnvelopeOp<'_>> = owned
            .iter()
            .map(|(k, v)| match v {
                Some(value) => EnvelopeOp::Put {
                    tree: 1,
                    key: k,
                    value,
                },
                None => EnvelopeOp::Remove { tree: 1, key: k },
            })
            .collect();
        commit(&log, &overlay, &ops, ts);
        for (k, v) in &owned {
            match v {
                Some(v) => model.insert(k.clone(), v.clone()),
                None => model.remove(k),
            };
        }
        assert!(
            overlay.needs_overlay(ts),
            "a stalled materializer published {ts}"
        );
        for (k, _) in &owned {
            assert_eq!(
                read(&overlay, &trees, 1, k, ts),
                model.get(k).cloned(),
                "ts {ts}: {k:?}"
            );
            overlay_reads += 1;
        }
        let lo = key(r.below(400));
        let hi = key(r.below(400) + 1);
        let want: Vec<(Vec<u8>, Vec<u8>)> = model
            .range(lo.clone()..hi.clone().max(lo.clone()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(
            scan(&overlay, &trees, 1, &lo, &hi.max(lo.clone()), ts),
            want,
            "ts {ts}"
        );
    }
    assert!(overlay_reads >= 1000);
    assert!(
        trees.rows.lock().unwrap().is_empty(),
        "the stalled materializer applied"
    );
    // A snapshot from before a commit does not see it.
    let k = key(7);
    let before: Option<Vec<u8>> = None;
    if overlay.get_as_of(1, &k, 0).unwrap() != OverlayHit::Absent {
        panic!("a snapshot at 0 saw a commit");
    }
    assert_eq!(read(&overlay, &trees, 1, &k, 0), before);

    let feed = Feed::default();
    let mut materializer = KeyPartitionedMaterializer::new(4, LogPos(0)).unwrap();
    let records = log.read_durable(LogPos(0)).unwrap();
    assert_eq!(records.len(), 1000);
    let done = materializer
        .materialize(&records, &trees, &[&feed], &overlay, &log)
        .unwrap();
    assert_eq!(done.commit_ts, 1000);
    assert!(!overlay.needs_overlay(1000));
    assert_eq!(overlay.entries().unwrap(), 0);
    assert_eq!(
        overlay.held_bytes().unwrap(),
        0,
        "materialized slabs kept their bytes"
    );
    let in_trees: BTreeMap<Vec<u8>, Vec<u8>> = trees.range(1, b"", b"\xff").into_iter().collect();
    assert_eq!(
        in_trees, model,
        "the trees differ from the model once caught up"
    );
    for n in 0..400 {
        assert_eq!(
            read(&overlay, &trees, 1, &key(n), 1000),
            model.get(&key(n)).cloned()
        );
    }
    let fed: Vec<u64> = feed.0.lock().unwrap().iter().map(|(p, _)| *p).collect();
    assert_eq!(
        fed,
        (1..=1000).collect::<Vec<_>>(),
        "the feed lost or reordered a commit"
    );
    log.compact_through(LogPos(1000)).unwrap();
}

/// S3.4.2: do fill the overlay's byte budget with a stalled materializer; expect a typed
/// `MemoryBudget` refusal before anything is appended, a dropped reservation returning its
/// bytes, and a parked reservation granted once the materializer drains.
#[test]
fn s3_4_2_a_a_full_overlay_refuses_then_drains_when_the_materializer_advances() {
    let disk = Simulated::new(42, 1).unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    let env = ace1(&[EnvelopeOp::Put {
        tree: 2,
        key: b"k0",
        value: b"0123456789",
    }]);
    let charge = LogTailOverlay::charge_for(&env).unwrap();
    let overlay = LogTailOverlay::new(charge * 3);
    for ts in 1..=3u64 {
        commit(
            &log,
            &overlay,
            &[EnvelopeOp::Put {
                tree: 2,
                key: format!("k{ts}").as_bytes(),
                value: b"0123456789",
            }],
            ts,
        );
    }
    assert_eq!(overlay.held_bytes().unwrap(), charge * 3);
    match overlay.reserve(charge) {
        Err(LimboError::MemoryBudget(full)) => {
            assert_eq!(
                (full.asked, full.held, full.limit),
                (charge, charge * 3, charge * 3)
            );
        }
        Err(other) => panic!("a full overlay refused with {other:?}"),
        Ok(_) => panic!("a full overlay granted room"),
    }
    assert!(matches!(
        overlay.reserve_waiting(charge, Instant::now()),
        Err(LimboError::MemoryBudget(_))
    ));
    assert_eq!(
        log.durable_pos(),
        LogPos(3),
        "a refused commit reached the log"
    );
    assert!(matches!(
        overlay.reserve(charge * 4),
        Err(LimboError::MemoryBudget(_))
    ));

    let trees = Trees::default();
    let mut materializer = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    std::thread::scope(|s| {
        let waiter = s.spawn(|| {
            overlay
                .reserve_waiting(charge, hang_guard())
                .map(|room| room.bytes())
        });
        let records = log.read_durable(LogPos(0)).unwrap();
        materializer
            .materialize(&records[..1], &trees, &[], &overlay, &log)
            .unwrap();
        assert_eq!(waiter.join().unwrap().unwrap(), charge);
    });
    assert_eq!(
        overlay.held_bytes().unwrap(),
        charge * 2,
        "the granted room was not returned on drop"
    );
    assert_eq!(trees.get(2, b"k1"), Some(b"0123456789".to_vec()));
}

/// S3.4.2: do reconfigure a chain from one loglet to the next while four writers append; expect
/// the first sealed at its last position `L`, the next serving `L + 1` on, every acknowledged
/// entry readable exactly once in a gapless order, the sealed loglet refusing appends after a
/// power cut, and a reconfiguration past the chain's capacity refused.
#[test]
fn s3_4_2_b_a_sealed_loglet_continues_at_l_plus_one_with_no_entry_lost() {
    let disk = Simulated::new(43, 2).unwrap();
    let first = Loglet::open(&disk, 0, STAGING).unwrap();
    let second = Loglet::open(&disk, 1, STAGING).unwrap();
    let chain = VirtualLogChain::new(&first, 2).unwrap();
    let hlc = Mutex::new(0u64);
    let acked = Mutex::new(Vec::new());
    let (some_durable, durable_seen) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        for w in 0..4u64 {
            let (chain, hlc, acked) = (&chain, &hlc, &acked);
            let some_durable = some_durable.clone();
            s.spawn(move || {
                for i in 0..60u64 {
                    let body = format!("w{w}-{i}").into_bytes();
                    let ticket = {
                        let mut h = hlc.lock().unwrap();
                        *h += 1;
                        chain.append(&body, *h).unwrap()
                    };
                    let pos = chain.await_durable(ticket, hang_guard()).unwrap();
                    acked.lock().unwrap().push((pos.0, body));
                    if i == 10 {
                        some_durable.send(()).unwrap();
                    }
                }
            });
        }
        durable_seen.recv().unwrap();
        let sealed_at = chain.reconfigure(&second).unwrap();
        assert!(
            sealed_at.0 >= 11,
            "sealed before the writer's acknowledged entries"
        );
        assert_eq!(
            first.durable_pos(),
            sealed_at,
            "the first loglet's last position is L"
        );
    });
    let mut acked = acked.into_inner().unwrap();
    acked.sort();
    assert_eq!(acked.len(), 240);
    let positions: Vec<u64> = acked.iter().map(|(p, _)| *p).collect();
    assert_eq!(
        positions,
        (1..=240).collect::<Vec<_>>(),
        "a position was lost or repeated"
    );
    let l = first.durable_pos().0;
    assert_eq!(
        second.durable_pos().0,
        240 - l,
        "the next loglet did not continue at L + 1"
    );
    let read: Vec<(u64, Vec<u8>)> = chain
        .read_durable(LogPos(0))
        .unwrap()
        .into_iter()
        .map(|r| (r.pos.0, r.payload))
        .collect();
    assert_eq!(
        read, acked,
        "the chain read back differs from what was acknowledged"
    );
    assert_eq!(chain.durable_pos(), LogPos(240));
    assert!(matches!(
        first.append(b"late", u64::MAX),
        Err(LimboError::ReadOnly)
    ));
    let third = Loglet::open(&disk, 1, STAGING).unwrap();
    assert!(matches!(
        chain.reconfigure(&third),
        Err(LimboError::InvalidArgument(_)) | Err(LimboError::TooBig)
    ));

    drop(chain);
    drop(third);
    drop(second);
    drop(first);
    disk.power_cut().unwrap();
    let first = Loglet::open(&disk, 0, STAGING).unwrap();
    assert!(
        matches!(first.append(b"late", u64::MAX), Err(LimboError::ReadOnly)),
        "the seal did not survive"
    );
    assert_eq!(first.durable_pos().0, l);
    let second = Loglet::open(&disk, 1, STAGING).unwrap();
    assert_eq!(second.durable_pos().0, 240 - l);
}

/// S3.4.2: do materialize while half the appends are not durable yet, then with an apply that
/// fails at one commit; expect sinks handed only durable commits, in order, and the materialized
/// position stopping just before the failed commit so the log keeps it.
#[test]
fn s3_4_2_c_fan_out_is_durable_ordered_and_stops_at_the_first_unapplied_commit() {
    let disk = Simulated::new(44, 1).unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    let overlay = LogTailOverlay::new(1 << 20);
    for ts in 1..=10u64 {
        commit(
            &log,
            &overlay,
            &[EnvelopeOp::Put {
                tree: 3,
                key: &key(ts),
                value: b"x",
            }],
            ts,
        );
    }
    let mut staged = Vec::new();
    for ts in 11..=20u64 {
        let env = ace1(&[EnvelopeOp::Put {
            tree: 3,
            key: &key(ts),
            value: b"y",
        }]);
        staged.push(log.append(&env, ts).unwrap());
    }
    let feed = Feed::default();
    let audit = Feed::default();
    let trees = Trees::default();
    let mut materializer = KeyPartitionedMaterializer::new(3, LogPos(0)).unwrap();
    let records = log.read_durable(LogPos(0)).unwrap();
    assert_eq!(records.len(), 10, "a non-durable append was readable");
    assert!(
        matches!(
            materializer.materialize(&records[1..], &trees, &[&feed], &overlay, &log),
            Err(LimboError::InvalidArgument(_))
        ),
        "a batch skipping position 1 was applied"
    );
    assert!(feed.0.lock().unwrap().is_empty() && trees.rows.lock().unwrap().is_empty());
    materializer
        .materialize(&records, &trees, &[&feed, &audit], &overlay, &log)
        .unwrap();
    log.await_durable(*staged.last().unwrap(), hang_guard())
        .unwrap();

    let failing = Trees {
        fail_at: Some(17),
        ..Trees::default()
    };
    let records = log.read_durable(LogPos(10)).unwrap();
    let err = materializer.materialize(&records, &failing, &[&feed, &audit], &overlay, &log);
    assert!(matches!(err, Err(LimboError::InternalError(_))));
    let fed: Vec<u64> = feed.0.lock().unwrap().iter().map(|(p, _)| *p).collect();
    assert_eq!(fed, (1..=16).collect::<Vec<_>>());
    assert_eq!(*audit.0.lock().unwrap(), *feed.0.lock().unwrap());
    assert_eq!(
        overlay.materialized_ts(),
        16,
        "materialized moved past an unapplied commit"
    );
    assert!(matches!(
        log.compact_through(LogPos(17)),
        Err(LimboError::InvalidArgument(_))
    ));
    log.compact_through(LogPos(16)).unwrap();
    // Every key routes to one worker, the same each time, whatever the op on it.
    for n in 0..100 {
        let k = key(n);
        let put = EnvelopeOp::Put {
            tree: 3,
            key: &k,
            value: b"x",
        };
        let remove = EnvelopeOp::Remove { tree: 3, key: &k };
        let escrow = EnvelopeOp::EscrowAdd {
            tree: 3,
            key: &k,
            column: 0,
            delta: 1,
            min_bound: 0,
        };
        assert_eq!(
            materializer.partition_of(&put),
            materializer.partition_of(&remove)
        );
        assert_eq!(
            materializer.partition_of(&put),
            materializer.partition_of(&escrow)
        );
        assert!(materializer.partition_of(&put) < 3);
    }
}

/// A target that refuses one operation once, the one on `key` at `commit_ts`, then applies every
/// operation as `trees` does.
struct FailsOnce<'t> {
    trees: &'t Trees,
    at: Mutex<Option<(Vec<u8>, u64)>>,
}

impl MaterializeTarget for FailsOnce<'_> {
    fn apply(&self, op: EnvelopeOp<'_>, ts: u64) -> amphora_engine::Result<()> {
        let key = match op {
            EnvelopeOp::Put { key, .. }
            | EnvelopeOp::Remove { key, .. }
            | EnvelopeOp::EscrowAdd { key, .. } => key,
            EnvelopeOp::Header { .. } => &[][..],
        };
        {
            let mut at = self.at.lock().unwrap();
            if at.as_ref().is_some_and(|(k, t)| k == key && *t == ts) {
                *at = None;
                return Err(LimboError::InternalError(
                    "injected transient failure".into(),
                ));
            }
        }
        self.trees.apply(op, ts)
    }
}

/// A feed that refuses the record at `at` once, then takes every record as [`Feed`] does.
#[derive(Default)]
struct FeedFailsOnce {
    feed: Feed,
    at: Mutex<Option<u64>>,
}

impl DownstreamSink for FeedFailsOnce {
    fn deliver(&self, record: &LogRecord) -> amphora_engine::Result<()> {
        {
            let mut at = self.at.lock().unwrap();
            if *at == Some(record.pos.0) {
                *at = None;
                return Err(LimboError::InternalError(
                    "injected transient failure".into(),
                ));
            }
        }
        self.feed.deliver(record)
    }
}

/// Two keys of tree 3 that `m` gives to different workers.
fn keys_on_two_workers(m: &KeyPartitionedMaterializer) -> (Vec<u8>, Vec<u8>) {
    let a = key(0);
    let worker = |k: &[u8]| m.partition_of(&EnvelopeOp::Remove { tree: 3, key: k });
    let b = (1..1000)
        .map(key)
        .find(|k| worker(k) != worker(&a))
        .unwrap();
    (a, b)
}

/// Durable records `1..=n` holding `envelopes`, each stamped with its position.
fn records_of(envelopes: &[Vec<u8>]) -> Vec<LogRecord> {
    envelopes
        .iter()
        .zip(1u64..)
        .map(|(payload, n)| LogRecord {
            pos: LogPos(n),
            hlc_ts: n,
            payload: payload.clone(),
        })
        .collect()
}

/// A tree-3 row's `i64` value.
fn value(trees: &Trees, k: &[u8]) -> Option<i64> {
    trees
        .get(3, k)
        .map(|v| i64::from_le_bytes(v.try_into().unwrap()))
}

/// S3.4.2 (review v3 P2 #1): do fail one worker's escrow add of a commit once, after another
/// worker applied its own add of that commit, then retry with every record after `applied`;
/// expect each add applied once: A and B both `0 + 1`, as a run with no failure leaves them.
#[test]
fn s3_4_2_e_a_retry_after_one_worker_fails_applies_no_escrow_add_twice() {
    let mut m = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let (a, b) = keys_on_two_workers(&m);
    let zero = 0i64.to_le_bytes();
    let add = |key| EnvelopeOp::EscrowAdd {
        tree: 3,
        key,
        column: 0,
        delta: 1,
        min_bound: i64::MIN,
    };
    let records = records_of(&[
        ace1(&[
            EnvelopeOp::Put {
                tree: 3,
                key: &a,
                value: &zero,
            },
            EnvelopeOp::Put {
                tree: 3,
                key: &b,
                value: &zero,
            },
        ]),
        ace1(&[add(&a), add(&b)]),
    ]);
    let trees = Trees::default();
    let target = FailsOnce {
        trees: &trees,
        at: Mutex::new(Some((a.clone(), 2))),
    };
    let overlay = LogTailOverlay::new(1 << 20);
    let log = QuorumMock::default();
    assert!(matches!(
        m.materialize(&records, &target, &[], &overlay, &log),
        Err(LimboError::InternalError(_))
    ));
    assert_eq!(m.applied(), LogPos(1), "applied passed the failed commit");
    assert_eq!(overlay.materialized_ts(), 1);
    let done = m
        .materialize(&records[1..], &target, &[], &overlay, &log)
        .unwrap();
    assert_eq!((done.pos, done.commit_ts), (LogPos(2), 2));
    assert_eq!(
        (value(&trees, &a), value(&trees, &b)),
        (Some(1), Some(1)),
        "an escrow add was applied twice or not at all"
    );
}

/// S3.4.2 (review v3 P2 #1): do fail one worker at commit 2 once while another worker applies
/// its puts of commits 2 and 3, then retry; expect the retry to finish through 3 with B at its
/// newest put, never re-applying the older put under the newer one.
#[test]
fn s3_4_2_f_a_retry_resumes_each_worker_past_what_it_applied() {
    let mut m = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let (a, b) = keys_on_two_workers(&m);
    let (zero, five, seven) = (0i64.to_le_bytes(), 5i64.to_le_bytes(), 7i64.to_le_bytes());
    let put = |key, value| EnvelopeOp::Put {
        tree: 3,
        key,
        value,
    };
    let records = records_of(&[
        ace1(&[put(&a, &zero), put(&b, &zero)]),
        ace1(&[
            EnvelopeOp::EscrowAdd {
                tree: 3,
                key: &a,
                column: 0,
                delta: 1,
                min_bound: i64::MIN,
            },
            put(&b, &five),
        ]),
        ace1(&[put(&b, &seven)]),
    ]);
    let trees = Trees::default();
    let target = FailsOnce {
        trees: &trees,
        at: Mutex::new(Some((a.clone(), 2))),
    };
    let overlay = LogTailOverlay::new(1 << 20);
    let log = QuorumMock::default();
    assert!(m
        .materialize(&records, &target, &[], &overlay, &log)
        .is_err());
    assert_eq!(m.applied(), LogPos(1));
    let done = m
        .materialize(&records[1..], &target, &[], &overlay, &log)
        .unwrap();
    assert_eq!(
        done.pos,
        LogPos(3),
        "the retry did not get past the failure"
    );
    assert_eq!((value(&trees, &a), value(&trees, &b)), (Some(1), Some(7)));
    assert_eq!(overlay.materialized_ts(), 3);
}

/// Six keys over seven commits: puts of 0, then escrow adds and puts on most keys in each.
fn mixed_workload() -> Vec<Vec<u8>> {
    let keys: Vec<Vec<u8>> = (0..6).map(key).collect();
    let values: Vec<[u8; 8]> = (0..8i64).map(|v| (v * 100).to_le_bytes()).collect();
    let mut out = vec![ace1(
        &keys
            .iter()
            .map(|k| EnvelopeOp::Put {
                tree: 3,
                key: k,
                value: &values[0],
            })
            .collect::<Vec<_>>(),
    )];
    for ts in 2..=7u64 {
        let ops: Vec<EnvelopeOp<'_>> = keys
            .iter()
            .zip(0u64..)
            .filter(|(_, i)| (i + ts) % 3 != 0)
            .map(|(k, i)| {
                if (i + ts) % 4 == 0 {
                    EnvelopeOp::Put {
                        tree: 3,
                        key: k,
                        value: &values[ts as usize],
                    }
                } else {
                    EnvelopeOp::EscrowAdd {
                        tree: 3,
                        key: k,
                        column: 0,
                        delta: ts as i64,
                        min_bound: i64::MIN,
                    }
                }
            })
            .collect();
        out.push(ace1(&ops));
    }
    out
}

/// What a materializer left: the trees' rows and each sink's stream.
type Outcome = (
    BTreeMap<TreeKey, (u64, Vec<u8>)>,
    Vec<(u64, u64)>,
    Vec<(u64, u64)>,
);

/// Materializes `records` on 3 workers into fresh trees and two sinks, failing the operation on
/// `op` once and sink `sink`'s record once, retrying every failed call with the records after
/// `applied` as the materializer's owner does.
fn materialize_with_one_failure(
    records: &[LogRecord],
    op: Option<(Vec<u8>, u64)>,
    sink: Option<(usize, u64)>,
) -> Outcome {
    let mut m = KeyPartitionedMaterializer::new(3, LogPos(0)).unwrap();
    let trees = Trees::default();
    let injected_op = op.is_some();
    let target = FailsOnce {
        trees: &trees,
        at: Mutex::new(op),
    };
    let feeds = [FeedFailsOnce::default(), FeedFailsOnce::default()];
    if let Some((s, pos)) = sink {
        *feeds[s].at.lock().unwrap() = Some(pos);
    }
    let overlay = LogTailOverlay::new(1 << 20);
    let log = QuorumMock::default();
    let mut failed = 0;
    loop {
        let from = m.applied().0 as usize;
        match m.materialize(
            &records[from..],
            &target,
            &[&feeds[0], &feeds[1]],
            &overlay,
            &log,
        ) {
            Ok(done) => {
                assert_eq!(done.pos, records.last().unwrap().pos);
                break;
            }
            Err(LimboError::InternalError(_)) => failed += 1,
            Err(e) => panic!("{e:?}"),
        }
        assert!(failed <= 2, "a transient failure kept failing");
    }
    let op_fired = injected_op && target.at.lock().unwrap().is_none();
    assert_eq!(
        failed,
        usize::from(op_fired) + usize::from(sink.is_some()),
        "each injected failure fails exactly one call"
    );
    assert_eq!(overlay.materialized_ts(), records.last().unwrap().hlc_ts);
    let rows = trees.rows.lock().unwrap().clone();
    let [a, b] = feeds.map(|f| f.feed.0.into_inner().unwrap());
    (rows, a, b)
}

/// S3.4.2 (review v3 P2 #1): do fail, once each, every operation of a seven-commit workload on
/// three workers and every record each of two sinks receives, retrying with the records after
/// `applied`; expect the trees, escrow sums included, and both sinks' streams to equal a run
/// with no failure: no operation applied twice and no record delivered twice.
#[test]
fn s3_4_2_g_retries_after_any_worker_or_sink_failure_end_as_a_run_with_none() {
    let records = records_of(&mixed_workload());
    let clean = materialize_with_one_failure(&records, None, None);
    let every: Vec<(u64, u64)> = records.iter().map(|r| (r.pos.0, r.hlc_ts)).collect();
    assert_eq!((&clean.1, &clean.2), (&every, &every));
    // By hand: key 0 is put to 0 at 1, gets +2 at 2, is put to 400 at 4, then gets +5 and +7.
    assert_eq!(value_of(&clean.0, &key(0)), Some(412));
    let mut cases = 0;
    for ts in 1..=7u64 {
        for k in (0..6).map(key) {
            let got = materialize_with_one_failure(&records, Some((k.clone(), ts)), None);
            assert_eq!(got, clean, "a failure on {k:?} at {ts} changed the outcome");
            cases += 1;
        }
        for s in 0..2 {
            let got = materialize_with_one_failure(&records, None, Some((s, ts)));
            assert_eq!(got, clean, "sink {s} failing at {ts} changed the outcome");
            cases += 1;
        }
    }
    assert_eq!(cases, 7 * 8);
}

fn value_of(rows: &BTreeMap<TreeKey, (u64, Vec<u8>)>, k: &[u8]) -> Option<i64> {
    rows.get(&(3, k.to_vec()))
        .map(|(_, v)| i64::from_le_bytes(v.clone().try_into().unwrap()))
}

/// S3.4.2 (review v3 P2 #1): do fail one of two sinks once at commit 4; expect the trees and the
/// overlay to hold every commit at once, `applied` to stop at 3 so the log keeps 4 on for that
/// sink, and the retry to hand it 4 to 7 once each while the other sink receives nothing again.
#[test]
fn s3_4_2_h_a_sink_that_fails_once_receives_each_record_once_after_the_retry() {
    let records = records_of(&mixed_workload());
    let mut m = KeyPartitionedMaterializer::new(3, LogPos(0)).unwrap();
    let trees = Trees::default();
    let (flaky, steady) = (FeedFailsOnce::default(), Feed::default());
    *flaky.at.lock().unwrap() = Some(4);
    let overlay = LogTailOverlay::new(1 << 20);
    let log = QuorumMock::default();
    assert!(matches!(
        m.materialize(&records, &trees, &[&flaky, &steady], &overlay, &log),
        Err(LimboError::InternalError(_))
    ));
    assert_eq!(m.applied(), LogPos(3));
    assert_eq!(overlay.materialized_ts(), 7, "the trees hold every commit");
    let applied_rows = trees.rows.lock().unwrap().clone();
    let positions = |f: &Feed| {
        f.0.lock()
            .unwrap()
            .iter()
            .map(|(p, _)| *p)
            .collect::<Vec<_>>()
    };
    assert_eq!(positions(&flaky.feed), vec![1, 2, 3]);
    assert_eq!(positions(&steady), (1..=7).collect::<Vec<_>>());
    assert!(
        matches!(
            m.materialize(&records[3..], &trees, &[&flaky], &overlay, &log),
            Err(LimboError::InvalidArgument(_))
        ),
        "a retry handing other sinks than the failed call was taken"
    );
    let done = m
        .materialize(&records[3..], &trees, &[&flaky, &steady], &overlay, &log)
        .unwrap();
    assert_eq!(done.pos, LogPos(7));
    assert_eq!(positions(&flaky.feed), (1..=7).collect::<Vec<_>>());
    assert_eq!(positions(&steady), (1..=7).collect::<Vec<_>>());
    assert_eq!(
        *trees.rows.lock().unwrap(),
        applied_rows,
        "the retry applied an operation again"
    );
}

/// A replicated loglet's stand-in behind the same seam: an entry is durable once appended.
#[derive(Default)]
struct QuorumMock {
    entries: Mutex<Vec<(u64, Vec<u8>)>>,
    sealed: Mutex<bool>,
}

impl VirtualLog for QuorumMock {
    fn append(&self, payload: &[u8], hlc_ts: u64) -> amphora_engine::Result<LogTicket> {
        if *self.sealed.lock().unwrap() {
            return Err(LimboError::ReadOnly);
        }
        let mut entries = self.entries.lock().unwrap();
        entries.push((hlc_ts, payload.to_vec()));
        Ok(LogTicket::new(LogPos(entries.len() as u64)))
    }
    fn await_durable(&self, ticket: LogTicket, _: Instant) -> amphora_engine::Result<LogPos> {
        Ok(ticket.pos())
    }
    fn compact_through(&self, _: LogPos) -> amphora_engine::Result<()> {
        Ok(())
    }
    fn durable_pos(&self) -> LogPos {
        LogPos(self.entries.lock().unwrap().len() as u64)
    }
    fn seal_for_reconfig(&self) -> amphora_engine::Result<LogPos> {
        *self.sealed.lock().unwrap() = true;
        Ok(self.durable_pos())
    }
    fn note_materialized(&self, _: LogPos) {}
    fn last_hlc(&self) -> amphora_engine::Result<u64> {
        Ok(self.entries.lock().unwrap().last().map_or(0, |(h, _)| *h))
    }
    fn read_durable(&self, after: LogPos) -> amphora_engine::Result<Vec<LogRecord>> {
        Ok(self
            .entries
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, (hlc, p))| LogRecord {
                pos: LogPos(i as u64 + 1),
                hlc_ts: *hlc,
                payload: p.clone(),
            })
            .filter(|r| r.pos > after)
            .collect())
    }
}

/// S3.4.2: do move a chain from a local loglet to a replicated one through the same seam;
/// expect the local loglet sealed at `L`, the replicated one holding `L + 1` on, and the chain
/// reading back every entry once, in order.
#[test]
fn s3_4_2_d_a_replicated_loglet_takes_over_through_the_same_seam() {
    let disk = Simulated::new(46, 1).unwrap();
    let local = Loglet::open(&disk, 0, STAGING).unwrap();
    let quorum = QuorumMock::default();
    let chain = VirtualLogChain::new(&local, 2).unwrap();
    for ts in 1..=5u64 {
        let t = chain.append(&payload(46, ts), ts).unwrap();
        assert_eq!(chain.await_durable(t, hang_guard()).unwrap(), LogPos(ts));
    }
    assert_eq!(chain.reconfigure(&quorum).unwrap(), LogPos(5));
    for ts in 6..=10u64 {
        let t = chain.append(&payload(46, ts), ts).unwrap();
        assert_eq!(chain.await_durable(t, hang_guard()).unwrap(), LogPos(ts));
    }
    assert_eq!(
        quorum.durable_pos(),
        LogPos(5),
        "the replicated loglet did not take L + 1 on"
    );
    let read = chain.read_durable(LogPos(3)).unwrap();
    assert_eq!(
        read.iter().map(|r| r.pos.0).collect::<Vec<_>>(),
        (4..=10).collect::<Vec<_>>()
    );
    assert!(read.iter().all(|r| r.payload == payload(46, r.pos.0)));
}

/// Hostile envelopes are refused at the boundary as `Corrupt`, never read past their end: every
/// truncation, a trailing byte, any flipped payload or header byte; the overlay refuses one
/// without indexing it or keeping its room.
#[test]
fn hostile_envelopes_are_refused_as_corrupt() {
    let env = ace1(&[
        EnvelopeOp::Put {
            tree: 1,
            key: b"key",
            value: b"value",
        },
        EnvelopeOp::Header { field: 1, value: 2 },
        EnvelopeOp::EscrowAdd {
            tree: 1,
            key: b"key",
            column: 0,
            delta: -1,
            min_bound: 0,
        },
    ]);
    assert_eq!(EnvelopeSlice::decode(&env).unwrap().ops().count(), 3);
    for cut in 0..env.len() {
        assert!(
            matches!(
                EnvelopeSlice::decode(&env[..cut]),
                Err(LimboError::Corrupt(_))
            ),
            "cut at {cut}"
        );
    }
    let mut trailing = env.clone();
    trailing.push(0);
    assert!(matches!(
        EnvelopeSlice::decode(&trailing),
        Err(LimboError::Corrupt(_))
    ));
    for at in 0..env.len() {
        let mut flipped = env.clone();
        flipped[at] ^= 0x5a;
        assert!(
            matches!(EnvelopeSlice::decode(&flipped), Err(LimboError::Corrupt(_))),
            "byte {at} flipped"
        );
        assert!(matches!(
            LogTailOverlay::charge_for(&flipped),
            Err(LimboError::Corrupt(_))
        ));
    }
    let disk = Simulated::new(45, 1).unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    let overlay = LogTailOverlay::new(1 << 20);
    let mut corrupt = env;
    *corrupt.last_mut().unwrap() ^= 1;
    let room = overlay.reserve(64).unwrap();
    assert!(matches!(
        overlay.index_durable(room, 1, corrupt.clone().into_boxed_slice()),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        overlay.index_durable_waiting(1, corrupt.into_boxed_slice(), hang_guard()),
        Err(LimboError::Corrupt(_))
    ));
    assert_eq!(
        overlay.held_bytes().unwrap(),
        0,
        "a refused index kept its room"
    );
    assert_eq!(
        overlay.entries().unwrap(),
        0,
        "a refused envelope was indexed"
    );
    assert!(matches!(
        log.append(b"x", 0),
        Err(LimboError::InvalidArgument(_))
    ));
}

/// CC-3.1, CC-3.3, CC-3.4: do append ACE1 envelopes holding every op kind (a put on a tree id
/// past `u32::MAX`, a header op, two escrow adds on the put's row) to a local loglet, cut the
/// power, reopen it, index what it replays and materialize it; expect the log to replay the
/// writer's bytes unchanged, the overlay to answer the row with its escrow deltas over the put
/// and the header's value before the trees hold them, never at the tree id narrowed to 32 bits,
/// then the trees to hold the folded row and the header op, and the sink the writer's bytes.
#[test]
fn ace1_every_op_kind_and_a_u64_tree_pass_a_local_loglet_overlay_and_materializer_intact() {
    const WIDE: u64 = 1 << 40;
    let disk = Simulated::new(47, 1).unwrap();
    let first = ace1(&[
        EnvelopeOp::Put {
            tree: WIDE,
            key: b"acct",
            value: &100i64.to_le_bytes(),
        },
        EnvelopeOp::Header {
            field: 3,
            value: 16_385,
        },
    ]);
    let second = ace1(&[
        EnvelopeOp::EscrowAdd {
            tree: WIDE,
            key: b"acct",
            column: 0,
            delta: -30,
            min_bound: 0,
        },
        EnvelopeOp::EscrowAdd {
            tree: WIDE,
            key: b"acct",
            column: 0,
            delta: 5,
            min_bound: 0,
        },
    ]);
    {
        let log = Loglet::open(&disk, 0, STAGING).unwrap();
        for (ts, env) in [(1u64, &first), (2, &second)] {
            let ticket = log.append(env, ts).unwrap();
            log.await_durable(ticket, hang_guard()).unwrap();
        }
    }
    disk.power_cut().unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    let records = log.read_durable(LogPos(0)).unwrap();
    let replayed: Vec<(u64, u64, Vec<u8>)> = records
        .iter()
        .map(|r| (r.pos.0, r.hlc_ts, r.payload.clone()))
        .collect();
    assert_eq!(
        replayed,
        vec![(1, 1, first.clone()), (2, 2, second.clone())],
        "the log replays the writer's bytes"
    );

    let overlay = LogTailOverlay::new(1 << 20);
    for r in &records {
        let room = overlay
            .reserve(LogTailOverlay::charge_for(&r.payload).unwrap())
            .unwrap();
        overlay
            .index_durable(room, r.hlc_ts, r.payload.clone().into_boxed_slice())
            .unwrap();
    }
    let hundred = 100i64.to_le_bytes().to_vec();
    assert_eq!(
        overlay.get_as_of(WIDE, b"acct", 1).unwrap(),
        OverlayHit::Put(hundred.clone())
    );
    assert_eq!(
        overlay.get_as_of(WIDE, b"acct", 2).unwrap(),
        OverlayHit::Escrowed {
            base: EscrowBase::Put(hundred),
            deltas: vec![
                EscrowDelta {
                    column: 0,
                    delta: -30,
                    min_bound: 0,
                },
                EscrowDelta {
                    column: 0,
                    delta: 5,
                    min_bound: 0,
                },
            ],
        }
    );
    assert_eq!(
        overlay.get_as_of(WIDE % (1 << 32), b"acct", 2).unwrap(),
        OverlayHit::Absent,
        "the tree id was narrowed"
    );
    assert_eq!(overlay.header_as_of(3, 1).unwrap(), Some(16_385));
    assert_eq!(overlay.header_as_of(4, 2).unwrap(), None);
    assert_eq!(overlay.entries().unwrap(), 4);
    let trees = Trees::default();
    assert_eq!(
        read(&overlay, &trees, WIDE, b"acct", 2),
        Some(75i64.to_le_bytes().to_vec())
    );
    assert_eq!(
        scan(&overlay, &trees, WIDE, b"a", b"b", 2),
        vec![(b"acct".to_vec(), 75i64.to_le_bytes().to_vec())]
    );

    let sink = Payloads::default();
    let mut materializer = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let done = materializer
        .materialize(&records, &trees, &[&sink], &overlay, &log)
        .unwrap();
    assert_eq!(done.pos, LogPos(2));
    assert_eq!(trees.get(WIDE, b"acct"), Some(75i64.to_le_bytes().to_vec()));
    assert_eq!(*trees.headers.lock().unwrap(), vec![(1, 3, 16_385)]);
    assert_eq!(*sink.0.lock().unwrap(), vec![first, second]);
    assert_eq!(overlay.entries().unwrap(), 0);
    assert_eq!(overlay.header_as_of(3, 2).unwrap(), None);
    assert_eq!(overlay.held_bytes().unwrap(), 0);
}

/// CC-3.2, CC-3.3: do append at timestamps 5 and 9 to a local loglet, cut the power, reopen it,
/// stamp with a fresh clock whose wall clock reads 0 after observing the log's floor, then move
/// a chain on to an empty loglet; expect the reopened log's floor to be 9, the stamp past it
/// accepted where a wall-clock stamp is refused, and the chain's floor to stay at the sealed
/// loglet's newest stamp.
#[test]
fn last_hlc_survives_a_power_cut_and_a_reconfiguration() {
    let disk = Simulated::new(48, 2).unwrap();
    {
        let log = Loglet::open(&disk, 0, STAGING).unwrap();
        assert_eq!(log.last_hlc().unwrap(), 0);
        for ts in [5u64, 9] {
            let ticket = log.append(&payload(48, ts), ts).unwrap();
            log.await_durable(ticket, hang_guard()).unwrap();
        }
        assert_eq!(log.last_hlc().unwrap(), 9);
    }
    disk.power_cut().unwrap();
    let log = Loglet::open(&disk, 0, STAGING).unwrap();
    assert_eq!(log.last_hlc().unwrap(), 9, "recovery lost the floor");
    let clock = HlcClock::new();
    assert!(matches!(
        log.append(b"wall clock", clock.tick(0).unwrap().as_u64()),
        Err(LimboError::InvalidArgument(_))
    ));
    let floor = HlcTimestamp::from_raw(log.last_hlc().unwrap()).unwrap();
    let stamp = clock.observe(0, floor).unwrap().as_u64();
    assert!(stamp > 9);
    let ticket = log.append(&payload(48, stamp), stamp).unwrap();
    log.await_durable(ticket, hang_guard()).unwrap();
    assert_eq!(log.last_hlc().unwrap(), stamp);

    let next = Loglet::open(&disk, 1, STAGING).unwrap();
    let chain = VirtualLogChain::new(&log, 2).unwrap();
    chain.reconfigure(&next).unwrap();
    assert_eq!(next.last_hlc().unwrap(), 0);
    assert_eq!(
        chain.last_hlc().unwrap(),
        stamp,
        "the chain's floor fell back to its empty next loglet's"
    );
}

/// S3.4.2 (w2-seams-gemini #4): do call `KeyPartitionedMaterializer::materialize` with an empty
/// `records` slice after advancing `applied` past `LogPos(0)` (and on a materializer constructed
/// at a non-zero `applied`); expect the returned `Materialized::pos` to stay at `self.applied`,
/// never regressing to `LogPos(0)`.
#[test]
fn s3_4_2_i_materialize_with_empty_records_preserves_applied_position() {
    let records = records_of(&[
        ace1(&[EnvelopeOp::Put {
            tree: 3,
            key: &key(1),
            value: b"v1",
        }]),
        ace1(&[EnvelopeOp::Put {
            tree: 3,
            key: &key(2),
            value: b"v2",
        }]),
        ace1(&[EnvelopeOp::Put {
            tree: 3,
            key: &key(3),
            value: b"v3",
        }]),
    ]);
    let trees = Trees::default();
    let overlay = LogTailOverlay::new(1 << 20);
    let log = QuorumMock::default();
    let mut m = KeyPartitionedMaterializer::new(2, LogPos(0)).unwrap();
    let advanced = m
        .materialize(&records, &trees, &[], &overlay, &log)
        .unwrap();
    assert_eq!((advanced.pos, advanced.commit_ts), (LogPos(3), 3));

    let empty = m.materialize(&[], &trees, &[], &overlay, &log).unwrap();
    assert_eq!(empty.pos, LogPos(3));
    assert_eq!(empty.commit_ts, 3);

    let mut resumed = KeyPartitionedMaterializer::new(2, LogPos(5)).unwrap();
    let empty_resumed = resumed
        .materialize(&[], &trees, &[], &overlay, &log)
        .unwrap();
    assert_eq!(empty_resumed.pos, LogPos(5));
    assert_eq!(empty_resumed.commit_ts, 3);
}
