//! Item 0.3's behavioral oracle run against the live engine and against weakened controls
//! (docs/CONCURRENCY_DESIGN.md, Phase 0: S0.3.1, S0.3.2; the claim of `T-G8.1.1`, `AC-T1.3.6`,
//! that the versioned storage's histories show no anomaly).
//!
//! `AMPHORA_ORACLE_SEEDS` (200 unless set) chooses how many seeded histories each run takes, so the
//! 10,000-seed soak is the same tests.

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

#[path = "common/cc_oracle.rs"]
mod cc_oracle;

use amphora_engine::{IO, LimboError, MemoryIO, PlatformIO};
use cc_oracle::{
    Anomalies, Anomaly, BehavioralTarget, CutAt, DialectKind, EngineTarget, Finish, HistoryOp,
    HistoryTranscript, InvariantViolation, Outcome, PowerCutPoint, Reference, Refusal, Rng, Seen,
    Shape, Step, TxnRecord, Weakness, check, plan,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The workload: Elle's `wr-txns` key count (10) and transaction lengths (1 to 4), 32 transactions
/// a history, one in four planned to roll back so histories hold aborted writes.
const SHAPE: Shape = Shape {
    txns: 32,
    keys: 10,
    min_len: 1,
    max_len: 4,
    rollback_one_in: 4,
};
/// Clients at once against the engine, and transactions the reference store holds open at once.
const CLIENTS: usize = 4;

fn seeds() -> u64 {
    std::env::var("AMPHORA_ORACLE_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

/// Runs `f` on every seed, the seeds spread over the machine's cores, each core keeping what it
/// ran, and hands back what each returned, by seed.
fn each_seed<T: Send>(f: impl Fn(u64) -> T + Sync) -> Vec<(u64, T)> {
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get());
    let next = AtomicU64::new(1);
    let mut done: Vec<(u64, T)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut mine = Vec::new();
                    loop {
                        let seed = next.fetch_add(1, Ordering::SeqCst);
                        if seed > seeds() {
                            return mine;
                        }
                        mine.push((seed, f(seed)));
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    done.sort_unstable_by_key(|(seed, _)| *seed);
    done
}

fn add(total: &mut Anomalies, found: &Anomalies) {
    for (a, n) in found {
        *total.entry(*a).or_insert(0) += n;
    }
}

/// Every seed's history on a reference store weakened by `weakness`, its anomalies summed, and how
/// many transactions committed across them.
fn reference_run(weakness: Weakness, open: usize) -> (Anomalies, usize) {
    let mut total = Anomalies::new();
    let mut committed = 0;
    for seed in 1..=seeds() {
        let mut target = Reference::new(weakness, open);
        let t = target.run_history(seed, &plan(seed, SHAPE)).unwrap();
        committed += t.committed();
        add(&mut total, &check(&t));
    }
    (total, committed)
}

fn txn(seen: &[Seen], start: u64, outcome: Outcome) -> TxnRecord {
    TxnRecord {
        seen: seen.to_vec(),
        start,
        outcome,
    }
}

fn committed(version: u64, acked: u64) -> Outcome {
    Outcome::Committed { version, acked }
}

fn read(key: u64, value: Option<u64>) -> Seen {
    Seen::Read { key, value }
}

fn wrote(key: u64, value: u64) -> Seen {
    Seen::Wrote { key, value }
}

fn only(a: Anomaly, n: usize) -> Anomalies {
    BTreeMap::from([(a, n)])
}

/// S0.3.1: T1 and T2 overlap; each reads what the other then writes (`wr` both ways). Expect G1c,
/// closed by both `wr` edges, and nothing else.
#[test]
fn s0_3_1_the_checker_names_circular_information_flow_g1c() {
    let t = HistoryTranscript {
        txns: vec![
            txn(&[wrote(1, 1), read(2, Some(2))], 0, committed(2, 4)),
            txn(&[read(1, Some(1)), wrote(2, 2)], 1, committed(3, 5)),
        ],
        finals: BTreeMap::from([(1, Some(1)), (2, Some(2))]),
    };
    assert_eq!(check(&t), only(Anomaly::G1c, 2));
}

/// S0.3.1: T1 reads x absent and z as T2 wrote it, while T2 writes x: one anti-dependency closed
/// by a `wr` edge. Expect G-single, and nothing else.
#[test]
fn s0_3_1_the_checker_names_read_skew_g_single() {
    let t = HistoryTranscript {
        txns: vec![
            txn(&[read(1, None), read(3, Some(5))], 0, committed(3, 5)),
            txn(&[wrote(1, 1), wrote(3, 5)], 1, committed(2, 4)),
        ],
        finals: BTreeMap::from([(1, Some(1)), (3, Some(5))]),
    };
    assert_eq!(check(&t), only(Anomaly::GSingle, 1));
}

/// S0.3.1: a register read that no write wrote, a read of one's own write that disagrees, and a
/// final state missing an acknowledged write. Expect Garbage, Internal and Lost, one each.
#[test]
fn s0_3_1_the_checker_names_garbage_internal_and_lost() {
    let t = HistoryTranscript {
        txns: vec![
            txn(&[read(1, Some(99))], 0, committed(1, 2)),
            txn(&[wrote(2, 7), read(2, Some(8))], 3, committed(4, 5)),
            txn(&[wrote(3, 8)], 6, committed(7, 8)),
        ],
        finals: BTreeMap::from([(2, Some(7))]),
    };
    let mut expected = only(Anomaly::Garbage, 1);
    expected.insert(Anomaly::Internal, 1);
    expected.insert(Anomaly::Lost, 1);
    assert_eq!(check(&t), expected);
}

/// S0.3.1 (overlapping blind writers): A writes 11 over ticks 0..5 and B writes 22 over 1..4,
/// each committing somewhere between its pre-`COMMIT` tick and its acknowledgement, and the final
/// read is 11: B then A is a serial order both spans allow. Expect no anomaly. With A
/// acknowledged before B's pre-`COMMIT` tick, B must have committed last, and the same final read
/// is a lost write: expect `Lost`.
#[test]
fn s0_3_1_overlapping_blind_writers_end_on_either_and_a_forced_order_still_loses() {
    let overlapping = HistoryTranscript {
        txns: vec![
            txn(&[wrote(1, 11)], 0, committed(2, 5)),
            txn(&[wrote(1, 22)], 1, committed(3, 4)),
        ],
        finals: BTreeMap::from([(1, Some(11))]),
    };
    assert_eq!(check(&overlapping), Anomalies::new());
    let ordered = HistoryTranscript {
        txns: vec![
            txn(&[wrote(1, 11)], 0, committed(1, 2)),
            txn(&[wrote(1, 22)], 3, committed(4, 5)),
        ],
        finals: BTreeMap::from([(1, Some(11))]),
    };
    assert_eq!(check(&ordered), only(Anomaly::Lost, 1));
}

/// S0.3.1 control: the reference store run strictly serially over every seed. Expect no anomaly,
/// with transactions committed and aborted (the histories are not vacuous).
#[test]
fn s0_3_1_a_serial_control_shows_no_anomaly() {
    let (anomalies, committed) = reference_run(Weakness::Serial, CLIENTS);
    assert_eq!(anomalies, Anomalies::new());
    let all = seeds() * u64::try_from(SHAPE.txns).unwrap();
    assert!(committed > 0 && u64::try_from(committed).unwrap() < all);
}

/// The engine runs' concurrency counter: the serial control's history never has a transaction
/// begin before another was acknowledged; the snapshot-isolation store's, four open at once, does.
#[test]
fn s0_3_1_the_concurrency_counter_tells_serial_from_concurrent() {
    let p = plan(1, SHAPE);
    let serial = Reference::new(Weakness::Serial, CLIENTS)
        .run_history(1, &p)
        .unwrap();
    assert_eq!(serial.overlapping(), 0);
    let concurrent = Reference::new(Weakness::SnapshotIsolation, CLIENTS)
        .run_history(1, &p)
        .unwrap();
    assert!(concurrent.overlapping() > 0);
}

/// S0.3.1 (a): two transactions take one snapshot; each reads both keys absent and writes the
/// other's (write skew). Under snapshot isolation both commit. Expect G2-item, closed by both
/// anti-dependencies; over the seeded histories, G2 cycles (some closed only by the real-time
/// order: a snapshot older than a commit acknowledged before the reader's write) and nothing
/// snapshot isolation forbids (G0, G1, G-single).
#[test]
fn s0_3_1a_snapshot_isolation_write_skew_is_caught_as_g2() {
    let skew = [
        HistoryOp {
            steps: vec![
                Step::Read(1),
                Step::Read(2),
                Step::Write { key: 1, value: 1 },
            ],
            finish: Finish::Commit,
        },
        HistoryOp {
            steps: vec![
                Step::Read(1),
                Step::Read(2),
                Step::Write { key: 2, value: 2 },
            ],
            finish: Finish::Commit,
        },
    ];
    for seed in 1..=seeds() {
        let t = Reference::new(Weakness::SnapshotIsolation, 2)
            .run_history(seed, &skew)
            .unwrap();
        assert_eq!(check(&t), only(Anomaly::G2Item, 2), "seed {seed}");
        let serial = Reference::new(Weakness::Serial, 2)
            .run_history(seed, &skew)
            .unwrap();
        assert_eq!(check(&serial), Anomalies::new(), "seed {seed}");
    }
    let (anomalies, _) = reference_run(Weakness::SnapshotIsolation, CLIENTS);
    assert!(anomalies.get(&Anomaly::G2Item).copied().unwrap_or(0) > 0);
    let allowed = [Anomaly::G2Item, Anomaly::Realtime];
    assert!(
        anomalies.keys().all(|a| allowed.contains(a)),
        "{anomalies:?}"
    );
}

/// S0.3.1 (b): reads see uncommitted writes. Expect aborted reads (G1a) and intermediate reads
/// (G1b) across the seeded histories.
#[test]
fn s0_3_1b_dirty_reads_are_caught_as_g1a_and_g1b() {
    let (anomalies, _) = reference_run(Weakness::ReadUncommitted, CLIENTS);
    assert!(
        anomalies.get(&Anomaly::G1a).copied().unwrap_or(0) > 0,
        "{anomalies:?}"
    );
    assert!(
        anomalies.get(&Anomaly::G1b).copied().unwrap_or(0) > 0,
        "{anomalies:?}"
    );
}

/// The victim of a seed's power cut: one to four writes of fresh values to drawn keys, cut in turn
/// mid-transaction (after a drawn number of its writes), after its commit, after its rollback.
fn victim(seed: u64, first_value: u64) -> PowerCutPoint {
    let mut rng = Rng::new(seed);
    let n = 1 + rng.below(SHAPE.max_len);
    let writes = (0..n)
        .map(|i| (rng.below(SHAPE.keys), first_value + i))
        .collect::<Vec<_>>();
    let at = match seed % 3 {
        0 => CutAt::MidTransaction(usize::try_from(rng.below(n)).unwrap()),
        1 => CutAt::AfterCommit,
        _ => CutAt::AfterRollback,
    };
    PowerCutPoint { writes, at }
}

/// Values the seeded plan never writes, so a victim's writes are told apart from the history's.
fn fresh() -> u64 {
    u64::try_from(SHAPE.txns).unwrap() * SHAPE.max_len + 1
}

/// S0.3.1 (c): a crash right after an acknowledged commit loses it (a dropped `fsync`). Expect the
/// verifier to name the lost commit, and the serial control to recover every acknowledged write.
#[test]
fn s0_3_1c_a_dropped_commit_is_caught_as_lost() {
    let mut lost = 0;
    for seed in 1..=seeds() {
        let cut = PowerCutPoint {
            writes: vec![(seed % SHAPE.keys, fresh())],
            at: CutAt::AfterCommit,
        };
        let mut weak = Reference::new(Weakness::DroppedCommit, 1);
        weak.run_history(seed, &plan(seed, SHAPE)).unwrap();
        weak.crash_and_recover(cut.clone()).unwrap();
        match weak.verify_invariants() {
            Err(InvariantViolation::LostCommit { .. }) => lost += 1,
            other => panic!("seed {seed}: {other:?}"),
        }
        let mut control = Reference::new(Weakness::Serial, 1);
        control.run_history(seed, &plan(seed, SHAPE)).unwrap();
        control.crash_and_recover(cut).unwrap();
        control.verify_invariants().unwrap();
    }
    assert_eq!(lost, seeds());
}

/// S0.3.1 (d): T1 writes x and is acknowledged; T2 begins after and reads x from before T1's
/// commit. Serializable (T2 then T1), not strictly. Expect `Realtime`, and none serially.
#[test]
fn s0_3_1d_a_stale_read_is_caught_by_the_real_time_order() {
    let stale = [
        HistoryOp {
            steps: vec![Step::Write { key: 1, value: 1 }],
            finish: Finish::Commit,
        },
        HistoryOp {
            steps: vec![Step::Read(1)],
            finish: Finish::Commit,
        },
    ];
    let t = Reference::new(Weakness::StaleRead, 1)
        .run_history(1, &stale)
        .unwrap();
    assert_eq!(check(&t), only(Anomaly::Realtime, 1));
    let serial = Reference::new(Weakness::Serial, 1)
        .run_history(1, &stale)
        .unwrap();
    assert_eq!(check(&serial), Anomalies::new());
    let (anomalies, _) = reference_run(Weakness::StaleRead, 1);
    assert!(
        anomalies.get(&Anomaly::Realtime).copied().unwrap_or(0) > 0,
        "{anomalies:?}"
    );
}

/// Every seed's history on the live engine under `kind`, from `CLIENTS` connections at once, each
/// seed on a database of its own in memory (isolation, not durability, is what these check).
/// Expect no anomaly in any seed, every planned transaction ended, some committed, and some
/// committed while another was still unacknowledged (the clients ran at once).
fn engine_histories_are_strictly_serializable(kind: DialectKind) {
    let (mut committed, mut overlapping, mut ran) = (0, 0, 0);
    for (seed, t) in each_seed(|seed| {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let mut target =
            EngineTarget::create(kind, io, format!("oracle-{kind:?}-{seed}.db"), CLIENTS).unwrap();
        assert_eq!(target.dialect(), kind);
        target
            .run_history(seed, &plan(seed, SHAPE))
            .unwrap_or_else(|r| panic!("{kind:?} seed {seed}: {r}"))
    }) {
        assert_eq!(check(&t), Anomalies::new(), "{kind:?} seed {seed}: {t:?}");
        committed += t.committed();
        overlapping += t.overlapping();
        ran += t.txns.len();
    }
    assert_eq!(
        u64::try_from(ran).unwrap(),
        seeds() * u64::try_from(SHAPE.txns).unwrap()
    );
    assert!(
        committed > 0 && overlapping > 0,
        "{committed} {overlapping}"
    );
}

fn platform() -> Arc<dyn IO> {
    Arc::new(PlatformIO::new().unwrap())
}

/// S0.3.2: seeded histories from four SqliteDialect connections at once on the versioned storage,
/// strict serializability's real-time edges included.
#[test]
fn s0_3_2_sqlite_dialect_histories_are_strictly_serializable() {
    engine_histories_are_strictly_serializable(DialectKind::Sqlite);
}

/// S0.3.2: the same histories from four PostgresDialect connections at once.
#[test]
fn s0_3_2_postgres_dialect_histories_are_strictly_serializable() {
    engine_histories_are_strictly_serializable(DialectKind::Postgres);
}

/// S0.3.2: a database open under SqliteDialect asked for again under PostgresDialect. The engine
/// fixes a database's dialect when it opens (`Database::check_registry_dialect`). Expect a typed
/// refusal, never a silent share, and the open database still answering.
#[test]
fn s0_3_2_a_second_dialect_on_an_open_database_is_refused() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("mixed.db").to_str().unwrap().to_owned();
    let mut sqlite =
        EngineTarget::create(DialectKind::Sqlite, platform(), path.clone(), CLIENTS).unwrap();
    match EngineTarget::open(DialectKind::Postgres, platform(), &path) {
        Err(Refusal::Engine {
            error: LimboError::InvalidArgument(_),
            ..
        }) => {}
        other => panic!("{:?}", other.map(|_| "opened")),
    }
    let t = sqlite.run_history(1, &plan(1, SHAPE)).unwrap();
    assert_eq!(check(&t), Anomalies::new());
}

/// The power-cut verifier on the live engine under `kind`: one file takes a seeded history from
/// `CLIENTS` connections at once, then each seed cuts a victim transaction mid-write, after its
/// commit or after its rollback, drops every handle on the database and reopens it. Expect, after
/// every recovery, every write acknowledged since the file was made recovered and no
/// unacknowledged one visible.
fn engine_power_cuts(kind: DialectKind) {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("cuts.db").to_str().unwrap().to_owned();
    let mut target = EngineTarget::create(kind, platform(), path, CLIENTS).unwrap();
    let t = target.run_history(0, &plan(0, SHAPE)).unwrap();
    assert!(t.committed() > 0, "{kind:?}");
    for seed in 1..=seeds() {
        target
            .crash_and_recover(victim(seed, fresh() + seed * SHAPE.max_len))
            .unwrap_or_else(|r| panic!("{kind:?} seed {seed}: {r}"));
        target
            .verify_invariants()
            .unwrap_or_else(|v| panic!("{kind:?} seed {seed}: {v}"));
    }
}

/// T-G8.1.1's durability half on SqliteDialect.
#[test]
fn s0_3_power_cuts_lose_nothing_acknowledged_on_sqlite_dialect() {
    engine_power_cuts(DialectKind::Sqlite);
}

/// T-G8.1.1's durability half on PostgresDialect.
#[test]
fn s0_3_power_cuts_lose_nothing_acknowledged_on_postgres_dialect() {
    engine_power_cuts(DialectKind::Postgres);
}
