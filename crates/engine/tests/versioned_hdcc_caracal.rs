//! Behavioral tests for Phase 4 Items 4.1 and 4.2 (`docs/CONCURRENCY_DESIGN.md`): the HDCC lane
//! classifier (`HotKeyController`), Lane A optimistic commits and Lane B Caracal waves on one
//! `Timeline`, and split-on-demand. Covers S4.1.1, S4.1.2, S4.2.1 and S4.2.2 plus routing, ring
//! and boundary edges. Costs fed to the controller come from a fake clock; no test asserts on time.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::hdcc_caracal::{
    should_promote_hot_key, HdccError, HotKeyController, HotOp, HotOutcome, LaneDecision, Timeline,
    TxShape,
};
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::{Barrier, Mutex};
use std::thread;
use std::time::Duration;

const ONE_SHOT: TxShape = TxShape::OneShotKnownKeys {
    multi_region: false,
};

/// Stops a livelocked retry loop; never reached by a passing run.
const ATTEMPT_GUARD: usize = 10_000_000;

/// Runs a scenario that waits on Lane B pieces so a lost wakeup fails instead of hanging the
/// suite; no assertion depends on this deadline.
fn guarded(scenario: impl FnOnce() + Send + 'static) {
    let (finished, outcome) = channel();
    thread::spawn(move || {
        scenario();
        finished.send(()).unwrap();
    });
    match outcome.recv_timeout(Duration::from_secs(120)) {
        Ok(()) => {}
        Err(RecvTimeoutError::Timeout) => panic!("the scenario hung past its guard"),
        Err(RecvTimeoutError::Disconnected) => panic!("the scenario panicked; see its message"),
    }
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn add(delta: i64) -> HotOp {
    HotOp {
        delta,
        min: None,
        max: None,
    }
}

/// One committed transaction as the timeline ordered it: reads it saw and writes it made.
#[derive(Debug, Clone)]
struct Record {
    commit_ts: u64,
    position: usize,
    reads: Vec<(u64, i64)>,
    writes: Vec<(u64, i64)>,
}

/// Replays `records` in `(commit_ts, position)` order from `initial`; every read must see the
/// replayed value. Returns the replayed final state.
fn replay_serially(initial: &BTreeMap<u64, i64>, records: &mut [Record]) -> BTreeMap<u64, i64> {
    records.sort_by_key(|r| (r.commit_ts, r.position));
    for pair in records.windows(2) {
        assert_ne!(
            (pair[0].commit_ts, pair[0].position),
            (pair[1].commit_ts, pair[1].position),
            "two commits share one place in the timeline"
        );
    }
    let mut state = initial.clone();
    for record in records.iter() {
        for (key, seen) in &record.reads {
            assert_eq!(
                state[key], *seen,
                "commit {record:?} read {key} = {seen}, but the serial replay holds {}",
                state[key]
            );
        }
        for (key, value) in &record.writes {
            state.insert(*key, *value);
        }
    }
    state
}

/// S4.1.1: Lane A interactive transfers and Lane B split transfers contend on the same 10 hot
/// keys; every commit replays serially in timestamp order, nothing is lost, the total holds.
#[test]
fn s4_1_1_cross_lane_transfers_on_ten_hot_keys_replay_serially_with_exact_balances() {
    guarded(|| {
        let keys: Vec<u64> = (0..10).collect();
        let initial: BTreeMap<u64, i64> = keys.iter().map(|&k| (k, 1_000)).collect();
        let rows: Vec<(u64, i64)> = initial.iter().map(|(&k, &v)| (k, v)).collect();
        let lane_a_threads = 6;
        let lane_b_threads = 6;
        let ops_per_thread = 400;
        let timeline = Timeline::new(&rows, nz(lane_a_threads + lane_b_threads)).unwrap();
        let records = Mutex::new(Vec::new());
        let (lane_a_commits, lane_b_commits, conflicts) =
            (Mutex::new(0usize), Mutex::new(0usize), Mutex::new(0usize));
        let start = Barrier::new(lane_a_threads + lane_b_threads);
        thread::scope(|scope| {
            for thread_id in 0..lane_a_threads + lane_b_threads {
                let (timeline, records, start) = (&timeline, &records, &start);
                let (lane_a_commits, lane_b_commits, conflicts) =
                    (&lane_a_commits, &lane_b_commits, &conflicts);
                scope.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(0x5411 + thread_id as u64);
                    let lane_b = thread_id >= lane_a_threads;
                    start.wait();
                    for _ in 0..ops_per_thread {
                        let from = rng.random_range(0..10u64);
                        let to = (from + rng.random_range(1..10u64)) % 10;
                        let amount = rng.random_range(1..=50i64);
                        for attempt in 0.. {
                            assert!(attempt < ATTEMPT_GUARD, "transfer never settled");
                            let settled = if lane_b {
                                lane_b_transfer(timeline, from, to, amount, records, lane_b_commits)
                            } else {
                                lane_a_transfer(timeline, from, to, amount, records, lane_a_commits)
                            };
                            if settled {
                                break;
                            }
                            *conflicts.lock().unwrap() += 1;
                        }
                    }
                });
            }
        });
        let mut records = records.into_inner().unwrap();
        assert!(*lane_a_commits.lock().unwrap() > 0, "no Lane A commit ran");
        assert!(*lane_b_commits.lock().unwrap() > 0, "no Lane B commit ran");
        let replayed = replay_serially(&initial, &mut records);
        let mut total = 0;
        for &key in &keys {
            let (value, _) = timeline.read_committed(key).unwrap();
            assert_eq!(value, replayed[&key], "key {key} lost or gained an update");
            assert!(value >= 0, "key {key} went negative: {value}");
            total += value;
        }
        assert_eq!(total, 10_000, "transfers created or destroyed money");
    });
}

/// Lane A: read both, refuse an overdraft, write both, commit. `false` on conflict.
fn lane_a_transfer(
    timeline: &Timeline,
    from: u64,
    to: u64,
    amount: i64,
    records: &Mutex<Vec<Record>>,
    commits: &Mutex<usize>,
) -> bool {
    let mut txn = timeline.begin();
    let (Ok(have), Ok(other)) = (txn.read(from), txn.read(to)) else {
        return false;
    };
    if have < amount {
        return true;
    }
    txn.write(from, have - amount).unwrap();
    txn.write(to, other + amount).unwrap();
    match txn.commit() {
        Ok(commit_ts) => {
            records.lock().unwrap().push(Record {
                commit_ts,
                position: 0,
                reads: vec![(from, have), (to, other)],
                writes: vec![(from, have - amount), (to, other + amount)],
            });
            *commits.lock().unwrap() += 1;
            true
        }
        Err(HdccError::Conflict { .. }) => false,
        Err(other) => panic!("unexpected refusal {other:?}"),
    }
}

/// Lane B split: the hot piece withdraws from `from` (bounded at 0) in its wave; the cold piece
/// deposits into `to`. `false` on conflict.
fn lane_b_transfer(
    timeline: &Timeline,
    from: u64,
    to: u64,
    amount: i64,
    records: &Mutex<Vec<Record>>,
    commits: &Mutex<usize>,
) -> bool {
    let op = HotOp {
        delta: -amount,
        min: Some(0),
        max: None,
    };
    let mut split = timeline.submit_split(from, op).unwrap();
    let Ok(other) = split.cold().read(to) else {
        split.withdraw().unwrap();
        return false;
    };
    split.cold().write(to, other + amount).unwrap();
    match split.commit().unwrap().outcome {
        HotOutcome::Applied {
            before,
            after,
            commit_ts,
            position,
        } => {
            assert_eq!(after, before - amount);
            records.lock().unwrap().push(Record {
                commit_ts,
                position,
                reads: vec![(from, before), (to, other)],
                writes: vec![(from, after), (to, other + amount)],
            });
            *commits.lock().unwrap() += 1;
            true
        }
        HotOutcome::Refused { value } => {
            assert!(
                value - amount < 0,
                "refused a withdrawal {amount} from {value}"
            );
            true
        }
        HotOutcome::Conflict { .. } => false,
        HotOutcome::Withdrawn => panic!("a voted split came back withdrawn"),
    }
}

/// S4.1.2: uniform load stays in Lane A; a 100% hot-key spike escalates the key to Caracal waves
/// where aborts stop; once the spike ends the key returns to Lane A and stays there.
#[test]
fn s4_1_2_spike_escalates_hot_key_and_cooldown_returns_it_to_lane_a() {
    guarded(|| {
        let workers = 8usize;
        let keys = 200u64;
        let hot = 7u64;
        let rows: Vec<(u64, i64)> = (0..keys).map(|k| (k, 0)).collect();
        let timeline = Timeline::new(&rows, nz(workers)).unwrap();
        let controller = HotKeyController::new(nz(256), nz(4), nz(workers)).unwrap();
        let piece_ns = 1_000u64;
        let handoff_ns = 50u64;
        let mut expected_hot = 0i64;

        for _ in 0..3 {
            for key in 0..keys {
                assert_eq!(
                    controller.route(ONE_SHOT, &[key]),
                    LaneDecision::LaneAOptimistic
                );
                let mut txn = timeline.begin();
                let value = txn.read(key).unwrap();
                txn.write(key, value + 1).unwrap();
                txn.commit().unwrap();
                controller.observe_attempt(key, 0);
            }
            expected_hot += 1;
        }
        assert!((0..keys).all(|key| !controller.is_hot(key)));

        let mut spike_aborts = Vec::new();
        let mut lane_b_rounds = 0;
        for _ in 0..20 {
            match controller.route(ONE_SHOT, &[hot]) {
                LaneDecision::LaneAOptimistic => {
                    let mut txns: Vec<_> = (0..workers).map(|_| timeline.begin()).collect();
                    for txn in &mut txns {
                        let value = txn.read(hot).unwrap();
                        txn.write(hot, value + 1).unwrap();
                    }
                    let mut aborts = 0;
                    for txn in txns {
                        match txn.commit() {
                            Ok(_) => {
                                expected_hot += 1;
                                controller.observe_attempt(hot, 0);
                            }
                            Err(HdccError::Conflict { key }) => {
                                assert_eq!(key, hot);
                                aborts += 1;
                                controller.observe_attempt(hot, piece_ns);
                            }
                            Err(other) => panic!("unexpected refusal {other:?}"),
                        }
                    }
                    spike_aborts.push(aborts);
                }
                LaneDecision::LaneBCaracal { hot_key_hash } => {
                    assert_eq!(hot_key_hash, hot);
                    lane_b_rounds += 1;
                    let tickets: Vec<_> = (0..workers)
                        .map(|_| timeline.submit(hot, add(1)).unwrap())
                        .collect();
                    for (place, ticket) in tickets.into_iter().enumerate() {
                        let batched = ticket.wait().unwrap();
                        assert!(matches!(batched.outcome, HotOutcome::Applied { .. }));
                        assert_eq!(batched.wave_len, workers);
                        expected_hot += 1;
                        controller.observe_batched(
                            hot,
                            place as u64 * piece_ns,
                            batched.wave_len,
                            workers as u64 * piece_ns,
                        );
                    }
                    spike_aborts.push(0);
                }
                other => panic!("unexpected lane {other:?}"),
            }
        }
        assert_eq!(
            spike_aborts[0],
            workers - 1,
            "the spike's first round is optimistic and loses all but one attempt"
        );
        assert!(
            spike_aborts[1..].iter().all(|&aborts| aborts == 0),
            "after escalation the spike aborted: {spike_aborts:?}"
        );
        assert_eq!(lane_b_rounds, 19, "the spike did not stay escalated");
        assert_eq!(timeline.read_committed(hot).unwrap().0, expected_hot);
        assert!((0..keys)
            .filter(|&k| k != hot)
            .all(|k| !controller.is_hot(k)));

        let mut demoted_after = None;
        for op in 0..1_000 {
            match controller.route(ONE_SHOT, &[hot]) {
                LaneDecision::LaneBCaracal { .. } => {
                    let batched = timeline.submit(hot, add(1)).unwrap().wait().unwrap();
                    assert_eq!(batched.wave_len, 1);
                    controller.observe_batched(hot, handoff_ns, 1, piece_ns);
                }
                LaneDecision::LaneAOptimistic => {
                    demoted_after.get_or_insert(op);
                    let mut txn = timeline.begin();
                    let value = txn.read(hot).unwrap();
                    txn.write(hot, value + 1).unwrap();
                    txn.commit().unwrap();
                    controller.observe_attempt(hot, 0);
                }
                other => panic!("unexpected lane {other:?}"),
            }
            expected_hot += 1;
        }
        let demoted_after = demoted_after.expect("the hot key never returned to Lane A");
        assert!(
            demoted_after > 0,
            "the key left Lane B with no uncontended wave"
        );
        assert!(!controller.is_hot(hot));
        assert_eq!(timeline.read_committed(hot).unwrap().0, expected_hot);
    });
}

/// S4.2.1: 10,000 agents across 32 threads pop one shared queue through the head key's waves;
/// every task is claimed exactly once and concurrency aborts stay under 0.5%.
#[test]
fn s4_2_1_ten_thousand_agents_pop_each_task_exactly_once() {
    guarded(|| {
        let threads = 32usize;
        let agents = 10_000u64;
        let head = 0u64;
        let rows: Vec<(u64, i64)> = std::iter::once((head, 0))
            .chain((1..=agents).map(|task| (task, 0)))
            .collect();
        let timeline = Timeline::new(&rows, nz(threads)).unwrap();
        let controller = HotKeyController::new(nz(64), nz(4), nz(threads)).unwrap();

        let mut renewals: Vec<_> = (0..threads).map(|_| timeline.begin()).collect();
        for txn in &mut renewals {
            let value = txn.read(head).unwrap();
            txn.write(head, value).unwrap();
        }
        for txn in renewals {
            let wasted = if txn.commit().is_ok() { 0 } else { 1_000 };
            controller.observe_attempt(head, wasted);
        }
        assert_eq!(
            controller.route(ONE_SHOT, &[head]),
            LaneDecision::LaneBCaracal { hot_key_hash: head }
        );

        let pop = HotOp {
            delta: 1,
            min: None,
            max: Some(agents as i64),
        };
        let aborts = Mutex::new(0usize);
        let claims = Mutex::new(Vec::with_capacity(agents as usize));
        let start = Barrier::new(threads);
        thread::scope(|scope| {
            for thread_id in 0..threads {
                let (timeline, controller, aborts, claims, start) =
                    (&timeline, &controller, &aborts, &claims, &start);
                scope.spawn(move || {
                    start.wait();
                    for agent in (thread_id as u64..agents).step_by(threads) {
                        assert_eq!(
                            controller.route(ONE_SHOT, &[head]),
                            LaneDecision::LaneBCaracal { hot_key_hash: head }
                        );
                        let task = loop {
                            match timeline.submit(head, pop).unwrap().wait().unwrap().outcome {
                                HotOutcome::Applied { before, .. } => break before as u64 + 1,
                                HotOutcome::Conflict { .. } => *aborts.lock().unwrap() += 1,
                                other => panic!("agent {agent} pop ended {other:?}"),
                            }
                        };
                        for attempt in 0.. {
                            assert!(attempt < ATTEMPT_GUARD, "claim never committed");
                            let mut txn = timeline.begin();
                            assert_eq!(txn.read(task).unwrap(), 0, "task {task} claimed twice");
                            txn.write(task, agent as i64 + 1).unwrap();
                            match txn.commit() {
                                Ok(_) => break,
                                Err(HdccError::Conflict { .. }) => *aborts.lock().unwrap() += 1,
                                Err(other) => panic!("unexpected refusal {other:?}"),
                            }
                        }
                        claims.lock().unwrap().push((agent, task));
                    }
                });
            }
        });

        let claims = claims.into_inner().unwrap();
        assert_eq!(claims.len(), agents as usize);
        let tasks: HashSet<u64> = claims.iter().map(|&(_, task)| task).collect();
        assert_eq!(tasks.len(), agents as usize, "a task was claimed twice");
        assert_eq!(
            tasks,
            (1..=agents).collect::<HashSet<_>>(),
            "a task was lost"
        );
        for (agent, task) in &claims {
            assert_eq!(timeline.read_committed(*task).unwrap().0, *agent as i64 + 1);
        }
        assert_eq!(timeline.read_committed(head).unwrap().0, agents as i64);
        let aborts = aborts.into_inner().unwrap();
        assert!(
            aborts * 200 < agents as usize,
            "{aborts} concurrency aborts over {agents} pops is not under 0.5%"
        );
        let empty = timeline.submit(head, pop).unwrap().wait().unwrap();
        assert_eq!(
            empty.outcome,
            HotOutcome::Refused {
                value: agents as i64
            }
        );
    });
}

/// S4.2.2: a split's cold piece fails its constraint after the hot piece was queued, and neither
/// half commits; likewise a refused hot piece or a conflicted cold piece commits neither half.
#[test]
fn s4_2_2_split_commits_both_halves_or_neither() {
    guarded(|| {
        let (hot, cold) = (1u64, 2u64);
        let timeline = Timeline::new(&[(hot, 100), (cold, 5)], nz(4)).unwrap();

        let mut split = timeline.submit_split(hot, add(1)).unwrap();
        let behind = timeline.submit(hot, add(10)).unwrap();
        let balance = split.cold().read(cold).unwrap();
        assert!(balance - 10 < 0, "the cold debit must fail its constraint");
        assert_eq!(split.withdraw().unwrap().outcome, HotOutcome::Withdrawn);
        assert!(matches!(
            behind.wait().unwrap().outcome,
            HotOutcome::Applied {
                before: 100,
                after: 110,
                ..
            }
        ));
        assert_eq!(timeline.read_committed(hot).unwrap().0, 110);
        assert_eq!(timeline.read_committed(cold).unwrap(), (5, 0));

        let refuse = HotOp {
            delta: -1_000,
            min: Some(0),
            max: None,
        };
        let mut split = timeline.submit_split(hot, refuse).unwrap();
        let balance = split.cold().read(cold).unwrap();
        split.cold().write(cold, balance + 1_000).unwrap();
        assert_eq!(
            split.commit().unwrap().outcome,
            HotOutcome::Refused { value: 110 }
        );
        assert_eq!(timeline.read_committed(cold).unwrap(), (5, 0));
        assert_eq!(timeline.read_committed(hot).unwrap().0, 110);

        let mut split = timeline.submit_split(hot, add(1)).unwrap();
        let balance = split.cold().read(cold).unwrap();
        let mut other = timeline.begin();
        let seen = other.read(cold).unwrap();
        other.write(cold, seen + 1).unwrap();
        let other_ts = other.commit().unwrap();
        split.cold().write(cold, balance - 1).unwrap();
        assert_eq!(
            split.commit().unwrap().outcome,
            HotOutcome::Conflict { key: cold }
        );
        assert_eq!(timeline.read_committed(cold).unwrap(), (6, other_ts));
        assert_eq!(timeline.read_committed(hot).unwrap().0, 110);

        let split = timeline.submit_split(hot, add(1)).unwrap();
        let behind = timeline.submit(hot, add(2)).unwrap();
        drop(split);
        assert!(matches!(
            behind.wait().unwrap().outcome,
            HotOutcome::Applied {
                before: 110,
                after: 112,
                ..
            }
        ));

        let mut split = timeline.submit_split(hot, add(1)).unwrap();
        let balance = split.cold().read(cold).unwrap();
        split.cold().write(cold, balance - 1).unwrap();
        let HotOutcome::Applied { commit_ts, .. } = split.commit().unwrap().outcome else {
            panic!("an unopposed split must commit");
        };
        assert_eq!(timeline.read_committed(hot).unwrap(), (113, commit_ts));
        assert_eq!(timeline.read_committed(cold).unwrap(), (5, commit_ts));
    });
}

/// Routing is decided by shape and the keys' costs alone, the same for every dialect.
#[test]
fn routes_by_shape_and_promoted_keys() {
    let controller = HotKeyController::new(nz(64), nz(4), nz(1)).unwrap();
    let (hot, other_hot, cold) = (11u64, 12u64, 13u64);
    controller.observe_attempt(hot, 500);
    controller.observe_attempt(other_hot, 500);
    assert!(controller.is_hot(hot) && controller.is_hot(other_hot) && !controller.is_hot(cold));
    assert_eq!(
        controller.route(TxShape::Interactive, &[hot]),
        LaneDecision::LaneAOptimistic
    );
    assert_eq!(
        controller.route(TxShape::CommutativeEscrow, &[hot]),
        LaneDecision::LaneBEscrow
    );
    assert_eq!(
        controller.route(TxShape::OneShotKnownKeys { multi_region: true }, &[hot]),
        LaneDecision::LaneAOptimistic
    );
    assert_eq!(
        controller.route(ONE_SHOT, &[hot, hot]),
        LaneDecision::LaneBCaracal { hot_key_hash: hot }
    );
    assert_eq!(
        controller.route(ONE_SHOT, &[cold, hot]),
        LaneDecision::LaneBCaracalSplit { hot_key_hash: hot }
    );
    assert_eq!(
        controller.route(ONE_SHOT, &[hot, other_hot]),
        LaneDecision::LaneAOptimistic
    );
    assert_eq!(
        controller.route(ONE_SHOT, &[cold]),
        LaneDecision::LaneAOptimistic
    );
    assert!(should_promote_hot_key(2, 1) && !should_promote_hot_key(1, 1));
}

/// Count-Min's estimate is conservative: in a 4x2 sketch, a key sharing both of a hot key's cells
/// commits (wastes 0). Expect the hot key's abort estimate unchanged and the key still hot.
#[test]
fn a_colliding_key_that_commits_never_lowers_a_hot_keys_estimate() {
    let controller = HotKeyController::new(nz(4), nz(2), nz(1)).unwrap();
    let hot = 7u64;
    controller.observe_attempt(hot, 1_000);
    assert!(controller.is_hot(hot));
    let twin = (8u64..100_000)
        .find(|&key| controller.costs(key).ewma_abort_cost_ns == 1_000)
        .unwrap();
    let before = controller.costs(hot);
    controller.observe_attempt(twin, 0);
    assert_eq!(controller.costs(hot), before);
    assert!(controller.is_hot(hot));
    controller.observe_attempt(hot, 0);
    assert_eq!(
        controller.costs(hot).ewma_abort_cost_ns,
        0,
        "the hot key's own commit still lowers it"
    );
}

/// A hot key stays hot while 32 distinct keys, each colliding with it in some rows of a 16x4
/// sketch, commit once each; it is not observed meanwhile.
#[test]
fn distinct_committing_keys_never_demote_a_hot_key() {
    let controller = HotKeyController::new(nz(16), nz(4), nz(1)).unwrap();
    controller.observe_attempt(0, 100);
    assert!(controller.is_hot(0));
    for key in 1..=32u64 {
        controller.observe_attempt(key, 0);
        assert!(
            controller.is_hot(0),
            "key 0 demoted after key {key}: {:?}",
            controller.costs(0)
        );
    }
    assert_eq!(controller.costs(0).ewma_abort_cost_ns, 100);
}

/// The sketch's memory is fixed at construction whatever the number of distinct keys observed.
#[test]
fn sketch_memory_stays_fixed_across_a_million_distinct_keys() {
    let controller = HotKeyController::new(nz(32), nz(2), nz(8)).unwrap();
    let bytes = controller.sketch().bytes();
    assert!(bytes <= 1024, "a 32x2 sketch holds {bytes} bytes");
    for key in 0..1_000_000u64 {
        controller.observe_attempt(key, key % 7);
    }
    assert_eq!(controller.sketch().bytes(), bytes);
}

/// The ring refuses a piece past its bound with a typed error, and frees the slot once collected.
#[test]
fn ring_refuses_past_its_bound_and_frees_on_collect() {
    guarded(|| {
        let timeline = Timeline::new(&[(1, 0)], nz(1)).unwrap();
        let first = timeline.submit(1, add(1)).unwrap();
        assert_eq!(
            timeline.submit(1, add(1)).unwrap_err(),
            HdccError::RingFull {
                key: 1,
                capacity: 1
            }
        );
        first.wait().unwrap();
        assert!(timeline.submit(1, add(1)).unwrap().wait().is_ok());
        assert_eq!(timeline.read_committed(1).unwrap().0, 2);
    });
}

/// A ticket dropped before any wave took its piece withdraws it: the piece never applies and its
/// slot is reused.
#[test]
fn dropped_ticket_withdraws_its_queued_piece() {
    guarded(|| {
        let timeline = Timeline::new(&[(1, 0)], nz(2)).unwrap();
        drop(timeline.submit(1, add(5)).unwrap());
        let after = timeline.submit(1, add(1)).unwrap().wait().unwrap();
        assert!(matches!(
            after.outcome,
            HotOutcome::Applied {
                before: 0,
                after: 1,
                ..
            }
        ));
        assert_eq!(timeline.read_committed(1).unwrap().0, 1);
        let a = timeline.submit(1, add(1)).unwrap();
        let b = timeline.submit(1, add(1)).unwrap();
        assert!(
            a.wait().is_ok() && b.wait().is_ok(),
            "both slots are free again"
        );
    });
}

/// Unknown and duplicate keys are refused at the boundary.
#[test]
fn unknown_and_duplicate_keys_are_refused() {
    assert_eq!(
        Timeline::new(&[(3, 0), (3, 1)], nz(1)).unwrap_err(),
        HdccError::DuplicateKey { key: 3 }
    );
    let timeline = Timeline::new(&[(3, 0)], nz(1)).unwrap();
    assert_eq!(
        timeline.begin().read(4).unwrap_err(),
        HdccError::UnknownKey { key: 4 }
    );
    assert_eq!(
        timeline.submit(4, add(1)).unwrap_err(),
        HdccError::UnknownKey { key: 4 }
    );
}
