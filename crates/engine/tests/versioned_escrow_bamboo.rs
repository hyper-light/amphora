//! Behavioral tests for Phase 2 Item 2.3 (`docs/CONCURRENCY_DESIGN.md`): Bamboo early lock
//! retirement (`BambooCoordinator`) and lock-free commutative escrow deltas (`EscrowSlot`,
//! `EscrowTable`, `classify_escrow_update`). Covers S2.3.1–S2.3.4 plus bound, overflow, capacity
//! and classifier edges. Waits carry a generous hang guard only; no test asserts on time.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::escrow_bamboo::{
    classify_escrow_update, BambooCoordinator, CommitDep, DepOutcome, EscrowDelta, EscrowSlot,
    EscrowTable, Guard, IntDomain, Op, Retirement, TxnId,
};
use amphora_engine::LimboError;
use amphora_engine_parser::ast::{Cmd, Expr, Stmt};
use amphora_engine_parser::parser::Parser;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// A deadline that only stops a hung wait; no assertion depends on it.
fn hang_guard() -> Instant {
    Instant::now() + Duration::from_secs(120)
}

/// Seeded scheduler pressure: yields a seed-chosen number of times.
fn yield_for(rng: &mut ChaCha8Rng, most: u32) {
    for _ in 0..rng.random_range(0..=most) {
        thread::yield_now();
    }
}

fn register_all(coordinator: &BambooCoordinator, txns: &[TxnId]) {
    for txn in txns {
        coordinator.register(*txn).unwrap();
    }
}

fn retire_chain(coordinator: &BambooCoordinator, txns: &[TxnId]) {
    for pair in txns.windows(2) {
        assert_eq!(
            coordinator.retire_early(pair[0], Some(pair[1])).unwrap(),
            Retirement::Retired(CommitDep {
                predecessor: pair[0],
                dependent: pair[1],
            })
        );
    }
}

/// S2.3.1 (Bamboo cascading abort safety): T1 updates hot row R 10→20 and retires its lock early
/// to T2; T2 reads the retired 20, buffers 30 and enters its commit wait; T1 then aborts. Expect:
/// T2 never acknowledges 30, re-executes on the committed 10 → 20, final committed value 20.
#[test]
fn s2_3_1_cascading_abort_never_acknowledges_the_dirty_value() {
    for seed in 0..128u64 {
        let coordinator = BambooCoordinator::new(4);
        let committed = Mutex::new(10i64);
        let acknowledged: Mutex<Vec<i64>> = Mutex::new(Vec::new());
        let (t1, t2) = (TxnId(1), TxnId(2));
        register_all(&coordinator, &[t1, t2]);
        let t1_write = *committed.lock().unwrap() + 10;
        retire_chain(&coordinator, &[t1, t2]);
        let mut rng = ChaCha8Rng::seed_from_u64(0x5231_0000 + seed);
        let mut t2_rng = ChaCha8Rng::seed_from_u64(0x5231_1000 + seed);

        thread::scope(|s| {
            let dependent = s.spawn(|| {
                let mut buffer = vec![t1_write + 10];
                yield_for(&mut t2_rng, 16);
                match coordinator
                    .await_predecessors_durable(t2, hang_guard())
                    .unwrap()
                {
                    DepOutcome::PredecessorsDurable => {
                        acknowledged.lock().unwrap().push(buffer[0]);
                    }
                    DepOutcome::PredecessorAborted { aborted } => {
                        assert_eq!(aborted, t1);
                        buffer.clear();
                        coordinator.register(t2).unwrap();
                        let base = *committed.lock().unwrap();
                        buffer.push(base + 10);
                        assert_eq!(
                            coordinator
                                .await_predecessors_durable(t2, hang_guard())
                                .unwrap(),
                            DepOutcome::PredecessorsDurable
                        );
                        coordinator.mark_durable(t2).unwrap();
                        *committed.lock().unwrap() = buffer[0];
                        acknowledged.lock().unwrap().push(buffer[0]);
                    }
                }
            });
            yield_for(&mut rng, 16);
            assert_eq!(coordinator.notify_abort(t1).unwrap(), 1);
            dependent.join().unwrap();
        });

        assert_eq!(*acknowledged.lock().unwrap(), vec![20], "seed {seed}");
        assert_eq!(*committed.lock().unwrap(), 20, "seed {seed}");
    }
}

/// S2.3.1, explicit multi-statement transaction: T2 cannot re-run transparently, so on its
/// predecessor's abort it aborts cleanly. Expect: nothing acknowledged, R stays 10, and the
/// doomed attempt can neither be made durable nor retire a lock onward.
#[test]
fn s2_3_1_explicit_transaction_aborts_cleanly_on_predecessor_abort() {
    let coordinator = BambooCoordinator::new(4);
    let (t1, t2, t3) = (TxnId(1), TxnId(2), TxnId(3));
    register_all(&coordinator, &[t1, t2, t3]);
    retire_chain(&coordinator, &[t1, t2]);
    assert_eq!(coordinator.notify_abort(t1).unwrap(), 1);
    assert!(matches!(
        coordinator.retire_early(t2, Some(t3)),
        Err(LimboError::CommitDependencyAborted)
    ));
    assert!(matches!(
        coordinator.mark_durable(t2),
        Err(LimboError::CommitDependencyAborted)
    ));
    assert_eq!(
        coordinator
            .await_predecessors_durable(t2, hang_guard())
            .unwrap(),
        DepOutcome::PredecessorAborted { aborted: t1 }
    );
    assert!(matches!(
        coordinator.mark_durable(t2),
        Err(LimboError::NoSuchTransactionID(_))
    ));
    coordinator.mark_durable(t3).unwrap();
}

/// S2.3.1, five-deep chain T1→T2→T3→T4→T5: T2..T5 wait to commit, T1 aborts. Expect: all four
/// are woken with `PredecessorAborted { aborted: T1 }`, none acknowledges, and the abort reports
/// exactly four doomed dependents.
#[test]
fn s2_3_1_five_deep_chain_abort_cascades_to_every_dependent() {
    for seed in 0..64u64 {
        let coordinator = BambooCoordinator::new(8);
        let txns: Vec<TxnId> = (1..=5).map(TxnId).collect();
        register_all(&coordinator, &txns);
        retire_chain(&coordinator, &txns);
        let acknowledged = AtomicUsize::new(0);
        let outcomes: Mutex<Vec<(TxnId, DepOutcome)>> = Mutex::new(Vec::new());
        let mut rng = ChaCha8Rng::seed_from_u64(0x5231_5000 + seed);

        thread::scope(|s| {
            for (index, txn) in txns.iter().copied().enumerate().skip(1) {
                let (coordinator, acknowledged, outcomes) =
                    (&coordinator, &acknowledged, &outcomes);
                s.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(seed * 16 + index as u64);
                    yield_for(&mut rng, 16);
                    let outcome = coordinator
                        .await_predecessors_durable(txn, hang_guard())
                        .unwrap();
                    if outcome == DepOutcome::PredecessorsDurable {
                        acknowledged.fetch_add(1, Ordering::SeqCst);
                    }
                    outcomes.lock().unwrap().push((txn, outcome));
                });
            }
            yield_for(&mut rng, 16);
            assert_eq!(coordinator.notify_abort(txns[0]).unwrap(), 4);
        });

        assert_eq!(acknowledged.load(Ordering::SeqCst), 0, "seed {seed}");
        let mut outcomes = outcomes.into_inner().unwrap();
        outcomes.sort_by_key(|(txn, _)| *txn);
        let expected: Vec<(TxnId, DepOutcome)> = (2..=5)
            .map(|id| {
                (
                    TxnId(id),
                    DepOutcome::PredecessorAborted { aborted: TxnId(1) },
                )
            })
            .collect();
        assert_eq!(outcomes, expected, "seed {seed}");
    }
}

/// An abort in the middle of T1→T2→T3→T4→T5 (T3) dooms only T4 and T5. Expect: T1 and T2 still
/// commit in order; T4 and T5 see `PredecessorAborted { aborted: T3 }`.
#[test]
fn an_abort_mid_chain_dooms_only_its_downstream() {
    let coordinator = BambooCoordinator::new(8);
    let txns: Vec<TxnId> = (1..=5).map(TxnId).collect();
    register_all(&coordinator, &txns);
    retire_chain(&coordinator, &txns);
    assert_eq!(coordinator.notify_abort(TxnId(3)).unwrap(), 2);
    coordinator.mark_durable(TxnId(1)).unwrap();
    assert_eq!(
        coordinator
            .await_predecessors_durable(TxnId(2), hang_guard())
            .unwrap(),
        DepOutcome::PredecessorsDurable
    );
    coordinator.mark_durable(TxnId(2)).unwrap();
    for id in [4, 5] {
        assert_eq!(
            coordinator
                .await_predecessors_durable(TxnId(id), hang_guard())
                .unwrap(),
            DepOutcome::PredecessorAborted { aborted: TxnId(3) }
        );
    }
}

/// S2.3.2 (Escrow non-negativity under a 64-thread race): balance 100, 64 threads × 5
/// withdrawals of 10 with `CHECK (balance >= 0)`, across 200 seeds. Expect: exactly 10 succeed,
/// 310 are refused with a constraint violation, the floor never goes below 0, and the slot ends
/// at `floor == ceil == committed == 0`.
#[test]
fn s2_3_2_escrow_never_goes_negative_under_64_thread_race() {
    const THREADS: u64 = 64;
    const ATTEMPTS: usize = 5;
    for seed in 0..200u64 {
        let slot = EscrowSlot::new(100);
        let succeeded = AtomicUsize::new(0);
        let refused = AtomicUsize::new(0);
        let start = Barrier::new(THREADS as usize);

        thread::scope(|s| {
            for worker in 0..THREADS {
                let (slot, succeeded, refused, start) = (&slot, &succeeded, &refused, &start);
                s.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(seed * THREADS + worker);
                    start.wait();
                    for _ in 0..ATTEMPTS {
                        yield_for(&mut rng, 3);
                        match slot.try_reserve(-10, Some(0), None) {
                            Ok(reservation) => {
                                assert!(slot.floor() >= 0);
                                yield_for(&mut rng, 3);
                                reservation.commit().unwrap();
                                succeeded.fetch_add(1, Ordering::SeqCst);
                            }
                            Err(LimboError::Constraint(_)) => {
                                refused.fetch_add(1, Ordering::SeqCst);
                            }
                            Err(other) => panic!("seed {seed}: unexpected refusal {other:?}"),
                        }
                        assert!(slot.committed() >= 0 && slot.floor() >= 0);
                    }
                });
            }
        });

        assert_eq!(succeeded.load(Ordering::SeqCst), 10, "seed {seed}");
        assert_eq!(refused.load(Ordering::SeqCst), 310, "seed {seed}");
        assert_eq!(
            (slot.committed(), slot.floor(), slot.ceil()),
            (0, 0, 0),
            "seed {seed}"
        );
    }
}

/// An aborted withdrawal gives its floor headroom back at once, and commits land exactly.
/// Balance 100: reserve 60 and 40 (floor 0), a third 10 is refused; abort the 60 → floor 60 and
/// the 10 is admitted; commit 40 then 10. Expect committed 60 then 50, ending 50/50/50.
#[test]
fn escrow_abort_releases_headroom_at_once_and_commits_are_exact() {
    let slot = EscrowSlot::new(100);
    let sixty = slot.try_reserve(-60, Some(0), None).unwrap();
    let forty = slot.try_reserve(-40, Some(0), None).unwrap();
    assert_eq!((slot.committed(), slot.floor(), slot.ceil()), (100, 0, 100));
    assert!(matches!(
        slot.try_reserve(-10, Some(0), None),
        Err(LimboError::Constraint(_))
    ));
    sixty.abort().unwrap();
    assert_eq!(slot.floor(), 60);
    let ten = slot.try_reserve(-10, Some(0), None).unwrap();
    assert_eq!(forty.commit().unwrap(), 60);
    assert_eq!(ten.commit().unwrap(), 50);
    assert_eq!((slot.committed(), slot.floor(), slot.ceil()), (50, 50, 50));
}

/// Deposits are tested against the maximum on the ceiling, and a dropped reservation aborts.
/// Balance 90, max 100: +5 admitted (ceil 95), +6 refused, a further +5 reaches ceil 100 and is
/// dropped (ceil back to 95). Expect the first +5 to commit to 95, ending 95/95/95.
#[test]
fn escrow_deposits_respect_the_maximum_and_dropped_reservations_abort() {
    let slot = EscrowSlot::new(90);
    let five = slot.try_reserve(5, None, Some(100)).unwrap();
    assert_eq!(slot.ceil(), 95);
    assert!(matches!(
        slot.try_reserve(6, None, Some(100)),
        Err(LimboError::Constraint(_))
    ));
    {
        let dropped = slot.try_reserve(5, None, Some(100)).unwrap();
        assert_eq!((dropped.delta(), slot.ceil()), (5, 100));
    }
    assert_eq!(slot.ceil(), 95);
    assert_eq!(five.commit().unwrap(), 95);
    assert_eq!((slot.committed(), slot.floor(), slot.ceil()), (95, 95, 95));
}

/// Refusals change nothing: an outcome outside `i64` is `IntegerOverflow`, an opposite-edge bound
/// already broken is a constraint violation, and `min > max` is an invalid argument. A delta of
/// `i64::MIN` reserves and aborts back exactly.
#[test]
fn escrow_refuses_overflow_empty_bounds_and_opposite_edge_violations() {
    let high = EscrowSlot::new(i64::MAX - 5);
    assert!(matches!(
        high.try_reserve(10, None, None),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(high.ceil(), i64::MAX - 5);
    let low = EscrowSlot::new(i64::MIN + 5);
    assert!(matches!(
        low.try_reserve(-10, None, None),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(low.floor(), i64::MIN + 5);

    let slot = EscrowSlot::new(200);
    assert!(matches!(
        slot.try_reserve(-5, None, Some(100)),
        Err(LimboError::Constraint(_))
    ));
    assert!(matches!(
        slot.try_reserve(5, Some(300), None),
        Err(LimboError::Constraint(_))
    ));
    assert!(matches!(
        slot.try_reserve(-5, Some(10), Some(5)),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(
        (slot.committed(), slot.floor(), slot.ceil()),
        (200, 200, 200)
    );

    let zero = EscrowSlot::new(0);
    let most_negative = zero.try_reserve(i64::MIN, None, None).unwrap();
    assert_eq!(zero.floor(), i64::MIN);
    most_negative.abort().unwrap();
    assert_eq!((zero.committed(), zero.floor(), zero.ceil()), (0, 0, 0));
}

/// S2.3.3 (Escrow + concurrent snapshot readers): 32 writers run seeded `+delta`/`-delta`
/// reservations inside `[0, 2000]`, aborting a quarter, while 8 readers read the committed
/// balance. Expect: the final balance equals the initial plus the sum of committed deltas
/// (no lost update), the committed deltas chain from the initial to the final value, and every
/// value a reader saw is one point of that chain and inside the bounds.
#[test]
fn s2_3_3_snapshot_readers_observe_a_committed_prefix() {
    const WRITERS: usize = 32;
    const READERS: usize = 8;
    const OPS: usize = 40;
    const READS: usize = 300;
    const INITIAL: i64 = 1_000;
    const MIN: i64 = 0;
    const MAX: i64 = 2_000;
    for seed in 0..16u64 {
        let slot = EscrowSlot::new(INITIAL);
        let commits: Mutex<Vec<(i64, i64)>> = Mutex::new(Vec::new());
        let observed: Mutex<Vec<i64>> = Mutex::new(Vec::new());
        let start = Barrier::new(WRITERS + READERS);

        thread::scope(|s| {
            for writer in 0..WRITERS {
                let (slot, commits, start) = (&slot, &commits, &start);
                s.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(seed * 100 + writer as u64);
                    let mut mine = Vec::new();
                    start.wait();
                    for _ in 0..OPS {
                        let magnitude: i64 = rng.random_range(1..=60);
                        let delta = if rng.random_bool(0.5) {
                            magnitude
                        } else {
                            -magnitude
                        };
                        match slot.try_reserve(delta, Some(MIN), Some(MAX)) {
                            Ok(reservation) => {
                                yield_for(&mut rng, 2);
                                if rng.random_bool(0.25) {
                                    reservation.abort().unwrap();
                                } else {
                                    mine.push((delta, reservation.commit().unwrap()));
                                }
                            }
                            Err(LimboError::Constraint(_)) => {}
                            Err(other) => panic!("seed {seed}: unexpected refusal {other:?}"),
                        }
                    }
                    commits.lock().unwrap().extend(mine);
                });
            }
            for reader in 0..READERS {
                let (slot, observed, start) = (&slot, &observed, &start);
                s.spawn(move || {
                    let mut rng = ChaCha8Rng::seed_from_u64(seed * 1000 + reader as u64);
                    let mut seen = Vec::with_capacity(READS);
                    start.wait();
                    for _ in 0..READS {
                        seen.push(slot.committed());
                        yield_for(&mut rng, 1);
                    }
                    observed.lock().unwrap().extend(seen);
                });
            }
        });

        let commits = commits.into_inner().unwrap();
        let committed_sum: i64 = commits.iter().map(|(delta, _)| delta).sum();
        let last = slot.committed();
        assert_eq!(last, INITIAL + committed_sum, "seed {seed}");
        assert_eq!((slot.floor(), slot.ceil()), (last, last), "seed {seed}");
        assert!(
            !commits.is_empty(),
            "seed {seed}: the race committed nothing"
        );

        // Each commit is an edge `after - delta → after`; one chain from INITIAL to `last` leaves
        // every value as often as it enters it, except its two ends.
        let mut balance: HashMap<i64, i64> = HashMap::new();
        for (delta, after) in &commits {
            *balance.entry(after - delta).or_default() += 1;
            *balance.entry(*after).or_default() -= 1;
        }
        for (value, net) in balance {
            let expected = i64::from(value == INITIAL) - i64::from(value == last);
            assert_eq!(net, expected, "seed {seed}: value {value} breaks the chain");
        }

        let chain: HashSet<i64> = std::iter::once(INITIAL)
            .chain(commits.iter().map(|(_, after)| *after))
            .collect();
        for value in observed.into_inner().unwrap() {
            assert!(
                chain.contains(&value),
                "seed {seed}: reader saw {value}, never committed"
            );
            assert!(
                (MIN..=MAX).contains(&value),
                "seed {seed}: {value} out of bounds"
            );
        }
    }
}

/// S2.3.4 (Bamboo commit-order recoverability): T1 retires its lock to T2; T2's commit may not be
/// made durable first, and T2's externalize gate opens only after T1's durable notification,
/// under 200 seeded schedules. Expect: early `mark_durable(T2)` refused; T2 sees
/// `PredecessorsDurable` only once T1 has announced durability.
#[test]
fn s2_3_4_externalize_gate_never_opens_before_the_predecessor_is_durable() {
    for seed in 0..200u64 {
        let coordinator = BambooCoordinator::new(4);
        let (t1, t2) = (TxnId(1), TxnId(2));
        register_all(&coordinator, &[t1, t2]);
        retire_chain(&coordinator, &[t1, t2]);
        assert!(matches!(
            coordinator.mark_durable(t2),
            Err(LimboError::TxError(_))
        ));
        let t1_durable = AtomicBool::new(false);
        let mut rng = ChaCha8Rng::seed_from_u64(0x5234_0000 + seed);
        let mut t2_rng = ChaCha8Rng::seed_from_u64(0x5234_1000 + seed);

        thread::scope(|s| {
            let dependent = s.spawn(|| {
                yield_for(&mut t2_rng, 32);
                let outcome = coordinator
                    .await_predecessors_durable(t2, hang_guard())
                    .unwrap();
                let saw_durable = t1_durable.load(Ordering::SeqCst);
                coordinator.mark_durable(t2).unwrap();
                (outcome, saw_durable)
            });
            yield_for(&mut rng, 32);
            t1_durable.store(true, Ordering::SeqCst);
            coordinator.mark_durable(t1).unwrap();
            let (outcome, saw_durable) = dependent.join().unwrap();
            assert_eq!(outcome, DepOutcome::PredecessorsDurable, "seed {seed}");
            assert!(
                saw_durable,
                "seed {seed}: T2's gate opened before T1 was durable"
            );
        });
    }
}

/// S2.3.4: a wait past its deadline is refused with `Busy` and the attempt stays registered.
/// Expect: once T1 is durable the same wait returns `PredecessorsDurable` and T2 commits.
#[test]
fn s2_3_4_a_wait_past_its_deadline_is_refused_and_the_attempt_survives() {
    let coordinator = BambooCoordinator::new(4);
    let (t1, t2) = (TxnId(1), TxnId(2));
    register_all(&coordinator, &[t1, t2]);
    retire_chain(&coordinator, &[t1, t2]);
    assert!(matches!(
        coordinator.await_predecessors_durable(t2, Instant::now()),
        Err(LimboError::Busy)
    ));
    coordinator.mark_durable(t1).unwrap();
    assert_eq!(
        coordinator
            .await_predecessors_durable(t2, Instant::now())
            .unwrap(),
        DepOutcome::PredecessorsDurable
    );
    coordinator.mark_durable(t2).unwrap();
}

/// Adaptive promotion: a lock is retired only to a waiter, an edge is counted once however often
/// it is retired, a retirement that would close a cycle keeps the lock, and bad ids are refused.
#[test]
fn retire_early_only_with_a_waiter_once_per_edge_and_never_into_a_cycle() {
    let coordinator = BambooCoordinator::new(3);
    let (t1, t2, t3) = (TxnId(1), TxnId(2), TxnId(3));
    register_all(&coordinator, &[t1, t2, t3]);
    assert_eq!(
        coordinator.retire_early(t1, None).unwrap(),
        Retirement::NoWaiter
    );
    retire_chain(&coordinator, &[t1, t2, t3]);
    retire_chain(&coordinator, &[t1, t2]);
    assert_eq!(
        coordinator.retire_early(t3, Some(t1)).unwrap(),
        Retirement::WouldCycle
    );
    assert!(matches!(
        coordinator.retire_early(t1, Some(t1)),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        coordinator.retire_early(t1, Some(TxnId(9))),
        Err(LimboError::NoSuchTransactionID(_))
    ));
    assert!(matches!(
        coordinator.register(TxnId(4)),
        Err(LimboError::MemoryBudget(_))
    ));
    assert!(matches!(
        coordinator.register(t1),
        Err(LimboError::InvalidArgument(_))
    ));

    coordinator.mark_durable(t1).unwrap();
    assert_eq!(
        coordinator
            .await_predecessors_durable(t2, Instant::now())
            .unwrap(),
        DepOutcome::PredecessorsDurable
    );
    coordinator.mark_durable(t2).unwrap();
    coordinator.mark_durable(t3).unwrap();
    coordinator.register(TxnId(4)).unwrap();
}

/// A doomed attempt's edges die with it: T3 waits on T1 and T2, T1 aborts, and T3 re-executes
/// under the same id, now waiting only on T4. Expect T2 becoming durable not to open the new
/// attempt's gate (`Busy` past its deadline) until T4 is durable.
#[test]
fn a_re_executed_attempt_is_not_released_by_its_doomed_attempts_predecessors() {
    let coordinator = BambooCoordinator::new(4);
    let (t1, t2, t3, t4) = (TxnId(1), TxnId(2), TxnId(3), TxnId(4));
    register_all(&coordinator, &[t1, t2, t3, t4]);
    retire_chain(&coordinator, &[t1, t3]);
    retire_chain(&coordinator, &[t2, t3]);
    assert_eq!(coordinator.notify_abort(t1).unwrap(), 1);
    assert_eq!(
        coordinator
            .await_predecessors_durable(t3, hang_guard())
            .unwrap(),
        DepOutcome::PredecessorAborted { aborted: t1 }
    );

    coordinator.register(t3).unwrap();
    retire_chain(&coordinator, &[t4, t3]);
    coordinator.mark_durable(t2).unwrap();
    assert!(matches!(
        coordinator.await_predecessors_durable(t3, Instant::now()),
        Err(LimboError::Busy)
    ));
    assert!(matches!(
        coordinator.mark_durable(t3),
        Err(LimboError::TxError(_))
    ));
    coordinator.mark_durable(t4).unwrap();
    assert_eq!(
        coordinator
            .await_predecessors_durable(t3, Instant::now())
            .unwrap(),
        DepOutcome::PredecessorsDurable
    );
    coordinator.mark_durable(t3).unwrap();
}

/// The escrow table holds a fixed number of slots: 16 threads race to claim 8. Expect exactly 8
/// distinct claims, 8 `MemoryBudget` refusals, each slot holding its claimant's initial value.
#[test]
fn escrow_table_claims_are_bounded_and_refused_past_capacity() {
    let table = EscrowTable::new(8);
    let claims: Mutex<Vec<(i64, usize)>> = Mutex::new(Vec::new());
    let refused = AtomicUsize::new(0);
    thread::scope(|s| {
        for claimant in 0..16i64 {
            let (table, claims, refused) = (&table, &claims, &refused);
            s.spawn(move || match table.claim(claimant * 10, IntDomain::Int8) {
                Ok(id) => {
                    let slot = table.slot(id).unwrap();
                    assert_eq!(slot.committed(), claimant * 10);
                    claims
                        .lock()
                        .unwrap()
                        .push((claimant, slot as *const EscrowSlot as usize));
                }
                Err(LimboError::MemoryBudget(_)) => {
                    refused.fetch_add(1, Ordering::SeqCst);
                }
                Err(other) => panic!("unexpected refusal {other:?}"),
            });
        }
    });
    let claims = claims.into_inner().unwrap();
    assert_eq!(claims.len(), 8);
    assert_eq!(refused.load(Ordering::SeqCst), 8);
    let distinct: HashSet<usize> = claims.iter().map(|(_, slot)| *slot).collect();
    assert_eq!(distinct.len(), 8);
}

fn parse_update(sql: &str) -> (Expr, Option<Expr>) {
    let cmd = Parser::new(sql.as_bytes()).next().unwrap().unwrap();
    let Cmd::Stmt(Stmt::Update(update)) = cmd else {
        panic!("not an UPDATE: {sql}");
    };
    (
        (*update.sets[0].expr).clone(),
        update.where_clause.as_deref().cloned(),
    )
}

fn params(values: &[i64]) -> impl Fn(NonZeroU32) -> Option<i64> + '_ {
    move |index| values.get(usize::try_from(index.get()).ok()? - 1).copied()
}

fn classify_where(sql: &str, column: &str, values: &[i64]) -> Option<EscrowDelta> {
    let (value, predicate) = parse_update(sql);
    let guards: Vec<Guard<'_>> = predicate.iter().map(Guard::Where).collect();
    classify_escrow_update(column, "id", &value, &guards, &params(values))
}

/// The classifier recognizes commutative `col = col ± d` updates from parsed SQL, turns `WHERE`
/// bounds (read before the update) and `CHECK` bounds (read after) into bounds on the new value,
/// and yields the `Op::EscrowAdd` descriptor.
#[test]
fn classifier_recognizes_commutative_updates_and_their_bounds() {
    assert_eq!(
        classify_where(
            "UPDATE t SET bal = bal - ? WHERE id = ? AND bal - ? >= 0",
            "bal",
            &[10, 7, 10]
        ),
        Some(EscrowDelta {
            delta: -10,
            min_bound: Some(0),
            max_bound: None,
            where_min: None,
            where_max: None,
        })
    );
    assert_eq!(
        classify_where(
            "UPDATE t SET bal = 5 + BAL WHERE bal + 5 <= 100",
            "bal",
            &[]
        ),
        Some(EscrowDelta {
            delta: 5,
            min_bound: None,
            max_bound: Some(100),
            where_min: None,
            where_max: None,
        })
    );
    assert_eq!(
        classify_where("UPDATE t SET n = n + 1 WHERE id = 3", "n", &[]),
        Some(EscrowDelta {
            delta: 1,
            min_bound: None,
            max_bound: None,
            where_min: None,
            where_max: None,
        })
    );
    assert_eq!(
        classify_where(
            "UPDATE t SET bal = bal + (-3) WHERE 10 < bal - 3 AND bal - 3 >= 5",
            "bal",
            &[]
        ),
        Some(EscrowDelta {
            delta: -3,
            min_bound: Some(11),
            max_bound: None,
            where_min: None,
            where_max: None,
        })
    );

    let (value, predicate) = parse_update("UPDATE t SET bal = bal - 10 WHERE bal >= 0");
    let predicate = predicate.unwrap();
    let no_params = params(&[]);
    assert_eq!(
        classify_escrow_update("bal", "id", &value, &[Guard::Check(&predicate)], &no_params),
        Some(EscrowDelta {
            delta: -10,
            min_bound: Some(0),
            max_bound: None,
            where_min: None,
            where_max: None,
        })
    );
    assert_eq!(
        classify_escrow_update("bal", "id", &value, &[Guard::Where(&predicate)], &no_params),
        Some(EscrowDelta {
            delta: -10,
            min_bound: None,
            max_bound: None,
            where_min: Some(-10),
            where_max: None,
        })
    );

    let op = classify_where("UPDATE t SET bal = bal - 10 WHERE bal >= 10", "bal", &[])
        .unwrap()
        .into_op(3, vec![0x2a], 1);
    assert_eq!(
        op,
        Op::EscrowAdd {
            tree: 3,
            key: vec![0x2a],
            col_idx: 1,
            delta: -10,
            min_bound: None,
            max_bound: None,
            where_min: Some(0),
            where_max: None,
        }
    );
}

/// Anything the classifier cannot prove commutative stays a read-modify-write: non-linear or
/// constant `SET`s, guard terms it cannot read as a bound or a key equality, and parameters it
/// cannot resolve. Expect `None` for each.
#[test]
fn classifier_refuses_what_it_cannot_prove_commutative() {
    for sql in [
        "UPDATE t SET bal = bal * 2 WHERE id = 1",
        "UPDATE t SET bal = 5 WHERE id = 1",
        "UPDATE t SET bal = other + 1 WHERE id = 1",
        "UPDATE t SET bal = bal - 1 WHERE bal * 2 >= 10",
        "UPDATE t SET bal = bal - 1 WHERE id > 5",
        "UPDATE t SET bal = bal - 1 WHERE bal = 5",
        "UPDATE t SET bal = bal - 1 WHERE id = 1 OR bal >= 0",
        "UPDATE t SET bal = bal - ? WHERE id = 1",
    ] {
        assert_eq!(classify_where(sql, "bal", &[]), None, "{sql}");
    }
}
