//! `docs/CONCURRENCY_DESIGN.md` Phase 2 Items 2.1 and 2.2: the dialect policy matrix (S2.1.1),
//! row-lock waits that end on the holder's abort or commit (S2.2.1, S2.2.2), EvalPlanQual's
//! recheck under `READ COMMITTED` (S2.2.3), deadlock cycles (S2.2.4) and `lock_timeout`
//! (S2.2.5). Every wait here wakes on an event: a waiter tells the test it is queued over a
//! channel before the test lets its holder go, so no step guesses at timing.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::row_locks::{
    eval_plan_qual_recheck, Acquired, Attempt, EpqAction, LockError, Locker, ReleaseOutcome,
    RowKey, RowLockTable,
};
use amphora_engine::storage::versioned::txn_policy::{
    ContentionMode, SnapshotMode, TxnPolicy, ValidationMode,
};
use amphora_engine::LimboError;
use std::sync::mpsc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A hang guard, not a speed claim: a broken wake fails the test instead of hanging it.
const HANG_GUARD: Duration = Duration::from_secs(60);

fn table(workers: u32) -> RowLockTable {
    RowLockTable::new(workers, 1 << 16, 8).unwrap()
}

fn locker(worker: u32, begun: u64) -> Locker {
    Locker { worker, begun }
}

fn guard() -> Option<Instant> {
    Some(Instant::now() + HANG_GUARD)
}

fn granted(attempt: Attempt<'_>) -> Acquired {
    match attempt {
        Attempt::Granted(acquired) => acquired,
        Attempt::Queued(_) => panic!("expected the row to be free"),
    }
}

/// Whether `worker` can take `key` at once; gives it straight back if so.
fn free(table: &RowLockTable, worker: u32, key: RowKey) -> bool {
    match table.try_acquire(locker(worker, 0), key).unwrap() {
        Attempt::Granted(_) => {
            table.release(worker, key, ReleaseOutcome::Aborted).unwrap();
            true
        }
        Attempt::Queued(_) => false,
    }
}

/// S2.1.1: every dialect mode's policy, field by field, against the design's table; the value
/// fits a register; SQLite pays no EvalPlanQual or SIREAD, PostgreSQL `REPEATABLE READ` no read
/// tracking, and a read-only transaction outside PostgreSQL `SERIALIZABLE` no resolver trip.
#[test]
fn s2_1_1_dialect_policy_matrix() {
    assert!(std::mem::size_of::<TxnPolicy>() <= 8);

    use ContentionMode::*;
    use SnapshotMode::*;
    use ValidationMode as V;
    let expected = [
        (
            "sqlite_deferred",
            TxnPolicy::sqlite_deferred(),
            PerTransaction,
            V::ResolverRange,
            OptimisticAbort,
            false,
            false,
        ),
        (
            "sqlite_immediate",
            TxnPolicy::sqlite_immediate(),
            PerTransaction,
            V::ResolverRange,
            WaitThenFailCommit,
            false,
            false,
        ),
        (
            "sqlite_exclusive",
            TxnPolicy::sqlite_exclusive(),
            PerTransaction,
            V::ResolverRange,
            WaitThenFailCommit,
            false,
            false,
        ),
        (
            "sqlite_concurrent",
            TxnPolicy::sqlite_concurrent(),
            PerTransaction,
            V::ResolverRange,
            OptimisticAbort,
            false,
            false,
        ),
        (
            "pg_read_committed",
            TxnPolicy::pg_read_committed(),
            PerStatement,
            V::None,
            WaitAndRecheck,
            true,
            false,
        ),
        (
            "pg_repeatable_read",
            TxnPolicy::pg_repeatable_read(),
            PerTransaction,
            V::SnapshotOnly,
            WaitThenFailCommit,
            true,
            false,
        ),
        (
            "pg_serializable",
            TxnPolicy::pg_serializable(),
            PerTransaction,
            V::PostgresSsi,
            WaitThenFailCommit,
            true,
            false,
        ),
        (
            "records_serializable",
            TxnPolicy::records_serializable(),
            PerTransaction,
            V::ResolverRange,
            OptimisticAbort,
            true,
            false,
        ),
        (
            "read_only_snapshot",
            TxnPolicy::read_only_snapshot(),
            PerTransaction,
            V::None,
            OptimisticAbort,
            false,
            true,
        ),
    ];
    for (name, policy, snapshot, validation, contention, abort_on_stmt_error, read_only) in expected
    {
        assert_eq!(
            policy,
            TxnPolicy {
                snapshot,
                validation,
                contention,
                abort_on_stmt_error,
                read_only
            },
            "{name}"
        );
    }

    // (policy, needs_epq, needs_read_tracking, needs_siread, needs_resolver)
    let costs = [
        (
            "sqlite_deferred",
            TxnPolicy::sqlite_deferred(),
            false,
            true,
            false,
            true,
        ),
        (
            "sqlite_immediate",
            TxnPolicy::sqlite_immediate(),
            false,
            true,
            false,
            true,
        ),
        (
            "sqlite_exclusive",
            TxnPolicy::sqlite_exclusive(),
            false,
            true,
            false,
            true,
        ),
        (
            "sqlite_concurrent",
            TxnPolicy::sqlite_concurrent(),
            false,
            true,
            false,
            true,
        ),
        (
            "pg_read_committed",
            TxnPolicy::pg_read_committed(),
            true,
            false,
            false,
            false,
        ),
        (
            "pg_repeatable_read",
            TxnPolicy::pg_repeatable_read(),
            false,
            false,
            false,
            false,
        ),
        (
            "pg_serializable",
            TxnPolicy::pg_serializable(),
            false,
            true,
            true,
            true,
        ),
        (
            "records_serializable",
            TxnPolicy::records_serializable(),
            false,
            true,
            false,
            true,
        ),
        (
            "read_only_snapshot",
            TxnPolicy::read_only_snapshot(),
            false,
            false,
            false,
            false,
        ),
    ];
    for (name, policy, epq, reads, siread, resolver) in costs {
        assert_eq!(policy.needs_epq(), epq, "{name} needs_epq");
        assert_eq!(
            policy.needs_read_tracking(),
            reads,
            "{name} needs_read_tracking"
        );
        assert_eq!(policy.needs_siread(), siread, "{name} needs_siread");
        assert_eq!(policy.needs_resolver(), resolver, "{name} needs_resolver");
    }

    // Read-only in any mode but PostgreSQL SERIALIZABLE: no read set, no resolver trip.
    for (name, policy, ..) in costs {
        let read_only = TxnPolicy {
            read_only: true,
            ..policy
        };
        let serializable = policy.validation == V::PostgresSsi;
        assert_eq!(
            read_only.needs_resolver(),
            serializable,
            "read-only {name} resolver"
        );
        assert_eq!(
            read_only.needs_read_tracking(),
            serializable,
            "read-only {name} reads"
        );
    }
}

/// S2.2.1, S2.2.2, S2.2.3: what a statement does with a row it took, by policy and by how the
/// row's last holder ended.
#[test]
fn s2_2_eval_plan_qual_recheck_matrix() {
    let open = |status: &&str| *status == "open";
    let committed = Acquired::AfterHolder(ReleaseOutcome::Committed(7));
    let aborted = Acquired::AfterHolder(ReleaseOutcome::Aborted);
    let rc = TxnPolicy::pg_read_committed();
    let rr = TxnPolicy::pg_repeatable_read();
    let cases = [
        (rr, Acquired::Free, Some(&"open"), EpqAction::Apply),
        (rr, aborted, Some(&"open"), EpqAction::Apply),
        (
            rr,
            committed,
            Some(&"open"),
            EpqAction::SerializationFailure,
        ),
        (
            TxnPolicy::pg_serializable(),
            committed,
            Some(&"open"),
            EpqAction::SerializationFailure,
        ),
        (
            TxnPolicy::sqlite_immediate(),
            committed,
            Some(&"open"),
            EpqAction::SerializationFailure,
        ),
        (rc, Acquired::Free, Some(&"closed"), EpqAction::Apply),
        (rc, aborted, Some(&"closed"), EpqAction::Apply),
        (rc, committed, Some(&"open"), EpqAction::Apply),
        (rc, committed, Some(&"closed"), EpqAction::SkipRow),
        (rc, committed, None, EpqAction::SkipRow),
    ];
    for (policy, acquired, fresh, expected) in cases {
        assert_eq!(
            eval_plan_qual_recheck(policy, acquired, fresh, open),
            expected,
            "{policy:?} {acquired:?} {fresh:?}"
        );
    }
}

/// Runs `holder`'s end on the test thread once `waiter`, on its own thread, is queued for `key`;
/// returns what the waiter's wait answered.
fn wait_behind(
    table: &RowLockTable,
    waiter: Locker,
    key: RowKey,
    deadline: Option<Instant>,
    holder_ends: impl FnOnce(),
) -> Result<Acquired, LockError> {
    std::thread::scope(|scope| {
        let (queued_tx, queued_rx) = mpsc::channel();
        let waiting = scope.spawn(move || match table.try_acquire(waiter, key)? {
            Attempt::Granted(_) => panic!("the row is held"),
            Attempt::Queued(queued) => {
                queued_tx.send(()).unwrap();
                queued.wait(deadline)
            }
        });
        queued_rx.recv().unwrap();
        holder_ends();
        waiting.join().unwrap()
    })
}

/// S2.2.1: under PostgreSQL `REPEATABLE READ`, T1 holds row X, T2 waits for it, T1 rolls back.
/// Expect: T2 is handed X with the abort, its recheck applies its update (no `40001`), and once
/// T2 commits, X is free.
#[test]
fn s2_2_1_wait_then_succeed_on_holder_abort() {
    let table = table(3);
    let x = RowKey(42);
    let (t1, t2) = (locker(0, 1), locker(1, 2));
    assert_eq!(granted(table.try_acquire(t1, x).unwrap()), Acquired::Free);

    let woke = wait_behind(&table, t2, x, guard(), || {
        table
            .release(t1.worker, x, ReleaseOutcome::Aborted)
            .unwrap();
    })
    .unwrap();

    assert_eq!(woke, Acquired::AfterHolder(ReleaseOutcome::Aborted));
    let action = eval_plan_qual_recheck(TxnPolicy::pg_repeatable_read(), woke, Some(&()), |_| true);
    assert_eq!(action, EpqAction::Apply);
    assert!(!free(&table, 2, x), "T2 holds X until it ends");
    table
        .release(t2.worker, x, ReleaseOutcome::Committed(5))
        .unwrap();
    assert!(free(&table, 2, x));
}

/// S2.2.2: S2.2.1 with T1 committing. Expect: T2 is handed X with T1's commit and refuses with
/// a serialization failure (`40001`); T2 rolls back and X is free.
#[test]
fn s2_2_2_wait_then_40001_on_holder_commit() {
    let table = table(3);
    let x = RowKey(42);
    let (t1, t2) = (locker(0, 1), locker(1, 2));
    granted(table.try_acquire(t1, x).unwrap());

    let woke = wait_behind(&table, t2, x, guard(), || {
        table
            .release(t1.worker, x, ReleaseOutcome::Committed(9))
            .unwrap();
    })
    .unwrap();

    assert_eq!(woke, Acquired::AfterHolder(ReleaseOutcome::Committed(9)));
    let action = eval_plan_qual_recheck(TxnPolicy::pg_repeatable_read(), woke, Some(&()), |_| true);
    assert_eq!(action, EpqAction::SerializationFailure);
    table
        .release(t2.worker, x, ReleaseOutcome::Aborted)
        .unwrap();
    assert!(free(&table, 2, x));
}

#[derive(Clone, Debug, PartialEq)]
struct Row {
    status: &'static str,
    n: i64,
}

/// `UPDATE t SET n = n + 1 WHERE id = X AND status = 'open'` under `READ COMMITTED`, run by T2
/// while T1 holds X and then commits `t1_leaves` (`None`: T1 deleted X). Returns X afterwards.
fn rc_increment_behind(t1_leaves: Option<Row>) -> Option<Row> {
    let table = table(2);
    let x = RowKey(7);
    let (t1, t2) = (locker(0, 1), locker(1, 2));
    let stored = Mutex::new(Some(Row {
        status: "open",
        n: 0,
    }));
    let is_open = |row: &Row| row.status == "open";

    granted(table.try_acquire(t1, x).unwrap());
    let read_by_t2 = stored.lock().unwrap().clone().unwrap();
    assert!(
        is_open(&read_by_t2),
        "T2's statement snapshot matches its predicate"
    );

    let woke = wait_behind(&table, t2, x, guard(), || {
        *stored.lock().unwrap() = t1_leaves;
        table
            .release(t1.worker, x, ReleaseOutcome::Committed(3))
            .unwrap();
    })
    .unwrap();
    assert_eq!(woke, Acquired::AfterHolder(ReleaseOutcome::Committed(3)));

    let fresh = stored.lock().unwrap().clone();
    match eval_plan_qual_recheck(
        TxnPolicy::pg_read_committed(),
        woke,
        fresh.as_ref(),
        is_open,
    ) {
        EpqAction::Apply => {
            let mut row = fresh.unwrap();
            row.n += 1;
            *stored.lock().unwrap() = Some(row);
        }
        EpqAction::SkipRow => {}
        EpqAction::SerializationFailure => panic!("READ COMMITTED never refuses a recheck"),
    }
    table
        .release(t2.worker, x, ReleaseOutcome::Committed(4))
        .unwrap();
    stored.into_inner().unwrap()
}

/// S2.2.3: T1 sets `status = 'closed'` on X and commits while T2's `status = 'open'` update
/// waits. Expect: T2 wakes, re-evaluates its `WHERE` on the closed row, matches nothing and
/// leaves `n` at 0. Beside it: a T1 that leaves X open lets T2 increment; a T1 that deletes X
/// leaves T2 nothing to change.
#[test]
fn s2_2_3_eval_plan_qual_predicate_flip() {
    assert_eq!(
        rc_increment_behind(Some(Row {
            status: "closed",
            n: 0
        })),
        Some(Row {
            status: "closed",
            n: 0
        })
    );
    assert_eq!(
        rc_increment_behind(Some(Row {
            status: "open",
            n: 10
        })),
        Some(Row {
            status: "open",
            n: 11
        })
    );
    assert_eq!(rc_increment_behind(None), None);
}

/// Builds an `n`-way cycle: worker `i` holds row `i`, then workers `0..n-1` in turn wait for row
/// `i + 1`, each queued before the next starts; worker `n - 1` closes the cycle asking for row 0.
/// A waiter handed its row commits (gives back both rows); a refused one rolls back. Returns each
/// worker's answer, indexed by worker.
fn cycle(n: u32, begun: impl Fn(u32) -> u64) -> Vec<Result<Acquired, LockError>> {
    let table = table(n + 1);
    let key = |i: u32| RowKey(1_000 + u64::from(i % n));
    for i in 0..n {
        granted(table.try_acquire(locker(i, begun(i)), key(i)).unwrap());
    }
    let answers = std::thread::scope(|scope| {
        let table = &table;
        let mut waiting = Vec::new();
        for i in 0..n {
            let (queued_tx, queued_rx) = mpsc::channel();
            let me = locker(i, begun(i));
            waiting.push(scope.spawn(move || {
                let answer = match table.try_acquire(me, key(i + 1)) {
                    Ok(Attempt::Queued(queued)) => {
                        queued_tx.send(()).unwrap();
                        queued.wait(guard())
                    }
                    Ok(Attempt::Granted(_)) => panic!("row {} is held", i + 1),
                    Err(refused) => {
                        queued_tx.send(()).unwrap();
                        Err(refused)
                    }
                };
                match answer {
                    Ok(_) => {
                        let ts = 100 + u64::from(i);
                        table
                            .release(i, key(i + 1), ReleaseOutcome::Committed(ts))
                            .unwrap();
                        table
                            .release(i, key(i), ReleaseOutcome::Committed(ts))
                            .unwrap();
                    }
                    Err(_) => table.release(i, key(i), ReleaseOutcome::Aborted).unwrap(),
                }
                answer
            }));
            queued_rx.recv().unwrap();
        }
        waiting
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    for i in 0..n {
        assert!(free(&table, n, key(i)), "row {i} left held after the cycle");
    }
    answers
}

/// S2.2.4: 2-, 5- and 32-way cycles whose closing waiter is the youngest transaction. Expect:
/// the closer is refused as it asks (it never parks), every other transaction is handed its row
/// in turn and commits, and no row stays held.
#[test]
fn s2_2_4_deadlock_cycles_refuse_the_youngest_closer() {
    for n in [2_u32, 5, 32] {
        let answers = cycle(n, u64::from);
        let last = usize::try_from(n - 1).unwrap();
        assert_eq!(answers[last], Err(LockError::Deadlock), "{n}-way closer");
        assert_eq!(
            answers[last - 1],
            Ok(Acquired::AfterHolder(ReleaseOutcome::Aborted)),
            "{n}-way: the victim's row comes back unchanged"
        );
        for (i, answer) in answers.iter().enumerate().take(last - 1) {
            let next = u64::try_from(i).unwrap() + 1;
            assert_eq!(
                *answer,
                Ok(Acquired::AfterHolder(ReleaseOutcome::Committed(100 + next))),
                "{n}-way worker {i} is handed its row by worker {next}'s commit"
            );
        }
    }
}

/// S2.2.4: a 5-way cycle whose youngest transaction is a parked waiter (worker 2), not the
/// closer. Expect: worker 2 alone is refused, the closer keeps waiting, and the rest commit.
#[test]
fn s2_2_4_deadlock_cycle_refuses_a_parked_youngest() {
    let answers = cycle(5, |i| if i == 2 { 50 } else { u64::from(i) });
    for (i, answer) in answers.iter().enumerate() {
        if i == 2 {
            assert_eq!(*answer, Err(LockError::Deadlock));
        } else {
            assert!(answer.is_ok(), "worker {i}: {answer:?}");
        }
    }
    assert_eq!(
        answers[1],
        Ok(Acquired::AfterHolder(ReleaseOutcome::Aborted))
    );
}

/// S2.2.5: T1 holds X; T2 holds P, then waits for X with a 50 ms `lock_timeout`. Expect: T2 is
/// refused no sooner than its deadline with a typed timeout (`55P03`, `SQLITE_BUSY`) and leaves
/// nothing behind: T1, the younger, may then wait for P without a deadlock refusal (a leftover
/// T2-waits-for-T1 edge would close a cycle), rolling back T2's statement hands P to T1, and T1's
/// commit hands X to no one.
#[test]
fn s2_2_5_lock_timeout_refuses_and_leaves_nothing_held() {
    let table = table(3);
    let (x, p) = (RowKey(1), RowKey(2));
    let (t1, t2) = (locker(0, 5), locker(1, 2));
    granted(table.try_acquire(t1, x).unwrap());
    granted(table.try_acquire(t2, p).unwrap());

    let deadline = Instant::now() + Duration::from_millis(50);
    let refused = table.acquire(t2, x, Some(deadline)).unwrap_err();
    assert!(Instant::now() >= deadline, "refused before its deadline");
    assert_eq!(refused, LockError::TimedOut);
    assert!(matches!(
        refused.postgres_error(),
        LimboError::Postgres {
            sqlstate: "55P03",
            ..
        }
    ));
    assert!(matches!(refused.sqlite_error(), LimboError::Busy));

    let woke = wait_behind(&table, t1, p, guard(), || {
        table
            .release(t2.worker, p, ReleaseOutcome::Aborted)
            .unwrap();
    });
    assert_eq!(woke, Ok(Acquired::AfterHolder(ReleaseOutcome::Aborted)));
    table
        .release(t1.worker, x, ReleaseOutcome::Committed(1))
        .unwrap();
    assert!(free(&table, 2, x), "X went to the timed-out waiter");
    table
        .release(t1.worker, p, ReleaseOutcome::Committed(1))
        .unwrap();
    assert!(free(&table, 2, p));
    assert_eq!(
        table.release(t2.worker, x, ReleaseOutcome::Aborted),
        Err(LockError::NotHeld)
    );
}

/// S2.2.4: a deadlock refusal answers `40P01` in PostgreSQL and `SQLITE_BUSY` in SQLite.
#[test]
fn s2_2_4_deadlock_refusal_codes() {
    assert!(matches!(
        LockError::Deadlock.postgres_error(),
        LimboError::Postgres {
            sqlstate: "40P01",
            ..
        }
    ));
    assert!(matches!(
        LockError::Deadlock.sqlite_error(),
        LimboError::Busy
    ));
}

/// Three waiters queue for X behind T0. Expect: each release hands X to the next waiter in
/// arrival order alone; each waiter learns the commit of the one before it.
#[test]
fn waiters_are_handed_the_row_in_arrival_order() {
    let table = table(5);
    let x = RowKey(9);
    granted(table.try_acquire(locker(0, 0), x).unwrap());
    let answers = std::thread::scope(|scope| {
        let table = &table;
        let mut waiting = Vec::new();
        for w in 1..=3_u32 {
            let (queued_tx, queued_rx) = mpsc::channel();
            waiting.push(scope.spawn(move || {
                let Attempt::Queued(queued) = table.try_acquire(locker(w, 0), x).unwrap() else {
                    panic!("X is held");
                };
                queued_tx.send(()).unwrap();
                let answer = queued.wait(guard());
                table
                    .release(w, x, ReleaseOutcome::Committed(u64::from(w)))
                    .unwrap();
                answer
            }));
            queued_rx.recv().unwrap();
        }
        table.release(0, x, ReleaseOutcome::Committed(0)).unwrap();
        waiting
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    for (i, answer) in answers.into_iter().enumerate() {
        let before = u64::try_from(i).unwrap();
        assert_eq!(
            answer,
            Ok(Acquired::AfterHolder(ReleaseOutcome::Committed(before)))
        );
    }
    assert!(free(&table, 4, x));
}

/// One worker holds rows A and B on one stripe (a table of one stripe) while T2 waits for A; the
/// worker gives back A, then B, committing. Expect: T2 is told of that commit, so `REPEATABLE
/// READ` refuses (`40001`) instead of applying over a row that changed.
#[test]
fn a_holder_of_two_rows_on_one_stripe_never_hides_its_commit() {
    let table = RowLockTable::new(2, 1, 1).unwrap();
    let (a, b) = (RowKey(1), RowKey(2));
    let t1 = locker(0, 1);
    granted(table.try_acquire(t1, a).unwrap());
    granted(table.try_acquire(t1, b).unwrap());
    let woke = wait_behind(&table, locker(1, 2), a, guard(), || {
        table.release(0, a, ReleaseOutcome::Committed(6)).unwrap();
        table.release(0, b, ReleaseOutcome::Committed(6)).unwrap();
    })
    .unwrap();
    assert_eq!(woke, Acquired::AfterHolder(ReleaseOutcome::Committed(6)));
    let action = eval_plan_qual_recheck(TxnPolicy::pg_repeatable_read(), woke, Some(&()), |_| true);
    assert_eq!(action, EpqAction::SerializationFailure);
}

/// Two rows on one stripe (a table of one stripe). Expect: the second waits for the first's
/// holder but is told its own row was free, so `REPEATABLE READ` applies instead of `40001`.
#[test]
fn rows_sharing_a_stripe_wait_but_never_fail() {
    let table = RowLockTable::new(2, 1, 1).unwrap();
    let (a, b) = (RowKey(1), RowKey(2));
    granted(table.try_acquire(locker(0, 1), a).unwrap());
    let woke = wait_behind(&table, locker(1, 2), b, guard(), || {
        table.release(0, a, ReleaseOutcome::Committed(8)).unwrap();
    })
    .unwrap();
    assert_eq!(woke, Acquired::Free);
    let action = eval_plan_qual_recheck(TxnPolicy::pg_repeatable_read(), woke, Some(&()), |_| true);
    assert_eq!(action, EpqAction::Apply);
}

/// A worker takes X twice. Expect: X stays held until both holds are given back.
#[test]
fn holds_count_until_each_is_given_back() {
    let table = table(2);
    let x = RowKey(5);
    granted(table.try_acquire(locker(0, 0), x).unwrap());
    granted(table.try_acquire(locker(0, 0), x).unwrap());
    table.release(0, x, ReleaseOutcome::Aborted).unwrap();
    assert!(!free(&table, 1, x));
    table.release(0, x, ReleaseOutcome::Aborted).unwrap();
    assert!(free(&table, 1, x));
}

/// A queued worker that never waits. Expect: dropping its place takes it out of the queue, so
/// the holder's release frees X.
#[test]
fn a_dropped_place_leaves_the_queue() {
    let table = table(3);
    let x = RowKey(5);
    granted(table.try_acquire(locker(0, 0), x).unwrap());
    let Attempt::Queued(queued) = table.try_acquire(locker(1, 0), x).unwrap() else {
        panic!("X is held");
    };
    drop(queued);
    table.release(0, x, ReleaseOutcome::Committed(1)).unwrap();
    assert!(free(&table, 2, x));
}

/// A queued worker asks for another held row before waiting. Expect: a typed refusal that leaves
/// its place in the first queue intact, so the holder's release still hands it the first row.
#[test]
fn a_queued_worker_asking_to_queue_again_is_refused() {
    let table = table(3);
    let (x, y) = (RowKey(5), RowKey(6));
    granted(table.try_acquire(locker(0, 0), x).unwrap());
    granted(table.try_acquire(locker(0, 0), y).unwrap());
    let Attempt::Queued(queued) = table.try_acquire(locker(1, 0), x).unwrap() else {
        panic!("X is held");
    };
    assert_eq!(
        table.try_acquire(locker(1, 0), y).err(),
        Some(LockError::AlreadyWaiting)
    );
    table.release(0, x, ReleaseOutcome::Committed(2)).unwrap();
    assert_eq!(
        queued.wait(guard()),
        Ok(Acquired::AfterHolder(ReleaseOutcome::Committed(2)))
    );
    table.release(0, y, ReleaseOutcome::Aborted).unwrap();
    table.release(1, x, ReleaseOutcome::Aborted).unwrap();
    assert!(free(&table, 2, x));
    assert!(free(&table, 2, y));
}

/// Expect: a worker outside the table and a release of an unheld row are typed refusals, and a
/// table of no workers is refused.
#[test]
fn misuse_is_refused_by_type() {
    let table = table(2);
    assert_eq!(
        table.try_acquire(locker(2, 0), RowKey(1)).err(),
        Some(LockError::UnknownWorker(2))
    );
    assert_eq!(
        table.release(0, RowKey(1), ReleaseOutcome::Aborted),
        Err(LockError::NotHeld)
    );
    assert!(matches!(
        RowLockTable::new(0, 8, 1),
        Err(LimboError::InvalidArgument(_))
    ));
}
