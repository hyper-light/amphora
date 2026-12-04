//! Phase 2 concurrency through the PostgreSQL frontend (`docs/CONCURRENCY_DESIGN.md` Items 2.1, 2.2,
//! 2.4): sessions' interleaved statements on one database, each waiting statement woken by its
//! holder's end alone (T-PG.14.1, T-PG.15.1). Every deadline is driven by the test, never a clock:
//! the listener arms `deadlock_timeout` and `lock_timeout`, here the test says when one passes.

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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{Database, Executor, SessionRole};
use amphora::postgres::extended::{Message, Values};
use amphora::postgres::session::{Copy, Flow, Statements, TxStatus};

#[derive(Default)]
struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// What a Query answered: each refusal's SQLSTATE, each command tag, each row's text cells.
#[derive(Debug, Default)]
struct Answer {
    sqlstates: Vec<String>,
    tags: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
}

fn answer(out: &[u8]) -> Answer {
    let mut found = Answer::default();
    let mut at = 0;
    while at < out.len() {
        let length = i32::from_be_bytes(out[at + 1..at + 5].try_into().unwrap());
        let end = at + 1 + usize::try_from(length).unwrap();
        let body = &out[at + 5..end];
        match out[at] {
            b'E' => {
                let code = body
                    .split(|b| *b == 0)
                    .find(|field| field.first() == Some(&b'C'))
                    .map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
                    .unwrap();
                found.sqlstates.push(code);
            }
            b'C' => {
                let tag = body.split(|b| *b == 0).next().unwrap();
                found.tags.push(String::from_utf8_lossy(tag).into_owned());
            }
            b'D' => {
                let columns = i16::from_be_bytes(body[..2].try_into().unwrap());
                let mut cell_at = 2;
                let mut row = Vec::new();
                for _ in 0..columns {
                    let len = i32::from_be_bytes(body[cell_at..cell_at + 4].try_into().unwrap());
                    cell_at += 4;
                    if len < 0 {
                        row.push(None);
                        continue;
                    }
                    let len = usize::try_from(len).unwrap();
                    row.push(Some(
                        String::from_utf8_lossy(&body[cell_at..cell_at + len]).into_owned(),
                    ));
                    cell_at += len;
                }
                found.rows.push(row);
            }
            _ => {}
        }
        at = end;
    }
    found
}

struct Session {
    executor: Executor,
    woken: Arc<Woken>,
    answered: Vec<u8>,
}

impl Session {
    /// Sends a statement that is answered without waiting.
    fn run(&mut self, sql: &str) -> Answer {
        let mut out = Vec::new();
        let flow = self.executor.simple_query(sql, &mut out).unwrap();
        assert_eq!(flow, Flow::Done, "{sql}");
        answer(&out)
    }

    /// Sends a statement that is answered without waiting or refusal.
    fn ok(&mut self, sql: &str) -> Answer {
        let answered = self.run(sql);
        assert!(answered.sqlstates.is_empty(), "{sql}: {answered:?}");
        answered
    }

    /// Sends a statement that waits for a row another session's open transaction holds, and
    /// registers its wait as the listener does.
    fn waits(&mut self, sql: &str) {
        let mut out = Vec::new();
        let flow = self.executor.simple_query(sql, &mut out).unwrap();
        assert_eq!(flow, Flow::Waiting, "{sql}: {:?}", answer(&out));
        self.answered = out;
        self.registers();
    }

    fn registers(&mut self) {
        let waker = Waker::from(Arc::clone(&self.woken));
        let mut context = Context::from_waker(&waker);
        assert_eq!(self.executor.poll_wait(&mut context), Poll::Pending);
    }

    fn was_woken(&self) -> bool {
        self.woken.0.swap(0, Ordering::SeqCst) > 0
    }

    /// Goes on after its wake: answered, or waiting again (registered) for the row's next holder.
    fn goes_on(&mut self) -> (Flow, Answer) {
        let mut context = Context::from_waker(Waker::noop());
        assert_eq!(self.executor.poll_wait(&mut context), Poll::Ready(()));
        let mut out = std::mem::take(&mut self.answered);
        let flow = self.executor.resume(&mut out).unwrap();
        if flow == Flow::Waiting {
            self.answered = out;
            self.registers();
            return (flow, Answer::default());
        }
        (flow, answer(&out))
    }

    /// Ends a wait by the test's word that its deadline passed.
    fn times_out(&mut self) -> Answer {
        assert!(!self.executor.check_deadlock());
        self.executor.lock_timed_out();
        let mut out = std::mem::take(&mut self.answered);
        assert_eq!(self.executor.resume(&mut out).unwrap(), Flow::Done);
        answer(&out)
    }
}

fn sessions(dir: &tempfile::TempDir, count: i32) -> Vec<Session> {
    let path = dir.path().join("postgres.db");
    let database = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let role = SessionRole {
        name: "ada",
        superuser: true,
    };
    (0..count)
        .map(|n| Session {
            executor: database.session(role, "UTC", 2000 + n).unwrap(),
            woken: Arc::new(Woken::default()),
            answered: Vec::new(),
        })
        .collect()
}

fn cell(answer: &Answer) -> String {
    assert_eq!(answer.rows.len(), 1, "{answer:?}");
    answer.rows[0][0].clone().unwrap()
}

/// S2.2 / T-PG.15.1: sixteen READ COMMITTED sessions increment one row at once. Each waits for
/// the row's holder, is woken by its commit alone, and re-runs on the committed version: no
/// session is refused `40001`, and every increment is kept.
#[test]
fn s2_2_read_committed_hot_row_storm_refuses_none_and_keeps_every_increment() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 17);
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok("insert into acct(id, balance) values (1, 0)");
    for session in &mut s[1..=16] {
        session.ok("begin isolation level read committed");
    }
    let increment = "update acct set balance = balance + 1 where id = 1";
    assert_eq!(s[1].run(increment).tags, ["UPDATE 1"]);
    for session in &mut s[2..=16] {
        session.waits(increment);
    }
    let mut refused = Vec::new();
    let mut holder = 1;
    let mut waiting: Vec<usize> = (2..=16).collect();
    let mut commits = 0;
    loop {
        let ended = s[holder].run("commit");
        refused.extend(ended.sqlstates);
        commits += 1;
        if waiting.is_empty() {
            break;
        }
        let mut next = None;
        let mut still = Vec::new();
        for n in waiting {
            if !s[n].was_woken() {
                still.push(n);
                continue;
            }
            let (flow, answered) = s[n].goes_on();
            refused.extend(answered.sqlstates.iter().cloned());
            match flow {
                Flow::Done => {
                    assert_eq!(answered.tags, ["UPDATE 1"]);
                    assert!(next.replace(n).is_none(), "two sessions took one row");
                }
                Flow::Waiting => still.push(n),
                other => panic!("session {n} went on as {other:?}"),
            }
        }
        holder = next.expect("the holder's commit hands the row to one waiter");
        waiting = still;
    }
    assert_eq!(commits, 16);
    assert!(refused.is_empty(), "refused: {refused:?}");
    let total = s[0].run("select balance from acct where id = 1");
    assert_eq!(cell(&total), "16");
}

/// S2.2.3 / T-PG.15.1: a READ COMMITTED statement that waited re-evaluates its `WHERE` on the
/// version its holder committed: still matching, it changes that version; no longer matching
/// (`balance >= 100` became false), it changes nothing and is not refused.
#[test]
fn s2_2_3_read_committed_recheck_applies_or_skips_on_the_committed_version() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok("insert into acct(id, balance) values (1, 150)");
    let debit = "update acct set balance = balance - 100 where id = 1 and balance >= 100";

    s[1].run("begin isolation level read committed");
    s[2].run("begin isolation level read committed");
    assert_eq!(
        s[1].run("update acct set balance = balance - 30 where id = 1")
            .tags,
        ["UPDATE 1"]
    );
    s[2].waits(debit);
    s[1].run("commit");
    assert!(s[2].was_woken());
    let (flow, matched) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(matched.sqlstates.is_empty(), "{matched:?}");
    assert_eq!(matched.tags, ["UPDATE 1"]);
    s[2].run("commit");
    assert_eq!(
        cell(&s[0].run("select balance from acct where id = 1")),
        "20"
    );

    s[0].run("update acct set balance = 150 where id = 1");
    s[1].run("begin isolation level read committed");
    s[2].run("begin isolation level read committed");
    assert_eq!(
        s[1].run("update acct set balance = balance - 60 where id = 1")
            .tags,
        ["UPDATE 1"]
    );
    s[2].waits(debit);
    s[1].run("commit");
    assert!(s[2].was_woken());
    let (flow, flipped) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(flipped.sqlstates.is_empty(), "{flipped:?}");
    assert_eq!(flipped.tags, ["UPDATE 0"]);
    assert_eq!(s[2].executor.status(), TxStatus::InTransaction);
    s[2].run("commit");
    assert_eq!(
        cell(&s[0].run("select balance from acct where id = 1")),
        "90"
    );
}

/// S2.2.1 / S2.2.2 / T-PG.14.1: a REPEATABLE READ statement waits for the row's holder; the
/// holder's commit refuses it `40001`, its rollback lets it change the row.
#[test]
fn s2_2_1_and_2_repeatable_read_waits_then_fails_on_commit_and_goes_on_after_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok("insert into acct(id, balance) values (1, 100)");
    let credit = "update acct set balance = balance + 10 where id = 1";

    s[1].run("begin isolation level repeatable read");
    s[2].run("begin isolation level repeatable read");
    s[1].run("update acct set balance = balance + 1 where id = 1");
    s[2].waits(credit);
    s[1].run("commit");
    assert!(s[2].was_woken());
    let (flow, refused) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert_eq!(refused.sqlstates, ["40001"]);
    assert_eq!(s[2].executor.status(), TxStatus::Failed);
    s[2].run("rollback");
    assert_eq!(
        cell(&s[0].run("select balance from acct where id = 1")),
        "101"
    );

    s[1].run("begin isolation level repeatable read");
    s[2].run("begin isolation level repeatable read");
    s[1].run("update acct set balance = balance + 1 where id = 1");
    s[2].waits(credit);
    s[1].run("rollback");
    assert!(s[2].was_woken());
    let (flow, went_on) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(went_on.sqlstates.is_empty(), "{went_on:?}");
    assert_eq!(went_on.tags, ["UPDATE 1"]);
    assert!(s[2].run("commit").sqlstates.is_empty());
    assert_eq!(
        cell(&s[0].run("select balance from acct where id = 1")),
        "111"
    );
}

/// S2.2.5 / T-PG.15.3: `SET lock_timeout = '50ms'` bounds a wait; once it passes the statement is
/// refused `55P03`, and the holder's row is untouched by it.
#[test]
fn s2_2_5_lock_timeout_refuses_55p03() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok("insert into acct(id, balance) values (1, 100)");
    s[1].run("begin");
    s[1].run("update acct set balance = 0 where id = 1");
    assert!(s[2].run("set lock_timeout = '50ms'").sqlstates.is_empty());
    s[2].run("begin");
    s[2].waits("update acct set balance = 1 where id = 1");
    let limits = s[2].executor.wait_limits();
    assert_eq!(limits.lock, Some(Duration::from_millis(50)));
    let refused = s[2].times_out();
    assert_eq!(refused.sqlstates, ["55P03"]);
    assert_eq!(s[2].executor.status(), TxStatus::Failed);
    s[2].run("rollback");
    s[1].run("commit");
    assert_eq!(
        cell(&s[0].run("select balance from acct where id = 1")),
        "0"
    );
}

/// S2.2.4 / T-PG.15.1: two sessions take rows in opposite orders; the one whose deadlock check
/// finds the ring (here the younger, whose wait closed it) is refused `40P01`, which ends its
/// transaction's hold, and the other goes on and commits.
#[test]
fn s2_2_4_ab_ba_deadlock_refuses_40p01_and_the_survivor_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok("insert into acct(id, balance) values (1, 100)");
    s[0].ok("insert into acct(id, balance) values (2, 100)");
    s[1].run("begin");
    s[2].run("begin");
    s[1].run("update acct set balance = balance - 10 where id = 1");
    s[2].run("update acct set balance = balance - 20 where id = 2");
    s[1].waits("update acct set balance = balance + 10 where id = 2");
    s[2].waits("update acct set balance = balance + 20 where id = 1");
    assert!(s[2].executor.check_deadlock());
    let mut out = std::mem::take(&mut s[2].answered);
    assert_eq!(s[2].executor.resume(&mut out).unwrap(), Flow::Done);
    assert_eq!(answer(&out).sqlstates, ["40P01"]);
    assert_eq!(s[2].executor.status(), TxStatus::Failed);
    s[2].run("rollback");
    assert!(s[1].was_woken());
    let (flow, survived) = s[1].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(survived.sqlstates.is_empty(), "{survived:?}");
    assert_eq!(survived.tags, ["UPDATE 1"]);
    assert!(s[1].run("commit").sqlstates.is_empty());
    assert_eq!(
        cell(&s[0].ok("select balance from acct where id = 1")),
        "90"
    );
    assert_eq!(
        cell(&s[0].ok("select balance from acct where id = 2")),
        "110"
    );
}

/// S2.4.1: two SERIALIZABLE doctors each see both on call and each takes themself off; one
/// commits, the other is refused `40001`, and a doctor stays on call.
#[test]
fn s2_4_1_serializable_write_skew_refuses_one_doctor_40001() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table doctors(doctor char(8) not null, on_call int not null)");
    s[0].ok("alter table doctors add primary key (doctor)");
    s[0].ok("insert into doctors(doctor, on_call) values ('alice', 1)");
    s[0].ok("insert into doctors(doctor, on_call) values ('bob', 1)");
    let count = "select count(*) from doctors where on_call = 1";
    s[1].run("begin isolation level serializable");
    s[2].run("begin isolation level serializable");
    assert_eq!(cell(&s[1].run(count)), "2");
    assert_eq!(cell(&s[2].run(count)), "2");
    let mut refused = Vec::new();
    refused.extend(
        s[1].run("update doctors set on_call = 0 where doctor = 'alice'")
            .sqlstates,
    );
    refused.extend(
        s[2].run("update doctors set on_call = 0 where doctor = 'bob'")
            .sqlstates,
    );
    refused.extend(s[1].run("commit").sqlstates);
    let second = s[2].run("commit");
    refused.extend(second.sqlstates);
    assert_eq!(refused, ["40001"]);
    assert_eq!(cell(&s[0].run(count)), "1");
}

/// S2.4.1 over seeded interleavings: four SERIALIZABLE doctors each begin, read how many are on
/// call, take themselves off if they saw two or more, and commit, their steps interleaved in an
/// order drawn from a fixed seed. Expect in every interleaving: a doctor still on call, exactly
/// the committed doctors taken off, and `40001` the only refusal; and, across the rounds, some
/// doctor taken off and some refused (so the check is not vacuous).
#[test]
fn s2_4_1_seeded_interleavings_keep_a_doctor_on_call() {
    const DOCTORS: usize = 4;
    const ROUNDS: usize = 24;
    let count = "select count(*) from doctors where on_call = 1";
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let (mut taken_off, mut refusals) = (0, 0);
    for round in 0..ROUNDS {
        let dir = tempfile::tempdir().unwrap();
        let mut s = sessions(&dir, i32::try_from(DOCTORS + 1).unwrap());
        s[0].ok("create table doctors(doctor int not null, on_call int not null)");
        s[0].ok("alter table doctors add primary key (doctor)");
        for doctor in 1..=DOCTORS {
            s[0].ok(&format!(
                "insert into doctors(doctor, on_call) values ({doctor}, 1)"
            ));
        }
        let mut step = [0u8; DOCTORS];
        let mut saw = [0usize; DOCTORS];
        let mut changed = [false; DOCTORS];
        let mut refused = [false; DOCTORS];
        let mut committed_off = 0;
        while step.iter().any(|&n| n < 4) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let live: Vec<usize> = (0..DOCTORS).filter(|&d| step[d] < 4).collect();
            let d = live[usize::try_from(seed % live.len() as u64).unwrap()];
            let session = &mut s[d + 1];
            let answered = match step[d] {
                0 => session.run("begin isolation level serializable"),
                1 => {
                    let answered = session.run(count);
                    if answered.sqlstates.is_empty() {
                        saw[d] = cell(&answered).parse().unwrap();
                    }
                    answered
                }
                2 if saw[d] >= 2 => {
                    changed[d] = true;
                    session.run(&format!(
                        "update doctors set on_call = 0 where doctor = {}",
                        d + 1
                    ))
                }
                2 => Answer::default(),
                _ => {
                    let answered = session.run("commit");
                    if changed[d] && !refused[d] && answered.sqlstates.is_empty() {
                        assert_eq!(answered.tags, ["COMMIT"], "round {round}");
                        committed_off += 1;
                    }
                    answered
                }
            };
            for state in &answered.sqlstates {
                assert_eq!(state, "40001", "round {round}: doctor {}", d + 1);
                refused[d] = true;
            }
            step[d] += 1;
        }
        let on_call: usize = cell(&s[0].ok(count)).parse().unwrap();
        assert!(on_call >= 1, "round {round}: no doctor on call");
        assert_eq!(on_call, DOCTORS - committed_off, "round {round}");
        taken_off += committed_off;
        refusals += refused.iter().filter(|&&r| r).count();
    }
    assert!(taken_off > 0 && refusals > 0, "{taken_off} {refusals}");
}

/// Commits the open transaction of `session`, expecting PostgreSQL's `COMMIT` and no refusal.
fn commits(session: &mut Session) {
    let done = session.run("commit");
    assert!(done.sqlstates.is_empty(), "{done:?}");
    assert_eq!(done.tags, ["COMMIT"]);
}

/// The deposit report's tables (Fekete, O'Neil, O'Neil, SIGMOD Record 33(3), 2004): the batch
/// receipts are filed under, and the receipts.
fn deposit_tables(s: &mut [Session]) {
    s[0].ok("create table control(id int not null, batch int not null)");
    s[0].ok("alter table control add primary key (id)");
    s[0].ok("insert into control(id, batch) values (1, 1)");
    s[0].ok("create table receipts(id int not null, batch int not null, amount int not null)");
    s[0].ok("alter table receipts add primary key (id)");
}

/// S2.4.2: T1 reads table `a`, T2 changes that row and commits, then T1 changes table `b` alone:
/// one read-write antidependency (T1 -> T2) and no dangerous structure, which PostgreSQL 19 commits
/// both sides of (Ports & Grittner, PVLDB 5(12) 2012, section 3).
#[test]
fn s2_4_2_serializable_benign_single_antidependency_commits_both() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table a(id int not null, v int not null)");
    s[0].ok("alter table a add primary key (id)");
    s[0].ok("insert into a(id, v) values (1, 10)");
    s[0].ok("create table b(id int not null, v int not null)");
    s[0].ok("alter table b add primary key (id)");
    s[0].ok("insert into b(id, v) values (1, 20)");
    s[1].ok("begin isolation level serializable");
    s[2].ok("begin isolation level serializable");
    assert_eq!(cell(&s[1].ok("select v from a where id = 1")), "10");
    assert_eq!(
        s[2].ok("update a set v = 11 where id = 1").tags,
        ["UPDATE 1"]
    );
    commits(&mut s[2]);
    assert_eq!(
        s[1].ok("update b set v = 21 where id = 1").tags,
        ["UPDATE 1"]
    );
    commits(&mut s[1]);
    assert_eq!(cell(&s[0].ok("select v from a where id = 1")), "11");
    assert_eq!(cell(&s[0].ok("select v from b where id = 1")), "21");
}

/// S2.4.3: the read-only anomaly (Fekete, O'Neil, O'Neil 2004): T1 files a receipt under the batch
/// it read; T2 closes that batch and commits; read-only T3 then sees the batch closed but not T1's
/// receipt in it. T3 -> T1 -> T2 with T2 committed before T3's snapshot is a dangerous structure,
/// and PostgreSQL 19 refuses the pivot T1 alone, `40001` at its commit (`predicate.c`,
/// `OnConflict_CheckForSerializationFailure` dooms the writer the read-only reader conflicts out to).
#[test]
fn s2_4_3_serializable_read_only_anomaly_refuses_the_pivot_40001() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 4);
    deposit_tables(&mut s);
    s[1].ok("begin isolation level serializable");
    assert_eq!(
        cell(&s[1].ok("select batch from control where id = 1")),
        "1"
    );
    s[1].ok("insert into receipts(id, batch, amount) values (1, 1, 100)");
    s[2].ok("begin isolation level serializable");
    assert_eq!(
        s[2].ok("update control set batch = 2 where id = 1").tags,
        ["UPDATE 1"]
    );
    commits(&mut s[2]);
    s[3].ok("begin isolation level serializable read only");
    assert_eq!(
        cell(&s[3].ok("select batch from control where id = 1")),
        "2"
    );
    let filed = "select count(*) from receipts where batch = 1";
    assert_eq!(cell(&s[3].ok(filed)), "0");
    commits(&mut s[3]);
    assert_eq!(s[1].run("commit").sqlstates, ["40001"]);
    assert_eq!(cell(&s[0].ok(filed)), "0");
}

/// S2.4.3, its safe twin: read-only T3 takes its snapshot before T2 closes the batch, so it is
/// serialized first (T3, T1, T2) and no anomaly is possible: PostgreSQL 19 commits all three (a
/// read-only `in` completes a dangerous structure only where its `out` committed before the `in`'s
/// snapshot: Ports & Grittner, PVLDB 5(12) 2012, section 4.1; `predicate.c`,
/// `OnConflict_CheckForSerializationFailure`).
#[test]
fn s2_4_3_serializable_read_only_reader_before_the_out_commits_all_three() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 4);
    deposit_tables(&mut s);
    s[1].ok("begin isolation level serializable");
    assert_eq!(
        cell(&s[1].ok("select batch from control where id = 1")),
        "1"
    );
    s[1].ok("insert into receipts(id, batch, amount) values (1, 1, 100)");
    s[3].ok("begin isolation level serializable read only");
    assert_eq!(
        cell(&s[3].ok("select batch from control where id = 1")),
        "1"
    );
    s[2].ok("begin isolation level serializable");
    assert_eq!(
        s[2].ok("update control set batch = 2 where id = 1").tags,
        ["UPDATE 1"]
    );
    commits(&mut s[2]);
    let filed = "select count(*) from receipts where batch = 1";
    assert_eq!(cell(&s[3].ok(filed)), "0");
    commits(&mut s[3]);
    commits(&mut s[1]);
    assert_eq!(cell(&s[0].ok(filed)), "1");
    assert_eq!(
        cell(&s[0].ok("select batch from control where id = 1")),
        "2"
    );
}

/// Item 2.1: `default_transaction_isolation` is the level a transaction that names none begins at:
/// set to REPEATABLE READ, a plain `BEGIN` waits for a row's holder and is refused `40001` by its
/// commit; a value 19 doesn't name is refused `22023`; a `SET` in a block that rolls back is undone,
/// and `RESET` brings back READ COMMITTED, whose recheck changes the committed version.
#[test]
fn item_2_1_default_transaction_isolation_is_the_level_a_begin_takes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok("insert into acct(id, balance) values (1, 100)");
    let shown = |session: &mut Session, name: &str| cell(&session.ok(&format!("show {name}")));
    assert_eq!(
        shown(&mut s[2], "default_transaction_isolation"),
        "read committed"
    );

    assert_eq!(
        s[2].run("set default_transaction_isolation = 'snapshot'")
            .sqlstates,
        ["22023"]
    );
    s[2].ok("set default_transaction_isolation = 'Repeatable Read'");
    assert_eq!(
        shown(&mut s[2], "default_transaction_isolation"),
        "repeatable read"
    );
    assert_eq!(shown(&mut s[2], "transaction_isolation"), "repeatable read");
    s[1].ok("begin");
    s[2].ok("begin");
    assert_eq!(shown(&mut s[2], "transaction_isolation"), "repeatable read");
    s[1].ok("update acct set balance = balance + 1 where id = 1");
    s[2].waits("update acct set balance = balance + 10 where id = 1");
    s[1].ok("commit");
    assert!(s[2].was_woken());
    let (flow, refused) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert_eq!(refused.sqlstates, ["40001"]);
    s[2].run("rollback");

    s[2].ok("begin");
    s[2].ok("set default_transaction_isolation = 'serializable'");
    s[2].ok("rollback");
    assert_eq!(
        shown(&mut s[2], "default_transaction_isolation"),
        "repeatable read"
    );

    s[2].ok("reset default_transaction_isolation");
    assert_eq!(shown(&mut s[2], "transaction_isolation"), "read committed");
    s[1].ok("begin");
    s[2].ok("begin");
    s[1].ok("update acct set balance = balance + 1 where id = 1");
    s[2].waits("update acct set balance = balance + 10 where id = 1");
    s[1].ok("commit");
    assert!(s[2].was_woken());
    let (flow, rechecked) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(rechecked.sqlstates.is_empty(), "{rechecked:?}");
    assert_eq!(rechecked.tags, ["UPDATE 1"]);
    s[2].ok("commit");
    assert_eq!(
        cell(&s[0].ok("select balance from acct where id = 1")),
        "112"
    );
}

fn acct(s: &mut [Session], balance: i32) {
    s[0].ok("create table acct(id int not null, balance int not null)");
    s[0].ok("alter table acct add primary key (id)");
    s[0].ok(&format!(
        "insert into acct(id, balance) values (1, {balance})"
    ));
}

/// CC-2.INT-PARSER / Item 2.1: `BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE` begins a
/// transaction of those modes, which reads, and refuses every change `25006` (INSERT, UPDATE,
/// CREATE TABLE, SELECT FOR UPDATE), each refusal failing the block and changing nothing; `SET
/// TRANSACTION READ ONLY` makes a READ WRITE one so, READ WRITE after a query of a READ ONLY one is
/// refused `25001`, and the next transaction is READ WRITE again.
#[test]
fn cc_2_int_parser_read_only_transaction_reads_and_refuses_every_change_25006() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 2);
    acct(&mut s, 100);
    let shown = |session: &mut Session, name: &str| cell(&session.ok(&format!("show {name}")));
    assert_eq!(shown(&mut s[1], "transaction_read_only"), "off");

    assert_eq!(
        s[1].ok("begin isolation level serializable, read only, deferrable")
            .tags,
        ["BEGIN"]
    );
    assert_eq!(shown(&mut s[1], "transaction_isolation"), "serializable");
    assert_eq!(shown(&mut s[1], "transaction_read_only"), "on");
    assert_eq!(shown(&mut s[1], "transaction_deferrable"), "on");
    assert_eq!(
        cell(&s[1].ok("select balance from acct where id = 1")),
        "100"
    );
    for change in [
        "insert into acct(id, balance) values (2, 5)",
        "update acct set balance = 0 where id = 1",
        "create table other(id int not null)",
        "select balance from acct where id = 1 for update",
        "select balance from acct where id = 1 for key share",
    ] {
        assert_eq!(s[1].run(change).sqlstates, ["25006"], "{change}");
        assert_eq!(s[1].executor.status(), TxStatus::Failed, "{change}");
        s[1].ok("rollback");
        s[1].ok("begin read only");
    }
    s[1].ok("rollback");
    assert_eq!(shown(&mut s[1], "transaction_read_only"), "off");

    s[1].ok("begin");
    s[1].ok("set transaction read only");
    assert_eq!(
        s[1].run("insert into acct(id, balance) values (3, 5)")
            .sqlstates,
        ["25006"]
    );
    s[1].ok("rollback");

    s[1].ok("start transaction read only");
    s[1].ok("select balance from acct where id = 1");
    assert_eq!(s[1].run("set transaction read write").sqlstates, ["25001"]);
    s[1].ok("rollback");

    s[1].ok("start transaction read only");
    s[1].ok("set transaction read write");
    s[1].ok("insert into acct(id, balance) values (4, 5)");
    s[1].ok("commit");
    s[1].ok("begin read write, not deferrable");
    assert_eq!(shown(&mut s[1], "transaction_deferrable"), "off");
    s[1].ok("update acct set balance = balance + 1 where id = 1");
    s[1].ok("commit");
    let rows = s[0].ok("select id, balance from acct order by id");
    assert_eq!(
        rows.rows,
        [
            [Some("1".to_owned()), Some("101".to_owned())],
            [Some("4".to_owned()), Some("5".to_owned())]
        ]
    );
}

/// CC-2.INT-PARSER / Item 2.2: `SELECT ... FOR UPDATE` takes the row: another session's `FOR
/// UPDATE` of it waits, woken by the holder's end alone. Under READ COMMITTED it then locks and
/// gives the version the holder committed; under REPEATABLE READ the holder's commit refuses it
/// `40001` and the holder's rollback lets it lock the row as it was.
#[test]
fn cc_2_int_parser_select_for_update_waits_then_rc_sees_the_commit_and_rr_fails_40001() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 4);
    acct(&mut s, 100);
    let lock = "select balance from acct where id = 1 for update";

    s[1].ok("begin");
    assert_eq!(cell(&s[1].ok(lock)), "100");
    s[2].ok("begin isolation level read committed");
    s[2].waits(lock);
    s[1].ok("update acct set balance = 150 where id = 1");
    assert!(!s[2].was_woken());
    s[1].ok("commit");
    assert!(s[2].was_woken());
    let (flow, locked) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(locked.sqlstates.is_empty(), "{locked:?}");
    assert_eq!(locked.rows, [[Some("150".to_owned())]]);
    assert_eq!(locked.tags, ["SELECT 1"]);
    s[3].waits("update acct set balance = 0 where id = 1");
    s[2].ok("update acct set balance = balance + 1 where id = 1");
    s[2].ok("commit");
    assert!(s[3].was_woken());
    let (flow, updated) = s[3].goes_on();
    assert_eq!(flow, Flow::Done);
    assert_eq!(updated.tags, ["UPDATE 1"]);
    assert_eq!(cell(&s[0].ok("select balance from acct where id = 1")), "0");

    s[1].ok("begin");
    s[1].ok(lock);
    s[1].ok("update acct set balance = 200 where id = 1");
    s[2].ok("begin isolation level repeatable read");
    s[2].waits(lock);
    s[1].ok("commit");
    assert!(s[2].was_woken());
    let (flow, refused) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert_eq!(refused.sqlstates, ["40001"]);
    assert_eq!(s[2].executor.status(), TxStatus::Failed);
    s[2].ok("rollback");

    s[1].ok("begin");
    s[1].ok(lock);
    s[1].ok("update acct set balance = 300 where id = 1");
    s[2].ok("begin isolation level serializable");
    s[2].waits(lock);
    s[1].ok("rollback");
    assert!(s[2].was_woken());
    let (flow, locked) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(locked.sqlstates.is_empty(), "{locked:?}");
    assert_eq!(locked.rows, [[Some("200".to_owned())]]);
    s[2].ok("commit");
    assert_eq!(
        cell(&s[0].ok("select balance from acct where id = 1")),
        "200"
    );
}

/// CC-2.INT-PARSER / Item 2.2: `FOR UPDATE NOWAIT` of a row another open transaction holds is
/// refused `55P03` at once, in a block (failing it) and out of one; once the holder has ended the
/// same statement locks the row.
#[test]
fn cc_2_int_parser_for_update_nowait_refuses_55p03_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 4);
    acct(&mut s, 100);
    let nowait = "select balance from acct where id = 1 for update nowait";
    s[1].ok("begin");
    s[1].ok("select balance from acct where id = 1 for no key update");
    s[2].ok("begin");
    assert_eq!(s[2].run(nowait).sqlstates, ["55P03"]);
    assert_eq!(s[2].executor.status(), TxStatus::Failed);
    s[2].ok("rollback");
    assert_eq!(s[3].run(nowait).sqlstates, ["55P03"]);
    assert_eq!(s[3].executor.status(), TxStatus::Idle);
    assert_eq!(
        s[3].run("select balance from acct where id = 1 for update of nope")
            .sqlstates,
        ["42P01"]
    );
    assert_eq!(
        s[3].run("select count(*) from acct for update").sqlstates,
        ["0A000"]
    );
    s[1].ok("commit");
    s[2].ok("begin");
    assert_eq!(cell(&s[2].ok(nowait)), "100");
    assert_eq!(s[3].run(nowait).sqlstates, ["55P03"]);
    s[2].ok("commit");
    assert_eq!(cell(&s[3].ok(nowait)), "100");
}

/// CC-2.INT-PARSER / Item 2.2: eight sessions claim tasks from a sixteen-row queue with `ORDER BY
/// id LIMIT 1 FOR UPDATE SKIP LOCKED`: none waits, each claims the first task no other open
/// transaction holds, so the sixteen are claimed once each over two rounds and a third finds none.
#[test]
fn cc_2_int_parser_skip_locked_queue_claims_every_task_once_without_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 9);
    s[0].ok("create table tasks(id int not null, worker int not null)");
    s[0].ok("alter table tasks add primary key (id)");
    for id in 1..=16 {
        s[0].ok(&format!("insert into tasks(id, worker) values ({id}, 0)"));
    }
    let claim = "select id from tasks where worker = 0 order by id limit 1 for update skip locked";
    let mut claimed = Vec::new();
    for round in 0..3 {
        let mut this_round = Vec::new();
        for (n, session) in s.iter_mut().enumerate().skip(1) {
            session.ok("begin");
            let answer = session.ok(claim);
            if round == 2 {
                assert_eq!(answer.tags, ["SELECT 0"], "session {n}");
                continue;
            }
            let id: i32 = cell(&answer).parse().unwrap();
            this_round.push(id);
            session.ok(&format!("update tasks set worker = {n} where id = {id}"));
        }
        for session in &mut s[1..] {
            session.ok("commit");
        }
        let expected: Vec<i32> = (1..=8).map(|n| round * 8 + n).collect();
        if round < 2 {
            assert_eq!(this_round, expected, "round {round}");
        }
        claimed.extend(this_round);
    }
    assert_eq!(claimed, (1..=16).collect::<Vec<_>>());
    assert_eq!(
        cell(&s[0].ok("select count(*) from tasks where worker = 0")),
        "0"
    );
}

/// CC-2.INT-PARSER / Item 2.2: a row taken `FOR SHARE` keeps a writer waiting until the sharer
/// ends; the writer then changes it.
#[test]
fn cc_2_int_parser_for_share_holds_a_writer_until_its_transaction_ends() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    acct(&mut s, 100);
    s[1].ok("begin");
    assert_eq!(
        cell(&s[1].ok("select balance from acct where id = 1 for share")),
        "100"
    );
    s[2].ok("begin");
    s[2].waits("update acct set balance = 7 where id = 1");
    s[1].ok("commit");
    assert!(s[2].was_woken());
    let (flow, updated) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert_eq!(updated.tags, ["UPDATE 1"]);
    s[2].ok("commit");
    assert_eq!(cell(&s[0].ok("select balance from acct where id = 1")), "7");
}

/// CC-2.INT-PARSER / Item 2.2: a row SKIP LOCKED passes by leaves the transaction whole: whether
/// the WHERE names the held row alone (nothing locked) or the next row is locked in its place, the
/// transaction's later changes commit, and what it changed is kept.
#[test]
fn cc_2_int_parser_skip_locked_passing_a_held_row_leaves_the_transaction_to_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    acct(&mut s, 100);
    s[0].ok("insert into acct(id, balance) values (2, 100)");
    s[1].ok("begin");
    s[1].ok("select balance from acct where id = 1 for update");

    s[2].ok("begin");
    let none = s[2].ok("select balance from acct where id = 1 for update skip locked");
    assert_eq!(none.tags, ["SELECT 0"]);
    s[2].ok("update acct set balance = 5 where id = 2");
    assert!(s[2].run("commit").sqlstates.is_empty());

    s[2].ok("begin");
    let next = s[2].ok("select id, balance from acct order by id limit 1 for update skip locked");
    assert_eq!(next.rows, [[Some("2".to_owned()), Some("5".to_owned())]]);
    s[2].ok("update acct set balance = 6 where id = 2");
    assert!(s[2].run("commit").sqlstates.is_empty());
    s[1].ok("commit");
    let rows = s[0].ok("select id, balance from acct order by id");
    assert_eq!(
        rows.rows,
        [
            [Some("1".to_owned()), Some("100".to_owned())],
            [Some("2".to_owned()), Some("6".to_owned())]
        ]
    );
}

struct FixedLimit(u64);

impl Readings for FixedLimit {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: Some(0),
        }
    }
}

/// CC-2.INT-PARSER / Item 2.2 / CLAUDE.md §2: `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` over a
/// large table steps candidates row-by-row instead of buffering the entire table before applying
/// `LIMIT`, and charges buffered locked rows to the session's `Use::Sessions` budget.
#[test]
fn cc_2_int_parser_for_update_skip_locked_limit_streams_and_honors_memory_budget() {
    const TOTAL_ROWS: usize = 256;
    const PAYLOAD_BYTES: usize = 2048;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postgres.db");
    let database = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let role = SessionRole {
        name: "ada",
        superuser: true,
    };
    let make_session = |pid: i32, budget: Option<Arc<Budget>>| {
        let mut executor = database.session(role, "UTC", pid).unwrap();
        if let Some(budget) = budget {
            executor = executor.charged_to(budget);
        }
        Session {
            executor,
            woken: Arc::new(Woken::default()),
            answered: Vec::new(),
        }
    };

    let mut admin = make_session(3000, None);
    let mut holder = make_session(3001, None);
    let mut probe = make_session(3002, None);

    admin.ok("create table jobs(id int not null, worker int not null, payload text not null)");
    admin.ok("alter table jobs add primary key (id)");
    let payload = "x".repeat(PAYLOAD_BYTES);
    admin.ok("begin");
    for id in 1..=TOTAL_ROWS {
        admin.ok(&format!(
            "insert into jobs(id, worker, payload) values ({id}, 0, '{payload}')"
        ));
    }
    admin.ok("commit");

    // Hold rows 1 and 2 in another open transaction so SKIP LOCKED must advance past them.
    holder.ok("begin");
    let held = holder.ok("select id from jobs where id <= 2 order by id for update");
    assert_eq!(held.tags, ["SELECT 2"]);

    // 1. A tight session budget that fits 1 locked row (~2.2 KiB) but not 2 rows (~4.4 KiB) or the
    //    entire 256-row table (~524 KiB): LIMIT 1 succeeds, while LIMIT 2 and unbounded FOR UPDATE
    //    refuse 53200 (OUT_OF_MEMORY) with zero leaked Use::Sessions charges.
    let one_row_budget = Budget::new(Box::new(FixedLimit(3072)));
    let mut worker = make_session(3003, Some(Arc::clone(&one_row_budget)));

    worker.ok("begin");
    let unbounded = worker
        .run("select id, payload from jobs where worker = 0 order by id for update skip locked");
    assert_eq!(unbounded.sqlstates, ["53200"]);
    assert_eq!(worker.executor.status(), TxStatus::Failed);
    assert_eq!(one_row_budget.held(Use::Sessions), 0);
    worker.ok("rollback");

    worker.ok("begin");
    let two_rows = worker.run(
        "select id, payload from jobs where worker = 0 order by id limit 2 for update skip locked",
    );
    assert_eq!(two_rows.sqlstates, ["53200"]);
    assert_eq!(worker.executor.status(), TxStatus::Failed);
    assert_eq!(one_row_budget.held(Use::Sessions), 0);
    worker.ok("rollback");

    // 2. LIMIT 1 SKIP LOCKED with a poison predicate at row 100 (`1000 / (id - 100)`): verify the
    //    control scan fails 22012 when reaching row 100, then prove stepping row-by-row stops
    //    immediately after locking row 3, never scanning row 100, and fits in the 3 KiB budget
    //    with zero leaked charge.
    assert_eq!(
        probe
            .run("select id from jobs where worker = 0 and 1000 / (id - 100) <> 0")
            .sqlstates,
        ["22012"]
    );
    worker.ok("begin");
    let claimed = worker.ok(
        "select id, payload from jobs where worker = 0 and 1000 / (id - 100) <> 0 limit 1 for update skip locked",
    );
    assert_eq!(claimed.tags, ["SELECT 1"]);
    assert_eq!(claimed.rows.len(), 1);
    assert_eq!(claimed.rows[0][0].as_deref(), Some("3"));
    assert_eq!(
        claimed.rows[0][1].as_deref().map(str::len),
        Some(PAYLOAD_BYTES)
    );
    assert_eq!(one_row_budget.held(Use::Sessions), 0);
    // Row 3 is genuinely locked; row 4 was never locked.
    assert_eq!(
        probe
            .run("select id from jobs where id = 3 for update nowait")
            .sqlstates,
        ["55P03"]
    );
    assert_eq!(
        cell(&probe.ok("select id from jobs where id = 4 for update nowait")),
        "4"
    );
    worker.ok("commit");

    // 3. Multi-row streaming (LIMIT 3) under a 16 KiB budget locks rows 3, 4, 5 in exact order
    //    without skipping or duplicating rows after in-place lock updates, and LIMIT 0 steps zero
    //    rows (never hitting the poison expression on row 1) and locks none.
    let multi_budget = Budget::new(Box::new(FixedLimit(16 * 1024)));
    let mut batch_worker = make_session(3004, Some(Arc::clone(&multi_budget)));
    batch_worker.ok("begin");
    let zero = batch_worker
        .ok("select id from jobs where 1000 / (id - 1) <> 0 limit 0 for update skip locked");
    assert_eq!(zero.tags, ["SELECT 0"]);
    assert_eq!(multi_budget.held(Use::Sessions), 0);
    assert_eq!(
        cell(&probe.ok("select id from jobs where id = 3 for update nowait")),
        "3"
    );
    let three = batch_worker.ok(
        "select id, payload from jobs where worker = 0 and 1000 / (id - 100) <> 0 limit 3 for update skip locked",
    );
    assert_eq!(three.tags, ["SELECT 3"]);
    let ids: Vec<&str> = three
        .rows
        .iter()
        .map(|row| row[0].as_deref().unwrap())
        .collect();
    assert_eq!(ids, ["3", "4", "5"]);
    assert_eq!(multi_budget.held(Use::Sessions), 0);
    batch_worker.ok("commit");

    // 4. Ordered LIMIT 1 SKIP LOCKED also honors the 3 KiB session budget (buffering only the
    //    taken row, never all 256 candidates).
    worker.ok("begin");
    let ordered = worker.ok(
        "select id, payload from jobs where worker = 0 order by id limit 1 for update skip locked",
    );
    assert_eq!(ordered.tags, ["SELECT 1"]);
    assert_eq!(ordered.rows[0][0].as_deref(), Some("3"));
    assert_eq!(one_row_budget.held(Use::Sessions), 0);
    worker.ok("commit");

    // 5. SSI minimal-scan witness: under SERIALIZABLE, claiming row 3 via LIMIT 1 SKIP LOCKED must
    //    not record a read of row 250, so a concurrent SERIALIZABLE writer that reads `flag` and
    //    updates row 250 does not form a write-skew cycle when the claimer updates `flag`.
    admin.ok("create table flag(id int not null, v int not null)");
    admin.ok("alter table flag add primary key (id)");
    admin.ok("insert into flag(id, v) values (1, 0)");
    let mut ser_claimer = make_session(3005, None);
    let mut ser_tail = make_session(3006, None);
    ser_claimer.ok("begin isolation level serializable");
    ser_tail.ok("begin isolation level serializable");
    assert_eq!(
        cell(
            &ser_claimer.ok("select id from jobs where worker = 0 limit 1 for update skip locked")
        ),
        "3"
    );
    assert_eq!(cell(&ser_tail.ok("select v from flag where id = 1")), "0");
    assert_eq!(
        ser_tail
            .ok("update jobs set worker = 9 where id = 250")
            .tags,
        ["UPDATE 1"]
    );
    commits(&mut ser_tail);
    assert_eq!(
        ser_claimer.ok("update flag set v = 1 where id = 1").tags,
        ["UPDATE 1"]
    );
    commits(&mut ser_claimer);
    holder.ok("rollback");
}

/// Item 2.1 / PG 19 `check_transaction_isolation`: `BEGIN ... ISOLATION LEVEL` inside
/// `Block::Started` after a query or started engine transaction refuses `25001` instead of letting
/// `SHOW transaction_isolation` (and `Switch::renew`) diverge from the open `Txn`'s rules.
#[test]
fn item_2_1_begin_isolation_level_in_started_block_after_query_refuses_25001() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 4);
    acct(&mut s, 100);
    let shown = |session: &mut Session, name: &str| cell(&session.ok(&format!("show {name}")));
    let empty_bind = [0u8; 6];
    let send_ext = |session: &mut Session, msg: Message<'_>| -> (Flow, Answer) {
        let mut out = Vec::new();
        let flow = session.executor.extended(msg, &mut out).unwrap();
        (flow, answer(&out))
    };
    let send_sync = |session: &mut Session| -> (Flow, Answer) {
        let mut out = Vec::new();
        let flow = session.executor.sync(&mut out).unwrap();
        (flow, answer(&out))
    };

    // Case A: Extended protocol Bind runs a SELECT (setting `queried = true` in `Block::Started`),
    // followed by BEGIN ISOLATION LEVEL READ COMMITTED before Sync -> must refuse 25001 and keep
    // `SHOW transaction_isolation` at `serializable`.
    s[1].ok("set default_transaction_isolation = 'serializable'");
    assert_eq!(shown(&mut s[1], "transaction_isolation"), "serializable");
    let (flow, _) = send_ext(
        &mut s[1],
        Message::Parse {
            statement: "q",
            sql: "select balance from acct where id = 1",
            types: Vec::new(),
        },
    );
    assert_eq!(flow, Flow::Done);
    let (flow, _) = send_ext(
        &mut s[1],
        Message::Bind {
            portal: "pq",
            statement: "q",
            values: Values::from_bytes(&empty_bind),
        },
    );
    assert_eq!(flow, Flow::Done);
    let (flow, _) = send_ext(
        &mut s[1],
        Message::Parse {
            statement: "b",
            sql: "begin isolation level read committed",
            types: Vec::new(),
        },
    );
    assert_eq!(flow, Flow::Done);
    let (flow, _) = send_ext(
        &mut s[1],
        Message::Bind {
            portal: "pb",
            statement: "b",
            values: Values::from_bytes(&empty_bind),
        },
    );
    assert_eq!(flow, Flow::Done);
    let (flow, refused) = send_ext(
        &mut s[1],
        Message::Execute {
            portal: "pb",
            max_rows: 0,
        },
    );
    assert_eq!(flow, Flow::Refused);
    assert_eq!(refused.sqlstates, ["25001"]);
    let (flow, _) = send_sync(&mut s[1]);
    assert_eq!(flow, Flow::Done);
    assert_eq!(s[1].executor.status(), TxStatus::Idle);
    assert_eq!(shown(&mut s[1], "transaction_isolation"), "serializable");

    // Case B: An engine transaction is already open in `Block::Started` (DDL opened the engine txn
    // at SERIALIZABLE), then `BEGIN ISOLATION LEVEL READ COMMITTED` arrives in the same batch ->
    // must refuse 25001, roll back the open txn, and keep `SHOW transaction_isolation` aligned.
    let (flow, _) = send_ext(
        &mut s[1],
        Message::Parse {
            statement: "noop",
            sql: "select 1",
            types: Vec::new(),
        },
    );
    assert_eq!(flow, Flow::Done);
    let batch = s[1].run(
        "create table probe(id int not null); begin isolation level read committed; show transaction_isolation",
    );
    assert_eq!(batch.sqlstates, ["25001"]);
    assert!(
        batch.rows.is_empty(),
        "must not continue after 25001: {batch:?}"
    );
    assert_eq!(s[1].executor.status(), TxStatus::Idle);
    assert_eq!(shown(&mut s[1], "transaction_isolation"), "serializable");
    assert_eq!(
        s[1].run("select id from probe").sqlstates,
        ["42P01"],
        "rolled back DDL must not persist"
    );

    // Case C: In `Block::Started` after a query, changing `default_transaction_isolation` then
    // calling plain `BEGIN` must preserve the already-started transaction's isolation level rather
    // than overwriting `self.level` from the new default.
    let (flow, _) = send_ext(
        &mut s[1],
        Message::Parse {
            statement: "noop2",
            sql: "select 1",
            types: Vec::new(),
        },
    );
    assert_eq!(flow, Flow::Done);
    s[1].ok(
        "select balance from acct where id = 1; set default_transaction_isolation = 'read committed'; begin",
    );
    assert_eq!(s[1].executor.status(), TxStatus::InTransaction);
    assert_eq!(shown(&mut s[1], "transaction_isolation"), "serializable");
    s[1].ok("rollback");

    // Case D: Clean `BEGIN ISOLATION LEVEL SERIALIZABLE` via extended protocol BEFORE any query
    // still succeeds and opens a genuine SERIALIZABLE transaction (write skew refused 40001).
    s[0].ok("create table doctors(doctor char(8) not null, on_call int not null)");
    s[0].ok("alter table doctors add primary key (doctor)");
    s[0].ok("insert into doctors(doctor, on_call) values ('alice', 1)");
    s[0].ok("insert into doctors(doctor, on_call) values ('bob', 1)");
    let (flow, _) = send_ext(
        &mut s[2],
        Message::Parse {
            statement: "bs",
            sql: "begin isolation level serializable",
            types: Vec::new(),
        },
    );
    assert_eq!(flow, Flow::Done);
    let (flow, _) = send_ext(
        &mut s[2],
        Message::Bind {
            portal: "pbs",
            statement: "bs",
            values: Values::from_bytes(&empty_bind),
        },
    );
    assert_eq!(flow, Flow::Done);
    let (flow, began) = send_ext(
        &mut s[2],
        Message::Execute {
            portal: "pbs",
            max_rows: 0,
        },
    );
    assert_eq!(flow, Flow::Done);
    assert_eq!(began.tags, ["BEGIN"]);
    assert!(began.sqlstates.is_empty(), "{began:?}");
    let (flow, _) = send_sync(&mut s[2]);
    assert_eq!(flow, Flow::Done);
    assert_eq!(s[2].executor.status(), TxStatus::InTransaction);
    assert_eq!(shown(&mut s[2], "transaction_isolation"), "serializable");
    s[3].ok("begin isolation level serializable");
    assert_eq!(
        cell(&s[2].ok("select count(*) from doctors where on_call = 1")),
        "2"
    );
    assert_eq!(
        cell(&s[3].ok("select count(*) from doctors where on_call = 1")),
        "2"
    );
    s[2].ok("update doctors set on_call = 0 where doctor = 'alice'");
    s[3].ok("update doctors set on_call = 0 where doctor = 'bob'");
    s[2].ok("commit");
    assert_eq!(s[3].run("commit").sqlstates, ["40001"]);

    // Case E: Repeated `BEGIN ISOLATION LEVEL ...` in `Block::None` after a committed queried
    // transaction succeeds cleanly (`queried` was cleared on `end()`).
    s[2].ok("begin");
    assert_eq!(
        cell(&s[2].ok("select balance from acct where id = 1")),
        "100"
    );
    s[2].ok("commit");
    s[2].ok("begin isolation level repeatable read");
    assert_eq!(shown(&mut s[2], "transaction_isolation"), "repeatable read");
    s[2].ok("rollback");
}

/// Item 2.1 / Item 2.2 (w2-seams P1 #2): out of a block, `SELECT ... FOR UPDATE` of a row another
/// session's open transaction changed waits, is woken by that commit and answers the committed
/// version; the session is then idle with no transaction. Expect its next `BEGIN ISOLATION LEVEL
/// SERIALIZABLE` and `BEGIN DEFERRABLE` each to begin at the modes named, never refused `25001`
/// as though a query of an open transaction came before them.
#[test]
fn item_2_1_a_waited_autocommit_for_update_leaves_the_next_begin_free_to_name_its_modes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    acct(&mut s, 100);
    let shown = |session: &mut Session, name: &str| cell(&session.ok(&format!("show {name}")));

    s[1].ok("begin");
    s[1].ok("update acct set balance = 150 where id = 1");
    s[2].waits("select balance from acct where id = 1 for update");
    s[1].ok("commit");
    assert!(s[2].was_woken());
    let (flow, locked) = s[2].goes_on();
    assert_eq!(flow, Flow::Done);
    assert!(locked.sqlstates.is_empty(), "{locked:?}");
    assert_eq!(locked.rows, [[Some("150".to_owned())]]);
    assert_eq!(locked.tags, ["SELECT 1"]);
    assert_eq!(s[2].executor.status(), TxStatus::Idle);

    assert_eq!(
        s[2].ok("begin isolation level serializable").tags,
        ["BEGIN"]
    );
    assert_eq!(shown(&mut s[2], "transaction_isolation"), "serializable");
    s[2].ok("commit");
    assert_eq!(s[2].ok("begin deferrable").tags, ["BEGIN"]);
    assert_eq!(shown(&mut s[2], "transaction_deferrable"), "on");
    s[2].ok("commit");
}

/// Item 2.1 (w3-seams P2 #4): `COPY ... FROM STDIN` inside an explicit transaction block must call
/// `take_snapshot()`, marking the transaction as queried so a subsequent
/// `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` refuses `25001` AND renewing a `READ COMMITTED`
/// snapshot so `COPY` sees commits published since the prior statement.
#[test]
fn w3_seams_copy_in_explicit_txn_sets_queried_and_renews_read_committed_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = sessions(&dir, 3);
    s[0].ok("create table items(id int not null, v int not null)");
    s[0].ok("alter table items add primary key (id)");
    s[0].ok("insert into items(id, v) values (1, 100)");

    let copy_in = |session: &mut Session, sql: &str, data: &[u8]| -> Answer {
        let mut out = Vec::new();
        assert_eq!(
            session.executor.simple_query(sql, &mut out).unwrap(),
            Flow::CopyIn
        );
        out.clear();
        assert_eq!(
            session.executor.copy(Copy::Data(data), &mut out).unwrap(),
            Flow::CopyIn
        );
        assert_eq!(
            session.executor.copy(Copy::Done, &mut out).unwrap(),
            Flow::Done
        );
        answer(&out)
    };

    // Part 1: `BEGIN; COPY ... FROM STDIN; ...; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;`
    // must refuse `25001` because `COPY` already took a snapshot in the transaction block.
    s[1].ok("begin");
    let copied = copy_in(&mut s[1], "copy items(id, v) from stdin", b"10\t1\n");
    assert_eq!(copied.tags, ["COPY 1"], "{copied:?}");
    assert!(copied.sqlstates.is_empty(), "{copied:?}");
    assert_eq!(
        s[1].run("set transaction isolation level serializable")
            .sqlstates,
        ["25001"]
    );
    assert_eq!(s[1].executor.status(), TxStatus::Failed);
    s[1].ok("rollback");

    // Part 2: `READ COMMITTED` snapshot renewal before `COPY`: `s[1]` takes a snapshot via SELECT
    // seeing `id = 1`, `s[2]` moves `id = 1` to `id = 99` and commits, then `s[1]` runs
    // `COPY items FROM STDIN` inserting `id = 1`. Without snapshot renewal before `COPY`, `COPY`
    // sees the stale `id = 1` row and refuses `23505`; with renewal, `COPY 1` succeeds and sees
    // `s[2]`'s committed change.
    s[1].ok("begin");
    assert_eq!(cell(&s[1].ok("select v from items where id = 1")), "100");
    s[2].ok("update items set id = 99 where id = 1");
    let copied_rc = copy_in(&mut s[1], "copy items(id, v) from stdin", b"1\t200\n");
    assert!(
        copied_rc.sqlstates.is_empty(),
        "READ COMMITTED COPY must renew snapshot to see concurrently committed update: {copied_rc:?}"
    );
    assert_eq!(copied_rc.tags, ["COPY 1"], "{copied_rc:?}");
    s[1].ok("commit");
    assert_eq!(cell(&s[0].ok("select v from items where id = 1")), "200");
    assert_eq!(cell(&s[0].ok("select v from items where id = 99")), "100");
}
