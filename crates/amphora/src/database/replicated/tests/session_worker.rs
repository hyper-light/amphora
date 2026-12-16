//! A caller's session on its owner's session worker (replication.md, "Decision (lane P6)";
//! CP-T1.13), on the driven shell: the owner goes on stepping while a session runs, and a write
//! whose lead moved while its session ran is refused, typed, its session run once.

use super::*;

/// A write of 7 to member_items whose session counts its runs in `ran`, tells `began` it runs,
/// then waits for the test's word on `go`.
fn held(
    ran: &Arc<AtomicUsize>,
    began: mpsc::Sender<()>,
    go: mpsc::Receiver<()>,
) -> impl FnOnce(&mut Db) -> anyhow::Result<Vec<u8>> + Send + 'static {
    let ran = Arc::clone(ran);
    move |db| {
        ran.fetch_add(1, Ordering::Relaxed);
        db.exec("CREATE TABLE IF NOT EXISTS member_items(value)")?;
        db.exec("INSERT INTO member_items VALUES(7)")?;
        let _ = began.send(());
        let _ = go.recv();
        Ok(Vec::new())
    }
}

/// Rounds until `done`, never waiting on work out off the driver's thread: the test holds a
/// session out there, so waiting for it would wait on the test itself. A round that relayed
/// nothing yields to the disk (`POLL`), a hang guard on the test's own pacing.
fn rounds_until<F: BlockFile + 'static>(
    driven: &mut Driven<F>,
    pump: &mut Pump<'_>,
    mut done: impl FnMut(&mut Driven<F>) -> bool,
) {
    for _ in 0..ROUNDS {
        if done(driven) {
            return;
        }
        if pump.drive_until(driven.until()) == 0 {
            std::thread::park_timeout(POLL);
        }
        driven.step();
    }
    panic!("not done after {ROUNDS} driven rounds");
}

/// A write held on the leader's worker: the leader, the write's answer, its session's run count
/// and the word that lets its session go on.
struct Held {
    leader: usize,
    answer: mpsc::Receiver<Result<Answered, Refusal>>,
    ran: Arc<AtomicUsize>,
    go: mpsc::Sender<()>,
}
/// Owner 0 elected, then a write submitted at the leader, its session held once it began.
fn hold_a_session(driven: &mut Driven, pump: &mut Pump<'_>, clients: &[Client]) -> Held {
    let leader = driven.elect(pump, clients, 0, 0);
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    // A deadline an hour past the shell's: the test moves the clocks through election timeouts.
    let until = driven.until() + Duration::from_secs(3600);
    let answer = submit(clients.get(leader).unwrap(), until, held(&ran, began, wait));
    rounds_until(driven, pump, |_| started.try_recv().is_ok());
    assert!(
        driven.owner(leader).sessions.out,
        "the session runs on the worker"
    );
    Held {
        leader,
        answer,
        ran,
        go,
    }
}

/// CP-T1.13 (replication.md, "Decision (lane P6)"): a caller's session runs on its owner's
/// session worker, so the owner keeps heartbeating and answers local reads while it runs. Do: a
/// write held on the leader's worker; every clock moved a tick a round through three of the
/// leader's election timeouts, rounds going on between; a local read at the leader; then the
/// session let go. Expect: the term and the leader as before; the local read answered at the
/// applied state, without the write; the write committed, its row on the leader.
#[test]
fn cp_t1_13_a_leader_keeps_its_lead_and_answers_local_reads_while_a_session_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let Held {
        leader,
        answer,
        ran,
        go,
    } = hold_a_session(&mut driven, &mut pump, &clients);
    let id = u64::try_from(leader + 1).unwrap();
    let term = driven.owner(leader).replica.term();
    let election = driven
        .owner(leader)
        .replica
        .core()
        .raft
        .config()
        .election_tick;
    for _ in 0..3 * election {
        for owner in 0..clients.len() {
            driven.advance_tick(owner);
        }
        let mut quiet = 0;
        rounds_until(&mut driven, &mut pump, |driven| {
            let idle = driven
                .owners
                .iter()
                .flatten()
                .all(|(owner, _)| owner.replica.in_flight() == 0);
            quiet = if idle { quiet + 1 } else { 0 };
            quiet > 2
        });
    }
    assert!(driven.owner(leader).sessions.out, "the session still runs");
    assert_eq!(driven.owner(leader).replica.term(), term, "no election");
    for client in &clients {
        assert_eq!(client.handle().status().unwrap().leader, id, "one leader");
    }
    assert_eq!(
        clients
            .get(leader)
            .unwrap()
            .read_local(Instant::now() + HANG_READ, values),
        Ok(vec![]),
        "a local read answered while the session runs"
    );
    go.send(()).unwrap();
    assert!(
        driven.answer(&mut pump, &answer).is_ok(),
        "the write commits"
    );
    assert_eq!(ran.load(Ordering::Relaxed), 1, "the session ran once");
    driven.drain_held_reads(&mut pump);
    assert_eq!(
        clients
            .get(leader)
            .unwrap()
            .read_local(Instant::now() + HANG_READ, values),
        Ok(vec![7])
    );
    driven.drain(&mut pump);
    pump.finish();
}

/// CP-T1.13 (replication.md, "Decision (lane P6)"): a write whose lead moved while its session
/// ran is refused `NotLeader`, a known outcome, and its session is never run again. Do: a write
/// held on the leader's worker; the lead handed to another member (a vote the old leader takes
/// while its session runs); then the session let go. Expect: every member follows the new leader
/// while the session still runs; the write refused `NotLeader` naming it; the session run once;
/// no member holds the write's row.
#[test]
fn cp_t1_13_a_write_whose_lead_moved_while_its_session_ran_is_refused_not_leader() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let Held {
        leader,
        answer,
        ran,
        go,
    } = hold_a_session(&mut driven, &mut pump, &clients);
    let term = driven.owner(leader).replica.term();
    let next = (leader + 1) % clients.len();
    let id = u64::try_from(next + 1).unwrap();
    driven.owner_mut(leader).replica.transfer(id).unwrap();
    rounds_until(&mut driven, &mut pump, |_| {
        clients
            .iter()
            .all(|c| c.handle().status().unwrap().leader == id)
    });
    assert!(driven.owner(leader).sessions.out, "the session still runs");
    assert!(driven.owner(leader).replica.term() > term, "a new term");
    go.send(()).unwrap();
    assert_eq!(
        driven.answer(&mut pump, &answer).map(|_| ()),
        Err(Refusal::NotLeader { leader: Some(id) })
    );
    assert_eq!(ran.load(Ordering::Relaxed), 1, "the session ran once");
    driven.quiet(&mut pump);
    driven.drain_held_reads(&mut pump);
    for client in &clients {
        assert_eq!(
            client.read_local(Instant::now() + HANG_READ, values),
            Ok(vec![]),
            "no member holds the refused write's row"
        );
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// The call that runs `sql`, its runs counted in `ran`.
fn counted(
    ran: &Arc<AtomicUsize>,
    sql: &'static str,
) -> impl FnOnce(&mut Db) -> anyhow::Result<Vec<u8>> + Send + 'static {
    let ran = Arc::clone(ran);
    move |db| {
        ran.fetch_add(1, Ordering::Relaxed);
        db.exec(sql)?;
        Ok(Vec::new())
    }
}

/// The call that writes `value` to member_items.
fn insert(value: u8) -> impl FnOnce(&mut Db) -> anyhow::Result<Vec<u8>> + Send + 'static {
    move |db| {
        db.exec(&format!("INSERT INTO member_items VALUES({value})"))?;
        Ok(Vec::new())
    }
}

/// The values of t2 a connection sees: none while there is no such table.
fn t2(db: &mut Db) -> anyhow::Result<Vec<u8>> {
    let mut tables = 0;
    db.query(
        "SELECT count(*) FROM sqlite_schema WHERE name='t2'",
        [],
        |row| {
            tables = row.get::<i64>(0).map_err(unavailable)?;
            Ok(false)
        },
    )?;
    let mut values = Vec::new();
    if tables == 1 {
        db.query("SELECT v FROM t2 ORDER BY v", [], |row| {
            values.push(u8::try_from(row.get::<i64>(0).map_err(unavailable)?)?);
            Ok(true)
        })?;
    }
    Ok(values)
}

/// What `read` sees on every member once each has applied all the leader has committed, as every
/// answered write is. What the leader has applied says less: a follower whose write the group
/// committed may apply and answer it before the leader applies it.
fn everywhere<F: BlockFile + 'static>(
    driven: &mut Driven<F>,
    pump: &mut Pump<'_>,
    clients: &[Client],
    leader: usize,
    read: fn(&mut Db) -> anyhow::Result<Vec<u8>>,
) -> Vec<Vec<u8>> {
    let committed = driven.owner(leader).replica.core().raft.log().committed();
    driven.follow(pump, clients, committed);
    driven.drain_held_reads(pump);
    clients
        .iter()
        .map(|client| client.read_local(Instant::now() + HANG_READ, read).unwrap())
        .collect()
}

/// A caller's session, as `submit` takes it.
type Call = Box<dyn FnOnce(&mut Db) -> anyhow::Result<Vec<u8>> + Send + 'static>;

/// A write held on the leader's worker (`hold_a_session`), with `calls` submitted behind it, then
/// rounds until all of them wait in the leader's line, then the held one let go: the first behind
/// it leads a batch of the rest.
fn batch_behind_a_held_session(
    driven: &mut Driven,
    pump: &mut Pump<'_>,
    clients: &[Client],
    calls: Vec<Call>,
) -> (usize, Vec<mpsc::Receiver<Result<Answered, Refusal>>>) {
    let Held {
        leader, answer, go, ..
    } = hold_a_session(driven, pump, clients);
    let writer = clients.get(leader).unwrap();
    let count = calls.len();
    let answers: Vec<_> = calls
        .into_iter()
        .map(|call| submit(writer, driven.until() + Duration::from_secs(3600), call))
        .collect();
    rounds_until(driven, pump, |driven| {
        driven.owner(leader).waiting.len() == count
    });
    go.send(()).unwrap();
    assert!(
        driven.answer(pump, &answer).is_ok(),
        "the held write commits"
    );
    (leader, answers)
}

/// C4 (replication.md, "Decision (C4)"; CP-T1.13, AC-T1.10.R1): the writes waiting behind one a
/// leader hands its session worker run with it in one batch, their entries proposed in one step.
/// Do: a write of 7 held on the leader's worker, eight inserts of 1 to 8 submitted at the leader
/// behind it, the held write let go; answer each. Expect: seven writes joined a batch; each of
/// the eight answered with its own token, each index past the one before, in their order of
/// arrival; fewer than eight flushes of the leader's log for the eight; every member holds 1 to
/// 8 and the 7.
#[test]
fn c4_a_leaders_batch_answers_each_write_with_its_own_token_in_fewer_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let calls = (1..=8u8).map(|n| Box::new(insert(n)) as Call).collect();
    let (leader, answers) = batch_behind_a_held_session(&mut driven, &mut pump, &clients, calls);
    let flushed = driven.owner(leader).replica.flushes().flushes();
    let tokens: Vec<Token> = answers
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    let flushes = driven.owner(leader).replica.flushes().flushes() - flushed;
    assert_eq!(
        driven.owner(leader).batched,
        7,
        "seven writes joined the first's batch"
    );
    assert!(
        tokens.windows(2).all(|pair| pair[0].index < pair[1].index),
        "{tokens:?}"
    );
    assert!(
        flushes < 8,
        "{flushes} flushes of the leader's log for 8 writes"
    );
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2, 3, 4, 5, 6, 7, 7, 8]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// A record a member sent, as the pump saw it: its sender, recipient and type, the indexes of the
/// entries it carries, the index it states, whether it refuses, and whether it is a held answer
/// (what the member holds, before it is durable) rather than a durable one.
#[derive(Debug)]
struct Seen {
    from: u64,
    to: u64,
    kind: hyper_raft::proto::MessageType,
    entries: Vec<u64>,
    index: u64,
    reject: bool,
    held: bool,
}

/// C4 (replication.md, "Decision (C4)", one proposal per batch; CP-T1.13, AC-T1.10.R1): a leader's
/// batch is proposed as one message, so it goes to each follower in one append, which the
/// follower makes durable and acknowledges at once. Do: eight inserts of 1 to 8 batched behind a
/// held write of 7 at the leader of three, every record the members send seen on its way (none
/// lost); answer each. Expect: seven writes joined the first's batch; the eight answered with
/// their own tokens at contiguous indexes; exactly one MsgAppend to each follower carries any of
/// the eight's entries, and it carries all eight; each follower's first durable acknowledgment
/// reaching any of their indexes reaches the last, never a prefix; every member holds 1 to 8 and
/// the 7. Each under the persisted class and under the replicated class (three fates, two to
/// span), whose held answers, what a follower holds before it is durable, are capped by its
/// durable promise (hyper-raft's `answer_held`), so only its durable answers say what it flushed.
#[test]
fn c4_a_leaders_batch_goes_to_each_follower_as_one_append_made_durable_at_once() {
    one_append_to_each_follower("persisted", Durability::Persisted);
    one_append_to_each_follower(
        "replicated",
        Durability::Replicated(api::replication::Fates {
            of: vec![(1, 10), (2, 20), (3, 30)],
            spanning: 2,
        }),
    );
}

/// `c4_a_leaders_batch_goes_to_each_follower_as_one_append_made_durable_at_once` on a group of
/// three whose writes are acknowledged as `durability` says (`class`, for a failure to name).
fn one_append_to_each_follower(class: &str, durability: Durability) {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open_with(dir.path(), n, vec![1, 2, 3], None, durability.clone()))
        .collect();
    let mut pump = Pump::new(&clients);
    let seen = Arc::new(std::sync::Mutex::new(Vec::<Seen>::new()));
    let record = Arc::clone(&seen);
    pump.losing = Some(Box::new(move |from, message: &Message| {
        record.lock().unwrap().push(Seen {
            from,
            to: message.to,
            kind: message.msg_type,
            entries: message.entries.iter().map(|entry| entry.index).collect(),
            index: message.index,
            reject: message.reject,
            held: message.held,
        });
        false
    }));
    let calls = (1..=8u8).map(|n| Box::new(insert(n)) as Call).collect();
    let (leader, answers) = batch_behind_a_held_session(&mut driven, &mut pump, &clients, calls);
    let tokens: Vec<Token> = answers
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    assert_eq!(
        driven.owner(leader).batched,
        7,
        "{class}: seven writes joined the first's batch"
    );
    assert!(
        tokens
            .windows(2)
            .all(|pair| pair[1].index == pair[0].index + 1),
        "{class}: contiguous: {tokens:?}"
    );
    let first = tokens.first().unwrap().index;
    let last = tokens.last().unwrap().index;
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2, 3, 4, 5, 6, 7, 7, 8], "{class}");
    }
    // A replicated member applies a write before its own log holds it: its durable acknowledgment
    // comes with that log write's end.
    driven.quiet(&mut pump);
    let id = u64::try_from(leader + 1).unwrap();
    let seen = seen.lock().unwrap();
    for follower in (1..=3u64).filter(|&member| member != id) {
        let appends: Vec<&Seen> = seen
            .iter()
            .filter(|record| {
                record.from == id
                    && record.to == follower
                    && record.kind == hyper_raft::proto::MessageType::MsgAppend
                    && record
                        .entries
                        .iter()
                        .any(|index| (first..=last).contains(index))
            })
            .collect();
        assert_eq!(
            appends.len(),
            1,
            "{class}: appends to {follower} carrying the batch: {:?}",
            appends
                .iter()
                .map(|record| record.entries.clone())
                .collect::<Vec<_>>()
        );
        assert!(
            (first..=last).all(|index| appends.first().unwrap().entries.contains(&index)),
            "{class}: one append carries all eight: {:?}",
            appends.first().unwrap().entries
        );
        let acknowledged = seen
            .iter()
            .find(|record| {
                record.from == follower
                    && record.to == id
                    && record.kind == hyper_raft::proto::MessageType::MsgAppendResponse
                    && !record.reject
                    && !record.held
                    && record.index >= first
            })
            .map(|record| record.index);
        assert_eq!(
            acknowledged,
            Some(last),
            "{class}: {follower}'s first durable acknowledgment of the batch: {:?}",
            seen.iter()
                .filter(|record| record.from == follower
                    && record.kind == hyper_raft::proto::MessageType::MsgAppendResponse)
                .collect::<Vec<_>>()
        );
    }
    drop(seen);
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)", one proposal per batch; CP-T1.13): a batch whose one
/// proposal the core refuses whole appends none of its entries, and each write is answered truly:
/// the first with the refusal, each after it, prepared over its pages, refused `Serialization`.
/// Do: at the leader of three, a batch led by a write held on its worker, with three inserts
/// behind it; while it runs, the lead offered to a follower (`transfer`), whose records stay
/// unrelayed, so the core refuses proposals (`Dropped::Transferring`) in the same term; the held
/// write let go and only the owners stepped until the batch is decided. Expect: three writes joined
/// the batch; the leader's log as long as before the batch; the first write refused `Unavailable`,
/// the three after it `Serialization`; each session run once; once relayed, no member holds a row
/// of the batch.
#[test]
fn c4_a_batch_refused_whole_appends_nothing_and_answers_each_write_truly() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let first = {
        let ran = Arc::clone(&ran);
        move |db: &mut Db| {
            ran.fetch_add(1, Ordering::Relaxed);
            db.exec("INSERT INTO member_items VALUES(9)")?;
            let _ = began.send(());
            let _ = wait.recv();
            Ok(Vec::new())
        }
    };
    let calls: Vec<Call> = vec![
        Box::new(first),
        Box::new(counted(&ran, "INSERT INTO member_items VALUES(1)")),
        Box::new(counted(&ran, "INSERT INTO member_items VALUES(2)")),
        Box::new(counted(&ran, "INSERT INTO member_items VALUES(3)")),
    ];
    let (leader, answers) = batch_behind_a_held_session(&mut driven, &mut pump, &clients, calls);
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    assert_eq!(
        driven.owner(leader).batched,
        3,
        "three writes joined the first's batch"
    );
    let last = driven
        .owner(leader)
        .replica
        .core()
        .raft
        .log()
        .last_index()
        .unwrap();
    let next = (leader + 1) % clients.len();
    driven
        .owner_mut(leader)
        .replica
        .transfer(u64::try_from(next + 1).unwrap())
        .unwrap();
    go.send(()).unwrap();
    for _ in 0..ROUNDS {
        if !driven.owner(leader).sessions.out {
            break;
        }
        std::thread::park_timeout(POLL);
        driven.step();
    }
    assert!(!driven.owner(leader).sessions.out, "the batch was decided");
    assert_eq!(
        driven
            .owner(leader)
            .replica
            .core()
            .raft
            .log()
            .last_index()
            .unwrap(),
        last,
        "none of the batch appended"
    );
    let answered: Vec<_> = answers
        .iter()
        .map(|answer| answer.try_recv().unwrap().map(|_| ()))
        .collect();
    assert!(
        matches!(answered.first().unwrap(), Err(Refusal::Unavailable(why))
            if why.ends_with(&hyper_raft::Dropped::Transferring.to_string())),
        "{answered:?}"
    );
    assert!(
        answered
            .iter()
            .skip(1)
            .all(|answer| matches!(answer, Err(Refusal::Serialization { .. }))),
        "{answered:?}"
    );
    assert_eq!(ran.load(Ordering::Relaxed), 4, "each session ran once");
    driven.quiet(&mut pump);
    driven.drain_held_reads(&mut pump);
    for client in &clients {
        assert_eq!(
            client.read_local(Instant::now() + HANG_READ, values),
            Ok(vec![7]),
            "no member holds a row of the batch"
        );
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.10.R4, CP-T1.13): in one batch, a write of the same
/// row as the write before it reads that write's row, a write that changed nothing is answered
/// without a token, and a failed write fails alone. Do: behind a held write of 7, in one batch: a
/// row of 1 inserted; it incremented to 2; an insert into a table that doesn't exist; it
/// incremented to 3; an update matching no row. Expect: four writes joined a batch; the insert
/// and both increments answered with tokens, each past the one before; the failed insert refused
/// alone; the no-op answered with no token; each session run once; every member holds 3 and 7.
#[test]
fn c4_a_batchs_writes_read_their_prefix_and_a_failed_or_empty_write_ends_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let ran = Arc::new(AtomicUsize::new(0));
    let calls: Vec<Call> = vec![
        Box::new(counted(&ran, "INSERT INTO member_items VALUES(1)")),
        Box::new(counted(
            &ran,
            "UPDATE member_items SET value = value + 1 WHERE value = 1",
        )),
        Box::new(counted(&ran, "INSERT INTO nowhere VALUES(1)")),
        Box::new(counted(
            &ran,
            "UPDATE member_items SET value = value + 1 WHERE value = 2",
        )),
        Box::new(counted(
            &ran,
            "UPDATE member_items SET value = 9 WHERE value = 100",
        )),
    ];
    let (leader, answers) = batch_behind_a_held_session(&mut driven, &mut pump, &clients, calls);
    let answered: Vec<_> = answers
        .iter()
        .map(|answer| driven.answer(&mut pump, answer))
        .collect();
    assert_eq!(
        driven.owner(leader).batched,
        4,
        "four writes joined the first's batch"
    );
    let tokens: Vec<Token> = [0, 1, 3]
        .iter()
        .map(|&n| answered.get(n).unwrap().as_ref().unwrap().token.unwrap())
        .collect();
    assert!(
        tokens.windows(2).all(|pair| pair[0].index < pair[1].index),
        "{tokens:?}"
    );
    assert!(
        matches!(answered.get(2).unwrap(), Err(Refusal::Invalid { what, .. }) if what == "statement"),
        "{:?}",
        answered.get(2).unwrap().as_ref().map(|_| ())
    );
    assert_eq!(answered.get(4).unwrap().as_ref().unwrap().token, None);
    assert_eq!(ran.load(Ordering::Relaxed), 5, "each session ran once");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(
            values,
            vec![3, 7],
            "1, incremented twice, beside the held 7"
        );
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)", why a schema change ends the batch): a write that changes
/// the schema ends its batch, and the writes behind it run once it commits. Do: behind a held
/// write, a table t2 made and a row of 5 inserted into it. Expect: one write joined the batch; both
/// answered with tokens, the insert's past the table's; every member holds t2 with its 5.
#[test]
fn c4_a_schema_change_ends_its_batch_and_the_write_behind_it_runs_after_it_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let ran = Arc::new(AtomicUsize::new(0));
    let calls: Vec<Call> = vec![
        Box::new(counted(&ran, "CREATE TABLE t2(v)")),
        Box::new(counted(&ran, "INSERT INTO t2 VALUES(5)")),
    ];
    let (leader, answers) = batch_behind_a_held_session(&mut driven, &mut pump, &clients, calls);
    let tokens: Vec<Token> = answers
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    assert_eq!(
        driven.owner(leader).batched,
        1,
        "the insert joined the table's batch"
    );
    assert!(tokens.first().unwrap().index < tokens.get(1).unwrap().index);
    assert_eq!(ran.load(Ordering::Relaxed), 2, "each session ran once");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, t2) {
        assert_eq!(values, vec![5]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; CP-T1.13): a batch whose lead moved while it ran proposes
/// nothing, and each call in it, spent, is refused `NotLeader`, never run again. Do: member_items
/// made by a write held on the leader's worker, a write and two inserts submitted behind it, so
/// all three wait in line as the first of them asks for its barrier; the table's write let go,
/// the first write held on the worker with the two inserts batched behind it; the lead handed to
/// another member while it runs; the held write let go. Expect: two writes joined the batch; all
/// three refused `NotLeader` naming the new leader; each session run once; no member holds a row.
#[test]
fn c4_a_batch_whose_lead_moved_while_it_ran_proposes_nothing_and_runs_each_call_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let (making, made_began) = mpsc::channel();
    let (make, made_wait) = mpsc::channel::<()>();
    let made = submit(writer, until, move |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        let _ = making.send(());
        let _ = made_wait.recv();
        Ok(Vec::new())
    });
    rounds_until(&mut driven, &mut pump, |_| made_began.try_recv().is_ok());
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let answers = [
        submit(writer, until, held(&ran, began, wait)),
        submit(
            writer,
            until,
            counted(&ran, "INSERT INTO member_items VALUES(1)"),
        ),
        submit(
            writer,
            until,
            counted(&ran, "INSERT INTO member_items VALUES(2)"),
        ),
    ];
    rounds_until(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == answers.len()
    });
    make.send(()).unwrap();
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    assert!(
        matches!(made.try_recv(), Ok(Ok(_))),
        "the table's write committed before the next began"
    );
    assert_eq!(
        driven.owner(leader).batched,
        2,
        "two writes joined the held one's batch"
    );
    let next = (leader + 1) % clients.len();
    let id = u64::try_from(next + 1).unwrap();
    driven.owner_mut(leader).replica.transfer(id).unwrap();
    rounds_until(&mut driven, &mut pump, |_| {
        clients
            .iter()
            .all(|c| c.handle().status().unwrap().leader == id)
    });
    go.send(()).unwrap();
    for answer in &answers {
        assert_eq!(
            driven.answer(&mut pump, answer).map(|_| ()),
            Err(Refusal::NotLeader { leader: Some(id) })
        );
    }
    assert_eq!(ran.load(Ordering::Relaxed), 3, "each session ran once");
    driven.quiet(&mut pump);
    driven.drain_held_reads(&mut pump);
    for client in &clients {
        assert_eq!(
            client.read_local(Instant::now() + HANG_READ, values),
            Ok(vec![]),
            "no member holds a refused write's row"
        );
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)" and "Decision (`W12B-1-FIX1`)"; AC-T1.10.R4): a write joins
/// a batch only across a read barrier asked after it came, as what it read at the batch's base
/// across an earlier one could be a deposed leader's state. Do: a write submitted at the leader,
/// taken with its barrier asked; a second write submitted after; rounds until the first's session
/// runs on the worker; it let go: (a) on a quiet log; (b) as the writers of a batch just answered
/// write again. Expect: (a) no write joined the first's batch, which ran across the barrier asked
/// as it was taken; (b) the second joined it, across a barrier the leader asked its followers for
/// once the second had come; each time both answered with tokens, the second's past the first's;
/// each session run once.
#[test]
fn c4_a_write_that_came_after_its_batchs_barrier_was_asked_waits_for_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let until = driven.until() + Duration::from_secs(3600);
    let id = u64::try_from(leader + 1).unwrap();
    let asked = Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::new()));
    let record = Arc::clone(&asked);
    pump.losing = Some(Box::new(move |from, message: &Message| {
        if from == id && message.msg_type == hyper_raft::proto::MessageType::MsgHeartbeat {
            record.lock().unwrap().push(message.context.clone());
        }
        false
    }));
    let barrier = |driven: &Driven| {
        driven
            .owner(leader)
            .pending
            .as_ref()
            .unwrap()
            .context
            .clone()
    };
    // The second write taken behind the first's barrier: the barrier the first was taken with, the
    // one its session ran across, and the word that lets the session go on.
    let late = |driven: &mut Driven, pump: &mut Pump<'_>| {
        let (began, started) = mpsc::channel();
        let (go, wait) = mpsc::channel();
        let first = submit(writer, until, held(&ran, began, wait));
        rounds_until(driven, pump, |driven| {
            driven.owner(leader).pending.is_some()
        });
        let taken = barrier(driven);
        let second = submit(
            writer,
            until,
            counted(&ran, "INSERT INTO member_items VALUES(1)"),
        );
        rounds_until(driven, pump, |_| started.try_recv().is_ok());
        (taken, barrier(driven), go, first, second)
    };

    driven.quiet(&mut pump);
    let (taken, crossed, go, first, second) = late(&mut driven, &mut pump);
    assert_eq!(
        driven.owner(leader).batched,
        0,
        "the second came after the first's barrier was asked"
    );
    assert_eq!(crossed, taken, "a quiet log's barrier was asked again");
    go.send(()).unwrap();
    let first = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    let second = driven.answer(&mut pump, &second).unwrap().token.unwrap();
    assert!(first.index < second.index, "{first:?} {second:?}");
    assert_eq!(ran.load(Ordering::Relaxed), 2, "each session ran once");

    let wave = [2, 3].map(|n| submit(writer, until, insert(n)));
    for answer in &wave {
        driven.answer(&mut pump, answer).unwrap();
    }
    // A record of theirs the leader takes between the two writes would leave the second behind it
    // (`Waiting::cut`): its followers' answers to the batch come at their disks' pace.
    driven.quiet(&mut pump);
    let before = driven.owner(leader).batched;
    let (taken, crossed, go, first, second) = late(&mut driven, &mut pump);
    assert_eq!(
        driven.owner(leader).batched - before,
        1,
        "the second joined the first's batch"
    );
    assert_ne!(crossed, taken, "no barrier was asked after the second came");
    let asked_for = |context: &[u8]| {
        let asked = asked.lock().unwrap();
        asked
            .iter()
            .filter(|round| round.starts_with(context))
            .count()
    };
    assert_eq!(
        asked_for(&crossed),
        clients.len() - 1,
        "each follower was asked for the second barrier, once"
    );
    go.send(()).unwrap();
    let first = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    let second = driven.answer(&mut pump, &second).unwrap().token.unwrap();
    assert!(first.index < second.index, "{first:?} {second:?}");
    assert_eq!(ran.load(Ordering::Relaxed), 4, "each session ran once");
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; CP-T1.13): a write whose session runs on the worker past
/// its deadline never wakes its owner at once, round after round: nothing is due for it until
/// its session comes back. Do: a write due two of the leader's ticks from its clock's reading,
/// held on its worker; every clock moved a tick a round until the leader's passes that deadline;
/// it let go. Expect: while the session runs, the leader's next deadline is past its clock's
/// reading; the write refused `Timeout`, its session run once.
#[test]
fn c4_a_session_running_past_its_deadline_never_wakes_its_owner_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let until = (driven.owner(leader).clock)() + driven.owner(leader).pace.period() * 2;
    let answer = submit(writer, until, held(&ran, began, wait));
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    while (driven.owner(leader).clock)() < until {
        for owner in 0..clients.len() {
            driven.advance_tick(owner);
        }
        driven.step();
    }
    driven.step();
    let at = (driven.owner(leader).clock)();
    assert!(driven.owner(leader).sessions.out, "the session still runs");
    assert!(
        driven.owner(leader).deadline() > at,
        "the owner's next deadline is due at once while the session runs"
    );
    go.send(()).unwrap();
    assert_eq!(
        driven.answer(&mut pump, &answer).map(|_| ()),
        Err(Refusal::Timeout)
    );
    assert_eq!(ran.load(Ordering::Relaxed), 1, "the session ran once");
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; replication.md's deadlines): a batched write whose
/// deadline passes while the writes before it run is refused `Timeout`, its session never run.
/// Do: a write held on the leader's worker; behind it a second held write, and an insert due two
/// of the leader's ticks from its clock's reading, both waiting as the second asks its barrier;
/// the first let go; the second held in a batch with the insert; every clock moved a tick a round
/// until the leader's passes the insert's deadline; the second let go. Expect: the insert joined
/// the second's batch; the second answered with a token; the insert refused `Timeout`; the
/// insert's session never ran; every member holds the two 7s and no 1.
#[test]
fn c4_a_batched_write_past_its_deadline_is_refused_timeout_and_never_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let Held {
        leader,
        answer: first,
        go: let_first_go,
        ..
    } = hold_a_session(&mut driven, &mut pump, &clients);
    let writer = clients.get(leader).unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let second = submit(
        writer,
        driven.until() + Duration::from_secs(3600),
        held(&Arc::new(AtomicUsize::new(0)), began, wait),
    );
    let due = (driven.owner(leader).clock)() + driven.owner(leader).pace.period() * 2;
    let insert = submit(
        writer,
        due,
        counted(&ran, "INSERT INTO member_items VALUES(1)"),
    );
    rounds_until(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == 2
    });
    let_first_go.send(()).unwrap();
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    assert!(matches!(first.try_recv(), Ok(Ok(_))), "the first committed");
    assert_eq!(
        driven.owner(leader).batched,
        1,
        "the insert joined the second's batch"
    );
    while (driven.owner(leader).clock)() < due {
        for owner in 0..clients.len() {
            driven.advance_tick(owner);
        }
        driven.step();
    }
    go.send(()).unwrap();
    assert!(driven.answer(&mut pump, &second).unwrap().token.is_some());
    assert_eq!(
        driven.answer(&mut pump, &insert).map(|_| ()),
        Err(Refusal::Timeout)
    );
    assert_eq!(ran.load(Ordering::Relaxed), 0, "the insert never ran");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![7, 7]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.10.R4, CP-T1.13, QB.1): a batch's proposal carries
/// no more than one append to each follower may within the wire record's bound, so a leader
/// whose bound holds one write's entry and not two never sends a record past it: the batch's
/// first write is proposed, a write past the room is refused typed, and one the batch never ran
/// waits for its own. Do: at the leader of three, the table made and an insert committed alone,
/// its entry's bytes read from the leader's log; an insert held on the worker with three inserts
/// behind it; the leader's wire record bound set to a record's own bytes and one and a half such
/// entries; the held insert let go. Expect: the held insert and the batch's first committed with
/// tokens; the second refused `Serialization`; the third, which the batch never ran, committed
/// after them; the leader still leads its term; each session ran once; every member holds the
/// four committed rows.
#[test]
fn c4_a_batch_past_its_wire_room_proposes_its_prefix_and_never_fences_its_leader() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db: &mut Db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    assert!(driven.answer(&mut pump, &made).is_ok(), "the table made");
    let before = driven
        .owner(leader)
        .replica
        .core()
        .raft
        .log()
        .last_index()
        .unwrap();
    let alone = submit(writer, until, insert(5));
    assert!(driven.answer(&mut pump, &alone).is_ok(), "an insert alone");
    // An insert's entry as a page counts it: its fixed bytes, its context and its data.
    let entry = {
        let log = driven.owner(leader).replica.core().raft.log();
        let last = log.last_index().unwrap();
        log.entries(before + 1, u64::MAX, usize::MAX)
            .unwrap()
            .iter()
            .take(usize::try_from(last - before).unwrap())
            .map(|entry| {
                hyper_raft::wire::ENTRY_FIXED_BYTES + entry.context.len() + entry.data.len()
            })
            .max()
            .unwrap()
    };
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let first = {
        let ran = Arc::clone(&ran);
        submit(writer, until, move |db: &mut Db| {
            ran.fetch_add(1, Ordering::Relaxed);
            db.exec("INSERT INTO member_items VALUES(9)")?;
            let _ = began.send(());
            let _ = wait.recv();
            Ok(Vec::new())
        })
    };
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    let answers = [
        submit(
            writer,
            until,
            counted(&ran, "INSERT INTO member_items VALUES(1)"),
        ),
        submit(
            writer,
            until,
            counted(&ran, "INSERT INTO member_items VALUES(2)"),
        ),
        submit(
            writer,
            until,
            counted(&ran, "INSERT INTO member_items VALUES(3)"),
        ),
    ];
    rounds_until(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == 3
    });
    let term = driven.owner(leader).replica.term();
    driven
        .owner(leader)
        .control
        .wire
        .store(RECORD_BYTES + entry + entry / 2, Ordering::Release);
    go.send(()).unwrap();
    assert!(
        driven.answer(&mut pump, &first).unwrap().token.is_some(),
        "the held insert committed"
    );
    // Each answer as whether it committed with a token, or its refusal.
    let answered: Vec<Result<bool, Refusal>> = answers
        .iter()
        .map(|answer| {
            driven
                .answer(&mut pump, answer)
                .map(|answered| answered.token.is_some())
        })
        .collect();
    assert!(matches!(answered.first(), Some(Ok(true))), "{answered:?}");
    assert!(
        matches!(answered.get(1), Some(Err(Refusal::Serialization { .. }))),
        "{answered:?}"
    );
    assert!(matches!(answered.get(2), Some(Ok(true))), "{answered:?}");
    assert!(driven.owner(leader).replica.is_leader(), "still the leader");
    assert_eq!(driven.owner(leader).replica.term(), term, "in its term");
    assert_eq!(ran.load(Ordering::Relaxed), 4, "each session ran once");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 3, 5, 9]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// CP-T1.8 (lane V14, V18; replication.md, "the write slot"): a follower's close of its write
/// slot that its core refuses for a reason that passes (here its budget, full) is not sent, and
/// the slot ends by its write's deadline, as a lost close's does; the follower goes on. Do: at a
/// follower of three, a write that changes nothing held on its worker; the follower's budget
/// charged its whole limit; the write let go and only the owners stepped until it was decided; the budget given
/// back; then an insert at the follower. Expect: the held write answered with no token; the
/// insert committed with a token; every member holds its row.
#[test]
fn cp_t1_8_a_followers_slot_close_refused_by_a_full_budget_never_fences_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(clients.get(leader).unwrap(), until, |db: &mut Db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    assert!(driven.answer(&mut pump, &made).is_ok(), "the table made");
    let follower = (leader + 1) % clients.len();
    let writer = clients.get(follower).unwrap();
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let nothing = submit(writer, until, move |db: &mut Db| {
        db.exec("UPDATE member_items SET value = value WHERE 0")?;
        let _ = began.send(());
        let _ = wait.recv();
        Ok(Vec::new())
    });
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    // A whole limit charged past what it holds: no room is left, whatever the replica gives back.
    let filled = {
        let budget = driven.owner_mut(follower).replica.budget_mut();
        let limit = budget.limit();
        hyper_durable::Budget::charge(budget, limit);
        assert_eq!(hyper_durable::Budget::room(budget), Some(0));
        limit
    };
    go.send(()).unwrap();
    for _ in 0..ROUNDS {
        if !driven.owner(follower).sessions.out {
            break;
        }
        std::thread::park_timeout(POLL);
        driven.step();
    }
    assert!(
        !driven.owner(follower).sessions.out,
        "the write was decided"
    );
    hyper_durable::Budget::release(driven.owner_mut(follower).replica.budget_mut(), filled);
    assert!(
        driven.answer(&mut pump, &nothing).unwrap().token.is_none(),
        "the write that changed nothing answered"
    );
    let after = submit(writer, until, insert(4));
    assert!(
        driven.answer(&mut pump, &after).unwrap().token.is_some(),
        "the follower writes on"
    );
    // The follower answered once it applied the insert, which may be before its leader did:
    // every member is read once it applied all the follower has.
    let seen = everywhere(&mut driven, &mut pump, &clients, follower, values);
    assert_eq!(seen, vec![vec![4]; clients.len()]);
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; replication.md's deadlines): the writes behind a batch's
/// first, once the first is answered at its commit and waits for its apply, are answered at their
/// own deadlines, and the owner's next deadline is then never one already passed, so it never
/// wakes at once again and again. Do: at a leader, its pending write answered at the commit of an
/// entry past its applied index, a proposed write and a held write behind it, both due at the
/// owner's clock's reading; the owner's deadline read, its deadlines expired, its deadline read
/// again. Expect: the first reading due at once; the proposed write refused unknown, the held one
/// `Timeout`; the pending write still waiting for its apply; the second reading past the clock's.
#[test]
fn c4_writes_behind_a_first_answered_at_commit_expire_and_never_wake_their_owner_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let actor = driven.owner_mut(leader);
    let at = (actor.clock)();
    actor.at = at;
    let reservation = |control: &Arc<Control>| Reservation::none(&control.room);
    let (proposed, proposed_answer) = mpsc::sync_channel(1);
    let (held, held_answer) = mpsc::sync_channel(1);
    let staged = |response, state| Staged {
        context: Vec::new(),
        until: at,
        application: None,
        response: Some(response),
        state,
        _reservation: reservation(&actor.control),
    };
    let batch = VecDeque::from([
        staged(proposed, Staging::Proposed(Answer::Called(Box::new(())))),
        staged(
            held,
            Staging::Held(Ok(Answered {
                answer: Answer::Called(Box::new(())),
                token: None,
            })),
        ),
    ]);
    actor.pending = Some(Pending {
        context: Vec::new(),
        term: actor.replica.term(),
        leader: actor.replica.leader(),
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: actor.replica.applied().index + 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch,
    });
    assert!(actor.deadline() <= at, "the writes behind it are due");
    actor.expire().unwrap();
    assert_eq!(
        proposed_answer.try_recv().unwrap().map(|_| ()),
        Err(unknown())
    );
    assert_eq!(
        held_answer.try_recv().unwrap().map(|_| ()),
        Err(Refusal::Timeout)
    );
    assert!(
        matches!(
            actor.pending.as_ref().map(|pending| &pending.phase),
            Some(Phase::Answered { .. })
        ),
        "the first still waits for its apply"
    );
    assert!(actor.deadline() > at, "nothing is due at once");
    actor.pending = None;
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.10.R4): a batch's proposal takes its first entry
/// whatever its size, and each entry after it only within every bound of its room. Do: entries of
/// 8 context bytes and 10 data bytes, each 43 bytes of body (hyper-raft's entry format: a kind
/// byte, an index and a term of 8 bytes each, two lengths of 4 bytes each, then the context and
/// the data); a room of two such bodies, two entries, 20 bytes uncommitted and 36 of budget; take
/// three in turn; then the room with one bound one short at a time; then a room of nothing, alone
/// and behind entries not yet committed (pipelined leader batches). Expect: two taken, the third
/// refused; with any bound one short, the second refused; in a room of nothing, the first taken
/// alone, and refused behind uncommitted entries, as the core's `admit_uncommitted` refuses it.
#[test]
fn c4_a_batchs_room_takes_its_first_entry_and_each_after_it_only_within_every_bound() {
    let body = 1 + 8 + 8 + 4 + 4 + 8 + 10;
    let room = BatchRoom {
        page: 2 * body,
        entries: 2,
        uncommitted: 20,
        budget: 36,
        alone: true,
    };
    let first = room.takes(Taken::default(), 8, 10).unwrap();
    let second = room.takes(first, 8, 10).unwrap();
    assert_eq!(
        (
            second.page,
            second.entries,
            second.uncommitted,
            second.budget
        ),
        (2 * body, 2, 20, 36)
    );
    assert!(room.takes(second, 8, 10).is_none(), "the third is past it");
    let short = [
        BatchRoom {
            page: 2 * body - 1,
            ..room
        },
        BatchRoom { entries: 1, ..room },
        BatchRoom {
            uncommitted: 19,
            ..room
        },
        BatchRoom { budget: 35, ..room },
    ];
    for room in short {
        let first = room.takes(Taken::default(), 8, 10).unwrap();
        assert!(room.takes(first, 8, 10).is_none(), "{room:?}");
    }
    let nothing = BatchRoom {
        page: 0,
        entries: 0,
        uncommitted: 0,
        budget: 0,
        alone: true,
    };
    assert!(nothing.takes(Taken::default(), 8, 10).is_some());
    let behind = BatchRoom {
        alone: false,
        ..nothing
    };
    assert!(behind.takes(Taken::default(), 8, 10).is_none());
    assert!(
        BatchRoom {
            alone: false,
            ..room
        }
        .takes(Taken::default(), 8, 10)
        .is_some(),
        "within its room, an entry behind uncommitted ones is taken"
    );
}

/// The last index of owner `owner`'s log.
fn last<F: BlockFile + 'static>(driven: &Driven<F>, owner: usize) -> u64 {
    driven
        .owner(owner)
        .replica
        .core()
        .raft
        .log()
        .last_index()
        .unwrap()
}

/// The test's budget `fed`, of `limit` now, set so that an owner's next rebound takes a wire
/// record's bound to `wire`, or no more than an image's framing past it (`wire_room`): the queues'
/// room a request's and `wire` more, the images' room `wire` at least. Returns the limit set.
fn lower_wire(
    fed: &crate::memory::tests::Fed,
    budget: &crate::memory::Budget,
    limit: u64,
    wire: usize,
) -> u64 {
    let others = |used| limit - budget.room(used).unwrap();
    let (queues, images) = (
        others(crate::memory::Use::Queues),
        others(crate::memory::Use::Images),
    );
    let (request, wire) = (
        u64::try_from(api::REQUEST_MAX).unwrap(),
        u64::try_from(wire).unwrap(),
    );
    let lowered = (queues + request + wire).max(images + wire);
    fed.set(Some(lowered), None);
    lowered
}

/// C4 (replication.md, "Decision (C4)"; QB.1, AC-T1.10.R1): a rebound that lowers a wire record's
/// bound fences no leader. An append its core built before the rebound leaves under the bound it
/// was built to, and every append built after it is held to the lowered bound, a lagging
/// follower's catch-up among them. Do: three members on the test's memory budget, member 2 their
/// leader, so the relay holds each record to member 1's wire, a receiver's own (`Pump`); one
/// follower cut off; an insert alone, then a write held on the leader's worker with three
/// inserts waiting behind it, let go, and rounds until the leader proposed the three as one
/// batch, whose append to each follower carries all three and waits in its core; the budget
/// lowered so the leader's next rebound holds the wire to one insert's entry and a half, and its
/// clock moved a tick, so that rebound comes in the step that takes those appends; then the
/// follower let back, the held write and the batch answered (each call holds a request's room of
/// the queues until then), and the leader ticked, its wire held, until the follower caught up on
/// its beats. Expect: the rebound lowered the wire below the batch's append; no step
/// fences the leader, which still leads its term; every insert answered with a token; every
/// member holds every row.
#[test]
fn c4_a_wire_lowered_under_built_appends_and_a_lagging_follower_never_fences_its_leader() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    // Install the test's synthetic memory budget after `driven.open` so `Versioned`'s internal
    // `StorageMemory` caches are not starved below a single 8 KiB row while `lower_wire` holds the
    // actor's wire/queue headroom to one entry; `Actor::rebound`, `Room`, and `wire_room` read
    // `crate::memory::process()` dynamically on every step.
    let limit = crate::memory::process()
        .room(crate::memory::Use::Queues)
        .unwrap();
    let fed = crate::memory::tests::Fed::new(Some(limit), None);
    let (budget, _unset) = crate::memory::tests::budget(&fed);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 1, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db: &mut Db| {
        db.exec("CREATE TABLE member_items(value, pad)")?;
        Ok(Vec::new())
    });
    assert!(driven.answer(&mut pump, &made).is_ok(), "the table made");
    let insert_padded = |value: u8| {
        move |db: &mut Db| {
            db.exec(&format!(
                "INSERT INTO member_items VALUES({value}, zeroblob(8192))"
            ))?;
            Ok(Vec::new())
        }
    };
    let lagging = (leader + 1) % clients.len();
    pump.lost.push(u64::try_from(lagging + 1).unwrap());
    let before = last(&driven, leader);
    let alone = submit(writer, until, insert_padded(5));
    assert!(
        driven.answer(&mut pump, &alone).unwrap().token.is_some(),
        "an insert alone"
    );
    // An insert's entry as a page counts it: its fixed bytes, its context and its data.
    let entry = {
        let log = driven.owner(leader).replica.core().raft.log();
        log.entries(before + 1, u64::MAX, usize::MAX)
            .unwrap()
            .iter()
            .take(usize::try_from(last(&driven, leader) - before).unwrap())
            .map(|entry| {
                hyper_raft::wire::ENTRY_FIXED_BYTES + entry.context.len() + entry.data.len()
            })
            .max()
            .unwrap()
    };
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let base = last(&driven, leader);
    let first = submit(writer, until, move |db: &mut Db| {
        db.exec("INSERT INTO member_items VALUES(9, zeroblob(8192))")?;
        let _ = began.send(());
        let _ = wait.recv();
        Ok(Vec::new())
    });
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    let batch = [insert_padded(1), insert_padded(2), insert_padded(3)]
        .map(|call| submit(writer, until, call));
    rounds_until(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == 3
    });
    go.send(()).unwrap();
    // Drive the cluster until the held write and the batch's three have proposed, checking
    // `last >= base + 4` after EVERY single leader `run_step` so a trailing `run_step(None)` in
    // the same round cannot drain the batch's 3-entry append out of `core.raft.messages()`.
    for _ in 0..ROUNDS {
        if last(&driven, leader) >= base + 4 {
            break;
        }
        if pump.drive_until(driven.until()) == 0 {
            std::thread::park_timeout(POLL);
        }
        for idx in 0..clients.len() {
            let (owner, inputs) = driven.owners.get_mut(idx).unwrap().as_mut().unwrap();
            while let Ok(input) = inputs.try_recv() {
                owner.run_step(Some(input), Some(inputs)).unwrap();
                if idx == leader
                    && owner.replica.core().raft.log().last_index().unwrap() >= base + 4
                {
                    break;
                }
            }
            if idx == leader && owner.replica.core().raft.log().last_index().unwrap() >= base + 4 {
                break;
            }
            owner.run_step(None, Some(inputs)).unwrap();
            if idx == leader && owner.replica.core().raft.log().last_index().unwrap() >= base + 4 {
                break;
            }
        }
    }
    assert!(last(&driven, leader) >= base + 4, "batch did not propose");
    let carried = driven
        .owner(leader)
        .replica
        .core()
        .raft
        .messages()
        .iter()
        .map(|message| message.entries.len())
        .max();
    assert_eq!(carried, Some(3), "the batch's appends wait in the core");
    let term = driven.owner(leader).replica.term();
    let wire = RECORD_BYTES + entry + entry / 2;
    let mut held = lower_wire(&fed, &budget, limit, wire);
    driven.advance_tick(leader);
    driven.step();
    let lowered = driven.owner(leader).control.wire.load(Ordering::Acquire);
    assert!(
        lowered >= RECORD_BYTES + entry && lowered < RECORD_BYTES + 2 * entry,
        "the rebound held the wire to one entry: {lowered} of {entry}"
    );
    pump.lost.clear();
    // Each call holds a request's room of the queues until it is answered.
    assert!(driven.answer(&mut pump, &first).unwrap().token.is_some());
    for answer in &batch {
        assert!(driven.answer(&mut pump, answer).unwrap().token.is_some());
    }
    // The held write's and the batch's three, sent it on the leader's beats: a call waiting now
    // would hold the lowered queues' room, which the three members share here.
    let caught_up = |driven: &Driven| driven.owner(lagging).replica.applied().index >= base + 4;
    for _ in 0..ROUNDS {
        if caught_up(&driven) {
            break;
        }
        held = lower_wire(&fed, &budget, held, wire);
        driven.advance_tick(leader);
        driven.round(&mut pump);
    }
    assert!(caught_up(&driven), "the lagging follower caught up");
    assert!(driven.owner(leader).replica.is_leader(), "still the leader");
    assert_eq!(driven.owner(leader).replica.term(), term, "in its term");
    for owner in 0..clients.len() {
        catch_up(&mut driven, &mut pump, &clients, leader, owner);
    }
    driven.drain_held_reads(&mut pump);
    for client in &clients {
        let held = client
            .read_local(Instant::now() + HANG_READ, values)
            .unwrap();
        assert_eq!(held, vec![1, 2, 3, 5, 9]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// The bytes of the forward (`MsgPropose`) owner `owner` has queued to send, if one waits there.
fn forward_queued<F: BlockFile + 'static>(driven: &Driven<F>, owner: usize) -> Option<usize> {
    let outgoing = driven.owner(owner).control.outgoing.lock().unwrap();
    outgoing
        .messages
        .iter()
        .find(|queued| matches!(queued.kind, hyper_raft::proto::MessageType::MsgPropose))
        .map(|queued| queued.outbound.bytes.len())
}

/// C4 (replication.md, "Decision (C4)"; QB.1, AC-T1.10.R1): a rebound that lowers a wire record's
/// bound fences no member over a record its core built before it and its durable shell still
/// holds. A follower's records leave only once its log's writes before them are durable
/// (hyper-raft's I1), so its core gives a forward up to the shell, which holds it behind a flush.
/// Do: three members on the test's memory budget, each log behind its own gate, member 1 their
/// leader with its write slot off (under the slot the leader appends nothing while a follower's
/// write runs, so the follower's log would have nothing to flush); a follower's write held on its
/// worker once it began; the follower's flushes held, and an insert at the leader whose append the
/// follower's log takes and holds; the follower's write let go, and steps until its forward waits
/// in its shell behind that flush, none in its core; the budget lowered so the follower's next
/// rebound holds its wire to half an insert's entry, its clock moved a tick, it stepped alone, and
/// the budget set back; then the flush let go. Expect: the rebound lowered the follower's wire
/// below the forward; the forward leaves the follower and no step fences it; once its clock moves
/// again and its wire is back, its write answered `Serialization` (the leader's insert took its
/// base: replication.md, "the write slot") and the leader's with its token; every member holds the
/// leader's rows alone.
#[test]
fn c4_a_wire_lowered_under_a_followers_forward_held_behind_its_flush_never_fences_it() {
    let limit = crate::memory::process()
        .room(crate::memory::Use::Queues)
        .unwrap();
    let fed = crate::memory::tests::Fed::new(Some(limit), None);
    let (budget, _unset) = crate::memory::tests::budget(&fed);
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients: Vec<Client> = (0..3)
        .map(|i| {
            driven.open_gated(
                dir.path(),
                u64::try_from(i + 1).unwrap(),
                vec![1, 2, 3],
                Durability::Persisted,
                powers.get(i).unwrap(),
                gates.get(i).unwrap(),
            )
        })
        .collect();
    let mut pump = Pump::new(&clients);
    // The relay holds each record to member 1's wire (`Pump`): the leader's, which no rebound here
    // lowers.
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    assert_eq!(leader, 0);
    let (follower, gate) = (1, gates.get(1).unwrap());
    let writer = clients.get(leader).unwrap();
    let made = driven.call(&mut pump, writer, |db: &mut Db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    assert_eq!(made, Ok(Vec::new()));
    let before = last(&driven, leader);
    assert_eq!(driven.call(&mut pump, writer, insert(5)), Ok(Vec::new()));
    // An insert's entry as a page counts it: its fixed bytes, its context and its data.
    let entry = {
        let log = driven.owner(leader).replica.core().raft.log();
        log.entries(before + 1, u64::MAX, usize::MAX)
            .unwrap()
            .iter()
            .take(usize::try_from(last(&driven, leader) - before).unwrap())
            .map(|entry| {
                hyper_raft::wire::ENTRY_FIXED_BYTES + entry.context.len() + entry.data.len()
            })
            .max()
            .unwrap()
    };
    let applied = writer.handle().status().unwrap().applied;
    driven.follow(&mut pump, &clients, applied);
    driven.owner_mut(leader).slot_off = true;
    let ran = Arc::new(AtomicUsize::new(0));
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let until = driven.until() + Duration::from_secs(3600);
    let at_follower = submit(
        clients.get(follower).unwrap(),
        until,
        held(&ran, began, wait),
    );
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    gate.hold();
    let base = last(&driven, leader);
    let at_leader = submit(writer, until, insert(9));
    rounds_until(&mut driven, &mut pump, |driven| {
        gate.waiting()
            && last(driven, follower) > base
            && driven.owner(follower).replica.in_flight() > 0
    });
    go.send(()).unwrap();
    rounds_until(&mut driven, &mut pump, |driven| {
        let owner = driven.owner(follower);
        owner
            .pending
            .as_ref()
            .is_some_and(|pending| matches!(pending.phase, Phase::Proposed(_)))
            && owner.replica.core().raft.messages().is_empty()
    });
    assert!(gate.waiting(), "the follower's flush is still held");
    assert_eq!(
        forward_queued(&driven, follower),
        None,
        "the forward waits in the follower's shell"
    );
    let high = driven.owner(follower).control.wire.load(Ordering::Acquire);
    // The follower steps alone into its rebound: another owner's step between the budget's
    // reading and that rebound may end a call, giving back the request's room it held of the
    // queues, which would raise the wire the rebound states.
    lower_wire(&fed, &budget, limit, RECORD_BYTES + entry / 2);
    driven.advance_tick(follower);
    driven.owner_mut(follower).run_step(None, None).unwrap();
    fed.set(Some(limit), None);
    let lowered = driven.owner(follower).control.wire.load(Ordering::Acquire);
    assert!(
        lowered < high,
        "the rebound lowered the wire: {lowered} of {high}"
    );
    gate.release();
    let mut forward = None;
    for _ in 0..ROUNDS {
        forward = forward_queued(&driven, follower);
        if forward.is_some() {
            break;
        }
        driven.round(&mut pump);
    }
    let forward = forward.expect("the follower's forward never left it");
    assert!(
        forward > lowered && forward <= high,
        "the forward ({forward} bytes) was built under {high}, past the wire lowered to {lowered}"
    );
    // Its clock moves again and its wire is back: the leader's append of its entry reaches it.
    driven.advance_tick(follower);
    driven.step();
    assert!(driven.owner(follower).control.wire.load(Ordering::Acquire) >= forward);
    let answered = driven.settle(&mut pump, &at_follower);
    assert!(
        matches!(answered, Err(Refusal::Serialization { .. })),
        "{answered:?}"
    );
    assert!(
        driven
            .answer(&mut pump, &at_leader)
            .unwrap()
            .token
            .is_some()
    );
    assert_eq!(
        ran.load(Ordering::Relaxed),
        1,
        "the follower's write ran once"
    );
    let applied = writer.handle().status().unwrap().applied;
    driven.follow(&mut pump, &clients, applied);
    driven.drain_held_reads(&mut pump);
    for client in &clients {
        let held = client
            .read_local(Instant::now() + HANG_READ, values)
            .unwrap();
        assert_eq!(held, vec![5, 9]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; CP-T1.13, AC-T1.10.R1, AC-T1.10.R4, QB.1, AC-QB.1.2):
/// pre-draining consecutive leading `Input::Submit` envelopes before `ReadIndex` +
/// `waiting.fence()` eliminates the 1,31 sawtooth while preserving strict FIFO ordering across
/// non-`Submit` inputs and pause/unpause backlogs.
/// Do:
/// (1) Pre-queue 32 writes on an idle leader; drive and expect ONE batch of 32 (`batched == 31`),
///     contiguous tokens, one `MsgAppend` carrying all 32 entries to each follower, all 32 rows
///     on every member.
/// (2) Pre-queue 5 writes, a non-`Submit` (`Receive`), and 3 more writes on an idle leader; step
///     once and expect only the first 5 taken (4 waiting, fenced), the `Receive` stopped draining
///     and queued ahead of writes 6..8, processed strictly before them; batch 1 has 5 writes and
///     batch 2 has 3 writes.
/// (3) Pause via `Egress::Pause`, queue `[Submit 1..3, Receive, Submit 4..5]` into `paused_inputs`,
///     buffer `[Submit 6..7]` in the channel, unpause, and step once; expect only `Submit 1..3`
///     taken from `paused_inputs`, `Receive` left at `paused_inputs.front()` without touching the
///     channel, `Receive` executed strictly before `Submit 4..7`, and all 7 writes committed in
///     strict FIFO order.
#[test]
fn c4_pre_drain_batches_32_submits_on_round_1_and_stops_at_non_submit_in_strict_fifo_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db: &mut Db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    assert!(driven.answer(&mut pump, &made).is_ok(), "the table made");
    driven.quiet(&mut pump);

    // Part 1: 32 pre-queued submits form ONE batch on round 1 (no 1, 31 sawtooth).
    let seen = Arc::new(std::sync::Mutex::new(Vec::<Seen>::new()));
    let record = Arc::clone(&seen);
    pump.losing = Some(Box::new(move |from, message: &Message| {
        record.lock().unwrap().push(Seen {
            from,
            to: message.to,
            kind: message.msg_type,
            entries: message.entries.iter().map(|entry| entry.index).collect(),
            index: message.index,
            reject: message.reject,
            held: message.held,
        });
        false
    }));
    let batch32: Vec<_> = (1..=32u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    let tokens32: Vec<Token> = batch32
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    assert_eq!(
        driven.owner(leader).batched,
        31,
        "all 32 pre-queued submits must form ONE batch on round 1 (no 1, 31 sawtooth)"
    );
    assert!(
        tokens32
            .windows(2)
            .all(|pair| pair[1].index == pair[0].index + 1),
        "contiguous tokens for 32-write batch: {tokens32:?}"
    );
    let first_idx = tokens32.first().unwrap().index;
    let last_idx = tokens32.last().unwrap().index;
    let id = u64::try_from(leader + 1).unwrap();
    {
        let seen = seen.lock().unwrap();
        for follower in (1..=3u64).filter(|&member| member != id) {
            let appends: Vec<&Seen> = seen
                .iter()
                .filter(|record| {
                    record.from == id
                        && record.to == follower
                        && record.kind == hyper_raft::proto::MessageType::MsgAppend
                        && record
                            .entries
                            .iter()
                            .any(|index| (first_idx..=last_idx).contains(index))
                })
                .collect();
            assert_eq!(
                appends.len(),
                1,
                "one MsgAppend carrying all 32 entries to follower {follower}"
            );
            assert!(
                (first_idx..=last_idx).all(|idx| appends.first().unwrap().entries.contains(&idx)),
                "append carried every entry of the 32-write batch"
            );
        }
    }
    pump.losing = None;
    driven.quiet(&mut pump);

    // Part 2: Non-Submit queued after submit #5 stops pre-draining and stays strictly in FIFO.
    let before_batched = driven.owner(leader).batched;
    let first5: Vec<_> = (41..=45u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    let mut forged = Vec::new();
    Message {
        from: 4,
        to: id,
        ..Message::default()
    }
    .encode(&mut forged);
    let mut non_submit = writer.handle().admit_receive(4, forged, until).unwrap();
    let next3: Vec<_> = (46..=48u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    // Step the leader ONCE with its first queued submit: pre-drain takes submits 2..=5 and stops
    // at `non_submit`, leaving `non_submit` at the head of `paused_inputs` and submits 6..=8 in
    // the channel.
    {
        let (owner, inputs) = driven.owners.get_mut(leader).unwrap().as_mut().unwrap();
        let first = inputs.try_recv().unwrap();
        owner.run_step(Some(first), Some(inputs)).unwrap();
        assert!(owner.pending.is_some(), "submit #1 started ReadIndex");
        assert_eq!(
            owner.waiting.len(),
            4,
            "only submits #2..=#5 pre-drained before non-Submit"
        );
        assert_eq!(
            owner.paused_inputs.len(),
            1,
            "non-Submit stopped pre-drain and parked in paused_inputs"
        );
        assert!(
            matches!(
                owner.paused_inputs.front().map(|e| &e.command),
                Some(Input::Receive { .. })
            ),
            "non-Submit is at the front of paused_inputs"
        );
        assert_eq!(
            non_submit.try_result().unwrap(),
            None,
            "non-Submit has not executed out of order"
        );
        // Next step pops `non_submit` from `paused_inputs` BEFORE submits #6..=#8.
        let sixth = inputs.try_recv().unwrap();
        owner.run_step(Some(sixth), Some(inputs)).unwrap();
        assert!(
            matches!(non_submit.try_result(), Err(Refusal::Invalid { .. })),
            "non-Submit processed strictly before submits #6..=#8"
        );
    }
    let t_first5: Vec<Token> = first5
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    let t_next3: Vec<Token> = next3
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    assert_eq!(
        driven.owner(leader).batched - before_batched,
        6,
        "4 writes joined batch 1 (of 5) and 2 writes joined batch 2 (of 3)"
    );
    assert!(
        t_first5.last().unwrap().index < t_next3.first().unwrap().index,
        "strict FIFO order across non-Submit boundary"
    );
    driven.quiet(&mut pump);

    // Part 3: Pause-then-unpause with non-empty `paused_inputs` backlog keeps strict FIFO order.
    let before_batched = driven.owner(leader).batched;
    driven
        .owner(leader)
        .control
        .egress
        .store(super::super::drain::Egress::Pause.code(), Ordering::Release);
    {
        let mut outgoing = locked(&driven.owner(leader).control.outgoing).unwrap();
        outgoing.bound.messages = 1;
        outgoing.messages.push_back(Queued {
            outbound: Outbound {
                to: 2,
                bytes: vec![0],
                route: Route::Control,
            },
            kind: hyper_raft::proto::MessageType::MsgHeartbeat,
        });
        outgoing.bytes += 1;
    }
    let p_first3: Vec<_> = (51..=53u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    let mut forged2 = Vec::new();
    Message {
        from: 4,
        to: id,
        ..Message::default()
    }
    .encode(&mut forged2);
    let mut p_non_submit = writer.handle().admit_receive(4, forged2, until).unwrap();
    let p_mid2: Vec<_> = (54..=55u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    // Drain all 6 paused inputs into `paused_inputs` while paused.
    {
        let (owner, inputs) = driven.owners.get_mut(leader).unwrap().as_mut().unwrap();
        while let Ok(env) = inputs.try_recv() {
            owner.run_step(Some(env), Some(inputs)).unwrap();
        }
        assert!(owner.pending.is_none(), "nothing started while paused");
        assert_eq!(
            owner.paused_inputs.len(),
            6,
            "all 6 buffered in paused_inputs"
        );
    }
    // Buffer 2 more submits in the channel before unpausing.
    let p_tail2: Vec<_> = (56..=57u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    // Unpause by clearing the synthetic outgoing hold and restoring default egress.
    {
        let mut outgoing = locked(&driven.owner(leader).control.outgoing).unwrap();
        outgoing.messages.clear();
        outgoing.bytes = 0;
        outgoing.bound.messages = u64::MAX;
    }
    driven.owner(leader).control.egress.store(
        super::super::drain::Egress::DEFAULT.code(),
        Ordering::Release,
    );
    // Step ONCE after unpause: pops Submit 51 from `paused_inputs`, pushes Submit 56 to back of
    // `paused_inputs`, pre-drains Submit 52..=53 from `paused_inputs`, STOPS at `p_non_submit`,
    // and does NOT touch `inputs` (Submit 57 remains untouched in channel!).
    {
        let (owner, inputs) = driven.owners.get_mut(leader).unwrap().as_mut().unwrap();
        let incoming = inputs.try_recv().unwrap();
        owner.run_step(Some(incoming), Some(inputs)).unwrap();
        assert!(owner.pending.is_some(), "Submit 51 started ReadIndex");
        assert_eq!(
            owner.waiting.len(),
            2,
            "only Submits 52..=53 pre-drained from paused_inputs before non-Submit"
        );
        assert!(
            matches!(
                owner.paused_inputs.front().map(|e| &e.command),
                Some(Input::Receive { .. })
            ),
            "p_non_submit remains at front of paused_inputs"
        );
        assert_eq!(
            owner.paused_inputs.len(),
            4,
            "paused_inputs holds [Receive, 54, 55, 56] in exact FIFO order"
        );
        assert_eq!(
            owner.control.room.commands.load(Ordering::Acquire),
            1,
            "Submit 57 stayed untouched in channel while paused_inputs was non-empty"
        );
        assert_eq!(
            p_non_submit.try_result().unwrap(),
            None,
            "p_non_submit waits for its FIFO turn"
        );
        // Next step executes `p_non_submit` BEFORE 54..=57.
        owner.run_step(None, Some(inputs)).unwrap();
        assert!(
            matches!(p_non_submit.try_result(), Err(Refusal::Invalid { .. })),
            "p_non_submit executed in strict FIFO order between 51..=53 and 54..=57"
        );
    }
    let mut all_paused_tokens = Vec::new();
    for answer in p_first3.iter().chain(&p_mid2).chain(&p_tail2) {
        all_paused_tokens.push(driven.answer(&mut pump, answer).unwrap().token.unwrap());
    }
    assert!(
        all_paused_tokens
            .windows(2)
            .all(|pair| pair[0].index < pair[1].index),
        "strict FIFO commit order across pause/unpause: {all_paused_tokens:?}"
    );
    assert_eq!(
        driven.owner(leader).batched - before_batched,
        5,
        "2 writes joined 51..=53 and 3 writes joined 54..=57"
    );
    driven.drain(&mut pump);
    pump.finish();
}

/// Read `(p, q, r, s)` from the four distinct single-row tables used by the chained-base rebase
/// test.
fn pqrs(db: &mut Db) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::new();
    for sql in [
        "SELECT v FROM p_tbl WHERE k = 1",
        "SELECT v FROM q_tbl WHERE k = 1",
        "SELECT v FROM r_tbl WHERE k = 1",
        "SELECT v FROM s_tbl WHERE k = 1",
    ] {
        let mut val = 0u8;
        db.query(sql, [], |row| {
            val = u8::try_from(row.get::<i64>(0).map_err(unavailable)?)?;
            Ok(false)
        })?;
        out.push(val);
    }
    Ok(out)
}

fn rounds_until_captured<F: BlockFile + 'static>(driven: &mut Driven<F>, pump: &mut Pump<'_>) {
    for _ in 0..ROUNDS {
        if pump.captures_ready() {
            return;
        }
        if pump.drive_until(driven.until()) == 0 {
            std::thread::park_timeout(POLL);
        }
        driven.step();
    }
    panic!("captures not ready after {ROUNDS} driven rounds");
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.8.R1, AC-T1.8.R2, T-T1.8.R4, AC-T1.10.R4,
/// CP-T1.13): atomic chained-base `rebase_forward` checks EVERY entry `E_1..=E_k` of a follower's
/// multi-entry forwarded batch against the SAME leader log slice
/// `(E_1.orig_base.index + 1)..=before.index`, NEVER using `E_j`'s chained `base.index`.
/// Do:
/// (1) Conflict case: Follower sends 2-entry chained batch `[E1(base=B, writes P), E2(base=B+1,
///     reads P+Q, writes R=P+Q)]` captured in transit; leader commits `L_{B+1}` writing `Q=50` at
///     index `B+1`; release the captured 2-entry forward. Expect: `rebase_forward` detects `E2`'s
///     conflict against `L_{B+1}`, rebases NEITHER entry (`read_sets_moved == 0`,
///     `read_sets_conflicts.0 > 0`), both `E1` and `E2` are refused `Serialization`, follower is
///     not fenced, and every member holds `(p,q,r,s) = (0, 50, 0, 0)` (stale `E2` NEVER commits).
/// (2) Disjoint positive control: Follower sends the same 2-entry chained batch `[E1(writes P=100),
///     E2(reads P+Q, writes R=P+Q=150)]` captured in transit while leader commits disjoint
///     `L_{B'+1}` writing `S=99`. Expect: `rebase_forward` rebases BOTH entries atomically, both
///     commit with consecutive tokens, and every member holds `(100, 50, 150, 99)`.
#[test]
fn c4_follower_chained_batch_rebase_detects_conflict_on_later_entry_and_never_commits_stale() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let follower = (leader + 1) % clients.len();
    let leader_client = clients.get(leader).unwrap();
    let follower_client = clients.get(follower).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let setup = submit(leader_client, until, |db: &mut Db| {
        db.exec("CREATE TABLE p_tbl(k INTEGER PRIMARY KEY, v INTEGER)")?;
        db.exec("CREATE TABLE q_tbl(k INTEGER PRIMARY KEY, v INTEGER)")?;
        db.exec("CREATE TABLE r_tbl(k INTEGER PRIMARY KEY, v INTEGER)")?;
        db.exec("CREATE TABLE s_tbl(k INTEGER PRIMARY KEY, v INTEGER)")?;
        db.exec("INSERT INTO p_tbl VALUES(1, 0)")?;
        db.exec("INSERT INTO q_tbl VALUES(1, 0)")?;
        db.exec("INSERT INTO r_tbl VALUES(1, 0)")?;
        db.exec("INSERT INTO s_tbl VALUES(1, 0)")?;
        let mut roots = std::collections::BTreeSet::new();
        db.query(
            "SELECT rootpage FROM sqlite_schema WHERE name IN ('p_tbl','q_tbl','r_tbl','s_tbl')",
            [],
            |row| {
                roots.insert(row.get::<i64>(0).map_err(unavailable)?);
                Ok(true)
            },
        )?;
        assert_eq!(roots.len(), 4, "all four tables must occupy distinct pages");
        Ok(Vec::new())
    });
    assert!(driven.answer(&mut pump, &setup).is_ok(), "tables created");
    let applied = leader_client.handle().status().unwrap().applied;
    driven.follow(&mut pump, &clients, applied);
    driven.quiet(&mut pump);

    // Disable write slots so leader can commit L_{B+1} concurrently while follower's 2-entry
    // forwarded MsgPropose is held in transit.
    driven.owner_mut(leader).slot_off = true;

    let forward_entries = Arc::new(std::sync::Mutex::new(Vec::<usize>::new()));
    let record_fwd = Arc::clone(&forward_entries);
    let follower_id = u64::try_from(follower + 1).unwrap();
    pump.losing = Some(Box::new(move |from, message: &Message| {
        if from == follower_id && message.msg_type == hyper_raft::proto::MessageType::MsgPropose {
            record_fwd.lock().unwrap().push(message.entries.len());
        }
        false
    }));

    // Part 1: Conflict on E2 against L_{B+1} (writing Q).
    pump.begin_captures(leader, 1);
    let e1 = submit(follower_client, until, |db: &mut Db| {
        db.exec("UPDATE p_tbl SET v = 100 WHERE k = 1")?;
        Ok(Vec::new())
    });
    let e2 = submit(follower_client, until, |db: &mut Db| {
        let mut p = 0i64;
        let mut q = 0i64;
        db.query("SELECT v FROM p_tbl WHERE k = 1", [], |row| {
            p = row.get::<i64>(0).map_err(unavailable)?;
            Ok(false)
        })?;
        db.query("SELECT v FROM q_tbl WHERE k = 1", [], |row| {
            q = row.get::<i64>(0).map_err(unavailable)?;
            Ok(false)
        })?;
        db.exec(&format!("UPDATE r_tbl SET v = {} WHERE k = 1", p + q))?;
        Ok(Vec::new())
    });
    rounds_until_captured(&mut driven, &mut pump);
    assert_eq!(
        *forward_entries.lock().unwrap(),
        vec![2],
        "follower must forward E1 and E2 together in ONE 2-entry MsgPropose"
    );
    // Leader commits L_{B+1} writing Q=50 while the 2-entry forward is captured in transit.
    let l11 = submit(leader_client, until, |db: &mut Db| {
        db.exec("UPDATE q_tbl SET v = 50 WHERE k = 1")?;
        Ok(Vec::new())
    });
    assert!(
        driven.answer(&mut pump, &l11).unwrap().token.is_some(),
        "leader commits L11 writing Q=50"
    );
    let conflicts_before = driven.owner(leader).read_sets_conflicts.0;
    let moved_before = driven.owner(leader).read_sets_moved;
    pump.release_captures();
    assert!(
        matches!(
            driven.answer(&mut pump, &e1),
            Err(Refusal::Serialization { .. })
        ),
        "E1 must be refused Serialization when E2 conflicts against L11"
    );
    assert!(
        matches!(
            driven.answer(&mut pump, &e2),
            Err(Refusal::Serialization { .. })
        ),
        "E2 must be refused Serialization and NEVER commit stale read of Q"
    );
    assert!(
        driven.owner(leader).read_sets_conflicts.0 > conflicts_before,
        "rebase_forward must detect E2's conflict against L11"
    );
    assert_eq!(
        driven.owner(leader).read_sets_moved,
        moved_before,
        "atomic rebase_forward must rebase NEITHER E1 nor E2 on conflict"
    );
    assert!(
        follower_client.handle().status().unwrap().fenced.is_none(),
        "follower must not fence when its chained batch is refused at apply"
    );
    for state in everywhere(&mut driven, &mut pump, &clients, leader, pqrs) {
        assert_eq!(
            state,
            vec![0, 50, 0, 0],
            "stale E2 (100) and orphan E1 must NEVER commit"
        );
    }

    // Part 2: Positive control — leader writes disjoint S=99; both E1 and E2 rebase atomically.
    forward_entries.lock().unwrap().clear();
    let moved_before = driven.owner(leader).read_sets_moved;
    pump.begin_captures(leader, 1);
    let e1_ok = submit(follower_client, until, |db: &mut Db| {
        db.exec("UPDATE p_tbl SET v = 100 WHERE k = 1")?;
        Ok(Vec::new())
    });
    let e2_ok = submit(follower_client, until, |db: &mut Db| {
        let mut p = 0i64;
        let mut q = 0i64;
        db.query("SELECT v FROM p_tbl WHERE k = 1", [], |row| {
            p = row.get::<i64>(0).map_err(unavailable)?;
            Ok(false)
        })?;
        db.query("SELECT v FROM q_tbl WHERE k = 1", [], |row| {
            q = row.get::<i64>(0).map_err(unavailable)?;
            Ok(false)
        })?;
        db.exec(&format!("UPDATE r_tbl SET v = {} WHERE k = 1", p + q))?;
        Ok(Vec::new())
    });
    rounds_until_captured(&mut driven, &mut pump);
    assert_eq!(
        *forward_entries.lock().unwrap(),
        vec![2],
        "follower forwards second chained batch as ONE 2-entry MsgPropose"
    );
    let disjoint = submit(leader_client, until, |db: &mut Db| {
        db.exec("UPDATE s_tbl SET v = 99 WHERE k = 1")?;
        Ok(Vec::new())
    });
    assert!(
        driven.answer(&mut pump, &disjoint).unwrap().token.is_some(),
        "leader commits disjoint S=99"
    );
    pump.release_captures();
    let t1 = driven.answer(&mut pump, &e1_ok).unwrap().token.unwrap();
    let t2 = driven.answer(&mut pump, &e2_ok).unwrap().token.unwrap();
    assert_eq!(
        t2.index,
        t1.index + 1,
        "rebased batch commits consecutively"
    );
    assert_eq!(
        driven.owner(leader).read_sets_moved - moved_before,
        2,
        "both entries rebased atomically"
    );
    for state in everywhere(&mut driven, &mut pump, &clients, leader, pqrs) {
        assert_eq!(state, vec![100, 50, 150, 99]);
    }
    pump.losing = None;
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.8.5, AC-T1.8.W1, T-T1.8.W1, AC-T1.10.R4, CP-T1.13,
/// QB.1): a follower in its write slot batches fenced writes into one multi-entry forwarded
/// `MsgPropose`, updates `self.forwarded`, suppresses `close_behind()`, obeys per-entry overhead
/// under `wire_room`, and recovers cleanly when Raft or the link drops a whole forwarded batch.
#[test]
fn c4_follower_batch_respects_wire_room_closes_slot_via_forwarded_and_recovers_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let follower = (leader + 1) % clients.len();
    let leader_client = clients.get(leader).unwrap();
    let follower_client = clients.get(follower).unwrap();
    let follower_id = u64::try_from(follower + 1).unwrap();
    let leader_id = u64::try_from(leader + 1).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(leader_client, until, |db: &mut Db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    assert!(driven.answer(&mut pump, &made).is_ok(), "the table made");
    let before = last(&driven, leader);
    let alone = submit(leader_client, until, insert(5));
    assert!(driven.answer(&mut pump, &alone).is_ok(), "an insert alone");
    let entry_wire = {
        let log = driven.owner(leader).replica.core().raft.log();
        log.entries(before + 1, u64::MAX, usize::MAX)
            .unwrap()
            .iter()
            .take(usize::try_from(last(&driven, leader) - before).unwrap())
            .map(|entry| {
                hyper_raft::wire::ENTRY_FIXED_BYTES + entry.context.len() + entry.data.len()
            })
            .max()
            .unwrap()
    };
    let applied = leader_client.handle().status().unwrap().applied;
    driven.follow(&mut pump, &clients, applied);
    driven.quiet(&mut pump);

    // Part 1: 4 pre-queued writes on follower -> ONE 4-entry MsgPropose, `self.forwarded` updated,
    // trailing `close_behind()` suppressed (ZERO MsgReadIndexResp for the close barrier!).
    let seen_forwards = Arc::new(std::sync::Mutex::new(Vec::<(usize, usize, Vec<u8>)>::new()));
    let seen_close_resps = Arc::new(AtomicUsize::new(0));
    let seen_closes = Arc::new(AtomicUsize::new(0));
    {
        let fwd = Arc::clone(&seen_forwards);
        let closes = Arc::clone(&seen_closes);
        let close_resps = Arc::clone(&seen_close_resps);
        pump.losing = Some(Box::new(move |from, message: &Message| {
            if from == follower_id && message.msg_type == hyper_raft::proto::MessageType::MsgPropose
            {
                let last_ctx = message
                    .entries
                    .last()
                    .and_then(|e| e.context.get(..CONTEXT_BYTES))
                    .unwrap_or(&[])
                    .to_vec();
                fwd.lock()
                    .unwrap()
                    .push((message.entries.len(), message.encoded_len(), last_ctx));
            }
            if from == follower_id
                && message.msg_type == hyper_raft::proto::MessageType::MsgReadIndex
                && message.entries.first().is_some_and(|e| reads(&e.data))
            {
                closes.fetch_add(1, Ordering::Relaxed);
            }
            if from == leader_id
                && message.to == follower_id
                && message.msg_type == hyper_raft::proto::MessageType::MsgReadIndexResp
                && message.entries.first().is_some_and(|e| reads(&e.data))
            {
                close_resps.fetch_add(1, Ordering::Relaxed);
            }
            false
        }));
    }
    let four: Vec<_> = (1..=4u8)
        .map(|n| submit(follower_client, until, insert(n)))
        .collect();
    let tokens: Vec<Token> = four
        .iter()
        .map(|answer| driven.answer(&mut pump, answer).unwrap().token.unwrap())
        .collect();
    driven.quiet(&mut pump);
    assert_eq!(
        driven.owner(follower).batched,
        3,
        "three writes joined the follower's batch"
    );
    assert!(
        tokens
            .windows(2)
            .all(|pair| pair[1].index == pair[0].index + 1),
        "contiguous tokens: {tokens:?}"
    );
    {
        let fwds = seen_forwards.lock().unwrap();
        assert_eq!(fwds.len(), 1, "one multi-entry forwarded MsgPropose");
        assert_eq!(fwds[0].0, 4, "carried all 4 entries");
        assert_eq!(
            driven.owner(leader).forwarded.get(&follower_id),
            Some(&fwds[0].2),
            "leader recorded forwarded batch identity for close_behind suppression"
        );
    }
    assert_eq!(
        seen_closes.load(Ordering::Relaxed),
        1,
        "follower sent trailing close_behind barrier"
    );
    assert_eq!(
        seen_close_resps.load(Ordering::Relaxed),
        0,
        "leader suppressed trailing close_behind barrier via follows()"
    );
    assert!(
        !driven.owner(leader).slots.holds(),
        "write slot closed cleanly"
    );

    // Part 2: Wire framing safety under `wire_room` on follower (room for 2 entries, NOT 3).
    seen_forwards.lock().unwrap().clear();
    let saved_wire = driven.owner(follower).control.wire.load(Ordering::Acquire);
    let tight_wire = RECORD_BYTES + 2 * entry_wire + entry_wire / 2;
    driven
        .owner(follower)
        .control
        .wire
        .store(tight_wire, Ordering::Release);
    let bounded4: Vec<_> = (11..=14u8)
        .map(|n| submit(follower_client, until, insert(n)))
        .collect();
    let res: Vec<Result<bool, Refusal>> = bounded4
        .iter()
        .map(|answer| {
            driven
                .answer(&mut pump, answer)
                .map(|answered| answered.token.is_some())
        })
        .collect();
    driven
        .owner(follower)
        .control
        .wire
        .store(saved_wire, Ordering::Release);
    assert!(matches!(res.first(), Some(Ok(true))), "{res:?}");
    assert!(matches!(res.get(1), Some(Ok(true))), "{res:?}");
    assert!(
        matches!(res.get(2), Some(Err(Refusal::Serialization { .. }))),
        "third write past tight wire_room refused Serialization: {res:?}"
    );
    assert!(
        matches!(res.get(3), Some(Ok(true))),
        "fourth write waited and committed in next batch: {res:?}"
    );
    {
        let fwds = seen_forwards.lock().unwrap();
        assert!(
            fwds.iter()
                .all(|(_, wire_bytes, _)| *wire_bytes <= tight_wire),
            "every forwarded MsgPropose stayed within wire_room ({tight_wire}): {fwds:?}"
        );
        assert_eq!(
            fwds.first().unwrap().0,
            2,
            "first forward carried 2 entries"
        );
    }
    assert!(
        follower_client.handle().status().unwrap().fenced.is_none(),
        "follower never fenced under tight wire_room"
    );
    driven.quiet(&mut pump);

    // Part 3a: Clean recovery when local Raft refuses a multi-entry follower batch (full budget).
    pump.losing = None;
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel();
    let held_first = submit(follower_client, until, move |db: &mut Db| {
        db.exec("INSERT INTO member_items VALUES(zeroblob(8192))")?;
        let _ = began.send(());
        let _ = wait.recv();
        Ok(Vec::new())
    });
    let held_second = submit(follower_client, until, insert(22));
    let held_third = submit(follower_client, until, insert(23));
    rounds_until(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    let filled = {
        let budget = driven.owner_mut(follower).replica.budget_mut();
        // Leave exact budget room for `end_slot`'s read-barrier close, not the 3-entry batch.
        let room = hyper_durable::Budget::room(budget).unwrap();
        let charge = u64::try_from(room.saturating_sub(CONTEXT_BYTES + 1)).unwrap();
        hyper_durable::Budget::charge(budget, charge);
        charge
    };
    go.send(()).unwrap();
    for _ in 0..ROUNDS {
        if !driven.owner(follower).sessions.out {
            break;
        }
        std::thread::park_timeout(POLL);
        driven.step();
    }
    hyper_durable::Budget::release(driven.owner_mut(follower).replica.budget_mut(), filled);
    let ans1 = driven.answer(&mut pump, &held_first).map(|a| a.token);
    assert!(
        matches!(ans1, Err(Refusal::Unavailable(_))),
        "first write refused Unavailable when budget dropped batch: got {ans1:?}"
    );
    assert!(
        matches!(
            driven.answer(&mut pump, &held_second),
            Err(Refusal::Serialization { .. })
        ),
        "second write refused Serialization when batch proposal dropped"
    );
    assert!(
        matches!(
            driven.answer(&mut pump, &held_third),
            Err(Refusal::Serialization { .. })
        ),
        "third write refused Serialization when batch proposal dropped"
    );
    driven.quiet(&mut pump);
    assert!(
        !driven.owner(leader).slots.holds(),
        "slot closed via end_slot"
    );

    // Part 3b: Clean recovery when the wire drops a whole multi-entry forwarded MsgPropose.
    let dropped_once = Arc::new(AtomicBool::new(false));
    let dropped_flag = Arc::clone(&dropped_once);
    pump.losing = Some(Box::new(move |from, message: &Message| {
        if from == follower_id
            && message.msg_type == hyper_raft::proto::MessageType::MsgPropose
            && !dropped_flag.swap(true, Ordering::AcqRel)
        {
            return true;
        }
        false
    }));
    let lost3: Vec<_> = (31..=33u8)
        .map(|n| submit(follower_client, until, insert(n)))
        .collect();
    // Wait until the follower forwarded (and the link dropped it) and `close_behind()` released
    // the leader's slot!
    rounds_until(&mut driven, &mut pump, |driven| {
        dropped_once.load(Ordering::Acquire)
            && !driven.owner(leader).slots.holds()
            && driven
                .owner(follower)
                .pending
                .as_ref()
                .is_some_and(|p| matches!(p.phase, Phase::Proposed(_)))
    });
    pump.losing = None;
    // Leader can commit immediately because `close_behind()` released the follower's slot!
    let leader_ok = submit(leader_client, until, insert(40));
    assert!(
        driven
            .answer(&mut pump, &leader_ok)
            .unwrap()
            .token
            .is_some(),
        "leader unblocked immediately by close_behind after dropped forward"
    );
    // Transfer leadership to the third member: resolves the dropped batch cleanly with
    // `UnknownOutcome` and lets the follower recover and write again.
    let next_leader = (follower + 1) % clients.len();
    let next_id = u64::try_from(next_leader + 1).unwrap();
    driven.owner_mut(leader).replica.transfer(next_id).unwrap();
    for answer in &lost3 {
        assert_eq!(
            driven.answer(&mut pump, answer).map(|_| ()),
            Err(Refusal::UnknownOutcome),
            "every write in dropped multi-entry forward resolves cleanly on term change"
        );
    }
    let recovered = submit(follower_client, until, insert(41));
    assert!(
        driven
            .answer(&mut pump, &recovered)
            .unwrap()
            .token
            .is_some(),
        "follower recovers cleanly and commits after dropped multi-entry forward"
    );
    for vals in everywhere(&mut driven, &mut pump, &clients, next_leader, values) {
        assert_eq!(vals, vec![1, 2, 3, 4, 5, 11, 12, 14, 40, 41]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.8.5, AC-T1.10.R1, AC-T1.10.R4, CP-T1.13): `expire`
/// never acknowledges a chained write `Ok` from index coverage alone.
/// Do:
/// (1a) Leader/term change overwriting `i + 1` after `E1@i` was answered on commit
///      (`Phase::Answered`) with `[E2(Proposed), H3(Held), E4(Proposed)]` behind it and a stale
///      term; run `expire`. Expect: `E2` and `E4` answered `UnknownOutcome` (never `Ok`), `H3`
///      refused `Serialization`, `pending` cleared.
/// (1b) Promoted `Phase::Proposed` with `chained_index: Some(applied)` and stale term; run
///      `expire`. Expect: `UnknownOutcome` (never `Ok`), `pending` cleared.
/// (2a) Same term and same leader, snapshot covering unmatched `Phase::Proposed` behind
///      `Phase::Answered` (`[E2(Proposed), H3(Held), E4(Proposed)]`); run `expire`. Expect: `E2`
///      and `E4` answered `UnknownOutcome` (never `Ok`), `H3` refused `Serialization`, `pending`
///      cleared so the follower never deadlocks.
/// (2b) Same term and same leader, snapshot covering `Phase::RefusedChained` behind a refused
///      `Phase::Answered`; run `expire`. Expect: `UnknownOutcome` (never `Ok`), `pending` cleared.
/// (3)  Positive control: `Staging::Answered` behind `Phase::Answered` (exact-context commit
///      verdict already recorded) followed by `Staging::Held(Ok(..))` covered by `applied`; run
///      `expire`. Expect: both answered entries advance cleanly, `Held` answers `Ok`, `pending`
///      cleared.
/// (4)  Positive control: uncovered `Phase::Answered { index: applied + 1 }` with stale term;
///      run `expire`. Expect: `pending` survives the term change and its tail is not ended early.
#[test]
fn c4_expire_fails_closed_on_unmatched_chained_writes_across_term_change_and_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let follower = (leader + 1) % clients.len();
    let actor = driven.owner_mut(follower);
    let at = (actor.clock)();
    actor.at = at;
    let applied = actor.replica.applied().index;
    assert!(applied >= 1, "election applied at least one entry");
    let term = actor.replica.term();
    let current_leader = actor.replica.leader();
    let reservation = |control: &Arc<Control>| Reservation::none(&control.room);

    // Case 1a: stale term after E1@applied-1 answered on commit; E2 at applied never committed.
    let (e2_tx, e2_rx) = mpsc::sync_channel(1);
    let (h3_tx, h3_rx) = mpsc::sync_channel(1);
    let (e4_tx, e4_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-stale-term".to_vec(),
        term: term.saturating_sub(1),
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: applied - 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([
            Staged {
                context: b"never-committed-e2".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(e2_tx),
                state: Staging::Proposed(Answer::Called(Box::new(()))),
                _reservation: reservation(&actor.control),
            },
            Staged {
                context: b"held-h3".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(h3_tx),
                state: Staging::Held(Ok(Answered {
                    answer: Answer::Called(Box::new(())),
                    token: None,
                })),
                _reservation: reservation(&actor.control),
            },
            Staged {
                context: b"never-committed-e4".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(e4_tx),
                state: Staging::Proposed(Answer::Called(Box::new(()))),
                _reservation: reservation(&actor.control),
            },
        ]),
    });
    actor.expire().unwrap();
    assert_eq!(
        e2_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "case 1a: unmatched chained E2 on stale term must fail closed with UnknownOutcome"
    );
    assert!(
        matches!(
            h3_rx.try_recv().unwrap(),
            Err(Refusal::Serialization { .. })
        ),
        "case 1a: Held write behind unmatched E2 must be refused Serialization"
    );
    assert_eq!(
        e4_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "case 1a: trailing Proposed E4 on stale term must fail closed with UnknownOutcome"
    );
    assert!(actor.pending.is_none(), "case 1a: pending cleared");

    // Case 1b: already-promoted Phase::Proposed with chained_index == Some(applied) and stale term.
    let (p_tx, p_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"promoted-stale-term".to_vec(),
        term: term.saturating_sub(1),
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: Some(p_tx),
        phase: Phase::Proposed(Answer::Called(Box::new(()))),
        chained_index: Some(applied),
        _reservation: reservation(&actor.control),
        batch: VecDeque::new(),
    });
    actor.expire().unwrap();
    assert_eq!(
        p_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "case 1b: promoted chained write on stale term must fail closed with UnknownOutcome"
    );
    assert!(actor.pending.is_none(), "case 1b: pending cleared");

    // Case 2a: same term & leader, snapshot covers unmatched Proposed write behind Answered head.
    let (s2_tx, s2_rx) = mpsc::sync_channel(1);
    let (sh_tx, sh_rx) = mpsc::sync_channel(1);
    let (s4_tx, s4_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-same-term-snap".to_vec(),
        term,
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: applied - 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([
            Staged {
                context: b"snap-covered-unmatched-e2".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(s2_tx),
                state: Staging::Proposed(Answer::Called(Box::new(()))),
                _reservation: reservation(&actor.control),
            },
            Staged {
                context: b"snap-covered-held".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(sh_tx),
                state: Staging::Held(Ok(Answered {
                    answer: Answer::Called(Box::new(())),
                    token: None,
                })),
                _reservation: reservation(&actor.control),
            },
            Staged {
                context: b"snap-covered-unmatched-e4".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(s4_tx),
                state: Staging::Proposed(Answer::Called(Box::new(()))),
                _reservation: reservation(&actor.control),
            },
        ]),
    });
    actor.expire().unwrap();
    assert_eq!(
        s2_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "case 2a: snapshot covering unmatched Proposed write must return UnknownOutcome, never Ok"
    );
    assert!(
        matches!(
            sh_rx.try_recv().unwrap(),
            Err(Refusal::Serialization { .. })
        ),
        "case 2a: Held write behind snapshot-covered unmatched write must be voided"
    );
    assert_eq!(
        s4_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "case 2a: trailing Proposed write behind snapshot-covered unmatched write must return UnknownOutcome"
    );
    assert!(
        actor.pending.is_none(),
        "case 2a: pending cleared so follower is not deadlocked"
    );

    // Case 2b: same term & leader, snapshot covers RefusedChained write behind refused Answered head.
    let (rc_tx, rc_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-refused-snap".to_vec(),
        term,
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Err(voided()),
            index: applied - 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([Staged {
            context: b"snap-covered-refused-chained".to_vec(),
            until: at + Duration::from_secs(3600),
            application: None,
            response: Some(rc_tx),
            state: Staging::Proposed(Answer::Called(Box::new(()))),
            _reservation: reservation(&actor.control),
        }]),
    });
    actor.expire().unwrap();
    assert_eq!(
        rc_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "case 2b: snapshot covering RefusedChained write must fail closed with UnknownOutcome"
    );
    assert!(actor.pending.is_none(), "case 2b: pending cleared");

    // Case 3: positive control — exact-context Staging::Answered covered by snapshot advances
    // cleanly and allows a Held write behind it to answer Ok.
    let (ok_held_tx, ok_held_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-answered-exact".to_vec(),
        term,
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: applied - 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([
            Staged {
                context: b"tail-answered-exact".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: None,
                state: Staging::Answered {
                    result: Ok(()),
                    index: applied,
                },
                _reservation: reservation(&actor.control),
            },
            Staged {
                context: b"held-after-answered".to_vec(),
                until: at + Duration::from_secs(3600),
                application: None,
                response: Some(ok_held_tx),
                state: Staging::Held(Ok(Answered {
                    answer: Answer::Called(Box::new(())),
                    token: None,
                })),
                _reservation: reservation(&actor.control),
            },
        ]),
    });
    actor.expire().unwrap();
    assert!(
        ok_held_rx.try_recv().unwrap().is_ok(),
        "case 3: Held write behind exact-context Staging::Answered answers Ok"
    );
    assert!(actor.pending.is_none(), "case 3: pending cleared");

    // Case 4: positive control — uncovered Phase::Answered survives a term change.
    let (surv_tx, surv_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-uncovered".to_vec(),
        term: term.saturating_sub(1),
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: applied + 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([Staged {
            context: b"tail-waiting".to_vec(),
            until: at + Duration::from_secs(3600),
            application: None,
            response: Some(surv_tx),
            state: Staging::Proposed(Answer::Called(Box::new(()))),
            _reservation: reservation(&actor.control),
        }]),
    });
    actor.expire().unwrap();
    assert!(
        actor
            .pending
            .as_ref()
            .is_some_and(|p| matches!(p.phase, Phase::Answered { .. })),
        "case 4: uncovered Phase::Answered head survives term change"
    );
    assert!(
        matches!(surv_rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "case 4: tail behind uncovered Phase::Answered head is not prematurely answered"
    );
    actor.pending = None;
    driven.drain(&mut pump);
    pump.finish();
}

/// C4 (replication.md, "Decision (C4)"; AC-T1.8.5, AC-T1.10.R4, CP-T1.13): when a snapshot
/// covers `Phase::Answered` at index `i` and `drive()` applies index `i + 1` in the same step,
/// `release()` advances `Phase::Answered` before matching `output.answers`, answering the chained
/// write `Ok` ONLY when `output.answers`'s context matches it exactly and failing closed in
/// `expire()` when a different context applied at `i + 1`.
#[test]
fn c4_release_advances_snapshot_covered_answered_head_before_matching_next_applied_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let follower = (leader + 1) % clients.len();
    let actor = driven.owner_mut(follower);
    let at = (actor.clock)();
    actor.at = at;
    let applied = actor.replica.applied().index;
    assert!(applied >= 1);
    let term = actor.replica.term();
    let current_leader = actor.replica.leader();
    let reservation = |control: &Arc<Control>| Reservation::none(&control.room);

    // Part 1: exact context match at `applied` after snapshot covered `applied - 1` -> Ok(token).
    let (ok_tx, ok_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-covered-by-snap".to_vec(),
        term,
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: applied - 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([Staged {
            context: b"exact-match-e2".to_vec(),
            until: at + Duration::from_secs(3600),
            application: None,
            response: Some(ok_tx),
            state: Staging::Proposed(Answer::Called(Box::new(()))),
            _reservation: reservation(&actor.control),
        }]),
    });
    let mut output = Output::default();
    output.answers.push(crate::replication::Applied {
        index: applied,
        time: Some(777),
        context: b"exact-match-e2".to_vec(),
        result: Ok(()),
    });
    actor.release(output).unwrap();
    let answered = ok_rx
        .try_recv()
        .unwrap()
        .expect("exact context match in release must answer Ok");
    assert_eq!(
        answered.token,
        Some(Token {
            micros: 777,
            index: applied,
        })
    );
    assert!(actor.pending.is_none());

    // Part 2: different context applied at `applied` -> release does NOT match, expire fails closed.
    let (miss_tx, miss_rx) = mpsc::sync_channel(1);
    actor.pending = Some(Pending {
        context: b"head-covered-by-snap-2".to_vec(),
        term,
        leader: current_leader,
        until: at + Duration::from_secs(3600),
        namespace: String::new(),
        author: Author::Application(None),
        response: None,
        phase: Phase::Answered {
            result: Ok(()),
            index: applied - 1,
        },
        chained_index: None,
        _reservation: reservation(&actor.control),
        batch: VecDeque::from([Staged {
            context: b"expected-e2".to_vec(),
            until: at + Duration::from_secs(3600),
            application: None,
            response: Some(miss_tx),
            state: Staging::Proposed(Answer::Called(Box::new(()))),
            _reservation: reservation(&actor.control),
        }]),
    });
    let mut output2 = Output::default();
    output2.answers.push(crate::replication::Applied {
        index: applied,
        time: Some(888),
        context: b"other-leaders-entry".to_vec(),
        result: Ok(()),
    });
    actor.release(output2).unwrap();
    assert!(
        matches!(miss_rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "mismatched context at index must not be answered by release"
    );
    actor.expire().unwrap();
    assert_eq!(
        miss_rx.try_recv().unwrap().map(|_| ()),
        Err(Refusal::UnknownOutcome),
        "mismatched entry at chained index must fail closed with UnknownOutcome in expire"
    );
    assert!(actor.pending.is_none());
    driven.drain(&mut pump);
    pump.finish();
}

/// Member `member`'s progress at the leader `leader`: its state, and the point it is known to
/// hold.
fn progress_of(
    driven: &Driven,
    leader: usize,
    member: u64,
) -> (hyper_raft::progress::ProgressState, u64) {
    let raft = &driven.owner(leader).replica.core().raft;
    let (_, progress) = raft.tracker().iter().find(|(id, _)| *id == member).unwrap();
    (progress.state, progress.matched.max(progress.held))
}

/// Owner 0 elected of the three `clients`, member_items made and every member caught up, then
/// member 3 cut off: the leader and member 3's last index as it was cut off.
fn cut_after_a_table(driven: &mut Driven, pump: &mut Pump<'_>, clients: &[Client]) -> (usize, u64) {
    let leader = driven.elect(pump, clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let made = submit(writer, driven.until() + Duration::from_secs(3600), |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(pump, &made).unwrap();
    for owner in 0..clients.len() {
        catch_up(driven, pump, clients, leader, owner);
    }
    quiet(driven, pump);
    let behind = last(driven, 2);
    pump.lost.push(3);
    (leader, behind)
}

/// The image a leader's compaction weighs its log against (`Actor::compact_keep`): its last, or
/// the one it opened with before it made one.
fn image_of(driven: &Driven, leader: usize) -> u64 {
    let machine = driven.owner(leader).replica.machine();
    match machine.imaged_bytes() {
        0 => hyper_durable::StateMachine::image_bytes(machine).unwrap_or(0),
        bytes => bytes,
    }
}

/// rev-w3d1-r2-claude P3 (replication.md, "Decision (C4)": a follower's batched entries reach it
/// on its appends; Ongaro's thesis §5.1.2; AC-CT.1.1, T-CT.1.4, AC-T1.8.L1, CP-T1.13): a
/// leader's scheduled compaction keeps the tail a live follower it replicates to still lacks, and
/// none for one it only probes or its detector suspects. Do: three members, member 1 leading,
/// member_items made; member 3 cut off; one insert committed by the other two; the leader's
/// database log flushed. Expect: member 3 replicating and holding less than the leader made
/// durable, the leader keeps exactly the entries past what member 3 holds through its durable
/// point; with member 3 suspected, none, and its tail again once trusted; once member 3 is
/// reported unreachable (probing), none.
#[test]
fn c4_compaction_keeps_a_replicating_followers_tail_and_none_for_a_probing_or_suspected_one() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let (leader, behind) = cut_after_a_table(&mut driven, &mut pump, &clients);
    let writer = clients.get(leader).unwrap();
    let made = submit(
        writer,
        driven.until() + Duration::from_secs(3600),
        insert(1),
    );
    driven.answer(&mut pump, &made).unwrap();
    driven.flushed(&mut pump, leader);
    let durable =
        hyper_durable::StateMachine::durable(driven.owner(leader).replica.machine()).index;
    assert!(
        behind < durable,
        "member 3 holds {behind}, the leader made {durable} durable (image {})",
        image_of(&driven, leader)
    );
    let (state, holds) = progress_of(&driven, leader, 3);
    assert_eq!(state, hyper_raft::progress::ProgressState::Replicate);
    assert_eq!(
        holds, behind,
        "member 3 is known to hold what it held as it was cut off"
    );
    assert_eq!(
        driven.owner(leader).compact_keep(),
        durable - behind,
        "the leader keeps member 3's missing tail through its durable point (image {})",
        image_of(&driven, leader)
    );
    driven
        .owner_mut(leader)
        .heard(Verdict::Suspected(3))
        .unwrap();
    assert_eq!(
        driven.owner(leader).compact_keep(),
        0,
        "a suspected member's tail is never kept"
    );
    driven.owner_mut(leader).heard(Verdict::Trusted(3)).unwrap();
    assert_eq!(driven.owner(leader).compact_keep(), durable - behind);
    driven
        .owner_mut(leader)
        .replica
        .report_unreachable(3)
        .unwrap();
    let (state, _) = progress_of(&driven, leader, 3);
    assert_eq!(state, hyper_raft::progress::ProgressState::Probe);
    assert_eq!(
        driven.owner(leader).compact_keep(),
        0,
        "a probed member's tail is never kept"
    );
    driven.drain(&mut pump);
    pump.finish();
}

/// rev-w3d1-r2-claude P3 (replication.md, "Decision (C4)"; Ongaro's thesis §5.1.2: a log past its
/// image times the expansion is due; AC-CT.1.1, T-CT.1.4, AC-T1.8.L1, CP-T1.13): a follower
/// behind the leader by more than one compaction's threshold never pins the leader's log, live
/// and replicating as it is. Do: three members, member 1 leading, member_items made; member 3 cut
/// off; a row of the leader's image's size written, then rewritten on the other two, each
/// answered and flushed, until the leader's log starts past member 3's match. Expect: it does,
/// with member 3 still replicating, before the writes past member 3 carry twice the leader's
/// image and one row more.
#[test]
fn c4_compaction_keeps_no_tail_for_a_replicating_follower_behind_past_its_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::new();
    let clients: Vec<Client> = (1..=3)
        .map(|n| driven.open(dir.path(), n, vec![1, 2, 3], None))
        .collect();
    let mut pump = Pump::new(&clients);
    let (leader, behind) = cut_after_a_table(&mut driven, &mut pump, &clients);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let image = image_of(&driven, leader).max(1);
    let row = image.min(u64::try_from(crate::replication::COMMAND_BYTES / 2).unwrap());
    let writes = image.saturating_mul(2).div_ceil(row).saturating_add(1);
    let mut wrote = 0;
    while driven
        .owner(leader)
        .replica
        .core()
        .raft
        .log()
        .first_index()
        .unwrap()
        <= behind.saturating_add(1)
    {
        assert!(
            wrote <= writes,
            "the leader's log still starts at member 3's tail after {wrote} writes of {row} \
             bytes (image {image})"
        );
        let sql = if wrote == 0 {
            format!("INSERT INTO member_items VALUES(zeroblob({row}))")
        } else {
            format!("UPDATE member_items SET value = zeroblob({row} - {wrote} % 2)")
        };
        let made = submit(writer, until, move |db| {
            db.exec(&sql)?;
            Ok(Vec::new())
        });
        driven.answer(&mut pump, &made).unwrap();
        driven.flushed(&mut pump, leader);
        quiet(&mut driven, &mut pump);
        wrote += 1;
    }
    let (state, holds) = progress_of(&driven, leader, 3);
    assert_eq!(state, hyper_raft::progress::ProgressState::Replicate);
    assert_eq!(holds, behind);
    driven.drain(&mut pump);
    pump.finish();
}

/// Three members of the persisted class whose log flushes the test holds at will (`Gate`).
fn gated_three(
    driven: &mut Driven<Gated>,
    dir: &std::path::Path,
    powers: &[Power],
    gates: &[Arc<Gate>],
) -> Vec<Client> {
    (0..3)
        .map(|i| {
            driven.open_gated(
                dir,
                u64::try_from(i + 1).unwrap(),
                vec![1, 2, 3],
                Durability::Persisted,
                powers.get(i).unwrap(),
                gates.get(i).unwrap(),
            )
        })
        .collect()
}

/// Rounds until `done`, at most `ROUNDS`, never panicking: a test that holds a member's log
/// flushes lets them go before it asserts, as a panic while a gate is held leaves the gated log's
/// thread waiting and the driven shell's teardown with it. Whether `done` came.
fn rounds_while_held(
    driven: &mut Driven<Gated>,
    pump: &mut Pump<'_>,
    mut done: impl FnMut(&mut Driven<Gated>) -> bool,
) -> bool {
    for _ in 0..ROUNDS {
        if done(driven) {
            return true;
        }
        if pump.drive_until(driven.until()) == 0 {
            std::thread::park_timeout(POLL);
        }
        driven.step();
    }
    done(driven)
}

/// What a leader did with a write submitted behind one proposed while its log flushes were held
/// (`overlap`).
struct Overlap {
    /// Whether the leader's log took the second write while the first was unapplied there.
    proposed: bool,
    /// The first write's entry, and the leader's applied index as the flushes were let go.
    first_at: u64,
    applied: u64,
    /// The two writes' tokens.
    tokens: (Token, Token),
    /// The leader's writes of a commit alone (hyper-durable `Writes::fenced`) from the hold until
    /// both writes were answered.
    fenced: u64,
    /// What every member holds then.
    values: Vec<Vec<u8>>,
}

fn hold_followers(gates: &[Arc<Gate>], leader: usize) {
    for (i, gate) in gates.iter().enumerate() {
        if i != leader {
            gate.hold();
        }
    }
}

fn release_followers(gates: &[Arc<Gate>], leader: usize) {
    for (i, gate) in gates.iter().enumerate() {
        if i != leader {
            gate.release();
        }
    }
}

/// Three members of the persisted class, owner 1 leading, member_items made, the leader
/// pipelining unless `off`; the followers' log flushes held so the leader's own flush completes
/// while the write of 1 remains unapplied; a write of 1 proposed and flushed at the leader; then
/// a write of 2 submitted there, rounds going on until the leader's log takes it (without issuing
/// its durable write yet) or, with pipelining off, until it waits in the leader's line; followers'
/// flushes let go and their quorum acknowledgement delivered to the leader so it knows the write
/// of 1 committed before its next drive issues the write of 2; both answered.
fn overlap(off: bool) -> Overlap {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    driven.owner_mut(leader).pipelines_off = off;
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);
    let before = last(&driven, leader);
    let fenced = driven.owner(leader).replica.writes().fenced;
    hold_followers(&gates, leader);
    let first = submit(writer, until, insert(1));
    let took_first = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && !driven.owner(leader).leader_log_busy()
    });
    let first_at = last(&driven, leader);
    let second = submit(writer, until, insert(2));
    // Stop stepping the leader on the exact `run_step` that proposes `second` into `unstable` (or
    // queues it in `waiting` when `off`), so a trailing `run_step(None)` cannot issue `second`'s
    // durable write before the followers' quorum acknowledgement of `first` reaches the leader.
    let mut second_ready = false;
    for _ in 0..ROUNDS {
        if last(&driven, leader) > first_at || (off && driven.owner(leader).waiting.len() == 1) {
            second_ready = true;
            break;
        }
        if pump.drive_until(driven.until()) == 0 {
            std::thread::park_timeout(POLL);
        }
        for (i, slot) in driven.owners.iter_mut().enumerate() {
            if let Some((owner, inputs)) = slot {
                let mut hit = false;
                while let Ok(input) = inputs.try_recv() {
                    owner.run_step(Some(input), Some(inputs)).unwrap();
                    if i == leader
                        && (owner.replica.core().raft.log().last_index().unwrap_or(0) > first_at
                            || (off && owner.waiting.len() == 1))
                    {
                        hit = true;
                        break;
                    }
                }
                if !hit {
                    owner.run_step(None, Some(inputs)).unwrap();
                }
            }
        }
    }
    let proposed = second_ready && last(&driven, leader) > first_at;
    let applied = driven.owner(leader).replica.applied().index;
    release_followers(&gates, leader);
    // Let followers finish flushing `first` and deliver their quorum acknowledgement into the
    // leader's Raft core before its next `drive()` issues `second`'s durable write, so `first`'s
    // commit rides `second`'s `Ready` write when pipelining proposed `second` into unstable.
    let mut committed = false;
    for _ in 0..ROUNDS {
        for (i, slot) in driven.owners.iter_mut().enumerate() {
            if let Some((owner, inputs)) = slot {
                if i == leader {
                    while let Ok(mut input) = inputs.try_recv() {
                        input._reservation.taken();
                        owner.receive(input, Arrival::New, Some(inputs)).unwrap();
                    }
                } else {
                    while let Ok(input) = inputs.try_recv() {
                        owner.run_step(Some(input), Some(inputs)).unwrap();
                    }
                    owner.run_step(None, Some(inputs)).unwrap();
                }
            }
        }
        if driven.owner(leader).replica.core().raft.log().committed() >= first_at {
            committed = true;
            break;
        }
        if pump.drive_until(driven.until()) == 0 {
            std::thread::park_timeout(POLL);
        }
    }
    assert!(took_first, "the leader's log took the write of 1");
    assert!(committed, "the leader knew the write of 1 committed");
    let first = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    let second = driven.answer(&mut pump, &second).unwrap().token.unwrap();
    let fenced = driven.owner(leader).replica.writes().fenced - fenced;
    let values = everywhere(&mut driven, &mut pump, &clients, leader, values);
    driven.drain(&mut pump);
    pump.finish();
    Overlap {
        proposed,
        first_at,
        applied,
        tokens: (first, second),
        fenced,
        values,
    }
}

/// W3D-1 fix A (replication.md, "Pipelined leader batches"; hyper-durable `replica.rs` take_ready,
/// "A commit that moved alone rides a later write", docs/durable.md §4.1; CP-T1.13, AC-T1.10.R1):
/// a leader proposes its next batch while the batch before it waits on its log's flush. Do:
/// `overlap`, pipelining on. Expect: the leader's log takes the write of 2 while the write of 1 is
/// still unapplied there; both answered, 1's token before 2's; every member holds 1 and 2.
#[test]
fn c4_pipelined_a_leaders_next_batch_is_proposed_while_the_one_before_it_waits_on_its_flush() {
    let run = overlap(false);
    assert!(
        run.proposed,
        "the write of 2 was not proposed while the write of 1 (at {}) waited on the leader's \
         flush (applied {})",
        run.first_at, run.applied
    );
    assert!(
        run.applied < run.first_at,
        "the write of 2 was proposed only once the write of 1 applied"
    );
    let (first, second) = run.tokens;
    assert!(first.index < second.index, "{first:?} {second:?}");
    for values in run.values {
        assert_eq!(values, vec![1, 2]);
    }
}

/// W3D-1 fix A (replication.md, "Pipelined leader batches"; hyper-durable `replica.rs` take_ready;
/// CP-T1.13, AC-T1.10.R1): a batch's commit rides the next batch's entries write, and is never
/// written alone, whether the next one waited for it or not (replication.md, "Decision
/// (`W15A`)"). Do: `overlap` with pipelining off, then on. Expect: off, the write of 2 is not
/// proposed while the write of 1 waits; on, it is; the leader writes no commit alone in either;
/// both runs leave every member with 1 and 2.
#[test]
fn c4_pipelined_a_chained_batchs_commit_rides_the_next_batchs_write() {
    let off = overlap(true);
    let on = overlap(false);
    assert!(!off.proposed, "pipelining off proposes one batch at a time");
    assert!(
        on.proposed,
        "pipelining on proposes the write of 2 behind 1"
    );
    assert_eq!(
        (on.fenced, off.fenced),
        (0, 0),
        "commits written alone, pipelined and not"
    );
    for values in off.values.into_iter().chain(on.values) {
        assert_eq!(values, vec![1, 2]);
    }
}

/// W3D-1 fix A (replication.md, "Pipelined leader batches"; CP-T1.13, AC-T1.10.R1): a batch
/// pipelined behind a leader's chain reads the rows the batch before it wrote, unapplied, and its
/// commit keeps their order. Do: three members of the persisted class, owner 1 leading,
/// member_items made; the leader's log flushes held; a write of 1 and 2 proposed at the leader;
/// then a write adding 10 to every row submitted there; rounds until the leader's log takes it;
/// the flushes let go. Expect: the second proposed while the first was unapplied at the leader;
/// both answered, the first's token before the second's; every member holds exactly 11 and 12.
#[test]
fn c4_pipelined_a_batch_reads_and_rewrites_the_unapplied_rows_of_the_batch_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    let before = last(&driven, leader);
    hold_followers(&gates, leader);
    let rows = submit(writer, until, |db| {
        db.exec("INSERT INTO member_items VALUES(1)")?;
        db.exec("INSERT INTO member_items VALUES(2)")?;
        Ok(Vec::new())
    });
    let took = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && !driven.owner(leader).leader_log_busy()
    });
    let rows_at = last(&driven, leader);
    let raise = submit(writer, until, |db| {
        db.exec("UPDATE member_items SET value = value + 10")?;
        Ok(Vec::new())
    });
    let proposed = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > rows_at
    });
    let applied = driven.owner(leader).replica.applied().index;
    release_followers(&gates, leader);
    assert!(took, "the leader's log took the write of 1 and 2");
    assert!(
        proposed && applied < rows_at,
        "the raise was proposed behind the unapplied rows (at {rows_at}, applied {applied})"
    );
    let rows = driven.answer(&mut pump, &rows).unwrap().token.unwrap();
    let raise = driven.answer(&mut pump, &raise).unwrap().token.unwrap();
    assert!(rows.index < raise.index, "{rows:?} {raise:?}");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![11, 12]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-1 fix A (replication.md, "Pipelined leader batches"; CP-T1.13; the fail-closed rule of
/// 7d995d60): a leader whose lead moves with two batches proposed in its chain and a write
/// submitted behind them answers each proposed write UnknownOutcome, never a guess, and the write
/// behind, which proposed nothing there, gets a known outcome that every member agrees with; no
/// caller hangs, and the old leader's admission gives back every byte. Do: three members of the persisted class, owner 1
/// leading, member_items made; the leader's admitted, called and charged bytes read; the
/// followers' log flushes held; a write of 1 in the leader's log, then, its own flushes held too,
/// a write of 2 proposed behind it, both unapplied there; a write of 3 submitted there; the
/// followers' flushes let go and the lead handed to owner 2; the leader's let go; each answered.
/// Expect: 1, then in the logs of a majority the leader is of, answered with a token and held by
/// every member (replication.md, "Decision (W16D)"); 2 UnknownOutcome; 3 answered with a token
/// and held by every member, or refused with a typed known outcome and held by none; the old
/// leader's admitted, called and charged bytes back to what they were; every member holds the same
/// rows.
#[test]
fn c4_pipelined_a_chain_whose_lead_moves_ends_unknown_and_leaks_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);
    let admission = |driven: &Driven<Gated>| {
        let control = &driven.owner(leader).control;
        (
            control.room.admitted.load(Ordering::Acquire),
            control.room.called.load(Ordering::Acquire),
            control.room.charged.load(Ordering::Acquire),
        )
    };
    let admitted = admission(&driven);
    let before = last(&driven, leader);
    hold_followers(&gates, leader);
    let first = submit(writer, until, insert(1));
    let took_first = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && !driven.owner(leader).leader_log_busy()
    });
    let first_at = last(&driven, leader);
    let gate = gates.get(leader).unwrap();
    gate.hold();
    let second = submit(writer, until, insert(2));
    let took_second = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > first_at
    });
    let applied = driven.owner(leader).replica.applied().index;
    let third = submit(writer, until, insert(3));
    let to = (leader + 1) % 3;
    let id = u64::try_from(to + 1).unwrap();
    release_followers(&gates, leader);
    let handed = driven.owner_mut(leader).replica.transfer(id).is_ok()
        && rounds_while_held(&mut driven, &mut pump, |_| {
            clients
                .iter()
                .all(|client| client.handle().status().unwrap().leader == id)
        });
    gate.release();
    assert!(took_first && took_second, "both writes proposed");
    assert!(
        applied < first_at,
        "neither applied at the leader as the lead moved"
    );
    assert!(handed, "the lead moved to {id}");
    let first = driven.answer(&mut pump, &first);
    assert!(
        first.as_ref().is_ok_and(|first| first.token.is_some()),
        "a write in the leader's log and a majority's is answered as it commits: {:?}",
        first.err()
    );
    assert!(
        matches!(
            driven.answer(&mut pump, &second),
            Err(Refusal::UnknownOutcome)
        ),
        "a proposed write whose lead moved is answered UnknownOutcome"
    );
    let third = driven.answer(&mut pump, &third);
    assert!(
        !matches!(third, Err(Refusal::UnknownOutcome)),
        "the write behind the chain proposed nothing there: its outcome is known"
    );
    // The new leader commits the old chain's entries with its own term's first: the members are
    // compared once it applied its whole log, not at whatever it had applied as the lead moved.
    rounds_until(&mut driven, &mut pump, |driven| {
        driven.owner(to).replica.applied().index >= last(driven, to)
    });
    let values = everywhere(&mut driven, &mut pump, &clients, to, values);
    driven.drain(&mut pump);
    assert_eq!(admission(&driven), admitted, "admission given back");
    let rows = values.first().unwrap().clone();
    assert!(
        rows.contains(&1),
        "the answered write of 1 is held: {rows:?}"
    );
    assert_eq!(
        rows.contains(&3),
        third.is_ok_and(|third| third.token.is_some()),
        "{rows:?}"
    );
    for values in values {
        assert_eq!(values, rows);
    }
    pump.finish();
}

/// W3D-1 fix A (replication.md, "Pipelined leader batches"; CP-T1.13, the waiting line's order):
/// a write that arrives while a query waits in the leader's line waits behind it, never pipelined
/// past it, so a stream of writes can't hold a query back while the chain grows. Do: three
/// members of the persisted class, owner 1 leading, member_items made; the leader's log flushes
/// held; a write of 1 proposed at the leader; a query counting member_items submitted there,
/// rounds until it waits in the leader's line; then a write of 2, rounds until it waits behind
/// the query or the leader's log takes it; the flushes let go. Expect: the leader's log took
/// nothing past the write of 1 while the query waited; the query counts 1 row; the write of 2's
/// token is past the write of 1's; every member holds 1 and 2.
#[test]
fn c4_pipelined_a_write_never_passes_a_query_waiting_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);
    let before = last(&driven, leader);
    let gate = gates.get(leader).unwrap();
    gate.hold();
    let first = submit(writer, until, insert(1));
    let took_first = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before
    });
    let first_at = last(&driven, leader);
    let query = enqueue(
        writer,
        until,
        "",
        count_query("SELECT count(*) FROM member_items"),
    );
    let query_waits = rounds_while_held(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == 1
    });
    let second = submit(writer, until, insert(2));
    let settled = rounds_while_held(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == 2 || last(driven, leader) > first_at
    });
    let passed = last(&driven, leader) > first_at;
    gate.release();
    assert!(
        took_first && query_waits && settled,
        "the writes and the query were taken"
    );
    assert!(
        !passed,
        "the write of 2 was proposed past the query waiting before it"
    );
    assert_eq!(
        driven.answer(&mut pump, &query).map(called),
        Ok(vec![1]),
        "the query ran before the write of 2"
    );
    let first = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    let second = driven.answer(&mut pump, &second).unwrap().token.unwrap();
    assert!(first.index < second.index, "{first:?} {second:?}");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-1 fix A (replication.md, "the write slot" and "Pipelined leader batches"; CP-T1.8,
/// CP-T1.13): no follower's write slot begins while the leader's batch pipelined behind its chain
/// is out on the session worker, as none begins while its first batch is there: the leader
/// appends that batch's entries when it comes back, which a slot begun meanwhile would not hold.
/// Do: three members of the persisted class, owner 1 leading, member_items made and followed;
/// the leader's log flushes held; a write of 1 proposed at the leader; a write of 2 submitted
/// there, held on the session worker once it runs; a write of 3 submitted at a follower, rounds
/// until its barrier waits at the leader for its slot; the leader asked to begin a slot; the
/// write of 2 let go, rounds until the leader's log takes it; the leader asked again; the flushes
/// let go; all answered. Expect: the write of 2 ran as the leader's next batch; no slot began
/// while it ran; the follower's slot began once its entries were proposed; tokens in the order
/// 1, 2, 3; every member holds 1, 2 and 3.
#[test]
fn c4_pipelined_a_followers_write_slot_waits_for_the_leaders_next_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let follower = (leader + 1) % clients.len();
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);
    let applied = writer.handle().status().unwrap().applied;
    driven.follow(&mut pump, &clients, applied);
    let before = last(&driven, leader);
    hold_followers(&gates, leader);
    let first = submit(writer, until, insert(1));
    let took_first = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && !driven.owner(leader).leader_log_busy()
    });
    let first_at = last(&driven, leader);
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let second = submit(writer, until, move |db| {
        let _ = began.send(());
        let _ = wait.recv();
        db.exec("INSERT INTO member_items VALUES(2)")?;
        Ok(Vec::new())
    });
    let running = rounds_while_held(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    let pipelined = driven
        .owner(leader)
        .next
        .as_ref()
        .is_some_and(|next| matches!(next.phase, Phase::Running));
    // Now that `second` is running as `next`, hand the flush hold to the leader so `follower` can
    // flush `first` and emit `third`'s barrier while `first` stays unapplied at the leader.
    let gate = gates.get(leader).unwrap();
    gate.hold();
    release_followers(&gates, leader);
    let third = submit(clients.get(follower).unwrap(), until, insert(3));
    let asked = rounds_while_held(&mut driven, &mut pump, |driven| {
        let slots = &driven.owner(leader).slots;
        slots.barriers_waiting() == 1 || slots.holds()
    });
    driven.owner_mut(leader).start_slot().unwrap();
    let held_while_running = driven.owner(leader).slots.holds();
    go.send(()).unwrap();
    let proposed = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > first_at
    });
    driven.owner_mut(leader).start_slot().unwrap();
    let began_after = driven.owner(leader).slots.holds();
    gate.release();
    assert!(
        took_first && running && asked && proposed,
        "the writes were taken"
    );
    assert!(pipelined, "the write of 2 ran as the leader's next batch");
    assert!(
        !held_while_running,
        "a follower's slot began while the leader's next batch ran"
    );
    assert!(
        began_after,
        "the follower's slot began once the leader's next batch was proposed"
    );
    let first = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    let second = driven.answer(&mut pump, &second).unwrap().token.unwrap();
    let third = driven.answer(&mut pump, &third).unwrap().token.unwrap();
    assert!(
        first.index < second.index && second.index < third.index,
        "{first:?} {second:?} {third:?}"
    );
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2, 3]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// What a batch of a write of 10, held on the leader's worker once it runs, and a write of 20
/// behind it leaves for the test (`ten_and_twenty`).
struct TenAndTwenty {
    leader: usize,
    ten: mpsc::Receiver<Result<Answered, Refusal>>,
    twenty: mpsc::Receiver<Result<Answered, Refusal>>,
    /// Lets the write of 10 go on.
    go: mpsc::Sender<()>,
}

/// The row of 1 written into member_items at `leader` and applied everywhere: its entry as a page
/// counts it, its fixed bytes, its context and its data.
fn row_of_one(
    driven: &mut Driven<Gated>,
    pump: &mut Pump<'_>,
    writer: &Client,
    leader: usize,
    until: Instant,
) -> usize {
    let before = last(driven, leader);
    let one = submit(writer, until, insert(1));
    driven.answer(pump, &one).unwrap();
    driven.drain(pump);
    let log = driven.owner(leader).replica.core().raft.log();
    let end = log.last_index().unwrap();
    log.entries(before + 1, u64::MAX, usize::MAX)
        .unwrap()
        .iter()
        .take(usize::try_from(end - before).unwrap())
        .map(|entry| hyper_raft::wire::ENTRY_FIXED_BYTES + entry.context.len() + entry.data.len())
        .max()
        .unwrap()
}

/// Three members of the persisted class, owner 1 leading, member_items made with a row of 1; a
/// write that changes nothing held on the leader's worker; a write of 10, held once it runs, and
/// a write of 20 submitted behind it, rounds until both wait in the leader's line; `before_go`
/// run; the held write let go, rounds until the write of 10 runs, the two in one batch.
fn ten_and_twenty(
    driven: &mut Driven<Gated>,
    pump: &mut Pump<'_>,
    clients: &[Client],
    before_go: impl FnOnce(&mut Driven<Gated>, usize, usize),
) -> TenAndTwenty {
    let leader = driven.elect(pump, clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(pump, &made).unwrap();
    let entry = row_of_one(driven, pump, writer, leader, until);
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let nothing = submit(writer, until, move |_db| {
        let _ = began.send(());
        let _ = wait.recv();
        Ok(Vec::new())
    });
    rounds_until(driven, pump, |_| started.try_recv().is_ok());
    let (began, started) = mpsc::channel();
    let (go_ten, wait) = mpsc::channel::<()>();
    let ten = submit(writer, until, move |db| {
        db.exec("INSERT INTO member_items VALUES(10)")?;
        let _ = began.send(());
        let _ = wait.recv();
        Ok(Vec::new())
    });
    let twenty = submit(writer, until, insert(20));
    rounds_until(driven, pump, |driven| {
        driven.owner(leader).waiting.len() == 2
    });
    before_go(driven, leader, entry);
    go.send(()).unwrap();
    rounds_until(driven, pump, |_| started.try_recv().is_ok());
    assert!(
        driven.answer(pump, &nothing).unwrap().token.is_none(),
        "the held write changed nothing"
    );
    assert!(
        driven.owner(leader).sessions.out,
        "the write of 10 runs on the worker"
    );
    TenAndTwenty {
        leader,
        ten,
        twenty,
        go: go_ten,
    }
}

/// W3D-1 round 7, blocker 1 (replication.md, "Pipelined leader batches" and "Decision (C4)";
/// CP-T1.13, AC-T1.10.R1): a batch's write whose entry was past the room the batch had as it ran
/// lays none of its pages under the chain, so a write pipelined behind it never reads around it,
/// even once the room grew and that write was proposed. Do: `ten_and_twenty`, the wire lowered to
/// one insert's entry and a half before the batch is handed off; the wire raised back and the
/// leader's log flushes held; the write of 10 let go, rounds until the leader's log takes both;
/// a write of 30 submitted, rounds until the leader's log takes it or it waits in line; the
/// flushes let go. Expect: 10, 20 and 30 answered with tokens in that order; every member holds
/// 1, 10, 20 and 30.
#[test]
fn c4_pipelined_a_write_past_its_batchs_room_lays_no_pages_and_no_write_behind_it_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let wire = Arc::new(AtomicUsize::new(0));
    let kept = Arc::clone(&wire);
    let TenAndTwenty {
        leader,
        ten,
        twenty,
        go,
    } = ten_and_twenty(
        &mut driven,
        &mut pump,
        &clients,
        move |driven, leader, entry| {
            let control = &driven.owner(leader).control;
            kept.store(control.wire.load(Ordering::Acquire), Ordering::Release);
            control
                .wire
                .store(RECORD_BYTES + entry + entry / 2, Ordering::Release);
        },
    );
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    driven
        .owner(leader)
        .control
        .wire
        .store(wire.load(Ordering::Acquire), Ordering::Release);
    let held_at = last(&driven, leader);
    let gate = gates.get(leader).unwrap();
    gate.hold();
    go.send(()).unwrap();
    let proposed = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) >= held_at + 2
    });
    let both_at = last(&driven, leader);
    let thirty = submit(writer, until, insert(30));
    let settled = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > both_at || driven.owner(leader).waiting.len() == 1
    });
    gate.release();
    assert!(proposed && settled, "the writes were taken");
    let ten = driven.answer(&mut pump, &ten).unwrap().token.unwrap();
    let twenty = driven.answer(&mut pump, &twenty).unwrap().token.unwrap();
    let thirty = driven.answer(&mut pump, &thirty).unwrap().token.unwrap();
    assert!(
        ten.index < twenty.index && twenty.index < thirty.index,
        "{ten:?} {twenty:?} {thirty:?}"
    );
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 10, 20, 30]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-1 round 7, blocker 3 (replication.md, "Pipelined leader batches"; CP-T1.13): a leader
/// whose lead moves while its next batch, a call pipelined behind its chain, runs on the session
/// worker answers that call NotLeader, a known outcome, and goes on: it never fences. Do: three
/// members of the persisted class, owner 1 leading, member_items made; the leader's log flushes
/// held; a write of 1 proposed at the leader; a write of 2 submitted there, held on the session
/// worker once it runs as the leader's next batch; the flushes let go; the lead handed to owner 2,
/// rounds until every member follows it and the old leader's log holds an entry past the write
/// of 1; the write of 2 let go. Expect: the write of 2 ran as the next batch; it is answered
/// NotLeader; the old leader still runs; every member holds the same rows, never 2.
#[test]
fn c4_pipelined_a_next_call_whose_lead_moved_while_it_ran_is_refused_not_leader_never_fenced() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);
    let before = last(&driven, leader);
    hold_followers(&gates, leader);
    let first = submit(writer, until, insert(1));
    let took_first = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && !driven.owner(leader).leader_log_busy()
    });
    let first_at = last(&driven, leader);
    let (began, started) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let second = submit(writer, until, move |db| {
        let _ = began.send(());
        let _ = wait.recv();
        db.exec("INSERT INTO member_items VALUES(2)")?;
        Ok(Vec::new())
    });
    let running = rounds_while_held(&mut driven, &mut pump, |_| started.try_recv().is_ok());
    let pipelined = driven
        .owner(leader)
        .next
        .as_ref()
        .is_some_and(|next| matches!(next.phase, Phase::Running));
    release_followers(&gates, leader);
    assert!(took_first && running, "the writes were taken");
    assert!(pipelined, "the write of 2 ran as the leader's next batch");
    let to = (leader + 1) % 3;
    let id = u64::try_from(to + 1).unwrap();
    driven.owner_mut(leader).replica.transfer(id).unwrap();
    rounds_until(&mut driven, &mut pump, |driven| {
        clients
            .iter()
            .all(|client| client.handle().status().unwrap().leader == id)
            && last(driven, leader) > first_at
    });
    go.send(()).unwrap();
    assert!(
        matches!(
            driven.answer(&mut pump, &second),
            Err(Refusal::NotLeader { .. })
        ),
        "the call whose lead moved while it ran is refused NotLeader"
    );
    assert!(
        writer.handle().status().is_ok(),
        "the old leader still runs"
    );
    assert!(matches!(
        driven.answer(&mut pump, &first),
        Ok(_) | Err(Refusal::UnknownOutcome)
    ));
    rounds_until(&mut driven, &mut pump, |driven| {
        driven.owner(to).replica.applied().index >= last(driven, to)
    });
    let values = everywhere(&mut driven, &mut pump, &clients, to, values);
    let rows = values.first().unwrap().clone();
    assert!(!rows.contains(&2), "{rows:?}");
    for values in values {
        assert_eq!(values, rows);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// Three members of the persisted class, owner 1 leading, member_items made; the leader's log
/// flushes held; a write of 1 proposed at the leader. The leader and the write's answer.
fn one_held(
    driven: &mut Driven<Gated>,
    pump: &mut Pump<'_>,
    clients: &[Client],
    gates: &[Arc<Gate>],
) -> (usize, mpsc::Receiver<Result<Answered, Refusal>>) {
    let leader = driven.elect(pump, clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(pump, &made).unwrap();
    driven.drain(pump);
    let before = last(driven, leader);
    gates.get(leader).unwrap().hold();
    let first = submit(writer, until, insert(1));
    let took = rounds_while_held(driven, pump, |driven| last(driven, leader) > before);
    assert!(took, "the leader's log took the write of 1");
    (leader, first)
}

/// W3D-1 round 7, blocker 6 (replication.md, "Pipelined leader batches"; QB.1, CP-T1.13): a call
/// never starts behind a leader's chain without room there for an entry that writes, a whole
/// page's data, so it is never refused for a room it could not have had; it waits, and runs
/// alone once the chain applied. Do: `a_call_behind_a_chain_with_room_for` half a page. Expect as
/// it states.
#[test]
fn c4_pipelined_a_call_without_a_pages_room_behind_the_chain_waits_and_commits() {
    a_call_behind_a_chain_with_room_for(crate::replication::PAGE_BYTES / 2);
}

/// W3D-1 round 8, P2 1 (replication.md, "Pipelined leader batches"; QB.1, CP-T1.13): a page's
/// data is not room for an entry that writes one, which takes its stamp, its base, and its page's
/// id and length besides (`Prepared::min_encoded_len`): a call behind the chain with room for a
/// page and no more waits and commits, never refused for a room no write of it could fit. Do:
/// `a_call_behind_a_chain_with_room_for` a whole page. Expect as it states.
#[test]
fn c4_pipelined_a_call_with_a_pages_room_and_no_more_behind_the_chain_waits_and_commits() {
    a_call_behind_a_chain_with_room_for(crate::replication::PAGE_BYTES);
}

/// `one_held`; the wire lowered to an entry of `data` bytes, past its fixed bytes and a context; a
/// write of 2 submitted at the leader, rounds until it is answered or waits in the leader's line;
/// the wire raised back and the flushes let go. Expect: the write of 2 waited in line, never
/// answered meanwhile; both writes answered with tokens, 1's first; every member holds 1 and 2.
fn a_call_behind_a_chain_with_room_for(data: usize) {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let (leader, first) = one_held(&mut driven, &mut pump, &clients, &gates);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let control = Arc::clone(&driven.owner(leader).control);
    let wire = control.wire.load(Ordering::Acquire);
    control.wire.store(
        RECORD_BYTES + hyper_raft::wire::ENTRY_FIXED_BYTES + CONTEXT_BYTES + data,
        Ordering::Release,
    );
    let second = submit(writer, until, insert(2));
    let mut early = None;
    let settled = rounds_while_held(&mut driven, &mut pump, |driven| {
        if early.is_none() {
            early = second.try_recv().ok();
        }
        early.is_some() || driven.owner(leader).waiting.len() == 1
    });
    control.wire.store(wire, Ordering::Release);
    gates.get(leader).unwrap().release();
    assert!(settled, "the write of 2 was taken");
    assert!(
        early.is_none(),
        "the write of 2 was answered while the chain held: {:?}",
        early.map(|answer| answer.map(|answered| answered.token))
    );
    let first = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    let second = driven.answer(&mut pump, &second).unwrap().token.unwrap();
    assert!(first.index < second.index, "{first:?} {second:?}");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-1 round 7, blocker 7b (replication.md, "Decision (lane constants): the owner's wakes";
/// CP-T1.13): a leader's batch past its chain, at its barrier, wakes its owner at its deadline,
/// as a write in `pending`'s place does. Do: `one_held`; a write of 2 submitted at the leader
/// with a deadline halfway to the leader's next tick; one step, no message relayed. Expect: the
/// write of 2 is the leader's next batch, at its barrier; the leader's next wake is its deadline.
#[test]
fn c4_pipelined_a_next_batch_at_its_barrier_wakes_its_owner_at_its_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);
    let before = last(&driven, leader);
    hold_followers(&gates, leader);
    let first = submit(writer, until, insert(1));
    let took = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && !driven.owner(leader).leader_log_busy()
    });
    assert!(took, "the leader's log took the write of 1");
    let soon = {
        let owner = driven.owner(leader);
        let tick = owner.ticked + owner.pace.period();
        owner.at + (tick - owner.at) / 2
    };
    let second = submit(writer, soon, insert(2));
    driven.step();
    let at_barrier = driven
        .owner(leader)
        .next
        .as_ref()
        .is_some_and(|next| matches!(next.phase, Phase::Barrier(_)));
    let wake = driven.owner(leader).deadline();
    release_followers(&gates, leader);
    assert!(
        at_barrier,
        "the write of 2 waits at its barrier as the next batch"
    );
    assert_eq!(wake, soon, "the leader wakes at the next batch's deadline");
    assert!(driven.answer(&mut pump, &first).unwrap().token.is_some());
    assert!(matches!(
        driven.answer(&mut pump, &second),
        Ok(_) | Err(Refusal::Timeout)
    ));
    driven.drain(&mut pump);
    pump.finish();
}

/// What a leader's chain held against its replica's budget (`chain_under_budget`).
struct UnderBudget {
    /// The first round whose chain held more bytes of pages than the budget had left, with both.
    over: Option<(usize, usize)>,
    /// The most bytes of pages the chain held.
    most: usize,
    /// Whether the leader's log took the write of 2, and then the write of 3 or put it in line.
    took: bool,
    /// The writes of 2 and 3's tokens.
    tokens: (Token, Token),
    values: Vec<Vec<u8>>,
}

/// Where `chain_under_budget` charges the leader's budget: until what it has left is an entry and
/// a half past the pages the leader's chain holds then.
#[derive(Clone, Copy)]
enum Tight {
    /// Before the write of 2, which starts the chain.
    Start,
    /// Once the leader's log took the write of 2, before the write of 3, which would extend it.
    Extend,
}

/// The leader's budget charged until it has an entry and a half of `entry` left past its chain's
/// pages. The charge.
fn tighten(driven: &mut Driven<Gated>, leader: usize, entry: usize) -> u64 {
    let owner = driven.owner_mut(leader);
    let left = owner.chain.as_ref().map_or(0, Chain::bytes) + entry + entry / 2;
    let budget = owner.replica.budget_mut();
    let charge = u64::try_from(hyper_durable::Budget::room(budget).unwrap() - left).unwrap();
    hyper_durable::Budget::charge(budget, charge);
    charge
}

/// Three members of the persisted class, owner 1 leading, member_items made with a row of 1
/// (`row_of_one`, its entry `entry`); the leader's log flushes held; a write of 2 submitted at the
/// leader, rounds until its log takes it; a write of 3 submitted, rounds until the log takes it or
/// it waits in line; the leader's budget tightened where `tight` says (`tighten`), the chain's
/// pages and the budget's room read at every round; the flushes let go and the charge released;
/// both answered.
fn chain_under_budget(tight: Tight) -> UnderBudget {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value, pad)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    let insert_padded = |value: u8| {
        move |db: &mut Db| {
            db.exec(&format!(
                "INSERT INTO member_items VALUES({value}, zeroblob(4096))"
            ))?;
            Ok(Vec::new())
        }
    };
    let before_one = last(&driven, leader);
    let one = submit(writer, until, insert_padded(1));
    driven.answer(&mut pump, &one).unwrap();
    driven.drain(&mut pump);
    let entry = {
        let log = driven.owner(leader).replica.core().raft.log();
        let end = log.last_index().unwrap();
        log.entries(before_one + 1, u64::MAX, usize::MAX)
            .unwrap()
            .iter()
            .take(usize::try_from(end - before_one).unwrap())
            .map(|entry| {
                hyper_raft::wire::ENTRY_FIXED_BYTES + entry.context.len() + entry.data.len()
            })
            .max()
            .unwrap()
    };
    let mut charged = match tight {
        Tight::Start => tighten(&mut driven, leader, entry),
        Tight::Extend => 0,
    };
    let gate = gates.get(leader).unwrap();
    gate.hold();
    let (mut over, mut most) = (None, 0);
    let mut watch = |driven: &mut Driven<Gated>| {
        let owner = driven.owner_mut(leader);
        let pages = owner.chain.as_ref().map_or(0, Chain::bytes);
        let left = hyper_durable::Budget::room(owner.replica.budget_mut()).unwrap_or(usize::MAX);
        most = most.max(pages);
        if pages > left && over.is_none() {
            over = Some((pages, left));
        }
    };
    let held_at = last(&driven, leader);
    let two = submit(writer, until, insert_padded(2));
    let took_two = rounds_while_held(&mut driven, &mut pump, |driven| {
        watch(driven);
        last(driven, leader) > held_at
    });
    let two_at = last(&driven, leader);
    if let Tight::Extend = tight {
        charged = tighten(&mut driven, leader, entry);
    }
    let three = submit(writer, until, insert_padded(3));
    let took_three = rounds_while_held(&mut driven, &mut pump, |driven| {
        watch(driven);
        last(driven, leader) > two_at || driven.owner(leader).waiting.len() == 1
    });
    gate.release();
    hyper_durable::Budget::release(driven.owner_mut(leader).replica.budget_mut(), charged);
    let two = driven.answer(&mut pump, &two).unwrap().token.unwrap();
    let three = driven.answer(&mut pump, &three).unwrap().token.unwrap();
    let values = everywhere(&mut driven, &mut pump, &clients, leader, values);
    driven.drain(&mut pump);
    pump.finish();
    UnderBudget {
        over,
        most,
        took: took_two && took_three,
        tokens: (two, three),
        values,
    }
}

/// W3D-1 round 8, P2 2 (replication.md, "Pipelined leader batches"; CLAUDE.md §2; CP-T1.13): a
/// chain's pages are a second copy of its entries' data, so they never pass what the replica's
/// budget has left past those entries, as a chain starts or as a batch extends it. Do:
/// `chain_under_budget` tightened at the chain's start, then at its extension. Expect: at every
/// round of both, the chain's pages fit what the budget has left; in the second the chain started,
/// a page or more, so the write of 3 is the one held to the budget; both writes answered with
/// tokens, 2's first; every member holds 1, 2 and 3.
#[test]
fn c4_pipelined_a_chains_pages_never_pass_what_its_replicas_budget_has_left() {
    let page = crate::replication::PAGE_BYTES;
    let started = chain_under_budget(Tight::Start);
    let extended = chain_under_budget(Tight::Extend);
    assert_eq!(
        (started.over, extended.over),
        (None, None),
        "a chain's pages and what the budget had left, at its start and at its extension"
    );
    assert!(started.took && extended.took, "the writes were taken");
    assert!(
        extended.most >= page,
        "the chain started within the budget: {}",
        extended.most
    );
    for run in [started, extended] {
        let (two, three) = run.tokens;
        assert!(two.index < three.index, "{two:?} {three:?}");
        for values in run.values {
            assert_eq!(values, vec![1, 2, 3]);
        }
    }
}

/// W3D-3a (replication.md, "Decision (W3D-3a): peer busy-time carriage and natural group commit";
/// CP-T1.13, AC-T1.10.R1): while the leader's own log flush is in flight, staggered arriving
/// writes accumulate in `waiting` instead of jumping ahead as 1-write pipelined batches; once the
/// leader's flush finishes, all waiting writes coalesce into ONE single batch (`propose_entries`)
/// observed in `amphora_replica_batch_writes`, with strictly ordered tokens and every member
/// holding all rows.
#[test]
fn w3d3a_submits_arriving_during_an_in_flight_leader_flush_coalesce_into_one_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);

    let before = last(&driven, leader);
    let gate = gates.get(leader).unwrap();
    gate.hold();
    let first = submit(writer, until, insert(1));
    let in_flight = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && driven.owner(leader).replica.in_flight() > 0
    });
    let first_at = last(&driven, leader);
    let counters_before = writer.handle().counters();

    let mut batched = Vec::new();
    for n in 2..=9u8 {
        batched.push(submit(writer, until, insert(n)));
        let want = usize::from(n - 1);
        let _ = rounds_while_held(&mut driven, &mut pump, |driven| {
            driven.owner(leader).waiting.len() >= want || last(driven, leader) > first_at
        });
    }
    let last_while_held = last(&driven, leader);
    let waiting_while_held = driven.owner(leader).waiting.len();
    let next_while_held = driven.owner(leader).next.is_some();
    gate.release();

    assert!(in_flight, "W1's leader log flush went in flight");
    assert_eq!(
        last_while_held, first_at,
        "no write should propose while the leader's own log flush is in flight"
    );
    assert_eq!(
        waiting_while_held, 8,
        "all 8 writes arriving during the leader's in-flight flush must wait together"
    );
    assert!(
        !next_while_held,
        "no next batch should start while the leader's log is busy"
    );

    let mut prev = driven.answer(&mut pump, &first).unwrap().token.unwrap();
    for rx in &batched {
        let token = driven.answer(&mut pump, rx).unwrap().token.unwrap();
        assert!(prev.index < token.index, "{prev:?} {token:?}");
        prev = token;
    }
    let counters_after = writer.handle().counters();
    let total_writes = counters_after.batch_writes_total - counters_before.batch_writes_total;
    let total_batches: u64 = counters_after
        .batch_writes
        .iter()
        .zip(counters_before.batch_writes.iter())
        .map(|(after, before)| after - before)
        .sum();
    let bucket_8 = counters_after.batch_writes[crate::meter::batch_bucket(8)]
        - counters_before.batch_writes[crate::meter::batch_bucket(8)];
    assert_eq!(total_writes, 8, "8 writes proposed after W1");
    assert_eq!(
        total_batches,
        1,
        "all 8 writes must coalesce into 1 single batch (buckets delta: {:?})",
        counters_after
            .batch_writes
            .iter()
            .zip(counters_before.batch_writes.iter())
            .map(|(a, b)| a - b)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        bucket_8, 1,
        "amphora_replica_batch_writes must observe 1 batch in the <=8 bucket"
    );
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// CP-T1.13 (replication.md, "Decision (`W12B-1-FIX1`)"): the writers a batch answers write again
/// within a round trip of each other. Do: at a leader that just answered a batch of eight, submit
/// a write, and seven more once its read barrier is out. Expect: one batch of the eight, in their
/// order, each member holding them all; and a write alone, with none behind its barrier, still a
/// batch of its own.
#[test]
fn w12b1_writes_behind_a_barrier_in_flight_join_its_writes_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);

    let wave: Vec<_> = (11..=18u8)
        .map(|n| submit(writer, until, insert(n)))
        .collect();
    for made in &wave {
        driven.answer(&mut pump, made).unwrap();
    }
    driven.drain(&mut pump);

    let before = writer.handle().counters();
    let mut answers = vec![submit(writer, until, insert(1))];
    let step_leader = |driven: &mut Driven<Gated>| {
        let (owner, inputs) = driven.owners.get_mut(leader).unwrap().as_mut().unwrap();
        while let Ok(input) = inputs.try_recv() {
            owner.run_step(Some(input), Some(inputs)).unwrap();
        }
    };
    step_leader(&mut driven);
    let at_barrier = driven
        .owner(leader)
        .pending
        .as_ref()
        .is_some_and(|pending| matches!(pending.phase, Phase::Barrier(_)));
    assert!(at_barrier, "the write of 1 waits on its barrier");
    answers.extend((2..=8u8).map(|n| submit(writer, until, insert(n))));
    step_leader(&mut driven);
    assert_eq!(driven.owner(leader).waiting.len(), 7);

    let mut tokens = Vec::new();
    for made in &answers {
        tokens.push(driven.answer(&mut pump, made).unwrap().token.unwrap().index);
    }
    assert!(tokens.is_sorted_by(|a, b| a < b), "{tokens:?}");
    let batches = |from: &crate::meter::ReplicaCounters, to: &crate::meter::ReplicaCounters| {
        to.batch_writes
            .iter()
            .zip(from.batch_writes.iter())
            .map(|(to, from)| to - from)
            .collect::<Vec<u64>>()
    };
    let after = writer.handle().counters();
    let eight = batches(&before, &after);
    assert_eq!(eight.iter().sum::<u64>(), 1, "one batch: {eight:?}");
    assert_eq!(
        eight[crate::meter::batch_bucket(8)],
        1,
        "of eight: {eight:?}"
    );

    let alone = submit(writer, until, insert(9));
    driven.answer(&mut pump, &alone).unwrap();
    let one = batches(&after, &writer.handle().counters());
    assert_eq!(one[crate::meter::batch_bucket(1)], 1, "{one:?}");
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, (1..=9).chain(11..=18).collect::<Vec<_>>());
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-3a (replication.md, "Decision (W3D-3a)"; CP-T1.13): when no batch is in flight and the
/// leader's log is idle, a single writer starts immediately with zero coalescing delay or timer
/// wait.
#[test]
fn w3d3a_single_writer_starts_immediately_with_zero_coalescing_delay() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);

    let counters_before = writer.handle().counters();
    let clock_before = driven.owner(leader).at;
    let one = submit(writer, until, insert(1));
    driven.step();
    assert!(
        driven.owner(leader).pending.is_some(),
        "single writer must start immediately into pending on the very first step"
    );
    assert!(
        driven.owner(leader).waiting.is_empty(),
        "single writer must not sit in waiting when the leader is idle"
    );
    assert_eq!(
        driven.owner(leader).at,
        clock_before,
        "zero clock time advanced"
    );
    let token = driven.answer(&mut pump, &one).unwrap().token.unwrap();
    assert!(token.index > 0);
    assert_eq!(
        driven.owner(leader).at,
        clock_before,
        "completed with zero timer/coalescing delay"
    );
    let counters_after = writer.handle().counters();
    assert_eq!(
        counters_after.batch_writes_total - counters_before.batch_writes_total,
        1
    );
    assert_eq!(
        counters_after.batch_writes[crate::meter::batch_bucket(1)]
            - counters_before.batch_writes[crate::meter::batch_bucket(1)],
        1
    );
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-3a (replication.md, "Decision (W3D-3a)"; CP-T1.13): a query enqueued between batched
/// writes while the leader's log flush is in flight keeps strict FIFO order: it sees every write
/// queued before it and none queued after it.
#[test]
fn w3d3a_query_between_batched_writes_keeps_strict_fifo_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);

    let before = last(&driven, leader);
    let gate = gates.get(leader).unwrap();
    gate.hold();
    let w1 = submit(writer, until, insert(1));
    let in_flight = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && driven.owner(leader).replica.in_flight() > 0
    });
    let w2 = submit(writer, until, insert(2));
    let w3 = submit(writer, until, insert(3));
    let q = enqueue(
        writer,
        until,
        "",
        count_query("SELECT count(*) FROM member_items"),
    );
    let w4 = submit(writer, until, insert(4));
    let w5 = submit(writer, until, insert(5));
    let all_waiting = rounds_while_held(&mut driven, &mut pump, |driven| {
        driven.owner(leader).waiting.len() == 5
    });
    gate.release();

    assert!(
        in_flight && all_waiting,
        "all 5 operations queued behind W1"
    );
    let t1 = driven.answer(&mut pump, &w1).unwrap().token.unwrap();
    let t2 = driven.answer(&mut pump, &w2).unwrap().token.unwrap();
    let t3 = driven.answer(&mut pump, &w3).unwrap().token.unwrap();
    let count = driven.answer(&mut pump, &q).map(called);
    let t4 = driven.answer(&mut pump, &w4).unwrap().token.unwrap();
    let t5 = driven.answer(&mut pump, &w5).unwrap().token.unwrap();
    assert_eq!(
        count,
        Ok(vec![3]),
        "query must observe W1, W2, W3 and never W4 or W5"
    );
    assert!(
        t1.index < t2.index && t2.index < t3.index && t3.index < t4.index && t4.index < t5.index,
        "{t1:?} {t2:?} {t3:?} {t4:?} {t5:?}"
    );
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1, 2, 3, 4, 5]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-3a / rev-w3d1-fixa-r3-agy P3 (replication.md, "Pipelined leader batches"; CLAUDE.md §2):
/// `Actor::settle_chain` clears `self.chain` immediately when the leader's log tip diverges from
/// `chain.tip.point()` even while `pending` is still `Some` in the same leader term, so stale
/// chain overlay pages are freed at once.
#[test]
fn w3d3a_settle_chain_clears_chain_on_diverged_log_tip() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);

    let before = last(&driven, leader);
    for (i, gate) in gates.iter().enumerate() {
        if i != leader {
            gate.hold();
        }
    }
    let first = submit(writer, until, insert(1));
    let took = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && driven.owner(leader).chain.is_some()
    });
    let chain_before = driven.owner(leader).chain.is_some();
    let pending_before = driven.owner(leader).pending.is_some();
    // Append an unrelated entry directly to the leader's log so `last_point()` diverges from
    // `chain.tip.point()` while `pending` stays `Some` in the same term.
    let diverged = {
        let owner = driven.owner_mut(leader);
        let ctx = owner.context().unwrap();
        let entry = crate::replication::class::entry(
            &Durability::Persisted,
            owner.replica.machine().members(),
        )
        .unwrap();
        owner.propose(&ctx, entry).is_ok()
    };
    driven.owner_mut(leader).settle_chain();
    let chain_after = driven.owner(leader).chain.is_some();
    let pending_after = driven.owner(leader).pending.is_some();
    for (i, gate) in gates.iter().enumerate() {
        if i != leader {
            gate.release();
        }
    }

    assert!(took && chain_before && pending_before && diverged);
    assert!(pending_after, "pending is still in flight");
    assert!(
        !chain_after,
        "settle_chain must clear self.chain immediately when last_point diverges from chain.tip"
    );
    assert!(driven.answer(&mut pump, &first).unwrap().token.is_some());
    for values in everywhere(&mut driven, &mut pump, &clients, leader, values) {
        assert_eq!(values, vec![1]);
    }
    driven.drain(&mut pump);
    pump.finish();
}

/// W3D-3a / rev-w3d3a-codex P4 (`event-driven`): `Actor::settle_chain` skips `last_point()` when
/// no chain is present, when `pending` is absent or this member does not lead (`!stands`), or when
/// the chain's term no longer matches the replica's term, and looks up `last_point()` only when a
/// standing chain in the current term is checked.
#[test]
fn w3d3a_settle_chain_skips_last_point_when_no_chain_can_stand() {
    let dir = tempfile::tempdir().unwrap();
    let mut driven = Driven::<Gated>::empty();
    let powers: Vec<Power> = (1..=3).map(Power::new).collect();
    let gates: Vec<Arc<Gate>> = (0..3).map(|_| Arc::new(Gate::default())).collect();
    let clients = gated_three(&mut driven, dir.path(), &powers, &gates);
    let mut pump = Pump::new(&clients);
    let leader = driven.elect(&mut pump, &clients, 0, 0);
    let writer = clients.get(leader).unwrap();
    let until = driven.until() + Duration::from_secs(3600);
    let made = submit(writer, until, |db| {
        db.exec("CREATE TABLE member_items(value)")?;
        Ok(Vec::new())
    });
    driven.answer(&mut pump, &made).unwrap();
    driven.drain(&mut pump);

    // 1. Idle leader (`chain.is_none()`): zero `last_point()` lookups.
    {
        let owner = driven.owner_mut(leader);
        assert!(owner.chain.is_none());
        let before = owner.last_point_reads.get();
        owner.settle_chain();
        assert_eq!(
            owner.last_point_reads.get() - before,
            0,
            "idle settle_chain with chain=None must skip last_point()"
        );
    }

    // 2. Active standing chain in current term: exactly 1 `last_point()` lookup and chain stays.
    let before = last(&driven, leader);
    hold_followers(&gates, leader);
    let first = submit(writer, until, insert(1));
    let took = rounds_while_held(&mut driven, &mut pump, |driven| {
        last(driven, leader) > before && driven.owner(leader).chain.is_some()
    });
    assert!(took);
    {
        let owner = driven.owner_mut(leader);
        let reads_before = owner.last_point_reads.get();
        owner.settle_chain();
        assert_eq!(
            owner.last_point_reads.get() - reads_before,
            1,
            "standing chain in current term must verify last_point()"
        );
        assert!(owner.chain.is_some());
    }

    // 3. Mismatched chain term: clears chain with zero `last_point()` lookups.
    let mismatched_term = {
        let owner = driven.owner_mut(leader);
        let original = owner.chain.take().unwrap();
        let saved_term = original.term;
        owner.chain = Some(Chain {
            term: saved_term.saturating_add(1),
            namespace: original.namespace.clone(),
            laid: VecDeque::new(),
            tip: original.tip.clone(),
        });
        let reads_before = owner.last_point_reads.get();
        owner.settle_chain();
        let reads_delta = owner.last_point_reads.get() - reads_before;
        let cleared = owner.chain.is_none();
        // Restore original chain for case 4 (`!stands`).
        owner.chain = Some(original);
        (reads_delta, cleared)
    };
    assert_eq!(
        mismatched_term,
        (0, true),
        "mismatched chain term must clear chain without calling last_point()"
    );

    // 4. `!stands` (`pending.is_none()` while `chain.is_some()`): clears chain with zero lookups.
    let no_pending = {
        let owner = driven.owner_mut(leader);
        let saved_pending = owner.pending.take();
        let reads_before = owner.last_point_reads.get();
        owner.settle_chain();
        let reads_delta = owner.last_point_reads.get() - reads_before;
        let cleared = owner.chain.is_none();
        owner.pending = saved_pending;
        (reads_delta, cleared)
    };
    release_followers(&gates, leader);
    assert_eq!(
        no_pending,
        (0, true),
        "settle_chain with pending=None (!stands) must clear chain without calling last_point()"
    );
    assert!(driven.answer(&mut pump, &first).unwrap().token.is_some());
    driven.drain(&mut pump);
    pump.finish();
}
