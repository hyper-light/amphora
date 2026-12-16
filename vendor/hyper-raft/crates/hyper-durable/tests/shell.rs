//! The shell's rules one at a time, and every bound of `docs/durable.md` §6 at its edge: the
//! writes out, the entries behind the fence, the reads, the snapshot reports kept while
//! stalled, the budget, the arena; what opening repairs (§4.3); the unwind boundary; and the
//! threads an owner's replicas cost, which do not grow with them.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::cast_possible_truncation,
    clippy::cognitive_complexity,
    clippy::unreachable,
    clippy::panic_in_result_fn
)]

mod support;

use std::task::Waker;

use hyper_durable::{
    Budget, Bytes, Cause, Compaction, EntryRef, Fatal, Fault, LogStore, OpenError, Output, Owner,
    Point, RamStore, Replica, ReplicaError, Settings, StateMachine, StoreView, Unbounded, Write,
};
use hyper_raft::proto::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState, Entry,
    EntryType, HardState, Message, MessageType, Snapshot, SnapshotMetadata,
};
use hyper_raft::{Fates, StorageError};
use support::cluster::settings;
use support::{Kv, KvState, Seeded, SimStore};

fn voters(ids: &[u64]) -> ConfState {
    ConfState {
        voters: ids.to_vec(),
        ..ConfState::default()
    }
}

fn waker() -> &'static Waker {
    Waker::noop()
}

type Sim<B = Unbounded> = Replica<SimStore, Kv, B>;

/// A sole voter on a store of `depth`, elected: it commits alone.
fn sole<B: Budget>(depth: usize, budget: B, tune: impl FnOnce(&mut Settings)) -> Sim<B> {
    let mut s = settings(1, 7);
    tune(&mut s);
    let mut r = Replica::open(
        &s,
        SimStore::new(depth),
        Kv::new(voters(&[1]), false),
        budget,
    )
    .unwrap();
    r.campaign().unwrap();
    pump(&mut r);
    assert!(r.is_leader());
    r
}

/// Elects member 1 of three by hand: it campaigns, and the test answers its pre-votes and then
/// its votes as if from the other two.
fn elect_by_hand(r: &mut Sim) {
    r.campaign().unwrap();
    for asked in [MessageType::MsgRequestPreVote, MessageType::MsgRequestVote] {
        let answer = match asked {
            MessageType::MsgRequestPreVote => MessageType::MsgRequestPreVoteResponse,
            _ => MessageType::MsgRequestVoteResponse,
        };
        let out = pump(r);
        for m in out.messages {
            if m.msg_type == asked {
                r.step(Message {
                    msg_type: answer,
                    from: m.to,
                    to: 1,
                    term: m.term,
                    ..Message::default()
                })
                .unwrap();
            }
        }
    }
    pump(r);
    assert!(r.is_leader());
}

/// Drives `r` and makes every write durable until nothing is out and nothing more to do.
fn pump<B: Budget>(r: &mut Sim<B>) -> Output<(u64, Vec<u8>)> {
    let mut all = Output::default();
    let mut out = Output::default();
    for _ in 0..10_000 {
        out.clear();
        let driven = r.drive(now(), waker(), &mut out).unwrap();
        all.messages.append(&mut out.messages);
        all.answers.append(&mut out.answers);
        all.reads.append(&mut out.reads);
        all.displaced.append(&mut out.displaced);
        let mut made = false;
        while r.log_mut().make_durable() {
            made = true;
        }
        if !made && !driven.more && driven.out == 0 && r.log_mut().unanswered() == 0 {
            return all;
        }
    }
    panic!("the replica never rested");
}

fn change(kind: ConfChangeType, node_id: u64) -> ConfChangeV2 {
    ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: kind,
            node_id,
        }],
        context: Vec::new(),
    }
}

/// The core takes `Ready`s ahead of their persistence up to the store's depth, and the shell
/// keeps at most one write of its own beside them; past them it takes none, and nothing
/// refuses: the proposals wait in the core.
#[test]
fn the_writes_out_never_pass_the_stores_depth() {
    for depth in [1, 2, 3] {
        let mut r = sole(depth, Unbounded, |_| {});
        let mut out = Output::default();
        let mut deepest = 0;
        for i in 0..64u64 {
            r.propose(Vec::new(), i.to_le_bytes().to_vec()).unwrap();
            out.clear();
            r.drive(now(), waker(), &mut out).unwrap();
            deepest = deepest.max(r.in_flight());
            assert!(r.core().in_flight() <= depth, "depth {depth}");
            assert!(r.in_flight() <= depth + 1, "depth {depth}");
        }
        assert_eq!(deepest, depth, "depth {depth}: the pipeline never filled");
        pump(&mut r);
        assert_eq!(r.machine().now.entries.len(), 65, "depth {depth}");
    }
}

/// A sole voter states the commit of its own entries in the write that holds them (focal F17's
/// `sole_commit`): once that write is durable the commit is logged, with no write of its own.
#[test]
fn a_sole_voter_logs_its_commit_in_the_write_of_its_entries() {
    let mut r = sole(3, Unbounded, |_| {});
    let submits = r.log_mut().events.submits;
    r.propose(Vec::new(), b"x".to_vec()).unwrap();
    pump(&mut r);
    let last = r.applied().index;
    assert_eq!(r.log_mut().disk.hard.commit, last);
    assert_eq!(
        r.log_mut().events.submits,
        submits + 1,
        "a write of its own for the commit"
    );
    // Many entries, one write each, and never a write of the commit alone (§4.1).
    let before = r.writes();
    for i in 0..32u64 {
        r.propose(Vec::new(), i.to_le_bytes().to_vec()).unwrap();
        pump(&mut r);
    }
    let after = r.writes();
    assert_eq!(after.readies - before.readies, 32);
    assert_eq!((after.fenced, after.quiet), (before.fenced, before.quiet));
}

/// A change waits behind the fence until a write states its commit; entries committed after it
/// wait with it, at most a page from each write out and the page of the `Ready` that gave it
/// (`docs/durable.md` §6); the replica takes no `Ready` meanwhile.
#[test]
fn a_change_waits_behind_the_fence_and_what_waits_is_bounded() {
    // A member that does not decide alone: three voters of whom two are elsewhere, driven by
    // hand with acknowledgements sent as if from them.
    let depth = 3;
    let page = 256u64;
    let mut s = settings(1, 9);
    s.core.max_committed_size_per_ready = page;
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(depth),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    elect_by_hand(&mut r);
    let ack = |r: &mut Sim| {
        let index = r.core().raft.log().last_index().unwrap();
        let term = r.term();
        r.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: 2,
            to: 1,
            term,
            index,
            ..Message::default()
        })
        .unwrap();
    };
    ack(&mut r);
    pump(&mut r);
    // The change, then entries behind it, all committed by member 2's acknowledgement while
    // the leader's own writes are out.
    r.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 4))
        .unwrap();
    let changed_at = r.core().raft.log().last_index().unwrap();
    for i in 0..40u64 {
        r.propose(Vec::new(), vec![i as u8; 32]).unwrap();
        let mut out = Output::default();
        r.drive(now(), waker(), &mut out).unwrap();
    }
    let mut held = None;
    for _ in 0..200 {
        ack(&mut r);
        let mut out = Output::default();
        r.drive(now(), waker(), &mut out).unwrap();
        if let Some(range) = r.behind_fence() {
            held = Some(range);
            let entry = 32 + hyper_raft::wire::ENTRY_FIXED_BYTES as u64;
            let bytes = (range.1 - range.0) * entry;
            assert!(
                bytes <= (depth as u64 + 1) * (page + entry),
                "{range:?}: {bytes} bytes behind the fence"
            );
            assert!(
                r.configuration().learners.is_empty(),
                "applied behind the fence"
            );
            assert!(!r.core().has_ready() || r.in_flight() > 0 || r.log_mut().pending() > 0);
        }
        r.log_mut().make_durable();
    }
    assert!(held.is_some(), "nothing waited behind the fence");
    pump(&mut r);
    assert_eq!(r.configuration().learners, vec![4]);
    // The change applied only once a durable write stated its commit (§4.1); the ordinary
    // entries after it applied on the volatile commit, which costs no write of its own.
    assert!(r.durable_commit() >= changed_at);
    // A whole quiet period on, the quiet write states what was applied.
    let quiet = u64::try_from(settings(1, 9).quiet.as_nanos()).unwrap();
    let later = now() + 1_000 * quiet;
    for at in [later, later + quiet + 1, later + quiet + 2] {
        let mut out = Output::default();
        r.drive(at, waker(), &mut out).unwrap();
        while r.log_mut().make_durable() {}
    }
    let mut out = Output::default();
    r.drive(later + quiet + 3, waker(), &mut out).unwrap();
    assert!(r.durable_commit() >= r.applied().index);
}

/// A member whose applied index ran past its durable commit asks its owner to drive it when its
/// quiet period ends (`Replica::deadline`, `Driven::wake`), and that drive writes the commit
/// (`docs/durable.md` §4.1). A follower's commit moves alone, with no write of its own, and electing
/// by suspicion it has no timer of the core's: before, nothing drove it again, and a group that went
/// quiet stayed past what its logs state (found by `benches/quiet.rs`).
#[test]
fn a_follower_past_its_durable_commit_asks_to_be_driven_when_its_quiet_period_ends() {
    let s = settings(1, 7);
    let quiet = u64::try_from(s.quiet.as_nanos()).unwrap();
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(3),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    // Member 2 leads term 1.
    r.step(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    let last = r.core().raft.log().last_index().unwrap();
    let log_term = r.core().raft.log().term(last).unwrap();
    // An entry, then its commit alone.
    r.step(Message {
        msg_type: MessageType::MsgAppend,
        from: 2,
        to: 1,
        term: 1,
        index: last,
        log_term,
        commit: last,
        entries: vec![Entry {
            index: last + 1,
            term: 1,
            data: b"entry".to_vec(),
            ..Entry::default()
        }],
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    r.step(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        commit: last + 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    assert_eq!(r.applied().index, last + 1);
    assert!(
        r.durable_commit() < last + 1,
        "the commit moved alone: no write states it"
    );
    let due = r
        .deadline()
        .expect("a deadline while a commit is applied and unwritten");
    let at = now();
    assert!(due > at && due <= at + quiet, "due {due} at {at}");
    let mut out = Output::default();
    r.drive(due, waker(), &mut out).unwrap();
    while r.log_mut().make_durable() {}
    out.clear();
    r.drive(due + 1, waker(), &mut out).unwrap();
    assert!(r.durable_commit() >= r.applied().index);
    assert_eq!(r.writes().quiet, 1);
    assert_eq!(r.deadline(), None, "nothing left to drive it for");
}

/// An owner whose period is a measure that moves states it as it moves (`Replica::set_quiet`), as
/// an event-driven owner's is the interval its liveness stream sends at: a commit that moved alone
/// is written once the period in force has passed, judged by the period stated last, not by the
/// one it was opened with.
#[test]
fn a_quiet_period_restated_by_the_owner_judges_the_commit_written_alone() {
    let mut s = settings(1, 7);
    s.quiet = std::time::Duration::from_nanos(10);
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(3),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    r.step(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    let last = r.core().raft.log().last_index().unwrap();
    let log_term = r.core().raft.log().term(last).unwrap();
    r.step(Message {
        msg_type: MessageType::MsgAppend,
        from: 2,
        to: 1,
        term: 1,
        index: last,
        log_term,
        commit: last,
        entries: vec![Entry {
            index: last + 1,
            term: 1,
            data: b"entry".to_vec(),
            ..Entry::default()
        }],
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    // The owner's period grows before the commit moves alone.
    let longer = 1_000_000u64;
    r.set_quiet(std::time::Duration::from_nanos(longer));
    r.step(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        commit: last + 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    assert_eq!(r.applied().index, last + 1);
    assert!(r.durable_commit() < last + 1);
    let at = now();
    let due = r
        .deadline()
        .expect("a deadline for the commit applied and unwritten");
    assert!(
        due > at + 10 && due <= at + longer,
        "due {due} at {at}: the period stated last"
    );
    // Past the period it opened with and short of the one stated: no write of the commit.
    let mut out = Output::default();
    r.drive(at + 20, waker(), &mut out).unwrap();
    assert_eq!(r.writes().quiet, 0);
    r.drive(due, waker(), &mut out).unwrap();
    while r.log_mut().make_durable() {}
    out.clear();
    r.drive(due + 1, waker(), &mut out).unwrap();
    assert_eq!(r.writes().quiet, 1);
    assert!(r.durable_commit() >= r.applied().index);
}

/// A write refused for room stalls the replica: inputs are refused `Stalled`, its campaigns held
/// whatever its detectors say, snapshot reports kept (one a member, members only), and the
/// refused writes are made again, in order, once the log has room; nothing was lost.
#[test]
fn a_write_refused_for_room_stalls_the_replica_until_it_is_made_again() {
    let mut r = sole(3, Unbounded, |s| s.core.limits.pending_reads = 8);
    for i in 0..3u64 {
        r.propose(Vec::new(), i.to_le_bytes().to_vec()).unwrap();
        let mut out = Output::default();
        r.drive(now(), waker(), &mut out).unwrap();
    }
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    r.log_mut().make_durable();
    r.log_mut().full = true;
    let mut out = Output::default();
    let driven = r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    assert_eq!(
        driven.stalled,
        Some(Fault::Room("the group's retained bound"))
    );
    assert!(out.messages.is_empty() && out.answers.is_empty());
    assert_eq!(
        r.propose(Vec::new(), b"no".to_vec()),
        Err(ReplicaError::Stalled)
    );
    assert_eq!(r.step(Message::default()), Err(ReplicaError::Stalled));
    assert_eq!(r.read(b"r".to_vec()), Err(ReplicaError::Stalled));
    assert_eq!(r.campaign(), Err(ReplicaError::Stalled));
    let term = r.term();
    r.suspect(2).unwrap();
    for _ in 0..100 {
        let mut out = Output::default();
        let driven = r.drive(now(), waker(), &mut out).unwrap();
        assert_eq!(driven.wake, None, "a stalled member is due for nothing");
    }
    assert_eq!(r.term(), term, "a stalled member campaigned");
    for member in [1, 9, 1] {
        r.report_snapshot(member, true).unwrap();
    }
    r.log_mut().full = false;
    // Nothing is made again until room may have been freed: the owner says so.
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    r.resume();
    pump(&mut r);
    assert!(!r.is_stalled());
    assert_eq!(r.machine().now.entries.len(), 4);
    r.propose(Vec::new(), b"after".to_vec()).unwrap();
    pump(&mut r);
    assert_eq!(r.machine().now.entries.len(), 5);
}

/// A refused write's messages leave with the write made again only while the core's log still
/// holds the entry it ended at when that write was laid out. A follower acknowledged a leader's
/// entries in a write the log then refused, and took a later leader's append that cut those
/// entries away before the refusal came: made again, the write held the cut log, and the
/// acknowledgement left over it (I2; the shell's simulation, seed 3828 of its second shape:
/// "member 1's MsgAppendResponse: Durability { member: 1, rule: I2, at: 46, held: 41 }").
#[test]
fn a_refused_writes_acknowledgement_of_entries_cut_since_never_leaves() {
    let mut r: Sim = Replica::open(
        &settings(1, 7),
        SimStore::new(2),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    let append = |from: u64, term: u64, entries: Vec<Entry>| Message {
        msg_type: MessageType::MsgAppend,
        from,
        to: 1,
        term,
        entries,
        ..Message::default()
    };
    let entry = |index: u64, term: u64| Entry {
        index,
        term,
        data: format!("{index}/{term}").into_bytes(),
        ..Entry::default()
    };
    // Member 3 leads term 1: three entries, acknowledged in the write that holds them.
    r.step(append(3, 1, vec![entry(1, 1), entry(2, 1), entry(3, 1)]))
        .unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(r.in_flight(), 1);
    assert!(
        out.messages.is_empty(),
        "an acknowledgement waits for its write"
    );
    // Member 2 leads term 2, and its first entry cuts term 1's away while that write is out.
    r.step(append(2, 2, vec![entry(1, 2)])).unwrap();
    // The write is refused for room: the replica stalls, and makes it again once let go.
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    r.log_mut().make_durable();
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    r.resume();
    let all = pump(&mut r);
    assert!(!r.is_stalled());
    let acknowledged: Vec<(u64, u64)> = all
        .messages
        .iter()
        .chain(&out.messages)
        .filter(|m| m.msg_type == MessageType::MsgAppendResponse && !m.reject)
        .map(|m| (m.to, m.index))
        .collect();
    assert!(
        acknowledged.iter().all(|&(to, _)| to != 3),
        "member 3's entries, cut away, were acknowledged to it: {acknowledged:?}"
    );
    // What the log holds is member 2's, and member 2 hears so.
    assert_eq!(r.log_mut().disk.entry(1).map(|e| e.term), Some(2));
    assert!(acknowledged.contains(&(2, 1)), "{acknowledged:?}");
}

/// A write that held the fast track's proposals, refused for room, is made again with them once
/// the log has room: the core keeps the proposals of every write issued until its notice
/// (`RawNode::issued_proposals`). The replica was fenced here before, so a full log cost a fast
/// group its member.
#[test]
fn a_write_of_fast_proposals_refused_for_room_is_made_again_with_them() {
    let mut s = settings(1, 7);
    s.core.fast = true;
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(3),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    // Member 2 leads term 1: a member proposes by the fast track only knowing a leader.
    r.step(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    let index = r.propose_fast(Vec::new(), b"held".to_vec()).unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(
        r.core().issued_proposals().any(|p| p.index == index),
        "the write out holds the proposal"
    );
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    r.log_mut().make_durable();
    r.log_mut().full = true;
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    assert!(
        r.log_mut().disk.proposals.iter().all(|p| p.index != index),
        "the refused write left nothing"
    );
    r.log_mut().full = false;
    r.resume();
    pump(&mut r);
    assert_eq!(r.fenced(), None);
    assert!(!r.is_stalled());
    assert!(
        r.log_mut()
            .disk
            .proposals
            .iter()
            .any(|p| p.index == index && p.data == b"held"),
        "made again, the write holds the proposal"
    );
    assert_eq!(r.core().issued_proposals().count(), 0);
}

/// A fast proposal whose index another entry took is given back to its proposer
/// (`Output::displaced`): the core says it in each `Ready` (`hyper_raft::Ready::displaced`), and a
/// shell that let it go left the proposer waiting on an entry no member will apply.
#[test]
fn a_fast_proposal_another_entry_took_the_index_of_is_given_back() {
    let mut s = settings(1, 7);
    s.core.fast = true;
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(3),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    r.step(Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    let last = r.core().raft.log().last_index().unwrap();
    let log_term = r.core().raft.log().term(last).unwrap();
    let index = r.propose_fast(Vec::new(), b"mine".to_vec()).unwrap();
    assert_eq!(index, last + 1);
    pump(&mut r);
    // The leader took another entry at the index and a classic quorum committed it.
    r.step(Message {
        msg_type: MessageType::MsgAppend,
        from: 2,
        to: 1,
        term: 1,
        index: last,
        log_term,
        commit: index,
        classic: Some(index),
        entries: vec![Entry {
            index,
            term: 1,
            data: b"theirs".to_vec(),
            ..Entry::default()
        }],
        ..Message::default()
    })
    .unwrap();
    let given = pump(&mut r).displaced;
    assert_eq!(
        given.len(),
        1,
        "the proposer hears its proposal was not taken"
    );
    assert_eq!(given[0].index, index);
    assert_eq!(given[0].data, b"mine");
}

/// Reads past the core's bound are refused, counting those the replica holds for its apply.
#[test]
fn reads_past_the_bound_are_refused() {
    let mut r = sole(1, Unbounded, |s| s.core.limits.pending_reads = 4);
    for i in 0..4u8 {
        r.read(vec![i]).unwrap();
    }
    assert!(matches!(
        r.read(vec![9]),
        Err(ReplicaError::Refused(hyper_raft::Error::Capacity(_)))
    ));
    let out = pump(&mut r);
    assert_eq!(out.reads.len(), 4);
    r.read(vec![10]).unwrap();
}

/// The budget refuses an input it cannot hold, and nothing changes; what it holds follows the
/// replica's resident bytes.
#[test]
fn the_budget_refuses_what_it_cannot_hold_and_follows_what_is_held() {
    let mut r = sole(2, Bytes::new(1 << 20), |_| {});
    let held = r.charged();
    assert!(held > 0);
    let last = r.core().raft.log().last_index().unwrap();
    assert!(matches!(
        r.propose(Vec::new(), vec![0; 2 << 20]),
        Err(ReplicaError::Budget(_))
    ));
    assert_eq!(r.core().raft.log().last_index().unwrap(), last);
    r.propose(Vec::new(), vec![0; 1024]).unwrap();
    pump(&mut r);
    assert_eq!(r.machine().now.entries.len(), 2);
}

/// A full budget refuses what brings the core something it keeps, and takes what lets it drain
/// (kiln's CP-T2.2): a proposal and an append with an entry are refused for room, and an
/// acknowledgement, which carries no entry, snapshot or context and is answered with nothing, is
/// taken, so a full leader still hears what commits and hands over.
#[test]
fn a_full_budget_takes_what_lets_it_drain_and_refuses_what_it_would_keep() {
    let mut r = sole(2, Bytes::new(1 << 20), |_| {});
    // Past the room and all the replica holds, which a trim could give back.
    let room = r.budget_mut().room().unwrap() as u64;
    let past = room + r.charged() + 1;
    r.budget_mut().charge(past);
    assert_eq!(r.budget_mut().room(), Some(0));
    assert!(matches!(
        r.propose(Vec::new(), vec![0; 16]),
        Err(ReplicaError::Budget(_))
    ));
    let term = r.term();
    let append = Message {
        msg_type: MessageType::MsgAppend,
        from: 2,
        to: 1,
        term: term + 1,
        entries: vec![Entry {
            term: term + 1,
            index: 99,
            data: vec![1; 16],
            ..Entry::default()
        }],
        ..Message::default()
    };
    assert!(matches!(r.step(append), Err(ReplicaError::Budget(_))));
    for msg_type in [
        MessageType::MsgAppendResponse,
        MessageType::MsgHeartbeatResponse,
    ] {
        let outcome = r.step(Message {
            msg_type,
            from: 2,
            to: 1,
            term,
            ..Message::default()
        });
        assert!(
            !matches!(outcome, Err(ReplicaError::Budget(_))),
            "{msg_type:?} refused for room: {outcome:?}"
        );
    }
    let lease_hb_ack = r.step(Message {
        msg_type: MessageType::MsgHeartbeatResponse,
        from: 2,
        to: 1,
        term,
        context: vec![1, 2, 3, 4, 5, 6, 7],
        ..Message::default()
    });
    assert!(
        !matches!(lease_hb_ack, Err(ReplicaError::Budget(_))),
        "MsgHeartbeatResponse carrying echoed lease token refused for room: {lease_hb_ack:?}"
    );
}

/// A state machine that unwinds on an entry.
struct Boom(Kv);
impl StateMachine for Boom {
    type Answer = (u64, Vec<u8>);
    fn apply(
        &mut self,
        entry: &EntryRef<'_>,
        answers: &mut Vec<Self::Answer>,
    ) -> Result<(), Fatal> {
        if entry.data == b"boom" {
            panic!("the application unwound");
        }
        if entry.data == b"bomb" {
            std::panic::panic_any(Bomb);
        }
        self.0.apply(entry, answers)
    }
    fn apply_change(
        &mut self,
        at: Point,
        change: &ConfChangeV2,
        c: &ConfState,
    ) -> Result<(), Fatal> {
        self.0.apply_change(at, change, c)
    }
    fn durable(&self) -> Point {
        self.0.durable()
    }
    fn configuration(&self) -> &ConfState {
        self.0.configuration()
    }
    fn acts_at_start(&self, entry: &EntryRef<'_>) -> bool {
        self.0.acts_at_start(entry)
    }
    fn image(&mut self, into: &mut Vec<u8>) -> Result<(Point, ConfState), Fatal> {
        self.0.image(into)
    }
    fn image_bytes(&self) -> Option<u64> {
        self.0.image_bytes()
    }
    fn install(&mut self, image: &[u8], at: Point, c: &ConfState) -> Result<(), Fatal> {
        self.0.install(image, at, c)
    }
    fn persist(&mut self) -> Result<(), Fatal> {
        self.0.persist()
    }
}

/// A panic payload whose drop unwinds too.
struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        panic!("a payload that unwinds as it drops");
    }
}

/// An unwind of the state machine fences the replica and is reported, never propagated, its
/// payload dropped inside a boundary too: one whose drop unwinds again fences it all the same.
#[test]
fn an_unwind_inside_a_call_fences_the_replica() {
    for data in [b"boom", b"bomb"] {
        an_unwind_of(data);
    }
}

fn an_unwind_of(data: &[u8]) {
    let mut r = Replica::open(
        &settings(1, 3),
        RamStore::new(),
        Boom(Kv::new(voters(&[1]), false)),
        Unbounded,
    )
    .unwrap();
    r.campaign().unwrap();
    let mut out = Output::default();
    for _ in 0..8 {
        r.drive(now(), waker(), &mut out).unwrap();
    }
    r.propose(Vec::new(), data.to_vec()).unwrap();
    let mut fenced = None;
    for _ in 0..8 {
        if let Err(e) = r.drive(now(), waker(), &mut out) {
            fenced = Some(e);
            break;
        }
    }
    assert_eq!(fenced, Some(ReplicaError::Fenced(Cause::Unwound)));
    assert_eq!(r.suspect(2), Err(ReplicaError::Fenced(Cause::Unwound)));
}

fn entries(first: u64, terms: &[u64]) -> Vec<Entry> {
    terms
        .iter()
        .enumerate()
        .map(|(i, &term)| Entry {
            index: first + i as u64,
            term,
            data: vec![1],
            ..Entry::default()
        })
        .collect()
}

fn store_with(entries: &[Entry], commit: u64) -> RamStore {
    let mut store = RamStore::new();
    store
        .write_now(&Write {
            entries: Some(hyper_durable::Entries { first: 1, entries }),
            hard_state: Some(HardState {
                term: 2,
                vote: 1,
                commit,
                held_index: 0,
                held_term: 0,
            }),
            ..Write::default()
        })
        .unwrap();
    store
}

fn machine_at(point: Point) -> Kv {
    let mut kv = Kv::new(voters(&[1, 2, 3]), false);
    kv.now.applied = point;
    kv.durable.applied = point;
    kv
}

/// §4.3, case 1: a snapshot the state machine installed and the log never recorded: the log
/// starts there, holds nothing past it, and records it committed.
#[test]
fn an_install_the_log_never_recorded_is_finished_at_open() {
    let store = store_with(&entries(1, &[1, 1, 2, 2, 2]), 3);
    let r: Replica<RamStore, Kv> = Replica::open(
        &settings(1, 1),
        store,
        machine_at(Point { index: 8, term: 2 }),
        Unbounded,
    )
    .unwrap();
    let view = r.core().store().log().view().unwrap();
    assert_eq!((view.start, view.last), (Point { index: 8, term: 2 }, 8));
    assert_eq!(view.hard_state.commit, 8);
    assert_eq!(view.hard_state.term, 2, "the term and vote are kept");
}

/// §4.3, case 2: a state machine past the log's commit, within its entries: the commit rises to
/// it, and the entries stay.
#[test]
fn a_state_machine_past_the_logs_commit_raises_it() {
    let store = store_with(&entries(1, &[1, 1, 2, 2, 2]), 2);
    let r: Replica<RamStore, Kv> = Replica::open(
        &settings(1, 1),
        store,
        machine_at(Point { index: 4, term: 2 }),
        Unbounded,
    )
    .unwrap();
    let view = r.core().store().log().view().unwrap();
    assert_eq!(
        (view.start.index, view.last, view.hard_state.commit),
        (0, 5, 4)
    );
    assert_eq!(r.applied().index, 4);
}

/// §4.3, case 3: a state machine past the log's last entry (a lost last frame, or a leader that
/// applied before its own write was durable): the log starts at the state machine's point, whose
/// term the state machine reports.
#[test]
fn a_state_machine_past_the_logs_last_entry_moves_its_start() {
    let store = store_with(&entries(1, &[1, 1, 2]), 2);
    let r: Replica<RamStore, Kv> = Replica::open(
        &settings(1, 1),
        store,
        machine_at(Point { index: 5, term: 2 }),
        Unbounded,
    )
    .unwrap();
    let view = r.core().store().log().view().unwrap();
    assert_eq!(
        (view.start, view.last, view.hard_state.commit),
        (Point { index: 5, term: 2 }, 5, 5)
    );
}

/// I8: a log that starts past what the state machine holds durably does not open.
#[test]
fn a_log_that_starts_past_the_state_machine_does_not_open() {
    let mut store = store_with(&entries(1, &[1, 1, 2, 2, 2]), 5);
    store
        .write_now(&Write {
            start: Some(Point { index: 4, term: 2 }),
            ..Write::default()
        })
        .unwrap();
    let opened: Result<Replica<RamStore, Kv>, _> = Replica::open(
        &settings(1, 1),
        store,
        machine_at(Point { index: 2, term: 1 }),
        Unbounded,
    );
    assert!(matches!(
        opened,
        Err(OpenError::StartPastMachine {
            start: 4,
            machine: 2
        })
    ));
}

/// A store holding two entries of term 1, marked through 5 of term 1.
fn marked_store() -> SimStore {
    let mut store = SimStore::new(1);
    store
        .write_now(&Write {
            entries: Some(hyper_durable::Entries {
                first: 1,
                entries: &entries(1, &[1, 1]),
            }),
            hard_state: Some(HardState {
                term: 1,
                vote: 1,
                commit: 1,
                held_index: 0,
                held_term: 0,
            }),
            ..Write::default()
        })
        .unwrap();
    store.mark = Some(Point { index: 5, term: 1 });
    store
}

/// A marked member (its log may lack entries it acknowledged) of three voters refuses its vote
/// to a candidate behind its mark, and campaigns on its log (core step R-7): its requests name
/// its log's last entry, not the mark, and once its detectors suspect every peer its campaign is
/// timed.
#[test]
fn a_marked_member_campaigns_on_its_log_and_votes_by_its_mark() {
    let mut r: Sim = Replica::open(
        &settings(2, 1),
        marked_store(),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    assert_eq!(r.mark(), Some(Point { index: 5, term: 1 }));
    r.step(Message {
        msg_type: MessageType::MsgRequestVote,
        from: 3,
        to: 2,
        term: 2,
        log_term: 1,
        index: 3,
        ..Message::default()
    })
    .unwrap();
    let out = pump(&mut r);
    assert!(
        out.messages
            .iter()
            .filter(|m| m.msg_type == MessageType::MsgRequestVoteResponse)
            .all(|m| m.reject),
        "{:?}",
        out.messages
    );
    assert_eq!(r.campaign(), Ok(()));
    let out = pump(&mut r);
    let asked: Vec<_> = out
        .messages
        .iter()
        .filter(|m| {
            matches!(
                m.msg_type,
                MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
            )
        })
        .map(|m| (m.to, m.index, m.log_term))
        .collect();
    assert_eq!(asked, vec![(1, 2, 1), (3, 2, 1)]);
}

/// A marked member of two voters takes no part in elections: the other is no quorum without
/// it, so it refuses to campaign and sends no request for votes, though it opened knowing no
/// leader and its detectors suspect its peer: the core holds its campaigns, and it is due for
/// nothing.
#[test]
fn a_marked_member_of_two_takes_no_part_in_elections() {
    let mut r: Sim = Replica::open(
        &settings(2, 1),
        marked_store(),
        Kv::new(voters(&[1, 2]), false),
        Unbounded,
    )
    .unwrap();
    assert_eq!(r.campaign(), Err(ReplicaError::Marked));
    r.set_timing(hyper_raft::Timing {
        span: std::time::Duration::from_millis(1),
        round: std::time::Duration::from_millis(1),
        election: std::time::Duration::from_millis(2),
    })
    .unwrap();
    r.suspect(1).unwrap();
    let start = now();
    let mut out = Output::default();
    for step in 0..100u64 {
        out.clear();
        let at = start + step * 1_000_000;
        let driven = r.drive(at, waker(), &mut out).unwrap();
        assert_eq!(driven.wake, None, "a marked member is due for nothing");
    }
    let out = pump(&mut r);
    assert!(
        !out.messages.iter().any(|m| matches!(
            m.msg_type,
            MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
        )),
        "{:?}",
        out.messages
    );
}

/// The flushes that made a term or vote durable feed hyper-timing's fold.
#[test]
fn a_votes_flush_is_folded() {
    let r = sole(2, Unbounded, |_| {});
    assert!(r.flushes().flushes() >= 1);
    assert!(r.last_durable().is_some());
}

/// The owner drives each queued replica once a turn, for one `Ready`, and queues again one with
/// more: every replica moves each turn, whatever the others hold. The arena refuses past its
/// slots, and a handle to an emptied slot finds nothing.
#[test]
fn the_owner_gives_each_replica_one_ready_a_turn() {
    let wakers: Vec<Waker> = (0..3).map(|_| Waker::noop().clone()).collect();
    let mut owner: Owner<RamStore, Kv, Unbounded> = Owner::new(wakers);
    let mut handles = Vec::new();
    for _ in 0..3 {
        let mut r = Replica::open(
            &settings(1, 5),
            RamStore::new(),
            Kv::new(voters(&[1]), false),
            Unbounded,
        )
        .unwrap();
        r.campaign().unwrap();
        handles.push(owner.insert(r).map_err(|_| ()).unwrap());
    }
    let extra = Replica::open(
        &settings(1, 5),
        RamStore::new(),
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    assert!(owner.insert(extra).is_err());
    let mut out = Output::default();
    for _ in 0..50 {
        owner.turn(now(), &mut out, |_, d, _| {
            d.unwrap();
        });
        for &h in &handles {
            owner.schedule(h);
        }
    }
    // One replica is given far more to do: each turn still drives every one once.
    for i in 0..200u64 {
        owner
            .get_mut(handles[0])
            .unwrap()
            .propose(Vec::new(), i.to_le_bytes().to_vec())
            .unwrap();
    }
    owner
        .get_mut(handles[1])
        .unwrap()
        .propose(Vec::new(), b"one".to_vec())
        .unwrap();
    for &h in &handles {
        owner.schedule(h);
    }
    let mut driven = [0u32; 3];
    for _ in 0..4 {
        owner.turn(now(), &mut out, |h, d, _| {
            d.unwrap();
            driven[h.slot()] += 1;
        });
        // A RamStore's answer wakes the slot; the noop waker cannot, so the test does.
        for &h in &handles {
            owner.woken(h.slot());
        }
    }
    assert!(driven.iter().all(|&d| d == 4), "{driven:?}");
    let applied: Vec<u64> = handles
        .iter()
        .map(|&h| owner.get(h).unwrap().applied().index)
        .collect();
    assert!(
        applied[1] > 1,
        "the light replica waited behind the heavy one: {applied:?}"
    );
    let removed = owner.remove(handles[2]).unwrap();
    drop(removed);
    assert!(owner.get(handles[2]).is_none());
    let again = Replica::open(
        &settings(1, 5),
        RamStore::new(),
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    let h = owner.insert(again).map_err(|_| ()).unwrap();
    assert_eq!(h.slot(), handles[2].slot());
    assert!(
        owner.get(handles[2]).is_none(),
        "a stale handle found the slot's new replica"
    );
}

/// A leader of three, elected by hand, whose followers' answers are stepped in by the test.
fn led(depth: usize, ahead: bool) -> Sim {
    let mut s = settings(1, 9);
    s.core.apply_unpersisted = ahead;
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(depth),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    elect_by_hand(&mut r);
    r
}

fn acknowledge(r: &mut Sim, from: u64) {
    let index = r.core().raft.log().last_index().unwrap();
    let term = r.term();
    r.step(Message {
        msg_type: MessageType::MsgAppendResponse,
        from,
        to: 1,
        term,
        index,
        ..Message::default()
    })
    .unwrap();
}

/// §4.2 (core step R-6, `Config::apply_unpersisted`): a leader whose followers hold an entry of
/// its term before its own disk does applies it on the commit and answers its caller then, its
/// disk the slowest of the quorum; without it, the answer waits for its own write.
#[test]
fn a_leader_applies_its_own_term_before_its_write_is_durable() {
    for ahead in [false, true] {
        let mut r = led(3, ahead);
        r.propose(Vec::new(), b"fast".to_vec()).unwrap();
        let mut out = Output::default();
        r.drive(now(), waker(), &mut out).unwrap();
        acknowledge(&mut r, 2);
        acknowledge(&mut r, 3);
        out.clear();
        r.drive(now(), waker(), &mut out).unwrap();
        let answered = out.answers.iter().any(|(_, data)| data == b"fast");
        let disk = r.log_mut().disk.last();
        assert_eq!(
            answered,
            ahead,
            "ahead {ahead}: applied {:?}, disk through {disk}",
            r.applied()
        );
        if ahead {
            assert!(r.applied().index > disk);
        }
        pump(&mut r);
        assert!(r.machine().now.entries.iter().any(|(_, _, d)| d == b"fast"));
    }
}

/// The owner's policy reaches the core through the replica: the member's election priority, in
/// force once it has a term, and a member's window, refused for a member the configuration does
/// not name; and the owner reads its budget there, holding what the replica charged.
#[test]
fn the_owners_priority_and_windows_reach_the_core_and_its_budget_reads_what_is_charged() {
    let mut r = led(2, false);
    r.set_priority(7);
    assert_eq!(r.core().raft.priority_in_force(), 7);
    assert!(r.set_inflight_bytes(2, 4096));
    let progress = r.core().raft.tracker().get(2).unwrap();
    assert_eq!(progress.inflights.byte_cap(), 4096);
    assert!(
        !r.set_inflight_bytes(9, 4096),
        "a member the configuration does not name"
    );
    let mut b = sole(1, Bytes::new(1 << 20), |_| {});
    let used = b.budget_mut().used();
    assert_eq!(used, b.charged());
}

/// A read a quorum confirmed at an index the member has not applied waits in the replica, counted
/// by `reads_held`, and is given out by the drive that applies through its index: a leader whose
/// followers hold its entry before its own disk does confirms the read at the commit its own write
/// has not reached (`Config::apply_unpersisted` off).
#[test]
fn a_read_confirmed_ahead_of_the_apply_is_held_until_the_apply_reaches_it() {
    let mut r = led(3, false);
    r.propose(Vec::new(), b"x".to_vec()).unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    let commit = r.core().raft.log().committed();
    assert!(
        commit > r.applied().index,
        "the leader's own write is not durable"
    );
    r.read(b"r".to_vec()).unwrap();
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    let rounds: Vec<Message> = out
        .messages
        .iter()
        .filter(|m| m.msg_type == MessageType::MsgHeartbeat)
        .cloned()
        .collect();
    assert!(!rounds.is_empty(), "the read's round of heartbeats left");
    for m in rounds {
        r.step(Message {
            msg_type: MessageType::MsgHeartbeatResponse,
            from: m.to,
            to: 1,
            term: m.term,
            context: m.context.clone(),
            ..Message::default()
        })
        .unwrap();
    }
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(out.reads.is_empty());
    assert_eq!(r.reads_held(), 1);
    let out = pump(&mut r);
    assert_eq!(out.reads, vec![(b"r".to_vec(), commit)]);
    assert_eq!(r.reads_held(), 0);
}

/// The owner's clock in nanoseconds, simulated: each reading a nanosecond after the one before, so
/// time only moves forward, as an owner's monotonic clock does, and every run reads the same times.
/// No test here waits on elapsed time; those that judge time state it outright.
fn now() -> u64 {
    thread_local! {
        static CLOCK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
    CLOCK.with(|clock| {
        let now = clock.get() + 1;
        clock.set(now);
        now
    })
}

/// What an entry's data says it needs: `NEEDS` and then the eight bytes of the precondition.
const NEEDS: &[u8] = b"needs";

/// A store that holds a write until its owner meets what the write's entries need, as focal's
/// store holds the first entry that needs a successor decoder until the group's record of that
/// floor is durable (focal 27 §15.5, O2). An entry whose data starts with [`NEEDS`] names its
/// precondition in the next eight bytes. While it holds a write, every write submitted behind it
/// is refused behind it, as hyper-log refuses a handle's writes sent after a refused one.
struct Holding {
    inner: SimStore,
    met: Vec<u64>,
    holding: Option<u64>,
}

impl Holding {
    fn new(depth: usize) -> Self {
        Self {
            inner: SimStore::new(depth),
            met: Vec::new(),
            holding: None,
        }
    }
    /// The first precondition `write`'s entries need that the owner has not met.
    fn needs(&self, write: &Write<'_>) -> Option<u64> {
        write
            .entries
            .iter()
            .flat_map(|e| e.entries)
            .filter_map(|e| e.data.strip_prefix(NEEDS))
            .filter_map(|rest| rest.get(..8))
            .map(|id| u64::from_le_bytes(id.try_into().unwrap()))
            .find(|id| !self.met.contains(id))
    }
}

impl LogStore for Holding {
    type Hold = u64;

    fn held(&self) -> Option<&u64> {
        self.holding.as_ref()
    }

    fn release(&mut self, met: &u64) {
        self.met.push(*met);
        if self.holding == Some(*met) {
            self.holding = None;
        }
    }

    fn depth(&self) -> usize {
        self.inner.depth()
    }

    fn view(&self) -> Result<StoreView, Fault> {
        self.inner.view()
    }

    fn bounds(&self) -> Result<(Point, u64), StorageError> {
        self.inner.bounds()
    }

    fn term(&self, index: u64) -> Result<u64, StorageError> {
        self.inner.term(index)
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_bytes: u64,
        into: &mut Vec<Entry>,
    ) -> Result<(), StorageError> {
        self.inner.entries(low, high, max_bytes, into)
    }

    fn visit(
        &self,
        low: u64,
        high: u64,
        page: u64,
        visit: &mut dyn FnMut(EntryRef<'_>) -> bool,
    ) -> Result<(), StorageError> {
        self.inner.visit(low, high, page, visit)
    }

    fn visit_batches(
        &self,
        low: u64,
        high: u64,
        page: u64,
        visit: &mut dyn FnMut(&[EntryRef<'_>]) -> bool,
    ) -> Result<(), StorageError> {
        self.inner.visit_batches(low, high, page, visit)
    }

    fn proposals(&self, into: &mut Vec<Entry>) -> Result<(), StorageError> {
        self.inner.proposals(into)
    }

    fn released(&self) -> Result<u64, StorageError> {
        self.inner.released()
    }

    fn room(&self) -> bool {
        self.inner.room()
    }

    fn submit(&mut self, write: &Write<'_>, waker: &Waker) -> Result<(), Fault> {
        if self.holding.is_some() {
            return Err(Fault::Behind);
        }
        if let Some(needs) = self.needs(write) {
            self.holding = Some(needs);
            return Err(Fault::Held);
        }
        self.inner.submit(write, waker)
    }

    fn poll(&mut self) -> Option<Result<(), Fault>> {
        self.inner.poll()
    }

    fn write_now(&mut self, write: &Write<'_>) -> Result<(), Fault> {
        self.inner.write_now(write)
    }

    fn keep_after(&mut self, index: u64) {
        self.inner.keep_after(index);
    }

    fn kept_bytes(&self) -> u64 {
        self.inner.kept_bytes()
    }
}

/// Drives `r` and makes every write durable until nothing is out and nothing more to do, or it
/// stalls.
fn pump_holding(r: &mut Replica<Holding, Kv>) -> Output<(u64, Vec<u8>)> {
    let mut all = Output::default();
    let mut out = Output::default();
    for _ in 0..10_000 {
        out.clear();
        let driven = r.drive(now(), waker(), &mut out).unwrap();
        all.messages.append(&mut out.messages);
        all.answers.append(&mut out.answers);
        let mut made = false;
        while r.log_mut().inner.make_durable() {
            made = true;
        }
        if !made && !driven.more && driven.out == 0 && r.log_mut().inner.unanswered() == 0 {
            return all;
        }
    }
    panic!("the replica never rested");
}

fn needing(id: u64) -> Vec<u8> {
    let mut data = NEEDS.to_vec();
    data.extend_from_slice(&id.to_le_bytes());
    data
}

/// A write the store holds for its owner stalls the replica whole, as a refusal for room does,
/// but names what it waits for in the store's own type: inputs are refused `Stalled`, nothing
/// that depends on the write is answered, and it is counted once. Once the owner meets the
/// precondition the write is made again, and what it held is committed and applied.
#[test]
fn a_write_the_store_holds_waits_whole_until_its_owner_meets_what_it_holds_for() {
    let mut r = Replica::open(
        &settings(1, 7),
        Holding::new(1),
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    r.campaign().unwrap();
    pump_holding(&mut r);
    assert!(r.is_leader());
    r.propose(Vec::new(), b"plain".to_vec()).unwrap();
    pump_holding(&mut r);
    let applied = r.machine().now.applied.index;
    r.propose(Vec::new(), needing(7)).unwrap();
    // The drive that submits the write learns of the hold at once from the store; the next takes
    // the refusal, in order with the writes before it, and stalls.
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(r.held(), Some(&7));
    let driven = r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    assert_eq!(driven.stalled, Some(Fault::Held));
    assert!(out.answers.is_empty());
    assert_eq!(
        r.propose(Vec::new(), b"no".to_vec()),
        Err(ReplicaError::Stalled)
    );
    for _ in 0..100 {
        let mut out = Output::default();
        let driven = r.drive(now(), waker(), &mut out).unwrap();
        assert_eq!(driven.stalled, Some(Fault::Held), "held until it is met");
        assert!(out.answers.is_empty() && out.messages.is_empty());
    }
    assert_eq!(
        r.machine().now.applied.index,
        applied,
        "nothing held was applied"
    );
    assert_eq!(r.writes().held, 1, "a held write is counted once");
    r.release(&7);
    let out = pump_holding(&mut r);
    assert!(!r.is_stalled() && r.held().is_none());
    assert_eq!(r.machine().now.applied.index, applied + 1);
    assert_eq!(
        out.answers.len(),
        1,
        "the held entry was answered once it was durable"
    );
    assert_eq!(r.writes().held, 1);
}

/// A member that stops after its owner met the precondition and before the held write was made
/// again reopens with nothing of it: the write never changed the store, so the member holds
/// what it held before it, and goes on from there.
#[test]
fn a_member_stopped_between_release_and_the_write_made_again_reopens_without_it() {
    let mut r = Replica::open(
        &settings(1, 7),
        Holding::new(1),
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    r.campaign().unwrap();
    pump_holding(&mut r);
    r.propose(Vec::new(), b"plain".to_vec()).unwrap();
    pump_holding(&mut r);
    let before = r.log_mut().inner.disk.clone();
    r.propose(Vec::new(), needing(9)).unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(r.held(), Some(&9));
    r.release(&9);
    // Stopped here: the store keeps what was durable, which the held write never touched.
    let disk = r.log_mut().inner.disk.clone();
    assert_eq!(disk, before, "a held write changed nothing");
    drop(r);
    let mut again = Holding::new(1);
    again.inner = SimStore::from_disk(disk, 1);
    let mut r = Replica::open(
        &settings(1, 7),
        again,
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    r.campaign().unwrap();
    pump_holding(&mut r);
    assert!(r.is_leader());
    // The owner meets the precondition again, as it does whenever it learns what a write needs.
    r.propose(Vec::new(), needing(9)).unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    // Released before the replica took the refusal: the release is not lost.
    r.release(&9);
    pump_holding(&mut r);
    assert!(!r.is_stalled());
}

/// On ticks the replica elects by the owner's ticks and takes no detector's word, no timing and
/// no deadline: the two ways never mix. A stalled replica is not ticked, and the ticks it missed
/// are not given again.
#[test]
fn a_replica_on_ticks_elects_by_its_owners_ticks_and_hears_no_detector() {
    let mut s = settings(1, 7);
    s.elections = hyper_raft::Elections::Ticks;
    let election = s.core.election_tick;
    let mut r: Sim = Replica::open(
        &s,
        SimStore::new(1),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    assert!(matches!(r.suspect(2), Err(ReplicaError::Refused(_))));
    assert!(matches!(r.trust(2), Err(ReplicaError::Refused(_))));
    assert!(matches!(r.restarted(2), Err(ReplicaError::Refused(_))));
    assert!(matches!(
        r.set_timing(hyper_raft::Timing {
            span: std::time::Duration::from_millis(100),
            round: std::time::Duration::from_millis(10),
            election: std::time::Duration::from_millis(110),
        }),
        Err(ReplicaError::Refused(_))
    ));
    assert_eq!(r.deadline(), None);
    r.set_randomized_election_timeout(election).unwrap();
    assert!(
        matches!(
            r.set_randomized_election_timeout(election * 2),
            Err(ReplicaError::Refused(_))
        ),
        "a timeout outside one to two election ticks"
    );
    // One tick short of its timeout it asks nothing; the tick that reaches it campaigns.
    for _ in 1..election {
        assert!(!r.tick().unwrap());
        assert!(pump(&mut r).messages.is_empty());
    }
    assert!(r.tick().unwrap());
    let asked = pump(&mut r).messages;
    let pre_votes: Vec<&Message> = asked
        .iter()
        .filter(|m| m.msg_type == MessageType::MsgRequestPreVote)
        .collect();
    assert_eq!(pre_votes.len(), 2);
    // Its pre-votes and then its votes answered as if by the other two: it leads.
    for m in pre_votes {
        r.step(Message {
            msg_type: MessageType::MsgRequestPreVoteResponse,
            from: m.to,
            to: 1,
            term: m.term,
            ..Message::default()
        })
        .unwrap();
    }
    let votes = pump(&mut r).messages;
    for m in votes
        .iter()
        .filter(|m| m.msg_type == MessageType::MsgRequestVote)
    {
        r.step(Message {
            msg_type: MessageType::MsgRequestVoteResponse,
            from: m.to,
            to: 1,
            term: m.term,
            ..Message::default()
        })
        .unwrap();
    }
    pump(&mut r);
    assert!(r.is_leader());
    // Stalled for room, it is not ticked: however many ticks pass, it beats no one.
    r.propose(Vec::new(), b"x".to_vec()).unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    r.log_mut().make_durable();
    r.log_mut().full = true;
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    for _ in 0..election * 4 {
        assert!(!r.tick().unwrap(), "a stalled member takes no part");
        let mut out = Output::default();
        r.drive(now(), waker(), &mut out).unwrap();
        assert!(out.messages.is_empty(), "a stalled leader beats no one");
    }
    // Room again: the refused write is made again, and the ticks it missed are not given again.
    r.log_mut().full = false;
    r.resume();
    pump(&mut r);
    assert!(!r.is_stalled() && r.is_leader());
    // Between ticks, the owner may have the leader beat.
    r.beat().unwrap();
    let beats = pump(&mut r).messages;
    assert_eq!(
        beats
            .iter()
            .filter(|m| m.msg_type == MessageType::MsgHeartbeat)
            .count(),
        2
    );
}

/// By suspicion the replica takes no ticks.
#[test]
fn a_replica_by_suspicion_takes_no_ticks() {
    let mut r = sole(1, Unbounded, |_| {});
    assert!(matches!(r.tick(), Err(ReplicaError::Refused(_))));
}

/// The state machine is given each change as its entry stated it: an owner that reports a change
/// with what it carried (focal reports its context with the configurations before and after)
/// reads it from the change itself.
#[test]
fn a_machine_is_given_the_change_it_applies() {
    let mut r = sole(1, Unbounded, |_| {});
    let mut learner = change(ConfChangeType::AddLearnerNode, 2);
    learner.context = b"where 2 listens".to_vec();
    r.change(Vec::new(), &learner).unwrap();
    pump(&mut r);
    let (index, context) = r.machine().changes.last().cloned().unwrap();
    assert_eq!(context, b"where 2 listens");
    assert_eq!(r.machine().configuration().learners, vec![2]);
    assert_eq!(r.machine().now.applied.index, index);
}

/// What `r` sends learner 2 once the learner, which holds nothing, refuses `append`: the refusal
/// takes its leader back past the log's start.
fn refused(r: &mut Sim, append: &Message) -> Message {
    r.step(Message {
        msg_type: MessageType::MsgAppendResponse,
        from: 2,
        to: 1,
        term: append.term,
        index: append.index,
        reject: true,
        reject_hint: 0,
        ..Message::default()
    })
    .unwrap();
    pump(r)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect("a snapshot for the learner")
}

/// CP-T3.2. Without ticks, a waiting peer gets its image on durable compaction alone.
#[test]
fn durable_compaction_serves_only_outstanding_snapshot_requests_it_covers()
-> Result<(), ReplicaError> {
    let mut leader = sole(1, Unbounded, |_| {});
    for peer in [2, 3, 4] {
        leader.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, peer))?;
        pump(&mut leader);
    }
    let at = leader.applied().index;
    for (peer, requested) in [(2, at), (3, at.saturating_add(2))] {
        leader.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: peer,
            to: 1,
            term: leader.term(),
            index: at,
            reject: true,
            request_snapshot: requested,
            ..Message::default()
        })?;
    }
    let snapshots = |out: Output<_>| {
        out.messages
            .into_iter()
            .filter(|m| m.msg_type == MessageType::MsgSnapshot)
            .map(|m| {
                (
                    m.to,
                    m.snapshot.as_deref().map(hyper_raft::proto::snapshot_index),
                )
            })
            .collect::<Vec<_>>()
    };
    assert!(snapshots(pump(&mut leader)).is_empty());
    assert!(leader.compact(0, now(), waker())?);
    assert_eq!(snapshots(pump(&mut leader)), [(2, Some(at))]);
    // Peer 2's first snapshot is still in flight, and peer 3's request is
    // still ahead of this next image. Peer 4 has never requested one.
    leader.propose(Vec::new(), b"again".to_vec())?;
    pump(&mut leader);
    assert!(leader.compact(0, now(), waker())?);
    assert!(snapshots(pump(&mut leader)).is_empty());
    // The transport reports no success. The follower confirms the first
    // image after "again" is compacted, then confirms the newer image.
    for index in [at, leader.applied().index] {
        leader.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: 2,
            to: 1,
            term: leader.term(),
            index,
            ..Message::default()
        })?;
        let sent = snapshots(pump(&mut leader));
        if index == at {
            assert_eq!(sent, [(2, Some(leader.applied().index))]);
        } else {
            assert!(sent.is_empty(), "a confirmed image was reissued: {sent:?}");
        }
    }
    // A peer can request repair at an index it previously matched. Only an
    // acknowledgment through the image can release the next ordinary append.
    let matched = leader.applied().index;
    leader.step(Message {
        msg_type: MessageType::MsgAppendResponse,
        from: 2,
        to: 1,
        term: leader.term(),
        index: matched,
        reject: true,
        request_snapshot: matched,
        ..Message::default()
    })?;
    assert_eq!(snapshots(pump(&mut leader)), [(2, Some(matched))]);
    leader.step(Message {
        msg_type: MessageType::MsgAppendResponse,
        from: 2,
        to: 1,
        term: leader.term(),
        index: matched.saturating_sub(1),
        ..Message::default()
    })?;
    leader.propose(Vec::new(), b"next".to_vec())?;
    let appends_next = |out: Output<_>| {
        out.messages.iter().any(|m| {
            m.to == 2
                && m.msg_type == MessageType::MsgAppend
                && m.entries.iter().any(|e| e.data == b"next")
        })
    };
    assert!(!appends_next(pump(&mut leader)));
    leader.step(Message {
        msg_type: MessageType::MsgAppendResponse,
        from: 2,
        to: 1,
        term: leader.term(),
        index: matched,
        ..Message::default()
    })?;
    assert!(appends_next(pump(&mut leader)));
    Ok(())
}

/// A machine that keeps its owner's checkpoints images the latest, behind what it applied
/// (focal's): the snapshot a member behind the log's start is sent carries the configuration the
/// group held at the image's point, never one applied since (Ongaro and Ousterhout 2014, §7). A
/// member added after the image is served once its owner checkpoints past the addition, and then
/// holds what its leader holds, each change applied once.
#[test]
fn a_snapshot_carries_the_configuration_held_at_its_images_point() {
    let mut r = sole(1, Unbounded, |_| {});
    r.machine_mut().checkpoints = true;
    for data in [b"a", b"b", b"c"] {
        r.propose(Vec::new(), data.to_vec()).unwrap();
    }
    pump(&mut r);
    let imaged = r.applied();
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    r.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 2))
        .unwrap();
    // The leader probes the learner it added, which holds nothing.
    let probe = pump(&mut r)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgAppend)
        .expect("a probe of the learner");
    assert_eq!(r.configuration().learners, vec![2]);

    let sent = refused(&mut r, &probe);
    let metadata = sent.snapshot.unwrap().metadata.unwrap();
    assert_eq!(metadata.index, imaged.index);
    assert_eq!(
        metadata.conf_state,
        Some(voters(&[1])),
        "the configuration held at the image's point"
    );

    // The owner checkpoints past the addition, and the next snapshot names the learner.
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    let checkpointed = r.machine().durable.applied;
    r.report_snapshot(2, false).unwrap();
    r.report_unreachable(2).unwrap();
    r.propose(Vec::new(), b"again".to_vec()).unwrap();
    let sent = pump(&mut r)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect("a snapshot for the learner");
    let metadata = sent.snapshot.as_ref().unwrap().metadata.clone().unwrap();
    assert_eq!(metadata.index, checkpointed.index);
    assert_eq!(metadata.conf_state.unwrap().learners, vec![2]);

    // The learner installs it, and is given the rest from the log.
    let mut learner: Sim = Replica::open(
        &settings(2, 7),
        SimStore::new(1),
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    let mut to_learner = vec![sent];
    r.report_snapshot(2, true).unwrap();
    for _ in 0..64 {
        for m in to_learner.drain(..) {
            learner.step(m).unwrap();
        }
        for m in pump(&mut learner).messages {
            if m.to == 1 {
                r.step(m).unwrap();
            }
        }
        to_learner.extend(pump(&mut r).messages.into_iter().filter(|m| m.to == 2));
        if to_learner.is_empty() && learner.applied() == r.applied() {
            break;
        }
    }
    assert_eq!(learner.applied(), r.applied());
    assert_eq!(learner.machine().now.entries, r.machine().now.entries);
    assert_eq!(learner.configuration(), r.configuration());
    assert!(
        learner.machine().changes.is_empty(),
        "the addition came with the image"
    );
}

/// The bytes the core counts for what `out` answered: each entry applied, as `EntryRef` counts it.
fn applied_bytes(out: &Output<(u64, Vec<u8>)>) -> u64 {
    out.answers
        .iter()
        .map(|(index, data)| {
            EntryRef {
                index: *index,
                term: 0,
                kind: EntryType::EntryNormal,
                context: &[],
                data,
            }
            .encoded_bytes()
        })
        .sum()
}

/// A drive applies one page of committed entries at most, the core's
/// `max_committed_size_per_ready` as the core counts entries, or one entry larger than it, as it
/// takes one `Ready` at most (§7's quantum): what is committed past the page waits for the next
/// drive, which the drive says is due (`more`), and waits for no commit fence. So an owner
/// bounds what one drive gives its state machine by a page and an entry: four writes answered in
/// one drive gave it a page each before.
#[test]
fn a_drive_applies_one_page_and_the_next_drive_the_next() {
    let mut r = sole(4, Unbounded, |_| {});
    let page = settings(1, 7).core.max_committed_size_per_ready;
    let mut out = Output::default();
    for _ in 0..3 {
        for _ in 0..5 {
            r.propose(Vec::new(), vec![7; 100]).unwrap();
        }
        out.clear();
        r.drive(now(), waker(), &mut out).unwrap();
    }
    r.propose(Vec::new(), vec![9; 3 * page as usize]).unwrap();
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(
        r.in_flight(),
        4,
        "a write out at every place the depth allows"
    );
    let last = r.core().raft.log().last_index().unwrap();
    while r.log_mut().make_durable() {}
    let mut drives = 0;
    while r.applied().index < last {
        drives += 1;
        assert!(
            drives <= 1_000,
            "applied through {} of {last}",
            r.applied().index
        );
        out.clear();
        let driven = r.drive(now(), waker(), &mut out).unwrap();
        let bytes = applied_bytes(&out);
        assert!(
            bytes <= page || out.answers.len() == 1,
            "drive {drives} applied {bytes} bytes in {} entries",
            out.answers.len()
        );
        if r.applied().index < last {
            assert!(
                driven.more,
                "drive {drives}: what waits past the page is due"
            );
            assert_eq!(r.behind_fence(), None, "a page waits for no fence");
        }
        while r.log_mut().make_durable() {}
    }
    assert!(
        drives > 4,
        "{drives} drives: the pages were not one a drive"
    );
    assert_eq!(
        r.machine().now.entries.last().unwrap().2.len(),
        3 * page as usize
    );
}

/// A write refused for room is made again from what the core holds, but never with a snapshot no
/// `Ready` gave: the state machine has not installed it, and the log would start past it (I8), so
/// that a member stopped before that `Ready` would not open. A member whose append was out when
/// its log refused it, and that took a leader's snapshot meanwhile, makes again only its hard
/// state; the snapshot's own `Ready` installs it, then writes it. Found by the simulation at seed
/// 600 of five voters at depth one, once R-3's out-of-order acknowledgement (R17) changed its
/// schedules.
#[test]
fn a_write_made_again_never_starts_the_log_past_the_state_machine() {
    let configuration = voters(&[1, 2, 3]);
    let mut r: Sim = Replica::open(
        &settings(2, 7),
        SimStore::new(1),
        Kv::new(configuration.clone(), false),
        Unbounded,
    )
    .unwrap();
    let entries = (1..=3)
        .map(|index| Entry {
            index,
            term: 1,
            data: vec![7; 8],
            ..Entry::default()
        })
        .collect();
    r.step(Message {
        msg_type: MessageType::MsgAppend,
        from: 1,
        to: 2,
        term: 1,
        entries,
        ..Message::default()
    })
    .unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(r.log_mut().pending(), 1, "the append's write is out");
    // The log will refuse it; meanwhile the leader's image of eight entries arrives.
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    let mut leader = Kv::new(configuration.clone(), false);
    for index in 1..=8u64 {
        leader.now.entries.push((index, 1, vec![index as u8; 8]));
    }
    leader.now.applied = Point { index: 8, term: 1 };
    let mut data = Vec::new();
    leader.image(&mut data).unwrap();
    r.step(Message {
        msg_type: MessageType::MsgSnapshot,
        from: 1,
        to: 2,
        term: 1,
        snapshot: Some(Box::new(Snapshot {
            data,
            metadata: Some(SnapshotMetadata {
                conf_state: Some(configuration),
                index: 8,
                term: 1,
            }),
        })),
        ..Message::default()
    })
    .unwrap();
    assert!(r.log_mut().make_durable(), "refused");
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    r.resume();
    for _ in 0..16 {
        out.clear();
        r.drive(now(), waker(), &mut out).unwrap();
        while r.log_mut().make_durable() {
            let start = r.log_mut().disk.start.index;
            let machine = r.machine().durable.applied.index;
            assert!(
                start <= machine,
                "the log starts at {start}, past the state machine's {machine} (I8)"
            );
        }
    }
    assert_eq!(r.log_mut().disk.start.index, 8, "the snapshot's own write");
    assert_eq!(r.machine().durable.applied.index, 8);
}

/// A write made again holds what the refused writes held and nothing past it: an entry no write
/// was issued for waits for the `Ready` that issues it. Written with them, the core issued it
/// again, its followers took it from that `Ready` and committed it, the leader applied it ahead of
/// its write, and a compaction bounded by what the store held passed it while the leader stalled
/// a second time: the store refused it, made again, below its start (the shell's simulation, seed
/// 9785 of its fourth shape: "refused write: first 9 ... disk start 11").
#[test]
fn a_write_made_again_holds_only_what_the_refused_writes_held() {
    let room = Fault::Room("the group's retained bound");
    let mut r = led(3, true);
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    pump(&mut r);
    // One entry in a write the log refuses, and two proposed before the refusal is taken, which
    // no write was issued for.
    r.propose(Vec::new(), b"a".to_vec()).unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    let a = r.core().raft.log().last_index().unwrap();
    r.log_mut().refuse = Some(room.clone());
    assert!(r.log_mut().make_durable(), "refused");
    r.propose(Vec::new(), b"b".to_vec()).unwrap();
    r.propose(Vec::new(), b"c".to_vec()).unwrap();
    let c = r.core().raft.log().last_index().unwrap();
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    // Made again: the refused write, then the `Ready` of the two, whose appends leave with it.
    r.resume();
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(!r.is_stalled());
    assert_eq!(r.log_mut().pending(), 2);
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(r.applied().index, c, "applied ahead of its write");
    assert!(r.log_mut().make_durable());
    assert_eq!(
        r.log_mut().disk.last(),
        a,
        "the write made again held more than the refused write"
    );
    // The write of the two is refused too, and the leader compacts while stalled.
    r.log_mut().refuse = Some(room);
    assert!(r.log_mut().make_durable(), "refused");
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    assert!(r.compact(0, now(), waker()).unwrap());
    assert!(r.log_mut().make_durable());
    let started = r.log_mut().disk.start.index;
    assert!(
        started <= a,
        "compacted past what the store held, to {started}"
    );
    pump(&mut r);
    assert!(!r.is_stalled());
    assert_eq!(r.log_mut().disk.last(), c);
    let applied: Vec<&[u8]> = r
        .machine()
        .now
        .entries
        .iter()
        .map(|(_, _, data)| data.as_slice())
        .filter(|data| !data.is_empty())
        .collect();
    assert_eq!(applied, [&b"a"[..], b"b", b"c"]);
}

/// The window a leader keeps in flight to a member is twice what the transport says the path to it
/// carries in a round trip (mantle note 32 R16, `hyper_timing::inflight_window`): set as the owner
/// says it, for a member of the group only.
#[test]
fn the_window_to_a_member_is_twice_what_its_path_carries() {
    let mut s = settings(1, 7);
    s.core.max_inflight_msgs = usize::MAX;
    s.core.max_inflight_bytes = 4_096;
    let mut r = Replica::open(
        &s,
        SimStore::new(1),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    elect_by_hand(&mut r);
    let window = |r: &Sim| r.core().raft.tracker().get(2).unwrap().inflights.byte_cap();
    assert_eq!(
        window(&r),
        4_096,
        "the settings' bound, until the path is measured"
    );
    assert!(r.set_carriage(2, 125_000).unwrap());
    assert_eq!(window(&r), 250_000);
    assert!(!r.set_carriage(9, 125_000).unwrap(), "no member 9");
}

/// The shell says where catching up a learner stands, as the core judges it (thesis §4.2.1, mantle
/// note 32 R13): a voter is ready, a stranger is no member, a member that does not lead is told so,
/// and a learner the leader just added is staged.
#[test]
fn the_shell_says_where_catching_up_a_learner_stands() {
    let mut r = led(1, false);
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    pump(&mut r);
    assert_eq!(r.catch_up(2).unwrap(), hyper_raft::CatchUp::Ready);
    assert_eq!(r.catch_up(9).unwrap(), hyper_raft::CatchUp::NotMember);
    r.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 4))
        .unwrap();
    pump(&mut r);
    acknowledge(&mut r, 2);
    pump(&mut r);
    assert!(r.configuration().learners.contains(&4));
    assert_eq!(r.catch_up(4).unwrap(), hyper_raft::CatchUp::Pending);
    let mut follower: Sim = Replica::open(
        &settings(2, 7),
        SimStore::new(1),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    assert_eq!(
        follower.catch_up(4).unwrap(),
        hyper_raft::CatchUp::NotLeader
    );
}

// The thesis's compaction rule as the shell's policy (mantle note 32 R22; Ongaro's thesis §5.1.2;
// slates `fold.rs`; `docs/durable.md` §6.1).

/// The bytes the core counts for an entry of `data` bytes and no context.
fn entry_of(data: usize) -> u64 {
    (hyper_raft::wire::ENTRY_FIXED_BYTES + data) as u64
}

/// The bytes of the image the state machine makes now: the shell's own after a compaction that
/// nothing was applied since.
fn image_of(r: &mut Sim) -> u64 {
    let mut image = Vec::new();
    r.machine_mut().image(&mut image).unwrap();
    image.len() as u64
}

/// Proposes entries of eight bytes to a sole voter whose log holds `held` bytes applied until it is
/// due by `rule`, checked after each: not an entry before what it holds exceeds `threshold`.
fn grow_until_due(r: &mut Sim, rule: Compaction, mut held: u64, threshold: u64) {
    for _ in 0..100_000 {
        r.propose(Vec::new(), vec![7; 8]).unwrap();
        pump(r);
        held += entry_of(8);
        let due = r.compaction_due(rule);
        assert_eq!(
            due,
            held > threshold,
            "{held} bytes held against {threshold}"
        );
        if due {
            return;
        }
    }
    panic!("never due");
}

/// The thesis's rule (§5.1.2): a log is due once the applied entries it holds exceed the image it
/// was last compacted to times the owner's expansion, and not an entry before; compacted, it holds
/// none, and the threshold is the new image's.
#[test]
fn a_log_is_due_once_its_applied_entries_outgrow_the_image_by_the_expansion() {
    let rule = Compaction { expansion: 2 };
    let mut r = sole(1, Unbounded, |_| {});
    for i in 0..4u8 {
        r.propose(Vec::new(), vec![i; 8]).unwrap();
    }
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    assert!(
        !r.compaction_due(rule),
        "compacted, it holds nothing applied"
    );
    let image = image_of(&mut r);
    grow_until_due(&mut r, rule, 0, 2 * image);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    assert!(!r.compaction_due(rule), "compacted again");
    let grown = image_of(&mut r);
    assert!(grown > image, "the new image holds what was applied since");
    grow_until_due(&mut r, rule, 0, 2 * grown);
}

/// Before its log is first compacted, a member's log is weighed against the image of what it
/// opened with, as its machine states it: a group formed holding state, as a range split from
/// another is, is not due at its first entries, as one formed empty is.
#[test]
fn a_log_never_compacted_is_weighed_against_the_state_it_opened_with() {
    let rule = Compaction { expansion: 1 };
    let empty = sole(1, Unbounded, |_| {});
    assert!(
        empty.compaction_due(rule),
        "the leader's first entry outgrows an empty machine's image"
    );
    let mut kv = Kv::new(voters(&[1]), false);
    for i in 0..64u8 {
        kv.now.entries.push((0, 0, vec![i; 32]));
    }
    kv.durable = kv.now.clone();
    let image = kv.image_bytes().unwrap();
    let mut r = Replica::open(&settings(1, 7), SimStore::new(1), kv, Unbounded).unwrap();
    r.campaign().unwrap();
    pump(&mut r);
    assert!(r.is_leader());
    // The leader's first entry is held, applied.
    grow_until_due(&mut r, rule, entry_of(0), image);
}

/// A member that reopens counts the applied entries its log holds, against the image of what it
/// opened with: a restart forgets nothing the log holds.
#[test]
fn a_member_that_reopens_counts_what_its_log_holds() {
    let rule = Compaction { expansion: 2 };
    let mut r = sole(1, Unbounded, |_| {});
    for i in 0..4u8 {
        r.propose(Vec::new(), vec![i; 8]).unwrap();
    }
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    let image = image_of(&mut r);
    let mut held = 0;
    while held + entry_of(8) <= image {
        r.propose(Vec::new(), vec![7; 8]).unwrap();
        pump(&mut r);
        held += entry_of(8);
    }
    assert!(!r.compaction_due(rule));
    r.machine_mut().persist().unwrap();
    let disk = r.log_mut().disk.clone();
    let machine = r.into_machine();
    let mut r = Replica::open(
        &settings(1, 7),
        SimStore::from_disk(disk, 1),
        machine,
        Unbounded,
    )
    .unwrap();
    // Its log compacted, it is weighed against the image of everything applied.
    let image = image_of(&mut r);
    r.campaign().unwrap();
    pump(&mut r);
    assert!(r.is_leader());
    // What the log held, and the leader's first entry of its new term.
    grow_until_due(&mut r, rule, held + entry_of(0), 2 * image);
}

/// A member that opens on a log compacted before the restart makes no image of its state machine
/// at open; it makes one once its core first asks for a snapshot, and the member that lags behind
/// the log's start is sent it (Amphora audit §7.6, `docs/durable.md`).
#[test]
fn a_member_that_opens_on_a_compacted_log_images_only_once_a_snapshot_is_asked_for() {
    let mut r = sole(1, Unbounded, |_| {});
    for data in [b"a", b"b", b"c"] {
        r.propose(Vec::new(), data.to_vec()).unwrap();
    }
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    let compacted = r.applied();
    r.machine_mut().persist().unwrap();
    let disk = r.log_mut().disk.clone();
    let mut machine = r.into_machine();
    machine.images = 0;
    let mut r: Sim = Replica::open(
        &settings(1, 7),
        SimStore::from_disk(disk, 1),
        machine,
        Unbounded,
    )
    .unwrap();
    assert_eq!(r.machine().images, 0, "opening makes no image");
    r.campaign().unwrap();
    pump(&mut r);
    assert!(r.is_leader());
    r.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 2))
        .unwrap();
    let probe = pump(&mut r)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgAppend)
        .expect("a probe of the learner");
    assert_eq!(
        r.machine().images,
        0,
        "no image before a snapshot is asked for"
    );

    r.step(Message {
        msg_type: MessageType::MsgAppendResponse,
        from: 2,
        to: 1,
        term: probe.term,
        index: probe.index,
        reject: true,
        reject_hint: 0,
        ..Message::default()
    })
    .unwrap();
    let to_learner = |out: Output<(u64, Vec<u8>)>| {
        out.messages
            .into_iter()
            .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
    };
    let sent = match to_learner(pump(&mut r)) {
        Some(sent) => sent,
        None => {
            // The core asked while none was prepared: the snapshot is ready at its next send.
            r.propose(Vec::new(), b"d".to_vec()).unwrap();
            to_learner(pump(&mut r)).expect("a snapshot for the learner once one is prepared")
        }
    };
    assert_eq!(r.machine().images, 1, "one image, made when asked for");
    let metadata = sent.snapshot.unwrap().metadata.unwrap();
    assert!(
        metadata.index >= compacted.index,
        "it covers what the log no longer holds"
    );
}

/// A compaction counts what the log goes on holding past its new start once the start is durable,
/// the entries a leader applied before its own write of them is durable among them (§4.2), which
/// the store does not hold yet; while the start is out, the log is not due, for a compaction waits
/// for it.
#[test]
fn a_compaction_counts_what_a_leader_applied_before_its_write_is_durable() {
    let rule = Compaction { expansion: 0 };
    let mut r = led(3, true);
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    assert!(
        !r.compaction_due(rule),
        "compacted, it holds nothing applied"
    );
    for i in 0..4u8 {
        r.propose(Vec::new(), vec![i; 8]).unwrap();
    }
    pump(&mut r);
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    pump(&mut r);
    assert_eq!(r.compactable_bytes(), 4 * entry_of(8));
    assert!(r.compact(0, now(), waker()).unwrap());
    assert!(!r.compaction_due(rule), "a start out");
    // Three more, applied on the followers' word while the leader's write of them is out.
    for i in 0..3u8 {
        r.propose(Vec::new(), vec![i; 8]).unwrap();
    }
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(
        r.compactable_bytes(),
        7 * entry_of(8),
        "the start not yet durable"
    );
    // The start durable, and the write of the three still out.
    assert!(r.log_mut().make_durable());
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    let disk = r.log_mut().disk.last();
    assert_eq!(r.applied().index, disk + 3, "three applied past the disk");
    assert_eq!(r.compactable_bytes(), 3 * entry_of(8));
    assert!(
        r.compaction_due(rule),
        "the three applied past the new start are held"
    );
}

/// A compaction whose start the log refuses changes nothing the rule counts: the log is still
/// due, and the owner asks again, as a refused compaction is its to ask (§2.4).
#[test]
fn a_compaction_the_log_refused_leaves_the_log_due() {
    let rule = Compaction { expansion: 0 };
    let mut r = sole(1, Unbounded, |_| {});
    for i in 0..4u8 {
        r.propose(Vec::new(), vec![i; 8]).unwrap();
    }
    pump(&mut r);
    let held = r.compactable_bytes();
    assert_eq!(held, entry_of(0) + 4 * entry_of(8));
    assert!(r.compaction_due(rule));
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    assert!(r.is_stalled());
    assert_eq!(
        r.compactable_bytes(),
        held,
        "the refused start moved nothing"
    );
    assert!(r.compaction_due(rule), "still due");
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    assert_eq!(r.compactable_bytes(), 0);
    assert!(!r.compaction_due(rule));
}

/// A leader waits for a member that lacks what it applied while its log holds no more than twice
/// the threshold, so that the member is sent entries, not an image; past twice the threshold the
/// log is due with the member still behind, and with the member holding everything, at the
/// threshold.
#[test]
fn a_leader_waits_for_a_member_behind_while_its_log_holds_less_than_twice_the_threshold() {
    let rule = Compaction { expansion: 1 };
    let mut r = led(1, false);
    acknowledge(&mut r, 2);
    acknowledge(&mut r, 3);
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    let image = image_of(&mut r);
    // Member 2 holds every entry; member 3 answers nothing until it is told to.
    let propose = |r: &mut Sim| {
        r.propose(Vec::new(), vec![1; 8]).unwrap();
        pump(r);
        acknowledge(r, 2);
        pump(r);
    };
    let mut held = 0;
    while held + entry_of(8) <= 2 * image {
        propose(&mut r);
        held += entry_of(8);
        assert!(
            !r.compaction_due(rule),
            "{held} bytes held, the image {image}, member 3 behind"
        );
    }
    propose(&mut r);
    assert!(
        r.compaction_due(rule),
        "past twice the threshold, member 3 behind"
    );
    acknowledge(&mut r, 3);
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    let image = image_of(&mut r);
    let mut held = 0;
    while held <= image {
        propose(&mut r);
        held += entry_of(8);
        assert!(
            !r.compaction_due(rule),
            "{held} bytes held, member 3 behind"
        );
    }
    acknowledge(&mut r, 3);
    pump(&mut r);
    assert!(r.compaction_due(rule), "member 3 holds it all");
}

/// Member `member` answers what the leader sends it until it is sent nothing more: each append by
/// the last entry it carries, each image, once its arrival is reported, by the image's point. The
/// images it was sent.
fn take_all(r: &mut Sim, mut out: Output<(u64, Vec<u8>)>, member: u64) -> usize {
    let mut images = 0;
    for _ in 0..1_000 {
        let mut last = None;
        for m in out.messages.iter().filter(|m| m.to == member) {
            match m.msg_type {
                MessageType::MsgAppend => {
                    last = last.max(Some(m.index + m.entries.len() as u64));
                }
                MessageType::MsgSnapshot => {
                    images += 1;
                    let point = hyper_raft::proto::snapshot_index(m.snapshot.as_ref().unwrap());
                    r.report_snapshot(member, true).unwrap();
                    last = last.max(Some(point));
                }
                _ => {}
            }
        }
        let Some(index) = last else {
            return images;
        };
        let term = r.term();
        r.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: member,
            to: 1,
            term,
            index,
            ..Message::default()
        })
        .unwrap();
        out = pump(r);
    }
    panic!("member {member} was sent appends without end");
}

/// slates' measurement (`fold.rs`, 2026-09-28) on this shell: a leader of three whose third voter
/// takes each round a round behind the majority, as a member on a slower path does, its window
/// (eight appends) less than a round. By the rule, the leader waits for the third while the log
/// holds less than twice the threshold, and its compactions send the third entries, never an image;
/// compacting at the same rounds the moment the majority holds them, slates' first design, sends
/// the third an image at every compaction in place of the rest of the round it lacks.
#[test]
fn a_leader_that_waits_for_its_followers_sends_them_entries_not_images() {
    const ROUNDS: usize = 12;
    const BATCH: usize = 16;
    let rule = Compaction { expansion: 1 };
    let mut by_rule = Vec::new();
    for waits in [true, false] {
        let mut r = led(1, false);
        for i in 0..BATCH as u8 {
            r.propose(Vec::new(), vec![i; 8]).unwrap();
        }
        pump(&mut r);
        acknowledge(&mut r, 2);
        acknowledge(&mut r, 3);
        pump(&mut r);
        assert!(r.compact(0, now(), waker()).unwrap());
        pump(&mut r);
        let mut compactions = Vec::new();
        let mut images = 0;
        for round in 0..ROUNDS {
            for _ in 0..BATCH {
                r.propose(Vec::new(), vec![round as u8; 8]).unwrap();
            }
            let mut out = pump(&mut r);
            // The majority holds the round: committed and applied.
            acknowledge(&mut r, 2);
            out.messages.append(&mut pump(&mut r).messages);
            if waits {
                assert!(
                    !r.compaction_due(rule),
                    "round {round}: member 3 lacks it, the log within twice the threshold"
                );
            } else if by_rule.contains(&round) {
                assert!(r.compact(0, now(), waker()).unwrap());
                compactions.push(round);
                out.messages.append(&mut pump(&mut r).messages);
            }
            // The third takes the round, a round behind the majority.
            images += take_all(&mut r, out, 3);
            if waits && r.compaction_due(rule) {
                assert!(r.compact(0, now(), waker()).unwrap());
                compactions.push(round);
                pump(&mut r);
            }
        }
        if waits {
            // The image grows with what is applied (the test machine keeps every entry), so each
            // compaction comes later than the one before.
            assert_eq!(compactions, [1, 4, 10]);
            assert_eq!(images, 0, "by the rule");
            by_rule = compactions;
        } else {
            assert_eq!(compactions, by_rule);
            assert_eq!(images, by_rule.len(), "an image at every compaction");
        }
    }
}

/// A member that installs its leader's image weighs its log against that image: it holds nothing
/// applied past the image's point, whatever it applied before, and is due once the entries it
/// applies after the image outgrow it.
#[test]
fn a_member_that_installs_an_image_weighs_its_log_against_it() {
    let rule = Compaction { expansion: 1 };
    let configuration = voters(&[1, 2, 3]);
    let mut r: Sim = Replica::open(
        &settings(2, 7),
        SimStore::new(1),
        Kv::new(configuration.clone(), false),
        Unbounded,
    )
    .unwrap();
    let append = |r: &mut Sim, index: u64, count: u64| {
        let entries = (1..=count)
            .map(|i| Entry {
                index: index + i,
                term: 1,
                data: vec![7; 8],
                ..Entry::default()
            })
            .collect();
        r.step(Message {
            msg_type: MessageType::MsgAppend,
            from: 1,
            to: 2,
            term: 1,
            log_term: u64::from(index > 0),
            index,
            entries,
            commit: index + count,
            ..Message::default()
        })
        .unwrap();
        pump(r);
    };
    append(&mut r, 0, 4);
    assert_eq!(r.applied().index, 4);
    // The leader's image of 64 entries of 32 bytes, at index 64 of term 1.
    let mut leader = Kv::new(configuration.clone(), false);
    for i in 1..=64u64 {
        leader.now.entries.push((i, 1, vec![i as u8; 32]));
    }
    leader.now.applied = Point { index: 64, term: 1 };
    let mut data = Vec::new();
    leader.image(&mut data).unwrap();
    let image = data.len() as u64;
    r.step(Message {
        msg_type: MessageType::MsgSnapshot,
        from: 1,
        to: 2,
        term: 1,
        snapshot: Some(Box::new(Snapshot {
            data,
            metadata: Some(SnapshotMetadata {
                conf_state: Some(configuration),
                index: 64,
                term: 1,
            }),
        })),
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    assert_eq!(r.applied().index, 64);
    let mut held = 0;
    for index in 64..10_000 {
        assert_eq!(
            r.compaction_due(rule),
            held > image,
            "{held} bytes held against the image's {image}"
        );
        if held > image {
            return;
        }
        append(&mut r, index, 1);
        held += entry_of(8);
    }
    panic!("never due");
}

/// A compaction made durable while an install the log refused waits to be made again counts from
/// the install's point, where the log will start: the store holds nothing past what the install
/// replaces, and the count reads none of it. Found by the simulation's check of the count at seed
/// 943 of five voters at depth one, where the walk asked the store for entries the image holds.
#[test]
fn a_compaction_behind_an_install_made_again_counts_from_the_image() {
    let configuration = voters(&[1, 2, 3]);
    let mut r: Sim = Replica::open(
        &settings(2, 7),
        SimStore::new(1),
        Kv::new(configuration.clone(), false),
        Unbounded,
    )
    .unwrap();
    r.step(Message {
        msg_type: MessageType::MsgAppend,
        from: 1,
        to: 2,
        term: 1,
        entries: vec![Entry {
            index: 1,
            term: 1,
            data: vec![7; 8],
            ..Entry::default()
        }],
        commit: 1,
        ..Message::default()
    })
    .unwrap();
    pump(&mut r);
    assert_eq!(r.applied().index, 1);
    assert_eq!(r.compactable_bytes(), entry_of(8));
    // The leader's image of twelve entries, whose install the log refuses.
    let mut leader = Kv::new(configuration.clone(), false);
    for index in 1..=12u64 {
        leader.now.entries.push((index, 1, vec![index as u8; 8]));
    }
    leader.now.applied = Point { index: 12, term: 1 };
    let mut data = Vec::new();
    leader.image(&mut data).unwrap();
    r.step(Message {
        msg_type: MessageType::MsgSnapshot,
        from: 1,
        to: 2,
        term: 1,
        snapshot: Some(Box::new(Snapshot {
            data,
            metadata: Some(SnapshotMetadata {
                conf_state: Some(configuration),
                index: 12,
                term: 1,
            }),
        })),
        ..Message::default()
    })
    .unwrap();
    let mut out = Output::default();
    r.drive(now(), waker(), &mut out).unwrap();
    r.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    assert!(r.log_mut().make_durable(), "the install refused");
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert!(r.is_stalled());
    assert_eq!(r.applied().index, 12, "installed in the state machine");
    // A compaction while stalled, of what the log holds before the image.
    assert!(r.compact(2, now(), waker()).unwrap());
    assert!(r.log_mut().make_durable());
    out.clear();
    r.drive(now(), waker(), &mut out).unwrap();
    assert_eq!(r.log_mut().disk.start.index, 1);
    assert_eq!(
        r.compactable_bytes(),
        0,
        "the log will start at the image's point"
    );
    r.resume();
    pump(&mut r);
    assert_eq!(r.log_mut().disk.start.index, 12, "the install made again");
    assert_eq!(r.compactable_bytes(), 0);
}

/// slates' long history (`measure_a_long_council_history`, 2026-09-28) on this shell: a sole voter
/// proposes one entry at a time and compacts whenever the rule says it is due, and its log never
/// holds more than the expansion times the image it was compacted to and the entry that took it
/// past; without compaction it holds every entry. Its state either keeps every entry, so that its
/// image grows with the log, or one value, so that it does not. The table is
/// `docs/benchmarks.md`'s, "When a log is compacted (R22)".
#[test]
fn a_sole_voter_that_compacts_when_due_holds_its_log_within_the_rule() {
    for (register, expansion) in [(false, 1), (false, 4), (true, 1), (true, 4)] {
        let rule = Compaction { expansion };
        for proposals in [250u64, 1_000, 4_000] {
            let mut r = sole(1, Unbounded, |_| {});
            r.machine_mut().register = register;
            let mut image = r.machine().image_bytes().unwrap();
            let mut images = 0;
            let mut compactions = 0;
            for i in 0..proposals {
                r.propose(Vec::new(), i.to_le_bytes().to_vec()).unwrap();
                pump(&mut r);
                assert!(
                    r.compactable_bytes() <= expansion * image + entry_of(8),
                    "{} bytes held against the image's {image}",
                    r.compactable_bytes()
                );
                if r.compaction_due(rule) {
                    assert!(r.compact(0, now(), waker()).unwrap());
                    pump(&mut r);
                    image = image_of(&mut r);
                    images += image;
                    compactions += 1;
                }
            }
            println!(
                "register {register}, expansion {expansion}, {proposals} proposals: {} entries \
                 and {} bytes held, the image {image} bytes, {compactions} compactions, {images} \
                 bytes of images written against {} of entries",
                r.log_mut().disk.entries.len(),
                r.compactable_bytes(),
                (proposals + 1) * entry_of(8)
            );
        }
    }
}

/// Three voters, each a replica on its store, messages carried by hand until none is left.
fn trio() -> Vec<Sim> {
    (1..=3)
        .map(|id| {
            Replica::open(
                &settings(id, 7),
                SimStore::new(3),
                Kv::new(voters(&[1, 2, 3]), false),
                Unbounded,
            )
            .unwrap()
        })
        .collect()
}

/// Drives every member and makes its writes durable, carrying what each sends, until a round
/// moves nothing.
fn carry(rs: &mut [Sim]) {
    for _ in 0..10_000 {
        let mut sent = Vec::new();
        let mut busy = false;
        for r in rs.iter_mut() {
            let mut out = Output::default();
            let driven = r.drive(now(), waker(), &mut out).unwrap();
            sent.append(&mut out.messages);
            while r.log_mut().make_durable() {
                busy = true;
            }
            busy |= driven.more || driven.out > 0 || r.log_mut().unanswered() > 0;
        }
        if sent.is_empty() && !busy {
            return;
        }
        for m in sent {
            let to = usize::try_from(m.to).unwrap() - 1;
            rs[to].step(m).unwrap();
        }
    }
    panic!("the members never rested");
}

/// durable.md §4.1 (focal F17): a commit costs no write of its own. Do: three voters commit
/// entries one at a time, each carried until the members rest. Expect: one write per entry on
/// every member, the entry's: the leader's commit and each follower's commit learned from the
/// leader's broadcast ride the next write, never a write alone (etcd's `MustSync`: a commit that
/// moved alone needs no sync).
#[test]
fn three_voters_write_once_per_entry_committed_one_at_a_time() {
    let mut rs = trio();
    rs[0].campaign().unwrap();
    carry(&mut rs);
    assert!(rs[0].is_leader());
    rs[0].propose(Vec::new(), b"warm".to_vec()).unwrap();
    carry(&mut rs);
    const ENTRIES: u64 = 16;
    let before: Vec<u64> = rs.iter_mut().map(|r| r.log_mut().events.submits).collect();
    for i in 0..ENTRIES {
        rs[0].propose(Vec::new(), i.to_le_bytes().to_vec()).unwrap();
        carry(&mut rs);
    }
    for (at, r) in rs.iter_mut().enumerate() {
        assert!(r.machine().now.entries.len() as u64 >= ENTRIES);
        let writes = r.log_mut().events.submits - before[at];
        assert_eq!(
            writes,
            ENTRIES,
            "member {}: writes for {ENTRIES} entries",
            at + 1
        );
    }
}

/// The owner's quorum patience reaches the core through the replica (`docs/raft.md` §3.6), and a
/// patience past what a tick counts is refused with the one in force kept.
#[test]
fn the_quorum_patience_reaches_the_core_and_an_overflow_is_refused() {
    let mut r = sole(4, Unbounded, |_| {});
    r.set_quorum_patience(9).unwrap();
    assert_eq!(r.core().raft.quorum_patience(), 9);
    assert!(matches!(
        r.set_quorum_patience(usize::MAX),
        Err(ReplicaError::Refused(hyper_raft::Error::Settings(_)))
    ));
    assert_eq!(r.core().raft.quorum_patience(), 9);
}

/// A three-voter leader keeps its lead while a majority of voters are trusted (including when one
/// peer is suspected), and steps down to follower in the same term with no leader once both other
/// voters are suspected.
#[test]
fn resign_without_quorum_steps_down_only_when_majority_is_suspected() {
    let mut rs = trio();
    rs[0].campaign().unwrap();
    carry(&mut rs);
    assert!(rs[0].is_leader());
    let term = rs[0].term();

    // All three voters trusted: stays leader.
    rs[0].resign_without_quorum().unwrap();
    assert!(rs[0].is_leader());
    assert_eq!(rs[0].term(), term);

    // Suspecting one of two peers still leaves 2/3 trusted: stays leader.
    rs[0].suspect(2).unwrap();
    rs[0].resign_without_quorum().unwrap();
    assert!(rs[0].is_leader());
    assert_eq!(rs[0].term(), term);

    // Suspecting the second peer leaves only self trusted (1/3): steps down in same term.
    rs[0].suspect(3).unwrap();
    rs[0].resign_without_quorum().unwrap();
    assert!(!rs[0].is_leader());
    assert_eq!(rs[0].term(), term);
    assert_eq!(rs[0].leader(), 0);
}

/// `Replica::hold_campaigns(true)` blocks direct `campaign()`, refuses `MsgTimeoutNow` leadership
/// transfer, stays in effect across `drive()` / `wake()` even when the leader is suspected and
/// election timing has elapsed, still lets the member vote for another candidate, and resumes once
/// released with `hold_campaigns(false)`.
#[test]
fn hold_campaigns_blocks_wake_and_timeout_now_until_released() {
    let mut rs = trio();
    rs[0].campaign().unwrap();
    carry(&mut rs);
    assert!(rs[0].is_leader());
    let term = rs[0].term();

    rs[1]
        .set_timing(hyper_raft::Timing {
            span: std::time::Duration::from_millis(1),
            round: std::time::Duration::from_millis(1),
            election: std::time::Duration::from_millis(2),
        })
        .unwrap();
    rs[1].hold_campaigns(true).unwrap();

    // Direct campaign and leadership transfer (MsgTimeoutNow) are both refused while held.
    assert_eq!(
        rs[1].campaign(),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    );
    assert_eq!(
        rs[1].step(Message {
            msg_type: MessageType::MsgTimeoutNow,
            from: 1,
            to: 2,
            term,
            ..Message::default()
        }),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    );

    // Suspecting the leader and driving across wakes far past the election span must not campaign.
    rs[1].suspect(1).unwrap();
    let mut out = Output::default();
    for t in [1_000_000u64, 5_000_000, 50_000_000, 500_000_000] {
        out.clear();
        rs[1].drive(t, waker(), &mut out).unwrap();
        while rs[1].log_mut().make_durable() {}
        assert!(
            !out.messages.iter().any(|m| matches!(
                m.msg_type,
                MessageType::MsgRequestPreVote | MessageType::MsgRequestVote
            )),
            "held follower campaigned at t={t}: {:?}",
            out.messages
        );
    }

    // While held, node 2 can still vote for candidate 3 when leader 1 is suspected.
    rs[2].suspect(1).unwrap();
    rs[2].campaign().unwrap();
    carry(&mut rs);
    assert!(rs[2].is_leader(), "node 3 won with held node 2's vote");
    assert!(!rs[1].is_leader());

    // Releasing the hold allows MsgTimeoutNow and campaign() again.
    rs[1].hold_campaigns(false).unwrap();
    let new_term = rs[2].term();
    rs[1]
        .step(Message {
            msg_type: MessageType::MsgTimeoutNow,
            from: 3,
            to: 2,
            term: new_term,
            ..Message::default()
        })
        .unwrap();
    carry(&mut rs);
    assert!(rs[1].is_leader(), "node 2 took leadership once released");
}

/// Opens an unmeasured `Elections::Suspicion` leader with learner 2 already in its configuration,
/// compacts its log, restarts it cleanly (holding no prepared snapshot per Amphora §7.6), and
/// elects it with zero post-reopen proposals or ticks. Returns `(leader, compacted_point, probe)`.
fn reopen_compacted_suspicion_leader_with_learner() -> (Sim, Point, Message) {
    let mut r = sole(1, Unbounded, |_| {});
    r.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 2))
        .unwrap();
    pump(&mut r);
    for data in [b"a", b"b", b"c"] {
        r.propose(Vec::new(), data.to_vec()).unwrap();
    }
    pump(&mut r);
    assert!(r.compact(0, now(), waker()).unwrap());
    pump(&mut r);
    let compacted = r.applied();
    r.machine_mut().persist().unwrap();
    let disk = r.log_mut().disk.clone();
    let mut machine = r.into_machine();
    machine.images = 0;

    let mut reopened: Sim = Replica::open(
        &settings(1, 7),
        SimStore::from_disk(disk, 1),
        machine,
        Unbounded,
    )
    .unwrap();
    assert_eq!(reopened.machine().images, 0, "opening makes no image");
    reopened.campaign().unwrap();
    let probe = pump(&mut reopened)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgAppend)
        .expect("initial append probe to learner 2");
    assert!(reopened.is_leader());
    assert_eq!(
        reopened.machine().images,
        0,
        "idle leader keeps lazy imaging until a snapshot is needed"
    );
    (reopened, compacted, probe)
}

/// Amphora §7.6 + CP-T3.2: an unmeasured `Elections::Suspicion` quiet restarted compacted leader
/// immediately emits `MsgSnapshot` on an explicit `request_snapshot` (`pending_request_snapshot != 0`)
/// with zero post-reopen proposals or ticks.
#[test]
fn quiet_reopened_compacted_leader_serves_explicit_request_snapshot_without_proposals_or_ticks() {
    let (mut leader, compacted, probe) = reopen_compacted_suspicion_leader_with_learner();
    leader
        .step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: 2,
            to: 1,
            term: probe.term,
            index: compacted.index,
            reject: true,
            request_snapshot: compacted.index,
            ..Message::default()
        })
        .unwrap();
    let sent = pump(&mut leader)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect("MsgSnapshot immediately emitted with zero proposals or ticks");
    assert_eq!(leader.machine().images, 1, "one lazy image prepared");
    let metadata = sent.snapshot.unwrap().metadata.unwrap();
    assert!(metadata.index >= compacted.index);
}

/// Amphora §7.6 + CP-T3.2: an unmeasured `Elections::Suspicion` quiet restarted compacted leader
/// immediately emits `MsgSnapshot` to a lagging learner (`pending_request_snapshot == 0` and
/// `next_index <= start`) with zero post-reopen proposals or ticks.
#[test]
fn quiet_reopened_compacted_leader_serves_lagging_learner_without_proposals_or_ticks() {
    let (mut leader, compacted, probe) = reopen_compacted_suspicion_leader_with_learner();
    leader
        .step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: 2,
            to: 1,
            term: probe.term,
            index: probe.index,
            reject: true,
            reject_hint: 0,
            request_snapshot: 0,
            ..Message::default()
        })
        .unwrap();
    let sent = pump(&mut leader)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect("MsgSnapshot immediately emitted for lagging learner with zero proposals or ticks");
    assert_eq!(leader.machine().images, 1, "one lazy image prepared");
    let metadata = sent.snapshot.unwrap().metadata.unwrap();
    assert!(metadata.index >= compacted.index);
}

/// Sets up a quiet `Elections::Suspicion` leader with `skip_bcast_commit = true`, a pending
/// explicit `request_snapshot` from learner 2, and a `Fault::Room` stall ready for compaction.
fn stalled_leader_with_pending_request_snapshot() -> (Sim, u64) {
    let mut leader = sole(2, Unbounded, |s| s.core.skip_bcast_commit = true);
    leader
        .change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 2))
        .unwrap();
    pump(&mut leader);
    for data in [b"a", b"b"] {
        leader.propose(Vec::new(), data.to_vec()).unwrap();
    }
    pump(&mut leader);
    let at = leader.applied().index;

    // Peer 2 requests a snapshot before any compaction has happened (`start == 0`).
    leader
        .step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: 2,
            to: 1,
            term: leader.term(),
            index: at,
            reject: true,
            request_snapshot: at,
            ..Message::default()
        })
        .unwrap();
    assert!(
        !pump(&mut leader)
            .messages
            .iter()
            .any(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot),
        "no snapshot before compaction"
    );

    // Stall the leader on `Fault::Room`.
    leader.propose(Vec::new(), b"stall".to_vec()).unwrap();
    let mut out = Output::default();
    leader.drive(now(), waker(), &mut out).unwrap();
    leader.log_mut().refuse = Some(Fault::Room("the group's retained bound"));
    leader.log_mut().make_durable();
    leader.log_mut().full = true;
    out.clear();
    leader.drive(now(), waker(), &mut out).unwrap();
    assert!(leader.is_stalled());
    (leader, at)
}

/// P1 regression: a quiet `Elections::Suspicion` leader (`skip_bcast_commit = true`) stalled on
/// `Fault::Room` with a pending explicit `request_snapshot` must emit no Raft messages while
/// stalled even after `Kind::Start` completes, and must emit `MsgSnapshot` on the exact `drive()`
/// that clears the stall (before the retried `Ready` is made durable), for both delayed and
/// immediate unstall, with zero extra proposals or ticks.
#[test]
fn stall_recovery_compaction_serves_pending_request_snapshot_without_proposals_or_ticks() {
    // 1) Delayed unstall: `Kind::Start` completes while the log still reports full, then room
    // opens on the next `drive()`.
    let (mut leader, at) = stalled_leader_with_pending_request_snapshot();
    leader.log_mut().refuse = None;
    leader.log_mut().full = false;
    assert!(leader.compact(0, now(), waker()).unwrap());
    leader.log_mut().full = true;
    assert!(leader.log_mut().make_durable());
    let mut out = Output::default();
    leader.drive(now(), waker(), &mut out).unwrap();
    assert!(leader.is_stalled(), "still stalled while log reports full");
    assert!(
        out.messages.is_empty(),
        "stalled leader must emit no Raft messages"
    );

    // Room opens: this single `drive()` clears the stall and immediately serves `MsgSnapshot`
    // before the retried `Ready` becomes durable.
    leader.log_mut().full = false;
    out.clear();
    leader.drive(now(), waker(), &mut out).unwrap();
    assert!(!leader.is_stalled());
    let sent = out
        .messages
        .iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect("MsgSnapshot emitted on the exact drive() that cleared the stall");
    let metadata = sent.snapshot.as_ref().unwrap().metadata.as_ref().unwrap();
    assert!(metadata.index >= at);

    // 2) Immediate unstall: room is open when `Kind::Start` completes, so the same `drive()`
    // answers `Kind::Start`, clears the stall via `make_again()`, and serves `MsgSnapshot` before
    // the retried `Ready` becomes durable.
    let (mut leader, at) = stalled_leader_with_pending_request_snapshot();
    leader.log_mut().refuse = None;
    leader.log_mut().full = false;
    assert!(leader.compact(0, now(), waker()).unwrap());
    assert!(leader.log_mut().make_durable());
    let mut out = Output::default();
    leader.drive(now(), waker(), &mut out).unwrap();
    assert!(!leader.is_stalled());
    let sent = out
        .messages
        .iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect("MsgSnapshot emitted on the immediate-unstall drive()");
    let metadata = sent.snapshot.as_ref().unwrap().metadata.as_ref().unwrap();
    assert!(metadata.index >= at);
}

/// P1 regression: a quiet reopened compacted `Elections::Suspicion` leader receiving a lagging
/// learner's refusal (`store.asked == true`, `pending_request_snapshot == 0`) followed by
/// `compact()` before `drive()` must still emit `MsgSnapshot` with zero extra proposals or ticks,
/// reusing the snapshot `compact()` built rather than imaging twice.
#[test]
fn compact_between_lagging_refusal_and_drive_still_serves_snapshot_without_proposals_or_ticks() {
    let (mut leader, compacted, probe) = reopen_compacted_suspicion_leader_with_learner();
    leader
        .step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from: 2,
            to: 1,
            term: probe.term,
            index: probe.index,
            reject: true,
            reject_hint: 0,
            request_snapshot: 0,
            ..Message::default()
        })
        .unwrap();
    // Compaction runs before `drive()` (the leader's term no-op advanced `applied` past `start`).
    assert!(leader.compact(0, now(), waker()).unwrap());
    assert_eq!(leader.machine().images, 1, "compact prepared one image");

    let sent = pump(&mut leader)
        .messages
        .into_iter()
        .find(|m| m.to == 2 && m.msg_type == MessageType::MsgSnapshot)
        .expect(
            "MsgSnapshot emitted even though compact() populated store.snapshot before drive()",
        );
    assert_eq!(
        leader.machine().images,
        1,
        "prepare_asked reused compact's snapshot without imaging twice"
    );
    let metadata = sent.snapshot.unwrap().metadata.unwrap();
    assert!(metadata.index >= compacted.index);
}

/// 2 data voters + 1 `Witness`:
/// - Elects a data-voter leader and commits entries; witness persists WAL & advances `applied()`,
///   but NEVER calls `StateMachine::apply`.
/// - Survives 1 data-voter crash (quorum of surviving data voter + witness commits & elects data
///   voter; witness is NEVER elected).
/// - Leadership transfer (`MsgTransferLeader`) skips the witness.
/// - Compaction & snapshot delivery to a lagging witness advances WAL start and `applied()`
///   cleanly without mutating user state or retaining bogus user snapshots, and witness reopens
///   cleanly from its compacted WAL.
#[test]
fn two_data_voters_and_one_witness_survives_crash_never_elects_or_applies_witness() {
    let make = |id: u64, is_witness: bool| -> Sim {
        let mut s = settings(id, id);
        s.core.witness = is_witness;
        let mut r = Replica::open(
            &s,
            SimStore::new(4),
            Kv::new(voters(&[1, 2, 3]), false),
            Unbounded,
        )
        .unwrap();
        if !is_witness {
            r.set_peer_witness(3, true).unwrap();
        }
        r
    };
    let mut rs = [make(1, false), make(2, false), make(3, true)];
    assert!(rs[2].is_witness());
    assert!(!rs[2].core().raft.promotable());
    assert!(matches!(
        rs[2].campaign(),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    ));

    // Helper delivering messages among live member indices (0-based).
    let deliver = |rs: &mut [Sim; 3], live: &[usize]| {
        for _ in 0..2_000 {
            let mut sent = Vec::new();
            for &i in live {
                sent.append(&mut pump(&mut rs[i]).messages);
            }
            if sent.is_empty() {
                return;
            }
            for m in sent {
                let to = usize::try_from(m.to).unwrap() - 1;
                if live.contains(&to) {
                    let _ = rs[to].step(m);
                }
            }
        }
        panic!("cluster with live {live:?} never rested");
    };

    // 1) Elect data voter 1 and commit entries across [1, 2, 3].
    rs[0].campaign().unwrap();
    deliver(&mut rs, &[0, 1, 2]);
    assert!(rs[0].is_leader());
    assert!(!rs[2].is_leader());
    for i in 1..=5u64 {
        rs[0]
            .propose(Vec::new(), format!("v{i}").into_bytes())
            .unwrap();
        deliver(&mut rs, &[0, 1, 2]);
    }
    let committed = rs[0].applied().index;
    assert!(committed >= 6);
    assert_eq!(rs[1].applied().index, committed);
    assert_eq!(rs[2].applied().index, committed);
    // Data voters applied entries to their Kv state machine; witness NEVER called StateMachine::apply.
    assert!(rs[0].machine().now.entries.len() >= 5);
    assert!(rs[1].machine().now.entries.len() >= 5);
    assert!(
        rs[2].machine().now.entries.is_empty(),
        "witness must never call StateMachine::apply"
    );

    // 2) Attempting leadership transfer to witness 3 is ignored.
    rs[0].transfer(3).unwrap();
    deliver(&mut rs, &[0, 1, 2]);
    assert!(rs[0].is_leader());
    assert!(!rs[2].is_leader());

    // 3) Crash data voter 2: leader 1 + witness 3 maintain quorum and commit new entries.
    rs[0].propose(Vec::new(), b"while-2-down".to_vec()).unwrap();
    deliver(&mut rs, &[0, 2]);
    let after_crash = rs[0].applied().index;
    assert!(after_crash > committed);
    assert_eq!(rs[2].applied().index, after_crash);
    assert!(rs[2].machine().now.entries.is_empty());

    // 4) Recover data voter 2, catch it up, then crash data voter 1: voter 2 elects with witness 3.
    rs[0].restarted(2).unwrap();
    deliver(&mut rs, &[0, 1, 2]);
    assert_eq!(rs[1].applied().index, after_crash);
    rs[1].suspect(1).unwrap();
    rs[2].suspect(1).unwrap();
    rs[1].campaign().unwrap();
    deliver(&mut rs, &[1, 2]);
    assert!(rs[1].is_leader());
    assert!(!rs[2].is_leader());
    rs[1].propose(Vec::new(), b"led-by-2".to_vec()).unwrap();
    deliver(&mut rs, &[1, 2]);
    assert!(rs[2].applied().index > after_crash);
    assert!(rs[2].machine().now.entries.is_empty());

    // 5) Leader 2 advances & compacts while witness 3 is offline, then witness 3 reconnects and
    // receives MsgSnapshot cleanly without mutating user state or holding a user-state snapshot.
    rs[1].restarted(1).unwrap();
    deliver(&mut rs, &[0, 1]);
    for i in 0..6u64 {
        rs[1]
            .propose(Vec::new(), format!("post-compact-{i}").into_bytes())
            .unwrap();
        deliver(&mut rs, &[0, 1]);
    }
    assert!(rs[1].compact(0, now(), waker()).unwrap());
    deliver(&mut rs, &[0, 1]);
    let leader_applied = rs[1].applied().index;
    // Reconnect witness 3: leader 2 sends MsgSnapshot.
    rs[1].restarted(3).unwrap();
    deliver(&mut rs, &[0, 1, 2]);
    assert_eq!(rs[2].applied().index, leader_applied);
    assert!(rs[2].machine().now.entries.is_empty());
    assert_eq!(rs[2].machine().durable().index, leader_applied);
    assert_eq!(rs[2].machine().images, 0);
    assert_eq!(
        hyper_raft::Storage::snapshot(rs[2].core().store(), 0, 1),
        Err(StorageError::SnapshotTemporarilyUnavailable)
    );
    // Witness is already at start == applied after snapshot install, so compact(0) is a no-op
    // until new entries arrive; once new entries commit, witness compact(0) advances WAL start
    // and drains compactable_bytes() with zero machine.image() or machine.apply() calls.
    assert!(!rs[2].compaction_due(Compaction { expansion: 0 }));
    assert!(!rs[2].compact(0, now(), waker()).unwrap());
    rs[1]
        .propose(Vec::new(), b"witness-compact-me".to_vec())
        .unwrap();
    deliver(&mut rs, &[0, 1, 2]);
    assert!(rs[2].compactable_bytes() > 0);
    assert!(rs[2].compact(0, now(), waker()).unwrap());
    deliver(&mut rs, &[0, 1, 2]);
    assert_eq!(rs[2].compactable_bytes(), 0);
    assert_eq!(rs[2].machine().images, 0);
    assert!(rs[2].machine().now.entries.is_empty());
    assert_eq!(
        hyper_raft::Storage::snapshot(rs[2].core().store(), 0, 1),
        Err(StorageError::SnapshotTemporarilyUnavailable)
    );

    // 6) Reopen witness 3 from its compacted WAL (view.start.index > 0) and durable witness
    // metadata: must succeed cleanly with I8 enforced.
    let witness_log = rs[2].log().clone();
    let witness_kv = rs[2].machine().crashed();
    assert!(witness_log.view().unwrap().start.index > 0);
    let mut reopen_settings = settings(3, 3);
    reopen_settings.core.witness = true;
    let reopened = Replica::open(&reopen_settings, witness_log, witness_kv, Unbounded).unwrap();
    assert!(reopened.is_witness());
    assert!(!reopened.core().raft.promotable());
    assert_eq!(reopened.applied().index, rs[2].applied().index);
    assert!(reopened.machine().now.entries.is_empty());
}

/// Witness `ConfChange` + leader compaction + `MsgSnapshot` install + reopen preserves the
/// updated `ConfState` (`[1, 3, 4]`, NOT stale `[1, 2, 3]`) with zero `StateMachine::apply` or
/// `StateMachine::image` calls, and a witness `StateMachine` that omits `install_configuration`
/// fails closed safely before advancing WAL start.
#[test]
fn witness_conf_change_snapshot_and_compact_reopen_preserve_configuration() {
    let make = |id: u64, is_witness: bool, conf: ConfState| -> Sim {
        let mut s = settings(id, 4);
        s.core.witness = is_witness;
        let mut r = Replica::open(&s, SimStore::new(4), Kv::new(conf, false), Unbounded).unwrap();
        if !is_witness {
            r.set_peer_witness(3, true).unwrap();
        }
        r
    };
    let deliver = |rs: &mut [Sim], live: &[usize]| {
        for _ in 0..2_000 {
            let mut sent = Vec::new();
            for &i in live {
                sent.append(&mut pump(&mut rs[i]).messages);
            }
            if sent.is_empty() {
                return;
            }
            for m in sent {
                let to = usize::try_from(m.to).unwrap() - 1;
                if live.contains(&to) {
                    let _ = rs[to].step(m);
                }
            }
        }
        panic!("cluster with live {live:?} never rested");
    };
    let initial = voters(&[1, 2, 3]);
    let mut rs = vec![
        make(1, false, initial.clone()),
        make(2, false, initial.clone()),
        make(3, true, initial.clone()),
        make(4, false, initial.clone()),
    ];
    // Elect data voter 1 among [1, 2, 3].
    rs[0].campaign().unwrap();
    deliver(&mut rs, &[0, 1, 2]);
    assert!(rs[0].is_leader());

    // Take witness 3 offline; transition membership [1, 2, 3] -> [1, 2, 3, 4] -> [1, 3, 4] on
    // [1, 2, 4] (quorum 2/3 for [1, 2, 3] and 3/4 for [1, 2, 3, 4]).
    rs[0]
        .change(Vec::new(), &change(ConfChangeType::AddNode, 4))
        .unwrap();
    deliver(&mut rs, &[0, 1, 3]);
    rs[0]
        .change(Vec::new(), &change(ConfChangeType::RemoveNode, 2))
        .unwrap();
    deliver(&mut rs, &[0, 1, 3]);
    for i in 0..4u64 {
        rs[0]
            .propose(Vec::new(), format!("after-reconf-{i}").into_bytes())
            .unwrap();
        deliver(&mut rs, &[0, 3]);
    }
    // Leader 1 compacts past the ConfChange so reconnecting witness 3 receives MsgSnapshot.
    assert!(rs[0].compact(0, now(), waker()).unwrap());
    deliver(&mut rs, &[0, 3]);
    let expected_conf = voters(&[1, 3, 4]);
    assert!(support::same_configuration(
        rs[0].configuration(),
        &expected_conf
    ));
    let snap_index = rs[0].applied().index;

    // Reconnect witness 3: receives MsgSnapshot carrying [1, 3, 4].
    rs[0].restarted(3).unwrap();
    deliver(&mut rs, &[0, 2, 3]);
    assert_eq!(rs[2].applied().index, snap_index);
    assert!(support::same_configuration(
        rs[2].configuration(),
        &expected_conf
    ));
    assert!(
        rs[2].machine().now.entries.is_empty(),
        "witness must never call StateMachine::apply"
    );
    assert_eq!(rs[2].machine().images, 0);

    // Crash & reopen witness 3: MUST restore [1, 3, 4], NOT stale [1, 2, 3]!
    let mut reopen_settings = settings(3, 4);
    reopen_settings.core.witness = true;
    let reopened = Replica::open(
        &reopen_settings,
        rs[2].log().clone(),
        rs[2].machine().crashed(),
        Unbounded,
    )
    .unwrap();
    assert!(
        support::same_configuration(reopened.configuration(), &expected_conf),
        "reopened witness must preserve [1, 3, 4], got {:?}",
        reopened.configuration()
    );
    assert_eq!(reopened.applied().index, snap_index);
    assert!(reopened.machine().now.entries.is_empty());

    // Commit more entries with reopened witness 3, then run witness compact(0) and reopen again:
    // compactable_bytes() drains to 0, WAL start advances, zero machine.image()/apply(), and
    // reopened witness still holds [1, 3, 4].
    rs[2] = reopened;
    for i in 0..4u64 {
        rs[0]
            .propose(Vec::new(), format!("post-reopen-{i}").into_bytes())
            .unwrap();
        deliver(&mut rs, &[0, 2, 3]);
    }
    let start_before = rs[2].log().view().unwrap().start.index;
    assert!(rs[2].compactable_bytes() > 0);
    assert!(rs[2].compact(0, now(), waker()).unwrap());
    deliver(&mut rs, &[0, 2, 3]);
    assert_eq!(rs[2].compactable_bytes(), 0);
    assert!(rs[2].log().view().unwrap().start.index > start_before);
    assert_eq!(rs[2].machine().images, 0);
    assert!(rs[2].machine().now.entries.is_empty());
    let reopened_again = Replica::open(
        &reopen_settings,
        rs[2].log().clone(),
        rs[2].machine().crashed(),
        Unbounded,
    )
    .unwrap();
    assert!(support::same_configuration(
        reopened_again.configuration(),
        &expected_conf
    ));
    assert_eq!(reopened_again.applied().index, rs[2].applied().index);
    assert!(reopened_again.machine().now.entries.is_empty());

    // Default `StateMachine::install_configuration` fails closed safely on a witness.
    let mut boom = Boom(Kv::new(initial, false));
    assert!(
        boom.install_configuration(Point { index: 1, term: 1 }, &expected_conf)
            .is_err()
    );
}

/// Custom `StateMachine` overriding `apply_batch` to record exact batch slices delivered per call,
/// optional `acts_at_start` predicate, and optional `Fatal` injection.
#[derive(Clone)]
struct BatchMachine {
    conf: ConfState,
    durable: Point,
    batches: Vec<Vec<(u64, Vec<u8>)>>,
    acts_prefix: Option<&'static [u8]>,
    fail_on: Option<&'static [u8]>,
}

impl BatchMachine {
    fn new(conf: ConfState) -> Self {
        Self {
            conf,
            durable: Point::default(),
            batches: Vec::new(),
            acts_prefix: None,
            fail_on: None,
        }
    }
}

impl StateMachine for BatchMachine {
    type Answer = (u64, Vec<u8>);

    fn apply(
        &mut self,
        entry: &EntryRef<'_>,
        answers: &mut Vec<Self::Answer>,
    ) -> Result<(), Fatal> {
        if let Some(fail) = self.fail_on
            && entry.data == fail
        {
            return Err(Fatal("batch boom"));
        }
        if !entry.data.is_empty() {
            answers.push((entry.index, entry.data.to_vec()));
        }
        Ok(())
    }

    fn apply_batch(
        &mut self,
        entries: &[EntryRef<'_>],
        answers: &mut Vec<Self::Answer>,
        stop: &mut dyn FnMut() -> bool,
    ) -> Result<usize, Fatal> {
        if let Some(fail) = self.fail_on
            && entries.iter().any(|e| e.data == fail)
        {
            return Err(Fatal("batch boom"));
        }
        let mut recorded = Vec::with_capacity(entries.len());
        for entry in entries {
            if !recorded.is_empty() && stop() {
                break;
            }
            recorded.push((entry.index, entry.data.to_vec()));
            if !entry.data.is_empty() {
                answers.push((entry.index, entry.data.to_vec()));
            }
        }
        let applied = recorded.len();
        self.batches.push(recorded);
        Ok(applied)
    }

    fn apply_change(
        &mut self,
        at: Point,
        _change: &ConfChangeV2,
        configuration: &ConfState,
    ) -> Result<(), Fatal> {
        self.conf = configuration.clone();
        self.durable = at;
        Ok(())
    }

    fn durable(&self) -> Point {
        self.durable
    }

    fn configuration(&self) -> &ConfState {
        &self.conf
    }

    fn acts_at_start(&self, entry: &EntryRef<'_>) -> bool {
        self.acts_prefix
            .is_some_and(|prefix| entry.data.starts_with(prefix))
    }

    fn image(&mut self, _into: &mut Vec<u8>) -> Result<(Point, ConfState), Fatal> {
        Err(Fatal("no image"))
    }

    fn image_bytes(&self) -> Option<u64> {
        None
    }

    fn install(&mut self, _image: &[u8], at: Point, c: &ConfState) -> Result<(), Fatal> {
        self.durable = at;
        self.conf = c.clone();
        Ok(())
    }

    fn persist(&mut self) -> Result<(), Fatal> {
        Ok(())
    }
}

fn pump_batch(r: &mut Replica<SimStore, BatchMachine, Unbounded>) -> Output<(u64, Vec<u8>)> {
    let mut all = Output::default();
    let mut out = Output::default();
    for _ in 0..10_000 {
        out.clear();
        let driven = r.drive(now(), waker(), &mut out).unwrap();
        all.messages.append(&mut out.messages);
        all.answers.append(&mut out.answers);
        let mut made = false;
        while r.log_mut().make_durable() {
            made = true;
        }
        if !made && !driven.more && driven.out == 0 && r.log_mut().unanswered() == 0 {
            return all;
        }
    }
    panic!("batch replica never rested");
}

#[test]
fn apply_batch_delivers_contiguous_batches_and_preserves_answer_order() {
    // 1) SimStore: multiple normal entries arrive in one contiguous apply_batch call.
    let s = settings(1, 7);
    let mut r = Replica::open(
        &s,
        SimStore::new(4),
        BatchMachine::new(voters(&[1])),
        Unbounded,
    )
    .unwrap();
    r.campaign().unwrap();
    pump_batch(&mut r);
    r.machine_mut().batches.clear();

    for i in 1..=5u8 {
        r.propose(Vec::new(), vec![b'e', i]).unwrap();
    }
    let out = pump_batch(&mut r);
    assert_eq!(r.machine().batches.len(), 1);
    assert_eq!(r.machine().batches[0].len(), 5);
    assert_eq!(
        out.answers
            .iter()
            .map(|(_, d)| d.clone())
            .collect::<Vec<_>>(),
        vec![
            vec![b'e', 1],
            vec![b'e', 2],
            vec![b'e', 3],
            vec![b'e', 4],
            vec![b'e', 5]
        ]
    );
    assert!(out.answers.windows(2).all(|w| w[0].0 < w[1].0));

    // 2) GroupStore over hyper-log Fetched buffers (zero payload copy): contiguous batch in one call!
    let log_cfg = hyper_log::Config {
        segment_bytes: 16 * 4096,
        max_segments: 64,
        max_groups: 4,
        group_entries: 1 << 12,
        group_bytes: 1 << 24,
        group_cache: 1 << 20,
        queue_submissions: 64,
        waits: hyper_log::Waits::Never,
    };
    let log = hyper_log::Log::create(support::device::sim_file(21), log_cfg, 1).unwrap();
    let store = hyper_durable::GroupStore::claim(&log, 1).unwrap();
    let mut gs = Replica::open(&s, store, BatchMachine::new(voters(&[1])), Unbounded).unwrap();
    let (tell, woken) = std::sync::mpsc::sync_channel(1024);
    let (wk, _wake_count) = hyper_measure::wake::waker(0, tell);
    gs.campaign().unwrap();
    loop {
        let mut o = Output::default();
        let d = gs.drive(now(), &wk, &mut o).unwrap();
        if d.more {
            continue;
        }
        if gs.in_flight() == 0 && !gs.catching_up() {
            break;
        }
        woken.recv().unwrap();
    }
    assert!(gs.is_leader());
    gs.machine_mut().batches.clear();
    for i in 1..=4u8 {
        gs.propose(Vec::new(), vec![b'g', i]).unwrap();
    }
    let mut g_answers = Vec::new();
    loop {
        let mut o = Output::default();
        let d = gs.drive(now(), &wk, &mut o).unwrap();
        g_answers.extend(o.answers);
        if d.more {
            continue;
        }
        if gs.in_flight() == 0 && !gs.catching_up() {
            break;
        }
        woken.recv().unwrap();
    }
    assert_eq!(gs.machine().batches.len(), 1);
    assert_eq!(gs.machine().batches[0].len(), 4);
    assert_eq!(
        g_answers.iter().map(|(_, d)| d.clone()).collect::<Vec<_>>(),
        vec![vec![b'g', 1], vec![b'g', 2], vec![b'g', 3], vec![b'g', 4]]
    );
}

#[test]
fn apply_batch_splits_at_conf_change_acts_at_start_and_page_and_halts_on_fatal() {
    // 1) ConfChange boundary split: [n1, n2, ConfChange, n3, n4] -> batch(2), change, batch(2).
    let mut s = settings(1, 7);
    s.core.apply_unpersisted = true;
    let mut r = Replica::open(
        &s,
        SimStore::new(4),
        BatchMachine::new(voters(&[1])),
        Unbounded,
    )
    .unwrap();
    r.campaign().unwrap();
    pump_batch(&mut r);
    r.machine_mut().batches.clear();

    r.propose(Vec::new(), b"n1".to_vec()).unwrap();
    r.propose(Vec::new(), b"n2".to_vec()).unwrap();
    r.change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 2))
        .unwrap();
    r.propose(Vec::new(), b"n3".to_vec()).unwrap();
    r.propose(Vec::new(), b"n4".to_vec()).unwrap();
    let out = pump_batch(&mut r);
    let sizes: Vec<usize> = r.machine().batches.iter().map(Vec::len).collect();
    assert_eq!(sizes, vec![2, 2]);
    assert_eq!(
        out.answers
            .iter()
            .map(|(_, d)| d.as_slice())
            .collect::<Vec<_>>(),
        vec![b"n1", b"n2", b"n3", b"n4"]
    );

    // 2) acts_at_start fence boundary split on unpersisted leader entries.
    let mut s2 = settings(1, 9);
    s2.core.apply_unpersisted = true;
    let mut m2 = BatchMachine::new(voters(&[1, 2, 3]));
    m2.acts_prefix = Some(b"fence:");
    let mut r2 = Replica::open(&s2, SimStore::new(4), m2, Unbounded).unwrap();
    r2.campaign().unwrap();
    for asked in [MessageType::MsgRequestPreVote, MessageType::MsgRequestVote] {
        let answer = match asked {
            MessageType::MsgRequestPreVote => MessageType::MsgRequestPreVoteResponse,
            _ => MessageType::MsgRequestVoteResponse,
        };
        let out = pump_batch(&mut r2);
        for m in out.messages {
            if m.msg_type == asked {
                r2.step(Message {
                    msg_type: answer,
                    from: m.to,
                    to: 1,
                    term: m.term,
                    ..Message::default()
                })
                .unwrap();
            }
        }
    }
    pump_batch(&mut r2);
    assert!(r2.is_leader());
    let noop_idx = r2.core().raft.log().last_index().unwrap();
    let noop_term = r2.term();
    for from in [2u64, 3] {
        r2.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from,
            to: 1,
            term: noop_term,
            index: noop_idx,
            ..Message::default()
        })
        .unwrap();
    }
    pump_batch(&mut r2);
    r2.machine_mut().batches.clear();

    r2.propose(Vec::new(), b"pre1".to_vec()).unwrap();
    r2.propose(Vec::new(), b"pre2".to_vec()).unwrap();
    r2.propose(Vec::new(), b"fence:x".to_vec()).unwrap();
    r2.propose(Vec::new(), b"post1".to_vec()).unwrap();
    let mut out = Output::default();
    r2.drive(now(), waker(), &mut out).unwrap();
    let last_idx = r2.core().raft.log().last_index().unwrap();
    let term = r2.term();
    for from in [2u64, 3] {
        r2.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from,
            to: 1,
            term,
            index: last_idx,
            ..Message::default()
        })
        .unwrap();
    }
    out.clear();
    r2.drive(now(), waker(), &mut out).unwrap();
    // [pre1, pre2] applied in one batch BEFORE fence:x; fence:x + post1 wait behind commit fence!
    assert_eq!(r2.machine().batches.len(), 1);
    assert_eq!(r2.machine().batches[0].len(), 2);
    assert_eq!(r2.applied().index, last_idx - 2);
    assert!(r2.behind_fence().is_some());

    // Make durable -> fence lifts and [fence:x, post1] arrive in one batch.
    pump_batch(&mut r2);
    assert_eq!(r2.applied().index, last_idx);
    assert_eq!(r2.machine().batches.len(), 2);
    assert_eq!(r2.machine().batches[1].len(), 2);

    // 3) page budget splits contiguous batches cleanly (2 + 2 + 1).
    let entry_bytes = hyper_raft::wire::ENTRY_FIXED_BYTES as u64 + 4;
    let mut s3 = settings(1, 7);
    s3.core.max_committed_size_per_ready = entry_bytes * 2;
    let mut r3 = Replica::open(
        &s3,
        SimStore::new(4),
        BatchMachine::new(voters(&[1])),
        Unbounded,
    )
    .unwrap();
    r3.campaign().unwrap();
    pump_batch(&mut r3);
    r3.machine_mut().batches.clear();
    for i in 1..=5u8 {
        r3.propose(Vec::new(), vec![b'p', b'0' + i, 0, 0]).unwrap();
    }
    let out3 = pump_batch(&mut r3);
    let page_sizes: Vec<usize> = r3.machine().batches.iter().map(Vec::len).collect();
    assert_eq!(page_sizes, vec![2, 2, 1]);
    assert_eq!(out3.answers.len(), 5);

    // 4) Err(Fatal) from apply_batch fences without advancing applied into the failed batch.
    let mut m4 = BatchMachine::new(voters(&[1]));
    m4.fail_on = Some(b"boom");
    let mut r4 = Replica::open(&settings(1, 7), SimStore::new(4), m4, Unbounded).unwrap();
    r4.campaign().unwrap();
    pump_batch(&mut r4);
    r4.propose(Vec::new(), b"good1".to_vec()).unwrap();
    r4.propose(Vec::new(), b"good2".to_vec()).unwrap();
    pump_batch(&mut r4);
    let safe_applied = r4.applied();

    r4.propose(Vec::new(), b"good3".to_vec()).unwrap();
    r4.propose(Vec::new(), b"boom".to_vec()).unwrap();
    r4.propose(Vec::new(), b"after".to_vec()).unwrap();
    let mut fenced_err = None;
    for _ in 0..100 {
        let mut o = Output::default();
        match r4.drive(now(), waker(), &mut o) {
            Ok(_) => while r4.log_mut().make_durable() {},
            Err(err) => {
                fenced_err = Some(err);
                break;
            }
        }
    }
    assert!(matches!(
        fenced_err,
        Some(ReplicaError::Fenced(Cause::Machine(Fatal("batch boom"))))
    ));
    assert_eq!(r4.applied(), safe_applied);
}

#[test]
fn additive_replica_ergonomics_work_as_designed() {
    // 1) suspect_held / trust_held on Ticks (0005), quiet read-back (0007), grow_members (0006),
    //    set_max_size_per_msg (0012).
    let mut s = settings(1, 7);
    s.elections = hyper_raft::Elections::Ticks;
    s.core.max_uncommitted_size = 8192;
    let mut r = Replica::open(
        &s,
        SimStore::new(4),
        Kv::new(voters(&[1, 2, 3]), false),
        Unbounded,
    )
    .unwrap();
    assert!(matches!(r.suspect(2), Err(ReplicaError::Refused(_))));
    r.suspect_held(2).unwrap();
    r.trust_held(2).unwrap();

    r.set_quiet(std::time::Duration::from_millis(42));
    assert_eq!(r.quiet(), std::time::Duration::from_millis(42));

    let cur_members = r.core().raft.config().limits.members;
    assert!(!r.grow_members(cur_members));
    assert!(r.grow_members(cur_members + 4));
    assert_eq!(r.core().raft.config().limits.members, cur_members + 4);

    r.set_max_size_per_msg(4096).unwrap();
    assert_eq!(r.core().raft.config().max_size_per_msg, 4096);
    assert!(matches!(
        r.set_max_size_per_msg(16384),
        Err(ReplicaError::Refused(hyper_raft::Error::Settings(_)))
    ));
    assert_eq!(r.core().raft.config().max_size_per_msg, 4096);

    // 2) hold_apply / apply_held (0010): holds committed entries beside fence without spinning
    //    driven.more, keeps ticking/writing, and applies cleanly once lifted.
    let s2 = settings(1, 7);
    let mut r2 = Replica::open(
        &s2,
        SimStore::new(4),
        Kv::new(voters(&[1]), false),
        Unbounded,
    )
    .unwrap();
    r2.campaign().unwrap();
    pump(&mut r2);
    let before = r2.applied().index;
    assert!(!r2.apply_held());
    r2.hold_apply(true);
    assert!(r2.apply_held());

    r2.propose(Vec::new(), b"held1".to_vec()).unwrap();
    r2.propose(Vec::new(), b"held2".to_vec()).unwrap();
    let out_while_held = pump(&mut r2);
    assert!(out_while_held.answers.is_empty());
    assert_eq!(r2.applied().index, before);
    assert!(r2.core().apply_paused());

    r2.hold_apply(false);
    assert!(!r2.apply_held());
    let out_after_lift = pump(&mut r2);
    assert_eq!(out_after_lift.answers.len(), 2);
    assert_eq!(r2.applied().index, before + 2);
    assert!(!r2.core().apply_paused());

    // 3) Snapshot install still installs image on `hold_apply(true)` without prematurely resuming
    //    `apply_paused` when a commit fence is lifted while `hold_apply(true)` is active.
    let conf3 = voters(&[1, 2, 3]);
    let mut s3 = settings(1, 9);
    s3.core.apply_unpersisted = true;
    let mut r3 = Replica::open(
        &s3,
        SimStore::new(4),
        Kv::new(conf3.clone(), false),
        Unbounded,
    )
    .unwrap();
    r3.campaign().unwrap();
    for asked in [MessageType::MsgRequestPreVote, MessageType::MsgRequestVote] {
        let answer = match asked {
            MessageType::MsgRequestPreVote => MessageType::MsgRequestPreVoteResponse,
            _ => MessageType::MsgRequestVoteResponse,
        };
        let out = pump(&mut r3);
        for m in out.messages {
            if m.msg_type == asked {
                r3.step(Message {
                    msg_type: answer,
                    from: m.to,
                    to: 1,
                    term: m.term,
                    ..Message::default()
                })
                .unwrap();
            }
        }
    }
    pump(&mut r3);
    assert!(r3.is_leader());
    let noop_idx = r3.core().raft.log().last_index().unwrap();
    let noop_term = r3.term();
    for from in [2u64, 3] {
        r3.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from,
            to: 1,
            term: noop_term,
            index: noop_idx,
            ..Message::default()
        })
        .unwrap();
    }
    pump(&mut r3);

    r3.propose(Vec::new(), b"fence:f1".to_vec()).unwrap();
    let mut o3 = Output::default();
    r3.drive(now(), waker(), &mut o3).unwrap();
    let last3 = r3.core().raft.log().last_index().unwrap();
    let term3 = r3.term();
    for from in [2u64, 3] {
        r3.step(Message {
            msg_type: MessageType::MsgAppendResponse,
            from,
            to: 1,
            term: term3,
            index: last3,
            ..Message::default()
        })
        .unwrap();
    }
    o3.clear();
    r3.drive(now(), waker(), &mut o3).unwrap();
    assert!(r3.behind_fence().is_some());
    r3.hold_apply(true);
    assert!(r3.apply_held());
    assert!(r3.core().apply_paused());

    let mut snap_kv = Kv::new(conf3.clone(), false);
    snap_kv.now.entries.push((5, 2, b"snap5".to_vec()));
    snap_kv.now.applied = Point { index: 5, term: 2 };
    let mut snap_data = Vec::new();
    snap_kv.image(&mut snap_data).unwrap();
    r3.step(Message {
        msg_type: MessageType::MsgSnapshot,
        from: 2,
        to: 1,
        term: 2,
        snapshot: Some(Box::new(Snapshot {
            data: snap_data,
            metadata: Some(SnapshotMetadata {
                conf_state: Some(conf3),
                index: 5,
                term: 2,
            }),
        })),
        ..Message::default()
    })
    .unwrap();
    pump(&mut r3);
    assert_eq!(r3.applied().index, 5);
    assert!(r3.apply_held());
    assert!(
        r3.core().apply_paused(),
        "snapshot install must not call resume_apply while hold_apply(true)"
    );
    r3.hold_apply(false);
    assert!(!r3.core().apply_paused());
}

#[test]
fn a_batch_proposed_as_one_message_is_written_once_and_refused_whole() {
    let mut r = sole(2, Bytes::new(1 << 20), |_| {});
    let last = r.core().raft.log().last_index().unwrap();
    let before = r.writes();
    r.propose_batch(vec![
        (Vec::new(), b"a".to_vec()),
        (Vec::new(), b"b".to_vec()),
        (Vec::new(), b"c".to_vec()),
    ])
    .unwrap();
    assert_eq!(r.core().raft.log().last_index().unwrap(), last + 3);
    pump(&mut r);
    assert_eq!(
        r.writes().readies - before.readies,
        1,
        "one write of the batch"
    );
    let applied: Vec<(u64, Vec<u8>)> = r
        .machine()
        .now
        .entries
        .iter()
        .filter(|(index, _, _)| *index > last)
        .map(|(index, _, data)| (*index, data.clone()))
        .collect();
    assert_eq!(
        applied,
        vec![
            (last + 1, b"a".to_vec()),
            (last + 2, b"b".to_vec()),
            (last + 3, b"c".to_vec()),
        ]
    );
    let past = r.budget_mut().room().unwrap() + usize::try_from(r.charged()).unwrap() + 1;
    assert!(matches!(
        r.propose_batch(vec![
            (Vec::new(), vec![0; past / 2 + 1]),
            (Vec::new(), vec![0; past / 2 + 1]),
        ]),
        Err(ReplicaError::Budget(_))
    ));
    assert_eq!(r.core().raft.log().last_index().unwrap(), last + 3);
    assert!(matches!(
        r.propose_batch(Vec::new()),
        Err(ReplicaError::Refused(hyper_raft::Error::ProposalDropped(
            hyper_raft::Dropped::Empty
        )))
    ));
    assert_eq!(r.core().raft.log().last_index().unwrap(), last + 3);
}

#[test]
fn propose_and_propose_batch_reserve_entry_slots_and_capacities_on_tight_budget() {
    // 10,000 empty payloads still cost `10_000 * size_of::<Entry>()` (~720 KiB) in memory; a
    // tight 64 KiB budget must refuse the batch BEFORE mutating the core.
    let mut r = sole(2, Bytes::new(1 << 16), |_| {});
    let last = r.core().raft.log().last_index().unwrap();
    let charged = r.charged();
    assert!(matches!(
        r.propose_batch(vec![(Vec::new(), Vec::new()); 10_000]),
        Err(ReplicaError::Budget(_))
    ));
    assert_eq!(r.core().raft.log().last_index().unwrap(), last);
    assert!(r.charged() <= charged);
    assert_eq!(r.budget_mut().used(), r.charged());

    // An empty slice with a large preallocated capacity (`Vec::with_capacity`) must reserve by
    // `.len().max(.capacity())`, so single-entry `propose` also enforces the true resident size.
    let charged = r.charged();
    assert!(matches!(
        r.propose(Vec::new(), Vec::with_capacity(1 << 16)),
        Err(ReplicaError::Budget(_))
    ));
    assert_eq!(r.core().raft.log().last_index().unwrap(), last);
    assert_eq!(r.charged(), charged);
}

#[test]
fn replica_reserve_invokes_store_shrink_spares_under_budget_pressure() {
    use std::cell::Cell;
    use std::task::Waker;

    #[derive(Clone)]
    struct ShrinkCountingStore {
        inner: SimStore,
        shrinks: Cell<usize>,
    }

    impl LogStore for ShrinkCountingStore {
        type Hold = <SimStore as LogStore>::Hold;
        fn held(&self) -> Option<&Self::Hold> {
            self.inner.held()
        }
        fn release(&mut self, met: &Self::Hold) {
            self.inner.release(met);
        }
        fn depth(&self) -> usize {
            self.inner.depth()
        }
        fn view(&self) -> Result<StoreView, Fault> {
            self.inner.view()
        }
        fn bounds(&self) -> Result<(Point, u64), StorageError> {
            self.inner.bounds()
        }
        fn term(&self, index: u64) -> Result<u64, StorageError> {
            self.inner.term(index)
        }
        fn entries(
            &self,
            low: u64,
            high: u64,
            max_bytes: u64,
            into: &mut Vec<Entry>,
        ) -> Result<(), StorageError> {
            self.inner.entries(low, high, max_bytes, into)
        }
        fn visit(
            &self,
            low: u64,
            high: u64,
            page: u64,
            visit: &mut dyn FnMut(EntryRef<'_>) -> bool,
        ) -> Result<(), StorageError> {
            self.inner.visit(low, high, page, visit)
        }
        fn proposals(&self, into: &mut Vec<Entry>) -> Result<(), StorageError> {
            self.inner.proposals(into)
        }
        fn released(&self) -> Result<u64, StorageError> {
            self.inner.released()
        }
        fn room(&self) -> bool {
            self.inner.room()
        }
        fn submit(&mut self, write: &Write<'_>, waker: &Waker) -> Result<(), Fault> {
            self.inner.submit(write, waker)
        }
        fn poll(&mut self) -> Option<Result<(), Fault>> {
            self.inner.poll()
        }
        fn write_now(&mut self, write: &Write<'_>) -> Result<(), Fault> {
            self.inner.write_now(write)
        }
        fn keep_after(&mut self, index: u64) {
            self.inner.keep_after(index);
        }
        fn kept_bytes(&self) -> u64 {
            self.inner.kept_bytes()
        }
        fn entries_or_catch_up(
            &self,
            low: u64,
            high: u64,
            max_bytes: u64,
            into: &mut Vec<Entry>,
        ) -> Result<(), StorageError> {
            self.inner.entries_or_catch_up(low, high, max_bytes, into)
        }
        fn catch_up(&mut self, waker: &Waker, lows: &[u64], read: &mut Vec<u64>) -> bool {
            self.inner.catch_up(waker, lows, read)
        }
        fn shrink_spares(&mut self) {
            self.shrinks.set(self.shrinks.get() + 1);
        }
    }

    let s = settings(1, 7);
    let mut r = Replica::open(
        &s,
        ShrinkCountingStore {
            inner: SimStore::new(2),
            shrinks: Cell::new(0),
        },
        Kv::new(voters(&[1]), false),
        Bytes::new(32 << 10),
    )
    .unwrap();
    r.campaign().unwrap();
    let mut out = Output::default();
    for _ in 0..100 {
        out.clear();
        r.drive(now(), waker(), &mut out).unwrap();
        while r.log_mut().inner.make_durable() {}
        if r.is_leader() {
            break;
        }
    }
    assert!(r.is_leader());
    assert!(matches!(
        r.propose(Vec::new(), vec![0u8; (32 << 10) + 1]),
        Err(ReplicaError::Budget(_))
    ));
    assert_eq!(r.log().shrinks.get(), 1);
    assert_eq!(r.budget_mut().used(), r.charged());
}

#[test]
fn replica_recycle_messages_settles_budget_and_trims_under_pressure() {
    let mut r = sole(1, Bytes::new(1 << 18), |_| {});
    r.propose(Vec::new(), vec![0x5a; 4096]).unwrap();
    let mut out = pump(&mut r);
    let msgs = std::mem::take(&mut out.messages);
    r.recycle_messages(msgs);
    assert_eq!(r.budget_mut().used(), r.charged());
    let used_before_trim = r.charged();
    let room = r.budget_mut().room().unwrap();
    // Requesting a proposal near remaining room trims spares and settles cleanly.
    r.propose(Vec::new(), vec![0x3c; room.saturating_sub(128).min(4096)])
        .unwrap();
    assert_eq!(r.budget_mut().used(), r.charged());
    assert!(used_before_trim > 0);
}

#[test]
fn witness_replica_follower_refuses_propose_batch_and_fast() {
    let make = |id: u64, is_witness: bool| -> Sim {
        let mut s = settings(id, id);
        s.core.fast = true;
        s.core.witness = is_witness;
        let mut r = Replica::open(
            &s,
            SimStore::new(4),
            Kv::new(voters(&[1, 2, 3]), false),
            Unbounded,
        )
        .unwrap();
        if !is_witness {
            r.set_peer_witness(3, true).unwrap();
        }
        r
    };
    let mut rs = [make(1, false), make(2, false), make(3, true)];
    rs[0].campaign().unwrap();
    for _ in 0..100 {
        let mut moved = false;
        for i in 0..3 {
            let out = pump(&mut rs[i]);
            for m in out.messages {
                moved = true;
                let to = usize::try_from(m.to).unwrap() - 1;
                let _ = rs[to].step(m);
            }
        }
        if !moved && rs[0].is_leader() && rs[2].leader() == 1 {
            break;
        }
    }
    assert!(rs[0].is_leader());
    assert_eq!(rs[2].leader(), 1);
    assert!(rs[2].is_witness());

    assert_eq!(
        rs[2].propose(Vec::new(), b"x".to_vec()),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    );
    assert_eq!(
        rs[2].propose_batch(vec![(Vec::new(), b"a".to_vec())]),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    );
    assert_eq!(
        rs[2].propose_fast(Vec::new(), b"y".to_vec()),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    );
    assert_eq!(
        rs[2].change(Vec::new(), &ConfChangeV2::default()),
        Err(ReplicaError::Refused(hyper_raft::Error::NotPromotable))
    );
    assert!(pump(&mut rs[2]).messages.is_empty());
}

/// Member 1 of three voters on `store`, which member 2 leads in term 1.
fn led_by_two(store: SimStore, machine: Kv, tune: impl FnOnce(&mut Settings)) -> Sim {
    let mut s = settings(1, 7);
    tune(&mut s);
    let mut r = Replica::open(&s, store, machine, Unbounded).unwrap();
    r.step(beat(0)).unwrap();
    pump(&mut r);
    r
}

/// Member 2's heartbeat to member 1 in term 1, its commit at `commit`.
fn beat(commit: u64) -> Message {
    Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 2,
        to: 1,
        term: 1,
        commit,
        ..Message::default()
    }
}

/// Member 2's append to member 1 in `term`: the entries `first..=last` after one of the term
/// `before`, its leader's commit at the entry before them.
fn appended(term: u64, before: u64, (first, last): (u64, u64)) -> Message {
    Message {
        msg_type: MessageType::MsgAppend,
        from: 2,
        to: 1,
        term,
        index: first - 1,
        log_term: before,
        commit: first - 1,
        entries: (first..=last)
            .map(|index| Entry {
                index,
                term,
                data: format!("{term}/{index}").into_bytes(),
                ..Entry::default()
            })
            .collect(),
        ..Message::default()
    }
}

/// What an append's answer says: its term and index, and what else it is besides a plain disk
/// answer.
type Said = (u64, u64, &'static str);

fn said(messages: &[Message]) -> Vec<Said> {
    let mut all = Vec::new();
    for m in messages {
        if m.msg_type == MessageType::MsgAppendResponse {
            let what = match (m.reject, m.held, m.incarnation) {
                (true, _, _) => "refused",
                (_, true, _) => "held",
                (_, _, 0) => "durable",
                _ => "asks",
            };
            all.push((m.term, m.index, what));
        }
    }
    all
}

/// CP-T1.8 (Amphora's replication.md, "Decision (W47A)"): one flush, one disk answer. Do: 100
/// appends, each in a write of its own and all out at once, then one flush; the same with a refused
/// append among them, with the leader's term moving among them, with memory answered before the disk,
/// and at a member that asks its leader where its log ends on every answer. Expect: one disk answer,
/// the last append's; and each refusal, each term's answer, each memory answer and each question
/// still sent, what is said before a refusal never joined with what is said after it.
#[test]
fn w47a_a_flush_sends_one_disk_answer() {
    let in_one_flush = |r: &mut Sim, appends: &mut dyn Iterator<Item = Message>| {
        let (mut before, mut out) = (Vec::new(), Output::default());
        for append in appends {
            r.step(append).unwrap();
            out.clear();
            r.drive(now(), waker(), &mut out).unwrap();
            before.extend(said(&out.messages));
        }
        while r.log_mut().make_durable() {}
        out.clear();
        r.drive(now(), waker(), &mut out).unwrap();
        (before, said(&out.messages))
    };
    let machine = || Kv::new(voters(&[1, 2, 3]), false);
    let one = |index: u64| appended(1, u64::from(index > 1), (index, index));

    let mut r = led_by_two(SimStore::new(128), machine(), |_| {});
    let (before, after) = in_one_flush(&mut r, &mut (1..=100).map(one));
    assert_eq!(before, [], "a disk answer waits for its write");
    assert_eq!(after, [(1, 100, "durable")]);

    let mut r = led_by_two(SimStore::new(128), machine(), |_| {});
    let hole = appended(1, 1, (1_001, 1_001));
    let (_, after) = in_one_flush(
        &mut r,
        &mut (1..=50).map(one).chain([hole]).chain((51..=100).map(one)),
    );
    let apart = [(1, 50, "durable"), (1, 1_000, "refused"), (1, 100, "durable")];
    assert_eq!(after, apart);

    let mut r = led_by_two(SimStore::new(128), machine(), |_| {});
    let next = |index: u64| appended(2, 1 + u64::from(index > 51), (index, index));
    let (_, after) = in_one_flush(&mut r, &mut (1..=50).map(one).chain((51..=100).map(next)));
    assert_eq!(after, [(1, 50, "durable"), (2, 100, "durable")]);

    let fated = |incarnation: u64| {
        move |s: &mut Settings| {
            s.core.incarnation = incarnation;
            s.core.fates = Some(Fates {
                of: vec![(1, 10), (2, 20), (3, 30)],
                spanning: 2,
            });
        }
    };
    let mut r = led_by_two(SimStore::new(128), machine(), fated(1));
    // One at a time, each flushed, until a durable promise lets it answer for what comes next.
    for index in 1..=8 {
        r.step(one(index)).unwrap();
        pump(&mut r);
    }
    let (before, after) = in_one_flush(&mut r, &mut (9..=108).map(one));
    assert!(!before.is_empty(), "no append was answered from memory");
    assert!(before.iter().all(|(_, _, what)| *what == "held"), "{before:?}");
    let (kept, joined): (Vec<Said>, Vec<Said>) =
        after.into_iter().partition(|(_, _, what)| *what == "held");
    assert_eq!(joined, [(1, 108, "durable")], "beside {kept:?}");

    // It stops with its promise past its log, so it opens marked through it.
    let disk = r.log_mut().disk.clone();
    assert!(disk.hard.held_index > disk.last(), "{:?}", disk.hard);
    let machine = r.machine().crashed();
    let mut r = led_by_two(SimStore::from_disk(disk, 128), machine, fated(2));
    let (_, after) = in_one_flush(&mut r, &mut (109..=118).map(one));
    let asks: Vec<Said> = (109..=118).map(|index| (1, index, "asks")).collect();
    assert_eq!(after, asks);
}

/// CP-T1.8 (Amphora's replication.md, "Decision (W47A)"): an apply always moves, and stopping it
/// costs no more than the entries it did apply. Do: a follower with 4,096 entries committed and
/// durable, whose owner has a message waiting before every entry. Expect: each drive applies one and
/// asks to be driven again while any is left; all are applied, in order; and the walks read no more
/// than a batch of 64 a drive, where reading all that waits each time reads 8 million.
#[test]
fn w47a_an_apply_always_moves() {
    const ENTRIES: u64 = 4_096;
    let mut r = led_by_two(
        SimStore::new(2),
        Kv::new(voters(&[1, 2, 3]), false),
        |s| s.core.max_committed_size_per_ready = 1 << 30,
    );
    r.step(appended(1, 0, (1, ENTRIES))).unwrap();
    pump(&mut r);
    assert_eq!(r.log_mut().disk.last(), ENTRIES);
    assert_eq!(r.applied().index, 0, "nothing is committed yet");
    r.step(beat(ENTRIES)).unwrap();
    r.log_mut().walked.set(0);
    let mut answered = Vec::new();
    for applied in 1..=ENTRIES {
        let mut out = Output::default();
        r.replicate(now(), waker(), &mut out).unwrap();
        let driven = r.apply(waker(), &mut out, &mut || true).unwrap();
        assert_eq!(r.applied().index, applied, "a drive applies one entry");
        assert_eq!(r.behind_fence(), None, "a stopped apply waits for no fence");
        assert!(driven.more || applied == ENTRIES, "what is left is due now");
        answered.extend(out.answers);
        while r.log_mut().make_durable() {}
    }
    assert!(answered.iter().map(|(index, _)| *index).eq(1..=ENTRIES));
    let walked = r.log_mut().walked.get();
    assert!(walked <= 64 * ENTRIES, "{walked} entries read to apply {ENTRIES}");
}

/// The log three voters made of plain entries, entries a member acts on at its start, and changes of
/// configuration.
fn mixed_log() -> Vec<Entry> {
    let mut rs = trio();
    rs[0].campaign().unwrap();
    carry(&mut rs);
    for i in 0..96u32 {
        let done = match i % 16 {
            5 => rs[0].propose(Vec::new(), format!("fence:{i}").into_bytes()).map(drop),
            11 => rs[0]
                .change(Vec::new(), &change(ConfChangeType::AddLearnerNode, 3))
                .map(drop),
            13 => rs[0]
                .change(Vec::new(), &change(ConfChangeType::AddNode, 3))
                .map(drop),
            _ => rs[0].propose(Vec::new(), format!("{i}").into_bytes()).map(drop),
        };
        done.unwrap();
        carry(&mut rs);
    }
    rs[0].log_mut().disk.entries.clone()
}

/// What member 2 answered and holds once it was sent all of `log` by member 1, its owner stopping
/// its applies `stops` times in a hundred it is asked; the member stopped once `cut` of its writes
/// were durable, and opened again on what they and its state machine left. With them, the writes made
/// durable and the applies stopped short.
fn followed(
    log: &[Entry],
    seed: u64,
    stops: u64,
    cut: Option<u64>,
) -> (Vec<(u64, Vec<u8>)>, KvState, u64, u64) {
    let mut s = settings(2, 7);
    s.core.max_committed_size_per_ready = 1 << 30;
    let (last, term) = log.last().map(|e| (e.index, e.term)).unwrap();
    let from_leader = |msg_type, index: u64, commit, entries| Message {
        msg_type,
        from: 1,
        to: 2,
        term,
        index,
        log_term: index.checked_sub(1).map_or(0, |at| log[at as usize].term),
        commit,
        entries,
        ..Message::default()
    };
    let machine = Kv::new(voters(&[1, 2, 3]), false);
    let mut r: Sim = Replica::open(&s, SimStore::new(3), machine, Unbounded).unwrap();
    let (mut script, mut asked) = (Seeded(seed), Seeded(!seed));
    let (mut answered, mut sent, mut durable, mut short) = (Vec::new(), 0u64, 0u64, 0u64);
    for _ in 0..100_000 {
        if sent < last && script.chance(40) {
            let end = (sent + 1 + script.below(12)).min(last);
            let entries = log[sent as usize..end as usize].to_vec();
            r.step(from_leader(MessageType::MsgAppend, sent, sent, entries))
                .unwrap();
            sent = end;
        } else if sent == last {
            r.step(Message {
                log_term: 0,
                index: 0,
                ..from_leader(MessageType::MsgHeartbeat, 0, last, Vec::new())
            })
            .unwrap();
        }
        let mut out = Output::default();
        r.replicate(now(), waker(), &mut out).unwrap();
        let mut stopped = false;
        let mut stop = || {
            stopped = asked.chance(stops);
            stopped
        };
        r.apply(waker(), &mut out, &mut stop).unwrap();
        short += u64::from(stopped);
        answered.append(&mut out.answers);
        if script.chance(10) {
            r.machine_mut().persist().unwrap();
        }
        if script.chance(60) && r.log_mut().make_durable() {
            durable += 1;
            if cut == Some(durable) {
                let (disk, machine) = (r.log_mut().disk.clone(), r.machine().crashed());
                r = Replica::open(&s, SimStore::from_disk(disk, 3), machine, Unbounded).unwrap();
                sent = r.core().raft.log().last_index().unwrap();
                let kept = r.machine().durable().index;
                answered.retain(|(index, _): &(u64, Vec<u8>)| *index <= kept);
            }
        }
        if r.applied().index == last {
            return (answered, r.machine().now.clone(), durable, short);
        }
    }
    panic!("member 2 applied through {} of {last}", r.applied().index);
}

/// CP-T1.8 (Amphora's replication.md, "Decision (W47A)"): an apply stopped anywhere is the same
/// apply. Do: a follower sent a log of plain entries, entries acted on at start and changes of
/// configuration, on 16 seeded schedules of appends, flushes and stops; then the member stopped after
/// each of its writes and opened again. Expect: every entry answered once, in the log's order, and the
/// state the log makes, whatever the stops and wherever it stopped.
#[test]
fn w47a_an_interrupted_apply_is_the_same_apply() {
    let log = mixed_log();
    let answers: Vec<(u64, Vec<u8>)> = log
        .iter()
        .filter(|e| e.entry_type == EntryType::EntryNormal)
        .map(|e| (e.index, e.data.clone()))
        .collect();
    assert!(answers.len() < log.len(), "the log changes no configuration");
    let (mut short, mut cuts) = (0, 0);
    for seed in 0..16 {
        let (whole, state, writes, never) = followed(&log, seed, 0, None);
        assert_eq!((&whole, never), (&answers, 0), "seed {seed}");
        for stops in [30, 100] {
            for cut in std::iter::once(None).chain((1..=writes).map(Some)) {
                let (answered, reached, _, stopped) = followed(&log, seed, stops, cut);
                assert_eq!(answered, answers, "seed {seed}, {stops}%, cut {cut:?}");
                assert_eq!(reached, state, "seed {seed}, {stops}%, cut {cut:?}");
                short += stopped;
                cuts += u64::from(cut.is_some());
            }
        }
    }
    assert!(short > 1_000 && cuts > 100, "{short} stops, {cuts} cuts");
}
