//! What the core refuses, and the bounds it keeps. What it does in a group
//! is tested against `raft-rs` and under schedules (`tests/`).
use crate::{
    Config, Error, Limits, RawNode, StateRole, StorageError,
    log::tests::{Memory, entry, snapshot},
    node::Ready,
    proto::{
        self, ConfChangeSingle, ConfChangeV2, Entry, EntryType, HardState, Message, MessageType,
        Snapshot,
    },
};

/// What these tests state of each member (`Limits::derive`): a message of twice the bytes their
/// appends carry (`max_size_per_msg`, a MiB), groups of at most five members, as the largest here
/// has, queues of four such messages each, and one write out at a time.
fn limits() -> Limits {
    Limits::derive(crate::Stated {
        message: 2 << 20,
        members: 5,
        memory: 8 << 20,
        depth: 1,
    })
    .unwrap()
}
fn config(id: u64) -> Config {
    Config {
        election_tick: 10,
        heartbeat_tick: 2,
        check_quorum: true,
        pre_vote: true,
        max_size_per_msg: 1 << 20,
        ..Config::new(id, limits())
    }
}
/// Persists and applies what there is, and gives the messages.
fn drain(node: &mut RawNode<Memory>) -> Vec<Message> {
    let mut messages = Vec::new();
    while node.has_ready() {
        let mut ready: Ready = node.ready().unwrap();
        if let Some(snapshot) = ready.snapshot() {
            let snapshot = snapshot.clone();
            node.store_mut().install(snapshot);
        }
        let entries = ready.entries().to_vec();
        node.store_mut().append(&entries);
        if let Some(hard) = ready.hard_state() {
            let hard = *hard;
            node.store_mut().hard_state = hard;
        }
        messages.extend(ready.take_held_messages());
        messages.extend(ready.take_messages());
        messages.extend(ready.take_persisted_messages());
        let mut applied = ready.committed_entries().last().map(|entry| entry.index);
        let mut light = node.advance_append(ready).unwrap();
        messages.extend(light.take_messages());
        applied = light
            .committed_entries()
            .last()
            .map(|entry| entry.index)
            .or(applied);
        if let Some(applied) = applied {
            node.advance_apply_to(applied).unwrap();
        }
    }
    messages
}
fn answer(kind: MessageType, from: u64, to: u64, term: u64) -> Message {
    Message {
        msg_type: kind,
        from,
        to,
        term,
        ..Message::default()
    }
}
/// Member 1 of three, elected with the vote of member 2.
fn leader_with(config: Config) -> RawNode<Memory> {
    let mut node = RawNode::new(&config, Memory::with_voters(&[1, 2, 3])).unwrap();
    node.campaign().unwrap();
    let asked = drain(&mut node);
    assert!(asked.iter().all(|message| {
        message.msg_type == MessageType::MsgRequestPreVote && message.term == 1
    }));
    node.step(answer(MessageType::MsgRequestPreVoteResponse, 2, 1, 1))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Candidate);
    drain(&mut node);
    node.step(answer(MessageType::MsgRequestVoteResponse, 2, 1, 1))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Leader);
    drain(&mut node);
    node
}
fn leader() -> RawNode<Memory> {
    leader_with(config(1))
}
fn follower() -> RawNode<Memory> {
    follower_with(config(2))
}
fn follower_with(config: Config) -> RawNode<Memory> {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.append(&[entry(1, 1), entry(2, 1), entry(3, 1)]);
    store.hard_state = HardState {
        term: 1,
        vote: 1,
        commit: 2,
        held_index: 0,
        held_term: 0,
    };
    RawNode::new(&config, store).unwrap()
}
fn unchanged(node: &RawNode<Memory>, hard: &HardState, last: u64) {
    assert_eq!(&node.raft.hard_state(), hard);
    assert_eq!(node.raft.log().last_index().unwrap(), last);
    assert!(node.raft.messages().is_empty());
}

#[test]
fn settings_that_cannot_hold_are_refused() {
    for (change, _why) in [
        (
            Box::new(|config: &mut Config| config.id = 0) as Box<dyn Fn(&mut Config)>,
            "identity",
        ),
        (Box::new(|config| config.heartbeat_tick = 0), "heartbeat"),
        (Box::new(|config| config.election_tick = 2), "election"),
        (Box::new(|config| config.max_inflight_msgs = 0), "window"),
        (Box::new(|config| config.max_inflight_bytes = 0), "bytes"),
        (
            Box::new(|config| config.max_uncommitted_size = 1),
            "uncommitted",
        ),
        (Box::new(|config| config.limits.pending_reads = 0), "reads"),
    ] {
        let mut config = config(1);
        change(&mut config);
        assert!(matches!(
            RawNode::new(&config, Memory::with_voters(&[1])),
            Err(Error::Settings(_))
        ));
    }
    // What storage holds must add up.
    let mut store = Memory::with_voters(&[1]);
    store.hard_state.commit = 5;
    assert!(matches!(
        RawNode::new(&config(1), store),
        Err(Error::Invariant(_))
    ));
    assert!(matches!(
        RawNode::new(&config(1), Memory::with_voters(&[])),
        Err(Error::Configuration(_))
    ));
}

#[test]
fn what_a_peer_may_not_say_is_refused_and_changes_nothing() {
    let mut node = follower();
    let hard = node.raft.hard_state();
    // A commit the log does not reach.
    let mut heartbeat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    heartbeat.commit = 9;
    assert_eq!(
        node.step(heartbeat),
        Err(Error::Violation("a commit beyond the log"))
    );
    unchanged(&node, &hard, 3);
    // What would replace a committed entry follows an index behind the
    // commit: it is out of date, and answered with the commit.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 1;
    append.log_term = 1;
    append.entries = vec![entry(2, 9)];
    node.step(append).unwrap();
    let answered = drain(&mut node);
    assert_eq!(answered.len(), 1);
    assert_eq!((answered[0].index, answered[0].reject), (2, false));
    assert_eq!(crate::raft::held(&node.raft), vec![(1, 1), (2, 1), (3, 1)]);
    unchanged(&node, &hard, 3);
    // A snapshot that names no configuration, and one that names none
    // that can be.
    for conf in [None, Some(vec![])] {
        let mut sent = answer(MessageType::MsgSnapshot, 1, 2, 1);
        let mut stated: Snapshot = snapshot(7, 1, &[]);
        if let Some(metadata) = stated.metadata.as_mut() {
            metadata.conf_state = conf.map(|voters| proto::ConfState {
                voters,
                ..Default::default()
            });
        }
        sent.snapshot = Some(Box::new(stated));
        assert!(matches!(node.step(sent), Err(Error::Violation(_))));
        unchanged(&node, &hard, 3);
    }
    // What cannot be counted.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = u64::MAX;
    assert!(matches!(node.step(append), Err(Error::Violation(_))));
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.entries = vec![entry(u64::MAX, 1)];
    assert!(matches!(node.step(append), Err(Error::Violation(_))));
    unchanged(&node, &hard, 3);
    // The member goes on.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.commit = 3;
    append.entries = vec![entry(4, 1)];
    node.step(append).unwrap();
    assert_eq!(node.raft.log().committed(), 3);
    assert_eq!(node.raft.log().last_index().unwrap(), 4);
}

/// An append behind the commit that runs past it is taken past the commit:
/// what it carries at or below the commit is committed, and what it carries
/// after is new to the member. Answered with the commit and dropped whole, an
/// append that a path held back past its leader's patience lost its new
/// entries with it, and every append the leader had sent behind it was refused
/// for the hole (focal's fleet: one append of 33 entries held 700 ms, 27
/// refused behind it). One that adds nothing past the commit, or that names
/// another entry at the commit, is answered with the commit as before.
#[test]
fn an_append_behind_the_commit_is_taken_past_it() {
    // Entries 1 to 3 of term 1, the commit at 2.
    let mut node = follower();
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 1;
    append.log_term = 1;
    append.commit = 3;
    append.entries = vec![entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1)];
    node.step(append).unwrap();
    let answered = drain(&mut node);
    assert_eq!(answered.len(), 1);
    assert_eq!((answered[0].index, answered[0].reject), (5, false));
    assert_eq!(
        crate::raft::held(&node.raft),
        vec![(1, 1), (2, 1), (3, 1), (4, 1), (5, 1)]
    );
    assert_eq!(node.raft.log().committed(), 3);
    // Nothing past the commit: answered with it, and nothing changes.
    let hard = node.raft.hard_state();
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 1;
    append.log_term = 1;
    append.entries = vec![entry(2, 1), entry(3, 1)];
    node.step(append).unwrap();
    let answered = drain(&mut node);
    assert_eq!(answered.len(), 1);
    assert_eq!((answered[0].index, answered[0].reject), (3, false));
    unchanged(&node, &hard, 5);
    // Another entry named at the commit: answered with it, and nothing
    // changes.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 1;
    append.log_term = 1;
    append.entries = vec![
        entry(2, 9),
        entry(3, 9),
        entry(4, 9),
        entry(5, 9),
        entry(6, 9),
    ];
    node.step(append).unwrap();
    let answered = drain(&mut node);
    assert_eq!(answered.len(), 1);
    assert_eq!((answered[0].index, answered[0].reject), (3, false));
    unchanged(&node, &hard, 5);
    assert_eq!(
        crate::raft::held(&node.raft),
        vec![(1, 1), (2, 1), (3, 1), (4, 1), (5, 1)]
    );
}

#[test]
fn what_is_not_of_the_network_is_refused() {
    let mut node = leader();
    for kind in [
        MessageType::MsgHup,
        MessageType::MsgBeat,
        MessageType::MsgUnreachable,
        MessageType::MsgSnapStatus,
        MessageType::MsgCheckQuorum,
    ] {
        assert_eq!(
            node.step(answer(kind, 2, 1, 0)),
            Err(Error::StepLocalMessage)
        );
    }
    for kind in [
        MessageType::MsgAppendResponse,
        MessageType::MsgHeartbeatResponse,
        MessageType::MsgRequestVoteResponse,
        MessageType::MsgRequestPreVoteResponse,
    ] {
        assert_eq!(
            node.step(answer(kind, 9, 1, 1)),
            Err(Error::StepPeerNotFound)
        );
    }
    assert_eq!(node.raft.state(), StateRole::Leader);
}

#[test]
fn only_a_voter_campaigns() {
    let mut store = Memory::with_voters(&[1, 2]);
    store.configuration.learners = vec![3];
    let mut learner = RawNode::new(&config(3), store).unwrap();
    assert_eq!(learner.campaign(), Err(Error::NotPromotable));
    let mut stranger = RawNode::new(&config(4), Memory::with_voters(&[1, 2])).unwrap();
    assert_eq!(stranger.campaign(), Err(Error::NotPromotable));
    for node in [&mut learner, &mut stranger] {
        for _ in 0..100 {
            node.tick().unwrap();
        }
        // Told by a leader to campaign, it does not either, and says why.
        let id = node.raft.id();
        assert_eq!(
            node.step(answer(MessageType::MsgTimeoutNow, 1, id, 1)),
            Err(Error::NotPromotable)
        );
        assert_eq!(node.raft.state(), StateRole::Follower);
        assert!(drain(node).is_empty());
    }
}

/// Every bound is derived from what the member's owner states (`Limits::derive`, mantle note 32
/// §3.8): a message of the stated bytes holds as many entries as the bound says and not one more;
/// a member holds proposals that its vote carries in one such message; each queue holds what the
/// memory holds of its least element; and the members and the writes out are as stated. A
/// statement that admits nothing is refused, deriving or at open.
#[test]
fn every_bound_is_derived_from_what_the_owner_states() {
    use crate::wire::{ENTRY_FIXED_BYTES, MESSAGE_RECORD_FIXED_BYTES, Record};
    let stated = crate::Stated {
        message: 64 << 10,
        members: 5,
        memory: 1 << 20,
        depth: 3,
    };
    let limits = Limits::derive(stated).unwrap();
    // A message of as many entries as the bound, each its fixed bytes alone, is no more than the
    // stated bytes; one more entry passes them.
    let mut append = proto::message(2, MessageType::MsgAppend);
    append.entries = vec![Entry::default(); limits.entries_per_message];
    assert!(append.encoded_len() <= stated.message);
    append.entries.push(Entry::default());
    assert!(append.encoded_len() > stated.message);
    // What a member holds approved by itself, as much as it may, its vote carries in one message.
    let mut held = crate::fast::Proposals::new(limits.proposals, limits.proposal_bytes);
    let mut index = 0;
    // Held until it holds no more: refused for room, never for a place taken.
    while held
        .hold(
            Entry {
                index: index + 1,
                term: 1,
                data: vec![1],
                ..Entry::default()
            },
            true,
            true,
        )
        .is_ok_and(|took| took)
    {
        index += 1;
    }
    assert!(index > 0 && held.len() <= limits.proposals);
    let mut vote = proto::message(2, MessageType::MsgRequestVoteResponse);
    crate::log::copy_entries_of(held.iter(), &mut vote.entries).unwrap();
    assert!(vote.encoded_len() <= stated.message);
    assert_eq!(limits.fast_window, limits.proposals as u64);
    assert_eq!(limits.vote_bytes, stated.members * limits.proposal_bytes);
    assert_eq!(
        limits.proposal_bytes,
        stated.message - MESSAGE_RECORD_FIXED_BYTES
    );
    // Each queue: the memory over its least element.
    assert_eq!(
        limits.unstable_entries,
        stated.memory / std::mem::size_of::<Entry>()
    );
    assert_eq!(
        limits.pending_messages,
        stated.memory / proto::MESSAGE_ALLOWANCE
    );
    assert_eq!(
        limits.pending_reads,
        stated.memory / std::mem::size_of::<crate::read::PendingRead>()
    );
    assert_eq!((limits.readies_in_flight, limits.members), (3, 5));
    // A message that carries no entry derives nothing.
    let none = crate::Stated {
        message: MESSAGE_RECORD_FIXED_BYTES + ENTRY_FIXED_BYTES - 1,
        ..stated
    };
    assert!(matches!(Limits::derive(none), Err(Error::Settings(_))));
    // Memory that holds fewer entries than a message carries, and a group of no member, are
    // refused at open.
    for refused in [
        crate::Stated {
            memory: 64 << 10,
            ..stated
        },
        crate::Stated {
            members: 0,
            ..stated
        },
    ] {
        let config = Config::new(1, Limits::derive(refused).unwrap());
        assert!(matches!(
            RawNode::new(&config, Memory::with_voters(&[1])),
            Err(Error::Settings(_))
        ));
    }
}

/// A leader proposes no change past the members its group's configuration may name
/// (`Limits::members`): the entry keeps its place and states nothing, as a second change does
/// while one waits, and the group goes on as it was; within the bound the change is made.
#[test]
fn a_leader_proposes_no_change_past_the_members_a_configuration_names() {
    use crate::wire::Record;
    for (members, made) in [(3, false), (4, true)] {
        let mut node = leader_with(Config {
            limits: Limits {
                members,
                ..limits()
            },
            ..config(1)
        });
        node.propose_conf_change(
            vec![],
            &single(crate::proto::ConfChangeType::AddLearnerNode, 4),
        )
        .unwrap();
        drain(&mut node);
        let last = node.raft.log().last_index().unwrap();
        let entry = node
            .raft
            .log()
            .entries(last, u64::MAX, 1)
            .unwrap()
            .remove(0);
        let changes = entry.entry_type != EntryType::EntryNormal;
        assert_eq!(changes, made, "members {members}: {entry:?}");
        // The voters commit it; the configuration is as it was, or holds the learner.
        let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
        append.index = last;
        node.step(append).unwrap();
        drain(&mut node);
        assert_eq!(node.raft.log().committed(), last);
        if made {
            let change = ConfChangeV2::decode(&entry.data).unwrap();
            node.apply_conf_change(&change).unwrap();
        }
        assert_eq!(node.raft.tracker().len(), 3 + usize::from(made));
    }
}

#[test]
fn what_waits_to_be_taken_has_a_bound() {
    let mut node = leader_with(Config {
        limits: Limits {
            pending_messages: 6,
            ..limits()
        },
        ..config(1)
    });
    // Nothing is taken: each heartbeat adds two messages.
    let mut pinged = 0;
    while node.ping().is_ok() {
        pinged += 1;
        assert!(pinged < 100, "messages wait without bound");
        if node.raft.messages().len() >= 6 {
            break;
        }
    }
    assert_eq!(
        node.propose(vec![], b"more".to_vec()),
        Err(Error::Capacity("messages that wait to be taken"))
    );
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    assert!(matches!(node.step(append), Err(Error::Capacity(_))));
    let held = node.raft.resident_bytes();
    assert!(!drain(&mut node).is_empty());
    assert!(node.raft.resident_bytes() < held);
    node.propose(vec![], b"more".to_vec()).unwrap();
}

#[test]
fn reads_that_wait_have_a_bound() {
    let mut node = leader_with(Config {
        limits: Limits {
            pending_reads: 3,
            ..limits()
        },
        ..config(1)
    });
    // A read asked before the leader committed in its term waits for that commit (it was
    // dropped), and counts against the bound as it waits.
    node.read_index(b"early".to_vec()).unwrap();
    assert_eq!(node.raft.deferred_read_count(), 1);
    assert_eq!(node.raft.pending_read_count(), 0);
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    node.step(append).unwrap();
    // Released at the commit, it waits for its quorum.
    assert_eq!(node.raft.deferred_read_count(), 0);
    assert_eq!(node.raft.pending_read_count(), 1);
    drain(&mut node);
    for read in 0..2u8 {
        node.read_index(vec![read]).unwrap();
    }
    assert!(matches!(node.read_index(vec![9]), Err(Error::Capacity(_))));
    assert_eq!(node.raft.pending_read_count(), 3);
    drain(&mut node);
    // One answer confirms every read asked before it.
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    heartbeat.context = round_answer(&[0], 2);
    node.step(heartbeat).unwrap();
    assert_eq!(node.raft.pending_read_count(), 1);
    assert_eq!(node.raft.ready_read_count(), 2);
    // What is confirmed and not taken counts.
    node.read_index(vec![7]).unwrap_err();
    let ready = node.ready().unwrap();
    assert_eq!(
        ready
            .read_states()
            .iter()
            .map(|read| (read.index, read.request_ctx.clone()))
            .collect::<Vec<_>>(),
        vec![(1, b"early".to_vec()), (1, vec![0])]
    );
    node.advance(ready).unwrap();
    node.read_index(vec![7]).unwrap();
}

/// A read asked of a leader that has not committed an entry of its term waits for that commit
/// (the thesis's §6.4 step 1; etcd's `pendingReadIndexMessages`), where it was dropped and its
/// owner left to its deadline: once the term's first entry commits, the read leaves in a round
/// and is answered as any other.
#[test]
fn a_new_leaders_read_waits_for_its_terms_first_commit() {
    let mut node = leader();
    node.read_index(b"early".to_vec()).unwrap();
    assert_eq!(node.raft.deferred_read_count(), 1);
    assert_eq!(node.raft.pending_read_count(), 0);
    assert!(rounds(&drain(&mut node)).is_empty());
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    node.step(append).unwrap();
    assert_eq!(node.raft.deferred_read_count(), 0);
    assert_eq!(
        rounds(&drain(&mut node)),
        vec![(2, b"early".to_vec()), (3, b"early".to_vec())]
    );
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    heartbeat.context = round_answer(b"early", 1);
    node.step(heartbeat).unwrap();
    assert_eq!(confirmed(&mut node), vec![b"early".to_vec()]);
}

/// A read a follower forwards to a leader that has not committed in its term waits as a local
/// one does, and its asker is answered once the term's first entry commits.
#[test]
fn a_read_a_follower_forwards_waits_for_the_leaders_first_commit() {
    let mut node = leader();
    let mut asked = answer(MessageType::MsgReadIndex, 2, 1, 1);
    asked.entries = vec![Entry {
        data: b"forwarded".to_vec(),
        ..Entry::default()
    }];
    node.step(asked).unwrap();
    assert_eq!(node.raft.deferred_read_count(), 1);
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    node.step(append).unwrap();
    assert_eq!(
        rounds(&drain(&mut node)),
        vec![(2, b"forwarded".to_vec()), (3, b"forwarded".to_vec())]
    );
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 3, 1, 1);
    heartbeat.context = round_answer(b"forwarded", 1);
    node.step(heartbeat).unwrap();
    let answers: Vec<(u64, u64, Vec<u8>)> = drain(&mut node)
        .into_iter()
        .filter(|message| message.msg_type == MessageType::MsgReadIndexResp)
        .map(|message| {
            (
                message.to,
                message.index,
                message
                    .entries
                    .first()
                    .map(|entry| entry.data.clone())
                    .unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(answers, vec![(2, 1, b"forwarded".to_vec())]);
}

/// Reads that wait for the term's first commit count against the bound of reads, and one past it
/// is refused.
#[test]
fn reads_that_wait_for_the_first_commit_count_against_the_bound() {
    let mut node = leader_with(Config {
        limits: Limits {
            pending_reads: 2,
            ..limits()
        },
        ..config(1)
    });
    node.read_index(vec![0]).unwrap();
    node.read_index(vec![1]).unwrap();
    assert!(matches!(node.read_index(vec![2]), Err(Error::Capacity(_))));
    assert_eq!(node.raft.deferred_read_count(), 2);
}

/// A leader deposed before its term's first commit lets the reads that waited for it go: they
/// were its term's, and their owner sees the term change.
#[test]
fn a_leader_deposed_before_its_first_commit_lets_its_waiting_reads_go() {
    let mut node = leader();
    node.read_index(b"early".to_vec()).unwrap();
    assert_eq!(node.raft.deferred_read_count(), 1);
    node.step(answer(MessageType::MsgHeartbeat, 2, 1, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.raft.deferred_read_count(), 0);
    assert!(rounds(&drain(&mut node)).is_empty());
}

/// A read asked of a member with no leader to ask is refused, where an `Ok` left its owner to a
/// deadline: a follower that heard no leader, and a candidate. One a peer forwarded is dropped,
/// and that peer's owner answers its own.
#[test]
fn a_read_with_no_leader_to_ask_is_refused() {
    let mut node = follower();
    assert!(matches!(
        node.read_index(b"nowhere".to_vec()),
        Err(Error::ReadDropped)
    ));
    let mut forwarded = answer(MessageType::MsgReadIndex, 3, 2, 1);
    forwarded.entries = vec![Entry {
        data: b"forwarded".to_vec(),
        ..Entry::default()
    }];
    node.step(forwarded).unwrap();
    assert!(drain(&mut node).is_empty());
    node.campaign().unwrap();
    assert_ne!(node.raft.state(), StateRole::Follower);
    assert!(matches!(
        node.read_index(b"nowhere".to_vec()),
        Err(Error::ReadDropped)
    ));
}

/// A read, or a read's answer, without its one context contradicts what a read is, and is
/// refused.
#[test]
fn a_read_without_its_context_is_refused() {
    let mut node = reading_leader();
    assert!(matches!(
        node.step(answer(MessageType::MsgReadIndex, 2, 1, 1)),
        Err(Error::Violation(_))
    ));
    assert_eq!(node.raft.pending_read_count(), 0);
    let mut node = follower();
    assert!(matches!(
        node.step(answer(MessageType::MsgReadIndexResp, 1, 2, 1)),
        Err(Error::Violation(_))
    ));
    assert_eq!(node.raft.ready_read_count(), 0);
}

/// A leader of three that committed in its term: it answers reads.
fn reading_leader() -> RawNode<Memory> {
    committed_leader(config(1))
}
fn committed_leader(config: Config) -> RawNode<Memory> {
    let mut node = leader_with(config);
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    node.step(append).unwrap();
    drain(&mut node);
    node
}
/// The rounds in `messages`: to whom each heartbeat went, and the read it asks for (a round's
/// heartbeat carries the last read's context and the round's number, `ReadOnly::round_context`).
fn rounds(messages: &[Message]) -> Vec<(u64, Vec<u8>)> {
    messages
        .iter()
        .filter(|message| message.msg_type == MessageType::MsgHeartbeat)
        .map(|message| {
            let read = crate::read::ReadOnly::of_round(&message.context)
                .map_or_else(Vec::new, |(context, _)| context.to_vec());
            (message.to, read)
        })
        .collect()
}
/// What an answer to round `round`, which asked for the read `context`, carries back.
fn round_answer(context: &[u8], round: u64) -> Vec<u8> {
    crate::read::ReadOnly::round_context(context, round).unwrap()
}
fn confirmed(node: &mut RawNode<Memory>) -> Vec<Vec<u8>> {
    let mut ready = node.ready().unwrap();
    let reads = ready
        .take_read_states()
        .into_iter()
        .map(|read| read.request_ctx)
        .collect();
    node.advance(ready).unwrap();
    reads
}

/// Twenty reads asked before the member is next asked what there is to do
/// leave in one round — a heartbeat to each of the two other members, with
/// the context of the last — and one member's answer to it confirms all
/// twenty. A round for each was forty heartbeats, of which the answers to
/// the last two did the same.
#[test]
fn reads_asked_together_leave_in_one_round_and_one_answer_confirms_them() {
    let mut node = reading_leader();
    for read in 0..20u8 {
        node.read_index(vec![read]).unwrap();
        // Nothing is sent as a read is asked.
        assert!(node.raft.messages().is_empty());
    }
    assert!(node.has_ready());
    assert_eq!(
        rounds(&drain(&mut node)),
        vec![(2, vec![19]), (3, vec![19])]
    );
    // The round is out: there is nothing more to do for the reads.
    assert!(!node.has_ready());
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    heartbeat.context = round_answer(&[19], 1);
    node.step(heartbeat).unwrap();
    assert_eq!(node.raft.pending_read_count(), 0);
    assert_eq!(
        confirmed(&mut node),
        (0..20u8).map(|read| vec![read]).collect::<Vec<_>>()
    );
    // A read asked alone leaves with the next `Ready`, and no later.
    node.read_index(b"alone".to_vec()).unwrap();
    assert_eq!(
        rounds(&drain(&mut node)),
        vec![(2, b"alone".to_vec()), (3, b"alone".to_vec())]
    );
}

/// A read asked after a round was sent is not confirmed by that round: the
/// heartbeats left before the read was asked, and say nothing of who led
/// when it was. It is asked for by the next round, which leaves with the
/// `Ready` that follows.
#[test]
fn a_read_asked_after_a_round_left_is_asked_for_by_the_next() {
    let mut node = reading_leader();
    node.read_index(b"first".to_vec()).unwrap();
    assert_eq!(rounds(&drain(&mut node)).len(), 2);
    node.read_index(b"second".to_vec()).unwrap();
    node.read_index(b"third".to_vec()).unwrap();
    // The answer to the first round arrives before the next round left.
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    heartbeat.context = round_answer(b"first", 1);
    node.step(heartbeat).unwrap();
    assert_eq!(node.raft.pending_read_count(), 2);
    let mut ready = node.ready().unwrap();
    assert_eq!(
        ready
            .take_read_states()
            .into_iter()
            .map(|read| read.request_ctx)
            .collect::<Vec<_>>(),
        vec![b"first".to_vec()]
    );
    // The same `Ready` carries one round for the two asked since.
    assert_eq!(
        rounds(&ready.take_messages()),
        vec![(2, b"third".to_vec()), (3, b"third".to_vec())]
    );
    node.advance(ready).unwrap();
    assert!(!node.has_ready());
    // A late answer to the first round confirms nothing more.
    let mut late = answer(MessageType::MsgHeartbeatResponse, 3, 1, 1);
    late.context = round_answer(b"first", 1);
    node.step(late).unwrap();
    assert_eq!(node.raft.pending_read_count(), 2);
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 3, 1, 1);
    heartbeat.context = round_answer(b"third", 2);
    node.step(heartbeat).unwrap();
    assert_eq!(
        confirmed(&mut node),
        vec![b"second".to_vec(), b"third".to_vec()]
    );
}

/// An answer to a round names the round, not only the read it asked for: an asker may ask a read
/// again under the context an earlier round carried, and a late or repeated answer to that round
/// then named a read asked after it was sent. It confirmed every read before it in the queue, all
/// asked after the round left (hyper-check's swarm, group seed 4,521: a deposed leader answered a
/// read 172 entries below the commit when it was asked).
#[test]
fn a_late_answer_to_a_round_confirms_no_read_asked_after_it_under_the_same_context() {
    let mut node = reading_leader();
    node.read_index(b"again".to_vec()).unwrap();
    assert_eq!(rounds(&drain(&mut node)).len(), 2);
    // Member 3's answer confirms it; member 2's is held back.
    let mut answer3 = answer(MessageType::MsgHeartbeatResponse, 3, 1, 1);
    answer3.context = round_answer(b"again", 1);
    node.step(answer3).unwrap();
    assert_eq!(confirmed(&mut node), vec![b"again".to_vec()]);
    // Another read, then the first asked again under its context: both wait for round 2.
    node.read_index(b"after".to_vec()).unwrap();
    node.read_index(b"again".to_vec()).unwrap();
    assert_eq!(
        rounds(&drain(&mut node)),
        vec![(2, b"again".to_vec()), (3, b"again".to_vec())]
    );
    // Member 2's answer to round 1 arrives late: it was given before either was asked.
    let mut late = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    late.context = round_answer(b"again", 1);
    node.step(late).unwrap();
    assert_eq!(node.raft.pending_read_count(), 2);
    assert!(confirmed(&mut node).is_empty());
    let mut answer2 = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    answer2.context = round_answer(b"again", 2);
    node.step(answer2).unwrap();
    assert_eq!(
        confirmed(&mut node),
        vec![b"after".to_vec(), b"again".to_vec()]
    );
}

/// A round that was lost is asked again by the leader's own clock: its
/// heartbeat carries the last read asked, and is a round for every read
/// that waits. A leader that is deposed lets its reads go, and has no
/// round left to send.
#[test]
fn a_round_that_was_lost_is_asked_again_by_the_leaders_clock() {
    let mut node = reading_leader();
    node.read_index(b"lost".to_vec()).unwrap();
    assert_eq!(rounds(&drain(&mut node)).len(), 2);
    assert!(!node.has_ready());
    let mut asked_again = Vec::new();
    for _ in 0..2 {
        node.tick().unwrap();
        asked_again.extend(rounds(&drain(&mut node)));
    }
    assert_eq!(
        asked_again,
        vec![(2, b"lost".to_vec()), (3, b"lost".to_vec())]
    );
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 3, 1, 1);
    heartbeat.context = round_answer(b"lost", 1);
    node.step(heartbeat).unwrap();
    assert_eq!(confirmed(&mut node), vec![b"lost".to_vec()]);
    // Deposed with a read asked and its round unsent.
    node.read_index(b"unsent".to_vec()).unwrap();
    assert!(node.has_ready());
    node.step(answer(MessageType::MsgHeartbeat, 2, 1, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.raft.pending_read_count(), 0);
    assert!(rounds(&drain(&mut node)).is_empty());
}

/// The leader's appends to `to` among `messages` that carry entries: the last index of each, and
/// what it costs the path, its record (what the window is charged).
fn appends(messages: &[Message], to: u64) -> Vec<(u64, u64)> {
    use crate::wire::Record;
    messages
        .iter()
        .filter(|message| {
            message.to == to
                && message.msg_type == MessageType::MsgAppend
                && !message.entries.is_empty()
        })
        .map(|message| {
            (
                message.entries.last().unwrap().index,
                message.encoded_len() as u64,
            )
        })
        .collect()
}
fn window(node: &RawNode<Memory>, member: u64) -> (usize, u64) {
    let progress = node.raft.tracker().get(member).unwrap();
    (progress.inflights.count(), progress.inflights.bytes())
}

/// A member is sent no more bytes ahead of its answers than the path to it
/// carries, each append charged its record, whatever their sizes (mantle
/// note 32 R16); a member that answers nothing
/// holds none of them back from a majority that does; an entry larger than
/// the bound is sent, alone, and waited for without another being sent; an
/// answer gives back what the messages it answers took, once, in whatever
/// order answers come; and a bound that changes while messages are out is
/// in force for the next.
#[test]
fn a_member_is_sent_no_more_bytes_ahead_of_its_answers_than_its_path_carries() {
    let mut node = committed_leader(Config {
        max_inflight_bytes: 1_000,
        ..config(1)
    });
    // Member 2 answered and is sent ahead of its answers; member 3 has
    // answered nothing and is probed: one message, and no more.
    let sizes = [300usize, 20, 700, 40, 300, 300, 5, 300];
    let mut sent = Vec::new();
    for (round, size) in sizes.iter().enumerate() {
        node.propose(vec![], vec![round as u8; *size]).unwrap();
        let messages = drain(&mut node);
        assert!(appends(&messages, 3).is_empty());
        sent.extend(appends(&messages, 2));
        node.check_accounting().unwrap();
        let (_, bytes) = window(&node, 2);
        // What is out passes the bound by one append at most, of one entry:
        // the page that took the last of the room.
        let most = crate::wire::MESSAGE_RECORD_FIXED_BYTES as u64 + 725;
        assert!(bytes <= 1_000 + most, "{bytes} bytes are out");
    }
    // The window filled by its bytes, with places to spare, and the
    // entries behind it wait.
    let (count, bytes) = window(&node, 2);
    assert_eq!(bytes, sent.iter().map(|(_, bytes)| *bytes).sum::<u64>());
    assert!(
        bytes >= 1_000 && count < 8,
        "{count} messages, {bytes} bytes"
    );
    let last = node.raft.log().last_index().unwrap();
    assert!(sent.last().unwrap().0 < last);
    // An answer out of date, and the same answer twice, give back nothing
    // that was not taken.
    let (first, first_bytes) = sent[0];
    let answered = |index: u64| {
        let mut answer = answer(MessageType::MsgAppendResponse, 2, 1, 1);
        answer.index = index;
        answer
    };
    node.step(answered(1)).unwrap();
    assert_eq!(window(&node, 2).1, bytes);
    node.step(answered(first)).unwrap();
    let more = drain(&mut node);
    node.step(answered(first)).unwrap();
    node.check_accounting().unwrap();
    // What it gave back was sent again, as far as the bound allows.
    let resent: u64 = appends(&more, 2).iter().map(|(_, bytes)| *bytes).sum();
    assert_eq!(window(&node, 2).1, bytes - first_bytes + resent);
    assert!(drain(&mut node).is_empty());
    // The majority of members 1 and 2 commits everything, whatever member
    // 3 does: answers skip ahead and come out of order.
    let mut answers = vec![last];
    for _ in 0..64 {
        let Some(index) = answers.pop() else { break };
        node.step(answered(index)).unwrap();
        for (index, _) in appends(&drain(&mut node), 2) {
            answers.insert(0, index);
        }
        node.check_accounting().unwrap();
    }
    for (index, _) in sent.iter().rev() {
        node.step(answered(*index)).unwrap();
    }
    node.step(answered(last)).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.hard_state().commit, last);
    assert_eq!(window(&node, 2), (0, 0));
    assert_eq!(window(&node, 3), (0, 0));
    // An entry larger than the bound goes alone, and the next waits for
    // its answer: nothing spins, and nothing is sent in vain.
    node.propose(vec![], vec![9; 5_000]).unwrap();
    let large = appends(&drain(&mut node), 2);
    assert_eq!(large.len(), 1);
    assert!(large[0].1 > 5_000);
    node.propose(vec![], b"behind".to_vec()).unwrap();
    assert!(appends(&drain(&mut node), 2).is_empty());
    assert!(!node.has_ready());
    // The path is found to carry more: the bound rises, and the next
    // answer or append sends what waited.
    assert!(node.set_inflight_bytes(2, 1 << 20));
    assert!(!node.set_inflight_bytes(9, 1 << 20));
    node.propose(vec![], b"more".to_vec()).unwrap();
    let after = appends(&drain(&mut node), 2);
    assert_eq!(
        after.last().unwrap().0,
        node.raft.log().last_index().unwrap()
    );
    // And falls below what is out: nothing more until enough is answered.
    assert!(node.set_inflight_bytes(2, 16));
    node.propose(vec![], b"held".to_vec()).unwrap();
    assert!(appends(&drain(&mut node), 2).is_empty());
    node.step(answered(node.raft.log().last_index().unwrap() - 1))
        .unwrap();
    assert_eq!(appends(&drain(&mut node), 2).len(), 1);
    node.check_accounting().unwrap();
}

/// A heartbeat's answer says how far the member's log goes. Where its last
/// entry is of the leader's term the leader made that entry, and the member
/// holds the leader's log through it: the answer is an append's answer for
/// all of it, and the answers to three appends that were lost are made
/// good, exactly. An answer from a member that holds nothing new gives
/// nothing back and sends nothing — the bytes out never pass their bound
/// for a member that answers heartbeats and no append (raft-rs freed the
/// first message and sent the next at every such answer). A member whose
/// window is full and that has answered for none of it through a beat of
/// the leader's ticks is probed, with one message of what its path carries;
/// and a probe is sent again when it is told lost, or once a beat has
/// passed since it was sent, not at every heartbeat's answer.
#[test]
fn a_heartbeats_answer_gives_back_what_the_member_holds_and_nothing_more() {
    let mut node = committed_leader(Config {
        max_inflight_bytes: 1_000,
        ..config(1)
    });
    let mut sent = Vec::new();
    for round in 0..8u8 {
        node.propose(vec![], vec![round; 300]).unwrap();
        sent.extend(appends(&drain(&mut node), 2));
    }
    let (count, bytes) = window(&node, 2);
    assert!(bytes >= 1_000 && count == sent.len());
    let last = node.raft.log().last_index().unwrap();
    let held = |index: u64, term: u64| {
        let mut answer = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
        answer.index = index;
        answer.log_term = term;
        answer
    };
    let matched = |node: &RawNode<Memory>| node.raft.tracker().get(2).unwrap().matched;
    let before = matched(&node);
    // The member holds nothing of what is out: nothing is given back and
    // nothing is sent.
    for _ in 0..2 {
        node.step(held(before, 1)).unwrap();
        assert!(appends(&drain(&mut node), 2).is_empty());
        assert_eq!(window(&node, 2), (count, bytes));
    }
    // Its last entry is of another term, or it says nothing of its log (a
    // member of raft-rs): this leader did not make that entry, and it says
    // nothing of what this leader sent.
    node.step(held(last, 9)).unwrap();
    node.step(held(0, 0)).unwrap();
    assert!(appends(&drain(&mut node), 2).is_empty());
    assert_eq!(window(&node, 2), (count, bytes));
    assert_eq!(matched(&node), before);
    // It holds through the second message, and the answers to both were
    // lost: the heartbeat's answer is theirs. What the two took is given
    // back, and what waited is sent as far as the bound allows.
    node.step(held(sent[1].0, 1)).unwrap();
    let more = appends(&drain(&mut node), 2);
    assert!(!more.is_empty());
    assert_eq!(matched(&node), sent[1].0);
    let given_back = sent[0].1 + sent[1].1;
    let resent: u64 = more.iter().map(|(_, bytes)| *bytes).sum();
    assert_eq!(window(&node, 2).1, bytes - given_back + resent);
    assert!(window(&node, 2).1 < 1_000 + 310);
    node.check_accounting().unwrap();
    // The member answers heartbeats and nothing of what is out. While no
    // beat of the leader's ticks has passed since the window filled, that
    // sends nothing; once one has, the member is probed, with one message,
    // cut to what its path carries.
    let fill = |node: &mut RawNode<Memory>| {
        let mut sent = Vec::new();
        for round in 0..8u8 {
            node.propose(vec![], vec![round; 300]).unwrap();
            sent.extend(appends(&drain(node), 2));
        }
        sent
    };
    fill(&mut node);
    assert!(node.raft.tracker().get(2).unwrap().inflights.full());
    for _ in 0..4 {
        node.step(held(sent[1].0, 1)).unwrap();
        assert!(appends(&drain(&mut node), 2).is_empty());
    }
    for _ in 0..2 {
        node.tick().unwrap();
        assert!(appends(&drain(&mut node), 2).is_empty());
    }
    node.step(held(sent[1].0, 1)).unwrap();
    let probe = appends(&drain(&mut node), 2);
    assert_eq!(probe.len(), 1);
    assert!(probe[0].1 <= 1_000 + 310);
    assert_eq!(
        node.raft.tracker().get(2).unwrap().state,
        crate::progress::ProgressState::Probe
    );
    assert_eq!(window(&node, 2), (0, 0));
    // The probe is not sent again at every heartbeat the member answers:
    // only once a beat has passed since it was sent.
    for _ in 0..4 {
        node.step(held(sent[1].0, 1)).unwrap();
        assert!(appends(&drain(&mut node), 2).is_empty());
    }
    for _ in 0..2 {
        node.tick().unwrap();
        assert!(appends(&drain(&mut node), 2).is_empty());
    }
    node.step(held(sent[1].0, 1)).unwrap();
    assert_eq!(appends(&drain(&mut node), 2), probe);
    for _ in 0..4 {
        node.step(held(sent[1].0, 1)).unwrap();
        assert!(appends(&drain(&mut node), 2).is_empty());
    }
    // It is sent again when its owner is told it was lost.
    node.report_unreachable(2).unwrap();
    node.step(held(sent[1].0, 1)).unwrap();
    assert_eq!(appends(&drain(&mut node), 2), probe);
    // And once it arrives, the member is sent ahead of its answers again.
    node.step(held(probe[0].0, 1)).unwrap();
    assert!(!appends(&drain(&mut node), 2).is_empty());
    assert_eq!(
        node.raft.tracker().get(2).unwrap().state,
        crate::progress::ProgressState::Replicate
    );
    assert_eq!(matched(&node), probe[0].0);
    node.check_accounting().unwrap();
    // A member that does not lead says how far its log goes.
    let mut member = follower();
    let mut heartbeat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    heartbeat.commit = 2;
    member.step(heartbeat).unwrap();
    let answers = drain(&mut member);
    let said = answers
        .iter()
        .find(|message| message.msg_type == MessageType::MsgHeartbeatResponse)
        .unwrap();
    assert_eq!((said.index, said.log_term), (3, 1));
    // Under the rule of raft-rs it says nothing, and a full window gives
    // up its first message at every answer.
    let mut bare = committed_leader(Config {
        max_inflight_bytes: 1_000,
        heartbeat_answers: crate::HeartbeatAnswers::Bare,
        ..config(1)
    });
    for round in 0..8u8 {
        bare.propose(vec![], vec![round; 300]).unwrap();
        drain(&mut bare);
    }
    let (count, _) = window(&bare, 2);
    bare.step(answer(MessageType::MsgHeartbeatResponse, 2, 1, 1))
        .unwrap();
    assert_eq!(appends(&drain(&mut bare), 2).len(), 1);
    assert_eq!(window(&bare, 2).0, count);
}

#[test]
fn what_is_not_durable_has_a_bound() {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.append(&[entry(1, 1)]);
    store.hard_state = HardState {
        term: 1,
        vote: 1,
        commit: 1,
        held_index: 0,
        held_term: 0,
    };
    let mut node = RawNode::new(
        &Config {
            limits: Limits {
                unstable_entries: 2,
                entries_per_message: 2,
                ..limits()
            },
            ..config(2)
        },
        store,
    )
    .unwrap();
    // Of a message that holds more, what may be held is taken, and the
    // answer names the last entry taken: the leader sends the rest again.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 1;
    append.log_term = 1;
    append.commit = 4;
    append.entries = vec![entry(2, 1), entry(3, 1), entry(4, 1)];
    node.step(append).unwrap();
    assert_eq!(node.raft.log().last_index().unwrap(), 3);
    assert_eq!(node.raft.log().committed(), 3);
    // Nothing more is held until that is durable.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.entries = vec![entry(4, 1)];
    assert_eq!(
        node.step(append),
        Err(Error::Capacity("entries not yet durable"))
    );
    assert_eq!(node.raft.log().last_index().unwrap(), 3);
    let answered = drain(&mut node);
    assert_eq!(answered.len(), 1);
    assert_eq!((answered[0].index, answered[0].commit), (3, 3));
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.entries = vec![entry(4, 1), entry(5, 1)];
    node.step(append).unwrap();
    assert_eq!(node.raft.log().last_index().unwrap(), 5);
}

#[test]
fn a_message_carries_entries_to_a_bound_whatever_their_bytes() {
    let mut node = leader_with(Config {
        limits: Limits {
            entries_per_message: 3,
            unstable_entries: 64,
            ..limits()
        },
        ..config(1)
    });
    assert!(matches!(
        RawNode::new(
            &Config {
                limits: Limits {
                    entries_per_message: 65,
                    unstable_entries: 64,
                    ..limits()
                },
                ..config(1)
            },
            Memory::with_voters(&[1]),
        ),
        Err(Error::Settings(_))
    ));
    for _ in 0..8 {
        node.propose(vec![], b"x".to_vec()).unwrap();
    }
    drain(&mut node);
    // The member answers where it is, and is sent what follows.
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    node.step(append).unwrap();
    let sent: Vec<Vec<u64>> = drain(&mut node)
        .iter()
        .filter(|message| message.to == 2 && !message.entries.is_empty())
        .map(|message| message.entries.iter().map(|entry| entry.index).collect())
        .collect();
    assert_eq!(sent, vec![vec![2, 3, 4], vec![5, 6, 7], vec![8, 9]]);
}

#[test]
fn a_leader_holds_uncommitted_what_it_may_and_one_proposal_at_least() {
    let mut node = leader_with(Config {
        max_uncommitted_size: 64,
        max_size_per_msg: 64,
        ..config(1)
    });
    node.propose(vec![], vec![1; 200]).unwrap();
    assert_eq!(node.raft.uncommitted_bytes(), 200);
    assert_eq!(
        node.propose(vec![], vec![2; 1]),
        Err(Error::ProposalDropped(crate::Dropped::Uncommitted))
    );
    drain(&mut node);
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 2;
    node.step(append).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.uncommitted_bytes(), 0);
    node.propose(vec![], vec![2; 40]).unwrap();
    node.propose(vec![], vec![3; 24]).unwrap();
    assert_eq!(
        node.propose(vec![], vec![4; 1]),
        Err(Error::ProposalDropped(crate::Dropped::Uncommitted))
    );
}

#[test]
fn one_ready_is_taken_at_a_time() {
    let mut node = leader();
    node.propose(vec![], b"x".to_vec()).unwrap();
    let ready = node.ready().unwrap();
    assert!(node.outstanding());
    assert!(matches!(node.ready(), Err(Error::Invariant(_))));
    assert!(matches!(
        node.propose(vec![], b"y".to_vec()),
        Err(Error::Invariant(_))
    ));
    assert!(matches!(node.tick(), Err(Error::Invariant(_))));
    let entries = ready.entries().to_vec();
    node.store_mut().append(&entries);
    // Another ready is not this one.
    assert!(matches!(
        node.advance_append(Ready::default()),
        Err(Error::Invariant(_))
    ));
    node.advance_append(ready).unwrap();
    assert!(!node.outstanding());
    node.propose(vec![], b"y".to_vec()).unwrap();
    // What is applied is within what is committed.
    assert!(matches!(
        node.advance_apply_to(99),
        Err(Error::Invariant(_))
    ));
}

/// The indexes and terms of entries.
fn held(entries: &[Entry]) -> Vec<(u64, u64)> {
    entries
        .iter()
        .map(|entry| (entry.index, entry.term))
        .collect()
}
/// The last index of each append with entries to `to`.
fn sent(messages: &[Message], to: u64) -> Vec<u64> {
    appends(messages, to)
        .iter()
        .map(|(last, _)| *last)
        .collect()
}
fn with_depth(id: u64, depth: usize) -> Config {
    let mut config = config(id);
    config.limits.readies_in_flight = depth;
    config
}

/// R-4: a `Ready` is taken while earlier writes are out, gives only what no
/// earlier one gave, and the leader counts itself toward a commit only once
/// its own write is durable (I3), though its followers may commit without it
/// (thesis §10.2.1).
#[test]
fn readies_are_taken_while_writes_are_out() {
    let mut node = leader_with(with_depth(1, 2));
    assert_eq!(node.raft.log().last_index().unwrap(), 1);
    node.propose(vec![], b"a".to_vec()).unwrap();
    let first = node.ready().unwrap();
    assert_eq!(held(first.entries()), vec![(2, 1)]);
    // The leader's term is durable: what it sends leaves at once.
    assert!(first.persisted_messages().is_empty());
    let written = first.entries().to_vec();
    node.advance_issued(first).unwrap();
    assert_eq!(node.in_flight(), 1);
    // The member takes operations while the write is out.
    node.propose(vec![], b"b".to_vec()).unwrap();
    node.tick().unwrap();
    let mut second = node.ready().unwrap();
    assert_eq!(held(second.entries()), vec![(3, 1)]);
    second.take_messages();
    let written_too = second.entries().to_vec();
    let number = second.number();
    node.advance_issued(second).unwrap();
    // A third is refused at the bound, and nothing changed.
    node.propose(vec![], b"c".to_vec()).unwrap();
    let before = node.raft.log().last_index().unwrap();
    assert_eq!(node.ready(), Err(Error::Capacity("readies in flight")));
    assert_eq!(node.raft.log().last_index().unwrap(), before);
    // Its own progress is what is durable.
    assert_eq!(node.raft.tracker().get(1).unwrap().matched, 1);
    let mut acked = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    acked.index = 3;
    node.step(acked).unwrap();
    // The leader and member 2 hold the first entry durably; no majority
    // durably holds the rest.
    assert_eq!(node.raft.log().committed(), 1);
    let mut acked = answer(MessageType::MsgAppendResponse, 3, 1, 1);
    acked.index = 3;
    node.step(acked).unwrap();
    // Two followers are a majority without it.
    assert_eq!(node.raft.log().committed(), 3);
    // Committed, and given to apply only once durable here (I4).
    assert!(!node.raft.log().has_next_entries_since(1).unwrap());
    node.store_mut().append(&written);
    node.store_mut().append(&written_too);
    let light = node.on_persist(number).unwrap();
    assert_eq!(node.in_flight(), 0);
    assert_eq!(node.raft.tracker().get(1).unwrap().matched, 3);
    assert_eq!(
        held(light.committed_entries()),
        vec![(1, 1), (2, 1), (3, 1)]
    );
    // The next gives what the refused one would have.
    let ready = node.ready().unwrap();
    assert_eq!(held(ready.entries()), vec![(4, 1)]);
}

/// etcd's ABA (`newStorageAppendRespMsg`): a write taken in one term is
/// durable only after another leader's entries replaced its own and a third
/// leader's put them back. Its notice, heard in a later term, makes nothing
/// durable: the write of the entries in between is still out and will
/// replace them on disk. The notice of the last write, of this term, does.
#[test]
fn a_notice_heard_in_a_later_term_makes_nothing_durable() {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.append(&[entry(1, 1), entry(2, 1), entry(3, 1)]);
    store.hard_state = HardState {
        term: 1,
        vote: 1,
        commit: 2,
        held_index: 0,
        held_term: 0,
    };
    let mut node = RawNode::new(&with_depth(2, 3), store).unwrap();
    let issue = |node: &mut RawNode<Memory>, from: u64, term: u64, entry_term: u64| {
        let mut append = answer(MessageType::MsgAppend, from, 2, term);
        append.index = 3;
        append.log_term = 1;
        append.commit = 2;
        append.entries = vec![entry(4, entry_term)];
        node.step(append).unwrap();
        let mut ready = node.ready().unwrap();
        assert_eq!(held(ready.entries()), vec![(4, entry_term)]);
        // A follower's answers leave once the write is durable.
        assert!(ready.messages().is_empty());
        assert!(!ready.take_persisted_messages().is_empty());
        let written = ready.entries().to_vec();
        node.advance_issued(ready).unwrap();
        written
    };
    let first = issue(&mut node, 1, 2, 2);
    let second = issue(&mut node, 3, 3, 3);
    let third = issue(&mut node, 1, 4, 2);
    assert_eq!(node.raft.term(), 4);
    // The first write is durable: the log holds (4, 2) again, but the
    // second, still out, will replace it on disk.
    node.store_mut().append(&first);
    node.on_persist(1).unwrap();
    assert_eq!(node.raft.log().persisted(), 3);
    assert_eq!(node.raft.log().unstable().entries().len(), 1);
    node.store_mut().append(&second);
    node.on_persist(2).unwrap();
    assert_eq!(node.raft.log().persisted(), 3);
    node.store_mut().append(&third);
    node.on_persist(3).unwrap();
    assert_eq!(node.raft.log().persisted(), 4);
    assert!(node.raft.log().unstable().entries().is_empty());
}

/// I2: what a notice makes for a member that does not lead leaves with it
/// only when nothing is out or unwritten; otherwise it waits for the next
/// `Ready`, whose write holds what it says.
#[test]
fn a_followers_answer_waits_for_the_write_that_holds_what_it_says() {
    let mut node = follower_with(with_depth(2, 2));
    let mut taken = Vec::new();
    for index in [4, 5] {
        let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
        append.index = index - 1;
        append.log_term = 1;
        append.commit = 2;
        append.entries = vec![entry(index, 1)];
        node.step(append).unwrap();
        let mut ready = node.ready().unwrap();
        ready.take_persisted_messages();
        taken.push(ready.entries().to_vec());
        node.advance_issued(ready).unwrap();
    }
    // A heartbeat's answer says how far the log goes: to 5, not durable.
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    node.step(beat).unwrap();
    node.store_mut().append(&taken[0]);
    let light = node.on_persist(1).unwrap();
    assert!(light.messages().is_empty());
    assert_eq!(node.raft.messages().len(), 1);
    node.store_mut().append(&taken[1]);
    let light = node.on_persist(2).unwrap();
    assert_eq!(light.messages().len(), 1);
    assert_eq!(light.messages()[0].index, 5);
}

/// Under `Config::answer_beats_now`, a follower whose term and vote are durable answers a heartbeat
/// at once, whatever its writes out, and names only what its disk holds: the durable end of its
/// log, not its last index.
#[test]
fn a_followers_heartbeat_answer_names_only_what_its_disk_holds() {
    let mut node = follower_with(Config {
        answer_beats_now: true,
        ..with_depth(2, 2)
    });
    let mut taken = Vec::new();
    for index in [4, 5] {
        let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
        append.index = index - 1;
        append.log_term = 1;
        append.commit = 2;
        append.entries = vec![entry(index, 1)];
        node.step(append).unwrap();
        let mut ready = node.ready().unwrap();
        ready.take_persisted_messages();
        taken.push(ready.entries().to_vec());
        node.advance_issued(ready).unwrap();
    }
    // The log goes to 5 and the disk holds 3: the answer names 3, and leaves at once.
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    node.step(beat.clone()).unwrap();
    let said = node.messages_now();
    assert_eq!(said.len(), 1);
    assert_eq!((said[0].index, said[0].log_term), (3, 1));
    assert!(node.raft.messages().is_empty());
    node.store_mut().append(&taken[0]);
    let light = node.on_persist(1).unwrap();
    assert!(light.messages().is_empty());
    node.store_mut().append(&taken[1]);
    let light = node.on_persist(2).unwrap();
    assert!(light.messages().is_empty());
    // Both writes durable: the next answer names 5.
    node.step(beat).unwrap();
    let said = node.messages_now();
    assert_eq!(said.len(), 1);
    assert_eq!((said[0].index, said[0].log_term), (5, 1));
}

/// Under `Config::answer_beats_now`, a follower whose restored snapshot is not yet durable can't
/// read the term of its disk's end (the log answers 0 below the snapshot), so its early heartbeat
/// answer states no position (Amphora's lane V6, AC-T1.8.3).
#[test]
fn an_early_heartbeat_answer_names_no_position_below_an_unwritten_snapshot() {
    let mut node = follower_with(Config {
        answer_beats_now: true,
        ..with_depth(2, 2)
    });
    let mut sent = answer(MessageType::MsgSnapshot, 1, 2, 1);
    sent.snapshot = Some(Box::new(snapshot(7, 1, &[1, 2, 3])));
    node.step(sent).unwrap();
    let mut ready = node.ready().unwrap();
    assert!(ready.snapshot().is_some());
    ready.take_persisted_messages();
    node.advance_issued(ready).unwrap();
    let durable = node.raft.log().persisted();
    assert!(durable < 7);
    assert_eq!(node.raft.log().term(durable).unwrap(), 0);
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    node.step(beat).unwrap();
    let said = node.messages_now();
    assert_eq!(said.len(), 1);
    assert_eq!(said[0].msg_type, MessageType::MsgHeartbeatResponse);
    assert_eq!((said[0].index, said[0].log_term), (0, 0));
}

/// Early heartbeat answers (`beat_answers`) share `Limits::pending_messages` with `msgs`, so
/// repeated heartbeats without draining cannot bypass the pending-message bound.
#[test]
fn early_heartbeat_answers_respect_pending_messages_capacity() {
    let mut cfg = with_depth(2, 2);
    cfg.answer_beats_now = true;
    cfg.limits.pending_messages = 3;
    let mut node = follower_with(cfg);
    assert!(node.raft.vote_durable());

    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    for round in 0..3 {
        beat.context = vec![round];
        node.step(beat.clone()).unwrap();
    }
    assert_eq!(node.raft.answers_now_len(), 3);
    assert_eq!(
        node.step(beat.clone()),
        Err(Error::Capacity("messages that wait to be taken"))
    );

    // Draining answers frees capacity; queued `msgs` also count toward the combined bound.
    let drained = node.messages_now();
    assert_eq!(drained.len(), 3);
    node.recycle_messages(drained);

    // Queue 2 normal messages into `msgs` (from an election vote request or append with
    // unpersisted vote — step a higher-term vote request? No, a vote request goes to `msgs`).
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.commit = 2;
    append.entries = vec![entry(4, 1)];
    node.step(append.clone()).unwrap();
    append.index = 4;
    append.entries = vec![entry(5, 1)];
    node.step(append).unwrap();
    assert_eq!(node.raft.messages().len(), 2);

    // One early heartbeat fits (2 + 1 == 3); the second exceeds the combined bound.
    node.step(beat.clone()).unwrap();
    assert_eq!(
        node.step(beat),
        Err(Error::Capacity("messages that wait to be taken"))
    );
}

/// Stale early heartbeat answers queued for a prior term or pre-snapshot log are cleared on
/// `Raft::reset` and `Raft::restore`.
#[test]
fn stale_early_heartbeat_answers_are_cleared_on_reset_and_restore() {
    let mut node = follower_with(Config {
        answer_beats_now: true,
        ..with_depth(2, 2)
    });
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    node.step(beat).unwrap();
    assert!(node.raft.has_answers_now());

    // Advancing to term 2 triggers `reset(2)` before handling the new-term heartbeat; because the
    // new term's vote is not yet durable, term 2's heartbeat queues into `msgs` and `beat_answers`
    // must contain nothing stale from term 1.
    let mut higher = answer(MessageType::MsgHeartbeat, 1, 2, 2);
    higher.commit = 2;
    node.step(higher).unwrap();
    assert!(!node.raft.has_answers_now());
    assert!(node.messages_now().is_empty());

    // Snapshot restore replacing the log clears any queued pre-snapshot early heartbeat answers.
    let mut snap_node = follower_with(Config {
        answer_beats_now: true,
        ..with_depth(2, 2)
    });
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    snap_node.step(beat).unwrap();
    assert!(snap_node.raft.has_answers_now());
    assert!(snap_node
        .raft
        .restore(snapshot(7, 1, &[1, 2, 3]))
        .unwrap());
    assert!(!snap_node.raft.has_answers_now());
    assert!(snap_node.messages_now().is_empty());
}

/// Early heartbeat answers reuse `beat_spare` across steady-state drains, combine fallibly with
/// `held_commit` answers and `light_now` queued messages, and trim back to zero on `Raft::trim`.
#[test]
fn early_heartbeat_answers_reuse_beat_spare_and_preserve_held_spare() {
    let mut cfg = with_depth(2, 2);
    cfg.answer_beats_now = true;
    cfg.fates = Some(crate::Fates {
        of: vec![(1, 1), (2, 2), (3, 3)],
        spanning: 2,
    });
    let mut follower = follower_with(cfg);
    // Step/persist a first append so `held_commit.ahead` advances above 0, then a second write
    // so a future-reaching durable promise is persisted in `held_commit.durable`.
    let persist_step = |node: &mut RawNode<Memory>, prev_idx: u64, next_idx: u64| {
        let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
        append.index = prev_idx;
        append.log_term = 1;
        append.commit = 2;
        append.entries = vec![entry(next_idx, 1)];
        node.step(append).unwrap();
        let ready = node.ready().unwrap();
        node.store_mut().append(ready.entries());
        if let Some(hard) = ready.hard_state() {
            node.store_mut().hard_state = *hard;
        }
        node.advance_append(ready).unwrap();
    };
    persist_step(&mut follower, 3, 4);
    persist_step(&mut follower, 4, 5);

    // Warm `held_commit.spare` via a genuine held answer + `messages_now` + `recycle_messages`.
    let mut append3 = answer(MessageType::MsgAppend, 1, 2, 1);
    append3.index = 5;
    append3.log_term = 1;
    append3.commit = 2;
    append3.entries = vec![entry(6, 1)];
    follower.step(append3).unwrap();
    let held1 = follower.messages_now();
    assert_eq!(held1.len(), 1);
    assert!(held1[0].held);
    let held_cap = held1.capacity();
    follower.recycle_messages(held1);
    assert!(follower.raft.held_commit.spare.capacity() >= held_cap);

    // Warm `beat_spare` via `messages_now` + `recycle_messages` while `held_commit.spare` is kept.
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 2;
    follower.step(beat.clone()).unwrap();
    let beats1 = follower.messages_now();
    assert_eq!(beats1.len(), 1);
    assert_eq!(beats1[0].msg_type, MessageType::MsgHeartbeatResponse);
    let beat_cap = beats1.capacity();
    follower.recycle_messages(beats1);
    assert!(follower.raft.beat_spare.capacity() >= beat_cap);

    // Persist entry 6 so `held_commit.durable` advances again (covering entry 7 via doubled
    // `ahead`), then combine a held answer + an early heartbeat answer in one `messages_now`.
    let ready3 = follower.ready().unwrap();
    follower.store_mut().append(ready3.entries());
    if let Some(hard) = ready3.hard_state() {
        follower.store_mut().hard_state = *hard;
    }
    follower.advance_append(ready3).unwrap();

    let mut append4 = answer(MessageType::MsgAppend, 1, 2, 1);
    append4.index = 6;
    append4.log_term = 1;
    append4.commit = 2;
    append4.entries = vec![entry(7, 1)];
    follower.step(append4).unwrap();
    follower.step(beat.clone()).unwrap();
    let combined = follower.messages_now();
    assert_eq!(combined.len(), 2);
    assert!(combined[0].held);
    assert_eq!(combined[1].msg_type, MessageType::MsgHeartbeatResponse);
    assert_eq!(combined.capacity(), held_cap);
    assert!(follower.raft.beat_spare.capacity() >= beat_cap);
    follower.recycle_messages(combined);
    assert!(follower.raft.held_commit.spare.capacity() >= held_cap);

    // Next heartbeat-only drain receives the exact warm `beat_cap` from `beat_spare`.
    follower.step(beat).unwrap();
    let beats2 = follower.messages_now();
    assert_eq!(beats2.len(), 1);
    assert_eq!(beats2.capacity(), beat_cap);
    follower.recycle_messages(beats2);

    // `trim` reclaims both spare capacities and `resident_bytes` decreases accordingly.
    let before_trim = follower.raft.resident_bytes();
    follower.raft.trim();
    assert_eq!(follower.raft.beat_spare.capacity(), 0);
    assert_eq!(follower.raft.held_commit.spare.capacity(), 0);
    assert!(follower.raft.resident_bytes() < before_trim);
}

/// Election Safety across a crash: a candidate counts its vote for itself only once the hard state
/// naming it is durable, so a sole voter leads only from then. Counted at once, the sole voter led on
/// a vote it could lose: hyper-durable's simulation, seed 206 of its first shape, had member 3 elected
/// alone in term 3 under a configuration it held unwritten, crash with its vote and that
/// configuration unwritten, and vote for member 1 in term 3 once restarted, which led term 3 too.
/// Each step the leader takes from then waits as before: it sends at once only while its term and
/// vote are durable (I1), and commits only what it made durable (I3).
#[test]
fn a_sole_voter_leads_only_once_its_vote_is_durable() {
    let mut store = Memory::with_voters(&[1]);
    store.configuration.learners = vec![2];
    let mut node = RawNode::new(&with_depth(1, 2), store).unwrap();
    node.campaign().unwrap();
    assert_eq!(node.raft.state(), StateRole::Candidate);
    let mut ready = node.ready().unwrap();
    assert_eq!(
        ready.hard_state().map(|hard| (hard.term, hard.vote)),
        Some((1, 1))
    );
    assert!(ready.messages().is_empty());
    assert!(ready.take_persisted_messages().is_empty());
    node.advance_issued(ready).unwrap();
    // Its vote out and not durable, it leads nothing: a proposal is refused.
    assert!(node.propose(vec![], b"early".to_vec()).is_err());
    assert_eq!(node.raft.state(), StateRole::Candidate);
    node.store_mut().hard_state.term = 1;
    node.store_mut().hard_state.vote = 1;
    let light = node.on_persist(1).unwrap();
    assert_eq!(node.raft.state(), StateRole::Leader);
    // Its term and vote durable, its append to the learner leaves at once.
    assert_eq!(sent(light.messages(), 2), vec![1]);
    // It commits nothing it has not made durable (I3).
    let mut ready = node.ready().unwrap();
    let written = ready.entries().to_vec();
    ready.take_persisted_messages();
    node.advance_issued(ready).unwrap();
    node.propose(vec![], b"x".to_vec()).unwrap();
    let mut ready = node.ready().unwrap();
    ready.take_persisted_messages();
    let written_too = ready.entries().to_vec();
    node.advance_issued(ready).unwrap();
    assert_eq!(node.raft.log().committed(), 0);
    node.store_mut().append(&written);
    node.on_persist(2).unwrap();
    assert_eq!(node.raft.log().committed(), 1);
    node.store_mut().append(&written_too);
    node.on_persist(3).unwrap();
    assert_eq!(node.raft.log().committed(), 2);
}

/// The answers to `leader`'s heartbeats among `messages`.
fn beat_answers(messages: &[Message]) -> Vec<u64> {
    messages
        .iter()
        .filter(|message| message.msg_type == MessageType::MsgHeartbeatResponse)
        .map(|message| message.commit)
        .collect()
}
/// A heartbeat of `term` from `from`, telling member 1 of `commit`.
fn beat_from(from: u64, term: u64, commit: u64) -> Message {
    let mut beat = answer(MessageType::MsgHeartbeat, from, 1, term);
    beat.commit = commit;
    beat
}

/// R-6, mantle's case (`1c179e8`): a member commits as leader in
/// `advance_append`, at the notice that its own write is durable, and its
/// owner writes no record of that commit (`LightReady::commit_index` is
/// volatile). It steps down in the same term by check-quorum. The core does
/// not take that commit for durable, and an answer states it only once a
/// write states it: here the write that carries the answer, whose hard
/// state names the next term, states it with it.
#[test]
fn an_answer_states_no_commit_that_no_durable_write_stated() {
    let mut node = leader_with(with_depth(1, 2));
    node.propose(vec![], b"x".to_vec()).unwrap();
    let mut ready = node.ready().unwrap();
    assert_eq!(held(ready.entries()), vec![(2, 1)]);
    let written = ready.entries().to_vec();
    ready.take_messages();
    node.advance_issued(ready).unwrap();
    // Member 2 holds both entries; the leader's write of the second is out.
    let mut acked = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    acked.index = 2;
    node.step(acked).unwrap();
    assert_eq!(node.raft.log().committed(), 1);
    let mut ready = node.ready().unwrap();
    // The commit of 1 rides this write.
    assert_eq!(ready.hard_state().map(|hard| hard.commit), Some(1));
    ready.take_messages();
    node.store_mut().append(&written);
    node.store_mut().hard_state.commit = 1;
    let light = node.advance_append(ready).unwrap();
    // Its own write durable, it commits 2 in `advance_append`: no write
    // states it, and the owner writes none.
    assert_eq!(light.commit_index(), Some(2));
    assert_eq!(node.raft.log().committed(), 2);
    assert_eq!(node.durable_commit(), 1);
    // No quorum heard for two checks: it steps down, in the same term.
    for _ in 0..40 {
        if node.raft.state() != StateRole::Leader {
            break;
        }
        node.tick().unwrap();
    }
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.raft.term(), 1);
    drain(&mut node);
    assert_eq!(node.durable_commit(), 1);
    assert_eq!(node.store().hard_state.commit, 1);
    // Member 3 leads term 2 and beats with the commit of 2. The answer
    // leaves with the write of the new term, which states 2.
    node.step(beat_from(3, 2, 2)).unwrap();
    let mut ready = node.ready().unwrap();
    let said = beat_answers(&ready.take_persisted_messages());
    let hard = *ready.hard_state().unwrap();
    assert_eq!((hard.term, hard.commit), (2, 2));
    assert_eq!(said, vec![2]);
    node.store_mut().hard_state = hard;
    node.advance_append(ready).unwrap();
    assert_eq!(node.durable_commit(), 2);
    // Every answer states no more than the disk states when it leaves.
    node.step(beat_from(3, 2, 2)).unwrap();
    let said = beat_answers(&drain(&mut node));
    assert_eq!(said, vec![2]);
    assert!(
        said.iter()
            .all(|commit| *commit <= node.store().hard_state.commit)
    );
}

/// R-6: a heartbeat moves a follower's commit while its write is out. The
/// notice of that write releases the answer at once, nothing being left to
/// write, and no `Ready` will state that commit (the notice gives it as
/// `LightReady::commit_index`). The answer states the commit the follower's
/// storage states, not the one the heartbeat moved; once its owner writes
/// that and says so (`RawNode::commit_durable`), its answers state it.
#[test]
fn an_answer_a_notice_releases_states_the_durable_commit() {
    let mut node = follower_with(with_depth(2, 2));
    assert_eq!(node.durable_commit(), 2);
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.commit = 2;
    append.entries = vec![entry(4, 1)];
    node.step(append).unwrap();
    let mut ready = node.ready().unwrap();
    let written = ready.entries().to_vec();
    ready.take_persisted_messages();
    node.advance_issued(ready).unwrap();
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 3;
    node.step(beat).unwrap();
    assert_eq!(node.raft.log().committed(), 3);
    node.store_mut().append(&written);
    let mut light = node.on_persist(1).unwrap();
    assert_eq!(light.commit_index(), Some(3));
    let sent = light.take_messages();
    assert_eq!(beat_answers(&sent), vec![2]);
    assert_eq!(node.store().hard_state.commit, 2);
    assert!(!node.has_ready());
    // The owner writes the commit and says so.
    node.store_mut().hard_state.commit = 3;
    node.commit_durable(3).unwrap();
    assert_eq!(node.durable_commit(), 3);
    // The durable commit never goes back, and none is beyond the log.
    node.commit_durable(2).unwrap();
    assert_eq!(node.durable_commit(), 3);
    assert!(matches!(node.commit_durable(5), Err(Error::Invariant(_))));
    // A heartbeat that moves nothing: its write states no commit, and its
    // answer states what the owner said is durable.
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 3;
    node.step(beat).unwrap();
    let mut ready = node.ready().unwrap();
    assert!(ready.hard_state().is_none());
    assert_eq!(beat_answers(&ready.take_persisted_messages()), vec![3]);
}

/// R-6's apply pause (etcd's `applyingEntsPaused`): while the owner holds
/// what it was given to apply, no `Ready` or notice gives more and
/// everything else goes on; resumed, it is given what follows what it was
/// given.
#[test]
fn an_owner_that_pauses_apply_is_given_nothing_more() {
    let mut node = follower();
    let ready = node.ready().unwrap();
    assert_eq!(held(ready.committed_entries()), vec![(1, 1), (2, 1)]);
    node.pause_apply();
    assert!(node.apply_paused());
    let light = node.advance_append(ready).unwrap();
    assert!(light.committed_entries().is_empty());
    // It applied the first and holds the second.
    node.advance_apply_to(1).unwrap();
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    beat.commit = 3;
    node.step(beat).unwrap();
    let mut ready = node.ready().unwrap();
    assert!(ready.committed_entries().is_empty());
    assert_eq!(ready.take_persisted_messages().len(), 1);
    let light = node.advance_append(ready).unwrap();
    assert!(light.committed_entries().is_empty());
    assert!(!node.has_ready());
    node.resume_apply();
    assert!(node.has_ready());
    let ready = node.ready().unwrap();
    assert_eq!(held(ready.committed_entries()), vec![(3, 1)]);
    node.advance_append(ready).unwrap();
    node.advance_apply_to(2).unwrap();
    // A snapshot is given while paused, and replaces what the owner holds.
    node.pause_apply();
    let mut sent = answer(MessageType::MsgSnapshot, 1, 2, 1);
    sent.snapshot = Some(Box::new(snapshot(7, 1, &[1, 2, 3])));
    node.step(sent).unwrap();
    let ready = node.ready().unwrap();
    let installed = ready.snapshot().cloned().unwrap();
    assert!(ready.committed_entries().is_empty());
    node.store_mut().install(installed);
    node.advance_append(ready).unwrap();
    assert_eq!(node.given_to_apply(), 7);
    node.resume_apply();
    assert!(!node.has_ready());
}

/// R-6, `docs/durable.md` §4.2: a leader that applies before its own write
/// is durable is given its own term's entries once a majority of followers
/// commits them, copied or where the log holds them; without it, only once
/// its own write is durable (`readies_are_taken_while_writes_are_out`).
#[test]
fn a_leader_applies_its_own_committed_entries_before_its_write_is_durable() {
    for in_place in [false, true] {
        let mut config = with_depth(1, 2);
        config.apply_unpersisted = true;
        let mut node = leader_with(config);
        node.propose(vec![], b"x".to_vec()).unwrap();
        let ready = node.ready().unwrap();
        node.advance_issued(ready).unwrap();
        for member in [2, 3] {
            let mut acked = answer(MessageType::MsgAppendResponse, member, 1, 1);
            acked.index = 2;
            node.step(acked).unwrap();
        }
        assert_eq!(node.raft.log().committed(), 2);
        assert_eq!(node.raft.log().persisted(), 1);
        let ready = if in_place {
            node.ready_in_place().unwrap()
        } else {
            node.ready().unwrap()
        };
        if in_place {
            assert_eq!(ready.committed_range(), Some((1, 2)));
            assert_eq!(crate::Storage::last_index(node.store()).unwrap(), 1);
        } else {
            assert_eq!(held(ready.committed_entries()), vec![(1, 1), (2, 1)]);
        }
        node.advance_issued(ready).unwrap();
        // Not a leader: it waits for its writes again.
        node.step(beat_from(3, 2, 2)).unwrap();
        assert_eq!(node.raft.log().unpersisted_after, u64::MAX);
    }
}

#[test]
fn notices_and_issues_the_member_did_not_give_are_refused() {
    let mut config = with_depth(1, 0);
    assert!(matches!(
        RawNode::new(&config, Memory::with_voters(&[1])),
        Err(Error::Settings(_))
    ));
    config.limits.readies_in_flight = 2;
    let mut node = leader_with(config);
    assert!(matches!(node.on_persist(1), Err(Error::Invariant(_))));
    node.propose(vec![], b"x".to_vec()).unwrap();
    let ready = node.ready().unwrap();
    // Nothing is durable while a ready is taken and not issued.
    assert!(matches!(node.on_persist(0), Err(Error::Invariant(_))));
    assert!(matches!(
        node.advance_issued(Ready::default()),
        Err(Error::Invariant(_))
    ));
    let number = ready.number();
    node.advance_issued(ready).unwrap();
    assert!(matches!(
        node.on_persist(number + 1),
        Err(Error::Invariant(_))
    ));
    assert!(matches!(
        node.on_persist(number - 1),
        Err(Error::Invariant(_))
    ));
}

#[test]
fn a_change_that_cannot_be_read_is_not_proposed() {
    let mut node = leader();
    // One that a peer's leader committed all the same is refused where it
    // is applied, and nothing unwinds.
    let garbled = Entry {
        entry_type: EntryType::EntryConfChangeV2,
        data: vec![0xff; 3],
        ..Entry::default()
    };
    let mut proposal = Message {
        msg_type: MessageType::MsgPropose,
        from: 2,
        to: 1,
        ..Message::default()
    };
    proposal.entries = vec![garbled];
    assert_eq!(
        node.step(proposal),
        Err(Error::ProposalDropped(crate::Dropped::Malformed))
    );
    assert_eq!(node.raft.log().last_index().unwrap(), 1);
}

#[test]
fn election_timeouts_are_drawn_from_the_seed() {
    let drawn = |seed: u64| {
        let mut node = RawNode::new(
            &Config { seed, ..config(1) },
            Memory::with_voters(&[1, 2, 3]),
        )
        .unwrap();
        let mut timeouts = Vec::new();
        for _ in 0..64 {
            timeouts.push(node.raft.randomized_election_timeout());
            // An election that no one answers is held again.
            for _ in 0..20 {
                node.tick().unwrap();
            }
            drain(&mut node);
            node.step(answer(MessageType::MsgHeartbeat, 2, 1, 50))
                .unwrap();
            drain(&mut node);
        }
        timeouts
    };
    let first = drawn(1);
    assert_eq!(first, drawn(1));
    assert_ne!(first, drawn(2));
    assert!(first.iter().all(|ticks| (10..20).contains(ticks)));
    let distinct: std::collections::BTreeSet<_> = first.iter().collect();
    assert!(distinct.len() >= 8, "{first:?}");
    let mut node = leader();
    assert!(node.raft.set_randomized_election_timeout(9).is_err());
    assert!(node.raft.set_randomized_election_timeout(20).is_err());
    node.raft.set_randomized_election_timeout(19).unwrap();
}

#[test]
fn storage_that_fails_stops_no_one_and_is_said() {
    // A log compacted behind what a member needs, and no snapshot yet.
    let mut node = leader();
    for _ in 0..3 {
        node.propose(vec![], b"x".to_vec()).unwrap();
    }
    drain(&mut node);
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 4;
    node.step(append).unwrap();
    drain(&mut node);
    node.store_mut().compact(3, vec![1, 2, 3]);
    assert_eq!(
        node.raft.log().slice(2, 4, u64::MAX),
        Err(Error::Storage(StorageError::Compacted))
    );
    // The member behind is sent the snapshot.
    let mut refusal = answer(MessageType::MsgAppendResponse, 3, 1, 1);
    refusal.reject = true;
    refusal.index = 0;
    refusal.reject_hint = 0;
    node.step(refusal).unwrap();
    let sent = drain(&mut node);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].msg_type, MessageType::MsgSnapshot);
    assert_eq!(
        sent[0].snapshot.as_deref().map(proto::snapshot_index),
        Some(3)
    );
    assert_eq!(crate::raft::held(&node.raft), vec![(4, 1)]);
}

#[test]
fn one_told_to_campaign_while_it_asks_whether_it_could_does() {
    let mut node = follower();
    let mut ticks = 0;
    while node.raft.state() != StateRole::PreCandidate {
        node.tick().unwrap();
        ticks += 1;
        assert!(ticks < 100, "it never asked");
    }
    assert_eq!(node.raft.term(), 1);
    let asked = drain(&mut node);
    assert!(
        asked
            .iter()
            .all(|message| message.msg_type == MessageType::MsgRequestPreVote
                && message.context.is_empty())
    );
    // The others hear their leader and refuse; the leader hands over.
    node.step(answer(MessageType::MsgTimeoutNow, 1, 2, 1))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Candidate);
    assert_eq!(node.raft.term(), 2);
    let asked = drain(&mut node);
    assert_eq!(asked.len(), 2);
    for message in &asked {
        assert_eq!(message.msg_type, MessageType::MsgRequestVote);
        assert_eq!(message.term, 2);
        assert_eq!(message.context, proto::CAMPAIGN_TRANSFER);
    }
    // What was answered to the asking before counts for nothing now.
    node.step(answer(MessageType::MsgRequestPreVoteResponse, 3, 2, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Candidate);
    node.step(answer(MessageType::MsgRequestVoteResponse, 3, 2, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Leader);
    // One that asks for votes is past the term of whoever tells it.
    let mut node = follower();
    node.step(answer(MessageType::MsgTimeoutNow, 1, 2, 1))
        .unwrap();
    assert_eq!(
        (node.raft.state(), node.raft.term()),
        (StateRole::Candidate, 2)
    );
    drain(&mut node);
    node.step(answer(MessageType::MsgTimeoutNow, 1, 2, 1))
        .unwrap();
    assert_eq!(
        (node.raft.state(), node.raft.term()),
        (StateRole::Candidate, 2)
    );
    assert!(drain(&mut node).is_empty());
}

/// A member counts by the newest configuration its log holds, applied or not (`docs/raft.md`
/// §3.5): told to campaign while a change that removed its leader is in its log, committed and
/// not applied, or not committed at all, it campaigns at once and asks only the voters the change
/// left. What its owner is told stays what the owner applied.
#[test]
fn one_told_to_campaign_counts_by_the_change_its_log_holds_applied_or_not() {
    use crate::proto::ConfChangeType;
    use crate::wire::Record;
    let change = ConfChangeV2 {
        changes: vec![ConfChangeSingle {
            change_type: ConfChangeType::RemoveNode,
            node_id: 1,
        }],
        ..Default::default()
    };
    let removal = Entry {
        entry_type: EntryType::EntryConfChangeV2,
        index: 4,
        term: 1,
        data: change.encode_to_vec(),
        ..Entry::default()
    };
    for commit in [3, 4] {
        let mut node = follower();
        let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
        append.index = 3;
        append.log_term = 1;
        append.commit = commit;
        append.entries = vec![removal.clone()];
        node.step(append).unwrap();
        assert_eq!(node.raft.configuration().voters(), [2, 3]);
        assert_eq!(node.raft.applied_configuration().voters(), [1, 2, 3]);
        drain(&mut node);
        node.step(answer(MessageType::MsgTimeoutNow, 1, 2, 1))
            .unwrap();
        assert_eq!(
            (node.raft.state(), node.raft.term()),
            (StateRole::Candidate, 2),
            "commit {commit}"
        );
        let asked = drain(&mut node);
        // The one that left is not asked.
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].to, 3);
        assert_eq!(asked[0].context, proto::CAMPAIGN_TRANSFER);
        // The owner is told what it applies.
        let stated = node.apply_conf_change(&change).unwrap();
        assert_eq!(stated.voters, vec![2, 3]);
        assert_eq!(node.raft.applied_configuration().voters(), [2, 3]);
    }
}

/// A campaign supersedes the vote requests of the member's earlier campaigns that are still
/// waiting to be taken: each asked every voter, and the campaign after it asks each again, so
/// an answer to one the member gave up can win it nothing. A member whose writes stay out for
/// many election timeouts while its owner ticks it, a device stalled, then sends one
/// campaign's requests when a `Ready` takes them again, not one campaign's for every timeout:
/// mantle's range replica on the durable shell sent 234 at once, two for each of 117
/// campaigns, after a hundred of the longest timeouts with three writes out (mantle
/// `docs/design/replica.md` §3).
#[test]
fn a_campaign_supersedes_the_requests_of_those_before_it_still_waiting() {
    let mut node = follower();
    let timeout = node.raft.randomized_election_timeout();
    // No `Ready` is taken through a hundred of the longest timeouts the core draws.
    for _ in 0..100 * 2 * timeout {
        node.tick().unwrap();
    }
    let asked: Vec<(MessageType, u64)> = node
        .raft
        .messages()
        .iter()
        .filter(|m| {
            matches!(
                m.msg_type,
                MessageType::MsgRequestPreVote | MessageType::MsgRequestVote
            )
        })
        .map(|m| (m.msg_type, m.to))
        .collect();
    assert_eq!(
        asked,
        [
            (MessageType::MsgRequestPreVote, 1),
            (MessageType::MsgRequestPreVote, 3)
        ]
    );
    // What waits still adds up to its counter.
    node.raft.msgs.check().unwrap();
}

/// A follower given patience campaigns only once its patience has passed
/// beyond its election timeout; given none, at its timeout.
#[test]
fn a_follower_waits_its_patience_before_it_campaigns() {
    let mut patient = follower();
    patient.raft.set_patience(7);
    assert_eq!(patient.raft.patience(), 7);
    let timeout = patient.raft.randomized_election_timeout();
    for _ in 0..timeout + 6 {
        patient.tick().unwrap();
    }
    assert_eq!(patient.raft.state(), StateRole::Follower);
    assert!(drain(&mut patient).is_empty());
    patient.tick().unwrap();
    assert_ne!(patient.raft.state(), StateRole::Follower);
    let mut prompt = follower();
    let timeout = prompt.raft.randomized_election_timeout();
    for _ in 0..timeout - 1 {
        prompt.tick().unwrap();
    }
    assert_eq!(prompt.raft.state(), StateRole::Follower);
    prompt.tick().unwrap();
    assert_ne!(prompt.raft.state(), StateRole::Follower);
}

#[test]
fn a_read_asked_by_two_members_under_one_context_answers_both() {
    let mut node = leader();
    let mut append = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    append.index = 1;
    node.step(append).unwrap();
    drain(&mut node);
    // Two followers forward a read under the same context: one read waits,
    // with two askers.
    for from in [2u64, 3] {
        let mut asked = answer(MessageType::MsgReadIndex, from, 1, 1);
        asked.entries = vec![Entry {
            data: b"same".to_vec(),
            ..Entry::default()
        }];
        node.step(asked).unwrap();
    }
    assert_eq!(node.raft.pending_read_count(), 1);
    drain(&mut node);
    let mut heartbeat = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    heartbeat.context = round_answer(b"same", 1);
    node.step(heartbeat).unwrap();
    // The quorum confirms the read once, and each asker is answered.
    let answers: Vec<(u64, u64, Vec<u8>)> = drain(&mut node)
        .into_iter()
        .filter(|message| message.msg_type == MessageType::MsgReadIndexResp)
        .map(|message| {
            (
                message.to,
                message.index,
                message
                    .entries
                    .first()
                    .map(|entry| entry.data.clone())
                    .unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        answers,
        vec![(2, 1, b"same".to_vec()), (3, 1, b"same".to_vec())]
    );
    assert_eq!(node.raft.pending_read_count(), 0);
}

/// With readies taken ahead (R-4) a proposal is appended while a write is
/// out. What a notice makes durable, for an owner that does not keep it
/// (`RawNode::on_persist`), is dropped where it was held, and the log's
/// vector keeps its room: the next proposal lands without growing it again.
#[test]
fn a_notice_leaves_the_log_its_room_for_the_next_proposal() {
    let mut node = leader_with(with_depth(1, 2));
    node.propose(vec![], b"a".to_vec()).unwrap();
    let first = node.ready().unwrap();
    let mut written = first.entries().to_vec();
    node.advance_issued(first).unwrap();
    for data in [b"b", b"c", b"d", b"e", b"f", b"g", b"h"] {
        node.propose(vec![], data.to_vec()).unwrap();
    }
    let second = node.ready().unwrap();
    written.extend_from_slice(second.entries());
    let number = second.number();
    node.advance_issued(second).unwrap();
    let room = node.raft.log().unstable.entries.capacity();
    assert!(room >= 8);
    node.store_mut().append(&written);
    node.on_persist(number).unwrap();
    assert!(node.raft.log().unstable.entries.is_empty());
    assert_eq!(node.raft.log().unstable.entries.capacity(), room);
    node.propose(vec![], b"i".to_vec()).unwrap();
    assert_eq!(node.raft.log().unstable.entries.len(), 1);
    assert_eq!(node.raft.log().unstable.entries.capacity(), room);
}

/// The vector an owner empties and gives back is the member's next queue of
/// messages, room and all; one with more room than the bound is dropped.
#[test]
fn messages_given_back_are_the_next_queue() {
    let mut node = leader();
    node.tick().unwrap();
    node.tick().unwrap();
    let mut ready = node.ready().unwrap();
    let mut given = ready.take_messages();
    assert!(!given.is_empty());
    given.reserve(64);
    let room = given.capacity();
    node.advance_append(ready).unwrap();
    node.recycle_messages(given);
    node.tick().unwrap();
    node.tick().unwrap();
    let mut ready = node.ready().unwrap();
    let messages = ready.take_messages();
    assert!(!messages.is_empty());
    assert_eq!(messages.capacity(), room);
    node.advance_append(ready).unwrap();
    // More room than may ever wait is not kept.
    let mut bounded = config(1);
    bounded.limits.pending_messages = 8;
    let mut node = leader_with(bounded);
    let before = node.raft.msgs.resident_bytes();
    node.recycle_messages(Vec::with_capacity(9));
    assert_eq!(node.raft.msgs.resident_bytes(), before);
}

// slates' regression tests for terms and indexes that have no successor (mantle note 32 §2.13,
// R6; slates `docs/bugs/2026-09-30-a-saturated-term-let-two-leaders-share-it.md`, AUD-29-26).
// slates saturated a term at its last value, and a member that campaigned there led the term a
// leader already held. Here a message naming `u64::MAX` is beyond what is counted
// (`counts_beyond_bound`), so the last term and the last index a member may reach are
// `u64::MAX - 1`, and the step past either is refused before anything changes.

/// The last term or index a message may name: one less than `u64::MAX`, which no member reaches.
const LAST: u64 = u64::MAX - 1;

/// Every message the members give is stepped into the member it is to, as if they heard each
/// other at once, until none is given. A member not in `up` hears nothing and is asked nothing.
fn exchange(nodes: &mut [RawNode<Memory>], up: &[u64]) {
    for _ in 0..1_000 {
        let mut said = Vec::new();
        for id in up {
            said.extend(drain(&mut nodes[*id as usize - 1]));
        }
        if said.is_empty() {
            return;
        }
        for message in said {
            if up.contains(&message.to) {
                // What a member refuses changes nothing; the schedule goes on.
                let _ = nodes[message.to as usize - 1].step(message);
            }
        }
    }
    panic!("the members never fell quiet");
}
/// Three voters, each at `term` and having voted for no one.
fn three_at(term: u64) -> Vec<RawNode<Memory>> {
    (1..=3)
        .map(|id| {
            let mut store = Memory::with_voters(&[1, 2, 3]);
            store.hard_state = HardState {
                term,
                vote: 0,
                commit: 0,
                held_index: 0,
                held_term: 0,
            };
            RawNode::new(&config(id), store).unwrap()
        })
        .collect()
}
/// What a member is: its term, its vote and its role.
fn standing(node: &RawNode<Memory>) -> (u64, u64, StateRole) {
    (node.raft.term(), node.raft.vote(), node.raft.state())
}

/// A member elected in the last term holds it alone. Every later campaign of the others is
/// refused with nothing changed: asked of it by its owner, run out by its own timer, or ordered by
/// the leader that hands over. slates' member saturated its term at the last value and won it a
/// second time with the third voter's vote.
#[test]
fn a_term_with_no_successor_cannot_campaign_and_keeps_one_leader() {
    let mut nodes = three_at(LAST - 1);
    nodes[0].campaign().unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    assert_eq!(standing(&nodes[0]), (LAST, 1, StateRole::Leader));
    for id in [2u64, 3] {
        let node = &mut nodes[id as usize - 1];
        let before = standing(node);
        assert_eq!(before, (LAST, before.1, StateRole::Follower));
        assert_eq!(node.campaign(), Err(Error::Capacity("terms")));
        assert_eq!(standing(node), before);
        // Its own timer runs out, twice over: nothing is asked of anyone.
        for _ in 0..2 * 2 * node.raft.config().election_tick {
            node.tick().unwrap();
        }
        assert_eq!(standing(node), before);
        assert!(drain(node).is_empty());
        // The leader hands over to it: refused, and nothing moves.
        assert_eq!(
            node.step(answer(MessageType::MsgTimeoutNow, 1, id, LAST)),
            Err(Error::Capacity("terms"))
        );
        assert_eq!(standing(node), before);
        assert!(drain(node).is_empty());
    }
    let leaders: Vec<u64> = nodes
        .iter()
        .filter(|node| node.raft.state() == StateRole::Leader)
        .map(|node| node.raft.id())
        .collect();
    assert_eq!(leaders, vec![1], "one leader of the last term");
}

/// A request to be voted for in a term with no successor, or anything else that names one, is
/// refused as beyond what is counted, and changes nothing: the asker could not have reached it.
#[test]
fn a_vote_asked_for_a_term_with_no_successor_is_refused() {
    let mut nodes = three_at(LAST);
    let voter = &mut nodes[1];
    let before = standing(voter);
    for kind in [
        MessageType::MsgRequestPreVote,
        MessageType::MsgRequestVote,
        MessageType::MsgAppend,
        MessageType::MsgHeartbeat,
    ] {
        assert_eq!(
            voter.step(answer(kind, 1, 2, u64::MAX)),
            Err(Error::Violation(
                "a term or an index beyond what is counted"
            ))
        );
        assert_eq!(standing(voter), before);
        assert!(drain(voter).is_empty());
    }
    // Nor does it ask for one itself.
    assert_eq!(voter.campaign(), Err(Error::Capacity("terms")));
    assert_eq!(standing(voter), before);
}

/// A member whose log ends at the last index refuses whole an append that would run past it:
/// the log is unchanged, and no entry takes an index another holds. slates' follower noted its
/// next index with a saturating sum, and two entries shared one index.
#[test]
fn an_append_past_the_last_index_is_refused_whole() {
    for (start, sent) in [
        (LAST, vec![u64::MAX]),
        (LAST - 2, vec![LAST - 1, LAST, u64::MAX]),
    ] {
        let mut store = Memory::with_voters(&[1, 2, 3]);
        store.install(snapshot(start, 3, &[1, 2, 3]));
        store.hard_state = HardState {
            term: 3,
            vote: 1,
            commit: start,
            held_index: 0,
            held_term: 0,
        };
        let mut follower = RawNode::new(&config(2), store).unwrap();
        let hard = follower.raft.hard_state();
        let mut append = answer(MessageType::MsgAppend, 1, 2, 3);
        append.index = start;
        append.log_term = 3;
        append.commit = start;
        append.entries = sent.iter().map(|index| entry(*index, 3)).collect();
        assert_eq!(
            follower.step(append),
            Err(Error::Violation(
                "a term or an index beyond what is counted"
            ))
        );
        unchanged(&follower, &hard, start);
    }
}

/// A leader whose log ends at the last index refuses every entry more: a proposal and a change
/// alike, the log unchanged and no change taken for pending.
#[test]
fn a_leader_at_the_last_index_refuses_new_entries() {
    let mut store = Memory::with_voters(&[1]);
    store.install(snapshot(LAST - 1, 3, &[1]));
    store.hard_state = HardState {
        term: 3,
        vote: 1,
        commit: LAST - 1,
        held_index: 0,
        held_term: 0,
    };
    let mut leader = RawNode::new(&config(1), store).unwrap();
    leader.campaign().unwrap();
    drain(&mut leader);
    assert_eq!(leader.raft.state(), StateRole::Leader);
    // Its first entry took the last index.
    assert_eq!(leader.raft.log().last_index().unwrap(), LAST);
    let pending = leader.raft.pending_conf_index();
    assert_eq!(
        leader.propose(vec![], b"one more".to_vec()),
        Err(Error::Capacity("the log's indexes"))
    );
    let change = ConfChangeV2 {
        changes: vec![ConfChangeSingle {
            change_type: crate::proto::ConfChangeType::AddNode,
            node_id: 2,
        }],
        ..Default::default()
    };
    assert_eq!(
        leader.propose_conf_change(vec![], &change),
        Err(Error::Capacity("the log's indexes"))
    );
    assert_eq!(leader.raft.log().last_index().unwrap(), LAST);
    assert_eq!(leader.raft.pending_conf_index(), pending);
    assert!(drain(&mut leader).is_empty());
}

/// A member whose log already ends at the last index could not write the entry a leader's term
/// begins with: its campaign is refused before it changes anything, as a campaign for a term with
/// no successor is.
#[test]
fn a_member_with_no_index_for_a_leaders_first_entry_does_not_campaign() {
    let mut store = Memory::with_voters(&[1]);
    store.install(snapshot(LAST, 3, &[1]));
    store.hard_state = HardState {
        term: 3,
        vote: 1,
        commit: LAST,
        held_index: 0,
        held_term: 0,
    };
    let mut node = RawNode::new(&config(1), store).unwrap();
    let before = standing(&node);
    assert_eq!(node.campaign(), Err(Error::Capacity("the log's indexes")));
    assert_eq!(standing(&node), before);
    assert_eq!(node.raft.log().last_index().unwrap(), LAST);
    assert!(drain(&mut node).is_empty());
}

/// By suspicion (timing step L-2) a member with no term or no index to lead in is due for no
/// campaign: its detectors suspecting its leader arm nothing it could do, and a wake does nothing
/// and refuses nothing. hyper-durable fences a replica on any error its wake returns, so a refusal
/// here would stop a member for being at the end of what it may count.
#[test]
fn by_suspicion_a_member_with_no_successor_is_due_for_no_campaign() {
    let timing = crate::Timing {
        span: std::time::Duration::from_millis(10),
        round: std::time::Duration::from_millis(2),
        // A delay within the span and one vote round.
        election: std::time::Duration::from_millis(12),
    };
    for (term, last) in [(LAST, 0), (3, LAST)] {
        let mut store = Memory::with_voters(&[1, 2, 3]);
        if last > 0 {
            store.install(snapshot(last, 3, &[1, 2, 3]));
        }
        store.hard_state = HardState {
            term,
            vote: 1,
            commit: last,
            held_index: 0,
            held_term: 0,
        };
        let suspicion = Config {
            elections: crate::Elections::Suspicion,
            ..config(2)
        };
        let mut node = RawNode::new(&suspicion, store).unwrap();
        node.set_timing(timing).unwrap();
        // It hears its leader, and then suspects it.
        let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, term);
        beat.commit = last;
        node.step(beat).unwrap();
        node.wake(0).unwrap();
        drain(&mut node);
        node.suspect(1).unwrap();
        let before = standing(&node);
        for now in [0, 1_000_000_000, 10_000_000_000] {
            assert_eq!(node.wake(now), Ok(false), "term {term}, last {last}");
            assert_eq!(node.deadline(), None);
            assert_eq!(standing(&node), before);
            assert!(drain(&mut node).is_empty());
        }
    }
}

/// The fast track proposes and holds nothing at the last index: a leader that recovered such an
/// entry at its election would have no index for its own first entry after it. A proposal stops
/// one short, refused for the log's indexes, and a peer's proposal at the last index is a
/// violation, held nowhere. slates' fast track chose the next index with a saturating sum.
#[test]
fn the_fast_track_proposes_and_holds_nothing_at_the_last_index() {
    let fast = Config {
        fast: true,
        ..config(2)
    };
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.install(snapshot(LAST - 2, 3, &[1, 2, 3]));
    store.hard_state = HardState {
        term: 3,
        vote: 1,
        commit: LAST - 2,
        held_index: 0,
        held_term: 0,
    };
    let mut node = RawNode::new(&fast, store).unwrap();
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 3);
    beat.commit = LAST - 2;
    node.step(beat).unwrap();
    drain(&mut node);
    // One below the last index may be proposed; the last may not.
    assert_eq!(node.propose_fast(vec![], b"x".to_vec()), Ok(LAST - 1));
    assert_eq!(
        node.propose_fast(vec![], b"y".to_vec()),
        Err(Error::Capacity("the log's indexes"))
    );
    let held: Vec<u64> = node.raft.proposals().map(|entry| entry.index).collect();
    assert_eq!(held, vec![LAST - 1]);
    // A peer's proposal at the last index is refused, and not held.
    let mut proposal = answer(crate::fast::FAST_PROPOSE, 3, 2, 0);
    proposal.entries = vec![Entry {
        data: b"z".to_vec(),
        ..entry(LAST, 3)
    }];
    assert!(matches!(node.step(proposal), Err(Error::Violation(_))));
    let held: Vec<u64> = node.raft.proposals().map(|entry| entry.index).collect();
    assert_eq!(held, vec![LAST - 1]);
}

// slates' regression test for independent election draws (mantle note 32 §2.13, R7; slates
// `docs/bugs/2026-09-28-correlated-election-jitter-livelocked-a-split-vote.md`). slates drew a
// follower's jitter as `(id + attempt) mod span`: two members whose ids were congruent modulo the
// span timed out together at every attempt, and their split vote never resolved (19 s on its
// multi-region profile). Here each member draws from its own SplitMix64 stream (`Config::seed`) at
// every reset; by suspicion each arming draws anew from hyper-timing's law
// (`tests/suspicion.rs`, `every_arming_draws_anew` and
// `split_votes_resolve_and_split_exactly_when_the_law_says`).

/// Two survivors of a leader, seeded congruently modulo the span their timeouts are drawn over
/// (slates' worst case), are made to time out together; they split the vote, and every later
/// round is decided by the draws each makes anew at its campaign: one in which they draw the same
/// timeout splits again, and the first in which they differ elects the one that drew the shorter,
/// at exactly its timeout. Every round is predicted from the draws before it runs, and the group
/// elects within the rounds the test allows.
#[test]
fn survivors_whose_timeouts_collide_elect_at_the_first_round_their_draws_differ() {
    let span = config(1).election_tick as u64;
    let seeded = |id: u64, seed: u64| Config { seed, ..config(id) };
    let mut nodes: Vec<RawNode<Memory>> = [(1, 1), (2, 7), (3, 7 + span)]
        .into_iter()
        .map(|(id, seed)| RawNode::new(&seeded(id, seed), Memory::with_voters(&[1, 2, 3])).unwrap())
        .collect();
    nodes[0].campaign().unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    assert_eq!(nodes[0].raft.state(), StateRole::Leader);
    // The leader is gone. Both survivors heard it last at the same moment, and are made to time
    // out together (a harness that orders elections).
    let survivors = [2u64, 3];
    for id in survivors {
        let node = &mut nodes[id as usize - 1];
        assert_eq!(node.raft.election_elapsed(), 0);
        node.raft.set_randomized_election_timeout(15).unwrap();
    }
    let (mut splits, mut rounds) = (0, 0);
    loop {
        rounds += 1;
        assert!(rounds <= 64, "no round elected: the draws stay together");
        let drawn: Vec<usize> = survivors
            .iter()
            .map(|id| nodes[*id as usize - 1].raft.randomized_election_timeout())
            .collect();
        let term = nodes[1].raft.term();
        assert_eq!(nodes[2].raft.term(), term);
        let first = *drawn.iter().min().unwrap();
        // Ticks in lockstep, everything said heard at once, until a member campaigns.
        for _ in 0..first {
            for id in survivors {
                nodes[id as usize - 1].tick().unwrap();
            }
            exchange(&mut nodes, &survivors);
        }
        let roles: Vec<StateRole> = survivors
            .iter()
            .map(|id| nodes[*id as usize - 1].raft.state())
            .collect();
        for id in survivors {
            assert_eq!(nodes[id as usize - 1].raft.term(), term + 1);
        }
        if drawn[0] == drawn[1] {
            // Together: each was granted the other's pre-vote, and then refused its vote.
            assert_eq!(roles, vec![StateRole::Candidate; 2], "round {rounds}");
            splits += 1;
            continue;
        }
        let shorter = if drawn[0] < drawn[1] { 2 } else { 3 };
        let leader = survivors
            .iter()
            .copied()
            .find(|id| nodes[*id as usize - 1].raft.state() == StateRole::Leader);
        assert_eq!(leader, Some(shorter), "round {rounds}: drawn {drawn:?}");
        break;
    }
    assert!(splits >= 1, "the forced round split");
}

// slates' regression tests for leases (mantle note 32 §2.13, R4; slates
// `docs/bugs/2026-09-29-a-yielding-voter-refused-the-voter-it-yielded-to.md`). slates cleared a
// follower's belief in its leader only at its own campaign, so a voter that yielded its timeout to a
// more central one kept its lease and refused the very voter it yielded to. The thesis's rule
// (§4.2.3, etcd's `inLease`): a member refuses a vote only within the minimum election timeout of
// hearing from a current leader, whatever its own timer does.

/// Steps every member in `up` one tick, and then lets them hear each other at once; the members
/// that campaigned in it.
fn tick_all(nodes: &mut [RawNode<Memory>], up: &[u64]) -> Vec<u64> {
    let mut campaigned = Vec::new();
    for id in up {
        let node = &mut nodes[*id as usize - 1];
        let before = node.raft.state();
        node.tick().unwrap();
        let after = node.raft.state();
        if before == StateRole::Follower && after != StateRole::Follower {
            campaigned.push(*id);
        }
    }
    exchange(nodes, up);
    campaigned
}
/// Three voters led by 1 in term 1, every member holding its log; then 1 is gone.
fn led_three(priorities: [i64; 3]) -> Vec<RawNode<Memory>> {
    let mut nodes: Vec<RawNode<Memory>> = (1..=3)
        .map(|id| {
            let config = Config {
                priority: priorities[id as usize - 1],
                ..config(id)
            };
            RawNode::new(&config, Memory::with_voters(&[1, 2, 3])).unwrap()
        })
        .collect();
    nodes[0].campaign().unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    assert_eq!(nodes[0].raft.state(), StateRole::Leader);
    nodes[0].propose(vec![], b"entry".to_vec()).unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    // The leader's heartbeat carries its commit to both, the last they hear of it.
    nodes[0].ping().unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    for id in [2usize, 3] {
        assert_eq!(nodes[id - 1].raft.election_elapsed(), 0);
        assert_eq!(nodes[id - 1].raft.leader_id(), 1);
    }
    nodes
}

/// slates' `the_most_central_survivor_wins_its_first_campaign`, as this core states priorities: the
/// leader is lost; the survivor it outranks would time out first, but its owner gives it patience
/// past its timeout (slates' yield: one timeout per voter that outranks it), and the most central
/// survivor campaigns at its own. The yielding voter has not heard a leader for the minimum election
/// timeout, so it grants the pre-vote and the vote, and the most central survivor leads at its first
/// campaign, the only campaign of the group. Before slates' fix the central survivor was refused at
/// its first two campaigns and the outranked one led.
#[test]
fn the_most_central_survivor_wins_its_first_campaign() {
    let mut nodes = led_three([0, 2, 1]);
    let election = nodes[1].raft.config().election_tick;
    nodes[1]
        .raft
        .set_randomized_election_timeout(2 * election - 1)
        .unwrap();
    nodes[2]
        .raft
        .set_randomized_election_timeout(election)
        .unwrap();
    nodes[2].raft.set_patience(2 * election);
    let mut campaigns = Vec::new();
    for tick in 1..=4 * election {
        campaigns.extend(
            tick_all(&mut nodes, &[2, 3])
                .into_iter()
                .map(|id| (tick, id)),
        );
        if nodes[1].raft.state() == StateRole::Leader {
            break;
        }
    }
    assert_eq!(nodes[1].raft.state(), StateRole::Leader, "{campaigns:?}");
    assert_eq!(campaigns, vec![(2 * election - 1, 2)]);
}

/// A member whose timeout runs out while a change it committed is not yet applied campaigns on
/// the configuration its log holds (`docs/raft.md` §3.4): an owner whose commit fence holds the
/// change (`RawNode::pause_apply`, `docs/durable.md` §4.1) no longer holds its member's campaign
/// back at a leader's loss.
#[test]
fn a_member_whose_owner_holds_a_change_campaigns_by_it() {
    let mut nodes = led_three([0, 0, 0]);
    let election = nodes[1].raft.config().election_tick;
    // Member 3's owner holds what it is given to apply; a change is committed everywhere.
    nodes[2].pause_apply();
    let change = ConfChangeV2 {
        changes: vec![ConfChangeSingle {
            change_type: crate::proto::ConfChangeType::AddLearnerNode,
            node_id: 4,
        }],
        ..Default::default()
    };
    nodes[0].propose_conf_change(vec![], &change).unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    nodes[0].ping().unwrap();
    exchange(&mut nodes, &[1, 2, 3]);
    let committed = nodes[0].raft.log().committed();
    assert_eq!(nodes[2].raft.log().committed(), committed);
    assert!(nodes[2].raft.log().applied() < committed);
    assert!(nodes[2].raft.configuration().learners().contains(&4));
    // 1 is gone. 3 runs out first and campaigns; 2 runs out later.
    nodes[2]
        .raft
        .set_randomized_election_timeout(election)
        .unwrap();
    nodes[1]
        .raft
        .set_randomized_election_timeout(election + election / 2)
        .unwrap();
    let mut campaigns = Vec::new();
    for tick in 1..=2 * election {
        campaigns.extend(
            tick_all(&mut nodes, &[2, 3])
                .into_iter()
                .map(|id| (tick, id)),
        );
        if nodes[2].raft.state() == StateRole::Leader {
            break;
        }
    }
    assert_eq!(nodes[2].raft.state(), StateRole::Leader, "{campaigns:?}");
    assert_eq!(campaigns, vec![(election, 3)]);
}

/// The lease still holds where the thesis says it does: a member that heard its leader within the
/// minimum election timeout refuses a pre-vote (Ongaro §4.2.3, §9.6), whatever its own timer drew.
#[test]
fn a_member_that_heard_its_leader_within_the_minimum_timeout_refuses() {
    let mut nodes = led_three([0, 0, 0]);
    let election = nodes[1].raft.config().election_tick;
    nodes[2]
        .raft
        .set_randomized_election_timeout(2 * election - 1)
        .unwrap();
    for _ in 0..election - 1 {
        nodes[2].tick().unwrap();
    }
    // 2 is told to campaign by its owner one tick inside 3's lease.
    nodes[1].campaign().unwrap();
    exchange(&mut nodes, &[2, 3]);
    assert_eq!(nodes[2].raft.state(), StateRole::Follower);
    assert_eq!(nodes[2].raft.term(), 1);
    assert_ne!(nodes[1].raft.state(), StateRole::Leader);
}

// slates' regression tests for votes across a change (mantle note 32 §2.13, R5; slates
// `docs/bugs/2026-09-29-a-member-that-missed-its-promotion-refused-every-election.md`). slates'
// member refused a vote when its own configuration did not name it a voter, and kept the lease of a
// leader it heard as a learner for good; a member promoted by entries committed without it then
// refused every election of the voter that held the promotion. Thesis §4.1: "servers process
// incoming RPC requests without consulting their current configurations"; the candidate's
// configuration decides whether a vote counts.

/// Persists and applies what there is, as `drain` does, applying every committed change of the
/// configuration as its owner would; the messages.
fn drain_applying(node: &mut RawNode<Memory>) -> Vec<Message> {
    use crate::wire::Record;
    let mut messages = Vec::new();
    while node.has_ready() {
        let mut ready: Ready = node.ready().unwrap();
        let entries = ready.entries().to_vec();
        node.store_mut().append(&entries);
        if let Some(hard) = ready.hard_state() {
            let hard = *hard;
            node.store_mut().hard_state = hard;
        }
        messages.extend(ready.take_held_messages());
        messages.extend(ready.take_messages());
        messages.extend(ready.take_persisted_messages());
        let mut committed = ready.take_committed_entries();
        let mut light = node.advance_append(ready).unwrap();
        messages.extend(light.take_messages());
        committed.extend(light.take_committed_entries());
        for entry in &committed {
            if entry.entry_type == EntryType::EntryConfChangeV2 {
                let change = if entry.data.is_empty() {
                    ConfChangeV2::default()
                } else {
                    ConfChangeV2::decode(&entry.data).unwrap()
                };
                let state = node.apply_conf_change(&change).unwrap();
                node.store_mut().configuration = state;
            }
        }
        if let Some(last) = committed.last() {
            node.advance_apply_to(last.index).unwrap();
        }
    }
    messages
}
/// As `exchange`, applying every committed change.
fn exchange_applying(nodes: &mut [RawNode<Memory>], up: &[u64]) {
    for _ in 0..1_000 {
        let mut said = Vec::new();
        for id in up {
            said.extend(drain_applying(&mut nodes[*id as usize - 1]));
        }
        if said.is_empty() {
            return;
        }
        for message in said {
            if up.contains(&message.to) {
                let _ = nodes[message.to as usize - 1].step(message);
            }
        }
    }
    panic!("the members never fell quiet");
}

/// slates' `a_member_that_missed_its_promotion_still_votes_for_a_candidate_that_has_it`: B leads
/// {A, B} and moves the group to {A, B, C} through the joint and final configurations, each
/// committed with A's acknowledgement alone; C, which knows only {A, B} and so is no voter by its own
/// configuration, hears none of it. B is lost and A campaigns: C grants the pre-vote and the vote,
/// and A, whose configuration names C a voter, leads by it. On ticks where C never heard a leader,
/// and where it heard B as a learner and its lease lapses at the minimum election timeout; by
/// suspicion where it heard B as a learner and its lease lapses when its detectors suspect B.
#[test]
fn a_member_that_missed_its_promotion_still_votes_for_a_candidate_that_has_it() {
    let timing = crate::Timing {
        span: std::time::Duration::from_millis(10),
        round: std::time::Duration::from_millis(2),
        // A delay within the span and one vote round.
        election: std::time::Duration::from_millis(12),
    };
    for (heard_as_learner, suspicion) in [(false, false), (true, false), (true, true)] {
        let (a, b, c) = (1u64, 2u64, 3u64);
        let mut nodes: Vec<RawNode<Memory>> = (1..=3)
            .map(|id| {
                let mut store = Memory::with_voters(&[a, b]);
                if heard_as_learner {
                    store.configuration.learners = vec![c];
                }
                let elections = if suspicion {
                    crate::Elections::Suspicion
                } else {
                    crate::Elections::Ticks
                };
                let mut node = RawNode::new(
                    &Config {
                        elections,
                        ..config(id)
                    },
                    store,
                )
                .unwrap();
                if suspicion {
                    node.set_timing(timing).unwrap();
                }
                node
            })
            .collect();
        nodes[b as usize - 1].campaign().unwrap();
        let first = if heard_as_learner {
            vec![a, b, c]
        } else {
            vec![a, b]
        };
        exchange_applying(&mut nodes, &first);
        assert_eq!(nodes[b as usize - 1].raft.state(), StateRole::Leader);
        if heard_as_learner {
            assert_eq!(nodes[c as usize - 1].raft.leader_id(), b);
        }
        // The joint change and the one that leaves it, committed with A alone.
        let promote = ConfChangeV2 {
            transition: crate::proto::ConfChangeTransition::Explicit,
            changes: vec![ConfChangeSingle {
                change_type: crate::proto::ConfChangeType::AddNode,
                node_id: c,
            }],
            ..Default::default()
        };
        nodes[b as usize - 1]
            .propose_conf_change(vec![], &promote)
            .unwrap();
        exchange_applying(&mut nodes, &[a, b]);
        nodes[b as usize - 1]
            .propose_conf_change(vec![], &ConfChangeV2::default())
            .unwrap();
        exchange_applying(&mut nodes, &[a, b]);
        nodes[b as usize - 1].ping().unwrap();
        exchange_applying(&mut nodes, &[a, b]);
        let configuration = nodes[a as usize - 1].raft.configuration();
        assert!(configuration.votes(c) && !configuration.is_joint());
        assert!(!nodes[c as usize - 1].raft.configuration().votes(c));
        // B is lost. A's and C's leases of it lapse; A campaigns.
        if suspicion {
            for id in [a, c] {
                nodes[id as usize - 1].suspect(b).unwrap();
                drain_applying(&mut nodes[id as usize - 1]);
            }
        } else {
            let election = nodes[a as usize - 1].raft.config().election_tick;
            for _ in 0..election {
                for id in [a, c] {
                    nodes[id as usize - 1].tick().unwrap();
                    drain_applying(&mut nodes[id as usize - 1]);
                }
            }
        }
        nodes[a as usize - 1].campaign().unwrap();
        exchange_applying(&mut nodes, &[a, c]);
        assert_eq!(
            nodes[a as usize - 1].raft.state(),
            StateRole::Leader,
            "heard as a learner: {heard_as_learner}, by suspicion: {suspicion}"
        );
        assert_eq!(nodes[c as usize - 1].raft.vote(), a);
    }
}

/// slates' `a_member_outside_its_configuration_never_campaigns_and_its_vote_counts_nowhere_else`: a
/// member its configuration does not name never campaigns, on its timer or asked; it answers a vote
/// request as any server does, and the candidate, whose configuration does not name it either,
/// counts its grant toward nothing: it still needs a voter of its own.
#[test]
fn a_member_outside_its_configuration_never_campaigns_and_its_vote_counts_nowhere_else() {
    let mut nodes: Vec<RawNode<Memory>> = (1..=4)
        .map(|id| RawNode::new(&config(id), Memory::with_voters(&[1, 2, 3])).unwrap())
        .collect();
    let stranger = 4usize;
    assert_eq!(nodes[stranger - 1].campaign(), Err(Error::NotPromotable));
    for _ in 0..4 * nodes[stranger - 1].raft.config().election_tick {
        nodes[stranger - 1].tick().unwrap();
    }
    assert_eq!(nodes[stranger - 1].raft.state(), StateRole::Follower);
    assert!(drain(&mut nodes[stranger - 1]).is_empty());
    // 1 asks 4 alone, which grants; 1 is not elected by it.
    nodes[0].campaign().unwrap();
    let mut asked = drain(&mut nodes[0])
        .into_iter()
        .find(|message| message.msg_type == MessageType::MsgRequestPreVote)
        .unwrap();
    asked.to = 4;
    nodes[stranger - 1].step(asked).unwrap();
    let answers = drain(&mut nodes[stranger - 1]);
    assert_eq!(answers.len(), 1);
    assert!(!answers[0].reject, "it answers as any server does");
    for answer in answers {
        let _ = nodes[0].step(answer);
    }
    assert_eq!(nodes[0].raft.state(), StateRole::PreCandidate);
    assert_eq!(
        nodes[0].raft.term(),
        0,
        "a grant from outside counts for nothing"
    );
}

// slates' regression tests for replication against compaction (mantle note 32 §2.13, R20, with
// R19's conflict hints; slates `docs/bugs/2026-09-28-a-late-append-could-land-compacted-entries-on-a-log.md`).
// slates' follower appended a late append's entries below its snapshot at the end of its log, backed
// up one entry a refusal, let late replies move progress back, and credited a snapshot's recipient
// with the leader's own later snapshot.

/// A member at `term` whose log holds entries of the terms `terms` from index 1, and voters 1 to 3.
fn holding(id: u64, term: u64, terms: &[u64]) -> RawNode<Memory> {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    let entries: Vec<Entry> = terms
        .iter()
        .enumerate()
        .map(|(at, term)| entry(at as u64 + 1, *term))
        .collect();
    store.append(&entries);
    store.hard_state = HardState {
        term,
        vote: 0,
        commit: 0,
        held_index: 0,
        held_term: 0,
    };
    RawNode::new(&config(id), store).unwrap()
}
/// Member 1 holding `terms`, elected by member 3's vote alone, its first entry appended.
fn elected_holding(term: u64, terms: &[u64]) -> RawNode<Memory> {
    let mut leader = holding(1, term, terms);
    leader.campaign().unwrap();
    drain(&mut leader);
    leader
        .step(answer(
            MessageType::MsgRequestPreVoteResponse,
            3,
            1,
            term + 1,
        ))
        .unwrap();
    drain(&mut leader);
    leader
        .step(answer(MessageType::MsgRequestVoteResponse, 3, 1, term + 1))
        .unwrap();
    assert_eq!(leader.raft.state(), StateRole::Leader);
    leader
}
/// What the leader sends `to` now; if nothing, what a beat of its clock sends (a member whose probe
/// went unanswered is probed again once a beat has passed, `HeartbeatAnswers::Position`).
fn sent_to(leader: &mut RawNode<Memory>, to: u64) -> Vec<Message> {
    let sent: Vec<Message> = drain(leader)
        .into_iter()
        .filter(|message| message.to == to)
        .collect();
    if !sent.is_empty() {
        return sent;
    }
    for _ in 0..leader.raft.config().heartbeat_tick {
        leader.tick().unwrap();
    }
    drain(leader)
        .into_iter()
        .filter(|message| message.to == to)
        .collect()
}
/// The leader's messages to `to` and `to`'s answers, back and forth until it accepts an append;
/// the refusals it took on the way. Bounded by the leader's log.
fn refusals_until_accepted(leader: &mut RawNode<Memory>, follower: &mut RawNode<Memory>) -> u64 {
    let to = follower.raft.id();
    let mut refusals = 0;
    let mut sent = sent_to(leader, to);
    for _ in 0..=leader.raft.log().last_index().unwrap() {
        for message in sent.drain(..) {
            follower.step(message).unwrap();
        }
        let answers = drain(follower);
        let refused = answers
            .iter()
            .filter(|answer| answer.msg_type == MessageType::MsgAppendResponse && answer.reject)
            .count();
        let accepted = answers
            .iter()
            .any(|answer| answer.msg_type == MessageType::MsgAppendResponse && !answer.reject);
        refusals += refused as u64;
        for answer in answers {
            leader.step(answer).unwrap();
        }
        if accepted {
            return refusals;
        }
        sent = sent_to(leader, to);
    }
    panic!("never accepted");
}
/// The leader and `follower` exchange messages until the follower holds the leader's log and its
/// commit; every append that carried entries to it, in order. Bounded by the leader's log: a round
/// for each entry, and four more for a probe, its refusal, the commit and a beat.
fn caught_up(leader: &mut RawNode<Memory>, follower: &mut RawNode<Memory>) -> Vec<Message> {
    let to = follower.raft.id();
    let mut carried = Vec::new();
    for _ in 0..=leader.raft.log().last_index().unwrap() + 4 {
        let done = follower.raft.log().last_index().unwrap()
            == leader.raft.log().last_index().unwrap()
            && follower.raft.log().committed() == leader.raft.log().committed();
        if done {
            return carried;
        }
        for message in sent_to(leader, to) {
            if message.msg_type == MessageType::MsgAppend && !message.entries.is_empty() {
                carried.push(message.clone());
            }
            follower.step(message).unwrap();
        }
        for answer in drain(follower) {
            leader.step(answer).unwrap();
        }
    }
    panic!("never caught up");
}

/// slates' `a_late_append_below_a_compacted_prefix_leaves_the_log_whole`: a late copy of an append
/// anchored below a follower's commit, after the follower compacted past its anchor, leaves the log
/// exactly as it was, and is answered with the follower's commit: every committed entry is the
/// same on every member. slates' follower pushed the compacted entries onto its log's end.
#[test]
fn a_late_append_below_a_compacted_prefix_leaves_the_log_whole() {
    let mut leader = leader();
    for value in 0..5u8 {
        leader.propose(vec![], vec![value]).unwrap();
    }
    let mut follower = RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    // The first append that carried entries to 2: its late copy comes after all the rest.
    let late = caught_up(&mut leader, &mut follower).remove(0);
    let last = leader.raft.log().last_index().unwrap();
    assert_eq!(follower.raft.log().committed(), last);
    // The follower compacts past the late copy's anchor.
    follower.store_mut().compact(last - 2, b"state".to_vec());
    let follower_config = config(2);
    let store = std::mem::take(follower.store_mut());
    let mut follower = RawNode::new(&follower_config, store).unwrap();
    let before = (
        follower.raft.log().first_index().unwrap(),
        follower.raft.log().last_index().unwrap(),
        follower.raft.hard_state(),
    );
    assert!(late.index < before.0);
    follower.step(late).unwrap();
    let answers = drain(&mut follower);
    assert_eq!(answers.len(), 1);
    assert!(!answers[0].reject);
    assert_eq!(
        answers[0].index, last,
        "it matches the leader through its commit"
    );
    let after = (
        follower.raft.log().first_index().unwrap(),
        follower.raft.log().last_index().unwrap(),
        follower.raft.hard_state(),
    );
    assert_eq!(after, before, "the log is exactly as it was");
}

/// slates' `an_empty_follower_is_found_in_one_refusal` (thesis §4.2.1, Raft §5.3): a follower whose
/// log does not reach the leader's previous index says where its log ends, and the leader backs up
/// to it in one round trip: an empty follower behind twenty entries costs one refusal, not twenty.
#[test]
fn an_empty_follower_is_found_in_one_refusal() {
    let mut leader = elected_holding(1, &[1; 20]);
    let mut follower = RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    follower
        .step(answer(MessageType::MsgHeartbeat, 1, 2, 2))
        .unwrap();
    drain(&mut follower);
    assert_eq!(refusals_until_accepted(&mut leader, &mut follower), 1);
    assert_eq!(follower.raft.log().last_index().unwrap(), 21);
}

/// slates' `a_stale_terms_run_is_skipped_in_one_refusal` (Raft §5.3): a follower holding a run of a
/// stale term names the term and where it may still agree, so the leader skips the whole run in one
/// round trip: eight diverged entries cost one refusal, not eight, and the follower's log ends as
/// the leader's.
#[test]
fn a_stale_terms_run_is_skipped_in_one_refusal() {
    let mut leader = elected_holding(3, &[1, 1, 3, 3, 3, 3, 3, 3, 3, 3]);
    let mut follower = holding(2, 2, &[1, 1, 2, 2, 2, 2, 2, 2, 2, 2]);
    assert_eq!(refusals_until_accepted(&mut leader, &mut follower), 1);
    assert_eq!(
        crate::raft::held(&follower.raft),
        crate::raft::held(&leader.raft)
    );
}

/// slates' `late_replies_never_move_progress_back` (thesis §3.5): after a follower matched through
/// ten, a late success through four and a late refusal hinting at the log's start leave its progress
/// where it was, and the next append to it is anchored at ten.
#[test]
fn late_replies_never_move_progress_back() {
    let mut leader = leader();
    for value in 0..9u8 {
        leader.propose(vec![], vec![value]).unwrap();
    }
    let mut follower = RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    caught_up(&mut leader, &mut follower);
    let progress = |leader: &RawNode<Memory>| {
        let progress = leader.raft.tracker().get(2).unwrap();
        (progress.matched, progress.next_index)
    };
    assert_eq!(progress(&leader), (10, 11));
    let mut late = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    late.index = 4;
    leader.step(late).unwrap();
    let mut refused = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    refused.index = 3;
    refused.reject = true;
    refused.reject_hint = 0;
    leader.step(refused).unwrap();
    assert_eq!(progress(&leader), (10, 11));
    drain(&mut leader);
    leader.propose(vec![], b"next".to_vec()).unwrap();
    let next = drain(&mut leader)
        .into_iter()
        .find(|message| message.to == 2 && message.msg_type == MessageType::MsgAppend)
        .unwrap();
    assert_eq!(next.index, 10);
}

/// slates' `a_snapshot_reply_credits_what_the_follower_holds`: the leader credits a snapshot's
/// recipient with what the recipient says it holds, never with the leader's own snapshot when the
/// answer arrives. A leader that compacted further while the snapshot was on its way owes the
/// follower the newer one, and sends it.
#[test]
fn a_snapshot_reply_credits_what_the_follower_holds() {
    let mut leader = leader();
    for value in 0..3u8 {
        leader.propose(vec![], vec![value]).unwrap();
    }
    let mut b = RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    caught_up(&mut leader, &mut b);
    assert_eq!(leader.raft.log().committed(), 4);
    drain(&mut leader);
    // The leader compacts through 3; C is empty, and is probed into needing the snapshot.
    leader.store_mut().compact(3, b"state-3".to_vec());
    let mut c = RawNode::new(&config(3), Memory::with_voters(&[1, 2, 3])).unwrap();
    leader.ping().unwrap();
    let mut snapshot = None;
    for _ in 0..8 {
        for message in drain(&mut leader) {
            if message.to != 3 {
                continue;
            }
            if message.msg_type == MessageType::MsgSnapshot {
                snapshot = Some(message);
            } else {
                c.step(message).unwrap();
            }
        }
        if snapshot.is_some() {
            break;
        }
        for answer in drain(&mut c) {
            leader.step(answer).unwrap();
        }
    }
    let snapshot = snapshot.expect("C was sent the snapshot");
    assert_eq!(
        proto::snapshot_index(snapshot.snapshot.as_ref().unwrap()),
        3
    );
    c.step(snapshot).unwrap();
    let answers = drain(&mut c);
    let answer = answers
        .iter()
        .find(|answer| answer.msg_type == MessageType::MsgAppendResponse)
        .unwrap()
        .clone();
    assert_eq!(answer.index, 3);
    // Meanwhile the leader compacts through 4.
    leader.store_mut().compact(4, b"state-4".to_vec());
    leader.step(answer).unwrap();
    assert_eq!(leader.raft.tracker().get(3).unwrap().matched, 3);
    let again = drain(&mut leader)
        .into_iter()
        .find(|message| message.to == 3 && message.msg_type == MessageType::MsgSnapshot)
        .expect("C holds only through 3, below the leader's snapshot at 4");
    assert_eq!(proto::snapshot_index(again.snapshot.as_ref().unwrap()), 4);
}

// slates' out-of-order acknowledgement within a term (mantle note 32 R17; slates
// `docs/wip/research/consensus-enhancements.md` §3.5; `crate::ahead`): a member keeps a leader's
// entries that arrive ahead of a hole in its log, and takes them in when the hole is filled.

/// A leader and member 2 caught up with it, in a group of three; the leader proposes `count`
/// entries, and its appends to 2 are given back unsent.
fn ahead_of(
    config_of: impl Fn(u64) -> Config,
    count: u8,
) -> (RawNode<Memory>, RawNode<Memory>, Vec<Message>) {
    let mut leader = leader_with(config_of(1));
    let mut follower = RawNode::new(&config_of(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    caught_up(&mut leader, &mut follower);
    let mut sent = Vec::new();
    for value in 0..count {
        leader.propose(vec![], vec![value]).unwrap();
        sent.extend(
            drain(&mut leader)
                .into_iter()
                .filter(|message| message.to == 2 && message.msg_type == MessageType::MsgAppend),
        );
    }
    (leader, follower, sent)
}
/// The entries the leader's appends among `messages` carry to member 2.
fn carried(messages: &[Message]) -> Vec<u64> {
    messages
        .iter()
        .filter(|message| message.to == 2 && message.msg_type == MessageType::MsgAppend)
        .flat_map(|message| message.entries.iter().map(|entry| entry.index))
        .collect()
}

/// slates' `a_follower_buffers_the_leaders_entries_ahead_of_a_hole_and_absorbs_them`: an append that
/// arrives ahead of the one before it is refused, and its entry kept; the one before it, once it
/// arrives, is taken with the kept entry, and its answer acknowledges both.
#[test]
fn a_follower_keeps_the_leaders_entries_ahead_of_a_hole_and_takes_them_in() {
    let (_, mut follower, sent) = ahead_of(config, 2);
    assert_eq!(sent.len(), 2, "one append an entry");
    let (behind, ahead) = (sent[0].clone(), sent[1].clone());
    let last = follower.raft.log().last_index().unwrap();
    follower.step(ahead).unwrap();
    let refused = drain(&mut follower);
    assert!(
        !refused.is_empty() && refused.iter().all(|answer| answer.reject),
        "the hole at {}",
        last + 1
    );
    assert_eq!(
        follower.raft.kept_ahead().collect::<Vec<_>>(),
        vec![last + 2]
    );
    assert_eq!(follower.raft.log().last_index().unwrap(), last);
    follower.step(behind).unwrap();
    let answers = drain(&mut follower);
    assert_eq!(answers.len(), 1);
    assert!(!answers[0].reject);
    assert_eq!(answers[0].index, last + 2, "the kept entry joined the log");
    assert_eq!(follower.raft.log().last_index().unwrap(), last + 2);
    assert_eq!(follower.raft.kept_ahead().count(), 0);
    assert_eq!(follower.raft.taken_ahead(), 1);
    follower.check_accounting().unwrap();
}

/// slates' `a_lost_batch_costs_one_resend_and_the_buffered_ones_are_not_sent_again`: a leader sends
/// three appends ahead of their answers, and the first is lost. The member refuses the other two and
/// keeps their entries; the leader sends the hole's entry again, alone; the member takes the kept
/// two with it and acknowledges all three; and nothing is sent again. Under raft-rs's rule
/// (`Ahead::Refused`, the differential's) the two are sent again after the hole is filled: the
/// divergence of `docs/raft.md` §3.3.
/// The rule for what arrives ahead of a hole changes on a running member (`RawNode::set_ahead`),
/// as an owner turns R17 on once every peer can read a kept refusal: opened under raft-rs's rule a
/// member keeps nothing ahead of a hole; switched to `Ahead::Kept` it keeps the next append that
/// arrives so, says so, and takes it in when the hole fills.
#[test]
fn the_rule_for_what_arrives_ahead_changes_on_a_running_member() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 3,
        ahead: crate::Ahead::Refused,
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 3);
    let hole = carried(&sent)[0];
    let mut ahead = sent.into_iter().skip(1);
    follower.step(ahead.next().unwrap()).unwrap();
    let answers = drain(&mut follower);
    assert!(answers.iter().all(|answer| answer.reject && !answer.kept));
    assert_eq!(
        follower.raft.kept_ahead().count(),
        0,
        "raft-rs's rule keeps nothing"
    );
    follower.set_ahead(crate::Ahead::Kept);
    follower.step(ahead.next().unwrap()).unwrap();
    let answers = drain(&mut follower);
    assert!(answers.iter().all(|answer| answer.reject && answer.kept));
    assert_eq!(
        follower.raft.kept_ahead().collect::<Vec<_>>(),
        vec![hole + 2]
    );
    for answer in answers {
        leader.step(answer).unwrap();
    }
    // The leader sends the hole again; once it fills, what was kept joins the log.
    for _ in 0..4 {
        let messages: Vec<Message> = drain(&mut leader)
            .into_iter()
            .filter(|message| message.to == 2)
            .collect();
        for message in messages {
            follower.step(message).unwrap();
        }
        for answer in drain(&mut follower) {
            leader.step(answer).unwrap();
        }
    }
    assert_eq!(follower.raft.kept_ahead().count(), 0);
    assert!(follower.raft.log().last_index().unwrap() >= hole + 2);
}

#[test]
fn a_lost_append_costs_its_own_resend_and_what_was_kept_is_not_sent_again() {
    for refused in [false, true] {
        let config_of = |id: u64| Config {
            // An append an entry, three ahead of their answers.
            max_size_per_msg: 1,
            max_inflight_msgs: 3,
            ahead: if refused {
                crate::Ahead::Refused
            } else {
                crate::Ahead::Kept
            },
            ..config(id)
        };
        let (mut leader, mut follower, sent) = ahead_of(config_of, 3);
        assert_eq!(carried(&sent).len(), 3, "three appends, one entry each");
        let hole = carried(&sent)[0];
        // The first is lost; the other two are refused.
        for append in sent.into_iter().skip(1) {
            follower.step(append).unwrap();
        }
        let answers = drain(&mut follower);
        assert!(answers.iter().all(|answer| answer.reject));
        let kept: Vec<u64> = follower.raft.kept_ahead().collect();
        let expected = if refused {
            vec![]
        } else {
            vec![hole + 1, hole + 2]
        };
        assert_eq!(kept, expected);
        for answer in answers {
            leader.step(answer).unwrap();
        }
        let resend = drain(&mut leader);
        assert_eq!(carried(&resend), vec![hole], "the hole's entry, alone");
        for message in resend.into_iter().filter(|message| message.to == 2) {
            follower.step(message).unwrap();
        }
        for answer in drain(&mut follower) {
            if !refused {
                assert_eq!(answer.index, hole + 2, "the kept two joined the log");
            }
            leader.step(answer).unwrap();
        }
        // What follows, until the member holds the leader's log.
        let mut after = Vec::new();
        for _ in 0..4 {
            let messages: Vec<Message> = drain(&mut leader)
                .into_iter()
                .filter(|message| message.to == 2)
                .collect();
            after.extend(carried(&messages));
            for message in messages {
                follower.step(message).unwrap();
            }
            for answer in drain(&mut follower) {
                leader.step(answer).unwrap();
            }
        }
        assert_eq!(follower.raft.log().last_index().unwrap(), hole + 2);
        let again = if refused {
            vec![hole + 1, hole + 2]
        } else {
            vec![]
        };
        assert_eq!(after, again, "refused: {refused}");
    }
}

/// A member that kept appends ahead of a hole and lost them (a restart drops what it kept) refuses
/// the next append ahead of the same hole: the leader's window still holds what it took as kept,
/// and sending the holes before the refused append again would send nothing. A beat with no answer
/// for that hole has the leader probe it, as for a resend a beat leaves unanswered (seed 1,318 of the group schedules in `tests/check.rs`, 2026-10-04: a leader sent new
/// appends to such a member, each refused, for as long as the group ran).
#[test]
fn a_member_that_lost_what_it_kept_ahead_is_probed() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 8,
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 4);
    let hole = carried(&sent)[0];
    // The first is lost, the other three kept and refused; the leader sends the hole again.
    for append in sent.iter().skip(1) {
        follower.step(append.clone()).unwrap();
    }
    let mut resent = Vec::new();
    for refusal in drain(&mut follower) {
        leader.step(refusal).unwrap();
        resent.extend(
            drain(&mut leader)
                .into_iter()
                .filter(|message| message.to == 2),
        );
    }
    assert_eq!(carried(&resent), vec![hole]);
    // The member restarts, losing what it kept, and then the hole arrives: it takes the hole
    // alone, and its answer says so.
    let mut follower = RawNode::new(&config_of(2), follower.store().clone()).unwrap();
    for message in resent {
        follower.step(message).unwrap();
    }
    for answer in drain(&mut follower) {
        leader.step(answer).unwrap();
    }
    drain(&mut leader);
    assert_eq!(leader.raft.tracker().get(2).unwrap().matched, hole);
    // A new entry's append is refused ahead of the hole after the hole, and the hole is in no
    // message out. Once a beat of the leader's ticks passes with no answer for it, the next
    // heartbeat's answer has the member probed from past what it holds, and it takes all it lacks.
    leader.propose(vec![], vec![9]).unwrap();
    let mut out: Vec<Message> = drain(&mut leader)
        .into_iter()
        .filter(|message| message.to == 2)
        .collect();
    let beat = config_of(1).heartbeat_tick;
    for _ in 0..4 * beat {
        let mut answers = Vec::new();
        for message in out.drain(..) {
            follower.step(message).unwrap();
            answers.extend(drain(&mut follower));
        }
        for answer in answers {
            leader.step(answer).unwrap();
        }
        leader.tick().unwrap();
        out.extend(
            drain(&mut leader)
                .into_iter()
                .filter(|message| message.to == 2),
        );
    }
    assert_eq!(
        leader.raft.tracker().get(2).unwrap().matched,
        hole + 4,
        "the member holds every entry"
    );
}

/// The leader's half: a member that keeps what arrives ahead of a hole refuses each append it
/// keeps, and its leader sends the hole alone again, once: what it sent ahead is not sent again,
/// and each append the member kept leaves the window, as a segment the receiver says it holds
/// leaves RFC 6675's pipe. The answer to the hole frees what is left. raft-rs's leader probes from
/// the member's match and sends the window again (`Ahead::Refused`).
#[test]
fn a_refusal_sends_the_hole_alone_and_what_was_kept_leaves_the_window() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 8,
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 4);
    let hole = carried(&sent)[0];
    let window = |leader: &RawNode<Memory>| {
        let progress = leader.raft.tracker().get(2).unwrap();
        (
            progress.state,
            progress.next_index,
            progress.inflights.bytes(),
        )
    };
    let (state, next, bytes) = window(&leader);
    // One entry an append, each charged alike.
    let each = bytes / 4;
    assert_eq!(bytes, 4 * each);
    // The first is lost: the other three are kept, and each is refused.
    for append in sent.iter().skip(1) {
        follower.step(append.clone()).unwrap();
    }
    let refusals = drain(&mut follower);
    assert_eq!(refusals.len(), 3);
    assert!(
        refusals
            .iter()
            .all(|refusal| refusal.reject && refusal.reject_hint == hole - 1)
    );
    let mut resent = Vec::new();
    for refusal in refusals {
        leader.step(refusal).unwrap();
        resent.extend(
            drain(&mut leader)
                .into_iter()
                .filter(|message| message.to == 2),
        );
    }
    assert_eq!(carried(&resent), vec![hole], "the hole alone, once");
    assert_eq!(
        window(&leader),
        (state, next, each),
        "what was kept left the window; the hole's first sending is out"
    );
    assert_eq!(leader.raft.tracker().get(2).unwrap().repaired, hole);
    // The hole's entry comes: the member takes the kept three with it, and its answer frees the
    // window.
    for message in resent {
        follower.step(message).unwrap();
    }
    let answers = drain(&mut follower);
    assert_eq!(answers.last().unwrap().index, hole + 3);
    for answer in answers {
        leader.step(answer).unwrap();
    }
    let progress = leader.raft.tracker().get(2).unwrap();
    assert_eq!(
        (progress.matched, progress.inflights.count()),
        (hole + 3, 0)
    );
}

/// The hole sent again may be lost too: a beat with no answer for it, the member answering
/// heartbeats and nothing of the hole, probes it from its match, as a full window that goes
/// unanswered is.
#[test]
fn a_hole_sent_again_and_unanswered_for_a_beat_is_probed() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 8,
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 3);
    let hole = carried(&sent)[0];
    follower.step(sent[1].clone()).unwrap();
    for refusal in drain(&mut follower) {
        leader.step(refusal).unwrap();
    }
    let lost = drain(&mut leader);
    assert_eq!(carried(&lost), vec![hole], "sent again, and lost");
    let beat = leader.raft.config().heartbeat_tick;
    let mut probe = Vec::new();
    for tick in 1..=beat {
        leader.tick().unwrap();
        for message in drain(&mut leader) {
            match message.msg_type {
                MessageType::MsgHeartbeat if message.to == 2 => {
                    follower.step(message).unwrap();
                    for answer in drain(&mut follower) {
                        leader.step(answer).unwrap();
                        probe.extend(
                            drain(&mut leader)
                                .into_iter()
                                .filter(|message| message.to == 2),
                        );
                    }
                }
                _ => {}
            }
        }
        if tick < beat {
            assert!(probe.is_empty(), "tick {tick}: not before a beat");
        }
    }
    let progress = leader.raft.tracker().get(2).unwrap();
    assert_eq!(progress.state, crate::progress::ProgressState::Probe);
    assert_eq!(carried(&probe).first(), Some(&hole), "probed from the hole");
}

/// A refusal the member made before it took more still tells what it kept. Here the member kept
/// the second and fourth appends, refusing each, and the first took the second with it but not the
/// fourth, past the third, which was lost: its answer reaches the leader before the refusal of the
/// fourth. The leader sends the third again, the append that carried it first and no more, keeping
/// its window, and the member takes the fourth with it; raft-rs's leader probes from the member's
/// match and sends all that followed again.
#[test]
fn a_refusal_older_than_the_members_progress_sends_what_it_lacks_and_no_more() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 8,
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 4);
    let hole = carried(&sent)[0];
    follower.step(sent[1].clone()).unwrap();
    follower.step(sent[3].clone()).unwrap();
    let refusals = drain(&mut follower);
    assert_eq!(refusals.len(), 2);
    follower.step(sent[0].clone()).unwrap();
    let answers = drain(&mut follower);
    assert_eq!(
        answers.last().unwrap().index,
        hole + 1,
        "the fourth waits on the third"
    );
    for answer in answers {
        leader.step(answer).unwrap();
    }
    drain(&mut leader);
    let window = |leader: &RawNode<Memory>| {
        let progress = leader.raft.tracker().get(2).unwrap();
        (
            progress.state,
            progress.next_index,
            progress.inflights.count(),
        )
    };
    let before = window(&leader);
    // The refusal of the fourth: it names the end the member had, before the hole it now has.
    let late = refusals.last().unwrap().clone();
    assert_eq!((late.index, late.reject_hint), (hole + 2, hole - 1));
    leader.step(late).unwrap();
    let resent: Vec<Message> = drain(&mut leader)
        .into_iter()
        .filter(|message| message.to == 2)
        .collect();
    assert_eq!(carried(&resent), vec![hole + 2], "the third, alone");
    assert_eq!(
        window(&leader),
        before,
        "the window keeps what it sent ahead"
    );
    for message in resent {
        follower.step(message).unwrap();
    }
    assert_eq!(drain(&mut follower).last().unwrap().index, hole + 3);
}

/// Two appends of a window lost: each goes again, once, as the refusal of an append sent after it
/// arrives, not one hole a round trip; the member keeps the second resend ahead of the first hole
/// and takes everything once the first arrives.
#[test]
fn every_hole_before_what_was_kept_goes_again_at_once() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 8,
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 5);
    let hole = carried(&sent)[0];
    // The first and third are lost.
    for at in [1, 3, 4] {
        follower.step(sent[at].clone()).unwrap();
    }
    let mut repairs = Vec::new();
    for refusal in drain(&mut follower) {
        leader.step(refusal).unwrap();
        repairs.extend(
            drain(&mut leader)
                .into_iter()
                .filter(|message| message.to == 2),
        );
    }
    assert_eq!(
        carried(&repairs),
        vec![hole, hole + 2],
        "both holes, each once"
    );
    // The second arrives first and is kept; the first takes everything.
    for message in repairs.into_iter().rev() {
        follower.step(message).unwrap();
    }
    assert_eq!(drain(&mut follower).last().unwrap().index, hole + 4);
}

/// A member that keeps nothing ahead of a hole (raft-rs's rule, `Ahead::Refused`, as in a group of
/// both cores) refuses an append past its end without saying it kept it; its leader probes from
/// the member's match as raft-rs does, sends what the member dropped again, and the member catches
/// up. A leader that took every refusal for a kept append would mark the dropped ones arrived and
/// never send them.
#[test]
fn a_member_that_keeps_nothing_ahead_is_probed_and_caught_up() {
    let config_of = |id: u64| Config {
        max_size_per_msg: 1,
        max_inflight_msgs: 8,
        ahead: if id == 2 {
            crate::Ahead::Refused
        } else {
            crate::Ahead::Kept
        },
        ..config(id)
    };
    let (mut leader, mut follower, sent) = ahead_of(config_of, 3);
    // The first is lost; the other two are refused, and nothing is kept.
    for append in sent.iter().skip(1) {
        follower.step(append.clone()).unwrap();
    }
    let refusals = drain(&mut follower);
    assert!(
        refusals
            .iter()
            .all(|refusal| refusal.reject && !refusal.kept)
    );
    assert_eq!(follower.raft.kept_ahead().count(), 0);
    for refusal in refusals {
        leader.step(refusal).unwrap();
    }
    for _ in 0..16 {
        let messages: Vec<Message> = drain(&mut leader)
            .into_iter()
            .filter(|message| message.to == 2)
            .collect();
        if messages.is_empty() {
            break;
        }
        for message in messages {
            follower.step(message).unwrap();
        }
        for answer in drain(&mut follower) {
            leader.step(answer).unwrap();
        }
    }
    assert_eq!(
        follower.raft.log().last_index().unwrap(),
        leader.raft.log().last_index().unwrap()
    );
}

/// The answer that acknowledges kept entries leaves with the write that holds them: they are in
/// the `Ready`'s entries, and the answer among the messages that wait for its persistence
/// (`docs/durable.md` I2 and §10: the window's slots are in the write before the acknowledgement).
#[test]
fn what_was_kept_is_acknowledged_only_with_the_write_that_holds_it() {
    let mut node = follower_with(with_depth(2, 2));
    let append = |index: u64| {
        let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
        append.index = index - 1;
        append.log_term = 1;
        append.commit = 2;
        append.entries = vec![entry(index, 1)];
        append
    };
    // 5 arrives ahead of 4: refused, and kept.
    node.step(append(5)).unwrap();
    let mut ready = node.ready().unwrap();
    assert!(ready.entries().is_empty());
    let refusals = ready.take_persisted_messages();
    assert!(refusals.iter().all(|message| message.reject));
    node.advance_append(ready).unwrap();
    // 4 fills the hole: the write holds 4 and 5, and the answer for 5 waits for it.
    node.step(append(4)).unwrap();
    let mut ready = node.ready().unwrap();
    let written: Vec<u64> = ready.entries().iter().map(|entry| entry.index).collect();
    assert_eq!(written, vec![4, 5]);
    assert!(
        ready.messages().is_empty(),
        "nothing leaves before the write"
    );
    let answers = ready.take_persisted_messages();
    assert_eq!(answers.len(), 1);
    assert_eq!((answers[0].index, answers[0].reject), (5, false));
}

/// What a member keeps ahead of a hole is bounded as what its log holds not yet durable is
/// (`Limits::unstable_entries`): the entries nearest the hole are kept, the furthest dropped,
/// whatever order the appends arrive in.
#[test]
fn what_is_kept_ahead_of_a_hole_has_a_bound() {
    let config_of = |id: u64| {
        let mut config = Config {
            max_size_per_msg: 1,
            max_inflight_msgs: 8,
            ..config(id)
        };
        config.limits.unstable_entries = 2;
        config.limits.entries_per_message = 2;
        config
    };
    let (_, mut follower, sent) = ahead_of(config_of, 5);
    let hole = carried(&sent)[0];
    // The last first, then the others but the hole.
    for append in sent[2..].iter().rev().chain(sent[1..2].iter()) {
        follower.step(append.clone()).unwrap();
    }
    assert_eq!(
        follower.raft.kept_ahead().collect::<Vec<_>>(),
        vec![hole + 1, hole + 2]
    );
    follower.check_accounting().unwrap();
}

/// What was kept was one leader's in one term: a member that moves to a later term forgets it.
#[test]
fn what_was_kept_goes_with_its_term() {
    let (_, mut follower, sent) = ahead_of(config, 2);
    follower.step(sent[1].clone()).unwrap();
    drain(&mut follower);
    assert_eq!(follower.raft.kept_ahead().count(), 1);
    let term = follower.raft.term();
    follower
        .step(answer(MessageType::MsgHeartbeat, 3, 2, term + 1))
        .unwrap();
    assert_eq!(follower.raft.term(), term + 1);
    assert_eq!(follower.raft.kept_ahead().count(), 0);
}

// slates' learner catch-up rounds (mantle note 32 R13; Ongaro's thesis §4.2.1; `crate::catchup`).

/// Every message the members in `up` give is stepped into the member it is to, once: one round of
/// replication. A message to a member that is down is lost, and its sender's owner is told
/// (`RawNode::report_unreachable`), as a transport tells it. Whether anything was said.
fn one_round(nodes: &mut [RawNode<Memory>], up: &[u64]) -> bool {
    let mut said = Vec::new();
    for id in up {
        said.extend(drain_applying(&mut nodes[*id as usize - 1]));
    }
    let any = !said.is_empty();
    for message in said {
        if up.contains(&message.to) {
            let _ = nodes[message.to as usize - 1].step(message);
        } else if message.msg_type == MessageType::MsgAppend {
            let _ = nodes[message.from as usize - 1].report_unreachable(message.to);
        }
    }
    any
}
/// Rounds among `up` until no member says anything, and once more after a round of the leader's
/// heartbeats, whose answers send what a member it was told it lost is behind by.
fn rounds_among(nodes: &mut [RawNode<Memory>], up: &[u64]) {
    for beat in [false, true] {
        if beat && nodes[0].raft.state() == StateRole::Leader {
            nodes[0].ping().unwrap();
        }
        let mut quiet = false;
        for _ in 0..1_000 {
            if !one_round(nodes, up) {
                quiet = true;
                break;
            }
        }
        assert!(quiet, "the members never fell quiet");
    }
}
/// Voters 1, 2 and 3 led by 1 holding `entries` committed entries, and `members` in all, those past
/// 3 with empty logs that know the voters. Each append carries two entries and one is out to a
/// member at a time, as slates' drive sent its followers a batch of about two entries a period
/// (slates `raft.rs`, `GAP_BUDGET`): a member behind takes rounds to catch up.
fn group_of(entries: u8, members: u64) -> Vec<RawNode<Memory>> {
    let two_entries = 2 * proto::approximate_bytes(&Entry {
        data: vec![0],
        ..Entry::default()
    }) as u64;
    let mut nodes: Vec<RawNode<Memory>> = (1..=members)
        .map(|id| {
            let config = Config {
                max_size_per_msg: two_entries,
                max_inflight_msgs: 1,
                ..config(id)
            };
            RawNode::new(&config, Memory::with_voters(&[1, 2, 3])).unwrap()
        })
        .collect();
    nodes[0].campaign().unwrap();
    rounds_among(&mut nodes, &[1, 2, 3]);
    for value in 0..entries {
        nodes[0].propose(vec![], vec![value]).unwrap();
    }
    rounds_among(&mut nodes, &[1, 2, 3]);
    nodes[0].ping().unwrap();
    rounds_among(&mut nodes, &[1, 2, 3]);
    assert_eq!(
        nodes[2].raft.log().committed(),
        nodes[0].raft.log().last_index().unwrap()
    );
    nodes
}
fn single(kind: crate::proto::ConfChangeType, member: u64) -> ConfChangeV2 {
    ConfChangeV2 {
        changes: vec![ConfChangeSingle {
            change_type: kind,
            node_id: member,
        }],
        ..Default::default()
    }
}
/// The leader of `nodes` adds `member` as a learner, committed with the voters alone. What it
/// sent the learner meanwhile was lost, and its owner says so.
fn add_learner(nodes: &mut [RawNode<Memory>], member: u64) {
    nodes[0]
        .propose_conf_change(
            vec![],
            &single(crate::proto::ConfChangeType::AddLearnerNode, member),
        )
        .unwrap();
    rounds_among(nodes, &[1, 2, 3]);
    let configuration = nodes[0].raft.configuration();
    assert!(configuration.contains(member) && !configuration.votes(member));
}
/// The leader ticks once, and the voters exchange what follows: it stays in contact with them.
fn tick_with_voters(nodes: &mut [RawNode<Memory>]) {
    nodes[0].tick().unwrap();
    rounds_among(nodes, &[1, 2, 3]);
    assert_eq!(nodes[0].raft.state(), StateRole::Leader);
}

/// slates' `a_staged_member_counts_toward_no_commit` (thesis §4.2.1: "not yet counted towards
/// majorities"): with voters 2 and 3 silent, a learner being caught up that takes every entry
/// commits none of them.
#[test]
fn a_learner_being_caught_up_counts_toward_no_commit() {
    let mut nodes = group_of(4, 4);
    add_learner(&mut nodes, 4);
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Pending);
    nodes[0].propose(vec![], b"new".to_vec()).unwrap();
    let committed = nodes[0].raft.log().committed();
    for _ in 0..16 {
        if !one_round(&mut nodes, &[1, 4]) {
            break;
        }
    }
    assert_eq!(
        nodes[3].raft.log().last_index().unwrap(),
        nodes[0].raft.log().last_index().unwrap(),
        "the learner took every entry"
    );
    assert_eq!(nodes[0].raft.log().committed(), committed);
}

/// slates' `a_member_that_never_answers_is_aborted_and_staged_afresh_after` (thesis §4.2.1: "the
/// leader should also abort the change if the new server is unavailable"): a learner that never
/// answers is given up once a whole election passes with its lag not shrinking, exactly at the
/// minimum election timeout on ticks and not a tick before, said once; asked again, it is staged
/// afresh.
#[test]
fn a_learner_that_never_answers_is_given_up_after_an_election_and_staged_afresh() {
    let mut nodes = group_of(4, 4);
    add_learner(&mut nodes, 4);
    let election = nodes[0].raft.config().election_tick;
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Pending);
    for tick in 1..=election {
        tick_with_voters(&mut nodes);
        let expected = if tick < election {
            crate::CatchUp::Pending
        } else {
            crate::CatchUp::Aborted
        };
        assert_eq!(nodes[0].catch_up(4).unwrap(), expected, "tick {tick}");
    }
    assert_eq!(
        nodes[0].catch_up(4).unwrap(),
        crate::CatchUp::Pending,
        "staged afresh"
    );
}

/// slates' `a_round_that_spans_a_window_is_followed_by_one_that_counts`: a learner's first round
/// lasts a whole election, the learner unheard, so it does not count; the round that follows
/// ends at once, and does.
#[test]
fn a_round_that_spans_an_election_is_followed_by_one_that_counts() {
    let mut nodes = group_of(4, 4);
    add_learner(&mut nodes, 4);
    let election = nodes[0].raft.config().election_tick;
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Pending);
    for _ in 0..election {
        tick_with_voters(&mut nodes);
    }
    // The learner takes the log in one exchange: its first round ends, an election late, and the
    // next with it.
    rounds_among(&mut nodes, &[1, 2, 3, 4]);
    assert_eq!(
        nodes[3].raft.log().last_index().unwrap(),
        nodes[0].raft.log().last_index().unwrap()
    );
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Ready);
}

/// slates' `staging_ends_with_leadership`: the rounds are a leader's; one that steps down forgets
/// them and is told so.
#[test]
fn a_learners_rounds_end_with_their_leaders_term() {
    let mut nodes = group_of(4, 4);
    add_learner(&mut nodes, 4);
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Pending);
    let term = nodes[0].raft.term();
    nodes[0]
        .step(answer(MessageType::MsgHeartbeat, 2, 1, term + 1))
        .unwrap();
    assert_eq!(nodes[0].raft.state(), StateRole::Follower);
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::NotLeader);
    assert_eq!(nodes[0].catch_up(9).unwrap(), crate::CatchUp::NotLeader);
}

/// slates `docs/bugs/2026-09-30-one-lagging-member-held-back-every-council-promotion.md`: each
/// learner is judged alone. Learner 5 never answers and is given up; learner 4 catches up and is
/// ready, whatever 5 does; a voter is ready, and a stranger is no member.
#[test]
fn one_learner_that_cannot_catch_up_holds_back_none_that_has() {
    let mut nodes = group_of(4, 5);
    add_learner(&mut nodes, 4);
    add_learner(&mut nodes, 5);
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Pending);
    assert_eq!(nodes[0].catch_up(5).unwrap(), crate::CatchUp::Pending);
    rounds_among(&mut nodes, &[1, 2, 3, 4]);
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Ready);
    let election = nodes[0].raft.config().election_tick;
    for _ in 0..election {
        tick_with_voters(&mut nodes);
    }
    assert_eq!(nodes[0].catch_up(5).unwrap(), crate::CatchUp::Aborted);
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Ready);
    assert_eq!(nodes[0].catch_up(2).unwrap(), crate::CatchUp::Ready);
    assert_eq!(nodes[0].catch_up(9).unwrap(), crate::CatchUp::NotMember);
}

/// By suspicion the rounds are on the owner's clock, and an election is the time the law expects
/// one to take (`Timing::election`): a learner that never answers is given up once that much time
/// passes with its lag not shrinking, and not a nanosecond before.
#[test]
fn by_suspicion_a_learners_rounds_are_judged_on_the_owners_clock() {
    let timing = crate::Timing {
        span: std::time::Duration::from_millis(10),
        round: std::time::Duration::from_millis(2),
        // A delay within the span and one vote round.
        election: std::time::Duration::from_millis(12),
    };
    let mut nodes: Vec<RawNode<Memory>> = (1..=4)
        .map(|id| {
            let config = Config {
                elections: crate::Elections::Suspicion,
                ..config(id)
            };
            let mut node = RawNode::new(&config, Memory::with_voters(&[1, 2, 3])).unwrap();
            node.set_timing(timing).unwrap();
            node
        })
        .collect();
    nodes[0].campaign().unwrap();
    rounds_among(&mut nodes, &[1, 2, 3]);
    assert_eq!(nodes[0].raft.state(), StateRole::Leader);
    add_learner(&mut nodes, 4);
    let election = u64::try_from(timing.election.as_nanos()).unwrap();
    let start = 1_000_000_000;
    nodes[0].wake(start).unwrap();
    assert_eq!(nodes[0].catch_up(4).unwrap(), crate::CatchUp::Pending);
    for (at, expected) in [
        (start + election - 1, crate::CatchUp::Pending),
        (start + election, crate::CatchUp::Aborted),
    ] {
        nodes[0].wake(at).unwrap();
        rounds_among(&mut nodes, &[1, 2, 3]);
        assert_eq!(nodes[0].raft.state(), StateRole::Leader);
        assert_eq!(nodes[0].catch_up(4).unwrap(), expected, "at {at}");
    }
}

/// The thesis's Figure 4.4(a): the rounds of replication from voter 3's loss to the first commit
/// after it, where member 4 joined `staged` (a learner caught up first) or directly as a voter.
fn rounds_to_commit_after_a_loss(staged: bool) -> u64 {
    use crate::proto::ConfChangeType;
    let mut nodes = group_of(40, 4);
    let all = [1, 2, 3, 4];
    if staged {
        add_learner(&mut nodes, 4);
        let mut rounds = 0;
        while nodes[0].catch_up(4).unwrap() != crate::CatchUp::Ready {
            if !one_round(&mut nodes, &all) {
                nodes[0].ping().unwrap();
            }
            rounds += 1;
            assert!(rounds < 1_000, "the learner never caught up");
        }
    }
    nodes[0]
        .propose_conf_change(vec![], &single(ConfChangeType::AddNode, 4))
        .unwrap();
    let change = nodes[0].raft.log().last_index().unwrap();
    // Rounds among all four until the change commits, which three of 1 to 4 commit without 4;
    // then until all the leader holds is committed, as slates' test runs them.
    for until in [false, true] {
        let mut rounds = 0;
        loop {
            let held = nodes[0].raft.log().last_index().unwrap();
            let committed = nodes[0].raft.log().committed();
            let done = if until {
                committed == held
            } else {
                committed >= change
            };
            if done {
                break;
            }
            if !one_round(&mut nodes, &all) {
                nodes[0].ping().unwrap();
            }
            rounds += 1;
            assert!(rounds < 1_000, "the change never committed");
        }
    }
    // Voter 3 fails; the group of 1, 2 and 4 needs 4 for every commit.
    nodes[0].propose(vec![], b"after".to_vec()).unwrap();
    let index = nodes[0].raft.log().last_index().unwrap();
    let mut rounds = 0;
    while nodes[0].raft.log().committed() < index {
        if !one_round(&mut nodes, &[1, 2, 4]) {
            nodes[0].ping().unwrap();
        }
        rounds += 1;
        assert!(rounds < 1_000, "nothing committed after the loss");
    }
    rounds
}

/// slates' `a_staged_newcomer_leaves_no_availability_gap_where_a_direct_one_does`, the thesis's
/// Figure 4.4(a): voters 1, 2 and 3 hold forty entries, member 4 joins with an empty log and the
/// voters become 1 to 4, then 3 fails. A round here carries messages one way, so a round trip is
/// two, where slates' round was one, its reply taken at once. Added directly, 4 leaves the group
/// unable to commit for 44 rounds while it catches up, two entries an append and one out at a time
/// (slates: 21 round trips). The leader sends to 4 from the moment the change is in its log, as
/// slates' does, where it once waited until it applied the change: one round fewer (`docs/raft.md`
/// §3.5). Staged first as a learner and promoted once caught up, the group
/// commits in the first round trip after the loss (slates: one). Exact: the schedule is fixed.
#[test]
fn a_staged_newcomer_leaves_no_availability_gap_where_a_direct_one_does() {
    let direct = rounds_to_commit_after_a_loss(false);
    let staged = rounds_to_commit_after_a_loss(true);
    assert_eq!(
        staged, 2,
        "one round trip: the staged newcomer held the log already"
    );
    assert_eq!(
        direct, 44,
        "the direct newcomer's catch-up held commits back"
    );
}

// The configuration a member counts by is the newest its log holds (`docs/raft.md` §3.4).

/// A change of the configuration as an entry at `index` of `term`.
fn change_entry(index: u64, term: u64, change: &ConfChangeV2) -> Entry {
    use crate::wire::Record;
    Entry {
        entry_type: EntryType::EntryConfChangeV2,
        index,
        term,
        data: change.encode_to_vec(),
        ..Entry::default()
    }
}

/// A sole voter, elected alone.
fn sole_leader() -> RawNode<Memory> {
    let mut node = RawNode::new(&config(1), Memory::with_voters(&[1])).unwrap();
    node.campaign().unwrap();
    drain_applying(&mut node);
    assert_eq!(node.raft.state(), StateRole::Leader);
    node
}

/// A sole voter that adds a voter counts by both from the entry on: it commits neither the entry
/// nor anything after it alone, whether the change is of one voter or enters a joint
/// configuration. Counted by the configuration it had applied, it committed the entry alone, while
/// the voter it added counted elections by both (raft-dev, 2015; `docs/research/reconfiguration.md`).
#[test]
fn a_sole_voter_does_not_commit_past_a_voter_it_adds_alone() {
    use crate::proto::{ConfChangeTransition, ConfChangeType};
    for transition in [ConfChangeTransition::Auto, ConfChangeTransition::Explicit] {
        let mut node = sole_leader();
        let committed = node.raft.log().committed();
        let change = ConfChangeV2 {
            transition,
            ..single(ConfChangeType::AddNode, 2)
        };
        node.propose_conf_change(vec![], &change).unwrap();
        let at = node.raft.log().last_index().unwrap();
        node.propose(vec![], b"after".to_vec()).unwrap();
        drain_applying(&mut node);
        assert_eq!(node.raft.log().committed(), committed, "{transition:?}");
        assert!(node.raft.log().committed() < at);
        assert_eq!(node.raft.configuration().voters(), [1, 2], "{transition:?}");
        // What the owner was told is what it applied: nothing yet.
        assert_eq!(node.raft.applied_configuration().voters(), [1]);
    }
}

/// An append that replaces the entry of a change takes the configuration back to the one before it
/// (Ongaro's thesis §4.1: a server uses the latest configuration in its log, "whether or not the
/// entry is committed", and falls back when the entry is removed).
#[test]
fn an_append_that_replaces_a_change_takes_the_configuration_back() {
    use crate::proto::ConfChangeType;
    let mut node = follower();
    let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
    append.index = 3;
    append.log_term = 1;
    append.commit = 2;
    append.entries = vec![change_entry(4, 1, &single(ConfChangeType::RemoveNode, 3))];
    node.step(append).unwrap();
    assert_eq!(node.raft.configuration().voters(), [1, 2]);
    // The leader of term 2 holds another entry at index 4.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 2);
    append.index = 3;
    append.log_term = 1;
    append.commit = 2;
    append.entries = vec![entry(4, 2)];
    node.step(append).unwrap();
    assert_eq!(node.raft.log().last_index().unwrap(), 4);
    assert_eq!(node.raft.configuration().voters(), [1, 2, 3]);
    assert_eq!(node.raft.applied_configuration().voters(), [1, 2, 3]);
}

/// A joint configuration that leaves by itself is left once its entry is committed: the leader
/// writes the entry that leaves then, whether or not its owner has applied the joint one.
#[test]
fn a_joint_configuration_that_leaves_by_itself_is_left_once_its_entry_commits() {
    use crate::proto::{ConfChangeTransition, ConfChangeType};
    let mut nodes = led_three([0, 0, 0]);
    nodes[0].pause_apply();
    let change = ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![
            ConfChangeSingle {
                change_type: ConfChangeType::RemoveNode,
                node_id: 3,
            },
            ConfChangeSingle {
                change_type: ConfChangeType::AddLearnerNode,
                node_id: 3,
            },
        ],
        ..ConfChangeV2::default()
    };
    nodes[0].propose_conf_change(vec![], &change).unwrap();
    let joint = nodes[0].raft.log().last_index().unwrap();
    assert!(nodes[0].raft.configuration().is_joint());
    exchange(&mut nodes, &[1, 2, 3]);
    assert!(nodes[0].raft.log().committed() >= joint);
    assert!(nodes[0].raft.log().applied() < joint);
    let leave = joint + 1;
    let written = nodes[0]
        .raft
        .log()
        .slice(leave, leave + 1, u64::MAX)
        .unwrap()
        .remove(0);
    assert_eq!(written.entry_type, EntryType::EntryConfChangeV2);
    assert!(
        written.data.is_empty(),
        "the entry that leaves states nothing"
    );
    assert!(!nodes[0].raft.configuration().is_joint());
    assert_eq!(nodes[0].raft.configuration().voters(), [1, 2]);
}

/// A leader whose newest configuration names one voter, another member, answers no read alone: it
/// leads until that configuration is committed, and the one voter may have been elected and
/// committed since (seed 47 of the hostile schedules answered a read below a commit made there).
#[test]
fn a_leader_the_newest_configuration_leaves_out_answers_no_read_alone() {
    use crate::proto::ConfChangeType;
    // A leader of {1, 2} that writes {2}: the one voter is another member.
    let mut node = RawNode::new(&config(1), Memory::with_voters(&[1, 2])).unwrap();
    node.campaign().unwrap();
    let mut asked = drain(&mut node);
    for message in asked.drain(..) {
        if message.msg_type == MessageType::MsgRequestPreVote {
            node.step(answer(
                MessageType::MsgRequestPreVoteResponse,
                2,
                1,
                message.term,
            ))
            .unwrap();
        }
    }
    for message in drain(&mut node) {
        if message.msg_type == MessageType::MsgRequestVote {
            node.step(answer(
                MessageType::MsgRequestVoteResponse,
                2,
                1,
                message.term,
            ))
            .unwrap();
        }
    }
    assert_eq!(node.raft.state(), StateRole::Leader);
    // Its first entry is committed with member 2.
    let first = node.raft.log().last_index().unwrap();
    drain(&mut node);
    let mut ack = answer(MessageType::MsgAppendResponse, 2, 1, node.raft.term());
    ack.index = first;
    node.step(ack).unwrap();
    drain(&mut node);
    assert!(node.raft.commit_to_current_term());
    node.propose_conf_change(vec![], &single(ConfChangeType::RemoveNode, 1))
        .unwrap();
    drain(&mut node);
    assert_eq!(node.raft.configuration().voters(), [2]);
    assert_eq!(node.raft.state(), StateRole::Leader);
    node.read_index(b"read".to_vec()).unwrap();
    let ready = node.ready().unwrap();
    assert!(ready.read_states().is_empty(), "answered alone");
}

/// A member a change adds takes a snapshot that does not name it: the change counts it from its
/// entry on, and the snapshot that seeds it may be older than the entry (a server processes what a
/// leader of its term sends without consulting its configuration, Ongaro's thesis §4.1).
#[test]
fn a_member_a_change_adds_takes_a_snapshot_older_than_the_change() {
    let mut node = RawNode::new(&config(4), Memory::with_voters(&[1, 2, 3])).unwrap();
    let mut seeded = answer(MessageType::MsgSnapshot, 1, 4, 1);
    seeded.snapshot = Some(Box::new(snapshot(5, 1, &[1, 2, 3])));
    node.step(seeded).unwrap();
    assert_eq!(node.raft.log().last_index().unwrap(), 5);
    assert_eq!(node.raft.log().committed(), 5);
    assert_eq!(node.raft.configuration().voters(), [1, 2, 3]);
}

/// A voter of the configuration before an uncommitted change that leaves it out may still be
/// needed: it campaigns, its own vote counting nowhere, and is elected by the voters the change
/// names (Ongaro's thesis §4.2.2). Seed 11 of the group schedules: the leader of a joint
/// configuration wrote the entry that leaves it and was lost; the members holding that entry were
/// voters of no configuration they counted by, and the one voter they named lacked the entry and
/// needed their votes, which its shorter log was refused: no member could be elected.
#[test]
fn a_voter_the_uncommitted_change_leaves_out_campaigns_and_is_elected_by_the_voters_it_names() {
    use crate::proto::ConfChangeType;
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.append(&[entry(1, 1), entry(2, 1)]);
    store.append(&[change_entry(3, 1, &single(ConfChangeType::RemoveNode, 1))]);
    store.hard_state = HardState {
        term: 1,
        vote: 0,
        commit: 2,
        held_index: 0,
        held_term: 0,
    };
    let mut node = RawNode::new(&config(1), store).unwrap();
    assert_eq!(node.raft.configuration().voters(), [2, 3]);
    assert!(node.raft.promotable());
    node.campaign().unwrap();
    let asked: Vec<u64> = drain(&mut node)
        .into_iter()
        .filter(|message| message.msg_type == MessageType::MsgRequestPreVote)
        .map(|message| message.to)
        .collect();
    assert_eq!(asked, vec![2, 3]);
    node.step(answer(MessageType::MsgRequestPreVoteResponse, 2, 1, 2))
        .unwrap();
    assert_eq!(
        node.raft.state(),
        StateRole::PreCandidate,
        "its own vote counts nowhere"
    );
    node.step(answer(MessageType::MsgRequestPreVoteResponse, 3, 1, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Candidate);
    drain(&mut node);
    node.step(answer(MessageType::MsgRequestVoteResponse, 2, 1, 2))
        .unwrap();
    node.step(answer(MessageType::MsgRequestVoteResponse, 3, 1, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Leader);
    // Once the change is known committed, it is needed no more.
    let mut follower = RawNode::new(&config(1), {
        let mut store = Memory::with_voters(&[1, 2, 3]);
        store.append(&[entry(1, 1), entry(2, 1)]);
        store.append(&[change_entry(3, 1, &single(ConfChangeType::RemoveNode, 1))]);
        store.hard_state = HardState {
            term: 1,
            vote: 0,
            commit: 3,
            held_index: 0,
            held_term: 0,
        };
        store
    })
    .unwrap();
    assert!(!follower.raft.promotable());
    assert_eq!(follower.campaign(), Err(Error::NotPromotable));
}

/// The Reconfig model's shortest history for elections by the newest configuration and commitment
/// by the one applied (`docs/research/reconfiguration.md` §3, option (a)), on the core: 1 to 3 are
/// the voters, B (member 2) leads and writes the joint configuration that replaces A (member 1) by
/// D (member 4). Counted by what it applied, B committed the joint entry by A's acknowledgement;
/// A, elected by C and D under the joint configuration, then committed its own first entry by C's,
/// and B, back with the configuration that leaves A, was elected by D without it. The core counts
/// both commits by the joint configuration: neither is made.
#[test]
fn a_commit_counted_by_the_configuration_applied_is_not_made() {
    use crate::proto::{ConfChangeTransition, ConfChangeType};
    let mut nodes: Vec<RawNode<Memory>> = (1..=4)
        .map(|id| RawNode::new(&config(id), Memory::with_voters(&[1, 2, 3])).unwrap())
        .collect();
    nodes[1].campaign().unwrap();
    exchange(&mut nodes, &[1, 2]);
    assert_eq!(nodes[1].raft.state(), StateRole::Leader);
    let change = ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![
            ConfChangeSingle {
                change_type: ConfChangeType::AddNode,
                node_id: 4,
            },
            ConfChangeSingle {
                change_type: ConfChangeType::RemoveNode,
                node_id: 1,
            },
        ],
        ..ConfChangeV2::default()
    };
    nodes[1].propose_conf_change(vec![], &change).unwrap();
    let joint = nodes[1].raft.log().last_index().unwrap();
    exchange(&mut nodes, &[1, 2]);
    assert_eq!(nodes[0].raft.log().last_index().unwrap(), joint);
    assert!(
        nodes[1].raft.log().committed() < joint,
        "the joint entry committed by A and B, a majority of the voters before it alone"
    );
    // A, holding the joint entry, is elected by C and D, and its first entry reaches C alone.
    nodes[0].campaign().unwrap();
    for _ in 0..4 {
        one_round(&mut nodes, &[1, 3, 4]);
    }
    assert_eq!(nodes[0].raft.state(), StateRole::Leader);
    let first = nodes[0].raft.log().last_index().unwrap();
    assert!(first > joint);
    exchange(&mut nodes, &[1, 3]);
    assert!(
        nodes[0].raft.log().committed() < first,
        "A's first entry committed by A and C, a majority of the voters before the change alone"
    );
}

/// A proposal dropped says why (`Dropped`): one with no entry, or whose change does not decode, is
/// the caller's bug; one a member cannot take now is to retry or redirect: a follower that knows no
/// leader, a candidate, a leader handing over, a leader the configuration it leads names no member,
/// a leader at its bound of what it holds uncommitted (`a_leader_holds_uncommitted_what_it_may_and_one_proposal_at_least`,
/// `a_change_that_cannot_be_read_is_not_proposed`).
#[test]
fn a_dropped_proposal_says_why() {
    use crate::Dropped;
    use crate::proto::ConfChangeType;
    // No entry.
    let mut node = leader();
    let empty = Message {
        msg_type: MessageType::MsgPropose,
        from: 1,
        to: 1,
        ..Message::default()
    };
    assert_eq!(
        node.step(empty),
        Err(Error::ProposalDropped(Dropped::Empty))
    );
    assert!(Dropped::Empty.is_callers_bug() && Dropped::Malformed.is_callers_bug());
    // A follower that knows no leader.
    let mut alone = RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    assert_eq!(
        alone.propose(vec![], b"x".to_vec()),
        Err(Error::ProposalDropped(Dropped::NoLeader))
    );
    // A candidate.
    let mut candidate = RawNode::new(&config(1), Memory::with_voters(&[1, 2, 3])).unwrap();
    candidate.campaign().unwrap();
    assert_eq!(candidate.raft.state(), StateRole::PreCandidate);
    assert_eq!(
        candidate.propose(vec![], b"x".to_vec()),
        Err(Error::ProposalDropped(Dropped::NoLeader))
    );
    // A leader handing over.
    let mut handing = reading_leader();
    handing
        .step(answer(MessageType::MsgTransferLeader, 3, 1, 1))
        .unwrap();
    assert_eq!(
        handing.propose(vec![], b"x".to_vec()),
        Err(Error::ProposalDropped(Dropped::Transferring))
    );
    // A leader that wrote its own removal leads until it is committed, and takes no proposal.
    let mut leaving = reading_leader();
    leaving
        .propose_conf_change(vec![], &single(ConfChangeType::RemoveNode, 1))
        .unwrap();
    assert!(!leaving.raft.configuration().contains(1));
    assert_eq!(
        leaving.propose(vec![], b"x".to_vec()),
        Err(Error::ProposalDropped(Dropped::NotMember))
    );
    // The fast track's: no data, and a member that knows no leader to propose by.
    let fast = Config {
        fast: true,
        ..config(2)
    };
    let mut proposer = RawNode::new(&fast, Memory::with_voters(&[1, 2, 3])).unwrap();
    assert_eq!(
        proposer.propose_fast(vec![], vec![]),
        Err(Error::ProposalDropped(Dropped::Empty))
    );
    assert_eq!(
        proposer.propose_fast(vec![], b"x".to_vec()),
        Err(Error::ProposalDropped(Dropped::NoLeader))
    );
    for reason in [
        Dropped::NoLeader,
        Dropped::Transferring,
        Dropped::NotMember,
        Dropped::Uncommitted,
    ] {
        assert!(!reason.is_callers_bug(), "{reason:?}");
    }
}

/// Member 2 of the highest priority holds three entries of term 1; member 3, of lower priority,
/// asks with two entries of term 2. By the log's precedence the voter grants: it could not be
/// elected instead. By raft-rs's (the tests' build alone) it refuses the shorter log, the refusal
/// that left swarm group seed 9,657 without a leader with every member up (`docs/raft.md` §3.3).
#[test]
fn a_voter_of_higher_priority_grants_a_log_more_current_however_short() {
    fn asked(raft_rs_precedence: bool) -> Message {
        let mut node = follower_with(Config {
            priority: 3,
            raft_rs_precedence,
            ..config(2)
        });
        let mut ask = answer(MessageType::MsgRequestVote, 3, 2, 3);
        ask.log_term = 2;
        ask.index = 2;
        ask.priority = 1;
        node.step(ask).unwrap();
        let mut answers: Vec<Message> = drain(&mut node)
            .into_iter()
            .filter(|message| message.msg_type == MessageType::MsgRequestVoteResponse)
            .collect();
        assert_eq!(answers.len(), 1);
        answers.remove(0)
    }
    assert!(!asked(false).reject);
    assert!(asked(true).reject);
}

/// `RawNode::defer_commit` (`docs/durable.md` §4.1). Do: a follower takes an append of no
/// entries that moves its commit, defers that `Ready`'s commit, then takes an append with an entry,
/// and separately defers after taking a `Ready`'s messages. Expect: the deferred `Ready` gives no
/// hard state, its answer states no commit past the durable one, and its write vouches for none;
/// the next `Ready` with an entry must sync, is not deferred, and states the commit; a deferral
/// after the messages were taken is refused.
#[test]
fn a_deferred_commit_vouches_for_nothing_and_its_answers_state_the_durable_commit() {
    let mut node = follower();
    drain(&mut node);
    let durable = node.durable_commit();
    assert_eq!(durable, 2);
    let append = |index: u64, entries: Vec<Entry>, commit: u64| Message {
        index,
        log_term: 1,
        entries,
        commit,
        ..answer(MessageType::MsgAppend, 1, 2, 1)
    };
    node.step(append(3, Vec::new(), 3)).unwrap();
    let mut ready = node.ready().unwrap();
    assert!(!ready.must_sync());
    assert_eq!(ready.hard_state().map(|hard| hard.commit), Some(3));
    assert!(node.defer_commit(&mut ready).unwrap());
    assert!(ready.hard_state().is_none());
    let answers = ready.take_persisted_messages();
    assert!(
        answers
            .iter()
            .any(|m| m.msg_type == MessageType::MsgAppendResponse)
    );
    for m in &answers {
        assert!(
            m.commit <= durable,
            "{m:?} states commit {} with {durable} durable",
            m.commit
        );
    }
    // The commit comes back as the notice's: the owner writes it with what it writes next.
    let light = node.advance_append(ready).unwrap();
    assert_eq!(light.commit_index(), Some(3));
    assert_eq!(
        node.durable_commit(),
        durable,
        "a deferred write vouched for a commit"
    );
    // The next `Ready` holding an entry must sync and is never deferred; the owner states the
    // commit in its write and says so once it is durable.
    node.step(append(3, vec![entry(4, 1)], 3)).unwrap();
    let mut ready = node.ready().unwrap();
    assert!(ready.must_sync());
    assert!(!node.defer_commit(&mut ready).unwrap());
    node.store_mut().append(ready.entries());
    node.store_mut().hard_state.commit = 3;
    node.advance_append(ready).unwrap();
    node.commit_durable(3).unwrap();
    assert_eq!(node.durable_commit(), 3);
    // Deferred once its messages were taken: refused, nothing deferred.
    node.step(append(4, Vec::new(), 4)).unwrap();
    let mut ready = node.ready().unwrap();
    ready.take_persisted_messages();
    assert!(matches!(
        node.defer_commit(&mut ready),
        Err(Error::Invariant(_))
    ));
    assert!(ready.hard_state().is_some());
}

// A leader's quorum patience (`docs/raft.md` §3.6): ticks beyond its election timeout before it
// asks whether a quorum heard it.

/// Ticks `node` `n` times, taking what each tick sends.
fn ticked(node: &mut RawNode<Memory>, n: usize) {
    for _ in 0..n {
        node.tick().unwrap();
        drain(node);
    }
}

/// With no quorum patience a leader that hears from no one steps down at its election timeout,
/// exactly as before the check had a counter of its own.
#[test]
fn a_leader_of_no_quorum_patience_checks_at_its_election_timeout() {
    let mut node = leader();
    assert_eq!(node.raft.quorum_patience(), 0);
    ticked(&mut node, 9);
    assert_eq!(node.raft.state(), StateRole::Leader);
    ticked(&mut node, 1);
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.raft.term, 1, "a step-down is no new term");
}

/// Followers that answer late, past the election timeout and within the patience, keep the
/// leader its term; a window in which none answers deposes it at the window's end.
#[test]
fn a_leader_whose_followers_answer_within_its_quorum_patience_keeps_its_term() {
    let mut node = leader();
    node.raft.set_quorum_patience(10).unwrap();
    ticked(&mut node, 15);
    assert_eq!(
        node.raft.state(),
        StateRole::Leader,
        "past the election timeout"
    );
    node.step(answer(MessageType::MsgHeartbeatResponse, 2, 1, 1))
        .unwrap();
    drain(&mut node);
    ticked(&mut node, 5);
    assert_eq!(node.raft.state(), StateRole::Leader, "its quorum heard it");
    ticked(&mut node, 19);
    assert_eq!(node.raft.state(), StateRole::Leader);
    ticked(&mut node, 1);
    assert_eq!(
        node.raft.state(),
        StateRole::Follower,
        "a window none answered in"
    );
}

/// The check judges every follower heard at any point in its window: one heard once, early in
/// a long window, still counts at the window's end.
#[test]
fn a_follower_heard_early_in_a_long_window_counts_at_its_end() {
    let mut node = leader();
    node.raft.set_quorum_patience(30).unwrap();
    ticked(&mut node, 1);
    node.step(answer(MessageType::MsgHeartbeatResponse, 3, 1, 1))
        .unwrap();
    drain(&mut node);
    ticked(&mut node, 39);
    assert_eq!(
        node.raft.state(),
        StateRole::Leader,
        "heard at tick 1 of 40"
    );
    ticked(&mut node, 39);
    assert_eq!(node.raft.state(), StateRole::Leader);
    ticked(&mut node, 1);
    assert_eq!(
        node.raft.state(),
        StateRole::Follower,
        "heard in no window since"
    );
}

/// Past its patience a leader none answered steps down.
#[test]
fn a_leader_unheard_past_its_quorum_patience_steps_down() {
    let mut node = leader();
    node.raft.set_quorum_patience(5).unwrap();
    ticked(&mut node, 14);
    assert_eq!(node.raft.state(), StateRole::Leader);
    ticked(&mut node, 1);
    assert_eq!(node.raft.state(), StateRole::Follower);
}

/// A transfer that does not finish is given up at the election timeout, whatever the quorum
/// patience: the two deadlines have their own counters.
#[test]
fn a_transfer_is_given_up_at_the_election_timeout_whatever_the_quorum_patience() {
    let mut node = leader();
    node.raft.set_quorum_patience(20).unwrap();
    node.transfer_leader(2).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.lead_transferee(), Some(2));
    ticked(&mut node, 9);
    assert_eq!(node.raft.lead_transferee(), Some(2));
    ticked(&mut node, 1);
    assert_eq!(
        node.raft.lead_transferee(),
        None,
        "given up at the election timeout"
    );
    assert_eq!(
        node.raft.state(),
        StateRole::Leader,
        "its quorum check is later"
    );
}

/// The followers' side is untouched: while a patient old leader still believes it leads, the
/// others may elect another. It commits nothing in that window, having no quorum, and steps down
/// at the first newer term it hears.
#[test]
fn a_patient_leader_commits_nothing_alone_and_yields_to_a_newer_term() {
    let mut node = leader();
    node.raft.set_quorum_patience(50).unwrap();
    let committed = node.raft.log().committed();
    node.propose(vec![], b"alone".to_vec()).unwrap();
    drain(&mut node);
    ticked(&mut node, 20);
    assert_eq!(node.raft.state(), StateRole::Leader);
    assert_eq!(
        node.raft.log().committed(),
        committed,
        "no quorum, no commit"
    );
    node.step(answer(MessageType::MsgHeartbeat, 2, 1, 2))
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.raft.term, 2);
    assert_eq!(node.raft.log().committed(), committed);
}

/// A patience the election timeout and it overflow is refused, typed, and the one in force
/// stays.
#[test]
fn a_quorum_patience_past_what_a_tick_counts_is_refused() {
    let mut node = leader();
    node.raft.set_quorum_patience(7).unwrap();
    assert!(matches!(
        node.raft.set_quorum_patience(usize::MAX),
        Err(Error::Settings(_))
    ));
    assert_eq!(node.raft.quorum_patience(), 7);
    let most = usize::MAX - node.raft.config.election_tick;
    node.raft.set_quorum_patience(most).unwrap();
    assert_eq!(node.raft.quorum_patience(), most);
}

/// Under elections by suspicion, which take no ticks and whose detectors depose, a quorum patience
/// is kept and changes nothing: a tick is still refused.
#[test]
fn under_elections_by_suspicion_a_quorum_patience_changes_nothing() {
    let suspicion = Config {
        elections: crate::Elections::Suspicion,
        ..config(2)
    };
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.hard_state = HardState {
        term: 1,
        vote: 1,
        commit: 0,
        held_index: 0,
        held_term: 0,
    };
    let mut node = RawNode::new(&suspicion, store).unwrap();
    node.raft.set_quorum_patience(9).unwrap();
    assert_eq!(node.raft.quorum_patience(), 9);
    assert!(matches!(node.tick(), Err(Error::Settings(_))));
}

// Core step R-8 (`docs/raft.md` §3.7): commits on entries held in memory across fates.

/// Each of three members its own fate; a held commit's holders must span `spanning`.
fn fated(id: u64, fates: &[(u64, u64)], spanning: usize) -> Config {
    let mut config = with_depth(id, 2);
    config.fates = Some(crate::Fates {
        of: fates.to_vec(),
        spanning,
    });
    config
}
fn apart(id: u64) -> Config {
    fated(id, &[(1, 10), (2, 20), (3, 30)], 3)
}
fn held_answer(from: u64, index: u64, term: u64) -> Message {
    let mut held = answer(MessageType::MsgAppendResponse, from, 1, term);
    held.index = index;
    held.held = true;
    held
}
/// A leader of fates `config` with a proposal of its term taken and issued, none of it durable.
fn proposing(config: Config) -> RawNode<Memory> {
    let mut node = leader_with(config);
    node.propose(vec![], b"x".to_vec()).unwrap();
    let ready = node.ready().unwrap();
    node.advance_issued(ready).unwrap();
    assert_eq!(node.raft.log().persisted(), 1);
    node
}
/// Leader 1's append of term 2 placing entry `index`, after the follower's entries of term 1
/// through 3.
fn append_of_two(index: u64) -> Message {
    let mut append = answer(MessageType::MsgAppend, 1, 2, 2);
    append.index = index - 1;
    append.log_term = if index > 4 { 2 } else { 1 };
    append.commit = 2;
    append.entries = vec![entry(index, 2)];
    append
}
/// What a `Ready` taken and issued gave: its number, entries and hard state, and its held answers.
type Issued = (u64, Vec<Entry>, Option<HardState>, Vec<Message>);
fn issue(node: &mut RawNode<Memory>) -> Issued {
    let mut ready = node.ready().unwrap();
    let held = ready.take_held_messages();
    let issued = (
        ready.number(),
        ready.entries().to_vec(),
        ready.hard_state().copied(),
        held,
    );
    node.advance_issued(ready).unwrap();
    issued
}
/// The write `issued` gave is durable.
fn persist(node: &mut RawNode<Memory>, issued: &Issued) {
    node.store_mut().append(&issued.1);
    if let Some(hard) = issued.2 {
        node.store_mut().hard_state = hard;
    }
    node.on_persist(issued.0).unwrap();
}
fn promise_of(hard: Option<HardState>) -> Option<(u64, u64)> {
    hard.map(|hard| (hard.held_index, hard.held_term))
}

/// R-8: three members of three fates commit an entry its followers hold in memory, before any
/// write of it is durable, and the leader applies it before its own write is. The leader counts
/// its disk, never its memory: its blank entry, on its disk, commits with one follower's memory
/// (no failure of memory loses an entry a disk holds, so no span is asked), and its proposal,
/// in the leader's memory and one follower's, does not.
#[test]
fn a_held_quorum_commits_before_any_write_of_it_is_durable() {
    let mut node = proposing(apart(1));
    node.step(held_answer(2, 2, 1)).unwrap();
    assert_eq!(
        node.raft.log().committed(),
        1,
        "the blank on the leader's disk; not the proposal in its memory"
    );
    node.step(held_answer(3, 2, 1)).unwrap();
    assert_eq!(node.raft.log().committed(), 2);
    assert_eq!(node.raft.log().persisted(), 1);
    let ready = node.ready().unwrap();
    assert_eq!(held(ready.committed_entries()), vec![(1, 1), (2, 1)]);
}

/// H-R8e (W29A, AC-T1.8.5): a member's held answer says it took the entries through its index,
/// so they are off the path: the window to it gives their bytes back, and the entry that waited
/// behind a full window is sent, and commits on held answers, while no durable answer has come.
/// The durable answers that come after give back nothing twice.
#[test]
fn a_held_answer_frees_the_window_so_appends_go_on_before_any_durable_answer() {
    let mut node = leader_with(Config {
        max_inflight_bytes: 1_000,
        ..apart(1)
    });
    for member in [2, 3] {
        let mut durable = answer(MessageType::MsgAppendResponse, member, 1, 1);
        durable.index = 1;
        node.step(durable).unwrap();
    }
    drain(&mut node);
    node.propose(vec![], vec![7; 1_000]).unwrap();
    let first = drain(&mut node);
    for member in [2, 3] {
        assert_eq!(appends(&first, member).len(), 1);
        assert!(window(&node, member).1 >= 1_000, "the window is full");
    }
    node.propose(vec![], b"behind".to_vec()).unwrap();
    let waiting = drain(&mut node);
    for member in [2, 3] {
        assert!(
            appends(&waiting, member).is_empty(),
            "it waits on the window"
        );
    }
    node.step(held_answer(2, 2, 1)).unwrap();
    node.step(held_answer(3, 2, 1)).unwrap();
    let sent = drain(&mut node);
    for member in [2, 3] {
        assert_eq!(
            appends(&sent, member)
                .iter()
                .map(|(last, _)| *last)
                .collect::<Vec<_>>(),
            vec![3],
            "member {member}'s held answer let the entry behind the window go"
        );
    }
    node.check_accounting().unwrap();
    node.step(held_answer(2, 3, 1)).unwrap();
    node.step(held_answer(3, 3, 1)).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.log().committed(), 3);
    for member in [2, 3] {
        assert_eq!(node.raft.tracker().get(member).unwrap().matched, 1);
        assert_eq!(window(&node, member), (0, 0));
    }
    for member in [2, 3] {
        let mut durable = answer(MessageType::MsgAppendResponse, member, 1, 1);
        durable.index = 3;
        node.step(durable).unwrap();
    }
    drain(&mut node);
    node.check_accounting().unwrap();
    for member in [2, 3] {
        assert_eq!(node.raft.tracker().get(member).unwrap().matched, 3);
        assert_eq!(window(&node, member), (0, 0));
    }
}

/// H-R8e (W29A, AC-T1.8.5, CLAUDE.md §2-3): with the window freed by held answers, what bounds a
/// member's entries not yet on its disk is what it takes: past `Limits::unstable_entries` it
/// refuses an append with a typed `Capacity`, its log unchanged and no held answer given, so the
/// leader's window, freed by nothing more, stops what it sends; once its write is durable it
/// takes the append again.
#[test]
fn a_member_whose_disk_lags_refuses_entries_past_its_bound_and_the_leader_stops_sending() {
    let mut bounded = apart(2);
    bounded.limits.unstable_entries = 2;
    bounded.limits.entries_per_message = 2;
    let mut follower = RawNode::new(&bounded, Memory::with_voters(&[1, 2, 3])).unwrap();
    let append = |index: u64| {
        let mut append = answer(MessageType::MsgAppend, 1, 2, 1);
        append.index = index - 1;
        append.log_term = 1;
        append.entries = vec![entry(index, 1)];
        append
    };
    let mut blank = append(1);
    blank.log_term = 0;
    follower.step(blank).unwrap();
    drain(&mut follower);
    follower.step(append(2)).unwrap();
    let ready = follower.ready().unwrap();
    let write = ready.number();
    let entries = ready.entries().to_vec();
    follower.advance_issued(ready).unwrap();
    follower.step(append(3)).unwrap();
    assert_eq!(follower.raft.log().last_index().unwrap(), 3);
    assert_eq!(follower.raft.log().persisted(), 1);
    assert_eq!(
        follower.step(append(4)),
        Err(Error::Capacity("entries not yet durable"))
    );
    assert_eq!(follower.raft.log().last_index().unwrap(), 3);
    assert!(
        follower
            .messages_now()
            .iter()
            .all(|answer| !(answer.held && answer.index >= 4)),
        "what it refused it never says it holds"
    );
    follower.store_mut().append(&entries);
    follower.on_persist(write).unwrap();
    drain(&mut follower);
    follower.step(append(4)).unwrap();
    assert_eq!(follower.raft.log().last_index().unwrap(), 4);

    let mut node = leader_with(Config {
        max_inflight_bytes: 1_000,
        ..apart(1)
    });
    for member in [2, 3] {
        let mut durable = answer(MessageType::MsgAppendResponse, member, 1, 1);
        durable.index = 1;
        node.step(durable).unwrap();
    }
    drain(&mut node);
    node.propose(vec![], vec![7; 1_000]).unwrap();
    drain(&mut node);
    for _ in 0..4 {
        node.propose(vec![], vec![8; 1_000]).unwrap();
        assert!(
            appends(&drain(&mut node), 2).is_empty(),
            "no answer frees the window"
        );
    }
    assert!(node.raft.tracker().get(2).unwrap().is_paused());
    node.check_accounting().unwrap();
}

/// R-8: a leader counts each entry it commits by the quorum that committed it first, so its owner
/// can say how many of its commits a held quorum made: held answers' entries are held, durable
/// answers' are classic, and the other quorum reaching an entry after counts it again nowhere.
#[test]
fn a_leader_counts_each_commit_by_the_quorum_that_made_it_first() {
    let mut node = proposing(apart(1));
    assert_eq!(node.raft.commit_stats(), crate::CommitStats::default());
    node.step(held_answer(2, 2, 1)).unwrap();
    node.step(held_answer(3, 2, 1)).unwrap();
    assert_eq!(node.raft.log().committed(), 2);
    let both_held = crate::CommitStats {
        classic: 0,
        held: 2,
    };
    assert_eq!(node.raft.commit_stats(), both_held);
    let mut durable = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    durable.index = 2;
    node.step(durable).unwrap();
    assert_eq!(
        node.raft.commit_stats(),
        both_held,
        "the classic quorum came after"
    );

    let mut one = proposing(fated(1, &[(1, 7), (2, 7), (3, 7)], 2));
    one.step(held_answer(2, 2, 1)).unwrap();
    one.step(held_answer(3, 2, 1)).unwrap();
    let mut durable = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    durable.index = 2;
    one.step(durable).unwrap();
    assert_eq!(one.raft.log().committed(), 1);
    assert_eq!(
        one.raft.commit_stats(),
        crate::CommitStats {
            classic: 1,
            held: 0,
        },
        "one fate: only the classic quorum commits"
    );
}

/// R-8: members of one fate fail as one, so their memory never commits; durable answers commit as
/// they always did. Of two voters, a held quorum counts the leader's disk and the follower's
/// memory, and the follower answers with no promise: every election asks the leader.
#[test]
fn members_of_one_fate_never_commit_on_held_answers_and_two_voters_need_no_promise() {
    let mut node = proposing(fated(1, &[(1, 7), (2, 7), (3, 7)], 2));
    node.step(held_answer(2, 2, 1)).unwrap();
    node.step(held_answer(3, 2, 1)).unwrap();
    assert_eq!(
        node.raft.log().committed(),
        0,
        "one fate: no held quorum can be, and none is counted"
    );
    let mut durable = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    durable.index = 2;
    node.step(durable).unwrap();
    // The classic quorum holds the blank entry durably (the leader's and member 2's), not the
    // proposal, whose write at the leader is not durable.
    assert_eq!(node.raft.log().committed(), 1);

    let mut store = Memory::with_voters(&[1, 2]);
    store.hard_state = HardState::default();
    let config = fated(1, &[(1, 10), (2, 20)], 2);
    let mut pair = RawNode::new(&config, store).unwrap();
    pair.campaign().unwrap();
    drain(&mut pair);
    pair.step(answer(MessageType::MsgRequestPreVoteResponse, 2, 1, 1))
        .unwrap();
    drain(&mut pair);
    pair.step(answer(MessageType::MsgRequestVoteResponse, 2, 1, 1))
        .unwrap();
    drain(&mut pair);
    assert_eq!(pair.raft.state(), StateRole::Leader);
    pair.propose(vec![], b"x".to_vec()).unwrap();
    let issued = issue(&mut pair);
    pair.step(held_answer(2, 2, 1)).unwrap();
    assert_eq!(
        pair.raft.log().committed(),
        1,
        "the leader's disk holds 1, not 2"
    );
    persist(&mut pair, &issued);
    assert_eq!(pair.raft.log().committed(), 2);

    let mut store = Memory::with_voters(&[1, 2]);
    store.append(&[entry(1, 1), entry(2, 1), entry(3, 1)]);
    let mut follower = RawNode::new(&fated(2, &[(1, 10), (2, 20)], 2), store).unwrap();
    follower.step(append_of_two(4)).unwrap();
    let (_, _, hard, held) = issue(&mut follower);
    assert_eq!(promise_of(hard), Some((0, 0)));
    assert_eq!(held.len(), 1);
    assert!(held[0].held && held[0].index == 4);
}

/// R-8: a member its owner's detector suspects has its held answers not counted until trusted;
/// of a member the configuration does not name it keeps nothing.
#[test]
fn a_suspected_members_held_answers_count_only_once_it_is_trusted() {
    let mut node = proposing(apart(1));
    node.suspect_held(3).unwrap();
    node.step(held_answer(2, 2, 1)).unwrap();
    node.step(held_answer(3, 2, 1)).unwrap();
    assert_eq!(
        node.raft.log().committed(),
        1,
        "the blank, on the leader's disk"
    );
    node.trust_held(3).unwrap();
    assert_eq!(node.raft.log().committed(), 2);
    node.suspect_held(9).unwrap();
    assert!(node.raft.held_commit.suspected.is_empty());
}

/// R-8: a follower answers for memory only under a durable promise. Its promise reaches at least
/// as far past its log as its log ran while the promise before served, doubled where the log
/// reached that promise (it held answers back), and is stated with the entries it takes, never in
/// a write of its own; under a durable one, an append is answered at once, before its write, whatever the
/// writes out (`RawNode::messages_now`). Heartbeats keep the promise, however many pass between
/// entries; an election timeout of ticks with nothing taken drops it, and while that lower promise
/// is out no answer passes it.
#[test]
fn a_follower_answers_for_memory_only_under_a_durable_promise() {
    let held = |messages: &[Message]| -> Vec<u64> {
        messages
            .iter()
            .filter(|message| message.held)
            .map(|message| message.index)
            .collect()
    };
    let mut node = follower_with(apart(2));
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 2);
    beat.commit = 2;
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    assert_eq!(promise_of(first.2), Some((0, 0)), "nothing measured yet");
    node.step(append_of_two(5)).unwrap();
    let second = issue(&mut node);
    // The first write is durable: the log ran from 3, where it opened, to 5 meanwhile, past the
    // promise of none, so the next reaches 2 past the log, stated with the next entry.
    persist(&mut node, &first);
    assert!(
        !node.has_ready(),
        "a promise is stated with entries, not alone"
    );
    node.step(append_of_two(6)).unwrap();
    assert!(
        held(&node.messages_now()).is_empty(),
        "no promise durable yet"
    );
    let third = issue(&mut node);
    assert_eq!(promise_of(third.2), Some((8, 2)));
    persist(&mut node, &second);
    persist(&mut node, &third);
    // Under the durable promise of 8, the next append is answered at once, a write still to take.
    node.step(append_of_two(7)).unwrap();
    assert_eq!(held(&node.messages_now()), vec![7]);
    let fourth = issue(&mut node);
    for _ in 1..node.raft.config().election_tick {
        node.tick().unwrap();
        node.step(beat.clone()).unwrap();
        assert_ne!(promise_of(Some(node.raft.hard_state())), Some((0, 0)));
    }
    node.tick().unwrap();
    assert_eq!(promise_of(Some(node.raft.hard_state())), Some((0, 0)));
    let fifth = issue(&mut node);
    assert_eq!(promise_of(fifth.2), Some((0, 0)));
    persist(&mut node, &fourth);
    // That lower promise is out: an append now is answered when its write is durable, not before.
    node.step(append_of_two(8)).unwrap();
    assert!(
        held(&node.messages_now()).is_empty(),
        "a lower promise out covers nothing past its write"
    );
    let sixth = issue(&mut node);
    persist(&mut node, &fifth);
    persist(&mut node, &sixth);
    assert!(
        promise_of(sixth.2).is_some_and(|(index, term)| term == 2 && index > 8),
        "stated again with the entries it brings: {:?}",
        sixth.2
    );
}

/// R-8: a write that waits for its member's own disk never ends the quiet spell, however many
/// ticks the disk takes (a drive shared by the members serves their flushes in turn): the promise
/// holds through the wait, and the next append is answered from memory at once under the promise
/// that write stated. Once nothing waits for the disk, an election timeout of ticks with nothing
/// taken ends the spell as before.
#[test]
fn a_write_waiting_for_its_members_disk_never_ends_the_quiet_spell() {
    let held = |messages: &[Message]| -> Vec<u64> {
        messages
            .iter()
            .filter(|message| message.held)
            .map(|message| message.index)
            .collect()
    };
    let mut node = follower_with(apart(2));
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 2);
    beat.commit = 2;
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    node.step(append_of_two(5)).unwrap();
    let second = issue(&mut node);
    persist(&mut node, &first);
    node.step(append_of_two(6)).unwrap();
    let third = issue(&mut node);
    assert_eq!(promise_of(third.2), Some((8, 2)));
    persist(&mut node, &second);
    persist(&mut node, &third);
    node.step(append_of_two(7)).unwrap();
    node.step(append_of_two(8)).unwrap();
    assert_eq!(held(&node.messages_now()), vec![8]);
    let fourth = issue(&mut node);
    // 9 is past the durable promise of 8: its answer waits for its write.
    node.step(append_of_two(9)).unwrap();
    assert!(
        !held(&node.messages_now()).contains(&9),
        "past every promise out"
    );
    let fifth = issue(&mut node);
    let election = node.raft.config().election_tick;
    for _ in 0..election.saturating_mul(3) {
        node.tick().unwrap();
        node.step(beat.clone()).unwrap();
        assert_ne!(
            promise_of(Some(node.raft.hard_state())),
            Some((0, 0)),
            "a write waiting for the disk ended the spell"
        );
    }
    persist(&mut node, &fourth);
    persist(&mut node, &fifth);
    assert!(
        promise_of(fifth.2).is_some_and(|(index, term)| term == 2 && index > 9),
        "the write of 9 states a promise past it: {:?}",
        fifth.2
    );
    node.step(append_of_two(10)).unwrap();
    assert_eq!(
        held(&node.messages_now()),
        vec![10],
        "answered from memory at once"
    );
    let sixth = issue(&mut node);
    persist(&mut node, &sixth);
    for _ in 1..election {
        node.tick().unwrap();
        node.step(beat.clone()).unwrap();
        assert_ne!(promise_of(Some(node.raft.hard_state())), Some((0, 0)));
    }
    node.tick().unwrap();
    assert_eq!(
        promise_of(Some(node.raft.hard_state())),
        Some((0, 0)),
        "nothing waits for the disk: an election timeout of ticks ends the spell"
    );
}

/// R-8 (H-R8b′): a service period in which few entries came, its promise not reached, never
/// shrinks the reach while entries keep coming. In a closed loop a write held up elsewhere (the
/// other follower's flush, the leader's) arrives late here too, so what came while the promise
/// served is the stall, not the rate the next period brings; a reach cut to it pins the promises
/// stated next one entry behind the log, and each write then waits for a flush. The reach grown
/// where the log reached a promise is kept, every append under the durable promise is answered
/// from memory at once while two writes are out, and none past that promise is.
#[test]
fn a_period_that_brought_few_entries_never_shrinks_the_reach_while_entries_come() {
    let held = |messages: &[Message]| -> Vec<u64> {
        messages
            .iter()
            .filter(|message| message.held)
            .map(|message| message.index)
            .collect()
    };
    let mut node = follower_with(apart(2));
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    node.step(append_of_two(5)).unwrap();
    let second = issue(&mut node);
    persist(&mut node, &first);
    node.step(append_of_two(6)).unwrap();
    let third = issue(&mut node);
    assert_eq!(promise_of(third.2), Some((8, 2)));
    persist(&mut node, &second);
    persist(&mut node, &third);
    // Under the durable promise of 8 (stated at 6), three entries come and the log reaches it:
    // 9 waits for a write.
    node.step(append_of_two(7)).unwrap();
    assert_eq!(held(&node.messages_now()), vec![7]);
    let fourth = issue(&mut node);
    node.step(append_of_two(8)).unwrap();
    assert_eq!(held(&node.messages_now()), vec![8]);
    node.step(append_of_two(9)).unwrap();
    assert!(!held(&node.messages_now()).contains(&9), "9 is past 8");
    let fifth = issue(&mut node);
    assert_eq!(promise_of(fourth.2), Some((15, 2)));
    assert_eq!(promise_of(fifth.2), Some((17, 2)));
    // The reached period: the reach doubles to 16, and 9 is answered under the promise of 15.
    persist(&mut node, &fourth);
    assert_eq!(held(&node.messages_now()), vec![9]);
    // The promise of 15 (stated at 7) served while two entries came, short of it: a stall.
    persist(&mut node, &fifth);
    // Entries come again, two writes out at once (depth 2), none durable yet.
    node.step(append_of_two(10)).unwrap();
    assert_eq!(held(&node.messages_now()), vec![10]);
    let sixth = issue(&mut node);
    assert_eq!(
        promise_of(sixth.2),
        Some((26, 2)),
        "the reach of 16 kept, stated with the entry it brings"
    );
    node.step(append_of_two(11)).unwrap();
    assert_eq!(held(&node.messages_now()), vec![11]);
    let seventh = issue(&mut node);
    for index in 12..=17 {
        node.step(append_of_two(index)).unwrap();
        assert_eq!(
            held(&node.messages_now()),
            vec![index],
            "{index} is under the durable promise of 17 and every promise out"
        );
    }
    node.step(append_of_two(18)).unwrap();
    assert!(
        !held(&node.messages_now()).contains(&18),
        "18 is past the durable promise of 17: its answer waits"
    );
    persist(&mut node, &sixth);
    assert_eq!(
        held(&node.messages_now()),
        vec![18],
        "answered once the promise of 26 is durable"
    );
    persist(&mut node, &seventh);
}

/// The held answers among `messages`, by index.
fn held_of(messages: &[Message]) -> Vec<u64> {
    messages
        .iter()
        .filter(|message| message.held)
        .map(|message| message.index)
        .collect()
}

/// The reached period of `a_period_that_brought_few_entries_never_shrinks_the_reach_while_entries_come`
/// with the owner's clock read at `at` (none: no clock read): as the promise of 8 (stated at 6)
/// becomes durable, as entry 7 comes and the promise of 15 is taken, as entries 8 and 9 come (8
/// reaches the promise) and the promise of 17 is taken, and as both become durable. The node,
/// and the write that entry 10 brings.
fn reached_period_timed(at: Option<[u64; 4]>) -> (RawNode<Memory>, Issued) {
    let clock = |node: &mut RawNode<Memory>, reading: usize| {
        if let Some(at) = at {
            node.set_lease_clock(at[reading]);
        }
    };
    let mut node = follower_with(apart(2));
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    node.step(append_of_two(5)).unwrap();
    let second = issue(&mut node);
    persist(&mut node, &first);
    node.step(append_of_two(6)).unwrap();
    let third = issue(&mut node);
    assert_eq!(promise_of(third.2), Some((8, 2)));
    persist(&mut node, &second);
    clock(&mut node, 0);
    persist(&mut node, &third);
    clock(&mut node, 1);
    node.step(append_of_two(7)).unwrap();
    assert_eq!(held_of(&node.messages_now()), vec![7]);
    let fourth = issue(&mut node);
    assert_eq!(promise_of(fourth.2), Some((15, 2)));
    clock(&mut node, 2);
    node.step(append_of_two(8)).unwrap();
    assert_eq!(held_of(&node.messages_now()), vec![8]);
    node.step(append_of_two(9)).unwrap();
    assert!(!held_of(&node.messages_now()).contains(&9), "9 is past 8");
    let fifth = issue(&mut node);
    clock(&mut node, 3);
    persist(&mut node, &fourth);
    persist(&mut node, &fifth);
    node.step(append_of_two(10)).unwrap();
    let sixth = issue(&mut node);
    (node, sixth)
}

/// R-8 (H-R8f, CP-T1.8, AC-T1.8.5): a period whose promise the log reached early grows the reach
/// to what the period would have brought at the rate the promise's entries came, timed on the
/// owner's clock, in one write, where doubling alone waits a write for each step: nine groups on
/// one drive spent their whole measured window doubling (W33A). Do: the promise of 8 becomes
/// durable with the log at 6; entry 7 comes 0.25 ms later and 8, reaching it, 0.25 ms after 7;
/// the next promise becomes durable 150 ms after it did. Expect: the reach is 1 × 150 / 0.25 =
/// 600 where doubling gave 16, so entry 10 states the promise of 610, and every append through
/// 610 is answered from memory once it is durable, and 611 is not.
#[test]
fn a_promise_reached_early_in_its_period_grows_the_reach_to_what_the_period_brings_at_its_rate() {
    const AT: u64 = 1_000_000_000;
    let at = [AT, AT + 250_000, AT + 500_000, AT + 150_000_000];
    let (mut node, sixth) = reached_period_timed(Some(at));
    assert_eq!(
        promise_of(sixth.2),
        Some((610, 2)),
        "1 entry in 0.25 ms of a 150 ms period: it brings 600"
    );
    persist(&mut node, &sixth);
    for index in 11..=610 {
        node.step(append_of_two(index)).unwrap();
        assert_eq!(
            held_of(&node.messages_now()),
            vec![index],
            "{index} is under the durable promise of 610"
        );
    }
    node.step(append_of_two(611)).unwrap();
    assert!(
        !held_of(&node.messages_now()).contains(&611),
        "611 is past the durable promise of 610: its answer waits"
    );
}

/// R-8 (H-R8f): where no clock times the fill, or it times none, the reach is slow start's
/// alone, and a fill as slow as its period measures no more than came. Do: run the reached
/// period with no clock read, a clock that stands still, one that runs back before the promise
/// of 15 is durable, to before the period and to within it, one that runs back as entry 7 comes
/// and on past where it stood, and one that times entries 7 and 8 coming over the whole 150 ms
/// period. Expect: each doubles the reach of 8 to 16 (`1 × 150 / 75 = 2` entries for the slow
/// fill; the spans across a clock that ran back would have brought 1,480,000 and 25,000,000), so
/// entry 10 states the promise of 26, as with no clock at all.
#[test]
fn a_fill_no_clock_times_or_as_slow_as_its_period_leaves_the_reach_to_slow_start() {
    const AT: u64 = 1_000_000_000;
    let schedules = [
        ("no clock", None),
        ("a clock standing still", Some([AT; 4])),
        (
            "a clock running back",
            Some([AT, AT + 250_000, AT + 500_000, AT - 1]),
        ),
        (
            "a clock running back within the period",
            Some([AT, AT + 149_000_000, AT + 149_000_100, AT + 148_000_000]),
        ),
        (
            "a clock running back and on",
            Some([AT, AT - 5, AT + 1, AT + 150_000_000]),
        ),
        (
            "a fill as slow as its period",
            Some([AT, AT + 75_000_000, AT + 150_000_000, AT + 150_000_000]),
        ),
    ];
    for (schedule, at) in schedules {
        let (_, sixth) = reached_period_timed(at);
        assert_eq!(promise_of(sixth.2), Some((26, 2)), "{schedule}");
    }
}

/// R-8 (H-R8f): a promise the log reached while its own write was out grows the reach as it
/// becomes durable, over the period from its taking: a member whose reach is below the writes its
/// leader has out reaches each promise before it is written, so a measure of its service alone
/// would leave it doubling. Do: take the promise of 15 with the log at 7, 10 ms after the promise
/// of 8 became durable; entry 8 comes 0.1 ms after the taking, and 9 to 15 0.3 ms after 8; it
/// becomes durable 170 ms after the promise of 8 did. Expect: the reach is 7 × 160 / 0.3 = 3,733
/// (the promise of 8 brought 1 × 170 / 0.1 = 1,700 from entry 7, its first, to 8; doubling 16),
/// so entry 16 states the promise of 3,749, and every append through it is answered from memory
/// once it is durable.
#[test]
fn a_promise_reached_while_written_grows_the_reach_from_its_taking() {
    const AT: u64 = 1_000_000_000;
    let mut node = follower_with(apart(2));
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    node.step(append_of_two(5)).unwrap();
    let second = issue(&mut node);
    persist(&mut node, &first);
    node.step(append_of_two(6)).unwrap();
    let third = issue(&mut node);
    assert_eq!(promise_of(third.2), Some((8, 2)));
    persist(&mut node, &second);
    node.set_lease_clock(AT);
    persist(&mut node, &third);
    node.set_lease_clock(AT + 10_000_000);
    node.step(append_of_two(7)).unwrap();
    let fourth = issue(&mut node);
    assert_eq!(promise_of(fourth.2), Some((15, 2)));
    node.set_lease_clock(AT + 10_100_000);
    node.step(append_of_two(8)).unwrap();
    node.set_lease_clock(AT + 10_400_000);
    for index in 9..=15 {
        node.step(append_of_two(index)).unwrap();
    }
    node.set_lease_clock(AT + 170_000_000);
    persist(&mut node, &fourth);
    node.step(append_of_two(16)).unwrap();
    let fifth = issue(&mut node);
    assert_eq!(
        promise_of(fifth.2),
        Some((3_749, 2)),
        "7 entries in 0.3 ms of 160 ms: a period brings 3,733"
    );
    persist(&mut node, &fifth);
    for index in 17..=3_749 {
        node.step(append_of_two(index)).unwrap();
        assert_eq!(
            held_of(&node.messages_now()),
            vec![index],
            "{index} is under the durable promise of 3,749"
        );
    }
}

/// H-R8b′ (REV-L131-L133 P3 #2): only a follower that answers for memory states a promise past
/// its log, so only its periods measure the reach. Do: make seventy of a fated leader's own
/// proposals durable, one write at a time. Expect: its reach stays none, where each write had
/// doubled it before (to the log's last index, which it would then promise as a follower).
#[test]
fn a_leaders_own_writes_never_grow_the_reach_it_would_promise_as_a_follower() {
    let mut node = leader_with(apart(1));
    for _ in 0..70 {
        node.propose(vec![], b"x".to_vec()).unwrap();
        let issued = issue(&mut node);
        persist(&mut node, &issued);
    }
    assert_eq!(node.raft.state(), StateRole::Leader);
    assert_eq!(node.raft.held_commit.ahead, 0);
}

/// H-R8b′ (W31A): a quiet spell halves the reach and never erases a learned one. Do: let a
/// follower's first write measure a reach of one entry, end an election timeout of ticks with
/// nothing taken, then take its leader's next entry and make that write durable. Expect: the write
/// states a promise of the term past its log, and the entry after it is answered from memory at
/// once. A reach of one halved to none stated no promise there, so after every spell its held
/// answers waited for a second write (W31A's 9-group trace: three followers of nine groups).
#[test]
fn a_quiet_spell_never_halves_a_learned_reach_to_none() {
    let held = |messages: &[Message]| -> Vec<u64> {
        messages
            .iter()
            .filter(|message| message.held)
            .map(|message| message.index)
            .collect()
    };
    let mut node = follower_with(apart(2));
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 2);
    beat.commit = 2;
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    assert_eq!(promise_of(first.2), Some((0, 0)), "nothing measured yet");
    persist(&mut node, &first);
    assert_eq!(
        node.raft.held_commit.ahead, 1,
        "the log ran from 3, where it opened, to 4 while the first write was out"
    );
    for _ in 0..node.raft.config().election_tick {
        node.tick().unwrap();
        node.step(beat.clone()).unwrap();
    }
    assert!(node.raft.held_commit.idle, "a quiet spell");
    node.step(append_of_two(5)).unwrap();
    let after = issue(&mut node);
    assert!(
        promise_of(after.2).is_some_and(|(index, term)| term == 2 && index > 5),
        "the first write after the spell states a promise past its log: {:?}",
        after.2
    );
    persist(&mut node, &after);
    node.step(append_of_two(6)).unwrap();
    assert_eq!(
        held(&node.messages_now()),
        vec![6],
        "answered from memory under that promise"
    );
}

/// An election timeout of ticks at a follower whose leader beats and sends nothing, and the write that
/// drops its promise durable.
fn quiet_spell(node: &mut RawNode<Memory>) {
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 2);
    beat.commit = 2;
    for _ in 0..node.raft.config().election_tick {
        node.tick().unwrap();
        node.step(beat.clone()).unwrap();
    }
    assert!(node.raft.held_commit.idle, "a quiet spell");
    let dropped = issue(node);
    persist(node, &dropped);
    node.messages_now();
}
/// A follower just woken from a quiet spell, its owner's clock and the waves that waited for its disk,
/// after `waves` in a closed loop: one write, then waves of `wave` entries, each `turn` ns after the
/// one before was answered, the disk taking 8 ms a write, one write out at a time.
fn woken(waves: u64, wave: u64, turn: u64) -> (RawNode<Memory>, Vec<u64>) {
    const FLUSH: u64 = 8_000_000;
    let mut node = follower_with(apart(2));
    let mut now = 1_000_000_000;
    node.set_lease_clock(now);
    node.step(append_of_two(4)).unwrap();
    let write = issue(&mut node);
    persist(&mut node, &write);
    quiet_spell(&mut node);
    let (mut last, mut waited) = (4, Vec::new());
    let mut out: Option<(u64, Issued)> = None;
    for nth in 0..waves {
        now += turn;
        if let Some((ends, write)) = out.take_if(|(ends, _)| *ends <= now) {
            node.set_lease_clock(ends);
            persist(&mut node, &write);
        }
        node.set_lease_clock(now);
        let mut append = append_of_two(last + 1);
        last += if nth == 0 { 1 } else { wave };
        append.entries = (append.index + 1..=last).map(|index| entry(index, 2)).collect();
        node.step(append).unwrap();
        let mut answered = held_of(&node.messages_now()).contains(&last);
        if !answered {
            waited.push(nth);
        }
        loop {
            if out.is_none() {
                let write = issue(&mut node);
                answered |= held_of(&write.3).contains(&last);
                out = Some((now + FLUSH, write));
            }
            if answered {
                break;
            }
            let (ends, write) = out.take().unwrap();
            now = now.max(ends);
            node.set_lease_clock(now);
            persist(&mut node, &write);
            answered = node.raft.log().persisted() >= last
                || held_of(&node.messages_now()).contains(&last);
            if answered {
                break;
            }
        }
    }
    if let Some((ends, write)) = out {
        node.set_lease_clock(ends);
        persist(&mut node, &write);
    }
    (node, waited)
}

/// Amphora's replication.md, "Decision (W47C)" (CP-T1.8, AC-T1.8.5): a group that wakes waits for two
/// flushes, not for one of each size its reach grows through. Do: wake a follower with 200 waves of
/// 32 entries, 0.3 ms a turn. Expect: the first wave waits for its disk, since a quiet spell ended
/// its promise, and the second, since nothing yet said how fast they come; every one after is
/// answered from memory as it comes. Slow start alone has eight wait.
#[test]
fn w47c_a_woken_group_waits_for_two_flushes() {
    let (_, waited) = woken(200, 32, 300_000);
    assert_eq!(waited, [0, 1], "waves that waited for a disk");
}

/// Amphora's replication.md, "Decision (W47C)": a promise reaches as far as entries were seen to come, no
/// further. Do: wake a follower with one entry every 20 ms, longer than two writes; and with 32
/// every 0.3 ms. Expect: the first promises no more than slow start would, at most two entries past
/// its log; the second, with its second wave, what two writes of 8 ms bring at 32 in 0.3 ms: 1,706.
#[test]
fn w47c_a_woken_members_promise_reaches_what_was_seen_to_come() {
    // Entry 5 and then the second wave, whose write's promise is the durable one.
    for (wave, turn, past) in [(1, 20_000_000, 2), (32, 300_000, 1_706)] {
        let (node, _) = woken(2, wave, turn);
        let promised = node.raft.held_commit.durable.0;
        assert_eq!((promised.index, promised.term), (5 + wave + past, 2));
    }
}

/// Amphora's replication.md, "Decision (W47C)": a quiet spell ends a woken member's promise as it ends any,
/// so a group stopped while it is idle opens with no member marked. Do: wake a follower with two
/// waves, and stop it; stop another such after a quiet spell more. Expect: the first opens marked
/// through its promise, the second unmarked.
#[test]
fn w47c_a_group_stopped_while_idle_opens_clean() {
    let opened = |node: &RawNode<Memory>| RawNode::new(&apart(2), node.store().clone()).unwrap();
    let (mut node, _) = woken(3, 32, 300_000);
    assert!(opened(&node).raft.held_commit.mark.is_some());
    quiet_spell(&mut node);
    assert_eq!(opened(&node).raft.held_commit.mark, None);
}

/// R-8: without fates nothing changes: no promise, no held answer, no incarnation on the wire.
#[test]
fn without_fates_there_is_no_promise_nor_held_answer() {
    let mut node = follower_with(with_depth(2, 2));
    node.step(append_of_two(4)).unwrap();
    let mut ready = node.ready().unwrap();
    assert_eq!(promise_of(ready.hard_state().copied()), Some((0, 0)));
    assert!(ready.take_held_messages().is_empty());
    let mut leader = proposing(with_depth(1, 2));
    let sent = drain(&mut leader);
    assert!(sent.iter().all(|message| message.incarnation == 0));
}

/// R-8: a member that opens with a promise its log does not reach may have answered for
/// entries its disk lacks: it is marked through it, judges votes by it, and asks its leader
/// where its log ends. Answered for its own incarnation, the mark narrows to that end, and ends
/// once its durable log reaches it; an answer for another incarnation changes nothing.
#[test]
fn a_member_opened_with_a_promise_is_marked_and_its_leader_narrows_the_mark() {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.append(&[
        entry(1, 1),
        entry(2, 1),
        entry(3, 1),
        entry(4, 2),
        entry(5, 2),
    ]);
    store.hard_state = HardState {
        term: 2,
        vote: 1,
        commit: 2,
        // A persist row's restore: the last index there is.
        held_index: u64::MAX,
        held_term: 2,
    };
    let mut config = apart(2);
    config.incarnation = 77;
    let mut node = RawNode::new(&config, store).unwrap();
    let mark = node.raft.lost().unwrap();
    assert_eq!((mark.index, mark.term), (u64::MAX - 1, 2));
    // A candidate whose log ends at 5 of term 2 lacks what the mark marks.
    let mut vote = answer(MessageType::MsgRequestPreVote, 3, 2, 3);
    vote.index = 5;
    vote.log_term = 2;
    node.step(vote).unwrap();
    let refused = drain(&mut node)
        .into_iter()
        .find(|message| message.msg_type == MessageType::MsgRequestPreVoteResponse)
        .unwrap();
    assert!(refused.reject);
    // The leader's heartbeat: the member answers stating its incarnation.
    let mut beat = answer(MessageType::MsgHeartbeat, 1, 2, 2);
    beat.commit = 2;
    node.step(beat.clone()).unwrap();
    let answers = drain(&mut node);
    assert!(answers.iter().any(|message| {
        message.msg_type == MessageType::MsgHeartbeatResponse && message.incarnation == 77
    }));
    // An end stated to another incarnation narrows nothing.
    let mut stale = beat.clone();
    stale.incarnation = 76;
    stale.end = 5;
    node.step(stale).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.lost().map(|mark| mark.index), Some(u64::MAX - 1));
    // Its own: the mark narrows to the leader's end, and its promise with it.
    let mut told = beat;
    told.incarnation = 77;
    told.end = 6;
    node.step(told).unwrap();
    let mark = node.raft.lost().unwrap();
    assert_eq!((mark.index, mark.term), (6, 2));
    assert_eq!(promise_of(Some(node.raft.hard_state())), Some((6, 2)));
    // The leader's entry 6, durable, ends the mark.
    node.step(append_of_two(6)).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.lost(), None);
}

/// R-8: a promise's mark ends in the log's order, the order elections judge claims by: a log
/// whose last entry is of an earlier term does not end a mark past its index, as storage's
/// index-only rule would. It ends once the leader's entries of the mark's term are on the disk.
#[test]
fn a_stale_tail_of_an_earlier_term_never_ends_a_promise_mark() {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.append(&[
        entry(1, 1),
        entry(2, 1),
        entry(3, 1),
        entry(4, 1),
        entry(5, 1),
        entry(6, 1),
    ]);
    store.hard_state = HardState {
        term: 2,
        vote: 1,
        commit: 2,
        held_index: 5,
        held_term: 2,
    };
    let mut node = RawNode::new(&apart(2), store).unwrap();
    let mark = node.raft.lost().unwrap();
    assert_eq!(
        (mark.index, mark.term),
        (5, 2),
        "6 of term 1 is past 5, and ends nothing"
    );
    // The leader's entries 4 and 5 of term 2 replace the tail; durable, they end the mark.
    let mut append = answer(MessageType::MsgAppend, 1, 2, 2);
    append.index = 3;
    append.log_term = 1;
    append.commit = 2;
    append.entries = vec![entry(4, 2), entry(5, 2)];
    node.step(append).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.lost(), None);
}

/// R-8: a leader answers a member's incarnation at once, with a heartbeat stating where its log
/// ends, and its heartbeats state it while the member asks; an answer stating none ends it.
#[test]
fn a_leader_answers_an_asking_incarnation_with_its_end() {
    let mut node = proposing(apart(1));
    drain(&mut node);
    let mut asking = answer(MessageType::MsgHeartbeatResponse, 2, 1, 1);
    asking.incarnation = 77;
    node.step(asking).unwrap();
    let told = drain(&mut node)
        .into_iter()
        .find(|message| message.msg_type == MessageType::MsgHeartbeat && message.to == 2)
        .unwrap();
    assert_eq!((told.incarnation, told.end), (77, 2));
    node.step(answer(MessageType::MsgHeartbeatResponse, 2, 1, 1))
        .unwrap();
    for _ in 0..3 {
        node.tick().unwrap();
    }
    let beats = drain(&mut node);
    assert!(
        beats
            .iter()
            .filter(|message| message.msg_type == MessageType::MsgHeartbeat)
            .all(|message| message.incarnation == 0)
    );
}

/// R-8: quieted ahead of a planned stop, a member gives no more held answers and its promise drops
/// once its disk holds what it answered for, so a group stopped and started whole opens
/// unmarked.
#[test]
fn a_quieted_member_drops_its_promise_once_its_disk_holds_what_it_answered_for() {
    let mut node = follower_with(apart(2));
    node.step(append_of_two(4)).unwrap();
    let first = issue(&mut node);
    node.step(append_of_two(5)).unwrap();
    let second = issue(&mut node);
    persist(&mut node, &first);
    node.step(append_of_two(6)).unwrap();
    let third = issue(&mut node);
    assert_eq!(promise_of(third.2), Some((8, 2)));
    persist(&mut node, &second);
    persist(&mut node, &third);
    node.step(append_of_two(7)).unwrap();
    assert!(node.messages_now().iter().any(|message| message.held));
    node.quiet_held().unwrap();
    assert!(!node.held_settled());
    node.step(append_of_two(8)).unwrap();
    let rest = drain(&mut node);
    assert!(rest.iter().all(|message| !message.held));
    assert!(node.held_settled());
    assert_eq!(promise_of(Some(node.raft.hard_state())), Some((0, 0)));
}

#[test]
fn witness_is_non_electable_skipped_on_transfer_and_preserved_across_restore() {
    // 1) A witness voter is never promotable, refuses direct campaign and MsgTimeoutNow, and
    // never starts elections on ticks.
    let mut witness_cfg = config(3);
    witness_cfg.witness = true;
    witness_cfg.priority = 10;
    let mut witness = RawNode::new(&witness_cfg, Memory::with_voters(&[1, 2, 3])).unwrap();
    assert!(witness.is_witness(3));
    assert!(!witness.raft.promotable());
    assert_eq!(witness.campaign(), Err(Error::NotPromotable));
    for _ in 0..100 {
        assert!(!witness.tick().unwrap());
    }
    assert_eq!(witness.raft.state(), StateRole::Follower);

    // MsgTimeoutNow directed to a witness is refused without electing it.
    let timeout = Message {
        msg_type: MessageType::MsgTimeoutNow,
        from: 1,
        to: 3,
        term: 1,
        ..Message::default()
    };
    assert_eq!(witness.step(timeout), Err(Error::NotPromotable));
    assert_eq!(witness.raft.state(), StateRole::Follower);

    // Witness still grants votes to data voters (even lower/negative-priority candidates) when
    // their log is up to date.
    let mut vote_req = Message {
        msg_type: MessageType::MsgRequestVote,
        from: 1,
        to: 3,
        term: 2,
        index: 0,
        log_term: 0,
        priority: -5,
        ..Message::default()
    };
    witness.step(vote_req.clone()).unwrap();
    let sent = drain(&mut witness);
    assert!(
        sent.iter()
            .any(|m| m.msg_type == MessageType::MsgRequestVoteResponse && !m.reject),
        "witness must grant vote to up-to-date data voter"
    );

    // 2) Leader transfer and hand-over skip witness peers.
    let mut lead = leader();
    lead.set_witness(3, true).unwrap();
    assert!(lead.is_witness(3));
    assert!(!lead.is_witness(2));
    // Bring both 2 and 3 up to date with leader's log.
    let last = lead.raft.log().last_index().unwrap();
    for peer in [2, 3] {
        let mut ack = answer(MessageType::MsgAppendResponse, peer, 1, lead.raft.term());
        ack.index = last;
        lead.step(ack).unwrap();
    }
    drain(&mut lead);
    // Attempting to transfer leadership to witness 3 is ignored (no transferee, no TimeoutNow).
    lead.transfer_leader(3).unwrap();
    assert_eq!(lead.raft.lead_transferee(), None);
    let msgs = drain(&mut lead);
    assert!(
        !msgs
            .iter()
            .any(|m| m.to == 3 && m.msg_type == MessageType::MsgTimeoutNow)
    );
    // Transferring to data voter 2 still works immediately.
    lead.transfer_leader(2).unwrap();
    assert_eq!(lead.raft.lead_transferee(), Some(2));
    let msgs = drain(&mut lead);
    assert!(
        msgs.iter()
            .any(|m| m.to == 2 && m.msg_type == MessageType::MsgTimeoutNow)
    );

    // 3) Raft::restore preserves witness marks for IDs that remain voters and drops removed ones.
    let mut fol = follower();
    fol.set_witness(3, true).unwrap();
    assert!(fol.is_witness(3));
    let snap_keep = snapshot(5, 2, &[1, 2, 3]);
    assert!(fol.raft.restore(snap_keep).unwrap());
    assert!(fol.is_witness(3));
    assert!(!fol.is_witness(2));
    let snap_drop = snapshot(8, 3, &[1, 2, 4]);
    assert!(fol.raft.restore(snap_drop).unwrap());
    assert!(!fol.is_witness(3));
    // Silence unused variable warning on vote_req clone check.
    vote_req.term = 3;
}

#[test]
fn forbid_even_quorum_shrink_rejects_cliff_and_allows_joint_or_add_then_remove() {
    use crate::proto::{ConfChangeTransition, ConfChangeType};

    let mut cfg = config(1);
    cfg.forbid_even_quorum_shrink = true;
    let mut lead = leader_with(cfg);

    // 3 -> 2 removal rejected.
    let remove3 = ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: ConfChangeType::RemoveNode,
            node_id: 3,
        }],
        context: Vec::new(),
    };
    assert!(matches!(
        lead.propose_conf_change(Vec::new(), &remove3),
        Err(Error::Settings(_))
    ));

    // 3 -> 2 demotion to learner rejected.
    let demote3 = ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: ConfChangeType::AddLearnerNode,
            node_id: 3,
        }],
        context: Vec::new(),
    };
    assert!(matches!(
        lead.propose_conf_change(Vec::new(), &demote3),
        Err(Error::Settings(_))
    ));

    // Joint replacement (remove 3 + add voter 4 in the same joint change) succeeds (3 -> 3).
    let joint_replace = ConfChangeV2 {
        transition: ConfChangeTransition::Explicit,
        changes: vec![
            ConfChangeSingle {
                change_type: ConfChangeType::RemoveNode,
                node_id: 3,
            },
            ConfChangeSingle {
                change_type: ConfChangeType::AddNode,
                node_id: 4,
            },
        ],
        context: Vec::new(),
    };
    lead.propose_conf_change(Vec::new(), &joint_replace)
        .unwrap();
    let _ = drain(&mut lead);
    assert!(lead.raft.configuration().is_joint());
    assert_eq!(lead.raft.configuration().voters(), &[1, 2, 4]);

    // Separate cluster: 3 -> 4 -> 3 two-step replacement succeeds.
    let mut cfg2 = config(1);
    cfg2.forbid_even_quorum_shrink = true;
    let mut lead2 = leader_with(cfg2);
    let add4 = ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: ConfChangeType::AddNode,
            node_id: 4,
        }],
        context: Vec::new(),
    };
    lead2.propose_conf_change(Vec::new(), &add4).unwrap();
    let _ = drain(&mut lead2);
    let last = lead2.raft.log().last_index().unwrap();
    for peer in [2, 3, 4] {
        let mut ack = answer(MessageType::MsgAppendResponse, peer, 1, lead2.raft.term());
        ack.index = last;
        lead2.step(ack).unwrap();
    }
    let _ = drain(&mut lead2);
    lead2.apply_conf_change(&add4).unwrap();
    assert_eq!(lead2.raft.configuration().voters(), &[1, 2, 3, 4]);
    // Now 4 -> 3 shrink succeeds.
    lead2.propose_conf_change(Vec::new(), &remove3).unwrap();
    let _ = drain(&mut lead2);
    assert_eq!(lead2.raft.configuration().voters(), &[1, 2, 4]);
}

#[test]
fn flapping_detector_flags_rapid_raft_elections_without_blocking() {
    use std::time::Duration;

    let mut nodes = [
        RawNode::new(&config(1), Memory::with_voters(&[1, 2, 3])).unwrap(),
        RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap(),
        RawNode::new(&config(3), Memory::with_voters(&[1, 2, 3])).unwrap(),
    ];
    let elect = |nodes: &mut [RawNode<Memory>; 3], candidate: usize| {
        nodes[candidate].campaign().unwrap();
        let mut inbox = drain(&mut nodes[candidate]);
        for _ in 0..32 {
            if inbox.is_empty() {
                break;
            }
            let batch = std::mem::take(&mut inbox);
            for msg in batch {
                let to = usize::try_from(msg.to).unwrap() - 1;
                let _ = nodes[to].step(msg);
                inbox.extend(drain(&mut nodes[to]));
            }
        }
        assert_eq!(nodes[candidate].raft.state(), StateRole::Leader);
    };

    let span = Duration::from_millis(50);
    let mut detector = crate::FlappingDetector::from_election_span(span, 4, 3).unwrap();
    let ms = 1_000_000u64;

    // Three rapid leader transitions within the 200ms window: elections never blocked, flapping flagged.
    elect(&mut nodes, 0);
    let r1 = detector.observe(10 * ms, nodes[0].raft.term(), nodes[0].raft.leader_id());
    assert!(!r1.flapping);

    // Expire leader 0's lease on followers 1 and 2 so candidate 1 wins election cleanly.
    for _ in 0..10 {
        let _ = nodes[1].tick();
        let _ = nodes[2].tick();
    }
    let _ = drain(&mut nodes[1]);
    let _ = drain(&mut nodes[2]);
    elect(&mut nodes, 1);
    let r2 = detector.observe(60 * ms, nodes[1].raft.term(), nodes[1].raft.leader_id());
    assert!(!r2.flapping);

    // Expire leader 1's lease on followers 0 and 2 so candidate 2 wins election cleanly.
    for _ in 0..10 {
        let _ = nodes[0].tick();
        let _ = nodes[2].tick();
    }
    let _ = drain(&mut nodes[0]);
    let _ = drain(&mut nodes[2]);
    elect(&mut nodes, 2);
    let r3 = detector.observe(110 * ms, nodes[2].raft.term(), nodes[2].raft.leader_id());
    assert!(r3.flapping);
    assert_eq!(r3.transitions_in_window, 3);
    assert_eq!(nodes[2].raft.state(), StateRole::Leader);

    // Once quiet past the window, flapping clears without interfering with the leader.
    assert!(!detector.is_flapping(500 * ms));
}

#[test]
fn witness_is_skipped_by_hand_over_and_hand_leadership_on() {
    use crate::proto::{ConfChangeTransition, ConfChangeType};
    use std::time::Duration;

    // 1) `hand_over()` under Elections::Suspicion must NEVER name a witness as heir even if the
    // witness has higher matched index and is trusted/ordered before data voter 2.
    let mut cfg = config(1);
    cfg.elections = crate::Elections::Suspicion;
    let mut lead = leader_with(cfg);
    lead.set_witness(3, true).unwrap();
    lead.set_timing(crate::Timing {
        span: Duration::from_millis(10),
        round: Duration::from_millis(5),
        election: Duration::from_millis(20),
    })
    .unwrap();
    let last = lead.raft.log().last_index().unwrap();
    // Witness 3 is caught up to `last`; data voter 2 lags behind.
    let mut ack3 = answer(MessageType::MsgAppendResponse, 3, 1, lead.raft.term());
    ack3.index = last;
    lead.step(ack3).unwrap();
    let _ = drain(&mut lead);
    // Suspect both peers so the leader has no trusted quorum and calls `hand_over(true)` repeatedly.
    lead.suspect(2).unwrap();
    lead.suspect(3).unwrap();
    let mut now_ns = 1_000_000u64;
    let mut orders = Vec::new();
    for _ in 0..6 {
        let _ = lead.wake(now_ns).unwrap();
        for msg in drain(&mut lead) {
            if msg.msg_type == MessageType::MsgTimeoutNow {
                orders.push(msg.to);
            }
        }
        now_ns += 50_000_000;
    }
    assert!(!orders.is_empty(), "expected hand_over TimeoutNow orders");
    assert!(
        orders.iter().all(|&to| to == 2),
        "hand_over must skip witness 3 and only order data voter 2, got {orders:?}"
    );

    // 2) `hand_leadership_on()` when leader removes itself must skip witness 3 even if witness 3
    // is the only peer at `last`, and pick data voter 2 once 2 is at `last`.
    let mut lead2 = leader();
    lead2.set_witness(3, true).unwrap();
    let remove1 = ConfChangeV2 {
        transition: ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: ConfChangeType::RemoveNode,
            node_id: 1,
        }],
        context: Vec::new(),
    };
    lead2.propose_conf_change(Vec::new(), &remove1).unwrap();
    let _ = drain(&mut lead2);
    let conf_idx = lead2.raft.log().last_index().unwrap();
    // Both 2 and 3 acknowledge through conf_idx so remove1 commits (witness 3 is NOT picked).
    let mut ack3 = answer(MessageType::MsgAppendResponse, 3, 1, lead2.raft.term());
    ack3.index = conf_idx;
    lead2.step(ack3).unwrap();
    let mut ack2 = answer(MessageType::MsgAppendResponse, 2, 1, lead2.raft.term());
    ack2.index = conf_idx;
    lead2.step(ack2).unwrap();
    let msgs = drain(&mut lead2);
    assert_eq!(lead2.raft.state(), StateRole::Follower);
    assert!(
        !msgs
            .iter()
            .any(|m| m.to == 3 && m.msg_type == MessageType::MsgTimeoutNow),
        "hand_leadership_on must never send TimeoutNow to witness 3"
    );
    assert!(
        msgs.iter()
            .any(|m| m.to == 2 && m.msg_type == MessageType::MsgTimeoutNow),
        "hand_leadership_on should hand leadership to data voter 2"
    );

    // 3) `left_no_quorum()` must NOT count a trusted witness as a `trusted_heir`: in a 4-voter
    // cluster `[1, 2, 3 (witness), 4]` where data voters 2 and 4 are suspected (leaving `{1, 3}`
    // without quorum and ONLY witness 3 trusted), the hand-over order must wait (`Arm::Unset`
    // past `now_ns`) instead of firing immediately at `now_ns`.
    let mut cfg4 = config(1);
    cfg4.elections = crate::Elections::Suspicion;
    let mut lead4 = RawNode::new(&cfg4, Memory::with_voters(&[1, 2, 3, 4])).unwrap();
    lead4.campaign().unwrap();
    let _ = drain(&mut lead4);
    for from in [2u64, 3] {
        lead4
            .step(answer(MessageType::MsgRequestPreVoteResponse, from, 1, 1))
            .unwrap();
    }
    let _ = drain(&mut lead4);
    for from in [2u64, 3] {
        lead4
            .step(answer(MessageType::MsgRequestVoteResponse, from, 1, 1))
            .unwrap();
    }
    assert_eq!(lead4.raft.state(), StateRole::Leader);
    let _ = drain(&mut lead4);
    lead4.set_witness(3, true).unwrap();
    lead4
        .set_timing(crate::Timing {
            span: Duration::from_millis(10),
            round: Duration::from_millis(5),
            election: Duration::from_millis(20),
        })
        .unwrap();
    let t0 = 1_000_000u64;
    let _ = lead4.wake(t0).unwrap();
    let _ = drain(&mut lead4);
    lead4.suspect(2).unwrap();
    lead4.suspect(4).unwrap();
    // Because witness 3 is NOT a trusted_heir, waking immediately at `t0` must emit zero
    // TimeoutNow orders and instead schedule the deferred round+draw wake past `t0`.
    let _ = lead4.wake(t0).unwrap();
    let next_wake = lead4.deadline();
    let immediate = drain(&mut lead4);
    assert!(
        !immediate
            .iter()
            .any(|m| m.msg_type == MessageType::MsgTimeoutNow),
        "trusted witness alone must not trigger immediate TimeoutNow at t0: {immediate:?}"
    );
    assert!(
        next_wake.is_some_and(|w| w > t0),
        "expected deferred wake past t0 when only witness is trusted, got {next_wake:?}"
    );
}

fn lease_config(id: u64, lease_duration_ns: u64) -> Config {
    Config {
        lease_read: Some(crate::LeaseReadConfig { lease_duration_ns }),
        ..config(id)
    }
}

fn lease_leader(duration_ns: u64, t0: u64) -> RawNode<Memory> {
    let mut node = RawNode::new(
        &lease_config(1, duration_ns),
        Memory::with_voters(&[1, 2, 3]),
    )
    .unwrap();
    node.set_lease_clock(t0);
    node.campaign().unwrap();
    let asked = drain(&mut node);
    assert!(
        asked
            .iter()
            .all(|m| m.msg_type == MessageType::MsgRequestPreVote)
    );
    node.step_at(answer(MessageType::MsgRequestPreVoteResponse, 2, 1, 1), t0)
        .unwrap();
    drain(&mut node);
    node.step_at(answer(MessageType::MsgRequestVoteResponse, 2, 1, 1), t0)
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Leader);
    node
}

fn drain_with_reads(node: &mut RawNode<Memory>) -> (Vec<Message>, Vec<crate::ReadState>) {
    let mut messages = Vec::new();
    let mut reads = Vec::new();
    while node.has_ready() {
        drain_once(node, &mut messages, &mut reads);
    }
    (messages, reads)
}

/// One `Ready` of `node` handled as its owner would, adding what it sent and the reads it
/// answered.
fn drain_once(
    node: &mut RawNode<Memory>,
    messages: &mut Vec<Message>,
    reads: &mut Vec<crate::ReadState>,
) {
    let mut ready: Ready = node.ready().unwrap();
    if let Some(snapshot) = ready.snapshot() {
        let snapshot = snapshot.clone();
        node.store_mut().install(snapshot);
    }
    let entries = ready.entries().to_vec();
    node.store_mut().append(&entries);
    if let Some(hard) = ready.hard_state() {
        let hard = *hard;
        node.store_mut().hard_state = hard;
    }
    reads.extend(ready.take_read_states());
    messages.extend(ready.take_messages());
    messages.extend(ready.take_persisted_messages());
    let mut applied = ready.committed_entries().last().map(|entry| entry.index);
    let mut light = node.advance_append(ready).unwrap();
    messages.extend(light.take_messages());
    applied = light
        .committed_entries()
        .last()
        .map(|entry| entry.index)
        .or(applied);
    if let Some(applied) = applied {
        node.advance_apply_to(applied).unwrap();
    }
}

#[test]
fn lease_read_config_validation_rejects_invalid_combinations() {
    let bad_dur = lease_config(1, 0);
    assert!(matches!(
        RawNode::new(&bad_dur, Memory::with_voters(&[1])),
        Err(Error::Settings(_))
    ));

    let mut no_cq = lease_config(1, 1_000);
    no_cq.check_quorum = false;
    assert!(matches!(
        RawNode::new(&no_cq, Memory::with_voters(&[1])),
        Err(Error::Settings(_))
    ));

    let mut suspicion = lease_config(1, 1_000);
    suspicion.elections = crate::Elections::Suspicion;
    assert!(matches!(
        RawNode::new(&suspicion, Memory::with_voters(&[1])),
        Err(Error::Settings(_))
    ));

    // A lease ends at what its voters granted, however long the leader waits for a quorum.
    let mut node = RawNode::new(&lease_config(1, 1_000), Memory::with_voters(&[1])).unwrap();
    node.raft.set_quorum_patience(1).unwrap();
}

/// The leader pings at `send_ns`; `peer` answers that heartbeat granting `granted_ns`, heard at
/// `recv_ns`.
fn grant_lease(
    node: &mut RawNode<Memory>,
    peer: u64,
    send_ns: u64,
    granted_ns: u64,
    recv_ns: u64,
) {
    node.ping_at(send_ns).unwrap();
    let (msgs, _) = drain_with_reads(node);
    let beat = msgs
        .iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == peer)
        .unwrap();
    let mut granted = answer(MessageType::MsgHeartbeatResponse, peer, 1, node.raft.term());
    granted.context = beat.context.clone();
    granted.lease_ns = granted_ns;
    node.step_at(granted, recv_ns).unwrap();
}

/// The leader's entry of its term, committed by member `peer`'s append answer: the reads it held.
fn commit_noop(node: &mut RawNode<Memory>, peer: u64, at_ns: u64) -> Vec<crate::ReadState> {
    let mut ack = answer(MessageType::MsgAppendResponse, peer, 1, node.raft.term());
    ack.index = node.raft.log().last_index().unwrap();
    node.step_at(ack, at_ns).unwrap();
    drain_with_reads(node).1
}

/// Member `id`, a follower of member 1 in term 1 that holds its term durably, its clock at
/// `now_ns`, granting at most `duration_ns`.
fn lease_follower(id: u64, duration_ns: u64, now_ns: u64) -> RawNode<Memory> {
    let mut node = RawNode::new(
        &lease_config(id, duration_ns),
        Memory::with_voters(&[1, 2, 3]),
    )
    .unwrap();
    node.set_lease_clock(now_ns);
    node.step_at(answer(MessageType::MsgHeartbeat, 1, id, 1), now_ns)
        .unwrap();
    drain_with_reads(&mut node);
    node
}

/// Member 1's heartbeat of term 1 asking `asked_ns`, heard by member `to` at `now_ns`: the lease
/// its answer granted.
fn hear_ask(node: &mut RawNode<Memory>, to: u64, asked_ns: u64, now_ns: u64) -> u64 {
    let mut beat = answer(MessageType::MsgHeartbeat, 1, to, 1);
    beat.lease_ns = asked_ns;
    node.step_at(beat, now_ns).unwrap();
    let (msgs, _) = drain_with_reads(node);
    msgs.iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeatResponse)
        .map_or(0, |m| m.lease_ns)
}

/// Member 3 asks member `to` for its vote (or pre-vote) in `term` with a log as long as its own:
/// whether it was granted, or `None` for no answer.
fn ask_vote(
    node: &mut RawNode<Memory>,
    kind: MessageType,
    to: u64,
    term: u64,
    transfer: bool,
    now_ns: u64,
) -> Option<bool> {
    let mut ask = answer(kind, 3, to, term);
    ask.index = node.raft.log().last_index().unwrap();
    ask.log_term = node.raft.log().last_term().unwrap();
    if transfer {
        ask.context = crate::proto::CAMPAIGN_TRANSFER.to_vec();
    }
    node.step_at(ask, now_ns).unwrap();
    let (msgs, _) = drain_with_reads(node);
    let answered = if kind == MessageType::MsgRequestVote {
        MessageType::MsgRequestVoteResponse
    } else {
        MessageType::MsgRequestPreVoteResponse
    };
    msgs.iter()
        .find(|m| m.msg_type == answered && m.to == 3)
        .map(|m| !m.reject)
}

/// Ticks `node` past any election timeout at `now_ns`: whether it asked for (pre-)votes.
fn ticks_campaign(node: &mut RawNode<Memory>, now_ns: u64) -> bool {
    let mut asked = false;
    for _ in 0..3 * node.raft.config().election_tick {
        node.tick_at(now_ns).unwrap();
        let (msgs, _) = drain_with_reads(node);
        asked |= msgs.iter().any(|m| {
            matches!(
                m.msg_type,
                MessageType::MsgRequestPreVote | MessageType::MsgRequestVote
            )
        });
    }
    asked
}

/// CP-T1.8 (C2, AC-T1.8.3): a leader answers a read with no round trip and no message while a
/// quorum's grants hold, 9/11 of each grant from the heartbeat it answered; never before an entry
/// of its term commits (Raft §5.4.2); and asks the quorum again once they end, its clock runs
/// back, or only an append answered (an append's answer grants nothing).
#[test]
fn a_leader_reads_at_once_under_granted_leases_and_round_trips_after() {
    let mut node = lease_leader(1_100, 10_000);
    drain_with_reads(&mut node);
    node.ping_at(10_100).unwrap();
    let (msgs, _) = drain_with_reads(&mut node);
    let beats: Vec<_> = msgs
        .iter()
        .filter(|m| m.msg_type == MessageType::MsgHeartbeat)
        .collect();
    assert_eq!(beats.len(), 2);
    assert!(beats.iter().all(|m| m.lease_ns == 1_100), "{beats:?}");

    grant_lease(&mut node, 2, 10_200, 1_100, 10_250);
    assert!(!node.raft.commit_to_current_term());
    assert_eq!(node.lease_until_ns(), 0);
    node.read_index_at(b"before-commit".to_vec(), 10_300)
        .unwrap();
    let (_, reads) = drain_with_reads(&mut node);
    assert!(reads.is_empty());

    // 1_100 x 9/11 = 900 past the heartbeat sent at 10_200; the held read is answered then.
    let released = commit_noop(&mut node, 2, 10_400);
    assert_eq!(node.lease_until_ns(), 11_100);
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].request_ctx, b"before-commit");

    node.read_index_at(b"leased".to_vec(), 11_099).unwrap();
    let (msgs, reads) = drain_with_reads(&mut node);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].request_ctx, b"leased");
    assert!(msgs.is_empty(), "a leased read sends nothing: {msgs:?}");

    node.read_index_at(b"ended".to_vec(), 11_100).unwrap();
    let (msgs, reads) = drain_with_reads(&mut node);
    assert!(reads.is_empty());
    assert!(msgs.iter().any(|m| m.msg_type == MessageType::MsgHeartbeat));

    // A follower that grants less than asked bounds the lease by its grant: 500 x 9/11 = 409.
    grant_lease(&mut node, 3, 12_000, 500, 12_100);
    assert_eq!(node.lease_until_ns(), 12_409);
    assert!(node.lease_valid_at(12_408));
    assert!(!node.lease_valid_at(12_409));

    node.propose(Vec::new(), b"after".to_vec()).unwrap();
    drain_with_reads(&mut node);
    let mut appended = answer(MessageType::MsgAppendResponse, 2, 1, 1);
    appended.index = node.raft.log().last_index().unwrap();
    node.step_at(appended, 12_500).unwrap();
    drain_with_reads(&mut node);
    assert!(!node.lease_valid_at(12_500));

    grant_lease(&mut node, 2, 13_000, 1_100, 13_010);
    assert!(node.lease_valid_at(13_020));
    node.set_lease_clock(12_000);
    assert_eq!(node.lease_until_ns(), 0);
    assert!(!node.lease_valid_at(13_020));
}

/// CP-T1.8 (C2): a leader cut off from its group stops answering from its lease, at 9/11 of the
/// grant counted from its send, before the voter that granted it votes for anyone else; until then
/// the voter refuses votes and pre-votes and holds its own campaign, though its ticks pass an
/// election timeout. No read the old leader answers alone is stale.
#[test]
fn a_cut_off_leader_stops_reading_before_its_voter_elects_another() {
    let mut leader = lease_leader(1_100, 19_000);
    drain_with_reads(&mut leader);
    // Member 3 commits it: member 2 holds none of it, and is told no commit past its log.
    commit_noop(&mut leader, 3, 19_500);
    let mut voter = lease_follower(2, 1_100, 19_900);

    leader.ping_at(20_000).unwrap();
    let (msgs, _) = drain_with_reads(&mut leader);
    let beat = msgs
        .into_iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == 2)
        .unwrap();
    voter.step_at(beat, 20_050).unwrap();
    let (msgs, _) = drain_with_reads(&mut voter);
    let granted = msgs
        .into_iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeatResponse)
        .unwrap();
    assert_eq!(granted.lease_ns, 1_100);
    leader.step_at(granted, 20_060).unwrap();
    drain_with_reads(&mut leader);
    let served_until = leader.lease_until_ns();
    let voter_free_at = 20_050 + 1_100;
    assert_eq!(served_until, 20_900);
    assert!(served_until < voter_free_at);

    leader
        .read_index_at(b"cut-off".to_vec(), served_until)
        .unwrap();
    let (msgs, reads) = drain_with_reads(&mut leader);
    assert!(reads.is_empty());
    assert!(msgs.iter().any(|m| m.msg_type == MessageType::MsgHeartbeat));

    assert!(!ticks_campaign(&mut voter, voter_free_at - 1));
    for kind in [MessageType::MsgRequestPreVote, MessageType::MsgRequestVote] {
        assert_ne!(
            ask_vote(&mut voter, kind, 2, 2, false, voter_free_at - 1),
            Some(true)
        );
    }
    assert_eq!(voter.raft.term(), 1);
    assert_eq!(
        ask_vote(
            &mut voter,
            MessageType::MsgRequestVote,
            2,
            2,
            false,
            voter_free_at
        ),
        Some(true)
    );
    assert_eq!(voter.raft.term(), 2);
}

/// CP-T1.8 (C2): a follower grants at most its own lease, and nothing on a term it doesn't yet hold
/// durably; its campaign is refused (`Granted`) and its election ticks hold while the grant does,
/// and once it ends its ticks campaign and a new leader is elected.
#[test]
fn a_fast_follower_grants_its_own_bound_and_campaigns_once_it_ends() {
    let mut fresh = RawNode::new(&lease_config(2, 500), Memory::with_voters(&[1, 2, 3])).unwrap();
    fresh.set_lease_clock(29_000);
    assert_eq!(hear_ask(&mut fresh, 2, 1_100, 29_000), 0);
    assert_eq!(hear_ask(&mut fresh, 2, 1_100, 30_000), 500);

    assert!(matches!(fresh.campaign(), Err(Error::Granted)));
    assert!(!ticks_campaign(&mut fresh, 30_499));
    assert!(ticks_campaign(&mut fresh, 30_500));

    let mut voter = lease_follower(3, 500, 29_000);
    assert_eq!(hear_ask(&mut voter, 3, 1_100, 30_000), 500);
    assert!(!ticks_campaign(&mut voter, 30_499));
    assert_eq!(
        ask_vote(&mut voter, MessageType::MsgRequestVote, 3, 2, false, 30_500),
        Some(true)
    );
}

/// CP-T1.8 (C2): a member that opens with a term refuses votes and campaigns for the longest lease
/// a leader may ask, from its first clock reading (and before it), then votes.
#[test]
fn a_restarted_member_refuses_votes_for_the_longest_lease_then_votes() {
    let mut store = Memory::with_voters(&[1, 2, 3]);
    store.hard_state = HardState {
        term: 5,
        ..HardState::default()
    };
    let mut node = RawNode::new(&lease_config(2, 1_100), store).unwrap();
    let mut ask = answer(MessageType::MsgRequestVote, 3, 2, 6);
    ask.index = node.raft.log().last_index().unwrap();
    ask.log_term = node.raft.log().last_term().unwrap();
    node.step(ask).unwrap();
    assert_eq!(node.raft.term(), 5);

    node.set_lease_clock(40_000);
    assert!(matches!(node.campaign(), Err(Error::Granted)));
    assert_ne!(
        ask_vote(&mut node, MessageType::MsgRequestVote, 2, 6, false, 41_099),
        Some(true)
    );
    assert_eq!(node.raft.term(), 5);
    assert_eq!(
        ask_vote(&mut node, MessageType::MsgRequestVote, 2, 6, false, 41_100),
        Some(true)
    );
    assert_eq!(node.raft.term(), 6);
}

/// CP-T1.8 (C2): a leader that starts a transfer or steps down holds no lease from that moment;
/// the transferee campaigns on `MsgTimeoutNow` and a voter grants a transfer's vote while its
/// grants hold.
#[test]
fn a_transfer_ends_the_lease_at_once_and_passes_every_grant() {
    let mut node = lease_leader(1_100, 50_000);
    drain_with_reads(&mut node);
    commit_noop(&mut node, 2, 50_100);
    grant_lease(&mut node, 2, 50_200, 1_100, 50_250);
    assert!(node.lease_valid_at(50_300));
    node.set_lease_clock(50_300);
    node.transfer_leader(2).unwrap();
    assert_eq!(node.lease_until_ns(), 0);
    node.read_index_at(b"transferring".to_vec(), 50_310)
        .unwrap();
    let (_, reads) = drain_with_reads(&mut node);
    assert!(reads.is_empty());
    node.step_at(answer(MessageType::MsgHeartbeat, 2, 1, 2), 50_320)
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.lease_until_ns(), 0);

    let mut transferee = lease_follower(2, 1_100, 50_000);
    assert_eq!(hear_ask(&mut transferee, 2, 1_100, 50_200), 1_100);
    transferee
        .step_at(answer(MessageType::MsgTimeoutNow, 1, 2, 1), 50_300)
        .unwrap();
    let (msgs, _) = drain_with_reads(&mut transferee);
    assert!(msgs.iter().any(|m| {
        m.msg_type == MessageType::MsgRequestVote
            && m.term == 2
            && m.context == crate::proto::CAMPAIGN_TRANSFER
    }));

    let mut voter = lease_follower(3, 1_100, 50_000);
    assert_eq!(hear_ask(&mut voter, 3, 1_100, 50_200), 1_100);
    assert_ne!(
        ask_vote(&mut voter, MessageType::MsgRequestVote, 3, 2, false, 50_300),
        Some(true)
    );
    assert_eq!(
        ask_vote(&mut voter, MessageType::MsgRequestVote, 3, 2, true, 50_300),
        Some(true)
    );
}

/// CP-T1.8 (C2): whether the next tick campaigns, asked of a member, answers as the tick does: no
/// while a lease it granted holds, though its election timeout has passed, and yes once it ends.
#[test]
fn the_next_tick_campaigns_only_once_a_grant_ends() {
    let mut voter = lease_follower(2, 500, 29_000);
    assert_eq!(hear_ask(&mut voter, 2, 1_100, 30_000), 500);
    assert!(!ticks_campaign(&mut voter, 30_499));
    assert!(!voter.raft.campaigns_on_next_tick());
    voter.set_lease_clock(30_500);
    assert!(voter.raft.campaigns_on_next_tick());
    assert!(ticks_campaign(&mut voter, 30_500));
}

/// CP-T1.8 (C2, W16A-3): a leader asks the lease its owner sets, at most its configured longest,
/// and a zero ask is refused. A voter asked less holds its campaign only that long, and the
/// leader serves 9/11 of what was granted.
#[test]
fn a_leader_asks_the_lease_its_owner_sets_at_most_its_longest() {
    let mut node = lease_leader_of(3, 1_100, 100_000);
    node.set_lease_ask(500).unwrap();
    assert!(matches!(node.set_lease_ask(0), Err(Error::Settings(_))));
    node.ping_at(100_100).unwrap();
    let (msgs, _) = drain_with_reads(&mut node);
    let beats: Vec<_> = msgs
        .iter()
        .filter(|m| m.msg_type == MessageType::MsgHeartbeat)
        .collect();
    assert_eq!(beats.len(), 2);
    assert!(beats.iter().all(|m| m.lease_ns == 500), "{beats:?}");

    let mut voter = lease_follower(2, 1_100, 100_000);
    assert_eq!(hear_ask(&mut voter, 2, 500, 100_150), 500);
    assert!(!ticks_campaign(&mut voter, 100_649));
    assert!(ticks_campaign(&mut voter, 100_650));

    // 500 x 9/11 = 409 past the heartbeat sent at 100_300.
    grant_lease(&mut node, 2, 100_300, 500, 100_350);
    assert_eq!(node.lease_until_ns(), 100_709);

    node.set_lease_ask(5_000).unwrap();
    node.ping_at(100_800).unwrap();
    let (msgs, _) = drain_with_reads(&mut node);
    let beats: Vec<_> = msgs
        .iter()
        .filter(|m| m.msg_type == MessageType::MsgHeartbeat)
        .collect();
    assert_eq!(beats.len(), 2);
    assert!(beats.iter().all(|m| m.lease_ns == 1_100), "{beats:?}");
}

/// CP-T1.8 (C2, W16A-3): while its lease holds, a leader answers a read the lease may answer at
/// once, with no message, and confirms a barrier read by a round of heartbeats, answering it only
/// once a quorum answers that round: the round a write barrier's writes batch in.
#[test]
fn a_barrier_read_waits_for_its_round_while_a_lease_answers_a_read_at_once() {
    let mut node = lease_leader_of(3, 1_100, 110_000);
    grant_lease(&mut node, 2, 110_100, 1_100, 110_150);
    drain_with_reads(&mut node);
    assert!(node.lease_valid_at(110_200));

    node.set_lease_clock(110_200);
    node.read_index_by_round(b"barrier".to_vec()).unwrap();
    let (msgs, reads) = drain_with_reads(&mut node);
    assert!(reads.is_empty(), "{reads:?}");
    let beat = msgs
        .iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == 2)
        .unwrap()
        .clone();

    node.read_index_at(b"leased".to_vec(), 110_200).unwrap();
    let (msgs, reads) = drain_with_reads(&mut node);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].request_ctx, b"leased");
    assert!(msgs.is_empty(), "a leased read sends nothing: {msgs:?}");

    let mut answered = answer(MessageType::MsgHeartbeatResponse, 2, 1, node.raft.term());
    answered.context = beat.context;
    node.step_at(answered, 110_250).unwrap();
    let (_, reads) = drain_with_reads(&mut node);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].request_ctx, b"barrier");
}

/// Member 1, elected leader of voters 1, 2 and 3 at `t0` with room for `members`, its entry of
/// term 1 committed by member 2.
fn lease_leader_of(members: usize, duration_ns: u64, t0: u64) -> RawNode<Memory> {
    let mut config = lease_config(1, duration_ns);
    config.limits.members = members;
    let mut node = RawNode::new(&config, Memory::with_voters(&[1, 2, 3])).unwrap();
    node.set_lease_clock(t0);
    node.campaign().unwrap();
    drain_with_reads(&mut node);
    node.step_at(answer(MessageType::MsgRequestPreVoteResponse, 2, 1, 1), t0)
        .unwrap();
    drain_with_reads(&mut node);
    node.step_at(answer(MessageType::MsgRequestVoteResponse, 2, 1, 1), t0)
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Leader);
    drain_with_reads(&mut node);
    commit_noop(&mut node, 2, t0);
    node
}

/// CP-T1.8 (C2): a leader of a joint configuration serves a lease only while a quorum of each half
/// granted one. The incoming half's grants alone hold none; the outgoing half's completes it, and
/// the lease ends at the earlier of the two halves' quorum ends.
#[test]
fn a_joint_configuration_leases_only_while_both_halves_grant() {
    use crate::proto::{ConfChangeTransition, ConfChangeType};
    let mut node = lease_leader_of(5, 1_100, 60_000);
    let joint = ConfChangeV2 {
        transition: ConfChangeTransition::Explicit,
        changes: vec![
            ConfChangeSingle {
                change_type: ConfChangeType::AddNode,
                node_id: 4,
            },
            ConfChangeSingle {
                change_type: ConfChangeType::AddNode,
                node_id: 5,
            },
        ],
        context: Vec::new(),
    };
    node.propose_conf_change(Vec::new(), &joint).unwrap();
    drain_with_reads(&mut node);
    assert!(node.raft.configuration().is_joint());

    // With the leader, 4 and 5 are 3 of the 5 incoming voters; of the outgoing 1, 2 and 3, 1 alone.
    grant_lease(&mut node, 4, 60_100, 1_100, 60_150);
    grant_lease(&mut node, 5, 60_200, 1_100, 60_250);
    assert_eq!(node.lease_until_ns(), 0);
    assert!(!node.lease_valid_at(60_300));

    // Incoming ends: the leader's, 2's 61_300, 5's 61_100 (the third), 4's 61_000; outgoing: the
    // leader's, 2's 61_300 (the second).
    grant_lease(&mut node, 2, 60_400, 1_100, 60_450);
    assert_eq!(node.lease_until_ns(), 61_100);
    drain_with_reads(&mut node);
    node.read_index_at(b"joint".to_vec(), 61_099).unwrap();
    let (msgs, reads) = drain_with_reads(&mut node);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].request_ctx, b"joint");
    assert!(msgs.is_empty(), "a leased read sends nothing: {msgs:?}");
}

/// CP-T1.8 (C2): a learner votes in no election, so its grant holds no lease; a witness votes, so
/// its grant counts as any voter's.
#[test]
fn a_learners_grant_holds_no_lease_and_a_witnesss_counts_as_its_vote_does() {
    use crate::proto::ConfChangeType;
    let mut node = lease_leader_of(4, 1_100, 70_000);
    node.set_witness(3, true).unwrap();
    node.propose_conf_change(Vec::new(), &single(ConfChangeType::AddLearnerNode, 4))
        .unwrap();
    drain_with_reads(&mut node);
    assert!(!node.raft.configuration().votes(4));

    grant_lease(&mut node, 4, 70_100, 1_100, 70_150);
    assert_eq!(node.lease_until_ns(), 0);
    assert!(!node.lease_valid_at(70_200));

    grant_lease(&mut node, 3, 70_200, 1_100, 70_250);
    assert_eq!(node.lease_until_ns(), 71_100);
    assert!(node.lease_valid_at(71_099));
}

/// CP-T1.8 (C2): a leader that removes itself leads by the grants of the voters it leaves until
/// the change is committed and applied, and holds no lease from the moment it hands the group on.
#[test]
fn a_leader_that_removes_itself_ends_its_lease_as_it_hands_the_group_on() {
    use crate::proto::ConfChangeType;
    let mut node = lease_leader_of(3, 1_100, 80_000);
    grant_lease(&mut node, 2, 80_100, 1_100, 80_150);
    grant_lease(&mut node, 3, 80_200, 1_100, 80_250);
    node.propose_conf_change(Vec::new(), &single(ConfChangeType::RemoveNode, 1))
        .unwrap();
    drain_with_reads(&mut node);
    assert_eq!(node.raft.configuration().voters(), [2, 3]);
    // Counted without itself: both voters it leaves, the earlier end 80_100 + 900.
    assert_eq!(node.lease_until_ns(), 81_000);

    let change = node.raft.log().last_index().unwrap();
    for peer in [2, 3] {
        let mut ack = answer(MessageType::MsgAppendResponse, peer, 1, node.raft.term());
        ack.index = change;
        node.step_at(ack, 80_300).unwrap();
    }
    let (msgs, _) = drain_with_reads(&mut node);
    assert!(
        msgs.iter()
            .any(|m| m.msg_type == MessageType::MsgTimeoutNow),
        "{msgs:?}"
    );
    assert_eq!(node.lease_until_ns(), 0);
    assert!(!node.lease_valid_at(80_400));
}

/// CP-T1.8 (C2): a group of one voter needs no grant. Its leader holds no lease before its term's
/// entry commits, then serves reads at once for as long as it leads (`u64::MAX`), and holds none
/// once it steps down.
#[test]
fn a_single_voter_leases_from_its_terms_commit_until_it_steps_down() {
    let mut node = RawNode::new(&lease_config(1, 1_100), Memory::with_voters(&[1])).unwrap();
    node.set_lease_clock(90_000);
    assert_eq!(node.lease_until_ns(), 0);
    node.campaign().unwrap();
    // Its vote counts once durable, and its term's entry commits once durable: one `Ready` each.
    let (mut messages, mut reads) = (Vec::new(), Vec::new());
    drain_once(&mut node, &mut messages, &mut reads);
    assert_eq!(node.raft.state(), StateRole::Leader);
    assert!(!node.raft.commit_to_current_term());
    assert_eq!(node.lease_until_ns(), 0);

    drain_with_reads(&mut node);
    assert!(node.raft.commit_to_current_term());
    assert_eq!(node.lease_until_ns(), u64::MAX);
    node.read_index_at(b"alone".to_vec(), 90_100).unwrap();
    let (msgs, reads) = drain_with_reads(&mut node);
    assert_eq!(reads.len(), 1);
    assert!(msgs.is_empty(), "a leased read sends nothing: {msgs:?}");

    node.step_at(answer(MessageType::MsgHeartbeat, 2, 1, 2), 90_200)
        .unwrap();
    assert_eq!(node.raft.state(), StateRole::Follower);
    assert_eq!(node.lease_until_ns(), 0);
}

#[test]
fn stated_members_and_set_max_size_per_msg_raise_and_bound_cleanly() {
    fn parse_bound(data: &[u8]) -> Option<usize> {
        data.strip_prefix(b"members=").and_then(|rest| {
            let arr: [u8; 8] = rest.try_into().ok()?;
            usize::try_from(u64::from_le_bytes(arr)).ok()
        })
    }

    let mut cfg = config(1);
    cfg.limits.members = 3;
    cfg.max_size_per_msg = 1024;
    cfg.max_uncommitted_size = 4096;
    cfg.stated_members = Some(crate::StatedMembers(parse_bound));
    let mut node = RawNode::new(&cfg, Memory::with_voters(&[1])).unwrap();
    node.campaign().unwrap();
    drain(&mut node);

    assert!(node.set_max_size_per_msg(2048).is_ok());
    assert_eq!(node.raft.config().max_size_per_msg, 2048);
    assert!(matches!(
        node.set_max_size_per_msg(8192),
        Err(Error::Settings(_))
    ));
    assert_eq!(node.raft.config().max_size_per_msg, 2048);

    // Propose a normal entry stating `members=5`, then add a 4th voter beyond initial bound 3!
    let mut payload = b"members=".to_vec();
    payload.extend_from_slice(&5u64.to_le_bytes());
    node.propose(Vec::new(), payload).unwrap();
    drain(&mut node);
    let add4 = ConfChangeV2 {
        transition: proto::ConfChangeTransition::Auto,
        changes: vec![ConfChangeSingle {
            change_type: proto::ConfChangeType::AddNode,
            node_id: 4,
        }],
        context: Vec::new(),
    };
    node.propose_conf_change(Vec::new(), &add4).unwrap();
    drain(&mut node);
    assert_eq!(node.raft.config().limits.members, 5);
    assert!(node.raft.configuration().contains(4));
}

#[test]
fn a_batch_proposed_as_one_message_appends_all_or_none_and_goes_out_in_one_append() {
    let mut node = leader_with(Config {
        max_uncommitted_size: 1 << 20,
        ..config(1)
    });
    for member in [2, 3] {
        let mut append = answer(MessageType::MsgAppendResponse, member, 1, 1);
        append.index = 1;
        node.step(append).unwrap();
    }
    drain(&mut node);
    let last = node.raft.log().last_index().unwrap();
    node.propose_batch(vec![
        (b"a".to_vec(), vec![1; 10]),
        (b"b".to_vec(), vec![2; 10]),
        (b"c".to_vec(), vec![3; 10]),
    ])
    .unwrap();
    assert_eq!(node.raft.log().last_index().unwrap(), last + 3);
    let messages = drain(&mut node);
    type BatchEntry = (u64, Vec<u8>, Vec<u8>);
    for member in [2, 3] {
        let sent: Vec<Vec<BatchEntry>> = messages
            .iter()
            .filter(|message| {
                message.to == member
                    && message.msg_type == MessageType::MsgAppend
                    && !message.entries.is_empty()
            })
            .map(|message| {
                assert_eq!(message.entries.capacity(), message.entries.len());
                message
                    .entries
                    .iter()
                    .map(|entry| (entry.index, entry.context.clone(), entry.data.clone()))
                    .collect()
            })
            .collect();
        assert_eq!(
            sent,
            vec![vec![
                (last + 1, b"a".to_vec(), vec![1; 10]),
                (last + 2, b"b".to_vec(), vec![2; 10]),
                (last + 3, b"c".to_vec(), vec![3; 10]),
            ]],
            "one append to {member} carries the batch"
        );
    }
    let uncommitted = node.raft.uncommitted_bytes();
    assert_eq!(uncommitted, 30);
    let hard = node.raft.hard_state();
    assert_eq!(
        node.propose_batch(vec![(vec![], vec![4; 1 << 19]), (vec![], vec![5; 1 << 19])]),
        Err(Error::ProposalDropped(crate::Dropped::Uncommitted))
    );
    unchanged(&node, &hard, last + 3);
    assert_eq!(node.raft.uncommitted_bytes(), uncommitted);
    assert_eq!(
        node.propose_batch(Vec::new()),
        Err(Error::ProposalDropped(crate::Dropped::Empty))
    );
    unchanged(&node, &hard, last + 3);
    assert_eq!(node.raft.uncommitted_bytes(), uncommitted);

    // `limits.unstable_entries` refuses the whole batch without leaving partial entries or
    // uncommitted byte drift.
    let mut bounded = config(1);
    bounded.limits.unstable_entries = 2;
    bounded.limits.entries_per_message = 2;
    let mut node_cap = leader_with(bounded);
    let _ = drain(&mut node_cap);
    let cap_last = node_cap.raft.log().last_index().unwrap();
    let cap_uncommitted = node_cap.raft.uncommitted_bytes();
    let cap_hard = node_cap.raft.hard_state();
    assert!(matches!(
        node_cap.propose_batch(vec![
            (vec![], b"x".to_vec()),
            (vec![], b"y".to_vec()),
            (vec![], b"z".to_vec()),
        ]),
        Err(Error::Capacity(_))
    ));
    unchanged(&node_cap, &cap_hard, cap_last);
    assert_eq!(node_cap.raft.uncommitted_bytes(), cap_uncommitted);

    // Follower also rejects empty batch with `Dropped::Empty`.
    let mut follower = RawNode::new(&config(2), Memory::with_voters(&[1, 2, 3])).unwrap();
    assert_eq!(
        follower.propose_batch(Vec::new()),
        Err(Error::ProposalDropped(crate::Dropped::Empty))
    );
}

#[test]
fn recycled_messages_reuse_entry_buffers_and_held_answer_vec() {
    let mut cfg = config(1);
    cfg.fates = Some(crate::Fates {
        of: vec![(1, 1), (2, 2), (3, 3)],
        spanning: 2,
    });
    let mut leader = leader_with(cfg.clone());
    for member in [2, 3] {
        let mut append = answer(MessageType::MsgAppendResponse, member, 1, 1);
        append.index = 1;
        leader.step(append).unwrap();
    }
    let _ = drain(&mut leader);
    leader.propose(b"ctx".to_vec(), vec![0xabu8; 256]).unwrap();
    let mut ready = leader.ready().unwrap();
    let msgs = ready.take_messages();
    leader.advance_append(ready).unwrap();
    for m in &msgs {
        assert_eq!(m.entries.capacity(), m.entries.len());
    }
    let before = leader.raft.msgs.resident_bytes();
    leader.recycle_messages(msgs);
    assert!(leader.raft.msgs.resident_bytes() > before);
    leader.raft.check_accounting().unwrap();

    // Next proposal reuses salvaged buffers without losing exact `entries.capacity() == len()`.
    leader.propose(b"c2".to_vec(), vec![0xcdu8; 128]).unwrap();
    let mut ready = leader.ready().unwrap();
    let next = ready.take_messages();
    leader.advance_append(ready).unwrap();
    for m in &next {
        assert_eq!(m.entries.capacity(), m.entries.len());
        if let Some(entry) = m.entries.first() {
            assert!(entry.data.capacity() >= 128);
        }
    }
    leader.recycle_messages(next);
    leader.raft.trim();
    leader.raft.check_accounting().unwrap();

    // Follower held answer reuses a single spare `Vec<Message>` across answers when recycled.
    let mut fcfg = config(2);
    fcfg.fates = Some(crate::Fates {
        of: vec![(1, 1), (2, 2), (3, 3)],
        spanning: 2,
    });
    let mut follower = RawNode::new(&fcfg, Memory::with_voters(&[1, 2, 3])).unwrap();
    let append1 = Message {
        msg_type: MessageType::MsgAppend,
        from: 1,
        to: 2,
        term: 1,
        log_term: 1,
        index: 1,
        entries: vec![Entry {
            entry_type: EntryType::EntryNormal,
            term: 1,
            index: 2,
            data: b"p1".to_vec(),
            ..Entry::default()
        }],
        ..Message::default()
    };
    follower.step(append1).unwrap();
    let ready1 = follower.ready().unwrap();
    follower.advance_append(ready1).unwrap();
    let mut append2 = Message {
        msg_type: MessageType::MsgAppend,
        from: 1,
        to: 2,
        term: 1,
        log_term: 1,
        index: 2,
        entries: vec![Entry {
            entry_type: EntryType::EntryNormal,
            term: 1,
            index: 3,
            data: b"p2".to_vec(),
            ..Entry::default()
        }],
        ..Message::default()
    };
    follower.step(append2.clone()).unwrap();
    let held1 = follower.messages_now();
    assert!(!held1.is_empty());
    let cap1 = held1.capacity();
    follower.recycle_messages(held1);
    assert!(follower.raft.held_commit.spare.capacity() >= cap1);

    append2.index = 3;
    if let Some(e) = append2.entries.first_mut() {
        e.index = 4;
    }
    follower.step(append2).unwrap();
    let held2 = follower.messages_now();
    assert!(!held2.is_empty());
    assert_eq!(held2.capacity(), cap1);

    // Recycling a 1 MiB entry buffer must NOT hand that slab to a subsequent 8-byte entry.
    let mut big = leader_with(config(1));
    for member in [2, 3] {
        let mut ack = answer(MessageType::MsgAppendResponse, member, 1, 1);
        ack.index = 1;
        big.step(ack).unwrap();
    }
    let _ = drain(&mut big);
    big.propose(Vec::new(), vec![0x77; 1 << 20]).unwrap();
    let big_msgs = drain(&mut big);
    assert!(
        big_msgs
            .iter()
            .any(|m| m.entries.first().is_some_and(|e| e.data.len() == (1 << 20))),
        "expected 1 MiB append before recycling"
    );
    big.recycle_messages(big_msgs);

    let last = big.raft.log().last_index().unwrap();
    for member in [2, 3] {
        let mut ack = answer(MessageType::MsgAppendResponse, member, 1, 1);
        ack.index = last;
        big.step(ack).unwrap();
    }
    let _ = drain(&mut big);

    big.propose(Vec::new(), b"eightbyt".to_vec()).unwrap();
    let small_msgs = drain(&mut big);
    let small_entry = small_msgs
        .iter()
        .find_map(|m| m.entries.first())
        .expect("append to follower carries 8-byte entry");
    assert!(
        small_entry.data.capacity() <= 16,
        "8-byte entry must not inherit 1 MiB pooled buffer (cap={})",
        small_entry.data.capacity()
    );
}

#[test]
fn witness_follower_refuses_propose_batch_and_fast_proposals() {
    let mut cfg = config(3);
    cfg.witness = true;
    cfg.fast = true;
    let mut witness = RawNode::new(&cfg, Memory::with_voters(&[1, 2, 3])).unwrap();

    // Teach the witness a known leader so follower paths see leader_id != 0.
    let hb = Message {
        msg_type: MessageType::MsgHeartbeat,
        from: 1,
        to: 3,
        term: 2,
        ..Message::default()
    };
    witness.step(hb).unwrap();
    let _ = drain(&mut witness);
    assert_eq!(witness.raft.leader_id(), 1);

    assert_eq!(
        witness.propose(vec![], b"x".to_vec()),
        Err(Error::NotPromotable)
    );
    assert_eq!(
        witness.propose_batch(vec![(vec![], b"a".to_vec()), (vec![], b"b".to_vec())]),
        Err(Error::NotPromotable)
    );
    assert_eq!(
        witness.propose_fast(vec![], b"fast".to_vec()),
        Err(Error::NotPromotable)
    );
    assert_eq!(
        witness.propose_conf_change(vec![], &ConfChangeV2::default()),
        Err(Error::NotPromotable)
    );
    // Direct MsgPropose handed to Raft::step on a witness follower is also refused.
    assert_eq!(
        witness.step(Message {
            msg_type: MessageType::MsgPropose,
            from: 3,
            entries: vec![Entry {
                data: b"direct".to_vec(),
                ..Entry::default()
            }],
            ..Message::default()
        }),
        Err(Error::NotPromotable)
    );
    assert!(witness.raft.messages().is_empty());
}

/// Delivers what members `a` and `b` send each other, stepped at `now_ns`, until neither sends
/// more: what either sent any other member.
fn exchange_pair(a: &mut RawNode<Memory>, b: &mut RawNode<Memory>, now_ns: u64) -> Vec<Message> {
    let (id_a, id_b) = (a.raft.id, b.raft.id);
    let mut others = Vec::new();
    for _ in 0..64 {
        let (from_a, _) = drain_with_reads(a);
        let (from_b, _) = drain_with_reads(b);
        if from_a.is_empty() && from_b.is_empty() {
            return others;
        }
        for message in from_a {
            if message.to == id_b {
                b.step_at(message, now_ns).unwrap();
            } else {
                others.push(message);
            }
        }
        for message in from_b {
            if message.to == id_a {
                a.step_at(message, now_ns).unwrap();
            } else {
                others.push(message);
            }
        }
    }
    panic!("members {id_a} and {id_b} never went quiet");
}

/// Leader 1 and follower 2 of three, member 3 cut off: the noop of term 1 committed by member 2
/// and the leader's lease granted by it at `t0 + 100` (9/11 of 1_100 = 900 past the beat).
fn leased_pair(t0: u64) -> (RawNode<Memory>, RawNode<Memory>) {
    let mut leader = lease_leader(1_100, t0);
    let mut follower =
        RawNode::new(&lease_config(2, 1_100), Memory::with_voters(&[1, 2, 3])).unwrap();
    follower.set_lease_clock(t0);
    exchange_pair(&mut leader, &mut follower, t0 + 50);
    assert_eq!(leader.raft.log().committed(), 1);
    leader.ping_at(t0 + 100).unwrap();
    exchange_pair(&mut leader, &mut follower, t0 + 110);
    assert_eq!(leader.lease_until_ns(), t0 + 1_000);
    assert_eq!(follower.raft.log().committed(), 1);
    (leader, follower)
}

/// The heartbeat `leader` sends member `to` at `now_ns`, delivered there at `heard_ns`; the
/// answer delivered back at `back_ns`: what that answer asked (its sub-lease ask, zero for none).
fn beat(
    leader: &mut RawNode<Memory>,
    follower: &mut RawNode<Memory>,
    now_ns: u64,
    heard_ns: u64,
    back_ns: u64,
) -> u64 {
    let (leader_id, follower_id) = (leader.raft.id, follower.raft.id);
    leader.ping_at(now_ns).unwrap();
    let (sent, _) = drain_with_reads(leader);
    for message in sent.into_iter().filter(|m| m.to == follower_id) {
        follower.step_at(message, heard_ns).unwrap();
    }
    let (answers, _) = drain_with_reads(follower);
    let mut asked = 0;
    for message in answers.into_iter().filter(|m| m.to == leader_id) {
        if message.msg_type == MessageType::MsgHeartbeatResponse {
            asked = message.reject_hint;
        }
        leader.step_at(message, back_ns).unwrap();
    }
    asked
}

/// CP-T1.10, AC-T1.10.3 (C3 (a)): a follower that a read arrived at asks a read sub-lease on its
/// next heartbeat answer, and the leader, holding its own lease with nothing in flight, grants
/// it at once on a heartbeat of its own: the follower holds it one round trip after it asked,
/// with no tick between. It then reads at the commit with no round: no message goes out for its
/// reads, until the sub-lease ends on its own clock.
#[test]
fn c3_a_follower_reads_at_once_under_a_sub_lease_it_asked_for() {
    let (mut leader, mut follower) = leased_pair(10_000);
    // No read arrived: the follower asks nothing, holds nothing, and is granted nothing.
    assert_eq!(beat(&mut leader, &mut follower, 10_200, 10_210, 10_220), 0);
    assert_eq!(follower.raft.read_lease_index_at(10_230), None);
    let (sent, _) = drain_with_reads(&mut leader);
    assert!(sent.is_empty(), "no ask, no grant: {sent:?}");

    follower.raft.want_read_lease();
    assert_eq!(
        beat(&mut leader, &mut follower, 10_300, 10_310, 10_320),
        10_310
    );
    // The leader's lease ends 900 past the beat of 10_300, at 11_200: the follower holds 9/11 of
    // the 880 left at 10_320 (720) from its ask, to 11_030, granted on the ask's answer.
    let (sent, _) = drain_with_reads(&mut leader);
    let grant = sent
        .into_iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == 2)
        .unwrap();
    assert_eq!(grant.reject_hint, 11_030);
    follower.step_at(grant, 10_330).unwrap();
    assert_eq!(follower.raft.read_lease_index_at(10_330), Some(1));
    assert_eq!(follower.raft.read_lease_index_at(11_029), Some(1));
    assert_eq!(follower.raft.read_lease_index_at(11_030), None);
    let (answers, _) = drain_with_reads(&mut follower);
    for message in answers {
        leader.step_at(message, 10_340).unwrap();
    }
    let (sent, _) = drain_with_reads(&mut follower);
    assert!(
        sent.is_empty(),
        "a read under the sub-lease sends nothing: {sent:?}"
    );
}

/// CP-T1.10, AC-T1.10.3 (C3 (a)): under reads that never stop, each periodic heartbeat's answer
/// asks once and the leader grants once, on a heartbeat of its own whose answer asks nothing:
/// two heartbeats a beat, never a chase of asks and grants a round trip apart. The sub-lease
/// then holds without a gap from one beat to the next.
#[test]
fn c3_reads_that_never_stop_ask_once_a_beat_and_hold_a_sub_lease_without_a_gap() {
    let (mut leader, mut follower) = leased_pair(10_000);
    for k in 0..8_u64 {
        let at = 10_200 + k * 100;
        if k > 0 {
            assert_eq!(
                follower.raft.read_lease_index_at(at + 10),
                Some(1),
                "the grant of beat {} still holds at beat {k}",
                k - 1
            );
        }
        leader.ping_at(at).unwrap();
        let mut to_follower: Vec<Message> = drain_with_reads(&mut leader)
            .0
            .into_iter()
            .filter(|m| m.to == 2)
            .collect();
        let (mut beats, mut asks) = (0, 0);
        for _ in 0..8 {
            if to_follower.is_empty() {
                break;
            }
            for message in to_follower.drain(..) {
                if message.msg_type == MessageType::MsgHeartbeat {
                    beats += 1;
                }
                // A read arrives before every message the follower takes.
                follower.raft.want_read_lease();
                follower.step_at(message, at + 10).unwrap();
            }
            for message in drain_with_reads(&mut follower).0 {
                if message.msg_type == MessageType::MsgHeartbeatResponse && message.reject_hint != 0
                {
                    asks += 1;
                }
                leader.step_at(message, at + 20).unwrap();
            }
            to_follower = drain_with_reads(&mut leader)
                .0
                .into_iter()
                .filter(|m| m.to == 2)
                .collect();
        }
        assert!(
            to_follower.is_empty(),
            "beat {k}: asks and grants still chase each other: {to_follower:?}"
        );
        assert_eq!((beats, asks), (2, 1), "beat {k}");
        assert_eq!(follower.raft.read_lease_index_at(at + 20), Some(1));
    }
}

/// CP-T1.10, AC-T1.10.3 (C3 (b)): a write past the sub-lease's commit is committed only once the
/// follower answered its append, and the follower drops the sub-lease before that answer: its
/// next read finds none at the old commit, and the next grant reads at the write.
#[test]
fn c3_a_write_past_a_sub_lease_ends_it_before_the_follower_answers_and_commits_after() {
    let (mut leader, mut follower) = leased_pair(10_000);
    follower.raft.want_read_lease();
    assert_eq!(
        beat(&mut leader, &mut follower, 10_300, 10_310, 10_320),
        10_310
    );
    beat(&mut leader, &mut follower, 10_400, 10_410, 10_420);
    assert_eq!(follower.raft.read_lease_index_at(10_430), Some(1));

    leader.propose(Vec::new(), b"w".to_vec()).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    assert_eq!(leader.raft.log().committed(), 1);
    let append = sent
        .into_iter()
        .find(|m| m.msg_type == MessageType::MsgAppend && m.to == 2)
        .unwrap();
    follower.step_at(append, 10_440).unwrap();
    // Dropped on arrival, before the answer leaves.
    assert_eq!(follower.raft.read_lease_index_at(10_441), None);
    let (answers, _) = drain_with_reads(&mut follower);
    assert!(
        answers
            .iter()
            .any(|m| m.msg_type == MessageType::MsgAppendResponse && m.index == 2)
    );
    for message in answers {
        leader.step_at(message, 10_450).unwrap();
    }
    assert_eq!(leader.raft.log().committed(), 2);

    // Reads go on: the next grant reads at the write.
    exchange_pair(&mut leader, &mut follower, 10_460);
    follower.raft.want_read_lease();
    beat(&mut leader, &mut follower, 10_500, 10_510, 10_520);
    beat(&mut leader, &mut follower, 10_600, 10_610, 10_620);
    assert_eq!(follower.raft.read_lease_index_at(10_620), Some(2));
}

/// CP-T1.10, AC-T1.10.3 (C3 (c)): a follower holding a sub-lease is cut off. The leader and the
/// other follower are a quorum, yet the write past the sub-lease's commit is not committed until
/// the leader's clock passes the grant's end, the end of its own lease, which the leader names as
/// the time to wake it; at that time it commits with no other message, and the cut-off
/// follower's own sub-lease (9/11 of the rest of that lease from its ask) has ended even on a
/// clock 10 % slow against a leader's 10 % fast.
#[test]
fn c3_a_cut_off_follower_holds_back_the_commit_until_its_grant_ends_on_the_leaders_clock() {
    let (mut leader, mut follower) = leased_pair(10_000);
    // Member 3's ask, at 10_310 on its clock, heard at 10_330: the leader's lease runs to 11_200
    // after the beat of 10_300, so it holds the commit to 11_200 on its clock and member 3 holds
    // 9/11 of the 870 left (711) from its ask.
    beat(&mut leader, &mut follower, 10_300, 10_310, 10_320);
    // Member 3 holds the commit: a member that does not is granted nothing.
    let mut held = answer(MessageType::MsgAppendResponse, 3, 1, 1);
    held.index = 1;
    leader.step_at(held, 10_325).unwrap();
    let mut ask = answer(MessageType::MsgHeartbeatResponse, 3, 1, 1);
    ask.reject_hint = 10_310;
    leader.step_at(ask, 10_330).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    let offer = sent
        .iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == 3)
        .map(|m| m.reject_hint)
        .unwrap();
    assert_eq!(offer, 10_310 + 870 * 9 / 11);
    // Slew: what member 3 holds on a clock 10 % slow lasts 10/9 of it in real time, the commit
    // held on a leader's clock 10 % fast 10/11 of its span, and the ask left before the grant.
    assert!((offer - 10_310) * 10 * 11 <= (11_200 - 10_330) * 10 * 9);

    leader.propose(Vec::new(), b"w".to_vec()).unwrap();
    let others = exchange_pair(&mut leader, &mut follower, 10_400);
    assert!(others.iter().all(|m| m.to == 3));
    assert_eq!(follower.raft.log().last_index().unwrap(), 2);
    assert_eq!(
        leader.raft.log().committed(),
        1,
        "held back by member 3's grant"
    );
    assert_eq!(leader.raft.read_lease_fence_ns(), 11_200);

    leader.tick_at(11_199).unwrap();
    drain_with_reads(&mut leader);
    assert_eq!(leader.raft.log().committed(), 1);
    leader.tick_at(11_200).unwrap();
    assert_eq!(leader.raft.log().committed(), 2);
    assert_eq!(leader.raft.read_lease_fence_ns(), 0);
}

/// CP-T1.10, AC-T1.10.3 (C3 (d)): a sub-lease is volatile and one leader's. A new term ends it at
/// once; a grant this incarnation never asked for (one sent before a restart) is refused; and a
/// transfer's order to campaign waits for the sub-leases the leader granted to end, since the
/// voters of a transfer refuse it for no lease.
#[test]
fn c3_a_sub_lease_ends_with_its_term_survives_no_restart_and_holds_back_a_transfer() {
    let (mut leader, mut follower) = leased_pair(10_000);
    follower.raft.want_read_lease();
    beat(&mut leader, &mut follower, 10_300, 10_310, 10_320);
    beat(&mut leader, &mut follower, 10_400, 10_410, 10_420);
    assert_eq!(follower.raft.read_lease_index_at(10_430), Some(1));

    // The transfer's order waits for the grant's end (11_200 on the leader's clock).
    leader.transfer_leader(3).unwrap();
    let mut caught_up = answer(MessageType::MsgAppendResponse, 3, 1, 1);
    caught_up.index = 1;
    leader.step_at(caught_up, 10_500).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    assert!(
        sent.iter()
            .all(|m| m.msg_type != MessageType::MsgTimeoutNow),
        "{sent:?}"
    );
    leader.tick_at(11_200).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    assert!(
        sent.iter()
            .any(|m| m.msg_type == MessageType::MsgTimeoutNow && m.to == 3),
        "{sent:?}"
    );

    // A new term ends the follower's sub-lease at once.
    let mut newer = answer(MessageType::MsgHeartbeat, 3, 2, 2);
    newer.commit = 1;
    follower.step_at(newer, 10_440).unwrap();
    assert_eq!(follower.raft.read_lease_index_at(10_441), None);

    // A restarted member asked nothing in this incarnation: an old grant is refused.
    let mut restarted =
        RawNode::new(&lease_config(2, 1_100), Memory::with_voters(&[1, 2, 3])).unwrap();
    restarted.set_lease_clock(10_400);
    let mut grant = answer(MessageType::MsgHeartbeat, 1, 2, 1);
    grant.reject_hint = 10_899;
    restarted.step_at(grant, 10_410).unwrap();
    assert_eq!(restarted.raft.read_lease_index_at(10_420), None);
}

/// CP-T1.10, AC-T1.10.3 (C3 (e)): a transfer whose leader granted a sub-lease to a member that
/// answers goes in one round trip with every clock standing still. The leader revokes the
/// sub-lease at once and orders no campaign; the follower drops it before it answers and asks no
/// more in the term; the leader orders the campaign on that answer, long before the grant's end.
/// A grant sent before the revoke and heard after it is refused.
#[test]
fn c3_a_transfer_revokes_a_sub_lease_in_one_round_trip_with_the_clocks_standing_still() {
    let (mut leader, mut follower) = leased_pair(10_000);
    follower.raft.want_read_lease();
    beat(&mut leader, &mut follower, 10_300, 10_310, 10_320);
    beat(&mut leader, &mut follower, 10_400, 10_410, 10_420);
    assert_eq!(follower.raft.read_lease_index_at(10_430), Some(1));

    // A second ask, whose grant is sent and held back past the revoke.
    follower.raft.want_read_lease();
    assert_eq!(
        beat(&mut leader, &mut follower, 10_500, 10_510, 10_520),
        10_510
    );
    leader.ping_at(10_600).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    let late = sent
        .into_iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == 2)
        .unwrap();
    assert_ne!(late.reject_hint, 0, "the second grant: {late:?}");

    // Every clock stands at 10_610 from here on.
    leader.transfer_leader(3).unwrap();
    let mut caught_up = answer(MessageType::MsgAppendResponse, 3, 1, 1);
    caught_up.index = 1;
    leader.step_at(caught_up, 10_610).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    assert!(
        sent.iter()
            .all(|m| m.msg_type != MessageType::MsgTimeoutNow),
        "{sent:?}"
    );
    let revoke = sent
        .into_iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeat && m.to == 2)
        .unwrap();
    assert!(revoke.reject, "{revoke:?}");
    assert_eq!(revoke.reject_hint, 0, "a revoke offers nothing: {revoke:?}");

    follower.raft.want_read_lease();
    follower.step_at(revoke, 10_610).unwrap();
    assert_eq!(follower.raft.read_lease_index_at(10_610), None);
    let (answers, _) = drain_with_reads(&mut follower);
    let answered = answers
        .iter()
        .find(|m| m.msg_type == MessageType::MsgHeartbeatResponse)
        .unwrap();
    assert!(answered.reject, "{answered:?}");
    assert_eq!(answered.reject_hint, 0, "asks none in the term");
    for message in answers {
        leader.step_at(message, 10_610).unwrap();
    }
    let (sent, _) = drain_with_reads(&mut leader);
    assert!(
        sent.iter()
            .any(|m| m.msg_type == MessageType::MsgTimeoutNow && m.to == 3),
        "{sent:?}"
    );

    follower.step_at(late, 10_620).unwrap();
    assert_eq!(follower.raft.read_lease_index_at(10_620), None);
}

/// CP-T1.10, AC-T1.10.3 (C3 (f)): a transfer given up while its order to campaign waits on a
/// sub-lease orders nothing when that sub-lease ends. The follower holding it is cut off from the
/// revoke, the transfer runs out its election timeout while the leader keeps its quorum, and the
/// grant's end on the leader's clock sends no `MsgTimeoutNow`.
#[test]
fn c3_a_transfer_given_up_while_it_waits_on_a_sub_lease_orders_no_campaign_when_it_ends() {
    let (mut leader, mut follower) = leased_pair(10_000);
    follower.raft.want_read_lease();
    beat(&mut leader, &mut follower, 10_300, 10_310, 10_320);
    beat(&mut leader, &mut follower, 10_400, 10_410, 10_420);
    assert_eq!(follower.raft.read_lease_index_at(10_430), Some(1));

    leader.transfer_leader(3).unwrap();
    let mut caught_up = answer(MessageType::MsgAppendResponse, 3, 1, 1);
    caught_up.index = 1;
    leader.step_at(caught_up, 10_500).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    assert!(
        sent.iter()
            .all(|m| m.msg_type != MessageType::MsgTimeoutNow),
        "{sent:?}"
    );
    assert_eq!(leader.raft.lead_transferee(), Some(3));

    // Member 2 hears nothing more; member 3 answers every beat, so the leader keeps its quorum
    // while the transfer runs out its election timeout, before the grant's end at 11_200.
    let election = u64::try_from(leader.raft.config().election_tick).unwrap();
    for tick in 1..=election {
        leader.tick_at(10_500 + tick).unwrap();
        leader
            .step_at(
                answer(MessageType::MsgHeartbeatResponse, 3, 1, 1),
                10_500 + tick,
            )
            .unwrap();
        let (sent, _) = drain_with_reads(&mut leader);
        assert!(
            sent.iter()
                .all(|m| m.msg_type != MessageType::MsgTimeoutNow),
            "{sent:?}"
        );
    }
    assert_eq!(leader.raft.lead_transferee(), None, "the transfer was given up");
    assert_eq!(leader.raft.state(), StateRole::Leader);

    leader.tick_at(11_200).unwrap();
    let (sent, _) = drain_with_reads(&mut leader);
    assert_eq!(leader.raft.state(), StateRole::Leader);
    assert!(
        sent.iter()
            .all(|m| m.msg_type != MessageType::MsgTimeoutNow),
        "a transfer given up orders no campaign: {sent:?}"
    );
}
