# Resolved transactions through hyper-durable (U15, CP-T1.8)

Kiln's unification decision on 2026-10-29 calls for one logical Amphora database, with namespaces
rather than application-managed databases. A namespace is not a replication group. Atomic SQL and
Records state must not be split across independent groups.

A client SQL session can make adaptive decisions, invoke triggers and choose random/time defaults.
Replaying its SQL on followers would repeat those decisions and can produce different rows. The
leader therefore executes the session inside an unpublished engine transaction, captures its dirty
page images (including spilled pages), and rolls back. A Raft entry contains only the resolved
pages and the index/term of the state the session observed. An entry with a stale base is refused;
its index still advances durably, without applying its pages. The owner serializes preparations
until their proposals resolve. User answers held beside those proposals must only leave after the
matching applied result succeeds.

`replication::Machine` implements the existing hyper-durable StateMachine. It inserts imported
pages without commit markers, writes the applied index/term/membership in the same engine
transaction, commits and invokes the engine's real WAL flusher. Only then does apply return an
answer to hyper-durable. All entries act at restart, so hyper-durable's durable-commit fence covers
them. The Raft log is hyper-log through hyper-durable GroupStore; no Raft algorithm is implemented
in Amphora. A speculative preparation never publishes a local commit, so a leader that loses its
term cannot leave that preparation visible after restart.

The replicated owner admits an application request with an unknown leader into its existing
bounded waiting queue, retaining its original absolute deadline and admission charge. It dispatches
only after discovering a leader. If the term or leader changes before application evaluation,
the same untouched operation returns to the front of that queue and must pass a new context and
ReadIndex. This deliberately replaces immediate unknown-leader refusal with bounded waiting;
expiry returns Timeout, or UnknownOutcome if the client's existing receive deadline wins.

The retry boundary ends before `prepare_db` begins and before a SQL session's `FnOnce` is taken.
An evaluated session is never replayed, including one that fails, captures no pages or cannot
propose. Proposed changes and bootstrap seeds retain their UnknownOutcome semantics on leadership
loss, displacement or deadline. A stale read completion cannot turn a proposal into a new operation.
A call the queue has no room for waits for it in line until its deadline, never refused by the
queue's own count ("Amendment (lane perf-A26)" of QB.1, below); no deadline is extended.
Application admission keeps one maximum wire record's bytes free within the existing shared byte
budget, so waiting calls alone cannot prevent replication traffic from entering the same actor.
Already admitted wire traffic can still fill that bounded budget: a wire record past it is refused
at once (raft sends again what it lost), and a call waits for it to drain.

The implementation currently retains the engine WAL for atomic application of committed Raft
pages. It does not yet eliminate that apply journal in favor of the Raft log alone. Transactions
are limited to 32 MiB of resolved pages, snapshots to 256 MiB. Larger snapshots are explicitly
refused until a streaming snapshot protocol exists. Snapshot installation atomically imports the
image and applied marker, flushing before hyper-durable may move the log's start.

The host must still wire this machine to the hyper-durable Replica, GroupStore and a bounded
transport owner, driving quorum ReadIndex before serving reads. `Database` currently remains the
local-durable API; its writer must be replaced by that owner before replicated operation is
advertised. No application writer may use the same database alongside a Replica-owned Machine.
Membership changes and recovery use hyper-durable; the host must not synthesize committed indices
or infer quorum durability from a local flush. Missing owner/transport integration is not an
optional degraded mode and is not U15 completion.

Evidence: the existing hyper-durable contract states the durable commit fence, configuration and
snapshot ordering in its [StateMachine and Replica implementations](https://github.com/hyper-light/hyper-raft/tree/4d72e19b9533851e19602eee57053a5a7337b2cd/crates/hyper-durable/src).
Raft's state-machine safety and log compaction rules are described in
[Ongaro's dissertation, chapters 3 and 5](https://raft.github.io/raft.pdf).
The engine's current transaction dirty-page set, spill completion and raw WAL insertion form the
physical capture/apply boundary; `db::Db` preserves that boundary instead of replaying SQL.

Falsified by: any unproposed captured change surviving restart; two replicas applying one entry
with different random/default/trigger output; an acknowledged applied index reopening without its
rows or membership; a stale preparation changing state; or snapshot installation making a new
index durable before every image page. The focused persistence tests exercise these boundaries;
quorum, leader-loss and host integration remain separate required gates.

## The owner's time (2026-10-31)

The replicated owner reads time from one clock, its shell's (`Clock`). It reads it at the start of
each step of its loop (`Actor::run_step(input)`), and again after each preparation, because a
preparation runs the caller's own work, which takes time of its own. Every time the owner reads is
its latest reading `at`:
- the tick (`run_step`, one tick per `TICK` of `at`, never a catch-up);
- the clock hyper-durable is driven with (`now()`: `at` less the owner's start, its clock's first
  reading);
- the leadership-transfer period and its stamp (`bootstrap`);
- the bootstrap's internal sixty-second lease (`bootstrap`);
- every deadline check: the waiting queue and the pending operation in `expire()`, `requeue()`,
  a wire record's and a call's deadline in `receive()`, and the pending operation's deadline in
  `prepare()`, at its read completion and after its preparation;
- the SQL deadline that interrupts a call's work (`Db::deadline_on`: the engine's progress handler,
  every 1,024 VM instructions), which reads the clock itself.

The base 327a8f9 read the real clock after a preparation. This decision's first version (2e7728d)
judged that deadline at the step's instant instead, which in production can't see the work's time:
a call whose work outlasted its deadline was proposed, and one its SQL deadline interrupted answered
the interrupt's error, not Timeout. `a_call_whose_work_outlasts_its_deadline_is_refused_and_never_proposed`
failed that way, and passes once the owner reads its clock after a preparation (kiln goal
557f980dfca48b428bbbb4687324653f).

A compaction step's own deadline checks read the real clock, as the local database's do
(`compaction::ready`, `compaction::deadline_result` and the step's SQL deadline). On the owner
thread the two clocks are one. In a test, a call's deadline is an hour ahead of the real clock, so
those checks never fire there: they are hang guards.

The production shell is the owner thread. Its clock is the real one (`Instant::now`), and before
each step it takes the next input queued, or waits on its bell until something wakes it or its next deadline
comes ("Decision (lane constants): the owner's wakes"). The handle's
caller-side reads stay on the real clock, because they are the caller's own deadlines:
- `submit`, and `receive` with its `enqueue_receive`, before enqueueing and while waiting for the
  answer;
- `ReceiveReceipt::try_result`;
- `start` and its `open`, which make the owner, on the caller's own deadline. `start` also gives the
  owner thread its clock.

A test shell holds all of a group's owners on the test's own thread. Each owner reads its own
virtual clock, as a machine reads its own: the real clock at the shell's start plus an hour, plus an
offset that only the test moves, between steps or from a call's work while its owner runs it, as
slow work moves the real clock. It relays wire records between steps.
- It elects by having one owner campaign (`Replica::campaign`) while every clock stands still.
  Ticking every owner instead raced their election timers against the candidates' persisting,
  because vote requests too wait for their writes, and split the votes for a dozen terms.
- It holds every clock still through a scenario. No tick, heartbeat or quorum check happens then,
  so no election does either, whatever the disk's latency.
- A nemesis forces an election at a chosen point: the leader hands the lead to another owner
  (`Replica::transfer`, which no lease refuses), or the test advances chosen owners' clocks past
  their election timeout or the leader's quorum check.
- Before a restart, it advances every clock past hyper-durable's quiet period, so each owner states
  its durable commit.

A test caller enqueues its call and polls the answer between steps; it never blocks on a channel.
Its deadline is a virtual instant, so it expires only when the test advances a clock past it. The
hour's lead keeps any real-clock check of a test deadline (a receipt's poll) true for an hour. A
round with nothing to relay yields `POLL` (a test's own pacing; the owner never polls) to the disk, and a counted budget of rounds, about a
minute of such yields, calls a scenario hung. Both are hang guards, and no test's verdict depends on
them. The three-owner scenarios move to the test shell. Their thread-shell helpers go with them:
the relay's blocking call, `seeded_nodes` and `known_leader`, with their five-second budgets of the
real clock. `expired_sql_rolls_back_before_actor_continues` moves too: its call's work moves its
owner's clock to the deadline before a query of ten million rows, which the SQL deadline interrupts
at its first check. The single-owner tests move too (kiln goal 08cac9bdacc7869b87d6b7f02afd0b71). A
lone member of three answers the leaderless tests, and a single voter, elected by its own campaign,
answers the rest. A call waits for its deadline until its owner's clock reaches it. Admission is
tested from inside a call's work, while the owner runs it. The thread shell's helpers go with them:
`deadline()`, `open()`, `leader()` and `call()`. The tests read the real clock only for the hour's
lead, a hang guard, and for deadlines already past when read, which answer the same at any load.

Production keeps one code path (CLAUDE.md section 8). The step is the same function, and the
production shell adds only its clock, `Instant::now`, and the channel wait.

The owner elects on its ticks, in hyper-raft's Ticks mode: 10 ms ticks, a campaign after 20 to 40
ticks without a leader, and a quorum check every 20. Raft's broadcast time includes each member's
persisting, and a member answers only after its write (hyper-durable sends a Ready's persisted
messages after its write). On a loaded machine, then, a follower's slow write silences its answers
past the leader's quorum window, and the leader steps down. A follower that misses heartbeats for an
election timeout campaigns. In both cases a proposal in flight answers UnknownOutcome, as the
paragraph on retry boundaries above requires.

follower_origin_captures_once_and_reads_after_local_durable_apply and
autonomous_quorum_seed_preserves_unchanged_pages_then_delta_and_restart took those answers for
failures, and failed at the base 327a8f9 under load: 3 of 36 full-suite rounds at load 26-96. Their
five-second waits also ran out, at the election, at a call, and at an owner's start.

On driven time the same tests assert what they asserted before, with no election during a
scenario. A nemesis variant forces an election at each step instead and asserts what must hold
anyway:
- never two Oks for the two captures, and never two of their rows;
- every answer is Ok, the stale capture's refusal, or UnknownOutcome;
- the seed's original image is intact on every replica.
This is the leader-loss gate listed above as still required.

This change gave production owners no patience: a follower's slow write deposed a sound leader, a
liveness cost, never a safety one. Whether an owner gives hyper-raft its patience and quorum
patience from the stalls it measures was decided on measurements of owners' stalls under load
("The leader's quorum patience", below). The single-owner tests move to the test shell in kiln goal
08cac9bdacc7869b87d6b7f02afd0b71.

Evidence: kiln plan 01a18f5daea470a78f8009c26fb9ab9b and its research
01a18f5daeab73f9be931a367c7e7759 (the failures and their messages at 327a8f9, f961f4b and
7780186; the traced step-downs); hyper-durable's time comes only from its owner ("One tick of the
owner's period", "`now` is the owner's monotonic clock", replica.rs); etcd's raft keeps time as an
abstract tick its user drives so that its behavior is deterministic (etcd-io/raft README);
FoundationDB's simulator abstracts network, disk, time and randomness so that every failure
reproduces (Zhou et al., SIGMOD 2021, section 4); Raft's availability depends on timing, and its
safety must not (Ongaro and Ousterhout 2014, section 5.6).

Falsified by:
- a scenario whose outcome differs between the test shell and real threads for the same order of
  inputs;
- a term change during a scenario with no nemesis;
- a test whose verdict still depends on the real clock;
- an owner's read of time that isn't its clock's, other than a compaction step's own checks;
- a call whose work outlasts its deadline that is proposed, or that answers anything but Timeout.

## Membership (2026-11-03)

kiln makes every node it installs a member of its one replication group (kiln plan
01a1a283e14c75eb8a28a9347287e4c5, step 1): a node that joins is added as a learner, and one that is
deleted is removed. Amphora fixed its members when a replica opened (`ReplicaConfig`) and gave no
way to change them. `ReplicaHandle::change` now takes one `MemberChange`: add a learner, promote a
learner to voter, demote a voter to learner, or remove a member. `ReplicaHandle::status` reads the
configuration the replica has applied (`voters`, `learners`, and `voters_outgoing`, the voters a
joint configuration leaves, empty outside one). `ReplicaHandle::transfer` hands the lead to a voter.

- Only the leader takes a change. Another member refuses it as `NotLeader`, naming the leader it
  knows, so the host takes it there. A write is different: a follower's or a learner's call passes
  the leader's ReadIndex and its proposal is forwarded, as before, and applies only once committed.
- One change at a time, in a slot of its own beside the write under way (`Changing`); neither waits
  for the other. A second change, or a hand-off beside one, is refused as `Unavailable`, at
  admission. So is one asked while the core's configuration is joint ("the group is leaving a joint
  configuration") or the core holds a change it has not applied (`has_pending_conf`), and one asked
  while the group takes its seed. A hand-off admitted while joint would lose its election for
  nothing: its voter lacks the way out the others hold.
- A change first passes a ReadIndex barrier, as a call does. A leader confirms reads only once it
  has committed in its term, and releases one only once it has applied through it. So the change is
  judged against a configuration that is current, and an election's conservative pending mark (the
  core's `pending_conf_index`, set to its last index when it becomes leader) is applied.
- Two phases (Ongaro and Ousterhout 2014, section 6): the change is proposed into a joint
  configuration (`ConfChangeTransition::Implicit`), and the leader proposes the way out by itself
  once that entry commits (hyper-raft's `leave_joint_when_committed`, raft.rs, appends the way out
  when the joint entry commits, not when it applies). The owner answers once its entry is applied in
  the term it proposed it in and the configuration applied is no longer joint, with one exception
  below: a deadline once the joint configuration is applied. A change the configuration already
  shows proposes nothing and answers at once. A change the core would refuse when applied (one that
  leaves no voter) is refused before it is proposed, by applying hyper-raft's own `Plan` to the
  configuration, so it is never committed as a change that changes nothing. A change past the
  group's member bound raises the bound first ("The member bound stated once per group", below).
  The leader neither demotes nor removes itself (`Invalid`): it hands its lead to another voter with
  `transfer` (hyper-durable's `Replica::transfer`, Raft's leadership transfer, Ongaro's
  dissertation, section 3.10), and that voter, once leading, changes it. `transfer` is taken only by
  the leader, never beside a change, a joint configuration or the group's seed, and answers once
  this member follows the voter it named. The core gives up a hand-off its voter did not take within
  an election timeout; that is refused `Unavailable`, a lead that went to another `NotLeader` naming
  it, and a deadline passed first `UnknownOutcome`. A hand-off to a member that does not vote, which
  the core would drop saying nothing, is refused `Invalid`.
- A joiner is limited by the snapshot ceiling. It catches up from the leader's log, or by the
  leader's image once the log no longer reaches back, and an image holds at most `SNAPSHOT_BYTES`
  (256 MiB) until streaming snapshots exist. So a learner is added only while the database is within
  that ceiling: past it the change is refused `TooLarge` before it is proposed, never added to fall
  behind, and never left to make the leader build an image it can't. The database can still grow
  past the ceiling after a joiner is added; that database fences at its next image, as any does past
  the ceiling (the snapshot limit above).
- The core takes a change by marking its entry as its pending change. The owner reads that mark
  before and after proposing, so an entry the core kept in place stating nothing is answered
  `Unavailable`, never awaited.
- Once proposed, a change whose lead moves or whose deadline passes before it is seen applied
  answers `UnknownOutcome`: the caller reads the configuration before trying again. Once its joint
  configuration is applied it is committed, and a deadline then answers Ok with the status applied,
  which may still be joint (`voters_outgoing` non-empty): the third outcome. The leader, this one or
  the next, leaves the joint configuration by itself, and no change or hand-off is admitted until it
  has.
- A wire record's sender is checked against the members the core counts by: the newest configuration
  its log states, applied or not (hyper-raft's `Raft::configuration`, raft.rs; "each server always
  uses the latest configuration found in its log", Ongaro's dissertation, section 4.1). In a joint
  configuration that is both halves, so the outgoing voters are heard throughout it. It was checked
  against the configuration applied, which lags: a leader sends to a member it adds from the moment
  it appends the change, and refused that member's answers until it applied it. A removed member's
  records are refused from the moment the leader appends the removal, which is also when it stops
  sending to it. A change that is appended but never committed is not final: a new leader's entry
  can replace it, and the core then takes back the configuration it stated (hyper-raft's
  `refresh_configuration`, from `conf_before`), so that member's records count again.
- The caveat of that check. The dissertation (section 4.1) has a server accept AppendEntries "from a
  leader that is not part of the server's latest configuration". This check doesn't: a leader that
  is only an outgoing voter (elected during a joint configuration that removes it) is refused by
  each follower from the moment that follower appends the way out, so it can't commit it, and the
  group waits for an election among the members that remain. That costs liveness, not safety: no
  entry is accepted that Raft would refuse. A leader never removes itself here (it hands on its lead
  first, as the dissertation's section 4.2.3 recommends), so the case is a lead lost mid-change.
- A member to be added opens as the learner it is to be: the group's voters and itself as a learner.
  It campaigns for nothing, and catches up from the leader's log or a snapshot once added. Replaying
  the log from its start under that configuration converges on the leader's: adding a learner that
  is one already changes nothing (hyper-raft's `Configuration::change`).
- The leader says how far each learner has caught up (2026-11-06), so that its host promotes only
  a learner that won't stall commits: kiln chooses its voters itself (kiln plan 01a1a283e14c, its
  `docs/p2p.md` P3, kiln's Amphora patch 0003). `ReplicaHandle::catch_up` answers, for each
  learner of the configuration applied, where catching it up stands (`CatchUp`), as hyper-raft's
  rounds judge it (`Raft::catch_up`, the dissertation's section 4.2.1): each round sends what the
  leader held as it began. Asked first, a learner is staged; asked again, it is judged as an
  election timeout passes: `Ready` once a round ended within one, `Aborted` once its lag didn't
  shrink over one (staged afresh when asked again), else `Pending`. A new leader stages afresh, and
  a learner whose removal the core has appended but not applied is left out. Only the leader
  answers, as only it tracks each learner's progress; another member refuses `NotLeader`, naming
  the leader it knows. A request whose deadline passed before the owner took it answers `Timeout`
  and stages nothing, so a stale request never starts a learner's round. It is answered at once,
  beside the write under way, charged as a change is
  at admission, and bounded by the configuration's learners (hyper-raft keeps one staging a
  learner). Promoting is the host's change to make (`MemberChange::Promote`), and nothing promotes
  by itself. A fatal error from the core while judging fences the owner, as a wire record's does;
  kiln's patch answered it and went on. No wire format, log entry or state-machine change.

Decided by amphora-seam-owner, which holds Codex's role on Ada's word (2026-11-06):
- No `Busy` or `Unknown` variants on `Refusal`. It is a wire enum kiln matches on, changed
  append-only, and `Unavailable` or `Invalid` with their text say what. Variants are added only when
  kiln shows a caller that must branch on them.
- A follower's write with no leader known keeps waiting to its deadline (`Timeout`). An election in
  progress usually ends inside it, and an immediate `NotLeader { leader: None }` would only make
  callers spin.

Evidence: Raft's configuration changes in two phases, with new servers joining as non-voting
members first ([Ongaro and Ousterhout 2014](https://raft.github.io/raft.pdf), section 6); etcd's
learners neither vote nor count toward a quorum until promoted
([etcd's learner design](https://etcd.io/docs/v3.5/learning/design-learner/)); hyper-raft's
`Raft::propose` keeps a change it can't take in place stating nothing, and its configuration is the
newest its log states (`vendor/hyper-raft/crates/hyper-raft/src/raft.rs`); hyper-durable applies a
change the core refuses as one that leaves the configuration as it was (`Replica::apply_change`).
A leader hands on its lead by bringing a voter's log up to its own and telling it to campaign at
once, and gives up after an election timeout
([Ongaro's dissertation, section 3.10](https://github.com/ongardie/dissertation));
hyper-raft's `handle_transfer_leader` ignores a target that does not vote and clears
`lead_transferee` when it gives up. A server's configuration is the latest in its log, committed or
not, and a log truncated past a configuration entry falls back to the one before (the dissertation,
section 4.1); hyper-raft keeps that one in `conf_before` and restores it in `refresh_configuration`.
A new server is caught up in rounds, each replicating "all the log entries present in the leader's
log at the start of the round"; "if the last round lasts less than an election timeout, then the
leader adds the new server", it aborts for one "that will never catch up", and "the caller may always
try again" (the dissertation, section 4.2.1, `membership/availability.tex`); hyper-raft's
`catchup.rs` builds that rule, giving a learner up once its lag didn't shrink over an election
rather than after a count of rounds. etcd promotes a learner only once "its log has caught up to
leader's" ([etcd's learner design](https://etcd.io/docs/v3.5/learning/design-learner/)), judged on
the leader alone: "only raft leader has information on whether the to-be-promoted learner node is
ready" (etcd `server/etcdserver/server.go` at d622ec57, line 1454; its measure is a ratio,
`readyPercentThreshold = 0.9`, line 113, where Raft's is a round against an election timeout).
The image's ceiling is `SNAPSHOT_BYTES` (`crates/amphora/src/replication.rs`), checked by the
bytes `Db::image_bytes` counts, the same count `Db::image_pages` refuses past.
The tests: `a_learner_added_has_every_write_and_once_removed_receives_none`,
`a_learner_is_promoted_and_demoted_through_the_joint_configuration`,
`member_changes_are_refused_off_the_leader_at_once_or_when_impossible`,
`a_changed_membership_holds_through_a_restart`,
`a_change_past_its_deadline_answers_what_its_stage_knows`,
`a_change_at_its_barrier_is_refused_once_the_lead_is_lost`,
`a_change_another_lead_wrote_over_is_never_answered_done`,
`a_change_holds_through_an_election_at_each_stage`,
`the_leader_is_removed_once_it_has_handed_on_its_lead`,
`a_joiner_to_a_database_past_the_snapshot_ceiling_is_refused_before_it_is_proposed`,
`a_removal_another_lead_wrote_over_gives_the_member_back`,
`a_change_or_hand_off_is_refused_while_the_group_leaves_a_joint_configuration`,
`a_hand_off_the_core_gives_up_is_refused_and_the_lead_stays`,
`a_hand_off_whose_lead_goes_to_a_third_member_is_refused_naming_it`,
`a_hand_off_past_its_deadline_answers_unknown_outcome` and
`a_hand_off_is_refused_beside_a_change_and_to_a_learner`,
`the_leader_judges_a_learners_catch_up_in_rounds` and
`a_learner_that_never_answers_is_given_up_after_an_election_timeout`. Requirements: AC-T1.8.M1 to M3 and
T-T1.8.M1 to M5 (docs/requirements.toml).

Falsified by: a change answered Ok whose configuration the replica has not applied; a change that
commits as one changing nothing; two changes in flight on one leader; a learner missing a write
made before or after it was added; any record sent to a member after its removal was answered; a
removed member applying a write of its own; a member's answers refused while the leader counts it;
a removal written over whose member's records are still refused; a change or a hand-off admitted
while the core is joint or has a change to apply; a leader that can't be removed
once it has handed on its lead; a transfer answered Ok while this member follows another; a
learner added while the database is past the snapshot ceiling; a learner judged `Ready` whose last
round lasted an election timeout or more, or one never judged `Aborted` whose lag didn't shrink over
one; `catch_up` answered with anything but `NotLeader` off the leader; a learner of the
configuration applied left out of its answer while the core still counts it.

## A forward that meets an election (2026-11-06)

Serves AC-T1.8.1: a record survives the loss of the leader, and a write the loss drops is answered,
never applied unseen. docs/requirements.toml has no criterion of leader loss alone; AC-T1.8.4 is
failover latency, which this decision does not measure.

A follower forwards its caller's proposal to the leader it knows (hyper-raft's `step_follower`).
While the lead moves, the forward can reach that member after it has stopped leading. While it hands
its lead over, it refuses the forward `Dropped::Transferring`. Once the transferee's vote request has
moved it to the new term, and before the new leader's first append reaches it, it is a follower
that knows no leader, and it refuses the forward `Dropped::NoLeader` (hyper-raft's `step_follower`
and `step_candidate`). Either refusal answers the wire record's receipt, typed:
`Unavailable("refused: the proposal is dropped: …")`. The proposal never entered a log. The origin
answers its own caller on the term or leader change (`Phase::Proposed`: UnknownOutcome), as the
retry boundary above requires. The receiving member has no caller to answer.

Decided: the owner's answers stand, and the test relay tolerates both causes. A nemesis election
may produce either, and hyper-raft classes both as ordinary refusals retried at the next leader
(`Dropped`'s documentation), never the caller's bug. The relay had tolerated only Transferring, so
`seed_and_delta_hold_through_an_election_at_each_step` failed whenever the forward arrived after
the step-down: 2 runs in 400 alone and 11 in 150 under the full suite at 521e4bc (kiln goal
fa50935c43758a6ea075b7fe77bb3fa5). `a_forward_that_arrives_mid_election_is_refused_no_leader_and_answers_unknown`
places the arrival in that gap on driven time. The relay holds the forward, the lead moves, and the
forward is released once the old leader stands in the new term with no leader. Before this change
it failed 50 runs of 50 on fedora, with the reported refusal.

Rejected: answering a dropped forward Ok at the receiver, as hyper-raft does for a forwarded read
(`drop_read`). The refusal is the only record that the forward was dropped, and nothing is dropped
silently (CLAUDE.md section 3). Also rejected: the receiver re-forwarding the proposal, or the origin
proposing it again. An evaluated session is never replayed, and its captured base is stale once the
term changes.

Evidence: etcd's raft refuses the same three cases with `ErrProposalDropped`, "so that the proposer
can be notified and fail fast" (etcd-io/raft c51f010: raft.go lines 86-88; stepLeader line 1305, a
transfer in progress; stepCandidate line 1677 and stepFollower line 1714, "no leader at term %d;
dropping proposal"). Its `Node.Propose` states that a request "can be lost without notice, therefore
it is user's job to ensure proposal retries" (node.go line 222). In Raft, a server that doesn't lead
refuses a client's request, and the client retries at another server (Ongaro's dissertation,
section 6.2). A request whose answer is lost may be applied only once (section 6.3), so Amphora
answers UnknownOutcome instead of replaying it. Source notes: docs/research/forwarded-proposals.md.

A forward the leader's write slot holds (below, "the write slot") can outlive its holder's lead. Holding it is
processing it: its receipt is answered Ok as it is held, as admission's is, so no host's `receive` waits on a slot.
A member that no longer leads when the slot releases it doesn't step it, since its core would forward it again under
its sender's name. It discards it, counted in the event `replication.write_slot_discarded`, as the core at a
non-leader drops a proposal; the origin's caller is answered on its term change, as above
(amphora-owner-t1-g-slot-fc28e2d-20261112).

Falsified by:
- a receipt refused NoLeader by a member that knows a leader in its term;
- a dropped forward whose origin's caller is answered Ok, or whose row appears on any replica;
- a dropped forward whose origin's caller is answered anything but UnknownOutcome, Timeout past its
  deadline, or a refusal given before proposing;
- a relay tolerance that admits a Dropped cause other than Transferring and NoLeader.

## Fast acknowledgement: the replicated class (approved 2026-11-01, being built)

Kiln goal 1b2c66ae884889609ce5248729385a0a, which Ada set on 2026-11-01 ("we should explore a way to make it work with
our replication and RAFT right?"). Measurements and sources are in docs/research/fast-acknowledgement.md.

**Decision (Ada, 2026-11-01).** Asked whether to build it, opt-in per database with the default unchanged, she chose
"Approve and build it now". It is built failing test first, gated, on a branch, and merged only on her word.

**Why.** Amphora acknowledges a write only after a local flush that began after its commit (store.md: "one is
acknowledged only once a flush that began after its commit ends (AC-T1.4.4)"), so every small write pays one:

| host | flush | load | p50 | p99 | max |
|---|---|---|---|---|---|
| a Mac (APFS) | F_FULLFSYNC | 2 | 3.928 ms | 6.014 ms | 10.917 ms |
| fedora-2 (btrfs) | fdatasync | 15-17 | 8.836 ms | 18.266 ms | 209.365 ms |
| adacachy (btrfs) | fdatasync | 76-78 | 21.324 ms | 1,340.648 ms | 5,625.591 ms |

Kiln's lookups that wrote a hit count measured p99 10.7-13.2 ms on a Mac, and about 92 ms a lookup on loaded adacachy.
In replicated mode an answer waits twice:
- for a quorum's flushes, Raft's rule ("Updated on stable storage before responding to RPCs", raft.pdf Figure 2);
- then for the proposer's own apply flush (`Machine::advance` calls the engine's flusher before apply returns).

CP-T1.8 already names a faster class: a replicated-class commit, p99 at most 2 ms for 3 nodes on a LAN (AC-T1.8.3),
beside the persisted quorum commit's 5 ms (AC-T1.8.2).

**What hyper-raft already does.** The revision Amphora vendored when this was decided (4d72e19b; d5d5f8f, then 7d1c7be since)
builds R-8, commits on entries held in memory across fates (raft.md §3.7):
- A follower answers at once for entries its durable promises cover.
- The leader counts itself by its disk alone.
- An entry commits on the first of the classic quorum and a held quorum: a majority of unsuspected voters "whose fates
  and the leader's span the number the owner asks (`Config::fates`)".
- With three voters, that is the leader's write and the nearest follower's memory, or both followers' memory.
  "Whichever comes first commits, so the rule is never slower than the classic commit."
- "A leader counts no held answer where no held quorum can be, as among members of one fate".
- A member its owner suspects isn't counted until trusted again (`suspect_held`, `trust_held`).

R-8 follows SAUCR (OSDI 2018), which buffers in memory "with many nodes up" and is "within 0%-9% of a purely
memory-based system", and adds fates. SAUCR counts members, but real failures come in correlated bursts: "most large
bursts of failures are associated with rack- or multi-rack level events" (Ford et al., OSDI 2010). MongoDB ships the
same trade as an opt-in: with `j: false`, a majority write's "acknowledgment requires writing operation in memory", and
such writes "could possibly roll back in the event of a transient loss (e.g. crash and restart) of a majority of nodes".

**The replicated class.**
1. **A class per database.** It's persisted (today's, the default) or replicated with a number of fates asked (at
   least 2). A database whose configuration can't span the fates asked refuses the replicated class, typed, naming its
   fates. A single node or a laptop never has it.
2. **Fates declared.** Each member's replica configuration names its fate: what it fails with, its host and its power
   feed. The owner sets `Config::fates` to the number asked.
3. **Suspicion fed.** The owner gives hyper-raft its node-level detector's verdicts (`suspect_held`, `trust_held`,
   from hyper-liveness), never the group's own heartbeats ("The suspicion feed", below).
4. **Apply answers before its flush.**
   - For an entry committed under the replicated class, the machine applies it and the answer leaves without waiting
     for the engine's WAL flush. A group flusher makes it durable after.
   - `durable()` reports the last point flushed, which hyper-durable's contract allows ("The last entry a restart opens
     with applied"; compaction never passes it, I8). `persist()` flushes everything applied.
   - Such entries don't act at start (`acts_at_start` false, where today every entry does), so the shell doesn't wait
     for the member's own durable commit before applying them.
   - One invariant holds it together: the WAL never makes durable an entry the member's own log hasn't. A restart
     never finds the machine ahead of its log; it replays from `durable()` what its group committed.
5. **The answer.** It leaves once the entry has committed, held or classic, and the proposer has applied it in memory.
6. **Where it pays.** A leader may apply an entry of its own term once it commits, before its own write is durable
   (R-6, `Config::apply_unpersisted`, durable.md §4.2). A follower applies only what its own log holds durably,
   because "a follower's apply serves no answer" there. So a write proposed at the leader answers on the held commit,
   while one proposed at a follower still waits for that follower's own log write. Unless the answer moves to the
   leader, the class speeds writes made at the leader. hyper-durable reopens a member whose machine got ahead of its
   log by starting the log at the machine's point (durable.md §4.3, case 3).

**What it guarantees** (three voters, fates asked 2):
- **One member crashes or loses power:** nothing acknowledged is lost. Every held commit spans two fates, so a member of
  another fate, or a disk, still holds it.
- **The leader crashes:** nothing acknowledged is lost. The other holder is in another fate, and Leader Completeness
  holds under R-8 (hyper-check: "Leader Completeness and agreement exhausted at two terms (13.4 million classes)").
- **Every member of one fate fails together** (a shared host, one power feed): nothing acknowledged is lost, since each
  held quorum spans two fates. Where every voter shares one fate, no held commit is made, and writes take the classic
  commit.
- **Every fate fails at once** (the whole site loses power): writes acknowledged past each member's last durable promise
  can be lost. That's at most a heartbeat's span in a quiet spell. Under load it is at most what arrived within the
  promise's reach past the log: at least as far as the log ran while the promise before served, doubled where the log
  reached it, never shrinking while entries come, and halved at each quiet spell (raft.md §3.7; Decision (W27A),
  H-R8b′). This is the class's stated risk, as MongoDB states its own. It is why the class is opt-in and the default
  stays persisted.
- **A single node or a laptop:** the class isn't offered, and every write stays persisted.
- **A member added or removed** (Membership, above): fates are stated when a member opens, so one added by `change`
  has no fate at the members that opened before it. hyper-raft counts no held answer from a voter whose fate isn't
  stated (`held_half`, progress.rs) and makes no held commit unless, in each half of a joint configuration, a majority
  of the voters have stated fates spanning what is asked (`held_possible`, raft.rs). So that member counts toward the
  classic quorum alone until the members reopen stating its fate: a cost in speed, never in the one-fate guarantee. A
  member opened with the class states a fate for every member its own configuration names (`validate_durability`).
  Changes can leave no held quorum possible at all (the fated voters removed, or too few fates left among the
  voters): then every write commits classically, slower and still correct, and it shows as
  `amphora_replica_commits_total{quorum="classic"}` once the class's commit counter is in. A change that carries the
  joiner's fate (an append-only field on `MemberChange`'s `AddLearner` or `Promote`) is a later goal of its own, not
  this merge. Agreed by amphora-seam-owner, 2026-11-06.

**What it costs here** (docs/research/fast-acknowledgement.md). A held commit costs a round trip, and every member
measured reaches the others over Wi-Fi: ping averages 16.7-242 ms, user-level round trips p50 27.6-60.8 ms and p99
374-542 ms, with 4-83 of 2,000 datagrams lost.
- On loaded btrfs (adacachy, flush p99 1.34 s) the held commit answers far sooner.
- On fedora-2 at load 15-17 (flush p50 8.8 ms) the two are close.
- On a calm Mac (flush p99 6.0 ms) the classic commit is faster than this Wi-Fi. R-8 takes whichever comes first, so the
  class costs nothing there and gains nothing.
- On a wired LAN, R-8's own simulation (a 198 us one-way trip and a 4,330 us flush) puts a held commit's p50 at 396 us,
  against 4,726-17,320 us classic. That's the room AC-T1.8.3's 2 ms needs, which no flush measured here meets (the
  Mac's p50 is 3.9 ms).
- The proposer's apply flush stays in the answer's path until item 4 is built.

**What is built** (t1/fast-ack, 2026-11-01):
- `Durability`, `Fates`, `Database::open_replicated_with` and `attach_replicated_with`, all additive.
- The typed refusal (`validate_durability`).
- The core's fates and `apply_unpersisted` (`settings`).
- The machine applying class entries without a flush, `durable()` at the flushed point, and `acts_at_start` false
  for them.
- The owner's flushing thread, one flush out at a time.
- A remote client reopening with the durability it stated.
- The suspicion feed on t1/class-quorum ("The suspicion feed", below): `ReplicaHandle::verdict` and the owner
  giving each verdict to the held count.
- On t1/class-quorum, the owner's identity naming its durability, and a follower's write answered on its group's
  commit ("Fates and durability checked, and a follower's answer", below).

Its tests:
- the answer before the leader's flush, red with the apply flushing every entry;
- the refusals;
- the core's settings;
- the power-cut nemesis: one member of three fates cut and restarted at the end of each round of writes, its log
  and database losing what they hadn't flushed, every acknowledged write read back (12 seeds in the suite; 10,000
  by hand, `AMPHORA_POWER_SEEDS`, each failing seed named with its account);
- the cut itself: nothing the dying member writes after it survives, as on a powered-off machine (its log's device
  refuses every write and flush from the cut on, though the dying log drains what it took before its threads end).
- a member the detector suspects left out of held quorums until trusted ("The suspicion feed", below).

**Metrics** (t1/class-metrics, kiln goal 8f0f29ac; CLAUDE.md section 10). Each member's owner counts the class as it
goes, and its host reads the counts through `ReplicaHandle::counters`, a plain snapshot
(`meter::ReplicaCounters`), never through `ReplicaStatus`, which crosses the transport. The host exports them by
`meter::REPLICA_METRICS`, as kiln exports its conversation stores' counters:

| metric | type | what it counts |
|---|---|---|
| `amphora_replica_flush_backlog_entries` | gauge | entries the member applied that its database's log hasn't flushed: what a whole-site power cut can take in the replicated class; in the persisted class, what a restart applies again from the raft log ("A replica's database log"). It grows while writes keep coming, up to an append's bytes, and ends once they pause ("Decision (`W12B-1-FIX1`)") |
| `amphora_replica_flush_seconds` | histogram | each flush the flushing thread completed, timed on that thread (a failed flush fences the owner, so none is counted); buckets of at most 62.5 µs · 2^i, 62.5 µs to 16.384 s (19 bounds), then the rest |
| `amphora_replica_commits_total{quorum}` | counter | entries the member committed as leader, by the quorum that committed each first: `held` or `classic`; leader only, so a follower's stays at 0 |
| `amphora_replica_batch_writes` | histogram | writes proposed together in one replicated batch (`Actor::decide_back`, when `propose_entries` succeeds); buckets of at most 2^i writes from 1 to 8,192 (14 finite bounds derived from the append page format ceiling), then the rest |
| `amphora_replica_wave_seconds{part}` | histogram | each wave of PostgreSQL writes the member proposed together as leader, by part: `line` (its first write sealed to the wave proposed), `quorum` (proposed to the leader finding it committed) and `apply` (from there to its writes answered); on the flush's buckets ("Decision (W46B)") |
| `amphora_replica_record_wait_seconds` | histogram | each wire record from a peer, from its link queueing it to the owner beginning it, a pause's wait with it: how long a peer waits to be heard, seen where it waits; on the flush's buckets ("Decision (W47A)") |
| `amphora_replica_apply_yields_total` | counter | times the owner stopped an apply, entries left, for a record that waited ("Decision (W47A)") |
| `amphora_replica_raft_log_entries`, `amphora_replica_raft_log_limit_entries` | gauge | entries the member's Raft log holds past its start, and the most it retains: what the memory that finds them holds ("Decision (W47B)") |
| `amphora_replica_raft_log_bytes`, `amphora_replica_raft_log_limit_bytes` | gauge | bytes of the applied entries the log holds past its start, which a compaction may free, and the most bytes it retains |
| `amphora_replica_raft_log_stalled_seconds_total` | counter | seconds the log took no write for want of room; every write waits meanwhile |
| `amphora_replica_compactions_total{reason}` | counter | compactions begun, by why: `image` (the log outgrew its last image), `filling` (what comes while one runs would no longer fit), `stalled` (it took no write), `asked` (the host asked) |
| `amphora_replica_snapshots_total{direction,outcome}` | counter | streamed copies of the database ended: `out`, sent to a member, or `in`, received; `completed`, `cancelled`, and for `in` `rejected` |
| `amphora_replica_snapshot_bytes_total{direction}` | counter | their bytes |

- The names are the Kiln Metrics agent's agreement (kiln agent 01a14bf7, message key
  `amphora-class-metrics/names/v1`, 2026-11-06): "Agreed on all three names, with one change to (2)'s buckets".
- The flush's buckets span what was measured, 3.9 ms (p50, a calm Mac) to 5.6 s (max, loaded adacachy), and
  reach below a millisecond as that agreement asked: "kiln's production host is Linux on NVMe, where a quiet
  fsync takes well under a millisecond", and kiln's own sub-millisecond histograms start at 50 µs
  (`STALL_BUCKETS`, kiln's crates/kiln/src/metrics.rs). A histogram, not a summary: "you cannot use a summary if you need to aggregate the
  observations from a number of instances" (Prometheus, "Histograms and summaries"), and a group's members are
  aggregated.
- The flushing thread times its flushes on the real clock, not the owner's ("The owner's time"): it measures a
  disk's real I/O, and no decision of the owner reads it, so it is outside that rule.
- Commits by quorum need hyper-raft's core to say which committed (`Raft::commit_stats`, upstream at hyper-raft
  `d5d5f8f`; Amphora vendors `7d1c7be`, which holds it). Its commit takes the first of the classic quorum's index and the held
  quorum's, so what a commit moves through the classic index the classic quorum holds, and past it only the
  held quorum did. The fast track, which Amphora doesn't run, counts its own (`FastStats::committed`).
- Labels: Amphora adds only `quorum`, two values. The host adds its own: kiln adds `db`, the record family's
  name (a fixed, small set: one kiln holds several replicated databases, and a sum by machine would hide which
  one is behind), and its machine labels. `amphora start` adds the same `db`: `state` and `postgres`, its two databases'
  file names. Its `/metrics` serves every family of `meter::REPLICA_METRICS`, histograms among them
  (`metrics_http::render_replicas`), so every panel below reads its scrape.
- `amphora_replica_wave_seconds` adds `part`, three values (`meter::WavePart`). Its name and help, and those of
  `amphora_replica_record_wait_seconds`, `amphora_replica_apply_yields_total` and the eight of the Raft log and its
  copies ("Decision (W47B)"), are still to be agreed with Kiln Metrics. Their labels are closed sets: `reason`
  (`meter::CompactionReason`), `direction` and `outcome`.

Dashboard row **Amphora replicated class**, one panel each, in PromQL (any host's form) and in kiln's own
queries. kiln carries it as a group of a built-in "Stores" dashboard (crates/kiln/src/observe/dashboards.rs) and
in its Grafana overview (deploy/grafana/dashboards/kiln-overview.json):

| panel | PromQL | kiln |
|---|---|---|
| Flush backlog (entries) | `max by (instance, db) (amphora_replica_flush_backlog_entries)` | `max:amphora_replica_flush_backlog_entries{$host} by {host,db}` |
| Flush seconds p50 / p99 | `histogram_quantile(0.5, sum by (le, db) (rate(amphora_replica_flush_seconds_bucket[5m])))` and `histogram_quantile(0.99, sum by (le, db) (rate(amphora_replica_flush_seconds_bucket[5m])))` | `p50:` and `p99:amphora_replica_flush_seconds{$host} by {db}` |
| Commits by quorum, stacked: the held share is the bars' proportion | `sum by (quorum) (rate(amphora_replica_commits_total[5m]))` | `sum:amphora_replica_commits_total{$host} by {quorum}.as_count()` |
| Quorum patience (seconds), the leader's ("The leader's quorum patience") | `max by (instance, db) (amphora_replica_quorum_patience_seconds)` | `max:amphora_replica_quorum_patience_seconds{$host} by {host,db}` |
| Answer gaps refused for the patience, their voter suspected | `sum by (db) (rate(amphora_replica_quorum_patience_refused_total[5m]))` | `sum:amphora_replica_quorum_patience_refused_total{$host} by {db}.as_count()` |
| Proposed batch size (writes) p50 / p99 | `histogram_quantile(0.5, sum by (le, db) (rate(amphora_replica_batch_writes_bucket[5m])))` and `histogram_quantile(0.99, sum by (le, db) (rate(amphora_replica_batch_writes_bucket[5m])))` | `p50:` and `p99:amphora_replica_batch_writes{$host} by {db}` |
| Proposed batches/s | `sum by (db) (rate(amphora_replica_batch_writes_count[5m]))` | `count:amphora_replica_batch_writes{$host} by {db}` |
| A PostgreSQL wave's parts, seconds p50 / p99 | `histogram_quantile(0.5, sum by (le, db, part) (rate(amphora_replica_wave_seconds_bucket[5m])))` and `histogram_quantile(0.99, sum by (le, db, part) (rate(amphora_replica_wave_seconds_bucket[5m])))` | `p50:` and `p99:amphora_replica_wave_seconds{$host} by {db,part}` |
| A peer's record waiting for the owner, seconds p50 / p99 | `histogram_quantile(0.5, sum by (le, db) (rate(amphora_replica_record_wait_seconds_bucket[5m])))` and `histogram_quantile(0.99, sum by (le, db) (rate(amphora_replica_record_wait_seconds_bucket[5m])))` | `p50:` and `p99:amphora_replica_record_wait_seconds{$host} by {db}` |
| Applies stopped for a record, a second | `sum by (db) (rate(amphora_replica_apply_yields_total[5m]))` | `sum:amphora_replica_apply_yields_total{$host} by {db}.as_count()` |
| Raft log filled, the share of its entries and of its bytes | `max by (instance, db) (amphora_replica_raft_log_entries / amphora_replica_raft_log_limit_entries)` and the same of `amphora_replica_raft_log_bytes` | `max:amphora_replica_raft_log_entries{$host} by {host,db}` over its limit's, and the bytes' |
| Raft log stalled (seconds a second), 0 on a healthy group | `max by (instance, db) (rate(amphora_replica_raft_log_stalled_seconds_total[5m]))` | `max:amphora_replica_raft_log_stalled_seconds_total{$host} by {host,db}.as_count()` |
| Compactions by why, and copies of the database by direction and outcome | `sum by (db, reason) (rate(amphora_replica_compactions_total[5m]))` and `sum by (db, direction, outcome) (rate(amphora_replica_snapshots_total[5m]))` | `sum:amphora_replica_compactions_total{$host} by {db,reason}.as_count()` and `sum:amphora_replica_snapshots_total{$host} by {db,direction,outcome}.as_count()` |
| Bytes of copies of the database, a second | `sum by (db, direction) (rate(amphora_replica_snapshot_bytes_total[5m]))` | `sum:amphora_replica_snapshot_bytes_total{$host} by {db,direction}.as_count()` |

Its tests: the counts a host reads, through a held flush and the flushing thread's, and in the persisted class its
own thread's flushes and no held commit (`the_replicated_class_counts_its_backlog_flushes_and_commits`); the buckets
(`flushes_count_in_the_first_bucket_whose_bound_holds_them`); the names here equal to the code's
(`the_replica_metrics_are_the_ones_the_design_names`); the core's count
(`a_leader_counts_each_commit_by_the_quorum_that_made_it_first`, in hyper-raft).

Falsified by: a backlog above 0 once a flush began after the last apply has ended; a held commit counted in a
group of one fate or of the persisted class; an entry counted under both quorums, or under neither.

Not built, and none of it weakens the one-fate guarantee:
- **A whole-site power cut bounded by the promise window,** as a test of its own.

Falsified by:
- an acknowledged write lost after one fate's failure, or after the leader's;
- a held commit counted among members of one fate, or from a suspected member;
- the replicated class granted to a database that can't span its fates, or to a single node;
- a whole-site power cut losing a write older than the promise window;
- a restart finding the machine's WAL ahead of the member's own log;
- held commits answering later than classic ones at p50 on the same members, against "never slower".

### The suspicion feed (2026-11-06)

Kiln goal dcdd872a0ed78f37902b06dd95dd3bf1. Sources and quotes are in docs/research/suspicion-feed.md.

**Decision.** The detector is hyper-liveness, run by the host, and its verdicts reach the held count alone.
- **Which detector.** hyper-liveness, vendored already at 4d72e19b (the "not vendored" above was out of date). It is
  the detector R-8 names ("the owner's node-level detector decides (hyper-liveness), never the group's own
  heartbeats", raft.md §3.7). It keeps one stream per pair of nodes, shared by every group they share, judged by
  NFD-E (Chen, Toueg and Aguilera 2002). Each heartbeat proves a recent flush, so a node whose disk stalls is
  suspected. A stalled member still answers held from memory, so that proof is the one the held count needs; a
  group's own heartbeats would keep counting it (gray failure's "differential observability", Huang et al. 2017).
  No equivalent is written here: one would duplicate a vendored, tested detector.
- **Who runs it.** The host. Amphora carries no records between nodes ("Hosts carry authenticated wire records
  only"), and hyper-liveness's heartbeats ride the host's datagram plane, one detector per node for all its groups.
  The host maps each `Change` to `api::replication::Verdict` and tells every replicated database it shares with that
  member, through `ReplicaHandle::verdict`:
  - `Suspected` or `Stopped` become `Verdict::Suspected`;
  - `Trusted` or `Restarted` become `Verdict::Trusted`;
  - the disk and mode changes concern elections, which Amphora doesn't take from a detector, and aren't told.
- **What it reaches.** The held count alone. Amphora elects on ticks, and there hyper-durable's `Replica::suspect`,
  `trust` and `restarted` are refused once they've taken the held part ("On ticks the replica elects by the owner's
  ticks and takes no detector's word", hyper-durable tests/shell.rs). Relying on a refusal's side effect is
  refused here. Vendor change 0005 adds `Replica::suspect_held` and `trust_held`, the core's `RawNode` calls under
  the shell's unwind boundary. It is additive, and named in vendor/hyper-raft/UPSTREAM.md to offer upstream. Moving
  Amphora's elections to suspicion, as Focal's bus does, is another change, and not this one.
- **Its refusals.** A verdict of this member, or of a node the configuration doesn't name, is refused, typed
  (`Refusal::Invalid`): the core would keep nothing of it, and a dropped verdict would be silent. A full queue is
  `Refusal::Full`, a passed deadline `Refusal::Timeout`, an ended owner `Refusal::Fenced`. The verdict takes one
  slot of the owner's bounded queue (`COMMANDS`), charged its size. The core's set is bounded by the members limit
  (`Error::Capacity`).
- **A reopened owner** trusts every member until its host tells it again. That is safe: every held quorum spans the
  fates asked whether or not anyone is suspected, and the leader counts only its disk. The host restates what its
  detector believes to a database it opens, as Focal's owner does for a reopened replica.

**Its test** (`a_member_the_detector_suspects_isnt_counted_in_a_held_quorum_until_trusted`):
- three voters of three fates, two to span;
- the followers' durable answers held back by the relay, their held answers let through;
- with both followers suspected, a write at the leader isn't answered, though both followers said they hold it;
- trusting one, the write is answered by a held quorum (the leader's disk and that member's memory);
- with both suspected again, the next write is answered only once the durable answers are let through: the classic
  quorum.
It was red with the verdict taken and not given to the core.

**A verdict told while following stays in force once leading**
(`a_verdict_told_while_following_stays_in_force_once_leading`, asked by amphora-seam-owner at 15097f9). A member is
suspected at a follower, and the lead is then handed to that follower. The old leader is cut off, and the suspected
member's durable answers are held back while its held ones pass. A write at the new leader isn't answered: its own
disk and a suspected member's memory are no held quorum. Once the durable answers pass, the classic quorum answers it.
As the control, the member is trusted and its durable answers are held back again, and the next write is answered on
the held quorum. The core keeps its suspected set across `reset` and `become_leader` (hyper-raft, core step R-8).

Falsified by:
- a held commit counted from a member the host's detector suspects, including one suspected before this member led;
- a verdict accepted and dropped: one of a non-member answered `Ok`, or one taken and not reaching the core;
- a verdict changing an election.

### Fates and durability checked, and a follower's answer (2026-11-06)

Kiln goal db9c7620ad5e8df0a91eb2379ae77cb9: the two remaining items above, "the answer moving to the leader" (item 6)
and "fates checked across members".

**1. The owner's identity names its durability.** Every process that opens a member's database meets one owner:
either it is the owner (in this process), or it reaches the owner over the local transport
(docs/design/local-owner-transport.md: "Authenticated identity includes the complete replication reopening
configuration; an explicitly configured attachment must match it"). The durability is part of that reopening
configuration, and until now the identity left it out:
- An in-process open compared it (`acknowledged == durability`), but in the fates' given order. The same fates in
  another order were refused.
- An attachment over the transport compared only the log path and the configuration. A process stating the
  replicated class was attached to a persisted owner, or to one with other fates.
- A process that stated no replica restarted the member persisted when it took the owner's place
  (`remote::attach`: "a client that stated none reopens persisted"), silently changing a replicated member's class.

The change:
- `Identity` gains `durability: Option<Durability>`, appended: `Some` for a replicated owner, `None` for a standalone
  one.
- Both checks compare the class canonically (fates by member). A difference is refused, typed: `Refusal::Invalid`,
  "replica ownership", naming the durability.
- A process that stated no replica restarts with the durability the owner named.

**The wire change bumps the protocol version to 4** (local-owner-transport.md, "Versions"). postcard isn't
self-describing: a struct is its fields in order, with no lengths or names on the wire, so a decoder can't tell a
missing trailing field from a short frame, and `#[serde(default)]` fills nothing on decode. An identity with the field
is a different record, so owner and client change version together across a drain, and a peer of version 3 is refused
at the greeting, before any identity is read. The field carries no `serde(default)`: it would never apply.

**Across nodes**, each member's owner states its own class, and its leader counts held answers by the leader's own
map of fates. What one node states isn't checked against another's here: the raft wire is hyper-raft's, carried by
the host, and the configuration both come from is the host's. A member that states the persisted class answers
nothing held, so that disagreement only loses speed. Fates that disagree across nodes would let a leader count a held
quorum within one real fate. Closing that needs the class stated once for the group: in its log at bootstrap, each
member refusing an entry that states another. Decided in "The class stated once per group" below.

**2. A write made at a follower is answered on the leader's commit.** Today a follower answers when it applies the
write, and hyper-durable applies at a follower only what its own log holds durably (item 6). Under the replicated
class, the write is acknowledged by the group's commit, held or classic, not by the proposer's disk. The follower
learns that commit from its leader. So, in the replicated class:
- a follower answers once the commit it has heard covers its entry, and its log holds that entry. It doesn't wait
  for its own log write or its apply.
- The answer's result is the apply's, decided from the log. The machine applies a prepared write only if the
  database's point before it is the write's base (`Machine::apply`, "the database advanced since preparation"), and
  every entry moves that point. So the write succeeds exactly when the entry before it in the log is its base:
  `(index - 1, term(index - 1)) == (base_index, base_term)`.
- The owner keeps the write pending until it applies, as now, so no later preparation can use the base before the
  write is in it. When it applies, its result must agree with the answer given; if it doesn't, the owner fences
  (an invariant broken, never a silent difference).
- Neither a new term nor the caller's deadline ends that pending write: it is committed, so it applies in whatever
  term follows, and its apply is still checked against its answer. A follower whose applied point passes the write
  with no apply answered (an image installed over it) drops it then: nothing is left to check, and nothing waits
  on it. A proposed write that is not yet answered is ended by a new term as before (`UnknownOutcome`).
- Why the verdict is final (the sources). A follower commits only through what its leader says is committed and its
  own log matches (hyper-raft `RaftLog::commit_to`, through `maybe_append`; `maybe_commit` at a leader counts only
  an entry of its own term), and two logs that hold an entry of one index and term are identical up to it (Log
  Matching, [raft.pdf](https://raft.github.io/raft.pdf) Figure 3 and section 5.3). A committed entry is in the log of
  every later leader (Leader Completeness, section 5.4), so neither the write nor the entry before it is ever
  replaced, and `term(index - 1)` read at the commit is the one its apply meets. Every committed entry moves the
  machine's point: a write through `Machine::apply`, a change through `apply_change`, both by `advance`, and an
  image through `install` (crates/amphora/src/replication.rs). So the point before the write's apply is
  `(index - 1, term(index - 1))`, and `replication::verdict` decides from it what `Machine::apply`'s base fence
  (`on_base`) will.
- A later call at the follower crosses a ReadIndex barrier, which waits for the follower's apply. A caller therefore
  reads its own write wherever it reads next.
- The leader is unchanged: it already answers on the commit (R-6, `apply_unpersisted`). The persisted class is
  unchanged: its answer waits for the proposer's own flush.

**Tests:**
- An owner stating the replicated class refuses an attachment stating persisted, or other fates. One stating the
  same fates in another order is taken. One stating nothing takes the owner's class. The test was red with the
  identity naming no durability (`an_attachment_whose_durability_differs_from_its_owners_is_refused`, T-T1.8.C1).
- In the replicated class, a write made at a follower is answered while that follower's own write of it is held.
  The test holds the flushes of the follower's log device once its write is in the leader's log. Held any sooner,
  the follower sends nothing: hyper-durable keeps a member's messages back while a write of its own is out. A
  write at the leader, prepared on the same base, makes one of the two refused; the follower's apply must agree
  with its answer. The test was red with the follower answering at its apply: unanswered until the hold's hang
  guard (120 s) failed the follower's log.
- The identity read across versions: version 3's reader would take a version-4 identity without its durability,
  silently, which is why the version moved; today's refuses version 3's shorter frame
  (`the_identitys_durability_is_a_new_version`).
- The answered write kept across a term change until it applies (`a_follower_keeps_its_answered_write_across_a_term_change_until_it_applies`),
  red when a new term dropped it.
- A follower cut after answering and before its own log flushed loses nothing acknowledged
  (`a_follower_cut_after_answering_on_the_commit_loses_nothing_acknowledged`, AC-T1.8.5).
- An apply that differs from the answer fences (`an_apply_that_differs_from_the_answer_on_the_commit_fences`). The
  displacement arm f8d1738 had for an answered write is removed: `Output::displaced` carries only what the fast track
  proposed, which Amphora doesn't run, and an answered write is committed besides.

Falsified by:
- an attachment taken whose durability differs from its owner's;
- a member reopened in another class than its owner's;
- an older or newer peer's identity misread rather than refused;
- a follower's answer that differs from its write's apply;
- a follower answering before the group committed its write;
- a later read at that follower missing the write.

### The class from `amphora start` (W36A, 2026-12-15)

`amphora start --peers ...` opened every group persisted: `cli_start` stated `Durability::Persisted` whatever was
asked, so no 3-process cluster, PostgreSQL 19 or native, ever ran the replicated class, though `open_records` and
`PgRuntime::open_replicated` both take one.

Decision:
- `--durability persisted|replicated`, persisted when omitted. `--fates NODE=FATE,...` names every member's fate, and
  `--spanning N` the fates a write's holders span, 2 when omitted (item 1 above: "at least 2"). A member opens every
  group it serves, `state.db` and `postgres.db`, in that one class: `amphora start --data D --peers
  1@h1:7001,2@h2:7001,3@h3:7001 --node 1 --pg h1:5432 --durability replicated --fates 1=a,2=b,3=c`.
- The flags are checked where they enter, by the open's own check (`validate_durability`) on the replica
  configuration the open uses (`replica_config`, shared by both groups' opens), before any file in the data folder
  is opened. Each refusal is typed (`ClassRefused`) and leaves the folder as it was, byte for byte: the class without
  `--peers` (a single node never has it) or without `--fates`; `--fates` or `--spanning` with persisted; a fate
  malformed, empty, too long or stated twice; `--spanning` under 2; and what `validate_durability` refuses, such as
  every voter in one fate, a voter with no fate, or a fate for a node that isn't a member.
- A fate is a label of 1 to 8 bytes of ASCII letters, digits, `-` or `_`, stored as its bytes, big-endian, in the
  `u64` `Fates::of` keeps. That is one to one, so members given the same labels state the same fates in any order,
  and a label added for a joiner never renumbers a sitting member's fate, which "The class stated once per group"
  (below) refuses.

Evidence (W36A, 2026-12-15 03:29-03:40Z, M5 Max, release `amphora` built from this change, sha256 `5572fe1b`; load
average 3.3 to 5.4, above the bar of 2, so these are a loaded host's numbers; logs in
`~/.astack/amphora/logging/metrics/w36a_3node_pg_replicated/`):
- A 3-process cluster started `--durability replicated --fates 1=a,2=b,3=c --pg ...` took 300 rows over stock
  PostgreSQL 19 `psql`; its leader was killed with SIGKILL, a follower led 0.73 s later with all 300, took 300 more,
  and the killed member restarted on its folder and caught up: every member returned 600 rows, none lost.
- Stock PostgreSQL 19 `pgbench -M prepared` over TCP on the leader (`pg_is_in_recovery()` false), scale 1, 5 s a
  cell, three rounds alternating the classes, a fresh cluster each round, the balances and history checked after each
  (6 of 6 matched). Median transactions a second, persisted then replicated: `tpcb_like` 88 / 66 at 1 client, 335 / 718
  at 8, 1,281 / 2,251 at 32, 2,310 / 4,968 at 64; `simple_update` 91 / 68, 353 / 698, 1,294 / 2,698, 2,403 / 4,914;
  `select_only` 70,575 / 69,016 at 1 and 212,438 / 204,885 at 32. At 64 clients `tpcb_like`'s p99 fell from 52 to
  28 ms; at 1 client its p50 rose from 11.3 to 15.6 ms.
- Every member's flushes traced (W16D's interposer): at 1 client each member made one raft-log `F_FULLFSYNC` a
  transaction under either class, and at 32 clients about 70 a second under either, the replicated class fitting
  twice the transactions into each. The commit wasn't what waited: the next one was, until its leader's own flush
  ended ("Decision (W37A)", which releases it at the commit).

Falsified by:
- a group that `amphora start` opens in a class its flags don't state;
- a refused class that creates or changes a file in the data folder;
- two members given the same labels, listed in different orders, stating different fates.

## The leader's quorum patience (2026-11-06)

Kiln goal 6b112f14729c899e826452260ca618c1, step 2, decided on step 1's record of the owners'
stalls (`docs/research/owner-stalls.md`, a measurement's record, where the falsifier's runs go
too). Every number quoted here from a run is in that record;
`database::replicated::tests::the_decisions_numbers_are_step_ones_or_its_own` holds it.

### What the record shows

A leader checks, every election timeout of 20 ticks of 10 ms, whether a quorum answered it since
its last check, and a follower answers only after its write. On adacachy under load (the runs whose
load medians were 49.9, 52.3 and 40.3), each member was stepped down by its own quorum check 63 to
113 times in a run of 1,800 s, the group moved through 473 to 655 terms in a run, and 241, 223 and
188 writes were refused beside 6,464, 3,824 and 8,990 acknowledged. On jupiter the same check
stepped members down 7 to 34 times a run. Raft's timing requirement, broadcast time well under the
election timeout (Ongaro's thesis §3.4), fails on these hosts on the followers' side:
- a log write's p99 from submission to durable was 474.688 to 2571.589 ms in the loaded runs,
  against a window of 200 ms, and its maximum 22200.560 ms;
- one follower's answers reached 201.524 ms at p99 (loaded run 2, member 1's answers from 2), and
  each follower's answers came more than 200 ms apart 84 to 170 times in a loaded run (13 to 174
  on jupiter);
- the followers' owners stalled, not only their disks: a step gap reached 9477.636 ms (loaded run
  2, member 3).

The record's answer gaps are on the clock and carry the leader's own stalls: in loaded run 1,
member 1's tick gap reached 4075.419 ms and its followers' answer gaps 4138.317 and 4139.250 ms. A
leader's own stall counts one tick (no catch-up, "The owner's time" above) and never deposes it, so
those gaps overstate what its check judges.

### The options

- **Fixed ticks**, Raft's and etcd's stance for the leader's check (thesis §6.2). The record is its
  cost: a sound leader deposed whenever both followers' answers outlast a window, each step-down
  answering the proposals in flight UnknownOutcome. A longer election timeout instead would slow
  the replacement of a dead leader too, which AC-T1.8.4 bounds (failover p99 at most 1000 ms) and
  which the followers' timers decide; the check is the leader's alone. Not kept.
- **Heartbeat answers that leave ahead of a follower's writes**, etcd's asynchronous storage writes
  (`Config.AsyncStorageWrites`, etcd-io/raft). It changes hyper-durable's rule that a member answers
  only after its write: a change to hyper-raft upstream, not Amphora's. It covers only the write,
  and the record shows the followers' owners stalling themselves, which silences every answer in any
  order. It also takes from the leader's check the one thing a follower's disk tells it: a follower
  whose disk hangs keeps the check satisfied without bound, gray failure's pattern of a component
  that looks healthy to its detector while it fails its work (Huang et al., HotOS 2017), in a
  setting where disks fail slow in production for seconds and longer (Gunawi et al., FAST 2018).
  Not taken.
- **A quorum patience the leader derives from its voters' answers** (hyper-raft's
  `Raft::set_quorum_patience`, its `docs/raft.md` §3.6, as focal derives it). Taken.

### The rule

The check is a liveness device only (thesis §6.2): reads are ReadIndex reads a quorum confirms, no
read is answered by a lease, and a leader commits nothing without a quorum. hyper-raft has no lease
read: its reads wait for a round of a quorum's answers ("No clock is trusted", `read.rs`), and a
leader answers one alone only where it is the one voter (`Raft::serve_read`; its tests
`reads_asked_together_leave_in_one_round_and_one_answer_confirms_them` and
`a_leader_the_newest_configuration_leaves_out_answers_no_read_alone`). The owner takes every call
through that read (`Actor::receive`, `Replica::read`), and
`a_leader_cut_off_from_its_followers_steps_down_within_its_patience` asks a read of a patient
leader cut off from its followers and finds it unanswered until the leader steps down. A later check deposes
no sound leader; it costs the time a leader cut off from its followers takes to learn it. The
followers' side is unchanged: each still campaigns after its own election timeout without its
leader, so a dead leader is replaced as fast as before.
- **Measured**: each other voter's answer gaps as the leader sees them, in the leader's own ticks:
  the ticks between two messages of that voter in a term the owner leads, the first counted from
  the tick it began to lead. In ticks, so the leader's own stalls are not counted.
- **Window**: two of the voter's own generations. A voter's tail is the longest gap it ended in
  the current generation or the one before; a generation lasts as long as the voter went between
  its last two gaps past the election timeout, its first counted from the tick the leader began to
  measure it, so a gap is believed for one to two of its own recurrences: through each while its
  stalls recur, and it lapses once they stop. The window was a fixed one first, measured once on
  one host: a picked number by Ada's word (2026-11-21; "Decision (lane constants): generations
  learned where they run").
- **Quantile**: the window's maximum. A leader patient for less than the longest gap it measured is
  deposed by the gaps above its quantile; the window bounds how long one gap is believed.
- **Quorum**: the k-th smallest of the other voters' tails, k being half the voters rounded down
  (focal's `quorum_tail`): a check needs k of them, and the ones that answer first suffice. Of two
  followers, the smaller tail. In a joint configuration the check needs a majority of each set, so
  the patience is the larger of the two sets' tails, each over its own voters, and a voter of
  either set is measured. The sets are the ones the core's check counts: the newest configuration
  its log states, applied or not (`raft.configuration()`, its tracker's; "Membership"), never the
  applied one, which lags while a change is in the log, so the patience would measure voters the
  check doesn't count. A sender is checked against the same configuration. Agreed by
  amphora-seam-owner at the line's merge (t1/replicated-line). Tested driven, a group held joint:
  `a_leader_in_a_joint_configuration_keeps_its_lead_through_the_late_halfs_tail`.
- **Patience**: that tail less the election timeout, never below zero. A leader whose check is due
  after as many ticks as the gap is never deposed by a silence that long wherever it falls, since
  its check counts every answer since the last (`docs/raft.md` §3.6).
- **Gone, not slow**: a gap over which the host's detector suspected the voter (`Verdict::Suspected`,
  told to the owner) is refused, typed (`Suspected`, naming the gap), logged (`amphora.replica`,
  event `quorum_patience_refused`) and not learned, the write slot's rule. No number bounds a gap:
  the ceiling first taken here, the largest quorum tail of step 1's record, was measured once on
  one host, a picked number by Ada's word (2026-11-21). The patience is never clamped.
- **A cut-off leader's cost**: it steps down at the first check that finds no answer in its
  window, within the election timeout and the patience in force of the first check after the cut:
  the longest gap its window believes, and at most twice that after the cut, against 40 ticks
  (400 ms) at fixed ticks, and only while its window holds gaps that long. Its
  proposals in flight answer UnknownOutcome then, as they do now.
- **A member's own patience** (`Raft::set_patience`) stays zero: its own stalls already count one
  tick, so they never run its election timer, and a patience for its leader's stalls would delay
  replacing a dead leader.
- **The flush stays where it is.** The default Persisted owner still flushes its log inline, on
  the owner thread. The patience covers a voter's answer gaps whatever holds them,
  its owner's blocked steps among them (step gaps reached 9477.636 ms on adacachy and 7206.711 ms
  on jupiter). Moving the flush off the owner thread is t1/fast-ack's Flushing driver, the one flush
  driver: it would shorten the gaps this window measures and change nothing in this rule.
- **Where it lives**: under "The owner's time", it reads no time at all, only the owner's ticks,
  one per `TICK` of `at` with no catch-up, so the Driven shell reproduces a stall by holding answers
  while it moves the leader's clock, and production runs the same step. It changes two of the
  owner's functions: `Actor::run_step` sets the patience before each tick, and `Actor::step` counts
  a voter's message in the term the owner leads. The measure is a pure core
  (`database::patience`).
- **Metrics**, in base units, agreed with Kiln Metrics under the key
  `amphora-class-metrics/names/v1-disk-stalls` (through amphora-class-metrics), on its condition
  that their help lines define them:
  - `amphora_replica_quorum_patience_seconds`, a gauge: "The ticks this replica, while it leads,
    waits beyond its election timeout before its quorum check, in seconds; zero while it follows
    or has measured no answer gap.";
  - `amphora_replica_quorum_patience_refused_total`, a counter: "Answer gaps a leading replica
    refused to learn for its quorum patience, because the host's detector suspected the voter
    meanwhile." (until 2026-11-21: "because they passed its ceiling")
  No labels from Amphora (it may add only small closed sets); kiln adds its own. They are in the
  replica meter (`meter::REPLICA_METRICS`, read through `ReplicaHandle::counters`, Amphora goal
  867fa589): the owner sets the gauge where it sets the patience, the patience in ticks of `TICK`
  while it leads and zero while it follows, and counts a gap refused for its suspected voter where
  `heard` refuses it; the event above stays beside the count. A gap refused because the leader
  measures as many voters as it can (`Unmeasured::Full`) is the event alone, outside the
  counter's help line. Tested by `the_quorum_patience_and_its_refusals_are_counted_for_the_host`.

`replicated.rs` is Codex's. Codex's agent has ended, and its role is held by amphora-seam-owner
(kiln agent 01a1b152d389767493f79adff5245f64, on Ada's word), whose agreement stands for Codex's.
This decision was sent to it under the keys amphora-disk-stalls-quorum-patience-decision-20261106,
amphora-disk-stalls-decision-split-20261106 and amphora-disk-stalls-decision-dcf884c-20261106. It
agreed (2026-11-06) with six changes, made here: a joint configuration's two sets, the read path
cited, no clamp at the ceiling, the metrics in base units agreed with Kiln Metrics, the falsifier
run before the goal closes, and the inline flush noted as fast-ack's. Its reasons: the check is
liveness only and the followers' timers are unchanged; the options are weighed on the record; k
other tails make a majority with the leader; the measure reads no clock; the window and the
ceiling bound it; a gap past the ceiling is refused, never clamped.

Evidence: step 1's record (`docs/research/owner-stalls.md`); Raft's timing requirement and its
check of the quorum (Ongaro's dissertation §3.4 and §6.2, https://raft.github.io/raft.pdf; Ongaro
and Ousterhout, USENIX ATC 2014, §5.6); hyper-raft's quorum patience, its rule and its tests
(`docs/raft.md` §3.6 at the vendored revision, `crates/hyper-raft/src/tests.rs`); focal's
derivation (`crates/focal-node/src/pace.rs`, `quorum_tail` and `quorum_ticks`); etcd's
asynchronous storage writes (etcd-io/raft, `Config.AsyncStorageWrites`); gray failure (Huang et
al., "Gray Failure: The Achilles' Heel of Cloud-Scale Systems", HotOS 2017); fail-slow disks in
production (Gunawi et al., "Fail-Slow at Scale", FAST 2018).

Falsified by:
- a leader whose followers' answers are held as long as a gap it measured that steps down
  (`a_leader_whose_followers_answer_as_late_as_it_measured_keeps_its_lead`);
- a leader cut off from every follower that still leads past the election timeout and the patience
  in force after the first check following the cut
  (`a_leader_cut_off_from_its_followers_steps_down_within_its_patience`);
- a read answered or an entry committed by a leader without a quorum;
- step 1's measurement re-run with the patience in force, on loaded adacachy or a Mac Studio under
  the same load, in which a member's quorum-check step-downs in a run are not fewer than the fewest
  at fixed ticks (63): then the step-downs are not the followers' tails this patience covers. Its
  runs are recorded beside step 1's in `docs/research/owner-stalls.md`.

## The application floor, replicated (proposed 2026-11-01; a to d decided and agreed 2026-11-06)

Built on t1/floor (kiln plan 01a1b1d7b7fe7497afcf0d665327364a, steps 1 to 5); its metrics, events and T-T1.8.A6 are
step 6, still to come. Kiln goal d8362e1ea15980ce84da0b168a93bc8a: Codex asked Amphora to own this seam. amphora-seam-owner,
which holds Codex's role on Ada's word, agreed the contract on 2026-11-06 subject to three changes, written in below:
attestations bound to a member's join, the membership guard's place and its typed refusal, and the tests and metrics.
Its standing constraint holds throughout: agreement proven by the members and the log, never a caller's integer or a
Ready answer, one SDK seam, no second controller. Source notes: docs/research/application-floor.md.

**Today.** Kiln's U05 patch gives the standalone owner an application floor.
- `for_application(name, version)` binds a handle's claim.
- `writer_floor` raises the floor in the original local writer, monotonically, and returns a `WriterBoundary` once the
  raise is durable.
- `application::check` refuses, inside every application transaction, a claim older than the floor.

Replicated mode refuses any database with a floor installed (`require_replication`). No member has proven what it runs,
so a floor there would only be one member's word.

**What the replicated floor promises:**
1. No application writer older than the floor commits a write, on any member, at any index after the floor's.
2. The floor is raised only when every member of the configuration in force at the raise's index (voters and learners)
   has attested that its application runs the floor's version.
3. The floor never falls.
4. It all happens in the existing replicated owner: no second controller, no new entry type, no wire change.

**Joins.** hyper-raft's configuration (`ConfState`: voters, learners, voters_outgoing, learners_next, auto_leave)
carries no index at which a member joined. Amphora's machine records one: `apply_change` writes
`__amphora_members(member, joined)` in the same WAL transaction as the configuration marker it already writes. A member
that the change names in any of the configuration's four sets, and that has no row, gets `joined` = the change's index.
A member with a row that the change leaves in none of them loses it in that same transaction. Promotion and demotion
keep it. Marker J writes a row at 0 for every member then present; before J no member has a row, and every member
joined at 0. The rows, not the member's own configuration before the change, decide who joins: a member to be added
opens with the configuration it is to have, so its own "before" already names it, and comparing against that would
leave it without the row every other member writes (found by T-T1.8.A5's added-after-J case). The rows and the
configuration after the change are the same on every member at the same index, so every member holds the same rows; a
snapshot carries them as rows of its image. A change whose entry another lead replaces never applies, so it writes
nothing.

**Attestation.**
- When a member's application binds its handle (`for_application(name, highest)`), its owner proposes a resolved
  transaction writing that member's row in a reserved table, `__amphora_attestations(member, joined, application,
  highest)`, keyed by member and the join it holds in its own applied state. It does this after applying up to the
  commit index it learned at start, so it binds against the floor and its join as committed.
- A proof counts a member's attestation only when its `joined` is the member's current join. A row from an earlier
  join never vouches, so no row is ever deleted to keep a proof honest, and none blocks a member's return: a member
  removed and added again joins at a new index and attests again.
- Public SQL can't name an `__amphora_*` table (`sql::validate_reserved_sql`), so only this path writes the rows.
- Under Raft's crash-fault model, a member runs Amphora's own code, which writes only its own row.
- `step` gains one check: a forwarded proposal whose entries' contexts name a member other than the authenticated sender
  is refused, typed, and applies nowhere. That keeps a mis-addressed record from being taken for another member's,
  attestation and answer alike. One hop is enough because nothing re-forwards a proposal: a member that receives a
  forward it can't lead refuses it, and the receiver re-forwarding it was rejected (t1/election-flake, "A forward that
  meets an election"). So a forward's authenticated sender is always its origin.

**Raising the floor.** `raise_floor(application, version, until) -> WriterBoundary` on the replicated `Database`.
- The owner prepares one session. At its base, it reads the configuration in force, every member's attestation and
  the floor.
- A raise to the floor in force or below answers the floor in force at once, writing nothing: the floor never
  falls, and a caller asking for an older contract (kiln's `writer_boundary(required)`) is served by the newer one in
  force. A raise for another application than the floor's is refused.
- Above the floor, it writes the new floor only if every member, voter or learner, has an attestation for the
  application at or above the version, under its current join.
- Otherwise it refuses, typed, naming the members short of the version, a learner that has not attested among them.
- The stale-base rule makes the proof hold at apply. The entry applies only if nothing committed after the base the
  session read. Configuration changes are included: `apply_change` advances the point too.
- The answer comes once the entry has applied on the proposing member, like any replicated write. The `WriterBoundary`
  it returns rests on that apply.

This closes the race CockroachDB's automatic finalization leaves as future work, a node with an old binary joining just
before the bump. Here the proof and the bump are one transaction, which can't apply past a configuration change it
didn't see.

**Writers.**
- In replicated mode, every application session's preparation runs `application::check` with its handle's claim,
  against the floor at its base. This replaces `require_replication`'s blanket refusal.
- A claim below the floor is refused before proposal.
- A session prepared before a raise that commits first is refused at apply, by the stale-base rule.
- The claim needs no field in the entry, and every member decides alike.

**Membership.** A configuration change is a hyper-raft entry. The machine can't refuse one (`apply_change` fails only
fatally), and a configuration is in force from its append, not its commit (raft.pdf p. 11). So the owner guards
changes before proposing them.
- It adds a voter, or promotes a learner, only when that member's attestation under its current join is at or above the
  floor and the owner's tail is quiescent: its applied index is its last log index. A tail that isn't is answered at
  once, `Unavailable`, naming both indexes; the guard never waits.
- With a quiescent tail, every raise is wholly before the change, and the guard reads its floor, or wholly after it,
  and its proof reads the new configuration.
- A new member joins as a learner (raft.pdf section 6), catches up, attests, and is then promoted.
- A learner without an attestation at a version blocks raises to that version until it attests or is removed.
- Removing a member needs nothing more: its join row goes with the change's apply, and its attestation, keyed by that
  join, never vouches again. There is no window between a change and a cleanup for a crash to fall into.
- Safety doesn't rest on this guard. A member whose application is older than the floor has every write refused by
  `check`. The guard keeps such a member from becoming a voter.

**Start.**
- A member's application handle binds only after its owner has applied up to the commit index it learned at start.
- If the committed floor for its application is above its highest, binding fails closed, with a typed refusal naming
  both. CockroachDB's node exits the same way on a persisted version its binary can't support.
- Snapshots carry the floor and the attestations as rows of the image, beside the configuration (raft.pdf p. 12). A
  member installed from one holds the same proof.

**The seam.** The replicated `Database` gains:
- `raise_floor(application, version, until) -> WriterBoundary`;
- `floor_status(until)`: the floor and each member's role and attested highest, read without a claim so an
  application below the floor can see it and stand down. A replica answers what its owner published at its last
  applied index, at once; a standalone database reads its floor on a reader by `until` and names no members, being no
  group. The same call in both modes (CLAUDE.md section 8).

Attestation is the owner's own act when a handle binds, so it has no call of its own. The standalone `writer_floor`
stays as it is, the same proof over one member. New rows ride in resolved pages, and the origin check reads context
bytes that already exist, so no wire format changes.

**The owner's own sessions last their role's raft timing (2026-11-11).** A floor session and the seed's internal
attempt each had a picked 60 s lease. Each now takes its role's timing, read from the core when it is made
(`Actor::own_session_lease`; amphora-seam-owner-2, amphora-owner-t1-constants-floor-session-20261111). On a leader
that is two quorum checks, 2 × (election_tick + quorum_patience) ticks. The check runs on its own counter and clears
the answers' marks only when it runs, so a stall that begins just after an answer passes the next check and steps
the leader down at the one after (hyper-raft's raft.rs, `quorum_due`, `tick_heartbeat`, `MsgCheckQuorum`). On a
follower it is its election bound and its stall patience, (2 × election_tick + patience) ticks: it campaigns within
a randomized timeout below twice election_tick, plus its patience (`tick_election`). Past either, the session's role
has moved on, and it can't apply there. A live-quorum leader's session can still reach its lease, behind a slow flush
or a ReadIndex backlog. It then ends unapplied: safe, since the stale-base rule refuses a late apply and the keeper
makes it again. That is the falsifier's case, so each such end is counted and logged, as Kiln Metrics agreed them
(amphora-constants/names/v1): the counter `amphora_replica_own_sessions_expired_total` (no labels, one per replica
owner), and the event `replica.own_session_expired` at info on target `amphora.replica`, with its term and the
running count as fields. `amphora.replica` carries no spans, so kiln's observe can take it at INFO.

| panel | PromQL | kiln |
|---|---|---|
| Own sessions expired (patience too short), bars, beside quorum patience | `sum by (db) (increase(amphora_replica_own_sessions_expired_total[15m]))` | `sum:amphora_replica_own_sessions_expired_total{$host} by {db}.as_count()` |

Its monitor warns on any increase in 15 minutes: each one is a falsifier. The re-request period of a failed seed transfer is the election
timeout read from the core, where it was a bare 20 ticks. `an_owners_session_lasts_its_roles_raft_timing`: a
follower's and a leader's sessions take their role's lease (red at 490ea83: "left: 60s, right: 400ms"), and a
stalled leader's ends within its lease. Falsified by a floor or seed session that would have applied ending
unapplied again and again under a loaded but live quorum: many `replica.own_session_expired` events in one term mean the
patience is too short, and the fix belongs there.

**Decided (2026-11-06), a to d.** Codex's agent ended before it answered, so Amphora's membership-floor agent
decided them from the sources below and the code, and amphora-seam-owner agreed each (its record:
codex-notices/OWNER.md, section 7).
- a) **Crash-fault trust, no signatures.** The authenticated origin, bound by `step`'s sender check and the new
  context check, is enough. Raft promises safety only under non-Byzantine conditions, and Amphora's replication
  already trusts each leader with every entry's resolved pages and every snapshot's image: a member able to lie
  could write any row, a floor and attestations included, so a signature on an attestation would guard nothing that
  member could not already write. A proof that verifies from a snapshot alone needs a Byzantine model for the whole
  log, not for one table. The origin check is a single hop because nothing re-forwards (Attestation, above).
  Falsified by: a deployment that must hold the floor against a member running modified code, which needs Byzantine
  replication first; or a forward applied whose context names a member other than its sender.
- b) **Learners count, and so does every member of a joint configuration.** The members a raise's proof covers are
  all of the configuration applied at its base: `voters`, `learners`, `voters_outgoing` and `learners_next`, the
  set `step` takes records from. A learner applies every entry and forwards writes, and is a promotion away from
  voting; etcd and CockroachDB call a cluster upgraded only once every member runs the version. A raise is a session,
  and its proof reads the configuration at its base: a joint one is refused `Unavailable` ("the group is leaving a
  joint configuration") before it proposes. A change appended but not applied at its base is not visible there; a
  raise beside it applies only if no change applied between its base and its index, since the stale-base rule
  refuses it otherwise, so it is never applied while a member it did not prove belongs to the configuration
  (T-T1.8.A2). `writer_floor` answers that refusal as it is, `Serialization`, like any write whose base moved, to be asked
  again; a raise whose entry another lead replaces stays `UnknownOutcome`. A learner that has not attested blocks a
  raise, and the refusal names it. Falsified by: a floor applied while a learner of the configuration at its index had
  no attestation at its version under its current join.
- c) **One `u32`, the highest version the binary runs.** It is the claim U05's standalone floor already carries
  (`Application::version: u32`). The floor is a lower bound on writers and only rises, so the lowest version a binary
  runs is never asked: a rollback below the floor is refused by design, as CockroachDB refuses downgrades once its
  version is bumped. An application that can't run on a floor as old as the one committed reads `floor_status` at
  bind and refuses itself; that is the application's compatibility, not the floor's promise. A lowest version is added
  when an application declares one, as a start check beside the attestation that doesn't change it; today it would be
  speculative (CLAUDE.md section 13). Falsified by: a promise that needs a ceiling on writers (no writer newer than N),
  which a range would carry and this does not.
- d) **The proof replaces `require_replication` in replicated mode, and fail-closed stays.** In replicated mode,
  `application::check` runs in every preparation against the floor at its base, in place of the blanket refusal.
  Still refused, `Fenced`: a handle with no claim on a database with a floor, a claim for another application, and a
  claim below the floor; a raise without proof is refused typed, naming the members short. The bind of a member whose
  highest is below the committed floor fails closed at once, `Invalid` ("application floor": "this binary runs up to
  3; the group's floor is 4"), with no wait and nothing proposed: a binary can't raise its highest by waiting, so the
  host must replace the binary. The owner publishes the floor in force at each applied index it refreshes, and the
  bind reads that; a bind racing a raise not yet applied there passes, and its writes are then `Fenced` at
  preparation, so nothing below the floor applies either way. A floor this group's members didn't prove never enters replicated
  mode: one held where joins aren't tracked (a standalone owner's `writer_floor`) is refused `Fenced` at open, at the
  seed and at an image's install, "a floor not proven by this group's members; raise it again once joins are tracked".
  A raise to the floor in force or below answers that floor at once, proving and writing nothing (promise 3; a caller
  asking for an older contract is served by the newer one, as kiln's `writer_boundary` asks). A read is checked against
  the floor as a write is, standalone and replicated alike. The remote owner's takeover stays refused by `writer_floor`
  ("original non-restoring owner required"), which this proof does not cover (U05: "Replication and remote-owner takeover need
  their own application-floor proof"); `require_replication`, the blanket refusal, is gone.
  Falsified by: a replicated write applied with a claim below the floor in force at its index.

**How it composes with membership changes (t1/membership-fixes, 065fdb3 and 49bf342).** One owner, one slot for a
change (`Changing`), one guard:
- `ReplicaHandle::change` admits a change at its ReadIndex barrier in `member_change`, which already refuses a change
  while another is pending or the configuration is joint. The floor's guard goes there, beside `admits_joiner`, in the
  same admission: `Promote` needs the learner's attestation of the floor's application under its current join at or
  above the floor, read on a quiescent tail (the applied index is the last), so what it reads is the state at the
  change's index. A tail still to apply is refused at once, `Unavailable` ("the log runs to L and A is applied"); a
  learner with no such attestation, `Unavailable` (it may yet attest), naming the learner and the floor; one attested
  below it, `Invalid` ("application floor": "learner 4 runs kiln.host-store up to 6; the group's floor is 7"), since
  waiting can't raise a binary's highest. A group with no floor promotes as before. `AddLearner` needs no attestation, only the snapshot ceiling `admits_joiner` already checks: a
  learner joins, catches up, binds and attests. `Demote` and `Remove` need none.
- `ReplicaHandle::transfer` hands the lead only to a voter, and every voter passed the guard or a raise's proof, so a
  transfer needs no check of its own. The leader is demoted or removed only after it has handed its lead on.
- `raise_floor` is a replicated write in the write slot (`Pending`), never the change slot. Beside a change, it holds
  by its base and the stale-base rule (b, above); a raise forwarded to a leader that is handing its lead over is
  dropped by the core as any proposal is (`Dropped::Transferring`), and its origin answers its caller.
- A change appended and then replaced by another lead's entry gives back the configuration before it (Ongaro's
  dissertation, section 4.1), and with it the members a raise must cover; a replaced change never applies, so it
  writes no join row; the stale-base rule refuses a raise whose base saw either.

**Tests, before code.** Deterministic simulation on driven time with a nemesis (elections at each step, a leader's
crash, lost records), each citing its ID in docs/requirements.toml:
- AC-T1.8.A1, T-T1.8.A1: the CockroachDB race. An old-binary learner is added just before a raise; the raise is
  refused naming it, or the learner's promotion is refused; never both through.
- T-T1.8.A2: a leader crashes between a change and a raise; whoever leads next, the floor's proof covers the
  configuration in force at the raise's index, or the raise is refused.
- T-T1.8.A3: a member installed from a snapshot holds the floor, the join rows and the attestations, and its proof and
  its refusals are the leader's.
- T-T1.8.A4: hostile input: a forwarded proposal whose context names a third member is refused, typed, and applies on
  no member.
- T-T1.8.A5: a member removed and added again attests under its new join; its old row never vouches and blocks nothing.
- T-T1.8.A6: every falsifier below, as an assertion over every run.
- T-T1.8.A7: the upgrade, as written below; and a leader restarted before J asks once, and each member attests once.

**Metrics** (agreed with kiln's Observe owner, the Kiln Metrics agent, under amphora-membership-floor/names/v1,
2026-11-06; CLAUDE.md section 10). Amphora adds one label, `reason` on the refusals counter; the host
adds `db` and its machine's.
- `amphora_floor_version` (gauge): the committed floor, 0 for none.
- `amphora_floor_raises_total` (counter): raises applied.
- `amphora_floor_refusals_total{reason}` (counter): `reason` is one of `unproven`, `stale_base`, `below_floor`,
  `no_claim`, `other_application`, `busy`. The set is closed: a seventh value is agreed first.
- `amphora_floor_unattested_members` (gauge): members of the configuration in force with no attestation at the floor
  under their current join. Every member reports it, from its own applied state, which is the same on every member,
  so dashboards take `max` by `db`.
- `amphora_floor_keeper_failures_total` (counter) and `amphora_floor_keeper_failing` (gauge, 1 while the keeper's last
  pass failed, 0 once one succeeds), agreed under amphora-membership-floor/names/v1-keeper: the keeper looks again only
  when the applied index moves, so on an idle database the counter stands still while the gauge shows it stuck.
- Events go on target `amphora.floor` with an `event` field named in kiln's dotted style (`floor.raised`,
  `floor.refused` with its `reason`, `floor.keeper_failed`); spans stay off that target, as kiln makes `kiln.<span>`
  metrics of a listed target's spans.
- Dashboard rows, a group "Amphora application floor" on kiln's built-in Stores dashboard and the same in PromQL in
  kiln-overview.json: floor version by database, raises, refusals by reason, members unattested, keeper failures
  (bars) and keeper failing (max by `db`), and floor events. Monitors: unattested above 0 for 15 minutes; the keeper
  failing at 1 for 15 minutes. kiln's side (`TARGETS`, exports, the group) is kiln's change, merged on
  Ada's word.

**The upgrade that introduces the join rows** (decided by amphora-seam-owner, 2026-11-06). While members run binaries
from before and after the floor's, a new binary that wrote join rows an old one doesn't would make their pages differ,
and replicas apply resolved pages and must stay byte-identical: the next resolved page applied over a differing one
would corrupt. So:
1. A marker J (`joins tracked from index J`) is written by a resolved session, so it reaches every member as pages.
   Until J is in a member's applied state, `apply_change` writes no join rows.
2. Before J, an attestation counts only if it committed after the last configuration change. The machine's configuration
   marker rewrites its point on every entry, and hyper-raft keeps the newest change's index privately and resets it to
   the applied point on restore, so neither says which index that was. The machine keeps `configuration_at` in memory
   instead: the change's own index when it applies one, the applied point when it opens or installs an image. That is
   never below the true index, so it can only delay J, never let a stale attestation count. Each attestation row carries
   `seen`, the applied index at its session's base, and counts before J only if `seen` is at or above both the prover's
   `configuration_at` and the last request's `at`, and only for the application it names. (This replaces an earlier
   wording that took the index from the configuration marker's point; that point moves with every entry.) It is sound:
   `configuration_at` is never below the true last change's index; a member removed and re-added gets a new change
   index, so its old attestation's `seen` is below it and never counts; an overestimate only excludes valid
   attestations, costing liveness, never safety; the proof is decided once, by the leader, in a resolved session whose
   pages the members apply without judging, so the leader's local estimate diverges nothing; a change after the
   session's base is refused by the stale-base rule, and a pending one by the pending-or-joint refusal. While J waits on
   any member without an attestation that counts (one never made, or one made before the leader's estimate, as after a
   restart), the leader writes `__amphora_attest_requested(at)` by a resolved session, and each member's owner, seeing
   it in its applied state, attests again. Both are bounded: a leader writes a request only while one at or past its
   `configuration_at` is not already written, so at most once per value it holds; a member's keeper attests only when
   its own row is missing or stale (a new join, a change it applied, a request it applied), proposes at most once per
   pass (a new applied index while it has nothing else in hand), through the same barrier and proposal as a call with
   its own deadline, and a refusal (a stale base, an election) is tried again on its next pass, never in a loop. Members
   attesting at once make each other's sessions stale. A floor session (a keeper's attestation, the leader's request)
   therefore prepares at its member's log tail: past its ReadIndex barrier, it waits until its member has applied its
   own last log index as it stood when the barrier passed, then prepares. The member's log already holds what the leader
   appended to it, other members' forwarded attestations included, so contenders share a base; a session prepared at
   what was only committed sits behind entries already in its own log, is stale when it arrives, and two followers out
   of phase keep missing each other (39 proposals for one applied attestation in the restart test before this rule). The
   target is fixed when the barrier passes, so writes appended after it never move it and the session never waits out
   its deadline holding its member's write slot; the wait is bounded by that deadline, a tail a new leader truncates is
   followed by the applied index, and it is local, with no protocol change. So each round of contention applies at least
   one, a member proposes at most `members` attestations per `configuration_at`, the retries end once every member is
   current, and a settled group proposes nothing. The leader's request is the same counted retry: written once, its
   session may be refused by the stale-base rule when members' attestation sessions prepared at the same base commit
   first, and is proposed again on the leader's next pass, so its proposals are at most one more than those refusals,
   each of which needs a session committed in between (at most one attestation per member per request), and none once
   the request is applied. Any change during the upgrade sends every member back to attest; that lasts only until J.
3. J's session is written only when every member of the configuration in force has an attestation committed after the
   last change. At J, the members then present get rows at 0, so their attestations stay valid and nobody attests
   again at J; after it, only changes write rows.
4. A raise is refused, typed, until J is committed: "joins aren't tracked yet; every member must attest first".
5. T-T1.8.A7: a group of mixed binaries through the upgrade, a member removed and re-added before J. Expected: no raise
   through until J, the re-added member's old attestation never counting, and every member's image digest identical
   at every applied index.

What this does not cover: a member running a binary from before the floor that joins after J applies later changes
without writing join rows, and its pages diverge. The floor can't refuse it from inside that old binary; the host
installs every member that joins with the current one. What bounds the harm: such a member can't attest, so the
membership guard never promotes it and it never counts in a quorum; and `floor_status` shows it unattested, which
`amphora_floor_unattested_members` above 0 for 15 minutes alerts on. Every table above is created by a resolved session,
never locally, so before J an old binary applies exactly what a new one does. Members must hold content-identical pages,
the checksum trailer aside: a page's last eight bytes are the engine's checksum of the rest, written when the page is
written out (`crates/engine/storage/checksum.rs`), so whether a read sees it depends on that timing, while the content
is what members must agree on. A test's image digest is of each page's content without that trailer.

Evidence:
- Raft's catch-up as non-voting members, a configuration in force from its append, and snapshots carrying the
  configuration (Ongaro and Ousterhout 2014, sections 6 and 7).
- CockroachDB's cluster version: a monotonic promise that no old binary runs, and a node that exits on a version it can't
  support (RFC 20170815_version_migration). Its automatic finalization checks every live node first and leaves the join
  race open (RFC 20180411, #24670).
- etcd: "The cluster is only considered upgraded once all of its members are upgraded" (etcd.io, upgrade_3_1).
- The code at 29be700: the stale-base rule in `Machine::apply`, `apply_change`'s point and configuration, `step`'s
  authenticated sender, `context()`, `validate_reserved_sql`. Kiln's U05 patch at kiln f77518103a.
- For a to d: Raft's safety holds "under all non-Byzantine conditions" (raft.pdf, section 2); U05's claim is one `u32`
  (`Application::version`) and its `require_replication` names remote-owner takeover as needing its own proof;
  CockroachDB has "no support for downgrades once the version setting has been bumped" (RFC 20170815); a server
  "must be prepared to fall back to the previous configuration in its log" when a change's entry is removed, and a
  leader to be removed transfers its lead first (Ongaro's dissertation, sections 4.1 and 3.10). The membership code
  at t1/membership-fixes 49bf342: `member_change`, `ReplicaHandle::transfer`, `Machine::admits_joiner`, and the
  test `a_removal_another_lead_wrote_over_gives_the_member_back`. The single hop: t1/election-flake 27d8ff8,
  docs/design/replication.md, "A forward that meets an election" (re-forwarding rejected).

Falsified by:
- a write prepared with a claim below the floor that applies on any member at an index after the floor's;
- a floor entry applied while a member of the configuration in force at its index had no attestation at its version;
- a floor that falls, or two members holding different floors at the same applied index;
- a voter added, or a learner promoted, without an attestation at or above the floor at its change's index;
- an application handle bound on a member whose highest is below the committed floor;
- a forwarded proposal applied with a context naming a member other than its authenticated sender;
- a proof that counts an attestation made under a member's earlier join;
- two members holding different join rows at the same applied index;
- a membership guard that waits, or a non-quiescent tail answered other than `Unavailable` naming both indexes;
- a join row written before J is applied, a raise applied before J, or two members' image digests differing at one
  applied index through the upgrade;
- before J, an attestation counted that committed before the last configuration change.

## A local read on a replica (2026-11-06)

CP-T1.10 (follower reads), kiln's every-node plan (kiln plan 01a1a283e14c, step 4; its vendored patch 0003, "A local
read on a replica"), Amphora goal 13f90c05. kiln serves every node from its own replica, and a node must read with its
group's leader gone or out of reach. Today every read on a replica goes through the leader: `Database::query` on a
replicated database runs as a `Database::call`, which crosses the leader's ReadIndex before it evaluates.

### What a replica's own state can promise

A replica applies only entries the group committed, in log order, and a preparation that is not committed rolls back
without a commit ("Resolved transactions" above). Its applied state is therefore always a prefix of the group's
committed history: a state the group was in, never one it was not. On one replica that prefix only grows, since its
applied index never goes back (it is durable with the state it marks). Nothing bounds how far behind the group's
commit that prefix is: a replica cut off from its leader keeps answering from where it stopped.

Against `Consistency`:
- **Linearizable** is not something a replica can answer alone. A linearizable read must see every write acknowledged
  before it began, which only the group's current leader knows, and only once a quorum confirms it still leads: the
  ReadIndex (Ongaro's dissertation §6.4). A follower may serve one by asking the leader for its read index and waiting
  until it has applied that far (same section), which still needs the leader. A lease read answers without that round
  but trusts bounded clock drift (§6.4.1); hyper-raft has none ("No clock is trusted", `read.rs`). Linearizable reads
  stay where they are: through the leader.
- **Snapshot(rev)** names a state of the group's history, and any replica that has applied that revision can answer it
  exactly, refusing it typed (`Ahead`) until it has. That is how Spanner serves a read at a timestamp at any replica
  whose safe time has passed it (Corbett et al., OSDI 2012, §4.1.3) and CockroachDB its follower reads below a closed
  timestamp (Taft et al., SIGMOD 2020). Records' Snapshot reads on a replica's own state are this decision's next
  step, not this change.
- **A local read**, what kiln asks for, names no revision: it reads whatever the replica has applied when it begins.
  It is etcd's serializable read ("serializable member-local reads", etcd's `RangeRequest.serializable`; its reads are
  linearizable unless asked so). It is neither of the two above, so it is a method of its own, never a Consistency.

### The decision

`Database::query_local` runs one read-only SQL session on this node's own committed state:
- on a replica, on a reader of the owner's applied state beside the owner, asking the leader nothing: it answers with
  the leader gone or out of reach;
- it sees a prefix of the group's committed history: never a preparation, a proposal, or anything the group has not
  committed; on one replica, never an older state than a local read that ended before it began;
- it promises no freshness: a caller that needs every acknowledged write uses `Database::query`, which crosses the
  leader;
- a learner promises exactly what a follower does. It applies the same committed entries and counts in no quorum, so
  it can confirm nothing, but its applied prefix is the group's (Ongaro's dissertation §4.2.1, members that catch up
  without voting; etcd's learners serve serializable reads only);
- refused, typed, while the replica has not taken its group's first image (its state is no group's yet), once its
  owner has ended, and while it is fenced;
- standalone, it is `Database::query`; an attached client's runs on its owner's state (the wire, below);
- it runs as `Database::query`'s session does (`run_query`): one read transaction, a restore under way refused, and the
  handle's application claim held against the floor its state holds. It asks nothing of the member's own attestation:
  a member below the floor runs a binary from before it, never this code, so such a check would protect nothing.
Its readers are bounded: at most four at once, each its own connection with its own pages; a read waits for one up to
its deadline and is refused Timeout past it.

### Amendments before code (2026-11-07, amphora-seam-owner's four additions)

The seam owner agreed the decision above with four additions to settle before code (key
amphora-owner-t1-replica-local-read-b40f41d-20261106).

**1. During an image's install: never half an image.** A replica that installs its group's image writes the image's
pages and its applied marker as one transaction of the database's log (`Db::apply_pages`: `wal_insert_begin`, a frame
per page, the marker, `wal_insert_end`). The frames carry no commit until the last, so a reader's snapshot, the last
commit in the log when its read began (sqlite.org/wal.html, "it first remembers the location of the last valid
commit record"; Turso's `begin_read_tx`), holds either none of them or all. A local read is one read transaction
(`Db::query_transaction`, a deferred `BEGIN`), so every statement in it sees the same side: the state before the image,
whole, if it began before the image committed, or the image, whole, if after. A reader open across the install keeps
its old state to its end, and the schema published with the image (`publish_schema_after_external_restore`) is the
next transaction's.

This holds whether or not anything copies the log back into the file while the reader is open, and doesn't rest on
nothing doing so. The open reader holds a read mark at its snapshot's last frame. A checkpoint copies no frame past the
oldest read mark held (`determine_max_safe_checkpoint_frame`, crates/engine/storage/wal.rs: a mark it can't take
exclusively caps what it copies), so the file never holds a page newer than the reader's snapshot where the reader
would read it from the file. A restart of the log switches the writer to the log's free segment and waits for no read
(store.md, decision 45): the open reader reads on in the segment it began on, which is reset only once no read counts
on it, so a restart never pulls a reader's frames away. The copy's rule is SQLite's for checkpoints under readers
(sqlite.org/wal.html, "Checkpoint Starvation": a checkpoint stops at the oldest reader). Today nothing checkpoints a replica's database at all
(`wal_autocheckpoint = 0`, and no checkpointer runs there). That is a gap of its own, not this decision's (below).
Falsified by: a local read whose statements see two states, part from before an image and part from it; a read begun
after the install that sees any of the state before it; a checkpoint during an open read that changes what it sees,
or a log restart that takes away frames it reads. The test:
`a_local_read_open_across_an_image_install_sees_one_side_whole` (T-T1.10.L4). A learner's read transaction is held open
while the leader's image installs under it, and in a second leg a passive checkpoint and a log restart run on the
learner's database during it.

**2. The four readers, and the fifth.** Four is policy, stated as the standalone store's: `store::Config::readers`
defaults to 4, and its pool has this rule (store.md, decision 3). It is not a measured number for this path. Each
reader keeps `db::READER_PAGES` (2,000 pages, 8 MiB, Turso's own default; store.md, decision 5), so a replica's local
reads hold at most 32 MiB of pages. A fifth read takes the first reader given back. It holds no reader, page or queue
slot while it waits, only its caller's thread, and it waits no later than its own deadline: past it, it is refused
`Refusal::Timeout`, typed, never answered late (CLAUDE.md section 2: the wait's bound is the caller's deadline, its
overflow a typed refusal). A read that can't wait asks with a deadline that is already near. Once the owner ends,
waiting reads are woken and refused `Fenced("replica owner ended")`. The waiting thread is never the owner's actor: a
local read runs on its caller's thread (`Client::read_local`, the pool's condition variable), and an attached
client's `LocalSession` on its connection's own worker (`amphora.client`, one per connection, at most
`CONNECTION_MAX`, each bounded by the session's deadline). So a fifth read stalls no other request to the owner.
Falsified by: five local reads at once on one
replica; a waiting read answered past its deadline, or answered anything but Timeout or Fenced while all four are out.
The test: `a_fifth_local_read_waits_for_a_reader_and_is_refused_timeout_at_its_deadline` (T-T1.10.L5): four reads
held open on four threads, a fifth on the caller's thread while the owner's actor steps meanwhile.

**3. The wire.** An attached client's local read is a new request, `Request::LocalSession`, appended (its variant last),
whose session runs the same commands as `Request::Session`. The owner runs it with `Database::query_local` and the
session read-only. Appending a variant changes the protocol, so `wire::VERSION` goes from 5 to 6, with its line under
local-owner-transport.md, "Versions". The client asks `LocalSession` directly, without probing the owner's
capabilities and without falling back to `Database::call`. The greeting refuses a peer of another version before any
request, so a version-6 client only ever meets an owner that takes it, and the fallback could never run (CLAUDE.md
section 13). Kiln's 0003 probed and fell back, written before the version gate counted appended requests. For the same
reason no owner advertises a capability for it: no client would read it. The value 2 (bit 1;
`CAP_BOUNDED_COMPACTION` is 1, bit 0), which kiln's 0003 used for `CAP_LOCAL_READ`, stays unassigned, so a later
capability doesn't take a meaning a kiln build once gave it. Falsified by: a version-5 peer admitted by a version-6
owner (`a_peer_of_another_version_is_refused_at_the_greeting`, which greets with `VERSION - 1`); a `LocalSession` that
writes or leaves a write behind (`an_attached_clients_local_read_writes_nothing`, T-T1.10.L7: its insert refused typed,
the count the same before and after, the client never promoted).

**4. Monotonic across a restart, and where it isn't.** Within one opening of a replica, local reads never go back: each
begins on the last commit in its database's log, and the owner's commits only add to it. Across a restart, what the
replica reopens with is what its database's log holds, and that depends on how the replica stopped:
- after a clean close, the owner flushes everything applied (`StateMachine::persist`), so the restart opens where the
  last read saw. Monotonic.
- after the process dies with the machine running, a commit's frames were written to the file before any reader could
  see them, and the OS keeps written data that no sync covers yet, so the restart opens no earlier than the last read.
  Monotonic.
- after a power cut (or the OS's crash), the database keeps what its last finished flush made durable (`durable()`), and
  a read can have seen more than that: every entry applied since the last flush that finished, in either class, as
  both leave their database's flushes to the owner's flushing thread ("Fast acknowledgement", point 4; "A replica's
  database log", 2026-11-09, which moved the persisted class's there too: before it, the persisted machine flushed each
  entry before it applied the next, so at most one). Until the restarted replica applies them again, from its own log
  (the persisted class's raft log holds each durably before it applies) or its group's, a local read there can see an
  older state than one before the cut. It is never older than the state the last finished flush made durable, and it is
  always a prefix of the group's committed history.
This is a stated limit, not a guarantee: "never older than a local read before it on the same replica" holds within one
opening and across a clean close or a process crash, not across a power cut. A caller that must never see a state go
back across a power cut reads through `Database::query`, the leader's ReadIndex. etcd's serializable reads promise no
more: a member answers one from its own state, which may be stale (etcd's API guarantees, its serializable reads).
Falsified by: a local read after a clean close or a process crash that sees an older state than one before it; after a
power cut, one older than the replica's last finished flush. The test:
`a_local_read_after_a_power_cut_is_no_older_than_its_last_flush` (T-T1.10.L6). Replicated class: a write read
locally, its flush held, the member's power cut. The restarted member's read sees the state before the write, never
less, and the write once it has caught up. The persisted class, the same:
`a_persisted_local_read_after_a_power_cut_is_no_older_than_its_last_flush`.

**Requirements.** CP-T1.10 names follower reads but no criterion of what one returns. Amphora's own are registered
beside it (docs/requirements.toml): AC-T1.10.L1 (what a local read returns, and when it is refused), AC-T1.10.L2 (its
readers' bound and the fifth), AC-T1.10.L3 (the wire). Their tests: T-T1.10.L1
`a_local_read_answers_with_the_leader_gone`, T-T1.10.L2 `a_local_read_never_sees_what_the_group_has_not_committed`,
T-T1.10.L3 `a_local_read_waits_for_the_groups_first_image`, and T-T1.10.L4 to L7 above. Its latency (AC-T1.10.3,
follower read p99 at most 2 ms) is measured by bench amphora_read, not by this change.

**Metrics** (CLAUDE.md section 10), agreed with Kiln Metrics under `amphora-local-read/names/v1`, in the replica
meter (`meter::REPLICA_METRICS`, read through `ReplicaHandle::counters`):
- `amphora_replica_local_reads_total`, a counter: local reads this replica's own readers ran;
- `amphora_replica_local_reads_refused_total`, a counter, by `reason`, a closed set (`meter::LocalRefusal`):
  `timeout` (no reader before its deadline, or the deadline already past), `fenced` (the owner ended or is
  fenced), `bootstrapping` (no first image yet). A fourth reason is agreed with Kiln Metrics first;
- `amphora_replica_local_readers_in_use`, a gauge: readers reading now, 0 to 4. The bound is a constant
  (`READERS`), so it is not exported.
No other labels from Amphora; kiln adds `db` and its machine labels. Dashboard rows, in the group **Amphora
replicated class**:

| panel | PromQL | kiln |
|---|---|---|
| Local reads/s | `sum by (db) (rate(amphora_replica_local_reads_total[5m]))` | `sum:amphora_replica_local_reads_total{$host} by {db}` |
| Local reads refused, by reason, stacked | `sum by (db, reason) (rate(amphora_replica_local_reads_refused_total[5m]))` | `sum:amphora_replica_local_reads_refused_total{$host} by {db,reason}.as_count()` |
| Local readers in use, against 4 | `max by (instance, db) (amphora_replica_local_readers_in_use)` | `max:amphora_replica_local_readers_in_use{$host} by {host,db}` |

Tested by `a_fifth_local_read_waits_for_a_reader_and_is_refused_timeout_at_its_deadline` (the gauge, the reads run,
timeout and fenced) and `a_local_read_waits_for_the_groups_first_image` (bootstrapping), and the names by
`the_replica_metrics_are_the_ones_the_design_names`.

**Found beside it: a replica's database log is never copied back.** Nothing checkpoints a replica's database. Its
writer runs with `wal_autocheckpoint = 0` (`Db::open`), and only a standalone store runs a checkpointer
(`Store`'s `Readers::start`, `Engine::checkpoint` for `Local`). The machine's code only flushes (`Machine::advance`,
`persist`, the replicated class's flushing thread). So the log grows with every entry applied, which breaks CLAUDE.md
section 2. It is its own goal, not this change. Amendment 1 holds once it is closed. Closed by "A replica's database
log: copied, bounded, and flushed off the owner" below.

**Withdrawn:** the floor binding (no local read on a member that hasn't attested). A member below the floor runs a
binary from before the floor, which doesn't have this code.

Evidence and sources: the resolved-transaction design above (only committed entries apply); Ongaro's dissertation
§4.2.1, §6.4 and §6.4.1 (https://raft.github.io/raft.pdf); hyper-raft's `read.rs`; etcd's API reference
(`RangeRequest.serializable`) and its learner design; Corbett et al., "Spanner: Google's Globally-Distributed
Database", OSDI 2012, §4.1.3; Taft et al., "CockroachDB: The Resilient Geo-Distributed SQL Database", SIGMOD 2020.

Falsified by:
- a local read that sees a preparation, a proposal, or any write the group has not committed;
- a local read on a replica that sees an older state than one that ended on that replica before it began;
- a local read answered before its replica took its group's first image, or once its owner ended or was fenced;
- a `Database::query` on a replica answered without the leader's ReadIndex;
- more than four readers at once on one replica, or a read that waits past its deadline.

## The class stated once per group (proposed 2026-11-09, Amphora goal 11209e8d)

"Across nodes" above left this open. Each member's owner states its own class, and a leader counts held answers
by the fates it was given. If two nodes were given different fates, whichever leads counts by its own map, and a
held quorum can then sit within one real fate.

**The decision.** The class is stated once, in the group's log, and every member holds itself to it:
- **The entry.** A class entry is a log entry of its own kind: the prefix `amphora.class.v1\0`, then the postcard
  encoding of the class as `api::replication::Durability`, its fates in canonical order (`database::canonical`,
  sorted by member). It holds at most what the largest class encodes to (`ENTRY_BYTES`, 2026-11-11, in place of a
  picked 64 KiB): postcard's varints (postcard.jamesmunns.com, "Wire Format": a tag or u32 at most 5 bytes, a length
  or u64 at most 10) for the tag, the fates' length, two u64s for each of the most members (the group's member bound, below)
  and the span: 1,317 bytes with the 17-byte prefix; a class past the members is refused
  (`a_class_entry_holds_the_most_members_and_no_more`). A leader proposes it in its term whenever its machine records no class: at bootstrap that is
  the group's first leader; for a group from before this change, the first leader that runs it. Two leaders may
  each propose one. A second entry stating the same class applies as nothing.
- **Recorded with the state.** A member applies the entry in one transaction with its applied marker. That
  transaction writes the class into its database (`__amphora_class`, one row), so an image carries it and
  `install` takes it.
- **Refused, typed, at apply.** A member whose own stated class differs from the entry's fences. Its owner ends
  `Refusal::Fenced("the group states another class: ...")`, naming both classes, and its status shows the reason.
  A committed entry can't be skipped by one member: the log is the group's, so the member that disagrees is the
  one that stops. This is also why the rule holds whichever member leads first: whoever's entry commits first is
  the class, and every member stating another is refused.
- **Refused, typed, at open.** A member whose database already records a class refuses to open stating another:
  `Refusal::Invalid { what: "replicated class", why: "the group's log states another class" }`. The same fates
  in another order are the same class.
- **No held quorum until the class is the member's own.** A member counts held answers only once it has applied
  a class entry equal to its own, or opened on a database that records it. Until then it counts as the persisted
  class does: its owner tells the core that every other member is suspected (`Replica::suspect_held`, vendor
  change 0005, already used by the suspicion feed). Once the class is applied, it trusts every member the host's
  detector doesn't suspect. The detector's verdicts and the class gate are kept apart: a member is held-counted
  only when neither suspects it. The class entry itself commits classically, on durable answers.

**Amendment (2026-11-09, amphora-seam-owner's answer at fb18105): how the class changes, and a second entry.** The
seam owner agreed the direction, and blocked on one point: the class needs a way to change. The procedure above
("A member added or removed") has members reopen stating the joiner's fate. A class fixed in the log would refuse
that. The change path is a superseding entry, held to one rule: compatibility.
- **Compatible.** Two classes are compatible when they are the same kind (both persisted, or both replicated with
  the same `spanning`) and give the same fate to every member both name. A member named by only one is free. That
  is a joiner's fate added, or a departed member's dropped.
- **The record is the last compatible entry.** A class entry compatible with the recorded class supersedes it: its
  map becomes the record. An entry incompatible with the recorded class is inert. Every member applies it as an
  entry that changes nothing: it moves the applied point and records nothing. It is deterministic on every member,
  because it depends only on the log. So a leader stating a conflicting map can never overwrite the group's class.
- **Each member holds itself to the record.** After every class entry it applies, and at open, a member's own
  stated class must be compatible with the record. If it isn't, the member fences at apply, or is refused
  `Invalid` at open. A leader whose conflicting entry went inert is refused by that same rule, when it applies its
  own entry.
- **Who proposes: the record only grows between changes of members** (the seam owner's refinement, key
  amphora-owner-t1-class-and-readers-4cfb126-20261109). A leader proposes the record joined with its own stated fates,
  restricted to the members its configuration names, voters and learners (`class::joined`), and only when that differs
  from the record (`Machine::class_proposal`). So:
  - a fate is added only for a member that has none recorded;
  - a fate leaves the record only once its member has left the configuration;
  - a leader whose stated class names fewer members than the record proposes nothing for them.
  Without this, a leader stating a subset would drop a sitting voter's fate, and two leaders stating different
  compatible subsets would flip the record each term: churn, and a held quorum lost for no reason. The joiner's
  procedure is unchanged: a member reopens stating the joiner's fate, and once it leads, its entry records it. A
  leader with no class recorded proposes its own, restricted the same way.
- **What can't change in place.** `spanning`, the kind (persisted or replicated), and a sitting member's fate. A
  member that moves to another fate is removed, then the group's class is recorded without it (a reopening leader
  proposes that), and then it is added again under its new fate. Changing the kind or `spanning` takes a new group
  (an export and an import). It is a stated limit: a group's quorum system changes only through members added and
  removed, which is what Flexible Paxos's intersection argument covers.
- **Why it is safe.** A held count counts a member by its fate. Every member that runs agrees with the record on
  every member the record names, and so with every other running member on every member they both name. So no
  two leaders count one member under two fates. A member that only the leader names (a joiner not yet recorded) is
  counted by the operator's statement, as today. hyper-raft counts no held answer from a voter without a stated fate
  (`held_half`).
- **Q1 accepted** (an older binary fences, typed, on a class entry): on T-T1.8.A7's terms, as a stated limit, and
  told to Duplicate Systems for kiln's rollout.
- **Tests added:**
  - `a_joiners_fate_is_recorded_by_a_compatible_class_entry` (T-T1.8.C5): three voters record a class, and a fourth
    member is added as a learner. A follower reopens stating its fate too, and is handed the lead. Every voter then
    records the wider class, and none gates held answers. The lead then passes three times between that member and
    one stating the narrower class, with a write in each lead: no leader proposes, and the record changed twice in
    all, never back.
  - `a_class_entry_survives_an_image_and_a_restart` (T-T1.8.C4): an incompatible entry is inert; an image's record
    refuses a member stating another class; a reopening under another class is refused `Invalid`.
  - `classes_are_compatible_only_on_every_member_both_name`: the compatibility and the join.

**What it costs.** A class entry moves the applied point, as every entry does. So a write prepared before it, at any
member, is refused at apply as "the database advanced since preparation": the same typed refusal a concurrent writer
or a configuration change gets, which its caller prepares again. This happens at most once per recording: under the
group's first leader, and under the leader that records a joiner's fate. A leader holds its own writes back while
its class entry is in flight (`class_in_flight`), so only a write prepared at a follower in that window meets it.

**The gate, exactly** (the code review at 552c0a1). A member counts held answers only once every fate it states for
a member of its configuration is in the record, the same kind and span: stated ∩ configuration ⊆ record
(`class::recorded_all`). Compatibility alone isn't enough. Two members stating different fates for a joiner not yet
recorded are each compatible with the record, and each would count by its own. Until the record holds its fates, a
member holds every other member suspected. Test: `a_fate_not_yet_recorded_opens_no_held_count`.

**Formats.** The log gains one entry kind under a prefix of its own, which is how the seed (`amphora.seed.v1`)
and the baseline delta were added: append-only, no existing entry read differently. The database gains one
table. `api::replication::Durability` and `Fates` become a frozen format: their postcard encoding is the class entry's
payload and the table's row, so their variants and fields are only ever appended, never reordered or retyped (their
doc comments say so). The owner transport's wire doesn't change: the entry travels in raft's log, which the host carries
(VERSION stays 6). An older binary meets the entry as a command it can't decode, and fences, typed, naming it.
So a group is upgraded member by member before a member running this code leads. That is the same order the
floor's join rows asked for ("The application floor, replicated", T-T1.8.A7). Kiln's own rollout states it.

**Sources.** Raft keeps the group's configuration as log entries, so that every member takes it from the log and
not from its own flags (Ongaro, "Consensus: Bridging Theory and Practice", 2014, §4.1; https://raft.github.io/raft.pdf
Figure 3 and §5.3, Log Matching; §5.4, Leader Completeness). A class entry is that rule for the class. Once
committed, it is in every later leader's log (Leader Completeness), and a member applies it before any entry after
it. Schneider ("Implementing Fault-Tolerant Services Using the State Machine Approach", ACM Computing Surveys
22(4), 1990, §3): replicas agree only if every input that decides their behaviour is ordered by the protocol.
Flexible Paxos (Howard, Malkhi, Spiegelman, OPODIS 2016, §3): a quorum system is safe only if every participant
uses the same intersecting quorums. Fates that differ across members are two quorum systems.

**Evidence (tests, failing first).**
- `two_members_stating_different_classes_the_second_is_refused_typed` (T-T1.8.C2): three voters, two stating one
  map of fates and the third another. Once the leader's class entry commits, the third's owner is fenced, naming
  the class. Reopened stating its own map, it is refused `Invalid`; reopened stating the group's, it opens and
  catches up. Also: a member stating the persisted class in a replicated group is refused the same way.
- `no_held_quorum_is_counted_before_the_class_entry_applies` (T-T1.8.C3): durable answers are held from the start.
  No write is answered on held answers alone until the class entry has committed. Once it applies, with durable
  answers held again, a write is answered on held ones.
- `a_class_entry_survives_an_image_and_a_restart` (T-T1.8.C4): a learner installed from an image records the class
  and refuses another at open.

**Falsified by:** a held commit counted by a member before it applied the group's class, or by one that stated a
different class; a member that applies a class entry differing from its own and keeps running; a database that
records one class opening under another; an older entry read differently.

## A replica's local readers bounded by derivation (proposed 2026-11-09, Amphora goal 314d704a)

Amendment 2 above made four readers policy, borrowed from the standalone store's default. kiln's rule is no picked
numbers (Duplicate Systems, kiln agent 01a1b1935e17). The two things readers cost are what bound them, so the
bound is derived from those.

**What a reader costs.**
- **No file descriptor.** A reader is a connection on the machine's engine `Database`. `Database::connect` makes a
  pager on the database's file and shared log, which it already holds (`init_pager`, crates/engine/database.rs:
  `self.db_file.clone()`, `self.shared_wal`). So the process's descriptor limit (`RLIMIT_NOFILE`, POSIX
  `getrlimit`) doesn't bound readers.
- **Its pages.** `READER_PAGES`, 8 MiB (store.md, decision 5, measured), kept while it is idle.
- **A caller.** A reader is in use only while a read runs on its caller's thread.

**The decision.**
1. **Count: at most `CONNECTION_MAX` readers out at once on one replica.** That is the transport's bound on attached
   clients (32, `transport::wire`). Each client's connection is one worker running one session at a time, so no
   more readers than that can be in use for clients. In-process callers past it wait, as the fifth waits today: on
   their own thread, until their deadline, then `Timeout`. Nothing else here is a stated number.
2. **Pages: every reader is charged to the process's page budget.** Its `READER_PAGES` are charged to the process's
   shared page pool (`db::process_pages()`, a quarter of the memory the process may use; store.md, decision 26).
   The charge is taken when a reader opens and returned when it closes. While charged, the pool keeps that many
   fewer pages: `SharedPages::charge`, an engine change recorded in ORIGIN.md. Insertions into a shard keep it under
   `per_shard - ceil(charged / SHARDS)`, evicting by CLOCK. So the readers' caches and the pool's shared pages
   together never pass the pool's budget, and the count across all of a process's replicas is derived from its
   memory: on a 16 GiB machine, 4 GiB, 1,048,576 pages, 524 readers; where the system doesn't say, 32; at the floor
   (16 MiB), 2.
3. **Idle readers.** They live in one process-wide account, so one replica's idle readers never starve another's
   reads. A read takes, in order:
   - an idle reader of its own replica;
   - a new one, if the charge is granted;
   - a new one after closing another replica's idle reader, oldest given back first, which returns its charge;
   - the first reader given back or charge returned, before its deadline.
   Past the deadline it is refused `Timeout`, typed, and its replica is counted under the existing `timeout` reason
   (no new metric name). A waiter waits on the account's condition variable, with a generation count against lost
   wakeups, and holds nothing while it waits. Once a replica's owner ends, its idle readers close, its waiting reads
   are refused `Fenced`, and none opens again.
- AC-T1.10.L2 becomes: at most `CONNECTION_MAX` local readers out on one replica, and their pages within the
  process's page budget. A read past either waits on its caller's thread until its deadline, then is refused
  Timeout, or Fenced once its owner ends.

**Amendment (2026-11-09, amphora-seam-owner's answer at fb18105).**
- **`CONNECTION_MAX` is policy.** It is the transport's stated bound on attached clients, and the reader count
  borrows it. No measurement made 32. What is derived is that more readers than callers who can use them buy
  nothing.
- **The no-descriptor claim is tested.** `a_local_reader_opens_no_file` counts this process's open descriptors
  (`/dev/fd`, on Unix) before and after eight readers open on one database, and expects the same count.
- **The pool's floor under charge.** A charge is refused once it would leave the pool fewer than one page a shard
  (`SHARDS`, 64). So the pool always keeps a page in every shard, and a charge past it waits like any other.
- **The engine's charge follows CLAUDE.md section 1.** Checked arithmetic, no panics. It is recorded in the engine's
  ORIGIN.md, and the ratchet's counts don't rise.
- **The process-wide account is bounded.** Its idle readers are at most what the charge holds (budget ÷
  `READER_PAGES`). Each replica's `out` is at most `CONNECTION_MAX`. Replicas are registered by id and removed when
  their owner ends. A reader that closes, for an account reclaiming it or for an owner that ended, is dropped after
  the account's lock is let go.
- **The charge is shown.** A gauge of the bytes charged to the
  process's pool by every replica's readers, its name proposed to Kiln Metrics and wired once agreed; the dashboard row reads "against
  32".

**Sources.** PostgreSQL bounds backends by `max_connections` and their shared cache by `shared_buffers`
(documentation, "Connections and Authentication", "Resource Consumption"). These are the two dimensions here: the
callers bound the count and memory bounds the pages. Store.md decisions 5, 20 and 26 measured the reader's 8 MiB
and the pool's budget. CLOCK eviction (Corbató, 1968), as decision 20. The engine's `connect` (above) shows readers
take no descriptor.

**Evidence (tests, failing first).**
- `local_readers_are_bounded_by_the_transport_not_four` (T-T1.10.L8): `CONNECTION_MAX` reads held open on one replica
  all run. One more waits and is refused `Timeout` at its deadline while the actor steps, then answers once one is
  given back. It is red at four today.
- `local_readers_past_the_process_page_budget_wait_and_reclaim_idle_ones` (T-T1.10.L9): an account of two readers'
  pages and two replicas. Replica A's read leaves an idle reader. B's two reads run, the second closing A's idle
  reader. A's next read waits and is refused `Timeout`. The charge never passes the budget, and once all are given
  back it is the idle readers' alone.
- Engine, `a_charge_shrinks_what_the_pool_keeps`: a pool of `n` pages charged `c` keeps at most `n - c` after
  inserts, and keeps `n` again once the charge is returned.
- T-T1.10.L5 (the fifth read) is rewritten as T-T1.10.L8.

**Falsified by:** more than `CONNECTION_MAX` readers out on one replica; readers' charged pages plus the pool's kept
pages above the pool's budget; a read refused while an idle reader of another replica held the charge it needed;
a read answered past its deadline.

**Amendment (lane constants, 2026-11-21): the count follows the descriptor budget.** `CONNECTION_MAX` is gone
(local-owner-transport.md, "Decision (lane constants): one descriptor budget"). Connections are bounded by the
process's descriptor budget, each holding its socket, so the most clients that can be attached at once is the
budget's bound, and a replica's readers out at once are at most that, as it stands at each read. Nothing else in this
decision changes: readers hold no descriptor and charge none, their pages are charged to the page budget, and a read
past either waits to its deadline. Where `CONNECTION_MAX` is named above, read the budget's bound. AC-T1.10.L2 and
T-T1.10.L8 say so; the test sets a budget of its own (6) and holds six readers out, the seventh waiting.

**Amendment (2026-12-01, W3E-3b, AC-MB.1.2): shared readers charge their effective 200-page cache.**
When a replica's database is attached to a `SharedPages` pool (`Sharing::Process` or `Sharing::Pool`; store.md,
decision 5 amendment and decision 46), each reader opened via `Machine::reader()` (`Db::opener()`) keeps
`db::SHARED_READER_PAGES` (`CacheSize::MIN` = 200 pages, 800 KiB) instead of `db::READER_PAGES` (2,000 pages, 8 MiB).
`Local::with` queries live pool attachment through `Db::reader_pages_probe()` (captured from the replica's flushing
connection in `Flushing::start`, which also caps its checkpointer connection at `db::CHECKPOINTER_PAGES` = 200 pages)
before calling `account.pool.charge(pages)`:
- **Shared replica (`SharedPages` attached):** charges 200 pages (800 KiB) per reader. Under the same quarter-of-memory
  process pool (`db::process_pages()`), the derived reader budget scales 10x where the pool's byte limit
  (`pool_bytes(memory) = memory / 4`) permits: up to 5,242 readers on a 16 GiB machine (4 GiB pool byte limit,
  1,048,512 chargeable pages), 327 where the system does not report memory (256 MiB fallback pool, 65,472 chargeable
  pages), and 20 at a 64 MiB process limit (16 MiB pool byte room matching the `MIN_PROCESS_PAGES = 4,096` slot floor,
  4,032 chargeable pages, up from 2 at 2,000 pages). Below 64 MiB, the quarter-of-memory byte limit governs below the
  4,096-slot floor (store.md, decision 46): at a 16 MiB process limit (4 MiB pool byte room, 960 chargeable pages),
  4 shared 200-page readers fit, whereas 2,000-page unshared readers exceed the 4 MiB byte room.
- **Unshared fallback (`Sharing::Off`, packed logs, or databases where `share_pages_in` declined):** continues to
  charge `db::READER_PAGES` (2,000 pages, 8 MiB) per reader.
- **Late sharing attachment:** if `Db::share_pages_in` attaches a pool later, already-open idle readers retain their
  original 2,000-page charge until closed, while newly opened readers charge and size to 200 pages.
- **Evidence:** `database::replicated::tests::local_readers_charge_effective_shared_200_pages_and_preserve_unshared_2000_pages`
  verifies `SELECT 1` succeeds on a `Sharing::Process` replica with strictly 200 chargeable pages free, unshared
  fallback still refuses at 200 and 1,999 free pages and succeeds at 2,000, and late `share_pages_in` lowers new
  reader charges from 2,000 to 200.

## A replica's database log: copied, bounded, and flushed off the owner (2026-11-09)

Amphora goals 7582f00a and aa81fbbf, one design because both are the replica's database-log I/O. Requirements:
AC-T1.8.D1 and AC-T1.8.D2, tests T-T1.8.D1 and T-T1.8.D2 (docs/requirements.toml).

### What was wrong

- **The log grew without bound** (CLAUDE.md section 2). A replica's database is opened by `Db::open` with
  `wal_autocheckpoint = 0`. Only a standalone store runs a checkpointer (store.md, decision 4). Nothing on the
  replicated path ran `Db::checkpoint` or `Db::restart_log`, so a replica's `-wal` file took every entry it applied:
  1,526 frames for 300 entries on a learner in the red run of T-T1.8.D1. A leader's own log was started again now
  and then only by accident: each preparation is a write transaction, and the engine starts a wholly copied log
  again when a write transaction begins (`try_restart_log_before_write`). No pass ever copied it wholly. A follower
  or learner prepares nothing.
- **The persisted class flushed on its owner's thread.** `Machine::apply` flushed the database's log for each entry
  (`advance(.., flush = !replicated)`), so a flush that stood still stood the owner still. Followers heard nothing,
  campaigned, and terms moved 169 to 171 times in 1,800 s under load (docs/research/owner-stalls.md, "An open
  liveness cost"; step gaps to 3.2 s). Only the replicated class had a flushing thread ("Fast acknowledgement").

### The decision

1. **Every class flushes on the owner's flushing thread** (AC-T1.8.D2). `Flushing::start` spawns
   `amphora.replica.flush` in both classes, and `Machine::apply` flushes no ordinary entry in either. The owner hands
   the thread the point it applied, one flush out at a time, and takes the point back once the flush made it durable
   (`flushed_through`); `durable()` stays at what a finished flush covers. (Since 2026-12-11 a flush is no longer
   asked after every apply wave: "Decision (`W12B-1-FIX1`)". What follows is why it was on the page WAL, which
   `Versioned` replaced.) That ask after every apply wave was
   load-bearing, not only for compaction. An attempt to ask only when a restart, a compaction or a whole owner
   period waits on the flush (2026-11-30, W3D-1) lost frames:
   `v7_a_hundred_and_twenty_eight_spread_writers_are_each_answered_with_no_stale_base` fenced on a page in neither
   the log nor the file in 4 of 4 runs, against 0 of 4 with the ask kept. The likely cause, not yet proven: a
   restart copies only flushed frames (store.md, decision 15) and switches segments (decision 45), so with rare
   flushes the closing segment keeps a long unflushed tail that must be made durable and copied before the segment
   is reused. Asking a flush also while the last pass left frames uncopied made that test pass 4 of 4, but
   `c4_follower_chained_batch_rebase_detects_conflict_on_later_entry_and_never_commits_stale` then read two
   answered writes as missing on a caught-up member in 3 of 30 runs, against 0 of 30 with the ask kept, so a second
   path depends on the per-wave flush too. Still flushed inline, all rare:
   `apply_change` (its join rows ride it), `install` (durable before it returns: durable.md, I8), the seed and
   `open`. `persist`, which hyper-durable's compaction asks before it moves the raft log's start, flushes nothing
   (G12 step 2, `Machine::persist`): the start waits for what the flushing thread made durable (I8).
   It is safe for the persisted class because `acts_at_start` stays true for each of its entries. hyper-durable
   applies such an entry only once this member's own raft log holds it durably (durable.md §4.1, I5), and an answer
   leaves only after that apply. A power cut that loses the database log's unflushed tail reopens at `durable()`, the
   last flushed marker, which is in the same transaction as its pages. `Replica::open` then applies the rest again
   from the raft log (`keep_after(durable.index)`, §4.3). A compaction never passes `durable()` (I8). So what changes
   is when the database's file catches up, not what is acknowledged. A local read after a power cut is never older
   than the last finished flush, as "A local read on a replica" already states for every class.
2. **The flushing thread copies the log into the file** (AC-T1.8.D1). After a flush it runs a checkpoint pass on a
   connection of its own (`Db::checkpoint`, passive), bounded by the frame the flush made durable (store.md, decision
   15). A passive checkpoint never copies past the oldest reader's mark, so a local read's view stays whole
   (sqlite.org/wal.html, "Checkpointing"). While the log is within its bound, a pass follows a flush at most every
   25 ms, the store's measured period (store.md, decision 4). Past the bound, as the writer counts its frames, a pass
   follows every flush. A pass that copied nothing new waits for the next flush, which on this thread is automatic
   (store.md, decision 25).
3. **The owner starts the log again**, on the machine's own connection between steps, as the store's writer does, by
   the engine's switch to the log's free segment (`Db::switch_log`, which copies nothing; store.md, decisions 45 and
   31). It is the owner's because a restart takes the engine's write lock: on another connection it would make the
   owner's next `wal_insert_begin` busy, and a failed apply fences. The owner never waits for a reader, and no reader
   for it (2026-11-24, lane V20): with a flush out, or the segment the last restart closed not yet free, it tries again
   at its next step. When a restart is due, and how far the log may grow are
   "A replica's database log bounded by what it measures" (2026-11-11), below, which replaces this point's picked
   bound (`LOG_FRAMES`, 131,072 frames, and a 64th of it) and points 4 and 5. Until 2026-11-24 a leader's log was also
   started again by the engine itself: a preparation is a write transaction, and the engine restarted the log at a
   write's begin when every frame was copied and no reader read from the log (SQLite's `walRestartLog` does the same,
   wal.c). That restart is a switch now and waits for no read (store.md, decision 45), so it would close the segment a
   local read began on, and end the read sooner, before the writes need the room. It is turned off on the owner's
   connection and on its session worker's: the owner alone starts the log again (decision 45, "An owner's log"). The
   flusher's durable prefix is taken against the log's generation, which a restart moves (store.md, decision 15).
4. *(Replaced, 2026-11-11: the bound is stated in "A replica's database log bounded by what it measures", D.)*
5. *(Replaced, 2026-11-11: the disk a log takes is that section's C.)*
6. **Busy is a skip; only I/O fences.** A checkpoint pass that finds the log busy copies nothing and reports nothing:
   its `Checkpointed` is the default, and the owner keeps what the last real pass said. A restart that finds the log
   busy (`Db::switch_log`'s `Ok(false)`) is tried again at the next step. A pass or a restart that fails for any
   other reason fences the owner, as a failed flush does: the file's state is unknown after it (store.md, decision 9's
   argument), so the failure is typed and reported, never silent.
7. *(Superseded, 2026-11-24, lane V20, by store.md's decision 45: a restart reaches no reader. The pool's two calls for
   it, `hold_reads` (no read begins on this replica until the restart) and `restart_unread` (the restart, run only while
   no read of this replica is out), are deleted, and with them `unhold_reads`.)*

### Evidence

As of 2026-11-09. The D1 tests below were rewritten on 2026-11-11's rule (next section), which replaced their
lowered bounds with a lowered room.

- T-T1.8.D1 `a_replicas_database_log_stays_within_its_bound`: a voter and its learner, the learner's bound lowered to
  64 frames; 300 writes of a 3,000-byte row. Red on main: 1,526 frames, no pass. With the change, at most twice the
  bound after every write, restarts and passes counted, every row read back locally and after a restart.
- T-T1.8.D1 `a_local_read_holds_off_the_logs_restart_and_one_after_waits_for_it`: a local read open across 39 writes
  on a learner with a 16-frame bound. No restart under it, and its view stays whole. A read that came while the
  restart was due was refused `Timeout` (red on main: it answered at once). A restart once it ended. *(Its promise is
  superseded by decision 45, and the test rewritten: the next section.)*
- T-T1.8.D2 `a_held_database_flush_stalls_no_persisted_owner_step`: three persisted voters, the leader's flushes held,
  rounds for four election timeouts at least. Red on main: the leader's owner reached the held flush on its own
  thread. With the change it never did. The write was answered with its flush held, and the term and the leader
  didn't move.
- T-T1.8.D1 `a_checkpoint_pass_copies_no_frame_past_the_last_finished_flush`: a learner's flushes held, 1 flushed,
  2 to 5 applied unflushed. A pass copies through the frame the flush covered, and no further (store.md, decision 15).
- T-T1.8.D1 `a_restart_due_waits_for_a_reads_deadline_and_no_longer`: a local read with no end, under a deadline on a
  clock the test moves, out while the learner's log passes twice its bound. No restart while it runs. It is refused
  at its deadline, and the restart follows. *(Superseded and rewritten the same way.)*
- T-T1.8.D2 `a_member_power_cut_loses_no_acknowledged_persisted_write`: the power-cut nemesis on three persisted
  voters, 12 seeds: 92 writes acknowledged, 36 cuts, 16 of them of a leader holding writes unflushed, none lost. And
  `a_persisted_local_read_after_a_power_cut_is_no_older_than_its_last_flush` (T-T1.10.L6 in the persisted class).
- The terms moved under load, before and after, are measured with step 1's measurement
  (`production_owner_stalls_measured_on_this_host`) and recorded in docs/research/owner-stalls.md. That is a
  measurement of the owner's liveness under a load the run makes, recorded as such: not a performance claim and not
  a CLAUDE.md section 7 benchmark.

### Metrics

In the replica meter (`meter::REPLICA_METRICS`), as Kiln Metrics agreed them under `amphora-replica-log/names/v1`
(it dropped a separate passes counter, as the histogram's count gives it, and named the restarts after the database's
log, a replica having two logs):
- `amphora_replica_checkpoint_seconds`, a histogram on the flush's buckets: each checkpoint pass the flushing thread
  completed that copied, and its time; its `_count` is those passes. A busy pass (a reader on read-mark 0 beside it)
  copies nothing and is not counted;
- `amphora_replica_database_log_restarts_total`, a counter: times the owner started the database's log again;
- `amphora_replica_database_log_bytes`, a gauge: the database log's length as the owner last counted it
  (frames × 4,120).
`amphora_replica_flush_backlog_entries` and `amphora_replica_flush_seconds` now count the persisted class too.

| panel | PromQL | kiln |
|---|---|---|
| Database log against its limit (bytes; the next section) | `max by (instance, db) (amphora_replica_database_log_bytes)` and `max by (instance, db) (amphora_replica_database_log_limit_bytes)` | `max:amphora_replica_database_log_bytes{$host} by {host,db}` and `max:amphora_replica_database_log_limit_bytes{$host} by {host,db}` |
| Checkpoint seconds p50 / p99 | `histogram_quantile(0.5 / 0.99, sum by (le, db) (rate(amphora_replica_checkpoint_seconds_bucket[5m])))` | `p50:` and `p99:amphora_replica_checkpoint_seconds{$host} by {db}` |
| Checkpoints/s | `sum by (db) (rate(amphora_replica_checkpoint_seconds_count[5m]))` | `count:amphora_replica_checkpoint_seconds{$host} by {db}` |
| Database log restarts/s, bars | `sum by (db) (rate(amphora_replica_database_log_restarts_total[5m]))` | `sum:amphora_replica_database_log_restarts_total{$host} by {db}.as_count()` |

### Falsified by

- (the bound's falsifiers are the next section's);
- a checkpoint pass that changed what an open local read sees;
- a log restart that waits for a local read, or a local read that waits for a restart (store.md, decision 45);
- a persisted owner that flushes an ordinary entry's database log on its own thread, or an acknowledged write lost
  after a power cut in the persisted class (the power-cut nemesis);
- terms that move as often under the same load after the change as before.

## A replica's database log bounded by what it measures (2026-11-11)

Amphora goal 7582f00a's bound, redone on Ada's word (2026-11-11): "We don't tolerate arbitrary constants, learned
and stat derived values only." Requirements: AC-T1.8.D1, tests T-T1.8.D1 and T-T1.8.D3 (docs/requirements.toml).
Agreed by amphora-seam-owner-2 before code (amphora-owner-t1-log-bound-design-20261111 and
amphora-owner-t1-log-bound-rev1-20261111; codex-notices/t1-log-bound.md).

### What was wrong

The 2026-11-09 decision (above, point 3) bounded a replica's log at twice `replication::LOG_FRAMES` (131,072
frames: about 1.08 GB a replica a group) and restarted it once a pass left at most a 64th of that. Neither was
derived. `LOG_FRAMES` is the standalone store's default, the better of two candidates (16,384 and 131,072) at one
load on one host (store.md, decision 4: fedora 2026-10-20, 32 writers), and the 64th is a fraction picked to keep
the restart's own copy small. The one number served two purposes that want two rules: how often the owner may stop
to restart (a latency question) and how much disk the log may take (a resource question).

### The decision

A pure core, `database::log_bound` (CLAUDE.md section 9), which the owner drives with each step and tick, and the
flushing thread with what it reads after each pass. Nothing in it is picked.

**A. A restart spends a share of the commit tail, counted.** A restart holds the owner, and every entry the owner
applies until it is idle again waits for it. The owner counts, in entries as this member applies them (every member
applies every commit once, on a leader, a follower and a learner alike):
- *applied*: every entry;
- *held*: every entry applied from a restart's start until the backlog it made is gone, the first step after it
  that begins with no more input queued than the restart found. Queued input is the owner's own count of admitted
  bytes not yet taken, its channel's and those waiting behind the prepared transaction (each envelope's
  reservation). It is read once, as each step begins, with the step's own input still reserved, and a restart takes
  the reading of the step it runs in, so both are on one basis. Read inside the restart instead, after the step's
  input was dropped, a steady backlog read one envelope more at every later step and the hold never ended (red
  first: `a_restart_hold_ends_on_an_owner_busy_at_a_steady_queue`, amphora-owner-t1-log-bound-004f682-20261111).
  An idle step, with none queued, is one such step. That covers what arrived during the restart, what
  queued behind its backlog, and the commits in flight when it began. It overcounts, which is the conservative side.
  An owner under steady load, never idle, still ends the hold once its queue is back where it was (tested, and
  red-first: ended only at an idle step, such an owner held every entry after its first restart for good, never
  came due by share again, and its log grew to the room: amphora-owner-t1-log-bound-4a274ec-20261111);
- *over*, the base tail: an entry applied, not held, by a step that took longer than AC-T1.3.4's bound on a
  commit's p99.9 (15 ms). This is a proxy: it is the delay the owner added itself, past the p99.9. A commit's
  quorum and network time aren't the owner's to see, and don't change with restarts;
- *next*: the most one of the last 1 / (1 - q) restarts (a thousand) held, the restart about to come guessed by the
  worst seen: the worst of n holds estimates their 1 - 1/n quantile, the quantile the rule holds.

A restart is due when (held + over + next) / applied < 1 - q, all over the current generation: from the restart
that began it, and ended by the restart made once it alone covers its own spend so ("Decision (lane constants): a
generation of restarts ends once it covers its spend"). Here q = 0.999 is the highest
quantile the registry holds a commit's latency to (AC-T1.3.4's p99.9, and AC-T1.4.3's). The code keeps q as the
fraction 999/1,000 and compares cross-multiplied, with checked arithmetic. The comparison is strict, net of the
measured base tail, and counts the coming restart, so a restart that holds no more than the worst seen leaves the
restarts' share of the tail below 1 - q. The first restart is free: nothing is held yet. A restart at low load that
holds nothing costs nothing. One that holds some is spaced by the count, and at least once a window once the window
forgets. The growth rate cancels. As reasoning only: with R a restart's time, restarts at least R / (1 - q) apart
hold at most 1 - q of the time, and arrivals that see time averages (PASTA, Wolff 1982, Operations Research 30(2))
would make that the share of commits. R = 12 ms gives 12 s, which falls between store.md decision 4's two runs:
131,072 frames restarted every 5 to 7 s with p99.9 untouched, and 16,384 every 0.74 s with p99.9 up 3 to 5 ms. The
counting needs no arrival assumption, and bursty arrivals are what it counts.

What the rule holds and what it can't: it keeps the owner's own delays past the p99.9 within its tail by
construction. With h of the tail held, the p99.9 becomes the base's quantile at 1 - (0.001 - h), and what the owner
can't see (quorum, network) can move that by more than AC-T1.4.3's 1 ms. That 1 ms is held by the batch's
benchmark, restarts on against off, not by this rule.

**B. A restart waits for a pass, and for no read** (store.md, decision 45; revised 2026-11-24, lane V20). It is ready
when it is due, no flush is out, and a pass has followed a flush of what the current segment holds (`Pass::ready`).
The pass copied every durable frame the reads under way let it (its cap, store.md decision 15); how far it got is no
part of the rule. The owner alone makes it: no write on the replica's connections, the owner's or its session worker's,
starts the log again by itself (store.md, decision 45, "An owner's log"; lane B28). The restart is the engine's switch
alone (`Db::switch_log`): it copies nothing. It flushes what the current segment holds unflushed, what the owner
applied since that flush was asked, at most one flush's growth, the least any rule can leave, and that segment closes. The flushing thread copies it: a pass is asked as the restart is
made, so it is copied at once, and one follows the flushes after. A local read holds off no restart, and a restart no
read:
- **What an open read keeps.** The segment it began on, to its end while there is room (below, "A read gives way"): the
  switch leaves every frame where it was, so the read's view is whole. A read that begins before the pass asked at the restart has copied the closed segment counts on
  that one too, since not all of it is in the file; one that begins after counts on the current one alone. A read that
  begins while a restart is due waits for nothing.
- **How long the closed segment lives.** Until it is copied whole and no read counts on it: each read ends by its
  caller's deadline D (`run_query`'s progress handler), and none begun after the copy counts on it, so at most 2D plus
  one copy after the restart (decision 45, "Bounded"), or until the owner ends that read. Until then the other segment
  isn't free: the owner appends on in the current one and tries again at each step.
- **A read gives way to a write that needs the room** (Ada, 2026-11-24: "one slow reader never holds up a write";
  lane V21). When the current segment's frames and what the last pass's time let it grow by (the frames appended
  between that pass's asking and its answer, as measured) pass the room, the next restart is needed, and the reads that
  count on the segment the last one closed keep it from it. The owner ends them, all at once: a read is told it is
  over, then its read mark and its counts are given back for it, so that nothing but the segment's copy holds its
  reset, and a pass is asked for at once. A read counting on the current segment alone is not ended. No timer, no
  grace, no fixed share: the event is the room, and what it ends is exactly the reads that hold what it needs. It ends
  none while a pass that may free the segment is out, unless the room is gone already. The read finds it at its next step: a page it looks up, or whose
  bytes it still waits for (from the log, the file or the shared pages: taken in, and shared with other reads, wholly
  before the read is ended or not at all, so none of another generation is; store.md, decision 45), the next statement of its transaction, or, for
  one that works in memory alone, its next 1,024 instructions (the deadline's check, `Db::deadline`). A page it read
  before is its snapshot's, and stays so. It is answered `Refusal::Serialization` ("snapshot too old: the database's
  log took back the segment it began on, for a write that needed the room"): the repository's typed retry, so no wire
  variant is added; asked again, it begins on a newer snapshot. Its reader's end gives back nothing more. In one
  process; a multi-process log switches no segment, so none is ended there.
- **What was removed.** Until then a restart waited until no read was out, and reads were held (`hold_due`) once one
  was due: a read that came waited for the restart and was refused at its own deadline. Both were there because a
  restart wrote the log again from its first frame, under a read whose snapshot ended inside it. They cost what decision
  45 names: one slow reader had every write past the room refused (C) until it ended. With them go T1's promises that no
  restart is made under an open read and that a read that comes meanwhile waits for it, and T2's that a restart due
  waits for a read's deadline (below, "Evidence").
While a restart is due, every flush is followed by a pass, and one is asked even with nothing to flush. A pass that
finds the log busy copies nothing, and the restart follows it as any other: a read that began on a log wholly copied
holds read-mark 0, and a passive pass is busy beside it (wal.c, `walCheckpoint` takes `WAL_READ_LOCK(0)`).

**C. The log's room, from the filesystem, at each pass.** After each pass the flushing thread (never the owner)
reads:
- *A*: the bytes the filesystem holding the database has available to the process: statvfs's `f_bavail` × `f_frsize`
  on Unix (POSIX `statvfs`), `GetDiskFreeSpaceExW`'s caller-available bytes on Windows, through fs4 0.13.1 (already in
  Cargo.lock through tantivy);
- *F*: the frames the log's file already holds room for, its length reused (store.md decision 13);
- *N*: the replica logs on that filesystem, a live count on the process-wide local-reads `Account`, keyed by the
  filesystem's number. That is `st_dev` on Unix, and the volume serial on Windows (`GetFileInformationByHandle`,
  through winapi-util). Two Windows volumes with the same serial count as one and undercount N, the unsafe side:
  rare (serials are set at format), and stated. On any other platform every log counts as on one filesystem, an
  overcount, so each takes less. A log is counted from its owner's flushing thread's start until the thread ends (`LogShare`). Every replica
  owner, of either class, runs one; a test's `Flushing::Held` doesn't count.

The room, in frames: H = (F × 4,120 + (A - SNAPSHOT_BYTES) / N) / (4,120 + 4,096), with no share once A is below one
image. Each frame takes its own bytes and the page its copy may add to the database's file: a log must leave room for
its own copy, or it can't be drained. One image is kept back, so a snapshot install has room. The free bytes are
shared equally among the logs that may grow into them. Counted in bytes, a frame the log grows by moves bytes from A
to its file, so the room holds still for one log, and for more grows by less than half a frame per frame, the
others' growth seen at the next pass. Free bytes that can't be read give no share (H = what the file holds), and
the refusal says why. A file whose length can't be read fails the pass, and the owner fences, as any failed pass
does.

Past H, on every member, a restart is due whatever the share says, and it counts as held: disk before latency.
Without that, an owner whose own base tail has spent the share would never restart, its log would stay past H, and
its submits would be refused for good. No read is held (B); the reads that keep the segment a restart needs are ended
before the log reaches it (B). New submits are refused `Refusal::Unavailable("the
database's log holds {frames} frames, past the {H} it may hold: ...")`, typed and retryable. No new variant: none
until kiln shows a caller that must branch on it, and `Refusal` is a wire enum. A follower can't refuse what its
group committed, and the leader can't see a follower's disk without a wire change, so a follower past H applies on.
If its disk then fills, the flush fails and the owner fences with the I/O error, typed, its image whole on reopen
(tested). A leader past H is the same: it refuses submits made at it, but the proposals its followers forward
(`MsgPropose`) are stepped and applied, since dropping them would leave a request with no answer on the wire
(CLAUDE.md section 3). Its log grows on, and on a full disk it fences the same way. The mechanism is the follower
test's, a failed flush on the flushing thread fencing the owner whatever its role, so no test of its own. Both are
limits of availability, not of safety. What a restart keeps of the file (`Db::keep_log`) is set
at each restart to H. A file past what the disk allows is cut (store.md decision 31); one within it is kept. Decision 31 cuts a file past `keep_log` to nothing, not to a length, and cutting costs more than reusing the
file. On a 1 GiB log, a restart that cut it held the writer 66.0 ms (best of 2) against 42.4 ms (best of 6) for one
that kept it. The commit of 4 MiB and its flush after it took 79.7 against 36.0 ms. That is
`crates/amphora/tests/files.rs` `what_cutting_the_log_costs_its_writer`, release without LTO, adacachy, 2026-10-29,
load 66-100, recorded in store.md decision 31 at 3261b48. It is a check, as decision 31 says, not a CLAUDE.md
section 7 run: the direction is what this decision rests on, not the milliseconds. It was min(H, the log's length) until 2026-11-12, which cut the file at most
restarts and paid that cost each time.

Not seen by this rule except through A shrinking at the next pass: the raft log (hyper-durable), standalone stores'
logs, the database file's own growth, and other processes. H is the replica logs' share of the process disk budget
once that budget exists (the goal the previous owner asked for, amphora-owner-disk-budget-goal-20261109). Its hook
is `log_bound::log_room(available, logs, kept)`: the budget passes its room for replica logs as `available`. One
registry, not a second budget beside it. One image is kept back per filesystem, not per group: several groups
installing at once (a node rejoining behind on all its groups) can still meet a full disk mid-image, and fence
typed. `SNAPSHOT_BYTES` (256 MiB, "until streaming snapshots") is itself picked, noted to amphora-constants.

**D. The bound, stated.** A replica's database log is two segment files (store.md, decision 45), each within the
room: each holds at most min(H, what its group commits between restarts due by their share, and, while a read counts
on the other segment, until that one ends). The room counts the current segment's frames, read from the log's shared
state (`Db::log_frames_in_use`), not the writer connection's own view, which a switch leaves on the closed segment
until its next transaction. The closing segment holds what it held when the writer switched from it, within the room
then, and grows no more. So the log's peak disk is two segment files, each within the room (Ada, 2026-11-24, on lane
B19's question; lane B20). A slow local read takes no room from the writes: it keeps the segment it began on, and
they go on in the other, up to that one's own room (lane V20). It costs the read: where the writes need that segment's whole room too
while it still holds the first, the owner ends it, and it is refused, typed (B); the member refuses none for it (C).
A pass in flight when the room ends may leave the log past it by what that pass's time let it grow by. The room is read from the free bytes as each pass finds them: the
pages a closed segment's copy may still add to the database's file, up to one a frame while a read holds the copy
back, were in that segment's room while it was current, and are counted free again in the current one's, so they draw
on the image kept back (C). Kept back too, they would leave the second segment no room while a read held the first,
whose room, at 8,216 bytes a frame, is the log's whole share: a slow read would have a write refused again. Past H no
new submit is taken on that member. Restarts spend at most 1 - q of the entries, net of the owner's base tail.

How often each value is computed: A, F and N after every checkpoint pass, at most one a flush (one statvfs a pass);
the counts at each owner step and tick; the restart's held at each step until idle.

### Evidence

On adas-mac-studio.local-2 (macOS aarch64), 2026-11-11; the core's tests in `database::log_bound`, the owner's in
`database::replicated`:
- T-T1.8.D3 `the_first_restart_is_free`, `a_restart_spends_what_it_held_and_spaces_the_next` (held 5: due at 10,001
  applied, not 10,000), `long_steps_spend_the_tail_before_any_restart`,
  `a_generation_ends_once_it_covers_its_spend_and_is_forgotten`, `the_guess_is_the_worst_of_the_last_thousand_holds`.
- T-T1.8.D3 `a_restart_due_again_by_its_share_on_an_owner_never_idle`: a restart that found 3 bytes queued holds 7
  entries until a step begins with 3, and through a million steps never idle a restart comes due again. Red on
  4a274ec, whose hold ended only at an idle step: every one of 1,000,005 entries held.
- T-T1.8.D3, the share: `restarts_made_when_due_keep_their_share_below_the_tail`. 240,000 steps of 1 to
  7 entries, a long one in 20,011, each restart made when due and holding 1 to 9. After every restart that held no
  more than the worst before it, held + over stays strictly below a thousandth of the entries applied over the
  generation it ended and the one it began.
- T-T1.8.D3 `a_log_takes_its_file_and_an_equal_share_of_what_is_free_past_one_image`: the room at its edges, and a
  frame grown from free bytes into the file leaves one log's room where it was.
- T-T1.8.D3 `the_first_restart_is_free_and_the_next_waits_on_its_share`: a learner restarts after its first write
  (on b151af0 none, its bound being 131,072 frames). Told of a restart that held one entry, it makes none while 20
  more apply, and makes one once its generation covered its spend.
- T-T1.8.D3 `past_its_room_a_replica_refuses_submits_and_restarts_whatever_its_share`: a voter whose share is spent
  (a million held) and whose filesystem has nothing free past one image, as it learned, its flushes held so that no pass
  copies its log: a write is refused `Unavailable` naming the frames past the room. Once a pass has copied it a restart
  follows, and the next write is taken. (Until 2026-11-24, lane V21, a local read held open was what took it past its
  room; it ends now.)
- T-T1.8.D3 `a_follower_past_its_room_applies_on_and_fences_when_its_disk_fills`: a learner whose filesystem has nothing
  free past one image makes two restarts under an open local read, which is refused, typed, as a snapshot too old; its
  flushes held, it is past its room, refuses submits and applies 4 more entries. Its flushes then fail as a full disk's
  do (`StorageFull`), it fences ("failed a flush"), and reopened on its files it holds every value.
- T-T1.8.D3 `a_dropped_replica_leaves_its_filesystems_room_to_the_others`: two logs counted on a tempdir's
  filesystem, then one once an owner dropped and its flushing thread ended.
- T-T1.8.D1, rewritten on the room:
  - `a_replicas_database_log_stays_within_its_room`: 300 writes, both logs at room for 64 frames each; each within
    its room plus what two writes grow it;
  - `a_local_read_holds_off_no_restart_of_the_log_and_one_after_waits_for_nothing` (T1, until 2026-11-24
    `a_local_read_holds_off_the_logs_restart_and_one_after_waits_for_it`): in a room the writes fit in, a restart under
    an open read whose two views are both its own, one due by its share alone ending no read, and a read beside it
    answered; then, the disk told it has room for 16, a restart while it is open, its third view refused as a snapshot
    too old;
  - `a_restart_due_waits_for_no_read_and_the_next_ends_the_one_that_holds_its_segment` (T2, until 2026-11-24
    `a_restart_due_waits_for_a_reads_deadline_and_no_longer`): a restart under a read with no end, and the next, which
    needs its segment, ending it, not its deadline;
  - `a_slow_local_read_has_no_write_refused_past_the_logs_room`: on the voter, past its room under an open read, every
    write taken;
  - `a_slow_local_read_past_the_logs_room_ends_typed_and_no_write_is_refused`: on the voter, four restarts under an open
    read, every write taken and every read beside it answered, each of the log's two files within its room, and the
    read's second view refused as a snapshot too old;
  - `a_read_after_the_logs_restart_is_not_held_though_nothing_is_written_after_it` (lane V19): a restart that went
    through holds no read;
  - `a_read_on_a_wholly_copied_log_holds_passes_off_and_no_restart_or_read` (until 2026-11-24 `..._and_a_busy_pass_holds_reads`):
    a restart due by its share, a busy pass, a restart under the read and a read answered, the log within its room;
  - `the_owner_holds_reads_past_the_room_or_once_a_due_restart_can_go`: deleted with the rule it stated, 2026-11-24.

### Metrics

One gauge more in the replica meter (`meter::REPLICA_METRICS`), agreed by Kiln Metrics under
`amphora-log-bound/names/v1` (2026-11-12): `amphora_replica_database_log_limit_bytes`, the room H as the owner last
learned it, in bytes (frames × 4,120). It is the name amphora-replica-log/names/v1 reserved for an exported bound,
`_limit` as Kiln Metrics names the set's other bound. The dashboard's "Database log against its limit" row (unit B) plots it
beside
`amphora_replica_database_log_bytes` (the table above). Restart spacing reads from
`amphora_replica_database_log_restarts_total`'s rate.

### Falsified by

- restarts whose held and the base tail, counted over the window, reach a thousandth of the entries applied after a
  restart that held no more than the worst before it (the share test);
- a commit p99.9 that rises with restarts on against off, at a load where restarts are due by their share (the
  batch's benchmark: AC-T1.4.3's 1 ms is its to hold);
- a submit taken on a member whose log was past its room; a restart not made past the room though the other segment
  was free and a pass had run; a write refused past the room while the other segment was free;
- a disk filled by replica logs while each was within its room. statvfs's `f_bavail` is an estimate on btrfs
  (compression, and space its allocator still holds) and on APFS (purgeable space counted free, and containers
  sharing one pool), so a filesystem may hold less than it said;
- a restart that copied a frame on the owner, or flushed there more than what was applied after the last flush was
  asked; a restart or a read that waited for the other;
- a snapshot install that met a full disk mid-image while its filesystem was within every log's room (several
  installs at once on one filesystem are the stated exception);
- a reopen too slow at a log near its room: a reopen reads the whole log to rebuild its index (wal.c,
  `walIndexRecover`), and readers' wal-index lookups grow with it. The room bounds disk, not that time, so it is
  measured in the batch's heavy runs.

## A follower's write under steady leader writes: the write slot (decided 2026-11-12, Amphora goal 9c63f7d4)

Ada's word (2026-11-12, through the Amphora agent): G now, and D later as a goal of its own on G's slot. Design
agreed by amphora-seam-owner-2 under `amphora-owner-t1-g-slot-design-20261111`, which kept the previous owner's four
points (`amphora-owner-t1-write-starve-044c44f-20261109`) and ruled on three more. Sources:
docs/research/follower-write-starvation.md (f1 to f21). The A/B, made on t1/write-starve at 044c44f with the
prototypes that stay there: bench/records/2026-11-07-write-starve-model.md (a model, simulated time),
2026-11-09-write-starve-driven.md (the prototypes on the driven harness), 2026-11-09-write-starve-kiln-leg.md (kiln's
real-process promotion test, debug). The Amphora agent's release leg (kiln 7ad48c5, cec37f60, five interleaved
rounds): today's rule promoted no runner of 5, `write_again` 64 to 256; the prototype of G promoted 5 of 5 with no
unknown outcome, but each runner's `write_again` still reached 4 to 8.

**The finding.** A prepared write applies only if the entry before it is its base (`replication::on_base`, f1). A
follower's write reaches the leader's log a ReadIndex round, its preparation and half a round trip after the leader's
own would, so under steady leader writes it is refused round after round, and kiln re-runs it until its deadline
(f3).

**The rule.** The kind of slot Kung and Robinson prescribe for a transaction that keeps failing validation (f6), as
the fallback of an optimistic rule, MOCC-style (f7). Once one of a member's writes is refused, that member is queued,
and its next barrier (its ReadIndex) waits at the leader for its slot. While a member holds the slot, the leader
appends nothing of its own and holds the other members' forwards, until the holder's next forward or its close
arrives; by time only at the end its write's barrier stated, or when the host's detector suspects the holder ("When
a slot ends by time", below). Today's exact base stays the only admission rule: no entry format or engine change. The
pure core is `database/slot.rs`, driven by the owner (`Actor::keep_slots`, `start_slot`, `step_forward`,
`step_ready`).
- *When a member is queued.* At the leader's append of its refused entry, not at that entry's commit or apply. The
  verdict is a function of the entry and the entry before it (`replication::verdict`), so the append decides the
  refusal its commit will decide. A leader never displaces an entry of its own term (Raft's Leader Append-Only
  property, Ongaro and Ousterhout, USENIX ATC 2014, figure 3), and the queue dies with the term, so no displaced entry
  queues a member (the ruling's Q2 a). The leader's apply can lag its commit (hyper-durable's R-6 isn't built), so the
  prototype, which held its slot from its apply, could let the leader's next write in ahead of the retry.
- *When a slot starts.* When the queued member's next barrier arrives and its turn comes, not at the refusal. This
  departs from the agreed design, which started the slot at the refusal's commit; the code notice asks for the
  ruling. A slot started at the refusal holds the leader for a member that may never come back: a caller that
  doesn't retry, or a floor keeper that retries only once the applied index moves, which a held leader stops. Such a
  slot can only expire, and the late retry it then measures teaches a longer slot, feeding back toward the ceiling.
  Started at the barrier, a member that never comes back never holds the leader, and the measured gap is the retry
  alone: from its barrier's start to its forward. The holder's second barrier before any forward means its slot's
  work was no write (a read, or a write that prepared nothing), and the slot ends `released`. A member learns its
  write was refused as stale from its own answer (`Actor::slotted`), the verdict the leader queued it by; when the
  next barrier's work then ends forwarding nothing (a read, a write its caller or its SQL refused, its deadline), it
  sends that second barrier at once, so the slot ends `released` on the leader's next step, not by its length
  (lane W3; before it, a queued member whose next command was a read, and then nothing, held the leader until its
  learned slot expired). A leader of any version reads the second barrier so, so this adds nothing to the wire; the
  barrier's own read state matches nothing at the member and is dropped. Agreed there
  (amphora-owner-t1-g-slot-878285a-20261111), as better than the ruling it departs from.
  Since lane V8 every follower barrier asks for a slot (`Slots::ask`), so a second barrier that comes after its slot
  ended (its length passed while the work ran, or a release) asked for a new slot that no work ends, holding the
  leader and every member queued behind it for its length (lane P13's trace, CP-T1.13). A slot begun for a member
  waits for its close until one comes (`Gap::from`), so a barrier from a member whose slot ended before its close came
  is that close, marked a read's or not (`Slots::released`; lane P16): it ends nothing and asks for nothing, and it
  steps. A slot ends once (lane P14). A member sends its close only to the leader that gave the slot, in that term (`Actor::end_slot`): a slot dies with its term, and a new
  leader, which gave none, would take the close as an ask (lane P14's trace, the same stuck state).
- *Which barriers ask* (CP-T1.8, lanes V8 and V11). Since lane V8 a follower's write asks for its slot from its
  first try: the leader queues every write's barrier (`Slots::ask`), not only a refused member's, so the base it
  prepares on is current when its write appends. A read never asks (lane V11): work that writes nothing (a
  Records get, scan, changes, head or import progress, and `Database::query`, which a replicated database runs
  with its writing statements refused, as a local one does) marks its barrier's context with one byte past the
  request identity (`READ_BARRIER`), and the leader steps a marked barrier at once (`Slots::pass`), ending a
  slot its member holds `released`. So a follower's read never waits behind another member's slot, nor holds
  the leader's writes for its own round trip. The second barrier a write that forwarded nothing sends is marked
  too. A leader before this echoes the byte unread and takes the barrier as a write's, as it did; a read's
  context is never an entry's, since a read never proposes.
- *When a slot ends by time* (CP-T1.8, lanes V14 and V15). A write's barrier states the time its write has left:
  past the request identity, a mark (`WRITE_DEADLINE`) and that time as it was sent, in nanoseconds. The leader
  keeps the barrier's arrival plus that time as the slot's end on its own clock, later than the holder's own end by
  the link's one-way time, never earlier (`Slots::read`). A live holder's slot ends by its forward (`forwarded`) or
  its close (`released`); by time (`expired`) only at that stated end; and at once, `released`, when the host's
  detector suspects the holder (`Slots::keep`). A barrier that states no end (a member before lane V14) keeps the
  learned length below. The write's entry carries the request identity alone, so the log doesn't change, and a
  leader before lane V14 takes the context as a write's and echoes it unread. A follower whose write's deadline
  ends it at its barrier (waiting for the read's answer, or for its own log's tail) sends its close from its
  next step that isn't paused, while the barrier's term and leader hold (lane V14). The close is asked of the core
  after that step's one drive, so it marks the owner driving: the owner drives again at once, and the close leaves
  with that drive's `Ready` (lane V16). Before lane V16 it waited in the core (`Raft::msgs`) for the owner's next
  wake: on a real clock its next tick, unless an input came first (read from `run_loop`'s wait, not measured),
  and never in the driven harness, whose clocks stand still (`replicated::v15_a_write_its_deadline_ends_at_its_barrier_closes_its_slot`).
- *What bounds a lost forward* (CP-T1.8, lanes V15 and V18; an event since V18). A holder's forward lost on the way
  leaves the slot without its event: nothing after the forward reaches the leader for it, and the holder is live, so
  nobody suspects it. Lane V15 measured that wait on real time (three members in one process, relayed by the test
  pump, which lost member 3's forward): the leader's other writes waited the holder's whole 10 s deadline. Since lane
  V18 a follower's forward is followed, in the same drive and so on the same ordered link, by a close: a barrier marked
  a read's (`Actor::close_behind`, the second barrier a write that forwarded nothing already sent). The leader steps a
  marked barrier at once and ends a slot its member holds `released` (`Slots::pass`), so a forward lost on the way
  holds the slot only until that close arrives. A close behind a forward that arrived has nothing to end and its
  answer is read by nothing (the member's own read state for it matches no request and is dropped), so the leader
  consumes it unstepped: it knows it as that member's close by the request identity of the last forward it took from
  the member, whose serial it follows by one (`follows`), in the same term and incarnation. No other barrier has that
  serial, since an owner names each request once and makes none between its forward and its close. The wire is
  unchanged: a leader of any version, and a leader that missed the forward, steps the close as the read it is.
  Two designs were named by lane V15, and lane V18 measured what each costs a follower's write on the normal path, on
  the driven harness with no loss (records a write, both classes). The close behind every forward: 1 more record a
  write (the close; before the leader consumed it, 9.4 more, a read round's). A forward sent again when the
  transport reports the link reset or the record refused: no more records, but a copy of the forward's entries kept
  for each write in flight (4,133 bytes here), a report from each host's transport, and a typed drop of a copy at the
  leader. The close was built: it needs nothing from a host, adds one small record, and its bound is the close's
  arrival at the leader. What it does not bound: a loss of the whole `Ready` that held both (a link reset between
  them), which the deadline or the detector still bounds. Numbers: bench/records, lane V18.
- *What a slot holds* (Q1). Everything the leader would append between the holder's base and its retry: its own
  writes and floor sessions (`prepare` defers them, `slot_deferred`), its class entry (`propose_class`), and other
  members' forwarded proposals, held after the sender and origin checks. A change of members or a hand-off ends the
  slot `released`, since membership doesn't wait on one member's retry; no slot starts while either, or a bootstrap,
  is under way. The forwards stepped at a slot's end were mostly prepared on an older base, and are refused: correct,
  since each such member then joins the queue (Q1 d).
- *The holder's barrier* (Q2 b). A ReadIndex answers the leader's commit, not its last index, and a follower whose
  progress is probing or paused may not have been sent the entries between. So the leader steps the holder's
  ReadIndex only once its commit reaches the last index it had as the slot began. It appends nothing after that, so
  the commit gets there. Every write a follower makes then prepares at its log tail: the floor session's rule, now a
  follower's every write's (`Actor::tail`).
- *The leader's turn* (amphora-owner-t1-g-slot-878285a-20261111). A turn whose write is refused is a turn in name
  only: without the rule below, every write the driven runs made in the leader's turn was refused (29 of 29 in W2's
  first seed), which inverts the starvation onto the leader. So in its turn after a slot, the leader prepares only
  once it has applied its own log through the last index it held as its barrier passed. That index is the holder's
  entry and the forwards stepped at the slot's end. Other members' forwards stay held through the turn, until the
  leader's own write is appended, or until the next start finds it has none to make. A second forward from a member
  held in the turn ends the turn. So the turn's write follows those entries and nothing else, and none was refused
  in any W2 run. A turn the leader has no write for passes only to a slot that begins: with no barrier waiting it
  stays owed, and only the forwards it held go, so the leader's next write still prepares behind the holder's entry
  (CP-T1.8, lane V13: given up at once, the leader's next write prepared on its applied state behind the holder's
  uncommitted entry, and was refused stale, 1 to 4 a run at 32 spread writers in trace r1814). Outside a turn the
  leader's writes keep today's rule. A general tail rule at the leader is a
  separate question: in the driven runs it refused the leader at most once in a row, against up to 8 without it.
  But two floor tests, `a_raise_beside_a_change_holds_through_a_lost_lead` and
  `a_raise_whose_base_is_joint_is_refused`, rest on a leader write prepared beside an entry in flight, and the
  change is beyond G's. It is raised as a finding, not decided here.
- *More than one starving member* (point 2). A queue, each member at most once; slots go to the queued members in
  the order their barriers arrive, each barrier waiting at the leader until its turn. Between two slots the leader
  gets its own turn: one preparation, if it has a write to prepare, before the next slot starts. So the leader waits
  at most one slot between its writes, and a member's barrier waits at most (members − 1) slots. A second forward from a member
  whose first is held ends the slot `released`, and both are stepped in order (Q1 a), since stepping only the first
  would append an entry ahead of the holder's retry. It is a new write: each owner forwards one at a time, so the
  first one's caller has been answered by then.
- *Elections and members* (point 1). Slots are leader-local and belong to one term. When the term changes or the lead
  is lost, the slot ends `released`, its holds and the waiting barriers step into the core as they would have on
  arrival (today's "A forward that meets an election"), and the queue is forgotten. A change of members or a hand-off
  does the same within the term. A member that leaves the configuration, or that the host's detector suspects,
  leaves the queue, its waiting barrier steps, and its slot ends `released`.

**The slot's length is learned, not picked** (Q3; Ada's rule, 2026-11-11). It is learned the way the quorum patience
learns quorum gaps (`patience`), and adds no number. For each member, the leader measures the gap from the start of
that member's slot to its next forward, and keeps the longest gap of this generation and of the one before
(each generation as long as the member's last two learned gaps were apart: "Decision (lane constants): generations
learned where they run"). A member's slot is the larger of those two. A retry that arrives after its slot expired
is still measured, so an expiry teaches the next slot rather than censoring it. Before a member's first measured gap,
its slot is the core's election timeout in the owner's ticks (`election_tick × TICK`), the derived first value.
The election timeout is also every slot's shortest (CP-T1.8, lane V13): a learned gap is an estimate, and a live
holder's next retry outruns it, after which the leader appends first and refuses the retry. Lane V13's trace
(r1814, 32 spread writers, both classes, two rounds) found 148 of 155 stale forwards were such a slot, ended at its
learned length (37 to 47 a run) while its holder's forward was on its way. So a slot ends by time only once its
holder is as late as the core takes a member for gone, and a gap longer than that still lengthens the next slot. No
number bounds a gap: a gap over which the host's detector suspected its member is refused, typed
(`slot::Unmeasured::Suspected`), logged (`write_slot_unmeasured`) and not learned: that member was gone, not slow. The
detector's verdict is learned where it runs; the slot no longer borrows `patience::QUORUM_CEILING`, a tail measured
once on one host (Ada's word, 2026-11-21: such a value is picked). TICK and the twenty-tick election timeout are the pinned core's
documented tick mode, not measured. They are noted for amphora-constants, and the slot inherits them only as its
first value.

**Why the prototype's runners still retried 4 to 8 times.** (a) It had a single slot, which the last refused member
overwrote, and nothing held the other members' forwards, so kiln's two runners refused each other in turn. (b) Its
length was a fixed 200 ms. (c) It held the slot from the leader's apply. The queue and held forwards close (a), the
learned length closes (b), and the queue at append with the held barrier closes (c). The `outcome` label tells (a) and
(b) apart in a run: a slot lost to time ends `expired`.

**Bounds.** The queue, the waiting barriers, the learned gaps and the held forwards are each at most one per member
of the configuration (at most the group's member bound): the owner keeps them to its members each step (`Slots::keep`). A second
barrier from a member whose first still waits steps the first, and a second forward from a held member ends the slot
or the turn. The held messages number at most (members − 1)
forwards plus one ReadIndex per member. Each keeps its admission reservation, so its
bytes, at most `MESSAGE_BYTES` each, stay charged to the inbound queue (`QUEUED_BYTES`) until stepped. The `ready`
queue holds what one end released and is drained in the same step.

**Metrics** (CLAUDE.md section 10), in the replica meter (`meter::REPLICA_METRICS`), names sent to Kiln Metrics under
`amphora-g-slot/names/v2`:
- `amphora_replica_write_slot_holds_total`, a counter, by `outcome`, a closed set (`meter::SlotEnd`): `forwarded` (the
  holder's next forward arrived and was stepped first), `expired` (its learned length passed first), `released` (the
  lead or term ended, the member left or was suspected, a change or a hand-off began, or a held member forwarded
  again);
- `amphora_replica_write_slot_held_seconds_total`, a counter: the seconds the leader's own writes were held for
  slots;
- `amphora_replica_write_slot_length_seconds`, a gauge, leader only: the learned length of the slot the leader last
  began, 0 before its first; it sits beside `amphora_replica_quorum_patience_seconds`, learned the same way.
No labels from Amphora besides `outcome`; kiln adds `db` and its machine labels. Each end is an event on
`amphora.replication`, `event = "replication.write_slot"` (debug), with the fields `member`, `outcome` and
`held_seconds`, attributes and never tags; kiln takes `amphora.replication` at WARN, so it stays a plain log line.
What a slot held and a lost lead discarded is the event `replication.write_slot_discarded` (warn), with the counts
`forwards` and `barriers` (amphora-owner-t1-g-slot-fc28e2d-20261112). A held record the core refuses as it is finally
stepped is `replication.write_slot_step_refused` (warn), with `from` and `refusal`. Both are warn, with no counter,
because the Ok a held record's receipt gets says only that its owner processed the wire record. It never tells the
origin's caller that its write was taken: that caller is answered by the write's apply, or UnknownOutcome at its
term change or deadline, so neither event hides an acknowledged write. Agreed with Kiln Metrics under
`amphora-g-slot/events/v1`.
Dashboard rows, in the group **Amphora replicated class**:

| panel | PromQL | kiln |
|---|---|---|
| Write-slot holds, by outcome, stacked bars | `sum by (db, outcome) (rate(amphora_replica_write_slot_holds_total[5m]))` | `sum:amphora_replica_write_slot_holds_total{$host} by {db,outcome}.as_count()` |
| Time held (share), % | `100 * sum by (db) (rate(amphora_replica_write_slot_held_seconds_total[5m]))` | `100 * sum:amphora_replica_write_slot_held_seconds_total{$host} by {db}` |
| Learned slot length, s | `max by (instance, db) (amphora_replica_write_slot_length_seconds)` | `max:amphora_replica_write_slot_length_seconds{$host} by {host,db}` |

**Requirements and tests.** AC-T1.8.W1 (docs/requirements.toml):
- T-T1.8.W1, `a_refused_follower_write_lands_on_its_next_try_under_the_slot`, with its control
  `todays_rule_refuses_a_follower_twice_in_a_row_where_the_slot_lands_its_retry`, an interleaving the test builds with
  held forwards. The randomized run can't be its own control: its interleaving follows the log's own I/O threads, so
  whether today's rule starves its follower is the host's timing, not the seed's. With each write taking a
  millisecond of real time, the same seeds gave different counts in 9 runs of 9, and the Linux gate at load 25 to 50
  found no starvation;
- T-T1.8.W2, `two_followers_and_a_leader_writing_steadily_all_commit_within_their_deadlines`, which also asserts that
  no write the leader made in its turn after a slot was refused, and that it took some;
- T-T1.8.W3, `a_follower_retry_racing_the_slots_start_lands_on_its_next_try`, red with the tail rule alone;
- T-T1.8.W4, the core's own tests in `database::slot` (the queue and turn, the held forwards, a second forward, expiry
  and a late retry learned, the ceiling, generations, the term and members, the held barrier).
W1 and W2 run Elle's list-append checks (f21) on every history: replicas equal, each list its serial replay, and no
G0, G1c or G2 cycle.

Falsified by:
- a non-serializable history under the slot, on the driven harness or in kiln;
- a follower's write refused more than (members − 1) times in a row under steady writes, or kiln's `write_again`
  above that, once the learned length has a generation of measurements;
- an `expired` share of a member's slots above 1/(n + 1) beyond its binomial 99% interval, where n is the number of
  that member's retries measured in the generations its length rests on. The longest of n exchangeable gaps is
  exceeded by the next with probability 1/(n + 1) (the rank of a new draw among n + 1 is uniform; David and
  Nagaraja, *Order Statistics*, 3rd ed., Wiley, 2003), so a higher share means the retries aren't exchangeable
  across a generation and the learned length doesn't fit them;
- the leader's held seconds, as a share of its time, costing it more of its write rate than the model's 0.32 for G
  (bench/records/2026-11-07-write-starve-model.md) at the release benchmarks' rates and round trips;
- a leader that holds its writes past a member's learned length for a write that never comes, or at all for a
  member that never comes back after its refusal.

## Decision (lane follower-reads): Follower reads at a closed time (2026-11-21, G13 step 4, kiln goal 80d4cf5e)

CP-T1.10 asks for follower reads "after ReadIndex, or at bounded staleness" (AC-T1.10.3: p99 at most 2 ms). A local
read on a replica ("A local read on a replica", above) already answers without the leader, but says nothing of *when*
the state it saw was the group's. This decision gives every replica's state a time, so a follower read can say the time
it read at and refuse to answer older than a time its caller asks.

### How CockroachDB does it, and what carries over

CockroachDB closes timestamps (Taft et al., SIGMOD 2020, §3.3 and §4.3): a range's leaseholder promises no write will
commit at or below a closed timestamp, carried in its Raft commands and, for idle ranges, a side transport; a follower
that has applied up to that command serves MVCC reads at or below it. Its closed timestamp lags now by a target
duration so that transactions whose timestamps were taken earlier aren't pushed. Spanner's safe time is the same idea
for Paxos groups (Corbett et al., OSDI 2012, §4.1.3). Two of its parts don't carry over, for reasons in Amphora's own
design:
- **No closed times from leases.** A promise made outside the log (a heartbeat, a side transport) binds the next
  leader only through a lease its followers grant on a clock of bounded rate ("Decision (W16A-2): leases a follower
  grants", below), and those answer a leader's own linearizable reads only: a time is still known only from
  committed entries, so a deposed leader in a minority closes no time a new leader writes under.
- **No lag needed at the leader.** CockroachDB's target lag exists because a transaction's timestamp is taken before its
  commit. Amphora's leader prepares one transaction at a time and proposes it at once ("Resolved transactions", the
  base fence), so the order of the log is the order of time: an entry can close its own time.
- **No MVCC history in a replica.** A replica holds one state, the one after its last applied entry, so a read is
  answered at that state's time, never at an arbitrary earlier one: CockroachDB's bounded-staleness reads
  (`with_min_timestamp`), which read at the follower's closed timestamp if it is new enough, not its exact-time reads.

### The decision

- **Stamps.** Every entry an owner proposes (a resolved transaction, a class entry, a seed's chunk) is stamped with its
  proposer's wall clock: the prefix `amphora.time.v1\0`, a `u64` of microseconds since the Unix epoch, then the entry
  (`replication/closed.rs`). An owner's wall clock is the system's when it started, moved on by its own clock (`wall`
  plus the owner's time since it started), so its stamps never go back within one opening. The room for a stamp comes
  out of the entry's room (`Actor::entry_room`).
- **Times.** Applying entry *i*, every member computes the group's time *t(i)* = max(stamp(i), *t(i-1)* + 1 µs). An
  unstamped entry that changes state (from a binary before stamps) takes *t(i-1)* + 1 once there is a time; one that
  changes nothing (an election's empty entry, a change of members) keeps it. The time is written in the entry's own
  transaction (`__amphora_closed`, made by the first stamped entry, so at the same index on every member and the page
  layout stays the same everywhere), and travels with images. It depends on the log alone, so every member computes the
  same times, and they rise strictly along the committed log whoever leads: a leader whose clock is behind its
  predecessor's has its stamps lifted (counted by the machine), never a time that goes back. Raft's leader completeness
  (Ongaro's dissertation §3.6.3) puts every committed entry, with its time, in every later leader's log.
- **Closed time.** A replica's closed time is the time of its last applied entry. The state it holds is exactly the
  group's at that time: every entry at or before it is applied (they come earlier in the log), and none after (times
  rise). A follower read (`Database::query_closed(at_least, until, f)`) runs on a local reader, reads the time as its
  transaction's first statement (which takes the snapshot, so the time is the state's own), and answers with the
  value and that time. If the time is earlier than `at_least`, it waits on its caller's thread for the owner's next
  published time (the owner publishes after each step and tells waiting reads), up to its deadline, refused Timeout past
  it and Fenced once the owner ends. Each wait is for a time later than the one last found, so the retries are bounded by
  the deadline.
- **The lag, measured.** Each time a replica's closed time moves, its owner samples how far it stands behind its own
  wall clock: replication delay plus the proposer's clock offset. `Database::follower_read_micros` is now less the
  nearest-rank p99 of the last 100 samples: a read asked at it finds its time without waiting at least 99 times in 100
  while the delays hold. The quantile is AC-T1.10.3's; 100 is the fewest samples whose p99 is not their maximum,
  1 / (1 - 0.99). Nothing is measured once and frozen: every replica learns its own, continuously. Refused before the
  first sample.
- **Standalone** (`Writer::Local`), a follower read is `Database::query` at the wall clock when it began: its writes
  carry no time. **An attached client's** is refused, typed, until the wire carries it (a new `Request` variant and
  `wire::VERSION` 7).

### Evidence

- `closed::tests`: the stamp round-trips; times rise strictly whatever the stamps (behind, equal, unstamped); the lag is
  the p99 of the last hundred and forgets older ones.
- T-T1.10.C1, `no_read_under_leader_changes_sees_a_version_past_its_time` (driven shell): three voters whose wall clocks
  stand an hour apart, the lead passed 1, 2, 3, 1, each writing three values, every member reading before and after it
  catches up. Every read sees 1..=k; a read at a later time never sees less; two at one time see the same; lifted stamps
  are counted, so the case where a new leader's clock is behind was exercised. With a time equal to its stamp alone,
  member 2's writes would read at times an hour before member 1's, with more rows: the check fails.
- T-T1.10.C2, `a_follower_read_waits_for_its_time_and_is_refused_past_its_deadline`.
- AC-T1.10.3's p99 is measured by `amphora-bench --cluster --shapes read` (the coordinator's run).

### What it costs, and the limits stated

- 24 bytes an entry, and one more row written in each applied transaction.
- **Idle groups.** A group with no writes has a closed time that stands still while the clock moves, so a read asked
  past it waits to its deadline. The fix keeps the log the only source of times: a replica whose read asks past its
  closed time proposes an empty stamped entry (forwarded to the leader like any follower's proposal), which closes the
  time at the proposer's clock in one commit. Not built in this change (left below).
- **Rollout.** A binary from before this change fences on the first stamped entry (its decode refuses the prefix), as on
  the class entry: every member of a group runs this binary before one of them leads (Ada's word, as for the class).

### Falsified by

- a follower read that sees a write whose time is past the time it answered with, or misses one at or before it;
- two members' times for one index that differ, or a time that goes back along the committed log;
- a follower read answered at a time earlier than its `at_least`, or past its deadline;
- `follower_read_micros` reads that wait more than 1 in 100 under steady replication delay (the lag is too short).

## Decision (lane follower-reads): Search over partitions (2026-11-21, G13 step 4)

CP-T1.10's "search fanned out over directory partitions" and AC-T1.10.4 (search p50 at most 30 ms over 1,000,000 events
on three nodes). Kiln's search is K0's: `SELECT … FROM events WHERE text LIKE '%word%' ORDER BY at DESC LIMIT n`. Its
rows are spread over partitions (groups), so one search is a search of each.

**Decision.** `amphora::search::fan_out` asks every partition at once, the first on the caller's thread and each other on
a scoped thread of its own (bounded by the partitions the caller holds), so a search takes about its slowest
partition's time rather than their sum; `amphora::search::newest` merges their answers, each newest first and cut to the
limit, with a k-way merge holding one row a partition and taking at most the limit (equal keys in partition order, so a
merge is the same every time). On a replicated cluster each partition is asked on this node's replica, at its closed
time (`Database::query_closed`), so a search reads no leader. Each partition answers at its own time: the merged answer
is each partition's state at a time it reports, not one snapshot across them (that is cross-group work, CP-T1.10's
transactions).

**Evidence.** `search::tests`: the merge equals the sorted union cut to the limit over 500 random shapes; every partition
is asked while every other is (each ask waits for all to begin, which asked in turn never happens). AC-T1.10.4 is measured
by `amphora-bench --cluster --shapes search` (three members of every group in one process, relayed by the bench as a
host relays them; the coordinator's run).

**Falsified by:** a search slower than its slowest partition by more than a thread's start; a merged answer that differs
from the newest rows of all partitions together.
## Decision (lane constants): one drive a step (2026-11-21)

Ada's rule: no picked numbers. `DRIVE_QUANTUM` (32) bounded how many times one step of the owner drove its replica
while the drive said there was more to do (`Driven::more`). No measurement made 32.

**What it bounds.** One step of the owner takes one input, ticks if a tick is due, drives, then keeps what waits
(deadlines, the floor, the class, the slots). A drive takes at most one `Ready` and applies at most one page
(hyper-durable's own quantum: its `owner.rs`, docs/durable.md section 7). Drives and inputs compete for the owner's
thread: a long run of drives holds inputs back, a short one holds the replica's work back.

**The decision.** One drive a step, and a step whose drive left more comes again at once, without waiting for an
input (`Actor::driving`, `run_loop`). The input queue and the replica's drives then take turns one unit each: deficit
round robin with every quantum at least the largest unit (one `Ready`), which Shreedhar and Varghese prove fair to
within one unit ("Efficient Fair Queuing Using Deficit Round Robin", SIGCOMM 1995, Theorem 4.5). It is also how
hyper-durable's own owner turns its replicas. No count is left.

**Cost.** A step's keeping (expiry, settling, the status it publishes) now runs once a drive where it ran once per
up to 32. `more` is true only while a write slot is free and a `Ready` is due, or while applies wait past a drive's
page, so the runs are short (the core's depth is 1). The batch's replicated benches measure it.

**Test.** `an_owner_drives_once_a_step_and_steps_again_while_more_waits` (T-DQ.1.1): over an election and 20 writes,
some step leaves more to drive for the next. A step that drives until nothing is left leaves none.

**Falsified by:** an input waiting more than one drive while the replica has more to drive; the replicated benches'
commit latency or throughput worse than at 4e74cee beyond their noise.

## Decision (lane constants): the owner's wakes (2026-11-21)

Ada's rule: no picked numbers. `POLL` (1 ms) was how long the owner thread waited on its input channel before it
stepped anyway: a poll, so the log's finished writes, its flushes and its deadlines were seen at the next poll, and
an idle owner woke a thousand times a second for nothing. No measurement made 1 ms.

**The decision.** The owner waits on a bell (`Bell`: a flag and a condition variable) and steps when it rings or when
its next deadline comes, whichever is first (`run_loop`, `Actor::deadline`). What rings it:
- an input queued (`ReplicaHandle::enqueue`, after the send);
- the last handle dropped (`Ring`, one for every clone, after their senders are gone), so the owner finds the channel
  closed; a clone's own drop rings nothing ("Decision (W40A)");
- the replication log's write or compaction done: the bell's own `Waker`, which hyper-durable hands to the store
  (`Store::submit`'s waker, woken when the write lands: its `hyperlog.rs`, `memory.rs`);
- a flush of the database's log done (the flushing thread, after its answer).
A ring before the wait is kept, so none is lost between the owner's look at its channel and its wait.

Its next deadline is its next tick, or sooner a deadline it holds: a queued or pending submit's, a change of members',
a hand-off's, the write slot's end. Everything else it checks by time counts in ticks (elections, heartbeats, the
quorum check, a bootstrap's hand-off), so is due at a tick. A step that drove and left more steps again at once, as
before ("one drive a step"). Nothing is left to pick: the waits are the events' own times and the deadlines'.

**What still waits for a tick.** A local reader given back and the host draining the outgoing queue don't ring the
bell: the owner sees them at its next step, at the latest its next tick, as it did at its next poll. The tick itself
(`TICK`) is the next constant this lane replaces.

**Tests.** `the_owners_bell_keeps_a_ring_and_its_waker_rings_it` (T-WK.1.1),
`an_owners_next_deadline_is_its_tick_or_a_sooner_held_deadline` (T-WK.1.2),
`an_owner_thread_answers_on_its_wakes_and_ends_with_its_last_handle` (T-WK.1.3).

**Falsified by:** a write, flush or input that waits for the owner's next tick to be seen (the replicated benches'
commit latency worse than at 954ee1d beyond their noise); an idle owner's thread waking more often than its ticks.

## Decision (lane constants): generations learned where they run (2026-11-21)

Ada's word (2026-11-21): a value measured once on one host and frozen into the code is picked. Two such values were
left in the quorum patience (`patience.rs`), and the write slot and the database log's restarts borrowed one of them:
- `QUORUM_CEILING` (165 ticks), the largest quorum tail of step 1's record on adacachy: a gap past it was refused as
  a voter gone, not slow;
- `GENERATION` (3,000 ticks), how long a learned gap was believed (one to two generations), chosen longer than step
  1's loaded runs went between gaps past the election timeout; the write slot believed its learned gaps for the same
  generations, and the log's restarts counted over a window of two of them.

**The decision.** Each window's generation is learned from its own events where it runs (`patience::Recurrence`): it
lasts as long as the last two of its events were apart, the first counted from the tick the window began to watch,
so what it learned is believed for one to two of its own recurrences: through each while the events recur, and it
lapses once they stop. Whose events:
- the quorum patience: each voter's own gaps past the election timeout, the gaps its patience covers, so each voter
  ages on its own (`Answers`, a generation a voter);
- the write slot: each member's own learned retry gaps (`slot::Slots::expire`), on the owner's clock.

The log's restarts kept the fixed window (`log_bound::GENERATION`) here; the next decision replaces it. A window
learned from their own spacing was tried and fails its share test
(`restarts_made_when_due_keep_their_share_below_the_tail`): it feeds back on itself, since a window as short as the
restarts' spacing forgets a hold, so the next restart is due at once, and the spacing shortens again.
Gone, not slow, is the host's detector's verdict, as the write slot already ruled: a gap over which the detector
suspected its voter is refused (`patience::Unmeasured::Suspected`) and counted in
`amphora_replica_quorum_patience_refused_total`, its help line now saying so.

**What it costs.** A lone stall after a long calm is believed for as long as the calm was; its size, not its
belief's length, bounds what a cut-off leader waits (the patience is the gap less the election timeout). A host
whose detector never suspects a voter that was cut off, under pre-vote (no term moved), teaches the gap the cut
lasted; the detector's verdict is the owner's only word on that.

**Tests.** `a_recurrence_is_the_time_between_its_last_two_events`,
`a_gap_is_believed_for_one_to_two_of_its_voters_own_recurrences`, `a_suspected_voters_gap_is_refused_and_not_learned`
(T-GN.1.1); `a_learned_gap_is_believed_for_one_to_two_of_its_members_generations` (T-GN.1.2);
the driven patience tests,
`the_quorum_patience_and_its_refusals_are_counted_for_the_host` now refusing a suspected voter's gap.

**Falsified by:** step 1's measurement re-run with the learned windows in force, with more quorum-check step-downs
than with the fixed window; a leader that keeps a patience after its voters' stalls stopped for two of their own
recurrences.

## Decision (lane constants): a generation of restarts ends once it covers its spend (2026-11-21)

`log_bound::GENERATION` (3,000 ticks, the quorum patience's old window, measured once on adacachy) set how long the
database log's restarts were counted: a picked number by Ada's word. A window learned from the restarts' own spacing
fed back on itself (the decision before). **The decision** (GN.2): a generation runs from one restart to the restart
made once it alone covers its own spend at the quantile: its held, its base tail and the next restart's guess,
strictly below 1 - q of the entries it applied. That restart begins the next generation, and the one it ended is
forgotten: it paid for itself, so forgetting it never makes a restart due, and a calm stretch banks no restarts for
later. A restart made before (past the log's room, disk before latency) counts into the same generation, so its
spend is paid before the next is due. The guess is the worst of the last 1 / (1 - q) holds (a thousand at the p99.9,
a bounded monotonic queue): it falls back once a large hold is that many restarts old. No time enters: the owner's
tick no longer touches the count.

**What it costs.** Restarts are spaced by each generation's own spend, not by a window's slack: on the share test's
load 64 restarts against the fixed window's 182, each still within the tail.

**Tests.** `a_generation_ends_once_it_covers_its_spend_and_is_forgotten`,
`the_guess_is_the_worst_of_the_last_thousand_holds` (T-GN.2.1); the share test,
`restarts_made_when_due_keep_their_share_below_the_tail`, over the generation a restart ended and the one it began;
the owner's `the_first_restart_is_free_and_the_next_waits_on_its_share`.

**Falsified by:** the restarts bench (AC-T1.4.3, restarts on against off) with p99.9 moved more than with the fixed
window; a restart's hold larger than every one of the last thousand pushing the share past the tail in a run.

## Decision (lane constants): the owner's tick pace (2026-11-21)

Ada's rule: no picked numbers. `TICK` (10 ms) was the replicated owner's period between ticks, so its core's twenty
ticks made a 200 ms election timeout and its two a 20 ms heartbeat on every host and every network, whatever its
paths measured. No measurement made 10 ms.

**The decision (TP.1).** The owner learns its period where it runs (`database/pace.rs`) and derives it by the
vendored hyper-raft's own law (`docs/timing.md` §2.1–§2.3 there):
- each voter's round trips, from the replication messages' own sends and answers: heartbeats, pre-votes and votes,
  none of which touches the voter's disk; a request is timed only once every earlier one to that peer is answered
  (Karn and Partridge 1987), and the smoothed estimator is RFC 9002 §5.3's (`hyper_timing::ExchangeRtt`);
- the flush a vote waits for: the mean of the replica's vote writes (hyper-durable's `Replica::flushes`), or before
  one the mean of its log writes (`Output::flushed`), as hyper-durable's own `Replica::measure` takes them;
- the leader's link: the lateness of each heartbeat at a follower, or each answer to one at the leader, past the
  interval its heartbeats leave at, folded for the term (a new term is a new link);
- the timer's granularity: the lateness of the owner's own timed waits (`hyper_timing::Lateness`).
From them hyper-timing's ballot and split-vote span (`Ballot::measure`, `Ballot::span`), the margin that minimizes
the group's unavailability on the link's arrivals at the heartbeat interval (`arrival_detector_at`, the MTBF the
Jeffreys one of the owner's own exposure, `Exposure`), the election timing (`ElectionTiming::derive`) and the period
at which the core's fixed tick counts cover it (`TickPace::derive`), no finer than the timer's granularity and with no
ceiling picked. It is derived once an election timeout, the ticks the core draws each timeout over. The write slot's
bounds, the owner's session lease, the quorum patience's gauge and the bootstrap hand-off's retry read the pace in
force.

**The start state.** Before a quorum's paths, the timer and the link are measured, the pace is hyper-timing's
`TickPace::floor`, "the pace with nothing measured: the configured period" (hyper-timing's lib.rs): the 10 ms the
owner opens with, so a group can elect its first leader, whose votes are the first round trips measured. Once
measured, it bounds nothing: the period goes below it on a near network and above it on a far one.

**What is left.** The core's tick counts (twenty for an election, two for a heartbeat) are hyper-raft's `Config::new`,
raft-rs 0.7's defaults: a core in tick mode fixes them when it opens (`TickPace`'s premise), so the measured period
carries the time. Deriving the counts themselves means moving the owner to the core's elections by suspicion
(`Elections::Suspicion`), which take no ticks. The owner's exposure counts only since it opened: its restarts and the
group's failures are not stored.

**Tests.** `election_tick_an_answer_times_its_own_request`,
`election_tick_a_request_sent_behind_unanswered_ones_waits_for_their_answers`,
`election_tick_a_peer_the_core_takes_for_lost_starts_its_count_again` (T-TP.1.1);
`tick_the_pace_is_the_start_until_a_quorum_the_timer_and_the_link_are_measured`,
`tick_the_pace_follows_the_measured_election`,
`tick_a_new_term_measures_its_link_afresh_and_a_member_that_left_is_forgotten` (T-TP.1.2); the driven election,
patience and lease tests, which read each owner's pace instead of assuming 10 ms (T-TP.1.3).

**Falsified by:** a multi-node group on real clocks whose leader steps down or whose followers campaign more often
with the learned pace than with 10 ms; a failover p99 past the requirement's 1000 ms where 10 ms met it.

## Decision (lane constants): the compaction's expansion learned where it runs (2026-11-21)

Ada's rule: no picked numbers. The replicated owner compacted its raft log once it held 128 MiB of applied entries,
on every host and for every database, whatever an image or a replay cost there. No measurement made 128 MiB, and the
machine reported no image size (`image_bytes` was none), so hyper-durable's own rule could not run.

**The decision (CT.1).** The log is due by Ongaro's rule (thesis §5.1.2, "When to snapshot": once the log exceeds
the previous snapshot times an expansion factor), as hyper-durable's `Replica::compaction_due` weighs it, with its
wait for a member still taking what was applied. The factor is the owner's (`database/compacting.rs`):
- the machine reports its image's bytes: the pages it opened with (`StateMachine::image_bytes`), and after the first
  compaction hyper-durable weighs the image it made;
- the owner times each image it makes (`Replica::compact`, the image's bytes from the machine) and each drive that
  applied entries (the applied entries' bytes as the core counts them, `EntryRef::encoded_bytes`), on its own clock;
- each cost is a ratio of decaying sums, nanoseconds over bytes, the sums kept at seven eighths at every sample: RFC
  6298 §2's gain (Jacobson 1988), weighted by each sample's bytes, so it follows the host and its load;
- the factor is the image's cost a byte over the replay's, raised to the whole factor the rule takes. The log is the
  rent and the image the price: compacting once replaying the log would cost as much as making a fresh image is ski
  rental's break-even (Karlin, Manasse, McGeoch and Owicki, SODA 1990), within twice the best in hindsight. Raised,
  never rounded down, so no compaction comes before the break-even.
A compaction still runs at once while the log stalls admission for room: it is what frees it.

**The start state.** Before both costs are measured, and for a sample below the clock's resolution, the factor is
one: with nothing measured a byte of log costs a byte of image, whose break-even is the log at its image's size.

**What is left.** A configuration change's entry is not counted in the replay's bytes (it is applied
by `apply_change`, rarely).

**Tests.** `compaction_the_factor_is_one_until_both_costs_are_measured` (T-CT.1.1),
`compaction_the_factor_is_the_image_cost_over_the_replay_cost` (T-CT.1.2), `compaction_samples_weigh_by_their_bytes`
(T-CT.1.3), all in `database::compacting`; the driven compaction tests of `database::replicated` (T-CT.1.4).

## Decision (lane constants): an envelope is what its encoding adds (2026-11-21)

Ada's rule: no picked numbers. A replicated command and an image were each bounded by their pages' budget plus
`ENVELOPE_BYTES`, a mebibyte for what their encoding adds, which nothing measured or derived.

**The decision (EN.1).** The envelope is what postcard's encoding adds to the pages, at the most, from its wire format
(`replication.rs`): a declared baseline's prefix and its declaration (a varint node and a 32-byte identity), a
prepared transaction's base index and term (varints, ten bytes at the most), the page list's length (a varint) and
each page's id (a `u32` varint, five bytes at the most) and length (the page size's varint), for as many pages as the
budget holds at the one page size `validate_pages` admits. So a command's envelope is a few bytes a page (57 KiB over
its 32 MiB), an image's the same over its budget, a test's lowered budget included. A read set still rides in what
a command's entry leaves of its bound, or the write goes without one, as before: a write near its whole budget now
goes without one sooner.

**What is left.** `SNAPSHOT_BYTES`, the image's own budget (256 MiB), is the seam owner's ruling (c): a memory bound
from the process memory budget's room for one image (done: "Decision (lane constants): an image is bounded by the
memory budget's room for one", below; SB.1). The transport's own framing past
an entry (`replicated.rs`'s `MESSAGE_BYTES` and `WIRE_BYTES`, two mebibytes each) is the owner's queue piece's.

**Tests.** `envelope_a_command_at_its_widest_fits_its_bound_exactly` (T-EN.1.1),
`envelope_an_image_at_its_widest_fits_its_bound_exactly` (T-EN.1.2), `envelope_varints_take_seven_bits_a_byte`
(T-EN.1.3), in `replication::envelope_tests`.

## Decision (lane constants): an image is bounded by the memory budget's room for one (2026-11-21)

`SNAPSHOT_BYTES`, a picked 256 MiB, bounded every image a replica made, fitted, installed or took as a baseline, and
the reshard directory's images. The seam owner's ruling (c): an image is held whole in memory until snapshots
stream, so the memory it may take bounds it.

**The decision (SB.1).** `replication::image_room` is the process memory budget's room for an image (store.md,
"Decision (lane constants): one process memory budget"; MB.1), read again at every image made, fitted, installed,
captured or received as a baseline, and kept by the directory. Where the budget can't be read the image is refused
typed (`Unavailable`), or the directory's machine fails, never a fallback. A replica's database log leaves that room
free on its filesystem (`log_bound::log_room` takes it as an argument). A machine's carrier may bound it lower
(`Machine::set_snapshot_bytes`): the replicated owner's command queue holds back room for one wire record's image
(`WIRE_IMAGE_BYTES`), so that owner's image is the smaller of the two.

**What was left.** `WIRE_IMAGE_BYTES` (256 MiB), the owner's queue's split, went with `QUEUED_BYTES` ("Decision
(lane constants): the queue bounds by drain rate"; QB.1).

**Tests.** `image_room_tests::sb1_an_image_is_bounded_by_the_memory_budgets_room_for_one` (T-SB.1.1);
`log_bound::tests::a_log_takes_its_file_and_an_equal_share_of_what_is_free_past_one_image`, the image's room passed in
(T-SB.1.2).

## Decision (lane constants): the queue bounds by drain rate (2026-11-22)

The replicated owner's queues were bounded by picked numbers: the command queue at 512 MiB (`QUEUED_BYTES`, with a
second copy for the local writer's queue in `database.rs`), the outgoing queue at 512 MiB and 4096 messages
(`OUTGOING_BYTES`, `OUTGOING_MESSAGES`), and the image one wire record carries at 256 MiB (`WIRE_IMAGE_BYTES`).

**The decision (QB.1).** A queue holds what its reader takes in an election timeout: what waits longer is older than
the time in which the group elects another leader, so holding more serves no one. Each queue's drain rate is measured
in bytes and messages a second, the outgoing queue's in `ReplicaHandle::drain` (its reader the host) and the command
queue's at the owner's intake, each a decaying ratio of sums with RFC 6298's gain of 1/8, as the compaction's costs are
(CT.1; `database/drain.rs`). An interval counts when the queue held work at its start or its reader took some in it.
The time weighed is the time the queue held work (lane constants-K3, 2026-11-23): an interval ends the moment its
reader finds the queue empty (`Drain::dry`) and the next begins when work comes (`Drain::came`). Weighed over the time
the reader waited too, the rate was the rate work came at, and a bound learned from it refused a burst the reader takes
at once (driven tests' wire records `Full` at 10 inputs). A stall, work waiting and nothing read, still counts at a rate
of zero, and the busy intervals after it raise the rate again: a rule that drops every interval in which the reader
ran dry (BBR's application-limited samples) instead holds the bound at its least after one stall, and BBR's raise-only
rule settles back near the rate work comes at. What a reader takes within one tick of a driven clock is weighed over
no time, never over the empty time after it. The command queue's owner marks both moments at its intake. The outgoing
queue's host drain does not yet: its host thread reads no owner clock, so it needs a time-stamp for the moment it ran
dry before it can (T-QB.1.16).
The queue holds work while inputs wait in it to be taken, in its channel or behind QB.2's pause, and only then
(lane replicated-K6): a write, a change or a hand-off the owner took and still holds keeps its bytes charged but
waits for no reading. Counted as work, a leader's change waiting at its barrier while its clock moved a second at a
time weighed each second as reading time, and the leader alone learned a bound of 2 inputs, refusing records its
followers admitted by the hundred million (`a_change_past_its_deadline_answers_what_its_stage_knows`, T-QB.1.17).
The election timeout is learned too: `election_tick` periods of the owner's measured pace (TP.1). The bounds are read
again at each tick of the pace (`Actor::rebound`), where the queues' bytes are charged to the budget (`Budget::take`).
- The outgoing queue holds the lesser of its host's rate times that timeout and the memory budget's room for queues
  (MB.1), at least a record to each peer (one broadcast: a leader's heartbeats or appends), and the room before any
  drain is measured. A bound below one broadcast would shed a record of every broadcast.
- The command queue's bytes are the budget's room for queues. Application calls hold that room less one wire record's,
  so that calls waiting for a leader cannot block the wire record that finds one. A wire record's image is the
  budget's room for one (SB.1), held inside the command queue's bound.
- Application calls were also counted (`Control::call_bound`): no more than the inputs the owner takes in an election
  timeout at its learned message rate (`Drain::bound(..).messages`), at least one, and never more than the queue's
  slots less one, so that a wire record always finds a slot. They are not counted apart since lane perf-A11, and take any
  of the queue's inputs but the last.
- A call was charged its worst case (`REQUEST_MAX`, 32 MiB), while the intake's byte rate is learned mostly from small
  wire records. A byte bound learned from that rate fell to one call and refused a change of members queued beside it
  (`every_falsifier_of_the_floor_holds_under_a_nemesis`). So calls are bounded in count by the rate and in bytes by the
  room, never in bytes by the rate. A call past either waits for room (lane perf-A26, below); refused at its deadline, it
  is `Full` at the bound it is past.

The local writer's queue has no election: each request it admits is charged to the budget's room for queues, refused
`Full` at that room.

**Amendment (lane perf-A26, 2026-11-24): a call waits for the command queue's room; its own counts refuse none.**
Ada, 2026-11-23: every request's memory is charged by its real or declared size, waits wake on events and never on
timers, and no write is refused under load. A write waits for the memory budget's room (lane perf-A21), and the
queue's bounds then refused it at once, the budget far from full: 4,096 writers at one leader were refused 1,001 times
(`Full` at 23 to 2,794 inputs; replicated class, main 6c54b2cb), 1,024 of them 70 times, and none at V13's 32 and 128
spread writers (bench/records/2026-11-23-adacachy2-perf-cross.md, lane perf-A26). What each bound protects, and what
it does now:
- The count of inputs in the owner's channel (`Control::commands`) bounds how long a wire record waits behind what came
  before it: at most what the owner takes in an election timeout. The memory budget gives no such bound: its room holds
  millions of small calls, and a heartbeat behind them comes after the election it was to prevent. The bound stands, and
  a call it has no place for waits for one: the owner taking an input from its channel is the event that makes it.
- The calls' bytes (`Control::called`, the queue's room less a wire record's) keep room for the wire record that finds a
  leader while calls wait for one; the budget admits writes up to its whole room. The bound stands, and so does the
  queue's whole (`Control::admitted`); a call either has no room for waits for bytes given back. The calls' bytes, holding
  none, take one call larger than their bound (`within`), as a window that holds nothing sends one entry (hyper-raft's
  `Inflights::full`): a call the budget has room for never waits for room that nothing can make. Such a call leaves the
  queue a record that carries a command whole and its envelope (`Bounds::alone`; lane perf-A27, below), so its group's
  records enter beside it and an image waits for it; a call past that is refused `TooLarge` at once, as one past the
  budget's whole limit is.
- The count of calls the owner holds behind its prepared write or for a leader (`Actor::waiting`, held to the inputs'
  count) bounded nothing the bytes don't: each of those calls holds its bytes of the calls' room and of the budget, none
  of them stands before a wire record, and the line finds the soonest deadline in O(log N). It is gone; a write taken
  from the channel is never refused for it, nor one put back once its term moved (`Actor::requeue`).
- A wire record, a verdict and an attestation are refused at once as before: a record refused is a lost one, which raft
  sends again.

The calls that wait stand in line (`Line`), first come, first served, holding neither a place nor a charge: charges held
by writes the queue has no room for would take the images' and the caches' room, and the image's room is a wire record's
bound. Only the first in line looks, rung by each event that may make room (a place or bytes given back, the bounds
learned again), and the next is rung as it leaves, so an event wakes one thread however many wait. A call leaves the line
with its place, at its deadline (`Full` at the bound it is past), or with the owner's reason once its owner ends. A change
of members, a hand-off and a catch-up take a place that is free without a turn, so no line of writes holds off the group's
own changes. A write with its place charges the budget without waiting (`Budget::take`), and where that room went
meanwhile it gives the place back and waits for the budget again. Tested by the `a26_` tests (T-QB.1.18) and by
`unknown_leader_application_pressure_keeps_wire_admission_available` (A11's, whose refusal at once this replaces).

**Amendment (lane perf-A27, 2026-11-24): the line proved, and two rules of it put right.** The line and the queue's room
are `crates/amphora/src/database/replicated/line.rs`, which takes what it shares between threads from `super::sync`:
`crates/line-loom` compiles that file over loom's and runs every interleaving of a call's arrival, a place or bytes given
back, a wire record's arrival, the bounds learned again, a deadline, the owner's end and the budget's room going after a
place was granted (T-QB.1.19; every interleaving where that is at most some two million, at most two or three
preemptions where it is not). No wake is lost, no place is held twice, the first come goes first, a deadline always ends
a wait with `Full`, the owner's end wakes every call in line, nothing is left charged, and a wire record is admitted at
once whatever the calls do. Nine broken copies of the file each turn it red. Two of A26's rules were wrong:
- *First come, first served held to the line, not to the owner.* A call left the line as its place was granted, before it
  sent what the place was for, so the call behind it could send first: A26's own order test failed one round in three on
  main at load 50 (`left: [1, 2, 4, 3]`). A call now keeps its turn until it has sent (`Room::place_by`).
- *The largest call left room for a record without entries* (120 bytes), which a vote or a bare heartbeat is, but not
  what a group with a read under way sends: the leader's heartbeats and their answers carry the read's round (145 bytes),
  the read's answer an entry, and its commit a whole command's entries. A call that large starved its own group: at a
  leader it was never answered, its read's round refused; at a follower, its read's answer. It now leaves a record that
  carries a command whole (`MESSAGE_BYTES`), the largest of a group's records but an image. A heartbeat or a vote is
  processed in the step that takes it, as with no call held.
A call whose budget room went after its place was granted gives the place back, then its turn, so the call behind finds
it, and waits for the budget again (T-QB.1.21). A stress of the line from every thread runs under ThreadSanitizer
(T-QB.1.22).

**Amendment (lane perf-A28, 2026-11-24): a write that waits for the memory budget hears its owner's end.** A write waits
for the budget's room before it has a place in the queue (`Room::submit_by`, lane perf-A21), and the line's calls were told
of the owner's end while it was not: with the budget's room held by another use, a cut log disk, a fence or a crash left it
in `Budget::take_until` until room came or its deadline passed, then `Full`, though its owner had ended and could take
nothing. The wait now hears it (`memory::Ending`, held by the line and shared with it): it ends as the owner does with the
owner's reason, `Fenced`, as every call in line is, holding no charge (docs/design/store.md, "Decision (lane perf-A28)").
The same wait takes the frames and the decoded values of a member's `Q` requests (serve.rs), whose owner is that member's
replica. The models of the line and of the budget's wait (T-QB.1.19, T-MB.1.5) are in `scripts/gates.sh`.
- *A term change is no end.* The member that lost the lead forwards what its callers ask to the new leader, so a write that
  waits for the budget across a term change is answered by the owner it was asked of once the room comes (T-QB.1.23).
- *A record with no room beside a held call waits for that call.* A wire record is refused at once and raft sends it again,
  so an image the queue has no room for beside the largest call it holds alone is refused until that call is answered or its
  deadline passes: what bounds it. A call behind in line takes the place first (T-QB.1.24), so a steady line of calls that
  large holds an image back as long as it lasts; nothing changes that here.
- *A call that declares `REQUEST_MAX` on a small queue* stays refused `TooLarge` at once (lane perf-A27's choice, kept): what
  one call may hold alone is the queue less a whole command's record (`Bounds::alone`), so where the queue's room is under
  twice `REQUEST_MAX` (64 MiB and a few KB, from `queue_bounds`), no call declaring `REQUEST_MAX` fits beside the records
  its group needs, and refusing it at once costs its caller nothing a wait could make good. It is so in a group of one too,
  where no record needs the room: the bounds learned at open don't know the group's members.

**A bound that starts small grows before it fences.** A full outgoing queue fenced the owner. Now a queue past the
budget's room fences at once, since memory can't be lent; one past what its host drains in an election timeout fences
only once it has stayed past it for a whole election timeout, so that a burst at start, before any drain is measured,
waits for the host's drain to be measured and the bound to grow.

**What is left.** `MEMBERS` is the group's, stated in its log (lane constants-21, below); `COMMANDS` is derived
(lane constants-20). The
framing a wire record adds (`FRAMING_BYTES`) is derived (below). The image cap set on
the owner's machine is the wire record's room at open; the room read later bounds images through `image_room`.

**Amendment (QB.2, lane constants-17, 2026-11-22, not yet landed): past the outgoing bound, shed; don't fence.**
What the owner does once its outgoing queue is past its learned bound is one switch (`drain::Egress`) with three
candidates: `Fence` (the rule above, the control), `Shed` (drop the oldest records until the new one fits, count each,
and report its member unreachable, so raft sends again what the member lacks; etcd's rafthttp drops a message whose
peer's buffer is full and reports the peer unreachable) and `Pause` (no input and no raft step while the queue is at
its bound; the host's drain rings the owner). The default is `Shed`. In two driven tests whose relay is held while the
leader's clock moves, both fence under `Fence`, and under `Pause` the leader never steps down, because a paused leader
doesn't tick (`a_change_at_its_barrier_is_refused_once_the_lead_is_lost`). Both pass under `Shed`. A shed record is a
lost packet, which raft already tolerates; a fence ends the member, and a pause keeps a stalled leader in office.
A shed is made good by events (lane constants-19): a report of unreachable gives up the member's window, but a probe
already out waits for an answer, so raft would send again only on its next heartbeat tick, and never while a driven
test keeps time still (the likely cause of `a_change_past_its_deadline_answers_what_its_stage_knows` never
settling; not yet confirmed by a run). Now a shed marks a
resend owed (`Outgoing::owed`); the host's next drain rings the owner, and once the queue has room for a record to
each peer the leader beats (`Actor::resend`). Each member's heartbeat answer resumes its probe and brings the entries
it lacks. A follower's shed record is a lost answer, which its leader's heartbeat timeout makes good, as on a lossy
link. The
A/B scenario (`qb2_many_slow_one_stalled_for_good_by_egress`: every host slows at once, then the leader's host stalls
for good) is driven by events (lane constants-19: a round waits on a writing owner's bell, not a poll, and counts an owner
with more to drive as busy), and prints each candidate's numbers; its run of record is the coordinator's. Application calls are held to their own bound apart from the
wire records queued beside them (`Control::called`).

**Derivations for the numbers still picked.**
- `FRAMING_BYTES` is derived (lane constants-19), a format value: what a wire record adds past the command its one
  entry carries. That is the record's fixed bytes with its classic commit and checksum (`MESSAGE_RECORD_FIXED_BYTES`)
  and an incarnation and end (`MESSAGE_TOLD_BYTES`), counted for any record; the entry's fixed bytes
  (`ENTRY_FIXED_BYTES`, hyper-raft `wire.rs`); its context (the request identity `Actor::context` writes: four u64s);
  and what a prepared transaction's encoding adds to its pages (`replication::COMMAND_ENVELOPE`, EN.1). It was a
  picked 2 MiB. An image's record is framed apart (`image_framing(members)`): the record's bytes, the snapshot's
  presence, data length, index and term, and a `ConfState` of four sets of at most the group's member bound of eight-byte ids, beside
  the pages' encoding of its budget (`replication::image_envelope`). An image's cap is the most whose record fits a
  wire record's room (`image_within`).
- `unstable_entries` and `entries_per_message` are no longer overridden (lane constants-19). `hyper_raft::Limits::derive`
  derives them, the first from the memory stated over `size_of::<Entry>()` and the second from a message's payload
  over `ENTRY_FIXED_BYTES`. The memory stated is the budget's room for queues (MB.1), read at open, in place of the
  picked `64 << 20`. `pending_reads` is no longer overridden either (lane constants-20): `Limits::derive` takes it
  from the memory stated over `size_of::<PendingRead>()`, and every read asked comes through the command queue, whose
  inputs are bounded apart. `proposals` stays one, since one command at a time crosses ReadIndex.
- A leader's uncommitted bytes and a ready's committed bytes (`max_uncommitted_size`, `max_committed_size_per_ready`)
  are the budget's room for queues, at least one message (lane constants-20; were a picked 64 MiB each): both are held
  in memory beside the queues.
- A seed chunk's framing (`bootstrap::FRAMING`) is derived from its postcard encoding (lane constants-20; was a picked
  1024): the prefix, the declaration's node varint and 32-byte identity, and the offset, total and image length
  varints.
- `COMMANDS` is derived (lane constants-20). The command queue is an unbounded channel whose inputs `Control` counts
  (`Control::commands`), each held at enqueue to `Bounds::commands`: what the owner takes in the learned election
  timeout at its learned message rate (`Drain::bound(..).messages`), at least a call and a wire record, and no more
  than the budget's room for queues holds of an input's least in memory, its own envelope (`size_of::<Envelope>()`):
  a wire record may carry no bytes, so bytes alone would not bound the count. Before anything is measured, the room's
  envelopes. Calls are counted one fewer, so a wire record always finds a place. An input's place is given back when
  the owner takes it from the channel (`Reservation::taken`), as a bounded channel's slot was; waiting calls were held
  to the same bound until lane perf-A26, and are held by their bytes since. The pump's receipts in the tests grow to the bound (`Pump::receipts`). T-QB.1.6 tests the counts.
- Each queued input is charged its envelope (`ENVELOPE_BYTES`, `size_of::<Envelope>()`) against the queue's bytes,
  beside what it carries (lane constants-21): memory is counted once, in the bytes, and bounded once, by them, where
  before a count of envelopes and a byte bound that left them out together allowed up to twice the room. A change of
  members, a hand-off and a catch-up carry nothing past their envelope (were charged `size_of::<Input>()`), an
  attestation its name. The room held back for a wire record holds its envelope too. T-QB.1.10 tests the charge.
- `MEMBERS` (was 64) is gone (lane constants-21): see "The member bound stated once per group", next.

**Still picked in the replication code (lane constants-20's survey), each with what it should come from.**
- `max_inflight_msgs` (4) and `max_inflight_bytes` (64 MiB), the window to each member: now the control of an A/B
  (lane constants-21, "The window to each member", below).
- hyper-log's settings at open (`segment_bytes` 64 MiB, `max_segments` 16, `group_bytes` 512 MiB, `group_cache` 64 MiB,
  which `group_entries` now follows ("Decision (W47B)"), `queue_submissions` 16): the log's disk room (`log_bound::log_room`) and an image's
  share, the memory budget's room for caches, and the device's measured queue depth.
- `quiet` is now the learned election timeout (lane constants-21; was focal F17's picked 50 ms): the core's election
  ticks of the start pace at open, and of the learned pace at each repace (`quiet_period`, `Replica::set_quiet`), so a
  member a group takes for lost after an election timeout has stated what it applied by then. Tests that let an owner
  state its durable commit before it stops advance its clock a tick past it (`past_quiet`). T-QB.1.12 tests it.
- `TICK` (10 ms): to remove (below).
- `CHECKPOINT_EVERY` (25 ms, measured once on fedora): learned from this host's checkpoint costs, as `compacting`
  learns compaction's.
- The log device's alignment (4096): the device's logical block size, read at open.
- CP-T1.13 peer senders (QB.1, MB.1). Replace `serve::OUTGOING_MESSAGES` and its count-bounded
  `sync_channel` with a charge for each record's bytes against the process queue budget. The
  owner keeps each queued record until its peer's sender takes it. A producer whose record
  does not fit waits for a budget release until its own deadline. On expiry it receives a
  typed refusal and retains the record. QB counts throughput at the handoff to the peer's sender.
  An unreachable peer leaves records queued and producers can observe the refusals.
- `compaction::ENVELOPE` (81): stated as a format value; it could be worked out from the encoding as
  `COMMAND_ENVELOPE` is.
Format and requirement values, not picked: `PAGE_BYTES`, `FRAME_BYTES`, `U64_MOST`, `U32_MOST`, `LAG_SAMPLES` (the
p99 quantile's), `COMMIT_TAIL` (AC-T1.3.4's bound).

**To remove: event-driven (Ada, 2026-11-22).** `TICK`, `POLL` and `DRIVE_QUANTUM`, and any driver that wakes on a timer,
are to be removed, with that work driven from events, not given better intervals. The election and heartbeat
timeouts stay learned, since they are truly about time. Lane repl-measure-8 owns the commit path's timer waits
(`run_loop`, `deadline`, `Bell`).

**Tests.** `drain::tests::drain_nothing_measured_bounds_the_room` (T-QB.1.1),
`drain_bound_is_rate_times_election_timeout_within_room` (T-QB.1.2), `drain_bound_follows_the_reader_and_ignores_no_time`
(T-QB.1.3), `replicated::tests::queue_bound_a_burst_at_start_grows_before_it_fences` (T-QB.1.4),
`replicated::tests::t_qb_1_6_command_queue_inputs_counted_by_rate_within_the_room` (T-QB.1.6) and
`patience::tests::t_qb_1_7_a_leader_measures_the_members_its_core_was_opened_for` (T-QB.1.7).

## The member bound stated once per group (lane constants-21, 2026-11-22, not yet landed)

hyper-raft stops a member handed a configuration of more members than it was opened for (`Progress::apply`, "a
configuration of more members than the member was opened for"), so the bound is the group's, not a member's own. Lane
constants-20 weighed three ways to derive it and found each fails: the memory room differs between hosts, the members a
member is configured with differ between a founder and a joiner (a one-voter group could never add member 2), and a
format bound (about 1.6 million) would take megabytes of every image record. The rule now (`replication::members`):
- **Stated in the log, as the class is.** A bound entry is its own kind of log entry: the prefix
  `amphora.members.v1\0` and the bound as a little-endian u64 (27 bytes). The machine records the highest bound
  applied (`__amphora_member_bound`, part of the image), and a lower or equal one changes nothing, the same at every
  member because it depends on the log alone.
- **Opened with the log's bound.** A member opens its core with the bound its log recorded, and before any, with
  twice the members of the configuration it opens with, two at least (`members::first`): every founder opens with the
  one first configuration, so all hold the same bound, with room to grow. A member opened with more than its log
  recorded (a joiner told today's members) keeps the larger: a bound only rises.
- **Raised ahead of the change that needs it.** A change whose configuration would pass the leader's bound first
  proposes a bound entry of twice the bound, or the new member count if that is more (`members::grown`; doubling's
  amortized constant cost per member added, Cormen et al., "Introduction to Algorithms", 3rd ed., section 17.4), then
  the change behind it (`Actor::raise_members`). While a write is under way, the change waits (`Stage::Raising`) until
  it ends, as the class entry does, because the bound entry moves the point the write was prepared at.
- **Taken as the entry is taken.** The core raises its own bound as it takes an entry that states one, before the
  configuration changes behind it take effect: hyper-raft puts a configuration in force when its entry is appended,
  not applied, so raising on apply would come too late at a follower that takes both entries in one append. This is a
  vendored change to hyper-raft (`vendor/patches/hyper-raft/0006-…`): `Config::stated_members` is the owner's reader
  (`members::stated`), read as entries are taken at open as after, so a member reopened with a bound entry and the
  change behind it taken and neither applied opens in bound; and `Raft::grow_members` raises the tracker's, the fast votes' and the pending reads' bounds
  with it. The fast votes' bytes stay what the core opened with: a vote past them is dropped, and the leader commits
  by the classic track. An image installed brings the bound recorded before it, which the core then takes
  (`Actor::keep_member_bound`), and the voters the leader's quorum patience measures follow the core's bound
  (`patience::Answers::grow`), so a voter added past the old bound is measured.
- **What is still open.** A joiner that installs an image whose configuration names more members than its own opening
  bound fails in hyper-raft before the machine sees the image's bound. A joiner opened with the group's members today
  is in bound. Carrying the bound in the snapshot itself would close this; it needs a hyper-raft wire change,
  written up below ("The joiner's image and the member bound"), not built.
  A member whose core took an uncommitted bound entry that a new leader replaced keeps the higher bound; that only
  costs room. `IMAGE_FRAMING_BYTES` is now `image_framing(members)`, sized by the bound, read on the flushing thread
  as it rises (`Machine::members_shared`).
- **Tests.** `members::tests::t_qb_1_8_a_bound_entry_states_the_bound_and_growth_always_fits` (the entry, the first bound,
  and 2, 4, 8, 16 as a group grows to 9) and `replicated::tests::t_qb_1_9_a_one_voter_group_grows_to_five_then_nine_members`
  (driven: a voter grows its group to 5 members, then 9, beside a running learner that took the raising entries with
  the changes behind them, then reopens with the 16 its log recorded).

### The joiner's image and the member bound: the wire change it needs (lane constants-22, not built)

- **The failure.** `Raft::restore` (vendored `crates/hyper-raft/src/raft.rs`) rebuilds the tracker from the image's
  `SnapshotMetadata::conf_state` with `config.limits.members`, the bound the joiner opened with. An image whose
  configuration names more members than that fails there (`Tracker::new`, then `Progress::apply`: "a configuration of
  more members than the member was opened for"), before Amphora's machine restores the image and reads the
  `__amphora_member_bound` it records. `Config::stated_members` doesn't help: it reads entries as they are taken, and an
  image carries no entries.
- **The change.** The bound travels with the image's metadata, in hyper-raft's own record, so the core can raise its
  bound before it builds the tracker:
  - `SnapshotMetadata` gains `members: Option<u64>`: the bound in force at `index`, as the core held it when the image
    was made (its tracker's bound; the owner's `stated_members` reader has already folded every bound entry through
    `index` into it).
  - The wire (`wire.rs`, `impl Record for Snapshot`, kind 5, docs/raft.md section 3.1): a third presence bit,
    `HAS_MEMBERS = 1 << 2`, valid only with `HAS_METADATA`, and the bound as a little-endian u64 after the
    configuration. `body_len` adds 8 when present. A record without the bit decodes as `members: None`, so an image
    from an older member still reads. An older decoder refuses the new bit (`take_body` rejects unknown presence
    bits), so a group mixes versions only if the leader leaves the bit off until every member decodes it: hyper-raft
    has no capability exchange for that, so the bit is set only when the owner says so (`Config::image_members`,
    off by default), and Amphora turns it on once every member runs the patched core, in the same release as the
    member bound itself (which isn't landed either, so no Amphora group has mixed versions to cover).
  - `Raft::restore`: before `Tracker::new`, `self.grow_members(members)` when the image states more than the core
    holds (the patch-0006 path: tracker, fast votes and pending reads raised together; a bound only rises), then the
    tracker is built with the raised bound. The image's own `members` is checked against the configuration it
    carries (a bound below its own configuration's count is a corrupt image: `Error::Violation`).
  - Wherever the core fills an image's metadata for a send (`Storage::snapshot`'s caller in `raft.rs`): `members:
    Some(self.config.limits.members)` when `image_members` is on.
  - `hyper-durable`'s replica passes nothing new: the metadata is the core's.
- **Amphora's side.** None in the protocol: `Actor::keep_member_bound` already takes the image's recorded bound
  after restore, and with the core raised first it finds the core in bound. The joiner's opening bound no longer
  has to cover the group's current size; it only has to cover the configuration it opens with.
- **Cost.** Eight bytes per image record; one comparison at restore.
- **Tests it would need.** A wire round trip with and without the bit (and an old record decoding as `None`); a
  restore of an image naming more members than the core's bound raising it and building the tracker; a driven
  test where a joiner opened with one member installs the image of a nine-member group and serves.
- **Where it lives.** It is a change to hyper-raft's wire, so it belongs upstream or in the one shared series
  (`vendor/hyper-raft/UPSTREAM.md`, "The two QB.1 changes reach kiln's and Quiver's copies too"): Ada's call.

## The window to each member (lane constants-21, 2026-11-22, not yet landed)

What a leader keeps in flight to each member, ahead of its answers, was a picked 4 messages and 64 MiB. It is now one
switch (`drain::Window`) with two candidates, the picked one kept as the control:
- `Picked`: 4 messages and 64 MiB to every member, as before.
- `Carried` (the default): hyper-raft's own rule (mantle note 32 R16): no count of its own (`usize::MAX`), and twice
  what the path carries in a round trip (`hyper_timing::inflight_window`, `Replica::set_carriage`). What the path
  carries is the bytes the host drained to that member (`Outgoing::drained_to`, a `Drain` per member) over its round
  trip as `pace` measures it from heartbeats' and votes' answers (`Pace::round_trip`), at least a record's own bytes
  (`RECORD_BYTES`, a format value). A window that holds nothing still sends one entry, however large (hyper-raft's
  `Inflights::full`), so a path drained of nothing still carries an append; one whole message (32 MiB) as the floor
  would be about the picked 64 MiB again. Before a path is measured, the window is the memory room for queues (at
  least one message), the only bound known before a path has drained, as the queues' bounds start (QB.1): a test whose
  time stands still, and so never measures a path, sends as before. A path carries only what its window let out, so the window doubles each rebound while the path
  keeps up, and holds where it doesn't, as TCP's slow start grows its window by what is acknowledged (RFC 5681 §3.1).
  `Actor::carry` sets it at each rebound, from events the owner already counts, no timer of its own.

Each candidate's failure mode, forced by one driven scenario (`window_slow_flooded_fast_starved`): five voters, members
2 and 3 cut off while the leader commits with 4 and 5, then both reconnected, member 3 slow (its answers held for most
rounds) and member 2 fast. `Picked` floods the slow member: up to 64 MiB in flight to a path that drains a little a
round. `Carried` may starve the fast member: once measured, its window is what it carried, and doubles only as the path proves it
carries more. The scenario prints the most bytes and messages in flight to the slow member and the rounds each member
took to catch up; its run of record, and the choice of the default, are the coordinator's
(`WINDOW_WRITES=512 WINDOW_SLOW=16 cargo test -p amphora --locked --lib -- --nocapture window_slow_flooded_fast_starved`).
Open: a member's round trip is measured only from heartbeats and votes, so a learner's comes from the leader's
heartbeats to it; the per-member drain is weighed at the owner's rebound, which still follows `TICK` (to remove,
above).

## A follower's write that read nothing written since its base: read sets (built 2026-11-21, Amphora goal ceea4e0a)

D of goal 9c63f7d4, on top of the write slot (above). In the release A/B, D halved G's write gaps
(bench/records/2026-11-09-write-starve-*; docs/research/follower-write-starvation.md). The slot makes a refused write's
next try land; read sets keep most writes from being refused at all, when they touched pages nothing since wrote.

**The read set.** The pager records the pages a prepared session reads (`Pager::record_access`, from its `BEGIN
IMMEDIATE` to before its capture, which reads every dirty page again). The write states what it did to page 1: nothing,
only the database's size and the checksum trailer (an allocation), or more. The record's bound is the entry's own
bound in bytes, since each page number takes at least one byte in the entry: a session that read more could not carry
its read set, and goes without one.

**On the wire: append-only.** The read set rides after the write's `Prepared` encoding, as a postcard trailer
(`replication::readsets`). A binary from before it decodes the `Prepared` and ignores what follows (postcard's
`from_bytes` reads a value's prefix), so a mixed group decides every entry the same way. A write whose trailer would
pass the entry's bound goes without one: the exact base decides it.

**The leader decides, once.** As the leader steps a member's forwarded write (`step_forward`), the entry before the
append is its own last entry. If the write's base is older, the leader walks its log from the entry after the base to
that last entry. If none wrote a page the write read or wrote, it moves the write's base to its last entry, rewriting
the two numbers in place. Every member then applies the entry by the exact base, as before, so no member keeps state of
its own for the decision and none can decide it differently: a restart, an image or a binary from before changes
nothing. That is Kung and Robinson's backward validation (research f4, f5), over pages. An entry that no page list
describes (a change of members, a class entry, a seed, one the leader can't read) conflicts. Every apply writes the
replica's marker table and the closed time's table ("Follower reads at a closed time"), so a write that read or wrote
either page conflicts with every entry. The leader reads a write inside its proposer's closed-time stamp, and moving its
base keeps the stamp as it was. The group's first stamped entry makes the closed time's table at apply, a schema change
no page list shows, so a follower carries a read set only on a base whose state already has that table. Entries refused
at their own apply still count as written: conservative, never unsound.

**Page 1 merges its size.** Every session reads page 1. An entry that changed it only in the size conflicts only with
a write that writes page 1 too; one that changed more of it (the schema, its cookie, the free list) conflicts with
every write, whether or not the write's record caught its read of page 1. Two allocations from one base would allocate the same page, which conflicts on that
page anyway. An entry with no read set that wrote page 1 counts as more than a size change.

**The window is derived.** It is the leader's log between the write's base and the append, bounded by the log's own
bound: what it holds since its last compaction. A base the log no longer holds, or whose term differs from the log's, is left to the exact base,
which refuses it. There is no window constant and no cap on age. The walk reads the log in slices of one command's
bytes and ends at the first conflict. A write forwarded with others in one message is left to the exact base.

**Why it is serializable.** A write admitted this way read, at its base, exactly what it would have read at the
leader's last entry: no page it read changed in between, and page 1 changed at most in the size, which it didn't
write. Its pages overwrite none that changed. So it is equivalent to the same session run at the entry before it.

**Observability.** A debug event `replication.read_set` (`outcome` = rebased, conflict or unknown_base, with the base
and the leader's last index). The names go to Kiln Metrics before any metric is added.

**Requirements and tests.** AC-T1.8.R1 to R3 (docs/requirements.toml):
- T-T1.8.R1 to R3, the core's tests in `replication::readsets`;
- T-T1.8.R4, `r4_a_follower_write_on_pages_nothing_since_wrote_lands_on_its_first_try`, an interleaving the test
  builds with the slot off: the follower's write on another table lands on its first try, one on the leader's table is
  refused, and with read sets off both are refused;
- T-T1.8.R5, `r5_read_sets_keep_every_list_append_history_serializable`, Elle's list-append runs with the slot off and
  on. The mutant that moves every stale base unchecked must be caught there.
The W tests run with read sets on.

Falsified by: a non-serializable history with read sets on; a release A/B against G where read sets don't cut G's
write gaps; a `conflict` share near one on workloads whose writes touch different pages (the read set too wide: the
recorder catching reads the session didn't make).

## Decision (lane g12s2): the raft log as the WAL (2026-11-21, G12 step 2)

Requirements AC-T1.8.L1 and L2, tests T-T1.8.L1 and L2 (docs/requirements.toml); kiln plan "G12 Replication
(CP-T1.8)", step 2.

### What was left

Applies already flushed nothing on the owner's thread ("A replica's database log", decision 1), and a write was
already acknowledged only once hyper-durable held it on a quorum's raft logs (durable.md §4.1, I5). One flush was
still the owner's: `Machine::persist`, which hyper-durable's `Replica::compact` asks before it moves the raft log's
start, flushed the database's log inline. So each compaction stood the owner still for a flush, the stall decision 1
removed from applies, and the rule "the engine's log is durable before Raft compacts past it" rested on that inline
flush rather than on what had been made durable.

### The decision

`Machine::persist` does nothing. `Replica::compact` moves the start to `durable() - keep` at most (hyper-durable,
replica.rs, I8), and `Machine::durable` is the point the owner's flushing thread last made durable
(`flushed_through`). So a compaction waits for the engine's flush: it never passes it, and one asked before the flush
ends moves the start only as far as the last finished flush; the next compaction, at a later step, takes the rest.
The raft log always holds every entry past what the database's log made durable, so a power cut that loses the
database log's unflushed tail reopens at `durable()` and applies the rest again from the raft log (§4.3), as before.
The raft log is the write-ahead log; the database's log is a cache of it that the flushing thread makes durable in
its own time. Still flushed inline, all rare and as before: a membership change (its join rows), an install, the
seed, a persisted class entry, and `open`.

The owner compacts when the raft log is due by Ongaro's rule at the expansion it learned ("Decision (lane constants):
the compaction's expansion learned where it runs") or is stalled for room. A stall waits on the
flushing thread, which is always asked to flush what was applied (`Actor::flush`), so it frees room once that flush
ends, not on a flush of the owner's own.

### Evidence

- T-T1.8.L1 `compaction_waits_for_the_engines_flush` (database::replicated): a voter's flushes held, 1 flushed and
  2 to 5 applied. A compaction keeping nothing moves the raft log's start to the flushed point and no further, and
  flushes nothing (2 to 5 stay unflushed); once flushed, the next compaction reaches the last entry applied.
- T-T1.8.L2 `the_records_suite_answers_alike_at_one_voter_and_three` (tests/records_conformance.rs): one harness,
  `Group::new(voters)`, the group's size its only parameter, runs the Records suite and seeded histories against the
  simulator at one voter and at three, each at its leader; every case passes and the two transcripts are identical.
- The tests that compact a leader to make a joiner install its image now wait until its flushing thread has
  flushed what it applied (`Driven::flushed`), the fact that compaction now waits on.

### Falsified by

- a compaction that moves the raft log's start past `Machine::durable`;
- an acknowledged write lost after a power cut that lost the database log's unflushed tail (the power-cut nemesis);
- a stalled owner whose raft log never frees room while its flushing thread keeps flushing;
- a store test whose answers differ between one voter and three.

## Decision (lane ryw-1): read-your-writes by session tokens (2026-11-22, kiln goal 8119f25d)

Ada's order (2026-11-22): read-your-writes on any replica, built behind a switch with today's read as the control,
decided from live runs. Requirements AC-T1.10.R1 to R4, tests T-T1.10.R5 to R8 (docs/requirements.toml, lanes ryw-1
and ryw-3).

### What was already there

- **Commit at log durability.** A write is acknowledged once hyper-durable holds it on a quorum's raft logs, and the
  leader answers at its own apply, which flushes nothing on the owner's thread ("the raft log as the WAL", above). So a
  read on the leader after its write's answer already sees it, for free. A follower answers a write made through it at
  the commit it hears ("Fast acknowledgement"). Recovery replays the raft log from the database's durable point.
- **Closed times.** Every entry carries the group's time, which rises strictly along the committed log and is the same on
  every member ("Follower reads at a closed time"). A replica publishes the time it is complete up to, and a read at a
  time, or with bounded staleness, is served on the replica with no trip to the leader.
- **Apply on events.** The owner applies in its step, which wakes on the arrival that carried the commit (its bell),
  never on a tick. Lane repl-measure-8 is removing the timers that remain on the commit path (`run_loop`, `deadline`).

### The candidates, behind `ReadMode`

- **(a) `ReadMode::Latest`, the control and today's read.** `Database::query_session(Latest, ..)` is `Database::query`:
  every read crosses the leader's ReadIndex and waits for applied to reach the latest commit, token or not.
- **(b) `ReadMode::Session`, session tokens.** Built in this change:
  - *Tokens.* Each write's answer carries its own `Token { micros, index }` (`Database::call_session`,
    `Database::execute_session`; lane ryw-3). `index` is the log position of the write's own entry. `micros` is the
    group's time once that entry is applied, at the leader's apply, or the entry's stamp, at a follower's commit
    answer. A call that wrote nothing has no token. The leader publishes its applied point before it answers
    (`Actor::publish_closed`). Within one group the two rise together. `micros` is in the same domain as the
    cross-group coordinator's timestamps (microseconds since the Unix epoch), so a single-group commit and a cross-group
    one compare in one order, time first. Ada's decision (2026-11-22): a cross-partition commit's revision is its
    HLC timestamp, the same time as the tokens', so it answers with `Token::at` of that timestamp (lane xgroup-sql-6
    stamps it). A session keeps the latest of its tokens (`Token::after`).
  - *Reads.* `query_session(Session, Some(token), ..)` is served by the replica it asks once that replica's published
    applied index and closed time are at or past the token. The check is repeated inside the read's own transaction
    (`run_closed`), so the state read is never older than the token. The read waits on that replica alone, only while
    it is behind, woken by the owner's publication (a condition variable the owner signals as its point moves), never
    by a timer.
  - *Redirect.* A replica still behind after its own measured apply lag (the p99 of how far its closed time stood
    behind its clock over its last 100 moves, `closed::Lag`) redirects the read to the leader's read
    (`Database::query`). One that has measured no lag redirects at once. The bound is learned on each replica, and no
    number is picked.
  - *No token.* `query_session(Session, None, ..)` is `Database::query_local`: it never waits for the log.
- **(c) An overlay, not built.** A read on a replica that is behind would merge the committed log entries it has not
  applied over its applied state. Its spec:
  - the replica's log holds committed entries past `applied`, each a resolved transaction's page image or row changes
    (`replication::verdict` already decodes an entry's outcome without applying it);
  - a read with a token whose index is in that range opens a reader on the applied state and lays the entries'
    row changes up to the token over it: a per-table map from key to row or tombstone, consulted before the reader's
    b-tree;
  - it never waits for apply, only for the entry to be in the replica's log and committed;
  - failure mode to force: a long unapplied tail (a follower whose flushes are held) makes every read pay the merge,
    and the overlay's memory is bounded by the log's room. A scan over a table with many overlaid rows costs the merge
    of the two orders.
  It is worth building only if (b)'s measured waits at a lagging follower are a large share of its read latency.

### Instruments

`Database::session_counters` on each replica: reads served at once, reads that waited and their total wait, redirects,
and the apply lag that bounds the wait. `amphora-bench --cluster --shapes ryw` gives, at each count of sessions on Ada's
ladder (1, 8, 32, 128, 512, 2048, 4096): read latency straight after a write (p50, p99, p99.9), write p99, write-read
pairs a second, reads that missed their own write (must be 0), each follower's counters, and the process's CPU
seconds, its share of the host's cores and its peak memory, so a rung where the client is the bottleneck shows as one.
Each session reads with the token its own write's answer carried (`call_session`). Both read modes run through this
one client, on one platform, with the same settings, and each record names its client and platform.

Run of record (the coordinator's), once per read mode, on one host:
`amphora-bench --cluster --dir <dir> --shapes ryw --partitions 1 --events 100000 --reads 100000 --read-mode latest`,
then the same with `--read-mode session`. The tiny instance is
`--events 100 --batch 100 --reads 64 --ladder 1,8,32,128`.

### The bench's relay wakes on records

The bench's members run in one process, and one relay thread moves every member's outgoing records to the member they
name (the host's part: Amphora carries no network of its own). It used to wait, after a pass that moved nothing, on a
100µs `park_timeout`: a record queued just after a pass waited for the timer, and an idle relay woke 10,000 times a
second for nothing (Ada's rule, 2026-11-21: wake on events, never on timers). Lane ryw-4 (2026-11-22) makes it wait on
one bell instead. `ReplicaHandle::listen` gives a member's handle a waker. The owner wakes it each time records join
its outgoing queue, as it already rings `drain_wait`'s condition, and when it ends or is dropped, so a relay hears a
member that went. The bench gives every member the same bell, and `stop` rings it too. Lane scaleout-harness-9 wrote
the same hook for `scale.rs`'s relay; lane ryw-5 made the two one (`listen`, which `on_sent` had been). The bell
keeps a ring given while the relay is moving records, so no record waits for a later ring. A member's records have
one host to take them, so a waker given again replaces the one before. Each pass takes every record already in a member's queue
with `ReplicaHandle::drain_all`. The learned bound can shrink below the backlog between passes
(QB.1, tested by `a_whole_queue_drain_survives_a_shrinking_learned_bound`).
`amphora_ryw`'s records now carry `relay`: its kind (`Bell` or `Park`), its passes, records moved, waits and the
wakes that found nothing to move.

`--relay park` keeps the timer only as the control of the A/B run, at 1, 128 and 4096 sessions: p50, p99 and p99.9
of read-after-write and write latency, pairs a second, and the relay's counts, per relay on one host, through this one
client. Once that run decides, the loser is removed. Tested by
`a_members_listener_wakes_for_its_records_and_its_owners_end` (crates/amphora/src/database/replicated.rs): every
member's election records wake its listener, a write's records wake the listener that replaced it and not the one
before, and each listener in place is woken again as its owner goes.

### A host waits for a leader on the owner's word

Before its first write the bench needs its group's leader, and it used to find one by trying the schema every 10ms
until a call went through. Lane ryw-5 (2026-11-22) makes it wait instead on what the member's owner publishes.
`ReplicaHandle::wait_leader(past, until)` answers the member's status once it names a leader in a term past `past`
(0 for any leader). The owner tells that wait whenever a step publishes another leader, term or fence, and when it
ends or is dropped mid-run, so nothing waits on a timer and an owner that's gone is never waited on to the deadline.
That is the one leader wait and its one wake: lane ryw-6 (2026-11-22) folded in production-5's `wait_leader(until)`
for serve's `leader WAIT_MS` request (CP-T1.13), which asks for any leader (`past` 0) and needed the fence's wake. The
bench's `schema_on` waits for any leader and calls. If the lead's move refused the call (`NotLeader`,
`UnknownOutcome`, `Unavailable`), it waits for a leader of a later term than the one it called under and calls
again. That is safe because the schema is `IF NOT EXISTS`. Any other refusal, or the deadline, ends the bench and
names the refusal. Tested by `a_host_waits_for_a_leader_on_the_owners_word` (crates/amphora/src/database/replicated.rs):
with no leader and no time left the wait is refused Timeout. A waiter for any leader gets the one elected, with its
term, and with no later term and no time left the wait is refused Timeout again. A waiter past that term gets the
member the lead moved to, in a later term. A waiter on an owner dropped mid-run is refused Fenced. A lone voter's
waiter is refused Fenced with the failed flush when its disk fills and that fence ends its owner. A status that
differs from the one published only in its fence wakes the waiters; one that differs only in what it applied doesn't.

### Evidence

- T-T1.10.R5 `t_t1_10_r5_a_session_reads_its_write_on_a_lagging_follower`: records to one follower are lost while 2 is
  written. Its token read waits (counted, non-vacuity asserted: the follower was behind), and once the follower
  rejoins it answers 1 and 2, never 1 alone. A read with no token answers at once.
- T-T1.10.R6 `t_t1_10_r6_a_behind_replica_with_no_lag_learned_redirects`: a follower that has applied nothing stamped
  redirects at once, counted. Once caught up, every member serves the same token with the write.
- T-T1.10.R7 `t_t1_10_r7_a_session_reads_its_writes_across_leader_changes`: clocks an hour apart and the lead passed
  1, 2, 3, 1. Each new write's token orders after the last, every token read served sees all of the session's writes,
  and once caught up every member's answer equals the leader's state (the control's answer).
- T-T1.10.R8 `t_t1_10_r8_each_session_waits_only_for_its_own_writes`: sessions A and B write at once through the
  leader, and each answer names its own write (A's before B's). With a follower cut off after it holds A's write, B
  writes again. A's read on that follower is served at once, with no wait or redirect, though B wrote since. B's read
  is answered with its newer write once the follower rejoins.

### Limits stated

- Each token names its own write's entry, so with concurrent writers a session waits for its own writes and for no
  one else's (AC-T1.10.R4). A session that keeps the latest of its tokens (`Token::after`) waits for its latest write,
  and so for every earlier one of its own in that group.
- A token's `index` belongs to its group. A session that writes to several groups keeps one token per database, plus
  `Token::at` for a cross-group commit. Mixing two groups' indexes in one token stays correct, through redirects, but
  waits.
- A follower's commit answer carries its entry's stamp, which is a lower bound of the entry's time (the apply takes
  the larger of the stamp and one past the time before it, `closed::next`). Reads check `index` too, so no replica
  serves it early, but a cross-group comparison of such a token by time alone is weaker until it applies.
- The power-cut case (the nemesis with held flushes) waits on lane repl-measure-8's fix of
  `a_member_power_cut_loses_no_acknowledged_replicated_write`. It is not built on here.

### Falsified by

- a token read that answers without the session's own write, on any replica, under lag, leader change or power cut;
- an acknowledged write lost;
- an answer under `Session` that differs from `Latest`'s for a session carrying its tokens;
- a read with no token that waits for the log;
- redirects above 1 in 100 under steady lag (the bound learned is too short).

## Decision (lane P6): a caller's session runs on a worker of its own, beside the owner's step (2026-11-23, CP-T1.13; designed, not built)

### What was wrong

Lane P5's record (bench/records/2026-11-23-adacachy2-perf-serve-p5.md): one replicated write of 16 rows of 1 MiB
answered UnknownOutcome after 1114 ms, and one of 12 after 776 ms, each with an election (term 1 to 2) and another
leader; 8 MiB answered Ok in 820 ms. The caller's session runs on the owner's thread (`Actor::prepare`, then
`Machine::prepare_db`, then `Db::prepare_traced`). While it runs the owner neither ticks nor drives, so it sends no
heartbeat. A session longer than the followers' learned election timeout lets one campaign and win (Ongaro and
Ousterhout, "In Search of an Understandable Consensus Algorithm", USENIX ATC 2014, section 5.2). The old leader
proposes once the session ends, steps down on the higher term, and the write's outcome is truly unknown. Ada's bar:
any size and length commits or is refused typed, and one long write never costs the group its leader.

### The constraint: one writer

The database takes one writer at a time: the engine's log write lock (SQLite's WAL design, which the engine keeps:
"since there is only one WAL file, there can only be one writer at a time", sqlite.org/wal.html). Three things on a
replica take it:

- a session's preparation: `Db::prepare_traced` runs inside `BEGIN IMMEDIATE` and ends with `ROLLBACK`;
- an apply: `Db::apply_pages` begins with `wal_insert_begin`, which takes the write lock (`begin_write_tx`);
- every owner read through `Machine::read_db` (the refresh after an apply, a claim's check), which prepares too.

A worker on a second connection while the owner goes on applying would have one wait on the other. The owner waiting
on the worker's write lock is P5's stall moved, not removed. So the worker is lent the write lock for its session's
length, and the owner takes none until it has the result back.

### The decision

1. **One session worker per owner.** A thread started with the owner and ended with it, waiting on its job channel
   (it wakes on a job, never on a timer). It runs every caller's session (`Author::Application`), at a leader and at
   a follower alike: a follower's owner stalled by a session answers its leader late too. The owner's own sessions
   (the floor keeper's, the seed's chunks, a compaction's step) stay on the owner: each is bounded by what the owner
   sets (a compaction's page limit and deadline), and none runs a caller's SQL.
2. **Its connection.** Its own, opened through the machine's opener (`Machine::reader`, as a local read's), kept
   across jobs. It runs what the owner runs today, unchanged: `prepare_traced` at the same bounds (`COMMAND_BYTES`,
   the read-set bound, page 1 at the base), the application claim checked inside the traced session, the session's
   deadline guard (`deadline_on`) on the owner's clock. Lane P2's rule holds inside it: a write's answer is encoded
   and held, charged, before anything is proposed, and it is answered only on its commit.
3. **The write lock is lent, and applies are held.** From the hand-off until the owner takes the result, the owner
   takes no write lock: it holds applies (hyper-raft's `RawNode::pause_apply`, the hold hyper-durable already uses
   behind its durability fence, core step R-6, under which `Ready`s go on), with a hold of Amphora's own beside the
   fence's so the fence's `resume_apply` cannot lift it. Applied state stays still, so the owner neither refreshes
   nor runs a `read_db`. Everything else goes on: ticks, heartbeats, votes (a vote is the raft log's hard state, not
   the database's), appends and their flushes, ReadIndex, a member's forward appended. The database's log is not
   restarted while the lock is lent, so a restart due and ready at the hand-off runs first (`Actor::hand_off` steps
   the flushing), as it ran after a session run inline, and no read is held for one while the session is out.
   Lane P15's trace: the step that lent the lock skipped a due and ready restart, the passes then found the log busy
   under the session's reader, and the write was answered with the replica's reads held for a restart still to come
   (CP-T1.13, lane P16).
4. **The result handed back, on an event.** The worker sends its result on a done channel and wakes the owner's bell,
   as the flushing thread does (`Flushing::Thread`). The owner's next step takes it with `try_recv`: it woke on the
   bell, so nothing polls. The owner lifts its hold, lets the step's drive apply what committed meanwhile, then
   decides the pending write, which waited in a phase of its own (running, between `Barrier` and `Proposed`):
   - still leader, in the pending write's term, with the same leader: proposed as today (`Actor::propose`, which moves
     a base made stale by entries appended since by its read set, `rebase`), then `Proposed`;
   - lead lost or term moved: nothing was proposed, so nothing was written. Data (a mutation, an import: anything
     but a caller's closure) comes back from the worker with its result and is requeued for the next lead, as a
     pending write requeued before its preparation is (lane P8). A call is refused `NotLeader` with the leader it
     knows, a known outcome: its session is spent (a call is `FnOnce`), so it is never run again;
   - past its deadline: `Timeout`, as today (the deadline guard ends the SQL inside the worker too);
   - the session's error: that error, as today.
5. **Ordering.** Unchanged: one pending write per owner; later submits wait in `waiting` in arrival order and are
   received once it ends. (Superseded on the leader and on a follower holding its write slot by "Decision (C4)": the
   writes waiting behind the one handed to its worker when that write asked its barrier join that write's batch.) The worker moves where a session runs, not when. An entry committed during the hold (a
   member's forward, a change of members, the class entry) keeps its place in the log before the session's entry and
   applies when the hold lifts, before the proposal. The session's base is then behind it: the leader's walk moves
   the base past it if the session read nothing it wrote, or the base fence refuses the write at apply, typed, as for
   any stale base today.
6. **Memory.** The worker's connection is one of its replica's readers, taken at the hand-off through the readers'
   ledger at the derived bound ("A replica's local readers bounded by derivation"): with no room, the write waits for
   one, bounded by its deadline, then `Timeout`. One worker per owner runs one session at a time, so its memory is
   one session's: its answer's frames charged as lane P2 charges them, and its dirty pages bounded by the image's
   `COMMAND_BYTES`, as on the owner today.
7. **Reads during a long write.** A local read (`read_local`) runs on a reader connection of its own, a WAL snapshot
   reader that takes no write lock: answered throughout, at the applied state, which the hold keeps still. A session
   token's read for a write committed during the hold waits for its apply, at most until the hold lifts, bounded by
   the read's deadline. A quorum read prepared on the owner's connection (`Machine::read`) takes the write lock, so
   none may run during a hold; if any caller remains it moves to a read transaction (`Db::query_transaction`), which
   takes none.
8. **The owner ending.** A write whose session is out when its owner ends is answered the end's reason, not
   UnknownOutcome: nothing was proposed. The worker's transaction always rolls back (`prepare_traced`), and a result
   that comes back to no owner is dropped with its charges.

### Where the hold goes in hyper-durable

The replica already keeps committed entries back behind its durability fence: `Replica::apply_range` extends
`fence`'s range while one is held, `release_fence` applies the range once the durable commit covers its first entry
(or at the next drive for a paged one), and `RawNode::pause_apply` keeps the core from giving out more meanwhile
(vendor/hyper-raft/crates/hyper-durable/src/replica.rs). The owner's hold is one more reason for that same range to
wait, not a second mechanism: while it is set, `apply_range` with no fence opens one and pauses, and
`release_fence` returns before applying. Lifting it leaves the range to `release_fence`'s own rule at the next
drive (the durable commit covering its first entry), so the durability fence promises what it promised before.
Entries a `Ready` gave out before the hold was taken were applied in that step's drive or wait behind the fence
already, so the session's base is the applied point the owner hands over.

### The candidates weighed

- **A database thread** doing every write to the database (applies, sessions, refreshes, the floor's reads and
  images) while the owner does only Raft. One writer either way, so an apply still waits behind a long session, and
  every owner read of its machine becomes a round trip. More moved for nothing over the decision.
- **A concurrent writer** (an engine transaction whose pages stay its own until commit; the engine's parser takes
  `BEGIN CONCURRENT`, and that it builds such a writer was not checked): applies would go on beside the session. The
  follow-on if held applies are found to cost members' writes too much (see "Falsified by").
- **Heartbeats sent from another thread** (P5's option b): rejected as a band-aid. The core's state is the owner's;
  a second sender would speak for a term the owner may have left.
- **Refusing long sessions** (P5's option c): fails the any-size bar.

### Tests it is built with

- `cp_t1_13_a_replicated_write_past_an_election_timeout_commits_and_keeps_its_leader` (crates/amphora/tests/serve.rs,
  P5's 318b0a86): 16 rows of 1 MiB commit, the term holds, the leader keeps its lead.
- On the driven shell: a vote request stepped into the leader while its worker holds a session is answered; a local
  read is answered meanwhile.
- On the driven shell: the leader loses its lead while its worker holds a session; the write is refused `NotLeader`,
  no entry was proposed for it, and no member holds its rows.
- The replicated suite, `serve::` and tests/serve.rs as they are.

### Falsified by

- a leader deposed while a session runs, with no other fault;
- a write answered UnknownOutcome whose entry was never proposed;
- an apply whose write lock overlaps a session's transaction (the hold leaking);
- commit latency at 1 or 32 writers on the replicated rung worse than before beyond run-to-run noise: the hand-off
  adds a thread's wake each way, and no saving at small writes pays for it.

## Decision (lane P9): heartbeats and votes never wait behind a large entry (2026-11-23, CP-T1.13; part 1 built, parts 2 and 3 designed)

### What was wrong

Lane P8's trace of a 20 MiB replicated write (bench/records/2026-11-23-adacachy2-perf-serve-p8.md, measured, debug
build): the leader spent 264.6 ms in one owner step proposing the entry; each follower stepped one record of
21,082,349 bytes (12.6 ms) ahead of the heartbeats queued behind it; a follower's messages, heartbeat answers
included, left only once its log write was durable; then every member spent 915-962 ms applying the entry in one
step. Against a learned election timeout of about 21 ms (`election_tick` 20, tick period 0.6-1.3 ms) the leader lost
its quorum check and stepped down on its own: 1 of 6 such writes answered Ok, the rest UnknownOutcome. With lane V4's
hyper-raft change (a member whose term and vote are durable answers a heartbeat at once, `answer_beat_now`) it was 6
of 8: needed, not enough. Four costs grow with the write's size, and each holds a heartbeat or its answer:

1. one FIFO per peer: one TCP stream and one sender thread carry every record, and the reader blocks in `receive`
   until the owner has stepped the whole record, so a heartbeat behind a 21 MB append is not even read until the
   append is stepped (serve.rs `serve`, `to_peer`, `connection`);
2. one entry per command, however large (`max_size_per_msg` is a whole command, `MESSAGE_BYTES`): each member steps
   it in one step, and the leader's window sends it whole (`Inflights::full` lets one entry out past the window);
3. the proposal's copies on the owner thread: the encoding, the leader's own log append and the sends, 264.6 ms;
4. the apply on the owner thread: 915-962 ms, every member at once.

### The decision (the coordinator's, 2026-11-23 16:44Z)

Heartbeats, votes and their answers never wait behind a large entry. Built in this order, each A/B'd on the 20 MiB
commit rate and on small-write commit latency at 1 and 32 writers before the next:

1. **A path of its own per peer for control records (built, lane P9).** The owner tags each outgoing record with
   its route as it releases it (`Outbound::route`, `api::replication::Route`): `Log` for the records that carry the
   log (`MsgAppend`, `MsgSnapshot`), `Control` for every other record (heartbeats, votes, pre-votes, their answers,
   appends' answers, read confirmations, a hand-over's `MsgTimeoutNow`), each bounded by its fields and never by an
   entry. `serve` keeps one sender thread, one queue and one connection per peer and route; the control connection
   is a new kind (`H`), framed as `R`, so the protocol grows by a kind and changes none. Each route keeps the order
   its member sent; one route's records may overtake the other's, which Raft allows of any network (every message
   carries its term, and a heartbeat's commit is the follower's matched index at most, so one that overtakes an
   append commits nothing the follower lacks). An append's answer goes on the control path: the leader's window and
   its match index move as soon as the follower answers, not after the next append behind it. The route is the
   owner's, decided where the message is made: a host never parses a record to place it.
2. **Large entries in parts sized by the path (designed).** A command whose encoded entry is larger than one
   heartbeat interval's carriage goes into the log as parts: consecutive entries of one term, each at most
   `min over the voters' paths of Path::carried(heartbeat interval)`, the bytes the host drained to that member in
   a heartbeat interval at its measured rate (`carry`, `Drain::carried`), never under one record's framing
   (`RECORD_BYTES`), so a part always moves. No size is picked: a fast path takes large parts, a slow one small. The
   apply stages each part (as the seed's chunks are staged) and applies the write once, at its last part, in one
   transaction. Parts must be contiguous and of one term: an entry of another term (a new leader's empty entry) or
   of another write between them discards what is staged, deterministically on every member, so the write is
   refused, not lost: the member that took it answers it typed (`NotLeader`, nothing applied) once its apply passes
   the discard, a known outcome where today's is UnknownOutcome. Each step then handles one part at most per
   record, so a member's step is bounded by what its path carries in a heartbeat interval, and the heartbeats stepped
   between parts reach the core within one interval.
3. **The proposal's copies and the apply off the owner thread (designed).** The session worker (lane P6's) already
   holds the prepared write; it also encodes its parts, so the owner's step takes ready parts and proposes them as
   the window opens, a part a step at most past the first. The apply moves to the same worker under the same lent
   write lock and hold (`hold_apply`): the owner hands it the committed range, keeps ticking, beating, voting and
   appending, and takes the result on the bell, as it takes a session's; the applied point is published when the
   worker hands the range back. One writer still: a session and an apply never overlap, because the worker runs one
   job at a time.

   Since "Decision (W47A)" an apply of many entries no longer holds a heartbeat or an answer: the owner stops it
   between two entries for a record that waits. What part 3 is still for is one large entry, applied whole.

### The data shapes

- `Route { Log, Control }` on each `Outbound` (part 1), decided by the owner from the message's type.
- Part 2: a command variant appended to the replicated command (`Part { write: context, index, of, bytes }`, the
  wire growing by a variant), the staging keyed by the write's context, cleared by a discard or the last part's
  apply, bounded by `COMMAND_BYTES` as the whole command is today.
- Part 3: the worker's job grows a variant (`Apply { range }`) beside `Session`; the hand-back carries the applied
  point.

### The candidates weighed

- **One connection with frames interleaved** (records cut into frames, control frames sent between a large
  record's frames, as HTTP/2 streams share a connection, RFC 9113 section 5): the same effect on the wire, but the
  reader still steps a whole record in one owner step and the sender's framing state is new code on every host.
  Two connections need neither, and the kernel already schedules them.
- **A priority queue in the owner** (control inputs stepped before queued appends): helps only once the record is
  read, and part 1's reader already reads control records beside a large one; the step of a 21 MB record still
  holds everything behind it, which only parts bound.
- **Longer election timeouts for large writes**: rejected. Failover would slow for every write to save the large
  ones, and the timeout would follow a size someone picked.
- **Entries by reference** (the write's pages streamed out of band and the log carrying their digest): moves the
  durability of the pages outside the log's rules (its fsync, its truncation on a new term); parts keep them inside.

### Tests it is built with

- Part 1: `--test serve` as it is (every member's records cross the two paths), the replicated suite, and P5's
  probe at 20 MiB: the commit rate (Ok of N) and every member's leader lost within a term (`P8PROBE`), arms built
  from fixed SHAs on one machine.
- Part 2: a write of many parts commits whole; a leader lost between parts discards the staged parts on every
  member and the write is refused `NotLeader` with nothing applied; a part's size follows the path's carriage.
- Part 3: a vote request stepped into a member while its worker applies is answered; reads are answered at the
  applied point meanwhile.

### Falsified by

- a heartbeat or vote answer that waits, at any member, for an append's bytes to be written, read or stepped;
- a 20 MiB write's leader stepping down with no other fault once parts 1 to 3 are in;
- commit latency at 1 or 32 writers worse than before beyond run-to-run noise (part 1 adds a connection and a
  thread per peer and nothing to a small write's path).

## Decision (C4): a leader stages a batch of writes over a read overlay, one entry each (2026-11-30, CP-T1.13; built)

### What was wrong

A three-member group commits about 11.8 writes a second whether 1 or 32 callers write, against rqlite's 67.5 (the
lead's run, as the clamber wave-1 plan records it; not rerun here). The rate is flat because the leader prepares
one write at a time ("Decision (lane P6)", point 5: one pending write per owner): each write waits for the one
before it to be proposed, flushed and acknowledged, so each pays a leader flush (`F_FULLFSYNC` on a Mac) and a
round trip to a quorum, and adding callers only queues them.

### The decision

The leader prepares the ready writes in its queue as one batch, each as its own entry in today's format, and
proposes them as one message, so one log write carries them all. The entries go in one `MsgPropose`
(`Replica::propose_batch` and `RawNode::propose_batch`, the vendored change
`vendor/patches/hyper-raft/0011-c4-batch-propose-as-one-message.patch`). The leader's core appends the message's
entries at consecutive indexes or refuses the message whole (`Raft::propose`: one `admit_uncommitted` for their bytes,
one `append_entry`). It then sends each follower what follows its progress (`bcast_append`): one append carries them
all to a follower whose window holds them, and each follower writes what it takes in one flush. Every append is held to
the core's page (`max_size_per_msg`) and to `Limits::entries_per_message`; a lagging, probing or narrow-window follower
is paced by its window (`Progress::page_bytes`), as any entries are. The page is what is left of a message that
carries one command whole and of a wire record (`wire_room`, the bound `Actor::release` holds every outgoing record
to) once a record's own bytes are counted, so an append of many entries is never larger than either; an entry larger
than a page still goes alone, as one command did before any batch (hyper-raft `Log::page`).

The leader holds each batch to the room its one proposal has (`Room`), read live as the batch is handed off and again
as it is decided: the core's page within the wire record's bound as `rebound` last set it, less a record's own bytes;
the entries an append carries and the log may still hold not yet durable (`Limits::unstable_entries` less those it
holds, which under the replicated class include entries applied before they are durable); what the log may still
hold uncommitted (`max_uncommitted_size` less what it holds); and what the replica's budget may still reserve. Each
is a reading of the bound the core or the replica checks the proposal against, so none is picked. Each `rebound` says
the core's page from the wire record's bound it sets (`wire_page`, `Replica::set_max_size_per_msg`, hyper-raft change
`0012`), as `open` does from the first wire it states (the room `settings` read may have fallen since), so every
append the core builds after it, a lagging follower's catch-up among them, is held to that bound. A record built
before it leaves under the bound it was built to (`Actor::built`), wherever it waits: in the core, or in its durable
shell, which holds a member's records behind its log's writes out (hyper-raft's I1: a follower's, and a leader's
while its term is not durable) and a stall's refused writes. `built` is the wire's again only once neither holds one
(`raft.messages()` empty, `in_flight() == 0` and `!is_stalled()`), so a rebound that lowers the wire never meets a
record already built past it. Before the built-to bound, `release` refused the leader's own record past a lowered
wire and fenced it (rev-c4-r3); before it counted the shell, a follower's forward held behind its log's flush met
the lowered wire once the flush ended, and fenced the follower (rev-c4-r4). The batch's first
write is taken whatever its size, as a write alone is, unless it is behind a leader's chain, where every bound holds
it ("Decision (W3D-1 fix A): pipelined leader batches", Run). A write past the room ends the batch before it, and the writes
before it are still proposed: data past it waits for the next batch, and a call already run past it is refused
`Serialization`, typed, and never run again. Raft allows this:
entries proposed together are appended, sent and committed together (Ongaro, *Consensus: Bridging Theory and
Practice*, Stanford 2014, chapter 10, batching and pipelining), as a database's group commit shares one log flush
among the transactions that reach it together (DeWitt et al., *Implementation Techniques for Main Memory Database
Systems*, SIGMOD 1984). The core hands every unstable entry to the log in one write (`hyper-durable`'s
`hyperlog.rs`, `update_of`), so entries proposed in one step take one flush.

Writes are never merged into one entry, and never chained as savepoints inside one shared transaction: a write's
`INSERT OR ROLLBACK` would roll back the writes before it, a no-op after a write would carry that write's dirty
pages, and a write's `COMMAND_BYTES` would be charged with every write before it. Each write instead runs in a
transaction of its own and reads the pages of the writes before it in the batch through a read overlay:

- **Part 1, built: the read overlay.** `Pager::set_read_overlay` takes page images by page number that no log holds
  yet; until `clear_read_overlay`, a read that misses the connection's cache takes the connection's own
  transaction's spilled frames first (frames past its write base, store.md decision 27), then the overlay, then the
  shared pages. A frame is the transaction's own only if it is past the base in the segment its read holds the
  generation of (`written_past`): frame numbers start again in each of the log's two segments (store.md decision
  45), and a closing segment's frame is committed whatever its number. A page the overlay serves is a private copy in the connection's cache, never published to the
  shared pages, and setting and clearing both drop the overlay's pages from that cache, so a committed version
  cached earlier can't hide the overlay and nothing the overlay served outlives it. `Db::prepare_traced`, given an
  overlay, runs one write in its own `BEGIN IMMEDIATE ... ROLLBACK` over it: its pages, read set and page 1 are its
  own, a failure rolls back only it, and the overlay is cleared whatever the outcome.
- **Part 2, built: staging at a chained base.** `replication::prepare_at` takes the overlay of the writes staged
  before a write and the base that write is prepared at. The first write of a batch is prepared at the session base
  `(index, term)`; write k after it at `(index + k - 1, T)`, where T is the term the batch is proposed in, the
  leader's term at its barrier. The point an applied entry makes carries that entry's term, and the base fence
  (`on_base`) compares index and term, so a chained base that kept the session base's term would be refused
  whenever the session base's entry is of an earlier term. A write that fails or writes nothing takes no entry and
  leaves the overlay and the next base where they were. The owner's inline sessions pass no overlay; the batch below
  does.
- **Part 2, built: the leader's batch.** Once a write is ready to prepare (its barrier passed, no bootstrap, class
  change, member change, transfer or write slot in the way, the log applied to its end), the leader drains the next
  application writes of the same namespace from `waiting` in arrival order, bounded by the queue's own bound, into
  one `Pending` (`batch`, each write `Running`, `Proposed` or `Held`), and stops at anything else, and at the first
  write that came after this write asked its read barrier (`Waiting::fence`; a leader may ask it once more, for the
  writers coming back behind it: "Decision (`W12B-1-FIX1`)"): each write in a batch crossed a
  barrier asked after it came, as a write of its own does, so a write that reads nothing new is never answered from
  a deposed leader's state. Each write's
  claim is checked at the batch's base and refused alone, as are writes past their deadline. On the session worker
  (`run_batch`), write k runs over the overlay of the writes before it that wrote, at the chained base above, so
  every replica's base fence passes them in order; a write that wrote nothing gets no entry and no token
  (AC-T1.10.R4) and moves neither the overlay nor the base; a write that fails rolls back alone; a write that
  changed page 1 past the database's size ends the batch (`Prepared::ends_batch`: its read set's page 1 is
  `Other`, or, without a read set, any write of page 1), and the writes after it go back to `waiting` unrun, in
  order. So do the writes behind one past its deadline whose pages they would be prepared over, and the writes
  behind entries that fill the room the batch's one proposal has (`Room`, above: the core's page within the wire
  record's bound, the entries an append carries and the log may hold not yet durable, what the log may still hold
  uncommitted, and what the replica's budget may reserve): the batch's entries and its overlay, which holds the
  pages they carry, are bounded by it. A write already past its deadline comes back unrun and is refused `Timeout`. When
  the batch comes back (`decide`), the leader walks the writes in order and collects their entries, each made
  ready by `stamped`: held to the entry's bound, its stamp written, and at the leader checked against the point it
  appends after (the log's last for the first, the entry before it for the rest). Once the walk ends it proposes
  them as one message (`propose_entries`). The first write gets the read-set rebase a single write gets; a chained
  write is proposed only while the log's last point is still the batch's base. All the entries append or none
  does. If the proposal is refused whole (the log's uncommitted room, the budget, a lost lead), the first write is
  refused as it would be alone. Every write after it was prepared over its pages, so data goes back to `waiting`
  in its order, ahead of the writes the walk already sent back, and a spent call is refused `Serialization`. If
  the owner is fenced, before the proposal or by it, nothing is proposed and every write the walk proposed or held
  is refused with the fence. A write that wrote nothing or failed after a proposed one is
  held until that write applies, since its answer read that write's pages, and refused `Serialization` if it
  doesn't; if the log moved while the batch ran, so the first write's entry lands past what came between, such a
  write read a state the log never holds: data goes back to `waiting` and a spent call is refused `Serialization`.
  A write refused at its proposal after a proposed one (past the entry's bound over its pages) is held the same
  way. A fenced proposal ends the owner, every write it never reached refused with the fence. The first state-changing write not proposed ends the walk: every write after it read its pages, so data
  goes back to `waiting` in order and a spent call is refused without running again (`NotLeader` if the lead
  moved, else `Serialization`). Each committed entry answers its own caller with its own token
  (`a.index < b.index`); displacement, expiry and shutdown are per write. A batch whose first write the replicated
  class answered on its commit goes on behind that write's apply, or behind the image that covered it, as any
  batch does (`Pending::next`), whatever term it applies in.
- **Why a schema change ends the batch.** A connection reparses its schema when page 1's schema cookie differs
  from the one it holds (`Connection::maybe_reparse_schema`, before a transaction begins), and it reads page 1
  through the pager, so through the overlay. A write staged over a `CREATE TABLE`'s page 1 therefore sees the
  uncommitted table and succeeds, but its connection keeps that schema after the rollback, and its next statement,
  a write or a read, is refused `Unavailable("Database schema changed")`. Measured once with a throwaway probe on
  this branch (not kept as a test): `CREATE TABLE t2` wrote pages 1, 31 and 43, and an `INSERT INTO t2` over its
  pages wrote page 43; then an insert without the overlay and a read of `sqlite_schema` on the same connection
  were both refused. So no write is ever staged over a page 1 whose schema cookie changed: the batch ends after
  that write.
- **Found building the batch, and fixed: a closing segment's frame taken for the writer's own.** The batch's
  first build lost writes. Eight inserts were batched behind one write on a three-member driven group. Each got its
  own token, in order, in fewer than eight leader flushes, yet in 4 of 12 runs every member held only the last
  insert and the write before the batch: each write k had read the committed page, not the overlay's image of it,
  and its entry overwrote the rows of the writes before it. With the leader's flushes held
  (`Driven::hold_flushes`) it passed 12 of 12. A trace of every page read under an overlay (a throwaway probe, not
  kept) showed which step: in the failing run each write read the leaf with its write base at 0 and the leaf's
  newest frame at 3, in the closing segment. The flushing pass had let the log switch segments (store.md decision
  45), so the new segment was empty while the leaf's committed frame waited, uncopied, in the closing one.
  `read_overlaid` compared frame numbers alone, took that committed frame for the write's own spill, and gave up
  the overlay. In the passing runs the leaf's frame had been copied and the overlay was read. The own-frame test
  now checks the segment as well (`written_past`), and `read_shared`, which asked the same question by number, uses
  it too: a writer reads a closing segment's committed frame through the shared pages, as a reader does.

- **Part 3, built: strict-FIFO submit pre-drain, symmetric follower batching, atomic chained-base rebase, and
  fail-closed commit/snapshot resolution.**
  - **Strict-FIFO `pre_drain_submits`:** Taking one input per step left 31 pre-queued writes sitting in the channel
    when write 1 called `waiting.fence()`, splitting a 32-writer burst into batches of 1 and 31. When an owner receives
    an `Input::Submit`, `pre_drain_submits` now drains up to `command_bound()` (derived from QB.1's `queue_bounds`, no
    picked constant) consecutive leading `Input::Submit` envelopes into `waiting` before issuing `ReadIndex` and
    fencing `waiting`. It drains `paused_inputs` first and touches the ingress channel only once `paused_inputs` is
    empty, stopping at the first non-`Submit` (leaving it at the front of `paused_inputs`) so control records and
    membership changes keep strict FIFO ordering beside the DRR drive quantum (Shreedhar and Varghese, SIGCOMM 1995,
    Theorem 4.5).
  - **Symmetric follower batching:** `Actor::batches` admits both a leader holding no write slot and a follower that
    completed its leader-granted write-slot barrier (`stated_deadline`). The follower runs the same `run_batch`,
    `Room`, and `propose_entries` path as the leader, forwarding its batch as one multi-entry `MsgPropose` bounded by
    `wire_room`. Request identities (`self.serial`) are assigned in `decide` only for entries actually proposed so
    `close_behind()`'s serial immediately follows the batch's last proposed entry; the leader records the last entry's
    identity in `self.forwarded` so `follows()` suppresses redundant slot-close barriers, while budget refusals and
    dropped forwards still release the slot cleanly (`end_slot`, `close_behind`).
  - **Atomic chained-base `rebase_writes`:** When a follower's forwarded batch arrives at a leader whose log has moved
    past `E_1.base`, `rebase_forward` calls `rebase_writes`, which validates every entry `E_1..=E_k`'s read and write
    sets against the same leader log slice `(E_1.base.index + 1)..=before.index`—never against `E_j`'s chained
    `base.index`, which would skip intervening leader entries and violate strict serializability (Bernstein,
    Hadzilacos and Goodman, *Concurrency Control and Recovery in Database Systems*, 1987, ch. 2). Either every entry
    decodes, keeps the contiguous chain, conflicts with nothing in that slice, and re-encodes onto
    `before, (before.index + 1, T), ...`, or none is rebased so all fail the base fence together.
  - **`Phase::RefusedChained`:** Because a follower's un-rebased batch can commit past a moved base and have its first
    entry refused at apply, `Pending::next` promotes a `Staging::Proposed` entry behind a refused predecessor to
    `Phase::RefusedChained`, which answers each chained refusal honestly and fences if a chained entry ever applies
    `Ok` over pages a refused predecessor never wrote.
  - **Exact-context `Staging::Answered` commit answering and fail-closed `UnknownOutcome` on unmatched snapshot
    coverage:** Under `Durability::Replicated`, `answer_committed()` matches both the head
    (`Phase::Proposed -> Phase::Answered`) and trailing batch entries (`Staging::Proposed -> Staging::Answered`)
    strictly by exact request context (`entry.context == staged.context`) against committed unstable entries, stopping
    at the first unmatched entry and never answering `Ok` behind a refused predecessor. In `release()` and `expire()`,
    `advance_answered()` advances only `Phase::Answered` writes whose exact-context committed index is already covered
    by `applied` (in `release()`, before matching each `Applied` at `applied.index`, it advances any `Phase::Answered`
    with `index < applied.index` so a snapshot-covered head followed by a normal apply in the same drive still matches
    the next entry by exact context). A promoted `Phase::Proposed` or `Phase::RefusedChained` write is never answered
    `Ok` from index coverage alone: `expire()` runs term and leader checks first (while uncovered `Phase::Answered`
    heads still survive term changes), and if the term/leader changed or an installed snapshot covered `chained_index`
    without matching the write's context, it fails closed with `Refusal::UnknownOutcome`, voids any `Staging::Held`
    writes behind it (`Refusal::Serialization`), ends trailing `Staging::Proposed` writes with `UnknownOutcome`, and
    clears `pending`. (An earlier revision, `8957e9d4`, answered `Phase::Proposed` writes `Ok` from
    `applied >= chained_index` before checking term/leader; `rev-w3d1-claude` proved this could falsely acknowledge an
    uncommitted tail overwritten after a leader change or a snapshot-covered refused write.)
  - **Live-follower compaction tail retention (`compact_keep`):** Under follower batching in `Durability::Replicated`,
    a leader calling `compact(0)` once `compactable` crossed twice the initial image (`HELD_FOR_FOLLOWERS`) could
    delete the tail of a live follower's own forwarded batch before the follower received it, forcing a snapshot that
    erased entry contexts and forced fail-closed `UnknownOutcome` answers. On a leader's scheduled compaction (never
    during an admission stall), `compact_keep()` now retains `(at + 1)..=applied` for live, unsuspected
    `ProgressState::Replicate` peers whose `matched.max(held)` advanced past the log's current `start` and whose
    missing tail fits within one learned compaction threshold (`image * expansion`; Ongaro, Stanford 2014, §5.1.2).
    This keeps live followers streaming their batched entries on `MsgAppend`, guarantees compaction drops below
    threshold in one pass, and ignores dead, suspected, probing, snapshotting, or far-behind peers so none can pin the
    log.

Point 5 of "Decision (lane P6)", one pending write per owner, is superseded on the leader and on a follower holding
its write slot: the writes waiting behind the one handed to its session worker join that write's batch, as above. An
owner's inline session still prepares one write at a time.

### Evidence

- Part 1: `storage::pager`'s `c4_read_overlay_order_own_spills_win_and_nothing_is_shared` (both page paths, shared
  pages on): the overlay's image over the cached and the shared committed page, the transaction's own spilled frame
  over the overlay, and the committed row on every connection after a clear. It fails with the own-frame check
  removed (it reads the overlay's 20 for the spilled 21) and with the cache purge removed (it reads the cached
  committed 10 for the overlay's 20). `db`'s `c4_isolated_overlay_writes_chain_and_fail_alone`: two increments of one
  row staged through the overlay and applied in order leave both; an `INSERT OR ROLLBACK`, a `UNIQUE` conflict and a
  write past the byte cap each fail alone with the overlay unchanged; a zero-match `UPDATE` writes no page; two
  writes each near the cap pass together.
- Part 2's staging, through `Machine::apply` on a leader's machine and a follower's: `replication`'s
  `c4_staged_writes_chain_bases_and_pass_every_replicas_fence` stages two increments of one row and an insert in
  term 2 on a term-1 base; all three pass every replica's fence and both increments survive. On two more replicas,
  the second increment prepared at its chained base without the overlay passes the fence and loses the first
  increment, and one chained at the session base's term is refused `Serialization`.
  `c4_a_failed_or_empty_write_moves_neither_the_overlay_nor_the_base`: an interrupted insert and a zero-match
  `UPDATE` between two increments take no entry, and the second increment applies right after the first. With the
  overlay ignored in `prepare_at`, the first test leaves `(rows, sum, row 1) = (2, 7, 0)` for `(2, 9, 2)` and the
  second `(1, 1, 1)` for `(1, 2, 2)`.
- Part 1 beside a closing segment: `storage::pager`'s `c4_read_overlay_wins_over_a_closing_segments_frame` (both
  page paths) commits a row of 10, images a prefix setting it to 20, switches the log, and reads the row in a write
  transaction over the overlay: 20, though the row's committed frame is in the closing segment, numbered past the
  write's base. Before the fix it read 10.
- Part 2's batch in the owner, on a three-member driven group with the leader's flushes free:
  `c4_a_leaders_batch_answers_each_write_with_its_own_token_in_fewer_flushes` (seven of eight writes join the first's
  batch, eight tokens in order, fewer than eight leader flushes, every member holds all eight and the write before),
  `c4_a_batchs_writes_read_their_prefix_and_a_failed_or_empty_write_ends_alone`,
  `c4_a_schema_change_ends_its_batch_and_the_write_behind_it_runs_after_it_commits` and
  `c4_a_batch_whose_lead_moved_while_it_ran_proposes_nothing_and_runs_each_call_once`. With
  `c4_a_failed_or_empty_write_moves_neither_the_overlay_nor_the_base`, the five passed in 20 of 20 consecutive
  runs, and 20 of 20 again one test at a time (debug build, Apple M-series, 2026-11-30); before the fix, test (a)
  failed 4 of 12. The commit rate the batch targets, the 1-to-32-writer rate above, is not measured yet.
- The batch's review fixes (a blind review of `eb863009..1f32e642`), each test red before its fix:
  `waiting`'s `c4_waiting_fences_only_the_submits_waiting_at_the_barrier` (it took a submit that came after the
  barrier); `c4_a_write_that_came_after_its_batchs_barrier_was_asked_waits_for_its_own` (it joined the batch, 1
  write for 0); `c4_a_session_running_past_its_deadline_never_wakes_its_owner_at_once` (the owner's next deadline
  was due at once, round after round, while the session ran); `c4_a_batched_write_past_its_deadline_is_refused_timeout_and_never_runs`
  (its session ran, 1 for 0); `storage::pager`'s `c4_read_overlay_set_and_clear_forget_the_cached_schema_cookie`
  (the cookie cached before the overlay survived it, `Some(7)` for `None`). The lead-moved test above now queues its
  two writes behind a held write, so they wait at the barrier of the write they join.
- The batch's third review's fixes (rev-c4-r2): `c4_a_batch_past_its_wire_room_proposes_its_prefix_and_never_fences_its_leader`
  (a wire lowered before a batch is decided: its prefix proposed, the leader not fenced),
  `cp_t1_8_a_followers_slot_close_refused_by_a_full_budget_never_fences_it`,
  `c4_writes_behind_a_first_answered_at_commit_expire_and_never_wake_their_owner_at_once`,
  `c4_a_batchs_room_takes_its_first_entry_and_each_after_it_only_within_every_bound` and `storage::pager`'s
  `c4_read_overlay_is_refused_inside_a_write`. The fourth's (rev-c4-r3):
  `c4_a_wire_lowered_under_built_appends_and_a_lagging_follower_never_fences_its_leader` lowers the test's memory
  budget so the leader's own `rebound` takes the wire to an insert's entry and a half, in the step whose drive takes
  a batch's three-entry appends, and then lets a follower five entries behind catch up. At `9d1a5d1d` the leader's
  step failed `TooLarge("replica outgoing record")` (12674 bytes past 6834), its own append refused and the leader
  fenced; with the fix every write commits and the follower catches up, the leader in its term. The window its
  members measure (`carry`) holds that follower's catch-up appends to one entry, so with the built-to bound alone
  the test passes too: the page that follows the wire bounds a catch-up only where a window doesn't, which no test
  here drives apart yet. The fifth's (rev-c4-r4):
  `c4_a_wire_lowered_under_a_followers_forward_held_behind_its_flush_never_fences_it`, on three members whose logs
  each sit behind a gate, holds a follower's flush with the leader's append in it, lets the follower's write
  propose, so its forward waits in the shell behind that flush with none in the core, and lowers the follower's wire
  under it. At `7232ed58` the follower's step after the flush failed `TooLarge("replica outgoing record")` (4286
  bytes past 2511) and fenced it; with the fix the forward leaves, the follower's write is answered `Serialization`
  (the leader's insert took its base, the write slot being off) and every member holds the leader's rows.
- One proposal per batch: `c4_a_leaders_batch_goes_to_each_follower_as_one_append_made_durable_at_once` sees every
  record the members send in the driven group, under the persisted class and the replicated class. It batches eight
  inserts behind a held write and checks four things: their tokens are at contiguous indexes; exactly one `MsgAppend`
  to each follower carries any of their entries, and it carries all eight; each follower's first durable
  acknowledgment reaching any of their indexes reaches the last; and every member holds all eight. Before
  `propose_batch` was wired into `decide`, it failed with eight appends to follower 2, one entry each
  (`[[4], [5], ..., [11]]`). Under the replicated class a follower's held answers, sent before it is durable, are
  capped by its durable promise (hyper-raft's `answer_held`): follower 2's said 4 while it held the whole batch, and
  its first durable answer said 11.
  `c4_a_batch_refused_whole_appends_nothing_and_answers_each_write_truly` covers a batch the core refuses whole. It
  offers the lead to a follower while a batch of four runs, and its records stay unrelayed, so the core refuses
  the proposal `Dropped::Transferring` in the same term. The leader's log stays as long as before. The first write
  is refused `Unavailable` and the three after it `Serialization`, each session runs once, and no member holds a
  row of the batch. The vendored change's own tests are
  `hyper-raft`'s `a_batch_proposed_as_one_message_appends_all_or_none_and_goes_out_in_one_append` (one append per
  follower; a batch past `max_uncommitted_size` and an empty batch change nothing) and `hyper-durable`'s
  `a_batch_proposed_as_one_message_is_written_once_and_refused_whole` (one write, applied in order; refused
  whole past the budget). They need upstream's `hyper-check`, which `vendor/MANIFEST.toml` doesn't take, so they
  run in a copy of the vendored tree with that crate added, not in this workspace.
- Part 3 (strict-FIFO pre-drain, symmetric follower batching, atomic chained-base rebase, and `rev-w3d1-claude` F1
  fail-closed fix):
  - `c4_pre_drain_batches_32_submits_on_round_1_and_stops_at_non_submit_in_strict_fifo_order`: 32 pre-queued submits
    on an idle leader form one batch of 32 (`batched == 31`) in one `MsgAppend` per follower; a `Receive` stops
    pre-drain in strict FIFO order both in normal intake and across `Egress::Pause` / unpause backlogs.
  - `c4_follower_chained_batch_rebase_detects_conflict_on_later_entry_and_never_commits_stale`: a follower's 2-entry
    chained batch `[E1(writes P), E2(reads P+Q, writes R=P+Q)]` captured while the leader commits `Q=50` is refused
    atomically (`read_sets_moved == 0`, both `Serialization`, follower not fenced, stale `E2` never commits); the
    disjoint positive control (`S=99`) rebases and commits both consecutively.
  - `c4_follower_batch_respects_wire_room_closes_slot_via_forwarded_and_recovers_on_drop`: 4 follower writes forward
    in one `MsgPropose`, update `self.forwarded`, suppress `close_behind()` (`seen_close_resps == 0`), respect tight
    `wire_room` without fencing, and recover cleanly from both local budget refusal and dropped multi-entry forwards.
  - `c4_expire_fails_closed_on_unmatched_chained_writes_across_term_change_and_snapshot` and
    `c4_release_advances_snapshot_covered_answered_head_before_matching_next_applied_entry` (plus the independent
    `rev-w3d1-claude` repro `run.sh`, which failed with exit 101 at `8957e9d4` and exited 0 after the fix): unmatched
    chained `Phase::Proposed` and `Phase::RefusedChained` writes never answer `Ok` on term change or snapshot coverage
    (always `UnknownOutcome`, voiding trailing `Held` writes and clearing `pending`), while exact-context
    `Staging::Answered` entries and same-drive `release()` exact-context matches answer cleanly and uncovered
    `Phase::Answered` heads survive term changes.
  - `v7_a_hundred_and_twenty_eight_spread_writers_are_each_answered_with_no_stale_base` passes 5 of 5 consecutive runs
    in both `Persisted` and `Replicated` classes with zero stale-base refusals and zero `UnknownOutcome` answers once
    `compact_keep()` preserves live followers' in-threshold batch tails.
  - `c4_compaction_keeps_a_replicating_followers_tail_and_none_for_a_probing_or_suspected_one` and
    `c4_compaction_keeps_no_tail_for_a_replicating_follower_behind_past_its_threshold` (`rev-w3d1-r2-claude` P3) test
    the `compact_keep()` falsifier below, with member 3 cut off. A replicating peer keeps exactly `durable - matched`.
    A suspected or probing peer keeps nothing. A peer behind by more than one threshold lets the leader's log start
    past it. Removing the `Replicate` filter, the threshold filter, or both fails at least one of the two tests. With
    both removed, all 52 targeted tests passed before these two were added.

### Falsified by

- a batched write's answer or token computed on pages of a write that was never proposed;
- two state-changing writes sharing one entry, or a write's entry carrying another write's pages or bytes;
- a page an overlay served found in the shared pages, or read by a later transaction, after the overlay is cleared;
- a write prepared over an overlay reading the committed version of a page the overlay holds, as the first build
  did beside a closing segment (the finding above);
- a batched write acknowledged with a token whose rows a member doesn't hold once the batch has applied;
- a chained `Phase::Proposed` or `Phase::RefusedChained` write answered `Ok` from log-index coverage alone without its
  own exact-context `Applied` or `committed_verdict` match, across either a term/leader change or an installed
  snapshot;
- a follower's chained batch rebased across an intervening leader write that conflicts with any entry `E_2..=E_k`, or
  partially rebased;
- `pre_drain_submits` reordering a `Submit` ahead of an earlier non-`Submit` input or draining past `command_bound()`;
- a dead, suspected, probing, or behind-by-more-than-threshold peer pinning the leader's compaction via
  `compact_keep()`;
- a batch's entries reaching a follower whose window holds them in more than one append, any member's record (a
  leader's append, a follower's forward) past the wire record's bound it was built to, a write refused because a
  write behind it in its batch was past its proposal's room, a follower acknowledging only a prefix of them, or a
  refused proposal leaving some of them in the log;
- the 32-writer commit rate on three members no better than the 1-writer rate.

## Decision (W3D-1 fix A): pipelined leader batches (2026-12-01, CP-T1.13; built)

### What was wrong

A leader had one batch in flight (`Actor::pending`). The next batch waited in line until the one before it applied,
so its barrier never overlapped the flushes before it, and each batch's commit was a write of its own: hyper-durable
writes a commit that moved alone when the fence asks for it (`Writes::fenced`), because no later entries write was
there for it to ride (`replica.rs` take_ready, "A commit that moved alone rides a later write").

### The decision

- **State.** `Actor::chain: Option<Chain>` is Some while `pending` is this leader's proposed chain: its term, its
  namespace, its `tip` (the point its last entry makes) and each batch's pages with its last entry's index
  (`Chain::laid`), dropped as that entry applies. `Actor::next: Option<Pending>` is at most one batch past the
  chain, at its own barrier or out on the session worker. `settle_chain` keeps them true after release, decide and
  expire: the chain ends when `pending` ends or the term or lead moves, and once `pending` ends, `next` takes its
  place, so `pending.is_none()` still means nothing of this member's is in flight for every other waiter (owner
  sessions, slots, member changes, compactions).
- **Start (`pipelines`).** A submit starts `next` while the chain is in flight only if it writes to the chain's
  namespace (never a compaction step), no batch is past the chain already, this member leads the chain's term with
  no write slot, turn, seed, class, member change or transfer under way, its log ends at the chain's tip, and the
  batch's room ([`Room`]) holds one more entry that writes, at its fewest bytes (`Prepared::min_encoded_len`, with
  the stamp `encoded` adds): the stamp (24 bytes), the baseline's prefix and declaration where one is declared,
  the tip's index and term as varints, one whole page (`validate_pages`: the list's length, the lowest page id,
  the 4096-byte page's two-byte length and its bytes) and, on a timed base, an empty read set's two bytes; 4126
  bytes untimed at the fewest, never a bare page's 4096. A write whose session read more pages than its entry
  carries goes without its read set, two bytes fewer: held to this, it waits for the chain to apply instead. So a
  call never starts where no write of it could fit. There is no picked depth: the bounds are the room and the
  waiting line's. Each batch crosses its own ReadIndex barrier, asked after its writes arrived
  (`waiting.fence()`); at it, its deadline wakes the owner (`Actor::deadline`).
- **The line's order (`Arrival`).** `Actor::receive` is told where a submit came from. One from the command queue
  (`Arrival::New`) waits behind every submit already in line, so a write never pipelines past a query or another
  namespace's write that came before it, and a stream of writes can't hold the line back while the chain grows. The
  line's first, taken to start (`Arrival::Front`), keeps its place at the front if it can't, so the line stays in
  its order of arrival.
- **The write slot.** No follower's write slot begins while `pending` or `next` is out on the session worker
  (`start_slot`): the leader appends that batch's entries when it comes back, which a slot begun meanwhile would not
  hold ("the write slot": the leader appends nothing of its own while a slot is held). A batch at its barrier, either
  one, is the leader's own write to prepare when its turn is owed.
- **Run.** A batch extending the chain prepares at `chain.tip` over the chain's pages, later batches' over earlier
  ones' (`Chain::pages`), and its first write is held to the room: behind a chain it is never alone
  (`Room::alone`), whether or not the chain's entries committed, as the chain's pages hold the budget's room
  whatever the log holds uncommitted. The chain's pages are a second copy of its entries' data, held outside the
  replica's budget, so the budget's room is charged with them (`Chain::bytes`), and a batch behind the chain takes
  half of what is left past them (`CHAIN_COPIES`): each byte it proposes is held twice until it applies, in the
  log (charged to the budget) and in the pages it lays. As a batch is decided, the chain starts or extends only
  while its pages and the pages it already holds fit what the budget has left past the batch's entries; past that
  the chain ends, so the entries and the pages together never pass the budget's limit. Only a write whose entry
  took the room lays its pages under the next and moves the point the next is prepared at (`Back::tip`,
  `Back::entries`): one past the room ends the batch and lays nothing. The group's first stamped entry (a base not
  `timed`) ends its batch, as its apply makes the closed time's table beyond its pages.
- **Decide.** A batch prepared over a chain's pages (`Back::over`, with the index applied as it was handed off)
  proposes only while the chain still stands at the point it was prepared at, its writes joining the chain's
  batch; a write that wrote nothing, or refused there in its lead, is held behind the chain's last write and
  answered as it applies. Once every entry it read applied and none of them was refused since it was handed off
  (`Actor::refused`, raised by every answered entry whose apply was refused, first thing in `release`), it is
  decided as one prepared at the applied point; otherwise nothing it read stands: its data waits in line again,
  and a call, or a refusal (`NotLeader` once the lead moved), is answered now. A batch starts or extends the chain
  only if it is on the log it was prepared on and every entry whose pages the worker laid was proposed,
  contiguously at the log's end; any other proposal ends it, and so does a batch past the chain whose first entry
  finds no room, so its write waits for the chain to apply instead of starting behind it again. A proposal refused
  whole answers its first proposed write with the refusal; writes held before it stand.
- **End.** A refused, displaced or term-ended chain ends as a batch does (`Pending::next`, `expire`, displaced):
  a proposed write is answered `UnknownOutcome`, never a guess (7d995d60's fail-closed rule), and a write that
  proposed nothing gets a known outcome: requeued at its barrier, or decided as any batch whose lead moved. An
  owner that ends answers `next`'s writes with its reason, as they proposed nothing. `release` settles the chain
  before it lets a read barrier's write go on, so a `next` whose `pending` just applied goes on in its place.

### Evidence

- Red first on `68822efd`: `c4_pipelined_a_leaders_next_batch_is_proposed_while_the_one_before_it_waits_on_its_flush`
  failed, the write of 2 not proposed while the write of 1 (at 4) waited on the leader's held flush (applied 3).
- `c4_pipelined_a_chained_batchs_commit_rides_the_next_batchs_write`: the same two writes with the leader's flushes
  held, pipelining off and on (a test's control). The leader wrote its commit alone twice off and once on. A commit
  rides the first write whose `Ready` states it, so the test lets the leader's flushes go only once the write of 2
  is proposed and the leader knows the write of 1 committed; without that wait, followers acknowledging late under
  load made it fail about 1 run in 15.
- `c4_pipelined_a_write_never_passes_a_query_waiting_before_it`: red first on `70deacf8`'s production code (the write
  of 2 was proposed past the query waiting before it); with `Arrival`, the query runs first and counts one row.
- `c4_pipelined_a_followers_write_slot_waits_for_the_leaders_next_batch`: with `next` out on the session worker and a
  follower's barrier waiting at the leader, no slot begins; it begins once `next`'s entries are proposed.
- `c4_pipelined_a_batch_reads_and_rewrites_the_unapplied_rows_of_the_batch_before_it`: a batch adding 10 to every
  row, proposed behind the unapplied insert of 1 and 2, leaves exactly 11 and 12 on every member.
- `c4_pipelined_a_chain_whose_lead_moves_ends_unknown_and_leaks_nothing`: two chained batches proposed and a third
  submitted, the lead handed off with the flushes held. Both proposed writes are answered `UnknownOutcome`, the
  third gets a known outcome every member agrees with, and the old leader's admission gives back every byte.
- Round 7 (blind review of `bb438f41`), red first on `bb438f41`'s production code:
  `c4_pipelined_a_write_past_its_batchs_room_lays_no_pages_and_no_write_behind_it_is_lost` (a write past its
  batch's room on the worker, proposed once the room grew, left its pages out of the chain: every member held
  1, 10 and 30, the acknowledged 20 lost); `c4_pipelined_a_next_call_whose_lead_moved_while_it_ran_is_refused_not_leader_never_fenced`
  (the old leader fenced, "a batch read over a chain that no longer stands");
  `c4_pipelined_a_next_batch_at_its_barrier_wakes_its_owner_at_its_deadline` (the leader's next wake was its tick,
  5 ms past the next batch's deadline); `c4_pipelined_a_call_without_a_pages_room_behind_the_chain_waits_and_commits`
  (no pass on the base: the run did not end in 90 s; the cause is inferred, not traced: the call, behind a chain
  its followers had committed, taken as alone past half a page of room).
- Round 8 (blind review of `ef2a6d70`), red first on `949b3d0d`'s production code:
  `c4_pipelined_a_call_with_a_pages_room_and_no_more_behind_the_chain_waits_and_commits` (with room for exactly a
  page's data behind the chain, the call started there and the leader sent a 4294-byte record past the 4273-byte
  wire); `c4_pipelined_a_chains_pages_never_pass_what_its_replicas_budget_has_left` (the chain held 4096 bytes of
  pages with 0 bytes of the budget left at its start, and 8192 with 5880 left at its extension). The fewest bytes
  of a write's entry are counted by hand in `a_writes_fewest_encoded_bytes_are_a_one_page_writes_counted_by_hand`
  (4102, 4104 with an empty read set, 4153 under a declared baseline).
- The throughput effect (about 2x by the diagnosis: a batch's commit rides the next batch's write, and its barrier
  overlaps the flushes before it) is inferred, not measured; it is measured at load average under 2 (§7).

### Falsified by

- a batch proposed behind a chain whose tip is not its log's last entry, or in another term;
- a write prepared over a chain's pages answered before the chain's write it read applies, or answered `Ok` when
  that write is refused;
- a chain's pages kept after the entries that carry them applied, or a batch handed off past the room the chain's
  pages leave;
- a chain's pages more than what the replica's budget has left past its entries, or a call started behind a chain
  whose room is short of `Prepared::min_encoded_len` and its stamp;
- a proposed write of a chain whose lead moved answered with anything but `UnknownOutcome`;
- a leader's commits written alone no fewer with pipelining on than off for the same writes;
- a submit started, or taken into a batch, before one that waited in the line before it;
- a follower's write slot begun while the leader's `pending` or `next` is out on the session worker;
- a chain whose pages lack an entry it proposed, or hold one it did not, or a batch decided as prepared at the
  applied point over a chain entry refused at its apply;
- a leader fenced, or a call answered other than `NotLeader`, as a lead moves while `next` runs;
- a batch's write prepared behind the group's first stamped entry before it applied.

## Decision (W3D-3a): peer busy-time carriage and natural group commit (2026-12-01, CP-T1.13; built)

### What was wrong

Live 3-node persisted-class benchmarks at 32 writers on `33ba3b26` were bimodal between ~30 w/s (`p50 ~1,065 ms`) and ~145 w/s, collapsing whenever the host was calm. Two defects compounded:

1. **Collapsed per-peer carriage window (`Actor::carry`).** `Actor::carry` weighed each peer's `Drain` once per tick without calling `Drain::came` or `Drain::dry` on per-peer queues, and converted an unmeasured `None` rate via `.unwrap_or(0).max(RECORD_BYTES)`. Quiet 129-byte heartbeats drained in microseconds were divided by the full 10 ms tick interval (`~12.9 KB/s`), collapsing `carried` to `RECORD_BYTES` (`120 B`) and `inflight_window` to `240 B` (`<<` one ~20.5 KB write entry). Under `hyper-raft`'s `Inflights`, a 30-entry batch was throttled to 1 entry per follower `F_FULLFSYNC` round trip until a host stall inflated RTT above 20 ms.
2. **Eager 1-write pipelining during leader disk flush.** Because `Actor::joins_chain` allowed starting `next` while the leader's own log flush was still in flight (`in_flight() > 0` or `unstable` non-empty), the very first writer arriving after batch 1 proposed immediately peeled off as a 1-write `next` batch, fragmenting concurrent writers instead of coalescing them while the leader's disk was already busy.
3. **Stale chain retention on diverged log tip (`rev-w3d1-fixa-r3-agy` P3).** `Actor::settle_chain` only cleared `self.chain` when `pending` ended or the leader/term changed, keeping `Chain::laid` overlay pages allocated when an unrelated entry appended past `chain.tip.point()` in the same term.

### The decision

- **Per-peer busy-time carriage (`Outgoing::paths`).** Each peer's outgoing queue depth (`queued`) and `Drain` live together in `Outgoing::paths` (bounded by `limits.members`, pruned on every `carry()` to active configuration members, and seeded from any records still in `Outgoing::messages` when a removed peer rejoins so partial drains never call `Drain::dry` prematurely) using a monotonic clock shared on `Control::{clock, started}`. `Actor::release` calls `Drain::came` on `0 -> 1` (and `Drain::dry` if `Egress::Shed` empties a peer); `ReplicaHandle::drain` calls `Drain::drained` and `Drain::dry` on `1 -> 0` under the same `outgoing` lock. `self.outgo` (overall QB.1/QB.2 bound) is untouched. In `Actor::carry`, when `path.drain.carried(round_trip)` is `None` (unmeasured or sub-tick drain), `set_carriage` is skipped instead of clamping to `RECORD_BYTES`.
- **Event-driven natural group commit (`Actor::leader_log_busy`, zero picked constants).** `Actor::joins_chain` requires `!self.leader_log_busy()`, where `leader_log_busy() = self.replica.in_flight() > 0 || !self.replica.core().raft.log().unstable().entries().is_empty()`. When `pending.is_none() && next.is_none()`, a lone writer starts immediately (zero coalescing delay, zero timers). While the leader's log is flushing, arriving submits accumulate in `self.waiting` in strict FIFO order; when the flush completes (`Bell::ring` -> `drive()` drains `in_flight() == 0` and `unstable.is_empty()`), `Actor::step` immediately pops the front of `self.waiting`, pre-drains channel submits, asks one ReadIndex barrier, fences all waiting writes (`waiting.fence()`), and drains every compatible write up to `Room` into one batch over `Chain`.
- **Observability (`amphora_replica_batch_writes`).** `ReplicaMeter::batch_proposed` records proposed batch write counts (`appending > 0 && proposal.is_ok()`) in `Actor::decide_back` into 15 power-of-two buckets (14 finite bounds `<= 1, 2, 4, ..., 8,192` derived in `const` arithmetic from the append page format ceiling `(COMMAND_BYTES + ENTRY_FIXED_BYTES + 4 * size_of::<u64>() + STAMP_BYTES + COMMAND_ENVELOPE) / (ENTRY_FIXED_BYTES + 4 * size_of::<u64>() + PAGE_BYTES) = 8,093 -> 2^13 = 8,192`, plus `+Inf`) exported via `REPLICA_METRICS` and `ReplicaCounters::{batch_writes, batch_writes_total}`.
- **Diverged-tip chain cleanup (`Actor::settle_chain`).** `settle_chain` clears `self.chain = None` whenever no chain stands or its term differs (skipping `self.last_point()` when idle or unstanding), and clears `self.chain = None` whenever a standing chain's `chain.tip.point()` diverges from `self.last_point()`, freeing stale overlay pages immediately.

```mermaid
flowchart LR
    Submits["Arriving submits"] --> Check{"pending / next none?"}
    Check -- "Yes (idle)" --> StartNow["Start immediately (0 ms delay)"]
    Check -- "No (chain active)" --> Busy{"leader_log_busy()?"}
    Busy -- "Yes (in_flight > 0 or unstable)" --> Wait["Accumulate FIFO in waiting"]
    FlushDone["Leader F_FULLFSYNC ends (Bell::ring -> drive)"] --> Pop["Pop front, pre-drain, 1 ReadIndex, waiting.fence()"]
    Wait --> Pop
    Busy -- "No (leader flush idle)" --> Pop
    Pop --> Batch["Drain up to Room -> 1 propose_entries -> amphora_replica_batch_writes"]
    Batch --> Send["Outgoing::enqueued (Drain::came 0->1) -> Host drain (Drain::dry 1->0) -> carry()"]
```

### Evidence

- **Red-first unit tests on unpatched `33ba3b26`:**
  - `w3d3a_idle_heartbeats_never_collapse_carried_window_below_entry_size`: failed before fix with `idle heartbeats collapsed peer 2 inflight byte_cap to 240 (<= 16384, rtt=Some(1.880202ms))`. Passes after fix with all 4 batched entries delivered in one `MsgAppend` and `byte_cap > 4 * PAGE_BYTES` for both timed and zero-time (`None`) drains.
  - `w3d3a_submits_arriving_during_an_in_flight_leader_flush_coalesce_into_one_batch`: failed before fix (`left: 5, right: 4`: W2 proposed alone during W1's held leader flush). Passes after fix: all 8 staggered writes coalesce into 1 batch observed in `amphora_replica_batch_writes` (`batch_bucket(8)` count = 1, `batch_writes_total` delta = 8).
  - `w3d3a_query_between_batched_writes_keeps_strict_fifo_order`: failed before fix (writes jumped ahead of `waiting`); passes after fix (`Q == 3`, tokens strictly ordered `1..5`).
  - `w3d3a_settle_chain_clears_chain_on_diverged_log_tip`: failed before fix (`self.chain` stayed `Some` after an unrelated log entry appended); passes after fix.
  - `w3d3a_single_writer_starts_immediately_with_zero_coalescing_delay`: passes with zero clock advance.
  - `w3d3a_batch_bucket_ceiling_matches_wire_page_and_room_takes`: failed before fix (`16384 != 8192`); passes after deriving `LAST_BATCH`/`BATCH_BUCKETS` (`15` slots, last finite `8,192`) directly from the append page format ceiling.
  - `w3d3a_rejoining_peer_reconciles_queued_depth_and_preserves_busy_interval`: failed before fix (`(1, 0) != (1, 1)`); passes after seeding rejoining `PeerPath` depth from `Outgoing::messages` under the `outgoing` lock (`(1, 1) -> (2, 2) -> (1, 1) -> (0, 0)`, no premature `dry()`, full 12 ms busy interval weighed).
  - `w3d3a_settle_chain_skips_last_point_when_no_chain_can_stand`: failed before fix (`last_point_reads` delta `1 != 0` when idle); passes after short-circuiting `last_point()` unless `chain.is_some() && stands && chain.term == term`.
  - Regression gates: `queue_bound_a_burst_at_start_is_held_by_the_room`, `window_slow_flooded_fast_starved`, `meter::tests::the_replica_metrics_are_the_ones_the_design_names`, and all `database::replicated` tests pass (7 W3D-1 `c4_pipelined_*` test setups updated from holding `gates[leader]` to holding followers' gates so leader flush completes while `first` remains unapplied; `overlap` releases followers and delivers their quorum acknowledgement to the leader before `second`'s durable write while keeping the original `leader.log().committed() >= first_at` assertion in both pipelining modes).
- **Live release benchmark (`amphora-bench --repl commit --system amphora --class persisted --batch 1 --text-bytes 600 --deadline-s 10 --relay-records 128 --warmup-s 1 --seconds 4`, macOS `Darwin 25.4.0 arm64`, 18 CPUs, 128 GiB RAM, 2026-12-01, built from `33ba3b26` + W3D-3a patch; host `load1` was `9.0–19.0` due to parallel host activity, above CLAUDE.md §7's `< 2` calm-host bar):**
  - Writer sweep (`--route leader`, `load1 = 9.27–10.89`, 0 deadline misses throughout):
    - `1w`: `19.00 w/s`, `p50 = 52.74 ms`, `p99 = 79.87 ms` (no regression vs `~17.25 w/s` baseline)
    - `2w`: `23.25 w/s`, `p50 = 88.06 ms`, `p99 = 299.01 ms`
    - `4w`: `34.50 w/s`, `p50 = 112.64 ms`, `p99 = 182.27 ms`
    - `8w`: `65.50 w/s`, `p50 = 109.57 ms`, `p99 = 229.38 ms` (vs `29.25 w/s` baseline)
    - `16w`: `100.25 w/s`, `p50 = 141.31 ms`, `p99 = 495.62 ms`
    - `32w`: `254.00 w/s`, `p50 = 96.26 ms`, `p99 = 311.30 ms` (vs `27–31 w/s` bimodal baseline)
  - 5-run `32w` stability (`--route leader`, Pass 1 under host spike `load1 = 9.01–18.13`): `198.75, 126.00, 255.25, 148.50, 170.50 w/s` (mean `179.80 w/s`, median `170.50 w/s`, `CV = 27.83%`, 0 misses, zero collapse to 30 w/s).
  - 5-run `32w` stability (`--route leader`, Pass 2 at `load1 = 11.95–13.53`): `209.50, 249.00, 245.00, 291.75, 219.75 w/s` (mean `243.00 w/s`, median `245.00 w/s`, `p50_median = 129.02 ms`, `CV = 13.14%`, 0 misses).
  - Spot check (`--route spread --writers 32`, `load1 = 19.00`): `68.00 w/s`, `p50 = 393.22 ms`, `p99 = 1,024.00 ms`, 0 misses.

### Falsified by

- quiet heartbeats drained within microseconds collapsing any peer's `inflights.byte_cap()` below one write entry or throttling a multi-entry batch to 1 entry per round trip;
- an unmeasured (`None`) per-peer drain clamping `set_carriage` to `RECORD_BYTES`;
- writes arriving staggered during an in-flight leader log flush peeling off into 1-write batches instead of coalescing into one proposal observed in `amphora_replica_batch_writes`;
- a lone writer on an idle leader waiting for any timer or coalescing delay;
- a query queued between writes during an in-flight flush observing a write submitted after it;
- `Actor::settle_chain` retaining `self.chain` after `last_point()` diverges from `chain.tip.point()`.

## Decision (W3D-3b): one full flush per solo Raft log frame via barrier-ordered confirm and 5-target direct FUA / write-through (2026-12-01, CP-T1.13; built)

### What was wrong

Each solo Raft log frame in `hyper-log::Device::frame()` paid **2 full device flushes** on macOS and Windows (and on Linux in Amphora):
1. Write `frame S` + `record S (confirms = S-1)` -> `sync_data()` (#1).
2. `Device::confirm()` writes `confirm S (confirms = S)` via `write_durable_at()` -> fell back to `write_all_at + sync_data()` (#2) because:
   - macOS has no single-write FUA primitive (only `fcntl(F_BARRIERFSYNC)` ordering and `fcntl(F_FULLFSYNC)` flush);
   - Amphora opened its Raft log with `CachingRequest::Buffered` (`replicated.rs:2925`), leaving Linux `pwritev2(..., RWF_DSYNC)` FUA unused;
   - Windows `DeviceFile` had no paired `FILE_FLAG_NO_BUFFERING | FILE_FLAG_WRITE_THROUGH` handle (`FILE_FLAG_WRITE_THROUGH` is per-handle in Win32 `CreateFileW`, not per-write).

Collapsing the two persist records into one single-record frame (Option B) was **rejected** because it breaks `FORMAT = 3` / `FORMAT_SEALED = 4` and violates **AGL+18 §3.3.3** (Alagappan et al., FAST '18, "Protocol-Aware Recovery for Consensus-Based Storage", https://www.usenix.org/conference/fast18/presentation/alagappan), which requires distinguishing an unacknowledged torn tail from post-ack corruption (`Record::Uncertain`).

### The decision (Option A — zero picked constants, 5 first-class targets)

- **Ordering barrier primitive (`hyper-block` `BlockFile::barrier_data() -> Result<Barrier, DiskError>`):**
  - **macOS arm64:** On regular files (`!self.node`), `node/macos.rs` (in `hyper-raft`'s `UNSAFE_ALLOWED`, leaving `file.rs` 100% `unsafe`-free) issues `libc::fcntl(fd, libc::F_BARRIERFSYNC)` (Apple `fcntl(2)`: enforces write ordering without flushing the drive's volatile cache). On `ENOTSUP`, `EOPNOTSUPP`, or `EINVAL`, `DeviceFile` latches `barrier_supported = false` and returns `Ok(Barrier::Unsupported)` for seamless runtime fallback; real I/O errors (`EIO`, etc.) return `Err(DiskError::Io)`.
  - **Linux amd64/arm64 & safe-to-deploy layout preservation:** `barrier_data()` returns `Ok(Barrier::Unsupported)`. `replicated.rs` (`open_raft_log_file`) opens the Raft log with `CachingRequest::Buffered` at `4096` first (preserving creation semantics, btrfs `FS_NOCOW_FL` on empty files, and the volume's buffered `layout_block()` — `4 KiB` on APFS/ext4/XFS/NTFS, `16 KiB` on HFS+, `64 KiB` on 64K Linux/ZFS — across upgrades and rollbacks), then upgrades to `CachingRequest::PreferDirect` at that exact `layout` when accepted (`direct.caching() == Caching::Direct && direct.layout_block() == layout`), falling back cleanly to the already-open buffered handle otherwise. On Linux this unlocks `O_DIRECT` + `pwritev2(..., RWF_DSYNC)` FUA, and `pwritev2(..., RWF_DSYNC)` also runs on `Caching::Buffered` handles (checking alignment only when `Direct`) with a per-handle `dsync_supported` latch falling back to `write_all_at + fdatasync` on `EOPNOTSUPP`, `EINVAL`, or `ENOSYS` — raced dynamically by `Costs::flushing_is_cheaper()` (zero picked constants).
  - **Windows amd64/arm64:** `barrier_data()` returns `Ok(Barrier::Unsupported)`. `refuses_direct` falls back cleanly on both `ERROR_INVALID_PARAMETER` and `ERROR_NOT_SUPPORTED`. On regular files (`!node`), `node/windows.rs` (in `UNSAFE_ALLOWED`) reopens the paired write-through handle directly from the primary handle via Win32 `ReOpenFile` with `FILE_GENERIC_WRITE`, `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`, and matching caching flags (`FILE_FLAG_NO_BUFFERING | FILE_FLAG_WRITE_THROUGH` when `Direct`, `FILE_FLAG_WRITE_THROUGH` alone when `Buffered` so both handles bind to the exact same kernel file object across concurrent renames and Windows Cache Manager never mixes cached and unbuffered handles), used by `write_durable_at()` (`Ok(Durable::Written)`) and raced dynamically by `Costs::flushing_is_cheaper()`; reopen failure falls back cleanly to `write_all_at + FlushFileBuffers`.
  - **`LogDevice` delegation (`replicated.rs`):** `LogDevice::barrier_data()` routes through `DiskSwitch::pass("a barrier")` to `DeviceFile::barrier_data()`, preserving `LogDisk::{Hung, Cut}` fire drills.
- **Deferred-publication barriered solo confirm (`hyper-log` `Device::frame()`):**
  - After writing `f.frame` + `f.record (confirms = S-1)`, latch `f.more = f.more || self.follows(f.sequence)` once (so a consumed successor notification on `self.more` is never lost by `frame_unbarriered()`'s post-flush check). If `!f.more` and `barrier_data()` returns `Ok(Barrier::Ordered)`:
    1. Do **NOT** publish `Completion::Frame` and do **NOT** answer `f.before` yet.
    2. Write `f.confirm (confirms = S)` at `f.record_at`.
    3. Call `sync_data()` (**1 single `F_FULLFSYNC`**).
    4. **ONLY AFTER** `sync_data()` returns `Ok(())`: publish `Completion::Frame`, answer `f.before` and `f.these` durable, record 1 flush (`LogStats::flushes += 1`, `LogStats::barrier_confirmations += 1`), and return `Completion::Confirm`.
    5. On `Barrier::Unsupported` or `f.more`, execute the existing unbarriered `sync_data()` -> `confirm()` path unchanged (re-checking `self.follows(f.sequence)` post-flush when `!f.more`).
- **Ordered-epoch crash model (`hyper-sim` & `hyper-block::sim`):**
  - `Device` tracks barrier-sealed epochs (`sealed: Vec<BTreeMap<u64, Vec<u8>>>`) ahead of the open dirty epoch (`dirty: BTreeSet<u64>`). `Device::barrier()` seals an epoch without updating `durable`. `Device::write_durable()` settles every sealed predecessor epoch in order (and drops their recorded entries) before making the durable write persistent while leaving unrelated open-epoch writes volatile. `Device::states_since_flush()` records barrier epoch boundaries per write so omissions occur only within the last epoch represented in a crash image (keeping no-barrier enumeration bit-for-bit identical). `Crash::LoseAll` drops all epochs; `Crash::Random` and `Crash::Partial { complete_epochs }` enforce prefix ordering so no sector of epoch `k + 1` (`confirm S`) can survive unless every sector of epochs `<= k` (`frame S` + `record S`) survived, while accurately modeling a torn `confirm S` over `record S`.

### Evidence

- **Red-first tests (failed on unpatched code, green after):**
  - `hyper-log::barrier`: 6 tests covering 1-sync solo frames, non-vacuous torn-confirm recovery across real 512-byte sectors (`Partial { complete_epochs: 1 }`), AGL+18 §3.3.3 `Record::Uncertain` on post-ack bit-flip, dynamic `Ordered -> Unsupported` fallback, deferred-publication fault injection (`sync_data()`, `write(confirm)`, `barrier_data()`), and pipelined successor admission during frame 1's write (3 full flushes + 1 standalone confirm on `Barrier::Unsupported`, 2 full flushes + 1 barrier confirm on `Barrier::Ordered`).
  - `amphora::database::replicated::tests::w3d3b_log_device_delegates_barrier_and_prefer_direct_flushes_once_per_solo_frame` & `w3d3b_open_raft_log_file_preserves_buffered_layout_across_upgrade_and_rollback`: verify `LogDevice` barrier delegation, capability-probed 1-flush confirmation, and `Buffered <-> PreferDirect` upgrade/rollback preservation across host, 16 KiB, and 64 KiB layouts.
  - `hyper-sim::storage::tests`: barrier epoch ordering, `write_durable` settling sealed predecessors while keeping open-epoch writes volatile, and barrier-ordered `states_since_flush()` enumeration.
  - `hyper-block::file::tests`: capability-probed macOS barrier + clone round-trip, Linux/Windows policy unit tests, and 0 upstream `check-contracts.py` violations across all crates.
  - All 24 recorded `hyper-log::equivalence` FNV-1a hashes remain bit-for-bit unchanged.

### Falsified by

- a solo frame on a barrier-capable file issuing more than 1 `sync_data()`;
- a failed final `sync_data()`, confirm write, or barrier after `barrier_data()` answering `f.before` or `f.these` durable or publishing `Completion::Frame`;
- any crash state where `confirm S` survives while any sector of `frame S` is missing or torn;
- a post-ack bit-flip on a barrier-confirmed frame failing to surface `Record::Uncertain` (AGL+18 §3.3.3);
- `ENOTSUP`/`EOPNOTSUPP`/`EINVAL` on `F_BARRIERFSYNC` failing the log instead of latching fallback to `Barrier::Unsupported`.

## Decision (`RAFT-V7-S2C`, Blueprint V7 §1.3 & §2 item 8): wire-chunked `O(page_size)` streaming Raft snapshots (2026-12-09; built)

### What was wrong

After `RAFT-V7-S2A` moved follower validation onto disk-backed `gen-<N+1>/`, three full-image RAM bottlenecks remained across the Raft snapshot pipeline:

1. `hyper_durable::Replica::prepare` materialized the entire database into `Held::snapshot.data: Vec<u8>` via `StateMachine::image`, capping snapshot size at `memory_budget` (`Use::Images` + `wire_room`) and triggering `53200` / `Refusal::TooLarge` whenever logical database size exceeded RAM budget.
2. Leader-to-follower wire transfer serialized that whole `Snapshot::data` blob inside one `MsgSnapshot` record (`Route::Log`), bounding a database's snapshotable size by a single transport frame.
3. `image_fits` / `owner_image_room` coupled full database size to RAM headroom instead of separating per-chunk in-flight RAM from staging disk headroom (`AC-MB.1.2`).

### The decision

- **Metadata-only `hyper-durable` snapshot seam (`vendor/patches/hyper-raft/0021-hyper-durable-streaming-snapshot-descriptor-and-install.patch`):**
  - `hyper_durable::StateMachine` adds three default methods preserving full compatibility for existing callers: `streams_snapshots(&self) -> bool`, `snapshot_descriptor(&mut self) -> Result<(Point, ConfState, u64), Fatal>`, and `install_streamed(&mut self, at: Point, configuration: &ConfState) -> Result<u64, Fatal>`.
  - `Replica::prepare` records a metadata-only `Snapshot { data: Vec::new(), metadata }` in `Held::snapshot` (zero DB RAM allocated at compaction time). `Replica::install` / `write_ready` calls `machine.install_streamed` immediately before the WAL `Write { start }` when `machine.streams_snapshots() && snapshot.data.is_empty()`, preserving Invariant I8 (state machine commit precedes Raft log truncation).
- **Wire-chunked stop-and-wait streaming protocol (`crates/amphora/src/replication.rs::snap_wire` & `crates/amphora/src/database/replicated.rs`):**
  - Magic `b"amphora.snap.chunk.v2\0"` (disjoint from `hyper_raft::wire::VERSION = 1`) carries typed `Frame::{Start, Data}` frames on `Route::Log` and `Frame::{Ack, Abort}` frames on `Route::Control`, each protected by an 8-byte truncated SHA-256 frame checksum and a 32-byte running SHA-256 stream digest across chunks `0..=seq`. Raw wire `MsgSnapshot` records (empty or non-empty) are rejected on streaming machines.
  - Chunk size derives from the LZ4 block window (`SNAPSHOT_CHUNK_TARGET_BYTES = u16::MAX + 1 = 65_536 B`) clamped dynamically by live `Use::Images` stream room (`chunk_payload_budget`, evaluated after opening `Use::Images` stream admission) and continuous monotonic `wire_room` (`image_room().max(CONTROL_RECORD_BYTES).min(room / 2)`, flooring the `Use::Images` term at `CONTROL_RECORD_BYTES` so Raft heartbeats, barrier reads, and snapshot control frames never fence when `Use::Images` room drops to zero while `Use::Queues` has headroom) down to `SNAPSHOT_CHUNK_MIN_PAYLOAD_BYTES = PAGE_BYTES = 4096 B` (zero picked constants).
  - **Leader (`SnapshotExport`, thread `"amphora-snap-tx"`):** intercepts outbound `MessageType::MsgSnapshot` in `Actor::release`, pins a lock-free `Versioned` MVCC snapshot (`PinnedSnapshot` RAII guard), sends `Frame::Start` carrying the `amphora.snapshot.v2\0` + `SnapshotMeta` envelope and `ConfState`, and gates chunk production until `StartAck` supplies the follower's negotiated `max_chunk_bytes`. `ChunkPipeWriter` slices any buffered tail via `split_off(target)` on shrink, and `OutboundSnapshot` re-slices any residual pulled chunk to `negotiated_max.min(local_budget)` before framing and charging (`OutboundSnapPhase::{StartAck, NextChunk, ChunkAck}`). `Frame::Ack { completed: true }` is honored only in `ChunkAck { seq, is_final: true }` with `acked_seq == seq`, and non-completed `Frame::Ack` validates `(OutboundSnapPhase, acked_seq)` before evaluating `negotiated_max`, cancelling on `ResourceExhausted`, or refreshing `last_activity`; outgoing `Route::Log` snapshot frames return `AlreadyQueued` only for byte-identical retransmits and replace stale superseded queued frames in place (`outgoing.bytes` and `PeerPath.queued` updated together), respect `outgoing.bound`, and are sheddable ahead of Raft control traffic.
  - **Follower (`StagedInstall` / `ArmedStagedInstall`, thread `"amphora-snap-rx"`):** validates `Frame::Start` (current term with a known authenticated Raft leader `cur_leader != 0 && cur_leader == from`, non-witness, no active `armed_install` or `unstable().snapshot()`, not covered by `committed` or `log.match_term`, staging disk room, and per-chunk `Use::Images` stream room with its own stream open), resends `StartAck` on duplicate `Start` while `expected_seq == 0` while ignoring stale duplicate `Start` after `expected_seq > 0` (or while armed), and enforces strict 1-in-flight stop-and-wait (`InboundSnapPhase::AwaitingChunk`) via non-blocking `try_send` (`PipeItem::Chunk { is_final }`, `INSTALL_EVENT_SLOTS = 2`) directly into `Storage::install_snapshot_validated` -> `SnapshotReader` -> `DiskFreshTreeBuilder` into `gen-<N+1>/` (`1×` physical write amplification, zero `.snap` staging files). `poll_inbound_snapshot`, `StagedReady`, and `Frame::Data` cancel/reject if a different `cur_leader != 0` is learned. During `InboundSnapPhase::Finalizing`, peer-inactivity `election_timeout` is suspended while the worker completes `finish`/`validate`/`checkpoint(Full)` and emits progress `Ack(final_seq, completed=false)` keepalives; once `StagedReady` arrives, `poll_inbound_snapshot` verifies `unstable().unissued_snapshot()` + `ConfState` before arming `Machine::install_streamed` to release `commit_gate = true` right before WAL `Write { start }`, atomically swapping `CURRENT`.
  - **Compatibility wrappers:** `StateMachine::image` and `StateMachine::install` remain thin compatibility wrappers sharing `encode_snapshot_meta_envelope`, `decode_and_check_meta_envelope`, `validate_staged_snapshot_generation`, and `apply_installed_state` for unowned callers (`bootstrap.rs`, `class.rs`, `tests/replication.rs`, `examples/replica_open.rs`).
- **Per-chunk RAM + separate staging disk admission (`AC-MB.1.2`):**
  - `Machine::image_fits` and `Machine::admits_joiner` check per-chunk RAM (`image_room()? >= MIN_CHUNK_RAM_BYTES`, where `MIN_CHUNK_RAM_BYTES = PAGE_BYTES + DATA_FRAME_OVERHEAD_BYTES + PAGE_BYTES`) separately from full logical snapshot size against `Machine::staging_disk_room()` (backed by `log_bound::image_disk_room` on the filesystem). A database strictly larger than `memory_budget` streams and installs cleanly while chunk RAM exhaustion or staging disk exhaustion still refuses deterministically with `Refusal::TooLarge` (`0` leaked bytes).
- **Cancellation, disconnect, term-change, and hostile-frame safety:**
  - `ReplicaHandle::peer_disconnected` (wired from `serve.rs` and `daemon.rs` on `RECORDS` link loss, gated by monotonic per-link `conn_id` against reconnect ABA races), term change / leader step-down, membership removal, stalled peer timeout, `Frame::Abort`, corrupt checksum/digest, pipelined/out-of-order/truncated chunks, `.v1` / untagged frames, non-leader `Frame::Start` hijack, and raw wire `MsgSnapshot` records all fail closed before `CURRENT` swap: `ArmedStagedInstall::drop` / `StagedInstall::drop` drops receivers before joining and sends `false` to `commit_gate`, causing `Storage::install_snapshot_validated`'s `StagedDirGuard` to delete partial `gen-<N+1>/`, refunding 100% of `Use::Images` charges, leaving the prior `CURRENT` generation intact, and allowing immediate retry.

### Evidence

- `crates/amphora/tests/streaming_snapshot.rs` (`--release`):
  - `streaming_snapshot_larger_than_memory_budget_with_multipage_blobs_and_1x_write_amp`: streams a `> 3.6 MiB` multi-page BLOB database under a `~2 MiB` squeezed `memory_budget` (`outbound_bytes > observed_budget_room`), asserting bounded single-chunk peak RAM (`peak_chunk_ram_bytes < observed_budget_room`), `0` leaked `Use::Images` bytes, `1×` physical write amp (`last_installed_pages_written == last_installed_allocated_pages`, zero `.snap` files, `1` active `gen-*` dir), and byte-for-byte parity across reopen.
  - `streaming_snapshot_chunk_ram_and_staging_disk_exhaustion_refuse_deterministically`: proves deterministic `Refusal::TooLarge` on leader staging disk exhaustion, chunk RAM exhaustion (`< MIN_CHUNK_RAM_BYTES`), and follower staging disk exhaustion with `0` leaked budget/dirs and clean recovery once room is restored.
  - `streaming_snapshot_midstream_disconnect_corrupt_chunk_and_term_jump_cleanup_and_retry`: proves mid-stream disconnect, in-flight chunk corruption, and leadership transfer / term jump each leave `0` leaked `gen-*` dirs, `0` leaked `Use::Images` bytes, intact prior `CURRENT` generation/rows, and clean recovery on retry.
  - `streaming_snapshot_hostile_v1_untagged_out_of_order_truncated_and_raw_empty_rejected`: proves legacy `.v1`, untagged garbage, spoofed raw empty `MsgSnapshot`, out-of-order `Data(seq = 5)`, and truncated final v2 streams all fail closed before `CURRENT` swap.

### Falsified by

- any Raft compaction or leader-to-follower snapshot transfer materializing a full-DB `Vec<u8>` in RAM or refusing solely because logical snapshot size exceeds `memory_budget`;
- peak `Use::Images` allocation during a streaming transfer growing proportionally to database size instead of `O(chunk_size + page_size)`;
- any intermediate `.snap` staging file or `> 1×` page write amplification during follower install;
- `CURRENT` swapping before `SnapshotReader`, catalog validation, `checkpoint(Full)`, final stream digest, and Raft snapshot acceptance all succeed;
- any leaked `gen-*` staging directory or non-zero `Use::Images` charge after disconnect, chunk corruption, term change, hostile input, or drop.

## Decision (`RAFT-V7-S2B`, Blueprint V7 §S2b): Multi-group replicated PostgreSQL 19 on the unified `Versioned` Raft `Machine` (2026-12-09; built)

### What was wrong

`Machine` opened exclusively in `SqliteDialect` and assumed Records/floor tables on every open, bootstrap, snapshot validation, and refresh, while `Daemon::start` refused `ClusterMode::Replicated` + `pg_listen: Some(_)` with `DaemonStartError::ReplicatedPostgresUnsupported`.

### The decision

- **Dialect-aware `Machine` (`crates/amphora/src/db.rs`, `crates/amphora/src/replication.rs`):**
  - `MachineDialect::{Sqlite, Postgres}` parameterizes `Machine::open_with_dialect`, `compute_image_bytes`, `encode_snapshot_meta_envelope`, `validate_staged_snapshot_generation`, and `Actor::refresh`. In `MachineDialect::Postgres`, Records-only `bootstrap_db` and `unproven_floor` checks are skipped, `ReplicatedPostgresDialect` keeps internal `__amphora_*` tables invisible to `pg_catalog` with zero `pg_next_oid` consumption and guards `next_rowid` across failovers, and `advance_with` / `apply_installed_state` / `apply_seed` refresh engine schema, sync `pg_next_oid`, and increment lock-free `catalog_epoch: AtomicU64`.
  - Unconditional monotonic `PG_OID_FLOOR_MAGIC` (`b"amphora.pg_oid.v1\0"`) entries apply `HeaderDelta::pg_next_oid(spent)` in `Machine::apply` (and are classified as `readsets::Wrote::Empty` in `Actor::rebase_writes` so concurrent DML never conflicts), while `on_base`-conflicted PG `.v2` deltas still preserve their `HeaderDelta::BIT_PG_NEXT_OID` floor atomically.
  - `Db::refresh_schema_from_versioned(force)` refreshes in a fixed order: `Connection::maybe_reparse_schema` first, then `force_reparse_schema` when `force` is set (snapshot `install()`, `apply_seed`), then `maybe_update_schema`. `maybe_reparse_schema` calls `Switch::refresh_if_needed()`, so the connection adopts the installed snapshot's storage generation and marks it synced before any scan of `sqlite_schema`. A forced rescan alone does not refresh the `Switch`: right after an `install()` its internal `SELECT ... FROM sqlite_schema` met the new generation mid-statement, `CheckSchemaCookie` answered `SchemaUpdated`, and `apply_installed_state` turned that error into `Fatal`, fencing the `Machine`. It showed only under parallel cluster load, where lagging followers take snapshots. Errors from the refresh still fence the `Machine`; nothing retries them.
- **Non-blocking async PG seam on `ReplicaHandle` (`crates/amphora/src/database/replicated.rs`):**
  - `ReplicaHandle` exposes Waker-driven `ReplicaWaiter<T>` methods (`read_index_async`, `propose_pg_prepared_async`, `advance_pg_next_oid_async`) enqueuing via non-blocking `Room::place` (`MemoryBudget`-bounded) without stalling `hyper-rt` shards, plus shared `engine_database()`, `catalog_epoch()`, and `published_read_point()`.
  - `Input::ReadIndex` unifies sync and async waiters via `ReadReply`; `Input::ProposePgPrepared` and `Input::AdvancePgNextOid` flow through `propose_stamped` on both leader (with OCC/Escrow rebase) and followers (forwarded via `MsgPropose` + leader `rebase_forward`), failing closed with `Refusal::UnknownOutcome` on displacement, term/leader change, or timeout to guarantee zero double-apply.
  - `Actor::publish_status` increments `catalog_epoch` on leader/term changes, invalidating session catalog and prepared caches.
- **Multi-group authenticated peer wire demux (`crates/amphora/src/serve.rs`, `crates/amphora/src/daemon.rs`):**
  - `PG_RECORDS = b'P'` and `PG_CONTROL = b'G'` carry `Route::Log` and `Route::Control` traffic for `<data_dir>/postgres.db` + `<data_dir>/postgres-raft.log` over the existing native mTLS + `HMAC(secret, nonce || kind)` peer listener with independent `peer_disconnected` streaming-snapshot cancellation. Outbound peer queues classify records via `ReplicaHandle::drain_classified`: sheddable records (`MsgAppend`, heartbeats, bulk snapshot chunks) shed at each group's `per_peer_bound`, while sent-once RPCs (`MsgReadIndex`, `MsgReadIndexResp`, `MsgPropose`, votes, hand-offs) evict older sheddable records first and are admitted up to the replica's `MemoryBudget`-derived queue room share so concurrent follower writes never stall or drop RPCs.
  - A node restarted after an abrupt stop rebinds its native (peer) and PG ports at once: `vendor/patches/hyper-raft/0022-hyper-rt-set-so-reuseaddr-on-unix-tcp-binds.patch` sets `SO_REUSEADDR` in `hyper-rt`'s `tcpsys::bound` on Unix while leaving Windows unchanged ([Microsoft: Using SO_REUSEADDR and SO_EXCLUSIVEADDRUSE](https://learn.microsoft.com/en-us/windows/win32/winsock/using-so-reuseaddr-and-so-exclusiveaddruse), cited in `local-owner-transport.md`), so `Daemon` calls `hyper_rt::tcp::serve` on every platform and preserves `EMFILE`/`ENFILE`/`ENOBUFS`/`ENOMEM` accept-error recovery and `Serving::ended` reporting.
  - `Daemon::shutdown` follows `lifecycle::graceful_shutdown` order strictly: refuse new admissions (`57P01`), drain in-flight native and PG sessions, then transfer leadership of both `state.db` and `postgres.db` Raft groups before tearing down peer links.

### Evidence

- `crates/amphora/tests/postgres_replicated.rs` (`--release`, 6 3-node cluster tests) and `crates/amphora/tests/daemon_lifecycle.rs::replicated_mode_supports_pg_listener_and_cli_peers_defaults_pg_off`.

### Falsified by

- any replicated PG write acknowledging (`CommandComplete`/`ReadyForQuery`) before Raft quorum commit or double-applying across failover;
- any aborted PG DDL (`ROLLBACK` or error/25P02) reusing an allocated `pg_class.oid` after immediate leader kill & election;
- any stale `PgCatalog`, prepared statement, or `WireTemplate`/`BridgedAst` read after DDL, streaming snapshot `install()`, or leader failover;
- any `Machine` fenced (`Fatal`) by `SchemaUpdated` while refreshing its schema after `install()`, `apply_seed`, or a DDL apply, including with the six `postgres_replicated` tests run in parallel;
- a restarted node refused its own native or PG port on Unix while its stopped predecessor's connections sit in `TIME_WAIT`;
- any `__amphora_*` metadata table appearing in `pg_class`/`pg_attribute` or consuming `pg_next_oid`;
- any regression to standalone PG 19 (`postgres_wire_1000x`, `pg_olap_joins`, `lib postgres::`) or SQLite/Records replication (`replication`, `sqlite_wire_versioned`).

## Decision (`W12B-1`): O(1) redo accounting, direct metadata `apply_batch`, coalesced `ReadIndex`, and batch-rebased `ProposePgPrepared` (2026-12-11; built)

### What was wrong

Live 3-node loopback `sample` profiles on `52f453d9` showed four avoidable walls inside the Raft replication Actor and state machine:
1. **`Actor::flush` (`storage_redo_bytes`) consumed 42.0% of total `amphora.replica` samples (88% of active Actor time):** `storage_redo_bytes()` called `storage.inspect_redo_segments()` on every `Actor::run_step()`, reading every redo segment from disk behind the `Files::len` mutex (blocked by concurrent `F_FULLFSYNC`), verifying XXHash3, and LZ4-decompressing all frames just to sum byte lengths.
2. **Per-entry SQL/VDBE metadata updates inside `Machine::apply`:** every applied Raft entry executed three SQL `INSERT OR REPLACE` statements (`__amphora_replica`, `__amphora_closed`, `__amphora_pitr_state`) through `prepare_speculative`, invoking `SpeculativeCursor::refresh_speculative_rows()` and publishing the read point per entry rather than per committed batch.
3. **Uncoalesced `Input::ReadIndex` and redundant PG extended-protocol `ReadIndex` round-trips:** concurrent `ReadIndex` callers each launched a separate Raft `MsgHeartbeat` round, and `postgres/execute.rs` issued `ReadIndex` on pure `BEGIN`/`COMMIT`/`ROLLBACK` and on both `Bind` and `Execute` of prepared DML.
4. **One-at-a-time `Input::ProposePgPrepared`:** concurrent PG commits popped individually into separate `propose_stamped` Raft log flushes (`F_FULLFSYNC`) and re-read the Raft log per commit during OCC rebase.

### The decision

- **O(lanes) `storage_redo_bytes` + cached `Flushing` byte counter (`crates/amphora/src/database/replicated.rs`):** `storage_redo_bytes()` now sums `disk.len(File::Redo { lane, turn })` over active redo lanes via `storage.active_disk()` without reading, hashing, or decompressing frames, and `Flushing` refreshes the cached total off-thread after each flush/checkpoint so `Actor::flush()` runs lock-free on the hot path.
- **Direct `Op::Put` metadata encoding + `StateMachine::apply_batch` (`crates/amphora/src/replication.rs`):** `Machine` caches `MetaRoots { replica, closed, pitr_state }` and `conf_encoded` (refreshed on open/seed/install/configuration/schema change) and encodes the three single-row (`id = 1`) metadata updates directly via `rowid_key(1)` + `ImmutableRecord::from_values` (byte-for-byte identical to SQL `INSERT OR REPLACE`). `StateMachine::apply_batch` reuses one `Vec<Op>` buffer, preserves exact per-entry `raft_index = Some(at.index)` for PITR `RecoveryCut::RaftIndex`, and publishes `publish_read_point` once at batch end.
- **Coalesced `Input::ReadIndex` + trimmed PG non-reading barriers (`crates/amphora/src/database/replicated.rs`, `crates/amphora/src/postgres/execute.rs`):** `read_index_waiters` maps one Raft read context to `Vec<ReadIndexWaiter>`, draining consecutive ready `ReadIndex` inputs onto one quorum heartbeat round (preserving strict linearizability because the heartbeat starts after every coalesced waiter arrived). `postgres/execute.rs` skips `ReadIndex` for pure single-statement transaction control (`BEGIN`/`COMMIT`/`ROLLBACK`), `Bind` of prepared `PairedKind::Dml | PairedKind::Txn`, and `Execute` of portals with `!runs_at_execute`.
- **Natural group-committed `Input::ProposePgPrepared` with single-pass incremental rebase (`crates/amphora/src/database/replicated.rs`):** leader `ProposePgPrepared` starts immediately with zero wait when idle (`!leader_log_busy()`) and accumulates FIFO in `waiting` while the leader Raft log flushes. In the replicated class it accumulates only until the wave ahead commits ("Decision (W37A)"). `propose_wave` takes ready PG commits up to `BatchRoom`, reads each intervening Raft log entry at most once ("Decision (W46B)"), rebases disjoint writes against both log and in-batch staged deltas, preserves atomic `spent_pg_next_oid` floors on conflict, and submits the entire wave in one `propose_entries` call (`1` Raft flush + `1` `MsgAppend`).
- **Actor drain claim cache (`crates/amphora/src/database/replicated.rs`):** caches passing `claim_refused` validations across identical `application` claims within one `Actor::drain()` pass at the same applied snapshot.

### Evidence

- Deterministic unit tests:
  - `replication::batch_tests::w12b1_direct_meta_ops_and_apply_batch_preserve_rows_metadata_and_pitr_cuts`
  - `database::replicated::tests::w12b1_storage_redo_bytes_matches_inspect_redo_segments_sum`
  - `database::replicated::tests::w12b1_read_index_coalesces_concurrent_waiters_into_one_raft_round`
  - `database::replicated::tests::w12b1_pg_prepared_batch_coalesces_disjoint_rebase_and_detects_conflict`
- Live 3-node loopback profile (`sample` + `amphora-bench` + `pgbench -M prepared`):
  - `amphora.replica` active `Actor::flush` (`storage_redo_bytes`) samples dropped from `591/1,407` (`42.0%`) to `0/1,423` (`0.0%`; Actor thread `95.6%–97.8%` idle in `Bell::wait`).
  - `amphora-procs-replicated leader w=1`: `32.50 -> 51.75 w/s` (`+59.2%`, p50 `29.18 -> 21.25 ms`); `w=8`: `169.50 -> 224.25 w/s` (`+32.3%`).
  - 3-node PG `point_upsert` (`ins_bench`) `c=32`: `103.24 -> 175.53 TPS` (`+70.0%`, latency `310.0 -> 182.3 ms`); `c=1`: `26.37 -> 30.69 TPS` (`+16.4%`).
- What was left after this (the speculative cursor's copy of the whole table, and a reading of the system at each storage charge) is the next decision's.

### Falsified by

- `direct_meta_ops` producing bytes differing from SQL `marker` + `closed::record` + `closed::pitr_save_state` or losing mid-batch `RecoveryCut::RaftIndex` precision;
- `storage_redo_bytes` diverging from `inspect_redo_segments()` total byte length;
- any coalesced `ReadIndex` waiter observing a pre-arrival snapshot or missing timeout/fencing/shutdown replies;
- any batched `ProposePgPrepared` committing a conflicting write, dropping a `spent_pg_next_oid` floor, or stalling an idle leader (`c=1`).

## Decision (`W12B-1-UNLOCK`): a speculative statement costs the rows it reads (2026-12-11; built)

### What was wrong

A write on a replicated node runs speculatively: over a snapshot of the committed rows and its batch's chained `VersionedOverlay`s, publishing nothing. Two costs of that grew with the table, not the statement:
1. **A cursor gathered its whole table.** After every change to the overlay, the next seek, step or rowid read copied every committed row of the tree into memory, merged the overlay over it and sorted the result. On 100,000 accounts one point update took 198 ms.
2. **Each row copied was charged on its own, and each charge read the system.** `StorageMemory::take` asked `task_info` and `getrlimit` (macOS; `/proc/self/statm` and the cgroup files on Linux, `GetProcessMemoryInfo` on Windows) however few bytes it was asked for.

### The decision

- **A speculative cursor walks the committed leaves as every other cursor does, the chain's rows laid over each leaf's copy** (`crates/engine/storage/versioned/cursor.rs`, `SpeculativeCursor::lay_over`). It keeps only the rows the chain stages on its tree. Going on from a point, the nearest of the leaf's rows and the chain's is taken in turn; a committed row the chain put again or removed is passed over, as `VersionedOverlay::lookup` says. A tree the chain made or dropped has no committed leaves to walk. A copy takes one row where a walk starts and twice the last copy's as it goes on, up to a page's bytes.
- **What a statement keeps as read is unchanged:** a seek's key or the nearest key before it to the row found, a step's two rows, and the last row to the tree's end for a new rowid. The tests that pin those spans pass on the code before this decision too.
- **The storage draws on its thread's credit** (`crates/amphora/src/memory.rs`, `Budget::storage_take`): the per-shard slots the sessions already use, with one reading when the credit runs out, which grants up to twice the slot's last grant while the storage's idle credit stays within what it holds. The storage frees on one thread what it took on another, so each slot counts its takes and its gives apart and `Budget::held` subtracts the sums. A holder short of room takes the shards' idle credit back before any lease's spare.
- **Adds in a transaction of several snapshots fold** (`crates/amphora/src/replication.rs`, `Folded`): one into another to the same column, or into the record the transaction wrote of the row. An add that stays its row's one write is proposed as the first step's, where its bounds are checked past another transaction's add.

### What this does not do

**No statement proposes an add yet.** `Db::record_speculative_escrow` is compiled for tests alone, so a replicated `UPDATE t SET c = c + $1` is a write of the whole row, and two blocks that change one row since the same snapshot still conflict (`40001`). Folding is what such a statement needs of this layer once `postgres/execute.rs` stages one; a step before the last also needs its bounds carried in `Written`, and `readsets::Write::decode` gives every bound to the first step.

After another cursor changes the overlay, a cursor reads the chain's rows of its tree again, so a transaction that puts `k` rows in a table with an index costs `O(k^2)` of its own rows. A range read and a count per tree on `VersionedOverlay` would end that.

### Evidence

Three nodes on one host and one NVMe drive (M5 Max, loopback, `F_FULLFSYNC` 4.2 ms p50 alone), `pgbench -M prepared` at scale 1 (100,000 accounts) and `amphora-bench --repl commit --system amphora-procs --route leader`, 3 s a cell, arms in turn. Other work ran on the host (load 7 to 20), so read the ratios past 2x, not the last digits; raw records and the driver are in the `w12b1_unlock_2026_12_11` metrics. `7e0312ca` is the commit before this one.

| 3-node cell | `52f453d9` | `7e0312ca` | this (each run) |
|---|---|---|---|
| PG `simple_update`, 1 / 8 clients, TPS | 2.9 / 5.9 | 5.1 / 7.7 | 27, 17 / 50, 33 |
| PG `simple_update`, 32 / 64 clients, TPS | 6.4 / 6.4 | 6.2 / 4.1 | 107, 88 / 230, 134 |
| PG `tpcb_like`, 1 / 8 clients, TPS | 2.9 / 1.0 | 4.4 / 1.1 | 28, 23 / 9.4, 7.8 |
| PG `tpcb_like`, 8 / 32 / 64 clients, blocks refused `40001` | 78% / - / - | 73% / - / - | 79% / 94% / 96% |
| PG `point_upsert`, 1 / 32 clients, TPS | 11 / 58 | 19 / 113 | 22, 22 / 150, 136 |
| SQLite `replicated`, 32 / 128 writers, writes/s | 347 / 286 | 331 / 304 | 977 / 2,781 |
| SQLite `persisted`, 32 / 128 writers, writes/s | 311 / 348 | 250 / 327 | 309 / 1,189 |

(A dash is a cell with fewer than ten blocks finished.)

- The speculative cursors of one set of statements charged 600,221 B over 500 rows and 59,842,811 B over 50,000 before, and the same bytes over both now.
- A `sample` of the live leader under `simple_update` finds no copy of a table and no `task_info`; the leader's CPU is idle. The next wall is the Raft log: `hyper-log-io` is busy 98% of the time in a barrier and two flushes a round, about 35 ms with three nodes on one drive.
- `tpcb_like` at scale 1 is bound by its one branch row: blocks that were too slow to meet now meet there and are refused.
- At 8 `persisted` writers `7e0312ca` and this run at about half `52f453d9`'s rate (88 to 115 against 162 to 185 writes/s over three rounds, p50 near 80 ms against 42): the earlier decision's doing, not this one's, and open.

### Falsified by

- a speculative statement's charged cursor bytes differing between a table of 500 rows and one of 50,000 (`w12b1_a_speculative_statement_costs_its_own_rows_not_the_tables`);
- a speculative walk, either way, answering other than a map of the same rows (`a_speculative_cursor_walks_its_chain_over_the_committed_rows_as_one_table`), or keeping a span other than the one it read (`a_speculative_cursor_keeps_exactly_the_spans_it_reads`);
- `Budget::held` off by a byte with the storage quiet, or more reserved than the limit while threads free what others took (`mb1_storage_charges_freed_on_other_threads_stay_within_the_limit_and_all_come_back`);
- a folded delta leaving rows its steps applied in turn do not (`w12b1_a_transactions_folded_steps_apply_as_its_steps_one_after_another`).

## Decision (`W12B-1-ESCROW`): production replicated PostgreSQL `Op::EscrowAdd` (2026-12-11; built)

### What was wrong

After `W12B-1-UNLOCK`, `Folded` and `readsets::validate_rebase` supported commutative `Op::EscrowAdd` deltas in `replication.rs`, but no production statement staged one (`Db::record_speculative_escrow` was `#[cfg(test)]` only and `Written` carried no earlier-step `EscrowSpec`s). Under 3-node `pgbench -M prepared` `tpcb_like` at scale 1, every transaction updated the single hot branch row (`pgbench_branches(bid = 1)`) via a whole-row `Op::Put` plus read-set entry, causing `79%–96%` `40001` serialization aborts (`6.7–7.7 TPS` at `c = 8..64`).

### The decision

- **Production replicated PG escrow staging (`crates/amphora/src/postgres/execute.rs`, `Executor::change` -> `try_stage_replicated_escrow_change`):** when a replicated PG session executes an `UPDATE` (both SimpleQuery `StmtSource::Sql` and Extended Query `StmtSource::Bridged`, zero re-parsing for bridged statements) of the form `UPDATE t SET col = col +/- $delta WHERE pk = $k [AND col >= lo] [AND col <= hi]` (matching both raw binary `+/-` and `pg-analysis`-lowered `pg_proc_177/181/463/464`), Amphora checks full eligibility (`!has_returning`, no triggers, no secondary index on `col`, no foreign keys on `col`, not generated, no multi-column `CHECK`, single-column `CHECK` bounds via `classify_escrow_spec_bounds`, inline width within `max_inline_bytes`, non-null `INT4`/`INT8` cell with exact overflow/bound check). Eligible updates record only the PK index lookup key (`UniqueIntBe8`) in `read_keys` (avoiding table-row read-set pollution) and stage `Op::EscrowAdd` + `EscrowSpec` via `conn.record_speculative_escrow(...)`.
- **Read-after-write demotion (`demote_read_escrow_steps`) and multi-step `Written::escrow_specs` (`crates/amphora/src/replication.rs`):** `ReplicatedSpec` tracks `active_overlay: SharedSpeculative`. Across `renew_capture()` and `finish_replicated_speculative()`, if a later statement in the same transaction reads a row modified by an earlier step's `Op::EscrowAdd` (e.g., `SELECT abalance` after `UPDATE pgbench_accounts`), that `Op::EscrowAdd` is demoted to a materialized `Op::Put` plus table read-set key so serializable read-your-writes is strictly preserved. Untouched earlier-step `EscrowSpec`s travel in `Written::escrow_specs` (charged to the session memory budget) into `Prepared::from_resolved_pg`, while `Folded::folded_cols` ensures any folded or cancelling (`delta == 0`) add drops stale individual specs.

### Evidence

- Deterministic unit & 3-node integration tests:
  - `replication::batch_tests::w12b1_an_add_in_an_earlier_step_keeps_its_bounds_and_rebases_past_anothers_add`
  - `postgres_replicated::w12b1_replicated_pg_tpcb_like_concurrent_branch_escrow_commits_without_aborts` (red on `6ce5f085` at `42/48 = 87%` aborts; green after, verifying `WHERE` guard `UPDATE 0`, `INT4` overflow `22003`, and 3-node conservation across branches, tellers, accounts, and history).
- Paired 3-node loopback `pgbench -M prepared` (`repl_ab.py`, `w12b1_fix_persisted_escrow_2026_12_11/pg_ab.jsonl`, `load1 = 4.1–5.1`, scale 1):
  - `tpcb_like c=1`: `28.9 TPS (0.0% abort)` -> `29.2 TPS (0.0% abort)`
  - `tpcb_like c=8`: `7.7 TPS (86.4% abort, 24 ok / 152 failed)` -> **`58.8 TPS (0.0% abort, 183 ok / 0 failed)`** (`7.6×`)
  - `tpcb_like c=32`: `6.7 TPS (92.7% abort, 23 ok / 291 failed)` -> **`138.6 TPS (0.0% abort, 447 ok / 0 failed)`** (`20.7×`)
  - `tpcb_like c=64`: `6.7 TPS (96.0% abort, 23 ok / 558 failed)` -> **`252.5 TPS (0.0% abort, 810 ok / 0 failed)`** (`37.5×`)
- **`pgbench -i -s 1 -I tgp` (`100k ADD PRIMARY KEY`):** 5/5 consecutive passes on `6ce5f085` (`13.27–16.36s`, `load1 = 2.9–3.7`) plus `12.67s` pass in `pg_ab.jsonl`. The earlier `1/3` `"outcome unknown across leadership change"` failure in `pg_ab.log` occurred under heavy host contention (`load1 = 6.2–16.5`) when the ~100k-op `ADD PRIMARY KEY` Raft entry (~5 MiB sync) exceeded initial unadapted `election_tick * TICK` (`100 ms`) before `repace()` adapted to NVMe flush latency, causing a follower election and leader step-down (`Refusal::UnknownOutcome`, fail-closed without double-apply).
- The `persisted` regression at 8 writers that `7e0312ca` brought (173 to 98 writes/s) was open here. "Decision (`W12B-1-FIX1`)", next, says what it was and ends it.

### Falsified by

- a concurrent `UPDATE ... SET c = c + $1 WHERE pk = $k` committing past a `WHERE` or `CHECK` bound or overflowing `INT4`/`INT8`;
- a transaction reading a column after staging `Op::EscrowAdd` failing to demote to `Op::Put` + `read_keys` and missing a concurrent write conflict;
- an earlier-step `EscrowSpec` losing its bounds through `Prepared::from_resolved_pg` or a cancelling add (`+d`, `-d`) leaving a stale `EscrowSpec`.

## Decision (`W12B-1-FIX1`): a wave leaves whole, and the database's log waits for the raft log (2026-12-11, CP-T1.13; built)

### What was wrong

After `7e0312ca`, three nodes at 8 `persisted` writers ran at about 60% of the rate they had before it. Every flush and
write of every member was traced on the unchanged release binaries (a `DYLD_INSERT_LIBRARIES` interposer on `fcntl` and
`pwrite`). Two facts of the machine frame what it showed. The three members share one drive, which serves flushes in
turn, so the flushes a write costs set the rate. And a `persisted` entry applies only once its commit is durable on that
member (`acts_at_start`), so a wave costs each member two flushes of its raft log, one for its entries and one for its
commit, unless the next wave's entries carry that commit.

1. **Waves left in pieces.** The writers one batch answers write again within a round trip of each other. The first of
   them to arrive asks a read barrier at once, and a write that comes after a barrier was asked may not join its batch
   (`Actor::drain`), so it left with one to three writes and the rest followed in waves of their own. Before `7e0312ca`
   every wave was whole, by accident: the owner's step stood 3 to 4 ms in `inspect_redo_segments`, and the other writers
   arrived while it did. Each piece costs all three members a flush, and the commit of a piece that no later piece
   carried cost them another: the commit-alone frames.
2. **The database's log flushed after every wave, on every member.** No answer waits for that flush, and on the shared
   drive the next wave's did: 3 of the 9 full flushes of a whole wave.
3. **The leader checkpointed after nearly every flush.** `Spacing` spaces checkpoints by the entries that waited in the
   owner's own steps. That was the cost of a page WAL's restart, which ran there. A checkpoint of `Versioned` runs on
   the flushing thread, so it held no step and looked free: 5 a second, four full flushes each. It had been hidden by
   the same slow steps, which counted against the share.

### The decision

- **The database's log is flushed once the raft log has been still** (`log_bound::Stillness`). Still is a step of the
  owner that begins with nothing in flight in its raft log and no write on its way there. How many such steps are enough
  is learned from the flushes themselves: none at first, so a flush follows each apply as before; one after a flush that
  held entries up, twice as many after each more; half after each that held none. It counts steps and not time, so no
  timer is added, and an owner whose flushes hold nothing up flushes as it always did. Only a flush that waited for the
  stillness teaches it. One asked for sooner, for the room it frees, holds entries up whatever the stillness: learned
  of, a steady load would double the wait at each, past any pause, and leave its tail unflushed once it ended.
- **The barrier is asked once more when a batch's writers are coming back** (`Actor::gather`). When the leader's write
  passes its barrier and a write that could join its batch came since the barrier was asked, the barrier is asked again
  and fences those writes too. Every write in a batch has still crossed a barrier asked after it came, so what it reads
  is no older than before. What bounds it:
  - It is asked again once, so a write waits one more round trip at most.
  - It is asked again only if one of the writers whose entries this leader answered wrote again behind it
    (`Actor::returning` counts those still to: up as an entry is answered, down as a write comes, to none at a tick that
    finds the owner with no work in hand). On a quiet log, and for one writer alone, it is not.
  - It never reaches past another input. Once the owner takes anything but a submit (a member's record, a membership
    change, a caller's read barrier), the submits that come after it stand behind it (`Waiting::cut`) and join a later
    batch, as a submit read ahead from the queue already stops there ("Decision (C4)").
  - A follower never asks twice: its second barrier would end its write slot.
- **What stays unflushed is bounded.** A flush is asked at once, still or not, when the database's log is past its room
  (as before), or when the applied bytes it does not cover reach the core's `max_size_per_msg`. That is what one append
  may carry, so applying one command may leave as much there anyway, and it follows the memory budget (memory.md,
  decision 6). A compaction that is due kicks the flusher as before.
- **A checkpoint is charged for what it held** (`Spacing::passed`): the entries the raft log took, or had yet to apply,
  from when the checkpoint was asked for until it ended. The rule and its quantile are unchanged.

Durability is unchanged. An answer leaves when it left before: after a quorum's `F_FULLFSYNC` (`fdatasync`,
`FlushFileBuffers`) and, in the `persisted` class, the member's own flush of the commit. The raft log keeps every entry
until `durable()` covers it (I8), so a restart after a power cut applies again what the database's log lacked. That may
now be up to an append's bytes of entries where it was about a wave's, and until they are applied again a local read can
be that much older ("A local read on a replica" states the limit, and it still holds). While the member runs, a local
read is as fresh as before: it pins the published read point, and waits for that point's flush itself if none has
covered it. None of this depends on the platform: the rules are in the owner, above the flush each OS gives.

### What was tried and left out

Each was a switch in one throwaway binary, measured against the others in turn:
- charging checkpoints alone: 92 writes/s against 98 without it, at 8 writers. The checkpoints were real but not the
  cause;
- a follower's commit riding its next write unless someone waits for it: no gain over the three rules above in any cell,
  for a change to the vendored `hyper-durable`;
- asking the barrier up to four times, or letting no batch start behind another: no better than asking twice.

### Evidence

Three nodes on one host and one NVMe drive (M5 Max, loopback, `F_FULLFSYNC`), `amphora-bench --repl commit --system
amphora-procs --route leader --batch 1 --text-bytes 100`, a fresh cluster a cell, arms in turn, 2026-12-11. `main` is
`f5580f74`. Other work ran on the host (load 6 to 7), so these are checks and not a CLAUDE.md section 7 record; each arm
met the same load, and the change was the faster in every round of every cell. Medians, over five rounds of 3 s at 8
`persisted` writers and two of 2 s elsewhere; raw records and drivers are in the `w12b1_finish_2026_12_11` metrics, the
flush traces in `w12b1_fix1_2026_12_11`.

| class:writers | `main` writes/s | this, writes/s | `main` p50 / p99 ms | this, p50 / p99 ms |
|---|---|---|---|---|
| persisted:1 | 23.2 | 39.0 | 42.0 / 68.7 | 24.7 / 38.4 |
| persisted:8 | 173.0 | 283.0 (least 263.0) | 45.1 / 74.8 | 26.1 / 65.0 (most 96.3) |
| persisted:32 | 341.0 | 896 | 95.2 / 186.4 | 32.2 / 82.7 |
| persisted:128 | 363 | 3,616 | 389.1 / 565.2 | 33.8 / 51.7 |
| replicated:1 | 38.5 | 93.8 | 25.2 / 52.8 | 8.2 / 36.1 |
| replicated:8 | 201.5 | 572.5 | 36.6 / 83.5 | 13.9 / 43.5 |
| replicated:32 | 347 | 1,627 | 93.2 / 155.6 | 19.0 / 53.2 |
| replicated:128 | 344 | 4,660 | 315.4 / 671.8 | 27.0 / 66.5 |

The same build under PostgreSQL 19's `pgbench -M prepared` at the leader (`repl_ab.py pg`, two rounds of 3 s, load 6 to
9), transactions a second, `main` then this: `tpcb_like` 4.7 to 39.8 at one client, 1.8 (66% refused) to 81.0 at 8, 0.7
to 129.1 at 32, 0.4 to 289.0 at 64; `simple_update` 4.6 to 39.5, 6.3 to 74.7, 6.4 to 214.9 and 5.1 to 341.6. None of
this build's 7,702 transactions was refused.

Keeping a batch from reaching past another input costs something at few writers: 230 writes/s with that rule against 261
without it at 8 `persisted` writers, 459 against 488 at 8 `replicated`, and no difference to see at 32 (switches in one
binary, two rounds of 2 s, load 11). Those runs asked the barrier again if a writer was still to come as it was first
asked. The rule built, whether one came back behind it, was not run beside them.

- The trace of `main` at `persisted:8`: 19.3 waves a second, each costing every member one entries frame (24 KiB), one
  commit-alone frame (12 KiB) and one flush of the database's log. Of `6ce5f085`: 47 raft log flushes a second a member
  in frames of 12 to 20 KiB, and on the leader 5.3 checkpoints a second.
- Tests: `w12b1_writes_behind_a_barrier_in_flight_join_its_writes_batch`,
  `w12b1_a_barrier_asked_again_never_fences_past_another_input`,
  `c4_a_write_that_came_after_its_batchs_barrier_was_asked_waits_for_its_own` (a quiet log, then writers coming back),
  `w12b1_after_a_flush_that_held_a_write_the_next_waits_for_a_still_log`,
  `w12b1_a_checkpoint_pass_that_held_a_write_spaces_the_next`, `a_flush_that_held_entries_asks_for_twice_the_stillness`,
  `a_flush_asked_for_with_the_log_at_work_teaches_no_stillness`, `a_checkpoint_pass_spends_the_entries_it_held`.

### Falsified by

- a write in a batch that crossed no barrier asked after it came, or a barrier asked more than twice for one batch;
- a batch that holds writes from both sides of an input that is no submit;
- applied bytes the database's log does not hold flushed that pass an append's bytes with no flush out;
- a flush that held entries up followed by one in the step that applies the next write;
- a backlog (`amphora_replica_flush_backlog_entries`) that stays once writes stop;
- a checkpoint asked while the entries the last one held are not covered a thousand times;
- `persisted` at 8 writers no faster than `f5580f74` in paired runs on one drive.

## Decision (`W15A`): a peer's records are queued as they are read (2026-12-11, CP-T1.8; built)

### What was wrong

`run_peer_records_loop` gave each inbound record to the daemon's worker pool and waited for the owner's whole step
before it read the next one. Two things followed.

1. **A link carried one record a step.** A read asks its leader for a barrier and the answer comes back as a record, so a
   member served at most one read a step a link, whatever it had waiting.
2. **The records that commit a write needed a worker that write could hold.** Native `Q` writes wait for their commits on
   the same workers. Once every worker held a write, none was left to take in the acknowledgements that would commit
   them, and all of them ran to their deadlines: sixteen writers at a member of two workers did.

### The decision

`ReplicaHandle::queue_record` puts each record in the owner's command queue on the link's own shard, with no worker and no
wait for the step, and the link then reads its next one. What bounds it is what bounded the queue before: its bytes and its
inputs, learned from how fast the owner drains it (QB.1).

- **Order.** A link reads a record only once the one before it is queued, so a peer's records reach the owner as sent.
- **A full queue.** The link waits for the event that makes room (`Room::poll_record`): an input taken, its bytes given
  back, the bounds learned again, or the owner's end. No timer polls for it. The link reads nothing meanwhile, so the
  connection holds the peer back. It waits outside the calls' line, so no call holds back the record that finds a leader.
- **No room by the request deadline, or an owner that ended.** The link ends (event `peer_record_refused`), and its peer
  sees the connection close. Before, the record was dropped and nobody was told.

What it gives up: a heartbeat may now wait in the owner's queue behind several of the other link's records, where it
waited behind one. Each is a step of the owner's, and a follower that takes any of them has heard its leader.

### Evidence

Three members on one host and one drive (M5 Max, loopback, `F_FULLFSYNC`), `pgbench -M prepared`, one round of 3 s a
cell, 2026-12-11, with other checks running beside it (load 8 to 10), so these are checks and not a CLAUDE.md section 7
record. The raft leader was proved and not guessed: writes at it kept flowing while each other member was paused in turn.
Records in the `w15a_raft_r1_r2_p0_2026_12_11` metrics (`pg_ab_lane.jsonl`).

| cell | `6adb4410`, TPS | this, TPS | before, p50 / p99 ms | this, p50 / p99 ms |
|---|---|---|---|---|
| select_only, 32 clients, leader | 9,892 | 35,743 | 3.24 / 3.67 | 0.89 / 1.23 |
| select_only, 32, a follower | 5,113 | 24,019 | 3.36 / 7.42 | 1.00 / 1.77 |
| select_only, 32 at each of the three | 7,394 | 23,522 | 18.1 / 25.2 | 5.2 / 6.1 |
| simple_update, 1, leader | 38.9 | 36.1 | 25.4 / 40.2 | 27.8 / 37.1 |
| simple_update, 64, leader | 641 | 729 | 97.6 / 167.2 | 82.3 / 134.2 |
| tpcb_like, 64, leader | 542 | 613 | 115.6 / 198.1 | 104.2 / 189.2 |

One round does not tell the writes from noise. `pgbench -i -s 1` took 14.6 s for 14.3, and in four pairs run side by side
14.5 for 14.1.

The wait for room was run under loom on `line.rs` itself: six models of a waiting link beside the 21 there, every
interleaving or those of at most two preemptions, up to 1.4 million each, with no wake lost.

### Falsified by

- a peer's records taken out of order, or a queue held past its bound
  (`a_links_records_come_in_order_and_a_full_queue_holds_the_link_back`);
- a link woken with no room made, or left asleep with some (`a_record_the_queue_has_no_room_for_is_woken_by_the_room_alone`);
- a write that waits on a worker another write holds
  (`writers_past_a_members_workers_hold_back_none_of_the_records_that_commit_them`).

## Decision (`W15B`): a quiet spell is an election timeout of ticks (2026-12-11, CP-T1.8; built)

### What was wrong

A follower of the replicated class answers for entries it holds in memory only under a promise durable in its log
(hyper-raft R-8). It dropped the promise at the second heartbeat that found nothing taken since the one before. A
learned tick is 0.6 to 1.3 ms here, so heartbeats leave every 1 to 3 ms, and a write that waited for a 4 to 12 ms flush
always saw two of them: the follower dropped the promise and stated it again with the next entries, so every write
waited for a flush, and `replicated:1` ran at 4.4 to 4.6 ms a write where flushes held free gave 0.51 ms (M5 Max).

### The decision

A member that elects on ticks drops its promise once `election_tick` ticks pass with no entry taken (`Raft::tick_held`,
vendor change `0032`); heartbeats no longer count. An election timeout is longer than a flush and a round trip, as a
vote needs both (upstream hyper-raft's `docs/timing.md` §2.3, "The ballot"), so a write that waits for a disk never ends
the spell that would answer the next from memory. A member that takes no ticks keeps the heartbeat rule. What it costs:
after the last write a group states its promise for an election timeout, about 20 ms here, where it stated it for two
heartbeats; a group whose members all lose power inside that window opens marked through the promise, as one did inside
the two heartbeats before.

### Falsified by

- a replicated write that waits for a flush after heartbeats alone
  (`a_replicated_write_behind_heartbeats_alone_is_answered_from_memory`);
- a promise stated past an election timeout of quiet (`a_replicated_group_quiet_for_an_election_timeout_states_no_promise`);
- hyper-raft's `a_follower_answers_for_memory_only_under_a_durable_promise`: heartbeats keep the promise, an election
  timeout of ticks drops it.

## Decision (`W16A`): a member's log is made before its machine (2026-12-11, CP-T1.8; built)

### What was wrong

A member's first open made its machine's versioned folder (`Machine::open_with_dialect`) before its raft log. The
machine writes its replica marker after it makes the folder, so a member stopped between the two left a folder with
neither a marker nor a log beside it, which the open refuses as a standalone versioned database (`database.rs`, the
versioned path probe): a replica killed in its first milliseconds never opened again.

### The decision

The open makes the log first, where there is none: created empty, flushed, and its folder's entry flushed with it
(`log_made_before_machine`; fsync(2) promises nothing for the entry naming a file from the file's own flush, and NTFS
journals folder changes itself). A member stopped anywhere in its first open leaves a log alone, or a log beside a
folder with no marker; the probe lets both through, as the log is there, and the machine adopts the folder. A member
whose machine holds state and whose log is empty is still refused, fenced: its log was lost.

An open refused inside the machine (a bootstrap declaration it refuses, an unproven floor, a database of the other
dialect) removes the log it made, and flushes its folder's entry, unless the machine made its versioned folder before
it refused: that member opens again only with its log beside it (`open_with_dialect`, W16C). A log an earlier open
made stays. Without the removal, a refused open with a first image declared left a log that let the next open, with
none declared, adopt a standalone database (the review of 2026-12-12, `repro_2`).

A replicated PostgreSQL group probes its path the same way before it makes anything (`PgRuntime::open_replicated`):
a standalone database's versioned folder with no log beside it and no first image declared is refused, and its folder
is left as it was. `amphora start --peers` on a folder `amphora postgres` made had adopted it, its log made first.

### Evidence

A fresh member of a three-voter `persisted` group (`amphora-bench --repl-member`, release builds, M5 Max, 2026-12-11,
load 6 to 8) was killed with SIGKILL 12 to 44 ms into its first open, at the same seeded delays for both builds, and
started again on its folder (`--reopen`). On d81d0851, 16 of 20 kills left a versioned folder with no log, and 13 of
the 20 restarts were refused ("uses standalone versioned storage ... without an existing Raft log or bootstrap
declaration"). With the log made first, no kill left a folder without its log, and all 20 restarts opened and made
their log (one-sided Fisher exact p = 6.4e-6). The script is `~/.astack/amphora/repros/w16a-e2-first-open-kill`.

### Falsified by

- a member stopped after its log is made, or while its machine's folder is made, that doesn't open again
  (`a_member_stopped_in_its_first_open_opens_again`);
- a refused open of a legacy or ambiguous database that leaves a log (`replication.rs` and `sqlite_wire_versioned.rs`,
  the refusals "without mutation");
- an open its machine refuses that leaves the log it made beside storage that was there before it
  (`an_open_its_machine_refuses_leaves_no_log_it_made`), or a replicated postgres group that adopts a standalone
  database (`a_replicated_group_refuses_a_standalone_database_and_leaves_its_folder_as_it_was`).

## Decision (W16A-2): leases a follower grants (built 2026-12-11; on in Amphora's groups on the W16A-3 branch, not merged)

The person approved this on 2026-12-11 ("Option A"). hyper-raft's core grants and honors these leases (vendored
change `0033`), and Amphora's groups turn them on (`lease_read`, the start pace's election timeout): a leader's
linearizable read is answered with no round trip and no hop to its owner, while a write's barrier keeps its round
("Decision (W16A-3)", below). Built on the W16A-3 branch, not merged. Followers answering reads from sub-leases
their leader grants (C3) are "Decision (W23A)", below.

### The rules, as built

- **The clock counts through suspend.** The owner feeds `hyper_rt::machine::clock::shard_clock_ns`
  (`CLOCK_BOOTTIME` on Linux, `mach_continuous_time` on macOS, `QueryInterruptTimePrecise` on Windows), never
  `Instant` or a wall clock, through `hyper_durable::Replica::set_lease_clock`, read just before it steps, ticks or
  asks a read of the core, so a grant starts no earlier than the heartbeat it answers arrived and a lease is judged
  when a read is asked. A hypervisor
  that stops a guest's clocks while it is paused defeats any lease on them, this one included.
- **The leader asks, the follower grants.** Every `MsgHeartbeat` asks the owner's learned election timeout, at most
  `LeaseReadConfig::lease_duration_ns`, the election timeout at the start pace (`election_tick` × `TICK`, 200 ms):
  the owner sets it at each pace it derives (`repace`, `Raft::set_lease_ask`, a zero ask refused), so a voter a lost
  leader leaves campaigns when its timeout says, not at the start pace's 200 ms. It rides in `Message::lease_ns`: wire flag bit 7, a
  `u64` after the incarnation and end, on a heartbeat and its answer only, absent decoding as none
  (`wire.rs`, `a_lease_rides_a_heartbeat_and_its_answer_alone`). A follower whose term is durable grants at most its
  own `lease_duration_ns` from when it hears the heartbeat, says what it granted in its answer, and until the grant
  ends refuses `MsgRequestVote` and `MsgRequestPreVote` (but a transfer's, `CAMPAIGN_TRANSFER`), holds its election
  timer, and refuses a campaign asked of it (`Error::Granted`); `MsgTimeoutNow` still campaigns.
- **A member that opens with a term** refuses votes and campaigns until its first clock reading and for
  `lease_duration_ns` after it (the longest ask, whatever the ask was when it stopped), so a restart can't break a grant it no longer remembers. Only a durable term
  grants, so a grant is never made on a term a restart forgets.
- **The leader serves 9/11 of what was granted**, counted from when it sent the heartbeat: Linux's `adjtimex(2)`
  refuses a `tick` outside 900000/HZ to 1100000/HZ, so a clock's rate is slewed by at most ±10 %. A heartbeat sent at
  `s` and heard at `r` (real time, `r ≥ s`) with grant `g`: on a leader clock 10 % slow, 9g/11 of its nanoseconds last
  10g/11 of real time, ending at `s + 10g/11`; on a follower clock 10 % fast, `g` of its nanoseconds last 10g/11,
  ending at `r + 10g/11 ≥ s + 10g/11`. The lease is valid while `now < until`, a vote is granted once
  `now ≥ grant end`, so no voter that granted votes while the leader serves. A voter's lease is the latest such end
  among its current-term answers (`Progress::lease_until_ns`); the quorum's is the quorum-th latest of every voting
  half, the leader's own never ending while it leads. An append's answer grants nothing and extends nothing.
- **A lease ends at once** on a step-down or a newer term (`Raft::reset`), and for the rest of the term when a
  transfer starts (`block_for_term`, before `MsgTimeoutNow` leaves); it serves nothing before an entry of the
  leader's term commits (Raft §5.4.2, `commit_to_current_term`).
- **Quorum patience no longer conflicts.** A leader that waits past its election timeout for a quorum
  (`database/patience.rs`) holds a lease only to what its voters granted, so `Raft::set_quorum_patience` no longer
  refuses a patience above zero with leases on; past its lease a read takes `ReadIndex`'s round trip.
- **Whether the next tick campaigns** (`Raft::campaigns_on_next_tick`, asked by an owner before it ticks) answers no
  while a grant holds, as the tick does.
- **A read checks, on the caller's thread**: lock-free, the owner publishes the lease's end and
  the commit it covers (commit stored before the end, both `Release`) before any message naming that commit leaves;
  `ReplicaHandle::read_index` and `read_index_async` answer at the published applied point when
  `shard_clock_ns() < until` and that point has applied the commit (both loads `Acquire`), and otherwise take the
  owner's `ReadIndex` path. A write acknowledged anywhere before the read began committed at or below the published
  commit, and the leader publishes its applied point before it acknowledges a write.

### Evidence

- hyper-raft, added in W16A-3: `a_joint_configuration_leases_only_while_both_halves_grant` (grants of 4 and 5, with
  the leader 3 of the 5 incoming voters, hold no lease while the outgoing half has 1 of 3; 2's grant completes it at
  61,100, the earlier half's end), `a_learners_grant_holds_no_lease_and_a_witnesss_counts_as_its_vote_does` (a witness
  votes, so its grant counts as a voter's; a learner's counts for nothing),
  `a_leader_that_removes_itself_ends_its_lease_as_it_hands_the_group_on` (it leads by the grants of the voters it
  leaves, 81,000, until the change applies, then holds none), `a_single_voter_leases_from_its_terms_commit_until_it_steps_down`
  (0 before its term's entry commits, `u64::MAX` while it leads, 0 once a newer term deposes it),
  `the_next_tick_campaigns_only_once_a_grant_ends` (red before the fix),
  `a_leader_asks_the_lease_its_owner_sets_at_most_its_longest` (an ask of 500 is asked and granted, the voter
  campaigns at 100,650 and not before, an ask of 5,000 asks 1,100, a zero ask is refused), and
  `a_barrier_read_waits_for_its_round_while_a_lease_answers_a_read_at_once`. Scratch
  `cargo test -p hyper-raft -p hyper-durable`: 448 passed, 0 failed, 44 ignored.
- hyper-raft (`src/tests.rs`): `a_leader_reads_at_once_under_granted_leases_and_round_trips_after` (no message for a
  leased read; none before the term's commit; the fallback at the lease's end, after a clock that runs back, and when
  only an append answered; a grant of 500 of 1,100 asked serves 409),
  `a_cut_off_leader_stops_reading_before_its_voter_elects_another` (the leader's lease ends at 20,900, the voter votes
  at 21,150 and not before, though its ticks passed an election timeout),
  `a_fast_follower_grants_its_own_bound_and_campaigns_once_it_ends`,
  `a_restarted_member_refuses_votes_for_the_longest_lease_then_votes`,
  `a_transfer_ends_the_lease_at_once_and_passes_every_grant`; hyper-raft's lib suite 191 of 191.
- Amphora (the unlanded branch): `c2_a_leased_leader_reads_on_the_callers_thread_and_a_follower_does_not` answers
  `read_index` with its deadline already past, which the owner's path refuses, at a point holding the last write,
  with no owner step; red with the lease check removed.

### Falsified by

- A schedule in which a voter grants a vote while a leader's lease, judged on its own clock, still holds: the clock
  rates on some target slew past ±10 %, or a reading is taken before the message it judges arrived.
- A read on a leased leader that misses a write acknowledged before it began.

## Decision (W16A-3): a write's barrier keeps its round; a leased replica's prepared SELECT runs on the paired path (2026-12-11, CP-T1.8; built, not merged)

With leases on, a leader whose lease holds would answer its own write's read barrier at once (option (a)), and the
writers W12B-1 batches "within a round trip" of each other would no longer gather behind a barrier. Measured, paired
and alternating, 3 nodes on one host (M5 Max, PG `tpcb_like` and `select_only` by pgbench `-M prepared`, 5 s a cell,
4 rounds a side, a fresh cluster a round, leader found by write latency; base `d81d0851` against
`5b864351` + hyper-raft's `campaigns_on_next_tick` fix, which no Amphora code calls; host load average 7.0 to 15.5,
other lanes building, so the ratios, not the absolute numbers, are the evidence; raw rows in
`~/.astack/amphora/logging/metrics/w16a3_enable_leases_c4_2026_12_11/ab-pg-optA.out`):

| cell | base, median TPS | option (a), median TPS | ratio |
|---|---|---|---|
| `tpcb_like` c=1 | 38.1 | 38.4 | 1.01 |
| `tpcb_like` c=32 | 141.5 | 119.0 | 0.84 |
| `tpcb_like` c=64 | 241.6 | 214.4 | 0.89 |
| `select_only` c=1 | 1,456 | 3,388 | 2.33 |
| `select_only` c=32 | 16,114 | 38,623 | 2.40 |

At c=32 and c=64 every option (a) run was below every base run. So a write's barrier keeps its round (option (b)):
`hyper_durable::Replica::read` is a read a quorum's round confirms even while a lease holds
(`Raft::read_index_by_round`), the read every write and session barrier asks, and `Replica::read_leased` is the read
a lease may answer, asked only for a caller's `ReadIndex` the caller's thread could not answer from the published
lease. Writes wait at their barrier as they did before leases; reads take the lease. With option (b) the four W12B-1
batching tests pass unchanged.

Not yet shown, so the branch is not merged:
- That option (b) matches base for writes; the one paired measure says it doesn't. Two rounds a side at host load
  17 to 28 (`ab-pg-optB-2.out`; in a first run the base binary's `pgbench -i` failed both rounds with `08007`, a
  leadership change during `ALTER TABLE pgbench_accounts ADD PRIMARY KEY`, `ab-pg-optB.out`): `tpcb_like` c=32
  134.8 and 158.1 TPS at base against 102.8 and 107.1 with option (b), c=64 216.6 and 207.8 against 191.3 and 222.2,
  c=1 36.9 and 32.7 against 31.9 and 36.3; `select_only` c=32 18,080 and 15,957 against 20,365 and 31,366. A write
  loss at c=32 with the barrier's round kept says leases cost writes somewhere other than the barrier, or that load
  this high decides the result: a quiet host must compare base, leases off at this head, (a) and (b) before either
  lands (raw rows under `~/.astack/amphora/logging/metrics/w16a3_enable_leases_c4_2026_12_11/`).
- `every_falsifier_of_the_floor_holds_under_a_nemesis` fails with option (b): "a driven operation was unanswered after
  60000 rounds", the leader holding entry 40 of a member change that no follower received and nothing in flight;
  3 of 3 alone, and still with the learned-timeout ask removed. It passed with option (a). Its cause is the last
  phase's wait ("Decision (W16A-4)").

The ask: a leader asks its voters for its learned election timeout, at most the start pace's 200 ms
(`Actor::repace`, `Replica::set_lease_ask`), so a voter whose leader is lost campaigns when the learned timeout says
rather than when a 200 ms grant ends; the restart window stays the longest ask, `lease_duration_ns`.

C4: a replica's PG session runs a prepared autocommit `SELECT` (no block begun, no replicated change pending) on
`bind_execute`'s paired path when the lease the owner published serves now (`ReplicaHandle::leased_read_ready`, the
check `read_index` answers by at once), rather than through the `ReadIndex` waiter and its state machine. DML,
transaction control and every statement in a block take the replicated path. Evidence:
`replicated_pg_c4_a_leased_leaders_prepared_select_reads_every_acknowledged_write` (32 prepared writes, each read on
all three members at once with the value written; a block's write unseen by followers until `COMMIT`, then seen by
all; the last value read after the leader is killed).

Falsified by: a replicated `tpcb_like` at c=32 or c=64 below base with option (b) on a quiet host; a prepared SELECT
on a leased leader that misses a write acknowledged before it began.

## Decision (W16A-4): leases run on the shell's clock; the single-statement fast path takes a leased SELECT (2026-12-11, CP-T1.8; built, not merged)

A member's leases are granted and judged on a `LeaseClock` its shell gives it beside its `Clock`: the machine's
suspend-counting `shard_clock_ns` for the owner thread (`start`, `start_postgres`), as "Decision (W16A-2)" requires,
and the shell's own clock, read in nanoseconds, for a test shell (`lease_clock_of`). The owner reads it before every
step, tick and read (`Actor::clocked`); a read on the caller's thread reads the same clock
(`ReplicaHandle::leased_point`). A test shell's leases and grants therefore age only as its test moves its clocks,
as its ticks do. `Driven::elect` no longer sleeps out a reopened group's restart window: it moves every running
member's clock through the stated `lease_duration_ns`, then campaigns.

Why: the W16A-3 branch's leases ran on the machine clock inside the driven test shells, whose clocks stand still
while they relay, so a test's schedule depended on the host's speed.

The nemesis's stall under option (b) is its last phase's wait, not a lost message. That phase ("a promotion beside
a write in flight is refused at once, naming both indexes") drops every append on purpose (`pump.appends_lost`),
submits a write, waits for `last > applied`, then promotes. The promotion's guard (`Actor::admits_voter`) refuses
with the tail only while `applied != last`. An entry committed and not yet applied before the write also satisfies
the wait; under option (b) the change's barrier takes a heartbeat round, in which that entry applies, so the guard
sees no tail: it proposes the promotion, whose appends are dropped, and the call is never answered, or it refuses
for the learner's attestation instead. Option (a) answered the change's barrier at once, before that entry applied.
Evidence (`~/.astack/amphora/logging/metrics/w16a4_leases_portal_seal_2026_12_11/`), one build, only the test
shells' lease clock differing:
- machine clock: fails in 15.9 s, "a driven operation was unanswered after 60000 rounds". Leader 1 (term 3) has
  the promotion at 32, ahead of the write at 33, both persisted, committed 31; its progress for 2, 3 and 4 is
  `Replicate`, matched 31, next 34, and every follower holds 31 (`nemesis-debug-red-machineclock.log`).
- shell clock: passes alone (48.6 s, debug), and failed once in the full parallel suite at host load 23 with the
  guard's other refusal, "learner 4 has not attested ... under its current join" (`lib-suite-debug-green.log`).
The phase now waits for an entry past the log's end as the write was asked (the test's assertion is unchanged; a
change to an existing test, for the lead's countersign).

The single-statement fast path: `try_bind_paired_select_single_fast` (`postgres/portal.rs`) no longer refuses a
replica. Its one caller, `bind_execute`, lets a replica in only for an autocommit SELECT a `Sync` ends that the lease
answers now (`Executor::reads_under_lease`), so a leased leader's `Bind`/`Describe`/`Execute`/`Sync` of a one-key
prepared SELECT takes the same path a standalone database's does, and a follower, an expired lease, DML, transaction
control, a statement in a block and one no `Sync` ends take the replicated path as before. The last is W16C's: under
REPEATABLE READ a statement no `Sync` ends opens an implicit block the next joins, and the first ran on the leased path
and sent its rows on a `Flush` while the second's were held for the block's commit, so a client waiting on the
`Flush` for both hung (`repro_1`, the review of 2026-12-12). Both now answer on the replicated path, whose `Flush`
releases no row of an uncommitted implicit block (`replicated_pg_c4_an_unsynced_repeatable_read_pipeline_answers_on_one_path`):
a client that waits on a `Flush` for an implicit block's rows waits for its `Sync` on a replica, where a standalone
server sends them at once (the replicated `Flush` contract, `replicated_pg_extended_flush_pipeline_begin_and_reserved_amphora_names`).
Evidence: the C4 test above, whose reads are that shape, counts its leader's reads asked while
`ReplicaHandle::leased_read_ready` held and requires one at least; no counter tells which path a read ran (the Observe
owner names any new `amphora_*` counter).

A leader publishes no lease while its group's first image or its own class entry is still to apply
(`Actor::release`, W16C): `Input::ReadIndex` waits behind both, and a read the lease answered then read the empty
database a seed had not yet filled (`c2_a_leader_publishes_no_lease_while_its_groups_first_image_is_pending`).

The c=32 write loss this section first reported was the A/B's pick of a follower for its leader, not leases: on the
true leader the branch wins `tpcb_like` at c=32 and c=64 in every round ("Decision (W16A-5)").

Falsified by: a driven test whose outcome changes with the host's speed while its clocks stand still; a leased read
on a test shell judged on a clock its test does not move; the nemesis's last phase seeing no tail at its promotion
with its write's entry in the log.

Card C1 of the W16 research ("SQLite reads off the session thread") was checked against the code first:
`Client::submit` already runs every operation that writes nothing, `Database::query` among them, on the caller's thread
past the group's read barrier (`read_index`), on the replica's local readers (one connection a hardware thread,
`Local`); the `#[cfg(test)]` `read_linearizable` is a test's name for the same path. Two reads meet inside their
closures while a write is held on the session worker (`replicated_reads_run_side_by_side_past_a_held_session`).

## Decision (W16A-5): the A/B at the true leader, and the bounds `a28`'s record is sized by (2026-12-12, CP-T1.8; built, not merged)

### The A/B at the true leader

W16A-4's A/B measured partly at a follower. Its `repl_ab.py` (`w16a3_enable_leases_c4_2026_12_11/`) picks the leader
in `find_leader()` as the member whose 30 timed `INSERT`s average fastest; `F_FULLFSYNC`'s jitter is larger than the
~0.1 ms hop a follower adds to reach its leader, and the lead found 2 of its 3 picks were followers. With the pick
fixed to the true leader, three alternating rounds, a fresh 3-node `postgres-raft` cluster for each arm and round,
pgbench at the leader, base `5c579310` (main) against head `3db153b8` (this branch before its rebase onto it):

| workload | base TPS, rounds 0-2 | head TPS, rounds 0-2 | median ratio | head ahead |
|---|---|---|---|---|
| `select_only` TCP c=1 | 5,212 / 6,919 / 6,880 | 59,532 / 58,361 / 66,426 | 8.65x | 3 of 3 |
| `select_only` TCP c=32 | 31,099 / 34,295 / 33,957 | 157,365 / 176,245 / 166,083 | 4.89x | 3 of 3 |
| `select_only` UDS c=1 | 6,399 / 7,423 / 7,405 | 64,157 / 174,650 / 169,704 | 22.9x | 3 of 3 |
| `select_only` UDS c=32 | 47,101 / 46,465 / 45,636 | 351,333 / 342,527 / 283,044 | 7.37x | 3 of 3 |
| `select_only` `--pg-shm` c=1 | 7,188 / 7,599 / 7,404 | 393,463 / 1,014,904 / 710,297 | 95.9x | 3 of 3 |
| `select_only` `--pg-shm` c=32 | 41,993 / 49,885 / 48,903 | 1,368,214 / 5,707,455 / 5,217,139 | 106.7x | 3 of 3 |
| `tpcb_like` TCP c=1 | 40.6 / 40.0 / 37.6 | 40.5 / 45.9 / 41.5 | 1.04x | 2 of 3 |
| `tpcb_like` TCP c=32 | 376.7 / 395.8 / 382.0 | 462.1 / 501.6 / 440.4 | 1.21x | 3 of 3 |
| `tpcb_like` TCP c=64 | 680.3 / 731.8 / 595.6 | 950.8 / 960.3 / 939.4 | 1.40x | 3 of 3 |

Raw: `~/.astack/amphora/logging/metrics/w16a5_true_leader_ab_2026_12_12_00_50_12/results.json`; a `sample` of the
head's `--pg-shm` c=32 server (`sample_r0_head_select_shm_c32.txt`) is in
`try_bind_paired_select_single_fast` -> `Switch::read_point_on_unique_index` -> `Tree::descend_leaf_u64`, the path
"Decision (W16A-4)" opened to a leased `SELECT`. The host was not quiet: load1 7.2 to 28.7 across the rounds, so
these are paired ratios, not a benchmark record (CLAUDE.md section 7 asks load under 2). `tpcb_like` failed 2
transactions at c=32 and 4 at c=64 on each arm alike. What they settle: the write loss W16A-4 reported (0.69x and
0.85x at c=32) was the follower pick; at the leader the branch is ahead at c=32 and c=64 in every round and even at
c=1 (round 0: 40.5 against 40.6).

### `a28`'s record and the bounds it is sized by

What was wrong: `a28_a_record_with_no_room_beside_a_held_call_enters_once_the_call_ended` sized its record once, from
the queue bounds in force after the member opened, and sent it again after `advance(0, 6 s)`, whose step ticks. A
tick learns the bounds again (`Actor::rebound` -> `queue_bounds`), and the command queue's bound is the memory
budget's room for queues (MB.1): its limit less what every other use holds. The test opened the member on `small`,
the budget its bounds come of, so the member's storage took its caches on `small` too (`StorageMemory(process())`,
`db.rs` `connect_opts`), on the storage's own threads. Caches given back between the sizing and that tick raise the
bound; a rise of one envelope (`ENVELOPE_BYTES`) admits the record beside the second call, and the check fails with
"the second in its place: None", the message the suite showed. Whether it did depended on when the storage's threads ran: W16A-4 saw it in 2 of 3
parallel suites and never alone.

Two other causes were ruled out. The deadline boundary: `later = until + 1 s` is where `advance(0, 6 s)` lands, but
`Driven::step` drains the channel before the owner's last step of the round, and the second call reaches the channel
only as that step expires the first, so the owner takes it at the next step, 2 s past its deadline. The lease clock
(`ef918064`): nothing on this path reads it; the bound is the budget's room.

The decision: production is right, since a bound learned of the budget's room follows the room. The test's setup is
changed and its assertions are not. The member opens on the budget the calls charge, so its storage's caches no
longer move `small`, and the owner learns its bounds of `small` at one tick before the test reads them. It is a
change to an existing test, for the lead's countersign.

Evidence, release builds of this branch rebased onto `5c579310`, under `~/.astack/amphora/repros/w16a5-a28-bounds/`:
- the test before the change: in the full parallel suite (`database::replicated replication::`, load1 10.3) it
  failed with "the second in its place: None" (`unfixed_suite_1.log`); alone, 8 at a time, it passed 32 of 32.
- one build, three arms of the same steps (`arms/`): with the member's storage on `small` and `small`'s room
  raised 8 MiB between the sizing and the advance, as caches given back raise it, 6 of 6 fail with "the second in
  its place: None"; with the storage apart and its own budget moved the same way, 6 of 6 pass; with the storage
  apart and `small` itself moved, 6 of 6 fail, so the check still sees a bound that moves under it.
- a probe that reads the bound at the sizing and at the second check (`natural/`) saw it unmoved in 30 of 30 runs
  beside a full suite. The suite's failure was not caught in the act: that the storage's caches are what moved
  `small` there is read from the code, the one charger of `small` besides the owner, not observed.
- with the change, the test passed in the full parallel suite (`probe_suite.log`).

Falsified by: `a28` failing with the member's storage apart from `small`; `small`'s room for queues moving between
the record's sizing and its last send with only the owner charging `small`.

### A hand-off's fallback campaigns past the leases its voters granted (W16A-6)

What was wrong: `a_change_holds_through_an_election_at_each_stage` failed in 6 of W16A-5's 7 full suites with "no
lead after the hand-off in 60000 driven rounds". `Driven::hand_off` hands the lead on; when that election is lost
(a change's way out is an entry the new candidate lacks), each voter in turn campaigns. It called
`replica.campaign()` with every clock standing still. Leases run on the shell's clock ("Decision (W16A-4)"), so a
lease a follower granted the old leader on a heartbeat's answer never ends there: a member holding one refuses to
campaign (`Error::Granted`, hyper-raft's `hup`) and refuses its vote to others (`step_newer_term`), and the
fallback dropped the refusal, so it asked in turn until its round guard ran out. The fallback runs only when the
hand-off's election is lost, which turns on when the change's way out is written beside work off the driver's
thread; so the test failed in some runs only (read from the code, not traced).

The decision: the test shells campaign one way, `Driven::campaign`, which `Driven::elect` and `Driven::hand_off`
share. A campaign refused for a lease the member granted starts every live member's window at its clock's reading,
moves every live clock just through the stated `lease_duration_ns`, and campaigns again, as `elect` already did for
a reopened group. The fallback stops at once on a fenced member and names the last refusal in its hang message. A
change to the test driver, for the lead's countersign; no assertion changed.

Evidence, release builds, 4 runs at a time beside other work, under
`~/.cache/astack/amphora-redteam/targets-cc/w16a6-logs/`:
- before, W16A-5's `08b6f639` binary (its code is `e074d357`'s): 45 of 60 passed; all 15 failures were "no lead
  after the hand-off in 60000 driven rounds" (`red_a_change/`, `red_a_change_48/`, load1 8 to 11).
- after (`4ce122a5`): 60 of 60 passed, the first 12 of 12 among them, at load1 20 to 32 (`green_a_change_60/`).
  Against 15 of 60 before, a one-sided Fisher exact test gives p near 0.00001.
- on `main`'s raft code (a release binary of a branch on `5c579310` that changes neither hyper-raft nor
  `replicated.rs`): 48 of 48 passed. `main` has no leases, so its hand-off fallback is never refused.
- the parallel release suite (`database::replicated replication::`) on `4ce122a5`'s build, four runs in a row
  at load1 22, 13, 13 and 7 (`suites_green/`, `suites_green_4/`): the first failed one test,
  `a_member_the_detector_suspects_isnt_counted_in_a_held_quorum_until_trusted` (below); the next three passed
  whole, 301 passed, 0 failed, 5 ignored. `a_change_holds_through_an_election_at_each_stage` passed in all four.

Falsified by: the hand-off's fallback running out of rounds with every clock moved past every lease granted; a
member refusing a campaign with `Error::Granted` after every live clock moved through `lease_duration_ns`.

Two other driven tests failed in W16A-5's suites, and they are not this change's, nor the leases'. Alone, 4 at a
time beside other work, `v3_two_replicated_writes_in_a_row_answer_with_every_log_flush_held` (the second write
answered only once the gates let the flushes go) and
`a_member_the_detector_suspects_isnt_counted_in_a_held_quorum_until_trusted` ("the followers never said they hold
the write in 60000 driven rounds") fail at about the same rate on `main`'s raft code as on this branch, in one
window: 15 and 13 of 96 there, 6 and 12 of 96 here (`main_*_96/`, `br_*_96/`); at load1 near 5 this branch's
failed 2 and 4 of 48. Neither hands off or campaigns past a lease. Both wait for the followers' held answers, which
a follower gives only for entries its promise covers, and a promise's reach is measured as its hard state's write
ends off the driver's thread (`HeldCommit::ahead`); the one clock-driven part, a quiet spell of an election
timeout of ticks, cannot begin while the clocks stand still. So "four writes first, so that each follower states
a durable promise" is a count, not the fact those tests need (read from the code, not traced).

## Decision (W16C-D1): a member says whether it leads as PostgreSQL 19 says it is in recovery (2026-12-12, AC-PG.1.3; built, not merged)

A stock client tells a primary from a standby by two words of PostgreSQL 19's: the `in_hot_standby` setting,
reported at startup and again before the ReadyForQuery after it changed (REL_19_0
`src/backend/utils/misc/guc.c:2467-2476`, `:2512-2519`; `src/backend/tcop/postgres.c:4844`), and
`pg_is_in_recovery()` (`src/backend/access/transam/xlogfuncs.c:662`), which libpq's `target_session_attrs` asks
when the first wasn't reported (`src/interfaces/libpq/fe-connect.c:4466-4496`). A replicated PostgreSQL member
answers both from its own replica: in recovery unless the status its owner last published names it the leader and
no fence (`ReplicaHandle::in_recovery`): a follower, a learner, a member that knows no leader, a fenced one and one
whose owner ended are in recovery. A standalone database never is.

- **No lock on a statement's path.** The owner moves `catalog_epoch` under the status lock each time it publishes
  another leader, term or fence (`leads_otherwise`). An executor reads the status only when it sees the epoch
  move (`Executor::sync_replicated_catalog`, before a statement; `Statements::in_recovery`, before a
  ReadyForQuery); otherwise it answers what it read last.
- **Never folded.** `pg_is_in_recovery` is volatile in `pg_proc`, so analysis never folds it and a prepared
  statement's template never keeps its value (`portal.rs`); analysis computes it from its session's relations
  (`Relations::in_recovery`) each time the statement is lowered, and never hands it to the engine's dialect, which
  has no session (`lower.rs`'s `session_dependent`).
- **Both directions.** PostgreSQL reports only a standby's promotion, since a primary never becomes a standby; a
  member here can lose the lead, so a change either way is reported before the next ReadyForQuery the session
  writes, the Bind/Execute/Sync fast path's included: `Session::ready` takes that path only while the state it
  last reported is the current one, so after a change the next Sync goes the long way once and reports it
  (`postgres.md`, REV-L114-L116 Blocker #2).

Evidence: `pg_is_in_recovery_answers_what_the_sessions_database_is_each_time_it_runs` (pg-analysis, red before:
`0A000 function pg_is_in_recovery() is not supported yet`),
`in_hot_standby_is_reported_at_startup_and_before_the_ready_for_query_after_it_changed` (`postgres::session`),
`replicated_pg_is_in_recovery_names_the_leader_and_moves_with_a_failover` (`postgres_replicated`: startup
`in_hot_standby` is `off` on the leader and `on` on both followers, `pg_is_in_recovery()` answers `f` on the
leader and `t` on both followers by Simple Query and by a statement prepared before a leader kill, and after
failover the promoted member emits `ParameterStatus(in_hot_standby=off)` before `ReadyForQuery` once and answers
`f` while the surviving follower stays `t`), and
`replicated_pg_libpq_target_session_attrs_routes_primary_and_standby_across_failover` (`postgres_replicated`:
stock PostgreSQL 19 `psql` with `target_session_attrs=primary` and `target_session_attrs=standby` routes cleanly
to the leader and follower through the daemon's `ObservedStatements::in_recovery` forward before and after a
leader kill).

Falsified by: `pg_is_in_recovery()` answering `f` on a member whose published status names another leader, or
`t` on the leader after its status names it and the epoch moved; a session told `in_hot_standby` once more
without a change, or not told before the ReadyForQuery after one.

## Decision (W16D): where a three-member write's time goes, and the seam that takes writes past one group (2026-12-12, CP-T1.8; measured, R1 not merged)

### What was measured

Three `amphora start` members of `4111e4efa` on one M5 Max (one shared drive), PostgreSQL wire, `pgbench -M
prepared`, every member's `F_FULLFSYNC`, `F_BARRIERFSYNC` and `pwrite` traced by a `DYLD_INSERT_LIBRARIES`
interposer and the leader and a follower sampled (scripts and raw traces in
`~/.astack/amphora/logging/metrics/w16d_raft_write_profile/`, `PROFILE.md`). The host was not quiet (load
average 15 to 40 from other work), so the rates below are low; the flush counts per transaction are protocol
facts and do not move with load.

| workload | TPS | raft-log `F_FULLFSYNC` per transaction, each member | per member per second |
|---|---|---|---|
| `tpcb_like`, 1 client | 30 | 2.00 | 60 |
| `point_upsert`, 1 client | 35 | 1.99 | 70 |
| `tpcb_like`, 32 clients (leader or follower) | 119-125 | 0.50-0.58 | 63-73 |
| `point_upsert`, 32 clients | 218-222 | 0.29-0.35 | 64-77 |
| 8 clients pipelining 128 transactions | 55 | 1.21-1.36 | 66-74 |

- **Every write is two flush rounds.** At one client a transaction is a round that writes its entry to every
  member's raft log and a second that writes the commit alone, each a `F_BARRIERFSYNC` then a `F_FULLFSYNC` on
  every member (timeline in `PROFILE.md`). The `Versioned` redo and data files flush 0.3 to 1.6 times a second:
  not on the write's path.
- **One drive serves the three members' flushes in turn.** Each member's `F_FULLFSYNC` takes 6 to 8.5 ms at the
  median because it queues behind the other two (4.3 ms alone, "Overlapped `F_FULLFSYNC`"), so a round costs about
  12.5 ms here, and the host serves about 200 to 225 full flushes a second whatever the load.
- **Batches are small.** With 32 clients and no row two transactions share (`point_upsert`) a round carries about
  six transactions; with 8 pipelining clients, about 1.5.
- **CPU is not the wall.** The sampled leader's threads wait in `_pthread_cond_wait` or `kevent` nearly every
  sample; the per-write `application::policy` reads, `log.slice`, read-set decoding and `Machine::apply_batch` do
  not show at these rates.

### The single group's ceiling, by those walls

- **The commit-alone round goes (R1).** `Machine::acts_at_start` says yes to the seed alone, so a persisted entry
  applies once committed and in this member's own log: Raft's commit is volatile (Ongaro's thesis, figure 3.1),
  and the entry, durable on a quorum, is never lost, so a database is never durable past its own raft log. A drive
  is `Replica::replicate` then `Replica::apply`, and the owner sends between them, so a leader's commit and beats
  never wait for an apply. The lease and the commit it covers are published before that send
  (`Actor::publish_lease`), as W16A-2's rule asks of any message naming a commit. A commit no write states is
  written alone once the member has been quiet a period (`quiet_commit`), so a member that stops reopens knowing
  what it applied. Traced, a one-client transaction now costs each member 0.99 raft-log `F_FULLFSYNC`s, where it
  cost 2.00. Alternating fresh three-member clusters against `4111e4efa` (three rounds, load average 6 to 10,
  `ab_pg.jsonl`): `tpcb_like` at one client 40.4, 41.8, 46.0 -> 80.4, 90.3, 75.1 TPS (x1.92, median latency 24.0,
  22.1, 20.2 -> 12.0, 10.6, 12.3 ms); `point_upsert` at 32 clients 203, 233, 191 -> 251, 283, 261 (x1.28);
  `tpcb_like` at 32 clients 118, 128, 146 -> 149, 150, 140 (x1.16, the ranges overlap). **Not merged:** R1's
  `tpcb_like` at 32 clients, whose every transaction updates the one branch row, ends some transactions in a
  serialization failure (40001, `pgbench --failures-detailed`): 6 of about 4,000 over the A/B and a 10 s probe,
  where the base ended none of about 3,300 (`fail_r1.stdout`, `fail_base.stdout`). With `--verbose-errors`, 10 of 11
  are "concurrent replicated updates prevented starting speculative transaction", at the transaction's `UPDATE`s
  (`open_capture` in `postgres/execute.rs`: 50 tries, SQLite's `SQLITE_MAX_SCHEMA_RETRY`, at a capture whose overlay
  base matches the published read point), and one is the base fence at `END`. Fifty tries in a row fail when the
  database has applied an entry its owner has not yet published, a window R1 opens while other sessions run;
  `simple_update` at 32 clients, with no row every transaction writes, ended none on either build. A client at
  READ COMMITTED sees an error it did not see before, so R1 lands only once that is gone.
- **Batches are now the wall.** With one round a batch, a group's write rate is its members' flush rate times the
  batch: about 75 rounds a second a member on this shared drive (about 230 on three drives at 4.3 ms), times the
  transactions a round carries. At 32 clients a round still carries only about three to four (`point_upsert`:
  0.26 to 0.29 `F_FULLFSYNC` a transaction a member, traced, `r1_pg_flushes.txt`), so 32 clients gained x1.2 to
  x1.3 where one client gained x1.9. If every ready transaction joined the next round, 32 clients would make about
  2,400 (shared drive) to 7,400 (three drives) a second (modeled from the counts above, not measured). The batch's
  bound is not the message page (`MESSAGE_BYTES` carries a command whole); why a round carries so few is the next
  wall to trace.

### The seam past one group (Wave 17)

One group's writes are one raft log's: every write of the group, from every member, goes through its leader's
log and its flush, so the group's ceiling is one log's rounds a second times its batch. Writes go past it only by
being in more than one log. The pieces exist and are not yet joined on the replicated path:

- `crates/amphora/src/groups.rs`: stores in groups, keys spread by position (`reshard::position_of`, FNV-1a), a
  batch one group's (`Refused::Groups`), routed by the directory (`Groups::route`).
- `crates/amphora/src/reshard/directory.rs`: which group holds each position, kept as a replicated group's
  records (`reshard::replicated`).
- `crates/amphora/src/placement/shard_manager.rs`: leaders, then replicas, moved by each node's measured
  resources, so N groups' leaders spread over the members.
- `crates/amphora/src/xgroup.rs`: transactions across groups (two-phase commit over groups, CP-T1.10).

The seam is `ReplicaHandle` (`crates/amphora/src/database/replicated.rs`): today a replicated database has one,
and PostgreSQL's executor and the SQLite wire send every proposal to it (`Input::ProposePgPrepared`). Past one
group, a replicated database holds one `ReplicaHandle` per group of its directory, each over its own
`replicated::Actor`, raft log and flush, and a transaction's writes are routed by their rows' positions: those
in one group go to that group's handle unchanged, those in several go through `xgroup`. With leaders spread by
`shard_manager`, each member leads about N/3 groups and flushes its own logs on its own drive, so a cluster's
write rate grows with the groups until the members' drives or cores are full, while one group's rate stays one
log's.

### Falsified by

A trace of one-client writes after R1 showing more than one raft-log `F_FULLFSYNC` per member per transaction;
a 32-client round carrying near 32 transactions on `4111e4efa` (then batching is not a wall); or N groups on the
same members not raising the cluster's write rate while each group's log is below its ceiling.

## Decision (W17A): a speculative capture is pinned at the published read point, which the replica holds (2026-12-12, CP-T1.8; built, the capture's 40001s gone)

A replicated write's capture (`open_capture` in `postgres/execute.rs`) reads at a point the replica has published:
`(applied_index, applied_term, gen_id, mvcc_ts)` in `PublishedReadPoint`. The capture used to take storage's newest
snapshot and accept it only if its base equalled the published point, trying again up to 50 times (SQLite's
`SQLITE_MAX_SCHEMA_RETRY`) and then refusing with 40001. Storage runs ahead of the published point for as long as
`Machine::apply_batch` (`replication.rs`) applies a batch, because the point is published only after the batch's
last entry. A capture begun in that window could never match, and on the hot-row `tpcb_like` at 32 clients R1's
batches keep the window open often enough to end about 0.45% of transactions in 40001 (7 of 1,541 in a 10 s
`fail_probe.py` run of the R1 binary, every one "concurrent replicated updates prevented starting speculative
transaction").

- **The capture pins the published point itself.** `Clock::snapshot_at(ts)` (`engine/storage/versioned/version.rs`)
  pins a read snapshot at a timestamp the caller holds, then checks it against `gc_floor` after the pin is stored:
  the same `SeqCst` Dekker pairing with `Clock::advance_gc_floor` a durable read pin uses. `Switch::begin_speculative_at`
  and `Connection::begin_speculative_at` open the capture over that snapshot. Commits applied past the point and
  not yet published never move the capture: they are entries after its base, and the leader validates the batch
  against them as it validates any batch against what committed after its base.
- **The replica holds the point it publishes.** The collector's low-water mark is the oldest pin or, with none
  older, `visible` (`Clock::gc_clock_source`), and the apply thread's own commits prune while a batch is half
  applied. With pins only on captures, `gc_floor` could pass a published point before any capture pinned it:
  three 10 s `tpcb_like` runs at 32 clients still ended 6 of 4,058 transactions in 40001 that way.
  `Machine::publish_read_point` (`replication.rs`) now holds a snapshot at each point it publishes
  (`Storage::hold_snapshot_at` in `engine/storage/versioned/switch.rs`, a `HeldSnapshot` closed on drop), hand over
  hand: the new point is held before it is published, and the previous hold is let go only after. Some hold at or
  before the published point exists at every instant, so `gc_floor` never passes it. A hold that can't be taken
  leaves the previous one on the same generation, which still keeps collection behind the new point; a refused
  hold is logged (`amphora.replication`, `event = "read_point_unheld"`). The hold costs one read-snapshot slot per
  replica and keeps versions back to the published point, at most one batch behind `visible`. Read-only snapshot
  slots don't count as open transactions (`WorkerTable::oldest_txn_ts`), so SSI's safe-snapshot test is unchanged.
- **Held and captured points sit on slots only their owner releases.** `WorkerTable::close_read_snapshot(start)`
  frees any slot whose `read_closable` is `start`, and a slot pinned through `pin_read_snapshot_slot` carries its
  start there even when its owner frees it by index, as the sealed and durable read pins do. So a close by
  timestamp at the published point, which every capture made, could free a reader's slot, or the replica's hold;
  the reader's later free by index then took whatever slot that index held by then. With the hold pinned that way,
  three 10 s `tpcb_like` runs at 32 clients ended 14 of 4,491 transactions in 40001 and `simple_update` 3 of 1,933,
  no fewer than without it. `Clock::snapshot_at` now pins on a leased slot, whose `read_closable` stays unpinned,
  and returns the slot: the hold and the capture (`SpeculativeActive::close_snapshot`) free it by index, so no close
  by timestamp takes theirs and theirs takes no other.
- **It reads the point again only when the point went out of date:** the replica published past it and let it go,
  the storage generation is no longer the point's (a snapshot install replaced it), or the schema changed after
  it (the connection's catalog would no longer match what the snapshot holds). Each try after the first is owed to
  a publish made since the one before, not to a count: the 50 tries of SQLite's `SQLITE_MAX_SCHEMA_RETRY` spanned
  microseconds once a refused pin returned at once, and outlived no window.
- **Refused with 40001** only when a try finds the same point refused again: a catalog change or an install the
  replica has applied and not yet published. A catalog change publishes as soon as it applies
  (`schema_or_header_changed` in `Machine::apply_entry_inner`), so that window spans one entry's apply.

- **Measured: not gone.** `fail_probe.py`, 10 s at 32 clients on three fresh members, load average 6 to 10:
  `tpcb_like` ended 0 of 1,572 and 9 of 1,512 transactions in 40001 (a third run lost its `pgbench -i` to a
  leadership change during `ADD PRIMARY KEY`), `simple_update` 0 of 1,901. The capture pinned by start without the
  hold had 6 of 4,058 and 1 of 1,621. Every one carries this decision's message, so a pin at the published point is
  still refused with no publish between two tries, while no catalog change or install runs: the falsifier below
  holds. `replication::batch_tests::collection_never_passes_the_published_read_point` fails the same way, at once
  and every run: one entry applied and not published, and a capture can no longer pin the published point.
- **Why, read in the code and not yet run:** `gc_floor` has two writers. Version reclamation advances it to
  `Clock::low_watermark`, which counts every pinned slot, the hold's included. `Versioned::let_go_accum` advances it
  too, to the newest validation-history commit it drops (`advance_gc_floor(dropped_ts)`), and drops up to
  `Clock::oldest_txn`, which counts open transactions only (`WorkerTable::oldest_txn_ts` excludes read-only
  snapshots). So with no read-write transaction open, every commit moves `gc_floor` to its own timestamp whatever
  is held, and `Clock::snapshot_at`'s `start < gc_floor` refuses the published point from the apply thread's next
  commit until the next publish. A capture never needs the local validation history (the leader validates it
  against the log after its base); it needs the versions at its point, which the hold keeps.
- **A floor only version reclamation moves (built, unit-tested only).** `Clock::reclaimed_floor` moves with
  `Clock::advance_gc_floor`, which every reclamation site calls with a low-water mark counting every pinned slot;
  `let_go_accum` advances `gc_floor` alone (`Clock::advance_validation_floor`). `Clock::snapshot_at` checks
  `reclaimed_floor`; durable pins and transactions, which read the validation history, still check `gc_floor`.
- **Measured with the floor split (W18A, `5cb0e4e1`):** `fail_probe.py`, 10 s at 32 clients on three fresh
  members, load average 5.3 to 6.6: no transaction ended with this decision's message. `tpcb_like` ended 0 of
  1,581, 2 of 1,608 and 1 of 1,525 in 40001 and `simple_update` 3 of 2,110, every one at `END` with "the database
  advanced since preparation": the base fence (`on_base` in `replication.rs`), which the leader leaves on a write
  it can't move to the log's tip in `check_pg_writes`: one whose read set a write committed after its base
  touched (`readsets::validate_rebase`), or whose base or schema the log no longer holds. Both scripts update an
  account and then read it back, and 32 clients draw the account from 100,000; with each client's account drawn
  from a range of its own (`disjoint_probe.py`, `aid = client_id * 3000 + random(1, 3000)`, the branch and teller
  rows still shared), 0 of 1,530, 0 of 1,539 and 0 of 1,425 ended in 40001 (load 6.9 to 10.5), where the shared
  draw's `tpcb_like` rate (3 of 4,714) predicts about three (no 40001 at all: 5.6% if the rate were unchanged).
  `simple_update` shares no branch or teller row, only accounts and the history table, and still ended 3 of 2,110
  in 40001. So what is left is two transactions on one account row at once:
  PostgreSQL's READ COMMITTED makes the second `UPDATE` wait for the first to commit and read the row again, while
  a speculative capture has already answered its `SELECT` from its base and can only be refused. Closing it takes a
  row's writers waiting on each other across the group, not a capture fix.

### Falsified by

A run ending a transaction in 40001 with "the schema or storage generation changed past the published read point"
while no catalog change or snapshot install ran (seen: see "Measured: not gone"), or a capture that reads a row
version newer than its base index's (the leader's validation would then accept a write skew it should refuse).

## Decision (W18A): a wave held for the one ahead to apply did not make the waves bigger (2026-12-12, CP-T1.8, AC-T1.8.2; measured, not kept)

W16D found a 32-client round carrying three or four transactions and asked why. The hypothesis tried here: the
leader releases its waiting `ProposePgPrepared` when its own raft-log flush ends (`leader_log_busy`, "Decision
(W3D-3a)"), which is before the quorum commits the wave ahead, so each wave carries only the clients answered
meanwhile, and on one host's shared drive those small waves' flushes queue ahead of the quorum's.

- **Built and tested:** `Actor::pg_wave_out` (a PG or OID-floor waiter in `pg_waiters`) in place of
  `leader_log_busy` at both `ProposePgPrepared` gates, so writes that come while a wave is out wait for it to be
  applied and go as the next wave. `w18a_pg_writes_wait_for_the_wave_ahead_to_apply_not_the_leaders_own_flush`
  (writes arriving after the leader's own flush of the first wave, before any follower has it) failed on the old
  gate (`pg_waiters` 3, want 1) and passed on the new one.
- **Measured: no clear gain.** Alternating A/B, a fresh three-member cluster per arm and round, 4 s cells,
  `-M prepared`, three rounds, host load 6.5 to 13 (other lanes); medians, transactions a second: `tpcb_like` at 32
  clients 134 (base `6a77f2a8`), 136 (`5cb0e4e1`), 156 (the gate) (x1.15 over `5cb0e4e1`, exact one-sided
  Mann-Whitney p = 0.35); `point_upsert` at 32 clients 211, 245, 246 (x1.00); 8 clients pipelining 128
  transactions 53, 76, 92 (x1.21, p = 0.5); `tpcb_like` at 1 client 37, 73, 75 (R1's x2; the gate x1.02). No arm
  lost a write: after every arm the accounts' balances summed to the history's deltas, the tellers' to the
  branches', and the history held a row for each transaction pgbench committed. Three rounds can't show a x1.15;
  they do rule out the x5 the hypothesis predicted (about 16 transactions a round at 75 rounds a second).
- **Not kept**, because nothing measured pays for what it costs on three hosts, where the leader's and its
  followers' flushes don't share a drive and releasing at the flush's end pipelines: a wave every flush time `F`,
  about `1.5F + RTT` a transaction, against two rounds of `F + RTT` when each wave waits for the one ahead. At
  `F` = 4.3 ms and a LAN's 0.2 ms that models about 4,600 against 3,500 `tpcb_like` transactions a second at 32
  clients, and more lost across regions (modeled, not measured). The patch and its test are kept beside the
  measurements (`wall2b_gate_and_test.patch`).
- **Traced: the rounds are the same size either way.** W16D's `libiotrace.dylib` over 4 s cells at load 5.4 to
  5.7: the leader's `postgres-raft.log` took 0.492 `F_FULLFSYNC` a transaction on `5cb0e4e1` and 0.499 on the gate
  for `tpcb_like` at 32 clients (148 and 163 a second), and 0.301 on both for `point_upsert` (250 and 276). A round
  carries two to three transactions with the gate as without it, and the three members' flushes, about 205 a
  second, keep the one drive busy. So at most two or three of the 32 clients reach the commit gate in a round. The
  others wait upstream of it while the leader's actor and the PG shards sleep (`sample`: `Bell::wait` and
  `kevent64` in nearly every sample).
- **Where the other clients are: in the statements before the commit.** `pgbench -r` on `5cb0e4e1`, 32 clients,
  5 s on the leader (`stmt_lat.py`, load 6.6): `tpcb_like` takes 207 ms a transaction, and of that `BEGIN` takes
  13.8 ms, the three `UPDATE`s, the `SELECT` and the `INSERT` 23 to 27 ms each, and `END` 62.7 ms. `point_upsert`'s one statement takes 119 ms. A statement that runs on the leader's
  own copy should take well under a millisecond, so each one waits about a round, and the six before `END` take
  about two-thirds of the transaction. The next wall is that wait, not the wave's release: each statement's read point
  (`leased_point` or a ReadIndex round, which answers only once the leader has applied what was committed when it
  was asked) and the commit's states before it is proposed (`CommitState::RaftReadIndex`, `RaftOidFloor` in
  `postgres/execute.rs`). With statements answered at once, a client would reach the commit gate about a round
  after its last answer, and the waves would fill.

### Falsified by

A traced run of the gate showing rounds near 16 transactions at 32 clients (then the A/B's noise hid a real gain),
or a three-host A/B where releasing at the flush's end loses to waiting for the wave ahead.

## Decision (W19A): describing a portal asks no read barrier (2026-12-12, CP-T1.8, AC-T1.8.2; measured, kept)

W18A found each statement before `END` waiting about a round. W19A counted why, with throwaway counters in
release builds of `e1e3e868` (never committed; `~/.astack/amphora/repros/w19a_stmt_wall/dbg_patch*.py`),
`pgbench -M prepared -r`, 32 clients, 5 s on fresh three-member clusters, load about 5 to 7.

- **The wall was a follower's.** `repl_ab.find_leader` picks the member whose writes answer soonest, and it
  picked a follower in each of W19A's first three runs (`pg_is_in_recovery()` true there), as it can have in
  W18A's. On that follower 7,132 of 7,168 read barriers found no lease (a follower holds none until C3's
  follower leases), so each was an `Input::ReadIndex` its owner sent to the leader: 5,121 of them, 23.4 ms
  each on average and 68 ms at most, about 1.4 reads a round. On the leader, where the lease answers a barrier
  on the caller's thread, the same base did 929 to 1,293 `tpcb_like` transactions a second at 32 clients
  (median 1,260 over three runs), not 146.
- **`Describe` asked barriers of its own.** `pgbench -M prepared` sends Bind, Describe of the portal, Execute
  and Sync for each statement, and `extended()` asked a barrier for any `Describe` outside a transaction's
  capture, so `BEGIN`'s and the block's first statement's each asked one, though `Statements::describe` answers
  a portal from what its Bind fixed (`portal.meta`, `portal.formats`) and reads nothing a barrier orders. Of the
  follower's barriers 2,049 were for a `Describe`, 765 for a Bind and 4,333 for an Execute: seven a `tpcb_like`
  transaction, two a `point_upsert`.
- **Decided:** `extended()` asks no barrier to describe a portal. Describing a statement keeps its barrier, as
  it may analyze the statement afresh against the catalog. `BEGIN` over the extended protocol now asks none, as
  over the simple one (`is_pure_tx_control`), and a statement that reads still asks its own
  (`w19a_describing_a_portal_takes_no_read_barrier_and_a_statement_that_reads_still_does`). A `tpcb_like`
  transaction asks five barriers, `point_upsert` one.
- **Measured, the change on the leader (one traced run):** `BEGIN` 0.16 ms, each statement before `END` 0.19 to
  0.23 ms, `END` 21.9 ms; 1,382 `tpcb_like` transactions a second and 1,284 `point_upsert`. The leader's
  core lease held at 150,849 of 151,552 owner steps and had ended at 700. Two of 6,900 `tpcb_like`
  transactions were refused at `END` with a serialization failure and rolled back.
- **A/B, alternating arms, a fresh three-member cluster per arm and round, `-M prepared`, load 6.6 to 12
  (other lanes and W19A's own test build), transactions a second, medians:** on the leader (`ab.py`, three
  rounds, 4 s cells) no change past the noise: `tpcb_like` at 32 clients 1,260 (base `e1e3e868`) and 1,169
  (x0.93, exact one-sided Mann-Whitney p = 0.8), `point_upsert` 1,210 and 974 (p = 0.95), `tpcb_like` at 1
  client 80 and 82, 8 clients pipelining 128 transactions 304 and 274: there the lease answers each barrier on
  the caller's thread. On a follower (`follower_ab.py`, two rounds, 4 s cells, 32 clients), where each barrier
  is a round to the leader: `BEGIN` 13.1 to 13.7 ms before and 0.33 after, `point_upsert` 258 and 342 (x1.33;
  its statement 112 to 132 ms before, 90 to 94 after), `tpcb_like` 148 and 158 (x1.06). Two rounds can't show
  significance; they show the direction the barrier count predicts. After every arm the accounts' balances summed
  to the history's deltas, the tellers' to the branches', and the history held a row for each transaction
  pgbench committed.
- **Not done:** the brief's local wait on the leader's apply would save nothing measured here: no barrier on
  either member waited on an apply (`applied < commit` under a lease: 0 of 7,168). What follows the follower's
  rounds is C3, a lease a follower holds. The A/B's `ab.py` pins the leader by `pg_is_in_recovery()`.

### Falsified by

An A/B on the leader where the change lowers `tpcb_like` or `point_upsert` at 32 clients below its base, or a
`Describe` of a portal whose answer depends on a commit made after its Bind.

## Decision (W23A, W24A): a follower's read sub-lease, fenced by the leader's writes (2026-12-12, CP-T1.8, CP-T1.10, AC-T1.10.3; built and on in Amphora's groups on the W24A branch, not merged; not measured)

A follower answered a linearizable read only after a `ReadIndex` round to its leader. Under the person's Option A
(RULES 2026-12-11T18:50Z) a leader that holds its own lease may lend part of it to a follower that is reading, so the
follower answers on the caller's thread with no round, and stays linearizable because the leader acknowledges no
write while a follower could still read before it. hyper-raft change `0040` builds it. Amphora publishes a held
sub-lease through the same `PublishedLease` a leader's lease uses, so `leased_point()` and every path behind it
(`ReplicaHandle::read_index`, `Executor::reads_under_lease`, the paired PostgreSQL path) serves a leased follower
unchanged. W24A turns it on: a follower's owner marks demand, a transfer revokes the sub-leases it would otherwise wait
out (hyper-raft change `0041`), and the owner wakes at the fence's end.

### The rules, as built

- **Asked only on demand.** The owner marks demand when a read arrives (`Raft::want_read_lease`, through
  `hyper_durable::Replica::want_read_lease`): a follower's `Input::ReadIndex`, which no sub-lease answered, and every
  read `leased_point()` answers on a caller's thread, which sets `Control::read_demand` (a relaxed load, then a store
  only when unset) for the owner to take at its next step; a leader leaves the mark set, so its readers store
  nothing. A write's barrier (`Replica::read`) marks none. The follower's
  next heartbeat answer asks, carrying its clock's reading `q` (`MsgHeartbeatResponse.reject_hint`, a field that kind
  never read; all eight wire flag bits are taken, so the layout is unchanged), except its answer to a heartbeat that
  carries a grant (W25A): reads that go on ask on the next periodic heartbeat's answer. A group no one reads at a
  follower holds no sub-lease, and its writes wait on nothing new.
- **Granted only by a leader whose lease holds, with nothing in flight, at once.** On the answer, read with the
  leader's clock just after it arrived (`now`), the leader grants when its lease holds, its last index is its commit
  `c`, no configuration change or transfer is under way, fast acknowledgement is off, and the member holds `c`. With
  `R = lease end − now`, it holds its commit back until its lease end, `now + R` on its clock
  (`Progress::read_lease`), and sends a heartbeat of its own to the member at once carrying `q + 9/11 × R`, the end
  on the follower's clock (`MsgHeartbeat.reject_hint`), with `commit = c` (W25A).
- **Held only if it answers this incarnation's asks.** The follower holds it when the heartbeat is its term's
  leader's, its log ends at the heartbeat's commit and has committed it, and the end lies past its first ask of this
  incarnation and within 9/11 of its own longest lease after its latest; it reads at that commit until its clock
  reaches the end (`Raft::read_lease_index_at`, `Raft::read_lease`).
- **Why the ends are safe.** The ask left at real time `t_q ≤` the grant's real time `t_g`. Every clock runs at
  0.9 to 1.1 of real time. On a follower clock 10 % slow, `9R/11` of its nanoseconds last at most `10R/11` real, so
  the sub-lease ends by `t_q + 10R/11 ≤ t_g + 10R/11`; on a leader clock 10 % fast, `R` of its nanoseconds last at
  least `10R/11` real, so both the lease and the commit fence end no sooner than `t_g + 10R/11`. The follower stops
  reading at `c` before the fence lets a write past `c` commit, and before the leader's lease ends, which ends before
  any voter that granted it votes for another (its own 9/11 of each grant, "Decision (W16A-2)").
- **The write fence.** While a grant holds on the leader's clock, the leader commits no index past the grant's `c`
  that the member has not acknowledged (`Raft::read_lease_fence`, in the one commit path). The follower drops its
  sub-lease when an append past `c` arrives, before it answers, so a healthy follower's acknowledgement of the
  write's append, in the write's own round, lifts the fence. A follower cut off holds the commit back until the
  leader's clock passes the grant's end; every step and tick releases what ended, and `Raft::read_lease_fence_ns`
  names that time: Amphora's owner wakes then (`Actor::read_lease_fence`, one of `deadline`'s times) and releases it
  between ticks (`Replica::release_read_leases`). Amphora publishes the lease after the core stepped and before the
  drive's messages leave (`Actor::publish_lease`), so a dropped sub-lease is unpublished before its answer is sent.
- **A transfer revokes, in one round trip.** Voters grant a transfer's vote whatever leases they granted, so every
  `MsgTimeoutNow` (a transfer, a hand-off, a suspicion's order) waits until no grant holds. The leader does not wait
  them out: it marks each grant that holds as revoking (`ReadGrant::revoking`) and heartbeats each such member at
  once, and every heartbeat to it carries the revoke (`MsgHeartbeat.reject`, a flag that kind never read) in place of
  an offer. The member drops its sub-lease before it answers and holds and asks none for the rest of the term
  (`ReadLease::revoked_term`), so a grant sent before the revoke and heard after it is refused; its answer says so
  (`MsgHeartbeatResponse.reject`), and the leader ends the grant, commits what it held back, and sends the order once
  none holds. A member that answers ends its grant in one round trip whatever the clocks read; one cut off ends it at
  its end on the leader's clock, as before. A transfer that is abandoned leaves those members without sub-leases
  until the next term: their reads take the round.
- **It ends at once** on a newer term or any role change (`Raft::reset`), a snapshot, or a clock that runs back; it is
  volatile, and a restarted member holds none and refuses grants it did not ask for.

```mermaid
stateDiagram-v2
    [*] --> None
    None --> Asked: owner marks demand (ReadIndex or a leased read)\nnext heartbeat answer asks, stamped q
    Asked --> Held: grant's own heartbeat, sent at once, carries q + 9/11 x R at commit c\nlog ends at c, end within this incarnation's asks
    Asked --> None: leader grants nothing\n(no lease, entries in flight, change or transfer)
    Held --> Held: renewed on an answer that asked again
    Held --> None: append past c arrives (dropped before the answer)
    Held --> None: follower clock reaches the end
    Held --> None: newer term, role change, snapshot, clock ran back
    Held --> Revoked: heartbeat carries a revoke (transfer)\ndropped before the answer, which says so
    Asked --> Revoked: heartbeat carries a revoke (transfer)
    Revoked --> None: newer term\n(no ask, no grant held in the revoked term)
```

### Evidence

- hyper-raft (`src/tests.rs`, scratch workspace symlinked to this tree): `c3_a_follower_reads_at_once_under_a_sub_lease_it_asked_for`
  (no ask without a read; the grant leaves on the ask's answer and is held at commit 1 from 10,330 to 11,029 and not
  at 11,030; no message for its reads),
  `c3_a_write_past_a_sub_lease_ends_it_before_the_follower_answers_and_commits_after` (the sub-lease is gone on the
  append's arrival; the leader commits 2 only on the answer; the next grant reads at 2),
  `c3_a_cut_off_follower_holds_back_the_commit_until_its_grant_ends_on_the_leaders_clock` (a quorum acknowledged, yet
  the commit waits for 11,200, the lease end and the fence time it names, and moves on the tick at 11,200 with no
  other message),
  `c3_a_sub_lease_ends_with_its_term_survives_no_restart_and_holds_back_a_transfer` (a member cut off: the order
  waits for the grant's end), and (W24A) `c3_a_transfer_revokes_a_sub_lease_in_one_round_trip_with_the_clocks_standing_still`
  (every clock at 10,610: the revoke leaves at once with no order, the follower reads nothing after it and answers
  with no ask, the order leaves on that answer, and a grant sent before the revoke and heard after it is refused).
  Each fails with its rule removed (no fence, no drop before the answer, no wait for `MsgTimeoutNow`; and for the
  revoke: the follower keeping its sub-lease, forgetting the revoke for the term, the leader keeping the grant on the
  answer, or sending no revoke). Lib suite 203 of 203.
- Amphora (W24A): `c3_a_follower_that_reads_answers_on_the_callers_thread_under_its_sub_lease` (a Driven group of
  three: a follower's read through its owner, two beats, then a read whose deadline already passed answers on the
  caller's thread at the last write; a write ends it; a hand-off with every clock standing still completes).
- Not measured: no A/B of follower, aggregate or write throughput was run for this change.

### What W23A tried first

Marking demand on every forwarded `MsgReadIndex` inside the core made five Driven tests that hand the lead on with
every clock standing still never finish: a transfer's order waited for grants to end on a clock that never moves.
The revoke round above ends them in one round trip instead, with no change to those tests.

### Falsified by

- A schedule in which a follower answers a read under its sub-lease after the leader acknowledged a write past the
  sub-lease's commit: a clock slewed past ±10 %, a leader reading taken before the ask arrived, or an append answered
  before the sub-lease was dropped.
- A write that waits on a sub-lease no follower asked for.
- A grant delivered to a follower that rebooted since it asked, delayed longer than the follower's uptime before the
  reboot, so its end falls inside the new clock's asks: the check against this incarnation's asks cannot tell it from
  a fresh one. A transport whose connections end with the reboot never delivers it.

## Decision (W25A): a sub-lease is granted at once and held to 9/11 of the rest of the leader's lease (2026-12-12, CP-T1.10, AC-T1.10.3; built on the W25A branch, not merged)

The live 3-node `postgres-raft` A/B on Landing #129 (lead's `ab_c3_follower_reads.json`, 2 rounds) put verified
followers (`pg_is_in_recovery() = t`) at 35–74k select_only/s beside the leader's 222–239k, and follower TCP c=1 at
77 µs against the leader's ~16 µs. A follower's reads took the `ReadIndex` round most of the time: its sub-lease
held for only part of each heartbeat. hyper-raft change `0042` closes the two gaps the grant path left.

- **A grant waited a heartbeat.** `grant_read_lease` recorded the offer and left it for the next periodic heartbeat, so
  a sub-lease arrived a heartbeat after its ask, ending at `q + X` on the follower's clock. With one ask per heartbeat
  `H`, the follower held it for `X − H` of each `H`, and never when `X < H`. It now leaves at once on a heartbeat of
  its own (`Outbox::heartbeat`), one round trip after the ask, and holds without a gap whenever `X > H + RTT`.
- **No chase.** Reads that never stop would mark demand again inside that round trip, and an answer to the grant that
  asked would draw another grant a round trip later, and so on. The answer to a heartbeat that carries a grant asks
  nothing, so each reading follower costs one ask and one extra heartbeat per periodic heartbeat (test:
  `c3_reads_that_never_stop_ask_once_a_beat_and_hold_a_sub_lease_without_a_gap`, two heartbeats and one ask a beat for
  eight beats, the sub-lease held at every beat).
- **9/11 twice, not three times.** A voter's grant `D` becomes the leader's lease by one 9/11 (its clock against the
  voter's). The old grant then took 9/11 of what was left `R` for the commit fence and 9/11 of that again for the
  follower, `X = (9/11)² R` (`(9/11)³ D` overall). The fence needs no factor: it runs on the same clock as the lease.
  Two conditions bound `X`, with the ask at `t_q ≤ t_g` and every clock at 0.9 to 1.1 of real time: the follower
  must stop before a write past `c` commits, `t_q + X/0.9 ≤ t_g + G/1.1` for a fence of `G`, and before another
  leader can be elected, `t_q + X/0.9 ≤ t_g + R/1.1`. `X = 9/11 × R` and `G = R` meet both, with equality in the worst
  case; no larger `X` meets the second. So the follower holds `11/9` as long as before (`(9/11)² D` overall), and a
  follower cut off holds the commit back until the leader's lease end rather than 9/11 of the way there: a stall of at
  most what was left of the lease, `≤ 9/11 × D`, against a write that needs that member.
- **A transfer given up orders nothing.** The order to campaign deferred behind a sub-lease is sent only while its
  transfer is still under way (`Raft::send_deferred_order`): a transfer that ran out its election timeout, or was
  replaced, sends no `MsgTimeoutNow` when the sub-lease ends (W24A's side finding; test
  `c3_a_transfer_given_up_while_it_waits_on_a_sub_lease_orders_no_campaign_when_it_ends`).

Amphora's groups ask `D` = the learned election timeout capped at `lease_duration_ns` (20 start-pace ticks, 200 ms),
and heartbeat every 2 learned ticks, so `H` grows with a learned pace while `D` stops at the cap: at a learned tick
of `p`, `X ≈ (9/11)² × min(20p, 200 ms)` against `H = 2p`, which the old two-heartbeat path covered only while
`X > 2H`. The extra grant heartbeat also reaches Amphora's arrival detector (`pace.rs`, `Link::arrived`) as an
on-time arrival; that is how a `ReadIndex` round's heartbeat already reaches it.

### Evidence

- hyper-raft lib 205 of 205; each of the five W25A rules fails a C3 test when removed (the grant waiting for the next
  periodic heartbeat, the grant's answer asking, a given-up transfer ordering, the old `(9/11)³` bound, and an unsafe
  offer of the whole rest of the lease), and W24A's seven mutations still fail (`~/.astack/amphora/logging/metrics/
  w25a_c3_99pct_w1_p2/red-mutations.log`).
- Not measured on a drained host: the live A/B for this change (see the W25A lane report).

### Falsified by

- A follower that holds a sub-lease past the leader's lease end in real time with clocks inside ±10 %: the bound
  above is wrong.
- Reads that never stop drawing more than one grant heartbeat per periodic heartbeat per follower.
- A `MsgTimeoutNow` sent after its transfer was given up.


## Decision (W27A): a write that waits for its member's own disk never ends the quiet spell (2026-12-13, CP-T1.8, AC-T1.8.5; built on the W27A branch, not merged)

`replicated:1` was bimodal on one drive shared by three members (W26A's flush trace,
`~/.astack/amphora/logging/metrics/w26a_w1_raft_p2_4/d2-w1-commit-path-code-read_2026_12_13_01_15.md`): 25-32 % of
w=1 writes committed on the held commit (R-8) in 0.75-2 ms, and the rest waited 10-20 ms or more for `F_FULLFSYNC`,
with every member still syncing about once a write.

### What was wrong

A follower's promise drops after an election timeout of ticks with nothing taken from its leader (`Raft::tick_held`,
patch 0032), so that a group whose members all stop while quiet opens unmarked. `tick_held` rested on "an election
timeout is longer than a flush and a round trip", and counted every tick since the last entry taken, including ticks
while the follower's own answer waited for its own write to be durable. Members sharing one drive have their flushes
served in turn (memory note: overlapped `F_FULLFSYNC` is slower on the M5 Max; the brief's 3-process probe: 7.80 ms
bare, 10.97 ms with barrier and confirm), so that wait alone can outlast the learned election timeout (20 learned
ticks). The spell could then end in the middle of a write, drop the promise, and cost the next write a flush too.
Measured since, that is not what makes the bimodal split (Evidence, below).

### The decision

A tick while the member holds entries of its leader's that it answered for neither from memory nor from its disk is
not counted (`held_answer_waits_on_disk`, raft.rs; hyper-raft patch 0043). That wait is the member's own disk, and a
write that waits for a disk is not quiet. What is left of a write's wait once the member answered is one more member's
flush and a round trip. The learned election timeout covers that, as a vote needs both (`docs/timing.md` §2.3, the
ballot `pace.rs` derives the tick period from). Nothing is picked: no constant, no setting, no new input from the
owner. Once nothing waits for the disk, an election timeout of ticks ends the spell as before.

What it costs: a member whose own disk stalls keeps its promise while the stall lasts. Dropping the promise needs a
hard state written to that same disk, so the lower promise couldn't become durable sooner anyway. Raft's safety and
R-8's loss bound are unchanged: a held answer still leaves only under a durable promise (`held_cover`).

### Evidence

- hyper-raft test `a_write_waiting_for_its_members_disk_never_ends_the_quiet_spell`: an append past the durable
  promise waits 3 election timeouts of ticks for its write, with heartbeats, and the promise holds; the next append is
  answered from memory at once; then, with nothing owed, an election timeout of ticks ends the spell. Red by
  mutation (the guard removed): the promise drops at the tenth tick while the write of 9 waits
  (`~/.astack/amphora/logging/metrics/w27a_w1_raft_subms/d1-red-run-mutation.log`). The spell's older test,
  `a_follower_answers_for_memory_only_under_a_durable_promise`, passes unchanged.
- Not measured on a drained host: the host's load was 6-12 during this lane, so no `replicated:1` latency here is a
  result (see the W27A lane report). Paired A/Bs at load 8-12 showed no difference: `replicated:1` stayed at about
  80 w/s, with a quarter of its writes under 2 ms on both arms.
- What does make the split (measured: a trace of one 3-process `replicated:1` cell at load 10,
  `~/.astack/amphora/logging/metrics/w27a_w1_raft_subms/held-promise-trace-replicated-w1_2026_12_13_02_50/`):
  - Quiet spells: 0 and 1 per follower. The misses (310-360 per follower in 4 s) sit one entry past the cover.
  - `held_durable` sets `ahead = came` whenever the served promise wasn't reached. `came` is measured while the
    short reach itself stalls the writes, so `ahead` doubles up to 64-192, then collapses to 1-4. The 2-3
    promises in flight stated with it then pin `held_cover` one behind the log.
  - That rule is fixed below (H-R8b′, W28A, hyper-raft patch 0044).

### H-R8b′: the reach never shrinks while entries come (W28A, hyper-raft patch 0044)

**What was wrong.** `held_durable` measured the next promise's reach as `came`, how far the log ran while the promise
before served, whenever the log fell short of that promise. In a closed loop that count is not the rate. A write held
up elsewhere (the other follower's flush, or the leader's) arrives late at this follower too. So a period in which this
follower's promise held every answer can still bring one or two entries, and the reach was cut to that stall. The
promises stated next then sat one entry past the log, and each later write waited for a flush. That kept `came` small
at the other follower too, and the two held each other there.

**The rule.** As a promise becomes durable, the reach is `came.max(grown)`:
- `grown` is twice the reach where the log reached the served promise (TCP's slow start, RFC 5681 §3.1, as before).
- `grown` is the reach itself where the log fell short of it. A count of a stalled period says nothing of the next.
- A quiet spell halves the reach, as TCP halves the window of a sender idle for a retransmission timeout (RFC 2861 §3).

Nothing is picked: no constant, no setting, no new input from the owner.

**Why it holds.**
- *Safety is unchanged.* A held answer still leaves only for entries every promise out covers, the durable one and
  those taken and not yet durable (`held_cover`). The reach only says how far the next promise states. A longer
  promise can't let an answer outlive a lower one made durable after it.
- *No stall pins the cover.* In a period where the log fell short of the served promise, the reach can't fall. So a
  stall never states a promise shorter than the reach the period before it needed, and the promises in flight cover
  what the next period brings at the rate the reach was grown for.
- *The reach is measured.* It only grows to what a period showed (`came`), or doubles where the log reached a promise.

**The bounds, restated.**
- *Whole site loses power.* Writes acknowledged past each member's durable log can be lost, as before. Under load that
  is at most what arrived within the reach. The reach grows only to what a period brought, or to twice itself where
  the log reached the promise that served (the doubling the old rule had too), and halves at each quiet spell; before,
  it also fell to what came. Only entries that arrived can be acknowledged, so a reach past them loses nothing more.
- *A member's mark after a crash* (`open_held`) reaches the durable promise, which may now stand further past its log
  when the write rate fell without a pause. A live leader narrows the mark to where its log ends once the member asks
  (`held_asking`, `narrow_held`). This is the cost: with that term's leader gone, a candidate's log
  must reach the mark for the member's vote, so a group that lost its leader while one member restarted marked may
  wait for the leader's return, where a mark that tracked the last period's run might not have.

**Evidence.**
- hyper-raft test `a_period_that_brought_few_entries_never_shrinks_the_reach_while_entries_come`. A reached period
  grows the reach to 16; the promise of 15 then serves while two entries come. Entries come again with two writes
  out, and every append through the durable promise of 17 is answered from memory at once. 18, past it, waits until
  the promise of 26 is durable.
- Red on the old rule: the promise was stated at 12, the reach cut to 2, instead of 26
  (`~/.astack/amphora/logging/metrics/w28a_hr8b_replicated_10x/d1-red-run.log`).
- The older R-8 tests pass unchanged (hyper-raft lib, 207).

### H-R8e: a held answer frees the window (W29A, hyper-raft patch 0045)

**What was wrong.** The leader's window to each member (`Progress::inflights`, sized under `Window::Carried` to twice
what the path carries in a network round trip, `Actor::carry`) was freed only by the member's durable answer. In the
replicated class a write commits on held answers about 0.15 ms after its append, while the member's durable answer
comes a flush later (~6 ms on the shared drive), 20-29 entries behind. Those entries filled the window, and the
leader held the next append until a flush freed room: that write waited a flush (W28A-FINISH trace: 1,667 window
pauses in 1,500 `replicated:1` writes, 99% of them with the member's held answer caught up,
`~/.astack/amphora/logging/metrics/w28a_hr8b_replicated_10x/d2_probe/ROOT_CAUSE_W28A_FINISH.md`).

**The rule.** A held answer through `index` frees the window through `index` (`hear_held`, in `Replicate`), and the
leader sends what the window then admits. A held answer says the member took those entries into its log, so they are
off the path, and the window bounds what is on the path: the same bytes a durable answer would free, a flush sooner.

**What bounds a member's entries not yet on its disk.** Its own admission, as before, and no longer the leader's window:
- its log refuses an append past `Limits::unstable_entries` with `Error::Capacity("entries not yet durable")`
  (hyper-raft `log.rs`, `truncate_and_append`), a refusal that changes nothing and is not fatal (`Error::is_fatal`);
- its replica reserves every message's bytes in its `Bytes` budget before it steps it, and refuses with
  `ReplicaError::Budget` when the room is gone (hyper-durable `replica.rs`, `Replica::reserve`).
A refused append gets no held answer, so nothing frees the window for it, and the leader stops sending to that member
until an answer does; a member answering nothing for a beat with its window full is probed, as before
(`Progress::heard_heartbeat`).

**Chosen over** sizing the window by the round trip that freed it (network round trip plus the member's flush). That
keeps the window as the bound on the member's disk lag, but it puts a flush's worth of bytes on the path, pauses again
whenever a flush runs longer than the one it was sized by, and ties the wire's flow control to disk latency. Not built
or measured in W29A (see the lane report); the rule above needs no new measure.

**Evidence.**
- hyper-raft test `a_held_answer_frees_the_window_so_appends_go_on_before_any_durable_answer`: a 1,000-byte window
  fills with one append; the entry behind it waits; both members' held answers send it, and it commits on held
  answers while neither member's `matched` moves; the durable answers after give back nothing twice. Red on
  `0950c37f`: no append went (`~/.astack/amphora/logging/metrics/w29a_hr8e_replicated_20x/d1-red-run.log`).
- hyper-raft test `a_member_whose_disk_lags_refuses_entries_past_its_bound_and_the_leader_stops_sending`: a member
  holding two entries not yet durable (its bound) refuses a third with `Capacity`, its log unchanged, and takes it
  once its write is durable; a leader whose window nothing frees sends nothing more.
- Paired, alternating A/B, 5 rounds, a fresh 3-process cluster per run (`amphora-bench --repl commit`, 100 B
  inserts, 3 s after 1 s of warm-up), `0950c37f` against this change, on the M5 Max's one shared drive. Load was
  5.6-7.7 from other work on the host, so this is not a §7 benchmark record. Exact one-sided Mann-Whitney p, n = 5
  a side (`~/.astack/amphora/logging/metrics/w29a_hr8e_replicated_20x/ab/runs.jsonl`, `ab-summary.md`):

  | cell | w/s before -> after | p | p99 ms before -> after | writes under 2 ms |
  |---|---|---|---|---|
  | `replicated:1` | 401 -> 2,151 (x5.36) | 0.004 | 11.1 -> 1.36 | 60% -> 100% |
  | `replicated:8` | 1,674 -> 6,132 (x3.66) | 0.004 | 13.2 -> 3.65 | 31% -> 89% |
  | `replicated:32` | 4,809 -> 9,955 (x2.07) | 0.004 | 15.7 -> 7.36 | 1% -> 0% |
  | `replicated:128` | 11,596 -> 10,868 (x0.94) | 0.075 (a loss, not significant) | 17.4 -> 16.9 | 0% -> 0% |
  | `persisted:1` | 102 -> 96 (x0.94) | 0.14 (a loss, not significant) | 18.4 -> 15.9 | 0% -> 0% |
  | `persisted:32` | 1,275 -> 1,235 (x0.97) | 0.21 (a loss, not significant) | 42.5 -> 46.1 | 0% -> 0% |

  The persisted class has no held answers, so its code path did not change: its ±6% is the run-to-run noise here.
  PostgreSQL `tpcb_like` on a fresh 3-node `amphora` cluster (leader pinned by `pg_is_in_recovery()`, 3 rounds,
  load 3.9-5.9, `pg_ab.jsonl`): 1 client 88.9 -> 85.9 tx/s (x0.97, p = 0.5), 32 clients 1,279 -> 1,301 (x1.02,
  p = 0.65), p99 19.1 -> 20.7 and 40.1 -> 40.7 ms; the balance parity held after all six arm-rounds.
- Open: `multi_raft_scale`'s `multi_raft_horizontal_scaling_n_1_3_9_18` asserts that 9 groups in one process
  commit more than 1. It fails on this change 3 of 3 runs, and on `0950c37f` 1 of 2
  (`scale-head-reruns.log`, `scale-base-reruns.log`). Nine groups (27 replicas, 27 logs on one drive) stall at
  p99 180-303 ms on both: 852-2,159 commits/s here against 468-791 before, p50 0.7-1.2 ms against 12-27 ms. One
  group went from 603-868 to 4,747-6,386 commits/s, so it now outruns nine every time. That stall at nine groups
  is older than this change. W30A measured it, still open (`~/.astack/amphora/logging/metrics/w30a_fix_n9_stall/`):
  - *Measured.* The stall is each group's first burst after the warm-up barrier. Every write of 100-390 ms began in
    the window's first 7 ms, and each group's writers stalled for the same span, which ended per group. The process
    used 0.3-0.6 of a core and `top` showed it waiting on disk. A 1 ms `sample` during the window put the writers
    in `Database::submit_selected`, waiting for their owner's answer, and the owners idle on their condition
    variables, while the 27 `hyper-log-io` threads queued on `F_FULLFSYNC`. p99 tracks the count of logs on the
    drive: 10 ms at 3 logs, 32-48 ms at 9, 277-672 ms at 27.
  - *Ruled out.* A `write()` to one file doesn't wait for other files' `F_FULLFSYNC`s: p99 59 µs beside 27
    flushers (`write_vs_fullfsync.py`). Not CPU starvation. No quiet spell began inside the stall.
  - *Measured (W31A): the cause.* The quiet spells began before the window. A trace of transitions only, in
    `refresh_held_promise`, `quiet_spell`, `held_durable` and `answer_held`
    (`~/.astack/amphora/logging/metrics/w31a_fix_n9_empty_promise/trace2.log`), shows every follower of the nine
    groups ending a quiet spell 80-390 ms before the window opened: 20 ticks, the election timeout, with nothing
    taken while its group waited at the warm-up barrier for the slowest group. Each entered the window with its
    promise dropped, so `held_cover()` stated no term. Each stated a new promise with the window's first entries
    (+1.8 ms), and that write became durable 156-690 ms later, behind the other 26 logs' `F_FULLFSYNC`s. Its held
    answers resumed only then. So a follower holds no promise of its term for one contended flush after any quiet
    spell. That is R-8 by design: the spell drops the promise so that a group stopped while quiet opens unmarked
    (`Raft::tick_held`). The reach is not what limits. W30A's 193,057 refusals were mostly `held_durable`'s
    answer attempts on the writes of idle followers, where nothing was owed.
  - *Fixed (W31A, hyper-raft patch 0047).* A spell halved the reach with integer division, so a reach of one became
    none. The first write after the spell then stated no promise, because a promise its log reaches is dropped.
    Those followers waited two contended flushes, not one (three followers of nine groups in `trace1.log`). The
    spell now halves rounding up.
  - *Measured (W32A): the warm-up barrier is not the whole cause.* The test's writers now keep committing their
    warm-up key (the first key of each writer's stripe, below every measured key) until every writer has one
    warm-up commit in, and the window opens then, so no group waits idle for the slowest. Nine groups still fall
    below one, 3 of 3 runs: 1,977, 1,893 and 2,296 commits/s (p99 196, 159 and 157 ms) against 6,490, 6,612 and
    7,080 (`~/.astack/amphora/logging/metrics/w32a_land_0045/scale3.log`, release, load 3.3-4.6). The first
    writes of a group wait a contended flush (the slowest group's warm-up commit kept the others waiting 80-390 ms,
    above), and by the reach rule above the reach then doubles once per contended flush until it covers what a
    period brings, each doubling a stall at 27 logs (inferred, not traced). With one more window of warm-up load
    (a probe, not kept), nine groups reached 7,108 commits/s against one group's 9,449 and three groups' 21,159,
    p99 still 115 ms, the last write ending 285 ms past the window (`probe_r.log`). A probe with five windows of
    warm-up stopped at three groups: three writers' warm-up commits returned `Replica(UnknownOutcome)`
    (`probe_r5.log`), not diagnosed.
  - *Measured (W33A): the reach's slow start is inside the window.* A trace of role changes, quiet spells and each
    follower's durable writes (its reach, its log's end, what it answered;
    `~/.astack/amphora/logging/metrics/w33a_fix_n9_reach/scale_diag_1.log`, `scale_diag_1.summary.txt`) shows nine
    groups' followers answering every entry they hold from memory (`answered` = `through` = the log's end), while
    their reach doubles once per durable write inside the measured window: 8 to 512 in its last 0.5 s at one
    follower, whose durable writes came 44-280 ms apart. The trace's prints sat on each follower's path to its held answer and slowed the class
    about fivefold (one group 1,258-1,356 commits/s against 6,254-8,513 without them), so its order of events holds
    and its rates don't.
  - *Tried and rejected (W33A): a reach grown to the rate its promise's entries came.* Where the log reached the
    promise that served, the reach became the greater of twice itself and what the period would have brought at the
    rate that promise's entries came, timed in the member's ticks (red-first: the promise stated at 10 read 26, the
    doubling, where the rate gave 36; hyper-raft lib 212/212). Nine groups still fell below one, 3 of 3: 2,051, 2,329
    and 3,905 commits/s (p99 202, 184 and 156 ms) against 6,254, 8,513 and 6,748 (`scale_fix.log`). The owner's tick
    pace follows the flushes it measures (`database/pace.rs`), so a contended period spans few ticks and the rate
    comes out near the doubling. Not kept (`rejected-rate-reach.patch`).
  - *`Replica(UnknownOutcome)` (W33A): leaders stepped down by their quorum check, with no fault injected.* Replaying
    `probe_r5` (five windows of warm-up, the same prints, `probe_r5_replay_{1,2}.log`), each run saw three leaders step
    down at their quorum check (`MsgCheckQuorum`, an election timeout of 20 ticks without a quorum heard), two or three
    groups within 0.6 s, while those groups' followers campaigned after 32-34 ticks without hearing their leader:
    every member kept ticking while messages between them stopped for an election timeout. Each step-down ended a
    write pending across the term change (`changed_term`). A write still `Proposed` at that point answers
    `UnknownOutcome`; these three were not, so the test passed on. Why messages between members stopped for that long
    is not traced. One measured lead: at each of the six step-downs the leader's owner thread took 87-1,507 ms
    between two adjacent statements whose only I/O is a print to a file on the same drive (the step-down's and
    `become_follower`'s, `stepdown-print-gaps.txt`), so a plain write there, or the thread itself, was held that long
    while the logs flushed; whether the owners' own writes are held the same way is not traced. Once warmed for those 3 s, nine groups outran one in one replay (10,477 against 9,599 commits/s,
    p99 1.3 ms) and not in the other (6,760 against 9,357), where the step-downs fell in the nine groups' warm-up.
  - *Where `UnknownOutcome` comes from, and the same load without the long warm-up (W33A).* A write answers it from
    the owner's pending-write check (`Actor`, the `Phase::Proposed` arm) when its term or leader moved, or a snapshot
    covered its chained index without its context; the warm-up's 30 s deadline rules out expiry. `replicated.rs`
    answers it only through `unknown()`; `database.rs` also does when a submitted write's reply closes unanswered.
    Three groups writing fresh keys for an 8 s window, twice, ran at 20,836 and 20,365 commits/s (166,702 and 163,006
    commits, p99 3.4-3.5 ms) with no unknown outcome and no election after setup (`n3_light_8s_{1,2}.log`).
  - *Open: a choice about the guarantee, or about the test.* The contended flush every follower owes after a quiet
    spell, before it answers from memory, remains: 156-690 ms at 27 logs on one drive, about 10 ms at 3, and the
    reach after it grows by the rate its fills measure (H-R8f, below), one write at a time. Lifting it means keeping a promise past the log through a quiet
    spell, which a whole-site power loss while quiet would turn into marks. That is a decision about that
    guarantee, not a bug fix. Measuring nine groups only after the reach settles needs a longer warm-up or window,
    a decision about what the test measures.
  `replicated:128` is open: its runs all fell below base's median, and fewer entries per append once the window no
  longer waits a flush could cost it; counting appends per write at `w=128` on both arms would settle it.

### H-R8f: a reach grows to what a period brings at its timed rate (W34A, hyper-raft patch 0048)

**What was wrong.** Where the log reached the promise that served, `held_durable` only doubled the reach (H-R8b′'s
`grown`). In a closed loop the writers stop at the promise, so a reached period brings the promise and the few writes
out past it, and slow start grows the reach one doubling per durable write. At 27 logs on one drive each write waits
44-280 ms behind the others' `F_FULLFSYNC`s, so nine groups' followers spent `multi_raft_scale`'s whole 600 ms window
doubling (W33A, above). W33A's rate timed in owner ticks failed because the owner paces its ticks by the flushes it
measures (`database/pace.rs`): a contended period spans one or two ticks, and that rate comes out at the doubling.

**The rule.** Each promise keeps a fill (`Fill`, hyper-raft `raft.rs`), on the owner's clock: when its period began,
when the first append under it came (and the log's end after it), and when the log first reached it.
- A promise out begins its period when its `Ready` is taken (`held_taken`); the durable promise begins its period as it
  becomes durable (`held_durable`).
- The first append past the log's end at the period's start starts the fill's timing, and an append that brings the
  log to a promise of this term marks it reached (`held_reached`). The rate is timed from that first append, not
  from the period's start: until it comes, the writers may be waiting on another member's flush, and that wait is
  no measure of the rate entries come at.
- Where the log reached the promise that served, the reach is the greater of twice itself and what the period would
  have brought at the rate a promise filled, `filled × period / took` (`held_brought`): the served promise over its
  service, and the promise durable now, where the log reached it while its write was out, over the time since its
  taking. That is the bandwidth-delay product the doubling probes for.
- At most `Limits::unstable_entries`: a member holds no more entries not yet durable, so a promise past that is never
  reached before it is written.
- The clock is the lease clock the owner already reads before each step (`clocked`). The owner now also reads it
  before each drive (`run_step`), whose `Replica::replicate` takes the writes and finds them durable.

No constant is picked: the rate and the period are measured on the clock, and the cap is the member's own bound.

**Why it holds.**
- *Safety never reads the clock.* A held answer still leaves only for entries every promise out covers, the durable
  one and those taken and not yet durable (`held_cover`). The clock only sizes how far the next promise states.
- *Nothing measured, nothing grown.* No clock (hyper-sim feeds none), a clock that stands still or runs back, or a
  promise of another term measures nothing, and the reach is slow start's alone, as before. A clock that ran back at
  any reading of a period ends every fill under way (`HeldCommit::read_clock`, patch 0049), also where its last
  reading passed where it had stood; comparing the period's ends alone missed both.
- *A slow fill measures little.* A promise that filled over most of its period projects about what came: one entry
  75 ms after the first, in a 150 ms period, projects two (the fallback test). A promise its first append fills
  measures nothing.
- *H-R8b′'s bounds hold.* The reach is still what a period showed, now timed. A whole-site power loss loses at most
  what arrived within the reach, and only arrived entries can be acknowledged. The mark after a crash reaches the
  durable promise, which stands as far past the log as the measured rate would have carried it in one period: about
  as far as its log could have at that rate (`refresh_held_promise`). hyper-sim feeds no clock, so its crash
  campaigns (seed 2 among them) run the old rule unchanged.

**Evidence.**
- hyper-raft test `a_promise_reached_early_in_its_period_grows_the_reach_to_what_the_period_brings_at_its_rate`:
  entry 7 comes 0.25 ms after the promise of 8 became durable, and 8, reaching it, 0.25 ms after 7; the next promise
  becomes durable 150 ms after it did. The reach is `1 × 150 / 0.25 = 600`, so entry 10 states the promise of 610.
  Every append through 610 is then answered from memory, and 611 waits. Red on the old rule: 26, the doubling
  (`~/.astack/amphora/logging/metrics/w34a_hr8f_ns_reach/red-run.log`).
- hyper-raft test `a_promise_reached_while_written_grows_the_reach_from_its_taking`: entry 8 comes 0.1 ms after the
  promise of 15 is taken, and 9-15, reaching it, 0.3 ms after 8; it becomes durable 160 ms after its taking. The reach
  is `7 × 160 / 0.3 = 3,733`, so entry 16 states the promise of 3,749. Red on the old rule: 32.
- hyper-raft test `a_fill_no_clock_times_or_as_slow_as_its_period_leaves_the_reach_to_slow_start`: no clock, a clock
  standing still, one running back, and a fill as slow as its period each leave the doubling (26).
- *Measured: a fill timed from its period's start passed 2 of 5.* The first build timed each fill from its period's
  start. `multi_raft_horizontal_scaling_n_1_3_9_18`, release, load 2.1-6.6 (`scale_{1,2,3}.log`,
  `scale_diag_{1,2}.log`): nine groups ran 5,162, 9,387, 3,152, 5,442 and 2,235 commits/s against one group's
  7,488, 5,975, 5,623, 5,159 and 6,512 (W32A and W33A: 1,893-3,905, 0 of 6). An in-memory trace of each follower's
  `held_durable`, dumped after the run (`with-diag-full.diff`, `diag_1/summary_n9.txt`), showed the window opening
  while most followers' reach was 8-96, and their fills slow: two entries in 11-90 ms of a 44-376 ms period. A fill
  timed from its period's start counts the time its writers waited on the other follower's flush, so it measured
  the pair's stalled rate and projected little more than the doubling. The rule above times from the first append.
- *Measured: the rule above passed 1 of 3.* Release, load 5.3-6.4 from other work on the host (`scaleb_{1,2,3}.log`):
  nine groups 4,628, 10,075 and 4,179 commits/s against one group's 6,299, 6,881 and 5,563, p99 124-197 ms. Over
  both builds nine groups beat one in 3 of 8 runs and ran 2,235-10,075 commits/s, where W32A and W33A saw 0 of 6
  and 1,893-3,905. In build 1's trace a reached period grew the reach up to thirtyfold in one write (2 to 68, 8 to
  196, 96 to 404) where doubling gives two, but the window still opens with followers whose reach is short, and p99
  at about one contended flush says writers still wait one there. The final rule's runs are not traced. Open, with
  the choice H-R8e's last item states: what the test measures, or the guarantee. The full `multi_raft_scale` suite
  passed 11 of 11 once on this rule, that test among them.
- *Paired, alternating A/B, 5 rounds* (`amphora-bench --repl commit`, fresh 3-process cluster per run), this change
  against the same stack without it (W32A's `43d5b9b4` bench), load 6.1-9.8, so not a §7 record (`ab/runs.jsonl`,
  `ab-summary.md`, `ab-loss-p.txt`): `replicated:1` 2,015 -> 2,068 w/s (p99 1.49 -> 1.47 ms, all writes under 2 ms
  on both), `replicated:8` 5,660 -> 5,655, `replicated:32` 8,544 -> 8,864 (p99 8.70 -> 7.62 ms), `replicated:128`
  9,771 -> 10,269, `persisted:32` 1,243 -> 1,269. None of these moves is significant either way (one-sided exact
  Mann-Whitney, n = 5 a side). `persisted:1` 91 -> 83 has a one-sided loss p of 0.048, not significant after
  Holm-Bonferroni over the six cells. That class answers nothing from memory, and its path gains only a clock read
  per drive (W32A measured x0.93 there with its path unchanged).

### Falsified by

- On a drained host, `replicated:1` on one shared drive still bimodal, with followers' promises dropping (their hard
  states stating no promise) between writes that each waited for a flush.
- A follower that keeps its promise through a quiet spell whose ticks found nothing owed to its disk.
- A follower whose held answers stop one entry past `held_cover()` while entries keep coming at the rate its reach
  was grown for (H-R8b′).
- A crash campaign in which a group whose leader is gone and one of whose members restarted marked elects no one,
  where it would have under the old reach.
- A leader trace of `replicated:1` on `0045` still logging window-full pauses (`Raft::append`'s paused branch in
  `Replicate`) while the member's held index is caught up to the log (H-R8e).
- A member whose disk stalls holding more entries not yet durable than `Limits::unstable_entries`, or more bytes
  than its replica's budget, while its leader keeps sending (H-R8e).
- A trace of nine groups below one in which every follower's reach already covers its period at its fill rate when
  the window opens: the wall would then be elsewhere than the reach (H-R8f).

## Decision (W37A): a held commit releases the PostgreSQL writes behind it (2026-12-15, CP-T1.8, AC-T1.8.3, AC-T1.8.5)

### What was wrong

W36A ran a 3-process PostgreSQL cluster in the replicated class and found one client slower than in the persisted
class: 66 `tpcb_like` transactions a second against 88, p50 15.6 ms, where the native bench's `replicated:1` answers
in 0.42 ms on the same core.

- The leader put a `ProposePgPrepared` in its log only while that log was idle (`leader_log_busy`, "Decision
  (W3D-3a)"), at both places that take one. In the persisted class that is natural group commit: the flush is what a
  commit waits on, so writes that come meanwhile lose nothing by going together at its end.
- In the replicated class the quorum holding a write commits it in a fraction of a millisecond, its leader's flush
  still running. The client was answered, sent its next commit, and that commit waited out the rest of the flush,
  each time. SQLite's writes never did: `Input::Submit` waits for the batch ahead to be answered, not to be flushed.
- Two other causes were looked for and not found. The PostgreSQL group agrees its class: every member's
  `class_agreed()` held, none was held suspected for it, and the leader counted 25,878 held commits against 13
  classic over one run. And no apply waits for `postgres.db` to reach the disk: W36A's trace has at most 0.02
  flushes of its log a transaction.

### The decision

A leader takes PostgreSQL writes (`Actor::takes_pg_writes`, the one rule at both places) unless a wave of them is on
its way. The wave ahead is out of the way once the leader's log has flushed it or, where the group states fates, once
it is committed. Writes that come before that go as one batch, as before. Nothing about what commits a write changed,
so the class promises what it did: a write is answered when a quorum across fates holds it, and an unflushed tail at
the leader is bounded by the log's own limits (`Limits::unstable_entries`, the queues' memory), past which a write is
refused, typed, as a native write is.

```mermaid
flowchart LR
  W["PostgreSQL commit reaches the leader"] --> B{"leader's log flushing?"}
  B -- no --> P["propose, with every write waiting"]
  B -- yes --> F{"group states fates?"}
  F -- "no (persisted)" --> E["wait for the flush's end"] --> P
  F -- "yes (replicated)" --> C{"wave ahead committed?"}
  C -- yes --> P
  C -- no --> H["wait for its held commit"] --> P
```

**Options measured** (one build with a switch, one round, 2 s cells over TCP, a fresh 3-process cluster an arm, load
4.5 to 5.3; transactions a second; `exp1.jsonl` in
`~/.astack/amphora/logging/metrics/w37a_3node_pg_replicated_subms/`):

| replicated class | `tpcb_like` 1 | 8 | 32 | 64 | `simple_update` 1 | 64 |
|---|---|---|---|---|---|---|
| release at the flush's end (before) | 65 | 627 | 2,345 | 4,913 | 64 | 5,004 |
| release at the commit (kept) | 1,834 | 2,386 | 3,738 | 4,536 | 1,973 | 5,523 |
| never wait | 1,452 | 2,395 | 2,802 | 3,243 | 1,984 | 4,172 |

Never waiting loses at 32 and 64 clients: writes that would have shared an append each took their own. The persisted
class keeps its release at the flush's end: released at the commit too, it ran 325, 1,160 and 2,390 at 8, 32 and 64
clients against 370, 1,337 and 2,483. Those are single runs, so they show no more than that nothing argued for
changing it.

**Evidence.**
- `w37a_postgres_writes_commit_one_after_another_while_their_leaders_flush_is_held`: three PostgreSQL members of
  three fates agree their class; with the leader's log flushes held, eight writes, each sent once the one before was
  answered, all commit, each on a held quorum, and every member holds every row once the flushes go on. Red on the
  old rule: the second write is never answered.
- `w37a_postgres_writes_behind_an_uncommitted_one_go_as_one_batch`, in either class: three writes that come while one
  is uncommitted go as one batch after it.
- A paired A/B over TCP, stock PostgreSQL 19 `pgbench -M prepared`, 3 s a cell, arms alternating, a fresh 3-process
  cluster an arm and round, load 2.8 to 6.0 (above §7's bar of 2, so no bench record; `ab-tcp.jsonl`). Medians,
  `tpcb_like` transactions a second (p50 / p99 ms), with the rounds each cell got:

  | clients | persisted | replicated, before | replicated, now |
  |---|---|---|---|
  | 1 | 87 (11.1 / 20.7), 3 | 63 (16.3 / 24.9), 2 | 3,004 (0.25 / 1.19), 3 |
  | 8 | 341 (23.0 / 35.7), 3 | 639 (12.5 / 24.3), 2 | 7,388 (0.89 / 3.02), 3 |
  | 32 | 1,245 (24.7 / 40.9), 3 | 2,468 (12.9 / 24.1), 2 | 8,232 (3.25 / 7.80), 2 |
  | 64 | 2,336 (26.6 / 44.6), 3 | 4,852 (12.9 / 24.5), 2 | 9,091 (6.62 / 12.7), 1 |

  No replicated round of this run reached its later cells: each lost its leader first, past 32,000 to 75,000
  acknowledged transactions at 8,000 to 11,000 a second. "Decision (W38A)" found why, and has the runs that finished.

**SQL is kept off the owner.** `Machine::internal_trees` asked the database for six root pages for each wave proposed,
on connections that wait for a busy database with no deadline: in a sample of a leader whose sessions all hung, the
owner was parked in one, its heartbeats stopped, another member leading (`hang.sample.txt`). The IDs are now read only
where they may move. A full snapshot table ("Decision (W38A)") makes every query that needs a snapshot wait this way;
that it was what parked this one fits, and wasn't shown.

**What is left: the first commits after a quiet spell.** In 5 s at one client (20,011 `simple_update` transactions)
19 took over 3 ms, all in the first 0.64 s, and then 4,211 to 4,462 a second ran with none. A follower that took
nothing for an election timeout drops its promise and halves its reach ("Decision (`W15B`)", H-R8b′), so the writes
after it wait for a flush each time they pass what is promised, until the reach covers a flush's time again (H-R8f).
That bounds what a whole-site power loss can take, and this gate doesn't move it.

### Falsified by

- A fated leader with no uncommitted entry that leaves a PostgreSQL write waiting for its log's flush.
- A persisted group whose writes, coming during its leader's flush, no longer go as one batch.
- A write answered in the replicated class that its surviving members lack after the leader is killed.

## Decision (W38A): a snapshot slot is given back by whoever took it (2026-12-15, CP-T1.8, AC-T1.8.5, AC-NS.2.1)

### What was wrong

W37A's leader was lost under load: an apply was refused `LimboError::Busy`, which fences a replica. A build that names
the refusal and each slot's holder (`diag-try2.n1.log`, in `~/.astack/amphora/logging/metrics/w38a_fix_pg_busy_fence/`)
showed which: `Clock::begin` found all 4,096 snapshot slots taken (`WorkerTable`), by a leak. The leader's taken slots
rose from 0 to 4,096 over 38,862 applies, the oldest still at timestamp 234, while each follower held one.

- The session's lookup for `UPDATE ... SET n = n + x` (`try_stage_replicated_escrow_change`) pinned a snapshot at the
  newest commit, set its `start` back to the transaction's own point, and closed it. A snapshot was closed by its
  timestamp, so once anyone had committed in between, nothing there was the lookup's to close, and its slot stayed
  taken. 3,463 of the slots were these. It is as old as that lookup (`cdd9e27f`, 2026-12-11): W37A's pace only made a
  commit in between common.
- A close by timestamp also took any other reader's slot pinned at the same one. About 90 slots were the owner's own
  row reads, whose slots such a close had freed and which then closed nothing. A reader whose slot is freed under it
  has nothing holding back garbage collection of the versions it reads.

### The decision

- The lookup reads at the snapshot its transaction's capture already holds (`VersionedOverlay::base_snapshot`). It takes
  no slot, so it has none to give back and none to be refused.
- A slot released by its number can't be closed by a timestamp: `WorkerTable::pin_read_snapshot` alone publishes one to
  close by, and `pin_read_snapshot_slot`, whose callers keep the number, doesn't.
- Nothing else about the table changed: not its size, and not what a full one refuses.
- A leader takes no PostgreSQL write while its log waits for room (`Actor::takes_pg_writes`): the writes wait for it, to
  their own deadlines, where each was proposed and refused. Native writes are still refused then.
- `amphora start` ends in an error (status 2) when one of its replicas fences, naming the database, `state` or
  `postgres`, and the cause: it exited 0 and said nothing, as a clean stop does. Told to stop, it still exits 0.
- `/metrics` has every replicated group's series, each under its `db` ("Metrics", above); the PostgreSQL group's were
  missing.

### Evidence

- `closing_a_timestamp_never_takes_a_slot_released_by_its_number`: red on the old table ("its slot was freed under it").
- `a_transaction_behind_the_newest_commit_leaves_no_snapshot_slot_taken`: a transaction standing behind another's commit
  runs one more `n = n + 1` than there are slots. It wasn't run on the old code; the same statements
  through `psql` on a 3-process cluster (`behind.py`) are refused there after 4,094, and so is another session's next
  commit.
- The load that lost the leader, `tpcb_like` at 64 clients, for 20 s (271,942 transactions at 13,607 a second), and
  `simple_update` for 15 s (282,318 at 18,840): no member fenced or exited, and the balances matched on all three
  (`crash-tpcb-final.txt`; `crash-su.txt`, on the build before the log-room rule).
- A member whose log's write the disk refused (a file-size limit, `fence_exit.py`) ended with status 2, `postgres` and
  the failed write named on stderr; told to stop, it ended with 0. Also
  `a_daemon_that_fenced_ends_in_an_error_naming_why_and_a_stopped_one_in_none` and
  `a_postgres_groups_commits_are_scraped_under_its_own_db`. What a failed state machine adds to that text has no test.
- One short round, each class on a fresh 3-process cluster: stock PostgreSQL 19 `pgbench -M prepared`, 2 s a cell, on
  the release binary `c22d179e`, load 4.41 to 5.4. One round at that load shows the size of the change and is no bench record
  (CLAUDE.md section 7); the paired three rounds, with `simple_update`, weren't run. 16 of 16 runs gave a
  rate, 0 of them with clients that aborted; leaders kept, no member ended and balances equal on every
  member in 2 of 2 rounds. Transactions a second (p50 / p99 ms):

| tcp | persisted | replicated | replicated / persisted |
|---|---|---|---|
| tpcb_like 1 | 84 (11.121 / 21.419) | 3,083 (0.241 / 1.221) | 36.5x |
| tpcb_like 32 | 1,238 (24.309 / 54.752) | 11,548 (2.264 / 8.478) | 9.3x |
| tpcb_like 64 | 2,349 (25.387 / 53.36) | 13,763 (4.15 / 11.089) | 5.9x |
| select_only 32 | 188,347 (0.163 / 0.283) | 179,842 (0.168 / 0.301) | 1.0x |

| uds | persisted | replicated | replicated / persisted |
|---|---|---|---|
| tpcb_like 1 | 87 (11.032 / 18.712) | 3,983 (0.192 / 1.18) | 45.8x |
| tpcb_like 32 | 1,208 (25.66 / 38.67) | 14,505 (1.692 / 6.618) | 12.0x |

| shm | persisted | replicated | replicated / persisted |
|---|---|---|---|
| tpcb_like 1 | 92 (10.143 / 17.803) | 2,937 (0.255 / 1.245) | 31.8x |
| tpcb_like 32 | 1,174 (27.12 / 37.809) | 15,727 (1.527 / 7.393) | 13.4x |

- SIGKILL on that binary (`failover.py`): 200 rows acknowledged, the leader killed, another led 0.512 s later with all
  200; 200 more written there; the killed member restarted and caught up, and every member returned
  400. None was lost.

### What is left

- At 64 clients a few still end in "stalled for room in the log": about 9 of 64 over those 20 s, about 22 before
  the leader waited for room (one run each, read from the rate and latency at the end). A write the log refuses
  changed nothing, so the leader could keep it and propose it again; it doesn't yet.
- A full table still refuses the apply, which fences its leader. A leak filled this one; 4,096 snapshots held open at
  once would do the same. The apply should hold a slot of its own.
- A session refused for want of a slot is told 40001, "could not serialize access", which asks it to retry for nothing.
- A REPEATABLE READ transaction that adds to one row while another session commits twice to another row is refused at
  COMMIT ("the database advanced since preparation"), on the binary before this change too (`behind-short.txt`).

### Falsified by

- A leader's taken snapshot slots growing with the transactions it has served rather than with those open.
- A snapshot whose slot is freed by anyone but its holder.
- `amphora start` exiting 0 after one of its replicas fenced, or other than 0 when told to stop.

## Decision (W39A): a planned stop (2026-12-15, CP-T1.8, AC-T1.8.5)

### What was wrong

Three members of the replicated class told to stop together each exited 0. Started again, none led and every query
timed out, past 75 s (REV-MAIN-L134-L136 P1, both trials; the base binary, `red/restart.log`). Each follower had a
promise past its log in its last durable hard state, stated for an election timeout after the last write ("Decision
(`W15B`)"). Opened on it, a member is marked: it may lack what it answered for, so it votes for no one until a leader
shows it where the log ends. With every follower marked, no one can be that leader. hyper-raft has the way out
(`Raft::quiet_held`, core step R-8), and nothing called it.

`/readyz` answered 200 throughout, as it read the daemon's own state and nothing of its groups'.

### The decision

- `ReplicaHandle::settle` quiets the member and answers once it states no promise, durable or out (`held_settled`): its
  disk then holds all it answered for. That takes one write of its log. The answer waits on the owner's step that finds
  the write durable, not on a timer, and is refused `Timeout` at its deadline.
- `Daemon::shutdown` refuses new work, drains, hands off both groups' leads, and then settles both replicas, while the
  relays to its peers still run: a member that opened marked itself needs its leader's word to settle. Each replica
  settles on a thread of its own against one deadline (W45A): the request waits for room in its replica's command queue
  like any call, so asked one after the other, a full `state` queue spent the whole deadline before `postgres` was asked.
  A replica the machine has no thread for settles on the stopping thread before any other is waited for, and several
  share the time left equally (W46C).
  Falsified by `a_replica_with_a_full_queue_leaves_the_other_its_time_to_settle` and
  `a_replica_with_no_thread_settles_before_any_thread_is_waited_for` (`daemon.rs`).
- A stop that can't settle still stops, and says so: `DaemonStopError::Unsettled` names each database and why, and
  `amphora start` ends with status 2. It exited 0 whatever was left.
- `/readyz` answers 503, naming the database, while a replicated one has no leader. A node of a cluster with no majority
  up is alive and not ready.
- A replica's end stops its daemon with no peers too: each replica held has its relay, whose wait for records hears the
  end, and a lone voter's has no one to send to. It ran only where there were peers, so a lone voter's daemon served on
  with its storage gone.

A member stopped with no chance to settle (killed, or its power lost) opens marked as before: that is the class's
stated risk ("What it guarantees").

### Evidence

- `a_group_whose_members_all_settle_before_they_stop_opens_unmarked_and_elects`, and in it the control: unsettled, a
  majority opens marked and no one leads in eight election timeouts.
- `a_replicated_cluster_stopped_together_serves_every_row_once_started_again`: three daemons, both databases.
- `a_lone_voters_daemon_ends_when_either_of_its_replicas_does`, `readyz_refuses_while_a_replicated_database_has_no_leader`.
- The audit's `release_acceptance.py --restart --same-class-only --reopen-seconds 30` on three processes.

### Falsified by

- A group whose members each answered `settle` before they stopped that opens with one marked, or can't elect.
- An `amphora start` told to stop that exits 0 with a promise standing.
- `/readyz` answering 200 on a node whose PostgreSQL or native writes have no leader to take them.

## Decision (W40A): a statement wakes no owner, and a full log refuses no session (2026-12-15, CP-T1.8, AC-T1.8.3, AC-T1.8.5)

Three of eight 64-client `simple_update` soaks of this build hung, where none of four did on `a490fbcf`. The fault was older
than it, and is closed by "Decision (W42A)".

### What was wrong

W39A's binary ran 12,475 `tpcb_like` transactions a second at 64 clients over TCP on three processes of one host, its
leader at 4 of 18 cores. The profile (`profile-base.md` in
`~/.astack/amphora/logging/metrics/w40a_pg_replicated_50k/`) took each wave of commits apart:

- **Each statement woke the owner.** A `ReplicaHandle` rang the owner's bell as it dropped, so that the last one's
  drop finds the channel closed ("Decision (lane constants): the owner's wakes"). A PostgreSQL session clones its
  handle several times a statement, and each clone rang: 90% of the contended mutex time on the leader's session
  shards (861 of 953 samples), and 35,000 to 51,000 owner steps a second for 640 to 954 waves.
- **A wave's check cost the square of its writes.** Each write of a batch was checked against a fresh copy of what
  every entry since its snapshot wrote: 39% of the proposal's time went to copying those and freeing the copies.
- **A full log ended sessions.** The leader's log keeps at most 65,536 entries. Full, it stalls until a compaction frees
  room, for 12 to 113 ms, every few seconds at this pace. "Decision (W38A)" had writes wait that out; a read's
  barrier was still refused, and a client whose statement needed one was cut off: 8 of 64 in 8 s of `simple_update`.

And `amphora serve` took no stop signal. Three of its members in the replicated class, told to stop together, died with
their promises standing and never elected again, the outage "Decision (W39A)" closed for `amphora start`.

### The decision

- **One ring for all a handle's clones** (`ReplicaHandle::_ring`, an `Arc<Ring>`): it rings as the last clone drops, when
  every sender is gone. A session holds its `PgReplica` behind one `Arc` of its own, so a statement counts on no line
  another session writes.
- **A batch keeps one line of what its log's entries and its own earlier writes wrote, by index**, and each write's check
  borrows its run of it (`Actor::check_pg_writes`). What is checked is unchanged.
- **Nothing a PostgreSQL session asks is refused for want of room in the log**: a read's barrier, an OID floor and a write,
  on a leader or a follower, wait in line for it, each to its own deadline (`Actor::receive`, `takes_pg_writes`). The owner
  compacts at once while its log stalls, and its step after that takes them up.
- **`amphora serve` stops as `amphora start` does.** A stop signal (`lifecycle::run_signal_loop`) has it refuse new requests,
  drain those running, hand off its lead and settle (`ReplicaHandle::settle`) while its links to its peers are up. It exits
  2, naming the database, if it did not settle within `deadline_ms`. `SIGHUP` reads its TLS files again, as `reload` does.

### What was measured and not kept

One build each, 2 to 3 s a cell, one round (`prof/`):
- **Never waiting for the wave ahead** (a batch at once, behind those uncommitted): `simple_update` at 64 clients ran 13,158
  transactions a second against 16,986 to 18,619 with one wave at a time, and `tpcb_like` 11,584 against 13,804 to 14,618.
  Smaller appends tripled the followers' CPU. "Decision (W37A)" had found the same, and stands.
- **Sessions on every shard**, not the few `SocketPlacement` picks: no gain in writes, and `select_only` at 32 clients lost 16%.
- **Peer links and their relay on a shard of their own**: no gain shown apart from the changes above.

### What is left

- **The Raft round trip of a loaded wave.** 78 us at one client, 600 to 850 us at 64, over half of a wave's time, with
  no thread busy for it. What it waits on is not established.
- **Two open transactions that change one row.** The second is refused `40001` at its commit, where PostgreSQL has it wait
  for the first at its `UPDATE`: about 0.05% of transactions at 64 clients over 100,000 accounts. It is not the log's room
  that refuses them, and ending it takes row locks held across a block on the leader.
- **The stall itself**, 12 to 113 ms each time the log fills: a compaction begun before the bound would spare it.

### Evidence

- `w40a_a_dropped_handle_wakes_its_owner_only_as_the_last_of_them` and `w40a_calls_of_a_member_whose_log_has_no_room_wait_for_it`:
  the second fills a leader's log to its bound, its database's flushes held, and has a read, an OID floor and a write
  asked of it wait and then be answered.
- Three `amphora serve` members of the replicated class, stopped together and started again, elect: 3 of 3 runs, where
  `a490fbcf` failed both of W39A's (`live/serve_restart.log`).
- One soak each, 64 clients, the host also building (`live/crash-*.txt`, `red/crash-su-base.txt`): `tpcb_like` for 20 s
  answered 262,370 transactions and `simple_update` for 15 s 262,002 and then 254,965, no client cut off, though after
  the first a follower answered nothing for 8 s; `a490fbcf` cut one
  off in 15 s of `simple_update`. Each run refused 0.037% to 0.045% of its transactions `40001`, before and now.
- A paired A/B against `a490fbcf`, stock PostgreSQL 19 `pgbench -M prepared`, 1 s a cell, three rounds, arms alternating, a
  fresh 3-process cluster an arm and round, load 5.0 to 7.9 (above section 7's bar of 2, so no bench record;
  `ab-summary.md`). Balances equal on every member and the leader kept in all six. Median transactions a second:

  | clients | TCP `tpcb_like` | TCP `simple_update` | Unix socket `simple_update` | `--pg-shm` `tpcb_like` | `--pg-shm` `simple_update` |
  |---|---|---|---|---|---|
  | 1 | 2,716 -> 2,339 | 3,512 -> 3,727 | 4,116 -> 4,581 | 3,355 -> 3,735 | 3,847 -> 3,874 |
  | 8 | 7,136 -> 7,995 | 9,002 -> 10,240 | | | |
  | 32 | 10,831 -> 11,886 | 14,732 -> 16,256 | 17,057 -> 19,929 | 15,609 -> 19,601 | 18,416 -> 23,832 |
  | 64 | 12,823 -> 14,089 | 16,695 -> 16,263 | | | |

  Only the shared-memory cells at 32 clients (1.26x and 1.29x) and `simple_update` at 32 over a Unix socket (1.17x) have
  every round of one arm above every round of the other by a tenth. `tpcb_like` at one client over TCP is each
  cluster's first cell, where the first commits after a load are slow ("Decision (W37A)"): 2,120 to 2,911 before, 1,764
  to 2,532 now.

### Falsified by

- A handle's clone whose drop rings the owner's bell (`w40a_a_dropped_handle_wakes_its_owner_only_as_the_last_of_them`).
- A PostgreSQL session told "stalled for room in the log" (`w40a_calls_of_a_member_whose_log_has_no_room_wait_for_it`).
- Three `amphora serve` members of the replicated class, stopped by signal and each exiting 0, that can't elect once started.

## Decision (W42A): a snapshot's stream holds no page while it waits (2026-12-15, CP-T1.8, AC-T1.8.3, AC-T1.8.5)

### What was wrong

A leader that streams its database to a follower could wait for itself for good:

1. The exporter (`amphora-snap-tx`, `Machine::open_snapshot_export`) walked a table's leaves and wrote each row out from
   inside the walk, the leaf's shared latch held. Its output is a channel of one chunk, so it waits there for the member's
   owner thread to take the chunk before.
2. The owner, which alone takes those chunks, was applying a commit to a row of that leaf, and waited for the same latch
   to write it (`Pool::write_direct_hinted`).

Neither moves again, and with the owner go the group's commits, reads and beats. W40A's sample of a hung leader
(`live/hang.2.n2.txt` in `~/.astack/amphora/logging/metrics/w40a_pg_replicated_50k/`) holds both stacks. "Decision (W40A)" had
taken the holder for a parked PostgreSQL session; none can be one: a page's read guard borrows from the call that took it, and
nothing in the engine keeps one.

It takes a snapshot sent while its table is written. A follower is sent one when the leader compacts its log past what the
follower has, and a full log is compacted at once, keeping nothing (`compact_keep`): under 64 clients a healthy follower a few
entries behind installs a whole snapshot that way. `main` runs the same walk, though none of 12 soaks of it hung. Why W40A's
build met it is inferred, not shown: its writers wait out a full log and go on writing beside the snapshot, where `main`
refused them and their clients left.

### The decision

`Versioned::for_each_row_at` reads a page's worth of rows (`VTree::page`), lets go of the leaf and the epoch, and only then
hands the rows on. So whatever takes a snapshot's bytes may be slow, or be the thread that writes the table: a follower's
stream, a backup's base, a group's measure. Each page costs one more descent from the root and a copy of its rows.

### Evidence

- `w42a_a_snapshots_stream_holds_no_page_while_its_output_waits` (`storage/versioned/durable.rs`): an output that takes each
  write only once another thread has committed to every row. Before, seven such commits ended and the eighth waited until
  the test let the output go; now each ends, and the stream's rows are those the snapshot saw.
- `simple_update` at 64 clients on three processes (`live/` in
  `~/.astack/amphora/logging/metrics/w42a_pg_replicated_deadlock_fix/`), each soak until it hung or its runs were done. "Before"
  is this branch without the change:

  | soak | `main` | before | now |
  |---|---|---|---|
  | 5 s a run | 8 of 8 passed | 8 of 8 passed | 8 of 8 passed |
  | 60 s a run | not run | hung in its first | 2 of 2 passed |
  | 20 s a run, one follower at background priority | 2 of 2 passed | hung in its first | 4 of 4 passed |

  In both hung leaders the owner waited in `lock_exclusive_slow` under its apply, and `amphora-snap-tx` in `send` under its
  walk (`live/stuck.py`). Now a snapshot streams beside the 64 writers: one was under way in 21 of 185 samples of a leader
  (`live/exports-fixed.log`). No client was cut off in any run of this branch; `main` cut some off in 2 of its 10. A run that
  ended while it loaded its data is not counted: see "What is left".
- Three `amphora serve` members stopped together and started again elect: 3 of 3. `failover.py` lost no row.
- A paired A/B against `main` at 893ed688, stock PostgreSQL 19 `pgbench -M prepared`, a fresh 3-process cluster an arm and
  round, the arm that goes first alternating, 1 s a cell (`ab2.jsonl`). Load 9.4 to 12.3, above section 7's bar of 2, so no
  bench record. Balances were equal on every member and the leader kept in all five clusters: three of `main`, two of this
  branch, whose third ended as it loaded. Median transactions a second in the replicated class, W40A's gains and this change
  together:

  | clients | TCP `tpcb_like` | TCP `simple_update` | Unix socket `tpcb_like` | Unix socket `simple_update` | `--pg-shm` `tpcb_like` | `--pg-shm` `simple_update` |
  |---|---|---|---|---|---|---|
  | 1 | 1,300 -> 2,065 (1.59x) | 2,196 -> 2,913 (1.33x) | 2,043 -> 2,795 (1.37x) | 2,474 -> 3,272 (1.32x) | 2,021 -> 2,493 (1.23x) | 2,417 -> 3,234 (1.34x) |
  | 8 | 5,669 -> 6,568 (1.16x) | 7,795 -> 8,873 (1.14x) | | | | |
  | 32 | 9,838 -> 10,753 (1.09x) | 12,615 -> 14,793 (1.17x) | 11,903 -> 13,417 (1.13x) | 14,233 -> 17,433 (1.22x) | 11,318 -> 16,839 (1.49x) | 18,100 -> 21,356 (1.18x) |
  | 64 | 11,350 -> 11,582 (1.02x) | 15,021 -> 16,580 (1.10x) | | | | |

  At 32 clients every round of this branch is above every round of `main` in all but the Unix socket `simple_update`, whose
  rounds touch. At 1 and 64 clients the rounds overlap. `select_only` at 32 is unchanged: TCP 160,814 -> 166,867, `--pg-shm`
  2,207,848 -> 2,188,181.

  In the persisted class, three rounds of 2 s cells (`ab-persisted.jsonl`): `tpcb_like` at 1 client 82 -> 86 and at 32
  1,094 -> 1,131; `simple_update` at 32 1,070 -> 1,047, its rounds overlapping (1,052 to 1,115 before, 1,033 to 1,350 now);
  `select_only` at 1 client 29,122 -> 32,349 and at 32 153,074 -> 162,024.
- What the walk costs: `amphora backup` of 500,000 rows took 0.186 CPU seconds, median of seven, against `main`'s 0.214, and
  wrote as many bytes (`live/walkcost.log`).

### What is left

- **A healthy follower is sent the whole database when the log fills**, as a full log is compacted keeping nothing
  (`compact_keep`). It costs a snapshot, no longer the group.
- **No metric counts snapshots.** `ReplicaHandle::snapshot_stats` does, and nothing exports it.
- **A load can lose its leader on a crowded host.** With three clusters on one host each running `pgbench -i`, 8 of 21 loads
  failed on `main` and 1 of 21 here, five and one of them told "outcome unknown across leadership change"
  (`live/loads.log`). Why fewer fail here is not shown.

### Falsified by

- A commit that waits for a snapshot's output to be taken.
- A member whose owner waits for a page's latch while its `amphora-snap-tx` thread waits in `send`.

## Decision (W30A): only a follower that answers for memory measures the reach (2026-12-14, CP-T1.8, AC-T1.8.5; hyper-raft patch 0046)

### What was wrong

With fates stated, `held_taken` queues a leader's own writes, and `held_durable` measured the reach (`ahead`) on
each of them as it became durable. Only a follower that answers for memory states a promise
(`refresh_held_promise`), so a leader's served promise is none, of term zero, and the reach rule read that as
reached: each durable leader write doubled the reach. Seventy of them take it to the log's last index
(18446744073709551614), the value REV-L131-L133 P3 #2 found in W28A's trace. A leader that steps down keeps it, and
its first promise as a follower would reach that far.

### The decision

`held_durable` measures the reach only at a member that answers for memory (`answers_held`), the only member whose
promise serves. Every promise, cover and durable obligation is as before, so nothing about what a held commit
guarantees changes. Verified red-first: `a_leaders_own_writes_never_grow_the_reach_it_would_promise_as_a_follower`
read 18446744073709551614 where it asks 0 on the old rule.

### Falsified by

- A fated leader whose reach grows while it leads (`a_leaders_own_writes_never_grow_the_reach_it_would_promise_as_a_follower`).
- A follower that answers for memory whose reach stops growing where the log reaches its promise
  (`a_period_that_brought_few_entries_never_shrinks_the_reach_while_entries_come`).

## Decision (W44B): direct owner-to-`PeerQueue` dispatch, isolated peer runtime, and vectored peer writes (2026-12-15, CP-T1.8, CP-T1.13)

### What was wrong

`R43B` proved why `pgbench -i -s 1` lost leadership on `fd3be5793` (4/4 successful loads flipped
leadership, 3/10 loads failed with `"outcome unknown across leadership change"`): the daemon
spawned its Raft outgoing relay task (`ReplicaDrainReady`) on shard 0 of the client session
`hyper-rt` runtime, and accepted inbound peer connections (`RECORDS`/`CONTROL`/`PG_RECORDS`/`PG_CONTROL`)
on the same client session runtime. Whenever a long-running PostgreSQL statement (`COPY`,
`ADD PRIMARY KEY`, analytical scan) held client session shards busy, heartbeats and inbound
heartbeat replies stopped moving for 7–8 seconds and leadership flipped. In addition, `to_peer`
wrote each record's 4-byte length prefix and payload in two separate socket writes, doubling
syscalls and splitting length prefixes from payloads under `TCP_NODELAY`.

### The decision

- **Direct owner -> `PeerQueue` dispatch (`OutboundSink` / `PeerRoutesSink`).** Both `amphora start`
  and `amphora serve` attach one shared `serve::PeerRoutesSink` directly onto each replica via
  `ReplicaHandle::attach_outbound`. `Actor::send` and `Actor::enqueue_snapshot_wire_frame` push
  each encoded Raft record straight into its `(peer, Route::{Log, Control})` `PeerQueue` while
  preserving `OutgoingBound`, the `MemoryBudget`'s room ("Decision (W46C)"), shed/unreachable reporting,
  event-driven resend wakes (`ReplicaHandle::owner_bell`, cycle-free `Arc<Bell>`), and `on_ended`
  fence notification (`Weak<DaemonContext>`, including lone voters with no remote peers).
  `Actor::rebound` and `Actor::carry` read exact drained bytes, message counts, busy socket-drain
  intervals, and live queued bytes from `PeerQueue` for `Use::Queues` charging and
  `Window::Carried`. Both the shard-0 relay task in `daemon.rs` and the `amphora-relay` thread in
  `serve.rs` are deleted.
- **Dedicated peer runtime for inbound peer links.** Replicated daemons (`ClusterMode::Replicated`)
  bind `--listen` (`native_serving`) and OS signals on a dedicated single-shard `hyper-rt`
  `peer_runtime`, completely off the client session shards. Authenticated peer links stay on
  `peer_runtime` while authenticated native `Q`/`C` client streams detach via
  `TcpStream::into_parts()` and hand off to client session shards via `submit_to_holder` +
  `TcpStream::from_parts()`. Standalone nodes (`ClusterMode::SingleVoterLocal`) start no
  `peer_runtime`, preserving standalone idle RSS and CPU unchanged.
- **Vectored peer writes (`to_peer`).** `PeerQueue::pop_batch` drains up to `PEER_IOV_RECORDS = 8`
  records (`PEER_IOV_SLOTS = 16`, derived from POSIX.1-2008 `_XOPEN_IOV_MAX`, 2 slices per record:
  4-byte LE length + payload). `Link::write_batch` writes plaintext TCP batches through zero-copy
  stack `IoSlice` `write_all_vectored` (`writev`/`WSASend`, handling partial writes and `EINTR`),
  and coalesces mutual TLS batches into one reused staging buffer before one `write_all` + `flush`.

### Evidence

- **Red -> Green liveness (`crates/amphora/tests/replicated_liveness.rs`):** holding every client
  session shard saturated for 3.5 s (`>= 10` election timeouts) on a 3-node replicated cluster
  failed RED on `fd3be5793` at 205.88 ms (`leader: 1 -> 0`) and passed GREEN 2/2 on `W44B` with
  exact initial leader and term preserved on both `postgres.db` and `state.db` plus zero FD leaks
  under default `ulimit -n 256`.
- **30 consecutive fresh-cluster `pgbench -i -s 1` loads (`replicated` class):** `30/30` loads
  succeeded and `30/30` kept their exact initial leader (`n3 -> n3`, 13.53–16.24 s each, 0 leader
  flips, 0 failures; vs 4/4 leader flips and 3/10 failures on `fd3be5793`).
- **Vectored batch unit proof:** `w44b_vectored_peer_batch_coalesces_lengths_and_payloads_and_handles_partial_writes`
  (`crates/amphora/src/serve.rs`).

### Falsified by

- Any leadership loss or term bump while all client session shards are saturated for `>= 10`
  election timeouts (`w44b_replicated_cluster_keeps_leader_and_term_while_all_session_shards_are_saturated`).
- Any leader flip or `"outcome unknown across leadership change"` failure during repeated
  `pgbench -i -s 1` loads on a healthy 3-node cluster.
- Any increase in standalone idle RSS (`>= 25 MiB` at 1M fds) or idle CPU (`> 0.000%`).

## Decision (W46C): a replica's peer queues share one room (2026-12-15, CP-T1.13, QB.1, QB.2, MB.1)

### What was wrong

Since W44B each `(peer, route)` queue had limits of its own and none bounded their sum. An empty queue takes a record
of any length, so a leader of five queued four copies of an append longer than a quarter of the memory budget's room,
past the bound its own queue had kept. Two counts were off beside it. A batch counted as drained when its sender took
it, so one lost to a failed dial said its peer's link was fast, and the bytes being written were charged to nobody. And
an owner looked at what its queues held before it asked to be rung, so the drain between the two rang no one.

### The decision

- **One count a replica (`serve::PeerRoom`).** A record's bytes are taken from it before its queue has the record and
  given back when its sender is done with it, sent or lost. The process's replicas divide the room by their routes: two
  have half each, which is what bounds a wire record (`wire_room`), so a share holds any one record.
- **Past the share.** A record raft sends again is shed, as past a queue's own bound (QB.2). One it sends once first
  drops those waiting that raft sends again, whichever peer they are for, each such peer reported unreachable; with
  none left to drop it is refused and logged, as at its queue's own hard limit. One longer than the whole room fences
  the replica, as before W44B: no drain would make room for it.
- **Heartbeats and votes keep a place.** A record longer than a control record leaves room for one on every route, so
  that a large append on its way to a slow peer holds back none of them. Alone, a record may take the whole share.
- **Drained is written.** A batch counts toward `Window::Carried` and the outgoing bound once its peer's socket took it.
  Until its sender is done with it, it counts as held: charged to `Use::Queues`, and no room for a beat.
- **Asked, then looked.** An owner asks to be rung before it looks for room, and a queue that drops a record asks for it
  under the lock its sender finishes a batch under. Each batch finished after that rings.

### Falsified by

- Bytes held by a replica's peer queues past its share (`peer_queues_hold_no_more_together_than_the_memory_budgets_room`),
  or a record sent once refused while one raft sends again waits
  (`a_record_sent_once_takes_the_room_of_those_raft_sends_again`).
- A lost batch counted as drained (`records_lost_to_a_failed_dial_never_count_as_drained`).
- A beat still owed, with room for it and no ring to come
  (`an_owner_that_asked_is_rung_as_the_last_batch_is_finished` in `serve.rs`,
  `an_owner_hears_the_drain_behind_its_look_and_is_fenced_past_the_room` in `replicated.rs`).

## Decision (W47C): a session's call waits its turn, and what is held is charged (2026-12-16, CP-T1.8, AC-T1.8.5, QB.1, MB.1, T-QB.1.19; hyper-raft patch 0055)

### What was wrong

- **A PostgreSQL session's call was refused at the first moment the queue had no place** (`53000`, "replicated queue full
  for 4"; REV-MAIN-L146-L148, P2). A thread's call waits in line for a place until its deadline (QB.1, "The calls' line").
  A session's asked once, since it may not block its shard. It took no notice of the line either, so it could take a
  place that a waiting thread was next for. The bound on inputs is low after a long apply, and calls may not take the
  last place: `pgbench -i` failed about once in 50 loads, at the `ALTER TABLE` behind its `COPY`.
- **A sealed write was charged for the operations it has, not for the slots it holds.** `Vec::split_off` leaves the first
  vector its whole allocation: a write of one operation and then 99 on a later snapshot held 199 slots, charged as 100.
- **What a wave's checks remember of the log** (`Checked`) gave its charge back on being forgotten and kept its memory, and
  grew uncharged where the log refused the writes it was read for.
- **Records dropped for one that was then refused** were neither counted nor sent again before the next heartbeat.
- **An apply could take a change of configuration, or a witness a whole batch, with its owner's stop unasked.**

### The decision

**One line, for threads and tasks** (`line.rs`). A caller in line is a thread on its bell or a session's task by its waker.
The first in line alone is woken, and wakes the next as it leaves, whichever either is. `Room::poll_call` is a look of a
task's: it joins the line, or takes the waker it is given now, and then looks at the room. That order, against the room
changing and then the line being looked at, is `Line::room_came`'s, so a wake is not lost.

```mermaid
stateDiagram-v2
  [*] --> Sent: a place, and none in line
  [*] --> Parked: no place, or others in line
  [*] --> Refused: more than one call may ever hold
  Parked --> Parked: woken, still no place
  Parked --> Sent: first in line, and a place
  Parked --> Floor: refused, its CREATE took OIDs
  Parked --> Refused: deadline, or the owner's end
  Parked --> [*]: the client went, the next is woken
  Floor --> Refused: the floor is kept
  Sent --> Answered: the owner's answer
```

| What has to hold | How |
|---|---|
| First come, first served | One line. A write asks for a place past the line only where none waits; a read or an OID floor, which carry next to nothing, first try for a place that is free now, as a thread's do |
| Its own deadline | Each of the owner's ticks wakes the tasks in line whose deadline its clock is past (`Line::overdue`): refused `Full`, naming the bound, with nothing sent |
| A peer's record finds a place | Unchanged: no call takes the last one |
| Its memory is charged | To the sessions' (`Use::Sessions`) while it is in line, and to the queues' once the owner has it |
| No OID is given out twice | The owner keeps the floor of a write it refuses. One refused in line it never saw, so the waiter sends that floor in the write's place, and answers the refusal once it is kept (`Parked::floor_of`) |
| A client that goes | Its turn is dropped with it, and the next is woken |

A wake is never made under the line's lock: a waker may be its task's last holder, whose end drops a turn in that line.

**A vector is charged for what it has allocated** (`readsets.rs`, `Checked::charged`), and `Checked` lets its memory go with
its charge.

**A refusal says what was dropped for it** (`PeerPushOutcome::Full { evicted }`): the peer is named and a beat is owed, as
for a record that was queued.

**The owner's stop is asked between the entries applied and a change right behind them, and by a witness before each entry
but the first** (hyper-raft 0055).

### Evidence

- T-QB.1.19's models, four of them a task's: a place or bounds that come, a task and a thread in either order, a client that
  goes, a deadline and the owner's end; 2.5 million interleavings, none with a wake lost (`crates/line-loom`, 26 of 26).
- `pgbench -i -s 1` on a fresh group of three, over and over: 24 of 24 loaded. `a00fece8` failed its fourth, in the A/B
  below, at `alter table pgbench_branches add primary key` with "replicated queue full for 4" (W47B's tree,
  which it became, failed 3 of 94).

Raw rows, scripts and logs: `~/.astack/amphora/logging/metrics/w47c_audit_l146_r8_skipbcast/`.

### What was measured and not kept

**A promise that reaches further as a group wakes** (R48, 3.3). After a quiet spell a follower's promise grows from below, a
doubling a flush, and while it is shorter than a wave every wave waits for a disk. That was held to be the slow first
0.2 to 0.45 s of a benchmark cell. Each way to shorten it costs availability after several failures at once: a member
that crashes is marked through its promise, and votes for no candidate whose log is short of it unless that term's leader
tells it where its log ended. Groups left waiting on a mark in hyper-raft's schedules with each member its own fate, 300
seeds of each of 7 settings, and the waves that wait in a closed loop of 32 writers, 0.3 ms a turn and 8 ms a flush:

| the promise after a quiet spell | groups left waiting, of 2,100 | waves that wait |
|---|---|---|
| grows from below, as now | 32 | 8 |
| as far as a member may hold unwritten, until measured (R48's `Reach::Unmeasured`) | 108 | not counted |
| twice the last append, until a rate is timed (R48's fallback) | 60 | 5 |
| once the last append, the same | 51 | 7 |
| what one turn of the loop brought, times two writes (a virtual clock; the first row's count is the same with it) | 67 | 2 |

Stated as far as a member may hold from its open too, the group of seed 2 never settled after its 27th crash point.

The last was measured on a server, and changed nothing. Stock PostgreSQL 19 `pgbench -M prepared` over a Unix socket,
`simple_update` at 32 clients, 8 s a cell from idle, alternating with `a00fece8`, load 6 to 8 (above section 7's bar, so no
bench record): p99.9 of 17.8, 22.5, 17.5 and 18.4 ms against 16.6, 22.9 and 16.8, and the same 8 to 10 ms once the first 0.45 s
is left out. So what holds the first 0.45 s is not the reach alone, and is not established; whether the rule raised the
reach there was not traced. It is on the branch `cc/w47c-woken-promise-variant`, as hyper-raft patch 0056.

### Falsified by

- A call of a session refused `Full` before its deadline (`w47c_a_call_with_no_room_waits_its_turn`), sent after one that
  came later (`w47c_tasks_and_threads_stand_in_one_line`), or in the log though refused in line
  (`w47c_a_call_in_line_past_its_deadline_was_never_sent`).
- An OID given out twice after a `CREATE` refused in line (`w47c_a_write_refused_in_line_keeps_its_spent_oid`).
- A vector that holds more than it is charged for (`w47c_a_split_write_is_charged_for_what_it_holds`,
  `w47c_a_waves_memory_of_the_log_is_charged_for_its_slots`).

## Decision (W47B): a log bounded by what it costs, compacted before it is full (2026-12-16, CP-T1.8, AC-T1.8.5, MB.1, QB.1; hyper-raft patches 0053 and 0054)

### What was wrong

hyper-log refuses a write past a count of entries or a number of bytes. The count was a picked 65,536, and a PostgreSQL
transaction is one entry of about 200 bytes, so the log was full at 13 MB, every 2.6 s at 25,000 writes a second. Nothing
watched that bound: `Compaction::due` weighs the log against its last image alone. So a member compacted only once it had
refused a write, with every write waiting: its database flushed, then the log's new start, then the entries that waited,
one after another, 60 to 100 ms a fill ("Decision (W47A)", "What the slowest waited for"). Three more faults met there:

- A stalled leader kept nothing for its followers, so one a few entries behind was sent the whole database.
- What a follower lacks was summed by reading every kept entry on the owner's thread.
- The owner looked for the end of its database's flush only when something else woke it, and two followers of one fill
  sat 7.5 and 8.5 ms after it ended.

A node's shared log had the count's fault the other way: its cache's bytes over 8, so 64 MiB allowed 25 million entries,
whose index would take 1.4 GB that nothing charged.

### What is built

- **The entry limit is what the memory that finds entries holds.** hyper-log keeps 56 bytes to find an entry
  (`hyper_log::ENTRY_INDEX_BYTES`) and hyper-durable 4 to count its length, in rings that double. `retained_entries` gives
  the largest power of two that fits the log's cache budget: 1,048,576 entries in 64 MiB. A member's own log and a node's
  shared one follow it. The ring is charged to `Use::Caches` from the log's open, before the queues' first bounds are read
  of the room it leaves. Each tick adds the longer one it is about to move to, and the charge goes with the owner.
- **A log is due before it is full** (`compacting::Filling`): once the entries or the bytes that come while one compaction
  runs would no longer fit. Their rates decay as the compaction's costs do. A compaction's time, from coming due to its
  start being durable, is bounded by its mean and four deviations (RFC 9002, section 6.2.1); before one was timed, by the
  last database flush and the last log write. Ongaro's rule stays beside it, and a full log still compacts at once.
- **One rule for what is kept, full or not** (`Actor::compact_keep`). The new start is the lesser of what the database has
  flushed and the later of two: the oldest entry a live follower still needs, and the middle of the log's bound. So a
  follower that streams is sent entries, and a slow one never pins the log, as each compaction of a full log frees half of
  it. What a follower lacks is summed from counts held in memory (`Replica::bytes_after`). It is kept, as before, while it
  takes no more than the image that would replace it, or than one wire page where some of it is the follower's own; only
  that last question reads entries, at most a page of them.
- **The end of a database flush wakes the owner** (`DurableAdvanceSubscription::poll_next` with the owner's bell). A due
  compaction asks for one flush, once, only where what is flushed would leave more than half the log, and goes on as it
  ends. Before, each step of a due compaction asked again, so a second flush followed the first.
- A batch holds at most half the entry limit, so one refused for want of room fits after one compaction.

### Alternatives

- The log's bytes over its smallest entry, 5 bytes, as the entry limit: 107 million entries in 512 MiB, whose index would
  take 6.4 GB.
- A fixed share of the bound, such as 90%: early for a slow writer, and late for one that fills the last tenth while a
  compaction runs.
- Sending a lagging follower the database at every full log, as before: a copy in place of the entries it lacks.

### Evidence

- Red with the old rules put back in a build that is not committed: 70,000 small entries stalled the log
  (`w46a_small_entries_never_fill_the_log`), a full log dropped what a follower 100 entries behind lacked
  (`w46a_a_stall_keeps_a_live_followers_tail`), two memory budgets gave one limit
  (`w46a_the_entry_limit_follows_the_memory_budget`), and the end of a flush rang nothing in 120 s
  (`w47b_flush_end_wakes_owner_without_tick`).
- Red with the index charged from the first tick and not from the open: a member that reopened a log of 102 entries had
  nothing charged for them (`w47b_a_reopened_logs_index_is_charged_from_its_open`), and a record as long as the queue's
  bound allowed was refused after that tick, 60 bytes too long
  (`a28_a_record_with_no_room_beside_a_held_call_enters_once_the_call_ended`).
- Three processes of one Mac, the base (`9e14581e`) and this build in turn, three rounds of 8 s cells, two for one client;
  nothing compiling, the load at 7 to 11. Each figure is every round's. Latency leaves out a group's first 0.45 s, whose
  stalls have another cause ("Decision (W47A)"). Records: `~/.astack/amphora/logging/metrics/w47b_bytelog_eventwake_3d000/ab/`.

  | `simple_update` | p99.9, ms | longest, ms | stretches over 20 ms with no commit | transactions a second |
  |---|---|---|---|---|
  | Unix socket, 32 clients, before | 24.5, 28.9, 11.7 | 70.6, 67.9, 59.6 | 8, 6, 3 | 24,438, 26,297, 21,481 |
  | after | 9.8, 8.6, 9.4 | 18.1, 61.5, 20.8 | 0, 1, 0 | 26,646, 27,655, 27,272 |
  | TCP, 64 clients, before | 42.1, 56.2, 37.6 | 60.7, 66.7, 70.1 | 7, 7, 7 | 19,079, 25,165, 24,215 |
  | after | 22.0, 20.7, 20.6 | 37.2, 35.6, 40.6 | 2, 3, 3 | 24,837, 25,992, 26,883 |
  | Unix socket, 1 client, before | 0.54, 0.60 | 21.2, 29.3 | 1, 1 | 5,635, 5,588 |
  | after | 0.67, 0.67 | 6.7, 10.7 | 0, 0 | 5,571, 5,460 |

  No member stalled, and none sent or took a copy of the database. Every compaction was Ongaro's (`image`). The waits of
  20 to 60 ms that are left are not explained, and three rounds are too few to settle throughput.

### What it costs

- Memory: the index of a full log takes 60 MiB, where one of 65,536 entries took 3.75, and 90 for the moment it doubles. A
  small database's log stays short, as Ongaro's rule compacts it first. In the rounds above, whose logs held up to 238,000
  entries, a follower's resident memory after the TCP cell was 296 to 324 MB, where it had been 221 to 249.
- A restart reads every entry the log retains (`Replica::open`), up to 16 times as many. A follower stopped after 5 s of load
  answered again 2.0 s after it was started, where it had been 1.2 s (one restart of each).

### What is left

- The log's 64 MiB of cache, which the limit follows, and its 512 MiB of entries are still picked ("Still picked in the
  replication code").
- A group that was idle still waits for flushes for its first 0.2 to 0.4 s ("Decision (W47A)").
- The bytes counted are those applied: entries on their way to being applied fill the log uncounted until they are, and
  the stall stays as the backstop.

### Falsified by

- A stalled second on a group whose disks keep up with its writes (`amphora_replica_raft_log_stalled_seconds_total`), or a
  copy of the database begun for a follower that lacks less than half the log.
- A log that holds more than half its entry limit after a compaction its database's flush did not hold back
  (`w46a_a_slow_member_never_pins_the_log`).
- A member's index charged less than its ring takes, or anything left charged once it is gone.

## Decision (W47A): a peer's record stops an apply (2026-12-16, CP-T1.8, AC-T1.8.5, QB.1; hyper-raft patches 0050 and 0051)

### What was wrong

In the replicated class a leader counts itself by its disk alone, so of three members a fast commit needs both
followers' answers from memory, and either one's silence holds it. A follower was silent whenever it applied. It applies
only what its own log has flushed, and a flush takes about 10 ms on the Mac measured, so each flush let go of a pile:
about 95 writes at one client and 380 at 32, 40 times a second. The owner applied the pile in one call, on the one
thread that answers the leader, and an append that came meanwhile waited 0.8 to 5 ms for it. A trace of every message and
flush of three members (R47) found 400 of 401 waves slower than 0.5 ms waiting for such a pile, 25% to 56% of all the time
waves spent in `quorum`.

Before the pile, the follower sent one disk answer for each append the flush covered: 129 to 193 messages, 150 to 300 us
of sends, of which a leader takes only the greatest index and commit.

### The decision

- **A record that waits stops an apply.** The owner asks between two entries whether its queue holds a record no caller
  waits on (`Room::records`). If it does, the apply ends there, its readers shown the state as of the last whole entry,
  and the next step begins at once with that record. It is the stop a drive's page makes (`Stop::Page`), so what is left
  needs no new state, no commit write and no wake.
- **An apply always moves.** A step with anything to apply applies one entry at least, however many records wait. A
  record costs a step already, so stopping adds none, and no count or time is picked.
- **A record counts until the owner begins it,** not until it leaves the channel: QB.2's pause and a batch drained ahead
  of it put a taken record behind others, where it still waits. A caller's input never counts: on a busy leader one
  nearly always waits.
- **A stopped walk reads little past what it applied.** A walk reads 64 entries, what the store's batch holds without
  allocating, and then as much again as it has read. Reading all that waits each time would cost a follower with a long
  backlog its whole thread.
- **One flush, one disk answer.** Plain disk answers that stand next to each other for one leader and term leave as one,
  with the greatest index and commit among them. A refusal, a memory answer, an incarnation, a lease or another term is
  never joined, and what is said before a refusal never joins what is said after it: a refusal takes the leader's count
  of a member back.
- **A leader's own entries are not stopped.** Once a leader has applied an entry of its own term, all it has left to
  apply is what its callers wait for, and what comes to it is its followers' answers, for which no one waits. A new
  leader with entries of earlier terms to apply stops as a follower does, so its group hears it through them. Stopped
  too, a leader of 32 clients stopped 2,400 to 8,000 times a second, and its waves' `apply` rose from 189 to 286 us
  over `--pg-shm` (two rounds; `smoke.summary.md`).

The records that wait are bounded by the command queue (QB.1), and the entries a follower holds and has not applied by
its memory budget and its log's limit, as before: past them it refuses appends.

### What is left

- One entry is applied whole, and may be 32 MiB (part 3 of "Decision (lane P9)").
- The pile itself is still there: a follower applies behind its own flush, so its reads can be a flush behind.
- The two stalls the slowest one in a thousand wait in ("What the slowest waited for", below). A compaction begun before the
  log's bound of entries would spare the fill. After an idle spell, what costs is the reach a promise starts again from.

### Evidence

Raw rows, scripts and logs: `~/.astack/amphora/logging/metrics/w47a_quorum_tail_smash/`.

- **Throughput.** Stock PostgreSQL 19 `pgbench -M prepared`, 2 s a cell, eight alternating rounds against `9ac006b1`, a
  fresh 3-process cluster an arm and round, on one Mac (`ab.summary.md`). Nothing compiled, but desktop programs kept the
  load between 6.3 and 10.5, above section 7's bar of 2, so it is no bench record. One of the base's clusters failed to load
  (`pgbench -i` refused with "replicated queue full"), so seven rounds pair. Balances were equal on every member and the
  leader kept in the other 15. Medians, with the paired ratio's 95% interval:

  | cell | transactions a second | paired | client p99, ms | waves over 1 ms a second | `quorum` p99, us |
  |---|---|---|---|---|---|
  | TCP `simple_update`, 1 client | 3,732 -> 4,086 | x1.07 (0.99 to 1.10) | 1.00 -> 0.48 | 13.3 -> 7.6 | 760 -> 187 |
  | TCP `simple_update`, 32 | 17,368 -> 21,670 | x1.25 (1.22 to 1.29) | 5.7 -> 4.2 | 91.9 -> 1.7 | 3,226 -> 348 |
  | TCP `simple_update`, 64 | 19,556 -> 24,292 | x1.25 (1.21 to 1.34) | 9.4 -> 7.1 | 87.0 -> 1.9 | 3,638 -> 479 |
  | Unix socket `simple_update`, 32 | 21,826 -> 26,866 | x1.23 (1.19 to 1.29) | 5.9 -> 4.1 | 90.1 -> 1.5 | 3,465 -> 249 |
  | `--pg-shm` `simple_update`, 32 | 24,782 -> 32,262 | x1.31 (1.28 to 1.35) | 6.3 -> 3.9 | 89.2 -> 3.1 | 3,968 -> 437 |
  | TCP `tpcb_like`, 32 | 13,462 -> 15,817 | x1.17 (1.16 to 1.18) | 6.4 -> 5.6 | 88.4 -> 2.7 | 3,291 -> 431 |

  A `quorum` p99 is read off the histogram's buckets, which double, so it is good to a factor of two.
- **What it costs.** A follower spends more CPU a transaction at 32 and 64 clients: x1.11 over TCP and the Unix socket, x1.10
  at 64, x1.16 for `tpcb_like`, x1.03 over `--pg-shm`; x0.98 at one client. Waves are faster, so each carries fewer writes (6.2
  to 5.3 over TCP), and a wave costs a follower no more than it did. The leader spends x0.92 to x0.99, and the three members
  together no more than before.
- **The slowest one in a thousand got slower** where the rate rose: 14.2 to 30.8 ms over the Unix socket, 12.1 to 26.1 ms
  over `--pg-shm`, 15.2 to 20.3 ms over TCP at 32 clients. `quorum`'s p99.9 fell all the same, from 7.1 ms to 0.5 ms over the
  Unix socket. What they wait in is two stalls that hold every client at once, the last item's.
- **The trace** (R47's, every message and flush of three members, `tracer.head.txt`): each flush sent one disk answer, where
  it sent 129 to 193. A follower answered an append in 123 us at p99 and 218 us at p99.9. Three or four a second, of 4,300,
  still waited longer than 0.3 ms, the longest 28 ms; both followers had them.
- **What the slowest waited for** (`~/.astack/amphora/logging/metrics/w47a_finish/final/`: the same tracer, with the time of
  each `pgbench` transaction, on this tree's server; Unix socket, 32 clients; nothing compiling, the load near 6). In a 3 s
  cell the slowest one in a thousand, 70 transactions of 32.9 ms and more, all ran through one of two stalls. In an 8 s cell
  188 of 190 did, of 24.7 ms and more.
  - **A group that was idle, for its first 0.2 to 0.4 s** (38 of the 70, 113 of the 190). A follower answers from memory only
    as far as a promise its disk already holds (R-8). An idle spell drops the promise and halves its reach, and the reach
    grows a flush at a time, so the first waves each waited for flushes, 6 to 26 ms. With a light load already running, the
    same cell of 2 s had a p99.9 of 11.5, 23.5 and 10.3 ms, against 41.8, 45.3 and 43.7 ms from idle (three alternating
    rounds).
  - **The raft log's fill** (32 of the 70, 75 of the 190), at each 65,536 entries, so every 2.6 s at this rate. No
    transaction ended for 44 to 56 ms at a stretch, 60 to 100 ms a fill. `Compaction::due` weighs the log's bytes against its
    image's and never its entries against their bound, and 65,536 entries of this load are 13 MB, so a member compacts only
    once it has refused a write for room. It then flushes its database, the log's new start and the entries that waited, one
    after another. "Decision (W47B)" ends this. Each member's log fills by its own start, so one fill can stop the group more than once. By the
    transactions each run counted, it filled during the Unix socket's cell above in 8 of this tree's 8 rounds and in 1 of the
    base's 7, which had written less by then.

### Falsified by

- An append answered after the second entry of an apply it came into
  (`w47a_a_record_is_answered_inside_a_long_apply`), or a step with entries to apply that applies none
  (`w47a_an_apply_always_moves`, in hyper-durable).
- A stopped apply that answers, orders or keeps anything otherwise than one that ran through, or a reader shown part of an
  entry (`w47a_a_stopped_batch_is_the_same_batch`; `w47a_an_interrupted_apply_is_the_same_apply`, in hyper-durable).
- A record that waits and is not counted, or one counted that is gone (`w47a_a_record_that_waits_is_counted_until_it_is_begun`,
  in `crates/line-loom`).
- A refusal, a memory answer, an incarnation or an answer of another term joined or lost
  (`w47a_a_flush_sends_one_disk_answer`, in hyper-durable).

## Decision (W46B): a session seals its write, and the floor asks when its answer can change (2026-12-15, CP-T1.8, AC-T1.8.3, AC-T1.8.5)

### What was wrong

A PostgreSQL leader puts one wave of commits out at a time ("Decision (W37A)"), so what its owner does between hearing
that a wave committed and sending the next is added to every commit. A profile of the owner on W40A's trial build (616
samples, 64 clients, `simple_update`) had it:

- **plan the application floor's SQL, 8.6% of its time.** The floor's keeper looked again whenever the applied index
  moved, and stops for good only once joins are tracked, which needs a bound application. No PostgreSQL daemon binds
  one, so each wave planned look-ups in tables that don't exist;
- **propose the next wave, 12.2%.** It copied and encoded each write, decoded it twice, freed its session's overlay, and
  read and decoded again what the log's entries wrote since the writes' snapshots.

And nothing said where a wave's own time went: W40A patched a build to learn it.

### The decision

- **A wave's parts are timed** (`amphora_replica_wave_seconds{part}`, "Metrics").
- **The floor's keeper looks when its answer can change.** `Machine::changes` counts every applied entry and image but an
  entry of plain row writes: one whose operations only put or take away rows, of no bookkeeping or floor table and
  not of the schema's. The keeper compares that count. The end of a floor session and a newly bound application have
  it look at once, as before, and after a look that failed it looks again when the next entry is applied.
- **The session seals its write** (`replication::Sealed`, made in `ReplicaHandle::propose_pg_prepared_async`): the log entry,
  built once from the operations in hand, and what that entry says. Its overlay is dropped there too. The owner checks the
  second and logs the first; `Sealed::place` writes the entry's 8-byte time and 16-byte base in place, and nothing else
  changes either. The command queue is charged the entry's capacity and the decoded write. A write made over another image
  than the group's is refused `40001` alone, where its apply would fence every member.
- **A leader keeps what it proposed** (`Checked::wrote`): what each entry of its log wrote, back to the oldest snapshot of
  the last wave, charged to `Use::Caches`. A wave it proposed moves in as it goes, so only other entries are read, each
  once. Where the budget has no room it is let go, and read again when a check needs it.
- **One path for every wave** (`Actor::propose_wave`): the writes stay in line until they are placed, and one that the room of
  a batch leaves behind keeps its verdict while the line, the log's end and the term stand (`Actor::check_pg_writes`). A
  wave of one takes it too, and a follower forwards a write as its session sealed it.

### What was measured and not kept

**The next wave checked while the last is out, and sent before the last is applied.** Built on the above, with the one-wave
rule kept, and correct in every test. The waves got smaller, as "Decision (W18A)" and "Decision (W40A)" had found of other
ways to wait less, and transactions hardly moved. Medians of the rounds below, against the build without it:

| cell | writes a wave | waves | transactions a second | p (Mann-Whitney) |
|---|---|---|---|---|
| TCP `simple_update`, 1 client | 1.0 -> 1.0 | | 3,656 -> 3,520 | 0.23 |
| TCP `simple_update`, 32 | 6.1 -> 5.0 | +23% | 16,405 -> 16,898 | 0.58 |
| TCP `simple_update`, 64 | 11.1 -> 7.9 | +41% | 18,160 -> 18,582 | 0.69 |
| Unix socket `simple_update`, 32 | 7.6 -> 5.4 | +45% | 19,184 -> 19,934 | 0.58 |
| `--pg-shm` `simple_update`, 32 | 11.3 -> 7.6 | +55% | 21,189 -> 21,757 | 0.69 |
| TCP `tpcb_like`, 32 | 5.9 -> 5.1 | +28% | 11,417 -> 12,895 | 0.13 |

The bar was 1.15 times at 64 clients and 1.3 over `--pg-shm`. Its patch is `step2-final.patch` in the directory below. A
commit notice that rides on the next append (`skip_bcast_commit`) was to be built on it, and was not tried.

### Evidence

Raw rows, scripts and logs: `~/.astack/amphora/logging/metrics/w46b_raft_wave_overlap/`.

- **No throughput gain is shown.** Stock PostgreSQL 19 `pgbench -M prepared`, 2 s a cell, six rounds, every order of the three
  arms once, a fresh 3-process cluster an arm and round, on one Mac (`ab3.summary.md`). Balances were equal on every
  member and the leader kept in all 18. Another project's compiler ran on the host during part of it (load 5.8 to 12.3,
  above section 7's bar of 2, so no bench record). Median transactions a second, `3ee7669e` -> this:

  | clients | TCP `select_only` | TCP `simple_update` | Unix socket `simple_update` | `--pg-shm` `simple_update` | TCP `tpcb_like` |
  |---|---|---|---|---|---|
  | 1 | | 3,700 -> 3,656 | | | |
  | 32 | 177,873 -> 166,903 | 16,162 -> 16,405 | 18,730 -> 19,184 | 21,955 -> 21,189 | 11,603 -> 11,417 |
  | 64 | | 17,949 -> 18,160 | | | |

  No cell differs at p < 0.2. `select_only`, whose path this doesn't touch, read 176,593 in the third arm, which holds this
  change too. Refused `40001`: 0.028% of the writes before, 0.024% now.
- **Where a wave's time goes**: the mean of each part in microseconds, the bound of the bucket that holds the p99 of
  `quorum`, and how much of its time is in its slowest 1%:

  | cell | `line` | `quorum` | `apply` | p99 of `quorum`, at most | `quorum`'s time in its slowest 1% |
  |---|---|---|---|---|---|
  | TCP `simple_update`, 1 client | 11 | 86 | 20 | 1 ms | 29% |
  | TCP `simple_update`, 32 | 394 | 250 | 90 | 4 ms | 18% |
  | TCP `simple_update`, 64 | 652 | 383 | 150 | 8 ms | 17% |
  | `--pg-shm` `simple_update`, 32 | 666 | 354 | 167 | 8 ms | 21% |
  | TCP `tpcb_like`, 32 | 516 | 312 | 115 | 4 ms | 17% |

  **The slow waves are slow in `quorum`**: at one client half of them take at most 62.5 us and one in a hundred more than
  500 us; at 64, half take at most 250 us and one in a hundred more than 4 ms. `line` is mostly the wave ahead seen from
  the one behind it. `apply` stays short: its p99 is at most 125 us at one client and 1 ms at 64. What holds a quorum
  back for milliseconds is not established; the next work is there.

### Falsified by

- A leader of a PostgreSQL group that asks its database SQL for a wave of plain writes
  (`w46b_a_wave_asks_its_database_no_sql`), or encodes or decodes a delta to propose one
  (`w46b_the_owner_encodes_and_decodes_no_write`).
- A sealed write whose entry decodes to anything else than what it was checked as
  (`w46b_a_sealed_write_says_what_its_entry_says`).
- A write checked as it comes and judged otherwise than with the whole line at once
  (`w46b_a_staged_wave_is_the_wave_checked_at_once`).
- A floor that stays unproven, or a raise that waits, because its keeper wasn't told of a change
  (`every_falsifier_of_the_floor_holds_under_a_nemesis`).

## Decision (W48A-1): `MemberOpen` and Shared Multi-Group `postgres-raft.log` (2026-12-16, CP-T1.8, R48 §4.4)

### Decision

`database::replicated::start_postgres` now accepts `MemberOpen<'_>` directly instead of restricting PostgreSQL replicas to `ReplicaOpen<'_>` (`RaftLog::Own`). `PgRuntime::open_replicated` opens `<data_dir>/postgres-raft.log` through `SharedPgLog::open` (`database/replicated.rs`) and claims the `postgres` control database as `GroupId(1)` (`CONTROL_GROUP_ID`) via `RaftLog::Shared`, storing the owning `SharedPgLog` inside `PgDatabases` (dropped last, after all hosted `PgDatabase` / `ReplicaHandle` instances release their group handles) so subsequent databases (`GroupId(2+)`) open on the exact same WAL with zero second flush.

- **Block-derived multi-group capacity (no picked constants):** `hyper-log` places its two alternating persist records at offsets `0` and `persist_slot = align_up(persist_len(max_groups), block_size)`, where `persist_len(g) = PERSIST_HEADER_LEN + 4 + g * PERSIST_GROUP_LEN` (`48 + 97 * g` unsealed). `single_block_group_capacity(block)` derives `max_groups = (block - persist_len(0)) / PERSIST_GROUP_LEN` directly from `hyper_log::format` (`41` on 4 KiB blocks, `168` on 16 KiB blocks). Because `persist_len(1) = 145 <= persist_len(max_groups) <= block_size`, the second persist slot remains at exact offset `block_size`, so existing 1-group `Own` `postgres-raft.log` files reopen in place with zero migration copy.
- **Identical single-database WAL settings:** `SharedPgLog` shares `pg_raft_log_config(max_groups)` with `open_own_log` (`segment_bytes = 64 MiB`, `max_segments = 16`, `group_bytes = 512 MiB`, `group_cache = log_memory()`, `waits = Waits::Never`, `queue_submissions = 16.max(max_groups)`), avoiding `SharedLogConfig`'s `Waits::Measured` defaults so single-database latency, throughput, and flushes/sec remain unchanged.
- **Fail-closed storage validation & E2 cleanup:** `validate_replicated_storage` still runs before acquiring locks or opening `SharedPgLog`, refusing standalone versioned directories, dangling symlinks, unreadable directories, and populated legacy Store files. If `start_postgres` fails after `SharedPgLog::open` freshly created `postgres-raft.log`, `SharedPgLog::cleanup_if_created` removes the newly created file when no versioned directory was made, preserving E2 and folder cleanliness.

### Falsified by

- Reopening an existing 1-group `Own` `postgres-raft.log` as a shared multi-group log failing to recover Group 1 rows, commit new Group 1 writes, open/commit Group 2 on the same log, or survive a second reopen (`w48a_a_one_group_log_reopens_holding_more`).
- `PgRuntime::open_replicated` adopting a standalone database directory or creating `postgres-raft.log` on a refused open (`a_replicated_group_refuses_a_standalone_database_and_leaves_its_folder_as_it_was`).
- Any statistically significant single-database throughput, flush-rate, or RSS regression versus `prev-main-release/amphora`.

## Decision (W48A-2): Multiplexed Shared Peer Links, Node-Wide `PeerRoom`, & Non-Blocking Group Inbox Receiving (2026-12-16, CP-T1.13, QB.1, QB.2, MB.1, R48 §4.5)

### What was wrong

1. **Per-group peer thread and socket growth:** `daemon.rs` previously spawned `2 * remote_peers` sender threads and sockets for every Raft group (`RECORDS`/`CONTROL` for `state.db`, `PG_RECORDS`/`PG_CONTROL` for `postgres.db`), scaling linearly to `1,024` sender threads and `2,048` sockets per node at 256 groups.
2. **`1 / replica_count` room starvation (`R48 §2, §4.5`):** W46C's `PeerRoutesSink::share` divided the node's outbound `Use::Queues` room by `replica_count`. Because `wire_room` bounds a single wire record at `room / 2`, from the 3rd replica onward (`state.db` + `postgres.db` + 1 user database) `room / 3 < room / 2`, causing wire-legal records to be shed/refused even when all other groups were idle.
3. **Bulk snapshots sharing the append link:** `MsgSnapshot` and streaming `snap_wire` `Start`/`Data` frames rode on `Route::Log` behind and ahead of normal log appends.
4. **Blocking multiplexed receive hazard:** `daemon.rs::run_peer_records_loop` awaited `replica.queue_record(...)` on `Room::poll_record`. Over a shared link, one paused or full group would stall the reader task for every other group sharing that connection.

### The decision

- **Three multiplexed wire kinds + `Route::Snapshot` (`crates/api/src/replication.rs`, `crates/amphora/src/serve.rs`, `crates/amphora/src/database/replicated.rs`):**
  - Appended `Route::Snapshot` to `amphora_api::replication::Route` so `MsgSnapshot` and streaming `snap_wire` `Start`/`Data` chunks travel on their own link (`Ack`/`Abort` stay on `Route::Control`).
  - Added `MUX_RECORDS = b'M'` (`Route::Log`), `MUX_CONTROL = b'N'` (`Route::Control`), and `MUX_SNAPSHOT = b'S'` (`Route::Snapshot`), authenticated identically via mTLS + `HMAC-SHA256(secret, nonce || kind)` + 8-byte LE sender `node_id`.
  - Multiplexed frame layout: `u32` big-endian payload length (`8 + record.len()`) + `u64` big-endian `group_id` (`GroupId(0)` = `state.db`, `GroupId(1)` = `postgres`, `GroupId(2+)` = dynamic databases/ranges) + raw Raft record bytes. Each frame still uses two `IoSlice`s (12-byte stack header + payload), preserving zero-allocation stack `writev`/`WSASend` coalescing of up to `PEER_IOV_RECORDS = 8` frames across multiple groups in one syscall.
  - Legacy `RECORDS` (`b'R'`), `CONTROL` (`b'H'`), `PG_RECORDS` (`b'P'`), and `PG_CONTROL` (`b'G'`) remain accepted on receive for rolling-upgrade compatibility.
- **Constant sender threads & dynamic group hub (`serve::MuxPeerHub`, `serve::PeerLink`):**
  - Both `amphora start` and `amphora serve` own ONE `MuxPeerHub` running a constant `3 * remote_peers` sender threads (`6` threads and `12` sockets for a 3-node cluster at any group count).
  - `MuxPeerHub::register_group(group_id, replica, on_ended) -> Arc<dyn OutboundSink>` and `MuxPeerHub::unregister_group(group_id)` attach and detach groups on the live links with zero new threads or sockets. `MuxGroupSink::on_ended` unregisters only its own group and never closes shared links.
  - `PeerLink::pop_batch` drains waiting groups in fair round-robin `turn` order (taking 1 record per turn when multiple groups contend so a busy group cannot starve a quiet one, or draining up to `PEER_IOV_RECORDS` when a single group is active so single-database coalescing pays zero extra overhead). `MuxBatch` carries per-group `GroupRoom` handles so `finish_batch` returns bytes cleanly even if a group unregisters mid-send.
- **Node-wide `PeerRoom` with single-record guarantee:**
  - Removed the `1 / replica_count` division. All groups share ONE node-wide `PeerRoom` paired with per-group `GroupRoom` accounting (`node` + `group` atomics updated in lockstep).
  - Normal admission enforces the node-wide `PeerRoom` bound (preserving `CONTROL_RECORD_BYTES * link_count` headroom for heartbeats/votes). Whenever a group currently holds no bytes (or only `<= control_reserve` bytes) and `group_held + len <= room`, it is always guaranteed admission for one record of any wire-legal size regardless of group count (`8`, `32`, or `256` groups).
- **Non-blocking multiplexed receive (`ReplicaHandle::try_queue_mux_record`, `daemon::run_mux_peer_loop`):**
  - Inbound mux links buffer reads in a `TLS_RECORD_CHUNK` (`16 KiB`, RFC 8446 §5.1) `MuxStreamReader`, read the 12-byte BE header, and never block waiting on any group's inbox.
  - Unknown or closed group IDs are discarded cleanly using the staging buffer without closing the shared peer link.
  - Inbound records are stored in a bounded per-group `Control::mux_inbox` accounted under `Room::record_place` (every entry holds a `Reservation`; `Actor::run_loop` alternates 1:1 between `mux_inbox` and `receiver` with a lock-free `mux_len` fast path, and `Input::Receive` uses `response: Option<Response<()>>` to eliminate per-record `sync_channel` allocations).
  - When a group's inbox is full: sheddable records (`MsgAppend`, `MsgAppendResponse`, non-lease heartbeats, `snap_wire` `Start`/`Data`, classified in O(1) via wire bytes derived once from `hyper_raft::wire::Record::encode` and `snap_wire::encode`) are dropped immediately (`MuxIntake::Shed`, incremented on `peer_records_shed`) because Raft resends them; non-sheddable sent-once RPCs (`MsgPropose`, votes, `MsgReadIndex`, `MsgReadIndexResp`, lease heartbeats, `MsgTimeoutNow`, `snap_wire` `Ack`/`Abort`) evict older sheddable records from that group's inbox in place (`MuxIntake::Queued { evicted }`) without stalling other groups.
  - On `MUX_RECORDS` or `MUX_SNAPSHOT` disconnect (ABA-guarded by `conn_id`), `MuxPeerHub::peer_disconnected_all(from)` notifies every currently registered group.

### Falsified by

- Holding one group's owner paused with a full inbox stalling another group's commits over the same shared multiplexed link (`daemon::control_tests::w48a_a_stuck_group_never_holds_anothers_records`).
- Any wire-legal record refused when 8 groups share ONE node-wide `PeerRoom` (`serve::tests::w48a_a_record_of_any_size_fits_whatever_the_group_count`).
- Bulk snapshot traffic on `Route::Snapshot` blocking appends or heartbeats (`serve::tests::w48a_2_snapshot_link_never_blocks_appends`).
- Dynamic `register_group` / `unregister_group` spawning new sender threads, unknown/unregistered groups tearing down the shared mux link, or legacy `R`/`H`/`P`/`G` peer frames failing on receive (`daemon::control_tests::w48a_2_mux_dynamic_register_and_legacy_receive_compat`).
- Sheddable records blocking or non-sheddable sent-once RPCs failing to evict sheddable records on a full group inbox (`database::replicated::tests::w48a_2_mux_inbox_sheds_sheddable_and_evicts_for_sent_once_and_routes_snapshot`).

## Decision (W48A-3): Multi-Group `SharedPgLog` Caps, Per-Group Damage Quarantine, & Dynamic `GroupHost` Lifecycle (2026-12-16, CP-T1.8, CP-T1.13, R48 §4.2–4.4)

### Decision

- **Derived multi-group `SharedPgLog` sizing (`database/replicated.rs::pg_raft_log_config`, closing `REV-MAIN-L149-L151` P3 #6):**
  - Single-group logs (`max_groups == 1`) keep exact `segment_bytes = 64 MiB`, `max_segments = 16`, `group_bytes = 512 MiB`, `group_cache = log_memory()`, `group_entries = retained_entries(log_memory())`.
  - Multi-group `SharedPgLog` (`max_groups > 1`, `41` on 4 KiB blocks / `168` on 16 KiB blocks) derives `max_segments = 16.max(ceil(max_groups * MESSAGE_BYTES / segment_bytes) + 1)` (lazy segment allocation; existing 1-group logs reopen in place unchanged), `group_bytes = ((max_segments - 1) * segment_bytes) / max_groups >= MESSAGE_BYTES` (guaranteeing `max_groups * group_bytes <= ring_usable` so per-group compaction triggers before ring saturation), `group_cache = log_memory() / max_groups`, and `group_entries = retained_entries(group_cache)` (bounding total multi-group cache + index RAM to `<= 2 * log_memory()`).
- **Per-group WAL damage quarantine & group removal (`SharedPgLog::open`, `SharedPgLog::remove_group`):**
  - `SharedPgLog::open` fails closed on acknowledged WAL damage ONLY for `CONTROL_GROUP_ID` (`GroupId(1)`, `postgres`). Any damaged non-control group (`GroupId(2+)`) is quarantined in `SharedPgLog::damaged_groups` so `postgres` and all healthy databases remain online while ONLY the damaged database refuses `57P03`.
  - `SharedPgLog::remove_group(group)` submits a durable `hyper_log::Update { remove: true, .. }` after `GroupHost` closes the group replica and joins its owner thread (`start_postgres_joined`), reclaiming its WAL metadata slot cleanly.
- **Event-driven replica change & live-voter hooks (`ReplicaHandle::set_on_change`, `ReplicaHandle::live_voters`):**
  - `Actor::refresh()` (every PG commit/apply and snapshot install), `Actor::publish_status()` (every leader/term/fence/live-voter transition), and `Input::PeerDisconnected` ring `GroupHost`'s wake bell outside locks (`ZERO` polling loops).
  - `Daemon::shutdown()` transfers leadership and settles `state`, `postgres`, and all open user database replicas (labeled with bounded `"other"` per `R48 §8` #4) before stopping `GroupHost` and `MuxPeerHub`.

### Falsified by

- Multi-group `group_bytes * max_groups > ring_usable` or `group_cache * max_groups > log_memory()` (`database::replicated::tests::w48a_3_shared_pg_log_multi_group_caps_and_remove_group`).
- A dropped database leaving files under `<data_dir>/pg/<group_id>/` or an active group entry in `postgres-raft.log` on live or rejoined followers (`w48a_a_dropped_database_leaves_no_file_or_log_group`).
- Any non-control group failure fencing the daemon or interrupting `postgres` or sibling user databases (`w48a_one_database_lost_leaves_the_rest`).

## Decision (W48A-4): Zero-RPC Leader Spreading, Non-Blocking Targeted Hand-Over, & Flap-Free Live-Voter Tracking (2026-12-16, CP-T1.8, CP-T1.13, AC-PG.1.3, R48 §4.6–4.7)

### Decision

- **Pure count-based leader placement (`placement/shard_manager.rs`, `postgres/catalog.rs`):** `Capacity::unit_counts()` provides exact `1`-to-`1` ppm-to-count shares (`ppm(k, PPM) == k`) with zero picked constants. `choose_initial_lead` and `rebalance_database_leaders` account for control group `postgres` (`GroupId(1)`) pinned at its live leader, reassign dead `row.lead` entries to least-loaded live voters, and run `placement::shard_manager::rebalance` to spread 1..N databases evenly (`2/2/2` at 6 DBs, `3/3/2` at 8 DBs) with zero overshoot or oscillation.
- **Non-blocking targeted hand-over & seamless mid-transfer PG writes (`database/replicated.rs`, `postgres/host.rs`):**
  - `ReplicaHandle::try_transfer_leader(to, until)` enqueues `Input::Transfer { to, until, response: None }` non-blockingly via `Room::place` only when this node leads the group and `to` is a live voter; `hyper-raft` drives catch-up appends and `MsgTimeoutNow` with zero new wire RPCs.
  - `Actor::settle_transfer` increments `transfer_completed` and rings `on_change` if a started transfer times out while still leader (so slow snapshot catch-ups can retry without per-step spam; pure `reconcile` suppresses duplicates within `(group, term, target)`).
  - `Actor::puts_pg_writes` defers PostgreSQL proposals in `waiting` while `lead_transferee().is_some()` so writes arriving during a hand-over forward seamlessly to the newly elected leader instead of failing with `Dropped::Transferring`.
- **Quorum-check-stable `live_voters` (`database/replicated.rs`):** `Actor::compute_live_voters` retains voters heard within Raft's derived `election_tick + quorum_patience` window across periodic `MsgCheckQuorum` `recent_active` resets while immediately dropping peers on `Input::PeerDisconnected` or `Verdict::Suspected`. Control-group rebalancing gates on `live_voters.len() >= quorum` so fresh elections never trigger spurious all-to-self catalog writes.

### Falsified by

- Any oscillation, dead-leader retention, or uneven spread (`max - min > 1`) in `postgres::catalog::tests::w48a_4_rebalance_*`.
- Duplicate `TransferLeader` emission within one `(group, term, target)` or transfer to an offline voter (`postgres::host::tests::w48a_4_reconcile_emits_transfer_leader_only_for_live_target_once_per_term`).
- Live 3-node multi-database clusters failing `[2, 2, 2]` leader convergence, per-DB Simple/Extended `pg_is_in_recovery()`, PG 19 `libpq target_session_attrs=read-write` leader routing, direct follower write forwarding, or failure/rejoin rebalancing with zero lost rows (`tests/w48a_pg_databases.rs::w48a_4_*`).

## Decision (W48A-5): Catalog-Gated `on_change` Wakeups, `SharedPgLogStats`, & 1/2/4/8-Database Multi-Raft Scaling Proof (2026-12-16, CP-T1.8, CP-T1.13, R48 §4.7)

### Decision

- **Catalog-gated `on_change` wakeups (`replication.rs`, `database/replicated.rs`, `postgres/host.rs`):** `Machine` tracks `__amphora_pg_databases`'s root tree (`pg_databases_trees`) alongside `internal_trees`/`floor_trees` so `Machine::changes()` stays constant across plain user-table row writes while bumping on every `__amphora_pg_databases` write, DDL/schema change, snapshot install, or seed. `Control::catalog_changes` (`ReplicaHandle::catalog_changes()`) publishes `Machine::changes()` wait-free, `Actor::refresh()` rings `on_change` only on first apply (`0 -> >=1`) or `catalog_changes` movement (while `publish_status`/`settle_transfer` continue ringing on leader/term/fence/live-voter/transfer transitions), and `HostRunner::reload_control_catalog()` skips SQL catalog reads when `catalog_changes()` is unchanged. This eliminated the `amphora.pg-host` SQL reload / `collect_if_idle -> sweep_sealed_undo` lock contention storm that capped 2-DB UDS `simple_update` at `24.5k` (`1.06×`), lifting ONE 3-node cluster to **`41.9k` at 2 DBs (`1.51×`)**, **`53.0k` at 4 DBs (`1.91×`)**, and **`48.1k` at 8 DBs** (`30/30` exact balance conservation, `0.0s` stalled, `0` peer records shed).
- **Direct shared-WAL flush observability (`SharedPgLog::stats`, `Daemon::pg_shared_log_stats`):** Exposes `hyper_log::LogStats` (`flushes`, `frames`, `durable_writes`, `durable_fallbacks`, `flushed_confirmations`, `barrier_confirmations`) on the node-shared `postgres-raft.log` with zero new unapproved Prometheus metric names (`CLAUDE.md §10`), proving per-node physical WAL flush rate stays flat from 1 to 8 concurrently written databases while commits-per-flush rises cleanly (`w48a_flushes_do_not_grow_with_databases`).
- **3-Host Projection (modeled, `R48 §4.7` & `§5.8`):** Single-Mac 4-DB UDS `simple_update` (`53.0k` median, `53.9k` max) hits the modeled `~54k` 18-core single-host CPU ceiling; spreading the 3 nodes across 3 dedicated 18-core hosts removes co-located node/client CPU and loopback sharing and projects `~140k–155k` aggregate `simple_update` TPS across 6–8 databases (above the `100k` 3-host Option A bar).

### Falsified by

- Per-node `postgres-raft.log` flush rate growing proportionally with database count or commits-per-flush failing to rise from 1 to 8 concurrently written databases (`tests/w48a_pg_databases.rs::w48a_flushes_do_not_grow_with_databases`).
- Any lost acknowledged balance transfer, sum conservation drift, or row-level ledger divergence across 4 databases under mid-load 2-leader node kill and rejoin (`tests/w48a_pg_databases.rs::w48a_5_multi_database_leader_kill_conserves_all_balances`).
- Single-Mac 3-node UDS `simple_update` falling below `33.25k` (`>= 1.5×` 1 DB) at 2 DBs or `39.5k` at 4 DBs (`bench/w48a_multidb_bench.py`).

## Decision (W49-0): Fixed-Half `hyper-log` Persist Slots, 2-Hop Disjoint Crash-Safe Upgrade, & Non-Degrading `SharedPgLog` Capacity (2026-12-17, AC-T1.14.1, T-T1.14.1)

### Decision

- **Fixed-half persist slot placement (`vendor/hyper-raft/crates/hyper-log/src/{recover,owner/write}.rs`, patch `0056`):**
  - `persist_half(config, align) = (blocks / 2) * block` (`>= 2 * block` since `blocks >= 4`). `check()` verifies `align.up(persist_len(config.max_groups) + mac) <= persist_half`. Even sequences write to offset `0`; odd sequences write to `persist_half` (`33,554,432` B on a `64 MiB` PostgreSQL segment).
  - Because slot 1 no longer depends on `config.max_groups`, raising `max_groups` past single-block capacity (`41` on 4 KiB blocks -> `256`+) across reopens never relocates slot 1.
  - **Lazy checked multi-block read:** `probe_persist_at` reads one block first, parses the 44-byte persist header, computes exact checked `total = align.up(persist_len(count) + if sealed { MAC_LEN } else { 0 })` bounded by `persist_half`, `persist_area.min(file_len)`, and `total <= at` for legacy slots `0 < at < persist_half`, and reads all `total` bytes before CRC and MAC verification. This closes sealed persist records whose `body <= block < body + MAC_LEN` (e.g., 10 groups at 1024 B alignment: `1,018 <= 1,024 < 1,050`).
- **Complete legacy discovery, authenticated twin tolerance, confirmation-preserving tie resolution, & 2-hop disjoint in-file migration (`recover.rs`):**
  - On open, always probe `[0, persist_half]` first. Only when `persist_half` holds **no** authenticated persist record for `id` (covering unmigrated pre-patch logs and pre-first-odd logs, with zero rescan overhead on steady-state post-patch opens), scan `[start, persist_half)` in one window read (`start = slot0_padded_len.max(block)` when slot `0` authenticated, else `block`) so capacity changes across upgrade (e.g. `100 -> 150` on a `32 KiB` segment with `seq = 3` at `12,288`) always discover legacy odd records.
  - Evaluate all candidate slots without aborting on the first sealed MAC failure: discard a CRC-valid, MAC-failing candidate ONLY when another discovered offset holds a fully MAC-authenticated twin with byte-for-byte identical unsealed body bytes (an interrupted Hop 1 or Hop 2 copy); fail closed (`LogError::Tampered`) otherwise.
  - Across all authenticated copies of the highest sequence `S`, resolve `effective_confirms` as the maximum confirmation (preserving confirmed commits across interrupted legacy restores such as `(3, 3)` at `0` beside `(3, 2)` at `12,288`).
  - When highest authenticated odd `R` is not yet installed at `persist_half` with `>= effective_confirms`:
    - **Case 1 (Disjoint `[src, src + len)` vs `[persist_half, persist_half + len)`):** write `R` to `persist_half`, `sync_data()`, then zero superseded legacy slot headers (`0 < old < persist_half`) and `sync_data()`.
    - **Case 2 (Overlapping, e.g., 100-group `32 KiB` `[12288, 24576)` intersecting `[16384, 28672)`):**
      - *Dual-fault Case III pre-check (`last + 1 < R.sequence` with lost predecessor at `0`):* write & `sync_data()` the restore frame for `last + 1` into the segment ring first without touching `[0, persist_area)`, advancing `last` before staging `R`.
      - *Hop 1:* write `R` to `[0, len)` (guaranteed disjoint from `[old_slot, old_slot + len)` since `len <= old_slot`) and `sync_data()`.
      - *Hop 2:* write `R` to `[persist_half, persist_half + len)` (disjoint from `[0, len)`) and `sync_data()`, then zero superseded legacy slot headers (`[old_slot, old_slot + block)`, disjoint from `[persist_half, persist_half + len)`) and `sync_data()`.

```mermaid
flowchart TD
    A["Open: probe [0, persist_half]"] --> B{"persist_half authenticated?"}
    B -- Yes --> G["Skip legacy scan (steady state)"]
    B -- No --> C["Scan [start, persist_half) in 1 window read"]
    C --> D["Reconcile BadMac vs identical authenticated twin (else fail closed)"]
    G --> E{"Highest authenticated S odd and missing/weaker at persist_half?"}
    D --> E
    E -- No --> Z["Normal restore & erase"]
    E -- Yes --> F{"[src, src+len) overlaps [persist_half, persist_half+len)?"}
    F -- No --> H["Case 1: write R to persist_half + sync"]
    F -- Yes --> I{"Dual-fault Case III: last+1 < S and pred at 0?"}
    I -- Yes --> J["Flush restore frame for last+1 to segment ring + sync (persist area untouched)"]
    J --> A
    I -- No --> K["Hop 1: stage R to [0, len) + sync"]
    K --> L["Hop 2: install R to persist_half + sync"]
    H --> M["Zero superseded legacy header blocks + sync"]
    L --> M
    M --> Z
```

- **Non-degrading `SharedPgLog` capacity separation (`database/replicated.rs`):**
  - `SharedPgLog::open(path, node_id)` keeps default production `max_groups = single_block_group_capacity(block)` (`41` on 4 KiB blocks, `168` on 16 KiB) and byte-for-byte identical 4 KiB config (`max_segments = 22`, `group_cache = 1,636,801` B, `group_entries`, `queue_submissions = 41`).
  - `SharedPgLog::open_with_max_groups(path, node_id, max_groups)` derives `max_segments` from `single_block_group_capacity(block)` (`22` on 4 KiB = `1.375 GiB`, `86` on 16 KiB = `5.375 GiB`) rather than scaling linearly to `256 * 32 MiB = 8.25 GiB`: it never shrinks below an existing physically grown WAL (`Shape::of`), keeps `group_bytes >= MESSAGE_BYTES` so every group admits a largest legal wire entry while `hyper-log` tail-compacts cleanly, and keeps `group_cache * max_groups <= log_memory()`.

### Falsified by

- Any power cut (512 B or 4 KiB) during Hop 1, Hop 2, Case III predecessor restore, or a subsequent 64-group wide even write losing an acknowledged term, vote, commit, or uncertainty mark (`vendor/hyper-raft/crates/hyper-log/tests/fixed_half_persist.rs::w49_0_*`).
- Unmatched sealed persist MAC failure opening instead of returning `LogError::Tampered` (`fixed_half_persist.rs::w49_0_torn_sealed_mac_stage_recovers_from_authenticated_duplicate_and_fails_closed_otherwise`).
- Physically grown 17-slot `postgres-raft.log` failing `Shape::of` at 41 or 256 groups, or 41-group defaults drifting / 256-group disk budget scaling linearly past 2 GiB on 4 KiB blocks (`database::replicated::tests::w49_0_*`).

## Decision (W49-2): Full `(table_id, span, epoch)` Raft-Apply Fencing & `Holding::admit` Epoch Enforcement (2026-12-17, AC-T1.14.3, T-T1.14.3)

### Decision

- **Full `(span, version, conf_version)` admission in `Holding::admit` (`crates/amphora/src/reshard/holding.rs`):**
  - `Holding` tracks explicit `version: u64` (advanced on `activate`/`release`, cleanly separated from abandoned-op `ended` so `meta_ranges_sim.rs` stays invariant) and `conf_version: u64` (`#[serde(default)]`).
  - `Holding::admit` requires exact `(span, version, conf_version)` agreement rather than span-only matching, closing ABA reuse where a range splits and merges back onto an identical span.
- **Durable Raft-ordered `SetRangeFence` barriers & zero-overhead optional wire extension (`crates/amphora/src/replication.rs`):**
  - `RouteFence { table_id: u32, span: Span, epoch: TableRangeEpoch }` and `RangeFenceOp::SetRangeFence { table_id, span, epoch, key_map }` travel on `Prepared` via an optional trailing `RANGE_EXT_TAG` (`0x00`) appended to `Prepared::encode_after` / decoded by `Prepared::decode` ONLY when `!route_fences.is_empty() || !set_range_fences.is_empty()`. Unsplit databases emit `0` extra wire bytes and perform `0` heap allocations (preserving exact `42` B / `75` B delta wire lengths and stray-trailing-`0x00` decode rejection).
  - `SetRangeFence` upserts lazily into `__amphora_range_fences` (tracked in `internal_trees`) inside the target group's Raft log, reloading `applied_fences` on open/seed/snapshot install and resolving PG `pg_class.oid` -> SQLite BTree rootpages (table + secondary/unique indexes) via `build_fenced_trees` (querying the `pg_class` virtual table directly with `sqlite_schema` `/* pg_class.oid <id>` fallback).
- **Fail-closed Raft-apply validation (`Machine::validate_prepared_range_fences`):**
  - Unsplit groups (`self.applied_fences.is_empty()`) pay a single branch with `0` allocations and `0` map lookups.
  - Once any `SetRangeFence` is applied on the group, `Machine::apply_entry_inner` validates **BOTH** every explicit `RouteFence` in `prepared.route_fences` **AND** every `Op::Put`/`Op::Remove`/`Op::EscrowAdd` touching a fenced tree BEFORE installing any op. Any touched fenced table absent from `prepared.route_fences` is treated as `epoch == (0, 0)` (unsplit), closing delayed pre-first-split writes, subsequent cutovers, same-span `conf_version` placement bumps even with identical `(base_index, base_term)`, out-of-span key writes, and colocated multi-table `A + B` commits where only `B`'s descriptor moved. Rejected proposals return `Refusal::Serialization { what: "stale_range", .. }` (`STALE_RANGE_WHAT`, PG SQLSTATE `40001` with detail `stale_range`), which `Executor::again` never retries blindly on the stale group.

### Falsified by

- Any delayed unsplit (`epoch = 0`) write after first split, stale cutover write, out-of-span write with fresh epoch, same-span `conf_version` bump with matching `(base_index, base_term)`, or colocated two-table `A + B` write with stale/missing `B` fence applying to disk or surviving reopen (`replication::batch_tests::w49_2_raft_apply_fences_all_four_cases_and_survives_reopen` and `tests/w49_multirange_exec.rs::w49_2_delayed_pg_write_across_first_split_cutover_same_span_epoch_and_colocated_two_table_commit_is_fenced_at_raft_apply`).
- `Holding::admit` accepting a stale `version` on an identical re-acquired span after split + merge (`reshard::holding::tests::w49_2_holding_admit_rejects_stale_version_on_identical_span_after_split_and_merge`).
- Any extra wire byte or heap allocation on unsplit DB `Prepared` deltas (`replication::envelope_tests::*`, `postgres::ranges::tests::w49_1_unsplit_database_routing_allocates_exact_zero_heap_bytes`).

## Decision (W49-3): Durable Invisible PG Intents, Anchor Records, & Isolation Validation at Raft Apply (2026-12-17, AC-T1.14.4, T-T1.14.4)

### Decision

- **Zero-overhead wire extension (`crates/amphora/src/replication.rs`):**
  - `Prepared` gains `pg_intent: Option<Box<PgIntentOp>>` carried inside the existing optional trailing `WireRangeExtension` (`RANGE_EXT_TAG = 0x00`), which is encoded ONLY when `!route_fences.is_empty() || !set_range_fences.is_empty() || pg_intent.is_some()`. Unsplit and single-group DBs emit `0` extra wire bytes and perform `0` heap allocations.
  - `replication/readsets.rs` marks entries with `pg_intent.is_some()` as `locked = true` / `Wrote::Opaque` and `ends_batch() == true` so ordinary OCC writes never blindly rebase across PG intent operations.
- **Durable internal tables (`__amphora_pg_intents`, `__amphora_pg_intent_anchors`, `__amphora_pg_intent_done`):**
  - Registered in `internal_trees`, persisted atomically inside `Machine::advance_with` alongside user ops, and reloaded across `Machine::open`, `seed`, and `install_snapshot`.
  - Done tombstones (`__amphora_pg_intent_done`) are strictly bounded by `SNAPSHOT_CHUNK_TARGET_BYTES / size_of::<(PgIntentTxnId, PgIntentOutcome, u64)>()`, evicting oldest applied entries first (`CLAUDE.md §2`).
  - `PublishedReadPoint` embeds `PgIntentView` (`active_count: AtomicUsize` + `RwLock<PgIntentViewState>`) so PG readers check `has_active_pg_intents()` in 1 wait-free atomic load (0 cost when idle) and linearizable control RPCs inspect anchors/participants directly after `read_index_pg`.
- **State machine transitions (`Machine::evaluate_pg_intent_op`):**
  - `PgIntentOp::Stage`: rejects late arrivals (`pg_intent_done` / `Aborted` anchor -> `PG_INTENT_LATE_WHAT`), validates `route_fences`, checks active PG intent ww/rw/range collisions (`encode_pg_intent_conflict`), checks bounded `recent_committed_writes` history (capped by `COMMAND_BYTES` with fail-closed `recent_committed_floor` -> `PG_INTENT_SERIALIZATION_WHAT`, SQLSTATE `40001`), and persists `StoredPgIntent` into `__amphora_pg_intents` (plus `PgAnchorStatus::Staging` into `__amphora_pg_intent_anchors` when `staging_participants.is_some()`) **without mutating visible user tables**.
  - `PgIntentOp::Commit`: idempotently re-verifies `route_fences`, materializes stored `ops` into visible user tables, records `recent_committed_writes`, deletes the staged intent row, records `Committed` in `__amphora_pg_intent_done`, and optionally finalizes the anchor.
  - `PgIntentOp::Abort`, `DecideAnchor`, and `Prevent`: enforce write-once anchor transitions (`Staging -> Committed | Aborted`, `None -> Aborted`), idempotent intent cleanup, and durable `Aborted` prevention tombstones on absent participants.
  - Ordinary single-group writes pay a single `self.active_pg_intents.is_empty()` branch when idle and refuse with `encode_pg_intent_conflict` if colliding with a live active PG intent.

### Falsified by

- Any staged `PgIntentOp::Stage` mutating visible user tables before `PgIntentOp::Commit`, failing to survive disk restart / snapshot install, or allowing an ordinary write to overwrite a live staged intent (`tests/w49_xgroup_pg.rs::w49_3_paused_vote_writes_are_invisible_to_independent_readers_and_survive_restart`).
- Any late `Stage` succeeding after `Prevent` / `Abort`, or `DecideAnchor` flipping a committed anchor to aborted (or vice versa).
- Any non-zero wire byte or heap allocation regression on unsplit/single-group `Prepared` deltas (`replication::envelope_tests::*`, `db::allocs::*`).

## Decision (W49-7): Raft-Applied Escrow Revocation Fences (`SetEscrowFence` / `CheckEscrowFence`, 2026-12-18, AC-T1.14.7, T-T1.14.7)

### Decision

- **Append-only `RangeFenceOp` extension (`crates/amphora/src/replication.rs`):** Appends `RangeFenceOp::SetEscrowFence { table_id, pk_key, col_name, min_epoch }` and `RangeFenceOp::CheckEscrowFence { table_id, pk_key, col_name, epoch }` inside the existing optional `WireRangeExtension` (`set_range_fences`), adding `0` new fields to `Prepared` and `0` extra wire bytes on non-escrow commits.
- **Durable fence persistence (`__amphora_escrow_fences`):** Lazily created on first `SetEscrowFence`, reloaded on `Machine::open`, `seed`, and `install_snapshot`, and published monotonically to `PublishedReadPoint` (`has_escrow_fences: AtomicBool` + lock-free fast path returning `0` when empty).
- **Fence metadata tables never share an entry with user table DDL:** `Machine::advance_with` prepares a fence op's metadata writes (including the lazy `CREATE TABLE` of `__amphora_escrow_fences` or `__amphora_owner_escrows`) against the entry's starting schema, then applies them after the entry's user ops. User DDL in the same entry is handed the same new tree ids, and every replica refuses the entry with `SchemaConflict`, which fails the group's state machine. `Executor::ensure_internal_table_own_entry` therefore creates `__amphora_pg_escrow_parts` and `__amphora_pg_escrow_folded` in their own fence-free entry before the fenced escrow install or fold (`crates/amphora/src/postgres/execute.rs`).
- **Deterministic `sqlite_schema` rowids for locally-created internal metadata tables (`Machine::normalize_meta_schema_rowids`):** `ReplicatedPostgresDialect` strides `sqlite_schema` rowids per node (`RowidShare::of(node_id, conf)`). Because `advance_with` executes lazy `CREATE TABLE IF NOT EXISTS __amphora_*` (`__amphora_range_fences`, `__amphora_owner_escrows`, `__amphora_escrow_fences`, `__amphora_pg_intents`, etc.) locally on each replica, raw strided rowids would place the same internal table at distinct `sqlite_schema` rowids across replicas (`node_id mod N`), causing any subsequent leader-replicated `ALTER TABLE ... ALTER COLUMN` (which rewrites all `sqlite_schema` rows by leader rowid) to insert duplicate internal table entries on followers and fence them with `Parse error: table __amphora_range_fences already exists`. `Machine::normalize_meta_schema_rowids` (zero cost when `meta_commit.ops` has no `tree == 1` puts) deterministically re-keys newly inserted `meta_commit.ops` `tree == 1` rows to `max(committed_sqlite_schema_rowid, max_user_ops_tree1_rowid) + 1..` in creation order so every replica commits identical `sqlite_schema` rowids (`replication::tests::w49_7_meta_schema_rowids_stay_deterministic_across_strided_pg_nodes`).
- **Normal user apply + C4 batch compatibility:** `Prepared::has_barrier_fence_op()` distinguishes state-changing barriers (`SetRangeFence`, `SetSchemaFence`, `SetEscrowFence`) from apply-time guards (`CheckEscrowFence`) so local escrow adds still run through full normal OCC/range/schema/intent validation and remain eligible for C4 leader batching (`ends_batch() == false`). `Machine::validate_escrow_fences` rejects any `CheckEscrowFence` whose `epoch < applied_escrow_fences[key]` with `stale_range_refusal` (PG `40001`, detail `stale_range`) BEFORE installing any op or staging any PG intent.

### Falsified by

- Any late local escrow add for revoked `epoch < min_epoch` applying after `SetEscrowFence` (including across node restart or snapshot install).
- Any group's state machine failing with `SchemaConflict` on the first escrow activation of a database (`w49_local_adds` drives one).
- Any strided PostgreSQL replica diverging on `sqlite_schema` rowids for lazily-created `__amphora_*` tables or fencing on follower `ALTER TABLE ... ALTER COLUMN` (`w49_7_meta_schema_rowids_stay_deterministic_across_strided_pg_nodes`, `w49_local_adds` test 3).
- Any non-zero wire byte or heap allocation regression on unsplit/single-group `Prepared` deltas (`postgres::ranges::tests::w49_1_unsplit_database_routing_allocates_exact_zero_heap_bytes`).

## Decision (W49-8): Multiplexed `O(cores)` Group Thread Pools & 512-Group Default `SharedPgLog` Admission (2026-12-22, AC-T1.14.8, T-T1.14.8)

### Decision

- **Derived 512-group `SharedPgLog::open` default capacity (`crates/amphora/src/database/replicated.rs`, `postgres/runtime.rs`):**
  - `default_shared_pg_group_capacity(block_bytes)` lifts default PG admission from `41` to `512` active groups on 4 KiB blocks by deriving the minimum of `hyper-log` persist geometry, `log_memory() / (2 * SNAPSHOT_CHUNK_TARGET_BYTES)`, and `(RLIMIT_NOFILE / 2) / 6` (floored at `single_block_group_capacity(block) = 41`, zero picked constants).
  - Disk ring `max_segments = 22` (`1.375 GiB` on 4 KiB blocks) remains unchanged so cold reopen of pre-existing 1-group and 41-group WALs stays compatible and disk usage does not grow linearly with group count.
- **Lazy bounded `O(cores)` pools across replica & versioned storage (`replicated.rs`, `durable.rs`, `io_ring.rs`):**
  - `PgActorPool`, `SessionPool`, and `FlushPool` (`replicated.rs`) replace per-group `amphora.pg-replica`, `amphora.replica.session`, and `amphora.replica.flush` threads with `<= available_parallelism()` workers (`0` idle threads at standalone startup; preserving `catch_unwind` fencing and test `FlushGate` concurrency).
  - `BgCkptPool` and `DurableFlushPool` (`crates/engine/storage/versioned/durable.rs`) replace per-DB `amphora-vckpt` and `amphora-vflush` threads with `<= available_parallelism()` workers (`0` idle threads at startup; fair FIFO yield when other DBs are queued and zero bounce when a single DB is hot; full Dekker sleep/wake and `stop()` owed-flush preservation).
  - `MacOsIoPool` (`crates/engine/storage/versioned/io_ring.rs`, `#[cfg(target_os = "macos")]`) replaces per-`RingChannel` `amphora-macos-ioring` threads (2/DB) with `<= available_parallelism()` workers using an explicit 4-state scheduling automaton (`STATE_IDLE`/`STATE_QUEUED`/`STATE_RUNNING`/`STATE_RUNNING_AGAIN`) preserving strict SPSC ring ownership and synchronous FD closure inside `MacOsRingBackend::drop` via Dekker-paired `DropWait`.

### Evidence & Falsified by

- Measured `--release` (`tests/w49_scale_proof.rs::w49_8_256_groups_per_node_bounded_threads_and_rss`, Apple M5 Max): `wal_cap = 512`, `threads_256 = 55` (down from `831` before `DurableFlushPool` + `MacOsIoPool`, and `~2,048` pre-W49-8), `rss_delta = 454.38 MiB` (`1,817 KiB/group`), cold restart + persisted row verification PASS.
- Over-the-wire 3-node replicated `1/2/4/8`-range scaling (`bench/w49_multirange_bench.py`, raw JSON `~/.astack/amphora/logging/metrics/w49-8-multirange-scale.json`): threads stay bounded at `61` (`r=1`) -> `77` (`r=2`) -> `84` (`r=4`) -> `97` (`r=8`) per node (`< 128`), with `bal = OK` across all 24/24 UDS+TCP cells, steady-state `xgroup_commits_delta == 0` on `tpcb_like`, and explicitly `modeled` 3-host projection of `175.2k` `simple_update` / `125.6k` `tpcb_like` / `9.93M` `select_only` TPS (see `docs/design/postgres.md` for full table and remaining Extended `40001` retry wall on `r=4/8`).
- Unit & integration suites PASS (`--release`): `w49_scale_proof` (3/3 including Extended escrow balance/rollback/post-fold verification across all 3 nodes), `w49_multirange_exec` (4/4), `w49_local_adds` (3/3), `amphora --lib` W49 tests (including exact `0` allocs unsplit).
- **Falsified by:** 256 active groups exceeding `128` OS threads, standalone startup spawning idle pool threads, `max_segments` scaling past `22` on 4 KiB blocks, any lost wakeup in `w18b_dekker_three_state_kick_loses_zero_wakeups_under_burst_sleep_races`, or any FD outliving `MacOsRingBackend::drop`.





