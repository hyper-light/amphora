# Groups that split, merge and move themselves (CP-T1.9)

## Decision (lane split-merge): split, merge and move as one fenced hand-off, decided by measured share

Kiln goal 49477403 (G13 step 2, kiln plan `01a16b0f47b771b683ed0b11157f72f5`): "By size and load,
fenced, copy then catch-up then a brief cutover. Done when: cutover pause p99 on a 10 GB partition
is at most 250 ms; writes lost over 1,000 automatic operations is exactly 0. Tests: simulator and
lab: passes when every key in exactly one group." Requirements AC-T1.9.1 to AC-T1.9.3, and this
lane's T-T1.9.S1 (`docs/requirements.toml`).

The code is a pure core (CLAUDE.md §9), `crates/amphora/src/reshard/`: the directory, a group's
holding, the planner and the driver. It has no clock, disk or network; a shell carries out its
actions. The simulator in `crates/amphora/tests/reshard.rs` is the first shell. The shell over
Amphora's groups and replicated owners is not built yet (see "What is left").

### The directory

A key's position is its FNV-1a hash (store.md, decision 10) finished by MurmurHash3's
64-bit finalizer (`fmix64`, SMHasher): spans cut by high bits, and FNV-1a alone leaves a change
in a key's last byte out of its top bits, so `k0` to `k19` all fell in one quarter of the space
(found by `tests/groups.rs` once `Groups` routed by spans). Kiln's ids are time-ordered, so ordering groups by key would send every
new row to the last group, and no split could spread that load. Ordering by hash spreads them.
A span is a run of positions, `lo` to `hi` inclusive. The directory keeps the spans in position
order. Each span starts right after the one before it, the first at 0 and the last ending at
`u64::MAX`. Every group holds at most one span. A change that would break any of this is refused
whole (`Directory::check`), so every position belongs to exactly one group after every change.
A database starts as one group holding every position. Nobody chooses a shard count or a split key
(AC-T1.9.1).

Splits, merges and moves are all the same operation: span S goes from group A to group B.
- A split moves the upper part of A's span to a new group B on A's node.
- A merge moves all of A's span into B, the group next to it, and A is retired.
- A move sends all of A's span to a new group B on another node, and A is retired.

The directory is a deterministic state machine of changes: `Begin`, `Cutover`, `Flip`, `Abort` and
`End`. The shell makes each change durable before it carries out anything that follows it. The
operation's one commit point is `Flip`. Before the flip, the operation can be given up and nothing
has moved. After the flip, it only goes forward. A group is in at most one operation at a time.
Operation ids and group ids only grow and are never reused.

### A group's holding

Each group keeps its own record of what it holds, in its own state machine and durable with its
rows:
- the span it holds;
- the part of that span it has fenced for a cutover, with the position of the fence entry in its
  own log;
- the span it is taking in, with its copy and catch-up progress;
- the last operation that ended at this group.

A group answers a key only from this record. It never trusts a router's directory. So a stale
router, or a stale action from a driver that has since restarted, can never make two groups take
writes for one key.

A fenced span refuses reads as well as writes. After the flip, the new group may already have
newer writes, so a read at the old group could be stale.

The holding rejects stale actions using one number: the last operation that ended at this group.
That works because each group is in at most one operation at a time and operation ids only grow.
Rows are swept only if they are garbage: neither held nor being taken in. So a late or repeated
sweep can't delete a row the group holds again after a later merge.

### Copy, then catch-up, then a brief cutover

This is Vitess's VReplication model (copy, then catch up from the replication position;
https://vitess.io/docs/reference/vreplication/vreplication/; plan finding f6, graded A).
1. **Copy.** B copies S in batches. Each batch reads A's rows at A's current log position `P_i`
   and stamps every copied row with `P_i`. The first batch's position, `P_1`, is where catch-up
   starts.
2. **Catch-up.** B replays A's log from `P_1` forward, in order. It applies a change to a row only
   if the change is newer than the row's stamp (`holding::replays`). A replayed row is stamped with
   its log entry's position. Why this works: every copied row reflects every change up to its
   batch's position, and every row change after `P_1` is replayed in order. So once replay reaches
   entry E, B holds S exactly as A held it at E. Deletes need no tombstones, because replay only
   starts after the copy ends, so no copied batch can bring back a row that replay already deleted.
3. **Rounds.** Catch-up runs in rounds. Each round replays up to where A's log ended when the
   round began. This is Raft's rule for catching up a new server (Ongaro's dissertation, section
   4.2.1, which `replication.md`'s learner catch-up already follows). When a round no longer
   shrinks the lag, A fences: either the lag is zero, or the writes made during a round now take as
   long to replay as the round itself. More rounds would not make the final replay smaller. No
   count of rounds and no lag limit is picked.
4. **Cutover.** A writes a fence entry at position F in its own log. From then on, A refuses S.
   B replays up to F. The directory flips S to B. B takes S up, A lets S go and sweeps its rows,
   and a group left holding nothing is retired. The pause, while S takes no writes, lasts from the
   fence until B takes S up. Its work is the entries between where replay stood and F (the driver
   reports this as `fence_lag`), plus one directory commit and one entry at B.
5. **Abort.** If anything fails before the flip, the operation is given up. A's fence is lifted,
   B's copy is thrown away (its rows swept), and a group made for the operation is retired. One
   example: A's log no longer reaches back to where catch-up stands (`Failure::LogGone`).

After a restart, the driver takes every operation up again from its phase in the directory, and
asks each group where it stands. Every action is idempotent at its group. Every answer carries
the ask it answers (the driver's epoch and a count), and the driver ignores any answer except the
one to an operation's last ask.

### When: from what is measured

Each time it is asked, the shell measures and passes in each group's bytes and load over its last
window, and each node's cores. Load is anything that adds up across groups, such as writes or the
writer's busy time. With `C` as the measured cores of every node:
- **Split** a group whose load times `C` is more than the total load, or whose bytes times `C` is
  more than the total bytes. Such a group holds more than one core's share. A group has one writer,
  so past that share it holds back a core another group could use. Store.md's decision 10 measured
  write rate rising with groups up to the cores: 1 group 34,918 rows a second, 12 groups 254,430,
  on 32 cores. The cut falls where the group's measured load, or its rows, split half each side
  (`plan::cut`, which needs weight on both sides).
- **Merge** two neighbouring groups whose combined load and combined bytes are each at most half a
  core's share. The factor of two is the split's own (a split halves). It keeps a merge from
  undoing a split while the work holds still. This is the dynamic table's rule: grow when full,
  shrink at a quarter rather than a half, so no run of changes thrashes (Cormen, Leiserson, Rivest
  and Stein, Introduction to Algorithms, 3rd ed., section 17.4.2). When nothing is merged, every
  pair of neighbours holds more than `1/(2C)` of the load or of the bytes, so there are at most
  `8C + 1` groups.
- **Move** a group from the node with the most load per core to the node with the least, but only
  if after the move the second node is no busier per core than the first. A move never overshoots,
  so a group never bounces back and forth. A node with no cores (being removed) gives up its groups
  first, as far as the others will take them.

Every value is measured as the system runs (bytes, load, cores) or follows from the rule's
structure (the split's factor of two). None is measured once and frozen. A node with more cores
attracts more groups, and a busier group splits sooner, on any hardware.

### The simulator

`t_t1_9_s1_every_key_in_exactly_one_group_through_automatic_operations` runs the core in a
deterministic simulator:
- **Clients** write, delete and read keys through a router whose directory may be stale. Most
  writes hit a run of hot keys that moves now and then. The mix leans to inserts or to deletes.
- **The cluster** changes: nodes join, are removed (no cores) and come back, and their cores
  change.
- **The planner** runs on each window's measured load and sizes.
- **The nemesis** restarts the driver between any two of its steps, with its stale actions still
  on their way. It also restarts groups, losing what they were asked, and takes an old group's log
  away under a catch-up.
- **After every step,** it checks:
  - every position is in exactly one span of the directory;
  - no key is answered by two groups;
  - the group answering a key is the one the directory names, and it holds the last write
    acknowledged for that key.
- **At every quiet point,** it checks:
  - every key's row is in exactly one group, the directory's;
  - each row holds the last write acknowledged for it, and no deleted key is anywhere;
  - no row is left outside its group's span;
  - the directory's groups are exactly the groups that exist.

  Writes lost must be 0. As non-vacuity checks, every seed must complete at least one split, one
  merge and one move, and give up at least one operation.

### Falsified by

- Any of the following, in the simulator or the lab: a position in two spans or in none; a key
  answered by two groups; a write acknowledged and then missing.
- A merge undoing a split under steady load.
- A group moved back to the node it left under steady load.
- The cutover pause on a 10 GB partition above 250 ms at p99 (AC-T1.9.2), with the fence lag the
  driver reports showing the final replay to be the cause.

### What is left

1. **The shell over Amphora's groups.** Each group needs:
   - rows indexed by position, so a span can be copied and swept in position order;
   - a change feed by log position (the engine's row-level redo at commit, engine.md);
   - the holding kept in the group's state machine, so it is replicated with its log;
   - the old group's log held from `P_1` until the operation ends.

   Built (lane split-merge-4): the directory is a replicated group's state,
   `reshard::replicated::DirectoryMachine`, a hyper-durable state machine whose entries are the
   directory's changes; it keeps nothing durable of its own but the last image it installed, and
   is replayed from the log after it, and every entry is acted on at start. Its leader runs the driver with its
   term as the driver's epoch (`DirectoryMachine::lead`). `Groups` routes by the directory
   (`Groups::route` takes a newer generation), and `Groups::start(n)` makes its `n` groups by
   splits of the one group every database starts as. Each group checks every write and read
   against its holding (`Groups::hold` carries out an action on it with the route held for the
   change, so every batch let in before a fence is queued before it: decision "A route each core
   reads through a lock of its own"); a refused key is `store::Refused::Away`.

   Built (lane split-merge-5): each group's holding is kept by the group's own engine with its rows
   (`Engine::holding`, `Engine::keep_holding`). A change of it is kept after every batch let in
   before it, and durable with them, before the group acts on it (`Groups::hold`); if it can't be
   kept, the group holds what it held and the driver asks again. A group started again answers from
   what it kept, whatever directory it is started by (T-T1.9.R1, T-T1.9.R3). A directory member
   keeps the image it installed in a file of its own, replaced whole and flushed before `install`
   returns (hyper-durable's I8), and opens at it (`DirectoryMachine::open`), so a restart needs no
   catch-up (T-T1.9.R2). Amphora's own engine (`database::Local`) doesn't keep a holding yet: it
   becomes a group's with the shell below.

   Built (lane split-merge-6): the copy path. An engine that can be a group's keeps a log of its
   commits: each commit of rows, and each kept holding (a fence's entry), is one entry numbered in
   order (`Engine::head`). It reads a span's keys in position order (`Engine::export`, rows indexed
   by position), and the keys a run of its entries changed, as they stand now, stamped with its head
   (`Engine::changed`, the change feed by log position, or none once the log no longer reaches back);
   the new group writes a key only over an older stamp (`Engine::import`, `holding::replays`). The old
   group's log is held from the first copy's read (`Engine::keep_log`), on the same turn of its
   writer as that read, and let go when it releases or unfences. A key read as it stands at head `H`
   is the key as of every entry up to `H`, so the feed needs only the keys, not their values.
   `Groups::carry` is the shell: it carries each of the driver's actions to this node's groups
   (create, copy, catch-up, fence, activate, release with its sweep, unfence, discard, retire) and
   answers it. A fence's entry is numbered on the group's writer, after every batch let in before
   it. A batch is as many positions or entries as hold each writer it runs on
   about as long as a commit there does, learned from the batches run before (decision "Batches
   learned where they run", below). A split or merge carried
   through it moves the range's rows while writes go on (T-T1.9.R4), and the harnesses for the
   cutover pause (T-T1.9.P1, AC-T1.9.2) and the operations' lab (T-T1.9.L1, AC-T1.9.3) run on it.

   Built (lane split-merge-7): batches learned where they run, and the groups retired on a node
   kept durable (the two decisions below, T-T1.9.R6). Amphora's own engine (`database::Local`)
   keeps a group's holding through a command of its own, `Mutation::Holding`, appended to the
   wire, applied by the same `apply` a local writer and a replicated owner's log entry run
   (decision "A local database keeps its holding through its command", below; T-T1.9.R7).

   Built (lane split-merge-8): every copy-path batch is bounded by the process's memory as well
   as by time (decision "A batch bounded by the process's memory", T-T1.9.R8). `database::Local`
   is a group's engine in full: a row routes by its namespace, family and key, and from its first
   holding it keeps a log of its commits and its Records rows indexed by position, and carries the
   copy path over them (decision "A row routes by its namespace, family and key", T-T1.9.R9).

   Built (lane split-merge-9): moves to another node. A copy or catch-up batch reads its old group
   through a pull (`groups::Pull`), answered by `Groups::serve` at the node the old group is on, on
   its writer, through `groups::Peers` when that node is another; a node starts only the groups the
   directory places on it (decision "Moves across nodes", T-T1.9.R10).

   Built (lane split-merge-10): a pull over the owner transport, its appended request and answer,
   between a node's endpoint and its peers (decision "Pulls over the owner transport", T-T1.9.R12).

   Built (lane split-merge-11): the routing key is bytes, and a Records transaction routes by
   every key it names, so it stays within one group (decision "The routing key is bytes",
   T-T1.9.R13); local databases as groups split and merge under Records writes.

   Still left of this item: a `Database` over `Groups<Local>` (a command routed by its row's key,
   which needs the store's routing key to be bytes, not a `&str`, and a Records transaction kept to
   one group), with a split and merge of it under writes through `carry`. Built (lane split-merge-13):
   the transport between machines (decision "The transport between machines", T-T1.9.R18). Built (lane split-merge-12): a retired group's files, named to
   the shell's caller, who deletes them (decision "A retired group's files", T-T1.9.R16).
2. **Load measured from the store's meter.** The writer's busy time per window, a bounded sample
   of written positions for the load cut, and the size cut from the B-tree's middle key. The
   window is the time between planner runs, and shares don't depend on its length.

   Built (lane split-merge-12): load from the store's meter (decision "Load from the store's
   meter", T-T1.9.R14, T-T1.9.R15). `Groups::measure` gives each group's load (its writer's commit
   time over the window) and its load cut (where the keys written to it fall), and `groups::room`
   this machine's cores; the operations' lab plans from them. A group's size is what its engine says
   its rows hold (`Engine::bytes`; a local database's pages in use, T-T1.9.R17). Built (lane
   split-merge-15): the size cut from the B-tree's middle key (decision "The size cut from the
   B-tree's middle key", T-T1.9.R19).
3. **`bench reshard`.** The cutover pause on a 10 GB partition under load (AC-T1.9.2), and the
   three-machine lab's 1,000 operations (AC-T1.9.3).
4. **Metrics.** Operations by kind and outcome, and the fence lag. Their names still need
   agreement with kiln's Observe owner (CLAUDE.md §10).

## Decision (lane split-merge-7): batches learned where they run

A copy, catch-up or sweep batch runs on a group's writer, and every write to that group waits
behind it. So a batch should hold the writer about as long as one of the writer's own commits
does: then a write waits for a batch no longer than it already waits for a commit. Both sides of
that are measured where they run, never picked:
- the target is the writer's mean commit time (its meter's commit time over its commits); a group
  that hasn't committed yet uses the mean over this node's groups (one machine, one disk);
- the cost of a unit (a position read or swept, a log entry replayed, a moved key written) is the
  time every batch of that kind held that writer, over its units, so it moves as the load and the
  rows move.

A batch is the target over a unit's cost, at least one unit. A copy or catch-up runs on two
writers (the read on the old group's, the write on the new one's), so it takes the smaller of the
two. The first batch of a kind, before any cost is measured, is one unit. On a node where nothing
has committed, no write is waiting, and a batch doubles from the last, as TCP's slow start probes
for room (RFC 5681, section 3.1). This replaces the store's `commit_rows` as the batch size: that
counted rows, not time, and a copied position costs nothing like a committed row.

## Decision (lane split-merge-7): retired groups kept

A merge or a move retires a group. A stale driver can ask again for the Create that made it.
Before this, a node kept the groups it retired only in memory, so after a restart such a Create
made an empty group with the retired id. Now each node keeps the groups it retired in one file of
its own (`Groups::on`'s `retired`), replaced whole and flushed before the retire is answered. A
restart reads it back: a retired group is neither started nor made again, and a Create of it is
refused as of an ended operation (T-T1.9.R6). What makes a group looks for it among the retired with
the route held for the change, so a Create that came beside the retire can't make it after. The file keeps the directory the node routed by when
it was written, with the retired groups that directory doesn't show retired (its id given out, the
group placed nowhere). A restart routes by the newer of that directory and the one it is started
by, so a router never goes back past what it routed by, and every group retired here shows retired
by the one or the other. The file stays bounded: an id leaves it once a directory kept with it
shows the group retired. So it holds one directory and no more ids than this node's directory lags
behind its own retires.

## Decision (lane split-merge-7): a local database keeps its holding through its command

A group's holding must be kept with its rows, in its log, never written beside it. Amphora's own
engine keeps it as one more command of its database, `Mutation::Holding`, appended after every
other variant of the wire (postcard by variant index, so the wire only grows). It is applied by
the same `apply` that a local writer's commit and a replicated owner's log entry run: one row of a
table of its own, replaced whole. So a replicated database keeps a holding through its log like
any write, and a local one as one commit of its writer, flushed with every commit before it
before the shell acts on it (`Engine::keep_holding`). A remote client can't send it: a holding is
the group's own engine's.

## Decision (lane split-merge-8): a batch bounded by the process's memory

A copy, catch-up or sweep batch is held in memory whole: its keys and rows are read out of one
group and written into another. A batch learned from time is bounded by the time a commit takes,
but on a node where nothing has committed a batch doubles from the last with no end, so a long
copy on an idle node would grow its batch until the process runs out of memory: a resource with no
bound (CLAUDE.md §2). Now every batch also holds no more units than the process's memory budget
takes at the most bytes a unit of that work has held here.

- The budget is the one the process already sets aside for what its databases hold in memory at
  once: its pool of pages, a quarter of the memory the process may use, from its control groups'
  limits and its machine's memory, with that decision's fallback where the system doesn't say
  (docs/design/store.md, decision 26; `crate::memory::limit`). It is measured where the process
  runs, at start, never picked.
- A unit's bytes are learned from the batches run: each moved key's size and its rows' bytes, the
  most a unit held in any batch of that work on that group, so a batch of larger rows is smaller.
  A sweep's position holds the keys the group's own copies moved, so it is bounded by the most a
  unit of any work there held.
- The first batch of a work is one unit, as before, so its bytes are measured before the bound
  applies; a unit larger than the whole budget is still taken one at a time.

**Evidence.** `groups::tests`: with no commit measured, sixty-four batches of 4 KiB units under a
budget of 1 MiB double 1, 2, 4, 8 and stop at 256 units, never past it; a batch learned from time
whose units are too large is cut to what the memory holds (T-T1.9.R8).

**Falsified by.** A copy, catch-up or sweep batch whose keys and rows hold more bytes than the
budget; or, at equal load, a copy slower with the bound than without on a node whose memory the
batches don't approach (the bound should never bind there).

## Decision (lane split-merge-8): a row routes by its namespace, family and key

A group's rows must be indexed by position, so a span can be copied and swept in position order.
Amphora's own engine (`database::Local`) routed every command by one key (`"database"`), so a
database was one position and could never be split. Its Records rows now each have a position:
the position (`reshard::position_of`) of the row's namespace, family and key, written as one
string of bytes (`reshard::row_key`: the namespace and the family each preceded by its length as
a little-endian u32, a format value that makes the three parts unambiguous, then the key).

**Why this key.** It is how Records already addresses a row: a row is a key in a family of a
namespace (`amphora-api`'s `Records::get(family, key)` on a namespace; `__amphora_versions`'s
primary key is (namespace, family, key, revision); docs/design/records.md). Every version of a
key then lands in one group, so a read at any revision, a condition and the feed's order within a
key are each one group's. Spreading by key, not by namespace or family, spreads one busy
namespace or family over groups, which a prefix of the key would not (a hash's spans are what the
planner splits by measured load; decision "split, merge and move as one fenced hand-off").

**Built.** A local database becomes a group's when it first keeps a holding: in that commit its
log starts and every Records key it holds is indexed by position (`__amphora_positions`); from
then on each commit is one entry of its log, each Records key a commit writes (through a
transaction or a bulk import) is indexed, and while the log is held, noted with its entry in the
change feed (`__amphora_group_feed`). The copy path moves a key's every version; the namespace's
head is raised to the newest revision moved in, and its live keys are counted again, so the new
group's next revision is newer than every row it took (`database/group.rs`; T-T1.9.R9). A
database that is no group's pays one lookup a write of a log row it doesn't have.

**Reversible.** The position is derived, never stored as a key: the index and feed tables are a
group's alone, rebuilt from `__amphora_versions` when a database becomes a group's. Another
routing key means another `row_key` and the index built again, with no change to the rows.

**Needs Ada's word.** This is the reversible option the evidence favours, taken by lane
split-merge-8 without her. What it leaves open:
- A namespace's revisions are one counter today. Once its keys are in more than one group, each
  group counts its own: a revision orders the writes of one key, and of one group, but not of the
  whole namespace, so `changes` and `head` over a namespace split across groups need the
  cross-group order of CP-T1.10.
- A Records transaction whose keys fall in more than one group is refused, as any batch across
  groups is (`store::Refused::Groups`), until CP-T1.10's transactions across groups.
- SQL tables (`Mutation::Sql`, `Migrate`, sessions) have no row key: they stay in the group the
  database's first group holds, and don't move.

**Falsified by.** A Records key whose versions are found in two groups, or in none, after a
split, merge or move; a read at a revision answered differently after a move; a new group's next
revision of a namespace not newer than one it took.

## Decision (lane split-merge-9): moves across nodes

A move's new group is on another node than the old one, so its copy and catch-up can't read the old
group's engine in the same process. Every copy and catch-up batch now has two halves:
- The old group's half is a pull (`groups::Pull`): a copy's next batch of positions, or the keys a
  run of the old group's log changed. `Groups::serve` answers it at the node the old group is on, on
  that group's writer, as the path within one node did: the operation's first read holds the old
  group's log from the entry it reads at, on the same turn, and the batch is the fewer of the units
  asked and those the old group's writer takes in about a commit's time (decision "Batches learned
  where they run"), so the old group's writes wait no longer whichever node asks.
- The new group's half stays in `Groups::carry`, at the new group's node: it asks for at most the
  units its own writer takes, writes the batch with the stamps it was read at, and keeps its progress
  in its holding, as before.

`carry` answers a pull itself when the old group is on its node (a split or a merge) and otherwise
sends it to the node the directory it routes by places the old group on, through `groups::Peers`.
So a split, a merge and a move all read through `serve`: one path. A node starts only the groups the
directory places on it (`Groups::on` takes its node) and refuses the keys of the others
(`Away::Elsewhere`). A pull and its answer are serde types, encoded by postcard by variant index,
variants only appended.

Nothing else changes. The fence, flip, activate, release and retire are each carried at their own
group's node, where the driver addresses them (`Do::group`). Correctness never rests on the channel:
a pull or answer lost is an error, and the driver asks the action again; a stale one is refused by
the new group's holding.

**Evidence.** `tests/groups.rs`, T-T1.9.R10: two nodes, two groups on the first, the second moved to
the second node by the driver while a row is written before every action, each pull and its answer
carried as postcard bytes. The move ends flipped; the first node keeps one group and has retired the
other; the second holds the moved span; every key's acknowledged rows read back at its group's node,
and every key is in exactly one group's file. The tests within one node (T-T1.9.R4 to R6) pass
unchanged through the same path. T-T1.9.R11: the same move with every third pull's answer lost on the way
back, after the old group's node acted on it, each loss asked again by the driver: the same outcome.

**Left.** `Peers` over a socket between machines: the owner transport (`crate::transport`) speaks to
one database owner, and its authenticated frames are where the pull goes, as appended request
variants (local-owner-transport.md, "Versions"), with loss and partition tests. That is the next
piece of this item.

**Falsified by.** A move under writes that loses an acknowledged write or leaves a key in two
groups; or a pull's batch larger than the old group's writer's learned batch.

## Decision (lane split-merge-10): pulls over the owner transport

A move's pull now crosses processes on the owner transport (local-owner-transport.md), with its
listener, its protected record and its authentication unchanged. Two variants are appended, after
every existing one: `Request::Pull` and `Answer::Pulled`, and the protocol's version goes to 7.
- A node's endpoint (`transport::Node`) is an owner listener with no database: it answers a pull with
  `Groups::serve_within` at its node's groups, and any other request finds no database. A database's
  owner answers a pull `Pulled::NoGroup`.
- A node's peers over it (`transport::Nodes`) know each node's endpoint by its path, and implement
  `groups::Peers`: one authenticated connection and one request a pull. A pull refused, cut off or
  unanswered is an error, and the driver asks the action again, as before.
- An answer must fit in one frame. So the endpoint serves a batch held to the protocol's bound on a
  result (`amphora_api::RESULT_MAX`, a format value) at the most bytes a unit of that work has held
  there, as the memory bound does (decision "A batch bounded by the process's memory"); the frame is
  a mebibyte larger, for the answer's own fields. A batch the channel can't carry is never read.

**Evidence.** `tests/groups.rs`, T-T1.9.R12: the move of T-T1.9.R10 with each pull over the
transport between two endpoints, every fourth pull asked while the other node's endpoint is down
(a partition: the pull never reaches it; it is started again after) and every third answer dropped
after it arrived (a loss after the node acted). Both faults are met; the move ends flipped, every
acknowledged write reads back at its group's node, and every key is in exactly one group's file.

**Left.** The owner transport listens on loopback, its record in a protected directory beside the
database: it reaches another process on the same machine. A node on another machine needs that
listener on a network address with an authentication that doesn't rest on a shared file (the
replicated transport's, hyper-transport); `Nodes` is the seam it plugs into. Built since (lane
split-merge-13): decision "The transport between machines".

**Falsified by.** A pull answered through a partition; a move over the transport that loses an
acknowledged write or leaves a key in two groups; a pull's answer larger than a frame.

## Decision (lane split-merge-11): the routing key is bytes

A store in groups routed a row by one key, a string (`Engine::key`), the same key a read waits on
for its writes. A Records row's routing key is bytes (`reshard::row_key`: namespace, family, key),
and a Records transaction names many keys, each of which may fall in a different group. Now an
engine also says the keys a row routes by, as bytes (`Engine::routes`, one call a key); a store in
groups routes a batch by every one of them, and refuses the batch whole if they are not all in one
group (`store::Refused::Groups`), as it refused a batch of rows across groups before. Its key, unless
the engine says otherwise, so every engine whose key is its route is unchanged.

`Engine::key` stays what a read waits on: Amphora's own engine (`database::Local`) keeps one key
for every command (`"database"`), so a read still waits for every write handed to its group before
it, while it routes:
- a Records transaction by the row key of every key its conditions and writes name, so a
  condition on a key in another group refuses the transaction as a write there would;
- a get by its key's row key;
- any other command (SQL, a scan, changes, a namespace's head) by none: it goes to the group
  holding position 0. SQL tables have no row key and don't move (decision "A row routes by its
  namespace, family and key"); a scan, changes and a head over a namespace whose keys are in more
  than one group need CP-T1.10's order across groups.

`Groups::read_routed` reads in the group of a key in bytes, waiting on the key the engine's reads
wait on, and `Groups::group_of` names the group of a key in bytes.

**Evidence.** `database::group_holding`, T-T1.9.R13: local databases as groups (`Groups<Local>`),
one group split by the driver through the shell while a Records transaction is written before every
action, then merged back. Each operation is done; after each, every acknowledged write reads back
through its group; while split, a transaction of two keys in one group commits, and one whose
writes, or whose condition, name a key of the other group is refused whole.

**Left.** A `Database` (the public type) over `Groups<Local>`: its writer is one store today, and
its scans, changes, heads and SQL need the answers above across groups before it can be.

**Falsified by.** A Records transaction committed with keys in two groups; a write acknowledged
through `Groups<Local>` that doesn't read back after a split or merge.

## Decision (lane split-merge-12): load from the store's meter

The planner (`plan::plan`) compares each group's share of the load with one core's share, but the
shell didn't measure the load: the lab counted its own writes. Now the shell does
(`Groups::measure`, one call a planner run):
- a group's **load** is the time its writer spent committing since the last call (the store's
  meter, `Counters::apply_us`). Time adds up across groups and weighs a costly write more than a
  cheap one, which a count of writes doesn't;
- its **load cut** is where the keys handed to it since the last call fall half each side
  (`plan::Weights`, one weight a key at its position, cut by `plan::cut`);
- its **size** is the bytes its engine says its rows hold (`Engine::bytes`, asked on its writer):
  a local database's pages in use (its pages less its free ones, at its page size), not its file's
  length, which doesn't shrink as a swept range's rows leave;
- this machine's **cores** are what the operating system lets the process run on
  (`groups::room`, `std::thread::available_parallelism`).

Each call starts the next window, so the window is the time between planner runs; the plan
compares shares, which don't depend on its length. None of this is a picked number: the split,
merge and move rules stay those of "When: from what is measured", now fed what the store measured.

The positions are kept bounded. A group's weights hold at most as many entries as the process's
memory for batches holds (decision "A batch bounded by the process's memory"), shared among this
node's groups. Past that, each pair of neighbouring entries folds into one at the first's position,
so the total stays exact and a cut still falls at a position written, at the resolution the bound
leaves. A fold halves the entries, so it runs no more than once every half-bound adds.

**Evidence.** `plan::tests`, T-T1.9.R14: a thousand weights kept to eight entries stay within eight,
their total exact, and cut with weight on each side; four single weights cut exactly in the middle.
`tests/groups.rs`, T-T1.9.R15: a group measured with nothing written has no load cut; after
sixty-four keys are written its load is above zero, its cut counts every key on the side its
position falls, and the plan on two cores splits it there; the next window starts empty. The
operations' lab (T-T1.9.L1) plans from `Groups::measure` and `groups::room`.
`database::group_holding`, T-T1.9.R17: after a split of local databases, each group's measured size
is above zero.

**Left.** A write takes the group's window lock once a batch; if that shows in a profile, the
weights can be kept per writer thread and gathered at `measure`.

**Falsified by.** A plan from `Groups::measure` that splits a group with no load or misses one with
more than a core's share; a group's weights growing past their bound.

## Decision (lane split-merge-12): a retired group's files

A merge or a move retires a group, and its files stayed on disk for good. `Groups` doesn't know
where a group's files are (its caller opens each group's engine), so it names them and the caller
deletes them: `Groups::retired_of(found)` takes the groups whose files the caller found and gives
back those retired here or shown retired by the directory routed by, and not held here. Such a
group is never opened again by this node: a restart doesn't start it and a create asked of it again
is refused (decision "Retired groups kept"). A group held here, one being made, and an id never
given out are never named, so no live file is named. The list is as long as what the caller found,
so it stays bounded. A file a store still has open (a read in flight as the group retired) may
refuse deletion on Windows; the caller asks again at its next pass, or at start, when nothing of the
group is open.

**Evidence.** `tests/groups.rs`, T-T1.9.R16 (with T-T1.9.R6): after a split and a merge back, of
groups 0, 1 and 2 only the retired group 1 is named, before and after a restart; its files deleted,
every key still reads back from its group.

**Falsified by.** A group named whose files are still read or written by this node; a retired
group's files left after the caller has deleted those named.

## Decision (lane split-merge-13): the transport between machines

A move's new group pulls from the old group's node, and a transaction across groups steps each
group's owner, through `transport::Nodes`. Until now every endpoint listened on loopback,
authenticated by a capability in a protected file beside the database: it reached another process
on the same machine, never another machine.

Now a node's endpoint (`Node::listen`) and a group's database owner (`Database::listen`) also listen
at a network address, and `Nodes::network` dials them:
- Authentication is the replicated transport's: mutual TLS 1.3 as hyper-transport's `Tls::mutual`
  builds it. Each side presents a certificate chain from the deployment's authority and verifies the
  other's against the authority's roots, and the dialer checks that the server's certificate carries
  the name it was given for that node. Key exchange is by the hybrid post-quantum groups only and
  the suites are the 256-bit ones only, as hyper-quic's `node_provider` names them; no early data (a
  first message may be a write). The TLS is hyper-tls, the rustls the replicated transport already
  vendors. Nothing rests on a shared file.
- The owner protocol runs inside the TLS stream unchanged. Its greeting's capability is exported
  from the TLS session (RFC 8446 §7.5), so the proofs bind each connection to its session and one
  greeting serves both endpoints. Frames, deadlines, the descriptor budget and the accept loop are
  the loopback endpoint's (`Owner::accept`, `endpoint::listener`).
- A network endpoint answers only what a node asks: a pull, a step or a probe. Sessions, Records and
  SQL requests stay on the loopback endpoint, and a network one refuses them.
- Each connection builds its TLS configuration from the credentials (hyper-tls drives a connection
  with its configuration borrowed mutably), checked once when the endpoint or the peers are made.
  So no connection resumes a TLS session: every pull and step is a full handshake.

Values introduced: the protocol name `amphora-owner` and the exporter label, format values.

**Evidence.** `transport::network`'s tests (T-T1.9.R18): pulls over a network address under mutual
TLS; a client from another authority, a server from another authority and a server whose
certificate names another node, each refused with no pull served; a database request refused at a
network endpoint. `xgroup::lan`'s harness over two databases' network endpoints commits with no
unknown outcome. The LAN harness (`examples/xgroup_lan.rs`) runs it between machines: `node
--listen`, and `bench` or `elle` with `--cert`, `--key` and `--roots`.

**Falsified by.** A request served to a peer whose certificate isn't under the roots, or by a node
other than the one the dialer named; a network endpoint serving a database session.

**Left.** One connection a request, each a full handshake: if the LAN runs show the handshake
dominating a step's or a pull's time, connections are kept and reused. The coordinator's numbers
decide it.

## Decision (lane split-merge-15): the size cut from the B-tree's middle key

The planner splits a group whose size is more than one core's share of the whole at its size cut
(`GroupLoad::by_size`), but the shell gave none, so a group too big for its share and with no load
was never split. Now `Groups::measure` asks each group's engine for one (`Engine::size_cut`, on its
writer, with its size). A local database reads it from its position index (`__amphora_positions`)
alone: the root page of that index's B-tree, read through the engine's pager in a transaction of its own, and its middle cell's key.
- A B-tree keeps every leaf at one depth and splits a full page into two halves, so the root's
  children hold about as many keys each. The middle cell's position cuts the keys about in half,
  and the weight on each side is the root's children before and from it (a root that is a leaf:
  its cells). The planner needs weight on both sides; the numbers are counts, not bytes.
- It reads one page whatever the rows, on the group's writer, so a measure holds the writer about as
  long as a point read does, never as long as a scan.
- The page's layout is SQLite's file format (§1.6, "B-tree Pages"; §2.1, "Record Format"), which the
  engine keeps: format values, none picked. A page it doesn't know, or a root with too few keys to
  cut, gives no cut, and the group splits by its load alone as before.

**Evidence.** `database::group_holding`, T-T1.9.R19: a local database made a group's has no size cut
with one key; with eight keys, and again with more keys than one page of the index holds, its cut
has weight on each side and keys on each side.

**Left.** The cut counts keys, not their bytes: a group whose large rows sit on one side is cut by
count. If a lab shows cuts far from the middle of the bytes, the root's children can be read too
(one level, at most the root's fan-out of pages), weighing each by its cells.

**Falsified by.** A size cut with no key on one side; a measure that reads more than the root page
of the position index for it.

## Decision (lane split-merge-18): reads across groups by commit stamp

Each group counts its own revisions, so once a namespace's keys are in more than one group a
revision orders one group's writes only, and a scan, the changes and the head went to one group
(decision "The routing key is bytes"). Ada's decision (2026-11-22, 07:17Z) is that a revision
across groups is the cross-group timestamp, the one the session tokens use. Now a database handed
the groups' coordinator (`Database::across`, the optional `Cluster` agreed with lane xgroup-sql-6)
reads its namespaces across every group, ordered by each revision's commit stamp:
- The stamp is the backup's hybrid logical clock (`backup::Marks`; Kulkarni et al., "Logical
  Physical Clocks", OPODIS 2014), which the cross-group steps already carry from group to group
  (T-T1.12.X2), so a commit made after another, by any path of steps, is stamped after it, whatever
  the two machines' clocks read. A backed-up writer takes a stamp for each revision as its commit
  writes it (`Marks::next`) and keeps it beside the revision (`__amphora_rev_stamps`).
- A read takes a stamp from every group, and its cut is the latest; every group then observes the
  cut, so each commit it stamps from then on is later; then one call on each group's writer reads as
  of the cut, after every commit that took its stamp before. The cut is closed in every group: no
  revision is ever made at or before it later, so a cursor at the head never passes a change, and
  the cut holds every write answered before the read began.
- `head` is the cut. `changes` are every group's after the cursor through the cut, in stamp order;
  a group with more than the limit bounds the page at its last stamp returned, and no page cuts a
  stamp. `scan` reads each group as of its newest revision at or before the cut (or a stamp asked
  as a snapshot), merged by key. The revision answered is the stamp.
- A group must stamp its commits (opened backed up) and be in this process; otherwise the read is
  refused, typed, naming the group.

**Evidence.** `database::across`, T-T1.9.R20: two backed-up groups, the second's clock 500
seconds behind the first's, rows written in turn through their coordinator; the changes across
them come in the order written, in pages of one alike, a scan merges them by key, and a row written
after the head is stamped past it.

**Left.**
- One candidate is built (now both, behind a switch: decision "Decision (lane split-merge-19):
  the read point, A/B"). Its rival is the earliest of the groups' stamps, with no observe: no
  group's clock is pushed forward, but the head trails by the widest skew between the groups'
  clocks, and a write a group with a clock ahead just answered is missing from a read begun after
  it. They want a switch and the lab's numbers (head latency p50/p99/p99.9, how far the head
  trails, writes missing from a read begun after them, at 1 to 4096 groups) before either is kept.
- A revision made before its group stamped, or moved in from another group, has no stamp: a scan
  answers it at 0, and the changes refuse it. The copy path doesn't move the stamps with the rows
  yet. Moved rows done: decision "Decision (lane split-merge-19): a moved row carries its commit
  stamp".
- Compaction keeps every stamp, one row a revision: it must trim the stamps of the revisions it
  took, within its bounded steps, before this is bounded. Done: decision "Decision (lane
  split-merge-19): compaction trims the commit stamps".
- `get`, `commit`, `changed` and `wait` still answer from this database alone; groups on a node are
  read through their own endpoint once it answers Records.

**Falsified by.** A change across groups answered after one that was written after it; a change
made at or before a head answered earlier; a page that cuts a stamp.

## Decision (lane split-merge-19): compaction trims the commit stamps

Every resource is bounded, and `__amphora_rev_stamps` held one row a revision for good. Now
compaction trims it in the same page-fenced steps as the versions (`across::trim`, called from
`compaction::step`): a cutoff is complete only once its versions are and the stamps they leave are.
- A stamp is kept while any version of its revision is, in any family: a scan across groups answers
  a row's revision as its stamp, and a row compaction keeps can be old.
- The newest stamp at or before the feed is kept as well: it is the horizon a refused read of the
  changes is told, and it keeps `through` exact. A cursor at or past it finds the revisions as
  before; one older finds a revision below the feed, which is refused as compacted, as before.
- The sweep goes in rounds, each through the stamp kept when it began, its cursor in
  `__amphora_stamp_trim` (made lazily in the step, as compaction's own state is), so it never
  holds more than one stamp's work and resumes after any step. A round walks the revisions kept
  below the feed, as the version pass walks the versions below its cutoff, and finds those whose
  versions moved out to another group as well as those compaction dropped.
- Whether a revision is still kept is one seek of each of its namespace's families in the feed
  index, so commits pay nothing more (no index on revision alone).

So the table holds at most one stamp a revision with a kept version, plus one, plus the revisions
not yet compacted, the same bound as the versions.

**Evidence.** T-T1.9.R21: one backed-up database, 600 commits each overwriting the next of 8 keys,
compacted to the head after every 50; after each compaction every revision with a kept version is
stamped, and the stamps number at most the kept revisions plus one (8 or 9, not the commits so
far).

**Falsified by.** A stamps table that grows with the commits under compaction; a kept row whose
stamp is gone; a read of the changes after a trimmed stamp that is answered rather than refused.

## Decision (lane split-merge-19): the read point, A/B

Two ways to take a read's cut across groups are built, behind a switch (`ReadPoint`, chosen by
`Database::across_at`; `Database::across` takes the control). Each takes a fresh stamp from every
group, and each cut is closed: a group stamps all it makes from then on after its own fresh stamp,
so after either cut, and a cursor at either head never passes a change.
- `Latest`, the control: the latest of the stamps, which every group then observes. A read holds
  every write answered before it began. Its cost is the push: a second lock of every group's
  clock a read, and a group whose clock lags has its stamps held at the pushed clock (counted in
  the marks' `held_back`) until its own clock passes.
- `Earliest`, the rival: the earliest of the stamps, observed by none, so no clock is pushed. A
  write answered by a group whose clock runs ahead of the slowest is missing from reads begun
  after it, until the slowest clock passes its stamp: the head trails by the widest skew between
  the groups' clocks, not by a quiet group (each group's fresh stamp is its clock's now).

Each cut emits a trace event (`read_point_cut`: the point, the groups, and how far apart their
clocks read), which is both what the latest point pushes the slow groups by and how far the
earliest point's reads trail. Neither is kept until the lab's numbers decide.

The lab, `database::across::tests::lab_read_point_a_b`, forces each failure mode: many groups for
the push, and one group whose clock lags the rest for the staleness. Each round writes a row in
every group, then reads one page of the changes from the last cursor; it prints the read's and the
cut's latency (p50, p99, p99.9), the rows answered before the read that the reader has not yet
seen (a backlog past one page counts too), and how far its head trailed the newest stamp. The run of record (the
coordinator's, on one machine for both candidates):

    AMPHORA_AB_GROUPS=2,16,128 AMPHORA_AB_ROUNDS=2000 AMPHORA_AB_LAG_NS=1000000000 \
      cargo test -p amphora --locked --release --lib -- --ignored --nocapture lab_read_point_a_b

The lag is the scenario's input, not a tuning: it stands for a machine whose clock is a second
behind, and the staleness the rival shows scales with it.

**Evidence.** T-T1.9.R22: two groups, the second's clock 500 seconds behind; a row written in the
first is missing from a read at the earliest point begun after it, whose head is behind the row,
and held by one at the latest point; both points' heads are closed.

**Falsified by.** A read at the latest point missing a write answered before it began; a change
answered at or before a head either point answered; the lab showing the push's latency growing
faster than the reads' own one call a group.

## Decision (lane split-merge-19): a moved row carries its commit stamp

A version moved in from another group keeps the revision it had there (so a read at any revision
answers the same in the new group), and that number says nothing here: it can be the number of one
of this group's own revisions. So a moved row's place in the order across groups must come with it.
- The copy path sends each version's commit stamp after its versions, in the same `rows` bytes
  (`group::moved`): the versions first, as before, then one stamp a version (none for one its
  sender had no stamp for). A reader of the versions alone stops after them, so the format grows
  without a new field.
- The importer notes each version it takes with its stamp (`__amphora_moved_stamps`, by namespace,
  family, key and revision, indexed by stamp) and observes the newest, so every commit it makes
  after is stamped after the rows it took.
- A scan answers a moved row's revision as its own stamp. The changes read a group's own versions
  by revision, as before, leaving out the moved ones, and the moved ones by stamp, and merge the
  two by stamp; a side that had more bounds the page at its last stamp, as the groups do.
- A version moved in without a stamp (from a sender that carried none) has no place in the order:
  the changes are refused, typed, saying so, rather than answered without it.
- The notes go with their versions: compaction deletes a version's note with it, and a key moved
  out or swept deletes its notes.

**Evidence.** T-T1.9.R23: two groups with revisions 1 to 3 each, stamped 10, 30, 50 and 20, 40,
60; the first's keys moved into the second. Each moved row answers its own stamp; the changes
interleave by stamp, after a stamp the rows after it, two at a time the first two with more; the
same rows moved without stamps into a third group make its changes refused.

**Left.** A scan as of an older stamp still picks each group's versions by its own revision, so a
moved row's version is chosen by its old group's number there; the scan at the cut is exact. Done
by lane split-merge-20: "Decision (lane split-merge-20): a read as of a stamp places moved rows by
their stamps".

**Falsified by.** A moved row answered with the stamp of this group's own revision of the same
number; a moved row missing from the changes, or answered twice; changes answered without a moved
row that has no stamp.

## Decision (lane split-merge-19): one key and what changed, across groups

`get`, `changed` and `wait` on a database handed the groups' coordinator now read across groups, as
`scan`, `changes` and `head` do, each revision its commit stamp.
- `get` reads only the group the key's row is in (the cluster's route of its row key). As of a
  fresh stamp of that group (Linearizable): the group's writer runs the read after every commit
  that took its stamp before, so it holds every write of the key answered before it began. As of a
  stamp asked (Snapshot), which that group first observes, so none of its later commits is stamped
  at or before it, and the answer at that stamp never changes. No other group is read and no other
  clock is pushed, at either read point: one key lives in one group.
- `changed` takes the cut at the read point, as `changes` does, and answers the newest stamp of a
  change to the family after the cursor through the cut in any group, its own versions or moved
  in; none while there is none. A compacted cursor, or a version moved in without its stamp, is
  refused as `changes` refuses it.

**Evidence.** T-T1.9.R24: two groups, the second's clock 500 seconds behind; each key read across
them answers its row with its stamp as its revision, a key never written none, a key as of just
before its stamp none and as of its stamp the row; what changed after nothing is the newest stamp,
after the head none, and after a later write its stamp, past the head. T-T1.9.R25: a wait across
two groups after the head, while a row is written in the second, answers that row's stamp, as
`changed` does; a wait with nothing written is refused `Timeout` at its deadline.

- `wait` registers one waker in every group's publisher (`Changed::watchers`, bounded as a watch
  is) before its first check, so a change any group publishes after it wakes the wait: no timer,
  only the caller's deadline. The check reads each group through `call_internal`, an
  `Operation::Call`, and every Call wakes every watcher (a Call may write), so after a wake the
  wait first compares each group's published newest revision of the family with what it read
  before the check, and reads again only once one moved: its own reads park it again.

**Left.** `commit` still answers from this database alone. A commit across groups goes through
the coordinator (`Cluster::commit`), but its conditions name revisions, which across groups are
stamps, and its answer carries no stamp yet. Calls that wake only when they wrote would spare a
waiter the wakes of reads.

**Falsified by.** A get across groups missing a write of the key answered before it began; a get
as of a stamp whose answer changes later; `changed` answering none while `changes` after the same
cursor answers a change.

## Decision (lane split-merge-20): a read as of a stamp places moved rows by their stamps

A scan or a get across groups as of a stamp asked to each group for its newest revision stamped
at or before it, then read that group as of that revision. A version moved in keeps its old
group's revision number, which counts the old group's commits, not this one's: as of an older
stamp it was taken when its number was at or below the revision (though stamped after the read),
and left out when its number was above it (though stamped before). A row moved after the read's
stamp, from a group that wrote it before, was missing or answered at the wrong version.
- Each group now picks each key's version by stamp: a version made here by its revision (at or
  below the newest revision stamped at or before the read's stamp, which is the same as its own
  stamp being at or before it), a version moved in by the stamp it carried. One query a page, the
  same four shapes as a group's own scan, the cursor and the upper bound outside the choice.
- A key's versions rise in stamp as they rise in revision: a key moved in is dropped and taken
  whole, and the group's head is raised past its revisions and its clock past their stamps, so
  every version the group then writes of it is later in both. So the newest version in the read
  is the key's row as of that stamp.
- The scan at the cut and the get at a fresh stamp read the same way, so a row moved in after
  the cut was taken but before the group's read ran (stamped after the cut by its old group) is
  left out of the read, as a write made there then would be.
- A version moved in without a stamp has no place in the order, so a scan or get as of any stamp
  is refused while one is here, as the changes are. A read whose revision compaction took is
  refused `Compacted`, the horizon a stamp.

**Evidence.** T-T1.9.R26: an old group writes a1 at 10, a2 at 30 and a1 again at 50 (its revisions
1 to 3), a new one b1, b2, b3 at 20, 22, 24 (its own revisions 1 to 3); the old group's keys move
into the new one, which then writes b1 at 70 and the moved a2 at 80. Scanned and read key by key
as of 5, 15, 25, 35, 55, 75 and past every stamp, each read holds exactly the versions stamped at
or before it: at 15 a1 alone, though the new group had no revision yet; at 25 a1's first value and
the b-keys, not a2 nor a1's second, whose old numbers are at or below the new group's revision;
at 55 a1's second. Pages of two answer the same.

**Left.** Compaction still takes a moved version by its old revision number, against this
group's own revisions; a read as of a stamp that compaction passed that way can miss it.

**Falsified by.** A read as of a stamp holding a version stamped after it, or missing one stamped
at or before it that is still kept; a key answered twice in a page.

## Decision (lane split-merge-20): conditions across groups name commit stamps

A transaction across groups (`xgroup::Txn`) now carries conditions, as a Records transaction
does: each a key and the commit stamp its newest version must be at or before (none: the key must
have none). A revision counts one group's commits only, so across groups a condition names a
stamp, the one a read across groups answered as the row's revision (`get`, `scan`, `changes`) or
any later one, such as a head: it holds while nothing was written to the key after it.
- The condition is checked in the key's group as its locks are taken, in the same step's one
  commit, and the key is read-locked, so it stays as checked until the transaction resolves. A
  failed one locks nothing and answers `Reply::Unmet`; the coordinator aborts the transaction as
  it does on a conflict, `Why::Unmet`, under either protocol (Parallel Commits' staging record
  turns aborted first).
- The wire grows only: a group with a condition gets the new `Step::LockIf`, after every other
  step; a group with none still gets `Step::Lock`, so a transaction without conditions sends what
  it sent before. `Reply::Unmet` and `Why::Unmet` come after every other variant.
- In one group (no coordinator step) the same check runs in the group's one transaction.
- Only a Records row has stamps: a condition on a key-value row is refused before any step.
- A row whose stamp isn't known (made before its group stamped its commits) reads as 0, as reads
  across groups answer it.

**Evidence.** T-T1.9.R27 on the simulator's tablet: a lock step conditioned on a key as of a
stamp before its last write is unmet with nothing locked; one whose conditions hold read-locks
their keys beside its writes, and a write lock on such a key is then refused; a lock held out
comes before a condition. Under two-phase commit and Parallel Commits: two backed-up groups, the
second's clock 500 seconds behind. A commit across both conditioned on a row as of a stamp before
its last write is aborted on that row with none of its rows written; conditioned on the stamps
reads answered and on a key absent, committed; on a key absent that is there, or present that
never was, aborted on it. In one group the same. A condition on a key-value row is refused.

**Left.** `Records::commit` on a database handed the cluster still commits in this database
alone: its answer is a revision, and across groups that must be the commit's stamp, which the
coordinator can't answer yet. Each participant stamps the transaction's rows as it resolves,
after the client heard (both protocols answer before the resolutions), each by its own clock; so
the rows of one transaction carry different stamps, none known when the answer goes out, and a
read across groups can see one group's rows of it and not another's. One commit stamp needs the
participants to write the rows at a stamp fixed before the answer (the largest of stamps the lock
steps answer, carried in the resolutions), and reads at a cut past a held lock's stamp to wait for
its resolution, or the stamps within a group no longer rise with its revisions. That is the
coordinator's change, and the field it fills is `Answer::Committed`'s. Lane xgroup-sql-10's
`Answer::Committed::at` is not that stamp: it is the newest closed time of the groups touched, in
microseconds, from replicated groups' session tokens (none for groups without one), while the
stamps reads across groups answer and conditions name are the backup's clock, in nanoseconds, on
backed-up groups. A condition compared with it would compare two clocks.

**Falsified by.** A commit across groups committed while a condition's key was written after the
stamp named; one aborted while every condition held and no lock conflicted; a write to a
condition's key landing between the check and the resolution.

## Decision (lane split-merge-21): one clock, one commit stamp

Ada's decision (2026-11-22): the commit's revision across groups is the cross-group hybrid logical
clock's timestamp, the same clock as the read-your-writes tokens. Before it there were two: the
tokens' closed times, in microseconds, from replicated groups; and the backup's clock, in
nanoseconds, behind the stamps reads across groups answer. And each group stamped its own rows of a
transaction by its own clock as it resolved it.
- **The clock and its unit.** Microseconds since the Unix epoch, a hybrid logical clock (Kulkarni
  et al., "Logical Physical Clocks", OPODIS 2014): each stamp the later of the clock's reading and
  one past the last stamp made or taken in. A backed-up group's clock is its writer's
  (`Marks::next_micros`: the backup clock read up to the microsecond its reading ends, past every
  microsecond stamp made or seen, nanosecond ones read so too, so a group's stamps rise strictly
  and a cut at one is closed); a replicated group's
  is its closed time, the tokens' (lane xgroup-sql-11 reads it for its lock replies). One clock
  in one unit, two sources by the group's kind, because a standalone group has no log and so no
  closed time (its session token is none), and every read across groups runs on backed-up
  standalone groups: with the closed time alone, every transaction across them would commit with
  no stamp. `Database::cross_clock` reads the latest group clock. A lock reply carries the reading
  recorded with the locks when the writer published them.
  `Database::observe_clock` takes a carried stamp in either way (a replicated owner proposes past
  it), the receive rule each step runs first.
  The stamp
  table (`__amphora_rev_stamps`), the cut, a get's fresh stamp, the moved rows' stamps and the
  stamp a coordinator carries between steps (`xgroup::sql::step`, taken in with
  `Marks::observe_micros`) are all of it. The backup's own marks stay nanoseconds: they are restore
  points, not an order across groups.
- **One stamp a transaction.** `Step::ResolveAt` (after every other step) resolves a transaction at
  its commit stamp: each row it wrote, in every group, is stamped that one stamp, and the group's
  clock takes it in, so its later commits are stamped after. The coordinator chooses it at or past
  every group's lock stamp (lane xgroup-sql-11: the latest of the lock replies' clocks, also
  `Answer::Committed`'s `at`). `Step::Resolve` stays for a coordinator that has no stamp.
- **Rows placed by their own stamp.** A revision that resolves a transaction carries the stamp its
  coordinator chose, which can be older than revisions before it in that group, so stamps no longer
  rise with revisions. A read as of a stamp takes each version by its own stamp (its revision's, or
  the one it carried in from another group), never by revision order; `through` bounds the prefix
  of revisions all stamped at or before the read by the oldest stamped after it. One key's versions
  still rise in stamp: while a lock holds the key nothing else writes it, the commit stamp is past
  the lock stamp, which is past every earlier version's, and the clock takes it in as it resolves.
- **A read past a held lock's stamp waits.** Each group records a transaction's lock stamp
  in `__amphora_xg_lock_at` when it publishes the lock step, after taking in the coordinator's
  carried stamp. A get or scan as of a stamp at or past a write lock's stamp in its range can't answer:
  the commit stamp may be at or before it. It waits for the lock's resolution and reads again. One
  before the lock's stamp never waits: the commit stamp is past it. The wait is event-driven: at
  first on the group's change event and its count of resolutions; since lane split-merge-22, on the
  held row's own waiter list (below). `Timeout` at the read's deadline.
- **The change feed** (`changes`, `changed`, so `wait`) takes a group's own versions by their
  revisions' stamps in the range, not by a range of revisions, and waits as a scan does on a write
  lock anywhere in the family whose stamp is at or before its cut: otherwise its rows could land
  later at a stamp behind a cursor the reader has passed.

**Evidence.** Not yet run (kiln was down; nothing compiled). T-T1.9.R28 on two backed-up groups, the
second's clock 500 seconds behind: a transaction locks a row in each, resolves in the first at the
latest stamp the groups answered; the first group answers its row at that stamp, the second's read
as of it is held by the lock, its read as of the head before the locks isn't; a scan across both as
of the stamp, begun before the second resolves, answers both rows at the one stamp, as do the
changes after the head before the locks; the second group's next commit is stamped after it. On the simulator's group: one transaction's keys carry the
one stamp in both groups, each group's next write a later one.

**Left.** The scan waits on a lock anywhere in its range, not only in
the page it answers (lane xgroup-sql-11's W10 narrows to the page). The wake is per group, not per
lock (lane xgroup-sql-11's `WaitOnLock` rings a row's own waiters; once merged, these reads can use
it). A replicated group takes a step's carried stamp in (its owner proposes past it, so its closed
time after the step is later), but its Records rows are not in the stamp table: reads across groups
still refuse a group that isn't backed up. Stamping them by the entry's closed time, the same on
every member, puts them in the order. Recovery resolves with
`Step::Resolve`: it has no commit stamp, so its rows take each group's own; the lock stamps it
would need are kept (`__amphora_xg_lock_at`). `Records::commit` across groups waits on both sides
on one branch. Stamp tables written before this change hold nanoseconds: none is deployed.

**Falsified by.** A read across groups answering a transaction's rows in one group and not another;
one transaction's rows answering two stamps; a read as of a stamp before a lock's stamp waiting; a
group's commit after a resolution stamped at or before its commit stamp.

## Decision (lane split-merge-22): Records::commit and recovery on the one stamp

The two sides of the one stamp (lane split-merge-21's rows and reads, lane xgroup-sql-11's
coordinator) are now one branch, and three pieces of split-merge-21's "Left" are done.
- **`Records::commit` across groups.** A namespace over `Database::across` commits through the
  coordinator (`xgroup::sql::commit_stamp`) and answers `Answer::Committed`'s `at`: the latest
  clock the lock replies carried, the stamp the coordinator resolves every group at
  (`Step::ResolveAt`, lane xgroup-sql-12), so the revision it answers is the one reads across
  groups give its rows. Its conditions are carried into the lock steps (`commit_records` refused
  them): `Cond::At`'s `rev` names a commit stamp, as reads across groups answer them, and holds
  while the row's newest version is at or before it; `Cond::Absent` while it has none. A failed one
  is refused `Conflict` on its row and writes nothing. A standalone backed-up group uses its
  writer clock and a replicated group uses its closed time. A single-group commit reads the group's
  clock after it commits and answers a stamp at or past its rows.
- **Recovery resolves at the one stamp.** Recovery sent `Step::Resolve`, so a recovered
  transaction's rows took each group's own stamp, and one that some groups had resolved at the
  coordinator's stamp ended with two. The stamp is now kept where a recovery looks:
  - a decision with a stamp is `Step::DecideAt`, which keeps it with the anchor's record. Under
    two-phase commit the decision lands before any resolution, so a recovery that finds it decided
    (`Step::RecoverAt`, answered `Reply::DecidedAt`) resolves every group left at it;
  - each group keeps the stamp it resolved a commit at (`__amphora_xg_commit_at`, forgotten below the
    coordinator's floor with the done rows). Under Parallel Commits the resolutions go out with the
    explicit commit, so a recovery that finds the record still staging asks each participant
    (`Step::PreventAt`, answered `Reply::PresentAt`) for that stamp, or its lock stamp while it
    holds its locks. The stamp is the resolved one if any group resolved it (they all resolved at
    the same one). If only locks survive, their largest recorded vote is exactly the stamp the
    client heard. Recovery stores it in the decision.
  The new steps and replies come after every existing one; the plain ones stay for a coordinator
  whose groups keep no clock.
- **Held reads wake for their own row.** A read across groups held by a lock (get, scan, the
  change feed) waits on the waiter list of the row it met (`xgroup::sql::held_at` answers the
  first held row), rung when the writer publishes the resolution that drops that row's locks,
  as a Records get under `LockedReads::WaitOnLock` does; a replicated group's reads wait on its
  change event. The group's resolution counter is gone, and with it the wake every resolving step
  sent to every held read.

**Publication and recovery (T-T1.9.R28/R30).** Each participant persists one vote for its
transaction in `__amphora_xg_lock_at`, in the WAL commit that makes the locks visible. After a
standalone lock call has taken its last lock, the writer reserves its publication stamp under the
group clock and holds the clock through COMMIT. A snapshot that sampled the clock while the locks
were still invisible therefore precedes the vote. On each replicated member the same WAL
transaction installs the lock pages, records the entry's final closed time and stores that time as
the vote. This includes a proposal whose time the preceding entry lifts. A refused proposal
creates no vote. The lock delta has its own Raft entry prefix and carries the transaction ID
before the existing page encoding. Read-set validation treats this entry as opaque because apply
also writes the vote. The transport carries the vote in the existing stepped reply.

After the call the participant reads its durable vote locally. Later writes can advance the clock
carried to the next step while the vote stays fixed. Parallel Commits answers after one round of
locks. If the coordinator then crashes before sending any decision or resolution, its successor
gets the same votes from `PreventAt`, chooses their maximum and writes every Records row at that
stamp, including rows on a replicated-only group.

**Evidence.** T-T1.9.R30 exercises votes of 30, 50 and 40, a client answer of 50, and recovery
before any decision or resolution. The storage tests open a snapshot at 25 while a lock is
unpublished, publish it at 50, and reopen the writer. They also apply a proposal stamped 21 after
closed time 49 on two replicas and reopen them after closed time reaches 90. Both retain vote 50.

At the edges (lane D5, `xgroup/tests/lock_edges.rs`): the crash after every write, truncation and
flush around a lock, its vote and its resolution, the process's (every write kept) and the machine's
(what a flush covered), on a standalone backed-up group and on a replicated member that applies its
log again: the lock and its vote come back together or not at all, the vote the one the reply
carried, and never neither once the flush the reply waits for ended. Replies and a recovery's answers
in each of their six orders and each twice; the first incarnation's decision and resolutions come
late at an older stamp, fenced. Each of the eight sets of groups a resolution landed in, the decision
landed or lost. A participant that keeps no clock, whose vote is none and whose rows take the
others'. A participant that can't finish, refused before any lock (xgroup.md, "Over the transport").
Each step's, reply's, frame's and entry's bytes as they were: the wire and the log only gain
`LOCK_DELTA`'s prefix.

**Falsified by.** A `Records::commit` across groups answering a stamp its rows don't carry; a
condition naming a stamp at or past its row's newest version failing, or one before it holding; a
recovered row whose stamp differs from the client answer, even when all recovered rows agree;
a read held by one row's lock woken by another row's resolution.

## Decision (W17C): Multi-Raft horizontal replicated group router (`ReplicatedGroups`, CP-T1.8, CP-T1.9, CP-T1.10)

A single Raft group funnels every write on a 3-node cluster through one Raft leader and one Raft
log. `groups::ReplicatedGroups` (`crates/amphora/src/groups.rs`) joins Amphora's existing
single-group replicated engine (`Database::open_replicated_with_policy` / `ReplicaHandle`),
position-based range directory (`reshard::directory::Directory`, `groups::even`), authoritative
per-group span holdings (`reshard::holding::Holding`), leader placement
(`placement::shard_manager::rebalance`), and cross-group atomic coordinator (`xgroup::sql::Cluster`)
into one horizontal Multi-Raft write router with zero changes to `database/replicated.rs` and zero
new optimization toggles.

- **Topology and balanced leadership.** `ReplicatedGroups::open` creates `N` independent 3-node
  Raft groups (`GroupId(0)..GroupId(N-1)`) under `<data_dir>/node-<id>/group-<g>/{state.db, raft.log}`
  covering `Span::ALL` via `groups::even`. Once initial elections settle (`ReplicaHandle::wait_leader`),
  `rebalance_leaders` runs `placement::shard_manager::rebalance` over live host capacities
  (`MachineProfile::current`) and executes every `RebalanceAction::TransferLeader` via
  `ReplicaHandle::transfer`, placing exactly `N/3` leaders on each of the 3 nodes (for `3 | N`).
- **Event-driven lock-free relay.** Each group runs one relay thread (`amphora-mraft-<g>`) woken
  by `ReplicaHandle::listen(Waker)` through a lock-free `AtomicU64` wake bitmask plus
  `OnceLock<Thread>` (`SeqCst` shutdown fence), draining up to `ReplicaHandle::outgoing_bound()`
  (zero picked constants) and delivering asynchronously via `ReplicaHandle::admit_receive` so both
  followers process `AppendEntries` in parallel without head-of-line blocking or timers.
- **Direct single-group fast path and stale-directory safety.** `ReplicatedGroups::router()` hands
  each caller a lock-free `GroupRouter` snapshot (`Arc<Directory>` + `Arc<[Arc<ReplicatedGroup>]>`).
  Single-key / single-group Records (`put_record`, `get_record`, `commit_records`) and SQL
  (`execute_routed`, `query_routed`) route by `reshard::position_of(key)` directly to the owning
  group's `cached_leader` with zero cross-group coordination; every call validates the target
  group's authoritative `Holding` and refuses stale/fenced routes with typed
  `Refused::Away(Away::Fenced(_) | Away::Elsewhere)` and multi-group single-group batches with
  `Refused::Groups`. Only `Refusal::NotLeader` refreshes leadership via `wait_leader` and retries;
  `Refusal::UnknownOutcome` is never silently retried.
- **Cross-group atomic transactions.** `ReplicatedGroups::open_xgroup` prepares all `N` real
  replicated group leaders and opens `xgroup::sql::Cluster` (`AnswerAt::Resolved`,
  `OnRefused::Retry`) backed by the same `Directory` hash routing so multi-group transfers commit or
  abort atomically under 2PC or Parallel Commits.

### Evidence (`multi_raft_scale`, release build, 2026-12-12)

Hardware: Apple M5 Max (18 cores, 128 GiB RAM, single shared APFS NVMe SSD, macOS arm64; host
load average `5.06` alongside parallel lane work; `ulimit -n 8192`). All 4 tests in
`crates/amphora/tests/multi_raft_scale.rs` pass (single-group routing + `3/3/3` leader spread +
`Refused::Away`/`Refused::Groups`, concurrent 3-group 2PC transfer sum conservation, 6-group
failover + node restart + leader rebalance with zero lost writes, and `N = 1, 3, 9, 18` scaling).
Raw JSONL metrics saved at
`/Users/adalundhe/.astack/amphora/logging/metrics/w17c_multi_raft/scaling.jsonl` (`3 s` steady-state
window per point, post-run `SELECT COUNT(*)` verified across every group):

| Durability | Mode | `N` | Writers/group | Leaders (n1/n2/n3) | Commits/s | Rows/s | p50 (ms) | p99 (ms) |
|---|---|---:|---:|---|---:|---:|---:|---:|
| `Replicated` (3 fates, span 2) | `single_row` | 1 | 16 | 0 / 0 / 1 | 820.5 | 820.5 | 19.1 | 56.3 |
| `Replicated` (3 fates, span 2) | `single_row` | 3 | 16 | 1 / 1 / 1 | 1,346.6 | 1,346.6 | 36.9 | 104.7 |
| `Replicated` (3 fates, span 2) | `single_row` | 9 | 16 | 3 / 3 / 3 | 1,346.7 | 1,346.7 | 90.9 | 352.5 |
| `Replicated` (3 fates, span 2) | `single_row` | 18 | 8 | 6 / 6 / 6 | 874.5 | 874.5 | 136.4 | 485.4 |
| `Replicated` (3 fates, span 2) | `batch64` | 1 | 8 | 0 / 0 / 1 | 344.2 | 22,027.3 | 22.4 | 54.1 |
| `Replicated` (3 fates, span 2) | `batch64` | 3 | 8 | 1 / 1 / 1 | 457.9 | 29,303.2 | 51.0 | 123.8 |
| `Replicated` (3 fates, span 2) | `batch64` | 9 | 8 | 3 / 3 / 3 | 568.6 | 36,388.6 | 112.7 | 339.9 |
| `Replicated` (3 fates, span 2) | `batch64` | 18 | 4 | 6 / 6 / 6 | 298.2 | 19,082.7 | 213.2 | 640.3 |
| `Persisted` (disk quorum) | `single_row` | 1 | 16 | 0 / 0 / 1 | 377.1 | 377.1 | 42.0 | 80.8 |
| `Persisted` (disk quorum) | `single_row` | 3 | 16 | 1 / 1 / 1 | 532.4 | 532.4 | 78.3 | 181.6 |
| `Persisted` (disk quorum) | `single_row` | 9 | 16 | 3 / 3 / 3 | 577.8 | 577.8 | 226.1 | 526.9 |
| `Persisted` (disk quorum) | `single_row` | 18 | 8 | 6 / 6 / 6 | 262.2 | 262.2 | 454.7 | 1,377.2 |
| `Persisted` (disk quorum) | `batch64` | 1 | 8 | 0 / 0 / 1 | 177.7 | 11,374.4 | 44.2 | 83.2 |
| `Persisted` (disk quorum) | `batch64` | 3 | 8 | 1 / 1 / 1 | 193.1 | 12,361.3 | 118.5 | 231.8 |
| `Persisted` (disk quorum) | `batch64` | 9 | 8 | 3 / 3 / 3 | 213.6 | 13,670.0 | 305.3 | 620.4 |
| `Persisted` (disk quorum) | `batch64` | 18 | 4 | 6 / 6 / 6 | 106.7 | 6,831.0 | 593.1 | 1,338.3 |

### Dominant wall & Wave 18 integration seams

The single-host 3-node table exposes two exact physical limiters — NOT routing or lock contention:

1. **`F_FULLFSYNC` amplification (`3 * N` independent Raft logs on one SSD).** At `N = 18`, 54
   independent `raft.log` files call `F_FULLFSYNC` concurrently against one APFS NVMe flush queue,
   stretching `Persisted` p50 from `42 ms` (`N = 1`) to `455 ms` (`N = 18`) and causing throughput
   to roll over past `N = 9`. **Wave 18 lever:** a shared per-node group-commit Raft WAL
   (multiplexing all `N` groups hosted on one node into one `hyper_log` flush cycle, collapsing
   `18` per-node / `54` host barriers into `1` per node).
2. **`leader_log_busy()` coupling `Durability::Replicated` to background `raft.log` disk flushes.**
   Even under `Durability::Replicated` (where followers acknowledge from RAM once `spanning = 2`
   fates hold the entry), `database/replicated.rs` `leader_log_busy()` currently gates the next
   `Actor::gather` wave on `self.replica.in_flight() > 0`, making every `Replicated` wave wait for
   the leader's local `raft.log` `F_FULLFSYNC` (`19 ms` at `N = 1` -> `136 ms` at `N = 18`, roughly
   half of `Persisted` because only the leader's local flush gates the wave). **Wave 18 lever:**
   decouple `Durability::Replicated` wave admission from background local log persistence once
   quorum RAM fates confirm the preceding entry, reducing wave RTT from `19–136 ms` to sub-ms and
   unlocking linear core scaling toward `100k–1M+` replicated writes/sec across `N = 1..18` groups.
3. **`PgRuntime` Multi-Raft seam.** `daemon.rs` currently attaches one `postgres.db` +
   `postgres-raft.log` Raft group to `PgRuntime`. Routing partitioned PG tables/schemas through
   `ReplicatedGroups` (`GroupRouter` for single-group statements, `open_xgroup` for cross-group
   transactions) over the shared per-node WAL brings horizontal Multi-Raft scaling directly to the
   PostgreSQL 19 wire server.

**Falsified by.** Uneven leader distribution (`max - min > 1`) after `open` or `rebalance_leaders`;
a stale directory or fenced holding admitting a write instead of returning `Refused::Away`; a
cross-group 2PC transfer violating sum conservation; any committed write lost across leader
failover or node restart; or leaked relay threads/FDs after dropping `ReplicatedGroups`.

## Decision (W18B): Shared Per-Node `hyper_log::Log` Multi-Group WAL & Pipelined `ReplicatedGroups` (`CP-T1.8`, `CP-T1.9`)

`hyper_log::Log` (`vendor/hyper-raft/crates/hyper-log/src/lib.rs`) is already a shared per-device
multi-group Raft WAL: one `Log<DeviceFile>` per node serves any number of isolated `GroupLog`s on
two threads total, gathering updates from every group hosted on that node into one frame and one
`F_FULLFSYNC` barrier (`mantle docs/design/raft-log.md §3`). Opening `3 * N` separate `raft.log`
files (`54` at `N = 18`) serialized 54 independent `F_FULLFSYNC` streams on one SSD and caused the
`N = 18` rollover above.

### Architecture

Built today: the `GroupRouter`, the per-group pipelines, `xgroup::sql::Cluster`, `SharedNodeLogs`
and, since W21A, live groups on it: a cluster opened with `ReplicatedGroups::open_shared_logs`
opens every member on its group of its node's shared log (see "One log per node" below), so a
3-node cluster keeps three log files whatever `N` is. Planned, not wired: the PostgreSQL sessions
as clients; the daemon opens its own replicated PostgreSQL group (`daemon.rs`).

```mermaid
flowchart LR
    C["Concurrent Clients (planned: PgRuntime Sessions)"] --> R["GroupRouter (lock-free Directory + cached leader DBs + zero-alloc streaming hash)"]
    R -->|"single-group SQL"| P0["Group 0 Flat-Combining Pipeline"]
    R -->|"single-group SQL"| P1["Group 1..N-1 Flat-Combining Pipelines"]
    R -->|"multi-group 2PC"| XG["xgroup::sql::Cluster"]
    P0 -->|"member's GroupStore"| L1["Node 1 SharedNodeLogs (1 hyper_log::Log, 2 threads)"]
    P0 -->|"member's GroupStore"| L2["Node 2 SharedNodeLogs (1 hyper_log::Log, 2 threads)"]
    P1 -->|"member's GroupStore"| L2
    P1 -->|"member's GroupStore"| L3["Node 3 SharedNodeLogs (1 hyper_log::Log, 2 threads)"]
    L1 -->|"1 F_FULLFSYNC / frame for all N groups"| D1["node-1/shared-raft.log"]
    L2 -->|"1 F_FULLFSYNC / frame for all N groups"| D2["node-2/shared-raft.log"]
    L3 -->|"1 F_FULLFSYNC / frame for all N groups"| D3["node-3/shared-raft.log"]
```

- **Shared per-node WAL pool (`groups::SharedNodeLogs`, `SharedLogConfig::for_nodes`, `ReplicatedGroups::open_shared_logs`):**
  Opens exactly **one** `hyper_log::Log<LogDevice>` per voter node under
  `<data_dir>/node-<id>/shared-raft.log` (`3` logs total across 3 nodes regardless of `N = 1..18+`),
  deriving all segment, retention, cache, and queue parameters strictly via
  `hyper_log::Config::derive(&Facts)` from the device's `layout_block()`, process memory limits
  (`crate::memory::limit`), and `max_groups` (zero picked constants). `LogDevice` is the device a
  member's own log runs on too (`database::replicated::log_device`), so a fire drill's
  `Database::set_log_disk(<node>/shared-raft.log, ..)` cuts or hangs the disk under every group on
  that node. The pool holds each node log's exclusive lease (`database::exclusive_file`), and
  exposes `SharedNodeLogs::opener(node)` / `ReplicatedGroups::node_log_opener(node)`
  (`LogOpener<LogDevice>`), `claim_group(node, group)` (`GroupLog<LogDevice>`), and
  `close_node(node)` / `reopen_node(node)`. `open_shared_logs` refuses, before it opens any log
  file, a cluster configuration `open` refuses, shared logs whose voters are not the cluster's, and
  shared logs admitting fewer groups than the cluster runs. `ReplicatedGroups` holds the pool's
  only owning handle; each group holds a non-owning one (`Weak`), so dropping the cluster drains
  its members and then closes every node log and lets go of its lease, whatever `GroupRouter`
  snapshots callers keep, and the same directory opens again at once. A member open on a group
  whose cluster dropped is refused (`Unavailable`: "the cluster's shared logs closed")
  (REV-L125-L127 P2 #5, W25A; test `a_router_kept_past_its_cluster_holds_no_shared_log_lease`).
  That guarantee covers what `GroupRouter`s hold, never an `Arc` a caller clones from
  `ReplicatedGroups::shared_logs()` (REV-L128-L130 P4). Such a clone is an owning handle: past the
  cluster's drop its members still drain, but every node log stays open, its threads running and
  its lease held, until the clone drops; meanwhile a member open on a kept router's group finds the
  pool live and opens on it instead of being refused, and the same directory can't open again.
  Read the pool through the borrow `shared_logs()` returns (as `multi_raft_scale`'s flush counts
  do), and drop any clone before the cluster.
- **One log per node: members on their node's shared log (W21A, built).** A member's Raft log is
  a `database::replicated::RaftLog`: `Own(path)`, its own file, which its open makes and leases
  (every single-group open, and `ReplicatedGroups::open`), or `Shared { path, opener, group }`,
  group `GroupId + 1` of its node's shared log. Both go through one open
  (`Database::open_replicated_on` -> `replicated::start_member` -> `open_with_dialect` ->
  `open_log`); the shared arm makes no file, takes no lease of its own, and claims its group
  (`GroupStore::claim(opener, group)`) instead of a log's group `1`. Its entry room is the shared
  log's (`MemberLog::entry_room`), so `SharedLogConfig::largest_entry` bounds a member's proposal.
  - *State without its log fails closed:* a member whose machine has durable state (`durable.index
    != 0`) and whose group the node's log does not hold is fenced ("state exists but its
    replication log is missing"), as a member whose own log file is empty is.
  - *One group's drop lets go of that group alone:* the owner drops its `GroupStore` (its
    `GroupLog` claim) first and holds only the opener after, so sibling groups on the node's log
    keep running; the node's log, its threads and its lease belong to `SharedNodeLogs`.
  - *Node stop and restart:* `ReplicatedGroups::stop_node` drops the node's members in every group
    and then closes that node's log (`SharedNodeLogs::close_node`: the log's threads joined, its
    file and lease let go); `restart_node` reopens the log from disk first (`reopen_node`:
    hyper-log recovery of every group's records), then reopens each member, whose open waits on its
    predecessor's database lease, so a member reopens only after its old owner — its group claim
    included — has drained.
  - *A member kept across the restart is superseded, never handed back (REV-L125-L127 P2 #4,
    AC-T1.8.5):* each opening of a node's log has an incarnation of its own in the process
    (`SharedNodeLogs::open_node_log`), which a member's open carries (`RaftLog::Shared`) and its
    owner keeps (`Writer::Replicated::incarnation`). A caller that keeps a member's `Database`
    across the stop (a `member_database` clone, or a leader `open_xgroup` stored) keeps that old
    owner live, on the closed log's incarnation. The restart's open of the member finds it by
    path, node, configuration, durability and policy, and on a newer incarnation (openings count
    up) supersedes it (`Shared::supersede`). An open on a log of the member's own, or on an older
    opening, is no restart: it is refused `Invalid` ("replica ownership") before the live member is
    touched, and that member goes on serving (REV-L131-L133 P2 #3, W30A; verified by
    `groups::tests::an_own_log_open_of_a_live_shared_log_member_is_refused_and_the_member_still_serves`).
    Superseded, the old owner stops accepting, its replica's owner ends at its next step
    and its share of the lease goes, so the lease is free once that owner has drained; the open
    waits on that drain as on any predecessor's, then takes the lease and opens the member on the
    current log. Every call on the kept handle is then refused `Unavailable` ("this member opened
    again on its node's reopened log"), its closed-time reads (`query_closed`) and its follower-read
    time (`follower_read_micros`) among them (REV-L131-L133 P3 #3, W30A: before, the first said
    `Fenced` and the second a time from the retired member's last lag); its writes never
    committed, and `restart_node` counts only
    members opened on the current log. Verified by
    `multi_raft_scale::a_member_kept_across_its_nodes_restart_is_refused_and_the_restart_opens_on_the_new_log`.
  - *Not built:* charging each group's share of the node log's cache and disk budget to the
    member's own memory budget (the node log's `cache_bytes` is charged once, per node).
  - *Evidence (W21A, `multi_raft_end_to_end_shared_wal_scaling_n_1_3_9_18`, release, 2026-12-12,
    built at `80aebca1`):* live `ReplicatedGroups` — real `Database`, `Versioned`, hyper-raft,
    `GroupRouter::execute_routed` of one `INSERT OR REPLACE` of `64` or `256` rows per commit, 4
    writers per group, a 3-second window per point — on one shared log per node against the same
    harness on one log per member, alternated point by point. Apple M5 Max, macOS arm64, one APFS
    NVMe SSD, `ulimit -n 8192`; **not a quiet host**: other lanes were building (load average
    `15.5` before, `9.1` after), and each point is one run, so no point has a measured spread.
    Every point's measured rows read back on every group; a shared-log cluster kept 3 log files at
    every `N`, a member-log cluster `3 * N`. Raw JSONL:
    `/Users/adalundhe/.astack/amphora/logging/metrics/w21a_shared_wal_multiraft/scaling_e2e.jsonl`.
    Flushes are the three node logs' `F_FULLFSYNC`s per commit.

    | Durability | Rows/commit | `N` | Shared `rows/s` | Member-log `rows/s` | Shared / member | Shared flushes/commit | Shared p50 / p99 (ms) | Member-log p50 / p99 (ms) |
    |---|---:|---:|---:|---:|---:|---:|---:|---:|
    | persisted | 64 | 1 | 10,147 | 9,911 | 1.02 | 1.55 | 24.4 / 42.0 | 24.5 / 44.1 |
    | persisted | 64 | 3 | 13,660 | 10,727 | 1.27 | 0.94 | 55.6 / 110.1 | 68.8 / 121.5 |
    | persisted | 64 | 9 | 34,808 | 12,649 | 2.75 | 0.36 | 65.1 / 104.7 | 166.5 / 379.2 |
    | persisted | 64 | 18 | **61,180** | 13,140 | **4.66** | 0.22 | 71.2 / 128.3 | 314.2 / 801.9 |
    | persisted | 256 | 1 | 31,157 | 39,759 | 0.78 | 1.74 | 30.9 / 50.3 | 24.4 / 44.8 |
    | persisted | 256 | 3 | 60,593 | 52,209 | 1.16 | 1.08 | 49.9 / 83.3 | 56.6 / 106.0 |
    | persisted | 256 | 9 | 149,143 | 44,619 | 3.34 | 0.38 | 55.8 / 135.4 | 190.1 / 378.4 |
    | persisted | 256 | 18 | **278,341** | 49,919 | **5.58** | 0.20 | 58.0 / 175.1 | 333.4 / 704.2 |
    | replicated | 64 | 1 | 9,708 | 11,179 | 0.87 | 1.54 | 27.1 / 49.9 | 24.1 / 42.6 |
    | replicated | 64 | 3 | 23,738 | 14,388 | 1.65 | 0.64 | 32.6 / 69.8 | 53.5 / 109.1 |
    | replicated | 64 | 9 | 62,926 | 14,756 | 4.26 | 0.25 | 36.7 / 77.8 | 140.1 / 365.1 |
    | replicated | 64 | 18 | **104,977** | 15,528 | **6.76** | 0.14 | 42.5 / 105.0 | 265.2 / 708.9 |
    | replicated | 256 | 1 | 45,075 | 53,435 | 0.84 | 1.17 | 21.2 / 56.3 | 19.2 / 42.3 |
    | replicated | 256 | 3 | 91,166 | 54,914 | 1.66 | 0.66 | 34.3 / 72.0 | 57.3 / 110.2 |
    | replicated | 256 | 9 | 185,575 | 72,954 | 2.54 | 0.27 | 48.4 / 112.3 | 115.5 / 315.2 |
    | replicated | 256 | 18 | **303,515** | 71,484 | **4.25** | 0.16 | 54.5 / 269.4 | 234.0 / 601.6 |

    On shared logs every configuration's throughput rises at each step of `N`; on member logs it
    flattens from `N = 3` or `N = 9`, the `3 * N` logs' flushes queued on one SSD. Open: at
    `N = 1` the shared layout measured 13-22% below a member's own log in three of the four
    configurations (one run each, on a loaded host): rerun alternated with a measured spread
    before reading it as real, and if it holds, compare the derived node-log parameters
    (`derive_shared_log_config`) with a member log's own (`open_own_log`). The W18B harness's
    `81,864 rows/s` at `N = 18` measured the log alone; the live path above adds SQL execution,
    the replica's apply and its database's own log.
- **Lock-free `GroupRouter` hot path & zero-alloc streaming routing (`groups.rs`):**
  - `position_of_row_key(namespace, family, key)` computes the exact FNV-1a + `fmix64` hash of
    `reshard::row_key` in one streaming pass with zero heap allocations.
  - `GroupRouter` snapshots per-group `(members_epoch, cached_leader_id, Option<WeakDatabase>)`
    on `cluster.router()`; steady-state routed calls verify two `Acquire` loads and upgrade the
    non-owning handle (one strong-count increment and decrement), with zero `RwLock` and zero
    `BTreeMap` lookup. The handle is non-owning so a router captured before `stop_node` never keeps
    the stopped member's database open, and `restart_node` reopens it from disk.
  - A group's ownership check reads its whole `Holding` under the holding's read lock: a holding
    is replaced whole, so no check pairs one holding's low bound with another's high bound.
  - `put_record_with_retry_hinted` constructs its `Tx` inside the attempt loop (cutting heap
    allocations in half on steady-state single-key puts).
  - `GroupRouter::put_records_batch` validates every key's `Holding`, partitions writes by group,
    and commits distinct groups concurrently in one `Tx` per group.
- **Per-group pure event-driven flat-combining pipeline (`GroupWritePipeline` / `GroupRouter::execute_routed_coalesced`):**
  Following Flat Combining (Hendler et al., SPAA 2010), each `ReplicatedGroup` owns an isolated
  byte-bounded queue (`max_bytes` derived from `batch_memory(crate::memory::limit()) / group_count`,
  returning typed `Refusal::Full` on overflow; zero timers, zero sleeps, zero background threads).
  A queued caller is charged its slot, its reply, its statement and parameter slots, its SQL and
  the heap of each text and blob parameter, and the charge stays until the wave that drained it has
  settled. The first writer runs immediately; concurrent writers arriving during an in-flight Raft
  proposal coalesce into the next single multi-statement Raft batch. A caller whose deadline passed
  while it was queued has already heard `Timeout`, so its statements are dropped from the wave and
  never submitted; the rest run under the earliest remaining deadline, so no caller's statements
  outlive its own deadline. A combined batch refused in a way that proves it wrote nothing (a SQL,
  constraint, conflict, size or not-leader refusal) runs again one caller at a time, each under its
  own deadline and skipped with `Timeout` once that has passed; a timeout, `UnknownOutcome`, a lost
  store or a fence may follow a commit, so each caller gets that refusal and nothing is
  resubmitted, and an answer without one result per statement is `UnknownOutcome` to each caller.
  Which engine errors are a SQL refusal is decided in one place, `database::refused`, whose match
  names every `LimboError` variant: a statement's own errors (parse, constraint, `RAISE`, overflow,
  conversion, date and time, planning, argument, size, and PostgreSQL SQLSTATE classes 0A, 20, 21,
  22, 23, 2F, 38, 39, 3F, 42, 44 and P0) are `Invalid`, a transaction over its page limit is
  `TooLarge`, and the store's state (busy, interrupted, full, I/O, internal, and SQLSTATE classes
  40, 53, 55, 57, 58 and XX) stays `Unavailable` (REV-L121-L124 P2 #2 and #4).
- **Cross-group coordinator (`ReplicatedGroups::open_xgroup`):** places each transaction's keys by
  the directory current when it begins, so a coordinator opened before a `route` cutover sends the
  transactions it begins after it to the new owner. Not yet built: refusing a transaction at
  admission when its participant no longer holds the span (the coordinator's `Route` is
  infallible; making it fallible reaches callers outside the Multi-Raft lane).
- **`PgRuntime` Multi-Raft wiring path (planned, not built):**
  1. `daemon.rs` opens its groups with `ReplicatedGroups::open_shared_logs(...)`, one shared log per
     node (`<pg_data>/node-<id>/shared-raft.log`).
  2. Each `PgSession` caches a `GroupRouter` snapshot refreshed when `directory.generation()`
     advances (`Refused::Away` triggers refresh and single retry before replying).
  3. Partitioned single-group prepared `INSERT`/`UPDATE`/`DELETE`/`SELECT` routes directly through
     `GroupRouter::execute_routed_coalesced` (zero cross-group coordination); multi-group SQL
     transactions dispatch through `ReplicatedGroups::open_xgroup`.

### Evidence (`multi_raft_scale`, release build, 2026-12-12)

Hardware: Apple M5 Max (18 cores, 128 GiB RAM, single shared APFS NVMe SSD, macOS arm64;
`ulimit -n 8192`). Raw JSONL saved at
`/Users/adalundhe/.astack/amphora/logging/metrics/w18b_pg_and_multiraft/shared_wal_scaling.jsonl`
and `/Users/adalundhe/.astack/amphora/logging/metrics/w18b_pg_and_multiraft/scaling.jsonl`.

#### 1. Real On-Disk 3-Node `hyper_log::Log` Shared WAL vs Separate Logs (`F_FULLFSYNC` Quorum + Reopen Recovery Verified)

| Layout | `N` | Logs | `rows/u` | `FULL/s` | `fl/commit` | `commits/s` | `rows/s` | `B/flush` | `p50 (ms)` | `p99 (ms)` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `separate_n_per_node` | 1 | 3 | 64 | 203.6 | 2.00 | 101.5 | 6,499 | 14.5 KiB | 28.3 | 40.9 |
| `separate_n_per_node` | 3 | 9 | 64 | 304.3 | 2.01 | 151.4 | 9,691 | 14.5 KiB | 53.9 | 256.3 |
| `separate_n_per_node` | 9 | 27 | 64 | 384.1 | 2.03 | 189.6 | 12,136 | 14.6 KiB | 133.5 | 252.4 |
| `separate_n_per_node` | 18 | 54 | 64 | 376.6 | 2.05 | 183.3 | 11,731 | 14.6 KiB | 271.5 | 606.1 |
| `shared_1_per_node` | 1 | 3 | 64 | 203.2 | 2.00 | 101.4 | 6,487 | 14.5 KiB | 28.9 | 45.0 |
| `shared_1_per_node` | 3 | 3 | 64 | 208.5 | 1.01 | 205.6 | 13,156 | 18.6 KiB | 39.2 | 77.0 |
| `shared_1_per_node` | 9 | 3 | 64 | 207.5 | 0.34 | 613.6 | 39,271 | 35.1 KiB | 43.0 | 72.0 |
| `shared_1_per_node` | 18 | 3 | 64 | **217.1** | **0.17** | **1,279.1** | **81,864** | 59.7 KiB | **41.7** | **65.8** |
| `shared_1_per_node` | 18 | 3 | 1 | 198.9 | 0.17 | 1,172.6 | 1,173 | 10.3 KiB | 44.1 | 78.1 |
| `shared_1_per_node` | 18 | 3 | 256 | 205.5 | 0.17 | 1,192.3 | **305,229** | 205.7 KiB | 43.3 | 74.0 |
| `shared_1_per_node` | 18 | 3 | 1024 | 191.7 | 0.26 | 740.9 | **758,711** | 524.9 KiB | 71.3 | 92.9 |

At `N = 18`, 1 shared `hyper_log::Log` per node (`3` logs total) outperforms `54` separate logs by
**`6.98×` higher durable throughput** (`81,864` vs `11,731 rows/s` at `rows/u = 64`),
**`12.1×` lower flush amplification** (`0.17` vs `2.05` `F_FULLFSYNC`/commit), **`6.5×` lower p50**
(`41.7` vs `271.5 ms`), and **`9.2×` lower p99** (`65.8` vs `606.1 ms`), scaling monotonically from
`N = 1 -> 18` up to **`758,711` durable 3-node quorum-fsynced rows/sec**. The reopen check is an
orderly one: the test closes the pool (`SharedNodeLogs::close`) and reopens it, then checks each
group's last index on two members. An abrupt-exit crash run across every member is not yet
measured.

#### 2. End-to-End `ReplicatedGroups` Router Speedup (`groups.rs`, Lock-Free Leader Cache + Zero-Alloc Routing)

- `replicated single_row N=9`: `1,346.7 -> 1,700.0 commits/s` (`+26.2%`, p50 `90.9 -> 72.9 ms`, p99 `352.5 -> 265.5 ms`).
- `replicated batch64`: `N=1` `22,027 -> 25,887 rows/s` (`+17.5%`), `N=3` `29,303 -> 34,484 rows/s` (`+17.7%`), `N=9` `36,389 -> 39,162 rows/s` (`+7.6%`), `N=18` `19,083 -> 23,381 rows/s` (`+22.5%`, p99 `640.3 -> 515.6 ms`).
- `persisted batch64 N=9`: `13,670 -> 16,503 rows/s` (`+20.7%`).
- `multi_raft_pipelined_coalesced_and_batch_routing_with_shared_log_seam`: PASS (180 batched keys across 6 groups + 24 concurrent flat-combined SQL writers with constraint-error isolation + `SharedNodeLogs` `node_log_opener` verified).

**Falsified by.** Any group losing entries across `SharedNodeLogs::close` + reopen; `position_of_row_key` diverging from `reshard::position_of(&reshard::row_key(...))` on any input; a flat-combined SQL error poisoning a sibling waiter; or shared WAL failing to beat separate logs on throughput and flush amplification at `N = 18`.

## Decision (W45B): a route each core reads through a lock of its own

**Decision** (`crates/amphora/src/striped.rs`, 2026-12-15; CP-T1.9, AC-T1.9.3). Every read and write of a node's groups checks the route: which group holds the key, and whether it answers for it. That check was made under one `RwLock`, held until the read was done or the batch was queued. The route is now held by one lock a core, each over the same value (`Striped<Route<E>>`).

- **A read** takes its own thread's stripe, so it writes no memory another core's reads write.
- **A change** (a new directory, a group made or retired, a holding) takes every stripe in order, clones the route, keeps what must be durable, and puts the changed route in every stripe at once. It costs time in the number of groups, beside the durable write each change already waits for.
- **There are as many stripes as cores the process may run on**, rounded up to a power of two so a mask picks one. A stripe is 128 bytes, so a route on 18 cores takes 4 KiB of them.

```mermaid
sequenceDiagram
  participant R as Read on core 3
  participant F as Fence
  participant G as Group's writer
  R->>R: take stripe 3, check the holding
  F->>F: take stripes 0, 1, 2
  F--xR: wait for stripe 3
  R->>R: read the row, let stripe 3 go
  F->>G: keep the fence as the log's next entry
  F->>F: put the fenced route in every stripe, let them go
```

**Why the lock stays, and no thread keeps the route.** A fence must wait for the reads and batches let in before it. A thread that checked a cached route, and was then descheduled, could read after its rows were moved and swept, and answer that a row doesn't exist. A cached route would also keep a retired group's store, its file and its memory until that thread read again. So a route is lent through its stripe's guard and never handed out (`Reading`, `Changing`), and the old route is let go after the stripes are.

| Design | Writes to shared memory a read | A fence waits for reads | An idle session keeps a retired store |
|---|---|---|---|
| One `RwLock` (before) | 2 | yes | no |
| `ArcSwap`, or a cached route with an epoch | 0 | no | an `ArcSwap` no, a cached route yes |
| **A lock a core** | 0 | yes | no |

**One behavior changed.** A retire keeps the book of retired groups before it takes the group out of the route. If the book can't be written, the group stays and the driver asks again. Before, it left memory but not the book.

**Sources.** Linux, `Documentation/locking/percpu-rw-semaphore.rst`: "when multiple cores take the lock for reading, the cache line containing the semaphore is bouncing between L1 caches of the cores, causing performance degradation"; its answer is also cheap reads for dear changes. LeanStore's rule against memory many threads write (docs/research/read-path.md), which `store/checkout.rs` already follows for readers.

**Evidence.** docs/design/store.md, "Wave 45B".

**Falsified by.** `a_fence_waits_for_a_read_under_way_and_the_read_has_its_row` and `a_retired_groups_engine_goes_while_a_session_that_read_it_sits_idle` (`tests/groups.rs`), `striped::tests`, or a read's path found writing a line another core's read writes.

## Decision (W49-6): Online SQL Range Split, Merge, & Move with Safe Group & Local-Row Retirement

**Decision** (`crates/amphora/src/postgres/{catalog,databases,host,remote,execute,ranges}.rs`, `crates/amphora/src/replication.rs`, `crates/amphora/src/reshard/plan.rs`, `crates/amphora/tests/w49_autosplit.rs`, 2026-12-17; Option B Wave 6, `AC-T1.14.6`). SQL tables in replicated PostgreSQL databases now split, move, and merge online across Raft range groups using the same `Directory` / `Holding` / `plan::cut` state machine as KV resharding, without stopping writers, without duplicating or losing rows, and without retiring any physical group that still hosts another table, an unresolved cross-group intent, or committed `KeyMap::Local` rows.

**Choice.**
- **Authoritative multi-phase reshard state in Group 1 (`PgCatalog`):** `RangeMap` carries `active_reshard_jobs: BTreeMap<u32, SqlReshardJob>` and `shared_groups: BTreeSet<GroupId>` (`#[serde(default)]`, exact `0` heap allocations on unsplit databases). Every job transitions durably in Group 1 through `Preparing -> Copying -> CatchingUp -> Fenced -> Flipped -> Done` (or pre-flip `Aborting -> Done`), synced with `Directory::apply(Begin | Cutover | Flip | Abort | End)`.
- **Derived automatic split policy (zero picked constants):** `reshard::plan::auto_split_range_bytes(SNAPSHOT_CHUNK_TARGET_BYTES, voter_count)` sets the range split threshold from the replication chunk target and cluster voter count; `auto_split_admission_headroom(distinct_groups, max_groups, voter_count)` preserves admission headroom inside `SharedPgLog`; `weight_reservoir_bound(page_bytes)` caps per-range live weight samples (`RangeWeightTracker`, lazy `OnceLock` so unsplit writes stay at `0` heap allocations); split cut points come strictly from `reshard::plan::cut` on live weights and new leaders from `choose_initial_lead` counting both home and range group leaders.
- **Sub-span cutover fencing & `Holding::garbage` enforcement (`replication.rs`):** `RangeFenceOp::SetSubSpanFence` freezes ONLY the migrating sub-span `[cut, hi)` on `G_src` during `Fenced -> Final Tail -> Flip` so `[lo, cut)` and sibling tables keep serving writes uninterrupted. `RangeFenceOp::SetIncomingSpan` tracks incoming spans on `G_dst`, and `RangeFenceOp::ReshardMaintenance` authorizes chunk imports and post-flip garbage sweeps while strictly refusing any sweep that would delete a currently owned key.
- **B8 safe physical-group retirement (`catalog.rs`, `host.rs`):** A physical group `G` is eligible for `Close` + `Remove` (deleting `<data_dir>/pg/<G>/` and freeing its `SharedPgLog` slot) ONLY when ALL FOUR invariants hold simultaneously:
  1. `G != row.home` and `G != CONTROL_GROUP_ID`,
  2. ZERO keyed table spans/placed groups across ALL tables in `row.ranges` reference `G`,
  3. ZERO unresolved xgroup/PG intents exist on `G` (`Held::Open { has_active_intents: false, .. }` in pure sans-IO `reconcile`),
  4. `G` is NOT in `row.local_holders` (committed `KeyMap::Local` tables such as `pgbench_history` remain queryable even when `row.ranges.is_empty()` and across full cold restarts until `drain_local_holder_to_home` drains them idempotently using atomic `__amphora_local_drain` rowid watermarks and removes `G` from `local_holders`).
- **Transparent gateway `StaleRange` retry (`execute.rs`):** Autocommit reads and writes hitting `StaleRange` during `Fenced` or post-`Flip` wait event-driven on `PgDatabases::wait_catalog_until` for `range_epoch` advance (bounded by `self.effective_deadline()`) and retry iteratively (`RoutedStepOutcome::RetryRange`, zero recursion), losing zero acknowledged writes.

```mermaid
stateDiagram-v2
    [*] --> Preparing: begin_sql_reshard (Change::Begin)
    Preparing --> Copying: target open + DDL/OID cloned + SetIncoming
    Preparing --> Aborting: pre-flip fault
    Copying --> Copying: bounded SNAPSHOT_CHUNK_TARGET_BYTES chunks
    Copying --> CatchingUp: chunk.exhausted
    Copying --> Aborting: pre-flip fault
    CatchingUp --> CatchingUp: exact upsert + deleted-PK sync (lag decreasing)
    CatchingUp --> Fenced: SetSubSpanFence + enter_sql_reshard_cutover (Change::Cutover)
    CatchingUp --> Aborting: pre-flip fault
    Fenced --> Flipped: drain intents + Final Tail + unique-key migration + InstallRangeFence(to, from) + Change::Flip
    Fenced --> Aborting: pre-flip fault (UnfenceSubSpan + discard)
    Flipped --> [*]: garbage sweep + stale unique cleanup + ClearRangeFence(if home-only) + Change::End -> B8 retire check
    Aborting --> [*]: UnfenceSubSpan + SetIncoming(None) + sweep(if shared) + Change::End
```

**Evidence.**
- `cargo test -p amphora --test w49_autosplit --locked -- --test-threads=1` (**3/3 PASS**: `w49_6_a_split_under_writes_loses_none`, `w49_6_move_and_merge_preserve_second_table_and_committed_local_history_rows_across_restart`, `w49_6_split_move_merge_crash_at_every_phase_recovers_cleanly`).
- `cargo test -p amphora --test meta_ranges_sim --test w49_multirange_exec --test w49_xgroup_pg --test w49_gather --test w49_schema_f1 --test w49_unique_seq_suite --locked -- --test-threads=1` (**42/42 PASS**: `meta_ranges_sim` 22/22, `w49_gather` 3/3, `w49_multirange_exec` 4/4, `w49_schema_f1` 2/2, `w49_unique_seq_suite` 4/4, `w49_xgroup_pg` 7/7).
- `cargo test -p amphora --lib --locked -- reshard:: postgres::ranges:: postgres::gather:: postgres::remote:: postgres::host:: postgres::catalog:: replication:: schema_f1:: db::allocs:: --test-threads=4` (**141/141 PASS**, including `host::tests::reconcile_holds_group_with_active_intents_until_resolved` and `db::allocs::` confirming exact `0` heap allocations on unsplit routing).
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings` (0 warnings, 0 `#[allow]`), `bash scripts/check-production.sh` (PASS), `python3 scripts/vendor.py check` (`0` differences), `cross-check.sh` across `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, and `aarch64-pc-windows-gnullvm` (3/3 PASS), and `astack-check-gates 3632915b23f7299c5af71d0068c93af037834754..HEAD` (`GATES CLEAN`).

**What would falsify it.** Any acknowledged write lost or duplicated across `Split`/`Move`/`Merge` or crash at any phase boundary; any stuck fence surviving crash recovery or pre-flip abort; any sibling table row or committed `KeyMap::Local` (`pgbench_history`) row lost when a shared group loses one or all keyed tables or across cold restart; any physical group retired while referenced by `row.home`, any table span, any unresolved intent, or `row.local_holders`; or any unsplit `range_epoch == 0` write/read allocating extra heap bytes or wire bytes.

## Decision (W49-8): Live-Split Retry Parity, Auto-Split Argument Fix, & 256-Group Headroom (`AC-T1.14.8`, `T-T1.14.8`, 2026-12-22)

- **Auto-split admission fix (`crates/amphora/src/postgres/host.rs`):** Fixed swapped `(voter_count, distinct_groups, max_groups)` arguments in `maybe_auto_split_on_leader` -> `next_auto_split_candidate` so auto-split admission checks compare actual open group counts against `SharedPgLog`'s `512`-group capacity.
- **Unified `StaleRange` retry matching & split-table escrow fold fences (`crates/amphora/src/postgres/execute.rs`):** Deleted the duplicate private `is_stale_range_pg_error` in `execute.rs` (which checked only `err.detail`) and delegated to `remote::is_stale_range_pg_error` (matching both `err.message` and `err.detail`) so `RemotePgReply::StaleRange` replies during live online splits transparently trigger `RoutedStepOutcome::RetryRange` across scatter-gather and point queries. Added `load_applied_route_fence_for_table` so owner-group escrow install/fold operations on split fenced tables attach the group's durably applied `__amphora_range_fences` entry instead of spinning on `stale_range`, and added wait-free `check_local_owner_escrow_fence` across local shard reads (`0` allocs on unsplit DBs).
- **Evidence:** `tests/w49_scale_proof.rs` passes 3/3 on `--release` (`w49_8_256_groups_per_node_bounded_threads_and_rss`, `w49_8_multirange_scaling_leader_kill_and_live_split_conserve_balances`, and `w49_8_escrow_active_extended_explicit_txn_conserves_balances_and_rollback` across all 3 nodes including post-fold verification). Full `1/2/4/8`-range `bench/w49_multirange_bench.py` sweep (`~/.astack/amphora/logging/metrics/w49-8-multirange-scale.json`) passed all 7 live binary splits (`6.15s` at `r=2`, `3.43–3.48s` at `r=4`, `1.93–2.09s` at `r=8`) and `bal = OK` on all 24/24 UDS+TCP cells with `xgroup_commits_delta == 0` in steady-state `tpcb_like` (full measured table and explicitly `modeled` 3-host projection in `docs/design/postgres.md`).
- **What would falsify it.** Any `40001: invalid stale_range` leaking to clients on live-split gather/point retries, any auto-split exceeding `SharedPgLog` admission headroom, or any balance conservation violation under concurrent multi-range load.


