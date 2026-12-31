# The storage engine: many writers on one database (CP-T1.3)

Amphora's engine (`crates/engine`) is Turso's as of 3e09a82: SQLite's design, one writer at a time,
each commit a set of whole pages appended to a write-ahead log, each connection with a page cache of
its own. Its SQL layer (parser, planner, bytecode executor) stays. This document records the storage
under it that lets many writers change one database at once, the choices it is made of, their
sources, the evidence and what would falsify each (CLAUDE.md §5). Until it beats the engine it
replaces on the comprehensive suite (`bench --suite`), it is built beside that engine and the
current engine stays the default.

## The evidence that asks for it

Measured on fedora (32 cores, Samsung 9100 PRO), 2026-10-21 and 2026-10-22, 200,000 rows of the
suite's `items` with four secondary indexes; the 10-22 runs are checks at load 17–50 from other
work, not recorded runs.

- **One writer is the ceiling.** `insert_batch_100` (a hundred rows a statement) at 32 clients:
  Amphora's store writes 456–463 statements a second with its writer's thread busy throughout
  (store.md, decision 23), where OrioleDB writes 2,814 and PostgreSQL 1,854, from as many backends
  as clients. A profile of the writer: 66% inserting into indexes, 16% committing, 10% building log
  frames; nothing left that a thread could give back sixfold.
- **Whole pages logged.** A commit logs every page it touched, 4 KiB each: a hundred random index
  inserts log hundreds of pages. PostgreSQL logs a row's change (and a page's image only on its
  first change after a checkpoint), OrioleDB and InnoDB the row's change.
- **The MVCC inherited from Turso doesn't serve as the way out.** Turso's MVCC
  (`crates/engine/mvcc`, after Larson et al., below) keeps every row version a commit writes in
  in-memory skiplists beside the B-tree, merges the two on every read and checkpoints the skiplists
  into the B-tree. The whole suite on it, every write in `BEGIN CONCURRENT` from a connection a
  client (the bench's `mvcc` target, 2026-10-22), against Amphora's store at the same commit: reads
  0.64 times the store's throughput at the median, point reads at 32 clients 0.19–0.25 times,
  `table_count` 30,117 → 33 a second; writes 0.87 times at the median (single-row writes at 32
  clients 0.26–0.65 times); `insert_batch_100` 1.6–2.3 times; peak resident memory 4.5 GB against
  1.3 GB. With its checkpoints on the commit path a hundred-row batch at one client waited up to
  311 ms (p99); moved to a thread of their own, 20 ms. Its costs are in its design, not its tuning:
  a second copy of every recent row that each read probes, and checkpoints that walk it.

## 1. In-place versions in one shared buffer pool

**Decision.** One copy of each page, in one buffer pool every connection of the database shares;
writers change rows in place, in the pages, under page latches, concurrently; the version a row
had before an uncommitted or recent change is kept in the changing transaction's undo record, and
readers of older snapshots reach it from there. Reads go to the B-tree alone. This is the design of
InnoDB, Oracle, HyPer, Umbra, LeanStore and OrioleDB, against the design of the engines that keep
versions apart from the base data (Hekaton, Turso's MVCC) or append them beside it (PostgreSQL's
heap).

**Why.** It is the design whose reads cost what a single-writer engine's do (one structure, the
newest version where the B-tree has it), whose memory is one copy of the data plus the undo of
changes some snapshot can still see, and whose writers change different rows of the same table at
once. Turso's MVCC measured the other choice: a second structure costs every read (above).

**Sources.** Wu, Arulraj, Lin, Xian, Pavlo, "An Empirical Evaluation of In-Memory Multi-Version
Concurrency Control" (PVLDB 10(7), 2017): delta (undo) version storage, newest version in place and
deltas newest to oldest, beats append-only and time-travel storage for updates and keeps scans on
the base data. Neumann, Mühlbauer, Kemper, "Fast Serializable Multi-Version Concurrency Control for
Main-Memory Database Systems" (SIGMOD 2015): in-place updates with undo buffers. Leis, Haubenschild,
Kemper, Neumann, "LeanStore: In-Memory Data Management beyond Main Memory" (ICDE 2018), and
Alhomssi, Leis, "Scalable and Robust Snapshot Isolation for High-Performance Storage Engines"
(PVLDB 16(6), 2023): the same for a buffer-managed engine whose data outgrows memory. OrioleDB's
architecture notes (github.com/orioledb/orioledb, `doc/arch.md`): row-level undo, no buffer mapping
for hot pages, row-level WAL. Larson, Blanas, Diaconu, Freedman, Patel, Zwilling, "High-Performance
Concurrency Control Mechanisms for Main-Memory Databases" (PVLDB 5(4), 2011): the design Turso's
MVCC follows.

**Falsified by.** At 32 clients on the suite, writes no faster than the single-writer store, or
reads slower than it, on the same hardware and data.

## 2. The buffer pool: fixed frames, a latch each, CLOCK, a bound

**Decision.** The pool holds a fixed number of frames, sized by its budget (a typed refusal when a
transaction would need more pinned frames than there are). Each frame holds one page, a latch
(shared or exclusive), a version counter bumped by every exclusive release, a pin count and a
dirty mark; a page table maps page numbers to frames, sharded by page number. Eviction is CLOCK
over unpinned clean frames; dirty frames are written by the checkpointer (decision 7) and become
clean only then. One pool serves every connection of the database: the per-connection page caches
and decision 20's shared pages give way to it.

**Why.** Today each connection caches its own copy of the pages it reads (decision 5 of store.md:
32 readers at 2,000 pages each could hold 256 MB of mostly the same pages); concurrent writers
can't each keep a private copy of a page they all change. The suite's peak resident memory fell from
1,315 to 423 MB with one shared pool beside the private caches (store.md, decision 20, checked
2026-10-22); one pool instead of them is the step after.

**Sources.** PostgreSQL's shared buffers (`src/backend/storage/buffer/README`): a buffer table, a
pin count and a content lock per buffer, clock-sweep replacement. Corbato's CLOCK as in store.md,
decision 19.

**Falsified by.** Point reads at 32 clients slower than with the per-connection caches, or memory
beyond the pool's budget.

## 3. The B-tree: right links, leaf latches, inner pages read without writing

**Decision.** B-link trees (each page knows its right sibling and its upper bound, so a reader that
arrives at a page just split follows the link). A writer latches a leaf exclusively and, when it
must split, latches the parent only after the leaf's split is published, never holding two latches
on the way down. The root is the exception: its split makes the new root before the root's latch
goes, so no writer reaches the root's new page before the level above it exists (released first, a
writer that moved right into that page could split it and find no level to post to). Inner pages
change only on splits; readers descend through them without taking their latches: each thread keeps
copies of the inner pages it has read, keyed by page and the frame's version counter, and uses its
copy while the counter it reads (an atomic load, a read of a line no reader writes) still matches.
Leaves are latched shared for reads. Rows and index keys stay the executor's SQLite records, so
comparisons and the planner's statistics stay as they are, in cells of a page format of this
storage's own (`storage/versioned/page.rs`: slotted, each page bounded above and linked right).

**Why.** A shared latch on the root at every descent is a write to one line by every reader: at 32
clients it moves between their caches at each read (the decision 22 effect, store.md). Lock-free
reads of inner pages are what LeanStore's optimistic lock coupling gives; its unsynchronized reads of
page memory are not expressible without `unsafe` (CLAUDE.md §12), so readers here read their own
copies, validated by a counter, and the copy is made once per change of the page, which is once per
split.

**Sources.** Lehman, Yao, "Efficient Locking for Concurrent Operations on B-Trees" (ACM TODS 6(4),
1981): the inserter holds the node it split until it has the parent. PostgreSQL's nbtree README
(src/backend/access/nbtree/README): a split page stays locked until its downlink, or for the root
the new root, is in place, and a page split again before its downlink exists leaves no place to
post (notes: docs/research/blink-root-split.md). Graefe, "A Survey of B-Tree Locking Techniques"
(ACM TODS 35(3), 2010). Leis, Scheibner, Kemper, Neumann, "The ART of Practical Synchronization"
(DaMoN 2016): optimistic lock coupling, version validation.

**Falsified by.** A reader that misses a committed row its snapshot sees, or sees one twice, during
splits (model test against a sorted map under a nemesis of concurrent splits); a writer that splits
the root's new page while the root's splitter is held after releasing the root's latch, and finds
no level above it (blink.rs, `a_root_split_is_whole_before_another_writer_reaches_its_new_page`);
point reads at 32 clients that stop scaling with clients while the leaves they read are distinct.

## 4. Versions: undo records, commit timestamps, a low watermark

**Decision.** A transaction takes a start timestamp when it begins and a commit timestamp when it
commits, both from one counter. A change records, in the transaction's undo log, what the row was
(its old cell, or that it didn't exist), and the frame holding the row maps it to the head of its
version chain while any version of it is newer than the oldest active snapshot (in memory only:
frames whose map is empty, nearly all of them, cost a reader one emptiness check). A reader sees,
for each row, the newest version committed at or before its start timestamp, walking the chain from
the page's version when the frame maps the row. Versions no active snapshot can see are dropped:
the low watermark is the oldest active start timestamp, and a frame's map entry goes when the row's
newest version is older than it. Writes take a row by first-writer-wins: changing a row whose newest
version is another transaction's uncommitted change aborts the later writer with a typed
`WriteWriteConflict`. Secondary-index entries are versioned the same way.

**Why.** It is what readers need to see a consistent snapshot while writers change the same pages,
and what bounds memory by what some snapshot can still see.

**Sources.** Neumann et al. (SIGMOD 2015, above): undo buffers, version chains newest to oldest,
start and commit timestamps. Alhomssi, Leis (PVLDB 2023, above): garbage collection by an oldest
active snapshot without long-running scans holding memory. The MySQL reference manual, "InnoDB
Multi-Versioning": undo logs, purge.

**Evidence.** `storage/versioned/version.rs`'s tests: a reader begun before a commit sees the rows
as before it, one begun after sees its changes, a writer its own changes before it commits; a
second writer of a row refused while the first is open and after it commits past the second's
snapshot; a rollback of changes, an insert and a removal leaves every row as it was and no
versions once collected; collection keeps what the oldest open snapshot needs and, once it closes,
drops every version and the cells of removed rows; 16 threads moving amounts between 50 accounts
(retrying when refused) while 4 threads sum every account in a snapshot: every sum the total.

**Falsified by.** An Elle-style history (AC-T1.3) with an anomaly snapshot isolation forbids; undo
memory that grows without bound under a steady workload with no long-running reader.

## 5. Serializable by precision locking

**Decision.** Snapshot isolation is the floor; a serializable transaction (the default) also logs
the predicates it read (key ranges per B-tree, and point keys), and at commit checks them against
the writes of the transactions that committed since it began. A match aborts it with a typed
`SerializationFailure`, which the caller retries.

**Why.** The design's README asks for serializable within a group. Snapshot isolation alone allows
write skew; the store's callers (kiln's records) are read-modify-write transactions where that
matters.

**Sources.** Neumann et al. (SIGMOD 2015, above): precision locking for MVCC, validation against
recently committed writes, cheap for short transactions. Jordan, Banerjee, Ma, "Precision Locks"
(SIGMOD 1981). For contrast, Cahill, Röhm, Fekete, "Serializable Isolation for Snapshot Databases"
(SIGMOD 2008) and Ports, Grittner, "Serializable Snapshot Isolation in PostgreSQL" (PVLDB 5(12),
2012): rw-antidependency tracking, more state per read.

**Falsified by.** A serializable history with a cycle (Elle, AC-T1.3); validation costing more than
a fifth of a short transaction's time on the suite's `txn_read_write`.

**Prototypes (G8 step 1, AC-G8.1.1, AC-G8.1.2).** Three validations sit behind one switch on the
commit path (`storage/versioned/version.rs`, `Validation`, chosen per database by
`Versioned::with_validation`; precision locking the default as this decision says, until the
measurements below choose). Each validates inside the publish lock, so no commit lands between a
transaction's check and its timestamp, and each refuses with `SerializationFailure`, the
transaction rolled back. Reads that count are the ones made through `VTree::read` and
`VTree::read_range` (a row by key; a span from a key to the last row given, or to the end when
fewer came back than asked); a write's own read of its row needs no keeping, since the first
writer's win already refuses a row changed since the snapshot.

- *Precision locking* (HyPer): a transaction that wrote checks its rows and spans against the rows
  written by every commit since its snapshot; one that only read commits unchecked, serialized at
  its snapshot (a prefix of the commit order). Kept between commits: each writing commit's rows,
  while a snapshot older than it is open.
- *SSI* (PostgreSQL, after Cahill et al. and Ports and Grittner): read-write antidependencies
  between concurrent transactions, each pair found at the later commit of the two, so only
  committed transactions are checked; refused where the committing transaction would be the pivot
  of `in -> pivot -> out` with `out` committed no later than `in`, or the `in` of a pivot that
  committed with an `out` before it (Fekete et al.'s theorem: every cycle holds such a structure
  whose `out` commits first). Readers are validated too (the read-only anomaly). Kept: every
  commit's rows read and written, and its earliest `out`, while a snapshot older than it is open.
- *OCC* (Silo): each row read is checked in its tree, by the version its head names, for a commit
  since the snapshot; each span is read again for one. Silo's node set (a leaf's version) is
  replaced by the rows of the span, since an open writer's in-place change moves a leaf's version
  and would refuse the transactions reading beside it, its own included; Silo's refusal of a row
  locked by an open writer is left out, since that writer commits after the publish lock and so
  after the reader in the serial order. TicToc's lazily chosen commit timestamps don't apply: a
  snapshot here is a prefix of commit timestamps, and a commit placed in the past would change
  what open snapshots have already read. Kept: nothing.

Precision locking and OCC refuse the same transactions (a row or span read that a commit since
the snapshot wrote) by different work: a scan of the recent commits' rows against a transaction's
reads, against a look-up of each read row and a second read of each span. SSI refuses fewer (a lone
antidependency commits) for more kept state. The tests: `version.rs`'s `g8_1_*` (write skew, a
phantom closing a cycle, a lone antidependency, the read-only anomaly, an open writer of a row
read, and the kept commits bounded by the oldest snapshot); `storage/versioned/elle.rs`, Elle's
list-append and register histories from its own generator, 32 transactions open at once, checked
for G0, G1a, G1b, G1c, G-single and G2, with snapshot isolation as the control that shows G2. The
throughput, refusals and p99 of each on the suite's write classes and K0 come from
`amphora-bench --cc`, not yet recorded.

A race this work found and fixed: a transaction or snapshot read the last published timestamp
before counting itself open, so a commit and a collection between the two could drop versions it
needed (and, with validation, the commits it must be checked against). It now publishes the
timestamp lock-free into its own worker slot (`WorkerTable::pin_txn_snapshot` /
`pin_read_snapshot`), repeating until the value stored before a `SeqCst` fence matches `visible`
after it, paired with `WorkerTable::gc_snapshot`'s `SeqCst` barrier before scanning worker slots so
the low watermark never rises above a live snapshot.

## 6. Durability: a row's change logged once, at commit

**Decision.** A commit appends one redo record: each row change of the transaction (the B-tree, the
key, the new row or its removal), in the order made. Records are appended in commit-timestamp order
by a leader that gathers the commits waiting for it (group commit) and flushes once for them all;
a commit is durable when a flush that began after its record was appended ends, as the store's
flusher works today (store.md, decisions 2 and 8). Uncommitted changes are never logged and never
written to the data file (decision 7), so recovery redoes and never undoes.

An async caller waits for its commit with a waker (`Database::register_durable_waker`). The
registration first raises the flush the flusher owes to the commit, then adds the waker to its
shard (or lowers the timestamp of an entry whose waker it shares). Under the shard's lock it
re-checks the durable watermark and the redo log's health. Only `Ok(false)` leaves the waker
registered, to be woken by the flush that covers the commit or by a failed flush. `Ok(true)` (the
commit became durable meanwhile) and `Err` (a flush failed) take back what the call added, so a
caller that does not wait never pins a waker (`T-T1.3.1`,
`a_registration_whose_recheck_finds_its_commit_durable_leaves_no_waker`). The registration's
publish and the wake's scan each follow a `SeqCst` fence (Dekker), and every advance of the
durable watermark wakes the waiters it satisfies: one on a committing or syncing thread wakes them
itself (`Database::advance_durable_and_wake`), and the flusher re-checks the watermark and the
error flag after it marks itself asleep, so a flush that lands between its last wake and its sleep
leaves no waiter parked (`a_flush_while_the_flusher_is_between_wake_and_sleep_wakes_a_blocking_waiter`).

**Why.** Logging rows instead of pages cuts the log by what a page is to a row (4 KiB against the
~600 bytes of an `items` row, and far more for index entries), and logging at commit means aborted
work costs no I/O.

**Sources.** Johnson, Pandis, Stoica, Athanassoulis, Ailamaki, "Aether: A Scalable Approach to
Logging" (PVLDB 3(1), 2010): consolidated log buffer inserts, flush pipelining. Haubenschild, Sauer,
Neumann, Leis, "Rethinking Logging, Checkpoints, and Recovery for High-Performance Storage Engines"
(SIGMOD 2020): per-thread logs with group commit at many cores. Tu, Zheng, Kohler, Liskov, Madden,
"Speedy Transactions in Multicore In-Memory Databases" (Silo, SOSP 2013): redo-only value logging
at commit.

**Built** (`storage/versioned/redo.rs`): one record a commit (its changes, its timestamp, each
record's length and XXH3), appended under the clock's publish lock to the pending bytes of the
writer's lane (decision 11; one lane is the one log this decision describes); whoever next needs a
commit durable takes a lane's flush lock and writes and flushes everything pending in it at once, so
one flush serves every commit appended to the lane before it began, with no timer. A flush that
fails stops the log: nothing more is logged or made durable until the database is reopened
(store.md, decision 9). Recovery reads each file up to its first torn or damaged record and cuts the
file after the last record it replays, so an append past it can't leave a torn record's leftovers to
be read back behind it.

**Falsified by.** An acknowledged commit lost after a crash at any write (crash injection,
T-T1.3.1); log bytes per row on the suite not less than a quarter of page-a-frame's.

## 7. Checkpoints: dirty pages copied in a pause, and the rows to correct

**Decision.** A checkpoint holds a gate exclusive for a pause (each row change, commit, rollback
and collection holds it shared for as long as it changes pages or publishes): it takes the last
commit's timestamp T and switches the redo log's turn at it, ends the buffer pool's epoch of writes,
and lists the rows whose version in the pages isn't their version as of T (changes of transactions
still open), each with that version. Taken under the gate, T splits no commit, and no commit after
it exists until the gate is released. After the pause, while writers go on, it copies every page
written in the epoch it ended as the page was at the pause, by copy-on-update: a page no one has
written since is copied under its shared latch; a writer reaching such a page first keeps its bytes
before its change (at most one kept page a frame), and the checkpoint takes those. The pause is the
list's time, bounded by the rows with versions, not by the pages written. The copies, the list and T go into
a checkpoint journal, flushed; then the copies and a header naming the checkpoint are written over
the data file, flushed; then the redo file switched from, which holds only commits up to T, is cut.
Journals take turns by the checkpoint's sequence number, so a checkpoint never writes over the
journal recovery may need, and making a database is checkpoint 0 (its empty trees journaled first,
like any other). A checkpoint that fails leaves the database making nothing more durable until it
is reopened: the pages it took as copied may not have reached the file. Splits wait for the pause
like any change, so the copies are one consistent tree.

**Why.** Writing each page as of T (undoing newer changes in the copy) can need more than a page:
a row whose older version is larger than its newer one no longer fits the page it was split for.
Listed instead, the rows are put back to their versions as of T at recovery by ordinary tree
changes, which split as they must. The pause, not the I/O, is what writers wait for.

**Sources.** InnoDB's doublewrite buffer (MySQL reference manual, "Doublewrite Buffer"): pages
written whole to one place, flushed, then over their homes, so a torn write is repaired from the
first copy. Cao, Vaz Salles, Sowell, Yue, Gehrke, Demers, White, "Fast Checkpoint Recovery
Algorithms for Frequently Consistent Applications" (SIGMOD 2011): copy-on-update, a consistent
image taken while updates go on, each update copying what it changes first. SQLite's write-ahead log backfill (sqlite.org/wal.html) for the same order. Mohan et
al., ARIES (ACM TODS 17(1), 1992), for what the list replaces: undo of uncommitted changes from
records logged before each page write.

**Falsified by.** A file after recovery that holds a change of a transaction that never committed,
or misses one that did; a commit's p99.9 while checkpoints run more than 1 ms above its p99.9
without them (AC-T1.4.3, `amphora-bench --vlog`).

## 8. Recovery: the file's pages, the last journal, its list, then the redo after T

**Decision.** Opening a database takes the newest complete journal at or after the checkpoint its
header names (a damaged header, any complete journal) and writes its pages and header over the
data file again: a power cut may keep a checkpoint's header and not every page it wrote. It then
applies the journal's list (each row back to its version as of T), replays every redo record
committed after T, in timestamp order across every lane's files up to the first timestamp none holds
(decision 11), and clears the versions' flags (no snapshot outlives the process), removing the cells
of removed rows. The lanes' files are read side by side and the list and records replayed side by
side, each row's changes in their order on one thread of as many as the machine runs (SiloR: Zheng,
Tu, Liskov, Madden, "Fast Databases with Fast Durability and Recovery Through Multicore
Parallelism", OSDI 2014), which leaves each row as replaying in order would. A data file with no complete
journal is made anew only when it is empty and no commit is logged; otherwise it is refused as
corrupt, never replaced by an empty database.

**Falsified by.** Recovery that ends in a state no prefix of acknowledged commits explains
(T-T1.3.1).

## 9. Beside the engine it replaces, behind the cursor the SQL layer already uses

**Decision.** The new storage implements the cursor interface the executor drives
(`storage::btree::CursorTrait`, which Turso's MVCC cursor implements too) and the connection's
begin, commit and rollback, chosen per database when it is created; a database the current engine
created stays on it. The store runs as many writers as it has callers with the new storage, each
transaction on its caller's thread, and keeps its tickets, flusher semantics and refusals.

**Why.** The SQL layer, the planner's work and their tests stay, and the suite can run both
engines side by side until the new one is the default.

**Evidence.** Stage 1 (`storage/versioned`): `blink.rs`'s tests: one writer's puts, replacements
and removals of 20,000 random keys against a sorted map; 32 writers with 4 readers at once, five
times, no key lost or read with another's value; with the bound on a walk to the right fixed when
the walk began (a mutant: splits add pages under it), both fail. `bench --blink`, fedora,
2026-10-22, load 10–15 from other work (a check): one tree in memory, 2,000,000 random 8-byte keys
with 64-byte values, puts and gets a second at 1, 2, 4, 8, 16 and 32 threads: 660,371 and 847,238;
1.24 and 1.73 million; 2.33 and 3.29 million; 3.63 and 4.89 million; 6.38 and 8.42 million; 8.55
and 11.64 million.

Stage 2 (`storage/versioned/{disk,redo,durable}.rs`): the files behind a seam (`Disk`), as a
directory's files and as a simulator whose writes are durable only once flushed and which crashes
after any number of operations, keeping of each unflushed write all, none or a prefix of its sectors.
`durable.rs`'s tests: commits survive a reopen and a power cut; a checkpoint taken while one
transaction is open and another rolls back keeps only what commits; a checkpoint whose header
reached the file and whose page didn't is finished from its journal; a damaged header is recovered
from its journal, and with the journals gone the file is refused, not made anew; a checkpoint that
fails refuses the commits after it; a torn redo tail is cut before appends reach it; eight writers
committing while one checkpoints every 20 commits, and 57 crash points through a workload of
commits and checkpoints, recover a prefix of the commits at least as long as the last acknowledged
durable. `redo.rs`'s: records decode up to the first torn or damaged one; one flush makes every
commit appended before it durable. Five mutants each fail the test written for them: recovery
without rewriting the newest journal, making a database whenever the header is unreadable,
checkpoints that don't stop the log when they fail, redo tails left uncut, and versions left on
recovered cells (which fails five).

**The cursor** (stage 3's first step, NS.1, `storage/versioned/cursor.rs`). `VersionedCursor`
implements `CursorTrait` on one tree of a `durable::Database`, reading as a snapshot sees it and
writing in a transaction (`Access`), so the executor reaches it through the `Cursor::Dyn` slot the
MVCC cursor uses. Keys: a table's are its rowids, 8 bytes big-endian with the sign bit flipped (a
format value: the bytes order as the integers); an index's (and a WITHOUT ROWID table's) are its
records with an empty value, ordered by the index's columns and then by the record's bytes, so a
cell's key is exactly the record put. A record equal on the columns but not in its bytes (another
spelling under NOCASE, a WITHOUT ROWID row's other columns) replaces the one the executor's seek
placed the cursor on by removal and insertion, so each snapshot sees the record it saw: a B-link
cell's key never changes in place. The cursor holds no latch between calls. It copies the rows of
one leaf its snapshot sees, under the leaf's shared latch, with the frame's version, and while the
version stays the copy is the leaf; once it moves (any write to the leaf) the cursor finds its row
again by its key. That is how it sees its transaction's writes through another cursor, as SQLite's
cursors do after `saveAllCursors`. Moving on from a copy's last row follows the right link; moving
back from its first descends to the leaf just short of its lower bound, as the leaves link only to
the right. A seek is a point between keys: a table's just short of or just past its rowid's key, an
index's placed by the executor's record comparison with SQLite's tie-breakers
(`get_tie_breaker_from_seek_op`). An exact seek is placed as its inexact kind is, then asked whether
the record found equals the key. A delete leaves the cursor in the removed row's gap: the next row is
the first after it, the previous the last before it.

*Compact unique-integer indexes (`KeyOrder::UniqueIntBe8`, `ORDER_V2_UNIQUE_INT_BE8`, W2-1).*
A persistent unique index on a single ascending non-expression column of a rowid table (non-partial,
`BINARY` collation) whose schema guarantees every indexed value is a non-NULL integer—any
PostgreSQL `int2`/`int4`/`int8` `NOT NULL` column, or a SQLite `STRICT` `INTEGER`/`INT` `NOT NULL`
column (`Schema::index_is_unique_int_be8`)—stores each entry as an 8-byte sign-flipped big-endian
key (`rowid_key(int)`) with the 8-byte big-endian table rowid as value, marked byte-ordered on the
B-link tree and persisted with version byte `ORDER_V2_UNIQUE_INT_BE8 = 2` (while general indexes
keep `ORDER_V1_RECORD = 1`). A tree's `KeyOrder` is permanently fixed per tree ID once recorded
on first open (including lazily recording an unrecorded index tree opened after reopen), and
`ALTER TABLE ... ALTER COLUMN` rebuilds any index whose `UniqueIntBe8` eligibility flips
(`true -> false`, such as dropping `NOT NULL` or changing `INTEGER -> TEXT`, or `false -> true`,
such as adding `NOT NULL`) into a fresh B-tree root page, updates `sqlite_schema.rootpage`, and
destroys the old root page so the new tree records the order the post-ALTER schema requires.
`VersionedCursor` translates between `[int, rowid]` records and
`(rowid_key(int), rowid_be8)` at its boundary while preserving full SQLite value-order seek
semantics (NULLS order, floats, texts, blobs, ties). Non-`STRICT` SQLite tables never take
`UniqueIntBe8`, preserving SQLite's flexible typing. Single-key equality `SELECT` statements over
eligible indexes (`SeekGE` + `IdxGT` + `DeferredSeek` -> `ResultRow`) execute as 2-hop zero-VDBE,
zero-allocation point lookups (`RowidPointLookupPlan` + `FastRowidCache`) on both `Statement::step`
and `Statement::try_stream_point_fast` / `_in_burst`, with identical snapshot pinning and SSI
safe-snapshot checks as 1-hop `SeekRowid` lookups; non-eligible unique indexes skip 2-hop plan
compilation at prepare time so they pay zero fast-path overhead at runtime.

*Evidence.* `storage/versioned/conformance.rs`: random sequences of 2,000 operations each, in the
executor's grammar (an insert after the seek for its key, a delete of the row the cursor is on, steps
from a row or a write, every seek kind with `TryAdvance` followed by its step), on the current
engine's B-tree cursor and the versioned one through `CursorTrait`, compared after every step (the
seek's answer, whether the cursor is on a row, its rowid and record) and in full at the end. It runs
on a table, an ascending binary index of (a, b, rowid), and an index whose first column descends and
whose second compares under NOCASE, with records that differ only in case put over each other. Beside
it: a reading cursor walks and seeks its snapshot exactly while 4 writers commit rows into its leaves
and split them; a cursor sees writes made through another cursor of its transaction; a reading
cursor refuses writes (`ReadOnly`).

*Falsified by.* A sequence of the executor's operations after which the two cursors differ; a
snapshot's walk that misses or repeats a row while other transactions split its leaves.

*What step 2 needs from it.* A comparison per tree (`Database::open` takes one for all trees; an
index's is `KeyOrder::index`), trees made and dropped by the catalog (`btree_destroy` is refused
until then), overflow for rows past a cell's bound (refused now, `TooBig`), the connection's
transaction behind `Access::Write` (begin, commit, rollback, savepoints from decision 4's versions),
and the connection's pager for `get_pager`.

## 10. Memory: versions pruned between snapshots, one budget, typed refusals

**Decision.** Collection keeps, of a row's older versions, only those an open snapshot sees: for
each open snapshot the newest version at or before it unless it sees the row's newest, every
version after the last commit read with the snapshots and the newest at or before it (what a
snapshot opened meanwhile may see), and the version an open writer replaced (its rollback's). A
long reader so holds one version a row, not one an update. Every byte kept beside the pages (row
versions and their heads, each transaction's write and read records, the commits kept for
validation) is charged to one budget, reserved before anything changes and refused past it with a
typed `MemoryBudget`, the change refused whole. Commits are kept for validation only while a
transaction begun before them is open: a read-only snapshot never validates. A transaction's reads
that the budget can't take become its whole tree, one span. Whether a tree is already read whole is
one check per kept read however many spans are kept (`Reads::whole`: a `tree & 63` bitmask rules
most trees out, and a set of the trees read whole decides the rest, so trees 1 and 65 never stand
for each other). The set's room is taken before a read that makes a tree whole changes anything,
so a refused allocation leaves the reads as they were; its capacity is charged as the points' and
spans' backing capacity is, with the pooled read buffers' slack when the transaction ends. A
commit kept for validation keeps the points and spans alone: before the commit publishes, the
set goes back to the transaction's pooled buffers, emptied, with its capacity's charge, and the
kept commit is charged for the rest. An index build's walk of its source table beside its
index probes keeps a million spans in linear time and still validates every one
(`Txn::validate_fully`, `AC-NS.2.1`). The budget is the shell's
(`Versioned::with_budget`, the process's memory as `crates/amphora/src/memory.rs` learns it where
it runs); until the shell opens this storage, the pool's own bytes.

**Why.** The low watermark alone bounds versions by the oldest snapshot: one reader held an hour
keeps every version written since, which no budget survives. Pruning between snapshots bounds them
by rows times open snapshots; the budget turns what is left into a refusal a caller can handle
instead of the process running out of memory. Escalation keeps a long serializable reader running:
a coarser record refuses more, never fewer.

**Sources.** Böttcher, Leis, Neumann, Kemper, "Scalable Garbage Collection for In-Memory MVCC
Systems", PVLDB 12(6), 2019 (Steam: eager pruning of versions no active snapshot sees). Lee et al.,
"Hybrid Garbage Collection for Multi-Version Concurrency Control in SAP HANA", SIGMOD 2016
(interval collection). Alhomssi, Leis, PVLDB 2023 (LeanStore: version records in the buffer
manager, bounded by it). Ports, Grittner, PVLDB 5(12), 2012 (PostgreSQL SSI: predicate locks
promoted to coarser grains when memory runs short). The MySQL reference manual, "InnoDB
Multi-Versioning" (undo in buffer-pool pages).

**Evidence.** `version.rs`'s T-G8.2.1 soak (one reader, 32 writers, a collector; precision locking
and SSI), T-G8.2.2 and T-G8.2.3.

**Falsified by.** The hour-long soak (`AMPHORA_G8_SOAK_SECONDS=3600`) finding the budget held past
its limit, an untyped failure, a scan that isn't its snapshot's, or bytes not given back; or a
workload whose refusals under the budget a version store out of memory (LeanStore's graveyard)
would have avoided at a cost the suite accepts (the step this leaves open).

## 11. The log in lanes: one group-committed log, or a log a writer

**Decision.** The redo log is in lanes, each its own pair of files; a writer takes a lane
(`Database::lane`) and appends its commits' records to it. One lane is one group-committed log (decision
6); a lane a writer is per-thread logging. Commit timestamps run with no gap, every commit logging
one record under the publish lock, so the lanes merge by timestamp alone: a commit is acknowledged
once every lane is durable through it (a lane holding nothing at or before it already is, with no
I/O; one holding some is flushed by whichever waiting thread takes its lock first), and recovery
replays from the checkpoint to the first timestamp no lane holds, then cuts every lane after the
last record it replayed, so a record past a gap (never acknowledged) can't be read back beside the
commit that takes its timestamp next. No timer and no group size: each flush carries what arrived
in its lane while the one before it ran, so groups follow the device's flush time as it is, flush
by flush (`Database::log_counters`: flushes and the records they carried). On Linux, with the
engine's `io_uring` feature, a flush is its write and a data flush linked in one submission, a ring
a file (`storage/versioned/uring.rs`); elsewhere a positional write and `sync_data`.

**Why.** One log's flush lock makes every commit wait for the flush before its own: up to two
flushes. Lanes flushing side by side put as many flushes in flight as there are writers, which NVMe
serves at once; whether the file system lets them overlap (btrfs commits its log one flush at a time,
store.md decision 4) is what the measurement decides, lane count 1 against one a core, on the same
binary.

**Sources.** Haubenschild, Sauer, Neumann, Leis, "Rethinking Logging, Checkpoints, and Recovery for
High-Performance Storage Engines" (SIGMOD 2020): a log per worker thread, merged at recovery; their
remote-flush avoidance acknowledges a commit before other logs are durable when it depends on none of
them, which recovers a set of commits closed under dependency, not a prefix: this storage keeps the
prefix (decision 8's falsifier), and pays for it only where another lane holds an earlier commit not
yet durable. Haas, Leis, "What Modern NVMe Storage Can Do, And How To Exploit It" (PVLDB 16(9),
2023): NVMe needs many requests in flight, and io_uring puts them there. Johnson et al., Aether
(above): flush pipelining.

**Evidence.** `redo.rs`'s tests: a commit on one lane flushes it and every lane holding an earlier
commit, and no idle lane; 8 threads on 4 lanes merge back in order; the merge stops at the first
missing commit and cuts each lane there; records out of order or twice are refused as damage.
`durable.rs`'s: commits racing checkpoints (pages copied as writers change them) recover a prefix on
one lane and on eight; a crash at many points on one lane and on three. T-T1.3.1
(`tests/versioned_crash.rs`): each seed's workload (one to four lanes, open transactions across
checkpoints) crashed at every disk operation it makes, the power cut keeping each unflushed write
whole, torn or lost; 200 seeds in every gate, 10,000 on their own: acknowledged commits lost 0.
Not yet measured: `amphora-bench --vlog` (AC-T1.4.2, AC-T1.4.3).

**Falsified by.** At 32 writers on NVMe, per-thread lanes' commit p99 not at most half one log's
(AC-T1.4.2), in which case one lane stays the default and the lanes go; an acknowledged commit lost
in T-T1.3.1.

## 12. Large rows as chunk rows of an overflow tree; trees made and dropped as records of their own

(G7 step 2, `AC-NS.2.4`, `AC-NS.2.5`; `crates/engine/storage/versioned/{overflow,durable}.rs`.)

**Decision.** A value with at least as many bytes as its cell has room for beside its key keeps
exactly that many in its cell; the rest goes, in chunks of the most a cell holds beside the chunk's
key, into the database's overflow tree under (tree, key, chunk number), written by the same
transaction. A cell's value of exactly the room is how a reader knows to look for chunks. The room
and the chunk size come from the page format (`page.rs`: `MAX_CELL`, a quarter page with its slot,
less the two `u16` lengths); the longest value is SQLite's `SQLITE_MAX_LENGTH`
(sqlite.org/limits.html), which bounds every walk of a row's chunks. A page splits by bytes, the new
cell counted, at the first cell past half the bytes: each half then holds at most half plus one cell
and one bound, which a quarter-page cell keeps within a page. Making or dropping a tree is a redo
record of its own, durable before it returns, taken with row changes and checkpoints held off; a
checkpoint lists a dropped tree's root as 0. A drop takes effect at its record's timestamp: the
current state (writes, `open_changes`, checkpoints' roots) and every snapshot that began at or after
it are refused the tree, while a snapshot that began before still reads it, as it reads every row
(`Versioned::drop_tree_at`; `TreeSlotEntry::dropped_at`, one atomic load beside the slot's tree
handle). The drop is marked while its record publishes, under the publish lock before `visible`
reaches its timestamp (`Versioned::ready_drop` checks the tree and reserves its `pending_drops` entry
before the record is logged, `DropReady::mark` stores it), so no snapshot that has the record reads
the tree. A handle kept past one operation (a cursor's, the rowid point fast path's: `HeldTree`)
carries the catalog epoch and drop timestamp it was taken with, and serves only the snapshots and
writes the tree is there for; a commit's buffered writes, checkpoints' corrections and recovery's
version clearing see the current state, and commit validation, which needs only a tree's order,
finds it while the slot is there. The slot is retired (`TreeTable::drop_tree_advancing`, then epoch
reclamation) once the low watermark (`Clock::low_watermark`) reaches the drop, at the next collection
or drop; until then it waits in `Versioned::pending_drops`, at most one entry per tree id. A drop, or
a retired slot still waiting for the operation epochs that may read it, keeps collection owed
(`Versioned::has_pending_drops`); when no row versions are owed the background collection retires
and reclaims them alone (`Versioned::reclaim_dropped_trees`) rather than sweeping every live tree's
heads. A tree's order is recorded only while the tree is live (`Database::order_tree` checks it
under the exclusive gate), so no order of a dropped tree reaches the log or `orders`. A
versioned index's key order stays with the switch (`Switch::check` reads by it). `Versioned::drop_tree`, for a
tree no reader can have seen (recovery's replay, a making whose record failed), drops it for every
snapshot at once.

**Why.** Chunks as ordinary versioned rows get snapshots, first-writer-wins, rollback, savepoints,
the redo log, checkpoints' lists and recovery from the code that already does them for rows
(decisions 4, 6 to 8), where SQLite's overflow page chains (sqlite.org/fileformat2.html, 1.6) would
need versions, logging and recovery of their own. The other way, a header byte on every value naming
whether it continues, costs a byte and a branch on every row to serve the few that overflow; it is
the reversible alternative and Ada's to choose.

**Evidence.** `durable.rs`'s `ns2_4_*` tests (every snapshot, savepoints, recovery, a crash at each
of many writes) and `ns2_5_*` (reopens, power cuts, a crash at each write of trees made and
dropped); `page.rs`'s `ns2_4_splits_by_bytes_fit_cells_of_the_largest_size`.

**Falsified by.** The corpus's large-row classes measuring the chunk reads (one descent a chunk)
slower than the current engine's overflow chains by more than the plan's bar, or a split that finds
no room for its cell.

## 13. The switch: a connection's B-trees on the versioned storage, the pager beside it

(G7 step 2, `AC-NS.2.1`; `crates/engine/storage/versioned/switch.rs`, `crates/engine/vdbe/execute.rs`.)

**Decision.** A connection opened with `ConnectOpts::with_versioned_storage`, or any connection
while `AMPHORA_STORAGE=versioned` is set, puts the database's B-trees on the versioned storage: the
first such connection makes it (in memory for a memory database or one on the engine's memory IO,
else in `<path>-versioned/`) and every connection after it uses it. The executor's `OpenRead` and `OpenWrite` open a
`VersionedCursor` on the tree whose id is the root page, `CreateBtree` makes a tree, `Destroy`
drops it once the transaction commits (a tree it made is dropped if it rolls back or its commit
fails, or as the transaction ends if a failed statement or a savepoint rolled back to made it; a
DROP so undone is forgotten), and
`ClearBtree` removes its rows; the SQL transaction is one storage transaction, begun by
its first cursor and committed (durable before it returns) or rolled back where the pager's
transaction ends, and each write statement in an explicit transaction holds a savepoint of it
(SQLite's statement journal), rolled back to if the statement fails. An index's tree (or a WITHOUT
ROWID table's) is ordered by the key its first cursor brings (`IndexInfo` from the schema): the tree
is empty until then, so nothing is compared before; the order is kept for the tree and every later
cursor, and recorded in the redo log (and each checkpoint's list) before a row of the tree is
written, so a reopened database orders the tree before it replays a row of it; at open the schema
is read from tree 1. The planner prices a page read as resident: the pool keeps every page in a
frame, and the pager's miss ratio, from fetches it no longer makes, would price each as read from
the file. Tree 0 is never named (SQLite's pages
start at 1), tree 1 is `sqlite_schema`, tree 2 the overflow tree, and each tree made later takes the
next id, which `sqlite_schema` records as its root page. The pager still runs beside it for the
database header (schema cookie, user version), and only a program that writes the header (a
`SetCookie`, the journal mode, a vacuum: `PreparedProgram::writes_pager_header`) takes the pager's
write lock, as it runs, even in a transaction that began without it; every other write transaction
holds only the pager's read, so writers through SQL run at once and conflict only on the rows they
touch, as the storage's first writer's win decides (lane g7s2-16). Two schema changes still run
one at a time, by the pager's lock. A writer of rows checks the schema cookie against its own
snapshot only, so a schema change committed beside it would go unseen: the storage keeps the
timestamp of the newest commit that changed `sqlite_schema` (`Versioned::keep_catalog`, moved
under the publish lock), and a transaction that changed rows and began before it is refused at
commit with `SchemaConflict` and rolls back (lane g7s2-17), as the MVCC store refuses it and as
PostgreSQL's DDL locks hold writers off: never committed against a catalog it didn't compile
against (an index it left its rows out of). It refuses every writer begun before any schema
change; a rule at a table's grain is a later A/B. A transaction that wrote the header commits it
inside the storage's commit (lane g7s2-18): once the storage has validated it and made its redo
record, under the publish lock and before its rows are published, the pager commits the header, so
a refusal (a conflict, `SchemaConflict`) comes before the pager commits and rolls both back, and
the pager's failure rolls the storage's back; the shared schema takes the change only once the
rows are published. The pager committed first before: a schema change the storage then refused
left its cookie committed, and its schema, naming a tree the storage dropped, every connection's.
The storage's publish lock is held across the pager's commit of its header, which only DDL and
pragmas pay. That commit order leaves a gap, inside the publish lock, where another connection can
read the new cookie before the rows are published (lane g7s2-19): a schema reload that read the
cookie then passes through the publish lock before it reads the schema rows
(`Switch::await_published`), else it kept the older rows under the newer cookie and gave them to
every connection; and a writer's limit is the storage's newest commit read just before its pager
began the read its cookie checks see (`Switch::pager_read_begins`, `Txn::schema_seen_by`), not its
snapshot's start, which can come after a schema change its checks missed. The limit can be a
little older than the pager's read, so a schema change committed in between refuses a writer
that would have passed: a retry, never a wrong commit. Attached databases on the versioned storage
commit their pager's part the same way, inside their storage's commit. The storage sets no memory aside: it takes its
pages' frames and its row versions' bytes from a memory source as they grow, and gives them back as
it lets them go (`storage::versioned::memory::Source`, `ConnectOpts::with_memory`). Amphora's shell
gives its process memory budget (`amphora::memory::StorageMemory`, as caches; store.md, "Decision
(lane constants): one process memory budget", MB.1), which every database of the process shares and
which grants a use what the rest of the process leaves it, by measured use; without one, the
storages of the process share the machine's memory (`memory::machine`). No fraction is picked, and
none is split between pages and versions. The pool makes its frames as pages need them, in runs
that double, each run's bytes taken from the source; a run refused, the pool evicts among the
frames it has (decision 14). The versions take from the source as a dynamic table grows: doubled
when full, halved down to twice what is held once that falls under a quarter (Cormen et al.,
*Introduction to Algorithms*, section 17.4), so the source is asked once per doubling, not per row.
The redo log takes a lane per thread the machine runs (decision 11). Off by default: the pager's B-trees stay the engine's
storage until the suites pass on this one (the design's stage 5).

**Why.** The executor already drives every B-tree through `CursorTrait` (decision 9), so swapping
the cursor at the three opcodes that make one is the whole of the executor's change: every other
opcode, the planner and the schema code run unchanged on both storages, which is what lets the same
suites judge them. Tree ids as root pages keep `sqlite_schema`'s `rootpage` column meaning what it
means to every reader of the schema.

**Evidence.** `sql.rs`'s `t_ns_2_6_*` tests: the same CREATE TABLE, INSERT (a row past a page among
them), SELECT, explicit transactions, rollback, UPDATE and DELETE through both storages answer alike,
and the versioned run's table sits on tree 3. `sql.rs`'s `ac_ns_2_1_*` tests: two connections'
open transactions writing different rows both commit (BEGIN and BEGIN IMMEDIATE), two writing one
row see the second refused with a conflict, and two schema changes still run one at a time;
`ac_ns_2_1_a_schema_change_the_storage_refuses_leaves_nothing`: an index build the storage refuses
leaves the cookie and the schema rows as they were on every connection. The validations' control,
`Validation::Snapshot`, refuses no index build over rows changed beside it, and is set only on
storages the Elle checks and the validations' bench make, never on SQL's.

**Falsified by.** An engine suite that passes on the pager and fails on the switch for a reason the
cursor interface can't carry; or the header kept by the pager disagreeing with the trees after a
crash between the two (the header moves into the catalog with `sqlite_schema`'s own tree, G7 step
2's next piece).

## 14. Eviction: CLOCK to a spill file, slots by page number, reads verified once, a typed bound

(G7 step 4, `NS.4`; `crates/engine/storage/versioned/pool.rs`, tests in `evict.rs`.)

**Decision.** A database's pool holds the frames its room grants (`pool::Room`): a fixed count, or
as many as its memory source grants, a run at a time (decision 13). Pages are read in as they are asked for and
evicted by CLOCK (decision 2's rule, the reach prototypes' shared eviction, G7 step 3): a frame whose
reference bit is clear and whose latch no one holds; a clean frame is reused at once, a dirty one is
first written to the spill file, page `n` at `n` pages in. The data file still changes only by
checkpoints (decision 7), so the spill file is emptied as the pool opens and never read by recovery:
eviction needs no ordering against the redo log, and recovery is decision 8's unchanged. A page's
newest bytes out of the pool are the spill file's once it was spilled, else the data file's; a page
read in is checked once, as it enters the pool, against the low 32 bits of XXH3 of those bytes,
taken when the pool wrote them out or, for the data file, as it opened. Page numbers reach frames
through a direct array, one 16-byte slot a page (frame, spilled mark, the epochs of decision 7's
copy-on-update, checksum), in buckets that double so it grows without moving: G7 step 3's design
(c). A page's version for decision 3's copies is its frame's, started past the highest version any
evicted frame reached each time a page is read in, so no copy from an earlier stay matches. Every
frame latched, or a page that left its frame on as many tries as there are frames, is refused with
`MemoryBudget`; a pool without a disk keeps every page resident and refuses past its frames with
`DatabaseFull`, as before. A checkpoint writes its journal a page at a time as `Pool::copy_owed`
hands the pages over, its seal last over the body's hash, and recovery checks the journal and
writes its pages home a page at a time: neither holds more than one page of it in memory, however
many pages were written since the last checkpoint (the journal's body: its stamp, its list's length
and list, then its pages to the end).

**Why.** In-place write-back between checkpoints would break decision 8: recovery starts from the
last checkpoint's pages and replays logical row changes, and a page written home early (a split's
half, a row of a transaction still open) leaves a file no replay can repair. Writing evicted pages
aside keeps the checkpoint's image whole, as shadow paging does (Lorie, "Physical Integrity in a
Large Segmented Database", TODS 1977), at the cost of a write per dirty eviction. CLOCK over
LeanStore's cooling stage: CLOCK is what the three reach prototypes share and the model test checked
under 32 threads; the cooling stage (Leis et al., ICDE 2018) pays off with swizzled pointers, which
the coordinator's choice among the prototypes hasn't made. The direct array because decision 7's
copy-on-update already needs state for every page, resident or not: the frame index rides in the
same slot (vmcache's translation, Leis et al., SIGMOD 2023, without the virtual memory). 32-bit
checksums: PostgreSQL keeps 16 bits a page (`src/include/storage/checksum_impl.h`).

**Evidence.** `evict.rs`: a database of more than ten times its 24 frames written, rewritten across
a checkpoint, read back and reopened; a crash at every disk operation of a workload that spills and
checkpoints recovers a prefix of its commits at least as long as the last acknowledged durable; the
pool's model test with eviction, 32 threads on 8 frames over 64 pages, every read whole and every
owner reading its last write. `pool.rs`: a spilled page damaged on disk refused as corrupt; every
frame latched refused typed. `durable.rs`: every crash test, through journals written and read a
page at a time.

**Falsified by.** The coordinator's 10M-row corpus run in a pool a tenth of the data with resident
memory more than 10% over the budget, or slower than the reach design chosen by the numbers. What
isn't bounded by the pool yet, and would show there: a page first written
during a checkpoint's copy keeps its old bytes in memory until the copy takes them; the slots are 16
bytes a page of the database (0.4% of it, 3.9% of a pool a tenth of it, up to twice that in a bucket
just made).

## 15. Read-ahead runs: one read for a sequential walk's next pages, sized by the measured cost

(Query speed step 2, `QT.2`; `crates/engine/storage/versioned/pool.rs`, `disk.rs`; behind
`AMPHORA_READ_AHEAD=runs`, or `Pool::set_read_ahead`, off by default.)

**Decision.** A miss on the page after the last page the pool read in is a sequential walk's: the
pool reads that page and the pages after it in one read (`Disk::read_run`: one `preadv` on Unix, the
kernel scattering the run straight into the frames, no staging copy; one operation in the
simulator), as many as the run the measured costs give. The pool fits a least-squares line through
every read it made with read-ahead on, its time against its pages: `fixed`, what an I/O costs
whatever it carries, and `each`, what a page more costs (the sequential bandwidth's inverse), each
read with the same weight, nothing picked. The run is `ceil(fixed / each)` pages: there a page costs
twice what an endless run's would, and past it each page more saves less than it costs to read, a
page the walk may never reach (the break-even between an access's fixed cost and its transfer: Gray
and Graefe, "The Five-Minute Rule Ten Years Later", SIGMOD Record 26(4), 1997). Until two sizes are
measured, or while noise hides the slope, the run is twice the largest read so far, so each run
measures a size not measured yet (doubling: the search of an unbounded line whose worst case over
the best is least, Baeza-Yates, Culberson and Rawlins, "Searching in the plane", Information and
Computation 106(2), 1993). The pool's budget bounds it by a stated rule: a page read ahead
takes only a frame never used, or one whose reference bit is clear and which no one latches (one
sweep of the frames made at most, the bits left as they are; a never-used frame only while the
pool's room grants its run, so a shared pool's source decides, CP-T1.3), and a run holds at most
the pool's frames less one; so a
run never evicts a page CLOCK hasn't found cold, never latches every frame, and holds no memory past
the frames but the list of its buffers. A full budget shrinks a run, down to the page asked for
alone. A page joins a run only while it isn't resident, comes from the same file as the page asked
for (the data file, or the spill file at the same offsets), has bytes there, and its loading stripe
can be had without waiting; the run stops at the first that can't. Each page is checked against its
checksum once as it comes in (decision 14's check): the page asked for failing is refused as a
plain miss's is, a page after it failing or past a short read is left out and its own read meets
it. Pages read ahead come in with their reference bits clear, CLOCK's first to go if the walk
doesn't reach them (the cold end PostgreSQL's ring gives a large scan, `src/backend/storage/buffer/README`).
A miss allocates nothing (the page is read into its frame), checks its checksum once, and ends
inline, with no completion to call back; a run allocates the list of its buffers, once a run.
Read-ahead runs only where the disk reads a run in one I/O (`Disk::reads_runs`): Unix's files and
io_uring's (through the same `preadv`) and the simulator; Windows reads a page at a time until a
scatter read there is built (`ReadFileScatter` needs unbuffered, page-aligned handles).

**Why.** Out of cache Amphora grew 19.4x from TPC-H SF 1 to SF 10 where PostgreSQL grew 11.3x, with
one synchronous 4 KiB read a miss and no read-ahead (the query-speed plan's research, f17, f18, f35).
PostgreSQL 17 combines up to 128 kB of adjacent blocks into one read by default (`io_combine_limit`,
f34); here the run comes from this machine's own costs instead of a stated size, since NVMe's fixed
cost against its transfer differs by device and by whether the page cache answers (Haas and Leis,
"What Modern NVMe Storage Can Do, And How To Exploit It", PVLDB 16(9), 2023). Detecting the walk in
the pool, from the page numbers it reads in, keeps the change to the pool and the I/O path while the
cursor's own walk is reworked beside it (G7 step 2 to 6).

**Evidence.** `pool.rs`: `qs2_answers_are_identical_with_read_ahead_on_and_off` (sequential,
backwards, strided and repeated walks over data-file, spilled and newly handed-out pages: the same
bytes, one read a page off, fewer reads than pages on); `qs2_read_ahead_never_reads_past_the_budget`
(runs asked for 1,000 pages in a pool of 6 frames, one latched: none longer than 5, no frame past 6,
a pool of one frame reads none); `qs2_a_page_read_ahead_that_fails_its_checksum_is_not_served`;
`qs2_runs_over_files_read_each_page_as_written` (`preadv` over a directory's files);
`qs2_a_run_is_the_measured_fixed_cost_over_the_cost_of_a_page`. `tests/versioned_crash.rs` passes
with the switch off and on. The run's length and the time saved are the coordinator's to measure.

**Falsified by.** TPC-H SF 10 on the versioned storage with `AMPHORA_READ_AHEAD=runs` no faster
than without, or JOB more than 5% slower (runs read for walks that don't go on). Known limits: the
walk is detected pool-wide from the last page read in, so two scans interleaving misses read no
runs (a cursor's own hint is the next step, in `cursor.rs`); runs are read synchronously, one in
flight at a time; the B-tree's leaves are sequential in the file only as far as they were written
in order.

## 16. Wave-4 versioned storage: `MAGIC_V2` redo, prefix-safe parallel lanes, A/B-gated cyclic ring, credit budget, and dynamic `page_size`

(Wave 4, `W4-C0` locking contracts for `W4-C1` through `W4-C5`; serves `CP-T1.3` (`AC-T1.3.1`–`AC-T1.3.6`, `T-T1.3.1`, `T-T1.3.2`), `CP-T1.4` (`AC-T1.4.1`–`AC-T1.4.4`, `T-T1.4.1`), `NS.2` (`AC-NS.2.1`, `AC-NS.2.3`–`AC-NS.2.5`, `T-NS.2.4`–`T-NS.2.6`, `T-NS.2.10`), `NS.4` (`AC-NS.4.1`, `AC-NS.4.2`, `T-NS.4.1`, `T-NS.4.2`), `G8.2` (`AC-G8.2.1`, `T-G8.2.1`), `MB.1` (`AC-MB.1.1`, `AC-MB.1.2`, `T-MB.1.1`, `T-MB.1.5`), `CB.1` (`T-CB.1.1`, `T-CB.1.3`), and `CS.2` (`AC-CS.2.1`, `AC-CS.2.2`, `T-CS.2.1`, `T-CS.2.2`). Every symbol and line citation below is verified verbatim at `19ed60d23`.)

**Context.** Decisions 6, 7, 8, 10, 11, 12, 13, and 14 established the versioned storage's single-copy buffer pool, B-link trees, MVCC undo chains, row-level redo lanes, copy-on-update checkpoints, and spill-file eviction. Profiling and inspection at `19ed60d23` expose five structural bottlenecks on the durable write path that must be fixed without weakening serializability (`AC-T1.3.6`), power-cut prefix durability (`T-T1.3.1`, `T-T1.4.1`), zero-`unsafe` discipline (`CLAUDE.md §12`), zero-picked-constant discipline (`CLAUDE.md §5`), or the five first-class platform targets (`aarch64-apple-darwin`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` on both 4 KiB and 64 KiB page kernels, `x86_64-pc-windows-msvc`, and `aarch64-pc-windows-msvc`; Intel macOS `x86_64-apple-darwin` excluded):

**Pre-release greenfield format policy (`RULES.md` `2026-12-01T18:15Z`, `2026-12-01T18:39Z`, `yagni`).** Amphora is pre-release and not deployed in production anywhere. External SQLite 3.54.1 / PostgreSQL 19 (`REL_19_0`) SQL and wire compatibility and every ACID/durability gate remain absolute, while internal on-disk storage formats (`MAGIC_V2` redo records, redo file layout, and paired `HEADER_MAGIC_V2`/`JOURNAL_MAGIC_V2`) optimize cleanly as single native formats with fail-closed `LimboError::Corrupt` detection — carrying zero dead v1 writers, dual-read shims, live legacy-upgrade state machines, or pre-release downgrade gymnastics. Once Amphora ships externally, subsequent wire and on-disk changes become strictly append-only (`CLAUDE.md`, *Working here*).

1. **On-lock redo encoding and per-op allocations.** `VTree::put` (`version.rs:1477-1512`) and `VTree::remove` (`version.rs:1515-1557`) clone every key and value into `Txn::ops: Vec<Op>` (`version.rs:325`). At commit, `Database::commit_with` (`durable.rs:1105-1143`) runs `Redo::ready` -> `redo::encode` (`redo.rs:86-125, 347-355`, copying ops twice and hashing the whole body with `XxHash3_64`) and `Database::whole` (`durable.rs:1121-1126, 1253-1288`) *inside* `Clock::publish` (`version.rs:878-891`).
2. **Serial full-lane mutex sweeps and static lane count.** `switch::open` (`switch.rs:97-99`) opens `available_parallelism()` lanes statically, while `Redo::sync` -> `Redo::sync_all` (`redo.rs:402-415`) loops serially over every lane and `flush_through` (`redo.rs:419-464`) acquires `lane.ends` and `lane.pending` mutexes even on completely clean lanes because untouched lanes leave `lane.durable < ts` and `Redo::durable()` (`redo.rs:481-487`) takes `min` across all lanes.
3. **Unproven cyclic overwrite vs fresh pre-allocated turn files.** Pre-allocating redo files avoids extent-allocation stalls on rollover, but overwriting recycled segments can lose to fresh pre-allocated files on SSDs and Copy-on-Write filesystems (`CASSANDRA-6809`, `CASSANDRA-8771`, `CASSANDRA-8729`) and requires deadlock-free full-ring handling and strict direct-I/O alignment across all five targets.
4. **Global mutex contention in `version::Budget`.** `version::Budget` (`version.rs:189-297`) guards every row-version, transaction-op, and validation-read reservation behind a single `Mutex<Held>`. Sharding it without cross-use idle-credit reclaim would starve `Pool`, `Columns`, peer databases, and `crates/amphora/src/memory.rs`'s five `Use` classes (`Queues`, `Images`, `Caches`, `Chunks`, `Sessions`, `crates/amphora/src/memory.rs:187-202`).
5. **Hardcoded 4 KiB `PAGE_SIZE`.** `page::PAGE_SIZE = 4096` (`page.rs:32`) is compiled into `page.rs`, `overflow.rs`, `pool.rs`, and `durable.rs` (`HEADER_MAGIC`/`JOURNAL_MAGIC`), forcing 4× extra splits and overflow chunks on wide rows on 16 KiB Apple Silicon and 64 KiB Linux arm64 hosts while `page::init` (`page.rs:128-140`) stores cell offsets as `u16`, which overflows at 64 KiB (`to_u16`, `page.rs:122-124`).

All five contracts below are locked before any `W4-C1`..`W4-C5` code lands.

### 16.1 Final native `MAGIC_V2` redo record format, capacity-charged `RedoBuf`, and off-lock encoding (`W4-C1`, `W4-C2b`)

**Decision.** Replace pre-release `MAGIC` (`0x4f44_5241`, `HEAD = 16`, `redo.rs:37-38`) with one final, single native redo record format (`MAGIC_V2`, `HEAD_V2 = 41` bytes) — deleting the retired v1 encoder and decoder cleanly (`yagni`, `RULES.md` `2026-12-01T18:15Z`). `MAGIC_V2` places `flags: u8`, `op_count: u32`, and `raw_len: u32` directly in the 41-byte header upfront in `W4-C1` so `RedoBuf::bytes` stores a pure encoded `Op` stream starting at byte `0` (zero offset-4 placeholder, zero staging copy for raw hashing or LZ4) and `W4-C2b`'s LZ4 compression never alters `MAGIC_V2`'s wire layout.

**Exact `MAGIC_V2` binary layout (`HEAD_V2 = 41` bytes, all multi-byte integers little-endian):**

| Byte offset | Width | Field | Type | Contract |
|---|---|---|---|---|
| `0..4` | 4 | `magic` | `u32` LE | `MAGIC_V2 = 0x3244_5241` (`b"ARD2"`, disjoint from retired `0x4f44_5241` `b"ARDO"` and `RING_MAGIC`). |
| `4..5` | 1 | `flags` | `u8` | Bit 0 (`FLAG_LZ4 = 0x01`): `0` = raw uncompressed `ops_stream`; `1` = `lz4_flex::block` compressed `ops_stream` (unprepended size; exact uncompressed byte count is `raw_len`). Bit 1 (`FLAG_EPOCH_MEMBER = 0x02`, `1 << 1`): `1` = parallel epoch-member commit written unsorted across thread-local stripes via zero-copy `pwritev` and admitted atomically on recovery iff covered by a valid durable `Op::EpochSeal` (forbidden on sealed containers and `Op::EpochSeal` records; see below). Bits 3 (`FLAG_HAS_COMMIT_SEC = 0x08`) and 4 (`FLAG_HAS_RAFT_INDEX = 0x10`) indicate optional 8-byte LE extended metadata fields before `header_hash`. All remaining reserved bits (`flags & !VALID_FLAGS_MASK`, i.e., bits `2` and `5..=7`, `0x04 \| 0x20 \| 0x40 \| 0x80`) MUST be `0`; any nonzero reserved bit in a header-authenticated record fails closed with `LimboError::Corrupt`. |
| `5..9` | 4 | `op_count` | `u32` LE | Number of encoded `Op` entries in `ops_stream`. Validated from the authenticated header before allocating or decompressing `raw_len`: `op_count <= raw_len / 13` MUST hold (matching `redo.rs:162`), and when `op_count == 0`, `raw_len == 0 && body_len == 0 && flags == 0` MUST hold; otherwise fail closed with `LimboError::Corrupt`. |
| `9..13` | 4 | `raw_len` | `u32` LE | Exact uncompressed byte length of `ops_stream`. When `flags == 0`, `raw_len == body_len` MUST hold; when `flags == 0x01`, `body_len < raw_len` MUST hold. |
| `13..17` | 4 | `body_len` | `u32` LE | Exact byte length of `payload` immediately following byte 40. |
| `17..25` | 8 | `ts` | `u64` LE | Commit timestamp assigned monotonically under `Clock::publish` (`version.rs:878-891`). Not duplicated inside `ops_stream`. |
| `25..33` | 8 | `body_hash` | `u64` LE | `twox_hash::XxHash3_64::oneshot(payload)` over the exact `body_len` on-disk payload bytes, computed **off-lock** in safe Rust (zero `unsafe`). |
| `33..41` | 8 | `header_hash` | `u64` LE | `twox_hash::XxHash3_64::oneshot(&header[0..33])` over `(magic, flags, op_count, raw_len, body_len, ts, body_hash)` (33 bytes), computed in **O(1) under `Clock::publish`** in safe Rust, protecting every header field against torn writes and bit flips. |
| `41..41+body_len` | `body_len` | `payload` | `[u8]` | Raw `ops_stream` directly from `&txn.redo.bytes` (`flags == 0`) or `lz4_flex::block::compress_into(ops_stream, &mut out)` (`flags == 0x01`). |

**Uncompressed `ops_stream` layout (`raw_len` bytes, starting cleanly at byte offset `0`):**
- Exactly `op_count` concatenated, self-contained logical tree operations starting at byte `0` (with zero leading count prefix inside `ops_stream` or `RedoBuf::bytes`), using the exact `Op` encoding (`redo.rs:162, 210, 366, 626`): `tree: u64` LE, `kind: u8` (`1` = `Put`, `2` = `Remove`, `3` = `Made`, `4` = `Dropped`, `5` = `Ordered`, `6` = `Header`, `7` = `EpochSeal`, `8` = `EscrowAdd`, §16.6), `key_len: u32` LE + `key` (`0` bytes for `Made`/`Dropped`; `order` bytes for `Ordered`), and for `kind == 1` only `val_len: u32` LE + `value`, and for `kind == 8` `col_idx: u16` LE + `delta: i64` LE.
- Every logical mutation — primary table rows, every secondary-index entry, and every overflow chunk (`overflow.rs`) — is logged in full. Secondary-index ops are never omitted (`AC-NS.2.1`, `AC-NS.2.4`).

**Contiguous per-`Txn` `RedoBuf` (exact backing-capacity accounting) and off-lock commit pipeline (`W4-C1`, `W4-C2b`):**
1. **Pure-`Op`, capacity-charged `RedoBuf` (`data-structures-first`, `CLAUDE.md §2`):** Replace `Txn::ops: Vec<Op>` (`version.rs:325`) with a contiguous per-transaction `RedoBuf { bytes: Vec<u8>, op_count: u32, charged: u64 }` whose `bytes` buffer stores **only** the encoded `Op` stream starting at byte `0` (never a 4-byte `op_count` prefix!) and charges **`bytes.capacity()`** — the exact allocated backing capacity, **never `bytes.len()`** — to `version::Budget`, maintaining the hard invariant **`u64::try_from(redo.bytes.capacity())? == redo.charged`** across construction, append, failed append, savepoint rollback, commit, abort, and `Clock::forget`:
   - *Zero-cost read-only start:* `RedoBuf::new()` starts empty (`len == 0, capacity == 0, op_count == 0, charged == 0`). Every write (including the first) appends `add = encoded_op_len` bytes directly at `bytes.len()` (`0` for the first op) and increments `op_count`.
   - *Zero-overshoot grow before mutation:* Let `old_cap = bytes.capacity()` and `needed = bytes.len().checked_add(add).ok_or(LimboError::IntegerOverflow)?`. If `needed <= old_cap`, append directly with zero budget call. Otherwise compute Cormen §17.4 doubling target `target = needed.max(old_cap.saturating_mul(2))`, compute checked `preferred_delta = u64::try_from(target.checked_sub(old_cap).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?` and `exact_delta = u64::try_from(needed.checked_sub(old_cap).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?`, request `version::Budget::reserve("a transaction's changes", preferred_delta)` first, and on `MemoryBudget` fall back to `exact_delta` (matching `version.rs:261-266`; if that is refused too, return `Err(MemoryBudget)` with zero allocation). Allocate with `bytes.try_reserve_exact(granted_target.checked_sub(bytes.len()).ok_or(LimboError::IntegerOverflow)?)` (avoiding implicit double-growth and panics; releasing the reservation and returning `LimboError::OutOfMemory` on allocation failure). Check `actual_cap = bytes.capacity()` immediately after allocation: if `actual_cap > old_cap.checked_add(reserved_delta).ok_or(LimboError::IntegerOverflow)?`, reserve the exact rounding surplus `u64::try_from(actual_cap.checked_sub(old_cap.checked_add(reserved_delta).ok_or(LimboError::IntegerOverflow)?).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?` from `version::Budget` (or shrink back to `old_cap`, release `reserved_delta`, and return `MemoryBudget` if refused), then set `redo.charged = u64::try_from(actual_cap).map_err(|_| LimboError::IntegerOverflow)?` and add the realized delta `u64::try_from(actual_cap.checked_sub(old_cap).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?` to `txn.charged` via `checked_add` (`txn.redo.charged` is tracked as a subtotal inside `txn.charged`, matching `txn.changed_cap_charged` below and §16.4). If `VTree::put`/`remove` subsequently fails before appending (e.g., `WriteWriteConflict`), shrink `bytes.shrink_to(old_len)`, update `redo.charged = u64::try_from(bytes.capacity()).map_err(|_| LimboError::IntegerOverflow)?`, and refund the exact `u64::try_from(actual_cap.checked_sub(bytes.capacity()).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?` delta to `version::Budget` and `txn.charged` (via `checked_sub`, failing loudly with `LimboError::InternalError` on underflow).
2. **Savepoint rollback with zero offset-4 ambiguity and mandatory shrink-before-refund (`Versioned::rollback_to`, `version.rs:2413-2476`):**
   - `Savepoint` (`version.rs:599-615`) stores `(txn: u64, ops_bytes: usize, ops_count: u32, changed: usize, locked: usize)` where `ops_bytes == txn.redo.bytes.len()` (`0` when taken before any write; exact end byte of the last written op once written) and `locked == txn.locked.len()`. A rollback truncates `txn.locked` to `sp.locked` and shrinks its backing buffer to that length **before** refunding the freed capacity from `txn.locked_cap_charged`, so locks taken and rolled back leave no charge behind.
   - Because `RedoBuf::bytes` contains only encoded `Op`s starting at byte `0`, walk `RedoBuf` with a zero-allocation borrowed `OpRef<'a>` cursor unconditionally over **`bytes.get(..sp.ops_bytes)`** (`kept`) and **`bytes.get(sp.ops_bytes..)`** (`later`) to restore rows identically (`AC-NS.2.3`). When a savepoint is taken before the first write (`sp.ops_bytes == 0, sp.ops_count == 0`), `kept` is empty (`&[]`) and `later` starts cleanly at byte `0` (the canonical first op byte) with zero header corruption.
   - Then update `RedoBuf`, `txn.changed`, and `version::Budget` in this exact order (using checked arithmetic throughout per `CLAUDE.md §1`):
     1. Record `old_cap = txn.redo.bytes.capacity()`, `old_changed_cap = txn.changed.capacity()`, and `removed_keys = txn.changed.get(sp.changed..).ok_or_else(|| LimboError::InternalError("versioned storage: savepoint changed index out of range".into()))?.iter().try_fold(0u64, |acc, (_, k)| u64::try_from(k.capacity()).ok().and_then(|c| acc.checked_add(c)).ok_or(LimboError::IntegerOverflow))?` (key heap payload capacities only — never inline `size_of::<(u64, Vec<u8>)>()`).
     2. Truncate `txn.redo.bytes.truncate(sp.ops_bytes)`, restore `txn.redo.op_count = sp.ops_count`, and truncate `txn.changed.truncate(sp.changed)` (dropping all rolled-back key buffers).
     3. **Shrink both backing buffers BEFORE refunding `version::Budget`:** call `txn.redo.bytes.shrink_to(sp.ops_bytes)` (releasing rolled-back heap immediately down to `sp.ops_bytes`, or `0` when rolled back to an empty savepoint) and `txn.changed.shrink_to(sp.changed)`. Both `txn.redo.charged == u64::try_from(txn.redo.bytes.capacity())?` and `txn.changed_cap_charged == u64::try_from(txn.changed.capacity().checked_mul(size_of::<(u64, Vec<u8>)>())?)?` (charged separately from element key payloads on growth in `VTree::take`, §16.4) are subtotals included inside `txn.charged` (`txn.charged == txn.redo.charged + txn.changed_cap_charged + sum_{(_, k) in txn.changed} k.capacity()`).
     4. Read post-shrink `new_cap = txn.redo.bytes.capacity()` and `new_changed_cap = txn.changed.capacity()`, compute checked `new_redo_charged = u64::try_from(new_cap).map_err(|_| LimboError::IntegerOverflow)?`, `new_changed_charged = new_changed_cap.checked_mul(size_of::<(u64, Vec<u8>)>()).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`, `redo_freed = u64::try_from(old_cap.checked_sub(new_cap).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?`, `changed_cap_freed = old_changed_cap.checked_sub(new_changed_cap).and_then(|d| d.checked_mul(size_of::<(u64, Vec<u8>)>())).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`, and `freed = redo_freed.checked_add(removed_keys).and_then(|n| n.checked_add(changed_cap_freed)).ok_or(LimboError::IntegerOverflow)?`, validate `new_txn_charged = txn.charged.checked_sub(freed).ok_or_else(|| LimboError::InternalError("versioned storage: transaction charge underflow".into()))?` **before** refunding (failing loudly on any accounting underflow instead of silently saturating to `0`!), set `txn.redo.charged = new_redo_charged`, `txn.changed_cap_charged = new_changed_charged`, and `txn.charged = new_txn_charged`, and refund **only the exact realized delta** `freed` (never `old_len - new_len` and never inline slot bytes for retained `txn.changed` capacity!) to `version::Budget` (`release_on(txn.budget_shard, freed)`).
   - *Guarantee:* `retained_capacity == charged` holds unconditionally for both `txn.redo.bytes` and `txn.changed` after every savepoint rollback — rolling back a 1 MiB (`1,048,576 B`) write to a 19-byte non-empty savepoint shrinks `capacity` from `1,048,595 B` to `19 B` before refunding `1,048,576 B`, and rolling back to an empty savepoint (`ops_bytes == 0, changed == 0`) shrinks both capacities to `0 B` and `txn.charged` to `0 B`, leaving zero uncharged heap.
3. In `Versioned::commit_logged` (`version.rs:2028-2099`) and `Database::commit_with` (`durable.rs:1105-1143`), **before** acquiring `Clock::publish`:
   - Run `put_back_unwritten(&mut txn, d)` (`Versioned::put_back_unwritten`): `txn.locked` holds each row `VTree::lock` took as its index in `txn.changed` (`LockedRow`, capacity charged in its own `txn.locked_cap_charged`, never in `read_bytes`, so an SSI commit kept for concurrent readers never holds it), and a lock followed by a put or remove of the same row while it is the newest lock is marked `written`. When every lock is marked, it clears `txn.locked` in place and returns with no scan; otherwise it scans `&txn.redo.bytes` via `OpRef<'a>` for the unmarked ones and puts back those never written. A rollback to a savepoint truncates `txn.locked` to the savepoint's count and clears the marks of the locks it keeps.
   - Let `raw = txn.redo.bytes.as_slice()`, `raw_len = raw.len()`, `op_count = txn.redo.op_count`.
     - In `W4-C1` (and whenever `raw_len == 0`): emit `flags = 0`, `raw_len = body_len = raw.len()`, `payload = raw` directly with zero extra allocation.
     - In `W4-C2b` (budget-charged LZ4 compression with zero-allocation raw fallback, `CLAUDE.md §2`): before compressing `raw`, compute the exact `lz4_flex 0.13.1` workspace size `max_out = lz4_flex::block::get_maximum_output_size(raw_len)` (required upfront by `lz4_flex::block::compress_into`, matching `crates/engine/storage/packed.rs:601`) plus `lz4_table_bytes(raw_len)` (`4096 * size_of::<u16>()` when `raw_len < u16::MAX as usize`, else `4096 * size_of::<u32>()`, matching `lz4_flex`'s internal `HashTable4KU16`/`HashTable4K` heap table) and request `version::Budget::reserve("a redo record's compression buffer", max_out + lz4_table_bytes(raw_len))`.
       - *Graceful raw fallback under memory pressure:* If `Budget::reserve` returns `Err(MemoryBudget)` — or if `out.try_reserve_exact(max_out)` fails or any allocator rounding surplus `out.capacity() - max_out` is refused by `Budget` — immediately release the compression reservation and **skip compression cleanly**, emitting the already-charged raw `ops_stream` (`flags = 0x00`) with zero extra heap allocation, zero budget overshoot, and zero commit refusal!
       - *Budgeted compress, free/shrink-before-refund, and RAII release:* Otherwise resize `out` to `max_out`, run `lz4_flex::block::compress_into(raw, &mut out)`, and immediately refund `lz4_table_bytes(raw_len)` once `compress_into` returns (its internal hash table has already dropped). If `Ok(n)` with `n < raw_len`: call `out.truncate(n)` and `out.shrink_to(n)` **before** refunding `u64::try_from(actual_cap.checked_sub(out.capacity()).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?` to `version::Budget`, move `out` directly into a RAII `Lz4ScratchGuard` alongside live `txn.redo.bytes` (`raw.capacity() + out.capacity()` both charged!) so `Lz4ScratchGuard::drop` explicitly drops/frees `out` (`drop(std::mem::take(&mut self.out))`) **before** refunding `out.capacity()` to `version::Budget` (§16.4 free-before-refund invariant), emit `flags = FLAG_LZ4`, `body_len = n`, `payload = guard.as_slice()`, and drop the guard immediately after `Redo::push` (or on abort/error). If `Err(_)` or `n >= raw_len`, drop `out` immediately **before** refunding `actual_cap` to `version::Budget`, and emit raw (`flags = 0x00`).
   - Compute `body_hash = twox_hash::XxHash3_64::oneshot(payload)` off-lock.
   - Check `Database::columns` (`durable.rs:430, 1121-1126`): **only when `columns` feeds are non-empty**, assemble `whole_ops` via `Database::whole` (`durable.rs:1253-1288`) off-lock from `OpRef<'a>` (zero allocation and zero op decoding on the common non-columnar OLTP path).
4. **Under `Clock::publish` (`version.rs:878-891`)** — strictly O(1) framing work:
   - Check `SchemaConflict` and run `Validation` (`version.rs:2047-2062`).
   - Assign `ts`, stamp `op_count` (`5..9`) and `ts` (`17..25`) into the 41-byte header, compute `header_hash = XxHash3_64::oneshot(&header[0..33])` into bytes `33..41`.
   - Execute `with()?` (pager header commit for DDL/pragmas, `durable.rs:1127`), push the contiguous `[header; 41] || payload` record via `Redo::push` (`redo.rs:358-376`), and if `whole_ops` is `Some`, invoke `feed.offer(ts, &whole_ops)` (`columns.rs:106-144`) in **strict ascending `ts` order** (`AC-CS.2.1`, `AC-CS.2.2`, `T-CS.2.1`).

```mermaid
flowchart LR
    Txn["Txn::put / remove\nappend pure Op stream at offset 0 of RedoBuf\n(charged by exact capacity() to version::Budget;\nrollback walks 0..sp / sp.. and shrinks before refund)"]
    OffLock["Off-lock before Clock::publish\n1. put_back_unwritten\n2. Budget-charged LZ4 compress_into (skip to raw on MemoryBudget;\nshrink & refund slack; Lz4ScratchGuard owns out, frees out before refund)\n3. body_hash = XXH3_64(payload)\n4. whole_ops ONLY if columns non-empty"]
    PubLock["Under Clock::publish (O(1) 41B frame)\n1. SchemaConflict + Validation\n2. stamp op_count + ts into hdr[0..33]\n3. hdr_hash = XXH3_64(hdr[0..33])\n4. with()? -> Redo::push -> Feed::offer(ts)"]
    Replay["Single-Format Replay (decode_spans)\nMAGIC_V2 (41B) only; retired v1 / unknown offset-0 magic => Corrupt\ntorn first MAGIC_V2 or offset > 0 tail trimmed (durable.rs:3262, redo.rs:711)\nverify hdr_hash -> check flags/op_count -> body_hash -> LZ4 -> ops"]
    Txn --> OffLock --> PubLock --> Replay
```

**Single-format fail-closed boundary vs torn-tail recovery (`check-your-boundaries`, `yagni`):**
- `redo::decode_spans` (`redo.rs:195-214`) returns `Result<Vec<(Record, usize)>>`, accepts **only** `MAGIC_V2` (`0x3244_5241`), and deletes the retired v1 `MAGIC` (`0x4f44_5241`) encoder and decoder (`RULES.md` `2026-12-01T18:15Z`).
- **Sealed containers (`Journal::read` at `durable.rs:356` and `block_hash`-verified `RING_MAGIC` payloads in §16.3):** Zero torn-tail tolerance applies. Any non-`MAGIC_V2` magic, `header_hash` or `body_hash` mismatch, invalid `flags`/`op_count`/`raw_len`/`body_len`, LZ4/op decode error, or trailing byte fails closed immediately with `Err(LimboError::Corrupt(...))`.
- **Unframed redo turn files (`File::Redo { lane, turn }`):**
  - *Offset `0` (start of a redo file with 0 valid `MAGIC_V2` records yet):* `len == 0`, an all-`0x00` pre-allocated file, or an all-zero 4-byte prefix at offset `0` (empty pre-allocated file or sector-reordered torn first write before `fsync`) yields 0 records; `len < 4` whose bytes are all `0x00` or match `MAGIC_V2[..len]` (`b"A"`, `b"AR"`, `b"ARD"`), a zero-padded strict prefix of `MAGIC_V2` (`b"A\0\0\0"`, `b"AR\0\0"`, `b"ARD\0"`) with all remaining bytes `0x00`, OR a torn first write beginning with full `MAGIC_V2` (`b"ARD2"`) trims cleanly to `0` under either of these conditions (matching the exact torn-tail rule at `offset > 0` and preserving `records_decode_up_to_the_first_torn_or_damaged_one` at `redo.rs:711-732` and `a_torn_redo_tail_is_cut_before_appends_reach_it` at `durable.rs:3262-3303`):
    - *(i) Header torn:* `len < 41` or `header_hash` fails; OR
    - *(ii) Authenticated header with torn or truncated body:* `header_hash` passes (first validating all authenticated structural checks below, failing closed with `LimboError::Corrupt` on any violation, and computing checked `end = 41usize.checked_add(body_len as usize)` — `LimboError::Corrupt` on overflow), and either `len < end` (body truncated before `end`) OR (`len >= end` and `body_hash` fails) — trimming cleanly to `0` regardless of whether `data[end..]` contains non-zero bytes (uniformly with `offset > 0` below).
    - **Fail closed (`LimboError::Corrupt`):** **Retired v1 `MAGIC` (`0x4f44_5241` `b"ARDO"`), `RING_MAGIC` (`b"ARNG"`), any non-zero bytes at offset `0` that do not match a prefix of `MAGIC_V2` (or full `MAGIC_V2`), or a `1..3`-byte `MAGIC_V2` prefix followed by non-zero bytes past byte `4` MUST fail closed immediately with `Err(LimboError::Corrupt(...))`** (never silently discarding an incompatible or wrong-format log as empty).
  - *After at least one valid `MAGIC_V2` record (`offset > 0`):* a retired v1 `MAGIC` (`0x4f44_5241`) record that authenticates as v1 (`redo::is_authenticated_retired_v1`: its v1 header and body hashes both verify) still fails closed with `Err(LimboError::Corrupt(...))` (`p1_an_authenticated_retired_v1_record_past_a_record_is_corrupt`), while stale `b"ARDO"` bytes that do not authenticate are a torn tail (`p1_stale_ardo_bytes_after_a_record_are_a_torn_tail`); any other non-`MAGIC_V2` trailing bytes (such as `0xee..` followed by a stale record, preserving `a_torn_redo_tail_is_cut_before_appends_reach_it` at `durable.rs:3262-3303`), `< 4` bytes, all-zero unwritten tail, truncated header (`< 41` bytes), `header_hash` mismatch, truncated payload (`< 41 + body_len`), or `body_hash` mismatch terminates the prefix scan cleanly and is trimmed by `redo::trim` (`redo.rs:670-684`, preserving `T-T1.3.1`, Decision 6 at `engine.md:252-254`, and `records_decode_up_to_the_first_torn_or_damaged_one` at `redo.rs:711-732`). Critically, `body_hash` is always verified over the `body_len` on-disk bytes *before* allocating `raw_len` or invoking `lz4_flex::block::decompress(payload, raw_len)`, preventing decompression bombs on torn tails.
  - *Authenticated structural corruption (at ANY offset):* once `header_hash` passes, nonzero reserved `flags` bits (`flags & !VALID_FLAGS_MASK != 0`), `op_count > raw_len / 13`, `(op_count == 0 && (raw_len != 0 || body_len != 0 || (flags & !(FLAG_HAS_COMMIT_SEC | FLAG_HAS_RAFT_INDEX)) != 0))`, `((flags & FLAG_LZ4) == 0 && raw_len != body_len)`, or `((flags & FLAG_LZ4) != 0 && body_len >= raw_len)` MUST fail closed with `Err(LimboError::Corrupt(...))`; and once BOTH `header_hash` AND `body_hash` pass, any LZ4 decompression failure/length mismatch or malformed/overlong `ops_stream` MUST fail closed with `Err(LimboError::Corrupt(...))`.
  - *Exact information-theoretic boundary of single-copy unframed turn files (group-commit sector-reordering rationale):* Because §16.2 group commit coalesces multiple `MAGIC_V2` records (`r1 || r2`) into a single write before `fsync`, Pillai et al. (OSDI 2014) sector reordering during an ordinary power cut on a turn file's first group commit can persist page `0` (`r1`'s authenticated header) and page `2` (`r2`) while losing page `1` (`r1`'s body), leaving an offset-`0` authenticated `MAGIC_V2` header whose `body_hash` fails with non-zero `r2` bytes in `data[end..]`. Without a separate persisted durable-flush watermark, that unsynced power-cut image (like a post-acknowledgment single-bit flip in any trailing record's header or payload) is bit-for-bit indistinguishable on disk from an unacknowledged torn write; failing closed on non-zero `data[end..]` would make an ordinary power cut un-reopenable (`safe-to-rerun`, `never-trade-functionality`). Consequently, an unframed turn file trims an offset-`0` authenticated `MAGIC_V2` header with failing `body_hash` uniformly with `offset > 0`, where `header_hash` + `body_hash` guarantee (a) **zero silent acceptance or replay of corrupted bytes** (every bit-flipped record fails its hash and is rejected) and (b) **crash/power-cut prefix durability on intact media (`T-T1.3.1`)** by stopping before the damaged tail and trimming cleanly (matching `redo.rs:28-29, 205-207, 711-732` and `durable.rs:3262-3303`), while sealed containers (`Journal::read` and `block_hash`-verified `RING_MAGIC` payloads) remain strictly zero-tolerance `Corrupt`, unrecognized or retired v1 offset-`0` magic remains strictly `Corrupt`, and durability of acknowledged commits against post-`fsync` media corruption belongs to replicated storage (Raft in `crates/amphora/src/database/replicated`, `AC-T1.8.1`).

- *`Op::EpochSeal` (`T-T1.3.1`, `redo.rs` `EpochMembers`, `W4-B1a`):* a parallel epoch's prefix fence is one standalone `MAGIC_V2` record (`FLAG_RAW`, never `FLAG_EPOCH_MEMBER`, 110 bytes) at `seal_ts` holding one op on tree `u64::MAX` whose 56-byte key is seven `u64` LE: `from_ts`, `floor`, `split_ts`, `below.count`, `below.digest`, `above.count`, `above.digest`. It vouches for every non-seal record, serial or `FLAG_EPOCH_MEMBER`, with `ts` in `(floor, seal_ts)` across all lanes and turns: `below` tallies `(floor, split_ts]`, `above` tallies `(split_ts, seal_ts)`, each a count and the XOR of XXH3 over every record's header (order-independent; each record has its own `ts`, so counts never wrap). `floor` is the seal timestamp reserved when the epoch parity opened, raised past standalone and flat-combiner serial commits when `!Clock::has_pending_seal()` (`EpochTally::SerialAdvanceFloor` in `Redo::push_framed_serial`, and `Redo::advance_serial_floor_locked` under `Clock::publish_gate.write()` paired with `EpochTally::SerialPreAdvanced` in `Redo::push_framed_parallel` so pre-epoch serial commits are never orphaned inside `above`), and raised to `split_ts` once the checkpoint there is durable (`Redo::held_by_checkpoint`); when an active `RedoFloorPin` covers `<= split_ts` (`Redo::needs_pinned_seal_before_drop`), `Database::checkpoint_as` settles the spanning epoch via `flush_durable_through(stamp.ts)` before `held_by_checkpoint` drops `below`, keeping `below` vouched for continuous online PITR readers while letting `Redo::cut` clamp opposite-turn eviction and `lane.durable` to `min_pin.saturating_sub(1)` (and subtracting evicted opposite-turn bytes from folded `self.logged[other]` first before any bucket `unreported_logged[other]` overflow so `logged_since_settled()` stays exact). `split_ts` is the last checkpoint switched to while the parity was open (`Redo::switch(checkpoint_ts)`, which waits for every append at or below it and folds `above` into `below`, so a refused or power-cut checkpoint never drops a tally). A record's parity is fixed by its `ts`: appends stamped while a parity is open land in it (`Redo::parity_of`). To preserve `merge_through_entries`'s `skip_while(ts <= t).take_while(ts > t)` partition invariant without sacrificing steady-state zero-sort `vectored_epoch_fast` throughput, open-epoch commits across flat-combiner (`version.rs`), non-combiner `RedoFast`, and `commit_logged_in_place` (`durable.rs`, including `holds_escrow` and `Op::Header` suffix frames) stamp `FLAG_EPOCH_MEMBER` strictly when `in_open_epoch == true` (never when `!in_open_epoch` or on sealed containers), and `Redo::flush_through_with_seal` drains `closed_parity` strictly before `active_parity` into separate `ParityDrainSpan` partitions, verifying the inter-parity seam (`closed_span.last_ts < active_span.first_ts`) and evaluating `Redo::straddles_boundary` per parity partition against `[checkpoint_durable, halves[0..2].split_ts, halves[0..2].floor, turn_sealed_max_ts[0..2]]` (with `StripeTurn::first_ts` kept as the exact minimum `ts` in `index`, never overwritten by `earliest_undurable`): steady-state epochs (`!straddles_boundary` within each parity partition and ordered seam) keep unsorted zero-copy `write_vectored_sync`, while any intra-partition boundary straddle or inverted seam falls back to the timestamp-sorted merge path so every record `<= b` strictly precedes every record `> b` on disk; on online backup reads, `read_committed_records_from_floor` passes `checkpoint_ts` when `after_ts >= checkpoint_ts`, lowers `validate_from` across any spanning `Op::EpochSeal` to `from_ts.max(split_ts)` / `from_ts.max(floor)` when `after_ts < checkpoint_ts`, and enforces gap-free validation through `through_ts.map_or(checkpoint_ts, |limit| checkpoint_ts.min(limit))` before filtering `> after_ts`. Recovery from durable checkpoint `t` (`redo::seal_holds`, `redo::merge_through_entries`, `redo::read_committed_records_from_floor`) rejects any malformed bounds (`floor > split_ts` or `split_ts >= seal_ts`) and any unvouched prefix gap (`max(from_ts, t) < floor`), and admits the seal only if the records it read match: those in `(t, seal_ts)` match `above` when `t >= split_ts`, and those in `(max(floor, t), seal_ts)` match `below` and `above` together when `t < split_ts`. Because `EpochMembers` authenticates the complete multi-lane epoch set independently of per-lane flush ordering, a seal written to lane 0 before a peer lane's member reaches disk bridges nothing on power cut, and `newest` stops strictly before the hole.
  - *Single-round multi-lane durable flush (`W4-B1a`, `Redo::sync_all_arc_with_seal`, `Database::flush_durable_through_waking` / `sync_after_seals`):* multi-lane sealed epochs collapse the prior two serial flush rounds (all dirty lanes through `seal_ts - 1`, then a second serial lane-0 barrier for `Op::EpochSeal`) into **ONE concurrent flush wave** via `Redo::run_wave_arc` across all 5 OS/arch targets (`aarch64-apple-darwin` `F_FULLFSYNC`, Linux `x86_64`/`aarch64` `fdatasync`/`RWF_DSYNC`, Windows `x86_64`/`aarch64` `FlushFileBuffers`/`BuildIoRingFlushFile`, zero weakened barriers). After `wait_in_flight_through(seal_ts)` guarantees every closing-epoch commit has updated its stripe and `EpochMembers` tally, lane 0 flushes its dirty records `<= seal_ts - 1` fused with the 110-byte `Op::EpochSeal(from_ts, seal_ts)` in ONE `write_vectored_sync`/`write_sync` call (`strict_cap = true`) concurrently with `SyncPool` flushing every other dirty lane `1..L-1` through `seal_ts - 1` (`strict_cap = true`; clean lanes perform 0 syncs). Neither `Redo::appended` (`note_published`), `Clock::settle_seal`, nor `Clock::durable_visible` advances until every dirty lane AND lane 0's seal return `Ok(())`; any lane failure poisons `Redo` and propagates its typed error without acknowledging the epoch. `Database::flush_durable_through_waking` tracks `synced_through` and exits on `seal_ts >= requested_ts` (while `settle_seals_gate_held` tracks `synced_through` and loops until `!has_unsettled_seal()`), so `sync_after_seals` issues zero redundant post-seal syncs whenever `target <= synced_through`.
  - *Falsified by:* any seal admitted after a record in its range was lost (`p1_a_seal_refuses_a_lost_serial_commit_inside_it`, `p1_a_refused_checkpoint_leaves_its_members_vouched_for`, `p1_a_refused_checkpoint_after_a_durable_one_leaves_its_members_vouched_for`), a seal bridging an unvouched `(max(from_ts, t), floor]` gap or malformed bounds (`w4_b1a_seal_holds_rejects_unvouched_floor_gap_and_malformed_bounds`), a pinned checkpoint inside an open parallel epoch or `Redo::cut` active-turn eviction breaking continuous PITR or double-subtracting `logged_since_settled` (`w4_b1a_pinned_checkpoint_in_open_parallel_epoch_preserves_pitr_across_pin_lifecycle`, `w4_b1a_cut_preserves_pinned_other_turn_commits_for_routed_and_serial`, `w4_b1a_cut_preserves_pinned_other_turn_and_subtracts_dropped_logged_bytes`, `w4_b1a_cut_preserves_post_switch_logged_since_settled_and_held_other`), a multi-stripe `vectored_epoch_fast` flush straddling `split_ts` losing post-checkpoint commits on crash recovery or breaking mid-epoch `after_ts` online backup reads (`w4_b1a_vectored_fast_sorts_split_boundary_and_mid_epoch_after_ts_reads_intact`, `w4_b1a_multilane_pinned_checkpoint_split_ts_preserves_pitr_and_crash_recovery`), lane 0 executing more than `1` sync barrier per multi-lane sealed round or running serially behind other lanes (`w4_b1a_multilane_sealed_flush_single_round_barrier_count_and_concurrency`, `w4_b1a_multi_lane_durable_epoch_flushes_in_one_round_with_zero_redundant_post_seal_sync`), a seal-before-data lane failure advancing `durable()`/`durable_published()` or admitting an orphan seal on reopen (`w4_b1a_seal_before_data_failure_poisons_never_advances_and_reopen_rejects_orphan_seal`, `w4_b1a_database_seal_before_data_power_cut_never_advances_durable_published_and_reopens_clean`), Wave `N+1` bridging a Wave `N` hole (`w4_b1a_wave_n_plus_1_before_wave_n_hole_never_bridges`), `Redo::cut` leaving zombie checkpointed records in the opposite turn buffer (`w4_b1a_cut_evicts_checkpointed_records_from_other_turn_preventing_zombie_tail_loss`), any hole or lost acknowledged commit across 120 randomized multi-lane `Op::EpochSeal` + `ParityHalves` power-cut seeds (`w4_b1a_120_seed_multilane_epoch_seal_and_parity_halves_power_cut_proof`), or an intact seal refused (the same tests' intact arms, `p1_a_seal_vouches_only_for_members_past_a_checkpoint_inside_it`, `combiner_serial_pre_advanced_floor_keeps_subsequent_epoch_seal_valid`, and `combiner_serial_commit_before_ddl_and_parallel_epoch_recovers_without_dropped_seal`).

**Why.** Moving `op_count` into the 41-byte `MAGIC_V2` header eliminates the 4-byte prefix inside `RedoBuf::bytes` (fixing empty-savepoint `ops_bytes == 0` rollback and removing any raw staging copy before hashing or LZ4); moving body assembly, hashing, budget-charged LZ4 compression, and columnar `whole_ops` off `Clock::publish` cuts the single global commit critical section to validation plus a 33-byte hash and one slice append; charging `RedoBuf` by exact `bytes.capacity()` (with shrink-before-refund) and charging the LZ4 workspace (with zero-allocation raw fallback on `MemoryBudget`) closes every uncharged-heap overshoot path; and separating offset-0 retired/unknown magic (`Corrupt`) from torn `MAGIC_V2` tails (uniformly at offset `0` and `offset > 0`) preserves greenfield fail-closed safety, group-commit power-cut reopenability, and `a_torn_redo_tail_is_cut_before_appends_reach_it`.

**Sources.** Kafka `RecordBatch` v2 separation of immutable payload checksum from mutable leader/timestamp header framing; SiloR value-only commit logging (Zheng et al., OSDI 2014); Pillai et al., "All File Systems Are Not Created Equal" (OSDI 2014) for sector-reordered crash tails; Cormen et al., *Introduction to Algorithms*, 3rd ed., §17.4 (dynamic-table capacity doubling); `twox-hash` 2.1.5 (`XxHash3_64`) and `lz4_flex` 0.13.1 (`safe-encode`, `safe-decode`, `checked-decode`, `Cargo.toml:43`, `compress_into` + `get_maximum_output_size` as in `crates/engine/storage/packed.rs:601`).

**Falsified by.** Any single-bit flip in any of the 41 header bytes (`magic`, `flags`, `op_count`, `raw_len`, `body_len`, `ts`, `body_hash`, `header_hash`) or `payload` decoded or replayed silently instead of rejected (failing closed with `LimboError::Corrupt` inside sealed `Journal`/`RING_MAGIC` containers, and stopping/trimming before the damaged record on unframed turn files while keeping `redo.rs:711-732` and `durable.rs:3262-3303` green); any acknowledged commit lost under power-cut crash injection on intact media (`T-T1.3.1`); any checksum-incomplete / unverified cut of an unsynced first `MAGIC_V2` write in `1..41 + body_len` (whether `< 4` bytes of `b"ARD2"` or `>= 4` bytes starting with `b"ARD2"`) OR a sector-reordered power cut during a turn file's first group commit (two coalesced unsynced records `r1` spanning pages `0..=1` and `r2` spanning pages `1..=2` where page `1` is lost before `fsync`, leaving an authenticated offset-`0` `MAGIC_V2` header with failing `body_hash` and non-zero `r2` bytes past `end`) failing with `LimboError::Corrupt` instead of trimming cleanly to `0` and reopening; a non-empty redo file beginning at offset `0` with retired v1 `MAGIC` (`0x4f44_5241`), `RING_MAGIC` (`b"ARNG"`), unknown non-zero magic, or non-zero bytes past a `1..3`-byte `MAGIC_V2` prefix opening silently instead of failing closed with `LimboError::Corrupt`; a savepoint taken before the first write (`ops_bytes == 0`) failing to decode/rollback the subsequent write at byte `0`; a savepoint capacity-accounting test writing `1 MiB` (`1,048,576 B`) after a 19-byte non-empty savepoint and rolling back finding `buf.capacity() != charged` or `retained_capacity > 19`; LZ4 compression exceeding `version::Budget::limit()`, refunding `out.capacity()` before freeing `out`, or refusing a commit whose raw `RedoBuf` already fit in budget (`CLAUDE.md §2`); an Elle isolation anomaly (`AC-T1.3.6`) or stale columnar read (`T-CS.2.1`); or `W4-C2b` requiring any change to `MAGIC_V2`'s 41-byte header.

---

### 16.2 Strict prefix-safe parallel redo lanes and zero-constant online lane adaptation (`W4-C2a`, `W4-C2b`)

**Decision.** Keep `redo::merge`'s exact gap-free timestamp prefix recovery (`redo.rs:612-665`), eliminate clean-lane mutex sweeps with per-lane publish-ordered atomics and exact checkpoint-frontier tracking, flush all dirty lanes holding commits `<= ts` in parallel, route adaptive commits round-robin by commit timestamp across active lanes, and adapt `active_lanes` lazily from `1` up to `available_parallelism()` using a zero-constant, distribution-free **randomized paired A/B exact binomial sign test** evaluated strictly once at a pre-funded fixed horizon driven only by real concurrent commit demand.

**Per-lane state and strict prefix durability invariant (`W4-C2a`):**
- `Redo::new(ends, turn, checkpoint_durable, redo_durable)` (`redo.rs:288-325`, called from `Database::open` at `durable.rs:625` with `checkpoint_durable = stamp.ts` and `redo_durable = replay.newest`, matching `settled_ts: AtomicU64::new(stamp.ts)` at `durable.rs:634` and `redo::trim` syncing non-empty recovered redo files at `redo.rs:678-680`; `Database::fresh` at `durable.rs:752` passes `(0, 0)`) validates `checkpoint_durable <= redo_durable` at the constructor boundary (`Err(LimboError::InvalidArgument(...))` if violated) and separates data-file checkpoint coverage from redo-file coverage:
  - `Redo::checkpoint_durable: AtomicU64` is initialized to **`stamp.ts`** (the exact commit timestamp already durable in `File::Data`, `checkpoint_durable <= redo_durable`) and advances monotonically in `Redo::cut(disk, turn, covered)` via `self.checkpoint_durable.fetch_max(covered, Ordering::AcqRel)` strictly after `Journal::apply` and `File::Data` sync have persisted every commit `<= covered` (`durable.rs:1438`).
  - `Redo::appended: AtomicU64` is initialized to **`replay.newest`** (the combined durable prefix across `File::Data` and synced recovered redo files).
- Each `Lane` (`redo.rs:240-244`) is aligned to `#[repr(align(128))]` (eliminating false sharing across lane atomics on both `aarch64` and `x86_64`, §16.4) and carries three atomic watermarks alongside `pending: Mutex<Pending>` and `ends: Mutex<[u64; 2]>`:
  - `last_pushed_ts: AtomicU64` — initialized to **`replay.newest`**; updated with `Ordering::Release` inside `Redo::push` (`redo.rs:358-376`, under `Clock::publish`) **after** appending the record to `lane.pending` and **before** updating `self.appended.store(ts, Ordering::Release)`.
  - `dirty_since_ts: AtomicU64` — initialized to **`u64::MAX`** (no un-durable commits pending in memory after recovery's `redo::trim`); holds the smallest commit timestamp on this lane **strictly greater than `lane.durable`** not yet confirmed durable on disk (either in this lane's redo file or in a durable `File::Data` checkpoint), or `u64::MAX` when no un-durable commit remains on this lane. Under `lane.pending.lock()`, `Pending` tracks `first_ts: [u64; 2]` and `last_ts: [u64; 2]` (both `0` when a turn is empty), with shared helper `earliest_undurable(&mut pending, lane_durable)`:
    - For each turn `t in 0..2`: if `pending.records[t] == 0 || pending.last_ts[t] <= lane_durable`, turn `t` holds zero un-durable commits (contributes `u64::MAX`, setting `pending.first_ts[t] = 0`); else if `pending.first_ts[t] > lane_durable`, return `pending.first_ts[t]` in O(1); else (`pending.first_ts[t] <= lane_durable < pending.last_ts[t]`, when a concurrent commit landed in the remaining turn during a retry checkpoint) walk the 41-byte `MAGIC_V2` headers already in `pending.bytes[t]` (stepping `41 + body_len` bytes and reading `ts` at bytes `17..25`) to find the exact smallest `ts > lane_durable`, updating `pending.first_ts[t]` to that timestamp. Return the minimum across turns `0..2`.
    - On `Redo::push(ts)` (under `Clock::publish` and `lane.pending.lock()`): if `pending.first_ts[turn] == 0`, set `pending.first_ts[turn] = ts`; set `pending.last_ts[turn] = ts`; execute `lane.dirty_since_ts.fetch_min(ts, Ordering::AcqRel)` before releasing `lane.pending` and storing `self.appended`.
    - On `flush_through` completion (still holding `lane.ends.lock()`, after `disk.write_sync` succeeds): first advance `let d = lane.durable.fetch_max(through, Ordering::AcqRel).max(through);`; then briefly lock `lane.pending`, compute `next_dirty = earliest_undurable(&mut pending, d)`, and execute `lane.dirty_since_ts.store(next_dirty, Ordering::Release)` before releasing `lane.ends`.
    - On `Redo::cut(disk, turn, covered)` (`redo.rs`, holding `lane.ends` for its bookkeeping): clear `pending.bytes[turn]`, set `pending.records[turn] = 0`, `pending.first_ts[turn] = 0`, `pending.last_ts[turn] = 0`, truncate turn `turn` with no barrier after releasing `lane.ends`, under `lane.cutting` (§16.3, *The cut truncates off `lane.ends`*), advance `let d = lane.durable.fetch_max(covered, Ordering::AcqRel).max(covered);`, and store `earliest_undurable(&mut pending, d)` into `lane.dirty_since_ts` (strictly filtering out any pending commits `<= d` still sitting in the uncut remaining turn `other` after a refused-and-retried checkpoint switch at `redo.rs:386`!). After updating all lanes, raise `self.checkpoint_durable.fetch_max(covered, Ordering::AcqRel)`.
  - `durable: AtomicU64` — initialized to **`replay.newest`**; every commit pushed to this lane with timestamp `<= durable` is durable on disk.
- **Lock-free clean-lane skip rule in `Redo::sync(disk, own_lane, ts)`:**
  - Because `Clock::publish` assigns strictly consecutive timestamps (`version.rs:879-890`) and `Redo::push` writes `last_pushed_ts` and `dirty_since_ts` with `Release` before `Clock::publish` releases, any thread entering `Redo::sync(disk, own_lane, ts)` after its own commit `ts` published is guaranteed by release-acquire transitivity to observe every commit `ts' <= ts` pushed to every lane `j`.
  - Lane `j` is **clean with respect to `ts`** (skipping *both* `lane.ends.lock()` and `lane.pending.lock()` with zero mutexes and zero atomic writes) whenever ANY of:
    1. `lane_j.durable.load(Ordering::Acquire) >= ts`, OR
    2. `lane_j.last_pushed_ts.load(Ordering::Acquire) <= lane_j.durable.load(Ordering::Acquire)`, OR
    3. `lane_j.dirty_since_ts.load(Ordering::Acquire) > ts`.
  - **Parallel dirty-lane flush:** Collect every lane `j` failing all three checks (i.e., holding any unflushed commit `<= ts`). If 0 lanes are dirty, return `Ok(())`. If 1 lane is dirty, flush it inline on the caller's thread via `flush_through` (zero spawn overhead when `active_lanes == 1`). If `d > 1` lanes are dirty, flush `own_lane` (if dirty) on the caller's thread and the remaining dirty lanes in parallel (`std::thread::scope`, bounded by `d <= lanes.len()`), joining all before returning. Acknowledge `ts` **only once every dirty lane holding any commit `<= ts` has succeeded**; any lane I/O error calls `self.poison()` (`redo.rs:499-501`) and returns the error.
- **Exact `Redo::durable()` across untouched lanes, recovery, and refused-then-retried checkpoints (`redo.rs:481-487`):**
  1. Load `let cp = self.checkpoint_durable.load(Ordering::Acquire);`.
  2. Load `let mut prefix = self.appended.load(Ordering::Acquire);` **before** scanning any lane.
  3. For every lane `j` in `0..self.lanes.len()`: load `let ds = lane_j.dirty_since_ts.load(Ordering::Acquire);` if `ds <= prefix`, set `prefix = ds.saturating_sub(1);`.
  4. Return `prefix.max(cp)`.
  - *Proof & recovery/checkpoint-retry verification:* Any commit `c <= cp` is genuinely durable in `File::Data` (because `checkpoint_durable` initializes strictly to `stamp.ts` and advances only inside `Redo::cut` after `Journal::apply` and `File::Data` sync). Immediately after recovery with a data checkpoint at `stamp.ts = 3` and synced redo through `replay.newest = 4`, `checkpoint_durable == 3` truthfully reflects `File::Data` while `appended == lane.durable == 4` and `dirty_since_ts == u64::MAX`, so `Redo::durable()` returns exact combined prefix `max(4, 3) == 4`. For any subsequent commit `c` with `cp < c <= initial_appended` not yet durable, `dirty_since_ts.fetch_min(c, AcqRel)` ran before `self.appended.store(initial_appended, Release)`, and neither `flush_through` nor `Redo::cut` raises `dirty_since_ts` past `c` until `c <= lane.durable` is durable on disk. In the checkpoint-refusal + retry scenario (`redo.rs:386`: checkpoint 1 switches to turn `1` and refuses, commit `ts = 2` lands in turn `1`, retry checkpoint 2 covers `ts = 2` and cuts turn `0`, leaving `pending = [[], [2]]`), `Redo::cut(disk, 0, 2)` observes `pending.last_ts[1] == 2 <= d (2)`, sets `dirty_since_ts = u64::MAX`, raises `checkpoint_durable = 2`, `Redo::sync(2)` skips cleanly, and `Redo::durable()` returns exact **`2`** (never stalling at `0` or lagging at `1`).

**Balanced commit-timestamp lane routing and zero-constant distribution-free `active_lanes` adaptation (`W4-C2a`, `W4-C2b`):**
- `switch::open` (`switch.rs:97-99`) allocates slot capacity `max_lanes = available_parallelism()` (preserving `Files::open`'s `held.max(existing_lane + 1)` rule at `disk.rs:148-156` so recovery never misses pre-existing lane files) and starts at **`active_lanes = 1`** (zero open-time probes).
- **Zero-skew adaptive lane assignment (`no-shared-writes`):** Rather than modulo-hashing sparse monotonic thread-local slot IDs (which maps 2 active writers on slots `[0, 2]` onto lane `0` alone and starves lane `1` forever), adaptive mode assigns each commit's lane inside `Clock::publish` directly from its strictly consecutive commit timestamp using a lock-free `routing_lanes: AtomicUsize`: **`own_lane = LaneId((ts as usize) % routing_lanes)`** (set to `active_lanes` in `Steady`, the active arm's width during an active probe arm, and pre-switched to the next phase's width as soon as a drain barrier begins so commits published while draining never leak onto lanes outside the next arm), returning `(ts, own_lane)` to `Redo::sync(disk, own_lane, ts)`. Zero extra locks are acquired on `Clock::publish`, consecutive commits stripe evenly across all active lanes regardless of thread-ID sparsity, and direct low-level `Database::open` fixed-lane callers retain explicit caller-chosen `LaneId` determinism.
- **Explicit fixed-horizon distribution-free adaptation state machine (zero picked thresholds, zero Gaussian assumption, zero open-time probes, zero mid-probe peeking, pre-reserved drained equal work per arm, exact geometric alpha-spending across retries, strict sync-budget funding gate):**

```mermaid
stateDiagram-v2
    [*] --> Steady: open (active_lanes = 1, up_rejections = [0; K], prior_epoch_waves = 0)
    Steady --> DrainingToProbe: ProbingUp / ProbingDown funding & demand gate met (fix N, draw Z_1, switch routing_lanes, halt new steady dispatches)
    DrainingToProbe --> ProbingUp: total_in_flight == 0 and upward demand still holds (arm_reserved = 0, arm_in_flight = 0)
    DrainingToProbe --> ProbingDown: total_in_flight == 0 and downward demand still holds (arm_reserved = 0, arm_in_flight = 0)
    DrainingToProbe --> Steady: total_in_flight == 0 and demand vanished/returned (no test run, keep prior_epoch_waves)
    Steady --> Steady: concurrent_syncs le 1 and lanes gt 1 (immediate collapse to 1, prior_epoch_waves = 0)
    ProbingUp --> Steady: demand vanishes before N pairs (abort probe, keep lanes and up_rejections, reset prior_epoch_waves)
    ProbingUp --> Steady: all N pairs drained (arm_in_flight == 0), single look at m == N, p_up le alpha_r (promote min(2*lanes, max_lanes), reset prior_epoch_waves)
    ProbingUp --> Steady: all N pairs drained (arm_in_flight == 0), single look at m == N, p_up gt alpha_r (keep lanes, up_rejections[step] += 1, reset prior_epoch_waves)
    ProbingDown --> Steady: demand returns before N pairs (abort probe, keep lanes, reset prior_epoch_waves)
    ProbingDown --> Steady: all N pairs drained (arm_in_flight == 0), single look at m == N, p_keep gt alpha_step (collapse prev_step(lanes), reset prior_epoch_waves)
    ProbingDown --> Steady: all N pairs drained (arm_in_flight == 0), single look at m == N, p_keep le alpha_step (keep lanes, reset prior_epoch_waves)
```

- **Exact distribution-free statistical rule (zero picked constants, exact finite-sample lifetime FWER bound $\le 0.025$ across ALL steps and ALL retries for ANY null distribution, periodic service, or saturated serialized FIFO):**
  1. **Exact geometric alpha-spending and combinatorial minimum horizons $N_{\min}(K)$ / $N_r(K)$ (zero picked constants):** Let $\alpha = 0.05$ (matching `crates/engine/translate/optimizer/learned_costs.rs:221-265`, `T-PL.8.6`) and $K = \max(1, \lceil \log_2(\text{max\_lanes}) \rceil)$ upward doubling steps along the exact lane ladder $\{1, 2, 4, \dots, 2^{K-1}, \text{max\_lanes}\}$ (with exact downward inverse `prev_step(w) = 1 << (usize::BITS - 1 - (w - 1).leading_zeros())` for `w > 1`, so `active_lanes` stays strictly on the ladder even when `max_lanes` is not a power of two, e.g., `6 -> 4 -> 2 -> 1`). Allocate each doubling step $s \in \{0, \dots, K - 1\}$ Bonferroni one-sided budget $\alpha_{\text{step}} = \alpha / (2 K) = 1 / (40 K)$ (Dunn, JASA 56(293), 1961), giving base combinatorial horizon $N_{\min}(K) = \lceil \log_2(40 K) \rceil$ (`6` for $K = 1$, `7` for $K \in \{2, 3\}$, `8` for $K \in \{4, 5, 6\}$, `9` for $K \in \{7..12\}$). To prevent cumulative Type-I error inflation across repeated upward probes, track a per-step monotonic retry counter `up_rejections: Vec<u32>` of length $K$ (initialized to `0` at open, indexed by `step = control.trailing_zeros() as usize` in `0..K`, incremented by `1` strictly on a completed rejected `ProbingUp` at that step, and **never** reset on quiet periods, promotions, or collapses; aborted probes make zero hypothesis tests and do not increment `up_rejections`). Split $\alpha_{\text{step}}$ across retry index $r = \text{up\_rejections}[\text{step}] \in \{0, 1, 2, \dots\}$ via exact dyadic geometric alpha-spending:
     $$\alpha_r = \frac{\alpha_{\text{step}}}{2^{r + 1}} = \frac{\alpha}{2 K \cdot 2^{r + 1}} = \frac{1}{40 K \cdot 2^{r + 1}}$$
     so the union bound across **arbitrarily many retries** $r = 0, 1, 2, \dots$ at any step is strictly $\sum_{r = 0}^{\infty} \alpha_r = \frac{\alpha}{2 K} \sum_{r = 0}^{\infty} 2^{-(r + 1)} = \frac{\alpha}{2 K} = \frac{0.025}{K}$. Under exact randomization inference across $N$ independently ordered pairs, the smallest achievable one-sided $p$-value is $2^{-N}$; therefore the exact combinatorial minimum horizon for upward retry $r$ derived strictly from $2^{-N_r} \le \alpha_r$ is:
     $$N_r(K) = \lceil \log_2(40 K) \rceil + r + 1 = N_{\min}(K) + r + 1$$
     (e.g., for $K = 1$: $N_0 = 7$ at $\alpha_0 = 1/80$ since $2^{-7} = 1/128 \le 1/80$, $N_1 = 8$ at $\alpha_1 = 1/160$, $N_2 = 9$ at $\alpha_2 = 1/320$).
  2. **Pre-reserved equal physical work per arm, full drain before arm transition, strict sync-budget funding gate, and fixed horizon `N` (never exceeding `prior_epoch_waves`):** Every physical `disk.write_sync` call carrying commits acquires a typed RAII `SyncTicket` (`Steady` or `ProbeArm { probe_id, arm_seq }`) from a leaf `Mutex<ProbeState>` + `Condvar` (`probe_cv`, lock order `lane.ends -> probe`, never calling `probe_cv.wait` while holding `lane.ends` or `lane.pending`) strictly **before** draining a single non-empty turn `t` from `lane.pending` (`flush_through` flushes at most one non-empty turn per `SyncTicket`, setting `through_t = pending.last_ts[t]` when the other turn still holds records, else `self.appended.load(Ordering::Acquire)`, so `Redo::durable()` stays exact; on §16.3 cyclic rings, `free_contiguous >= span` is checked before reserving a ticket so `NeedsCheckpoint` consumes zero tickets). `ProbeState` tracks `total_in_flight: u64` across all lanes, and every `SyncTicket` releases its in-flight count on completion, I/O error, or `Redo::poison()` (always invoking `probe_cv.notify_all()` so no waiter can hang). In every randomized pair comparing `(W_ctrl, W_cand)`, **both** arms reserve and physically drain the exact same number of physical `write_sync` calls carrying commits: **`W_arm = max(W_ctrl, W_cand)`** (`W_arm = 2` for `(1, 2)` and `(2, 1)`, `W_arm = 4` for `(2, 4)` and `(4, 2)`). Each pair therefore executes **strictly `pair_syncs = 2 * W_arm = 2 * max(W_ctrl, W_cand)`** physical `write_sync` completions (`4` syncs per pair for `(1, 2)`, zero stragglers, zero discarded completions). Count `prior_epoch_waves`, the physical `write_sync` completions carrying commits accumulated during the current `Steady` epoch (reset to `0` whenever a probe finishes or aborts, or on immediate collapse to `1`), and define `funded_pairs = prior_epoch_waves / (2 * W_arm)`:
     - **`ProbingUp`** (`W_ctrl = active_lanes`, geometric doubling `W_cand = min(2 * W_ctrl, max_lanes)`, `step = W_ctrl.trailing_zeros() as usize`, `r = up_rejections[step]`, Baeza-Yates et al. 1993 / Cormen §17.4): compute `N_r = N_min(K) + r + 1`. If `N_r > 127` (exceeding exact `u128` shift precision `u128::BITS - 1`) or `required_pairs = N_r.checked_mul(1u64.checked_shl(r)?)` overflows `u64`, saturate safely by staying in `Steady` without probing further (zero overflow, zero floating-point approximation). Otherwise stay in `Steady` while `concurrent_syncs <= active_lanes`, `active_lanes == max_lanes`, **or `funded_pairs < required_pairs`**. **Never force a probe when underfunded** (e.g., for `K = 1, r = 0, (1, 2)`, `W_arm = 2, pair_syncs = 4, N_0 = 7`, so `prior_epoch_waves = 3` gives `funded_pairs = 0 < 7` and `prior_epoch_waves = 27` gives `funded_pairs = 6 < 7`, deferring probing until at least `7 * 4 = 28` steady syncs have accumulated). Once `funded_pairs >= required_pairs`, freeze upfront fixed horizon **`N = min(N_r * (r + 1), 127)`** and draw fair coin $Z_1$ before pair 1, then enter **`DrainingToProbe`**: switch `routing_lanes` to pair 1 arm 1's width and halt new steady dispatches until **`total_in_flight == 0`** (draining any already-in-flight `Steady` or previously aborted probe syncs to physical completion before pair 1 begins; if demand vanishes before `total_in_flight == 0`, return to `Steady` keeping `prior_epoch_waves` and `up_rejections` intact). Because $1 \le r + 1 \le 2^r$ and $N_r \le 127$ for every eligible retry $r \ge 0$, **`N_r <= N <= required_pairs <= funded_pairs`** and **`N <= 127`** hold unconditionally — and because each arm reserves strictly `W_arm` dispatches and drains them completely with zero straggler overlap, every completed probe executes **strictly `N * (2 * W_arm) <= prior_epoch_waves`** physical `write_sync` completions (`28 <= 28` at $K = 1, r = 0$; `64 <= 64` at $K = 1, r = 1$; an aborted probe executes `<= N * 2 * W_arm` completions, and any in-flight syncs from an aborted probe still decrement `total_in_flight` without incrementing `prior_epoch_waves`). Thus (a) a probe **NEVER** spends more physical syncs than the preceding steady epoch funded, (b) on serialized storage like APFS the amortized probe fraction $\le (r + 1) / 2^r \to 0$ exponentially (Cormen §17.4), and (c) on spiky hosts (`RULES.md` `2026-12-01T05:22Z`), retries at $r \ge 1$ smoothly tolerate transient outlier pairs (`14/16` positive promotes at $r = 1, K = 1$ with exact $p = 137/65536 = 0.00209 \le \alpha_1 = 0.00625$, tolerating 2 outlier spikes!).
     - **`ProbingDown`** (`W_ctrl = active_lanes`, `W_cand = prev_step(active_lanes)`): when `concurrent_syncs <= 1` and `active_lanes > 1`, collapse immediately to `active_lanes = 1`, resetting `prior_epoch_waves = 0` with zero probe syncs (leaving `up_rejections` intact). Otherwise, when `concurrent_syncs <= W_cand && active_lanes > 1`, defer in `Steady` until `funded_pairs >= N_min(K)` (`prior_epoch_waves >= N_min(K) * 2 * W_arm`), freeze upfront fixed horizon **`N = N_min(K)`** (`<= 127`) and draw $Z_1$, drain `total_in_flight == 0` via `DrainingToProbe`, and enter `ProbingDown`.
  3. **Pre-reserved drained equal-work randomized paired A/B arms (zero cross-arm overlap, zero discarded completions, exact symmetry under ANY host drift, periodic service, or saturated serialized FIFO):** Each paired trial $i = 1, \dots, N$ uses an independent fair coin $Z_i \in \{-1, +1\}$ ($\Pr[Z_i = +1] = \Pr[Z_i = -1] = 1/2$, seeded from std `RandomState` + pair counter hashed via `XxHash3_64` in production with an injectable deterministic seed for tests; Fisher 1935, *The Design of Experiments*, §21; Box, Hunter & Hunter, *Statistics for Experimenters*, 2nd ed., §3.4): run `Control` then `Candidate` if $Z_i = +1$, or `Candidate` then `Control` if $Z_i = -1$. Each active arm maintains `arm_reserved: u64`, `arm_in_flight: u64`, `arm_done: u64` (preserving `arm_done + arm_in_flight == arm_reserved <= W_arm`), `arm_records: u64`, `arm_start: Option<Instant>`, and monotonic `transition_gen: u64`:
     - *Admission before dispatch:* When `arm_reserved < W_arm`, `flush_through` reserves 1 slot (`arm_reserved += 1; arm_in_flight += 1; total_in_flight += 1;`), captures `arm_start = Some(Instant::now())` on the first reservation (`arm_reserved == 1`), and if `arm_reserved == W_arm`, immediately pre-switches `routing_lanes` to the next phase's width (arm 2 of pair $i$, newly drawn $Z_{i+1}$ arm 1 of pair $i + 1$, or `min(W_ctrl, W_cand)` on the final arm of pair $N$).
     - *Event-driven arm drain barrier (`event-driven`, zero lock inversion):* `concurrent_syncs` tracks callers active inside `Redo::sync` via an RAII counter (so waiting on `probe_cv` never spuriously lowers demand or aborts an active probe). While `DrainingToProbe` is active OR the current arm has already reserved all `W_arm` syncs (`arm_reserved == W_arm && arm_in_flight > 0`), any caller ready to dispatch a new `write_sync` leaves `lane.pending` untouched, records `wait_gen = transition_gen`, **drops `lane.ends`** (holding zero lane locks!), waits on `probe_cv` until `transition_gen != wait_gen || self.is_poisoned()`, and loops to re-check `usable()?` and `lane.durable >= ts`. Every phase transition (`DrainingToProbe -> ProbingUp/ProbingDown/Steady`, arm close, probe completion, probe abort, and `Redo::poison()`) increments `transition_gen`, updates `routing_lanes` appropriately (`active_lanes` on return to `Steady`), and calls `probe_cv.notify_all()`. **No sync from a new arm is ever dispatched while any sync from the prior arm remains in flight, and zero physical completions are ever discarded.**
     - *Completion and arm close:* When each reserved `SyncTicket::ProbeArm` completes with `records > 0`, it decrements `arm_in_flight -= 1; total_in_flight -= 1;`, adds `records` to `arm_records`, and increments `arm_done += 1`. Strictly when **`arm_done == W_arm && arm_in_flight == 0`** (`total_in_flight == 0`), the arm closes over its exact `W_arm` drained completions (`elapsed_s = arm_start.elapsed()`, durable commit rate $r = \text{arm\_records} / \text{elapsed\_s}$), increments `transition_gen`, advances to the next arm (or finishes the probe at $m == N$, resetting `routing_lanes = active_lanes`), and calls `probe_cv.notify_all()`. Combined with `ts % routing_lanes` routing, a 2-writer sparse-slot workload on `[0, 2]` hits both lanes `[0, 1]` on wave 1 with zero starvation. Compute pair log-throughput gain $d_i = \ln(r_{i,\text{cand}}) - \ln(r_{i,\text{ctrl}})$ and maintain **strictly $O(1)$ probe state** (`CLAUDE.md §2`): three `u64` counters (`m` completed pairs, `pos` pairs with $d_i > 0$, `neg` pairs with $d_i < 0$; exact ties $d_i == 0$ leave both `pos` and `neg` unchanged).
  4. **Single fixed-look Exact Conditional Binomial Sign Test (100% exact `u128` arithmetic, zero within-probe peeking, lifetime FWER $\le 0.025$):** Do **zero** intermediate hypothesis evaluation before $m == N$ (if demand vanishes in `ProbingUp` or returns in `ProbingDown` before $m == N$, abort and discard the incomplete probe without mutating `active_lanes` or `up_rejections`, resetting `prior_epoch_waves = 0`, restoring `routing_lanes = active_lanes`, incrementing `transition_gen`, and calling `probe_cv.notify_all()`). Evaluate **exactly once at $m == N$** (after pair $N$'s second arm has drained `arm_in_flight == 0`) with $n = \text{pos} + \text{neg} \le N \le 127$ non-zero pairs:
     $$p_{\text{up}} = \begin{cases} 1 & \text{if } n = 0 \\ 2^{-n} \sum_{k=\text{pos}}^{n} \binom{n}{k} & \text{if } n > 0 \end{cases}, \qquad p_{\text{keep}} = \begin{cases} 1 & \text{if } n = 0 \\ 2^{-n} \sum_{k=\text{neg}}^{n} \binom{n}{k} & \text{if } n > 0 \end{cases}$$
     Because every eligible probe enforces $N \le 127$, decide $p \le \frac{1}{40 K \cdot 2^{s}}$ (with shift $s = r + 1$ for `ProbingUp` retry $r$ and $s = 0$ for `ProbingDown`) in **100% exact, overflow-free `u128` integer arithmetic** with zero floating-point rounding: return `false` immediately if $n == 0$ or $n \le s$; otherwise use the exact algebraic identity $\lfloor 2^n / (40 K \cdot 2^s) \rfloor = \lfloor 2^{n - s} / (40 K) \rfloor$ to compute `limit = (1u128 << (n - s)) / (40u128 * K as u128)` (never overflowing `u128` since $n - s \le 127$) and test exact integer $\sum_{k=c}^{n} \binom{n}{k} \le \text{limit}$ from $k = n$ downward via $\gcd$-reduced steps $\binom{n}{k-1} = \left(\binom{n}{k} / (d / g)\right) \cdot (k / g)$ ($d = n - k + 1, g = \gcd(k, d)$), short-circuiting as soon as the partial sum exceeds `limit`.
     - **`ProbingUp`:** **Promote** (`active_lanes = W_cand`) iff $p_{\text{up}} \le \alpha_r = 1 / (40 K \cdot 2^{r + 1})$; otherwise **Reject** (keep `W_ctrl`, `up_rejections[step] += 1`). Reset `prior_epoch_waves = 0`.
     - **`ProbingDown`:** **Keep `W_ctrl`** iff $p_{\text{keep}} \le \alpha_{\text{step}} = 1 / (40 K)$ (statistically significant evidence that wider lanes still outperform narrower lanes); otherwise **Collapse** (`active_lanes = W_cand`). Reset `prior_epoch_waves = 0`.
     - **Exact scope and lifetime finite-sample proof for the drained equal-work rule (Lehmann & Romano, *Testing Statistical Hypotheses*, 3rd ed., §15.2.1; Gibbons & Chakraborti, *Nonparametric Statistical Inference*, §5.4):** Because `DrainingToProbe` ensures `total_in_flight == 0` before pair 1, every arm reserves strictly `W_arm` physical syncs and drains `arm_in_flight == 0` before transitioning, and pair ordering $Z_i \in \{-1, +1\}$ is independently fair across $i = 1, \dots, N$, **zero** straggler syncs can overlap or steal device time from the next arm:
       - *Saturated serialized FIFO (1 record/sync, 1 completion/tick, 0 idle ticks):* every drained arm executes `W_arm` physical completions in `W_arm` ticks (`rate = 1`), producing exact tie $d_i = 0$ on every pair ($n = 0$), exact false-promotion probability **`0`** (`0/128` at $K = 1, r = 0, N = 7$; `0/65,536` at $K = 1, r = 1, N = 16$; `0%` combined across all retries), and exact physical completions `28/28` ($r = 0$) and `64/64` ($r = 1$) with zero discarded completions. Under closed-loop multi-writer group commit on a serialized FIFO, narrower lanes coalesce more records per sync ($d_i < 0$), likewise yielding **`0`** false promotions.
       - *Arbitrary zero-effect null service (periodic `[100, 1, 100]` ms with 1 commit/sync, Gaussian, bimodal 4-point `{-1.01, -0.99, +0.99, +1.01}`, heavy-tailed, skewed, discrete, non-stationary drift, or ties):* because each arm drains to `total_in_flight == 0` before the next begins, swapping $Z_i \in \{-1, +1\}$ exchanges disjoint equal-length blocks of `W_arm` physical completions with zero carryover, strictly negating $d_i$ ($d_i(-1) = -d_i(+1)$). Thus the signs of the $n \le N$ non-zero paired differences are exact i.i.d. $\text{Bernoulli}(1/2)$ conditioned on $n$, yielding exact per-retry bound $\Pr_{H_0}[p_{\text{up}} \le \alpha_r \mid n] \le \alpha_r = 1 / (40 K \cdot 2^{r+1})$ for every retry $r$ and every $n$ (and `0` whenever $n < N_r$, including all-tie disks and `0/128` on `[100, 1, 100]` at $K = 1, r = 0, N = 7$). Summing over arbitrarily many retries $r = 0, 1, 2, \dots$ at step $k$ gives cumulative step false-promotion probability $\sum_{r=0}^{\infty} \Pr_{H_0}[\text{promote on retry } r] \le \sum_{r=0}^{\infty} \frac{1}{40 K \cdot 2^{r+1}} = \frac{0.025}{K}$ (e.g., at $K = 1$ with all non-tied pairs: $r = 0$ gives $1/128 = 0.0078125 \le 1/80$, $r = 1$ gives $137/65536 \approx 0.0020905 \le 1/160$, exact combined over $r \in \{0, 1\}$ is $82935/8388608 \approx 0.0098866 \le 0.025$, and over all $r \ge 0$ stays strictly $\le 0.025$), and summing across all $K$ doubling steps bounds **lifetime** family-wise false-promotion error strictly by $K \cdot (0.025 / K) = 0.025$ with zero Gaussian assumption.
- **LZ4 compression rule (`W4-C2b`, zero picked size threshold, budget-charged):** Compress `&txn.redo.bytes` off-lock via `lz4_flex::block::compress_into` (`Cargo.toml:43`) strictly inside a `version::Budget`-charged workspace per §16.1 (gracefully skipping compression to raw `flags = 0x00` whenever `Budget::reserve` refuses the scratch buffer) and emit `FLAG_LZ4` (`0x01`) **if and only if `compressed_len < raw_len`**. No minimum byte threshold is picked.

**Sources.** Haubenschild et al. (SIGMOD 2020) and Haas & Leis (PVLDB 16(9), 2023) for NVMe parallel queue depth; Fisher (*The Design of Experiments*, 1935, §21) and Box, Hunter & Hunter (*Statistics for Experimenters*, 2nd ed., §3.4) for randomized paired trials; Lehmann & Romano (*Testing Statistical Hypotheses*, 3rd ed., §15.2.1) and Gibbons & Chakraborti (*Nonparametric Statistical Inference*, §5.4) for exact finite-sample randomization and conditional binomial sign inference; Dunn (JASA 56(293), 1961, matching `learned_costs.rs:221-265`) for Bonferroni family-wise adjustment and geometric alpha-spending ($\sum_{r \ge 0} 2^{-(r+1)} = 1$); Armitage, McPherson & Rowe (JRSS-A 132(2), 1969) for fixed-horizon elimination of sequential-peeking inflation; Baeza-Yates et al. (1993) and Cormen et al. (§17.4) for geometric doubling and amortized cooldown.

**Falsified by.** A 2-lane power-cut test where commit `ts = 101` on lane 1 is acknowledged before commit `ts = 100` on lane 0 is durable; recovery with `stamp.ts = 3` and synced redo `replay.newest = 4` initializing `checkpoint_durable` to `4` instead of `3` (or failing to report combined `Redo::durable() == 4`); `Redo::durable()` stalling at `0`, lagging at `1` after a refused-then-retried checkpoint covers `ts = 2` and cuts turn `0` (`pending = [[], [2]]`), or returning `>= 101` before lane 0 syncs; any acknowledged commit lost in 10,000-seed parallel multi-lane crash tests (`T-T1.3.1`); 2 concurrent writers on sparse thread slots `[0, 2]` stalling `ProbingUp` at 0 completed pairs; starting a probe when `prior_epoch_waves < N * 2 * max(W_ctrl, W_cand)` (e.g., `prior_epoch_waves = 3` or `27` for `K = 1, r = 0, (1, 2)` spending syncs instead of deferring until `28`); any probe overlapping arm dispatches, discarding a completion across an arm boundary, or spending more than `N * 2 * W_arm` physical completions (including the 3-caller slow-lane-1 / fast-lane-0 straggler schedule exceeding `28` completions at `K = 1, r = 0`, or an in-flight `Steady` sync overlapping pair 1 arm 1); any zero-effect null service — explicitly including a **saturated serialized FIFO** completing 1 record/tick at either width (`0/128` at $r = 0$, `0/65,536` at $r = 1$, `0%` combined false promotion, exact `28` / `64` physical completions), closed-loop multi-writer serialized FIFO, periodic `[100, 1, 100]` ms (1 commit/sync), Gaussian, deterministic ties, linear drift, and the bimodal 4-point null `{-1.01, -0.99, +0.99, +1.01}` — exceeding exact nominal $\alpha_r = 1 / (40 K \cdot 2^{r+1})$ on retry $r$ or cumulative lifetime $\sum_{r=0}^{\infty} \Pr_{H_0}[\text{promote on retry } r] \le 0.025 / K$ across repeated probes and oscillating demand; any waiter on `probe_cv` hanging after an I/O error / `Redo::poison()` or inverting `lane.ends -> probe`; or adaptive lanes failing to collapse to `1` on serialized mock disks / APFS or failing to scale past `1` on parallel NVMe mock/real disks (`AC-T1.4.2`).

---

### 16.3 A/B-gated pre-allocated cyclic redo ring (`RING_MAGIC`) vs background pre-allocated fresh turn files (`W4-C2c`)

**Decision.** Define an outer aligned cyclic ring framing (`RING_MAGIC`) wrapping unmodified `MAGIC_V2` records, **strictly A/B-gated** against background pre-allocated fresh turn files (`redo-<lane>-<turn>`) across the 5-target platform matrix. Ship cyclic rings as the single native redo file layout **only if** paired quiesced A/B measurement on shipped features proves a statistically significant durable flush speedup over background pre-allocated fresh turn files; otherwise keep background pre-allocated fresh turn files and drop cyclic overwrite rings completely (`CLAUDE.md §5, §7, §13`, `yagni`).

**Why cyclic overwrite MUST be A/B-gated (Apache Cassandra production evidence & CoW filesystem physics).** Apache Cassandra disabled `commitlog_segment_recycling` by default (`false`) starting in Cassandra 2.2 (`CASSANDRA-6809`) after production benchmarks (`CASSANDRA-8771`) demonstrated that overwriting recycled CommitLog segments on SSDs/NVMe produced negligible-to-negative throughput relative to fresh segments due to VFS inode/metadata lock contention and extra header syncs, while introducing severe high-concurrency stale-tail replay corruption bugs (`CASSANDRA-8729`). Cassandra retained asynchronous **background pre-allocation of fresh segment files** to remove foreground extent-allocation latency without overwrite recycling hazards. Furthermore, on Copy-on-Write filesystems (**APFS** on macOS arm64, **btrfs** and **ZFS** on Linux, **ReFS** on Windows), overwriting an existing block still allocates a fresh extent and updates B-tree metadata on `F_FULLFSYNC`/`fdatasync`, whereas in-place **ext4**/**XFS**/**NTFS** can bypass file-size metadata updates on `fdatasync`. Therefore, neither option is assumed a priori: `W4-C2c` measures both on the shipped feature set (`loadavg < 2`) and keeps only the proven winner.

**Separate outer `RING_MAGIC` framing with persisted portable `block_stride` (never mutating `MAGIC_V2`):**
- Host alignment unit `B_host` is queried strictly from the OS/volume at open (never picked, validated power of two `>= 512`):
  - Linux (`O_DIRECT` active): `B_host = lcm(stx_dio_mem_align, stx_dio_offset_align)` from `statx(STATX_DIOALIGN)`.
  - Windows (`FILE_FLAG_NO_BUFFERING` active): `B_host = max(LogicalBytesPerSector, PhysicalBytesPerSectorForAtomicity)` from `FILE_STORAGE_INFO` (validated power of two).
  - macOS (`F_NOCACHE`) / buffered fallback: `B_host = os_page_size()` (§16.5).
- A newly created (or cleanly re-formatted) ring sets its active stride `B_file = B_host` and persists `block_stride = B_file` in **every** frame header. Each cyclic ring write writes one contiguous, `B_file`-aligned frame (`RING_HEAD = 40` bytes, all multi-byte integers little-endian) at file offset `cursor` (a multiple of `B_file`) with total on-disk span `span = align_up(40 + payload_len, B_file)` (checked arithmetic) and zero-filled trailing padding to `span`:

| Byte offset | Width | Field | Type | Contract |
|---|---|---|---|---|
| `0..4` | 4 | `ring_magic` | `u32` LE | `RING_MAGIC = 0x474e_5241` (`b"ARNG"`, disjoint from `MAGIC_V2` and retired `0x4f44_5241`). |
| `4..8` | 4 | `block_stride` | `u32` LE | Persisted alignment stride `B_file` (bytes) used to write this ring file (keeps every subsequent `u64` field 8-byte aligned). MUST be a power of two with `512 <= block_stride <= file_len` (`512` is the universal minimum ATA/SCSI/NVMe logical sector size). Covered by `block_hash`: every `block_hash`-verified frame in a ring file MUST satisfy `offset % block_stride == 0` and carry the **exact same `block_stride`** (any invalid, misaligned, or mismatched `block_stride` across verified frames fails closed with `LimboError::Corrupt`). |
| `8..16` | 8 | `payload_len` | `u64` LE | Exact byte length of packed unmodified `MAGIC_V2` records (`0 < payload_len <= span - 40`). Wide enough (`u64`) to carry any legal `MAGIC_V2` record (`HEAD_V2 + u32::MAX = 4,294,967,336 <= u64::MAX`) as well as multi-record batches without overflow. Recovery validates safe read bounds `payload_len > 0 && payload_len <= file_len - offset - 40` before reading and verifying `block_hash`, and once `block_hash` passes validates checked `align_up(40 + payload_len, block_stride) <= file_len - offset` (failing closed with `LimboError::Corrupt` on violation). |
| `16..24` | 8 | `generation` | `u64` LE | Strictly monotonic frame sequence (`1, 2, 3, ...`), incremented on every write. Stale pre-wrap frames carry older `generation` values and are ignored on recovery, closing `CASSANDRA-8729`'s wraparound hazard. |
| `24..32` | 8 | `min_ts` | `u64` LE | Lowest commit timestamp inside `payload` (`min_ts > previous_frame_max_ts`). |
| `32..40` | 8 | `block_hash` | `u64` LE | `twox_hash::XxHash3_64::oneshot` over `header[0..32] || payload[0..payload_len]` (explicitly authenticating `block_stride`). |
| `40..40+payload_len` | `payload_len` | `payload` | `[u8]` | One or more complete, contiguous, unmodified `MAGIC_V2` records. A single `MAGIC_V2` record is never split across frames or wraparound; multi-record batches that exceed remaining tail space or an aligned write chunk split **strictly on `MAGIC_V2` record boundaries** (each emitted frame carrying `>= 1` whole `MAGIC_V2` records with `generation + 1` and strictly ascending timestamps; when `ring_size - cursor < span` for the frame being written, that frame starts at offset `0` with `generation + 1`). |

- **Portable cross-host stride recovery and clean host-stride adoption (zero `B_host` stride assumption, full 512-byte unoccupied scan coverage, uniform empty-ring initialization, zero mixed-stride files):**
  1. *Buffered stride-independent recovery scan (always stepping unoccupied space by 512 bytes):* Recovery always reads ring files through the buffered fd/handle (never requiring `B_host` alignment) and never assumes the reopening host's `B_host`. Start at `offset = 0` with `file_stride: Option<u32> = None`. While `offset + 40 <= file_len`, inspect the 40-byte candidate header at `offset`:
     - Across **unoccupied / non-frame / torn / padding regions**, ALWAYS advance by the **minimum supported physical alignment (`offset += 512`)** — **even after `file_stride` is bound** (never switching unoccupied stepping to `file_stride`, because after binding a `16 KiB` first span in a `32 KiB` ring, stepping unoccupied space by `16 KiB` would skip `4 KiB`-aligned starts at `20480, 24576, 28672` and miss mixed-stride frames!).
     - At each candidate `offset` whose `hdr.ring_magic == RING_MAGIC`, check safe read bounds `hdr.payload_len > 0 && hdr.payload_len <= file_len - offset - 40` and verify `block_hash` over `header[0..32] || payload[0..payload_len]` (if out-of-bounds or `block_hash` fails, treat as unverified/torn padding and advance `offset += 512`).
     - Once `block_hash` passes (an authenticated `RING_MAGIC` frame): validate `hdr.block_stride >= 512 && hdr.block_stride.is_power_of_two() && u64::from(hdr.block_stride) <= file_len`, `offset % u64::from(hdr.block_stride) == 0`, `hdr.generation >= 1`, and checked `span = align_up(40 + hdr.payload_len, hdr.block_stride) <= file_len - offset` (any violation fails closed immediately with `LimboError::Corrupt`); bind `file_stride = Some(hdr.block_stride)` on the first verified frame and compare every subsequent verified frame's `hdr.block_stride` against `file_stride` (any mismatch fails closed immediately with `LimboError::Corrupt`); decode the sealed inner `MAGIC_V2` records (`LimboError::Corrupt` on any inner error); deduplicate identical `(generation, block_hash)` (failing closed on conflicting payloads for the same `generation`); and skip the verified frame's full occupied span via **`offset += span`** (using `file_stride`, never re-scanning inside verified frame payload/padding).
     - If the file contains zero verified `RING_MAGIC` frames (`file_stride == None`): classify cleanly between an **accepted empty recovery** (`0` commits, routed unconditionally through `reinit_for_host_stride` below) and **`LimboError::Corrupt`**:
       - *Accepted empty recovery (`0` commits):*
         1. `file_len == 0`;
         2. `file_len < 4` where every byte is `0x00` or `data == RING_MAGIC_BYTES[..file_len]` (`b"A"`, `b"AR"`, `b"ARN"`);
         3. `file_len >= 4` with `data[0..4] == [0, 0, 0, 0]` (empty pre-allocated ring, checkpoint-zeroed slot `0` with torn later write, or sector-reordered torn first write before `fsync`);
         4. `file_len >= 4` where `data[0..4]` is a strict zero-padded torn prefix of `RING_MAGIC` (`b"A\0\0\0"`, `b"AR\0\0"`, `b"ARN\0"`) AND all remaining bytes `data[4..]` are `0x00`; OR
         5. **Unverified torn first write beginning with full `RING_MAGIC` (`data[0..4] == b"ARNG"`, `0` verified frames — `block_hash` failed):** the very first unsynced append to a brand-new or freshly re-initialized ring (or a recycled 1-block ring overwriting an already-checkpointed slot `0`) whose header/payload/`block_hash` tore before its first sync AND with **zero non-zero bytes outside that single torn first-write frame starting at offset `0`** — specifically, either *(i) header tear* (`file_len <= 40 || data[40..].iter().all(|&b| b == 0)`, covering cuts at bytes `4..=40` on a fresh ring), OR *(ii) single-frame tear* where the unverified 40-byte header at offset `0` carries a valid `block_stride` (`hdr.block_stride >= 512 && hdr.block_stride.is_power_of_two() && u64::from(hdr.block_stride) <= file_len`): compute `span = aligned` when `hdr.payload_len > 0 && hdr.payload_len <= file_len - 40` and checked `align_up(40 + hdr.payload_len, hdr.block_stride)` succeeds with `aligned <= file_len`, **else fall back to `span = u64::from(hdr.block_stride)`** (never failing closed on an unauthenticated `payload_len` that is `0` or out of range — e.g., when a tear inside `payload_len` bytes `9..15` of a recycled 1-block slot mixes old `payload_len = 4048` (`0xd0 0x0f..`) with new `payload_len = 255` (`0xff 0x00..`) to leave unverified `payload_len = 0x0fff = 4095 > file_len - 40 = 4056`: on a 1-slot ring with `file_len == block_stride`, `data[span..]` is empty and classifies cleanly as empty, whereas on a multi-slot ring with non-zero bytes past `block_stride`, `data[span..]` is non-zero and still fails closed with `LimboError::Corrupt`!), AND every byte past that single torn frame's span (`data[span..]`) is `0x00`. Do **not** test `hdr.generation` on an unverified header whose checksum failed (a 17-byte torn overwrite of a checkpointed single-slot ring from `generation = 255` (`0xff 00..`) to `256` (`0x00 01..`) legitimately leaves the unverified `generation` field `0` with valid `block_stride` and zero bytes past `span`; `hdr.generation >= 1` is enforced strictly on `block_hash`-verified frames above).
       - *Fail closed (`LimboError::Corrupt`):* reserve `Corrupt` for non-zero bytes at offset `0` that do **not** match any prefix of `RING_MAGIC` (e.g., retired v1 `b"ARDO"`, raw unframed `b"ARD2"`, SQLite `b"SQLi"`, or garbage bytes such as `b"A\x01\0\0"` / `b"ARNX"`), non-zero bytes past a `1..3`-byte `RING_MAGIC` prefix (`data[4..]`) or past a single unverified torn `b"ARNG"` first frame (`data[40..]` non-zero with invalid `block_stride` — not a power of two in `512..=file_len` — or `data[span..]` non-zero, such as two damaged frames), OR any corrupted inner checksum / structural violation / `generation == 0` / invalid or mismatched `block_stride` / conflicting `generation` / span-past-EOF on a `block_hash`-verified frame.
       - Thus 4 synced puts written with `B_write = 4096` decode identically as `[1, 2, 3, 4]` on `B_read = 16384` (both intact and with offset `0` torn mid-wraparound), `B_write = 16384` decodes identically on `B_read = 4096`, any **checksum-incomplete / unverified** cut of an unsynced first append (cuts where `block_hash` fails, yielding `0` verified frames — including bytes `1, 2, 3, 4, 16, 32, 40, 64, 96` starting with `b"ARNG"`, tears inside `payload_len` bytes `9..15` of a recycled 1-block slot overwriting `payload_len = 4048` with `255` leaving out-of-range unverified `payload_len = 4095`, as well as a 17-byte torn overwrite of a checkpointed single-slot ring from `generation = 255` to `256` leaving unverified `generation == 0`) recovers cleanly as empty (`0` commits) and runs `reinit_for_host_stride`, whereas any cut whose `block_hash` and inner `MAGIC_V2` checksums **pass** (such as a cut in the trailing zero padding at or after byte `40 + payload_len`, leaving all `span` bytes byte-identical to an acknowledged frame) is a **verified** frame and MUST be replayed normally under the verified-frame branch (never discarded as empty!), and any wrong-format file, trailing non-zero corruption past a torn first frame, or mixed-stride frame at any `512`-aligned offset in an unoccupied region is caught and rejected with `LimboError::Corrupt`.
  2. *Uniform empty-recovery initialization and clean post-recovery adoption of `B_host` (concrete `B_file` before every append, zero mixed-stride frames on disk):* Define one shared durable host-stride re-initialization sequence **`reinit_for_host_stride`**: `truncate(0)` + `sync`, pre-allocate fresh zero-filled space aligned to `B_host` + `sync`, set concrete **`file_stride = Some(B_host)` (`B_file = B_host`)**, and enable direct/unbuffered I/O (or buffered fallback if the OS/FS rejects direct I/O). After replay completes, route every outcome explicitly before accepting any append (`no-implicit-states`, `safe-to-rerun`):
     - *(a) Every accepted empty recovery state (`file_stride == None`, `live.is_empty()` — covering `file_len == 0`, opening an empty all-zero ring, AND zero verified frames with a recognized torn first-write prefix starting at offset `0`, whether `< 4` bytes of `RING_MAGIC` or `>= 4` bytes beginning with `RING_MAGIC` whose header/payload/`block_hash` tore before its first sync with all remaining bytes zeroed):* unconditionally execute **`reinit_for_host_stride`** before accepting any append, wiping any torn prefix bytes and establishing concrete `file_stride = Some(B_host)` (`B_file = B_host`).
     - *(b) Non-empty verified recovery (`file_stride == Some(B_file)`) with `B_file != B_host`:* if `live` is already empty (e.g., checkpoint already covered all verified frames on disk), execute `reinit_for_host_stride` immediately; if `live` is non-empty and `B_host > B_file` (so `O_DIRECT`/`FILE_FLAG_NO_BUFFERING` cannot write at `B_file`), immediately run a durable checkpoint (`Journal::write` -> `Journal::apply` -> `Pool::settle` -> `Redo::cut`) so `live` empties cleanly, and if that open-time checkpoint is refused by `MemoryBudget`, temporarily continue appending at `B_file` via the buffered fallback handle until the next `Redo::cut()` empties `live`; if `live` is non-empty and `B_host < B_file`, continue appending at `B_file` until the next `Redo::cut()` empties `live`. Whenever `Redo::cut()` empties `live` on a ring with `B_file != B_host`, execute **`reinit_for_host_stride`** — guaranteeing zero stale `B_file` frames coexist with new `B_host` frames on disk and every writer starts with a concrete `B_file`.
- **Zero-`unsafe` aligned write buffers:** To satisfy `O_DIRECT` / `FILE_FLAG_NO_BUFFERING` memory-address alignment `B = B_file` in 100% safe Rust without `std::alloc::alloc`, allocate a `Vec<u8>` of `span + B` bytes, compute `pad = (B - (buf.as_ptr() as usize) % B) % B`, and write strictly from the aligned subslice `&buf[pad..pad + span]`.

**Derived pre-allocation sizing, disk budget, and `ENOSPC` refusal (zero picked constants):**
- Derive total pre-allocated redo capacity directly from `Database::checkpointed` (`durable.rs:440, 632, 759, 1156-1160, 1442-1443`, the data file size that makes the next checkpoint due), clamped to available disk budget, divided evenly across `active_lanes`, and rounded up to a multiple of `B_file` (floor `B_file` on an empty database). Zero picked MiB constants.
- On `ENOSPC` / `DiskQuota` during ring pre-allocation or growth: release any partial allocation cleanly, emit a structured event on target `amphora.versioned` (`event = "redo_ring_enospc"`, `CLAUDE.md §10`), and return typed `LimboError::DatabaseFull` (`error.rs:31`) immediately — zero partial/corrupt files and zero parallel legacy turn-file fallback path (`yagni`).

**Strict lock ordering and deadlock-free off-lock full-ring handling (`CLAUDE.md §2–§3`, `no-shared-writes`):**
- **Total lock order across `Database`, `Versioned`, and `Redo` (proven acyclic):**
  `Database::last` (`durable.rs:425`) -> `Database::gate` (`durable.rs:423`) -> `Clock::publish` (`version.rs:100`) -> `version.rs` lock order (`recent -> page latch -> head shard -> state -> open -> budget`, `version.rs:40-43`) -> `Redo::lane[0].ends` < `Redo::lane[1].ends` < ... < `Redo::lane[n-1].ends` (`redo.rs:242`) -> `Redo::lane[i].pending` (`redo.rs:241`) / leaf `Redo::probe` (`probe_cv.wait` runs strictly outside `lane.ends` and `lane.pending`, §16.2).
  - `Database::checkpoint` (`durable.rs:1354-1449`) acquires `self.last`, takes a brief `self.gate.write()` -> `Clock::publish` pause (releasing both before I/O), streams `Journal::write` -> `Journal::apply` -> `Pool::settle`, and calls `Redo::cut()` (`durable.rs:1441`, `redo.rs:505-529`), which locks `lane[i].ends` -> `lane[i].pending` in ascending lane index order `0..n`.
  - **Absolute anti-inversion rule:** Inside `Redo::flush_through` / `write_sync` (while holding **any** `Redo` lane mutex `lane.ends` / `lane.ring`), **NEVER** invoke `Database::checkpoint` or acquire `Database::last`, `Database::gate`, or `Clock::publish`. Calling `Database::checkpoint` while holding `lane.ends` inverts `lane.ends -> last -> lane.ends` and deadlocks inside `Redo::cut()` (`redo.rs:507`). Likewise, `Database::log_alone` (`durable.rs:826-833`, called under `self.gate.write()` by `make_tree`/`drop_tree`/`order_tree`, `durable.rs:780, 799, 815`) MUST **NEVER** invoke `Database::checkpoint` while holding `self.gate.write()` (which would self-deadlock on `self.gate.write()` at `durable.rs:1391` and invert `gate -> last`).
- **Never overwrite un-checkpointed blocks (exact cursor & wrapped/unwrapped biconditional):** Each ring lane tracks `B = B_file`, `ring_size` (a multiple of `B`), a FIFO `live` deque of `(max_ts, offset, span)` for durable frames with `max_ts > settled_ts`, and `cursor`: strictly `0` when `live.is_empty()`, and strictly `live.back().offset + live.back().span` (in `(0, ring_size]`, **never** pre-wrapped to `0` at end-of-file) when `!live.is_empty()`. When `!live.is_empty()`, `tail_offset = live.front().offset`. `tail_offset` advances **strictly inside `Redo::cut`** (`durable.rs:1441`) *after* `Journal::apply` and `File::Data` sync are durable on disk, resetting `cursor = 0` whenever `live` empties. This representation yields an exact biconditional across every write, wrap, cut, and growth:
  - **Unwrapped** iff `live.is_empty() || cursor > tail_offset`: every live frame lies disjointly inside the unwrapped live envelope `[tail_offset, cursor) ⊆ [0, ring_size]` (which may contain unused end-of-ring padding gaps left behind by an earlier wrap-then-grow relocation), so `free_contiguous = ring_size` when empty, else `max(ring_size - cursor, tail_offset)` (writing at `cursor` if `ring_size - cursor >= span`, else wrapping to `0` if `tail_offset >= span`).
  - **Wrapped** iff `!live.is_empty() && cursor <= tail_offset` (**explicitly including the zero-append-room wrapped state `cursor == tail_offset`** — which occurs both when every block of `ring_size` is live, e.g. `ts2@B, ts3@2B, ts4@3B, ts5@0` at `ring_size = 4B, cursor = tail_offset = B`, and when a prior wrap left unused end-of-ring padding past the pre-wrap frame, e.g. `live = [(2B, 2B), (0, 2B)]` in a `5B` ring with `cursor = tail_offset = 2B` and unused padding at `[4B, 5B)`): every live frame lies disjointly inside the wrapped live envelope `[tail_offset, ring_size) ∪ [0, cursor)` with **zero contiguous append room at `cursor`** when `cursor == tail_offset`, so `free_contiguous = tail_offset - cursor` (`0` when `cursor == tail_offset`), writing at `cursor` only if `tail_offset - cursor >= span`.
- **Off-lock full-ring protocol (zero deadlock, zero sleep, zero lost pending records, bounded single retry):**
  - Introduce internal typed controls `enum RingFullPolicy { CheckpointFirst, GrowOnly }` and non-poisoning `enum SyncOutcome { Done, NeedsCheckpoint }`.
  - Inside `Redo::flush_through` (holding `lane.ends`, **before** removing bytes from `lane.pending`): compute required `B`-aligned `span` from `lane.pending`:
    1. **Contiguous room available (`free_contiguous >= span`):** drain `lane.pending`, write and sync the `B`-aligned `RING_MAGIC` frame at `write_offset` (`cursor` if unwrapped with `ring_size - cursor >= span` or wrapped with `tail_offset - cursor >= span`, else `0` when unwrapped wrapping around), push `(max_ts, write_offset, span)` to `live`, set `cursor = write_offset + span`, advance `lane.durable`, release `lane.ends`, return `Ok(SyncOutcome::Done)`.
    2. **Space past `tail_offset` exhausted (`free_contiguous < span`) under `RingFullPolicy::CheckpointFirst`** (used by lock-free outer callers `Database::commit_with` `durable.rs:1138`, `Database::end_unwritten` `durable.rs:1245`, and `Database::sync` `durable.rs:1344`):
       - If live un-checkpointed frames exist on disk (`!live.is_empty()`), leave `lane.pending` completely untouched, do **not** call `self.poison()`, release `lane.ends`, and return `Ok(SyncOutcome::NeedsCheckpoint)` (in parallel multi-lane `Redo::sync`, `std::thread::scope` joins every lane thread first so **zero** lane locks remain held on return).
       - If `live.is_empty()` (a single pending batch exceeds the empty `ring_size`), proceed directly to ring growth within disk budget (step 3b).
    3. **Off-lock checkpoint & single bounded retry (in `Database`, strictly outside ALL `Redo` lane locks, `Database::gate`, and `Clock::publish`):**
       - On `SyncOutcome::NeedsCheckpoint`, `Database::commit_with` / `end_unwritten` / `sync` runs `self.checkpoint()` (`durable.rs:1354`) strictly outside all `Redo` lane locks (`self.last` -> brief `self.gate.write()` pause -> `Journal::write` -> `Journal::apply` -> `Pool::settle` -> `Redo::cut()` acquires `lane.ends` cleanly in ascending order with zero lock inversion!).
       - If `self.checkpoint()` fails mid-checkpoint (`Unfinished::Failed`, which already calls `self.redo.poison()` at `durable.rs:1377`), return that typed error immediately without retry.
       - If `self.checkpoint()` succeeds (`Ok(_)`) OR is cleanly refused before poisoning (`Err(LimboError::MemoryBudget(_))`), retry `Redo::sync` **at most once** with `RingFullPolicy::GrowOnly` (`CLAUDE.md §2` bounded retry):
         - *(a) Covered by cut:* if `Redo::cut()` already advanced `lane.durable >= ts`, return `Ok(())` immediately with zero extra disk I/O.
         - *(b) Ring growth within disk budget:* if space is still exhausted (e.g., checkpoint was refused with `MemoryBudget`, single batch exceeds `ring_size`, concurrent writers refilled the ring, or caller is `Database::log_alone` holding `self.gate.write()` under `RingFullPolicy::GrowOnly`), extend the ring file aligned up to `B` within disk budget using the exact unwrapped/wrapped biconditional (never treating `cursor == tail_offset` with `!live.is_empty()` as unwrapped!):
           - *Unwrapped (`live.is_empty() || cursor > tail_offset`):* verify `new_ring_size = align_up(cursor + span, B)` fits within disk budget (else fail immediately with `LimboError::DatabaseFull`), extend the file to `new_ring_size`, write and sync the new frame at `cursor`, push `(max_ts, cursor, span)` to `live`, and set `cursor = cursor + span` and `ring_size = new_ring_size` — preserving `[tail_offset, cursor)` as one unwrapped live envelope (which may contain prior end-of-ring padding gaps) with zero live frame overwritten.
           - *Wrapped (`!live.is_empty() && cursor <= tail_offset`, including zero-append-room `cursor == tail_offset`):* let `old_ring_size = ring_size` and `old_cursor = cursor`; verify `new_ring_size = align_up(old_ring_size + old_cursor + span, B)` fits within disk budget *before* mutating disk (else fail immediately with `LimboError::DatabaseFull`); extend the file to `new_ring_size` (zero-filled; on `ENOSPC`, truncate back to `old_ring_size` and return `LimboError::DatabaseFull` with zero live blocks mutated); stream-copy `[0, old_cursor)` to `[old_ring_size, old_ring_size + old_cursor)` in bounded `B`-aligned chunks + `sync` (crash-safe: identical `(generation, block_hash)` frames deduplicate on recovery; differing payloads for the same `generation` fail closed with `LimboError::Corrupt`); update every `live` entry with `offset < old_cursor` to `offset + old_ring_size`; set `cursor = old_ring_size + old_cursor` and `ring_size = new_ring_size`; write + `sync` the new frame at the updated `cursor` (`old_ring_size + old_cursor`), pushing `(max_ts, cursor, span)` to `live` and advancing `cursor = old_ring_size + old_cursor + span`. The resulting unwrapped live envelope `[tail_offset, cursor)` preserves every live frame untouched (any pre-wrap end-of-ring padding in `[pre_wrap_end, old_ring_size)` remains harmless unused padding inside the envelope: persisted-`block_stride` recovery scanning jumps past each `block_hash`-verified frame by `span`, steps past non-frame/padding blocks by `+512` (even after `file_stride` is bound), sorts valid frames by `generation`, deduplicates identical `(generation, block_hash)`, and fails closed on conflicting payloads for the same `generation`; e.g. `ts2@B, ts3@2B, ts4@3B, ts5@0` at `ring_size = 4B, cursor = tail_offset = B` relocates `ts5` to `4B`, updates `cursor = 5B`, extends to `6B`, and writes `ts6@5B`, leaving `ts2@B` intact; and `live = [(2B, 2B), (0, 2B)]` in a `5B` ring relocates `(0, 2B)` to `(5B, 2B)` and writes at `7B`, leaving unused padding at `[4B, 5B)` inside the `[2B, 8B)` envelope).
    4. **Immediate typed refusal:** If `Redo` is poisoned, checkpoint failed, or disk/budget rejects ring growth, return typed `LimboError::DatabaseFull` (on space/budget exhaustion, `error.rs:31`) or the typed I/O error (`LimboError::CompletionError` / `disk::io` `LimboError::InternalError`, `error.rs:48`, `disk.rs:120-122`) **immediately** — zero deadlock, zero hang, and zero overwrite of un-checkpointed frames.

```mermaid
flowchart TD
    Caller["Database::commit_with / end_unwritten / sync\n(holds ZERO Database or Redo locks)"]
    Sync1["Redo::sync(CheckpointFirst)\nacquires lane.ends -> peeks lane.pending"]
    Fit{"free_contiguous >= span?"}
    Write1["Drain pending, write_sync RING_MAGIC\nupdate live/cursor/durable -> release lane.ends"]
    Release["Keep pending intact (no poison)\nrelease ALL lane.ends locks\nreturn SyncOutcome::NeedsCheckpoint"]
    Ckpt["Off-lock Database::checkpoint()\nacquires last -> brief gate.write -> Journal -> Data\n-> Redo::cut() locks lane.ends cleanly (0..n)"]
    CkptRes{"checkpoint outcome?"}
    Retry["Single bounded retry:\nRedo::sync(GrowOnly)"]
    Grow{"durable >= ts or\ngrow ring within disk budget?"}
    Done["Ok(()) — commit durable"]
    Refuse["Return typed LimboError::DatabaseFull\nor CompletionError / InternalError immediately\n(zero deadlock, zero overwrite)"]

    Caller --> Sync1 --> Fit
    Fit -- "yes" --> Write1 --> Done
    Fit -- "no (live non-empty)" --> Release --> Ckpt --> CkptRes
    Fit -- "no (live empty: span > ring_size)" --> Grow
    CkptRes -- "Unfinished::Failed (poisoned)" --> Refuse
    CkptRes -- "Ok or MemoryBudget refusal" --> Retry --> Grow
    Grow -- "yes (covered or grew)" --> Done
    Grow -- "disk/budget rejects growth" --> Refuse
```

**5-target platform I/O and `unsafe` contract (`CLAUDE.md §12`, Intel macOS excluded):**
Mechanical gate for `W4-C2c`..`W4-C4`: `git diff <base>..HEAD -- crates/engine | grep -nE '^\+.*\bunsafe\b'` MUST be empty outside `crates/engine/storage/versioned/uring.rs` and `crates/engine/storage/versioned/memory.rs`.

| Target | Direct / Unbuffered Open & Alignment | Durability Primitive | Automatic Runtime Fallback | `unsafe` Location |
|---|---|---|---|---|
| `aarch64-apple-darwin` (macOS arm64, APFS) | Safe `rustix::fs::fcntl_nocache(&file, true)` (`rustix 1.1.5`); `B_host = os_page_size()` | `F_FULLFSYNC` (`rustix::fs::fcntl_fullfsync`, `AC-T1.4.4`) | If `fcntl_nocache` returns `EINVAL`/`ENOTSUP`, run buffered `pwrite` + `F_FULLFSYNC` | **None (0 `unsafe`)** |
| `x86_64-unknown-linux-gnu` & `aarch64-unknown-linux-gnu` (4 KiB & 64 KiB kernels; ext4, XFS, btrfs, ZFS, overlayfs, tmpfs, FUSE) | Safe `OpenOptionsExt::custom_flags(libc::O_DIRECT)` + safe `rustix::fs::statx(&file, "", AtFlags::EMPTY_PATH, StatxFlags::DIOALIGN)` (`stx_dio_mem_align`, `stx_dio_offset_align`); separate buffered fd for replay reads | `fdatasync` (`File::sync_data()`) or `io_uring` `IOSQE_IO_LINK` (`Write` + `Fsync(DATASYNC)`, `uring.rs:148-158`) with `B_file`-aligned buffers | On kernel `< 6.1` (missing `STATX_DIOALIGN`), `ENOSYS`, or `EINVAL` (tmpfs/overlayfs/FUSE/ZFS, or unaligned `B_file < B_host` before cut): reopen without `O_DIRECT` -> buffered `pwrite`/`pwritev` + `fdatasync`. On `IoBackendUnavailable` (seccomp / `< 5.1`): fall back to portable `Files` | Existing `uring.rs` only (`CLAUDE.md §12`) |
| `x86_64-pc-windows-msvc` & `aarch64-pc-windows-msvc` (NTFS, ReFS, virtualized disks) | Safe `OpenOptionsExt::custom_flags(FILE_FLAG_NO_BUFFERING \| FILE_FLAG_WRITE_THROUGH)` (`windows-sys 0.61.2`); sector alignment via Windows-only `GetFileInformationByHandleEx(FileStorageInfo)` (`FILE_STORAGE_INFO`); separate buffered handle for replay reads | `FlushFileBuffers` (`File::sync_data()`) + `FILE_FLAG_WRITE_THROUGH` | If `FileStorageInfo` fails or unbuffered open returns `ERROR_INVALID_PARAMETER` (or unaligned `B_file < B_host` before cut): fall back to buffered `seek_write` + `FlushFileBuffers` | Tiny Windows-only helper in §12-allowlisted `versioned/memory.rs` (Lead updates `CLAUDE.md §12` wording at merge) |

**Clean greenfield cutover (`yagni`, `RULES.md` `2026-12-01T18:15Z`):**
- Because Amphora is pre-release/greenfield, `W4-C2c` carries **no** live turn-to-ring migration state machine (`redo-ring.meta` / `LegacyReplay`) and **no** downgrade shim.
- `W4-C2c` evaluates clean single-layout cyclic ring files (`redo-ring-<lane>`) against clean single-layout background pre-allocated two-turn files (`redo-<lane>-<turn>`) in a paired quiesced A/B (`loadavg < 2`) on the shipped feature set, ships **only** the proven winner, and deletes the losing path completely (`CLAUDE.md §13`). Any non-empty unrecognized or malformed redo file fails closed with `LimboError::Corrupt`.

**Sources.** Apache Cassandra `CASSANDRA-6809`, `CASSANDRA-8771`, `CASSANDRA-8729` (CommitLog recycling regression & replay corruption); Linux `statx(2)` (`STATX_DIOALIGN`, Linux 6.1+); Apple `fcntl(2)` (`F_NOCACHE`, `F_FULLFSYNC`); Microsoft Win32 `CreateFileW` (`FILE_FLAG_NO_BUFFERING`, `FILE_FLAG_WRITE_THROUGH`) and `GetFileInformationByHandleEx` (`FileStorageInfo`).

**Falsified by.** Paired quiesced A/B on shipped features showing cyclic rings fail to beat background pre-allocated fresh turn files (in which case cyclic rings are dropped and background pre-allocated fresh turn files ship); reopening a 4-commit ring file written with `B_write = 4096` on a host with `B_read = 16384` (either intact or with offset `0` torn mid-wraparound) failing to decode all durable commits `[1, 2, 3, 4]` identically; a mixed-stride or invalid/misaligned-`block_stride` or `generation == 0` verified ring file (explicitly including a `32 KiB` ring with a verified `16 KiB`-stride frame in `[0, 16384)` and a `4 KiB`-stride frame at `20480`, `24576`, or `28672`, or an authenticated frame with misaligned/non-power-of-two `block_stride` or `generation == 0`) failing to reject with `LimboError::Corrupt`; any **checksum-incomplete / unverified** cut of an unsynced first ring append (`0` verified frames, where `block_hash` fails — explicitly including cuts at bytes `1, 2, 3, 4, 16, 32, 40, 64, 96` starting with `b"ARNG"` and zeroed thereafter, tears inside `payload_len` bytes `9..15` of a recycled 1-block slot overwriting `payload_len = 4048` (`0xd0 0x0f..`) with `payload_len = 255` (`0xff 0x00..`) leaving out-of-range unverified `payload_len = 4095 > file_len - 40`, AND a 17-byte torn overwrite of a checkpointed single-slot ring from `generation = 255` to `256` leaving unverified `generation == 0` with valid `block_stride` and zero bytes past `span`) failing with `LimboError::Corrupt` instead of classifying as an accepted empty torn first write and running `reinit_for_host_stride` (`truncate(0) + sync`, host-aligned pre-allocation + `sync`, `file_stride = Some(B_host)`) before accepting an append; a cut in trailing zero padding (e.g., at byte `40 + payload_len = 100` of a 4096-byte frame, byte-identical to an acknowledged frame whose `block_hash` and inner `MAGIC_V2` checksums both pass) being discarded as empty instead of replayed normally under the verified-frame branch; a zero-verified-frame file carrying wrong-format/garbage offset-0 magic (`b"ARDO"`, `b"ARD2"`, `b"XXXX"`, `b"A\x01\0\0"`) or non-zero bytes past a torn first-write prefix (e.g., two damaged frames in an `8192`-byte ring or non-zero trailing bytes past `span`) opening silently instead of failing closed with `LimboError::Corrupt`; any legal `MAGIC_V2` record (up to `HEAD_V2 + u32::MAX = 4,294,967,336` bytes) failing to encode in the outer `RING_MAGIC` `payload_len: u64` header or any multi-record batch splitting mid-record across frames; a bounded watchdog test where concurrent `write_sync` writers hit a full ring across multiple lanes (plus `make_tree`/`log_alone` under `gate.write()`, a refused-checkpoint/blocked-growth disk case, and wrapped growth with end-of-ring padding such as `live = [(2B, 2B), (0, 2B)]` in a `5B` ring) hanging, deadlocking inside `Redo::cut()`, losing pending records, overwriting un-checkpointed blocks, or failing to return a typed `LimboError::DatabaseFull`/I/O error immediately; any acknowledged commit lost across 10,000-seed torn wraparound or wrapped-growth relocation crash tests (`T-T1.3.1`, `T-T1.4.1`); or any `+unsafe` introduced outside `uring.rs`/`memory.rs`.

**Status (`W2-3B2`, 2026-12-06): turn files stay the shipped layout; the ring is not wired.**
- *The gate has not run.* No paired A/B of `RedoRing` (`redo_ring.rs`) against turn files has been
  measured: the only host available for this change had a load average of 11.8–21.4 on 18 cores,
  against the `< 2` this section and `CLAUDE.md §7` require. By this section's own rule the turn
  files (`redo-<lane>-<turn>`) remain the one native redo layout, and `RedoRing` and
  `AdaptiveCohortSizer` stay unwired: built and tested in `crates/engine/tests/versioned_redo_ring.rs`,
  but on no commit or recovery path.
- *What `CP2`'s `sample` showed, and what changed for it.* On `simple_update_tcp_c32_p256`
  (212,299 TPS), 1,625 of 1,902 samples (85.4%) of the `amphora-macos-ioring` thread sat in
  `fcntl(F_FULLFSYNC)` on one channel, and `Redo::cut` held `lane.ends` across `ftruncate(0)` of
  the retired turn (7.4–19.6 ms tails on APFS), stalling that lane's flushes. Two changes follow:
  1. *One channel per turn file* (`disk.rs`, `Files::redo_rings`, `TurnChannel`): `redo-<lane>-0`
     and `redo-<lane>-1` each have their own `IoRingBackend`, lock and allocated length, where
     both turns of a lane used to share one. A barrier on one turn never queues behind I/O on
     the other. Each channel opens lazily, so a lane whose second turn is used pays one more
     kernel ring handle (a `kqueue` on macOS, an `io_uring` on Linux, an I/O ring or completion
     port on Windows), one more registered slab bank and, on macOS, one more
     `amphora-macos-ioring` worker thread than when both turns shared a channel; a lane whose
     second turn is never used holds one file descriptor fewer, its second file never opened.
  2. *The cut truncates off `lane.ends`* (`redo.rs`, `Redo::cut`): it does its bookkeeping
     under `lane.ends`, takes `lane.cutting` (lock order `ends` -> `cutting`), refuses if the log
     is already poisoned, sets `owed_cut[turn]`, releases `ends`, and only then truncates the
     retired turn on its own channel. `owed_cut[turn]` is set and cleared only under `cutting`:
     a second cut of the same turn (which `switch` hands back while the first is unfinished)
     queues on `cutting` and raises the flag only after the first has cleared it, so a flush
     never finds it clear while a truncation is still to run.
     The lane's flushes to its active turn neither wait for the truncation nor share its file
     lock. A flush about to write a turn still owed its cut (an append that read the turn
     before a switch) waits on `cutting` first (`Redo::await_cut`), so nothing is written to a
     file ahead of its truncation. The `ftruncate(0)` itself still runs, on the checkpoint's
     thread: removing it needs either the ring or fresh pre-allocated turn files, and that is
     what the A/B decides.

```mermaid
sequenceDiagram
    participant C as Redo::cut (checkpoint thread)
    participant E as lane.ends
    participant K as lane.cutting
    participant F as flush of the active turn 1
    participant D0 as redo-L-0 channel
    participant D1 as redo-L-1 channel
    C->>E: lock: clear turn 0's pending, offsets[0] = 0, durable = max(durable, covered)
    C->>K: lock, owed_cut[0] = true
    C->>E: unlock
    par the cut truncates the retired turn
        C->>D0: ftruncate(0)
    and the lane keeps flushing
        F->>E: lock: turn_to_flush = 1, await_cut(1) finds nothing owed
        F->>D1: pwrite + F_FULLFSYNC / fdatasync / FlushFileBuffers
        F->>E: unlock
    end
    C->>K: owed_cut[0] = false, unlock
```
- *Proven by* `crates/engine/tests/versioned_redo_ring.rs`:
  `a_flush_to_the_active_turn_completes_while_a_cut_truncates_the_retired_one` (a cut parked
  inside its truncation of turn 0 while a flush of turn 1 on the same lane completes),
  `a_power_cut_between_a_cuts_bookkeeping_and_its_truncation_loses_nothing` (the process stops
  before the parked truncation runs, the power is cut over 16 seeds, and recovery from the
  checkpoint replays exactly the acknowledged commits after it),
  `a_flush_to_the_turn_being_cut_waits_for_its_truncation` (a flush to the turn a parked cut
  is truncating writes nothing until the truncation is done, and returns its error if it fails),
  `a_second_cut_of_the_same_turn_never_truncates_an_acknowledged_commit` (two cuts of one turn
  queued on `cutting` keep a commit flushed between them), and, on real files (`F_FULLFSYNC` on
  macOS), `each_turn_file_owns_its_barrier_channel`,
  `concurrent_flushes_to_both_turns_keep_each_files_bytes` and
  `a_turn_file_cut_to_nothing_is_preallocated_again`.
- *Next.* Run the paired A/B on a quiet host (`loadavg < 2`, alternating reps, real barriers):
  variant A is fresh, pre-allocated turn files with the cut's truncation moved to background
  preparation; variant B is `RedoRing` in place of both turn files with `AdaptiveCohortSizer`
  sizing its cohorts. Report median, p99, CV, bytes per flush, flushes per second and
  crash-recovery parity for each. Then wire the winner and delete the loser.

---

### 16.4 Zero-overshoot pre-reserved credit-based sharded `version::Budget` and cross-use process reclaim (`W4-C3`)

**Decision.** Replace `version::Budget`'s single `Mutex<Held>` (`version.rs:189-297`) with `available_parallelism()` cache-line-padded unsigned credit shards bounded by Cormen §17.4 doubling/contraction, an explicit `Backing` state machine separating confirmed `Source` grants from local-cap admission, originating-shard `Charge` ownership plus strong `Arc<BudgetInner>` retention on every live charge owner (`VTree`, `Txn`, `Versioned::recent`, `Lz4ScratchGuard`) with first-reservation binding (closing both retained-handle and pre-`with_budget` rebound-handle bugs), exact backing-allocation accounting uniformly across `HeadShard::map` (`hashbrown::HashMap<Vec<u8>, Head, FxBuildHasher>` via `HashMap::allocation_size()`, covering all occupied/slack buckets and SwissTable control metadata with zero unfunded bytes), `Head::older`, `txn.changed`, `Reads`, and `RedoBuf` — separating each container's backing table/slot-array allocation from element heap payloads and refunding backing allocation strictly on measured post-shrink decreases — caller-owned refund settlement across `Tree::modify` on both `Ok` and `Err` in `VTree::restore` and `Versioned::collect`, and mandatory **free-before-refund ordering** across every teardown (`Txn::drop`, `Clock::forget`, `VTree::drop`, `VTree::restore`, `Versioned::collect`, `Versioned::let_go`, `Versioned::drop`, `Lz4ScratchGuard::drop`) guaranteeing live resident payload bytes never exceed `Source::limit` at any instant alongside O(1) single-lock cross-thread releases and exact zero-live return with zero all-shard scans, typed `Result` propagation preserving `Source` error variants and limits, a unified monotonic `try_commit_on_shard` loop handling full-grant, partial-grant, and late-release shrinking deficits with exact single refund on terminal failure, and a process-wide idle-credit reclaim registry (`Weak<BudgetInner>`) paired with an event-driven parked-waiter direct-return protocol (`waiting_count: AtomicU64`, zero polling, zero picked constants) enforced uniformly on **both** `release_on` AND refill/grant publication (`reserve_on` / `try_commit_on_shard`) outside all budget locks across `Pool`, `Columns`, peer databases, and all five `Use` classes of `crates/amphora/src/memory.rs`.

**Data structure and exact algebraic invariants (`data-structures-first`, `no-implicit-states`, `no-shared-writes`):**
- **Shard count and 128-byte alignment:** Allocate `shards.len() = std::thread::available_parallelism().map_or(1, NonZero::get)` shards (validated non-zero via `NonZeroUsize` at init). Annotate each `Shard` with `#[repr(align(128))]` on **both `aarch64` and `x86_64`** (matching `shared_pages.rs:707, 717` and `optimistic_pages.rs:113, 121`: Apple Silicon has 128-byte L1/L2 cache lines, and Intel x86_64's adjacent-cache-line spatial prefetcher fetches 128-byte pairs — Intel 64 and IA-32 Architectures Optimization Reference Manual; `crossbeam-utils 0.8.23` `CachePadded`). Pin threads via a thread-local monotonic stripe index using checked remainder (`slot.checked_rem(shards.len())`, where `shards.len() >= 1` is validated at init, matching `shared_pages.rs:71-84`).
- **Explicit `Backing` enum, cyclic-free `ReclaimGuard` ownership, and unsigned per-shard state (`no-implicit-states`):**
  - `Budget` holds `inner: Arc<BudgetInner>`, constructed via safe `Arc::new_cyclic`: `BudgetInner` owns `backing: Backing`, `shards: Box<[Shard]>`, and `reclaim_guard: Option<ReclaimGuard>` (`None` for `Backing::Local`, `Some(guard)` registering a **`Weak<BudgetInner>`** callback in the global reclaim registry for `Backing::Shared` — zero `Arc` cycle!). Moving `reclaim_guard` onto `BudgetInner` keeps peer idle-credit reclaim active for the full lifetime of `BudgetInner` (including if `Budget` drops while a retained `Arc<VTree>` or `Txn` still owns live bytes) and unregisters the dead `Weak<BudgetInner>` cleanly when `BudgetInner::drop` runs once the last strong `Arc<BudgetInner>` exits:
    - `Backing::Local { limit: u64, reserved: AtomicU64 }` — created by `Budget::new(limit)`; `reserved` enforces `sum_s shard[s].credit <= reserved <= limit` via CAS before granting credit. `Budget::limit()` returns `limit`; `Budget::taken()` returns `0`.
    - `Backing::Shared { source: Arc<dyn Source>, confirmed_taken: AtomicU64 }` — created by `Budget::shared(source)`; `confirmed_taken` tracks **strictly confirmed** bytes currently held from `source` (never tentative pre-`Source::take` amounts!). `Budget::limit()` returns `u64::MAX` (`version.rs:216`); `Budget::taken()` returns `confirmed_taken.load(Ordering::Acquire)`.
  - Each `#[repr(align(128))] struct Shard` holds `state: Mutex<ShardState>` where **`struct ShardState { held: u64, credit: u64 }`** (both unsigned — zero negative balances and zero `i128` cross-shard cancellation needed!):
    - `held: u64`: exact live bytes currently attributed to this shard.
    - `credit: u64`: bytes currently reserved from `backing` (`reserved` or `source`) by this shard.
- **Originating-shard ownership, strong `Arc<BudgetInner>` charge-owner retention, mandatory free-before-refund teardown ordering, first-reservation tree binding, and `VTree::drop` cleanup (`data-structures-first`):**
  - Every `Budget::reserve` / `Budget::release` caller is private inside `crates/engine/storage/versioned/version.rs`. Tag every budget-holding owner with its originating shard (`struct Charge { shard: usize, bytes: u64 }`, alongside private `Budget::current_shard()`, `Budget::reserve_on(shard, what, n) -> Result<u64>`, `Budget::release_on(shard, n)`, `Budget::reserve(what, n) -> Result<Charge>`, and `Budget::release(charge)`). **Mandatory free-before-refund ordering across EVERY charge teardown and shrink:** because Rust runs automatic field destructors *after* `Drop::drop` returns and `Source::give(freed)` immediately admits concurrent peers (and wakes parked `Budget::take_until` waiters), every charge owner MUST **free or shrink its owned payload buffers completely FIRST** (`drop(std::mem::take(&mut buf))`, `clear()` + `shrink_to(0)`, or move out and `drop(...)` before refunding) **strictly BEFORE** calling `budget.release_on(...)` / `Source::give(freed)` (and before dropping any strong `Arc<BudgetInner>`), ensuring live resident payload bytes NEVER exceed `Source::limit` at any instant:
    1. **`Txn` (`version.rs:308-339`, `Clock::forget`, `commit_logged`, `end_unwritten`, `abort`, `Reads::keep`):** captures `budget_shard: usize = clock.budget.current_shard()` and a strong `budget: Arc<BudgetInner> = Arc::clone(&clock.budget.inner)` once at `Clock::begin()`. Every transaction-owned charge (`txn.charged`, `txn.read_bytes`, `txn.redo.charged`, `txn.changed_cap_charged`, `Reads::keep`, `VTree::put`/`remove`, savepoint rollback, `commit_logged`, `end_unwritten`, `abort`, `Clock::forget`) reserves and releases on `txn.budget_shard`. Maintain the exact canonical `Txn` ledger invariant **`txn.charged == txn.redo.charged + txn.changed_cap_charged + sum_{(_, k) in txn.changed} k.capacity()`** — where both `txn.redo.charged == u64::try_from(txn.redo.bytes.capacity())?` and `txn.changed_cap_charged == u64::try_from(txn.changed.capacity().checked_mul(size_of::<(u64, Vec<u8>)>())?)?` are subtotals included inside `txn.charged` (never double-charged alongside inline element sizes and never orphaned outside `txn.charged`). Beside it, `txn.locked_cap_charged == capacity_bytes(txn.locked)` is the lock list's own single-owner charge (like `inline_writes_cap_charged`): grown in `Txn::reserve_lock`, shrunk by savepoint rollback, carried into `TxnScratch::locked_cap_charged` on reuse, contracted when the lock list's learned length (`ewma_locked_len`, sampled from its per-transaction high water `locked_used`) falls below a quarter of its capacity or memory waiters queue, and never part of `txn.read_bytes`. Define one shared free-before-refund teardown helper `Txn::free_buffers_and_refund(&mut self)` invoked by **both** `Clock::forget(&self, txn: &mut Txn)` (taking `&mut Txn`) and `impl Drop for Txn`:
       1. Free every charged owned buffer FIRST: `drop(std::mem::take(&mut self.redo.bytes))` (setting `self.redo.op_count = 0; self.redo.charged = 0;`), `drop(std::mem::take(&mut self.changed))` (setting `self.changed_cap_charged = 0;`), `drop(std::mem::take(&mut self.reads))`, and `drop(std::mem::take(&mut self.locked))` (taking `self.locked_cap_charged` into the refund only after).
       2. Read and zero `let charged = std::mem::take(&mut self.charged); let read_bytes = std::mem::take(&mut self.read_bytes);` (which includes `txn.redo.charged`, `txn.changed_cap_charged`, every `txn.changed` key heap payload capacity, and `txn.read_bytes`).
       3. Only **after** those payload buffers are freed, release them on `self.budget_shard` via `if let Some(refund) = charged.checked_add(read_bytes) { if refund > 0 { self.budget.release_on(self.budget_shard, refund); } } else { if charged > 0 { self.budget.release_on(self.budget_shard, charged); } if read_bytes > 0 { self.budget.release_on(self.budget_shard, read_bytes); } }` — and only then let `impl Drop for Txn` return and drop its strong `Arc<BudgetInner>` last (preventing premature `BudgetInner::drop` if a caller retains an open `Txn` across `Versioned::drop` while guaranteeing zero live `Txn` payload bytes remain resident when `Source::give` runs and strictly `0 B` remain charged after teardown!). Likewise, `Reads::keep` (`version.rs:447-462`, charging `points`/`spans` backing `Vec` capacity separately from element key/bound payloads on growth, matching `RedoBuf`, `txn.changed`, and `Head::older`) drops removed entries via `retain(...)`, shrinks backing `Vec`s (`shrink_to(...)`), and refunds removed entry payloads plus **only** exact measured capacity decreases before calling `budget.release_on(txn.budget_shard, freed)`, and `commit_logged` (`:2050, :2057, :2082`) / `Versioned::kept` (`:2360, :2380`) explicitly `drop(reads)` **before** calling `budget.release_on(txn.budget_shard, read_bytes)`.
    2. **`HeadShard` (`heads`), `Head`, `Older` (exact backing-allocation vs heap-payload accounting), first-reservation strong `VTree::budget` binding, caller-owned `Tree::modify` refunds, eviction, and `VTree::drop` (`version.rs:1081-1171, 1358-1421, 1710-1742, 1812-2015, 2498-2540`):** Account for every container's backing allocation (`heads` `hashbrown::HashMap`, `head.older` `Vec<Older>`, `txn.changed` `Vec<(u64, Vec<u8>)>`) separately from each entry's separately allocated heap payloads (matching `RedoBuf`'s exact backing-capacity model in §16.1, with checked arithmetic everywhere per `CLAUDE.md §1`):
       - **`HeadShard` (`heads`) ownership (`head_shard.budget_shard`, `heads_cap_charged`, exact `hashbrown::HashMap::allocation_size()`):** Replace `VTree`'s `SHARDS` `FxHashMap<Vec<u8>, Head>` (`version.rs:1154`, `1167-1168`, which aliases `std::collections::HashMap` and omits `allocation_size()`) with `struct HeadShard { map: hashbrown::HashMap<Vec<u8>, Head, FxBuildHasher>, budget_shard: Option<usize>, heads_cap_charged: u64 }` behind its `Mutex` (`W4-C3` adds direct `hashbrown` matching `Cargo.lock:1366-1381`'s `0.16.1`/`0.17.1` with `default-features = false, features = ["inline-more"]`, pairing with `rustc_hash::FxBuildHasher` already at `crates/engine/Cargo.toml:164` — zero `unsafe`!). Why `allocation_size()` instead of `capacity()`: in `hashbrown`, `capacity()` returns `items + growth_left`, which drops on tombstone-leaving erasures without freeing memory and jumps back up on tombstone-reusing inserts or in-place rehashes without reallocating (leaking budget permanently under steady-state head churn) while omitting both `1/8` load-factor slack buckets and SwissTable control bytes; `HashMap::allocation_size(&self) -> usize` (`0.16.1 map.rs:2058`, `0.17.1 map.rs:2006`) returns the **exact** heap allocation byte size of `map` — covering **every occupied bucket, every load-factor slack bucket, and every SwissTable control + `Group::WIDTH` tail byte** — and changes **only** on real allocation, reallocation, shrink, or drop, never on erase or in-place rehash! `budget_shard` binds once to `txn.budget_shard` on the first non-zero table allocation of `map` (strictly after `self.budget` is bound per step 2 below, remaining immutable thereafter), and `heads_cap_charged` maintains the hard invariant **`head_shard.heads_cap_charged == u64::try_from(head_shard.map.allocation_size())?`** charged strictly to `head_shard.budget_shard` — **truly zero unfunded bytes**! Four shared pure checked layout helpers (derived directly from `hashbrown 0.16.1`/`0.17.1` with zero picked constants and pinned by unit tests in `W4-C3`) drive both growth and fallible contraction:
         - `head_table_buckets(old_alloc: u64) -> Result<usize>`: returns `0` when `old_alloc == 0`; otherwise `usize::try_from(old_alloc.checked_div(stride).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?` where `stride = u64::try_from(size_of::<(Vec<u8>, Head)>().checked_add(1).ok_or(LimboError::IntegerOverflow)?).map_err(|_| LimboError::IntegerOverflow)?`. Because `align_of::<(Vec<u8>, Head)>() >= 8` on all five 64-bit targets and every non-empty `hashbrown` table has power-of-two `buckets >= 4`, `buckets * size_of::<(Vec<u8>, Head)>()` is always a multiple of `ctrl_align = max(align_of::<T>(), Group::WIDTH)` for **both** SSE2 (`Group::WIDTH = 16`) and NEON/generic 64-bit (`Group::WIDTH = 8`), so `TableLayout::calculate_layout_for` (`0.16.1 raw/mod.rs:218-237`, `0.17.1 raw.rs:216-236`) adds `0` control-table padding (`allocation_size == buckets * stride + Group::WIDTH`, with `Group::WIDTH ∈ {8, 16} < stride`), and integer division `old_alloc / stride` recovers the **exact** power-of-two bucket count with zero mismatch across `0.16.1`/`0.17.1` and SSE2/NEON/generic!
         - `head_bucket_mask_to_capacity(buckets: usize) -> Result<usize>` (`0.16.1 raw/mod.rs:184-193`, `0.17.1 raw.rs:182-191`): for `mask = buckets.checked_sub(1).ok_or(LimboError::IntegerOverflow)?`, returns `mask` when `mask < 8` (`4 -> 3`, `8 -> 7`), else `buckets.checked_div(8).and_then(|q| q.checked_mul(7)).ok_or(LimboError::IntegerOverflow)?`.
         - `head_capacity_to_buckets(cap: usize) -> Option<usize>` (`0.16.1 raw/mod.rs:105-166`, `0.17.1 raw.rs:104-164`; for `size_of::<(Vec<u8>, Head)>() >= 4`, `min_cap == 3` on both `Group::WIDTH = 16` and `8`): `0 => Some(0)`, `1..=3 => Some(4)`, `4..=7 => Some(8)`, `8..=14 => Some(16)`, `cap >= 15 => cap.checked_mul(8)?.checked_div(7)?.checked_next_power_of_two()`.
         - `head_table_alloc_upper_bound(buckets: usize) -> Result<u64>`: checked `TableLayout::calculate_layout_for(buckets)` using max SwissTable SIMD `Group::WIDTH = size_of::<u128>()` (`ctrl_align = align_of::<(Vec<u8>, Head)>().max(size_of::<u128>())`, `align_mask = ctrl_align.checked_sub(1).ok_or(LimboError::IntegerOverflow)?`, `ctrl_offset = size_of::<(Vec<u8>, Head)>().checked_mul(buckets).and_then(|b| b.checked_add(align_mask)).ok_or(LimboError::IntegerOverflow)? & !align_mask`, `total = ctrl_offset.checked_add(buckets).and_then(|n| n.checked_add(size_of::<u128>())).and_then(|n| u64::try_from(n).ok()).ok_or(LimboError::IntegerOverflow)?` — exact on `x86_64` SSE2 and within `+8 B` on `aarch64` NEON / generic 64-bit).
       - **`Head` ownership (`head.shard`):** `Head` stores `shard: usize` (the originating shard of the `Head` entry) and `older_cap_charged: u64`, owning **only** its separately allocated heap fields on `head.shard` — **never** inline `size_of::<(Vec<u8>, Head)>()` (which resides inside `head_shard.map`'s backing table and is already charged in full on `head_shard.budget_shard` via `heads_cap_charged`!): (1) the map entry's separately allocated `owned_key: Vec<u8>` heap buffer (`u64::try_from(owned_key.capacity())?`, allocated with `try_reserve_exact(key.len())` and any allocator rounding surplus charged on `head.shard`, replacing `version.rs:1100`'s `head_entry_bytes`), and (2) `head.older`'s `Vec<Older>` backing array capacity (**`head.older_cap_charged == u64::try_from(head.older.capacity().checked_mul(size_of::<Older>())?)?`**).
       - **`Older` ownership (`older.shard`):** `Older` stores `shard: usize` and `val_charged: u64` (`self.value.as_ref().map_or(Ok(0), |v| u64::try_from(v.capacity()).map_err(|_| LimboError::IntegerOverflow))?`), owning **only** its separately allocated heap `value` payload on `older.shard` — **never** inline `size_of::<Older>()`, which resides inside `head.older`'s backing `Vec` and is already charged on `head.shard`.
       - **`VTree::take` (`version.rs:1382-1418`, defining `noted` and `txn.changed` / `heads` capacity growth):** Define **`noted`** explicitly as the pushed row-note key's heap payload bytes (`u64::try_from(key.len()).map_err(|_| LimboError::IntegerOverflow)?`, allocating the pushed `noted_key: Vec<u8>` via `try_reserve_exact(key.len())` and charging any allocator rounding surplus so each pushed key holds `u64::try_from(noted_key.capacity())?` inside `txn.charged` — **NOT** including inline `size_of::<(u64, Vec<u8>)>()`, replacing `version.rs:1374`'s combined `size_of::<(u64, Vec<u8>)>() + key.len()`). Whenever `VTree::take` will push `(self.id, noted_key)` onto `txn.changed` (both new-`Head` and existing-`Head` `Writer::Committed` paths), run the **`txn.changed` backing-`Vec` capacity growth step** on `txn.budget_shard`: if `txn.changed.len() < txn.changed.capacity()`, `changed_cap_delta = 0`; if `txn.changed.len() == txn.changed.capacity()`, compute Cormen §17.4 doubling target `let old_changed_cap = txn.changed.capacity(); let target_cap = old_changed_cap.checked_add(1).ok_or(LimboError::IntegerOverflow)?.max(old_changed_cap.saturating_mul(2));`, compute checked `preferred_bytes = target_cap.checked_sub(old_changed_cap).and_then(|d| d.checked_mul(size_of::<(u64, Vec<u8>)>())).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?` and `exact_bytes = u64::try_from(size_of::<(u64, Vec<u8>)>()).map_err(|_| LimboError::IntegerOverflow)?`, reserve `preferred_bytes` on `txn.budget_shard` (falling back to `exact_bytes` on `MemoryBudget`), grow `txn.changed` via `try_reserve_exact`, reconcile any allocator rounding surplus on `txn.budget_shard` (shrinking back to `old_changed_cap` before refunding if refused), and add the exact realized delta `txn.changed.capacity().checked_sub(old_changed_cap).and_then(|d| d.checked_mul(size_of::<(u64, Vec<u8>)>())).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?` via `checked_add` to **both** `txn.changed_cap_charged` and `txn.charged`, alongside reserving `noted` (`key.len()` + any `noted_key` rounding surplus) on `txn.budget_shard` and adding `u64::try_from(noted_key.capacity())?` via `checked_add` to `txn.charged`:
         - *Creating a new `Head` (`heads.map.get_mut(key)` is `None`):* Execute the `self.budget` bind/foreign-budget check in **steps 1–2 below FIRST** (checking any already-bound `self.budget`, reserving the checked sum of `owned_key` heap + `size_of::<Older>()` + `val_len` + `noted` on `txn.budget_shard`, and confirming `self.budget.get_or_init(|| Arc::clone(&clock.budget.inner))` matches `clock.budget.inner` — releasing that initial reservation and returning `Err(LimboError::InvalidArgument(...))` with `heads` completely untouched on mismatch!). Only **after** `self.budget` is confirmed bound to `clock.budget.inner`: allocate `owned_key`, initial 1-slot `head.older`, `older.value`, and `noted_key` via `try_reserve_exact` (reconciling any allocator rounding surplus on `txn.budget_shard`, `head.shard = older.shard = txn.budget_shard`), and run the `txn.changed` backing-`Vec` growth step above (on any `MemoryBudget`/`OutOfMemory` refusal, drop freshly allocated local buffers and shrink any freshly grown `txn.changed` BEFORE refunding realized `txn.budget_shard` reservations, leaving `heads` untouched). Next, compute `let map_shard = heads.budget_shard.unwrap_or(txn.budget_shard);` (binding `heads.budget_shard` only once `heads.map` holds a non-zero allocation below). If `heads.map.len() < heads.map.capacity()` (`growth_left >= 1`), `heads.map.insert` will neither allocate nor rehash (`0` budget call). Otherwise (`heads.map.len() == heads.map.capacity()`, `growth_left == 0`), read `let old_alloc = heads.heads_cap_charged;` (which equals `u64::try_from(heads.map.allocation_size())?` by invariant) and **pre-reserve a strict zero-overshoot upper bound on `map_shard` BEFORE calling `heads.map.try_reserve(1)`**:
           - When `old_alloc == 0`: compute `pre_reserve = head_table_alloc_upper_bound(4)?` (`capacity_to_buckets(1) == 4`, exact on `x86_64` SSE2 and within `+8 B` on `aarch64` NEON / generic 64-bit, zero picked constants).
           - When `old_alloc > 0`: derive exact `buckets = head_table_buckets(old_alloc)?` and `full_cap = head_bucket_mask_to_capacity(buckets)?`, and branch on `hashbrown`'s exact in-place rehash condition (`0.16.1 raw/mod.rs:2798-2814`, `0.17.1 raw.rs:2755-2772`):
             - **In-place tombstone rehash (`heads.map.len().checked_add(1).ok_or(LimboError::IntegerOverflow)? <= full_cap.checked_div(2).ok_or(LimboError::IntegerOverflow)?`):** set **`pre_reserve = 0`** (`try_reserve(1)` invokes `rehash_in_place` allocating **`0 B`** with no new backing table, so a tombstone-saturated shard NEVER falsely refuses a new-key write that fits — even when free budget equals the table size or `0 B`!).
             - **Table doubling (`heads.map.len().checked_add(1).ok_or(LimboError::IntegerOverflow)? > full_cap.checked_div(2).ok_or(LimboError::IntegerOverflow)?`):** set `pre_reserve = old_alloc.checked_mul(2).ok_or(LimboError::OutOfMemory)?` (`try_reserve(1)` doubles buckets to `new_alloc = 2 * old_alloc - Group::WIDTH < 2 * old_alloc` while `old_alloc` stays live inside `resize_inner`, so total reserved `budgeted = old_alloc.checked_add(pre_reserve).ok_or(LimboError::IntegerOverflow)? == 3 * old_alloc > old_alloc + new_alloc` strictly bounds peak live memory even inside `GlobalAlloc::alloc`!).
           - When `pre_reserve > 0`, request `clock.budget.reserve_on(map_shard, "a row's version", pre_reserve)?` BEFORE calling `heads.map.try_reserve(1)` (when `pre_reserve == 0`, skip `reserve_on` cleanly — `0 B` needed!). On `MemoryBudget` refusal, `heads.map` and `heads.budget_shard` stay untouched; drop local buffers and shrink any freshly grown `txn.changed` BEFORE refunding realized `txn.budget_shard` reservations, and return `Err(...)`.
           - Call `heads.map.try_reserve(1)`: on `Err(_)` (`TryReserveError`), `heads.map` is unchanged (`allocation_size() == old_alloc`), if `pre_reserve > 0` immediately call `clock.budget.release_on(map_shard, pre_reserve)`, drop local buffers and shrink any freshly grown `txn.changed` BEFORE refunding realized `txn.budget_shard` reservations, and return `Err(LimboError::OutOfMemory)`.
           - On `Ok(())`, measure exact `new_alloc = u64::try_from(heads.map.allocation_size()).map_err(|_| LimboError::IntegerOverflow)?` (after `hashbrown` has already freed any superseded old table!), compute `budgeted = old_alloc.checked_add(pre_reserve).ok_or(LimboError::IntegerOverflow)?`, and compute `excess = budgeted.checked_sub(new_alloc).ok_or_else(|| LimboError::InternalError("versioned storage: head map allocation exceeded pre-reserved bound".into()))?` — failing loudly on any unexpected layout overshoot rather than carrying a dead speculative fallback branch (`CLAUDE.md §13`, `yagni`; a compile-time/unit test in `W4-C3` pins `head_table_buckets`, `head_bucket_mask_to_capacity`, `head_capacity_to_buckets`, `head_table_alloc_upper_bound`, `new_alloc <= budgeted` across initial allocation, in-place rehash, and doubling, and `new_alloc <= shrink_temp` across fallible contraction directly against the locked `hashbrown` version in `Cargo.lock`!). Set `heads.heads_cap_charged = new_alloc;`, bind `if new_alloc > 0 { let _ = heads.budget_shard.get_or_insert(map_shard); }`, and if `excess > 0` immediately call `clock.budget.release_on(map_shard, excess)` (on an in-place rehash, `pre_reserve == 0` and `new_alloc == old_alloc`, so `excess == 0` -> **0 B** reserved, **0 B** released, **0 B** net change; on doubling, `excess == old_alloc + Group::WIDTH` is refunded -> exact `new_alloc - old_alloc` net charge; on `old_alloc == 0`, `excess` is `0` B on `x86_64` SSE2 or `8` B on `aarch64` NEON/generic -> exact `new_alloc` charge!).
           - After the `heads.map` check completes (whether `growth_left >= 1` skipped reservation or `try_reserve(1)` reconciled above), execute the now-infallible `heads.map.insert(owned_key, head)` and `txn.changed.push((self.id, noted_key))`, and record `head.older_cap_charged`, `older.val_charged`, `txn.changed_cap_charged`, and `txn.charged`.
         - *Inserting into an existing `Head` (`heads.map.get_mut(key)` is `Some(head)` with `Writer::Committed`):* After confirming `self.budget` matches `clock.budget.inner` per step 1 below, `heads.map` does not grow (`0` map allocation change). If `head.older.len() < head.older.capacity()`, `head.older` slot capacity is already charged on `head.shard` (`older_cap_delta = 0`); if `head.older.len() == head.older.capacity()`, compute Cormen §17.4 doubling target `let old_cap = head.older.capacity(); let target_cap = old_cap.checked_add(1).ok_or(LimboError::IntegerOverflow)?.max(old_cap.saturating_mul(2));`, compute checked `preferred_bytes = target_cap.checked_sub(old_cap).and_then(|d| d.checked_mul(size_of::<Older>())).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?` and `exact_bytes = u64::try_from(size_of::<Older>()).map_err(|_| LimboError::IntegerOverflow)?`, reserve `preferred_bytes` on `head.shard` (falling back to `exact_bytes` on `MemoryBudget`), grow `head.older` via `try_reserve_exact`, reconcile any allocator rounding surplus on `head.shard`, and update `head.older_cap_charged = head.older.capacity().checked_mul(size_of::<Older>()).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`. Reserve `val_len` plus the `txn.changed` growth step and `noted` (`key.len()`) on `txn.budget_shard` (rolling back `head.older` shrink + refund cleanly if any later reserve fails!), allocate `older.value` and `noted_key` via `try_reserve_exact`, reconcile rounding surpluses, insert `Older` into `head.older`, push `(self.id, noted_key)` onto `txn.changed`, and update `older.val_charged`, `txn.changed_cap_charged`, and `txn.charged`.
       - *Caller-owned free-before-refund in `VTree::restore` (`version.rs:1710-1742`, leak-free on BOTH `Ok` AND `Err`):* Do **not** return detached charges solely through `Tree::modify`'s `Ok(...)` value (a subsequent leaf/parent split inside `Tree::modify` at `blink.rs:268, 275, 281, 290` can return `Err(LimboError::DatabaseFull)` after `prior` was removed and `Change::Put(v, ...)` was dropped, stranding the detached charges for the lifetime of the budget!). Instead, `VTree::restore` holds a caller-owned fixed-size refund accumulator `let mut refunds: [Option<(usize, u64)>; 3] = [None; 3];` across `let res = self.tree.modify(pool, d, key, |cell| { ... });` (`f: impl FnOnce` runs at most once):
         - Inside the closure: remove `let prior = head.older.remove(0);` and record slot 0 `Some((prior.shard, prior.val_charged))` when `prior.val_charged > 0` (`prior.value` moves into `Change::Put(v, ...)` and is freed when `Change` drops inside `Tree::modify` on either `Ok` or `Err`).
           - *When `head.older.is_empty() && prior.written == 0` (removing the `Head`):* record `let old_alloc = heads.heads_cap_charged;` (which equals `u64::try_from(heads.map.allocation_size())?` both before and after `remove_entry` because `hashbrown` removal never frees the table), remove `(owned_key, gone) = heads.map.remove_entry(key)`, compute checked `entry_freed = u64::try_from(owned_key.capacity()).map_err(|_| LimboError::IntegerOverflow)?.checked_add(gone.older_cap_charged).ok_or(LimboError::IntegerOverflow)?`, record slot 1 `Some((gone.shard, entry_freed))` (key heap bytes + `gone.older_cap_charged` only — **never** `size_of::<(Vec<u8>, Head)>()`!), explicitly `drop(gone); drop(owned_key);` inside the closure, and then apply the **shared fallible `heads.map` contraction contract** (calling **zero** infallible `hashbrown::HashMap::shrink_to`, which calls `resize(..., Fallibility::Infallible)` at `0.16.1 raw/mod.rs:940` / `0.17.1 raw.rs:897` and aborts the process on allocator OOM, violating `CLAUDE.md §1`!) when `let Some(map_shard) = heads.budget_shard` and `old_alloc > 0`:
             - **Empty map (`heads.map.is_empty()`):** swap out the empty table with **0 B** temporary reservation via `let old_map = std::mem::replace(&mut heads.map, HashMap::with_hasher(FxBuildHasher));`, explicitly **`drop(old_map);` FIRST** (freeing 100% of `old_alloc` bytes before any budget refund — preserving free-before-refund and succeeding even at `0 B` free budget!), set `heads.heads_cap_charged = 0`, and record slot 2 `Some((map_shard, old_alloc))`.
             - **Non-empty fallible contraction with SwissTable-aware Cormen §17.4 hysteresis (`!heads.map.is_empty()`):** derive exact `buckets = head_table_buckets(old_alloc)?` and `len = heads.map.len()`, compute checked `target_cap = len.checked_mul(4)` and `target_buckets = target_cap.and_then(head_capacity_to_buckets)`, and contract **only** when `target_buckets.is_some_and(|tb| tb < buckets)`. *Why `head_capacity_to_buckets(len * 4) < buckets` + `try_reserve(len * 4)` eliminates both no-op shrinks and 7/16 grow/shrink ping-pong:* under steady-state churn, tombstones cause `hashbrown` to double a `B`-bucket table whenever `len + 1 > full_cap(B) / 2 = (7 / 16) * B` (`0.16.1 raw/mod.rs:2798-2815`, `0.17.1 raw.rs:2755-2774`); contracting at `len * 4 < B` (`1 / 4 * B`) or at `head_capacity_to_buckets(len * 2) < B` (`len <= 7 / 32 * B = full_cap(B / 2) / 2`) collides directly with the halved table's `7 / 16` tombstone-doubling point (ping-ponging `2048 <-> 4096` every ~10–20 rounds on `1,000` steady / `300` churned heads, and wasting no-op shrink attempts whenever `head_capacity_to_buckets(len * 2) == B`). Contracting at Cormen §17.4's quarter of `hashbrown`'s actual `7 / 16` regrow point (`head_capacity_to_buckets(len * 4) < buckets`, i.e., `len <= 7 / 64 * B`) and rebuilding with `target_cap = len * 4` (`target_buckets <= B / 2`) guarantees strictly `target_buckets < buckets` (**0** no-op shrink attempts) and places `len` at `<= 1 / 2` of the rebuilt table's `7 / 16` tombstone-doubling threshold (a full `2×` upward and `2×` downward live-head hysteresis margin -> **0** grow/shrink ping-pong cycles at steady head counts while still halving cleanly down to `0 B` on drain!). When `tb < buckets`: (1) compute exact upper bound `shrink_temp = head_table_alloc_upper_bound(tb)?` and request `clock.budget.reserve_on(map_shard, "a head map shrink", shrink_temp)` (obeying `version.rs:40-43`'s `head shard -> budget` order; if refused under a tight budget, skip contraction cleanly with zero overshoot and keep `heads.heads_cap_charged == old_alloc` intact!); (2) on `Ok(_)`, allocate `let mut new_map = HashMap::with_hasher(FxBuildHasher);` and call fallible **`new_map.try_reserve(target_cap)`** — on `Err(_)` (`TryReserveError` / allocator OOM), explicitly `drop(new_map);`, keep existing `heads.map` and `heads.heads_cap_charged == old_alloc` completely intact without aborting (`CLAUDE.md §1`), and record slot 2 `Some((map_shard, shrink_temp))` to refund `shrink_temp` after unlocking; (3) on `Ok(())`, measure `new_alloc = u64::try_from(new_map.allocation_size()).map_err(|_| LimboError::IntegerOverflow)?`, validate `new_alloc <= shrink_temp` via `shrink_temp.checked_sub(new_alloc)` (if violated, `drop(new_map);`, record slot 2 `Some((map_shard, shrink_temp))`, and return `Err(LimboError::InternalError("versioned storage: head map shrink exceeded pre-reserved bound".into()))`), move all entries via `for (k, v) in heads.map.drain() { new_map.insert(k, v); }` (allocating `0 B` since `new_map.capacity() >= target_cap >= len` with zero tombstones), swap `let old_map = std::mem::replace(&mut heads.map, new_map);`, explicitly **`drop(old_map);` FIRST** (freeing `old_alloc` bytes BEFORE any budget refund — preserving free-before-refund!), set `heads.heads_cap_charged = new_alloc`, compute checked `refund = old_alloc.checked_add(shrink_temp).and_then(|b| b.checked_sub(new_alloc)).ok_or(LimboError::IntegerOverflow)?`, and record slot 2 `Some((map_shard, refund))` (so removing 1 of 4 heads in an 8-bucket table does not shrink and refunds `0` table bytes!).
           - *Otherwise (`head` remains, i.e., `!head.older.is_empty() || prior.written != 0`):* record `old_cap = head.older.capacity()`, contract `head.older` via Cormen §17.4 quarter-contraction when `head.older.len().checked_mul(4).is_some_and(|q| q < old_cap)` (`head.older.shrink_to(head.older.len().saturating_mul(2))`), measure post-contraction `new_cap = head.older.capacity()`, set `head.older_cap_charged = new_cap.checked_mul(size_of::<Older>()).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`, compute `cap_freed = old_cap.checked_sub(new_cap).and_then(|d| d.checked_mul(size_of::<Older>())).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`, and record slot 1 `Some((head.shard, cap_freed))` **only** when `cap_freed > 0`.
         - After `self.tree.modify(...)` returns — **unconditionally on EITHER `Ok` OR `Err`**, strictly after `Tree::modify` has dropped `Change::Put` (freeing `prior.value`), dropped `gone`/`owned_key`, dropped any superseded `old_map` / contracted `head.older`, and released both the head-shard mutex and the leaf latch: settle every recorded `(shard, bytes)` in `refunds[0..3]` once via `clock.budget.release_on(shard, bytes)`, then propagate `res` verbatim!
       - *Exact backing-allocation-preserving free-before-refund in `Versioned::collect` (`version.rs:2498-2540`):*
         - `head.prune` (`:2499`) records `old_cap = head.older.capacity()`, records `(older.shard, older.val_charged)` (**only** each pruned entry's separately owned `value` payload — **never** `size_of::<Older>()`) and explicitly drops every pruned `Older` (freeing `older.value`), contracts `head.older` via Cormen §17.4 quarter-contraction when `head.older.len().checked_mul(4).is_some_and(|q| q < old_cap)` (`head.older.shrink_to(head.older.len().saturating_mul(2))`), measures post-contraction `new_cap = head.older.capacity()`, updates `head.older_cap_charged = new_cap.checked_mul(size_of::<Older>()).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`, and computes `cap_freed = old_cap.checked_sub(new_cap).and_then(|d| d.checked_mul(size_of::<Older>())).and_then(|b| u64::try_from(b).ok()).ok_or(LimboError::IntegerOverflow)?`. It refunds each dropped `(older.shard, older.val_charged)` and `(head.shard, cap_freed)` **ONLY for the measured capacity decrease `cap_freed > 0`** strictly **after** dropping pruned values, contracting `head.older`, and dropping the head-shard mutex (tallying per-budget-shard freed totals across the head shard, with a direct post-drop/post-shrink OOM fallback). Pruning 4 entries down to 3 retains `capacity == 4`, measures `cap_freed == 0`, refunds **0** inline slot storage (only any dropped `value` payload), and leaves **zero** unfunded allocated slots!
         - Removing a ripe `Head` (`heads.map.remove_entry(&key)` inside `t.tree.modify` at `:2506-2526`, whose `gone.older` may contain versions written across multiple shards) holds its refund accumulator in the **caller** across `let res = t.tree.modify(...)` (identical caller-owned settlement on **either `Ok` or `Err`** after `t.tree.modify` releases the leaf latch and head-shard mutex): inside the closure it records `(gone.shard, u64::try_from(owned_key.capacity()).map_err(|_| LimboError::IntegerOverflow)?.checked_add(gone.older_cap_charged).ok_or(LimboError::IntegerOverflow)?)` (key heap bytes + `gone.older_cap_charged` only — **never** `size_of::<(Vec<u8>, Head)>()`!) and each `(older.shard, older.val_charged)`, and explicitly drops every `older`, `gone`, and `owned_key` (freeing all row values, `gone.older`'s backing `Vec`, and key buffers); after `t.tree.modify` returns (whether `Ok` or `Err`), the caller settles every recorded `(shard, bytes)` once via `budget.release_on(...)` and propagates `res`. In the post-removal `heads` contraction loop (`version.rs:2534-2540`), for each head shard lock `heads`, apply the exact same **shared fallible `heads.map` contraction contract** as `VTree::restore` above (empty-map `HashMap::with_hasher(FxBuildHasher)` swap + `drop(old_map)` with `0 B` temp reserve when `heads.map.is_empty() && old_alloc > 0`; or `head_capacity_to_buckets(len * 4) < buckets` -> `shrink_temp = head_table_alloc_upper_bound(target_buckets)` + `reserve_on` + fallible `new_map.try_reserve(len * 4)` + `drain()`/`insert()` + swap + `drop(old_map)` FIRST, refunding `shrink_temp` cleanly without aborting if `try_reserve` returns `Err`), copy `map_shard = heads.budget_shard` and the computed `refund`, **unlock the head shard**, and call `budget.release_on(map_shard, refund)` **only** when `refund > 0` (after `old_map` or failed `new_map` has already been dropped!). Thus removing 1 of 4 heads (`4 -> 3`) in an 8-bucket table (`head_capacity_to_buckets(3 * 4) == 16 >= 8`) refunds **`0`** table bytes, steady-state churn across tombstones and in-place rehashes drifts by **`0 B`** with **`0`** grow/shrink ping-pong cycles and **`0`** no-op shrink attempts — leaving **truly zero unfunded bytes** (every occupied bucket, load-factor slack bucket, and SwissTable control/group-tail byte is charged), zero infallible `shrink_to` aborts, zero cross-shard underflow, zero leak on multi-writer rows or split errors, and zero live payload overshoot!
       - **First-reservation strong `Arc<BudgetInner>` binding on `VTree` (closing `rebound-handle`, `retained-handle`, AND `DROP TABLE` leaks with zero `Arc::get_mut` and zero `Arc` cycle):** `VTree` (`version.rs:1151-1155`) stores **`budget: crate::sync::OnceLock<Arc<BudgetInner>>`**, initialized empty (`OnceLock::new()`) inside `VTree::new` (`:1163`, preserving `VTree::new`'s exact signature and requiring **zero** `Arc::get_mut` in `Versioned::with_budget` at `:1836-1839`). Inside `VTree::take` (`:1358-1421`):
         1. Before reserving or touching `heads`, check `if let Some(bound) = self.budget.get() { if !Arc::ptr_eq(bound, &clock.budget.inner) { return Err(LimboError::InvalidArgument("versioned storage: tree bound to a different budget".into())); } }`.
         2. Reserve the initial `txn.budget_shard` bytes (the checked sum of `owned_key` heap + `size_of::<Older>()` + `val_len` + `noted` on the new-`Head` path) and bind `let bound = self.budget.get_or_init(|| Arc::clone(&clock.budget.inner));` **before** binding `heads.budget_shard` or mutating `heads.map` or `txn.changed` — if a concurrent first-write race bound a different `BudgetInner` (`!Arc::ptr_eq(bound, &clock.budget.inner)`), immediately release those just-reserved bytes back to `clock.budget` on `txn.budget_shard` and return `Err(LimboError::InvalidArgument(...))` with `heads` untouched.
         3. Only **after** `self.budget` is confirmed bound to `clock.budget.inner`, allocate local buffers, run the `txn.changed` growth step, execute the `heads.map` pre-reserve + `try_reserve(1)` + `allocation_size()` reconciliation (binding `heads.budget_shard` on the first non-zero allocation of `heads.map`), and commit the infallible mutations above (dropping local buffers and shrinking any freshly grown container BEFORE refunding realized reservations on any `MemoryBudget`/`OutOfMemory` refusal).
         - *Why `rebound-handle` is closed by construction:* `Versioned::with_budget(mut self, bytes)` (`version.rs:1834-1839`) is valid before any transaction begins, even after a caller already called `Versioned::tree(0)` (`version.rs:2010`, raising `Arc::strong_count` to `> 1`). Because `VTree::budget` stays unbound (`None`) until the first `VTree::take` reservation, **every** existing `Arc<VTree>` handle automatically binds to the replacement `BudgetInner` on its first write and returns 100% of its charges cleanly on final drop — never missing handles with strong count `> 1`!
         - *Why `retained-handle` is closed by construction (zero `Arc` cycle):* Because `VTree::budget` holds a **strong `Arc<BudgetInner>`** (and `BudgetInner` holds zero `Arc<VTree>` or `Arc<Txn>`, while the cross-use reclaim registry retains only `Weak<BudgetInner>` independently), dropping `Versioned` while a caller retains an owned `Arc<VTree>` (`version.rs:2010`) **cannot** run `BudgetInner::drop` or return the retained tree's live row-history bytes to `Source`! `Budget::drop` calls `self.inner.reclaim_idle()` to return any idle shard slack immediately while keeping 100% of the retained tree's live `held` bytes charged in `Source` (refusing peers that would exceed `Source::limit`).
         - *Race-free, free-before-refund `Versioned::drop_tree` and `VTree::drop` cleanup:* `Versioned::drop_tree` (`:1966-1976`) moves `let dropped = slot.take();` out of `self.trees.write()`, bumps `catalog_epoch`, drops the `self.trees.write()` guard, and drops `dropped` strictly **outside** `self.trees.write()` (zero lock-order inversion). In `impl Drop for VTree`, when the last `Arc<VTree>` drops (immediately in `drop_tree`, later when an external retained `Arc<VTree>` or in-flight reader drops, or during `Versioned::drop`), `VTree::drop` reads `if let Some(budget_inner) = self.budget.get()`: for each head shard in `&mut self.heads`, it swaps out `(drained_map, map_shard, map_cap_charged)` (`let mut hs = shard.lock(); (std::mem::take(&mut hs.map), hs.budget_shard, std::mem::take(&mut hs.heads_cap_charged))`, releasing the head-shard mutex first), tallies per-originating-shard freed bytes using strictly checked arithmetic (`(map_shard, map_cap_charged)` when `map_cap_charged > 0`; per entry, `if let Ok(key_cap) = u64::try_from(owned_key.capacity())` — guaranteed `Ok` by `VTree::take`'s insertion check and all five 64-bit targets, never synthesizing `u64::MAX` on error — accumulating `key_cap` and `head.older_cap_charged` on `head.shard` via `checked_add`, plus each `(older.shard, older.val_charged)` via `checked_add`, where total live bytes on any shard `s` are bounded by `shard[s].held <= u64::MAX`) while **dropping every `Older` (freeing `older.value`), every `Head` (freeing `head.older`'s backing `Vec`), every `owned_key`, and the entire `hashbrown::HashMap` backing table (`drained_map`) completely BEFORE calling `budget_inner.release_on(s, total)`** for each nonzero shard `s` (or, on an extreme-OOM fallback if allocating the `S`-element tally fails, explicitly running `drop(older)` before `budget_inner.release_on(older.shard, older.val_charged)`, recording `let key_cap = u64::try_from(owned_key.capacity()).ok();` before running `drop(head); drop(owned_key);` and then releasing `key_cap` (when `Some(kc)` with `kc > 0`) and `head_older_cap_charged` (`> 0`) on `head_shard` separately via `budget_inner.release_on` without `saturating_add`, and finally `drop(drained_map);` **before** `if let (Some(ms), true) = (map_shard, map_cap_charged > 0) { budget_inner.release_on(ms, map_cap_charged); }`) — contracting empty shards to `credit = 0` and returning 100% of remaining `heads_cap_charged` (`== drained_map.allocation_size()`) and dropped-tree charges to their originating shards and `Source` (`0 B` live, `0 B` leaked even after 200+ churn rounds!) **strictly after all tree payload and table memory is freed** and before `VTree::budget`'s `Arc<BudgetInner>` drops! Concurrent `Versioned::collect` vs `drop_tree` releases each `Head`/`Older`/`heads_cap_charged` byte strictly once (any entry or shrunk allocation removed by `collect` is already gone before `VTree::drop` runs on the last `Arc<VTree>`), and `BudgetInner::drop` runs strictly once the last strong `Arc<BudgetInner>` exits (`confirmed_taken.swap(0, Ordering::AcqRel)`), guaranteeing zero double-`source.give` and zero leak.
    3. **`Committed` and `Versioned::drop` (`version.rs:1761, 2065, 2335, 2344-2391`):** `Versioned::kept` reserves `writes` on `txn.budget_shard` (and explicitly `drop(reads)` before releasing `read_bytes` on `txn.budget_shard` when unused or on error), storing a single `charge: Charge { shard: txn.budget_shard, bytes: writes.checked_add(read_bytes).ok_or(LimboError::IntegerOverflow)? }` on `Committed`. When pruned in `let_go` (`:2334-2336`) or on `log` failure (`:2063-2067`), copy `let charge = c.charge;`, explicitly **`drop(c);`** (freeing `c.writes` and `c.reads`) **strictly BEFORE** calling `budget.release(charge)` — zero shard mismatch even if `Txn` crosses threads and zero refund-before-free! In `impl Drop for Versioned`, drain `self.recent` (`let drained = std::mem::take(&mut *self.recent.lock());`), drop every `Committed` and `drained`'s `VecDeque` backing **before** releasing each `c.charge` on `self.clock.budget`, and also drain `self.trees` outside `self.trees.write()` (`let trees = std::mem::take(&mut *self.trees.write()); drop(trees);`) so every unretained `Arc<VTree>` frees its row buffers and returns its charges before `Budget::drop` runs (and dropping `Versioned` while a retained `Arc<VTree>` keeps `BudgetInner` alive never strands already-freed `Committed` charges!).
    4. **LZ4 scratch guard (`Lz4ScratchGuard`, §16.1, `W4-C2b`):** owns `out: Vec<u8>` directly alongside `charge: Charge` and a strong `Arc<BudgetInner>` so `out` cannot outlive the guard, and `impl Drop for Lz4ScratchGuard` explicitly frees `drop(std::mem::take(&mut self.out))` **strictly BEFORE** calling `self.budget.release_on(self.charge.shard, self.charge.bytes)`.
- **Hard algebraic invariants (zero overshoot, confirmed-only `taken()`, free-before-refund physical cap, AND exact zero-live conservation at EVERY atomic instruction):**
  1. *Per shard:* `0 <= shard[s].held <= shard[s].credit` holds unconditionally outside a shard lock.
  2. *Exact global conservation:* `live resident payload bytes <= sum_s shard[s].held == exact live held bytes` holds across arbitrary same-thread and cross-thread allocations, shrinks, releases, `VTree` drops, `Txn` drops, `Lz4ScratchGuard` drops, and `Versioned` drops (including while external callers retain owned `Arc<VTree>` handles).
  3. *Strict reserve-before-allocate and free-before-refund LIFO ordering (zero speculative `taken()` visibility and zero transient `2 × cap` spike):*
     - **Acquire order (reserve-before-allocate):** (`Local`: CAS `reserved += bytes <= limit`) or (`Shared`: `source.take(what, bytes)?` **first**, then `confirmed_taken.fetch_add(bytes, Ordering::AcqRel)` **only after `Ok(())`**) -> under shard lock `s.credit += acquired; s.held += asked;` -> allocate owned payload buffer.
     - **Return order (free-before-refund):** **free/shrink owned payload buffers completely FIRST** (`drop(std::mem::take(&mut buf))` or `truncate` + `shrink_to` measuring realized post-shrink capacity) -> under shard lock `s.held -= n; s.credit -= freed;` -> unlock shard -> (`Local`: `reserved.fetch_sub(freed, Ordering::AcqRel)`) or (`Shared`: `confirmed_taken.fetch_sub(freed, Ordering::AcqRel)` **first**, then `source.give(freed)` **second**).
     - **Resulting instant-by-instant bounds:**
       - `Backing::Local`: `live resident payload bytes <= sum_s shard[s].held <= sum_s shard[s].credit <= reserved <= self.limit` and `Budget::taken() == 0` at every instant.
       - `Backing::Shared`: `live resident payload bytes <= sum_s shard[s].held <= sum_s shard[s].credit <= confirmed_taken == Budget::taken() <= source.held() <= Source::limit` at **every single instant** — including mid-acquire before `source.take` returns (a refused doubling like `6 -> 12` against a `10`-byte source NEVER modifies `confirmed_taken`, so `Budget::taken()` stays `6 <= 10` throughout) AND synchronously inside `source.give(freed)` when a concurrent peer or newly woken waiter immediately takes and allocates `freed` bytes (because the releasing owner's payload buffer was ALREADY freed before `release_on` / `source.give` ran, live resident payload bytes NEVER spike above `Source::limit`!).
  4. *Observability and race-free Drop (`version.rs:227-234, 291-297`):* `Budget::taken()` returns `0` (`Local`) or `confirmed_taken.load(Ordering::Acquire)` (`Shared`); `Budget::held()` (cold path: refusal diagnostics, metrics, tests) locks `shard[0..S]` in canonical ascending order and returns the exact linearizable `sum_s shard[s].held`. On `Drop`, `Budget::drop` immediately calls `self.inner.reclaim_idle()` (returning idle shard slack to `backing` while preserving every live byte owned by any still-alive retained `Arc<VTree>` or `Txn`), and drops `self.inner: Arc<BudgetInner>`. `BudgetInner::drop` runs **only** once the last strong `Arc<BudgetInner>` (across `Budget`, all bound `VTree`s, all live `Txn`s, and any already-upgraded in-flight `reclaim_idle_credits()` invocation) has exited — returning `confirmed_taken.swap(0, Ordering::AcqRel)` to `source.give(...)` strictly once and then dropping `reclaim_guard` to unregister the dead `Weak<BudgetInner>` from the global reclaim registry, eliminating any drop-vs-reclaim, drop-vs-`VTree::drop`, or premature-return-while-retained race by construction (`T-NS.2.10`, `T-G8.2.1`).
- **Typed `Source` error propagation, Cormen §17.4 grow/shrink, and unified monotonic `try_commit_on_shard` (`no-hidden-flow-control`, `no-bolt-ons`, zero picked constants):**
  - **Initial grant:** When a shard has `credit == 0, held == 0` and receives its first request for `asked` bytes, its initial grant is seeded directly by `asked` (zero picked initial chunk constant).
  - **Typed global helpers (strictly off-lock, NEVER returning `bool`):**
    - `try_acquire_global(what: &'static str, bytes: u64) -> Result<()>`:
      - On `Backing::Local { limit, reserved }`: CAS-add `bytes` to `reserved` iff `old.checked_add(bytes).is_some_and(|after| after <= limit)`, else return `Err(LimboError::MemoryBudget(Box::new(BudgetFull { what, asked: bytes, held: self.held(), limit })))`.
      - On `Backing::Shared { source, confirmed_taken }`: call `source.take(what, bytes)?` directly (preserving `source`'s exact `LimboError::MemoryBudget(BudgetFull { limit: source_limit, .. })` OR any non-capacity error such as `LimboError::InternalError` / `InvalidArgument` verbatim without touching `confirmed_taken`!); on `Ok(())`, execute `confirmed_taken.fetch_add(bytes, Ordering::AcqRel)` and return `Ok(())`.
    - `try_acquire_with_fallback(what: &'static str, preferred: u64, exact: u64) -> Result<u64>` (requires `preferred >= exact > 0`):
      - Call `try_acquire_global(what, preferred)`: on `Ok(())` return `Ok(preferred)`; on `Err(LimboError::MemoryBudget(_))` when `preferred > exact`, fall back to `try_acquire_global(what, exact).map(|()| exact)`; on any non-`MemoryBudget` `Err(e)` (e.g., `InternalError`) or when `preferred == exact`, return `Err(e)` **immediately without fallback or reclaim**.
    - `return_global(bytes: u64)`: if `bytes == 0`, return; on `Backing::Shared`, execute `confirmed_taken.fetch_sub(bytes, Ordering::AcqRel)` then `source.give(bytes)`; on `Backing::Local`, execute `reserved.fetch_sub(bytes, Ordering::AcqRel)`.
  - **Fast path (`asked == 0` or `s.held.checked_add(asked).is_some_and(|after| after <= s.credit)`):** Short-circuit `asked == 0` -> `Ok(0)` immediately; otherwise increment `s.held = after` locally under `shards[shard_idx].lock()` — zero global atomics, zero `Source::take` calls.
  - **Re-verified refill path (`asked > s.credit - s.held >= 0`, so `1 <= need <= asked`, closing concurrent-reclaim overshoot, Pass-2 false refusals, late releases, partial-top-up false refusals, AND parked-waiter refill hoarding in ONE unified loop):** Under shard lock compute checked `local_slack = s.credit.checked_sub(s.held).ok_or_else(|| LimboError::InternalError("versioned storage: budget shard credit underflow".into()))?` and `need = asked.checked_sub(local_slack).ok_or(LimboError::IntegerOverflow)?` (`1 <= need <= asked`); when `Backing::Shared` AND `memory::waiting_count() > 0` (`Ordering::SeqCst`), set `more = need` (request exact deficit only — zero speculative 2× hoarding while waiters are parked!), otherwise compute Cormen §17.4 doubling request `more = need.max(s.credit)` (algebraically identical to `max(s.credit + need, 2 * s.credit) - s.credit`, never overflowing `u64` and always guaranteeing `more >= need > 0`); then **release the shard mutex before calling `try_acquire_with_fallback`:**
    1. *Unified monotonic post-unlock commit helper (`try_commit_on_shard(shard_idx, what, asked, mut acquired: u64) -> Result<u64>`):* Works uniformly for **both** Pass 1 (starting with `acquired = initial_grant > 0`) and Pass 2 (starting with `acquired = 0` immediately after reclaim), maintaining `let mut last_refusal: Option<(u64, Box<BudgetFull>)> = None;`. Loop:
       1. Re-lock `shards[shard_idx]` and compute checked `need_total = u128::from(s.held).checked_add(u128::from(asked)).ok_or(LimboError::IntegerOverflow)?` and `have_total = u128::from(s.credit).checked_add(u128::from(acquired)).ok_or(LimboError::IntegerOverflow)?`, matching `need_total.checked_sub(have_total)` (**never** blind-applying stale pre-unlock deficits; on any arithmetic error, unlock and call `return_global(acquired)` before propagating!).
       2. **If satisfied (`None | Some(0)`):** atomically commit checked `s.credit = s.credit.checked_add(acquired).ok_or(LimboError::IntegerOverflow)?;` and `s.held = s.held.checked_add(asked).ok_or(LimboError::IntegerOverflow)?;` under lock (unlocking and calling `return_global(acquired)` on overflow), then apply the **shared parked-waiter slack-return rule** (identical to `release_on`, `no-bolt-ons`): if `Backing::Shared` AND `memory::waiting_count() > 0` (`Ordering::SeqCst`), detach `let surplus = s.credit.checked_sub(s.held).ok_or_else(|| LimboError::InternalError("versioned storage: budget shard credit underflow".into()))?;` and set `s.credit = s.held;` under lock; **unlock `shards[shard_idx]`**; if `surplus > 0`, call `return_global(surplus)` (`confirmed_taken.fetch_sub(surplus, AcqRel)` then `source.give(surplus)` -> `Waiters::given()`) strictly after unlocking; and return `Ok(asked)`! (Even if `reserve_on` acquired a 2× grant *before* a waiter registered, publishing that grant while `waiting_count > 0` immediately detaches and returns all idle shard surplus after unlocking!)
       3. Otherwise (`Some(rem_u128)` with `rem_u128 >= 1`), compute the **exact remaining deficit including the accumulated unpublished grant `acquired` already held** using strictly checked arithmetic (zero `as u64` narrowing casts and zero unchecked `+`/`-`):
          `remaining = u64::try_from(rem_u128).map_err(|_| LimboError::IntegerOverflow)?` and `full_top_up = asked.checked_sub(acquired).ok_or(LimboError::IntegerOverflow)?`
          (guaranteed `1 <= remaining <= full_top_up` because `0 <= s.held <= s.credit` implies `rem_u128 <= u128::from(asked) - u128::from(acquired) <= u128::from(u64::MAX)`; on any error, unlock and call `return_global(acquired)` before propagating).
       4. **If a prior top-up failed with capacity refusal (`Some((last_req, last_err)) = last_refusal`):**
          - If `remaining >= last_req`: unlock shard `s`, call `return_global(acquired)` **strictly once** (refunding the entire accumulated unpublished grant cleanly with zero leak!), and return `Err(LimboError::MemoryBudget(last_err))` verbatim (preserving `source`'s exact `limit` and error details, never synthesizing `u64::MAX`).
          - Otherwise (`1 <= remaining < last_req` — a concurrent release on shard `s` strictly reduced the remaining deficit!): unlock shard `s` and call `try_acquire_global(what, remaining)`:
            - On `Ok(())`: accumulate `acquired = acquired.checked_add(remaining).ok_or(LimboError::IntegerOverflow)?;` (calling `return_global(acquired)` and `return_global(remaining)` on overflow), clear `last_refusal = None;`, and continue to step 1!
            - On `Err(LimboError::MemoryBudget(e))`: update `last_refusal = Some((remaining, e));` and continue to step 1!
            - On any non-`MemoryBudget` `Err(e)`: immediately call `return_global(acquired)` **strictly once** and return `Err(e)` verbatim (zero retry, zero reclaim)!
       5. **Else (`last_refusal.is_none()`):** compute `preferred = if matches!(self.backing, Backing::Shared { .. }) && memory::waiting_count() > 0 { remaining } else { full_top_up }` (no speculative extra ask while waiters are parked; when uncontended, tries `full_top_up` first for concurrent-reclaim immunity since `acquired + full_top_up == asked` guarantees commit on the next shard lock, falling back to exact `remaining` on `MemoryBudget`), unlock shard `s`, and call `try_acquire_with_fallback(what, preferred, remaining)`:
          - On `Ok(added)`: accumulate `acquired = acquired.checked_add(added).ok_or(LimboError::IntegerOverflow)?;` (calling `return_global(acquired)` and `return_global(added)` on overflow) and continue to step 1!
          - On `Err(LimboError::MemoryBudget(e))`: set `last_refusal = Some((remaining, e));` and continue to step 1!
          - On any non-`MemoryBudget` `Err(e)`: immediately call `return_global(acquired)` **strictly once** and return `Err(e)` verbatim (zero retry, zero reclaim)!
       - *Lexicographic termination & exact conservation proof (`CLAUDE.md §2`, zero picked retry constants):* Every `Ok(added)` step (`added >= 1`) strictly decreases `asked - acquired` toward `0`; every `Err(MemoryBudget)` step that does not immediately terminate requires `1 <= remaining < last_req`, strictly decreasing `last_req` while leaving `asked - acquired` fixed. Thus the pair `(asked - acquired, last_req)` strictly decreases lexicographically on every iteration — guaranteed finite termination with zero livelock and zero picked constants. Every exit either commits `acquired` into `s.credit` or executes `return_global(acquired)` strictly once!
    2. *Pass 1 (pre-reclaim):* Call `try_acquire_with_fallback(what, more, need)`. On any non-`MemoryBudget` `Err(e)`, propagate `Err(e)` immediately without reclaiming! On `Ok(grant)`, run `try_commit_on_shard(shard_idx, what, asked, grant)`: return `Ok(asked)` on success, propagate any non-`MemoryBudget` error immediately (with `grant` already refunded), and proceed to Pass 2 only on `LimboError::MemoryBudget`.
    3. *Pass 2 (reclaim, fresh post-reclaim deficit, exact-deficit fallback, late-release re-sampling, AND partial-top-up shrinking retry):* Strictly outside ALL shard and budget locks, invoke `self.reclaim_idle()` (and on `Backing::Shared`, `memory::reclaim_idle_credits()` to reclaim peer shared budgets as well), then invoke **`try_commit_on_shard(shard_idx, what, asked, 0)`** directly!
       - *Verified trace across all edge schedules:*
         - `refill` (`limit = 10, held = 6, credit = 8, asked = 5`): reclaim tightens `credit` `8 -> 6`; `try_commit_on_shard(..., 0)` computes fresh `remaining = 5`, `source.take(5)` fails (`4` free), re-lock sees `remaining = 5 >= 5` -> returns `BudgetFull(limit: 10, asked: 5)` verbatim with `held = 6, credit = 6, taken = 6 <= 10`.
         - `pass-two` (`limit = 10, A=(2, 4), B=(3, 3), source free = 3, asked = 5`): `remaining = 3, full_top_up = 5`; `try_acquire_with_fallback(5, 3)` falls back to `3`, re-lock sees `2 + 5 <= 4 + 3` -> commits `held = [7, 3]`.
         - `late-release` (`limit = 10`, peer releases `2` on `A` and takes `2` on `B` *after* Pass 2 sampled `remaining = 5`): `take(5)` fails (`3` free), re-lock sees `remaining = 3 < 5`, retries `take(3)` -> succeeds (`acquired = 3`), commits `held = [7, 3]`.
         - `partial-top-up` (`limit = 14, asked = 6`, Pass 2 acquires unpublished `G = 3`, peer consumes `A`'s slack leaving `remaining = 3, full_top_up = 3`, then peer releases `2` on `A` and takes `2` on `B` leaving `2` local slack + `1` free at `Source`): `take(3)` fails (`1` free), re-lock includes `G = 3` and computes `remaining = (4 + 6) - (6 + 3) = 1 < 3`, loops to request `take(1)` -> succeeds (`G` becomes `3 + 1 = 4`), re-lock sees `4 + 6 <= 6 + 4` (`remaining == 0`) -> commits `held = [10, 4], credit = [10, 4], source = 14`! And if that final `1`-byte request were refused (or hit a non-capacity error), `return_global(acquired)` refunds the entire accumulated `G` (`3` or `4`) strictly once!
  - **Strict O(1) single-lock `Budget::release_on(owner_shard, n)` with event-driven parked-waiter direct return (`version.rs:278-288`, `event-driven`):**
    - Precondition (free-before-refund): the caller has ALREADY freed or shrunk the corresponding payload buffer before calling `release_on`.
    - Lock **only** `shards[owner_shard]` (**exact lock count = `1` for every same-thread and cross-thread release, independent of `S` — zero all-shard scans!**): decrement `s.held = s.held.saturating_sub(n)`.
    - Compute contraction:
      - *Parked waiter present (`Backing::Shared` AND process-wide `memory::waiting_count()` > `0`, loaded with `Ordering::SeqCst`):* return **all** idle slack on this shard directly instead of hoarding idle shard credit — set `keep = s.held`, `freed = s.credit.saturating_sub(keep)`, `s.credit = keep`, unlock `shards[owner_shard]`, and call `return_global(freed)` (`confirmed_taken.fetch_sub(freed, AcqRel)` then `source.give(freed)`, immediately invoking `Waiters::given()` to wake parked `amphora::memory::Budget::take_until` waiters!).
      - *Uncontended steady state (`waiting_count == 0` or `Backing::Local`):* apply Cormen §17.4 quarter-contraction (`version.rs:281-287`): if `s.held.saturating_mul(4) < s.credit`, set `keep = s.held.saturating_mul(2)`, `freed = s.credit.saturating_sub(keep)`, `s.credit = keep`, unlock `shards[owner_shard]`, and call `return_global(freed)` (note: when `s.held == 0`, `0 < s.credit` triggers unconditionally in both branches for every `s.credit > 0`, setting `keep = 0`, `s.credit = 0`, and returning 100% of that shard's credit to `backing`!).
    - *Exact zero-live conservation theorem:* Because every shard's `held: u64` is unsigned, global `live == sum_s shard[s].held == 0` implies `shard[s].held == 0` on **every** shard `s`, and each shard's last release already contracted `credit` to `0` and returned it via `return_global`. Thus in `A reserves 1 & 99, B releases 1, A releases 99`, `B`'s release decrements shard `A` (`100 -> 99`, 1 lock) and `A`'s release decrements shard `A` (`99 -> 0`, 1 lock) and contracts `credit` `100 -> 0` — yielding `held = [0, 0], credit = [0, 0], taken = 0, source = 0` immediately in **1 lock per release**, and repeated 1-byte producer/collector handoffs take **1 lock per release** across `S = 2, 8, 32, 128, ...`!

**Process-wide idle-credit reclaim registry and event-driven parked-waiter wakeup across all 5 `Use`s, `Pool`, and `Columns` (`event-driven`, zero polling, zero picked constants):**

```mermaid
flowchart LR
    T["Tight-room request\nBudget::take / take_until (5 Uses)\nStorageMemory::take\nPool::frame_at / make_page\nColumns (Metered / Feed / Grant / Cache)\nWriteBack Kept::take / Peer version::Budget"]
    W["take_until registers waiter\nwaiting_count.fetch_add(1, SeqCst)\n(RAII CreditWaitGuard held across wait)"]
    R["memory::reclaim_idle_credits()\n(strictly outside ALL budget/waiter/shard/pool-growing/store locks)"]
    S["Each registered version::Budget::reclaim_idle()\nfor s in 0..S: lock shard[s] alone -> freed = credit - held -> credit = held\n-> unlock shard[s] -> return_global(freed) (confirmed_taken -= freed -> source.give -> Waiters::given)"]
    Park["Waiters::until rechecks hold() & parks;\nwhile waiting_count > 0, reserve_on requests exact need (no 2x hoarding),\nand BOTH release_on & try_commit_on_shard detach idle surplus under shard lock\nthen return_global -> source.give (zero hoarding, wakes waiter)"]
    Retry["Recompute fresh deficit & enter unified try_commit_on_shard\n(monotonic shrinking retry including accumulated partial grant G)\n-> Ok(granted) or verbatim Source / BudgetFull refusal (single refund of G)"]
    T -- "capacity refusal & bytes <= limit" --> R --> S --> Retry
    T -- "take_until & bytes <= limit" --> W --> R
    S -- "take_until path" --> Park
```

- In `crates/engine/storage/versioned/memory.rs`, expose `register_reclaimer(cb: Arc<dyn Fn() -> u64 + Send + Sync>) -> ReclaimGuard`, `reclaim_idle_credits() -> u64`, and a process-wide atomic waiter counter `waiting_count: AtomicU64` managed by an RAII guard `enter_credit_wait() -> CreditWaitGuard` (`fetch_add(1, Ordering::SeqCst)` on entry, `fetch_sub(1, Ordering::SeqCst)` on `Drop`) plus `waiting_count() -> u64` (`load(Ordering::SeqCst)`). `reclaim_idle_credits()` clones the callback list under a brief registry lock, drops the registry lock, invokes every callback, and returns the total reclaimed bytes. Because every shard maintains `0 <= s.held <= s.credit` independently, each `version::Budget::reclaim_idle()` visits `s in 0..S` **locking only one shard at a time**, sets `freed = s.credit.saturating_sub(s.held)`, `s.credit = s.held`, unlocks `shards[s]`, and immediately calls `return_global(freed)` (`Source::give` in `crates/amphora/src/memory.rs:851-858` automatically calls `self.waiters.given()`), returning 100% of idle slack with zero global stop-the-world shard lock sweep.
- **Dekker-ordered concurrent-park race closure (zero lost wakeups, zero polling, zero deadlock):**
  - When `amphora::memory::Budget::take_until` (`crates/amphora/src/memory.rs:786-841`) misses on its lock-free `self.hold(used, bytes)` fast path with `bytes <= limit`, it (1) acquires both `PressureWaitGuard::enter(self)` and `memory::enter_credit_wait()` (incrementing `waiting_count` with `Ordering::SeqCst` and holding the RAII guard across the entire `Waiters::until` wait), (2) strictly **after** registering the waiter and outside every budget/waiter/shard lock, invokes `self.notify_queue_pressure()` and **one off-lock `memory::reclaim_idle_credits()`**, and (3) enters `Waiters::until`, which re-checks `self.hold(used, bytes)` under the waiter lock before parking on its condvar.
  - Because `waiting_count` uses `Ordering::SeqCst` on both increment (before post-registration `reclaim_idle_credits()`) and read (inside **every** shard transition that can produce or publish idle credit — both `version::Budget::release_on` after `s.held -= n` AND `try_commit_on_shard` after `s.credit += acquired; s.held += asked;`, while holding `shards[s].lock()`), any concurrent `release_on` or refill grant publication either acquires `shards[s].lock()` *before* `reclaim_idle_credits()` locks `shards[s]` — in which case the post-registration `reclaim_idle_credits()` drains its published idle slack immediately before `Waiters::until` re-checks `hold()` — OR acquires `shards[s].lock()` *after* `reclaim_idle_credits()` unlocks `shards[s]` — in which case `SeqCst` + mutex synchronization guarantees it observes `waiting_count > 0`, detaches the entire idle surplus (`credit - held`), sets `s.credit = s.held`, unlocks `shards[s]`, and calls `return_global(surplus)` -> `Source::give(surplus)` -> `Waiters::given()` instead of hoarding idle shard credit (while new `reserve_on` / `try_commit_on_shard` asks while `waiting_count > 0` request exact deficit only, and any terminal refill failure returns its entire unpublished `acquired` grant via `return_global(acquired)` -> `Source::give`). Using a process-wide atomic `waiting_count` is conservatively safe across independent shared budgets in the same process (never breaking conservation or lock order, and reverting automatically to Cormen §17.4 doubling/quarter-contraction as soon as the last `CreditWaitGuard` drops).
- **Mandatory hook sites (invoked strictly on capacity refusals — never on non-capacity errors — and never holding any budget, shard, pool-growing, or store lock):**
  1. `crates/amphora/src/memory.rs` `Budget::take` (`:742-760`) across **all five uses** (`Use::Queues`, `Use::Images`, `Use::Caches`, `Use::Chunks`, `Use::Sessions`, `:187-202`), invoking `reclaim_idle_credits()` right beside `notify_queue_pressure()` (`:647-662`, `:751`) whenever `hold(used, bytes)` returns `Refusal::TooLarge` with `bytes <= limit` and retrying `hold` before returning; and `Budget::take_until` (`:786-841`), entering `CreditWaitGuard` (incrementing `waiting_count` with `SeqCst`) alongside `PressureWaitGuard::enter(self)` (`:811`), running one off-lock `reclaim_idle_credits()` right beside `notify_queue_pressure()` (`:812`) after registering the waiter, and holding `CreditWaitGuard` across `Waiters::until` so any concurrent `version::Budget::release_on` OR refill grant publication in `try_commit_on_shard` returns idle surplus directly to `Source::give` and wakes the parked waiter!
  2. `crates/amphora/src/memory.rs` `StorageMemory::take` (`:560-577`), reclaiming and retrying `self.0.hold(Use::Caches, bytes)` once on `Refusal::TooLarge`.
  3. `crates/engine/storage/versioned/pool.rs` `Pool::frame_at` (`:719-726`, dropping `_making` (`self.growing`) before calling `reclaim_idle_credits()`, re-acquiring `_making`, rechecking `cell.get().is_none()`, and retrying `source.take` once) and `Pool::make_page` (`:780`, holding only the frame's page latch, which strictly precedes `budget` in `version.rs:40-43`), reclaiming and retrying `source.take` once on `LimboError::MemoryBudget`.
  4. `crates/engine/storage/versioned/columns_sql.rs` `Metered::take` (`:190-191`), `crates/engine/storage/versioned/columns.rs` `Feed::offer` (`:133`) & `Grant::take` (`:199`), and `crates/engine/storage/versioned/columns/scan.rs` `Cache::put` (`:5153`), reclaiming and retrying `take` once on `LimboError::MemoryBudget` (so callers using `Capped`/`Machine` directly without `StorageMemory` also reclaim idle `version::Budget` credit cleanly).
  5. `crates/engine/storage/write_back.rs` `Kept::take` (`:58`), reclaiming and retrying `self.memory.take` once on `LimboError::MemoryBudget`.
  6. `crates/engine/storage/versioned/version.rs` `Budget::reserve_on` (`:240-273`), reclaiming this `Budget` (and process-wide peer `Budget`s on `Backing::Shared`) strictly on `LimboError::MemoryBudget` outside all shard locks before entering unified `try_commit_on_shard(shard_idx, what, asked, 0)`.
- **Lock-order acyclicity proof:** Every shard lock acquisition obeys the strict total order `shard[0] < shard[1] < ... < shard[S-1]`: hot-path `reserve_on`, `try_commit_on_shard`, `release_on`, and `reclaim_idle()` hold at most **one** shard lock at a time and request zero other locks while holding it (releasing `shards[s]` strictly before `return_global` / `Source::give` on every refund and waiter surplus return); `Budget::held()` acquires `shard[0..S]` in strictly ascending index order and drops all shard locks immediately. `waiting_count` is a lock-free `AtomicU64` (introducing zero locks), and `enter_credit_wait()` + post-registration `reclaim_idle_credits()` in `Budget::take_until` execute strictly outside all budget, waiter, shard, and store locks. `Versioned::drop_tree` drops `Arc<VTree>` strictly outside `self.trees.write()`, `VTree::restore` and `Versioned::collect` ripe-head removal hold caller-owned refund accumulators across `tree.modify` and settle detached charges unconditionally on either `Ok` or `Err` outside both the leaf latch and head-shard mutex (and strictly after `Change::Put` frees `prior.value`, removed `Older`/`Head`/`owned_key` buffers drop, and any superseded `old_map` or failed `new_map` / contracted `head.older` finishes dropping), `Versioned::collect`'s post-removal `heads` contraction acquires any fallible contraction `shrink_temp` via `reserve_on` under `head shard -> budget`, rebuilds via `new_map.try_reserve` + `drain()`/`insert()` + swap (or swaps an empty `HashMap::with_hasher(FxBuildHasher)` with `0 B` temp reserve when `len == 0`), drops `old_map` (or failed `new_map` on `try_reserve` OOM) FIRST, and drops the head-shard mutex before invoking `release_on(...)`, `VTree::drop` swaps out and frees each head-shard map before invoking `budget_inner.release_on(...)`, `Txn::drop`/`Clock::forget` and `Lz4ScratchGuard::drop` free all owned buffers before invoking `release_on(...)`, and `Versioned::drop` drains and frees `self.recent` (and drains `self.trees` outside `self.trees.write()`) before releasing `Committed::charge` — holding zero tree/head/recent locks across `release_on` / `Source::give` on teardown/collect/restore paths (`VTree::take`'s growth pre-reserve and excess reconciliation obey `head shard -> budget` per `version.rs:40-43`). `reclaim_idle_credits()` acquires only (1) the short reclaim-registry mutex (released **before** any callback runs or any upgraded `Arc<BudgetInner>` drops, so `BudgetInner::drop` -> `ReclaimGuard::drop` can never re-enter the registry mutex while held!), (2) one `Budget` shard mutex at a time (released before `return_global` / `Source::give`), and (3) lock-free `AtomicU64` + `Waiters::given()`. It never acquires `Clock::publish`, `Pool` latches, `Pool::growing`, `VTree::heads`, `Feed::queue`, `Cache::slots`, `Kept::held`, `Store` locks, or `Budget::queue_hooks`, strictly obeying `version.rs:40-43`'s total lock order (`publish -> recent -> page latch -> head shard -> state -> open -> budget`).

**Sources.** Cormen et al., *Introduction to Algorithms*, 3rd ed., §17.4 (amortized dynamic-table doubling and quarter-contraction, applied to SwissTable's `7 / 16` tombstone-doubling point); `hashbrown` `0.16.1`/`0.17.1` (`Cargo.lock:1366-1381`, `HashMap::allocation_size()` at `0.16.1 map.rs:2058` / `0.17.1 map.rs:2006`, `capacity_to_buckets` at `0.16.1 raw/mod.rs:105-166` / `0.17.1 raw.rs:104-164`, `bucket_mask_to_capacity` at `0.16.1 raw/mod.rs:184-193` / `0.17.1 raw.rs:182-191`, `TableLayout::calculate_layout_for` at `0.16.1 raw/mod.rs:218-237` / `0.17.1 raw.rs:216-236`, `reserve_rehash_inner` in-place rehash iff `new_items <= full_capacity / 2` at `0.16.1 raw/mod.rs:2798-2814` / `0.17.1 raw.rs:2755-2772`, `shrink_to` `Fallibility::Infallible` abort path at `0.16.1 raw/mod.rs:940` / `0.17.1 raw.rs:897`, and SwissTable SIMD `Group::WIDTH` = `16` B SSE2 / `8` B NEON & generic 64-bit); Apple Silicon ARM64 128-byte cache-line specification and Intel 64 and IA-32 Architectures Optimization Reference Manual (128-byte adjacent-line spatial prefetcher, as cited by `crossbeam-utils 0.8.23` `CachePadded` and `shared_pages.rs:704-717`).

**Falsified by.** Any concurrent workload or self/peer-reclaim interleaving (`source limit = 10, held = 6, credit = 8, ask = 5`) allowing `Budget::held()` or `Budget::taken()` to overshoot `limit` or `Source::held()` at any instant (including right before `Source::take` during a refused doubling `6 -> 12` against `limit = 10`); any charge teardown or eviction (`Txn::drop`, `Clock::forget`, `VTree::drop`, `VTree::restore`, `Versioned::collect` (`Head::prune` / ripe `Head` removal / `heads` contraction), `Versioned::let_go`, `Versioned::drop`, `commit_logged`/`kept` error paths, `Reads::keep`, or `Lz4ScratchGuard::drop`) calling `budget.release_on` / `Source::give` *before* dropping/freeing its owned payload buffers so a synchronous concurrent peer admitted inside `Source::give` pushes `live resident payload bytes > Source::limit` (e.g., `2,097,152 B > 1,048,576 B`); `VTree::restore` (or `Versioned::collect` ripe-head removal) losing detached charges when `Tree::modify` returns `Err(LimboError::DatabaseFull)` from a refused page split after removing `prior` / `gone` and freeing `Change::Put` (caller-owned refund list MUST settle detached charges unconditionally on both `Ok` and `Err`!); `txn.changed` double-charging inline `size_of::<(u64, Vec<u8>)>()` through `noted` alongside `txn.changed_cap_charged`, or `Txn` teardown / savepoint rollback after 5 puts leaving non-zero live charge instead of conserving `live_alloc == txn.charged` at every step and `0 B` after teardown; `Head::prune`, `VTree::restore`, or `Versioned::collect` refunding inline `size_of::<Older>()` or `size_of::<(Vec<u8>, Head)>()` slot storage while `head.older.capacity()` or `heads.map.allocation_size()` remains allocated (e.g., pruning 4 `Older` entries to 3 with `capacity == 4` MUST refund `0` `Older` slot units; removing 1 of 4 `heads` entries in an 8-bucket table where `heads.map.allocation_size()` stays unchanged MUST refund `0` table bytes — refunding backing allocation ONLY for measured post-shrink decreases — and `VTree::drop` MUST free `drained_map` before refunding 100% of remaining `heads_cap_charged` to `0`); a 200-round steady-state `HeadShard` churn test (`1,000` steady heads per shard, `300` ripe heads removed and `300` new heads inserted per round on `hashbrown::HashMap<Vec<u8>, Head, FxBuildHasher>`, exercising tombstone erasures, tombstone-reusing inserts, and in-place rehashes) plus fallible `try_reserve` contraction (including draining all entries to `len == 0` via empty-map swap with `0 B` temp reserve when tombstones drop `capacity()` to `0`, simulated OOM inside `new_map.try_reserve` recovering cleanly without aborting and refunding `shrink_temp`, and post-shrink boundary churn around the contraction threshold) and `VTree::drop` showing `heads_cap_charged != heads.map.allocation_size()` after ANY insert, remove, in-place rehash, table doubling, refusal, or contraction, showing ANY unfunded map byte (`live_table_bytes != heads_cap_charged`, covering both load-factor slack buckets and SwissTable control/group-tail bytes), showing ANY transient overshoot above `Source::limit` during pre-reserve + `try_reserve(1)` or fallible contraction (including `MemoryBudget`, `TryReserveError`, and foreign-budget `InvalidArgument` refusal paths, where foreign-budget refusal MUST leave `heads.budget_shard` and `heads.map` untouched!), showing ANY grow/shrink ping-pong cycle at steady head count or ANY no-op shrink attempt, calling infallible `hashbrown::HashMap::shrink_to` anywhere on `heads.map`, or leaving ANY non-zero budget held (`!= 0 B`) after `VTree::drop`; a tombstone-saturated shard under tight memory pressure (`free budget = table size`, or even `free budget = 0 B`) falsely refusing a new-key insert whose `try_reserve(1)` rehashes in place (`len + 1 <= full_cap / 2`, requiring `0 B` of new memory); a unit-test pin against the locked `hashbrown` version failing on any mismatch in `head_table_buckets`, `head_bucket_mask_to_capacity`, `head_capacity_to_buckets`, `head_table_alloc_upper_bound`, `new_alloc <= budgeted`, or contraction `new_alloc <= shrink_temp`; Pass 2 refusing a request that fits — whether `release(A, 2) + reserve(B, 2)` happens *before* Pass 2 samples its post-reclaim deficit (`pass-two`), *after* Pass 2 unlocked shard `A` (`late-release`, `A=(2, 4), B=(3, 3), source free = 3, limit = 10`), or *after* Pass 2 already holds an unpublished partial grant (`partial-top-up`, `limit = 14, asked = 6, G = 3`, concurrent release leaves `2` local slack + `1` free at `Source` and top-up refuses instead of taking that final `1` byte and committing `held = [10, 4]`, or terminal refusal / mid-top-up non-capacity error fails to refund the full accumulated `G` strictly once); dropping `Versioned` while a caller retains an owned `Arc<VTree>` (`retained-handle`, `160 B` live out of `Capped(256)`) prematurely returning live bytes to `Source`, admitting a peer `160 B` request (`320 > 256`), failing to reclaim idle slack on `Budget::drop`, or leaking bytes after the retained `Arc<VTree>` finally drops; calling `Versioned::tree(0)` before `Versioned::with_budget(256)` (`rebound-handle`, strong count `> 1`) stranding `160 B` of later charges on final tree drop; dropping a `VTree` (`Versioned::drop_tree` or dropping the last `Arc<VTree>` outside `Versioned::collect`, e.g., `160 B` across shards `[112, 48]` out of `Capped(256)`) leaking any bytes in `version::Budget` or `Source` (`peer take(160)` failing instead of returning `Ok(())`, or double-giving on concurrent `Versioned::drop`); any cross-thread release sequence (`A reserves 1 & 99, B releases 1, A releases 99`) stranding nonzero `Budget::taken()` or `Source::held()` when `live == 0`; repeated 1-byte producer/collector cross-thread handoffs taking more than `1` shard lock per release as shard count `S` scales (`S = 2..128`); a shared-budget refusal against `Capped(10)` reporting `limit == u64::MAX` instead of `10` or swallowing/retrying a `Source` `InternalError` as `MemoryBudget`; a `Budget::take_until` waiter parking while `version::Budget` holds `held == credit == limit`, racing with a concurrent `release_on`, OR parking while an in-flight refill grant (`held = 4, credit = 4, grant = 4, limit = 8`, waiter needing `3`, or with 1 concurrent release needing `4`) later publishes (`held = 5, credit = 8`) timing out instead of waking immediately when `version::Budget` releases bytes or publishes refill surplus that fits (`waiting_count > 0` suppressing speculative 2× hoarding on `reserve_on` AND detaching idle `credit - held` surplus on **both** `release_on` AND `try_commit_on_shard` after unlocking + post-registration off-lock `reclaim_idle_credits()`); any false `MemoryBudget`/`TooLarge` refusal on `Use::Queues`, `Use::Chunks`, `Use::Images`, `Use::Sessions`, `Pool`, `Columns`, or a second DB while idle shard credit exists; any byte leaked after `collect()`/`Drop` (`T-G8.2.1`, `T-CB.1.3`, `T-MB.1.1`); or any deadlock under tight budget pressure (`T-MB.1.5`).

---

### 16.5 OS-derived dynamic `page_size` (paired `HEADER_MAGIC_V2` + `JOURNAL_MAGIC_V2`, `W4-C4`)

**Decision.** Thread a per-database immutable `page_size: usize` (power of two in `4096..=32768`) through `page.rs`, `overflow.rs`, `pool.rs`, `blink.rs`, `durable.rs`, `version.rs`, `switch.rs`, and `evict.rs`; derive the host's native page size safely in `CLAUDE.md §12`-allowlisted `versioned/memory.rs`; persist `page_size` unconditionally in **paired `HEADER_MAGIC_V2` + `JOURNAL_MAGIC_V2`** for every `page_size` (`4096..=32768`) while deleting retired v1 header/journal writers and dual-read/downgrade shims (`yagni`, `RULES.md` `2026-12-01T18:15Z`); and A/B-gate whether newly created databases default to the clamped OS page size against both throughput and total process memory footprint.

**Safe `os_page_size()` and `4096..=32768` power-of-two clamp (`versioned/memory.rs`, `CLAUDE.md §12`):**
- Expose `pub fn os_page_size() -> Result<usize>` in `CLAUDE.md §12`-allowlisted `crates/engine/storage/versioned/memory.rs` (zero new `unsafe` outside `memory.rs`):
  - `#[cfg(unix)]`: reuses `libc::sysconf(libc::_SC_PAGESIZE)` (already called in `memory.rs:167`).
  - `#[cfg(windows)]`: calls `windows_sys::Win32::System::SystemInformation::GetSystemInfo` (`SYSTEM_INFO::dwPageSize`, matching `crates/engine/io/windows_lock.rs:32, 130` with an explicit `// SAFETY:` comment; Lead updates `CLAUDE.md §12` wording at merge).
  - `#[cfg(not(any(unix, windows)))]`: returns a typed refusal naming the platform (consistent with `machine_bytes` at `memory.rs:215-221`).
- **Format-derived clamp (`MIN_PAGE_SIZE = 4096` .. `MAX_PAGE_SIZE = 32768`, zero picked constants):**
  - Clamp the raw OS value into `4096..=32768` and round down to the nearest power of two (`{4096, 8192, 16384, 32768}`).
  - *Why 32768 is the exact mathematical ceiling:* `page::init` (`page.rs:138`) writes `to_u16(page_size)?` (`page.rs:122-124`) into header bytes `4..6` (`where the cells begin`), so `65536` overflows `u16::MAX` (`65535`) with `LimboError::IntegerOverflow`. At `page_size = 32768`, `to_u16(32768)` succeeds and `max_cell(32768) = (32768 - 24) / 4 - 2 = 8184 <= KEY_LEN (0x3fff = 16383, page.rs:45)`. Thus 4 KiB x86_64/arm64 hosts yield `4096`, 16 KiB Apple Silicon / Linux 16K arm64 hosts yield `16384`, and 64 KiB Linux arm64 kernels clamp safely to `32768`.

**Single native paired `HEADER_MAGIC_V2` + `JOURNAL_MAGIC_V2` format (`yagni`, `check-your-boundaries`, `RULES.md` `2026-12-01T18:15Z`):**
- Retired pre-release v1 constants at `19ed60d23` (`HEADER_MAGIC = 0x4144_4548_4f52_5041` `b"APROHEDA"` and `JOURNAL_MAGIC = 0x4c4e_524a_4f52_5041` `b"APROJRNL"`, `durable.rs:44-45`) are removed from the write and recovery paths (`yagni`).
- Native V2 constants (all multi-byte integers little-endian):
  - `HEADER_MAGIC_V2: u64 = 0x3256_4448_4f52_5041` (`b"APROHDV2"` LE)
  - `JOURNAL_MAGIC_V2: u64 = 0x3256_524a_4f52_5041` (`b"APROJRV2"` LE)
- **Strict paired-magic & fail-closed invariant (no mixed magic, zero downgrade requirement):**
  - Every database — for **every** `page_size` in `{4096, 8192, 16384, 32768}` — MUST ALWAYS pair `HEADER_MAGIC_V2` on `File::Data` with `JOURNAL_MAGIC_V2` on `File::Journal` / `File::JournalNext`. Mixing retired v1 `HEADER_MAGIC` with `JOURNAL_MAGIC_V2` (or vice versa) is strictly forbidden: a mixed v1 header + v2 journal would cause a reader ignoring v2 journals to fall back to an older v1 journal (`newest = 0`) and silently lose acknowledged rows.
  - Because Amphora is pre-release/greenfield (`RULES.md` `2026-12-01T18:15Z`), no downgrade to pre-V2 binaries is supported or required. Any non-empty `File::Data`, `File::Journal`, or `File::JournalNext` whose 8-byte magic is nonzero and `!= HEADER_MAGIC_V2` / `!= JOURNAL_MAGIC_V2` (including retired v1 `HEADER_MAGIC` or `JOURNAL_MAGIC`) MUST fail closed immediately with `Err(LimboError::Corrupt(...))` — never falling back to an older journal, never treating it as empty, and never losing rows silently.
- **Exact `HEADER_MAGIC_V2` layout (offset `0` of `File::Data`, zero-padded to `page_size` bytes):**
  - `0..24` (`SEAL_LEN`, `durable.rs:50`): `[HEADER_MAGIC_V2: u64 LE, body_len: u64 LE, body_hash: u64 LE]` (`body_hash = XxHash3_64::oneshot(body)`).
  - `24..24+body_len` (`body`):
    - `0..4`: `page_size: u32` LE — MUST be a power of two in `4096..=32768`.
    - `4..8`: `reserved: u32` LE — MUST be `0` (keeps every subsequent `u64` word 8-byte aligned; nonzero fails closed with `LimboError::Corrupt`).
    - `8..`: `Stamp::encode` (`seq`, `ts`, `allocated`, `roots_len`, `roots`, `durable.rs:94-107`), followed by optional `PAGES_FLUSHED` (`1u64` LE, `durable.rs:48`) when `SEAL_LEN + body.len() + 8 <= page_size`.
  - Derived root-slot bound: `header_root_slots(page_size) = (page_size - SEAL_LEN - 8 - size_of::<[u64; 4]>()) / size_of::<u64>()` (`504` at 4 KiB, `2040` at 16 KiB, `4088` at 32 KiB; replaces `durable.rs:52`'s fixed `HEADER_ROOT_SLOTS = 505`).
- **Exact `JOURNAL_MAGIC_V2` layout (`File::Journal` / `File::JournalNext`):**
  - `0..24` (`SEAL_LEN`): `[JOURNAL_MAGIC_V2: u64 LE, body_len: u64 LE, body_hash: u64 LE]` (written last after streaming all pages, matching `durable.rs:234-284`).
  - `24..24+body_len` (`body`): `[page_size: u32 LE, reserved: u32 LE (== 0)]`, then `Stamp`, `list_len: u64`, `list` (one `MAGIC_V2` redo record), then `count` entries of width `entry_bytes(page_size) = 8 + page_size` (`page_no: u64 LE || [u8; page_size]`).
- **24-byte `SEAL_LEN` prefix read on open (zero cross-host truncation, power-cut safe):**
  - Replace `let mut first = vec![0u8; PAGE_SIZE];` (`durable.rs:526`) with a two-step read:
    1. Read up to `SEAL_LEN` (24 bytes) at offset `0` of `File::Data`.
    2. If `n == 0`, header is absent; if `n >= 8` and `magic == 0` (sparse unwritten hole left by a power cut during `Journal::apply` before `write_header`, `durable.rs:402-411`), treat header as absent (`None`) so recovery replays the durable `JOURNAL_MAGIC_V2` journal; if `n >= 8` and `magic != HEADER_MAGIC_V2` (including retired v1 `HEADER_MAGIC`), fail closed immediately with `Err(LimboError::Corrupt(...))`.
    3. When `n == SEAL_LEN` and `magic == HEADER_MAGIC_V2`: bound `body_len <= MAX_PAGE_SIZE - SEAL_LEN` (`32744`) before allocating, read `body_len` bytes at offset `SEAL_LEN`, and verify `body_hash`. A torn header failing `body_hash` (or `< SEAL_LEN` bytes) recovers from the complete `JOURNAL_MAGIC_V2` journal (`durable.rs:532-566`); once `body_hash` passes, invalid `page_size`, `reserved != 0`, or `SEAL_LEN + body_len > page_size` MUST fail closed with `Err(LimboError::Corrupt(...))`.
  - In `Journal::read` (`durable.rs:288-378`):
    1. Read up to `SEAL_LEN` (24 bytes) at offset `0`. If `< 8` bytes or `magic == 0` (power-cut truncated/unsealed journal before `durable.rs:281`), return `Ok(None)`. If `magic != JOURNAL_MAGIC_V2` (including retired v1 `JOURNAL_MAGIC`), fail closed immediately with `Err(LimboError::Corrupt(...))`.
    2. Validate `body_len >= 8` and `SEAL_BYTES + body_len <= file_size`, stream-verify `body_hash` (returning `Ok(None)` if torn/unsealed), then validate `page_size` (power of two in `4096..=32768`), `reserved == 0`, valid `MAGIC_V2` `list`, and `entry_bytes(page_size) = 8 + page_size` (failing closed with `Err(LimboError::Corrupt(...))` on any authenticated format violation).
    3. **Cross-file `page_size` agreement across ALL valid V2 files:** Read `File::Data`, `File::Journal`, and `File::JournalNext`. Every valid V2 header present across `{File::Data, File::Journal, File::JournalNext}` — including an older/unselected valid V2 `File::Journal` or `File::JournalNext`, as well as `File::Data` vs the selected journal — MUST agree on the exact same `page_size`. If ANY two valid V2 headers disagree on `page_size` (e.g., `Data=(4, 4096), journal=(4, 4096), journal-next=(3, 16384)`), fail closed immediately with `Err(LimboError::Corrupt(...))`.
- **Database `page_size` immutability and `overflow::continues` safety (`AC-NS.2.4`):**
  - Every database keeps its recorded `page_size` forever across reopens on any host — **never** substituting the opening host's `os_page_size()`.
  - `page::max_cell(page_size) = (page_size - HEADER) / 4 - SLOT` (`page.rs:35-42`), `overflow::inline_len(page_size, key)`, `overflow::chunk_len(page_size, key)`, `overflow::continues(page_size, key, cell_value)`, and `overflow::split(page_size, key, value)` (`overflow.rs:40-85`) all take the database's `page_size`. Because `overflow::continues` detects overflow chunks by testing `cell_value.len() == inline_len(page_size, key)` (`overflow.rs:68-70`), preserving each database's stored `page_size` guarantees zero misclassified inline/overflow rows across cross-host reopens.
  - Every database — whether `page_size == 4096` or `page_size > 4096` — unconditionally writes paired `HEADER_MAGIC_V2` + `JOURNAL_MAGIC_V2`.

**Explicit A/B throughput and memory-footprint gate (`CLAUDE.md §7`):**
- `W4-C4` ships the full dynamic `page_size` implementation (`4096..=32768`, paired `HEADER_MAGIC_V2`/`JOURNAL_MAGIC_V2`, cross-host reopen, 64 KiB Linux clamp) and runs a paired quiesced A/B (`loadavg < 2`) comparing newly created databases at `4096` vs `os_page_size().clamp(4096, 32768)` on **both**:
  1. Wide-row K0 durable write throughput and p99, and
  2. True total process memory footprint (`phys_footprint` / RSS) on 10k K0 and 100k Suite (holding the >=10× memory-footprint discipline).
- Newly created databases flip their default `page_size` from `4096` to `os_page_size().clamp(4096, 32768)` **only if** the A/B improves or matches throughput without regressing total process memory footprint; otherwise newly created databases default to `4096` while dynamic `4096..=32768` support stays active for all opens and explicit configurations.

**Sources.** POSIX `sysconf(_SC_PAGESIZE)` (`memory.rs:167`); Win32 `GetSystemInfo` (`SYSTEM_INFO::dwPageSize`, `windows_lock.rs:32, 130`); Linux arm64 64 KiB page kernels (`Documentation/arch/arm64/memory.rst`); Amphora B-link page header format (`page.rs:10-48, 122-140`) and overflow chunk boundary (`overflow.rs:40-85`).

**Falsified by.** Any non-empty database with retired v1 `HEADER_MAGIC` or `JOURNAL_MAGIC`, or any mixed v1/v2 header/journal pair, opening silently or dropping rows instead of failing closed with `LimboError::Corrupt`; any paired `HEADER_MAGIC_V2` + `JOURNAL_MAGIC_V2` database where ANY two valid V2 headers across `{File::Data, File::Journal, File::JournalNext}` disagree on `page_size` (including an older/unselected valid V2 journal) or where any `reserved` field is nonzero opening instead of failing closed with `LimboError::Corrupt`; any database created with `page_size` in `{4096, 8192, 16384, 32768}` failing to reopen on a host with a different OS page size (e.g., 4 KiB DB opened on 16 KiB/64 KiB host, or 16 KiB/32 KiB DB opened on 4 KiB host) or misclassifying `overflow::continues` rows (`T-NS.2.4`); any `IntegerOverflow` on a 64 KiB Linux arm64 host; any `+unsafe` outside `memory.rs`; or a default `page_size` change that regresses total process memory footprint in the paired quiesced A/B.

### 16.6 Transactional escrow deltas (`Op::EscrowAdd`, `KIND_ESCROW_ADD = 8`, `W2-2C`)

**Decision.** A hot commutative column (pgbench `tpcb-like`'s `bbalance = bbalance + $delta WHERE
bid = $bid`) is registered once per row and column (`durable::Database::register_escrow_column(d,
tree, key, col_idx, IntDomain)` under the exclusive `gate.write()` — verifying an inline committed
SQLite row with full-width integer headroom and no open writer, returning `Ok(None)` for an absent
row or stored `NULL`, refusing non-integer/out-of-range/chunked/conflicting-domain inputs with
`InvalidArgument`, and seeding `Versioned::register_escrow_column` at the exact `visible` floor)
and updated by `Versioned::escrow_add(txn, tree, key, col_idx, EscrowDelta)`:
a reservation on the column's `EscrowSlot` (O'Neil, ACM TODS 11(4), 1986) admitted against the
column type's domain (`22003`), its `CHECK` and its `WHERE` bounds, taking no row lock, so
concurrent writers of one row never meet a `WriteWriteConflict`. Each claimed `EscrowSlot`
partitions withdrawal/deposit headroom (`neg_quota`, `pos_quota`, `pending_neg`, `pending_pos`),
held counts, and history-slot capacity quotas (`cap_quota`) across `contention_shard_count()`
cache-line-isolated 128-byte `EscrowShard`s (`no-shared-writes`, `no-picked-constants`), with its
linearizable `committed` atomic, slow-path `rebalance` coordinator, and `history` buffer on
separate 128-byte cache lines under the strict deadlock-free lock hierarchy
`rebalance -> history -> shards[0..S]`. Steady-state reservations and aborts touch only the
calling thread's own shard cache line (zero `history.lock()`, zero cross-core cache-line
bouncing); cross-shard quota borrowing and envelope adjustments rebalance lazily while conserving
the exact global invariants `env_min + central_neg_pool + sum(neg_quota) == floor` and
`env_max - central_pos_pool - sum(pos_quota) == ceil` so no temporary bound or domain violation
can ever occur. Hot registry and read lookups (`try_escrow_add`, `escrow_registered_at`,
`escrow_column_for`, `refuse_escrowed_write`, `tree_has_escrow`, `escrow_overrides_for_snapshot`,
`escrow_column_override_at`, `tree_escrow_read_snapshot`) read a unified immutable
`ArcSwap<EscrowReadSnapshot>` (`trees: FxHashMap<u64, Arc<EscrowReadTree>>`, with structural subtree
sharing across untouched trees, atomic in-place `dropped_at: AtomicU64`, shared `Arc<[u8]>` keys,
`Arc<ActiveEscrowEntry>` active slots, and `Arc<QuiescedColumns>` history) paired with a per-core
`EscrowState::quiesce_gate` (`ShardedGate`), `EscrowState::quiesce_mu` serializing **all**
structural `keys.by_tree` mutators (`quiesce_one_escrow_key`, `register_escrow_column_at_if`,
`retire_escrow_tree`, `forget_escrow_history_inner`, and `forget_dropped_escrow`) in strict
`quiesce_mu -> keys` lock order so `keys.by_tree` and `read_snapshot` never diverge across
quiesce phases or tight-budget shrink refusals, and a `SeqCst` `EscrowState::registering` counter
(linearizing `{tree,row}_has_active_escrow` against in-flight `register_escrow_column_at_if` calls
after `pin_general_write_tree`), eliminating shared `RwLock::read()` cache-line writes across cores
while `quiesce_one_escrow_key` and `retire_escrow_tree` drain in-flight callers via
`quiesce_gate.write()`. Whenever `has_deltas` is `true`, Phase 2 of `quiesce_one_escrow_key`
unconditionally pre-allocates `QuiescedColumns` (with atomic `QuiescedEscrowCol::quiesced_at`) and
the replacement `EscrowReadSnapshot` before Phase 3 materializes the B-link cell; in Phase 4 (under
`keys.write()`, strictly after Phase 3 `materialize_escrow_row`), it computes the exclusive upper
bound `quiesce_upper = clock.seal_if_dirty().max(clock.max_assigned_commit_ts()).max(effective_ts).saturating_add(1)`,
advances `Clock::min_parallel_ts` to at least `quiesce_upper`, and stamps `quiesce_upper` in place
(zero Phase-4 allocation) onto both `QuiescedEscrowCol::quiesced_at` and
`ActiveEscrowEntry::mark_quiesced(quiesce_upper)` before publishing `read_snapshot`. Every
concurrent lock-free reader that began before Phase 3 (`snap.start < quiesce_upper`, including
`snap.start == effective_ts` and unrelated-commit snapshots `snap.start > effective_ts`) continues
resolving committed deltas via `slot.value_at(snap.start)`, while every post-quiesce general write
commits at `t_gen >= quiesce_upper` and is never masked by stale escrow entries; `collect_with_gate_mode`
passes `allow_idle_reclaim = open.is_empty()` to `forget_escrow_history_inner`, re-verifying
`open_starts().is_empty()` under `quiesce_mu` so idle quiesced entries reclaim immediately without
waiting for another write commit. Each `EscrowSlot` also publishes its latest committed value and commit
timestamp on a single cache-line-isolated `CachePadded<CommittedReadLine>` atomic seqlock so
`EscrowSlot::value_at` serves current reads lock-free without contending on `EscrowSlot::history`.
Inside `try_escrow_add`, `txn.start < col.reg_at` is verified atomically under `quiesce_gate.read()`
before calling `slot.reserve_held(...)`, returning `EscrowAddOutcome::StaleSnapshot`
(`WriteWriteConflict` on `escrow_add`) so quiesce + overwrite + re-promotion ABA races can never
attach a stale snapshot to a newer slot. `enable_escrow`
charges the `EscrowTable` slot array, `quiesce_gate` shard slice, and `EscrowState` heap to
`Clock::budget`; every claimed slot's shard array (`escrow_shards_bytes()`) and read snapshot
bucket tables (`lookup_charged_bytes`) are charged on registration / Phase-2 quiesce pre-allocation
and refunded immediately via `EscrowSlot::release_shards()`, `publish_read_snapshot_after_quiesce`,
and `publish_read_snapshot_shrinking` on quiesce, tree drop, `forget_escrow_history`, or
`EscrowState::drop` (without affecting pre-quiesce / pre-drop `value_at` reads). Both
`read_point_under_escrow` (zero-allocation non-escrowed row decode) and AMAC batch paths
(`read_rowid_point_batch_in_burst`, `read_rowid_point_batch_fast`) pin one `Arc<EscrowReadTree>` per
batch and apply escrow column overlays post-seqlock validation without falling back to row-at-a-time
execution. `contention_shard_count()` is cached once per process in a `OnceLock<usize>` using
`checked_next_power_of_two` so budget charges and refunds remain invariant under dynamic CPU
affinity or cgroup quota changes. The transaction holds each reservation as
`(slot: EscrowSlotId(u32), shard: u32, delta: i64)` in `Txn::escrow`
(`SmallVec<[EscrowEntry; 4]>`, still 16 bytes/entry = one 64-byte line) and logs one
`Op::EscrowAdd { tree, key, col_idx, delta }` in its `RedoBuf`; `Savepoint::escrow_len` lets
`ROLLBACK TO SAVEPOINT` give back exactly the reservations taken after it, as `ROLLBACK` and a
dropped transaction give back all of theirs.

**Bounded Bamboo predecessor settlement (`BambooCoordinator`).** When early write-lock retirement
creates a commit-dependency graph (`retire_early`), each `Node` tracks its positive redo
`commit_ts` (recorded once via `record_committed`, refusing `0` and duplicates with
`InvalidArgument`) and a monotonic transitive `max_dep_ts` watermark propagated iteratively across
dependents (`record_committed`, `max_dep_ts`). Advancing the durable redo watermark
(`advance_durable_watermark(durable_ts)`) transitions the entire covered topological chain to
`Phase::Durable` and detaches dependents in one iterative Kahn wave (`settle_covered_wave`),
waking all blocked `await_predecessors_durable` waiters simultaneously — eliminating serial
multi-flush daisy-chains while retaining each settled `Phase::Durable` entry until its owner
explicitly retires it via `mark_durable` (`register` refuses with `MemoryBudget` while
`nodes.len() >= capacity` rather than evicting live owners, preventing spurious
`NoSuchTransactionID` and `TxnId` ABA reuse), refusing `notify_abort` and `retire_early` on
already-durable transactions with `TxError`, and cascading running-predecessor aborts immediately. Independent commutative escrow deltas on the same hot row hold no predecessor edges
against each other and never wait on each other's durability.

**Wire format.** `kind = 8`: `tree` (`u64`), `8`, `key_len` (`u32`) + `key`, `col_idx` (`u16` LE),
`delta` (`i64` LE): `13 + key_len + 10` bytes (`redo::escrow_add_encoded_len`).

**Commit and snapshots.** A transaction holding reservations commits under the exclusive publish
lock (the `Custom` target; the parallel `RedoFast` path refuses one), and its deltas settle at its
commit timestamp `ts` before `ts` is visible. It is a writer even when it changes no row: its
reads are validated (Precision, OCC, SSI) and a schema change since it began refuses it
(`SchemaConflict`). Its write set holds every row it holds a reservation on, read from its
`Op::EscrowAdd` records (`Versioned::sorted_write_set`): blind deltas commute, so escrow writers
that read nothing (pgbench's `UPDATE ... SET bbalance = bbalance + $1`) never conflict with each
other, while a transaction that read an escrowed row (`VTree::read`, a span read covering it, or
`Versioned::escrow_value`, which keeps a point read unless the transaction is validated by snapshot
isolation and takes no SIREAD locks) meets a concurrent delta's commit as it would a put of the
row: Precision and SSI through the kept write set (an `rw` antidependency either way round), OCC
through the slot's newest commit timestamp, for a point read (`Versioned::escrow_moved_since`)
and for a span read, including points a tight budget widened to a span
(`Versioned::escrow_span_moved_since`), in `occ_pinned`. Kept commits are charged to the budget and given
back by the next publish or collection once no open transaction began before them. Before it is logged,
under that lock, every reservation is checked to commit (`Versioned::check_escrow_commit`: the
slot holds as many, and nothing newer than the last commit); a settlement refused after that is a
broken invariant, returned without making `ts` visible and without rolling the logged commit back.
Each slot keeps `(commit_ts, delta)` for every commit newer than the oldest open snapshot, under
the lock `committed` moves under: a snapshot taken at `start` reads
`committed - sum(delta : commit_ts > start)` (`EscrowSlot::value_at`), so REPEATABLE READ and
SERIALIZABLE read the exact value at their start, and a READ COMMITTED statement, renewed, the
newest; a transaction adds the deltas it holds on that store (read your writes), summed exactly
and refused with `22003` outside the column's domain. Each slot's history buffer charges its exact allocated backing capacity
(`deltas.capacity() * 16` bytes) to the budget before growing via `try_reserve_exact` (CLRS §17.4
doubling with exact-fit fallback on tight budgets), so a commit never allocates and zero capacity
slack goes uncharged. Collection forgets every entry at or below the low watermark, contracts the
history buffer as a head shard does (CLRS §17.4.2: to twice what it holds once a quarter full or
less, to nothing when empty), and refunds the exact freed capacity bytes; dropping the store frees
every history buffer and refunds all remaining capacity. A `start` older than what was forgotten
is refused, never answered stale. A column registered after commits starts its history at the
newest visible commit, so a snapshot older than its registration is refused the same way.

**General writes, quiescing, and drops.** A row's cell holds its registered value while active, not
the value the slot holds: a general put of an active escrowed row would write that stale value back
over every committed delta, and a delta committed after a general removal would leave recovery no
row to replay it on. So at the low-level `Database` API, a row with active escrow columns refuses
general writes and row locks (`Versioned::refuse_escrowed_write` under the gate
`register_escrow_column` takes exclusive in `Database::put`, `remove`, `lock`, `put_on_vtree`,
`put_if_absent_on_vtree`, `put_sorted_fresh_rowid_batch`, and buffered commit flushes) with
`InvalidArgument`. Before issuing a general write or row lock from SQL, `Switch` quiesces either
the target row (`Database::quiesce_escrow_row`, for `PointUpdate`/`PointDelete`) or the target tree
(`Database::quiesce_escrow_tree`, for VDBE write cursors and `Switch::clear`), and
`Database::keep_columns` quiesces the target tree under `gate.write()` before installing a
`COLUMNAR` copy feed:

- **Quiescing protocol (`Versioned::quiesce_escrow_*`, `VTree::materialize_escrow_row`).** Under
  `Database::gate.write()` (after `settle_seals_gate_held`), quiescing marks each active row
  `quiescing = true` under `EscrowState::keys.write()` (so concurrent `escrow_add` fails cleanly
  with retryable `WriteWriteConflict`), rejects with retryable `WriteWriteConflict` if any
  transaction currently holds a reservation on any of the row's slots (`EscrowSlot::held() > 0`),
  snapshots each slot's committed value and `effective_ts = max(slot.newest_commit())`, folds the
  patched record into the B-link cell stamped directly at `Committed(effective_ts)` (pushing the
  pre-registration cell onto `UndoSlabBank` whenever any delta committed after registration,
  including net-zero `+d/-d` pairs), moves the slot metadata into `EscrowTree::quiesced` until
  `low_watermark >= effective_ts` (so open pre-quiesce snapshots with `reg_at <= start <
  effective_ts` still walk the undo chain and overlay `slot.value_at(start)`), and removes the
  active entry so subsequent general writes proceed cleanly and renewed contention can re-promote
  the row later. Because the materialized cell carries `effective_ts` rather than a fresh synthetic
  commit timestamp, an explicit `REPEATABLE READ`/`SERIALIZABLE` writer opened after the last
  committed delta suffers no spurious conflict, while one opened before a later committed delta
  still observes the true `WriteWriteConflict`; recovery stays exact with zero extra redo sync.
- **Snapshot-exact read overlay.** `Switch::escrow_overrides_for_row`,
  `Switch::read_escrow_column_current`, and `Switch::read_escrow_overrides_current` overlay both
  active and pre-quiesce (`EscrowTree::quiesced`) escrow columns across `DirectPlan::PointSelect`
  and VDBE `Insn::Column`, `Insn::ColumnRange`, and `Insn::RowData`, while suppressing
  `leaf_batch_plan` and VDBE scan JIT per escrowed tree (`PreparedProgram::touches_escrowed_tree`).
- **Per-tree column copies (`columns.rs`, `Database::whole_from_redo_for_trees`).**
  `whole_from_redo_for_trees` skips `OpRef::EscrowAdd` for trees without a kept column feed and
  refuses `OpRef::EscrowAdd` only when the delta's own tree has a kept column feed. Likewise,
  `Database::register_escrow_column` refuses only a tree that currently has a kept column feed,
  allowing unrelated tables to use escrow and `COLUMNAR` copies concurrently in the same database.

A tree's drop is refused `Busy` while a transaction holds a reservation on one of its rows
(`Versioned::open_changes`); as the drop is marked, before its timestamp publishes and under the
same hold of the pending drops (`DropReady::mark`), its slots are retired (`EscrowSlot::retire`):
a reservation or a commit on one is refused `SchemaConflict` (the refused commit's reads' charge
given back), so no `Op::EscrowAdd` is ever logged after the tree's `Op::Dropped`. Its rows stay in
the registry marked with the drop's timestamp while a snapshot begun before the drop is open: that
snapshot reads their escrow values, as it reads the tree, and its OCC validation still sees their
deltas; a snapshot begun at or past the drop is refused them, as it is the tree
(`Versioned::escrow_value` asks the tree). They leave the registry, their charge given back, once
the low watermark reaches the drop (`Versioned::reclaim_dropped_trees`), which collection runs for
while any dropped tree's rows or quiesced rows remain. Recovery refuses as `Corrupt` a delta naming
a chunked row or growing a row to its cell's overflow length (`overflow::inline_len`), which
registration never admits.

**Recovery.** A row's cell keeps the value its escrow column held when registered; the slot holds
every delta since. A checkpoint at `T` (§7) therefore lists each escrowed row whole in its
corrections (`Versioned::escrow_corrections`, asked under the checkpoint's exclusive gate, so no
commit publishes while it runs): the row's version as of `T` (its listed correction, or its cell),
each escrow column set to `EscrowSlot::value_at(T)`, every delta committed at or before `T`. Recovery
(§8) applies the list over the pages and replays only the records after `T`, each `Op::EscrowAdd`
adding its delta to the row's integer column (`VTree::apply_plain`). Each delta is applied once:
the ones at or before `T` are in the list's row, the ones after are in the records replayed. The
patch (`escrow_bamboo::patch_record_int_column`) reads and rewrites one integer column of a SQLite
record (<https://www.sqlite.org/fileformat2.html#record_format>). The column takes the smallest
serial type that holds the new value (8 and 9 for 0 and 1, then 1 to 6), as the engine's record
writer would choose. The header size is re-encoded for the header's new length, and every other
column's bytes are kept. A row that is missing or removed, a column past the record's last, a
column that is not an integer, and a delta that overflows are refused with `Corrupt`, so recovery
fails closed and never writes a wrong row. Escrow commits take the logged path's `Custom` publish,
never its parallel fast path.

**Falsified by.** A run of concurrent escrow transactions with savepoint rollbacks whose final
value differs from the sum of the deltas its threads committed, or that leaves `floor`, `ceil`
and `committed` apart once every transaction ends (`versioned_escrow_commitdep.rs`); a snapshot
reading a value other than the one at its start while later escrow commits land; a record patch
whose bytes differ from the engine's own record of the same values; or a durable run of escrowed
deltas across checkpoints and power cuts whose recovered row is not the record of the initial
value plus every committed delta, once per delta
(`durable_escrow_deltas_recover_exactly_across_checkpoints_and_power_cuts`).

### 16.7 Explicit-transaction fast point lookups and single-snapshot staged batch streaming (`W3-1`)

**Decision.** Single-table integer point lookups (`PointLookupRoute::Rowid` and
`PointLookupRoute::UniqueIntIndex` via `UniqueIntBe8`) bypass the VDBE inside explicit and
pipelined `BEGIN` transactions across `Statement::try_stream_point_fast`, `Statement::step`, and
the new batched APIs `Statement::try_stream_point_batch_fast(&mut self, keys: &[i64], visit_row)`
and `Statement::try_stream_point_batch_fast_in_burst(&mut self, burst: &ReadBurstGuard<'_>, keys: &[i64], visit_row)`
(`AC-NS.2.1`, `T-NS.2.6`, `T-T1.3.1`).

- **Explicit transactions (`Switch::read_rowid_point_in_txn`, `Statement::fast_point_tx_mode`).**
  Clean transactions with `auto_commit == false`, `tx_state` in `{None, Read, Write {
  schema_did_change: false }}`, no active sibling write (`n_active_writes == 0`), no pager write
  lock, no DDL/escrow/buffered-write/unsealed-renewal state, and matching `schema_cookie` (checked
  before and after snapshot resolution) read directly against the active `Txn`'s pinned snapshot
  (`snap.own = Some(txn.id)`). Statement #1 after `BEGIN` (`TransactionState::None`) atomically
  opens the pager read (`Switch::pager_read_begins` + `Pager::begin_read_tx`) and `ActiveTx::Txn`,
  rolling both back if eligibility declines or an interrupt fires before publishing
  `TransactionState::Read`. Because DML (`INSERT`/`UPDATE`/`DELETE`) and `ROLLBACK TO SAVEPOINT`
  mutate `VTree` in place under `Writer::Open(txn.id)`, `VTree::read_value_fast` observes own
  writes and savepoint rollbacks identically to VDBE; after `ROLLBACK TO SAVEPOINT` (which bumps
  `prepare_context_generation`), the next run reprepares once and resumes 0-instruction reads.
  Under `Validation::Precision` and `Validation::Ssi` (`txn.tracks_reads() == true`), every lookup
  records exact `Versioned::keep_point` entries (table key for `Rowid`; index key always plus
  resolved table rowid on hit for `UniqueIntIndex`). Under deferred sync (`SyncMode::Deferred`) and
  `SyncMode::Off`, every read advances `last_dependency_ts` / `unflushed_external_ts` via
  `Switch::read_at(seen)` identically to VDBE.
- **Per-lookup bookkeeping (`CP25-FIX-1-S4`).** A fast lookup counts itself in the connection's
  metrics with one relaxed atomic add, to `fast_point_hits` or `fast_point_misses`;
  `AtomicConnectionMetrics::read` folds the two into `total_statements`, `btree_seeks`,
  `btree_table_seeks`, `rows_read` and `max_rows_read_per_statement` as the VDBE counts a run.
  `Switch::read_at` raises `last_read_snapshot_ts` (written only there, only upward) only when the
  read's snapshot is newer, so reads at an unchanged durable watermark make no read-modify-write.
- **Single-snapshot staged batch lookups (`Statement::try_stream_point_batch_fast`,
  `Statement::try_stream_point_batch_fast_in_burst`, `blink::Tree::route_batch_u64` +
  `probe_routed_u64_with`, `Switch::read_rowid_point_batch_fast`,
  `Switch::read_rowid_point_batch_in_burst`).**
  A batch of parameterized `i64` keys (strictly requiring a single parameter bound at `?1`/`$1`,
  `IntOperand::Param(1)` with `parameters_count() == 1`, cleanly declining sparse `?2`/`$2`
  statements to `Ok(None)`) executes under a single `start_root_statement` and a single
  pinned snapshot (leased durable/latest slot in autocommit, active `Txn` snapshot in explicit
  transactions, or directly on an existing `ReadBurstGuard` via
  `try_stream_point_batch_fast_in_burst` with zero publish locks, zero redo flushes, and zero
  per-batch snapshot pinning even while undurable concurrent writes are in flight) in fixed-stack
  waves bounded by `blink::batch_wave_width()` — hardware-derived from
  `MachineProfile::current().l1d_bytes / (2 * page::PAGE_SIZE)` (falling back to
  `os_page_bytes / page::PAGE_SIZE` when L1D is unreported, clamped to `1..=MAX_BATCH_WAVE` where
  `MAX_BATCH_WAVE = page::PAGE_SIZE / size_of::<WaveRoute>()`; `CLAUDE.md §5`). Each wave
  validates `root()` / `inner_epoch` once, checks both `is_interrupted()` and any armed
  `query_deadline` before executing, prefetches cached `FastInnerPage::{sep_keys, sep_children}`
  level-by-level via safe `prefetch::prefetch_read`, probes hinted seqlock leaves (handling both
  unversioned and committed inline-stamped cells directly, propagating `FrameId` hints across
  same-leaf keys, and dropping latches before invoking visitors), and falls back per key to
  `VTree::read_value_fast` / `Database::join` for MVCC chains, own writes, or overflow rows with
  zero steady-state heap allocations on non-overflow batches and zero new `unsafe`. On every
  `RoutedProbeOutcome::Absent` (for rowid, index hop-1, and table hop-2), `VTree::needs_graveyard(
  snap.start)` is loaded strictly AFTER the leaf observation (matching `VTree::read_value_fast`,
  zero extra work on hits), so concurrent `DELETE` + GC tombstone evacuations landing mid-batch are
  always served from the graveyard under the batch's single pinned snapshot. Durability bookkeeping
  (`Switch::read_at` and, at `SyncMode::Off`, `Database::record_unflushed_external`) is recorded for
  the batch snapshot right before the first `on_row` callback (and on completion for all-miss
  batches), so a mid-batch visitor refusal, interrupt, timeout, or SSI abort never omits durability
  dependencies for rows already handed to the caller (`T-T1.3.1`). For `UniqueIntIndex`, each wave
  stages Hop 1 (`index_tree` sweep) -> single `shared.lock()` batch `keep_point` when
  `tracks_reads` -> Hop 2 (`table_tree` sweep) while streaming columns in strict `(key_idx,
  col_idx)` order. Quiet-host release timings are recorded under `bench/` per `CLAUDE.md §7`.

**Falsified by.** Any explicit-transaction point lookup (`rowid` or `UniqueIntBe8`) across SQLite
or Postgres dialects and `{ReadCommitted, RepeatableRead, Serializable}` that diverges from VDBE
results (including mid-batch `DELETE` + GC graveyard evacuation), misses an SSI/Precision
write-skew conflict, leaks an open pager/storage transaction or silently drops a rollback error on
fallback or interrupt, fails to advance `last_dependency_ts` / `unflushed_external` on deferred or
`SyncMode::Off` commits (including mid-batch visitor refusal), ignores an armed query timeout
across multi-wave batches, allocates heap bytes in steady state, or executes `> 0` VDBE
instructions across warm explicit-txn / batch runs (`versioned_fast_point_paths.rs`,
`switch.rs`).

### 16.8 Planner-IR Unified `DirectPlan` and Contention-Triggered Auto-Escrow (`W3-2`)

**Decision.** Point OLTP statements across both SQLite 3.54.1 (`Rowid` primary keys) and
PostgreSQL 19.0 (`UniqueIntBe8` primary keys and lowered `pg_proc_176/177/180/181/463/464`
arithmetic calls) compile directly from validated planner/AST IR into a single unified
`DirectPlan` enum (`crates/engine/translate/direct.rs`, attached to `Program::direct_plan`)
instead of scraping emitted VDBE bytecode (`rowid_point_lookup.rs` retired; `AC-NS.2.1`,
`T-NS.2.6`).

- **Planner-IR classification (`DirectPlan`).** Five variants cover single-table OLTP point
  operations when the table has no triggers, foreign keys, materialized-view dependencies,
  generated columns, `RETURNING`, `ON CONFLICT` upserts, `AUTOINCREMENT`, CTEs, subqueries, or
  secondary/partial/expression indexes (any unsupported feature returns `None` and executes on the
  standard VDBE with zero divergence):
  1. `PointSelect`: single-table `Rowid` or 2-hop `UniqueIntBe8` point `SELECT` (subsuming
     `RowidPointLookupPlan`), reading directly with escrow column overlay support.
  2. `CommutativeDeltaUpdate`: single-column integer delta `UPDATE` (`SET col = col +/- d` or PG
     `pg_proc_177/181/463/464`) classified via `escrow_bamboo::classify_escrow_update` with exact
     `WHERE` and `CHECK` bounds and `IntDomain::{Int4, Int8}` range checking (`22003` on PG; float
     promotion fallback on SQLite).
  3. `PointUpdate`: single-row PK-only `UPDATE` over literal, bound-parameter, or `col +/- delta`
     assignments (simultaneous SET evaluation, exact direct `-9223372036854775808` -> `INTEGER`
     `i64::MIN` parity with VDBE, column affinity, `STRICT`, `NOT NULL` `23502`, and PG
     `INT2`/`INT4`/`INT8`/`BPCHAR` coercion).
  4. `PointDelete`: single-row PK-only `DELETE` on `Rowid` or `UniqueIntBe8` (atomic table +
     index removal under a statement savepoint in explicit transactions).
  5. `PointInsert`: single-row `INSERT INTO t [(cols...)] VALUES (...)` with lock-free
     `RowidAllocator` auto-rowid allocation (lazily seeded once from committed max rowid with no
     SSI tail range read), explicit rowid and `UniqueIntBe8` duplicate-key checks (`23505` /
     `UNIQUE constraint failed`), exact direct `-9223372036854775808` `INTEGER` literal/default
     parity, and atomic table + index insertion. An explicit rowid is checked and written in one
     descent through the statement's held tree (`Database::put_if_absent_on_vtree`, the VDBE's
     check-and-insert); when the leaf may hold the key, the insert falls back to the probe and
     the put, so duplicate refusal, blind-write renewal and SSI tracking are unchanged.
- **Unsealed lazy-seal for autocommit single-key RMW (`Opening::AutocommitUnsealed`, `W4-B1b`).**
  Autocommit single-key writes — all four write variants of `DirectPlan` (`PointInsert`,
  `PointUpdate`, `PointDelete`, `CommutativeDeltaUpdate`) and eligible single-cursor,
  strictly forward-branching (zero-loop) rowid-table VDBE `UPDATE`/`DELETE` programs
  (`vdbe::writes_unsealed_single_key`, fail-closed for multi-key scans, secondary indexes,
  triggers, FKs, subqueries, functions, `blob_io`, and explicit transactions) — open as
  `Opening::AutocommitUnsealed` (`Clock::begin_with_scratch_unsealed` / `rebegin_in_place` with
  `skip_seal = true`), skipping the 32-shard exclusive `ShardedGate::write()` stop-the-world seal
  at begin. Every single-key lookup (`Switch::direct_get_checked_on`, `VersionedCursor::seek_rowid_exact`,
  `Switch::direct_insert_probe_on`) probes `VTree::get_into_checked(..., check_unsealed: true)`
  (checking cells, inline writers, version heads, undo tops, and graveyard deletes) and lazily
  seals + renews at most once (`Clock::renew`) ONLY when the probed key actually encounters a
  committed version or delete newer than `txn.start`. On 2-hop `UniqueIntBe8` routes, Hop 1's
  `keep_point(index_tree)` is deferred until Hop 2 settles so `Txn::takes_unsealed_renewal()`
  remains true across both hops and a Hop 2 renewal restarts cleanly from Hop 1 at the single
  renewed snapshot; on `PointDelete` with `UniqueIntBe8`, point reads are recorded in write order
  (`table_tree`, `index_tree`) so commit-time FWW subsumption prunes both for parallel commit even
  under `SERIALIZABLE`. Disjoint autocommit single-key `INSERT`/`UPDATE`/`DELETE` traffic across
  cores therefore acquires **zero** `ShardedGate::write()` locks while preserving exact
  linearizability, SSI/Elle serializability, graveyard visibility, and `SyncMode::Full` /
  `durable_published()` durability (including `held_parallel_commit` and 0-row `end_unwritten`
  fences).
- **The transaction a direct write opens (and deferred snapshot scope).** Inside an explicit
  transaction with none open yet, a direct write opens it as `Opening::InTransactionWrite`
  (`Switch::begin_direct_write_txn`), as the VDBE's statement savepoint does
  (`Switch::begin_statement`). At `SyncMode::Deferred`, pinning `durable_published` when no
  undurable read floor holds (`Switch::needs_latest_statement_snapshot`) is scoped strictly to
  clean explicit `Level::statement_snapshots` (`READ COMMITTED` / `READ UNCOMMITTED`) openings
  (`Opening::InTransactionWrite`, clean read-only `Opening::InTransaction`) and `Switch::renew`
  renewals, so their answers wait on no other session's flush (`docs/design/postgres.md` section
  12). Ordinary deferred cursor reads outside explicit `READ COMMITTED` — including SQLite default
  (`level: None`) autocommit and explicit `BEGIN` scans, `REPEATABLE READ`, `SERIALIZABLE`, and
  autocommit scans — take the latest published snapshot (`Switch::needs_latest_snapshot`) and record
  a durability dependency above `durable_published`, matching `Switch::read_rowid_point_fast` and
  `Switch::own_snapshot`; only engine-chosen clean point read bursts (`Switch::begin_read_burst`)
  explicitly pin `durable_published` with zero flushes across modes when no undurable floor holds.
- **Automatic zero-knob contention-triggered escrow (`Switch::execute_direct_delta_update`).**
  Cold rows execute as 0-VDBE B-link delta patches (`escrow_bamboo::patch_record_int_column` +
  `Database::put`), avoiding `gate.write()` stalls and slot exhaustion on cold account tables.
  `Versioned` is the single source of truth for active and quiesced escrow registrations (no
  duplicated shadow map on `Storage`). When a `CommutativeDeltaUpdate` encounters real write
  contention (`WriteWriteConflict` or PostgreSQL `RowTaken`), `Switch` lazily enables `EscrowTable`
  with hardware/OS-page-derived capacity (`lanes * (os_page_bytes / size_of::<EscrowSlot>())`,
  halving on `MemoryBudget`) and attempts `Database::register_escrow_column_if` under a
  `Storage::escrow_transition` mutex plus an atomic Dekker check inside `EscrowState::keys.write()`
  (`SeqCst` `active_rows` vs `general_write_pins`, skipped only when THIS target tree has a kept
  `COLUMNAR` feed via `Database::has_column_feed(tree)` or an active general-write pin in
  `general_write_pins`, so no slot is ever published while pinned). If the conflicting writer
  already committed, registration succeeds immediately and autocommit / `READ COMMITTED` statements
  execute `Versioned::escrow_add` without aborting; if the conflicting writer is still open, a
  bounded `PendingEscrowPromotion` is queued and drained in `Switch::end` immediately after the
  holder finishes. `Storage::escrow_direct_hits()` increments strictly on committed escrow
  reservations inside `Switch::end` (never on refused commits or rollbacks). Recording
  `Storage::escrow_registered_at` in `has_undurable_read_floor` and requiring
  `txn.start >= registered_at` before admitting `escrow_add` guarantees that every transaction
  holding an escrow reservation has `txn.start >= history.floor`, while snapshots predating
  registration read exact pre-registration MVCC versions from the B-link tree.
- **Seamless SQL quiescing and re-promotion (`Switch::quiesce_escrow_row_for_write`,
  `Switch::prepare_general_write_tree`, `CursorIntent`).** Cursor opens distinguish
  `CursorIntent::ReadOnly` (read-only statements), `CursorIntent::ReadInWriteStmt` (`OpenRead`
  cursors inside write statements such as `INSERT INTO dst SELECT ... FROM src`, scalar subqueries,
  or `CREATE INDEX` table scans, which join the write transaction's snapshot and read through the
  escrow overlay without pinning or quiescing the read-only source tree), and
  `CursorIntent::WriteTree` (`OpenWrite` cursors — always routing versioned `Cursor::Dyn` through
  `CursorIntent::WriteTree` even when upgrading an existing same-`root_page` read cursor — for
  `UPDATE`/`DELETE`/`RETURNING`/`FOR UPDATE`/`WHERE id IN (...)`/`ALTER TABLE` rewrites,
  `Switch::clear`, or zone-map scans). Pre-enable VDBE general writers record a core-local shard
  count (`Storage::unpinned_write_shards`) paired `SeqCst` with `Storage::escrow_enabled` so the
  first-time lazy `enable_escrow` transition waits for in-flight unpinned general writers before
  registering any slot (zero shared cache-line writes on non-escrow workloads). Once escrow is
  enabled, before any non-commutative general write (`PointUpdate`, `PointDelete`, `PointInsert`,
  `CursorIntent::WriteTree`, `Switch::clear`, or `Database::keep_columns` building a `COLUMNAR` copy
  on that tree), `Switch` pins the tree in `general_write_pins` BEFORE checking
  `{tree,row}_has_active_escrow` (unpinning cleanly on drop/early-return/commit via
  `PinnedWriteTreeGuard` and `Switch::end`) and quiesces any active escrow row/tree via
  `Database::quiesce_escrow_{row,tree}` (§16.6). If an escrow holder still has
  an open reservation, the general writer receives a clean retryable `WriteWriteConflict` (never
  `InvalidArgument`), and self-conflicting escrow holders mark `EscrowTree::quiesce_pending`
  directly on the tree's registry entry (bounded by `EscrowTable::capacity()` with zero separate
  queue and zero silent drops) to drain immediately in `Switch::end`; once quiesced, the general
  write succeeds normally, pre-quiesce readers keep exact snapshot isolation via
  `EscrowTree::quiesced`, and renewed delta contention re-promotes the row automatically.
- **Snapshot-exact escrow read overlay across both fast and VDBE paths.** Because `VersionedCursor`
  reads cells holding pre-registration values (`§16.6`), `PointSelect`
  (`Switch::escrow_overrides_for_row`) and VDBE scans/aggregates/transfers
  (`overlay_vdbe_escrow_column` after `Insn::Column`/`Insn::ColumnRange`,
  `overlay_vdbe_escrow_row_data` after `Insn::RowData`, plus per-tree `leaf_batch_plan` suppression
  via `PreparedProgram::touches_escrowed_tree` and scan-JIT ineligibility on `Rewind`/`Last`/
  `SeekGE` for escrowed trees) overlay active and pre-quiesce snapshot/own-write escrow values via
  `Versioned::escrow_overrides_for_snapshot` / `Versioned::escrow_column_override_at` (while
  non-escrowed tables keep full `leaf_batch` and burst-read acceleration). This costs one `Acquire`
  load when escrow is inactive and preserves exact MVCC visibility, savepoint rollbacks, and SSI
  `keep_point` tracking when active.

```mermaid
flowchart LR
    SQL["SQL AST + Planner IR"] --> DP{"DirectPlan?"}
    DP -->|No| VDBE["Standard VDBE + per-tree escrow overlay & quiesce"]
    DP -->|PointSelect| PS["0-VDBE PointSelect + escrow overrides"]
    DP -->|PointUpdate / Delete / Insert| DML["0-VDBE Direct B-link DML + row quiesce"]
    DP -->|CommutativeDeltaUpdate| REG{"Slot active?"}
    REG -->|Yes| ESC["Versioned::escrow_add (lock-free, 0 VDBE)"]
    REG -->|No| BL["0-VDBE B-link patch_record + put"]
    BL -->|Conflict / RowTaken| PROMO["Lazy enable_escrow + register_escrow_column / queue on Switch::end"]
    PROMO --> ESC
    ESC -->|General write / COLUMNAR build| QUIESCE["Database::quiesce_escrow_row / tree -> materialize at effective_ts"]
    QUIESCE -->|Renewed contention| PROMO
```

**Falsified by.** A 32-thread `tpcb` run against 1 hot branch and 10 tellers across SQLite or
PostgreSQL whose committed sums diverge (`SUM(bbalance) != SUM(tbalance) != SUM(abalance) !=
SUM(delta)`), whose `pgbench_history` count drops a committed transaction, whose 5 statements
execute `> 0` VDBE instructions, whose commit-counted `Storage::escrow_direct_hits()` remains `0`
(or increments on rollback/refusal), or whose sums diverge after closing and reopening from disk;
any promoted escrowed row failing with `InvalidArgument` on ordinary `UPDATE`, `DELETE`, `FOR
UPDATE`, `RETURNING`, `WHERE id IN (...)`, `CREATE INDEX`, `ALTER TABLE`, `DROP TABLE`,
`INSERT ... SELECT *` (`Insn::RowData`), or `COLUMNAR` copy creation, failing to return retryable
`WriteWriteConflict` while an escrow holder is in flight, breaking pre-quiesce snapshot isolation
(including across net-zero `+d/-d` deltas), or failing to re-promote on subsequent contention;
escrow on one table breaking or being broken by a `COLUMNAR` copy or suppressing `leaf_batch` on an
unrelated table; direct SQLite `-9223372036854775808` storing `REAL` instead of `INTEGER i64::MIN`;
sparse `?2`/`$2` point batches failing to decline to `Ok(None)`; `try_stream_point_batch_fast_in_burst`
issuing redo flushes or diverging under concurrent undurable writes; or any differential VDBE oracle
(`ForceVdbeGuard`) divergence (`crates/engine/tests/direct_plan_oltp.rs`,
`crates/engine/tests/versioned_fast_point_paths.rs`,
`crates/engine/tests/versioned_escrow_commitdep.rs`).

### 16.9 Unified HTAP Columnar Auto-Rent, Lifted Scan Barriers, Transaction Overlays, and `RPT+` Bloom Pushdown (`W4-B6a`)

The HTAP columnar layer (`storage/versioned/columns.rs`, `columns/scan.rs`, `columns_sql.rs`, `translate/optimizer/{access_method.rs,mod.rs}`, `vdbe/{bloom_filter.rs,builder.rs,execute.rs,mod.rs}`) accelerates analytical scans, projections, expressions, and multi-way joins across both SQLite 3.54.1 and PostgreSQL 19.0 on one unified path without requiring `COLUMNAR` DDL:

1. **Budget-Bounded 2-Competitive Auto-Renting Without `COLUMNAR` DDL:**
   - Regular non-`COLUMNAR` versioned tables track full-table scans via `Copies::for_statement(..., auto_rent: true)` (for `Insn::MorselAggregate` scans) and `ColumnarCursorWalk::Renting` -> `Copies::record_full_scan_rent` (for standard VDBE `Rewind`/`Next { fullscan: true }` scans under `ParallelMode::Off`, including copy-and-patch JIT loops finishing at `VdbeResume::AfterNext` in `vdbe/copy_patch.rs`).
   - Rent-or-buy follows Karlin, Manasse, Rudolph & Sleator (1988) 2-competitive ski-rental (where one full-table row scan equals one copy build): scan 1 inserts `tree` into `Copies::rented` and reads rows directly; scan 2 buys the copy via `db.keep_columns` and builds its first generation in `upkeep` cut to hardware L1d-derived granules (`l1_granule_rows = l1d_bytes / size_of::<Cell>()` from `MachineProfile::current()`, zero picked constants, with `refine_sizer` guarded to `old_blocks == 1`). Pure OLTP PK point lookups (`WHERE id = ?`) never run full-table `Rewind`/`Next { fullscan: true }` loops, so they never auto-rent and add zero idle RSS. Plain tables with active or quiesced escrow entries (`db.v.tree_has_escrow(tree)`) or transactions holding escrow (`Txn::holds_escrow()`) decline auto-rent cleanly without acquiring `gate.write()` or quiescing escrow.
   - Every auto-rented copy is charged against the shared `MemoryBudget` / `Source` (`QUEUE`, `BLOCKS`, `CACHE`, `OVERLAY`, `ZONE_MAPS`), bounds its `Feed` queue strictly by the copy's rebuild byte cost (`max(read.bytes, granted, PAGE_SIZE)`), and evicts cleanly without refusing foreground writes: overflowing the rebuild cap abandons the feed immediately inside `Feed::offer` (outside `Feed::queue` lock via `CopiesInner::evict_abandoned_tree` and post-commit `VDatabase::drop_abandoned_columns`), `whole_from_redo_budgeted` filters to active `kept_trees` and degrades to `Feed::mark_lost` on `MemoryBudget`, and `CopiesInner::evict_auto_rented_on_pressure` (registered per `Source` identity via `memory::register_pressure_evictor` and invoked by foreground `MemoryBudget` refusals via `memory::reclaim_pressure_for`) reclaims idle auto-rented copies before any foreground write takes a `MemoryBudget` refusal. `Copies::resident_tables` keeps `plan_hint` and `has` lock-free when no copies exist.
   - `translate/optimizer/access_method.rs::consider_columnar_scan` and `translate/optimizer/mod.rs` lift the `!btree.columnar` gate for aggregates and multi-table joins (while preserving secondary-index seeks for single-table non-aggregate selective lookups), exposing `AccessMethodParams::ColumnarScan` to the DP join optimizer once a resident exact copy exists.

2. **Lifted `Skip::{Rows, Body, Join, Transaction}` Barriers:**
   - **`Skip::Rows` & `Skip::Body`:** `columns_sql::read_body_or_rows` (under `Insn::MorselAggregate`) and `ColumnarCursorWalk::Scanning` (under standard VDBE `Rewind`/`Column`/`ColumnRange`/`RowId`/`Next`, prevalidated once at program build time in `PreparedProgram::columnar_walk_plans` against an exhaustive `insn_touches_cursor` allowlist declining generated/default columns, nested inner loops, `Gosub`/`Yield`, and out-of-loop cursor accesses) serve general projected row streams, `ORDER BY`/`LIMIT`, and arbitrary expression/`CASE` bodies directly from columnar granules. `ColumnarCursorWalk::try_open` records `db.v.keep_read(txn, tree, None, None)` eagerly while holding the `Txn` lock so early `Statement` drop or `Statement::reset()` preserves full `SERIALIZABLE` SSI tracking.
   - **`Skip::Join`:** `columns_sql::read_join` evaluates multi-way inner joins iteratively using an explicit `O(joins.len())` depth-first cursor stack (`Vec<(&[usize], usize)>` + single reusable `joined` row buffer charged to `MemoryBudget`, zero intermediate cross-product cloning, zero recursion), building memory-bounded hash tables and RPT+ cascade `BloomFilter`s in reverse join order sized strictly from `bloom_filter_rate_saving` (pricing exact saved probe-column materialization plus hash lookup `probe_cols * cpu_cost_per_row + hash_cpu_cost + hash_lookup_cost`) and remaining `budget / remaining_links` (zero picked constants), ordered by smallest build side first, with direct-body column projection (`probe_wanted`) so downstream build filters prune upstream build and probe scans directly inside `columns/scan.rs`. `translate/parallel.rs::{shape_join, shape_chain}` push single-table literal, `BETWEEN`, and bound-parameter (`INTEGER`/`TEXT`, matching PostgreSQL 19 `pg-analysis` lowering) predicates into per-table `MorselAggregateData::filter` / `MorselJoinData::filter`, and `vdbe/execute.rs::op_morsel_aggregate` binds `Predicate::Parameter` across both probe and join-link filters before execution so parameterized dimension filters prune build sides and enable direct-body Bloom pushdown without residual VDBE per-row evaluation. Build copies hit by `catch_up()` `MemoryBudget` refusals are evicted via `Copies::let_go`, and newly bought build copies complete `upkeep` after snapshot close. Standard VDBE joins under `ParallelMode::Off` likewise scan columnar copies through `ColumnarCursorWalk::Scanning`.
   - **`Skip::Transaction` (MVCC Uncommitted Write-Set Overlay):** `extract_txn_overlay(txn, tree, &budget)` exhaustively matches every `OpRef` variant from `OpIter::new(txn.redo_bytes())` (covering `INSERT`, `UPDATE`, `DELETE`, `SAVEPOINT`, and `ROLLBACK TO`; failing closed to `Skip::Transaction` when buffered writes, staged fresh trees, escrow deltas, pending DDL, structural tree ops, or `MemoryBudget` limits apply). `Columns::granules_with_overlay` charges overlay key, payload, and uncached granule bytes to both `Source` (`OVERLAY`) and `MemoryBudget`, merges those keys into the scan-local `skip` set, and reads authoritative MVCC versions through `At::get` (`txn.snapshot()` with `own = Some(txn.id)`) using schema-derived `reals` without mutating shared `Generation`, polluting `Cache`, or poisoning `ZoneMapCache`. Concurrent readers on other snapshots never observe uncommitted overlay rows. `OwnSnapGuard` guarantees non-borrowed `OwnSnapshot` handles close on every early error return.

3. **`RPT+` Semi-Join Bloom Filter Pushdown into `columns/scan.rs`:**
   - `vdbe::bloom_filter::BloomFilter` provides zero-allocation typed probes (`contains_i64`, `contains_f64`, `contains_text_str`, `contains_blob`, `contains_precomputed_hash`, plus composite key part hashers) matching `contains_value`/`contains_values` bit-for-bit.
   - `columns/scan.rs::{BloomPushdown, eval_bloom_mask_u64, select_granule_rows, scan_matching_rows}` applies pushed-down RPT+ Bloom filters (carrying per-key `Affinity` codes from `Insn::Affinity` to guarantee zero false negatives under SQLite type coercions) directly inside columnar granule scans BEFORE row materialization:
     - **Granule-level exclusion (`BloomPushdown::excludes`):** Empty build sides (`Store::NoKeys`), all-NULL key columns, and exact integer-preserving (`aff_keeps_int`) numeric granule summaries `[min, max]` disjoint from `BloomFilter::integer_range()` skip entire granules (`CopyCounts::bloom_skipped_granules`).
     - **SIMD + bitmask row pruning (`eval_bloom_mask_u64`):** Contiguous `Data::Int` vectors run 8-wide SIMD range pre-filtering (`cmp_words_i64`) followed by bitmask probing across `Int`, `Real`, `Text`, `Mixed`, and composite keys (`CopyCounts::{bloom_probes, bloom_rejects}`).
   - Both `columns_sql::read_join` (`MorselAggregate` path) and `vdbe/execute.rs::try_open_columnar_walk` (`PreparedProgram::columnar_walk_plans` + leading `StarProbes`/`Filter` path) feed `BloomPushdown` directly into `columns/scan.rs`.

4. **Deterministic Midway Integer `SUM` Overflow Parity (`c3_sum_midway_overflow`):**
   - `SumState::may_overflow_midway` checks `!matches!(self.in_order, Some(ExactInt::Exact(_)))` so any run that overflowed midway while finishing within `i64` (whether across parallel merge or fast sequential pilot granules) deterministically declines to the serial row path (`MorselError::Unsupported`) instead of spuriously raising `IntegerOverflow`. `Partial::contiguous_end` invalidates `in_order` whenever a parallel worker jumps across a granule gap in `Plan::fold`.

```mermaid
flowchart TD
    Q["SQL Query (SQLite / PG 19, Plain or COLUMNAR Table)"]
    Q --> MA{"Insn::MorselAggregate or Prevalidated Full-Scan Rewind"}
    MA -->|No Resident Copy & No Escrow| RENT["2-Competitive Copies::for_statement (Scan 1 Rents via rented Set; OLTP Point Lookups Untouched)"]
    RENT -->|Scan 2 & Budget OK| BUILD["db.keep_columns + upkeep Build (Charged to Source / MemoryBudget)"]
    MA -->|Resident Copy| TXN{"Active Txn Wrote Tree?"}
    TXN -->|Yes, Exhaustive OpRef + Budget OK| OV["extract_txn_overlay -> Columns::granules_with_overlay (Budgeted Scan-Local Only, Zero Cache/ZoneMap Pollution)"]
    TXN -->|No| GRAN["Columns::granules (Shared Generation + Cache)"]
    OV --> SCAN["columns/scan.rs::select_granule_rows"]
    GRAN --> SCAN
    RPT["RPT+ Cascade BloomFilter (StarProbes / Filter / read_join)"] --> BLOOM["BloomPushdown (Affinity-Safe)"]
    BLOOM --> EXCL{"BloomPushdown::excludes(Granule)?"}
    EXCL -->|Empty Build / All-NULL / Int-Safe Disjoint Range| SKIP["Skip Whole Granule (bloom_skipped_granules++)"]
    EXCL -->|Candidate Granule| SIMD["eval_filter_mask_u64 + eval_bloom_mask_u64 (8-Wide SIMD Range + Zero-Alloc Bitmask)"]
    SIMD --> MAT["Materialize Surviving Rows Only -> Aggregates / Rows / Body / O(depth) Join Stack"]
```

**Falsified by.** Any divergence between columnar execution and an independent row-store VDBE oracle (refusing `BLOCKS`) across SQLite 3.54.1 or PostgreSQL 19.0 for aggregates, projected rows, expression bodies, 2-way/3-way star/3-way chain/composite joins, `RIGHT JOIN` unmatched rows, `VIRTUAL` generated columns, NULLs, duplicates, integer/float coercions, empty build sides, or active-transaction `INSERT`/`UPDATE`/`DELETE`/`SAVEPOINT`/`ROLLBACK TO`/`ROLLBACK`/`COMMIT`; any concurrent reader seeing uncommitted transaction overlay rows; any `SERIALIZABLE` write skew after early statement drop or `Statement::reset()`; any pure read-only `SELECT` returning `WriteWriteConflict` or quiescing active escrow on a plain table; pure OLTP PK point lookups auto-renting a copy (`auto_rented > 0`); tight `MemoryBudget` runs exceeding cap, OOMing, leaking unbuilt build copies or `BLOCKS`, returning stale rows, or leaking budget bytes after database drop; `bloom_probes == 0`, `bloom_rejects == 0`, `bloom_skipped_granules == 0`, `joins_served == 0`, `txn_overlays == 0`, or non-zero `Skip::{Rows,Body,Join,Transaction}` on eligible HTAP workloads; or `c3_sum_midway_overflow_in_order_and_parallel_merge` failing in debug or `--release` (`crates/engine/tests/columnar_htap_joins.rs`, `crates/engine/storage/versioned/columns/scan.rs`, `crates/engine/storage/versioned/columns_sql.rs`).

### 16.10 A speculative transaction's read keys, found by their hash (W45B)

**Decision** (`crates/engine/storage/versioned/version.rs`, `ReadKeyIndex`, 2026-12-15; AC-NS.2.1, AC-MB.1.2). A write on a replicated node runs over a `VersionedOverlay`, which lists every key it read once (`read_keys`): the leader checks that list against what was committed since. Before a key joined the list, it was compared with every key there. A `COPY` reads each key it adds, so 100,000 rows cost 5 billion comparisons, and that was most of the time `pgbench -i` took. Past four keys, the overlay now also keeps where each key is in the list, by its hash.

- **The list is still the one record.** The index holds places in it, not keys, and never reorders it, so a log entry carries the same bytes as before.
- **Layout.** A power of two of 8-byte slots, at most half taken, searched from the slot the hash picks. A slot holds the top half of the key's hash and its place, counted from 1; 0 is free. Two keys are compared only when those halves match.
- **Up to four keys are searched in place** and cost nothing more: as many entries as one cache line pair holds (128 / 32 bytes).
- **The hash is seeded at random** (`RandomState`). The keys are a client's bytes. Under a hash it could compute, a client could send keys that all meet in one slot, and bring the old cost back on a thread others share.
- **Memory** is charged before it is held. One charge covers the key and the larger index; refused by the budget or the allocator, nothing has changed. The old index is given back once the new one is in place, and the last when the overlay is frozen, so a frozen overlay is charged what it was before. That is 16 to 32 bytes a key past four, beside 32 and the key.
- **A rollback leaves both alone.** The transaction did read those keys; forgetting one would let a conflict through.

**Evidence** (Apple M5 Max, macOS, 2026-12-15; a fresh cluster of three nodes on one machine for every load, class `replicated`, 4 pairs, each build first in turn; load 4 to 5; raw runs in `w45b_lockfree_groups_readkeys_sealthrough/load_ab.jsonl`). `pgbench -i -s 1 -I tgp`, medians in seconds:

| | Before | After | |
|---|---|---|---|
| The whole load | 15.02 (14.78 to 15.29) | 0.88 (0.86 to 0.90) | x17 |
| `COPY` of 100,000 rows | 7.65 | 0.53 | x14 |
| `ADD PRIMARY KEY`, three tables | 7.30 | 0.27 | x27 |

- **Every load kept its leader and its term**, and every member held the same rows after every one: the counts of the three tables, and the sums of `aid`, `bid`, `abalance` and `tid`.
- **`COPY` gained more than its share of a saved profile allows** (0.87, so x7.7). Each scan walked a list of 3.2 MB, so it likely also pushed out of the cache what the rest of the work used (inferred, not measured).
- **Comparisons**, each key read twice: 4,000,000 at 2,000 keys and 16,000,000 at 4,000 before. After, one for each key found again.

**Still linear.** The leader compares each operation of an entry committed meanwhile with every read key (`replication/readsets.rs`), and each read walks the transaction's escrow changes (`veto_escrow_for_key`); a `COPY` has none.

**Falsified by.** `read_key_index_tests` (`version.rs`), a replicated entry whose bytes differ from the plain list's, or a load whose time grows faster than its rows.

## Stages, each measured

1. The buffer pool and the B-link tree, versioned rows, in memory: concurrent inserts and reads
   against a model (a sorted map), from 1 to 32 threads; a micro-bench of concurrent inserts
   against the current engine's single writer.
2. The redo log, group commit, checkpoints with their pause and list, and recovery: crash injection
   at every write; the pool still holds every page (eviction to the file follows). Built (above);
   measured with the rest of the storage through the suite once stage 3 puts it under SQL.
3. The executor on the new storage: the comprehensive suite, both engines.
4. Serializable validation, garbage collection, memory bounds; Elle histories (AC-T1.3).
5. The default, once the suite says so.
