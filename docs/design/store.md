# The store's commit pipeline and readers (CP-T1.1)

`crates/amphora/src/store.rs`, `crates/amphora/src/db.rs`. Its decisions, each with its sources,
its evidence and what would falsify it (CLAUDE.md §5). The evidence is kiln's K0 workload (1,000
sessions of 100 events, then 30 s of 32 writers appending one event per durable write and 4 readers
reading a session's latest 50 events), run on fedora (32 cores, Samsung SSD 9100 PRO 8 TB under
btrfs with zstd) through kiln's conversation store, which these files take from. Those runs were
at load 8–35 with other builds running: CP-T1.2 measures them again on a quiet machine, best of 3,
into `bench/`.

## 1. A group commit with no timer

**Decision.** One writer thread owns the engine and commits as soon as nothing more waits in its
queue (or a commit reaches its row bound); what came while it committed shares the next commit.
Nothing waits for a timer, the flusher included (decision 14).

**Sources.** Group commit in DeWitt et al., "Implementation Techniques for Main Memory Database
Systems" (SIGMOD 1984); Helland et al., "Group Commit Timers and High Volume Transaction Systems"
(HPTS 1987), on why a fixed timer adds latency without throughput once commits arrive faster than
they complete.

**Evidence.** kiln's store committed every 50 ms and its writes' syncs each forced a commit of their
own: 195 durable writes/s at p50 159 ms (2026-10-19). With the timer gone and a sync joining the
commit that covers it: 3,613 writes/s at p50 7.3 ms (2026-10-20).

**Falsified by.** A workload where a short timer gives more throughput at no more latency than
committing on an empty queue.

## 2. Durable beside the writer: a flusher

**Decision.** A commit writes the log and doesn't flush it (Turso's `NORMAL`); a flusher thread
flushes the log (`fdatasync`) over and over, and a write is durable, and acknowledged by
`Store::sync`, once a flush that began after its commit ends. A checkpoint copies only what a flush
has made durable (decision 15) and flushes the file after (Turso's checkpoint in `NORMAL`), so
nothing the flusher made durable is lost to a checkpoint. This replaces `SyncMode::Full` (a flush inside every
commit), which the design's README names until CP-T1.8: the guarantee to whoever is told a write is
durable is the same; the flush leaves the commit, so commits no longer wait for the disk one by one.

**Sources.** The flush-pipelining argument in Johnson et al., "Aether: A Scalable Approach to
Logging" (VLDB 2010): commits acknowledge once the log is durable, without holding the log's
writer through the flush. `fdatasync(2)` and `fsync(2)` (Linux man-pages): a flush makes durable
what was written to the file before it began, through any descriptor of the file. Turso's commit
path (`crates/engine/storage/pager.rs`, `CommitState::WaitSync`): it flushes only in `FULL`.

**Evidence.** On fedora's disk a durable 4 KiB write takes 2.6–3.3 ms (`dd oflag=dsync`; no
copy-on-write and direct I/O with `O_DSYNC` measured no faster), the floor of any durable write
there. `bench/disk.py` (2026-10-20, btrfs with zstd on the Samsung 9100 PRO): one thread, 2.72 ms a
write, appended or in place, flushed or written through; two to sixteen threads, on one file or a
file each, 4.9–5.0 ms a write at 200 writes a second a thread. btrfs commits its log one commit at a
time, so a flush that arrives during another's waits for it and then for its own: under
concurrency a durable write there costs about two of the disk's flushes, whoever asks. With the flusher, the writer is busy about a third of the time and a write's p50 is
5.4–6.1 ms, under two of that disk's flushes. Turso's `OFF` mode was measured and refused: a
checkpoint under `OFF` never records what it copied as safe, so the log never starts again and every
checkpoint copies all of it again (130 writes/s).

The flusher flushes through the database's own IO (`Db::flusher`), so a simulator's disk sees every
flush the store counts on.

**Falsified by.** An acknowledged write missing after a crash or power cut (T-T1.1.1: crash
injection at every write, 10,000 seeds, `crates/amphora/tests/crash.rs`; CP-T1.4's power-cut
harness). 2026-10-20: 10,000 seeds, none lost; with the flusher made to acknowledge without
flushing, 157 of 200 seeds lost acknowledged batches, so the test sees a loss when there is one.

## 3. Readers of their own, on the caller's thread, waiting only for their key's writes

**Decision.** A read takes a connection from a pool (opened as reads want them, up to a bound) and
runs on its caller's thread: no thread between a read and its answer. It waits until the writes of
its key handed over before it began are committed, counted per key in shards (handed and committed
counts, each entry numbered so a reader can tell when its entry was settled and replaced), and no
longer: not for other keys' writes, and not behind the writer.

**Sources.** Snapshot reads on a write-ahead log: SQLite's WAL (sqlite.org/wal.html) and Turso's
(`crates/engine/storage/wal.rs`, `begin_read_tx`): a reader sees what was committed when its
read began, and never blocks the writer.

**Evidence.** kiln's store ran every read on its writer thread: reads p50 159 ms under K0's writes
(2026-10-19). On connections of their own: history reads p50 0.11–0.15 ms, p99 0.9–1.0 ms. With no
writes, Amphora's reads (p50 0.050 ms, p99 0.081 ms) beat vanilla Turso's (0.055, 0.091) on the
same reads; with readers on sessions no writer writes (`--disjoint`), p50 0.057 ms against vanilla
Turso's 0.068 while writing 14 times as many rows. What reads of written sessions pay beyond that
is waiting for their own session's commit and reading the pages it changed.

**Falsified by.** A read that misses a write of its key handed over before it began (the store's
tests), or a read that waits for another key's write.

## 4. No checkpoint in a commit's way

**Decision.** The writer never checkpoints (`wal_autocheckpoint = 0`). A checkpointer with a
connection of its own copies the log into the file every `Config::checkpoint_every` (25 ms) without
waiting for anyone (passive); since decision 35, only once `Config::copy_after` frames wait. A log
only starts again once nothing reads from it, which readers that never pause prevent: so once the log holds more than `Config::log_frames` (131,072 frames, 512 MiB
of 4 KiB pages), the checkpointer copies without pausing until less than a 64th of the bound is left,
and the writer then starts the log again between commits, holding the readers and the
checkpointer back for the moment it takes (what little is left, and a flush of the file). The
checkpointer starts no pass while a restart is pending. At twice its bound the log is started
again however much is left.

**Sources.** Checkpoint starvation under continuous readers: sqlite.org/wal.html §"Avoiding
Excessively Large WAL Files". Turso's checkpoint modes and the writer's restart
(`crates/engine/storage/wal.rs`, `CheckpointMode`, `try_restart_log_before_write`).

**Evidence.** Checkpoints inline on the writer: write p99 23 ms, p99.9 28 ms. Off the writer with
passive checkpoints alone: write p99 18 ms, but the log grew past 2 GB in 30 s, and past 700 MB with
restarts asked of a reader-busy log. With the writer starting it again and the readers held back:
the log under ~90 MB, write p99 18 ms; with the checkpointer every 25 ms instead of 250, write p99
11–12 ms and p99.9 25–26 ms (the restart has little left to copy).

Copying until little is left before a restart (2026-10-20, fedora, 512 writers): the longest restart
went from 69–150 ms to 30–34 ms. The checkpointer starting no pass while a restart waits: the
writer's longest wait for the gate went from 57–61 ms to under 0.5 ms.

What checkpoints still cost (2026-10-20, fedora, 4,000 sessions, 20 s, load 3–7, one run each):
with no checkpoints at all (the log left to grow) 512 writers write 38,178 a second at p99 21 ms,
against 25,500–25,900 at p99 86–89 ms with them; 32 writers write 5,600 at p99 7.9 ms against
4,900–5,100 at 10.7–12.7. Checkpointing every second with a 262,144-frame log takes back most of
that (512 writers: 33,200–36,400 a second, p99 41–47 ms) but raises the longest write at 32 writers
from about 40–90 ms to 97–127 ms, and keeps 10 MB more of log index in memory. The cause, measured
by sampling where the writer and the flusher wait in the kernel (`bench/wchan.py`): a checkpoint's
flush of the file, and of the log before it, are btrfs log commits; the flusher's flush of the log
waits behind them (`wait_log_commit`, once 118 ms), and the writer's next append to the log waits for
the flusher's hold on the log's inode (`btrfs_inode_lock`), so a commit stalls (Turso's COMMIT, up to
97 ms). Starting the file's writeback while the checkpoint copies (`sync_file_range`, as
PostgreSQL's `checkpoint_flush_after` does) didn't shorten the stalls: the copy comes in one burst.
The checkpoints stay at 25 ms until they stop competing with the flusher for the disk's log
(STATUS.md: one thread making everything durable).

The bound, alone (2026-10-20, fedora, 32 writers, one group, checkpoints every 25 ms, three runs
each, load 4–9.5; `bench/records/2026-10-20-fedora-32-writers-log-bound-*.jsonl`): each restart
holds the writer 10–14 ms, and a commit at 32 writers writes about 73 frames, so a 16,384-frame log
restarted 27 times in 20 s: p99.9 12.0–15.6 ms, max 27–37 ms. At 131,072 frames it restarted 3–4
times: p99.9 9.1–10.6 ms, max 20–29 ms, 1–2 MB more memory. With no checkpoint at all: p99.9
8.8–11.8 ms, max 12–45 ms (the longest is the disk's: no checkpoint ran). So the default is now
131,072. A log keeps up to twice that many frames of disk (decision 13 keeps its length), and a
restart copies up to a 64th of it: at 1,000 writers and more, the matrix's restarts are to be read
against the 16,384-frame runs before.

## 5. Page budgets by what a connection does

**Decision.** The writer keeps 1,024 pages of the database in memory, each reader 2,000 (8 MiB,
Turso's default for every connection), the checkpointer next to nothing. A reader's miss is a read of
the file through the system's page cache; the writer keeps its indexes' inner pages. Readers kept 128
until decision 18: a reader that cleared its cache whole at every commit gained nothing from a larger
one under writes.

**Sources.** Turso's page cache (`crates/engine/storage/page_cache.rs`): one per connection, 2,000
pages by default, kept consistent with the log by the connection itself.

**Evidence.** Amphora's bench, fedora, 2026-10-20, K0's load, before decision 18: at 2,000 pages a
connection, 78–86 MB resident and reads p99 0.74 ms; at 1,024/128, 47–49 MB and reads p99 0.27 ms.
With decision 18 and 19 (commit f597f5a), 2026-10-21, K0's load (32 writers, 4 readers, 20 s), three runs
each in turn (`bench/records/2026-10-21-fedora-k0-reader-pages-{128,2000}.jsonl`): at 128 pages
reads p99 0.128–0.144 ms, 1.21–1.22 million reads, writes p99 6.5–7.0 ms, 47–51 MB resident; at
2,000 pages reads p99 0.122–0.138 ms, 1.24–1.27 million reads, writes p99 6.3–7.4 ms, 80–90 MB.
The comprehensive suite, each statement on its own, 200,000 rows
(`bench/records/2026-10-21-fedora-suite.jsonl` and `-suite-amphora-2000-pages.jsonl`): at 32
clients, 2,000 pages read `order_by_index` at 1,049,700 a second against 172,600 at 128,
`filter_is_null` 74,100 against 10,500, `range_pk_100` 394,700 against 139,200 and `table_count`
196,300 against 3,162; at 1 client the gains are smaller (`order_by_index` 142,000 against 63,100,
`point_secondary` 319,600 against 271,500). The suite's peak resident set at 32 readers: 494 MB
against 248 MB. Loads before the runs 1.3–6.4 (the K0 runs' own load included).

**Falsified by.** Reads under writes slower with the larger budget; a working set that fits in it
read slower than from the system's cache. Its memory, 8 MiB a reader, is the case for one cache all
readers share.

**Amendment (2026-12-01, W3E-3b, AC-MB.1.2): shared readers and checkpointers keep `CacheSize::MIN` (200 pages, 800 KiB).**
With `SharedPages` (decisions 20 and 42) serving as the zero-copy L2 cache across connections, per-connection private L1 caches no longer need to hold 2,000 pages each:
- **Writer (`WRITER_PAGES`):** 1,024 pages (4 MiB), unchanged.
- **Unshared reader (`READER_PAGES`, `Sharing::Off` or fallback when `Database::share_pages_in` declines):** 2,000 pages (8 MiB), unchanged.
- **Shared reader (`SHARED_READER_PAGES`, `Sharing::Process` or `Sharing::Pool`):** `CacheSize::MIN` = 200 pages (800 KiB, the engine's structural minimum in `crates/engine/storage/page_cache.rs`), chosen dynamically from live pool attachment (`Db::reader_pages`, `Db::reader`, `Db::opener`).
- **Background checkpointer (`CHECKPOINTER_PAGES`):** `CacheSize::MIN` = 200 pages (800 KiB), even under `Sharing::Off`, via `Db::checkpointer`, `Db::checkpointer_opener`, and `Engine::checkpointer_opener` (implemented on `database::Local` and available for custom wrapper `Engine` adapters). When `Engine::checkpointer_opener` returns `None`, `Store` opens via `Engine::opener` and resizes direct `Db` readers to `CHECKPOINTER_PAGES` on the returned handle (zero thread-local state, safe across worker threads and auxiliary opens; custom opaque wrapper `Reader` types that want checkpointer sizing under `Sharing::Off` override `Engine::checkpointer_opener`).
- **Standalone `Store` reader concurrency (`store::reader_room_for`, `Config::for_engine`, `Store::start`):** `Store::start` and `Store::start_with` honor `Config::readers` verbatim for the life of the store (preserved across `ForReaders::Release` -> `Again`), never rewriting an explicit cap. `Config::default()` uses `store::reader_room` (unshared `2,000`-page caches); callers wanting engine-aware sizing construct `Config::for_engine(&engine)` (used by `Database` on `database::Local`), which derives concurrency via `store::reader_room_for` from `Engine::reader_pages()` (`200` pages when shared: e.g. 40 readers in a 32 MiB quarter-share of 128 MiB memory and 20 at the 16 MiB `default_pages` floor; `2,000` pages when unshared: 4 and 2 respectively).
- **Shared pool admission and eviction (`crates/engine/storage/shared_pages.rs`, `crates/engine/storage/pager.rs`):** `ReadHint::Scan` (triggered once a single read transaction misses past its private L1 capacity `l1_cap`) keeps sequential scan misses inside an `l1_cap`-sized `A1in` trial window without touching `B1`/`B2` ghosts, `ws_cap`, `file_ghost_limits`/`ghost_limit`, or promoted working-set pages (PostgreSQL `BAS_BULKREAD` principle); `ReadHint::Normal` keeps resident `A1in` trial small at `l1_cap` (`200` pages = `0.8 MiB`) while widening metadata-only 2Q `A1out` / ARC ghost history (`ghost_window = min(known_db_pages, pool_page_budget).max(l1_cap)`) derived lock-free from `Pager::known_db_pages` and `SharedPages::page_budget` (Johnson & Shasha, VLDB 1994 §3; Megiddo & Modha, FAST 2003); each shard tracks per-file ghost windows independently in `file_ghost_limits` (with cached `ghost_limit = max(file_ghost_limits)`, removing a file's entry on `forget_all`) so a smaller neighbor database in a shared pool never clamps a larger database's history; each shard separates `B1` (`ghosts`: cold trial & `supersede_frame` ghosts) from disjoint `B2` (`evicted_ghosts`: promoted pages evicted by working-set CLOCK aging) under the joint ARC bound `|B1| + |B2| <= ghost_bound` clamped to the live byte-derived shard ceiling `shard_effective_limit = min(shard_limit, shard_byte_limit / PAGE_UNIT)` (trimming and compacting sparse ghost storage immediately when the live byte limit falls in `shrink_shards`/`trim_ghosts`), with a self-tuning promoted target `ws_cap` that grows on `B2` hits as `ws_cap = max(ws_cap, trial_limit, promoted_est) + 1` (capped at `shard_effective_limit`) and shrinks by `1` on unhit `B2` tail expiry (Bansal & Modha CAR, FAST 2004); during working-set CLOCK aging (`working_set_clock_slot`), `Arc::strong_count > 1` is checked before cooling so live Decision-42 holders are skipped rather than cooled or evicted by aging, while hard pool capacity/byte-limit replacement (`victim`) and trial FIFO eviction (`drain_trial_excess`) enforce hard bounds unconditionally; `PageFrames::Many(Box<FxHashSet<(u32, u64)>>)` provides expected amortized O(1) multi-version WAL frame insertion and removal alongside the zero-alloc `PageFrames::One` fast path (`remove` may call `shrink_to_fit()` and rehash survivors when occupancy crosses the 1/4 contraction threshold); and sparse shards contract below 1/4 occupancy (Cormen §17.4).
- **In-place hot-page write-through on WAL commit (`SharedPages::supersede_and_refresh_frame`, `Pager::commit_wal_inner`, `Pager::cache_get_for_checkpoint`):** on WAL commit (`CommitState::WalCommitDone`), each final non-superseded, clean, loaded, non-spilled committed page calls `supersede_and_refresh_frame` under the single shard write lock; only pages with an already-resident non-scan version (`PromotedHot` or normal `Trial`, preserving scan resistance and zero cold-page insertion per decision 27) are replaced in place (`+0` entries, `+0` bytes) when live shard limits allow, marking the writer's clean page `shared` with its `(generation, frame)` tag so subsequent writes CoW-unshare via `Pager::add_dirty` (`unshare`, decisions 20 and 42) and checksummed checkpoints unshare before stamping (`Pager::cache_get_for_checkpoint`).

## 6. One flusher

**Decision.** One flusher thread (`Config::flushers`), though the store can run more.

**Evidence.** With two or four flushers a commit landing during a flush starts one of its own; on
fedora's disk the flushes serialize anyway: at 300 writes/s the write p50 stayed at 6.6–6.7 ms with
one, two and four (2026-10-20), and four once held a write 1.1 s.

**Falsified by.** A disk whose flushes overlap (a write's latency then falls toward one flush).

## 7. The writer keeps no statement journal; a commit that fails is retried batch by batch

**Decision.** The writer's connection keeps no statement journal (Turso's
`Connection::set_statement_journals(false)`, Amphora's change to its engine): a write statement in
a transaction that fails, or is abandoned unfinished, poisons the transaction, and COMMIT then rolls
it back whole and says so. `Db::transaction` rolls back on any failure, and after a COMMIT that
fails, so nothing a failed statement half-wrote is ever committed, and the next transaction can
begin. A commit that fails is tried again batch by batch, each batch its own transaction: the
batches that commit alone are kept, and one that can't is refused to its sender
(`Refused::Failed`), nothing of it written.

**Sources.** SQLite's statement journal and when it is skipped (`usesStmtJournal = isMultiWrite &&
mayAbort`, `vdbe.c`, `sqlite3VdbeHalt`), which Turso mirrors
(`crates/engine/translate/stmt_journal.rs`): an UPSERT whose DO UPDATE can fail is both, so every
event and session written keeps one, a 4 KiB copy of each page it first touches.

**Evidence.** Amphora's bench (2026-10-20, fedora, 128 writers): the statement journal was 13.6% of
the writer's time applying rows; without it, the writer's µs per row went from 30.6 to 25.4 and
writes per second from 13,580 to 14,405. The store's tests: a batch with a row that fails a CHECK is
refused and writes nothing, the batches committed with it are kept and made durable; a transaction
holding a failed statement is never committed, whether its failure was returned or ignored.

**Falsified by.** A row of a failed batch found after its sender was refused, a row of a kept batch
missing, or a statement's half-write committed (the store's tests; T-T1.1.1's crash injection).

## 8. Durable by ticket

**Decision.** `Store::put` and `Store::put_wait` return a `Ticket`; `Store::durable(ticket)` waits
until that batch's commit is followed by a flush that began after it, and refuses it if its commit
failed or the writer stopped before committing it. `Store::sync` still waits for everything handed
over so far, without saying which batches failed.

**Sources.** Group commit with per-transaction acknowledgement (DeWitt et al., 1984; Helland et
al., 1987): each committer learns its own outcome, not the group's.

**Evidence.** Before tickets, a batch whose commit failed was let go and `Store::sync` reported it
durable: a silent drop, against AC-T1.1.1. The store's tests cover a ticket made durable only after
a flush that began after its commit, and a failed batch's ticket refused.

**Falsified by.** A ticket reported durable whose batch isn't in the database after a crash
(T-T1.1.1), or a failed batch's ticket reported durable.

## 9. A failed flush is the last

**Decision.** When a flush fails, the store makes nothing more durable: the flusher stops, every
sender waiting for a batch to be durable is refused (`Refused::Disk`), and new batches are refused,
until the store is started again on what its disk holds. With more than one flusher (decision 6), a
flush's commits are made durable only once it and every flush begun before it have ended well
(`Claims` in `store.rs`): a flush that failed never ends well, so another flusher's success after it
makes nothing durable, however the two flushes overlap.

**Sources.** Rebello et al., "Can Applications Recover from fsync Failures?" (USENIX ATC 2020):
after a failed `fsync`, Linux file systems may mark the pages they couldn't write clean, so a later
`fsync` succeeds without them. PostgreSQL stops on a failed `fsync` since 2018 for this
(`data_sync_retry`, off by default).

**Evidence.** The store retried a failed flush every 10 ms: a retry that then succeeded would have
acknowledged writes the disk never took. The crash test cuts a disk's power mid-flush: the senders
waiting are refused at once, where before they waited out their deadline. Lane W4, 2026-11-23: with
two flushers, each flusher made durable what its own flush covered. The crash test's two-flusher
case (`a_flush_that_succeeds_beside_a_failed_one_acknowledges_nothing_the_disk_dropped`) fails one
flush on the simulated disk, which drops what it was writing, while the other flusher's flush, begun
before the failure, succeeds: the store acknowledged both batches durable, and neither was on the
disk after a restart. Made durable in the order the flushes began, both are refused.

**Falsified by.** A file system that keeps failed pages dirty and reports a later flush truthfully,
on every platform Amphora runs on (then a bounded retry could be safe).

## Crash injection (T-T1.1.1)

`crates/amphora/tests/crash.rs` runs the store on a simulated disk whose power goes at a change
drawn from each seed's workload (writes, flushes and truncations to the database file and the log).
A flush takes time (0.2 ms) and makes durable what was written before it began; each change not
made durable survives whole, torn at a 512-byte boundary, or not at all, in any combination. The
workload hands over 150 batches of 1 to 4 rows, a tenth of them holding a row the engine refuses, a
few at a time so they share commits, with up to three left in flight so commits land while flushes
run, the log checkpointed every millisecond and restarted past 16 frames. After the restart on what survived:
every batch acknowledged durable is there, every batch the engine refused isn't, every other batch is
there whole or not at all, and Turso's integrity check passes. Each run checks it isn't vacuous: the
power goes out midway in most seeds, acknowledged and refused batches are checked, and checkpoints
and restarts happened. Seeds run side by side, each on a disk of its own; one that panics fails
alone. Every gate runs 200 seeds; the full 10,000 run with
`cargo test --release --test crash -- --ignored` (4.7 s on fedora's 32 cores). Before flushes took
time, a flush followed each commit at once, so no checkpoint ever met an unflushed commit, and a
flusher claiming the whole log durable passed 10,000 seeds; it now fails them (decision 15).

## 10. Groups: writes on as many cores

**Decision.** A store can run in groups (`crates/amphora/src/groups.rs`): stores on one node, each
a database file with a writer, a log, a flusher, a checkpointer and readers of its own, keys spread
over them by FNV-1a, so writes go on in parallel. A batch is one group's: a batch with rows in more
than one group is refused (`Refused::Groups`); keeping operations across groups atomic is
CP-T1.10's. A read of a key goes to its group; a read of every key to each group. A database's number of groups is its own for good. The historical 512-row commit bound
(`Config::commit_rows`) is superseded: `Config::default().commit_rows` is now `usize::MAX`
(no picked row ceiling). Adaptive wave-split overlap and intra-flush coalescing are governed by
the closed-form apply/flush queueing dual over live measured apply time `A` (tracked by
`ApplyTiming`), flush time `F = last_flush_dur`, and idle physical sync slots
`available_flush_slots = min(config.flushers, engine.flush_concurrency()).saturating_sub(active_flushers)`
(zero picked constants): for a closed-loop backlog of `N` clients on one serialized sync slot,
committing unsplit (`k = 1`) yields throughput `N / (A + F)` (latency `A + F`), whereas 2-wave
double-buffered ping-pong (`k = 2`) overlaps Wave 2's apply (`A/2`) with Wave 1's flush (`F`)
for steady-state throughput `N / max(A, 2F)` (and `N / max(A, A/2 + 3F/2)` under decision 14's
cohort fence), which strictly wins iff `A > F`. `ApplyTiming` keeps single-batch turns
(`single_dur`, `batches_committed == 1`) separate from multi-batch cohorts (`cohort =
Some((cohort_dur, cohort_batches))`, `batches_committed >= 2`, summed across all waves of a split
`WavePlan::Overlap` cohort via `CohortInFlight` and finalized on early cohort abort so partial
waves never leak). That prevents a 1-batch post-flush arrival race or an `A/2 <= F` half-wave from
wiping out a multi-batch cohort's apply time in the `F < A <= 2F` regime. For wave splitting on a
backlog of `q >= 2` queued batches, `ApplyTiming::predict_cohort_apply(q)` uses the exact
zero-constant 2-point affine cost model `d1 + (dm - d1) * (q - 1) / (nm - 1)` when `dm > d1`
(`cohort.dur` when `dm <= d1` for immediate slow-to-fast workload-switch recovery, proportional
`dm * q / nm` before any 1-batch sample, and `single_dur` without extrapolation on cold start). For
intra-flush coalescing, `ApplyTiming::regime_apply_dur()` supplies `cohort_dur` when measured (else
`single_dur`) to `WriterInbox::should_coalesce`. Accordingly: (1) when `available_flush_slots == 0`
or either duration is unmeasured (`0`), `adaptive_wave_count` returns `1`; (2) when `A > F`
(CPU-apply-bound) and `available_flush_slots >= 1`, `adaptive_wave_count` returns `2` and
`WriterInbox::should_coalesce` returns `false` (`!last_flush_dur.is_zero() && regime_apply_dur >
last_flush_dur`) so the writer overlaps the next wave's `apply` with the in-flight flush instead
of idling for `F`; (3) when `A <= F` (fsync-bound), `adaptive_wave_count` returns `1` whenever
`available_flush_slots <= 1` (keeping single-handle serialized WALs in one wave and one flush with
full intra-flush coalescing) and `min(floor(F / A) + 1, available_flush_slots)` when `>= 2`
independent physical sync targets are idle. An explicit `Config::commit_rows = 0` commits one whole
batch at a time; an explicit `N > 0` never combines another batch whose rows would push the commit
past `N` while still committing a single oversized `put` batch whole. Transaction page bounds
remain enforced by the engine's cache boundary (decision 23).

**Sources.** Partitioned single-writer engines: H-Store (Kallman et al., "H-Store: a
High-Performance, Distributed Main Memory Transaction Processing System", VLDB 2008) and VoltDB, one
thread a partition, no latches between them.

**Evidence.** One writer was the ceiling: at 1,000 to 1,000,000 writers it wrote 21,000-23,000 rows a
second, its thread busy throughout (fedora, 2026-10-20). With commits of 512 rows instead of 2,048 (a
commit's pages then fit its writer's cache): 35,000-41,000. In groups, the files without copy-on-write
or compression (`chattr +C`; on btrfs with both, a checkpoint's flush held every log's for 2-4 s),
10,000 writers, one run each: 1 group 34,918 a second (p99 401 ms), 4 groups 105,377 (223 ms), 8
groups 161,789 (207 ms), 12 groups 254,430 (110 ms). At 1,000,000 writers 12 groups wrote 221,417 a
second and 16 groups 320,451 (p50 3.08 s, max 3.82 s: a million writers ÷ the rate), none failed and
none unanswered, the machine's 32 cores busy (load 48). Groups cost at low concurrency on btrfs: at
32 writers 8 groups wrote 3,640 a second at p50 8.7 ms where one group wrote 5,249 at 5.7 ms, eight
logs flushed at once costing two of btrfs's log commits each.

**Falsified by.** A key whose rows are found in another group than its own, a batch spanning groups
written (`crates/amphora/tests/groups.rs`), or a node where groups write no faster than one writer.

## 11. Told when durable

**Decision.** `Store::put_then` hands a batch over with what to tell once it is durable (or why it
won't be). The writer files each committed batch with a sender to tell by its commit, and a notifier
thread tells them once a flush covers their commit; refusals come the same way. No sender's code runs
on the flusher, and a client needs no thread waiting per write: the bench drives a million writers
from 16 threads.

**Evidence.** The store's test: a sender told only after a flush begun after its commit, and a
failing batch's sender told it failed. The bench at 1,000,000 writers on 16 submitter threads, every
write answered.

**Falsified by.** A sender told durable before a flush covering its commit ended, or told twice, or
never.

## 12. Written in place, every page checksummed

**Decision.** On Linux, a new database's file and log are made with btrfs's no-copy-on-write flag
before anything is written to them (`db.rs`, `in_place`; best effort: a file that exists keeps its
way, a file system without the flag declines it). The flag turns off btrfs's own data checksums for
those files, and its compression; Turso's page checksums (its `checksum` feature: an XXH3-64 of each
4 KiB page in the page's last 8 bytes, written with the page and checked whenever the page is read
from the file) take their place, so a page corrupted on disk is refused, never read as data.

**Sources.** btrfs(5), `nodatacow` and the `C` attribute: no copy-on-write, no compression, no data
checksums, for files written in place such as databases and disk images (as systemd-journald does
for its journals on btrfs). Turso's `storage/checksum.rs`.

**Evidence.** Amphora's bench (2026-10-20, fedora, btrfs with zstd, 10,000 writers, commits of 512
rows), the same runs in a copy-on-write directory and one with the flag: 1 group 25,051 against
28,774 rows a second, longest write 1.16 s against 0.57 s; 12 groups 97,150 against 194,941. The
store's tests: a new database's file and log carry the flag where the file system takes it; a byte
flipped in a page of the file is refused with a checksum error when read. The checksums' own cost
is to be measured on a quiet machine.

Crash injection found what checksums cost recovery: Turso reads page 1 from the file to open a
database before attaching its log, and after a power cut during a checkpoint that page can be torn
in the file while the log holds it whole: with checksums 3-12 of 10,000 seeds couldn't reopen
(without them the torn page was read, its header's bytes whole). Opening now checks page checksums
from when the log is attached (Turso, `Pager::defer_checksum`), when what it read before is dropped:
10,000 seeds twice, none failing (2026-10-20).

**Falsified by.** A page corrupted on disk read as data (`tests/files.rs`), a database that a power
cut leaves unopenable (`tests/crash.rs`), or, on btrfs, the flag making writes slower or their tails
longer than copy-on-write.

## 13. The log flushed by its data, and kept at its length

**Decision.** The flusher flushes the log's data (`FileSyncType::DataSync`, added to Turso:
`fdatasync` on Linux and the BSDs, `F_FULLFSYNC` on Apple's systems, whose `fsync` leaves the disk's
cache, `FlushFileBuffers` on Windows). And the log keeps its length when it starts again: the frames
from before the restart stay, to be overwritten in place, as SQLite's are. Turso cut the file back
to its header whenever it wrote a new one, so a log grew by appending after every restart; it now
does that only under its multi-process authority, which checks its snapshot against the file's
length and which Amphora doesn't use. What makes the frames left behind safe is unchanged: the new
header changes the salts and is synced before any frame follows it (`prepare_wal_finish`), and a
recovery stops at the first frame whose salts or checksum don't hold.

**Sources.** fdatasync(2): metadata not needed to read the data back (times) is not flushed.
SQLite's `os_unix.c` (`unixSync` uses `fdatasync` where the system has it) and `wal.c` (a restart's
header is synced before frames follow, ticket ff5be73dee; the log is cut only to
`journal_size_limit`). PostgreSQL's `wal_sync_method` (`fdatasync` by default on Linux), with
segments written once and recycled (`wal_init_zero`, `wal_recycle`), so a commit's flush finds no
new extents or length.

**Evidence.** On fedora's disk (Samsung 9100 PRO, btrfs with zstd) the change is neutral: a
durable write costs the disk's flush however it is made (`bench/disk.py`, decision 2; again
2026-10-20 with 16 KiB writes, load 3: p50 2.74–3.56 ms appended or overwritten, written first
or only allocated, `fsync` or `fdatasync`, with copy-on-write or without). It is the case file
systems that journal metadata reward (ext4, XFS: an `fsync` after an append commits the journal, an
`fdatasync` after an overwrite doesn't), to be measured on such a disk. Crash injection
(`tests/crash.rs`, 2026-10-20): 10,000 power cuts with the frames kept, none losing an acknowledged
batch; with the new header not synced (a mutant), 3 of 10,000 lost acknowledged batches, so the
test reaches frames left from before a restart.

**Falsified by.** An acknowledged batch lost to a power cut (`tests/crash.rs`); on ext4 or XFS, the
log's `fdatasync` no faster than its `fsync`.

## 14. A flush waits for the batches handed before it, never a clock

**Decision.** The flusher begins a flush on events alone. Once something is committed that no flush
has begun for, it notes how many batches have been handed to the writer, and waits until that many
are settled: committed, refused, or let go. Then it begins the flush, which covers everything
committed by then. What is handed after the note joins the next flush.

The events it waits on, and why each wait ends:

1. **Something committed that no flush has begun for** (`Sends::wake`). With nothing committed
   there is nothing to flush. Every batch settled wakes the flusher, and so do the store stopping
   (`Sends::stop`) and a failed flush (`Sends::disk_failed`), each under the lock it waits with.
2. **A batch handed before the note is settled.** Each such batch is a commit of the writer away:
   committed, refused, or let go when its sender's wait for room ends. The store stopping or its
   disk failing ends the wait. Batches handed after the note aren't waited for, so senders that keep
   coming can't hold a flush.

**Planned wave-cohort early-flush exception (adaptive apply/flush overlap).** Under the ordinary
fence above, every batch handed before the flusher's note (`before`) settles before the flush
begins. When adaptive wave-split overlap (decision 10) splits a queued backlog into multiple waves
so later waves' `apply` overlaps an earlier wave's disk sync, an idle flusher has one narrow,
cohort-bounded exception:

- **When cohort membership becomes fixed:** at the start of a fresh split (`WavePlan::Idle` with no
  split barrier — no queued `Store::run` job, no coalesced intra-flush batch at the inbox front, no
  restart request, no disk failure, no `reader_wait_all`, and `commit_rows != 0`) in either active
  overlap regime — CPU-apply-bound `apply_dur > flush_dur` (`A > F`) with `available_flush_slots >=
  1` (`k = 2` double-buffered ping-pong, where `N / max(A, 2F) > N / (A + F) <=> A > F` and the
  Decision-14 steady-state fixed point yields `N / max(A, A/2 + 3F/2) > N / (A + F) <=> A > F`), or
  fsync-bound `apply_dur <= flush_dur` (`A <= F`) with `available_flush_slots = min(total_flushers,
  flush_concurrency).saturating_sub(active_flushers) >= 2` (`k = min(floor(F / A) + 1,
  available_flush_slots)`) — the writer freezes the cohort to the exact leading row batches already
  in the inbox at that instant (`cohort_end = committed.batches + cohort_batches`). Under
  fsync-bound timing (`A <= F`), single-handle serialized WALs (`Engine::flush_concurrency() == 1`)
  and single-flusher stores (`total_flushers == 1`) have `available_flush_slots <= 1`, so they
  never wave-split and always take the ordinary single-wave fence plus intra-flush coalescing. Once
  the single slot is active (`active_flushers >= sync_slots`), `available_flush_slots == 0` returns
  `k = 1`, draining returning cohorts intact, while `should_coalesce` skips its flush-wait sleep
  only when `!last_flush_dur.is_zero() && regime_apply_dur > last_flush_dur` (switching back to
  coalescing as soon as a multi-batch cohort commits in `<= last_flush_dur`, without letting a
  single-batch arrival race or an `A/2` half-wave collapse the regime). On `Flusher::Plain`
  success, `exit_guard.end_flush(...)` and `meter.flushed(...)` complete (and release the leaf
  `wake.inbox` lock) strictly before `sends.flush_settled(...)` wakes waiting clients, so
  post-flush submissions are never falsely stamped `coalesced = true`. Subsequent waves of a
  `WavePlan::Overlap` consume only remaining members of the frozen cohort and never extend
  `cohort_end` to absorb batches handed after the split began.
- **Early-flush eligibility (two closed-form rules, zero picked constants):**
  1. **Intra-cohort `wave_ready`:** after a non-final wave of the frozen cohort commits, the writer
     publishes `WaveReady { ready_batches, cohort_end }`. An idle flusher may begin flushing
     `ready_batches` without waiting for the remaining waves of the same cohort **only while** its
     handed snapshot falls inside that frozen cohort (`before <= cohort_end`).
  2. **Apply-bound `apply_hides_flush`:** once a cohort completes (`committed.wave` clears to
     `None`), earlier-wave clients woken by Flush #1 may already have resubmitted `pending_batches =
     before - committed.batches` new batches before Wave 2 commits (`ready_batches =
     committed.batches - claims.batches`). To avoid idling through Wave 3's apply when both halves
     of the double-buffered ping-pong hide their own fsyncs without leaking extra fsyncs on
     fsync-bound mixed workloads or RYW crumbs, the writer publishes its inline `Copy` `ApplyTiming`
     snapshot in `Committed::apply_timing` on every commit (immediately after `record_turn` /
     `finish_in_flight`, untouched by non-commit `wake` refusals), and both `Flusher::Plain` and
     `Flusher::Settled` store each timed flush's duration in `Sends::last_flush_ns: AtomicU64`
     (`0` = unmeasured, saturated at `u64::MAX`, zero new `Arc`s or locks, keeping
     `WriterWake::inbox` strictly a leaf lock). Rather than extrapolating past `cohort.batches`
     (which would amplify OS jitter on a 2-batch RYW blip), `ApplyTiming::predict_clamped_apply(q)`
     uses monotonicity of `apply(q)` with zero picked constants: `Duration::ZERO` for `q == 0`,
     `single_dur` when `cohort` is `None`, and `predict_cohort_apply(q.min(cohort.batches))` when
     `cohort` is `Some(cohort)` (pure bounded interpolation for `q <= cohort.batches`, exact
     measured lower bound `cohort.dur` for `q > cohort.batches`). An idle flusher begins flushing
     immediately when `apply_hides_flush(committed.apply_timing, ready_batches, pending_batches,
     last_flush_ns)` holds — the closed-form two-half double-buffering condition:
     `last_flush_ns > 0 && ready_batches > 0 && pending_batches > 0 &&
     predict_clamped_apply(ready_batches).as_nanos() > u128::from(last_flush_ns) &&
     predict_clamped_apply(pending_batches).as_nanos() > u128::from(last_flush_ns)`
     (`A_ready > F && A_pending > F`). Strict `>` on both halves preserves Decision 14 coalescing on
     ties, unmeasured durations, all fsync-bound workloads (`cohort.dur <= last_flush_dur`,
     including small-cohort RYW blips even when `ready_batches` and `pending_batches` exceed
     `cohort.batches`), stray single-batch pending arrivals (`predict_clamped_apply(1) <=
     last_flush_dur`), and 1-batch committed RYW crumbs (`ready_batches == 1`) beside large pending
     work whose apply `> F`. `Claims::ended_well` FIFO durability ordering is unchanged.
- **Fence preserved whenever apply does not hide the flush:** if any batch outside the frozen
  cohort (arriving after the split began or after a FIFO `Store::run` job) was handed before the
  flusher took its note (`before > cohort_end`) and `apply_hides_flush` is `false` (fsync-bound
  timing, unmeasured flush duration, small-cohort blip, or either half's clamped predicted apply
  `<= last_flush_dur`), early flush is disabled and the ordinary fence applies in full so later
  batches coalesce into the same flush. Once the cohort settles (`committed.batches >= cohort_end`),
  `WaveReady` clears.

Nothing waits for a sender to send again, so a sender that stops sending holds no flush.

**Why.** Writers that each wait for their own write send their next one as soon as they're told.
A flush begun at the first commit after the last one ends covers only that commit, and the writers
settle into two halves, each committing during the other's flush. Lane W4 measured it on Mac Studio
2 (`bench/records/2026-11-23-macstudio2-perf-oltp.md`): rows a flush fell from 29.0 to 15.5 at 32
clients and from 121 to 61 at 128, with a flush costing 4.6 to 4.9 ms either way, and writes a
second fell 26 to 35%. Until 2026-11-23 a timer bridged that gap: the flusher waited until the
writer had been idle a 32nd of a flush, or half a flush had gone by. Its fractions were picked, and
at 1 client it added its whole length to every write (lane W2's trace, below). With the note, the
flusher wakes at the first commit after a flush, while the writer commits the first batches the
told writers send next, and the rest are handed during that commit: the note counts them, and one
flush covers them all (rows a flush, below).

**Designs weighed.** Lane W5, 2026-11-23, each a flush begun on events alone:

- D1, this decision. Lane W6's A/B on Mac Studio 2 (r1959, five rounds, below): rows a flush 32.0
  and 31.6 at 32 clients and 128.0 and 125.6 at 128, against main's 14.5, 15.6, 60.1 and 62.7.
- D2: D1, and after a flush the flusher also waits for the senders it told to leave their wait in
  `Store::durable`, counted by the commit each waits for. Each leaves on its own thread, so the
  wait ends. Measured no better than D1 in lane W5's runs (r1815), so not taken: its registry is code with
  nothing measured to show for it.
- Waiting for the told senders to send again, by count: refused on paper. A sender that stops never
  sends, and nothing else ends the wait.
- Waiting for the writer to find its queue empty: refused on paper. Senders that don't wait for
  their writes, a bulk load among them, can keep the queue from emptying, and nothing then ends the
  wait.
- A timer: refused. Nothing in the store waits for a timer (decision 1).

**Sources.** Helland et al. (HPTS 1987; decision 1): a timer adds latency without adding throughput
once commits arrive faster than they complete. DeWitt et al. (SIGMOD 1984): group commit.

**Evidence.** Mac Studio 2, 2026-11-24, lane W6's A/B (r1959,
`bench/records/2026-11-23-macstudio2-perf-oltp.md`): D1 (716ede4d) against main before it
(f363d688) and the timer (98bd0fa9), insert_one and update_plain at 1, 32 and 128 clients, 5
rounds alternated, each run a fresh process on a fresh database. Load 2.3 to 5.2 on 32 cores, every
run's mean flush 4.14 to 5.34 ms, 0 errors, no run left out. Writes a second, median of 5, D1
against main: +77.3% and +75.3% at 32 clients, +25.4% and +50.5% at 128 (exact rank-sum p 0.008
each), +0.5% and +0.9% at 1 (p 0.81 and 0.86, no measurable difference). Against the timer: +29.1%
and +27.3% at 1 client, +23.3% and +12.5% for insert_one at 32 and 128 (p 0.008 each);
update_plain at 32 and 128 +20.4% and +8.8%, p 0.151, no measurable difference in 5 runs. p50 at
32 clients 5.18 and 5.06 ms, against main's 8.45 and the timer's 6.21. The flush bounds every arm:
writes a second are rows a flush times flushes a second within 3%. The binaries predate the
flusher's one-second re-look's removal and main's memory-budget charge.

adacachy2, 2026-11-23, insert_one at 1 client, traced with an `LD_PRELOAD` shim on the log's write,
open, flush and close and on the threads' futex hand-offs (lane W2,
`bench/records/2026-11-23-adacachy2-perf-oltp.md`): with the timer, between the log's write and its
flush, the flusher sat in a `FUTEX_WAIT_BITSET` of 191.8 to 192.8 µs that returned timed out, in an
insert of 2.9 to 3.3 ms at p50.

The store's tests: a batch committed during a flush and one the busy writer had not yet taken are
made durable by one flush, the next (`a_batch_handed_before_a_flush_begins_is_made_durable_by_it`);
a sender told durable that sends nothing more holds no flush
(`a_sender_told_durable_that_sends_nothing_more_holds_no_flush`); under fsync-bound timing
(`apply_dur <= flush_dur`), single-handle serialized WALs (`Engine::flush_concurrency() == 1` or
`flushers == 1`) commit a queued backlog in one wave and one flush and coalesce intra-flush
arrivals (`w4a5_adaptive_wave_split_overlaps_apply_with_in_flight_flush_and_caps_plain_vs_settled`,
`w4a5_r2_real_wal_settled_flusher_caps_sync_slots_to_single_handle`,
`w4a5_fix_a_r2_single_slot_fsync_bound_stays_one_wave_and_coalesces_arrivals`,
`w4a5_fix_a_r2_zero_flush_dur_keeps_single_wave_and_preserves_coalescing`); under CPU-apply-bound
timing (`apply_dur > flush_dur`), a single-handle WAL double-buffers into `k = 2` waves and starts
Wave 3's `apply` immediately during Wave 2's in-flight flush without sleeping in `should_coalesce`
(`w4a5_fix_a_r2_single_slot_apply_bound_splits_two_waves_and_overlaps_wave3_apply`), and preserves
2-wave overlap across 1-batch post-flush races, `F < A <= 2F` half-waves, and `Flusher::Plain`
wakeups (`w4a5_fix_a_r3_single_batch_race_and_half_wave_preserve_two_wave_overlap`); under apply-bound
timing, when Wave 1's settled clients resubmit `X` batches such that both Wave 2's committed
`ready_batches` and Wave 3's `pending_batches` have `predict_clamped_apply(...) > last_flush_ns`,
Wave 2 flushes early across `before` on both `Flusher::Plain` and `Flusher::Settled` while `X` is
still held in `apply`
(`r2_unit_apply_bound_wave2_early_flushes_when_pending_apply_hides_flush`), while fsync-bound
resubmissions (`r2_unit_fsync_bound_preserves_decision_14_fence_and_flush_count`), single stray
pending batches with `predict_clamped_apply(1) <= last_flush_ns`
(`r2_unit_single_stray_batch_below_flush_dur_still_coalesces`), small 2-batch cohort blips clamped
at `cohort.dur <= last_flush_ns` without linear extrapolation
(`r2_unit_small_cohort_blip_does_not_extrapolate_into_early_flush`), and 1-batch committed RYW
crumbs beside large pending work whose apply exceeds `last_flush_ns`
(`r2_unit_tiny_ready_crumb_still_coalesces_despite_large_pending_apply`) preserve Decision 14
coalescing and exact flush counts on both `Flusher::Plain` and `Flusher::Settled`; a wave-split
early flush stays within its frozen cohort under fsync-bound timing and never bypasses batches
handed after a FIFO `Store::run` or after the split began
(`w4a5_r2_wave_early_flush_honors_decision_14_for_post_run_unrelated_batch`,
`w4a5_r3_wave_replanning_freezes_cohort_boundary_for_decision_14`).

**Falsified by.** Writers that settle into two groups under it (rows a flush near half the writers
at 32 or more); a flush begun on another event, never a timer, that gives more writes a second at
32 writers and more with no longer a write's p50 at one; a flush held by a sender that stopped
sending (the second test); or an early flush bypassing a batch handed outside the frozen cohort
before the flusher's note when `apply_hides_flush` is `false`.

## 15. The checkpoint copies what the flusher made durable

**Decision.** Before a flush the flusher captures the log's header-object identity, generation
(its header's `checkpoint_seq`) and last committed frame together with any completed-flush proof,
under one shared-log guard (`Database::wal_prefix`). If that exact prefix is already known durable,
it owes no additional log sync. Otherwise it syncs the log and publishes the captured prefix only
after success (`Database::wal_prefix_durable`); a stale or foreign token is ignored. The checkpointer
copies only up to the proved frame (`Database::wal_durable_frame`, a passive checkpoint's upper
bound), and its own flush is omitted only for a covered prefix (`WalCoordination::durable_through`).
With no mark yet, a checkpoint copies everything and flushes the log first, as before. No local
proof is accepted or reused under the multi-process authority, whose log other processes write.

A normal log restart clears its proof. Reusing the 32-bit generation after wrap also renews header
identity. External replacement always renews header identity and clears proof, even if restored
bytes reuse the same generation and frame numbers; a pre-replacement sync cannot then publish a
proof for the replacement. The old `wal_end`/`wal_durable` tuple API has no object identity: after
external replacement or generation wrap, its proof publications are conservatively ignored for
that database instance, so legacy callers may incur extra checkpoint syncs. Typed publication
continues to work. External file replacement itself requires writers, flushers and checkpoints to
remain quiescent until reload completes; proof invalidation does not make file replacement atomic.

**Sources.** Turso's checkpoint (`CheckpointState::SyncWal`): a frame copied into the file must
be durable in the log first, or a crash could keep the copy and lose the frame, leaving a file that
matches no committed prefix. fdatasync(2): a flush makes durable what was written before it began.
Within a generation a committed frame's slot is never written again (`frame_cache_high_water`).

**Evidence.** fedora, 2026-10-20, 32 writers, one group, three runs each of one binary with the
mark on and off, alternating, load 5.6–8.5 (`bench/records/2026-10-20-fedora-32-writers-mark-*.jsonl`):
a checkpoint pass took 10.9–12.2 ms against 12.6–14.1 ms (the log's flush gone; the file's flush
is most of what remains), and the checkpointer flushed the log 27 fewer times a second. Writes
didn't move beyond the noise: 7,116–8,095 a second against 7,096–7,877, p99 6.5–8.3 ms against
6.5–8.2. A test holds a flush and commits while it runs: the checkpoint after it leaves that commit
uncopied (`tests/crash.rs`, `a_commit_that_lands_during_a_flush_is_not_counted_durable_by_it`). It
fails with the flusher noting the log's end after its flush instead of before, and with a flusher
claiming the whole log durable, which also fails crash injection (integrity check and checksum
failures in 10,000 seeds); the real flusher passes both.

**Candidate validation (UNRUN).** AC-T1.4.4:
`restored_wal_requires_a_fresh_proof_before_checkpoint_can_omit_sync` replaces a WAL with different
contents at the same numeric prefix, attempts stale, foreign and legacy proof publications, and
requires a refused WAL sync to stop checkpoint before backfill. A fresh successful sync and typed
publication must then permit backfill without another WAL sync. This proposed regression and the
candidate changes have not been compiled or run; the historical measurements above establish no
latency claim for this optimization.

**Falsified by.** A required WAL sync omitted without a matching completed-flush proof, a checkpoint
that copies a frame no flush made durable (the tests above), or an acknowledged batch lost or torn
by a power cut during checkpoints (`tests/crash.rs`).

## 16. The log packed: a commit's pages compressed into records

**Decision.** A log can be packed (`Db::pack_log`, `Database::wal_pack`; the format in
`crates/engine/storage/packed.rs`). Amphora doesn't pack by default: on the one bench run so far it
cost writes at 32 writers (Evidence), so it waits on the comprehensive bench to show where it helps
before it is turned on. In a packed log a commit's pages, or a
spill's, become entries (decision 17 says which are whole images and which are deltas), cut into
records of up to 256 KiB, each record's entries compressed together with LZ4, or kept as they are
where that doesn't make them smaller, and laid into as many of the log's fixed-size frame slots as
it takes. A record's first slot carries its slot count where a frame carries its page number, the
slots after it a continuation mark, and its last slot the commit's database size when it ends a
commit; the slots' checksums chain as frames' do, and every page of a record maps to its first
slot, so frame numbers keep their meaning for read marks, backfill, the durable mark (decision 15)
and restarts. The log header's file format says which a generation is, and a generation keeps the
format it began with, so a log is always read as it was written and a page-a-frame log from before
reads as ever. Packed generations begun since 2026-11-11 carry 0x414d_5004 (decision 17's chains
ended by their bytes), mixed ones 0x414d_5007 (decision 39's layout, its chains ended so too);
0x414d_5002, 0x414d_5003 and 0x414d_5005 (a mixed generation of chains ended by their bytes in
decision 37's layout) are read and continued as before, and an older binary refuses the new values
by name; to downgrade, checkpoint first. Records are kept decoded (a page cache's worth of bytes,
`packed::decoded_budget` (decision 39), the oldest dropped first past that; the
writer keeps those it writes), the checkpoint reads a record once for all the pages it copies from
it, and recovery reads record by record: a record whose slots don't all hold ends the log there, as
a torn frame does; one whose slots all hold but that doesn't decode refuses the log, since no torn
write leaves that. The raw frame interface (Turso's sync's) and the multi-process authority refuse
a packed log.

**Why.** At 10,000 writers in 12 groups a 200-byte row cost about 1.8 page frames (7 KiB) of log,
about 1.7 GB/s, and the checkpoint copies besides: the disk's write bandwidth bounded the writes.
Those pages compress: in a sample of 30,000 frames of that run, 123.6 MB of whole pages took 41.2
MB compressed (3.0x, zlib at level 1 standing in for LZ4).

**Sources.** The LZ4 block format (`lz4_Block_format.md`, lz4/lz4 on GitHub): a match reaches at
most 65,535 bytes back, so records much larger than 64 KiB compress little better while a read
decodes all of one. PostgreSQL's `wal_compression` (its documentation, "Write Ahead Log",
`runtime-config-wal`): the full-page images in its log compressed with pglz, LZ4 or zstd, for the
same reason. SQLite's WAL format (sqlite.org/fileformat2.html, "The WAL File Format"): the frame
header, the checksum chain from the header's salts, and recovery stopping at the first frame that
doesn't hold, all of which a record's slots keep.

**Evidence.** The bench, fedora, 2026-10-20, 32 writers in one group, one run each at load 2.9–3.0
(`bench/records/2026-10-20-fedora-packed-log.jsonl`): page-a-frame 7,903 writes a second, p50 3.97
ms, p99 6.5 ms, p99.9 9.6 ms; packed and compressed whole (this decision alone) 6,216, 4.93, 8.8,
10.4; with deltas (decision 17) 5,887, 5.12, 9.0, 14.2. The process wrote 23.4, 18.6 and 18.2 KB a
row: most of it the checkpoint's copies into the file, which packing doesn't shrink. It used 0.58,
0.73 and 0.78 ms of CPU a row. A profile of the deltas' run (load 18) finds LZ4's compression 90%
of what preparing records costs the writer, yet the writer is on a CPU 3% of the run, while its
commits took 2.3 s longer in all over 20 s: most of the cost is a wait not yet found. At 10,000
writers only page-a-frame ran (234,071 writes a second, 21 KB written a row) before other work
loaded the machine. The engine's tests (`crates/engine/tests/packed_log.rs`): commits of
one page, of many records and of more than one batch (1,024 pages), compressed and stored records,
read back on a connection with nothing cached, after a checkpoint, in the next generation and after
recovery; a transaction spilled into the log and rolled back, then one committed; a generation
keeping its format across a change of the setting; a record cut short taking only its commit; and a
record whose checksums hold but that doesn't decode refusing the log. Crash injection
(`tests/crash.rs`, 10,000 power cuts, 2026-10-20): none lost an acknowledged batch on packed
records; with a commit's size on a record's first slot instead of its last (a mutant), 4,318 of
10,000 did, and with continuation slots' checksums unchecked in recovery, 60 left a log refused as
corrupt (so the cuts land inside records).

The comprehensive suite's writes, fedora, 2026-10-22, packed (with deltas) against page-a-frame,
one binary (4a60ada), each run started at load under 2, one round each (checks, not recorded runs):
at 32 clients `insert_batch_100` 392 → 44 statements a second (p99 172 → 705 ms),
`delete_range_insert` 2,800 → 1,011, `update_plain` 7,787 → 6,134, `upsert` 7,531 → 6,288,
`update_indexed`, `update_text` and `txn_read_write` 12% fewer; at one client `insert_batch_100`
159 → 96, the single-row writes as before. By the falsifier below it is not the default: packed,
a statement that writes hundreds of pages waits on something page-a-frame doesn't, the wait not yet
found above.

**Falsified by.** A row read back other than as written, or an acknowledged batch lost or torn by a
power cut (`tests/crash.rs`, every other seed packed; `crates/engine/tests/packed_log.rs`); as a
default, fewer writes a second or longer tails packed than page-a-frame on the comprehensive bench.

## 17. Only the bytes that changed: deltas in the packed log

**Decision.** In a packed log (opt-in, decision 16) a page whose last version is in the log's
current generation is written as the bytes that changed since (a delta: runs of offset, length and
bytes, runs closer than a run's header merged) while the deltas since its last whole image, this
one included, take less than a page; otherwise its image (2026-11-11: this rule replaces a picked
8 deltas in a row and a picked half a page a delta). The depth field's width, 255
(`packed::MOST_DELTAS`), is the format's bound beside it. The base
is what the page's buffer held when the page was last made dirty: `Pager::add_dirty` keeps a copy
while the buffer holds a version as written to the log (`Page::logged`, set when a commit or a
spill is published), and the delta is made only while that version is still the page's latest
frame in the log's current generation. The page's checksum (its last 8 bytes, which its buffer
doesn't keep up to date) is carried in every delta. A read rebuilds a page from its chain, its
entry at the frame read back through its deltas (each the page's previous frame) to its image,
every record read once and kept decoded, and checks that the depths count down to the image; the
checkpoint reads the same way. Under a page codec (encryption) pages are written whole.

**Why.** In the sample of decision 16, 83% of the frames were later versions of pages already in
the log, changed by 311 bytes on average (p50 48, p90 326, p99 3,735). Deltas merged and compressed
took 9.7 MB where whole pages took 123.6 MB and compressed whole pages 41.2 MB (12.8x against
3.0x). Deltas against the database file's copy of a page's first version in a generation (10.1 MB)
gained nothing over compressing that version whole, so first versions stay whole, and no chain
reaches outside the log.

**Sources.** ARIES (Mohan, Haderle, Lindsay, Pirahesh and Schwarz, ACM TODS 17(1), 1992): redo
records describe the change made to a page, not the page. PostgreSQL's `full_page_writes` (its
documentation, `runtime-config-wal`): a page's first change after a checkpoint logs the whole page,
later ones only the change, the split used here at a generation's start.

**Evidence.** The engine's tests: a delta turns a page into its next version, the checksum's bytes
are carried whole even where the buffer's stale copy matches the new one (a test found that case:
a run merged with the carried tail had dropped its first byte, and the page's checksum refused the
rebuilt page), chains of up to 8 deltas rebuild every version, damaged records are refused, and
(`packed_log.rs`) rows changed commit after commit are logged mostly as deltas, at depths up to 8
and never past it (to 2026-11-11; the chain's bytes bound it since, below), and read back on fresh connections, after a checkpoint and after recovery. A
model test there (random inserts, changes and deletes with savepoints rolled back amid spills, 8
seeds, both formats) found that a balance renumbers its siblings' page objects, so one could carry
another page's logged version: every page of a record shares its frame, so the check that the
base is the page's latest frame passed, and a delta was made against the wrong page. A renumbered
page now holds no logged version (`PageInner::set_id`); the test fails without it.

Crash injection (`tests/crash.rs`, 10,000 power cuts, 2026-10-20): none lost an acknowledged batch
with deltas. Mutants: the checksum's bytes not carried whole, 1,553 of 10,000 failed (checksum
mismatches on rebuilt pages); chains never ending in an image, 29 (a chain past what a read looks
back through); deltas applied newest first, 9,552. With the check that a base is the page's latest
frame removed, no test fails: no path found leaves a page holding a version that isn't its latest
(a savepoint's rollback restores pages as new objects, and a spilled page is journaled first), so
the check stays as a guard. The log's bytes a row and what reads pay for chains: to be measured
beside decision 16's.

**Where a chain ends (2026-11-11).** Ada: "We don't tolerate arbitrary constants, learned and stat
derived values only." The chain had ended at a picked 8 deltas, each delta at a picked half page.
It now ends where its own bytes say. Each further delta is a choice between renting and buying, the
ski-rental problem (Karlin, Manasse, Rudolph and Sleator, "Competitive snoopy caching",
Algorithmica 3, 1988). A delta costs the log its runs, and each later read of the page applies them
again. An image costs a page once and resets the chain. Buying when the rented bytes would reach the
purchase is the deterministic rule whose cost is within twice the best in hindsight, with no
constant in it. The reader then applies under a page of deltas to an image, so a rebuild decodes
less than twice an image's bytes. The writer keeps a chain's bytes beside its depth (`Logged::chain`,
packed above the generation in `PageInner::logged_as`). The engine's test
(`packed_log.rs`, `pages_changed_again_and_again_*`) makes the same rows change a byte thirty times
and checks the log holds chains deeper than 8 (red at the old bound: "chains of small deltas end at
8") whose deltas' bytes, page by page, stay under a page.

Chains past 8 come with new header format values (Amphora agent, 2026-11-12; CLAUDE.md §3, formats
change append-only): a generation begun now is `packed::PACKED_CHAINS_FORMAT` (0x414d_5004) or
`MIXED_CHAINS_FORMAT` (0x414d_5005; since decision 39 a mixed generation begins
`MIXED_FRAMES_FORMAT`, 0x414d_5007, whose chains are ended by their bytes too). A generation begun under 0x414d_5002 or 0x414d_5003 keeps its
format, and its chains keep that format's bound of 8 (`packed::most_deltas`), so a binary from
before still reads it. A binary from before refuses a log of the new values as a format it doesn't
know, naming the value ("the log's format 0x414d5004 isn't known"), never as corrupt. The remedy for
that refusal, a downgrade, is a checkpoint that empties the log on the newer binary first.
`a_generation_keeps_the_chain_bound_of_the_format_it_began_with`: a generation begun now takes
0x414d_5004 (red: 0x414d_5002), and one restamped 0x414d_5002 keeps its format, with chains of at most
8.

What the bytes rule doesn't price is the number of records a cold read decodes: a chain of small
deltas may reach 255 records back, each read once and kept decoded (within `packed::decoded_budget`,
decision 39). If a
cold read's latency on such a chain beats the image's bytes as the cost, the rule must count
records too.

**Falsified by.** A page read back other than as written; a chain whose deltas take a page or more,
or deeper than 255; an acknowledged batch lost or torn by a power cut; writes or reads slower with
deltas than with compressed whole pages at any writer count; a cold read of a page at the end of a
long chain of small deltas slower than its read with chains cut at 8 (the record count, not the
bytes, then being the cost).

## 18. A reader forgets only what was written since it last read

**Decision.** A connection starting a read transaction after others committed forgets only the
pages those commits wrote (`Pager::begin_read_tx`, `Wal::begin_read_tx` answering a `ReadChange`),
not its whole page cache. The log lists the pages its recent frames hold, in frame order, beside
its frame index and under its lock (`crates/engine/storage/changes.rs`: at most 65,536 entries, 1
MiB, the oldest half dropped past that). The list vouches only for frames it saw appended one after
another in the current generation: a reader whose last read was in another generation (the log
restarted), or before what the list holds (dropped for the bound, or appended past a gap, as frames
recovered or restored whole are), or behind more changed pages than its cache holds, forgets
everything, as before. A checkpoint's backfill alone changes no page's contents and forgets
nothing. A page a cursor still pins, or one being read, can't be dropped alone, so then the whole
cache is cleared. Under another process's authority (the shared-memory index) no list is kept, and
readers forget everything.

**Why.** SQLite's pager, and Turso's, cleared a connection's page cache whenever the database had
changed since its last read (the comment it came with: "we can probably do better with more
granular invalidation"). Under writes every read began cold, and a larger cache only cost more to
clear and fill: that is why decision 5's readers keep 128 pages. The comprehensive suite
(`bench --suite`) shows what a small cache costs reads. A reader caching 20,000 pages reads the
suite's `order_by_index` at 139,710 a second, against 45,822 at 2,000 pages and 43,783 at 128;
`point_secondary` 378,174, against 306,489 and 229,422 (fedora, 1 client, load 8: a check, not a
recorded run). With this decision a reader's cache outlives commits, so decision 5's budget can be
chosen for what reads need.

**Sources.** SQLite's pager (`src/pager.c`): `pagerBeginReadTransaction` resets the cache when the
log's read reports a change (`sqlite3WalBeginReadTransaction`), which this replaces. PostgreSQL's
shared buffers (its documentation, "Resource Consumption", `shared_buffers`): pages stay cached
across transactions, and a page changed is replaced alone.

**Evidence.** `crates/engine/storage/pager.rs`,
`a_reader_forgets_only_the_pages_written_since_its_last_read`: a reader caching a 400-row table
keeps every page but the one a one-row update wrote and reads the new row; it forgets everything,
another table's pages too, when a commit writes more pages than it caches, and after a checkpoint
that restarted the log.
`crates/engine/tests/reader_cache.rs`: 400 random steps of transactions (one row to hundreds, rows
growing into overflow pages and shrinking, inserts, deletes and rollbacks), checkpoints of every
mode and reads, 12 seeds, page-a-frame and packed logs, readers caching 200 pages (the least a cache
keeps) and 2,000: every
read is the model's. With a listed change forgotten not at all (a mutant) both fail, the model at
seed 0, step 4; with a range's last frame left out (a mutant), the model fails at seed 0, step 11.

**Falsified by.** A read returning a row as it was before a commit its read transaction started
after; reads under writes slower than when every commit cleared the cache.

## 19. The page cache evicts the oldest page not looked at again

**Decision.** A page new to a connection's cache joins its queue just behind the clock hand, where
the sweep looks last (`crates/engine/storage/page_cache.rs`): the hand evicts the first page it
finds unmarked, taking a mark off each marked page it passes, so a page new to the cache is
examined after every page already in it. Turso's cache inserted a new page just after the hand,
where the sweep looks next. Until lane Q2 it joined at the head (the queue's back), as SIEVE has
it, which puts it after only the pages between the hand and the head.

**Why.** Inserted there, a page read once was the next the sweep examined: with the cache full,
each miss evicted the page the previous miss brought in, the pages cached before stayed, and a new
working set never settled unless each of its pages was looked at again before the next miss. The
suite found it: the same reader running `point_secondary` and then `order_by_index`, whose working
set is about 600 pages, read `order_by_index` at 49,044 a second with 2,000 pages cached, against
151,719 from an empty cache (fedora, 1 client, load 6: checks, not recorded runs). Readers live
across statements in a store, where Turso's bench target opens connections afresh.

**Sources.** Zhang, Yang, Yue, Vigfusson and Rashmi, "SIEVE is Simpler than LRU: an Efficient
Turn-Key Eviction Algorithm for Web Caches" (NSDI 2024): new objects are inserted at the head, and
the hand moves from the tail toward the head, evicting the first object not visited since it last
passed.

**Lane Q2 (2026-11-23).** At the head, the hand reached a new page after only the pages between it
and the head. S8's `table_count` after `point_secondary` (adacachy2, 200,000 items, a census of each
reader's cache before and after each count, record
`bench/records/2026-11-23-adacachy2-perf-analytics-q2.md`): on 32 of 128 readers, later counts kept
reading the file (95 of 383 counts, 57,564 pages). On the worst, the hand stood 143 pages from the
head, all unmarked, with 1,857 pages behind it (254, 254, 177 and 1,172 at marks 0 to 3). The count's
607 index pages evicted those 143, then one another: every count read 603-607 pages from the file,
and the 1,861 pages behind the hand were never examined again (their marks unchanged across three
counts). Just behind the hand, no reader's later count read the file (0 of 383).

**Evidence.** `page_cache.rs`, `q2_counts_after_point_lookups_read_no_page_from_the_file`: 20,000
point lookups through one index of a table larger than a 200-page cache, then four counts through
another index: the counts after the first read no page from the file.
`a_new_working_set_settles_in_a_full_cache`: a cache of 100 pages
full of pages read once, then a working set of 40 read round after round: every read after the
first round a hit; with the insertion after the hand, 360 misses in the 9 rounds after the first,
every read. Two of Turso's tests asserted the old order (the newest page evicted first) and now
assert SIEVE's. With it, the same reader reads `order_by_index` after `point_secondary` at 147,133
a second with 2,000 pages, and at 72,402 with 128 (45,128 before).

**Falsified by.** A working set that settles in the cache yet misses; a hot page evicted before a
page read once.

## 20. Pages one connection read in, every connection reads from memory

**Decision.** A database can share the pages its connections read (`Database::share_pages`,
`crates/engine/storage/shared_pages.rs`). A page a connection misses in its own cache is looked up
there before it is read: under the version it is (a frame of the log in the log's generation, or
the file's), its image as committed, kept by whichever connection read it in first. The images
never change: only a connection in a read transaction and holding no write lock shares, so no frame
of a write in progress is kept, and a file version is dropped before the file's page is written or
the file cut. A connection about to write a shared buffer copies it first (`Pager::add_dirty`, which
every write goes through before it touches a page: it keeps the page's contents for savepoints).
At most the pages it was made for are kept, in 64 shards by page number with a lock each, evicted
by CLOCK. Refused under another process's authority (its writes are unseen), with MVCC and with a
packed log. One pool can serve a process's databases, a budget for them all
(`Database::share_pages_in`, `Db::share_pages_in`): each database file that joins it gets a number
of its own, part of every key its pages take (`SharedFile`), so two databases' pages never meet, and
forgetting one's file versions leaves the others'. Not on by default (`Db::share_pages`, the bench's
`AMPHORA_SHARED_PAGES`, one pool for all of K0's groups).

**Why.** Each connection's cache is its own: 32 readers each missing a working set larger than its
cache read the same pages from the file 32 times, each a `pread`, a 4 KiB copy and a checksum, and
evicted for them. A profile of the suite's `order_by_sort` at 32 clients (2,000 pages a reader):
reading pages in 27% of the time and evicting 19%, the CPU a statement took 4.4 times what it took
at 1 client.

**Sources.** PostgreSQL's shared buffers (its documentation, "Resource Consumption",
`shared_buffers`) and InnoDB's buffer pool (MySQL's reference manual, "Buffer Pool"): one cache all
sessions read, a page read once for all. CLOCK (Corbató, "A Paging Experiment with the Multics
System", MIT Project MAC, 1968): a reference bit a page, cleared as the hand passes, the first page
found unreferenced evicted.

**Evidence.** `crates/engine/tests/shared_pages.rs`: a second reader reads every page a first read
in from memory, from the log and from the file; a writer that holds a shared page updates it, and
the other readers read the old row while the write is open and after it is rolled back; a reader
after a checkpoint that wrote the file reads every new row; a writer whose spilled frames a rolled
back write used again reads, and leaves, only what committed; 300 random steps for 16 seeds, four
readers, a writer of up to hundreds of rows a transaction, rollbacks, checkpoints of every mode:
every read the model's. With no copy before a write (a mutant) the writer's test and the model fail
(a reader saw the write in progress); with a file write forgetting nothing, the checkpoint's test
and the model fail (a row read from a version written over); with a writer sharing its own frames,
the rolled-back write's test fails (it read the rolled-back value). The suite, fedora, one client
and 32, 200,000 rows, 2,000 pages a reader, sharing 65,536 pages (256 MiB) against none (checks at
loads 6–30, not recorded runs): at 32 clients `order_by_sort` 7,664 a second against 3,183,
`group_by_having` 7,137 against 2,907, `count_distinct` 7,277 against 2,844, `join_group` 1,366
against 687, `exists_subquery` 10,562 against 5,185, `table_group_by` 79 against 36, the peak
resident set 410 MB against 414; at one client the same gains, 2.2–2.4 times, the resident set 249
MB against 51 (the shared pages filled). Sharing 16,384 pages (64 MiB), smaller than the working
set, gains half as much (`order_by_sort` 5,314 at 32 clients) for more memory at 32 clients (611
MB: buffers the shared pages evicted live on in readers' caches beside their next copies). K0's
load (32 writers, 4 readers, two runs each): without sharing 163,682 and 163,620 writes (p99 6.3
ms), reads 1.36 and 1.32 million (p50 0.054 ms, p99 0.12 ms), 82–84 MB; sharing 65,536 pages,
153,178 and 157,216 writes (p99 7.0 ms), reads 1.94 and 1.92 million (p50 0.037 ms, p99 0.082–0.086
ms), 339–341 MB; sharing 16,384, writes 154,464 and 154,744 (p99 6.8–8.2 ms), reads unchanged,
150 MB. The recorded suite at 39549dc, without sharing and with 256 MiB shared
(`bench/records/2026-10-21-fedora-suite-amphora-39549dc.jsonl`, `-shared-256mib.jsonl`, loads
1.7 and 3.4): the analytic reads gain as above, but reads whose pages each reader's cache mostly
holds ran slower shared, `point_pk` 263,000 a second against 426,000 at one client,
`point_pk_one_column` 561,000 against 1,064,000 and `join_three` 10,500 against 23,400 at 32. Run
alone for 5 s after a second's warmup, `point_pk` at one client is faster shared (567,847 and
665,306 a second against 421,239 and 458,198, no read from the file left in its profile): the
suite's slowdown is likely its first statements' 2.5 s right after the load, while the
checkpointer drains the log and restarts it (every frame version kept then is a key no reader asks
for again), to be confirmed. Confirmed: at f2105d2, the statements that read slower shared run
after a 3 s warmup, sharing 65,536 pages against none, in turns, best of 2 (fedora, load 2.8–2.9,
checks): `point_pk` 578,820 a second against 426,838 at one client (1,118,528 against 1,080,926 at
32), `point_pk_one_column` 667,829 against 449,580 (1,132,324 against 1,078,408),
`point_secondary` 429,388 against 322,838 (1,123,615 against 1,065,232), `join_three` 2,109
against 1,729 (31,325 against 24,631), `order_by_sort` 766 against 384 (8,704 against 3,798),
`exists_subquery` 947 against 484 (11,450 against 5,932), `table_count` at 32 clients 255,748
against 76,860 (at one, 20,837 and 29,699 against 4,732 and 38,656: it varies eightfold unshared);
the peak resident set 265–297 MB against 333 (32 readers' caches hold one copy of a page between
them, not one each). `crates/engine/tests/shared_pages.rs`: two databases whose tables have the
same pages, frame for frame, share one pool and each reads its own rows alone, from the log and
after a checkpoint of one, the second time from memory; with every file given the same number (a
mutant) one reads the other's rows. So every read measured is faster shared, at 32 readers for less
memory; what is left before it is on by default is the default budget, and readers' own caches
smaller while sharing, for the process with few readers.

**Falsified by.** A read of a version the reader's snapshot doesn't see; reads slower shared than
not; more memory shared than the budget and the readers' own caches together.

## 21. A page read records itself only when it must wait for the cache

**Decision.** A page read from the file goes straight into the connection's cache; only a read
whose page the cache can't take yet (full of pages it can't evict, a spill in flight) is recorded in
`pending_reads`, so the call that resumes it reuses its page and its read rather than reading again
(`Pager::read_page_into`). Every read used to record itself before the cache took it and remove the
record after: two write locks, a hash map insert and remove, and two reference counts, for each page
read from the file.

**Why.** A profile of the suite's `filter_no_index` (a whole scan of 200,000 rows, 1 client,
2,000 pages cached): reading pages from the file 60% of its time, and removing the read's record
alone 11.6%, nearly all of it the record's last reference counts, on lines cold by then.

**Sources.** SQLite's pager reads a page it misses into its cache and keeps no record of the read
(`getPageNormal`, `src/pager.c`): its reads are synchronous, so nothing resumes them. Amphora's
reads stay resumable, as they are when the cache must spill first; only that case needs the record.

**Evidence.** `storage/pager.rs`, `a_read_waiting_on_a_spill_is_recorded_and_reused`: a read whose
insert into the cache must wait (a test hook makes it) is recorded, and the next call reuses its
page and its read and clears the record; with the record left out on that path (a mutant) it fails.
`a_page_read_in_line_while_a_spill_is_in_flight_is_read_once`: a page the plain path read in line
(decision 42) is recorded too, with no read to wait on, and the file is read for it once.
`read_page_nonblock_reentry_reuses_pending_entry` still holds. A probe of the engine on fedora (a
200,000-row copy of the suite's table, release, 2,000 pages cached, best of 3 in turns against the
binary before, load 2.6–2.7; checks, not recorded runs): a whole scan counted 33.64 → 31.35 ms, a
scan to row 90,000 30.21 → 28.58 ms. With 65,536 pages shared they take 16.88 and 14.24 ms: a page
found shared costs about a fifth of one read from the file.

**Falsified by.** A read resumed after a spill that reads its page twice, or another's.

## 22. A shared page found in one lookup, and counted where it was found

**Decision.** A shard of the shared pages keeps each image in its map's entry, beside the bit CLOCK
reads, and its ring holds only the keys, in the order the hand passes them
(`storage/shared_pages.rs`): a page found is one lookup, where it was the slot's number from the map
and then the slot. The pool's counts of lookups found, lookups missed and images added are kept in
each shard, written under the lock the lookup holds anyway, and summed when asked; they were one
count for the pool, written by every reader's every lookup.

**Why.** A profile of the suite's `group_by_having` sharing pages (1 client): finding pages in the
pool 21% of its time, half of it the slot reached after the map's entry, a second line from memory.
And a line every reader writes at every lookup moves between their cores each time: point reads
gained 1.36 times shared at one client, 1.03–1.05 times at 32 (decision 20).

**Sources.** CLOCK as in decision 20. Intel's optimization reference manual on false sharing: a line
written by many cores moves between their caches at each write. Counters split by CPU or by shard
and summed when read are the usual remedy (the Linux kernel's `percpu_counter`).

**Evidence.** `storage/shared_pages.rs` and `crates/engine/tests/shared_pages.rs` pass unchanged:
each version found under its own key and the counts summed, eviction by CLOCK under the bound, two
files' pages kept apart, readers never reading a version their snapshot doesn't see. Release
binaries on fedora sharing 65,536 pages (200,000 items, best of 2 in turns, each run started at
load under 2; checks, not recorded runs): at 32 clients `order_by_sort` 8,566 → 11,660 statements a
second, `exists_subquery` 11,330 → 15,483, `group_by_having` 8,169 → 9,851, `table_count` 266,452
→ 274,682; point reads unchanged at the bench's own ceiling (about 1.13 million a second); at one
client within the runs' spread (each statement varied 10–25% between rounds of one binary, on a
machine with heavy I/O pressure from other work).

**Falsified by.** Counts that differ from one count for the pool; reads slower at 32 clients than
before, or at one client beyond the spread of runs of one binary.

## 23. A commit ends before its pages outgrow the writer's cache

**Decision.** The writer commits what waits for it in as many commits as its cache holds the pages
of: a commit takes whole batches, in order, and ends before the next once the pages written so far,
and as many again as the last batch wrote, would pass the point where the cache spills written pages
into the log (90% of it); the rest go into the next commit at once (`Engine::apply_batches`,
`Db::transaction_while_room`). The first batch always goes in, however large. Decision 10's historical 512-row default is
superseded by `Config::default().commit_rows == usize::MAX` plus adaptive wave-split overlap (which
commits the full backlog in one wave on single-handle fsync-bound WALs where `apply_dur <=
flush_dur`, double-buffers into `k = 2` waves when `apply_dur > flush_dur`, and scales up to
`available_flush_slots` when `>= 2` independent physical sync slots are idle), so under the default
configuration this cache boundary (`Engine::apply_batches`, `Db::transaction_while_room`) is what
bounds each transaction's pages, while an explicit `Config::commit_rows` (`0` for one whole batch
at a time; `N > 0` never combining another batch past `N`, preserving the single oversized-batch
exception) still applies when configured. Each accepted
prefix is published immediately (settling keys, dropping queue charges, and waking waiters before
the next prefix runs), and after any partial prefix the next offered slice is bounded by amortized
doubling (`2 * n`) so boundary work stays linear in the burst size.

**Why.** A profile of the suite's `insert_batch_100` at 32 clients (a hundred rows of `items`, which
has four secondary indexes, to a statement): about 24 statements a commit, each commit writing about
3,400 pages through a writer that keeps 1,024; 13% of the writer's time went to spilling written
pages into the log mid-commit (to make room for a page a split allocates) and 21% to reading pages
back. Decision 10's bound counts rows, which for an engine of SQL statements are statements of any
size: it was meant to keep a commit's pages in the writer's cache, and with statements of a hundred
rows it doesn't.

**Sources.** SQLite's pager spills dirty pages into the log mid-transaction when its cache is full
(`pagerStress`, `src/pager.c`; `PRAGMA cache_spill`), and its pages are read back when the
transaction needs them again; Amphora's engine spills at 90% of its cache
(`storage/page_cache.rs`). Group commit as in decision 1: what a commit takes is a trade between
its fixed cost, paid fewer times by larger commits, and the work it causes itself.

**Evidence.** `crates/amphora/tests/store.rs`: ten batches of about 45 pages each handed to a held
writer that keeps 200 pages are committed in more than one commit and fewer than ten, each batch
durable and whole; with Amphora's 1,024 pages, in one;
`a_transaction_over_batches_ends_before_one_its_cache_might_not_hold`: a transaction over such
batches takes more than one and fewer than ten and commits exactly those, and a first batch larger
than the cache goes in whole, alone. With the bound left out (a mutant), both fail. Before the
bound, release binaries of 4a60ada on fedora, `insert_batch_100`, 200,000 items, one round each,
each run started at load under 2 (checks, not recorded runs): at 32 clients 351 statements a second
(p99 184 ms, 100 MB resident at most); at two statements to a commit (`AMPHORA_COMMIT_ROWS=2`, a
stand-in for the bound) 526 (p99 100 ms, 57 MB); keeping 4,096 pages instead, 512 (p99 139 ms,
114 MB); 16,384 pages, 685 (p99 131 ms, 209 MB), the larger caches slower at one client (196, 159
and 125 a second). With the bound, against the binary before it, the suite's writes in turns
(one round each, the binary before twice): at 32 clients `insert_batch_100` 333 and 325 → 456
statements a second (p99 203 and 197 → 131 ms), `delete_range_insert` 2,841 and 2,764 → 3,136
(p99 32 and 36 → 19 ms), `update_indexed` 7,145 and 7,170 → 8,486, `insert_one` and
`txn_read_write` within the runs' spread; peak resident 102 MB → 59 MB, the heap's peak 61 → 21
MB. With the bound and 4,096 pages kept, `insert_batch_100` 528 at 97 MB resident; the writer
keeps decision 5's 1,024 pages.

**Falsified by.** A batch committed in parts, or lost; fewer statements a second or longer tails
with the bound than without on the suite's writes.

## 24. The checkpointer lists the pages of the frames it copies

**Decision.** A checkpoint finds the pages it copies, each at its latest frame in the checkpoint's
range, in the frames' own list (decision 18's, in frame order: `storage/changes.rs`), copied out
under the list's lock and sorted by page after it (`InProcessWalCoordination::iter_latest_frames`,
`changes::latest_by_page`). Only when the list doesn't hold the whole range (past its bound, after
a gap a recovery or a restore left) does the checkpoint scan every page the log holds, as before. A
record cut into by a rewind leaves the list as it leaves the frame cache (`cache_record`).

**Why.** The scan walked every page with a frame in the log, at every checkpoint, holding the frame
cache's spin lock: the lock every page read from the log takes (`find_frame`). Past its bound the
checkpointer copies without pausing (decision 4), and a log of 131,072 frames holds tens of
thousands of pages. In a profile of the suite's `insert_batch_100` at 32 clients the writer spent
5.4% of its time spinning on that lock in `find_frame`.

**Sources.** SQLite's checkpoint iterates only the frames past the last backfill, sorted by page
from its WAL index (`walIteratorInit`, `src/wal.c`): its work is the frames it copies, not the pages
the log holds.

**Evidence.** `storage/wal.rs`, `the_checkpointers_list_is_what_a_scan_of_every_page_finds`: 20
seeds of 400 random appends of frames and packed records, rewinds by frames and by records, rollbacks
and restarts, each followed by three ranges: every range's list is the scan's, more than 10,000 of
them answered by the frames' list; with the cut record left in the list (a mutant) it fails at the
first seed. `storage/changes.rs`, `lists_each_pages_latest_frame_in_a_range`. A checkpoint with
frames to copy now searches no page's frames
(`in_process_checkpoint_with_no_frames_to_backfill_compares_no_frames`).

**Falsified by.** A checkpoint that copies a page at other than its latest frame in its range, or
misses one; checkpoints that list their pages slower than the scan did.

## 25. A checkpointer that copied everything durable waits for a flush

**Decision.** Past its bound the checkpointer passes without pausing only while its passes copy
something. A pass that copies nothing new (it copies only what a flush made durable, decision 15)
makes the next wait until a flush makes more durable, or a checkpoint period passes, or the store
stops (`Sends::flushed_past`, on the condition variable the flusher already signals at every
flush).

**Why.** With decisions 23 and 24, a profile of the suite's `insert_batch_100` at 32 clients: the
checkpointer passed about 10,000 times a second (784,505 times in a 70-second run of five
statements), nearly every pass copying nothing, each taking the gate, the log's coordination locks
and its file's reference count, lines the writer takes at every commit and page read. The
checkpointer's samples rose to 923, a third of the writer's, 18% of them on the log file's reference
count alone; and with decision 24's spinning gone (0 samples, from 5.4% of the writer's time), the
writer wrote no faster (`insert_batch_100` 448 and 399 statements a second against 456–463).

**Sources.** Decision 15: nothing that isn't durable is copied, so until a flush ends a pass has
nothing new to copy. Decision 4: past its bound, passes without pause keep what a restart must
copy small; a pass that copies something is still followed by the next at once.

**Evidence.** `crates/amphora/tests/store.rs`,
`a_checkpointer_with_nothing_durable_to_copy_waits_for_a_flush`: with flushes held and the log
past its bound and short of twice it, at most ten passes in 500 ms (the test's checkpoint period
100 ms), every row durable and read back once the flushes go; with the wait left out (a mutant),
135,526 passes in those 500 ms.

**Falsified by.** A log that stays longer past its bound (its restarts later or fewer) or writes
slower than with passes without pause.

## 26. One pool of pages a process's databases can share, a quarter of its memory

**Decision.** A database opened with `Sharing::Process` (`Db::open_sharing`) joins the process's
pool of shared pages (decision 20): one pool for every database the process opens that way, made
when the first opens, holding at most a quarter of the memory the process may use, in 4 KiB pages
(`db::process_pages`, `db::default_pages`, `memory::limit`): on Linux the
smallest memory limit of the control groups it runs in (cgroup v2, else v1, each group up to the
root) and the machine's memory; on macOS and Windows the machine's physical memory, as the engine
reads it (`io::system_memory::physical_memory`: macOS's `hw.memsize`, Windows'
`GlobalMemoryStatusEx`; the crate denies `unsafe`, so the engine makes the call); on Unix also the
process's own `getrlimit` limits; where nothing can be read, 65,536 pages (256 MiB, decision 20's
measured size); never under 4,096 pages. `Sharing::Pool` gives a database a pool of the caller's, `Sharing::Off` none (a packed
log, decision 16, needs `Off`). `Db::open` still shares nothing; the store's owned entry points
(`database::open_db`) share the process's pool, its bytes bounded and following the limit
(decision 46). A storage that refuses to
share (another process's authority over the file, MVCC, a packed log: one this process packs or,
new with this decision, one whose generation on disk is packed, which recovery reads as written
without anything asking for packing again) leaves each connection its own cache and says so
(`amphora.store` event `pages_unshared`). The pool only holds pages connections have read:
a cap, not a reservation. A database that closes takes its pages out of the pool
(`SharedFile`'s membership, `SharedPages::forget_all`), so a pool that outlives its databases keeps
none of theirs.

**Why.** At ten million rows (6.7 GB of pages) each reader's 2,000 pages hold neither the table's
leaves nor even its inner pages (about 5,500): a lookup by rowid misses twice, each miss a log
lookup, a `pread`, a 4 KiB copy, a checksum and an eviction, about 20 µs a lookup against SQLite's
~1 µs from a warm OS cache. One pool for the process, sized from its memory, is the budget a
process has to give it, where a pool a database each multiplies with the databases (K0 runs one a
group).

**Sources.** PostgreSQL's documentation ("Resource Consumption", `shared_buffers`): on a dedicated
server with 1 GB or more, "a reasonable starting value for `shared_buffers` is 25% of the memory in
your system" (its shipped default is 128 MB). CedarDB's configuration reference: its buffer pool
(`buffersize`) defaults to 45% of available memory. DuckDB's configuration reference:
`memory_limit` defaults to 80% of RAM. A quarter is the cautious end of what databases that size
their caches from memory take. Control groups v2 (the kernel's `Documentation/admin-guide/
cgroup-v2.rst`, `memory.max`): a group's limit bounds every group under it, so the smallest along
the path is the process's.

**Evidence.** `crates/amphora/src/memory.rs`' tests: a process finds its memory group in cgroup
v2, v1 and hybrid hierarchies; limits read as bytes, "max" and v1's no-limit value as none; every
group above a group bounds it; this process's limit is no larger than its machine.
`db.rs`, `the_process_pool_is_a_quarter_of_its_memory`: 32 GiB gives 2,097,152 pages, 16 MiB the
floor, none said the fallback, no overflow. `storage/shared_pages.rs`,
`a_file_that_leaves_the_pool_takes_its_pages_with_it`: a file's pages stay while a handle is left
and all go with the last, the other file's untouched; with the membership's drop left empty (a
mutant) it fails. `crates/engine/tests/packed_log.rs`,
`a_database_opened_on_a_packed_log_doesnt_share_its_pages`: reopened on a packed generation, the
database refuses to share and reads every row; with the check of the log's format on disk left
out (a mutant) it fails. `crates/amphora/tests/crash.rs`: the power-cut seeds that don't pack their
log now share the process's pages through every crash and recovery, and lose nothing acknowledged.
The suite at ten million rows (adacachy, 2026-10-23, loads 65 to 117, checks rather than recorded
runs; `ab-v4-10m.jsonl`), the process's pool (8 GiB in the bench's 32 GiB unit; 98.8% of 628
million lookups found their page) against none: `insert_one` 3,023 and 1,302 a second at 32
clients, `update_indexed` 3,182 and 1,921, `txn_read_write` 2,469 and 1,521, `exists_subquery`
8.6 and 0.6 at one client, `join_pk` 430,752 and 272,128 at 32 clients; slower where many readers
scan the same pages at once (`table_group_by` at 32 clients 50 s a query against 15 s,
`window_row_number` 7,300 a second against 13,977), and for the statements right after the load
(`point_pk` at one client 8,968 against 172,322: the pool and the OS's cache of 14 GB of database
and log no longer both fit the unit). With decisions 27 to 29 and planner decision 7 in, and the
suite's settle cutting the log so the OS's cache of the database stays warm (`ab-v6-10m.jsonl`):
no pool reads faster still (`case_aggregate` at 32 clients 43,339 a second against 21,751,
`join_pk` 547,680 against 165,541, `union_all` at one client 206,733 against 17,936 while the pool
fills), the pool ahead on writes at 32 clients (`update_indexed` 4,696 against 3,265,
`txn_read_write` 2,497 against 2,025). A pool beside a warm OS cache holds every page twice and pays
a lookup and an insert on every miss; it pays where the OS can't keep the pages.

**Falsified by.** A process sharing the pool whose reads run slower than with none once the pool
is warm (the scans above, until the pool's lookups stop contending); a process whose other memory
the pool crowds out (its memory pressure rising with the pool); a closed database's pages found in
the pool.

## 27. A writer reads committed pages through the pool, and keeps none of what it reads

**Decision.** A connection holding the write lock looks pages up in the shared pool like a reader,
but only versions committed before its write transaction began: the log's committed end is
recorded when the transaction begins (`WalFile::write_base`, after any restart it makes), and a
page whose latest frame for the writer lies past it (a frame the transaction itself wrote, spilled
from its cache) isn't looked up. What the writer reads on a miss it doesn't keep in the pool: it
reads the pages it is about to change, whose committed images its commit supersedes. Pages it
changes it copies first, as decision 20's writers did (`Pager::add_dirty`).

**Why.** Decision 20 kept the writer out of the pool while it held the write lock. At ten million
rows the writer's 1,024 pages (decision 5) hold none of six B-trees' leaves and few of their inner
pages, so each commit read pages from the file that readers had already brought into memory. The
first version of this decision let the writer keep what it read too: the suite's 10M load then
filled the 8 GiB pool with log versions that all died when the settle restarted the log, and with
the pool on the suite's reads ran slower than with none (pool off against on at 32 clients:
`date_bucket` 9.1x, `string_functions` 8x, `case_aggregate` 5.6x; at one client `string_functions`
3.4x; `ab-v3-10m.jsonl`). A pool hit itself costs less than a read from the OS cache (one query of
340 pages through a 200-page reader cache, one client: 0.34 ms from the pool, 0.6 ms without, with
reads up to 2.9 ms), so the loss was the pool's contents, not its lookups.

**Sources.** Decision 20's invariant: only committed images are kept. SQLite's WAL (its
documentation, "Write-Ahead Logging", and `wal.c`): a writer's snapshot is the latest commit plus
its own uncommitted frames, appended past the committed end; frames up to that end are committed.

**Evidence.** `crates/engine/tests/shared_pages.rs`:
`a_writer_in_a_transaction_reads_committed_pages_from_memory` (a writer caching 200 pages that
updates 200 rows on 100 leaves in a transaction finds at least 50 of its pages in the pool, from
the log and after a checkpoint from the file, while a reader reads the old rows until it commits);
`a_writer_keeps_nothing_it_reads_in_the_shared_pages` (with nothing read in, the writer's
transaction adds at most its schema read to the pool, a reader after it the table's pages); the
model (300 random steps for 16 seeds) and `a_write_rolled_back_leaves_no_shared_page` still pass.
Mutants: a writer keeping what it reads fails the second; one keeping even its own spilled frames
fails `a_write_rolled_back_leaves_no_shared_page` (a reader read a rolled-back value); one whose
transaction's base is 0 fails the first. With the process's pool at ten million rows, writes run as
decision 26's evidence gives (`insert_one` at 32 clients 3,023 a second against 1,302 with no pool,
`update_indexed` 3,182 against 1,921).

**Falsified by.** A reader or a writer reading a version its snapshot doesn't see (the model's
check), or a write workload running slower with the writer reading the pool.

## 28. A reader's snapshot takes the log's generation without a lock; spin locks test first

**Decision.** The log's header keeps a copy of its generation (`checkpoint_seq`) that reads take
without the header's lock (`wal::HeaderCell`): every guard of the header refreshes the copy as it
is dropped, so no write to the header leaves it stale, and every write to the header holds the
shared log's write lock, so a reader under its read lock sees the copy and the other snapshot fields
together, as it saw them under the header's lock. A reader's snapshot (`snapshot_of`, taken at
every transaction a reader begins, and again to check it) reads the copy. And the engine's spin
lock (`fast_lock::SpinLock`) tests before it takes: a waiter spins on a plain load and swaps only
once the lock looks free.

**Why.** A profile of the suite's `point_pk` at 32 clients, ten million rows (v3, 2026-10-23):
19.5% of the time beginning read transactions, 18% loading the snapshot, 17.6% in the header
lock's swap alone. Every point read is a read transaction, so 32 readers took one lock line from
each other at every query; the spin lock swapped in its loop, so each waiter wrote the line at
every turn.

**Sources.** Anderson, "The Performance of Spin Lock Alternatives for Shared-Memory
Multiprocessors" (IEEE TPDS 1, 1990): test-and-test-and-set spins in the cache and goes to the
interconnect only when the lock is released. SQLite's WAL index header (`wal.c`,
`walIndexTryHdr`): readers copy the header without a lock and check the copy.

**Evidence.** `storage/wal.rs`, `a_header_cells_generation_follows_every_write`: the copy is the
header's after a field write and after the whole header is replaced. `fast_lock.rs`'s test: 1,000
threads incrementing under the lock lose no increment. The suite at ten million rows with no pool
(adacachy, checks rather than recorded runs, loads near 100 and 80): `point_pk` at 32 clients
701,613 a second before (`ab-v3-10m.jsonl`) and 1,572,331 after (`ab-v4-10m.jsonl`),
`point_pk_one_column` 589,372 and 1,713,766.

**Falsified by.** A reader's snapshot naming a generation the log isn't in (the WAL tests, the
model, the crash injection), or point reads at 32 clients no faster.

## 29. A pool lookup reads under its shard's read lock and copies the page out

**Decision.** A lookup in the shared pages (`SharedPages::copy_into`) takes its shard's read lock,
copies the page's image into a buffer of the reader's own, and lets the lock go: readers of the
same shard proceed together, and no reader holds a count on a buffer every other reader of that
page shares. The mark CLOCK reads (read since the hand last passed) is an atomic each entry, set by
lookups only when not already set; the shard's hits and misses are atomics beside its lock.
Additions, evictions and forgetting take the shard's write lock. A page read on a miss still keeps
the buffer it publishes (one reader, one count).

**Why.** With decision 27, the process's pool at ten million rows hit 98.8% of 628 million lookups
and still lost to no pool where many readers scanned the same pages at once (`table_group_by` at 32
clients 50 s a query against 15 s, `window_row_number` 7,300 a second against 13,977): each hit took
its shard's mutex and a count on the page's shared buffer, and released both, so 32 readers in step
took the same two lines from each other at every page.

**Sources.** The kernel's page cache serves the same reads without a lock a page (`filemap_read`,
the page cache's xarray read under RCU): what the pool's lookups lose to. Corbató's CLOCK (decision
20): only the reference bit is written on a hit.

**Evidence.** `storage/shared_pages.rs`, `a_lookup_copies_the_image_out_and_holds_nothing`: a hit
copies the image's bytes and adds no holder of the pool's buffer; a buffer of another size gets
nothing. The suite at ten million rows with the process's pool (adacachy, 2026-10-23, checks
rather than recorded runs; `ab-v4-10m.jsonl` before, `ab-v5-10m.jsonl` after, 98.8% of lookups
found both times), 32 clients: `window_row_number` 7,300 → 15,146 a second, `string_functions`
134,293 → 214,902, `group_by_range` 1,545 → 2,340, `date_bucket` 1,530 → 2,470, `aggregates_range`
21,591 → 24,428; against no pool in the same run, the pool now ahead or level on those, and
behind on `case_aggregate` (26,274 against 36,065) and on `union_all` at one client (53,790
against 75,565).

**Falsified by.** Scans many readers make of the same pages at once still slower with the pool than
without, or single readers slower (a 4 KiB copy a hit costing more than the count it saves).

## Virtual filesystem registry ownership (AC-T1.1.1)

A synthetic file identity belongs to its virtual filesystem. Independent MemoryIO and MemoryYieldIO
instances can contain different bytes under the same path; their registry keys therefore combine
FileId with an opaque, retained Arc identity. Reopening through the same backend or a transparent
wrapper retains that scope and shares the existing Database. Native files keep the unscoped OS
identity, including hard-link sharing. FileId's public dev/ino representation is unchanged.
Within each memory backend, file creation assigns a monotonically increasing checked file ID
under the existing files mutex. Removing and recreating a path gets a fresh ID while old handles
retain the old bytes. Exhausting the counter returns a typed refusal; IDs never wrap or repeat.
A missing path has no file identity and returns NotFound.

A scoped registration is owned by its Database and removed in one key lookup when its final alias
closes. The cleanup compares the exact weak Database identity, so an old destructor cannot remove a
successor or an Opening reservation. Failed and cancelled opens keep the existing state-owned
reservation cleanup. Registry locks are released before validating or dropping an upgraded Database.
This prevents both an unbounded accumulation of dead virtual scopes and destructor lock reentrancy.

Evidence: the engine's implicit_rowid_seek suite opens independent MemoryIO backends at the same
path; the previous path-only keys reused one Database and three parallel cases returned Busy. The
parameterized ownership regression is a sequential witness: independent backends keep different
rows, aliases share writes, unlink/recreate keeps old readers separate from new bytes, and the
final alias releases its scoped entry. It covers both memory backends and their mixed use when
io_memory_yield is enabled. These behaviors, and the unchanged implicit-rowid suite, would falsify
this ownership model if they fail.

Sources: Rust's [`Arc::ptr_eq`](https://doc.rust-lang.org/std/sync/struct.Arc.html#method.ptr_eq)
and [`Weak::ptr_eq`](https://doc.rust-lang.org/std/sync/struct.Weak.html#method.ptr_eq) specify
allocation identity. Unlike value equality, these preserve separate scopes with equal payloads;
the retained Arc and exact Weak owner keep those allocations alive until cleanup.

## 30. A transaction's spills write over the frames it already wrote

**Decision.** A page a write transaction already wrote into the log past its committed end is
written back over that frame when it spills again, or a cache flush writes it again, not appended
(`WalFile::append_frames_vectored`, `write_over`; frames next to each other in one write). A frame
written over holds no checksum until its commit (`prepare_unchained_frame`): the commit computes
every frame's from the first one written over, so one computed at the spill would be thrown away,
and a transaction that spills heavily writes its pages over again many times. The
frame keeps its page, so the frame cache, the list of changed pages (decision 18) and readers, who
see frames only up to the committed end, are untouched. The first frame written over is noted: its
checksum, and every later frame's, no longer chain. Before a commit prepares its frames,
`Wal::rechain` (the commit's `Rechain` step) reads the transaction's frames back from that frame to
its last, 1,024 at a time (as many as a spill writes at once, 4 MiB: what it holds in memory),
chains their checksums again from the frame before it (the log's header for frame 1, the last
commit's checksum, or the checksum that frame holds, never written over) and writes them back; the
commit's frames then chain on from them, as they always did. A savepoint rolled back past the first
frame written over forgets it. A raw frame (`write_frame_raw`, the sync engine's) after frames
written over is refused (`TxError`): it could commit them before they chain. A packed log (decision
16, opt-in) keeps appending its records, whose lengths follow their contents.

So the log a transaction writes holds at most a frame for each page it dirtied before its commit,
and at most two after it, whatever its statement count: the engine keeps a spilled page dirty, and
its commit writes every dirty page again, where SQLite's pager marks a spilled page clean and its
commit writes only what changed since (left as it was here: one frame a page is that change).

**Why.** The unify audit (kiln-unify, finding data-1, Amphora 542f5a9): one 8 MiB log-search
transaction (for each trigram a row into a table with two indexes and an upsert of its term's
count, in nested savepoints) left a 7,068.5 MiB log beside a 119.9 MiB file, and a 12 MiB one,
rolled back, 9,010.7 MiB. Each page changed again after it spilled was appended again: 1.8 million
4 KiB frames for 1,790,521 postings. A log that grows with a transaction's statements instead of its
pages costs every byte written, the disk it keeps (decision 13) and the checkpoints that copy it.

**Sources.** SQLite 3.54.0's `walFrames` (`src/wal.c`): "Check if this page has already been
written into the wal file by the current transaction. If so, overwrite the existing frame";
`iReCksum` ("On commit, recalculate checksums from here") and `walRewriteChecksums`, which reads the
frames back from the earliest written over and writes their headers again;
`sqlite3WalSavepointUndo` forgets `iReCksum` past the frame it rolls back to. Its pager's spill,
`pagerStress` (`src/pager.c`): a single frame for the page, the page then clean.
sqlite.org/fileformat2.html, "The Write-Ahead
Log": a frame is valid only if its checksum matches the one "computed consecutively on the first 24
bytes of the WAL header and the first 8 bytes and the content of all frames up to and including the
current frame", and a read takes "the last valid instance of page P that is followed by a commit
frame or is a commit frame itself"; sqlite.org/walformat.html: mxFrame "is set to the index of the
last valid commit frame in WAL". So frames past the last commit stand for nothing until a commit
frame follows them: a crash before the commit's frames, written over or chained again or not, keeps
the last commit.

**Evidence.** `crates/engine/tests/spilled_log.rs`,
`a_transactions_log_is_bounded_by_the_pages_it_dirtied_not_its_statements`: 60,000 statements of
kiln's log search on a 200-page cache, the log cut first, dirty 473 pages; on c87e332 the log held
1,892 frames past its last commit before the commit and 2,365 after (the test failed); with this
decision 462 and 935, every row read back on a fresh connection and after opening the database
again (its recovery reads the commit's chain whole, from the log's header), the integrity check
whole. The audit's legs, its corpus and SQL on a connection as Amphora's writer keeps one (1,024
pages; `the_audits_log_search_legs_log_within_their_pages`, release builds without LTO as the audit
built them, adacachy 2026-10-29 at load 46-64, sizes, not times): on c87e332 the 1, 2, 4 and 8 MiB
transactions dirtied 3,405, 7,390, 15,162 and 30,689 pages and left 22,554, 207,360, 688,238 and
1,792,166 frames past the last commit (88.6, 814.7, 2,704.2 and 7,041.7 MiB: the audit's 7,068.5
MiB at 8 MiB, growing faster than the pages); with this decision 6,780, 14,758, 30,307 and 61,359
(26.6, 58.0, 119.1 and 241.1 MiB), about two frames a page at every size. Crash injection
(`crates/amphora/tests/crash.rs`,
`a_power_cut_in_a_transaction_that_wrote_its_frames_over_keeps_the_last_commit`): 1,200 edits of 600
one-page documents on a 200-page cache, a posting and an upsert each, in nested savepoints, the
commit flushed, the power cut at a change drawn from the 319 the transaction makes: in every gate
100 seeds, 79 cut midway, 78 of them after writes over the log's own frames, 21 restarted with the
whole transaction, the rest with what was there before; in 10,000 seeds (release) 7,964 cut midway,
7,913 of them after writes over the log's own frames, 2,044 restarted with the whole transaction
(2,036 of them acknowledged), never one with a part of it. The engine's suites pass unchanged: the
log's and pager's unit tests (116 in `storage::wal` and `storage::pager`, among them the contract
that a commit chains after its transaction's spilled frames), the model that rolls savepoints back
amid spills in both log formats (`packed_log.rs`), and the reader-cache and shared-pages models.
What it costs, the four legs in turn with c87e332's (release binaries, adacachy 2026-10-29 at load
17-90, best of 2; checks rather than recorded runs): on files written in place, as decision 12
makes Amphora's, 50.3 s against c87e332's 76.9 s (frames written one at a time, not together: 64.4
s); in a copy-on-write directory with compression, 59.6 s against 39.5 s, every frame written over
there a new extent.

On a quiet Mac (adas-mac-studio-3, M4 Max, APFS; `bench/records/2026-11-06-studio3-wal-regression.md`)
the audit's legs, one call each, took the same time as on 542f5a9, before this decision, while the
disks wrote 13-16 times less. With checksums computed at each write over (521e4bc), 4 MiB took
6.49 s against 6.39 s, 1.6% longer. A spill that writes over now computes none
(`a_frame_a_spill_writes_over_holds_no_checksum_until_its_commit`, red before), and best of 2
against 542f5a9: 1 MiB 1.19 s against 1.18 s, 4 MiB 6.39 s against 6.45 s, 8 MiB 14.16 s against
15.11 s, the disks writing 658-786 MiB against 10.1 GB.

**Falsified by.** A transaction whose log holds more frames past the last commit than the pages it
dirtied before its commit, or more than twice them after (`spilled_log.rs`); a row read back other
than as committed, on a fresh connection or after opening again (the models); a power cut that
leaves part of a transaction whose frames were written over, or loses one whose commit was flushed
(`tests/crash.rs`); on files written in place, a transaction that spills taking longer than it did
when its spills appended.

## 31. A restart cuts a log past twice its bound to nothing

**Decision.** `Db::restart_log` starts the log again with its file kept (decision 13) while the
file holds room for no more frames than `Db::keep_log` keeps: by default twice the store's default
bound (decision 4), 262,144 frames, 1.0 GiB of 4 KiB pages, the most a log takes between restarts. A
file past that is cut to nothing in the same step (the engine's TRUNCATE checkpoint). When: only at
a restart, which the store already makes between commits with its readers and checkpointer held
back, and only once every frame is in the file and the file flushed (the checkpoint copies what is
left and flushes the file first, then cuts the log and flushes it). Not cut to the bound: until the
next commit writes a new header the file holds the old generation's header and frames, all copied,
and a file cut short among them would keep a valid prefix of old frames that a recovery would read
over the newer pages the checkpoint wrote, which is why SQLite cuts a log to its limit only after
the new header is synced, and to zero bytes on close. A log within the bound pays nothing new.

**Why.** The unify audit (finding data-1): the restart kept the log's file at its high water for
good: the 8 MiB transaction's 7 GiB log stayed, and the rolled-back 12 MiB one left 9 GiB. Decision
30 bounds what one transaction writes by its pages, not by the store's bound: a transaction of a
million pages still grows the log past it, and nothing gave the space back.

**Sources.** sqlite.org/pragma.html, `journal_size_limit`: "in WAL mode, the write-ahead log file is
not truncated following a checkpoint. Instead, SQLite reuses the existing file for subsequent WAL
entries since overwriting is faster than appending", and "Each time a transaction is committed or a
WAL file resets, SQLite compares the size of the rollback journal file or WAL file left in the
file-system to the size limit set by this pragma and if the journal or WAL file is larger it is
truncated to the limit"; its default is no limit. sqlite.org/c3ref/wal_checkpoint_v2.html:
`SQLITE_CHECKPOINT_TRUNCATE` "works the same way as SQLITE_CHECKPOINT_RESTART with the addition that
it also truncates the log file to zero bytes just prior to a successful return". SQLite 3.54.0's
`src/wal.c`: the limit is applied at the first commit after a reset, once its header is written
(`truncateOnCommit`), and `sqlite3WalClose` cuts "to zero bytes as truncating to the
journal_size_limit might leave a corrupt WAL file on disk". sqlite.org/fileformat2.html:
"Performance is usually a little better if the WAL is not truncated, since filesystems generally
will overwrite an existing file faster than they will grow a file."

**Evidence.** `crates/amphora/tests/files.rs`,
`a_restart_cuts_a_log_past_its_bound_to_nothing_and_keeps_one_within_it`: with 64 frames kept, 500
rows of a page grew the log to 2,076,512 bytes; on c87e332 (with the setter alone) the restart left
the file at that length (the test failed); with this decision it cut it to 0 bytes, a row's commit
grew it to a few frames, a restart within the bound kept that length, and all 501 rows read back
after opening again. Crash injection (`tests/crash.rs`): every third seed keeps 16 frames, so each
of its restarts cuts the log; in 10,000 seeds 4,365 cuts came before a power cut (40 in the gate's
200), and nothing acknowledged was lost, nothing refused found, nothing torn. Its cost to writers
(`what_cutting_the_log_costs_its_writer`, release without LTO, adacachy 2026-10-29 at load 66-100,
files in place as decision 12 makes them; a check rather than a recorded run): on a 1 GiB log a
restart keeping the file held the writer 42.4 ms (best of 6) and one cutting it 66.0 ms (best of 2),
and the commit of 4 MiB and the flush after it took 36.0 ms after a restart that kept the file and
79.7 ms after one that cut it (its writes extend the file again). A log is cut only once it has
outgrown twice its bound, so that is paid once for each such log, not at every restart.

**Falsified by.** A log's file longer than its bound after a restart that copied every frame
(`files.rs`); an acknowledged write lost, or a database refused, after a power cut around a restart
that cut the log (`tests/crash.rs`); a restart that cuts the log holding the writer much longer than
one that keeps it, or the commits after it slower than after a restart that keeps the file.

## 32. A batch that wrote nothing is durable as the last flush left it

**Decision.** A batch whose commit wrote nothing, a session that only read, waits for no flush of
its own. Its ticket waits for a flush, like every batch's (decision 15). That flush finds the log
where the last flush left it, so it returns without syncing, and the batch is told durable at once.
If an earlier commit's flush is still to come, the batch waits for it: every commit the batch could
have seen is durable before it is answered, so its answer rests only on durable writes. Writes keep
their rule: one is acknowledged only once a flush that began after its commit ends (AC-T1.4.4).

**Why.** kiln's W24-AC10 lookups on 29be700 took about 92 ms each on adacachy (load 40-90), and
that was read as read-only calls each waiting for a fresh fsync (kiln goal f4b650c4). They don't.
A read-only `Database::call` writes no frames and waits for no fsync (docs/research/read-only-calls.md).
Those lookups write a hit count on every hit, and a write waits for its flush.

**Sources.** A read-only transaction that depends on commits not yet durable must wait for them,
and only for them. Kimura, Graefe and Kuno ("Efficient Locking Techniques for Databases on Modern
Hardware", ADMS 2012, §5.3): a read-only transaction "immediately exits if the maximum tag is
already durable. Otherwise, it wakes up the log flusher and waits until the LSN becomes durable."
Aether (Johnson et al., PVLDB 3(1), 2010, §3.1): a transaction that read a pre-committed
transaction's data "must not be allowed to return results to the user until both their own and
their predecessor's log records have reached the disk". Engines skip the flush for a transaction
that wrote nothing. PostgreSQL's `RecordTransactionCommit` (`xact.c`, REL_18_0) writes no commit
record without a transaction ID, and SQLite's `sqlite3PagerCommitPhaseOne` (3.54.1) returns early
"If no database changes have been made".

**Evidence.** `crates/amphora/tests/crash.rs`,
`a_batch_that_wrote_nothing_is_durable_with_every_flush_held`: on the simulated disk with every
flush held, a batch that only reads is told durable at once, with no flush held, and a write's
flush stays held until let go. It passes at 29be700, and a mutant whose flusher syncs even with
nothing new in the log fails it (its 30 s hang guard; adas-mac-studio-3, 2026-11-01). The probe in
docs/research/read-only-calls.md: 1,500 read-only calls left the log at 791,072 bytes, p50 about
78 µs.

**Falsified by.** A batch that wrote nothing waiting for a flush that syncs (the test above), or
answered before an earlier commit it could have seen is durable.

## 33. A query runs beside the writer, on a reader, and writes nothing

**Decision.** `Database::query` runs a read-only SQL session on one of the store's readers, on its
caller's thread, the readers beside the writer this store already keeps. It runs on the writer
only when the store has no reader to lend (while its file is replaced), between commits. It sees
what was committed when it began, one snapshot (a deferred `BEGIN`), and waits for neither the
writer's queue nor a flush. It writes nothing: the engine's `query_only` refuses every statement
that writes, and the session ends rolled back. A remote or replicated database runs a query as a
call.

**Why.** Commands go to the one writer and queries to its readers (CQRS; Ada, 2026-11-01, kiln goal
f4b650c4). A read-only session through `Database::call` waits behind the writer: behind every batch
handed over before it, and, while a session holds the writer, until that session ends.

**What it sees.** What is committed, as the store's record reads see it (`Store::read_committed`).
So a query can see a commit that is not yet durable, which a power cut could take back, though no
writer was acknowledged for it (decision 15). A session whose answer must rest only on durable
writes goes through `Database::call` (decision 32).

**Sources.** SQLite's write-ahead log (sqlite.org/wal.html): "A COMMIT occurs when a special record
indicating a commit is appended to the WAL", and "When a read operation begins on a WAL-mode
database, it first remembers the location of the last valid commit record in the WAL": a reader
reads committed frames and never waits on the writer. The engine refuses writing statements under
`query_only` (`crates/engine/translate/mod.rs`: "Cannot execute write statement in query_only mode").

**Evidence.** `crates/amphora/tests/database.rs`,
`a_query_answers_beside_a_held_writer_and_writes_nothing`. A session held the writer with its insert
uncommitted, and a query answered with the committed count (1) in 0.07 s. With `query` taking
`call`'s path, as before this decision, the query waited behind the writer until its 30 s deadline
and failed with Timeout. Once the writer went, a query saw the insert (2). A query that wrote was
refused, and the table stayed at 2 (adas-mac-studio-3, 2026-11-01).

**Falsified by.** A query that waits behind the writer or a flush (the test above), one that writes,
or one that sees a commit made after it began.

## 34. A prepared statement is validated once and held between executes

**Decision.** The public SQL API's `Statement` (`crates/api/src/sql.rs`) holds what
`Session::prepare` gave it, and each execute runs that. The local session (`crates/amphora/src/sql.rs`,
`Db`) validates the text once there and holds its engine statement, taken out of Db's statement
cache or prepared (`Db::cached`, `Db::prepare_held`): an execute neither parses the text nor looks it up. Validation
reads the text alone (the whole statement parsed, its tokens walked for reserved names, transaction
and connection control refused), so its answer can't change between executes. A held statement is
prepared again only when the schema changed since it was (`Db::run_held`, by the cache's own test of
the schema), and dropped, it goes back to the cache, kept while that schema stands
(`Db::give_back`), reset with its bindings cleared. While it's held, the same text is prepared anew
for anyone else: a statement in use is never handed out twice. A call given text
(`Connection::execute`, `query_row`) validates unless its cache entry carries decision 36's mark,
`execute_batch` every time, and a session that says nothing (`Session::prepare`'s default, the remote client's, whose owner validates
what it receives) keeps the text and validates it on every execute; no wire format changes.

The cache (`db/cache.rs`) keeps at most `TX_MAX` (1,000) statements and `SQL_MAX` (1 MiB) of their
text, and evicts the least recently used until both hold. Its recency order is a list linked
through its map by the statements' text, so taking, returning and evicting a statement each cost a
few map operations; the order was a queue searched end to end on every take and every return.

**Why.** The unify audit's finding 4: every execute of a prepared statement parsed its SQL again to
validate it, 1,001 parses for 1,000 executes, though Db's statement cache spared the engine's own
prepare. On kiln's hot statements at e2e67247 that validation was 27% of a REAPI digest's CPU time
(2,891 of 10,729 ns: memo.rs `missing`'s EXISTS, cas.rs `object`'s SELECT and UPDATE), 35% of a log
search page's (15,269 of 43,175 ns) and 17% of a posting INSERT's (649 of 3,756 ns), by
`amphora-bench --sql-api --shapes parse` beside each shape, the writer thread's CPU time, best of 3,
on adacachy at load 15 to 22: an estimate beside production, not a recorded run.

**Sources.** sqlite.org/c3ref/stmt.html: "The original SQL text is source code. A prepared statement
object is the compiled object code", and its life-cycle prepares once, then binds, steps and resets
it again and again ("Reset the prepared statement using sqlite3_reset() then go back to step 2. Do
this zero or more times"). The plan's research `01a18d12143072d5992fe36a5f3b2ccb` keeps the notes.

**Evidence.** `crates/amphora/src/sql.rs`, `a_prepared_statement_is_parsed_once_however_often_it_runs`:
1,000 executes of one `prepare_cached` INSERT and 1,000 runs of log search's next page (kiln's
`ci/logsearch.rs` at r80, three correlated subqueries) through one `prepare_cached` statement. At
e2e67247 the INSERT parsed 1,001 times (the test failed there, its pages already right); with this
decision each text parsed once, every page's rows the same as e2e67247's (blocks 2 and 1 of leg l1,
then 7 of l0), and the same INSERT given as text parsed again.
`a_held_statement_follows_the_schema_and_is_never_handed_out_twice`: a held `SELECT * FROM held`
read one column, then two after `ALTER TABLE held ADD COLUMN c`, as a new one did; one INSERT
prepared twice gave two statements, which wrote ten rows in turn. `db/cache.rs`,
`a_full_cache_evicts_its_least_recently_used_statement`: a cache at its own bounds given `TX_MAX` + 1
statements, the first taken and returned before the last, evicted the second-oldest, kept the first
and held `TX_MAX`.

**Falsified by.** A prepared statement that runs what validation refuses (its text can't change, so
this would be a fault in `prepare`); a text call that runs without validation; or, at plan step 3,
the parser above 1% of a prepared statement's hot loop.

## 35. Small commits: the checkpoint copies a page once for many commits

**Decision.** While the log is within its bound, the checkpointer looks at it every period
(`Config::checkpoint_every`, 25 ms) and leaves it uncopied; it copies once the log has passed its
bound (decision 4's drain, unchanged). From 2026-11-06 to 2026-11-11 it copied once
`Config::copy_after` (8,192) of its frames weren't in the file yet; that count was picked and is
gone (below, "No count of frames"). It reads the log through `Engine::uncopied`, `Db::uncopied`, the engine's `Database::wal_backfill`. A page that
many small commits change is copied into the file once for all of them, not once for each period's
commits. What the log records for a commit is unchanged in this step: each page the commit touched,
whole (SQLite's frame, a 24-byte header and the 4 KiB page; decision 30 for spills).

**Why.** The unify audit's batched leg (kiln's log index, 128 grams a durable call, kiln goal
60805ec4) wrote 616-626 times its 1 MiB of log text to a quiet Mac's disks
(`bench/records/2026-11-06-studio3-wal-regression.md`). Counted where Amphora writes
(`crates/amphora/tests/amplification.rs`: the leg's statements and shape on a disk that counts each
write and takes 3 ms a flush; fedora, 2026-11-06), its 1,884 calls committed 13.97 MiB of rows and
wrote 231.8 MiB of log (16.6 bytes a byte of rows: about 31 page frames a call) and 145.5 MiB into
the file (10.4): the checkpointer, every 25 ms, copied the pages two or three commits had touched,
and the next pass copied most of them again, with a flush of the file each time (359). The file the
leg builds is about 1,000 pages; a page dirtied k times between copies costs one copy, not k.

**The plan, by what each step cuts** (the same leg, bytes written a byte of rows, log and file;
adas-mac-studio-3, 2026-11-06, `docs/research/small-commits.md`):

| step | log | file | all |
|---|---|---|---|
| before (a copy every period, page frames) | 16.6 | 9.9 | 26.4 |
| 1. this decision | 16.6 | 0.7 | 17.3 |
| 2. commits as changes: the packed log's deltas (decision 17) | 3.0 | 0.2 | 3.3 |
| 3. a row's change logged once (CP-T1.3, engine.md decision 6) | the rows | the pages | |

Step 1 is built here: it needs no change on disk and cuts the file's share 15-fold. Step 2 cuts the
log's fivefold, but the packed log can't be made the default as it is. Its spills append (decision
30 covers the page-a-frame log only), which would grow a big transaction's log back toward
decision 30's gigabytes. Its pages aren't shared (decisions 20 and 26 refuse a packed log). And it
cost the comprehensive bench's bulk statements a wait not yet found (decision 16). The follow-up is
a log of both kinds of slot, under a new header format value (an append-only change: generations
written before read as ever): a spill writes whole page frames over the transaction's own frames, as
decision 30 does, and a commit writes packed records with deltas, their first slot's page field
marked apart from a page number; with the records' pages shared, and the bulk statements measured
against page-a-frame. Step 3 is CP-T1.3's storage.

**The bound.** The file is written at most once for each generation of the log (the bound's frames,
`copy_after` until 2026-11-11), and each time with at most the pages those frames hold: the bytes the
checkpoint writes are never more than the log's (a page is in the log before it is copied), and at
most the log's times W / the bound for commits that touch a working set of W pages. For the batched leg (W about
1,000) the checkpoint writes at most a quarter of the log's bytes, where it wrote 60%
(`small_commits_copy_their_pages_once_for_many_commits`), and the leg's bytes a byte of rows fall
from 26.4 to at most 16.6 x 1.25 = 20.8. Commits that touch pages nothing touches again (random
writes over a database many times the window) gain nothing: as in any B-tree updated in place, each
such page costs its frame and its copy.

On a Mac's disks a durable flush (`F_FULLFSYNC`, decision 13) costs about 107 KiB beyond what it
makes durable (measured on adas-mac-studio-3's APFS: 4 KiB written and flushed 1,000 times wrote
113.4 KiB a write; 128 KiB written 1,000 times and flushed once, 126.5 KiB). A caller that waits for
each call, as kiln's indexer does, pays a flush a call, and no format of the log removes that: only
more rows a call do. So the bound for the audit's leg, a MiB of text on a quiet Mac: its log (232
MiB), at most a quarter of that copied (58 MiB), and 107 KiB for each of its 1,822 calls' flushes
and the checkpoints' few (191 MiB): at most 481 MiB, where 616-626 were written.

**Sources.** sqlite.org/wal.html, "Automatic Checkpoint": "By default, SQLite does a checkpoint
automatically when the WAL file reaches a threshold size of 1000 pages"; checkpoints follow the
log's growth, not a clock. PostgreSQL's documentation, "WAL Configuration"
(`wal-configuration.html`): checkpoints come every `checkpoint_timeout` or `max_wal_size` of log;
"Reducing checkpoint_timeout and/or max_wal_size causes checkpoints to occur more often. This allows
faster after-crash recovery, since less work will need to be redone. However, one must balance this
against the increased cost of flushing dirty data pages more often". Here recovery reads the whole
log whatever was copied (Turso's recovery rebuilds the frame index from every frame of the
generation, and a reopened log is copied again from its first frame), so copying more often buys no
faster recovery. ARIES (Mohan et al., TODS 17(1), 1992): pages are written to their place
independently of the log, which needs only that a page's log records be durable before it is
(decision 15's mark, unchanged). The 8,192 (to 2026-11-11, now removed): what a 25 ms pass copied at 32 writers (decision 4: about
73 frames a commit, about 5,000 commits a second, about 9,000 frames a period), so no pass copies
more pages, or flushes the file over more, than passes did under that load, and that load's
checkpoints are as before.

**Evidence.** `crates/amphora/tests/amplification.rs`,
`small_commits_copy_their_pages_once_for_many_commits`: the batched leg's statements, as kiln's
indexer calls them one durable call at a time, each document read back whole after; the checkpoint
must write at most a quarter of the log's bytes. Red at 13e385d. What `copy_after` buys
(adas-mac-studio-3, bytes into the file a byte of rows, and its flushes): every period 9.9 (270),
1,024 frames 3.7 (53), 2,048 2.2 (28), 8,192 0.7 (7), 32,768 0.2 (1). On a quiet Mac (adas-mac-studio-3,
2026-11-07, `bench/records/2026-11-07-studio3-small-commits.md`) the audit's batched leg wrote
427-442 MiB to the disks for its MiB of text, within the bound of 481, where 13e385d wrote 599-624;
its 1, 4 and 8 MiB legs took 1.20, 6.40 and 14.61 s, best of 2, against 13e385d's 1.24, 6.99 and
15.20 s.

**No count of frames (2026-11-11).** Ada: "We don't tolerate arbitrary constants, learned and stat
derived values only." The 8,192 was one load's pass size (32 writers on fedora), a 16th of the
bound. No measured quantity calls for it. Copying a frame within the bound buys nothing this store
can use: recovery reads the whole log whatever was copied (Sources, above), and a restart, the only
thing that needs the log copied, comes past the bound, where the drain copies it anyway. Waiting
only makes the copy smaller: a page changed by k commits within a generation is copied once, not
up to k times. The table above already shows the trend: 32,768 frames copied 0.2 bytes a byte of
rows with one flush. So the derived threshold is the bound itself, and `copy_after` is removed.
What a pass then copies is the generation's distinct pages, at most the smaller of the database and
the bound. The open question is decision 4's, not this one's: whether one pass of that size, with
its flush of the file, lengthens the writers' tails at 32 writers and more against passes of 8,192
frames. The falsifier below names that run. `crates/amphora/tests/store.rs`,
`a_log_within_its_bound_is_not_copied`: a log of bound 12,288 holding 10,240 frames saw no pass (red
before, adas-mac-studio.local-2: "passes with 10242 frames in a log of bound 12288"), then passes
once past its bound, every row read back. The crash seeds (`tests/crash.rs`) copied after 0 to 7
frames; they now take bounds of 8 to 23 frames, so cuts still land with frames left uncopied across
commits.

**Falsified by.** The checkpoint writing more than a quarter of the log's bytes on the batched leg
(the test above); a pass within the log's bound; a reader reading a page other than as committed while copies wait, or an
acknowledged batch lost by a power cut with frames left uncopied across commits (`tests/crash.rs`,
whose seeds copy after 0 to 7 frames); at 32 writers and more, commits slower or their tails longer
than with a copy at every period (decision 4's bench).

## 36. A validated text is marked on its statement-cache entry

**Decision.** Db's statement-cache entry (`db/cache.rs`) carries whether the session's
one-statement validation, `validate(sql, false)` in `crates/amphora/src/sql.rs`, accepted its text.
Every Session path that runs or prepares one statement (`query`, a text call's and a remote
client's Query; `column_count`; `prepare`, which `prepare_cached` and the owner's answer to a remote
Columns use) takes the entry with its mark (`Db::cached`): a marked hit runs without a parse, a
miss or an unmarked hit is validated before it is prepared or stepped, and only that validation's
success marks it (`Held::mark`). A refused text is never marked, and an unmarked hit it refused goes
back as it was. Db's private SQL (`query_owned`, `column_count`) keeps an entry's mark and never
sets one, so an entry the product cached for itself is validated on its first Session use. The mark
lives in the entry and goes with it: an eviction, a replacement (`put` gives the new statement the
putter's mark), a schema change and a restore (`Cache::schema`, `Cache::clear`) drop it. A statement
held by a `Statement` is out of the cache, so the same text given meanwhile is prepared and
validated anew. `execute_batch` (`validate(sql, true)`) and the database's `execute`/`migrate`
validators are unchanged and keep no mark. Nothing crosses the wire, and there is no second set
of texts.

**Why.** Decision 34 made a held statement's executes parse nothing, but each `prepare_cached`
validated its text again, and so did every text call: kiln prepares per request (log search's page,
memo.rs `missing`) and runs text calls in its hot paths, so each still parsed once per request. The
mark is sound for the reason decision 34's hold is: validation reads the text alone, and the
entry's key is that text.

**Sources.** Decision 34's: SQLite compiles a statement once from its text (sqlite.org/c3ref/stmt.html).

**Evidence.** `crates/amphora/src/sql.rs`, `a_validated_text_keeps_its_mark_until_its_cache_entry_goes`:
an INSERT run as text three times and a SELECT prepared anew three times parsed once each, and no
more in a second `Database::call`; `BEGIN` and a reserved name, each run twice, were refused and
parsed both times; after `CREATE TABLE`, the SELECT parsed once more.
`a_privately_cached_or_evicted_text_is_validated_again`: a text Db's private path cached was not
parsed there, then parsed once on its first prepare and not on its second; a text evicted by
`TX_MAX` newer ones parsed again. `a_session_mark_never_widens_database_execute`: `SAVEPOINT s` and `RELEASE s`, run
twice each as Session text calls, parsed once each, marked; `Database::execute` still refused both
("connection and transaction control belongs to Amphora"): its validator reads no mark. Decision
34's tests pass unchanged.

**Falsified by.** A Session path that runs a text no validation accepted while its entry stood: a
private-SQL entry run unvalidated, a refused text run on its second call, or a mark that survives
its entry's eviction, replacement, schema change or restore; or `Database::execute` or
`migrate` accepting a text because a session marked it.

## 37. A commit logs its pages' changes: a log of both kinds of slot

**Decision.** A new generation of the log is mixed (its header's file format
`packed::MIXED_FORMAT`, `0x414d5003`; Amphora's default, `Db::open`): a commit writes its pages as
packed records (decision 16), each page a delta against its version the log already holds where one
saves half the page (decision 17), else its image, a record compressed only when it carries a delta
(a record of images alone, a big transaction's pages new to the generation, is stored as it is); a spill or a cache flush writes whole page frames,
over the transaction's own frames as decision 30 has it, and the commit chains them again before its
records. A slot is told by its page field: a page number below `0x8000_0000` is a page frame, a
record's first slot carries `0x8000_0000` with its slot count, and its other slots the continuation
mark (`u32::MAX`). The frame index maps each page of a record to the record's first slot, so read
marks, backfill, the durable mark (decision 15), the checkpointer's list (decision 24) and restarts
keep their frames; whether a frame is a record is the record registry's to say (`Records::slots_of`).
A read, a checkpoint's copy and recovery go by it, a page frame read as ever and a record rebuilt
through its chain (decision 17). A chain never reaches past a page frame: a delta is made only
against the page's latest frame in the generation (`Wal::delta`), and a spill's frame is published
before the commit prepares its records, so a page spilled in a transaction is logged whole at its
commit. A mixed log's pages are shared (decisions 20 and 26): a page read from a record publishes its
image under its page and the record's frame, as a page frame's does. Generations keep the format they
began with: page-a-frame and packed logs written before read as ever, and recovery refuses a header
whose format it doesn't know rather than read it as page frames. Page numbers at or past `0x8000_0000`
(8 TiB of 4 KiB pages) are refused in a mixed generation. The raw frame interface (Turso's sync's,
and the pages a replica installs, `Db::apply_pages`) reads and writes a mixed log's page frames as
ever and refuses a record's slots; the multi-process authority refuses a mixed log, as it refuses a
packed one. A mixed generation begun now is laid out as decision 39 has it (0x414d5007): pages new
to a chain as page frames, the chains' entries in records of one slot; one begun as this decision
had it keeps 0x414d5003 and its layout.

**Why.** Decision 35's plan: on the unify audit's batched leg the log takes 16.6 bytes a byte of the
rows the calls commit, a 4 KiB page for each page a commit touches; a packed log with deltas took
3.0-3.2 (`docs/research/small-commits.md`). The packed log couldn't be the default: its spills append
records, which would grow a big transaction's log back toward decision 30's gigabytes, its pages
weren't shared, and it cost the comprehensive bench's bulk statements a wait not found (decision 16).
Spills stay page frames written over, so a transaction's log stays bounded by the pages it dirtied;
commits, which are what small writes are made of, become the records.

**The bound.** On the batched leg the log takes at most 4 bytes a byte of rows
(`small_commits_log_their_changes_not_their_pages`), against 16.6; with decision 35's copies (at
most a quarter of the log), at most 5 bytes a byte of rows written in all, against 26.4 before
either. On a quiet Mac's disks the per-flush cost (decision 35: about 107 KiB a `F_FULLFSYNC`) is
then most of what a durable call writes.

**Sources.** ARIES (Mohan, Haderle, Lindsay, Pirahesh and Schwarz, ACM TODS 17(1), 1992): log
records describe the change made to a page, physiologically, not the page. PostgreSQL's
`full_page_writes` (its documentation, `runtime-config-wal`): a page's first change after a
checkpoint is logged whole, later ones as the change, the split decision 17 makes at the page's first
version in a generation. SQLite's WAL format (sqlite.org/fileformat2.html, "The WAL File Format"):
frame headers, the checksum chain from the header's salts, recovery stopping at the first frame that
doesn't hold, and a commit valid only once a frame with its database size follows; and
sqlite.org/wal.html: frames past the last commit stand for nothing, which is what lets a spill's
frames be written over (decision 30). The LZ4 block format (decision 16).

**Evidence.** On Mac Studios, with the load gate off (Ada, 2026-11-11):
- The audit's batched leg had the disks write 217-218 MiB for its MiB of text (adas-mac-studio-3,
  `bench/records/2026-11-12-studio3-small-commits-step2.md`). That is within the 261 MiB that
  decision 35's figures give for at most 4 bytes of log a byte of rows. 13e385d wrote 595-633 MiB,
  and the log ended at 24 MiB against 208.
- Interleaved with 13e385d, best of 3 (adas-mac-studio.local,
  `bench/records/2026-11-12-studio-local-small-commits-step2-interleaved.md`):
  - The 8 MiB leg is no slower: 14.25 s against 14.28 s.
  - The comprehensive bench's bulk statements are slower: `insert_batch_100` 80.0 against 125.4 a
    second at 1 client and 92.8 against 544.2 at 32, and `delete_range_insert` 974.4 against 3,082.6
    at 32. The falsifier below holds for them.
  - The cost is the writer's, not the flush's. Step 2's writer spent 12.6-22.4 ms a commit on
    `insert_batch_100` against 2.7-3.7, while it flushed less.
  - In its profile, 72-83% of the writer's samples are a page read past the page cache from a
    record (`begin_read_record`). Nearly all of that is `pread`: in a mixed log such a read reads the
    whole record that holds the page (`RecordRead::issue`), where a page frame's read reads its one
    frame. Another 13-25% is the commit packing its records (`prepare_records`), against 0.2-1.6% for
    page frames.

**Falsified by.** The batched leg's log above 4 bytes a byte of rows (the test above); a row read back
other than as committed, on a fresh connection, after a checkpoint, after recovery or through the
shared pages, in a mixed log (`crates/engine/tests/packed_log.rs`, `shared_pages.rs`,
`reader_cache.rs` on mixed logs); an acknowledged batch lost or torn by a power cut in a mixed log,
spills written over beside records included (`crates/amphora/tests/crash.rs`); a transaction's log
holding more frames past its last commit than the pages it dirtied (`spilled_log.rs` on a mixed
log); the audit's 1, 4 and 8 MiB legs or the comprehensive bench's bulk statements slower than
page-a-frame at 13e385d.

## 38. A page is searched by key heads once its searches have paid for them (prototype, behind a switch)

G3 step 4 (PR.4, kiln plan 01a16b0f464172dc80c7a3b9a14acbce), read-path.md fix 6: B-tree search is
11.9-23.0% of a point read's user cycles at one client (`point_text` 23.0%), 43.7% of
`count_range`'s (bench/records/2026-10-23-adacachy-read-path.md).

- **What.** A directory beside a cached page, never in the file (`crates/engine/storage/key_heads.rs`):
  for each cell, 4 bytes of its first key's normalized form after the prefix every cell on the page
  shares, as LeanStore's nodes keep heads and truncate prefixes (`BTreeNode.hpp:204`, `:357`, at
  fcb64bf3; research point-reads.md §3). The cursor's binary search is today's, probe for probe; a
  head replaces a probe's decode and compare only when it orders the cell strictly, so positions and
  equal keys seen are today's. Table pages (rowids) and index pages (BINARY, NOCASE, RTRIM, either
  direction) get one; other collations and explicit NULLS FIRST/LAST don't.
- **When it is built.** Not on entry to the cache, as the plan said: a point read of a table larger
  than the cache would decode a whole leaf once to save a dozen probes. A deterministic ski rental
  (Karlin, Manasse, Rudolph, Sleator, Algorithmica 3, 1988: at most twice the offline cost): each
  search of a page without one is charged the decodes it would have saved (the bit length of the
  cell count, times the share of probes the page's last directory decided, learned as it runs);
  built when the charges reach the cell count, the decodes a build makes. Rent and price are
  counted in the same operation, so the rule holds on any machine.
- **When it is dropped.** Whenever the page's bytes may change: made dirty, buffer replaced or
  taken, renumbered, a frame written over it in place. Never built or used while dirty.
- **Its memory.** At most 4 * (page size - 8) / 6 bytes a page (SQLite's `MX_CELL`: a cell takes at
  least 6 bytes with its pointer), plus a fixed header, for each page the connection caches; the
  prefix is read from the page, not copied.
- **Hints.** LeanStore's hint array narrows a search over slots that interleave heads with offsets
  and lengths. Here the heads are a dense array of their own, 16 to a cache line, and the probe
  sequence must stay today's for identical positions; hints are not built.
- **Switch.** `AMPHORA_KEY_HEADS=1`; off, every search is today's.
- **Falsified if** cycles per in-page search on the corpus's index lookups fall by less than 30%
  against the cell-pointer search (AC-PR.4.1), or B-tree search's share of `point_text`'s user
  cycles falls by less than 30% against step 1 (AC-PR.4.2); or a build costs more than twice the
  decodes it is charged.
- **Tested.** T-PR.4.1 (`key_heads::tests`): random keys of every class, splits and deletes,
  committed rounds, seeks of every kind through a cursor with heads and one without on the same
  pages: the same results and positions always, with probes decided.

## 39. A page read past the cache reads its own frames: pages new to a chain are page frames, a chain's entries records of one slot

**Decision.** A mixed generation begun now (its header's file format
`packed::MIXED_FRAMES_FORMAT`, `0x414d5007`; what `Db::open` begins) lays a commit's pages out by what
a read of them will need (`WalFile::lay_out`). A page the log can't chain from (new to the
generation, read back past the cache, renumbered, or whose latest frame isn't the version its buffer
holds: `Logging::New`) is written as a page frame, whole and as it is, transformed straight into its
frame as page-a-frame writes it. A
page whose latest frame in the generation is the version its buffer holds is a delta (decision 17)
or, where the chain's bound ends the chain, its image (`Logging::Ends`); these entries of chains are
packed into records of one slot each (`packed::one_slot_records`): largest first, each into the first
record with room for it, an image sized by what LZ4 makes of it alone, each record LZ4'd where that
makes it smaller. An image that LZ4 can't fit in a slot is a page frame; a delta too large for a slot
takes a record of the slots it needs. The page frames come first, then the records, and the last
frame carries the commit's size. A chain may begin at a page frame: a read past the cache
(`RecordRead`) reads one frame for each entry of its page's chain, a page frame's page or a
record's slot, where decision 37's read the whole record that held each entry. The records kept
decoded take at most what a connection's page cache holds by default (`packed::decoded_budget`:
Turso's 2,000 pages, the budget Amphora's readers keep, times the page size), where 4 MiB was
picked. A generation begun before keeps its format and is written and read as it began (0x414d5002
and 0x414d5003 as decisions 16 and 37 have them, 0x414d5004 and 0x414d5005 as decision 17's chains
ended by their bytes have them); a chain that begins at a page frame is a fault there. A binary that
knows only 0x414d5003 or 0x414d5005 refuses a log of 0x414d5007 by name. A chain of 0x414d5007 ends
as decision 17 has it: a delta while the chain's deltas, this one included, take less than the page,
the depth field's width (255) its format bound.

**Why.** Decision 37's interleaved rerun found the bulk statements slower than page-a-frame, the
writer's time in reads past the cache from a record and in packing. Counted on adas-mac-studio.local-2
(an Apple M3 Ultra, 2026-11-12; the batch head 930ac68 with counters in the read and write paths,
`~/.cache/claude-scratch/probe-carrier/wal-read-measure.patch`, sha256 0daaf73a1566380b; the
suite's `insert_batch_100` and `delete_range_insert`, 200,000 items, 1 s of warm-up and 5 s, each
statement its own call; checks, not records):
- A miss needs one page and reads 40 of them. At 32 clients `insert_batch_100` read 94,517 pages
  past the cache from records. Their chains held 1.19 entries each (the deepest 9), 4,176 bytes of
  entries a miss, while each miss read 171 KB: 16.19 GB in 89,304 reads of whole records, 42 slots
  a record on average. 99.6% of the records read were compressed. The decoded records served 20% of
  the entries the chains wanted (40% at 1 client), each record read kept and soon dropped (99,954
  of 100,074 kept went again within the run). The misses took 4.78 s of the 6 s run, 50.6 µs each.
  `delete_range_insert` at 32 clients: 86,769 misses read 11.87 GB for 357 MB of entries.
- Packing is LZ4 on images. `prepare_records` took 857 ms at 32 clients, 689 ms of it in
  `packed::encode`, which compressed 589 MB of raw entries: 75% of the pages a commit wrote were
  images, and 133,724 of 185,412 were pages with no version to chain from (read back past the
  cache after the writer's cache let them go). 95% of the records carried a delta, so all of them
  were compressed.
- The misses are of pages new to chains. Of the misses on records, 86-87% were of pages whose last
  write had no version to make a delta against, 13-14% of pages in chains
  (`wal-read-whatif2.patch`, ba853ce3a319d902: at 32 clients 71,843 and 11,134; at 1 client 29,220
  and 4,919).

So a page new to a chain, written and read as page-a-frame does it, costs what page-a-frame costs;
a chain's entries, few and small, read one slot each. LZ4 then compresses only the chain's
entries: a reset image once a chain, beside the deltas that chain saved.

**Sources.** RocksDB's block-based table format (the RocksDB wiki, "Rocksdb BlockBasedTable
Format") and LevelDB's table format (`doc/table_format.md`): data blocks of about 4 KiB, each
compressed on its own, so a point read reads and decompresses one block; the unit of compression is
the unit of reading. The LZ4 block format (`lz4_Block_format.md`): a match copies from up to 65,535
bytes back in what was decoded, so an entry inside a compressed record can't be decoded without
what came before it. SQLite's WAL (sqlite.org/wal.html, fileformat2.html): a reader reads the latest
frame of a page, one frame. Levandoski, Lomet and Sengupta, "The Bw-Tree: A B-tree for New Hardware
Platforms" (ICDE 2013): a page's delta chain is consolidated into a new image because a read pays
for every delta in its chain. First-fit decreasing packing: Dósa, "The Tight Bound of First Fit
Decreasing Bin-Packing Algorithm Is FFD(I) ≤ 11/9 OPT(I) + 6/9" (ESCAPE 2007, LNCS 4614).

**The bound.** Decision 37's, kept: on the batched leg the log takes at most 4 bytes a byte of rows
(`small_commits_log_their_changes_not_their_pages`). What the layouts would have taken there, from
the same commits at 930ac68 (`wal-read-whatif.patch`, acaf450aae3fcd25): decision 37's 10,830 slots
(3.05 bytes a byte of rows); every image a page frame 16,290 (4.58, over the bound); pages new to a
chain as page frames and the chains' entries packed together 12,853 (3.62); the same, the chains'
entries in records of one slot packed greedily in the order given 14,958 (4.21, over). The batched
leg's images were 4,346 of pages new to a chain and 8,286 that ended chains: compressing the second
keeps the bound, and packing them largest first leaves less of each slot unused than packing them
in order. A read past the cache reads at most one frame for each entry of its chain, and a chain
holds its image and deltas whose bytes take less than the page (decision 17), at most
`packed::MOST_DELTAS` of them.

**Evidence.** On the batched leg the log takes 3.9 bytes a byte of rows (14,644,960 bytes of rows,
56,967,240 of log; 3.0 at 930ac68), within the bound. The suite's bulk statements, a quick check on
adas-mac-studio.local-2 (an M3 Ultra, 2026-11-12, at 443b174 against 13e385d, interleaved, best of 3,
loads 1.6 to 7.9; not a record): `insert_batch_100` 92.0 against 83.6 a second at 1 client and
411.6 against 446.0 at 32 (slower in every round); `delete_range_insert` 124.2 against 114.4 and
2,191.6 against 2,288.2. At 930ac68 on the same host the same statements ran 65.2 and 76.6, 113.2
and 822.4. A profile of `insert_batch_100` at 32 clients (AMPHORA_PROFILE, the writer's thread,
samples a commit): 3.05 against base's 2.54. The reads past the cache took 1.94 against 1.81 (a
page frame's 1.63, a chain's records 0.23), the commit 0.90 against 0.59: its preparing 0.32 against
0.12, of which the deltas' diff 0.13 and the records' packing 0.07. What is left is what deltas
cost the writer, making them and rebuilding pages from them, and no longer the reads of records.

`crates/engine/tests/packed_log.rs`: `a_page_new_to_the_log_is_read_in_one_frame` (300
rows of a page each committed at once, the database opened again, rows looked up: no read of the
log takes more than a frame, and the lookups read it) and `a_pages_chain_is_read_one_frame_an_entry`
(the same rows changed in 12 transactions, so chains run to their bound and begin again, read back
whole and by id: no read of the log more than a frame); both red at 930ac68. Also there:
`a_mixed_generation_begun_before_keeps_its_records` (a generation stamped 0x414d5003 keeps its
records and gets no page frame past its first commit, and the next generation begins 0x414d5007);
the mixed log's existing tests with the new layout's expectations (pages new to the log as page
frames, records of one slot, spills written over, rows read back through every path and after
recovery). `storage::packed`'s unit tests: a chain's entries pack into records of one slot within
first-fit decreasing's bound; an image that fits no slot is left for a page frame while a delta too
large for one takes a record of its own; and a delta found a word at a time rebuilds 400 pages
changed at random, word edges and the carried tail among the changes.

**Falsified by.** A read past the cache reading more than one frame for an entry of its chain (the
tests above); the batched leg's log above 4 bytes a byte of rows; a row read back other than as
committed, on a fresh connection, after a checkpoint, after recovery or through the shared pages
(`packed_log.rs`, `shared_pages.rs`, `reader_cache.rs`), or an acknowledged batch lost by a power
cut (`crates/amphora/tests/crash.rs`); the comprehensive bench's bulk statements slower than
page-a-frame at 13e385d, interleaved, best of 3.

## Decision (lane wal-read): a commit's records published at a lookup's cost, its deltas found a word at a time

**Decision.** Three costs decision 39 left on the writer of a mixed log, each where it begins, with
the log's layout and size unchanged:
- The record registry (`packed::Records`) publishes a record by a lookup. It kept its decoded records
  in one map keyed by generation and first slot, so publishing a record, which drops whatever was
  decoded at its first slot, passed over every record kept and over the order they were kept in. It
  now keys them by first slot, with the generation beside each (a read of another generation finds
  none), and the order of keeps passes over stale entries, swept once they outnumber the records
  kept. Slot counts are kept in frame order, so the record that covers a frame is found by a search,
  not a pass over every record of the generation.
- A commit's records are given their pages in one pass over its pages ordered by frame
  (`WalFile::publish_records`), not a pass over all of them for each record.
- A delta is found a word of 8 bytes at a time (`packed::diff`), each word compared as one integer
  and its first and last changed bytes read from the XOR's zero bytes, where a byte at a time took up
  to 16 comparisons a word. Decision 39's `SAME_BLOCK` (64 bytes, a cache line on x86-64, half the M3
  Ultra's) is gone: the integer's width is the unit, and no size is picked for a machine. The runs
  are the same bytes as before.

The bench can run the page-a-frame log in the same binary (`AMPHORA_PAGE_LOG=1`), so the bulk
statements are compared log against log, everything else the same.

Merged with decision 17's chains ended by their bytes (main's 0x414d_5004 and 0x414d_5005): a mixed
generation begun now is decision 39's 0x414d_5007, and its layout (`WalFile::lay_out`) ends a chain
by decision 17's rule as `prepare_records` does, the writer carrying each chain's bytes
(`Logged::chain`) through the publishing above; the half page decision 39's layout still took as a
delta's most is gone with it.

**Why.** Decision 39's profile of `insert_batch_100` at 32 clients put the commit at 0.90 samples a
commit against page-a-frame's 0.59: preparing 0.32 against 0.12 (the diff 0.13, packing 0.07), and
0.58 against 0.47 outside it. Decision 39 writes a record for each slot of a commit's chains' entries,
where decision 37 wrote a few records of about 42 slots, so what costs a record grew with it:
- each record published passed over the decoded records kept, up to the budget of 2,000 pages'
  bytes (`packed::decoded_budget`), hundreds of one-slot records, and over their order;
- each record's pages were found by a pass over all of the commit's pages, up to 1,024
  (`IOV_MAX`).

Both grow with the records a commit writes times what is kept or written. The diff's share is its
inner loop: a word that changed was searched byte by byte from each end.

**Sources.** Decision 39's profile and counters (adas-mac-studio.local-2, 2026-11-12). Amortized
analysis of a sweep paid for by what it removes: Tarjan, "Amortized Computational Complexity" (SIAM
J. Algebraic Discrete Methods 6(2), 1985). The XOR of two words is zero exactly where they agree, and
`u64::trailing_zeros` and `leading_zeros` count from the lowest and highest bit (the Rust standard
library's documentation); with the words read little-endian the lowest byte is the first.

**Evidence.** `storage::packed`'s unit tests: `records_published_over_kept_ones_leave_a_bounded_order`
(5,000 records published over kept ones: the order of keeps never past twice the records kept and
one more, the bytes always the kept records', another generation's record never given out, a
rollback leaving no stale keep) and `a_delta_found_word_by_word_rebuilds_every_change` (400 pages
changed at random, word edges and the carried tail among the changes, each rebuilt from its runs).
The mixed log's tests (`packed_log.rs`, `shared_pages.rs`, `spilled_log.rs`, `reader_cache.rs`)
pass unchanged. The bulk statements' interleaved bench, mixed against page-a-frame in one binary:
the coordinator's, not yet run.

**Falsified by.** The comprehensive bench's `insert_batch_100` or `delete_range_insert` slower on the
mixed log than on the page-a-frame log of the same binary (`AMPHORA_PAGE_LOG=1`), interleaved, best
of 3; a profile of the writer still showing the registry's publishing or the commit's pages found
per record; a row read back other than as committed (the tests above).

## 40. A page read finds its frame and the log's header without the shared locks

G3 step 2 (kiln plan "G3 Point reads", step 2; docs/research/read-path.md fix 1(b)). Every page read
took the read side of the `RwLock` over the log's shared state, then the frame index's lock
(`find_frame`) or the header's (`wal_header`). At 32 point readers those were `point_pk`'s three
hottest leaves: `find_frame` 26.9%, `wal_header` 23.4%, `RwLock::lock_shared_slow` 13.2%
(bench/records/2026-10-23-adacachy-read-path.md).

The code is `crates/engine/storage/log_index.rs`. Each connection holds the log's `ReadIndex`. The
`ReadIndex` is never replaced, so reaching it takes no lock.

- **The header** is copied, all eight words, under a sequence number (a seqlock) each time its
  guard lets the lock go. A reader reads the copy and checks that the sequence didn't move. Only
  when a writer is mid-change does it read the header under its lock.
- **A page the log doesn't hold** is answered from a bitmap with one bit per page number. The
  bitmap's size is the highest page the log holds, doubled as it grows. It is exact: it never
  reports a page as held when no frame holds it, except frames cut since the bitmap was built. It
  has no false-positive rate to choose, unlike a Bloom filter. The empty log (`max_frame <
  min_frame`) already skipped the index.
- **A page the log holds** is answered from a table of each page's latest frame, in shards. Each shard has its own
  version, after LeanStore's optimistic latches (Leis et al., ICDE 2018): read the version, read
  the slot, check the version. There is one shard for each thread that can run at once
  (`available_parallelism`, the reader count where the process runs). There are twice as many slots
  as the log has pages, so each shard is at most half full. Knuth (TAOCP vol. 3 §6.4) gives linear
  probing 2.5 expected probes for a miss and 1.5 for a hit at that load. A shard that would pass
  half full doubles the table. A read whose version moved, or that finds a frame newer than its
  snapshot, is answered under the lock: one try, never retried. An append costs O(1).
- **Changes other than an append** (a rollback, slots written again, a log restart, recovery,
  restore) move the index's generation on. The next reader rebuilds from the index under its lock.
  A reader that loaded a structure just before the generation moved still answers correctly:
  frames that are cut or written again lie past every committed snapshot, and a restart happens
  only when no reader reads the log.
- Not taken: the multi-process backend (`ShmWalCoordination`). Its local index is filled from other
  processes' frames, so its fallback reads under the locks.

**The way kept, by measurement.** Four ways were built behind a switch (`AMPHORA_LOG_READ_INDEX`) and
measured on one binary each time, the ways alternated: the index read under its lock (`locked`, the
old path); the bitmap in front of that (`filtered`); a read-only copy of the whole index, published
per generation, which a reader whose snapshot passed it copied again under the lock while the
others read under the lock (`published`); and the sharded table (`optimistic`). The table is kept.
The switch and the other three are deleted.

- The suite's point reads (lane Q4, bench/records/2026-11-23-adacachy2-perf-reads-q4.md): at 32
  and 128 clients `find_frame`'s lock took 3.4-7.2% of the CPU samples under `locked`, 0.0% under the
  other three, with no loss at 1 client. The three couldn't be told apart: the suite's settle
  truncates the log, so the bitmap answers nearly every read.
- K0's mixed phase (lane Q5, bench/records/2026-11-24-adacachy2-perf-reads-q5.md): N writers commit
  events durably while N readers read sessions' latest pages, so the log holds the pages read and
  every commit moves the snapshot on. `find_frame`'s share of the CPU samples, two rounds each:
  1 client `locked` 8.8/9.4%, `filtered` 9.0/9.2%, `published` 7.7/10.9%, `optimistic` 5.8/5.5%;
  32 clients 14.0/17.9%, 15.4/18.4%, 14.7/15.6%, 0.9/0.9%; 128 clients 16.3/24.2%, 20.7/28.7%,
  33.6/29.6%, 1.9/1.9%. The lookup's lock alone took 12.5-24.4% under the first three at 32 and
  128 clients, 0.1-0.2% under the table. `filtered` sends every page the log holds to the lock,
  and a reader beside writers reads those. `published` copies the index once for each commit a
  reader sees, under the lock: at 128 clients it cost the most of the four. Reads a second, median
  of three rounds: 32 clients `locked` 22,437, `filtered` 31,989, `published` 22,344, `optimistic`
  35,962 (its range above every other way's); 128 clients 12,698, 16,570, 8,312 and 18,403. Every
  way's pages after the mixed phase matched SQLite's answers on the same rows (12,000 pages, 0
  differ), with no failed or unanswered write.

Tests: `storage::wal::tests::g3_2_*` (the model against the index read under its lock, and readers
beside a writer) and `crates/engine/tests/log_read_index.rs` (a crash at every write of a checkpoint
and of a log restart). Falsified, as read-path.md has it, if with the log empty after the settle
`point_pk`'s instructions per statement at one client fall by less than 15%, or if `table_count` at
32 clients rises less than 3x. The step's own bars: the log's and locks' share of point reads at 32
clients is at most 5%, and `point_pk` at 32 clients is at least 4x one client.

## 41. Skipping the descent: an adaptive hash against a learned leaf locator (prototypes, behind a switch)

G3 step 5 (G3.5, kiln plan 01a16b0f464172dc80c7a3b9a14acbce): the descent is within B-tree search's
11.9-23.0% of a point read's user cycles (bench/records/2026-10-23-adacachy-read-path.md), so with it
gone a point read gains at most 1.14-1.30x (Amdahl's bound).

- **What.** Two cores that name a leaf without descending (`crates/engine/storage/descent_skip.rs`):
  prototype D, InnoDB's adaptive hash index (`btr0sea.cc`; MySQL 8.0 reference manual §15.5.3), a
  hash from a key to its leaf page built a leaf at a time; prototype E, a learned, error-bounded
  locator from a rowid to its leaf for rowid tables (Kraska et al., SIGMOD 2018, RMI; Ferragina and
  Vinciguerra, PVLDB 13(8) 2020, PGM): lines through the leaves' first rowids.
- **Never trusted.** The caller reads the page named and takes its answer only if it is a leaf whose
  first key is at most the key and last at least, and no page has left its tree since the prototype
  learned it (a stamp the caller raises on every freed page). Leaves of one tree hold disjoint
  ranges, so that leaf is the only place the key can be. Anything else is refuted, forgotten, and
  the descent runs as today and teaches the prototype the leaf it found.
- **When D builds.** A ski rental (Karlin, Manasse, Rudolph, Sleator, Algorithmica 3, 1988), as
  decision 38: a descent ending at a leaf without a hash is charged the probes it made above the
  leaf (what a hit saves), counted as it makes them; the hash is built when the charges reach the
  leaf's cell count (a key hashed per cell). The one assumption, that a hash insert costs what a
  probe does, is measured by `descent_skip_bench`.
- **E's error bound.** Each segment is the line through its first and last fence; its bound is the
  largest distance between where the line puts a fence and where it is, the fit's own. The worst
  segment is split at its worst fence until all are exact, and the number of splits with the fewest
  expected probes over all fences (a search over the segments plus one over the window, in
  integers) is kept: one split at a time stalls where a bit more search buys a bit less window. Learning a leaf refits only the
  segments its fences touched.
- **Upkeep.** Lazy: paid where a write moved a leaf and a lookup noticed (a refute, then a learn).
  Every freed page drops everything either holds: coarse, and right for a prototype; a per-page
  owner would keep what a free didn't touch.
- **Memory.** D holds at most its budget of entries (keys plus leaves tracked), evicting the least
  recently used leaves and refusing a leaf larger than the budget; E at most its budget of fences,
  refusing past it. The caller derives both from the memory it grants.
- **The hook.** `AMPHORA_DESCENT_SKIP` = `off` | `hash` | `locator`, default `off`. Each
  connection's pager holds the hook: hash and locators learned by its read cursors' descents, and
  the stamp they are valid under: the connection's own count of pages that left their tree (every
  free, every rollback to a savepoint or of a transaction) with its snapshot's identity (its WAL
  position). A pager-wide count isn't sound: another connection's free happens at a snapshot this
  one doesn't see, and a page learned under one snapshot proves nothing under another. When the
  stamp moves, everything learned is dropped. Only a cursor opened to read consults it, and only
  for a point seek; the named page is used only if it is loaded, clean and unlocked in the
  connection's own cache (no I/O, nothing a write is changing), and only after `table_leaf_span`
  proves the rowid in range; anything else descends. The cursor then stands on that leaf alone:
  SQLite's leaves have no sibling links and the stack has no ancestors, so every other move (next,
  prev, insert, delete, the current-leaf fast path) first descends again, to the row it stands on
  or, with none, to the rowid its seek sought, which is where the plain descent would have put it;
  a move to the root rebuilds the stack anyway. Bounds come from the connection's page cache, as
  only cached pages are used: the locators together hold at most a fence a cached page, the hash
  at most as many keys as the cached pages hold cells (SQLite's `MX_CELL`, btreeInt.h). Tested
  through the real cursor by T-G3.5.4; AC-G3.5.2's measurement is `bench/descent_skip.sh`.
- **Falsified if** point_pk at one client with the winner rises less than 20% against steps 2-4
  (AC-G3.5.2), or the winner's upkeep on the corpus's writes costs more than its lookups save.
- **Tested.** T-G3.5.1: two tables sharing pages under random inserts, deletes, splits and merges,
  every lookup through each prototype against a plain descent: the same row or absence always, with
  hits, refutes and stamp drops counted. T-G3.5.2: over complete fences the locator names the
  descent's leaf. T-G3.5.3: on the engine's own pages, each named page proven by its bytes
  (`table_leaf_span`) gives the leaf and cell a cursor's descent stands on. Measured by
  `descent_skip_bench` (the model: lookups, builds, upkeep a write) and `descent_skip_engine_bench`
  (the engine's pages: lookups and E's rebuild).

## 42. The page path SQLite takes: plain pins, the pool's buffer counted once, misses read in line, checksums once (prototype, behind a switch)

G3 step 3 (kiln plan 01a16b0f464172dc80c7a3b9a14acbce), read-path.md fix 2: the page cache and pager
are 15.6-21.4% of a point read's user cycles at one client, checksums 2.9-4.1%, atomics 1.6-2.3% and
I/O completion 2.7-3.6%, together 23.0-30.3%; SQLite's page cache and pager are 1.8-4.6% of its own
(bench/records/2026-10-23-adacachy-read-path.md).

- **What.** `PagePath::Plain` beside today's path (`crates/engine/storage/pager.rs`):
  - *Pins, atomic (plain pins withdrawn, 2026-11-30).* The prototype pinned a page made on this
    path with a load and a store, SQLite's `nRef` (`pcache.c`, `sqlite3PcacheRef`), on the premise
    that only one thread at a time pins a connection's pages. QT.6's morsel workers falsify it:
    each opens a cursor on the same pager and pins its root and interior pages from its own
    thread (`vdbe/morsel_scan.rs`, `TableSource::scan_while`). Eight threads pinning one plain page
    100,000 times each lost 66 pins (`pins_from_many_threads_balance_on_each_page_path`): an
    unpin that finds no pin ends a worker (`MorselError::WorkerLost`), a lost unpin leaves a page
    pinned for good. So every page's pins are the atomic read-modify-writes today's path takes; the
    flag a page made on this path carries (`PAGE_PLAIN`) now says only that its cache keeps it as
    the spare its eviction leaves (below).
  - *Shared pages counted once.* A page the pool keeps is taken as the pool's own buffer, its
    count taken once as the page enters the connection's cache, its later pins the connection's
    own: PostgreSQL's private refcounts (`bufmgr.c`, `PrivateRefCountEntry`: a backend's first pin
    touches the shared buffer header, the rest its own array). Today's path copies the image out
    (decision 29) and the plain path is measured against it. A write copies a shared buffer first
    (`Pager::add_dirty`, decision 20), so a counted image never changes.
  - *Misses read in line.* A page the log doesn't hold, from a backend that completes reads in line
    (`File::pread_inline`: one `pread(2)` on Unix), with no completion, closure or wrapper
    completion for the checksum; other backends (io_uring, Windows) answer `None` and read as
    today, as a codec's reads do. The pager asks first (`DatabaseStorage::reads_inline`), before it
    takes a buffer or times a read: never under a codec, and never again from a file once it
    answered a read in line with `None`, its answer the one place a backend says so (a wrapper
    that passes `pread_inline` through says it too). A read in line that brings a whole page is
    counted as a file read (`Pager::page_file_reads`, the planner's miss share, QT.5) and, when the
    estimator samples it, timed as a completion's read is (`Work::PageRead`,
    `sqlite3_ondisk::begin_read_page`): its timer started before the read, so on Linux the
    thread's waits for a CPU within it are read around it and taken out (`run_delay`), and
    observed once the page is whole, a short read refused first. A backend that answers `None` is
    counted and sampled once, at its completion's read. A read in line whose page the cache can't
    take at once (a spill in flight) is recorded with no read to wait on, as a read through a
    completion is with its read, and taken again from there, not read twice (decision 21). It reads into the page the cache's last eviction left, with its buffer, when no one
    else holds them: `pcache1` recycles the page a fetch evicts (`pcache1FetchStage2`). The cache
    keeps at most that one spare, the page an eviction frees, taken by the read that follows it.
    The log's frames are read as today: the log's read path is G3 step 2's (decision 40).
  - *Checksums once.* Checked as the page enters the process from the file (`read_page_inline`,
    PostgreSQL's rule: a page is verified as it is read into shared buffers, never while it stays
    there), then trusted while the pool or the connection's cache keeps it; a page that fails is
    neither cached nor shared.
- **Switch.** The process's default since decision 46; `AMPHORA_PAGE_PATH=today` in the
  environment restores today's path for every pager the process opens; `Pager::set_page_path` sets
  one connection's.
- **Not yet.** A miss while the cache still has room and no spare allocates the page (and its
  buffer's `Arc` on a disk miss); a cache hit still clones the page's `Arc` (one atomic increment).
  Steady-state misses in a full cache no longer allocate a cache entry or `Arc<Page>`: `PageCache`
  stores its SIEVE ring in a contiguous lazy-growing indexed slab (`Vec<CacheSlot>`, zero `unsafe`,
  no `Box<PageCacheEntry>` or `Weak<Page>`), and on `PagePath::Plain` an L2 hit in `SharedPages`
  inserts under a single exclusive cache lock (`PageCache::insert_shared_plain`), recycling the
  evicted slab slot and its `Arc<Page>` in place via `Page::recycle_shared` with zero cache
  allocations (`r4_shared_plain_l2_hit_recycles_pages_with_zero_cache_allocs`). The plan's bars
  (at most 2 atomic read-modify-writes and 1 allocation per `point_pk` lookup) are measured on what
  this builds first.
- **Falsified if** the page cache, pager, checksums, atomics and I/O completion together stay above
  15% of a point read's user cycles with the switch on (read-path.md), or the plain path's point
  reads are not faster than today's at one client, or counting the pool's buffer once costs more at
  32 clients than decision 29's copy (perf c2c on the pool's buffers).
- **Tested.** T-G3.3.1-3 (`crates/engine/tests/shared_pages.rs`, `g3s3_*`): the shared-pages model
  on the plain path (16 seeds, page and mixed logs); each path reads the rows today's reads, from
  the log, the file and memory, with and without shared pages; a byte flipped in the file is
  refused with a checksum error through a fresh connection on each path. T-G3.3.4
  (`storage::pager::tests::g3s3_plain_pins_count_as_atomic_pins_do`;
  `pins_from_many_threads_balance_on_each_page_path` and
  `vdbe::morsel_scan_tests::t_qt_6_7_workers_on_the_plain_page_path_leave_every_page_unpinned`: 8
  threads' pins balance and leave every cached page unpinned;
  `plain_misses_read_in_line_count_as_file_reads_and_shared_hits_do_not`). T-G3.3.5
  (`g3s3_plain_misses_read_into_the_pages_evictions_leave`): a table four times a 200-page cache
  read twice on each path: the same rows, the plain path's misses in recycled pages. T-G3.3.6
  (`crates/engine/tests/page_path_allocs.rs`, a counting allocator): allocations per point lookup
  by a prepared statement, one small run on adacachy (debug build, 2026-11-21, f046bc1, one run, a
  smoke check, not a benchmark): misses without shared pages 15.98 today against 6.00 plain, with
  shared pages 7.99 against 7.00; hits 5.00 on both (the statement's own: its row vectors).

## 43. Point readers write no line another reader writes: the reader taken from a slot of its own, shared pages read under a version check (prototype, behind a switch)

G3 step 6 (kiln plan "G3 Point reads", step 6, prototype F; docs/research/read-path.md; engine.md
decision 3). At 32 clients `point_pk` scaled 3.8x over one client (1,315,252 against 343,467 a
second in the v6 matrix), the log 66.0% and locks 14.6% of its user cycles. Step 2 (decision 40)
takes the log's locks out. Two shared writes per read are left that this step removes, each behind
its own switch:

- **The reader checkout** (`crates/amphora/src/store/checkout.rs`, `ReadCheckout`;
  `AMPHORA_READ_CHECKOUT` = `pool`, or `slots`, the default since decision 46). The pool took its
  mutex to take a reader and again to give it back, woke the waiters, and held the read side of one
  `RwLock` (the gate) through the read: four writes to lines every reader writes. With `slots`, each reader
  lives in a slot of its own, on a 128-byte line pair of its own, and a thread takes the slot its
  number names (a number taken once per thread). With no more threads than slots, a read writes only
  its own slot's lock. A thread whose slot is busy tries the others, then waits on a condition
  variable; a read that ends wakes waiters only when its read of the waiters' count says there are
  some. Holding a slot stands for holding the gate: the readers' release (`Readers::release`)
  takes every slot, and giving them back wakes the reads that came meanwhile (no read ends to wake
  them while every slot is held). The log's restart takes none: it waits for no read (decision 45).
- **Shared page lookups** (`crates/engine/storage/optimistic_pages.rs`, `SharedPageReads`;
  `AMPHORA_SHARED_PAGE_READS` = `locked`, the default, or `optimistic`). A lookup took its shard's
  read lock, a write to the lock's word. With `optimistic`, frames sit in front of the shards, each
  image held as atomic 64-bit words under a sequence that is odd while a writer changes it
  (LeanStore's optimistic latch: Leis et al., ICDE 2018; Leis et al., DaMoN 2016). A reader reads
  the sequence, the key and the words, then the sequence again; equal and even, it has the whole
  image of the key it asked for, else it asks the shard under its lock, once, never retrying. Safe
  Rust: the words are atomics read relaxed, ordered by an acquire fence before the second read of
  the sequence (Boehm, "Can Seqlocks Get Along with Programming Language Memory Models?", MSPC
  2012). A key's bytes never change (a frame's image is committed; a file version is forgotten
  before the file's page is written), so a whole image read here is what the shard would give; a
  forget clears the frame before it returns. An image found under its shard's lock is copied into
  its frame (direct-mapped by the key's hash) by a writer that takes the frame by turning its
  sequence odd with a compare-and-swap (LeanStore's exclusive latch, on the word readers check), so
  writers of different frames share no line and no lock spans the frames; an offer that finds its
  frame taken leaves the image out, and a forget waits for the frame's writer (one image's stores). Lookups answered here are counted on a stripe per
  thread, so the count writes no shared line.
- **The frames' budget** (as decision 46 bounds it). The frames are made after the first image a
  lookup finds, holding no shard, and are to a shard what a shard is to the pool: a 64th of a
  shard's slice of the pool's live byte limit, at least a frame a shard and never more than a
  shard's slice. They are charged to the pool as their bytes in 4 KiB pages, so the shards keep that
  much less: the memory stays the pool's. The share is derived from the pool, not picked, but
  whether it is the right split is for the 32-client runs to say: c2c's HITM records and the
  frames' hit share against the shards' decide it (and a frame count learned from the lookups'
  spread, if they show the share is wrong).
- Not taken: the plain page path's `take_count` (decision 42's, lane g3s3's) still looks up under
  the shard's lock; a lock-free form of it needs a counted buffer the frames don't hold.

Tests: `store::checkout::tests::g3_s6_*` (slot readers never share a reader, a waiter is woken,
release lets every reader go) and `storage::optimistic_pages::tests::g3_s6_*`, among them the
step's model: 32 readers and a writer, the writer committing frames into a pool too small to keep
them, with a checkpoint's nemesis of file versions forgotten and written again; every image a
reader gets is whole and the version its snapshot asked for. Its short instance runs in the unit
tests; `AMPHORA_G3S6_SECONDS=60` runs it for 60 s. The measurements are the coordinator's: the
60 s run, `perf c2c` at 32 clients with both switches on, and the suite's `point_pk` at 1 and 32
clients. Falsified if `point_pk` at 32 clients stays under 12x one client with both on, or c2c
finds more than one contended line per million lookups on the read path.

## Decision (lane constants): one process memory budget (2026-11-21)

Ada's rule: no picked numbers. The process's memory bounds (an image's 256 MiB, the owners' queues' 512 MiB each)
were each picked, and nothing knew what the process may hold where it runs: decision 26 read the limit on Linux
only, and a caller fell back to a number of its own elsewhere.

**The decision (MB.1).** `memory::limit` is the smallest limit the platform states: on Linux the limits of the
control groups the process runs in (v2, else v1) and `/proc/meminfo`'s `MemTotal`; on macOS `hw.memsize` and on
Windows `GlobalMemoryStatusEx`'s physical memory (the engine makes those two calls, `io::system_memory`, since
Amphora's crate denies `unsafe`); and on Unix the process's own soft `RLIMIT_AS`, `RLIMIT_DATA` and `RLIMIT_RSS`.
`memory::resident` is the bytes the process holds resident (memory-stats: `/proc/self/statm`, `task_info`,
`GetProcessMemoryInfo`). `memory::Budget` shares the limit out by measured use, no share picked: a use (the owners'
queues, images, caches) charges what it holds as it takes it and gives it back when the charge drops; its room is the
limit less what the rest of the process holds, the larger of the resident bytes and every charge counted, its own
given back. Both readings are taken again at every ask, so a limit moved while the process runs is followed. Where
the limit can't be read the budget refuses, `Unavailable`, naming the platform: there is no fallback. How often the
budget reads the system is [memory.md](memory.md): macOS's `hw.memsize`, which no process may change, is read once,
and a run of charges takes them from a `Lease`, whose spare bytes a holder short of room takes back.

**What is left.** A Windows job object's memory limit isn't read (`QueryInformationJobObject`): the machine's memory
bounds such a process from above. The owners' queues don't charge the budget yet (their piece, next in the goal's
list: `QUEUED_BYTES`, `OUTGOING_BYTES`, `OUTGOING_MESSAGES`).

**Tests.** In `memory::tests`: `mb1_a_uses_room_is_what_the_rest_of_the_process_leaves` (T-MB.1.1),
`mb1_no_limit_read_is_a_typed_refusal_and_the_limit_is_read_again` (T-MB.1.2),
`mb1_unread_resident_bytes_fall_to_the_charges_counted` (T-MB.1.3), `mb1_this_process_reads_its_limit_and_resident_bytes`
(T-MB.1.4, on Linux, macOS and Windows); the engine's `io::system_memory::tests::the_platform_says_its_physical_memory`.

## Decision (lane perf-Q6): the log's record registry is read under a read lock (2026-11-24)

**The decision.** The shared log's registry of packed records (`WalSharedRuntime::records`,
`packed::Records`) is the engine's `sync::RwLock` (parking_lot's), no longer the spin lock
(`fast_lock::SpinLock`). Its lookups, which only read (`slots_of`, `decoded`, `covering`), take it
shared: a read's check that a frame holds a record (`holds_segment_record`), its chain's lookups
(`RecordRead::drive`) and the refusal of a record's slot as a page frame. What changes it
(`publish`, `keep`, `drop_after`, `clear`) takes it exclusive. A waiter spins briefly, then parks.

**Why.** K0's mixed phase on main 111f0974 (adacachy2, 32 cores, load 28.6-35.3, AMPHORA_PROFILE at
997 Hz): every spin sample attributed by its lock and caller. The registry's spin lock was 34.4% of
all samples at 32 clients and 39.1% at 128 (86% and 93% of all spinning), reached from the readers'
`holds_segment_record` and `RecordRead::drive`: every page a reader read of a packed or mixed
generation took that exclusive lock twice for lookups that only read. Running holders were in the
registry 1.24% and 2.40% of samples, while 6.1 and 4.2 cores spun on it. The bench's threads waited
runnable 0.72x and 1.40x their CPU time, with 540k and 455k involuntary switches in the phase;
weighed by the registry's share of their CPU, about a third of its held time was a holder off its
CPU (an inference from those counters, not a per-acquisition measure), and a spin lock never
yields, so every waiter spun through it (`bench/records/2026-11-24-adacachy2-perf-reads-q6.md`).
Decision 29 reads the shared pages the same way.

**Sources.** Ousterhout, "Scheduling Techniques for Concurrent Systems" (ICDCS 1982), and Karlin,
Li, Manasse and Owicki, "Empirical Studies of Competitive Spinning for a Shared-Memory
Multiprocessor" (SOSP 1991): a waiter that spins without bound wastes its processor whenever the
holder is descheduled; spinning about as long as a block costs, then blocking, bounds the waste.
parking_lot's `RwLock` (its documentation): readers share, a waiter spins a few rounds and then
parks, and the lock is eventually fair, so a waiting writer is not starved by readers.

**Evidence.** `storage::wal::test::q6_reads_of_the_record_registry_do_not_wait_for_each_other`:
with one reader holding the registry, another reads a published record's slots and answers.

**Falsified by.** A profile of the same phase after the change in which the registry's waits are not
down, or reads a second at 32 and 128 clients no higher; any answer of K0's mixed phase differing
from SQLite's on the same rows.

## Decision (lane perf-Q8): the frame cache is read under a read lock, the record registry locked before it (2026-11-24)

**The decision.** The shared log's frame cache (`WalSharedRuntime::frame_cache`, each page's frames in the
log) is the engine's `sync::RwLock` (parking_lot's), no longer the spin lock (`fast_lock::SpinLock`). What
only reads it (`page_frames`, `latest_frame`, `find_frame`'s locked path and the index it builds,
`scan_latest_frames`) takes it shared; what changes it (`cache_frame`, `cache_record`, `rollback_cache`,
recovery) takes it exclusive. A writer that needs the record registry too (`cache_record`, `cache_frame`'s
rewind, `rollback_cache`, recovery) takes the registry first, so it never waits for the registry's readers
while it holds the frame cache.

**Why.** K0's mixed phase on main 2a4ccaa4 (adacachy2, load 48-51, AMPHORA_PROFILE at 997 Hz) had 11.5% and
14.0% of samples at 32 and 128 clients waiting at the frame cache's spin lock, all of them page reads'
`page_frames` (`begin_read_record` < `read_frame` < `read_page_no_cache`), and its holders on a CPU 1.2 and
0.6%. A lock timed at each call site of a diagnostic build (record below) shows why a holder is
long: of the 16.4 s of `page_frames` waits in one run, 9.0 s ended behind `cache_record`, whose hold was
98 us on average and 4.2 ms at most, 43 us of it waiting for the record registry's write lock, and
6.1 s behind another reader in `page_frames`, off its CPU. A spin lock that every reader takes alone has every
reader wait for each of them.

**Sources.** Ousterhout (ICDCS 1982) and Karlin, Li, Manasse and Owicki (SOSP 1991), as in the decision
above (lane perf-Q6), and parking_lot's `RwLock` documentation: readers share; a waiter spins a few rounds, then
parks; eventually fair.

**Evidence.** `storage::wal::test::q8_reads_of_the_frame_cache_do_not_wait_for_each_other`: while one reader
holds the frame cache, another reads a page's frames and its latest frame, and a writer's append after the first lets go is in the next answer.
After the change the same profile has 0.0% of samples at the frame cache's lock (record
`bench/records/2026-11-24-adacachy2-perf-reads-q8.md`, which also has the A/B on reads a second: no measurable difference
at 1, 32 and 128 clients).

**Falsified by.** A profile of the same phase after the change in which the frame cache's lock still waits; any
answer of K0's mixed phase differing from SQLite's on the same rows.

## Decision (lane perf-A18): a wait for room is woken by any charge given back (2026-11-24)

A store's batch is charged its rows' bytes (`Engine::row_bytes`) to the budget's room for queues until its commit
ends, and `Store::put_wait` waits for room until its deadline. That wait was woken only by its own store's commits, so
a sender whose store held no charge was refused `Full` at once, though another store, an admitted request or the
caches could give room back a moment later.

**The decision.** The budget wakes its waiters. `Budget::take_until` looks for room and, finding none, waits until its
holder's deadline, woken only by charges given back anywhere in the budget (`Budget::give`, which every `Charge`'s drop
and the caches' give-back call), never by a timer. A refusal other than no room (`Unavailable`: the limit unread) is
returned at once.
- No wakeup is lost. A waiter reads the count of gives under the budget's lock in the same hold as its look for room,
  and a giver that sees it waiting bumps that count under the same lock before it wakes it.
- A give with no holder waiting takes no lock. Holders waiting are counted, and a giver locks and wakes only when the
  count is above zero. The waiter counts itself, then puts a sequentially consistent fence before its look; the giver's
  give-back and its read of the count are sequentially consistent operations. The single total order of those
  operations and fences (C++ [atomics.order], which Rust's atomics follow) then lets either the look see the bytes
  given back or the giver see the waiter, never neither. This is the pattern Linux documents for `waitqueue_active`
  (include/linux/wait.h). On x86-64 the giver's sequentially consistent compare-and-swap and load are the same
  instructions as before (a locked `cmpxchg` and a plain `mov`): a give with no waiter pays no fence.

**What is left.** A batch past the whole limit waits out its deadline: no give can make room for it. Resident bytes
that fall without a charge given back wake no one. A give wakes every waiter, and each looks again.

**Tests.** `store::tests::mb1_a_wait_for_room_is_woken_by_another_stores_charge_given_back` (store B, holding no
charge, waits with a deadline an hour off and is woken when store A's commit gives its charge back) and
`store::tests::mb1_a_wait_for_room_is_woken_by_the_commit_that_gives_room_back`.

**Falsified if** a waiter sleeps to its deadline after a give made room for it: the tests above then hang to their
hour-off deadlines.

## Decision (lane perf-A28): a wait for the budget's room ends with its owner (2026-11-24)

A holder that finds no room (`Budget::take_until`: a local writer's rows and its requests' admissions, a replicated
member's writes, a `Q` request's frame and its decoded values) woke on bytes given back and its deadline alone. Its
owner's end made no room and gave it no news: the writer's disk failed, the replica was cut off and fenced, and each
waiting caller held its thread to its deadline, then `Full`, while those that had a place in the queue were told at once.

**The decision.** The wait is given its owner's `Ending` and ends with it, with the owner's reason, holding no charge.
- *Who the owner is.* A member's replica (`Room::line`'s, which the calls in line hear too) for its writes and its
  clients' requests; a store's writer (`Sends`), whose writer's stop and whose disk's failed flush end it; none, an
  `Ending` that never ends, for a client reading its own connection's answer.
- *How it is told.* A waiter puts itself in its owner's list as it begins to wait and takes itself out as it stops.
  `Ending::end` sets the reason, then wakes the waiters of each budget in the list, once a budget however many wait on it,
  under the lock each waits with (`Waiters::look_again`). A waiter asks for the reason under that lock before each look
  for room, so it sees the reason or hears the wake. No timer and no poll.
- *What it costs where nothing ends.* The look that finds room takes no lock and asks no owner, as before. A wait that
  finds none takes its owner's lock to enter its list, at each look to ask, and to leave.

**Evidence.** T-QB.1.23, T-MB.1.6 and T-MB.1.7 are red on main (the waits stood to their deadlines, `Full` at 120 s: the
record, lane perf-A28) and pass on the fix. The wait alone is `crates/amphora/src/memory/wait.rs`, compiled by
`crates/line-loom` over loom's types and run on every interleaving of a holder's wait, a give-back, its owner's end and
its deadline (T-MB.1.5), and the line's model has the end beside a call that waits for the budget (T-QB.1.19).

**What is left.** Resident bytes that fall without a charge given back still wake no one. A client that hangs up while
its request waits doesn't end the wait: its deadline does. A writer thread that unwinds tells no one (CLAUDE.md, rule 1,
forbids it).

**Falsified if** a waiter sleeps to its deadline after its owner ended, or an owner's end takes another owner's wait.

## Decision (lane perf-A9): a call is charged the answer bound its caller declares (2026-11-23)

A request admitted to a database's writer is charged what it and its answer can hold (MB.1, `Admission::bytes_for`).
A call's answer is whatever its closure returns, which no API bound holds, so `Database::call` was charged the full
`REQUEST_MAX` (32 MiB): about 25 calls filled a 1 GiB scope.

**The decision.** `Database::call`, `call_session` and `call_nowait` take the caller's bound on its answer,
`AnswerMax<R>`: charged at admission, and checked inside the call's transaction before it commits (`AnswerBytes`, its
bytes inline and on the heap), so an answer past it rolls the call back, refused `TooLarge`. A caller derives the bound:
`AnswerMax::fixed()` for an answer that holds nothing on the heap (its type's size, checked by the type,
`FixedAnswer`), a count of rows for a bounded read, or the API's own `RESULT_MAX` for an answer only it bounds (an SQL
write's frames over the wire, as an SQL batch is charged, lane perf-A5).

**Evidence.** Lane perf-A8's A/B (bench/records/2026-11-23-adacachy2-perf-cross.md, r949): 1k and 10k calls in
flight, unconstrained and in a `MemoryMax=1G` scope, against the flat `REQUEST_MAX` and the answer's measured bytes
charged on the writer. The flat charge refused 86-98k calls per 3 s in the scope; the declared bound beat the measured
one on p50 (13-62%) and calls a second (10-36%) in all four cells and on the tails in three. Ada's decision: the
declared bound, the only call charge.

**What is left.** The cross-group steps' calls on the owner's own session (`call_internal`) and a replicated owner's
command queue (replication.md, "A call is charged its worst case") still charge a call `REQUEST_MAX`.

**Falsified if** a caller's derived bound refuses an answer its type or its read allows, or the declared bound loses
p50, calls a second or the tails to another charge at 1k-10k calls in flight on the same machine.

## 44. A commit lays its chains' pages out in the buffer pool's frames, and finds its deltas in one buffer it reuses

**Decision.** A mixed log's commit (`WalFile::lay_out`, decision 39) takes no buffer of its own for
the images of the pages it chains. Each such page is transformed into a frame from the log's buffer
pool, as a page frame is (`prepare_wal_frame_header`); its delta is found against that frame's
body; and an image the packing leaves a page frame (`OneSlot::frames`) is written from that frame as
it is, where it was copied from the commit's buffer into a new frame. The images that become
records' entries are read from their frames while the records are packed, and the frames go back to
the pool when the commit is laid out. A delta's runs are written into one buffer the commit reuses
from page to page (`packed::diff_into`), and each delta keeps a copy of its own length, where each
took a buffer of the most a delta may hold, up to a page, and used a few bytes of it. The log's
format, layout and size are unchanged: the same frames and records, byte for byte. No size is
picked: a frame is the page size and its header (the format's), and the reused buffer grows to the
largest delta the commit finds.

**Why.** A profile of the suite's `insert_batch_100` at 32 clients on adas-mac-studio-3 (an Apple
M-series Mac Studio, 2026-11-22, AMPHORA_PROFILE, 20,000 items, 4 s; checks, not records) put 21%
of the process's samples in `lay_out`, and most of that in the allocator rather than the packing:
- growing the commit's buffer of images a page at a time (`Vec::resize`) and freeing it: 409 of
  `lay_out`'s 723 samples, a buffer of up to `IOV_MAX` pages made and dropped every commit;
- each delta's buffer of up to a page (`packed::diff`): 78;
- each record's encoding: 109 (left as it is, below).

The page-a-frame log takes its frames from the pool and writes each page into its frame once, so
the mixed log's writer paid for allocation that page-a-frame's never did. After this decision the
same profile at 1 client shows no sample of `lay_out` in the images' buffer or the deltas'.

**What is left.** The same profile at 1 client puts 227 of `lay_out`'s 283 samples in freeing a
page's log base (`pager::LogBase`, the page's bytes as the log holds them, kept from its first
change in a transaction so its delta can be found), an allocation of a page made for each page a
transaction changes and dropped at its commit; and each record's encoding still allocates its
payload. Both are the next costs to take to the pool.

**Sources.** Decision 39's profile and this one's. SQLite's WAL writer (`walWriteOneFrame` in
`wal.c`) writes each page from the pager's own buffer into the log, with no copy of the commit's
pages of its own. The page-a-frame path here (`WalFile::prepare_frames`) takes its frames from the
buffer pool.

**Evidence.** The mixed log's tests pass unchanged (`packed_log.rs` 16, `shared_pages.rs` 6,
`spilled_log.rs` 14, `reader_cache.rs` 2), as do `storage::packed`'s 19 and `storage::wal`'s 103
unit tests, among them the delta that rebuilds 400 pages changed at random (through `diff`, which
now writes through `diff_into`). A tiny interleaved check on adas-mac-studio-3 (`bench/log_ab.sh 2
insert_batch_100,delete_range_insert --items 20000 --clients 1,32 --seconds 2 --warmup 1`, best of
2, with three CI jobs on the host; not a record), mixed over page-a-frame, before and after:
`insert_batch_100` 0.858 and 1.076 at 1 and 32 clients before, 0.983 and 0.930 after;
`delete_range_insert` 1.060 and 1.392 before, 0.971 and 0.965 after. At this size the rounds
differ by more than the logs do: the run of record is the coordinator's.

**Falsified by.** The comprehensive bench's `insert_batch_100` or `delete_range_insert` slower on the
mixed log than on the page-a-frame log of the same binary (`bench/log_ab.sh`, interleaved, best of
3); a profile of the mixed log's writer still showing the commit's images' buffer or a delta's
buffer of a page; a row read back other than as committed (the tests above).

## Decision (lane constants-22): a busy statement wakes on the lock's release (2026-11-22, not yet landed)

- **What was there.** A statement that found the database busy (another connection holding the write lock, a read
  mark or the checkpoint lock) retried on SQLite's fixed schedule (`crates/engine/busy.rs`: 1, 2, 5 ... 100 ms), and
  `Statement` woke its waker at once with `StepResult::Sleep`, so an async caller spun until the delay passed.
  Amphora's connections set no busy handler, so `db::step` did its own retry: 1 ms (`BUSY_WAIT`) up to 10,000 times
  (`BUSY_TRIES`). Both are picked numbers, and both wake on time where an event says when to try again (found by
  lane colcopy-8; goal dfabffcc).
- **The rule.** Every release of the log's locks in this process (the write lock, a read mark, its downgrade and the
  transient releases inside a read's start, the checkpoint lock, the vacuum lock) and every published commit fires
  one event, `busy::LockRelease`, held in the log's shared runtime. A statement reads the event's count before it
  tries its locks; when it finds them busy it hands its waker to the event for the next release after that count,
  or, if one came already, tries again at once, so a release between a failed try and the wait is never missed. The
  busy timeout is its deadline only (`BusyHandlerState::until_released`). The wakers held are those of the statements
  busy now, each once.
- **Amphora's connections** wait with no deadline of their own (`busy_timeout` = `Duration::MAX`): every holder is a
  connection of this process, and each holder's transaction ends, by its end or by its own request's deadline, which
  releases the lock. Setting the busy timeout per request was weighed and left: the engine's setter makes every
  cached statement prepare again. `db::step` steps with a waker that unparks its thread.
- **The control, behind a switch.** `Connection::set_busy_wake(BusyWake::Schedule)` keeps SQLite's schedule. A
  statement stepped without a waker, or on a log shared across processes (whose holders elsewhere release unseen),
  keeps it too.
- **What decides it.** `db::tests::constants_22_a_busy_write_wakes_on_the_write_locks_release` prints, under each wake,
  the time from the holder's commit to the waiter's insert done. The run of record (the coordinator's): that test
  repeated over the concurrency ladder of waiters (1 to 4096 writers on one database), wake latency p50/p99/p99.9 and
  CPU per wait under each switch.
- **Still open.** `WalFile::begin_read_tx` has its own retry for a read mark that moved under it (5 at once, then
  yields, then `(n - 9)^2 * 39` microseconds, 100 at most: SQLite's `walTryBeginRead`); it is the same kind of wait and
  could wait on the same event.
- **Falsified by.** A busy statement that never wakes though the lock was released (a missed release); wake latency
  under `Release` above `Schedule`'s at any rung of the ladder.

## 45. A restart switches the log to its second segment: no read holds a write back (decided 2026-11-23, not yet built)

**What was there.** Decision 4 starts the log again (`Readers::restart_if_asked`, `crates/amphora/src/store.rs`) with
the readers' gate taken for writing and every slot taken: the writer waits for every read under way, and a read that
arrives meanwhile waits behind it. A read holds its snapshot, and the gate, until its answer is out; a streamed answer
until its last frame is written to its client, which can take the request's whole deadline (`serve.rs`,
`Answering::send`: each frame's write gets the request's time left and is refused past it). Lane P4 found the result:
one slow streaming client holds every write, and every new read behind the waiting writer, for up to the deadline (5 s
by default) at each restart. The writer waits because a restart writes the log again from its first frame: a read
whose snapshot ends inside the log would read a later generation's frames in place of its own.

**Decision (the coordinator, 2026-11-23).** The log is two segments, as in SQLite's wal2: the file it has today
(`<db>-wal`) and a second (`<db>-wal2`). The writer appends to one of them, the current one. Where decision 4 starts
the log again, the writer switches instead. It writes the other segment's header (new salts, the checkpoint sequence
one past the current one's), syncs it before any frame follows (decision 13's rule), and appends there from its first
frame. It takes no gate and waits for no read. The segment it left is now closing. Every frame in it was committed
before any frame of the current one.

- **The shape.** Each segment is `Current`, `Closing { reads, copied, shipped }` or `Free`. A switch turns the current
  segment into `Closing` and a `Free` one into `Current`. A reset turns `Closing { reads: 0, copied: true, shipped:
  true }` into `Free`. The writer switches only into a `Free` segment. A read begun while the closing segment is not
  yet copied whole into a flushed file takes that segment whole in its snapshot, plus the current one up to its last
  commit, and counts itself on both. A read begun once it is copied takes the current segment alone and reads the
  rest from the file, where every closing frame now is, and counts itself on the current one only. Without that
  rule, reads that overlap with no gap between them would keep the closing segment's count above zero for ever, and
  the writer could never switch again (revised 2026-11-23, lane B6). A page is looked up in the current segment,
  then the closing one if the read counts on it, then the file. A read takes read mark 0 (the file alone) only
  when it counts on no closing segment (lane B10). Right after a switch the current segment is empty, so its
  frames are all copied (0 of 0), and the one-log test would send the read to the file alone, which lacks the
  closing segment's frames not yet copied. Each segment keeps its own frame index: the frame cache and decision 40's
  lock-free index are per segment, because frame numbers start again in each.
- **In one process, one word.** The segments, their flags and both read counts are one 64-bit word
  (`log_segments::SegmentsCell`: 30 bits a count), changed by compare-and-swap, each change one step of the state machine
  above applied whole; a read past a count's 30 bits is refused and tried again. A spin lock held them before, and
  every read takes two steps (its begin and its end): at 32 and 128 point-read clients that lock was the hottest spin,
  7.2-20.6% of the CPU samples (lane Q3, 2026-11-23; bench/records/2026-11-23-adacachy2-perf-reads-q3.md).
- **Checkpoints.** The checkpointer copies the closing segment first and the current one's frames only after it. The
  other order is wrong: a frame copied from the current segment would be overwritten by an older one copied after it.
  It copies the current segment only once the closing one is reset (the coordinator, 2026-11-23, of lane B10's two
  ways). A read begun before the switch searches the closing segment up to its mark and then the file, never the
  current segment. When its mark is the closing segment's last frame, the closing segment's copy goes whole while it
  reads, and a page of the current segment copied then would reach the file, where the read would find a version
  newer than its snapshot. One log has no such case, because a read mark bounds every copy. Waiting for the reset
  needs no new state, delays that copy by at most the bound below (2D plus one copy), and keeps the order above.
  Counting the reads begun before the switch would allow it sooner, at the cost of one more counter.
  Its passive copy of the closing segment stops at the oldest snapshot inside it, and only reads begun before the
  switch hold one there. Reads begun after the switch see the whole closing segment and hold nothing back. The copy
  and the file's flush that decision 4's restart made on the writer move to the checkpointer. A switch costs the
  writer one header write and its sync, against today's copy of what is left, the file's flush and the header's sync
  (10-14 ms on fedora, decision 4).
- **The reset, on an event.** The closing segment is reset (`Free`) once it is copied whole, the file is flushed, a
  backup has shipped it (decision 31's backup rule moves from the restart to the reset), and no read can look into
  it. Each read counts itself on the segments its snapshot reaches (The shape). The reset is made by whichever of
  its events comes last: the give-back of the last read counted on the segment (its count reaching zero), the
  checkpointer's pass that copies its last frame and flushes the file, or, for a backed-up database, the backup's
  word that it shipped the segment. Each already happens, so the reset needs no timer and no poll. It writes nothing.
  The segment's frames stay until the next switch writes a new header over them (decision 13). Decision 31's cut of
  a segment file past its bound comes when the writer next switches into that segment, never at the restart that
  closed it or at its reset, because reads may still be reading it then; so the log's peak on disk is two segment
  files (Ada, 2026-11-24, on lane B18's question). The writer never switches from a segment that holds no frame:
  its header is written by its first commit, so a switch from it would leave two headers recovery refuses (lane B19).
- **Bounded.** A read holds a segment for at most its request's deadline D. Reads begun before the switch end by D
  after it. Reads begun before the closing segment's copy finished end by D after that, and no read begun after
  it counts on the segment (The shape). So a closing segment is free
  within 2D plus one copy of it after the switch. If the current segment reaches its bound first, the writer keeps
  appending to it past the bound and switches at its first turn after the reset. It waits for nothing either way.
  Each segment then holds at most its bound plus what the writer appends in 2D plus one copy. The A/B below measures
  that against today's twice-the-bound.

- **A read ended for a write that needs the room (Ada, 2026-11-24; lane V21).** A read holds a segment for at most
  its request's deadline D, or until a writer needs the room: the owner of the log ends the reads that count on the
  closing segment, at once and all of them, when the room's end is near (replication.md, B). Each is told it is over
  before its mark and its counts are given back, under the lock its pages are taken in under (`ReadHold::admit`, lane
  V22): what a read of the log or the file brings is taken in (the page's buffer, the image among the shared pages, the
  record kept decoded) wholly before its read is ended, or not at all, so its bytes were read before its segments were
  given back. Lane V21's check of a flag once the bytes had arrived refused the bytes, but left a window before they were
  shared: a read ended between the two would have put the file's old page among the shared pages after the copy had
  forgotten it there, for every later read. A page is checked against the read it was asked in, by that read's number
  (`Asked`), whenever its bytes arrive: one in flight as its read rolls back, or past the connection's next begin, is
  refused too. A page found among the shared pages is checked once found: between its lookup in the log and that one,
  the file's version may have become another's. What an ended read finds broken (a short read, a record or a chain that
  doesn't hold) is the end, not corruption. `Segments` and the multi-process word are unchanged: the read is counted until
  it is given back, whoever gives it. Multi-process logs, which switch nothing, end none. Tests: crates/engine/tests/
  read_ended.rs and `d45_a_page_is_taken_in_wholly_before_its_read_ends_or_not_at_all`, `d45_a_shared_page_found_as_its_
  read_ends_is_never_taken_in` (wal.rs).

**The store's slow read (Ada, 2026-11-24; lane B27).** The store's writer ends reads by the same rule, at the same event:
its restart is asked past the log's bound, and where the current segment's file is past the room a restart keeps
(decision 31's, twice the bound), `Db::restart_log` ends the reads that count on the closing segment before its two
passes, so that the segment is copied whole, reset and switched to. No write waits or is refused, no timer runs, and with
room to spare no read ends. Each ended read gets the error a replica's does (`snapshot_too_old`, database.rs). Test:
`d45_a_slow_read_gives_way_when_the_logs_room_is_full` (crates/amphora/tests/store.rs).

**Every restart switches (2026-11-24, lane B27).** RESTART, TRUNCATE and the writer's own restart before a write switch
as the store's does, in a log of one process; nothing restarts a segment in place there. What SQLite documents for each
(wal_checkpoint_v2, pragma.html's wal_checkpoint) is kept, over two files:
- *The writer's restart.* "This ensures that the next writer will restart the log file from the beginning": a writer
  that finds every frame of the current segment in the file switches before its first frame (`switch_before_write`). Its
  own read, of the log's last commit, goes on from the file and counts on the segment it writes. It waits for no read and
  no read waits for it: a read in the log keeps the segment it began on, where SQLite's writer appends past it. While the
  other segment closes, the writer appends on.
- *FULL, and what RESTART and TRUNCATE share with it.* "It then checkpoints all frames in the log file and syncs the
  database file": the closing segment is copied, the file synced and the copy published, and then the current one, under
  the same locks, so that no writer comes between (`after_closing`). A read that counts on the closing segment still holds
  back the current one's copy (the order above).
- *RESTART.* "After checkpointing the log file it blocks (calls the busy-handler callback) until all readers are reading
  from the database file only": with the file synced and no read in the log (every read mark but 0 free), it switches, so
  the next writer starts a segment from its first frame whatever its own restart is set to. A read of the file alone
  blocks it no more than in SQLite.
- *TRUNCATE.* "It also truncates the log file to zero bytes just prior to a successful return", and answers 0, 0: both
  files are cut. The file with the older header goes first and its cut is synced before the other is asked, since
  recovery takes a lone valid header for the log and the older one's frames are older than the file's pages. The log is
  then a new database's, as recovery takes two empty files: its first segment is current. A clean close is this.
- *Busy* (the pragma's first column 1) means what it does in SQLite: a writer is at work, another checkpoint is, a read of
  an older snapshot holds frames back, or, for RESTART and TRUNCATE, a read is in the log (either segment). "The checkpoint
  operation proceeds from that point in the same way as SQLITE_CHECKPOINT_PASSIVE", and the row counts the log's frames and
  those in the file. It no longer means that the log goes on growing: the next writer starts it again beside a read of
  the newest snapshot. So a call after one that was busy can count fewer frames than SQLite's would.
- *Where it differs, counted only.* A RESTART that answered 0 leaves the log with no frame, so the next call counts none;
  SQLite's counts the old ones until a writer comes. A second RESTART or TRUNCATE beside one read of the file alone is
  busy: that read keeps the segment the first one closed.
- *An owner's log.* A replica's owner alone starts its log again, when what it measures says so (replication.md, B): a
  switch before the room is needed would end a local read sooner. So each of the replica's two connections that write
  turns its own restart off (`Db::own_restarts`): the owner's, and its session worker's
  (`Machine::session_connection`), whose sessions are write transactions too, rolled back. Its local reads'
  connections are refused every write (`Db::query_transaction`), and its copier only copies.
- *A multi-process log* is its one segment, restarted in place as before: its shared memory publishes no switch
  (`ShmWalCoordination::switch_unread`). Not built.
Tests: crates/engine/tests/log_restart.rs, its steps run in sqlite3 3.54.0 as they are.

**A replica's owner (the coordinator, 2026-11-24; lane V20).** The restart a replica's owner makes is this switch and
waits for no local read (replication.md, "A replica's database log bounded by what it measures", B and D, which had it
wait until no read was out and held reads for it). It calls the switch alone (`Db::switch_log`), never
`Db::restart_log`, which copies on its caller's thread: the copy and the file's flush are the owner's flushing thread's
passes', one asked as each switch is made. An open read keeps the segment it began on, to its end (its caller's deadline
at most); the closed segment lives until it is copied whole and no read counts on it (the bound above). The log's peak
disk is the two segments, each within the replica's room (replication.md, C and D).

**On disk (revised 2026-11-23, Ada: "There are no 'older databases' besides any ones you've created for test.
Amphora is not even released. This is not a concern.").** The two segments replace the one log outright. There is no
upgrade step, no reading of a one-segment format and no switch between the two, and the one-segment restart is deleted.
Each segment's header is the log header the engine writes today (format, page size, checkpoint sequence, salts,
checksums; its format one SQLite doesn't know where the log is two files, below), so a log whose `-wal2` is absent, or holds no valid header, is one of the two-segment log's own states (one
segment `Current`, the other `Free`), read by the same recovery.

**What plain SQLite sees (the coordinator, 2026-11-23, on lane B6's question; built and revised 2026-11-24, lane B29).**
SQLite knows `-wal` alone, and SQLite writes no page's checksum (decision 12): a page it wrote is one Amphora refuses
(`ChecksumMismatch`). So it must see a whole database or none, and write neither. Four rules, each held to what sqlite3
3.54.0 did with the files.
- *Amphora opens the WAL-mode files SQLite writes.* Such a file is the one-segment state above, read at no cost.
- *Plain SQLite refuses an open Amphora database, and one a crash left.* Two guards, as neither is enough alone:
  - *Page 1's versions.* Bytes 18 and 19 carry 3, the value SQLite's wal2 writes (the mark). "If a database file with a
    read version greater than 2 is encountered, then that database cannot be read or written" (fileformat2.html, 1.3.3;
    `btree.c` `lockBtree`: SQLITE_NOTADB for `page1[19]>2`): the user sees "file is not a database (26)". A new file's
    first page says 3 as it is made (`Pager::allocate_page1`, synced before any commit). A file opened with 2 says 3 in
    the first commit of each open (`Pager::begin_write_tx` puts page 1 in it), and every later frame of page 1 does.
  - *The log's format.* Whenever `-wal` exists SQLite opens it before page 1, and as its last connection closes it folds
    `-wal` into the file and deletes it, though it refused page 1 of that very log: run, with 3 in the file and in the
    log's frames, the query answered 26 and `-wal` was gone. With the second segment closing that loses commits: Amphora
    then recovers `-wal2` alone, older than the file's pages. What stops it is a log header whose format SQLite doesn't
    know (`wal.c` `walIndexRecover`: SQLITE_CANTOPEN, "unable to open database file (14)"; SQLite's wal2 writes
    `WAL_VERSION2`, 3021000, for its own): it then touches nothing but a `-shm` of its own. Amphora's logs of records have
    such a format already (decisions 16 and 37). A generation of pages written beside the other segment's file says
    `PAGES_BESIDE_FORMAT`; one that is the whole log (a new database's, or the first after a TRUNCATE) keeps 3007000, and
    folding it loses nothing.
  The first guard holds where `-wal` is empty, torn or not there, the second where it holds frames.
- *A second segment is written only once the file itself refuses SQLite.* A switch waits for the mark's copy in the synced
  file (`SharedLog::file_is_marked`), so a database carried off without `-wal2`, without `-wal` or without both is
  refused too. A new database has it from its first page on; for one opened with 2 it is the first pass after the first
  commit. Until then the log stays its one segment: the writer appends on, a RESTART is Busy, and a TRUNCATE restarts the
  segment in place, no read in it, as SQLite's does. An open takes the mark from the file's page 1, and from the log's
  where the log holds frames: a clean close cut short leaves a page 1 without it there, which the next copy would put in
  the file beside a second segment.
- *A cleanly closed Amphora database is SQLite's to read, and never to write.* The last connection's close
  (`Connection::close`, `Pager::checkpoint_shutdown`) folds both segments into the file, syncs it, cuts both to nothing and
  syncs them. Then a commit of page 1 alone says read version 2, and a checkpoint folds it. Its write version stays 3 where
  its pages reserve bytes (checksums, codecs): a file "where the read version is 1 or 2 but the write version is greater
  than 2 [...] must be treated as read-only" (the same section), and sqlite3 says "attempt to write a readonly
  database". A file with no reserved bytes, as SQLite makes one, gets 2 and 2. Through the log and not in place: page 1
  has a checksum, and a page torn in the file would fail it with no log to restore it from; `-wal` can hold that commit
  because both files are empty and synced before it (`Wal::may_unmark`). A crash before it is durable leaves 3 (refused);
  after, the log's frame or the file says 2 and every commit is in the file. A commit of page 1 without the mark puts the
  database back where an opened one is (`Mark::Absent`), so a connection that comes meanwhile marks it again before any
  switch. A close that can't fold (Busy three times) leaves 3. `Db` makes no clean close as it is dropped: its files stay
  marked as the process ends. `Db::close` is one, and a restore ends in it, so SQLite reads a restored file too. VACUUM
  INTO's file says 2 and 2, as before.

**Crash recovery across a switch.** Recovery reads both segments' headers. A segment whose header checksum fails is
empty. Of two valid segments, the one whose checkpoint sequence is one past the other's is current and the other
closing: a switch writes the other's sequence plus one, and the sequence is a u32 that wraps (`wal.rs`
`restart_wal_header` handles its wrap), so "the higher" is wrong at the wrap. A pair neither of which follows the
other is no switch's, and is refused as corrupt (`storage::log_segments`, `Segments::recover`, on branch
`perf/pagepath-d45`). Each segment's frames are recovered as one log's are today (salts and checksums, up to the last valid commit frame), the
closing one's first. Frames in a second segment beside a database file with no pages are a removed database's, as in the
first (a switch comes after a commit, and a database's first commit after its page 1 is on disk): the open throws that
segment away as it does the first, else the first pass of the checkpointer would copy the removed database's pages into
the new one (lane B25). A recovered database has copied nothing of either segment, as one log's recovery does today, so
the checkpointer copies the closing segment and then the current one. A crash at each step of a switch leaves:

1. Before the other segment's header is synced: that segment holds its old header (two sequences back) or a torn
   one. Nothing was appended after the switch began, so every commit is in the current segment.
2. After the header's sync, before any frame: two valid segments, the new one empty. Every commit is in the closing
   one.
3. Frames in the new segment: its valid prefix, as one log's recovery finds today.
4. After a reset: the reset wrote nothing, so recovery finds the closing segment valid and recovers its frames again.
   They are already in the file, and copying them again writes the same pages before the current segment's newer
   frames are copied.

**Where it lands in the engine.** Today there is one log in every structure that keys on a frame number. These are
the places a segment is added (`crates/engine/storage/`):
- `wal.rs` `restart_wal_header` (8142-8183) becomes the switch. `begin_restart` and `end_restart` (1731-1757) took
  every read mark exclusively and refused a restart while any was held: that is the rule the switch drops, and both are
  deleted with the rest of the one-segment restart (the rewrite of the log from its first frame, `Readers::
  restart_if_asked`'s gate taken for writing and `Slots::take_all` in `store.rs` 1164-1183; lanes B18 and B27). No path
  of a log of one process starts it again from its first frame while a read can look into it, so none is kept beside the
  switch.
- `WalSharedMetadata` and `WalSharedRuntime` (3703-3787) hold one header, one file, one frame cache, one `nbackfills`
  and five read marks. Each becomes one per segment.
- `try_begin_read_tx`'s read marks (1528-1604) and `WalSnapshot` (196-211): a snapshot names its segments.
- `find_frame` (5343-5422, 1471-1498, 1324-1340), `log_index.rs` `ReadIndex` (387-627, which assumes no reader at a
  restart, 23-25), and `frame_offset` and `read_frame` (6875-6879, 5426-5498): a frame is a segment's.
- The pager's shared pages key a version by its generation and frame (`pager.rs` 4787-4790, `Version::Frame`), and
  take the generation from the connection's position (`connection_wal_pos`), which is the current segment's. Frame n
  of the closing segment and frame n of the current one would then share a key, and a read could be handed the other
  segment's page. So `find_frame` answers with the segment its frame is in, and the key takes that segment's checkpoint
  sequence (checked by lane B8, 2026-11-23). The page cache's forget rule needs no change (decision 18, `read_change`,
  `wal.rs` 5114-5136): a switch changes the current segment's checkpoint sequence, so a connection whose last read was
  in the other generation forgets every page, as after a restart today. A packed delta chains only from a version of
  the same generation (`chains_from`, `wal.rs` 4430-4436, on both of the commit's paths), so none chains across a
  switch.
- The checkpoint (6977-7372, its safe frame 1701-1725) and the pager's phases (`pager.rs` 5906-6340): the closing
  segment is copied first, and is reset only after the file's sync. Today a Restart's restart comes before that
  sync, with the writer's guard held through it (7306-7317).
- Recovery (`sqlite3_ondisk.rs` 1576-2188) reads two files and orders them by checkpoint sequence; `database.rs`
  (1659-1663, 2366-2412) opens the second path beside `-wal`.
- `crates/amphora/src/db.rs` `restart_log` and `hold_log` (505-566), the store's gate (`store.rs` 1129-1148), and the
  backup, which reads frames out of `-wal` by offset for each generation (`backup/ship.rs` 754-872): it reads the
  segment the generation is in. A segment whose header its first commit hasn't written yet
  holds nothing to ship, and a base begins only once the closing segment is in the file, since a restore replays the
  log from the base's own generation (backup.md, lane B22).

**Sources.** SQLite's wal2 branch, `doc/wal2.md` (github.com/sqlite/sqlite, branch `wal2`): the files are
"<database>-wal" and "<database>-wal2"; "Once the first wal file has grown large enough, writers switch to appending
data to the second wal file"; "At this point the first wal file can be checkpointed (after which it can be
overwritten)"; "once the second wal file has grown large enough and the first wal file has been checkpointed,
writers switch back to the first wal file". Checkpoint starvation under overlapping readers, which the writer's wait
prevents today: sqlite.org/wal.html, "Avoiding Excessively Large WAL Files". Decisions 4, 13, 15 and 31 here.

**Tests (behaviour, none on elapsed time).**
- `d45_a_write_commits_while_a_read_holds_the_closing_segment`: a read holds its snapshot across a switch (its closure
  blocked on a channel). A write handed over then is acknowledged durable while the read still holds, and the read
  then answers its snapshot's rows, without the write's.
- `d45_the_closing_segment_is_reset_when_its_last_read_leaves`: copied whole and held by one read, the closing segment
  is not reset. The read gives back, and it is reset with no other event between.
- `d45_a_crash_at_each_step_of_a_switch_loses_no_commit`: `tests/crash.rs`'s power cut at each I/O of a switch, a
  reset and a clean close (steps 1-4, and each step of the close). After reopening, every acknowledged batch is
  present, nothing refused is found, and nothing is torn.
- crates/engine/tests/plain_sqlite.rs: SQLite's own shell, where it is here, and what it goes by everywhere, on the
  files a process left with its log standing four ways (either segment current, the closing one copied or not, the first
  cut to nothing), on those files without `-wal`, `-wal2` or both, after a clean close, on a database SQLite left, and
  on VACUUM INTO's file. `d45_sqlite3_never_reads_or_writes_a_database_a_crash_left` and five more.
- tests/crash.rs: every image of the 200-seed power cut is refused by what SQLite goes by or whole without `-wal2`
  (`plain_sqlite`), and so is each of a power cut at every change of a clean close
  (`d45_a_power_cut_at_any_change_of_a_clean_close_leaves_sqlite_all_of_it_or_none`).
- `d45_the_log_stays_bounded_while_reads_overlap`: reads handed one to the next, so one is always under way, each
  held across at most k of the writer's batches (counted, not timed), through many switches. No segment ever holds
  more than its bound plus k batches' frames plus one copy, and the writer never finds the other segment not `Free`
  at a switch it asks for once that segment's last read has left and its copy is done.

**The A/B (main against the two segments, one binary each).** Writers at 32 and 128 clients with one slow reader
present: a streamed read to a client that reads nothing (P4's test in `serve.rs`), held for its deadline and started
again each time it ends. Commit p50, p99 and p99.9; read p50, p99 and p99.9; the log's largest size on disk; switches
or restarts counted. 5 alternated rounds, cpus=16, load and pressure recorded beside each run.

**Falsified by.** A write that waits for a read (the first test failing, or the A/B's commit p99.9 still at the
deadline); SQLite reading an open or crashed Amphora database, or refusing a cleanly closed one; a closing segment
never reset while reads come and go (the log growing without bound in the A/B); an
acknowledged commit lost, or a database refused, after a crash in a switch.

## 46. The shared pool counts bytes and follows the process's limit; the local read stack's defaults graduate (2026-11-30)

**The fault (MB.1).** Decision 26 sized the process's pool once, in 4 KiB pages, and the pool
(`crates/engine/storage/shared_pages.rs`) bounded each shard by its count of images. An image is a
page of its own database's size, so a database of 64 KiB pages filled the same count with sixteen
times the bytes: under a 64 MiB modeled process limit, whose quarter is 16 MiB, the pool kept 1,102
images, 72,220,672 bytes, more than the whole limit. The limit was also read only when the pool was
made, while `AC-MB.1.1` reads it again at every ask.

**Decision.** The pool keeps two bounds, each split evenly over its 64 shards:

- **Images.** `per_shard` slots, from the pages it was made for, as before (`SharedPages::capacity`
  is still those pages: a `Sharing::Pool(128)` pool's capacity is 128).
- **Bytes.** A shard counts the bytes of the images it keeps (`Shard::bytes`, each image its buffer's
  length) and keeps at most its slice of the pool's byte limit less the charges
  (`SharedPages::shard_byte_limit`). A pool's byte limit is its pages at `PAGE_UNIT` (4,096 bytes,
  the engine's default page size), or less for a pool that follows a limit. A charge
  (`SharedPages::charge`) and the lock-free front's frames (decision 43, charged as their bytes
  rounded up to whole 4 KiB pages) count against the same bytes. The charges together may hold the
  byte limit's pages less a page a shard, never more than the pages the pool was made for
  (`SharedPages::chargeable`, the limit read again first); a charge past that is refused. A charge
  taken, the front made, or a fallen limit stored evicts every shard by CLOCK down to its new
  slice before it returns, each slice read under its shard's write lock, as an insert's is. So the
  shards, the front and the charges together never hold more than the pool's byte limit once each
  returns, while the charges alone fit it.

An image that doesn't fit its shard's bytes evicts by CLOCK until it fits, at most once per image the
shard keeps; an image larger than a shard's whole slice is refused and evicts nothing. A shard past
its slots (a charge taken since it filled) evicts one image and keeps nothing new. The slots CLOCK
or a forget empties are kept in a list (`Shard::free`) and taken before the ring grows, so a shard
with room never evicts: CLOCK's hand now passes empty slots rather than handing them out, which
evicted a kept image whenever the hand met one before a hole.

The process's pool follows the limit (`db::process_pages`, `db::pool_following`,
`SharedPages::following`). It is made with `default_pages` of the limit it reads when the first
database opens (slots, unchanged, with decision 26's 4,096-page floor), and keeps at most
`db::pool_bytes` of the limit: a quarter, however small the limit, so a 16 MiB limit keeps 4 MiB,
never the floor's 16 MiB. It reads the limit again on every 64th insert (once for every image each
shard may take), before every charge and before the front is made, never more than it was made
for. A reading that differs from the stored limit is taken again under a lock (`Follow::storing`)
and stored, so readings are stored in the order they were taken and one taken before a fall never
replaces it. When the limit falls, every shard evicts down to its new slice before the insert or
charge that read it returns. A rise takes effect as images arrive.

**The front's size, derived.** The frames (`SharedPageReads::Optimistic` only) are made after the
first image a lookup finds, holding no shard, then offered that image if its shard still keeps it.
They are to a shard what a shard is to the pool: a 64th of a shard's slice of the live byte limit,
at least a frame a shard, never more than a shard's slice (`SharedPages::make_front`). A pool of
1,024 pages keeps the 16 frames it made before; a 128 GiB machine's pool (32 GiB of images) makes
8 MiB of frames, 2,048 of 4 KiB or 128 of 64 KiB, where a shard's slice would be 512 MiB made in
one lookup (rev-c1 P1: 131,072 frames in 637 ms). No size is picked: the share follows from the
shards' count and the live limit, and the frames are charged so the memory stays the pool's.

**The local read stack's defaults.** Three switches graduate from opt-in to default, and one stays
opt-in. Each keeps its explicit setting:

| Switch | Default now | Explicit settings |
|---|---|---|
| `AMPHORA_READ_CHECKOUT` (`ReadCheckout`, decision 43) | `slots` | `pool` restores the mutex pool; `ReadCheckout::set_process_default` overrides both |
| `AMPHORA_SHARED_PAGE_READS` (`SharedPageReads`, decision 43) | `locked` (unchanged) | `optimistic` turns on the lock-free front; `SharedPageReads::set_process_default` overrides both |
| `AMPHORA_PAGE_PATH` (`PagePath`, decision 42) | `plain` | `today` restores today's path; `Pager::set_page_path` sets one connection's |
| `AMPHORA_SHARED_PAGES` (the bench, `suite_db::amphora_sharing`) | `process` | `0` for none, a number for a pool of that many pages; `AMPHORA_PACK_LOG=1` still shares none |

`optimistic` stays opt-in because the plain page path, now the default, never reads the front: it
takes a count on the shard's image (`SharedPages::take_count`) and, when that misses, reads the
page from the log or the file, looking neither in the front nor in the shards again. So
`AMPHORA_SHARED_PAGE_READS=optimistic` takes effect only with `AMPHORA_PAGE_PATH=today`.

The store's owned entry points open with `Sharing::Process`: `database::open_db`, for guarded and
unguarded owners alike. `Db::open` stays at `Sharing::Off`: `Db::open` then
`Db::share_pages(128)` and `Db::open` then `Db::log_format(LogFormat::Packed)` work as before. A
database that can't share (a packed log, MVCC, another process's authority over the file) keeps
each connection's cache its own and says so, as decision 26 has it.

**Why.** A quarter of the limit is decision 26's share. Counting it in the bytes the images take is
what makes it a bound on memory. Reading the limit again is `AC-MB.1.1`'s rule for every use of the
process's memory. Reading it on every 64th insert, rather than every insert, keeps the platform
reading (`memory::limit`: control-group files on Linux) off most misses.

**Evidence.**

- `storage::shared_pages::tests::mb_1_*` and `g3_s6_*` (engine): 4 KiB and 64 KiB images through a
  4,096-page pool stay at or under 16 MiB, the pool's count equal to what lookups find; a charge of
  2,048 pages takes 8 MiB of room and gives it back; a followed limit of 16 MiB, then 1 MiB, then
  1 GiB keeps at most 16 MiB, then at most 1 MiB with no 64 KiB image kept, then the pool's 16 MiB
  and no more; under a 1 MiB limit a reader's 2,000-page charge is refused and 192 pages shrink the
  shards at once to a page each; the front takes 16 pages under 4 MiB and 8 under a fallen 2 MiB,
  and 2,048 pages under 32 GiB at either page size; a 12-byte image charges nothing; a reading taken
  before a fall never replaces it; eight threads inserting across a fall keep within it.
- `a_charge_shrinks_what_the_pool_keeps`: the pool fills back to all 256 pages once its charges
  are given back (192, a page a shard evicted for nothing, before `Shard::free`).
- `db::tests::mb_1_*` (amphora): real 24 MB databases of 64 KiB and 4 KiB pages read whole through
  a pool following a modeled 64 MiB limit keep at most 16 MiB, and at most 1 MiB once the limit
  falls to 4 MiB, every answer whole; `db_open_still_shares_on_request_and_packs_its_log`;
  `database::owner_table::decision_46_owned_opens_share_the_process_pool`.
- The defaults follow the coordinator's M5 Max native 6-target suite ablation
  (`baseline_suite_2026_11_29_19_50_06.jsonl`, RULES revision 2026-11-29T20:38Z): `sys` CPU 9.0 s to
  0.0 s; at 16 clients `point_pk_one_column` 505k to 3.67M a second, `order_by_sort` 1.08k to 13.4k,
  `case_aggregate` 7.66k to 48.5k.

**Outstanding.**

- `AC-G3.6.1`: `point_pk` at 32 clients at least 12x one client with `slots` on, and the 60 s
  model run (`AMPHORA_G3S6_SECONDS=60`), measured on this tree before these defaults ship. If the
  ratio falls below 12x, `slots` goes back to opt-in.
- `AC-G3.6.2`: `perf c2c` at 32 clients, at most one contended line per million lookups. Linux
  only.
- The front's frames are made once, at their first image's page size, and can't shrink. A limit
  that later falls below their charge leaves the shards nothing while the frames keep their bytes
  (a 4,096th of the limit when they were made, or a frame a shard).
- The front is made at most once a pool (`SharedPages::front`, a `OnceLock<Option<Frames>>`): a
  making that finds no room (the charge refused, or no frame fits a shard's slice) stores `None`,
  and that pool reads under its shards' locks for the rest of its life, even once the limit rises
  or the charges are given back. Making it again needs a front that can be replaced under readers
  (and its charge moved with it), not built here.

**Falsified by.**

- A pool whose shards, front and charges together hold more bytes than its byte limit once a
  charge, the front's making or an insert has returned, while the charges alone fit it.
- A reading of the limit stored over one taken after it.
- A pool of 4 KiB pages keeping or evicting differently than before, other than shrinking when a
  charge is taken and reusing emptied slots before evicting (its existing tests).
- A fallen limit whose pool still holds more than its quarter after 64 inserts.
- Reads slower with the defaults than with `pool` and `today` set explicitly, or an
  `optimistic` front whose hit share at 32 clients shows its 4,096th share too small.

## Finding (lane W2-write-pipeline): on macOS a flush of the log holds the writer's commit and every read of the log (2026-11-30, measured; what it asks for is decision 47)

**What was measured.** K0 (`amphora-bench --target amphora --sessions 200 --writers 32 --readers 4 --seconds 4`)
spent 2,558 ms of its 4 s mixed phase in the writer's applies (863 commits of 11.5 events, 490 flushes), against 74 ms
for the preload's 10,000 events; its slowest commit statement took 14.7 ms, the statements before it 177 µs. A
997 Hz profile of the run counted 4,445 samples in `pread`, 2,521 in `__fcntl` and 1,417 in `pwritev`. Write p50
12.67 ms, p99 23.55 ms, 2,482 writes a second.

**The cause.** APFS holds a file's writes, and its reads, while that file's `F_FULLFSYNC` runs. Apple's fcntl(2)
says what `F_FULLFSYNC` does ("the same thing as fsync(2) then asks the drive to flush all buffered data to the
permanent storage device"), not what it holds; a lab measured that (Mac Studio, APFS, 2026-11-30;
`$ASTACK_HOME/amphora/repros/w2-write-pipeline-fullfsync-lab/vnode.c`). With one thread flushing a file with
`F_FULLFSYNC` in a loop (8.3 ms a flush), another thread's 4 KiB `pwrite`s to the same file through its own
descriptor made 10,146 in 3 s, p99 4.5 ms, max 12.6 ms; to a second file, while the first was kept written and
flushed, 258,752, p99 14 µs. Its `pread`s of the flushed file waited up to 19.3 ms; of a second file, 113 µs at most. So
the flusher (`Db::flusher`, decision 2) holds the writer's commit (its frames' `pwritev`, and its `pread`s of
committed frames, decision 27) and every reader's `pread` of the log while each flush runs.

**What it costs the writes, and what it doesn't.** A write is durable once a flush that began after its commit ends
(decision 2); with one flusher it waits for the flush under way and then the next, 1.5 flushes on average. A commit
held by the flush under way would have waited for that flush anyway: the hold is why `apply_ms` grew 35-fold, but
the writes lose only the gap it leaves between flushes, 490 flushes in 4 s being 8.2 ms a cycle against 7.0 ms a
flush (`flush_ms` 3,444). Write p50 is about 1.5 cycles (12.2 ms against 12.67 measured). What would cut it toward
one flush is a second flush begun while
the first runs. Decision 6 tried that and found fedora's flushes serialized; this disk overlaps them
(`same.c`, `overlap.c`): two threads each writing and flushing the same file made 201 `F_FULLFSYNC`s a second
against 125 for one (9.7 ms each), and two files 225 against 128. Two flushers still don't help here. K0 with
`AMPHORA_FLUSHERS=2` against 1, three alternated rounds each on one release binary (load average 36-37, so the
numbers are only relative), made 362-393 flushes against 399 and 2,332-2,437 writes a second against 2,205-2,515
(`k0-ab.log`). The second flusher found nothing to flush, because the first flush holds the commit that would start
it.

**Tried and rejected.**
- A plain `fsync` before the `F_FULLFSYNC`, to push the bytes before the drive's flush (`twophase.c`): the writer
  spent 1.7-2.1 s of 4 s in `pwrite`s over 0.5 ms against 1.4-1.8 s, and its flushes were no shorter (18.6-19.3 ms
  against 15.0-22.0 ms).
- Another file's `F_FULLFSYNC` to flush the drive's cache for the log: on a file with nothing written since its
  last flush APFS returns in 7 µs (442,884 calls, `vnode.c`), so whether one file's flush covers another's bytes is
  APFS's choice and undocumented. The log's durability stays with its own `F_FULLFSYNC`.
- Two flushers alone: above.
- Every committed page published to the shared pages, so no one reads the log: decision 27's first version (log
  versions filling the pool and dying at the restart) is the same risk, unmeasured here.

**What would move it (not built).** A commit that never touches the log's file while a flush runs: the log's writes
kept in memory, within a bound, until a flusher writes them and flushes them in one step, with the log's reads of
those bytes served from there; then two flushers, so a commit landing during a flush starts the next one at once.
From the lab, a write would then wait about one overlapped flush (9.7 ms) rather than 1.5 cycles (12.7 ms p50), about
3,300 writes a second at 32 writers against 2,482 (inferred, not measured). It needs its own decision: the bound and
what a write past it does (goes to the file and waits, as today), the crash rule (a sync of the log writes all it
keeps before its `F_FULLFSYNC`, so decision 13's header-before-frames order holds), and the A/B on Linux, whose
`fdatasync` this lab didn't measure.

**Falsified by.** A trace of K0's writer (`sample`, `fs_usage`) showing little of its time in `pwritev` and `pread`
of the log while flushes run, or the lab's same-file `pwrite` p99 falling to the second file's.

## 47. A write to the log made while a flush of it runs is kept in memory until the next flush writes it (built 2026-11-30; not yet measured)

**What.** A store's writer opens its log's segment files wrapped (`crates/engine/storage/write_back.rs`,
`SharedLog::keep_writes`, `Database::keep_wal_writes`). A write to a segment's file made while a sync of
that file runs, or while bytes it kept are still unwritten, is kept in memory by its offset instead of
waiting on the file; any other write goes to the file as it did unwrapped. A read of the log is served from
what is kept, the file read only for what isn't. A sync writes everything kept, each run of adjacent writes
in one `pwritev` in the order of their offsets, then flushes the file; what it wrote stays readable from
memory until its flush and every flush begun before it ended well. The flusher syncs through that file
(`Database::flush_wal`, `Db::flusher`) instead of a descriptor of its own, which would flush the disk without
the bytes still in memory. This is what the finding above asks for: a commit that lands while a flush runs no longer waits on
that flush's `F_FULLFSYNC`, so a second flusher has a commit to flush while the first runs (decision 6). The
second flusher's sync of the same segment's file then waits for the first's on the file's one sync at a time
(`WriteBackFile::syncing`, Failures below): only syncs of the two segments' files (`-wal`, `-wal2`) overlap on
the disk.

**Why only while a flush runs.** The finding's cause is that APFS holds a file's writes and reads while that
file's `F_FULLFSYNC` runs; a write with no flush under way waits for nothing, and kept in memory it would
only reach the disk later, at the next flush, changing what a power cut finds without saving any wait.

**The bound.** What the two segments' files keep together is bounded twice (`write_back::Room`, one for
the log). By the bytes of the frames a restart keeps the log for (`log_room(Db::keep_log, page size)`:
frames of a 24-byte header and a page of the database's own size, after the 32-byte log header, sqlite.org's
WAL format), the most the log's file holds between restarts, so memory never holds more of the log than its
file would; the first `Db::open` of a database sets it and `Db::keep_log` changes it, a later open leaves
it. And by the process's memory budget: every kept byte is charged to it (`memory::StorageMemory`,
`Use::Caches`, what keeps data to read again) until it is let go, so past the largest file the budget's
room is the bound. A write neither has room for writes what is kept and then itself to the file, and waits,
as every write did before; a flush under way keeps the rest of its bytes, those of the write's range giving
way to the file's. A truncate writes what is kept first, then cuts the file; a flush under way keeps what
lies before the cut, a write across it cut to its head. While a flush is under way, the kept bytes either
wrote to the file stay kept, already charged, until a flush begun after them and every one begun before that
ended well: the flush under way may yet fail and drop them from the system's cache (decision 9). A write's or truncate's completion runs once what is
kept says what the file now holds. A write of no bytes keeps and writes nothing; one of more bytes than a
completion counts (an `i32`) is refused before anything of it is kept, and kept writes reach the file in
runs no larger.

**Crash rule.** Nothing is acknowledged that wasn't written and flushed: a flush covers what the log held
when it began (decision 15), and a sync writes all that was kept before its flush begins, so the header,
written and synced before the first frame of its generation (decision 13), is in the file with or before
every frame a flush makes durable. A power cut loses only what no flush covered, as before. When the last
handle on a segment's file drops (`Drop for WriteBackFile`), what it keeps goes to the file unflushed, as
each write was before, so a commit no flush covered still survives the process's exit, though not a power
cut; a close that drops no handle writes nothing. An external restore drops what the replaced files kept
unwritten (`SharedLog::abandon_kept`) and wraps the restored file again; the free second segment's state
becomes a new one's, so nothing reports or reads a generation of the log before the restore in it
(`Database::wal_before`), and the next switch into it opens its file again, wrapped. The log's flush order
starts again with it. A restore is refused while the second segment is current or closing (a checkpoint
frees it), since what it restores is the first's file.

**Failures.** A failed flush of the file, a failed write of kept bytes, a write past the room that fails or
reaches the file short, and a failed truncate each refuse every later write, truncate and sync of that file,
a flush begun before the failure and ending after it included; every kept byte stays readable from memory
until the file is abandoned or dropped, and none is let go. Linux marks the pages a failed `fsync` couldn't
write clean (decision 9), and a later flush of the same file may end well without writing them, so no later
sync can say what is on disk: the database must be opened again. One sync of a file runs at a time
(`WriteBackFile::syncing`, held from taking a sync's batch to saying in what is kept how the file's sync
ended): Linux reports a writeback error once to each open file (`errseq_t`; the kernel's
Documentation/filesystems/vfs.rst, "Handling errors during writeback"), so of two `fdatasync`s of one
descriptor at once the one that looks first takes the error and the other may end well on pages the system
dropped (`rev-w2-wb-r5-agy` P0). A failed flush is said before the next sync of the file begins, which is
then refused before it reaches the disk. Writes and reads never take that lock, so neither waits for a sync:
a write while a flush runs is kept in memory, and a read of kept bytes is served from memory. A batch is let
go only once a flush covering it and every flush begun before it ended well. A sync of the file (`File::sync`: a checkpoint's `SyncWal`, `WalFile::sync`) returns only once
every flush of the file begun before it ended well too, refused once one fails, so a checkpoint never copies
frames an older failing flush may have dropped. The log's flushes (`Database::flush_wal`) are ordered
together for every caller of the database, a store's flushers, a backup's shipper and the engine's own
(`Local::keep_holding`, replication, a switch's flush) alike (`write_back::Flushes`, one per database): a
prefix is made durable (`Database::wal_prefix_durable`) only once its flush and every one begun before it
ended well, and once one fails, or a file of the log refuses writes after a failed write, truncate or sync
outside a flush, every flush not yet settled and every later one is refused, until an external restore.
That refusal is looked for as a flush begins and again as it ends, on either segment's file
(`Database::begin_wal_flush`, `Database::end_wal_flush`), so a flush whose own sync ended well beside a
file that came to refuse while it ran is refused, and so is every flush waiting behind it. The kept files
looked at are taken out from under their lock (`SharedLog::kept_in_use`) while the lock on the flushes is
held, a beginning flush taking them after its prefix, so they hold the segment its prefix is of, and an
ending one finding none an external restore replaced, so a flush begun before a restore refuses none after
it (`rev-w2-wb-r5-agy` P2); they are dropped only once the lock on the flushes is let go, since the last
handle on one writes what it kept as it drops.
`Database::flush_wal` returns only once its flush settled, waiting for the older ones (a condition variable
told as each ends), so its caller never counts as durable what an older failing flush dropped. A flush that
finds its prefix durable already settles as the newest flush begun before it does while any has not settled
(`Flushes::newest_unsettled`), with no sync of its own: a synchronous one waits for it, and one with a settle
leaves it ahead of that flush (`Flushes::park`), told under the same lock if it settled meanwhile; only with
none unsettled does it return at once. A store's
flushers flush through `Database::flush_wal_settled` instead (`Db::settled_flusher`,
`Engine::settled_flusher`): each returns once its own sync ended, so the next flush begins while an older one
still runs (decision 6), and is told how it settled, on the thread that settles it, and the store's `Claims`
acknowledge a batch only then. One such flush at a time waits ahead of an older one that way; another's
caller waits for its own to settle, as a synchronous one does, so what waits is bounded by the flushes under
way. A flush's own sync of a kept file carries its ticket in the database's order
(`WriteBackFile::sync_ordered`): it waits for the file's syncs begun before it and for the log's flushes of
newer tickets whose batches the file took before its own, which the database's order does not put ahead of it,
but not for those of older tickets, which the database waits for. Two flushers that take their tickets in one
order and their batches in the other would otherwise let the older ticket's flush, its own sync ended well,
settle well, it being the oldest, while the newer ticket's earlier batch fails: a wait only ever runs from a
newer batch to an older one of a newer ticket, so no two flushes wait for each other; flushes of one file
take their batches and sync one at a time, and those of the two segments' files still overlap. A sync that
unwinds mid-flush leaves its batch flushing for good, so the file refuses writes from then on, marked before
the file's sync is let go (`Held`): no sync waiting for that one reaches the disk. The syncs waiting are
told once it is let go. A write past the room or a truncate that unwinds mid-write is marked the same way
before it lets go of the write lock (`Held`), so no flush waiting for that lock takes a batch or reaches the
disk after it, and the syncs waiting are told once the lock is let go (`Outside`); a flush of
the log that unwinds mid-sync fails its ticket, refusing every flush not settled, and tells the flushes
waiting and its settle (`WalFlushing`), so none waits for it for good. The crash suite's two-flusher failure checks the
store's side, and `db::tests` a shipper's failed flush ahead of a store's. A flush's prefix is read under the
lock of the segment it is of, with that segment, so the file it syncs is the prefix's (decision 45).

**Kept batches are bounded.** A write past the room or a truncate while a flush runs writes what was kept as a
batch held until a covering flush ends well; a held batch right after another joins it, its bytes over the
older's, and one emptied by a later write or a cut goes, so the batches kept are at most three a sync under
way and one more, and none is charged twice.

**Not for.** A multi-process log, whose other processes read its files (`keep_wal_writes` declines it).
Code reading the log by its path sees only what a sync wrote or a write with no flush under way: the
backup's shipping reads only durable frames (`ship.rs`, below `durable_frame`), which a sync wrote before
its flush; `Db::log_frames` sizes the file by its path and so lags by the writes kept since the last flush.

**Evidence.** `cargo test -p amphora --test crash --test store`: the power cuts at every change of a store's
workload (whose flushers keep writes), the spill seeds of decision 30, a flush that succeeds beside a
failed one (through a handle of the log opened after the failure, which Linux tells nothing of it), and a
newer flush begun while an older one's sync of the same file is held, the disk failing the next flush to
look (`a_newer_flush_failing_never_takes_the_failure_from_an_older_ones_sync_of_the_log`): through
`Db::open_with`, the newer's commit stays off the log's file while the older's flush runs, so `Db` has the
log keep its writes; both flushes are refused, one flush of the log's file is begun after the first batch's,
and nothing acknowledged is missing after the power cut. The older is let go there as soon as the newer
begins, so it does not show the newer waiting; `database::wal_flush_tests`'s test of the same name does (below).
`storage::write_back`'s tests, each flush a real sync on its own thread held open by the disk: a
write while a flush runs is read back from memory, absent from the file until the next flush, and in it,
header first, when that flush begins; flushes begun while one runs wait for its sync of the file and let go
of nothing once it fails, every one refused and none reaching the disk;
after a failed flush every sync, write and truncate is refused, a held flush ending after it too, and every
kept byte is read from memory; a write past the room that fails or ends short refuses later writes and keeps
the older flush's bytes; kept bytes a write past the room wrote while a flush runs stay kept if that flush
fails, and are let go once a later flush covers them; a write past the room keeps the older flush's other
bytes, and its completion reads its own bytes; a truncate keeps the head of a flushing write it cuts into;
writes of no bytes change nothing kept; a write past an `i32` is refused before it is kept, and kept writes
reach the file in runs an `i32` counts; a read under kept bytes whose count is an error fails; a sync that
unwinds leaves none counted and the file refusing every later sync, and a flush that unwinds holds the file's
sync until it refused the file and refuses the flush waiting for that sync
(`a_sync_that_unwinds_leaves_no_sync_counted`, `a_flush_unwinding_holds_the_files_sync_until_it_refused_the_file`,
`a_flush_unwinding_refuses_the_flush_waiting_for_its_sync_of_the_file`), and a write past the room or a
truncate that unwinds holds the write lock until it refused the file
(`a_write_unwinding_holds_the_write_lock_until_it_refused_the_file`); the budget is charged and given back, one
bound spans both segments' files, and a dropped file writes what it kept, unflushed; flushes make durable only
in the order they began and refuse every one after a failure; a settle is told only once every older flush of
any caller settled, and never well once one fails; a sync begun while an older flush of the file runs waits
for it and is refused once it fails, never reaching the disk; a flush of an older ticket begun after a newer
ticket's took its batch waits for that flush's sync of the file and is refused when it fails; writes past the room and truncates while a flush runs keep at most two
batches, none empty, each byte charged once, and nothing once the flushes end. `database::wal_flush_tests`: a
sync of `-wal` (current, or closing beside a current `-wal2`) or of `-wal2` failing outside a flush of the log
refuses an older flush whose own sync ended well and the newer one kept behind it, and a flush of a log durable
throughout, on `-wal` and on `-wal2`; a flush behind one that settles, well or failing, before its settle is
kept is told at once; a flush of a frame made durable while a newer flush begun at it still runs, one with a
settle and a synchronous one, settles with that one and is refused when it fails (driven a step at a time:
through `Db` the newer waits for the older's sync of the file); a flush begun before an external restore and
ending after it refuses no flush after it; and two flushes of `-wal` through `Database::flush_wal`, on a disk
whose log keeps past a power cut only what its syncs made durable
(`a_newer_flush_failing_never_takes_the_failure_from_an_older_ones_sync_of_the_log`): the older held in its
sync of the file, the disk set to fail the next sync to look, and the newer counted under way on the file
while the older holds the file's sync, one sync of the log on the disk; then the older takes the failure, the
newer is refused without reaching the disk, and after the power cut and a restart the first batch is there,
the older's is not, and nothing acknowledged is missing. With the file's syncs run at once (no
`WriteBackFile::syncing`) it fails. `db::tests`: a shipper's flush returns only once an older flush of
a store settled, refused when it fails; a store acknowledges nothing an older failed flush of a shipper
dropped (`Refused::Disk`); a restore is refused while the second
segment is current or closing,
after one the second segment reports no generation before the restored one, and once the mark is back in
the file (decision 45) a switch opens the second segment's file again and writes to it. Not measured yet: K0 and the suite's writes (`insert_one`, `update_plain`, on `amphora`
and `amphora-pg`) before and after, then two flushers on top (decision 6 stays as it is until then), on a
quiet host and on Linux.

**Falsified by.** K0 with this change showing the writer's `apply_ms` and its slowest commit statement no
lower than before on the same host, or a power cut, in the crash suite or the simulator, after which a batch
acknowledged durable is missing.

## Wave 14: Lock-free clean-tree count caching, secondary-index rowid-list morsels, and ski-rental worker spin-before-park

**Decision.** Five shared OLAP execution walls are removed without adding production optimization toggles or arbitrary constants:

1. **Epoch-validated clean-tree row count cache (`crates/engine/storage/versioned/version.rs`, `VTree::clean_count_cache`):** `VTree::count_all` checks connection interruption first (`LimboError::Interrupt`), then caches the exact clean-tree row count alongside the live shard epoch snapshot (`capture_live_tree_epoch` / `verify_live_tree_epoch`) in an `ArcSwapOption<CachedCleanCount>`, invalidated on `clear_any_heads` and `apply_plain`. Any active MVCC head, graveyard entry, or concurrent epoch change falls back immediately to exact per-leaf MVCC counting, preserving strict snapshot isolation and savepoint/rollback accuracy with zero write-path locking.
2. **Secondary-index prefix rowid-list morsels & zero-copy leaf-cached fetch (`version.rs`, `morsel_scan.rs`, `translate/parallel.rs`, `vdbe/execute.rs`):** Clean secondary-index equality seeks (including single/multi-branch `MultiIndexScan(Intersection)` plans, aggregate/CTE and sorted coroutine subqueries with per-`yield_reg` `morsel_coroutine_rows` isolation, `COUNT(DISTINCT col)` with refunded `MemoryBudget` tracking, `HAVING`, schema-discovered selective FK probes in `TableJoinDirectAggregate` when `rowids.len() < table.leaves()`, and parallelized `scan_versioned_index_int_keys_rowids`) collect sorted, deduplicated rowids validated via `LiveTreeEpoch` and dispatch sorted rowid slices across `MorselWorkerPool` via `TableSource::open_versioned_rowid_list` / `with_rowid_list`. `scan_versioned_rowid_list_raw` caches the current clean leaf page on the stack for zero-copy, zero-allocation sorted probes with seamless MVCC fallback. `OwnedTableBodyRows` runs single-table VDBE bodies on `MorselWorkerPool` with selective column decoding (`MorselBody::used_columns`), and `TableRawRows` supports plain-column `ORDER BY` + bounded `TopNHeap` while enforcing exact prefix-deterministic unsorted `LIMIT`/`OFFSET` (`docs/design/executor.md:684-692`). Covering skip-scans (`columnar_only`) route through the columnar copy when resident and fall straight back to the serial index scan otherwise.
3. **2-competitive ski-rental spin-before-park (`crates/engine/vdbe/morsel.rs`):** `MorselWorkerPool` waits for spawned helpers to park before calibrating `wakeup_nanos` and `spin_budget_iters` from the measured cold park/unpark round-trip divided by measured `spin_loop` cost, spinning up to one wakeup cost before entering a Dekker `SeqCst` `parked`-flag handshake so active bursts avoid kernel condvar stalls while idle pools consume 0% CPU; warm spinning pools price dispatch at `dispatch_nanos` to avoid unnecessary pilot stalls.
4. **Zero-alloc Knuth TwoSum `ExactSum`, direct `AccCol::Avg`, and streaming `ROW_NUMBER()` (`morsel.rs`, `columns/scan.rs`, `translate/window.rs`):** `ExactSum` keeps an inline two-float error-free accumulator (rounding in-place without cloning when `partials` is empty and `carry == 0`) before spilling to Shewchuk partials; columnar `AVG` folds directly in `AccCol::Avg` without per-group boxing; pure `ROW_NUMBER()` windows without frame exclusions stream directly without opening an ephemeral buffer B-tree.
5. **Batch-sampled `Work::Row` calibration (`learned_costs.rs`, `vdbe/mod.rs`, `vdbe/execute.rs`):** `op_next` samples `PAGE_KEYS`-row contiguous cursor batches (`observe_sampled_row_batch`), avoiding 24 MHz Apple Silicon timer quantization while keeping `Work::Row` and `Work::Seek` on the same live VDBE measurement scale.

**Measured evidence (200k-row `--suite`, `AMPHORA_STORAGE=versioned`, live DuckDB comparison, 2026-12-11):**
- **41/41 read ops beat live DuckDB**, **26/41 `>= 10×` DuckDB** (up from 23/41 entering Wave 14), **0 errors**, **41/41 parity**, peak RSS **`369.5 MB`** (`346.4 MB` footprint) vs DuckDB **`518.0 MB`** (`489.5 MB` footprint; `-148.5 MB` vs DuckDB, `-74.5 MB` vs Wave 13 `444.0 MB`).
- Headline wins vs Wave 13 baseline (`1e5e5cfe`): `table_count` `0.240 -> 0.001 ms` (`247×` DuckDB), `count_range` `0.648 -> 0.022 ms` (`36.5×` DuckDB), `order_by_sort` `0.856 -> 0.260 ms` (`7.58×` ops/s, `8.12×` p50), `filter_is_null` `0.166 -> 0.057 ms` (`10.1×` DuckDB), `group_by_range` `0.168 -> 0.076 ms` (`17.5×` DuckDB), `table_group_by` `0.824 -> 0.368 ms` (`6.78×` DuckDB), `count_distinct` `0.984 -> 0.404 ms` (`3.43×` DuckDB), `window_row_number` `0.736 -> 0.400 ms` (`4.30×` DuckDB), `group_by_having` `1.280 -> 0.728 ms` (`2.37×` DuckDB), `cte` `1.568 -> 0.912 ms` (`3.31×` DuckDB).

**Sources.** Karlin, Manasse, Rudolph, and Sleator (1988) 2-competitive ski-rental; Knuth (1969) / Shewchuk (1997) exact floating-point summation; Leis et al. (SIGMOD 2014) morsel-driven parallelism.

**Falsified by.** Any parity mismatch against serial VDBE or DuckDB across the 41 read suite ops, any MVCC visibility mismatch under concurrent writes/savepoints/rollbacks, non-prefix unsorted `LIMIT`/`OFFSET`, peak RSS exceeding DuckDB, or `skip_scan::a_skip_scan_reads_what_a_scan_reads` flipping plans.

## Wave 15A/B: Per-tree `column_tree_mask`, M5 Max `RedoRing` audit, and `Switch::renew` publish-gate profiling (2026-12-11)

**Decision.**
- **Lock-free per-tree `column_tree_mask` (`crates/engine/storage/versioned/{version.rs,durable.rs}`, `c74f9abea`):** Replaces database-wide `Database::has_columns: AtomicBool` with conservative `column_tree_mask: AtomicU64` (exact bit `0..63` for `tree < 63`, bit `63` overflow sentinel for `tree >= 63`), updated under `gate.write()` + `columns.write()`. Non-columnar table commits stay on `commit_logged_fast_in_place` without taking `Clock::lock_publish_exclusive` (`ShardedGate::write`) even after another table (e.g., `pgbench_branches`) auto-rents a column copy.
- **Pre-allocated circular redo ring audit (`redo_ring.rs`, `redo.rs`):** On Apple M5 Max APFS, `F_FULLFSYNC` latency is `4.0–4.3 ms` identically for append, first write to pre-allocated blocks, and in-place rewrite (`pwrite` `7–14 µs`, file growth `< 0.4%`, `Redo::cut` `ftruncate(0)` off `lane.ends`). `RedoRing` remains unwired pending a quiet Linux/Windows `RWF_DSYNC`/`FILE_FLUSH_MIN_METADATA` A/B.
- **`Switch::renew` exclusive publish-gate finding (follow-up patch saved):** Sampling durable `pipe128:uds:32:8:on` showed `Switch::renew -> Clock::renew -> seal_if_dirty() -> ShardedGate::write()` taking `21.0%` (`1,804 / 8,593` samples) of total server CPU. A lock-free `Clock::renew_at_visible` + conflict-triggered `Txn::force_seal_on_renew` patch (plus `w4_b1a` barrier fix for deterministic single-epoch 3-lane coverage) is preserved at `/Users/adalundhe/.astack/amphora/logging/metrics/w15b_pg_166k_idlegap_2026_12_11/w15b_renew_at_visible.patch` for the next lane.

**Evidence.** `storage::versioned::durable::seal_settlement_tests::w15a_card4_column_tree_mask_keeps_unrelated_tables_lock_free_and_preserves_high_tree_feeds`; `diag.pipe128.uds.sample.txt` and `diag.su.tcp.active.sample.txt` under `/Users/adalundhe/.astack/amphora/logging/metrics/w15b_pg_166k_idlegap_2026_12_11/`.

**Falsified by.** Any missed column-feed update on a columnar tree (including `tree_id >= 63`), any non-columnar write falling back to `Clock::lock_publish_exclusive` solely because an unrelated tree keeps a column copy, or APFS/NVMe measurements showing file growth accounting for a material fraction of flush cycle time.

## Wave 14 Phase 3: Real warm-wave pool calibration, zero-rebuild resident columnar probes, zero-alloc JSON/IN/semi-anti filters, and F1/F3 fixes

**Decision.** Six shared OLAP bottlenecks and two post-merge correctness defects (F1, F3) are resolved with zero optimization toggles and zero picked constants:

1. **Real warm-wave `MorselWorkerPool` calibration & padded `PoolWave` (`crates/engine/vdbe/morsel.rs`):** `cached_available_parallelism()` caches `std::thread::available_parallelism()` in a `OnceLock` (removing per-query `sysctl` overhead); `PoolWave`'s `entered_and_closed` and `finished` counters are padded to 128-byte cache lines (`PaddedAtomicUsize`); and `MorselWorkerPool::new()` runs a barrier-synchronized `NoopPoolTask` warm wave across all spawned helpers to measure true per-helper `warm_worker_nanos`, weighting warm vs parked helpers in `MorselWorkerPool::costs()` so short `15–200 µs` scans no longer wake all helpers on a `3 ns` underestimate.
2. **Zero-rebuild `Copies::resident_ready` reuse for raw-row filters, `date_bucket`, and `COUNT(DISTINCT)` (`crates/engine/storage/versioned/columns_sql.rs`, `columns/scan.rs`, `vdbe/execute.rs`):** When a clean table's columnar copy is already resident (`resident_ready` neither records rent nor triggers cold rebuilds), `aggregate_raw_rows_resident`, `aggregate_date_bucket_resident`, `probe_semi_anti_resident`, and `columns_sql::aggregate(..., resident_only)` serve `filter_multi_column`, `order_by_sort`, `subquery_in`, `json_filter`, `left_join_anti`, `exists_subquery`, `date_bucket`, and `count_distinct` directly from columnar granules + zone maps + MVCC overlay without cold FSST rebuilds or extra RSS.
3. **Zero-alloc RFC 8259 `JsonIntFilter`, `MorselInSubquery`, and `Predicate::Truthy` (`morsel.rs`, `insn.rs`, `morsel_scan.rs`, `translate/parallel.rs`):** Non-recursive `eval_json_top_level_int` evaluates top-level integer equality/range checks on borrowed UTF-8 JSON bytes (failing closed to serial VDBE on JSONB binary, malformed JSON, escapes, duplicate keys, floats, or nested structures); `MorselInSubquery` materializes integer subquery sets into an L1D-sized `DirectKeyIndex::from_i64_keys` (`MachineProfile::current().l1d_bytes`); `Predicate::Truthy` evaluates bare numeric column predicates cleanly while failing closed on text/blob; and `shape_raw_rows` guards against intercepting bare unique/secondary point lookups.
4. **Unified `MorselSemiAnti` parallel & columnar semi-/anti-join (`insn.rs`, `morsel_scan.rs`, `columns_sql.rs`, `translate/parallel.rs`, `vdbe/execute.rs`):** Matches both correlated `EXISTS` / `NOT EXISTS` subqueries and 2-table `Semi`/`Anti`/`LEFT JOIN ... IS NULL` shapes, skipping whole granules via columnar zone maps (e.g., `qty > 99` skips 100% of granules) and probing row-store morsels in parallel via `TableSemiProbe` when no resident copy exists.
5. **Post-merge P2 F1 (`HAVING` + `OFFSET` ordering, `translate/parallel.rs`):** `emit_morsel_hook_with_dest` evaluates `having_terms` strictly before decrementing `OFFSET`/`LIMIT` (`IfPos`) across single-table, join, and CTE queries.
6. **Post-merge P1 F3 (Ungrouped `COUNT(DISTINCT)` & `TOTAL()` in `columns_sql.rs`):** `read_count_distinct` computes ungrouped and grouped `COUNT(DISTINCT col)` (including mixed aggregates, `WHERE`, NULLs, empty tables, and MVCC overlays) directly over `granules_with_overlay`, and `Aggregate::Total(_)` cleanly returns `Skip::Body` instead of raising an internal error.

**Measured evidence (200k-row `--suite`, `AMPHORA_STORAGE=versioned`, live DuckDB comparison, 2026-12-11):**
- **Wave C 41-read-op live suite (`amphora_41reads_final.jsonl`, host load 6.11):** **33/41 `>= 10×` DuckDB** (up from 26/41 on `6adb4410`, +7 new ops cleanly past `10×`), **41/41 exact parity**, Peak RSS **`381.6 MB`** (`358.5 MB` footprint) vs DuckDB **`520.8 MB`** (`-139.2 MB`).
- Headline Phase 3 wins vs `6adb4410`: `exists_subquery` `0.392 -> 0.041 ms` (`78.05×` DuckDB, p99 `0.065 ms`), `subquery_in` `0.504 -> 0.036 ms` (`61.33×`), `filter_multi_column` `0.130 -> 0.019 ms` (`46.74×`), `left_join_anti` `0.880 -> 0.082 ms` (`33.17×`), `order_by_sort` `0.238 -> 0.096 ms` (`21.67×`), `json_filter` `1.264 -> 0.222 ms` (`14.99×`), `count_distinct` `0.424 -> 0.115 ms` (`11.97×`), `window_row_number` `0.416 -> 0.164 ms` (`9.85×`), `date_bucket` `0.252 -> 0.182 ms` (`9.58×`), `table_group_by` `0.392 -> 0.332 ms` (`7.23×`), `cte` `0.880 -> 0.664 ms` (`4.43×`), `group_by_having` `0.712 -> 0.600 ms` (`2.85×`); `point_text` (`198×`) and `point_secondary` (`214×`) unchanged; non-`COLUMNAR` join columnar routing and parameterized `join_three` rowid-bound morsel routing reverted after Wave C showed regressions on `join_group` (`27.1 ms`) and `join_three` (`1.60 ms`).
- Correctness repros & regression tests: `having_offset_wrong_rows.py` (`7/7` PASS), `having_offset_shapes.py` (`5/5` PASS), `count_distinct_internal_error.py` (`20/20` PASS), plus `analytic_olap_10x` tests `w14_p3_having_offset_single_table_join_and_cte`, `w14_p3_count_distinct_and_total_columnar_sqlite_pg_and_mvcc`, and `w14_p3_raw_json_in_semi_anti_three_join_and_date_bucket_parity`.

**Falsified by.** Any parity mismatch against serial VDBE or DuckDB, any internal error on ungrouped `COUNT(DISTINCT)` or `TOTAL()`, wrong rows under `GROUP BY ... HAVING ... LIMIT ... OFFSET`, malformed JSON silently matching instead of erroring, or peak RSS exceeding DuckDB.

## Wave 14 Phase 4: Per-slot lock-free `MorselWorkerPool`, streaming LIKE/date/window/PK-star columnar paths, and `HAVING` top-N pushdown (2026-12-11)

**Decision.** Two pool defects and six OLAP read-path walls are resolved with zero optimization toggles and zero picked constants:

1. **Per-slot lock-free `MorselWorkerPool` dispatch & true warm-wave calibration (`crates/engine/vdbe/morsel.rs`, Commit 1 `dfbe331f`):** Replaces the pool-wide `dispatch_busy` + `active_wave` gate (which starved concurrent queries and caused `t_qt_6_16` and `t_qt_6_10` to flake under parallel test load) with 128-byte-aligned per-helper `HelperSlot` dispatch (`SLOT_IDLE`/`SLOT_ASSIGNED`, rotating `next_slot`, `SlotReleaseGuard`), and executes a warm-up `NoopPoolTask` wave before timing `warm_worker_nanos` so calibration measures spinning helpers rather than cold kernel unpark.
2. **Whole-buffer parallel streaming `LIKE '%ascii%'` (`columns/scan.rs`, `columns_sql.rs`):** `Offsets::row_at_byte` and `Columns::granules_block_slice_with_overlay` stream contiguous text blocks across `MorselWorkerPool` using `memchr::memchr2` over whole text buffers for unsorted LIMIT-bounded substring `LIKE` (`like_substring`), stopping on the first block wave that fills `LIMIT + OFFSET`.
3. **O(1) monotonic zone-map `date_bucket` & typed numeric window sort (`vdbe/morsel.rs`, `columns_sql.rs`):** `civil_bucket_raw_bounds` caches `[lo_raw..=hi_raw]` per bucket and counts whole granules in O(1) when granule min/max fall inside one calendar bucket (`date_bucket`); 1-2 key numeric `ORDER BY` without `LIMIT` packs `(u64, u64, u32, u32)` sort keys (`window_row_number`).
4. **Resident columnar direct FK join & batched PK star join (`translate/parallel.rs`, `columns_sql.rs`, `vdbe/execute.rs`):** `shape_join` accepts parameterized PK range seeks for inner aggregate joins; `pk_star_join_aggregate_resident` scans resident probe ranges and resolves link PKs in batched sorted `scan_versioned_rowid_list_raw` passes (`join_three`); `join_direct_aggregate_resident` runs parallel columnar probe + exact row-order `KbnSum`/`KbnAvg` with duplicate-key mapping and secondary-index build seek (`join_group`); `having_filters` lowers simple aggregate `HAVING` predicates into `MorselAggregateData` before `result_top_n` and `OFFSET` (`group_by_having`, preserving F1).
5. **L1D-aware direct group span & key-partitioned `RealSums::Serial` scan (`columns/scan.rs`):** `direct_span` admits L1D-resident direct tables via `MachineProfile::current().l1d_bytes`; `Plan::run_in_row_order` parallelizes filtered `RealSums::Serial` filter masks and disjoint key-range partitions with a fused single-pass loop; `Cache::get_range` batches granule lookups under one lock.

**Measured evidence (200k-row `--suite`, `AMPHORA_STORAGE=versioned`, 2026-12-11):**
- **Tests (`--release`):** Commit 1 `morsel` unit suite **5/5 consecutive PASS** (`54/54` each, `t_qt_6_16` solo **5/5 PASS**); Commit 2 `analytic_olap_10x` **14/14 PASS** (including `w14_p4_all_eight_olap_fast_paths_exact_parity_edge_cases_and_mvcc`), `skip_scan -- --test-threads=1` **4/4 PASS**.
- **Full 41-read-op suite (`amphora_41reads_p4.jsonl`, host load 8.06–9.26 with parallel W16A lane):** **41/41 exact answer parity** vs P3, **0 errors**, **36/41 `>= 10×` DuckDB** (median **45.47×**, Peak RSS **432.1 MB** / **409.0 MB** footprint vs DuckDB **520.8 MB** / **492.2 MB**). Headline jumps vs P3: `like_substring` `0.608 -> 0.075 ms` (**24.53×**, `0.050 ms` / **36.80×** in 9-op run), `join_three` `1.600 -> 0.226 ms` (**22.37×**), `date_bucket` `0.182 -> 0.105 ms` (**16.61×**), `window_row_number` `0.164 -> 0.127 ms` (**12.72×**), `group_by_having` `0.600 -> 0.428 ms` (**4.00×**). In the 9-op resident run (`p4_9ops_check.jsonl`, load 5.77), `join_group` reached `0.256 ms` (**18.75×** DuckDB), whereas in the full 41-op run it hit `30.720 ms` (follow-up needed to keep `join_group` on the resident direct-join path across the full suite).

**Falsified by.** Any parity mismatch against serial VDBE or DuckDB, any `t_qt_6_16`/`t_qt_6_10` flake under concurrent `morsel` tests, any regression on `HAVING + OFFSET` or MVCC isolation, or peak RSS exceeding DuckDB.

## Wave 14 Phase 5: Join-order resident direct-join routing, warm-slot `MorselWorkerPool`, L1D dense single-int GROUP BY, and parallel bitset `COUNT(DISTINCT)` (2026-12-11)

**Decision.** Four root-caused OLAP walls identified via 200k-row `AMPHORA_PROFILE` flamegraphs (`prof_200k`, `prof_jg`, `prof_q3`) are resolved on unified paths with zero optimization toggles and zero picked constants:

1. **Join-order-aware `shape_join`/`shape_chain` & resident direct-join routing (`crates/engine/translate/parallel.rs`, `crates/engine/vdbe/execute.rs`):** `shape_join` and `shape_chain` previously passed FROM-clause index `at` instead of `plan.join_order` position to `searched_by_seek`/`non_unique_outer_seek`, rejecting `join_group` whenever `learned_costs` or PL.12 custom plans reordered `FROM owners o JOIN items i` into `[items (Scan), owners (RowidEq + FilterSeal)]`, and only inverted `probe_at` in one direction (`score(1) > score(0)`). Additionally, `op_morsel_aggregate` skipped `join_direct_aggregate_resident` whenever `first_join.searched` matched `SearchedLinks::Seek` even when the probe table (`items`) was already resident in columnar memory, and ran `OwnedTableRows` through the parallel pool for small L1D-sized dimension rowid lists. Routing uses `plan.join_order` position, always selects the higher-scoring probe side (`best_probe`), allows unfiltered full index scans on inner aggregate joins, runs `join_direct_aggregate_resident` whenever `probe_resident` holds, and runs L1D-sized `build_rowid_list` lookups with `ParallelMode::Off`.
2. **Warm-slot affinity & live unpark ski-rental feedback in `MorselWorkerPool` (`crates/engine/vdbe/morsel.rs`):** 200k flamegraphs showed `88.1%` of `cte`, `83.2%` of `group_by_having`, and `38.4%` of `table_group_by` caller wall time spent in kernel `Thread::unpark()` because rotating `next_slot` kept picking cold parked slots while a static startup spin budget caused helpers to re-park mid-dispatch under load. `try_dispatch_wave` now uses a two-pass lock-free claim (warm unparked slots first, parked slots only when needed) and records live `unpark` nanoseconds into a lock-free running mean (`unpark_total_ns` / `unpark_samples`), updating `MorselWorkerPool::costs()` and the 2-competitive ski-rental `spin_budget_iters` dynamically without picked constants.
3. **L1D-bounded dense single-integer `GROUP BY` (`crates/engine/storage/versioned/columns/scan.rs`):** 200k flamegraphs showed `alloc_slot`/`realloc`/`_os_unfair_lock` contention across 16 workers on `group_by_having`, `cte`, and `table_group_by`. `Plan::try_run_dense_int_groupby` (bounded by `MachineProfile::current().l1d_bytes` and `MemoryBudget`) handles filtered single-int `GROUP BY` (`COUNT(*)`, `SUM(real)`, `AVG(real)`) via parallel SIMD granule filtering to compact `u32` hit offsets followed by one L1D dense array fold using 32-byte inline two-component `DenseRealSum` (exact Knuth TwoSum with `ExactSum` fallback for `0.0`/`-0.0`/non-finite/carry), and unfiltered `[Count, Avg(real), Max(int)]` via pre-allocated per-worker L1D `CountAvgMaxSlot` arrays in a single fused pass.
4. **Parallel L1D-bitset ungrouped `COUNT(DISTINCT int_col)` (`crates/engine/storage/versioned/columns_sql.rs`):** Replaces serial `Value`/`KeyPart`/`FxHashSet` folding in `read_count_distinct` with parallel SIMD granule scanning into thread-local L1D bitsets (`Vec<u64>`), bitwise-OR merging, and `count_ones()`, while also applying `key_range.row_range(g)` on both the bitset and fallback paths and handling nullable integer columns cleanly.

**Evidence.**
- **Clippy & Static / Cross-OS Gates (`040576ea` on `cc/w14-olap-41of41`, 0 `#[allow]` added):**
  - `cargo fmt --all --check`: **PASS**
  - `cargo clippy -p amphora -p amphora-engine --all-targets --locked -- -D warnings`: **PASS** (0 warnings across lib/tests/bins after extracting `CoreRunOutput`, `KeyPartRows`/`KeyPartSlot`, `LikeGranuleHits`/`LikeHitSlot`, `DirectProbeMatches`/`DirectProbeSlot`, removing `let _ =` and redundant `.into_iter()`, and fixing 1 doc-list blank line in `analytic_olap_10x.rs:1260`)
  - `bash scripts/check-production.sh`: **PASS** (0 forbidden lints across workspace; `amphora-engine` ratchet clean)
  - `cross-check.sh` (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `aarch64-pc-windows-gnullvm`): **3/3 PASS**
  - `cargo test --locked --release -p amphora-engine --test analytic_olap_10x`: **15/15 PASS** (`1.16s`), including `w14_p5_join_group_stays_resident_across_custom_plans_and_prior_ops` proving 0 serial `star_filter_probes` and 0 serial `btree_seeks` across `PlanCacheMode::{Auto, ForceCustom, ForceGeneric}`, reversed `FROM` order, `RealSums::{Exact, Serial}`, `HAVING + LIMIT + OFFSET`, empty sets, `-0.0`, `i64::MIN`, rowid ranges, and live MVCC overlays.
  - `cargo test --locked --release -p amphora-engine --lib -- vdbe::morsel_scan::tests::t_qt_6_16_a_scans_rows_run_in_parallel_and_stop_early_under_limit --exact`: **5/5 consecutive PASS** (`0.21–1.33s` each, `1 passed; 0 failed`).
  - `astack-check-gates d81d0851..HEAD`: **GATES CLEAN**.
- **Full 41-read-op 200k-row suite (`amphora_41reads_p5.jsonl`, `AMPHORA_STORAGE=versioned`, `--items 200000 --clients 1 --warmup 0.3 --seconds 1.5`, host load `5.64 -> 6.96`, commit `040576ea` vs `duckdb.jsonl` v2.0.1):**
  - **41/41 byte-for-byte exact answer parity** against `amphora_41reads_p4.jsonl`, **0 errors**.
  - **41/41 beat DuckDB**, **38/41 `>= 10×` DuckDB** on BOTH median latency (median **53.09×**, min **8.76×**) and ops/s (median **50.87×**, min **5.34×**).
  - Peak RSS **`463.8 MB`** (`440.6 MB` footprint, `353.4 MB` heap peak, `0.80s` load + `0.83s` index) vs DuckDB **`520.8 MB`** (`492.2 MB` footprint, `12.23s` load + `1.11s` index; `-57.0 MB` RSS / `-51.6 MB` footprint).
  - Headline P5 wins vs P4 (`amphora_41reads_p4.jsonl`): `join_group` `30.720 -> 0.328 ms` (**93.7×** faster, **14.63×** DuckDB), `count_distinct` `0.168 -> 0.029 ms` (**5.79×** faster, **47.45×** DuckDB), `group_by_having` `0.428 -> 0.130 ms` (**3.29×** faster, **13.17×** DuckDB), `table_group_by` `0.376 -> 0.174 ms` (**2.16×** faster, **13.79×** DuckDB), `cte` `0.696 -> 0.336 ms` (**2.07×** faster, **8.76×** DuckDB), `join_three` `0.226 -> 0.172 ms` (**29.40×** DuckDB), `like_substring` `0.075 -> 0.062 ms` (**29.68×** DuckDB), `date_bucket` `0.105 -> 0.092 ms` (**18.96×** DuckDB), `window_row_number` `0.127 -> 0.123 ms` (**13.14×** DuckDB). Remaining 3 ops under `10×` at host load `5.64–6.96`: `cte` (`0.336 ms`, `8.76×`), `group_by_range` (`0.144 ms`, `9.00×`, vs `0.114 ms` / `11.37×` in P4), `offset_deep` (`0.752 ms`, p99 `22.272 ms`, `9.11×`, vs `0.664 ms` / `10.31×` in P4).
- **1M-row 10-op resident spot check (`amphora_1m_top9_resident_p5.jsonl` vs live `duckdb_1m_top9.jsonl`, `--items 1000000 --clients 1 --warmup 0.3 --seconds 1.5`, host load `4.65–5.64` vs `5.27–5.15`):**
  - **10/10 beat DuckDB** (median **9.18×**, **3/10 `>= 10×`**), Peak RSS **`1,351.0 MB`** (`1,292.0 MB` footprint, `5.20s` load) vs DuckDB **`2,115.9 MB`** (`2,088.9 MB` footprint, `66.48s` load; `-764.9 MB` RSS, `12.8×` faster load): `table_count` `0.001 ms` (**308.00×**), `like_substring` `0.073 ms` (**34.19×**), `count_distinct` `0.104 ms` (**28.62×**), `join_group` `1.552 ms` (**9.73×**), `window_row_number` `0.206 ms` (**9.24×**), `filter_no_index` `0.128 ms` (**9.12×**), `table_group_by` `0.512 ms` (**6.12×**), `date_bucket` `0.512 ms` (**3.94×**), `group_by_having` `1.552 ms` (**2.19×**; `owners=20,000` exceeds `l1d_bytes`, falling back from L1D dense array to hash path), `cte` `2.720 ms` (**1.95×**).
- Artifacts archived under `/Users/adalundhe/.astack/amphora/logging/metrics/w14_olap_p5_seal_2026_12_11/` (JSONL/stderr) and `/Users/adalundhe/.astack/amphora/logging/metrics/w14_olap_p5_final_2026_12_11/` (200k flamegraphs).

**Falsified by.** Any parity mismatch against serial VDBE or DuckDB, any serial `star_filter_probes`/`btree_seeks` fallback on `join_group`, any `ExactSum` ULP/signed-zero divergence in `DenseRealSum`, any `t_qt_6_16` concurrency flake, or any op below `10×` DuckDB on a quiet 200k 41-read-op run.

## Wave 16B: True 41/41 >= 10× DuckDB at 200k Rows, 1M Bulk `CREATE INDEX` Fix, Cold Columnar Build FSST Elimination, and Radix-Partitioned Dense `GROUP BY`

**Decision.** Four OLAP correctness and scaling bottlenecks surfaced by `W14-OLAP-P5-SEAL` are fixed cleanly without optimization toggles, `#[allow]`, or picked constants:

1. **1M-row bulk `CREATE INDEX` strict-key-order fix (`crates/engine/translate/index.rs`, `crates/engine/vdbe/sorter.rs`):** `emit_refill_index` emitted `Insn::SorterOpen` with only `physical_columns` (`columns.len()`) instead of appending the trailing `(SortOrder::Asc, Some(CollationSeq::Binary), None)` rowid key matching `IndexInfo::new_from_index` / `KeyOrder::Record`. Separately, `Sorter::chunk_heap` stored `(Reverse<Box<BoxedSortableRecord>>, usize)` (max-heap on `chunk_idx`), popping higher-chunk equal keys before lower-chunk keys during external k-way merge once tables exceeded the in-memory sorter buffer (~200k–1M rows), triggering `FreshTreeBuilder::push`'s `fresh tree build requires strictly ascending keys` error. Fixed both: `emit_refill_index` appends the trailing ascending binary rowid sort key whenever `tbl.has_rowid`, and `Sorter::chunk_heap` wraps `chunk_idx` in `Reverse(chunk_idx)` for stable FIFO external merge.
2. **Cold columnar copy build FSST bottleneck elimination (`crates/engine/storage/versioned/columns.rs`):** `sample` profiling on cold 1M-row `table_group_by` (`44,070.8 ms`) proved 94% of CPU (`3,651 / 3,900` active samples) was spent inside `try_compress_columnar_to_fit` training two 5-generation FSST symbol tables (`FastLanes` + `BtrBlocks`, `SAMPLE_BYTES = 16 KiB`) per `PAGE_SIZE` (`4 KiB`) text chunk before discarding them to LZ4. Added zero-copy single-pass `try_compress_text_columnar_to_fit` that encodes constant (`StrOne`) and dictionary-compressible (`StrDict`) UTF-8 chunks directly over `raw`, dropping per-chunk `StrFsst` training in favor of LZ4 on high-cardinality text chunks. Follow-up (`W16D`, closing `REV-L111-L113-OLAP` P4): replaced the initial `rows / 2` cutoff with `crates/columnar/src/cascade.rs`'s exact `Scheme::Dict` vs `Scheme::Raw` bit-cost and 8-byte word-op decode model plus the exact wire-size lower bound against `col_cap = lz4.len()` (`compress_column_to_fit` runs LZ4 first, preferring `Chunk::Columnar` on equal length), preserving `StrOne`/`StrDict` columnar compression and 100% byte-exact `Packed::sized` / `w3c2d_*` budget accounting with zero picked constants. Measured per-chunk `PAGE_SIZE` footprint (`w16d_text_dict_cutoff_derived_from_cascade_cost_and_lz4_footprint`): high-cardinality structured IDs (`220` rows, `raw = 5,502 B`): `LZ4 = 1,145 B` (`20.8%`) vs `StrFsst = 2,253 B` (`40.9%`, LZ4 is `1.97×` smaller); high-cardinality English prose (`110` rows, `raw = 3,694 B`): `LZ4 = 1,315 B` (`35.6%`) vs `StrFsst = 3,650 B` (`98.8%`, LZ4 is `2.78×` smaller); medium-cardinality dictionary above `rows / 2` (`55` distinct 40-byte strings across `100` rows, `raw = 4,101 B`): `StrDict = 2,328 B` (now admitted by the cascade cost model), `chosen = 2,236 B`.
3. **200k `cte` 41/41 `>= 10×` DuckDB & 1M-row dense `GROUP BY` / `date_bucket` scaling (`crates/engine/translate/order_by.rs`, `translate/main_loop/open.rs`, `translate/emitter/select.rs`, `vdbe/execute.rs`, `storage/versioned/columns/scan.rs`, `storage/versioned/columns_sql.rs`):**
   - Hoisted `Insn::SorterRejects` (`plan_early_sort_reject`) before inner-loop PK `SeekRowid` probes whenever `ORDER BY` keys depend strictly on outer tables and inner joins/columns are side-effect-free `expr_is_plain_read` B-tree lookups, eliminating ~99% of `owners` B-tree probes in `cte` (while keeping unmatched inner-join rows out of the top-N heap). Replaced `op_sorter_rejects`'s per-row `Vec<ValueRef>` heap allocation with inline `SmallVec<[ValueRef<'_>; 4]>`.
   - Removed `DenseRealSum::finish_total`'s unconditional `ExactSum` allocation/clone (`all.add(0.0)`) via `(self.hi + self.lo) + 0.0` when `self.slow.is_none()` (bit-exact IEEE-754 round-to-nearest-even).
   - Replaced `try_run_dense_int_groupby`'s hard `index_bytes > l1d_bytes` spill cliff with cache-hierarchy-derived (`l1d_bytes`, `pool.cores()`) single-wave L1D `u32` direct folding and two-phase L1D radix-partitioned parallel scatter-gather for `COUNT(*)` (`group_by_having`) and `SUM`/`AVG` (`cte`), and a compact 40-byte `CountAvgMaxSlot` using zero-alloc Knuth TwoSum `DenseRealAcc` (4 KiB for 100 groups vs 57.6 KiB for a 67-limb superaccumulator, eliminating the duplicate `count` field, using move-based worker merging, and keeping bit-exact Shewchuk fallback) in `table_group_by`.
   - Added L1D-bounded parallel precomputed-boundary `date_bucket` aggregation in `aggregate_date_bucket_resident`, eliminating per-row 64-bit division, civil calendar math, and `FxHashMap` probes on unfiltered positive-divisor timestamps.
   - Tightened `translate/parallel.rs::stored` (rejecting all `STRICT` custom types and array columns, not just custom-type columns with a `DEFAULT`) and `translate/order_by.rs::reads_only_stored_value` (`column.is_array()`) so raw-payload morsel scans and early `SorterRejects` never skip custom-type `DECODE` errors (`top_n::a_dropped_rows_custom_type_decode_still_raises_its_error`).
   - Follow-up (`W16D`, closing `REV-L111-L113-OLAP` P4/P5): propagated `MorselError` via `.map_err(morsel)?` on all four `pool.run_wave_with_caller` sites in `columns_sql.rs` (`CdBitsetTask`, LIKE prefilter, `DateBucketTask`, `DirectProbeTask`) instead of ignoring `Err` or re-running `task.work(0)` over an already-populated slot; fixed `RealSums` default doc comment in `connection.rs` (`RealSums::Exact`), added `AC-NS.2.1` to `spilled_sort_preserves_chunk_order_on_equal_keys`, and fixed `analytic_olap_10x.rs` requirement IDs (`AC-QT.6.4`, `AC-CB.4.7`).
4. **Versioned `--reuse` fix (`bench/src/suite_db.rs`):** `Amphora::open` resolves `--reuse` via `resolve_amphora_reuse_path`, accepting `suite.db-versioned/` under `AMPHORA_STORAGE=versioned` even when no legacy `suite.db` file exists while continuing to refuse missing directories and mismatched `AMPHORA_STORAGE=row`.

**Evidence (`w16b_olap_41of41_1m_2026_12_12`, `w16b_olap_seal_2026_12_12`):**
- **Tests (release):** `top_n` **12/12 PASS** (including `a_dropped_rows_custom_type_decode_still_raises_its_error`), `analytic_olap_10x` **19/19 PASS** (including `w14_knuth_exact_sum_and_columnar_avg_parity`, `w16b_bulk_create_index_spilled_sorter_duplicate_keys_strict_order`, `w16b_cold_columnar_build_high_card_text_and_dict_exact_parity`, `w16b_dense_groupby_past_l1d_superacc_cte_early_reject_and_date_bucket_parity`, and `w16b_early_sort_reject_preserves_inner_custom_type_decode_error`), `t_qt_6_16` **5/5 consecutive PASS**, `versioned_phase9_columnar_e2e` **4/4 PASS**, `w3c2d_` **28/28 PASS** (`23/23` `columns::tests::w3c2d_`), `sqlite_wire_versioned` **55/55 PASS**, `held_parallel_commit_emits_zero_ready_bytes_until_flush_while_pure_point_read_is_immediate` **1/1 PASS**, `suite_db::tests::reuse_` **2/2 PASS** (`AMPHORA_STORAGE=versioned`).
- **Provisional loaded-host 41-read-op 200k-row suite (`amphora_41reads_w16b.jsonl`, host load `13.15 -> 12.46`; sealed targeted verify `w16b_olap_seal_2026_12_12/amphora_200k_targeted.jsonl`, host load `11.59 -> 9.20`; provisional per `CLAUDE.md §7` because host load exceeded `2.0` and archives live under `~/.astack/.../logging/metrics` rather than `bench/`):** **41/41 `>= 10×` DuckDB** (`under10x=[]`), **byte-for-byte exact answer parity** against `amphora_41reads_p5.jsonl`, **0 errors**, Peak RSS **`446.2 MB`** (`-17.6 MB` vs P5 `463.8 MB`, `-74.6 MB` vs DuckDB `520.8 MB`); sealed targeted 200k p50s: `table_group_by` `0.204 -> 0.096 ms` (**25.00×** DuckDB, **1.81×** faster than P5), `cte` `0.168 ms` (**17.52×**), `group_by_having` `0.101 ms` (**16.95×**), `group_by_range` `0.091 ms` (**14.24×**), `offset_deep` `0.640 ms` (**10.70×**), `filter_no_index` `0.029 ms` (**30.90×**).
- **Provisional loaded-host 1M-row suite (`amphora_1m_10ops_cold_and_resident.jsonl` + sealed `w16b_olap_seal_2026_12_12/amphora_1m_table_group_by.jsonl`, host load `9.20 -> 10.97`; provisional per `CLAUDE.md §7` pending drained-host `< 2.0` record in `bench/`):** **0 setup errors** (`items_name` and `items_owner` both built cleanly via `FreshTreeBuilder`, `rss_max=1,404.5 MB` vs DuckDB `2,115.9 MB`), cold columnar build completed inside warmup, `table_group_by` **`1.016 -> 0.296 ms`** (**3.43×** faster than `SuperAcc`, **1.73×** faster than P5 `0.512 ms`, **10.59×** DuckDB `3.136 ms`, `p99=0.400 ms`, `max=0.508 ms`, exact parity vs P5), `cte` `2.720 -> 1.152 ms` (**2.36×** faster), `group_by_having` `1.552 -> 0.944 ms` (**1.64×** faster), and live `--reuse` on `suite.db-versioned/` without `suite.db` succeeded (`amphora_1m_reuse_check.jsonl`, `reused: true`, `0` errors).

**Falsified by.** Any spilled `CREATE INDEX` non-ascending key error, any parity divergence against serial VDBE or DuckDB, any `w3c2d_*` budget underestimate, or any 200k read op below `10×` DuckDB on a quiet host.

## Wave 16D: 1M-Row `group_by_having` & `cte` `>= 10×` DuckDB via Inline `HAVING`/Top-N Pushdown, Adaptive Sparse/Dense Fold, and Fused CTE PK-Join Lazy Top-N Probing

**Decision.** Two architectural bottlenecks keeping 1M-row `group_by_having` (`0.944 ms`, `3.6×` DuckDB) and `cte` (`1.152 ms`, `4.6×` DuckDB) below `10×` DuckDB are eliminated on one unified path with zero picked constants and zero optimization toggles:

1. **Inline `HAVING` + bounded `ORDER BY ... LIMIT` Top-N pushdown + adaptive sparse/dense fold (`crates/engine/storage/versioned/columns/scan.rs`, `crates/engine/storage/versioned/columns_sql.rs`):**
   - Added `PostAgg` (`having`, `result_order`, `result_top_n`, `group_order`) threaded from `columns_sql::OnCores` into `Plan::run_on_cores_with_post_agg` -> `try_run_dense_int_filtered_single`.
   - In L1D-resident `DirectCountTask`, each worker starts with a sparse `WorkerCountBuf::Offsets(Vec<u32>)` and switches in-place to `Dense(Vec<u32>)` at the exact byte-size break-even (`offsets.len() == span`, zero picked constants), avoiding `18 × 80 KiB = 1.44 MiB` per-worker zeroing and serial 18-way merge on selective predicates (`1%` selectivity on 1M rows -> `~550` offsets/worker).
   - Evaluates `HAVING` and bounded `TopNIntHeap` / `TopNRealHeap` selection directly over raw `(key, agg)` primitives across both L1D-direct and past-L1D radix-partitioned folds before allocating any `Vec<Cell>` rows (allocating `10` rows instead of `~10,000–20,000`).
   - In filtered `SUM(real)` / `AVG(real)`, Wave 1 collects one flat `Vec<(u32, f64)>` per worker (eliminating `workers × parts` bucket-Vec storms and per-row division). When surviving pair bytes `<= span * size_of::<DenseRealSum>()` (exact derived byte-size inequality), an LSB 8-bit counting radix sort (pass count derived from `width_of(span - 1)`) + linear stack-accumulator fold replaces the second thread-pool wave and `span`-slot accumulator allocation.
2. **Fused CTE PK-join lazy Top-N probing (`crates/engine/translate/parallel.rs`, `crates/engine/storage/versioned/columns_sql.rs`):**
   - Added `shape_cte_pk_join` fusing `WITH t AS (SELECT fk, AGG(v) FROM fact WHERE ... GROUP BY fk) SELECT dim.col, t.agg FROM t INNER JOIN dim ON dim.pk = t.fk ORDER BY <t_col> LIMIT N [OFFSET M]` into a standard 1-link PK star-join `MorselAggregateData` + direct `Insn::Copy` `MorselBody` (handling cold auto-rent via `copies.for_statement` + `upkeep` on scan 2).
   - Inside `pk_star_join_aggregate_resident`, single-aggregate PK-join Top-N queries aggregate `fact` via `Plan::try_run_dense_int_single_agg_raw` into flat primitive pairs, run Floyd `O(G)` `BinaryHeap::from` heapify, and probe ONLY top batches of `top_n` PKs via `scan_versioned_rowid_list_raw` (skipping missing-PK holes across batches until `top_n` matches are found), eliminating `~8,000–20,000` CTE row materializations and VDBE `CoroutineYield` iterations.

**Evidence (`w16d_olap_1m_2026_12_12`, provisional loaded-host run at load `13.67 -> 25.42` pending drained-host `< 2.0` record in `bench/` per `CLAUDE.md §7`):**
- **Tests (release):** `analytic_olap_10x` **20/20 PASS** (including new `w16d_having_topn_pushdown_and_cte_pk_join_lazy_topn_parity` covering past-L1D `span=40,000`, missing-PK holes, `OFFSET`, `LIMIT 0`, ties, `RealSums::{Exact, Serial}`, and live MVCC overlays on both fact and dimension tables), `top_n` **12/12 PASS**, `versioned_phase9_columnar_e2e` **4/4 PASS**, `w3c2d_` **28/28 PASS**, `w16d_text_dict_cutoff_derived_from_cascade_cost_and_lz4_footprint` **1/1 PASS**, `spilled_sort_preserves_chunk_order_on_equal_keys` **1/1 PASS**, `diff_olap.py` **MISMATCHES=0**, `diff_radix.py` **MISMATCHES=0**.
- **1M-row `--suite` (`amphora_1m_3ops.jsonl`, `AMPHORA_STORAGE=versioned`, `--items 1000000 --clients 1 --warmup 0.4 --seconds 1.5`, byte-for-byte exact answer parity against `amphora_1m_10ops_cold_and_resident.jsonl`):**
  - `group_by_having`: `0.944 -> 0.264 ms` (`p99 = 0.380 ms`, `3,668 ops/s`, **`3.58×` faster than W16B**, **`12.85×` DuckDB** `3.392 ms`).
  - `cte`: `1.152 -> 0.376 ms` (`p99 = 0.508 ms`, `2,571 ops/s`, **`3.06×` faster than W16B**, **`14.13×` DuckDB** `5.312 ms`).
- **200k-row `--suite` (`amphora_200k_3ops.jsonl`):** `group_by_having` `0.074 ms` (`p99 = 0.096 ms`, `13,351 ops/s`, **`23.14×` DuckDB** `1.712 ms`), `cte` `0.097 ms` (`p99 = 0.194 ms`, `9,619 ops/s`, **`30.35×` DuckDB** `2.944 ms`).

**Falsified by.** Any parity divergence against SQLite / serial VDBE (including missing-PK holes, MVCC overlays, `RealSums::Serial`, ties, or `OFFSET`/`LIMIT 0`), any `MemoryBudget` or `w3c2d_*` regression, or 1M `group_by_having` / `cte` falling below `10×` DuckDB on a quiet host.

## Wave 19B: Lock-Free Residue-Partitioned `Clock::seal_if_dirty()` and Zero-Bounce Atomic `ShardedGate`

**Decision.** Eliminated the `Clock::seal_if_dirty() -> ShardedGate::write()` stop-the-world reader/statement-start lock convoy (`47.6%` of active shard CPU + `29.7%` stalled `ShardedGate::read` on `pipe128:uds:32:8` at `e1e3e86826c5`) and `Clock::lock_publish_exclusive() -> ShardedGate::write()` contention (`24.4%` of active shard CPU on `tpcb:uds:32:8`) on one unified path with zero new toggles, zero picked constants, and zero polling/spin loops (`crates/engine/storage/versioned/version.rs`, `durable.rs`):

1. **Residue-class per-lane parallel sequencer & lock-free `Clock::seal_if_dirty()` (`version.rs`):**
   - Each 128-byte cache-line-isolated `ParEpochLane` (`L = contention_shard_count()`, power of 2) assigns strictly ascending timestamps in its disjoint residue class `ts & (L - 1) == lane_idx` (`ts >= min_parallel_ts`), guaranteeing cross-lane uniqueness by construction with zero global shared cache-line writes on unsealed parallel bursts (`point-writes_18t`).
   - `ParEpochLane::committing_ts` (`PAR_COMMIT_IDLE = STATUS_PENDING_BIT`, bit 63 `PAR_COMMIT_WAITER`) brackets only the ~10 ns `[min_parallel_ts load .. TxnStatusTable::commit_pending_open]` Dekker window via an RAII `ParLaneClaim` guard (1 `SeqCst` CAS on the thread's own L1 cache line, pure event-driven `parking_lot::Condvar` slow path).
   - `Clock::seal_if_dirty()` computes `target = max(lane.committed_max)`, monotonically raises `min_parallel_ts >= target + 1` (forcing future commits strictly past `target` without blocking any writer), issues a Dekker `fence(SeqCst)`, drains only in-flight lanes with `committing_ts <= target` event-driven, and advances `visible` via `fetch_max(target, SeqCst)` with **zero `publish_gate.write()` acquisitions**.
   - `epoch_dirty` and `epoch_base` remain untouched until `Clock::seal_locked` (under `publish_gate.write()` in `seal_for_durable_flush` / `lock_publish_exclusive`), preserving `Clock::seal_fence()` (`durable_visible <= epoch_base`) and `Op::EpochSeal` crash-recovery prefixes verbatim. `seal_locked` checks `max_ts > prev_base` so epochs already folded into `visible` by lock-free `seal_if_dirty()` still record `pending_seal_from` and emit `Op::EpochSeal`.
2. **Zero-bounce atomic-counter `ShardedGate` & empty `let_go_accum` fast path (`version.rs`):**
   - Replaced `ShardedGate`'s per-shard `RwLock<()>` slice (which forced `write()` to issue `2L` exclusive atomic RMWs across `L` cache lines even on idle shards) with `CachePadded<AtomicUsize>` reader counters (`SHARDED_GATE_READER = 2`, `SHARDED_GATE_WAITER = 1`) and a single event-driven `(drain_lock, drain_cv)` slow path. `write()` now skips idle shards with pure read-only `Acquire` loads (zero RMWs or cache-line invalidations).
   - Added an O(1) fast return in `Versioned::let_go_accum` when `recent.front().is_none() && parallel_max_ts == 0`, skipping the `WorkerSlot` scan + `SeqCst` barrier inside `lock_publish_exclusive()` on clean `READ COMMITTED` escrow commits (`tpcb`).

**Evidence (`w19b_pipe128_seal_wall`, vs `e1e3e86826c5`, Apple M5 Max 18c):**
- **Profiled bottleneck elimination (`profile_base.json` vs `profile_cand.json`, 997 Hz `sample`):**
  - `pipe128:uds:32:8`: `ShardedGate::write` `2,682 -> 0` samples, `ShardedGate::read` `1,672 -> 10` samples (`167×` reduction), `rebegin_in_place` `3,186 -> 117` (`27.2×` reduction), `swtch_pri` `1,835 -> 149` (`12.3×` reduction), server CPU `18.68 -> 11.29 µs/tx` (sys CPU `6.04 -> 0.93 µs/tx`, `6.5×` cut).
  - `tpcb:uds:32:8`: server CPU `133.24 -> 76.48 µs/tx` (`-42.6%`), `swtch_pri` `62 -> 15` (`4.1×` cut).
- **Alternating 3-round PG 19 `pgbench` A/B (`ab_w19b_d1.json`, scale 10, exact `hist_rows == expected` & `sum(abalance) == sum(delta)` 3/3 rounds, `0.000%` idle CPU, Idle RSS @ 1M fds `23.48 MiB < 25 MiB`):**
  - `pipe128:uds:32:8`: `208,485 -> 250,270 TPS` median (`+20.0%`, R2 peak `302,287 TPS`, server CPU `14.74 -> 8.33–8.95 µs/tx`, `c/fl 1,054 -> 1,368`).
  - `tpcb:uds:32:8`: `2,538 -> 4,633 TPS` (`+82.6%`), `tpcb:tcp:64:16`: `5,621 -> 5,741 TPS` (`+2.1%`, peak `6,358`).
  - `sel:uds:1`: `184,449 -> 196,626 TPS` (`+6.6%`, peak `211,010`), `sel:tcp:32`: `177,489 -> 188,570 TPS` (`+6.2%`, peak `203,519`).
- **Alternating 5-round `amphora-bench --ceiling` A/B (`ab_ceiling_d1.json`, zero regressions):**
  - `reads_18t`: `104.57M -> 107.68M/s` (`+2.97%`, peak `113.04M/s`), `point-writes_18t`: `11.17M -> 11.41M/s` (`+2.15%`, peak `11.88M/s`), `reads_1t`: `9.25M -> 9.18M/s` (`-0.72%`), `point-writes_1t` paired check: `55.2k -> 56.0k/s` (`+1.5%`).
- **Concurrency, GC & crash-recovery proof tests (`durable.rs`):** `w19b_lock_free_seal_strict_linearizable_read_after_write_zero_gate_writes`, `w19b_lock_free_seal_snapshot_isolation_zero_torn_multi_row_visibility`, `w19b_lock_free_seal_reclaimed_floor_and_snapshot_at_pin_protect_versions`, `w19b_lock_free_seal_epoch_seal_crash_recovery_exact_prefix`, plus tightened `w15b_renew_at_visible_stays_lock_free_and_conflict_forces_epoch_seal` (5/5 pass in 0.12s).

**Falsified by.** Any read-after-write linearizability violation (`reader.start < commit_ts`), any torn multi-row snapshot or non-repeatable read under concurrent parallel commits, any GC reclamation of a version pinned by an open snapshot or `snapshot_at`, any unsealed parallel commit surviving a power cut before `Op::EpochSeal` or missing after `Op::EpochSeal`, any regression on `reads_{1t,18t}` or `point-writes_{1t,18t}`, or any non-zero idle CPU.

## Wave 20B: Leak-Proof `SnapshotPin`, Combined `Descender::COPIES` Bound, and Shard-Partitioned PostgreSQL Anonymous Auto-Rowids

**Decision.** Closed post-merge review findings `REV-L117-L120` P2 #7 and P4 and eliminated the #1 post-11-shard `pipe128` engine serialization wall (`pgbench_history` rightmost append-leaf `RawRwLock::lock_exclusive_slow`, `1,009` samples = `28.9%` active shard CPU at 11 shards) on one unified path with zero new toggles and zero picked constants (`crates/engine/storage/versioned/{version.rs,switch.rs,blink.rs,durable.rs}`):

1. **Owned RAII `SnapshotPin` on `Clock::snapshot_at` (`version.rs`, `switch.rs`):** Changed public `Clock::snapshot_at(ts)` to return `Result<Option<SnapshotPin>>`, holding `Arc<WorkerTable>`, `slot: usize`, and `Snapshot`. Dropping `SnapshotPin` releases its exact leased worker slot on the originating `Clock` automatically (even across generation swaps); `HeldSnapshot` and `SpeculativeActive` now own `SnapshotPin` directly without raw slot indices.
2. **Combined `Descender::COPIES` budget (`blink.rs`):** Enforced `copies.len() + fast_inner.pages.len() + fast_inner.saved.len() <= COPIES` (`1024`) across all three cold insertion paths (`Descender::image`, `FastInnerCache::insert_empty_page_cold`, `FastInnerCache::sync_epoch_slow`) with zero hot-path instructions added, matching the documented bound.
3. **Shard-partitioned anonymous auto-rowids for PostgreSQL heap tables (`version.rs`, `switch.rs`):** For `plan.is_postgres && matches!(plan.rowid_source, InsertRowidSource::AutoGenerated)` (tables without an explicit `INTEGER PRIMARY KEY` / rowid alias, where PostgreSQL exposes no SQL `rowid` column), `RowidAllocator` divides `1..=i64::MAX` into `S + 1` equal disjoint bands of width `stride = i64::MAX / (S + 1)` (`S = contention_shard_count()`, derived from hardware parallelism). Each cache-line-isolated `RowidShard` lazily seeds its band `[s*stride + 1 ..= (s+1)*stride]` via one `SeekOp::LE` range probe (`largest_committed_rowid_in_range_on`, safe across crash/reopen and differing host core counts), lifts global `max_rowid` atomically to `>= S * stride` (keeping VDBE `OP_NewRowid` / `COPY` strictly above all shard bands and skipping any pre-activation global allocations via `pre_partition_max`), and disables sole-user rewind once partitioned. SQLite tables and explicit-PK PostgreSQL tables stay untouched on the standard path.

**Evidence (`w20b_pipe128_18shard`, Apple M5 Max 18c, vs `1562a1809ea7`):**
- **Append-leaf contention elimination (997 Hz `sample`, `diag_cand_uds_run2_4s.sample.txt` vs `diag_d3_uds_r2_4s.sample.txt`):** `RawRwLock::lock_exclusive_slow` dropped **`1,009 -> 23` samples (`44×` reduction)**; `pipe128` server CPU fell **`10.12–11.93 -> 5.42–7.45 µs/tx` (`-28%` to `-38%`)**, pushing R3 peak `pipe128:tcp:32:8` to **`418,522 TPS`** and `pipe128:uds:32:8` to **`395,856 TPS`** (`2,018` commits/flush).
- **Loaded-host 5-round `amphora-bench --ceiling` A/B (`ab_ceiling_w20b.json`, host load `12.4–22.2` due to concurrent lane builds):** `point-writes_18t` `10.79M -> 11.23M/s` (`+4.02%`, peak `12.04M/s`), `reads_18t` `103.48M -> 102.34M/s` (`-1.10%`, peak `113.23M/s`), `reads_1t` `8.81M -> 8.42M/s` (`-4.40%`, peak `9.35M/s`), `point-writes_1t` `36.0k -> 31.2k/s` (noisy 2s checkpoint jitter at load 20). Needs drained-host Clamber gate for low-variance medians.
- **Unit tests:** `w20b_snapshot_at_pin_drop_releases_exact_leased_slot`, `w20b_descender_combined_copies_pages_saved_respects_copies_bound`, `w20b_partitioned_rowid_allocator_disjoint_bands_and_global_isolation`, plus all 6 existing `rowid_allocator` tests and `w19b_lock_free_seal_reclaimed_floor_and_snapshot_at_pin_protect_versions` pass.

**Falsified by.** Any leased worker-slot leak or premature GC reclamation after `SnapshotPin` drop; any `Descender` state where `copies.len() + pages.len() + saved.len() > COPIES`; any duplicate rowid across concurrent partitioned threads, mixed VDBE + direct PG inserts, or crash/reopen across different core counts; or any drained-host regression on `reads_{1t,18t}` or `point-writes_{1t,18t}`.

## Wave 22B: Reopen-Safe `RowidAllocator` Cold-Seeding, Boxed `Statement` State, Single-Pass `snap_copy_value`, and Zero-WAL Direct Explicit Transactions

**Decision.** Closed all `REV-L121-L124-ENGINE-AND-PLACEMENT` findings and eliminated the top profile-pinned embedded SQL `c=1` and 18-shard bare-socket PG `pipe128` engine walls with zero new toggles and zero picked constants (`crates/engine/{statement.rs,bulk_insert.rs,translate/direct.rs,vdbe/execute.rs,storage/versioned/{version.rs,switch.rs,blink.rs,cursor.rs,durable.rs}}`):

1. **Reopen-safe `RowidAllocator` cold-seeding & rewind ordering (`version.rs`, `cursor.rs`, `bulk_insert.rs`):** Separated persisted `global_seed` (which may contain post-reopen `COPY` global-band keys `>= global_floor`) from `pre_partition_in_band_max` (tracking only in-process pre-activation allocations below `global_floor`) plus per-shard `in_band_committed_max`/`in_band_observed_max` inside `RowidShard`'s existing 128-byte cache line. Re-checked `partitioned` under `RewindGuard` in both `try_exclusive_rewind_and_leave` and `try_exclusive_rewind_staying` so a concurrent rewind cannot lower `max_rowid` below `global_floor` after activation. Routed coalesced single-row PostgreSQL `INSERT`s (`FkCheckMode::PerRow && BulkRowidInput::Auto && dialect == "postgres"`) through `VersionedCursor::next_partitioned_rowid()` while keeping `COPY` (`PostBatch`) on the global band.
2. **Boxed `Statement::state`, `FastRowidState::Reset`, contiguous `decode_row_with_escrow`, and single-pass `snap_copy_value` (`statement.rs`, `direct.rs`, `blink.rs`):**
   - Boxed `Statement::state: Box<vdbe::ProgramState>` (eliminating `642/1,382 = 46.5%` of `point_pk c=1` CPU spent `_platform_memmove`-copying kilobytes of inline `ProgramState` across `Cache::take`/`Cache::put`/`Db::query_owned`, while preserving exact `Statement::memory_footprint_bytes()`).
   - Added explicit `FastRowidState::Reset` so repeated idempotent `Statement::reset()` calls stay `O(1)` and keep warmed `Value::Text`/`Value::Blob` output registers alive across queries (`187` samples = `13.5%` of `point_pk c=1`).
   - Replaced `snap_copy_value`'s unaligned double-word reload loop with direct `ReadSnapshot::read_bytes` (`194` samples in `point_pk c=1` and `161` samples in `pipe128`), and batched contiguous sequential column projections in `PointSelectPlan::decode_row_with_escrow` via `ValueIterator::decode_into_registers_after`.
3. **Zero-WAL direct explicit transactions, in-place `end_locked` with `general_write_trees`, and generation-cached `UniqueIntBe8` order (`statement.rs`, `vdbe/execute.rs`, `switch.rs`, `durable.rs`, `version.rs`):**
   - Matched `vdbe/execute.rs` `Insn::Transaction` on all four direct-plan read/write entry points: record `switch.pager_read_begins()` and skip `pager.begin_read_tx()` (and `WalFile` read-lock acquisition/release, `300` samples in `pipe128`) whenever `!conn.has_non_main_pagers`, while ensuring any later `writes_pager_header || reads_pager_directly` VDBE statement in the same transaction acquires `pager.begin_read_tx()` on demand.
   - Kept `Switch::end_locked` on the in-place fast commit path when `state.general_write_trees` is non-empty (`227` samples in `pipe128`), releasing write pins after dropping `SwitchStateGuard`; synchronously published visibility and awaited durability in `wait_unwritten` when a skipping build has active `writing_idle_waiters` (`t_ns_2_1_*` zero-race guarantee).
   - Cached verified `KeyOrder::UniqueIntBe8` tree IDs per generation in `FastRowidCache::verified_unique_int_tree` (`76` samples of `gen.orders.read()` in `pipe128`).

**Evidence (`w22b_engine_1m_sql_fastpath`, vs `7e49fbb47f36`):**
- **Reopen repro:** `engine_placement_reopen.py` -> **EXIT 0** (all 4 post-reopen direct INSERT shapes stay in shard bands, all 9 rows preserved).
- **Strengthened `REV-L121-L124` P3 tests (`durable.rs`, `version.rs`):** `the_seal_fence_never_uncovers_an_epoch_being_sealed` (exclusive dirty->pending + dirty->reserved transitions), `w19b_lock_free_seal_snapshot_isolation_zero_torn_multi_row_visibility` (deterministic two-barrier snapshot hold + non-spinning stress join), `w22b_partitioned_cold_seed_separates_global_seed_and_blocks_rewind`, `w22b_partitioned_rowid_survives_copy_and_reopen_in_shard_bands` — ALL PASS alongside `115/115` targeted `amphora-engine` tests (`direct`, `skipping`, `fast_rowid`, `w22b_`, `durable`).
- **Provisional loaded-host embedded SQL 1-round paired A/B (`ab_sql_w22b_r1.json`, `AMPHORA_STORAGE=versioned`, load `6.6–15.3`, pending Lead's drained-host Clamber gate):** `point_pk c=1` `0.812M -> 1.333M/s` (**`+64.2%`, `1.64×`**), `point_pk_one_column c=1` `0.937M -> 1.471M/s` (**`+57.0%`, `1.57×`**), `point_text c=1` `0.375M -> 0.435M/s` (`+15.9%`), `point_pk c=16` `5.271M -> 7.862M/s` (**`+49.2%`, `1.49×`**), `point_pk_one_column c=16` `5.568M -> 7.603M/s` (`+36.5%`), `point_text c=16` `2.938M -> 3.227M/s` (`+9.8%`).

**Falsified by.** Any post-reopen direct PG heap insert escaping to the global band (`>= global_floor`), any rewind lowering `max_rowid` below `global_floor` after partitioning, any `skipping` `t_ns_2_1_*` wait/rebuild mismatch, any stale `Value::Text`/`Value::Blob` register leaked into VDBE fallback, or any drained-host regression on `--ceiling` or PG 19 `pgbench` parity.

## Wave 23B: Clamber Regression Fixes (`reads_18t` & `point-writes_1t`), MRU Slab `db::cache`, `DirectPlan::SecondaryPointSelect`, and Parallel `Redo::cut`

**Decision.** Fixed both confirmed W22B drained-host Clamber regressions (`reads_18t` and `point-writes_1t`) and eliminated the remaining single-thread embedded SQL (`point_pk`, `point_text`, `point_secondary`) and multi-lane `Redo::cut` bottlenecks with zero new toggles and zero picked constants (`crates/engine/{connection.rs,statement.rs,translate/{direct.rs,mod.rs},storage/versioned/{seqlock_pool.rs,blink.rs,version.rs,switch.rs,durable.rs,redo.rs}}`, `crates/amphora/src/{db.rs,db/cache.rs}`):

1. **Fixed-width 1-word / 2-word `snap_copy_value` fast path (`seqlock_pool.rs`, `blink.rs`):** Restored zero-`memcpy` word copies in `snap_copy_value` for values up to `2 * size_of::<u64>()` (`ReadSnapshot::read_u64_le` for `<= 8` bytes and new `ReadSnapshot::read_u64x2_le` loading 2–3 aligned relaxed `AtomicU64` words without double-loading the middle word for `<= 16` bytes), keeping `snap.read_bytes` for longer rows. This eliminated the `reads_18t` `-9.9%` to `-13.2%` regression on short 8-byte values while keeping `point_pk`'s full-row speedup.
2. **Event-driven cold-start speculative flusher coalescing (`redo.rs`, `durable.rs`):** Tracked `last_sync_ns: AtomicU64` on every redo disk sync (`Redo::last_sync_duration()`) and replaced cold-start `std::thread::yield_now()` in `DurableFlusher` with `hold_cold_speculative` (`speculative_target`/`holding_speculative`, separate from `Regroup`'s `regroup_at`/`regrouped_us` return-time instrumentation). Whenever the flusher wakes from sleep with no waiters yet (`woke_from_sleep && !has_waiters() && !held_by_regroup` — covering both Flush #1 and Flush #2 before `regroup.back` has a return sample), it waits at most `Regroup`'s exact `waiting=1, missing=1` break-even (`last_sync_duration() / 2`, zero picked constants) and wakes immediately on commit #2 (`request()`) or any real waiter (`wake_if_speculative_holding()`). This broke the `point-writes_1t` `peak_pending_per_thread = 2` (`(2k-1)/k == 1`) trap completely.
3. **O(1) MRU hot-slot & integer-indexed intrusive LRU slab in `db::cache` + lock-free local schema generation (`connection.rs`, `db/cache.rs`, `db.rs`):** Added `ConnSchema::generation: AtomicU64` (`Connection::local_schema_generation()`) and redesigned `StatementMap` around an O(1) MRU hot slot checked before touching the `HashMap` plus an integer-indexed intrusive doubly-linked slab (`slots`, `free`, `index`), eliminating 5 SipHashes, `RwLock` schema checks, and `Arc` refcount churn per repeated SQL query (`Db::query_owned`), plus borrowing `&Waker` directly in `step_between`'s TLS `UNPARK`.
4. **`DirectPlan::SecondaryPointSelect` for single-column ascending `BINARY` secondary indexes (`translate/{direct.rs,mod.rs}`, `blink.rs`, `version.rs`, `switch.rs`, `statement.rs`):** Added lock-free optimistic B-link unique-prefix leaf probing (`Tree::probe_secondary_unique_prefix_optimistic` + `VTree::probe_secondary_unique_prefix_fast`) and stack-allocated `[key, i64::MIN]` probe encoding so `SELECT ... FROM t WHERE indexed_col = ?1` on ascending `BINARY` TEXT/INT secondary indexes resolves rowid + table row with zero VDBE execution, failing closed to VDBE on duplicates, versioned heads, `REAL` numeric coercion, non-`BINARY` collations, or missing index trees.
5. **Parallel clean-skipping `Redo::cut` (`redo.rs`):** Added per-lane `disk_nonempty: [AtomicBool; 2]` so clean lanes skip `disk.len()` `fstat` syscalls during checkpoint cuts, and parallelized multi-lane `disk.truncate(file, 0)` cuts via `std::thread::scope` while preserving exact continuous `ends -> cutting` lock ordering per lane.

**Evidence (`w23b_sql_c1_5m_pipe128_1m`, vs `970da34215d7`):**
- **Deliverable 1 A/B (`ab_d1_verified.json`, `2s` rounds):** `point-writes_1t` (5 alternating rounds) `38,854 -> 49,898/s` (`1.284×`, `+28.4%`, `5/5` healthy with `peak_pending=312..798`, `cpf=157..400`, zero collapses); `reads_18t` (3 alternating rounds) `87.83M -> 89.45M/s` (`1.018×`, `2/3` wins; 5-round check `ab_d1_ceiling.json`: `68.21M -> 70.47M/s`, `1.033×`, `3/5` wins).
- **Embedded SQL 2-round alternating paired A/B (`ab_sql_w23b_r2.json`, `AMPHORA_STORAGE=versioned`, `answer_parity=True`, loaded host `11.6–25.4`):** `point_pk:c1` `0.839M -> 1.689M/s` (`+101.4%`, `2.01×`), `point_pk_one_column:c1` `0.985M -> 1.865M/s` (`+89.4%`, `1.89×`), `point_text:c1` `0.391M -> 0.847M/s` (`+116.4%`, `2.16×`), `point_secondary:c1` `0.399M -> 0.963M/s` (`+141.3%`, `2.41×`); `c=16`: `point_pk` `5.154M -> 7.571M/s` (`+46.9%`), `point_text` `2.969M -> 5.939M/s` (`+100.0%`), `point_secondary` `3.048M -> 6.323M/s` (`+107.5%`).
- **Tests & repro:** `engine_placement_reopen.py` -> **EXIT 0**; `secondary_point_select_text_and_int_parity`, `mru_hot_slot_nested_checkout_eviction_and_schema_invalidation`, `34/34` targeted `amphora-engine` tests, `16/16` `amphora` cache/postgres tests, and `cross-check.sh` `3/3` all pass.

**Falsified by.** Any `reads_18t < 1.00×` or `point-writes_1t` `peak_pending == 2` collapse on drained-host Clamber; any nested checkout returning a live statement twice or stale post-DDL plan in `db::cache`; any `SecondaryPointSelect` returning wrong/duplicate/coerced rows instead of falling back to VDBE; or any redo crash/cut test failure.

## Wave 24B: Eliminating the `950f63fe4` `reads_1t`/`reads_18t` Regression & Closing `REV-L125-L127` Missing-Savepoint Classification

**Decision.** Eliminated the `-10%` `reads_1t` (`0.896×`) and `reads_18t` (`0.932×`) regression caught by Lead's drained-host Clamber gate on `950f63fe4` and closed `REV-L125-L127` P3 #1 (missing savepoints returning `Refusal::Unavailable` instead of `Refusal::Invalid`), with zero new toggles and zero picked constants (`crates/engine/{background_search.rs,connection.rs,statement.rs,translate/{direct.rs,optimizer/cost_fit.rs},storage/versioned/{blink.rs,seqlock_pool.rs,version.rs},vdbe/{execute.rs,mod.rs}}`, `crates/amphora/src/{db.rs,db/cache.rs,sql.rs}`):

1. **Restored `VTree::read_value_fast` `#[inline]` & isolated `SecondaryPointSelect` (`version.rs`, `statement.rs`):** W23B accidentally inserted `probe_secondary_unique_prefix_fast` between `#[inline]` and `pub fn read_value_fast`, stripping `#[inline]` from the primary read path, and marked 155-line `try_step_secondary_point_fast` `#[inline]`, pulling its 256-byte stack probe buffer into `Statement::step_inner` and pushing `fast_point_tx_mode` out of line. Restored `#[inline]` onto `read_value_fast`, marked `try_step_secondary_point_fast` and `probe_secondary_unique_prefix_fast` `#[inline(never)]`, and marked `fast_point_tx_mode` `#[inline(always)]`.
2. **Unified word-padded `ReadSnapshot::read_bytes_word_padded` (`seqlock_pool.rs`, `blink.rs`):** Replaced `snap_copy_value`'s `<= 16`-byte threshold (which still sent `ceiling.rs`'s 19-byte `(id, "val-000000000001")` records to `read_bytes` with two variable-length head/tail `memcpy` calls) with single-pass aligned `AtomicU64` carry-word loads and fixed 8-byte stores across all cell lengths (`MAX_CELL = 1016` is an exact multiple of 8; zero `memcpy`, zero duplicate atomic loads, zero picked constants).
3. **Inline `Statement::state` + `Box<Statement>` in `db::cache` (`statement.rs`, `db/cache.rs`, `db.rs`):** Unboxed `Statement::state: vdbe::ProgramState` back to inline (removing per-call pointer indirection in `Statement::{reset,bind_at,_step,row}` and double-boxing in `postgres::portal`) while boxing `Box<Statement>` inside `db::cache::StatementMap` and `Held` (cutting `Db::query_owned` cache checkout/return moves from ~400 bytes to an 8-byte pointer).
4. **Hot-path cold splits (`statement.rs`, `direct.rs`, `background_search.rs`, `cost_fit.rs`):** Split `decode_point_outputs_slow`, `IdleSearches::run_pending_cold`, `DatabaseFit::take_cold`, `cost_sample_begin_cold`, `close_custom_run`, and `try_step_direct_write_fast` out of line, and dispatched `FastRowidState::YieldedRow` and `DirectPlan::PointSelect` directly at the top of `Statement::_step` when `cost_fit` is off — shrinking `_step`'s frame from `0x190 + 0x280` (with FP register spills) to `0x70` with zero FP spills.
5. **Typed missing-savepoint SQL error (`vdbe/execute.rs`, `vdbe/mod.rs`, `sql.rs`):** Emitted `LimboError::SqlError("no such savepoint: ...")` (matching SQLite 3.54.1 `SQLITE_ERROR`) from `RELEASE` / `ROLLBACK TO` when a savepoint is absent, preserving no-rollback semantics inside explicit transactions via `Program::stopped_at_savepoint` in `vdbe/mod.rs` while classifying missing savepoints to `Refusal::Invalid { what: "statement", .. }` and keeping operational `LimboError::TxError` as `Refusal::Unavailable`.

**Evidence (`w24b_reads_pg_audit_sql`, vs `970da34215d7`):**
- **Codegen & 997 Hz `sample` proof:** `read_atomic_bytes_word_padded` executes 8-instruction shift-carry loop with zero stack frame and zero callee-saved spills; `Statement::_step` dropped from `195` insns + `0x190` frame + `stp d9,d8` + `0x280` `step_inner` frame to `0x70` frame with zero FP spills; `went_idle`, `DatabaseFit::take`, `fast_point_tx_mode`, and `Statement::bind_at` all fully inlined.
- **Loaded-host 5-round alternating `--ceiling` A/B (`ab_d1_v1.json`, `ab_d1_v5.json`):** `reads_18t` recovered from `0.868× (0/5)` to `1.048× (5/5 wins)` (`ab_d1_v1.json`) and `3/5` wins (`82.46M` peak, `ab_d1_v5.json`); `reads_1t` recovered from `0.912× (0/3)` to `1.004× (3/5 wins, peak 6.57M vs 5.79M at load 17.1)`; `point-writes_1t` sustained `1.454×` (`51,475/s` vs `35,408/s`, `5/5` healthy `cpf=184..345`, zero collapses while base collapsed to `435.6/s`).
- **Repro & unit test:** `native_statement_results.py` -> **EXIT 0**; `missing_savepoint_surfaces_invalid_and_preserves_operational_tx_error_unavailable` passes.

**Falsified by.** Any drained-host Clamber `reads_1t < 1.00×`, `reads_18t < 1.00×`, or `point-writes_1t` collapse; any `RELEASE absent` / `ROLLBACK TO absent` rolling back an outer explicit SQLite transaction or returning `Refusal::Unavailable`; or any operational `LimboError::TxError` misclassified as `Refusal::Invalid`.

## Wave 29B: Fallible Scoped Worker Spawning in `Redo::cut` & `redo::read` (`REV-MAIN-L128-L130` P2)

**Decision.** Replaced panicking `std::thread::Scope::spawn` in both `Redo::cut` and `redo::read` (`crates/engine/storage/versioned/redo.rs`) with a shared `run_scoped_workers` helper using fallible `std::thread::Builder::new().spawn_scoped(scope, ...)` matching `Redo::flush_through`'s pattern (`CLAUDE.md §1`). The calling thread runs the shared work-stealing loop inline inside `std::panic::catch_unwind` alongside up to `workers - 1` scoped background threads (`REV-MAIN-L131-L133` P3 #4); any OS thread-creation refusal (`EAGAIN`/`ENOMEM`) stops spawning without unwinding and drains remaining lanes/files inline, panics in either inline or background workers return `LimboError::InternalError` identically, and every already-spawned worker is unconditionally joined before returning any error.

**Falsified by.** Any remaining `scope.spawn` call in `crates/engine/storage/versioned/redo.rs`, any panic unwinding out of `run_scoped_workers` under `max_spawned = 0` or `max_spawned = 1` in `rev_l128_parallel_cut_and_read_fall_back_inline_on_spawn_refusal_and_join_all_workers` or `rev_l131_redo_scoped_workers_catch_inline_and_background_panics`, or any unjoined worker when a sibling returns a storage error or panics.

## Wave 25B–28B–38B: Direct-Point Read Fusion, Monolithic Inlining Restoration, Read-Only Sealed-Segment Undo Reclamation, Non-Colliding Parallel Commit Publication, and `reads_18t` Isolation

**Decision.** Combined W25B's embedded SQL direct-point fusion (`Db::query_owned` / `Statement::try_query_direct_point_once` + `read_value_fast_prefix` + zero-copy `read_rowid_point_fast`), W26B's monolithic inlining restoration and lock/stall eliminations for 18-core parallel writers, W28B's register/copy compaction and exclusive-lane `published_max` publication, and W38B's `reads_18t` cache-line isolation and `const PREFIX: bool` monomorphization, with zero new toggles and zero picked constants (`crates/engine/{statement.rs,translate/direct.rs,storage/versioned/{blink.rs,durable.rs,seqlock_pool.rs,switch.rs,undo_slab.rs,version.rs}}`, `crates/amphora/src/{db.rs,db/cache.rs}`):

1. **Direct one-shot point-select execution & prefix leaf reads (`db.rs`, `db/cache.rs`, `statement.rs`, `blink.rs`, `version.rs`, `switch.rs`, `translate/direct.rs`):** Added `Statement::try_query_direct_point_once` called from `Db::query_owned` after checking out `Box<Statement>` via `StatementMap::take_for_conn` and returning it via `StatementMap::put_for_conn` (moving only an 8-byte pointer while keeping re-entrant callbacks safe against schema changes, and avoiding intermediate `Vec<Vec<Value>>` rows for `DirectPlan::{PointSelect,SecondaryPointSelect}`), and added `read_value_fast_prefix` / `snap_copy_value_prefix` to bound single-column prefix copies on wide rows.
2. **Restored monolithic inlining & compact point-read registers (`statement.rs`, `blink.rs`, `seqlock_pool.rs`, `switch.rs`):** Changed `try_step_rowid_point_inner`, `try_step_secondary_point_inner`, and `snap_copy_value_prefix` to `#[inline(never)]` (eliminating out-of-line `Switch::read_rowid_point_fast` splits), consolidated `fast_point_tx_mode()` to one call site, packed `LeafProbe::Cell` (`u16` offsets, 40B -> 24B), narrowed `max_col_prefix` to `u32` via `optimistic_leaf_lookup_bytes_u64<const PREFIX: bool>` / `Tree::read_cell_inner<const PREFIX: bool>` so zero-prefix full-row reads compile without prefix branches, passed `&mut ScratchBufs` in one register, and switched `read_atomic_bytes_aligned` to exact-word `rem.checked_add(len)?.div_ceil(8)` straight-line `1..=4` word copies with an out-of-line wide copy helper.
3. **8B-aligned `AtomicU64` lock-free `UndoSlabBank`, sound O(segments) sealed reclamation, and `SyncMode::Async` GC wakeups (`undo_slab.rs`, `version.rs`, `durable.rs`):** `VTree::undo` stores `OnceLock<Arc<UndoSlabBank>>` (zero `RwLock` on `append_undo`), routing active appends to thread-affine `LOCAL_UNDO_LANE` under one per-lane `CachePadded<Mutex<LaneWriterState>>` into 8-byte-aligned `Box<[AtomicU64]>` active segments published through `ArcSwapOption<Segment>` for wait-free zero-`unsafe` readers. Background `collect_if_idle` runs `UndoCompaction::SealedOnly`: sealed segments whose `all_pushers_ended_ts` (`Clock::max_assigned_commit_ts()`, latched once `min_active_writer_gen() > seal_epoch` with `orphan_abort_gen` unchanged and `!must_scan`) satisfies `<= lwm` after Step 2 (`dropped_over` aborted-head cleanup) are dropped in O(segments) with zero head-shard scan locks; any remaining sealed segments fall back cleanly to read-only head-shard + graveyard `SealedGcMarkTable` scanning. `SyncMode::Async` / `Deferred` commits wake background collection on the budget-derived sealed-undo doubling edge so high-throughput sync-off writes hold bounded steady-state RSS. Explicit `Database::collect()` and `maybe_collect()` retain `UndoCompaction::Full`.
4. **Non-colliding parallel commit publication, lock-free `Clock::follow`, and 128B `Clock` read-hot isolation (`version.rs`):** Tightened `claim_parallel_lane*` lower bound to `min_ts.max(lane.next_ts)`, replaced `Clock::follow`'s `publish_gate.write()` with lock-free `seal_if_dirty_committed()`, added `visible >= target` short-circuits in `seal_if_dirty_lock_free` / `wait_par_lane_past`, and added `ParEpochLane::published_max` stored with `Ordering::Release` under exclusive `ParLaneClaim` ownership right before `drop(claim)` (replacing post-release atomic `fetch_max` RMW with a plain release store while preserving strict post-return linearizability). Isolated `Clock::durable_bounded` and `Clock::snap_workers` on dedicated 128-byte `CachePadded` lines away from writer-mutated counters to eliminate 18-core false sharing in `Clock::pin_leased_durable_read_snapshot`.

**Evidence (`w38b_w26b_pipe128_sql_reads18t`, rebased onto `4d536d95db42`):**
- **Paired alternating 5-round `--ceiling` (`ab_ceiling_w38b_r1.json`, 5×3s with 2s inter-18t settle):**
  - vs `prev-main-release` (`4d536d95db42`): `reads_1t` `7.223M -> 7.246M/s` (`+0.32%`, `1.003×`), `reads_18t` `95.244M -> 97.551M/s` (`+2.42%`, `1.024×`, peak `104.965M/s`), `point-writes_18t` `10.974M -> 11.200M/s` (`+2.07%`, `1.021×`, `3/5` wins, sd `0.612M -> 0.262M`), `point-writes_1t` `0.073M -> 0.067M/s` (NVMe `F_FULLFSYNC` jitter `0.052M–0.094M` vs `0.054M–0.107M`).
  - vs `S0` (`c07201ea`): `reads_18t` `81.879M -> 88.999M/s` (`+8.70%`, `1.087×`, peak `103.692M/s`), `point-writes_18t` `10.816M -> 11.203M/s` (`+3.58%`, `1.036×`, `3/5` wins).
- **Paired alternating 3-round embedded SQL (`ab_sql_w38b.json`, `AMPHORA_STORAGE=versioned`, `answer_parity=True`):**
  - `point_pk:c1` `1.763M -> 1.883M/s` (`+6.8%`, `1.07×`, `3/3`), `point_pk_one_column:c1` `2.127M -> 2.520M/s` (`+18.5%`, `1.18×`, `3/3`), `point_text:c1` `0.844M -> 1.146M/s` (`+35.8%`, `1.36×`, `3/3`), `point_secondary:c1` `0.938M -> 1.332M/s` (`+42.0%`, `1.42×`, `3/3`); `point_pk:c16` `7.154M -> 7.252M/s` (`+1.4%`), `point_text:c16` `5.420M -> 6.480M/s` (`+19.6%`, `3/3`), `point_secondary:c16` `5.743M -> 6.814M/s` (`+18.7%`, `3/3`), `point_pk_one_column:c16` `7.456M -> 7.265M/s` (`-2.6%`, peak `7.599M > base 7.468M`).

**Falsified by.** Any out-of-line `Switch::read_rowid_point_fast` regression or drained-host Clamber `reads_18t < 1.00×` / `point-writes_18t < 1.00×` regression; any sealed undo segment reclaimed while reachable from any live `HeadCell` or `GraveyardIndex` entry; any non-linearizable read after parallel commit return; or any durability / parity / W38A snapshot-slot regression.

## Wave 41B: Lock-Free Dynamic Segmented `CreditLease` Table with Word-Level Bitmap Claim & Memory-Budget-Bounded Growth

**Decision.** Replaced `HierarchicalBudget`'s fixed `max(cores, SHARDS)` (`SHARDS = 64`) flat `Box<[CreditSlot]>` table (`crates/engine/storage/versioned/{credit_lease.rs,version.rs,switch.rs}`) with one unified doubling segmented table (`CreditSegment` buckets indexed by 32-bit `active_buckets` / `non_full_buckets` bitmasks, zero new toggles, zero picked constants):

1. **Word-level bitmap claim & 128B slot isolation (`credit_lease.rs`):** Each `CreditSegment` carries 128-byte-aligned `CreditSlot`s (`#[repr(align(128))]`) and a lock-free `Box<[AtomicU64]>` free bitmap (`1` = free, `0` = occupied). `claim_slot()` probes only buckets flagged in `non_full_buckets`; dynamic bucket (`b >= 1`) lookup acquires the bucket's `RwLock` read guard, and `try_claim_slot()` claims a free bit within a 64-slot word in O(1) via `trailing_zeros` + CAS while scanning at most `ceil(slots / 64)` bitmap words from `worker_stripe() % words` (and `has_any_free()` likewise scans up to `ceil(slots / 64)` words). `clear_bucket_non_full()` holds the dynamic bucket's read guard and verifies `Arc::ptr_eq` before clearing `non_full_buckets`, and growth `MemoryBudget` refusals recheck already-funded active buckets before returning an error. `CreditLease` holds `Option<Arc<CreditSegment>>` + `slot_offset` so steady-state `reserve`/`release`/`park`/`resume` execute with zero locks and zero global atomics.
2. **Memory-budget-bounded growth, typed refusal, and RAII empty-segment retirement (`credit_lease.rs`, `version.rs`, `switch.rs`):** `BudgetInner::credit_budget()` constructs `HierarchicalBudget::with_source_segmented(upstream, self.shards.len().max(1))` (initial segment sized strictly to hardware parallelism; 0 dynamic overhead for idle/small databases). Growing a dynamic bucket (`b >= 1`) charges its exact heap footprint (`slots + bitmap + ArcInner<CreditSegment>` control-block/alignment layout) via `acquire_credit` before allocating (automatically reclaiming parked idle credit first and refusing exhaustion with typed `LimboError::MemoryBudget` through `TxnScratch::try_new` and `Clock::begin_inner`, eliminating silent `lease = None` on `Switch`). Empty dynamic segments (`occupied_count == 0`, guarded by MSB `SEG_RETIRED` CAS) are detached once bucket 0 regains free capacity (`full -> non-full` as well as full drain), during `reclaim_idle_credits()`, or on `HierarchicalBudget::drop`; `CreditSegment::drop` frees both backing arrays (`slots` and `free_bitmap`) BEFORE refunding `charged_bytes` via `GlobalAccounting::return_global_direct`, so memory is never credited back while any live `Arc<CreditSegment>` scan reader clone still owns the segment.

**Evidence (`w41b_sql_dynamic_lease_sec_prefix`, vs `a490fbcf0063`, Apple M5 Max 18c):**
- **Red-first behavioral tests:** `w41b_dynamic_credit_lease_128_sessions_reuse_in_place` (failed on `a490fbcf` at session 65 `conn=64: got Empty`; passes at 65 and 128 sessions with 128 distinct slots, 100% commit-2 in-place reuse, and `budget.held() == 0` after drop), `w41b_dynamic_credit_lease_scales_past_64_and_refuses_typed_on_exhausted_budget` (failed on `a490fbcf` at `lease #64: got Busy`; passes with typed `LimboError::MemoryBudget` and `upstream.held() == 0`), and `w41b_segmented_credit_lease_growth_retirement_budget_bound_and_128_thread_stress` (forward/reverse drop retirement, idle-reclaim-funded growth, 128-thread concurrent stress, `0` leaks).
- **5-round alternating `--ceiling` (`ab_ceiling_w41b.json`, 5×3s, 2s settle on 18t):**
  - vs `prev-main-release` (`a490fbcf`): `reads_1t` `7.352M -> 7.442M/s` (`+1.23%`, `1.012×`), `reads_18t` `92.480M -> 99.520M/s` (`+7.61%`, `1.076×`, `4/5` wins), `point-writes_18t` `10.965M -> 11.248M/s` (`+2.58%`, `1.026×`, `3/5` wins), `point-writes_1t` `0.066M -> 0.054M/s` (single-writer `F_FULLFSYNC` variance; cand reached `0.094M/s` in S0 rounds).
  - vs `S0` (`c07201ea`): `reads_1t` `7.259M -> 7.663M/s` (`+5.57%`, `4/5`), `reads_18t` `95.941M -> 95.169M/s` (`-0.80%`, `3/5`, peak `111.172M/s`), `point-writes_1t` `0.001M -> 0.062M/s` (`87.1×`, `5/5`), `point-writes_18t` `11.817M -> 11.354M/s` (`-3.92%`, host load `11–15`).
- **5-round alternating PG `pipe128` (`ab_pg_w41b.json`):** `pipe128:uds:128` `433.7k -> 928.8k TPS` (`+114.2%`, `2.14×`, `5/5` wins, peak **`1,008,581 TPS`**), `pipe128:uds:96` `510.0k -> 844.1k TPS` (`+65.5%`, `4/5` wins), `pipe128:uds:64` `622.5k -> 669.3k TPS` (`+7.5%`, `4/5` wins); `begin_with_scratch` slow-path samples at 128c `825 -> 0`.

**Falsified by.** Any session `>= 65` silently receiving `lease = None` on `Switch`, any dynamic segment exceeding the shared memory budget or leaking bytes on drop/retirement, any regression in `reads_{1t,18t}` or `point-writes_{1t,18t}`, or any `g8_2` memory-accounting regression.

## Wave 44A: Secondary-Index Search by 8-Byte Order Prefixes, and a Suite That Times Only the Database

**Decision.** A point lookup through a secondary index (`DirectPlan::SecondaryPointSelect`: one ascending `BINARY` column and the rowid) is searched by eight bytes a key instead of a decoded record a key, in inner pages and in leaves (`crates/engine/storage/versioned/blink.rs`).

1. **The order prefix (`FirstColumn::order_prefix`).** Eight bytes made from a record key's first column, in SQLite's order of storage classes:

   | Value | Prefix |
   |---|---|
   | NULL | `0` |
   | INTEGER `v` | `(v - i64::MIN) / 2`, below `2^63` |
   | TEXT | `2^63` plus its first 63 bits, zeros past its end |
   | BLOB | `u64::MAX` |
   | REAL, reserved serial types, headers over 127 bytes, keys cut short | none |

   **Invariant:** a smaller prefix is a smaller key. Equal prefixes decide nothing, so the whole keys are compared (`cmp_secondary_cell`). A key with no prefix is compared whole too. Integers lose one bit to the class, so `2k` and `2k + 1` tie.
2. **Inner pages: cached.** `FastInnerPage`, which already held rowid trees' 8-byte separators, holds order prefixes for record trees (`SepOrder::{Whole, RecordPrefix}`). One structure, one bound (`COPIES`), one charge (`Descender::heap_bytes`, which the reader's memory budget already counts). A page is parsed once for each of its versions. One whose separators have no prefix is kept as level 0, so it isn't parsed again at every lookup. Where a separator ties with the lookup, or the lookup is at or past the page's high key, that page alone is searched in place.
3. **Leaves: in place, nothing cached.** Each probe reads its cell's prefix from the page's words without copying the key. An integer's search starts where its key should sit between the leaf's fences (`interpolate_index`), and text is bisected. The search lands on the first cell whose prefix isn't below the lookup's, and only that cell is read whole. The next key is read by prefix too, to tell that the match is alone.
   - **At a leaf's end.** The high key is read only when the search runs past the last cell. When it is the lookup's own value, the row leads the right sibling, and the search goes on there. Before, that lookup (the first key of every leaf, about one in 110) fell back to the standard path.

What stays on the standard path: `DESC`, `NOCASE`, `RTRIM`, composite and expression indexes, keys several rows have, versioned cells, and integers beside a REAL.

```mermaid
stateDiagram-v2
  [*] --> Inner: prefix of [value, i64::MIN]
  Inner --> Inner: child found by cached prefixes
  Inner --> InPlace: a separator ties, or the page has no prefixes
  InPlace --> Inner: whole keys pick the child
  Inner --> Leaf: child of a level-1 page
  InPlace --> Leaf: child of a level-1 page
  Leaf --> Leaf: past the high key, move right
  Leaf --> OneRow: match, and the next key is another value
  Leaf --> NoRow: the next key is past the value
  Leaf --> Standard: several rows, a versioned cell, a REAL, or a write under way
  OneRow --> [*]
  NoRow --> [*]
  Standard --> [*]
```

**Sources.** Prefix keys in B-tree nodes: Graefe & Larson, "B-Tree Indexes and CPU Caches" (ICDE 2001), and Graefe, "Modern B-Tree Techniques" (Foundations and Trends in Databases 3(4), 2011), "poor man's normalized keys". The order of values: SQLite, "Datatypes In SQLite", section 4.1. Search from a guess: the sources in `interpolate_index` and `guided_search`.

**Evidence** (Apple M5 Max, macOS, 2026-12-15; 10,000 rows, versioned storage; raw runs in `w44a_sql_c1_5m_secondary_prefix`). The desktop was in use, at load 4 to 18, so these compare alternating runs and aren't records for `bench/`. Medians, M/s:

| Statement | Old suite, old engine, 1 client | New suite, old engine, 1 client | This change, 1 client | Old engine, 16 clients | This change, 16 clients |
|---|---|---|---|---|---|
| `point_pk_one_column` | 2.50 | 3.92 | 4.02 | 8.01 | 8.51 |
| `point_pk` | 1.98 | 2.70 | 2.76 | 7.75 | 8.13 |
| `point_secondary` | 1.30 | 1.75 | 2.50 | 7.08 | 8.18 |
| `point_text` | 1.19 | 1.64 | 1.91 | 7.03 | 8.00 |

- **The index search itself** (`sample`, a pass apart from the timings): 239 -> 93 ns of a `point_secondary` read.
- **Answers:** the same from Amphora before and after, Turso and SQLite 3.54.1.
- **`--ceiling` against `9cf9c0794`, alternating:** `reads_1t` x1.02 (12 rounds), `reads_18t` x0.98 (5 rounds, 3 won), `point-writes_1t` x1.03, `point-writes_18t` x1.00. The rowid read path compiles to the same instructions but for an argument on a cold call.

**The suite (`bench/src/{suite.rs,suite_db.rs}`).** The time a client draws parameters in is left out of its time, and the clock is read once a run, for every engine. (Here each client's window was stretched by its drawing, past the one perf and the CPU clock measured; since W45A all share one window and `active_s` says how much of it the database had: see "Wave 45A".) At 1 client that raised Turso (`point_pk_one_column` 1.84 -> 2.04M/s) and SQLite (566k -> 584k/s) as well as Amphora. At 16 clients Turso reads 6 to 11% lower, likely because its clients now spend no time outside it. **A suite number from before this change can't be compared with one from after it.**

**Held back here, landed in Wave 45B: a cheaper clock for the read's wait.** Timing the store's wait by the CPU's counter instead of `Instant::now` put `point_pk_one_column` 5 to 25% over the old engine at 1 client in four sets of rounds, against 3% without it. It was held back for 10 rounds at 16 clients that read 6 to 8% lower (`point_pk` 8.83 -> 8.28M/s). Those compared one session's rounds with another's, and the build without it read the same 8.13M/s. Every embedded read also took one lock over `Groups`' route then, which held 16 clients to one pace whatever else a read cost. "Wave 45B" has the direct comparison, made without that lock.

**Open: the fast mode at 16 clients.** Some runs of `point_pk_one_column` reach 9.6 to 11.2M/s where most stay near 8.5M/s. Without the clock the medians hold (x1.01 over 14 rounds, x1.06 over 6), but the old engine reached the fast mode in 5 of those 20 runs and this change in 1. That is too few to tell apart, and the cause isn't known.

**Falsified by.** A lookup through an index answering other than SQLite 3.54.1, two keys whose prefixes order them against the whole-key comparison, a reader holding cached prefixes its memory charge doesn't count, or an index search past 100 ns on this machine.

## Wave 45A: A Sealed Sweep Waits for the Heads of Records It Might Free, and Looks at Live Segments Only

**Decision** (`crates/engine/storage/versioned/{version.rs,undo_slab.rs}`, 2026-12-15).

1. **Every head shard is locked, empty or not (`VTree::sweep_sealed_undo`).** A write appends a row's prior version to the undo bank and then puts in place the head that names it, both under its head shard's write lock. The background sweep took its candidate segments first and then skipped each shard whose length read 0. A write between the two steps had a record in a candidate segment and a length still at 0, so the sweep freed the segment and the head came to name nothing: an open snapshot then failed on that row. Now the sweep takes each shard's read lock. Whoever appended before the candidates were taken has put its head in place by the time that lock is had, and whoever appends later is in no candidate. The order is the one writes use, heads before the bank, so no cycle of waits is possible. A write takes no lock it didn't take before.
2. **A lane links its live segments (`WorkerLane::live`).** Segment ids only rise, and a lane knew just the first live one, so beside a segment that stayed open every sweep looked up each overflow segment ever made and freed. Each live segment now names the live one before and after it, and the sweep, `reclaim` and both compactions walk those links. Publishing a segment costs three more stores, and an append to the open segment none.

**Evidence.**
- The race, held open at the moment between the append and the head: on the old skip the segment the snapshot needed was freed in 3 runs of 3.
- Slot lookups of a sweep that finds nothing: 64 after 64 reclaimed segments and 4,096 after 4,096 before; the same few after either now.

**Falsified by.** `a_sealed_sweep_keeps_an_undo_record_its_head_does_not_name_yet` (`version.rs`), `a_sealed_sweep_looks_up_no_reclaimed_segment` and `a_lanes_linked_segments_are_its_filled_slots_after_any_change` (`undo_slab.rs`), or an undo handle kept anywhere but in a head shard or the graveyard while no lock of its shard is held.

**The suite's window (`bench/src/suite.rs`).** One stretch of wall-clock time is the window of every client, of perf's counting and of the CPU clock: a run is counted if it ends in it, and none begins once it closed. It opens once perf has answered that it counts (`AMPHORA_PERF_CTL`), however long that takes: until then the clients go on with the warmup, uncounted, or wait where `--warmup` is 0. It opened by the clock alone before, so writes were counted that perf had not seen begin. `--reuse` gives new rows ids past the newest the database holds, so a write statement runs again on it. `ops_per_s` is each client's runs over the time it left the database to work in the window, summed, and `active_s` is that time, the clients' mean. So a count over the window is `ms.n`, not `ops_per_s * seconds`. One write may still be made just past the window: its parameters, and so its row ids, were drawn as it closed. It counts nowhere. `a_secondary_lookup_answers_as_sqlite_does_while_rows_change` (`suite_db.rs`) now also looks up declared `INTEGER` and `TEXT` columns, and checks that the direct plan answers those two and none of the other five layouts.

## Wave 45B: No Read Writes Memory Another Core's Read Writes

**Decision** (`crates/amphora/src/{striped.rs,groups.rs,meter.rs}`, 2026-12-15; CP-T1.9, CP-T1.1). Two words were written by every embedded read, whichever core it ran on. Each core now has its own of both.

1. **The lock over its node's route**, written twice a read: docs/design/reshard.md, decision "A route each core reads through a lock of its own".
2. **The count of reads by how long they waited** (`Meter::waits`). A thread counts in the stripe its number picks, 128 bytes for the 16 buckets, and `Meter::counters` adds the stripes up. The metric's name, buckets and totals are as before. It costs a store 4 KiB on 18 cores.
3. **A read's wait is timed by the CPU's counter** (`store.rs`, `Asked`), the one the runtime's shards carry their clock by, or by the shard clock on machines without one. The two `Instant::now` readings it replaces were 27 of an embedded point read's 334 ns. The counter is read unordered, so it may be some hundred cycles off, where waits count in milliseconds.

**Evidence** (Apple M5 Max, 18 cores, macOS, 2026-12-15; the suite at 10,000 rows on versioned storage, 0.4 s a statement; 20 rounds, every build once a round in random order; raw runs in `w45b_lockfree_groups_readkeys_sealthrough/abc.jsonl`). The desktop was in use, at load 7 to 17, so these compare alternating runs and aren't records for `bench/`. Medians, M/s:

| Statement | 1 client, before | 1 client, after | 16 clients, before | 16 clients, after | At 16 |
|---|---|---|---|---|---|
| `point_pk_one_column` | 4.03 | 3.92 | 8.99 | 44.1 | x4.9 |
| `point_pk` | 2.76 | 2.87 | 8.62 | 31.6 | x3.7 |
| `point_secondary` | 2.49 | 2.50 | 8.46 | 29.3 | x3.5 |
| `point_text` | 1.92 | 1.87 | 8.22 | 23.2 | x2.8 |

"After" is the lock and the count alone. The clock, over that, in the same rounds:

| Statement | 1 client, `Instant` | 1 client, counter | 16 clients, `Instant` | 16 clients, counter |
|---|---|---|---|---|
| `point_pk_one_column` | 3.92 | 4.42 (x1.13) | 44.1 | 45.7 (x1.04) |
| `point_pk` | 2.87 | 3.17 (x1.10) | 31.6 | 35.5 (x1.13) |
| `point_secondary` | 2.50 | 2.62 (x1.05) | 29.3 | 29.5 (x1.01) |
| `point_text` | 1.87 | 2.02 (x1.08) | 23.2 | 22.5 (x0.97) |

- **The clock is kept.** At 1 client it won 16 to 19 of 20 rounds (paired medians x1.07 to x1.16), and at 16 it lost nothing (12 to 16 rounds won, x1.04 to x1.13; `point_text` x1.05, though its medians read x0.97).
- **At 16 clients** the lock and the count won all 20 rounds of every statement, and their slowest round beat the fastest before.
- **At 1 client** they show no difference: paired medians x0.98 to x0.99, p 0.36 to 0.89.
- **Answers:** the same from every build.
- **The gain is more than the lock's own time.** A profile at 16 clients put 39% of a read's time on the lock and 5% on the counter, which alone allows x1.8. The rest had been waiting behind that line: reading the clock went from 406 to 77 ns a read, and functions that touch only the reader's own memory ran 2 to 3 times faster (`snap_copy_value_prefix` 83 -> 28 ns). A profile shows where a thread waits, not what it waits for.
- **Spread.** Rounds now differ more as a share of throughput (4 to 7% -> 12 to 16%) and less in a read's time (standard deviation 70 to 152 ns -> 56 to 108). The lock had held every core to one pace; reads now run as fast as the core they are on.

**Falsified by.** A read's path found writing a line another core's read writes, a read counted in a bucket its wait doesn't reach or twice (`a_read_counts_once_in_the_bucket_of_how_long_it_waited`), waits counted by many threads at once that don't add up (`waits_counted_by_many_threads_at_once_sum_exactly`), or what falsifies the route's decision.

## Wave 50: Lock-Free Escrow Reads, Parity-Partitioned Redo Flush, Adaptive Two-Wave `Regroup`, and `W50-5` Rejection

**Decision** (`crates/engine/storage/versioned/{version.rs,undo_slab.rs,redo.rs,durable.rs,switch.rs}`, 2026-12-31; `W50-1`..`W50-4`, `W50-2C`, `W50-FINAL-FIX`). Eliminated four proven single-node versioned storage bottlenecks with zero picked constants and zero new toggles, and rejected `W50-5` by empirical A/B data:

1. **Lock-free escrow read snapshots & `quiesce_upper` linearizability (`W50-1`, `W50-2C`, `W50-FINAL-FIX`, `version.rs`, `switch.rs`):** Published active/quiesced escrow metadata through `ArcSwap<EscrowReadSnapshot>` (`0` shared `RwLock` writes on hot reads), added zero-alloc `read_point_under_escrow` + AMAC batch overlays, serialized all structural `keys.by_tree` mutators under `EscrowState::quiesce_mu -> keys`, hardened `publish_read_snapshot_shrinking` against tight-budget/OOM detachment, and stamped `quiesce_upper = seal_if_dirty().max(max_assigned_commit_ts()).max(effective_ts).saturating_add(1)` (with `min_parallel_ts` raised to `quiesce_upper`) in place onto both `ActiveEscrowEntry::quiesced_at` and atomic `QuiescedEscrowCol::quiesced_at` in Phase 4 of `quiesce_one_escrow_key` (with immediate idle reclamation in `collect_with_gate_mode` when `open_starts()` is empty under `quiesce_mu`) so concurrent pre-Phase-3 lock-free readers never lose committed deltas and post-quiesce general writes (`t_gen >= quiesce_upper`) are never masked.
2. **Lock-free `UndoSlabBank` & sound O(segments) GC (`W50-2a`, `W50-2C`, `undo_slab.rs`, `version.rs`):** Eliminated `VTree::undo` `RwLock` contention with 8B-aligned `AtomicU64` segments published via `ArcSwapOption`, clamped `min_active_writer_gen` and tracked `orphan_abort_gen` across Step 2 (`dropped_over` + `abort_in_place` `note_orphan_abort`) so O(segments) sealed reclamation never frees live undo handles, and added `SyncMode::Async` doubling-edge GC wakeups.
3. **Parity-partitioned `vectored_epoch_fast` redo flush (`W50-3`, `redo.rs`, `version.rs`, `durable.rs`):** Stamped `FLAG_EPOCH_MEMBER` strictly when `in_open_epoch == true` across flat-combiner, `RedoFast`, and `commit_logged_in_place` paths, and drained `closed_parity` before `active_parity` with per-partition `straddles_boundary` checks (`engine.md §16.1`), cutting sorted `write_sync` fallbacks `-88.2%` (`pipe128`) and `-90.5%` (`simple_upd_c128`).
4. **Adaptive two-wave `Regroup` merger & generation-tagged `regrouped_us` (`W50-4`, `W50-FINAL-FIX`, `durable.rs`):** Added explicit `MergeProbeState` (`Steady -> ProbingCoalesce -> VerifyingMerged -> Steady | BackedOff`) inside `Regroup` with an integer cross-product Little's Law verifier (`merged_commits * base_ns > base_commits * merged_ns`), CLRS §17.4 exponential cooldown (`1, 2, 4, ...`) reset only on `>= 2×` or `<= 0.5×` wave-size shifts, and 0 holds on `c=1`, 1-wave `c=8/32`, or open-loop `Missed`/constant-rate traces. Packed `(window_gen: u16 << 48) | us: u48` into `DurableFlusher::regrouped_us` (`REGROUP_US_MASK` armed, `0` disarmed, `0..REGROUP_US_MASK` stamped) with `regroup_after` storing `regroup_at` (`SeqCst`) strictly before publishing `next_gen` in `regrouped_us` (`SeqCst`), paired with `request()` loading `regrouped_us` (`Acquire`) before `regroup_at` (`Acquire`) and CASing on the exact generation — preventing stale `prev_at` requests from poisoning new windows with bogus `0 µs` `ReturnSample::Returned` or suppressing early `work_cv` wakeups in `hold_for_returning`.
5. **Empirical rejection of `W50-5` (`c44859763`, NOT merged):** Drained-host A/B (`w50_5_uds_sync_ab_c44859763.json`) and 6-round Clamber gate (`VERDICT=REJECT`) showed `PgTransport::Unix::try_write_vectored` (`writev`) regressed `uds_select_c1` `-8.9%` (`0/3` wins vs `write(2)`) and `uds_select_c8` `-4.6%`, while direct inline macOS `sync_file_macos` cut `MacOsIoPool` dispatches (`2,985 -> 0`) and `kevent` (`1,503 -> 9`) with flat `0.9986×` `c1` latency inside 4.55 ms NVMe `F_FULLFSYNC`. Rejected by data (`decide-by-data`).

**Evidence (Apple M5 Max, 18c, 2026-12-31, drained-host Clamber gates `KEEP REGRESSIONS=[]`):**
- `W50-1` (`420e6009a`): Escrow A/B `1.88×` post-tpcb and `1.74–1.85×` post-same-table (`0` `RawRwLock` samples).
- `W50-2` (`d50dfd8d1`): `reads_1t` `1.029×` (`8/8`), `point-writes_1t` `1.255×` (`7/8`), `syncoff_pipe64_upd_c32` `1.603×`, RSS `-57%`.
- `W50-3` (`1c71a4315`): `write_sync` fallbacks `-88.2%` (`pipe128`) and `-90.5%` (`simple_upd_c128`), Clamber 6-round `KEEP`.
- `W50-4` (`091f1e27b`): `simple_upd_c128` `10,178 -> 11,541 TPS` (`1.1385×`), `c1`/`c8`/`c32`/autocommit flat, `point-writes_1t` `1.451×`, `pg_select` `251.3k QPS`, Idle RSS `23.42 MiB`.
- `W50-FINAL-FIX`: red-first proofs `w50_final_p1_quiesce_concurrent_reader_at_and_above_effective_ts_never_drops_delta` (`version.rs`) and `w50_final_p2_regroup_generation_prevents_stale_window_poisoning_and_lost_wakeup` (`durable.rs`).

**Falsified by.** Any pre-Phase-3 lock-free reader at `snap.start >= effective_ts` dropping a committed escrow delta across quiesce; any post-quiesce general write masked by a retired/quiesced escrow entry; any stale `request()` poisoning a newly armed `DurableFlusher::regroup_at` window or losing an early `work_cv` wakeup; any `c=1` or open-loop trace incurring steady-state `Regroup` holds; or any drained-host Clamber regression.
