# Serving on every core: PostgreSQL, the local owner socket, and the PostgreSQL receive loop

Amphora serves clients from one `hyper-rt` runtime with a shard per core. This note records how
`amphora postgres` and `amphora start` place connections on those shards, and how a PostgreSQL
session reads and answers a pipelined burst. Code: `crates/amphora/src/postgres/listener.rs`,
`crates/amphora/src/daemon.rs`, `crates/amphora/src/sqlite_wire/server.rs`.

## 1. `amphora postgres` serves on the shards that answer soonest

`amphora postgres --listen <addr> --roles <file> --database <file> [--cert <pem> --key <pem>]
[--max-connections <n>]` keeps its flags, its `ready(addr)` callback and its TLS. What changed is
where its sessions run:

- **Runtime.** `listen` starts one `hyper_rt::runtime::Runtime` with
  `std::thread::available_parallelism()` shards (clamped to `hyper_rt::registry::MAX_SHARDS`),
  built by `daemon::runtime_config`, the function the daemon uses, from the process's one
  hardware calibration. It used to run a single-shard `LocalRuntime` (`config.shards = 1`), so
  every session shared one core.
- **Accept.** `Listener::serve_all` calls `hyper_rt::tcp::serve`, as the daemon does: on Linux a
  `SO_REUSEPORT` listener per shard, on macOS and Windows one acceptor handing each connection to
  the shard with the fewest open among those that serve sockets
  (`vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs`, module doc). A session starts on the shard
  it was handed to.
- **How many shards serve sockets** is measured, one count a runtime for every address it serves
  (`hyper_rt::tcp::SocketPlacement`). It starts at every shard and goes one shard at a time to
  where requests are answered soonest: on macOS every call that names a descriptor takes one lock a
  process, so point SELECTs of 32 clients are answered soonest by about four shards of 18, and
  batches of 64 or long queries by nearly all. `Request` (`listener.rs`) tells it of each request:
  from when the socket was ready with it (`ready_ns`, asked as the wait ends and before the read,
  so the wait behind the shard's other sessions counts) until its answers were written. What the
  session waited for a commit or a lock is left out: no shard hastens those.
- **Why sockets are served in this process and not by helper processes.** The descriptor-table lock is
  one a process, so processes that only read and write sockets and pass the bytes to the shards over
  shared-memory rings would not share it. Two prototypes were measured against this server with point
  SELECTs of 32 clients over a Unix socket (M5 Max, 2026-12-11, alternating rounds on a host other
  builds kept busy). With a ring a client, 16 `pgbench` processes were served 353k to 423k a second
  through 4 to 16 helpers, where this process served 646k: a request crosses two more threads, and a
  ring whose shard sleeps between requests costs a doorbell each way, in this process's own descriptor
  table. With one ring a helper, its clients' bytes batched in it and its shard kept awake (medians of
  five rounds, and of three for the rows of one process):

  | `pgbench` | served here | through helpers |
  |---|---|---|
  | 16 processes | 803k, 4.0 cores | 941k with 4 (x1.16), 7.9 cores; 713k with 2, 723k with 8 |
  | 1 process, 4 threads | 641k, 1.7 cores | 496k with 2 (x0.77), 4.0 cores; 489k with 4 |
  | 1 process, 16 threads | 353k, 3.0 cores | 599k with 4 (x1.69), 5.6 cores; 524k with 2 |

  It is not built. The bar was a quarter more, for processes to start, watch and end: it gives less than
  that where it was meant to help, takes nearly a quarter away from a client of few threads, and keeps
  shards awake for it. What would show this wrong is a front end that serves each client process the way
  that answers it sooner, and costs nothing while it serves none.
- **Linux shards wait in epoll, not in io_uring.** A driver over io_uring was built behind the same
  seam (polls that stay armed, `IORING_SETUP_SINGLE_ISSUER` and `IORING_SETUP_DEFER_TASKRUN`, epoll
  where the kernel gives no ring) and run on Linux 6.12 (arm64, 4 cores of a virtual machine on the M5
  Max, 2026-12-11) in one binary with epoll's, ten runs each in alternation. Over the twelve rows of
  `vendor/hyper-raft/crates/hyper-rt/benches/socket_pingpong.rs` it made 0.96 to 1.08 times epoll's
  round trips, which is within what one driver's own runs varied by. There is nothing for it to save: a
  socket is registered with epoll once, so the wait is the one call epoll adds to a request's read and
  write, and it came to 0.35 of a call a round trip, and to 0.43 with the ring. And it changes when a
  connection ends. A poll holds its socket's file open, so the peer of a stream dropped while its
  runtime was not running waited 2 s for the end in vain and read it once the runtime ran, where with
  epoll it read it at once; and hyper-rt's `tests/socket_placement.rs`, which waits for servers to see
  their clients go, hung in 3 of 13 runs with the ring and in none of 13 with epoll. A ring pays only where the reads and the writes go through it too, a wave of requests in one
  call: a probe whose server only echoed 8 bytes answered 32 TCP clients 1.25 times as often as with
  epoll (1.07 times for 8, 1.01 for one), and the clients of a Unix socket 0.69 to 0.80 times (the same
  machine, seven alternating pairs a row). That is what to build for TCP shards with many clients at
  once, and it leaves Unix sockets where they are.
- **A request that comes in parts is not held up** on Linux. A client that never set `TCP_NODELAY` sends
  the rest of a request once its first part is acknowledged (RFC 896), and the kernel puts that off to
  send it with an answer, which a server still waiting for the rest has none of. So a TCP stream that
  waits for more after bytes it has answered nothing to acknowledges them first
  (`hyper_rt::tcp::TcpStream::readable`, `TCP_QUICKACK`). An echo of requests sent in two writes took
  48 ms at the median without it and 43 us with it (Linux 6.12, six alternating runs of 60 an arm).
  Requests sent whole cost no call more, and took 1.01 times as long (0.99 to 1.02 at 95%, 24
  alternating runs of 15,000 an arm). The server sets no `SO_BUSY_POLL`: it polls a network card's
  queue, which neither the loopback nor a Unix socket has, for microseconds someone has to pick, and
  raising them takes `CAP_NET_ADMIN` (socket(7)). A shard already looks for its next request before it
  sleeps, for as long as a sleep costs it.
- **Windows loopback does not set `SIO_LOOPBACK_FAST_PATH`.** Microsoft Learn marks
  `SIO_LOOPBACK_FAST_PATH` as deprecated and not recommended on Windows 10/11+: the standard Windows
  TCP/IP loopback stack is already natively optimized, and Windows Filtering Platform (WFP) callouts
  override the IOCTL. Local Windows bypass is delivered via `amphora-pq-shm` over `--pg-shm`
  shared-memory rings (`hyper_rt::shm`).
- **A wake is not part of a request's time.** Counting it (the shard's estimate, for requests it slept
  through the arrival of) took the count past the best, to one shard, and 16 processes' point SELECTs
  over a Unix socket from 718k to 465k a second in one run of 8 s each. Left out, both TCP and Unix
  sockets were served by about three shards wherever those runs were sampled, and three was the best
  of 1, 2, 3, 4 and 6 fixed shards for TCP (2026-12-11, as above).
- **A session moves while it waits for its client** (`serve_pg_session`). Where its shard is to
  give it up (`shed_target`), its socket, its `Session` and all else it owns (`PgConnection`) go to
  the shard named and wait there. It moves only with nothing under way: every byte read stepped,
  every answer sent, no commit fence left, its authentication done and `Session::can_migrate` true
  (docs/design/postgres.md, `PG-BIG-10B`), so a transaction, a `COPY` and an open portal keep it
  where it is. What rustls holds of a TLS session goes with it. A refused move (the target stops,
  or its queue is full) gives the session back whole, and it waits where it was. Shared-memory
  clients (`--pg-shm`) never move and are served on every shard: their rings name no descriptor.
- **Admission.** `--max-connections` is one `AtomicUsize` in the shared `Listener`, taken with a
  compare-and-swap at accept and given back when the session ends, so the limit holds for the
  process, not for a shard. A connection takes its place before it authenticates, as a
  PostgreSQL backend counts against `max_connections` from its start; one past the limit, or one
  the memory budget cannot hold, is refused `53300` after its startup packet. At most
  `2 × max_connections` connections are open at once (`ConnectionBudget`): the live sessions and
  as many refused ones answering. One past that is closed when it is accepted.
- **Stop.** The main thread waits on `lifecycle::Lifecycle::wait_for_shutdown`, woken by the
  daemon's signal loop: `SIGTERM`/`SIGINT` (and Windows console events) stop the runtime and the
  command exits 0; `SIGHUP` reloads `--cert`/`--key` (`PgTls::reload`). The signals are taken and
  their loop started before `ready(addr)` runs, as `amphora start` does, so a supervisor that
  signals on the ready line stops or reloads the listener rather than killing it. An accept loop
  that stops on a descriptor error does not end the command: `hyper_rt::tcp::Serving::ended`
  records which shard's loop ended and why, and neither `amphora postgres` nor `amphora start`
  reads it yet, so such a stop leaves the process running unlogged, without accepting.
- **Embedding.** `Listener::serve(Rc<Self>, TcpListener)` stays for callers that own their
  runtime and socket (the PostgreSQL integration tests). It runs the same per-connection session
  and admission (`Listener::run`); only the accept source differs.

- **`amphora start`** admits a session past authentication to a core (`SessionGate::claim_core`): the
  one it came to or, where that is full, the next that is not, since the shards that serve sockets
  are handed more than an even share. It refuses `53300` only once every core is full or the total is.

Falsified by: a run where `--max-connections n` admits more than `n` sessions across shards
(`t_pg_2_2_all_core_sessions_spread_over_shards_and_max_connections_holds_for_the_process`), or
where connections yet to authenticate do not hold their places
(`t_pg_2_2_connections_yet_to_authenticate_hold_their_places_on_every_shard`), both in
`crates/amphora/tests/postgres_listener.rs`; a session that moves and loses an answer, its prepared
statements, an UPDATE or a byte of the budget, or one that moves inside its transaction
(`t_pg_10_live_unix_sessions_follow_the_shards_that_serve_and_lose_nothing`,
`crates/amphora/tests/pg_uds_and_select_fast.rs`); a daemon that refuses a session while a core has
room (`sessions_that_all_come_to_one_core_take_the_places_of_the_others`, `daemon.rs`); or a load
that a fixed number of shards answers faster by more than its runs spread.

## 2. The local owner socket serves on every shard

`amphora start` binds its local owner socket with `sqlite_wire::server::spawn_local_listener`,
which calls `hyper_rt::local::serve`: one acceptor hands each local connection to the shard with
the fewest open among those that serve sockets, as TCP's hand-off does on macOS and Windows; a
session of this socket stays there. No OS spreads one `AF_UNIX`
listener's connections over several listeners, so hand-off is the only way to use every core.
It is bound before the storage opens and answers from then on, refusing each session until the
daemon is ready ("daemon is starting"), so that a second start finds the folder taken
(replication.md, "Decision (W39A)").

**It is bound only where it can be cleared (W45A, 2026-12-15).** On Unix a socket is unlinked only in
a directory of the daemon's own user that no group and no other user may write
(`postgres::unix::private_folder`): elsewhere another user could swap the file at its name between the
look at it and the unlink. That rule held when a dead socket was cleared and when a listener stopped,
but not when one was bound, so a first start in a `0770` directory served, left its socket behind, and
made every later start fail. Now the claim of a path asks the same question before anything is bound,
for this socket, `--pg-unix-dir` and `--pg-shm`. The directories the daemon makes are `0755` less the
umask, so a loose umask (`0002`, the default of several Linux distributions) can't make one it would
refuse. Windows has no such bits: a directory's ACL says who may write it, and a listener clears its
socket from any directory it could bind one in.
This landed in `90d8f90d`; `daemon.rs`'s peer relay task on shard 0 was later removed in `W44B`
(section 5 below), leaving only the OS signal loop (`spawn_on(shard0, …)` on the dedicated peer
runtime when replicated, or shard 0 when standalone), never accept loops or Raft relays.

- **Default standalone SQLite engine.** On a fresh standalone folder (no `--peers`, no `raft.log`,
  and no pre-existing non-versioned `state.db`), `amphora start` defaults to the versioned engine
  (`Daemon::start_versioned`, `state.db` + `state.db-versioned/`), running each native `Q`
  connection directly on its `hyper-rt` shard with no store writer thread or worker hop. On a fresh
  folder, `open_sqlite` creates `state.db-versioned/` and fsyncs the data directory before opening
  `state.db`, so an interrupted first start always resumes on the versioned engine. A standalone
  folder that already holds `state.db-versioned/` stays on the versioned engine. A group member's
  folder holds that directory too, beside its `raft.log`, and a restart serves it as a member's
  again: `SqliteEngine::for_folder` looks for `raft.log` first and, with `--peers` and no
  `raft.log`, asks the storage whether a member marked it as its own (`is_replica_unleased`), as a
  member killed during its first start leaves it. Starting `--peers` on an
  existing standalone versioned folder returns a typed refusal (`DaemonStartError::VersionedRequiresStandalone`:
  `"the versioned SQLite engine serves a standalone node only; a replicated node serves its group's store"`)
  rather than falling back to the store. Replicated Raft nodes (`--peers`) on a fresh or store
  folder, existing store folders, and explicit `--sqlite-engine store` on a non-versioned folder
  open the store (`Daemon::start`). Legacy `Database::open` (including `open_guarded` and
  `open_backed_up`) and `Database::open_replicated*` share one guard in `Database::owner` that
  probes both canonical and raw `<path>-versioned` paths via fallible filesystem metadata before
  taking a lease or mutating the folder, returning `Refusal::Invalid` when versioned storage (or a
  dangling `-versioned` symlink, or two distinct present `-versioned` directories) is present and
  `Refusal::Unavailable` on metadata lookup errors such as `EACCES`. Sibling daemon/CLI checks
  (`open_sqlite`, `SqliteEngine::for_folder`, `Embedded::open`, `cli_backup`) use the same fallible
  probe so metadata errors never fall back to the store; `cli_backup` shares the canonical-and-raw
  dual probe (`probe_versioned_paths`) so backing up through a symlink alias routes healthy aliases
  (canonical-only, raw-only, or same-target `-versioned` directories) to versioned backup. A versioned
  database is its `-versioned` directory holding `data`, `journal` and `journal-next`; its main file is
  there only if one was before it was versioned, since the engine makes none. So backup opens it as
  every other opener does, checkpoints it, then holds the locks those take (the `-wal` file's, and the
  main file's where there is one) while it copies, and a restore makes no main file the archive doesn't
  hold (W45A). `cli_backup` also emits deduplicated sibling `postgres.db` notices across both raw
  and resolved parent directories, and fails closed without mutating disk or creating an archive on
  distinct ambiguous `-versioned` directories, metadata errors, dangling `-versioned` links, a
  `-versioned` directory with no database in it, or a path that names no database.
- **On-demand off-loop worker pool.** `DbExecutorPool` (used for store `Q` calls and control `C`
  commands; a peer's Raft records are queued on the shard that reads them, since a worker that holds
  a write waits for those very records: replication.md, "Decision (`W15A`)") spawns zero OS threads at startup and creates workers
  only when a job arrives with no idle worker available, up to `shard_count`. An idle or
  wire-serving standalone versioned daemon therefore allocates zero worker threads or stacks.
  Worker threads wrap each job in `std::panic::catch_unwind` so a panicking job always decrements
  `busy`, wakes its caller with a closed-channel error, and leaves the worker alive without
  stranding the pool. An OS thread-spawn failure when zero workers exist returns a typed
  worker-unavailable refusal carrying the `io::ErrorKind`; when live workers already exist, the
  growth failure is logged and the job queues onto them.

Falsified by: `local_owner_sessions_are_served_on_more_than_one_shard`,
`members_start_again_on_the_folders_they_left`,
`a_daemon_starts_again_wherever_it_started`,
`a_database_the_sql_shell_made_is_backed_up_and_restored`,
`a_backup_of_no_database_is_refused_and_makes_nothing`,
`writers_past_a_members_workers_hold_back_none_of_the_records_that_commit_them` and
`fresh_standalone_amphora_start_defaults_to_versioned_engine`
(`crates/amphora/tests/daemon_lifecycle.rs`),
`versioned_dir_created_before_state_db_and_interrupted_first_start_resumes_versioned`,
`database_open_refuses_versioned_owned_state_db_without_mutation`,
`database_open_replicated_refuses_versioned_owned_state_db_without_mutation`, and
`database_open_and_replicated_fail_closed_on_versioned_metadata_eacces_without_mutation`
(`crates/amphora/tests/sqlite_wire_versioned.rs`), `probe_versioned_dir_classifies_states_and_propagates_eacces`
and `probe_versioned_paths_refuses_distinct_ambiguous_dirs_and_handles_aliases`
(`crates/amphora/src/database.rs`), and
`sqlite_engine_for_folder_and_cli_backup_fail_closed_on_versioned_eacces`,
`a_members_folder_is_served_as_a_member_again_and_a_standalone_one_never_is`,
`cli_backup_symlink_alias_routes_to_versioned_and_fails_closed_on_eacces`,
`cli_backup_refuses_distinct_ambiguous_versioned_dirs_without_mutation`,
`cli_backup_raw_only_symlink_alias_backs_up_and_restores_payload`,
`cli_backup_dual_parent_sibling_pg_notice_warns_and_deduplicates`,
`db_executor_pool_spawns_zero_idle_threads_and_grows_on_demand`,
`db_executor_pool_survives_panicking_jobs_without_stranding_pool`, and
`db_executor_pool_reports_spawn_failure_and_degrades_when_workers_exist`
(`crates/amphora/src/daemon.rs`).

## 3. A PostgreSQL session reads in 8 KiB and answers once per burst

`serve_pg_session` (shared by `amphora postgres` and `amphora start`) keeps a session's received
bytes in an `Inbox`: `buf[head..tail]` holds what was read and not yet stepped.

```mermaid
stateDiagram-v2
  [*] --> Step
  Step --> Step: a whole frame in buf[head..tail], head += its length
  Step --> Read: Need(total) - a buffer of max(total, 8 KiB), charged before it grows
  Read --> Step: try_read gave bytes, tail += n (no write)
  Read --> Send: try_read would block
  Send --> Park: one write of what the fences allow; idle buffers and their charge given back
  Park --> Read: socket readable
  Park --> Moved: the shard is to give it up, nothing under way
  Moved --> Park: on the shard named, or here again where the move is refused
  Step --> Send: out reached PQ_SEND_BUFFER_SIZE
  Step --> Send: Wait - every answer before the lock wait leaves, each once durable
  Send --> Park: Wait - the session then waits on the lock
  Step --> Park: WaitCommit - nothing leaves; the burst's one write comes after
  Park --> Step: the lock or the commit it waited on ended
  Read --> Send: the client closed its side - every answer leaves, then the close
```

- **Read size.** The buffer is `max(frame, PQ_RECV_BUFFER_SIZE)` bytes long (8192 bytes, or the
  whole frame when one is larger), and a read takes the room past the unread bytes: PostgreSQL's
  own receive buffer (REL_19_0 `src/backend/libpq/pqcomm.c`, `#define PQ_RECV_BUFFER_SIZE 8192`,
  read with `secure_read(..., PQ_RECV_BUFFER_SIZE - PqRecvLength)`). Frames a client sent together
  are stepped from one read, and a frame split across reads never asks for more room than itself
  or one 8 KiB read (a 14-byte Query split 5 + 9 bytes holds 8192 bytes, not 16384).
- **No per-frame copies.** Stepping a frame moves `head`. The unread bytes move to the front only
  when the room past `tail` is shorter than PostgreSQL's read would be (`max(frame, 8192)` less
  the unread bytes), as `pq_recvbuf` left-justifies them, and `head = tail = 0` whenever they
  meet. The buffer is zero-filled only when it grows (`Vec::resize` over bytes it never held); a
  read writes into bytes already initialized, so no `unsafe` is needed.
- **Growth and charge.** A buffer that must grow grows to the frame it reads, and its new length
  is charged to `Use::Sessions` before it grows. A buffer that keeps its length keeps its charge,
  so a burst takes one charge, not one a frame. A frame the budget cannot hold is refused `53200`
  before it is read; the plaintext a TLS handshake's last record carried is charged the same way
  before it is kept. The refusal leaves after every answer written before it, each once the
  commit it waits on is durable, so a refusal never acknowledges a commit early (AC-T1.1.1).
- **One write per burst.** Answers go out when the next read would block: the session is about to
  wait for its client, so everything it was sent has been answered. They also go out when `out`
  reaches `PQ_SEND_BUFFER_SIZE` (8192 bytes, the same file), on an explicit `Flush`, at close, and
  when the client closes its side (each once durable, then this side's close). A non-pipelined
  client (P=1) is answered at once, because its next read would block. Before a statement waits
  for a row lock (`Wait`), which may end only once its client or another acts, every answer
  before it leaves (`send`), each once the commit it waits on is durable: that flush was asked for
  already and ends on its own, so a pipelined client reads the answers before the statement
  while it waits, and its own earlier writes are acknowledged before the lock's holder ends. A
  flush that fails refuses the answers held on it; a waiting statement whose own answers were
  among them is refused with them and waits no more. Before a statement waits for its own in-flight commit (`WaitCommit`), which ends without
  the client, nothing leaves, so a burst of autocommit writes still leaves in at most two writes
  (a 64-`INSERT` burst: `daemon_lifecycle`). Before it writes, `send_ready` lifts every fence
  that holds back an answer and whose commit is already durable, read with one atomic load (`Session::durable`), so the
  flusher is never asked to wake anyone for it and the answers of many committed statements leave
  in one write. Answers still waiting on a commit stay behind it, and only they are refused if
  its flush fails, after what may leave has left (docs/design/postgres.md section 12).
- **Idle holds nothing.** A session about to wait (for its client, a row lock or a commit) with no
  frame begun gives its receive buffer back (`Vec::new()`) and drops its receive charge; with every
  answer sent it gives back its send buffer and its TLS record buffer too, so an idle session holds
  only its session bytes (AC-MB.1.2). The cost is one allocation, one 8 KiB zero-fill and one
  budget charge each time an idle session wakes.

Evidence: before this change a session read toward each frame in a window about twice its largest
frame, flushed before every read, zero-filled the window on every read and moved the unread bytes
to the front after every frame (`git show facea4ce:crates/amphora/src/postgres/listener.rs`,
`PgTransport::fill`, `read_window`, `input.drain`). A profile of shard wall time at c=32 P=64
taken before the change (its notes are outside this repository) measured flush and write at
10.3%, fill and read at 3.7% and the front moves at 6.5%, at load average 14–17, so those shares
are provisional (CLAUDE.md §7) until a quiet-host run is recorded in `bench/`.

Falsified by: `a_pipelined_burst_is_answered_in_order_in_at_most_two_writes`
(`crates/amphora/tests/daemon_lifecycle.rs`, which counts the server's TLS records),
`t_pg_2_3_a_warmed_session_holds_no_receive_room_once_idle`,
`t_pg_2_3_a_frame_refused_53200_leaves_nothing_held`,
`t_pg_2_3_a_query_split_across_reads_is_answered_within_one_receive_buffer`,
`t_pg_2_3_a_frame_refused_53200_never_acknowledges_a_commit_before_it_is_durable`,
`t_pg_10_1_answers_before_a_commit_the_disk_refuses_leave_intact`,
`t_pg_2_3_a_client_that_closes_its_side_after_a_statement_reads_its_answer`,
`t_pg_14_3_a_statement_waiting_for_a_lock_does_not_hold_back_earlier_answers`,
`t_pg_14_3_a_write_pipelined_before_a_lock_wait_is_answered_while_the_holder_is_open`,
`t_pg_14_3_a_query_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once`,
`t_pg_14_3_an_execute_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once` and
`t_pg_14_3_an_execute_waiting_for_a_lock_in_a_block_refused_by_an_earlier_commit_is_answered_at_its_flush`
(`crates/amphora/tests/postgres_listener.rs`; the last three: a statement stopped on a row-lock
wait is refused with the held answers a refused commit drops, as a COPY FROM STDIN is, and answered
once).

## 4. SQLite wire wave batching, lock-free credit amortization, and `ExecReadBatch` / `ExecWriteBatch`

Native SQLite wire sessions (`crates/amphora/src/sqlite_wire/{server.rs,session.rs,frames.rs}` and
`crates/amphora/src/serve.rs`) coalesce buffered frames per socket read burst without locks on the
hot path:

- **Lock-free AMAC `ExecRead` wave batching.** Consecutive buffered single-`i64` `ExecRead` frames
  for the same prepared statement inside one read burst scan into a per-connection `AmacScratch`
  buffer (charged to `Use::Sessions` with `Peaks` hysteresis) and stream through
  `Statement::try_stream_point_batch_fast_in_burst` inside the session's `ReadBurstGuard`.
  Eligibility strictly guards `IntOperand::Param(1)` with `parameters_count() == 1` so sparse `?2`
  and multi-param queries fall through to VDBE with zero parameter fabrication. Pure point reads
  pin the durable snapshot without taking `storage.newest()` or triggering flushes while a
  concurrent writer holds an undurable commit. When `Use::Sessions` tightens mid-batch, earlier
  admitted frames flush cleanly and the exact failing frame returns `Refusal::TooLarge` with zero
  leaked budget bytes.
- **Homogeneous `ExecWrite` wave batching.** Consecutive buffered `ExecWrite` frames for the same
  prepared statement execute as one wave keeping the statement hot, recomputing remaining request
  deadline per item, preserving per-statement autocommit semantics, transient-conflict retry,
  per-item error isolation, and one coalesced `DurableFence { gen_id, ts }`
  (`writer.answered_batch`) so zero ready bytes leave before `durable_published() >= fence_ts`.
- **Amortized lock-free budget charging and batched-counter metrics.** `FrameReader`,
  `FrameWriter`, `AmacScratch` (`Use::Sessions`), and `BurstCharge` (`Use::Queues`) charge via
  non-blocking `Budget::hold`/`Budget::give` (never locking `Budget::leases` or triggering blocking
  `Budget::reclaim` sweeps on async shard threads). Warm steady-state bursts reuse `Peaks`-settled
  buffers with zero `Readings::read()` calls, shrunk spike buffers return bytes immediately with
  zero spare hoarding, `BurstCharge::release_to` releases completed/rejected batch, owned
  `ReadReq::Sql`, and drained/cleared `params_scratch` payload charges immediately across a burst
  while keeping amortized credit only for live `params_scratch` slot capacity (`params_floor`),
  `Use::Queues` refunds to `0` on burst drop, and `Use::Sessions` refunds to `0` on close.
  `BatchMetrics::flush` records the entire burst's `ok`, `err`, and duration counters through one
  batched `DaemonMetrics::queries_finished` call (`crates/amphora/src/metrics_http.rs`).
- **Protocol v5 `ExecReadBatch` / `ExecWriteBatch`.** Appended at the end of `SqlRequest` (tags
  `8`, `9`) and `SqlAnswer::Batch` (tag `6`) so existing v1–v4 postcard discriminants stay
  unchanged (`SQL_VERSION = 5`). Both `sqlite_wire/server.rs` and `serve.rs` require canonical
  LEB128 variant tags, reject v5 batch requests upfront on pre-`Hello` / `< v5` connections with
  zero payload allocation, reject trailing bytes across all `SqlRequest` variants, and decode
  batch payloads through a direct postcard slice cursor (`decode_prepared_batch`) that validates
  outer/inner counts against remaining bytes, validates UTF-8, and charges exact `Vec`, `String`,
  and `Value::Blob` capacities (`reserve_exact` + live `MemoryBudget` room) before allocating so
  hostile varint counts, truncated hints, and 2× `Vec` doubling boundaries refuse cleanly with
  zero pre-allocation or budget overshoot.

Falsified by: `sparse_param2_and_multi_param_exec_read_pipeline_never_misbinds_or_fabricates_rows`,
`concurrent_undurable_writer_never_stalls_pipelined_amac_read_and_mid_batch_budget_refuses_cleanly`,
`exec_write_homogeneous_wave_isolates_mid_batch_error_and_survives_sigkill`,
`exec_read_batch_and_exec_write_batch_roundtrip_bounds_schema_sigkill_and_compat`, and
`r3_burst_charge_releases_sql_and_params_blobs_and_batch_charges_blobs_pre_alloc`
(`crates/amphora/tests/sqlite_wire_versioned.rs`);
`frame_writer_hold_amortizes_budget_reads_and_refunds_zero_on_idle_and_drop`,
`batch_frame_matches_postcard_and_decode_prepared_batch_rejects_hostile_varint_count`, and
`r3_decode_prepared_batch_matches_postcard_and_charges_blobs_before_allocating`
(`crates/amphora/src/sqlite_wire/frames.rs`);
`protocol_v4_and_v5_flags_negotiate_and_reject_v4_batch_workloads`
(`crates/amphora/tests/sqlite_wire_bench_smoke.rs`); and
`burst_charge_hold_reads_budget_once_and_refunds_zero_and_batch_metrics_flushes_once`
(`crates/amphora/src/sqlite_wire/server.rs`).

## 5. Raft peer links off client session shards (`W44B`)

Replicated nodes (`amphora start --peers …` and `amphora serve`) keep both outbound and inbound
Raft peer traffic completely off client session shards so long-running SQL statements (`COPY`,
`ADD PRIMARY KEY`, analytical scans) on every client shard can never starve Raft heartbeats,
votes, appends, or replies (`CP-T1.8`, `CP-T1.13`, `R43B` §4.2 #4):

```mermaid
flowchart LR
  subgraph SessionRuntime["Session hyper-rt shards (0..N-1)"]
    PG["PG TCP / UDS / --pg-shm sessions"]
    NATC["Handed-off native Q / C clients"]
  end
  subgraph Owner["Replica owner thread (state.db / postgres.db)"]
    SEND["Actor::send / snapshot frame"]
  end
  subgraph PeerOutbound["Per-(peer, route) PeerQueue + to_peer threads"]
    PQ["PeerQueue (bounded by OutgoingBound & room)"]
    TP["to_peer: stack IoSlice writev / coalesced TLS"]
  end
  subgraph PeerRuntime["Dedicated 1-shard peer hyper-rt runtime (replicated only)"]
    ACC["--listen acceptor + mTLS/HMAC"]
    IN["run_peer_records_loop (R / H / P / G)"]
  end
  SEND -->|direct PeerRoutesSink::deliver| PQ
  PQ -->|pop_batch up to PEER_IOV_RECORDS| TP
  ACC -->|R / H / P / G| IN
  ACC -->|Q / C via TcpStream::into_parts -> submit_to_holder| NATC
  IN -->|queue_record| Owner
```

- **Direct owner -> `PeerQueue` dispatch (no shard-0 relay task).** `ReplicaHandle::attach_outbound`
  binds one shared `serve::PeerRoutesSink` (`replicated::OutboundSink`) straight onto the replica
  owner (`Actor::send` and `Actor::enqueue_snapshot_wire_frame`). Outgoing records go straight into
  each `(peer, Route::{Log, Control})` `PeerQueue` with the same `OutgoingBound`, shed/unreachable
  reporting, event-driven resend wakes (`PeerQueue::with_wake` holding only `Arc<Bell>`, zero
  reference cycles), and `Weak<DaemonContext>` fence notification (including lone voters with zero
  remote peers). A replica's queues hold together no more than its share of the `MemoryBudget`'s room
  (`PeerRoom`; replication.md, "Decision (W46C)"). `Actor::rebound` and `Actor::carry` read exact
  per-peer bytes, messages, busy socket-drain time, and held bytes from `PeerQueue` so
  `Use::Queues` charging and `Window::Carried` reflect real peer socket throughput: bytes count as
  drained once written to the peer's socket, and as held until their sender is done with them. Both the
  shard-0 `ReplicaDrainReady` task in `daemon.rs` and the `amphora-relay` OS thread in `serve.rs`
  are deleted.
- **Dedicated peer runtime for inbound peer links (`ClusterMode::Replicated` only).** Replicated
  daemons start one dedicated single-shard `hyper-rt` runtime (`Daemon::peer_runtime`) that binds
  `--listen` (`native_serving`) and the OS signal loop (`SIGHUP` TLS reload / `SIGTERM` drain).
  Authenticated peer connections (`RECORDS`/`CONTROL`/`PG_RECORDS`/`PG_CONTROL`) stay on
  `peer_runtime` and run `run_peer_records_loop` purely event-driven (`kqueue`/`epoll`/`IOCP`),
  completely isolated from saturated PG or SQLite client shards. Authenticated native client
  connections (`SQL`/`CLIENT`) detach via `TcpStream::into_parts()` and hand off to client session
  shards via `submit_to_holder` + `TcpStream::from_parts()`. Standalone nodes
  (`ClusterMode::SingleVoterLocal`) start no `peer_runtime`, keeping standalone idle RSS and CPU
  unchanged (`< 25 MiB` at 1M fds, `0.000%` idle CPU).
- **Vectored peer writes (`to_peer`).** `PeerQueue::pop_batch` drains up to `PEER_IOV_RECORDS = 8`
  queued records (`PEER_IOV_SLOTS = 16`, derived from POSIX.1-2008 `_XOPEN_IOV_MAX`, 2 slices per
  record for 4-byte LE length prefix + payload). `Link::write_batch` writes plaintext TCP batches
  via zero-copy stack `IoSlice` `write_all_vectored` (`writev`/`WSASend`, handling partial writes
  and `EINTR` safely) and coalesces mutual TLS batches into one reused staging buffer before one
  `write_all` + `flush`, cutting syscalls and eliminating 4-byte length-prefix TCP packet splits.

Falsified by: `w44b_replicated_cluster_keeps_leader_and_term_while_all_session_shards_are_saturated`
and `w44b_replicated_native_sql_and_control_handoff_work_alongside_isolated_peer_links`
(`crates/amphora/tests/replicated_liveness.rs`), and
`w44b_vectored_peer_batch_coalesces_lengths_and_payloads_and_handles_partial_writes`,
`peer_queues_hold_no_more_together_than_the_memory_budgets_room` and
`records_lost_to_a_failed_dial_never_count_as_drained` (`crates/amphora/src/serve.rs`).
