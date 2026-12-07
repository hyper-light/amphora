# Serving on every core: PostgreSQL, the local owner socket, and the PostgreSQL receive loop

Amphora serves clients from one `hyper-rt` runtime with a shard per core. This note records how
`amphora postgres` and `amphora start` place connections on those shards, and how a PostgreSQL
session reads and answers a pipelined burst. Code: `crates/amphora/src/postgres/listener.rs`,
`crates/amphora/src/daemon.rs`, `crates/amphora/src/sqlite_wire/server.rs`.

## 1. `amphora postgres` serves on every shard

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
  the shard with the fewest open (`vendor/hyper-raft/crates/hyper-rt/src/tcp/serve.rs`, module doc).
  A session runs on the shard it was handed to.
- **Admission.** `--max-connections` is one `AtomicUsize` in the shared `Listener`, taken with a
  compare-and-swap at accept and given back when the session ends, so the limit holds for the
  process, not for a shard. A connection takes its place before it authenticates, as a
  PostgreSQL backend counts against `max_connections` from its start; one past the limit, or one
  the memory budget cannot hold, is refused `53300` after its startup packet. At most
  `2 × max_connections` connections are open at once (`ConnectionBudget`): the live sessions and
  as many refused ones answering. One past that is closed when it is accepted.
- **Stop.** The main thread waits on `lifecycle::Lifecycle::wait_for_shutdown`, woken by the
  daemon's signal loop: `SIGTERM`/`SIGINT` (and Windows console events) stop the runtime and the
  command exits 0; `SIGHUP` reloads `--cert`/`--key` (`PgTls::reload`). An accept loop that stops
  on a descriptor error no longer ends the command; `hyper_rt::tcp::Serving::ended` records it,
  as it does for `amphora start`.
- **Embedding.** `Listener::serve(Rc<Self>, TcpListener)` stays for callers that own their
  runtime and socket (the PostgreSQL integration tests). It runs the same per-connection session
  and admission (`Listener::run`); only the accept source differs.

Falsified by: a run where `--max-connections n` admits more than `n` sessions across shards
(`t_pg_2_2_all_core_sessions_spread_over_shards_and_max_connections_holds_for_the_process`), or
where connections yet to authenticate do not hold their places
(`t_pg_2_2_connections_yet_to_authenticate_hold_their_places_on_every_shard`), both in
`crates/amphora/tests/postgres_listener.rs`.

## 2. The local owner socket serves on every shard

`amphora start` binds its local owner socket with `sqlite_wire::server::spawn_local_listener`,
which calls `hyper_rt::local::serve`: one acceptor hands each local connection to the shard with
the fewest open, as TCP's hand-off does on macOS and Windows. No OS spreads one `AF_UNIX`
listener's connections over several listeners, so hand-off is the only way to use every core.
This landed in `90d8f90d`; `daemon.rs`'s remaining `spawn_on(shard0, …)` tasks are the peer relay
and the signal loop, not accept loops.

Falsified by: `local_owner_sessions_are_served_on_more_than_one_shard`
(`crates/amphora/tests/daemon_lifecycle.rs`), which counts admitted sessions per core through
`Daemon::ingress`.

## 3. A PostgreSQL session reads in 8 KiB and answers once per burst

`drive_pg_session` (shared by `amphora postgres` and `amphora start`) keeps a session's received
bytes in an `Inbox`: `buf[head..tail]` holds what was read and not yet stepped.

```mermaid
stateDiagram-v2
  [*] --> Step
  Step --> Step: a whole frame in buf[head..tail], head += its length
  Step --> Read: Need(total) - room for total and one 8 KiB chunk, charged before it grows
  Read --> Step: try_read gave bytes, tail += n (no write)
  Read --> Send: try_read would block
  Send --> Park: one write of what the fences allow; empty inbox gives its buffer and charge back
  Park --> Read: socket readable
  Step --> Send: out reached PQ_SEND_BUFFER_SIZE
```

- **Read size.** A read asks for at least `PQ_RECV_BUFFER_SIZE` (8192 bytes) past the unread
  bytes, and room for the whole frame when one is larger: PostgreSQL's own receive buffer
  (REL_19_0 `src/backend/libpq/pqcomm.c`, `#define PQ_RECV_BUFFER_SIZE 8192`, read with
  `secure_read(..., PQ_RECV_BUFFER_SIZE - PqRecvLength)`). Frames a client sent together are
  stepped from one read.
- **No per-frame copies.** Stepping a frame moves `head`. The unread bytes move to the front only
  when the room past `tail` is short for the next read, and `head = tail = 0` whenever they meet.
  The buffer is zero-filled only when it grows (`Vec::resize` over bytes it never held); a read
  writes into bytes already initialized, so no `unsafe` is needed.
- **Growth and charge.** A buffer that must grow doubles at least (CLRS §17.4), and its new length
  is charged to `Use::Sessions` before it grows. A buffer that keeps its length keeps its charge,
  so a burst takes one charge, not one a frame. A frame the budget cannot hold is refused `53200`
  before it is read.
- **One write per burst.** Answers go out when the next read would block: the session is about to
  wait for its client, so everything it was sent has been answered. They also go out when `out`
  reaches `PQ_SEND_BUFFER_SIZE` (8192 bytes, the same file), on an explicit `Flush`, and at close.
  A non-pipelined client (P=1) is answered at once, because its next read would block. Before it
  writes, `send` lifts every fence whose commit is already durable, so the answers of many
  committed statements leave in one write; answers still waiting on a commit stay behind it
  (docs/design/postgres.md section 12).
- **Idle holds nothing.** A session that waits for its client with no frame begun gives its buffer
  back (`Vec::new()`) and drops its receive charge, so an idle session holds only its session
  bytes (AC-MB.1.2). The cost is one allocation, one 8 KiB zero-fill and one budget charge each
  time an idle session wakes.

Evidence: before this change a session read toward each frame in a window about twice its largest
frame, flushed before every read, zero-filled the window on every read and moved the unread bytes
to the front after every frame (`git show facea4ce:crates/amphora/src/postgres/listener.rs`,
`PgTransport::fill`, `read_window`, `input.drain`). The deep dive on runtime I/O
(`~/.astack/amphora/research/deep_dive_runtime_io.md`, card 2) measured flush and write at 10.3%,
fill and read at 3.7% and the front moves at 6.5% of shard wall time at c=32 P=64, at load average
14–17, so those shares are provisional (CLAUDE.md §7).

Falsified by: `a_pipelined_burst_is_answered_in_order_in_at_most_two_writes`
(`crates/amphora/tests/daemon_lifecycle.rs`, which counts the server's TLS records),
`t_pg_2_3_a_warmed_session_holds_no_receive_room_once_idle` and
`t_pg_2_3_a_frame_refused_53200_leaves_nothing_held` (`crates/amphora/tests/postgres_listener.rs`).
